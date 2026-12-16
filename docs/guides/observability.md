# Observability

TaskQ instruments itself with OpenTelemetry (vendor-neutral) and structured
logging (structlog). No vendor SDK is bundled. You export data to any
OTLP-compatible backend (Jaeger, Grafana Tempo, Honeycomb, Datadog, Sentry,
Azure Monitor, PostHog) by pointing the standard OTel environment variables
at your collector or agent.

## Contents

1. [OpenTelemetry: setup](#1-opentelemetry-setup)
2. [Traces: span hierarchy](#2-traces-span-hierarchy)
3. [Metrics reference](#3-metrics-reference)
4. [Structured logging](#4-structured-logging)
5. [Log format examples](#5-log-format-examples)
6. [Testing observability](#6-testing-observability)
7. [Disabling OTel](#7-disabling-otel)
8. [External OTLP collector](#8-external-otlp-collector)
9. [Error reporting (ErrorReporter Protocol)](#9-error-reporting-errorreporter-protocol)

---

## 1. OpenTelemetry: setup

### Prerequisites

`opentelemetry-api` is a core dependency. The `opentelemetry-sdk` and
OTLP exporter require the `[otel]` extra:

```bash
pip install "taskq-py[otel]"
```

### Enabling and disabling

| Variable | Default | Effect |
|---|---|---|
| `TASKQ_OTEL_ENABLED` | `true` | When `false`, all span and metric creation is suppressed; operations still succeed. |

### Worker startup

`worker_main` calls `set_otel_enabled(settings.otel_enabled)` before the
TaskGroup opens. No application code needs to call this directly.

### Exporter configuration

TaskQ emits through the OpenTelemetry **API**; the SDK and its exporters
are what turn that into data at a backend. Configure them with the standard
OTel environment variables; TaskQ does not override them:

| Variable | Example |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` (default) or `http/protobuf` |
| `OTEL_TRACES_EXPORTER` / `OTEL_METRICS_EXPORTER` / `OTEL_LOGS_EXPORTER` | `otlp` (the default for traces and metrics once an endpoint is set), `console`, `prometheus`, `none` |
| `OTEL_SERVICE_NAME` | `my-app-worker` |
| `OTEL_RESOURCE_ATTRIBUTES` | `deployment.environment=production,k8s.pod.name=worker-0` |

**Under `taskq worker` the variables are enough.** With the `[otel]` extra
installed, the CLI installs SDK tracer and meter providers from them at
startup through the SDK's own configurator (the same machinery
`opentelemetry-instrument` uses) whenever any of
`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER`,
`OTEL_METRICS_EXPORTER` or `OTEL_LOGS_EXPORTER` is set. A bare endpoint
selects `otlp` for traces and metrics (the specification's default; logs
stay off unless `OTEL_LOGS_EXPORTER` names an exporter, because TaskQ logs
through structlog). Startup logs one line saying what was wired:

```
otel-exporter-configured  traces=otlp  metrics=otlp  logs=  source=env
```

and `source=none` when nothing asked for an exporter. (That is the
`console` renderer's shape; the default `TASKQ_LOG_FORMAT=json` emits the
same line as the `otel-exporter-configured` event with `traces`/`metrics`/
`logs`/`source` — and the port fields — as JSON fields, so grep for the
event name there.) Two other startup lines matter:

- `otel-exporter-unavailable` (WARNING, with `extra=otel` or
  `extra=prometheus`); the variables are set but the package that
  provides the exporter is not installed. Nothing is exported; install the
  named extra.
- `otel-exporter-preconfigured` (INFO): a provider was already installed
  before the worker started (an embedding application, a vendor distro
  such as `configure_azure_monitor(...)`, or `opentelemetry-instrument`).
  The worker never replaces it.

An exporter the SDK cannot build (a misspelled name, a protocol no
installed exporter speaks) fails startup with the reason, so the mistake
is visible at deploy time rather than as a pipeline that looks configured
and exports nothing. `OTEL_SDK_DISABLED=true` is honoured, and
`TASKQ_OTEL_AUTOCONFIGURE=false` opts out entirely: set it when your
application configures the SDK itself.

The alternative is the SDK's own launcher, which reads the identical
variables: `opentelemetry-instrument taskq worker --actors ...` (the
`[otel]` extra installs it). The worker detects the providers it set and
changes nothing. Embedding applications that run `worker_main` without
the CLI call `taskq.obs.configure_exporters(settings)` at process start,
or configure the SDK directly; either way, before the worker records
anything, because measurements taken before a provider exists are dropped,
not replayed.

Common receiver addresses:

- **Datadog Agent**: `http://localhost:4317` (gRPC OTLP port)
- **Sentry Spotlight / OTel ingest**: same
- **Azure Monitor**: OTLP URL derived from the App Insights connection string
- **PostHog**: PostHog Cloud OTLP endpoint

### Validating the OTLP export path (collector round trip)

The export path is validated end to end in a dedicated lane: a real `taskq
worker`, configured only through the standard OTel environment variables,
exports spans and metrics over OTLP to a real collector container, and the
test asserts on what the collector exported (the dispatch span under the
configured `service.name`, the `taskq.jobs.attempt_failures` counter, and the
masked form of a credential seeded into a failed job's error text). The same
protocol that satisfies the collector is what the vendor intakes below
consume.

```bash
make test-otel
# or directly:
uv run pytest --otel-validation -m otel_validation tests/otel_validation
```

The lane requires Docker and skips cleanly (it does not error) when the
daemon is unreachable. It is opt-in: it never runs in the default test
invocations.

#### Application Insights

TaskQ reads only the standard OTel variables, so the connection string's
`IngestionEndpoint` is what the operator copies into the OTLP endpoint; the
SDK appends the per-signal paths (`/v1/traces`, `/v1/metrics`) to that base.
The connection string itself stays set exactly as the platform tooling
expects it:

```bash
export APPLICATIONINSIGHTS_CONNECTION_STRING="InstrumentationKey=<guid>;IngestionEndpoint=https://<region>.in.applicationinsights.azure.com/"
export OTEL_EXPORTER_OTLP_ENDPOINT="https://<region>.in.applicationinsights.azure.com/"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
export OTEL_SERVICE_NAME="my-app-worker"
```

#### Datadog

The agent's OTLP intake is a standard OTLP receiver on fixed ports: 4317 for
gRPC (the default protocol) or 4318 for `http/protobuf`. Point the standard
endpoint at the agent; `DD_SITE` and `DD_API_KEY` configure Datadog's own
SDK family, which TaskQ does not ship, so TaskQ ignores them (they are only
needed by processes exporting to the intake API directly, without an agent):

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4317"
export OTEL_EXPORTER_OTLP_PROTOCOL="grpc"
export DD_SITE="datadoghq.com"
export DD_API_KEY="<key>"   # for the agentless direct-intake shape only
export OTEL_SERVICE_NAME="my-app-worker"
```

Run the validation lane once from a deployment-shaped shell (the variables
above, with the endpoint pointed at a local collector) before relying on it
in production; the lane's assertions are the contract the export path must
keep.

### Instrumentation name

All spans and metrics are created under instrumentation name `"taskq"` (the
value of `INSTRUMENTATION_NAME`).

### Semconv compliance

TaskQ uses OTel messaging semconv attribute names
(`messaging.operation.type=publish`, `messaging.operation.type=process`,
`messaging.consumer.group.name`, etc.) so that dashboards built against the
spec work without renaming.

---

## 2. Traces: span hierarchy

A complete job lifecycle produces four spans:

```
enqueue <actor>          (PRODUCER)
  └── process <actor>    (CONSUMER, linked to PRODUCER via span link)
        └── attempt.<N>  (INTERNAL)
```

A fifth INTERNAL span wraps the batch dispatch SQL query:

```
dispatch                 (INTERNAL)
```

Workflow executions emit their own tree — `run <workflow>` over
`step <step_key>` — with the same machinery, the same `taskq.*`
attribute namespace and the same no-op/redaction laws; the contract
(the span tree, the attribute table, the cross-process `taskq.flow_id`
correlation, the fork/join/hold/defer events) lives in
[the workflows guide's observability section](workflows.md#the-observability-contract-the-workflow-spans).

### Enqueue span

**Name**: `enqueue <actor_name>` (e.g. `enqueue send_email`)

Emitted by `JobsClient.enqueue` and `SubJobEnqueuer.enqueue`.

| Attribute | Value |
|---|---|
| `messaging.system` | `"taskq"` |
| `messaging.destination.name` | queue name |
| `messaging.operation.type` | `"publish"` |
| `messaging.message.id` | job UUID (set after the DB write) |
| `taskq.actor` | registered actor name |
| `taskq.identity_key` | identity key string, or `""` |

The enqueue span's `trace_id` and `span_id` are stored in the `jobs` table row
(`trace_id`, `span_id` columns). At dispatch time the worker reads them and
attaches them to the consumer span as a **span link**
(`links=[Link(...)]`); it does not parent the consumer span to them. The
consumer span therefore starts a **new root trace**, and a backend such as
Application Insights shows enqueue and execution under two unrelated
`operation_Id` values, joined only by the link. Parenting instead of linking is
a separate change: it needs the W3C `traceparent` sampling flags persisted on
the row, which the current two-column schema does not carry.

### Dispatch span

**Name**: `dispatch`

Emitted by `dispatch_batch` each time the worker fetches a batch from
PostgreSQL.

| Attribute | Value |
|---|---|
| `taskq.queue` | first queue in the batch |
| `taskq.queues` | comma-separated list of queues |
| `taskq.batch_size` | requested batch limit |

Errors on the SQL call set `StatusCode.ERROR` and record the scrubbed
exception text via `record_exception_text(span, render_exception(exc))` —
never `span.record_exception`, whose `exception.message` attribute is
`str(exception)` with no hook to override it and would carry the
unscrubbed text past the trust boundary. See [Exception
redaction](#exception-redaction) for what the scrub drops and masks.

### Consumer span

**Name**: `process <actor_name>` (e.g. `process send_email`)

Emitted by `dispatch_one_job`. Carries a **span link** back to the enqueue
span so a trace viewer can correlate across the async boundary. If the stored
`trace_id` or `span_id` is malformed (non-hex), the link is silently skipped
and the consumer span is still created.

| Attribute | Value |
|---|---|
| `messaging.system` | `"taskq"` |
| `messaging.destination.name` | queue name |
| `messaging.operation.type` | `"process"` |
| `messaging.message.id` | job UUID |
| `messaging.consumer.group.name` | `TASKQ_WORKER_GROUP` setting |
| `taskq.actor` | registered actor name |
| `taskq.attempt` | attempt number (1-based) |
| `taskq.identity_key` | identity key string, or `""` |
| `taskq.batch_id` | batch ID from job metadata, or `""` |

The consumer span also carries **lifecycle events** added as span events:

| Event name | When added |
|---|---|
| `lifecycle.running` | job transitions to `running` |
| `lifecycle.succeeded` | actor returns without error |
| `lifecycle.cancelled` | job is cancelled |
| `lifecycle.scheduled` | job is snoozed or reservation unavailable |
| `lifecycle.failed` | actor raises an unrecoverable error |

Status is set to `StatusCode.OK` on success, `StatusCode.ERROR` on failure or
cancellation.

### Attempt span

**Name**: `attempt.<N>` (e.g. `attempt.1`)

An INTERNAL child of the consumer span. Wraps the actual actor function call
plus transaction commit for the transactional execution path.

### Trace context propagation

When a job is enqueued inside an active OTel span, the span context
(`trace_id` as a 32-character hex string, `span_id` as a 16-character hex
string) is written to the `jobs` row. At dispatch time the worker reads those
columns, constructs a `SpanContext` with `is_remote=True`, and passes it as a
`trace.Link` to the consumer span. This allows end-to-end tracing across the
async enqueue-to-execute boundary without requiring the worker and the enqueueing
process to share a trace context in-band.

### Accessing the span inside an actor

`ctx.span` is the live consumer span, or `None` when OTel is disabled:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import actor
from taskq.context import JobContext


@actor
async def my_actor(payload: Payload, ctx: JobContext[Payload]) -> Result:
    span = ctx.span  # opentelemetry.trace.Span | None
    if span:
        span.set_attribute("custom.key", "value")
    ...
```

---

## 3. Metrics reference

All instruments are created from the `"taskq"` meter. Instruments marked
**unconditional** are recorded even when `TASKQ_OTEL_ENABLED=false` because
they represent safety-critical signals.

### Serving the metrics: the Prometheus endpoint

Install the `[prometheus]` extra and `taskq ui serve` mounts
`GET /jobs/health/metrics`, serving the series below in Prometheus text
format:

```bash
pip install "taskq-py[prometheus]"
taskq ui serve   # scrape target: http://<host>:<port>/jobs/health/metrics
```

**No provider setup is required.** Mounting the route wires the data path,
not just the route: at startup the process installs a
`PrometheusMetricReader`-backed `MeterProvider` as the process-global OTel
provider when nothing configured one, and logs
`prometheus-metrics-provider-wired`. The wiring happens at startup because
OTel drops measurements recorded before a provider exists; a provider
installed at first scrape would serve an empty page forever. If you saw a
200 response with valid Prometheus text but zero `taskq_*` series, that is
the failure this wiring exists to remove; check the startup log lines below
before anything else.

**If you configure your own provider, TaskQ never replaces it.** Two shapes:

- Your `MeterProvider` includes a `PrometheusMetricReader` (bound to the
  default `prometheus_client` registry, the one the endpoint scrapes): the
  router detects the bridge and changes nothing.
- Your provider is OTLP-only (no `PrometheusMetricReader`): the route stays
  mounted, the scrape serves zero `taskq_*` series, and startup logs a
  `prometheus-metrics-reader-missing` WARNING. The shipped `rules.yaml`
  alert set references those series and can never fire in this state; add
  the reader yourself:

  ```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
  from opentelemetry import metrics
  from opentelemetry.exporter.prometheus import PrometheusMetricReader
  from opentelemetry.sdk.metrics import MeterProvider

  # Before process start (before the worker or UI serves traffic):
  reader = PrometheusMetricReader()  # default registry = the one the endpoint scrapes
  metrics.set_meter_provider(MeterProvider(metric_readers=[reader]))
  ```

With `TASKQ_OTEL_ENABLED=false` no provider is installed and the mount logs
`prometheus-metrics-otel-disabled`: an empty-of-`taskq_*` scrape is then a
configuration statement, not a defect. One edge remains:
`prometheus-metrics-provider-blocked` (WARNING) means a *non-SDK* global
provider was set before the router was created, so OTel's set-once guard made
the constructed bridge inert: set the provider once, at process start, with
a `PrometheusMetricReader` attached.

**Metrics are per-process.** A scrape of a process shows what *that process*
recorded. The `taskq ui serve` process records only its own activity
(admin-triggered enqueues and cancels), so leader-sampled gauges
(`taskq.jobs.by_status`, `taskq.jobs.stranded`, `taskq.queue.depth`, the
sweep gauges) and worker-path counters (dispatch duration, consumed
messages, attempt failures) are **not in its scrape**: they live in the
worker processes. Scrape the workers for them, every pod: series are
per-process, so a scrape of one pod says nothing about another.

**The scrape topology in one line:** the admin's `/jobs/health/metrics`
serves the admin-process samplers ONLY (the SSE health set
`taskq.admin.sse.connections` / `taskq.admin.sse.rejections_total` /
`taskq.admin.sse.listen_connections` / `taskq.admin.sse.listen_degradations_total`,
and whatever the UI process itself records); the fleet's series — every
leader-sampled gauge and worker-path counter — live on each worker's own
`TASKQ_METRICS_PORT` listener. **Point Prometheus at the workers**, every
pod, for everything job-plane; point it at the admin process for the SSE
surfaces.

**The worker's scrape listener: `TASKQ_METRICS_PORT`.** With the
`[prometheus]` extra installed, setting a port makes `taskq worker` add a
Prometheus pull reader to the meter provider it installs (see
[Exporter configuration](#exporter-configuration)) and serve every series
this process records at `http://<TASKQ_HEALTH_HOST>:<port>/metrics`:

```bash
pip install "taskq-py[prometheus]"
TASKQ_METRICS_PORT=9464 taskq worker --actors myapp.actors:registry
# scrape target: http://<pod>:9464/metrics
```

The startup line reads `otel-exporter-configured metrics=prometheus
source=prometheus prometheus_port=9464` (the console shape; the default
`TASKQ_LOG_FORMAT=json` emits the same fields on the `otel-exporter-configured`
event); with an OTLP endpoint set as well,
`metrics=otlp,prometheus source=env,prometheus`: both exporters share one
provider. `OTEL_METRICS_EXPORTER=prometheus` with
`OTEL_EXPORTER_PROMETHEUS_PORT`/`_HOST` is the SDK's own spelling of the
same thing and works identically on a standalone worker; `TASKQ_METRICS_PORT`
is authoritative for the port when both are set, and the worker's own write of
the port and host is scoped to the SDK call and rolled back, so neither value
leaks to child processes. Passing `--no-metrics-tcp` to `taskq worker` (or
spawning a workgroup child without an explicit `[[workers]].metrics_port`)
disables both `TASKQ_METRICS_PORT` and inherited Prometheus pull variables
(`OTEL_METRICS_EXPORTER=prometheus`, `OTEL_EXPORTER_PROMETHEUS_PORT`, and
`OTEL_EXPORTER_PROMETHEUS_HOST`) so no scrape listener is bound, while
preserving non-prometheus OTel exporters such as `otlp` or `console` in
comma-separated lists; when a workgroup child sets `[[workers]].metrics_port`,
inherited `OTEL_EXPORTER_PROMETHEUS_PORT` is stripped so it cannot override or
collide with the worker's explicit port. Unset, no listener is bound; when a
provider is already installed by the embedding application, the worker wires
nothing and the port stays unbound behind an `otel-exporter-scrape-not-served`
WARNING.

> **The scrape endpoint is unauthenticated.** It exposes actor names,
> queue names, and exception class names; never payloads or credentials,
> but real operational metadata. The listener binds the health host
> (`TASKQ_HEALTH_HOST`, `0.0.0.0` by default): keep it on the pod network,
> behind a network policy or an authenticating proxy if your cluster is
> shared.

- The worker's health socket separately serves three hand-rendered process
  gauges (`taskq_active_jobs`, `taskq_is_leader`, `taskq_shutdown_phase`)
  via `taskq health metrics` (or `GET /metrics` on the optional TCP health
  listener). Those three are independent of OTel and need no extra; the
  OTel twins `taskq.worker.active_jobs` and `taskq.worker.max_concurrency`
  are on the real scrape.
- Embedding applications that run `worker_main` themselves and already
  serve a scrape endpoint call
  `taskq.contrib.prometheus.ensure_prometheus_meter_provider()` once at
  process start (before the worker records anything) and serve the default
  registry as they do today; the FastAPI router
  (`taskq.contrib.prometheus.create_metrics_router`) is the same wiring
  mounted as a route.

### A saturated rate limit is not a promotion stall

A growing `scheduled` count beside a flat `pending` count on
`taskq.jobs.by_status` is the promotion-stall signature, but a saturated
rate limit produces exactly that shape: denied jobs are rescheduled
(`scheduled` with a future `scheduled_at`) without ever becoming `pending`.
The two need different responses (unstick the promotion sweep vs. add
capacity or wait out the limit), so do not alert on the shape alone.
Discriminators:

- **Denial counters move only under rate limiting.** Watch
  `rate(taskq_ratelimit_denials_total[5m])` and
  `rate(taskq_reservation_denials_total[5m])`: a saturated bucket drives
  these; a promotion stall does not. The per-job record is the aggregated
  `rate_limit_blocked_count` column on `jobs` (a denial writes no
  `job_events` row; see the tip under Counters below).
- **The stall alert keys on the sweep, not the backlog.** The shipped
  `TaskQPromotionStalled` rule fires on
  `taskq_maintenance_leader_sweep_last_success_seconds{sweep_name="scheduled_to_pending"}`
  going stale: promotion not *running*, which a healthy worker deferring
  rate-limited jobs never trips. Backlog shape rising while that sweep's
  last-success timestamp keeps advancing is saturation, not a stall.

Bucket names are deliberately not labels on the denial counters
(caller-controlled cardinality); the fleet-wide rate tells you *that*
admissions are denied, and `rate_limit_blocked_count` on the job row tells
you *which* jobs absorbed them.

### Counters

| Metric name | Unit | Attributes | Description | Conditional? |
|---|---|---|---|---|
| `messaging.client.published.messages` | `1` | `actor`, `queue` | Jobs successfully enqueued. | yes |
| `messaging.client.consumed.messages` | `1` | `actor`, `queue`, `outcome` | Attempts consumed. `outcome` is one of `succeeded`, `failed` (terminal: a non-retryable class or the retry budget exhausted), `cancelled`, `scheduled` (the row went back to the queue: a retryable failure, a `Snooze`/`RetryAfter`, or an admission denial). Abandonment is never a consumer outcome; it has its own counter below. `taskq.jobs.attempt_failures` separates the failure share of `scheduled`. | yes |
| `taskq.jobs.attempt_failures` | `1` | `actor`, `error_type`, `retryable` | Attempts that ended in an actor failure, recorded at the failure handler once per handled exception. `retryable="true"`: the classifier rescheduled the attempt for another try; `"false"`: the failure is terminal. `error_type` is the exception class name. `TaskQRetryRateHigh` reads the `retryable="true"` share. | yes |
| `taskq.jobs.timeouts` | `1` | `actor`, `kind` | Jobs that exceeded a time budget. `kind="start_to_close"`: the per-attempt budget, counted at the timeout handler once per attempt whether or not it is retried; `kind="schedule_to_close"`: the whole-job deadline, counted at the deadline sweep and at the handler arms where the backend refused a retry, snooze or requeue with `DeadlineExceeded`. `taskq.deadline_exceeded_sweep.jobs_failed` remains the sweep's own (unconditional) count. | yes |
| `taskq.jobs.abandoned` | `1` | `actor` | Jobs abandoned: an operator cancel outlasted both grace periods and the running attempt was taken from the actor. Recorded by `mark_abandoned` itself on both backends; a shutdown interrupts instead and never produces it. `TaskQAbandonedJobs` reads this series. | yes |
| `taskq.cancellation.requested` | n/a | n/a | Incremented once per `JobsClient.cancel()` call regardless of outcome. | unconditional |
| `taskq.cancellation.phase_transitions` | `1` | n/a | Cancel phase transitions (0→1, 1→2, etc.). | yes |
| `taskq.notify.received` | n/a | n/a | NOTIFY callbacks delivered from asyncpg on the listener connection (all channels' payloads, matching and not). | unconditional |
| `taskq.notify.reconnects` | n/a | n/a | Successful listener reconnects: PG connection churn on the NOTIFY path. Each increment is one dedicated connection the listener had to re-establish; a sustained rate is the NOTIFY-connection-failure story (an unstable direct DSN, see [troubleshooting.md](troubleshooting.md#5-notify-connection-failures)), not individual job trouble. | unconditional |
| `taskq.notify.cancel_received` | n/a | n/a | Cancel NOTIFY callbacks delivered to this worker (payload parsed, `type="cancel"`, `worker_id` matching this worker) and turned into cancel wakeups. | unconditional |
| `taskq.notify.payload_parse_failed` | `1` | n/a | NOTIFY payloads discarded because they did not parse to the expected JSON envelope. Dropping is the correct outcome for a channel TaskQ does not exclusively own, but a rising rate is not a quiet channel: it is a foreign writer or a schema change on the channel publishing bodies the envelope cannot decode. | unconditional |
| `taskq.cancel.notify_sent` | n/a | `schema` | `pg_notify` calls fired for running-job cancel requests (the fast path beside the heartbeat poll, which remains authoritative). | unconditional |
| `taskq.backpressure.errors` | n/a | `actor`, `kind` | Synchronous refusals raised at enqueue or workflow-run creation. `kind` is the bounded enum `max_pending` / `max_pending_lock_timeout` / `max_active_runs` / `max_active_runs_lock_timeout` (capacity admission; the workflow kinds put the workflow name in `actor`) or `unique_for_lock_timeout` / `idempotency_lock_timeout` (vanilla enqueue identity-serialization refusals, counted beside their typed errors, not capacity signals, so alerting keyed on the capacity kinds is not tripped by them). Workflow `unique_for` lock timeouts deliberately do not increment this counter; they emit `workflow_unique_for_lock_timeout` instead. | unconditional |
| `taskq.backpressure.capacity_refresh_failures` | `1` | `degraded`, `error_type` | Failed refreshes of the enqueue-side `actor_config` capacity cache. `degraded` is `"stale_snapshot"` (a previous snapshot is still being served) or `"no_snapshot"` (the cache never loaded and every enqueue is enforcing the `@actor` literal). `error_type` is the exception class name of the failed read. | unconditional |
| `taskq.deadline_exceeded_sweep.jobs_failed` | `1` | `actor` | Jobs failed by the deadline-exceeded sweep. | unconditional |
| `taskq.jobs.reclaimed` | `1` | `actor`, `disposition` | Running jobs reclaimed by the expired-locks sweep (the holder broke its liveness promise: lease expiry or heartbeat timeout). `disposition` is the code-fixed enum `repended` (attempts remained, the row went back to pending on its retry curve), `crashed` (budget exhausted, terminal), `cancelled` (a cancel request was in-flight when the holder died: the honest terminal label), plus `unknown`, the fallback a post-update status no CASE branch writes counts under, so map/code drift shows up as its own series instead of rolling the reclaim batch back. The per-actor crash split beside the sweep-name total `taskq.maintenance_leader.sweep_rows`; recorded once per (actor, disposition) pair after the sweep's transaction, by the Postgres sweep and the in-memory twin alike. | unconditional |
| `taskq.jobs.caller_page_deferrals` | `{row}` | `actor` | Crashed-reclaim deferrals granted to a caller-held page: the expired-locks sweep found an expired running row still carrying the caller page's hold mark and granted it one lease instead of reclaiming. The mark counts only AFTER the caller's page commits — while the transaction is open its row lock and uncommitted mark are invisible, and the sweep steps over the row. A steady rate is a fleet carrying caller transactions longer than the claim lease — the pages it cannot renew — and it is the benign counterpart of `taskq.jobs.reclaimed`, which counts the crashes. Aggregated per actor after the sweep's transaction; a deferral-only pass writes no `job_attempts` row, no `job_events` row and fires no wake notify, and the sweep's `int` return counts reclaimed rows only. | unconditional |
| `taskq.jobs.dead_letter_classified` | `1` | `verdict` | Legacy dead-letter episodes the closed-episode prune resolved to a `source_in_hot_jobs` verdict, by verdict: `prune_ready` (the source row has left hot `jobs`, so the episode was deleted in the same batch) or `retained` (the source is still hot, so the episode was parked `TRUE` and leaves both candidate indexes until the source departs). Counted only after the prune batch's transaction commits, so a rolled-back batch never reports progress; a batch that resolved nothing counts nothing. A steady `retained` rate beside a `taskq.jobs.dead_letter_prune_backlog{state="unverified"}` that never falls is a legacy estate draining at the batch bound; a `retained` rate with no falling backlog means those episodes' sources never leave hot `jobs`. The one `dlq-legacy-classified` log line per non-empty batch carries the same numbers without a scrape. | unconditional |
| `taskq.workflows.chain_barrier.settled` | `1` | `outcome`, `seat` | Chain barriers settled. `outcome` is `released\|failed_parent\|flow_dead\|cancelled_source`; `seat` is `reactive\|healer`. `cancelled_source` is the terminal, not a fence: the barrier's chain source was cancelled, so the run can never drain it — the barrier is cancelled under the same `CancelledByCancelledParent` contract the sweep uses for unreachable joins. Published strictly AFTER the settling transaction commits, so a rolled-back settle reports nothing; the matching `wf.chain_barrier_settled` log line names the schema, the outcome, the seat and a bounded sample of the settled barrier and run ids. | unconditional |
| `taskq.dispatch.failures` | `1` | `queue`, `error_type` | Dispatch rounds that raised before returning a claim set. A producer failing every round is otherwise silent on every dispatch signal: indistinguishable from an idle queue. `error_type` is the exception class name, separating a self-healing failure class (a lock timeout, a connection reset) from a permanent one (an auth failure, schema drift). | yes |
| `taskq.dispatch.budgeted_round_failures` | `1` | `stage` | Budgeted multi-queue dispatch rounds that failed before completing, tagged by bounded stage (`acquire`, `resolve_state`, `pass1`, `pass2`). Partial autocommit claims committed before the failing queue are still handed to local consumers via `BudgetedDispatchError`. | yes |
| `taskq.worker.queue_claims` | `1` | `queue`, `tranche` | Jobs claimed by a worker running budgeted dispatch, split by bounded queue label (100-queue / `_other_` cap) and `tranche` (`reserved` or `elastic`). | yes |
| `taskq.dispatch.corrupt_rows` | `1` | `queue`, `column` | Claimed rows whose jsonb columns refused to decode to the row contract, counted in the dispatch round's per-row decode path. `queue` is capped (like `taskq.dispatch.failures`); `column` is a closed set: `payload`, `metadata`, `progress_state`, `result` (or `unknown`, when the failing column cannot be determined). Each counted row is terminally failed in the same round with `error_class='CorruptJobDataError'`, so a poisoned row is visible here instead of as a producer loop that keeps dying on the unexpected-failure backstop: any non-zero rate is a producer writing garbage rows (schema drift, an interop writer). | yes |
| `taskq.enqueue.dedups` | `1` | `dedup_reason` | Enqueue dedup hits (an enqueue returned an existing row instead of writing one). `dedup_reason` is a bounded enum of three: `unique_for`, `idempotency_key`, or `zombie_ack_lost` (the first attempt committed its row but died before its acknowledgement; the retry's INSERT hit the committed row, and the identity stays pinned to that zombie's job id instead of erroring for work that succeeded). The per-hit log lines are budget-bounded at batch scale; this counter is the rate signal that survives the bound. | yes |
| `taskq.heartbeat.misses` | `1` | n/a | Heartbeat renewal failures (a tick whose renewal statement failed on a transient Postgres error). A miss is this counter plus the `heartbeat-tick-failure` log line only: no `job_events` row is written for it, although the schema's column comment lists a `heartbeat_miss` kind: the kinds actually written are `state_change`, `cancel_request` and `progress`. | yes |
| `taskq.heartbeat.lease_renewal_skipped` | `{row}` | `at_risk` | Due job-lock leases one heartbeat beat stepped over because another transaction held the row (the lock-first renewal's `SKIP LOCKED` winner set). The statement splits the skipped set per row, so each row is attributed to its own class: `at_risk="true"` means THAT row's earliest reclaim deadline — its lock lease, or an active per-job `heartbeat_timeout` when that is sooner — will lapse before the next beat can renew it; that is the caller-owned-transaction shape (`emit_batch(..., conn=)`) that makes `TaskQRunningLeaseExpired` page intentionally. Recorded on every committed beat; a rolled-back beat records nothing. The structured counterpart is the `heartbeat-lease-renewal-skipped` WARNING, which fires when an at-risk skip appears and then at most once a minute while the hold persists (the counter stays exact regardless). | yes |
| `taskq.worker.slot_pool.acquire_failures` | `1` | `error_type` | Bounded acquires from the per-slot transaction pool that failed (timeout or connection error); infrastructure, not a job outcome: the claimed job is left for lock-lease reclaim. `error_type` is the exception class name; the per-occurrence job id and full error stay in the `slot-pool-acquire-failed` log event. | yes |
| `taskq.leader.election_attempts` | `1` | n/a | Leader election attempts. | yes |
| `taskq.leader.election_failures` | `1` | n/a | Election attempts that did not win the lock. | yes |
| `taskq.error_reporter.failures` | `1` | `reporter_type` | `ErrorReporter` invocation failures. | yes |
| `taskq.progress.publish_failures` | `1` | `channel`, `error_type` | Redis publish failures for progress fanout. `channel` is `per_job`, `root` (a fan-out tree's root-tree channel), or `global`; `error_type` is the exception class name. Never a job or root id, so the series set stays bounded however many trees a fleet runs. | yes |
| `taskq.ratelimit.refund_failures` | `1` | `bucket`, `backend`, `error_type` | Rate-limit refund/rollback failures and in-flight acquires abandoned at their settlement bound or failed without a recoverable decision. `error_type` is the exception class name (`TimeoutError` for a step that exceeded its slice of the composition's 5 s shared cancellation-cleanup envelope — the slice, not the envelope, is on the matching log line's `timeout_seconds`). `backend` names the store that actually holds the unrefunded spend (`redis`, `postgres`, `memory`, or `unknown` for a custom `AcquiredResource`), not the configured preference. The `bucket` label is capped: the first 100 distinct non-partition names a process sees keep their series, later names collapse onto `_other_`, and tenant-partition bucket names always use `_other_`; on rollback/release and cancellation-settlement paths, per-bucket attribution also rides the `ratelimit-rollback-failure`, `ratelimit-cancel-inflight-timeout`, and `ratelimit-cancel-inflight-error` log lines. | yes |
| `taskq.ratelimit.denials` | `1` | `backend` | Rate-limit decisions that denied admission. Bucket names are not a dimension (caller-controlled cardinality). | yes |
| `taskq.ratelimit.acquire_dependency_failures` | `1` | `error_type` | Rate-limit acquires that failed on a store dependency (Redis or the PG fallback): failed closed as denials on the active dispatch path, or settled with a store error while their caller was cancelled (a `ratelimit-cancel-inflight-error` warning beside it names the bucket). An availability signal, distinct from `taskq.reservation.denials` (admission decisions). Read the two together before scaling a bucket; `error_type` is the exception class name. | yes |
| `taskq.reservation.denials` | `1` | `source` | Reservation/rate-limit admission denials surfaced to a worker handler. `source` is `reservation` or `rate_limit`. Bucket names are not a dimension. | yes |
| `taskq.queue.partition_denials` | `1` | `queue`, `reason` | Per-partition admission denials: a claimed row's tenant partition (one per `(queue, fairness key)` pair) had no free slot, or the worker's own tracked-partition guardrail refused a new partition. `queue` is capped like every queue label; `reason` is `concurrency` (the budget is fully held, so the job's re-pend clears when a holder releases) or `key_capacity` (this worker is at `TASKQ_MAX_PARTITION_RESERVATIONS` and has no currently idle partition to reclaim; raising it, reducing active fairness-key cardinality, or letting idle partitions age out admits a NEW partition). The partition itself is deliberately not a dimension: its identity comes from a caller-controlled fairness key, and the denial's `queue-partition-denied` log line carries the queue plus a truncated key digest instead. On the vanilla path, `taskq.reservation.denials` also aggregates the same denial by `source`; the workflow gate keeps its established `taskq.ratelimit.denials` aggregate. | yes |
| `taskq.queue.partition_capacity_reconciliations` | `1` | `queue`, `outcome` | Attempts to bring one tenant partition's `reservation_slots` rows in line with the queue's stored `max_concurrent_per_key`. `outcome` is `created`, `grown`, `shrunk` or `unchanged` (the rows now match the budget), `rejected` (the `queues`-row authority fence refused a stale budget, so the worker re-reads instead of writing it) or `retired` (the queue no longer carries a budget, so the bucket drained). A sustained `rejected` rate is an operator changing the cap faster than the fleet's config refresh follows; `retired` on a queue nobody cleared means a `queues` row is being deleted underneath running work. `queue` is capped; the partition is not a dimension. | yes |
| `taskq.sub_enqueue.failures` | `1` | `actor`, `error_type` | Sub-enqueue flush failures after the parent job committed: each counted unit is one child job that was reported as enqueued but was not. `actor` is the parent's actor; `error_type` is the exception class name. | yes |
| `taskq.worker.loop_stall_attributions` | `1` | `actor`, `kind` | Event-loop scheduling stalls attributed to the synchronous work holding the interpreter while the loop could not schedule, recorded by the lag watchdog's daemon thread at the warn and trip tiers. `kind="blocking_call"`: a synchronous call that released the GIL (I/O wait, a subprocess); `kind="gil_held"`: synchronous work that held it (a C extension without GIL release, or a hot pure-Python loop). `actor` names the registered actor whose frame sat under the stall, or the `_other_` overflow when no registered actor appeared in the sampled stack. See [The watchdog family](#the-watchdog-family). | yes |
| `taskq.pruned.jobs` | `1` | `actor`, `status` | Jobs moved from `jobs` to `jobs_archive` by the prune sweep (Sweep 5). | yes |
| `taskq.archived.jobs` | `1` | `status` | Same prune-sweep event, status-only view (no actor dimension). | yes |
| `taskq.expired_archive.jobs` | `1` | `status` | Jobs hard-deleted from `jobs_archive` by the archive expiry sweep (Sweep 6). | yes |
| `taskq.maintenance_leader.sweep_rows` | n/a | `sweep_name` | Rows affected per sweep tick. | yes |
| `taskq.maintenance_leader.sweep_timeouts` | `1` | `sweep_name` | Sweep calls aborted by a deadline or server-side statement cancel, and gauge-sampler reads that did not complete for ANY reason (the sampler `sweep_name`s are `queue_depth` / `backlog_detection` / `actor_backlog` / `reservation_slots` / `queue_partitions` / `wf_progress` / `chain_barriers` / `terminal_hooks` / `cancel_pending` / `retry_ladder` / `ratelimit_buckets` / `queue_paused` / `dead_letter` / `cron_disabled`). A non-zero rate means work is being aborted or going unobserved, not completing slowly. `dead_letter` covers both dead-letter sampler reads in the queue-depth tick — the open-episode sample and the prune-backlog sample; the corresponding `dead-letter-*-sampling-failed` log events name which read failed. `cron_disabled` covers the periodic cron disabled-schedule gauge sample (`cron-disabled-sampling-failed`), on whose failure both disabled-schedule gauges clear to absent until sampling recovers. | yes |
| `taskq.leader.lock_contention` | `1` | `lock` | Advisory-lock acquisitions lost to another session, recorded by the losing side. | yes |
| `taskq.cron.lock_contention` | `1` | n/a | Cron ticks that returned without firing because another session held the cron advisory lock. A sustained rate equal to the tick rate means cron is not running anywhere (a partitioned holder never releasing the transaction-scoped lock); a brief low rate is leader-handover overlap. | yes |
| `taskq.cron.budget_deferrals` | `1` | `actor` | Cron fires deferred because the tick's funded factory budget had no fundable grant left for them: a schedule planned ahead consumed the budget, or the leftover fell below the minimum fundable grant. A brief burst is catch-up draining in tick-sized batches; a SUSTAINED rate means one schedule's payload factory is monopolizing the tick budget every tick: a slow-but-successful factory never strikes and never auto-disables, so its peers retry every tick without ever being funded (delayed, not lost; the deferral advances `next_fire_at` one leader tick). Per-schedule attribution is on the `cron-fire-budget-deferred` log line; the operator resolution (tighten `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` below the monopolizer's duration, or raise `TASKQ_DISPATCHER_COMMAND_TIMEOUT`) is the cron guide's tick-budget section and the `TaskQCronBudgetDeferrals` runbook. The `actor` label is capped like `taskq.cron.consecutive_failures`. | yes |
| `taskq.cron.skipped_slots` | `1` | `actor` | Cron schedule occurrences a fire attempt DROPPED because the schedule's `next_fire_at` fell behind `now() - TASKQ_CRON_CATCH_UP_WINDOW`: fires the system could not even attempt, counted in FIRE UNITS (a `*/5` schedule reported as 3 is three dropped fires, the unit the runaway predicate compares against the cron period). One increment per fire attempt carrying that attempt's full drop count; skipped slots are never replayed (the recompute lands `next_fire_at` in the future), so the count IS the record of what was dropped — except when the count walk's tick-budget slice expired mid-backlog (a fleet-down backlog too deep to count inside the tick): the `cron missed slots skipped` warning then flags `skipped_slots_partial=true` and the count is a floor, which the runaway predicate tolerates (a backlog that deep is past any period). This is the producer side of the runaway-fan-out detection — the system admitting it is losing the race; the clearance predicate itself is the fires-vs-clearance SQL in `src/taskq/insights.py` (the `taskq.insights` module). Read beside `taskq.cron.slots_behind` (the depth) and `taskq.cron.budget_deferrals` (a different, budget-shaped lag). Emitted from the tick's commit-gated emission, so a rolled-back tick (whose owed slots are re-attempted) reports nothing. The `actor` label is capped like `taskq.cron.consecutive_failures`. `TaskQCronSkippedSlots` reads it. | yes |
| `taskq.cron.fired_to_paused_queue` | `1` | `actor` | Cron fires whose enqueued jobs landed on a PAUSED queue. Pause holds claims, not production, so a schedule keeps firing onto a paused queue and its backlog grows by design; a sustained rate is a production loop running into a deliberate hold, which the operator resolves by resuming the queue or disabling the schedule. Emitted from the commit-gated emission (a rolled-back tick reports nothing); the `cron fired to paused queue` log line carries the schedule id and queue name. The `actor` label is capped like `taskq.cron.consecutive_failures`. | yes |
| `taskq.schedule.bulk_drain_timeouts` | `1` | `operation` | Foreground schedule bulk-drain batches (`disable_schedules_for_actors`, `recover_auto_disabled_schedules`, or `prune_orphan_schedules`) aborted by a deadline or server-side statement/transaction timeout. Intentionally separate from `taskq.maintenance_leader.sweep_timeouts` so retryable foreground client drains do not fire the maintenance-leader `TaskQSweepTimeouts` alert. Paired with the `schedule-bulk-drain-aborted` warning log (which carries committed batch progress, exception detail, and PostgreSQL `sqlstate` when available); re-running the operation converges idempotently. | yes |
| `taskq.jobs.interrupted` | `1` | `actor`, `hold` | Running attempts released back to the fleet by a worker shutdown (`mark_interrupted` landed). The spent attempt stands: the attempt did start executing, so its increment is NOT refunded (see `interrupt_count` and the release contract in [cancellation.md](cancellation.md)). `hold` buckets the release by whether the row was parked behind a hold (`">0"`, the actor was still running when the graces expired) or re-pended immediately (`"0"`), the split an operator reads to see whether deploys are interrupting responsive or unresponsive actors. Counted once per released claim: a shutdown release can be observed twice (the write that closed the claim and the read-back that proves a committed write whose acknowledgement was lost), and the increment belongs to the claim, not the observation. | yes |
| `taskq.jobs.interrupted_noop` | `1` | `actor` | `mark_interrupted` calls declined by the fence (the row is no longer this worker's running row at the attempt epoch, or an operator cancel is in flight, which wins). A silent no-op on a release path would otherwise hide a release that did not land, so the fenced-out arm has its own counter; `actor` is empty when the fenced-out read cannot attribute one. Note that a post-commit retry after a lost acknowledgement also fences out and increments this counter, while read-back recovery still confirms the landed release and increments `taskq.jobs.interrupted` once for the claim; read this counter beside `terminal-write-ack-lost-recovered` to separate a recovered retry fence from an unlanded release. | yes |
| `taskq.progress.flush_failures` | `1` | `stage`, `error_type` | Progress flush failures to Postgres, by stage. `stage="per_job"`: one job's flush UPDATE failed, that job's progress since the last flush is lost; `stage="pool"`: a pool could not be obtained at all (the loop-level getter failed, or the per-job acquire failed or was exhausted), so every job's progress is lost; `stage="workflow_node"`: a workflow node's `ProgressEmitter` flush or close wait/drain failed, so that node's buffered progress was lost. Keeping these stages distinct lets alert rules separate pool-wide outages from single-job or workflow-node losses. `error_type` is the exception class name. | yes |
| `taskq.maintenance_leader.sweep_unexpected_errors` | `1` | `sweep_name` | Sweep batches aborted by an error outside the deadline family (a constraint violation, a connection reset, any fault that is not a statement cancel). The deadline family lands on `taskq.maintenance_leader.sweep_timeouts`; everything else that aborts a prune-family batch lands here, because the sweep's row counters and success stamps only move on success, so a drain stopped by this class reads healthy on every other plane. One increment per aborted batch; the first aborted batch ends the sweep attempt, so the rate tracks the prune retry ladder. `TaskQSweepUnexpectedErrors` reads it. | yes |
| `taskq.worker.loop_unexpected_errors_total` | `1` | `loop` | Unexpected (non-transient) errors tolerated by a long-lived loop's backstop (`UnexpectedLoopErrorGuard`): the leader maintenance loops, the worker producer, queue-cap refresh, and progress flush loops. The guard re-raises after its consecutive-failure budget, so every increment is an error the loop chose to survive - per its own description, "anything above zero warrants investigation: either PG produced a shape the transient set should learn, or the loop has a bug." Prescribe the alert at > 0, not at a rate. | yes |
| `taskq.ratelimit.reclaim_drain_failures` | `1` | `error_type` | Failures of the keyed-reservation slot-row reclaim drain: a persistently failing drain strands `reservation_slots` rows, a STORAGE signal (the backlog forms on `taskq.ratelimit.reclaim_pending`). Distinct from `reclaim_heal_failures`, which is an AVAILABILITY signal; the two never share a counter. `error_type` is the exception class name. | yes |
| `taskq.ratelimit.reclaim_drain_rows` | `1` | n/a | Rows deleted by the keyed-reclaim drain, `reservation_slots` slot rows and `rate_limit_buckets` bucket rows alike (RETURNING-confirmed). | yes |
| `taskq.ratelimit.reclaim_heal_failures` | `1` | `error_type` | Failures of the acquire-path re-materialisation heal for keyed buckets whose slot rows a sibling worker's drain deleted: a failing heal denies new admissions for that bucket, an AVAILABILITY signal, the opposite polarity of `reclaim_drain_failures` (storage). `error_type` is the exception class name. | yes |
| `taskq.jobs.cancels_actored` | `1` | `actor` | Operator cancel requests this WORKER observed in its cancel-poll and began acting on, per actor: the executing side of the cancel story. `taskq.cancellation.requested` counts what the ISSUING process incremented — a `taskq jobs cancel` CLI call exits after writing the row, so the issuer's increment dies with it and the scrape shows nothing; this counter moves on the worker whose heartbeat poll is the durable surface, so the same cancel is visible in the worker scrape after the issuer is gone. One increment per cancel (the first observation: the cooperative arm, or the PG fast-advance when the request was first seen already-escalated); the ladder's re-walks record nothing. Read beside `taskq.jobs.cancel_pending` for how many are still in flight. | yes |
| `taskq.workflows.wf_not_draining` | `1` | `error_class` | The proven non-drainage refusals (§5.4's own durable proof: a committed terminal `failed` root behind an exhausted child failure, with an exact parked source still holding un-emitted work — including a first-page park with no committed cursor). One instrument, TWO seats — the failure cascade's own transaction and the maintenance derivation's failure arm — both emitting the same attribute contract: `error_class` is always the `WorkflowNotDrainingError` constant, so an alert filtered on it sees every refusal from either seat. A healthy parked source (ordinary saturation, nonterminal retries, a draining run) never moves it. | yes |
| `taskq.admin.sse.rejections` | `1` | `topic`, `surface`, `reason` | SSE connection attempts refused at a capacity boundary, by cause. `reason` separates the three refusals operators act on differently: `sse_cap` (the endpoint's SSE permit budget — process-wide for the admin families, per mounted router for progress — HTTP 503 with `Retry-After` on the admin surface, HTTP 429 on the progress surface), `listen_cap` (the pool's dedicated LISTEN budget was full), and `pool_saturated` (the pool itself had no capacity to spare for a LISTEN connection — which a `max_size=1` pool that cannot spare one at all also maps to, so a 1-connection pool reads as contention only in that precise sense). Recorded at the shared slot helpers every SSE endpoint uses. Same closed label vocabulary as `taskq.admin.sse.connections`, so the two join: rejections rising beside connections pinned at the applicable aggregate cap is saturation; rejections alone with headroom under the cap indicates an absorbed burst on `surface="admin"` or a single progress mount, whereas on a host with multiple progress mounts one saturated mount can reject while aggregate connections sit below the aggregate cap. Recorded in the admin process; exported on the admin's `/jobs/health/metrics`. | yes |

| `taskq.admin.sse.listen_degradations` | `1` | `topic`, `reason` | SSE streams that degraded to short-lived polling instead of holding a dedicated LISTEN connection, by cause (`listen_cap`: the pool's LISTEN budget was full; `pool_saturated`: the pool had no capacity to spare; `listener_stopped`: a granted LISTEN listener stopped or exhausted its reconnect budget mid-stream and released its lease to continue polling). A degradation is not a rejection — the stream still serves, on bounded pool checkouts per tick instead of a LISTEN feed — so no refusal is counted and this counter is the only visible trace of live updates quietly slowing down. Recorded in the admin process; exported on the admin's `/jobs/health/metrics`. | yes |

One counter outside this table's worker/producer population: `taskq.admin.audit.record_failed` (admin-UI audit rows that could not be recorded after a backend-mediated mutation) is detailed in [admin-ui.md's Audit trail section](admin-ui.md#audit-trail).

!!! tip "Which job is starving? The denial counters live on the row"

    The denial counters above are fleet-wide rates: they tell you the fleet is shedding
    admissions, not which job has been waiting. Because an admission denial writes no
    `job_events` and no `job_attempts` row (per-denial rows grow without bound under
    sustained contention); the per-job record is the aggregated `rate_limit_blocked_count`
    column on `jobs` (and `snooze_count` for actor-requested deferrals). Query it when one
    job is mysteriously slow while the fleet looks healthy:

    ```sql
    SELECT id, actor, rate_limit_blocked_count, snooze_count, scheduled_at
    FROM {schema}.jobs
    WHERE status = 'scheduled' AND rate_limit_blocked_count > 0
    ORDER BY rate_limit_blocked_count DESC
    LIMIT 50;
    ```

### Histograms

| Metric name | Unit | Attributes | Description |
|---|---|---|---|
| `messaging.process.duration` | `s` | `actor`, `queue`, `outcome` | Job execution duration from dispatch to the attempt's end, labelled with the same `outcome` as `messaging.client.consumed.messages` (`succeeded` / `failed` / `cancelled` / `scheduled`), so a `start_to_close` timeout, which lands at exactly the budget, or a failure does not drag the success percentiles. Buckets: 5 ms – 600 s, seconds-scaled (the percentile reads the ops playbook prescribes need unit-scaled boundaries, not the SDK's unit-agnostic defaults). |
| `taskq.dispatch.duration` | `s` | `queue` | Batch dispatch SQL query latency (SQL execution only). Buckets: 1 ms – 5 s, seconds-scaled so `TaskQDispatchLatencyHigh`'s 50 ms threshold quantiles against real sub-50 ms data. |
| `taskq.dispatch.pool_acquire_duration` | `s` | `queue` | Seconds a dispatch round spent waiting for a dispatcher connection (pool wait, no SQL), kept out of `taskq.dispatch.duration` so a pool-exhausted pod cannot inflate the query-latency percentiles. Buckets: 1 ms – 30 s, seconds-scaled. |
| `taskq.dispatch.budgeted_round_duration` | `s` | n/a | Wall-clock duration of one single-checkout budgeted multi-queue dispatch round (including pool acquisition wait, queue-state resolution, Pass 1, and Pass 2). Recorded on success and failure alike from a `finally` block; compare against `taskq.dispatch.pool_acquire_duration` to separate pool wait from SQL execution. |
| `taskq.jobs.queue_wait_seconds` | `s` | `actor`, `queue` | Seconds a job waited between becoming eligible (`scheduled_at`) and being claimed (`started_at`), both server-clock stamps on the dispatched row. Recorded once per dispatch, retries and re-pends included: the per-job companion of the sampled `taskq.jobs.oldest_pending_age_seconds`, which only shows the head of the line. Buckets: 1 ms – 1 h, seconds-scaled (the p99 read the playbook prescribes needs sub-second buckets for healthy fleets). |
| `taskq.lock.expires_in_seconds` | `s` | n/a | Lease remaining on this worker's job locks at the moment the heartbeat renewed them: `lock_lease` minus the measured gap since the previous renewal (nothing on the first), so a late or failed tick lowers the sample and `TaskQLockExpiringSoon` can fire; 0 when the renewal landed after expiry. A healthy worker reads `lock_lease − heartbeat_interval`. Buckets: 0, 5, 10, 15, 20, 30, 45, 60 s. |
| `taskq.heartbeat.tick_duration_seconds` | `s` | n/a | Wall-clock seconds per heartbeat tick. Buckets: 0.5 ms – 10 s, seconds-scaled. |
| `taskq.worker.event_loop_lag_seconds` | `s` | n/a | Event-loop scheduling latency measured by the lag watchdog: seconds between the watchdog thread asking the loop to run a callback and the loop running it: one sample per landed beat (about one per `TASKQ_WATCHDOG_CHECK_INTERVAL` on a healthy loop, microseconds each) plus the stall observed at a trip. The continuous signal under the warn/trip thresholds: a rising p99 is a loop being blocked (a sync call without `asyncio.to_thread`, a GC pause, a saturated CPU) before it is blocked long enough to page; the lock-TTL histogram and `TaskQLockExpiringSoon` follow it. Buckets: 5 µs – 30 s, microsecond-to-seconds scaled so healthy microsecond beats and a multi-second stall are distinct series. See [The watchdog family](#the-watchdog-family). |
| `taskq.worker.loop_idle_fraction` | `1` | n/a | Sampled idle fraction of this worker's event loop, one sample per heartbeat window: the share of the watchdog's polls whose loop thread was parked in its idle selector wait. A sampled proportion, not a utilisation integral (sub-poll busy bursts invisible; unreadable frame samples count as not parked). Read beside the windowed stall tally: stalls attributed + low idle = a loop with no spare scheduling capacity; a healed worker's idle fraction recovers while its cumulative stall counts stand still. See [The watchdog family](#the-watchdog-family) and [the limits](#windowed-stall-tally-and-loop-idle-fraction). |
| `taskq.worker.shutdown_duration_seconds` | `s` | n/a | Wall-clock seconds from the first shutdown signal to clean worker teardown; recorded only on a clean exit (a watchdog trip force-exits without recording). |
| `taskq.maintenance_leader.sweep_duration_ms` | `ms` | n/a | Per-sweep-tick wall-clock duration. |
| `taskq.ratelimit.reclaim_drain_duration` | `s` | n/a | Wall-clock duration of one keyed-reservation reclaim drain statement. Recorded on success and failure alike (the caller passes it from a `finally`), so a timeout that aborted the drain still leaves a duration sample. |

### Reading percentiles off the served buckets

The seconds-scaled boundaries above are an approximation contract, and the
approximation is bounded, not magic: `histogram_quantile` interpolates
linearly inside the bucket whose cumulative count contains the rank, so the
served quantile's error against the true quantile is bounded by the WIDTH of
that containing bucket - never zero, and largest when the distribution's mass
piles up against a boundary. Measured against synthetic distributions with
known order statistics served through the Prometheus bridge, the
approximation error stays within the containing bucket's width:

| Read | True p99 | Served p99 | Error | Bounded by |
|---|---|---|---|---|
| `taskq.dispatch.duration` (healthy ~12 ms fleet, 1% tail to 900 ms) | ~37 ms | ~49.8 ms | ~13 ms | the (25, 50 ms] bucket's 25 ms width |
| `taskq.jobs.queue_wait_seconds` (healthy sub-second, 2% stragglers ~45 s) | ~45.0 s | ~45.0 s | ~0.03 s | the (30, 60 s] bucket's 30 s width |
| `taskq.lock.expires_in_seconds` (healthy lease 60 s − 10 s cadence) | ~50.0 s | ~59.9 s | ~9.9 s | the (45, 60 s] bucket's 15 s width |
| `taskq.worker.event_loop_lag_seconds` (healthy ~20 µs beats, one 2 s stall) | ~77 µs | ~94 µs | ~17 µs | the (50, 100 µs] bucket's 50 µs width |

Three consequences operators should know:

- **The sub-millisecond event-loop range has real resolution, but the read is
  the TREND.** Healthy ~20 µs beats spread across five boundaries below 1 ms;
  a p50 reads within tens of microseconds of truth. The relative error at that
  scale is large (tens of percent) and the histogram is not a stopwatch - the
  documented read ("a rising p99 is a loop being blocked") and the clean
  separation of a multi-second stall from the healthy mass are what it
  guarantees.
- **Alert thresholds on quantiles sit at bucket boundaries by design.**
  `TaskQDispatchLatencyHigh`'s 50 ms threshold IS the `le="0.05"` boundary:
  dispatch mass strictly below it cannot quantile to 50 ms or above (the
  healthy worst case quantiles to ~49.75 ms), so the rule fires exactly when
  dispatches cross the 50 ms bucket - and never on a healthy fleet, however
  large. The review suite proves both directions on marginal shapes in
  promtool.
- **A threshold that coincides with a HEALTHY cadence's steady-state bucket
  false-pages.** `TaskQLockExpiringSoon`'s 30 s line is the `le="30"` bucket
  edge: a healthy configuration whose `lock_lease − heartbeat_interval` lands
  in (20, 30] s (e.g. heartbeat 5 s with the 33 s cascade-floor lease)
  quantiles to ~29.9 s and pages forever. See the
  [TaskQLockExpiringSoon runbook](runbooks.md#taskqlockexpiringsoon) for the
  arithmetic and the override.

### Observable gauges (polled)

| Metric name | Unit | Attributes | Description |
|---|---|---|---|
| `taskq.queue.depth` | `1` | `queue` | Pending and scheduled jobs per queue. Sampled by the leader every 15 s; the 100 deepest queues keep their series, the rest collapse onto one `_other_` series carrying their SUMMED depth (a bookkeeping total: the unserved join excludes it, see [Dimension cardinality](#dimension-cardinality)). |
| `taskq.queue.live_workers` | `1` | `queue` | Workers whose `last_seen_at` is inside the liveness window (`TASKQ_ADMIN_WORKER_LIVENESS_SECONDS`), per queue they subscribe to, sampled in the same leader tick as `taskq.queue.depth`, same cap (the overflow collapses onto one `_other_` series carrying the SUMMED worker count — bookkeeping, not alertable: the two gauges' `_other_` sets differ, see [Dimension cardinality](#dimension-cardinality)). A queue with depth and no live worker is unserved (`TaskQQueueUnserved`); a dead-but-unswept worker row does not count. |
| `taskq.queue.paused` | `1` | `queue` | `1` while operators have paused the queue (`queues.paused_at` is set), `0` while it runs, one series per configured queue, sampled in the same leader tick as `taskq.queue.depth` with the same cap. Pause stops **new claims** only: running jobs finish and cron keeps producing onto a paused queue, so a paused queue's depth climbs by design. Treat this as the suppression term on the queue alert rules — rising depth on a paused queue is intentional, not starvation — and pair it with `taskq.queue.paused_age_seconds` to catch a pause nobody remembered to lift. See [Pausing a queue](ops.md#pausing-a-queue). |
| `taskq.queue.paused_age_seconds` | `s` | `queue` | Seconds since the queue was paused, for paused queues only (a running queue has no series — a `0` would read as "just paused"). Same tick and cap as `taskq.queue.paused`. Alert on the age: a queue paused for hours is usually an operator error, and once the pause flag suppresses the starvation rules nothing else reports the backlog behind it. |
| `taskq.reservation.slots_used` | `1` | `bucket` | In-use reservation slots per rate-limit bucket. Sampled by the leader every 15 s. The tenant-partition namespace (`taskq:global:partition:*`) is **excluded**: one bucket per tenant would mint one series per tenant on every worker restart. Partition occupancy is reported queue-only by the three gauges below. |
| `taskq.queue.partition_active_count` | `1` | `queue` | Tenant partitions of a round-robin queue that hold at least one live leased slot, per queue, sampled by the leader on the same 15 s tick as `taskq.reservation.slots_used` (capped like every queue-keyed gauge: the 100 highest keep their series, the rest collapse onto one `_other_` series carrying their summed value). A partition is one fairness key; its identity is never a label. A partition idle long enough for its bucket to be reclaimed simply stops counting. |
| `taskq.queue.partition_saturated_count` | `1` | `queue` | Tenant partitions of a round-robin queue holding their whole `max_concurrent_per_key` budget, per queue, same tick and cap. These are the partitions whose next claim the claim-time damper refuses; a queue carrying no budget reports none. Climbs with a growing tenant, falls when holders release. |
| `taskq.queue.partition_held_slots` | `1` | `queue` | Leased reservation slots held across a round-robin queue's tenant partitions, per queue, same tick and cap. Read it beside the queue's `max_concurrent` cap to see how much of the queue the tenants are actually spending, and beside `taskq.queue.partition_saturated_count` to tell "one big tenant" from "many small ones". |
| `taskq.reservation.run_holds` | `1` | `state` | Root-coupled run-reservation slot holds (`run_reservations`; a multi-bucket run contributes one hold per bucket), split by `state`: `live` (the run's root is still live, or its graph is still unwinding under a cooperative cancel) and `reclaimable` (the run is over and its graph has drained, so the reclaim sweep should free it). Sampled by the leader every 15 s on workflow-capable backends. The per-bucket `taskq.reservation.slots_used` cannot tell a fully occupied fleet from one whose reclaim keeps failing; a non-zero `reclaimable` that does not fall is that failure. |
| `taskq.reservation.oldest_reclaimable_run_hold_seconds` | `s` | n/a | Age in seconds of the oldest reclaimable run-coupled hold (`0` when none is due). Climbing while `taskq.reservation.run_holds{state="reclaimable"}` stays non-zero means the reclaim sweep is not landing. Sampled with the split above. |
| `taskq.maintenance_leader.is_leader` | `1` | `worker_id` | `1` on the elected leader pod, `0` on all others. |
| `taskq.cron.disabled_schedules` | `1` | n/a | Count of all currently disabled cron schedules (`enabled = false`), covering failure-count auto-disables (`disabled_by = 'auto'` with `last_fire_error` set), bulk lane teardowns via `disable_schedules_for_actors` (`disabled_by = 'auto'` with `last_fire_error IS NULL`), deliberate operator pauses (`disabled_by = 'operator'`), and disabled-at-birth rows (`disabled_by IS NULL`). Sampled on the leader's periodic metrics cadence (`TASKQ_QUEUE_DEPTH_INTERVAL`) and immediately on auto-disabling cron ticks; cleared to absent (no series) on leader demotion or sampler read failure. |
| `taskq.cron.failure_disabled_schedules` | `1` | n/a | Count of cron schedules auto-disabled by consecutive fire failures (`enabled = false AND disabled_by = 'auto' AND last_fire_error IS NOT NULL`). Excludes intentional operator pauses (`disabled_by = 'operator'`) and bulk lane teardowns via `disable_schedules_for_actors` (which clear `last_fire_error = NULL`). Backs the `TaskQCronScheduleDisabled` alert. Sampled on the leader's periodic metrics cadence (`TASKQ_QUEUE_DEPTH_INTERVAL`) and immediately on auto-disabling cron ticks; cleared to absent (no series) on leader demotion or sampler read failure. |
| `taskq.cron.slots_behind` | `1` | `actor` | How far behind its schedule a cron actor's fire was when it skipped, in FIRE UNITS (a `*/5` schedule reported as 3 was three dropped fires deep): the depth companion of `taskq.cron.skipped_slots`. Per actor, the most recent committed cron tick's worst schedule depth; a clean fire re-observes the actor at 0, so a depth that keeps climbing period over period is the runaway fan-out compounding, and one that decays to 0 was a one-time drop. Published by the leader's cron tick only (the tick is the only place the drop is computed), so a non-leader process carries no series — the leader-observable pattern, like `taskq.cron.disabled_schedules`. The `actor` label is capped like `taskq.cron.consecutive_failures`. |
| `taskq.heartbeat.consecutive_failures` | n/a | n/a | Consecutive heartbeat tick failures for this worker (sample-on-scrape). |
| `taskq.notify.connected` | `1` | `schema` | `1` if this process's NOTIFY listener connection is healthy, `0` otherwise (sample-on-scrape). A `0` beside a rising `taskq.notify.reconnects` rate is a listener that cannot hold a connection; see [NOTIFY connection failures](troubleshooting.md#5-notify-connection-failures). |
| `taskq.worker.active_jobs` | `1` | n/a | Jobs in flight on this worker process: the OTel twin of the health socket's hand-rendered `taskq_active_jobs`, which no scrape reaches. One series per process; divide by `taskq.worker.max_concurrency` for utilisation. |
| `taskq.worker.max_concurrency` | `1` | n/a | This process's configured `TASKQ_MAX_CONCURRENCY`, the ceiling `active_jobs` saturates against. One series per process. |
| `taskq.worker.queue_reserved_slots` | `1` | `queue`, `state` | Per-queue non-borrowable reserved slot breakdown on a worker running budgeted dispatch (`state="used"` vs `state="free"`), bounded by the 100-queue / `_other_` label cap. |
| `taskq.worker.queue_elastic_occupancy` | `1` | `queue` | Per-queue occupancy currently drawn from the shared elastic pool (`max(0, occ[q] - reserved[q])`) on a worker running budgeted dispatch, bounded by the 100-queue / `_other_` label cap. |
| `taskq.jobs.running` | `1` | `actor` | Running jobs per actor, fleet-wide, sampled by every worker beside `taskq.jobs.by_status` from one grouped read over the running population. Which actors hold the slots while pending work waits; an actor with nothing running is absent, not 0. On `wf` this includes each live workflow run's root row, which holds no dispatch slot, so a `wf` series can be high while its steps are still admitted. |
| `taskq.jobs.oldest_running_age_seconds` | `s` | `actor` | Seconds since the oldest running attempt of each actor started (`started_at`, server clock), from the same grouped read as `taskq.jobs.running`. Running age past the actor's p99 (`messaging.process.duration`) with `taskq.jobs.timeouts` flat is an actor with no `start_to_close`: nothing will end the attempt, and `running_lease_expired` stays 0 while the heartbeat renews it. |
| `taskq.worker.slot_pool.connections_in_use` | `1` | n/a | Connections of the per-slot transaction pool currently held by dispatching jobs (reported only when the worker runs one). A pool pinned at its maximum with zero acquire failures is saturation: visible below the acquire-failure cliff. |
| `taskq.pool.connections_in_use` | `1` | `role` | Connections of one TaskQ-built role pool (`dispatcher`, `heartbeat`, `worker`) currently checked out. A role pinned at its ceiling is the saturation signal the acquire path only shows once callers start timing out; the per-slot pool keeps its own `taskq.worker.slot_pool.connections_in_use`. |
| `taskq.pool.reconnects_total` | `1` | `role` | Physical connections a TaskQ-built role pool opened *after* its first generation (warm set plus initial growth up to pool ceiling): idle recycling, `max_queries` cycling, and dropped backends. Each one pays a TCP connect, a TLS handshake and (on a managed identity) a token fetch, so a rate far above the configured `TASKQ_POOL_MAX_INACTIVE_LIFETIME` / `TASKQ_POOL_MAX_QUERIES` cadence is connection churn worth chasing. |
| `taskq.maintenance_leader.sweep_last_success_seconds` | `s` | `sweep_name` | Unix timestamp of each sweep's last successful call. `time() - this value` is sweep staleness; a value that never moves while the process runs is a stalled sweep. Both operands of that difference are wall clock (the stamp is taken from `time.time()`, Prometheus's `time()` is scrape-time wall clock), so a backward clock step mutes any staleness alert built on it for the catch-up window; see the clock-domain caveat in the [TaskQPromotionStalled runbook](runbooks.md#taskqpromotionstalled). |
| `taskq.maintenance_leader.sweep_batch_size` | `1` | `sweep_name` | Rows per committed batch each sweep is currently using. A value below `event_writer_batch_size` is the reduced (degraded) tier. |
| `taskq.maintenance_leader.sweep_batch_size_configured` | `1` | `sweep_name` | The batch size this worker's `event_writer_batch_size` configures for each sweep; emitted at the same call site as `sweep_batch_size` so the sweep-degraded alert compares the two label-matched. |
| `taskq.maintenance_leader.lease_expires_in_seconds` | `s` | n/a | Seconds until the leader lease expires, as stamped by the holder's last successful election or renewal (`leader_lease` seconds out, re-stamped every `heartbeat_interval`). Present only on the pod holding the lease and cleared on demotion, so a series that goes stale or vanishes is a leader that stopped renewing: the per-pod evidence behind the split-brain/no-leader alert. |
| `taskq.jobs.by_status` | `1` | `status` | Jobs per live status, counted exactly and sampled by every worker; terminal statuses are not sampled. A growing `scheduled` count next to a flat `pending` count is the promotion-stall signature. |
| `taskq.jobs.scheduled_count` | `1` | n/a | Count of `scheduled`-status jobs: the label-less twin of `taskq.jobs.by_status{status="scheduled"}`, sampled at the same tick. Exists so `TaskQScheduledBacklogGrowing` can compare a growth signal against `taskq.jobs.oldest_due_age_seconds` (also label-less) without a PromQL join modifier; a `status`-labeled series never matches a label-less one under vector `and`. |
| `taskq.jobs.oldest_due_age_seconds` | `s` | n/a | Seconds since the oldest scheduled job became due for promotion. Grows monotonically while promotion is stalled. |
| `taskq.jobs.actor_backlog` | `1` | `actor`, `queue` | Pending jobs per (actor, queue). No worker refuses to start because an actor's queue has no consumer: in a multi-worker fleet no supervisor can know what consumes a queue, so a misrouted actor piles up pending rows while every probe stays green. A queue-summed depth cannot tell that apart from a busy shared queue; this actor's own series rises while its queue-mates stay flat. Exact below the sampler's 1000-row per-pair cap and reading 1000 (a lower bound, never an under-count) at or above it (a series pinned at 1000 means "at least this deep"); the companion `oldest_pending_age_seconds` carries the part that grows without bound. |
| `taskq.jobs.oldest_pending_age_seconds` | `s` | `actor`, `queue` | Seconds since the oldest PENDING job became eligible, per (actor, queue). Depth alone is ambiguous: a deep queue that drains is healthy throughput, but an actor nobody consumes has a pending job whose age grows with wall clock. Distinct from `oldest_due_age_seconds`, which measures promotion (scheduled → pending) and reads 0 for pending work no consumer takes. Sampled from the same grouped snapshot as `actor_backlog`, so depth and age can never describe two different moments. When the per-actor read fails, both series go ABSENT for the interval: the honest state, never a stale value, and the failure counts on `taskq.maintenance_leader.sweep_timeouts` under `sweep_name="actor_backlog"`: an absent age series beside a rising timeouts rate is a dead sampler (the queue-depth alert's operand is gone, `TaskQSweepTimeouts` carries the truth), not a resolved alert. |
| `taskq.jobs.running_lease_expired` | `1` | n/a | Running jobs whose lock lease is past expiry (the zombie-running shape), with cancelling rows carved out **only while inside** the recovery grace ladder (`cancel grace + cleanup grace + 60 s` past `lock_expires_at`, the `RECLAIM_CANCEL_LADDER_SQL` the two recovery owners bind): both cancel carriers count — the `cancel_phase` column and, on a workflow node, the pre-column `metadata.cancel_phase` mark. A cancelling row past the whole ladder is counted, because at that point the cancel is stuck. The bound keeps the gauge non-zero across a leaderless window: this sampler runs on every worker while the leader-gated `wf_cancelled_claims` arm does not, so a phase-only carve-out reads 0 for a stranded cancel an operator is looking for. A cancel that never completes pages elsewhere: for a vanilla claim `TaskQAbandonedJobs` when its worker is alive to escalate through the phases, for a workflow node (whose terminal is the engine's and never reaches `mark_abandoned`) the `cancel-abandon-not-applied` WARNING while the holder is live and then the leader's `wf_cancelled_claims` arm, and `TaskQHeartbeatMisses` when the worker died mid-cancel; reclaim honors the row to `cancelled` either way. Healthy reads 0: the reclaim sweep drains expired leases within a tick or two, so a sustained non-zero reading means reclaim is not draining. Sampled by every worker with `taskq.jobs.by_status`; the per-job truth (`locked_by_worker`, `lock_expires_at`) is on the admin `/jobs` lease column, not on a label. |
| `taskq.jobs.stranded` | `1` | `actor`, `reason` | Pending/scheduled jobs that cannot make progress, sampled by the leader. `reason` is `no_actor_config` (the actor has no `actor_config` row — the row is invisible to every dispatch round, and no dispatch or deadline sweep will ever touch it), `unserved_queue` (the queue dispatch routes the actor on has no **live** worker subscribed — likewise dispatch-invisible; a worker whose heartbeat has gone stale does not serve a queue, even before the stale-worker sweep removes its row), `stamp_unresolved` (the row carries a `metadata.hold` stamp whose `wf_signals` hold is no longer `held` — the fleet's dispatch fence refuses every stamped row and the leader's hold-stamp reconcile is its only repair — likewise dispatch-invisible), or `workflow_root_missing` (the row's own run has lost its `__flow__` root row — no claim fence admits the row, fleet dispatch or in-process, because its body resolves from the root's `metadata.workflow` stamp, and the run can make no progress; this is control-plane data corruption, and the remedy is the runbook's restore-or-quarantine recovery, never a worker knob). An empty reading means recovery; `TaskQStrandedJobs` reads this series. |
| `taskq.ratelimit.reclaim_pending` | `1` | n/a | Evicted keyed bucket names, reservations and rate limits alike, waiting for their rows (slot or bucket) to be reclaimed by the next drain tick. A scalar, not a per-bucket gauge: bucket names are caller-controlled and must not become label cardinality. Persistently non-zero beside a rising `taskq.ratelimit.reclaim_drain_failures` rate is the signature of broken reclamation. |
| `taskq.jobs.retrying` | `1` | `actor` | Non-terminal jobs (pending/scheduled/running) that are past their first attempt (`attempt > 0`), per actor, sampled by every worker with `taskq.jobs.by_status`. The retry ladder's live population: a job sitting at attempt 6 of 1000 is a healthy pending row on every other surface — `by_status` counts it pending, `taskq.jobs.attempt_failures` last moved five attempts ago. Beside `taskq.jobs.retry_headroom`, which says how close the worst row is to its ceiling. An actor with nothing retrying is absent, not 0. |
| `taskq.jobs.retry_headroom` | `1` | `actor` | The MINIMUM of `max_attempts - attempt` over the actor's live non-terminal rows with `attempt > 0`: how many attempts the actor's worst in-flight job has left, from the same grouped read as `taskq.jobs.retrying` (one statement, one moment). The haunt-detection operand: headroom 0 is a job ON its last attempt; a value pinned near 0 across ticks is a retry loop running out of ladder (see the [alert suggestions](#alert-suggestions-for-the-new-series)). |
| `taskq.queue.depth_by_status` | `1` | `queue`, `status` | The depth gauge's status split, per (queue, status), sampled by the leader in the same tick and on the same connection as `taskq.queue.depth` (one grouped read's GROUP BY extended with `status`), so a growing `scheduled` share — the promotion-stall signature — is visible per queue. Kept on a sibling instrument rather than a relabel of `taskq.queue.depth`: the shipped alert set (`TaskQQueueUnserved`'s `on(queue)` join) and the cardinality proofs pin the depth gauge's one-series-per-queue label set. Same cap; the `_other_` pair (mixed statuses) is bookkeeping, not alertable. |
| `taskq.jobs.scheduled_horizon_seconds` | `s` | n/a | Seconds between now and the FURTHEST-out scheduled job's wake time (`MAX(scheduled_at) - now`, over `status='scheduled'`), sampled by every worker with `taskq.jobs.by_status`: how far ahead the future-armed wave reaches. 0.0 when nothing is scheduled; NEGATIVE when even the furthest job is overdue — every armed row has crossed its wake time and promotion is not keeping up. Label-less twin of `taskq.jobs.by_status{status="scheduled"}`, like `taskq.jobs.scheduled_count`, so the three backlog operands join without a PromQL join modifier. |
| `taskq.jobs.cancel_pending` | `1` | n/a | Non-terminal jobs with a cancel in flight (`cancel_phase > 0`), sampled by the leader with `taskq.queue.depth`. The durable cancel surface: a CLI cancel writes the row and exits, so this gauge is the only scrape-visible trace that the protocol owes a terminal write. Healthy drains to 0 within the cancel grace ladder plus a tick or two; a sustained non-zero reading is a cancel not finishing. Read beside `taskq.jobs.cancels_actored_total` (the worker-side counter that says the cancel was observed). Cleared to absent on demotion (never frozen at a stale level). No dimensions: the fleet total is the alertable shape; the per-job truth is on the row and the admin jobs page. |
| `taskq.jobs.dead_letter_depth` | `1` | n/a | Open dead-letter episodes (`state = 'open'`), sampled by the leader with `taskq.queue.depth`. The triage backlog: each episode references a terminal job whose retries are spent; an operator redrive/discard or a retry of the source job closes it. **Bounded**: the sampler reads at most 1001 open episodes through `dead_letter_entries_open_entered_idx`, so the value saturates at 1001 (a lower bound there) and a million-row episode storm still costs one tick O(cap); the closed population is never walked. Cleared to absent on demotion, a failed DLQ read (counted under `sweep_name="dead_letter"`), or an earlier queue-depth read failure (counted under `queue_depth`), never a frozen level. Read beside `taskq.jobs.dead_letter_oldest_age_seconds`; `TaskQDeadLetterDepthHigh` reads this series. |
| `taskq.jobs.dead_letter_oldest_age_seconds` | `s` | n/a | Age of the OLDEST open dead-letter episode (`statement_timestamp() - entered_at`), from the same sample as `taskq.jobs.dead_letter_depth`. Exact and computed on the database clock, so a skewed worker clock cannot fabricate it. ABSENT — no data point — when no episode is open (nothing to age), on demotion, or when the queue-depth tick cannot sample it: absence alone does not distinguish an empty queue from lost sampling, so read the depth gauge and the `dead_letter` / `queue_depth` sampler-failure counters beside it. A climbing age beside a depth that never falls is triage that stopped; the closed-episode prune only removes episodes that were worked. `TaskQDeadLetterAgeHigh` reads this series. |
| `taskq.jobs.dead_letter_prune_backlog` | `1` | `state` | Aged closed episodes the `dlq_prune` sweep owes a delete, by state: `ready` (discarded / `source_reopened`, or `redriven` with the source gone from hot `jobs` — deletable on the next sweep tick) or `unverified` (a pre-`01.00.52` row whose `source_in_hot_jobs` verdict is still NULL, resolved in bounded batches; a classification-only batch ends that tick's drain). Sampled by the leader in the same queue-depth tick as the open pair but on its own statement, so a failure in this additional read — or a disabled closed-episode retention — costs the open triage gauges nothing. **Bounded**: each state's count reads at most 1001 rows through its own 01.00.52_04 partial index, so the value saturates at 1001 (a lower bound there). ABSENT when `TASKQ_DLQ_CLOSED_RETENTION_PERIOD=0` (the zero-means-off sentinel), on demotion, or when the read fails — counted under `sweep_name="dead_letter"`, the same sampler series the open pair's failures count in (the log event `dead-letter-prune-backlog-sampling-failed` names which read failed). Read beside the age below: a backlog that never falls beside an age that climbs is a prune that has stopped while the triage queue looks worked. |
| `taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds` | `s` | n/a | Age in seconds of the OLDEST episode the `dlq_prune` sweep owes work (`statement_timestamp()` - the oldest aged `closed_at` across both candidate states), from the same sample as `taskq.jobs.dead_letter_prune_backlog`. Exact and computed on the database clock. ABSENT — no data point — when nothing is yet prune-eligible (there is no age to report, the empty-not-zero convention), when the closed-episode retention is disabled, on demotion, or when the read fails. A climbing age beside a backlog that never falls is a prune sweep that is not landing. |
| `taskq.claim.latency_p50_seconds` / `_p95_` / `_p99_` | `s` | `queue` | This worker's claim-statement latency percentiles over the recent window (computed at scrape from the worker's own bounded in-process window; `taskq.dispatch.duration`'s histogram carries the same signal for `histogram_quantile`). The MVCC-horizon predictor's distribution view: p50 moving with p99 is the whole scan degrading. Reports nothing for a queue this worker has not claimed for (empty, not zero). |
| `taskq.claim.claims_per_second` | `1` | `queue` | This worker's claim throughput over the recent window. Read beside the degradation ratio: a rising ratio with a collapsing rate is the claim path about to stall. |
| `taskq.claim.degradation_ratio` | `1` | `queue` | The live claim-latency p99 against its rolling 24h baseline (minute-bucketed p99s). THE pinned-MVCC-horizon signature: ~10x is a long transaction holding VACUUM off while the claim query's scans degenerate through dead tuples. Reports no data until the baseline has warmed (5 minutes), never a fabricated 1.0. `TaskQClaimLatencyDegraded` reads it; see [the runbook](runbooks.md#taskqclaimlatencydegraded). |
| `taskq.ratelimit.bucket_tokens` | `1` | `bucket`, `kind` | Admission budget currently left in each rate-limit bucket: `tokens_remaining` for a token bucket, remaining admissions for a sliding window — sampled by the leader every 15 s via the same peek (`RateLimitRegistry.peek_all`) the admin rate-limits page renders, so the scrape and the page can never disagree about a bucket's level. `kind` is the page's own bounded derivation: `token_bucket` / `sliding_window_log` / `sliding_window_gcra`. Statically-registered buckets only as NAMED series (bounded by the code the user ships); keyed-materialised buckets (`base_name:key`) create NO per-key series — their tokens are summed per kind under `bucket="_other_"` (the `taskq.ratelimit.reclaim_pending` precedent: keyed values never become label cardinality). A named series pinned at 0 is an exhausted admission budget; read beside `taskq.ratelimit.denials` for the rate. Cleared to absent on demotion. |
| `taskq.admin.sse.connections` | `1` | `topic`, `surface` | SSE streams currently open, per (topic, surface). `surface` is the closed enum `admin` (the admin UI's SSE endpoints) or `progress` (the per-job progress stream); `topic` is the closed vocabulary the endpoints validate before the slot lookup (`queues`/`jobs`/`workers`/`history`/`holds` for the state feed, `flow-progress-stream` and `wf-run-stream` for the admin router's other SSE endpoints, the one constant `progress-stream` family key for progress; anything else collapses onto `_other_` at the instrument). Recorded in the process that serves the streams, so this series is exported on the admin's `/jobs/health/metrics` and never on a worker scrape. The progress budget belongs to each mounted router, so `surface="progress"` sums across a host's progress mounts; compare it with the sum of their configured caps for process-wide exhaustion, not one mount's cap. This aggregate cannot identify which mount rejected a stream. A value at the applicable aggregate cap with `taskq.admin.sse.rejections_total` rising is SSE saturation. |
| `taskq.admin.sse.listen_connections` | `1` | `topic` | Dedicated PostgreSQL LISTEN connections currently held by SSE streams, per topic (the same closed vocabulary as `taskq.admin.sse.connections`). The pool caps dedicated LISTEN connections at half its size, so a value pinned at `max_size // 2` with `taskq.admin.sse.rejections_total{reason="listen_cap"}` rising is LISTEN-side saturation. Recorded in the process that serves the streams; exported on the admin's `/jobs/health/metrics`. |
| `taskq.workflows.chain_barriers_armed` | `{barrier}` | n/a | Chain barriers currently armed (pending, still owing their reserved dependency, still carrying the `chain_barrier` marker), sampled by every worker with the other backlog operands. An exact `count(*)` over `jobs_wf_chain_barrier_walk_idx`, never a capped estimate: a capped backlog count plateaus during exactly the stall it exists to expose. When the sample cannot be read, the series goes ABSENT for the interval (never a healthy-looking zero) and the failure counts on `taskq.maintenance_leader.sweep_timeouts` under `sweep_name="chain_barriers"`. Read beside the age below; `TaskQWorkflowChainBarrierStalled` fires when the pair shows one barrier armed past an hour. |
| `taskq.workflows.oldest_armed_barrier_age_seconds` | `s` | n/a | Age of the OLDEST armed chain barrier (`now - created_at`), from the same sample as `taskq.workflows.chain_barriers_armed`. A deep-but-moving backlog and a single stuck barrier are distinguishable by reading the two together: a healthy long-running streaming import also keeps this age climbing while it stays armed, so the age alone is not a fault — a rising age beside an armed count that never falls and a run whose progress stopped is. That is exactly the pair `TaskQWorkflowChainBarrierStalled` evaluates, and why its runbook row asks for confirmation against the rows before acting. Absent on a failed sample, like its companion. |
| `taskq.workflows.terminal_hooks_pending` | `1` | `status` | Terminal runs whose `on_terminal` hook has not yet written its durable outbox intent, per the run's TERMINAL status, sampled by every worker with the other backlog operands. Exact below 1,000 rows per status and reading 1,000 at or above that cap (a lower bound), with each status sampled oldest-first through `jobs_wf_on_terminal_pending_status_idx`, so one sample reads only unsettled roots and a settlement outage — or a long settled history — cannot make every worker scan the growing backlog. The companion oldest-age gauge remains exact. The depth is the durable backlog the isolated `wf_terminal_hook_settle` leader arm drains: a terminal root keeps its marker (and, through the retention hold-back, its row) until that arm reaches it, so a settlement failure, a poisoned plan, or a leaderless window grows this series while the sweep's success counters still read healthy. A steady non-zero depth is a healthy pipeline (arrivals and settlements tracking each other); a rising depth, or a capped depth beside rising age, means the arm is not keeping up. When the sample cannot be read, the series goes ABSENT for the interval (never a healthy-looking zero) and the failure counts on `taskq.maintenance_leader.sweep_timeouts` under `sweep_name="terminal_hooks"`. Read beside the age below. |
| `taskq.workflows.oldest_unsettled_hook_age_seconds` | `s` | n/a | Age of the OLDEST terminal run whose `on_terminal` hook has not yet written its durable outbox intent (`now - finished_at`), from the SAME statement as `taskq.workflows.terminal_hooks_pending`, so depth and age always describe one instant. A healthy fleet settles at the next eager door or the next sweep tick, so this stays near zero; a climbing age beside a depth that never falls means the settlement path is not reaching those roots — and the same hold-back that keeps their evidence alive is keeping the table's terminal rows too. Absent on a failed sample, like its companion. |
| `taskq.wf_progress_nodes_total` | `1` | `workflow`, `state` | Workflow node rows per DECLARED workflow and derived node state, sampled by the MAINTENANCE LEADER in the worker process and served on that worker's own `TASKQ_METRICS_PORT` pull listener (the same PG-rollup-reader process class that samples `taskq.queue.depth`, at the leader's existing metrics tick — scrape every worker pod for it; an admin-only `taskq ui serve` scrape never carries it, because that process runs no leader and its `/jobs/health/metrics` bridge serves only what the process itself recorded). Non-leading follower pods and demoted leaders emit no series for this gauge (silent follower scrapes are expected), and a failed sampler read clears the series to absent until sampling recovers. One grouped read (the same read class the admin's status panel uses — one query per status read), index-driven (`jobs_wf_flow_nodes_idx`, 01.00.26_02 — the index expression carries the same uuid cast the reads carry, and the partial covers the workflow rows only (`metadata ? 'flow_id'`; the flow_id linkage's one representation is the uuid STRING in `metadata.flow_id`). The dimension is the USER-DECLARED WORKFLOW REGISTRATION (the named-bucket precedent): registered workflow names keep their series; every unregistered workflow's runs collapse onto `workflow="_other_"` carrying SUMMED counts. **Never per-node labels** (the cardinality doctrine: a per-node series is the series that cannot be stored — the per-node truth is the row and the run's admin page, whose per-node rollup reads by run id, bounded by that run's own node count). `state` is the derivation table's node-state classes (running/failed/blocked/complete/cancelled/pending — the derivation table in workflows.md; the ABSORBED-failure clause is on the record: a failed node whose edge's declared policy absorbed it derives through its parent's outcome, never failed). **The alert suggestion ships with the gauge**: `TaskQWorkflowBlockedStuck` — a run pinned `blocked` past 30 m — in BOTH rule files, evaluated through the promtool harness; the runbook row: [runbooks.md](runbooks.md#taskqworkflowblockedstuck). The gauge carries no run dimension, so the rule has no per-run progress gate: a deliberately long import pages at the threshold (see the rule and the runbook for tuning). The single-stalled-barrier case has its own fleet-level rule, `TaskQWorkflowChainBarrierStalled`, over `taskq.workflows.chain_barriers_armed` and `taskq.workflows.oldest_armed_barrier_age_seconds`. **The denominator is ORDINARY GRAPH MEMBERS**: the gauge excludes a run's post-terminal obligations — the durable effect leaves (`metadata.wf_after_terminal_effect`) and the `loop.escalation` row — because those are the run's aftermath, not its graph. While such a leaf is live (`pending`/`scheduled`/`running`) `taskq.jobs.by_status` still counts it as a live job, so the two gauges deliberately disagree there; that is the intended reading, not drift. Once a post-terminal leaf reaches a terminal `failed`/`crashed`/`abandoned`, its failure surfaces on `messaging.client.consumed.messages{outcome="failed"}` (a laddered workflow leaf) and, for a lease-expiry reclaim, on `taskq.jobs.reclaimed{disposition="crashed"}`, and remains inspectable as a durable row on the admin `/jobs` page and the `jobs` table. |

### The watchdog family

The in-worker watchdog (`taskq.worker._watchdog`; [workers.md: In-worker watchdog](workers.md)) emits one instrument per detector so a hang is attributable without a shell on the pod. All are recorded by the worker process itself; none carry identity labels.

| Metric name | Kind | Unit | Attributes | Description |
|---|---|---|---|---|
| `taskq.worker.event_loop_lag_seconds` | histogram | `s` | n/a | Per-beat event-loop scheduling latency (above). Healthy: microseconds; a blocked loop yields one sample the length of the block once it recovers. Buckets: 5 µs – 30 s. |
| `taskq.worker.watchdog_loop_lag_warns_total` | counter | `1` | `detector` (`event-loop-lag-warn`) | Tier-1 lag warnings: the loop exceeded `TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET`: once per stall (the latch clears on the next beat), with a thread dump and a deferred task-stack dump. Non-terminal. |
| `taskq.worker.watchdog_trips_total` | counter | `1` | `detector` (`event-loop-lag`, `stale-loop-tick`, `shutdown-deadline`) | Terminal trips: the worker force-exited with `EXIT_WATCHDOG` because the loop exceeded `TASKQ_WATCHDOG_LOOP_LAG_BUDGET`, an interval-driven loop stopped ticking, or shutdown outlived `TASKQ_TERMINATION_GRACE_PERIOD`. In-flight jobs are reclaimed by the leader on lock-lease expiry. |
| `taskq.worker.loop_tick_age_seconds` | gauge | `s` | `loop` | Seconds since each interval-driven sibling loop (heartbeat, producer, the leader loops, ...) last ticked: the `/ready` body's `loop_tick_ages`, exported. A loop whose age grows past its period × grace factor is the stale-loop-tick trip in the making. |
| `taskq.worker.loop_stall_attributions` | counter | `1` | `actor` (bounded), `kind` (`blocking_call`, `gil_held`) | Attributed event-loop stalls: each warn-tier and trip-tier stall names the registered actor whose frame sat under the work holding the interpreter, and classifies it (below). |
| `taskq.worker.sibling_crashes_total` | counter | `1` | `loop` | Sibling task exits by exception (never cancellations): the crash that sets the shutdown event and takes the worker down. |
| `taskq.worker.shutdown_duration_seconds` | histogram | `s` | n/a | Clean shutdown wall-clock time; a trip records nothing here, so a missing sample beside a `shutdown-deadline` trip is the expected shape. |
| `taskq.worker.loop_idle_fraction` | histogram | `1` | n/a | Sampled idle fraction of this worker's event loop, ONE SAMPLE PER HEARTBEAT WINDOW: the share of the lag watchdog's polls in the window whose event-loop thread was parked in its idle selector wait (the CPython asyncio loop's no-ready-callbacks state), published beside the windowed stall tally in the `workers` row metadata as `loop_idle`. Buckets: 0, 0.05, 0.1, 0.2 ... 0.9, 1.0 (bounded - the value is a fraction). Read [its limits](#windowed-stall-tally-and-loop-idle-fraction) before alerting on it: it is a sampled proportion, not a utilisation integral. |

Read them together: `event_loop_lag_seconds` rising → `watchdog_loop_lag_warns_total` → `watchdog_trips_total{detector="event-loop-lag"}` is one stall escalating through the tiers; `loop_tick_age_seconds{loop="heartbeat"}` climbing while the lag histogram stays flat is a loop that is scheduling but not ticking (blocked on an await: a pool acquire, a wedged connection), the `stale-loop-tick` shape.

### Process-isolated sync-actor pool

Emitted by workers hosting at least one `@actor(isolate=True)` handler. All labels are closed, low-cardinality vocabularies.

| Metric name | Kind | Unit | Attributes | Description |
|---|---|---|---|---|
| `taskq.isolate.pool_slots` | gauge | `{slot}` | `state` (`idle`, `busy`, `starting`, `recycling`, `respawning`) | Current number of isolated worker process slots in each lifecycle state. |
| `taskq.isolate.slot_wait_seconds` | histogram | `s` | n/a | Seconds a consumer waited to acquire an idle isolated worker process slot (recorded on both successful acquisition and timeout/unavailability). |
| `taskq.isolate.process_recycles_total` | counter | `1` | `reason` (`max_tasks`, `max_memory`) | Isolated child worker processes recycled asynchronously after task completion. |
| `taskq.isolate.process_crashes_total` | counter | `1` | `signal` (`SIGKILL`, `SIGSEGV`, `SIGABRT`, `SIGBUS`, `SIGFPE`, `SIGTERM`, `SIGILL`, `exit_nonzero`, `protocol_error`, `other`) | Isolated child process crashes (mid-flight or pre-send) or IPC protocol violations. |

Read `taskq.isolate.pool_slots` alongside `taskq.isolate.process_crashes_total`: slots pinned in `busy` with rising `taskq.isolate.slot_wait_seconds` indicate capacity saturation (scale `TASKQ_ISOLATE_POOL_SIZE` or workers), whereas slots stuck in `respawning` beside rising `process_crashes_total` indicate a crash/respawn loop. When an isolated job is released pre-start due to pool saturation or unavailability, its `attempt.N` span stays non-ERROR and carries `taskq.attempt.outcome="released"` with `taskq.release_reason` (`"isolate-pool-saturated"` or `"isolate-pool-unavailable"`). Isolated child `stdout`/`stderr` handling and bounded `stderr_tail` crash diagnostics are documented in [Process-isolated sync actors](actors.md#process-isolated-sync-actors).

### Stall attribution: which actor is blocking the loop

The lag watchdog's daemon thread joins two signals while a stall persists, sampling the event-loop thread's stack every poll into a small ring (the last 16 samples):

- **Loop lag** (the beat gap): the loop is not scheduling.
- **The watchdog thread's own wakeup gap**: how far each poll wait overshoots the requested interval. An overshoot beyond one full extra interval means the watchdog thread itself was starved of the GIL: what synchronous work that never releases the interpreter does to a bystander thread.

Loop lag with a quiet watchdog thread classifies the stall `blocking_call`: a synchronous call that released the GIL (an I/O wait, a subprocess), where `sys._current_frames` sampling from the still-running watchdog thread lands exactly on the blocking frame. Loop lag with a starved watchdog thread classifies it `gil_held`: the interpreter is held (a C extension that does not detach, or a hot pure-Python loop); that sample is approximate and its line points at or just after the C call.

Each attribution is emitted as the `event-loop-stall-attributed` WARNING (with `actor`, `job_id` when exactly one running job matched the actor, `frame` as `file:line:function` of the deepest non-taskq frame, `kind`, `lag_seconds`, the sample count, a truncated stack, and the remedy in `remedy`), bumps `taskq.worker.loop_stall_attributions`, and records into the rolling tally the heartbeat merges into the worker's `workers` row metadata, which is what `/admin/workers`' Stall hotspots column and `taskq doctor` read. No span event is recorded on the running attempt's span: span operations are not thread-safe, and the attempt's span lives on the loop thread, so writing to it from the watchdog's daemon thread would risk corrupting it mid-block.

### Windowed stall tally and loop idle fraction

The stall tally's counts are cumulative since worker boot, which answers "which actor ever stalled this process" but not "is it stalling NOW": a worker that stalled once yesterday re-publishes the same counts on every beat and reads identically to one stalling on every beat. Two windowed signals ride the SAME heartbeat publish (the same workers-row metadata write, one extra dict merge, no extra round trip), both drained per heartbeat window so the published value always describes exactly the span since the previous publish:

- **`loop_stalls_window`** (metadata key beside the unchanged `loop_stalls`): the delta of the cumulative per-actor per-kind counts between consecutive heartbeat publishes — the per-window stall rate. Shape: `{"window_seconds": <span>, "stalls": {actor: {kind: count}}}`. A healed worker's `stalls` map is empty (or missing the actor) while its cumulative counts stand still; an active staller shows fresh counts every window. Delta counts clamp at zero, so the tally's eviction of its coldest actors can never fabricate a negative rate. A worker's FIRST publish has no predecessor window: the delta is the full cumulative tally and the span is the process age — the honest summary a fresh beat can give.
- **`loop_idle`** (metadata key) and **`taskq.worker.loop_idle_fraction`** (the histogram): the fraction of the window's watchdog polls where the event-loop thread was PARKED in its idle selector wait — an idle CPython asyncio loop with no ready callbacks sits in `selectors.py:select` directly under `base_events.py:_run_once`, the exact frame shape the watchdog's existing stall sampler reads. One sample per watchdog poll (armed polls only — the same gate the beat rides), classified parked / not-parked, aggregated per window and published as `{"idle_fraction", "samples", "samples_parked", "samples_unreadable", "window_seconds"}`.

What the idle signal does and does not measure, stated exactly:

- It is a **sampled proportion, not an integral**. At the default poll cadence that is ~2 binary verdicts per second; sub-second busy bursts below the sampling resolution are invisible, and the fraction carries binomial noise of order `1/sqrt(samples)` (`samples` is published beside it — do not compare two windows with different sample counts).
- It measures the **loop thread's state, not job concurrency or CPU**: a loop stepping many coroutines reads the same as one running a single hot callback. `taskq.worker.active_jobs / max_concurrency` remains the job-count view; this is the only loop-time view.
- The complement is the honest read: a window whose `idle_fraction` is ~1.0 is a loop that held no ready work at any sampled instant (it scheduled immediately every time the watchdog looked). A LOW fraction is suggestive, not diagnostic — read it beside `loop_stalls_window` (stalls attributed + low idle = a loop with no spare scheduling capacity) and `taskq.worker.event_loop_lag_seconds` (the responsiveness view, which saturates only on real blocks).
- The classifier is defined against **CPython's selector-based event loop** (the only loop TaskQ runs on). Any readable frame shape that is not the parked pair counts as not parked, and an unreadable frame chain (`samples_unreadable`) also counts as not parked — the metric biases toward busy. The idle direction is guarded: the zero-timeout select `_run_once` makes when ready callbacks are queued (measured: a hot `call_soon` spinner sits inside `select(0)` for nearly all of its wall time, so shape-only classification read a 100%-busy loop as ~100% parked) is classified NOT parked via the `_run_once` frame's `timeout` local; the residual over-report window is one sample where that local cannot be read.

Read all three views on one clock: the windowed tally, the idle fraction, and the lag histogram are drained/recorded at the same heartbeat publish and cover the same span.

### Sweep samples: rows and duration are different populations

`taskq.maintenance_leader.sweep_rows` and
`taskq.maintenance_leader.sweep_duration_ms` share a call site but not a
sample population: a timed-out sweep records its duration and bumps
`taskq.maintenance_leader.sweep_timeouts`, but records no row sample; the
batch was aborted, so no rows were committed. Read row counts with the
`sweep_timeouts` counter in hand before drawing conclusions from a missing
or zero row sample.

### Up-down counters

| Metric name | Unit | Attributes | Description |
|---|---|---|---|
| `taskq.cron.consecutive_failures` | `1` | `actor` | Per-actor count of consecutive cron execution failures. Between ticks the deltas are `+1` per failed fire and `-count` on a successful reset, but the series is not left to accumulate those deltas: each tick reconciles it against the database's own per-actor sum over the whole `cron_schedules` table, so enables, disables, and deletes performed by any process (a client, the CLI, the admin UI; none of them emit metric deltas) self-correct on the next tick with due work, and the value returns to zero once no schedule is failing. The authoritative per-schedule counts are the `cron_schedules.consecutive_failures` column and the `cron fired` / `cron fire failed` / `cron schedule auto-disabled` logs (plus the `taskq.cron_schedule_id` attribute on the `cron fire` span); alert on `taskq.cron.failure_disabled_schedules > 0` (the shipped `rules.yaml` `TaskQCronScheduleDisabled` alert, which counts failure-count auto-disables only — excluding intentional operator pauses and bulk teardowns — while `taskq.cron.disabled_schedules` tracks total disabled fleet inventory). The `actor` label is capped: the first 100 distinct names a process sees keep their series, later names collapse onto `_other_`. |

### Dimension cardinality

No metric carries `worker_id`, `schedule_id`, `job_id` or any other identity
value as a dimension, and new instruments must not add one. The
maintenance-sweep labels (`sweep_name`, `lock`, `status`) are bounded enums:
a handful of values fixed by the code, not identity values, so they are
allowed as dimensions.

The `queue` label on the job-side emitters (`messaging.client.published.messages`,
`messaging.client.consumed.messages`, `taskq.dispatch.duration`,
`messaging.process.duration`) is bounded by the code: the first 100 distinct
queue names a process sees keep their own series, and every later name
collapses onto the fixed `_other_` value. The cap never evicts, so the series
count is hard-bounded at 101 per metric regardless of how many queue names the
deployment mints; unbounded, 5,000 distinct names produced 100k+ time series
in the cardinality benchmark. Per-queue attribution is not lost: the queue
name still rides on the enqueue/dispatch/consume span attributes and log
lines, where cardinality is free. `actor` remains user-defined and unbounded
on those emitters: keep actor names a bounded enum.

The leader-sampled gauges (`taskq.queue.depth`, `taskq.queue.live_workers`,
`taskq.queue.utilization`, `taskq.queue.paused`, `taskq.queue.paused_age_seconds`,
`taskq.queue.partition_active_count`, `taskq.queue.partition_saturated_count`,
`taskq.queue.partition_held_slots`)
rank by VALUE, not by first-seen admission: the 100 deepest (or
most-workered) queues keep their own series and the rest collapse onto ONE
`_other_` series carrying their SUMMED value, so the fleet-wide total stays
exact through the cap (the fleet suite proves 150 real queues serve exactly
101 series with the exact partition and exact total). That sum is
bookkeeping, not an alertable shape: the two gauges admit DIFFERENT sets of
100 queues (depth ranks by pending jobs, live workers by subscribers), so
their `_other_` series cover different queues and a join between them - depth
in `_other_` with no live workers in `_other_` - compares unrelated sets.
`TaskQQueueUnserved` therefore excludes `_other_` on both sides; a queue that
falls off the top-100 on both gauges at once has no per-queue signal by
design, and per-queue attribution for it lives on the span attributes and
log lines.

The pause gauges share that cap, so read them as bookkeeping too: the
`taskq_queue_paused` `_other_` series is a COUNT of overflow queues that are
paused, never one queue's flag. `TaskQQueueDepthHigh`'s exclusion is therefore
written `unless on(queue) (taskq_queue_paused == 1)` - a per-queue join - and
not as a filter on the pause gauge's label set. It is deliberately `unless` and
not an equality gate (`... and on(queue) (taskq_queue_paused == 0)`): an
unconfigured queue serves no pause series at all, and an equality gate would
mute the starvation alert for the commonest deployment shape.

The cron counter's `actor` label is the exception, and it is capped the same
way `queue` is: `create_schedule` accepts any string actor at creation time
(validation is deferred to fire time by design), and a dangling, misspelled
or tenant-generated name fails every tick's planning loop (each failure
emitting the raw string as a label value), so
`taskq.cron.consecutive_failures` admits only the first 100 distinct actor
names a process sees and collapses the rest onto `_other_`. Every other
actor-labeled instrument receives actors that flowed through registration
(`ActorRef` names on the job side, `actor_config`-resolved names on the cron
success/suppression paths) and carries them as-is.

The `bucket` label on `taskq.ratelimit.refund_failures` is capped the same
way `queue` is, and for the sharpest reason yet: a keyed bucket's handle name
is `base_name:key` and the key part is caller-controlled payload data (a
tenant id, a session id) with no cardinality bound, so carried as-is every
distinct key ever seen would mint one never-released series for the life of
the process. The first 100 distinct non-partition bucket names a process sees
keep their own series and later names collapse onto `_other_`; partition bucket
names always collapse. On rollback/release and
cancellation-settlement paths, per-bucket attribution also rides the
`ratelimit-rollback-failure`, `ratelimit-cancel-inflight-timeout`, and
`ratelimit-cancel-inflight-error` log lines, where cardinality is free.

Azure Monitor counts every unique combination of metric name, dimension key and
dimension value published in the last 12 hours as an *active time series*, caps
a subscription at **50,000** of them per region, allows 10 dimension keys per
metric, and documents **fewer than 100 valid values per dimension** as the
practical ceiling (up to 300 is a grey area; beyond that, use custom logs).
`worker_id` is a fresh UUID per worker *process*, so on Kubernetes every deploy,
restart and autoscale event mints new series. Exceeding the cap throttles
ingestion for *every* custom metric in the subscription, and throttled points
are not backfilled: the data is gone, so this is not repairable after the fact.

Per-worker and per-schedule attribution is on the channels where cardinality is
free:

- **Logs**: `worker_id` is bound via contextvars onto every log line;
  `schedule_id` is on the `cron fired`, `cron schedule auto-disabled`,
  `cron-tick-lock-contended` and `cron-fire-budget-deferred` lines.
- **Spans**: `taskq.worker_id` and `taskq.cron_schedule_id` are attributes
  of the `cron fire` span.

The `record_*` helpers still *accept* `worker_id` / `schedule_id`: they are part
of the published `taskq.obs` surface and the callers already hold the value.
They are not recorded as dimensions.

The one exception is `taskq.maintenance_leader.is_leader`, which is still
labeled by `worker_id`: the shipped Prometheus alert
(`sum(taskq_maintenance_leader_is_leader) != 1`) detects split-brain by summing
one series per pod, so the dimension is essential to that invariant. Operators exporting
to Azure Monitor should drop it with an SDK View.

### Metric recording and sampling independence

Counters and histograms in the dispatch and consume paths are recorded
**outside** their corresponding span bodies. This ensures that a 100% sampled
span does not inflate metric counts relative to a partially-sampled trace.

### Ready-made alert rules

The repo ships alert rules for the metrics above: import them instead of
writing from scratch:

- [`src/taskq/contrib/prometheus/rules.yaml`](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/src/taskq/contrib/prometheus/rules.yaml): 29 rules (queue depth, heartbeat misses, terminal-failed share, retried-failure share, abandoned jobs, lease-renewal skips at risk, lock TTL, leader split-brain, dispatch latency, claim-latency degradation, progress failures, disabled cron, scheduled-backlog growth, promotion stall, sweep timeouts, sweep unexpected errors, sweep degraded tier, maintenance-lock contention, rate-limit dependency outage, cron lock contention, cron budget deferrals, cron skipped slots, unserved queue, stranded jobs, expired-lease zombies, workflow blocked-stuck, chain-barrier stall, dead-letter depth, dead-letter age)
- `src/taskq/contrib/kubernetes/prometheus_rule.yaml`: the same rules as a PrometheusRule CRD for Kubernetes

The rules fire on the series above, so they only work where those series are
scraped: see [Serving the metrics: the Prometheus endpoint](#serving-the-metrics-the-prometheus-endpoint)
for the (zero-config) wiring and its per-process caveat; rules that read
leader-sampled gauges or worker-path counters must be evaluated against
**worker** scrapes, not the `ui serve` process.

The operational "which metric catches which failure mode" table is in
[ops.md, Observability and alerting](ops.md#8-observability-and-alerting),
and [ops.md §12, Scaling playbook](ops.md#12-scaling-playbook-from-signal-to-knob) maps the
tunable failure modes to the knob that addresses them. Where each shipped alert lands:

| Alert | Playbook row (ops.md §12) | Runbook |
|---|---|---|
| `TaskQQueueDepthHigh` | [Queue depth growing, live workers idle](ops.md#12-scaling-playbook-from-signal-to-knob) (or the saturation row when utilisation is high too) | [TaskQQueueDepthHigh](runbooks.md#taskqqueuedepthhigh) |
| `TaskQQueueUnserved` | [Pending backlog with `stranded > 0`](ops.md#12-scaling-playbook-from-signal-to-knob) | [TaskQQueueUnserved](runbooks.md#taskqqueueunserved) |
| `TaskQStrandedJobs` | [Pending backlog with `stranded > 0`](ops.md#12-scaling-playbook-from-signal-to-knob) | [TaskQStrandedJobs](runbooks.md#taskqstrandedjobs) |
| `TaskQScheduledBacklogGrowing` | [Cron piling up at tick](ops.md#12-scaling-playbook-from-signal-to-knob) | [TaskQScheduledBacklogGrowing](runbooks.md#taskqscheduledbackloggrowing) |
| `TaskQPromotionStalled` | [Cron piling up at tick](ops.md#12-scaling-playbook-from-signal-to-knob) | [TaskQPromotionStalled](runbooks.md#taskqpromotionstalled) |
| `TaskQCronLockContention` | [Cron piling up at tick](ops.md#12-scaling-playbook-from-signal-to-knob) | [TaskQCronLockContention](runbooks.md#taskqcronlockcontention) |
| `TaskQCronBudgetDeferrals` | the cron guide's [tick-budget lever](cron.md#tick-budget-and-deferral) | [TaskQCronBudgetDeferrals](runbooks.md#taskqcronbudgetdeferrals) |
| `TaskQCronSkippedSlots` | the cron guide's [tick-budget lever](cron.md#tick-budget-and-deferral) (same tuning surface: period, actor capacity, catch-up window) | [TaskQCronSkippedSlots](runbooks.md#taskqcronskippedslots) |
| `TaskQCronScheduleDisabled` | cron schedule failure, upstream of any sizing knob | [TaskQCronScheduleDisabled](runbooks.md#taskqcronscheduledisabled) |
| `TaskQRateLimitDependencyOutage` | [Rate-limit denials](ops.md#12-scaling-playbook-from-signal-to-knob) | [TaskQRateLimitDependencyOutage](runbooks.md#taskqratelimitdependencyoutage) |
| `TaskQRunningLeaseExpired` | [`terminal-write-failed` logs / disowned jobs](ops.md#12-scaling-playbook-from-signal-to-knob) | [TaskQRunningLeaseExpired](runbooks.md#taskqrunningleaseexpired) |
| `TaskQHeartbeatMisses`, `TaskQLockExpiringSoon` | worker-to-Postgres health, not actor config (same row as the terminal-write failures) | [TaskQHeartbeatMisses](runbooks.md#taskqheartbeatmisses), [TaskQLockExpiringSoon](runbooks.md#taskqlockexpiringsoon) |
| `TaskQLeaseRenewalSkipsAtRisk` | a caller-owned transaction holding a job row (see [TaskQLeaseRenewalSkipsAtRisk](runbooks.md#taskqleaserenewalskipsatrisk)) | [TaskQLeaseRenewalSkipsAtRisk](runbooks.md#taskqleaserenewalskipsatrisk) |
| `TaskQDispatchLatencyHigh` | [Queue depth growing, live workers idle](ops.md#12-scaling-playbook-from-signal-to-knob) when depth also grows; otherwise PgBouncer/pool trouble (the database-health row) | [TaskQDispatchLatencyHigh](runbooks.md#taskqdispatchlatencyhigh) |
| `TaskQClaimLatencyDegraded` | the claim query degrading past its own baseline is database health, not a worker knob — the runbook's walk-through names the transaction pinning the MVCC horizon | [TaskQClaimLatencyDegraded](runbooks.md#taskqclaimlatencydegraded) |
| `TaskQFailedJobRateHigh` | failure classification ([ops.md §6](ops.md#6-classifying-failures-terminal-retryable-transient)), not a scaling knob | [TaskQFailedJobRateHigh](runbooks.md#taskqfailedjobratehigh) |
| `TaskQRetryRateHigh` | failure classification ([ops.md §6](ops.md#6-classifying-failures-terminal-retryable-transient)) | [TaskQRetryRateHigh](runbooks.md#taskqretryratehigh) |
| `TaskQAbandonedJobs` | actor ignores cancellation ([ops.md §2](ops.md#2-timeouts-start_to_close-and-schedule_to_close)) | [TaskQAbandonedJobs](runbooks.md#taskqabandonedjobs) |
| `TaskQSweepTimeouts`, `TaskQSweepDegraded`, `TaskQSweepUnexpectedErrors`, `TaskQLeaderLockContention` | maintenance sweep load, no worker knob | [TaskQSweepTimeouts](runbooks.md#taskqsweeptimeouts), [TaskQSweepDegraded](runbooks.md#taskqsweepdegraded), [TaskQSweepUnexpectedErrors](runbooks.md#taskqsweepunexpectederrors), [TaskQLeaderLockContention](runbooks.md#taskqleaderlockcontention) |
| `TaskQLeaderSplitBrainOrNoLeader` | leadership, no sizing knob | [TaskQLeaderSplitBrainOrNoLeader](runbooks.md#taskqleadersplitbrainornoleader) |
| `TaskQProgressPublishFailures` | Redis health on the progress path, no worker knob | [TaskQProgressPublishFailures](runbooks.md#taskqprogresspublishfailures) |
| `TaskQWorkflowBlockedStuck` | no sizing knob — the remedy is the runbook's stuck-run walk-through (retry the failed parent, resolve the hold, or re-run under a new `run_key`) | [TaskQWorkflowBlockedStuck](runbooks.md#taskqworkflowblockedstuck) |
| `TaskQWorkflowChainBarrierStalled` | no sizing knob — confirm the chain is still draining, then retry the failed chain step | [TaskQWorkflowChainBarrierStalled](runbooks.md#taskqworkflowchainbarrierstalled) |
| `TaskQDeadLetterDepthHigh` | no sizing knob — work the queue (`taskq dlq list`, then redrive or discard) | [TaskQDeadLetterDepthHigh](runbooks.md#taskqdeadletterdepthhigh) |
| `TaskQDeadLetterAgeHigh` | no sizing knob — triage the oldest episodes or raise the rule's threshold for a deliberately slow triage cadence | [TaskQDeadLetterAgeHigh](runbooks.md#taskqdeadletteragehigh) |

The remaining tuned-by-dashboard conditions (actor saturation, event-loop lag) ship no
alert on purpose; both are read off the gauges in the playbook table.

### Alert suggestions for the new series

The shipped `rules.yaml` pins the core set; these series also support
alert shapes worth wiring per deployment (suggested, not shipped — tune
the `for:` windows to your fleet's tick cadences):

- **The haunt: a retry loop running out of ladder.** The detection pair
  is `taskq_jobs_retry_headroom` reaching 0 — an actor's worst live job
  is ON its last attempt:

  ```promql
  # A job on its final attempt: page BEFORE the ceiling-writes-terminal.
  min by (actor) (taskq_jobs_retry_headroom) == 0
  ```

  Read it with `taskq_jobs_retrying` (the population): headroom 0 with a
  retrying count of 1 can be one legitimately-dying job; headroom pinned
  near 0 across ticks with a retrying count that will not drain is the
  retry loop — an actor whose failure is deterministic and whose
  `max_attempts` is high enough to hide in for hours. A job at attempt
  6 of 1000 is invisible to every other series (it is a healthy pending
  row to `taskq_jobs_by_status`, and `taskq_jobs_attempt_failures` last
  moved five attempts ago): this pair is the only live view of the
  ladder.

- **SSE saturation.** Streams pinned at the configured cap while
  refusals continue:

  ```promql
  # the admin surface's stream budget exhausted and clients still knocking
  sum(taskq_admin_sse_connections{surface="admin"}) >= <cap>
    and sum(rate(taskq_admin_sse_rejections_total{surface="admin", reason="sse_cap"}[5m])) > 0
  ```

  (`<cap>` is `TASKQ_ADMIN_MAX_SSE_CONNECTIONS`; both series are exported
  on the admin's `/jobs/health/metrics`. Both operands aggregate to the
  same label set — once the `reason` attribute exists, a per-topic join
  would compare each topic's rejection rate against the surface-wide
  connection total — and both are pinned to the `admin` surface, whose
  cap `<cap>` actually is; the progress surface's twin compares
  `sum(taskq_admin_sse_connections{surface="progress"})` against
  `TASKQ_PROGRESS_MAX_SSE_CONNECTIONS`, which is exact for the one-router
  `taskq ui serve` deployment; for several progress mounts, compare the
  aggregate with the sum of those mounts' configured caps. The aggregate
  cannot identify which mount rejected a stream.) On `surface="admin"` or a
  single progress mount, rejections alone with headroom under the cap is a
  burst the cap absorbed, whereas sustained saturation points to a
  dashboards-open fleet or a scrape-loop client; with multiple progress
  mounts, aggregate headroom under the combined cap does not clear a
  saturated rejecting mount. The LISTEN-side twin:
  `sum(taskq_admin_sse_listen_connections) >= max_size / 2` beside a
  rising `rate(taskq_admin_sse_rejections_total{reason="listen_cap"}[5m])`,
  with `rate(taskq_admin_sse_listen_degradations_total[5m]) > 0` naming a
  fleet quietly losing its live feeds rather than refusing anyone.

- **A cancel the protocol never finished.** `taskq_jobs_cancel_pending`
  pinned above 0 past the grace ladder (plus a couple of sampling ticks)
  means a cancel request is stuck in flight; a simultaneous
  `taskq_jobs_cancels_actored_total` that stops moving while the gauge
  stays up is the worker stopped acting on it (died mid-cancel —
  `TaskQHeartbeatMisses` covers the worker side).

- **An exhausted rate-limit bucket.**
  `taskq_ratelimit_bucket_tokens{bucket="<bucket>"} == 0` with a rising
  `taskq_ratelimit_denials_total` rate is saturation of a NAMED bucket —
  capacity, not a stall (see [A saturated rate limit is not a promotion
  stall](#a-saturated-rate-limit-is-not-a-promotion-stall)). The
  `_other_` series at 0 says SOME keyed bucket is exhausted; which one
  is on the admin rate-limits page, deliberately not on a label.

### Runaway fan-out: what the operator sees first

A cron-triggered sync fans out to actor jobs. When those jobs take longer to
clear than the cron period fires them, the schedule falls further behind every
period until its `next_fire_at` crosses `now() - TASKQ_CRON_CATCH_UP_WINDOW` —
and the tick's catch-up branch starts DROPPING occurrences: fires the system
cannot even attempt. That skip is the system admitting it is losing the race,
and it is fully instrumented so the runaway is a paged alert, never a silent
loss:

1. **What the operator sees first**: `TaskQCronSkippedSlots` fires on a
   sustained `taskq.cron.skipped_slots` rate. The counter is in FIRE UNITS (a
   `*/5` schedule reported as 3 is three dropped fires) and never replays —
   the count is the record of what was dropped.
2. **What to check next**, in order:
   - `taskq.cron.slots_behind{actor}` — the depth. Climbing period over
     period: the fan-out is compounding. Decaying to 0 on the next fire: a
     one-time drop (failover, paused fleet), not a runaway.
   - `taskq.cron.budget_deferrals` — a DIFFERENT lag: budget-shaped
     (deferred one tick and retried, nothing dropped), not a skip. Both can
     fire on the same actor; their remedies are different knobs.
   - `taskq.jobs.actor_backlog` / `taskq.jobs.oldest_pending_age_seconds` —
     the job-plane pile-up behind the cron-plane drops.
   - The fires-vs-clearance SQL in `src/taskq/insights.py` (`taskq.insights`,
     the runaway predicate): jobs cleared per schedule period vs. the cron
     period, joined through the durable `metadata->>'cron_schedule_id'` stamp
     every cron-enqueued job carries. It names the schedule and quantifies
     the gap.
3. **What the system guarantees while you investigate**: every dropped slot
   is counted (the counter), its depth visible (the gauge, the
   `cron missed slots skipped` warning, and the `cron fired` line both carry
   `skipped_slots`), and the fan-out job itself lands with its schedule stamp
   — nothing vanishes without a trace.

---

## 4. Structured logging

### Setup

`worker_main` and `worker_main_async` call
`setup_logging(level=settings.log_level, log_format=settings.log_format, events_level=settings.log_events_level)`
when `configure_logging=True` (the default). `setup_logging` is idempotent:
calling it a second time is a no-op, and `taskq.obs.is_logging_configured()`
reports whether it has run.

Services that already configure `structlog` and stdlib root handlers themselves
can opt out via `configure_logging=False` (see
[Embedding TaskQ in a host that owns logging](#embedding-taskq-in-a-host-that-owns-logging)).

### Configuration

| Variable | Default | Values |
|---|---|---|
| `TASKQ_LOG_FORMAT` | `json` | `json` (production), `console` (development) |
| `TASKQ_LOG_LEVEL` | `INFO` | Any stdlib level name: `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `TASKQ_LOG_EVENTS_LEVEL` | `info` | `info` (default, byte-identical to the pre-knob stream), `warning` (the failure/anomaly stream only), `off` (WARNING-and-above only), `debug` (adds the per-tick internals) |

`log_format` rejects any value outside `{"json", "console"}` at
`WorkerSettings` load time. `log_events_level` rejects any value outside
`{"info", "warning", "off", "debug"}` (case-insensitive) the same way.

### The event-stream verbosity knob (`TASKQ_LOG_EVENTS_LEVEL`)

Every state change is durably recorded in the `job_events` ledger in the same
transaction as the state itself — the DB ledger **is** the audit trail. The
per-job JSON log lines are a streaming duplicate of those rows, and the
hot-path audit measured that duplicate at ~23% of the worker's on-CPU time.
The knob suppresses the streaming duplicate only; `job_events` receives every
event at every level (asserted end-to-end in the system tier), and the call
sites stay unconditional — a structlog processor in the canonical chain (the
cheapest point, before the serialization cost) applies the classification, so
a call site cannot drift from the setting. The two per-tick internals
(`loop-lag`, `poll-cadence`) check `is_debug_events_enabled()` — that
processor's own DEBUG-ONLY arm — before emitting, so a beat or dispatch round
costs no structlog entry when the level is not `debug`.

| Level | `state-change` / `cancel_phase_change` / `dispatch` / lifecycle INFO | Anomaly stream (`job-failed`, `heartbeat-tick-failure`, `isolate-self-*`, reclaims, `worker-watchdog-trip`, backpressure refusals, sweep/cron failures) | `loop-lag` / `poll-cadence` internals |
|---|---|---|---|
| `info` (default) | emitted | emitted | suppressed |
| `warning` | suppressed | emitted (even the anomaly lines logged at INFO) | suppressed |
| `off` | suppressed | WARNING-and-above emitted; INFO-level anomaly lines suppressed | suppressed |
| `debug` | emitted | emitted | emitted |

Two contracts to know:

- **`off` never blinds the operator to failures.** WARNING-and-above anomaly
  lines emit at every level. `off` is for deployments that consume the events
  elsewhere; a failing tick still leaves a line on stderr.
- **Unclassified events fail open**: an event not in the classification table
  passes at every level, so a future event can never be silently suppressed.

### The knob and OTel together

With OTel configured, worker spans carry job lifecycle telemetry (dispatch
spans, consumer spans, attempt spans, and the span events the worker records),
so `warning`/`off` keeps worker traces while cutting the duplicate worker log
stream (`state-change`, `cancel_phase_change`, `dispatch`, sweep completions)
and routine completion lines such as `migration-concurrent-index-completed`.
Failures and anomalies (`job-failed`, `worker-watchdog-trip`,
`migration-concurrent-index-failed`) continue to hit stderr at WARNING and
above. Because OTel spans and the `job_events` ledger do not track in-flight
schema migrations, `migration-starting` and
`migration-concurrent-index-started` are intentionally left unclassified
(fail-open) so every migration that begins, and every long-running concurrent
index build, still emits a start record at `TASKQ_LOG_EVENTS_LEVEL=warning` and
`off` (the independent root log-level gate still applies:
`TASKQ_LOG_LEVEL=WARNING` drops INFO events including `migration-starting`).
With INFO enabled, the last line before a crash names the migration that was
running. The `trace_id`/`span_id`
fields the processor chain injects (see the chain below) remain the
correlation key from a surviving log line back to its span.

### Processor chain

The structlog processor chain applied to every log call (in order):

1. `filter_by_level`: the stdlib-level gate — a call below the configured level costs nothing
2. `events_level_filter`: the `TASKQ_LOG_EVENTS_LEVEL` knob, scoped strictly to TaskQ's logger namespace (`"taskq"` and `"taskq.*"`) — drops the classified happy-path events at `warning`/`off`, drops the per-tick internals at every level but `debug`, and passes everything else (including unclassified TaskQ events and all host-application loggers, which fail open). Placed here deliberately: it is the cheapest point BEFORE the serialization cost, and the call sites stay unconditional (the two per-tick internals additionally ask `is_debug_events_enabled()` first, so those beats and rounds skip the chain entirely)
3. `merge_contextvars`: pulls in `worker_id` (and any other context vars bound by the worker)
4. `add_log_level`
5. `add_logger_name`
6. `StackInfoRenderer`
7. `TimeStamper(fmt="iso", utc=True)`: ISO 8601 UTC timestamp in `timestamp` field
8. `otel_span_processor`: injects `trace_id` and `span_id` from the active OTel span, if any (a no-op when no span — or an invalid span context — is active). Exported from `taskq.obs` for host-owned chains (see below)
9. `EventRenamer("event")`: ensures the event key is always `event`
10. `_scrub_exception_fields`: scrubs the known exception-bearing field names (`error`, `error_message`, `error_traceback`, `exc`, `stderr_tail`, and the terminal-write `job_error_*`/`infra_error_*` names) so raw `str(exc)` text never reaches the JSON line
11. `_render_exc_info_safe`: pops `exc_info` and replaces it with the scrubbed `exception.*` keys (via `safe_exception_parts`) before the record reaches any root handler
12. `JSONRenderer` (production) or `ConsoleRenderer` (development)

The two filters (1 and 2) are deliberately NOT wrapped in the no-raise
safety wrapper: `DropEvent` is a `BaseException` the wrapper would let
through anyway, and the filters' whole job is to be the cheapest gate.

### Embedding TaskQ in a host that owns logging

When a service already configures `structlog` (custom redaction processors,
OpenTelemetry log bridge, custom `wrapper_class`, renderer) and stdlib root
handlers before starting a worker, pass `configure_logging=False` to
`worker_main` or `worker_main_async`:

- **Host configuration stays untouched:** TaskQ skips `setup_logging()`
  completely — it never calls `structlog.configure()`, never touches
  `logging.root.handlers` or `logging.root.level`, and leaves
  `taskq.obs.is_logging_configured()` unchanged.
- **`WorkerSettings` still governs TaskQ's own verbosity:** TaskQ applies
  `taskq.obs.set_events_level(settings.log_events_level)` and
  `logging.getLogger("taskq").setLevel(settings.log_level)`. `WorkerSettings`
  is authoritative for both (including their defaults `INFO` and `"info"`,
  overriding any earlier programmatic `set_events_level()` call or prior
  `"taskq"` logger level).
- **Wiring `TASKQ_LOG_EVENTS_LEVEL` into the host chain:** choose either:
  - **Declarative:** include `taskq.obs.events_level_filter` directly in
    `structlog.configure(processors=[...])` (ideally immediately after
    `structlog.stdlib.filter_by_level`). Because the filter is namespace-scoped
    to `"taskq"` and `"taskq.*"` (failing open for host loggers and unnamed
    records), host events that share names such as `"dispatch"` or
    `"state-change"` are never suppressed.
  - **Imperative (pre-configured hosts):** call
    `taskq.obs.install_events_level_filter()` once during worker bootstrap. It
    mutates the active `processors` list in place (immediately after
    `structlog.stdlib.filter_by_level` if present, else at index `0`) so
    loggers already cached under `cache_logger_on_first_use=True` observe it
    immediately. Returns `True` if inserted and `False` if already present
    (idempotent). Requires `processors` to be a mutable `list`; non-list
    iterables such as a `tuple` raise `TypeError` instead of silently replacing
    the list behind cached loggers.
- **Span-context correlation in the host chain:** include
  `taskq.obs.otel_span_processor` in `structlog.configure(processors=[...])` to
  get TaskQ's `trace_id`/`span_id` injection on host-owned configuration. Place
  it after the context/timestamp processors and before the renderer (TaskQ's
  own chain puts it immediately before `EventRenamer`); it re-reads the current
  span on every log call, so nested sub-spans within a job are reflected in
  `span_id`, and it is a no-op when no span is active.
- **Both wiring preconditions matter:** the filter must be in the chain, AND
  TaskQ's logger names (`"taskq"` / `"taskq.*"`) must resolve before it runs.
  `structlog.stdlib.LoggerFactory()` loggers carry `.name`; structlog's
  `PrintLoggerFactory` and `WriteLoggerFactory` produce loggers **without** a
  `.name`, so the filter fails open for them at every level — the knob has no
  effect — unless an earlier host processor populates `event_dict["logger"]`
  or `event_dict["logger_name"]`.
- **Bootstrap diagnostics:** with `configure_logging=False` and
  `TASKQ_LOG_EVENTS_LEVEL` at `warning` or `off`, `worker_main` /
  `worker_main_async` warn once on `logging.getLogger("taskq")` when either
  precondition is unmet: the token `events-level-filter-not-installed` when
  the filter is absent from the configured processor chain, and the distinct
  token `events-level-filter-unnamed-logger-factory` when the configured
  `logger_factory` is one of structlog's unnamed factories. The factory check
  cannot verify that an earlier host processor supplies
  `event_dict["logger"]` / `["logger_name"]`, so a host that already scopes
  this way may still see the second line — its remedy text names exactly that
  option. Both warnings are emitted before `settings.log_level` is applied to
  the `"taskq"` logger (so `TASKQ_LOG_LEVEL=ERROR` cannot hide them) and never
  at `info` / `debug`, where a missing filter is inert (the two DEBUG_ONLY
  call sites gate themselves on `is_debug_events_enabled()`).
- **Inspecting or updating state:** use `taskq.obs.get_events_level()`,
  `taskq.obs.set_events_level(level)`, and `taskq.obs.is_logging_configured()`
  rather than importing private `taskq.obs._structlog` attributes.

Declarative wiring — the filter is part of the host chain before the worker
entry runs:

```python no-exec — not executed: host-managed worker entrypoint, declarative filter
import structlog
from taskq import WorkerSettings
from taskq.obs import events_level_filter
from taskq.worker.run import worker_main

# Keep a factory whose loggers carry .name: structlog.stdlib.LoggerFactory()
# does; PrintLoggerFactory / WriteLoggerFactory do not (the filter fails open
# for them).
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        events_level_filter,
        # ... host redaction, OTel log bridge, renderer ...
        structlog.processors.JSONRenderer(),
    ],
    logger_factory=structlog.stdlib.LoggerFactory(),
)
exit_code = worker_main(WorkerSettings.load(), configure_logging=False)
```

Imperative wiring — when structlog was already configured earlier with a
`list`, install **before** starting the worker (both entries block until the
worker shuts down, so installing after them never takes effect):

```python no-exec — not executed: host-managed worker entrypoint, imperative filter
from taskq import WorkerSettings
from taskq.obs import install_events_level_filter
from taskq.worker.run import worker_main_async

install_events_level_filter()
exit_code = await worker_main_async(WorkerSettings.load(), configure_logging=False)
```

Two operational caveats when `configure_logging=False`:

1. **Static filtering wrappers (`make_filtering_bound_logger`):** If the host
   configures `structlog.make_filtering_bound_logger(min_level)` with a floor
   higher than `TASKQ_LOG_LEVEL` (for example, host floor `INFO` with
   `TASKQ_LOG_LEVEL=DEBUG`), `structlog` drops calls below `min_level` before
   stdlib logger levels are consulted. Hosts wanting distinct per-namespace
   levels should set their wrapper floor to `min(host_level, taskq_level)` or
   use `structlog.stdlib.BoundLogger` with `structlog.stdlib.filter_by_level`.
2. **Exception rendering and redaction ownership:** TaskQ's `setup_logging()`
   installs exception-scrubbing processors and an `exc_info`-safe bound logger
   so raw Postgres `DETAIL` values and credentials never reach root handlers.
   Under `configure_logging=False` the host owns this surface, and an
   event-dict processor alone cannot close the stdlib channel:
   `logging.Logger.exception()` attaches the live `(type, exc, tb)` triple to
   `LogRecord.exc_info` **after** the structlog chain runs, and vendor root
   handlers (Azure Monitor, the OTel `LoggingHandler`) read `record.exc_info`
   directly. Two mechanisms close it:

   - **The wrapper pair (preferred):** configure
     `wrapper_class=taskq.obs.ExcInfoSafeBoundLogger`, whose `.exception()`
     routes to `error` and keeps `exc_info` inside the event dict, paired
     with a processor that pops and renders it through
     `taskq.obs.safe_exception_parts` (which accepts every structlog
     `exc_info` shape — `True`, an exception instance, a `(type, exc, tb)`
     triple, or `None`). Without the processor, `logger.exception(...)`
     leaves `"exc_info": true` in the event dict with no rendered message or
     traceback.

     ```python no-exec — not executed: host processor paired with the exc_info-safe wrapper
     from taskq.obs import ExcInfoSafeBoundLogger, safe_exception_parts


     def render_exc_info(logger, method, event_dict):
         parts = safe_exception_parts(event_dict.pop("exc_info", None))
         if parts is not None:
             event_dict.update(parts)
         return event_dict


     # structlog.configure(
     #     processors=[..., render_exc_info, ...],
     #     wrapper_class=ExcInfoSafeBoundLogger,
     #     logger_factory=structlog.stdlib.LoggerFactory(),
     # )
     ```

   - **The handler-side fallback:** when the `wrapper_class` cannot be
     swapped, attach a `logging.Filter` on the exporting handler that clears
     or scrubs both `record.exc_info` and `record.exc_text`. Clearing both
     matters when an earlier handler has already formatted the record:
     stdlib caches that raw traceback on `exc_text`, so clearing `exc_info`
     alone would still let a later exporting handler emit it.

   For explicit exception and payload fields the host logs itself, reuse
   `taskq.obs.render_exception` (scrubbed `.message` / `.stacktrace`),
   `taskq.obs.safe_exception_message`, and `taskq.obs.redact_payload`. Note
   that `taskq.obs.safe_traceback_text` returns **unscrubbed** traceback text
   (TaskQ uses it only for durable error rows inside its own trust boundary)
   — never use it alone on a host log channel.

### Job-context fields

`bind_job_context` returns a new immutable `BoundLogger` pre-bound with:

| Field | Always present? |
|---|---|
| `job_id` | yes |
| `actor` | yes |
| `queue` | yes |
| `attempt` | yes |
| `trace_id` | yes (empty string when no active OTel span) |
| `worker_id` | via contextvars (bound once at worker startup) |
| `identity_key` | only when non-`None` |
| `span_id` | only when non-`None` |
| `batch_id` | only when non-`None` |

`span_id`, `identity_key`, and `batch_id` are omitted entirely when `None`
(they are not serialized as `null`).

### Key log events

| Event | Level | Kind | Key fields | When |
|---|---|---|---|---|
| `state-change` | info | `state_change` | `from_state`, `to_state` | Any job status transition (the event name is hyphenated, the `kind` is the snake_case ledger value) |
| `cancel_phase_change` | info | `cancel_phase_change` | `from_phase`, `to_phase` | Cancel phase escalation |
| `heartbeat-tick-success` | debug | n/a | `worker_id`, `tick_duration_ms`, `jobs_extended`, `job_dml_skipped`, `is_leader` | Each successful heartbeat tick. `job_dml_skipped` marks a tick that owed no job statements (no held/queued/disowned row and no claim-side activity outstanding), so it issued the `workers` liveness write alone and `jobs_extended` is 0 |
| `heartbeat-tick-failure` | warning | n/a | `worker_id`, `consecutive_failures`, `error_class`, `error` | Each failed heartbeat tick |
| `heartbeat-hook-failure` | warning | `state_change` | `worker_id`, `cause`, `error` | Cancel controller failure inside heartbeat transaction |
| `heartbeat-lease-renewal-skipped` | warning | `state_change` | `worker_id`, `skipped`, `skipped_at_risk`, `skipped_safe`, `skipped_min_remaining_s`, `next_beat_gap_s` | A committed heartbeat beat could not renew due job-lock leases because another transaction held their rows, and at least one of them will pass its earliest reclaim deadline (lock lease or active `heartbeat_timeout`) before the next beat. Fires on onset and then at most once a minute while the hold persists; suppressed repeats log `heartbeat-lease-renewal-skipped-benign` at debug. The counter stays exact on every committed beat |
| `wf.chain_barrier_settled` | info | n/a | `schema`, `outcome`, `seat`, `count`, `barrier_ids`, `flow_ids` | A chain barrier settled, published strictly after the settling transaction committed. `outcome` is `released` / `failed_parent` / `flow_dead` / `cancelled_source`, `seat` is `reactive` / `healer`; `barrier_ids` and `flow_ids` are bounded samples naming which barrier of which run was settled |
| `heartbeat-tick-unexpected-error` | error | n/a | `worker_id` | Unexpected exception in heartbeat loop |
| `worker-registration-restored` | warning | `worker_registration_restored` | `worker_id`, `source` | The worker's `workers` row had been reaped by the stale sweep while the process was alive; a liveness write matched zero rows (heartbeat tick) or the election upsert hit the workers foreign key, and the worker restored its registration idempotently and kept running. `source` is `heartbeat` or `leader_election`. Occasional events are the designed recovery; a rising rate means the reap window is being crossed in production (stalled ticks or slow phases near `stale_workers_grace`) |
| `terminal-write-retry` | warning | `terminal_write_retry` | `job_id`, `actor`, `write`, `attempt`, `max_attempts`, `retry_in_ms`, `infra_error_class`, `infra_error_message` | A terminal write hit an infrastructure error (connection reset, pool-acquire timeout) and is about to be retried: one line per retried attempt (waits of 50, 200 and 800 ms, jittered, up to four attempts) |
| `terminal-write-retry-budget-exhausted` | warning | `terminal_write_retry_budget_exhausted` | `job_id`, `actor`, `write`, `attempt`, `elapsed_ms`, `budget_ms`, `infra_error_class`, `infra_error_message` | The write's retries ran out of wall time (5 s from the first attempt) before they ran out of attempts: each attempt was itself slow, the shape of a black-holed Postgres, so no further retry is made. `terminal-write-failed` follows unless the final bounded read-back confirms a lost acknowledgement and recovers the committed outcome |
| `terminal-write-ack-lost-recovered` | warning | `terminal_write_ack_lost_recovered` | `job_id`, `actor`, `write`, `attempt` | A terminal write's acknowledgement was lost. After a retry fence or an exhausted retry budget, the worker read the row back and confirmed the committed outcome. The caller processes that outcome instead of a fence miss, including the hooks, state publication and metrics that outcome owns |
| `terminal-write-ack-check-failed` | warning | `terminal_write_ack_check_failed` | `job_id`, `actor`, `write`, `attempt`, `infra_error_class` | The retry budget was spent and the one bounded read-back that would have confirmed whether the last attempt committed could not run (its own infrastructure error or timeout, class only). The write is reported failed with `terminal-write-failed`. If no attempt committed, lock-lease expiry recovers the row as usual; if one did commit, that state stands but its success-side work may be skipped because the worker could not confirm it |
| `pool-release-failed` | warning | `pool_release_failed` | `operation`, `error` | A pooled connection's release failed or timed out (5 s bound) after an enqueue/bulk-cancel op: the pool's release-time reset against a dead or parked connection. asyncpg terminates the connection either way and the op's own result stands; the WARNING is the operator's signal that the database is killing connections (mass count during a failover or restart) |
| `pool-conn-dead-on-acquire` | warning | `pool_conn_dead_on_acquire` | `operation`, `error` | The pool handed an enqueue/bulk-cancel op a connection the server had already killed; its first statement failed locally with asyncpg's `InternalClientError` and the op was retried once on a fresh connection: one line per retry, the failover/restart tax an operator can count per call site |
| `terminal-write-failed` | error | `terminal-write-failed` | `job_id`, `actor`, `actor_succeeded`, `job_error_class`, `infra_error_class`, `infra_error_traceback` | Every attempt of a terminal write failed and no committed outcome was confirmed. The worker disowns the job (its lease is no longer renewed). Usually the row stays `running` and lock-lease expiry reclaims it; after a lost acknowledgement and an inconclusive final read-back, the row may instead have committed, in which case that state stands but its success-side work is not run |
| `dispatch` | info | `dispatch` | `from_state`, `to_state`, `count`, `worker_id`, `queues`, `limit_n` | Each dispatch batch |
| `queue-cap-refresh-applied` | info | `queue_cap_refresh_applied` | `buckets` (bucket -> new slot count; `0` is a cap cleared to unlimited, whose bucket now drains) | A queue-cap refresh pass changed the slots of at least one subscribed queue, after `queue_control_channel` woke it or on the bounded fallback poll: the line an operator looks for after changing a cap. Its ABSENCE after a change they expected to apply is the quiet-failure signal; the leader's `leader.queue_caps` backstop and `taskq_worker_loop_unexpected_errors_total{loop="worker.queue_cap_refresh"}` cover a pass that stopped running |
| `queue-cap-refresh-transient` | warning | `queue_cap_refresh_transient` | `error`, `error_type` | One queue-cap refresh pass failed on a transient store error (a pool checkout timeout, a failover, a server-side cancel); the next notification or poll tick retries. A non-transient failure lands on the loop unexpected-error counter instead |
| `queue-partition-denied` | info | `queue_partition_denied` | `queue`, `partition_digest`, `reason`, `retry_after_seconds`, `remedy` | A claimed row's tenant partition had no free slot (`reason=concurrency`) or this worker's tracked-partition guardrail refused a new one (`reason=key_capacity`). Carries the queue and a truncated key digest, never the fairness key or the bucket name; the aggregate is `taskq.queue.partition_denials`. Classified anomaly, so `TASKQ_LOG_EVENTS_LEVEL=warning` keeps it; like every INFO-level anomaly it is suppressed at `off`. |
| `queue-partition-budget-changed` | info | n/a | `queue`, `partition_digest`, `stale_slots`, `slots` | A reconcile found the stored per-partition budget different from what the worker had applied: an operator edit met by a worker holding the older value. The bucket is re-applied or drained to match. Classified anomaly: kept at `warning`, suppressed at `off`. |
| `queue-partition-budget-retired` | info | n/a | `queue`, `partition_digest`, `prior_slots` | The partition's queue no longer carries a budget (cleared, or the `queues` row deleted), so the bucket drained. On a queue nobody cleared this means a row is being deleted underneath running work. Classified anomaly: kept at `warning`, suppressed at `off`. |
| `queue-partition-budget-applied` | debug | n/a | `queue`, `partition_digest`, `slots`, `prior_slots` | An existing bucket was re-applied at a changed budget. One line per tracked tenant per cap edit, so the aggregate lives in `taskq.queue.partition_capacity_reconciliations`. |
| `queue-fairness-key-ignored-on-strict-fifo` | warning | `queue_partition_footgun` | `queue`, `remedy` | A claimed row carried a fairness key on a `strict_fifo` queue, where claims are arrival-ordered and the key is inert. At most one line per queue per window, and the key is never logged. |
| `queue-round-robin-unkeyed-claims` | warning | `queue_partition_footgun` | `queue`, `remedy` | A claimed row had no fairness key on a `round_robin` queue, so it claims in the single `__null__` partition and a per-partition budget treats every unkeyed row as one tenant. At most one line per queue per window. |
| `queue-partitions-sampling-failed` | warning | `queue_partitions_sampling_failed` | `worker_id`, `error` | The leader's tenant-partition sampler did not complete a pass. The three partition gauges go ABSENT (never stale), and the read is counted on `taskq.maintenance_leader.sweep_timeouts{sweep_name="queue_partitions"}`. |
| `queue-partitions-sampler-disabled` | error | `queue_partitions_sampler_disabled` | `schema`, `reason` | The sampler's schema name failed identifier validation, so the process never samples partition load again. Error, not warning: a silently missing safety net for the process lifetime, not a skipped tick. |
| `slot-pool-acquire-failed` | error | `slot_pool_acquire_failed` | `pool`, `acquire_timeout`, `job_id`, `error_class`, `error_message` | A job's bounded acquire from the per-slot transaction pool failed: the job is left for lock-lease reclaim, not failed |
| `slot-conn-terminated-transaction-in-flight` | warning | `slot_conn_terminated_transaction_in_flight` | `job_id` | A cancelled slot's connection was still inside its transaction at release time, so it was terminated instead of returned to the pool: the server rolls the transaction back, the job row stays `running`, and lock-lease expiry reclaims it |
| `slot-pool-release-skipped-pool-closed` | warning | `slot_pool_release_skipped_pool_closed` | `job_id`, `error_class`, `error_message` | The slot pool was closed underneath the job (credential-rotation drain or teardown); release is refused or the proxy was already released back: the connection is already gone and the job's real outcome is preserved |
| `slot-pool-release-skipped-conn-dead` | warning | `slot_pool_release_skipped_conn_dead` | `job_id`, `error_class`, `error_message` | The slot connection was terminated underneath the job (credential-rotation drain or teardown close-timeout): even the transaction probe cannot run on it; the terminator owns its disposal and the job's real outcome is preserved |
| `consume-rate-limit-denied-noop` | debug | n/a | `from_state`, `to_state`, `cause` | Reservation denied but no state transition occurred |
| `prune-completed` | info | `prune` | `status`, `count`, `cutoff`, `duration_ms` | Per-status completion line from the prune sweep (Sweep 5); its failures are `prune-failed` (error) and the batch rows it removed are `batches pruned` (info) |
| `archive-expiry-completed` | info | `archive_expiry` | `status`, `count`, `expire_before`, `duration_ms` | Per-status completion line from the archive expiry sweep (Sweep 6); its failures are `archive-expiry-failed` (error) |
| `shutdown-phase` | info | `shutdown_phase` | `phase`, `elapsed_seconds`, plus the line's own account: every emission carries `active_jobs_count` **except the RELEASING close**, which carries `released`/`noop`/`cancelled`/`unsettled`/`entries`/`held_seconds` instead. FORCING's close adds `deliveries_delivered`/`deliveries_refused`/`unprobed`/`probes_failed`; CANCELLING adds `cancel_origin_counts`; `EXITED` closes the sequence with `active_jobs_count` and the total `elapsed_seconds` | Seven emissions per shutdown: one when DRAINING begins, one when CANCELLING begins, one at FORCING's start and one at its close, one at RELEASING's start and one at its close, then `EXITED`. The RELEASING counters partition the entries the phase started (`released + noop + cancelled + unsettled == entries`), which is why `entries` is emitted beside them: `released` is `mark_interrupted` landing; `cancelled` is the operator's own verdict landing (including the row whose release fence declined because the operator's mark landed first); `noop` is a row cleanly fenced by another writer (already moved or settled — never a failed or detached write, and never counted beside `cancelled`); `unsettled` is a write that did not answer — an external cancellation detached it, PG failed it, or the remaining budget expired before it answered — whose recovery is the lease-expiry sweep or the operator's own ladder. `held_seconds` is how long the release hold was imposed. FORCING's `unprobed` counts the probes with no answer inside the remaining budget (never started, or detached after the bounded join) and `probes_failed` those that answered with a failed write, so an exhausted budget never reads as a completed phase |
| `shutdown-phase-cancel-absorbed` | warning | `shutdown_phase_cancel_absorbed` | `phase`, `entries`, `note` | An external cancellation of the orchestrator was delivered into the phase's per-entry tasks and every arm absorbed it, so the phase ran to completion instead of stopping. `note` carries the caveat: an arm that absorbed the cancel by detaching its shielded write did so without awaiting the write's completion, so its entry is accounted as `unsettled` |
| `shutdown-phase-straggler-detached` | warning | `shutdown_phase_straggler_detached` | `phase`, `detached`, `job_ids`, `note` | The phase budget expired (or an external cancellation arrived) and these entries absorbed the cancellation past the bounded join grace, so the phase returned without them. Their statements finish detached and nothing awaits the result: the entries are absent from the phase's result (counted `unprobed`/`unsettled`) and their rows are recovered by the lease-expiry sweep or the operator's own ladder |
| `workflow-cancel-terminal-failed` | warning | n/a | `job_id`, `flow_id`, `error_type`, `stage`, `acquire_timeout_s`, `error` | The workflow engine could not settle a node's operator-cancel terminal: the settlement transaction rolled back, the `CancelledError` that carries the real cancel signal still propagates, and the cancel ladder's later workflow-aware write (the `wf_cancelled_claims` arm) is the retry that owns the row. `stage` is the settlement step the write escaped from — `read_claim`, `adopt_ledger`, `fence_nested_claims`, `finalize_node`, `wake_emit_backpressure`, `project_auto_event` — or, for a failure outside those tagged steps, `terminalize_operator_cancelled_claim` |
| `workflow-cancel-write-failed` | warning | n/a | `job_id`, `error_type`, `stage`, `acquire_timeout_s`, `error` | The shutdown release could not reach the workflow door for a node it was releasing (a `CancelledError` — the orchestrator's own cancellation — is passed through silently and is not this event). Same `stage` vocabulary, with `terminalize_workflow_operator_cancel` as the untagged fallback. The release is reported `unsettled` and the row keeps its lease until the workflow recovery owners adopt it — never silently re-labelled by the generic writer |
| `workflow-redact-hook-failed` | warning | n/a | `hook_error_class`, optional `flow_id`, `step_key` | A workflow's `redact=` hook raised or returned a non-`str` value while a failure was being persisted. The write fails closed: the affected job and ledger fields, and capture when enabled, carry `[redacted: redaction hook failed]` instead of raw text, and the hook failure does not crash the write. `hook_error_class` names the exception's class only (such as `TypeError` for a non-string return), never its message or returned value, which could contain the text the hook was asked to mask. `flow_id` and `step_key` are included when supplied by the caller so operators can locate the failing run and workflow. The warning survives every `TASKQ_LOG_EVENTS_LEVEL` |
| `ratelimit-rollback-failure` | error | n/a | `handle_name`, `operation`, `error_class`, `error`, `acquired_count`, `timeout_seconds`, `cleanup_budget_seconds` | One recorded rate-limit/reservation handle could not be released during composition rollback or post-actor release: the release raised or exceeded its slice of the composition's shared cancellation-cleanup envelope (`timeout_seconds`, the slice this attempt ran under — the envelope divides what remains proportionally across the handles still to release, so a hung handle cannot starve its siblings; `cleanup_budget_seconds`, 5 s, is the whole envelope). Rollback continues with the remaining handles, and the same failure increments `taskq.ratelimit.refund_failures`. The exception rides the line as `exc_info`, so its traceback is in the redacted exception stream; `acquired_count` is how many handles the composition held when unwinding began |
| `ratelimit-cancel-inflight-timeout` | warning | n/a | `handle_name`, `backend`, `timeout_seconds`, `cleanup_budget_seconds` | A composition cancellation arrived while a rate-limit/reservation store acquire was still in flight, and it had not settled within its share of the cleanup envelope (`timeout_seconds`: the whole envelope when the composition held no handles, half of it when earlier handles must keep the rest for their rollback; `backend` names the store actually serving the acquire, so a Redis-configured bucket that fell back to Postgres reports `postgres`). The acquire is cancelled and its late outcome retrieved; any spend its store write already committed cannot be refunded, so the line and the matching `taskq.ratelimit.refund_failures` increment are the record of that residual. Read it beside `ratelimit-rollback-failure`: this one means the in-flight acquire itself was abandoned, that one means a known handle could not be released |
| `ratelimit-cancel-inflight-error` | warning | n/a | `handle_name`, `backend`, `error_type`, `error` | A store acquire whose caller was cancelled settled with an exception (the store failed while the cancellation was in flight): the outcome is retrieved and reported here rather than discarded. The store may have committed before the response failed, leaving no decision to refund, so the matching `taskq.ratelimit.refund_failures` increment records that unrecovered residual; when the exception belongs to the store-dependency family the matching `taskq.ratelimit.acquire_dependency_failures` increment also records the outage — a cancellation overlapping a store outage stays visible instead of surfacing only when a surviving caller reports it. Ordinary `ReservationUnavailable` denials are not errors and never reach this line. `error` is redacted |

`state_change` events also carry `cause`, `bucket_name`, `delay_seconds`, and
similar context fields depending on the transition.

`workflow-cancel-terminal-failed` and `workflow-cancel-write-failed` both carry
`acquire_timeout_s`: the pool-checkout bound the attempt was dispatched under,
which is `dispatcher_command_timeout` unless the caller supplied its own. Read
it beside `error_type` — a `TimeoutError` at that bound is a contended pool, a
Postgres error is a failing statement, and the two have nothing in common at
3am. See [the `TaskQRunningLeaseExpired`
runbook](runbooks.md#taskqrunningleaseexpired) for the recovery owners that
adopt what these lines report.

### Payload redaction

`obs.redact_payload(payload)` returns the first 16 hex characters of the
SHA-256 digest of the JSON-serialized payload. Raw payload content is never
written to logs. Use this when you want to correlate log lines with a specific
payload without exposing its contents:

```python no-exec — not executed: fragment, names bound by an earlier fence
ctx.log.info(
    "state_change",
    kind="state_change",
    from_state="pending",
    to_state="running",
    payload_hash=obs.redact_payload(payload),
)
```

### Exception redaction

Exception text reaches both spans and JSON logs, and from there whatever
telemetry backend is configured. Before it does, TaskQ drops Postgres
`DETAIL:` lines and masks credentials in the text. The masks run in linear
time over the message: URI userinfo and password-family query parameters,
libpq keyword/value connection strings, OAuth token names, JWTs,
presigned-URL signatures, `Cookie:`/`Set-Cookie:` header values, and
`Bearer`/`Token`/`Basic` scheme values. The `tors>=0.25.0` `auth_headers`
rule covers both the `Authorization:` header form and the bare header value;
a bare scheme value masks only at 16+ characters and when it carries a
digit, so prose like `token rate-limiting-algorithm` survives. `uri_userinfo`
splits authority userinfo at the RFC 3986 last `@` so passwords containing
`@` mask whole while `@` in path, query, and fragment components survives,
and it accepts an email-shaped username, so an Azure
`postgresql://alice@contoso.com:s3cr3t@host/db` masks to
`postgresql://alice@contoso.com:***@host/db`. `cookie_headers` masks a
`Cookie:`/`Set-Cookie:` header's whole value -- anchored on an RFC 6265
`<cookie-name>=` pair, so prose such as `cookie: missing from request` and
non-cookie values survive -- in a bare HTTP header, under a wrapper quote,
and in JSON, Python-repr, and backslash-escaped frames; TaskQ's own
`taskq_session`, `taskq_csrf_token`, `taskq_oidc_state`, and
`taskq_saml_request` cookies included. The `oauth_tokens` rule consumes
backslash-escaped values whole, and
`scrub_log_text` runs to a bounded fixed point in one call, so nested
password-bearing userinfo whose password run contains a query parameter
(`x://u:p&pwd=a/b&x@h`) collapses to `x://u:***@h` without TaskQ reapplying
the scrub. (When a query parameter appears inside a username segment before
`:` instead of inside the password run, such as `x://u&pwd=a/b&:pw@h`,
`uri_query_creds_extended` masks the query parameter to `x://u&pwd=***&:pw@h`
and `uri_userinfo` leaves the remaining authority untouched rather than
treating query-like delimiters as a username; TaskQ also omits
`uri_query_creds_bare` so already-masked values do not swallow trailing
`;`/`,` diagnostic context.) The canonical pass runs
`uri_userinfo` ahead of the `DETAIL:` drop, so an escaped `DETAIL:` run can
never delete the `@host` that userinfo anchors on and leave the password
bare; the two share one fail-closed boundary, which is why a pathless
`https://host:8080\nDETAIL:…` masks the port while
`https://host:8080/api\nDETAIL:…` keeps it. TaskQ adds one rule of its own
for the unanchored `aws_secret_access_key` and `secret_access_key` shapes
(`name: value`, a JSON body, a repr) that the `=`-delimited query and
conninfo rules do not reach. Its key matcher compares trailing whole name
segments with camelCase and separator equivalence, so AWS STS responses and
boto credential dicts (`SecretAccessKey`, `secretAccessKey`,
`secret_access_key`) are masked alongside `aws_secret_access_key`,
`awsSecretAccessKey`, `AwsSecretAccessKey`, hyphen-separated and
dot-separated spellings, and keys ending in those segments
(`my_aws_secret_access_key`), while settings with a different trailing
segment (`aws_secret_access_key_id`, `aws_secret_access_key_file`,
`awsSecretAccessKeyExpiry`) or no segment boundary
(`aws_secret_access_keyed`, `awssecretaccesskey`) ride. The
quoted `=` form (`aws_secret_access_key='…'`) normalizes to
`aws_secret_access_key=***`, matching how those rules render `password=`. The
upstream default secret families include major vendor keys, PEM key blocks,
and marker-scoped `Bearer <jwt>` tokens. Recognized secrets write as short
correlation tokens (`AKIA~d46f248e6407`, `Bearer~6bada339e180`) so log lines
stay joinable across services without carrying the secret; a masked URI keeps
its shape so an operator can still tell which credential moved
(`postgresql://taskq:***@host`).

Only `DETAIL` is dropped. It is the line that quotes caller-supplied row
values: `Key (idempotency_key)=(tenant-4417) already exists.`, and TaskQ's
`idempotency_key`, `identity_key` and `fairness_key` routinely hold tenant or
subject identifiers. `HINT:` (Postgres's suggested fix) and `CONTEXT:` (the
PL/pgSQL call stack) are structural, carry no row values, and are kept.

By default an operator sees:

```
duplicate key value violates unique constraint "jobs_idempotency_key_key"
HINT:  Perhaps you meant to reference the column "jobs.queue".
CONTEXT:  PL/pgSQL function taskq.enqueue(text) line 12 at SQL statement
```

| Variable | Default | Effect |
|---|---|---|
| `TASKQ_EXCEPTION_REDACTION_ENABLED` | `true` | Applies to worker processes (`taskq worker` and isolated actor child processes): when `false`, `DETAIL:` lines are **not** dropped, on both the span and the log path. CLI and admin processes (`taskq ui serve`, `taskq migrate`, etc.) always keep redaction enabled. |
| `TASKQ_EXCEPTION_MESSAGE_MAX_CHARS` | `2000` | Bound on the scrubbed `error_message` carried by the `job_exception` / `job_timeout` log lines and the span's exception event; a truncated message ends with the dropped character count. The durable `ErrorInfo` row (what the admin UI and `JobRow.error_message` read) keeps the full text. |

Setting it to `false` is a debugging aid, not a production setting. What you
gain is the offending row value, usually the fastest way to identify which
caller collided. What you expose is that value (a tenant or subject
identifier) written to spans, to logs, and to every configured telemetry
vendor, where it is retained under that vendor's policy rather than yours.
The worker logs an `exception-redaction-disabled` WARNING on every startup
while it is off, so an audit of startup logs will find it.

Credential and secret masking is **not** covered by this toggle and is always
applied — URI credentials, libpq connection parameters, auth and cookie
headers, OAuth and JWT tokens, presigned-URL signatures, and vendor secrets
stay masked even when `DETAIL:` lines are re-enabled. There is no debugging
case for shipping a password or token to a telemetry backend. For URIs, the
mask covers the standard form (`postgresql://taskq:***@host`), the
empty-username form (`postgresql://:***@host`, which is what a DSN renders when
only a password is set), and credential-named query parameters (`?password=***`, `?token=***`,
`?client_secret=***`).

**Pydantic validation-input stripping is likewise always on and independent of
`TASKQ_EXCEPTION_REDACTION_ENABLED`.** Whenever `PayloadValidationError` or a
`pydantic.ValidationError` (directly raised, chained via `__cause__` /
`__context__`, or inside an `ExceptionGroup`) is rendered for durable error
records, spans, or logs, TaskQ strips Pydantic's rejected `input_value` (and
`errors.pydantic.dev` URLs) and retains only the safe structural diagnostics:
the model title and each error's `loc`, `msg`, and `type`. Setting
`TASKQ_EXCEPTION_REDACTION_ENABLED=false` never re-exposes rejected validation
inputs. When you need to inspect the offending value, read the stored
`jobs.payload` column inside the database trust boundary for a dispatch-time
failure, or inspect the caller's original request for an enqueue-time refusal
(nothing was stored).

### Logging inside an actor

`ctx.log` is a `structlog.stdlib.BoundLogger` already bound with `job_id`,
`actor`, `queue`, `attempt`, and `trace_id`. `worker_id` arrives via
contextvars. You do not need to add these fields manually.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import actor
from taskq.context import JobContext


@actor
async def my_actor(payload: Payload, ctx: JobContext[Payload]) -> Result:
    ctx.log.info("processing-started", item_count=len(payload.items))
    for item in payload.items:
        ctx.log.debug("processing-item", item_id=item.id)
    return Result(...)
```

---

## 5. Log format examples

### JSON (`TASKQ_LOG_FORMAT=json`)

```json
{
  "event": "state_change",
  "kind": "state_change",
  "job_id": "018e1234-abcd-7000-8000-000000000001",
  "actor": "send_email",
  "queue": "default",
  "attempt": 1,
  "from_state": "running",
  "to_state": "succeeded",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "worker_id": "018e5678-ef01-7000-8000-000000000002",
  "timestamp": "2025-01-15T10:23:45.123456Z",
  "level": "info",
  "logger": "taskq.worker._consumer"
}
```

### Console (`TASKQ_LOG_FORMAT=console`)

```
2025-01-15T10:23:45.123456Z [info     ] state_change    actor=send_email attempt=1 from_state=running job_id=018e1234-... queue=default to_state=succeeded
```

The console renderer uses `structlog.dev.ConsoleRenderer`. Field ordering and
coloring depend on the structlog version.

---

## 6. Testing observability

### Setting up a test tracer

`taskq.testing.otel.setup_tracer` creates an in-process `TracerProvider`
backed by `ListSpanExporter` and patches `obs.get_tracer` for the duration of
the test:

```python
import pytest
from taskq.testing.otel import setup_tracer, ListSpanExporter


async def test_span_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    provider, exporter = setup_tracer(monkeypatch)

    # ... run enqueue or dispatch ...

    consumer = exporter.span_named("process my_actor")
    assert consumer is not None
    assert consumer.kind == trace.SpanKind.CONSUMER
```

`ListSpanExporter` helpers:

| Method | Returns |
|---|---|
| `span_named(name)` | First `ReadableSpan` with that name, or `None` |
| `spans_named(name)` | All `ReadableSpan` objects with that name |
| `events_on(span_name, event_name)` | All events named `event_name` on the first span named `span_name` |
| `spans_with_kind(kind)` | All spans with the given `SpanKind` |

### Setting up a test meter

`taskq.testing.otel.setup_meter` creates a per-test `MeterProvider` backed by
`InMemoryMetricReader` and patches every synchronous singleton in
`taskq.obs._otel` — all counters, histograms, and the up-down counter — plus
the two per-queue worker capacity gauges and `obs.get_meter`. Emissions from those
instruments, and from lazy instruments resolved through the patched meter,
reach the reader. The remaining observable gauges are opt-in by canonical
metric name through `extra_instruments`. Assertions read straight off the reader:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.otel import setup_meter, counter_value, histogram_points


async def test_metrics_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    reader = setup_meter(monkeypatch)

    # ... run enqueue and dispatch ...

    assert counter_value(reader, "messaging.client.published.messages") >= 1
    assert counter_value(reader, "messaging.client.consumed.messages") >= 1
    assert len(histogram_points(reader, "messaging.process.duration")) >= 1
```

Metric query helpers:

| Helper | Returns |
|---|---|
| `collect_metrics(reader)` | All `Metric` objects from the reader |
| `counter_value(reader, name)` | Summed integer value for a counter |
| `counter_data_points(reader, name)` | `list[NumberDataPoint]` for a counter |
| `histogram_points(reader, name)` | `list[HistogramDataPoint]` for a histogram |

### Autouse fixtures

`taskq.testing.otel` exports three `autouse` pytest fixtures that are imported
into `conftest.py`:

- `_otel_enabled_guard`: snapshots and restores `_otel_enabled` around each test
- `_otel_gauge_cache_guard`: resets the process-global OTel gauge caches around
  each test (via `reset_otel_gauge_caches`)
- `_logging_configured_guard`: resets structlog configuration, removes
  `ProcessorFormatter` handlers, and resets the `"taskq"` logger level around
  each test — a thin delegation to the public `logging_configured_guard()`
  context manager, which a test can also drive directly

These fixtures apply suite-wide only when registered through `conftest.py`, as in
TaskQ's own suite; importing another helper from `taskq.testing.otel` does not register
them with pytest. See [../api-reference/testing.md](../api-reference/testing.md) for the
full fixture inventory.

### Isolating logging state

`taskq.testing.isolated_logging_state()` is the public context manager for a
test that configures structlog or TaskQ's logging bootstrap itself: the block
runs against a clean sandbox and the host's exact pre-entry state is restored
on exit — by return, by exception, and across nested blocks — so one test's
logging configuration never leaks into the next. It shares the reset and
structlog lazy-proxy sweep the autouse `_logging_configured_guard` fixture
delegates to, and adds the snapshot/restore a per-test fixture does not need.
The sandbox is process-global, so do not enter it concurrently from threads or
async tasks. The full contract, its restoration list, and a worked example are
in [testing.md, Isolating logging state](testing.md#isolating-logging-state).

### Verifying trace context propagation

To verify trace propagation end to end in a test, enqueue a job, advance it
to `running`, call `dispatch_one_job`, and assert that the consumer span
carries a link whose `trace_id` and `span_id` match the producer span:

```python no-exec — not executed: fragment, names bound by an earlier fence
producer = exporter.span_named("enqueue _integration_test_actor")
consumer = exporter.span_named("process _integration_test_actor")

assert len(consumer.links) == 1
assert consumer.links[0].context.trace_id == producer.get_span_context().trace_id
assert consumer.links[0].context.span_id == producer.get_span_context().span_id
```

---

## 7. Disabling OTel

Set `TASKQ_OTEL_ENABLED=false` to suppress all span and metric creation.
Structured logging is independent of this flag and remains active.

When OTel is disabled:
- `safe_start_span` yields a `NonRecordingSpan` (no-op).
- All `record_*` helpers return immediately without touching the meter.
- `ctx.span` is `None`.
- The unconditional counters (`taskq.cancellation.requested`,
  `taskq.backpressure.errors`, `taskq.deadline_exceeded_sweep.jobs_failed`,
  `taskq.jobs.reclaimed`, `taskq.backpressure.capacity_refresh_failures`)
  continue to record because they use the module-level instrument directly
  without checking the flag.

---

## 8. External OTLP collector

Add an OTel collector alongside the TaskQ worker services. The collector
receives spans and metrics on the standard OTLP gRPC port and forwards them
to your backend.

```yaml
# docker-compose.yml: collector service only
services:
  otel-collector:
    image: otel/opentelemetry-collector-contrib:latest
    command: ["--config=/etc/otel-config.yaml"]
    volumes:
      - ./otel-config.yaml:/etc/otel-config.yaml:ro
    ports:
      - "4317:4317"   # OTLP gRPC
      - "4318:4318"   # OTLP HTTP
```

Point the worker at the collector (the `[otel]` extra installed; the
worker wires the OTLP exporters from the endpoint at startup; see
[Exporter configuration](#exporter-configuration)):

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
OTEL_SERVICE_NAME=taskq-worker \
taskq worker --actors myapp.actors:registry
# startup log: otel-exporter-configured traces=otlp metrics=otlp logs= source=env
```

---

## 9. Error reporting (ErrorReporter Protocol)

OTel exception events and structured logs cover most error-observability
needs. For error handling that needs vendor-specific routing (DLQ to Sentry,
a custom alerting webhook, or an external audit log), TaskQ defines an
`ErrorReporter` Protocol that you implement and register as a DI provider.

### The Protocol

`ErrorReporter` is a `typing.Protocol` with a single async method:

```python
from typing import Protocol
from taskq import JobRow


class ErrorReporter(Protocol):
    async def report(self, job: JobRow, exception: BaseException) -> None: ...
```

The worker invokes `report()` after a job reaches a terminal `failed` state,
passing the final `JobRow` and the exception that caused the failure. The
argument order is `(job, exception)`: matching `OnRetryExhausted` (see
[Retries: `on_retry_exhausted` hook](retries.md#8-on_retry_exhausted-hook)).
The call is fire-and-forget with respect to the job lifecycle; a failing
reporter does not alter the job's terminal state.

The invocation is wrapped by `invoke_error_reporter`, which guards the call
with `asyncio.wait_for` using a timeout of 3 seconds (the `error_reporter_timeout`
default). `TimeoutError` and all other exceptions raised by `report()` are
caught, logged at `WARNING`, and counted on the `taskq.error_reporter.failures`
counter; they never propagate to the consumer loop.

### NullErrorReporter (default)

When no `ErrorReporter` is registered, the worker uses `NullErrorReporter`,
whose `report()` is a no-op. This is the default out of the box: no error
reporting happens beyond OTel exception events and structured logs.

### Registering a custom reporter

Implement the Protocol and register it as a DI provider. The worker resolves
it from the `ProviderRegistry` at dispatch time:

```python
from taskq import JobRow
from taskq.di import ProviderRegistry, Scope
from taskq.obs.error_reporter import ErrorReporter


class SentryErrorReporter:
    """Routes terminal failures to Sentry as breadcrumbs."""

    async def report(self, job: JobRow, exception: BaseException) -> None:
        # Send to Sentry, a webhook, an audit table, etc.
        # job carries the full final row: id, actor, status, error_class,
        # error_message, error_traceback, attempt, identity_key, ...
        # exception is the BaseException that caused the terminal failure.
        ...


registry = ProviderRegistry()
# Register the Protocol type with a pre-built instance:
registry.register_value(ErrorReporter, Scope.PROCESS, SentryErrorReporter())
```

The reporter is resolved through the standard DI scope chain (see
[Dependency Injection](dependency-injection.md)). Use `Scope.PROCESS` for
stateless reporters (most cases) or `Scope.LOOP` if the reporter holds a
connection that should be reused for the event-loop lifetime.

!!! note "Keep `report()` fast and resilient"
    `report()` runs on the worker's consume path. The library's
    `invoke_error_reporter` wrapper enforces a 3-second `asyncio.wait_for`
    timeout (the `error_reporter_timeout` default) and catches all exceptions,
    so a hanging or crashing reporter cannot block the terminal-state write
    indefinitely or crash the worker. Even so, keep external calls short and
    catch internal exceptions; a reporter that consistently times out delays
    terminal writes by up to 3 seconds per failure and increments the
    `taskq.error_reporter.failures` counter on each miss.

### The `taskq.error_reporter.failures` metric

When a registered `ErrorReporter.report()` itself raises an exception, the
worker catches it, logs a warning, and increments the
`taskq.error_reporter.failures` counter:

| Metric name | Unit | Attributes | Description | Conditional? |
|---|---|---|---|---|
| `taskq.error_reporter.failures` | `1` | `reporter_type` | `ErrorReporter` invocation failures. | yes |

The `reporter_type` attribute is the class name of the reporter that raised
(e.g. `"SentryErrorReporter"`, via `type(reporter).__name__`).
`NullErrorReporter` never raises, so this counter stays at zero unless a
custom reporter is installed and failing.

---

## Related documentation

- [actors.md](actors.md): `@actor` decorator, `JobContext`, `ctx.log`, `ctx.span`
- [workers.md](workers.md): worker lifecycle, `WorkerSettings`, pool configuration
- [ops.md](ops.md): operations & adoption: which metrics catch which failure mode
- [maintenance-sweeps.md](maintenance-sweeps.md): why the sweep instruments exist and how to read them together
- [runbooks.md](runbooks.md): the alerts these metrics feed, with confirm/remediate steps
- [../api-reference/testing.md](../api-reference/testing.md): test fixtures, `setup_tracer`, `setup_meter`
- [cancellation.md](cancellation.md): cancel phases, `cancel_phase_change` log events

---

## The observability triad (workflows)

ONE engine, three surfaces, no surface owns state:

1. **The metrics** — the gauge + the counters (the promtool-gated registry): `taskq.wf_progress_nodes_total{workflow, state}` and friends. A surface that wants a number reads the gauge, never its own query.
2. **The admin view** — the live graph page (the run explorer; see the workflows guide's "Visualizing workflows"): the rows-alone Mermaid + the SSE revisioned-snapshot feed + the node panel + the audit trail.
3. **The CLI** — `taskq flows` (one question, one command; see the CLI guide). The status derivation is THE derivation in all three surfaces — no mapping drift, because there is ONE source.

## The marking taxonomy (the node states' one vocabulary)

The node rows' statuses are the jobs table's own vocabulary (the workflow engine introduces no new enum values); the workflow-level status is the derivation table over them:

| Node status | Meaning | The admin graph's fill | The CLI's why-stuck answer |
|-------------|---------|------------------------|----------------------------|
| `pending` (deps 0, no hold) | queued, dispatchable | grey | — (live) |
| `pending` + `deps_pending > 0` | JOIN-WAIT: waiting on the declared parents | grey | the deps counter + the remedy |
| `pending` + the hold marker | HELD: waiting on a human (the signal row is the truth) | **amber** | the gate + the hold id + the deadline + the remedy |
| `scheduled` | the ladder's backoff / the retry's sleep | grey | — (live) |
| `running` | an attempt is live | blue | — |
| `succeeded` | the terminal good | green | — |
| `failed` | the ladder exhausted (or `permanent`/`non_retryable`: one terminal) | red | the error + the headroom + the retry remedy |
| `absorbed` (a failed node whose edge's policy absorbed it) | surfaced in the envelope; the barrier does NOT fail | red | the policy named |
| `cancelled` | the cancel cascade took it | grey | — |

The workflow-level statuses (the derivation's output, precedence in order): `running` → `failed` → `blocked` → `complete` → `cancelled` → `pending`.
