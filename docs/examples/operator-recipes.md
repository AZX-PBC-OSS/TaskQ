# Operations and administration recipes

This page collects the commands and settings that cover most day-two work: sizing a worker, running several worker processes per pod, isolating tenants on one queue, triaging an incident, recovering the dead-letter queue, mounting the admin UI, wiring telemetry, and moving schema changes through a deploy pipeline. Every recipe is copy-paste ready; substitute your own DSNs, registry reference, queue names, and auth dependency. For complete option lists, see [Configuration](../guides/configuration.md) and [CLI](../guides/cli.md).

## 1. Production worker and client configuration

Start with one environment block shared by every worker process in a deployment. Tune these per workload.

```env
# Postgres: direct endpoint plus an optional PgBouncer endpoint.
TASKQ_PG_DSN_DIRECT=postgresql://taskq_app@db.internal:5432/taskq?sslmode=require
TASKQ_PG_DSN_POOLED=postgresql://taskq_app@pgbouncer.internal:6432/taskq?sslmode=require
TASKQ_PG_IS_POOLED=true
TASKQ_SCHEMA_NAME=taskq
# Throughput and leases
TASKQ_MAX_CONCURRENCY=16
TASKQ_LOCK_LEASE=60
TASKQ_HEARTBEAT_INTERVAL=10
TASKQ_HEARTBEAT_COMMAND_TIMEOUT=2
# Pool sizing
TASKQ_DISPATCHER_POOL_SIZE=8
TASKQ_HEARTBEAT_POOL_SIZE=4
TASKQ_POOL_MIN_SIZE=auto
TASKQ_POOL_MAX_QUERIES=1000000
TASKQ_POOL_MAX_INACTIVE_LIFETIME=300
# Queues this process consumes
TASKQ_QUEUES=default,priority
# Health and metrics listeners
TASKQ_HEALTH_HOST=0.0.0.0
TASKQ_HEALTH_PORT=8081
TASKQ_METRICS_PORT=9464
# Observability
TASKQ_OTEL_ENABLED=true
TASKQ_OTEL_AUTOCONFIGURE=true
TASKQ_LOG_FORMAT=json
TASKQ_LOG_LEVEL=INFO
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.observability:4317
OTEL_EXPORTER_OTLP_PROTOCOL=grpc
OTEL_SERVICE_NAME=taskq-worker
OTEL_RESOURCE_ATTRIBUTES=deployment.environment=production
# Optional: omit to run on Postgres alone.
TASKQ_REDIS_URL=rediss://redis.internal:6380/0
```

| Setting | What it controls |
|---|---|
| `TASKQ_PG_DSN` | Fallback DSN when neither split DSN is set. Its default points at `localhost`, so set the split DSNs for anything real. |
| `TASKQ_PG_IS_POOLED` | Declares that the pooled DSN reaches a transaction-mode pooler, so TaskQ turns off server-side prepared statements. Re-enable them with `TASKQ_PG_POOLER_PREPARED_STATEMENTS=true` only when the pooler-side role supports them. |
| `TASKQ_LOCK_LEASE` | Must cover the worst coherent chain of failed heartbeats. The settings loader rejects a combination that cannot work, so raise the heartbeat values with the lease. |
| `TASKQ_MAX_CONCURRENCY` | Sizes the worker pool at `int(max_concurrency * 1.5)`, so 24 connections here. Changing it requires a worker restart. |
| `TASKQ_POOL_MIN_SIZE=auto` | Resolves to `1` on a static DSN and `0` when a credential provider is active, so idle connections can rotate onto fresh credentials. |
| `TASKQ_DISPATCHER_COMMAND_TIMEOUT` | Defaults to `5.0` and must stay below `9.0` under the default watchdog settings. Raising it requires raising `TASKQ_WATCHDOG_STALE_FLOOR` too. |

The connection budget per worker is `dispatcher_pool_size + heartbeat_pool_size + int(max_concurrency * 1.5)`, plus the NOTIFY listener, the leader advisory-lock connection, and any per-slot transaction pool. Multiply by the pod count before you size the Postgres connection limit.

A web process that only enqueues jobs does not need the worker settings. Construct `TaskQ` with an explicit pool and Redis choice:

```python no-exec - needs a running PostgreSQL and an application module to import
import asyncio

from taskq import TaskQ


async def main() -> None:
    async with TaskQ(
        dsn="postgresql://taskq_app@pgbouncer.internal:6432/taskq?sslmode=require",
        schema="taskq",
        min_pool_size=2,
        max_pool_size=10,
        redis_url="rediss://redis.internal:6380/0",
        enable_redis=True,
        lazy_redis_open=False,
    ) as tq:
        print("schema:", tq.schema, "redis ready:", await tq.ping_redis())


asyncio.run(main())
```

Two of those keywords have no environment-variable equivalent. There is no `TASKQ_ENABLE_REDIS` variable; `taskq worker` and `taskq ui serve` decide Redis from whether `TASKQ_REDIS_URL` is set.

- `enable_redis=False` opts the client out of Redis entirely, so one settings file can export `TASKQ_REDIS_URL` for the workers while this process carries no broker. It refuses an explicit `redis_url`, `redis_client`, `redis_factory`, `redis_provider`, or `redis_protocol`.
- `lazy_redis_open=True` skips the eager `initialize()` that `open()` would run on the Redis client TaskQ owns. It requires an owned Redis source, so it cannot be combined with a caller-supplied `redis_client`. A successful `open()` is not proof of Redis readiness either way, so call `ping_redis()` for a readiness answer.

## 2. Multi-process workgroups and health checks

A workgroup supervisor runs several `taskq worker` subprocesses in one container, each with its own queues and concurrency. It restarts crashed children and exposes one aggregate health listener.

```toml
actors = "myapp.actors:registry"

[defaults]
max_concurrency = 8
worker_group = "production"

[supervisor]
shutdown_grace = 100.0
health_host = "0.0.0.0"
health_port = 8600

[[workers]]
name = "api"
queues = ["default"]
max_concurrency = 16
poll_interval = 0.5
metrics_port = 9464

[workers.health]
enabled = true
check_interval = 15
stale_after = 60

[[workers]]
name = "batch"
queues = ["priority", "reports"]
max_concurrency = 6
poll_interval = 2.0
queue_concurrency_reserved = { priority = 2 }
queue_concurrency_weights = { priority = 2, reports = 1 }
```

Validate the file inside the image you are about to deploy, because validation imports the actor registry and any DI registry it names:

```bash
taskq workgroup validate ./workgroup.toml
taskq workgroup start ./workgroup.toml
```

The group has `start` and `validate`, and no `run` subcommand. `validate` checks the TOML schema, resolves the runtime, imports every worker's `di_registry`, and prints any non-inheritable or unknown keys. It starts no workers and opens no database connection.

Two behaviours matter in Kubernetes:

- The supervisor strips `TASKQ_HEALTH_PORT` and `TASKQ_METRICS_PORT` from each child's environment and passes `--no-health-tcp`, so `[supervisor].health_port` is the only TCP health listener in the pod. Per-worker Prometheus ports come from `[[workers]].metrics_port` and are never inherited through `[defaults]`.
- The supervisor forwards its own `SIGHUP` to every living child, so one signal rotates the whole workgroup's credentials.

### Kubernetes checks for a standalone worker

A standalone `taskq worker` with `TASKQ_HEALTH_PORT` set serves `/live`, `/ready`, and `/metrics` over TCP. That listener answers without a bearer token, so keep the port on the pod network.

```yaml
containers:
  - name: worker
    image: myapp:latest
    command: ["taskq", "worker", "--actors", "myapp.actors:registry"]
    # env: the TASKQ_* variables from section 1, from a Secret or ConfigMap.
    ports: [{name: health, containerPort: 8081}, {name: metrics, containerPort: 9464}]
    livenessProbe: {httpGet: {path: /live, port: health}, periodSeconds: 10}
    readinessProbe: {httpGet: {path: /ready, port: health}, periodSeconds: 5}
```

`/live` answers whether the event loop is responsive, so a failure means restart the pod. `/ready` also pings Postgres and fails during shutdown, so a failure means stop routing new work to this pod. On platforms without HTTP checks, set `TASKQ_HEALTH_SOCKET_PATH` to a fixed path and use the Unix socket: `exec: {command: ["taskq", "health", "ready"]}`.

### Kubernetes checks for a workgroup pod

Add these entries to the container spec, pointing at `[supervisor].health_port`:

```yaml
ports: [{name: health, containerPort: 8600}]
livenessProbe: {httpGet: {path: /live, port: health}, periodSeconds: 10}
readinessProbe: {httpGet: {path: /ready, port: health}, periodSeconds: 5}
```

That listener fails closed outside a development environment: `taskq workgroup start` refuses to bind `health_port` when `TASKQ_HEALTH_TOKEN` is empty, unless you set `TASKQ_HEALTH_REQUIRE_TOKEN=false`. If you keep the token, add it to the check as an `Authorization: Bearer <token>` header from your manifest rendering step. If you disable the requirement, keep the port cluster-internal.

See [Workgroups](../guides/workgroups.md) for every supervisor and worker key, and [Production Deployment](../guides/deployment.md) for the full health-endpoint table.

## 3. Tenant isolation with round-robin queues

A queue runs `strict_fifo` by default, and `fairness_key` is accepted and ignored in that mode. Switch the queue to `round_robin` to make TaskQ rotate between fairness keys, then cap how many leased slots one key may hold. Use this when several tenants share a queue and one large tenant would otherwise fill every worker slot.

```python no-exec - the queue helpers require an asyncpg connection
import asyncpg

from taskq.worker.queue_ops import set_queue_max_concurrent_per_key, set_queue_mode


async def configure_ingest(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        # round_robin first: a per-key budget is only valid on a round_robin queue,
        # and returning to strict_fifo later requires clearing it first.
        await set_queue_mode(conn, "ingest", "round_robin", schema="taskq")
        await set_queue_max_concurrent_per_key(conn, "ingest", 4, schema="taskq")
```

Tag each enqueue with the tenant identifier:

```python no-exec - illustrative enqueue against your own actor registry
handle = await tq.enqueue(
    ingest_document, IngestPayload(document_id=doc_id), queue="ingest", fairness_key=tenant_id
)
```

The same configuration from the shell:

```bash
# Inspect what is stored. Queues with no row run on the defaults.
taskq queues list

# Round-robin dispatch, then a per-tenant budget of 4 leased slots.
taskq queues set-mode ingest round_robin
taskq queues set-max-concurrent-per-key ingest --max-concurrent-per-key 4

# Which tenant partitions hold slots right now.
taskq queues partitions ingest --limit 50
# The last line prints the cursor for the page after it; pass it back with --after.
```

Queue cap values fall within `1` and `10000`. There is no zero state for a queue cap: `--clear` returns the queue to uncapped, and a drain to zero belongs to the per-actor cap below.

### Throttling during an incident

All of these writes commit immediately and take effect on the next dispatch cycle, with no worker restart.

```bash
# Queue-wide: shrink the leased-slot cap. Running jobs finish; surplus slots
# are marked draining and are never handed out again.
taskq queues set-max-concurrent ingest --max-concurrent 4
taskq queues set-max-concurrent ingest --clear  # restore after the incident

# Per actor: drain one actor completely (0 is allowed here), then restore.
taskq actor-config set ingest_document --max-concurrent 0
taskq actor-config set ingest_document --clear-max-concurrent

# Stop new claims on the whole queue. Running jobs keep their lease, and cron
# keeps producing onto the queue, so the backlog still grows while paused.
taskq queues pause ingest
taskq queues resume ingest
```

A paused queue is not a failure state. The admin UI and `taskq insights balance` both treat it as intentional and report no capacity fault for it.

## 4. Incident triage and dead-letter recovery

Run the read-only diagnostics first. `taskq doctor` and `taskq insights` issue only `SELECT` statements, so both are safe against production mid-incident.

```bash
# Silent misconfigurations: actors with no stored row, leftover queue caps,
# stored max_concurrent=0, jobs pending for an actor nothing consumes.
taskq doctor --actors myapp.actors:registry --platform-grace-seconds 120

# Where the time went, per queue. Windows: 1h, 6h, 24h, 7d.
taskq insights all --window 1h
taskq insights wait --window 6h --queue ingest
taskq insights balance --window 6h

# Raw depth per queue, including the age of the oldest pending job.
taskq queues depth

# One job and its event timeline.
taskq job show 018f3c2a-7d1e-7a4b-9c11-2f9a1b6d0c33 --traceback
taskq job events 018f3c2a-7d1e-7a4b-9c11-2f9a1b6d0c33
```

`taskq doctor` exits `0` whenever it renders a report, even when it finds problems, because every condition it reports is one a worker keeps running through. Use `taskq actor-config diff` in CI when you want a non-zero exit on drift. The CLI has no `job list` subcommand, so use the admin Jobs page, `taskq queues depth`, or a read-only query against the `jobs` table.

### Preview a bulk cancel before running it

`cancel-where` refuses to run with no filter, and `--dry-run` prints the matching count and sample ids without writing anything.

```bash
taskq job cancel-where --queue ingest --status pending --older-than 2h \
  --reason "retiring the v1 ingest path" --dry-run

taskq job cancel-where --queue ingest --status pending --older-than 2h \
  --reason "retiring the v1 ingest path"
```

### Inspect the dead-letter queue

Every unresolved terminal failure gets one row in `{schema}.dead_letter_entries`. The row references the source job by id and copies no payload or traceback, so read those from `jobs`, with `jobs_archive` as the fallback tier.

```bash
taskq dlq list --queue ingest --limit 50
taskq dlq list --actor ingest_document --reason retries_exhausted --json
taskq dlq show 018f3c2a-11a0-7c02-8f31-6b0e6c2a9d10
```

```sql
SELECT dead_letter_id, source_job_id, actor, queue, dlq_reason, error_class, owner_kind, entered_at
FROM taskq.dead_letter_entries
WHERE state = 'open'
ORDER BY entered_at DESC
LIMIT 50;
```

`dlq_reason` is one of `poison`, `deadline_exceeded`, `crashed`, `non_retryable`, `retries_exhausted`, `failed`. `state` moves from `open` to `redriven`, `discarded`, or `source_reopened`. A second failure after the source was retried opens a fresh row.

### Redrive and discard, bounded

Preview the redrive, then run the same command without `--dry-run`:

```bash
# One episode, with a fresh attempt ceiling and time budget.
taskq dlq redrive 018f3c2a-11a0-7c02-8f31-6b0e6c2a9d10 \
  --max-attempts 5 --time-budget 2h --request-id 6f1c2c0e-8a4d-4c1e-9b2a-5d7f3e1a0c44

# A filtered set, bounded to 25 episodes.
taskq dlq redrive --actor ingest_document --error-class TimeoutError \
  --limit 25 --dry-run
```

A completed redrive leaves the source terminal and unretryable while its episode reads `redriven`. `taskq job retry` on that source then exits non-zero, because the clone is the re-run. Workflow nodes, batch members, and expired indefinite-retry rows are refused rather than cloned, and every refusal exits non-zero.

Discard closes episodes that can never be redriven, for example when the source was purged from both tiers:

```bash
taskq dlq discard 018f3c2a-11a0-7c02-8f31-6b0e6c2a9d10 \
  --reason-text "source purged during retention window"

taskq dlq discard --queue ingest --all --limit 50 \
  --reason-text "v1 ingest retired" --dry-run
```

`--reason-text` is required and is recorded on every closed entry. `--limit` bounds a bulk run (`1` to `1000`, default `100`).

In the admin UI, `GET {prefix}/dead-letters` lists open episodes and `GET {prefix}/dead-letters/{dead_letter_id}` explains one. Redrive needs two switches on: `TASKQ_ADMIN_ACTIONS_ENABLED=true` for writes in general, plus `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE=true`. Discard is gated by `TASKQ_ADMIN_ACTIONS_ENABLED` alone, because it never re-runs work.

## 5. Embedding the admin UI in FastAPI

The admin router mounts into your own FastAPI app. It is read-only by default: with `TASKQ_ADMIN_ACTIONS_ENABLED=false`, every mutation route answers `403` and the buttons are not rendered. It fails closed on authentication too: `TASKQ_ADMIN_UI_REQUIRE_AUTH=true` (the default) makes `create_router()` raise `RuntimeError` outside a development environment when no `auth_dependency` is given.

```python no-exec - needs a live PostgreSQL, Redis, and the host's own auth dependency
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

from taskq import TaskQ
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state

settings = TaskQSettings.load()
tq = TaskQ(settings=settings)

# Built before anything opens: construction reads client.schema only.
bundle = create_router(
    client=tq,  # routes follow the client's schema, backend, and Redis
    auth_dependency=require_operator,  # your FastAPI dependency
    extra_form_fields={"host_csrf"},  # your own hidden form field name
    enable_workflows=True,  # an explicit boolean wins over the setting
    base_path="/admin",
    settings=settings,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    # Long-lived LISTEN streams get their own pool so they cannot consume the
    # connections that render pages.
    stream_pool = await asyncpg.create_pool(
        str(settings.resolved_pg_dsn_direct), min_size=0, max_size=8
    )
    try:
        await tq.open()
        setup_admin_state(app, bundle, stream_pool=stream_pool)
        yield
    finally:
        # Close the client first so active LISTEN feeds end, then the host pool,
        # then the admin state that references both.
        await tq.close()
        await stream_pool.close()
        teardown_admin_state(app)


app = FastAPI(lifespan=lifespan)
app.include_router(bundle.router, prefix="/admin")
```

| Parameter | What it does |
|---|---|
| `client=` | Wires the admin to a `TaskQ` instance. Its schema, live backend, and Redis handle serve every route and follow `reload_credentials()` with no re-wiring. It cannot be combined with `backend=` or `redis_client=`. |
| `stream_pool=` | A dedicated pool for SSE `LISTEN` connections. It may be combined with `client=`, and TaskQ never closes it. |
| `auth_dependency=` | Your FastAPI dependency for every dynamic admin route, run before anything else. |
| `extra_form_fields=` | Additional `POST` field names your host submits to the three strict allowlists: `/jobs/bulk-cancel`, `/dead-letters/redrive`, `/dead-letters/discard`. Name a host-namespaced CSRF field here; TaskQ's own `csrf_token` check still runs. |
| `enable_workflows=` | `None` follows `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED` (default `true`), and an explicit boolean wins both ways. When it resolves `False`, the workflow pages, `/api/runs/*`, the flow progress stream, and `/sse/holds` answer `404`. |

The Fleet overview is the router's landing page. `GET {prefix}/` renders it and `GET {prefix}/api/fleet` returns the same snapshot as JSON, both served from one five-second memo. Under the default `taskq ui serve` mount that is `/admin/` and `/admin/api/fleet`.

The standalone `taskq ui serve` and the workgroup aggregate listener also refuse to start outside a development environment when `TASKQ_HEALTH_TOKEN` is empty, unless you set `TASKQ_HEALTH_REQUIRE_TOKEN=false`. Set the token when your platform can send it, or disable the requirement and keep the port cluster-internal.

For OIDC or SAML instead of a custom dependency, set `TASKQ_SSO_BACKEND=oidc` or `saml` with the matching `TASKQ_OIDC_*` or `TASKQ_SAML_*` values. See [SSO / SAML](../guides/sso.md). For the full parameter table, reverse-proxy setup, CSRF details, and framing policy, see [Admin UI](../guides/admin-ui.md) and [FastAPI Integration](../guides/fastapi.md#give-the-admin-its-own-render-pool).

## 6. Observability, alerting, and credential rotation

### Trace and metric export

TaskQ emits through the OpenTelemetry API. With the `[otel]` extra installed, `taskq worker` installs SDK providers from the standard OTel variables at startup whenever `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER`, or `OTEL_LOGS_EXPORTER` is set. Export to a collector with `OTEL_EXPORTER_OTLP_ENDPOINT` (for example `http://otel-collector.observability:4317`), `OTEL_EXPORTER_OTLP_PROTOCOL=grpc`, `OTEL_SERVICE_NAME`, and `OTEL_TRACES_EXPORTER=otlp` with `OTEL_METRICS_EXPORTER=otlp`, while `TASKQ_OTEL_ENABLED` and `TASKQ_OTEL_AUTOCONFIGURE` stay `true`. A misspelled exporter name or a protocol no installed exporter speaks fails startup rather than leaving a pipeline that looks configured. The `otel-exporter-configured` startup line reports what was wired.

### Prometheus scrape

Set `TASKQ_METRICS_PORT` on each worker (it needs the `[prometheus]` extra and `TASKQ_OTEL_AUTOCONFIGURE=true`). Each worker then serves every series that process records at `http://<TASKQ_HEALTH_HOST>:<port>/metrics`. Series are per process, so scrape every pod. The admin process serves a different set, its own SSE series, at `/jobs/health/metrics`.

```yaml
scrape_configs:
  - job_name: taskq-workers
    static_configs:
      - targets: ["taskq-worker-0.taskq.svc:9464", "taskq-worker-1.taskq.svc:9464"]
  - job_name: taskq-admin
    metrics_path: /jobs/health/metrics
    static_configs:
      - targets: ["taskq-admin.taskq.svc:8080"]
```

The bundled alert rules live at `src/taskq/contrib/prometheus/rules.yaml`, and each alert name maps to a section in [Alert Runbooks](../guides/runbooks.md) with the confirming query and remediation steps. Copy the rule bodies from the bundled file and override thresholds in your own configuration. For example, `TaskQDeadLetterDepthHigh` fires on `taskq_jobs_dead_letter_depth > 100` for 15 minutes, and `TaskQDeadLetterAgeHigh` fires on `taskq_jobs_dead_letter_oldest_age_seconds > 86400` for 30 minutes.

### Rotating credentials

Point the process at a provider with a `module:attr` reference. The reference may name a provider instance, a synchronous zero-arg factory returning one, or a provider class with no required constructor arguments.

```bash
export TASKQ_PG_CREDENTIAL_PROVIDER=myapp.identity:entra
export TASKQ_REDIS_CREDENTIAL_PROVIDER=myapp.identity:entra
export TASKQ_RELOAD_INTERVAL=3600

taskq worker --actors myapp.actors:registry
```

The providers come from the optional extras:

```python no-exec - each provider needs its cloud or secrets backend reachable at runtime
import hvac
from azure.identity.aio import DefaultAzureCredential

from taskq.aad import EntraIdProvider
from taskq.aws import RdsIamProvider
from taskq.vault import VaultDynamicProvider

# Microsoft Entra ID: managed identity, token as the Postgres password.
entra = EntraIdProvider(DefaultAzureCredential(), managed_identity_client_id="<mi-client-id>")
# AWS IAM RDS: SigV4 token as the password, 15 minute lifetime.
rds = RdsIamProvider(
    "postgresql://taskq_iam@db.internal:5432/taskq?sslmode=require", region="eu-west-1"
)
# HashiCorp Vault: a fresh username and password lease pair per build.
vault = VaultDynamicProvider(
    hvac.Client(url="https://vault.internal:8200"),
    pg_role="taskq-app",
    redis_role="taskq-redis",
)
```

Set the cadence for an embedded worker with a `ReloadSchedule`. `configured` is the operator interval; `cap_by_lease=True` treats it as a ceiling, so a Vault lease shorter than the interval tightens the cycle.

```python no-exec - illustrative; worker_main needs an open PostgreSQL and the actor registry
from taskq.auth import ReloadSchedule, build_worker_connections
from taskq.settings import WorkerSettings
from taskq.worker import worker_main

settings = WorkerSettings.load()
connections = build_worker_connections(
    settings,
    pg_provider=entra,
    reload_schedule=ReloadSchedule(configured=3600.0, cap_by_lease=True),
)
worker_main(settings, actor_registry=ACTORS, connections=connections)
```

- A username-and-password lease pair cannot refresh in place, so it is replaced when the pool is rebuilt. That rebuild happens on `SIGHUP` and on `TASKQ_RELOAD_INTERVAL`.
- Send `SIGHUP` to a workgroup supervisor to rotate its health pool and every child at once: `pkill -HUP -f 'taskq workgroup start'`.
- A reference that fails to import, resolves to `None`, or names a Redis provider without `TASKQ_REDIS_URL` exits non-zero at startup. There is no silent fallback to the DSN password.
- To keep one service on static credentials, name the sentinel for that service: `--redis-credential-provider taskq.auth:USE_STATIC_CREDENTIALS`.

See [Managed Identities & BYO Connections](../guides/managed-identities.md) for the protocol definitions, factory builders, and the full token-refresh behaviour.

## 7. Schema migrations in CI/CD

Migrations are forward-only and recorded in `{schema}.schema_migrations` with a SHA-256 checksum. There is no down migration: to revert, restore a backup taken before the change.

```bash
# What is applied, what is pending, and whether any checksum drifted.
taskq migrate status

# Pre-deploy step: safe against both the old and the new release.
taskq migrate up --phase pre

# After every pod runs the new release, once, by hand.
taskq migrate up --phase post
```

`taskq migrate status` exits `1` on checksum drift or an INVALID index, so it works as a deploy gate. `taskq migrate up` takes a session-level advisory lock, so two replicas starting the same job at once serialize instead of racing.

Some migrations are split into a `pre` and a `post` file: `pre` adds what the new release needs and keeps what the old one still uses, while `post` removes the old structures. A bare `taskq migrate up` applies both, which is right for a fresh install and wrong anywhere a rollout can overlap.

| Step | Command | When |
|---|---|---|
| Pre-deploy job or init container | `taskq migrate up --phase pre` | Before or during the rollout. Safe on every pod. |
| Rollout | your normal deploy | Wait until every pod runs the new release. |
| Post-deploy | `taskq migrate up --phase post` | Once, from a manually triggered job. Never from an init container or a per-pod hook. |

A worker that starts against a schema with a pending `pre` migration refuses to boot and names the missing files. A pending `post` migration never blocks boot, so that middle state is the rollout window by design. `TASKQ_MIGRATE_ON_START=true` applies `pre` migrations only, and only `taskq ui serve` reads it.

For a deploy tool or a test harness, run the same apply under the advisory lock:

```python no-exec - needs a live PostgreSQL and performs real DDL
import asyncio

from taskq.migrate import apply_pending_locked

applied = asyncio.run(
    apply_pending_locked(
        "postgresql://taskq_migrator@db.internal:5432/taskq?sslmode=require",
        schema="taskq",
        phase="pre",
    )
)
print([migration.filename for migration in applied])
```

`apply_pending_locked` polls `pg_try_advisory_lock` with backoff, applies the pending files, and releases the lock. Pass `conn=` or `conn_factory=` when the caller already owns the connection, and `pg_provider=` when the migration connection should authenticate through a rotating credential.

Other flags for a pipeline: `--target 01.00.52_02` stops after one version, `--max-steps 3` caps how many files one run applies, `--ddl-lock-timeout 5` bounds how long a migration's DDL waits for a table lock, and `--allow-checksum-drift` proceeds past a drifted ledger after you verify the edit is safe.

For readiness endpoints, read the schema state without writing or taking a lock: `taskq.migrate.schema_status(conn, schema=...)` returns a snapshot with `is_ready` (no pending `pre` migrations and no drift) and `is_current` (the full `pre` plus `post` set converged). The predicates and a SQLAlchemy variant are in [Production Deployment](../guides/deployment.md). Use `is_ready` for pod readiness and `is_current` for a post-deploy verification job. See [Upgrading](../guides/upgrading.md) for the forward-only migration policy, the shipped-file immutability rule, and recovery procedures.
