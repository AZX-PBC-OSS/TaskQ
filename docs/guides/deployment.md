# Deployment

This guide covers running TaskQ in production: containers, migrations, health checks,
Kubernetes, Compose, workgroups, and the settings that must be right before
traffic arrives.

For the settings themselves, see [Configuration](configuration.md). For day-2
operations, see [Operations](ops.md).

## Deploy checklist

Before the first production deploy, verify:

- Postgres 18.6 or newer, with a direct DSN for session-scoped work.
- Migrations applied as a pre-deploy step.
- Database roles applied with `taskq roles apply` and verified with
  `taskq roles verify`.
- `TASKQ_SCHEMA_NAME` identical in every process.
- `TASKQ_QUEUES` covers every queue producers use.
- `TASKQ_ADMIN_UI_REQUIRE_AUTH` and a real `auth_dependency` or SSO backend
  protect the admin UI.
- A health token or a network policy protects health and metrics endpoints.
- A shutdown grace that covers the drain budget.
- A metrics scrape target or OTLP exporter configured.

The full production checklist, including connection sizing and lease tuning,
is in [Production checklist](production-checklist.md).

## Deploying a worker

A worker is one asyncio process running heartbeat, listener, leader election,
producer, and `max_concurrency` consumer loops. It blocks until `SIGTERM` or
`SIGINT` and exits `0` on a clean shutdown.

### Container

The repository's root `Dockerfile` builds a production image:

```bash
docker build -t taskq-worker .
```

```dockerfile
FROM taskq-worker
COPY myapp/ myapp/
CMD ["taskq", "worker", "--actors", "myapp.actors:registry"]
```

The image runs as a non-root user, contains no pip or uv, and sets
`TASKQ_HEALTH_PORT=8600` so orchestrators without exec health checks can reach the
TCP health listener. Its `HEALTHCHECK` runs `taskq health ready` against the
Unix socket.

To add extras, build the base image locally and extend it:

```dockerfile
FROM taskq-worker
USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.17 /uv /usr/local/bin/uv
RUN UV_CACHE_DIR=/tmp/uv-cache uv pip install --python /app/.venv/bin/python "taskq-py[saml]"
USER taskq
COPY myapp/ myapp/
CMD ["taskq", "worker", "--actors", "myapp.actors:registry"]
```

### Worker command

```bash
taskq worker \
  --actors myapp.actors:registry \
  --queues default --queues priority \
  --max-concurrency 16 \
  --worker-label worker-1
```

The worker registers its actors at startup. A structural `metadata` change to a
registered actor refuses boot with `ActorConfigDriftList` unless the first pod
of the deploy runs with `TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true`. Use it for one
boot and never leave it set. A queue literal change is a rolling window: the
worker logs `actor-config-queue-override` and adopts the stored queue.

### systemd

```ini
[Unit]
Description=TaskQ worker
After=network.target

[Service]
Type=simple
User=taskq
EnvironmentFile=/etc/taskq/worker.env
ExecStart=/opt/taskq/.venv/bin/taskq worker --actors myapp.actors:registry
ExecReload=/bin/kill -HUP $MAINPID
KillSignal=SIGTERM
TimeoutStopSec=120
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

`TimeoutStopSec` must cover the worker's drain. The default model is about
87 s, plus isolated-actor kill grace when that applies; 120 s covers it.

### Dependency injection

Pass the registry once per process:

```bash
taskq worker --actors myapp.actors:registry --di-registry myapp.di:build_registry
```

Or set `TASKQ_DI_REGISTRY` for the fleet. Use `taskq.di:NO_DI_REGISTRY` to
declare that no application providers exist. See [Dependency injection](dependency-injection.md).

## Migrations

Migrations are forward-only and idempotent. Each is recorded in
`{schema}.schema_migrations` with a SHA-256 checksum, and a re-run is a no-op.

We run migrations under a migration identity and administer grants with the
`taskq roles` commands. On the first install, we apply the role baseline once
before migrating to create the shared-owner schema and default privileges. The
standard order for each migration is `taskq migrate up`, then
`taskq roles apply`, then `taskq roles verify`, so new objects are normalized
to the shared owner with minimal runtime grants. See [Database roles](database-roles.md)
for the role model, default privileges, and executable examples.

There is no down migration. To revert, restore a backup taken before the
upgrade. Take the backup or confirm a PITR window before every upgrade.

### Phases

Some migrations split into `pre` and `post`:

- `pre` adds structures the new release needs while keeping everything the old
  release uses.
- `post` removes structures the old release still needed.

A bare `taskq migrate up` applies both. That is right for a fresh install or a
stop-and-replace deploy, and wrong during a rolling deploy.

The rolling sequence:

1. Apply `taskq migrate up --phase pre` as a pre-deploy job or init container.
2. Roll the fleet and wait until every pod runs the new release.
3. Deploy any producers the release's migration notes call out for that
   window. For `01.00.61`, deploy producers that write durable queue overrides
   after every worker runs the new release; see [the migration
   notes](upgrading/migrations.md#durable-queue-overrides-and-retirement-fence-010061).
4. Apply `taskq migrate up --phase post` once, by hand or from a manually
   triggered one-off job.

For a narrowed runtime role (`--exclude-workflows` or `--exclude-leader`), run
`taskq roles apply` and `taskq roles verify` with the same flags after each
phase before rolling pods, so objects created by that phase carry the narrowed
grants. Run `taskq roles verify` after the post phase for every deployment. See
[Database roles](database-roles.md).

Never wire the `post` phase to an init container, a pod lifecycle hook, or any
step that fires per pod. Those run mid-rollout while old pods still need the
structures `post` removes.

A worker started against a schema with a pending `pre` migration refuses to
boot and names the missing migrations. A pending `post` migration does not
block boot; that middle state is the rollout window by design.

`TASKQ_MIGRATE_ON_START=true` applies `pre` migrations only. The worker
ignores it.

### Readiness checks in your app

`taskq.migrate.schema_status(conn, schema=...)` returns a `SchemaStatus`
snapshot using one cached discovery pass and at most two read-only queries.
`evaluate_schema_status(applied, schema=...)` evaluates the same snapshot from
ledger rows you read yourself.

Choose the predicate:

| Predicate | Use |
|---|---|
| `status.is_ready` | pod readiness: migrations discovered, no pending `pre`, no checksum drift |
| `status.is_current` | post-deploy verification: no pending, unknown, or drifted migrations |
| `status.is_ready and not status.unknown` | strict no-downgrade policy |
| `bool(status.discovered) and not status.pending_pre` | sanctioned `--allow-checksum-drift` deployments |

An uninitialized schema returns `is_ready=False`. Database and discovery errors
propagate, so an unreadable ledger never reports healthy.

```python
import asyncpg

from taskq.migrate import SchemaStatus, schema_status


async def check_schema_readiness(
    conn: asyncpg.Connection,
    *,
    schema: str = "taskq",
) -> tuple[bool, SchemaStatus]:
    status = await schema_status(conn, schema=schema)
    return status.is_ready, status
```

The convenience function above accepts a raw `asyncpg.Connection`. If your app
already owns a SQLAlchemy connection, read the ledger on that connection and
pass its `version -> checksum` mapping to `evaluate_schema_status`; TaskQ does
not open a second connection:

```python
from sqlalchemy import text
from sqlalchemy.engine import Connection

from taskq.constants import quote_ident, require_schema
from taskq.migrate import SchemaStatus, evaluate_schema_status


def check_schema_readiness_sqlalchemy(
    conn: Connection,
    *,
    schema: str = "taskq",
) -> SchemaStatus:
    schema = require_schema(schema)
    ledger = f"{quote_ident(schema)}.schema_migrations"
    exists = conn.execute(
        text(
            "SELECT EXISTS ("
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = :schema AND table_name = 'schema_migrations'"
            ")"
        ),
        {"schema": schema},
    ).scalar_one()
    if not exists:
        return evaluate_schema_status({}, schema=schema)

    rows = conn.execute(text(f"SELECT version, checksum FROM {ledger}")).mappings()
    applied = {row["version"]: row["checksum"] for row in rows}
    return evaluate_schema_status(applied, schema=schema)
```

For an `AsyncConnection`, await both `execute` calls; the ledger read and
mapping are otherwise identical:

```python
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from taskq.constants import quote_ident, require_schema
from taskq.migrate import SchemaStatus, evaluate_schema_status


async def check_schema_readiness_sqlalchemy_async(
    conn: AsyncConnection,
    *,
    schema: str = "taskq",
) -> SchemaStatus:
    schema = require_schema(schema)
    ledger = f"{quote_ident(schema)}.schema_migrations"
    exists_result = await conn.execute(
        text(
            "SELECT EXISTS ("
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = :schema AND table_name = 'schema_migrations'"
            ")"
        ),
        {"schema": schema},
    )
    if not exists_result.scalar_one():
        return evaluate_schema_status({}, schema=schema)

    rows_result = await conn.execute(text(f"SELECT version, checksum FROM {ledger}"))
    applied = {
        row["version"]: row["checksum"] for row in rows_result.mappings()
    }
    return evaluate_schema_status(applied, schema=schema)
```

`schema_migrations.version` is the `{version}:{phase}` primary key and
`checksum` is the SHA-256 digest of the schema-rendered migration SQL. The
ledger also has `applied_at` and, on current schemas, `use_transaction`; the
readiness evaluation only needs `version` and `checksum`. `require_schema`
validates a schema name and `quote_ident` validates and quotes an SQL
identifier. Do not interpolate an unvalidated schema name into the table query.

Wrap standalone calls in `asyncio.timeout(...)` when your check has no budget
of its own. Checks registered through
`taskq.worker.health.register_readiness_check` already get
`TASKQ_HEALTH_READINESS_CHECK_TIMEOUT`:

```python
from taskq.worker.health import register_readiness_check


async def ping_search_index() -> bool:
    """Replace with your application's real dependency probe."""
    return True


async def search_index_reachable() -> str | None:
    """Return None when healthy, or a reason string when not."""
    if not await ping_search_index():
        return "search index unreachable"
    return None


register_readiness_check("search_index", search_index_reachable)
```

Registered checks run on both transports and on `taskq health ready`. They fail
closed: a check that returns a reason string, raises, or outruns
`TASKQ_HEALTH_READINESS_CHECK_TIMEOUT` marks the worker unready and includes
its reason in the `/ready` response. A returned reason string passes through
verbatim; a raising check's exception text is scrubbed first (credentials
masked, Postgres `DETAIL:` dropped), because `/ready` bodies leave the trust
boundary. Call
`unregister_readiness_check("search_index")` if you need to remove a check at
runtime or in tests.

### DDL against a live fleet

- `ADD COLUMN ... NOT NULL DEFAULT` is safe under a live fleet. The default is
  stored as a fast default, so there is no rewrite and cached plans stay valid.
- A cached plan invalidated inside an open transaction raises
  `InvalidCachedStatementError` (`0A000`). TaskQ treats it as transient: the
  loop retries on the next tick and the statement re-prepares.
- The migration's own lock queue is the freeze risk. `ALTER TABLE` queues
  `ACCESS EXCLUSIVE` behind open job transactions, and later statements queue
  behind it. The runner's `ddl_lock_timeout` (30 s default) gives up with
  `MigrationLockTimeoutError`; find the holder in `pg_stat_activity`, end it or
  wait, then re-run.
- `DROP` or `RENAME` of anything the old code references makes old workers fail
  with `UndefinedColumnError` (`42703`) permanently. Do that only in the `post`
  phase.

## Redis

Redis is optional. Without it, the admin UI polls Postgres and per-job progress
falls back to polling. Redis is required for Redis-backed rate limiters and for
live SSE progress in the admin.

When the admin is wired with no Redis and the settings carry a Redis URL, the
admin logs `admin-ui-no-redis-client` at startup. Pass a Redis client, wire a
Redis-configured `TaskQ` client, or opt out with `enable_redis=False`.

Choose the limiter backend per environment. A worker serving a Redis-backed
limiter without `TASKQ_REDIS_URL` refuses to start.

## Admin UI

```bash
taskq ui serve --host 0.0.0.0 --port 8080
```

Put it behind your authentication layer, or configure an SSO backend. In
production the fail-closed checks require one of:

- a custom `auth_dependency` when embedding,
- `TASKQ_SSO_BACKEND=oidc` or `saml`,
- `TASKQ_ADMIN_UI_REQUIRE_AUTH=false` behind a reverse proxy.

Health and metrics routes use `TASKQ_HEALTH_TOKEN` or a network policy. See
[Admin UI](admin-ui.md).

## Kubernetes

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: taskq-worker
spec:
  replicas: 3
  selector:
    matchLabels:
      app: taskq-worker
  template:
    metadata:
      labels:
        app: taskq-worker
    spec:
      terminationGracePeriodSeconds: 120
      initContainers:
        - name: migrate
          image: myapp:latest
          command: ["taskq", "migrate", "up", "--phase", "pre"]
          env:
            - name: TASKQ_PG_DSN
              valueFrom:
                secretKeyRef:
                  name: taskq-db
                  key: dsn
      containers:
        - name: worker
          image: myapp:latest
          command: ["taskq", "worker", "--actors", "myapp.actors:registry"]
          env:
            - name: TASKQ_PG_DSN
              valueFrom:
                secretKeyRef:
                  name: taskq-db
                  key: dsn
            - name: TASKQ_REDIS_URL
              valueFrom:
                secretKeyRef:
                  name: taskq-redis
                  key: url
            - name: TASKQ_ENVIRONMENT
              value: production
            - name: TASKQ_MAX_CONCURRENCY
              value: "16"
            - name: TASKQ_QUEUES
              value: default,priority
          livenessProbe:
            exec:
              command: ["taskq", "health", "live"]
            initialDelaySeconds: 5
            periodSeconds: 10
          readinessProbe:
            exec:
              command: ["taskq", "health", "ready"]
            initialDelaySeconds: 5
            periodSeconds: 10
```

After the rollout finishes, apply the post phase once:

```bash
kubectl exec deploy/taskq-worker -- taskq migrate up --phase post
```

### Health checks

A worker serves `/live`, `/ready`, and `/metrics` over two transports:

| Transport | Enabled by | Reachable by |
|---|---|---|
| Unix socket (`TASKQ_HEALTH_SOCKET_PATH`) | `TASKQ_HEALTH_ENABLED`, on by default | `taskq health live`, `taskq health ready`, and Kubernetes `exec` checks inside the container |
| TCP (`TASKQ_HEALTH_HOST`:`TASKQ_HEALTH_PORT`) | setting `TASKQ_HEALTH_PORT` | `httpGet` and `tcpSocket` checks |

Responses are `200` when healthy, `503` when not, and `404` for an unknown
path. Kubernetes and Azure Container Apps treat 200 through 399 as success, so
a `503` fails the check.

`/live` checks event-loop responsiveness. A failed liveness check means
restart. `/ready` also pings Postgres, checks stale loops, fails during
shutdown, and runs registered checks. A failed readiness check means stop
sending work, not restart.

A Unix socket collision logs `health-server-unavailable` and keeps booting.
Give every replica a unique socket path. A TCP port collision is fatal with
`HealthTcpBindError`, because health checks are routed to that port.

Authentication by surface:

| Surface | Auth |
|---|---|
| worker Unix socket | filesystem permissions; same pod only |
| standalone worker TCP listener | none; keep it pod-network only |
| workgroup supervisor TCP listener | `TASKQ_HEALTH_TOKEN` |
| metrics scrape listener | none; keep it pod-network, security-group-scoped, or loopback |

### Azure Container Apps

Azure Container Apps supports only `httpGet` and `tcpSocket` checks. Set
`TASKQ_HEALTH_PORT` and check over HTTP:

```yaml
containers:
  - name: worker
    image: myapp:latest
    env:
      - name: TASKQ_HEALTH_PORT
        value: "8600"
    probes:
      - type: liveness
        httpGet:
          path: /live
          port: 8600
      - type: readiness
        httpGet:
          path: /ready
          port: 8600
```

### Listener recipes

| Platform | Liveness | Readiness |
|---|---|---|
| Kubernetes with exec support | `taskq health live` | `taskq health ready` |
| Kubernetes `httpGet` | `GET :8600/live` | `GET :8600/ready` |
| Azure Container Apps | `GET :8600/live` | `GET :8600/ready` |
| Compose | `taskq health ready` in `healthcheck` | same |

If a TCP listener or metrics port must cross an untrusted network, put a proxy
or network policy in front. Worker health endpoints do no header check.

## Docker Compose

```yaml
services:
  postgres:
    image: postgres:18.7
    environment:
      POSTGRES_USER: taskq
      POSTGRES_PASSWORD: taskq
      POSTGRES_DB: taskq
    volumes:
      - pgdata:/var/lib/postgresql/data

  redis:
    image: redis:7-alpine

  migrate:
    image: myapp:latest
    command: ["taskq", "migrate", "up"]
    environment:
      TASKQ_PG_DSN: postgresql://taskq:taskq@postgres:5432/taskq
    depends_on:
      - postgres

  worker:
    image: myapp:latest
    command: ["taskq", "worker", "--actors", "myapp.actors:registry"]
    environment:
      TASKQ_PG_DSN: postgresql://taskq:taskq@postgres:5432/taskq
      TASKQ_REDIS_URL: redis://redis:6379/0
      TASKQ_QUEUES: default
    depends_on:
      migrate:
        condition: service_completed_successfully

  admin:
    image: myapp:latest
    command: ["taskq", "ui", "serve"]
    environment:
      TASKQ_PG_DSN: postgresql://taskq:taskq@postgres:5432/taskq
      TASKQ_REDIS_URL: redis://redis:6379/0
    ports:
      - "8080:8080"

volumes:
  pgdata:
```

Use `stop_grace_period` on the worker to match its drain budget.

## Workgroups

Use the supervisor when one host should run several workers with different
queue subscriptions, poll intervals, or concurrency:

```bash
taskq workgroup validate myapp/workgroup.toml
taskq workgroup start myapp/workgroup.toml
```

```toml
actors = "myapp.actors:registry"

[[workers]]
name = "api"
queues = ["default"]
max_concurrency = 16
poll_interval = 0.5

[[workers]]
name = "batch"
queues = ["email", "report"]
max_concurrency = 2
poll_interval = 5.0
```

`validate` prints `config OK, N worker(s)` without starting anything. The
supervisor restarts failed children with exponential backoff and owns the
health listener. See [Workgroups](workgroups.md).

## Observability

### OTLP

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
export OTEL_SERVICE_NAME=taskq-worker
export OTEL_RESOURCE_ATTRIBUTES=deployment.environment=production
```

Install `taskq-py[otel]`. The worker installs the SDK providers at startup and
logs `otel-exporter-configured`.

For a vendor SDK such as Azure Monitor, call the vendor's configure function
inside the worker process before it starts. The worker logs
`otel-exporter-preconfigured` and leaves the provider alone. A connection
string on the container by itself exports nothing.

### Prometheus scrape

Set `TASKQ_METRICS_PORT` on every worker and scrape `/metrics`:

```yaml
- job_name: taskq-workers
  static_configs:
    - targets: ["worker-1:9100", "worker-2:9100"]
```

The scrape endpoint is unauthenticated and off until the port is set. Bind it
to the pod network with `TASKQ_METRICS_HOST` or a network policy. In a
workgroup, ambient `TASKQ_METRICS_PORT` is ignored on children; set
`[[workers]].metrics_port` per child or use OTLP push.

The rules shipped in `src/taskq/contrib/prometheus/rules.yaml` read worker-side
series. The admin process's metrics endpoint does not carry them. Import the
rules and scrape every worker. See [Observability](observability.md).

### Logs

`TASKQ_LOG_FORMAT=json` (the default) emits structured events. Set
`TASKQ_LOG_EVENTS_LEVEL` to `warning` or `off` to quiet the operational event
stream without changing the logger level.

## Scaling notes

- Add worker processes for throughput. Dispatch uses `FOR UPDATE SKIP LOCKED`,
  so replicas do not claim the same row.
- Partition fleets by queue so one backlog does not starve another.
- Use `max_concurrent` as a soft damper and a queue cap or reservation when you
  need a strict limit.
- Recompute the connection budget at every fleet change, including the rolling
  deploy peak.

See [Scaling](scaling.md).

## Security hardening

- Terminate TLS at your proxy and keep the admin UI behind authentication.
- Restrict the worker and admin network paths to Postgres and Redis.
- Use separate database roles with only the grants TaskQ needs. We recommend a
  NOLOGIN shared owner role, one or more migration identities that are members
  of it, and least-privilege runtime roles. `taskq roles apply` sets up shared
  ownership, default privileges for future objects, and minimal grants, and
  `taskq roles verify` fails closed on any missing or forbidden privilege. See
  [Database roles](database-roles.md).
- Rotate credentials through a provider and `TASKQ_RELOAD_INTERVAL` rather than
  baking long-lived secrets into the DSN.
- Keep `TASKQ_HEALTH_TOKEN` set or health ports private.
- Keep `TASKQ_ADMIN_ACTIONS_ENABLED=false` unless operators need writes.
- Keep `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` and
  `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` off unless the workflow is owned.

See [Managed identities](managed-identities.md) and [Admin UI](admin-ui.md).

## Related documentation

- [Production checklist](production-checklist.md)
- [Database roles](database-roles.md)
- [Configuration](configuration.md)
- [Operations](ops.md)
- [Runbooks](runbooks.md)
