# Installation

This guide covers prerequisites, installation, and Docker setup for local development
and integration testing.

---

## Prerequisites

- **Python 3.12+** (3.13 and 3.14 are also supported — the CI matrix runs
  all three majors)
- **Postgres**: **18.6 is the minimum supported patch level; 18.6+ and 19 are covered by
  CI** — TaskQ follows a `cloud major - 1` policy, where the floor sits one
  major behind the newest major that has reached majority managed-cloud GA
  adoption (today PostgreSQL 18; the floor moves to 19 once
  PostgreSQL 20 reaches the same adoption). The floor is the PATCH level the
  managed clouds run, not the major: 18.0–18.5 is refused as well, because the
  cancel and terminal paths read pre-update rows (`RETURNING OLD`) which
  PostgreSQL reports correctly from 18.6 on. `docker-compose.yml` pins the
  `postgres:18.7` image for local development, and the system-e2e tier runs
  its full multi-process lifecycle against both majors via a testcontainers
  version matrix. The bundled migrations use PostgreSQL 18 SQL, so an older
  server is refused up front: `taskq migrate`, `TaskQ.open()`, and worker
  startup raise `UnsupportedPostgresVersionError` naming the detected
  version and the remedy rather than failing later on a syntax error.
  Production requires
  a direct connection (not PgBouncer in transaction-pooling mode) for advisory locks and
  `LISTEN/NOTIFY`.
- **Redis** (optional): required only for real-time progress fanout and admin UI live
  updates.
- **uv** or **pip** for package management.

---

## Install

> **Name check:** the package is `taskq-py`. There is an unrelated `taskq`
> distribution on PyPI — `pip install "taskq[redis]"` installs that package,
> not TaskQ. Always use the `taskq-py` name.

```bash
pip install taskq-py                      # core only
pip install "taskq-py[redis]"             # + real-time SSE fanout
pip install "taskq-py[fastapi]"           # + admin UI
pip install "taskq-py[redis,fastapi]"     # full
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
uv add taskq-py                           # core only
uv add "taskq-py[redis,fastapi]"          # full
```

**Extras:**

| Extra | Installs | Features enabled |
|-------|----------|-----------------|
| `taskq-py[flows]` | *(nothing — core-deps-only marker)* | The workflows engine opt-in marker (`import taskq.workflows`); see [Workflows](../guides/workflows.md) |
| `taskq-py[redis]` | `redis>=8.0.1` | Real-time progress fanout via Redis pub/sub, Redis-backed rate limiters (`TokenBucket`, `SlidingWindow`) |
| `taskq-py[otel]` | `opentelemetry-sdk`, `opentelemetry-exporter-otlp`, `opentelemetry-instrumentation` | Configuring OTel providers programmatically; in-process test utilities in `taskq.testing.otel` |
| `taskq-py[fastapi]` | `fastapi`, `jinja2`, `sse-starlette`, `uvicorn`, `humanize`, `python-multipart` | Admin UI (`taskq ui serve`), SSE progress bridge |
| `taskq-py[prometheus]` | `opentelemetry-exporter-prometheus`, `prometheus-client` | Prometheus metric scrapes via `taskq.contrib.prometheus` |
| `taskq-py[oidc]` | `authlib>=1.9.5,<2`, `httpx2`, `itsdangerous` | OIDC/SSO auth backend for the admin UI; see [SSO / SAML](../guides/sso.md). The OIDC path uses `httpx2` as its HTTP client (authlib ≥ 1.8 is httpx2-first); `httpx` is not installed by this extra |
| `taskq-py[saml]` | `python3-saml`, `itsdangerous` | SAML/SSO auth backend for the admin UI; see [SSO / SAML](../guides/sso.md) |
| `taskq-py[aad]` | `azure-identity`, `aiohttp` | Azure Entra ID managed-identity DB auth; see [Managed Identities](../guides/managed-identities.md) |
| `taskq-py[aws]` | `boto3` | AWS IAM RDS auth for Postgres; see [Managed Identities](../guides/managed-identities.md) |
| `taskq-py[vault]` | `hvac` | HashiCorp Vault dynamic credentials; see [Managed Identities](../guides/managed-identities.md) |
| `taskq-py[reload]` | `watchfiles` | Autoreload of workers and the admin UI during local development |
| `taskq-py[bench]` | `py-spy`, `pyinstrument` | Profilers for the `benchmarks/` toolkit (spot-check profiling; nothing under `src/taskq` imports them) |

**Without an extra installed**, the corresponding feature degrades gracefully or raises a clear `ImportError` with install instructions:

| Feature | Without extra | Behavior |
|---------|--------------|----------|
| Progress fanout | No `[redis]` | `ctx.progress()` still coalesces and flushes to Postgres. `JobHandle.progress_stream()` falls back to 500 ms PG polling. HTTP SSE endpoint returns 503. |
| Redis rate limiters | No `[redis]` | `TokenBucket(backend="redis")` / `SlidingWindow(backend="redis")` raise `ImportError` at acquire time. Use `backend="postgres"` or `backend="memory"` instead. |
| Admin UI | No `[fastapi]` | `taskq ui serve` raises `ImportError`. The admin UI requires FastAPI. |
| OTel SDK providers | No `[otel]` | `taskq.testing.otel` raises `ImportError`. The library emits OTel API spans/metrics regardless (they are no-ops without a configured provider). |
| Prometheus bridge | No `[prometheus]` | `taskq.contrib.prometheus` raises `ImportError`. |

---

## Docker Compose for integration tests

The bundled `docker-compose.yml` starts Postgres, Redis, and the admin UI in one command.
This is the fastest path to a running local environment.

```bash
docker compose up -d
```

Services started:

| Service | Port | Notes |
|---------|------|-------|
| `postgres` | 5432 | Postgres with `max_connections=200`, `shared_buffers=256MB` |
| `redis` | 6379 | Redis without persistence (`appendonly no`) |
| `admin` | 8080 | TaskQ admin UI (`taskq ui serve --migrate`, applies `pre`-phase migrations on startup) |

The `admin` service runs `taskq ui serve --migrate`, which applies pending **`pre`-phase migrations only** before starting the UI (so `SchemaStatus.is_ready` becomes true while `post`-phase migrations stay behind an explicit `taskq migrate up` / `taskq migrate up --phase post`, leaving `SchemaStatus.is_current` false until they run). On a fresh compose stack, run `taskq migrate up` once to apply both `pre` and `post` phases and converge the schema completely.

To start Postgres and Redis only (for running the worker locally outside Docker):

```bash
docker compose up -d postgres redis
```

---

## Environment setup

Copy the example env file and adjust as needed:

```bash
cp .env.example .env
```

No env var is strictly required: `TASKQ_PG_DSN` defaults to
`postgresql://taskq:taskq@localhost:5432/taskq`. For any real deployment, set it to your
actual database.

```dotenv
# Direct PG DSN: sessions, LISTEN/NOTIFY, and advisory locks require this.
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq

# Schema name for all TaskQ tables. Override if multi-tenanting.
TASKQ_SCHEMA_NAME=taskq

# Optional. Enables real-time progress fanout and admin UI live updates.
TASKQ_REDIS_URL=redis://localhost:6379/0
```

`TASKQ_SCHEMA_NAME` is the one schema truth for every entry point: the worker, the CLI, and
the `TaskQ` client all resolve it (the client consults it whenever `TaskQ(schema=...)` is
omitted; an explicit `schema=` always wins). Keep it identical across every process that
enqueues or consumes: an enqueuer on a different schema than its workers lands jobs that are
never picked up, with no error raised.

!!! warning "PgBouncer"
    Advisory locks and `LISTEN/NOTIFY` require a direct Postgres connection. Do not point
    `TASKQ_PG_DSN` at a PgBouncer endpoint in transaction-pooling mode. Use
    `TASKQ_PG_DSN_DIRECT` and `TASKQ_PG_DSN_POOLED` to split traffic; see
    [Configuration](../guides/configuration.md).

TaskQ loads configuration through `dotenvmodel` with cascading `.env` discovery:
`.env` → `.env.local` → `.env.{env}` → `.env.{env}.local`, where `{env}` comes from the
`ENV` variable (default `dev`). Real environment variables take precedence over `.env`
files; see [Configuration](../guides/configuration.md) for the full resolution rules.

---

## Run migrations

Apply all pending migrations before starting a worker:

```bash
taskq migrate up
```

The command is idempotent: re-running against an up-to-date schema is a no-op. To inspect
applied and pending migrations without making changes:

```bash
taskq migrate status
```

For a service that must gate readiness on the schema itself, call
`await taskq.migrate.schema_status(conn, schema=...)` from your health or readiness
endpoint: it reads the ledger and reports whether every discovered migration is
applied, without writing or taking an advisory lock. See
[Deployment: programmatic readiness checks](../guides/deployment.md#programmatic-readiness-checks-schema_status).

Alternatively, set `TASKQ_MIGRATE_ON_START=true` to have the admin UI apply pending
**`pre`-phase migrations only** at startup (leaving `post`-phase migrations—and
`SchemaStatus.is_current`—for an explicit `taskq migrate up` on fresh installs or
`taskq migrate up --phase post` after a rolling deploy). Production workers never
self-migrate and should still run `taskq migrate up --phase pre` (or `taskq migrate up`
on a fresh install) before the worker process starts.

---

## Next steps

- [:material-rocket-launch: Quick Start](quick-start.md): Define an actor, start a worker, enqueue a job
- [:material-atom: Actors](../guides/actors.md): `@actor` decorator reference
- [:material-engine: Workers](../guides/workers.md): Worker configuration and lifecycle
- [:material-cog: Configuration](../guides/configuration.md): All `TASKQ_*` environment variables
