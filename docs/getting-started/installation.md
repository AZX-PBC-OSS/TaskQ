# Installation

Install TaskQ, point it at a Postgres database, and apply the schema. This page
covers prerequisites, package extras, the bundled Docker Compose stack, and the
migration commands. For a first end-to-end run, continue to
[Quick Start](quick-start.md).

## Install the package

```bash
pip install taskq-py
```

That is enough to enqueue jobs and run a worker. Add extras only for the
features you use.

!!! warning "The package is `taskq-py`"
    An unrelated `taskq` distribution exists on PyPI, so `pip install taskq`
    installs a different project. Always use the `taskq-py` name.

## Prerequisites

- **Python 3.12 or newer.** CI runs 3.12, 3.13, and 3.14.
- **PostgreSQL 18.6 or newer.** TaskQ follows a `cloud major - 1` policy: the
  supported floor is one major behind the newest major that the managed clouds
  run at general availability. Today that is Postgres 18, so 18.6+ and 19 are
  supported, and the floor moves to 19 once Postgres 20 reaches the same
  adoption.
- **A direct Postgres connection** in production. Advisory locks and
  `LISTEN/NOTIFY` do not survive PgBouncer in transaction-pooling mode. To split
  traffic, use `TASKQ_PG_DSN_DIRECT` and `TASKQ_PG_DSN_POOLED`; see
  [Configuration](../guides/configuration.md).
- **Redis (optional).** Needed only for real-time progress fanout and live admin
  UI updates.
- **uv or pip** for package management.

The patch-level floor matters as much as the major. Postgres 18.0 through 18.5
is refused, because the cancel and terminal paths read pre-update rows with
`RETURNING OLD`, which PostgreSQL reports correctly from 18.6 on. An older
server is rejected up front: `taskq migrate`, `TaskQ.open()`, and worker startup
raise `UnsupportedPostgresVersionError` naming the detected version and the
remedy, instead of failing later on a syntax error. `docker-compose.yml` uses the
`postgres:18.7` image for local development.

## Pick your extras

```bash
pip install taskq-py                      # core only
pip install "taskq-py[redis]"             # real-time progress fanout
pip install "taskq-py[fastapi]"           # admin UI
pip install "taskq-py[redis,fastapi]"     # both
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
uv add taskq-py
uv add "taskq-py[redis,fastapi]"
```

| Extra | Installs | Enables |
| --- | --- | --- |
| `taskq-py[flows]` | nothing (a core-deps-only marker) | The workflows engine marker, `import taskq.workflows`; see [Workflows](../guides/workflows.md) |
| `taskq-py[redis]` | `redis>=8.0.1` | Progress fanout over Redis pub/sub, Redis-backed rate limiters |
| `taskq-py[otel]` | `opentelemetry-sdk`, `opentelemetry-exporter-otlp`, `opentelemetry-instrumentation` | Configuring OTel providers in code, in-process test utilities |
| `taskq-py[fastapi]` | `fastapi`, `jinja2`, `sse-starlette`, `uvicorn`, `humanize`, `python-multipart` | Admin UI (`taskq ui serve`), SSE progress bridge |
| `taskq-py[prometheus]` | `opentelemetry-exporter-prometheus`, `prometheus-client` | Prometheus metric scrapes through `taskq.contrib.prometheus` |
| `taskq-py[oidc]` | `authlib>=1.9.5,<2`, `httpx2`, `itsdangerous` | OIDC single sign-on for the admin UI; see [SSO](../guides/sso.md) |
| `taskq-py[saml]` | `python3-saml`, `itsdangerous` | SAML single sign-on for the admin UI; see [SSO](../guides/sso.md) |
| `taskq-py[aad]` | `azure-identity`, `aiohttp` | Azure Entra ID managed-identity DB auth; see [Managed Identities](../guides/managed-identities.md) |
| `taskq-py[aws]` | `boto3` | AWS IAM RDS auth for Postgres; see [Managed Identities](../guides/managed-identities.md) |
| `taskq-py[vault]` | `hvac` | HashiCorp Vault dynamic credentials; see [Managed Identities](../guides/managed-identities.md) |
| `taskq-py[reload]` | `watchfiles` | Autoreload of workers and the admin UI during development |
| `taskq-py[bench]` | `py-spy`, `pyinstrument` | Profilers for the `benchmarks/` toolkit; nothing under `src/taskq` imports them |

The OIDC path uses `httpx2` as its HTTP client, because authlib 1.8 and later is
httpx2-first. The `[oidc]` extra does not install `httpx`.

### What happens without an extra

Each feature either degrades to a slower path or raises a clear `ImportError`
that names the install command.

| Feature | Without the extra | Behaviour |
| --- | --- | --- |
| Progress fanout | no `[redis]` | `ctx.progress()` still coalesces and flushes to Postgres. `JobHandle.progress_stream()` falls back to 500 ms Postgres polling, and the HTTP SSE endpoint returns 503. |
| Redis rate limiters | no `[redis]` | `TokenBucket(backend="redis")` and `SlidingWindow(backend="redis")` raise `ImportError` at acquire time. Use `backend="postgres"` or `backend="memory"`. |
| Admin UI | no `[fastapi]` | `taskq ui serve` raises `ImportError` with the install command. |
| OTel SDK providers | no `[otel]` | `taskq.testing.otel` raises `ImportError`. The library still emits OTel spans and metrics; they are no-ops until a provider is configured. |
| Prometheus bridge | no `[prometheus]` | `taskq.contrib.prometheus` raises `ImportError`. |

## Local stack with Docker Compose

The bundled `docker-compose.yml` starts Postgres, Redis, and the admin UI in one
command. This is the fastest way to a running local environment.

```bash
docker compose up -d
```

| Service | Port | Notes |
| --- | --- | --- |
| `postgres` | 5432 | Postgres with `max_connections=200`, `shared_buffers=256MB` |
| `redis` | 6379 | Redis without persistence (`appendonly no`) |
| `admin` | 8080 | Admin UI, started as `taskq ui serve --migrate` |

The `admin` service runs `taskq ui serve --migrate`, which applies pending
`pre`-phase migrations before the UI starts. That makes `SchemaStatus.is_ready`
true while `post`-phase migrations stay behind an explicit `taskq migrate up` or
`taskq migrate up --phase post`, so `SchemaStatus.is_current` stays false until
they run. On a fresh stack, run `taskq migrate up` once to apply both phases and
converge the schema completely.

To start only Postgres and Redis, for a worker you run outside Docker:

```bash
docker compose up -d postgres redis
```

## Configure the connection

Copy the example env file and adjust it:

```bash
cp .env.example .env
```

No variable is strictly required: `TASKQ_PG_DSN` defaults to
`postgresql://taskq:taskq@localhost:5432/taskq`. Any real deployment should set
it explicitly.

```dotenv
# Direct PG DSN: sessions, LISTEN/NOTIFY, and advisory locks require this.
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq

# Schema for all TaskQ tables. Override when multi-tenanting.
TASKQ_SCHEMA_NAME=taskq

# Optional. Enables real-time progress fanout and admin UI live updates.
TASKQ_REDIS_URL=redis://localhost:6379/0
```

`TASKQ_SCHEMA_NAME` is the single schema setting for every entry point. The
worker, the CLI, and the `TaskQ` client all resolve it, and an explicit
`TaskQ(schema=...)` wins over it. Keep it identical in every process that
enqueues or consumes: an enqueuer pointed at a different schema than its workers
writes jobs that are never claimed, with no error raised anywhere.

!!! warning "PgBouncer"
    Advisory locks and `LISTEN/NOTIFY` need a direct connection. Do not point
    `TASKQ_PG_DSN` at a PgBouncer endpoint in transaction-pooling mode. Use
    `TASKQ_PG_DSN_DIRECT` and `TASKQ_PG_DSN_POOLED` to split traffic; see
    [Configuration](../guides/configuration.md).

Configuration loads through `dotenvmodel` with cascading `.env` discovery:
`.env`, then `.env.local`, then `.env.{env}`, then `.env.{env}.local`, where
`{env}` comes from the `ENV` variable (default `dev`). Real environment
variables take precedence over `.env` files. See
[Configuration](../guides/configuration.md) for the full resolution order.

## Apply migrations

Apply the schema before starting a worker:

```bash
taskq migrate up
```

The command is idempotent: re-running it against an up-to-date schema is a
no-op. To see what is applied and what is pending without changing anything:

```bash
taskq migrate status
```

A service that gates readiness on the schema can call `schema_status` from
`taskq.migrate` in its health endpoint. It reads the migration ledger and reports
whether every discovered migration is applied, without writing or taking an
advisory lock. `deployment.md` shows the readiness wiring; see
[Deployment](../guides/deployment.md).

Setting `TASKQ_MIGRATE_ON_START=true` makes the admin UI apply pending
`pre`-phase migrations at startup. `post`-phase migrations, and therefore
`SchemaStatus.is_current`, still need an explicit `taskq migrate up` on a fresh
install, or `taskq migrate up --phase post` after a rolling deploy. Production
workers never apply migrations on their own: run `taskq migrate up --phase pre`,
or `taskq migrate up` on a fresh install, before the worker process starts.

## Next steps

- [Quick Start](quick-start.md): define an actor, start a worker, enqueue a job.
- [Actors](../guides/actors.md): the `@actor` decorator reference.
- [Workers](../guides/workers.md): worker configuration and lifecycle.
- [Configuration](../guides/configuration.md): every `TASKQ_*` environment variable.
