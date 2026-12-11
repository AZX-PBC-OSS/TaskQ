# TaskQ

Async-native, Postgres-backed background job library for Python 3.12+.

[![CI](https://github.com/AZX-PBC-OSS/TaskQ/actions/workflows/ci.yaml/badge.svg)](https://github.com/AZX-PBC-OSS/TaskQ/actions/workflows/ci.yaml)
[![PyPI version](https://img.shields.io/pypi/v/taskq-py.svg)](https://pypi.org/project/taskq-py/)
[![Python versions](https://img.shields.io/pypi/pyversions/taskq-py.svg)](https://pypi.org/project/taskq-py/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docs](https://img.shields.io/badge/docs-mkdocs-blue.svg)](https://AZX-PBC-OSS.github.io/TaskQ/)

> **Stability:** TaskQ is pre-1.0 and follows SemVer 0.x conventions, so breaking
> changes may land in minor version bumps (`0.x.0`), not just majors. Pin an
> exact or narrow version range in production until 1.0.

> [!WARNING]
> **The admin UI fails closed by default in non-dev environments.** It raises
> `RuntimeError` at startup if no `auth_dependency` is configured and
> `TASKQ_ENVIRONMENT` is not `dev`. Set `TASKQ_ADMIN_UI_REQUIRE_AUTH=false` to
> opt out (e.g. when relying on a reverse proxy), or configure SSO via the
> `taskq-py[oidc]` or `taskq-py[saml]` extras. See [guides/admin-ui.md](docs/guides/admin-ui.md#security).

## Features

- **Durable workflows (the DAG engine)**: wire typed steps, maps, typed
  routes, and loops into one graph — the promise arguments ARE the
  edges; the compile validates the wiring (`E1–E20`) before a single
  row exists. Bodies park on typed holds (`wait_signal`) or durable
  timers (`wait_until` — the clock is the resolver, the hold row is the
  truth) while the worker's slot is released; `ctx.spawn_flow` runs
  typed sub-flows; `step(..., cache=True)` dedups unchanged work across
  runs; a redeploy's in-flight runs are named by the versioning
  contract. See [Workflows](docs/guides/workflows.md) and the
  [production checklist](docs/guides/production-checklist.md).
- **Actors**: decorate plain `async def` (or sync) functions with `@actor`;
  payloads are validated with Pydantic models and dispatched as typed
  `ActorRef` handles.
- **Postgres-backed**: durable jobs, `SKIP LOCKED` dispatch, row-lease
  leader election, and a forward-only SQL migration runner. No external
  broker required.
- **Async-native**: built on `asyncio` and `asyncpg` from the ground up; no
  thread pools or sync wrappers on the hot path.
- **NUL-safe text storage**: jsonb-bound payloads are guarded by a
  Rust-accelerated escape-parity byte scan (`tors`, a core dependency)
  that rejects real NUL codepoints without misreading the literal
  `\u0000` text.
- **Rate limiting**: sliding-window and token-bucket algorithms with
  composition, a provider/registry layer, and Postgres fallback when Redis is
  unavailable.
- **Dependency injection**: scoped providers (LOOP, TRANSIENT, ...), cycle
  detection, and validation via the `_di` subsystem.
- **Admin UI**: FastAPI + htmx dashboard for inspecting jobs, queues, and
  workers, with live progress streaming over SSE.
- **Observability**: vendor-neutral OpenTelemetry spans/metrics and
  structured logging via `structlog`. Wire any OTLP-compatible backend
  (Datadog, Sentry, App Insights, ...) without importing vendor SDKs.
- **Cron scheduling**: declarative periodic actors with `cron(...)` /
  `ScheduleHandle` and a leader-elected cron loop.
- **Batch processing**: `enqueue_batch` / `enqueue_batch_fast` for fan-out.
  `wait_for_batch(db, batch_id)` drives an in-actor finalizer by default;
  client-side code uses `snooze_via_exception=False` to block, or calls
  `BatchHandle.status(db_connection)` for a one-shot snapshot.
  See [Jobs & Clients](docs/guides/jobs-clients.md#enqueue_batch).
- **Cancellation**: cooperative cancellation with grace periods and
  force-cancel sweeps; `ctx.check_cancelled()` inside actor bodies; bulk
  `cancel_where(filter)` for set-based cancellation by tag, queue, actor,
  or batch ID.
- **Progress tracking**: `ctx.progress(...)` events buffered and published
  to subscribers and the admin UI.
- **Workgroups**: multi-worker process supervision with a shared heartbeat
  and shutdown coordinator.
- **Retries**: pluggable `RetryPolicy` with backoff, snooze, and
  `RetryDecision` control flow.

## Installation

> **Name check:** the package is `taskq-py`. There is an unrelated `taskq`
> distribution on PyPI — `pip install taskq` installs that package, not TaskQ.
> Always use the `taskq-py` name.

```bash
pip install taskq-py
```

Or with [`uv`](https://docs.astral.sh/uv/):

```bash
uv add taskq-py
```

Optional extras:

| Extra          | Adds                                                                |
| -------------- | ------------------------------------------------------------------- |
| `[flows]`      | Nothing — the core-deps-only opt-in marker for the workflows engine (`import taskq.workflows`) |
| `[redis]`      | Redis client for real-time progress fanout and Redis rate limiters  |
| `[fastapi]`    | FastAPI, Jinja2, sse-starlette, uvicorn for the admin UI and SSE    |
| `[otel]`       | OpenTelemetry SDK + OTLP exporter + instrumentation for provider setup, export, and testing |
| `[prometheus]` | OpenTelemetry Prometheus exporter for metric scrapes                |
| `[oidc]`       | OIDC SSO auth for the admin UI (authlib, httpx2, itsdangerous)     |
| `[saml]`       | SAML SSO auth for the admin UI (python3-saml, itsdangerous)        |
| `[aad]`        | Azure Entra ID managed-identity DB auth (azure-identity, aiohttp): `taskq.aad` credential providers |
| `[aws]`        | AWS IAM database authentication for Amazon RDS Postgres (boto3): `taskq.aws` credential providers |
| `[vault]`      | HashiCorp Vault database secrets engine dynamic credentials (hvac): `taskq.vault` credential providers |
| `[reload]`     | `watchfiles` for autoreload during local development                |
| `[bench]`      | `py-spy` + `pyinstrument` profilers for the `benchmarks/` toolkit   |

The core install depends only on `opentelemetry-api`; no SDK or exporters
(see [Observability](docs/guides/observability.md)).

```bash
pip install "taskq-py[redis,fastapi,otel,prometheus]"
```

## Quick start

### Prerequisites

- Python 3.12+
- [`uv`](https://docs.astral.sh/uv/) for dependency management
- Docker (for the bundled Postgres 18 / Redis stack)
- PostgreSQL: **18.6 is the minimum supported patch level; 18.6+ and 19 are
  covered by CI**. TaskQ follows a `cloud major - 1` policy: the floor sits one
  major behind the newest major that has reached majority managed-cloud GA
  adoption. Today that is PostgreSQL 18 (the managed clouds run 18.6+), so
  both 18 and 19 are supported; the floor moves to 19 once PostgreSQL 20
  reaches the same adoption. Earlier 18.x patch releases are refused with the
  same error as an older major, because the cancel and terminal paths read
  pre-update rows (`RETURNING OLD`), which PostgreSQL reports correctly from
  18.6 on. The bundled migrations use PostgreSQL 18 SQL,
  so an older server is refused up front — `taskq migrate` and worker/client
  startup raise `UnsupportedPostgresVersionError` naming the detected
  version — instead of failing later on a syntax error.
  `docker-compose.yml` and the bundled dev stack pin the `postgres:18.7`
  image, and the system-e2e tier runs its full multi-process lifecycle
  against both majors via a testcontainers version matrix. See
  [Installation: prerequisites](docs/getting-started/installation.md#prerequisites).

### Bring up local infra

```bash
docker compose up -d postgres redis
cp .env.example .env
```

### Install and run migrations

```bash
uv sync
uv run taskq migrate status
uv run taskq migrate up
```

If you installed TaskQ with pip (`pip install taskq-py`) instead of working from
a clone, run the same commands through the installed console script — no `uv`
or repo checkout needed:

```bash
taskq migrate status
taskq migrate up
```

`migrate up` is idempotent: re-running is a no-op until new migrations land. It
takes a Postgres advisory lock, so concurrent invocations (two replicas, a retried
deploy job) serialize instead of racing; a caller that cannot get the lock within
`lock_timeout` exits with a clear message rather than blocking indefinitely. Still
prefer running it once, from a pre-deploy job or init container.

### Define an actor

```python
from pydantic import BaseModel

from taskq import JobContext, actor


class EmailPayload(BaseModel):
    to: str
    subject: str
    body: str


@actor(name="send_email", queue="default")
async def send_email(payload: EmailPayload, ctx: JobContext[EmailPayload]) -> None:
    ctx.check_cancelled()
    await ctx.progress(step=1, percent=50.0, detail="rendering template")
    # ... send the email ...
    await ctx.progress(step=2, percent=100.0, detail="sent")


# The worker's --actors flag resolves this dotted path (myapp.actors:registry).
registry = [send_email]
```

> **Set a per-attempt timeout before you forget.** `start_to_close` (per
> enqueue, per actor, or `TASKQ_DEFAULT_START_TO_CLOSE`) is the one knob
> that bounds a hung actor; it defaults to unbounded so a long job is never
> killed by surprise. Every real deployment wants one; see
> [ops.md §2](docs/guides/ops.md#2-timeouts-start_to_close-and-schedule_to_close),
> and ops.md's [scaling playbook](docs/guides/ops.md) for what to tune as
> load grows.

### Enqueue a job

```python no-exec — fragment: imports the reader's own myapp.actors module
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings

from myapp.actors import EmailPayload, send_email


async def main() -> None:
    settings = TaskQSettings.load()
    # resolved_pg_dsn_pooled honours TASKQ_PG_DSN_DIRECT / TASKQ_PG_DSN_POOLED.
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        handle = await tq.enqueue(
            send_email,
            EmailPayload(to="alice@example.com", subject="Hi", body="Hello"),
        )
        print(f"enqueued job {handle.job_id}")
        await handle.wait(timeout=30.0)
        print("job finished")


asyncio.run(main())
```

### Run a worker

```bash
uv run taskq worker --actors myapp.actors:registry --queues default
```

The worker elects a leader by claiming a row lease in `maintenance_leader`
(after winning it takes a schema-qualified advisory lock as a courtesy to
older releases, never as the election authority) and consumes jobs with
`SKIP LOCKED` dispatch. It does **not** apply migrations:
`TASKQ_MIGRATE_ON_START` is honoured only by `taskq ui serve`, and the worker
warns if you set it. Run migrations from a pre-deploy job or init container
(`taskq migrate up`) so replicas cannot race.

### The flagship demo

**The fleet demo** (`examples/fleet_demo/`) is the end-to-end showcase —
eight acts (enqueue, rate limiting, operator cancel, cron catch-up,
SIGTERM, `taskq doctor`, `taskq insights`, and a workflow that holds for
a human decision) on real containers, one
command: `uv run python -m examples.fleet_demo.run_demo`. It manages its
OWN isolated stack (compose project `taskq-fleet-demo`, Postgres on
:5433, Redis on :6380) — **none of the quick-start steps above are
prerequisites for it**. See `examples/fleet_demo/README.md`.

## Layout

```
src/taskq/
  __init__.py          - public API surface (re-exports, __version__)
  actor.py             - @actor decorator, ActorRef, ActorHandler
  workflows/           - durable DAG workflow engine (steps, maps, routes, loops, HITL, chains, step cache)
  backend/             - PostgreSQL backend (postgres.py), protocol, dispatch SQL, records,
                         sweeps, schedules, notify, SQL templates, state machine, clock
  client/              - TaskQ facade, JobsClient, JobHandle, sub-job enqueuer
  worker/              - consumer, leader election, shutdown, heartbeat, workgroup, cron loop
  ratelimit/           - sliding window, token bucket, composition, registry, reservations
  _di/                 - dependency injection, scopes, registry, solver, validation
  di.py                - public DI re-exports (ProviderRegistry, Scope)
  web/                 - admin UI (FastAPI + htmx), progress router, health, static/templates
  obs/                 - OpenTelemetry helpers, structlog configuration
  progress/            - progress events, buffering, flush, publishing
  doctor/              - operational diagnostics (`taskq doctor`)
  testing/             - in-memory backend, fixtures, assertions, chaos helpers
  contrib/             - Prometheus metrics, Kubernetes alerting rules
  migrations/          - bundled SQL migration files ({schema} placeholder templated)
  cli.py               - `taskq` console entry point (typer)
  settings.py          - dotenvmodel-based TASKQ_* config
  retry.py             - RetryPolicy, RetryDecision, backoff
  exceptions.py        - control-flow + error hierarchy
  batch.py             - BatchHandle, EnqueueItem, wait_for_batch
  cron.py              - cron() function, ScheduleHandle, CronScheduleSpec
  scheduler.py         - register_cron registration helper
  context.py           - JobContext (cancellation, progress, sub-enqueue)
  migrate.py           - forward-only SQL migration runner
  insights.py          - operational SQL insights (wait, balance, drain, cron)
  timescale.py         - optional TimescaleDB hypertable helpers
  auth.py              - credential provider protocols and token-refresh hooks
  aad.py               - Microsoft Entra ID (Azure AD) credential providers (`taskq-py[aad]`)
  aws.py               - AWS IAM RDS credential provider (`taskq-py[aws]`)
  vault.py             - HashiCorp Vault dynamic DB credential provider (`taskq-py[vault]`)
  connections.py       - BYO asyncpg/Redis connection & pool factory helpers
  _json.py             - meteorjson-backed dumps/loads (stdlib json never imported)
examples/              - runnable FastAPI trigger app, workflow demos, & worker entrypoints
docker-compose.yml     - Postgres 18 + Redis 8 for local dev
```

## Toolchain

| Tool         | Purpose                                                |
| ------------ | ------------------------------------------------------ |
| uv           | Dependency + virtualenv management                     |
| ruff         | Linting AND formatting (single source of truth)        |
| pyright      | Strict type checking                                   |
| pytest + asyncio + testcontainers | Integration testing against real PG |
| typer        | CLI definitions                                        |
| pydantic v2  | Data models and validation                             |
| dotenvmodel  | Typed env config with cascading `.env` discovery       |
| meteorjson   | JSON serialization                                     |
| structlog    | Structured logging                                     |
| OpenTelemetry SDK (+ optional OTLP exporter) | Vendor-neutral observability |

## Observability

TaskQ never imports vendor SDKs (Sentry, Datadog, PostHog, App Insights).
Wiring is via OTLP: point `OTEL_EXPORTER_OTLP_ENDPOINT` at the Datadog
Agent, Sentry's OTel ingest, App Insights, or PostHog Cloud and the
spans/metrics flow through unchanged. The `ErrorReporter` Protocol is the
place to plug vendor-specific error routing without coupling the library to
any one backend.

## Configuration

All runtime config is namespaced with the `TASKQ_` prefix and loaded
through [`dotenvmodel`](https://pypi.org/project/dotenvmodel/). Drop a
`.env` in the project root, or set vars in your environment. Environment
variables take precedence over `.env` files, and `ENV` (default `dev`)
selects optional `.env.{env}` files.

| Variable                      | Default                                              | Purpose                                       |
| ----------------------------- | ---------------------------------------------------- | --------------------------------------------- |
| `TASKQ_PG_DSN`                | `postgresql://taskq:taskq@localhost:5432/taskq`      | Direct PG DSN (sessions, LISTEN, advisory locks) |
| `TASKQ_SCHEMA_NAME`           | `taskq`                                              | Schema for all TaskQ tables                   |
| `TASKQ_REDIS_URL`             | _unset_                                              | Optional Redis URL for progress fanout        |
| `TASKQ_MIGRATE_ON_START`      | `false`                                              | Apply pending migrations on startup (`ui serve` only; ignored by the worker) |

See `src/taskq/settings.py` for the full set of knobs (pool sizes, heartbeat
intervals, grace periods, rate-limit fallback, metrics port, admin UI
options).

## Testing

The test suite is integration-first: pytest spins up a Postgres 18 container
via [`testcontainers`](https://testcontainers-python.readthedocs.io/) and
applies the bundled migrations against it.

```bash
uv run pytest                      # all tests
uv run pytest -m "not integration" # skip the testcontainers tier
```

A containerized end-to-end tier (`tests/e2e/`) runs workers as real Docker
containers (built from the packaged wheel) against testcontainers Postgres
and Dragonfly. It requires Docker and the `e2e` dependency group, is excluded
from default local test runs (collection is gated behind pytest's `--e2e`
flag), and runs in CI in the `e2e` job. Run it locally with `make test-e2e`
(or `uv run --group e2e pytest --e2e -m e2e tests/e2e`).

Type checking and linting:

```bash
uv run pyright
uv run ruff check
uv run ruff format --check
```

## Documentation

Full documentation is hosted at
[https://AZX-PBC-OSS.github.io/TaskQ/](https://AZX-PBC-OSS.github.io/TaskQ/).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Changes are tracked in
[CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE)
