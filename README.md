# TaskQ

Async-native, Postgres-backed background job library for Python 3.12+.

[![CI](https://github.com/AZX-PBC-OSS/TaskQ/actions/workflows/ci.yaml/badge.svg)](https://github.com/AZX-PBC-OSS/TaskQ/actions/workflows/ci.yaml)
[![PyPI version](https://img.shields.io/pypi/v/taskq-py.svg)](https://pypi.org/project/taskq-py/)
[![Python versions](https://img.shields.io/pypi/pyversions/taskq-py.svg)](https://pypi.org/project/taskq-py/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docs](https://img.shields.io/badge/docs-mkdocs-blue.svg)](https://AZX-PBC-OSS.github.io/TaskQ/)

> **Stability:** TaskQ is pre-1.0 and follows SemVer 0.x conventions, so breaking
> changes may land in minor version bumps (`0.x.0`) as well as majors. Constrain
> production installs to an exact or narrow version range until 1.0.

> [!WARNING]
> **The admin UI refuses to start without auth outside dev.** It raises
> `RuntimeError` at startup if no `auth_dependency` is configured and
> `TASKQ_ENVIRONMENT` is not `dev`. Configure SSO through the
> `taskq-py[oidc]` or `taskq-py[saml]` extra, pass your own
> `auth_dependency`, or opt out with `TASKQ_ADMIN_UI_REQUIRE_AUTH=false` when a
> reverse proxy already guards the route. See
> [Admin UI](docs/guides/admin-ui.md#authentication-and-security).

## Why TaskQ

Jobs live in your Postgres database instead of a separate broker. Enqueue a job
in the same transaction as your domain write, and the job commits or rolls back
with it. A single `TASKQ_PG_DSN` runs the whole stack: workers, scheduling,
retries, rate limiting, and the admin UI.

TaskQ is a fit when:

- you already run Postgres and do not want Redis or RabbitMQ as a second state store;
- your application is `asyncio` from the start and you want a worker that speaks it natively;
- you want payload and result types checked end to end, from `@actor` to `JobHandle[R].wait()`;
- you want rate limiting, cron scheduling, dependency injection, and an admin UI without extra services.

Look elsewhere when you need a language-agnostic broker shared across runtimes,
or sustained throughput well past what Postgres dispatch can hold.

## Start here

Pick the path that matches what you are doing. Each path opens the docs pages
that matter for that job.

### Evaluating TaskQ

[How TaskQ compares](docs/getting-started/comparing-taskq.md) puts TaskQ next to
Celery, Temporal, LangGraph, Prefect, Dagster, and Airflow, and states its real
limits. The [afternoon
evaluation](docs/getting-started/comparing-taskq.md#evaluate-taskq-in-an-afternoon)
walks through the failure cases worth testing before you commit. The
[examples index](docs/examples/index.md) shows what a finished integration looks
like.

### Building with TaskQ

The [quick start](#quick-start) below goes from an empty directory to a worker
running its first job. [Actors](docs/guides/actors.md) and [Jobs and
clients](docs/guides/jobs-clients.md) cover the day-to-day API. [Developer
recipes](docs/examples/developer-recipes.md) has complete files for typed
actors, batches, FastAPI streaming, rate limits, and cron, and [production usage
patterns](docs/examples/usage-patterns.md) covers transactions, deduplication,
tenant isolation, and long-running jobs.

### Workflows

[Workflows](docs/guides/workflows.md) introduces the DAG engine and builds a
five-minute pipeline. The detail is split by task: [building
flows](docs/guides/workflows/building-flows.md), [human approvals and
timers](docs/guides/workflows/hitl-and-timers.md),
[reliability](docs/guides/workflows/reliability.md), and
[operations](docs/guides/workflows/operations.md).

### Testing

Test an actor with no database through the [testing guide](docs/guides/testing.md),
which covers `InMemoryBackend`, `FakeClock`, and the pytest fixtures. [Testing
patterns](docs/examples/testing-patterns.md) adds template databases, workflow
tests, and Admin UI tests. [Advanced
testing](docs/guides/testing/advanced-testing.md) covers multi-role schemas and
the DI harness.

### Operating in Production

[Deployment](docs/guides/deployment.md) and the [production
checklist](docs/guides/production-checklist.md) cover the first rollout. Day-two
work lives in [Operations](docs/guides/ops.md), [operator
recipes](docs/examples/operator-recipes.md), and [alert
runbooks](docs/guides/runbooks.md). Keep [Configuration](docs/guides/configuration.md)
and the [configuration reference](docs/guides/configuration/reference.md) nearby,
and open [Troubleshooting](docs/guides/troubleshooting.md) when a job is stuck.

## Try it without Postgres

The in-memory backend runs a whole enqueue, dispatch, and result cycle in one
process. It is the fastest way to see the API and the same backend the test
suite uses.

```python
import asyncio
from datetime import UTC, datetime

from pydantic import BaseModel

from taskq import FakeClock, JobsClient, actor
from taskq.testing import InMemoryBackend


class EmailPayload(BaseModel):
    to: str
    subject: str


class EmailResult(BaseModel):
    message_id: str


@actor(queue="default")
async def send_email(payload: EmailPayload) -> EmailResult:
    return EmailResult(message_id=f"msg-{payload.to}")


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=datetime.now(UTC)))
    client = JobsClient(backend)
    backend.register_stub(
        send_email,
        lambda payload, ctx: {"message_id": f"msg-{payload['to']}"},
    )

    handle = await client.enqueue(
        send_email,
        EmailPayload(to="alice@example.com", subject="Hi"),
    )
    await backend.run_until_drained()
    result = await handle.wait()
    print(f"sent {result.message_id}")


asyncio.run(main())
```

Against Postgres the calls are the same; swap `JobsClient(backend)` for the
`TaskQ` facade shown in the quick start below and run a worker process.

## Install

> **Name check:** the package is `taskq-py`. An unrelated `taskq` distribution
> exists on PyPI, so `pip install taskq` installs that package instead. Always
> use the `taskq-py` name.

```bash
pip install taskq-py
```

With [`uv`](https://docs.astral.sh/uv/):

```bash
uv add taskq-py
```

Optional extras:

| Extra | Adds |
| --- | --- |
| `[flows]` | Nothing: a core-deps-only marker for the workflows engine (`import taskq.workflows`) |
| `[redis]` | Redis client for real-time progress fanout and Redis rate limiters |
| `[fastapi]` | FastAPI, Jinja2, sse-starlette, uvicorn for the admin UI and SSE |
| `[otel]` | OpenTelemetry SDK, OTLP exporter, and instrumentation for provider setup, export, and testing |
| `[prometheus]` | OpenTelemetry Prometheus exporter for metric scrapes |
| `[oidc]` | OIDC SSO for the admin UI (authlib, httpx2, itsdangerous) |
| `[saml]` | SAML SSO for the admin UI (python3-saml, itsdangerous) |
| `[aad]` | Azure Entra ID managed-identity DB auth (azure-identity, aiohttp) |
| `[aws]` | AWS IAM database authentication for Amazon RDS Postgres (boto3) |
| `[vault]` | HashiCorp Vault dynamic database credentials (hvac) |
| `[reload]` | `watchfiles` for autoreload during local development |
| `[bench]` | `py-spy` and `pyinstrument` profilers for the `benchmarks/` toolkit |

The base install includes only `opentelemetry-api` from the OpenTelemetry
stack: no SDK and no exporter. See [Observability](docs/guides/observability.md).

```bash
pip install "taskq-py[redis,fastapi,otel,prometheus]"
```

## Quick start

### Prerequisites

- Python 3.12 or newer.
- [`uv`](https://docs.astral.sh/uv/) if you work from a clone.
- Docker for the bundled Postgres and Redis stack.
- PostgreSQL 18.6 or newer. TaskQ follows a `cloud major - 1` policy: the
  supported floor is one major behind the newest major the managed clouds run
  at GA. Today that means 18.6+ and 19. Anything older, including 18.0 to 18.5,
  is refused at startup with `UnsupportedPostgresVersionError` naming the
  detected version, because the cancel and terminal paths read pre-update rows
  with `RETURNING OLD`, which PostgreSQL reports correctly from 18.6 on.
  `docker-compose.yml` uses the `postgres:18.7` image.
- A direct Postgres connection in production, not PgBouncer in
  transaction-pooling mode, so advisory locks and `LISTEN/NOTIFY` work. See
  [Installation](docs/getting-started/installation.md#prerequisites).

### Bring up local infrastructure

```bash
docker compose up -d postgres redis
cp .env.example .env
```

### Install and migrate

```bash
uv sync
uv run taskq migrate status
uv run taskq migrate up
```

If you installed from PyPI instead of a clone, the same commands run through
the console script, with no `uv` or checkout involved:

```bash
taskq migrate status
taskq migrate up
```

`migrate up` is idempotent: re-running it on an up-to-date schema is a no-op. It
takes a Postgres advisory lock, so two replicas or a retried deploy job
serialize instead of racing, and a caller that cannot get the lock within
`lock_timeout` exits with a clear message. Run it once, from a pre-deploy job or
an init container.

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

> **Set a per-attempt timeout before you forget.** `start_to_close` bounds a
> hung actor. It can be set per enqueue, per actor, or with
> `TASKQ_DEFAULT_START_TO_CLOSE`, and it defaults to unbounded so a long job is
> never killed by surprise. Every real deployment wants one. See
> [Operations](docs/guides/ops.md) and the
> [production checklist](docs/guides/production-checklist.md).

### Enqueue a job

```python no-exec - fragment, imports the reader's own myapp.actors module
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings

from myapp.actors import EmailPayload, send_email


async def main() -> None:
    settings = TaskQSettings.load()
    # resolved_pg_dsn_pooled honours TASKQ_PG_DSN_DIRECT and TASKQ_PG_DSN_POOLED.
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

The worker elects a leader by claiming a row lease in `maintenance_leader`, then
consumes jobs with `SKIP LOCKED` dispatch. It does not apply migrations:
`TASKQ_MIGRATE_ON_START` is honoured only by `taskq ui serve`, and the worker
warns if you set it. Run `taskq migrate up` from a pre-deploy job or init
container so replicas cannot race.

### Run the full demo

`examples/fleet_demo/` is the end-to-end showcase: eight acts covering enqueue,
rate limiting, operator cancel, cron catch-up, SIGTERM, `taskq doctor`,
`taskq insights`, and a workflow that waits for a human decision, all on real
containers.

```bash
uv run python -m examples.fleet_demo.run_demo
```

It manages its own compose stack (project `taskq-fleet-demo`, Postgres on
:5433, Redis on :6380), so none of the steps above are prerequisites. See
`examples/fleet_demo/README.md`.

## Features

- **Durable workflows:** compose typed steps, maps, routes, and loops into one
  graph. The compile step validates the wiring before any row exists. Workflow
  bodies park on `wait_signal` or `wait_until` while the worker's slot is
  released, `ctx.spawn_flow` runs typed sub-flows, `step(..., cache=True)`
  reuses unchanged work across runs, and in-flight runs are named by the
  versioning contract across a redeploy. See [Workflows](docs/guides/workflows.md).
- **Actors:** decorate a plain `async def` or `def` with `@actor`. Payloads are
  validated with Pydantic and dispatched through typed `ActorRef` handles.
- **Postgres dispatch:** durable jobs, `SKIP LOCKED` claiming, row-lease leader
  election, and a forward-only SQL migration runner. No external broker.
- **Async-native:** `asyncio` and `asyncpg` throughout. No thread pools or sync
  wrappers on the hot path.
- **Rate limiting:** sliding-window and token-bucket algorithms with
  composition, a provider registry, and a Postgres fallback when Redis is
  unavailable.
- **Dependency injection:** scoped providers with cycle detection at startup.
- **Admin UI:** FastAPI and htmx dashboards for jobs, queues, workers, and
  schedules, with live updates over SSE.
- **Observability:** OpenTelemetry spans and metrics plus `structlog` logging.
  Point OTLP at any compatible backend without importing a vendor SDK.
- **Cron scheduling:** declarative periodic actors with `cron()` and a
  leader-elected scheduler loop.
- **Batch processing:** `enqueue_batch`, `enqueue_batch_fast`, and
  `enqueue_batch_streaming` for fan-out, with optional failure policies and
  finalizers. See [Batches](docs/guides/jobs/batches.md).
- **Cancellation:** cooperative cancel with grace periods and force-cancel
  sweeps, `ctx.check_cancelled()` inside actor bodies, and set-based
  `cancel_where(filter)` by tag, queue, actor, or batch ID.
- **Progress tracking:** `ctx.progress(...)` events buffered in memory and
  published to subscribers and the admin UI.
- **Workgroups:** multi-worker process supervision with a shared heartbeat and a
  shutdown coordinator.
- **Retries:** pluggable `RetryPolicy` with backoff, snooze, and
  `RetryDecision` control flow.

## Configuration

Runtime config is namespaced with `TASKQ_` and loaded through
[`dotenvmodel`](https://pypi.org/project/dotenvmodel/). Environment variables win
over `.env` files, and `ENV` (default `dev`) selects optional `.env.{env}`
files.

| Variable | Default | Purpose |
| --- | --- | --- |
| `TASKQ_PG_DSN` | `postgresql://taskq:taskq@localhost:5432/taskq` | Direct PG DSN for sessions, LISTEN, and advisory locks |
| `TASKQ_SCHEMA_NAME` | `taskq` | Schema for all TaskQ tables |
| `TASKQ_REDIS_URL` | unset | Optional Redis URL for progress fanout |
| `TASKQ_MIGRATE_ON_START` | `false` | Apply pending migrations on startup (`ui serve` only) |

`src/taskq/settings.py` holds the full set of knobs: pool sizes, heartbeat
intervals, grace periods, rate-limit fallback, metrics port, and admin UI
options.

## Project layout

```
src/taskq/
  __init__.py          - public API surface (re-exports, __version__)
  actor.py             - @actor decorator, ActorRef, ActorHandler
  workflows/           - durable DAG workflow engine
  backend/             - PostgreSQL backend, protocol, dispatch SQL, sweeps,
                         schedules, notify, SQL templates, state machine
  client/              - TaskQ facade, JobsClient, JobHandle, sub-job enqueuer
  worker/              - consumer, leader election, shutdown, heartbeat,
                         workgroup, cron loop
  ratelimit/           - sliding window, token bucket, composition, reservations
  _di/                 - dependency injection, scopes, registry, solver
  di.py                - public DI re-exports (ProviderRegistry, Scope)
  web/                 - admin UI (FastAPI + htmx), health, static, templates
  obs/                 - OpenTelemetry helpers, structlog configuration
  progress/            - progress events, buffering, flush, publishing
  doctor/              - operational diagnostics (`taskq doctor`)
  testing/             - in-memory backend, fixtures, assertions, chaos helpers
  contrib/             - Prometheus metrics, Kubernetes alerting rules
  migrations/          - bundled SQL migration files
  cli.py               - `taskq` console entry point (typer)
  settings.py          - dotenvmodel-based TASKQ_* config
  retry.py             - RetryPolicy, RetryDecision, backoff
  exceptions.py        - control-flow and error hierarchy
  batch.py             - BatchHandle, EnqueueItem, wait_for_batch
  cron.py              - cron() function, ScheduleHandle, CronScheduleSpec
  scheduler.py         - register_cron registration helper
  context.py           - JobContext (cancellation, progress, sub-enqueue)
  migrate.py           - forward-only SQL migration runner
  insights.py          - operational SQL insights
  timescale.py         - optional TimescaleDB hypertable helpers
  auth.py              - credential provider protocols and token-refresh hooks
  aad.py / aws.py / vault.py - managed-identity and Vault credential providers
  connections.py       - BYO asyncpg and Redis connection factories
examples/              - runnable trigger app, workflow demos, worker entrypoints
docker-compose.yml     - Postgres 18 and Redis 8 for local development
```

## Toolchain

| Tool | Purpose |
| --- | --- |
| uv | Dependency and virtualenv management |
| ruff | Linting and formatting |
| pyright | Strict type checking |
| pytest, asyncio, testcontainers | Integration testing against real Postgres |
| typer | CLI definitions |
| pydantic v2 | Data models and validation |
| dotenvmodel | Typed env config with cascading `.env` discovery |
| meteorjson | JSON serialization |
| structlog | Structured logging |
| OpenTelemetry SDK (optional OTLP exporter) | Vendor-neutral observability |

## Development

The test suite is integration-first: pytest starts a Postgres 18 container
through [`testcontainers`](https://testcontainers-python.readthedocs.io/) and
applies the bundled migrations to it.

```bash
uv run pytest                      # all tests
uv run pytest -m "not integration" # skip the testcontainers tier
```

A containerized end-to-end tier runs real worker containers, built from the
packaged wheel, against testcontainers Postgres and Dragonfly. It needs Docker
and the `e2e` dependency group, is gated behind pytest's `--e2e` flag so a local
run skips it, and runs in CI:

```bash
make test-e2e
```

Lint and type-check:

```bash
uv run pyright
uv run ruff check
uv run ruff format --check
```

## Documentation

Full documentation is hosted at
[https://AZX-PBC-OSS.github.io/TaskQ/](https://AZX-PBC-OSS.github.io/TaskQ/).
[Start here](#start-here) above picks the shortest path for evaluating,
building, adding workflows, testing, or running TaskQ in production. The
[API reference](docs/api-reference/taskq.md) and [architecture
notes](docs/architecture.md) go deeper.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Changes are tracked in
[CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE)
