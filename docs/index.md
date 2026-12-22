# TaskQ

## Async-native, Postgres-backed background jobs for Python 3.12+

TaskQ stores jobs as rows in your Postgres database and runs them in one or more
worker processes. Because the queue is your database, a job enqueued inside a
transaction commits or rolls back with the rest of that transaction, and no
separate broker has to be kept in sync with your data. One `TASKQ_PG_DSN` covers
the workers, scheduling, retries, rate limiting, and the admin UI.

## Try it in one file

This runs a complete enqueue, dispatch, and result cycle in a single process
with the in-memory backend. No Postgres, no Redis, no worker process.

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

## The same call against Postgres

`TaskQ` owns the connection pool and resolves the schema the way the worker
does. The worker's `--actors` flag points at the module that declares your
actors, so keep them in an importable module such as `myapp/actors.py`.

```python no-exec - needs a running Postgres and a worker process
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings

from myapp.actors import EmailPayload, send_email


async def main() -> None:
    settings = TaskQSettings.load()
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        handle = await tq.enqueue(
            send_email,
            EmailPayload(to="alice@example.com", subject="Hi"),
        )
        result = await handle.wait(timeout=30.0)
        print(f"sent {result.message_id}")


asyncio.run(main())
```

```bash
taskq migrate up
taskq worker --actors myapp.actors:registry --queues default
```

## Start here

Pick the path that matches what you are doing. Each path opens the pages that
matter for that job.

### Evaluating TaskQ

If you are still deciding, read [Comparing TaskQ with
alternatives](getting-started/comparing-taskq.md) for a side-by-side comparison
with Celery, Temporal, LangGraph, Prefect, Dagster, and Airflow, then run the
[afternoon
evaluation](getting-started/comparing-taskq.md#evaluate-taskq-in-an-afternoon)
with your own payloads. The [examples index](examples/index.md) shows what a
finished integration looks like.

### Building with TaskQ

Start with the [quick start](getting-started/quick-start.md), then keep
[Actors](guides/actors.md) and [Jobs and clients](guides/jobs-clients.md) open.
[Developer recipes](examples/developer-recipes.md) has complete files for typed
actors, batches, FastAPI streaming, rate limits, and cron. [Production usage
patterns](examples/usage-patterns.md) covers transactions, deduplication, tenant
isolation, and long-running jobs.

### Workflows

[Workflows](guides/workflows.md) introduces the engine and builds a five-minute
pipeline. The detail is split by task: [building
flows](guides/workflows/building-flows.md), [human approvals and
timers](guides/workflows/hitl-and-timers.md),
[reliability](guides/workflows/reliability.md), and
[operations](guides/workflows/operations.md).

### Testing

Test an actor with no database through the [testing guide](guides/testing.md),
which covers `InMemoryBackend`, `FakeClock`, and the pytest fixtures. [Testing
patterns](examples/testing-patterns.md) adds template databases, workflow tests,
and Admin UI tests. [Advanced
testing](guides/testing/advanced-testing.md) covers multi-role schemas and the
DI harness.

### Operating in Production

[Deployment](guides/deployment.md) and the [production
checklist](guides/production-checklist.md) cover the first rollout. Day-two work
lives in [Operations](guides/ops.md), [operator
recipes](examples/operator-recipes.md), and [alert
runbooks](guides/runbooks.md). Keep [Configuration](guides/configuration.md) and
the [configuration reference](guides/configuration/reference.md) nearby, and
open [Troubleshooting](guides/troubleshooting.md) when a job is stuck.

## Install

```bash
pip install taskq-py
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
uv add taskq-py
```

!!! warning "Check the package name"
    The distribution is `taskq-py`. An unrelated `taskq` package exists on PyPI,
    so `pip install taskq` installs the wrong project.

TaskQ needs Python 3.12 or newer and PostgreSQL 18.6 or newer. The base install
pulls in `asyncpg`, `pydantic`, `structlog`, `typer`, and `opentelemetry-api`
plus their support libraries. A web framework, a Redis client, and the
OpenTelemetry SDK are not included.

Optional extras:

| Extra | Adds | When to use it |
| --- | --- | --- |
| `taskq-py[flows]` | nothing (a core-deps-only marker) | The workflows engine, `import taskq.workflows`. The extra is the operator-facing opt-in marker; see [Workflows](guides/workflows.md) |
| `taskq-py[redis]` | `redis>=8.0.1` | Real-time progress fanout and Redis-backed rate limiters |
| `taskq-py[otel]` | `opentelemetry-sdk`, `opentelemetry-exporter-otlp`, `opentelemetry-instrumentation` | Configuring OTel providers in code, in-process test utilities |
| `taskq-py[fastapi]` | `fastapi`, `humanize`, `jinja2`, `python-multipart`, `sse-starlette`, `starlette`, `uvicorn` | Admin UI, SSE progress bridge, Prometheus metrics router (requires `taskq-py[prometheus]` too) |
| `taskq-py[prometheus]` | `opentelemetry-exporter-prometheus`, `prometheus-client` | Prometheus metric scrapes |
| `taskq-py[reload]` | `watchfiles` | Autoreload of workers and the admin UI during development |
| `taskq-py[oidc]` | `authlib>=1.9.5,<2`, `httpx2`, `itsdangerous` | OIDC single sign-on for the admin UI; see [SSO](guides/sso.md) |
| `taskq-py[saml]` | `python3-saml`, `itsdangerous` | SAML single sign-on for the admin UI; see [SSO](guides/sso.md) |
| `taskq-py[aad]` | `azure-identity`, `aiohttp` | Azure Entra ID managed-identity DB auth; see [Managed Identities](guides/managed-identities.md) |
| `taskq-py[aws]` | `boto3` | AWS IAM RDS auth for Postgres; see [Managed Identities](guides/managed-identities.md) |
| `taskq-py[vault]` | `hvac` | HashiCorp Vault dynamic credentials; see [Managed Identities](guides/managed-identities.md) |

```bash
pip install "taskq-py[redis,otel,fastapi,prometheus]"
```

## What you get

<div class="grid cards" markdown>

-   :material-atom:{ .lg .middle } **Actors**

    ---

    Decorate a function with `@actor`. Payload and result types are inferred
    from the annotations and checked at import time. `async def` and `def` both
    work; sync actors run in a thread so the event loop keeps moving.

-   :material-database:{ .lg .middle } **Postgres dispatch**

    ---

    Enqueue, claim, heartbeat, retry, and cancel are all SQL. `SKIP LOCKED`
    replaces broker semantics, and `LISTEN/NOTIFY` keeps dispatch latency low
    without polling.

-   :material-lightning-bolt:{ .lg .middle } **Async first**

    ---

    `asyncio` and `asyncpg` throughout. Enqueue, dispatch, and async actors
    never leave the event loop. A plain `def` actor runs on a worker thread
    through `asyncio.to_thread`, so a blocking call does not stall dispatch,
    and `isolate=True` moves it into a child process entirely.

-   :material-shield-key:{ .lg .middle } **Types end to end**

    ---

    `ActorRef[P, R]` flows into `enqueue()`, which returns `JobHandle[R]`.
    `handle.wait()` returns `R`. Pyright checks the whole chain in strict mode.

-   :material-speedometer:{ .lg .middle } **Rate limiting**

    ---

    Token bucket, sliding window, and concurrency reservations, backed by Redis
    or Postgres. Compose several limits on one actor, and fall back to Postgres
    automatically when Redis is unavailable.

-   :material-sitemap:{ .lg .middle } **Dependency injection**

    ---

    Declare what an actor needs as typed keyword parameters and the worker's DI
    engine resolves them at dispatch time. Three scope lifetimes, with cycle
    detection at startup.

-   :material-monitor-dashboard:{ .lg .middle } **Admin UI**

    ---

    A FastAPI and Jinja2 dashboard over queues, jobs, workers, schedules, and
    rate limits. Live views use SSE when Redis is configured and poll otherwise.
    Write actions such as cancel and retry stay off until
    `TASKQ_ADMIN_ACTIONS_ENABLED=true`.

    !!! tip "Auth is required outside dev"
        The admin UI raises `RuntimeError` at startup in non-dev environments
        when no `auth_dependency` is configured. Configure SSO with the
        `taskq-py[oidc]` or `taskq-py[saml]` extra, pass your own
        `auth_dependency`, or opt out with `TASKQ_ADMIN_UI_REQUIRE_AUTH=false`.
        See [Admin UI](guides/admin-ui.md#authentication-and-security).

-   :material-chart-line:{ .lg .middle } **Observability**

    ---

    OpenTelemetry spans, metrics, and structured logs, exported over OTLP to any
    compatible backend.

-   :material-clock-outline:{ .lg .middle } **Cron scheduling**

    ---

    Declare periodic work with `cron()`. Five-field expressions plus an optional
    seconds field, timezone and DST handling, payload factories, and discovery
    at worker startup.

-   :material-package-variant:{ .lg .middle } **Batch enqueue**

    ---

    `enqueue_batch()` writes up to 1,000 jobs in one INSERT, and
    `enqueue_batch_fast()` uses `COPY FROM` for up to 50,000 rows. See
    [Batches](guides/jobs/batches.md).

-   :material-cancel:{ .lg .middle } **Cancellation**

    ---

    Cooperative cancel first, then a forced cancel, then abandonment. Pending
    and scheduled jobs are cancelled without involving a worker.

-   :material-progress-check:{ .lg .middle } **Progress tracking**

    ---

    Actors report through `ctx.progress()`. Events reach subscribers over Redis
    pub/sub or an HTTP SSE endpoint, and Postgres keeps the latest snapshot.

-   :material-group:{ .lg .middle } **Workgroups**

    ---

    Run several worker processes from one supervisor with a shared heartbeat,
    crash restart, health checks, and graceful shutdown.

-   :material-account-tree:{ .lg .middle } **TaskQFlow**

    ---

    Author durable DAG workflows as typed Python functions: fan-out and
    reduce, branches, bounded loops, child flows, durable timers, HITL
    approval holds, and streaming chains. Opt in with the `flows` extra. See
    [Workflows](guides/workflows.md).

-   :material-email:{ .lg .middle } **DLQ & redrive**

    ---

    Terminal `failed` and `crashed` non-root jobs land in a dead-letter queue
    with a typed reason. Triage from the CLI, the client, or the admin UI,
    then redrive eligible entries as fresh clone jobs or discard them. See
    [Dead letters](guides/dead-letters.md).

-   :material-radar:{ .lg .middle } **Lifecycle events**

    ---

    `watch_events()` tails the job event log as a resumable async iterator.
    Persist a cursor, deduplicate redelivered events, and get a loud
    `EventRetentionGapError` instead of a silent gap when retention has passed
    your cursor. See [Lifecycle events](guides/lifecycle-events.md).

-   :material-balance:{ .lg .middle } **Tenant fairness**

    ---

    `max_concurrent_per_key` caps concurrency per fairness key on a
    `round_robin` queue, so one noisy tenant cannot starve the others while
    the fleet keeps busy. See [Concurrency and
    fairness](guides/concurrency-and-fairness.md#queue-max_concurrent_per_key).

-   :material-memory:{ .lg .middle } **Process isolation**

    ---

    `@actor(isolate=True)` runs a sync actor in a pre-warmed child process, so
    a GIL-bound loop or a hard crash cannot take the worker down with it. See
    [Process-isolated sync actors](guides/actors.md#process-isolated-sync-actors).

-   :material-autorenew:{ .lg .middle } **Credential hot reload**

    ---

    Rotate database credentials without a restart. Managed identity providers
    refresh on a lease-aware schedule, a `SIGHUP` rotates factory-backed worker
    pools in place, and `reload_credentials()` rotates a TaskQ-owned client
    pool. See [Managed identities](guides/managed-identities.md#token-refresh-and-reload).

-   :material-translate:{ .lg .middle } **Language-neutral enqueue**

    ---

    Producers in any language POST jobs to an HTTP router, conventionally
    mounted at `/v1`, with bearer auth, idempotency keys, and trace
    propagation. See [The enqueue contract](guides/enqueue-contract.md).

-   :material-call-split:{ .lg .middle } **Run review, fork, and diff**

    ---

    Inspect a workflow run step by step, fork a terminal run with replacement
    inputs or step results, and diff the two runs to see what changed. See
    [Run review and lineage](guides/run-review-and-lineage.md).

</div>

## Reference

- [API reference](api-reference/taskq.md): generated class and function docs.
- [Architecture](architecture.md): dispatch SQL, leader election, and storage.
- [CLI](guides/cli.md): every `taskq` command.
- [Changelog](changelog.md): user-visible changes by release.
- [Fleet demo](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/examples/fleet_demo/README.md): the end-to-end demo on real containers.
