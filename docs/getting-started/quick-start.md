# Quick Start

This page takes you from a fresh install to a worker that has run its first job.
It assumes a local Postgres and uses the bundled Docker Compose file. For the
full prerequisite policy, see [Installation](installation.md).

## 1. Install

```bash
pip install taskq-py
```

`[redis]` adds real-time progress fanout and Redis rate limiters. `[fastapi]`
adds the admin UI. Everything else is optional, and
[Installation](installation.md) lists the rest.

```bash
pip install "taskq-py[redis,fastapi]"
```

## 2. Start Postgres and apply the schema

```bash
docker compose up -d postgres redis
cp .env.example .env
taskq migrate up
```

`migrate up` is idempotent and takes an advisory lock, so two replicas cannot
race it. Check the schema at any time without changing it:

```bash
taskq migrate status
```

If you would rather run the admin UI from the same compose stack,
`docker compose up -d` starts Postgres, Redis, and the UI on port 8080. The UI
applies `pre`-phase migrations at startup; run `taskq migrate up` once to apply
the `post` phase too.

### Set the DSN explicitly

`TASKQ_PG_DSN` defaults to `postgresql://taskq:taskq@localhost:5432/taskq`. That
default is the most common cause of a confusing first failure: a worker started
without the variable connects to whatever listens on 5432 and fails with
`InvalidPasswordError`, which reads like a wrong password when the real problem
is a wrong server. `taskq worker` prints the resolved, password-masked DSN
beside that error and names the variable. On a host with nothing on 5432 you get
a connection refusal instead.

```dotenv
# Direct PG DSN: sessions, LISTEN/NOTIFY, and advisory locks require this.
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq

# Schema for all TaskQ tables.
TASKQ_SCHEMA_NAME=taskq

# Optional. Enables real-time progress fanout and admin UI live updates.
TASKQ_REDIS_URL=redis://localhost:6379/0
```

!!! warning "PgBouncer"
    Advisory locks and `LISTEN/NOTIFY` need a direct connection. Do not point
    `TASKQ_PG_DSN` at a PgBouncer endpoint in transaction-pooling mode.

Configuration cascades through `.env`, `.env.local`, `.env.{env}`, and
`.env.{env}.local`, where `{env}` comes from `ENV` (default `dev`). Real
environment variables win over `.env` files. See
[Configuration](../guides/configuration.md).

## 3. Write an actor

An actor is a function decorated with `@actor`. The first parameter is the
payload and must be a Pydantic model. Put actors in an importable module,
because the worker loads them by dotted path.

```python
# myapp/actors.py
from pydantic import BaseModel

from taskq import actor


class SendEmailPayload(BaseModel):
    to: str
    subject: str
    body: str


class SendEmailResult(BaseModel):
    message_id: str


@actor
async def send_email(payload: SendEmailPayload) -> SendEmailResult:
    # Replace this with your real email logic.
    print(f"Sending {payload.subject!r} to {payload.to}")
    return SendEmailResult(message_id="msg-123")


# The worker's --actors flag resolves this attribute.
registry = [send_email]
```

The decorator validates the signature at import time. It rejects unannotated
parameters, a payload type that is not a `BaseModel` subclass, and a missing
return annotation. Both `async def` and `def` are accepted; a sync actor runs
through `asyncio.to_thread()`, so it never blocks the event loop.

To override defaults, pass keyword arguments. The bare form is the same as
`@actor(queue="default")` with the default retry policy of 3 attempts and
exponential backoff.

```python no-exec - fragment, names bound by an earlier fence
@actor(queue="priority", max_concurrent=4, max_pending=1000)
async def send_email(payload: SendEmailPayload) -> SendEmailResult:
    ...
```

Sync actors cannot be force-cancelled, so they must poll `ctx.should_abort()` in
long loops, and they should not hold LOOP-scoped dependencies such as
`asyncpg.Connection`. See [Actors](../guides/actors.md).

## 4. Add tags for filtering

Tags are optional labels stored in `jobs.tags`. They have no routing effect, but
they show up as filters in the admin UI and in `JobFilter` queries.

```python no-exec - fragment, names bound by an earlier fence
handle = await client.enqueue(
    send_email,
    SendEmailPayload(to="user@example.com", subject="Hello", body="World"),
    tags=["notification", "priority-high"],
)
```

A tag must match `\A\w(?:[\w\-:]*\w)?\Z`, which allows interior colons for
namespaced tags such as `tenant:acme`, and must be at most 255 characters. See
[Jobs and Clients: Tags](../guides/jobs-clients.md#tags).

## 5. Start a worker

`--actors` takes a `module:attribute` path. The attribute must resolve to a
`Mapping[str, ActorRef]` or to a `list` or `tuple` of `ActorRef` objects.
Generators are rejected, because they are consumed during type checking and
cannot be iterated again for dispatch.

```bash
taskq worker --actors myapp.actors:registry
```

Override settings on the command line when needed:

```bash
taskq worker --actors myapp.actors:registry \
  --queues default --queues priority \
  --max-concurrency 16
```

A worker consumes only the `default` queue unless told otherwise. If an actor
declares `queue="priority"` and the worker was started without `--queues
priority`, the enqueue succeeds and `handle.wait()` times out, because no
consumer will ever claim the job.

The worker validates cross-field settings at startup. One example is
`TASKQ_LOCK_LEASE`, which must cover the worst coherent failed-heartbeat
cascade; at the defaults that is 58 seconds. See [Workers](../guides/workers.md)
for the full settings reference.

To start a worker from Python, for example in a process supervisor or a test
harness:

```python no-exec - continues the user-local module this guide is building
from taskq.settings import WorkerSettings
from taskq.worker import worker_main
from myapp.actors import send_email

settings = WorkerSettings.load()
# Keys must match each ActorRef's registered name.
# actor_registry=None runs stub consumers only; never use that in production.
exit_code = worker_main(settings, actor_registry={"send_email": send_email})
```

Pass `until_idle=True` (or `--until-idle` on the CLI) to drain the queue and
exit, which suits demos, test harnesses, and CI steps. The exit code is 0 when
every job succeeded, 3 when some failed, and 4 when `--idle-max-runtime` was
exceeded.

```python no-exec - continues the user-local module this guide is building
exit_code = worker_main(settings, actor_registry={"send_email": send_email}, until_idle=True)
```

## 6. Enqueue a job and wait for the result

`TaskQ` is the client for application code: a FastAPI route, a script, anything
outside a worker. It owns the Postgres pool, resolves the schema the way the
worker does, and gives you enqueue plus wait in one object.

```python
import asyncio

import asyncpg
from pydantic import BaseModel

from taskq import TaskQ, actor
from taskq.migrate import apply_pending_locked
from taskq.settings import TaskQSettings


class SendEmailPayload(BaseModel):
    to: str
    subject: str
    body: str


class SendEmailResult(BaseModel):
    message_id: str


# In a real application this lives in myapp/actors.py, the module the
# worker's --actors flag resolves.
@actor
async def send_email(payload: SendEmailPayload) -> SendEmailResult:
    return SendEmailResult(message_id="msg-123")


async def main() -> None:
    settings = TaskQSettings.load()

    # First run on a fresh database: apply the schema migrations.
    # `taskq migrate up` does the same from the CLI.
    conn = await asyncpg.connect(str(settings.resolved_pg_dsn_direct))
    try:
        # phase=None applies every phase, matching `taskq migrate up`.
        # The default, phase="pre", silently skips the post migrations.
        await apply_pending_locked(conn=conn, schema=str(settings.schema_name), phase=None)
    finally:
        await conn.close()

    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        handle = await tq.enqueue(
            send_email,
            SendEmailPayload(to="user@example.com", subject="Hello", body="World"),
        )
        print(handle.job_id)         # UUID of the enqueued job
        print(handle.was_existing)   # False for a fresh enqueue

        # Nothing runs the job until a worker claims it. With the worker from
        # step 5 running, this returns the result; without one it times out.
        try:
            result = await handle.wait(timeout=5.0)
            print(result.message_id)
        except TimeoutError:
            print("no worker consumed the job within 5s")


asyncio.run(main())
```

For the production wiring used by a FastAPI application, including sharing pools
with the worker through dependency injection, see
[Jobs and Clients](../guides/jobs-clients.md).

### The same call with no infrastructure

`JobsClient` over `InMemoryBackend` runs entirely in process, with no Postgres
and no Redis. It keeps state in memory only, so it is for tests and demos, never
for production.

```python no-exec - continues the user-local module this guide is building
from datetime import UTC, datetime

from taskq import FakeClock, JobsClient
from taskq.testing import InMemoryBackend
from myapp.actors import SendEmailPayload, send_email


async def demo() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=datetime.now(UTC)))
    client = JobsClient(backend)
    backend.register_stub(
        send_email,
        lambda payload, ctx: {"message_id": "msg-123"},
    )

    handle = await client.enqueue(
        send_email,
        SendEmailPayload(to="user@example.com", subject="Hello", body="World"),
    )
    print(handle.job_id)
    print(handle.was_existing)
```

Application code never builds a `PostgresBackend` itself. The `TaskQ` facade is
the supported way to reach Postgres from a client process.

## 7. Understand what `wait()` can raise

`JobHandle.wait()` polls until the job reaches a terminal status, then
deserialises the stored result.

```python no-exec - fragment, names bound by an earlier fence
result = await handle.wait(timeout=30.0)
print(result.message_id)
```

| Exception | Meaning |
| --- | --- |
| `JobFailed` | The job ended `failed`, `cancelled`, `crashed`, or `abandoned`. The job row is attached as `exc.row`. |
| `ResultUnavailable` | The job succeeded but no result is stored, for example after result TTL expiry or when the actor returned `None` for a non-`None` result type. |
| `TimeoutError` | `timeout` elapsed before any terminal transition. Without a consumer the timeout is the only signal you get. |

In an in-process demo, register a stub and drain the backend before waiting:

```python no-exec - fragment, names bound by an earlier fence
backend.register_stub(send_email, lambda payload, ctx: SendEmailResult(message_id="msg-123"))
await backend.run_until_drained()
result = await handle.wait(timeout=30.0)  # now resolves
```

## 8. Check worker health

`taskq health` requires a subcommand. All three connect to the worker's Unix
socket and exit 0 on success, 1 on failure.

```bash
taskq health live     # the worker process is alive
taskq health ready    # the worker can reach the database
taskq health metrics  # current worker metrics
```

These commands must run on the same host as the worker. A worker with no
configured path binds a per-process default socket at
`/tmp/taskq_health_<pid>.sock`, logged at boot as `health-server-started` with
its `socket_path`. Set `TASKQ_HEALTH_SOCKET_PATH` to that path before probing.

## 9. Open the admin UI

If you used `docker compose up -d` or started `taskq ui serve`, the UI is at
`http://localhost:8080/admin`. It shows live queues, jobs, workers, and actor
configuration, with SSE updates when `TASKQ_REDIS_URL` is set.

```bash
taskq ui serve --host 0.0.0.0 --port 8080
```

Outside a dev environment the UI refuses to start without an auth dependency,
so configure SSO or pass your own. See [Admin UI](../guides/admin-ui.md).

## Next steps

| Topic | Page |
| --- | --- |
| Actor options: retries, concurrency limits, singletons, DI | [Actors](../guides/actors.md) |
| Enqueueing, `JobHandle.wait()`, deduplication, cancellation | [Jobs and Clients](../guides/jobs-clients.md) |
| Batch enqueue, failure policies, finalizers | [Batches](../guides/jobs/batches.md) |
| Worker configuration, pools, heartbeat, shutdown | [Workers](../guides/workers.md) |
| Timeouts, sizing, fan-out patterns | [Operations](../guides/ops.md) |
| CLI reference | [CLI](../guides/cli.md) |
| Admin UI | [Admin UI](../guides/admin-ui.md) |
| Testing with `InMemoryBackend` and pytest fixtures | [Testing](../guides/testing.md) |
| Dispatch internals | [Architecture](../architecture.md) |
