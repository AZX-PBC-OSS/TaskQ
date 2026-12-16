# Tutorial: Build a Notification Digest System

This tutorial builds a notification digest system one pattern at a time. Each
part adds one capability to the same codebase, so by the end you have a
cron-scheduled, retried, deduplicated, DI-wired, batch fan-out pipeline with
progress reporting, cancellation, and unit tests.

All code lives in one `myapp/actors.py` module plus a few small scripts. Each
part shows only the new or changed code; earlier definitions stay in place
unless a part replaces them.

| Part | What you add |
| --- | --- |
| 1 | A first actor and a worker |
| 2 | Typed results and `handle.wait()` |
| 3 | Retries and error classification |
| 4 | Deduplication with `unique_for` |
| 5 | Dependency injection |
| 6 | Batch fan-out |
| 7 | Cron scheduling |
| 8 | Progress reporting and cancellation |
| 9 | Unit tests without a database |

## Prerequisites

- Python 3.12 or newer, with TaskQ installed (`uv add taskq-py`).
- Postgres with the schema applied (`taskq migrate up`).
- Redis, optional, for real-time progress streaming.

See [Quick Start](../getting-started/quick-start.md) if any of that is missing.

## Part 1: A first actor

The actor compiles a notification digest for one user. Payloads and results
must be Pydantic models.

```python
# myapp/actors.py
from datetime import date
from pydantic import BaseModel
from taskq import actor


class DigestPayload(BaseModel):
    user_id: str
    target_date: date


class DigestResult(BaseModel):
    user_id: str
    notification_count: int
    summary: str


@actor(queue="digests")
async def compile_digest(payload: DigestPayload) -> DigestResult:
    return DigestResult(
        user_id=payload.user_id,
        notification_count=0,
        summary="No new notifications",
    )


registry = [compile_digest]
```

Start a worker for the queue this actor lives on:

```bash
taskq worker --actors myapp.actors:registry --queues digests
```

!!! note "A worker consumes only `default` unless told otherwise"
    `TASKQ_QUEUES` defaults to `default`, so the `--queues digests` flag is
    required here. Without it the worker starts normally, the enqueue succeeds,
    and `handle.wait()` times out because nothing claims the job. Later parts
    add an `email` queue, so from Part 5 onward start the worker with
    `--queues digests --queues email`.

Enqueue from a script:

```python no-exec - continues the user-local module the guide is building
# myapp/enqueue.py
import asyncio
from datetime import date

from taskq import TaskQ
from taskq.settings import TaskQSettings
from myapp.actors import compile_digest, DigestPayload


async def main() -> None:
    settings = TaskQSettings.load()
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        handle = await tq.enqueue(
            compile_digest,
            DigestPayload(user_id="u_001", target_date=date(2026, 7, 10)),
        )
        print(f"enqueued job {handle.job_id}")


asyncio.run(main())
```

```bash
python -m myapp.enqueue
```

## Part 2: Results and waiting

`JobHandle.wait()` polls until the job reaches a terminal status, then returns
the deserialised result typed as `R`. Set `result_ttl` to control how long the
result stays readable.

Replace the decorator from Part 1:

```python no-exec - continues the user-local module the guide is building
from datetime import timedelta


@actor(queue="digests", result_ttl=timedelta(hours=24))
async def compile_digest(payload: DigestPayload) -> DigestResult:
    return DigestResult(
        user_id=payload.user_id,
        notification_count=3,
        summary="3 new notifications",
    )
```

Then wait for the typed result in the script:

```python no-exec - continues the user-local module the guide is building
# myapp/enqueue.py
import asyncio
from datetime import date

from taskq import TaskQ
from taskq.exceptions import JobFailed, ResultUnavailable
from taskq.settings import TaskQSettings
from myapp.actors import compile_digest, DigestPayload, DigestResult


async def main() -> None:
    settings = TaskQSettings.load()
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        handle = await tq.enqueue(
            compile_digest,
            DigestPayload(user_id="u_001", target_date=date(2026, 7, 10)),
        )
        try:
            result: DigestResult = await handle.wait(timeout=30.0)
            print(f"digest: {result.notification_count} notifications")
        except JobFailed as exc:
            print(f"failed: {exc.row.error_class}: {exc.row.error_message}")
        except ResultUnavailable:
            print("result gone, possibly past its TTL")
        except TimeoutError:
            print("timed out waiting")


asyncio.run(main())
```

`wait()` raises `JobFailed` for any non-success terminal status and carries the
job row as `exc.row`. It raises `ResultUnavailable` when the job succeeded but
the stored result is gone, and `TimeoutError` when the timeout elapses.

## Part 3: Retries and error handling

The digest calls a notifications API that can rate-limit you. Give the actor a
`RetryPolicy`, mark permanent errors as non-retryable, and turn an HTTP 429 into
`RetryAfter` so the worker honours the `Retry-After` delay.

Add these classes and replace the actor:

```python no-exec - continues the user-local module the guide is building
from taskq.exceptions import RetryAfter
from taskq.retry import RetryPolicy


class NotificationsAPIError(Exception):
    def __init__(self, status_code: int, retry_after: int | None = None) -> None:
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(f"HTTP {status_code}")


class InvalidUserError(Exception):
    pass


async def fetch_notifications(user_id: str, target_date: date) -> list[dict]:
    raise NotImplementedError


@actor(
    queue="digests",
    result_ttl=timedelta(hours=24),
    retry=RetryPolicy(
        kind="transient",
        max_attempts=5,
        backoff="exponential",
        base=timedelta(seconds=10),
        cap=timedelta(minutes=10),
        jitter=0.25,
    ),
    non_retryable_exceptions=(InvalidUserError,),
)
async def compile_digest(payload: DigestPayload) -> DigestResult:
    try:
        notifications = await fetch_notifications(payload.user_id, payload.target_date)
    except NotificationsAPIError as exc:
        if exc.status_code == 429:
            raise RetryAfter(timedelta(seconds=exc.retry_after or 60))
        raise
    return DigestResult(
        user_id=payload.user_id,
        notification_count=len(notifications),
        summary=f"{len(notifications)} new notifications",
    )
```

`RetryAfter(delay)` reschedules at `now + delay` and skips the backoff curve.
Pass `consume_budget=False` to reschedule without spending an attempt.
`non_retryable_exceptions` fails the listed types immediately. See
[Retries](../guides/retries.md).

## Part 4: Deduplicate duplicate requests

If cron fires twice, or an operator re-triggers a run, you do not want two
digests for the same user and date. Set `unique_for` on the actor and pass an
`identity_key` at enqueue time.

```python no-exec - continues the user-local module the guide is building
@actor(
    queue="digests",
    result_ttl=timedelta(hours=24),
    unique_for=timedelta(hours=25),
    retry=RetryPolicy(kind="transient", max_attempts=5, backoff="exponential"),
    non_retryable_exceptions=(InvalidUserError,),
)
async def compile_digest(payload: DigestPayload) -> DigestResult: ...
```

```python no-exec - continues the user-local module the guide is building
# myapp/enqueue.py
import asyncio
from datetime import date

from taskq import TaskQ
from taskq.settings import TaskQSettings
from myapp.actors import compile_digest, DigestPayload


async def main() -> None:
    settings = TaskQSettings.load()
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        identity = "u_001:2026-07-10"
        h1 = await tq.enqueue(
            compile_digest,
            DigestPayload(user_id="u_001", target_date=date(2026, 7, 10)),
            identity_key=identity,
        )
        h2 = await tq.enqueue(
            compile_digest,
            DigestPayload(user_id="u_001", target_date=date(2026, 7, 10)),
            identity_key=identity,
        )
        print(f"h1: was_existing={h1.was_existing}")
        print(f"h2: was_existing={h2.was_existing}, same={h2.job_id == h1.job_id}")


asyncio.run(main())
```

!!! warning "`unique_for` needs `identity_key`"
    Without `identity_key` at the call site, `unique_for` does nothing: the
    library logs a warning and creates a fresh job every time.

## Part 5: Dependency injection

The digest needs an SMTP client. Register it at `Scope.LOOP` so one client lives
as long as the event loop and is torn down when the loop closes. Actors with DI
dependencies need the programmatic `worker_main` entry point, because the worker
must receive the provider registry.

Add the payload, client, and actor:

```python no-exec - continues the user-local module the guide is building
class SendDigestEmailPayload(BaseModel):
    user_id: str
    target_date: date
    summary: str
    notification_count: int


class SmtpClient:
    async def send(self, to: str, subject: str, body: str) -> str: ...
    async def aclose(self) -> None: ...


@actor(queue="email", retry=RetryPolicy(kind="transient", max_attempts=3))
async def send_digest_email(
    payload: SendDigestEmailPayload,
    *,
    smtp: SmtpClient,
) -> None:
    await smtp.send(
        to=f"{payload.user_id}@example.com",
        subject=f"Your digest for {payload.target_date}",
        body=payload.summary,
    )


registry = [compile_digest, send_digest_email]
```

Then build a worker entry point that registers the provider:

```python no-exec - continues the user-local module the guide is building
# myapp/worker.py
from taskq.di import ProviderRegistry, Scope
from taskq.settings import WorkerSettings
from taskq.worker import worker_main
from myapp.actors import SmtpClient, registry


async def make_smtp_client():
    client = SmtpClient()
    try:
        yield client
    finally:
        await client.aclose()


if __name__ == "__main__":
    di = ProviderRegistry()
    di.register_factory(SmtpClient, Scope.LOOP, make_smtp_client)
    raise SystemExit(
        worker_main(
            WorkerSettings.load(),
            actor_registry={r.name: r for r in registry},
            di_registry=di,
            ignore_sigterm_on_exit=True,
        )
    )
```

```bash
TASKQ_QUEUES=digests,email python -m myapp.worker
```

!!! warning "Do not validate the registry yourself"
    The worker calls `registry.validate()` after auto-registering
    `WorkerSettings`, `Clock`, and `asyncpg.Pool`. Validating it before that
    raises `MissingProvider`.

| Scope | Lifetime | Typical use |
| --- | --- | --- |
| `PROCESS` | The worker process | Config, shared read-only singletons |
| `LOOP` | The event loop | HTTP clients, SMTP, Redis |
| `TRANSIENT` | One actor call | Per-request helpers |

See [Dependency Injection](../guides/dependency-injection.md).

## Part 6: Fan out with a batch

Sending one email at a time does not scale. Fan the per-user sends out as child
jobs with `ctx.jobs.enqueue_batch()`. Add a `compile_batch_digest` actor:

```python no-exec - continues the user-local module the guide is building
from datetime import date

from taskq import EnqueueItem
from taskq.context import JobContext


class BatchDigestPayload(BaseModel):
    user_ids: list[str]
    target_date: date


class BatchDigestResult(BaseModel):
    total_users: int
    batch_id: str


@actor(queue="digests", retry=RetryPolicy(kind="transient", max_attempts=3))
async def compile_batch_digest(
    payload: BatchDigestPayload,
    ctx: JobContext[BatchDigestPayload],
) -> BatchDigestResult:
    items = [
        EnqueueItem(
            actor_ref=send_digest_email,
            payload=SendDigestEmailPayload(
                user_id=uid,
                target_date=payload.target_date,
                summary=f"Your daily digest for {payload.target_date}",
                notification_count=0,
            ),
            identity_key=f"{uid}:{payload.target_date}",
        )
        for uid in payload.user_ids
    ]
    batch = await ctx.jobs.enqueue_batch(items)
    return BatchDigestResult(
        total_users=len(payload.user_ids),
        batch_id=str(batch.batch_id),
    )


registry = [compile_digest, send_digest_email, compile_batch_digest]
```

Enqueue the batch digest from a script:

```python no-exec - continues the user-local module the guide is building
# myapp/enqueue_batch.py
import asyncio
from datetime import date

from taskq import TaskQ
from taskq.settings import TaskQSettings
from myapp.actors import compile_batch_digest, BatchDigestPayload


async def main() -> None:
    settings = TaskQSettings.load()
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        handle = await tq.enqueue(
            compile_batch_digest,
            BatchDigestPayload(user_ids=["u_001", "u_002", "u_003"], target_date=date(2026, 7, 10)),
        )
        print(f"batch digest job: {handle.job_id}")
        # wait() polls until the job is terminal; no sleep loop needed.
        digest = await handle.wait(timeout=600.0)
        print(f"finished: {handle.row.status}, batch {digest.batch_id}")


asyncio.run(main())
```

```bash
python -m myapp.enqueue_batch
```

!!! note "Sub-job enqueue is transactional"
    Child jobs added through `ctx.jobs.enqueue_batch()` join the parent's
    database transaction. If the parent raises, the child jobs roll back with
    it.

Batch enqueue has its own page: [Batches](../guides/jobs/batches.md) covers
`enqueue_batch_fast()`, failure policies, finalizers, and `wait_for_batch()`.

## Part 7: Run it on a schedule

Declare a cron schedule so the batch digest fires every day at 03:00 UTC. The
worker discovers and persists the declaration at startup.

```python
from taskq import cron


async def make_batch_payload() -> dict:
    from datetime import UTC, datetime

    return {
        "user_ids": ["u_001", "u_002", "u_003"],
        "target_date": datetime.now(UTC).date(),
    }


cron(
    "0 3 * * *",
    "compile_batch_digest",
    payload_factory="myapp.actors.make_batch_payload",
)
```

```bash
TASKQ_QUEUES=digests,email python -m myapp.worker
```

`cron()` registers the schedule at import time. At worker startup the bootstrap
creates the row in `cron_schedules`. That write is create-only and skips on
conflict by default; pass `definition_owner="code"` to converge definition
changes on every worker boot. The maintenance leader fires the job daily at
03:00 UTC.

| Parameter | Meaning |
| --- | --- |
| `expression` | Standard five-field cron expression |
| `actor` | The actor to enqueue: an `ActorRef` symbol or its registered name |
| `payload_factory` | Dotted path to a callable returning a `dict` or `BaseModel`, or a module-level callable itself (stored as its path) |
| `static_payload` | Fixed payload: a `BaseModel` matching a typed actor's model (stored in JSON mode) or a plain dict, mutually exclusive with `payload_factory` |
| `identity_key` | Key passed to `enqueue()` on every fire, which lets a cron fire deduplicate against an on-demand enqueue |

See [Cron Scheduling](../guides/cron.md) for timezones, DST handling, and
per-property schedules.

## Part 8: Report progress and handle cancellation

A batch digest can process thousands of users. Add a progress and cancellation
loop at the start of `compile_batch_digest`'s body, before the `items` list
comprehension.

```python no-exec - excerpt of a larger listing, does not stand alone
    total = len(payload.user_ids)

    for i, uid in enumerate(payload.user_ids):
        # Raises CancelledError when a cancel has been requested, so the job
        # lands in `cancelled`. Returning normally would mark it `succeeded`.
        ctx.check_cancelled()

        await ctx.progress(
            step=i + 1,
            percent=round((i + 1) / total * 100, 1),
            detail=f"Processing user {i + 1}/{total}",
        )
```

Cancel a running job from client code:

```python no-exec - continues the user-local module the guide is building
# myapp/cancel.py
import asyncio
from datetime import date

from taskq import TaskQ
from taskq.settings import TaskQSettings
from myapp.actors import compile_batch_digest, BatchDigestPayload


async def main() -> None:
    settings = TaskQSettings.load()
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        handle = await tq.enqueue(
            compile_batch_digest,
            BatchDigestPayload(
                user_ids=[f"u_{i:03d}" for i in range(1, 501)],
                target_date=date(2026, 7, 10),
            ),
        )
        # Wait on the job's own event stream instead of sleeping: the first
        # `running` state change means a worker has claimed it.
        async with asyncio.timeout(30.0):
            async for event in handle.progress_stream():
                if event.status == "running":
                    break
        result = await handle.cancel(reason="operator cancelled")
        print(f"cancellation_initiated={result.cancellation_initiated}")


asyncio.run(main())
```

```bash
python -m myapp.cancel
```

!!! note "Redis makes progress real time"
    `progress_stream()` is real time with the `[redis]` extra and
    `TASKQ_REDIS_URL`. Without Redis it falls back to 500 ms Postgres polling.

See [Progress](../guides/progress.md) and
[Cancellation](../guides/cancellation.md).

## Part 9: Test without a database

`InMemoryBackend` and `FakeClock` run the whole enqueue, dispatch, and execute
cycle in process. Register a stub, enqueue, drain, and assert.

```python no-exec - continues the user-local module the guide is building
# myapp/tests/digest_checks_test.py
from datetime import UTC, date, datetime

from taskq import FakeClock, JobsClient
from taskq.testing import InMemoryBackend
from myapp.actors import DigestPayload, DigestResult, compile_digest


async def test_compile_digest_returns_result() -> None:
    clock = FakeClock(start=datetime(2026, 7, 10, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    # Pass the ActorRef, not the bare name: the ref carries the declared
    # payload model, so the stub validates payloads against it. A bare name
    # falls back to the permissive PassthroughPayload and logs a warning.
    backend.register_stub(
        compile_digest,
        lambda p, ctx: {"user_id": p["user_id"], "notification_count": 3, "summary": "3 new"},
    )
    handle = await client.enqueue(
        compile_digest, DigestPayload(user_id="u_001", target_date=date(2026, 7, 10))
    )
    await backend.run_until_drained()
    result = await handle.wait()
    assert result.user_id == "u_001"
    assert result.notification_count == 3


async def test_compile_digest_deduplication() -> None:
    clock = FakeClock(start=datetime(2026, 7, 10, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    backend.register_stub(
        compile_digest,
        lambda p, ctx: {"user_id": p["user_id"], "notification_count": 0, "summary": ""},
    )
    identity = "u_001:2026-07-10"
    h1 = await client.enqueue(
        compile_digest,
        DigestPayload(user_id="u_001", target_date=date(2026, 7, 10)),
        identity_key=identity,
    )
    h2 = await client.enqueue(
        compile_digest,
        DigestPayload(user_id="u_001", target_date=date(2026, 7, 10)),
        identity_key=identity,
    )
    assert h1.was_existing is False
    assert h2.was_existing is True
    assert h2.job_id == h1.job_id


async def test_direct_invocation_no_queue() -> None:
    result = await compile_digest(DigestPayload(user_id="u_001", target_date=date(2026, 7, 10)))
    assert isinstance(result, DigestResult)
    assert result.user_id == "u_001"
```

```bash
uv run pytest myapp/tests/digest_checks_test.py -v
```

| Helper | Purpose |
| --- | --- |
| `InMemoryBackend` | An in-process backend that simulates the full enqueue, dispatch, and execute cycle |
| `FakeClock` | A deterministic clock; `advance()` and `move_to()` control time |
| `register_stub(actor, fn)` | Registers a `(payload, ctx) -> dict` handler that `run_until_drained()` executes |
| `run_until_drained()` | Drives the dispatch loop to completion, stepping through snoozes |

Pass the `ActorRef` rather than its name to `register_stub`, so the stub
validates payloads against the actor's declared model and inherits its retry
policy, hooks, and result TTL.

!!! note "Stubs receive the payload as a `dict`"
    The stub signature is `(payload: dict, ctx)`, where `ctx` carries `job_id`,
    `attempt`, `payload`, and `cancel_event`. To exercise the real handler body,
    call the `ActorRef` directly: `await compile_digest(payload)`.

See [Testing](../guides/testing.md) for the full toolkit.

## Summary

| Part | Pattern | API |
| --- | --- | --- |
| 1 | First actor | `@actor`, `TaskQ`, `tq.enqueue()` |
| 2 | Results and waiting | `handle.wait()`, `result_ttl`, `JobFailed` |
| 3 | Retries and errors | `RetryPolicy`, `non_retryable_exceptions`, `RetryAfter` |
| 4 | Deduplication | `unique_for`, `identity_key`, `was_existing` |
| 5 | Dependency injection | `ProviderRegistry`, `Scope.LOOP`, `worker_main(di_registry=...)` |
| 6 | Batch fan-out | `EnqueueItem`, `ctx.jobs.enqueue_batch()` |
| 7 | Cron scheduling | `cron()`, `payload_factory` |
| 8 | Progress and cancellation | `ctx.progress()`, `ctx.check_cancelled()`, `handle.cancel()` |
| 9 | Testing | `InMemoryBackend`, `FakeClock`, `register_stub`, `run_until_drained` |

To watch these same patterns through a real worker's logs on real containers,
run the fleet demo:

```bash
uv run python -m examples.fleet_demo.run_demo
```

`examples/actors/` groups a smaller set of runnable demos by feature, with one
module per domain and a docstring describing what to look for.
