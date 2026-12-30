# Testing

TaskQ ships `taskq.testing`, a package of deterministic fakes, pytest fixtures, OTel
helpers, chaos wrappers, and assertion utilities. Unit tests run against
`InMemoryBackend` with a `FakeClock`, so there is no Postgres, no Redis, and no sleeping.
Integration tests use `testcontainers` to start real Postgres and Redis containers; the
Postgres image defaults to `postgres:18-alpine` and can be changed per run with
`TASKQ_TEST_PG_IMAGE`.

Every symbol in `taskq.testing` lives outside the production import path, so application
code never pulls in test-only helpers.

## Choosing a tier

| Tier | Use it for | Stack | Per-test cost |
|---|---|---|---|
| **Unit** | Actor logic, payload validation, retry and snooze decisions, cancellation, rate-limit arithmetic, anything the in-memory backend models | `InMemoryBackend(clock=FakeClock(...))` with `JobsClient` or `actor_runner`; stubs registered with `register_stub` | Milliseconds; a 100-test module finishes well under a second |
| **Fast Postgres integration** | SQL the in-memory mirror cannot prove: migrations, transactions, constraint and CRUD conflicts, sweeps, archive and prune, workflow rows | `testcontainers` Postgres with a session-sealed template database cloned per module, `reset_schema` per test, optionally a real Redis container | About 4 s for a session's first test, then 50 to 150 ms per test |
| **End-to-end** | The worker's own loop: bootstrap, dispatch to terminal write, heartbeat and lease, ready signalling, graceful shutdown | The fast Postgres stack plus `worker_main_async(..., ready_event=...)` and a real broker | The fast Postgres cost plus a sub-second worker boot and about 0.5 s per job |

Start at the unit tier and move down only when the behavior you are proving lives in a
component the faster tier replaces with a fake. SQL semantics are the usual reason, and
the worker loop is the next. Do not push an integration risk (queries, serialization,
wiring) into a unit test by mocking the database: that is the one thing the faster tier
cannot prove.

Latency figures are wall-clock observations on a current developer laptop with images
already pulled. Treat them as orders of magnitude. The dominant cost at every container
tier is the first fixture in the session, which is why the recipes below seal one
template per session and clone it rather than migrating per module.

## Unit testing with `InMemoryBackend`

`InMemoryBackend` is a single-threaded, in-memory implementation of the `Backend`
protocol. It simulates the whole enqueue to dispatch to execute to terminal-write cycle,
including `unique_for` dedup, singleton enforcement, `max_pending` backpressure,
retry and snooze transitions, cancellation, sweeps, schedule CRUD, and archive and
expiry simulation.

```python
from datetime import UTC, datetime

from taskq import FakeClock
from taskq.testing import InMemoryBackend

clock = FakeClock(start=datetime.now(UTC))
backend = InMemoryBackend(clock=clock)
```

Two instances in one process are fully isolated; state is per instance, never
module-level. The backend is single-threaded by contract: do not share one across threads
or event loops.

### Registering actor stubs

`run_until_drained` executes jobs by calling registered **stubs**, not the real actor
handlers. A stub receives `(payload: dict, ctx)` and returns a result dict or raises a
control-flow exception.

```python
from datetime import UTC, datetime

import pytest
from pydantic import BaseModel

from taskq import FakeClock, actor
from taskq.client import JobsClient
from taskq.testing import InMemoryBackend


class MyPayload(BaseModel):
    value: int


class MyResult(BaseModel):
    doubled: int


@actor
async def double_value(payload: MyPayload) -> MyResult:
    return MyResult(doubled=payload.value * 2)


async def test_double_value() -> None:
    clock = FakeClock(start=datetime.now(UTC))
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)

    # The stub receives payload as a dict and ctx as a minimal duck-typed
    # object with job_id, attempt, payload, and cancel_event.
    backend.register_stub(
        double_value,
        lambda payload, ctx: {"doubled": payload["value"] * 2},
    )

    handle = await client.enqueue(double_value, MyPayload(value=21))
    await backend.run_until_drained()
    result = await handle.wait()
    assert result.doubled == 42
```

Pass the `ActorRef` itself rather than its name so the runner can see the actor's declared
contract: when `payload_type` is omitted it is resolved from the ref, and
`run_until_drained` validates every payload against the real model before invoking the
stub, exactly as a production worker does. A payload the model rejects fails the job
in-memory, so a payload-schema change cannot pass the suite by accident.

A bare name (`register_stub("double_value", ...)`) carries no declared model. The runner
falls back to the permissive `PassthroughPayload` (`extra="allow"`) and emits a
`StubPayloadTypeWarning`, because that default accepts payload structures the real model
would reject. Pass `payload_type=MyPayload` explicitly, or `payload_type=PassthroughPayload`
to opt in deliberately and silence the warning.

#### Inheriting the actor's execution policy

A stub registered from an `ActorRef` also inherits the actor's execution policy, so the
in-memory run classifies failures and fires lifecycle hooks as production would. Each
argument inherits the ref's declared value when omitted and can be overridden on its own:

| Argument | Inherited from | Override |
|---|---|---|
| `retry` | The actor's `retry=` | A `RetryPolicy` replaces the backoff curve; `None` inherits. |
| `non_retryable_exceptions` | The actor's declaration | An explicit tuple replaces it; `()` clears it. |
| `retry_classifier` | The actor's hook | A hook replaces it; `None` disables it. |
| `on_retry_exhausted`, `on_success`, `on_cancel` | The actor's hooks | A hook replaces one; `None` disables it. |
| `on_retry_exhausted_timeout`, `on_success_timeout`, `on_cancel_timeout` | The actor's timeouts | A float overrides one. |
| `result_ttl` | The actor's `result_ttl=` | A timedelta replaces the worker-side fallback; `None` suppresses it. |

A bare actor name inherits nothing and keeps the historical stub defaults: a zero-jitter
retry curve, no non-retryable exceptions, no hooks, 3-second hook timeouts, and no
`result_ttl` fallback.

The attempt budget and retry kind belong to the job row, stamped at enqueue, so
`register_stub(retry=...)` never moves them: an actor declaring `max_attempts=5` keeps
that budget however its stub is registered. Only the curve and the classification inputs
come from the registration. An `@actor` with no `retry=` declares the `RetryPolicy`
defaults, `jitter=0.2` included, so pass `RetryPolicy(jitter=0.0, ...)` when a test needs
deterministic backoff.

`result_ttl` fills only the worker-side part of the terminal write's resolution, the role
`@actor(result_ttl=...)` plays in production. At completion `result_expires_at` resolves
in three steps, first non-NULL value wins:

1. a non-NULL stored `actor_config.result_ttl`,
2. the worker-side literal, which is the stub's `result_ttl` under `run_until_drained`,
3. the value stamped at enqueue time.

On a fresh backend with no stored `actor_config` row, the first `register_stub(ref, ...)`
also seeds that row from `ref.result_ttl`, so a declared non-`None` value takes precedence
over a stub-level fallback. `register_stub` never rewrites an existing row; to change the
stored TTL, derive a variant with `my_actor.with_options(result_ttl=...)` or pre-register
the row with `register_actor_configs([ActorConfig(...)])` (`register_actor_config` has no
`result_ttl` parameter). Re-registering a stub replaces the actor's stub and its whole
policy, so no earlier override leaks into a later registration.

### Direct invocation (no queue)

For actors with no DI dependencies, call the `ActorRef` directly and bypass the queue:

```python no-exec - fragment, names bound by an earlier fence
async def test_actor_direct() -> None:
    result = await double_value(MyPayload(value=21))
    assert result.doubled == 42
```

This runs the real handler in-process and is the simplest option when you do not need to
test enqueue or dispatch behavior. See
[Actors: direct invocation](actors.md#direct-invocation-__call__).

### Actor-config registration

With `JobsClient` and `InMemoryBackend`, register actor configs so the backend knows each
actor's routing, capacity, retry, result-expiry, and metadata configuration, the
in-memory mirror of `actor_config`. If you already have `@actor` references, pass them
directly:

```python no-exec - fragment, names bound by an earlier fence
backend = InMemoryBackend(clock=clock)
backend.register_actor(double_value)
# or register an iterable of ActorRefs at once:
backend.register_actors([double_value])
```

`register_actor` and `register_actors` store the full configuration projected from each
`ActorRef`, including `queue`, `max_concurrent`, `max_pending`, the retry policy,
`result_ttl`, `capacity_owner`, and JSONB-materialized `metadata`. Re-registering an actor
overwrites its stored configuration (last write wins). Execution stubs stay separate:
install them with `register_stub`, which inherits the ref's execution policy, while the
stored row keeps precedence over the stub's `result_ttl` fallback. Stored retry fields do
not drive `run_until_drained()` backoff; the stub registration supplies that policy.

You can also register individual names or override fields:

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.pg import DEFAULT_ACTORS

backend = InMemoryBackend(clock=clock)
for actor in DEFAULT_ACTORS:
    backend.register_actor_config(actor=actor)
```

The `memory_jobs` fixture below does this for you.

### Archive and expiry simulation

`InMemoryBackend` exposes synchronous archive and expiry methods that mirror the
maintenance leader's prune and archive-expiry sweeps:

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta

result = backend.archive_terminal_jobs(
    retention=timedelta(days=30),
    archive_retention=timedelta(days=365),
)
expired = backend.expire_archived_jobs()
archived_row = await backend.get_archived(job_id)
```

### Queue retirement and override retargeting

`InMemoryBackend` mirrors the PostgreSQL retirement and override seams for
behavioral tests. Set a queue retiring with `await backend.set_queue_retiring(name,
True)`, read blockers with `await backend.queue_retirement_status(queue)` or
`await backend.queue_retirement_statuses(queues)`, and retarget or clear durable
overrides with `await backend.retarget_queue_overrides(...)`. They return the same
`QueueRetirementStatus` and `OverrideRetargetResult` value types from
`taskq.queue_retirement` as the PostgreSQL operator reads, with the same cap and
validation rules, and the backend fence refuses placements into a retiring queue
with `QueueRetiringError`.

### Typing the injected client

Annotate a service's client parameter as `TaskQClient`, the structural protocol satisfied
by both `TaskQ` and `JobsClient`, so one service takes the in-memory client in unit tests
and the production facade unchanged:

```python
from datetime import UTC, datetime

from taskq import FakeClock, JobFilter, JobPage, TaskQClient
from taskq.client import JobsClient
from taskq.testing import InMemoryBackend


async def pending_jobs(client: TaskQClient) -> JobPage:
    return await client.list(JobFilter(status="pending"))


clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
client: TaskQClient = JobsClient(InMemoryBackend(clock=clock))
page = await pending_jobs(client)
assert page.jobs == []
```

`TaskQClient` covers enqueue, batch, schedule, dead-letter, and operational read
operations plus `redis_configured` and `ping_redis`. Lifecycle and backend-specific
escape hatches (`open()`, `pg_pool`, `stream()`) are excluded. Each included operation
keeps its backend contract: `list_workers()` raises `NotImplementedError` on
`InMemoryBackend`, which has no worker registry. See the
[Clients guide](jobs-clients.md#the-taskqclient-injection-type).

## FakeClock

`FakeClock` is a deterministic clock for tests. Its canonical home is `taskq.clock`, a
production module that imports nothing from `taskq.testing`, so `import taskq` never pulls
in the test-double backend. `taskq.testing.clock` re-exports it for backcompat, and all
four import paths resolve to the same class:

```python
from datetime import UTC, datetime, timedelta

from taskq import FakeClock

clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))

clock.advance(timedelta(seconds=1))  # move forward 1s
clock.move_to(datetime(2025, 1, 2, tzinfo=UTC))  # jump to an instant
clock.now()  # → datetime(2025, 1, 2, tzinfo=UTC)
clock.monotonic()  # → elapsed seconds since an internal epoch (always non-zero)
```

`advance(delta)` adds to the clock and `move_to(when)` sets an absolute instant. Backward
steps are safe; elapsed-time guards clamp to zero. `monotonic()` returns elapsed seconds
from a fixed epoch, so duration guards see a plausible non-zero start.

### Where the clock reaches each surface

The clock is not a global. Each surface takes one explicitly, and one surface has none:

| Surface | How the clock reaches it | Notes |
|---|---|---|
| `InMemoryBackend` | `InMemoryBackend(clock=clock)` | Required constructor argument; timestamps, backoff, grace periods, and drain auto-advance read it. |
| `JobsClient` | `JobsClient(backend, clock=clock)` | Defaults to `SystemClock()`. Stamps client-created batch rows and serves as the schedule-seeding fallback; it does not forward its clock to backend construction or calls. |
| `TokenBucket` / `SlidingWindow` (memory) | `await bucket.acquire(clock=clock)` | Per call, not constructor. Admission state is retained across calls. |
| `ConcurrencyReservation` (memory) | `ConcurrencyReservation(name, slots, lease, clock=clock)` | A constructor clock selects the in-memory slot table; lease expiry follows it. |
| `RateLimitRegistry` | `registry.acquire(name, ..., clock=clock)` | Forwards the one clock to every primitive the call composes. |
| A real worker | `di.register_value(Clock, Scope.PROCESS, clock)` | The worker reads `Clock` from `ProcessScope`. Any other scope is refused at bootstrap. |
| PostgreSQL SQL | None; the database's own clock | `clock_timestamp()` and `statement_timestamp()` decide row times. `TaskQ(...)` takes no `clock=`. Use `pg_now(conn)` for cutoffs compared against SQL-written rows. |

Leading a worker with a fake clock is a DI registration, not a settings key. See
[Advanced testing](testing/advanced-testing.md#fake-clocks-and-the-worker).

`FakeClock` satisfies the `Clock` protocol (`now()` and `monotonic()`), so it is accepted
anywhere `taskq.backend.clock.Clock` is. The PostgreSQL boundary is hard: rows are stamped
and compared by the server, so a Python-side fake cannot move them. Write the timestamps
you need into the rows (the `make_job_row` and `make_enqueue_args` builders accept them),
or assert against `pg_now(conn)` instead of `datetime.now(UTC)`.

## `run_until_drained`

`backend.run_until_drained()` drives the dispatch-then-execute loop to completion:

1. Promotes `scheduled` to `pending`.
2. Dispatches the next highest-priority job (`dispatch_batch` with `limit=1`).
3. If nothing is dispatchable but future jobs exist, advances the `FakeClock` to the
   earliest `scheduled_at` and continues.
4. Delegates per-job execution to `consume_one_job`, which handles `Snooze`,
   `RetryAfter`, `ReservationUnavailable`, generic exceptions, cancellation, and success.
5. Stops when no jobs are pending, running, or scheduled.

```python no-exec - fragment, names bound by an earlier fence
await backend.run_until_drained()
```

!!! note "Stubs are required"
    `run_until_drained` raises `RuntimeError` when it dispatches a job whose actor has no
    registered stub, and when the drain would otherwise end beside work that can never be
    dispatched: a scheduled job whose actor has no stub or actor config gets zero dispatch
    capacity, so without the raise the job would sit `pending` forever while the drain
    reported success. The raise only detects; it never rewrites the row.

With a `FakeClock` the loop auto-advances through snoozes and scheduled jobs, so one call
drains the entire queue. With a real clock it returns instead of advancing;
`run_until_drained` is for tests.

The drain accepts one opt-in keyword, `cancel_polling`:

```python no-exec - fragment, names bound by an earlier fence
await backend.run_until_drained(cancel_polling=True)
```

See [Testing cancellation](#testing-cancellation).

!!! note "Batch-policy simulation"
    `run_until_drained` calls `apply_batch_terminal_outcome` after each terminal write, so
    abort and completion semantics are tested exactly as in production. A batch enqueued
    with `failure_policy=AbortBatchAfter(...)` has its consecutive-failure counter
    incremented, the threshold checked, and remaining jobs cancelled on abort, all without
    Postgres.

## Testing cancellation

Cooperative cancellation is a one-liner under the in-memory runner: register the job's
cancel event, opt the drain into cancel polling, and cancel mid-drain. With
`cancel_polling=True` the drain drives `backend.tick_cancel_polling()` itself, both
between dispatch iterations and, while an attempt is in flight, from a concurrent ticker
task. The poller observes the request while the actor runs, fires the registered event,
the actor exits through its cancellation check, and the job ends `cancelled`.

```python
import asyncio
from datetime import UTC, datetime

from taskq import FakeClock
from taskq.testing import (
    EmptyPayload,
    InMemoryBackend,
    JobContext,
    make_enqueue_args,
    wait_for_job_status,
)


async def test_cancel_mid_drain() -> None:
    clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)

    async def victim_stub(payload: dict[str, object], ctx: JobContext[EmptyPayload]) -> None:
        await ctx.cancel_event.wait()  # park until the poller fires it
        ctx.check_cancelled()  # documented cooperative exit

    # Approximating the actor by name: pass its payload model explicitly so the
    # runner still validates payloads against the real schema.
    backend.register_stub("victim", victim_stub, payload_type=EmptyPayload)

    args = make_enqueue_args(actor="victim", payload={}, scheduled_at=clock.now())
    backend.register_cancel_event(args.id, asyncio.Event())
    await backend.enqueue(args)

    drain = asyncio.create_task(backend.run_until_drained(cancel_polling=True))

    # Cancel mid-drain: wait until the running row is visible, then request
    # the cancel the same way JobsClient.cancel() does.
    await wait_for_job_status(backend, args.id, "running")
    await backend.write_cancel_request(args.id, None)

    await drain
    row = await backend.get(args.id)
    assert row.status == "cancelled"
```

Without the flag the drain never ticks cancel polling; tests that want manual control call
`backend.write_cancel_request()` and `backend.tick_cancel_polling()` by hand, advancing
the `FakeClock` between ticks to drive escalation.

### Asserting on progress

The stub context records every `await ctx.progress(...)` call on
`ctx.progress_reports`, the in-memory progress assertion surface: one dict per call,
`{"seq": 1, "step": ..., "percent": ..., "detail": ..., "data": ...}` with a strictly
monotone `seq`. Production publishes to Redis and Postgres; the runner records, so a test
asserts on the list.

```python
def progress_actor(payload, ctx):
    ...
    reports = ctx.progress_reports
    assert reports[0]["seq"] == 1
```

The stub context also wires the production sub-job and logging surfaces:
`await ctx.jobs.enqueue(actor_ref, payload)` enqueues a real row the same drain
dispatches, and `ctx.log` is a structlog logger bound with the job scope (`job_id`,
`actor`, `queue`, `attempt`). `await ctx.for_each(items, fn)` is the same loop production
contexts use, so a test asserts on real per-item fault isolation (`ItemOutcomes`) without a
database.

## Pytest fixtures

Async tests and fixtures need pytest-asyncio, with loop scopes that match what the
fixtures assume:

```ini
# pyproject.toml
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "module"
asyncio_default_test_loop_scope = "module"
```

Fixtures live in `taskq.testing.fixtures`; import them into your `conftest.py` or straight
into a test module. They are not re-exported from `taskq.testing.__init__`, to avoid
importing `pytest` and `asyncpg` at the top level.

### Unit-test fixtures (no containers)

| Fixture | Scope | Yields | Notes |
|---|---|---|---|
| `memory_jobs` | function | `InMemoryBackend` | Fresh backend with a `FakeClock` at `2025-01-01 UTC`. Default actors pre-registered. |
| `actor_runner` | function | `ActorRunnerCallable` | Builds a synthetic `JobContext` and invokes the handler, omitting `ctx` when the handler or `ActorRef` declares none. Forwards declared `**deps` as DI kwargs. |

```python no-exec - fragment, names bound by an earlier fence
async def test_with_memory_jobs(memory_jobs: InMemoryBackend) -> None:
    # the ActorRef, not a bare name
    memory_jobs.register_stub(my_actor, lambda p, ctx: {"ok": True})
    ...
```

Passing the `ActorRef` lets the runner resolve the declared payload model, so every
payload is validated against the real schema before the stub runs. Registering by bare
name cannot: the runner falls back to `PassthroughPayload` and emits a
`StubPayloadTypeWarning`. Register by name only when you pass `payload_type=`
explicitly.

### The `actor_runner` recipe

`actor_runner` builds the synthetic context and calls the handler directly, so it needs no
backend drain and no containers. It mirrors production dispatch in the three decisions a
handler can depend on: whether `ctx` is passed at all (the handler's signature or the
`ActorRef`'s `wants_ctx`), which DI parameters are injected (only those the handler
declares, drawn from the `**deps` you pass and also exposed as `ctx.deps`), and which job
state the context reports (`job_id`, `attempt`, `snooze_count`, `parent_id`,
`root_job_id`, `cancel_event`).

A complete module, extracted and run as an isolated downstream project so the recipe is
verified exactly as published:

```python no-exec - complete test module; extracted and run as an isolated downstream project
from __future__ import annotations

import asyncio

from pydantic import BaseModel

from taskq import JobContext as ProductionJobContext
from taskq import actor, new_uuid
from taskq.testing import JobContext
from taskq.testing.fixtures import (  # noqa: F401  # pytest fixtures
    ActorRunnerCallable,
    actor_runner,
    memory_jobs,
)


class ChargePayload(BaseModel):
    order_id: str


class HttpClient:
    """Any collaborator an actor declares; the fixture injects it by name."""

    async def post(self, path: str) -> str:
        return f"receipt:{path}"


@actor(name="charge_order")
async def charge_order(
    payload: ChargePayload,
    # The decorator recognises the production context class as the ctx
    # parameter; the fixture passes its subclass, so this annotation is what a
    # real worker sees and it accepts the test context unchanged.
    ctx: ProductionJobContext[ChargePayload],
    http_client: HttpClient,
) -> str:
    return await http_client.post(payload.order_id)


async def test_the_context_reports_the_simulated_job(
    actor_runner: ActorRunnerCallable,
    memory_jobs,
) -> None:
    observed: dict[str, object] = {}

    async def handler(payload: ChargePayload, ctx: JobContext[ChargePayload]) -> None:
        observed["job_id"] = ctx.job_id
        observed["attempt"] = ctx.attempt
        observed["parent_id"] = ctx.parent_id
        observed["root_job_id"] = ctx.root_job_id

    job_id, parent_id, root_id = new_uuid(), new_uuid(), new_uuid()
    await actor_runner(
        handler,
        ChargePayload(order_id="ord-1"),
        backend=memory_jobs,
        job_id=job_id,
        attempt=2,
        parent_id=parent_id,
        root_job_id=root_id,
    )

    assert observed == {
        "job_id": job_id,
        "attempt": 2,
        "parent_id": parent_id,
        "root_job_id": root_id,
    }


async def test_a_prefired_cancel_event_is_visible(
    actor_runner: ActorRunnerCallable,
    memory_jobs,
) -> None:
    cancel_event = asyncio.Event()
    cancel_event.set()
    observed: list[bool] = []

    async def handler(payload: ChargePayload, ctx: JobContext[ChargePayload]) -> None:
        observed.append(ctx.cancellation_requested)

    await actor_runner(
        handler,
        ChargePayload(order_id="ord-1"),
        backend=memory_jobs,
        cancel_event=cancel_event,
    )

    assert observed == [True]


async def test_declared_dependencies_are_injected(
    actor_runner: ActorRunnerCallable,
    memory_jobs,
) -> None:
    http_client = HttpClient()

    result = await actor_runner(
        charge_order,
        ChargePayload(order_id="/charges/7"),
        backend=memory_jobs,
        http_client=http_client,
    )

    assert result == "receipt:/charges/7"


async def test_the_testing_context_is_a_production_context(
    actor_runner: ActorRunnerCallable,
    memory_jobs,
) -> None:
    observed: list[ProductionJobContext[ChargePayload]] = []

    async def handler(payload: ChargePayload, ctx: ProductionJobContext[ChargePayload]) -> None:
        observed.append(ctx)

    await actor_runner(handler, ChargePayload(order_id="ord-1"), backend=memory_jobs)

    # A handler typed against the production class accepts the fixture's
    # context unchanged (the testing class is a subclass), so the same handler
    # body runs under a worker and under the fixture without a cast.
    assert isinstance(observed[0], JobContext)
```

The annotations line up in both directions: `taskq.testing.JobContext` subclasses
`taskq.context.JobContext`, so a handler annotated with the production class accepts what
the fixture passes under strict `pyright` and `ty`, and a handler annotated with the
testing class gets the extra assertion surface (`deps`, `progress_reports`,
`abort_requested`, `children_root_job_id`) without a cast.

### Direct actor unit tests with `make_job_context()`

When the test makes the call itself (a parametrised body, a shared helper, a handler the
fixture does not mirror), build the same context with `make_job_context`:

```python
from datetime import UTC, datetime

from pydantic import BaseModel

from taskq.testing import FakeClock, InMemoryBackend, make_job_context
from taskq.testing.jobs import enqueue_and_dispatch_memory


class ChargePayload(BaseModel):
    order_id: str


memory_jobs = InMemoryBackend(clock=FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC)))
memory_jobs.register_actor_config(actor="test_actor")
job_id, _ = await enqueue_and_dispatch_memory(memory_jobs)
ctx = make_job_context(ChargePayload(order_id="ord-1"), backend=memory_jobs, job_id=job_id)

assert await memory_jobs.write_cancel_request(ctx.job_id, reason="operator requested") is True
await memory_jobs.tick_cancel_polling()

assert ctx.cancellation_requested is True
```

The factory derives what a dispatch would supply: a job id, a cancel event, a job-scoped
logger, the sub-job enqueuer, and the lineage. Passing `backend=` also adopts that
backend's worker identity as `ctx.worker_id` and registers the cancel event, so when
`job_id` names a running row the cancel-poll simulation reaches the context. Omitting
`backend=` leaves the factory with an in-memory backend of its own, and
`await ctx.jobs.enqueue(...)` still writes a real row through it. `parent_id` and
`root_job_id` resolve through production `resolve_job_lineage`.

Because `make_job_context()` leaves ambient `parent_tags()` contextvars untouched, wrap a
direct call whose actor body enqueues sub-jobs:

```python no-exec - fragment, names bound by an earlier fence
from taskq import parent_tags

with parent_tags((), job_id=ctx.job_id, root_job_id=ctx.children_root_job_id):
    ...
```

`parent_tags` is importable from `taskq` or `taskq.client`.

## The DI test harness

`di_test_harness` boots the `PROCESS` to `THREAD` to `LOOP` scope chain a worker uses and
hands back a resolver, so a test can call a DI-wired actor without a database or worker
process. The full walkthrough, including scope semantics, validation, and teardown order,
is in
[Advanced testing: the DI test harness](testing/advanced-testing.md#the-di-test-harness).

```python no-exec - not executed: fragment, names bound by an earlier fence
from taskq.testing import di_test_harness

async with di_test_harness(registry, actors=[my_actor]) as di:
    kwargs = await di.resolve(my_actor)
    await my_actor(payload, **kwargs)
```

The harness resolves dependencies; it does not dispatch jobs. For that, register a stub
and drain the in-memory backend, or claim a real row with `enqueue_and_dispatch_pg`.

## Isolating logging state

TaskQ's logging bootstrap is process-global: `setup_logging()` arms the
`ProcessorFormatter` root handler, the configured flag, and the shared events level, while
`install_events_level_filter()` mutates the active structlog processor list.
`taskq.testing.logging.isolated_logging_state()` (also re-exported from `taskq.testing`)
runs a block against a clean sandbox and restores the host's exact pre-entry state on
exit, by return, by exception, and across nested blocks.

Inside the block the sandbox starts from structlog's defaults: no bound contextvars, no
TaskQ handler on the root logger (a `caplog` handler stays, because it is the test's own
capture surface), `is_logging_configured()` false, the events level `"info"`, and the
`"taskq"` logger level `NOTSET`.

```python
from taskq.obs import get_events_level, is_logging_configured, setup_logging
from taskq.testing import isolated_logging_state

setup_logging(level="WARNING", events_level="warning")

with isolated_logging_state():
    # A clean sandbox: nothing of the host's configuration is active.
    assert not is_logging_configured()
    setup_logging(level="DEBUG", events_level="off")

# The host's exact state is back, flags included.
assert is_logging_configured()
assert get_events_level() == "warning"
```

It imports no `pytest`, database driver, broker, or OTel SDK, so the sandbox is usable from
the lightest unit test. The sandbox is process-global: do not enter it concurrently from
threads or async tasks. The `_logging_configured_guard` autouse fixture in
`taskq.testing.otel` delegates its reset and lazy-proxy sweep to the same helpers.

## Assertions

`taskq.testing.assertions` provides behavioral assertions over observable state (job rows,
events, spans) rather than implementation details.

### Job-status assertions

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.assertions import (
    assert_job_status,
    assert_job_terminal,
    assert_attempt,
    wait_for_job_status,
)

# Assert a row has the expected status and optional fields.
# Returns the row (non-None) for chained access.
row = assert_job_status(row, "failed", error_class="ValueError", attempt=2, finished=True)

# Assert a terminal status with finished_at set.
assert_job_terminal(row, "succeeded")

# Assert on the attempt row at a given index.
assert_attempt(attempts, 0, outcome="succeeded", attempt_num=1)

# Poll backend.get until the job reaches a status (with timeout).
row = await wait_for_job_status(backend, job_id, "succeeded", timeout=2.0)
```

### Event assertions

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.assertions import (
    assert_has_event,
    assert_transition_sequence,
    parse_detail,
)

# Find at least one event matching kind and optional state filters.
assert_has_event(events, "state_change", from_state="running", to_state="succeeded")

# Assert the (from_state, to_state) sequence from state_change events matches.
# The sequence holds the transitions of record only: claims and promotion are
# scheduler bookkeeping and write no event rows, so a plain run to success is
# exactly its terminal transition.
assert_transition_sequence(
    events,
    expected=[("running", "succeeded")],
)
```

### OTel span assertions

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.assertions import assert_has_span, assert_has_otel_event

# Find a span by name; assert kind/status if provided.
span = assert_has_span(exporter, "process my_actor", kind=trace.SpanKind.CONSUMER)

# Find an OTel event by span and event name; assert state attributes.
assert_has_otel_event(
    exporter,
    "process my_actor",
    "lifecycle.running",
    from_state="pending",
    to_state="running",
)
```

### Async and Postgres helpers

| Helper | Description |
|---|---|
| `wait_for(event, timeout=2.0)` | Wait for an `asyncio.Event` with test-failure semantics on timeout. |
| `wait_for_condition(condition, *, description, timeout=5.0, poll_interval=0.01)` | Poll a synchronous or async predicate until true; on timeout it fails naming what never became true. |
| `wait_for_job_status(backend, job_id, status, *, timeout=2.0, poll_interval=0.05)` | Poll a backend until the row reaches a status, and return the row. |
| `wait_for_leader(deps, timeout=5.0)` | Wait for the leader event on `WorkerDeps`. |
| `pg_now(conn)` | Postgres `clock_timestamp()`: use it instead of `datetime.now(UTC)` for cutoffs compared against SQL-written rows. |
| `plain_cli_output(output)` | Strip ANSI escapes and collapse whitespace for stable CLI assertions. |

Never poll with `asyncio.sleep(...)` in a test: a fixed nap is either slower than needed
or, on a loaded runner, shorter than the work. Both wait helpers poll on a monotonic
deadline and fail with a message naming the observable, so a timeout says what never
happened. Each wait runs inside one `asyncio.timeout_at` deadline, so a hung predicate
fails the test instead of hanging it. A `TimeoutError` the predicate raised itself
propagates unchanged, and external cancellation still arrives as `CancelledError`.
`timeout` and `poll_interval` are validated up front: zero, negative, `NaN`, `inf`, and
booleans raise `ValueError` before any polling.

```python
import asyncio

from taskq.testing import plain_cli_output, wait_for_condition


async def test_cli_reports_ready() -> None:
    printed: list[str] = []

    async def print_banner() -> None:
        printed.append("\x1b[32mready\x1b[0m")

    task = asyncio.create_task(print_banner())
    await wait_for_condition(lambda: bool(printed), description="the CLI printed its banner")
    await task

    assert plain_cli_output(printed[0]) == "ready"
```

## Job-row builders

`make_job_row` builds a `JobRow` with sensible defaults for unit tests that call consumer
or backend code directly:

```python
from datetime import UTC, datetime
from uuid import UUID

from taskq.testing.jobs import make_job_row

worker_id = UUID("11111111-2222-3333-4444-555555555555")

# Pin the id (accepts a plain UUID or a JobId) instead of a fresh UUIDv7.
pinned = make_job_row(job_id=UUID("0195cb60-7a52-7cc0-9e5a-3b0d1c4f2a11"))

# A running row with no worker lock: pass None explicitly, because omitting
# locked_by_worker derives the lock from the status (the module's worker id
# when status="running", None otherwise). An explicit UUID pins any status.
unlocked_running = make_job_row(status="running", locked_by_worker=None)
pinned_lock = make_job_row(status="pending", locked_by_worker=worker_id)

# Seed the heartbeat timestamp (None by default).
heartbeating = make_job_row(status="running", last_heartbeat_at=datetime(2026, 6, 1, tzinfo=UTC))
```

`make_enqueue_args` is its counterpart for code that takes `EnqueueArgs` directly:

```python
from datetime import UTC, datetime

from taskq.testing import make_enqueue_args

args = make_enqueue_args(
    actor="reporting_actor",
    payload={"report": "daily"},
    max_attempts=5,
    scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
)

# The builder minted the id; register a cancel event or assert on the row
# using this value rather than minting one separately.
job_id = args.id
assert job_id is not None
```

Both are plain constructors: pass every field the assertion depends on and let the
defaults cover the rest. They exist so a schema change is a one-line update in the builder
rather than an edit in every test.

## Property-based testing

TaskQ uses [Hypothesis](https://hypothesis.readthedocs.io/) for invariant testing.
Property tests run against `InMemoryBackend` with a `FakeClock`: Hypothesis controls
backend lifecycle, and Postgres requires testcontainers so it cannot be reset between
examples. The pattern is to build a strategy of operations, drive the backend, and assert
a deterministic invariant for every generated input.

A complete example: the snooze outcome is deterministic for any `(delay,
schedule_to_close)` pair. A snooze fails exactly when the new `scheduled_at` would pass
`schedule_to_close`, and schedules otherwise. This fence is extracted and executed as a
downstream pytest module.

```python
from datetime import UTC, datetime, timedelta

from hypothesis import assume, given, settings
from hypothesis import strategies as st

from taskq import FakeClock, new_uuid
from taskq.testing import InMemoryBackend, make_enqueue_args

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LOCK_LEASE = timedelta(seconds=60)


@settings(max_examples=200, deadline=None)
@given(
    delay_seconds=st.floats(
        min_value=1,
        max_value=3600,
        allow_nan=False,
        allow_infinity=False,
    ),
    deadline_offset=st.one_of(
        st.none(),
        st.floats(
            min_value=0,
            max_value=7200,
            allow_nan=False,
            allow_infinity=False,
        ),
    ),
)
async def test_snooze_deterministic_outcome(
    delay_seconds: float,
    deadline_offset: float | None,
) -> None:
    backend = InMemoryBackend(clock=FakeClock(_START))
    backend.register_actor_config(actor="test_actor")
    delay = timedelta(seconds=delay_seconds)
    schedule_to_close = (
        None if deadline_offset is None else _START + timedelta(seconds=deadline_offset)
    )

    # Use assume() to exclude the dead zone where the invariant is ambiguous.
    if schedule_to_close is not None:
        assume(schedule_to_close > _START)

    args = make_enqueue_args(
        actor="test_actor",
        payload={"key": "value"},
        max_attempts=5,
        scheduled_at=_START,
        schedule_to_close=schedule_to_close,
    )
    await backend.enqueue(args)

    wid = new_uuid()
    dispatched = await backend.dispatch_batch(wid, ["default"], limit=1, lock_lease=_LOCK_LEASE)
    assert len(dispatched) == 1
    row = dispatched[0]

    result = await backend.mark_snoozed(
        args.id,
        wid,
        delay,
        attempt=row.attempt,
        claim_epoch=row.claim_epoch,
    )
    deadline_exceeded = schedule_to_close is not None and _START + delay > schedule_to_close

    if deadline_exceeded:
        assert result == "failed"
    else:
        assert result == "scheduled"
```

Tips for TaskQ property tests:

- In a standalone or downstream suite, pass `deadline=None` on `@settings` as the
  recipe above does, or register a `deadline=None` profile in your own `conftest.py`.
  Hypothesis's built-in `default` profile enforces a 200ms per-example deadline
  locally, and a cold first example under parallel load can trip it. Inside TaskQ's
  own repository the root `conftest.py` re-registers the `default` profile with
  `deadline=None`, so writing `@settings(max_examples=200)` is enough there. That
  profile matches CI's deadline only and keeps local randomization and the local
  example database intact, unlike Hypothesis's built-in `ci` profile, which also
  derandomizes and disables the example database. Pass an explicit `deadline=` only
  for a property with a declared latency contract (a per-test setting always
  overrides the profile).
- Use `allow_nan=False, allow_infinity=False` on `st.floats` to avoid `timedelta` edge
  cases.
- Use `assume()` to exclude ranges where the invariant is ambiguous, such as the band
  between a snooze and a re-dispatch.
- Drive the backend directly (`enqueue`, `dispatch_batch`, `mark_*`) rather than through
  `JobsClient`, so strategies map to primitive values.
- `FakeClock` plus `backend.advance_clock_to()` makes time-dependent invariants
  deterministic.

## Fast Postgres integration tests

Integration tests start real containers. Mark them `@pytest.mark.integration` so unit-only
runs skip them:

```bash
# Run unit tests only (no containers)
uv run pytest -m "not integration"

# Run integration tests (boots containers)
uv run pytest -m integration
```

### Published integration fixtures

Import these from `taskq.testing.fixtures` into your own `conftest.py`:

| Fixture | Scope | Yields | Notes |
|---|---|---|---|
| `jobs_app` | function | `JobsApp(deps, backend)` | Drops, migrates, and seeds a per-test schema. |
| `module_pg_schema` | module | `ModulePgSchema` | Per-file schema (worker-qualified hashed name); migrates and seeds once. |
| `module_pg_pool` | module | `asyncpg.Pool` | Shared pool on the module schema. |
| `module_jobs_app` | module | `JobsApp` | Shared `WorkerDeps` and `PostgresBackend`. |
| `clean_pg_conn` | function | `asyncpg.Connection` | Runs `reset_schema(conn, schema)` before yielding. |
| `clean_jobs_app` | function | `JobsApp` | Truncate and re-seed, then open deps and backend. |
| `worker_with_running_job` | function | `(worker_id, job_id, conn)` | Pre-created worker and running job on `clean_pg_conn`. |
| `redis_container` | session | `RedisContainer` | Dragonfly v2.0.0 with `--dbnum 1024 --proactor_threads 2 --maxmemory 512mb`. |
| `killable_redis_container` | function | `RedisContainer` | A dedicated container per test for chaos tests. Never stop the session container. |
| `redis_url` | function | `str` | Per-test URL with a unique, never-reused logical DB (1 to 1023) allocated from a file-backed counter. |
| `module_redis_url` | module | `str` | Unique DB per module, flushed at setup and teardown. |
| `clean_redis_url` | function | `str` | `FLUSHDB` before each test. |
| `clean_redis_client` | function | `redis.asyncio.Redis` | Fresh async client on the module DB. |
| `backend_pair` | function | `Backend` | Parametrised `["memory", "pg"]`; the `pg` branch skips unless `@pytest.mark.integration` is set. |

`redis_url_for(container, db)` is a published helper, not a fixture, that builds a
`redis://host:port/{db}` URL for any container.

```python no-exec - fragment, names bound by an earlier fence
import pytest


@pytest.mark.integration
async def test_pg_backend(clean_jobs_app: JobsApp) -> None:
    backend = clean_jobs_app.backend
    ...
```

```python no-exec - fragment, names bound by an earlier fence
@pytest.mark.integration
async def test_real_redis(clean_redis_client) -> None:
    # clean_redis_client is a fresh redis.asyncio.Redis on a clean DB
    ...
```

`JobsApp` is a named tuple: access `jobs_app.deps` and `jobs_app.backend` rather than
unpacking.

### The per-test reset chain

The reset is three layers, each useful on its own; `clean_pg_conn` wraps the other two:

1. `truncate_schema(conn, schema)` truncates every TaskQ table with `TRUNCATE ... CASCADE`,
   resets triggers, and restores the workflow emit-intent rotation singleton.
   `schema_migrations` is left intact: the database stays migrated, just empty.
2. `reset_schema(conn, schema)` is `truncate_schema` plus `seed_actors(conn, schema)`,
   which re-inserts the default `actor_config` rows.
3. `clean_pg_conn` opens a connection on the module's cloned database, calls
   `reset_schema` once before your test, and closes at teardown.

Use `clean_pg_conn` unless you need one half: a suite that seeds its own actor set calls
`truncate_schema` and seeds exactly what it wants, and a suite that already holds a
connection calls `reset_schema` on it. Tables your own `extra_setup` added are not in
TaskQ's truncate list and remain yours to reset.

Do not hand-roll a truncate loop for the taskq tables: a hand-written list drifts the first
time a migration adds a table with a foreign key, and the failure is a stale row that turns
an `INSERT` into an `UPDATE` while every assertion still passes.

The PG fixtures request a `pg_dsn` fixture by name. It is part of the contract but is
deliberately not published, because how you provision Postgres is your call. To define
your own:

- **Name:** `pg_dsn`, yielding an asyncpg-friendly DSN string.
- **Scope:** `module` at minimum. A session-scoped DSN to a per-run cluster also works.
- **Exclusivity:** the cluster must belong to this test run. Schema names are stable
  across runs (worker-qualified hashes of module path or node id) and fixture setup is
  DROP-first, so two concurrent runs sharing one cluster drop each other's schemas.

The async fixtures use `pytest_asyncio.fixture` explicitly, so they work under both
`asyncio_mode = "auto"` and `"strict"`. Keep pytest-asyncio's default loop scopes at
`module`: asyncpg pools are bound to the loop that created them, so module-scoped fixtures
and the tests consuming them must share one loop per module.

TaskQ's own suite defines a few repo-private fixtures on top of these: `pg_container`
(session, `PostgresContainer` with `max_connections=1000`), `pg_dsn` (module, a per-module
database; modules using `module_pg_schema` get a clone of the invocation's sealed
template), `settings` (function, per-test environment through `monkeypatch` then
`TaskQSettings.load()`), and `pg_conn` (function, drops the schema before each test;
prefer `clean_pg_conn`).

### Fast integration-test settings

`make_integration_settings` builds `WorkerSettings` with short intervals for bounded test
timeouts: heartbeat 0.5 s, heartbeat command timeout 0.1 s, lock lease 3.0 s, grace 0.5 s.
Those defaults target fast in-process tests against tmpfs-backed Postgres. The schema name
defaults to a per-call unique `tq_<token>`, so concurrent callers on a shared database
cannot clobber each other; pass `schema_name=` for a deterministic name.

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.settings import make_integration_settings

settings = make_integration_settings(pg_dsn, schema_name="tq_test")
```

A containerised or disk-backed Postgres under a loaded runner needs more headroom: the
same six-round-trip tick can exceed a 0.1 s command budget on a healthy worker, and the
`(max_heartbeat_failures + 1)`-th consecutive timeout isolates it. When you build worker
environment dicts for that tier, set `TASKQ_HEARTBEAT_COMMAND_TIMEOUT` to at least `0.5`
alongside `TASKQ_LOCK_LEASE >= 8.0`, and validate the dict with
`WorkerSettings.load_from_dict(...)` so an incoherent override fails at fixture setup.

### The fast-integration composition

This is the complete stack: one Postgres container and one Redis container per xdist
worker, one sealed template per worker, one cloned database per module, a `reset_schema`
per test through `clean_pg_conn`, and a real worker per test that needs one, started after
the reset and stopped before the next. It owns its containers, so it needs no external DSN
or ambient environment configuration; configure `asyncio_mode = "auto"` and the `module`
loop scopes as shown above. Each process mints a run token by default. Set
`TASKQ_TEST_RUN_TOKEN` to an invocation-unique value inherited by every xdist worker when
external cleanup tooling needs one common label; the recipe hashes the value, so it
accepts arbitrary text.

```python no-exec - fast integration conftest using testcontainers
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
from collections.abc import AsyncIterator, Iterator, Mapping
from typing import Any

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer

from taskq import ActorRef, new_uuid
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema, clean_pg_conn
from taskq.testing.health import unique_health_sock_path
from taskq.testing.settings import make_integration_settings
from taskq.testing.template import (
    clone_scratch_db,
    drop_scratch_db,
    drop_template_db,
    ensure_migrated_template_db,
)
from taskq.worker.run import worker_main_async

__all__ = ["clean_pg_conn"]  # re-exported for test modules

PG_IMAGE = "postgres:18-alpine"
REDIS_IMAGE = "redis:7-alpine"
TEMPLATE_SCHEMA = "taskq"
RUN_TOKEN = hashlib.sha256(
    (os.environ.get("TASKQ_TEST_RUN_TOKEN") or str(new_uuid())).encode()
).hexdigest()[:12]
# Label every container with the run it belongs to: a container a crashed run
# left behind is then identifiable, and removable, by label alone.
CONTAINER_LABELS = {"taskq.test.run-token": RUN_TOKEN}


@pytest.fixture(scope="session")
def pg_container() -> Iterator[PostgresContainer]:
    container = PostgresContainer(
        PG_IMAGE,
        username="taskq",
        password="taskq",
        dbname="taskq",
        driver=None,
    ).with_kwargs(labels=CONTAINER_LABELS)
    with container:
        yield container


@pytest.fixture(scope="session")
def redis_container() -> Iterator[RedisContainer]:
    container = RedisContainer(REDIS_IMAGE).with_kwargs(labels=CONTAINER_LABELS)
    with container:
        yield container


@pytest.fixture(scope="session")
def admin_dsn(pg_container: PostgresContainer) -> str:
    return pg_container.get_connection_url()


@pytest.fixture(scope="session")
def redis_url(redis_container: RedisContainer) -> str:
    host = redis_container.get_container_host_ip()
    port = redis_container.get_exposed_port(6379)
    return f"redis://{host}:{port}/0"


@pytest.fixture(scope="session")
def template_prefix(request: pytest.FixtureRequest) -> str:
    # One namespace per xdist worker ("master" when serial), so a worker's
    # teardown can only ever drop the databases it built itself.
    worker_input = getattr(request.config, "workerinput", {})
    return f"tq_fast_{RUN_TOKEN}_{worker_input.get('workerid', 'master')}_"


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def sealed_template(admin_dsn: str, template_prefix: str) -> AsyncIterator[str]:
    template = await ensure_migrated_template_db(
        admin_dsn,
        schema=TEMPLATE_SCHEMA,
        seed_default_actors=True,
        prefix=template_prefix,
    )
    try:
        yield template
    finally:
        await drop_template_db(admin_dsn, template, expected_prefix=template_prefix)


@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest,
    admin_dsn: str,
    template_prefix: str,
    sealed_template: str,
) -> AsyncIterator[ModulePgSchema]:
    label = f"{template_prefix}:{request.module.__name__}"
    db_name = f"tq_sc_{RUN_TOKEN}_{hashlib.sha256(label.encode()).hexdigest()[:12]}"
    dsn = await clone_scratch_db(
        admin_dsn,
        db_name,
        template_db=sealed_template,
        template_prefix=template_prefix,
    )
    try:
        yield ModulePgSchema(schema_name=TEMPLATE_SCHEMA, pg_dsn=dsn)
    finally:
        await drop_scratch_db(admin_dsn, db_name, protected_prefixes=(template_prefix,))


@pytest.fixture
def worker_settings(module_pg_schema: ModulePgSchema, redis_url: str) -> WorkerSettings:
    """Settings for this test's worker, with its own health-socket path."""
    return make_integration_settings(
        module_pg_schema.pg_dsn,
        SCHEMA_NAME=module_pg_schema.schema_name,
        REDIS_URL=redis_url,
        HEALTH_SOCKET_PATH=unique_health_sock_path("fast_integration"),
        # A containerised Postgres under a loaded runner needs more headroom
        # than the single-digit-millisecond local defaults assume.
        HEARTBEAT_COMMAND_TIMEOUT="0.5",
        LOCK_LEASE="8.0",
    )


@pytest_asyncio.fixture
async def live_worker(
    worker_settings: WorkerSettings,
    actor_registry: Mapping[str, ActorRef[Any, Any]],
    clean_pg_conn: asyncpg.Connection,  # noqa: ARG001  # ordering dependency: reset before boot
) -> AsyncIterator[asyncio.Task[int]]:
    """One real worker for this test, booted after the per-test schema reset.

    Depending on ``clean_pg_conn`` is what makes the reset safe: a live
    worker's maintenance loop writes several tables in one transaction, and a
    multi-table ``TRUNCATE`` racing it can deadlock. The worker starts after
    the reset and is awaited stopped in teardown, so the next test's reset
    never races it.
    """
    ready = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(
            worker_settings,
            actor_registry=dict(actor_registry),
            cron_registry=[],
            ready_event=ready,
        )
    )
    ready_waiter = asyncio.create_task(ready.wait())
    try:
        done, _ = await asyncio.wait(
            {ready_waiter, worker},
            timeout=60.0,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if not done:
            raise TimeoutError("the worker did not signal readiness within 60 seconds")
        if worker in done:
            # Surface the boot exception itself, or refuse a clean early exit
            # for a fixture whose tests require a live worker.
            worker.result()
            raise AssertionError("the worker exited before it signalled readiness")
        yield worker
    finally:
        worker.cancel()
        ready_waiter.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await worker
        with contextlib.suppress(asyncio.CancelledError):
            await ready_waiter
```

The conftest is complete except for one thing it deliberately does not invent:
`actor_registry`, the mapping of actor name to `ActorRef` the worker dispatches from. Your
suite supplies a fixture with that name. A module built on the composition looks like
this, with a real enqueue to dispatch to execute to terminal-write round trip, the
per-test reset, and the `create_worker` helper:

```python no-exec - complete test module; extracted and run as an isolated downstream project
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import ActorRef, TaskQ, actor, new_uuid
from taskq.testing import create_pending_job, create_worker, get_job_triple
from taskq.testing.fixtures import ModulePgSchema


class GreetPayload(BaseModel):
    name: str


class GreetResult(BaseModel):
    greeting: str


@actor(name="greet")
async def greet(payload: GreetPayload) -> GreetResult:
    return GreetResult(greeting=f"hello {payload.name}")


@pytest.fixture(scope="module")
def actor_registry() -> dict[str, ActorRef[Any, Any]]:
    return {greet.name: greet}


async def test_the_live_worker_executes_a_job_end_to_end(
    module_pg_schema: ModulePgSchema,
    live_worker: object,
) -> None:
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as client:
        handle = await client.enqueue(greet, GreetPayload(name="Ada"))
        result = await handle.wait(timeout=60.0)

    assert result == GreetResult(greeting="hello Ada")

    # Read the rows the worker wrote, not just the client's result: the job
    # is terminal and carries exactly one succeeded attempt plus its events.
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        triple = await get_job_triple(conn, module_pg_schema.schema_name, handle.job_id)
    finally:
        await conn.close()
    assert triple.row["status"] == "succeeded"
    assert [attempt["outcome"] for attempt in triple.attempts] == ["succeeded"]
    assert triple.events


@pytest.mark.parametrize("rows", [3, 1])
async def test_each_test_starts_with_an_empty_job_table(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    rows: int,
) -> None:
    conn = clean_pg_conn
    # Whatever the previous test left behind is gone: the rows below survive
    # only inside this test, and however pytest orders the two cases the
    # assertion holds only if every test started from reset_schema.
    assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == 0
    worker_id = new_uuid()
    await create_worker(conn, module_pg_schema.schema_name, worker_id, queues=["default"])
    assert await conn.fetchval('SELECT count(*) FROM "taskq".workers WHERE id = $1', worker_id) == 1
    # Scheduled in the future: the rows must survive the test, which they would
    # not if the live worker were allowed to claim them.
    scheduled_at = datetime.now(UTC) + timedelta(hours=1)
    for _ in range(rows):
        await create_pending_job(
            conn,
            module_pg_schema.schema_name,
            status="scheduled",
            scheduled_at=scheduled_at,
        )
    assert await conn.fetchval('SELECT count(*) FROM "taskq".jobs') == rows
```

Both modes are safe. Serially, the session fixture builds one template and each module
clones it. Under `pytest -n auto`, every worker process owns its own containers, its own
`template_prefix` (the worker id is in it), its own template, and its own module clones, so
no two processes can touch the same database. Per-test isolation is the same `reset_schema`
chain in both modes.

The worker is per test on purpose. A live worker keeps a maintenance loop and a heartbeat
running against the schema, and neither is quiescable through a public API; resetting under
it would race a multi-table `TRUNCATE` against the worker's own multi-table writes.
Booting the worker after the reset costs a sub-second startup and removes the race.

Latency is dominated by the first test in a session: container boot plus one migration set.
Every later module pays a clone, and every later test pays the reset plus the worker boot.
That clone is cheap but not free in WAL terms: PostgreSQL's default `STRATEGY = WAL_LOG`
writes the template's blocks to the write-ahead log, so each clone costs roughly the
template's size in WAL.

### Cloning a pre-migrated database in your own suite

The published `module_pg_schema` hashes a per-module schema name and calls
`apply_pending`. A suite that would rather clone a pre-migrated database overrides it with
the schema the template already carries and keeps `clean_pg_conn` for the per-test reset.
Set `TASKQ_TEST_PG_DSN` to the administrative URI and `TASKQ_TEST_RUN_TOKEN` to a fresh,
invocation-unique value inherited by every xdist worker; the value may be arbitrary text
because the recipe hashes it.

#### Minimal recipe

This conftest clones a fingerprinted template per module, installs `pg_trgm` through
`extra_setup` so the clone provably came from the template, and drops both databases at
session end.

```python no-exec - a complete conftest.py file, not a fragment
from __future__ import annotations

import hashlib
import os
from collections.abc import AsyncIterator

import asyncpg
import pytest
import pytest_asyncio

from taskq.testing.fixtures import ModulePgSchema, clean_pg_conn  # noqa: F401  # re-exported for test modules
from taskq.testing.template import (
    create_migrated_scratch_db,
    drop_scratch_db,
    drop_template_db,
    template_db_name,
)

ADMIN_DSN = os.environ["TASKQ_TEST_PG_DSN"]
# Hash the arbitrary per-run token into a bounded identifier component. Each
# xdist worker owns a distinct template and scratch namespace, so its session
# teardown cannot drop databases another worker is still using.
RUN_TOKEN = hashlib.sha256(os.environ["TASKQ_TEST_RUN_TOKEN"].encode()).hexdigest()[:12]
TEMPLATE_SCHEMA = "taskq"
EXTRA_FINGERPRINT = "downstream-recipe-pg-trgm-v1"


@pytest.fixture(scope="session")
def template_prefix(request: pytest.FixtureRequest) -> str:
    worker_input = getattr(request.config, "workerinput", {})
    worker_id = worker_input.get("workerid", "master")
    return f"tq_recipe_{RUN_TOKEN}_{worker_id}_"


def _scratch_db_name(module_name: str, template_prefix: str) -> str:
    module_digest = hashlib.sha256(f"{template_prefix}:{module_name}".encode()).hexdigest()[:12]
    return f"tq_sc_{RUN_TOKEN}_{module_digest}"


async def _install_pg_trgm(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")


@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest, template_prefix: str
) -> AsyncIterator[ModulePgSchema]:
    db_name = _scratch_db_name(request.module.__name__, template_prefix)
    dsn = await create_migrated_scratch_db(
        ADMIN_DSN,
        db_name,
        schema=TEMPLATE_SCHEMA,
        seed_default_actors=True,
        template_prefix=template_prefix,
        extra_setup=_install_pg_trgm,
        extra_fingerprint=EXTRA_FINGERPRINT,
    )
    try:
        yield ModulePgSchema(schema_name=TEMPLATE_SCHEMA, pg_dsn=dsn)
    finally:
        await drop_scratch_db(ADMIN_DSN, db_name, protected_prefixes=(template_prefix,))


@pytest_asyncio.fixture(scope="session", autouse=True, loop_scope="session")
async def prune_invocation_template(template_prefix: str) -> AsyncIterator[None]:
    yield
    await drop_template_db(
        ADMIN_DSN,
        template_db_name(
            schema=TEMPLATE_SCHEMA,
            seed_default_actors=True,
            prefix=template_prefix,
            extra_fingerprint=EXTRA_FINGERPRINT,
        ),
        expected_prefix=template_prefix,
    )
```

The override yields the published `ModulePgSchema`, so every fixture built on it
(`clean_pg_conn`, `module_pg_pool`, `module_jobs_app`) keeps working unchanged. Fixtures
that request `pg_dsn` directly (`jobs_app`, `backend_pair`) still need a provider of your
own. `clean_pg_conn` truncates TaskQ's tables and reseeds `DEFAULT_ACTORS`; tables your
`extra_setup` adds are yours to reset.

The scratch database name is caller-owned and must not start with a protected template
prefix: `create_migrated_scratch_db` refuses a name in the configured `template_prefix`
namespace or the persistent `tq_tpl_` namespace, and `drop_scratch_db` always protects
`DEFAULT_TEMPLATE_PREFIX` in addition to any `protected_prefixes` you pass. Both refuse
built-in databases, the connection's own database, and any database marked as a template.
`template_db_name` appends a 32-character fingerprint, so leave room inside PostgreSQL's
63-byte identifier limit; an over-long name is rejected, never truncated.

#### Assembled recipe

A suite that needs every capability composes them once: a session-scoped migration-phase
chain built with a least-privilege role, per-module and per-test clones of the sealed
post-phase template, database-level state re-applied by `post_clone_setup`, and teardown of
every database the session created.

```python no-exec - a complete conftest.py file, not a fragment
from __future__ import annotations

import contextlib
import hashlib
import os
from collections.abc import AsyncIterator

import asyncpg
import pytest
import pytest_asyncio

from taskq.testing.fixtures import ModulePgSchema, clean_pg_conn  # noqa: F401  # re-exported for test modules
from taskq.testing.template import (
    clone_scratch_db,
    drop_scratch_db,
    drop_template_db,
    ensure_migrated_template_db,
)

ADMIN_DSN = os.environ["TASKQ_TEST_PG_DSN"]
MIGRATE_DSN = os.environ["TASKQ_TEST_MIGRATE_DSN"]
MIGRATE_ROLE = os.environ["TASKQ_TEST_MIGRATE_ROLE"]
TEMPLATE_OWNER = os.environ["TASKQ_TEST_TEMPLATE_OWNER"]
CHILD_TEMPLATE_OWNER = os.environ["TASKQ_TEST_CHILD_TEMPLATE_OWNER"]
SCRATCH_OWNER = os.environ["TASKQ_TEST_SCRATCH_OWNER"]
READER_ROLE = os.environ["TASKQ_TEST_READER_ROLE"]

RUN_TOKEN = hashlib.sha256(os.environ["TASKQ_TEST_RUN_TOKEN"].encode()).hexdigest()[:12]
TEMPLATE_SCHEMA = "taskq"
BASE_FINGERPRINT = "downstream-chain-base-v1"
POST_FINGERPRINT = "downstream-chain-post-v1"


@pytest.fixture(scope="session")
def template_prefix(request: pytest.FixtureRequest) -> str:
    # Each xdist worker owns a distinct template and scratch namespace, so its
    # session teardown cannot drop databases another worker is still using.
    worker_input = getattr(request.config, "workerinput", {})
    worker_id = worker_input.get("workerid", "master")
    return f"tq_recipe_{RUN_TOKEN}_{worker_id}_"


def _scratch_db_name(kind: str, label: str, template_prefix: str) -> str:
    digest = hashlib.sha256(f"{template_prefix}:{label}".encode()).hexdigest()[:12]
    return f"tq_sc_{RUN_TOKEN}_{kind}_{digest}"


async def _grant_migration_privileges(conn: asyncpg.Connection, _schema: str) -> None:
    # Database-level grants a fresh database does not inherit: the migration
    # role must be able to create the schema, and objects it creates must be
    # readable by the application role.
    grant_create = await conn.fetchval(
        "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
        MIGRATE_ROLE,
    )
    await conn.execute(str(grant_create))
    default_select = await conn.fetchval(
        "SELECT format("
        "'ALTER DEFAULT PRIVILEGES FOR ROLE %I GRANT SELECT ON TABLES TO %I', "
        "$1::text, $2::text)",
        MIGRATE_ROLE,
        READER_ROLE,
    )
    await conn.execute(str(default_select))


async def _mark_post_phase_template(conn: asyncpg.Connection, schema: str) -> None:
    # Template-only content: it proves a clone came from the post-phase build.
    await conn.execute(f'CREATE TABLE "{schema}".chain_marker (label text NOT NULL)')
    await conn.execute(f'INSERT INTO "{schema}".chain_marker (label) VALUES ($1)', "post")


async def _apply_database_state(conn: asyncpg.Connection, db_name: str) -> None:
    # PostgreSQL copies a template's contents, never its database-level ACLs or
    # ALTER DATABASE settings, so every clone re-applies them.
    revoke = await conn.fetchval(
        "SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', $1::text)", db_name
    )
    await conn.execute(str(revoke))
    grant = await conn.fetchval(
        "SELECT format('GRANT CONNECT ON DATABASE %I TO %I', $1::text, $2::text)",
        db_name,
        READER_ROLE,
    )
    await conn.execute(str(grant))
    setting = await conn.fetchval(
        "SELECT format('ALTER DATABASE %I SET search_path = %I, public', $1::text, $2::text)",
        db_name,
        TEMPLATE_SCHEMA,
    )
    await conn.execute(str(setting))


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def sealed_template_chain(template_prefix: str) -> AsyncIterator[tuple[str, str]]:
    base_template = await ensure_migrated_template_db(
        ADMIN_DSN,
        schema=TEMPLATE_SCHEMA,
        prefix=template_prefix,
        phase="pre",
        owner=TEMPLATE_OWNER,
        migrate_dsn=MIGRATE_DSN,
        migrate_role=MIGRATE_ROLE,
        pre_migrate_setup=_grant_migration_privileges,
        extra_fingerprint=BASE_FINGERPRINT,
    )
    try:
        post_template = await ensure_migrated_template_db(
            ADMIN_DSN,
            schema=TEMPLATE_SCHEMA,
            prefix=template_prefix,
            seed_default_actors=True,
            phase="post",
            base_template=base_template,
            owner=CHILD_TEMPLATE_OWNER,
            migrate_dsn=MIGRATE_DSN,
            migrate_role=MIGRATE_ROLE,
            pre_migrate_setup=_grant_migration_privileges,
            extra_setup=_mark_post_phase_template,
            extra_fingerprint=POST_FINGERPRINT,
        )
    except BaseException:
        # A failed session must not strand the pre-phase base it already
        # built; the child's error is what the session must report.
        with contextlib.suppress(Exception):
            await drop_template_db(ADMIN_DSN, base_template, expected_prefix=template_prefix)
        raise
    try:
        yield base_template, post_template
    finally:
        try:
            await drop_template_db(ADMIN_DSN, post_template, expected_prefix=template_prefix)
        finally:
            await drop_template_db(ADMIN_DSN, base_template, expected_prefix=template_prefix)


@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest,
    template_prefix: str,
    sealed_template_chain: tuple[str, str],
) -> AsyncIterator[ModulePgSchema]:
    _, post_template = sealed_template_chain
    db_name = _scratch_db_name("module", request.module.__name__, template_prefix)
    dsn = await clone_scratch_db(
        ADMIN_DSN,
        db_name,
        template_db=post_template,
        template_prefix=template_prefix,
        owner=SCRATCH_OWNER,
        post_clone_setup=_apply_database_state,
    )
    try:
        yield ModulePgSchema(schema_name=TEMPLATE_SCHEMA, pg_dsn=dsn)
    finally:
        await drop_scratch_db(ADMIN_DSN, db_name, protected_prefixes=(template_prefix,))


@pytest_asyncio.fixture
async def per_test_scratch_db(
    request: pytest.FixtureRequest,
    template_prefix: str,
    sealed_template_chain: tuple[str, str],
) -> AsyncIterator[str]:
    _, post_template = sealed_template_chain
    db_name = _scratch_db_name("test", request.node.nodeid, template_prefix)
    dsn = await clone_scratch_db(
        ADMIN_DSN,
        db_name,
        template_db=post_template,
        template_prefix=template_prefix,
        owner=SCRATCH_OWNER,
        post_clone_setup=_apply_database_state,
    )
    try:
        yield dsn
    finally:
        await drop_scratch_db(ADMIN_DSN, db_name, protected_prefixes=(template_prefix,))
```

The session fixture drops the post-phase child before the pre-phase base. The child holds
its own files after sealing, so either order is safe, but removing the dependent name first
keeps a crashed teardown's leftovers explicable from `pg_database` alone.

Roles and credentials are cluster bootstrap, not fixture work: the recipe expects
`TASKQ_TEST_PG_DSN`, `TASKQ_TEST_MIGRATE_DSN`, `TASKQ_TEST_RUN_TOKEN`, and the role names
`TASKQ_TEST_MIGRATE_ROLE`, `TASKQ_TEST_TEMPLATE_OWNER`,
`TASKQ_TEST_CHILD_TEMPLATE_OWNER`, `TASKQ_TEST_SCRATCH_OWNER`, and
`TASKQ_TEST_READER_ROLE`. A suite that creates those roles itself must do so on a
disposable cluster: roles are cluster-wide, so `CREATE ROLE` on a cluster shared by
parallel workers changes state every worker sees.

Both recipes are invocation-scoped: the run token qualifies the template name, the xdist
worker id gives each worker its own namespace, and each worker's session teardown removes
only what it built. A persistent deployment instead keeps the default `tq_tpl_` prefix,
omits the session prune, and reuses one sealed template per fingerprint. Prune the ones you
no longer need explicitly with `drop_template_db`, and size disk and WAL for the clones:
PostgreSQL 18's `CREATE DATABASE ... TEMPLATE` defaults to `STRATEGY = WAL_LOG`, so each
clone writes roughly the template's size to WAL.

### Embedded worker readiness

`ready_event` is what makes a `live_worker` fixture safe. It is set after all required
bootstrap work has finished: pools open, the worker row registered, actor and queue
capacity synced, rate limits and reservations synced, crons converged, the isolated
process pool warmed, and health and metrics listeners started when enabled, with every
long-lived sibling task spawned. It is raised synchronously, with no intervening `await`,
so a waiter never observes a half-started worker.

Polling the database or sleeping cannot tell you bootstrap finished, and a startup failure
before the live loop leaves a naive waiter hanging. Wait on the event against the worker
task with `FIRST_COMPLETED`, as the fixture does, so a boot that raises surfaces its own
exception instead of parking the suite until the timeout.

The event does not promise the first heartbeat has landed, so `/ready` can still answer
`503` for a beat; check `/live` to confirm a listener is serving. Because
`worker_main_async` runs until cancelled, a fixture that requires a live worker must also
reject a worker task that finished before the workload ran. The synchronous `worker_main`
has no `ready_event`: it owns its loop and returns only once the worker is done.

### Health-socket isolation under xdist

The `health_socket_path` setting defaults to `/tmp/taskq_health.sock`, but that value is
only what a settings object carries when nobody configured it. A worker started by the
`taskq worker` CLI substitutes `default_worker_health_socket_path()`
(`/tmp/taskq_health_<pid>.sock`) whenever neither the flag, `TASKQ_HEALTH_SOCKET_PATH`, nor
the `.env` cascade set a path, so two co-located CLI workers do not collide.

An in-process worker built from a settings object does not go through that step, so it
binds whatever the object says. Two such workers sharing one path collide at bind time:
the startup stale-socket check leaves a live connectable socket intact, so the loser gets
`EADDRINUSE`, logs `health-server-unavailable`, and boots without the Unix listener. Mint
a unique path per worker:

```python no-exec - fragment, names bound by an earlier fence
from taskq.testing.health import unique_health_sock_path
from taskq.testing.settings import make_integration_settings

settings = make_integration_settings(
    pg_dsn, HEALTH_SOCKET_PATH=unique_health_sock_path("my_test_module")
)
```

### PG row helpers

`taskq.testing.pg` creates test fixtures directly in Postgres:

| Helper | Description |
|---|---|
| `create_pending_job(conn, schema, ...)` | Insert a pending job row. |
| `create_running_job(conn, schema, worker_id, ...)` | Insert a running job row, optionally seeded with an actor, queue, and progress snapshot. |
| `setup_running_job(conn, schema, *, worker_id=None, ...)` | Insert worker and running job, returning `(worker_id, job_id)`. |
| `create_workered_running_job(conn, schema, *, worker_id=None, ...)` | The same helper, accepting any `create_running_job` option. |
| `create_worker(conn, schema, worker_id, *, queues=None, last_seen_at=None)` | Insert a worker row; `queues` defaults to `["default"]`, and a bare string is rejected rather than split. |
| `seed_actors(conn, schema, *, actors=None)` | Seed `actor_config` rows for names or `ActorRef`s. `None` seeds `DEFAULT_ACTORS`; an empty sequence seeds nothing. An `ActorRef` persists every column it declares, including its `priority` and `tags` defaults. Existing rows are never overwritten. |
| `reset_schema(conn, schema, *, actors=None)` | Truncate all tables and re-seed with the same `actors` contract. |
| `truncate_schema(conn, schema)` | Truncate all tables. |
| `enqueue_and_dispatch_pg(backend, worker_id=None, *, actor="test_actor", ...)` | Enqueue and claim one job through `PostgresBackend.dispatch_batch`, creating a worker row and returning `(job_id, worker_id)`. The `(actor, queue)` pair needs an `actor_config` row. |
| `get_job_triple(conn, schema, job_id)` | Fetch a job's row, its `job_attempts` rows, and its `job_events` rows as one `JobTriple`. |
| `prune_terminal_jobs(conn, schema="taskq", ...)` | Run the leader's real archive-and-delete prune. |
| `DEFAULT_ACTORS` | Default actor names seeded for tests. |

Retention windows, running-job seed validation, progress snapshots, and the `PruneResult`
fields are covered in
[Advanced testing: template databases and row helpers](testing/advanced-testing.md).

### Two-pod and chaos scenarios

`_open_two_pg_workers` (in `taskq.testing.fixtures`) opens two independent `WorkerDeps`
and `PostgresBackend` instances against the same schema for leader-election and
chaos-kill tests. It does not start the leader loops; callers construct
`MaintenanceLeader` themselves with different initial states.

### xdist isolation

Integration tests are grouped by module through a `pytest_collection_modifyitems` hook in
`conftest.py`, which assigns `xdist_group(name=<module basename>)` to every integration
test without an explicit group (with `--dist=loadgroup` in `pyproject.toml`). The hook
runs with `tryfirst=True`, because xdist's worker-side hook only schedules groups it can
see.

Grouping is defense in depth and efficiency, not a correctness requirement: every
module-scoped name is already worker-qualified (schema names hash in the worker id,
per-module database names likewise, and Redis DBs come from an invocation-wide
file-locked counter), and each worker's `pg_dsn` teardown drops only its own database. A
module split across workers would get distinct resources rather than clobbering. What
grouping prevents is duplicated create, migrate, and drop work plus doubled connection
pressure. An explicit `xdist_group` can express an affinity the injected module group
cannot, such as two modules that hold the same fixed LISTEN channels; the hook leaves
those alone.

## PostgreSQL template databases

Every module that applies the migrations from scratch pays for the whole migration set
before its first test. `taskq.testing.template` builds that schema once in a template
database, seals it, and clones it per module with `CREATE DATABASE ... TEMPLATE`, so each
clone is already migrated and, when requested, seeded.

The fingerprint, chaining, multi-role ownership, `extra_setup`, lock scope, and WAL
considerations are covered in
[Advanced testing: PostgreSQL template databases](testing/advanced-testing.md#postgresql-template-databases).
A template that seeds `ActorRef`s is named from every persisted column those
refs declare — including `default_priority` and `actor_tags` — so changing a
seeded actor's declared defaults derives a different template instead of
reusing one whose rows disagree.

```python no-exec - not executed: fragment, names bound by an earlier fence
from taskq.testing.template import migration_fingerprint, template_db_name

print(migration_fingerprint(schema="taskq", seed_default_actors=True))
print(template_db_name(schema="taskq", seed_default_actors=True))
```

## See also

- [Actors: testing actors without a database](actors.md#testing-actors-without-a-database)
- [Rate limiting: testing rate limits](rate-limiting.md#testing-rate-limits)
- [Observability: testing observability](observability.md#testing-observability)
- [API reference: testing](../api-reference/testing.md): the full `taskq.testing` surface
- [Advanced testing](testing/advanced-testing.md): templates, DI harness, fake clocks,
  workflows, OTel utilities, chaos
- [Workers](workers.md): lifecycle, `WorkerDeps`, maintenance leader
