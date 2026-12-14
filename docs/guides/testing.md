# Testing

TaskQ ships a dedicated `taskq.testing` package with deterministic fakes,
pytest fixtures, OTel helpers, chaos wrappers, and assertion utilities.
Unit tests run against `InMemoryBackend` with a `FakeClock`: no Postgres,
no Redis, no sleeping. Integration tests use `testcontainers` to spin up real
Postgres and Dragonfly (Redis-compatible) containers. The Postgres image
defaults to `postgres:18-alpine` and is overridable per run via
`TASKQ_TEST_PG_IMAGE` — the seam CI's supported-version matrix (PG 18–19,
see the README's support statement) uses to point the whole suite at another
major.

Every symbol in `taskq.testing` lives outside the production import path so
application code never pulls in test-only helpers.

---

## TL;DR: pick the cheapest tier that can fail

| Tier | Use it for | Stack | Per-test cost | Isolation |
|---|---|---|---|---|
| **Unit** | Actor logic, payload shapes, retry/snooze decisions, cancellation, rate-limit arithmetic, anything the in-memory backend models | `InMemoryBackend(clock=FakeClock(...))` + `JobsClient` or `actor_runner`; stubs registered with `register_stub` | Milliseconds; a 100-test module finishes in well under a second | Process-local. Every test builds its own backend; nothing to clean up |
| **Fast PG integration** | SQL the in-memory mirror cannot prove: migrations, transactions, constraint and CRUD conflicts, sweeps, archive/prune, workflow rows | `testcontainers` Postgres + a session-sealed template database (`taskq.testing.template`; clones use `CREATE DATABASE ... TEMPLATE` with `STRATEGY = WAL_LOG`) cloned per module, `reset_schema` per test, optionally a real Redis container | About 4 s for the first test of a session (containers plus template build), then roughly 50–150 ms per test for the clone and the per-test reset | One database per module (cloned from the template), truncated and re-seeded per test; one template and clone namespace per xdist worker |
| **End-to-end** | The worker's own loop is the behaviour: bootstrap, dispatch → execute → terminal write, heartbeat/lease, ready signalling, graceful shutdown | The fast PG stack plus `worker_main_async(..., ready_event=...)` and a real broker | The fast PG cost plus a sub-second worker boot per test and about 0.5 s for a full enqueue → execute → assert cycle | One worker per test, booted after the per-test reset on that module's cloned database |

Start at the unit tier. Move down only when the behaviour you are proving
lives in a component the faster tier replaces with a fake: SQL semantics are
the usual reason, the worker loop is the next. Never push an integration risk
(queries, serialization, wiring) into a unit test by mocking the database —
that is the one thing the faster tier cannot prove.

Latency figures are wall-clock observations on a current developer laptop with
the container images already pulled; treat them as orders of magnitude, not
contracts. The dominant cost at every container tier is the first fixture in
the session, which is why the recipes below seal one template per session and
clone it rather than migrating per module.

---

## Contents

1. [TL;DR: pick the cheapest tier that can fail](#tldr-pick-the-cheapest-tier-that-can-fail)
2. [InMemoryBackend](#inmemorybackend)
3. [FakeClock](#fakeclock)
4. [run_until_drained](#run_until_drained)
5. [Testing workflows (the real-PG face)](#testing-workflows-the-real-pg-face)
6. [Testing cancellation](#testing-cancellation)
7. [The DI test harness](#the-di-test-harness)
8. [Pytest fixtures](#pytest-fixtures)
9. [Isolating logging state](#isolating-logging-state)
10. [OTel test utilities](#otel-test-utilities)
11. [Assertions](#assertions)
12. [Job-row builders](#job-row-builders)
13. [Chaos testing](#chaos-testing)
14. [Property-based testing](#property-based-testing)
15. [Integration tests](#integration-tests)
16. [PostgreSQL template databases](#postgresql-template-databases)

---

## InMemoryBackend

`InMemoryBackend` is a single-threaded, in-memory implementation of the
`Backend` protocol. It simulates the full enqueue → dispatch → execute →
terminal-write cycle including `unique_for` dedup, singleton enforcement,
`max_pending` backpressure, retry/snooze transitions, cancellation, sweeps,
schedule CRUD, and archive/expiry simulation.

```python
from datetime import UTC, datetime

from taskq import FakeClock
from taskq.testing import InMemoryBackend

clock = FakeClock(start=datetime.now(UTC))
backend = InMemoryBackend(clock=clock)
```

Two `InMemoryBackend` instances in the same process are fully isolated;
state is per-instance, never module-level. Single-threaded by contract: do
not share across threads or event loops.

### Registering actor stubs

`run_until_drained` executes jobs by calling registered **stubs**, not the
real actor handlers. A stub is a callable that receives `(payload: dict, ctx)`
and returns a result dict (or raises a control-flow exception):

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

Pass the `ActorRef` itself (not `double_value.name`) so the runner can see
the actor's declared contract: when `payload_type` is omitted it is
auto-resolved from the ref, and `run_until_drained` validates every payload
against the real model before invoking the stub, the same validation a
production worker runs on every dispatch. A payload the actor's model would
reject fails the job in-memory exactly as it would in production, so a
payload-schema change cannot pass the in-memory suite by accident.

A bare name (`register_stub("double_value", ...)`) carries no declared
model; the runner falls back to the permissive `PassthroughPayload`
(`extra="allow"`) and emits a `StubPayloadTypeWarning`, because that default
accepts payload shapes the actor's real model would reject. Pass
`payload_type=MyPayload` explicitly, or `payload_type=PassthroughPayload`
to opt into the permissive behaviour deliberately and silence the warning.

#### Inheriting the actor's execution policy

A stub registered from an `ActorRef` also inherits the actor's execution
policy, so the in-memory run classifies failures and fires lifecycle hooks
exactly as production would. Each argument inherits the ref's declared value
when omitted and can be overridden on its own:

| Argument | Inherited from | Override |
|---|---|---|
| `retry` | the actor's `retry=` | A `RetryPolicy` replaces the backoff curve (`backoff`, `base`, `cap`, `jitter`, `time_budget`); `None` means inherit. |
| `non_retryable_exceptions` | the actor's declaration | An explicit tuple replaces it; `()` clears it. |
| `retry_classifier` | the actor's hook | A hook replaces it; `None` disables it. |
| `on_retry_exhausted`, `on_success`, `on_cancel` | the actor's hooks | A hook replaces one; `None` disables it. |
| `on_retry_exhausted_timeout`, `on_success_timeout`, `on_cancel_timeout` | the actor's timeouts | A float overrides one; `0.0` times out an async hook immediately. |
| `result_ttl` | the actor's `result_ttl=` | A timedelta replaces the worker-side fallback; `None` suppresses it. See below. |

A bare actor name inherits nothing and keeps the historical stub defaults: a
zero-jitter retry curve, no non-retryable exceptions, no hooks, 3-second hook
timeouts, and no `result_ttl` fallback.

The attempt budget and retry kind belong to the job row, stamped when the job
was enqueued, so `register_stub(retry=...)` never moves them: an actor
declaring `max_attempts=5` keeps that five-attempt budget however its stub is
registered. Only the curve and the classification inputs come from the
registration. An `@actor` with no `retry=` declares the `RetryPolicy` defaults,
`jitter=0.2` included, so pass `retry=RetryPolicy(jitter=0.0, ...)` when a test
needs deterministic zero-jitter backoff.

`result_ttl` fills only the worker-side arm of the terminal write's resolution,
the role `@actor(result_ttl=...)` plays in production. At completion
`result_expires_at` resolves in three arms, first non-NULL value wins:

1. a non-NULL stored `actor_config.result_ttl` value,
2. the worker-side literal, which is the stub's `result_ttl` under
   `run_until_drained`,
3. the value pinned at enqueue time.

On a fresh backend with no stored `actor_config` row yet, the first
`register_stub(ref, ...)` call also seeds that stored row from `ref.result_ttl`,
so when `ref` declares a non-`None` `result_ttl` that seeded stored arm takes
precedence over a stub-level `result_ttl=` fallback. `register_stub` never
rewrites an existing stored row, so a test that needs to change the stored TTL
either derives a variant with `my_actor.with_options(result_ttl=...)` or
pre-registers the row with `register_actor_configs([ActorConfig(...)])`
(`register_actor_config` has no `result_ttl` parameter). Re-registering a stub
replaces the actor's stub and its whole policy from that call, the ref, and the
defaults, so no earlier override leaks into a later registration.

### Direct invocation (no queue)

For actors with no DI dependencies, call the `ActorRef` directly to bypass
the queue entirely:

```python no-exec — not executed: fragment, names bound by an earlier fence
async def test_actor_direct() -> None:
    result = await double_value(MyPayload(value=21))
    assert result.doubled == 42
```

This runs the real handler in-process and is the simplest option when you do
not need to test enqueue/dispatch behaviour. See
[Actors: direct invocation](actors.md#direct-invocation-__call__).

### Actor-config registration

When using `JobsClient` with `InMemoryBackend`, register actor configs so the
backend knows each actor's routing, capacity, retry, result-expiry, and
metadata configuration (the in-memory mirror of `actor_config` on PostgreSQL).
If you already have `@actor` references, pass them directly to `register_actor`
or `register_actors`:

```python no-exec — not executed: fragment, names bound by an earlier fence
backend = InMemoryBackend(clock=clock)
backend.register_actor(double_value)
# or register an iterable of ActorRefs at once:
backend.register_actors([double_value])
```

`register_actor` and `register_actors` store the full actor configuration
projected from each `ActorRef` — including `queue`, `max_concurrent`,
`max_pending`, retry policy, `result_ttl`, `capacity_owner`, and
JSONB-materialized `metadata` (rejecting non-JSON-serializable values and NUL
bytes, normalizing JSON shapes, and preventing post-registration mutations from
aliasing backend state). Re-registering an actor overwrites its stored
configuration (last-write-wins). Execution stubs remain separate: install them
via `register_stub`, which inherits the ref's execution policy, while the
stored row keeps precedence over the stub's `result_ttl` fallback (see
[Inheriting the actor's execution policy](#inheriting-the-actors-execution-policy)).
Stored actor-config retry fields do not drive `run_until_drained()` backoff;
the stub registration supplies that policy.

You can also register individual actor names or override fields with
`register_actor_config`:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.pg import DEFAULT_ACTORS

backend = InMemoryBackend(clock=clock)
for actor in DEFAULT_ACTORS:
    backend.register_actor_config(actor=actor)
```

The `memory_jobs` fixture (below) does this automatically.

### Archive and expiry simulation

`InMemoryBackend` exposes synchronous archive/expiry methods that mirror the
maintenance leader's prune (Sweep 5) and archive-expiry (Sweep 6) sweeps:

```python no-exec — not executed: fragment, names bound by an earlier fence
from datetime import timedelta

result = backend.archive_terminal_jobs(
    retention=timedelta(days=30),
    archive_retention=timedelta(days=365),
)
expired = backend.expire_archived_jobs()
archived_row = await backend.get_archived(job_id)
```

---

### Typing the injected client

Annotate a service's client parameter as `TaskQClient` — the structural
protocol satisfied by both `TaskQ` and `JobsClient` — so the same service takes
the in-memory client in unit tests and the production facade unchanged:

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

`TaskQClient` covers the enqueue, batch, schedule, dead-letter, and operational
read operations plus `redis_configured` / `ping_redis`. Lifecycle and
backend-specific escape hatches (`open()`, `pg_pool`, `stream()`, ...) are
excluded. Each included operation keeps its backend contract: notably,
`list_workers()` raises `NotImplementedError` on `InMemoryBackend`, which has no
worker registry. See the [Clients guide](../guides/jobs-clients.md#the-taskqclient-injection-type).

## FakeClock

`FakeClock` is a deterministic clock for tests. Its canonical home is
`taskq.clock`, a production module that imports nothing from
`taskq.testing`, so `import taskq` never pulls in the test-double backend.
`taskq.testing.clock` re-exports it for backcompat. All four import paths
(`taskq`, `taskq.clock`, `taskq.testing`, `taskq.testing.clock`) resolve to
the same class object — see
[FakeClock: one class, four import paths](../api-reference/testing.md#fakeclock-one-class-four-import-paths).

```python
from datetime import UTC, datetime, timedelta

from taskq import FakeClock

clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))

clock.advance(timedelta(seconds=1))  # move forward 1s
clock.move_to(datetime(2025, 1, 2, tzinfo=UTC))  # jump to an instant
clock.now()  # → datetime(2025, 1, 2, tzinfo=UTC)
clock.monotonic()  # → elapsed seconds since an internal epoch (always non-zero)
```

`advance(delta)` adds `delta` to the clock; `move_to(when)` sets it to an
absolute instant. Backward steps are safe; elapsed-time guards clamp to zero.
`monotonic()` returns elapsed seconds from a fixed epoch so duration guards
see a plausible non-zero starting value.

### Clock control matrix

The clock is not a global. Each surface takes one explicitly, and one surface
deliberately has none:

| Surface | How the clock reaches it | Notes |
|---|---|---|
| `InMemoryBackend` | `InMemoryBackend(clock=clock)` | Required constructor argument. The fake backend's timestamps, backoff, grace periods, and drain auto-advance all read it. |
| `JobsClient` | `JobsClient(backend, clock=clock)` | Defaults to `SystemClock()`. It stamps client-created batch rows and serves only as a fallback for schedule seeding when a pool-less backend exposes no clock; it does not forward its clock to backend construction or calls (pass the same clock to `InMemoryBackend(clock=clock)` separately). |
| `TokenBucket` / `SlidingWindow` (memory backend) | `await bucket.acquire(clock=clock)` | Per-call, not constructor: only the clock argument is supplied per call — the memory primitives still retain admission state across calls (tokens/timestamp for `TokenBucket`, timestamp deque and/or TAT for `SlidingWindow`). |
| `ConcurrencyReservation` (memory backend) | `ConcurrencyReservation(name, slots, lease, clock=clock)` | A constructor `clock` selects the in-memory slot table; lease expiry follows it. |
| `RateLimitRegistry` | `registry.acquire(name, ..., clock=clock)`, `registry.peek(name, ..., clock=clock)` | Forwards the one clock to every primitive the call composes. |
| A real worker | `di.register_value(Clock, Scope.PROCESS, clock)` | The worker reads `Clock` from `ProcessScope` and builds its backend with it. Any other scope is refused at bootstrap. |
| PostgreSQL SQL | none — the database's own clock | `clock_timestamp()` / `statement_timestamp()` decide row times. `TaskQ(...)` intentionally takes no `clock=`. Use `pg_now(conn)` when a test computes a cutoff to compare against SQL-written rows. |

Leading the worker with a fake clock is a DI registration, not a settings key:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.backend.clock import Clock
from taskq.di import ProviderRegistry, Scope

di = ProviderRegistry()
di.register_value(Clock, Scope.PROCESS, clock)
```

Register the clock once at `Scope.PROCESS` and hand `di` to
`worker_main_async(..., di_registry=di)`; the backend the worker builds, and
every clock injection the dispatcher and boss loops perform, then follow it.
The bootstrap refuses a `Clock` registered at any other scope rather than
silently falling back to `SystemClock`.

`FakeClock` satisfies the `Clock` protocol (`now()` and `monotonic()`), so it
is accepted anywhere `taskq.backend.clock.Clock` is, including
`ConcurrencyReservation(clock=clock)` and the rate-limit primitives above.

The PostgreSQL boundary is hard, not a limitation of the fake: rows are
stamped and compared by the server, so a Python-side fake cannot move them.
Advance Postgres time by writing the timestamps you need into the rows (the
`make_job_row` and `make_enqueue_args` builders accept them), or assert
against `pg_now(conn)` instead of `datetime.now(UTC)`.

---

## run_until_drained

`backend.run_until_drained()` is the test-only entry point that drives the
dispatch-then-execute loop to completion. The loop:

1. Promotes `scheduled → pending`.
2. Dispatches the next highest-priority job (`dispatch_batch` with `limit=1`).
3. If nothing is dispatchable but future-scheduled jobs exist, advances the
   `FakeClock` to the earliest `scheduled_at` and continues.
4. Delegates per-job execution to `consume_one_job`, which handles `Snooze`,
   `RetryAfter`, `ReservationUnavailable`, generic exceptions, cancellation,
   and success.
5. Terminates when no jobs are pending, running, or scheduled.

```python no-exec — not executed: fragment, names bound by an earlier fence
await backend.run_until_drained()
```

!!! note "Stubs are required"
    `run_until_drained` raises `RuntimeError` if it dispatches a job whose
    actor has no registered stub. Register stubs with `backend.register_stub()`
    before calling it. It also raises `RuntimeError` when the drain would
    otherwise end beside work that can never be dispatched,
    scheduled job whose actor has no registered stub *or* actor config at
    all gets zero dispatch capacity, so without the raise the job would sit
    `pending` forever while the drain reported success (and a caller in
    `handle.wait()` would hang with no diagnostic). The raise detects only;
    it never rewrites the stranded row.

When the clock is a `FakeClock`, the loop auto-advances through snoozes and
scheduled jobs so a single call drains the entire queue. With a real clock
(non-test) the loop returns instead of advancing: `run_until_drained` is
intended for tests only.

The drain accepts one opt-in keyword: `cancel_polling`. When set, the drain
drives the cancel poller itself (see [Testing cancellation](#testing-cancellation));
the default keeps the historical behaviour, the drain never ticks cancel
polling and tests drive cancellation by hand.

```python no-exec — not executed: fragment, names bound by an earlier fence
await backend.run_until_drained(cancel_polling=True)
```

!!! note "Batch-policy simulation"
    `run_until_drained` invokes `apply_batch_terminal_outcome` after each
    job reaches a terminal write, so abort/completion semantics are tested
    identically to production. A batch enqueued with
    `failure_policy=AbortBatchAfter(...)` will have its consecutive-failure
    counter incremented, threshold checked, and remaining jobs cancelled on
    abort, all within the in-memory runner, no Postgres required.

---

## Testing workflows (the real-PG face)

The workflow engine has **no `InMemoryBackend` surface** — the DAG's
claim/CAS/hold machinery IS the Postgres rows' semantics (the ledger's
arbiters, the hold identity, the sweep's clocks), so a fake backend
would fake the very thing under test. That is a recorded-not-built row,
deliberate: workflow tests run against **real Postgres** — a fresh
schema, the migrations, a `FlowRunner`, and `drive()`'s bounded loop.
The recipe, end to end (the fence executes under the docs-example
harness):

```python
import asyncio
import os

import asyncpg
import taskq.migrate
from pydantic import BaseModel
from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)


class Quote(BaseModel):
    n: int
    doubled: int


async def double_body(ctx: StepContext, n: int) -> Quote:
    return Quote(n=n, doubled=n * 2)


app = WorkflowApp()


@app.workflow("t_doubler")
def doubler() -> Promise[object]:
    return build(step(double_body, 21, key="double"))


async def main() -> None:
    dsn = os.environ["TASKQ_PG_DSN"]
    schema = os.environ.get("TASKQ_SCHEMA_NAME", "taskq")
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase="pre")
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase="post")
    pool = await asyncpg.create_pool(dsn)
    runner = FlowRunner(app.get("t_doubler"), pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    final = await runner.drive(flow_id)  # ticks to terminal, bounded
    print(f"{final}: {await runner.result(flow_id)}")
    await pool.close()


asyncio.run(main())
```

Verified output (this guide's capture, on a fresh schema):

```
terminal: {'n': 21, 'doubled': 42}
```

The faces a workflow test drives, and the seam each one owns:

* **the tick drive** — `runner.drive(flow_id)` dispatches + sweeps
  until the flow's row is terminal (bounded by `max_ticks`; a hang is a
  defect with a named verdict, `max_ticks`). `drive(flow_id,
  until="held")` stops at the first hold — the seat for a human-gate or
  timer test to take over.
* **the hold face** — a body parked on `wait_signal` leaves a HELD ROW
  (never a held worker slot); the test resolves it through
  `HitlClient(pool, schema=schema)` — `.list(run=...)` to find it,
  `.resolve(hold_id, payload)` to wake exactly its own node.
* **the timer face** — a body parked on `wait_until` fires when
  `sweep_due_timers(pool, schema=schema)` first passes its row's
  `expires_at` (the DB clock decides; the test drives the sweep, never
  a wall-clock sleep).
* **the expiry face** — `sweep_expired_signals(pool, schema=...)` moves
  a WAIT-site hold (a `timeout_s` was declared) to `abandoned`; the
  body's resume returns the `Expired` member — the fail-close arm a
  test asserts as a VALUE.
* **the rows are the assertions** — a workflow test reads
  `jobs` / `wf_step_ledger` / `wf_signals` directly (per-step attempt
  counts, the hold's status vocabulary: `held` / `delivered` /
  `abandoned`), the same rows-alone discipline the ops runbook teaches.

---

## Testing cancellation

Cooperative cancellation is a one-liner under the in-memory runner:
register the job's cancel event, opt the drain into cancel polling, and
cancel mid-drain. With `run_until_drained(cancel_polling=True)` the drain
drives `backend.tick_cancel_polling()` itself, both between dispatch
iterations and, while an attempt is in flight, from a concurrent ticker
task, so the poller observes the request while the actor is running: it
fires the registered event, the actor exits through its cancellation check,
and the job ends terminal `cancelled` in-memory.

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

Without the flag the drain never ticks cancel polling; tests that want
manual control can still call `backend.write_cancel_request()` and
`backend.tick_cancel_polling()` by hand (advancing the `FakeClock` between
ticks drives the phase escalation and the force-cancel arms), the same
moves the runner performs automatically under the flag.

### Asserting on progress

The stub context records every `await ctx.progress(...)` call on
`ctx.progress_reports`, the in-memory progress assertion surface: one dict
per call, `{"seq": 1, "step": ..., "percent": ..., "detail": ..., "data":
...}` with a strictly monotone `seq`, the harness half of the production
progress contract (production publishes to Redis/Postgres; the runner
records, so a test asserts on the list).

```python
def progress_actor(payload, ctx):
    ...
    reports = ctx.progress_reports
    assert reports[0]["seq"] == 1
```

The stub context also wires the production sub-job and logging surfaces:
`await ctx.jobs.enqueue(actor_ref, payload)` enqueues a real row the same
drain dispatches, and `ctx.log` is a structlog logger bound with the job
scope (`job_id`, `actor`, `queue`, `attempt`).

`await ctx.for_each(items, fn)` is the same loop
production contexts use: a test asserts on the real per-item fault isolation
(`ItemOutcomes`) without a database.

---

## The DI test harness

`di_test_harness` boots the `PROCESS` -> `THREAD` -> `LOOP` scope chain a
worker boots and hands back a resolver, so a test can call a DI-wired actor
without a database, driver, or worker process:

```python
import asyncio

from pydantic import BaseModel

from taskq.actor import actor
from taskq.di import ProviderRegistry, Scope
from taskq.testing import di_test_harness


class WelcomePayload(BaseModel):
    address: str


class Mailer:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def send(self, address: str) -> None:
        self.sent.append(address)


@actor(queue="notifications")
async def send_welcome_email(payload: WelcomePayload, mailer: Mailer) -> None:
    mailer.send(payload.address)


async def main() -> None:
    registry = ProviderRegistry()
    registry.register_value(Mailer, Scope.LOOP, Mailer())

    async with di_test_harness(registry, actors=[send_welcome_email]) as di:
        kwargs = await di.resolve(send_welcome_email)
        assert set(kwargs) == {"mailer"}
        await send_welcome_email(WelcomePayload(address="ada@example.com"), **kwargs)
        assert await di.get(Mailer) is kwargs["mailer"]


asyncio.run(main())
```

`resolve` returns only the resolved dependencies: an `ActorRef`'s `payload`
and `ctx` are the caller's to supply, so they never appear in the result (an
actor that names them differently fails here for the same reason it cannot be
dispatched). Anything else the caller already holds is named in `passthrough=`
and excluded the same way. `get(type_)` looks a provider up by its registered
type — for assertions on the dependency itself — and keeps the static type.

The scope semantics are the worker's: `PROCESS`/`THREAD`/`LOOP` providers are
resolved and cached once at entry, `TRANSIENT` providers are fresh per
resolution, and every registered teardown runs in `TRANSIENT` -> `LOOP` ->
`THREAD` -> `PROCESS` order on return, on exception, and under cancellation.

`actors=` takes a mapping or any iterable of refs, and is validated at entry
together with the caller-registered provider graph: a missing provider,
dependency cycle, or scope violation fails at entry instead of surfacing later
as a confusing resolution error, and your registry is never sealed or mutated,
so one module-level registry serves many tests. Because the harness never
mutates the caller's registry, it does not auto-register worker-injected
built-ins (`Clock`, `WorkerSettings`, `asyncpg.Pool`); tests for actors
injecting any of those must register test providers explicitly on the registry.
`settings=` defaults to a no-DB `WorkerSettings` used only to supply the
default `factory_timeout` (`reload_factory_timeout`), without registering a
`WorkerSettings` provider; `factory_timeout=` overrides that per-factory open
bound. Using the harness after its `async with` block has exited raises
`RuntimeError`.

The harness resolves dependencies; it does not dispatch or execute jobs. For
that, register a stub and drain the in-memory backend (see
[InMemoryBackend](#inmemorybackend)), or claim a real row with
`enqueue_and_dispatch_pg` (see [PG row helpers](#pg-row-helpers)).

---

## Pytest fixtures

Async tests and fixtures need pytest-asyncio configured; the loop scopes
must match what the fixtures below assume:

```ini
# pyproject.toml
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "module"
asyncio_default_test_loop_scope = "module"
```

Pytest fixtures live in `taskq.testing.fixtures`; import them into your
suite's `conftest.py` (or straight into a test module) so pytest can see them.
They are **not** re-exported from `taskq.testing.__init__` to avoid importing
`pytest` and `asyncpg` at the top level.

### Unit-test fixtures (no containers)

| Fixture | Scope | Yields | Notes |
|---|---|---|---|
| `memory_jobs` | function | `InMemoryBackend` | Fresh backend with a `FakeClock` at `2025-01-01 UTC`. Default actors pre-registered. |
| `actor_runner` | function | `ActorRunnerCallable` | Callable that builds a synthetic `JobContext` and invokes the handler, omitting `ctx` when the handler (or `ActorRef`) declares none. Forwards declared `**deps` as DI kwargs. |

```python no-exec — not executed: fragment, names bound by an earlier fence
async def test_with_memory_jobs(memory_jobs: InMemoryBackend) -> None:
    # the ActorRef, not a bare name
    memory_jobs.register_stub(my_actor, lambda p, ctx: {"ok": True})
    ...
```

Passing the `ActorRef` lets the runner resolve the actor's declared payload
model, so every payload is validated against the real schema before the stub
runs. Registering by bare name cannot: the runner falls back to the permissive
`PassthroughPayload` and emits `StubPayloadTypeWarning`, because a green
test over that default would accept payload shapes a production worker
rejects. Register by name only when you pass `payload_type=` explicitly (or
`payload_type=PassthroughPayload` to opt into the permissive default
deliberately).

### The `actor_runner` recipe

`actor_runner` builds the synthetic context and calls the handler directly, so
it needs no backend drain and no containers. It mirrors production dispatch in
the three decisions a handler can depend on: whether `ctx` is passed at all
(the handler's own signature, or the `ActorRef`'s `wants_ctx`), which DI
parameters are injected (only those the handler declares, drawn from the
`**deps` you pass and also exposed as `ctx.deps`), and which job state the
context reports (`job_id`, `attempt`, `snooze_count`, `parent_id`,
`root_job_id`, `cancel_event`).

A complete module, extracted and run as an isolated downstream project so the
recipe is verified exactly as published:

```python no-exec — complete test module; extracted and run as an isolated downstream project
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

The typings line up in both directions: `taskq.testing.JobContext` is a
subclass of `taskq.context.JobContext`, so a handler annotated with the
production class accepts what the fixture passes under strict `pyright` and
`ty`, and a handler annotated with the testing class gets the extra assertion
surface (`deps`, `progress_reports`, `abort_requested`, `children_root_job_id`) without a cast.

### Direct actor unit tests with `make_job_context()`

`actor_runner` owns the invocation when you hand it a handler. A test that
makes the call itself - a parametrised body, a helper the actor and the test
share, a handler shape the fixture does not mirror - builds the same context
from [`taskq.testing.make_job_context`](../api-reference/testing.md#make_job_context):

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

The factory derives what a dispatch would supply: a job id, a cancel event, a
job-scoped logger, the sub-job enqueuer, and the lineage. Passing `backend=`
also adopts that backend's worker identity as `ctx.worker_id` by default and
registers the cancel event. When `job_id` names a running row, the backend's
cancel-poll simulation therefore reaches the context. Omitting `backend=`
leaves the factory with an in-memory backend of its own, and
`await ctx.jobs.enqueue(...)` still writes a real row through it (pass
`backend=` when the test needs to drain or inspect those children).
`parent_id` / `root_job_id` resolve through production `resolve_job_lineage`,
so a descendant, a standalone job, and a legacy child report exactly what they
would under a worker. Because `make_job_context()` leaves ambient
`parent_tags()` contextvars untouched, a direct call whose actor body enqueues
sub-jobs via `ctx.jobs.enqueue(...)` wraps the invocation in
`with parent_tags((), job_id=ctx.job_id, root_job_id=ctx.children_root_job_id):`
(importing `parent_tags` from `taskq` or `taskq.client`) so child rows carry
the same `parent_id` and `root_job_id` markers that production workers and
`actor_runner` stamp across root jobs, marked descendants, and legacy children.

### Integration fixtures (Postgres + Redis containers)

Published by `taskq.testing.fixtures` (import them into your own conftest to
use them):

| Fixture | Scope | Yields | Notes |
|---|---|---|---|
| `jobs_app` | function | `JobsApp(deps, backend)` | Drops/migrates/seeds a per-test schema. |
| `module_pg_schema` | module | `ModulePgSchema` | Per-file schema (worker-qualified hashed name). Migrates + seeds once. |
| `module_pg_pool` | module | `asyncpg.Pool` | Shared pool on the module schema. |
| `module_jobs_app` | module | `JobsApp` | Shared `WorkerDeps` + `PostgresBackend`. |
| `clean_pg_conn` | function | `asyncpg.Connection` | Runs `reset_schema(conn, schema)` before yielding: `truncate_schema` plus the default-actor seed. |
| `clean_jobs_app` | function | `JobsApp` | Truncate + re-seed, then open `WorkerDeps` + backend. |
| `worker_with_running_job` | function | `(worker_id, job_id, conn)` | Pre-created worker + running job on `clean_pg_conn`. |
| `redis_container` | session | `RedisContainer` | Dragonfly v2.0.0 (Redis-compatible wire protocol), started with `--dbnum 1024 --proactor_threads 2 --maxmemory 512mb`. |
| `killable_redis_container` | function | `RedisContainer` | Own Dragonfly container per test, for chaos tests that stop/restart Redis. Never stop the session container. |
| `redis_url` | function | `str` | Per-test URL with a UNIQUE, never-reused logical DB (1-1023) allocated from the invocation's file-backed monotonic counter (unique across all xdist workers). DB 0 is reserved. |
| `module_redis_url` | module | `str` | Unique Redis DB (1-1023) per module. `FLUSHDB` at setup AND on teardown. |
| `clean_redis_url` | function | `str` | `FLUSHDB` before each test. |
| `clean_redis_client` | function | `redis.asyncio.Redis` | Fresh async client on the module DB. |
| `backend_pair` | function | `Backend` | Parametrised `["memory", "pg"]`. The `pg` branch skips unless `@pytest.mark.integration` is set. |

`redis_url_for(container, db)` is a published helper (not a fixture) that
builds a `redis://host:port/{db}` URL for any container.

#### The per-test reset chain

The reset is three layers, each useful on its own; `clean_pg_conn` is the
convenience wrapper over the other two, not a fourth mechanism:

1. `truncate_schema(conn, schema)` truncates every TaskQ table with
   `TRUNCATE ... CASCADE`, resets their triggers, and restores the workflow
   emit-intent rotation singleton. `schema_migrations` is deliberately left
   intact: the database is still migrated, it is just empty.
2. `reset_schema(conn, schema)` is `truncate_schema` followed by
   `seed_actors(conn, schema)`, which re-inserts the default `actor_config`
   rows.
3. `clean_pg_conn` opens a connection on the module's cloned database, calls
   `reset_schema` once before your test, and closes the connection at
   teardown.

Use `clean_pg_conn` unless you need one of the halves: a suite that seeds its
own actor set calls `truncate_schema` and seeds exactly what it wants; a suite
that already holds a connection (a `module_pg_pool` checkout, a worker-aware
fixture) calls `reset_schema` on it. Tables your own `extra_setup` added are
not in TaskQ's truncate list and remain yours to reset.

Do not hand-roll a truncate loop for the taskq tables: a hand-written list
drifts the first time a migration adds a table with a foreign key, and the
failure is a stale row that turns an `INSERT` into an `UPDATE` while every
assertion still passes.

The PG fixtures above request a `pg_dsn` fixture **by name**; it is part of
the contract but is deliberately NOT published (how you provision Postgres is
your call). Consumer contract for defining your own:

- **Name:** must be `pg_dsn`, yielding an asyncpg-friendly DSN string.
- **Scope:** `module` at minimum (per-module databases or schemas; a
  session-scoped DSN to a per-run cluster also works).
- **Exclusivity:** the PG cluster must belong to this test run. Schema names
  are stable across runs (worker-qualified hashes of module path / node id)
  and fixture setup is DROP-first, so two concurrent runs sharing one cluster
  silently drop each other's schemas.

The async fixtures use `pytest_asyncio.fixture` explicitly, so they work
under both `asyncio_mode = "auto"` and `"strict"`. Keep pytest-asyncio's
default loop scopes at `module` (`asyncio_default_fixture_loop_scope` /
`asyncio_default_test_loop_scope`): asyncpg pools are bound to the loop that
created them, so module-scoped fixtures and the tests consuming them must
share one loop per module.

`module_pg_schema` migrates a per-module schema. A suite that would rather
migrate once and clone per module supplies its own `module_pg_schema`
override; see
[PostgreSQL template databases](#postgresql-template-databases) for the
composition and its lifecycle.

For reference, TaskQ's own suite defines these additional fixtures: they are
repo-private, not published:

| Fixture | Scope | Yields | Notes |
|---|---|---|---|
| `pg_container` | session | `PostgresContainer` | Postgres 18 Alpine by default (`TASKQ_TEST_PG_IMAGE` overrides, e.g. the CI matrix's 18/19 legs), `max_connections=1000`. |
| `pg_dsn` | module | `str` | Per-module database on the shared container. Modules using `module_pg_schema` get a clone of the invocation's sealed, pre-migrated template (schema `tq_mod`); modules taking raw `pg_dsn` alone get a blank database. Dropped on module teardown. |
| `settings` | function | `TaskQSettings` | Per-test env via `monkeypatch`, then `TaskQSettings.load()`. |
| `pg_conn` | function | `asyncpg.Connection` | Drops schema before each test. Prefer `clean_pg_conn`. |

On an externally provisioned cluster (`TASKQ_TEST_PG_DSN`), the invocation's
last live worker drops the `tq_inv_*` template it built; persistent
`tq_tpl_*` templates on that cluster are never touched.

```python no-exec — not executed: fragment, names bound by an earlier fence
import pytest


@pytest.mark.integration
async def test_pg_backend(clean_jobs_app: JobsApp) -> None:
    backend = clean_jobs_app.backend
    ...
```

`JobsApp` is a named tuple: access fields as `jobs_app.deps` and
`jobs_app.backend` rather than unpacking.

### Health-socket isolation under xdist

The `health_socket_path` **setting** defaults to the static
`/tmp/taskq_health.sock`, but that value is only what a settings object carries
when nobody configured it. A worker started by the `taskq worker` CLI
substitutes `default_worker_health_socket_path()` — `/tmp/taskq_health_<pid>.sock`
— whenever neither the flag, `TASKQ_HEALTH_SOCKET_PATH`, nor the `.env` cascade
set a path, so two co-located CLI workers do not collide.

An in-process worker built from a settings object does not go through that CLI
step, so it binds whatever the object says — the shared static path by default.
Two such workers sharing one path collide at bind time: startup's stale-socket
check leaves a live connectable socket intact rather than stealing it, so the
loser gets `EADDRINUSE`, logs a `health-server-unavailable` warning, and
continues boot without the Unix health listener (while any independently
configured TCP health listener remains unaffected). Mint a unique path per
worker and pass it at settings construction time:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.health import unique_health_sock_path
from taskq.testing.settings import make_integration_settings

settings = make_integration_settings(
    pg_dsn, HEALTH_SOCKET_PATH=unique_health_sock_path("my_test_module")
)
```

---

## Isolating logging state

TaskQ's logging bootstrap is process-global: `setup_logging()` arms the
`ProcessorFormatter` root handler and the configured flag and sets the shared
events level, while `install_events_level_filter()` mutates the active structlog
processor list in place. `taskq.testing.logging.isolated_logging_state()` (also
re-exported from `taskq.testing`) runs a block against a clean sandbox and
restores the host's exact pre-entry state on exit — by return, by exception,
and across nested blocks — so one test's logging configuration can never leak
into the next or clobber the host application's own setup.

Inside the block the sandbox starts from structlog's built-in defaults: no
bound contextvars, no TaskQ `ProcessorFormatter` handler on the root logger (a
`caplog`/`LogCaptureHandler` stays — it is the
test's own capture surface), `is_logging_configured()` `False`, the events
level `"info"`, and the `"taskq"` logger level `NOTSET`.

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

It imports no `pytest`, database driver, broker, or OTel SDK, so the sandbox is
usable from the lightest unit test. The sandbox is process-global; do not enter
it concurrently from threads or async tasks. The `_logging_configured_guard`
autouse fixture in `taskq.testing.otel` delegates its reset and structlog
lazy-proxy sweep to the same TaskQ-owned helpers, which also keeps a proxy pinned
under `cache_logger_on_first_use` from bypassing a later `capture_logs` window.

---

## OTel test utilities

`taskq.testing.otel` provides a self-contained OTel stack so individual tests
do not need to set up providers, exporters, or patching themselves. These
helpers require the `[otel]` extra (`opentelemetry-sdk`).

### Test tracer

`setup_tracer` creates an in-process `TracerProvider` backed by
`ListSpanExporter` and patches `obs.get_tracer` for the duration of the test:

```python
import pytest
from opentelemetry import trace
from taskq.testing.otel import setup_tracer, ListSpanExporter


async def test_span_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    provider, exporter = setup_tracer(monkeypatch)

    # ... run enqueue or dispatch ...

    consumer = exporter.span_named("process my_actor")
    assert consumer is not None
    assert consumer.kind == trace.SpanKind.CONSUMER
```

`ListSpanExporter` query helpers:

| Method | Returns |
|---|---|
| `span_named(name)` | First `ReadableSpan` with that name, or `None` |
| `spans_named(name)` | All `ReadableSpan` objects with that name |
| `events_on(span_name, event_name)` | All events named `event_name` on the first span named `span_name` |
| `spans_with_kind(kind)` | All spans with the given `SpanKind` |

### Test meter

`setup_meter` creates a per-test `MeterProvider` backed by
`InMemoryMetricReader` and binds every synchronous module singleton in
`taskq.obs._otel` (every counter, histogram, and up-down counter registered in
`taskq.obs._otel._MODULE_INSTRUMENTS`) plus the two per-queue worker capacity
gauges, and patches `get_meter` for call-time instruments:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.otel import setup_meter, counter_value, histogram_points


async def test_metrics_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    reader = setup_meter(monkeypatch)

    # ... run enqueue and dispatch ...

    assert counter_value(reader, "messaging.client.published.messages") >= 1
    assert counter_value(reader, "messaging.client.consumed.messages") >= 1
    assert len(histogram_points(reader, "messaging.process.duration")) >= 1
```

Each patched instrument keeps its production metric name, unit, description,
and bucket boundaries, and synchronous instruments emit no data point until
recorded — so a fresh setup collects nothing and a metric's presence is itself
an assertion. The remaining observable gauges in `taskq.obs._otel` are opted in
per test with `extra_instruments=`, naming canonical metric names (a sequence,
or a `{metric_name: kind}` mapping). Sibling-module import-time instruments
defined outside `taskq.obs._otel` (such as `taskq.notify.*` or `taskq.admin.*`)
are not part of that registry and are not rebound by `setup_meter`. Unknown
names, a declared kind that differs from the registered one, a bare
`str`/`bytes`, and private `_module_attr` spellings all raise before anything
is patched, so a rejected call leaves the module singletons untouched. Opting
in a gauge means its callback runs against whatever process-global its
production writer fills; use `reset_otel_gauge_caches` for that state, as the
autouse guard below does.

Metric query helpers:

| Helper | Returns |
|---|---|
| `collect_metrics(reader)` | All `Metric` objects from the reader |
| `counter_value(reader, name)` | Summed integer value for a counter |
| `counter_data_points(reader, name)` | `list[NumberDataPoint]` for a counter |
| `histogram_points(reader, name)` | `list[HistogramDataPoint]` for a histogram |

### Autouse fixtures

`taskq.testing.otel` exports three `autouse` pytest fixtures imported into
`conftest.py`:

- `_otel_enabled_guard`: snapshots and restores `_otel_enabled` around each test.
- `_otel_gauge_cache_guard`: resets the process-global OTel gauge caches around
  each test.
- `_logging_configured_guard`: resets structlog configuration, removes
  `ProcessorFormatter` handlers, and restores the root and `"taskq"` logger
  levels around each test. The reset and lazy-proxy sweep are the same
  TaskQ-owned helpers `isolated_logging_state()` drives.

They apply suite-wide only when registered through `conftest.py`, as in TaskQ's own
suite; importing another helper from `taskq.testing.otel` does not register them with
pytest. See [Observability: testing observability](observability.md#6-testing-observability)
for the full trace-context-propagation pattern.

---

## Assertions

`taskq.testing.assertions` provides behavioral assertions that query
observable state (job rows, events, spans) rather than implementation
details.

### Job-status assertions

```python no-exec — not executed: fragment, names bound by an earlier fence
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

```python no-exec — not executed: fragment, names bound by an earlier fence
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

```python no-exec — not executed: fragment, names bound by an earlier fence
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

### Async and PG helpers

| Helper | Description |
|---|---|
| `wait_for(event, timeout=2.0)` | Wait for an `asyncio.Event` with test-failure semantics on timeout. |
| `wait_for_condition(condition, *, description, timeout=5.0, poll_interval=0.01)` | Poll a synchronous or async predicate until true; on timeout it fails naming what never became true. |
| `wait_for_job_status(backend, job_id, status, *, timeout=2.0, poll_interval=0.05)` | Poll a backend until the row reaches a status, and return the row. |
| `wait_for_leader(deps, timeout=5.0)` | Wait for the leader event on `WorkerDeps`. |
| `pg_now(conn)` | Return PG's `clock_timestamp()`: use instead of `datetime.now(UTC)` for cutoffs compared against SQL-written rows. |
| `plain_cli_output(output)` | Strip ANSI escapes and collapse whitespace for stable CLI-output assertions. |

Never poll with `asyncio.sleep(...)` in a test: a fixed nap is either slower
than it needs to be or, on a loaded runner, shorter than the work. The two
wait helpers poll on a monotonic deadline and fail with a message that names
the observable, so a timeout says what never happened instead of a bare
assertion later on.

Both are hard-bounded: the whole wait runs inside one `asyncio.timeout_at`
deadline (the sleep is clamped to the remaining budget), so a hung predicate —
an async one that never returns, a backend whose query wedges — fails the test
at the deadline with the descriptive `AssertionError` rather than hanging it.
A `TimeoutError` the predicate or backend raised itself is not the wait
helper's timeout and propagates unchanged, and external cancellation still
arrives as `CancelledError`. `timeout` and `poll_interval` are validated up
front: zero, negative, `NaN`, `inf`, and booleans raise `ValueError` before any
polling, rather than spinning or hanging.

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

---

## Job-row builders

`make_job_row` builds a `JobRow` fixture with sensible defaults for unit
tests that call consumer or backend code directly. Three fields accept an
explicit value when a test needs determinism; omitting each keeps the
default:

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

`make_enqueue_args` is its counterpart for code that takes `EnqueueArgs`
directly (backend methods, scheduler paths). It mints the job id itself, so a
test reads `args.id` instead of importing an id helper:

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

Both builders are plain constructors: pass every field that the assertion
depends on, and let the defaults cover the rest. They exist so a schema change
is a one-line update in the builder rather than an edit in every test.

---

## Chaos testing

`taskq.testing.asyncpg_chaos` provides `ChaosConnection` and `ChaosPool` for
simulating mid-transaction failures in integration tests. The wrapper raises
`ChaosException` on the configured call number, allowing tests to verify that
transaction rollback works correctly when a failure occurs between SQL
statements inside a transaction.

### ChaosConnection

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
from taskq.testing.asyncpg_chaos import ChaosConnection, ChaosException

# Wrap a real connection; raise on the 3rd query call.
chaos_conn = ChaosConnection(real_conn, fail_on_call=3)

async with chaos_conn.transaction():
    await chaos_conn.execute("INSERT ...")  # call 1
    await chaos_conn.execute("UPDATE ...")  # call 2
    await chaos_conn.execute("DELETE ...")  # call 3 → ChaosException
# transaction rolls back; calls 1 and 2 are undone
```

`fail_on_call` counts query methods (`execute`, `fetchrow`, `fetch`,
`fetchval`) in execution order. The exception is raised **before** the query
is sent to PG. Pass `fail_with=` to raise a different exception type (e.g.
`asyncpg.PostgresConnectionError`).

`transaction()` delegates to the real connection so asyncpg's commit/rollback
works correctly when `ChaosException` propagates through
`async with conn.transaction():`.

### ChaosPool

`ChaosPool` is a pool-like object that yields a `ChaosConnection` from
`acquire()`. Point one of the pool fields on the `WorkerDeps` handle at it:
the backend reads `deps.worker_pool`, `deps.heartbeat_pool`, and
`deps.dispatcher_pool` dynamically on every access, so a swap takes effect
without rebuilding the backend (for static pools; a credential reload on a
factory-backed pool replaces the field with a newly built pool). Choose the
pool the method under test actually checks out:

* `deps.worker_pool` — enqueue, terminal writes, reads, sweeps, most methods;
* `deps.dispatcher_pool` — `dispatch_batch` and the other claim-path reads;
* `deps.heartbeat_pool` — `heartbeat_jobs` and `extend_reservation_leases`.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.asyncpg_chaos import ChaosException, ChaosPool

chaos_conn = ChaosConnection(real_conn, fail_on_call=5)
saved_pool = deps.worker_pool
deps.worker_pool = ChaosPool(chaos_conn)
try:
    # ... exercise a backend method that checks out deps.worker_pool ...
    ...
except ChaosException:
    pass  # expected
finally:
    deps.worker_pool = saved_pool
```

A primitive that takes a pool directly needs no swap at all: pass
`pg_pool=ChaosPool(chaos_conn)` to `TokenBucket.acquire`, `SlidingWindow.acquire`,
or the rate-limit registry call.

`ChaosException` carries the `call_number` for debugging. It does not swallow
`CancelledError`, which propagates naturally from the wrapped connection.

### Shortened timing for chaos tests

`shorten_chaos_settings` temporarily reduces heartbeat/lock-lease/grace timing
on `WorkerDeps` so chaos scenarios trigger sweeps quickly:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.settings import shorten_chaos_settings

with shorten_chaos_settings(deps_a, deps_b):
    # heartbeat→1s, lock_lease→4s, grace periods→0
    ...
```

---

## Property-based testing

TaskQ uses [Hypothesis](https://hypothesis.readthedocs.io/) extensively for
invariant testing. Property tests run against `InMemoryBackend` with a
`FakeClock`: Hypothesis controls backend lifecycle, and PG requires
testcontainers so it cannot be reset between examples.

The pattern: build a strategy of operations, drive the backend, and assert a
deterministic invariant holds for every generated input.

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

- Use `@settings(max_examples=200, deadline=None)`: async tests and PG
  latency make Hypothesis's default deadline flaky.
- Use `allow_nan=False, allow_infinity=False` on `st.floats` to avoid
  timedelta edge cases.
- Use `assume()` to exclude ranges where the invariant is ambiguous (e.g. the
  "dead zone" between a snooze and re-dispatch).
- Drive the backend directly (`enqueue`, `dispatch_batch`, `mark_*`) rather
  than through `JobsClient` so strategies map to primitive values.
- `FakeClock` + `backend.advance_clock_to()` makes time-dependent invariants
  fully deterministic.

---

## Integration tests

Integration tests use `testcontainers` to spin up real Postgres and Redis
containers. They are marked `@pytest.mark.integration` so unit-only runs skip
them:

```bash
# Run unit tests only (no containers)
uv run pytest -m "not integration"

# Run integration tests (boots containers)
uv run pytest -m integration
```

### Testcontainers setup

The session-scoped `pg_container` and `redis_container` fixtures boot
Postgres (18 by default; `TASKQ_TEST_PG_IMAGE` overrides the major — the CI
version matrix rides this) and Dragonfly (Redis-compatible) once per pytest
invocation,
one pair shared by every xdist worker of that invocation, and visible to no
other invocation (of this repo or any other):

```python no-exec — not executed: fragment, names bound by an earlier fence
import pytest


@pytest.mark.integration
async def test_real_pg(clean_jobs_app: JobsApp) -> None:
    backend = clean_jobs_app.backend
    # backend is a real PostgresBackend against a migrated, seeded schema
    ...
```

The `clean_jobs_app` fixture truncates and re-seeds the module's PG schema
before each test, then opens `WorkerDeps` + `PostgresBackend`. For Redis:

```python no-exec — not executed: fragment, names bound by an earlier fence
@pytest.mark.integration
async def test_real_redis(clean_redis_client) -> None:
    # clean_redis_client is a fresh redis.asyncio.Redis on a clean DB
    ...
```

### Fast integration-test settings

`make_integration_settings` constructs `WorkerSettings` with short intervals
for bounded test timeouts (heartbeat 0.5s, heartbeat command timeout 0.1s,
lock-lease 3.0s, grace 0.5s). Those tight defaults target fast in-process
tests against tmpfs-backed Postgres, where a heartbeat tick's round trips
complete in single-digit milliseconds and the cascade floor is met at
`max(0.5, 0.1) + 4 * (0.5 + 0.1) = 2.9 <= 3.0`. The schema name defaults to
a **per-call unique** `tq_<token>` so concurrent callers on a shared database
can never clobber each other; pass an explicit `schema_name=` when you need a
deterministic name:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.settings import make_integration_settings

settings = make_integration_settings(pg_dsn, schema_name="tq_test")
```

A containerised or disk-backed Postgres under a loaded CI runner needs more
headroom: the same six-round-trip tick can exceed a 0.1s command budget on a
healthy worker, and the `(max_heartbeat_failures + 1)`-th consecutive timeout
self-isolates it. If you build worker env dicts for that tier, set
`TASKQ_HEARTBEAT_COMMAND_TIMEOUT` to at least `0.5` alongside
`TASKQ_LOCK_LEASE >= 8.0`, and validate the dict with
`WorkerSettings.load_from_dict(...)` so an incoherent timing override fails at
fixture setup rather than inside the container.

### The fast-integration composition: containers, template clones, and one live worker

This is the complete fast-integration stack: one Postgres container and one
Redis container per xdist worker, one sealed template per worker, one cloned
database per module, a `reset_schema` per test (through `clean_pg_conn`), and
a real worker per test that requests one, started after the reset and stopped
before the next one. The composition owns its containers, so it needs no
external DSN or ambient environment configuration (configure `asyncio_mode = "auto"`
and the `module` loop scopes in `pyproject.toml` / `pytest.ini` as shown under
[Pytest fixtures](#pytest-fixtures)). Each process mints a run token by default.
Set `TASKQ_TEST_RUN_TOKEN` to a fresh, invocation-unique value inherited by
every xdist worker when external cleanup tooling needs one common label; the
recipe accepts arbitrary text because it hashes the value.

```python no-exec — fast integration conftest using testcontainers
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
`actor_registry`, the mapping of actor name to `ActorRef` the worker dispatches
from. Your suite supplies it as a fixture of that name. A module built on the
composition looks like this — a real enqueue → dispatch → execute →
terminal-write round trip, plus the per-test reset and the `create_worker`
PG helper:

```python no-exec — complete test module; extracted and run as an isolated downstream project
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

Both modes are safe. Serially, the session fixture builds one template and
each module clones it. Under `pytest -n auto`, every worker process owns its
own containers, its own `template_prefix` (the worker id is in it), its own
template, and its own module clones, so no two processes can touch the same
database. Per-test isolation is the same `reset_schema` chain in both modes.

The worker is per test on purpose. A live worker keeps a maintenance loop and
a heartbeat running against the schema, and neither is quiescable through a
public API; resetting under it would leave the suite racing a multi-table
`TRUNCATE` against the worker's own multi-table writes. Booting the worker
after the reset costs a sub-second startup per test and removes the race
entirely.

Latency is dominated by the first test in a session: container boot plus one
migration set. Every later module pays only a template clone, and every later
test pays the reset plus the worker boot. That clone is cheap but not free in
WAL terms: PostgreSQL's default `STRATEGY = WAL_LOG` writes the template's
blocks to the write-ahead log, so each clone costs roughly the template's size
in WAL — see [Reuse, pruning, and WAL volume](#reuse-pruning-and-wal-volume).

### Embedded worker readiness

`ready_event` is what makes the `live_worker` fixture above safe. It is set
after all required bootstrap work has finished (pool open, worker
registration, actor and queue capacity sync, rate-limit and reservation sync,
cron registration and convergence, isolated process-pool warm-up, and
health/metrics listener startup when health is enabled) and every long-lived
sibling task has been spawned. It is raised synchronously, with no intervening
`await`, so a waiter never observes a half-started worker.

Polling the database or sleeping cannot tell you that bootstrap finished, and
a startup failure before the live loop leaves a naive waiter hanging. Wait on
the event against the worker task with `FIRST_COMPLETED`, as `live_worker`
does, so a boot that raises surfaces its own exception through the completed
worker task instead of parking the suite until the timeout.

The event does **not** promise that the first heartbeat has landed, so
`/ready` can still answer `503` for a beat afterwards; probe `/live` when you
need to confirm that a health listener is serving. And because
`worker_main_async` runs until cancelled, a fixture that requires a live
worker must also reject a worker task that finished before the workload ran
(the `live_worker` fixture raises rather than yielding a finished task).
The synchronous `worker_main` has no `ready_event`: it owns its loop and
returns only once the worker is done.

### PG row helpers

`taskq.testing.pg` provides helpers for creating test fixtures directly in PG:

| Helper | Description |
|---|---|
| `create_pending_job(conn, schema, ...)` | Insert a pending job row. |
| `create_running_job(conn, schema, worker_id, ...)` | Insert a running job row, optionally seeded with an actor, queue and progress snapshot ([running-job seeds](#running-job-seeds)). |
| `setup_running_job(conn, schema, *, worker_id=None, ...)` | Insert worker + running job, returns `(worker_id, job_id)`; the worker is registered on the seeded queue. |
| `create_workered_running_job(conn, schema, *, worker_id=None, ...)` | The same helper as `setup_running_job`, accepting any `create_running_job` option through a passthrough signature. |
| `create_worker(conn, schema, worker_id, *, queues=None, last_seen_at=None)` | Insert a worker row; `queues` defaults to `["default"]` (an explicit empty sequence is preserved, and a bare string is rejected rather than split into characters), `last_seen_at` must be timezone-aware when given, and omitting it stores the database's `now()`. |
| `seed_actors(conn, schema, *, actors=None)` | Seed `actor_config` rows for actor names or `ActorRef`s. An `ActorRef` seeds every persisted column it declares: queue, `max_concurrent`, `max_pending`, `result_ttl`, `metadata`, and the retry policy (contract and curve), so a worker booting with the default `capacity_owner="operator"` finds its own row instead of an operator override and metadata drift. A plain name seeds the minimal default-queue row (`max_concurrent=NULL`, NULL retry curve). `None` seeds `DEFAULT_ACTORS`, and an empty sequence seeds nothing. Bare strings/bytes, mappings, invalid element types, and one name declared with differing persisted columns raise before any SQL runs, and existing rows are never overwritten. |
| `reset_schema(conn, schema, *, actors=None)` | Truncate all tables (FK-safe CASCADE) + re-seed with the same `actors` contract; the actor set is resolved, and its metadata validated, before the truncate. |
| `truncate_schema(conn, schema)` | Truncate all tables. |
| `enqueue_and_dispatch_pg(backend, worker_id=None, *, actor="test_actor", queue="default", ...)` | Enqueue and claim one job through `PostgresBackend.dispatch_batch` (in `taskq.testing` / `taskq.testing.jobs`), creating a worker row on `queue` and returning `(job_id, worker_id)`. Requires an `actor_config` row for `(actor, queue)`: `"test_actor"` on `"default"` is in `DEFAULT_ACTORS`, while custom actors or queues must be seeded first via `seed_actors(...)` or `reset_schema(..., actors=[...])`. |
| `get_job_triple(conn, schema, job_id)` | Fetch a job's row, its `job_attempts` rows, and its `job_events` rows as one `JobTriple`. |
| `prune_terminal_jobs(conn, schema="taskq", ...)` | Run the leader's real archive-and-delete prune; see [Terminal-job retention](#terminal-job-retention). |
| `DEFAULT_ACTORS` | Default actor names seeded for tests. |

#### Running-job seeds

All three running-job helpers take `actor="test_actor"`, `queue="default"`,
`progress_state=None` and `progress_seq=0`, so a suite that needs a running
job at a known progress point seeds it through the helper instead of writing
its own `INSERT INTO ... .jobs`. Use it for the poll and stream consumers of
`taskq.web.progress`:

```python no-exec not executed: a fragment, conn and schema come from the integration fixture
from taskq.testing.pg import setup_running_job

worker_id, job_id = await setup_running_job(
    conn,
    schema,
    actor="reporting_actor",
    queue="reporting",
    progress_state={"step": 3, "pct": 75},
    progress_seq=3,
)
```

- `actor` and `queue` must be `str` (`TypeError` otherwise). An empty or
  whitespace-only actor, an actor containing a NUL or lone surrogate, an actor
  past the 255 character bound the actor declaration applies, and a queue the
  canonical queue-name rule rejects all raise `ValueError`.
- `progress_state` must be a mapping or `None` (`TypeError` otherwise). `None`
  seeds the empty JSON object the `jsonb NOT NULL` column defaults to, never
  SQL `NULL`. The mapping is copied and serialized before any SQL runs, so a
  NUL or a value no JSON encoding accepts is refused there and the caller's
  mapping is neither mutated nor aliased into the row.
- `progress_seq` must be a non-`bool` `int` (`TypeError` otherwise) in the
  signed `bigint` range `0..2**63-1` (`ValueError` outside it), the domain of
  the column after migration `01.00.20_03`.
- Seed validation treats state and sequence independently: an empty state with
  a non-zero sequence, or a non-empty state with sequence 0, both seed fine.
  For SSE reconnect replay, `taskq.web.progress` still requires
  `progress_seq > Last-Event-ID`.
- `setup_running_job` and `create_workered_running_job` register the worker on
  `[queue]`, so `workers.queues` matches the job. The seed is validated before
  the worker row is written, so an invalid seed never leaves an orphan worker.
- No helper seeds `actor_config`. Call `seed_actors(...)` (or
  `reset_schema(..., actors=[...])`) when the test then dispatches the job
  through the claim CTE.

#### Terminal-job retention

`prune_terminal_jobs` runs the maintenance leader's real archive-and-delete
prune against a migrated schema. Integration tests that assert retention,
archiving, or actor-specific windows use it instead of importing
`taskq.worker._leader_shared` (an asyncpg-importing private module) or
hand-writing an approximation of the SQL:

```python no-exec — not executed: fragment, conn and schema come from the integration fixture
from datetime import timedelta

from taskq.testing.pg import prune_terminal_jobs

# No retention arguments: eligible terminal rows are archived immediately.
result = await prune_terminal_jobs(conn, schema)

# Production-shaped windows for one status and one actor.
result = await prune_terminal_jobs(
    conn,
    schema,
    retention_per_status={"succeeded": timedelta(hours=1)},
    archive_retention=timedelta(days=7),
    actor_overrides={"reporting_actor": timedelta(minutes=10)},
)
assert result.by_status == {"succeeded": 1}
```

It returns `taskq.types.PruneResult` (`total_deleted`, `archived`, `by_actor`,
`by_status`, `cutoffs`, `duration_ms`) and runs the leader's bounded,
self-committing batches under a server-side `statement_timeout`. Called
inside an open transaction its batches become savepoints of it and the
caller's rollback discards them. The leader's workflow root/liveness holds
still apply.

`retention` and `retention_per_status` are mutually exclusive; with neither,
every terminal status gets `timedelta(0)`. A terminal status absent from
`retention_per_status` keeps `DEFAULT_PRUNE_RETENTION` (30 days), and omitting
`archive_retention` defaults to `DEFAULT_ARCHIVE_RETENTION` (365 days, matching
`WorkerSettings.archive_retention_period`). Negative windows, unknown statuses,
and passing both retention arguments raise `ValueError` before any SQL runs.

`PruneResult` and `ArchiveExpiryResult` live in the driver-free `taskq.types`
module and are re-exported unchanged from `taskq.testing` and
`taskq.testing.pg`, so importing the helper (and introspecting its type
hints) never loads the asyncpg driver.

### Two-pod / chaos scenarios

`_open_two_pg_workers` (in `taskq.testing.fixtures`) opens two independent
`WorkerDeps` + `PostgresBackend` instances against the same schema for
two-pod leader-election and chaos-kill tests. It does not start the leader
loops; callers construct `MaintenanceLeader` themselves with different
initial states.

### xdist isolation

Integration tests are grouped by module via the `pytest_collection_modifyitems`
hook in `conftest.py`, which assigns `xdist_group(name=<module basename>)` to
every integration test without an explicit group (see `pyproject.toml` for the
`--dist=loadgroup` setting). That hook runs with `tryfirst=True` because
xdist's worker-side hook only schedules groups it can see: pluggy runs
equal-priority hook implementations in reverse registration order, so a
priority-less hook injects its markers after xdist has already read them.

Grouping the injected per-module groups is defense-in-depth and efficiency,
not a correctness requirement: every module-scoped name is already
worker-qualified (schema names hash in the xdist worker id, per-module
database names likewise, and Redis DBs are drawn from an invocation-wide
file-locked counter that every worker of the run shares), and each worker's
`pg_dsn` teardown drops only its own worker-distinct database (the
`DROP DATABASE ... WITH (FORCE)` targets that name, never another worker's).
So a module accidentally split across workers would get distinct resources
rather than clobbering. What grouping prevents is the duplicated
create/migrate/drop work and doubled connection pressure of such a split.
An explicit `xdist_group` can express an affinity the injected module group
cannot: the two `listen` modules share one group because they hold the same
fixed LISTEN channels on the shared database. Those declarations are
load-bearing rather than an optimisation, so the hook leaves them alone.

---

## PostgreSQL template databases

Every module that applies the migrations from scratch pays for the whole
migration set before its first test. `taskq.testing.template` builds that
schema once in a *template* database, seals it, and clones it per module with
`CREATE DATABASE ... TEMPLATE`; each clone is already migrated and, when
requested, seeded, and costs a database copy instead of a migration replay.

The template's name is a fingerprint of everything that determines its
contents: the migration set with its rendered checksums, the schema name,
the seeded actor set (the default names, your exact `actors` collection, or
nothing when neither is requested), an `extra_fingerprint`
you supply for any additional setup, and any non-default `phase`,
`base_template`, `owner`, or `migrate_role`. A `migrate_dsn` supplied
without an explicit `migrate_role` contributes its URI username as the
effective role, so templates built by different migration roles never share
a name. With the default prefix, the
same inputs derive the same name in every process and every run, so a
cluster that already holds the template serves the next run. Changed inputs
derive a different name, so an existing template can never serve stale
contents.

```python
from taskq.testing.template import migration_fingerprint, template_db_name

print(migration_fingerprint(schema="taskq", seed_default_actors=True))
print(template_db_name(schema="taskq", seed_default_actors=True))
```

### Seeding a custom actor set

`actors=` takes a `Sequence` of actor names or `ActorRef` instances (such as a
`list` or `tuple`) and seeds that exact set instead of the default names. A
plain name seeds a minimal default-queue row, and an `ActorRef` from
`@actor(...)` seeds its declared actor configuration (queue, capacity,
`result_ttl`, metadata, and retry policy), so a configured actor needs no
hand-written SQL:

```python no-exec (fragment; names bound by an earlier fence)
from pydantic import BaseModel

from taskq import actor
from taskq.testing.pg import DEFAULT_ACTORS
from taskq.testing.template import create_migrated_scratch_db


class BillingPayload(BaseModel):
    account_id: str


@actor(name="billing_actor", queue="billing", max_concurrent=4)
async def billing_actor(payload: BillingPayload) -> None:
    del payload


custom_actors = [*DEFAULT_ACTORS, billing_actor]
scratch_dsn = await create_migrated_scratch_db(
    admin_dsn,
    f"tq_sc_{RUN_TOKEN}_billing",
    actors=custom_actors,
)
```

The set is exact, not additive: `DEFAULT_ACTORS` only appears because the
example includes it. Leaving `actors=None` without `seed_default_actors=True`
leaves the template unseeded (unlike `reset_schema(actors=None)` and
`seed_actors(actors=None)`, which seed `DEFAULT_ACTORS`). Order and duplicates
do not matter, so the same set in another order reuses the same template. The
whole persisted row is part of the fingerprint: a plain name seeds the minimal
default-queue row (no capacity, no metadata, `NULL` retry curve), while an
`ActorRef` seeds its declared queue, capacity, `result_ttl`, metadata, and
retry policy, so a bare name and an `ActorRef` for the same actor derive
different templates even when both use the `"default"` queue. Two
declarations that persist identical rows (metadata in another key order, an
omitted versus explicitly `None` capacity, or a differing code-only policy such
as `capacity_owner`) derive the same template. An empty sequence seeds
nothing and derives the same name as omitting `actors`. `actors` cannot be
combined with `seed_default_actors=True`: pass `actors=[*DEFAULT_ACTORS, ...]`
as above to seed the defaults alongside extras. A bare `str`/`bytes` value, a
mapping, an element that is neither a name nor an `ActorRef`, or one name
declared with differing persisted columns is rejected before any connection
opens. When chaining onto a `base_template` that already contains a row for a
requested actor that differs in any persisted column (including metadata, the
retry curve, and the retry contract), the build fails closed with `ValueError`
naming the actor and the differing columns rather than sealing a template whose
rows contradict its name; that guard also covers `seed_default_actors=True`.

For teardown, prefer retaining the template name returned by
`ensure_migrated_template_db` and passing it directly to `drop_template_db`.
When using `create_migrated_scratch_db` and re-deriving the template name with
`template_db_name` for teardown, reuse the same materialized `list` or `tuple`
(such as `custom_actors` above) across both calls; never pass an exhausted
iterator, which would derive the unseeded template name instead of the template
the build created. When combining a custom-seeded template with per-test resets,
pass the same actor sequence to [`reset_schema(..., actors=...)`](#the-per-test-reset-chain)
so per-test resets preserve those custom rows rather than replacing them with
`DEFAULT_ACTORS`.

### Minimal downstream conftest recipe

The published `module_pg_schema` hashes a per-module schema name and calls
`apply_pending`. A suite that clones a pre-migrated database overrides it with
the schema the template already carries, and keeps `clean_pg_conn` for the
per-test reset. Set `TASKQ_TEST_PG_DSN` to the administrative URI and
`TASKQ_TEST_RUN_TOKEN` to a fresh, invocation-unique value inherited by every
xdist worker; the value may be arbitrary text because the recipe hashes it:

```python no-exec — not executed: a complete conftest.py file, not a fragment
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

The override yields the published `ModulePgSchema`, so every fixture built on
it (`clean_pg_conn`, `module_pg_pool`, `module_jobs_app`, ...) keeps working
unchanged. Fixtures that request `pg_dsn` directly (`jobs_app`,
`backend_pair`) still need a `pg_dsn` provider of your own; point it at the
clone or at a database you provision separately. `clean_pg_conn` truncates
TaskQ's tables and reseeds `DEFAULT_ACTORS` before each test; tables your own
`extra_setup` adds are yours to reset. The scratch database name is
caller-owned and must not start with a protected template prefix:
`create_migrated_scratch_db` refuses a `db_name` in the configured
`template_prefix` namespace *and* in the persistent `tq_tpl_` namespace
(`DEFAULT_TEMPLATE_PREFIX`) alike, while `drop_scratch_db` always protects
`DEFAULT_TEMPLATE_PREFIX` in addition to any caller-supplied
`protected_prefixes` — the recipe's `protected_prefixes=(template_prefix,)`
extends, never replaces, persistent-template protection, and a bare string
passed as `protected_prefixes` is rejected as a `TypeError`.
`drop_scratch_db` also refuses built-in databases, the connection's own
database, and any database marked as a template. `template_db_name` appends
a 32-character fingerprint, so the prefix must leave room inside
PostgreSQL's 63-byte identifier limit; an over-long name is rejected rather
than truncated. The library's own suite runs this composition as an isolated
downstream pytest project, including the teardown assertions.

Read the recipe's pieces separately:

* `create_migrated_scratch_db` ensures the template, clones it into
  `db_name`, and returns a DSN for the clone that preserves every other part
  of `admin_dsn` (credentials, multi-host list, port, SSL/query parameters).
  A clone that collides with a live session on the template is retried
  boundedly on SQLSTATE 55006; foreign sessions are never terminated.
* `drop_scratch_db` is the clone's teardown, safe to repeat.
* `drop_template_db` is the template's teardown. It clears `IS_TEMPLATE`
  before dropping so a sealed template can be removed, and it refuses a name
  that does not start with `expected_prefix`. If the drop statement itself
  fails, a template that was sealed is re-sealed best effort (a restore
  failure is logged, never raised), so a transient failure cannot leave an
  intact template looking like a crashed partial build.

### Migration phases and sealed template chaining

`phase` restricts which bundled migrations a build applies: `None` (the
default) applies all of them, `"pre"` and `"post"` apply only that phase.
A suite that mirrors the rolling-deploy posture can therefore build a
pre-only template, test against that state, and chain a post template on top
instead of replaying the whole migration set for each variant.

`base_template` layers the build on an existing sealed template instead of
the pristine `template0`. Any database marked `IS_TEMPLATE = true` with
`ALLOW_CONNECTIONS = false` is accepted; the site-mutable `template1` and
the cluster's own `postgres` database are rejected. A custom base is cloned
through the same bounded SQLSTATE 55006 retry as a scratch clone, and the
child holds its own files once sealed: dropping the base leaves a sealed
child intact and reusable.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.template import ensure_migrated_template_db

pre_template = await ensure_migrated_template_db(admin_dsn, schema="taskq", phase="pre")
post_template = await ensure_migrated_template_db(
    admin_dsn,
    schema="taskq",
    phase="post",
    base_template=pre_template,
    seed_default_actors=True,
)
```

Two chaining rules keep a template's name honest about its contents:

* `phase="post"` with the default `base_template="template0"` is refused
  before any connection opens. A post migration may only run after its
  same-version pre counterpart, so a post-only template has to be chained
  onto a base that already carries the pre migrations.
* A `phase="pre"` build on a custom base is refused when that base's
  `{schema}.schema_migrations` ledger already records a `:post` migration;
  the resulting template would contain migrations a pre-phase template must
  not have.

### Multi-role templates and least-privilege ownership

By default the administrative connection both manages the database lifecycle
and runs the migrations, so every migrated table, index, and function in the
template's schema is owned by the administrator. A suite that runs migrations
as a separate least-privilege role keeps the lifecycle on `admin_dsn` and
passes a second connection:

* `migrate_dsn` opens the migration session. `apply_pending`, actor seeding,
  and `extra_setup` run on it, so the objects they create are owned by that
  session's effective role instead of the administrator.
* `migrate_role` names the effective role the migration session must use. When
  it is omitted, the role is the DSN's decoded URI username. Either way the
  build asserts `SELECT current_user` against it before any migration runs; a
  session whose effective role differs fails closed, and the partial target is
  removed rather than left looking complete. This checks the role that owns the
  objects, which can differ from the authenticated user when the session sets
  `ROLE`. The role name is compared, never interpolated into SQL, and no DSN,
  password, or decoded userinfo ever appears in an error or a log line.
* `pre_migrate_setup(conn, schema)` runs under the administrator before the
  migrations and establishes what a fresh database does not inherit: a
  `GRANT ... ON DATABASE` the migration role needs, and the
  `ALTER DEFAULT PRIVILEGES` that decide who may read the tables it creates.
  With `migrate_dsn` it runs on a short-lived admin connection that closes
  before the migration connection opens; without one it shares the single
  admin template connection. `extra_fingerprint` is required whenever
  `extra_setup` or `pre_migrate_setup` is supplied, because either hook
  changes the template's contents.
* `owner` sets the template database's owner. `create_migrated_scratch_db`
  spells the same input `template_owner`, and its `scratch_owner` sets the
  clone's owner instead. Owner names are plain unquoted PostgreSQL
  identifiers (`[A-Za-z_][A-Za-z0-9_]*`, at most 63 bytes), because the build
  interpolates them into `OWNER` DDL.

```python no-exec — not executed: fragment, names bound by an earlier fence
async def grant_migration_privileges(conn: asyncpg.Connection, _schema: str) -> None:
    grant = await conn.fetchval(
        "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
        "app_migrate",
    )
    await conn.execute(str(grant))


template = await ensure_migrated_template_db(
    admin_dsn,
    schema="taskq",
    owner="app_template_owner",
    migrate_dsn=migrate_dsn,
    migrate_role="app_migrate",
    pre_migrate_setup=grant_migration_privileges,
    extra_fingerprint="app-migrate-role-v1",
)
```

### Per-test clones, `scratch_owner`, and `post_clone_setup`

`clone_scratch_db(admin_dsn, db_name, *, template_db, ...)` is the narrow
entry point for a suite that built its templates once: pass the sealed name
`ensure_migrated_template_db` returned and nothing else template-related.
It validates the target name, prefix, source, owner, retry bound, and timeout
before connecting, requires the source to be sealed, and fails closed on an
existing target instead of dropping or reusing it. A clone that collides with
a live session on the template is retried boundedly on SQLSTATE 55006;
foreign sessions are never terminated.

`owner` sets the scratch database's owner. `post_clone_setup(admin_conn, db_name)`
runs on the administrative connection once the clone exists, so
the database-level state PostgreSQL does not copy from a template - a
`GRANT ... ON DATABASE`, an `ALTER DATABASE ... SET search_path` - is
re-applied to every clone. If the hook fails or is cancelled, the new
database is dropped through a fresh bounded connection and the original error
propagates unchanged. That cleanup is best effort: an ordinary cleanup
failure or its own timeout is reported once as
`scratch-db-setup-cleanup-failed` with `database`, `host`, and `error_type`
only, while external cancellation or a process-control signal during cleanup
propagates and replaces the earlier error. `create_migrated_scratch_db`
accepts the same `scratch_owner` and
`post_clone_setup` for the one-shot path and delegates its cloning to
`clone_scratch_db`, so both entry points share one clone and cleanup
contract.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.template import clone_scratch_db


async def apply_database_state(conn: asyncpg.Connection, db_name: str) -> None:
    grant = await conn.fetchval(
        "SELECT format('GRANT CONNECT ON DATABASE %I TO %I', $1::text, $2::text)",
        db_name,
        "app_test_reader",
    )
    await conn.execute(str(grant))
    setting = await conn.fetchval(
        "SELECT format('ALTER DATABASE %I SET search_path = %I, public', $1::text, $2::text)",
        db_name,
        "taskq",
    )
    await conn.execute(str(setting))


scratch_dsn = await clone_scratch_db(
    admin_dsn,
    "tq_sc_per_test_0123456789ab",
    template_db=template,
    owner="app_scratch_owner",
    post_clone_setup=apply_database_state,
)
```

### Blocked-drop diagnostics

`drop_scratch_db` and `drop_template_db` emit one structured warning when
`DROP DATABASE` is blocked, so a CI teardown failure names the sessions that
hold the database instead of arriving as a bare exception. Diagnostics run
only for the three failures a held-open database produces: SQLSTATE 55006
(`ObjectInUseError`) reports `reason="in_use"`, while `TimeoutError` and
`QueryCanceledError` report `reason="timeout"`. Any other failure - a
permission error, a malformed name - opens no diagnostic connection.

The snapshot uses a fresh connection (the one whose drop failed may be
aborted or out of time), bounded as a whole by
`min(2.0, operation_timeout_secs)`, and emits `database-drop-blocked` with
`operation` (`scratch` or `template`), `reason`, `database`, `host`,
`sessions`, `session_count`, and `session_limit`. Each session record carries
`pid`, `usename`, `application_name`, `state`, `wait_event_type`,
`wait_event`, `backend_type`, `xact_start`, `state_change`, and
`blocking_pids`. Database-sourced strings are reduced to one 120-character
line, so a hostile application name cannot forge a multi-line log record; SQL
query text, query ids, and client addresses are never selected or logged. If
the snapshot itself fails or runs out of time, a single
`database-drop-diagnostics-failed` warning names only the exception type and
the original drop error still propagates; external cancellation or a
process-control signal during the snapshot propagates instead, because it is
control flow rather than a diagnostic outcome. Before reporting,
`drop_template_db` attempts to restore the template's seal; a restoration
failure is logged without replacing the original drop error.

### Assembled downstream recipe

A real suite that needs every capability composes them once: a session-scoped
phase chain built with the migration role, per-module and per-test clones of
the sealed post-phase template, database-level state re-applied by
`post_clone_setup`, and teardown of every database the session created.

```python no-exec — not executed: a complete conftest.py file, not a fragment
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

The session fixture drops the post-phase child before the pre-phase base. The
child holds its own files after sealing, so either order is safe, but
removing the dependent name first keeps a crashed teardown's leftovers
explicable from `pg_database` alone. The library's own suite runs this
composition as an isolated downstream pytest project in both serial and
`-n 2` xdist modes, including the teardown assertions; the same harness runs
the minimal recipe above.

Roles and credentials are cluster bootstrap, not fixture work: the recipe
expects `TASKQ_TEST_PG_DSN` (the administrative URI), `TASKQ_TEST_MIGRATE_DSN`
(the least-privilege migration role's URI), `TASKQ_TEST_RUN_TOKEN`, and the
role names `TASKQ_TEST_MIGRATE_ROLE`, `TASKQ_TEST_TEMPLATE_OWNER`,
`TASKQ_TEST_CHILD_TEMPLATE_OWNER`, `TASKQ_TEST_SCRATCH_OWNER`, and
`TASKQ_TEST_READER_ROLE` to exist. A suite that creates those roles itself
must do so on a disposable cluster: roles are cluster-wide, so `CREATE ROLE`
on the cluster shared by parallel test workers changes state every worker
sees.

### `extra_setup` and `extra_fingerprint`

`extra_setup` runs on the template connection after the migrations and
before sealing, so its effect ships inside every clone:

```python no-exec — not executed: the body of the extra_setup callback passed to module_pg_schema above
async def install_extensions(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
```

The callback must be deterministic - no wall-clock stamps, random
identifiers, or connection-specific state - and must not close or keep the
connection it is handed. Its inputs belong in `extra_fingerprint`: the helper
cannot verify contents, so a changed setup without a changed fingerprint
silently reuses the older template. Bump the fingerprint whenever the setup
changes. The callback runs as the role in `admin_dsn` - or as the
`migrate_dsn` role when a separate migration connection is configured - so
creating an extension needs a role the test cluster allows to do so.
`pre_migrate_setup` is held to the same fingerprint rule.

PostgreSQL copies a template's in-database objects and their ACLs, not its
database-level state:

* `ALTER DATABASE ... SET` settings and database-level `GRANT`s are **not**
  copied from the template. Re-apply them in the clone's setup.
* Schema ownership and in-database grants **do** travel with the template. A
  template meant for a second role must grant that role access inside
  `extra_setup`, and the grant belongs in the fingerprint.
* Roles and tablespaces are cluster-wide, so clones share them.

### DSN and lock scope

`admin_dsn` must be a PostgreSQL URI pointing at a *direct* connection. A
transaction-mode pooler may move consecutive statements onto different
sessions, which breaks the session advisory lock, `CREATE DATABASE`, and the
template seal; use the database's own address. The URI needs a network host
(`postgresql://user:pass@host:5432/postgres`); a host-less socket form is
rejected even though the driver could dial it, and so is a socket path in any
host of a multi-host list - the driver dials each fallback in turn.

PostgreSQL scopes session advisory locks to the database the session is
connected to. Every process that shares templates must therefore pass an
`admin_dsn` for the **same** database on the cluster - a cluster's `postgres`
database is the natural choice. Two first builds issued from different
databases of one cluster are not serialised; the sealed template they produce
remains reusable.

Every entry point that takes the template build lock
(`ensure_migrated_template_db`, `create_migrated_scratch_db` through it, and
`drop_template_db`) bounds its work two ways: `lock_timeout_secs` bounds the
wait for the lock, and `operation_timeout_secs` bounds every connection and
statement — connect, build, clone, drop. `create_migrated_scratch_db` and
`ensure_migrated_template_db` expose both knobs (both default to 120 s);
`drop_template_db` exposes both with shorter teardown defaults
(`lock_timeout_secs=60.0`, `operation_timeout_secs=30.0`), and
`drop_scratch_db` takes no lock and exposes only `operation_timeout_secs`.
Because the lock wait runs as a statement on the admin connection, the
effective wait bound is `min(lock_timeout_secs, operation_timeout_secs)`: a
slow-migration build that raises `operation_timeout_secs` does not extend the
lock wait, and a caller that wants to fail fast on contention lowers
`lock_timeout_secs` on its own.

### Reuse, pruning, and WAL volume

Both recipes above are *invocation-scoped*: the run token qualifies the
template name, the xdist worker id gives each worker its own template and
scratch namespace, and each worker's session teardown removes only what that
worker built. That is the right default for an ephemeral cluster or when
several runs share one cluster.

A *persistent* deployment instead keeps the default `tq_tpl_` prefix and
omits the session prune, so every run reuses one sealed template per
fingerprint. Templates then accumulate one database per distinct fingerprint;
prune the ones you no longer need explicitly:

```python no-exec — not executed: fragment; list and prune stale templates with your own policy
from taskq.testing.template import DEFAULT_TEMPLATE_PREFIX, drop_template_db

await drop_template_db(
    admin_dsn,
    "tq_tpl_0123456789abcdef0123456789abcdef",
    expected_prefix=DEFAULT_TEMPLATE_PREFIX,
)
```

Size the disk and WAL budget on a persistent cluster. PostgreSQL 18's
`CREATE DATABASE ... TEMPLATE` defaults to `STRATEGY = WAL_LOG`, which writes
the template's blocks to the write-ahead log. That is what lets concurrent
clones proceed without a checkpoint or clone-wide serialisation, and it means
each clone writes roughly the template's size to WAL. With archiving or
replication slots configured, that traffic is part of the cluster's WAL
volume, not a read-only copy.

### Process-local caches keyed by schema

Cloned databases in one pytest process usually share one schema name, so
process-global caches keyed by schema name can outlive the database they
describe. The workflow engine keeps two: the emit sweep cursor and the emit
capability verdict, both keyed by schema. TaskQ's own suite clears them at
module boundaries for exactly this reason. If your suite runs workflow code
across modules, either give each cloned database a schema name of its own
(which means one template per name) or clear the schema-keyed caches between
modules the way TaskQ's harness does; reusing one schema name across cloned
databases is safe only while nothing in the process remembers it.

### TimescaleDB

A template built with TimescaleDB and cloned by this helper works, including
concurrent clones and hypertables. One requirement: TimescaleDB starts a
background worker session in every database that carries the extension, and
a template must have no other session when it is cloned. Keep the workers
out of the template by setting the database-level `timescaledb.restoring`
setting **before** `CREATE EXTENSION` in `extra_setup`:

```python no-exec — not executed: the TimescaleDB arm of an extra_setup callback
async def install_timescale(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(
        "DO $$ BEGIN EXECUTE format("
        "'ALTER DATABASE %I SET timescaledb.restoring = on', current_database()); END $$"
    )
    await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
```

The setting is not copied to clones, so they run with normal background
workers. Verified against the pinned `timescale/timescaledb:2.32.1-pg18`
image in the library's own timescaledb coverage.

---

## See also

- [Actors: testing actors without a database](actors.md#testing-actors-without-a-database): `InMemoryBackend` + direct invocation
- [Rate Limiting: testing rate limits](rate-limiting.md#testing-rate-limits): `backend="memory"` + `FakeClock`
- [Observability: testing observability](observability.md#6-testing-observability): `setup_tracer`, `setup_meter`, trace-context propagation
- [API Reference: Testing](../api-reference/testing.md): full `taskq.testing` API surface
- [Workers](workers.md): worker lifecycle, `WorkerDeps`, maintenance leader
- The fleet demo (`examples/fleet_demo/`): a runnable end-to-end tour on real
  containers — enqueue → rate-limit denial → operator cancel → cron tick
  budget → SIGTERM deploy → `taskq doctor` → `taskq insights` — run with
  `uv run python -m examples.fleet_demo.run_demo`; its worker logs are the
  proof for every guarantee this guide tests with fakes.
