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

## Contents

1. [InMemoryBackend](#inmemorybackend)
2. [FakeClock](#fakeclock)
3. [run_until_drained](#run_until_drained)
4. [Testing workflows (the real-PG face)](#testing-workflows-the-real-pg-face)
5. [Testing cancellation](#testing-cancellation)
6. [Pytest fixtures](#pytest-fixtures)
7. [Isolating logging state](#isolating-logging-state)
8. [OTel test utilities](#otel-test-utilities)
9. [Assertions](#assertions)
10. [Job-row builders](#job-row-builders)
11. [Chaos testing](#chaos-testing)
12. [Property-based testing](#property-based-testing)
13. [Integration tests](#integration-tests)
14. [PostgreSQL template databases](#postgresql-template-databases)

---

## InMemoryBackend

`InMemoryBackend` is a single-threaded, in-memory implementation of the
`Backend` protocol. It simulates the full enqueue → dispatch → execute →
terminal-write cycle including `unique_for` dedup, singleton enforcement,
`max_pending` backpressure, retry/snooze transitions, cancellation, sweeps,
schedule CRUD, and archive/expiry simulation.

```python
from datetime import datetime, timezone
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.clock import FakeClock

clock = FakeClock(start=datetime.now(timezone.utc))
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
import pytest
from datetime import datetime, timezone
from pydantic import BaseModel
from taskq import actor
from taskq.client import JobsClient
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.clock import FakeClock


class MyPayload(BaseModel):
    value: int


class MyResult(BaseModel):
    doubled: int


@actor
async def double_value(payload: MyPayload) -> MyResult:
    return MyResult(doubled=payload.value * 2)


async def test_double_value() -> None:
    clock = FakeClock(start=datetime.now(timezone.utc))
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

`register_stub` also accepts `retry`, `non_retryable_exceptions`, `retry_classifier`,
`on_retry_exhausted`, `on_retry_exhausted_timeout`, `on_success` (+ `on_success_timeout`),
`on_cancel` (+ `on_cancel_timeout`), `result_ttl`, and `payload_type` to
match the actor's configured behaviour.

### Direct invocation (no queue)

For actors with no DI dependencies, call the `ActorRef` directly to bypass
the queue entirely:

```python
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
via `register_stub`, and pass `register_stub(retry=...)` when testing
drain-time retry backoff (stored actor config does not drive
`run_until_drained()` backoff automatically).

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

from taskq import JobFilter, JobPage, TaskQClient
from taskq.client import JobsClient
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend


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
from taskq.testing.clock import FakeClock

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

Inject `FakeClock` anywhere a `Clock` is accepted: `InMemoryBackend`,
`JobsClient`, rate-limit primitives with `backend="memory"`, and
`ConcurrencyReservation(clock=clock)`.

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

from taskq._ids import new_job_id
from taskq.backend import EnqueueArgs
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend


async def test_cancel_mid_drain() -> None:
    clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)

    async def victim(payload, ctx):
        await ctx.cancel_event.wait()  # park until the poller fires it
        ctx.check_cancelled()  # documented cooperative exit

    backend.register_stub("victim", victim)

    job_id = new_job_id()
    backend.register_cancel_event(job_id, asyncio.Event())
    await backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="victim",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
        )
    )

    drain = asyncio.create_task(backend.run_until_drained(cancel_polling=True))

    # Cancel mid-drain: wait until the job is running, then request the
    # cancel the same way JobsClient.cancel() would.
    while (await backend.get(job_id)).status != "running":
        await asyncio.sleep(0.01)
    await backend.write_cancel_request(job_id, None)

    await drain
    row = await backend.get(job_id)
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

## Pytest fixtures

Async tests and fixtures need pytest-asyncio configured; the loop scopes
must match what the fixtures below assume:

```ini
# pyproject.toml
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "module"
asyncio_default_test_loop_scope = "module"
```

Pytest fixtures live in `taskq.testing.fixtures` and are imported into
`tests/conftest.py` so they are available to all test modules. They are **not**
re-exported from `taskq.testing.__init__` to avoid importing `pytest` and
`asyncpg` at the top level.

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

(A bare-name stub like this still runs, but emits `StubPayloadTypeWarning`
because the runner cannot see a declared payload model for it: pass the
`ActorRef` or `payload_type=` as described in "Registering actor stubs" to
validate payloads for real.)

### Integration fixtures (Postgres + Redis containers)

Published by `taskq.testing.fixtures` (import them into your own conftest to
use them):

| Fixture | Scope | Yields | Notes |
|---|---|---|---|
| `jobs_app` | function | `JobsApp(deps, backend)` | Drops/migrates/seeds a per-test schema. |
| `module_pg_schema` | module | `ModulePgSchema` | Per-file schema (worker-qualified hashed name). Migrates + seeds once. |
| `module_pg_pool` | module | `asyncpg.Pool` | Shared pool on the module schema. |
| `module_jobs_app` | module | `JobsApp` | Shared `WorkerDeps` + `PostgresBackend`. |
| `clean_pg_conn` | function | `asyncpg.Connection` | Truncates + re-seeds within the module schema. |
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

For reference, TaskQ's OWN suite (`tests/conftest.py`) defines these
additional fixtures: they are repo-private, not published:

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

`WorkerSettings.health_socket_path` defaults to the shared path
`/tmp/taskq_health.sock`. Two in-process workers racing to bind it (e.g. under
pytest-xdist) lose with `EADDRINUSE` or silently steal each other's socket.
Mint a unique path per test with `taskq.testing.health.unique_health_sock_path`
and pass it at settings construction time:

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
`InMemoryMetricReader` and patches the four core dispatch-path instruments:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.otel import setup_meter, counter_value, histogram_points


async def test_metrics_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    reader = setup_meter(monkeypatch)

    # ... run enqueue and dispatch ...

    assert counter_value(reader, "messaging.client.published.messages") >= 1
    assert counter_value(reader, "messaging.client.consumed.messages") >= 1
    assert len(histogram_points(reader, "messaging.process.duration")) >= 1
```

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
| `wait_for_leader(deps, timeout=5.0)` | Wait for the leader event on `WorkerDeps`. |
| `pg_now(conn)` | Return PG's `clock_timestamp()`: use instead of `datetime.now(UTC)` for cutoffs compared against SQL-written rows. |
| `plain_cli_output(output)` | Strip ANSI escapes and collapse whitespace for stable CLI-output assertions. |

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
`acquire()`. Temporarily replace `backend._worker_pool` to test mid-transaction
failures in backend methods:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.testing.asyncpg_chaos import ChaosPool

chaos_conn = ChaosConnection(real_conn, fail_on_call=5)
saved_pool = backend._worker_pool
backend._worker_pool = ChaosPool(chaos_conn)
try:
    # ... exercise backend method that acquires from the pool ...
    ...
except ChaosException:
    pass  # expected
finally:
    backend._worker_pool = saved_pool
```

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

from taskq._ids import new_job_id
from taskq.backend import EnqueueArgs
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LOCK_LEASE = timedelta(seconds=60)


@settings(max_examples=200, deadline=None)
@given(
    delay_seconds=st.floats(min_value=1, max_value=3600, allow_nan=False),
    deadline_offset=st.one_of(
        st.none(),
        st.floats(min_value=0, max_value=7200, allow_nan=False),
    ),
)
async def test_snooze_deterministic_outcome(
    delay_seconds: float,
    deadline_offset: float | None,
) -> None:
    backend = InMemoryBackend(clock=FakeClock(_START))
    delay = timedelta(seconds=delay_seconds)
    schedule_to_close = (
        None if deadline_offset is None else _START + timedelta(seconds=deadline_offset)
    )

    # Use assume() to exclude the dead zone where the invariant is ambiguous.
    if schedule_to_close is not None:
        assume(schedule_to_close > _START)

    job_id = new_job_id()
    await backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="test_actor",
            queue="default",
            payload={"key": "value"},
            max_attempts=5,
            retry_kind="transient",
            scheduled_at=_START,
            schedule_to_close=schedule_to_close,
        )
    )

    wid = backend._worker_id
    dispatched = await backend.dispatch_batch(wid, ["default"], limit=1, lock_lease=_LOCK_LEASE)
    assert len(dispatched) == 1

    result = await backend.mark_snoozed(job_id, wid, delay)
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
`TASKQ_LOCK_LEASE >= 8.0` (the e2e suite's `build_e2e_worker_env` in
`tests/e2e/conftest.py` is the reference), and validate the dict with
`WorkerSettings.load_from_dict(...)` so an incoherent timing override fails at
fixture setup rather than inside the container.

### Embedded worker readiness

A harness that launches a real worker inside the test's own event loop needs
to know when bootstrap finished: pools opened, the `workers` row registered,
actor and queue capacity synced, crons converged, health listener startup
finished (when health is enabled), and the consumer loops spawned. Polling the
database or calling `asyncio.sleep(...)` cannot tell you that, and a startup
failure before the
live loop leaves a naive waiter hanging forever.

Pass `ready_event` to `worker_main_async` and wait for it with
`asyncio.FIRST_COMPLETED` against the worker task, so the same wait also
surfaces a failed boot:

```python no-exec — not executed: starts a real worker that runs until its own shutdown, and continues a module the guide is building
import asyncio
import contextlib

from taskq.worker.run import worker_main_async


async def test_my_actor_round_trips(pg_dsn: str, actor_registry) -> None:
    ready = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(
            make_integration_settings(pg_dsn),
            actor_registry=actor_registry,
            cron_registry=[],
            ready_event=ready,
        )
    )
    ready_waiter = asyncio.create_task(ready.wait())
    try:
        done, _ = await asyncio.wait(
            {ready_waiter, worker},
            timeout=30.0,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if not done:
            raise TimeoutError("the worker did not signal readiness within 30 seconds")
        if not ready.is_set():
            # Startup failed before the live loop: the worker task carries
            # the real cause, and ready_event stays unset forever.
            worker.result()
            raise AssertionError("the worker exited before it signalled readiness")
        if worker in done:
            # A clean until_idle exit is not a failed boot, but this test
            # still requires a live worker for its advertised round-trip.
            worker.result()
            raise AssertionError("the worker exited before the workload ran")

        # Bootstrap completed: enqueue work and assert on results.

    finally:
        ready_waiter.cancel()
        worker.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ready_waiter
        with contextlib.suppress(asyncio.CancelledError):
            await worker
```

What the event means, exactly: all required bootstrap work has finished
(pool open, worker registration, actor and queue capacity sync, rate-limit
and reservation sync, cron registration and convergence, isolated process-pool
warm-up, and health/metrics listener startup when health is enabled) and every
long-lived sibling task has been spawned. It is raised synchronously, with no
intervening `await`, so a waiter never observes a half-started worker. It does
**not** promise that the first heartbeat has landed, so `/ready` can still
answer `503` for a beat afterwards; probe `/live` when you need to confirm
that a health listener is serving.

A boot that raises before the live loop never raises the event, which is why
the wait above also watches the worker task: waiting on the event alone turns
a startup failure into a wait until the timeout, while watching both surfaces
the exception immediately through the completed task. The synchronous
`worker_main` has no `ready_event` — it owns its loop and returns only once
the worker is done.

### PG row helpers

`taskq.testing.pg` provides helpers for creating test fixtures directly in PG:

| Helper | Description |
|---|---|
| `create_pending_job(conn, schema, ...)` | Insert a pending job row. |
| `create_running_job(conn, schema, ...)` | Insert a running job row. |
| `create_workered_running_job(conn, schema)` | Insert worker + running job, returns `(worker_id, job_id)`. |
| `create_worker(conn, schema, worker_id, *, queues=None, last_seen_at=None)` | Insert a worker row; `queues` defaults to `["default"]` (an explicit empty sequence is preserved, and a bare string is rejected rather than split into characters), `last_seen_at` must be timezone-aware when given, and omitting it stores the database's `now()`. |
| `seed_actors(conn, schema)` | Seed default `actor_config` rows. |
| `reset_schema(conn, schema)` | Truncate all tables (FK-safe CASCADE) + re-seed. |
| `truncate_schema(conn, schema)` | Truncate all tables. |
| `get_job_triple(conn, schema, job_id)` | Fetch job + actor config + worker. |
| `prune_terminal_jobs(conn, schema="taskq", ...)` | Run the leader's real archive-and-delete prune; see [Terminal-job retention](#terminal-job-retention). |
| `DEFAULT_ACTORS` | Default actor names seeded for tests. |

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
the seeded actor set (when seeding is requested), an `extra_fingerprint`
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
than truncated. `tests/test_testing_template_downstream_recipe.py` runs this
composition as an isolated downstream pytest project, including the teardown
assertions.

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

* `migrate_dsn` opens the migration session. `apply_pending`, `seed_actors`,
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
explicable from `pg_database` alone. `tests/test_testing_template_downstream_recipe.py`
runs this composition as an isolated downstream pytest project in both serial
and `-n 2` xdist modes, including the teardown assertions; the same module
runs the minimal recipe above.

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
image; see `tests/test_testing_template.py` for the live case.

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
