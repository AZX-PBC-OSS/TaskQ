# Testing patterns and best practices

TaskQ ships test helpers for each level of the stack: an in-memory backend with a
deterministic clock, fixtures that run an actor body under a real job context,
and template-database helpers that keep real-Postgres tests fast. The patterns
below cover a production service from a pure handler test to a multi-worker
end-to-end check.

Every TaskQ name in the examples was checked against the installed package.

## Choosing the right test tier

| Tier | What it proves | Tools | Cost | Use it when |
| --- | --- | --- | --- | --- |
| Pure handler test | The body's logic and typed return value | Call the `ActorRef` directly | Microseconds | Queue behavior, retries, and cancellation are out of scope |
| In-memory actor run | Enqueue, dispatch, execute, terminal write, retries, snooze, fan-out, cancellation | `InMemoryBackend`, `FakeClock`, `register_stub`, `actor_runner` | Milliseconds, no containers | The behavior is modeled by the in-memory backend |
| Postgres integration | Migrations, constraints, `unique_for`, `SKIP LOCKED` claim races, sweeps, workflow rows | `taskq.testing.template`, `seed_actors`, `reset_schema`, `taskq.testing.pg` | One template per session, a clone per module, a reset per test | The proof depends on SQL or row-level concurrency |
| Multi-worker end-to-end | Bootstrap, real claim and lease, heartbeat, routing, graceful shutdown | The Postgres stack plus `worker_main_async(..., ready_event=...)` | Adds a worker boot per test | The worker loop itself is the behavior under test |

Move down a tier only when the faster tier replaces the component you need to
prove with a fake. A mocked database cannot prove a query, a serialization
boundary, or a worker's wiring.

## Unit testing actors without Postgres or Redis

### Call the handler directly

An `ActorRef` is callable, so direct invocation runs the real body in-process
with no queue:

```python
import asyncio

from pydantic import BaseModel

from taskq import actor


class DoublePayload(BaseModel):
    value: int


class DoubleResult(BaseModel):
    doubled: int


@actor(name="double_value")
async def double_value(payload: DoublePayload) -> DoubleResult:
    return DoubleResult(doubled=payload.value * 2)


async def main() -> None:
    result = await double_value(DoublePayload(value=21))
    assert isinstance(result, DoubleResult)
    assert result.doubled == 42

asyncio.run(main())
```

This skips retries, snooze, cancellation, and result persistence, so use it for
the body and nothing else.

### Run the queue in memory

`InMemoryBackend` plus `run_until_drained()` executes the real dispatch loop
against registered stubs. Pass the `ActorRef`, not its name, so payloads are
validated against the actor's model and its execution policy is inherited:

```python
import asyncio
from datetime import UTC, datetime

from pydantic import BaseModel

from taskq import FakeClock, actor
from taskq.client import JobsClient
from taskq.testing import InMemoryBackend, assert_attempt, assert_job_terminal


class DoublePayload(BaseModel):
    value: int


class DoubleResult(BaseModel):
    doubled: int


@actor(name="double_value")
async def double_value(payload: DoublePayload) -> DoubleResult:
    return DoubleResult(doubled=payload.value * 2)


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC)))
    backend.register_stub(
        double_value, lambda payload, ctx: {"doubled": payload["value"] * 2}
    )
    client = JobsClient(backend)
    handle = await client.enqueue(double_value, DoublePayload(value=21))
    await backend.run_until_drained()

    assert await handle.wait() == DoubleResult(doubled=42)
    row = await backend.get(handle.job_id)
    assert_job_terminal(row, "succeeded")
    assert_attempt(await backend.get_attempts(handle.job_id), 0, outcome="succeeded")

asyncio.run(main())
```

`run_until_drained()` raises `RuntimeError` when a dispatched job has no stub, so
a missing registration fails the test instead of hanging.

### Use the actor_runner fixture

The `actor_runner` fixture builds a synthetic `JobContext` and calls the body the
way a worker would. It omits `ctx` for handlers that do not declare one, and it
injects only the dependency parameters the handler declares:

```python no-exec - conftest plugin registration
# conftest.py
pytest_plugins = ["taskq.testing.fixtures"]
```

```python no-exec - pytest test module, needs the fixtures plugin
# test_greeting.py
from pydantic import BaseModel

from taskq import actor
from taskq.context import JobContext
from taskq.testing import InMemoryBackend
from taskq.testing.fixtures import ActorRunnerCallable

class Greet(BaseModel):
    name: str

class Greeting(BaseModel):
    text: str

@actor(name="greet")
async def greet(payload: Greet, ctx: JobContext[Greet]) -> Greeting:
    await ctx.progress(step=1, detail="building greeting")
    return Greeting(text=f"hello {payload.name}")

async def test_greet(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    result = await actor_runner(greet, Greet(name="Ada"), backend=memory_jobs)
    assert result == Greeting(text="hello Ada")
```

`**deps` are forwarded only to the dependency parameters the handler declares,
and the full mapping is also readable as `ctx.deps`:

```python no-exec - fragment, inside a test using the actor_runner fixture
async def test_repeat(
    actor_runner: ActorRunnerCallable, memory_jobs: InMemoryBackend
) -> None:
    def repeat(payload: Greet, *, times: int) -> Greeting:
        return Greeting(text=payload.name * times)

    result = await actor_runner(repeat, Greet(name="ab"), backend=memory_jobs, times=2)
    assert result == Greeting(text="abab")
```

Progress calls land on `ctx.progress_reports` instead of a broker. Register the
fixtures plugin in your own `conftest.py`; an installed package does not load it.

### Check fan-out with ctx.jobs.enqueue

A stub's `ctx.jobs` is a real `SubJobEnqueuer` over the same backend, so the
drain executes the child rows too:

```python
import asyncio
from datetime import UTC, datetime

from pydantic import BaseModel

from taskq import FakeClock, actor
from taskq.client import JobsClient
from taskq.testing import InMemoryBackend


class Batch(BaseModel):
    ids: list[str]


class ChildPayload(BaseModel):
    item_id: str


@actor(name="fan_out")
async def fan_out(payload: Batch) -> None:
    raise AssertionError("the stub stands in for this body")


@actor(name="child")
async def child(payload: ChildPayload) -> ChildPayload:
    return payload

seen: list[str] = []


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC)))
    backend.register_actor(fan_out)
    backend.register_actor(child)

    async def fan_out_stub(payload: dict[str, object], ctx: object) -> None:
        ids = payload["ids"]
        assert isinstance(ids, list)
        for item in ids:
            await ctx.jobs.enqueue(child, ChildPayload(item_id=str(item)))  # type: ignore[attr-defined]

    def child_stub(payload: dict[str, object], ctx: object) -> dict[str, object]:
        seen.append(str(payload["item_id"]))
        return {"item_id": payload["item_id"]}

    backend.register_stub(fan_out, fan_out_stub)
    backend.register_stub(child, child_stub)
    await JobsClient(backend).enqueue(fan_out, Batch(ids=["a", "b"]))
    await backend.run_until_drained()

    assert seen == ["a", "b"]

asyncio.run(main())
```

## Deterministic time, retries, and snooze

### FakeClock and retry exhaustion

`FakeClock` provides `advance()` and `move_to()`, and the in-memory backend reads
it for timestamps, backoff, and grace periods. `compute_backoff` tests the curve
on its own. A stub that always raises exhausts the attempt budget while the drain
advances the clock through each delay:

```python
import asyncio
from datetime import UTC, datetime, timedelta

from pydantic import BaseModel

from taskq import FakeClock, actor
from taskq.retry import RetryPolicy, compute_backoff
from taskq.testing import InMemoryBackend, make_enqueue_args

START = datetime(2025, 1, 1, tzinfo=UTC)
POLICY = RetryPolicy(jitter=0.0, base=timedelta(seconds=5), cap=timedelta(seconds=60))
assert [compute_backoff(POLICY, n) for n in (1, 2, 3)] == [
    timedelta(seconds=5),
    timedelta(seconds=10),
    timedelta(seconds=20),
]


class Payload(BaseModel):
    pass


@actor(name="always_fails")
async def always_fails(payload: Payload) -> None:
    raise ValueError("boom")


async def main() -> None:
    clock = FakeClock(start=START)
    backend = InMemoryBackend(clock=clock)

    def fail(payload: dict[str, object], ctx: object) -> None:
        raise ValueError("boom")

    backend.register_stub(always_fails, fail, retry=POLICY)
    args = make_enqueue_args(
        actor="always_fails", payload={}, max_attempts=3, scheduled_at=START
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None and row.status == "failed"
    assert row.error_class == "ValueError" and row.attempt == 3
    assert clock.now() == START + timedelta(seconds=15)  # 5s + 10s between attempts
    assert len(await backend.get_attempts(args.id)) == 3

    clock.advance(timedelta(minutes=5))
    assert clock.now() == START + timedelta(minutes=5, seconds=15)

asyncio.run(main())
```

Set `jitter=0.0` before asserting a delay or a clock value. An `@actor` with no
explicit policy uses `jitter=0.2`, so its clock advance is random.

### Snooze and RetryAfter

`Snooze` and `RetryAfter(consume_budget=False)` reschedule without spending an
attempt. `RetryAfter` consumes one by default. These snippets pass
`EmptyPayload` explicitly; application tests should pass the `ActorRef` instead:

```python
import asyncio
from datetime import UTC, datetime, timedelta

from taskq import FakeClock
from taskq.exceptions import RetryAfter, Snooze
from taskq.testing import EmptyPayload, InMemoryBackend, make_enqueue_args

START = datetime(2025, 1, 1, tzinfo=UTC)


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=START))
    calls: list[int] = []

    def nap_once(payload: dict[str, object], ctx: object) -> dict[str, int]:
        calls.append(1)
        if len(calls) == 1:
            raise Snooze(delay=timedelta(minutes=5))
        return {"ok": 1}

    backend.register_stub("nap_once", nap_once, payload_type=EmptyPayload)
    args = make_enqueue_args(actor="nap_once", payload={}, scheduled_at=START)
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None and row.status == "succeeded"
    assert row.attempt == 1 and row.snooze_count == 1
    assert row.scheduled_at == START + timedelta(minutes=5)
    assert len(calls) == 2

    budget = InMemoryBackend(clock=FakeClock(start=START))
    retried: list[int] = []

    def defer_once(payload: dict[str, object], ctx: object) -> dict[str, int]:
        retried.append(1)
        if len(retried) == 1:
            raise RetryAfter(timedelta(minutes=2))
        return {"ok": 1}

    budget.register_stub("defer_once", defer_once, payload_type=EmptyPayload)
    budget_args = make_enqueue_args(
        actor="defer_once", payload={}, max_attempts=2, scheduled_at=START
    )
    await budget.enqueue(budget_args)
    await budget.run_until_drained()

    budget_row = await budget.get(budget_args.id)
    assert budget_row is not None and budget_row.status == "succeeded"
    assert budget_row.attempt == 2

asyncio.run(main())
```

### Deadline expiry without waiting

Dispatch skips a row whose `schedule_to_close` has passed, so the deadline sweep
is what terminalizes it. Seed a past deadline and call `deadline_sweep()`:

```python
import asyncio
from datetime import UTC, datetime, timedelta

from taskq.testing import EmptyPayload, FakeClock, InMemoryBackend, make_enqueue_args

START = datetime(2025, 1, 1, tzinfo=UTC)


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=START))
    backend.register_stub(
        "late_actor", lambda payload, ctx: {"ok": 1}, payload_type=EmptyPayload
    )
    args = make_enqueue_args(
        actor="late_actor",
        payload={},
        scheduled_at=START,
        schedule_to_close=START - timedelta(seconds=1),
    )
    await backend.enqueue(args)

    assert await backend.deadline_sweep() == 1
    row = await backend.get(args.id)
    assert row is not None and row.status == "failed"
    assert row.error_class == "DeadlineExceeded"

asyncio.run(main())
```

## Testing dependency injection overrides

A `ProviderRegistry` refuses a second registration for the same type, so the
clean override is a fresh registry per test. `di_test_harness` boots the same
`PROCESS`, `THREAD`, and `LOOP` chain a worker does, adds a `TRANSIENT`
container, and tears it down in reverse order:

```python
import asyncio
from typing import Protocol

from pydantic import BaseModel

from taskq import actor
from taskq.di import ProviderRegistry, Scope
from taskq.testing import di_test_harness


class Email(BaseModel):
    to: str


class EmailSender(Protocol):
    def send(self, to: str) -> None: ...


class FakeSender:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def send(self, to: str) -> None:
        self.sent.append(to)


@actor(name="send_welcome")
async def send_welcome(payload: Email, *, sender: EmailSender) -> None:
    sender.send(payload.to)


async def main() -> None:
    registry = ProviderRegistry()
    fake = FakeSender()
    registry.register_value(EmailSender, Scope.LOOP, fake)

    async with di_test_harness(registry, actors=[send_welcome]) as di:
        assert await di.resolve(send_welcome) == {"sender": fake}
        await send_welcome(Email(to="ada@example.com"), **await di.resolve(send_welcome))

    assert fake.sent == ["ada@example.com"]

asyncio.run(main())
```

A `PROCESS`, `THREAD`, or `LOOP` provider is created once per harness and
cached; a `TRANSIENT` provider is created on every resolution. Swap the scope on
the same `register_value` call for the behavior you need, so a `PROCESS`
singleton double, a `LOOP` client, and a `TRANSIENT` fresh-per-injection fake are
all per-test overrides with no shared state. Register a factory with
`register_factory(...)` and read the instance with `di.get(SomeType)`.

The harness does not register worker built-ins. If an actor injects `Clock`,
`WorkerSettings`, or `asyncpg.Pool`, register a test provider for that type
before you enter the harness.

## Fast Postgres integration tests with template databases

`taskq.testing.template` builds the migrated schema once in a sealed template
database, then clones it with `CREATE DATABASE ... TEMPLATE`. A module pays for a
database copy instead of a migration replay. Give each xdist worker its own
template prefix and each module its own scratch database.

### Build a template and clone it

```python no-exec - complete conftest for a Postgres-backed suite
# conftest.py
import hashlib
import os
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
import pytest_asyncio

from taskq.testing.fixtures import ModulePgSchema, clean_pg_conn  # noqa: F401
from taskq.testing.template import (
    clone_scratch_db,
    drop_scratch_db,
    drop_template_db,
    ensure_migrated_template_db,
)

ADMIN_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"
SCHEMA = "taskq"
# A fresh token per invocation, inherited by every xdist worker, keeps two
# concurrent runs on one cluster from meeting in the same namespace.
RUN_TOKEN = hashlib.sha256(
    (os.environ.get("TASKQ_TEST_RUN_TOKEN") or str(uuid4())).encode()
).hexdigest()[:8]

@pytest.fixture(scope="session")
def template_prefix(request: pytest.FixtureRequest) -> str:
    worker = getattr(request.config, "workerinput", {}).get("workerid", "master")
    return f"tq_test_{RUN_TOKEN}_{worker}_"

@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def sealed_template(template_prefix: str) -> AsyncIterator[str]:
    name = await ensure_migrated_template_db(
        ADMIN_DSN, schema=SCHEMA, seed_default_actors=True, prefix=template_prefix
    )
    try:
        yield name
    finally:
        await drop_template_db(ADMIN_DSN, name, expected_prefix=template_prefix)

@pytest_asyncio.fixture(scope="module")
async def module_pg_schema(
    request: pytest.FixtureRequest, template_prefix: str, sealed_template: str
) -> AsyncIterator[ModulePgSchema]:
    # Database names allow only letters, digits, and underscores.
    digest = hashlib.sha256(request.module.__name__.encode()).hexdigest()[:12]
    db_name = f"tq_sc_{template_prefix}{digest}"
    dsn = await clone_scratch_db(
        ADMIN_DSN, db_name, template_db=sealed_template, template_prefix=template_prefix
    )
    try:
        yield ModulePgSchema(schema_name=SCHEMA, pg_dsn=dsn)
    finally:
        await drop_scratch_db(ADMIN_DSN, db_name, protected_prefixes=(template_prefix,))
```

A scratch database name must not start with the template prefix, which is why
clones use `tq_sc_` and templates use a caller-owned prefix.

### Seed actors and reset between tests

Pass `ActorRef` objects to seed their declared queue, capacity, retry policy,
`result_ttl`, and metadata. A plain name seeds the minimal row on `default`.
`reset_schema` truncates and re-seeds in one call:

```python no-exec - fragment, conn and schema come from a Postgres fixture
# inside a test with an asyncpg connection and a migrated schema
import asyncpg
from pydantic import BaseModel

from taskq import actor
from taskq.testing import DEFAULT_ACTORS, reset_schema, seed_actors

class Invoice(BaseModel):
    account_id: str

@actor(name="billing", queue="billing", max_concurrent=4)
async def billing(payload: Invoice) -> None: ...

async def reset_this_test(conn: asyncpg.Connection, schema: str) -> None:
    await reset_schema(conn, schema, actors=[*DEFAULT_ACTORS, billing])

async def add_one_actor(conn: asyncpg.Connection, schema: str) -> None:
    await seed_actors(conn, schema, actors=[billing])
```

`seed_actors` never overwrites an existing row. `reset_schema` validates the
actor set before it truncates.

### Chain pre and post templates

`phase="pre"` applies only the pre migrations and `phase="post"` only the post
migrations. A post template needs a base that already carries the pre
migrations, and it does not depend on that base after it is sealed:

```python no-exec - fragment, admin DSN comes from the suite
from taskq.testing.template import ensure_migrated_template_db

async def build_templates(prefix: str) -> tuple[str, str]:
    pre = await ensure_migrated_template_db(
        ADMIN_DSN, schema="taskq", seed_default_actors=True, prefix=prefix, phase="pre"
    )
    post = await ensure_migrated_template_db(
        ADMIN_DSN,
        schema="taskq",
        seed_default_actors=True,
        prefix=prefix,
        phase="post",
        base_template=pre,
    )
    return pre, post
```

Building `phase="post"` from `template0` raises `ValueError`, because a post
migration assumes its same-version pre counterpart already ran.

PostgreSQL does not copy database-level grants or `ALTER DATABASE ... SET`
settings from a template. Re-apply them in `post_clone_setup`:

```python no-exec - fragment, admin DSN and template name come from the suite
import asyncpg

from taskq.testing.template import clone_scratch_db

async def clone_for_reporting(prefix: str) -> str:
    async def grant_app_role(conn: asyncpg.Connection, db_name: str) -> None:
        await conn.execute(f'GRANT CONNECT ON DATABASE "{db_name}" TO app_role')

    return await clone_scratch_db(
        ADMIN_DSN,
        "tq_sc_reporting",
        template_db=sealed_template,
        template_prefix=prefix,
        post_clone_setup=grant_app_role,
    )
```

The hook must be deterministic. Its effect is not part of the template's
fingerprint.

### Inspect a running job and its progress

`setup_running_job` creates a worker and a running job with a progress snapshot.
`get_job_triple` reads the job, its attempts, and its events:

```python no-exec - fragment, conn and schema come from a Postgres fixture
import asyncpg

from taskq.testing import get_job_triple, setup_running_job

async def seed_running(conn: asyncpg.Connection, schema: str) -> None:
    worker_id, job_id = await setup_running_job(
        conn,
        schema,
        actor="reporting",
        queue="reporting",
        progress_state={"step": 3, "percent": 75},
        progress_seq=3,
    )

    triple = await get_job_triple(conn, schema, job_id)
    assert triple.row["status"] == "running"
    assert triple.row["progress_seq"] == 3
```

Neither helper seeds `actor_config`; call `seed_actors` when the test then
dispatches through the claim query.

## Testing workflows

The workflow engine has no in-memory backend: its claim, hold, and sweep
behavior is the Postgres rows' behavior. Compile and validate the graph as a unit
test, then run the flow against a cloned database.

### Unit test the wiring and the bodies

`WorkflowApp.get(name)` compiles and validates the graph without a database. The
compiled object exposes the node keys and the terminal node:

```python
import asyncio
from typing import cast

from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, map_source, step


class Doc(BaseModel):
    id: str


class Enriched(BaseModel):
    id: str


async def ingest(ctx: StepContext, docs: list[str]) -> list[Doc]:
    return [Doc(id=doc) for doc in docs]


async def enrich(ctx: StepContext, doc: Doc) -> Enriched:
    return Enriched(id=doc.id)


async def publish(ctx: StepContext, items: list[Enriched]) -> list[str]:
    return [item.id for item in items]

app = WorkflowApp()


@app.workflow("pipeline")
def pipeline() -> Promise[object]:
    docs = step(ingest, ["a", "bb"], key="ingest")
    enriched = map_source(docs, enrich)
    return build(step(publish, enriched, key="publish"))


async def main() -> None:
    compiled = app.get("pipeline")
    assert compiled.terminal == "publish"
    assert sorted(compiled.nodes) == ["ingest", "ingest.join", "publish"]

    # A body that ignores ctx is an ordinary coroutine: call it directly.
    assert await publish(cast(StepContext, None), [Enriched(id="a")]) == ["a"]

asyncio.run(main())
```

Move logic that does not touch `ctx` into a plain function and test it directly.
For a reduce over several branches, `gather([left, right])` declares a join that
collects both results into one list; assert the join key appears in
`compiled.nodes` just like the map join above.

### Create, drive, and read a run

`FlowRunner` creates the rows, drives them in-process, and decodes the result.
`drive()` is bounded by `max_ticks` and returns `"terminal"`, `"held"`, or
`"max_ticks"`:

```python no-exec - pytest test, needs a live pool and a migrated schema
import asyncpg
from pydantic import BaseModel

from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, step

class Total(BaseModel):
    value: int

async def add_body(ctx: StepContext, left: int, right: int) -> Total:
    return Total(value=left + right)

app = WorkflowApp()

@app.workflow("adder")
def adder() -> Promise[object]:
    return build(step(add_body, 20, 22, key="add"))

async def test_adder(pool: asyncpg.Pool, schema: str) -> None:
    runner = FlowRunner(app.get("adder"), pool, schema)
    claim = await runner.create_flow()
    assert claim.created is True

    assert await runner.drive(claim.flow_id) == "terminal"
    assert await runner.result(claim.flow_id) == {"value": 42}
```

`runner.result()` returns the decoded JSON document, so compare it as a mapping.

### Human approvals

A human-in-the-loop gate parks a body on `ctx.wait_signal(...)`, releases its
worker slot, and leaves a hold row. Drive with `until="held"`, resolve the hold,
then drive again:

```python no-exec - pytest test, needs a live pool and a migrated schema
from datetime import timedelta

import asyncpg
from pydantic import BaseModel

from taskq.workflows import (
    Expired,
    FlowRunner,
    HitlClient,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)

class Approval(BaseModel):
    verdict: str

async def approval_body(ctx: StepContext) -> str:
    outcome = await ctx.wait_signal((Approval,), timeout_s=timedelta(minutes=5))
    match outcome:
        case Approval() as approval:
            return approval.verdict
        case Expired():
            return "expired"

app = WorkflowApp()

@app.workflow("approval")
def approval() -> Promise[object]:
    return build(step(approval_body, key="approve"))

async def test_approval(pool: asyncpg.Pool, schema: str) -> None:
    runner = FlowRunner(app.get("approval"), pool, schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id, until="held") == "held"

    hitl = HitlClient(pool, schema)
    holds = await hitl.list(run=claim.flow_id)
    assert len(holds) == 1 and holds[0].status == "held"

    delivery = await hitl.resolve(holds[0].hold_id, {"verdict": "approved"})
    assert delivery.status == "delivered"

    assert await runner.drive(claim.flow_id) == "terminal"
    assert await runner.result(claim.flow_id) == "approved"
```

A payload that matches no declared model returns a `"refused"` delivery and
leaves the hold in place.

### Timers

`ctx.wait_until` takes an absolute `datetime` or a float of seconds. A deadline in
the past fires on the next sweep:

```python no-exec - pytest test, needs a live pool and a migrated schema
from datetime import UTC, datetime, timedelta

import asyncpg

from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, step

async def timer_body(ctx: StepContext) -> str:
    await ctx.wait_until(datetime.now(UTC) - timedelta(seconds=1))
    return "woke"

app = WorkflowApp()

@app.workflow("timer")
def timer() -> Promise[object]:
    return build(step(timer_body, key="timer"))

async def test_timer(pool: asyncpg.Pool, schema: str) -> None:
    runner = FlowRunner(app.get("timer"), pool, schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    assert await runner.result(claim.flow_id) == "woke"
```

A float argument is measured from the database clock, so seed a deadline instead
of waiting for a long timer.

### Cancellation and failures

Cancel with `cancel_workflow_run`, then drive to terminal. A cancelled result
raises `WorkflowRunCancelledError`; a failed node makes `result()` raise
`WorkflowRunError`:

```python no-exec - pytest tests, need a live pool and a migrated schema
import asyncpg
import pytest
from pydantic import BaseModel

from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    WorkflowRunCancelledError,
    WorkflowRunError,
    build,
    cancel_workflow_run,
    step,
)

class Approval(BaseModel):
    verdict: str

async def wait_forever_body(ctx: StepContext) -> str:
    await ctx.wait_signal((Approval,), timeout_s=None)
    return "never"

async def failing_body(ctx: StepContext) -> str:
    raise ValueError("cannot publish")

wait_app = WorkflowApp()

@wait_app.workflow("wait")
def wait_workflow() -> Promise[object]:
    return build(step(wait_forever_body, key="wait"))

fail_app = WorkflowApp()

@fail_app.workflow("fail")
def fail_workflow() -> Promise[object]:
    return build(step(failing_body, key="fail"))

async def test_cancel(pool: asyncpg.Pool, schema: str) -> None:
    runner = FlowRunner(wait_app.get("wait"), pool, schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id, until="held") == "held"

    cancelled = await cancel_workflow_run(
        pool, schema=schema, flow_id=claim.flow_id, reason="test cleanup"
    )
    assert cancelled >= 1

    assert await runner.drive(claim.flow_id) == "terminal"
    with pytest.raises(WorkflowRunCancelledError):
        await runner.result(claim.flow_id)

async def test_failure_raises(pool: asyncpg.Pool, schema: str) -> None:
    runner = FlowRunner(fail_app.get("fail"), pool, schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    with pytest.raises(WorkflowRunError):
        await runner.result(claim.flow_id)
```

Read the node rows when the exception message is not specific enough. Each node
is a job row with its own attempt count and error fields.

A body can branch on `ctx.cancel_origin`. Seed the origin directly in a unit
test instead of driving a real cancel, and use `CancelOrigin.SHUTDOWN` for the
drain branch:

```python no-exec - fragment, builds a harness context for a cancellation branch
from taskq.context import CancelOrigin
from taskq.testing import EmptyPayload, make_job_context

ctx = make_job_context(EmptyPayload(), cancel_origin=CancelOrigin.OPERATOR)
assert ctx.cancel_origin is CancelOrigin.OPERATOR
```

## Testing embedded endpoints and the Admin UI

Build the router with a live client, publish its state on the test app, then
mount it. Keep actions enabled only in the test settings:

```python no-exec - fragment, client comes from the test
from fastapi import FastAPI, HTTPException

from taskq import TaskQ
from taskq.web.admin import create_router, setup_admin_state

async def require_user() -> str:
    raise HTTPException(status_code=401, detail="no session")

async def make_admin_app(client: TaskQ) -> FastAPI:
    bundle = create_router(
        client=client,
        base_path="/admin",
        auth_dependency=require_user,
        extra_form_fields=("host_csrf",),
        settings={
            "environment": "test",
            "admin_actions_enabled": "true",
            "admin_ui_secure_cookies": "false",
        },
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    return app
```

`app.state` keys are namespaced with `taskq_`, so embedding the admin UI does not
overwrite host state. Match the `prefix=` you mount at to `base_path`.

### Override auth and send a CSRF-valid POST

The router runs your `auth_dependency` before every dynamic route. Because it is
registered through `Depends`, `app.dependency_overrides` replaces it. POSTs also
need the `taskq_csrf_token` cookie and a matching `csrf_token` form field:

```python no-exec - pytest test, needs a live client and a seeded job
import httpx

from taskq import TaskQ
from taskq.client import JobHandle


async def test_admin_cancel(client: TaskQ, handle: JobHandle[object]) -> None:
    app = await make_admin_app(client)
    app.dependency_overrides[require_user] = lambda: "tester@example.com"
    job_id = str(handle.job_id)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", follow_redirects=False
    ) as http:
        http.cookies.set("taskq_csrf_token", "test-token")
        response = await http.post(
            f"/admin/jobs/{job_id}/cancel",
            data={"csrf_token": "test-token", "reason": "duplicate"},
        )
        assert response.status_code == 303
```

Bulk cancel and the two dead-letter actions reject unknown form fields. Name a
host-only field in `extra_form_fields` so a page or middleware can add one; the
route accepts the submission and ignores that value.

Use `httpx.AsyncClient` with `ASGITransport` when your test owns an asyncpg pool.
A pool belongs to the event loop that created it, and a synchronous `TestClient`
runs the app on another loop. With `TestClient`, open the pool inside the app's
lifespan instead.

## Common mistakes to avoid

1. **Sleeping on the wall clock.** A fixed `asyncio.sleep(...)` is either slower
   than needed or shorter than the work on a loaded runner. Use `FakeClock` for
   in-memory time, and `wait_for_job_status(...)` or `wait_for_condition(...)`
   for real background work.

2. **Sharing schemas across parallel workers.** A fixed schema name lets two
   xdist workers truncate each other's tables. Give each worker its own template
   prefix, each module its own scratch database, and reset with `reset_schema`.

3. **Expecting the in-memory backend to prove SQL.** PostgreSQL owns constraint
   checks, index behavior, and `SKIP LOCKED` claim races. A `unique_for` window,
   a two-worker claim, or a migration needs a real database.

4. **Registering a stub by bare name.** `register_stub("actor_name", ...)`
   cannot resolve the payload model, so it validates against a permissive
   fallback and can pass payloads a worker would reject. Pass the `ActorRef`.

5. **Asserting exact backoff without disabling jitter.** An `@actor` with no
   explicit policy uses `jitter=0.2`. Pass `retry=RetryPolicy(jitter=0.0, ...)`
   to the stub when the assertion compares a delay or a clock value.

6. **Mutating a shared DI registry.** `register_value` raises on a duplicate
   type, and a module-level registry leaks state between tests. Build a fresh
   registry per test and give it to `di_test_harness`.

## Where to go next

- [Testing guide](../guides/testing.md): fixtures, assertions, OTel helpers, chaos wrappers.
- [Dependency injection](../guides/dependency-injection.md): scopes, factories, and worker resolution.
- [Admin UI](../guides/admin-ui.md): mounting, authentication, and configuration.
