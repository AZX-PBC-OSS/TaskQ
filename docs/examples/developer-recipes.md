# Developer recipes

Practical, typed examples for building with TaskQ. Each recipe states what it needs, shows the smallest useful code, and calls out the behavior that is easy to miss.

## Before you start

- Python 3.12 or newer.
- PostgreSQL 18.6 or newer for recipes that enqueue real jobs.
- A worker process that imports your actor module, so enqueued jobs have a process to run them.
- Optional extras: `taskq-py[redis]` for live progress and Redis-backed limiters, `taskq-py[fastapi]` for the web extras, and `taskq-py[flows]` for workflows.

```bash
pip install "taskq-py[redis,fastapi,flows]"
taskq migrate up
```

See [Installation](../getting-started/installation.md) for the full setup and the environment variables that `TaskQSettings.load()` reads, including `TASKQ_PG_DSN`.

## 1. A typed actor, a typed handle, and the result

An actor is an async function with a Pydantic payload and a Pydantic result. The decorator infers both types, and they follow the job through `enqueue()` into `JobHandle[R]`.

```python no-exec - requires a migrated PostgreSQL database and a running worker
import asyncio

from pydantic import BaseModel

from taskq import JobHandle, RetryPolicy, TaskQ, actor
from taskq.settings import TaskQSettings


class ResizeRequest(BaseModel):
    image_id: str
    width: int


class ResizeResult(BaseModel):
    image_id: str
    width: int


@actor(queue="media", retry=RetryPolicy(max_attempts=3))
async def resize_image(payload: ResizeRequest) -> ResizeResult:
    return ResizeResult(image_id=payload.image_id, width=payload.width)


async def main() -> None:
    async with TaskQ(settings=TaskQSettings.load()) as tq:
        handle: JobHandle[ResizeResult] = await tq.enqueue(
            resize_image,
            ResizeRequest(image_id="img-1", width=640),
        )
        result: ResizeResult = await handle.wait(timeout=30.0)
        print(result.model_dump_json())


asyncio.run(main())
```

What to notice:

- `resize_image` is an `ActorRef[ResizeRequest, ResizeResult]`. Passing it to `enqueue` is what ties the payload and result models to the handle.
- `TaskQ(settings=TaskQSettings.load())` reads `TASKQ_PG_DSN`, `TASKQ_SCHEMA_NAME`, and optional Redis settings from the environment. Pass `dsn=os.environ["TASKQ_PG_DSN"]` (or an existing `pool=`) when you want to supply the connection explicitly; calling `TaskQ()` with no connection source raises `ValueError`.
- `handle.wait()` blocks until the job reaches a terminal state. It raises `JobFailed` for a failed job, `ResultUnavailable` when no result was stored, and `TimeoutError` when the timeout elapses.
- The worker that imports `resize_image` must be running and configured for the actor's queue. A job enqueued for an actor that no worker declares stays parked and is reported by the stranded-jobs check.

### Check the wiring without a database

The in-memory backend drives the same enqueue and drain steps. A stub replaces the handler body, while payloads still validate against the actor's declared model.

```python
import asyncio
from datetime import UTC, datetime
from typing import cast

from pydantic import BaseModel

from taskq import JobHandle, actor
from taskq.client import JobsClient
from taskq.testing import FakeClock, InMemoryBackend


class ResizeRequest(BaseModel):
    image_id: str
    width: int


class ResizeResult(BaseModel):
    image_id: str
    width: int


@actor(queue="media")
async def resize_image(payload: ResizeRequest) -> ResizeResult:
    return ResizeResult(image_id=payload.image_id, width=payload.width)


def resize_stub(payload: dict[str, object], ctx: object) -> dict[str, object]:
    return {"image_id": str(payload["image_id"]), "width": cast(int, payload["width"])}


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=datetime.now(UTC)))
    client = JobsClient(backend)
    backend.register_stub(resize_image, resize_stub)

    handle: JobHandle[ResizeResult] = await client.enqueue(
        resize_image, ResizeRequest(image_id="img-1", width=640)
    )
    await backend.run_until_drained()

    result: ResizeResult = await handle.wait(timeout=1.0)
    assert result.width == 640
    print(result.model_dump_json())


asyncio.run(main())
```

Register stubs by `ActorRef` rather than by name. The ref supplies the payload model, so a payload the real actor would reject fails here too. See [Testing](../guides/testing.md) for `actor_runner`, `FakeClock`, retries, and dependency injection.

## 2. Typed batches and per-item fan-out

Use `enqueue_batch()` when every item should become its own job. Use `ctx.for_each()` when one job owns a list and should continue after an individual item fails. They solve different problems and can be combined.

### Fan out as separate jobs

```python no-exec - requires a migrated PostgreSQL database and a running worker
from taskq import BatchHandle, EnqueueItem, TaskQ

from myapp.actors import ImageJob, ImageResult, make_thumbnails


async def enqueue_thumbnails(tq: TaskQ, jobs: list[ImageJob]) -> list[ImageResult]:
    items: list[EnqueueItem[ImageResult]] = [
        EnqueueItem(actor_ref=make_thumbnails, payload=job) for job in jobs
    ]
    batch: BatchHandle[ImageResult] = await tq.enqueue_batch(items)

    return [await handle.wait(timeout=120.0) for handle in batch.item_handles]
```

What to notice:

- `EnqueueItem` is generic over the result type, so `BatchHandle[ImageResult]` and each `JobHandle[ImageResult]` keep the actor's result model.
- `enqueue_batch()` validates every payload before the insert. An empty batch raises `ValueError`, and so does a batch over 1,000 items. For a larger materialized list or a generator, use `enqueue_batch_streaming()` instead; see [Batches](../guides/jobs/batches.md#enqueue_batch_streaming).
- All items share one `batch_id`, stored in each job's `metadata.batch_id`. `batch.item_handles` excludes the optional finalizer.
- Waiting on the handles in a loop does not serialize the work. Every job was already enqueued and can run in parallel. The loop only decides when your caller stops blocking.
- Add `failure_policy=AbortBatchAfter(consecutive_failures=5)` to cancel pending and scheduled items after a run of failures. Running items finish normally.
- Add `finalizer=EnqueueItem(...)` to link a final job to the batch. The finalizer is dispatched immediately; its body can call `wait_for_batch()` to gate on the children.

!!! note "`unique_for` is a single-enqueue feature"
    `unique_for` applies to `enqueue()` calls only. It is not applied by `enqueue_batch()` or `enqueue_batch_fast()`, and `EnqueueItem` has no `unique_for` field. For batch deduplication, set `idempotency_key` on each item.

### Keep one job alive when items fail

`for_each()` runs an async function once per item, sequentially on the job's own task. Ordinary item exceptions are recorded in `ItemOutcomes`, and `abort_on` names the exceptions that should end the pass instead.

```python
import asyncio

from pydantic import BaseModel

from taskq import JobContext, actor
from taskq.testing import make_job_context


class ImportBatch(BaseModel):
    rows: list[str]


class Tally(BaseModel):
    total: int
    succeeded: int
    failed: int


class UpstreamDown(Exception):
    pass


@actor(queue="imports")
async def import_rows(payload: ImportBatch, ctx: JobContext[ImportBatch]) -> Tally:
    async def load(row: str) -> None:
        if row == "bad":
            raise ValueError(f"unreadable row: {row}")
        if row == "outage":
            raise UpstreamDown("the source database is unreachable")

    outcomes = await ctx.for_each(payload.rows, load, abort_on=UpstreamDown)
    return Tally(
        total=outcomes.total,
        succeeded=outcomes.succeeded,
        failed=outcomes.failed_count,
    )


async def main() -> None:
    payload = ImportBatch(rows=["ok", "bad", "also-ok"])
    tally = await import_rows(payload, make_job_context(payload))
    print(tally.model_dump_json())

    outage = ImportBatch(rows=["ok", "outage"])
    try:
        await import_rows(outage, make_job_context(outage))
    except UpstreamDown as exc:
        print(f"pass aborted: {exc}")


asyncio.run(main())
```

What to notice:

- `ItemOutcomes` carries `total`, `succeeded`, `failed` (a list of `(item, exception)` pairs), and the derived `failed_count`. A returned tally always satisfies `total == succeeded + failed_count`.
- An exception listed in `abort_on` is not recorded as an item failure. It propagates immediately, so the whole job retries or fails. Use this for auth failures, a lost connection, or any fault that makes the rest of the list pointless.
- `Snooze`, `RetryAfter`, `ReservationUnavailable`, `asyncio.CancelledError`, and other `BaseException` subclasses always propagate. They are scheduling signals, not item failures.
- `on_error="raise"` stops at the first failure. `max_failures=N` stops and re-raises once more than `N` items fail.
- `for_each` is sequential. For per-item parallelism, enqueue a batch of jobs instead.

## 3. FastAPI endpoint with live progress

Enqueue from a route, return the job id immediately, and stream progress from a second route. The actor reports progress with `ctx.progress()`; the client streams it with `progress_stream()`.

```python no-exec - requires a FastAPI app with PostgreSQL, Redis, and a worker
import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from typing import cast
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from taskq import JobContext, JobId, TaskQ, actor
from taskq.settings import TaskQSettings


class VideoRequest(BaseModel):
    source_url: str


class VideoResult(BaseModel):
    duration_s: float


@actor(queue="media")
async def transcode_video(payload: VideoRequest, ctx: JobContext[VideoRequest]) -> VideoResult:
    chunks = 20
    for index in range(chunks):
        await asyncio.sleep(0.1)  # the real encoder call goes here
        await ctx.progress(
            step=index + 1,
            percent=(index + 1) * 100 / chunks,
            detail=f"encoded chunk {index + 1}/{chunks}",
        )
    return VideoResult(duration_s=12.5)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    tq = TaskQ(settings=TaskQSettings.load())
    await tq.open()
    app.state.tq = tq
    try:
        yield
    finally:
        await tq.close()


app = FastAPI(lifespan=lifespan)


@app.post("/videos", status_code=202)
async def start_transcode(payload: VideoRequest, request: Request) -> dict[str, str]:
    tq = cast(TaskQ, request.app.state.tq)
    handle = await tq.enqueue(transcode_video, payload)
    return {"job_id": str(handle.job_id)}


@app.get("/videos/{job_id}/progress")
async def stream_progress(job_id: UUID, request: Request) -> StreamingResponse:
    tq = cast(TaskQ, request.app.state.tq)
    key = JobId(job_id)
    if await tq.get_row(key) is None:
        raise HTTPException(status_code=404, detail="unknown job")

    async def events() -> AsyncIterator[str]:
        async for event in tq.progress_stream(key):
            yield f"data: {event.model_dump_json(exclude_none=True)}\n\n"
            if event.terminal:
                break

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache"},
    )
```

What to notice:

- `ctx.progress()` updates an in-memory buffer and schedules a best-effort publish. It does not wait on Redis, so a slow broker does not slow the actor.
- Progress is coalesced. Only the latest value for each field between flush ticks reaches Postgres. Use `data={"key": value}` when you need structured fields.
- The stream starts with the job's current progress state, so a client that connects after the job started still sees the latest values. It ends after the terminal event.
- With Redis, events arrive as they happen. Without Redis, `progress_stream()` polls Postgres every 500 ms. Install `taskq-py[redis]` for low-latency updates.
- If confirming the job's state fails for 30 seconds straight, the stream raises `StreamUnavailable` and closes. Treat a closed stream as a signal to reconnect and re-read the job.
- If you would rather mount a ready-made SSE route, the progress router does this for you. See [Progress and streaming](../guides/progress.md).
- Keep `percent` finite. Non-finite values are rejected. A `data` payload larger than the configured limit raises `ProgressTooLarge`, and non-string keys raise `TypeError`.

## 4. Rate limits, retries, and concurrency caps for an external API

Declare the limits on the actor. TaskQ acquires them when a worker claims the job, so a denied job is rescheduled without consuming a worker slot or a retry attempt.

```python
from datetime import timedelta

from pydantic import BaseModel

from taskq import RetryPolicy, actor, make_rate_limit_aware_classifier
from taskq.ratelimit import ConcurrencyReservation, SlidingWindow, TokenBucket


class ChargeRequest(BaseModel):
    customer_id: str
    amount_cents: int


class ChargeResult(BaseModel):
    charge_id: str


class VendorRateLimited(Exception):
    status_code: int = 429

    def __init__(self, retry_after_s: float | None = None) -> None:
        super().__init__("the vendor rate limit was hit")
        self.headers: dict[str, str] = (
            {} if retry_after_s is None else {"Retry-After": str(retry_after_s)}
        )


class CardDeclined(Exception):
    pass


BURST_BUCKET = TokenBucket(
    name="payments_burst",
    capacity=20,
    refill_per_second=5,
    backend="redis",
)
MINUTE_WINDOW = SlidingWindow(
    name="payments_per_minute",
    limit=120,
    window=timedelta(minutes=1),
    backend="redis",
)
IN_FLIGHT = ConcurrencyReservation(
    name="payments_in_flight",
    slots=8,
    lease=timedelta(minutes=2),
)


@actor(
    queue="payments",
    rate_limits=[BURST_BUCKET, MINUTE_WINDOW],
    reservations=[IN_FLIGHT],
    retry=RetryPolicy(
        kind="transient",
        max_attempts=5,
        backoff="exponential",
        base=timedelta(seconds=2),
        cap=timedelta(minutes=1),
    ),
    retry_classifier=make_rate_limit_aware_classifier("transient"),
    non_retryable_exceptions=(CardDeclined,),
)
async def charge_customer(payload: ChargeRequest) -> ChargeResult:
    status, retry_after = await post_charge(payload)
    if status == 429:
        raise VendorRateLimited(retry_after)
    if status == 402:
        raise CardDeclined("the issuer declined the charge")
    return ChargeResult(charge_id=f"ch_{payload.customer_id}")


async def post_charge(payload: ChargeRequest) -> tuple[int, float | None]:
    """Call the vendor here. Return the HTTP status and Retry-After, if any."""
    return 200, None
```

What to notice:

- `rate_limits` and `reservations` accept objects or registered names. Declare them once at import. The worker collects actor-declared limiters at boot.
- A token bucket allows bursts. A sliding window enforces a rate over a period. Use both when the vendor has a burst allowance and a sustained limit.
- `ConcurrencyReservation` caps how many jobs hold a resource at once. The worker heartbeat extends the slot lease while the body runs.
- `retry_classifier=make_rate_limit_aware_classifier("transient")` keeps 429s inside `max_attempts` and honors a server `Retry-After` hint. The built-in recognizes `.status_code == 429`, `.status == 429`, `.response.status_code == 429`, and exceptions whose class is named `RateLimitError`.
- The default `claim_kind="indefinite"` has no attempt ceiling. It stops at `schedule_to_close` when you set one, or at `max_rate_limited_attempts` when you set that. Use `"transient"` when the attempt budget should be the only bound.
- `non_retryable_exceptions` sends permanent vendor declines straight to a failed terminal state.
- When a rate limit denies a job, it is snoozed with no attempt charge. This is different from an actor raising a 429, which the classifier handles.

See [Rate limiting](../guides/rate-limiting.md) for backends and configuration, and [Retries](../guides/retries.md) for the full policy and classifier contract.

## 5. A multi-step workflow with fan-out, reduce, and approval

A workflow is a DAG of ordinary jobs. Promise arguments become edges, `map_source` forks one job per item, a later `step` receives the collected list, and a node can pause on a typed human decision.

```python no-exec - requires a migrated PostgreSQL database and a worker fleet
import asyncio

import asyncpg
from pydantic import BaseModel

from taskq import JobId
from taskq.settings import TaskQSettings
from taskq.workflows import (
    ExecutionPolicy,
    Expired,
    FlowRunner,
    GateDecl,
    HitlClient,
    Promise,
    RunTerminalEvent,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    map_source,
    step,
)


class Batch(BaseModel):
    doc_ids: list[str]


class Extracted(BaseModel):
    doc_id: str
    text: str


class Approval(BaseModel):
    approved: bool
    note: str = ""


class Report(BaseModel):
    published: list[str]
    approval_note: str


REVIEW_GATE = GateDecl(name="Approval", payload_models=(Approval,), timeout_s=3600.0)


async def read_batch(ctx: StepContext, batch: Batch) -> list[str]:
    return batch.doc_ids


async def extract(ctx: StepContext, doc_id: str) -> Extracted:
    return Extracted(doc_id=doc_id, text=f"text of {doc_id}")


async def review(ctx: StepContext, extracted: list[Extracted]) -> Approval:
    outcome = await ctx.wait_signal(
        (Approval,),
        timeout_s=3600.0,
        reason=f"review {len(extracted)} documents before publish",
    )
    match outcome:
        case Approval() as approval:
            return approval
        case Expired():
            return Approval(approved=False, note="review expired")


async def publish(ctx: StepContext, extracted: list[Extracted], approval: Approval) -> Report:
    if not approval.approved:
        return Report(published=[], approval_note=approval.note)
    return Report(
        published=sorted(item.doc_id for item in extracted),
        approval_note=approval.note,
    )


async def audit_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
    print(f"run {event.flow_id} ended: {event.outcome}")


app = WorkflowApp()


@app.workflow(
    "publish_docs",
    on_terminal=TerminalEffect(
        body=audit_terminal,
        policy=ExecutionPolicy(actor="wf-audit", queue="reports"),
    ),
)
def publish_docs() -> Promise[Report]:
    docs: Promise[list[str]] = step(read_batch, Batch(doc_ids=["doc-1", "doc-2"]), key="batch")
    extracted: Promise[list[Extracted]] = map_source(docs, extract, on_failure="collect")
    approval: Promise[Approval] = step(review, extracted, key="review", gates=(REVIEW_GATE,))
    return build(step(publish, extracted, approval, key="publish"))


async def approve_next_hold(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> None:
    hitl = HitlClient(pool, schema)
    while True:
        holds = await hitl.list(run=flow_id)
        if holds:
            await hitl.resolve(
                holds[0].hold_id,
                Approval(approved=True, note="looks good").model_dump(),
                principal="docs@example.com",
            )
            return
        await asyncio.sleep(2.0)


async def wait_for_result(runner: FlowRunner, flow_id: JobId) -> Report:
    while True:
        raw = await runner.result(flow_id)
        if raw is not None:
            return Report.model_validate(raw)
        await asyncio.sleep(2.0)


async def main() -> None:
    settings = TaskQSettings.load()
    pool = await asyncpg.create_pool(str(settings.resolved_pg_dsn_direct))
    schema = str(settings.schema_name)
    try:
        runner = FlowRunner(app.get("publish_docs"), pool, schema)
        claim = await runner.create_flow()
        print(claim.flow_id, claim.kind)

        await approve_next_hold(pool, schema, claim.flow_id)
        report = await wait_for_result(runner, claim.flow_id)
        print(report.model_dump_json())
    finally:
        await pool.close()


asyncio.run(main())
```

What to notice:

- `step(...)` returns a `Promise[T]` inferred from a plain body's return annotation. Passing a promise as an argument to another `step` creates the dependency edge. An `@app.actor` handle is a `WorkflowActor[P, R]` that preserves `R` through the wiring verbs; see [Typing and build-time validation](../guides/workflows/building-flows.md#typing-and-build-time-validation).
- `map_source(docs, extract)` forks one child job per item. The derived join collects the results as `list[Extracted]`. With `on_failure="collect"`, successful items reach the reduce step and the failed items are recorded on the join row.
- `review` holds on a typed `Approval`. `ctx.wait_signal()` returns the decision or `Expired`, and the `match` handles both. The timeout at the wait site sets the runtime deadline; `GateDecl.timeout_s` feeds compile-time checks and diagrams, so keep them equal.
- `HitlClient.list(run=...)` returns one entry per pending hold. `resolve()` validates the payload against the gate's declared models, then resumes the node.
- `on_terminal` is materialized as a normal bounded job. It is scheduled once per run, and its body is at-least-once if a worker crashes. The hook's actor and queue must be served by your fleet. Use an idempotency marker in your own transaction if the side effect must happen once.
- `FlowRunner.create_flow()` writes the run and its node rows; the worker fleet executes them. This graph declares `on_terminal`, which requires upgraded fleet workers, so the in-process `FlowRunner.drive()` refuses it by design. Run it on a worker fleet from the same TaskQ release.
- `approve_next_hold()` polls `HitlClient.list()` until the review node holds, then resolves it. `wait_for_result()` polls `runner.result()` because the run continues on the workers after `create_flow()` returns.

See [Workflows](../guides/workflows.md) for fan-out options, typing rules, timers, and operations.

## 6. Recurring work with cron

Register a schedule with `cron()` at import time. The worker's maintenance leader fires it on the declared cadence and enqueues the named actor.

```python
from datetime import UTC, datetime

import asyncpg
from pydantic import BaseModel

from taskq import JobContext, RetryPolicy, actor, cron


class SyncTick(BaseModel):
    slot: str


class SyncOutcome(BaseModel):
    ran: bool


def current_slot() -> SyncTick:
    return SyncTick(slot=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M"))


@actor(name="sync_orders", queue="sync", retry=RetryPolicy(max_attempts=3))
async def sync_orders(
    payload: SyncTick,
    ctx: JobContext[SyncTick],
    *,
    db: asyncpg.Pool,
) -> SyncOutcome:
    async with db.acquire() as conn:
        async with conn.transaction():
            inserted = await conn.execute(
                """
                -- sync_runs(slot text primary key, job_id uuid not null)
                INSERT INTO sync_runs (slot, job_id)
                VALUES ($1, $2)
                ON CONFLICT (slot) DO NOTHING
                """,
                payload.slot,
                ctx.job_id,
            )
            if inserted == "INSERT 0 0":
                return SyncOutcome(ran=False)

            await conn.execute("UPDATE orders SET synced_at = now() WHERE synced_at IS NULL")
    return SyncOutcome(ran=True)


cron("* * * * *", "sync_orders", payload_factory="myapp.jobs.current_slot")
# "myapp.jobs" is the module that defines current_slot.
```

What to notice:

- `cron()` registers the schedule as a side effect of the call. Worker startup creates the stored row. With the default `definition_owner="operator"`, an existing row is left alone; pass `definition_owner="code"` when you want boot to update the stored expression.
- `payload_factory` is a dotted import path to a callable that returns a `dict` or a `BaseModel`. It runs on every fire, so `current_slot()` gives each minute a stable key.
- The handler is idempotent because the marker insert and the work share one transaction. A retry re-runs the work only if the first attempt rolled back. A duplicate fire for the same slot inserts nothing and returns early.
- `db: asyncpg.Pool` is injected by the worker's dependency injection. The worker registers the pool for you.
- The six-field form supports seconds, appended after the standard five fields: `"* * * * * */30"` fires every 30 seconds.

See [Cron scheduling](../guides/cron.md) for time zones, DST behavior, per-property schedules, and payload factories.

## 7. Fast unit tests without Docker

`InMemoryBackend` models enqueue, dispatch, retries, snooze, cancellation, and terminal writes in process. `actor_runner` calls a handler directly with a synthetic job context, so most actor tests need no database, no Redis, and no worker.

```python no-exec - pytest module, run with pytest
from __future__ import annotations

from pydantic import BaseModel

from taskq import JobContext as ProductionJobContext
from taskq import JobHandle, actor
from taskq.client import JobsClient
from taskq.testing import InMemoryBackend
from taskq.testing.fixtures import (  # noqa: F401  # pytest fixtures
    ActorRunnerCallable,
    actor_runner,
    memory_jobs,
)


class Lookup(BaseModel):
    sku: str


class Price(BaseModel):
    sku: str
    cents: int


class PricingApi:
    async def price(self, sku: str) -> int:
        return 1299


@actor(name="price_lookup", queue="pricing")
async def price_lookup(
    payload: Lookup,
    ctx: ProductionJobContext[Lookup],
    *,
    api: PricingApi,
) -> Price:
    await ctx.progress(step=1, detail=f"pricing {payload.sku}")
    return Price(sku=payload.sku, cents=await api.price(payload.sku))


def price_stub(payload: dict[str, object], ctx: object) -> dict[str, object]:
    return {"sku": str(payload["sku"]), "cents": 1299}


async def test_handler_with_actor_runner(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    result = await actor_runner(
        price_lookup,
        Lookup(sku="sku-1"),
        backend=memory_jobs,
        api=PricingApi(),
    )
    assert result == Price(sku="sku-1", cents=1299)


async def test_enqueue_and_drain(memory_jobs: InMemoryBackend) -> None:
    memory_jobs.register_stub(price_lookup, price_stub)
    client = JobsClient(memory_jobs)

    handle: JobHandle[Price] = await client.enqueue(price_lookup, Lookup(sku="sku-2"))
    await memory_jobs.run_until_drained()

    assert (await handle.wait(timeout=1.0)).cents == 1299
```

```toml
# pyproject.toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "module"
asyncio_default_test_loop_scope = "module"
```

Save the module as `tests/test_pricing.py` and run `uv run pytest tests/test_pricing.py`. The fixtures come from the imports at the top of the module.

What to notice:

- `memory_jobs` gives each test a fresh backend with a `FakeClock` at `2025-01-01 UTC`. Nothing is shared between tests.
- `actor_runner` mirrors the dispatch decisions a handler can observe: whether `ctx` is passed, which declared dependencies are injected, and the job fields the context reports. The context is a subclass of the production `JobContext`, so the same annotations work in tests and in a worker.
- `register_stub()` executes a stub instead of the handler during `run_until_drained()`. A stub receives the payload as a `dict` and a small context object.
- `run_until_drained()` advances the fake clock for scheduled retries, so retry and snooze tests finish without sleeping.
- A handler annotated with the production `JobContext` accepts the fixture's context unchanged, so the same body runs under a worker and under `actor_runner` without a cast.

See [Testing](../guides/testing.md) for fixtures, dependency injection harnesses, cancellation, assertions, and the Postgres-backed tier.

## Where to go next

- [Jobs and clients](../guides/jobs-clients.md) for enqueue options, handles, idempotency, and `unique_for` details.
- [Actors](../guides/actors.md) for retries, lifecycle hooks, capacity, and isolation.
- [Workers](../guides/workers.md) for running a fleet and shipping the actor registry.
- [Admin UI](../guides/admin-ui.md) for inspecting jobs, queues, workers, and dead letters.
