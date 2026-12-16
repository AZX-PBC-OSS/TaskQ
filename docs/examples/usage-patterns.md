# Production usage patterns

A single working job is the easy part. The hard part is picking the right unit of
work, making retries safe, and keeping one noisy customer from consuming the fleet.
This page shows the patterns that hold up in production, with the code and the
tradeoff for each one.

Each snippet states its prerequisites. Snippets that need infrastructure (a migrated
schema, a worker, Redis) are tagged `no-exec`; the rest run on their own.

## Before you start

- The database schema exists and is migrated: `taskq migrate up`.
- A worker is consuming the queues you enqueue to. See [Workers](../guides/workers.md).
- Redis is configured (`TASKQ_REDIS_URL`, plus the client from
  `uv add "taskq-py[redis]"`) if you use Redis-backed rate limiters or the SSE
  progress stream.

## 1. Choose the right unit of work

TaskQ offers several ways to get work done. They differ in how much the library does
for you, how retries are counted, and how much per-item visibility you keep. Pick the
smallest one that meets the retry and visibility needs of the work.

| Your situation | Use | What to watch |
|---|---|---|
| One unit of work with a typed result and its own retry budget | `@actor` plus `tq.enqueue()` | One job row per call. A retry re-runs the whole body. |
| Up to 1,000 independent items that belong together | `tq.enqueue_batch()` | 1,000-item cap. `unique_for` is not applied on batch paths. |
| A lazy or very large input, inserted incrementally | `tq.enqueue_batch_streaming()` | Chunks commit separately unless you pass `failure_policy` or `finalizer`. |
| Tens of thousands of rows where throughput matters more than dedupe | `tq.enqueue_batch_fast()` | COPY insert. Returns a count, no handles. One duplicate idempotency key aborts the call. |
| Sequential work over items inside one job, partial success allowed | `ctx.for_each()` | No concurrency. A raised pass re-runs every item. |
| Multi-step pipeline with dependencies, per-step retries, joins, or human approval | `WorkflowApp` from `taskq.workflows` | More concepts: definitions, step ledger, run reservations. |
| Repeating work on a clock | `cron()` | One job per fire. Fan-out is the fired actor's job. |

Start with a single actor. Most applications never need more than the first row.

```python
from uuid import UUID

from pydantic import BaseModel

from taskq import JobContext, RetryPolicy, actor


class RenderPayload(BaseModel):
    document_id: UUID
    page_from: int = 1
    page_to: int = 50


class RenderResult(BaseModel):
    pages_rendered: int


@actor(queue="io", retry=RetryPolicy(max_attempts=3), max_concurrent=8)
async def render_document(
    payload: RenderPayload, ctx: JobContext[RenderPayload]
) -> RenderResult:
    ctx.check_cancelled()
    pages = payload.page_to - payload.page_from + 1
    return RenderResult(pages_rendered=pages)


if __name__ == "__main__":
    print(render_document.name, render_document.queue)
```

Escalate to a batch when many items share one deadline and one report, and to
`ctx.for_each` when the items are only meaningful together. The two batch call sites
look like this:

```python no-exec - needs a migrated schema and an enqueuing client
from taskq import EnqueueItem

from myapp.actors import RenderPayload, render_document

items = [
    EnqueueItem(
        actor_ref=render_document,
        payload=RenderPayload(document_id=doc_id),
        idempotency_key=f"render:{doc_id}",
    )
    for doc_id in document_ids
]

batch = await tq.enqueue_batch(items, batch_id=batch_id)  # handles per item
inserted = await tq.enqueue_batch_fast(items)  # COPY, count only, no handles
```

!!! warning "Tradeoffs"
    A batch is not a transaction of execution. Each child job runs and retries on
    its own. Use `failure_policy=AbortBatchAfter(consecutive_failures=...)` (it is
    importable from `taskq`) to stop the batch after a run of failures, and pass a
    `finalizer` item when one job must report the outcome. The finalizer is
    dispatched immediately and is not stamped with the batch id, so its payload must
    carry `batch_id` and its body must call `wait_for_batch()` itself (see section 6).

## 2. Write jobs in the same transaction as your data

If you insert an order and then enqueue its fulfilment job, a crash between the two
writes leaves an order that never ships. Doing it in the other order leaves a job
pointing at a row that was rolled back. Passing your own `asyncpg.Connection` to
`enqueue()` puts both writes in one transaction, so they commit or roll back
together.

```python no-exec - needs your application pool, a domain table, and a worker
import asyncpg

from taskq import IdempotencyKey, TaskQ

from myapp.actors import FulfillPayload, fulfill_order


async def place_order(tq: TaskQ, pool: asyncpg.Pool, order: OrderPayload) -> int:
    async with pool.acquire() as conn:
        async with conn.transaction():
            order_id: int = await conn.fetchval(
                "INSERT INTO orders (customer_id, total_cents) "
                "VALUES ($1, $2) RETURNING id",
                order.customer_id,
                order.total_cents,
            )
            await tq.enqueue(
                fulfill_order,
                FulfillPayload(order_id=order_id),
                connection=conn,
                idempotency_key=IdempotencyKey(f"fulfill:{order_id}"),
            )
    return order_id
```

The same `connection=` keyword works on `enqueue_batch()`,
`enqueue_batch_streaming()`, `enqueue_batch_fast()`, and the in-actor
`ctx.jobs.enqueue()`. Every TaskQ write inside the block joins the transaction. The
batch form looks the same:

```python no-exec - the same block, with a batch instead of one job
async with conn.transaction():
    await conn.execute("UPDATE orders SET status = 'queued' WHERE id = $1", order_id)
    await tq.enqueue_batch(items, connection=conn)
```

What this gives you:

- The job row and your business rows share one commit. A rollback removes both.
- The dispatch wake-up `NOTIFY` is transactional. Listeners see it only after the
  outer commit, and never on a rollback.
- `unique_for` and `max_pending` advisory locks span your transaction until it ends,
  so keep the transactional block short and free of slow network calls.

!!! warning "Tradeoffs"
    One connection carries one unit of work. Running two TaskQ writes concurrently on
    the same connection raises `ConcurrentConnectionError`; await them in sequence or
    use separate connections. `singleton` collisions and bounded idempotency-key lock
    timeouts run inside a savepoint when your connection is already in a transaction,
    so a caught refusal leaves your outer transaction usable.

## 3. Make duplicate work safe

There are two duplicate problems, and they need different tools. The same enqueue can
arrive twice from an upstream retry, and the same job can run twice because a worker
died after doing the work but before recording the result. A third tool limits how
many jobs exist at all.

| Problem | Tool | Applies to |
|---|---|---|
| The same enqueue arrives twice | `idempotency_key` (plus `idempotency_scope`) | Single enqueue and `enqueue_batch` items; the fast path aborts on a duplicate |
| At most one job per business entity inside a time window | `unique_for` on the actor plus `identity_key` at enqueue | Single `enqueue()` only |
| At most one active job for an actor | `@actor(singleton=True)` | Every insert path, enforced by a unique index |

Deduplicate the enqueue with a key derived from the business event:

```python no-exec - needs a migrated schema and an enqueuing client
from taskq import IdempotencyKey

from myapp.actors import ChargePayload, charge_invoice

handle = await tq.enqueue(
    charge_invoice,
    ChargePayload(invoice_id=invoice.id, amount_cents=invoice.total_cents),
    idempotency_key=IdempotencyKey(f"charge:{invoice.id}"),
)
if handle.was_existing:
    print("already enqueued, reusing", handle.job_id)
```

For a time window, declare `unique_for` on the actor and pass `identity_key` at the
call site:

```python no-exec - actor and client are defined by the caller
from datetime import timedelta

from taskq import actor


@actor(queue="sync", unique_for=timedelta(hours=1))
async def sync_account(payload: SyncPayload) -> None:
    ...


# unique_for compares (actor, identity_key) inside the window. Without
# identity_key it is a no-op that logs one warning per actor.
handle = await tq.enqueue(
    sync_account,
    SyncPayload(account_id="acct_123"),
    identity_key="acct_123",
)
```

`unique_for` is evaluated before `max_pending`, and a hit returns the existing
handle without counting against capacity. It is not applied on any batch path: two
batch items with the same `(actor, identity_key)` both insert, and dispatch admits
only one of them at a time (best effort, as the tradeoff below explains).

Survive a duplicate run by making the side effect idempotent at the provider, keyed
by the business identifier rather than by the job:

```python no-exec - actor and provider client are defined by the caller
from taskq import JobContext, RetryPolicy, actor


@actor(queue="billing", retry=RetryPolicy(max_attempts=5))
async def charge_invoice(
    payload: ChargePayload, ctx: JobContext[ChargePayload]
) -> ChargeResult:
    ctx.log.info("charge.start", invoice_id=payload.invoice_id, attempt=ctx.attempt)
    # Two separately enqueued jobs for one invoice collapse onto the same key.
    # A re-run of THIS job (a crash after the call, a reclaimed lease) also
    # collapses onto it, which is why the business id is the key.
    return await provider.charge(
        amount_cents=payload.amount_cents,
        idempotency_key=f"invoice:{payload.invoice_id}",
    )
```

TaskQ guarantees at-least-once execution, not exactly-once side effects. A worker
that dies between the provider call and the terminal write leaves the job to be
reclaimed and retried, so the provider key is what protects you.

To bound the dedupe window, namespace the key with `idempotency_scope` (for example
`scope=f"billing-{period}"`). There is no time-to-live: a key deduplicates until the
row is pruned, so a period bucket in the scope or the key is how you express "once
per day".

!!! warning "Tradeoffs"
    `identity_key` serialization is best-effort, not a mutex: two dispatchers can
    each see an identity as idle and admit a job. For a hard per-tenant limit, use a
    `ConcurrencyReservation` or a `KeyedReservationRef` (section 4).

## 4. Keep tenants from starving each other

The default queue mode is `strict_fifo`, which serves jobs in order. One tenant's
100,000-job backlog then sits in front of everyone else's work. Round-robin dispatch
interleaves jobs by `fairness_key` instead, so each tenant gets a turn.

Three steps:

1. Stamp `fairness_key` on every enqueue. Use a stable tenant identifier.
2. Switch the queue to `round_robin`.
3. Optionally cap how many of the queue's slots one key may hold.

```bash
taskq queues set-mode ingest round_robin
taskq queues set-max-concurrent-per-key ingest --max-concurrent-per-key 8
```

```python no-exec - needs a migrated schema and an enqueuing client
from taskq import EnqueueItem

from myapp.actors import IngestPayload, ingest_document

for tenant_id, documents in batch_by_tenant.items():
    await tq.enqueue_batch(
        [
            EnqueueItem(
                actor_ref=ingest_document,
                payload=IngestPayload(
                    tenant_id=tenant_id, document_id=doc.document_id
                ),
                fairness_key=tenant_id,
                idempotency_key=f"ingest:{tenant_id}:{doc.document_id}",
            )
            for doc in documents
        ]
    )
```

The per-key cap bounds how many leased slots one partition may hold at once. It is
not the queue's own cap, which `taskq queues set-max-concurrent` owns and which still
applies above it. The setting requires `round_robin`; setting it on a `strict_fifo`
queue raises `ValueError` and names the order to apply the two changes in.

For a hard per-tenant concurrency limit that works in any queue mode, declare a keyed
reservation on the actor:

```python no-exec - actor and payload are defined by the caller
from datetime import timedelta

from taskq import actor
from taskq.ratelimit import KeyedReservationRef


@actor(
    queue="ingest",
    reservations=[
        KeyedReservationRef.typed(
            IngestPayload,
            base_name="tenant-ingest-slots",
            key_fn=lambda p: p.tenant_id,
            slots=4,
            lease=timedelta(minutes=5),
        )
    ],
)
async def ingest_document(payload: IngestPayload) -> None: ...
```

!!! warning "Tradeoffs"
    - `fairness_key` is written and ignored on `strict_fifo` queues. Check the mode
      before you assume fairness is on.
    - Jobs enqueued without a key share one `__null__` partition, which degrades
      round-robin to FIFO for that group.
    - Partition buckets are created from caller-supplied keys and are bounded per
      process by `TASKQ_MAX_PARTITION_RESERVATIONS`. A tenant population above that
      bound gets denials on every replica at once, because the guardrail does not
      scale with replica count.
    - Keyed reservations are bounded by `TASKQ_MAX_KEYED_RESERVATIONS`, also per
      process.

## 5. Call rate-limited APIs and LLM providers

Rate limits belong at the edge of the work, before the expensive call. TaskQ offers
two layers: admission control declared on the actor, and an explicit acquire inside
the body.

Declare the limits on the actor. The worker acquires every declared bucket and
reservation before it runs the body, and a denial reschedules the job without
running it.

```python
from datetime import timedelta

from pydantic import BaseModel

from taskq import JobContext, RetryPolicy, actor
from taskq.ratelimit import (
    ConcurrencyReservation,
    KeyedRateLimitRef,
    KeyedReservationRef,
    SlidingWindow,
    TokenBucket,
)


class SummarizePayload(BaseModel):
    tenant_id: str
    document_id: str
    max_output_tokens: int


@actor(
    queue="llm",
    retry=RetryPolicy(kind="indefinite", time_budget=timedelta(hours=6)),
    rate_limits=[
        TokenBucket("llm-input-tokens", capacity=200_000, refill_per_second=2_000),
        SlidingWindow(
            "vendor-per-minute",
            limit=60,
            window=timedelta(minutes=1),
            backend="postgres",
        ),
        KeyedRateLimitRef.typed(
            SummarizePayload,
            base_name="tenant-llm-tokens",
            key_fn=lambda p: p.tenant_id,
            capacity=100_000,
            refill_per_second=1_000,
            cost_fn=lambda p: p.max_output_tokens,
        ),
    ],
    reservations=[
        ConcurrencyReservation("llm-engine", slots=4, lease=timedelta(minutes=2)),
        KeyedReservationRef.typed(
            SummarizePayload,
            base_name="tenant-llm-slots",
            key_fn=lambda p: p.tenant_id,
            slots=2,
            lease=timedelta(minutes=5),
        ),
    ],
)
async def summarize(
    payload: SummarizePayload, ctx: JobContext[SummarizePayload]
) -> None:
    ctx.log.info("summarize", tenant=payload.tenant_id, document=payload.document_id)


if __name__ == "__main__":
    print(summarize.name, len(summarize.rate_limits), len(summarize.reservations))
```

`cost_fn` derives the token cost from the validated payload, so a 400-token summary
and a 40,000-token summary charge their own buckets. The default cost is one token.
A cost larger than the bucket's capacity can never be admitted, so keep the capacity
at or above your largest single job.

A denial is not a failure. The worker snoozes the job, refunds the attempt, and
increments `rate_limit_blocked_count` on the row. Nothing is charged to
`max_attempts`. For an `indefinite` retry policy, `time_budget` becomes the row's
`schedule_to_close`, and that deadline is what eventually ends a job that is denied
forever. That pairing is why the example above declares both.

When the cost is not known until the body runs, acquire inside the body and defer on
denial:

```python no-exec - needs worker DI providers and a registered bucket
from datetime import timedelta

import redis.asyncio as redis_async

from taskq import JobContext, Snooze, actor
from taskq.ratelimit import RateLimitRegistry
from taskq.settings import WorkerSettings


@actor(queue="llm")
async def embed_document(
    payload: EmbedPayload,
    ctx: JobContext[EmbedPayload],
    *,
    limits: RateLimitRegistry,
    settings: WorkerSettings,
    redis: redis_async.Redis,
) -> None:
    batch = plan_embedding_batches(payload)  # cost depends on the input
    async with limits.acquire(
        "llm-input-tokens",
        count=batch.token_count,
        settings=settings,
        redis_client=redis,
    ) as decision:
        if not decision.allowed:
            # Snooze never spends the retry budget; the worker floors the delay.
            raise Snooze(decision.retry_after or timedelta(seconds=30))
        await batch.send()
```

For an HTTP client that returns 429, let the exception propagate and let a retry
classifier translate it. The classifier recognizes `ReservationUnavailable` with
`source="rate_limit"`, common 429 attribute layouts, and any exception class named
`RateLimitError`, and it honors a `Retry-After` header when one is present.

```python no-exec - actor, payload, and HTTP client are defined by the caller
from taskq import RetryPolicy, actor, make_rate_limit_aware_classifier


@actor(
    queue="vendor",
    retry=RetryPolicy(max_attempts=8),
    # transient: bounded retries, the server's delay honored inside the budget.
    retry_classifier=make_rate_limit_aware_classifier(claim_kind="transient"),
)
async def call_vendor_api(payload: VendorPayload) -> VendorResult:
    return await vendor.post(payload)  # a 429 propagates to the classifier
```

!!! warning "Tradeoffs"
    The default claim kind is `indefinite`, which retries until a deadline stops it.
    An actor with no `schedule_to_close` and no `time_budget` then retries a sustained
    429 storm forever. Pass `claim_kind="transient"` for a bounded budget, or
    `max_rate_limited_attempts=N` to defer indefinitely for N attempts and fall back
    to the static policy afterwards. One registered after another classifier never
    sees a 429 the earlier one claimed, so put domain classifiers first.

    If you want to back off without spending budget anywhere, `raise Snooze(delay)`.
    `RetryAfter(delay, consume_budget=False)` gives the same free deferral with a
    server-style name.

## 6. Isolate failures per item inside a batch job

A fan-out actor that reads 500 records should not fail all 500 because one row is
unreadable. `ctx.for_each()` runs an async callable over the items one at a time,
records each ordinary exception, and keeps going.

```python no-exec - actor and dependencies are defined by the caller
from datetime import timedelta

from taskq import JobContext, RetryPolicy, actor


@actor(
    queue="io",
    retry=RetryPolicy(max_attempts=2),
    start_to_close=timedelta(minutes=20),
)
async def reindex_items(
    payload: ReindexPayload, ctx: JobContext[ReindexPayload]
) -> ReindexReport:
    outcomes = await ctx.for_each(
        payload.items,
        reindex_one,
        abort_on=(AuthenticationError, ConnectionError),
    )
    for item, exc in outcomes.failed:
        ctx.log.warning("reindex.item_failed", item_id=item.id, error=str(exc))

    if outcomes.failed_count > outcomes.total * 0.1:
        # Raising re-runs the whole pass on retry. Only do this when the
        # failing items are likely to succeed next time.
        raise RuntimeError(
            f"{outcomes.failed_count} of {outcomes.total} items failed"
        )
    return ReindexReport(total=outcomes.total, succeeded=outcomes.succeeded)
```

`abort_on` lists exceptions that describe the run rather than the item, such as an
authentication failure or a lost connection. They end the pass immediately and fail
the job, instead of being counted as 500 item failures. Cancellation is checked
before every item, and the control-flow signals `Snooze`, `RetryAfter`, and
`ReservationUnavailable` always propagate.

A finalizer job that must wait for a batch uses `wait_for_batch()`. Inside an actor
it raises `Snooze` while children are in flight, so the finalizer sleeps without
spending attempts:

```python no-exec - actor, pool, and settings are provided by the worker
from datetime import timedelta

import asyncpg

from taskq import JobContext, RetryPolicy, actor, wait_for_batch
from taskq.settings import WorkerSettings


@actor(queue="io", retry=RetryPolicy(max_attempts=10))
async def finish_import(
    payload: FinalizePayload,
    ctx: JobContext[FinalizePayload],
    *,
    pool: asyncpg.Pool,
    settings: WorkerSettings,
) -> ImportReport:
    status = await wait_for_batch(
        pool,
        payload.batch_id,
        schema=settings.schema_name,
        snooze_interval=timedelta(seconds=5),
        expect_at_least=payload.expected_items,
    )
    if status.failed:
        ctx.log.warning(
            "import.partial",
            failed=status.failed,
            succeeded=status.succeeded,
        )
    return ImportReport(succeeded=status.succeeded, failed=status.failed)
```

!!! warning "Tradeoffs"
    `for_each` is sequential and single-task. It does not offload sync callables to a
    thread, and a non-awaitable return value raises `TypeError`. When items need
    independent retry budgets, or when the pass is long enough that re-running all of
    it is expensive, enqueue one job per item and let each retry on its own.

## 7. Long-running jobs: progress, cancellation, and resume

Long jobs need three things: a progress signal a human can watch, a clean exit when
someone cancels, and a place to resume from after a crash.

Report progress through the context. Values are merged last-writer-wins, so a caller
can send `step` and `percent` independently.

```python no-exec - actor and work functions are defined by the caller
from datetime import timedelta

from taskq import JobContext, actor


@actor(queue="cpu", start_to_close=timedelta(hours=2))
async def rebuild_index(
    payload: RebuildPayload, ctx: JobContext[RebuildPayload]
) -> RebuildResult:
    done = await load_checkpoint(ctx.job_id)
    remaining = [shard for shard in payload.shards if shard > done]
    total = len(payload.shards)

    for index, shard in enumerate(remaining, start=done + 1):
        ctx.check_cancelled()
        await rebuild_shard(shard)
        await save_checkpoint(ctx.job_id, shard)
        await ctx.progress(
            step=index,
            percent=100.0 * index / total,
            detail=f"shard {shard}",
        )
    return RebuildResult(shards=len(payload.shards))
```

Cancellation is cooperative. The worker sets `ctx.cancel_event` when it observes a
cancel request, and your body must raise. Returning normally after a cancel request
marks the job `succeeded`, which silently reports cancelled work as done.
`ctx.check_cancelled()` raises `asyncio.CancelledError` for you. Sync actors poll
`ctx.should_abort()` in their loop instead.

Resumability is yours to store. `ctx.job_id` is stable across attempts and
`ctx.attempt` is 1-indexed, so a checkpoint keyed by `job_id` survives a retry. TaskQ
does not ship a checkpoint table for plain actors. For a multi-step pipeline whose
completed steps must not re-run, use the workflow engine, which records step
outcomes in its ledger.

Progress reaches Postgres on a coalescing interval (`TASKQ_PROGRESS_COALESCE_INTERVAL`,
default 0.5 s), so intermediate calls do not each cost a write. The `data` dict is
capped at `TASKQ_PROGRESS_DATA_MAX_BYTES` (default 16 KiB), and an oversized call
raises `ProgressTooLarge`.

To stream progress to a browser, mount the SSE router and pass the client you already
have:

```python no-exec - needs a FastAPI app, an open TaskQ client, and Redis
from fastapi import FastAPI

from taskq import TaskQ
from taskq.web.progress import create_router

app = FastAPI()
# Open this in the app's lifespan: await tq.open() / await tq.close().
tq = TaskQ(dsn=settings.resolved_pg_dsn_pooled)

app.include_router(
    create_router(client=tq, auth_dependency=require_authenticated_user),
    prefix="/jobs",
)
```

That exposes `GET /jobs/api/job/{job_id}/progress/stream` and
`GET /jobs/api/job/{job_id}/state`. A client without Redis still answers the state
route and returns HTTP 503 `redis_not_configured` for the stream. Add
`?include_children=true` to follow a fan-out tree; tree streams refuse a resume
cursor.

```javascript
const stream = new EventSource(`/jobs/api/job/${jobId}/progress/stream`);

stream.addEventListener("progress", (event) => {
  const payload = JSON.parse(event.data);
  renderProgress(payload);
});

stream.addEventListener("terminal", (event) => {
  const payload = JSON.parse(event.data);
  renderProgress(payload);
  stream.close();
});
```

!!! warning "Tradeoffs"
    Progress is best-effort: the Redis publish is fire-and-forget and may arrive out
    of order, and the stream discards older sequence numbers. The Postgres row is the
    durable source of truth. Do not treat a dropped frame as a state change.

## 8. React to lifecycle events

Every recorded transition is appended to `taskq.job_events`. `TaskQ.watch_events()`
tails that log from a cursor you persist, which makes it suitable for audit trails,
metrics, and downstream notifications. The module-level
`taskq.events.watch_events(tq, ...)` is the same feed as a function, for code that
does not hold the client method.

```python no-exec - needs an open TaskQ client and a cursor store
from taskq import TaskQ
from taskq.exceptions import EventRetentionGapError


async def forward_events(tq: TaskQ, cursors: CursorStore) -> None:
    cursor = await cursors.load()  # 0 replays from the oldest retained row
    try:
        async for event in tq.watch_events(
            after_id=cursor,
            kinds=["state_change", "cancel_request"],
            queues=["billing"],
        ):
            await deliver_to_webhook(event)
            cursor = event.event_id
            await cursors.save(cursor)  # persist after processing
    except EventRetentionGapError:
        await alert_ops("event log retention passed our cursor")
        raise
```

Delivery is at-least-once and ordered by `event_id`. Deduplicate on `event_id` in the
consumer, and save the cursor only after the side effect succeeds; a crash in between
re-delivers that one event. Each `EventRow` carries `event_id`, `job_id`,
`occurred_at`, `kind`, and a `detail` dict. A `state_change` detail contains
`from_state` and `to_state`, plus `worker_id` when a worker wrote it. A
`cancel_request` detail contains `reason` when one was supplied.

Progress updates are not written to this log. Use `tq.stream(job_id)` for per-job
progress, or the SSE route from section 7.

!!! warning "Tradeoffs"
    There is no `LISTEN` connection: the feed polls through the client's pool, so a
    stopped subscriber costs one bounded page scan per interval and returns its
    connection immediately. If the cursor falls behind the retention watermark, the
    feed ends with `EventRetentionGapError` instead of skipping ahead.

## 9. Fan out on a schedule

A cron schedule fires one job. For per-tenant work, fire a light trigger that
enqueues one child job per tenant, so each tenant retries, waits for rate limits, and
appears in the admin UI on its own.

```python no-exec - this fence is the trigger module, e.g. myapp/jobs.py
from datetime import UTC, datetime, timedelta

from taskq import IdempotencyKey, JobContext, RetryPolicy, actor, cron


@actor(queue="triggers", retry=RetryPolicy(max_attempts=3))
async def nightly_tenant_sync(
    payload: NightlyPayload, ctx: JobContext[NightlyPayload]
) -> None:
    for tenant_id in await list_active_tenants():
        await ctx.jobs.enqueue(
            sync_tenant,
            SyncPayload(tenant_id=tenant_id),
            fairness_key=tenant_id,
            idempotency_key=IdempotencyKey(
                f"nightly:{payload.run_date}:{tenant_id}"
            ),
        )


def nightly_payload() -> dict[str, object]:
    return {"run_date": datetime.now(UTC).date().isoformat()}


# The dotted path resolves in the worker's import path, so this module is
# importable and declares both the actor and the factory.
cron(
    "0 2 * * *",
    "nightly_tenant_sync",
    payload_factory="myapp.jobs.nightly_payload",
    name="nightly-tenant-sync",
)
```

The run date in the child key is what makes an overlapping or repeated fire safe: the
second trigger enqueues the same keys and gets the existing handles back. Each child
then has its own attempt budget, its own `start_to_close`, and its own row in the
admin UI.

For a small, fixed tenant list, one schedule per tenant is also valid. Give each
schedule a distinct `name` and an `identity_key`, and the same actor's `unique_for`
window can deduplicate an on-demand sync against the scheduled one.

!!! warning "Tradeoffs"
    The trigger's retry budget covers only the enqueue loop. If it fails partway, the
    retry re-enqueues the same keys, gets the existing handles back for the tenants it
    already reached, and continues. Only an exhausted budget hands the remainder to
    the next fire. Keep the trigger's work to one query plus the enqueues and put the
    real work in the children.

## Where to go next

- [Actors](../guides/actors.md): decorator options, handler signatures, DI.
- [Jobs and clients](../guides/jobs-clients.md): enqueue contract, idempotency order, read APIs.
- [Rate limiting](../guides/rate-limiting.md): every primitive, backend, and composition rule.
- [Retries](../guides/retries.md): policies, classifiers, and control-flow exceptions.
- [Progress](../guides/progress.md): SSE wiring, authorization, and the browser client.
- [Lifecycle events](../guides/lifecycle-events.md): cursors, filters, and a webhook recipe.
- [Cron scheduling](../guides/cron.md): expressions, timezones, and per-property schedules.
