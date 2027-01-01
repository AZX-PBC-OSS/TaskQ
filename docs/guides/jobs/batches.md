# Batch Enqueue

Batch enqueue writes many jobs in one database round trip. Use it for fan-out
from a dispatcher, for bulk backfills, and for cron jobs that create one job per
tenant or per document. The three methods differ in throughput, in what they
return, and in how they fail.

| Method | Round trips | Max items | Returns | Use it for |
| --- | --- | --- | --- | --- |
| `enqueue_batch()` | One INSERT | 1,000 | `BatchHandle` with a handle per item | The default for fan-out and managed batches |
| `enqueue_batch_streaming()` | One INSERT per chunk | Unbounded iterable | `BatchHandle` | Lazy inputs and materialized lists over 1,000 items |
| `enqueue_batch_fast()` | One `COPY FROM` | 50,000 | Row count | Bulk import and backfill where throughput wins |

## Example

```python
from pydantic import BaseModel

from taskq import EnqueueItem, TaskQ, actor, wait_for_batch
from taskq.exceptions import BatchMaxPendingExceededError


class NotifyPayload(BaseModel):
    user_id: str
    message: str


@actor(queue="notifications", max_pending=10_000)
async def send_notification(payload: NotifyPayload) -> None:
    # ... deliver the notification ...
    pass


async def notify_users(tq: TaskQ, user_ids: list[str], message: str) -> None:
    items = [
        EnqueueItem(
            actor_ref=send_notification,
            payload=NotifyPayload(user_id=uid, message=message),
            idempotency_key=f"send_notification:{uid}:{message[:32]}",
        )
        for uid in user_ids
    ]

    try:
        batch = await tq.enqueue_batch(items)
    except BatchMaxPendingExceededError as exc:
        refusal = exc.refusals[0]
        print(f"notification queue full ({refusal.current_count}/{refusal.max_pending})")
        return

    print(f"enqueued {batch.size} notifications, batch_id={batch.batch_id}")

    # wait_for_batch owns the poll cadence on the client's own pool:
    # snooze_via_exception=False blocks until every child is terminal.
    status = await wait_for_batch(
        tq.pg_pool,
        batch.batch_id,
        schema=tq.schema,
        snooze_via_exception=False,
    )
    print(f"batch done: {status.succeeded} ok, {status.failed} failed")
```

The worker must consume the queue the actor lives on:
`taskq worker --actors myapp.actors:registry --queues notifications`.

## `enqueue_batch()`

```python no-exec - fragment, names bound by an earlier fence
async def enqueue_batch[R: BaseModel | None](
    self,
    items: Sequence[EnqueueItem[R]],
    *,
    batch_id: UUID | None = None,
    connection: "asyncpg.Connection | PoolConnectionProxy | None" = None,
    failure_policy: BatchFailurePolicy | None = None,
    finalizer: EnqueueItem[Any] | None = None,
) -> BatchHandle[R]: ...
```

Writes every item in one batched INSERT and returns a `BatchHandle` holding one
`JobHandle` per item. All items share a single `batch_id`, written into each job's
`metadata.batch_id`. Omit `batch_id` and a UUIDv7 is generated.

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `items` | `Sequence[EnqueueItem[R]]` | required | 1 to 1,000 items |
| `batch_id` | `UUID \| None` | generated | Shared identifier for the batch |
| `connection` | `asyncpg.Connection \| PoolConnectionProxy \| None` | `None` | Your own connection, for a transactional enqueue |
| `failure_policy` | `BatchFailurePolicy \| None` | `None` | Abort the batch after a run of consecutive failures. See [Failure policies](#failure-policies). |
| `finalizer` | `EnqueueItem[Any] \| None` | `None` | A job enqueued beside the batch that gates on child completion. See [Finalizers](#finalizers). |

### `EnqueueItem[R]`

The item is generic over the actor's result model, so a batch of one actor's
items comes back as `BatchHandle[R]`, and a mixed batch comes back as
`BatchHandle[ResultA | ResultB]`.

```python no-exec - fragment, names bound by an earlier fence
from taskq import EnqueueItem

EnqueueItem(
    actor_ref=my_actor,  # ActorRef[P, R]
    payload=MyPayload(...),  # validated against actor.payload_type
    scheduled_at=None,
    priority=None,
    queue=None,  # durable queue override for this item
    fairness_key=None,
    idempotency_key=None,  # at most 1024 UTF-8 bytes by default
    idempotency_scope=None,
    identity_key=None,
    trace_id=None,  # active OTel span unless this item overrides it
    span_id=None,
    metadata={},
    tags=None,
    start_to_close=None,  # per-attempt execution timeout
)
```

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `actor_ref` | `ActorRef[Any, R]` | required | The actor to dispatch |
| `payload` | `BaseModel` | required | Validated against `actor_ref.payload_type` before any INSERT |
| `scheduled_at` | `datetime \| None` | `None` | Deferred execution time |
| `priority` | `int \| None` | `None` | Dispatch priority inside the queue. An explicit value wins over the actor's effective default. See [Actor defaults](../jobs-clients.md#actor-defaults-priority-and-tags). |
| `queue` | `QueueName \| None` | `None` | Durable queue override for this item. An explicit value writes `queue` and `queue_override`, pinning the job to that queue for its life across retries, reclaims, snoozes, operator retries, and DLQ redrive; `None` leaves the item unpinned and uses the actor's declared queue for first placement. There is no per-item opt-out equivalent to scalar `durable=False`. See [Durable queue overrides](../jobs-clients.md#durable-queue-overrides). |
| `fairness_key` | `str \| None` | `None` | Fairness grouping key; only affects a `round_robin` queue |
| `idempotency_key` | `IdempotencyKey \| str \| None` | `None` | Per-item idempotency token |
| `idempotency_scope` | `str \| None` | `None` | Per-item scope; `None` or `""` is the global scope. A non-empty scope requires `idempotency_key`. |
| `identity_key` | `IdentityKey \| None` | `None` | Identity string, used by fairness scheduling. A bulk batch does not evaluate `unique_for` with it; a single scalar enqueue does. See [`unique_for` does not apply to bulk batch enqueue](#unique_for-does-not-apply-to-bulk-batch-enqueue). |
| `trace_id` | `str \| None` | active OTel span | Per-item trace ID; overrides the span captured once when the batch call starts. |
| `span_id` | `str \| None` | active OTel span | Per-item span ID; overrides the span captured once when the batch call starts. |
| `metadata` | `dict[str, object]` | `{}` | Per-job metadata. Do not set `batch_id`; the library overwrites it. |
| `tags` | `list[str] \| None` | `None` | Per-job tags, unioned after the actor's default tags. See [Tags](../jobs-clients.md#tags). |
| `start_to_close` | `timedelta \| None` | `None` | Per-item per-attempt timeout, with the same meaning as `enqueue()`'s |

`EnqueueItem.queue` is a durable override on every batch mode and on the
finalizer. It passes the same queue-name and strict-queue validation as a scalar
enqueue. An item or finalizer whose target queue is retiring raises
`QueueRetiringError`: an atomic or single-statement batch writes nothing, while a
plain streaming call fails at the offending chunk, so earlier chunks may already
be committed (see [Plain streams commit chunk by chunk](#enqueue_batch_streaming)).
`SubJobEnqueuer.enqueue_batch()` rejects any item or finalizer carrying `queue`
with `ValueError` before any backend write or buffer mutation.

### `unique_for` does not apply to bulk batch enqueue

`unique_for` is a single-enqueue contract. It applies to `enqueue()` and to
`ctx.jobs.enqueue()`, and to neither `enqueue_batch()`, `enqueue_batch_fast()`,
nor `enqueue_batch_streaming()`.

Inside an actor body there is one exception on the sub-job side: a plain
`ctx.jobs.enqueue_batch()` call with no connection to write on falls back to
writing each item on its own, and that fallback does evaluate `unique_for` per
item, so items sharing an `(actor, identity_key)` inside the window collapse
onto the first stored job. A sub-job batch that has a connection, and every
client batch method, uses bulk writes instead.

The bulk paths write every item without a per-identity preflight, because those
round trips are what bulk throughput exists to avoid. Two items with the same
`(actor, identity_key)` therefore both insert, and the dispatch identity filter
only ensures one runs at a time. Items from an actor with `unique_for` are also
counted in full toward `max_pending`.

Use per-item `idempotency_key`s to deduplicate on the paths that resolve
collisions. `enqueue_batch_fast()` instead rejects a duplicate key and rolls back
its batch.

### Deadline anchoring

On every enqueue path, single, batch, and COPY, an interval-form
`schedule_to_close` from `retry.time_budget` is anchored to the **database clock
at enqueue time**: `clock_timestamp() + interval`. It is never anchored to
`scheduled_at + interval`.

The consequence: a future-scheduled batch item with a short `time_budget` fails
with `error_class='DeadlineExceeded'` before it is ever dispatched. If you batch future-dated
jobs with deadlines, size `time_budget` from enqueue time.

### Validation

- An empty `items` raises `ValueError`.
- More than 1,000 items raises `ValueError`. For larger batches use
  `enqueue_batch_streaming()`; it accepts a materialized list as well as a
  generator and returns the same typed `BatchHandle` with one shared `batch_id`.
- Every item and finalizer payload is validated before any INSERT. One failure
  raises `PayloadValidationError` and leaves no rows inserted.
- Every member and the finalizer carry their actor's effective priority and
  tags: the stored `actor_config` defaults under `TASKQ_ACTOR_DEFAULTS=stored`,
  else the `@actor` declaration. See
  [Actor defaults](../jobs-clients.md#actor-defaults-priority-and-tags). A sized
  batch resolves the snapshot only after validation, so an invalid item still
  refuses before any backend read; a managed stream pre-warms the snapshot once
  at entry and validates lazily, rolling back with nothing committed if a later
  item is invalid.
- `max_pending` admission is partitioned per actor. The backend counts existing
  `pending + scheduled` per actor in one aggregated query, admits every within-cap
  actor's items, and refuses an over-cap actor's items as a whole group rather
  than filling up to the cap. When any actor is refused, the other actors' items
  are still enqueued and `BatchMaxPendingExceededError` raises afterwards, naming
  each refused actor, the refused item indices, and the admitted count. Retry only
  the refused items, or give items `idempotency_key`s and reuse the original
  `batch_id` so a whole-batch retry deduplicates and stays one batch.
- The atomic path, taken when `failure_policy` or `finalizer` is set, keeps
  all-or-nothing behaviour: a cap violation rolls back the whole unit and raises
  plain `MaxPendingExceededError` with nothing committed.
- An idempotency-key collision returns the existing `JobHandle` with
  `was_existing=True`, exactly as single-item `enqueue()` does.

### `BatchHandle[ResultT]`

| Field | Type | Description |
| --- | --- | --- |
| `batch_id` | `UUID` | The shared identifier |
| `job_handles` | `list[JobHandle[ResultT]]` | One handle per item, in enqueue order. With a finalizer, the finalizer's handle is appended last. |
| `item_handles` | `list[JobHandle[ResultT]]` | The batch's own item handles, excluding the finalizer. A fresh list on each access. |
| `size` | `int` | Number of non-finalizer items |
| `finalizer_handle` | `JobHandle[Any] \| None` | The finalizer's handle, or `None` |

`ResultT` is invariant, so a handle typed for one result model is not accepted
where another is expected. If your type checker falls back to `Unknown` when
building items inline, annotate the list explicitly:

```python no-exec - fragment, names bound by an earlier fence
batch = await client.enqueue_batch(
    [EnqueueItem(actor_ref=process_order, payload=OrderPayload(order_id="o_1"))]
)
first_item: JobHandle[OrderResult] = batch.item_handles[0]
result = await first_item.wait()
```

### `BatchHandle.status()`

```python no-exec - fragment, names bound by an earlier fence
async def status(
    self,
    db: asyncpg.Connection,
    *,
    schema: str = "taskq",
) -> BatchCompletionStatus: ...
```

A one-shot snapshot: one `GROUP BY` over `jobs`, using the GIN-indexed
`metadata @>` containment filter.

| Field | Type | Description |
| --- | --- | --- |
| `total` | `int` | Jobs in the batch |
| `pending` | `int` | Jobs still in flight: `pending`, `scheduled`, or `running` |
| `succeeded` | `int` | Jobs that completed successfully |
| `failed` | `int` | Jobs that exhausted retries |
| `cancelled` | `int` | Cancelled jobs |
| `crashed` | `int` | Jobs that crashed without a clean failure |
| `abandoned` | `int` | Jobs abandoned after an operator cancel outlasted the grace periods |
| `is_complete` | `bool` | Computed: `True` when `pending == 0` |

```python no-exec - fragment, names bound by an earlier fence
status = await batch_handle.status(db_connection)
if status.is_complete:
    print(f"batch done: {status.succeeded} succeeded, {status.failed} failed")
else:
    print(f"{status.pending}/{status.total} jobs still running")
```

**Writing your own status SQL?** `status` is the `taskq.job_status` Postgres
enum, not text. A literal comparison fails with ``operator does not exist:
taskq.job_status = text``, so cast it: `WHERE status::text = 'succeeded'`. The
client methods bind the column natively, so this only surfaces in hand-written
operator queries.

**`status()` versus `wait_for_batch()`.** `status()` is a snapshot you call from
client-side code: a request handler, a script, a poll loop.
`wait_for_batch()` defaults to the in-actor form that raises `Snooze` until the
batch finishes. Use `status()` when you only need to know where things stand.

## `enqueue_batch_fast()`

```python no-exec - fragment, names bound by an earlier fence
async def enqueue_batch_fast(
    self,
    items: list[EnqueueItem[Any]],
    *,
    batch_id: UUID | None = None,
    connection: "asyncpg.Connection | PoolConnectionProxy | None" = None,
) -> int: ...
```

Writes jobs with the Postgres `COPY FROM` protocol and returns the number of
inserted rows. It returns no handles, so there is nothing to await or cancel from
the return value.

| Feature | `enqueue_batch()` | `enqueue_batch_fast()` |
| --- | --- | --- |
| Protocol | UNNEST INSERT | COPY FROM |
| Rough throughput | 10K to 50K rows/s | 100K to 500K rows/s |
| Max batch size | 1,000 | 50,000 |
| Idempotency keys | Honoured, with `ON CONFLICT` | A duplicate aborts the whole batch |
| Return value | `BatchHandle` with per-item handles | Row count |
| `max_pending` | Per-actor partition | Per-actor partition |
| Constraint violations | Per-item handling where possible | All-or-nothing |

Limitations:

- **No idempotency collision handling.** A duplicate
  `(idempotency_scope, idempotency_key)` pair, whether repeated inside the batch
  or already stored, aborts the whole batch with `DuplicateIdempotencyKeyError`
  and writes nothing. A pair held by a different actor raises
  `IdempotencyKeyActorMismatchError` instead, with `existing_job_id=None` when the
  holder was an earlier item of the same batch. Pre-deduplicate before you call.
- **`max_pending` uses the same per-actor partition as `enqueue_batch()`.**
  Within-cap actors' rows are written, an over-cap actor's items are refused, and
  `BatchMaxPendingExceededError` raises after the COPY commits. Retry only the
  refused indices.
- **No handles.** Use `batch_id` to query the rows afterwards.
- **All-or-nothing on constraint violations.** The COPY fails entirely on any
  duplicate key, singleton, or CHECK violation. Only cap admission partitions.
- **`unique_for` is not applied.** Every item writes, and items sharing an
  `(actor, identity_key)` are not deduplicated.

Validation is the same as `enqueue_batch()` except for the bound: an empty list
raises `ValueError`, more than 50,000 items raises `ValueError`, and every payload
is validated before any INSERT.

## `enqueue_batch_streaming()`

```python no-exec - fragment, names bound by an earlier fence
async def enqueue_batch_streaming[R: BaseModel | None](
    self,
    items: Iterable[EnqueueItem[R]],
    *,
    batch_id: UUID | None = None,
    connection: "asyncpg.Connection | PoolConnectionProxy | None" = None,
    failure_policy: BatchFailurePolicy | None = None,
    finalizer: EnqueueItem[Any] | None = None,
    chunk_size: int = 1000,
) -> BatchHandle[R]: ...
```

Accepts any `Iterable`, including a generator and a materialized list over
1,000 items, and inserts in chunks of `chunk_size` from 1 to 1,000. Every item
shares one `batch_id`, and the return value is the same typed `BatchHandle[R]`
as `enqueue_batch()`, with one handle per item in enqueue order. Use it for
unbounded iterables and for materialized lists that exceed the 1,000-item
`enqueue_batch()` cap.

```python no-exec - fragment, payload and actor are declared by the caller
from collections.abc import Iterable

from taskq import EnqueueItem


async def enqueue_from_generator(client: JobsClient, doc_ids: Iterable[str]) -> None:
    def gen() -> Iterable[EnqueueItem[None]]:
        for doc_id in doc_ids:
            yield EnqueueItem(actor_ref=process_doc, payload=DocPayload(id=doc_id))

    batch = await client.enqueue_batch_streaming(gen(), chunk_size=500)
    print(f"enqueued {batch.size} jobs, batch_id={batch.batch_id}")
```

To replace a hand-rolled chunk loop that calls `enqueue_batch()` once per slice,
pass the whole materialized list instead. A hand-rolled loop gives each slice
its own `batch_id` unless you plumb one through by hand, and its errors are
chunk-local:

```python no-exec - fragment, client, batch_id, and payload types are supplied by the caller
from taskq import EnqueueItem

items = [
    EnqueueItem(
        actor_ref=process_doc,
        payload=DocPayload(id=doc_id),
        idempotency_key=f"process_doc:{doc_id}",
    )
    for doc_id in doc_ids
]
batch = await client.enqueue_batch_streaming(items, batch_id=batch_id)
```

Keep per-item `idempotency_key`s on the items when a plain stream may commit a
prefix and be retried. Retrying the full stream must also reuse the original
`batch_id` so the deduplicated prefix and new remainder stay one batch;
batch-wide status, wait, and cancellation are scoped to the returned id.

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `items` | `Iterable[EnqueueItem[R]]` | required | Any non-empty iterable, including a materialized list |
| `batch_id` | `UUID \| None` | generated | Shared identifier |
| `connection` | `asyncpg.Connection \| PoolConnectionProxy \| None` | `None` | Your own connection, for a transactional enqueue |
| `failure_policy` | `BatchFailurePolicy \| None` | `None` | Setting it switches the call to the atomic path on every connection mode |
| `finalizer` | `EnqueueItem[Any] \| None` | `None` | Also switches to the atomic path |
| `chunk_size` | `int` | `1000` | Items per INSERT, 1 to 1,000 |

**With `failure_policy` or `finalizer`, the whole stream is one unit.** The call
delegates to `enqueue_batch_atomic`. With no connection the backend owns the
transaction. An open caller transaction is joined as a nested `SAVEPOINT`; on a
bare caller connection the backend opens one top-level transaction for the whole
call. Nothing lands until the iterable drains, so the incremental commits the
streaming API exists for are gone. The atomic path resolves each actor's
`max_pending` once at call entry, while live counts are still enforced per chunk.

A streaming managed batch writes its `batches` row last, because the final size
is unknown until the iterable drains. A sized `enqueue_batch()` writes the row
first. Either way, members and the batch row become visible together at commit.

**Plain streams commit chunk by chunk.** With no connection, each chunk is its own
pool transaction, so progress is durable incrementally. A bare caller connection
also commits each chunk separately. With no connection or a bare caller
connection, if chunk N fails (a cap refusal, a payload validation error, a
driver error), chunks 1 to N-1 are already committed, nothing is returned, and
the call raises. A cap refusal also commits the
refusing chunk's within-cap actors; payload validation refuses the chunk before
its INSERT. A cap refusal raises `BatchMaxPendingExceededError`
with stream-global refused indices and an `admitted_count` covering every
committed item; items after the refusing chunk were never attempted.

Because of that, a blind retry of the full iterable duplicates the committed
prefix. Retry safely by giving items `idempotency_key`s and reusing the
original `batch_id`, so the retry deduplicates against the committed rows and
the deduplicated prefix and new remainder stay one batch; omitting `batch_id`
on retry generates a new id and splits the prefix into a separate batch, and
batch-wide status, wait, and cancellation are scoped to the returned id.
Alternatively, resume from the refused items, passing the original `batch_id`
so they join the existing batch.

**Plain streams validate and admit chunk by chunk.** Payload validation and
`max_pending` admission run as each chunk is consumed rather than over the
whole input up front, so an invalid item or cap refusal in chunk N is reported
only after chunks 1 to N-1 were validated, admitted, and (without an open caller
transaction) committed. Passing your own `connection` with an open transaction
changes durability only: every chunk joins that transaction, so rows become
durable when you commit and vanish when you roll back, while validation and
admission still run chunk by chunk. The managed arm is the one that validates
inside a single transaction (or savepoint) and rolls the whole unit back on any
failure.

**`unique_for` is not applied here either.** Every item writes, and `unique_for`
items count in full toward `max_pending`. The `idempotency_key` arbiter is applied
on both the per-chunk and the atomic path.

## Failure policies

A `BatchFailurePolicy` decides whether a batch should abort after a run of
consecutive job failures. Pass it as `failure_policy` to `enqueue_batch()` or
`enqueue_batch_streaming()`. Setting it creates a `batches` row.

```python no-exec - fragment, names bound by an earlier fence
from taskq import AbortBatchAfter

batch = await client.enqueue_batch(
    items,
    failure_policy=AbortBatchAfter(consecutive_failures=5),
)
```

After each child reaches a terminal state, the batch policy hook inspects the
outcome:

- **`succeeded`** resets the consecutive-failure counter to zero.
- **`failed`** increments it and, at the threshold, aborts the batch: every
  pending and scheduled child is cancelled and the batch row becomes `aborted`.
  Running jobs continue to completion.
- **`cancelled`** and **`crashed`** leave the counter alone and attempt to
  complete the batch, which succeeds only when no member remains. The attempt is
  arbitrated server-side against the live member set, so a stale attempt can delay
  completion but never complete a batch with non-terminal members.

Those writes are best-effort. A crash between a job's terminal write and its
counter, abort, or completion write loses that one write, and the leader's
stale-batch sweep reconciles the batch status. A lost failure increment delays a
threshold abort to the next failure rather than preventing it.

### `AbortBatchAfter`

```python
from taskq import AbortBatchAfter

AbortBatchAfter(consecutive_failures=5)  # abort after 5 consecutive failures
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `consecutive_failures` | `int` | required | Abort at this many consecutive failures. Must be at least 1. |

### `BatchAbortedError`

`wait_for_batch()` raises it when the batch row is `aborted` and every child is
terminal.

```python no-exec - fragment, names bound by an earlier fence
from taskq import BatchAbortedError, wait_for_batch

try:
    status = await wait_for_batch(db, batch_id)
except BatchAbortedError as exc:
    print(
        f"batch {exc.batch_id} aborted after {exc.consecutive_failures} failures "
        f"(threshold={exc.threshold})"
    )
```

## Finalizers

A finalizer is a job enqueued beside the batch and dispatched immediately. It
gates on child completion with the in-actor `wait_for_batch()` snooze pattern,
which is how you run one reduce step after a fan-out finishes.

```python no-exec - fragment, names bound by an earlier fence
from taskq import AbortBatchAfter, EnqueueItem

finalizer = EnqueueItem(
    actor_ref=summarize_results,
    payload=SummarizePayload(batch_id=batch_id),
)

batch = await client.enqueue_batch(
    items,
    failure_policy=AbortBatchAfter(consecutive_failures=5),
    finalizer=finalizer,
)
```

### One atomic unit

With `failure_policy` or `finalizer` set, the batch row, every child, and the
finalizer are inserted in one atomic unit through the backend's atomic batch
path, on every connection mode. With no `connection` the backend owns the
transaction. With a caller-owned `connection` already in an open transaction,
the unit joins it as a nested `SAVEPOINT`, so a refusal rolls back only this
call's rows and leaves your outer transaction usable. On a bare caller
connection the backend opens one top-level transaction for the call.

A sized call writes the finalizer, then the batch row, then the members. A
streaming call writes the member chunks, then the finalizer, then the batch row
with the final member count.

### The finalizer is not stamped with `batch_id`

The finalizer's metadata does **not** include `batch_id`, and that is deliberate.
If it did, `wait_for_batch()` would count the finalizer as a child, and the
finalizer would wait for itself: a deadlock.

The batch row's `finalizer_job_id` column records the link instead, and
`wait_for_batch()` automatically excludes that job from its counts. The
enforcement is mechanical: `batch_id` is a reserved metadata key, and every
enqueue strips a caller-supplied value. A finalizer enqueued with
`metadata={"batch_id": ...}` still lands unstamped, so the deadlock is
unreachable through the public API. Link the finalizer to the batch through its
payload, as the example does.

### Waiting inside the finalizer

```python no-exec - fragment, payload and the actor are declared by the caller
from datetime import timedelta

import asyncpg

from taskq import wait_for_batch


@actor(queue="finalizers")
async def summarize_results(payload: SummarizePayload, *, db: asyncpg.Pool) -> None:
    # The worker auto-registers an asyncpg.Pool at Scope.LOOP, so the status
    # read runs through that pool and needs no client-side pool.
    status = await wait_for_batch(
        db,
        payload.batch_id,
        snooze_interval=timedelta(seconds=15),
    )
    print(f"batch done: {status.succeeded} succeeded, {status.failed} failed")
```

While children are in flight, `wait_for_batch()` raises `Snooze(snooze_interval)`.
The consumer moves the finalizer to `scheduled` and retries after that interval
without consuming retry budget. Once every child is terminal it returns a
`BatchCompletionStatus`.

!!! warning "Size the finalizer's deadline generously"
    A snooze whose `now + delay` would land past `schedule_to_close` fails the job
    with `error_class='DeadlineExceeded'` instead of rescheduling. A finalizer gating on a long
    batch needs either no deadline, or, on an actor with `kind="indefinite"`, a
    `retry.time_budget` well above the batch's expected duration plus retries.
    `time_budget` is inert on any other kind, so a default `transient` finalizer
    gets no deadline from it. Repeated snoozes refund the claim's attempt
    increment rather than consuming `max_attempts`, but without an explicit
    `schedule_to_close` an indefinitely waiting batch has no terminal bound.

## `wait_for_batch()`

```python no-exec - fragment, names bound by an earlier fence
from taskq import wait_for_batch


async def wait_for_batch(
    db: "asyncpg.Connection | asyncpg.Pool",
    batch_id: UUID,
    *,
    schema: str = "taskq",
    snooze_interval: timedelta = timedelta(seconds=10),
    snooze_via_exception: bool = True,
    expect_at_least: int | None = None,
    on_empty: Literal["error", "ok"] = "error",
    exclude_job_id: UUID | None = None,
) -> BatchCompletionStatus: ...
```

Counts batch children with the GIN-indexed `WHERE metadata @> $1::jsonb`
predicate. Each poll is one round trip: the member counts and the `batches` row
travel in a single statement.

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `db` | `Connection \| Pool` | required | asyncpg connection or pool |
| `batch_id` | `UUID` | required | The batch to wait on |
| `schema` | `str` | `"taskq"` | Schema name |
| `snooze_interval` | `timedelta` | 10 s | Snooze or sleep interval, clamped to a minimum of 1 s |
| `snooze_via_exception` | `bool` | `True` | `True` raises `Snooze` for in-actor use; `False` blocks with `asyncio.sleep` for scripts and tests |
| `expect_at_least` | `int \| None` | `None` | Raise `EmptyBatchError` when fewer jobs exist than this and none are in flight |
| `on_empty` | `"error" \| "ok"` | `"error"` | With zero jobs and no `batches` row, `"error"` raises `EmptyBatchError` and `"ok"` returns an empty status |
| `exclude_job_id` | `UUID \| None` | `None` | Omit one job from the counts. Defaults to the batch row's `finalizer_job_id`. |

Two forms, chosen by `snooze_via_exception`:

- **In-actor (default).** It raises `Snooze(snooze_interval)` while children are
  in flight, so the consumer reschedules the actor without spending retry budget,
  and returns `BatchCompletionStatus` once every child is terminal.
- **Client-side (`False`).** It blocks in a loop until every child is terminal,
  which suits scripts and integration tests where no consumer would translate a
  `Snooze`. Each poll's pool acquisition is bounded, and an exhausted pool
  surfaces as `TimeoutError` rather than parking the wait forever.

`expect_at_least` guards against a batch that lost its members:

```python no-exec - fragment, names bound by an earlier fence
status = await wait_for_batch(
    db,
    batch_id,
    expect_at_least=100,  # raise if fewer than 100 jobs remain
)
```

`on_empty` decides what a truly empty batch means. The default raises, because an
empty batch usually means the id was wrong or the rows were pruned:

```python no-exec - fragment, names bound by an earlier fence
status = await wait_for_batch(
    db,
    batch_id,
    on_empty="ok",  # return an empty status instead of raising
)
```

## `get_batch()`

```python no-exec - fragment, names bound by an earlier fence
async def get_batch(
    self,
    batch_id: UUID,
) -> BatchRow | None: ...
```

Fetches one batch's `batches` row by id, or `None` when no current row exists.
Whether a row exists at all depends on how the batch was enqueued:

- **Managed batches write a row.** Passing `failure_policy` or `finalizer` to
  `enqueue_batch()` or `enqueue_batch_streaming()` inserts a `batches` row in
  the same atomic unit as the members.
- **Plain batches do not create one.** `enqueue_batch()` or
  `enqueue_batch_streaming()` without either, and every `enqueue_batch_fast()`
  call, stamp only `metadata.batch_id` on each job. The members are there; no
  batch row is created.
- **Pruning deletes completed rows.** `prune_old_batches` hard-deletes a
  completed batch's row once it is past the prune cutoff and no member jobs
  remain in the `jobs` table, so a managed batch that finished a while ago
  reads as missing too.

One qualification: a plain call that passes an explicit `batch_id` matching an
existing active managed batch appends to that row, so `get_batch()` returns the
pre-existing managed row; the same call against a terminal row raises
`BatchIdExistsError`. Plain calls do not create a row for a generated id.

`None` therefore means "no current `batches` row", not "this batch never
existed": a plain batch with a generated id, a pruned managed batch, and a
typo'd id all read the same, and nothing in storage keeps a tombstone that
could tell them apart. When the question is whether any retained evidence
exists for the batch, use [`lookup_batch()`](#lookup_batch), which returns the
three-way result.

For live progress prefer the member-facing reads, which work for plain batches
too:

- `BatchHandle.status()`: one snapshot of completion counts, grouped from the
  `metadata.batch_id` stamp on the jobs.
- `wait_for_batch()`: block or snooze until every child is terminal.

For managed batches, `list_batches()` pages the `batches` rows that still
exist, with live counts. Plain batches never appear in it. `BatchSummary` is
the read-friendly projection of the same row `get_batch()` returns.

## `lookup_batch()`

```python no-exec - fragment, names bound by an earlier fence
from taskq import (
    BatchFound,
    BatchLookup,
    BatchMembersRetained,
    BatchNotRetained,
)


async def lookup_batch(
    self,
    batch_id: UUID,
    *,
    timeout: float = 5.0,
) -> BatchLookup: ...
```

Reports what retained evidence exists for a batch id in one bounded snapshot.
Unlike `get_batch()`, which returns only the `batches` row, `lookup_batch()`
returns one of three results:

| Result | Meaning |
| --- | --- |
| `BatchFound(row)` | A current `batches` row exists. `row` is an isolated `BatchRow`. |
| `BatchMembersRetained(batch_id, tier)` | No `batches` row, but at least one member job carries `metadata.batch_id`; `tier` is `"live"` for hot `jobs` or `"archive"` for `jobs_archive`. |
| `BatchNotRetained(batch_id)` | No `batches` row and no member evidence in the retained tiers at that snapshot. |

The reads run in strict order on the same snapshot and stop at the first hit:
the `batches` primary key, live member containment on `jobs`, then archived
member text on `jobs_archive`. A live member hit never queries the archive.
`BatchNotRetained` means no evidence was retained at that snapshot; it never
proves the batch never existed, because archive expiry hard-deletes the last
retained rows.

`timeout` seconds bounds pool checkout and each server-side statement on
PostgreSQL. A non-number, boolean, non-finite, zero, or negative timeout raises
`ValueError` before any connection or storage is read. Timeout and cancellation
errors propagate instead of becoming `BatchNotRetained`.

Both `TaskQ` and `JobsClient` expose `lookup_batch()`, and both translate a
missing schema to `SchemaNotMigratedError`. The adjacent `get_batch()` and
`list_batches()` reads do not translate missing-schema errors.

```python no-exec - fragment, client and batch_id are supplied by the caller
from taskq import BatchFound, BatchMembersRetained, BatchNotRetained

result = await client.lookup_batch(batch_id, timeout=5.0)
if isinstance(result, BatchFound):
    print(result.row.status, result.row.completed_at)
elif isinstance(result, BatchMembersRetained):
    print(f"member evidence retained in the {result.tier} tier")
else:
    assert isinstance(result, BatchNotRetained)
    print(f"no retained evidence for {batch_id}")
```

The result carriers are defined once in `taskq.backend._protocol` and
re-exported from `taskq.backend` and `taskq`. They are not part of
`taskq.batch`, which carries the enqueue helpers.

For a single job id, `get()` and `get_row()` already satisfy archive-aware
reads: they check hot `jobs` then `jobs_archive` and stamp `JobRow.archived=True`
on an archive hit, so no separate row lookup helper is needed.

## `list_batches()`

```python no-exec - fragment, names bound by an earlier fence
from taskq import BatchFilter


async def list_batches(
    self,
    filter: BatchFilter,
) -> list[BatchSummary]: ...
```

Lists batches matching the filter, each with live job counts.

```python no-exec - fragment, names bound by an earlier fence
from taskq import BatchFilter

BatchFilter(
    queue="notifications",  # str | None
    active=True,  # bool | None: True is active, False is terminal
    batch_id=batch_id,  # UUID | None
    limit=50,  # int, default 100
)
```

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `queue` | `str \| None` | `None` | Filter by the stored batch queue label described under [`BatchSummary`](#batchsummary), not each member's effective routing queue |
| `active` | `bool \| None` | `None` | `True` selects active batches; `False` selects `complete` and `aborted` |
| `batch_id` | `UUID \| None` | `None` | Filter by batch ID |
| `limit` | `int` | `100` | Maximum results. Must be at least 0. |
| `cursor` | `str \| None` | `None` | Opaque keyset token for the next page, the same mechanism `JobFilter` uses |

`BatchFilter` is separate from `JobFilter` on purpose: it carries only
batch-relevant fields, so using `JobFilter` here would silently ignore job
oriented fields such as `status`, `actor`, and `tags`.

## `BatchSummary`

| Field | Type | Description |
| --- | --- | --- |
| `batch_id` | `UUID` | Batch ID |
| `queue` | `str` | Stored batch queue label: the first item's explicit `EnqueueItem.queue` when set, otherwise that item's actor-declared queue. It is not each member's effective routing queue. |
| `status` | `"active" \| "complete" \| "aborted"` | Batch lifecycle status |
| `expected_size` | `int` | Number of child jobs enqueued |
| `consecutive_failures` | `int` | Current consecutive failure count |
| `failure_threshold` | `int \| None` | Threshold from `AbortBatchAfter`, or `None` |
| `finalizer_job_id` | `UUID \| None` | Finalizer job ID, when one was enqueued |
| `originating_actor` | `str \| None` | Reserved; currently always `None` |
| `created_at` | `datetime` | Batch creation time |
| `completed_at` | `datetime \| None` | When the batch reached a terminal status |
| `completion` | `BatchCompletionStatus` | Live job counts, the same model `status()` returns |

`BatchRow.queue` carries the same stored label as `BatchSummary.queue`, and
`BatchFilter(queue=...)` matches that label rather than each member's effective
routing queue. A managed batch whose first item carried an explicit override is
therefore listed under that queue even when later members route elsewhere, and
is not returned for a later member's override target.

## Related reading

- [Jobs and Clients](../jobs-clients.md): `enqueue()`, `JobHandle`, deduplication, Redis health checks.
- [Actors](../actors.md): sub-job fan-out from inside a body, and tag inheritance.
- [Sweep Patterns](../sweeps.md): paging, fan-out, chunking, cursor chains, and idempotency by role at scale.
- [Cancellation](../cancellation.md): `cancel_where()` by `batch_id`.
