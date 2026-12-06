# Lifecycle Events

Job transitions of record are appended to the `job_events` table — terminal
state changes, retries, cancel requests, reclaims — and
`TaskQ.watch_events()` / `taskq.events.watch_events()` tails that log: a
resumable, filterable, poll-only feed of `EventRow` objects carrying
`event_id`, `job_id`, `occurred_at`, `kind`, and `detail`.

Use it when something outside the fleet must react to what happened to jobs —
a metrics rollup, an audit sink, a webhook fan-out, a workflow that waits on
sibling jobs. Use `TaskQ.stream(job_id)` (`taskq.JobEvent`) instead when you
follow one known job's live state; use the `jobs` table when you need current
state rather than history.

TaskQ ships **no built-in HTTP webhook daemon**. It ships this feed plus
durable job execution, which is what a correct delivery bridge needs; the
[webhook recipe](#webhook-delivery-recipe) below assembles the two.

## Contents

1. [Quick start](#quick-start)
2. [Cursor modes](#cursor-modes)
3. [What lands in the log](#what-lands-in-the-log)
4. [Filters](#filters)
5. [Delivery guarantees](#delivery-guarantees)
6. [Retention, and how loss is reported](#retention-and-how-loss-is-reported)
7. [Cost and tuning](#cost-and-tuning)
8. [Webhook delivery recipe](#webhook-delivery-recipe)
9. [Operational notes](#operational-notes)

## Quick start

`watch_events` is an infinite async iterator. Persist the cursor **after**
the work is done with each event, and start the next iteration from it:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import TaskQ


async def forward(tq: TaskQ) -> None:
    cursor = await load_cursor()  # your own durable store; 0 = replay
    async for event in tq.watch_events(after_id=cursor):
        await handle(event)  # may be repeated: dedupe on event.event_id
        cursor = event.event_id
        await save_cursor(cursor)  # persist AFTER processing
```

```python no-exec — not executed: the loop above runs until cancelled and needs a live database and an open client
async with TaskQ(dsn="postgresql://app@db/taskq") as tq:
    await forward(tq)
```

`handle` is called **at least once** per event: a crash between processing
and `save_cursor` re-delivers that one event on restart. Idempotency belongs
to the handler (see the [webhook recipe](#webhook-delivery-recipe)), not to
the feed.

## Cursor modes

| `after_id` | Starts at | Retention gate |
|---|---|---|
| `"latest"` (default) | the current tail: `GREATEST(max(job_events.id), pruned_through_id)` is snapshotted once when iteration begins | never fails at startup, even on an emptied or pruned table; fails if the consumer later stalls past retention |
| `0` | the oldest retained event (replay) | never fails at startup; enforced once the consumer has advanced past `0` |
| `N > 0` | just after event `N` (durable resume) | enforced from the first poll: raises before yielding anything if retention passed undelivered rows |

`"latest"` is the right mode for a fresh deployment of a consumer: it does not
replay the fleet's whole history. Persist the last `event_id` you processed and
switch to `N > 0` on restart. `0` is the "give me everything retention still
has" mode — useful for backfills and for restarting a consumer whose cursor is
known to be unrecoverable.

## What lands in the log

`job_events` is written in the same transaction as the transition it records,
so an event exists exactly when its transition committed. Today's writers
append:

- `state_change` — a transition of record: a job's terminal state
  (`succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`), a retry or
  `Snooze` re-schedule (`running → scheduled`), a shutdown release, and the
  crash-reclaim / heartbeat-loss writes (`running → pending` / `crashed`, with
  `detail.reason: "lock_expired"`);
- `cancel_request` — an accepted cancel, carrying its reason
  (`detail.reason`) when one was given. A cancel of a `running` job writes
  this row alone (the cooperative `cancel_phase = 1` request); a cancel of a
  `pending`/`scheduled` job cancels it directly and writes the `state_change`
  plus this row.

`job_events.kind` is unconstrained `text`, and `EventKind` is `str`, not a
closed union: the column's own DDL also documents `heartbeat_miss` and
`progress`, and a third-party or future writer may store any kind. The shipped
writers append neither today — heartbeat loss is a `state_change` with
`reason: "lock_expired"`, and progress tokens stream over Redis
(`JobHandle.progress_stream()`) rather than being persisted per tick. A
consumer that switches on `kind` needs a default branch; do not build on a
kind being impossible.

### `pending → running` writes no event

The dispatch claim is bookkeeping, not an outcome: under the 429 denial
contract a job is claimed and re-scheduled repeatedly until capacity frees or
its `schedule_to_close` expires, so one `job_events` row per claim would be an
unbounded-growth vector for the most-repeated act in the system. The per-job
`jobs` row carries the aggregate instead (`status`, `attempt`,
`rate_limit_blocked_count`, `snooze_count`).

Two consequences for consumers:

- **A job that succeeds on its first attempt has no earlier `state_change`**
  (apart from any `cancel_request`). A retry or `Snooze` instead writes
  `running → scheduled` before the terminal event. A feed filtered to a job
  that is queueing or running gets no `state_change` merely because dispatch
  claimed it; later retries, reclaims, shutdown releases, or terminal outcomes
  can write one, and a `cancel_request` can arrive independently.
- **Do not derive "work started" from this feed.** `jobs.status = 'running'`
  and `jobs.started_at` are the current-state source of truth; `job_events` is
  the history of what happened to the job, and it deliberately omits the
  claim.

## Filters

```python no-exec — not executed: fragment, names bound by an earlier fence
async for event in tq.watch_events(
    after_id=cursor,
    kinds=["state_change"],
    actors=["billing"],
    queues=["payments"],
    job_ids=[order_job_id],
):
    ...
```

| Keyword | Selects on | Notes |
|---|---|---|
| `kinds` | `job_events.kind` | e.g. `EVENT_KIND_STATE_CHANGE`, `EVENT_KIND_CANCEL_REQUEST` |
| `job_ids` | `job_events.job_id` | `Sequence[JobId]` |
| `actors` | the owning job's `jobs.actor` | resolved by joining `jobs` by primary key **on the bounded page only** |
| `queues` | the owning job's `jobs.queue` | same bounded join |

All filters are optional and AND-combined; `None` means "no filter on this
dimension". A bare string is treated as one value (`actors="billing"`), not
character-split, matching `Backend.subscribe_wake`'s single-value contract.
An empty collection matches nothing (it is not "no filter").

Filtering never starves the cursor: the page is bounded by raw primary key
*before* the filters run, so a window whose rows all fail the filter still
advances the cursor past itself and triggers the next immediate poll. A sparse
filter reaches the matching event at the end of a large backlog at query
speed.

`actors`/`queues` read the owning job's `jobs` row, joined by primary key on
the bounded page. `actor` and `queue` are first-placement values, so the join
answers the same for a job's whole life; a job whose row was pruned is gone
together with its events (the foreign key cascades).

## Delivery guarantees

| Property | What it means |
|---|---|
| **Ordering** | ascending `event_id` within a subscription. Ids are allocated at INSERT and the scan holds back rows inside the visibility margin, so a late-committing lower id is delivered before its siblings rather than skipped. |
| **At-least-once** | a crash between processing and persisting the cursor re-delivers that event. Dedupe on `event_id`. |
| **No `LISTEN`** | every read goes through the client's existing backend pool. Fifty subscribers hold fifty poll loops and one bounded pool — no dedicated connections, so the feed is compatible with PgBouncer transaction pooling. |
| **Full-batch drain** | a page that fills `batch_size` is re-polled immediately; `poll_interval` is slept only when caught up. A consumer resuming far behind catches up at query speed, not at one batch per interval. |
| **Bounded polls** | each poll is one forward primary-key index scan of at most `batch_size` rows; the `jobs` join happens only for `actors`/`queues` filters, only on that bounded page. |

**The visibility-delay assumption.** `job_events.id` is a `bigserial`
allocated at INSERT time, so with concurrent writers, id order and commit
order can diverge: a transaction holding a lower id can commit *after* one
holding a higher id. The scan therefore returns only rows older than
`TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY` (2 s by default, per call via
`visibility_delay=`), which is long enough for any TaskQ writer transaction to
commit. **If an application writer holds a `job_events` transaction open
longer than the margin and commits a lower-id row behind an advanced cursor,
that event is missed** — nothing in SQL can enforce the margin for a
transaction it cannot see. The feed watches for this: on a slow cadence it
runs `PostgresBackend.check_reclaim_visibility_delay_risk` and logs a
structured `watch-events-visibility-delay-at-risk` warning for every
long-open `job_events` writer, without interrupting delivery. Alert on that
event if you write to `job_events` yourself.

## Retention, and how loss is reported

`job_events` rows are deleted by two retention paths, and both advance the
event-prune watermark (`job_events_prune_state.pruned_through_id`):

- the event-retention sweep deletes rows older than
  `TASKQ_EVENT_RETENTION_PERIOD` (7 days by default), keeping the
  crash-reclaim outbox slice for `RECLAIM_OUTBOX_RETENTION_MULTIPLIER` × that
  period;
- the terminal-job prune deletes archived jobs, and `job_events` cascades
  away with them.

A cursor strictly behind that watermark has lost events no poll can refill, so
the feed **ends** with `EventRetentionGapError` before yielding anything else
— it never silently skips to live. The error carries `cursor`,
`pruned_through_id`, and `stream_name`:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.events import EventRetentionGapError, watch_events

try:
    async for event in watch_events(tq, after_id=persisted_cursor):
        ...
except EventRetentionGapError as exc:
    log.warning(
        "event-feed-gap",
        cursor=exc.cursor,
        pruned_through_id=exc.pruned_through_id,
    )
    # Reposition past the reported horizon, accepting the recorded loss...
    persisted_cursor = exc.pruned_through_id
    # ...or rebuild the consumer from `after_id=0` (replay what retention kept).
```

Recovery is a decision, not an automatic retry: the deleted events are gone.
Either reposition the cursor past the watermark and accept the gap, or replay
from `0` and accept that the replay starts at the oldest surviving event.
Size `TASKQ_EVENT_RETENTION_PERIOD` against your slowest consumer's worst
outage so the horizon cannot pass a live cursor in the first place.

The check is race-free: the watermark is re-read after the scan against the
*pre-poll* cursor, so a sweep committing mid-poll refuses the page rather than
letting a surviving later event advance the cursor over the hole.

## Cost and tuning

| Parameter | Default | Effect |
|---|---|---|
| `poll_interval` | `1.0` s | wait between polls while caught up. Each poll is one bounded event-page scan; on PostgreSQL, a cursor above `0` also pays two singleton prune-watermark reads for the race-free retention gate. |
| `batch_size` | `DEFAULT_EVENT_POLL_LIMIT` (100) | rows per poll. Raise it for high-volume backfills; a full batch is drained immediately, so this bounds memory per page, not throughput. |
| `visibility_delay` | `None` → 2 s | trailing-watermark margin held back from the scan. Never lower it below your slowest `job_events` writer transaction; the per-client knob is `reclaim_event_visibility_delay`. |

At the shipped defaults an idle PostgreSQL subscriber costs one bounded
event-page scan per second, plus two singleton watermark reads once its cursor
is above `0` — cheap, but not free: a thousand such subscribers means three
thousand bounded reads per second. If you need fleet-wide fan-out, run **one**
subscriber per process (or one per concern) and fan out in memory with
`asyncio`/your broker, rather than one subscriber per consumer.

## Webhook delivery recipe

The feed is at-least-once, and a webhook endpoint must be idempotent anyway
(retries, network duplicates, proxy replays). Combining the two gives exactly
the "actor-based" delivery pattern: the subscriber enqueues **one durable
delivery job per `event_id`**, and the job's HTTP call carries the event id as
its idempotency key.

```python no-exec — not executed: fragment, names bound by an earlier fence
import httpx
from pydantic import BaseModel
from taskq import RetryPolicy, TaskQ, actor
from taskq.context import JobContext

WEBHOOK_URL = "https://consumer.example.com/taskq-events"


class EventEnvelope(BaseModel):
    """The event, flattened for transport. `detail` stays grouped with it."""

    event_id: int
    job_id: str
    kind: str
    occurred_at: str
    detail: dict[str, object]


@actor(queue="webhooks", retry=RetryPolicy(max_attempts=10))
async def deliver_event_webhook(payload: EventEnvelope, ctx: JobContext[EventEnvelope]) -> None:
    """POST one event; the receiver dedupes on the Idempotency-Key header."""
    async with httpx.AsyncClient(timeout=10.0) as http:
        response = await http.post(
            WEBHOOK_URL,
            json=payload.model_dump(mode="json"),
            headers={"Idempotency-Key": str(payload.event_id)},
        )
        response.raise_for_status()
```

```python no-exec — not executed: the bridge loop runs until cancelled; `load_cursor`/`save_cursor` are the caller's durable store
async def forward_to_webhooks(tq: TaskQ) -> None:
    cursor = await load_cursor()
    async for event in tq.watch_events(after_id=cursor, kinds=["state_change"]):
        await tq.enqueue(
            deliver_event_webhook,
            EventEnvelope(
                event_id=event.event_id,
                job_id=str(event.job_id),
                kind=event.kind,
                occurred_at=event.occurred_at.isoformat(),
                detail=event.detail,
            ),
            # One delivery job per event: re-processing the event after a
            # crash dedupes onto the job already enqueued.
            idempotency_scope="event-webhook-delivery",
            idempotency_key=f"event:{event.event_id}",
        )
        cursor = event.event_id
        await save_cursor(cursor)
```

Why each piece is there:

- **The enqueue is the durable hand-off.** The subscriber commits a job row
  before it advances the cursor, so a crash between the two does not lose the
  event: the replay re-enqueues it, and `idempotency_key` collapses the
  duplicate onto the job already stored (see
  [`idempotency_key`](jobs-clients.md#idempotency_key)).
- **The delivery job owns retries.** The actor's `RetryPolicy` retries the
  HTTP call with backoff; the feed does not block on a slow endpoint, and a
  receiver outage does not stall the cursor.
- **The receiver dedupes.** `Idempotency-Key: <event_id>` makes the HTTP call
  itself idempotent at the far end, covering the window where the enqueue
  succeeded but the actor crashed after the POST and before its terminal
  write — the retry delivers the same key again.
- **Filter the feed to what you forward.** `kinds=["state_change"]` above
  keeps the volume tied to real transitions instead of every request row.

## Operational notes

- **The feed is history, not the ledger.** Current job state lives in `jobs`
  (and `jobs_archive`); reconcile against those on startup if a consumer's
  correctness depends on the full picture, and treat the event feed as the
  wake-up / delta source.
- **Cancellation is clean.** Stop by breaking out of the `async for` or
  cancelling the consuming task; the backend checkout is released and no
  connection or listener outlives the subscriber.
- **Signals to alert on:** `watch-events-visibility-delay-at-risk` (an
  application writer is holding `job_events` open past the margin) and
  `EventRetentionGapError` (a consumer lost events to retention).
- **Progress is a different stream.** Per-job progress tokens are Redis
  events consumed with `JobHandle.progress_stream()`; they are not durable and
  not part of this log. See the [Progress guide](progress.md).
- **Workflow pipelines are a different guide.** `docs/guides/event-pipeline.md`
  covers streaming records through workflow chains; this guide covers the
  lifecycle log of jobs themselves.
