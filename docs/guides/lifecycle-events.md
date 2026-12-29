# Lifecycle Events

Job transitions of record are appended to the `job_events` table: terminal state
changes, retries, cancel requests, reclaims, operator deferrals, and structured
decisions from actors and the workflow engine.
`TaskQ.watch_events()` (or `taskq.events.watch_events()`) tails that log as a resumable,
filterable, poll-only feed of `EventRow` objects carrying `event_id`, `job_id`,
`occurred_at`, `kind`, and `detail`.

Use it when something outside the fleet must react to what happened to jobs: a metrics
rollup, an audit sink, a webhook fan-out, a workflow that waits on sibling jobs. Use
`TaskQ.stream(job_id)` when you follow one known job's live state, and the `jobs` table
when you need current state rather than history.

TaskQ ships no built-in webhook daemon. It ships this feed plus durable job execution,
which is what a correct delivery bridge needs; the
[webhook recipe](#webhook-delivery-recipe) assembles the two.

## Quick start

`watch_events` is an infinite async iterator. Persist the cursor after the work for each
event succeeds, and start the next iteration from it:

```python no-exec - not executed: fragment, names bound by an earlier fence
from taskq import TaskQ


async def forward(tq: TaskQ) -> None:
    cursor = await load_cursor()  # your own durable store; 0 = replay
    async for event in tq.watch_events(after_id=cursor):
        await handle(event)  # may be repeated: dedupe on event.event_id
        cursor = event.event_id
        await save_cursor(cursor)  # persist after processing
```

```python no-exec - not executed: the loop above runs until cancelled and needs a live database and an open client
async with TaskQ(dsn="postgresql://app@db/taskq") as tq:
    await forward(tq)
```

`handle` is called at least once per event: a crash between processing and
`save_cursor` re-delivers that one event on restart. Idempotency belongs to the handler,
not to the feed.

## Cursor modes

| `after_id` | Starts at | Retention gate |
|---|---|---|
| `"latest"` (default) | The newest event id older than the visibility margin and below the lowest still-held-back row: `GREATEST(newest eligible job_events.id, pruned_through_id)`, snapshotted once when iteration begins | Pre-existing retention never fails at startup, even on an emptied or pruned table; a later prune is gated from the first poll |
| `0` | The oldest retained event (replay) | Never fails at startup: the first watermark read is its baseline, and that baseline follows the replay as the cursor advances, so surviving ids below it remain readable and only a later prune fails visibly |
| `N > 0` | Just after event `N` (durable resume) | Enforced from the first poll: raises before yielding anything if retention passed undelivered rows |

`"latest"` is right for a fresh consumer: it does not replay the fleet's whole history.
Persist the last `event_id` you processed and switch to `N > 0` on restart. `0` means
"give me everything retention still has", useful for backfills and for restarting a
consumer whose cursor is unrecoverable.

`"latest"` anchors behind the visibility margin rather than at the raw newest id because
`job_events.id` is allocated at insert time while transactions commit out of order: a
writer holding a lower id can commit right after your snapshot, and anchoring at the raw
newest id would skip that row permanently. The anchor therefore takes the newest id older
than the margin (2 s by default, `visibility_delay=` per call), the same margin the scan
holds rows back by, and it never advances past a row still inside the margin. A backward
clock step that inverts a commit's `(occurred_at, id)` pair delays the anchor rather than
skipping a row. The cost is up to one margin of recent history replayed at startup, free
if you dedupe on `event_id`.

## What lands in the log

Lifecycle rows (`state_change` and `cancel_request`) are written in the same
transaction as the transition they record, so each event exists exactly when
its transition committed. `decision` rows are written best-effort in an
independent short transaction (or post-commit for workflow engine transitions),
so a sink error never fails the actor or step; check `DecisionReceipt`, watch
`taskq.decision.persist_failures`, and rely on the transition-atomic
`jobs.metadata` fields (`wf_route`, `wf_skip`, `wf_exit`, `wf_loop_outcome`,
`wf_result_hash`, and the fork's `wf_fork`, `wf_fork_seed`, and
`wf_bypass_cache`) for authoritative workflow transition facts. Cache and
collect-truncation metadata (`wf_cache_hit`, `wf_collect_truncated`) are
best-effort post-commit receipts whose loss is logged via
`step-cache-receipt-lost` and `collect-truncation-receipt-lost`. Today's writers
append:

- `state_change`: a transition of record. That covers a job's terminal state
  (`succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`), a retry or `Snooze`
  reschedule (`running -> scheduled`), an operator deferral (`pending -> scheduled`, or
  `scheduled -> scheduled` pushed further out, with `detail.reason: "admin_snooze"`), a
  shutdown release (`running -> pending`, with `detail.reason: "interrupted"`), the
  crash-reclaim and heartbeat-loss writes (`running -> pending` or `crashed`, with
  `detail.reason: "lock_expired"`), and a forced-cancel escalation
  (`from_state="running"`, `to_state="running"`, with `cancel_phase_from=1` and
  `cancel_phase_to=2`).
- `cancel_request`: an accepted cancel, carrying `detail.reason` when one was given. A
  cancel of a running job writes this row alone (the cooperative `cancel_phase = 1`
  request); a cancel of a pending or scheduled job cancels it directly and writes the
  `state_change` plus this row.
- `decision`: a best-effort structured, redacted decision recorded by an actor
  with `JobContext.record_decision`, by a workflow step with
  `StepContext.record_decision`, or post-commit by the workflow engine for
  structural transitions. Decode it with `DecisionRecord.from_event(event)`.
  See [Run review, decisions, and actor lineage](run-review-and-lineage.md).

`job_events.kind` is unconstrained `text` and `EventKind` is `str`, not a closed union.
The column's DDL also mentions `heartbeat_miss` and `progress`, and a future or
third-party writer may store anything. The shipped writers append neither: heartbeat loss
is a `state_change` with `reason: "lock_expired"`, and progress tokens stream over Redis
rather than being persisted per tick. A consumer that switches on `kind` needs a default
branch; do not build on a kind being impossible.

### The operator deferral's event detail

An operator snooze writes one `state_change` whose detail names the human action, so a
consumer can tell it from a platform deferral without reading the audit table:

```json
{
  "from_state": "pending",
  "to_state": "scheduled",
  "reason": "admin_snooze",
  "requested_delay_seconds": 900,
  "effective_delay_seconds": 900,
  "scheduled_at": "2026-12-14T12:15:00+00:00",
  "operator_reason": "waiting on the upstream vendor",
  "principal_subject": "ops@example.com"
}
```

The same keys appear whether the row came from the admin UI's
`POST /jobs/{job_id}/snooze` or a direct `Backend.snooze_job` call, and `operator_reason`
is `null` when no reason was given. A refused deferral writes nothing: no event, no row
change, no audit record.

### A bulk cancel writes the ordinary per-job events

`Backend.cancel_where` (and the admin UI's `POST /jobs/bulk-cancel`) writes the same
events a single-job cancel writes, once per affected row: every pending or scheduled row
gets a `state_change` (`from_state` is its own pre-cancel status, `to_state:
"cancelled"`) plus a `cancel_request` carrying the operator's reason, and every
cooperatively cancelled running row gets the `cancel_request` alone. Nothing names the
bulk run in `job_events`: the per-job log answers "what happened to this job". An admin
UI run also leaves one `admin_audit` row with action `job.bulk_cancel` and target type
`job_set`; direct backend and client calls write only the per-job events. To attribute an
admin mass cancellation to one operator, join the two by time and predicate rather than by a
field on the event.

### `pending -> running` writes no event

The dispatch claim is bookkeeping, not an outcome: under the 429 denial contract a job is
claimed and rescheduled repeatedly until capacity frees or `schedule_to_close` expires,
so one event per claim would grow without bound for the most repeated act in the system.
The `jobs` row carries the aggregate instead (`status`, `attempt`,
`rate_limit_blocked_count`, `snooze_count`).

Two consequences:

- **A job that succeeds on its first attempt has no earlier `state_change`** beyond any
  `cancel_request`. A retry or `Snooze` writes `running -> scheduled` before the terminal
  event. A feed filtered to a queueing or running job gets no `state_change` merely
  because dispatch claimed it.
- **Do not derive "work started" from this feed.** `jobs.status = 'running'` and
  `jobs.started_at` are the current-state truth; `job_events` is history and omits the
  claim.

## Filters

```python no-exec - not executed: fragment, names bound by an earlier fence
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
| `kinds` | `job_events.kind` | For example `EVENT_KIND_STATE_CHANGE`, `EVENT_KIND_CANCEL_REQUEST` |
| `job_ids` | `job_events.job_id` | `JobId`/`UUID` values or UUID strings; a sequence or a single bare value |
| `actors` | The owning job's `jobs.actor` | Resolved by joining `jobs` on the bounded page only |
| `queues` | The owning job's `jobs.queue` | Same bounded join |

All filters are optional and AND-combined; `None` means no filter on that dimension. A
bare value is one filter value (`actors="billing"`, `job_ids=some_job_id`), never
character-split. An empty collection matches nothing. A malformed `job_ids` value raises
`ValueError` before any polling.

Filtering never starves the cursor: the page is bounded by raw primary key before the
filters run, so a window whose rows all fail the filter still advances the cursor past
itself and triggers the next immediate poll. There is no secondary index, so a sparse
filter scans bounded primary-key windows across the retained log at query speed.

`actors` and `queues` read the owning job's row, joined by primary key on the bounded
page. Both are first-placement values, so the join answers the same for a job's whole
life; a pruned job is gone together with its events through the foreign key cascade.
The `queues` filter matches the recorded placement label `jobs.queue`; retargeting a
durable `queue_override` does not move a job's events into another queue's filter.

## Delivery guarantees

| Property | What it means |
|---|---|
| **Ordering** | Ascending `event_id` within a subscription, for writers that commit within the visibility margin: ids are allocated at insert and the scan holds back rows inside the margin, so a late-committing lower id is delivered before its siblings rather than skipped. A writer that commits after the margin is missed. |
| **At-least-once** | A crash between processing and persisting the cursor re-delivers that event. Dedupe on `event_id`. |
| **No `LISTEN`** | Every read goes through the client's existing backend pool. Fifty subscribers hold fifty poll loops and one bounded pool, so the feed works with PgBouncer transaction pooling. |
| **Full-batch drain** | A page that fills `batch_size` is re-polled immediately; `poll_interval` is slept only when caught up, or when a still-held-back row caps a page short (`has_more=False`), since re-polling an immovable cursor would busy-loop. |
| **Bounded polls** | Each poll is one forward primary-key index scan of at most `batch_size` rows; the `jobs` join happens only for `actors`/`queues` filters, only on that page. |

**The visibility-delay assumption.** `job_events.id` is a `bigserial` allocated at insert
time, so with concurrent writers id order and commit order can diverge. The scan returns
only rows older than `TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY` (2 s by default, per call via
`visibility_delay=`), long enough for any TaskQ writer transaction to commit. If an
application writer holds a `job_events` transaction open longer than the margin and
commits a lower-id row behind an advanced cursor, that event is missed; nothing in SQL can
enforce the margin for a transaction it cannot see. The feed watches for this: on a slow
cadence it runs `PostgresBackend.check_reclaim_visibility_delay_risk` and logs
`watch-events-visibility-delay-at-risk` for every long-open writer without interrupting
delivery. Alert on that event if you write to `job_events` yourself.

!!! note "Testing against `InMemoryBackend` + `FakeClock`"
    The in-memory backend applies the same margin at the `"latest"` anchor, but
    `FakeClock` does not advance between statements as PostgreSQL's `clock_timestamp()`
    does. History written at the frozen instant sits inside the default 2 s margin, so a
    `"latest"` stream anchors at the prune watermark (0) and replays it, which is faithful
    to the real window. Advance the clock past the margin before starting the stream, or
    pass `visibility_delay=timedelta(0)` when lag is not what the test covers.

## Retention, and how loss is reported

`job_events` rows are deleted by two retention paths, and both advance the event-prune
watermark (`job_events_prune_state.pruned_through_id`):

- the event-retention sweep deletes rows older than `TASKQ_EVENT_RETENTION_PERIOD`
  (7 days by default), keeping the crash-reclaim outbox slice for
  `RECLAIM_OUTBOX_RETENTION_MULTIPLIER` times that period;
- the terminal-job prune deletes archived jobs, and `job_events` cascades away with them.

A resumed or live-tail cursor strictly behind that watermark has lost events no poll can
refill, so the feed ends with `EventRetentionGapError` before yielding anything else. It
never silently skips to live. The error carries `cursor`, `pruned_through_id`, and
`stream_name`:

```python no-exec - not executed: fragment, names bound by an earlier fence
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

Recovery is a decision rather than an automatic retry: the deleted events are gone.
`pruned_through_id` is the highest deleted id rather than a contiguous boundary, because the
crash-reclaim outbox carve-out and the terminal-job cascade can both leave surviving rows
below it. So each option loses something different:

- reposition past the watermark: accept the deleted events as lost, and skip the
  surviving rows below the watermark too;
- replay from `0`: re-read every surviving row, including those survivors, which is
  at-least-once re-delivery rather than a refill of the hole.

Size `TASKQ_EVENT_RETENTION_PERIOD` against your slowest consumer's worst outage so the
horizon cannot pass a live cursor. The check is race-free: the watermark is re-read after
the scan against the pre-poll cursor, so a sweep committing mid-poll refuses the page
rather than letting a surviving later event advance the cursor over the hole.

## Cost and tuning

| Parameter | Default | Effect |
|---|---|---|
| `poll_interval` | `1.0` s | Wait between polls while caught up. Each poll is one bounded page scan; on PostgreSQL the race-free retention gate also pays two singleton watermark reads. |
| `batch_size` | `DEFAULT_EVENT_POLL_LIMIT` (100) | Rows per poll. Raise it for high-volume backfills; a full batch drains immediately, so this bounds memory per page, not throughput. |
| `visibility_delay` | `None`, meaning 2 s | Trailing margin held back from the scan. Never lower it below your slowest `job_events` writer transaction; the per-client knob is `reclaim_event_visibility_delay`. |

At the defaults an idle Postgres subscriber costs one bounded page scan per second plus
two singleton watermark reads. That is cheap but not free: a thousand subscribers means
three thousand bounded reads per second. For fleet-wide fan-out, run one subscriber per
process or per concern and fan out in memory with `asyncio` or your broker.

## Webhook delivery recipe

The feed is at-least-once, and a webhook endpoint must be idempotent anyway. Combining
the two gives the actor-based delivery pattern: the subscriber enqueues one durable
delivery job per `event_id`, and the job's HTTP call carries the event id as its
idempotency key.

```python no-exec - not executed: fragment, names bound by an earlier fence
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

```python no-exec - not executed: the bridge loop runs until cancelled; `load_cursor`/`save_cursor` are the caller's durable store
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

- **The enqueue is the durable hand-off.** The subscriber commits a job row before it
  advances the cursor, so a crash between the two does not lose the event: the replay
  re-enqueues it, and `idempotency_key` collapses the duplicate onto the stored job (see
  [`idempotency_key`](jobs-clients.md#idempotency_key)).
- **The delivery job owns retries.** The actor's `RetryPolicy` retries the HTTP call with
  backoff, so the feed never blocks on a slow endpoint and a receiver outage does not
  stall the cursor.
- **The receiver dedupes.** `Idempotency-Key: <event_id>` makes the HTTP call idempotent
  at the far end, covering the window where the enqueue succeeded but the actor crashed
  after the POST and before its terminal write.
- **Filter to what you forward.** `kinds=["state_change"]` keeps volume tied to real
  transitions instead of every request row.

## Operational notes

- **The feed is history.** Current state lives in `jobs` and
  `jobs_archive`; reconcile against those on startup when a consumer's correctness needs
  the full picture, and treat the feed as the wake-up and delta source.
- **Cancellation is clean.** Break out of the `async for` or cancel the consuming task;
  the backend checkout is released and no connection or listener outlives the subscriber.
- **Signals to alert on:** `watch-events-visibility-delay-at-risk` (an application writer
  is holding `job_events` open past the margin) and `EventRetentionGapError` (a consumer
  lost events to retention).
- **Progress is a different stream.** Per-job progress tokens are Redis events read with
  `JobHandle.progress_stream()`; they are not durable and not part of this log. See the
  [Progress guide](progress.md).
- **Workflow pipelines are a different guide.** [event-pipeline.md](event-pipeline.md)
  covers streaming records through workflow chains; this guide covers the lifecycle log
  of jobs.

## See also

- [Jobs & clients](jobs-clients.md): `idempotency_key`, `watch_events` from the client
- [Progress](progress.md): live per-job progress
- [API reference: exceptions](../api-reference/exceptions.md): `EventRetentionGapError`
- [Event pipeline](event-pipeline.md): record streaming through workflows
