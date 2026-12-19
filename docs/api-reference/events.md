# Lifecycle Events

`taskq.events` is the public, resumable, poll-only feed of job lifecycle
events. `TaskQ.watch_events()` delegates to `taskq.events.watch_events()`, so
both entry points run the same implementation.

The [Lifecycle events guide](../guides/lifecycle-events.md) covers cursor
modes, what the log does and does not record, the delivery and retention
contracts, and a webhook delivery recipe.

```python no-exec - placeholder DSN; the feed needs a live migrated database
from taskq import TaskQ

async with TaskQ(dsn="postgresql://app@db/taskq") as tq:
    async for event in tq.watch_events(after_id=0):
        ...
```

`watch_events` takes `after_id` (`"latest"` by default, `0` for a replay, or a
persisted event id), the filters `kinds`, `actors`, `queues`, and `job_ids`,
plus `poll_interval`, `batch_size`, and `visibility_delay`.

::: taskq.events

## `EventRow`

The read model of one `job_events` row, re-exported from
`taskq.backend._protocol`. `kind` is the column's unconstrained `text`
(`EventKind` is `str`), so a kind that a later writer mints reads back
verbatim. Shipped writers emit `EVENT_KIND_STATE_CHANGE`,
`EVENT_KIND_CANCEL_REQUEST`, and `EVENT_KIND_DECISION`.
`EVENT_KIND_HEARTBEAT_MISS` and `EVENT_KIND_PROGRESS` are reserved constants
documented for future or third-party writers. Decision rows decode
through `DecisionRecord.from_event`; the [Run review, decisions, and actor
lineage guide](../guides/run-review-and-lineage.md) covers recording and
reading them.

::: taskq.backend._protocol.EventRow

## `EventRetentionGapError`

Raised by a stream whose cursor the event-prune watermark has passed: events
that were never delivered are gone, so the stream ends instead of skipping to
live. The error carries `cursor`, `pruned_through_id`, and `stream_name`. It is
re-exported from [the exceptions module](exceptions.md), which owns the
contract.
