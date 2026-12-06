# Lifecycle Events

`taskq.events` is the public, resumable, poll-only feed of job lifecycle
events. `TaskQ.watch_events()` delegates to `taskq.events.watch_events()`, so
both doors are one implementation; the [Lifecycle Events
guide](../guides/lifecycle-events.md) covers cursor modes, what the log does
and does not record, the delivery/retention contracts, and a webhook delivery
recipe.

```python no-exec — not executed: placeholder DSN; the feed needs a live migrated database
from taskq import TaskQ

async with TaskQ(dsn="postgresql://app@db/taskq") as tq:
    async for event in tq.watch_events(after_id=0):
        ...
```

`watch_events` takes `after_id` (`"latest"` by default, `0` for replay, or a
persisted event id), the four filters `kinds` / `actors` / `queues` /
`job_ids`, `poll_interval`, `batch_size`, and `visibility_delay`.

::: taskq.events

## `EventRow`

The read model of one `job_events` row, re-exported from
`taskq.backend._protocol`. `kind` is the column's own unconstrained `text`
(`EventKind` is `str`), so a kind a future writer mints reads back verbatim;
`EVENT_KIND_STATE_CHANGE`, `EVENT_KIND_CANCEL_REQUEST`,
`EVENT_KIND_HEARTBEAT_MISS` and `EVENT_KIND_PROGRESS` name the kinds the
column's DDL documents.

::: taskq.backend._protocol.EventRow

## `EventRetentionGapError`

Raised by a stream whose cursor the event-prune watermark has passed: events
that were never delivered are gone, so the stream ends rather than skipping to
live. Carries `cursor`, `pruned_through_id`, and `stream_name`. It is
re-exported here from [the exceptions module](exceptions.md), which owns its
contract.
