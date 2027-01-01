# Progress & Streaming

TaskQ has a real-time progress pipeline. Actors emit structured updates through
`ctx.progress()`, a worker-side buffer coalesces them and flushes state to Postgres, and
a Redis pub/sub bridge delivers events to subscribers immediately. Consumers can read
that stream from Python with `JobHandle.progress_stream()`, or from a browser through
the HTTP SSE routes.

- **Python:** `JobHandle.progress_stream()` or `TaskQ.progress_stream()`
- **HTTP:** `GET /api/job/{job_id}/progress/stream` relative to wherever you mount the
  router. Under `taskq ui serve` the admin router mounts this router at `/jobs` and
  the admin router itself at `/admin`, so the effective path is
  `GET /admin/jobs/api/job/{job_id}/progress/stream` (and `.../state`). See
  [Mounting the router](#mounting-the-router).

!!! info "Redis is optional"
    Without the `[redis]` extra or `TASKQ_REDIS_URL`:

    - `ctx.progress()` still coalesces and flushes to Postgres.
    - `JobHandle.progress_stream()` falls back to 500 ms Postgres polling.
    - `include_children=True` (root-tree streaming) is not available: a descendant set
      has no bounded poll fallback, so it raises `NotImplementedError`.
    - The HTTP SSE endpoint returns `503 {"error": "redis_not_configured"}`.
    - `TaskQ.stream()` falls back to 500 ms polling of the job row.

    Install Redis for immediate delivery:

    ```bash
    pip install "taskq-py[redis]"
    ```

## How progress works

1. The actor calls `await ctx.progress(step=..., percent=...)`.
2. The per-job buffer updates synchronously (last writer wins per field) and `seq`
   increments.
3. A `kind="progress"` event is published as a background task to
   `taskq:{schema_tag}:progress:{job_id}`, where
   `schema_tag = schema_channel_tag(schema)`. `ctx.progress()` returns as soon as the
   buffer updates; it does not wait for the publish. A job in a fan-out tree also
   publishes to `taskq:{schema_tag}:tree:{root_job_id}` in the same round trip, and its
   event carries `parent_id` and `root_job_id`. A standalone job adds no tree publish
   and carries neither field, so its wire format is unchanged.
4. A flush loop writes the latest coalesced state to `jobs.progress_state` and
   `jobs.progress_seq`. It parks while nothing is unflushed and is woken by the first
   `ctx.progress()` write, so an idle worker neither wakes on a timer nor pays a pool
   checkout.
5. At completion or crash, the buffer flushes one final time before the terminal status
   is written.

**`seq` is the stream's progress cursor.** A state-change event (the dispatch `running`
transition, retries, snoozes, and the terminal exits) normally consumes the next `seq`
rather than repeating the last progress event's. A terminal write can nevertheless leave
`seq` at the current cursor: its durable write uses `GREATEST(progress_seq, ...)`, which
also covers a job with no progress buffer. Consumers therefore dedup `progress` events
by cursor but still deliver a terminal `state_change` at that cursor. The terminal event
always arrives after the last progress event it supersedes, and durable
`jobs.progress_seq` ends at the terminal event's seq.

This ordering holds within a worker's lifetime, not across worker death. The reclaim
sweep does not touch `progress_seq`, so a job reclaimed after a worker dies re-publishes
`running` at a seq the wire already carried (a terminal publish whose write failed does
the same when the job retries). Deduping progress by `seq` is safe for events whose
durable write landed, and the Postgres snapshot stays authoritative across the gap. During a rolling
deploy, workers on the previous release repeat the head instead of consuming a new seq;
the progress-only cursor guard drops repeated progress frames as duplicates.

Redis publishes are coalesced: at most one publish per job is in flight, a call racing
a running publish is latched onto the buffer, and the running task re-publishes the
latch when its round trip lands, so the final publish always lands. Postgres retains
only the latest snapshot, so a client reconnecting with `Last-Event-ID` gets a catch-up
snapshot from Postgres and then resumes the live stream.

**The Redis publish is fire-and-forget.** It runs as a background task, so
`ctx.progress()` never blocks the actor on the network, even in a tight loop. Publishes
may complete out of order or be dropped on a transient error: consumers discard any
`progress` event whose `seq` is not strictly greater than the last one seen, while a
`state_change` at the last seen `seq` is delivered (the terminal write's
`greatest()` expression can leave the durable cursor standing still). The durable
`progress_state` and `progress_seq` remain the source of truth. Publish failures are
logged and counted, never raised to the caller.

## Reporting progress from an actor

```python no-exec - not executed: fragment, names bound by an earlier fence
from taskq import actor
from taskq.context import JobContext


@actor(queue="media")
async def transcode_video(payload: TranscodePayload, ctx: JobContext[TranscodePayload]) -> None:
    segments = await split_into_segments(payload.url)
    total = len(segments)

    for i, segment in enumerate(segments):
        await transcode_segment(segment)
        await ctx.progress(
            step=i + 1,
            percent=round((i + 1) / total * 100, 1),
            detail=f"Segment {i + 1}/{total}",
        )

    await ctx.progress(percent=100.0, detail="Done")
```

See [`ctx.progress()` in the Actor API](actors.md#progress-reporting) for the full
parameter reference.

!!! note "Fast jobs coalesce, so the stream is as dense as the flush interval"
    The transcode sleeps between segments, so each call lands in its own flush window
    and the consumer sees one event per step. A fast actor that calls `ctx.progress()`
    once per item and finishes inside `TASKQ_PROGRESS_COALESCE_INTERVAL` (0.5 s)
    collapses to about one snapshot per flush: a 30-item loop can leave only the final
    `step=30 / percent=100` state on the row. That is by design; the durable row and
    every stream carry the latest state, not the event count. Push step counters rather
    than per-item events if you want a dense stream.

## Consuming progress in Python

```python no-exec - not executed: fragment, names bound by an earlier fence
handle = await client.enqueue(transcode_video, payload)

async for event in handle.progress_stream():
    if event.percent is not None:
        print(f"  {event.percent:.0f}%: {event.detail}")
    if event.terminal:
        print(f"finished: {event.status}")
        break
```

`progress_stream()` yields `ProgressEvent` objects and stops when a `terminal=True`
event arrives. The opening replay rule is the same across the single-job Redis,
root-tree Redis, and Postgres polling transports:

- A terminal row always yields its terminal event first.
- A non-terminal row replays as the first event only when the caller holds no
  snapshot for it, when its `progress_seq` differs from the caller's snapshot, or
  when its status differs. A `JobHandle` whose snapshot already matches the current
  sequence (zero or nonzero) and status receives no duplicate opening event.
- The live tail starts at the row's current `(progress_seq, status)`, so a snapshot
  that already matches the row waits quietly for the next change, and a sequence-0
  row with no status change yields nothing extra.

**Failure budget.** A blip shorter than the transport's budget is retried silently
(with a warning per failed poll): on the Postgres transport that is every fetch, and on
the Redis path the safety-net re-reads behind the subscription. If every fetch fails for
at least the budget, the stream ends by raising `StreamUnavailable` with the last failure
chained as `__cause__`. See the
[Exceptions API reference](../api-reference/exceptions.md).

### `ProgressEvent` fields

| Field | Type | Description |
|---|---|---|
| `kind` | `"progress" \| "state_change"` | Incremental update, or a status transition or terminal exit. |
| `job_id` | `UUID` | Job this event belongs to. |
| `parent_id` | `UUID \| None` | Immediate parent when enqueued as a sub-job; `None` for a standalone job or one enqueued before parent linkage existed. |
| `root_job_id` | `UUID \| None` | Root ancestor of the fan-out tree; `None` for a standalone job, a root job, or a child whose root predates the lineage stamp. |
| `actor` | `str` | Actor name. |
| `ts` | `datetime` | Server-side timestamp. |
| `seq` | `int` | Progress cursor. State changes normally advance it; a terminal state change can remain at the current cursor and is still delivered. |
| `status` | `str` | Job status at publish time. |
| `step` | `int \| None` | Step counter. |
| `percent` | `float \| None` | Completion percentage. |
| `detail` | `str \| None` | Human-readable status. |
| `data` | `dict[str, object] \| None` | Custom structured data. |
| `terminal` | `bool` | `True` when the job reached a terminal state. |

**Transport.** With Redis configured, events arrive over pub/sub with no polling delay.
Without it, the method polls Postgres every 500 ms. `NotImplementedError` is raised
against `InMemoryBackend`, and for `include_children=True` without Redis.

`TaskQ.progress_stream(job_id, *, include_children=False)` reaches the same transport
from the client facade: same events, same opening replay rule, same failure budget, no
handle required. The facade holds no snapshot, so its opening read replays the row as
it stands when the stream opens.

### Streaming a fan-out tree

A root job that fans out into sub-jobs at any depth can be watched as one stream.
Workflow nodes have their own progress surface
([Workflow node progress](#workflow-node-progress)) and are outside sub-job streaming:

```python no-exec - not executed: fragment, names bound by an earlier fence
async for event in handle.progress_stream(include_children=True):
    print(event.job_id, event.root_job_id, event.status, event.percent)
    if event.terminal:
        print(f"{event.job_id} finished: {event.status}")
```

`TaskQ.progress_stream(job_id, include_children=True)` is the same stream from the
client facade. `job_id` is the tree's root; the stream carries the root's own events
and every stamped descendant's over one Redis subscription. Both channels are
subscribed before the stream reads the root row it opens with, so an event published
while the stream opens is queued rather than lost. The root follows the same opening
replay rule as the single-job stream: a handle snapshot equal to the root's current
sequence (zero or nonzero) and status suppresses the duplicate opening event while still
seeding the live tail at that sequence. A missing root still raises `KeyError`, after
the subscription is released.

What a tree stream guarantees:

- **It ends when the stamped tree comes to rest, not when the root finishes.** Closing
  needs the root terminal and Postgres reporting no live stamped descendant
  (`Backend.has_active_descendants`, an index-served existence read), so a root that
  finishes before its children keeps streaming. Once the root is terminal, that check
  runs again on every poll timeout (30 s), so a dropped terminal message still ends the
  stream. Pre-stamp descendants and workflow nodes are outside tree streaming.
- **Cross-root envelopes are dropped** with a `progress-stream-foreign-event` warning.
- **Duplicates are suppressed per job** on `(seq, status)`: a lower seq is stale, an
  equal seq with the same status is a repeat, and an equal seq with a changed status is
  delivered.
- **The tree is bounded at 4096 distinct jobs over the stream's lifetime**, counting
  every job ever seen, not just concurrent width. Past the bound the stream fails closed
  with `ProgressTreeTooLargeError` rather than forgetting a job and re-delivering its
  later events. Split the workload into smaller roots if a tree can exceed it.
- **It must be opened on a tree root.** A sub-job's descendants publish to the root's
  tree channel, so `include_children=True` on a stamped sub-job raises `ValueError`
  naming its root. A parent-linked row with no canonical `root_job_id` marker is refused
  too; parentless legacy roots remain accepted.
- **The stream needs Redis.** There is no poll fallback for a descendant set, so
  `include_children=True` raises `NotImplementedError` without a Redis client (and
  against `InMemoryBackend`). A root present in neither `jobs` nor `jobs_archive` raises
  `KeyError`.

Redis pub/sub is fire-and-forget, so a tree stream is a latest-state view, not a log: a
progress tick lost in flight is not replayed. The safety net re-reads the root row and
the liveness answer, which is what termination needs.

## HTTP SSE endpoint

`taskq.web.progress` provides a FastAPI router with two routes:

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/job/{job_id}/progress/stream` | Server-Sent Events stream |
| `GET` | `/api/job/{job_id}/state` | One-shot JSON poll |

### SSE stream

**Query parameters:**

| Parameter | Type | Description |
|---|---|---|
| `last_event_id` | `int \| None` | Resume from this sequence number. Also read from the `Last-Event-ID` header (WHATWG EventSource); the header wins when both are present. Not accepted with `include_children=true`. |
| `include_children` | `bool` | `false` streams one job; `true` streams the whole fan-out tree rooted at `job_id`. |

**Event types:**

| `event` | `id` present | Description |
|---|---|---|
| `progress` | Single job: yes (monotonic resume cursor); tree: no | Incremental update. `data` is the row's `progress_state` when the frame comes from Postgres (opening frame, single-job catch-up, a single-job keepalive reconciliation, or a tree reconciliation tick) and a JSON `ProgressEvent` on live Redis frames. |
| `terminal` | Single job: yes (monotonic resume cursor); tree: no | A job reached a terminal state; same row-snapshot versus live rule. Close in single-job mode; in tree mode this marks one job finished and the tree closes on `done`. |
| `error` | No | Tree mode only, failing closed: `{"error": "tree_too_large", "limit": 4096}`. Close. |
| `done` | No | The stream is closing (single job terminal, or tree at rest). Close. |
| `: keepalive` | n/a | SSE comment every 15 s by default. No `event` field. |

**Status codes:**

| Code | Meaning |
|---|---|
| `200` | Stream established. If initial setup exceeds the effective heartbeat interval and the pre-frame authorization recheck fails after headers are committed, the stream closes with an empty `200` body and no frames. |
| `400` | The resume cursor is not a non-negative integer `<= 2^31-1`, and the message names the rejected source. With `include_children=true`, any cursor is rejected, as is a stamped descendant `job_id` (naming its root) or a parent-linked row with no canonical `root_job_id`. |
| `403` | Per-job authorization denied at entry (`authorize_job` returned a non-`True` value). |
| `404` | Job not found, or `authorize_job` raised `HTTPException(status_code=404)` to hide existence. |
| `429` | The `max_sse_connections` limit is reached. |
| `500` | Per-job authorization failed with an unexpected exception. |
| `503` | The Postgres pool is unavailable (`{"detail": "postgres_unavailable"}`), per-job authorization timed out (5 s), or Redis is not configured or unavailable. Sets `Retry-After: 2`. |

**Frame payloads.** A frame built from the job row carries `jobs.progress_state`
itself (`step`, `percent`, `detail`, `data`), with the row's status choosing `progress`
versus `terminal`. That covers the opening frame, the single-job catch-up frame, a
single-job keepalive reconciliation frame, and a tree's reconciliation frame. A row
snapshot is not a `ProgressEvent`: it has no `kind`,
`job_id`, or `seq`, and its fields match the `progress_state` field of
`GET /api/job/{job_id}/state`. Every live Redis frame is a JSON `ProgressEvent`;
`done` and `error` are server-generated control frames. In tree mode the opening frame
is the root's snapshot, and a `progress` or `terminal` frame without a `job_id` is a root
snapshot rather than a descendant event. The Python transports synthesize a
`ProgressEvent` from the same snapshot, so their first and live events share one model.

**Reconnect.** A browser's `EventSource` sends `Last-Event-ID` automatically. The
endpoint subscribes to Redis before querying Postgres, so an event that arrived between
disconnect and reconnect is still caught, and a catch-up snapshot is emitted when
`progress_seq > last_event_id`. The header is validated first; if valid, the query
parameter is never read. Both accept a non-negative integer `<= 2^31-1`, and a violation
is a `400` naming the source rather than "no cursor". A consumer reconnecting after the
last progress event normally finds `progress_seq` one ahead and receives the terminal
snapshot. If the terminal write left `progress_seq` at or behind the cursor, the stream
instead closes with `done`; either way, it does not hang waiting for another publish.

**Keepalive reconciliation.** Redis pub/sub is fire-and-forget, so a terminal write whose
publish was dropped, or lost in a resubscribe gap, would otherwise leave a single-job
stream open until the browser disconnects. Every keepalive tick therefore reads the job's
own row under the same deadline as the opening read: `jobs` first, then `jobs_archive`
when the job has been pruned to retention. A terminal row closes the stream with the
durable `terminal` frame followed by `done`, even when `progress_seq` is at or behind the
`seq` already sent after a lost flush; a live job whose `progress_seq` moved past the
cursor sends the newer snapshot as `progress`; otherwise the tick is only the
`: keepalive` comment and the cursor does not move. In single-job mode, SSE `id:` is
always the stream's monotonic resume cursor and never regresses when a live `state_change`
or a reconciled `terminal` carries a behind-cursor `seq`. A tick Postgres cannot answer
(no live pool, a checkout or read timeout, an outage) or a row present in neither table
ends the stream without
`event: done` and logs `sse-progress-reconcile-unavailable` or
`sse-progress-reconcile-missing`, so a database outage is never hidden behind endless
keepalives: the browser reconnects and gets a fresh snapshot. Live frames are
deduplicated the way the Python transport dedups them, so a `progress` event at or behind
the cursor is discarded while a `state_change` at or behind the cursor is delivered.

### Streaming a root tree over SSE

`GET /api/job/{job_id}/progress/stream?include_children=true` streams a stamped fan-out
tree over one SSE connection, the browser counterpart of the Python tree transport.

```js
const events = new EventSource(
  `/jobs/api/job/${rootJobId}/progress/stream?include_children=true`,
);
events.addEventListener("progress", (e) => render(JSON.parse(e.data)));
events.addEventListener("terminal", (e) => markFinished(JSON.parse(e.data)));
events.addEventListener("done", () => events.close());
```

What tree mode guarantees:

- **One slot, one subscription.** It subscribes to the root's channel and the tree
  channel on one Redis pubsub connection, before reading its opening snapshot, and holds
  one SSE slot. `authorize_job` gates entry, the session re-check and the
  heartbeat-bounded per-job re-check continue mid-stream, and a revocation ends the
  stream.
- **It closes when the stamped tree comes to rest**, using the same
  `has_active_descendants` read the Python client uses. Every keepalive tick re-reads the
  root row and, once terminal, the liveness answer, so a dropped terminal message still
  ends the stream within one interval. A tick that finds undocumented state emits the
  root's row snapshot.
- **No resume cursor.** Tree frames carry no `id:`, and a request with a cursor is
  answered `400` before a slot is taken.
- **Cross-root and malformed envelopes are dropped**, counted on
  `taskq.sse.malformed_messages`. Duplicates are suppressed per job on `(seq, status)`.
- **The tree is bounded at 4096 distinct jobs over the stream's lifetime**; past it the
  stream emits `event: error` and closes, releasing the slot and both subscriptions.
- **It must be opened on a tree root**, with the same `400` answers as the Python
  transport.

If Postgres cannot answer the reconciliation read, the stream closes without
`event: done` and the browser reconnects onto a fresh snapshot.

## Mounting the router

```python no-exec - not executed: fragment, names bound by an earlier fence
from taskq.web.progress import create_router

progress_router = create_router(
    pg_pool,  # asyncpg.Pool
    redis_client,  # redis.asyncio.Redis | None
    schema="taskq",  # must match PostgresBackend schema
    auth_dependency=require_authenticated_user,  # required outside dev (fails closed)
    sse_heartbeat_interval=timedelta(seconds=15),
)

app.include_router(progress_router, prefix="/jobs")
# Produces:
#   GET /jobs/api/job/{job_id}/progress/stream
#   GET /jobs/api/job/{job_id}/state
```

**The pool-unavailable refusal is public.** When no Postgres pool is bound, or the
embedded admin's client is closed, the router raises `AdminPoolUnavailableError` and
translates it to `503 {"detail": "postgres_unavailable"}` with `Retry-After: 2`. The
class is exported from `taskq.web.progress` (and `taskq.web.admin`), so a host can catch
it in its own resolver or register a baseline handler:

```python no-exec - fragment: app and the handler body belong to the host
from fastapi import Request, Response

from taskq.web.progress import AdminPoolUnavailableError


@app.exception_handler(AdminPoolUnavailableError)
async def pool_unavailable(
    request: Request, exc: AdminPoolUnavailableError
) -> Response: ...  # the host's own 503 response: metrics, a status page, Retry-After
```

The router already translates the refusal itself, so the handler is a safety net. When
the admin UI embeds this router, `setup_admin_state()` wraps the host's handler while the
wiring is active and `teardown_admin_state()` restores it.

**Fail-closed outside dev.** `auth_dependency=None` is not usable in a non-dev
environment: `create_router()` raises `RuntimeError` when the resolved settings'
environment is anything other than `dev` or `development`, the same gate the admin UI
uses. The gate reads the resolved settings, so an injected non-dev `settings=` fails
closed even when `TASKQ_ENVIRONMENT=dev` sits in the process environment. Opt out only
behind an authenticating ingress:

```sh
export TASKQ_PROGRESS_REQUIRE_AUTH=false
# WARNING log: progress-router-no-auth: but the router is created
```

Serving without auth in any environment logs `progress-router-no-auth`: each anonymous
stream holds a Redis subscription and an asyncio task for as long as the client stays
connected.

**Under `taskq ui serve`.** `create_router()` in `taskq.web.admin` mounts this router at
`/jobs`, and the admin router is mounted at `/admin`, so the paths are
`GET /admin/jobs/api/job/{job_id}/progress/stream` and `.../state`. Without Redis, the
stream endpoint returns `503 {"error": "redis_not_configured"}` while `/state` still
works.

### Serving from a live `TaskQ` client

An app that already holds a `TaskQ` client can pass it instead of wiring the pool, Redis
client, readiness check, and schema by hand:

```python no-exec - fragment: tq, app, and auth_dependency belong to the host
progress_router = create_router(
    client=tq,  # the taskq.TaskQ instance this app already owns
    auth_dependency=require_authenticated_user,  # still required outside dev
)

app.include_router(progress_router, prefix="/jobs")
```

The client owns its pool, Redis client, and schema, so `client=` is mutually exclusive
with `pg_pool`, `redis_client`, `resolve_pg_pool`, `resolve_redis_client`,
`pool_readiness`, and `resolve_schema`; any of them alongside it raises `ValueError`
naming every conflict. An explicit `None` counts as omitted. `auth_dependency`,
`authorize_job`, `session_verifier`, `sse_heartbeat_interval`, `max_sse_connections`,
`include_in_schema`, and `route_class` compose freely.

Construction reads only `client.schema`, so the router may be built before
`await tq.open()`. A matching explicit `schema` is accepted as confirmation; a different
one raises `ValueError`. While the client is not open, both routes answer
`503 {"detail": "postgres_unavailable"}` with `Retry-After: 2`, and an active stream ends
without `event: done`. An open client without Redis still serves `/state`. Reopening a
client that supports reopening restores both without re-wiring. The router never closes
the client or anything the client owns.

### What follows a credential rotation

`TaskQ.reload_credentials()` swaps the client's Postgres pool and Redis client in place,
and an active stream follows both:

- The live Redis client is re-read before every broker read. When it changed, the retired
  subscription is closed without `UNSUBSCRIBE` (redis-py would dial the pool the owner
  just retired) and the replacement is subscribed, preserving the dedup cursor,
  authorization, and SSE slot.
- The live Postgres pool is re-read before every reconciliation read: a single-job
  keepalive tick, and in tree mode every root and descendant liveness read. A rotation
  between the opening read and the next tick's read is followed by that read.

A host resolver is re-invoked mid-stream only when its signature permits it: zero
parameters, or exactly one `request: Request` parameter with no default and no
`Annotated` metadata, sync or async. A resolver with a nested `Depends`, a yield body, an
injected header, or extra parameters is never re-invoked after the response starts; the
stream keeps the handle it resolved, logs `progress-stream-resolver-not-reinvocable`
once per standalone progress router or admin app per resource kind, and ends at its
next broker or database error so the browser reconnects. An `app.dependency_overrides`
entry is honored and participates in the check.

A publish that lands while a stream is resubscribing is not replayed: the next keepalive
tick reconciles the job's durable row, so a dropped terminal publish still ends a
single-job stream, and tree mode does the same through its reconciliation read.

### `create_router()` parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pg_pool` | `asyncpg.Pool \| None` | `None` | Pool for snapshot reads. One of this, `resolve_pg_pool`, or `client` is required. Rejected with `client=`. |
| `redis_client` | `redis.asyncio.Redis \| None` | `None` | Redis client. `None` disables streaming (SSE returns 503). Rejected with `client=`. |
| `schema` | `str \| None` | The client's schema, else the settings' `schema_name` | Postgres schema, which must match the backend. An explicit value that disagrees with the client's raises `ValueError`. |
| `settings` | `TaskQSettings \| Mapping[str, str \| None] \| None` | `None` | A loaded `TaskQSettings` (used as given, no environment reads), a mapping of field names to raw values (resolved with `load_with_overrides`, unknown names raise `ValueError`), or `None` for the environment cascade. Drives the schema default, auth gate, pool-checkout timeout, and SSE cap. |
| `client` | `TaskQ \| None` | `None` | Serve from this client, which supplies the live pool, Redis client, readiness check, and schema. See [Serving from a live client](#serving-from-a-live-taskq-client). |
| `auth_dependency` | `Callable \| None` | `None` | FastAPI dependency applied to all routes. Outside dev the factory raises `RuntimeError` when omitted, unless `progress_require_auth` is false on the resolved settings. Serving without auth always warns. |
| `authorize_job` | `JobAuthorizer \| None` | `None` | Async per-job authorization hook, `(Request, UUID) -> bool`. Validated at construction (must be an `async def` callable, including bound methods, `functools.partial`, or a callable object with `async def __call__`). Runs at handler entry on both endpoints before any Redis or Postgres work, and re-runs on live streams on a heartbeat cadence. Does not replace `auth_dependency`. |
| `session_verifier` | `Callable[[Request], Awaitable[bool]] \| None` | `None` | Async session re-check before every streamed event and at every keepalive; a `False` or raising result ends the stream. When omitted, the router derives it from the attribute taskq's `create_auth_dependency` / `token_auth` attach; a custom dependency without it warns `progress-stream-no-session-verifier` and streams authenticate once at subscribe. |
| `sse_heartbeat_interval` | `timedelta` | `timedelta(seconds=15)` | Keepalive interval; must be a positive `timedelta`, validated before the router is built. It is also the session and per-job re-check cadence, capped at 60 s, so a revoked grant ends a quiet stream within 60 s. |
| `max_sse_connections` | `int \| None` | The settings' `progress_max_sse_connections` (default 50) | Concurrent streams this router serves; further connections get 429. Must be an integer at least 1, validated before the router is built. Each standalone progress router or admin app owns its own budget. |
| `resolve_pg_pool` | `Callable[..., asyncpg.Pool \| Awaitable[...] \| None] \| None` | `None` | Per-request pool resolver used instead of `pg_pool`. A FastAPI dependency (it may declare `request: Request` or nested `Depends`). Its invocation is bounded by the stream read deadline. Reporting no pool (`None`, or `AdminPoolUnavailableError`) or exceeding that deadline answers `503` with `Retry-After: 2`. Rejected with `client=`. |
| `pool_readiness` | `Callable[[Request], bool] \| None` | `None` | Cheap synchronous liveness check for an already-started stream. Rejected with `client=`. |
| `resolve_schema` | `Callable[[Request], str] \| None` | `None` | Per-request schema resolver, so replacing a mounted bundle moves nested reads onto the replacement's schema. Rejected with `client=`. |
| `resolve_redis_client` | `Callable[..., Any] \| None` | `None` | Per-request Redis resolver following the same rotation pattern as `resolve_pg_pool`. Rejected with `client=`. |
| `include_in_schema` | `bool` | `False` | Whether these routes appear in the host's OpenAPI schema. The SSE wire format is not expressible as a JSON schema. |
| `route_class` | `type[HeadForGetRoute]` | `HeadForGetRoute` | `APIRoute` subclass for every route. The admin bundle passes its own; leave the default when mounting yourself. |

### Programmatic settings

A host that must not configure itself from process-global variables, or that mounts
several progress routers with distinct settings, passes configuration directly:

```python no-exec - not executed: fragment, names bound by an earlier fence
progress_router = create_router(
    pg_pool,
    redis_client,
    auth_dependency=require_authenticated_user,  # still required outside dev
    settings=host_settings,  # a loaded TaskQSettings, or a field mapping
)
```

A loaded `TaskQSettings` is used as given, with no `os.environ` or `.env` reads, so the
schema default, auth gate, pool-checkout timeout, and SSE cap come from the instance in
isolation. An instance that never ran a load raises `ValueError`. A
`Mapping[str, str | None]` is resolved through `TaskQSettings.load_with_overrides(...)`:
unnamed fields keep their ambient values and unknown names raise `ValueError`. `schema=`
and `resolve_schema` still outrank the settings' `schema_name`. See
[admin-ui.md](admin-ui/configuration-and-embedding.md#programmatic-settings) for the admin router's
identical surface.

## Per-job authorization (multi-tenant)

`auth_dependency` proves who is calling; `authorize_job` proves whether that caller may
read a specific `job_id`. A multi-tenant app exposing the progress router to non-admin
users should pass both. `create_router()` validates `authorize_job` eagerly and raises
`TypeError` for a non-callable or a plain synchronous callable.

In this example `app_pool` is the host's own database pool holding its ownership tables,
distinct from TaskQ's `pg_pool`.

```python no-exec - not executed: fragment, names bound by an earlier fence
from uuid import UUID

from fastapi import Request

from taskq.web.progress import JobAuthorizer, create_router


async def authorize_tenant_job(request: Request, job_id: UUID) -> bool:
    tenant_id = request.state.current_user.tenant_id
    # app_pool is the host application's own database pool (not TaskQ's pg_pool).
    async with app_pool.acquire() as conn:
        allowed = await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM tenant_jobs WHERE job_id = $1 AND tenant_id = $2)",
            job_id,
            tenant_id,
        )
    # Default contract: returning False produces HTTP 403 ("job not authorized")
    # for both unknown and foreign job IDs before TaskQ queries Postgres.
    return bool(allowed)


authorizer: JobAuthorizer = authorize_tenant_job

progress_router = create_router(
    pg_pool,
    redis_client,
    auth_dependency=require_authenticated_user,
    authorize_job=authorizer,
)
```

**Choosing `403` (default) or `404` (anti-enumeration).**

- **`return False` gives `403 Forbidden`** with `{"detail": "job not authorized"}`.
  Because the hook runs before TaskQ queries Postgres, an ownership query returns
  `False` identically for unknown and foreign job ids, so `403` leaks nothing on its own.
- **`raise HTTPException(status_code=404, detail="job not found")`** hides existence, so
  missing and unauthorized jobs share one status. TaskQ propagates host-raised
  `HTTPException` instances unchanged, including status, detail, and headers. Avoid
  mixing the two, which would reintroduce an existence signal.

### Request-time ordering

Both routes run in two phases:

1. **FastAPI dependency resolution.** `auth_dependency`, `resolve_pg_pool`,
   `resolve_redis_client` (stream only), and `resolve_schema` resolve before the handler
   body. `resolve_pg_pool` keeps its FastAPI signature, nested dependencies, and
   `dependency_overrides` key, and its call is bounded by the stream read deadline. A
   deferred `resolve_pg_pool` returning `None`, raising `AdminPoolUnavailableError`, or
   not answering within that deadline fails safely with `503 {"detail":
   "postgres_unavailable"}` and `Retry-After: 2` before `authorize_job` runs.
2. **Handler-body authorization and resource acquisition.** `await authorize_job(request,
   job_id)` runs before any handler-body resource work or job data access:
   - **SSE stream:** before the `redis_client is None` check, before cursor parsing
     (including tree mode's `400` for any cursor), before SSE slot acquisition, before
     `pubsub()` and `subscribe()`, and before any Postgres checkout.
   - **Poll state:** before any Postgres checkout and before `If-None-Match` / `304`
     evaluation, so unauthorized callers cannot inspect status-and-sequence ETags.

### Fail-closed error contract

Each invocation is bounded by a 5-second timeout:

| Outcome | Response |
|---|---|
| `result is True` | Authorized; the request proceeds and records the monotonic authorization timestamp. |
| Any other value (`False`, `None`, `1`, `"yes"`) | `403` with `{"detail": "job not authorized"}`. |
| Raises `HTTPException` | Propagated unchanged. |
| Exceeds 5 s | Logs `progress-job-authorization-timeout` (`job_id`, `endpoint`, `timeout_seconds`); `503` with `{"detail": "job authorization unavailable"}` and `Retry-After: 2`. |
| Raises any other `Exception` (including `TimeoutError`) | Logs `progress-job-authorization-failed` with scrubbed exception fields; `500` with `{"detail": "job authorization failed"}`. |
| `CancelledError` or another `BaseException` | Propagated unchanged. |

### Heartbeat-bounded mid-stream rechecks

`session_verifier` validates that a session is alive, not that the tenant still owns the
job. With `authorize_job` configured, live streams re-invoke it on a heartbeat cadence:

- **Cadence and database load:** a stream re-checks only when at least
  `effective_heartbeat_secs` (your `sse_heartbeat_interval`, capped at 60 s) has elapsed
  since the last success, before yielding the initial snapshot and before any keepalive
  or live event. A burst of progress events inside one window issues zero extra calls, so
  host load stays near one call per interval per open stream.
- **Revocation bound:** the worst case between revoking access and closing an open stream
  is `effective_heartbeat_secs` plus any in-flight bounded broker read, session check, or
  authorization wait (at most 5 s).
- **Clean teardown:** on revocation, timeout, `HTTPException`, non-`True` return, or an
  unexpected exception, the generator returns without `event: done` and its `finally`
  unsubscribes and releases the slot. If initial setup exceeded the interval and the
  pre-frame recheck denies after headers are committed, the response closes with an
  empty `200` body. A reconnecting client is refused at entry.

Mid-stream failures emit low-cardinality events that never expose exception text or
secrets on the wire:

| Event | Level | Key fields |
|---|---|---|
| `sse-job-authorization-revoked` | WARNING | `job_id`, `channel`, `stream_phase` |
| `sse-job-authorization-http-error` | WARNING | `job_id`, `channel`, `stream_phase`, `status_code` |
| `sse-job-authorization-timeout` | WARNING | `job_id`, `channel`, `stream_phase`, `timeout_seconds` |
| `sse-job-authorization-failed` | ERROR | `job_id`, `channel`, `stream_phase`, `error_type`, scrubbed `exception.*` |

## Browser client example

```javascript
const jobId = "018f1a2b-3c4d-7e5f-8a9b-0c1d2e3f4a5b";
const url = `/jobs/api/job/${jobId}/progress/stream`;

const es = new EventSource(url);

es.addEventListener("progress", (e) => {
  const event = JSON.parse(e.data);
  document.getElementById("progress").textContent =
    `${event.percent ?? "?"}%: ${event.detail ?? ""}`;
});

es.addEventListener("terminal", (e) => {
  const event = JSON.parse(e.data);
  // Live envelopes carry status; durable row snapshots carry progress state only.
  console.log("job finished:", event.status ?? event);
  es.close();
});

es.addEventListener("done", () => es.close());

es.onerror = (err) => {
  // EventSource reconnects automatically on transient errors.
  // The server uses Last-Event-ID to resume from where streaming left off.
  console.warn("SSE connection error, reconnecting…", err);
};
```

`EventSource` handles reconnection and sends `Last-Event-ID`, so progress events are not
lost.

## Poll-state fallback

Where SSE is unavailable (an HTTP/1.1 proxy that buffers responses, or a client without
`EventSource`), the poll endpoint returns the current snapshot:

```
GET /api/job/{job_id}/state
```

```json
{
  "status": "running",
  "progress_state": {
    "step": 3,
    "percent": 60.0,
    "detail": "Segment 3/5"
  },
  "progress_seq": 3
}
```

The response carries an `ETag` that names both the status and the progress sequence:
`"<status>:<progress_seq>"`. Poll conditionally by sending the last ETag back in
`If-None-Match`:

- An unchanged non-terminal row answers `304 Not Modified` with the matching `ETag`
  and an empty body; do not download the snapshot again.
- A status change that leaves `progress_seq` unchanged (`scheduled` to `pending`, or
  `pending` to `running`) changes the validator and therefore answers `200` with the
  new status and new ETag. A sequence-only `If-None-Match` from an older client fails
  open to a full `200` answer.
- A terminal row always answers `200` with the full snapshot and `ETag`, even when
  `If-None-Match` matches, because the terminal body is the final download that ends a
  polling loop.
- The lookup reads `jobs` first and `jobs_archive` on a miss, so a terminal job pruned
  to retention still answers `200` with its archived terminal snapshot. A row present in
  neither table answers `404`.

The read runs under the stream read deadline inside a `READ ONLY` transaction with a
transaction-local `statement_timeout`; the invocation of a deferred `resolve_pg_pool`
resolver is bounded by the same deadline. A database outage, checkout timeout, a
resolver that does not answer, or a read that outlives the deadline answers `503` with
`{"detail": "postgres_unavailable"}` and `Retry-After: 2`; an incomplete read is logged
as `progress-state-postgres-unavailable`, and a resolver deadline is logged as
`progress-pool-resolver-timeout`. A genuine SQL error still surfaces as a `500`.

## Gotchas & best practices

- **The Redis publish is fire-and-forget.** `ctx.progress()` never blocks on the
  network, even in a tight loop; publishes may arrive out of order or be dropped.
  Consumers discard a `progress` event whose `seq` does not exceed the last one seen,
  but still deliver a terminal `state_change` at or behind it. The coalesced
  `progress_state` and `progress_seq` stay the durable truth.
- **`seq` is a cursor; state changes normally advance it.** Deduping progress by `seq`
  is correct for events whose durable write landed. Two windows put duplicate seqs back
  on the wire: a worker dying mid-job re-publishes `running` or a terminal at a seq
  already carried, and not-yet-upgraded workers during a rolling deploy repeat the head.
  Ordinary progress duplicates are dropped; a terminal state change remains the delivery
  even when its seq did not advance.
- **Redis is optional.** Without it, progress still coalesces and flushes to Postgres,
  `progress_stream()` polls every 500 ms, and the SSE endpoint answers 503 while `/state`
  works. `include_children=True` is the exception and raises `NotImplementedError`.
- **A tree stream is bounded at 4096 distinct jobs**, past which it raises
  `ProgressTreeTooLargeError`.
- **`InMemoryBackend` does not support streaming.** `progress_stream()` raises
  `NotImplementedError` against it; use the Postgres fixtures for an end-to-end test.
- **High-frequency progress in tight loops is fine.** The publish never blocks and the
  buffer collapses intermediate values, so only `TASKQ_PROGRESS_COALESCE_INTERVAL` bounds
  write traffic, and each superseding call is latched so the latest state publishes.

## Configuration

| Environment variable | Default | Description |
|---|---|---|
| `TASKQ_REDIS_URL` | `None` | Redis URL. Required for real-time delivery. |
| `TASKQ_PROGRESS_DATA_MAX_BYTES` | `16384` (16 KiB) | Maximum serialised size of the `data` dict. Range 1 KiB to 1 MiB; exceeding it raises `ProgressTooLarge`. Snapshot-style publishers must size this at or above their payload bound: `data` only grows, so once one snapshot exceeds it every later one does too and the durable row freezes at the last accepted state until the job terminates. |
| `TASKQ_PROGRESS_COALESCE_INTERVAL` | `0.5` | Coalesce window before a wake-triggered flush and between ticks while buffers are dirty. Minimum 0.1 s. |
| `TASKQ_PROGRESS_PUBLISH_GLOBAL` | `true` | Also publish every event to a schema-wide fanout channel. Disable in high-throughput deployments without a global subscriber. |

Install the extra to enable real-time delivery:

```
uv add "taskq-py[redis]"
```

## Workflow node progress

Actor progress reports on a job; a workflow node reports on itself. Each node calls
`await ctx.progress(pct, message, data)`, and the run's progress surface reads those
emissions back. The emission contract (`pct` bounded to 0..100, `message` length-capped,
`data` bounded JSON with a truncation marker, and a best-effort flush that never blocks
the node) is documented in
[Progress: the nodes report](workflows.md#progress-the-nodes-report). This section
covers where emissions live and how to read them.

### The two channels

| Channel | Table | Structure | Bound |
|---|---|---|---|
| State | `wf_node_progress` | One row per `(node_id, channel)`, upserted latest-wins, plus `occurrences` (coalesced emissions) and `dropped` (evicted stream rows) | Nodes × channels, constant at any emission rate |
| Stream | `wf_node_stream` | Append-only rows in a per-node ring, drop-oldest, with the dropped count on the state row | 64 rows per node; the retention sweep prunes as a backstop |

- **State** answers "where is this node now" and keeps no history, so it cannot grow with
  the emission rate.
- **Stream** answers "what did it report along the way". `seq` is one cursor space for
  both writers: the body's emissions (`class='user'`) and the engine's node-started and
  node-terminal events (`class='auto'`) interleave in one sequence, so one cursor replays
  both. `seq` is a position, not an identity.

Both read faces are views over these rows: the admin UI's
`GET /api/flow/{flow_id}/progress/stream` SSE endpoint (the seq-cursor replay, with a
named partial mode when the cursor has fallen behind any node's retained ring, one
that rotated past the cursor's successor through append-trim or the retention sweep,
even while another node still holds older events) and `taskq.workflows.run_display`
for your own UI. Partial reports conservative loss evidence over the shared `seq`
space: because `seq` is shared by every node and flow, a ring that rotated away only
pre-cursor events can also report partial, so a complete run at a ring boundary may
resync. The resync payload is safe and reconciling, and a late-starting unrotated
node stays in full mode. While retained ring rows provide loss evidence, a pruned-past
cursor does not report full with an empty tail. Once retention removes the whole ring,
no per-flow sequence evidence remains; the initial ledger/state display is the
reconciliation baseline. Exact per-node drop evidence requires a persisted watermark
and schema migration, which this version does not provide. A reconnecting stream
re-reads full replay pages immediately until caught up, and only
idles on its poll interval (or listener knock) once the tail is drained. A map or
typed route that declared an `aggregate=` function reads results with
`taskq.workflows.read_map_aggregate` instead. When its item detail rows are
incomplete, the read uses one succeeded join row's full collected result or
raises `WorkflowResultDetailUnavailableError`, never a partial or empty
aggregate.

Progress is advisory: a node's status always comes from the run's ledger. A node that
reported 99% and then failed renders as failed, with `pct=99` inside.

### The display and the keyed view

`run_display(pool, wsql, flow_id)` returns a dict keyed by node UUID. Each entry carries
the node's ledger identity (`step_key`, `map_index`), its status, and its latest `pct`
and `message`. `wsql` is the runner's statement bag (`runner.wsql`). `keyed_display`
re-keys the same dict by node name, with the very entry dicts the UUID view holds, so
there is no second model.

Two rules govern the keys:

- **A map's children share the source's `step_key`** (`<source>.item`), so the keyed
  view appends the child's `map_index`: `ocr_source.item[3]`. Bare keys would collapse
  siblings last-wins.
- **An entry the ledger has not named yet is omitted**, never invented; it stays in the
  UUID view and appears under its name as soon as the ledger row lands.

The example below builds and runs a flow end to end:

```python
import asyncio

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.settings import TaskQSettings
from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    step,
)
from taskq.workflows import keyed_display, run_display


class Ingest(BaseModel):
    doc_id: str = "d1"


async def fetch(ctx: StepContext, params: Ingest) -> list[int]:
    return [0, 1, 2]


async def ocr_item(ctx: StepContext, value: int) -> dict[str, int]:
    await ctx.progress(((value + 1) * 100) // 3, f"ocr {value}")
    return {"page": value}


app = WorkflowApp()


@app.workflow("progress_identity_demo")
def demo() -> Promise[list[dict[str, int]]]:
    source = step(fetch, Ingest(), key="ocr_source")
    return build(map_source(source, ocr_item))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies the :pre and :post migration phases, like `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)
    try:
        runner = FlowRunner(app.get("progress_identity_demo"), pool, schema)
        flow_id = (await runner.create_flow()).flow_id
        await runner.drive(flow_id, until="terminal")
        display = await run_display(pool, runner.wsql, flow_id)
        keyed = keyed_display(display)
        # keyed["ocr_source"]["status"] == "succeeded", the node by name;
        # the map's children render as "ocr_source.item[0]", "ocr_source.item[1]", ...
        print(sorted(keyed))
        print(keyed["ocr_source"]["status"], keyed["ocr_source.item[0]"]["pct"])
    finally:
        await pool.close()


asyncio.run(main())
```

### The push transport (the SSE stream's primary path) {#the-push-transport-the-sse-streams-primary-leg}

Workflow progress is push-first. Every write fires `pg_notify` on the global
`taskq_wf_progress` channel (the schema travels in the payload), the same LISTEN/NOTIFY
machinery the approval feed uses. The knock wakes the stream's seq-cursor read, so frames
arrive at write latency rather than at the poll's round trip.

**The knock carries no payload.** It names the schema, run, node, and seq,
never the content. A `ProgressUpdated` from a NOTIFY therefore carries `pct=None` and
`message=None`; read the state or stream rows for values. The backfill path
(`source="backfill"`) has already paid the row read, so it carries the `pct` and
`message` it witnessed.

The row is the truth, so a consumer that misses every knock still converges:
`Last-Event-ID` replay covers the gap and the stream's 1 s poll stays as a fallback. A
missed knock (a transaction-pooling port silently breaking LISTEN, for example) costs one
poll interval, never correctness.

`taskq.workflows.ProgressListener` is the approval listener's sibling and inherits its
operational constraints: it connects directly (LISTEN is session-scoped), holds one pool
slot for the stream's life, must start after any fork, and bounds its run-scoped backfill
by the run's node count. Each open admin stream creates at most one listener when the
stream pool has safe headroom; otherwise the stream uses bounded polling without
holding a LISTEN connection.

```python no-exec - not executed: a long-running LISTEN listener, the structure the SSE route holds
from taskq.workflows import ProgressBackfilled, ProgressListener, ProgressUpdated

listener = ProgressListener(pool, schema, flow_id=flow_id)
async with listener:
    async for event in listener.updates():
        match event:
            case ProgressUpdated():
                # the pointer: flow_id, node_id, last_seq; read the
                # state/stream rows for the payload
                ...
            case ProgressBackfilled():
                # the reconcile snapshot: node -> last_seq as the rows see
                # them right now; drop cards it has moved past
                ...
```

**No window between connect and the first write.** The listener LISTENs first, then takes
its backfill snapshot. An emission written before the listener started is announced by
the backfill, and its queued knock is deduped against the snapshot's `last_seq`, so one
emission is one event.

**Fan-out to every subscriber.** Every subscriber gets its own bounded queue and sees every
event. On overflow a queue drops its oldest event: the writer never blocks, the newest
state survives, and a slow consumer degrades observability before correctness.

### Reading an older SSE vocabulary

Two older SSE vocabularies remain in service. Each is a pure mapping over the single
stream's rows rather than a converted copy, so no existing event is rewritten and no third
vocabulary can appear:

| Older vocabulary A | Rows read | Older vocabulary B |
|---|---|---|
| `{"type": "progress", "job": …, "pct": …, "note": …}` | `class='user'`, `kind='progress'` | `{"event": "update", "id": …, "percent": …, "detail": …}` |
| none | `class='auto'`, `kind='wf.node.started'` | `{"event": "lifecycle", "id": …, "phase": "started"}` |
| none | `class='auto'`, `kind='wf.node.terminal'` | `{"event": "lifecycle", "id": …, "phase": "done"}` |

## See also

- [Actors](actors.md#progress-reporting): `ctx.progress()` parameters
- [Workflows](workflows.md#progress-the-nodes-report): node progress emissions
- [API reference: web](../api-reference/web.md): router and event models
- [Admin UI](admin-ui.md): the embedded progress mount
