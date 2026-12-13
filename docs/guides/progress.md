# Progress & Streaming

TaskQ provides a real-time progress pipeline: actors emit structured updates via
`ctx.progress()`, a worker-side buffer coalesces and flushes state to Postgres, and a Redis
pub/sub bridge delivers events to subscribers immediately. Consumers can receive events
server-to-client via:

- **`JobHandle.progress_stream()`**: Python async iterator (worker or service process)
- **HTTP SSE endpoint**: browser or HTTP client via `GET /api/job/{job_id}/progress/stream`
  relative to wherever the router is mounted. Under `taskq ui serve` (the admin UI), the
  admin router mounts this progress router at `/jobs`, and the admin router itself mounts
  at `/admin`, so the effective path is `GET /admin/jobs/api/job/{job_id}/progress/stream`
  (and `/admin/jobs/api/job/{job_id}/state`). See [Mounting the router](#mounting-the-router).

!!! info "Redis is optional"
    When the `[redis]` extra is not installed or `TASKQ_REDIS_URL` is not set:

    - `ctx.progress()` still works: updates are coalesced and flushed to Postgres.
    - `JobHandle.progress_stream()` falls back to 500 ms Postgres polling (higher latency, same data).
    - `include_children=True` (root-tree streaming) is **not** available: a descendant set has no
      bounded poll fallback, so it raises `NotImplementedError`. See
      [Streaming a fan-out tree](#streaming-a-fan-out-tree).
    - The HTTP SSE endpoint returns HTTP 503 with `{"error": "redis_not_configured"}`.
    - `TaskQ.stream()` falls back to 500 ms Postgres polling of the job row (a transition is seen within half a second, no Redis required).

    Install Redis for immediate event delivery:

    ```bash
    pip install "taskq-py[redis]"
    ```

---

## Contents

1. [How progress works](#how-progress-works)
2. [Reporting progress from an actor](#reporting-progress-from-an-actor)
3. [Consuming progress in Python](#consuming-progress-in-python)
4. [HTTP SSE endpoint](#http-sse-endpoint)
5. [Mounting the router](#mounting-the-router)
6. [Per-job authorization (multi-tenant)](#per-job-authorization-multi-tenant)
7. [Browser client example](#browser-client-example)
8. [Poll-state fallback](#poll-state-fallback)
9. [Gotchas & best practices](#gotchas-best-practices)
10. [Configuration](#configuration)
11. [Workflow node progress](#workflow-node-progress)

---

## How progress works

1. The actor calls `await ctx.progress(step=…, percent=…)`.
2. The per-job in-memory buffer is updated synchronously (last-writer-wins per field) and `seq` is
   incremented.
3. A `kind="progress"` event is scheduled as a background task to publish to the Redis channel
   `taskq:{schema_tag}:progress:{job_id}` (`schema_tag = schema_channel_tag(schema)`).
   `ctx.progress()` returns as soon as the buffer is updated; does not wait for the publish to
   complete or even start. A job that belongs to a fan-out tree also publishes to its tree's
   channel, `taskq:{schema_tag}:tree:{root_job_id}`, in the same round trip, and the event carries
   the job's `parent_id` and `root_job_id`; a standalone job adds no tree publish, and its event
   carries neither field, so its wire format is unchanged.
4. A flush loop writes the latest coalesced state to the `jobs.progress_state` JSONB
   column and `jobs.progress_seq` counter. It parks while no buffer holds unflushed
   progress and is woken by the first `ctx.progress()` write, so an idle worker neither
   wakes on a timer nor pays a pool checkout; the coalesce interval still sets the
   delay before a wake-triggered flush and between ticks while dirty work remains.
5. At job completion or crash, the buffer is flushed one final time before the terminal status
   is written.

**The `seq` is the event stream's total order.** Every event on a job's stream carries a `seq`
strictly greater than every event before it, progress events and state-change events alike:
state-change events (the `running` transition at dispatch, retries, snoozes, and the terminal
exits `succeeded` / `failed` / `cancelled` / `abandoned` / interrupted releases) each consume
the next `seq` value rather than repeating the last progress event's. A consumer deduping or
resuming by `seq` alone (the `Last-Event-ID` discipline below) therefore sees every event
exactly once, and the terminal event always arrives strictly after the last progress event it
supersedes. The durable `jobs.progress_seq` carries the same total order: it ends at the
terminal event's consumed seq. The snapshot guarantee is scoped to events whose durable write
has landed: a reconnecting consumer resuming from the Postgres snapshot never rewinds past any
event whose write reached `jobs.progress_seq`. One window to know about: the `running`
transition consumes its seq in memory (and publishes it to Redis) but is deliberately not
durable on its own, so a job whose actor never calls `ctx.progress()` holds `progress_seq == 0`
until its terminal write, and a client that saw `running` and reconnects before the next flush
or the terminal finds the snapshot unchanged. The live stream is unaffected; only the
Postgres snapshot lags until the next durable write.

**The total order holds within a worker's lifetime, not across worker death.** The reclaim
sweep does not touch `jobs.progress_seq`, so if a worker dies mid-job the reclaimed job's next
attempt re-publishes `running` at a seq the wire has already carried (a terminal publish whose
`mark_*` write failed does the same when the job retries). Across worker death a seq-cursor
consumer can therefore see the same seq twice with different payloads; deduping by `seq` is
safe for events whose durable write landed, and the Postgres snapshot remains authoritative
across the gap. During a rolling deploy, workers still on the previous release emit
state-change events that repeat the head instead of consuming a new seq until they are
upgraded; a seq-cursor guard drops those as duplicates, which is the old, safe behaviour.

Redis publishes are coalesced: at most one publish per job is in flight at a time; a call racing
a running publish is latched onto the buffer and the running task re-publishes the latch when its
round trip lands, so the final publish always lands. **Postgres retains only the most recent
snapshot**, intermediate events are replaceable by a later seq, and clients reconnecting via
`Last-Event-ID` receive a catch-up snapshot from Postgres and then resume the live Redis stream.

**The Redis publish is fire-and-forget.** Because it runs as a background task, `ctx.progress()`
never blocks the calling actor code on the network; this holds even when an actor calls
`ctx.progress()` at high frequency in a tight loop. It is safe by design for the publish to
complete out of order relative to other in-flight publishes for the same job, or to be dropped
outright (e.g. on a transient Redis error): consumers of the SSE/pub-sub stream already discard
any event whose `seq` is not strictly greater than the last one they've seen, so an out-of-order
or missing event never corrupts displayed state. The Postgres-persisted `progress_state` /
`progress_seq` (flushed on the coalesce cadence described above) remains the durable
source of truth regardless of what happens on the Redis side. Failures publishing to Redis are
logged and recorded as a metric, never raised to the caller.

---

## Reporting progress from an actor

```python no-exec — not executed: fragment, names bound by an earlier fence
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

!!! note "Fast jobs coalesce — the stream is as dense as the flush interval"
    The transcode above sleeps between segments, so each call lands in its own
    flush window and the consumer sees one event per step. A **fast** actor that
    calls `ctx.progress()` once per item and finishes inside
    `TASKQ_PROGRESS_COALESCE_INTERVAL` (default 0.5 s) collapses to roughly one
    snapshot per flush: a 30-item loop can leave only the final
    `step=30 / percent=100` state on the row. That is the design — the durable
    row and every stream carry the *latest* state, not the event count — so
    push step counters, not per-item events, if you want a dense stream; do not
    read a thin stream on a sub-second job as progress reporting failing.

---

## Consuming progress in Python

Use `JobHandle.progress_stream()` to iterate events in a service or worker process:

```python no-exec — not executed: fragment, names bound by an earlier fence
handle = await client.enqueue(transcode_video, payload)

async for event in handle.progress_stream():
    if event.percent is not None:
        print(f"  {event.percent:.0f}%: {event.detail}")
    if event.terminal:
        print(f"finished: {event.status}")
        break
```

`progress_stream()` yields `ProgressEvent` objects and stops automatically when a
`terminal=True` event is received. The first event is the row as it stands when the
stream opens — the same contract `TaskQ.stream()` documents — so a consumer attaching
to an already-running job does not starve until the actor's next publish.

**Failure budget.** A blip shorter than the transport's failure budget is retried silently
(beyond a warning per failed poll) — on the Postgres poll transport that is every fetch, and
on the Redis path, the safety-net re-reads behind the subscription. If every fetch fails for
at least the budget, the stream ends by raising `StreamUnavailable` — the caller's `async for`
cannot wait forever on a database that is not coming back; the last failure is chained as
`__cause__`. See the [Exceptions API reference](../api-reference/exceptions.md).

### `ProgressEvent` fields

| Field | Type | Description |
|---|---|---|
| `kind` | `"progress" \| "state_change"` | Event class: `"progress"` is an incremental progress update, `"state_change"` a status transition or terminal exit. |
| `job_id` | `UUID` | Job this event belongs to. |
| `parent_id` | `UUID \| None` | The job's immediate parent when it was enqueued as a sub-job; `None` for a standalone job and for a job enqueued before parent linkage existed. |
| `root_job_id` | `UUID \| None` | Root ancestor of the fan-out tree this job belongs to; `None` for a standalone job, for a root job (it has no ancestor), and for a child whose root predates the lineage stamp. |
| `actor` | `str` | Actor name. |
| `ts` | `datetime` | Server-side timestamp. |
| `seq` | `int` | Strictly-monotone sequence number: the total order over the job's whole event stream, state-change events included. |
| `status` | `str` | Current job status at publish time. |
| `step` | `int \| None` | Step counter. |
| `percent` | `float \| None` | Completion percentage. |
| `detail` | `str \| None` | Human-readable status string. |
| `data` | `dict[str, object] \| None` | Custom structured data. |
| `terminal` | `bool` | `True` when job has reached a terminal state. |

**Transport.** When Redis is configured, events are delivered via Redis pub/sub with no
polling delay. Without Redis the method falls back to polling Postgres at 500 ms intervals.
`NotImplementedError` is raised against `InMemoryBackend`, and for `include_children=True`
without Redis.

`TaskQ.progress_stream(job_id, *, include_children=False)` reaches the same transport from the
client facade: same events, same opening snapshot, same failure budget, no `JobHandle` needed.

### Streaming a fan-out tree

A root job that fans out into sub-jobs via `ctx.jobs` - at any depth - can be watched as one stream
(workflow nodes have their own progress surface in [Workflow node progress](#workflow-node-progress)
and are outside sub-job tree streaming):

```python no-exec — not executed: fragment, names bound by an earlier fence
async for event in handle.progress_stream(include_children=True):
    print(event.job_id, event.root_job_id, event.status, event.percent)
    if event.terminal:
        print(f"{event.job_id} finished: {event.status}")
```

`TaskQ.progress_stream(job_id, include_children=True)` is the same stream from the client
facade. `job_id` is the tree's **root**; the stream carries the root's own events (from its
per-job channel) and every stamped descendant's (from the tree channel) over **one** Redis
subscription. On either entry point, both channels are subscribed before the stream reads
the root row it opens with, so an event published while the stream opens is queued rather
than lost. A missing root still raises `KeyError`, after that subscription has been released.

What a tree stream guarantees:

- **It ends when the stamped tree comes to rest, not when the root finishes.** Closing requires
  the root to be terminal *and* Postgres to report no live stamped descendant
  (`Backend.has_active_descendants`, an index-served existence read), so a root that finishes
  before its children keeps streaming. Once the root is terminal that check runs again on every
  poll timeout, so a terminal message Redis dropped still ends the stream within the timeout
  (30 s). Pre-stamp descendants (parent-linked rows without a canonical `root_job_id` marker,
  such as children enqueued by pre-upgrade workers during a rolling deploy) and workflow nodes
  are outside tree streaming; a stream opened on a legacy root with unstamped descendants can
  therefore complete before that work finishes.
- **Cross-root envelopes are dropped**, with a `progress-stream-foreign-event` warning: an
  envelope whose job id is neither the root's nor marked with the root as its ancestor belongs
  to another tree and is never delivered or tracked.
- **Duplicates are suppressed per job** on `(seq, status)`: a lower `seq` is stale and an equal
  `seq` with the same status is a repeat, while an equal `seq` with a *changed* status (a
  terminal write that did not advance the counter) is still delivered.
- **The tree is bounded at 4096 distinct jobs across the stream's lifetime.** The cap counts
  every distinct job ever seen while the stream is open (not just concurrent width), so both
  wide fan-outs and long sequential chains exceeding 4096 jobs fail closed with
  `ProgressTreeTooLargeError` rather than forgetting an earlier job id and re-delivering its
  later events as new. Split the workload into smaller independent roots if a tree can exceed it.
- **It must be opened on a tree root.** A sub-job's own descendants publish to the ROOT's tree
  channel, so `include_children=True` on a stamped sub-job raises `ValueError` naming its root
  rather than streaming that job alone and ending when it finished. A parent-linked row with no
  canonical `root_job_id` marker (a pre-stamp descendant) is likewise refused with `ValueError`
  because its tree root cannot be determined without guessing; parentless legacy roots remain
  accepted.
- **The stream needs Redis.** There is no Postgres poll fallback for a descendant set, so
  `include_children=True` raises `NotImplementedError` without a Redis client (and against
  `InMemoryBackend`). A root row that exists in neither `jobs` nor `jobs_archive` raises
  `KeyError`, as `TaskQ.stream()` does for a vanished job: the stream cannot prove a tree it
  cannot observe has come to rest.

Redis pub/sub is fire-and-forget, so a tree stream is a *latest-state* view, not a log: a
progress tick lost in flight is not replayed. The safety net re-reads the root row and the
liveness answer, which is what termination needs.

---

## HTTP SSE endpoint

The `taskq.web.progress` module provides a FastAPI router with two routes:

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/job/{job_id}/progress/stream` | Server-Sent Events stream |
| `GET` | `/api/job/{job_id}/state` | One-shot JSON poll |

### SSE stream

```
GET /api/job/{job_id}/progress/stream
```

**Query parameters:**

| Parameter | Type | Description |
|---|---|---|
| `last_event_id` | `int \| None` | Resume from this sequence number. Also read from the `Last-Event-ID` request header (WHATWG EventSource spec). Both sources get the same validation (see the `400` row below). Not accepted with `include_children=true`. |
| `include_children` | `bool` | `false` (default) streams the single job. `true` streams the whole fan-out tree rooted at `job_id` — see [Streaming a root tree over SSE](#streaming-a-root-tree-over-sse). |

**SSE event types:**

| `event` | `id` present | Description |
|---|---|---|
| `progress` | single job: yes (`seq`); tree: no | Incremental progress update. `data` is the job row's `progress_state` when the frame comes from Postgres (the opening frame, the single-job catch-up frame, or a tree reconciliation tick) and a JSON-serialised `ProgressEvent` on every live Redis frame (see [Frame payloads](#sse-stream)). |
| `terminal` | single job: yes (`seq`); tree: no | A job reached a terminal state. `data` follows the same row-snapshot-versus-live rule as `progress`. In single-job mode, close the connection after receiving this. In tree mode this frame marks one job finished; the tree closes on `done`. |
| `error` | no | Tree mode only: the stream is failing closed. `data` is `{"error": "tree_too_large", "limit": 4096}` when the tree exceeded the tracked-job bound. Close the connection. |
| `done` | no | Stream is closing (single job: terminal; tree: the tree is at rest). Close the connection. |
| `: keepalive` | n/a | SSE comment emitted every 15 s (configurable). No `event` field. |

**HTTP status codes:**

| Code | Meaning |
|---|---|
| `200` | Stream established. (If initial setup exceeds the effective heartbeat interval and the pre-frame authorization recheck fails after response headers are committed, the stream closes with an empty `200` body and no SSE frames; a reconnecting client is then refused at request entry.) |
| `400` | The resume cursor — the `Last-Event-ID` header or the `?last_event_id=` query parameter — is not a non-negative integer no greater than 2^31-1. The `400` names the rejected source. With `include_children=true`, *any* resume cursor is rejected (tree frames carry no id and the stream always opens on current state), a stamped descendant `job_id` is rejected naming its root, and a parent-linked row with no canonical `root_job_id` marker is rejected because its root cannot be determined. |
| `403` | Per-job authorization denied at request entry (`authorize_job` returned a non-`True` value). |
| `404` | Job not found (or `authorize_job` raised `HTTPException(status_code=404)` to hide job existence). |
| `429` | Concurrent SSE connection limit (`max_sse_connections`) reached. |
| `500` | Per-job authorization failed with an unexpected exception (including a host-raised `TimeoutError`). |
| `503` | PostgreSQL pool is unavailable (`{"detail": "postgres_unavailable"}` — for example, a deferred `resolve_pg_pool` returned `None` before handler entry, or pool acquisition timed out), per-job authorization timed out (after 5 s), or Redis is not configured/unavailable. `Retry-After: 2` header is set. |

**Frame payloads: row snapshots are `progress_state`, live frames are `ProgressEvent`.**
Every frame built directly from the job row carries the `jobs.progress_state` object itself
(`step`, `percent`, `detail`, `data`), with the row's `status` deciding `progress` versus
`terminal`. That covers the opening frame, the single-job `Last-Event-ID` catch-up frame, and
the tree stream's keepalive reconciliation frame (which may surface the root's terminal state
after a dropped pub/sub message). A row snapshot is not a `ProgressEvent`: it has no `kind`,
`job_id`, or `seq`, and its shape is the same as the `progress_state` field of
`GET /api/job/{job_id}/state`. Every live Redis frame is a JSON-serialised `ProgressEvent`
(`kind`, `job_id`, `seq`, `status`, `terminal`, ...); `done` and `error` are server-generated
control frames, not event payloads. In tree mode the opening frame is the root's snapshot, and
a `progress` / `terminal` frame without a `job_id` is always the root's row snapshot rather
than a descendant event. The Python `progress_stream()` transports synthesise a
`ProgressEvent` from that same row snapshot instead, so their first event and their live
events share one model.

**Reconnect semantics.** The browser's native `EventSource` sends `Last-Event-ID` on
reconnect automatically. The endpoint subscribes to Redis **before** querying Postgres so there
is no race window: if an event arrived between the disconnect and the reconnect it is caught by
the Redis subscription. A catch-up snapshot is emitted from Postgres when
`progress_seq > last_event_id`. The header wins over `?last_event_id=` when both are present:
the header is validated first and, if valid, the query parameter is never read. Both sources
get the same validation — a non-negative integer no greater than 2^31-1 — and a violation is
rejected with `400` naming the source, rather than read as "no cursor". The ceiling is wire
hygiene bounding the domain a hostile cursor can name, not the storage domain: the durable
`progress_seq` column is a bigint, and every id this stream issues sits far below it. (Before
this contract reached the query parameter, a negative `?last_event_id=` was silently clamped to
zero and answered with a full catch-up snapshot; it now gets the header's `400`.) Because
state-change events consume `seq`,
a consumer that reconnects after the last progress event still finds the row's `progress_seq`
one ahead (the terminal consumed it) and receives the terminal snapshot instead of hanging on a
stream nothing further is published to.

### Streaming a root tree over SSE

`GET /api/job/{job_id}/progress/stream?include_children=true` streams a stamped sub-job fan-out
tree (root, children, grandchildren, any depth) over **one** SSE connection - the same
Python-tree transport's root-tree mode, for browsers and HTTP clients (workflow nodes use
[Workflow node progress](#workflow-node-progress) and are outside sub-job tree streaming):

```js
const events = new EventSource(
  `/jobs/api/job/${rootJobId}/progress/stream?include_children=true`,
);
events.addEventListener("progress", (e) => render(JSON.parse(e.data)));
events.addEventListener("terminal", (e) => markFinished(JSON.parse(e.data)));
events.addEventListener("done", () => events.close());
```

What tree mode guarantees:

- **One slot, one subscription.** The stream subscribes to the root's per-job channel and the
tree channel every descendant publishes to on **one** Redis pubsub connection, before it reads
its opening snapshot, and holds a single SSE slot. `authorize_job` gates the request at entry
(and authorizing the root transitively authorizes its forgery-proof descendants), and the
ordinary session re-check and heartbeat-bounded per-job re-check continue mid-stream; a
revocation ends the stream.
- **It closes when the stamped tree comes to rest.** The first frame is the root row as it
stands. The stream then emits root and stamped descendant `progress` and `terminal` frames and
closes with `event: done` only once the root is terminal **and** PostgreSQL reports no live
stamped descendant (the same `has_active_descendants` read the Python client uses). A root that
finishes before its children keeps streaming. When the root is already terminal at connect the
stream either closes immediately (nothing live) or waits for the descendants. Every keepalive
tick re-reads the root row and, once the root is terminal, checks the liveness answer, so a
terminal message Redis dropped still ends the stream within one keepalive interval. A tick that
finds state the channel did not deliver emits the root's row snapshot (the `progress_state`
payload with no `job_id`; see [Frame payloads](#sse-stream)). Pre-stamp descendants
(parent-linked rows without a canonical `root_job_id` marker) and workflow nodes are outside
tree streaming, so a legacy root with unstamped descendants can emit `done` before that work
finishes.
- **No resume cursor.** Tree frames carry no `id:`, and a request presenting `Last-Event-ID` or
`?last_event_id=` is answered `400` before a slot or subscription is taken. A browser
`EventSource` therefore reconnects on a clean latest-state snapshot rather than looping on a
cursor this stream cannot honour. The SSE frame stream is a latest-state view, not a replayable
log: a progress tick lost in flight is not re-sent.
- **Cross-root and malformed envelopes are dropped**, the cross-root ones counted on the
  bridge's `taskq.sse.malformed_messages` counter (the Python transport logs a
  `progress-stream-foreign-event` warning instead). Duplicates are suppressed per job on
  `(seq, status)`, so a terminal transition that did not advance `seq` is still delivered.
- **The tree is bounded at 4096 distinct jobs across the stream's lifetime.** The cap counts
every distinct job ever seen while the stream is open (not just concurrent width): past the
bound the stream emits `event: error` with `data: {"error": "tree_too_large", "limit": 4096}`
(no `id:`) and closes, releasing the slot and both subscriptions; it never silently forgets a
job id. Split the workload into smaller independent roots if a tree can exceed the bound.
- **It must be opened on a tree root.** A descendant's events are published to the ROOT's tree
channel, so `?include_children=true` on a stamped sub-job is answered `400` naming the root,
and on a parent-linked legacy row without a canonical `root_job_id` marker is answered `400`
because its root cannot be determined; parentless legacy roots remain accepted.

If PostgreSQL cannot answer the reconciliation read, the stream closes without `event: done`
(fail closed, never a stream that keeps a slot and a subscription alive on a tree it cannot
prove is at rest); the browser reconnects and gets a fresh snapshot.

---

## Mounting the router

```python no-exec — not executed: fragment, names bound by an earlier fence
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

**The pool-unavailable refusal is public.** When no PostgreSQL pool is bound, or the
embedded admin's `TaskQ` client is closed, the router raises
`AdminPoolUnavailableError` and translates it to `503 {"detail": "postgres_unavailable"}`
with `Retry-After: 2`. The admin mount's nested progress routes read the admin's live
primary pool, which is a `pg_pool=` override when the host supplied one beside `client=`
(so it must be read-write on the same database and schema). The class is exported from
`taskq.web.progress` (and
`taskq.web.admin`, which names the same object), so a host can catch it in its own
`resolve_pg_pool` resolver or register a baseline 503 exception handler for it at app
factory time:

```python no-exec - fragment: app and the handler body belong to the host
from fastapi import Request, Response

from taskq.web.progress import AdminPoolUnavailableError


@app.exception_handler(AdminPoolUnavailableError)
async def pool_unavailable(
    request: Request, exc: AdminPoolUnavailableError
) -> Response: ...  # the host's own 503 shape: metrics, a status page, Retry-After
```

This router translates the refusal to the 503 envelope itself, so the handler is the
safety net, not the answer. When the admin UI embeds this router, its
`setup_admin_state()` wraps the host's handler while the wiring is active (the branded
`503 postgres_unavailable` page answers inside the mount) and `teardown_admin_state()`
restores it at shutdown (see [Error pages](admin-ui.md#error-pages)).

**Fail-closed outside dev.** The `auth_dependency=None` default is not usable
in a non-dev environment: `create_router()` raises `RuntimeError` when the
resolved settings' environment is anything other than `dev` or `development`
(the same fail-closed gate as the admin UI; see
[admin-ui.md](admin-ui.md#fail-closed-by-default)). The gate reads the
**resolved settings** — an injected `settings=` instance when one is supplied
(see [Programmatic settings](#programmatic-settings)), the environment cascade
otherwise — so a host that injects a non-dev settings object fails closed even
when a conflicting `TASKQ_ENVIRONMENT=dev` sits in the process environment.
Opt out only when an authenticating ingress covers the mount point:

```sh
export TASKQ_PROGRESS_REQUIRE_AUTH=false
# WARNING log: progress-router-no-auth: but the router is created
```

Serving without auth in *any* environment (dev included) logs the
`progress-router-no-auth` warning: each anonymous stream holds a Redis pubsub
subscription and an asyncio task for as long as the client stays connected.

**Under `taskq ui serve` / the admin UI.** `create_router()` in `taskq.web.admin` mounts this
same progress router internally at `/jobs`, and the admin router is itself mounted at `/admin`
by `taskq ui serve` (see [Admin UI](admin-ui.md)). The
resulting paths are `GET /admin/jobs/api/job/{job_id}/progress/stream` and
`GET /admin/jobs/api/job/{job_id}/state`, not the bare `/api/job/...` or `/jobs/api/job/...`
paths shown above, which only apply when you mount `taskq.web.progress.create_router()`
yourself at a different prefix. Without Redis configured, the stream endpoint returns
`503 {"error": "redis_not_configured"}` while the `/state` poll endpoint still works.

### Serving from a live `TaskQ` client

An app that already holds a `TaskQ` client can pass it instead of wiring the pool, the Redis
client, the readiness check, and the schema by hand:

```python no-exec - fragment: tq, app, and auth_dependency belong to the host
progress_router = create_router(
    client=tq,  # the taskq.TaskQ instance this app already owns
    auth_dependency=require_authenticated_user,  # still required outside dev
)

app.include_router(progress_router, prefix="/jobs")
```

The client is the single owner of its pool, its Redis client, and its schema, so `client=` is
mutually exclusive with all six resource parameters: `pg_pool`, `redis_client`,
`resolve_pg_pool`, `resolve_redis_client`, `pool_readiness`, and `resolve_schema`. Passing any
of them alongside `client=` raises `ValueError` at construction and names every conflicting
argument. An explicit `None` is the omitted value, so forwarding an optional setting is fine.
`auth_dependency`, `authorize_job`, `session_verifier`, `sse_heartbeat_interval`,
`max_sse_connections`, `include_in_schema`, and `route_class` compose freely with it.

Construction reads only `client.schema`, so the router may be built before `await tq.open()`.
An explicit `schema` that matches the client's is accepted as confirmation; a different one
raises `ValueError`. While the client is not open, both routes answer
`503 {"detail": "postgres_unavailable"}` with `Retry-After: 2`, and an active stream ends
without `event: done` so its browser reconnects. An open client without Redis still serves
`/state` and answers the stream with `503 {"error": "redis_not_configured"}`. Reopening a
client that supports reopening restores both without re-wiring the router. A client that
delegates credential-provider teardown serves one lifecycle instead; replace that client and
its router rather than calling `open()` after `close()`. The router never closes the client or
anything the client owns.

### What follows a credential rotation

`TaskQ.reload_credentials()` swaps the client's PostgreSQL pool and Redis client in place. An
active stream follows both:

- The live Redis client is re-read before every broker read. When it is a different client, the
  retired subscription is closed without `UNSUBSCRIBE` (redis-py's unsubscribe would dial the
  pool the owner just retired) and the replacement is subscribed, preserving the stream's dedup
  cursor, authorization, and SSE slot.
- In tree mode (`include_children=true`) the live PostgreSQL pool is re-read before every
  reconciliation read and every descendant liveness read. A rotation that lands between the
  root read and the liveness read is followed by the next read rather than surfacing as a
  closed-pool error.

A host resolver is re-invoked mid-stream only when its own shape permits it: zero parameters,
or exactly one `request: Request` parameter with no default and no `Annotated` metadata, sync
or async. That is the boundary between FastAPI's request-entry dependency injection and the
direct live resolver an already-open stream calls. A resolver with a nested `Depends`, a yield
body, an injected header, or extra parameters is never re-invoked after the response starts:
the stream keeps the handle its request resolved, logs
`progress-stream-resolver-not-reinvocable` once per router per resource kind, and ends at its
next broker or database error so the browser reconnects onto the live resource. An
`app.dependency_overrides` entry is honoured, and the override itself participates in the
shape check.

The Redis publish is fire-and-forget, so a publish that lands while a stream is resubscribing
is not replayed to that stream. A single-job stream simply shows the next published event, and
a dropped terminal publish leaves that stream open until the browser disconnects, while
`/state` still returns the durable terminal row. Tree mode narrows the gap because its
heartbeat reconciliation re-reads the root row and the descendant liveness from PostgreSQL.

### `create_router()` parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pg_pool` | `asyncpg.Pool \| None` | `None` | Connection pool for snapshot reads. May be omitted when `resolve_pg_pool` or `client` supplies the live pool per request; one of the three is required (`ValueError` otherwise). Rejected alongside `client=`. |
| `redis_client` | `redis.asyncio.Redis \| None` | `None` | Redis client. Pass `None` to disable streaming (SSE returns 503). Rejected alongside `client=`, which supplies its own live handle. |
| `schema` | `str \| None` | `None` (the client's schema when `client=` is given, otherwise the resolved settings' `schema_name`, `"taskq"` unless configured) | PostgreSQL schema; must match the backend. When omitted, inherited from `client=` or derived from the resolved settings' `schema_name`, so a host that supplies either does not repeat the schema here. An explicit value that disagrees with the client's raises `ValueError`. `resolve_schema`, when given, remains the per-request runtime authority. |
| `settings` | `TaskQSettings \| Mapping[str, str \| None] \| None` | `None` | Where the router's settings come from: a loaded `TaskQSettings` (used as given, zero `os.environ`/`.env` reads), a mapping of settings field names to raw values (resolved through `load_with_overrides`, so unknown field names raise `ValueError` and unnamed fields keep their ambient values), or `None` (default) for the environment/`.env` cascade. Drives the schema default, fail-closed auth gate, pool-checkout timeout, and SSE connection cap. See [Programmatic settings](#programmatic-settings). |
| `client` | `TaskQ \| None` | `None` | A `TaskQ` client the router should serve from. It supplies the live pool, the live Redis client, the per-keepalive readiness check, and the schema, so it cannot be combined with `pg_pool`, `redis_client`, `resolve_pg_pool`, `resolve_redis_client`, `pool_readiness`, or `resolve_schema` (`ValueError` naming every conflict). Construction reads only `client.schema`, so the router may be built before `await client.open()`. A closed or never-opened client answers `503 postgres_unavailable` until the host reopens a client that supports reopening. See [Serving from a live `TaskQ` client](#serving-from-a-live-taskq-client). |
| `auth_dependency` | `Callable \| None` | `None` | FastAPI `Depends`-compatible callable applied to all routes. Outside dev (the resolved settings' environment is not `dev`/`development`) the factory raises `RuntimeError` when omitted: the default is not usable in non-dev unless `progress_require_auth` is false on the resolved settings (`TASKQ_PROGRESS_REQUIRE_AUTH=false` through the environment or an injected instance) — only for mounts behind an authenticating ingress. Serving without auth always logs a `progress-router-no-auth` warning. |
| `authorize_job` | `JobAuthorizer \| None` | `None` | Optional async per-job authorization hook (`Callable[[Request, UUID], Coroutine[Any, Any, bool]]`) for multi-tenant deployments. Validated at `create_router()` time: must be an `async def` callable (`async def` function, bound async method, `functools.partial` wrapping one, or callable object with `async def __call__`); non-callables and synchronous callables raise `TypeError`. Runs at handler entry on both endpoints (after FastAPI dependency resolution) before checking Redis availability, acquiring SSE slots, subscribing to Redis, or querying Postgres, and re-runs on live SSE streams on a heartbeat-bounded cadence. Does not replace or bypass `auth_dependency`. See [Per-job authorization (multi-tenant)](#per-job-authorization-multi-tenant). |
| `session_verifier` | `Callable[[Request], Awaitable[bool]] \| None` | `None` | Async re-check for long-lived streams: invoked before every streamed event and at every keepalive tick, a `False` (or raising) result ends the stream, so a session revoked mid-stream stops receiving frames within one keepalive interval, capped at 60 s. When omitted, the router derives it from the `session_verifier` attribute taskq's `create_auth_dependency`/`token_auth` attach to the callable they return; a custom `auth_dependency` without that attribute logs a `progress-stream-no-session-verifier` warning and streams authenticate once, at subscribe only. |
| `sse_heartbeat_interval` | `timedelta` | `timedelta(seconds=15)` | Interval for keepalive SSE comments. The keepalive tick is also the session and per-job authorization re-check cadence, so the effective interval is capped at 60 s: a revoked session or tenant grant ends a quiet stream within at most 60 s, whatever this is set to. |
| `max_sse_connections` | `int \| None` | `None` (the resolved settings' `progress_max_sse_connections`, default 50) | Maximum concurrent progress streams this mounted router will serve; further connections get HTTP 429. Each router owns a separate budget, so mounts never consume one another's permits. Each stream holds a Redis pubsub subscription and an asyncio task for as long as the client stays connected. See [admin-ui.md: SSE connection limits](admin-ui.md#sse-connection-limits). |
| `resolve_pg_pool` | `Callable[..., asyncpg.Pool \| Awaitable[asyncpg.Pool \| None] \| None] \| None` | `None` | Per-request resolver for the pool, used instead of `pg_pool` when given. A host whose pool is replaced while it runs (`taskq ui serve` rebuilds it on a credential rotation) resolves the live one per request. A FastAPI dependency: it may declare zero parameters or `request: Request`, sync or `async`. A resolver that reports no pool (`None`, or `AdminPoolUnavailableError` for a closed `TaskQ` client, a public export of both `taskq.web.progress` and `taskq.web.admin`) answers `503 {"detail": "postgres_unavailable"}` with `Retry-After: 2`. Rejected alongside `client=`, and an already-open stream re-invokes it only when its shape allows the mid-stream call described under [What follows a credential rotation](#what-follows-a-credential-rotation). |
| `pool_readiness` | `Callable[[Request], bool] \| None` | `None` | Optional cheap, synchronous liveness check for an already-started stream. The embedded admin checks its live primary pool so closing its client ends the Redis-backed stream at the next keepalive. Rejected alongside `client=`, whose lifecycle is the readiness check. |
| `resolve_schema` | `Callable[[Request], str] \| None` | `None` | Per-request schema resolver. The embedded admin uses it so replacing the mounted bundle also moves nested progress reads onto the replacement's schema. A FastAPI dependency: it may declare `request: Request`. Rejected alongside `client=`. |
| `resolve_redis_client` | `Callable[..., Any] \| None` | `None` | Per-request resolver for the Redis client, used instead of `redis_client` when given, following the same credential-rotation pattern as `resolve_pg_pool`. A FastAPI dependency: it may declare zero parameters or `request: Request`, sync or `async`, and an already-open stream re-invokes it under the same shape rules as `resolve_pg_pool`. Rejected alongside `client=`. |
| `include_in_schema` | `bool` | `False` | Whether this router's routes appear in the host app's OpenAPI schema. Streaming endpoints make poor codegen targets (the SSE wire shape is not expressible as a JSON schema), so the routes stay out unless a host explicitly opts in. |
| `route_class` | `type[HeadForGetRoute]` | `HeadForGetRoute` | The `APIRoute` subclass every route is built with. The admin bundle passes its own subclass so an admin progress request renders the admin's error surfaces ahead of a host exception handler; leave the default when mounting the router yourself. |

### Programmatic settings

A host that must not configure itself through process-global environment
variables — or that mounts several progress routers with distinct settings in
one process — passes the configuration programmatically:

```python no-exec — not executed: fragment, names bound by an earlier fence
progress_router = create_router(
    pg_pool,
    redis_client,
    auth_dependency=require_authenticated_user,  # still required outside dev
    settings=host_settings,  # a loaded TaskQSettings, or a field mapping
)
```

A loaded `TaskQSettings` is used as given — zero `os.environ` or `.env` reads
— so the schema default, fail-closed auth gate, pool-checkout timeout, and
SSE connection cap come from the injected instance, in isolation from whatever
the ambient `TASKQ_*` variables say (an instance that never ran a load raises
`ValueError`). A `Mapping[str, str | None]` of settings field names to raw
values is resolved through `TaskQSettings.load_with_overrides(...)`: unnamed
fields keep their ambient values, unknown field names raise `ValueError`.
`schema=` (and the per-request `resolve_schema`) still outrank the settings'
`schema_name` when supplied. See
[admin-ui.md: Programmatic settings injection](admin-ui.md#programmatic-settings-injection)
for the admin router's identical surface and its nested propagation.

---

## Per-job authorization (multi-tenant)

`auth_dependency` proves *who* is calling; `authorize_job` proves whether that caller may read a
specific `job_id`. Multi-tenant applications that expose the progress router to non-admin users
should pass both: `auth_dependency` to authenticate requests (still required outside dev) and
`authorize_job` to enforce tenant/resource ownership against your application's own ownership
tables.

`create_router()` validates `authorize_job` eagerly at startup: it must be an `async def` callable
(a coroutine function, a bound async method, a `functools.partial` wrapping one, or a callable
object whose `__call__` is `async def`). Passing a non-callable or a plain synchronous callable
raises `TypeError` immediately instead of blocking the event loop or failing at request time.

In the example below, `app_pool` is the host application's own database pool holding your
application's ownership tables (distinct from TaskQ's `pg_pool`).

```python no-exec — not executed: fragment, names bound by an earlier fence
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

**Choosing between `403` (default) and `404` (anti-enumeration):**

- **Default (`return False` → `403 Forbidden`):** returning `False` produces
  `HTTP 403` (`{"detail": "job not authorized"}`). Because `authorize_job` runs before TaskQ queries
  PostgreSQL, an ownership query like the one above returns `False` identically for both unknown
  job IDs and foreign-tenant job IDs — so returning `403` for both does not leak job existence on
  its own.
- **Hide existence behind `404 Not Found` (`raise HTTPException(404)`):** if your API contract
  prefers `404` for unauthorized resources so missing and unauthorized jobs share one status code,
  raise `HTTPException(status_code=404, detail="job not found")` inside `authorize_job` whenever
  `not allowed`. TaskQ propagates host-raised `HTTPException` instances (both FastAPI and
  Starlette) unchanged (status code, detail, and headers). Avoid mixing the two (for example,
  returning `404` for unknown IDs and `False` / `403` for foreign IDs), which would reintroduce an
  existence oracle.

### Request-time ordering

Both `GET /api/job/{job_id}/progress/stream` and `GET /api/job/{job_id}/state` execute in two
distinct phases:

1. **FastAPI dependency resolution (before handler entry):** FastAPI resolves `auth_dependency`,
   `resolve_pg_pool`, `resolve_redis_client` (stream endpoint only), and `resolve_schema` before
   calling either route handler body. When a deferred `resolve_pg_pool` returns `None` (or raises
   `AdminPoolUnavailableError`, the pool-unavailable refusal exported publicly from both
   `taskq.web.progress` and `taskq.web.admin`), the dependency fails safely with
   `503 {"detail": "postgres_unavailable"}` and `Retry-After: 2` **before** `authorize_job` runs,
   without exposing job data.
2. **Handler-body authorization and resource acquisition:** once FastAPI dependencies succeed,
   TaskQ invokes `await authorize_job(request, job_id)` at the start of the handler **before** any
   handler-body resource acquisition or job data access:

   - **SSE stream (`/progress/stream`):** runs before the `redis_client is None` 503 check, before
     `Last-Event-ID` / `?last_event_id=` cursor parsing (including the tree-mode `400` for any
     cursor at all), before SSE connection slot acquisition (so repeated denials cannot exhaust
     the SSE cap or trigger 429), before `redis_client.pubsub()` / `subscribe()`, and before any
     PostgreSQL connection checkout or query.
   - **Poll-state (`/state`):** runs before any PostgreSQL connection checkout or query and before
     `If-None-Match` / `304 Not Modified` evaluation (so unauthorized callers cannot probe
     `progress_seq` ETags).

### Fail-closed error contract

Each invocation is bounded by a 5-second timeout and fails closed:

| Authorizer outcome | HTTP response / behaviour |
|---|---|
| `result is True` | Authorized; request proceeds and records the monotonic authorization timestamp. |
| Any other return value (`False`, `None`, `1`, `"yes"`, etc.) | `403 Forbidden` with `{"detail": "job not authorized"}`. |
| Raises `HTTPException` (FastAPI or Starlette) | Propagated unchanged (for example, raise `HTTPException(status_code=404, detail="job not found")` to match missing-job responses). |
| Exceeds TaskQ's 5 s timeout bound | Logs low-cardinality `progress-job-authorization-timeout` (`job_id`, `endpoint`, `timeout_seconds`); returns `503 Service Unavailable` with `{"detail": "job authorization unavailable"}` and `Retry-After: 2`. |
| Raises any other `Exception` (including a host-raised `TimeoutError`) | Logs `progress-job-authorization-failed` (`job_id`, `endpoint`, `error_type`, plus scrubbed `exception.*` fields via `exc_info` — never request headers, cookies, tokens, or unredacted credentials); returns `500 Internal Server Error` with `{"detail": "job authorization failed"}` without exposing exception text. |
| `asyncio.CancelledError` / other `BaseException` | Propagated unchanged. |

### Heartbeat-bounded mid-stream rechecks

`session_verifier` validates that a user's session is still alive, not that their tenant membership
or resource grant still covers the job. When `authorize_job` is configured, live SSE streams
re-invoke it on a heartbeat-bounded cadence:

- **Cadence & DB load:** a stream re-checks `authorize_job` only when at least
  `effective_heartbeat_secs` (your `sse_heartbeat_interval`, capped at 60 s) has elapsed since the
  last successful check — before yielding the initial snapshot (if setup/subscribe/PG read took
  longer than the interval) and before yielding any keepalive or live progress/terminal event.
  High-frequency progress bursts within a single window issue **zero** extra authorizer calls, so
  host database load stays bounded to roughly **1 call per `effective_heartbeat_secs` per open
  stream** regardless of event publish rate.
- **Revocation bound:** the worst-case time between revoking a principal's job access and closing
  an already-open SSE stream is `effective_heartbeat_secs` (capped at 60 s) plus any in-flight
  bounded broker read, session check, or authorization wait (at most 5 s).
- **Clean teardown:** on mid-stream revocation, timeout, `HTTPException`, non-`True` return, or
  unexpected exception, the generator returns immediately **without** emitting `event: done` and
  its `finally` block deterministically unsubscribes/closes Redis pub/sub and releases the SSE
  connection slot. If initial setup (Redis subscribe and PostgreSQL snapshot) itself exceeds
  `effective_heartbeat_secs` and the pre-frame recheck denies or fails after response headers are
  committed, the response closes with an empty `200` body and no frames (logged with
  `stream_phase="initial"`). In both cases, a browser `EventSource` that reconnects is refused at
  request entry.

Mid-stream recheck failures emit low-cardinality structured log events (never exposing exception
text or secrets on the SSE wire):

| Event | Level | Key fields | Meaning |
|---|---|---|---|
| `sse-job-authorization-revoked` | `WARNING` | `job_id`, `channel`, `stream_phase` | `authorize_job` returned `False` or any non-`True` value. |
| `sse-job-authorization-http-error` | `WARNING` | `job_id`, `channel`, `stream_phase`, `status_code` | `authorize_job` raised `HTTPException` (preserves `status_code` so `403`/`404` denials stay distinguishable from `503` outages; `detail` is not logged). |
| `sse-job-authorization-timeout` | `WARNING` | `job_id`, `channel`, `stream_phase`, `timeout_seconds` | `authorize_job` exceeded TaskQ's 5 s bound. |
| `sse-job-authorization-failed` | `ERROR` | `job_id`, `channel`, `stream_phase`, `error_type`, scrubbed `exception.*` | `authorize_job` raised an unexpected `Exception`, including a host-raised `TimeoutError`. |

---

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
  console.log("job finished:", event.status);
  es.close();
});

es.addEventListener("done", () => es.close());

es.onerror = (err) => {
  // EventSource reconnects automatically on transient errors.
  // The server uses Last-Event-ID to resume from where streaming left off.
  console.warn("SSE connection error, reconnecting…", err);
};
```

The browser's `EventSource` API handles reconnection automatically and sends `Last-Event-ID`
on each reconnect so no progress events are lost.

---

## Poll-state fallback

For environments where SSE is not available (e.g. HTTP/1.1 proxies that buffer responses,
or clients that do not support `EventSource`), the poll-state endpoint returns the current
snapshot as JSON:

```
GET /api/job/{job_id}/state
```

Response body:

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

Poll this endpoint at whatever interval suits your UI. Use `progress_seq` to detect staleness
between polls.

---

## Gotchas & best practices

!!! note "The Redis publish is fire-and-forget"
    `ctx.progress()` never blocks on the network, even under a tight loop calling it many times
    per second. The trade-off is that individual Redis publishes may arrive out of order or be
    dropped. This is safe: SSE/pub-sub consumers discard any event whose `seq` does not exceed
    the last one seen, and the coalesced Postgres `progress_state`/`progress_seq`
    is always the durable source of truth: a dropped Redis publish never loses progress data,
    it only delays a subscriber's view of it until the next successful publish or the next poll.

- **`seq` is a total order; state-change events consume it.** Every state-change event (the
  dispatch `running` transition, retries, snoozes, and every terminal or interrupted exit)
  advances the same counter a progress event does, so deduping by `seq` alone is correct for
  events whose durable write landed. Two windows put duplicate seqs back on the wire: a worker
  dying mid-job re-publishes `running` (or a terminal) at a seq already carried, and a rolling
  deploy's not-yet-upgraded workers emit the old repeated-head state-change events until they
  are upgraded. Both produce duplicates a seq-cursor guard already drops; the Postgres
  snapshot stays authoritative across the gap. Consumers written against the older
  progress-only contract, where a
  state-change event repeated the last progress event's `seq` and a seq-cursor guard dropped
  it, need no change beyond removing any special-case handling that assumed the repeats: the
  extra, correctly-ordered seq values they now see are ordinary events.

- **Redis is optional, not required.** Without `TASKQ_REDIS_URL` configured (or the `[redis]`
  extra installed), `ctx.progress()` still coalesces and flushes to Postgres exactly as
  described above; only the Redis publish step is skipped. `JobHandle.progress_stream()`
  transparently falls back to 500 ms Postgres polling, and the HTTP SSE endpoint returns
  `503 {"error": "redis_not_configured"}` (the poll-state endpoint still works).
  `include_children=True` is the exception: a fan-out tree has no bounded poll fallback and
  raises `NotImplementedError` without Redis.
- **A tree stream is bounded at 4096 distinct jobs.** See
  [Streaming a fan-out tree](#streaming-a-fan-out-tree): past the bound the stream raises
  `ProgressTreeTooLargeError` instead of silently forgetting an earlier job.
- **`InMemoryBackend` does not support streaming.** `progress_stream()` raises
  `NotImplementedError` when the client is constructed against `InMemoryBackend` (used in unit
  tests). Use the Postgres-backed test fixtures if a test needs to exercise progress streaming
  end to end.
- **High-frequency progress in tight loops is fine.** Because the Redis publish never blocks the
  actor and the coalesce buffer collapses intermediate values, calling `ctx.progress()` on every
  iteration of a hot loop is safe; only the coalesce interval (`TASKQ_PROGRESS_COALESCE_INTERVAL`)
  bounds how much Postgres write traffic this generates, and each superseding call is latched so
  the latest state is what publishes.

---

## Configuration

| Environment variable | Default | Description |
|---|---|---|
| `TASKQ_REDIS_URL` | `None` | Redis connection URL. Required for real-time progress delivery. |
| `TASKQ_PROGRESS_DATA_MAX_BYTES` | `16384` (16 KiB) | Maximum serialised size of the `data` dict passed to `ctx.progress()`. Range: 1 KiB to 1 MiB. Exceeding this raises `ProgressTooLarge`. Snapshot-style publishers — actors that send the full document as `data` on every tick — must size the cap at or above their payload bound: `data` only grows, so once one snapshot exceeds the cap every later snapshot raises too, and the durable row freezes at the last accepted state until the job reaches a terminal status. |
| `TASKQ_PROGRESS_COALESCE_INTERVAL` | `0.5` | Coalesce window waited before a wake-triggered flush and between ticks while dirty buffers remain. Batch caps and transient failures can delay an individual buffer beyond one window. Minimum: 0.1 s. |
| `TASKQ_PROGRESS_PUBLISH_GLOBAL` | `true` | When `true`, every event is also published to a schema-wide fanout channel in addition to the per-job channel. Disable in high-throughput deployments without a global subscriber. |

Install the `redis` extra to enable real-time delivery:

```
uv add "taskq-py[redis]"
```

Without the `redis` extra:
- `ctx.progress()` still coalesces and flushes to Postgres but does **not** publish to Redis.
- `JobHandle.progress_stream()` falls back to 500 ms Postgres polling.
- The HTTP SSE endpoint returns HTTP 503.

---

## Workflow node progress

Actor progress (above) reports on a job. A workflow node reports on itself: each node calls
`await ctx.progress(pct, message, data)`, and the run's progress surface reads those
emissions back. The emission op's own contract — `pct` bounded to 0..100, `message`
chars-capped, `data` bounded JSON with a truncation marker, and a best-effort flush that
never blocks the node — is documented in
[Progress: the nodes report](workflows.md#progress-the-nodes-report). This section covers
where the emissions are stored and how to read them back.

### The two channels

Node progress is persisted in two channels with different jobs. Both are bounded by
construction.

| Channel | Table | Shape | Bound |
|---|---|---|---|
| State | `wf_node_progress` | one row per `(node_id, channel)`, upserted latest-wins, plus `occurrences` (emissions coalesced into the row) and `dropped` (stream rows evicted for the node) | nodes × channels — constant at any emission rate |
| Stream | `wf_node_stream` | append-only rows in a per-node ring, drop-oldest, with the dropped count recorded on the node's state row | the ring bound (64 rows per node); the retention sweep's prune is the backstop |

- **The state channel** answers "where is this node now". It keeps no history, so it can
  never grow with the emission rate — a superseded value is overwritten.
- **The stream channel** answers "what did it report along the way". `seq` is a single
  cursor space for both writers: the body's emissions (`class='user'`) and the engine's
  node-started / node-terminal events (`class='auto'`) interleave in one sequence, so one
  cursor replays both. `seq` is a position, not an identity.
- "What did this node report at 14:32?" is answerable only from the stream channel, and
  only where the author streamed it.

Both read faces are views over these rows: the admin UI's
`GET /api/flow/{flow_id}/progress/stream` SSE endpoint — the seq-cursor replay, with a named
partial mode when the ring has pruned past a reconnecting cursor (see
[The push transport](#the-push-transport-the-sse-streams-primary-leg)) — and
`taskq.workflows.run_display` for your own UI. A map (or typed route) that declared an
`aggregate=` fn reads its results with `taskq.workflows.read_map_aggregate` instead:
the declared fn evaluated over the children's decoded result rows, answering as
`AggregateRead` (`parent_id` is the map/route source row's id).

Progress is **advisory**: the node's status always comes from the run's ledger. A node that
reported 99% and then failed renders as **failed**, with `pct=99` inside — never as
99%-running.

### The display and the keyed view

`run_display(pool, wsql, flow_id)` returns a dict keyed by node UUID. Each entry carries the
node's ledger identity (`step_key`, `map_index`), its status, and its latest `pct` and
`message`. `wsql` is the runner's statement bag (`runner.wsql`). The uuid keying is what the
run explorer's fold consumes.

`keyed_display(display)` re-keys the same dict by node name — the shape a consumer renders,
with no separate ledger join and no second model: the values are the very entry dicts the
uuid view holds.

The display face does not evaluate a declared `aggregate=` fn; that is
`read_map_aggregate(pool, wsql, flow_id, parent_id)`'s own read (the map's or route's
`aggregate=` fn over the children's decoded result rows, answering as `AggregateRead`,
from `taskq.workflows`). Both faces are views over the same rows: the display renders
per-node progress, the aggregate read answers the map's combined question.

Two rules govern the keys:

- **A map's children share the source's `step_key`** (`<source>.item`), so the keyed view
  appends the child's `map_index`: `ocr_source.item[3]`. Keying the children bare would
  collapse the siblings last-wins; the keyed view never does.
- **An entry the ledger has not named yet is omitted**, never invented — it is still present
  in the uuid view, and it appears under its name as soon as the ledger row lands.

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


async def ocr_item(ctx: StepContext, value: int) -> dict:
    await ctx.progress(((value + 1) * 100) // 3, f"ocr {value}")
    return {"page": value}


app = WorkflowApp()


@app.workflow("progress_identity_demo")
def demo() -> Promise[object]:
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
        # keyed["ocr_source"]["status"] == "succeeded" — the node by name;
        # the map's children render as "ocr_source.item[0]", "ocr_source.item[1]", ...
        print(sorted(keyed))
        print(keyed["ocr_source"]["status"], keyed["ocr_source.item[0]"]["pct"])
    finally:
        await pool.close()


asyncio.run(main())
```

### The push transport (the SSE stream's primary leg)

The workflow progress stream is push-first. Every write fires `pg_notify` on the global
`taskq_wf_progress` channel (the schema travels in the payload) — the same LISTEN/NOTIFY
machinery the HITL approval feed uses. The knock wakes the stream's seq-cursor read, so
frames arrive at write latency rather than at the poll's round trip.

**The knock is a pointer, not the payload.** It names the schema, the run, the node, and the
seq — never the progress content. A `ProgressUpdated` delivered from a NOTIFY therefore
carries `pct=None` and `message=None`; read the state or stream rows for the values. The
backfill arm (`source="backfill"`) is the exception: it has already paid the row read, so it
carries the `pct` and `message` it witnessed.

The row is the truth, so a consumer that misses every knock still converges: the
`Last-Event-ID` replay covers the gap and the stream's 1 s poll stays on as the fallback
belt. A missed knock — a PgBouncer transaction-pooling port silently breaking LISTEN, for
example — costs one poll interval, never correctness.

`taskq.workflows.ProgressListener` is the approval listener's sibling and inherits its
operational constraints:

- it connects **directly**, bypassing a PgBouncer pooler in transaction mode (LISTEN is
  session-scoped);
- it holds **one pool slot for the stream's life** — size the pool for the streams you run;
- asyncpg is fork-unsafe, so **start the listener in each worker after the fork**;
- its **run-scoped backfill is bounded by that run's node count**. Each open admin stream
  creates at most one listener when the stream pool has safe headroom; otherwise the stream
  uses the bounded polling fallback without holding a LISTEN connection.

```python no-exec — not executed: a long-running LISTEN listener, the shape the SSE route itself holds
from taskq.workflows import ProgressBackfilled, ProgressListener, ProgressUpdated

listener = ProgressListener(pool, schema, flow_id=flow_id)
async with listener:
    async for event in listener.updates():
        match event:
            case ProgressUpdated():
                # the pointer: flow_id, node_id, last_seq — read the
                # state/stream rows for the payload
                ...
            case ProgressBackfilled():
                # the reconcile snapshot: node → last_seq as the rows see
                # them right now; drop cards it has moved past
                ...
```

**No window between connect and the first write.** The listener LISTENs first and then takes
its backfill snapshot. An emission written before the listener started is announced by the
backfill, and its own queued knock is deduped against the snapshot's `last_seq`, so one
emission is one event — never zero, never two.

**Fan-out, not a partition.** Every subscriber gets its own bounded queue and sees every
event. On overflow a queue drops its **oldest** event: the writer never blocks, the newest
state survives, and a slow consumer degrades observability first, never correctness.

### Reading an older SSE vocabulary

Two older SSE vocabularies remain in service. Each is a pure mapping over the single
stream's rows — not a converted copy — so no existing event is rewritten and no third
vocabulary can appear:

| Older vocabulary A | Rows read | Older vocabulary B |
|---|---|---|
| `{"type": "progress", "job": …, "pct": …, "note": …}` | `class='user'`, `kind='progress'` | `{"event": "update", "id": …, "percent": …, "detail": …}` |
| — | `class='auto'`, `kind='wf.node.started'` | `{"event": "lifecycle", "id": …, "phase": "started"}` |
| — | `class='auto'`, `kind='wf.node.terminal'` | `{"event": "lifecycle", "id": …, "phase": "done"}` |
