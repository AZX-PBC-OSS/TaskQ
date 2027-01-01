# Client

`TaskQ`, `JobsClient`, `TaskQClient`, `JobHandle`, `NotFinished`,
`CancelResult`, `ActorsClient`, `SubJobEnqueuer`, `BackpressureSnapshot`,
`QueueBackpressure`, `BulkCancelResult`, `parent_tags`, and
`worst_case_client_close_timeout`.

`NotFinished` is the frozen outcome `JobHandle.poll_result()` returns for a
non-terminal job. It carries the status the single read observed. See the
[Clients guide's `poll_result()` section](../guides/jobs-clients.md).

`TaskQClient` is the structural `typing.Protocol` that both `TaskQ` and
`JobsClient` satisfy. Annotate injected clients with it so a service can take
a production facade or an in-memory test client. See the [Clients guide's
injection section](../guides/jobs-clients.md).

`ActorsClient.get()`, `set_capacity()`, and `deregister()` accept either a
registered actor name or an `ActorRef` symbol, and both address the same stored
`actor_config` row.

`TaskQ.watch_events()` streams the fleet's job lifecycle events. The [Lifecycle
events API reference](events.md) documents the read model, exports, and error
contract; the [guide](../guides/lifecycle-events.md) covers cursor modes,
delivery guarantees, and a webhook recipe.

`parent_tags` is the parent-context manager the worker entry installs,
re-exported on `taskq.client` and `taskq` (`from taskq.client import
parent_tags`). The internal setter stays private. See the [Clients guide's tag
inheritance section](../guides/jobs-clients.md).

**Actor defaults.** Every enqueue surface here (`enqueue()`, `enqueue_batch()`
for members and the finalizer, `enqueue_batch_streaming()` for both the plain
chunked and managed atomic arms, `enqueue_batch_fast()`, and
`SubJobEnqueuer.enqueue()` / `SubJobEnqueuer.enqueue_batch()`) resolves priority
and tags with one rule: an explicit per-call `priority` wins (including `0`),
then a non-NULL stored `actor_config.default_priority` under
`TASKQ_ACTOR_DEFAULTS=stored`, then the `@actor(priority=...)` declaration; tags
are the union of the actor's default tags (stored `actor_tags` under `stored`,
else the declaration), inherited parent tags on single
`SubJobEnqueuer.enqueue()` calls only, and the per-call tags, first occurrence
winning. `SubJobEnqueuer.enqueue_batch()` does not inherit parent tags; its
items carry the actor's default tags plus their own `EnqueueItem.tags`.
`TASKQ_ACTOR_DEFAULTS` defaults to `literal`, and `stored` requires a backend
implementing `get_actor_snapshots`. See the [Clients guide's actor defaults
section](../guides/jobs-clients.md#actor-defaults-priority-and-tags).

**Durable queue overrides.** `TaskQ.enqueue()`, `JobsClient.enqueue()`, and
`TaskQClient.enqueue()` accept keyword-only `durable: bool = True` beside an
explicit `queue=`. The default writes both `jobs.queue` and `jobs.queue_override`,
pinning the job to that queue for its whole life; `durable=False` keeps the
legacy first-placement-only behavior and stores `queue_override = NULL`. Omitting
`queue` ignores `durable`, uses the actor's declared `ref.queue` for first
placement without a pin, and follows its stored assignment after a re-pend. A
non-`bool` value raises `TypeError` before backend I/O. The placement
label `jobs.queue` remains the historical label on `JobHandle.queue` and
`JobContext.queue`, while `JobRow.queue_override` exposes the durable routing
target. A placement whose effective target queue has `queues.retiring_at` set
raises `QueueRetiringError`. See the [Clients guide's durable queue overrides
section](../guides/jobs-clients.md#durable-queue-overrides) and the
[exceptions reference](exceptions.md).

**Acquire timeout and strict queue resolution.** `TaskQ.enqueue()` and
`JobsClient.enqueue()` accept a keyword-only `acquire_timeout` (a finite
positive number of seconds) that bounds backend pool checkouts, including a
cold or stale actor-config refresh; it is mutually exclusive with `connection=`.
`resolve_actor_queue(ref)` returns the
actor's stored `actor_config.queue`, falls back to `ref.queue` only when the
latest queue snapshot refresh succeeded and the actor has no stored row yet,
and raises `ActorQueueResolutionUnavailableError` when the snapshot cannot be
confirmed. See the [exceptions reference](exceptions.md).

`worst_case_client_close_timeout` computes the modelled worst-case tail of
`TaskQ.close()` before a client instance exists (`from taskq.client import
worst_case_client_close_timeout`). See the [Clients guide's close-sizing
section](../guides/jobs-clients.md).

`SubJobEnqueuer` is the enqueue surface handed to an actor body as `ctx.jobs`.
It has no queue or durable parameter and keeps every sub-job unpinned; passing
an `EnqueueItem` with `queue` set as a batch member or finalizer raises
`ValueError` before any backend write or buffered mutation.
`BackpressureSnapshot` and its per-queue entry `QueueBackpressure` are the
typed result of `backpressure()` and `SubJobEnqueuer.backpressure()`.
`BulkCancelResult` is the structured outcome of `cancel_where()`.

`TaskQ.lookup_batch()` and `JobsClient.lookup_batch()` return the three-way
`BatchLookup` result (`BatchFound`, `BatchMembersRetained`, or
`BatchNotRetained`) from one bounded snapshot. The carriers are defined in
`taskq.backend._protocol` and re-exported from `taskq.backend` and `taskq`; they
are not part of `taskq.batch`. See the [Batches
guide](../guides/jobs/batches.md#lookup_batch).

`TaskQ` and `JobsClient` both expose `get_job_tree()`, `list_children()`, and
`list_decisions()` through `JobInspector`. The [Job inspection API reference](inspection.md)
renders the inspector contract and its return carriers.

**Cron schedules.** `TaskQ` and `JobsClient` expose `create_schedule`,
`converge_schedule`, `update_schedule`, and `list_schedules`, returning
`ScheduleHandle` and `ScheduleRecord` values that carry the per-schedule
`overlap` mode (`"allow"` default, or `"skip"`). `overlap` is
a definition column: `converge_schedule` updates it without recomputing
`next_fire_at`, `update_schedule(overlap=None)` leaves it unchanged, and an
`overlap`-only change never moves timing. See the [Cron scheduling guide's
overlap section](../guides/cron.md#cron-overlap-suppression).

`list_schedules` accepts keyword-only `actor` (`str | ActorRef | None`), `enabled`
(`bool | None`), `disabled_by` (`ScheduleDisabledBy | None`, `"auto"` or `"operator"`;
`None` unfiltered), `limit` (`1..10_000`, `None` unbounded), and `cursor` (`UUID` or a
canonical lowercase hyphenated UUID string). Filters compose with literal `AND` and rows
always return in deterministic `id ASC` keyset order. Advance pages with
`cursor=page[-1].id` and stop on a short page (`len(page) < limit`); an exact multiple
returns one trailing empty page, and a cursor-only call returns the unbounded suffix.
Invalid arguments raise `TypeError` or `ValueError` before any storage is touched.
`ScheduleDisabledBy` is re-exported from `taskq`, `taskq.backend`, and `taskq.cron`. See
the [listing and pagination section](../guides/cron.md#listing-filtering-and-paginating-schedules).

::: taskq.client._protocol

::: taskq.client._taskq

::: taskq.client._jobs

::: taskq.client._handle

::: taskq.client._actors.ActorsClient

::: taskq.client.parent_tags

::: taskq.client.worst_case_client_close_timeout

::: taskq.client.SubJobEnqueuer

::: taskq.client.BackpressureSnapshot

::: taskq.client.QueueBackpressure

::: taskq.client.BulkCancelResult
