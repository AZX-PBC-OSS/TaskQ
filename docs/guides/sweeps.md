# Sweep Patterns

A sweep is a recurring pass over a population of rows that need work:
candidates to screen, records to refresh, searches to evaluate, files to
extract. It is one of the most common shapes of background work after
request-triggered jobs, and it is the shape that most often ships looking
correct while draining at a fraction of the rate its author intended.

This guide prescribes one shape and names the failure modes that come from
departing from it. The shape is:

> **PAGE** (keyset cursor) -> **FAN OUT** (one job per item) -> **RECURSE**
> (self-enqueue with the advanced cursor).

For TaskQ's own leader repair loops, see
[Maintenance sweeps](maintenance-sweeps.md). For batch enqueue mechanics, see
[Batches](jobs/batches.md).

## Sections

- [The shape: page, fan-out, recurse](#the-shape-page-fan-out-recurse)
- [Keyset paging over a column the walk does not write](#keyset-paging-over-a-column-the-walk-does-not-write)
- [Cursor-advance ordering](#cursor-advance-ordering)
- [Per-item fault isolation](#per-item-fault-isolation)
- [Idempotency by role](#idempotency-by-role)
- [Runaway bounds and `max_pending`](#runaway-bounds-and-max_pending)
- [Single-flight the chain](#single-flight-the-chain)
- [When a sweep legitimately cannot chain](#when-a-sweep-legitimately-cannot-chain)
- [Verifying progress beyond green job status](#verifying-progress-beyond-green-job-status)
- [Checklist](#checklist)
- [Related documentation](#related-documentation)

## The shape: page, fan-out, recurse

A sweep has three roles:

- A **root** starter opens a run and enqueues the first page.
- A **page** actor reads one bounded page, fans out one item job per row, and
  enqueues the next page with the advanced cursor. That next page job is the
  **successor**.
- An **item** actor (the leaf) does the work for one item.

Cron's role in this shape is to start a chain, not to pace it. If a sweep
selects one fixed page, fans out, notices the page was full, logs that fact,
and returns, the cron period becomes the throughput ceiling. The batch limit
reads like a slice size but behaves like a rate limiter:

| Page size | Cron period | Ceiling | Time to drain 10,000 |
| --- | --- | --- | --- |
| 250 | hourly | 250/hour | 40 hours |
| 500 | twice daily | 1,000/day | 10 days |
| 50 | hourly | 50/hour | 8 days |

Each number is defensible alone; the product is a ten-day drain for work the
fleet could finish in an hour. Two properties fail together: coverage becomes
unprovable, because a capped pass looks identical to a completed one, and
arrival rate can permanently exceed drain rate, because falling behind is a
stable state rather than a transient one.

!!! danger "`capped: true` in a chained sweep is a bug report, not telemetry"
    A chained sweep that logs its own truncation and returns has diagnosed
    itself and then done nothing about it. The short page is the terminator; a
    full page enqueues its successor immediately. Treat any "capped",
    "truncated", or "more rows remain" log line in a chained sweep as an
    unfinished implementation.

```python no-exec - fragment, source queries and item handler are application code
from datetime import timedelta

from pydantic import BaseModel, ValidationError

from taskq import JobContext, PayloadValidationError, actor, cron

PAGE_SIZE = 500
MAX_LINKS = 1_000  # runaway ceiling, not the terminator; see below


class TriggerPayload(BaseModel):
    pass


class SweepPayload(BaseModel):
    run_id: str
    cursor: str | None = None
    link: int = 0


class ItemPayload(BaseModel):
    run_id: str
    item_id: str


@actor(name="refresh_sweep_root", queue="sweeps")
async def refresh_sweep_root(payload: TriggerPayload, ctx: JobContext[TriggerPayload]) -> None:
    run_id = ctx.job_id.hex  # stable across retries of this root job
    await ctx.jobs.enqueue(
        refresh_sweep,
        SweepPayload(run_id=run_id),
        idempotency_scope=run_id,
        idempotency_key="refresh-page:start",
    )


# No unique_for and no singleton on the chained page actor: see
# "Idempotency by role" and "Single-flight the chain".
@actor(name="refresh_sweep", queue="sweeps", start_to_close=timedelta(minutes=5))
async def refresh_sweep(payload: SweepPayload, ctx: JobContext[SweepPayload]) -> None:
    rows = await fetch_page(after=payload.cursor, limit=PAGE_SIZE)

    for row in rows:
        try:
            await ctx.jobs.enqueue(
                refresh_item,
                ItemPayload(run_id=payload.run_id, item_id=row.id),
                idempotency_scope=payload.run_id,
                idempotency_key=f"refresh-item:{row.id}",
            )
        except (ValidationError, PayloadValidationError) as exc:
            ctx.log.warning("refresh-item-payload-invalid", item_id=row.id, error=str(exc))

    if len(rows) < PAGE_SIZE:
        return  # short page: the population is exhausted, the chain ends here

    if payload.link >= MAX_LINKS:
        raise RuntimeError(f"sweep link ceiling {MAX_LINKS} hit; cursor may not be advancing")

    next_cursor = encode_cursor(rows[-1])
    await ctx.jobs.enqueue(
        refresh_sweep,
        SweepPayload(
            run_id=payload.run_id,
            cursor=next_cursor,
            link=payload.link + 1,
        ),
        idempotency_scope=payload.run_id,
        idempotency_key=f"refresh-page:{payload.link + 1}",
    )


@actor(name="refresh_item", queue="default", start_to_close=timedelta(minutes=2))
async def refresh_item(payload: ItemPayload) -> None:
    await refresh(payload.item_id)


cron("*/15 * * * *", "refresh_sweep_root")
```

The four properties this shape gives you:

- **Throughput is decoupled from the cadence.** A full page enqueues its
  successor immediately, bounded by dispatch capacity, concurrency, and rate
  limits rather than by the cron period.
- **Termination is data-driven.** A short page enqueues no successor. A healthy
  chain ends on a short page; a failed or cancelled link stops it and must be
  visible to alerting. The absence of a pending successor alone does not prove
  completion.
- **A retry repeats at most one page.** A leaf failure is one item. A retried
  page re-runs one page, and per-item idempotency keys make that re-run a no-op
  for items already enqueued. The successor key carries only the next link
  ordinal, so a retry of the same page deduplicates its own successor even if
  the eligible set changed and it recomputed a different cursor, while a
  genuinely new link stays distinct even if the cursor repeats.
- **Progress is durable without a run table.** The cursor lives in the payload
  of a committed successor job row.

!!! note "`Snooze` is for a job that comes back; self-enqueue is for a chain that advances"
    `raise Snooze(delay)` reschedules the same job row with the same payload.
    That is right for polling one condition and does not consume retry budget;
    it does not advance a sweep cursor. Use self-enqueue for paging, so each
    page has its own job, attempts, and terminal record.

### Fan-out enqueue choice

For a small page, one `ctx.jobs.enqueue()` per item with a per-item key gives
straightforward per-item handling. For a large page, prefer
`ctx.jobs.enqueue_batch()` from inside the actor: `SubJobEnqueuer` uses the
parent transaction connection, so its children join that transaction, and it
returns a `BatchHandle` with one handle per item. It uses a bulk write on that
connection and managed-batch arms; only the plain no-connection fallback writes
each item through scalar enqueue. The bulk arms do not apply `unique_for`; that
scalar fallback does. Per-item `idempotency_key`s therefore provide consistent
dedup across arms, and `enqueue_batch_fast()` rejects a duplicate key and rolls
back its batch. A `client.enqueue_batch()` call joins the parent transaction
only when given a connection; without one it writes autonomously. Sized batch
calls validate every payload before any INSERT, so one invalid item rejects the
whole call; validate and separate bad rows first when they must not block their
siblings. See [Batches](jobs/batches.md) for the limits, the plain-sub-batch
fallback, and the connection/transactional differences.

## Keyset paging over a column the walk does not write

`OFFSET n` asks the database for a position in a result set it re-derives on
every query. A sweep's eligible set is the thing guaranteed not to be stable:
the sweep exists to make rows stop being eligible. Rows leave the set from the
middle, every later offset slides backwards relative to the data, rows that
collapse behind the cursor are never visited, and rows ahead of the shrinking
region are visited repeatedly. Both errors happen at once, and the sweep looks
busy while coverage is incomplete.

Keyset pagination avoids that positional drift because the cursor is a value
in the data, not a count:

```sql
-- The cursor is the last row seen. Rows already behind it can vanish
-- without moving the predicate, which means "strictly after this value".
SELECT id, created_at
FROM candidates
WHERE eligible
  AND (created_at, id) > ($1, $2)
ORDER BY created_at, id
LIMIT 500;
```

Rows behind the cursor can vanish without shifting later pages, and deleting
one row does not skip its neighbours. The query can use an index range scan
rather than counting discarded rows. Order by a tuple ending in a unique column so the
ordering is total and the cursor is unambiguous.

### The cursor-column rule

> **A cursor is monotonic only over a column the walk does not write.**

An LRU-style sweep invites the mistake: "refresh the least recently synced
rows first" orders by `last_synced_at` ascending, takes the oldest page, and
then the refresh stamps `last_synced_at`. The rows the leaves just processed
get a new, larger value, placing them ahead of the cursor. The chain re-serves
its own completed work, and because every pass produces a full page, it never
terminates. It is a sweep that appears maximally busy and has a completion
rate of zero.

The fix is to keep the ordering you want and move the cursor to a column the
walk cannot touch:

| Want | Order by | Cursor on | Safe? |
| --- | --- | --- | --- |
| Oldest-synced first | `last_synced_at` | `last_synced_at` | **No** - the leaves write it |
| Oldest-synced first | `(last_synced_at, id)` captured in a run snapshot | The same snapshot tuple | Yes - the walk cannot rewrite the snapshot |
| Oldest-created first | `(created_at, id)` | `(created_at, id)` | Yes - immutable |
| Whole population | `(id)` | `(id)` | Yes - immutable |

The general forms: cursor on an immutable key (`created_at`, `id`) or on a
run snapshot's frozen sort key, and let the selection predicate express
freshness instead of the ordering. If LRU order genuinely matters, capture the
eligible ids and their ordering values into a run-scoped table at link zero and
page that snapshot: its sort keys are immutable by construction and coverage is
auditable.

TaskQ's own read APIs use the same construction. `client.list(JobFilter(...))`
returns a `JobPage` with an opaque keyset `next_cursor`; feed the cursor back
with the same `order_by`, because a cursor encodes the sort columns of the
ordering that produced it. See
[Jobs and Clients: `list()`](jobs-clients.md#list) and
[`JobPage`](jobs-clients.md#jobpage).

```python no-exec - fragment, client is an open JobsClient
from taskq import JobFilter, JobSortField

cursor: str | None = None
while True:
    page = await client.list(
        JobFilter(
            actor="refresh_item",
            order_by=JobSortField.CREATED_AT_DESC,
            limit=500,
            cursor=cursor,
        )
    )
    # Process page.jobs here.
    cursor = page.next_cursor
    if cursor is None:
        break
```

## Cursor-advance ordering

The order of writes inside a page is part of the correctness contract:

1. **Fan out the page's items first.** The successor must only be enqueued
   after the page's item enqueues have been issued.
2. **Enqueue the successor last.** Never enqueue the next page before the
   current page's children. If the successor commits first and the page then
   fails or crashes, the chain advances past work that was never enqueued.
3. **Advance the cursor only after the page's work is durable.** With a
   LOOP-scope `asyncpg.Connection` registered in DI, transactional sub-enqueues
   join the parent's transaction: an ordinary exception rolls back the page's
   children and successor together, and a `Snooze` or `RetryAfter` rolls back
   the savepoint then replays the transactional sub-enqueues outside it in call
   order. After a deferral, do not re-issue a managed
   `ctx.jobs.enqueue_batch(..., failure_policy=..., finalizer=...)` call: a
   deterministic `batch_id` raises `BatchIdExistsError`, and an auto-generated
   one creates a second batch and re-runs its finalizer. Without that
   connection, sub-enqueues fall back to autonomous commits and persist even
   if the parent later raises, so per-item keys are the safety net. See
   [Actors: Transaction semantics](actors.md#transaction-semantics).
4. **Do not store the cursor in memory across retries.** A retried page job
   re-executes from the same payload, which still holds the page's starting
   cursor; the successor row's payload carries the only advanced cursor.
   Idempotency on the item and successor keys absorbs a page retry.

With retry budget remaining, a crash after the items commit but before the
successor commits is recoverable: the page retries, the item enqueues
deduplicate, and the successor is enqueued once. With no budget remaining, the
page lands `crashed` and the chain stops, so failure alerting remains
necessary. A crash after the successor commits lets the chain continue; if the
page retries, its successor key deduplicates against the existing successor
even if the retry sees a changed eligible set and recomputes a different
cursor. See
[Operations: How a worker death is recovered](ops.md#how-a-worker-death-is-recovered).

## Per-item fault isolation

A sweep enumerates rows it did not choose, so it will eventually meet one it
cannot parse. One malformed item must not fail every other item on the page.

There are two isolation boundaries:

- **Fan-out boundary:** one child job per item. Each item gets its own
  attempts, retry policy, dead-letter episode on terminal failure, and result
  record. A child failure does not fail its siblings.
- **In-body loop:** use `ctx.for_each()` when one job processes a list of
  items itself. It awaits the callback sequentially, records each ordinary
  exception instead of raising it, and continues with the rest.

Fan-out isolates child execution only after the child row exists. The first
example catches payload construction and enqueue validation per item for that
reason; other enqueue faults still fail the page so its retry policy can
respond.

```python no-exec - fragment, fetch and index helpers are application code
from taskq import ItemOutcomes, JobContext, actor


@actor
async def index_page(payload: PagePayload, ctx: JobContext[PagePayload]) -> IndexResult:
    async def index_one(item_id: str) -> None:
        document = await fetch(item_id)
        await index(document)

    outcomes: ItemOutcomes[str] = await ctx.for_each(
        payload.item_ids,
        index_one,
        abort_on=(PermissionError,),
    )
    for item_id, error in outcomes.failed:
        ctx.log.warning("index-item-failed", item_id=item_id, error=str(error))
    return IndexResult(indexed=outcomes.succeeded, failed=outcomes.failed_count)
```

`ItemOutcomes` carries `total`, `succeeded`, and `failed` (each failed item
beside its exception, in item order); `failed_count` is `len(failed)` and a
returned tally always satisfies `total == succeeded + failed_count`. `for_each`
logs nothing, so reporting, redaction, and alerting stay in your code.

| Argument | Default | Effect |
| --- | --- | --- |
| `on_error` | `"collect"` | `"raise"` stops at the first ordinary failure and re-raises it; `max_failures` can never fire |
| `max_failures` | `None` | Re-raise once failures exceed this bound; `0` fails on the first. Counts ordinary item exceptions only. |
| `abort_on` | `()` | An exception class or tuple of classes that aborts the pass immediately, without recording the item or starting later ones. Use it for run-level faults such as auth errors or upstream outages. |

Control-flow signals always propagate regardless of `on_error` or `abort_on`:
`asyncio.CancelledError` (checked before each item), `Snooze`, `RetryAfter`,
and `ReservationUnavailable`. The pass raises instead of returning, so
outcomes collected before the signal are discarded and a retry restarts the
body from the beginning. `BatchAbortedError` is a batch outcome, not a signal,
so it is collected like any other item failure unless listed in `abort_on`. The
callback must be async; `for_each` never moves synchronous work to a thread,
and a callable returning anything unawaitable raises `TypeError` after already
running once for the first item.

Catch broadly at the per-item boundary and nowhere else. Per-item faults
(a validation error on one row, one unparseable field) are skip-and-collect;
pass-wide faults (the database is gone, the cursor cannot be decoded) must
propagate, because they are what the retry policy is for and swallowing them
turns a broken sweep into a green one. Report a per-item failure tally so a
quietly climbing skip count is visible rather than inferred from success
status. Keep the successor enqueue outside any per-item `try`: a swallowed
successor failure is indistinguishable from a completed page and ends the chain
silently.

See [Actors: Per-item fault isolation](actors.md#per-item-fault-isolation-ctxfor_each).

## Idempotency by role

TaskQ's `idempotency_key` conflict clause is:

```sql
ON CONFLICT (idempotency_scope, idempotency_key) WHERE idempotency_key IS NOT NULL
```

There is **no status predicate**. The `WHERE` clause is the partial unique
index predicate, not a filter on job status. A key therefore collides against a
row in any status, `succeeded` included, for as long as that row remains in the
hot `jobs` table. The prune sweep moves terminal rows to `jobs_archive` rather
than deleting them immediately: 30 days by default for `succeeded` and
`cancelled`, and 90 days for `failed` and `abandoned` (which also governs
`crashed`). Archived rows stay in the archive for `archive_retention_period`
before hard deletion. For the same actor, reusing a key before its hot row
prunes is therefore a dedup hit, not a new job. If that `(scope, key)` pair
belongs to a different actor, the enqueue raises
`IdempotencyKeyActorMismatchError` instead; namespace keys per actor.

Collisions are not silent. A dedup onto a terminal target logs
`enqueue_deduplicated` at `WARNING`; a dedup onto a non-terminal target logs
the same event at `INFO`. At batch scale the terminal-target per-hit WARNINGs
are bounded per call, with the remaining hits reported in one aggregate
summary `WARNING`. Every dedup hit increments the `taskq.enqueue.dedups`
counter (exported as `taskq_enqueue_dedups_total`) with its `dedup_reason`,
regardless of which log arm it took, and `JobHandle.deduplicated_onto_terminal`
is `True` when the matched job was already terminal. `JobHandle.was_existing`
is `True` for any dedup hit. See
[Jobs and Clients: `was_existing`](jobs-clients.md#was_existing) and
[Observability: Dispatch and consumption](observability.md#dispatch-and-consumption).

`unique_for` is the status-scoped alternative, but its preflight only runs when
**both** `unique_for` and `identity_key` are present. Omitting `identity_key`
leaves the window inert and emits a warn-once
`actor_config_unique_for_ignored` event on both `JobsClient.enqueue()` and
`SubJobEnqueuer.enqueue()`. When it runs, it matches only jobs whose status is
in `unique_states` inside the window. The default `unique_states` is
`("pending", "scheduled", "running", "succeeded")`, which includes `succeeded`
so the window means "at most one job for this identity in this period". A
match on a `succeeded` row is still a terminal dedup and carries the same
WARNING and `deduplicated_onto_terminal` signal. Pass
`unique_states=("pending", "scheduled", "running")` explicitly when you want
to block only concurrent execution and let a completed predecessor free the
identity.

The three sweep roles want different answers:

| Role | Mechanism | Why |
| --- | --- | --- |
| **Root** (recurring starter) | An enumeration-chain run guard keyed idempotently to the root job id. For client-started duplicate-root suppression only, `unique_for` + `identity_key` with `unique_states=("pending", "scheduled", "running")`. No `idempotency_key` stable across runs. | A fresh key per tick never dedups anything; a stable key dedups the second-ever tick onto the first until the row prunes. `unique_for` with the default `unique_states` also suppresses a later client-started run while the previous root is `succeeded` and inside the window. Cron fires do not run `unique_for` preflight. |
| **Successor** (self-continuation page) | `idempotency_key` containing the run or chain identity and the advancing link ordinal, for example `refresh-page:{payload.link + 1}`. No chain-wide `identity_key` under `unique_for` on the chained actor. | The link ordinal makes each link's key distinct even when a stalled cursor repeats, so the link ceiling can fire. A cursor-only key dedups a repeated cursor onto the previous link, the page returns green, and the ceiling never fires. The cursor is deliberately excluded from the key: a page retry can observe a changed eligible set and recompute a different cursor, so including it would enqueue a second successor for the same link. A successor that reuses its parent's `identity_key` under `unique_for` would dedup against that still-`running` parent (the default `unique_states` includes `running`) and end the chain at link one. |
| **Child** (per item) | `idempotency_key` identifying the run and the item, for example `idempotency_scope=run_id, idempotency_key=f"refresh-item:{row.id}"`. | A page retry re-enqueues the whole page; the key makes that a no-op per already-enqueued item. Bulk batch writes skip `unique_for`, so per-item idempotency keys are the mechanism there. |

!!! warning "Never give a successor a key its predecessor could have had"
    The concrete bug is self-enqueueing with `idempotency_key=f"sweep:{run_id}"`.
    Link one creates that key, and link two collides with link one's row and is
    not created. The key must include the advancing link ordinal. A cursor
    alone is not enough: a stalled cursor repeats the previous link's key,
    deduplicates, and ends the chain while the link ceiling is never reached.
    Do not add the recomputed cursor alongside the ordinal either: a page retry
    can see a changed eligible set, compute a different `next_cursor`, and
    enqueue a second successor for the same link. On the usual non-terminal
    collision the hit logs at `INFO`; on a terminal hit it logs `WARNING` and
    returns `deduplicated_onto_terminal=True` - it is observable, but the chain
    still stops.

`idempotency_scope` namespaces keys, not time. Two runs with the same business
key succeed in different scopes, and there is no TTL parameter: a key holds
until its hot row prunes. Use a run id in the scope (as the example above does)
or in the key; the two forms do not dedup against each other.

### Version components that do not version

A related failure comes from keys built out of a component chosen to "version"
the work, where the component does not move under the conditions that matter.

**A row's `updated_at` does not move when a job is cancelled.** Key a stage on
`f"extract:{file_id}:{row.updated_at}"` and you have bound the key to a
timestamp the handler would have advanced. Cancel the job and the handler never
runs, so `updated_at` is unchanged, so every re-enqueue for the retention
window computes the same key and collides with the cancelled corpse. The
collision emits the terminal dedup WARNING and sets
`deduplicated_onto_terminal`, but the work never runs. Cancellation is a
common trigger because a job can reach a terminal state without the handler
ever running; a job cancelled or failed by the deadline sweep before it was
dispatched also never runs the code that would advance the version. To
reprocess deliberately, use a new scope or generation rather than re-enqueueing
with the same key.

**Ordinal keys collide across parents.** `f"{run_id}:{index}"` looks unique and
is not if `index` restarts per parent or per page: page two's item zero has the
same key as page one's item zero, which may already be terminal. Derive keys
from something globally distinguishing in the run, preferably the item's own
id, never from a position that resets per page.

The general test for any key component: **can this value stay the same across
two enqueues that must both produce a job?** If yes, it is not a version.
Distinguish stable identity from versioning: an immutable item id identifies
the item, while an explicit run id, generation, or source revision the producer
owns distinguishes a new unit of work. Do not use a field the handler writes, a
value that repeats per parent, or a retry attempt number.

## Runaway bounds and `max_pending`

A chain that advances is self-terminating; a chain whose cursor is not
advancing is an infinite job generator. The successor key includes the
advancing link ordinal, so a repeated cursor still creates a new link instead
of deduplicating onto the previous one. The link ceiling in the example exists
for that case:

> A link ceiling is a **wall**, not the terminator. The short page is the
> terminator. Hitting the ceiling means the cursor is not advancing, which is
> a bug, so the ceiling should **fail loudly**, not return quietly.

Returning success at the ceiling converts an infinite loop into silent partial
coverage, worse than failing because both the work and the signal are lost.
Raise so the job lands `failed` and whatever watches failures tells you. Set
the ceiling well above the largest legitimate chain (`ceil(population /
page_size)` with generous headroom).

`start_to_close` bounds one attempt of a page. An actor using
`kind="indefinite"` with a `retry.time_budget` gets a per-job
`schedule_to_close` anchored at that job's enqueue time, which bounds each
link's lifetime rather than the whole chain's elapsed time across generations.
If a total wall-clock budget matters, carry a run deadline in the payload and
raise a non-retryable error when it passes so incomplete coverage fails visibly
instead of returning success or retrying forever. See
[Operations: Timeouts](ops.md#timeouts-start_to_close-and-schedule_to_close).

### `max_pending` on a chained sweep

`max_pending` counts `pending` plus `scheduled` jobs for the actor; a `running`
job does not count. At the cap, `enqueue()` raises `MaxPendingExceededError`.
On a chained actor that makes it a tripwire: a progressing link tries to
enqueue its successor and the enqueue raises. Each retry re-walks the same page
into the same full queue, so the link can exhaust its retry budget and end the
walk.

Two better bounds:

- **Put `max_pending` on the leaf, not the chained actor.** The leaf is the
  actor that can actually flood a queue. A rejected leaf enqueue must surface
  as a per-item failure that is reported and retried or revisited, not
  silently dropped from the page.
- **Let concurrency limit the leaves.** Use an actor `max_concurrent` damper
  for a soft share, or a strict queue cap or `ConcurrencyReservation` when
  overlapping work would corrupt a shared resource. A chain itself has at most
  one pending successor per run. See
  [Concurrency and fairness](concurrency-and-fairness.md#start-with-the-question)
  and [Actor `max_pending` backpressure](actors.md#max_pending-backpressure).

!!! note "A deep leaf backlog does not starve the root"
    Dispatch ranks candidates per actor and that rank is the leading sort key:
    within a round, every actor's head job is considered before any actor's
    second-ranked job. A deep leaf backlog alone therefore does not crowd out
    the one pending page job that advances the chain. This holds in both queue
    dispatch modes. What the per-actor ranking does not give you is global
    priority: a high-priority job of one actor loses to a low-priority job of
    another at a better rank. See
    [Workers: Queue dispatch modes](workers.md#queue-dispatch-modes).

## Single-flight the chain

A cron trigger should start a chain only if one is not already in flight. What
it must not rely on is a guard whose lifetime is the root's lifetime, because a
thin root outlives nothing.

| Approach | Verdict |
| --- | --- |
| `unique_for` + `identity_key` on the root | Suppresses duplicate client enqueues of a live root when `unique_states` is narrowed to `("pending", "scheduled", "running")`. It does not suppress cron fires, whose bulk dispatch skips `unique_for` preflight, and it does not cover descendants: the root finishes in seconds and the window frees while the chain runs. With the default `unique_states`, it also suppresses a later client-started root while the previous root is `succeeded` and inside the window. See [Cron: on-demand dedup against cron fires](cron.md#identity_key-on-demand-dedup-against-cron-fires). |
| `singleton=True` on the root | Blocks a second active root. Cron fires honor it through the preflight: a blocked slot advances `next_fire_at` and nothing else, with no `last_fired_at`, no `last_fire_error`, and no change to `consecutive_failures` in either direction, so there is no strike and no auto-disable. It still has the thin-root blind spot, and a singleton actor cannot enqueue its own successor (`SingletonCollisionError`), so never put `singleton` on the chained page actor. See [Cron: Singleton and max_pending interaction](cron.md#singleton-and-max_pending-interaction). |
| A chain-wide `identity_key` under `unique_for` on the successor | Wrong and chain-fatal. A successor would dedup against its own `running` parent (the default `unique_states` includes `running`) and the chain would end at link one. |
| An application-level run guard | The robust option. One row per sweep run with a status; the root refuses to start when a run is active, and a link marks it finished only after the short-page protocol confirms that no successor was committed. |

The run guard single-flights the enumeration chain rather than the trigger:

```python no-exec - fragment, begin_run_if_idle is your own run table
@actor(name="refresh_sweep_root", queue="sweeps")
async def refresh_sweep_root(payload: TriggerPayload, ctx: JobContext[TriggerPayload]) -> None:
    run_id = await begin_run_if_idle(root_job_id=ctx.job_id)
    if run_id is None:
        ctx.log.info("refresh-sweep-already-running")
        return
    await ctx.jobs.enqueue(
        refresh_sweep,
        SweepPayload(run_id=run_id, cursor=None, link=0),
        idempotency_scope=run_id,
        idempotency_key="refresh-page:start",
    )
```

This is not a leaf-completion barrier. A short page ends enumeration while
earlier item jobs may still be pending or running, and a new run's scope means
its per-item keys do not dedup against the previous run. If item execution must
not overlap across runs, keep the run active until its descendants drain or use
a per-item guard that outlives the run scope. Do not treat short-page completion
as proof that the previous run's leaves have finished.

Make `begin_run_if_idle()` one atomic insert or compare-and-set, and make it
idempotent for every existing run owned by the same root job, whether that run
is active or finished. A root that inserts the guard and then hits a transient
error on the first-page enqueue retries with the same `ctx.job_id`; on that
retry the active run is its own, so acquisition must return that run's id
rather than `None`. With autonomous enqueue, the chain can even finish before
a delayed root retry: opening a fresh run then would repeat the sweep and
defeat the first-page key. In both cases, return the original run id. The
repeated first-page enqueue uses the same `run_id` scope and
`refresh-page:start` key, creating the missing page or deduplicating against
the committed one. Return `None` only when a different root owns the active
run. Do not close the guard after an enqueue error: the enqueue may have
committed, and closing the guard would let a second root start while the first
chain is still live.

The chained page actor closes the guard on its terminator:

```python no-exec - fragment, finish_run is your own run table
if len(rows) < PAGE_SIZE:
    await finish_run(
        payload.run_id,
        link=payload.link,
        successor_key=f"refresh-page:{payload.link + 1}",
        job_id=ctx.job_id,
        attempt=ctx.attempt,
        claim_epoch=ctx.claim_epoch,
    )
    return
```

At each link's start, store its ordinal, job id, attempt, and claim epoch in the
run row through a monotonic compare-and-set. A newer link may replace an older
one, and a newer claim of the same link may replace a reclaimed attempt; an
older link or claim must never overwrite newer ownership. A full-page attempt
may publish its successor only while its claim is current.

Make `finish_run()` conditional on that complete current-link tuple and
serialize successor publication and guard completion per run and link. Completion
must confirm that no successor exists for the supplied `(run_id, successor_key)`.
A short page alone is not proof: an earlier attempt may have committed the
successor, then a retry can observe fewer rows after the leaves shrink the
eligible set. If that successor exists, or its existence cannot be determined,
leave the run active. Otherwise the retry closes a live chain and lets another
root overlap it.

Give the run row a heartbeat or start timestamp and let the root force-close a
run that has been active implausibly long. When leaves must not overlap,
force-close only after also confirming that no descendants remain live; a stale
timestamp alone does not prove that. Run that check and force-close under the
same per-run serialization as normal completion, so a late successor cannot
appear between them. Otherwise a chain lost to an unrecoverable failure wedges
the guard and the sweep never starts again.

## When a sweep legitimately cannot chain

Not every sweep should chain, and the distinction is sharp enough to test.

A chain requires that **consuming a page moves the head of the walk**. Where
that does not hold, a successor re-reads the same head, finds the same rows,
and the chain becomes a tight loop of useless page jobs.

The diagnostic case: a pass whose selection changes only when its own leaves
finish. An audit or projection sweep reads "the next unprocessed audit row",
and each leaf marks that row processed or advances its projection checkpoint.
Before that write lands, the head has not moved. Self-enqueue immediately after
fan-out and the successor can arrive before any leaf finishes, read the unmoved
head, re-issue the same item enqueues, and enqueue another successor. Per-item keys prevent duplicate leaf
rows, but they do not make the repeated page free: each link still spends a page
dispatch and a page of enqueue attempts. Each link also has a fresh ordinal in
its key, so the repeated head produces another successor rather than
deduplicating. The chain burns dispatch and database capacity on itself while
adding no coverage.

Such a pass is correctly **cron-paced**: it must let its leaves land before it
looks again. The distinction is not the shape of the code but the answer to one
question:

> After this pass returns, is the work it just enqueued **already excluded**
> from the next pass's query?

- **Yes** (the page's rows are now ineligible, or the cursor advanced past
  them): chain it. A successor sees new work, and cron-pacing it reintroduces
  the throughput bug described at the top.
- **No** (the next query returns the same rows until the leaves finish): do not
  chain. Cron paces it, and the period sits above the expected leaf-completion
  time. This is the case where the cadence genuinely paces work rather than
  starting it; overlap suppression comes from the actor's `singleton` and
  `max_pending` preflight, or from the schedule's own `overlap="skip"` mode
  when a job from that schedule is still active. See
  [Cron overlap suppression](cron.md#cron-overlap-suppression) and
  [Cron: Singleton and max_pending interaction](cron.md#singleton-and-max_pending-interaction).

For the non-chaining case, make the pacing deliberate:

- **Page for the period, not for the tick.** Size the page to what the leaves
  can finish inside one period, so consecutive passes do not overlap on the
  same rows.
- **Exclude in-flight work in the query.** Skipping rows with a live job (or a
  fresh claim timestamp) makes a pass idempotent against its own predecessor
  and lets you shorten the period safely.
- **Alert on the backlog, not the pass.** With a deliberately paced sweep, the
  pass succeeding says nothing about whether it is keeping up. Alert on the
  eligible-population depth and its trend.

## Verifying progress beyond green job status

A `succeeded` job means the actor body returned. It does not prove coverage,
that rows moved, or that the next page was created. A sweep can report 100%
green while every run fails to move the population.

Check these signals instead:

- **Termination is a short page with no committed successor.** In a chained
  sweep, a full page that returns without enqueuing a successor is a defect,
  and a page that logs its truncation and returns is unfinished. The chain
  reaches a short page whose completion protocol confirms that no earlier
  attempt committed a successor, or the link ceiling raises.
- **Compare the population and destination, not just job status.** Count the
  eligible rows and the rows actually refreshed or emitted, and watch the
  eligible depth trend. If the destination stops growing while passes stay
  green, the checks are firing on the wrong signal. See
  [Troubleshooting: Logs look healthy but nothing runs](troubleshooting.md#logs-look-healthy-but-nothing-runs).
- **Read the dedup signals.** Inspect `was_existing` and
  `deduplicated_onto_terminal` on returned handles, watch the
  `enqueue_deduplicated` log for `WARNING` on terminal targets (and the
  aggregate summary at batch scale), and alert on `taskq.enqueue.dedups`
  (`taskq_enqueue_dedups_total`). A successor or item whose handle comes back
  with `was_existing=True` on a terminal row is a signal that a key is
  colliding with finished work, not that new work was enqueued.
- **Do not let a failure look like success.** Keep the successor enqueue
  outside per-item `try` blocks. Do not catch an exception and return a result
  from the page: an actor that returns succeeds as far as TaskQ is concerned,
  and the retry policy never engages.
- **Fence your own run records.** TaskQ fences its own terminal writes to the
  attempt, claim epoch, and holder, so a worker that lost its row to reclaim
  cannot overwrite the new outcome. Reclaim happens after the lock lease
  expires or a per-job `heartbeat_timeout` lapses (see
  [Operations: How a worker death is recovered](ops.md#how-a-worker-death-is-recovered)).
  If application code keeps its own run table, include the current link ordinal,
  job id, `ctx.attempt`, and `ctx.claim_epoch` in the run row. Make ownership
  updates monotonic and the completion write conditional on all of them still
  matching and on no successor having been committed. The claim epoch is
  essential: the displayed attempt counter saturates, while the claim epoch
  continues to identify each dispatch. Never report success from a helper that
  found someone else's terminal state.
- **Stop working when the row is gone.** Long leaves should poll
  `ctx.should_abort()` or `ctx.check_cancelled()` so side effects do not
  continue after a cancel or reclaim. See
  [Cancellation: Cooperative cancellation](cancellation.md#cooperative-cancellation).

## Checklist

Before a sweep goes near production:

- [ ] Chained sweep: a full page enqueues a successor immediately; no "capped"
      log that returns and no dependence on the cron period for throughput
- [ ] A short page enqueues no successor; with a run guard, completion also
      confirms that no earlier attempt committed a successor
- [ ] Keyset cursor, not `OFFSET`, ordered by a tuple ending in a unique column
- [ ] The cursor column is not written by the walk, or the walk pages an
      immutable snapshot
- [ ] The page fans out its items first and enqueues the successor last; the
      cursor is never advanced before the page's work is durable
- [ ] Root: an enumeration-chain run guard; for client-started roots only,
      `unique_for` + `identity_key` with
      `unique_states=("pending", "scheduled", "running")`; no
      `idempotency_key` stable across runs
- [ ] Successor: `idempotency_key` containing the run or chain identity and
      the advancing link ordinal, never a value recomputed from the query such
      as the cursor; no chain-wide `identity_key` under `unique_for` and no
      `singleton` on the chained actor
- [ ] Child: `idempotency_key` (or scope plus key) identifying the run and the
      item; no key component that can repeat across two enqueues that must
      both produce a job
- [ ] Per-item isolation via child jobs or `ctx.for_each()`, with the
      successor enqueue outside any per-item `try` and pass-wide faults
      propagating
- [ ] A link ceiling that raises, set well above the largest legitimate chain
- [ ] No `max_pending` on the chained actor; cap the leaves instead, with
      concurrency or a reservation
- [ ] Single-flight by an application run guard that is idempotent per root
      job id, with a staleness escape so a lost chain cannot wedge it
- [ ] If leaves must not overlap across runs, the run stays active until its
      descendants drain or a cross-run item guard prevents overlap; run-scoped
      idempotency keys alone do not provide that barrier
- [ ] Alerts on eligible-population depth and trend, not only on pass success
- [ ] Application run completion fenced on current link, job id, attempt, claim
      epoch, and confirmation that no successor was committed
- [ ] To enqueue a cancelled or failed item as a new row, use a new key or
      scope; to re-run the same row, use `retry_job`. Never re-enqueue the
      same status-blind idempotency key and expect a new row

## Related documentation

- [Concurrency and fairness](concurrency-and-fairness.md): choosing worker,
  queue, actor, and reservation bounds for the leaves.
- [Actors](actors.md): `ctx.for_each()`, `unique_for`, singleton,
  `max_pending`, sub-job transaction semantics, and control-flow signals.
- [Jobs and Clients](jobs-clients.md): enqueue evaluation order,
  `idempotency_key`, `unique_for`, `was_existing`, `list()`, and `JobPage`.
- [Batches](jobs/batches.md): `enqueue_batch()`, `enqueue_batch_streaming()`,
  `enqueue_batch_fast()`, failure policies, and finalizers.
- [Cron Scheduling](cron.md): schedule registration, DST strategies, and
  `singleton`/`max_pending` suppression.
- [Rate Limiting](rate-limiting.md): token buckets, sliding windows, and
  reservations for pacing leaf work against an external service.
- [Language-neutral enqueue contract](enqueue-contract.md): idempotency
  semantics at the HTTP and raw SQL boundaries.
- [Maintenance sweeps](maintenance-sweeps.md): the leader's internal repair
  loops, bounded batches, and their failure semantics.
- [Operations handbook](ops.md): timeouts, failure classification, and worker
  death recovery.
- [Troubleshooting](troubleshooting.md): symptom-first diagnosis for stalled
  queues, dedup, and runs that report green without moving work.
