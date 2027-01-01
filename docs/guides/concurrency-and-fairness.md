# Concurrency and fairness

TaskQ has several independent ways to bound work. They answer different
questions, they apply at different scopes, and most of them are not
interchangeable. This page is the single decision guide for all twelve controls,
from the per-process bound to workflow run materialization.

| Control | What it bounds | Scope | Strict? | Where you set it |
| --- | --- | --- | --- | --- |
| `TASKQ_MAX_CONCURRENCY` | Jobs executing inside one worker process | One process | Hard local bound | `TASKQ_MAX_CONCURRENCY` or `taskq worker --max-concurrency`; restart required |
| `TASKQ_QUEUE_CONCURRENCY_RESERVED` and `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` | How one worker divides its local slots across its subscribed queues | One process | Deterministic local budget | Settings JSON objects or `taskq worker --queue-concurrency-reserved` and `--queue-concurrency-weights`, applied at worker startup |
| Actor `max_concurrent` | Jobs of one actor running across the fleet | Fleet-wide, per actor | No, best-effort damper | `@actor(max_concurrent=N)` seeds `actor_config`, `taskq actor-config set`, or `capacity_owner="code"` |
| Queue `max_concurrent` | Jobs from one queue running across the fleet | Fleet-wide, per queue | Yes, leased slots | `taskq queues set-max-concurrent` |
| Queue `max_concurrent_per_key` | Jobs from one fairness-key partition of a `round_robin` queue running across the fleet | Fleet-wide, per `(queue, key)` partition | Yes, leased slots | `taskq queues set-max-concurrent-per-key` |
| `ConcurrencyReservation` and `KeyedReservationRef` | Jobs holding a named shared resource bucket, optionally one bucket per payload key | Fleet-wide, per bucket or `bucket:key` | Yes, leased slots | `@actor(reservations=[...])`, workflow node `reservations=`, registry |
| `TokenBucket`, `SlidingWindow`, and `cost_fn` | Admission rate and per-job token cost | Fleet-wide, per named bucket or keyed bucket | Strict against the bucket state, not concurrency | `@actor(rate_limits=[...])`, workflow `rate_limits=`, registry |
| `max_pending` | Existing `pending` plus `scheduled` job rows for an actor | Actor-wide | Enqueue-time refusal | `@actor(max_pending=N)` or stored `actor_config.max_pending` |
| `max_active_runs` | Non-terminal workflow runs | One workflow | Create-time refusal under an advisory lock | `@app.workflow(max_active_runs=N)` and a tightening per-call override |
| `run_reservations` | Buckets held for a workflow run's entire lifetime | Fleet-wide, per bucket | Yes, unexpiring run seats | `@app.workflow(run_reservations=(...))` |
| `max_in_flight` | Live non-root rows and page-width reservations across one workflow run | One workflow run | Whole-page admission, parks the source when full | `@app.workflow(max_in_flight=N)` |
| `singleton` | How many active jobs of one actor may exist | Actor-wide, fleet-wide | Enqueue-time unique index | `@actor(singleton=True)` |

## Start with the question

Ask what must happen when the bound is reached.

- **Two executions must never overlap, and corrupting shared state would be the
  consequence.** Use a strict `ConcurrencyReservation` with `slots=1` on the
  actor or actors that touch the resource. Actor `max_concurrent=1` is a damper,
  and `singleton=True` only bounds how many jobs exist, not how many run.
- **One queue must not exceed N jobs across the fleet, regardless of which
  actors publish to it.** Set the queue's `max_concurrent`.
- **One tenant must not consume the whole queue.** Switch the queue to
  `round_robin`, enqueue with `fairness_key`, and set `max_concurrent_per_key`.
- **One worker serves several queues and one backlog must not take all its
  slots.** Set `TASKQ_QUEUE_CONCURRENCY_RESERVED` and
  `TASKQ_QUEUE_CONCURRENCY_WEIGHTS`.
- **One actor should not hog the fleet, and a best-effort bound is enough.**
  Set the actor's `max_concurrent`. When the bound must be exact, use a
  reservation instead.
- **An external API needs a request rate or burst limit, not a concurrency
  limit.** Use `TokenBucket`, `SlidingWindow`, or a `KeyedRateLimitRef` with
  `cost_fn` for variable per-job cost.
- **The producer should be refused when an actor's backlog, a workflow's open
  runs, or a singleton's active job is already at its bound.** Use `max_pending`,
  `max_active_runs`, or `singleton`.
- **A whole workflow graph, or the rows one workflow run may materialize across
  paged emits, is the unit to bound.** Use `run_reservations` or `max_in_flight`.

## Strict versus best-effort

Only the leased-slot mechanisms strictly bound concurrent executions.
`ConcurrencyReservation`, queue `max_concurrent`, queue `max_concurrent_per_key`,
and `run_reservations` store
slot rows in `{schema}.reservation_slots`. Acquiring a slot is one read-and-write
statement against a single slot row, so no second dispatcher can slip through a
read-then-decide window.

Actor `max_concurrent` is a damper because dispatch reads the running count once
per round, before it takes `FOR UPDATE SKIP LOCKED` row locks, and never
rechecks. Concurrent dispatchers can each admit up to the residual, so the
over-dispatch bound is `(num_producers - 1) * max_concurrent` per round, and
those jobs really do run. `identity_key` does not fix this: its
`running_identities` snapshot is read in the same statement, before the same row
locks, so two dispatchers can each see an identity as idle and both admit a job
for it. `max_concurrent=1` plus an `identity_key` gives you roughly one job per
identity, which is useful for fairness and useless as a mutex.

`singleton=True` is a different guarantee, not a stronger one. It is enforced at
enqueue time by a partial unique index, it is actor-scoped rather than
identity-scoped, and the producer gets `SingletonCollisionError` instead of a
queued job. It bounds how many jobs exist, not how many run at once.

A leased reservation's `lease` must exceed the job's worst-case runtime. The
heartbeat renews it while the job runs, but a job that outlives its lease without
heartbeating has its slot swept as leaked and a second job can take it.
`ReservationUnavailable` is raised when every slot is held. The job is retried
rather than run without a slot, so the cap never degrades into best-effort under
load.

A named `ConcurrencyReservation` bucket that was never synced denies exactly like
a saturated one. A worker bootstrap or an explicit `sync_slots`/`ensure_slots`
call materializes the slot rows; a registry you built and registered for non-job
use does not. Check the row count for the bucket, or call
`reservation.slot_rows_exist(pool)`, when a denial looks unexpected.

When a rate limit, reservation, queue cap, or partition budget denies admission,
the actor body never runs. The job reschedules at `now + retry_after`, the slot
is freed, and no retry budget is spent. A denial writes no attempt or event rows.
For a vanilla job, contention is carried by `rate_limit_blocked_count` on the job
row and `metadata.awaiting` names the bucket. A workflow row's flow-dispatch
denial also increments `rate_limit_blocked_count`; its
`metadata.released_reason` is `flow-rate-limit-denied` and
`metadata.released_bucket` names the bucket. Both paths increment
`taskq.ratelimit.denials`; the workflow path also emits
`dispatch-flow-rate-limit-denied`. A denial never terminally fails a job by
itself; `schedule_to_close` can still expire and fail it through the ordinary
deadline path.

## Actor concurrency dampers

`@actor(max_concurrent=N)` sets a fleet-wide, best-effort cap on one actor.
`None` means unbounded, and `0` is drain mode: no jobs of that actor dispatch.
A negative value is refused at decoration time. The stored value lives in
`actor_config.max_concurrent`.

Under the default `capacity_owner="operator"`, the decorator literal only seeds
the row on first registration; the stored value wins thereafter, and a stored
`NULL` means uncapped rather than falling back to the literal. Change it live
with `taskq actor-config set <actor> --max-concurrent N` or
`--clear-max-concurrent`; the change takes effect on the next dispatch cycle.
Under `capacity_owner="code"`, worker startup converges an explicit literal
every boot, an explicit `None` to `NULL`, and preserves a cap omitted entirely.
See [Actors: who owns capacity](actors.md#who-owns-capacity).

Use this damper for fairness or a soft share of the fleet. When overlapping
executions would corrupt data, use a strict `ConcurrencyReservation` instead;
the over-dispatch bound and why `identity_key` does not fix it are described
under [Strict versus best-effort](#strict-versus-best-effort).

## Worker process capacity

### `TASKQ_MAX_CONCURRENCY`

`max_concurrency` (default `8`, `TASKQ_MAX_CONCURRENCY`) bounds jobs executing in
one worker process and the rows that worker holds locked at once. The worker
spawns exactly `max_concurrency` consumer coroutines, which are cooperatively
concurrent on asyncio rather than threads. CPU-bound work belongs in an executor
or in an isolated sync actor.

The setting also sizes `worker_pool_size` as `int(max_concurrency * 1.5)`, and on
the slot-pool path it sizes `max_concurrency + 1` direct connections that are
warmed at boot. A change requires a worker restart; SIGHUP does not re-read
settings. Fleet concurrency multiplies across replicas:
`TASKQ_MAX_CONCURRENCY=8` on 5 replicas is up to 40 concurrent jobs before any
fleet-wide cap applies. For connection arithmetic, see
[Ops: sizing](ops.md#sizing-workers-and-postgres-connections) and
[Scaling](scaling.md).

### Per-queue local budgets

When one process serves several queues (`TASKQ_QUEUES=critical,default,bulk`), a
deep backlog on one queue can consume every local slot. Two optional JSON-object
settings divide `max_concurrency` into a reserved tranche and a shared elastic
pool:

- `TASKQ_QUEUE_CONCURRENCY_RESERVED` maps subscribed queue names to
  non-borrowable reserved slot counts. Idle reserved slots are never lent to
  other queues.
- `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` maps subscribed queue names to integer
  deficit-round-robin weights for sharing the elastic pool that remains after
  the reservations. Omitted queues default to weight `1`.

Both default to `{}`. With both empty, budgeted dispatch is off and the worker
uses its standard multi-queue path. Validation runs at worker settings load,
`taskq worker` startup, and `taskq workgroup validate`: every key must be a
subscribed queue name, duplicate JSON keys are rejected, every count and weight
must be a non-boolean integer of at least `1`, the reserved total must not exceed
`max_concurrency`, and when the elastic pool is zero every subscribed queue must
carry a reservation (explicit weights are then rejected as inert).

```shell
TASKQ_QUEUE_CONCURRENCY_RESERVED='{"critical": 4}' \
TASKQ_QUEUE_CONCURRENCY_WEIGHTS='{"critical": 3, "default": 1}' \
taskq worker --actors myapp.actors:registry --queues critical,default,bulk
```

Each producer round claims per queue using the reserved counts plus the queue's
share of the elastic pool. Unused elastic allocation returned short is
redistributed in at most one bounded pass, and if free capacity remains the
producer schedules follow-up rounds, tracking queues already found empty. Local occupancy is charged to each
job's claim-time routing queue (`claimed_routing_queue or queue`), so a re-pended
job whose actor moved is charged to the queue that dispatched it.

These settings shape one worker's local capacity. They do not cap a queue across
the fleet; that is the queue `max_concurrent` below.

## Queue-wide and per-tenant caps

### Queue `max_concurrent`

`queues.max_concurrent`, set with
`taskq queues set-max-concurrent <queue> --max-concurrent N`, is a strict leased
slot cap that bounds a whole queue fleet-wide. It is nullable: `NULL` means
uncapped, and `0` is rejected because a hard stop belongs at the actor level.
New writes accept `1` to `10,000`; a larger value stored by an older release
keeps enforcing.

At worker startup, every queue in the worker's subscription with a non-null cap
registers a `ConcurrencyReservation` named
`taskq:global:queue:<queue>` and pre-allocates its slots. If the slot sync fails,
startup crashes rather than continuing into a worker whose dispatches would all
deny. A cap change reaches running workers through the queue-control
notification, with a bounded fallback poll
(`TASKQ_QUEUE_CAP_REFRESH_INTERVAL`, default 30 s) and a reconnect backfill. A
shrink or clear marks surplus slot rows as `draining`, so workers still running
the old cap cannot serve the retired surplus; a marked row is deleted when its
holder releases. A newly created cap is the propagation boundary: until a
worker's first refresh learns it, that worker has no reservation to acquire.
The maintenance leader's queue-cap loop reconciles stored caps that were edited
directly in Postgres.

At dispatch, the worker prepends the routing queue's cap reservation to the job's
acquire list before running the actor. The routing queue is the job's effective
routing target, so a durable `queue_override` is charged to its target queue's
cap, pause state, partition budget, and round-robin cohort rather than the
actor's home queue's. Workflow rows claim through the same fleet dispatch and
acquire the same queue-cap reservation, so a capped queue's flows run at the
cap's cadence rather than in a burst. A claim's reservation-headroom
check also reads queue-cap occupancy, so an actor whose running jobs hold a
queue's cap slots is admitted nothing on that queue while the bucket is full.

```sh
taskq queues set-max-concurrent external-api --max-concurrent 20
taskq queues set-max-concurrent external-api --clear
```

For deployment code that should establish a default without replacing an
operator's existing cap, use the public helper:

```python
from taskq.worker.queue_ops import set_queue_max_concurrent

await set_queue_max_concurrent(conn, "external-api", 20, schema="taskq", if_unset=True)
```

`if_unset=True` seeds an absent or SQL-`NULL` cap and preserves an existing
non-`NULL` cap. The CLI command above is an explicit operator set or clear; it
does not have seed-only behavior. The helper and CLI require schema migration
`01.00.61_02` or later because their returned queue row includes
`paused_at`, `max_concurrent_per_key`, and `retiring_at`.
There is no pre-migration fallback; apply the migration before using either
surface rather than writing directly to `taskq.queues`.

Do not size a queue for its narrowest actor. A queue cap bounds a whole tier and
cannot tell a thread-unsafe native call from an HTTP round trip. Setting a
queue's cap to `1` to protect one unsafe actor serializes every unrelated actor
on that queue: throughput collapses while workers sit idle and the queue's
`pending` backlog grows. Put the constraint on the actor that needs it with a
reservation, or move that actor to its own queue.

### Queue `max_concurrent_per_key`

`queues.max_concurrent_per_key` bounds one fairness-key partition of a
`round_robin` queue: at most N jobs for one `fairness_key` running at once,
fleet-wide. It is the answer to "one customer's burst must not consume the whole
queue".

```sh
taskq queues set-max-concurrent-per-key multi --max-concurrent-per-key 4
taskq queues set-max-concurrent-per-key multi --clear
```

The setting is nullable and only meaningful on a `round_robin` queue. Clear it
before switching a queue back to `strict_fifo`: setting `strict_fifo` while a
budget remains fails closed with the fix in the message, because a per-partition
budget cannot bind where claims are arrival-ordered. Setting a budget on a queue
with no row fails for the same reason; clearing one on an absent queue is an
idempotent no-op.

A partition is `(queue, COALESCE(fairness_key, '__null__'))`. Rows enqueued with
no key and rows enqueued with the literal key `'__null__'` share one partition,
so a producer cannot escape the budget by omitting the key. Each partition's slot
bucket is named from a SHA-256 digest of the key; the raw key never appears in a
bucket name, metric label, or log line.

Partitions are created lazily on a job's first admission and reconciled against
the stored budget: a grow adds slots on the next admission, a shrink marks
surplus rows `draining`, a clear removes the policy on the next queue-config
refresh so subsequent claims hold no partition slot, and an absent queue row
relaxes the same way. Two mechanisms cooperate:

- **The claim-time damper** reads each candidate cohort's live held slots, so a
  saturated partition contributes no candidates that round and neighbouring
  partitions keep flowing. An expired lease or a row above a shrunken budget is
  not occupancy.
- **The post-claim admission authority** takes a slot before the actor body
  runs. A denial is a capacity result, not a failure; the job reschedules
  budget-free.

Two silent footguns are worth checking first when partition behavior looks
wrong: a `fairness_key` sent to a `strict_fifo` queue is stored and ignored, and
rows without a key on a `round_robin` queue all claim in the single `__null__`
partition. The worker logs one warn-once event per queue per window for each.

Inspect the partitions holding live leases with `taskq queues partitions <queue>`
or the admin UI's queue detail page.

## Shared resource reservations

### `ConcurrencyReservation`

`ConcurrencyReservation(name, slots, lease)` bounds how many jobs hold a shared
resource at once. Multiple actors on different queues and workers can share one
bucket, which makes it the right tool for a thread-unsafe library, a single GPU,
or a non-reentrant native call.

Declaring a reservation inline on an actor needs no separate registration: the
worker registers it and pre-allocates its slot rows at bootstrap. A registry you
build yourself must register the reservation and materialize its slots with
`sync_slots` or `ensure_slots`. Declaring a reservation on the actor also means
the worker boot reconciles it. `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error`
refuses startup if that reconciliation fails; the default `warn` logs the
failure and proceeds.

For example, declare a `ConcurrencyReservation(name="pdf_render", slots=1, lease=timedelta(minutes=5))` inline in `@actor(reservations=[...])`; the lease must exceed the job's worst-case runtime.

Run `sync_slots` after changing `slots` on a running deployment, and
`verify_reservation_slots` to prove the stored rows can serve the declared cap.
Both are documented in [Rate limiting](rate-limiting.md#concurrencyreservation).

### `KeyedReservationRef`

`KeyedReservationRef` derives one concrete bucket per job from the validated
payload, layered on top of any static reservation. The concrete name is
`f"{base_name}:{key}"`, so one ref can cap concurrent calls per customer session
while a static bucket still caps the whole integration.

Use `KeyedReservationRef.typed(Model, base_name=..., key_fn=..., slots=..., lease=...)`
for type checking against the model. `key_fn` receives the validated model and
must return a non-empty string (at most 255 characters from the allowed set
`[A-Za-z0-9_\-.:]`); a payload that fails model validation surfaces as
`PayloadValidationError`, while an invalid `key_fn` return raises `ValueError`.
Neither is a limiter fault. Every key from one ref shares the
declared `slots` and `lease`; use a separate ref when keys need different caps.

Keyed reservation names are payload-derived, so the claim-time damper cannot
fold them into admission: a saturated tenant's extra jobs are claimed, denied by
the post-claim acquire, and rescheduled. Lazy registration and reuse are
idempotent for identical config. Idle keyed reservations are evicted after one
hour by every worker's 30-second sweep, and their slot rows are reclaimed by the
worker and leader sweeps. `max_keyed_reservations` (default `10,000`) bounds the
in-process registry and fails closed rather than evicting live entries. See
[Rate limiting](rate-limiting.md#keyedreservationref-dynamic-per-key-concurrency-caps)
for collision rules and eviction details.

## Rate limits and token cost

`TokenBucket` and `SlidingWindow` control admission rate rather than concurrent
executions. A token bucket and a reservation answer different questions: N
concurrent slots with fast responses can still burst past a per-second budget, so
the two are often needed together.

### `TokenBucket`

`TokenBucket(name, capacity, refill_per_second, backend="redis")` starts full,
drains on each acquire, and refills continuously at `refill_per_second`.
`refill_per_second=0` creates a fixed quota that never refills. On Redis, the
optional `ttl` bounds the stored key; the default scales with capacity and
refill, or is 24 hours for a fixed quota. It does not bound Postgres or
in-memory bucket state. Backends are `"redis"`, `"postgres"`, and `"memory"`;
memory is per-process only and must not be used in a multi-worker deployment.

On denial, `decision.retry_after` is the wait until the next token, or `None`
when a fixed quota is exhausted. `refund` returns tokens on the rollback path
only; do not call it after an actor succeeds.

### `SlidingWindow`

`SlidingWindow(name, limit, window, backend="redis", style="log")` enforces a
rolling window. `style="log"` stores one timestamped entry per accepted request,
enforces a hard `<= limit` ceiling, and supports `refund` through the decision's
`request_id`. `style="gcra"` stores a single theoretical-arrival-time cell, uses
less memory at high throughput, and has `request_id=None`; deployed Redis and
Postgres GCRA buckets can admit up to `limit + 1` at a zero-spread boundary,
while the memory test twin caps the in-window count at `limit`. The minimum
window is 1 millisecond.

The log-style Postgres acquire serializes its per-bucket check behind a
transaction-scoped advisory lock with a bounded wait
(`TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS`, 5 s by default). A racer that exhausts
the budget receives a denial rather than being admitted. Every Postgres admission
checkout also waits at most `TASKQ_DISPATCHER_COMMAND_TIMEOUT` (5 s by default),
so a saturated pool behaves like a store outage: the job snoozes without
spending retry budget.

### `KeyedRateLimitRef` and `cost_fn`

A static `rate_limits=["name"]` entry caps request rate globally.
`KeyedRateLimitRef.typed(Model, base_name=..., key_fn=..., capacity=..., refill_per_second=...)`
materializes a concrete token bucket per key on first use, layered on the static
limit. The concrete name is `f"{base_name}:{key}"`.

By default every job spends one token. For a cost that varies with the payload,
pass `cost_fn` to the keyed ref:

For example, a keyed ref for a request model can set `key_fn=lambda p: p.tenant_id` and `cost_fn=lambda p: p.max_tokens` against a `capacity=100_000` bucket refilled at `100_000 / 60` per second.

The cost is evaluated at dispatch from the validated payload the actor is about
to receive. `cost_fn` must return a finite number `>= 0`; a `bool`, non-number,
`nan`, `inf`, or negative value raises `RateLimitCostError` (non-retryable) and
does not leak payload values. A cost above the bucket's `capacity` raises
`RateLimitCostExceededError` (non-retryable) before token state changes. Only keyed
token buckets support `cost_fn`; `SlidingWindow` stays fixed-cost, and a workflow
declaration carrying `cost_fn` is refused at build because the claim path has no
payload to re-evaluate.

Rate limits declared on a workflow step, route branch, or `map_source` are
stamped onto the rows and acquired by the fleet dispatch claim. The in-process
driver (`FlowRunner.drive(..., execute=True)`) runs no rate-limit acquire, so a
run driven in-process finishes at full speed. Drive orchestration only and let a
real worker execute the rows to see buckets honored. An unregistered bucket name
warns at boot and parks its row budget-free and loud at claim time rather than
admitting it unprotected.

## Workflow run bounds

### `max_active_runs`

`@app.workflow(name, max_active_runs=N)` bounds how many runs of one workflow may
be open at once. Open means `pending`, `scheduled`, or `running`, which includes
a run parked on a hold, waiting out a retry, or whose nodes are all resting. A
declared value of `0` refuses every fresh run, and `None` is unbounded.

A create past the cap raises `MaxActiveRunsExceededError`, a `BackpressureError`
subclass. The count is taken under a per-workflow advisory lock; a caller that
cannot get the lock within `max_active_runs_lock_timeout_ms` (5 seconds by
default) raises `MaxActiveRunsLockTimeoutError`. A per-call `max_active_runs=`
may only tighten the declared value; raising it raises `ValueError`, and `None`
means "no override", not "disabled". The cap applies to `create_flow`, `run`,
`ctx.spawn_flow`, and `fork_run`. A nested spawn that adopts an existing child
is not a fresh run and bypasses it. A deduplicated create consumes no active-run
capacity, and a create carrying an explicit `run_key` reads that run before
taking any lock so a webhook retry storm does not queue behind the cap.

### `run_reservations`

`@app.workflow(..., run_reservations=(...))` makes the whole run hold a bucket
instead of individual nodes. An entry may be a bucket name, a
`ConcurrencyReservation`, a `KeyedReservationRef` resolved from the run input, or
a `FiniteReservationCohort`.

The names are resolved once at create and stored on the root row
(`metadata.run_reservations`). A seat is a `reservation_slots` row keyed by the
run's root id with no worker lease and no expiry. It is held from the run's first
admitted node until the run drains. A root that terminalizes with no live graph
work releases its seats in the same transaction. An operator cancel can
terminalize the root while bodies are still unwinding; their seats remain held
until the last body finishes and the post-cancel drain releases them. Worker
kills, retry backoff, human holds, and timers do not themselves release a seat.
The maintenance sweep `wf_run_reservation_reclaim` is the backstop for a crash
between acquisition and release, and acquisition-time dead-root steal lets a
live run take a dead run's seat.

A run-level bucket that overlaps a bucket the same workflow's nodes acquire is
refused at compile: the run would wait forever on a bucket it holds itself. A
child flow whose reservations intersect a live ancestor's is refused at spawn
with `RunReservationAncestorConflictError`; a child whose bucket only resolves at
runtime fails its first attempt with the same error instead of waiting forever.

Guarded runs require a schema-3-capable worker and refuse in-process execution
(`FlowRunner.drive(execute=True)` raises `WorkflowWorkerCapabilityError`).
Deploy workers first. Denied waiters back off on 1, 2, 4, 8, 15, and 30 seconds
with 20 percent jitter, so a long-contended bucket can take up to about 30
seconds to hand over. See
[Reliability: run reservations and active-run limits](workflows/reliability.md#run-reservations-and-active-run-limits).

### `max_in_flight`

`@app.workflow(name, ..., max_in_flight=N)` bounds the live non-root rows in one
workflow run plus valid page-width reservations from its `ctx.emit_batch` calls.
Rows waiting behind an armed chain barrier are exempt until that barrier
releases. The unset default is `1000`; `None` is explicitly unbounded. Every
`emit_batch` call checks its whole page against the run's real rows plus valid
page-width reservations, excluding the running source's own row, once as a
read-only precheck and again under the run's admission lock.

A page wider than `max_in_flight` is refused outright. A page that does not fit
right now raises `EmitBackpressure` before writing anything, and the source
parks until capacity frees. Only a compiled `chain_source` node owns this
surface. Calling `ctx.emit_batch` from any other body, or letting
`EmitBackpressure` escape any other body, fails deterministically with
`EmitOutsideChainSourceError`. Inside a chain source, let `EmitBackpressure`
escape your body rather than swallowing it: swallowing would let the source
succeed with its previous cursor and drop the page. See
[Event pipelines: backpressure](event-pipeline.md#backpressure).

## Enqueue-time bounds

### `max_pending`

`@actor(max_pending=N)` caps how many `pending` plus `scheduled` jobs may exist
for the actor before `enqueue()` refuses with `MaxPendingExceededError`. `None`
is unbounded, `0` rejects every enqueue, and a negative value raises `ValueError`
at decoration time. The actor declares a cap; the producer decides whether to
retry, back off, or drop.

The enforced value is the effective `max_pending`: a non-null stored
`actor_config.max_pending` wins over the decorator literal, while a cleared or
absent stored value falls back to the literal. Enqueue-side processes read the
stored value through a cache with a 5 second TTL, so an operator change takes
effect fleet-wide within seconds. `SubJobEnqueuer.enqueue(..., max_pending=N)`
is resolved against the effective limit: against a stored cap the tighter of the
two wins, so actor code cannot widen an operator's fleet cap.

At enqueue the evaluation order is: `unique_for` deduplication, then the
singleton pre-flight, then the `max_pending` count check, then the
idempotency-aware job insert. A `unique_for` hit skips everything after it, and
a singleton collision fires before `max_pending`.

### `singleton`

`@actor(singleton=True)` allows at most one active job of the actor across all
queues and workers. Active means `pending`, `scheduled`, or `running`; a snoozed
singleton in `scheduled` blocks new enqueues until it terminates. Enforcement is
actor-scoped, not identity-scoped: different `identity_key` values for the same
singleton actor are still blocked.

The library sets `metadata["singleton"] = True` on every enqueue and overwrites
anything you put there. A collision raises `SingletonCollisionError`, carrying
`blocking_job_id` and `retry_after`; the partial unique index is the final
authority behind the pre-flight query.

A singleton cannot enqueue its own successor: the running tick is an active job
of the actor, so a tick body that enqueues the next tick collides with itself.
Use a cron schedule for a periodic actor, or enqueue the next round on a
separate non-singleton continuator actor. If that continuator must not overlap
itself, give it a reservation; `max_concurrent=1` plus an identity key is only a
damper. For a strict per-entity bound, use a `KeyedReservationRef` instead.

## Related reading

- [Actors](actors.md#choosing-a-concurrency-control): decorator options, capacity ownership, singleton, and `max_pending`.
- [Rate limiting](rate-limiting.md): primitive constructors, backends, keyed refs, and the reservation registry.
- [Workers](workers.md#concurrency-model): worker internals, queue dispatch modes, and boot guards.
- [Operations](ops.md#concurrency-process-actor-queue-fleet): saturation signals, queue pausing, and starvation triage.
- [Workflows: reliability and admission](workflows/reliability.md#run-reservations-and-active-run-limits): run reservations and active-run limits.
- [Dead letters](dead-letters.md): what happens after a job exhausts its budget or fails terminally.
