# Operations handbook

This is the day-2 guide: how to run a TaskQ fleet, read its signals, and
change its behavior without a redeploy. It covers the operating model,
timeouts, concurrency, sizing, failure classification, and the knobs to reach
for when a queue misbehaves.

Other guides own the adjacent material:

- [Deployment](deployment.md): containers, health checks, migrations, rollouts.
- [Configuration](configuration.md): every setting and its default.
- [Scaling](scaling.md): capacity planning and fleet profiles.
- [Runbooks](runbooks.md): what to do while an alert is firing.
- [Troubleshooting](troubleshooting.md): symptom-first diagnosis.
- [Maintenance sweeps](maintenance-sweeps.md): the repair loops and their
  batch bounds.
- [CLI](cli.md): every command referenced here.

## The operating model

**A worker is one asyncio process.** It runs a producer task,
`TASKQ_MAX_CONCURRENCY` consumer coroutines, a heartbeat loop, a
`LISTEN/NOTIFY` connection, and a leader-election loop. Scaling means more
processes, not more threads. `FOR UPDATE SKIP LOCKED` keeps concurrent workers
from claiming the same row.

**Queues route work.** A worker dispatches only from the queues in its
`TASKQ_QUEUES`. Partition fleets by queue so a deep backlog on one workload
does not starve another. A deep `strict_fifo` backlog still blocks everything
queued behind it, which is an ordering problem, not a capacity problem.

**Explicit `queue=` is a durable pin by default.** `jobs.queue` is the
placement and historical label; `jobs.queue_override` is the durable routing
target. Live routing uses the override first, then an unpinned re-pended row's
actor assignment, then the placement label. Pass `durable=False` beside `queue=`
only when first-placement-only routing is intended.

**One leader per schema.** A row lease in `{schema}.maintenance_leader`
elects one worker to run the repair loops: crash reclaim, deadline sweeps,
scheduled promotion, cron, prune, and archive expiry. Followers still
dispatch and run jobs. If the leader dies, another worker takes the lease once
it lapses.

**The database clock decides.** Leases, deadlines, and `scheduled_at`
comparisons use Postgres `clock_timestamp()`. Worker clocks never decide
anything.

**Delivery is at least once.** A worker that dies mid-job has its jobs
reclaimed after the lock lease expires and retried, or marked `crashed` if the
budget is gone. Make actor bodies idempotent and use `idempotency_key` for
work that must not duplicate.

**`worker_group` is a label, not a routing key.** It appears as the OTel
`messaging.consumer.group.name` span attribute and has no effect on queues or
concurrency. A "workgroup" in deployment terms is the supervisor that starts
several child workers from one TOML file. See [Workgroups](workgroups.md).

## Timeouts: start_to_close and schedule_to_close

The names sound alike but bound different things:

| | `start_to_close` | `schedule_to_close` |
|---|---|---|
| Bounds | one attempt's execution time | the job's whole lifetime, across all attempts |
| Type | `timedelta` | interval, set through the actor's `retry.time_budget` |
| Enforced by | `asyncio.wait_for` around the actor call | SQL checks at dispatch, retry, and snooze, plus the leader sweep |
| When it fires | the attempt is cancelled and counted as a `TimeoutError`, then classified by the retry policy | the job fails permanently with `error_class="DeadlineExceeded"`, but a running attempt is never killed |
| Default | unbounded | unset, except `kind="indefinite"` actors with a `time_budget` |

Pick a budget per workload:

| Workload | `start_to_close` | `schedule_to_close` |
|---|---|---|
| Webhook or API call | 30 to 60 s | no deadline needed; `RetryPolicy(kind="transient", max_attempts=5)` |
| ETL chunk | 5 to 15 min | unset, or a generous `time_budget` on an `indefinite` actor |
| Poll-until-ready | short | unset; a `Snooze` loop controls timing |
| Batch finalizer | minutes | size it to the batch plus retries |

Set a fleet-wide safety net and override per actor:

```bash
# Every actor on this worker gets this ceiling unless it declares its own.
export TASKQ_DEFAULT_START_TO_CLOSE=5m
```

```python no-exec - fragment, Payload is defined by your app
from datetime import timedelta

from taskq import actor


@actor(start_to_close=timedelta(hours=1))
async def reindex_bucket(payload: Payload) -> None: ...
```

Things that surprise people:

- **There is no opt-out.** The precedence is per-enqueue, then `@actor(...)`,
  then `TASKQ_DEFAULT_START_TO_CLOSE`. An actor that needs longer must declare
  a larger value. Declaring `None` falls through to the worker default.
- **A timed-out attempt spends budget.** `attempt` increments at dispatch, so
  a `start_to_close` timeout counts against `max_attempts` like a raised
  exception.
- **`start_to_close` does not stop a sync actor.** A `def` actor runs through
  `asyncio.to_thread`. The timeout cancels the await and frees the slot, but
  the thread keeps running, including its side effects. Poll
  `ctx.should_abort()` in sync actors. `@actor(isolate=True)` is the exception:
  a sync actor declared that way runs in a child process and is stopped with
  `SIGTERM`, then `SIGKILL`, after `TASKQ_ISOLATE_KILL_GRACE` (2 s default).
- **`schedule_to_close` never kills a running attempt.** It blocks future
  dispatches. A running attempt that finishes after the deadline still
  succeeds.
- **`schedule_to_close` must end after `scheduled_at`.** Passing both absolute
  datetimes to `enqueue` with a window ending at or before the schedule time
  raises `ValueError`: dispatch requires `scheduled_at <= now <
  schedule_to_close`, so the job could never execute.
- **`heartbeat_timeout` reclaims silent holders.** A running job whose holder
  stops heartbeating past its per-job timeout is reclaimed even while its
  global lease is valid. Size it at least `2 * TASKQ_HEARTBEAT_INTERVAL` and
  below `TASKQ_LOCK_LEASE`; at or above the lease it never governs.
- **A real timeout stores `error_message = "start_to_close"`.** Alert on
  `error_class == "TimeoutError"` for all timeouts, and remember an actor
  raising its own `TimeoutError` looks the same.

### How a worker death is recovered

`TASKQ_LOCK_LEASE` (60 s default) is the visibility timeout. The leader's
sweep runs every `TASKQ_SWEEP_INTERVAL` (30 s default), so the worst case is
about 90 s. The job then retries on its own `RetryPolicy` backoff, or lands
`crashed` when attempts are exhausted.

The lease must satisfy:

```text
lock_lease >= max(heartbeat_interval, heartbeat_command_timeout)
              + (max_heartbeat_failures + 1)
                * (heartbeat_interval + heartbeat_command_timeout)
```

At the defaults that floor is 58 s against a 60 s lease. The loader refuses a
lease below it. Do not lower `TASKQ_LOCK_LEASE` without rechecking the
arithmetic.

The heartbeat renews a held row only when its remaining lease drops to
`max(lock_lease / 2, <the floor above>)`, compared on the server clock. At the
defaults renewal runs on every beat; the savings start around a 70 s lease.

## Concurrency: process, actor, queue, fleet

Concurrency is bounded independently at the worker process, queue, actor, and
shared-resource layers. The settings are not interchangeable: queue caps and
reservations are strict leased slots, while actor `max_concurrent` is a
best-effort damper. Use the canonical
[Concurrency and fairness](concurrency-and-fairness.md) guide to choose a
control, and the sections below for operational signals, capacity ownership,
queue pausing, starvation, and thread safety.

### When to add workers: saturation, not depth

Queue depth alone does not say whether the fleet is short of slots.

| Signal | Reads |
|---|---|
| `taskq_worker_active_jobs / taskq_worker_max_concurrency > 0.9` for 10 minutes and `taskq_jobs_oldest_pending_age_seconds` climbing | every slot is busy and work is aging: add workers or raise `TASKQ_MAX_CONCURRENCY` for I/O-bound actors. |
| utilization high, oldest pending age flat | busy but keeping up; no action. |
| utilization below 0.5, oldest pending age climbing | free slots and waiting work: check admission caps (`taskq_reservation_denials_total`), an unserved queue, or a promotion stall. More workers will not help. |
| one actor dominates `taskq_jobs_running` while others' pending age climbs | that actor's `max_concurrent` or a queue cap is the lever. Exclude `wf` from this reading; workflow root rows hold no slot. |
| oldest running age far past the actor's usual p99 with `taskq_jobs_timeouts_total{kind="start_to_close"}` flat | an actor with no `start_to_close`; the attempt has outlived what the actor normally takes. |

### Capacity ownership

Under the default `capacity_owner="operator"`, decorator capacity literals only
seed the `actor_config` row on first registration. After that the stored row
wins, and a stored `NULL` means uncapped. Audit the real values:

```bash
taskq actor-config diff --actors myapp.actors:registry
taskq actor-config list
taskq actor-config set my_actor --max-concurrent 10
```

`max_pending` is the exception: a stored `NULL` falls back to the code literal
at enqueue time. Under `capacity_owner="code"`, startup converges declared
capacity on every boot and an omitted field leaves the stored value alone.

The actor's enqueue defaults, `default_priority` and `actor_tags`, are
code-owned under either owner. A stored value that differs from the declaration
converges at the next worker startup and logs `actor-config-defaults-change` at
WARNING, while a `NULL` column means no defaults-declaring boot has synced the
row and backfills silently. `taskq actor-config diff` prints a header naming
the active `TASKQ_ACTOR_DEFAULTS` mode and shows `literal`, `stored`, `client`,
and `fire` for both columns, printing `<unsynced>` for `NULL` and `()` for an
authoritative empty tag list: `client` follows `TASKQ_ACTOR_DEFAULTS` for
producer enqueues, while `fire` always prefers a non-NULL stored value for
server-side fires. Defaults-only drift never fails the diff's gate.

Move an actor with `taskq actor-config move-queue ACTOR NEW_QUEUE`. The target
inherits the old queue's mode, `max_concurrent`, `max_concurrent_per_key`, and
pause state, the non-override backlog moves in bounded batches, and a final
transaction flips the assignment while holding a per-actor move lock bounded
by `lock_timeout_ms` (default 30 seconds). The move also holds the target
queue's move slot, shared, from the carry to the flip, so a concurrent
deregistration with queue purging cannot delete the carried configuration
mid-move: its purge piece reports `queue_purged=false`. After the move, the
moved actor's assignment keeps the queue from being purged. Durable override
rows stay pinned to the source queue and are reported as
`override_jobs_on_old_queue`; retarget or clear them before
retiring that queue, and note that a retiring target refuses the move.
Re-running an aborted move continues where it stopped and also drains rows
already committed to an abandoned target. Completion and abandoned-target
recovery are guaranteed for the source queue and every abandoned target the
bounded drain observed. Before flipping the assignment, the move takes the
exclusive queue lifecycle lock on the source queue and on each of those
abandoned targets, and refuses completion while stranded rows remain on an
abandoned target. A producer placement still in flight into an observed
abandoned target either commits before that lock and is refused by the guard,
or waits until the flip completes. A source placement still in flight at that
lock is included in `pending_jobs_on_old_queue` when it commits first. A
producer that concurrently places a row on a queue absent from the observed
set, or keeps placing rows on an old or
abandoned queue after the flip commits, is producer-side residual outside that
guarantee and is served by that queue's consumers. Quiesce stale producers
targeting old or abandoned queues before moving. Inside a caller transaction
with a fixed snapshot (`REPEATABLE READ` or `SERIALIZABLE`), the move can only
see, drain, and guard
rows visible in that transaction's snapshot, so rows committed after the
snapshot began remain invisible and need a fresh `READ COMMITTED` transaction
or an out-of-transaction direct connection to recover. The CLI runs in `READ
COMMITTED` and gets this guard. Lock contention raises
`ActorMoveLockTimeoutError` with nothing written. The command requires
the direct Postgres DSN because the move lock is session-scoped outside a
caller transaction, so a pooled-only pod exits `1` before connecting. A changed
`metadata` refuses boot with `ActorConfigDriftList`; use
`TASKQ_FORCE_UPDATE_ACTOR_CONFIG` for exactly one boot and never leave it set.

### Pausing a queue

Pause stops new claims without touching running work. Use it when a downstream
is failing, a shard is moving, or a tenant is suspended.

```bash
taskq queues pause email
taskq queues resume email
taskq queues get email
```

Running jobs finish. Cron keeps producing, so depth keeps growing by design
(`taskq_cron_fired_to_paused_queue_total`). Workflow nodes the fleet executes
honor the pause; the in-process driver does not. Rows whose effective routing
target is the paused queue wait, including durable override rows pinned there.
`TaskQQueueDepthHigh` excludes paused queues and `taskq doctor` reports
`PAUSED`. Repeating a pause keeps the original instant, so alert on
`taskq_queue_paused_age_seconds`: a long pause is usually forgotten. Resume wakes
subscribed workers as the row commits; a worker that misses it picks the change
up within 30 s.

### Retiring a queue

Retirement closes a queue to new placements while its existing rows drain. Use
it to decommission a queue without stranding its remaining work or letting stale
producers place new jobs there.

```bash
# Move actors off the queue first.
taskq actor-config move-queue mailer email_tier
# Retarget or clear durable overrides still pinned to the old queue
# (choose one: --to moves them onto the new queue, --clear returns them
# to ordinary routing).
taskq queues retarget-overrides --from email --to email_tier
#   -- or --
taskq queues retarget-overrides --from email --clear
# Announce retirement, then keep consumers running while work drains.
taskq queues retire email
taskq queues retirement-status email
taskq queues retirement-status email --json
# Optional recovery: reopen the queue if the retirement was a mistake.
# taskq queues unretire email
```

The placement fence refuses every new insert or `queue`/`queue_override` update
that targets a retiring queue, including raw SQL, batch and COPY, workflow and
cron inserts, and DLQ redrive clones. Which callers see the typed refusal
depends on the boundary: TaskQ's enqueue and operator paths translate the
database check violation into `QueueRetiringError` (an HTTP enqueue answers
`409 queue_retiring`), a cron fire records a schedule strike, and raw SQL or a
raw workflow insert raises the database's own `23514` `jobs_queue_not_retiring`
check violation. Re-pend updates do not touch those columns, so rows already
placed keep draining. `taskq queues retire` refuses while any actor is still
assigned to the queue. It also refuses until the `01.00.61` post phase has
installed the assignment fence; apply that phase after the previous release's
workers are gone, then retry.

Prove the queue safe to stop consuming with `taskq queues retirement-status`,
which exits `0` (reporting `safe_to_stop_consumers: true` in `--json`) only
when the queue is retiring (`retiring_at` set) and no blocker remains, and
exits `1` when the queue is not retiring (it is still accepting new placements,
so stopping consumers would strand them) or while any blocker remains. It exits
`2` on an invalid queue name or a read deadline: the reason goes to stderr, no
status document is printed, nothing changed, and the read is safe to re-run.
Exit `2` is an input or read failure, not a drain verdict. Blockers
are actor assignments, hot override rows in any status, non-override producer
pending or scheduled rows, and assignment-routed pending or scheduled rows. The
read is bounded per category (1000 by default), reports `capped` when a
category saturates, and a reported `blocking` of `0` is exact. `taskq doctor`
and the read-only Admin UI queue pages report the same state and counts. For
the full
procedure see [Workers](workers.md#actorconfig-sync) and [CLI](cli.md#retire-a-queue-and-retarget-overrides).

### Starvation and fairness

A deep backlog on one queue starves everything behind it, no matter how much
concurrency you add. Fix it with ordering:

- `@actor(priority=N)` or `enqueue(priority=N)`: higher priority dispatches
  first. Priority is stamped at enqueue time, so a standing backlog keeps the
  priority it had.
- `round_robin` queue mode with `fairness_key`: interleaves dispatch across
  cohorts, usually tenants, so one tenant's large sync cannot starve the
  others. Set the mode with `taskq queues set-mode <queue> round_robin`; it is
  not the default. Jobs enqueued without a `fairness_key` collapse into one
  cohort where round-robin behaves like FIFO.

### Thread-unsafe native libraries

A `def` actor runs on the thread pool, so several jobs in one process can drive
one native library from several threads. Libraries that are not thread-safe can
crash the interpreter and kill every in-flight job in the process. Fix it with
a strict `ConcurrencyReservation` with one slot shared by every actor that
touches the library, across queues and processes.

Sync actors are also bounded by CPython's default executor
(`min(32, cpus + 4)` threads per process), and each blocked thread still holds
its job slot. Prefer async actors; for CPU work, use a dedicated low-concurrency
worker.

## Sizing: workers and Postgres connections

Throughput for one queue mix is roughly:

```text
jobs_per_second ≈ max_concurrency / mean_job_seconds
```

I/O-bound actors can multiplex 16 to 64 jobs per process. CPU-bound actors
block the event loop and want 2 to 4 per core. Remember your own application's
pools: an actor that opens a database session per job needs a pool sized to
`max_concurrency`, and that counts against the same `max_connections`.

### The connection budget

A worker holds up to four pools plus dedicated connections:

| Resource | Size | DSN | Notes |
|---|---|---|---|
| `dispatcher_pool` | 4 | direct | dispatch claims, sweeps, leader loops |
| `heartbeat_pool` | 4 | direct | the heartbeat transaction every 10 s |
| `worker_pool` | `int(max_concurrency * 1.5)` | pooled | terminal writes, sub-enqueues, PG-backed rate limits, workflow steps |
| slot pool | `max_concurrency + 1` | direct | only when a loop-scope `asyncpg.Connection` is registered and `max_concurrency > 1`; fully warmed at boot |
| notify | 1 | direct | `LISTEN` is session-scoped |
| leader | 1 | direct | lease claim, renew, and resign on every worker |
| leader monitor and cron | 2 | direct | only on the elected leader |

At the defaults, a worker without the slot pool tops out at 22 connections
(24 as leader). On the slot-pool path at `max_concurrency=8`, it tops out at
31 (33 as leader).

Fleet formula:

```text
direct = M * (dispatcher_pool_size + heartbeat_pool_size + 2 + slot_pool) + 2
pooled = M * int(max_concurrency * 1.5)
total  = direct + pooled + web_pods * 5 + supervisor health pool + your app's pools
# slot_pool: max_concurrency + 1 on the slot-pool path, 0 otherwise
```

Worked example, 10 workers at `max_concurrency=16`:

```text
direct = 10 * (4 + 4 + 2) + 2 = 102
pooled = 10 * 24              = 240
total  = 342
```

On the slot-pool path (`slot_pool = max_concurrency + 1`) the same fleet needs
272 direct connections (`10 * (4 + 4 + 2 + 17) + 2`), and 512 in total once the
240 pooled connections are added.

Check the total against `max_connections` with two multipliers: your
application's pools, and a rolling deploy that briefly runs about twice the
steady-state fleet. A credential rotation on the slot-pool path briefly holds
`2 * (max_concurrency + 1)` slot connections while old and new pools overlap.

The worker logs its budget at startup, and
`taskq.worker.budget.compute_connection_budget()` computes the same numbers
and sets `pgbouncer_recommended` above 80 total connections. The startup
`direct` count excludes the slot pool; on that path the
`transactional_consume_per_slot` event states its size.

Changing `TASKQ_MAX_CONCURRENCY` requires a restart. SIGHUP does not re-read
settings, and on the slot-pool path the value sizes a pool that is warmed at
boot, so a failed open blocks startup.

Small managed Postgres instances need a smaller footprint. A 50-connection server
with about 15 reserved leaves roughly 35 usable, which two default workers
already exhaust. Lower `TASKQ_MAX_CONCURRENCY` until the fleet fits.

Only `worker_pool` may route through a transaction-mode pooler
(`TASKQ_PG_DSN_POOLED`). `LISTEN`, advisory locks, and the sweeps need direct
sessions (`TASKQ_PG_DSN_DIRECT`). See [Configuration](configuration.md).

### Bring-your-own pools

A `PoolFactory` passed through `WorkerConnections` is called once per role, so
dispatcher, heartbeat, and worker become three full-sized pools, and the
slot-pool path adds a fourth. The slot pool adopts the one provider and reload
schedule declared across those three roles; if none is declared there it stays
on the direct DSN and logs `slot_pool_own_credentials`.

Do not hand TaskQ a pool your request handlers already use. asyncpg's
`Pool.acquire()` has no default timeout, so a request that holds one connection
and then enqueues can wait forever at pool saturation. Give the `TaskQ` client
its own small pool.

### Credential rotation

With token auth, asyncpg pools keep the password they were built with. A
worker that never rebuilds its pools looks healthy for an hour and then cannot
open a connection.

Set `TASKQ_RELOAD_INTERVAL` inside your token lifetime, or send `SIGHUP`. The
slot pool rotates with the rest and keeps its boot-time size. In-flight jobs
get the drain timeout; past it the transaction rolls back, the row stays
running, and lease expiry reclaims it. Cover all five connection roles in your
factories: a partial override yields a worker that starts, dispatches nothing,
and never logs `leader-elected`. See [Managed identities](managed-identities.md).

!!! warning "A NOTIFY reconnect can hold the lock for about 155 seconds"

    A NOTIFY connection reconnect (health-check failure, a dropped connection,
    or a `SIGHUP` reload) serializes on `notify_reconnect_lock` for the sum of
    its bounded steps: the credential factory call
    (`TASKQ_RELOAD_FACTORY_TIMEOUT`, 30 s by default), six channels times a
    `LISTEN` execute and an `add_listener` registration each
    (`TASKQ_NOTIFY_LISTENER_SETUP_TIMEOUT`, 10 s by default, so 120 s), and the
    failed connection's bounded close (5 s). That is about 155 s at the shipped
    defaults. For that span a concurrent reload reports the NOTIFY connection
    as failed and dispatch runs on the poll fallback instead of NOTIFY wakeups,
    which looks like a wedged worker from outside. It is bounded and resolves
    on its own; widening any of those three timeouts raises the worst case by
    the same amount.

### Database performance knobs

- **JIT off for the queue role.** `ALTER ROLE taskq SET jit = off;` avoids a
  measured dispatch slowdown during enqueue churn.
- **Prepared statements are sized for you.** The pools default to a cache of
  512 statements, a 3600 s lifetime, and a 128 KiB cacheable size. Apply the
  same `create_pool` kwargs to any pool you build. Behind a transaction-mode
  pooler the cache is forced off.
- **Autovacuum and storage tuning ship as migrations.** `taskq migrate up`
  sets the hot-table `fillfactor` and bounded vacuum thresholds. Hand-written
  `ALTER TABLE ... SET (...)` values override them. Keep the bounded
  `autovacuum_vacuum_max_threshold` if you retune.
- **`NOT NULL` on a live table needs two statements.** Add the constraint
  `NOT VALID`, then `VALIDATE CONSTRAINT`. A bare `SET NOT NULL` locks and
  scans the table. See [Runbooks](runbooks.md#a-schema-change-under-a-live-fleet-the-online-not-null-pattern).
- **Leave `io_method` at `worker`.** `io_uring` is unavailable on some managed
  platforms and blocked by Docker's default seccomp profile.

### PostgreSQL 19 upgrade notes

TaskQ supports PostgreSQL 18.6 and 19 from the same code. Two server-side
changes still need action before or during the upgrade:

- **Exact-match wait-event dashboards.** Two `pg_stat_activity` pairs were
  renamed, and both halves of each pair change together. The 18-era type and
  event (`BufferPin`, `BufferPin`) is reported as (`Buffer`,
  `BufferCleanup`), and the 18 `LWLock` event `BufferContent` splits into
  `BufferShared`, `BufferShareExclusive`, and `BufferExclusive` under the new
  `Buffer` type. A dashboard or alert that matches both columns exactly stops
  matching without an error, and swapping only the event name while keeping
  `wait_event_type = 'LWLock'` matches nothing either. Update both columns
  before the fleet upgrades, and read the names the target server actually
  reports from `SELECT type, name FROM pg_wait_events`.
- **`io_workers` no longer exists.** On 19 the GUC is split into
  `io_min_workers` and `io_max_workers`. A PG 18 tuning pass that ran
  `ALTER SYSTEM SET io_workers` does not apply, so re-issue it as
  `io_max_workers` (with `io_min_workers` for the warm floor).

## Daily checks

Start with the health surfaces:

```bash
taskq doctor
taskq queues depth
taskq health ready --socket /run/taskq.sock
```

`taskq doctor` reports leader state, worker liveness, queue health, retiring
queues and their blockers, actor capacity, the detected storage mode, and
hot-table health. `taskq queues depth` prints pending, scheduled, running, and
failed counts per queue; live rows are grouped by effective routing queue and
failed rows keep the recorded placement label. The admin UI shows the same data
with drill-down pages.

The metric families worth a dashboard are slot utilisation, oldest pending
and due age, queue depth beside live workers, stranded jobs, sweep freshness
and timeouts, dead-letter depth and age, and the leader count. The full table
is in [Observability](observability.md). Live queue labels use the effective
routing queue for pending and scheduled rows, while historical series keep the
placement label. The per-actor backlog sampler reads at most 1000 rows per actor
and queue pair, so a value of 1000 means "at least 1000".

When metrics look wrong, query the tables:

```sql
-- Replace taskq with your TASKQ_SCHEMA_NAME.
SELECT id, worker_label, last_seen_at,
       last_seen_at < clock_timestamp() - interval '60 seconds' AS stale
FROM taskq.workers ORDER BY last_seen_at DESC;

SELECT queue, status, count(*) FROM taskq.jobs
WHERE status IN ('pending','scheduled','running')
GROUP BY queue, status ORDER BY count(*) DESC;
-- jobs.queue is the placement label. For live effective routing use
-- `taskq queues depth` or join actor_config on the shared routing rule
-- (see architecture/dispatch-and-scheduling.md).
```

## Classifying failures: terminal, retryable, transient

TaskQ has no exception subclass that marks a failure as permanent. You classify
by configuration, in this order; the first match wins:

1. `non_retryable_exceptions=(MyError,)` on the actor, matched with
   `isinstance`.
2. Built-in terminal exceptions: `PayloadValidationError`, pydantic
   `ValidationError`, `ResultTooLarge`, `UnencodableValue`,
   `IsolatedPayloadTooLargeError`, `IsolatedResultValidationError`, and
   `RateLimitCostError` with its subclass.
3. A `retry_classifier` returning `RetryOverride(kind=..., delay=...)`. It
   runs before the declared policy, and a returned `kind` governs.
4. The actor's `RetryPolicy.kind`: `non_retryable` fails, `transient` retries
   while `attempt < max_attempts`, and `indefinite` retries until
   `schedule_to_close`.

Put each failure class where it belongs:

| Failure | Classification | Why |
|---|---|---|
| Malformed payload, schema violations, bad arguments | terminal | retries reproduce it |
| Auth failure or unknown resource for the job's whole subject | terminal, through `non_retryable_exceptions` or the classifier | the condition will not heal |
| One bad item inside a fan-out | per-item fault, skip and continue | one unreadable item must not fail the page; use `ctx.for_each()` |
| Run-level fault inside a fan-out | re-raise out of the pass with `ctx.for_each(..., abort_on=...)` | let the actor's policy retry or fail the job |
| Downstream 429 or `Retry-After` | transient with the server's delay | retrying now makes it worse |
| 5xx, timeouts, connection resets | transient with bounded attempts | healable, but bound the budget |
| A known maintenance window | `Snooze`, or `indefinite` with a `time_budget` | a known wait should not spend attempts |

Size the retry window to span a routine provider blip. Four attempts with a
10 s base covers about 70 s of delay; an object-store blip can outlast that.
For network-bound actors, prefer fewer attempts with a longer base.

Jitter does not decorrelate a cohort that failed together. A 5 s base with
±20% jitter re-clusters a fleet into a two-second retry wave. Use a longer base
and wider jitter, or shed load with `max_pending` before the wave forms.

Never catch a failure and return a result. An actor that catches a 429 and
returns `(ok=False, retryable=True)` has succeeded as far as TaskQ is
concerned, and the retry policy never engages.

There is no separate `poison` status. An exhausted job lands in terminal
`failed` with `error_class` `MaxAttemptsExceeded`, `DeadlineExceeded`, or your
exception class, and stays queryable until retention prunes it.

### The dead-letter queue

Every transition into terminal `failed` or `crashed`, except a workflow run's
`__flow__` root, opens an episode in `{schema}.dead_letter_entries`. The episode
is a reference to the source job and records its actor, queue, error class, and
structural reason. The [Dead letters](dead-letters.md) guide covers capture,
reason precedence, `vanilla` versus `workflow_node` ownership, triage, redrive
clone semantics and source exclusion, discard, and pruning.

Start with `taskq dlq list`, inspect one episode with `taskq dlq show`, and work
the queue with `taskq dlq redrive` or `taskq dlq discard`. The
[CLI reference](cli.md#dead-letters) lists every flag, and the
[Admin UI](admin-ui.md#dead-letters) exposes the same operations.

Two terminal states mean infrastructure, not your code:

- `crashed`: the worker died or lost its heartbeat mid-attempt with the retry
  budget exhausted. Labels are `WorkerCrashed` and `HeartbeatLost`.
- `abandoned`: only produced by cancellation escalation, when a force-cancel's
  cleanup did not finish within the grace periods. A timeout, exception, or
  shutdown never produces it.

### Terminal write failures

If Postgres errors while recording an outcome, the worker retries for about a
second, then either confirms a committed row or disowns the job. A disowned
row stays running until lease expiry and is re-run, so side effects must be
idempotent.

A `SIGTERM` drain sets the same cancel event as an operator cancel. Read
`ctx.cancel_origin`: on `SHUTDOWN` the attempt is released and re-run later, so
checkpoint and re-raise; on `OPERATOR` the job terminalises, so the partial
result you return is the one kept.

## Backpressure: rate limits, Snooze, RetryAfter

When a rate limit or reservation denies admission, the actor body never runs
and no retry budget is spent. Rate-limit denials and vanilla or workflow
step-level `key_capacity` guardrails derive their wait from `retry_after` in the
limiter's clock domain (with configured jitter where applicable). A leased-slot
reservation concurrency denial first re-probes locally for a fixed short window,
then reschedules on a short growing ladder capped by its lease hint. A run-level
`run_reservations` wait uses the same ladder uncapped and without the step-level
local re-probe. A denial writes no attempt or event rows; contention is carried
by `rate_limit_blocked_count`
on the job row, and `metadata.awaiting` names the bucket. A denial never
terminally fails a job by itself; `schedule_to_close` can still expire and fail
it through the ordinary deadline path, and an operator cancel can still terminalise it.

Three "come back later" signals:

| Signal | Spends budget | Reschedules at | Use for |
|---|---|---|---|
| `raise Snooze(delay)` | no | `now + delay` | waiting on a condition |
| `raise RetryAfter(delay)` | yes | `now + delay` | a retry that should wait a known time, such as a 429 |
| `raise RetryAfter(delay, consume_budget=False)` | no | `now + delay` | a known wait that must never exhaust the budget |

A deferral on a row with an operator cancel request is refused, and the cancel
ladder terminalises the row.

Rate-limit denials do not tax neighbouring actors. Dispatch reads live
reservation occupancy at claim time, so a saturated actor's rows stay pending
instead of occupying consumer slots and being denied. When capacity frees, the
gate reopens on the next round. The first claim of an actor that has never run
is never gated.

A `TokenBucket` with `refill_per_second=0` never refills and returns no retry
hint, so denials fall back to a 5 s backoff forever. Give it a refill rate or
give the actor a deadline.

Redis-backed limiters require `TASKQ_REDIS_URL`; the worker refuses to start
without it. Choose the backend per environment, and remember
`TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED` (on by default) lets admission fall back
to Postgres during a Redis outage. See [Rate limiting](rate-limiting.md).

### Cancelling a cohort

`JobsClient.cancel_where` and `Backend.cancel_where` target every eligible job
matching a `JobFilter` in bounded committed batches. Pending and scheduled rows go
terminal `cancelled`; running rows are asked to stop. Convergence across the
batches is a bounded fixpoint, not absolute: the drain re-scans the match set
for a bounded number of rounds (currently at most three) to catch rows
re-pended mid-operation behind the scan cursor, and under sustained re-pends a
residual may remain after a normal return. To drain a residual, re-run the
cancel until it reports zero affected once concurrent churn subsides. To confirm
that no eligible matching row remains, re-probe with
`Backend.list_cancel_candidates`. Zero affected does not prove the original
filter is empty: terminal rows, already-requested running rows, and
workflow-owned rows are outside the write set. `Backend.cancel_where`
accepts `max_affected`, and the admin bulk-cancel flow uses
`TASKQ_ADMIN_BULK_CANCEL_MAX` after a review. Rehearse the filter first.
Workflow nodes and `__flow__` roots are skipped; cancel a run with
`taskq flows cancel`.

## Stuck jobs: diagnosis

Start with the row and its events:

```bash
taskq job show <job_id>
taskq job events <job_id>
```

Then check whether the holder is alive and whether the row's lease has
expired:

```sql
SELECT id, actor, queue, queue_override, status, attempt, max_attempts,
       locked_by_worker, lock_expires_at, scheduled_at,
       now() - lock_expires_at AS overdue_by
FROM taskq.jobs
WHERE id = '<job_id>';
```

The common findings:

- **Pending and due, but no live worker serves the queue.** Follow
  [TaskQQueueUnserved](runbooks.md#taskqqueueunserved) and check
  `taskq_queue_live_workers`. A durable `queue_override` can route the row to a
  queue different from `queue`; retarget or clear a stale override with
  `taskq queues retarget-overrides`.
- **No `actor_config` row.** The actor was never registered by a worker, or
  was deregistered. See [TaskQStrandedJobs](runbooks.md#taskqstrandedjobs).
- **Running with an expired lease.** The reclaim sweep should re-pend or
  crash it. Check `taskq_maintenance_leader_sweep_last_success_seconds` for
  `expired_locks`; see [TaskQRunningLeaseExpired](runbooks.md#taskqrunningleaseexpired).
- **Scheduled far in the future.** The row is waiting for promotion. Check
  `taskq_jobs_oldest_due_age_seconds` and the promotion stall runbook.
- **Blocked on a human hold or a workflow dependency.** `taskq flows status
  <run_id>` names what each node waits on.

Do not delete or re-enqueue rows to "fix" them. Pending work is eligible and
will dispatch when the cause clears; re-enqueueing duplicates it.

## Scaling playbook: from signal to knob

This table routes a symptom to the first knob. The arithmetic lives in
[Scaling](scaling.md), and incident response lives in
[Runbooks](runbooks.md).

| You see | First knob | Confirm it worked |
|---|---|---|
| One actor held at its cap while its pending age climbs | `taskq actor-config set ACTOR --max-concurrent N` (live), then more replicas or a higher `TASKQ_MAX_CONCURRENCY` if no per-actor cap binds | utilisation drops below 0.9 and other actors' pending age flattens |
| Loop-lag warnings with stall attribution naming an actor | more worker processes, or lower `TASKQ_MAX_CONCURRENCY` per process; fix the actor (`asyncio.to_thread`, `isolate=True`) | lag warnings stop without raising the watchdog budgets |
| Queue depth grows while utilization stays low | queue mode and `fairness_key`, or an admission cap or reservation is holding slots; raise `TASKQ_DISPATCH_OVERSAMPLE` when many dispatchers poll the same actor and queue | `taskq_jobs_queue_wait_seconds` flattens, then depth drains |
| Pending backlog with `taskq_jobs_stranded > 0` | routing: register the actor on a worker that consumes the queue, or move the actor. A dead hold stamp clears on the leader's reconcile tick. A missing workflow root needs the runbook's recovery. | the stranded gauge returns to 0 |
| Rate-limit denials climbing | limiter rates and reservation capacity; raise the per-key guardrails when denials are cardinality-driven; raise lock timeouts when Postgres fallback row locks are the bottleneck | denials flatten and queue wait resumes |
| Scheduled depth growing | spread cron expressions across minutes, raise `TASKQ_CRON_TICK_LIMIT` for a large catch-up burst, and bound what a restart replays with `TASKQ_CRON_CATCH_UP_WINDOW` | scheduled depth drains one batch per tick and oldest due age falls |
| `terminal-write-failed` logs and rows running past their lease | database health: pooler saturation, connection exhaustion, failover. Fix the budget, not the actor. | the logs stop and no rows sit running past their lease |
| p95 duration far above p50 | review `start_to_close` and chunk sizes for the outlier actors; set `TASKQ_DEFAULT_START_TO_CLOSE` as a net; use `fairness_key` when one cohort causes the tail | p95 tracks p50 and `taskq_jobs_timeouts_total` stays flat |

Two rows have no knob. Stranded rows are routing or data conditions, and
terminal-write failures are infrastructure. Reaching for a per-process number
to fix a fleet-wide condition is the mistake these sections exist to prevent.

## Footguns

- `worker_group` is an OTel label, not a routing key. Route with queues.
- A worker that consumes no queue its actors use stays healthy and useless.
- Different schema names between API and worker leave every job pending with
  no error.
- `round_robin` is not the default. Set the mode and key every enqueue.
- `enqueue(queue=...)` is durable by default. Pass `durable=False` only when the
  override should steer first placement and then follow the actor's assignment.
- `taskq queues retire` closes placement but does not delete anything; keep
  consumers running until `taskq queues retirement-status` exits `0`.
- Under operator capacity ownership, stored `actor_config` rows win over code
  literals. Audit with `taskq actor-config diff`.
- Never leave `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` set. Use it for one boot.
- `.env` loses to the process environment unless `DOTENV_OVERRIDE=true`.
- A generator actor registry registers zero or partial actors. Pass a mapping.
- Without `start_to_close`, a hung actor holds its slot forever.
- `start_to_close` does not kill a sync actor's thread. Poll
  `ctx.should_abort()` or use `isolate=True`.
- `heartbeat_timeout` below one heartbeat interval reclaims healthy jobs.
- Catching a failure and returning it makes the job succeed. Raise instead.
- One giant sync job blocks the pipeline and repeats on resync. Chunk it.
- `unique_for` without `identity_key` leaves the window inert and emits a
  warn-once `actor_config_unique_for_ignored` event.
- `unique_for` must be a positive `timedelta` and `unique_states` a non-empty
  tuple of known job statuses. Invalid values are refused at actor declaration,
  enqueue, and direct `EnqueueArgs` construction instead of silently disarming
  deduplication.
- A non-empty `idempotency_scope` without `idempotency_key` is refused at
  enqueue: the uniqueness index only fires when a key is present, so the pair
  would silently disable idempotency while looking armed.
- Everything through transaction-mode PgBouncer breaks listeners and advisory
  locks. Pool only `worker_pool`.
- A TaskQ client sharing the request-handler pool can deadlock the process.
- Token auth without a reload works for an hour and then cannot connect.
- A shutdown grace below the drain budget produces crashed jobs mid-deploy.

## Related documentation

- [Concurrency and fairness](concurrency-and-fairness.md): choosing worker, queue, actor, and workflow bounds.
- [Dead letters](dead-letters.md): capture, triage, redrive, discard, and pruning.
- [Deployment](deployment.md): health checks, graceful shutdown, migrations, and
  platform recipes.
- [Configuration](configuration.md): the settings behind every knob here.
- [Runbooks](runbooks.md): per-alert response procedures.
- [Sweep Patterns](sweeps.md): recurring page, fan-out, and cursor-chain sweeps, and their idempotency discipline.
- [Troubleshooting](troubleshooting.md): symptom-first diagnosis.
- [Insights](insights.md): the SQL behind queue imbalance, drain estimates,
  and cron ledgers.
