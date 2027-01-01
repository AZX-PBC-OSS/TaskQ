# Troubleshooting

A symptom-first reference for common TaskQ problems. Each entry covers what
you see, how to confirm it, and how to fix it. Replace `{schema}` in SQL with
your `TASKQ_SCHEMA_NAME` (default `taskq`).

## Jobs stay pending

**What you see.** Pending rows accumulate and no worker claims them.

**What to check.**

```sql
SELECT queue, queue_override, actor, count(*) AS cnt
FROM {schema}.jobs WHERE status = 'pending'
GROUP BY queue, queue_override, actor ORDER BY cnt DESC;
```

`queue` is the placement label; `queue_override` is the durable routing target.
Live routing uses `queue_override` first, then the actor's stored assignment for
an unpinned re-pended row, then `queue`. Check each possible blocker:

```sql
SELECT actor, queue, max_concurrent, max_pending
FROM {schema}.actor_config ORDER BY actor;

SELECT name, mode, max_concurrent, paused_at, retiring_at
FROM {schema}.queues ORDER BY name;

SELECT bucket_name,
       count(*) FILTER (WHERE NOT draining) AS usable,
       count(*) FILTER (
           WHERE NOT draining AND job_id IS NOT NULL
             AND held_by_worker_id IS NOT NULL
             AND (lease_expires_at IS NULL OR lease_expires_at >= clock_timestamp())
       ) AS live_held
FROM {schema}.reservation_slots
GROUP BY bucket_name ORDER BY bucket_name;

SELECT j.actor, count(*) AS stranded FROM {schema}.jobs j
WHERE j.status IN ('pending','scheduled')
  AND NOT EXISTS (SELECT 1 FROM {schema}.actor_config ac WHERE ac.actor = j.actor)
GROUP BY j.actor;

SELECT id, hostname, pid, queues, last_seen_at
FROM {schema}.workers ORDER BY last_seen_at DESC;
```

Causes:

| Cause | Signal |
|---|---|
| no worker | no live row in `workers` |
| wrong queue | `TASKQ_QUEUES` does not include the actor's queue; bootstrap logs `actors-on-unconsumed-queues` or `worker-consumes-no-queues` |
| actor missing from registry | `dispatch-actor-not-found`; the claim is released back to scheduled with `metadata.released_reason` |
| queue paused | `queues.paused_at` is set for the effective routing queue |
| queue retiring | `queues.retiring_at` is set; new placements fail with `QueueRetiringError` while existing rows drain |
| override target unserved | `jobs.queue_override` names a queue no live worker consumes |
| queue cap reached | `queues.max_concurrent` fully held |
| reservation exhausted | every slot for the actor's bucket is held |
| no actor config | the actor has no `actor_config` row |
| actor cap reached | `max_concurrent` is fully used, or set to `0` |

**Fix.**

- Start a worker or add the queue to `TASKQ_QUEUES`.
- If the actor is missing, export it from the registry module and restart.
- For stranded rows, register the actor again or cancel the rows. The detector
  only warns.
- Raise an actor cap with `taskq actor-config set <actor> --max-concurrent N`.
  It applies on the next dispatch cycle.
- Resume a paused queue with `taskq queues resume <queue>`. See
  [Pausing a queue](ops.md#pausing-a-queue).
- For an unserved override target, add the queue to `TASKQ_QUEUES` or retarget
  or clear the pin with `taskq queues retarget-overrides --from OLD --to NEW`
  (or `--clear`). See [Durable queue overrides](jobs-clients.md#durable-queue-overrides).
- Raise a queue cap with `taskq queues set-max-concurrent`.
- Reservation holds are real running jobs. Wait, or raise the declared slots
  and call `sync_slots`. See [Rate limiting](rate-limiting.md).
- Pass a mapping or list as the actor registry, never a generator; a generator
  is consumed during startup and yields an empty registry.

## Jobs stay scheduled

**What you see.** `scheduled_at` has passed, but rows stay `scheduled`.

**Why.** Promotion runs every second on the leader only. One tick promotes at
most one bounded batch (100 rows default). A larger backlog drains across
ticks. No leader means no promotion.

Check leadership:

```sql
SELECT ml.worker_id, w.hostname, w.pid, ml.expires_at,
       ml.expires_at >= clock_timestamp() AS lease_live
FROM {schema}.maintenance_leader ml
JOIN {schema}.workers w ON ml.worker_id = w.id;

SELECT actor, count(*) AS overdue FROM {schema}.jobs
WHERE status = 'scheduled' AND scheduled_at <= clock_timestamp()
GROUP BY actor;
```

No row means no leader. `lease_live = false` means the lease lapsed and the
next election will take it.

A growing backlog with a healthy leader means promotion is not keeping up.
Look for repeated `scheduled-wake-failed` about once a second, a rising
`taskq_maintenance_leader_sweep_timeouts_total{sweep_name="scheduled_to_pending"}`,
fresh worker heartbeats, and an overdue count that never falls. See
[TaskQSweepTimeouts](runbooks.md#taskqsweeptimeouts) and
[TaskQPromotionStalled](runbooks.md#taskqpromotionstalled).

**Fix.**

- Start a worker with a direct DSN so a leader can be elected.
- If the lease lapsed and nobody takes it, check `election-attempt-failed` logs
  and the role's grants on `{schema}.maintenance_leader`.
- Fix the database. Lower `TASKQ_EVENT_WRITER_BATCH_SIZE` when batches time
  out; do not raise `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` past the
  visibility margin.
- Do not add workers to fix promotion. Extra workers add load but promote
  nothing.

Emergency manual promotion, only while the database problem is being fixed:

```sql
WITH snap AS (
    SELECT id FROM {schema}.jobs
    WHERE status = 'scheduled' AND scheduled_at <= clock_timestamp()
    ORDER BY scheduled_at
    LIMIT 1000
    FOR UPDATE SKIP LOCKED
)
UPDATE {schema}.jobs j SET status = 'pending'::{schema}.job_status
FROM snap WHERE j.id = snap.id;
```

Then wake the queues with `pg_notify` on the schema's wake channel. This skips
the per-row event rows the sweep would write.

## Jobs are crashed

**What you see.** `status = 'crashed'` with `error_class` `WorkerCrashed` or
`HeartbeatLost`.

| Class | Cause |
|---|---|
| `WorkerCrashed` | the worker died and the reclaim sweep took the row after its lease expired |
| `HeartbeatLost` | the worker failed more than `TASKQ_MAX_HEARTBEAT_FAILURES` beats, isolated, and handed its jobs back |

A retryable job is re-pended on its own retry curve, not crashed. Crash means
the attempt budget was gone.

```sql
SELECT id, actor, attempt, max_attempts, error_class, finished_at
FROM {schema}.jobs WHERE status = 'crashed'
ORDER BY finished_at DESC LIMIT 20;
```

**Fix.**

- For OOM kills, raise the memory limit or lower `TASKQ_MAX_CONCURRENCY`.
- Retry the row with `taskq job retry`, the admin Retry button, or
  `backend.retry_job()`. Workflow nodes cannot use that verb; a crashed node
  cannot be retried, so start a new run.
- Prevent recurrence with `retry_kind="transient"` and enough attempts.
- Every crashed row also opens a dead-letter episode. Work it with
  `taskq dlq list`, `taskq dlq redrive`, or `taskq dlq discard`.

## Jobs are abandoned

**What you see.** `status = 'abandoned'`, usually with a cancel event whose
phase reached 2.

Cancellation escalates in three phases:

| Phase | Trigger | Action |
|---|---|---|
| cooperative | the cancel request | sets `ctx.cancel_event`; the actor may return |
| forced | `TASKQ_CANCELLATION_GRACE_PERIOD` elapsed (30 s) | writes `cancel_phase=2` and calls `task.cancel()` |
| abandon pending | `TASKQ_CLEANUP_GRACE_PERIOD` elapsed (10 s) | marks the job abandoned |

Total is 40 s at the defaults. An abandoned job means the actor did not exit.

**Fix.**

- Never swallow `asyncio.CancelledError`; re-raise it.
- Poll `ctx.cancellation_requested` or await `ctx.cancel_event` in long loops.
- Raise the grace periods only for a well-behaved actor's cleanup, keeping
  `cancellation + cleanup < lock_lease` and below the platform stop grace.
- Retry the row like any resting job. An abandoned workflow node is not
  retried; start a new run.

A deploy interrupt does not abandon a job. It releases the row with
`interrupt_count` incremented, and the job re-runs. A job whose
`interrupt_count` keeps climbing is too long for your deploy cadence: bound it
with `schedule_to_close` or checkpoint through `ctx.progress()`.

## NOTIFY connection failures

**What you see.** `notify-conn-error` and repeated `notify-reconnect-attempt`;
dispatch latency rises as the worker falls back to polling.

The listener holds one direct connection subscribed to the schema's wake
channel and health-checks it every 5 seconds. It reconnects with bounded
backoff. Common causes are a terminated backend, a network partition, a
Postgres restart, or a transaction-mode pooler.

Check the DSN and the listener:

```sql
SELECT pid, client_addr, state FROM pg_stat_activity
WHERE query LIKE '%LISTEN%taskq_wake%';
```

**Fix.**

- Set `TASKQ_PG_DSN_DIRECT` to a direct endpoint. `LISTEN` is session-scoped.
- Let the listener reconnect; it re-registers `LISTEN` and simulates a wake to
  drain work that arrived while disconnected.
- Set `TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL=2.0` for faster detection.
- Set `TASKQ_NOTIFY_ENABLED=false` to run poll-only dispatch. Latency rises,
  resilience improves.

## Migration errors

**What you see.** The worker will not start, `taskq migrate up` reports an
error, or queries raise `UndefinedTableError`.

```bash
taskq migrate status
```

Causes:

| Cause | Detail |
|---|---|
| schema not migrated | no `schema_migrations` table or no TaskQ tables; the client raises `SchemaNotMigratedError` |
| checksum mismatch | an applied migration file changed; the runner logs `migration-checksum-drift` |
| forward-only | there is no down migration; restore a backup |
| concurrent appliers | two processes raced; the runner serializes them on a schema-qualified lock |

**Fix.**

- Run `taskq migrate up` against the right DSN and schema. Workers never
  self-migrate.
- Restore a modified migration file from git, or restore the database from
  backup. Applied migration files are immutable.
- A migration lock timeout (120 s default) means another applier held the lock
  or the connection stalled. Find a granted holder:

```sql
SELECT l.pid, l.granted, a.usename, a.application_name, a.query, a.state
FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.locktype = 'advisory' AND l.granted;
```

Terminate a confirmed stuck holder and re-run. A PostgreSQL warning about not
owning a lock during advisory unlock is expected on clean releases; alert on
TaskQ's structured unlock failure events instead.

## Heartbeat failures

**What you see.** `heartbeat-tick-failure` with a rising
`consecutive_failures`, then `isolate-self-complete` and shutdown.

At `TASKQ_MAX_HEARTBEAT_FAILURES + 1` failures (the default budget is 3, so the
fourth), the worker isolates: it opens a fresh connection, hands running jobs
back, and exits. A warning fires at half the budget.

```sql
SELECT id, hostname, pid, last_seen_at,
       clock_timestamp() - last_seen_at AS stale_for
FROM {schema}.workers ORDER BY last_seen_at DESC;
```

A healthy worker's `stale_for` stays under the heartbeat interval.

**Fix.**

- Check `TASKQ_PG_DSN_DIRECT` connectivity and the heartbeat pool size.
- If the pool is exhausted, raise `TASKQ_HEARTBEAT_POOL_SIZE`.
- Raising `TASKQ_MAX_HEARTBEAT_FAILURES` raises the lease floor with it. Re-run
  the lease arithmetic before changing it.
- After isolation, restart the process. Its jobs are already re-pended or
  crashed, and `HeartbeatLost` marks the latter.

## Leader election problems

**What you see.** No leader, no maintenance, or a stale leader on
`/admin/leader`.

```sql
SELECT ml.*, ml.expires_at >= clock_timestamp() AS lease_live
FROM {schema}.maintenance_leader ml;
```

**Fix.**

- Start at least one worker with a direct DSN. Election runs every heartbeat.
- If the lease lapsed and nobody takes it, check `election-attempt-failed` and
  the role's grants on the lease table. Recovery needs no privilege over the
  old leader's session.
- If the log shows `leader-resigned-unassumable`, the pod won but could not
  open its leader connections; the hand-back worked, and a peer takes over.
  Fix that pod's connection budget or credential factory.
- If the log shows `leader-advisory-lock-refused`, a managed Postgres refused
  the courtesy advisory lock. Leadership continues on the lease row; grant
  `EXECUTE` on `pg_try_advisory_lock` to restore roll protection.
- Each schema has its own leader row. Verify `TASKQ_SCHEMA_NAME` is identical
  across workers.

## Admin UI will not load

**What you see.** `taskq ui serve` exits with `RuntimeError`, or the UI loads
with stale data.

Causes:

| Cause | Signal |
|---|---|
| auth fail-closed | `RuntimeError: admin UI requires auth_dependency` |
| missing extra | `taskq-py[fastapi]` not installed |
| health token missing | startup fails closed outside dev |
| no Redis | the badge reads polling mode |

**Fix.**

- For local development, set `TASKQ_ENVIRONMENT=development`.
- In production, pass `auth_dependency`, use an SSO backend, or set
  `TASKQ_ADMIN_UI_REQUIRE_AUTH=false` behind a reverse proxy.
- Set `TASKQ_REDIS_URL` for live progress, or accept polling mode. Polling is
  fully functional.
- Install the extra: `pip install 'taskq-py[fastapi]'`.
- Set `TASKQ_HEALTH_TOKEN`, or set `TASKQ_HEALTH_REQUIRE_TOKEN=false` behind a
  network policy.

## Rate limits are not enforced

**What you see.** Limits do not apply, jobs are denied unexpectedly, jobs fail
terminally with `RateLimitBucketKindConflictError`, or state differs across
workers.

Check the bucket and slot state:

```sql
SELECT bucket_name,
       count(*) FILTER (WHERE job_id IS NOT NULL) AS held,
       count(*) FILTER (WHERE job_id IS NULL) AS free,
       count(*) AS total
FROM {schema}.reservation_slots GROUP BY bucket_name;

SELECT id, actor, rate_limit_blocked_count, scheduled_at
FROM {schema}.jobs
WHERE status = 'scheduled' AND rate_limit_blocked_count > 0
ORDER BY rate_limit_blocked_count DESC
LIMIT 50;
```

Causes:

| Cause | Fix |
|---|---|
| Redis unavailable | check `TASKQ_REDIS_URL`; the Postgres fallback keeps limits working more slowly |
| missing `redis` extra | `pip install 'taskq-py[redis]'` |
| memory backend | use `redis` or `postgres` for a multi-worker fleet |
| primitives not registered | register them before the worker starts |
| name used by two primitive kinds | rename one; a name collision fails terminally |
| slots out of sync | call `sync_slots()` and verify the rows |

A denial writes no event or attempt row. The aggregated
`rate_limit_blocked_count` on the job row is how much contention that job has
absorbed. A denial reschedules until capacity frees or `schedule_to_close`
passes.

Set `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error` to make broken slot rows
refuse startup instead of serving green health checks.

## Worker will not start

Read stderr first. Startup refusals print a clean message naming the cause.

| Failure | Meaning |
|---|---|
| `UndefinedTableError` | migrations not applied |
| import error | `--actors module:attr` does not resolve |
| `MissingProvider` / `ScopeViolation` / `DependencyCycle` | DI validation failed |
| `ActorConfigDriftList` | stored `metadata` differs from the registered actor |
| `RateLimitSynchronizationError` | strict sync policy on and buckets or slots could not be published |
| `ActorQueueCoverageError` | strict coverage policy on and this worker does not consume a queue its actors route to |
| `ActorQueueAssignmentDriftError` | strict drift policy on and a code queue literal disagrees with the stored assignment |
| lease or timing invariant | a setting fails cross-field validation |

Diagnose with:

```bash
taskq migrate status
taskq actor-config list
taskq actor-config diff --actors myapp.actors:registry
```

**Fix.**

- Apply migrations, then restart.
- Fix the registry reference or the DI graph.
- For `ActorConfigDriftList`, deploy one pod with
  `--force-update-actor-config`, then deploy the rest without it. Never leave it
  set. A capacity change alone does not need it; use
  `taskq actor-config set`.
- For queue coverage or drift refusals, either align `TASKQ_QUEUES` and the code
  literals with the stored assignment, move the actor with
  `taskq actor-config move-queue`, or return the policy to `warn` for a
  deliberately split fleet.
- For rate-limit sync failures, fix the bucket or slot rows named in the
  message, then restart. The boot sync is idempotent.
- For timing invariants, run the lease arithmetic and adjust.

## Performance is poor

**What you see.** Low dispatch throughput, high job latency, or database CPU
and lock contention.

```sql
SELECT j.actor,
       COALESCE(j.queue_override,
                CASE WHEN j.assignment_routed
                     THEN COALESCE(ac.queue, j.queue)
                     ELSE j.queue END) AS queue,
       j.status,
       count(*) AS cnt
FROM {schema}.jobs j
LEFT JOIN {schema}.actor_config ac ON ac.actor = j.actor
WHERE j.status IN ('pending','scheduled','running')
GROUP BY j.actor, 2, j.status ORDER BY cnt DESC;

SELECT j.actor, count(*) AS in_flight, ac.max_concurrent
FROM {schema}.jobs j JOIN {schema}.actor_config ac ON j.actor = ac.actor
WHERE j.status = 'running'
GROUP BY j.actor, ac.max_concurrent ORDER BY in_flight DESC;
```

**Fix.**

- Set `TASKQ_DISPATCH_OVERSAMPLE=1` when there is no identity key and a single
  producer.
- Raise dispatcher or heartbeat pool sizes only when checkout timeouts appear.
- Tune the actor's `max_concurrent` to the downstream's real capacity.
- Switch multi-tenant queues to `round_robin` and set `fairness_key` on every
  enqueue.
- Move CPU-bound work off the event loop with `run_in_executor`.
- Add worker processes for throughput. Use a unique health socket per process
  on one host.

A rising dispatch duration with flat process duration points at the database.
A rising process duration points at the actor.

## Worker hangs or shutdown wedges

**What you see.** The process is alive but stops dispatching, or ignores
`SIGTERM`. `/ready` returns `503` with a stale-loop reason.

The watchdog logs `worker-watchdog-trip` at critical, dumps live tasks, and
exits with code 2. Leases expire and the reclaim sweep recovers in-flight jobs.

Get the task stacks:

```bash
kill -USR2 <worker-pid>
```

Or, when `TASKQ_HEALTH_TASKS_ENABLED=true`:

```bash
curl --unix-socket /tmp/taskq_health_<pid>.sock http://localhost/tasks
```

The dump names what each task waits on. It is privileged and off by default;
enabling it also sets the socket mode to `0600`.

**Fix.**

- Move blocking work off the event loop.
- If trips happen under legitimate load, raise `TASKQ_WATCHDOG_LOOP_LAG_BUDGET`
  or `TASKQ_WATCHDOG_STALE_FLOOR` rather than disabling the watchdog. Keep the
  configured loop's staleness budget above the command timeout plus its loop
  period: `TASKQ_DISPATCHER_COMMAND_TIMEOUT + period` must be less than
  `max(period × TASKQ_WATCHDOG_TICK_GRACE_FACTOR, TASKQ_WATCHDOG_STALE_FLOOR)`.
  See the [configuration reference](configuration/reference.md#validation-rules)
  for the startup validation rule.
- Make sure the supervisor restarts on any non-zero exit.

## Logs look healthy but nothing runs

Logs are not a liveness signal. A worker can emit clean telemetry while its
consumer loops are parked, it has isolated, it holds no leader role, or its
capacity is zero.

Use the database:

```sql
SELECT id, hostname, pid, queues, last_seen_at,
       clock_timestamp() - last_seen_at AS stale_for
FROM {schema}.workers ORDER BY last_seen_at DESC;

SELECT status, count(*) FROM {schema}.jobs
WHERE finished_at > clock_timestamp() - interval '5 minutes'
GROUP BY status;
```

Re-run the second query a minute later. Unchanged counts mean no progress,
whatever the logs say.

**Fix.**

- Stale or missing worker rows: restart the process and check heartbeats.
- Fresh workers but no progress: work through the pending and scheduled
  sections above.
- `max_concurrent = 0`: drain mode. Restore a positive value.
- `max_concurrent` unexpectedly `NULL`: stored rows win under operator
  ownership. Audit with `taskq actor-config diff` and set the value, or use code
  ownership.
- Queue mismatch: align `TASKQ_QUEUES` and set
  `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error`.
- Alert on `max(clock_timestamp() - last_seen_at)` and completion throughput,
  not on log volume.

## A job chain stops after one link

**What you see.** A sweep or self-chaining job completes its first link and no
successor row appears. The page's item jobs are `succeeded`; the page itself
may be `failed`, exposing the error in the selected `status` and `error_class`
columns (for example `SingletonCollisionError` or `MaxPendingExceededError`),
or `succeeded` when it returned without enqueuing a successor. The destination
stops growing, and either no new job is created or `enqueue_deduplicated`
appears for the successor key.

**What to check.**

The first query lists recent jobs for the chaining actor. It has no
actor-leading, `created_at`-ordered index over the retained table, so it walks
and sorts retained terminal history; run it off-peak or against a replica, or
replace the actor filter with a genuinely selective predicate such as a known
job id or idempotency key. The second query inspects the root lineage:

```sql
SELECT id, status, attempt, max_attempts, error_class,
       idempotency_scope, idempotency_key, created_at, finished_at
FROM {schema}.jobs
WHERE actor = 'refresh_sweep'
ORDER BY created_at DESC
LIMIT 20;

-- Served by jobs_metadata_gin_idx: containment matches live and terminal descendants.
SELECT actor, status, parent_id, idempotency_key, error_class
FROM {schema}.jobs
WHERE metadata @> jsonb_build_object('root_job_id', '<root-job-id>')
ORDER BY created_at DESC
LIMIT 200;
```

The containment form `metadata @> ...` is served by `jobs_metadata_gin_idx`, a
GIN index over `metadata` with `jsonb_path_ops`; `metadata->>'root_job_id' = ...`
equality is not served by that index, and a `created_at` window does not bound
the scan. The containment query matches every descendant row carrying the
marker, both live and terminal. The root row itself has no `root_job_id`
metadata marker (its lineage `root_job_id` is `None`), so the first query or
the job detail view returns it, not this descendant query.

Also search logs for `enqueue_deduplicated` on the successor key and check
`taskq_enqueue_dedups_total`; a terminal hit logs at `WARNING` and sets
`deduplicated_onto_terminal` on the returned handle.

Causes:

| Cause | Signal |
|---|---|
| Successor key repeats the previous link (a constant key, or a cursor-only key when the cursor stalls) | `enqueue_deduplicated`, `was_existing=True`, no next link; key on run identity plus the advancing link ordinal, never the cursor |
| A chain-wide `identity_key` under `unique_for` on the chained page actor | successor reuses its parent's identity and dedups against that still `running` parent because default `unique_states` includes `running`; the chain ends at link one |
| `singleton=True` on the chained page actor | successor enqueue raises `SingletonCollisionError`; never put singleton on the chained page actor |
| `max_pending` on the chained page actor | successor enqueue raises `MaxPendingExceededError` once the queue is full; cap the leaf actor instead |
| Page logs `capped` or `truncated` and returns normally | job is `succeeded` because the body returned; a full page must enqueue its successor immediately |

**Fix.**

- Make a full page enqueue its successor immediately with a key that includes
  the advancing link ordinal; make a short page the only terminator. See
  [Sweep Patterns: Idempotency by role](sweeps.md#idempotency-by-role).
- Keep `singleton` off the chained page actor, and do not reuse the parent's
  `identity_key` for a successor under `unique_for`; use ordinal idempotency
  keys instead. Use an application run guard. For client-started roots, a
  root-only `unique_for` window can suppress duplicate client enqueues, but it does not
  guard cron fires. See
  [Single-flight the chain](sweeps.md#single-flight-the-chain).
- Move `max_pending` from the chained actor to the leaf, with capacity set as
  described in [Capacity ownership](ops.md#capacity-ownership).
- Fail at the link ceiling instead of returning success when a cursor stops
  advancing. See
  [Runaway bounds and `max_pending`](sweeps.md#runaway-bounds-and-max_pending).

## A sweep reports green but nothing moves

**What you see.** Sweep pages and item jobs are all `succeeded`, failure counts
stay at zero, and the eligible population or destination does not change.

**What to check.**

Compare progress, not job status: count the eligible population and the rows
refreshed or emitted, and inspect recent page payloads for a repeating cursor:

```sql
SELECT id, status, payload->>'cursor' AS cursor,
       payload->>'link' AS link, created_at, finished_at
FROM {schema}.jobs
WHERE actor = 'refresh_sweep'
ORDER BY created_at DESC
LIMIT 20;

SELECT actor, status, count(*) AS jobs,
       count(*) FILTER (WHERE finished_at > clock_timestamp() - interval '5 minutes') AS finished_5m
FROM {schema}.jobs
WHERE actor IN ('refresh_sweep', 'refresh_item')
  AND (finished_at IS NULL OR finished_at > clock_timestamp() - interval '1 hour')
GROUP BY actor, status ORDER BY actor, status;
```

Causes:

| Cause | Signal |
|---|---|
| Cursor column is written by the walk (for example ordering by `last_synced_at` that leaves update) | full page on every link, completed rows re-served or skipped, chain never reaches a short page |
| Cursor predicate or ordering is wrong, so the same page repeats | `payload->>'cursor'` repeats while `link` advances; the link ceiling, if any, eventually raises |
| Successor deduplicates onto a terminal row | `was_existing=True` and `deduplicated_onto_terminal=True`, terminal `enqueue_deduplicated` `WARNING`, `taskq.enqueue.dedups` rising |
| Per-item enqueue faults are swallowed and the page returns success | no child rows and no failure rows for skipped items |
| A page chains work its own leaves have not yet excluded | successor re-reads the unchanged head and re-issues the same item enqueues, burning page capacity without adding coverage; this pass must be cron-paced |

**Fix.**

- Cursor on an immutable column such as `(created_at, id)` or a frozen run
  snapshot, not on a column the walk writes. See
  [Keyset paging over a column the walk does not write](sweeps.md#keyset-paging-over-a-column-the-walk-does-not-write).
- Order the writes inside a page: fan out items first, enqueue the successor
  last, and keep the successor enqueue outside per-item `try` blocks. See
  [Cursor-advance ordering](sweeps.md#cursor-advance-ordering) and
  [Per-item fault isolation](sweeps.md#per-item-fault-isolation).
- Key each item and successor so a page retry deduplicates its own earlier
  enqueues while a new run or link cannot collide with completed work. Inspect
  `was_existing` and `deduplicated_onto_terminal` on enqueue results. See
  [Version components that do not version](sweeps.md#version-components-that-do-not-version).
- If the next pass's query returns the same rows until its leaves finish, do
  not self-chain. Size the page to the period, exclude in-flight rows, and
  alert on eligible depth. See
  [When a sweep legitimately cannot chain](sweeps.md#when-a-sweep-legitimately-cannot-chain).

## A cancelled job's work never reprocesses

**What you see.** A cancelled job is retried by re-enqueueing the same business
key, and the enqueue returns the old handle with `was_existing=True` and
`deduplicated_onto_terminal=True`. No new job appears, or a new enqueue keeps
landing on the cancelled row.

**What to check.**

Inspect the cancelled row and the key it holds:

```sql
SELECT id, actor, status, idempotency_scope, idempotency_key,
       identity_key, attempt, max_attempts, error_class,
       cancel_requested_at, finished_at
FROM {schema}.jobs
WHERE actor = 'extract'
ORDER BY created_at DESC
LIMIT 20;

SELECT id, actor, status, idempotency_scope, idempotency_key, finished_at
FROM {schema}.jobs
WHERE idempotency_scope = '<scope-from-the-row>'
  AND idempotency_key = 'extract:file_123'
ORDER BY created_at DESC
LIMIT 20;
```

The first query is an actor history: with no actor-leading, `created_at`-ordered
index over the retained table, it walks and sorts retained terminal history.
Run it off-peak or against a replica, or replace the actor filter with a
genuinely selective predicate such as a known job id or the idempotency key
lookup below. Use the scope from the first query, or `''` for the global
scope. The scope predicate narrows the second lookup to the intended run and
enables a selective `(idempotency_scope, idempotency_key)` index lookup.

Look for a terminal `enqueue_deduplicated` `WARNING` naming the cancelled status
and a rising `taskq_enqueue_dedups_total`. A cancelled job also records its
cancellation in `job_events`, but `job_events` rows are deleted after
`TASKQ_EVENT_RETENTION_PERIOD` (7 days by default, regardless of parent-job
status), while cancelled job rows stay in the hot `jobs` table for 30 days by
default. Beyond the event horizon, the durable row fields already selected
(`status`, `error_class`, `cancel_requested_at`, `finished_at`) remain as
evidence.

**Why.**

`idempotency_key` has no status predicate: it collides with a row in any status,
including `cancelled`, until the daily prune moves that row to `jobs_archive`
(30 days by default for cancelled jobs). `unique_for` is different: its default
`unique_states` does not include `cancelled`, so a cancelled row does not hold a
`unique_for` window. A key that includes `updated_at` or another field the
handler would advance has the same trap: a job cancelled before it ran never
advanced the field, so every re-enqueue computes the same key.

**Fix.**

- To re-run the same row, use `TaskQ.retry_job(job_id)`, the admin Retry
  button, or `taskq job retry`. Every terminal status, including `cancelled`,
  is a valid source; the call returns `False` when the row already has a
  redriven dead-letter episode. Workflow nodes go through the workflow retry
  door, and a cancelled workflow run needs a new run instead.
- To enqueue a new row, use a new scope, key, or generation that the cancelled
  row cannot own (for example `idempotency_scope=f"{run_id}:retry-1"`), and do
  not key on a field the handler writes. See
  [Version components that do not version](sweeps.md#version-components-that-do-not-version).
- Check `deduplicated_onto_terminal` or the terminal `enqueue_deduplicated`
  `WARNING` at the call site so a reprocessing attempt cannot look successful.

## Worker refuses wire operations after a fork

A forked child that touches a TaskQ pool, connection, or Redis client raises
`ForkedInheritedProcessError` before any bytes reach the socket. The parent
keeps running and logs `fork-detected-in-worker-process`.

Two processes sharing one connection corrupt both protocol state machines, so
the guard refuses instead.

**Fix.** Do not use TaskQ from the forked child. Hand results back to the
parent, or enqueue a follow-up job. Prefer `asyncio.to_thread` or a process pool
created after `TaskQ.open()` over forking a live worker.

## Doctor reports a traffic finding

`taskq doctor` can report `STARVED`, `STRANDED WORK`, `OVERPROVISIONED`,
`SLOW DRAIN`, or `CRON LAG`. These come from the insights layer over a
24-hour window. Doctor also reports retiring queues with their blocker
breakdowns and the CLI remedies; those findings are read-only.

| Finding | Meaning | Fix |
|---|---|---|
| `STARVED` | utilization above twice one claim wave, or oldest due age far past the clean p95 | add workers or raise actor caps |
| `STRANDED WORK` | pending work that cannot progress | follow the stranded-jobs runbook |
| `OVERPROVISIONED` | live workers, no due depth, fewer completions than workers over the window | consolidate after three windows |
| `SLOW DRAIN` | the drain estimate exceeds the window | add capacity or slow the producer; a no-traffic window has no estimate |
| `CRON LAG` | fires exceeded clearance in two windows, or outstanding exceeds demonstrated clearance | slow the schedule or add capacity |

A paused queue reads `PAUSED`, never one of these. Pause grows depth by design.
See [Insights](insights.md) for the raw reads.

## A tenant's jobs stall

One `fairness_key`'s jobs sit pending while other tenants drain, or
`taskq_queue_partition_denials_total` climbs.

The queue has a per-partition budget (`queues.max_concurrent_per_key`) and that
tenant is at it, or a worker's tracked-partition guardrail refused a new
partition. The counter's `reason` label separates them:

- `concurrency`: the partition budget is fully held. This is capacity, not a
  fault.
- `key_capacity`: the worker is at `TASKQ_MAX_PARTITION_RESERVATIONS` with no
  idle partition to evict.

```bash
taskq queues get <queue>
taskq queues partitions <queue> --limit 50
```

A partition row at its budget is the saturated tenant. `held` can exceed the
budget after a shrink because live surplus finishes; only `in_cap` suppresses
new claims.

Watch two warnings:

- `queue-fairness-key-ignored-on-strict-fifo`: the queue is not `round_robin`,
  so keys and budgets are inert.
- `queue-round-robin-unkeyed-claims`: producers send no `fairness_key`, so all
  such rows share one partition.

**Fix.**

- Raise the budget with
  `taskq queues set-max-concurrent-per-key <queue> --max-concurrent-per-key N`.
- Clear it with `--clear`.
- Set `round_robin` first if the queue is `strict_fifo`, and clear the budget
  before switching back.

## Related documentation

- [Sweep Patterns](sweeps.md): page, fan-out, and cursor-chain sweeps, their
  idempotency rules, and progress checks.
- [Operations](ops.md): sizing, timeouts, and the preventive footgun list.
- [Runbooks](runbooks.md): alert response procedures.
- [Configuration](configuration.md): every setting.
- [Observability](observability.md): metrics and log events.
