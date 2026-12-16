# Troubleshooting

A symptom-first reference for common TaskQ problems. Each entry covers what
you see, how to confirm it, and how to fix it. Replace `{schema}` in SQL with
your `TASKQ_SCHEMA_NAME` (default `taskq`).

## Jobs stay pending

**What you see.** Pending rows accumulate and no worker claims them.

**What to check.**

```sql
SELECT queue, actor, count(*) AS cnt
FROM {schema}.jobs WHERE status = 'pending'
GROUP BY queue, actor ORDER BY cnt DESC;
```

Then check each possible blocker:

```sql
SELECT actor, queue, max_concurrent, max_pending
FROM {schema}.actor_config ORDER BY actor;

SELECT name, mode, max_concurrent, paused_at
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
| queue paused | `queues.paused_at` is set |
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
SELECT actor, queue, status, count(*) AS cnt
FROM {schema}.jobs WHERE status IN ('pending','scheduled','running')
GROUP BY actor, queue, status ORDER BY cnt DESC;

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
  staleness budget above `TASKQ_DISPATCHER_COMMAND_TIMEOUT`.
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
24-hour window.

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

- [Operations](ops.md): sizing, timeouts, and the preventive footgun list.
- [Runbooks](runbooks.md): alert response procedures.
- [Configuration](configuration.md): every setting.
- [Observability](observability.md): metrics and log events.
