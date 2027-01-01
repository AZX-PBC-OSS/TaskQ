# Scaling

TaskQ scales along three axes, each with a different knob:

- **Vertical:** more concurrency in one process, bounded by the connection
  budget.
- **Horizontal:** more worker processes against the same Postgres.
- **Queue and actor limits:** caps and dispatch modes that change throughput
  without adding processes.

Use this page to choose the axis. The detailed knob tables live in the guides
linked from each section.

## Vertical sizing and the connection budget

Every worker opens up to four pools plus dedicated connections:

| Resource | Size | DSN | Grows with |
|---|---|---|---|
| `dispatcher_pool` | 4 (`TASKQ_DISPATCHER_POOL_SIZE`) | direct | fixed |
| `heartbeat_pool` | 4 (`TASKQ_HEARTBEAT_POOL_SIZE`) | direct | fixed |
| `worker_pool` | `int(max_concurrency * 1.5)` | pooled | `TASKQ_MAX_CONCURRENCY` |
| slot pool (conditional) | `max_concurrency + 1` | direct | only when a loop-scope `asyncpg.Connection` is registered and `max_concurrency > 1` |
| notify | 1 | direct | fixed; `LISTEN` cannot be pooled |
| leader | 1 | direct | fixed, on every election-enabled worker |
| leader monitor and cron | 2 | direct | only on the elected leader |

Other processes also hold connections: a standalone `taskq ui serve` holds a
pool of at most 4 connections, each `TaskQ` client in a web pod holds a pool
of at most 5, and a workgroup supervisor holds `health_workers + 1` for its
child health checks. Credential rotation briefly overlaps two pool
generations, so allow up to twice those numbers during the swap.

`TASKQ_MAX_CONCURRENCY` is the only term that changes the pool arithmetic.
Raising it increases the worker pool and, on the slot-pool path, the slot
pool. The 1.5 factor leaves headroom for terminal writes that land just after
a job finishes.

### Fleet sizing table

The table uses `compute_connection_budget()`'s formula: direct connections are
`workers * (dispatcher + heartbeat + 2) + 2`, pooled connections are
`workers * int(max_concurrency * 1.5)`. Steady state, no slot pool, no
application pools.

| Profile | Workers | `TASKQ_MAX_CONCURRENCY` | Postgres connections | Rolling-deploy peak |
|---|---|---|---|---|
| Small | 2 | 4 | 34 (22 direct + 12 pooled) | ~68 |
| Medium | 5 | 8 | 112 (52 direct + 60 pooled) | ~224 |
| Large | 10 | 16 | 342 (102 direct + 240 pooled) | ~684 |

Large profile worked out: direct `10 * (4 + 4 + 2) + 2 = 102`, pooled
`10 * int(16 * 1.5) = 240`, total `342`. On the slot-pool path the same
fleet needs 512 direct connections.

Two rules that matter at fleet size:

- **Plan for a rolling deploy.** A new fleet starts before the old one
  drains, so size `max_connections` for roughly twice steady state.
- **Use PgBouncer above 80 total connections.** `compute_connection_budget()`
  reports `pgbouncer_recommended` at that point and the worker logs the
  budget at startup. Route only `TASKQ_PG_DSN_POOLED` through transaction
  mode; dispatcher, heartbeat, notify, and leader connections need direct
  sessions.

See [Configuration](configuration.md) for the derived values and
[Operations](ops.md) for the full sizing procedure.

## Horizontal scaling

Workers are stateless. Dispatch claims rows with `FOR UPDATE SKIP LOCKED`, so
N workers against the same database never claim the same job. Adding
processes is the main scaling lever.

### One leader per schema

Only one worker per schema holds the maintenance leader lease. The lease
lives in `{schema}.maintenance_leader`, and the courtesy advisory lock name is
schema-qualified, so each schema in a shared database elects its own leader.

Followers are not idle replicas. Every worker dispatches and runs jobs.
Leadership gates only the maintenance loops: lock reclaim, deadline sweeps,
scheduled promotion, cron, prune, and archive expiry. Followers park the prune
and archive-expiry loops with no timers and no missed-fire warnings, and a
leader waiting between fires parks immediately on demotion. If a daily fire
falls inside the failover window (resolved leader lease plus heartbeat interval
plus twice the dispatcher command timeout plus twice the larger of reload
factory timeout and Postgres connect timeout, plus the observed pre-promotion
takeover-recovery duration; 120 s at the defaults when no recovery ran), the
next leader catches it up and logs an INFO
`prune-fire-catchup` or
`archive-expiry-fire-catchup` event; a longer leaderless gap waits for the next
scheduled fire once no retry debt remains. A failed or demotion-cut attempt
arms the intra-day backoff ladder (60 s doubling, capped at 30 minutes), a
follower stay shorter than the longer of the failover window and that cap
preserves the debt, and the same pod regaining leadership finishes the
unfinished day at its backoff wake. A drain cut by a shutdown signal,
either the graceful shutdown start (rolling deploys and self-isolation arm
it first, and the worker hands over leadership on it before the final
shutdown event) or the final worker-wide shutdown, leaves the day
unstamped, arms no retry, and logs `prune-drain-cut-shutdown` or
`archive-expiry-drain-cut-shutdown` at INFO; a drain cut by demotion
outside a shutdown leaves the day unstamped and logs
`prune-drain-cut-demotion` or `archive-expiry-drain-cut-demotion` at
WARNING.

Failover from a leader that dies without a graceful stop is bounded by
`TASKQ_LEADER_LEASE + TASKQ_HEARTBEAT_INTERVAL` (40 s + 10 s at the defaults),
because the lease is renewed every heartbeat. A graceful stop hands the lease
back before the drain finishes.

### Run several workers from one supervisor

When one host should run several workers with different queue subscriptions
or concurrency budgets, use the workgroup supervisor. It starts N
`taskq worker` processes from one TOML file. See
[Workgroups](workgroups.md).

The supervisor owns three things:

- **Restarts.** A failed child restarts with exponential backoff from 0.5 s,
  capped at 30 s. Ten restarts within 60 s latch give-up for that child and
  log a critical event; restart the workgroup to recover it.
- **Drain.** On `SIGTERM` the supervisor forwards the signal to every child,
  waits `shutdown_grace`, then kills stragglers. The default of 100 s covers
  the 87 s clean-exit floor at the defaults.
- **Health checks.** Optional per-child liveness reads the `workers` table. A
  child whose heartbeat is older than `stale_after` (default 60 s) is killed
  and replaced.

## Queue-level throughput

Before adding processes, check whether a cap or an ordering rule is the
bottleneck.

### Dispatch modes

Queue mode is a column on `{schema}.queues`, default `strict_fifo`. On a
strict-FIFO queue, `fairness_key` is stored and ignored. `round_robin`
interleaves fairness cohorts (usually tenant ids), so one tenant's backlog
cannot starve the others. Nothing creates `queues` rows automatically. Set the
mode with `taskq queues set-mode <queue> round_robin`; a raw `UPDATE` against
a missing row affects zero rows.

Jobs enqueued without a `fairness_key` fall into one cohort, where round-robin
behaves like FIFO.

### Caps

| Cap | Scope | Strictness | When a change lands |
|---|---|---|---|
| `@actor(max_concurrent=N)` | actor, fleet-wide | best-effort damper | immediately; dispatch re-reads `actor_config` every round |
| `@actor(max_pending=N)` | actor, enqueue side | hard rejection (`MaxPendingExceededError`) | within seconds; producers cache the count for up to 5 s |
| `taskq queues set-max-concurrent` | queue, fleet-wide | strict leased slots | immediately; the control notification re-reads the cap fleet-wide |

The `max_pending` cache is what keeps the cap cheap: a producer recounts the
actor's pending depth at most once per TTL instead of on every enqueue. Both
cap surfaces are live, so `taskq actor-config set` propagates without a
redeploy. See [Rate limiting](rate-limiting.md).

### Dispatch oversample

`TASKQ_DISPATCH_OVERSAMPLE` (default 2) multiplies the number of candidates
each dispatch query gathers per actor. The default tolerates about 50% duplicate
identity keys. Set it to 1 when the workload has no `identity_key` and a
single producer. Size it at or above the number of dispatchers that routinely
poll the same actor and queue.

When a dispatch round finds its whole candidate window locked, it expands the
window geometrically up to 8x while claimable rows remain. The setting governs
the steady state so the common case avoids that expansion.

### The rate-limit admission path

Worker-side rate-limit acquires (token bucket or sliding window) run on the
worker pool, after the claim and before the actor body. A denial snoozes an
already-claimed job.

Acquires use bounded row-lock budgets:
`TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` and
`TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS`, both 5000 ms by default. Widening one
raises the derived command timeout bound to `budget / 0.8`.

Admission row-lock traffic shares the pooled DSN with job queries, so size
that side for both. The dispatcher pool carries no admission acquires.

When Redis is unavailable, admission falls back to Postgres
(`TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED=true` by default), which is why those
row-lock bounds exist. Keyed reservations and keyed rate limits have
per-process guardrails: `TASKQ_MAX_KEYED_RESERVATIONS` and
`TASKQ_MAX_KEYED_RATE_LIMITS`, 10000 each by default. The guardrail does not
scale with replica count.

## Storage at scale

Postgres is the only job store. Redis is optional and only carries real-time
progress fanout in the admin UI; it never holds job state.

### Event volume

`job_events` records every state transition and feeds the crash-reclaim feed,
so its volume tracks fleet activity. Plain Postgres is the default.

With `TASKQ_TIMESCALEDB_HYPERTABLES=true`, three retention tables become
hypertables: `job_events`, `jobs_archive`, and `job_attempts_archive`.
On `timescale-tsl`, retention policies drop whole chunks; `timescale-apache`
keeps row-level retention. Chunk intervals derive from the retention setting
as `retention / 4`, clamped to between 1 and 30 days. See
[TimescaleDB](timescaledb.md).

### Sweep throughput

Every repair loop writes in bounded, committed batches. Sweeps transition at
most `2 * event_writer_batch_size` rows per call and drain at most
`TASKQ_SWEEP_DRAIN_BATCHES` (default 8) batches per 30 s tick. That bound is
the fleet's crash-recovery throughput ceiling. See
[Maintenance sweeps](maintenance-sweeps.md).

Do not add workers to escape a stalled sweep. Extra workers consume
`pending` jobs faster but promote and reclaim nothing.

### Retention defaults

| Data | Default retention | Schedule |
|---|---|---|
| `job_events` | 7 days (`TASKQ_EVENT_RETENTION_PERIOD`) | one 10000-row batch per leader tick |
| Idle keyed rows | 1 hour (`TASKQ_KEYED_ROW_RECLAIM_PERIOD`) | one 256-row batch per table per tick |
| Succeeded jobs | 30 days (`TASKQ_PRUNE_RETENTION_SUCCEEDED`) | daily at 03:00 UTC into `jobs_archive` |
| Cancelled jobs | 30 days (`TASKQ_PRUNE_RETENTION_CANCELLED`) | daily at 03:00 UTC |
| Failed, crashed, abandoned jobs | 90 days (`TASKQ_PRUNE_RETENTION_FAILED`, `TASKQ_PRUNE_RETENTION_ABANDONED`) | daily at 03:00 UTC |
| `jobs_archive` | 365 days (`TASKQ_ARCHIVE_RETENTION_PERIOD`) | daily at 04:00 UTC |

Per-actor `retention_days` metadata can shorten the hot-table dwell for
high-volume actors.

Hot-table dwell is a storage tradeoff. Deeper terminal history costs heap,
VACUUM, index, and scan budget without changing claim semantics, and
shortening it couples to `idempotency_key` lifetime and `job_events`
retention. For the full cost inventory, the couplings, and a copyable lower
hot-table footprint preset, see
[Storage planning and hot-table retention](configuration.md#storage-planning-and-hot-table-retention).

## One big worker or several small ones?

Horizontal scale has fixed costs. A single larger worker pays each one once.

| Signal | Favor one big worker | Favor several small workers |
|---|---|---|
| Shutdown tails | Every process pays a roughly 42 s bounded-close tail. One process pays it once. | Long-running or crash-prone actors: one wedged child takes down its own concurrency, not the fleet's. |
| Postgres failover | The worker self-terminates after `max_heartbeat_failures + 1` consecutive failed beats, so every replica restarts at once. Fewer replicas means a smaller restart herd. | Fault isolation matters more than herd size. |
| Connections | One process at `max_concurrency=16` holds the same pooled count as two at 8, with fewer fixed direct connections. | Independent queue subscriptions and per-group rolling deploys. |
| Lease floor | The lease floor is fixed per process, so it does not shrink with replica count. | Spreading workers does not change the heartbeat arithmetic. |
| Density | Sub-second timing budgets need headroom; co-tenant CPU pressure causes false watchdog trips. | Assign busy work to dedicated low-concurrency workers and keep timing budgets quiet. |

Budget CPU and memory headroom before widening concurrency. On a shared host,
tight timing budgets turn neighbor load into false alarms.

## Scaling checklist

Work down the list; each step is cheaper than the next.

1. **Read the bottleneck first.** Compare
   `taskq_worker_active_jobs / taskq_worker_max_concurrency` with
   `taskq_jobs_oldest_pending_age_seconds`. High utilization with a climbing
   age means capacity. Low utilization with a climbing age means a cap, an
   unserved queue, or a promotion stall, and more workers will not help.
2. **Turn knobs in order of cost.** The actor's `max_concurrent` damper
   (`taskq actor-config set`, live), then queue mode and `fairness_key` for
   head-of-line blocking, then `TASKQ_DISPATCH_OVERSAMPLE`, then
   `TASKQ_MAX_CONCURRENCY` (restart required), then more replicas.
3. **Check queue depth beside live workers.** `taskq_queue_depth` counts
   pending and scheduled jobs per queue; `taskq_queue_live_workers` comes from
   the same sample. Depth with no live workers is an unserved queue, not a
   capacity shortage. Check the `taskq_maintenance_leader_*` family for a
   stalled sweep before concluding the fleet is too small.
4. **Redo the connection arithmetic at every fleet change.** Include the
   rolling-deploy peak and your application's own pools, and compare against
   `max_connections`. Route the pooled DSN through PgBouncer once the total
   passes 80 connections.
5. **Shard by schema when you need a database boundary.** Advisory lock names
   and Redis keys are schema-qualified, so one Postgres database can host
   independent fleets per schema, each with its own leader. Two deployments on
   the same schema name are one fleet by design.
