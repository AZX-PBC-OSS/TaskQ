# Alert runbooks

Each section covers one TaskQ Prometheus alert: what fired, how to confirm it
against the database rather than the metric alone, and how to fix it. For the
backlog alerts, the first question is always whether the fleet is
under-provisioned (add workers) or stalled (fix the sweep or the database;
adding workers makes it worse).

The shipped rules live in
[`src/taskq/contrib/prometheus/rules.yaml`](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/src/taskq/contrib/prometheus/rules.yaml)
and
[`src/taskq/contrib/kubernetes/prometheus_rule.yaml`](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/src/taskq/contrib/kubernetes/prometheus_rule.yaml).
They carry the same alerts.

SQL examples assume the default schema `taskq`; substitute yours. Age checks
use `clock_timestamp()` on the server so they do not depend on your clock.

## TaskQQueueDepthHigh

**What fired.** `max by (actor, queue) (taskq_jobs_oldest_pending_age_seconds) > 900`
for 5 minutes. The oldest pending job for one actor and queue pair has been
ready for more than 15 minutes.

The gauge has actor and queue labels because a queue alone hides misrouting.
Pending and scheduled rows are labeled by their effective routing queue, so a
durable `queue_override` is attributed to its target queue even when `jobs.queue`
carries another placement label. No worker refuses to start when an actor's
declared queue has no consumer, so a misrouted actor piles up rows while every
health check stays green. The alert uses age rather than depth because a deep
queue that drains is healthy throughput.

**How to confirm.**

- A paused queue is excluded from the rule
  (`unless on(queue) (taskq_queue_paused == 1)`). If the alert fires for a
  queue you believed paused, read `taskq_queue_paused{queue="..."}`. `0` or
  absent means the leader does not see it paused, so treat the alert as real.
- Watch `taskq_jobs_oldest_pending_age_seconds{actor="...", queue="..."}`.
  One actor aging while its queue-mates stay flat points at that actor. The
  whole queue rising together points at shared capacity. Read
  `taskq_queue_live_workers{queue="..."}` beside it; zero is the unserved case
  owned by [TaskQQueueUnserved](#taskqqueueunserved).
- The pending head of every actor and queue pair:

  ```sql
  SELECT j.actor,
         COALESCE(j.queue_override,
                  CASE WHEN j.assignment_routed
                       THEN COALESCE(ac.queue, j.queue)
                       ELSE j.queue END) AS queue,
         count(*) AS depth,
         extract(epoch FROM (clock_timestamp() - min(j.scheduled_at)))::int AS oldest_age_s
  FROM taskq.jobs j
  LEFT JOIN taskq.actor_config ac ON ac.actor = j.actor
  WHERE j.status = 'pending' AND j.scheduled_at <= clock_timestamp()
  GROUP BY j.actor, 2
  ORDER BY oldest_age_s DESC;
  ```

- The gauge comes from the leader's `actor_backlog` sampler. If it froze or
  vanished when the incident got worse, the sampler read is the failure.
  Check [TaskQSweepTimeouts](#taskqsweeptimeouts) before trusting it.

**How to remediate.**

1. No live worker subscribes to the queue: add the queue to a worker's
   `TASKQ_QUEUES` and restart it, or start a worker that serves it. The pile
   dispatches once a consumer exists.
2. Live workers exist but drain slowly: add workers or raise
   `TASKQ_MAX_CONCURRENCY` for the fleet that serves the queue.
3. One actor ages while its queue-mates drain: check its `max_concurrent`
   setting or a queue cap set with `taskq queues set-max-concurrent`.
   `taskq queues get <queue>` shows the stored cap. The admin queue page shows
   the cap beside the slots it is spending and a `draining` count for jobs
   still running above it. A draining count that never falls means those jobs
   are not finishing, not that the cap failed to apply.
4. The queue was paused unintentionally, or the work should start again:
   `taskq queues resume <queue>` resumes it. Do not resume a queue that was
   paused on purpose, for a failing downstream, a moving shard, or a
   suspended tenant. See [Pausing a queue](ops.md#pausing-a-queue).
5. Confirm recovery: age falls below the threshold and depth drains.

Do not delete or re-enqueue the pending pile. Those rows are eligible work
and will dispatch in order; re-enqueueing duplicates them.

## TaskQScheduledBacklogGrowing

**What fired.** `taskq_jobs_oldest_due_age_seconds > 300 and
(taskq_jobs_scheduled_count > (taskq_jobs_scheduled_count offset 5m) or
changes(taskq_jobs_scheduled_count[5m]) == 0)` for 5 minutes. A due job has
waited more than 5 minutes while the scheduled count is either higher than it
was 5 minutes ago or has not moved at all. In both cases promotion from
`scheduled` to `pending` is not keeping up.

The count comparison is deliberate. The oldest-due age rises monotonically
for whichever job is currently oldest, even when everything behind it drains
normally, so an age-only rule fires on healthy operation. A scheduled count
that falls as jobs promote and rises as arrivals land is healthy flow. A count
that never moves while a due job ages is a stalled promoter.

`taskq_jobs_scheduled_count` is a label-free twin of
`taskq_jobs_by_status{status="scheduled"}`, sampled by the same leader tick.
Prometheus pairs both sides of a vector comparison only when the label sets
match, so the label-free twin keeps the expression able to fire.

**How to confirm.**

- `taskq_jobs_oldest_due_age_seconds` climbing; `taskq_jobs_scheduled_count`
  rising while `{status="pending"}` stays flat, or not moving at all.
- Jobs due for promotion right now:

  ```sql
  SELECT count(*) FROM taskq.jobs
  WHERE status = 'scheduled' AND scheduled_at <= clock_timestamp();
  ```

  A healthy promotion sweep drives this to zero or near zero every second.

**How to remediate.** Decide under-provisioned versus stalled before changing
replica counts.

- Under-provisioned: queue depth high, oldest-due age low or falling, and
  `taskq_maintenance_leader_sweep_last_success_seconds{sweep_name="scheduled_to_pending"}`
  moving every second. Add workers.
- Stalled: oldest-due age climbing while the scheduled count rises or never
  moves. A stale `last_success` stamp means promotion is not running. A fresh
  stamp with a frozen count means the sweep completes but promotes nothing;
  check [TaskQSweepTimeouts](#taskqsweeptimeouts) and
  [TaskQSweepDegraded](#taskqsweepdegraded). No number of extra workers
  promotes a scheduled job.

## TaskQPromotionStalled

**What fired.** `time() - taskq_maintenance_leader_sweep_last_success_seconds{sweep_name="scheduled_to_pending"} > 120`
for 2 minutes. The promotion sweep has not completed in 2 minutes.

Three cadences are involved: the promotion tick runs every second, the sweep
interval defaults to 30 s, and the readiness check treats three missed sweep
intervals as degraded. This alert uses a fixed 120 s threshold.

**How to confirm.**

- The `last_success` stamp for `scheduled_to_pending` is frozen while the
  process is up, and `taskq_jobs_by_status{status="scheduled"}` climbs.
- Due jobs accumulating:

  ```sql
  SELECT count(*), min(scheduled_at) FROM taskq.jobs
  WHERE status = 'scheduled' AND scheduled_at <= clock_timestamp();
  ```

- The authoritative lease row:

  ```sql
  SELECT worker_id, elected_at, expires_at,
         expires_at >= clock_timestamp() AS lease_live
  FROM taskq.maintenance_leader;
  ```

  Leadership comes from this row. The advisory lock
  `taskq:maintenance_leader:<schema>` is courtesy protection for
  old-release rolls and is never required. An empty table or a lapsed lease
  that no survivor claims points at connectivity, election errors, or missing
  grants on `{schema}.maintenance_leader`. A live lease held by a running
  leader while due jobs accumulate points at sweep timeouts or database
  latency on that leader.

**Clock-domain caveat.** Both sides of the alert's difference are wall clock:
the gauge is stamped from `time.time()` in the leader, and Prometheus's
`time()` is scrape time. A backward clock step makes the expression read
negative until wall time catches up, which mutes the alert for that window. A
forward step can fire it early. The readiness body's maintenance view is
computed from a monotonic clock and is trustworthy through clock corrections.
If a stall is suspected around a clock correction, run the due-jobs SQL and
watch whether the `last_success` timestamp itself moves, and check `/ready`.

**How to remediate.**

1. Check [TaskQSweepTimeouts](#taskqsweeptimeouts) and
   [TaskQSweepDegraded](#taskqsweepdegraded). If either fires, the database
   cannot finish the sweep's batches.
2. Check `{schema}.maintenance_leader.expires_at`. A lapsed lease with no
   successor means surviving pods cannot reach or write the table. Check their
   `election-attempt-failed` logs and the application role's grants.
3. If the lease is live and no sweep timeouts fire, check leader health
   (`sum(taskq_maintenance_leader_is_leader) == 1`) and Postgres latency from
   the leader pod.
4. Confirm recovery: the stamp moves again and the due-jobs count drains.

Do not scale out. Promotion is a leader-side sweep, not worker capacity.

## TaskQSweepTimeouts

**What fired.** `rate(taskq_maintenance_leader_sweep_timeouts_total[5m]) > 0`
for 5 minutes. Sweep batches are hitting deadlines (`TimeoutError`) or
server-side cancels (`QueryCanceledError` from `statement_timeout`), or a
gauge sampler's read did not complete.

The `sweep_name` label tells you which. Deadline names mean aborted sweep
work. Sampler names mean a gauge read failed: `queue_depth`, `backlog_detection`,
`actor_backlog`, `reservation_slots`, `queue_partitions`, `wf_progress`,
`chain_barriers`, `terminal_hooks`, `cancel_pending`, `retry_ladder`,
`ratelimit_buckets`, `queue_paused`, `dead_letter`, and `cron_disabled`. A
dead sampler leaves its gauges stale or absent with nothing else naming the
loss. For example, a dead `actor_backlog` read resolves
[TaskQQueueDepthHigh](#taskqqueuedepthhigh) at the moment the incident is
killing the read.

The deadline names span two families plus two loop-wide names. The dedicated
bounded batch loops are names such as `prune`, `batch_prune`,
`archive_expiry`, `cron`, `stranded_jobs`, `scheduled_to_pending`, and
`queue_caps`. The periodic sweep-tick phases are names such as
`expired_locks`, `deadline_exceeded`, `leaked_slots`, `expired_results`,
`job_events_retention`, `keyed_row_reclaim`, `dlq_prune`, `stale_workers`,
`stale_batches`, and the `wf_*` workflow sweeps. `leader.sweep` is the
whole-tick fallback for a timeout that landed between named sweep phases, and
`process_local_cleanup` is the sweep tick's process-local eviction tail. A
`process_local_cleanup` timeout can fire on a follower as well as the leader:
that tail runs on every worker, so the label names the phase, not the role.

The `dlq_prune` name is the closed-episode prune batch, so a rate under that
label means closed episodes are accumulating.

**How to confirm.**

- `taskq_maintenance_leader_sweep_timeouts_total` rising, labeled by
  `sweep_name`. A sampler name plus an absent or frozen gauge is the
  dead-sampler signature.
- What the sweeping session was doing:

  ```sql
  SELECT pid, state, wait_event_type, wait_event, now() - query_start AS age,
         left(query, 120) AS query_head
  FROM pg_stat_activity
  WHERE query ILIKE '%job_events%' OR query ILIKE '%taskq%';
  ```

  Long `age` with `wait_event_type = 'Lock'` points at a lock pile-up. `age`
  near `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` with no wait event points at
  slowness.

**How to remediate.**

1. Clear a lock pile-up by finding and ending the blocking session
   (`pg_blocking_pids()`). For slowness, check bloat and indexes on
   `job_events` and `jobs`.
2. If the database is genuinely slower than the batch budget, lower the
   batch-size setting for that `sweep_name`: `TASKQ_PRUNE_BATCH_SIZE` for
   `prune` and `archive_expiry`, `TASKQ_EVENT_RETENTION_BATCH_SIZE` for
   `job_events_retention`, or `TASKQ_EVENT_WRITER_BATCH_SIZE` for the
   remaining sweeps. For event-writing sweeps, lower the batch size rather
   than raising `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` past the
   `reclaim_event_visibility_delay` margin, which keeps out-of-order reclaim
   events from being missed.
3. The reduced tier is a degradation ceiling, not a fix. If
   [TaskQSweepDegraded](#taskqsweepdegraded) also fires, the worker has
   latched to smaller batches and the database problem remains.

Foreground schedule bulk drains (`disable_schedules_for_actors`,
`recover_auto_disabled_schedules`, `prune_orphan_schedules`) are excluded from
this counter. They have their own alert:
[Schedule Bulk-Drain Timeouts](#schedule-bulk-drain-timeouts).

## Schedule Bulk-Drain Timeouts

**What happened.** `taskq_schedule_bulk_drain_timeouts_total` (OTel:
`taskq.schedule.bulk_drain_timeouts`) incremented. The label `operation` is
`disable_schedules_for_actors`, `recover_auto_disabled_schedules`, or
`prune_orphan_schedules`. A bounded keyset batch hit a client, statement, or
transaction deadline. Caller cancellation is excluded and logged with
`timeout=false` without incrementing the counter.

**How to confirm.**

- The counter rising for the named operation.
- Logs: `schedule-bulk-drain-aborted` warnings carry `operation`,
  `batch_size`, `statement_timeout_ms`, `batch_elapsed_ms`, `elapsed_ms`,
  `batches_completed`, `committed_affected`, `actor_count`, and
  `actors_sample`, plus `error_type`, `error`, `timeout`, and `sqlstate`.
- Sessions blocking writes on `cron_schedules`:

  ```sql
  SELECT pid, state, wait_event_type, wait_event,
         pg_blocking_pids(pid) AS blockers,
         left(query, 120) AS query
  FROM pg_stat_activity
  WHERE datname = current_database()
    AND query LIKE '%cron_schedules%'
    AND state <> 'idle';
  ```

**How to remediate.**

1. Earlier batches already committed (`committed_affected` in the log). Clear
   any long-held lock on `cron_schedules` or wait for transient contention.
2. Re-run the client call. It converges idempotently over the remaining rows.
3. If `cron_schedules` is legitimately slow, pass a smaller `batch_size`,
   raise `TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS` (default 4000 ms, range
   50 to 86400000), or check table bloat. See
   [Configuration](configuration.md).

## TaskQSweepUnexpectedErrors

**What fired.**
`rate(taskq_maintenance_leader_sweep_unexpected_errors_total[5m]) > 0` for
5 minutes. Prune-family batches (`prune`, `batch_prune`, and `archive_expiry`)
are aborting with an error outside the deadline family: a constraint violation,
a connection reset, or another fault that is not a statement cancel. Expected
archive compatibility misses (an old archive schema that lacks a column or
workflow relation) are handled inside compatibility retry selection: the drain
retries with the compatible shape and the miss increments neither this counter
nor the batch-size breaker. Real failures still increment both. A prune stopped
by this class otherwise looks healthy, because success-path counters do not
move on failure.

**How to confirm.**

- `taskq_maintenance_leader_sweep_unexpected_errors_total` rising, labeled by
  `sweep_name` (`prune`, `batch_prune`, or `archive_expiry`). The
  `prune-failed`, `batch-prune-failed`, and `archive-expiry-failed` log lines
  carry the exception `repr`.
- The counter advances once per counted aborted batch, and the first counted
  abort ends the sweep attempt, so it advances on the retry ladder (60 s
  doubling to a 1800 s cap), not per batch per second.
- The batch-size breaker counts the same real failures, so a simultaneous
  [TaskQSweepDegraded](#taskqsweepdegraded) means the worker latched to the
  reduced tier and still failed.

**How to remediate.**

1. Read the exception class. A `UniqueViolationError` against the archive
   tables usually means duplicate archive targets: a second TaskQ deployment
   writing the same schema, or a partially restored backup.
2. A connection-class error is a database or network incident. The retry
   ladder resumes the drain when the connection returns.
3. Anything else is new. The reduced tier keeps batches small while you
   investigate. If the sweep stays stopped, the retention backlog grows behind
   [TaskQSweepDegraded](#taskqsweepdegraded); escalate before it reaches
   dispatch latency.

## TaskQSweepDegraded

**What fired.** `taskq_maintenance_leader_sweep_batch_size < taskq_maintenance_leader_sweep_batch_size_configured`
with no `for:` delay. A sweep is running at the reduced batch tier. The
batch-size breaker latches after repeated cancellations and does not unlatch
until the process restarts. Both series carry the same `sweep_name`, so the
comparison tracks that worker's own configured batch size for that arm:
`TASKQ_PRUNE_BATCH_SIZE` (`prune`, `archive_expiry`),
`TASKQ_EVENT_RETENTION_BATCH_SIZE` (`job_events_retention`), or
`TASKQ_EVENT_WRITER_BATCH_SIZE` (remaining sweeps).

**How to confirm.**

- The used batch size per `sweep_name` is below the same worker's configured
  size.
- The sweep still makes progress, more slowly:

  ```sql
  SELECT count(*) FROM taskq.jobs
  WHERE status = 'scheduled' AND scheduled_at <= clock_timestamp();
  ```

  The breaker latched because batches kept being cancelled within
  `TASKQ_SWEEP_BREAKER_WINDOW_SECS`.

**How to remediate.**

1. Treat it as the worker's verdict on the database and fix the underlying
   slowness. See [TaskQSweepTimeouts](#taskqsweeptimeouts).
2. Restart the worker after the database is healthy. The breaker does not
   unlatch, so the reduced tier lasts until a fresh process.

## TaskQDispatchLatencyHigh

**What fired.** `histogram_quantile(0.99, rate(taskq_dispatch_duration_seconds_bucket[5m])) > 0.05`
for 5 minutes, by `queue`. The claim query's p99 exceeds 50 ms. The histogram
times the claim round's SQL, not actor runtime. A healthy claim is
sub-millisecond, so 50 ms is a plan or contention problem.

**How to confirm.**

- p99 by `queue`. One queue high points at that queue; every queue high
  points at the database.
- What dispatching sessions wait on:

  ```sql
  SELECT pid, state, wait_event_type, wait_event,
         now() - query_start AS age, left(query, 120) AS query_head
  FROM pg_stat_activity
  WHERE query ILIKE '%SKIP LOCKED%' OR query ILIKE '%taskq%';
  ```

  `wait_event_type = 'Lock'` with short ages is dispatcher contention. Long
  ages with I/O waits point at heap or index pressure on `jobs`.
- Check the plan. The claim reads the `pending` partial index
  (`jobs_dispatch_idx`). A bloated table or dropped index shows as a
  sequential scan.

**How to remediate.**

1. Every queue slow: treat it as a database incident first. Fixing dispatch
   alone fixes nothing if [TaskQSweepTimeouts](#taskqsweeptimeouts) or
   [TaskQRateLimitDependencyOutage](#taskqratelimitdependencyoutage) shares
   the same Postgres.
2. One queue slow: check the candidate population. A very deep pending
   backlog, a large `TASKQ_DISPATCH_OVERSAMPLE`, and table bloat all grow the
   set the claim checks.
3. Confirm recovery: p99 falls below 50 ms.

Do not add dispatchers to fix this. More concurrent claim rounds multiply
contention on the same rows.

## TaskQClaimLatencyDegraded

**What fired.** `taskq_claim_degradation_ratio > 10` for 5 minutes, by
`queue`. The claim query's p99 is more than ten times its own rolling
24-hour baseline. This is an early warning for the MVCC death spiral: a long
transaction holds the MVCC horizon, vacuum cannot reclaim dead tuples, and the
claim query's index scans slow down. An absolute threshold cannot see a fleet
that degrades slowly, because each new latency becomes the new normal.

**How to confirm.**

- `taskq_claim_degradation_ratio{queue="..."}` above 10 while
  `taskq_claim_claims_per_second{queue="..."}` falls. The latency percentiles
  moving together show the whole scan degrading.
- Find the transaction holding the MVCC horizon:

  ```sql
  SELECT pid, state,
         now() - xact_start AS xact_age,
         now() - state_change AS idle_age,
         left(query, 120) AS query_head
  FROM pg_stat_activity
  WHERE xact_start IS NOT NULL
    AND now() - xact_start > interval '5 minutes'
  ORDER BY xact_start;
  ```

  An idle-in-transaction app session, a long migration, a `pg_dump` snapshot,
  or a stuck listener transaction all hold it.
- Confirm dead-tuple pressure:

  ```sql
  SELECT n_dead_tup, n_live_tup, last_autovacuum
  FROM pg_stat_user_tables
  WHERE relname = 'jobs' AND schemaname = 'taskq';
  ```

  `n_dead_tup` climbing while `last_autovacuum` stays in the past is the
  horizon held.

**Why timeouts do not save you.** `idle_in_transaction_session_timeout` does
not catch an actively working transaction. `transaction_timeout` is usually
left off because long migrations are legitimate. `statement_timeout` bounds
one statement, not a transaction. And ending a transaction does not reclaim
dead tuples already accumulated; vacuum still has to reach them.

**How to remediate.**

1. End or complete the holding transaction: `SELECT
   pg_terminate_backend(<pid>);` for an app-held one, or let the migration
   finish.
2. Confirm vacuum drains: `n_dead_tup` falls and
   `taskq_claim_degradation_ratio` returns toward 1.
3. Prevent repeats: set `idle_in_transaction_session_timeout` on the role
   that left the session idle, for example
   `ALTER ROLE app SET idle_in_transaction_session_timeout = '5min';`.

**Optional mitigation.** `TASKQ_CLAIM_CURSOR_RESET_SECONDS` (default 0, off)
bounds the claim query's candidates at the worker's per-queue high-water mark
of claimed ids. A row below the cursor waits until the jitter reset forgets the
cursor, and round-robin queues are exempt. It is plan-dependent and does not
replace ending the holding transaction.

## TaskQLeaderLockContention

**What fired.** `sum(rate(taskq_leader_lock_contention_total[10m])) > 0 and
sum(taskq_maintenance_leader_is_leader) < 1` for 10 minutes. Contention is
being recorded while no worker holds leadership.

The counter is recorded by the losing side, labeled by `lock`:

- Leader election (`taskq:maintenance_leader:<schema>`): a losing candidate
  records once per distinct observed holder `(worker_id, elected_at)`, or
  whenever it cannot read the lease row. A stable fleet records nothing after
  it stabilizes.
- Maintenance sweeps (`taskq:prune:<schema>`, `taskq:archive_expiry:<schema>`):
  these take non-blocking advisory locks and record contention when another
  session holds the sweep's lock.

Both operands are summed to fleet-wide scalars so the vector comparison pairs.
Every lock key is schema-qualified, so another schema in the same database has
its own lease table and lock keys.

**How to confirm.**

- `taskq_leader_lock_contention_total` rising, labeled by `lock`. Read it
  beside `sum(taskq_maintenance_leader_is_leader)` and
  `taskq_leader_election_attempts_total`.
- The lease row:

  ```sql
  SELECT worker_id, elected_at, expires_at,
         expires_at >= clock_timestamp() AS lease_live
  FROM taskq.maintenance_leader;
  ```

  A sustained rate on the election lock means either the row's
  `(worker_id, elected_at)` keeps changing or the counting pod cannot read the
  row. Check its `leader-retry` and `election-attempt-failed` logs.
- Advisory locks for sweep contention:

  ```sql
  SELECT l.pid, l.classid, l.objid, l.granted, a.application_name,
         now() - a.backend_start AS session_age
  FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
  WHERE l.locktype = 'advisory' AND l.classid = 0;
  ```

  Match `objid` against `SELECT hashtextextended('<lock_name>', 0)`.

**How to remediate.**

1. If the lease is absent or lapsed and no pod claims it, fix surviving pods'
   connectivity or restore `INSERT`, `UPDATE`, and `DELETE` grants on
   `{schema}.maintenance_leader`. If `(worker_id, elected_at)` keeps changing,
   investigate why leaders lose renewals.
2. For sweep lock contention, use the `pg_locks` query to find the holder.
3. Upgrade discipline: lock names are schema-qualified. A courtesy lock held
   by a session no lease row accounts for points at a pre-lease pod. Mixed
   pre-lease and lease-row fleets can double-lead a schema during a roll. Sweeps
   stay row-safe under `FOR UPDATE SKIP LOCKED`, but cron gains a double-fire
   window. Restart the fleet onto a release that changes lock names instead of
   rolling it.
4. Confirm recovery: contention stops rising and
   `sum(taskq_maintenance_leader_is_leader) == 1`.

## TaskQLeaderSplitBrainOrNoLeader

**What fired.** `sum(taskq_maintenance_leader_is_leader) != 1` for 2 minutes,
severity critical. The gauge reads 1 on the elected leader and 0 on every
follower. Zero means no worker holds the maintenance role, so promotion, cron,
reclaim, and prune are stopped. Above one means two pods both believe they
lead. Both are split-brain conditions.

**How to confirm.**

- The per-`worker_id` gauge. All zeros, or two 1s. All zeros with contention
  rising means no worker is winning the election; see
  [TaskQLeaderLockContention](#taskqleaderlockcontention).
- Who the database says holds the role:

  ```sql
  SELECT worker_id, elected_at, expires_at FROM taskq.maintenance_leader;

  SELECT pid, granted, now() - backend_start AS session_age
  FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
  WHERE locktype = 'advisory' AND classid = 0;
  ```

  A healthy read is one lease row with a future `expires_at`, held by that
  pod. Two overlapping lease rows, or a pod reporting leader after its row
  lapsed, is the finding.
- A fleet mid-upgrade across releases with different lock names can hold
  different keys and both lead. Rule that out first.

**How to remediate.**

1. Zero leaders: work the contention path. Follow
   [TaskQLeaderLockContention](#taskqleaderlockcontention) and
   [TaskQPromotionStalled](#taskqpromotionstalled). Work piles up but nothing
   is lost; workers keep consuming what is already pending.
2. Two leaders: identify the stale believer from the metric's `worker_id` and
   restart that pod. The usual cause is a pod partitioned from Postgres right
   after winning. Sweeps are row-safe, but cron's advisory lock is what
   serialises ticks, so check for duplicate cron jobs on the overlap interval.
3. Confirm recovery: the sum returns to 1 and the per-sweep `last_success`
   stamps move.

## TaskQRateLimitDependencyOutage

**What fired.** `rate(taskq_ratelimit_acquire_dependency_failures_total[5m]) > 0`
for 5 minutes. Rate-limit acquires cannot reach their store (Redis, or the
Postgres fallback). Dispatch fails the acquire closed as a denial, so every
rate-limited dispatch snoozes. No work is lost, but nothing rate-limited moves,
and the queue looks calm while it piles up.

The counter also rises when an in-flight acquire returns a store error
while its caller is being cancelled. Those appear as
`ratelimit-cancel-inflight-error` warnings, not as denials.

**How to confirm.**

- The counter rising, labeled by `error_type`. Read it beside
  `taskq_reservation_denials_total{source="rate_limit"}`. Denials with the
  counter flat are ordinary contention. Denials with the counter rising are an
  outage. Counter rising with denials flat points at the cancellation overlap.
- If `error_type="TimeoutError"` is rising while Redis and Postgres themselves
  look healthy, check whether admission or worker Postgres pool checkouts are
  timing out at `TASKQ_DISPATCHER_COMMAND_TIMEOUT`. A saturated pool also
  increments `taskq_ratelimit_acquire_dependency_failures_total` with
  `error_type="TimeoutError"` even when both stores are up.
- Check the store from a worker pod, not your laptop: DNS, network policy, and
  the store itself sit between them.

**How to remediate.**

1. Check store connectivity and worker pool saturation together. Check Redis
   connectivity from worker pods first, then Postgres. When
   `error_type="TimeoutError"` dominates and both stores are healthy, inspect
   worker pool saturation: check `TASKQ_WORKER_POOL_SIZE`,
   `TASKQ_DISPATCHER_COMMAND_TIMEOUT`, and whether long-running queries or
   stuck worker-pool checkouts are starving Postgres admission acquires. The
   Postgres fallback fails closed the same way when Postgres is sick; check
   [TaskQSweepTimeouts](#taskqsweeptimeouts) and
   [TaskQDispatchLatencyHigh](#taskqdispatchlatencyhigh) before touching
   Redis.
2. Do not raise bucket limits or disable rate limiting during the outage. The
   denials are the limiter failing closed, and wider limits cannot create
   store capacity.
3. Snoozed dispatches retry themselves. Confirm recovery by watching the
   failure rate flatten and `taskq_jobs_by_status{status="scheduled"}` fall.

## TaskQProgressPublishFailures

**What fired.** `rate(taskq_progress_publish_failures_total[5m]) > 0` for
5 minutes. Redis publishes for progress events are failing. The counter is
labeled by `channel` (`per_job`, `root`, `global`) and `error_type`. The
`progress-publish-failure` warning is rate-limited to one line per channel per
minute; the counter is the real signal.

**What it means.** Only live progress fanout degrades. The admin UI falls back
to polling at `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS`, so pages stay correct
but stale. Progress rows persist on a separate Postgres path
(`taskq_progress_flush_failures_total` covers that path). A publish failure
does not lose a job's completed progress.

**How to confirm.**

- The counter by `channel` and `error_type`. Connection classes point at the
  network between workers and Redis; `ResponseError` is Redis answering with an
  error (read-only replica, maxmemory); timeout classes mean saturation.
- The UI symptom is a page that updates late, not a page that is wrong.

**How to remediate.**

1. Restore Redis from the worker pods' position: connectivity first, then
   capacity (`maxmemory` evictions, a read-only replica after failover).
2. Do not disable progress emission to quiet the alert. A stale page that
   still polls is better than no progress telemetry.
3. Confirm recovery: the rate returns to 0 and live views resume.

## TaskQCronLockContention

**What fired.** `rate(taskq_cron_lock_contention_total[10m]) > 0` for 10
minutes. Cron ticks return without firing because another session holds the
cron advisory lock. A brief rate is the leader handover overlap. A rate
sustained at the tick cadence means cron is not running anywhere: the lock is
transaction-scoped and releases on commit, which never happens if the holder
was partitioned without a FIN. Every schedule silently stops firing, while the
signals an operator checks first stay still.

**How to confirm.**

- The counter rising at roughly the tick rate, not in brief bursts.
  `taskq_cron_disabled_schedules` stays 0 while no `cron fired` lines appear.
- The lock holder (`taskq:cron:<schema>`):

  ```sql
  SELECT l.pid, l.granted, a.state, a.wait_event_type,
         now() - a.backend_start AS session_age,
         left(a.query, 120) AS query_head
  FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
  WHERE l.locktype = 'advisory' AND l.classid = 0
    AND l.objid = (SELECT hashtextextended('taskq:cron:<your-schema>', 0));
  ```

  A long-lived granted session whose age far exceeds worker liveness is the
  finding. A healthy leader's hold is transaction-scoped and brief.

**How to remediate.**

1. Terminate a stale holder: `SELECT pg_terminate_backend(<pid>);`. The
   server reaps partitioned sessions on its TCP keepalive schedule, which can
   outlast a maintenance window.
2. If the holder is a healthy worker of this schema, two pods are running cron
   loops against the same schema. That is a deployment error; fix it instead of
   killing the session.
3. Confirm recovery: contention stops, `cron fired` lines resume, and due
   schedules catch up. A large catch-up backlog drains over ticks; see
   `TASKQ_CRON_TICK_LIMIT`.

## TaskQCronBudgetDeferrals

**What fired.** A sustained rate of `taskq_cron_budget_deferrals_total`: one
increment per cron fire deferred without a strike because its payload factory
could not be started this tick. Two distinct causes share this counter, and the
`deferral_reason` field on `cron-fire-budget-deferred` tells them apart:

1. **Tick-budget monopolization (`deferral_reason="tick_budget"`).** A brief
   burst is a catch-up drain. A rate lasting minutes means one schedule's
   payload factory is consuming the tick budget every tick. It is planned ahead
   of its peers (older `next_fire_at` or a catch-up crawl), succeeds, never
   strikes, and never frees the budget. Its peers defer every tick: delayed,
   never struck, never disabled. The monopolizer looks healthy (`cron fired`
   lines, `consecutive_failures = 0`).
2. **Factory-pool refusal (`deferral_reason="factory_pool_refused"`).** The
   dedicated daemon factory pool refused admission before running user code
   because its queue is full, a worker thread failed to start, or abandoned
   hung factories filled the 16-thread process-wide residue ceiling (preceded by
   `cron-factory-pool-saturated-retired` warnings as 4-thread generations
   retired). Once 16 threads are parked in factories that never return, every
   factory-backed schedule defers indefinitely; auto-disabling the hanging
   schedule stops future fires but cannot interrupt already-parked Python
   threads.

**How to confirm.**

- `rate(taskq_cron_budget_deferrals_total[5m])` non-zero and flat, not
  decaying. The `actor` label names the starving schedule's actor.
- Logs: inspect `deferral_reason` on `cron-fire-budget-deferred` events and
  search for `cron-factory-pool-saturated-retired` warnings:
  - `deferral_reason="tick_budget"` repeating for the same `schedule_id` while
    a neighbour schedule's `cron fired` lines keep appearing points to a
    slow-but-successful monopolizer (its factory duration is the gap between
    consecutive fires).
  - `deferral_reason="factory_pool_refused"` (especially after
    `cron-factory-pool-saturated-retired` warnings) points to pool saturation,
    a worker-start failure, or the 16-thread residue ceiling.
- The order the tick plans in (and any schedules recently failing or
  auto-disabled on factory timeouts):

  ```sql
  SELECT id, actor, name, payload_factory, enabled, disabled_by,
         next_fire_at, now() - next_fire_at AS overdue_by,
         consecutive_failures, last_fire_error
  FROM taskq.cron_schedules
  WHERE payload_factory IS NOT NULL
    AND ((enabled AND next_fire_at <= now()) OR last_fire_error IS NOT NULL)
  ORDER BY enabled DESC, next_fire_at
  LIMIT 20;
  ```

  For `tick_budget`, the monopolizer is the enabled due row with the oldest
  `next_fire_at`. For `factory_pool_refused`, look for rows whose
  `last_fire_error` records factory timeouts (including rows already
  auto-disabled whose earlier threads remain parked).

**How to remediate.**

For `deferral_reason="tick_budget"`:

1. Tighten `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` below the monopolizing
   factory's real duration. It then takes the strike it earned and
   auto-disables after `TASKQ_CRON_AUTO_DISABLE_THRESHOLD` ticks.
2. If the duration is legitimate, raise `TASKQ_DISPATCHER_COMMAND_TIMEOUT` so
   the funded factory budget fits the monopolizer plus a grant for its peers.
   Check the watchdog interaction documented on that setting first.
3. Move slow work out of the factory. Factories run inside the leader's tick
   while it holds the cron lock; work slower than a fraction of a tick belongs
   in the job the schedule enqueues.

For `deferral_reason="factory_pool_refused"`:

1. Do not expect timeout knobs alone to clear permanently parked threads, and
   note that auto-disabling a schedule stops new fires without interrupting
   threads already blocked in user code.
2. If the hang is transient (for example, a downstream outage with finite
   socket timeouts), parked threads release their slots when the factories
   return and the pool recovers on its own.
3. If threads are permanently parked at the 16-thread residue ceiling (no
   timeout in the hanging factory), disable or fix the hanging schedule's
   payload factory and restart the worker process to reclaim the parked daemon
   threads. If refusals came from worker-start errors under OS thread limits,
   investigate process thread exhaustion or `ulimit` / container pids limits.

Confirm recovery: deferrals stop, the deferring schedules' `cron fired` lines
resume, and their owed slots fire. Deferred slots are retried, not skipped.

## TaskQCronSkippedSlots

**What fired.** A sustained rate of `taskq_cron_skipped_slots_total`: one
increment per fire attempt, carrying that attempt's drop count, labeled by
actor. The schedule's `next_fire_at` fell behind `now() -
TASKQ_CRON_CATCH_UP_WINDOW`, so every occurrence between the owed slot and the
recomputed one is a fire the system could not attempt. The count is in fire
units: a `*/5` schedule reporting 3 dropped three fires, about 15 minutes of
schedule time.

Skipped slots are never replayed. The recompute moves `next_fire_at` into the
future, so the counter is the record of what was dropped. A brief burst is a
failover or a paused fleet crossing the window once. A sustained rate means the
schedule loses the race every period, usually because a cron-triggered actor's
jobs clear slower than the cron period.

**How to confirm.**

- `rate(taskq_cron_skipped_slots_total[5m])`. Sustained non-zero is the
  runaway; a spike decaying to zero is one-off.
- `taskq_cron_slots_behind{actor}` shows how far behind the worst schedule
  was. A depth that climbs period over period is compounding; one that returns
  to 0 on the next fire was a one-time drop.
- The `cron missed slots skipped` warning carries `skipped_slots` and
  `schedule_id`.
- The clearance comparison uses the per-schedule fire and clearance SQL in
  `taskq.insights`; fires are attributable through the durable
  `metadata->>'cron_schedule_id'` stamp. The due schedules:

  ```sql
  SELECT id, actor, name, cron_expr, next_fire_at,
         now() - next_fire_at AS overdue_by, last_fired_at
  FROM taskq.cron_schedules
  WHERE enabled AND next_fire_at <= now()
  ORDER BY next_fire_at
  LIMIT 10;
  ```

- Distinguish the sibling counter: `taskq_cron_budget_deferrals_total` means a
  fire was deferred one tick and retried. This counter means the slot is gone.
  A schedule can carry both.

**How to remediate.**

1. Widen capacity: raise the actor's concurrency or make each job cheaper
   until jobs clear faster than the period. The actor backlog gauges show the
   pile-up on the job plane.
2. Lengthen the cron period, or fan out from one fire into a batched job.
3. If only the latest occurrence matters, widen `TASKQ_CRON_CATCH_UP_WINDOW`
   to stop the drops, or leave it and let the counter document them.
4. Confirm recovery: the rate returns to 0 and `taskq_cron_slots_behind`
   reads 0 on a clean fire.

## TaskQCronScheduleDisabled

**What fired.** `taskq_cron_failure_disabled_schedules > 0`, immediately. One
or more schedules were auto-disabled after `TASKQ_CRON_AUTO_DISABLE_THRESHOLD`
(default 3) consecutive failures. That means `enabled = false`,
`disabled_by = 'auto'`, and `last_fire_error` is set. Operator pauses
(`disabled_by = 'operator'`) and bulk lane teardowns
(`disabled_by = 'auto'` with `last_fire_error IS NULL`) do not fire this alert.

Both cron disabled gauges are sampled on the leader's metrics cadence and
refreshed on auto-disabling ticks. They clear to absent on leader demotion. A
disabled schedule enqueues nothing.

**How to confirm.**

- Read `taskq_cron_failure_disabled_schedules` beside
  `taskq_cron_disabled_schedules` (all disabled rows).
- Inspect each disabled row:

  ```sql
  SELECT actor, name, disabled_by, consecutive_failures, last_fire_error, next_fire_at
  FROM taskq.cron_schedules
  WHERE NOT enabled
  ORDER BY actor, name;
  ```

  - `auto` with `last_fire_error` set: failure-count auto-disable.
  - `auto` with `last_fire_error` null: bulk lane teardown.
  - `operator`: deliberate pause, usually with a null error.
  - null: a code-owned disabled-at-birth row, or an old pod's write during a
    mixed-version deploy.

  Strikes are consecutive; one success resets the count. A factory that raises
  every tick is a defect in that factory or its configuration.

**How to remediate.**

1. Classify the row by `disabled_by` and `last_fire_error`.
   - Failure-count auto-disable: fix the factory or actor named in
     `last_fire_error` and deploy before re-enabling. Re-enabling a broken
     schedule spends three more strikes.
   - Bulk teardown: confirm whether the lane is intentionally disabled.
     Dynamic schedules recover with
     `recover_auto_disabled_schedules(actors, names=..., batch_size=...)`.
     Code-owned, code-enabled lanes recover at worker boot or leader takeover.
   - Operator pause: leave it paused, or re-enable it explicitly.
2. Check whether a restart or leader takeover already reverted a code-owned
   `auto` row. Code-owned, code-enabled specs revert at worker boot and at
   leader takeover, as do mixed-version null rows that carry the failure
   fingerprint. Operator rows are never auto-reverted.
3. Re-enable explicitly with `handle.enable()` or
   `update_schedule(schedule_id, enabled=True)`, or from the admin schedules
   page. That resets `consecutive_failures` and clears `last_fire_error` and
   `disabled_by`.
4. Confirm recovery: the failure-disabled gauge returns to 0 and `cron fired`
   lines resume. Missed fires inside `TASKQ_CRON_CATCH_UP_WINDOW` catch up;
   older misses are skipped.

Do not raise `TASKQ_CRON_AUTO_DISABLE_THRESHOLD` to keep a broken schedule
alive. It only delays the same silence.

## TaskQRunningLeaseExpired

**What fired.** `taskq_jobs_running_lease_expired > 0` for 5 minutes.
Running jobs have leases past expiry, and no cancel in flight still owes grace.

Cancelling rows are excluded from the gauge only while they are inside the
grace ladder of `cancel grace + cleanup grace + 60 s` past lease expiry.
Recovery deliberately waits that long before pre-empting a cancelling row. A
cancelling row past the whole ladder is counted because the cancel is stuck.
The ladder matters because this sampler runs on every worker while the
workflow cancel loop is leader-gated; without it, a leaderless window would hide
a stranded cancel.

A healthy fleet reads 0: the leader's reclaim sweep
(`sweep_name="expired_locks"`) drains expired leases within a tick or two. A
sustained non-zero count means reclaim is not draining. Work is claimed and
stuck in `running` while health checks stay green.

**How to confirm.**

- The gauge, sampled by every worker. Cross-check
  `taskq_maintenance_leader_sweep_last_success_seconds{sweep_name="expired_locks"}`
  and `...{sweep_name="wf_cancelled_claims"}`. A fresh stamp with regrowing
  rows means workers die or wedge faster than the sweep drains. A stale stamp
  means the sweep itself stopped; see
  [TaskQPromotionStalled](#taskqpromotionstalled).
- The zombies and their holders:

  ```sql
  SELECT id, actor, locked_by_worker, lock_expires_at,
         now() - lock_expires_at AS overdue_by, attempt, max_attempts
  FROM taskq.jobs
  WHERE status = 'running' AND lock_expires_at < statement_timestamp()
    AND (
          (cancel_phase = 0
           AND (NOT (metadata ? 'flow_id' AND step_key IS NOT NULL
                     AND step_key <> '__flow__')
                OR NOT metadata ? 'cancel_phase'))
       OR lock_expires_at < statement_timestamp()
              - interval '30 seconds' - interval '10 seconds' - interval '60 seconds'
        )
  ORDER BY lock_expires_at;
  ```

  Cancelling rows the sweep is still waiting out (expected, not zombies):

  ```sql
  SELECT id, actor, cancel_phase, cancel_requested_at, lock_expires_at
  FROM taskq.jobs
  WHERE status = 'running' AND lock_expires_at < statement_timestamp()
    AND (cancel_phase != 0
         OR (metadata ? 'flow_id' AND step_key IS NOT NULL
             AND step_key <> '__flow__' AND metadata ? 'cancel_phase'))
    AND lock_expires_at >= statement_timestamp()
          - interval '30 seconds' - interval '10 seconds' - interval '60 seconds'
  ORDER BY lock_expires_at;
  ```

- The admin job page shows per-row lease facts and the holding worker. Its
  `expired` badge is an immediate `lock_expires_at` check, not the gauge's
  grace-ladder predicate, so a cancelling row inside the ladder can carry the
  badge without being a zombie.
- A long-running caller-owned emit looks the same. `ctx.emit_batch(conn=...)`
  writes inside the caller's transaction, so the row lock prevents the
  heartbeat from renewing the source row and its lease freezes at the emit
  instant. The reclaim sweep cannot see the row while that transaction is open.
  Only after the page commits with the lease expired does the sweep grant one
  ordinary lease; `taskq_jobs_caller_page_deferrals_total` rises for the
  actor. Keep caller transactions short, one page per commit.
- A holder can read as dead on liveness surfaces while its running rows are
  not yet zombies. Liveness is the worker row's heartbeat window
  (`TASKQ_ADMIN_WORKER_LIVENESS_SECONDS`, default 30 s). Reclaim follows the
  row's own lease (`lock_expires_at`, default 60 s) or an active per-job
  heartbeat deadline, whichever fires first. "Doctor says no live worker"
  plus a running row inside its lease is the designed behavior.

**How to remediate.**

1. If [TaskQHeartbeatMisses](#taskqheartbeatmisses) fires or the holders are
   gone, the jobs self-heal: the reclaim sweep re-pends retryable rows or marks
   exhausted rows crashed. This alert matters when that does not happen.
2. If the reclaim sweep is stalled or timing out, follow
   [TaskQPromotionStalled](#taskqpromotionstalled) and
   [TaskQSweepTimeouts](#taskqsweeptimeouts).
3. If the sweep is healthy and the count regrows, jobs are outliving their
   lease. Check [TaskQLockExpiringSoon](#taskqlockexpiringsoon); renewals are
   landing late. Widen the lease and heartbeat budget for those actors. Do not
   restart workers to clear the gauge; the same jobs will zombie again.
4. Confirm recovery: the gauge returns to 0 and stays there across several
   sweep intervals.

## TaskQLeaseRenewalSkipsAtRisk

**What fired.**
`rate(taskq_heartbeat_lease_renewal_skipped_total{at_risk="true"}[5m]) > 0`
for 2 minutes. Heartbeats are skipping due job locks whose earliest reclaim
deadline will pass before the next beat can renew them. The renewal statement
uses `SKIP LOCKED`, so a row another transaction holds is not renewed even when
it is far below the renewal threshold. The two-minute window is deliberate:
[TaskQRunningLeaseExpired](#taskqrunningleaseexpired) only pages five minutes
after a lease has already expired.

When a job's own `heartbeat_timeout` is shorter than its lease, the lease stays
live and skipped beats still commit. This series then becomes the primary
warning while the reclaim sweep acts on the shorter deadline.

**What it usually is.** A caller-owned emit transaction
(`ctx.emit_batch(conn=...)`). The row write holds a lock until the caller
commits, so the heartbeat cannot renew the source row. While the transaction is
open, the reclaim sweep steps over the row. Once the page commits with the
lease still expired, the sweep grants one lease and
`taskq_jobs_caller_page_deferrals_total` rises. The warning exists so you see
this before [TaskQRunningLeaseExpired](#taskqrunningleaseexpired) pages.

**How to confirm.**

- The at-risk skip rate beside `taskq_jobs_caller_page_deferrals_total`. Read
  deferrals last: while the caller's transaction is open, its hold mark is
  uncommitted and the row lock hides the row, so deferrals stay flat. Flat
  deferrals do not rule out a caller hold.
- The `heartbeat-lease-renewal-skipped` warning names `skipped`,
  `skipped_at_risk`, `skipped_safe`, and the soonest remaining deadline. It
  logs when an at-risk skip appears and then at most once a minute.
- The transactions holding rows:

  ```sql
  SELECT pid, state, xact_start, now() - xact_start AS xact_age,
         left(query, 120) AS query
  FROM pg_stat_activity
  WHERE xact_start IS NOT NULL AND now() - xact_start > interval '60 seconds'
  ORDER BY xact_start;
  ```

  A long-lived idle-in-transaction backend on the caller's connection is the
  signature.

**How to remediate.**

1. Shorten caller-owned emit transactions. The documented pattern is one page
   per commit: `async with conn.transaction(): ... emit_batch(..., conn=conn)`.
2. If no open caller transaction is visible, treat it as ordinary lock
   contention. Check for a stalled heartbeat pool or a blocked event loop
   (`taskq_worker_event_loop_lag_seconds`,
   `taskq_heartbeat_misses_total`) before widening intervals.
3. Confirm recovery: the at-risk rate returns to 0 and the warning stops.

## TaskQFailedJobRateHigh

**What fired.**
`sum(rate(messaging_client_consumed_messages_total{outcome="failed"}[5m])) / sum(rate(messaging_client_consumed_messages_total[5m])) > 0.01`
for 5 minutes. More than 1% of consumed attempts ended in a terminal failure:
a non-retryable exception class, or an exhausted retry budget. Retried
failures end as `outcome="scheduled"` and are counted by
[TaskQRetryRateHigh](#taskqretryratehigh).

**How to confirm.**

- `messaging_client_consumed_messages_total{outcome="failed"}` by `actor`, and
  `taskq_jobs_attempt_failures_total{retryable="false"}` by `actor,
  error_type`. The second names the exception class.
- Terminal rows and their reason:

  ```sql
  SELECT actor, error_class, count(*)
  FROM taskq.jobs
  WHERE status = 'failed' AND finished_at > clock_timestamp() - interval '15 minutes'
  GROUP BY actor, error_class ORDER BY count(*) DESC;
  ```

  `DeadlineExceeded` means the `schedule_to_close` budget is too tight for the
  actor's retry curve. `PayloadValidationError` means a producer ships a
  payload the actor rejects. Anything else is the actor's own exception.

**How to remediate.**

1. One actor with one error class: fix that actor or its dependency, then
   retry the failed rows with `taskq job retry`, the admin Retry button
   (`TASKQ_ADMIN_ACTIONS_ENABLED=true`), or `backend.retry_job()`. A workflow
   graph node is not a `taskq job retry` target: retry a failed node in a
   non-cancelled run with `taskq flows retry <run_id> <node_key>`. Other
   terminal node states, cancelled runs, and a `__flow__` root need a new run.
2. `DeadlineExceeded` dominating: widen `schedule_to_close` or the retry
   `base` and `cap` for the actor. See
   [Timeouts](ops.md#timeouts-start_to_close-and-schedule_to_close).
3. Many actors at once: look for a shared dependency. Check
   [TaskQRetryRateHigh](#taskqretryratehigh) and
   [TaskQDispatchLatencyHigh](#taskqdispatchlatencyhigh) first.

## TaskQRetryRateHigh

**What fired.**
`sum(rate(taskq_jobs_attempt_failures_total{retryable="true"}[5m])) / sum(rate(messaging_client_consumed_messages_total[5m])) > 0.1`
for 10 minutes. More than 10% of consumed attempts raised and were
rescheduled. Each retry burns an attempt, a backoff delay, and a worker slot,
so a sustained rate is a dependency failing under retry cover. Jobs still
complete and the terminal-failed share stays flat until budgets run out.

**How to confirm.**

- `taskq_jobs_attempt_failures_total{retryable="true"}` by `actor` and
  `error_type`. One actor's downstream is one diagnosis; asyncpg classes across
  actors point at the database.
- Jobs waiting on a retry and their last error:

  ```sql
  SELECT actor, error_class, count(*), min(scheduled_at) AS next_try
  FROM taskq.jobs
  WHERE status = 'scheduled' AND attempt > 1
  GROUP BY actor, error_class ORDER BY count(*) DESC;
  ```

**How to remediate.**

1. Fix or wait out the dependency named by `error_type`. Retries recover on
   their own once it answers.
2. If a transient class is really permanent, classify it with
   `non_retryable_exceptions` on the actor or a `retry_classifier`. See
   [Classifying failures](ops.md#classifying-failures-terminal-retryable-transient).
3. Do not raise `max_attempts` to make the alert go away; that spends more
   slots on the same failure.
4. Confirm recovery: the retried share falls below the threshold and scheduled
   jobs drain.

## TaskQAbandonedJobs

**What fired.** `rate(taskq_jobs_abandoned_total[5m]) > 0` for 5 minutes. A
job was abandoned: an operator-requested cancel outlasted both grace periods,
the actor was asked to stop and then forced with `task.cancel()`, and still did
not exit. The running attempt was taken away. Shutdowns do not produce this;
a deploy releases in-flight jobs back to the fleet. Retries and snoozes end as
`outcome="scheduled"`, so any rate here is a real actor ignoring cancellation.

**How to confirm.**

- `taskq_jobs_abandoned_total` by `actor`, recorded by the abandon write.
- The abandoned rows and their attempts:

  ```sql
  SELECT j.id, j.actor, j.finished_at, a.worker_id, a.duration_ms
  FROM taskq.jobs j
  JOIN taskq.job_attempts a ON a.job_id = j.id AND a.attempt = j.attempt
  WHERE j.status = 'abandoned' AND j.error_class = 'CancelAbandoned'
  ORDER BY j.finished_at DESC LIMIT 50;
  ```

**How to remediate.**

1. Make the actor cooperative. It is blocking the event loop (a sync call
   without `asyncio.to_thread`), swallowing `CancelledError`, or running a
   native call that cannot be interrupted. Poll `ctx.cancellation_requested` or
   await `ctx.cancel_event` in long loops, and keep blocking work off the loop.
   See [Thread-unsafe native libraries](ops.md#thread-unsafe-native-libraries).
2. The abandoned row is terminal, but the coroutine may still be running until
   the process restarts. If it holds resources, restart that worker.
3. Only after ruling out (1), widen `TASKQ_CANCELLATION_GRACE_PERIOD` or
   `TASKQ_CLEANUP_GRACE_PERIOD` for a well-behaved actor's cleanup.

## TaskQHeartbeatMisses

**What fired.** `rate(taskq_heartbeat_misses_total[5m]) > 0` for 5 minutes,
severity critical. A worker's heartbeat renewal ticks are failing. The counter
increments once per failed beat for every transient Postgres error.

At `TASKQ_MAX_HEARTBEAT_FAILURES` (default 3) consecutive failures, the worker
does not limp on. It isolates, hands its running jobs back to the fleet
(retryable rows re-pended, exhausted rows crashed), and terminates. A sustained
miss becomes lost capacity within a few beats.

**How to confirm.**

- The miss rate. A blip that decays is one transient error; a flat sustained
  rate is a worker that cannot reach Postgres. The counter has no worker label,
  so read it beside the logs of the replica reporting it.
- Logs: `heartbeat-tick-failure` warnings with `error_class`, then
  `heartbeat-failures-approaching-limit` at half the budget. At the defaults
  the escalation fits in about 30 seconds.
- Workers the database still considers alive:

  ```sql
  SELECT id, hostname, pid, worker_label, last_seen_at,
         now() - last_seen_at AS silent_for
  FROM taskq.workers
  ORDER BY last_seen_at DESC;
  ```

  A row silent for more than a beat while its process is up confirms it.

**How to remediate.**

1. Read `error_class`. Connection-refused classes are network or DNS.
   Server-shutdown classes mean the database restarted. Timeout classes mean
   latency, and [TaskQDispatchLatencyHigh](#taskqdispatchlatencyhigh) or
   [TaskQSweepTimeouts](#taskqsweeptimeouts) firing alongside points at a
   shared database incident.
2. A worker over budget has already isolated. It exits, the orchestrator
   restarts it, and its jobs dispatch elsewhere. That capacity dip is the
   design working.
3. If misses cluster at deploys or failovers, check the lease arithmetic the
   settings loader enforces: `lock_lease >= max(heartbeat_interval,
   heartbeat_command_timeout) + (max_heartbeat_failures + 1) *
   (heartbeat_interval + heartbeat_command_timeout)`. A tighter lease turns a
   beat hiccup into [TaskQRunningLeaseExpired](#taskqrunningleaseexpired).
4. Confirm recovery: the rate returns to 0 and the worker row's
   `last_seen_at` is fresh.

Do not raise `TASKQ_MAX_HEARTBEAT_FAILURES` to quiet this alert. The budget is
the worker's deadline for handing jobs back while their leases are still sane.

## TaskQLockExpiringSoon

**What fired.**
`histogram_quantile(0.99, rate(taskq_lock_expires_in_seconds_bucket[5m])) < 30`
for 5 minutes. The lease left on job locks at renewal has a p99 below 30 s. The
histogram records `lock_lease` minus the gap since the previous beat, with both
stamps taken at the same point, so network latency cancels out. A sample near 0
means renewals land just before the leases expire. The reclaim sweep takes a
job when the gap reaches the lease, so this is the leading edge of
[TaskQRunningLeaseExpired](#taskqrunningleaseexpired).

**How to confirm.**

- The p99 against your configured `TASKQ_LOCK_LEASE` (default 60 s).
  Read `taskq_heartbeat_misses_total` (failed ticks) and
  `taskq_worker_event_loop_lag_seconds` (a blocked loop) beside it.
- Check your cadence before debugging lateness. The 30 s threshold sits on the
  histogram's `le="30"` bucket edge. A healthy configuration whose steady-state
  remaining lease (`lock_lease - heartbeat_interval`) falls between 20 and 30
  seconds serves a p99 near 29.9 and pages forever. Example:
  `TASKQ_HEARTBEAT_INTERVAL=5` with `TASKQ_LOCK_LEASE=33` reads about 28 s at
  every beat. If your cadence lands there, override the threshold below your
  steady-state value.
- What running locks have left:

  ```sql
  SELECT id, actor, locked_by_worker, lock_expires_at,
         extract(epoch FROM (lock_expires_at - clock_timestamp()))::int AS remaining_s
  FROM taskq.jobs
  WHERE status = 'running'
  ORDER BY lock_expires_at
  LIMIT 20;
  ```

**How to remediate.**

1. Misses rising: the heartbeat pool cannot answer in time. Follow
   [TaskQHeartbeatMisses](#taskqheartbeatmisses), then check
   `TASKQ_HEARTBEAT_POOL_SIZE` and `TASKQ_HEARTBEAT_COMMAND_TIMEOUT`.
2. Heartbeats clean but event loop lag high: beats are late because the loop
   is blocked. Find the blocking actor from the `event-loop-stall-attributed`
   warnings; this is an actor defect.
3. Neither, and Postgres latency is the cause: widen the budget through the
   enforced lease arithmetic.
4. Confirm recovery: the p99 climbs back toward the full lease.

Do not fix a blocked event loop by raising `TASKQ_LOCK_LEASE` alone. A longer
lease moves the reclaim deadline over the same wedged beat.

## TaskQQueueUnserved

**What fired.** `taskq_queue_depth{queue!="_other_"} > 0 unless on(queue)
taskq_queue_live_workers > 0` for 2 minutes. A queue holds pending or scheduled
jobs and no live worker subscribes to it. Depth uses each row's effective
routing queue, including durable `queue_override` targets and unpinned re-pended
rows. Live means a worker row with `last_seen_at` inside
`TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` (default 30 s) whose `queues` list
contains the queue. Nothing will consume the work.

Both gauges come from the same leader sample, so the comparison never mixes
moments. A worker row that stopped heartbeating does not count even before the
stale-worker sweep removes it.

**How to confirm.**

- Depth beside live workers for the queue (absent or 0).
- Who last served the queue:

  ```sql
  SELECT id, hostname, pid, worker_label, last_seen_at,
         last_seen_at > clock_timestamp() - interval '30 seconds' AS live
  FROM taskq.workers
  WHERE '<q>' = ANY(queues)
  ORDER BY last_seen_at DESC;
  ```

  No rows: nothing ever subscribed, so either a producer uses a queue name
  nobody runs or the queue was dropped from every `TASKQ_QUEUES`. Rows but
  none live: the replicas serving it are down or partitioned; check `/ready`
  and [TaskQHeartbeatMisses](#taskqheartbeatmisses).
- The admin queues page shows the same condition as a "pending jobs but no
  alive worker" banner.

**How to remediate.**

1. Check whether the queue is retiring: `taskq queues get <q>` shows
   `retiring_at`, and `taskq queues retirement-status <q>` names remaining
   blockers. Retirement refuses new placements but existing rows still need
   consumers to drain, so keep the queue served while status exits nonzero
   (`1` for a negative drain verdict, or `2` for an invalid name or read
   deadline) and stop consumers only after it exits `0`. If the work should
   move elsewhere, retarget or clear pinned overrides or cancel the rows.
2. Otherwise start or scale a worker whose `TASKQ_QUEUES` includes the queue,
   or add the queue to an existing worker's subscription. The backlog drains on
   its own.
3. If the queue name is a producer mistake, move the work with
   `taskq actor-config move-queue` or re-enqueue. Durable override rows stay
   pinned through an actor move; retarget or clear them with `taskq queues
   retarget-overrides --from <q> --to NEW` or `--clear`.
4. Confirm recovery: `taskq_queue_live_workers{queue="<q>"} > 0` and depth
   falls.

## TaskQStrandedJobs

**What fired.** `taskq_jobs_stranded > 0` for 5 minutes. Pending or scheduled
jobs cannot make progress; the `reason` label says why.

- `no_actor_config`: the actor has no `actor_config` row, so dispatch never
  sees the rows.
- `unserved_queue`: the effective routing queue for the actor's pending or
  scheduled rows has no live worker subscribed. This includes a durable
  `queue_override` target that no worker consumes.
- `stamp_unresolved`: the row carries a `metadata.hold` stamp whose
  `wf_signals` hold is no longer `held`.
- `workflow_root_missing`: control-plane data corruption. The rows are
  workflow nodes whose run has lost its `__flow__` root row.

The first three are dispatch-invisible routing conditions. The fleet's
dispatch fence refuses every stamped row, so neither dispatch nor the deadline
sweep touches them. A root-missing row is refused by every claim fence:
dispatch, the claimable-job checks, and the in-process runner. The row's body
resolves from the root's `metadata.workflow` stamp, which no longer exists, and
the run can make no progress.

A pre-upgrade estate that already carries these rows pays a dispatch cost while
they remain. On an affected actor and queue whose claimable-job check finds nothing
routable, the check walks the refused pending range and inspects each refused
row's root before answering "nothing remains". Each round costs time
proportional to the orphan backlog. Clearing the orphans removes both the
metric and the scan.

**How to confirm.**

- `taskq_jobs_stranded` by `actor` and `reason`, sampled every
  `TASKQ_STRANDED_JOBS_INTERVAL`. The matching log events are
  `stranded-jobs-no-actor-config`, `stranded-jobs-unserved-queue`,
  `stranded-jobs-stamp-unresolved`, and `stranded-jobs-workflow-root-missing`.
- Counts per reason:

  ```sql
  -- no_actor_config
  SELECT j.actor, count(*) FROM taskq.jobs j
  WHERE j.status IN ('pending', 'scheduled')
    AND NOT EXISTS (SELECT 1 FROM taskq.actor_config ac WHERE ac.actor = j.actor)
  GROUP BY j.actor;

  -- stamp_unresolved: rows stamped metadata.hold whose hold is no longer held
  SELECT (j.metadata->>'flow_id') AS flow_id, count(*)
  FROM taskq.jobs j
  WHERE j.status IN ('pending', 'scheduled')
    AND j.step_key IS NOT NULL AND j.step_key <> '__flow__'
    AND j.metadata ? 'hold'
    AND NOT EXISTS (
      SELECT 1 FROM taskq.wf_signals live
      WHERE live.id::text = j.metadata->>'hold' AND live.status = 'held')
  GROUP BY 1;

  -- workflow_root_missing: workflow nodes whose run's own __flow__ root row is gone
  SELECT (j.metadata->>'flow_id') AS flow_id, count(*)
  FROM taskq.jobs j
  WHERE j.status IN ('pending', 'scheduled')
    AND j.step_key IS NOT NULL AND j.step_key <> '__flow__'
    AND j.metadata ? 'flow_id'
    AND j.metadata->>'flow_id' ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
    AND NOT EXISTS (
      SELECT 1 FROM taskq.jobs root
      WHERE root.id = (j.metadata->>'flow_id')::uuid AND root.step_key = '__flow__')
  GROUP BY 1;
  ```

**How to remediate.**

1. `no_actor_config`: run a worker that registers the actor, or cancel the rows
   with `JobsClient.cancel_where(JobFilter(actor=...))`, `taskq job
   cancel-where`, or the admin cancel action. That bulk verb skips workflow
   rows; cancel those runs with `cancel_workflow_run(flow_id=...)` or `taskq
   flows cancel <flow_id>`. Ordinary jobs that merely carry a `metadata.flow_id`
   are cancelled by the bulk verb.
2. `unserved_queue`: follow [TaskQQueueUnserved](#taskqqueueunserved). Subscribe
   a live worker to the queue, move the actor's assignment with `taskq
   actor-config move-queue`, or retarget or clear a stale durable override with
   `taskq queues retarget-overrides --from OLD --to NEW` or `--clear`. Retiring
   the queue is an option once no actor is assigned to it; keep consumers
   running until `taskq queues retirement-status` reports no blockers, then stop
   them. See [Retiring a queue](#retiring-a-queue).
3. `workflow_root_missing` (control-plane recovery, never a worker knob): stop
   every writer for the affected run, then restore the missing `__flow__` root
   row and its original flow identity through a validated database restore, or
   quarantine the orphans as below. Investigate what dropped the root. The
   recipe targets only non-root, nonterminal, non-after-terminal-effect rows
   whose `metadata->>'flow_id'` is the reviewed run id and whose `__flow__` root
   is still absent. It locks and prints the target set before mutation. Roll
   back if that set is not exactly the approved set. It terminalises the
   orphans as `cancelled`, fences only their exact current claims, and writes
   one state-change event per winner in the same transaction. The example
   assumes the default `taskq` schema and `psql`; review the schema-qualified
   names before running it. Substitute the reviewed UUID.

    ```sql
    \set flow_id '<reviewed-flow-uuid>'
    BEGIN;
    SET LOCAL lock_timeout = '5s';
    SET LOCAL statement_timeout = '30s';

    CREATE TEMP TABLE wf_orphan_quarantine (
        job_id uuid PRIMARY KEY,
        from_state text NOT NULL
    ) ON COMMIT DROP;

    INSERT INTO wf_orphan_quarantine (job_id, from_state)
    SELECT j.id, j.status::text
    FROM taskq.jobs AS j
    WHERE j.metadata->>'flow_id' = :'flow_id'
      AND j.step_key IS NOT NULL
      AND j.step_key <> '__flow__'
      AND j.status NOT IN ('succeeded','failed','cancelled','crashed','abandoned')
      AND NOT j.metadata ? 'wf_after_terminal_effect'
      AND NOT EXISTS (
          SELECT 1 FROM taskq.jobs AS root
          WHERE root.id = :'flow_id'::uuid AND root.step_key = '__flow__'
      )
    ORDER BY j.id
    FOR UPDATE;

    -- Review every id and state now. If this is not exactly the approved set: ROLLBACK.
    SELECT job_id, from_state FROM wf_orphan_quarantine ORDER BY job_id;

    WITH flipped AS (
        UPDATE taskq.jobs AS j
        SET status = 'cancelled',
            finished_at = clock_timestamp(),
            error_class = 'WorkflowCancelled',
            error_message = 'orphaned workflow node quarantined after root loss; recreate as a new run',
            metadata = j.metadata - 'wf_emit_reservation'
        FROM wf_orphan_quarantine AS t
        WHERE j.id = t.job_id
          AND j.status NOT IN ('succeeded','failed','cancelled','crashed','abandoned')
          AND NOT j.metadata ? 'wf_after_terminal_effect'
          AND j.metadata->>'flow_id' = :'flow_id'
          AND NOT EXISTS (
              SELECT 1 FROM taskq.jobs AS root
              WHERE root.id = :'flow_id'::uuid AND root.step_key = '__flow__'
          )
        RETURNING j.id, t.from_state, j.claim_epoch, j.step_key, j.map_index
    ), current_claim AS (
        SELECT f.id AS job_id, l.id AS ledger_id, l.updated_at AS claimed_at,
               l.attempt AS claim_attempt
        FROM flipped AS f
        JOIN taskq.wf_step_ledger AS l
          ON l.job_id = f.id
         AND l.claim_epoch = f.claim_epoch
         AND l.step_key = f.step_key
         AND l.map_index IS NOT DISTINCT FROM f.map_index
        WHERE l.status IN ('running','awaited','crashed')
          AND NOT EXISTS (
              SELECT 1 FROM taskq.wf_step_ledger AS newer
              WHERE newer.job_id = f.id
                AND newer.claim_epoch = f.claim_epoch
                AND newer.step_key = f.step_key
                AND newer.map_index IS NOT DISTINCT FROM f.map_index
                AND newer.status IN ('running','awaited','crashed')
                AND (newer.attempt, newer.updated_at, newer.id)
                  > (l.attempt, l.updated_at, l.id)
          )
    ), fenced AS (
        UPDATE taskq.wf_step_ledger AS l
        SET status = 'fenced', error_class = 'WorkflowCancelled',
            updated_at = clock_timestamp()
        FROM current_claim AS c
        WHERE l.id = c.ledger_id AND l.updated_at = c.claimed_at
        RETURNING l.id, l.job_id, l.attempt AS claim_attempt
    ), written AS (
        INSERT INTO taskq.job_events (job_id, occurred_at, kind, detail)
        SELECT f.id, clock_timestamp(), 'state_change',
               jsonb_strip_nulls(jsonb_build_object(
                   'from_state', f.from_state,
                   'to_state', 'cancelled',
                   'error_class', 'WorkflowCancelled',
                   'reason', 'workflow_root_missing_quarantine',
                   'claim_attempt', c.claim_attempt
               ))
        FROM flipped AS f
        LEFT JOIN current_claim AS c ON c.job_id = f.id
        RETURNING job_id, detail
    )
    -- One visible result per reviewed winner. Do not COMMIT a half-recovery.
    SELECT w.job_id,
           w.detail ? 'claim_attempt' AS had_current_claim,
           NOT (w.detail ? 'claim_attempt') OR EXISTS (
               SELECT 1 FROM fenced AS f
               WHERE f.job_id = w.job_id
                 AND f.claim_attempt = (w.detail->>'claim_attempt')::integer
           ) AS fenced
    FROM written AS w
    ORDER BY w.job_id;

    -- Commit only if every reviewed id is now cancelled and no target remains active.
    SELECT t.job_id, j.status
    FROM wf_orphan_quarantine AS t
    JOIN taskq.jobs AS j ON j.id = t.job_id
    ORDER BY t.job_id;
    COMMIT;
    ```

    Any missing id or non-`cancelled` status means the recovery missed the
    approved set: roll back rather than issuing a second unreviewed write. The
    recipe must not touch a root row, another flow or child flow, terminal
    history, a materialised after-terminal effect, older-epoch or sibling
    ledger history, unrelated current claims, `job_attempts`, or capacity and
    rotation records. Those are forensic evidence. Recreate replacement work as
    a new run.

    `fenced` must be true for every row whose `had_current_claim` is true, and
    the row count must equal the reviewed set. Any disagreement is a
    half-recovery: roll back and report it.

    This recipe hard-terminalises the selected rows, unlike the product's
    cooperative phase-1 cancellation, which leaves a running row running. That
    is safe only because every writer for the run is stopped. A body still
    executing under a missed stop can commit external effects after its row is
    cancelled, and its ledger terminal write will refuse against the fenced
    claim. Lease columns, `attempt`, and park markers remain as evidence.

    Actor registration, `TASKQ_QUEUES`, and queue moves do not repair the run.
    `taskq flows cancel <run_id>` flips the root row first and refuses with a
    non-zero exit when the root is missing; it never touches the surviving
    nodes.
4. `stamp_unresolved` (no operator SQL; the leader's sweep step owns it): the row
   stays pending, due, and unclaimable until `wf_hold_stamp_reconcile` clears
   the dead stamp. That step drains up to
   `event_writer_batch_size * sweep_drain_batches` rows per tick (800 at the
   defaults). Its `event=wf-hold-stamp-reclaimed` warning names the cleared
   `job_ids` and `flow_ids`. If the reason persists, check the step's
   `sweep_wf_hold_stamp_reconcile_failed` warning and
   [TaskQSweepTimeouts](#taskqsweeptimeouts); the step is failing, not the
   stamp.
5. Confirm recovery: the series clears on the next detector tick (an empty
   reading is published, not a frozen value) and `stranded-jobs-cleared` logs.
   A row reported as `stamp_unresolved` is already routable. Repairing another
   reason can expose a latent stamp row on the next tick, and the reconcile
   clears it.

## TaskQDeadLetterDepthHigh

**What fired.** `taskq_jobs_dead_letter_depth > 100` for 15 minutes. More than
100 dead-letter episodes are open. An episode references a terminal job whose
retries are spent; it is not a payload copy. The open count is the triage
backlog. A non-zero depth is not itself a fault: a dead-letter queue holds work
until someone works it. That is why this is a warning with a 15-minute hold and
why the age gauge matters as much as the depth.

The gauge is bounded. The sampler reads at most 1001 open episodes through
`dead_letter_entries_open_entered_idx`, so a reading of 1001 means "at least
1001". The alert threshold stays below saturation. Closed episodes are pruned
on their own schedule (`TASKQ_DLQ_CLOSED_RETENTION_PERIOD`).

**How to confirm.**

- `taskq_jobs_dead_letter_depth` beside
  `taskq_jobs_dead_letter_oldest_age_seconds`. A depth that stops falling while
  age climbs is an abandoned backlog.
- CLI: `taskq dlq list --limit 50`, optionally with `--actor`, `--queue`,
  `--error-class`, or `--reason`. The listing is open episodes, newest first.
- Admin UI: `/dead-letters` shows age, reason, error class, and a link to each
  source job.
- Exact count: `SELECT count(*) FROM taskq.dead_letter_entries WHERE state =
  'open';`.

**How to remediate.**

1. Redrive entries worth retrying (`taskq dlq redrive <dead_letter_id>` or a
   filtered bulk run) and discard the rest (`taskq dlq discard ...
   --reason-text "..."`). Workflow-owned and batch-member entries refuse
   redrive and the CLI prints the right command (`taskq flows retry <flow_id>
   <step_key>` for workflow nodes).
2. Redrive clones the source job, so a redriven entry closes itself. The
   terminal source stays inspectable.
3. After a bad deploy, a burst drains as the backlog is worked. The alert stays
   firing until the open count drops below the threshold, which is correct.
4. If the series is absent while this pod should lead, sampling is failing.
   Check `taskq_maintenance_leader_sweep_timeouts_total` under
   `sweep_name="dead_letter"` and `sweep_name="queue_depth"`. Absence is also
   normal after demotion, so confirm leadership first.

## TaskQDeadLetterAgeHigh

**What fired.** `taskq_jobs_dead_letter_oldest_age_seconds > 86400` for
30 minutes. The oldest open dead-letter episode has waited more than 24 hours.
The age is computed on the database clock from the same statement as the depth
gauge, so a skewed worker clock cannot fabricate it. Depth alone cannot see
this case: one abandoned episode keeps the depth alert silent while the oldest
wait grows.

The series is absent when no episode is open, and also on leader demotion or a
failed read. After failover the new leader republishes on its next tick.
Absence alone does not prove the queue is empty.

**How to confirm.**

- The age beside the depth. A climbing age with a flat depth is triage that
  stopped.
- CLI: `taskq dlq list --limit 50` prints `entered_at`, so page with `--cursor`
  to reach the oldest entries. `taskq dlq show <dead_letter_id>` shows one
  episode's source job and error.
- SQL, oldest first: `SELECT dead_letter_id, actor, queue, dlq_reason,
  entered_at FROM taskq.dead_letter_entries WHERE state = 'open' ORDER BY
  entered_at LIMIT 20;`

**How to remediate.**

1. Triage the oldest entries first, as in
   [TaskQDeadLetterDepthHigh](#taskqdeadletterdepthhigh).
2. If the backlog is worked on a weekly cadence, raise the threshold in your
   copy of `rules.yaml`. The 24-hour line is a default expectation, not a
   correctness bound. The closed-episode prune never deletes an unworked
   episode.
3. If the series goes absent while depth stays non-zero, check
   [TaskQSweepTimeouts](#taskqsweeptimeouts) under `dead_letter` and
   `queue_depth`, plus current leadership.

## Event-loop stall attribution (worker warnings)

**What fires.** No alert. The worker's lag watchdog warns on its own with
`event-loop-stall-attributed`, once per stall at the warning tier and again at
the terminal trip tier, beside `worker-watchdog-lag-warn` and
`worker-watchdog-trip`. Each attribution increments
`taskq_worker_loop_stall_attributions_total{actor, kind}`, and the heartbeat
merges the worker's rolling tally (top 20 actors) into its `workers` row.
Hotspots appear in `/admin/workers` and `taskq doctor` without scraping each
worker.

**What it means.** The event loop could not schedule, so a beat was late past
the warning budget, and the watchdog attributes the stall to the actor whose
frame held the interpreter. The `kind` label separates two cases:

- `blocking_call`: the actor's synchronous call released the GIL
  (`time.sleep`, a socket or HTTP wait, a subprocess). The sample is exact.
- `gil_held`: the synchronous work held the GIL (a C extension that does not
  release it, or a hot pure-Python loop). The sample is approximate and points
  at or just after the C call.

The warning's `frame` field is `file:line:function` for the deepest non-TaskQ
frame. `actor` and `job_id` name the actor and, when exactly one running job
matched, the job.

**How to remediate.**

1. `blocking_call`: move the call off the event loop (`asyncio.to_thread`,
   `run_in_executor`) or make the actor async.
2. `gil_held`: use `@actor(isolate=True)` for process isolation, chunk the
   work, or move it off the loop.
3. Confirm recovery: the per-actor attribution rate flattens and the Stall
   hotspots column stops growing.

## TaskQWorkflowBlockedStuck

**What fired.** `taskq_wf_progress_nodes_total{state="blocked"} > 0` for
30 minutes. Workflow node rows are in a blocked representation with no
transition for half an hour. The representations are: join wait (`pending` with
`deps_pending > 0`), a blocking reason stamp (`metadata.blocking_reason` set to
`orphan_parent`, `failed_parent`, or `flow_dead`), or held
(`metadata` has a `hold` key, which the dispatch fence refuses).

The rule has no progress gate. The gauge aggregates by declared workflow and
never by run, so no expression can tell a healthy sibling run's progress from
the stuck run's. A healthy multi-hour streaming import (its waiting barrier plus
the consumer waiting on it) pages here at 30 minutes. Raise the rule's `for:`
in your own copy, or exclude that workflow. A stalled waiting barrier also has
its own fleet-level rule:
[TaskQWorkflowChainBarrierStalled](#taskqworkflowchainbarrierstalled).

A fired join's `join` marker (`deps_pending = 0`) and `body_unavailable` are not
blocked rows on their own; both derive `state="pending"` unless the same row is
also held, which is a block in its own right. The gauge is sampled by the
maintenance leader and served on that worker's `TASKQ_METRICS_PORT` listener,
so scrape every worker, not only the admin.

**How to confirm.**

- `taskq_wf_progress_nodes_total{state="blocked"}` per workflow. A healthy
  fleet reads 0. A count that moves with the run's other states is progress.
- The blocked nodes and reasons for one run:

  ```sql
  SELECT id, step_key, status, deps_pending,
         metadata->>'blocking_reason' AS blocking_reason,
         metadata->>'failed_parent'   AS failed_parent
  FROM taskq.jobs
  WHERE (metadata->>'flow_id')::uuid = $1
  ORDER BY id;
  ```

- Read `blocking_reason`:
  - `join`: the join waits on parents. Check their states with the blocked-by
    recipe in [Insights](insights.md). A parent mid-ladder is normal. A parent
    that never existed wedges the join; the sweep stamps `orphan_parent`. Only a
    `join` row with `deps_pending > 0` counts as blocked; once the counter
    reaches 0 the marker is a fire record and the row is pending, unless it is
    also held.
  - `orphan_parent`: an edge points at a parent that does not exist. The join
    can never fire; fix the definition and start a new run.
  - `failed_parent`: the fail-closed cascade or the sweep resolved this join
    because a parent reached a failure terminal (`failed`, `crashed`, or
    `abandoned`) on a non-absorbing edge. The parent is named in
    `metadata.failed_parent` and `metadata.failed_step`. The retained pending
    join keeps the alert firing until it is cleared.
  - `flow_dead`: the run's root terminalised while this join waited. Same
    alert-visible consequence as `failed_parent`, with no parent left to retry.
    A `flow_dead` chain barrier is the exception a retry can repair.
  - `chain_barrier`: a waiting barrier waits for its chain source to finish
    emitting and for every emitted record's branch to reach a terminal state.
    Healthy while the chain drains. Read
    `taskq_workflows_chain_barriers_armed` and
    `taskq_workflows_oldest_armed_barrier_age_seconds` for the fleet view.
  - A join over a cancelled parent is terminalized with `status='cancelled'`
    and `error_class='CancelledByCancelledParent'`; its retained `join` marker
    is a family marker, not a wait. The same marker lands on the converged
    `__flow__` root, so add `step_key != '__flow__'` to see join rows only.
  - `body_unavailable`: the join fired but this worker cannot find the
    workflow's registered definition. This is a deployment defect: the workflow
    definitions are not imported in every worker. Make every worker carry the
    same definitions.
- If a run's rows are blocked but its root is `running` with no live nodes, the
  sweep's maintenance step resolves the root at its next tick. A root still
  running past a tick or two is a sweep health problem; see
  [TaskQPromotionStalled](#taskqpromotionstalled).

**What not to do.** Do not hand-flip `deps_pending` to 0. The counter caches
the edge ledger's truth, and a hand-zeroed join fires over a partial record.
Resolve the parents while the run is non-terminal, or retry a failed parent,
and let re-derivation write.

**The stuck-run walk-through.**

- `taskq flows status <run_id>` names every stuck node's waiting state and
  remedy, plus claim headroom (`attempt` vs `max_attempts`).
- `taskq flows holds <run_id>` lists pending human holds. A hold past
  `expires_at` is the expiry sweep's input.
- The admin run page renders the same derivation and the audit trail.

**How to remediate.**

1. The run holds on a human: `taskq flows resolve <hold_id> '<decision json>'
   --app myapp.workflows:app`. A wrong payload is refused and the hold
   survives.
2. A node failed: `taskq flows retry <run_id> <node>`. The ledger is kept,
   neither count resets, and the blocked closure re-opens.
3. A join waiting on a failed parent: retry the parent with `taskq flows retry
   <run_id> <node>`. That re-opens a failed root and re-stamps its
   `failed_parent` closure back to `join` on non-terminal rows. It also reopens
   every `flow_dead`-fenced chain barrier of the run. The re-stamped row is a
   join wait again, so the series clears when the retried parent completes and
   the re-derive resolves the join, not when the retry returns. A parent that
   ended `crashed` or `abandoned` cannot be retried, and a cancelled root
   refuses retry: re-run under a new `run_key`. An `orphan_parent` join, a
   `flow_dead` ordinary join on a terminal or live root, and a `failed_parent`
   join on a run you will not retry have no shipped CLI verb; those retained
   pending rows keep the alert and the prune root-hold active until
   terminalised directly.
4. The run should never finish: `taskq flows cancel <run_id> --reason ...`.
   The cascade resolves held signals in the same snapshot and records the
   reason. A cancel only terminalises pending nodes while the root is
   non-terminal; on a terminal root it is an idempotent no-op.

**The hold-expiry face.** The expiry sweep resolves hold rows past their
deadline and applies the gate's `on_timeout` policy. Confirm with `taskq flows
holds <run_id>` against `wf_signals` rows with `status='expired'`. Re-run the
node with `taskq flows retry <run_id> <node>`; the re-run registers a new hold
with a new epoch, so the stale payload cannot answer it. If the deadline was
too tight, declare a longer `timeout_s=` at the gate.

Nothing is lost by waiting. A held run's budget is paused, and the rows are the
truth.

## TaskQWorkflowChainBarrierStalled

**What fired.** `taskq_workflows_oldest_armed_barrier_age_seconds > 3600 and
taskq_workflows_chain_barriers_armed > 0` for 10 minutes. At least one chain
barrier has stayed in the waiting state for over an hour. A waiting barrier waits on real work:
its chain source finishing its emission pages, and every emitted record's chain
branch reaching a terminal state. An hour means the source stopped emitting or
a chain branch is stuck mid-ladder.

Both operands are fleet-level and label-free: the waiting count and the age of
the oldest waiting barrier, sampled on every worker. This rule exists beside
[TaskQWorkflowBlockedStuck](#taskqworkflowblockedstuck) because the node gauge
aggregates per declared workflow, so one healthy sibling run cannot mask a
single stalled barrier here.

**How to confirm.**

- The waiting count and oldest age together. A deep but moving chain and a stuck
  barrier look the same in the age gauge alone; a healthy long streaming import
  keeps climbing while it waits. The fault is a rising age beside a
  waiting count that never falls, plus a run whose other states stopped moving.
- The waiting barriers and their chains:

  ```sql
  SELECT id, step_key, created_at,
         metadata->>'flow_id'          AS flow_id,
         metadata->>'wf_barrier_source' AS barrier_source,
         metadata->>'wf_barrier_steps'  AS barrier_steps
  FROM taskq.jobs
  WHERE status = 'pending'
    AND metadata->>'blocking_reason' = 'chain_barrier'
  ORDER BY created_at;
  ```

  Then read the source row and its emitted chain rows (`taskq flows status
  <run_id>` does both). Rows still reaching `succeeded` between checks mean the
  chain is draining.
- An absent `taskq_workflows_chain_barriers_armed` is a failed sample, not a
  healthy zero. Those failures count on
  `taskq_maintenance_leader_sweep_timeouts_total{sweep_name="chain_barriers"}`.

**What not to do.** Do not cancel a run because its barrier is old. Cancel
resolves the live source's remaining work and the run converges to cancelled.
Do not retry a chain row that has not failed; `taskq flows retry` re-opens
`status='failed'` rows only.

**How to remediate.**

1. A chain branch failed and the barrier is `failed_parent`-fenced: `taskq
   flows retry <run_id> <the step named by metadata.failed_step>`. That restores
   the barrier and returns its consumer to join wait.
2. The source stopped emitting (its row is running under a dead lease, or the
   emitting process died): follow [A workflow run's mid-run hard
   crash](#a-workflow-runs-mid-run-hard-crash-the-operators-page); reclaim
   re-pends the killed attempt.
3. A chain row is stuck mid-ladder: `taskq flows status <run_id>` names its
   claim headroom. Let the ladder run out, then step 1.
4. The chain is genuinely long and healthy: raise the rule's 3600 s threshold
   in your own copy.

## Retiring a queue

Use this when decommissioning a queue: close it to new placements, drain its
existing rows, and prove it is safe before stopping its consumers. Apply the
`01.00.61` post phase after the previous release's workers are gone and before
starting this procedure; `queues retire` refuses until its assignment fence
exists.

1. **Move assigned actors off the queue.**

   ```sh
   taskq actor-config move-queue mailer email_tier
   ```

   `queues retire` refuses while any `actor_config.queue` row still assigns the
   queue. The move does not carry durable overrides; it reports them as
   `override_jobs_on_old_queue`, and a retiring target refuses the move.

2. **Retarget or clear the pinned overrides.**

   ```sh
   # Choose one: move the pinned rows onto the new queue, or clear the pins.
   taskq queues retarget-overrides --from email --to email_tier
   #   -- or --
   taskq queues retarget-overrides --from email --clear
   ```

   Only `queue_override` changes; the placement label stays for history. The
   target queue is woken after committed batches, the clear path broadcasts a
   wake, and an aborted batch keeps its committed progress and is safe to
   re-run. A retiring target is refused, including an ordinary routing target
   restored by `--clear`.

3. **Announce retirement.**

   ```sh
   taskq queues retire email
   ```

   The database placement fence refuses new inserts and `queue` or
   `queue_override` updates that target the retiring queue, including raw SQL,
   batch or COPY, workflow and cron inserts, and DLQ redrive clones. Which
   callers see the typed refusal depends on the boundary: TaskQ's enqueue and
   operator paths translate it into `QueueRetiringError` (an HTTP enqueue
   answers `409 queue_retiring`), a cron fire records a schedule strike, and
   raw SQL or a raw workflow insert raises the database's own `23514`
   `jobs_queue_not_retiring` check violation. Existing rows keep draining
   because re-pend updates do not touch those columns.

4. **Prove the queue drained while consumers stay up.**

   ```sh
   taskq queues retirement-status email
   taskq queues retirement-status email --json
   ```

   Exit `0` (and `safe_to_stop_consumers: true` in `--json`) means the queue is
   retiring and no blocker remains, and consumers can stop. Exit `1` means the
   queue is not retiring (it still accepts new placements, so stopping
   consumers would strand them) or names the blocking categories: actor
   assignments, hot override rows in any status
   (pending or scheduled, running, and terminal retryable), non-override producer
   pending or scheduled rows, and assignment-routed pending or scheduled rows. Counts
   are bounded per category (1000 by default) and `capped` marks a saturated
   category; `blocking == 0` stays exact. `assignment_running` and
   `active_routed_rows` are context and do not add to the blocker total. Exit
   `2` is an input or read failure, not a drain verdict: an invalid queue name
   or a read deadline writes the reason to stderr and prints no status document
   (including with `--json`); nothing changed and the read is safe to re-run.

5. **Stop consumers, or reopen.** Stop the queue's workers once status exits
   `0`; keep them running on exit `1` or `2` until a later read exits `0`. If
   retirement was a mistake, `taskq queues unretire email` clears `retiring_at`
   and placements resume.

`taskq doctor` reports every retiring queue with its blocker breakdown and the
remedies above. The Admin UI queue pages show retirement state and blocker
counts read-only and offer no retire, unretire, or retarget control. The
migration rollout and revert DDL live in the [migration notes](upgrading/migrations.md#durable-queue-overrides-and-retirement-fence-010061).

## A workflow run's mid-run hard crash (the operator's page)

The executing process died mid-attempt (SIGKILL, OOM, the machine went away).
The run's rows stay running with a lease owned by a dead worker. Work through
this page top to bottom.

1. **Do not re-drive in-process and wait.** `FlowRunner.drive(flow_id,
   execute=True)` on a fresh runner runs no lock-reclaim sweep. It ticks to its
   `max_ticks` budget, returns the string `"max_ticks"`, and changes nothing.
   The in-process driver is a development tool for live runs, not a recovery
   tool.
2. **Reclaim belongs to the worker-hosted sweep.** The maintenance leader's
   expired-lock sweep waits out the dead claim's lease (`TASKQ_LOCK_LEASE`,
   60 s by default) plus the sweep cadence and the failed-beat cascade margin.
   A run that looks stuck for the first two minutes after a crash is the
   mechanism working. Confirm the new leader: the `maintenance_leader` row
   names a live worker and the expired sweep's counters move.
3. **What reclaim does with the killed child.** While retry budget remains, the
   row re-pends (`running` to `scheduled` to `pending`), the next claim advances
   `attempt`, and the ledger's idempotency absorbs any partially written effects.
   If budget is exhausted (`attempt >= max_attempts`), the row terminalises
   `crashed`.
4. **Resume through the fleet.** Use `drive(flow_id, execute=False)` on a
   runner (orchestration only; the fleet's workers execute the re-pended work),
   or keep a worker running. The kill-retry cycle is bounded by the child's
   claim counter, not its body-failure ladder, so budget `max_attempts=` for
   the crashes you expect. See [Retries](retries.md).
5. **Manual verbs refuse live rows.** `taskq flows retry <run_id> <node>`
   re-opens `status='failed'` rows only; live rows and other terminals are
   refused. `taskq job retry` refuses a running job and refuses any workflow
   graph node or `__flow__` root outright. A running row under a dead lease is
   step 2's patient, not a retry target. A terminal failed child is the retry
   verb's customer; a crashed or abandoned one is not (re-run under a new
   `run_key`).
6. **When re-drive is not wanted, cancel and re-issue.** `taskq flows cancel
   <run_id> --reason ...` resolves live rows in the same snapshot. Then
   re-issue the run under a new `run_key`; a terminal run's key is never
   reused. The step ledger replays recorded substeps, so re-execution is
   absorbed when the workflow is idempotent.

## A schema change under a live fleet: the online `NOT NULL` pattern

This is the runbook for adding a `NOT NULL` column to a hot TaskQ table
(`jobs` first) while workers keep dispatching. `jobs` uses `fillfactor = 80`
and has two `BEFORE UPDATE OF status` triggers, and a claim round touches it
every dispatch interval. A DDL that takes `AccessExclusiveLock` for a full
table scan is a write outage.

PostgreSQL 18 separates "enforce from now on" from "prove existing rows satisfy
it". Run two statements in this order:

```sql
-- AFTER the backfill, enforce for later writes. Catalogue-only, no scan.
ALTER TABLE taskq.jobs
  ADD CONSTRAINT jobs_tenant_id_nn NOT NULL tenant_id NOT VALID;

-- Prove existing rows. Reads and writes continue.
ALTER TABLE taskq.jobs VALIDATE CONSTRAINT jobs_tenant_id_nn;
```

What trips operators:

- **`ALTER COLUMN ... SET NOT NULL NOT VALID` is a syntax error.** The
  `NOT VALID` form exists only for `ADD CONSTRAINT ... NOT NULL col`. A bare
  `SET NOT NULL` takes `AccessExclusiveLock` and scans the table.
- **Backfill before adding the constraint.** Deploy writers that populate the
  column, add the column (metadata-only without a `DEFAULT`), backfill in
  bounded batches while it is nullable, then add and validate the constraint.
  `NOT VALID` skips the initial scan, not enforcement: adding it early makes
  unrelated status updates fail on rows still awaiting backfill.
- **Hypertables propagate chunk by chunk.** On TimescaleDB, `NOT VALID` lands
  on every existing chunk, and `VALIDATE CONSTRAINT` on the parent validates
  the parent and all chunks. Run the validation in a low-churn window, and on a
  large `job_events` hypertable skip chunks the retention job is about to drop.
- **Check the verdict.** `pg_constraint` reports `convalidated = true` per
  relation (parent and, on a hypertable, each chunk). A `false` on any chunk
  means that chunk's rows are not proven.
- **Watch the table afterwards.** `taskq doctor`'s hot-table health line
  reports the new-page-update ratio. An added column that no longer fits the
  page's free space shows up as a jump; see
  [Database performance knobs](ops.md#database-performance-knobs).

## Repacking a bloated hot table on PG 19: `REPACK (CONCURRENTLY)`

This is the DBA operation for inherited bloat on `jobs` or an archive table
that a lowered `fillfactor` cannot recover. PostgreSQL 19 ships
`REPACK (CONCURRENTLY)` as a server command. TaskQ ships no CLI wrapper for
it. Run it in `psql`; the version gate is the server's.

!!! warning "`REPACK (CONCURRENTLY)` is not MVCC-safe"
    A transaction using a snapshot taken before the repack started reads the
    table as empty after the repack commits. That includes a long-running admin
    query, an open `psql` session, and a repeatable-read replica transaction.
    No long-lived transaction may span the repack on a table anyone reads
    concurrently. This is why it must never run automatically from a job
    runner.

```sql
-- Set a lock budget first: an unbounded wait on a hot table queues every
-- enqueue behind it.
SET lock_timeout = '5s';

-- Always name the table.
REPACK (CONCURRENTLY) taskq.jobs;
```

What refuses, and what to do instead:

- **Bare `REPACK` with no table and no option.** It rewrites every table and
  materialized view the role can maintain, holding `ACCESS EXCLUSIVE` on each.
  Never run it against a live database.
- **TimescaleDB hypertables.** The concurrent form refuses a hypertable parent.
  Repack each chunk (a plain table), or use the columnstore compression and
  retention drop cycle from [TimescaleDB](timescaledb.md).
- **Partitioned tables.** `CONCURRENTLY` refuses the parent. Repack each leaf
  partition individually.
- **Execution context and replica identity.** It cannot run inside a
  transaction block. Name a table with a primary key or index-based replica
  identity, or the concurrent form refuses it.
- **Invalid indexes.** Any `INVALID` index aborts the repack. Run `taskq
  migrate status` (which lists invalid indexes and checksum drift) or check
  `pg_index.indisvalid` first.
- **Privileges.** The role needs `MAINTAIN` on the table.
- **`lock_timeout`.** Set one for every repack against a live fleet, as above.
- **Late failures on a busy table.** DDL from another transaction during the
  repack fails it, and so does crossing roughly 104 million rows updated or
  deleted while it runs. `taskq.jobs` is that table on a live fleet. Repack in
  a low-churn window, keep deploys out, and watch
  `SELECT * FROM pg_stat_progress_repack;`.
- **A free repack replication slot.** The concurrent form refuses when
  `max_repack_replication_slots` has none free.
- **Disk for the copy.** Budget free space at least equal to the table plus
  its indexes.

Afterwards, re-check `taskq doctor`'s hot-table health line. The
new-page-update ratio should drop.

## Read-your-writes on a read replica: PG 19 `WAIT FOR LSN`

This is the pattern for teams that add read replicas to a TaskQ database and
need read-after-write across the replication hop. PostgreSQL 19 ships
`WAIT FOR LSN`. TaskQ ships no wrapper and no HTTP LSN routing; it is session
discipline in the application that needs the guarantee.

```sql
-- 1. On the PRIMARY, after the commit you must read, capture the insert LSN:
SELECT pg_current_wal_insert_lsn();

-- 2. On the REPLICA, before opening the read's own snapshot:
WAIT FOR LSN '0/1B2C3D4E' WITH (TIMEOUT '5000ms', NO_THROW);
-- Read only when the returned status is 'success'.
```

Details that bite:

- **Run it before a snapshot or lock.** `WAIT` is a top-level command, not a
  function or `DO` body. Run it outside a transaction or as the first statement
  of one, before the reading transaction acquires a snapshot or lock.
- **`NO_THROW` returns a status string.** Possible results are `success`,
  `timeout`, and `not in recovery` (with spaces). Require `success`. Without
  `NO_THROW`, the unsuccessful outcomes raise.
- **Timeouts below 1 ms become forever.** A value of 0.5 ms or less rounds to
  0, and 0 means wait indefinitely. Use at least 1 ms.
- **Timeline switches are the edge.** `WAIT` compares only the numeric LSN. A
  standby following an upstream timeline switch can report `success` once its
  numeric position passes the target. After a failover, re-capture the LSN from
  the promoted primary and validate the expected timeline.

TaskQ's own reads run against the primary DSNs you configure. This runbook is
for applications that put their own read path on a replica alongside TaskQ's
tables.

## Related documentation

- [Observability](observability.md): the metrics these alerts evaluate.
- [Configuration](configuration.md): the sweep, writer, and cron settings
  referenced above.
- [Troubleshooting](troubleshooting.md): symptom-first diagnosis.
