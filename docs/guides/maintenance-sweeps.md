# Maintenance sweeps

The maintenance sweeps are the leader's background repair loops: reclaiming
expired locks, failing overdue deadlines, promoting scheduled jobs, expiring
results, cleaning stale workers, pruning old rows, and completing batches whose
completion hook was lost. Bulk cancel, actor deregistration, and cron firing
share the same bounded-batch machinery.

Every path writes rows in bounded, individually committed batches. This guide
explains why the bounds exist, how to tune them, how schemas stay isolated, and
what happens when a bounded operation stops partway through.

For alert response, see [Runbooks](runbooks.md). For the setting rows, see
[Configuration](configuration.md).

## What runs

| Sweep | What it does | Cadence | Bound |
|---|---|---|---|
| expired-lock reclaim | re-pends retryable running jobs whose lease expired, or marks them `crashed`; a cancelled row becomes `cancelled` | every `TASKQ_SWEEP_INTERVAL` (30 s) | up to 2 x `event_writer_batch_size` rows plus deferrals per call, drained up to `TASKQ_SWEEP_DRAIN_BATCHES` batches |
| deadline exceeded | fails jobs past `schedule_to_close` with `DeadlineExceeded` | every sweep interval | same |
| scheduled promotion | moves due scheduled jobs to pending and wakes the affected queues | every 1 s | one batch per tick |
| leaked reservation slots | releases expired reservation slots; deletes rows a shrunken cap marked draining | every sweep interval | `event_writer_batch_size` rows per call |
| queue caps | reconciles stored queue caps against reservation slot buckets | every sweep interval | one rotation slice per batch |
| result expiry | nulls expired stored results | every sweep interval | `event_writer_batch_size` per batch |
| stale workers | deletes workers whose heartbeat went stale | every sweep interval | `event_writer_batch_size` per batch |
| stale batches | completes active batches whose hook was lost | every sweep interval | `event_writer_batch_size` per batch |
| event retention | deletes `job_events` rows older than `TASKQ_EVENT_RETENTION_PERIOD` | every sweep interval; `0` disables | one 10000-row batch per tick, not drained |
| idle keyed rows | deletes keyed reservation and rate-limit rows idle past `TASKQ_KEYED_ROW_RECLAIM_PERIOD` | every sweep interval; `0` disables | one 256-row batch per table per tick |
| keyed and partition eviction | evicts each worker's own idle keyed entries and drains reservation reclaim sets | every sweep interval, on every worker | bounded by the keyed guardrails |
| prune and archive expiry | moves terminal jobs to `jobs_archive`, then deletes old archive rows | daily by default (03:00 and 04:00 UTC) | `TASKQ_PRUNE_BATCH_SIZE` (10000) |
| batch prune (`batch_prune`) | deletes completed batches past retention with no remaining member jobs | daily, right after job prune | 1000-row batches (`DEFAULT_CHUNK_SIZE`) |
| dead-letter prune | deletes closed episodes past `TASKQ_DLQ_CLOSED_RETENTION_PERIOD` | every sweep interval; `0` disables | `TASKQ_PRUNE_BATCH_SIZE`, drained |
| cron tick | fires due schedules | every 1 s | `TASKQ_CRON_TICK_LIMIT` schedules |
| bulk cancel and force deregistration | on-demand client operations | on call | `event_writer_batch_size` per batch, drained |
| workflow cancelled claims | finishes cancelled workflow nodes past the grace ladder | every sweep interval | `event_writer_batch_size` candidates per pass |
| workflow run holds | reclaims orphaned run-coupled reservation slots | every sweep interval | `event_writer_batch_size` candidates per pass |

`TASKQ_SWEEP_INTERVAL` governs the ticks. `TASKQ_SWEEP_DRAIN_BATCHES` governs
how much each tick does: one iteration runs each sweep once, then drains up to
that many batches before leaving the rest for the next tick.

The scheduled-wake and cron loops are different: they tick every second and run
exactly one bounded batch. Their backlog drains across ticks.

## Why batches are bounded

`job_events` feeds the crash-reclaim feed that `watch_reclaims` consumers read.
The bounds protect two things at once.

### The ratchet

Before batches, a sweep did all its work in one transaction. Once the backlog
outgrew the transaction deadline, the sweep could never commit: it timed out,
rolled back, retried, and timed out again. Nothing progressed, the backlog grew,
and the fleet looked healthy because the failure was leader-side.

Do not add workers in this state. Extra workers consume pending jobs, but
promotion and reclaim are leader work.

### The visibility watermark

`TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY` (2 s default) is a trailing margin:
`poll_reclaim_events` returns only rows older than it, so a sibling transaction
holding a lower event id has time to commit. That guarantee assumes no writer
holds a transaction open longer than the margin between its INSERT and COMMIT.
An unbounded batch violates it and can cause a silently missed event: a lower
id commits after the cursor passed it.

### The defense

| Layer | What it does |
|---|---|
| bounded batches | one call transitions at most `event_writer_batch_size` rows with a constant number of statements in one short transaction |
| server-side `statement_timeout` | each batch applies `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` (1750 ms default, 7/8 of the watermark); a slow batch is aborted, not silently slow |
| batch size | keeps a healthy database off the timeout in the first place |

The timeout is the enforcement because a wrong batch size degrades throughput
gracefully, while only a server-side abort stops a slow batch from crossing the
watermark.

Every batch commits before the next starts. A stopped drain keeps its progress
and resumes on the next tick. There is no cursor because each batch transitions
the rows it selects, so the eligible set shrinks monotonically.

Worked example at the defaults: a 50000-row expired-lock backlog drains at up
to 1600 rows per 30 s tick, or about 16 minutes, with every 100-row batch
durable when it commits. If you expect a large planned recovery, raise
`TASKQ_SWEEP_DRAIN_BATCHES` for the duration instead of removing the bound.

### Supporting choices

- Batch bounds are applied with `SET LOCAL` semantics inside the batch
  transaction, so they never leak onto the pooled connection or a caller's
  transaction.
- A cumulative `transaction_timeout` backs up the per-statement bound. Reaching
  it terminates the backend and counts as the deadline family.
- Row selection uses `statement_timestamp()` so the planner can use an index.
  Written timestamps use `clock_timestamp()` so they agree with
  `job_events.occurred_at`. Batched event timestamps are spread by a
  microsecond ladder so rows remain distinct and ordered.

## Tuning

### Batch size

`TASKQ_EVENT_WRITER_BATCH_SIZE` (default 100) is the rows one committed batch
may touch. A reclaim batch costs about 0.85 ms per row on loopback, so 100 rows
is roughly 85 ms locally and 300 ms at a 3 ms managed round trip. That is a
wide margin under the 2 s watermark.

Lower it when [TaskQSweepTimeouts](runbooks.md#taskqsweeptimeouts) fires. Do not
raise `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` past the watermark margin to
compensate: an aborted batch is visible, a watermark violation is not.

The 10000 ceiling is not the real ceiling. A healthy batch should stay well
under the timeout. The prune sweep's 10000-row default is a different risk
class because it writes no events.

### Statement timeout

`TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` (default 1750) is 7/8 of the
watermark, leaving an eighth for commit. If you raise
`TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY`, raise this with it and keep it below the
margin.

### The breaker and reduced tier

Three consecutive aborted batches within `TASKQ_SWEEP_BREAKER_WINDOW_SECS`
(600 s) latch the sweep to a reduced batch size:
`max(1, <configured batch size> // TASKQ_EVENT_WRITER_REDUCED_BATCH_DIVISOR)`,
where the configured batch size is each sweep arm's own (`prune_batch_size`
for the prune family, `event_retention_batch_size` for the retention sweep,
`event_writer_batch_size` for the rest). The default divisor is 4.

A success between failures resets the count. A latched breaker never unlatches
for the rest of the process lifetime. A timeout from a brief lock pile-up is
not evidence that the next full batch will fit, and flapping between tiers is
worse than a stable smaller batch.

Recovery is a restart. [TaskQSweepDegraded](runbooks.md#taskqsweepdegraded)
compares the used size against the configured size, so no threshold drifts.

The breaker wraps the three promotion and reclaim sweeps. Result expiry, stale
workers, and stale batches pass their size explicitly and are not wrapped.

### Drain batches

`TASKQ_SWEEP_DRAIN_BATCHES` (default 8) caps how much one tick consumes. The
bound keeps one sweep from monopolizing the loop and keeps the stale-tick
watchdog happy. Raise it for a known-large recovery.

### Sweep interval

`TASKQ_SWEEP_INTERVAL` (default 30 s) is the tick period. Lower it to shrink
crash-recovery latency at the cost of more queries. The readiness check calls a
sweep stalled after three of its own intervals without a success, so this value
also sets that detector's sensitivity.

### Cron tick limit

`TASKQ_CRON_TICK_LIMIT` (default 100 schedules) bounds one cron tick. A larger
catch-up burst drains across one-second ticks. The tick runs under
`TASKQ_DISPATCHER_COMMAND_TIMEOUT`, so a stalled database errors the tick
instead of stretching it.

## What degradation looks like

- `taskq_maintenance_leader_sweep_timeouts_total{ sweep_name }` rising. A
  sustained rate means aborted batches. A sampler name under this counter means
  a gauge read failed, not a batch.
- `taskq_maintenance_leader_sweep_batch_size` below
  `taskq_maintenance_leader_sweep_batch_size_configured` on the same worker:
  the reduced tier.
- `taskq_maintenance_leader_sweep_last_success_seconds` frozen while the
  process runs: a stalled sweep.
- The `/ready` body's `maintenance` object reports `degraded: true` with
  reasons when a sweep has not succeeded within three of its intervals or is on
  the reduced tier. This does not turn readiness into `503`; it is an operator
  signal in the body.
- A timed-out batch records duration but no rows for that aborted batch. If a
  multi-batch drain committed earlier batches, its row sample reports that
  committed prefix; a failure before the first commit emits no row sample.
  Read row counts beside the timeout counter.

A fresh process with no sweep samples reports `degraded: false` with "no
sweep has completed yet". If aborted batches latch the reduced tier before the
first success, the batch-size reason still reports `degraded: true`. On
demotion, the outgoing leader clears its sweep-health stamps so a follower does
not inherit a frozen view.

## Multiple schemas in one database

Two TaskQ schemas can share one Postgres database and one Redis database. The
schema name is the isolation boundary, enforced on both stores.

Postgres:

| Namespace | Format |
|---|---|
| advisory locks | `taskq:{purpose}:{schema}` |
| notify channels | `taskq_*_{tag}`, where the tag is a hash of the schema |
| tables | inside the schema |
| keyed locks | `taskq:{schema}:...` |

Redis:

| Key or channel | Format |
|---|---|
| token bucket | `taskq:{schema}:rl:tb:{name}` |
| sliding window | `taskq:{schema}:sw:{name}` |
| per-job progress | `taskq:{schema}:progress:{job_id}` |
| root-tree progress | `taskq:{schema}:tree:{root_job_id}` |
| schema progress | `taskq:{schema}:progress` |

Two deployments on the same schema name are one fleet by design. They share
jobs, actors, queues, rate limits, and schedules. Treat them as one deployment.

## Upgrade discipline for lock names

Advisory lock names are schema-qualified. There is no compatibility with old
unqualified names. During a rolling deploy across that change, old and new
workers hold different lock names and can both act as leader of one schema.

- Sweeps stay row-safe because every claim uses `FOR UPDATE SKIP LOCKED`.
- Cron gains a double-fire window because its advisory lock is what serializes
  ticks.
- Each worker reports healthy, so the fleet-level signal is
  `sum(taskq_maintenance_leader_is_leader) != 1`.

Adopt a release that changes lock names by restarting the fleet, not by rolling
it. The exposure is the deploy window. Once no old process remains, one leader
per schema exists again. See
[TaskQLeaderLockContention](runbooks.md#taskqleaderlockcontention).

## Failure semantics

### Bulk cancel and deregistration

`JobsClient.cancel_where()` and `deregister_actor(force=True)` drain in bounded
committed batches with the same statement timeout. A mid-run failure leaves
partial progress, and a re-run continues where it stopped. Already-cancelled
rows fall out of the predicate.

Termination keys on the window count, not the affected count: a dispatcher
claiming a row between snapshot and lock does not end the drain early.
Deadlocks are retried per batch with backoff. A batch's rows are counted only
after its event writes succeed.

Force deregistration refuses if the actor has running jobs. It finishes with one
transaction for the schedule disable, config delete, terminal-history count, and
optional queue purge.

### Cron

Each schedule is planned independently. A payload factory error or a missing
actor config fails only that schedule, bumps its failure count, and stores the
error text.

An infrastructure failure in the batched enqueue fails the whole tick. The
transaction rolls back, schedules stay due because `next_fire_at` was never
advanced, and the next one-second tick retries. Failure bookkeeping rolls back
with it; the metric and span still record the attempt.

### NUL bytes in error text

Actor exception text is uncontrolled, and a NUL cannot be stored in a Postgres
text column.

- Derived text (an exception message or traceback, a schedule's
  `last_fire_error`) is sanitized: NULs become the visible `\x00` escape.
  Rejecting would strand the job and re-run its side effects forever.
- Caller-supplied values (payloads, metadata, labels, keyed names) are rejected
  with `ValueError` at the boundary. A NUL there is a data defect, and a raw
  driver error would be misclassified as transient.
- In cron, sanitizing also protects the batched failure update: one raw NUL
  would abort the whole statement and lose bookkeeping for every schedule in
  the tick.

### Leader failover

Sweeps run on the elected leader. When it dies, they stop until a follower
takes over: the follower waits out `TASKQ_LEADER_LEASE` (40 s default) plus at
most one heartbeat tick. The new leader's first pass runs the full cycle.

A deferred job can therefore sit unpromoted for about
`TASKQ_LEADER_LEASE + one sweep cycle` after a leader death. The same arithmetic
bounds every sweep's stall. The `{schema}.maintenance_leader` row naming a live
worker is the takeover receipt.

Followers park the prune and archive-expiry loops with no timers, no database
checkouts, and no missed-fire warnings. A leader waiting for the next scheduled
fire wakes immediately on demotion and parks. If a daily fire falls inside the
leader failover window (resolved leader lease plus heartbeat interval plus
twice the dispatcher command timeout plus twice the larger of reload factory
timeout and Postgres connect timeout, plus the observed pre-promotion
takeover-recovery duration; 120 s at the defaults when no recovery ran), the
next leader catches it up immediately and logs
`prune-fire-catchup` or
`archive-expiry-fire-catchup` at INFO with the scheduled fire time and delay.
If the most recent daily fire is older than that window, whether because of a
longer leaderless outage or a routine daytime rolling deploy, the next leader
waits for the following scheduled fire instead of running an off-window sweep,
provided no retry debt remains. Retry debt is the separate, longer horizon: a
failed or demotion-cut attempt arms the intra-day backoff ladder (60 s
doubling, capped at 30 minutes), a follower stay shorter than the longer of
the failover window and that cap preserves it, and the same pod regaining
leadership finishes the unfinished day at its backoff wake. A drain cut by
a shutdown signal, either the graceful shutdown start (rolling deploys and
self-isolation arm it first, and the worker hands over leadership on it
before the final shutdown event) or the final worker-wide shutdown, leaves
the day unstamped, arms no retry, and logs
`prune-drain-cut-shutdown` or `archive-expiry-drain-cut-shutdown` at INFO;
a drain cut by demotion outside a shutdown leaves the day unstamped and
logs `prune-drain-cut-demotion` or `archive-expiry-drain-cut-demotion` at
WARNING.
A capped parent-drain attempt works the same way as a failure: when the prune
drain or the archive-expiry parent drain hits its bounded attempt cap with
work remaining (`prune-drain-arm-capped`/`prune-drain-capped` or
`archive-expiry-batch-capped`/`archive-expiry-drain-capped` at WARNING), the
day is left unstamped and the intra-day retry ladder is armed.
Orphan cleanup has its own cap and ambiguity handling and is independent of
the parent-expiry day latch: `archive-orphan-cleanup-capped` and
`archive-orphan-policy-probe-ambiguous` preserve the in-process orphan cursor
(or leave it unchanged) and the parent-expiry day still completes, with the
next run resuming from that cursor.
`archive-orphans-cleaned` at INFO is the informational completion/outcome
summary (logged only when the automatic phase deletes rows, always by the
standalone helper), while `archive-orphan-cleanup-incomplete` at INFO records
a drain stopped at its gate; committed slices keep their cursor, and during
the automatic phase that gate stop also leaves the archive-expiry day
incomplete and retry-bound.
A sweep that resumes minutes past the missed fire on that path is recovery,
not an off-schedule retention bug.

## Workflow liveness guards

Retention and result expiry are workflow-aware. The guards use the existing
sweeps; they add no new loop.

- **Result expiry holds a parent row while its join has not fired.** A child's
  `result_expires_at` does not fire while a joined node still counts it as a
  parent. After the join fires, the subtree ages together. Without this guard,
  a reduce could read a partial record while every health check stays green.
- **Prune holds a parent row of a non-terminal run.** The sweep's ledger
  recount reads parent rows as truth, and a pruned parent mid-run breaks it.
  The guard also holds a finished run's `__flow__` root while any non-terminal
  child remains or an undelivered outbox intent awaits materialization. Pruning
  beneath a materialized child would leave no run to resolve, and the stranded
  detector would report `workflow_root_missing`.

A run that keeps non-terminal work holds its root until an operator
terminalises that work. The root itself stays present, so the stranded detector
does not name it. Identify the run from the per-run rollup: a terminal
`__flow__` root whose rollup still shows non-terminal node rows.

These guards are unconditional while workflows are enabled. `TASKQ_WORKFLOWS_ENABLED=false`
removes them for plain-actor fleets whose database role has no `wf_*` grants.
It is unsafe on a schema with active workflow runs: rows held only by workflow
liveness become prunable early. When disabled on a schema that still has
workflow tables, the expiry sweep logs `expiry-workflow-hold-disabled` once per
process and prune logs `prune-workflow-holds-disabled` once per invocation.

The guards use the database clock. To test an expiry, shorten
`result_expires_at` on the rows; advancing a fake clock moves nothing the sweep
reads.

## Related documentation

- [Configuration](configuration.md): the sweep, writer, and retention settings.
- [Runbooks](runbooks.md): sweep timeout, degradation, and promotion alerts.
- [Observability](observability.md): the sweep series and sample rules.
- [Scaling](scaling.md): why adding workers does not fix a stalled sweep.
