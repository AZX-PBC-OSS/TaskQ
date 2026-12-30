# Operational insights

`taskq.insights` is a read-only SQL layer over the job ledger. It answers the
questions live metrics cannot: how long work waited, whether the fleet is
imbalanced or overprovisioned, how long a queue needs to drain, whether a cron
schedule is producing faster than it clears, and how a queue splits across
pending, scheduled, and running.

It is a library, not an endpoint. Every `fetch_*` function takes a connection
you own and a schema name, and returns plain rows. Nothing writes. The module
imports without FastAPI or a running worker, so scripts and notebooks can use
it.

`taskq insights` renders the same statements as tables, and the admin insights
page renders them in HTML.

## What the numbers mean

Five facts explain most confusion:

1. **Wait per attempt is `started_at - scheduled_at`.** `scheduled_at` is when
   the attempt became due; `started_at` is when the claim stamped it.
2. **Deferrals move `scheduled_at` forward.** `snooze_count` counts an actor's
   own `Snooze`; `rate_limit_blocked_count` counts rate-limit and reservation
   denials. Rows carrying either counter land in the `deferred` segment. An
   operator snooze moves the time but leaves the counters alone, so that row
   stays `clean` while its deferred time is still excluded.
3. **Retries leave no per-attempt due stamp.** The retry path re-stamps
   `scheduled_at`, so an earlier attempt's wait is not recoverable from the
   row. A retried job with no deferral counters contributes its final
   attempt's wait to `clean`.
4. **Terminal history spans `jobs` and `jobs_archive`.** Every windowed query
   unions both tiers, so there is no blind spot at the prune boundary. A
   window older than the archive retention answers over the surviving rows
   only.
5. **Cron jobs enqueue as pending at fire time**, except future-scheduled fires
   such as the DST `allof` occurrence. The DST double fire is by design. A
   budget-deferred fire enqueues no row at all; its record is the
   `taskq_cron_budget_deferrals_total` counter and the
   `cron-fire-budget-deferred` log event. An overlap-suppressed fire under
   `overlap="skip"` likewise enqueues no row; its record is the
   `taskq_cron_overlap_suppressions_total` counter and the
   `cron-overlap-suppressed` log event.

The layer is Postgres-only. Redis carries live signals only, with nothing
durable to aggregate. The SQL runs on plain Postgres and TimescaleDB
hypertables; on hypertables, chunk pruning supplies the window bounds.

## Live routing versus historical labels

`jobs.queue` is the recorded placement label. By default, an explicit enqueue
writes the same queue into `jobs.queue` and `jobs.queue_override`; `durable=False`
leaves the override NULL. Retargeting changes
only `queue_override`, so the placement label survives as history. Live
pending, scheduled, and running projections resolve the effective routing
target first:
`queue_override` when set, otherwise the actor's stored `actor_config.queue` for
an unpinned re-pended row, otherwise `jobs.queue`. That applies to
`fetch_queue_imbalance` depth, scheduled wave, due counts, and oldest due age,
to every `fetch_queue_status_counts` live column including `running_count`, to
the routing
queue in `fetch_stranded_jobs`, and to the live queue gauges. A queue's
pending, scheduled, and running numbers therefore describe the same routing
population, and a claimed override row counts under the queue whose workers
serve it.

Historical and terminal reads never join current `actor_config`: grouped
terminal reads stay keyed on the recorded `jobs.queue` placement label. That
covers `fetch_wait_distribution` and the terminalisation arms of
`fetch_overprovisioning` and `fetch_drain_estimates` (via the shared
`_DONE_CTE`), plus the terminal inputs of `fetch_queue_status_counts`.
`fetch_queue_imbalance` and `fetch_queue_status_counts` are live-only: their
terminal arms do not exist. `fetch_failure_summary` and `fetch_failure_trend`
count terminal rows across both tiers without regrouping them by queue.
Retargeting an override moves live pending, scheduled, and running counts to
its new target immediately, while jobs that already finished remain in their
placement label's history. `fetch_overprovisioning` and `fetch_drain_estimates`
mix the two definitions on purpose: their due depth is effective-routed while
their terminalisation rate is placement-labeled.

Two reads keep actor-assignment grouping rather than per-row effective routing.
`fetch_actor_backlog` groups every row of an actor under the actor's stored
`actor_config.queue`, and `fetch_queue_imbalance`'s `actor_capacity`,
`routed_actor_count`, and `uncapped_actor_count` describe stored actor
assignments. A queue that receives override rows from actors assigned elsewhere
can therefore show depth with zero routed actors; read those columns together
with the queue's live state.

```python no-exec - placeholder connection string
from datetime import timedelta

import asyncpg

from taskq.insights import (
    INSIGHTS_TREND_BUCKETS,
    INSIGHTS_WINDOWS,
    fetch_actor_backlog,
    fetch_cron_ledger,
    fetch_drain_estimates,
    fetch_failure_summary,
    fetch_failure_trend,
    fetch_open_dead_letter_summary,
    fetch_overprovisioning,
    fetch_queue_imbalance,
    fetch_queue_partitions,
    fetch_queue_status_counts,
    fetch_stranded_jobs,
    fetch_wait_distribution,
    fetch_worker_busy_ratio,
)

conn = await asyncpg.connect("postgresql://user:pass@localhost:5432/mydb")
rows = await fetch_queue_imbalance(conn, schema="taskq", worker_liveness_seconds=30)
```

`INSIGHTS_WINDOWS` is `1h`, `6h`, `24h`, `7d`. `INSIGHTS_TREND_BUCKETS` names
the bucket size used for each window.

## Wait distribution

```python no-exec - fragment, conn and timedelta come from above
rows = await fetch_wait_distribution(conn, schema="taskq", window=timedelta(hours=1))
rows = await fetch_wait_distribution(
    conn, schema="taskq", window=timedelta(hours=6), per_actor=True
)
```

One row per queue and segment, or per actor, queue, and segment with
`per_actor=True`. Columns are `count`, `p50_wait_s`, `p95_wait_s`, and
`max_wait_s`. The `queue` grouping is the recorded placement label.

Segments:

- `clean`: no deferral counters. Write the queue latency SLO against this
  segment.
- `deferred`: rows that carry a deferral counter. Read these under a separate
  SLO or exclude them.

Example:

```text
clean     count=10  p50_wait_s=2.5   p95_wait_s=3.0   max_wait_s=3.0
deferred  count=1   p50_wait_s=45.0  p95_wait_s=45.0  max_wait_s=45.0
```

The clean p50 is the queue number. The 45 s deferred row is an actor's own
snooze. If `deferred` grows faster than `clean`, look at rate limits and actor
snooze usage, not worker count.

`max_wait_s` on `clean` is the outlier alarm. A rising clean p95 with flat
throughput means dispatch is falling behind, not that jobs got slower.

## Queue imbalance and actor backlog

```python no-exec - fragment, conn comes from above
rows = await fetch_queue_imbalance(conn, schema="taskq")
rows = await fetch_actor_backlog(conn, schema="taskq")
```

Per queue, `fetch_queue_imbalance` returns:

| Column | Meaning |
|---|---|
| `depth` | pending rows due now, grouped by effective routing queue |
| `scheduled_depth` | all scheduled rows, including future ones, grouped by effective routing queue |
| `wave_min_scheduled_at` / `wave_max_scheduled_at` | span of the scheduled wave |
| `live_workers` | workers subscribing the queue whose `last_seen_at` is inside the liveness window |
| `actor_capacity` | sum of routed actors' `max_concurrent` |
| `effective_capacity` | actor capacity times live workers |
| `utilization` | `depth / effective_capacity` |
| `oldest_due_age_s` | age of the oldest due pending row |
| `routed_actor_count` / `uncapped_actor_count` | how many actors route here and how many have no cap |
| `paused_at` | the pause instant, if paused |
| `due_scheduled_count` / `oldest_due_scheduled_age_s` | scheduled rows already due and not yet promoted |

Read it like this:

- `utilization > 1`: more due work than one wave of capacity can claim. Add
  workers or raise the routed actors' `max_concurrent`.
- `utilization IS NULL` with `depth > 0`: zero effective capacity. Either no
  live worker serves the queue, or every routed actor is uncapped. Check the
  actor counts before calling it starvation.
- Large `depth` with small `oldest_due_age_s`: a burst.
- Small `depth` with large `oldest_due_age_s`: a strand.
- Non-zero `due_scheduled_count` that persists: promotion is not running. See
  [TaskQPromotionStalled](runbooks.md#taskqpromotionstalled).

Per actor and queue, `fetch_actor_backlog` returns `backlog` (pending and
scheduled), `running`, `max_concurrent`, `saturation` (`running / cap`), and
`unservable_backlog` (work still waiting after the next full claim wave). The
`queue` column is the actor's stored `actor_config.queue` assignment, not the
effective target of each row; use `fetch_queue_imbalance` or
`fetch_queue_status_counts` for effective per-queue live depth.

On `wf`, `running` includes each live workflow run's root row, which holds no
dispatch slot. A `wf` row can read saturated while dispatch still admits its
steps.

## Overprovisioning and worker busy ratio

```python no-exec - fragment, conn and timedelta come from above
rows = await fetch_overprovisioning(conn, schema="taskq", window=timedelta(hours=24))
rows = await fetch_worker_busy_ratio(conn, schema="taskq", window=timedelta(hours=24))
one = await fetch_worker_busy_ratio(
    conn, schema="taskq", window=timedelta(hours=24), worker_id=worker_id
)
```

`overprovisioned` is true when a queue has live workers, zero due depth, and
fewer terminalisations across the window than workers. The raw inputs ride
beside the verdict. One window is a hypothesis; three consecutive windows is a
fleet to shrink.

Per worker, `busy_ms` sums attempt durations over the window, `observed_ms` is
the worker's tenure capped at the window, and `busy_ratio` is the quotient. A
near-zero ratio on a worker that still heartbeats means idle. A near-one ratio
means saturation.

A low terminalisation rate can also mean long jobs on a busy fleet. Cross-check
`busy_ratio` before shrinking.

## Drain estimates

```python no-exec - fragment, conn and timedelta come from above
rows = await fetch_drain_estimates(conn, schema="taskq", window=timedelta(hours=1))
```

`eta_seconds` is `depth` divided by the window's completion rate, normalized
to completions per second. `has_traffic` says whether the window carried any
completions. When it is false, `eta_seconds` is `NULL`, never zero; zero would
read as "already drained".

The estimate assumes the next window looks like the last, workers stay up, and
nothing new arrives. The `scheduled_depth` wave is incoming work the estimate
does not include. Read the two together before promising a drain time.

## Cron fan-out ledger

```python no-exec - fragment, conn and timedelta come from above
rows = await fetch_cron_ledger(conn, schema="taskq", window=timedelta(hours=1))
```

One row per schedule, found through the durable `cron_schedule_id` metadata
stamp on every cron-enqueued job:

| Column | Meaning |
|---|---|
| `fires_window` / `cleared_window` | fires enqueued in the window and how many reached a terminal state |
| `fires_prior` / `cleared_prior` | the same pair for the prior equal window |
| `outstanding` | the schedule's non-terminal rows right now, including future-scheduled fires |
| `runaway_trending` | fires exceeded clearance in both windows |

Clearance lags fires at the window's right edge, so the ratio is a trend, not
an instant. One window is a burst; two consecutive windows is a runaway.

An `allof` schedule legitimately doubles a fire in the DST overlap hour. A
budget-deferred fire enqueues no row, so a deferral reads as zero fires here;
the `taskq_cron_budget_deferrals_total` counter records it. An overlap-suppressed
fire likewise enqueues no row; `taskq_cron_overlap_suppressions_total` and the
`cron-overlap-suppressed` log event record it.

## Stranded work

```python no-exec - fragment, conn comes from above
rows = await fetch_stranded_jobs(conn, schema="taskq", worker_liveness_seconds=30)
```

One row per actor with pending or scheduled work no live path can progress.
The read is bounded by distinct actors, not backlog depth. It is the same
statement the leader's stranded-jobs detector and `taskq doctor` run, so the
gauge and the report cannot disagree.

Each row counts four reasons, and a row belongs to exactly one by precedence:

| Reason | Meaning |
|---|---|
| `workflow_root_missing` | a workflow node whose run lost its `__flow__` root row; no claim fence admits it |
| `no_actor_config` | the actor has no stored config, so dispatch never selects it |
| `unserved_queue` | the effective routing queue has no live worker, including a durable `queue_override` target |
| `stamp_unresolved` | a dead `metadata.hold` stamp the hold reconcile will clear |

`workflow_root_missing` rows also carry up to ten lexicographic flow IDs.
`unserved_queue` rows name the queues. `total` is the actor's count across all
four reasons.

## Tenant partitions

```python no-exec fragment, conn comes from above
page = await fetch_queue_partitions(conn, schema="taskq", queue="multi", limit=50)
for partition in page.partitions:
    print(
        partition.partition_digest,
        partition.held_slots,
        partition.occupied_in_cap,
        partition.max_concurrent_per_key,
    )
next_cursor = page.next_after
```

One page of a `round_robin` queue's partitions that hold live leases now.
`partition_digest` is the full SHA-256 of the fairness key; operator surfaces
show a prefix. `held_slots` counts every live lease, including surplus left by
a cap shrink. `occupied_in_cap` counts only rows below the current budget, the
occupancy the claim-time damper charges.

`queue` is required because the read seeks the queue's segment of the bucket
index. `limit` is 1 to 200 and defaults to 50; an out-of-range value raises
`ValueError` rather than clamping. Pass `next_after` back as `after` to page.
Complete partitions are paginated, so a partition never straddles a page.

`taskq queues partitions` and the admin queue page use the same reader.

## Fleet status snapshot

```python no-exec fragment, conn comes from above
rows = await fetch_queue_status_counts(conn, schema="taskq", limit=200)
queues_truncated = len(rows) > 200
```

One bounded page of per-queue live state, ordered so a cap never hides an
actionable queue: paused queues first, then queues carrying work, then the rest
by name. Pending, scheduled, and running counts all use the effective routing
queue, so one row describes the routing population its workers actually serve.

Each row carries:

- `pending_count`, `due_pending_count`, `oldest_due_pending_age_s`
- `scheduled_count`, `due_scheduled_count`, `oldest_due_scheduled_age_s`
- `running_count`
- `mode`, `paused_at`, `paused_age_s`, `max_concurrent`,
  `max_concurrent_per_key`
- `held_slots` and `draining_slots`

`limit` is 1 to 200. The statement reads one row beyond the page, so truncation
is `len(rows) > limit`, not `len(rows) == limit`.

## Failure windows

```python no-exec fragment, conn, INSIGHTS_WINDOWS, and INSIGHTS_TREND_BUCKETS come from above
summary = await fetch_failure_summary(conn, schema="taskq", window=timedelta(hours=24))
trend = await fetch_failure_trend(
    conn,
    schema="taskq",
    window=INSIGHTS_WINDOWS["24h"],
    bucket=INSIGHTS_TREND_BUCKETS["24h"],
)
```

Both count terminal `failed` and `crashed` rows from both tiers.
`fetch_failure_summary` returns one row with the current and prior window
counts. `fetch_failure_trend` returns a dense series over two windows; empty
buckets appear with zero counts rather than gaps.

## Open dead letters

```python no-exec - fragment, conn comes from above
summary = await fetch_open_dead_letter_summary(conn, schema="taskq")
```

Returns the open episode count (bounded), whether the read was capped, and the
oldest open episode's timestamp and age. When nothing is open, the age is
`NULL`.

## From SQL to a decision

Use the in-database reads when you need a verdict, and the Prometheus series
when you need a trend.

| Question | Read | Action |
|---|---|---|
| Are queues starved? | `fetch_queue_imbalance.utilization > 1` sustained | add workers or raise actor caps |
| Is a strand hiding behind low depth? | `oldest_due_age_s` climbing with low depth | check priority, fairness, and unserved queues |
| Are actors the constraint? | `fetch_actor_backlog.saturation` at 1 with unservable backlog | raise `max_concurrent` or move the actor |
| Is the fleet idle? | `fetch_overprovisioning.overprovisioned` plus low `busy_ratio` | shrink after three windows |
| How long to drain? | `fetch_drain_estimates.eta_seconds` with `has_traffic` | size the action to the window |
| Is cron falling behind? | `fetch_cron_ledger.runaway_trending` | add capacity or lengthen the period |
| Why can a job not run? | `fetch_stranded_jobs` reason | follow the stranded-jobs runbook |
| Which tenant is spending the budget? | `fetch_queue_partitions` | inspect or cap that tenant |

## The scrape covers trends, SQL covers verdicts

Prometheus carries the live series for dashboards and alerts:
`taskq_queue_depth`, `taskq_queue_live_workers`,
`taskq_jobs_oldest_pending_age_seconds`, `taskq_jobs_oldest_due_age_seconds`,
`taskq_jobs_actor_backlog`, `taskq_jobs_running`,
`taskq_jobs_queue_wait_seconds`, and the maintenance gauges.

Some verdicts exist only in SQL because they need a windowed union over the
archive: overprovisioning, drain estimates, the cron ledger, and the failure
trend. That is what this layer is for.

## Contract and retention floor

`taskq.insights.INSIGHTS_CONTRACT_VERSION` versions the function set and
columns. A window older than the archive retention answers over the surviving
rows; on hypertables, retention drops whole chunks and the queries do not
re-derive that horizon. Widen a window only within the archive's floor.

## Related documentation

- [Operations](ops.md): the day-2 procedures that use these reads.
- [Observability](observability.md): the live metrics.
- [CLI](cli.md): `taskq insights`.
- [Runbooks](runbooks.md): what to do with a verdict.
