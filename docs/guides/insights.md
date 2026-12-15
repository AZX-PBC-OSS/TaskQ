# Operational Insights (SQL)

`taskq.insights` is a pure-read SQL layer over the job ledger. It answers
the operator questions the live telemetry cannot: how long work **waited**,
whether the fleet is **imbalanced**, whether it is **overprovisioned**, how
long a queue needs to **drain**, and whether a cron schedule is **fanning
out** faster than it clears.

It is a library surface, not an endpoint: every `fetch_*` function takes a
connection you own (an `asyncpg` connection or pool proxy) plus your schema
name, and returns plain rows — dicts per aggregate row, and a frozen
`StrandedActorJobs` record for the stranded read, whose four per-shape counts
and their precedence are one thing a dict would let a caller mistype.
Nothing writes, nothing blocks a worker, and the module imports without
`asyncpg` or FastAPI present — scripts, notebooks and deploy steps can use it.

The layer's built-in consumer is `taskq doctor`: its STARVED,
OVERPROVISIONED, SLOW DRAIN and CRON LAG findings are these statements'
verdicts over the 24h window, with each threshold's derivation and the
remedies documented in
[cli.md: The operational-insight findings](cli.md#the-operational-insight-findings)
(and the troubleshooting entry, §16). `fetch_stranded_jobs` is the layer's
other consumer-facing statement: the leader's stranded-jobs detector and
doctor's stranded-work family both run it, so the gauge and the report
cannot disagree.

```python no-exec — not executed: placeholder connection string in the fence
import asyncpg
from datetime import timedelta
from taskq.insights import fetch_queue_imbalance

conn = await asyncpg.connect("postgresql://…")
rows = await fetch_queue_imbalance(conn, schema="taskq", worker_liveness_seconds=30)
```

## What every consumer must know first

These five facts define what the numbers mean. They are restated per
metric below.

1. **Wait per attempt = `started_at − scheduled_at`.** The dispatch claim
   stamps `started_at` with the database's clock and never touches
   `scheduled_at`; `scheduled_at` is when the attempt *became due*. That
   difference is the queue wait for a first-delivery attempt.
2. **Deferrals move `scheduled_at` forward** and leave only the coalesced
   `snooze_count` / `rate_limit_blocked_count` counters. For deferred rows
   the measured wait is only the final leg — so the wait distribution
   reports them as a separate `deferred` segment. `started_at − created_at`
   is *not* wait for them: it would fold your own snooze choice into the
   queue's latency.
3. **Retries leave no per-attempt due stamp.** The retry arm re-stamps
   `scheduled_at`; the earlier legs' waits are unrecoverable from the jobs
   row. A retried job with zero deferral counters contributes its final
   attempt's wait to the `clean` segment.
4. **Terminal history lives in `jobs` then `jobs_archive`.** A terminal
   row stays in `jobs` for the prune retention (default 30d), then moves
   to the archive (default 1y). Every wait/throughput/ledger query here is
   a two-sided UNION over both tiers — no blind spot at the prune
   boundary. The analytics window floor is the **archive retention**: a
   window older than the archive keeps answers over the surviving
   population only (on hypertables the retention policy drops whole
   chunks; the queries never re-derive that horizon).
5. **Cron jobs enqueue pending-at-fire** (no pre-arm), except
   future-armed fires (the DST `allof` second occurrence and any
   forward-stamped enqueue), which land as `status = 'scheduled'` with a
   future `scheduled_at`. The DST `allof` double-enqueue is **by-design
   fan-out**, not a defect. A **budget-deferred** fire enqueues *no row at
   all* — it is invisible to the ledger; its record is the
   `taskq.cron.budget_deferrals` counter and the `cron-fire-budget-deferred`
   log event.

**Redis adds nothing here.** This is a PG-only module: the live-only
signals Redis carries are ephemeral, with nothing durable to aggregate.
Identical SQL runs on vanilla PostgreSQL and on TimescaleDB hypertable
deployments (verified on both; on hypertables the window bounds are the
chunk-pruning keys).

**Index discipline.** Every window bound is `statement_timestamp()`
(STABLE), so it is index-eligible: `jobs_finished_at_idx` (terminal
partial) and its archive twin anchor the finished-at arms, the dispatch
and scheduled-wake partial indexes anchor the depth arms,
`job_attempts`' `started_at` index and the hypertable chunking anchor the
busy arms, and the metadata GIN anchors the per-schedule cron seeks.
Every plan was measured against a seeded ~6k-row corpus on both modes:
no hot path falls back to a sequential scan. Two documented exceptions
where no serving index exists and the population is retention-bounded:
the cron ledger's archive arm (the archive has a tags GIN, not a metadata
GIN — its implied `finished_at` bound is the anchor) and the busy-ratio
statement's `job_attempts_archive` arm on vanilla PG (no `started_at`
index there; on hypertables chunk pruning bounds it).

## 1. Wait distributions — `fetch_wait_distribution`

```python no-exec — not executed: fragment, names bound by an earlier fence
rows = await fetch_wait_distribution(conn, schema="taskq", window=timedelta(hours=1))
rows = await fetch_wait_distribution(
    conn, schema="taskq", window=timedelta(hours=6), per_actor=True
)
```

One row per (queue, segment) — or per (actor, queue, segment) with
`per_actor=True` — over terminal rows finished inside the window, live +
archive. Columns: `count`, `p50_wait_s`, `p95_wait_s`, `max_wait_s`
(seconds, double precision).

Segments:

- **`clean`** — `snooze_count = 0 AND rate_limit_blocked_count = 0`:
  first-delivery attempts. **The queue-latency SLO is written against
  this segment.**
- **`deferred`** — rows with a deferral counter: the measured wait
  excludes the deferred time by construction. Read under its own SLO, or
  exclude from the clean percentile entirely.

From a seeded verification run (1h window, `emails` queue):

```
clean     count=10  p50_wait_s=2.5   p95_wait_s=3.0   max_wait_s=3.0
deferred  count=1   p50_wait_s=45.0  p95_wait_s=45.0  max_wait_s=45.0
```

The clean p50 of 2.5 s is the deliverable SLO number; the single deferred
row's 45 s is the operator's own snooze, not the queue's latency. If the
`deferred` segment grows faster than `clean`, look at rate-limit budgets
and snooze usage — not at worker count.

**Interpretation.** `max_wait_s` on `clean` is your outlier alarm; p95 is
the SLO line. A clean p95 that climbs while terminalisation throughput
stays flat means dispatch is falling behind (check utilization below), not
that jobs got slower.

## 2. Imbalance ratios — `fetch_queue_imbalance`, `fetch_actor_backlog`

```python no-exec — not executed: fragment, names bound by an earlier fence
rows = await fetch_queue_imbalance(conn, schema="taskq")
rows = await fetch_actor_backlog(conn, schema="taskq")
```

Per queue: `depth` (pending **due now** — the dispatch index's own
population), `scheduled_depth` with the armed wave's
`wave_min_scheduled_at` / `wave_max_scheduled_at`, `live_workers`
(workers subscribing the queue whose `last_seen_at` is inside
`worker_liveness_seconds`, default 30 s — the admin UI's liveness window),
`actor_capacity` (sum of the routed actors' `max_concurrent`),
`effective_capacity` (actor capacity × live workers), `utilization`
(depth ÷ effective capacity), `oldest_due_age_s`.

From the same seeded run:

```
emails    depth=12  live_workers=3  effective_capacity=12  utilization=1.0   oldest_due_age_s≈5402
reports   depth=50  live_workers=0  effective_capacity=0   utilization=None  oldest_due_age_s≈600
widgets   depth=0   live_workers=2  effective_capacity=0   utilization=None
```

- `utilization > 1` — **starved**: more due work than one wave of
  capacity can claim. The `emails` row at exactly 1.0 is the balanced
  edge; above it, add workers or raise `max_concurrent`.
- `utilization IS NULL` with `depth > 0` — **the starvation shape**: due
  work and nothing can serve it (`reports`: 50 due, zero live workers).
  This is the "queue has pending jobs but no alive worker" banner's
  arithmetic.
- `oldest_due_age_s` is the fairness alarm: large depth + small age is a
  burst; small depth + large age is a strand. (`emails`' 5402 s oldest
  age in the seeded run is exactly that strand read correctly: six of
  its twelve due rows are un-cleared cron fires that have sat for ~90
  minutes — the imbalance row and the ledger row agree about it, which
  is the point of reading them together.)

Per actor × queue (`fetch_actor_backlog`): `backlog` (pending +
scheduled), `running` (on `wf` it includes each live workflow run's root
row, which the dispatch cap does not count), `max_concurrent`,
`saturation` (running ÷ cap) and
`unservable_backlog` (backlog beyond the actor's free capacity — rows
still waiting after the next full claim wave). The `queue` column is the
actor's **routed** queue (`actor_config.queue`), the same discriminator
the stranded-jobs detector reads.

## 3. Overprovisioning — `fetch_overprovisioning`, `fetch_worker_busy_ratio`

```python no-exec — not executed: fragment, names bound by an earlier fence
rows = await fetch_overprovisioning(conn, schema="taskq", window=timedelta(hours=24))
rows = await fetch_worker_busy_ratio(conn, schema="taskq", window=timedelta(hours=24))
one = await fetch_worker_busy_ratio(conn, schema="taskq", window=timedelta(hours=24), worker_id=w)
```

Per queue: `overprovisioned` is TRUE when the queue holds **live workers,
zero due depth, and fewer terminalisations across the whole window than
workers** — fewer than one completion per worker in the entire window.
The raw inputs (`live_workers`, `depth`, `terminalisations`) ride beside
the verdict so a dashboard can trend them: a single-window TRUE is a
hypothesis; three consecutive windows is a fleet to shrink. From the
seeded run (1h window): `widgets` reads `live_workers=2, depth=0,
terminalisations=0 → True`; `emails` (`3` workers but `11`
terminalisations) reads False — the verdict keys on work done, not queue
emptiness.

Per worker: `busy_ms` (summed attempt `duration_ms` over the window,
live attempts + the `job_attempts_archive` twin), `observed_ms` (the
worker's tenure capped at the window) and `busy_ratio`. From the seeded
run (1h window, a worker up 30 min with three 1000 ms attempts):

```
busy_ms=3000  observed_ms≈1800045  busy_ratio≈0.00167
```

Near-zero `busy_ratio` across a sustained window on a worker still
heartbeating is the idle-worker shape; near one is saturation. The
drill-down (`worker_id=…`) is the per-worker idle query: both arms are
bounded by `started_at` (live btree index; hypertable chunk pruning).

## 4. Drain estimation — `fetch_drain_estimates`

```python no-exec — not executed: fragment, names bound by an earlier fence
rows = await fetch_drain_estimates(conn, schema="taskq", window=timedelta(hours=1))
```

Per queue: `eta_seconds` = depth ÷ (terminalisations over the window,
normalized to completions per second), with `has_traffic` and the armed
wave's span. From the seeded run:

```
emails    depth=12  terminalisations=11  has_traffic=True   eta_seconds≈3927
reports   depth=50  terminalisations=0   has_traffic=False  eta_seconds=None
```

The **confidence caveat**: when the window carried no
traffic, `eta_seconds` is NULL and `has_traffic` is false — never zero,
which would read as "already drained". Widen the window (up to the
archive retention floor) before trusting anything else. `eta_seconds` is
a throughput extrapolation: it assumes the next window looks like the
last one, the workers stay up, and nothing enqueues behind the current
depth. The `scheduled_depth` / wave bounds are the incoming work the
estimate does **not** include — a queue can drain into an immediately
re-arming wave, so read the two together.

## 5. Cron fan-out ledger — `fetch_cron_ledger`

```python no-exec — not executed: fragment, names bound by an earlier fence
rows = await fetch_cron_ledger(conn, schema="taskq", window=timedelta(hours=1))
```

One row per schedule (provenance: the `cron_schedule_id` metadata stamp,
sought through the jobs metadata GIN, live + archive UNION):

- `fires_window` / `cleared_window` — fires enqueued in the window and
  how many are terminalised. Clearance lags fires by construction at the
  window's right edge; the ratio is a trend, not an instant.
- `fires_prior` / `cleared_prior` — the prior equal window: the trend's
  second sample.
- `outstanding` — the schedule's non-terminal population right now,
  windowless: the backlog the fleet still owes, future-armed fires
  included (by design).
- `runaway_trending` — TRUE when fires > cleared in **both** the current
  and the prior window. One window is a burst; two consecutive is the
  runaway shape.

From the seeded run (1h window, a schedule that fired 6 times, cleared 1,
after a prior window that fired 1 and cleared 0):

```
ticker   fires_window=6  cleared_window=1  fires_prior=1  cleared_prior=0
         outstanding=6   runaway_trending=True
```

Read the verdict against the schedule's `dst_strategy`: an `allof`
schedule legitimately doubles a fire in the DST-overlap hour — that is
designed fan-out, not a runaway. And a budget-deferred fire enqueues no
row: a deferral reads as zero fires here, not as a growing backlog (the
`taskq.cron.budget_deferrals` counter is its record).

## 6. Stranded work — `fetch_stranded_jobs`

```python no-exec — not executed: fragment, names bound by an earlier fence
rows = await fetch_stranded_jobs(conn, schema="taskq", worker_liveness_seconds=30)
```

One row per ACTOR with pending/scheduled work no live path can progress,
bounded by the distinct-actor count rather than by backlog depth. This is
the one statement the leader's stranded-jobs detector and `taskq doctor`
both run, so both surfaces describe a fleet identically. Each row counts the
four strand shapes — a row owns exactly one, by the statement's precedence:

- `workflow_root_missing` (with `root_missing_flow_ids`, at most ten
  lexicographic ids) — a workflow node whose run's own `__flow__` root row
  is gone; no claim fence admits it. Control-plane corruption: restore the
  root or quarantine the run.
- `no_actor_config` — the row's actor has no stored `actor_config` row, so
  the dispatch capacity gate never selects it.
- `unserved_queue` (with `unserved_queues`) — the row routes to a queue no
  live worker subscribes. The queue tested is `dispatch`'s own routing
  queue: the actor's stored assignment for a re-pended row, the row's label
  otherwise. "Live" is the liveness window you pass in, the same edge the
  `taskq.queue.live_workers` gauge uses.
- `stamp_unresolved` (with `stamp_unresolved_flow_ids`) — the row carries a
  `metadata.hold` stamp whose workflow hold is no longer `held`; only the
  leader's hold-stamp reconcile clears it.

`total` is the actor's total across the four (they partition it), so a gauge
series keyed on `(actor, reason)` sums back to it.

## 7. Tenant partitions: `fetch_queue_partitions`

```python no-exec fragment, names bound by an earlier fence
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

One page of ONE `round_robin` queue's tenant partitions that hold live leases
right now: the answer to "which tenants are spending this queue's per-partition
budget", for an operator looking at a frozen tenant or a "budget exhausted"
page. Each row is a `QueuePartitionOccupancy` with `partition_digest` (the full
SHA-256 hex of the partition's fairness key; operator surfaces print a prefix),
`held_slots`, `occupied_in_cap`, and `max_concurrent_per_key` (the queue's
budget as stored NOW, `NULL` when it carries none). `held_slots` counts every
live lease, including surplus left by a shrink; `occupied_in_cap` counts only
live rows below the current budget, the occupancy the claim-time damper
charges. A row therefore shows both total work winding down and the count that
suppresses new claims. A cleared budget after the bucket materialised reads as
`None` while the bucket's live holders finish.

`queue` is required: the read is an equality seek on the queue segment of the
bucket name, the leading column of `reservation_slots_partition_held_idx`, so a
page costs the partitions that hold work, never the namespace. A fleet-wide
listing would have no such access path and no operator surface asks for one.

`limit` defaults to `50` and must be within `1..200` (`QUEUE_PARTITIONS_LIMIT_CEILING`);
a value outside that range raises `ValueError` rather than being clamped, so a
caller that believes it read 500 partitions never renders 200 as if that were
all of them. Pass a page's `next_after` back as `after` to walk; a cursor that
is not one of the queue's partition cursors raises `ValueError`. Complete
partitions are paginated, never slot rows: a partition never straddles a page
boundary and its count is always whole. The walk is over a live population, so a
partition that starts holding between two page reads can land behind the cursor;
the next walk from the first page sees it.

`taskq queues partitions` is this reader's terminal surface and the Admin UI's
queue detail page is its HTTP one; both are bounded the same way.

## Consuming the metrics: the scaling-operator contract

The `fetch_*` functions above are the **in-database** path. The second
consumption path is the **scrape**: the OTel metric surface the worker
exports (`taskq.obs`; Prometheus-rendered names turn dots into
underscores and suffix counters with `_total`). A future dynamic
worker-scaling operator consumes *that* surface at fleet scale, so this
section is the contract it may build on: the exact series, their labels,
their bounds and their decision semantics. **Diagnostics now; automation
later** — TaskQ ships the measurements, a human makes the scaling call
(see the decision table's framing note).

Sampling cadence: the leader-sampled gauges refresh on their configured
intervals (`TASKQ_QUEUE_DEPTH_INTERVAL`, and `TASKQ_RESERVATION_SLOTS_INTERVAL`
for reservation and tenant-partition occupancy; both default to 15 s) and go
STALE on demotion (a demoted process exports nothing rather than a frozen
reading); the per-worker gauges are sampled unconditionally by every worker.

### The series an operator scrapes

| Prometheus series | Kind | Labels | The operator question it answers (SQL twin) |
|---|---|---|---|
| `taskq_queue_depth` | gauge | `queue` | How much work EXISTS per queue — pending **and** scheduled (the gauge's population is wider than the SQL `depth`, which is due-now only; see `fetch_queue_imbalance`) |
| `taskq_queue_live_workers` | gauge | `queue` | Is anyone consuming it (`live_workers`) |
| `taskq_queue_utilization` | gauge | `queue` | Starvation at a glance (`utilization`) — **first-class, do not recompute client-side** |
| `taskq_jobs_by_status{status}` | gauge | `status` | The live population exactly, per status (no SQL twin needed) |
| `taskq_jobs_scheduled_count` | gauge | — | Label-less twin of `by_status{status="scheduled"}` for direct comparison with the age gauges |
| `taskq_jobs_oldest_due_age_seconds` | gauge | — | Is promotion stalled (`oldest_due_age_s`'s fleet-wide form) |
| `taskq_jobs_oldest_pending_age_seconds` | gauge | `actor`, `queue` | Which (actor, queue) has a stranded head of line |
| `taskq_jobs_actor_backlog` | gauge | `actor`, `queue` | Per-actor pending depth (`fetch_actor_backlog.backlog`) |
| `taskq_jobs_running` | gauge | `actor` | Who holds the fleet's slots (`fetch_actor_backlog.running`) |
| `taskq_jobs_oldest_running_age_seconds` | gauge | `actor` | An attempt with no `start_to_close` |
| `taskq_jobs_stranded{reason}` | gauge | `actor`, `reason` | Rows that cannot make progress, and why — the three dispatch-invisible reasons (`no_actor_config`, `unserved_queue`, `stamp_unresolved`) plus `workflow_root_missing` (the row's run has lost its own root row: no claim fence admits the row and the run cannot progress; the canonical meanings live on `taskq.jobs.stranded` in observability.md and the runbook) |
| `taskq_jobs_running_lease_expired` | gauge | — | Zombie-running (claimed, lease past, still `running`) |
| `taskq_worker_active_jobs`, `taskq_worker_max_concurrency` | gauges | — | Per-process in-flight and its ceiling; the ratio is per-process utilization (the pod is the scrape target's own labels) |
| `taskq_jobs_queue_wait_seconds` | histogram | `actor`, `queue` | What every dispatched job actually waited — the live, per-job form of `fetch_wait_distribution`'s windowed percentiles |
| `messaging_process_duration` | histogram | `actor`, `queue`, `outcome` | Execution duration, outcome-segmented |
| `taskq_jobs_attempt_failures_total` | counter | `actor`, `error_type`, `retryable` | Failure rate, retried vs terminal |
| `taskq_jobs_timeouts_total` | counter | `actor`, `kind` | Budget violations |
| `taskq_cron_consecutive_failures` | up-down counter | `actor` | Failing schedules (reconciled against the database each tick) |
| `taskq_cron_budget_deferrals_total` | counter | `actor` | Budget-deferred fires — invisible to the SQL ledger (§5) |
| `taskq_maintenance_leader_sweep_last_success_seconds` | gauge | `sweep_name` | Is the leader's own sampling alive (staleness = `time() − value`) |

### Not on the scrape — read it in SQL

The honest absences an operator must not paper over:

- **Cron lag is not exposed**: there is NO per-schedule
  schedule-vs-fire lag gauge. The stand-ins are the two cron counters
  above and `fetch_cron_ledger`'s `outstanding` / `runaway_trending`
  (§5). Until a lag series exists, cron fan-out is a *feed-the-schedule*
  decision, not a worker-count one.
- **Drain ETA** (`eta_seconds`, §4) is a throughput extrapolation over
  windowed terminalisations — SQL-side only. The scrape provides its
  inputs (`taskq_queue_depth`, `rate(messaging_client_consumed_messages_total)`);
  anything computed client-side must re-derive `has_traffic` honestly:
  no traffic in the window means the estimate is UNDEFINED, never zero.
- **Per-queue actor capacity** is folded into
  `taskq_queue_utilization` by the sampler (the capacity table is the
  leader's to read). The raw inputs are `fetch_queue_imbalance`'s
  `actor_capacity` / `effective_capacity` columns.
- **A missing utilization series has three meanings — read them
  apart before acting.** `taskq_queue_utilization` OMITS a queue rather
  than reporting a number that would lie: a frozen `0` reads "idle", the
  opposite of the truth, and a ratio against unlimited capacity is not a
  ratio. The absence is therefore ambiguous by design, and the alarm rule
  `taskq_queue_depth > 0` with NO utilization series resolves it:
  - **No due rows** — an idle queue (depth 0): nothing to starve, no
    series, no action.
  - **Zero effective capacity** — no live worker, or no routed
    `actor_config` row (check `taskq_jobs_stranded{reason=
    "unserved_queue"}` and `taskq_queue_live_workers`): the
    starved-from-zero shape.
  - **An uncapped routed actor** (`max_concurrent IS NULL` — the
    convention means uncapped): such an actor contributes no capacity
    term, so the queue's ratio is UNDEFINED, not zero and not starved —
    it cannot be capacity-bound. A persistent depth there is a
    dispatch/priority problem (`fetch_actor_backlog`); scaling workers
    cannot make the series appear.
  On the SQL side the same three shapes read as `utilization IS NULL`
  beside `fetch_queue_imbalance`'s raw columns (`live_workers`,
  `actor_capacity`, `effective_capacity`).

### The decision table

**Human-in-the-loop framing.** TaskQ ships diagnostics, not automation.
Every rule below is a decision AID: the thresholds are starting points,
written against the columns that define them, and a human validates each
against their own SLOs before letting anything act on them. The eventual
dynamic operator (a future wave, not this one) is expected to log and
propose first and act only within operator-set bounds — the signal
vocabulary below is what such a proposal would cite.

| Signal | Threshold (source columns) | Action |
|---|---|---|
| Starved queue | `taskq_queue_utilization > 1` sustained (`fetch_queue_imbalance.utilization`, from `depth` ÷ `effective_capacity`) — a STRONG starvation signal; the converse is NOT clearance (see the denominator caveat below) | **Scale up**: add workers subscribed to the queue AND/OR raise the routed actors' `max_concurrent`, then re-read the ratio |
| Starved from zero | `taskq_queue_depth > 0`, NO `taskq_queue_utilization` series (`utilization IS NULL` with `depth > 0`) — then split by `taskq_queue_live_workers` and the stranded gauge: `live_workers == 0` → nothing claims the queue; `live_workers > 0` with `taskq_jobs_stranded{reason="unserved_queue"}` → no routed actor; `live_workers > 0`, no stranded rows → every routed actor is uncapped or zero-capped (see the missing-series meanings above) | Workers at 0 or a missing routing → **scale up from zero / subscribe a worker** (or add the `actor_config` row). Uncapped routed actors → **do not scale**: the queue cannot be capacity-bound; treat the depth as a dispatch problem |
| Fairness strand | `taskq_jobs_oldest_due_age_seconds` grows while utilization ≤ 1 — then split by `fetch_actor_backlog.saturation`. Utilization is a ONE-WAVE measure (due depth ÷ one wave of capacity): running work and job DURATION are invisible to it, so a fleet of long jobs at max concurrency pins the ratio at ≤ 1 while wait time climbs toward a full job duration | Saturation **< 1** (slots free, work waiting) → **investigate dispatch/priority**, not fleet size. Saturation **= 1 sustained** (all admitted slots held, claims immediate, age still growing) on any actor but `wf` (whose `running` also counts each live workflow run's root; see the Saturated actor row) → the configured cap IS the constraint: **raise the routed actors' `max_concurrent`** (the admission damper reads it directly) or add workers — this is row 1's starvation in long-job clothing, and utilization never exceeds 1 to say so |
| Overprovisioned | `overprovisioned == true` over three consecutive windows (`fetch_overprovisioning`: `live_workers`, `depth`, `terminalisations` — live workers, zero due depth, fewer terminalisations than workers). **Duration confound:** long jobs make the terminalisation rate low on a FULLY BUSY fleet (4 workers on 2-hour jobs finish < 4 jobs/hour fleet-wide) — cross-check `fetch_worker_busy_ratio.busy_ratio` before acting | `busy_ratio` low too → **consolidate: scale down.** One window is a hypothesis; three is a fleet to shrink. `busy_ratio` high → the workers are occupied, not idle — the fleet is small for the job DURATION (the Fairness strand row's saturation = 1 shape), not large for the work |
| Idle workers | `busy_ratio ≈ 0` sustained on still-heartbeating workers (`fetch_worker_busy_ratio.busy_ratio`) | **Consolidate the pool** |
| Saturated actor, growing backlog | `saturation` at 1 while `unservable_backlog > 0` sustained (`fetch_actor_backlog.saturation`, `.unservable_backlog`). Not on `wf`: its `running` also counts each live workflow run's root row, which the dispatch cap does not count ([Workflows](workflows.md)), so `wf` can read saturated while dispatch still admits its steps | **Raise the actor's `max_concurrent`** — the one lever that lifts the admission damper under either enforcement model — **or move the actor to a queue with headroom** (re-route in `actor_config`); adding workers alone may not lift a pinned actor cap (see the denominator caveat below) |
| Runaway cron schedule | `runaway_trending == true` (`fetch_cron_ledger`: fires > cleared in BOTH the current and prior window) | **Do not scale for this alone** — feed the schedule; read against `dst_strategy` (an `allof` overlap-hour double-fire is by design) |
| Drain budget | `eta_seconds` against the intended change window (`fetch_drain_estimates.eta_seconds`; `has_traffic == false` ⇒ undefined — widen the window first) | **Size the scaling action** to finish inside the window, then re-read |

**What the utilization denominator models — and why `≤ 1` never
clears starvation on its own.** The denominator
(`effective_capacity` = routed `sum(max_concurrent)` × live workers)
is the dispatch admission damper's OVER-DISPATCH ceiling, not a hard
cap: a claim round admits up to `max_concurrent − in_flight` where
`in_flight` counts the actor's running rows FLEET-WIDE (on `wf`, minus
each live workflow run's root row), so concurrent
dispatchers each admit against a stale count and the realized ceiling
saturates toward the documented over-dispatch bound
(`(producers − 1) × max_concurrent` — see `capped_running` in
`taskq.backend._dispatch_sql`). A queue served by many workers
therefore reads the ratio LOW by up to the live-worker factor: 20 due
rows against one actor capped at 2 report `0.5` with four workers,
while the actor's configured cap holds the queue to roughly two
concurrent jobs. Read utilization WITH its two sisters, never alone:
`fetch_actor_backlog.saturation` at 1 means the configured cap is the
binding constraint (only raising `max_concurrent` — or re-routing to
actors with headroom — lifts it), except on `wf`, whose `running` still
counts run roots; and a growing
`taskq_jobs_oldest_due_age_seconds` means the queue is not draining
however small the ratio looks.

### The label-cardinality bounds are part of the contract

The operator scrapes at fleet scale, so the label vocabulary is a
guarantee, not an implementation choice:

- **`queue`** is the one open-ended label (caller-supplied per enqueue,
  charset-validated only). It is capped at
  `_MAX_QUEUE_LABEL_VALUES = 100` values **per process**. The job-side
  emitters admit the first 100 distinct names and collapse later ones
  onto the fixed `_other_` value. The leader-sampled per-queue gauges
  (`taskq_queue_depth`, `taskq_queue_live_workers`,
  `taskq_queue_utilization`) partition by VALUE instead: the 100 largest
  queues (ties broken by name) keep their own series and the rest
  collapse onto ONE `_other_` series carrying their summed value — the
  reported total always equals the true total. Either way the series
  count is hard-bounded at **cap + 1 per gauge, per process, forever**,
  however many queue names a deployment mints.
- **`actor`** is bounded by the registered actor set the user ships on
  the job-side instruments; the cron paths' raw schedule-row actor
  string is capped the same way (`_MAX_ACTOR_LABEL_VALUES = 100`,
  overflow `_other_`), because schedule rows accept any string at
  creation time.
- **`bucket`** (rate-limit refund failures) is capped identically
  (`_MAX_BUCKET_LABEL_VALUES = 100`): a keyed bucket's name embeds
  caller-controlled payload.
- **Identity values are never dimensions**: `worker_id`, `job_id`,
  `schedule_id` ride spans and log lines (where cardinality is free),
  never metric labels — the fleet-scale scrape stays bounded through
  deploys, restarts and autoscale events.
- Fleet-wide `sum by (queue)` note: processes admit different queue
  sets, so their `_other_` series are not the same queue; the summed
  overflow keeps the TOTAL honest, but per-queue attribution past the
  cap lives on spans and log lines. For `taskq_queue_utilization`
  specifically the `_other_` series is the SUM of the tail queues'
  RATIOS — a boundedness bookkeeping value, not itself a utilization
  (ratios do not add). Rank-driven admission still puts the most-starved
  queues' own series first, so never alert on the utilization `_other_`
  series; treat it as "more queues exist than the cap shows".

These bounds are part of the shipped contract, not a tuning knob: a
label addition that breaks the cap + 1 partition is a contract break,
not a configuration choice.

### The SQL contract is versioned

`taskq.insights.INSIGHTS_CONTRACT_VERSION` (currently **1**) versions the
in-database surface the `fetch_*` functions expose: the function set,
each function's keyword-only parameter names and defaults, and every
statement's return-row column names and Postgres types. An
additive change (a new function; a new column appended at the END of a
row) ships without a breaking bump; a column removed, renamed, retyped or
reordered is breaking and bumps the version. The both-modes guarantee
from [the top of this guide](#what-every-consumer-must-know-first) —
identical SQL on vanilla Postgres and hypertables — is part of the same
contract.

## Window selector and the retention floor

The named windows are `1h`, `6h`, `24h`, `7d`
(`taskq.insights.INSIGHTS_WINDOWS`). On hypertables the archive's
retention policy — not your window — is the analytics floor: a 7d window
against a 2d archive retention answers over 2d of history. Check
`taskq.backend.retention_policy_floor` (also re-exported from `taskq` and
`taskq.timescale`, or see the
TimescaleDB guide's monitoring section) when a long window reads shorter
than it claims.

## The operator's terminal surface

`taskq insights [wait|balance|drain|cron|all]` renders this module's rows
as terminal tables — no SQL, no notebook. The command is read-only like
`taskq doctor` (SELECT-only, exit 0 always) and carries every confound
documented above into its output: the deferred wait segment is labeled
with the reschedules-excluded caveat, a no-traffic drain renders
`no traffic in window` (never an eta of 0), over-threshold and starved
balance rows are marked, and the cron verdict names the runaway trend.
See [cli.md: taskq insights](cli.md#taskq-insights) for the full column
reference.

---

## The workflow-debug SQL recipes

Per-run reads, bounded by the run's own node count; every read is
index-driven (`jobs_wf_flow_nodes_idx`, 01.00.26_02 — the index
expression carries the same uuid cast the reads carry, and the partial
covers the workflow rows only (`metadata ? 'flow_id'`, which every read
names exactly). The representation, stated once: the flow_id linkage is
the uuid STRING in `metadata.flow_id`; the reads cast it to uuid. The
status panel
and the `taskq.wf_progress_nodes_total` gauge share the grouped read (one
query per status read).

**The grouped status rollup (the run's status panel — the
derivation's input):**

```sql
SELECT status, count(*) AS count
FROM taskq.jobs
WHERE (metadata->>'flow_id')::uuid = $1
GROUP BY status;
```

**The per-node read (the admin's run page):** the node's derived view
fields ride the row — the join counter (join-wait), the blocked-with-
reason stamp, the absorption record.

```sql
SELECT j.id, j.step_key, j.status, j.deps_pending,
       j.metadata->>'blocking_reason' AS blocking_reason,
       j.error_class, j.error_message
FROM taskq.jobs j
WHERE (j.metadata->>'flow_id')::uuid = $1
  AND j.step_key <> '__flow__'
ORDER BY j.id;
```

**Join latency** (which join waited how long before firing — the fire
ledger's own record):

```sql
SELECT f.step_key, f.fired_at - j.created_at AS waited, f.fired_by
FROM taskq.wf_join_fire f
JOIN taskq.jobs j ON j.id = f.join_job_id
WHERE f.flow_id = $1
ORDER BY waited DESC;
```

**Blocked-by** (which parents a blocked join still waits on — the edge
ledger's truth, never the cache):

```sql
SELECT p.id, p.step_key, p.status
FROM taskq.wf_edge e
JOIN taskq.jobs p ON p.id = e.parent_id
WHERE e.child_id = $1          -- the blocked join's id
  AND p.status NOT IN ('succeeded', 'failed', 'cancelled', 'crashed', 'abandoned');
```

**Per-map done/total** (the counter's complement, computed in the query —
"417/1000 · 3 retrying · 580 blocked" from one read):

```sql
SELECT c.step_key,
       count(*) AS total,
       count(*) FILTER (WHERE c.status IN ('succeeded','failed','cancelled','crashed','abandoned')) AS done,
       count(*) FILTER (WHERE c.status = 'running') AS running,
       count(*) FILTER (WHERE c.status = 'pending' AND c.deps_pending > 0) AS blocked
FROM taskq.jobs c
WHERE c.parent_id = $1
GROUP BY c.step_key;
```
