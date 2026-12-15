# Operations & Adoption

This is the page to read when you have been told to move your workers to TaskQ and want to know
the footguns, the patterns to follow, and the antipatterns to avoid, before your first incident.
It compresses the operational content of the whole guide set into one pass: what each knob actually
does, how the sizing math works, how to shape fan-out jobs, and how to classify failures.

Mechanics live in the canonical guides (linked throughout); this page is about **decisions**.

!!! tip "Read order for a new adopter"
    1. This page, top to bottom.
    2. [retries.md: `start_to_close` vs `schedule_to_close`](retries.md#7-start_to_close-vs-schedule_to_close)
    3. [deployment.md: Production Checklist](deployment.md#production-checklist)
    4. [observability.md: setup](observability.md#1-opentelemetry-setup)

!!! warning "Know which TaskQ you are actually running"
    The published PyPI release can be far behind `main`: everything in the
    [upgrading guide](upgrading.md)'s *Breaking API changes* / *Silent behaviour changes* /
    *Unreleased features* sections (keyed rate-limit refs, `cancel_where`, enqueue tags,
    `actor-config` live tuning, the PG rate-limit backend on the dispatch path, dozens of
    operational fixes) exists only in git pins. A `taskq-py>=0.2.2` range can silently resolve
    to the stale release, which carries known hazards the current docs no longer describe (for
    example: `start_to_close` failing to cancel the actor body, `unique_for` races, a
    payload-defect retry loop, and JSON results reviving UUID-shaped strings into `UUID`
    objects). If you pin a git rev, assert the installed distribution really resolves to it
    (a three-line test against `importlib.metadata`); if you use the release, read the docs
    *for that release*, not `main`.

---

## PostgreSQL support policy: `cloud major - 1`

TaskQ's supported PostgreSQL window is one major behind the newest major that has reached
majority managed-cloud GA adoption — and never older. The managed platforms (AWS RDS/Aurora,
Azure Flexible Server, Google Cloud SQL) run PostgreSQL **18.6** today, so the window is
**18.6+ and 19**: PG 18.6 is the floor, PG 19 is supported. The floor is the 18.6 PATCH level — the
one the managed clouds run — not the 18.0 major release: earlier 18.x patch releases are refused
too. PG 19 works with nothing to configure on your side; no environment variable decides which
server generation you are on.

Three consequences worth planning around:

* **The floor is enforced, not just documented.** `taskq migrate`, `TaskQ.open()`, and worker
  startup probe the server once (no extra round trip on a direct connection) and raise
  `UnsupportedPostgresVersionError` below 18.6, naming the detected version, the 18.6 floor,
  and the upgrade path. Each of those entry points refuses an older server before applying
  migrations or starting queue work, so their pre-18 connections never meet a PG 18 syntax error
  at the first claim.
* **18.6 is the baseline to *test* on, not 18.7.** Managed clouds trail the community patch
  releases, so a setting or statement that only works from a `.7` patch is a defect for hosted
  users. TaskQ does not depend on those patches, and the dedicated `pg18-6-regression` CI lane
  (which boots the exact 18.6 image, unlike the other lanes' floating `18-alpine`) is what pins
  that.
* **Between 18.6 and 19 nothing is a feature flag.** A PG 19 server is supported exactly like a
  PG 18.6 one. On a direct connection, the one behaviour that differs is chosen from that
  connection's own startup metadata; a declared transaction-mode pooler uses the safe PG 18.6
  render instead of trusting the pooler's startup answer:

  | | PostgreSQL 19 | PostgreSQL 18.6 |
  |---|---|---|
  | Idempotent `enqueue` / `enqueue_batch` on an existing key | 1 round trip (unlocked `ON CONFLICT ... DO SELECT`) | 2 round trips (`DO NOTHING` + read-back) |
  | Workflow run-key claim of an existing run | 1 statement returns the existing run (see below) | 2 statements, and the read is a second snapshot |
  | Emit-capacity stamp of an existing record | 1 statement returns the stored bound (see below) | 2 statements |

  Those last two rows carry one qualification. Every workflow create runs inside a
  transaction the statement helper does not own. On a declared **transaction-mode pooler**
  (`TASKQ_PG_IS_POOLED`), the workflow bundle therefore selects the PG 18.6 floor render before
  the write; it does not issue a version query or attempt a rejected PG 19 render inside the
  caller's transaction. A direct pool (the default, and every deployment that does not declare a
  pooler) trusts the connection's own handshake and pays no extra round trip. The same topology
  rule applies to enqueue: pooler-facing bundles stay on the floor, while direct PG 19 bundles
  use the one-round-trip render only on connections whose metadata reports PG 19.

  None of these write on a collision — the arbiter skips the row — so neither generation pays
  dead-tuple churn for a duplicate. `taskq doctor`'s engine line names which of the two you are
  on. During a rolling upgrade, a direct pool can hold connections to both server versions and
  chooses from each connection's metadata. A declared pooler deliberately keeps the floor render
  for the whole bundle, including when its startup metadata claims PG 19; it does not re-probe or
  retry a rejected render. Declare the pooler topology explicitly rather than relying on a
  startup packet to identify the backend version.
  Remaining
  PG 19-only operations (`REPACK` and `WAIT FOR LSN`) are deliberately
  **not** wrapped: TaskQ ships no `repack` CLI verb and no replica-router — they are DBA
  operations run in `psql`, and the candid guidance for both lives in
  [runbooks.md](runbooks.md#repacking-a-bloated-hot-table-on-pg-19-repack-concurrently) and
  [runbooks.md: read-your-writes on a replica](runbooks.md#read-your-writes-on-a-read-replica-pg-19-wait-for-lsn).

---

## PostgreSQL 19 on the server: what changed under TaskQ

PG 19 works with nothing configured on your side — everything below is automatic or
optional tuning, verified against the 19.0 GA names. None of it is gated by a TaskQ
setting; the one behaviour TaskQ itself varies (the idempotent enqueue statement above)
is chosen per connection, never per configuration.

**The engine improvements TaskQ already benefits from.**

- **Targeted `NOTIFY` wakeups.** A `NOTIFY` wakes only the backends actually listening
  on that channel, instead of every listener in the cluster. TaskQ's dispatch wakeups
  (`taskq_wake_{schema_tag}` and the leader channel) get lower wakeup latency and less
  thundering-herd load on a large fleet for free; no configuration, and the LISTEN-based
  dispatch design is unchanged.
- **`jit = off` is the server default.** PG 19 turns JIT compilation off by default,
  which is the setting TaskQ already required for the queue role (the 45x dispatch
  regression under `jit_above_cost` is documented in
  [§4: Database performance knobs](#database-performance-knobs)). Keep the
  `ALTER ROLE taskq SET jit = off` while your floor is 18.6 — on PG 18.6 the default is
  still `on` and the safeguard is essential there. The repo's Compose file keeps
  `-c jit=off` for the same reason.
- **`max_locks_per_transaction` doubled to 128.** PostgreSQL 19's lock size allocation
  changed, so doubling an explicitly tuned pre-19 value is the rule of thumb for
  preserving its former shared-table capacity, not a free doubling of that capacity.
  The default does double the fast-path groups available to eligible relation locks
  (partitioned-table access included), but advisory locks never use that relation-only
  fast path: TaskQ's per-actor, per-queue and sweep advisory locks still occupy the
  shared lock table. PostgreSQL 19's `pg_stat_lock.fastpath_exceeded` counts, per lock
  type, acquisitions that missed the fast-path slot limit. A growing count on relation
  locks is a signal that raising this GUC at server start can help; it says nothing
  about advisory-lock capacity.
- **`io_min_workers` / `io_max_workers` replace `io_workers`.** Under
  `io_method = worker` (the setting TaskQ standardises on —
  [§4](#database-performance-knobs)), the PG 18 `io_workers` GUC is renamed and split
  into a floor and a ceiling for the shared I/O worker pool, so a lightly-loaded server
  no longer pays idle workers. Update any `ALTER SYSTEM SET io_workers` from a PG 18
  tuning pass: on 19 it is not a valid name, and the equivalent is
  `io_max_workers` (with `io_min_workers` for the warm floor).
- **Parallel index autovacuum.** Autovacuum can now use parallel workers to build the
  index vacuums of one table, which is exactly the shape of TaskQ's big archival tables
  (`jobs_archive` carries several indexes and the most dead tuples). Two names, both
  verified on 19.0:
  - server-wide: `autovacuum_max_parallel_workers`, default **0** (off), reloadable —
    `SELECT pg_reload_conf();` after `ALTER SYSTEM SET` — and further limited by
    `max_parallel_workers` and available worker processes; raise that ceiling too when
    the target exceeds that ceiling;
  - per-table: the `autovacuum_parallel_workers` **storage parameter**, default `-1`
    (inherit the server value). It can only lower or disable the table's effective
    degree relative to the server cap — `0` disables it — never enable parallelism
    while `autovacuum_max_parallel_workers = 0`. Use it to protect `jobs` or another
    multi-index hot table while allowing a higher degree on the archival tables.
    A storage parameter is per relation, which matters for the archive tables in
    hypertable mode: plain PostgreSQL refuses it on a partitioned parent
    (`cannot specify storage parameters for a partitioned table`, with the hint to
    set it on the leaf partitions instead), so the value has to land on each chunk.
    TimescaleDB propagates a hypertable `ALTER TABLE ... SET` to its chunks — the
    behaviour the shipped `01.00.44_01` storage-tuning migration relies on — and
    `jobs` itself is never a hypertable, so setting it there is a plain-table
    `ALTER` in every mode.
- **Read queries mark pages all-visible.** Plain `SELECT`s can now set the visibility
  map's all-visible bit on pages they read, so the next autovacuum skips them. TaskQ's
  read-heavy admin/insight scans of hot `jobs` pages reduce the vacuum work those pages
  would otherwise owe; nothing to configure.
- **Faster foreign-key checks against an unpartitioned referenced table.** The new
  fast path applies when the referenced table is not partitioned: it bypasses SPI and
  directly probes the referenced table's unique index instead of running the check
  through a freshly planned SPI query. That makes TaskQ's own FK maintenance (and your
  migration backfills against `jobs`-referencing tables) cheaper on 19; temporal
  constraints and action triggers such as `CASCADE` keep the existing path.
- **PG 18 context: eager freezing stays tuned the same way.**
  `vacuum_max_eager_freeze_failure_rate` (PG 18) still governs how aggressively vacuum
  eagerly freezes pages on the same copy of the budget logic; nothing about it changed
  on 19, and the shipped migrations do not touch it.

**Observability and plan stability on 19.**

- `pg_stat_autovacuum_scores` shows each table's current vacuum and analyze score
  components before maintenance fires. The `autovacuum_vacuum_score_weight` scales the
  dead-tuple threshold component, `autovacuum_analyze_score_weight` scales the
  modified-row analyze component, and `autovacuum_vacuum_insert_score_weight`
  scales insert-driven vacuum activity. On a TaskQ fleet the view helps answer "is
  `jobs` approaching a vacuum before the next sweep storm?" without waiting for the
  vacuum's own log line; its snapshot can differ from the autovacuum worker's later
  view, so it is prioritisation evidence, not a scheduling guarantee.
- `pg_stat_lock` (with `fastpath_exceeded`, above) turns relation fast-path pressure
  from a guess into a per-lock-type counter. `pg_stat_recovery` reports recovery
  progress on a standby; it returns no row on a primary or without `pg_read_all_stats`.
- `EXPLAIN (ANALYZE, IO)` reports prefetch-queue and issued-I/O request statistics
  beside the plan, which can separate a dispatch-claim plan's I/O behaviour from lock
  wait when read beside `pg_stat_activity`.
- `pg_plan_advice` and `pg_stash_advice` are opt-in extensions for generating and
  applying plan advice, not captured plans. Load `pg_plan_advice` before using
  `EXPLAIN (PLAN_ADVICE)`; `pg_stash_advice` additionally needs `CREATE EXTENSION` and
  must be loaded in every session that should apply its stash, normally through
  `shared_preload_libraries` plus a restart. They can constrain and reproduce planner
  choices on the admin reads and your own queries. TaskQ does not install or configure
  either extension, and its direct dispatcher pool already pins
  `plan_cache_mode = force_custom_plan` (the generic-plan hazard is documented in
  [§4](#database-performance-knobs)).
- **Wait-event renames.** Two `pg_stat_activity` pairs change, and on 19 both halves of
  each pair change together: 18's type/event pair (`BufferPin`, `BufferPin`) is reported
  as (`Buffer`, `BufferCleanup`), and 18's `LWLock` event `BufferContent` is replaced by
  three more precise events under the new `Buffer` type — `BufferShared`,
  `BufferShareExclusive`, and `BufferExclusive`. A dashboard or alert matching an 18-era
  `wait_event_type`/`wait_event` pair exactly must update **both** columns before the
  fleet upgrades, or it silently stops matching — swapping only the event name and
  keeping `wait_event_type = 'LWLock'` matches nothing either. The strings the server you
  are actually on reports are one query away: `SELECT type, name FROM pg_wait_events`,
  available as the `pg_wait_events` view on every supported major (18.6+ and 19).

**Why TaskQ's unlocked `INSERT ... ON CONFLICT DO SELECT` stays unlocked.** The
statement omits every row-locking clause on purpose. In PostgreSQL 19, adding
`FOR SHARE` / `FOR UPDATE` (or their weaker siblings) to an `ON CONFLICT DO SELECT`
would, per `nodeModifyTable.c::ExecOnConflictLockRow`, raise
`ERRCODE_CARDINALITY_VIOLATION` (`21000`) on in-batch duplicates (`[key1, key1]`), add
tuple-lock heap and WAL write amplification (the zero-write-amp property is the point
of the statement), require `UPDATE` privilege on the table, and block on running
workers' row locks — falsely tripping `IdempotencyKeyLockTimeoutError` under
`SET LOCAL lock_timeout`. The dedup answer comes from the arbiter's own uniqueness, not
from a lock; nothing in the consumer path needs the row held.

---

## Contents

1. [The operating model in five minutes](#1-the-operating-model-in-five-minutes)
2. [Timeouts: `start_to_close` and `schedule_to_close`](#2-timeouts-start_to_close-and-schedule_to_close)
3. [Concurrency: process, actor, queue, fleet](#3-concurrency-process-actor-queue-fleet)
4. [Sizing: workers and Postgres connections](#4-sizing-workers-and-postgres-connections)
5. [Fan-out at scale: chunks, cursors, idempotency](#5-fan-out-at-scale-chunks-cursors-idempotency)
6. [Classifying failures: terminal, retryable, transient](#6-classifying-failures-terminal-retryable-transient)
7. [Waiting politely: rate limits, `Snooze`, `RetryAfter`, `Retry-After`](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after)
8. [Observability and alerting](#8-observability-and-alerting)
9. [Porting workers from other queue systems](#9-porting-workers-from-other-queue-systems)
10. [The footgun index](#10-the-footgun-index)
11. [Adoption checklist](#11-adoption-checklist)
12. [Scaling playbook: from signal to knob](#12-scaling-playbook-from-signal-to-knob)
13. [TimescaleDB: plain Postgres or hypertables?](#13-timescaledb-plain-postgres-or-hypertables)

---

## 1. The operating model in five minutes

**A worker is one asyncio process.** It runs a producer task, exactly `max_concurrency` consumer
coroutines, a heartbeat loop, a LISTEN/NOTIFY connection, and a leader-election loop. Scaling is
*processes*, not threads: `FOR UPDATE SKIP LOCKED` makes concurrent workers safe against the same
tables. See [workers.md](workers.md).

**Queues route work.** Every job sits in a queue; a worker only dispatches from the queues in its
`TASKQ_QUEUES`. Partition fleets by queue to keep a deep backlog on one workload from starving
another. See [workers.md: Queue selection](workers.md#queue-selection), and a queue
with a deep `strict_fifo` backlog starves *everything behind it*, which is a
[priority problem](#starvation-priority-and-fairness), not only a partitioning problem.

**One leader per schema.** A row lease on `{schema}.maintenance_leader` elects one worker to run the maintenance loops: sweeps
(crash reclaim, deadline enforcement), scheduled-job promotion, cron. If the leader dies, another
worker claims the row once the lease lapses. Nothing needs a dedicated process.

**The database clock is the only arbiter.** Every lease, deadline, and `scheduled_at` comparison
uses Postgres `clock_timestamp()`. Worker clocks never decide anything, which is why absolute
per-call `schedule_to_close` datetimes are deprecated in favour of interval budgets.

**Delivery is at-least-once.** A worker that dies mid-job has its jobs reclaimed after the lock
lease expires and retried (or marked `crashed` if the budget is gone). Design actors to be
idempotent; use the dedup tools in [§5](#5-fan-out-at-scale-chunks-cursors-idempotency).

**`worker_group` is a label, not a routing key.** It is emitted as the OTel
`messaging.consumer.group.name` span attribute and nothing else. It does not partition queues and
carries no concurrency semantics. A "workgroup" in the deployment sense is the *workgroup
supervisor*: a process orchestrator that spawns N child workers from one TOML file
([workgroups.md](workgroups.md)). Managed-identity deployments are served by the stock
supervisor: `[[workers]].pg_credential_provider` / `redis_credential_provider` / `di_registry`
are forwarded to each child as the matching CLI flag (a `[defaults]`-level value applies to every
worker that does not override it), and `[supervisor].health_pg_credential_provider`
authenticates the supervisor's own health-check pool. See [workgroups.md](workgroups.md) for the
TOML shape and [managed-identities.md](managed-identities.md) for the provider contract.

---

## 2. Timeouts: `start_to_close` and `schedule_to_close`

The two names sound alike and bound different things. Full mechanics:
[retries.md §7](retries.md#7-start_to_close-vs-schedule_to_close).

| | `start_to_close` | `schedule_to_close` |
|---|---|---|
| Bounds | **One attempt's** wall-clock execution | The job's **entire lifetime**, all attempts |
| Type | `timedelta` (interval) | interval via actor `retry.time_budget` |
| Enforced by | `asyncio.wait_for` around the actor call | SQL guards at dispatch/retry/snooze + leader sweep |
| When it fires | Attempt is cancelled, recorded as `TimeoutError`, classified by the retry policy like any failure | Job fails permanently with `error_class="DeadlineExceeded"`, but **never kills a running attempt** |
| Default | **Unbounded** | **Unset** (only `kind="indefinite"` actors get one, via `time_budget`) |

### Decide per workload class

| Workload | `start_to_close` | `schedule_to_close` |
|---|---|---|
| Webhook / API call | 30-60 s | `RetryPolicy(kind="transient", max_attempts=5)`, no deadline needed |
| ETL chunk (see [§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) | 5-15 min | unset, or a generous `time_budget` (requires `kind="indefinite"`; `time_budget` is inert on any other kind) |
| Poll-until-ready (invoice, export) | short | unset: the actor [`Snooze`](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after) loop owns timing |
| Batch finalizer | minutes | size generously; see the finalizer warning in [§5](#5-fan-out-at-scale-chunks-cursors-idempotency) |

Set a fleet-wide safety net and override per actor:

```bash
# Every actor on this worker gets a per-attempt ceiling unless it declares its own.
export TASKQ_DEFAULT_START_TO_CLOSE=5m
```

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import actor


@actor(start_to_close=timedelta(hours=1))  # opts this actor up
async def reindex_bucket(payload: Payload) -> None: ...
```

### Gotchas

- **There is no opt-*out*.** The precedence chain is per-enqueue > `@actor(...)` >
  `TASKQ_DEFAULT_START_TO_CLOSE`. An actor that needs to run longer than the worker default must
  declare its own larger `start_to_close`; declaring `None` falls through to the worker default.
  Server-side fires inherit the declared value: cron fires (DST `allof` twins included) and a
  registry-wired admin "run now" carry the per-actor `start_to_close` and the `kind="indefinite"`
  budget's `schedule_to_close_interval` exactly like a client enqueue. The one residual: a
  backend-enabled embedded admin router mounted without `actor_fire_policies` (see
  [admin-ui.md](admin-ui.md)) cannot know the code declaration, so its run-now fires are the one
  path that falls through to the fleet-wide default, whether the Backend comes from the
  standalone `taskq ui serve` process or an embedded host. The registry-less router announces
  the gap at startup (`admin-ui-no-actor-fire-policies`), or on the actor's first run-now when
  legacy manual wiring supplies only `app.state.backend`.
- **A timed-out attempt consumes budget.** `attempt` is incremented at dispatch, so a
  `start_to_close` timeout counts against `max_attempts` exactly like a raised exception.
- **Sync actors are not stopped by `start_to_close`.** `def` actors run via `asyncio.to_thread`;
  the timeout cancels the *await*, marks the job, and frees the slot, but the thread keeps
  running to completion, including its side effects. Poll `ctx.should_abort()` in sync actors
  ([actors.md: Sync actors](actors.md#sync-actors)). The same applies to subprocess-spawning
  actors: a `SIGKILL`'d or force-exited worker leaves the child running: reap your own children.
  `@actor(isolate=True)` is the exception that buys the hard kill: a `def` actor so declared runs
  in the worker's spawned child process pool, so `start_to_close` expiry and cancellation end it
  with `SIGTERM` and then `SIGKILL` of its whole process group after `TASKQ_ISOLATE_KILL_GRACE`
  (2 s at the default). It requires a top-level importable `def handler(payload)`, and rejects
  `async def`, `JobContext`, DI dependencies and closures with `ValueError`.
- **`schedule_to_close` never kills a running attempt.** It gates *future* dispatches: expired
  pending jobs are never dispatched, retries/snoozes that would land past the deadline fail with
  `DeadlineExceeded`, and a leader sweep fails expired queued jobs. A running attempt that finishes
  after the deadline still succeeds.
- **The enqueue-time `heartbeat_timeout` parameter reclaims silent holders.** A running
  job whose holder stops heartbeating past its `heartbeat_timeout` is crash-reclaimed
  by the leader's sweep even while its lease (the global `TASKQ_LOCK_LEASE`,
  default 60 s) is still valid: the shorter of the two deadlines governs. Size it
  `>= 2x` the fleet's `TASKQ_HEARTBEAT_INTERVAL`; a value below one heartbeat
  interval reclaims a healthy job on a single missed beat. `2x` is enough to
  absorb one transient beat because the heartbeat loop anchors its wait to each
  tick's start rather than its end, so a slow tick does not push the next beat
  out by its own duration, and because a failed tick is not a beat: it stamps
  nothing, so instead of also sleeping the full remaining interval it retries
  promptly on a bounded backoff (a quarter interval), keeping the gap between
  the good beats around one blip well inside the `2x` floor. The same rule names the
  upper-bound trap: a `heartbeat_timeout` at or above `TASKQ_LOCK_LEASE` never
  governs: the lease deadline (last beat + lease) always precedes the heartbeat
  deadline (last beat + timeout), so the lease arm reclaims first and the per-job
  budget silently no-ops. Size it inside the window: `>= 2x`
  `TASKQ_HEARTBEAT_INTERVAL` and `< TASKQ_LOCK_LEASE`.
- **The stored `error_message` of a genuine `start_to_close` timeout is the literal string
  `"start_to_close"`**: alert on `error_class == "TimeoutError"` if you want all timeouts, and
  remember an actor raising its own `TimeoutError` is indistinguishable by class.

### How a worker death is recovered

`lock_lease` (60 s default) is the visibility timeout. The leader's sweep runs every
`sweep_interval` (30 s default), so worst-case reclaim is ~90 s, then the job retries on its own
`RetryPolicy` backoff curve (base, cap, backoff kind, jitter: the same curve an
application-level failure would use, not a flat interval), or lands `crashed` if attempts are
exhausted. Invariants that keep this safe:
`lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) +
(max_heartbeat_failures + 1) * (heartbeat_interval +
heartbeat_command_timeout)` (the worst coherent failed-beat cascade - the last good beat's tail plus the failed cycles - and the watchdog kills a
stalled loop *before* its leases expire. Don't lower `TASKQ_LOCK_LEASE` without re-checking both
([configuration.md: Validation Constraints](configuration.md#validation-constraints)).

The heartbeat does not rewrite a healthy lease every beat: it renews a held
row only when the row's remaining lease drops to the renewal threshold,
`max(lock_lease / 2, max(heartbeat_interval, heartbeat_command_timeout) +
(max_heartbeat_failures + 1) * (heartbeat_interval +
heartbeat_command_timeout))`, compared server-side on the clock that
stamped the lease. Every term of that floor is *enforced*: the tick's whole
command sequence (BEGIN, the writes, the cancel hook, COMMIT) runs under a
single `TASKQ_HEARTBEAT_COMMAND_TIMEOUT` budget, its teardown (the bounded
rollback-or-close) shares that budget's remainder rather than burning a
second one, and the pool acquire is bounded by the heartbeat interval, so a
failed beat costs at most `interval + command_timeout`,
and the floor covers `max_heartbeat_failures + 1` of them (the cascade the
`lock_lease` invariant above exists to bound). At the
default settings (60 s lease, 10 s interval, 2 s command timeout) the floor
is 58 s, at or above what the lease has to harvest, so the renewal runs
on **every beat exactly as before**; the rewrite savings apply from leases
of roughly 70 s upward (2× at 70 s, 4× at 90 s, ~6× at 120 s).
A live worker's lease never comes closer to expiring than one worst
beat-gap below the renewal threshold (`threshold − interval − 2 ×
command_timeout`, or `lock_lease −` that same gap on every-beat configs):
renewal fires *at or under* the threshold, so the threshold itself is the
renewal point, not the closest approach. Jobs carrying the enqueue-time
`heartbeat_timeout` are renewed on every beat regardless, because the
sweep's heartbeat arm reads their `last_heartbeat_at` freshness, not the
lease.

A worker with no registered job, claim intent, locally queued or disowned
row, and no dispatch in flight skips the lease renewals and the cancel poll
entirely once its reconciliation window settles: its beats are the `workers`
liveness update alone. A
never-started, cancel-free running row still locked to such a worker is an
orphan nobody in that process points at, so its lease is meant to lapse: the
heartbeat's claim-loss reconcile refunds and disowns it once it is a full `lock_lease`
old, and Sweep 1 reclaims it. If `TaskQRunningLeaseExpired` fires with no
`terminal-write-failed`/`claim-loss-reconciled` line beside it, the row is
not an idle worker's orphan - look for a holder that stopped beating
([runbooks.md](runbooks.md)).

---

## 3. Concurrency: process, actor, queue, fleet

Five different knobs are called "concurrency". Picking the wrong one is the most common
misconfiguration:

| Knob | Scope | Semantics |
|---|---|---|
| `TASKQ_MAX_CONCURRENCY` | per worker **process** | Hard bound on simultaneously *executing* jobs (default 8). One consumer coroutine each. Pair with `TASKQ_QUEUE_CONCURRENCY_RESERVED` / `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` to carve non-borrowable per-queue floors and weighted elastic DRR shares out of a multi-queue worker's local slots. |
| `@actor(max_concurrent=N)` | per actor, **fleet-wide** | **Best-effort admission damper, not a hard cap** (see below). Operator-tunable live. `0` = drain mode: no jobs of this actor dispatch, silently. |
| `taskq queues set-max-concurrent` | per **queue**, fleet-wide | **Strict** leased-slot cap. Live: a change reaches running workers through the queue-control notification, and the slot rows are the authority, so a shrink or clear binds even a worker that has not refreshed yet. Deploy hooks can seed a default via `set_queue_max_concurrent(..., if_unset=True)`, which populates `max_concurrent` when the row is absent or currently `NULL` (uncapped, including a cleared cap) while preserving any existing non-`NULL` cap and logging `queue-max-concurrent-drift` when that stored cap differs. |
| `ConcurrencyReservation` | per **bucket**, fleet-wide, cross-actor | **Strict** leased slots in Postgres, declarable inline on the actors: the only strict mechanism that can serialize two *different* actors (e.g. against one thread-unsafe library). See [rate-limiting.md](rate-limiting.md#concurrencyreservation). |
| `@actor(singleton=True)` | per actor, fleet-wide | At most one *active* job (pending/scheduled/running). Second enqueue raises `SingletonCollisionError`. |

!!! warning "`max_concurrent` is not a hard cap"
    Dispatch reads the running-count once per round before locking rows. Two replicas dispatching
    concurrently each admit up to the cap; the over-dispatch bound is
    `(num_producers - 1) * max_concurrent` per round, and those jobs genuinely run. For
    memory- or GPU-bound actors use a strict leased-slot cap (per-queue or
    `ConcurrencyReservation`) instead. Full worked warning:
    [deployment.md: `max_concurrent` and `max_pending`](deployment.md#max_concurrent-and-max_pending).

!!! warning "A reservation's lease must exceed the actor's worst-case runtime"
    Reservation slots are leased; a slot whose lease expired is acquirable by the next job. If an
    actor can run longer than its bucket's `lease`, two of them will hold one slot. Size the lease
    above your p-max runtime, not your p99.

### When to add workers: saturation, not depth

Depth alone does not say whether the fleet is short of slots or the slots are idle. The
capacity gauges answer it per process and per actor:

| Signal | PromQL | Reads |
|---|---|---|
| Utilisation ≥ 0.9 for 10 m **and** `oldest_pending_age` rising | `taskq_worker_active_jobs / taskq_worker_max_concurrency > 0.9` beside `max by (actor) (taskq_jobs_oldest_pending_age_seconds)` climbing | every slot is busy and pending work is ageing: **add workers** (or raise `TASKQ_MAX_CONCURRENCY` where the actors are I/O-bound). |
| Utilisation high, `oldest_pending_age` flat | as above, age not climbing | the fleet is busy but keeping up; no action. |
| Utilisation low, `oldest_pending_age` rising | `... < 0.5` with the age climbing | slots are free and work still waits: not a capacity problem: an admission cap (`max_concurrent`, a reservation or rate limit: `taskq_reservation_denials_total`), an unserved queue (`TaskQQueueUnserved`), or a promotion stall (`TaskQPromotionStalled`). Adding workers changes nothing. |
| One actor holding the slots | `sum by (actor) (taskq_jobs_running)` dominated by one actor while others' `oldest_pending_age` climbs | that actor's `max_concurrent` (or a queue cap) is the lever, not the replica count. **Exclude `wf` from this reading:** on `wf` the series includes each live workflow run's root row, which holds no dispatch slot, so a high `wf` count can coexist with admitted steps — see the [insights caveat](insights.md). |
| Running age past the actor's p99 with `timeouts` flat | `max by (actor) (taskq_jobs_oldest_running_age_seconds)` beyond `histogram_quantile(0.99, rate(messaging_process_duration_seconds_bucket[1h]))` while `taskq_jobs_timeouts_total{kind="start_to_close"}` does not move | an actor with no `start_to_close`: the attempt has outlived what the actor normally takes and nothing will end it; declare the budget (see [§2](#2-timeouts-start_to_close-and-schedule_to_close)). |

`taskq_worker_active_jobs` / `taskq_worker_max_concurrency` are one series per worker process
(the health socket's `taskq_active_jobs` is the same number, but only a real scrape sees these
two); `taskq_jobs_running{actor}` is the fleet-wide running count per actor, sampled by every
worker beside `taskq_jobs_by_status`.

### Capacity ownership: the seed-only trap

Under the default **`capacity_owner="operator"`**, the `@actor(max_concurrent=...)`, `max_pending`,
and `result_ttl` literals only *seed* the `actor_config` row on first registration. Two
production-shaped consequences on operator-owned actors:

- **Stored rows win.** Once a row exists, code changes to `max_concurrent` (and `result_ttl`, or
  explicit `max_pending` once a non-NULL stored cap exists) are ignored (logged as
  `actor-config-capacity-override`). Tune live without restarts:
- **A stored `NULL` means *uncapped*, and pre-existing rows can null your literals.** A schema
  first populated before an actor grew a capacity literal keeps `max_concurrent` NULL forever under
  `capacity_owner="operator"`: every decorator literal in the repo is dead config, nothing fails,
  and the fleet runs uncapped. This has happened across whole fleets (rows seeded by an early
  deploy, literals added later, zero signal). Audit with:

```bash
taskq actor-config diff --actors myapp.actors:registry   # owner + literal vs stored row
taskq actor-config list                                  # treat any NULL capacity as a decision you never made
taskq actor-config set my_actor --max-concurrent 10
```

Under `capacity_owner="operator"`, the exception is **`max_pending`**: a NULL stored value falls
back to the code literal at enqueue time, so its declarations work on deploy. (`max_pending` rejects
enqueues past the queued depth with `MaxPendingExceededError`, surfaced as
`taskq.backpressure.errors` with `kind="max_pending"`; filter on the `kind` label, because the same
counter also carries identity-serialization refusals (`unique_for_lock_timeout`,
`idempotency_lock_timeout`) that are lock contention, not capacity pressure.)

Two shipped ownership postures; pick one deliberately per actor via `capacity_owner`:

1. **Operator-owned (`capacity_owner="operator"`, TaskQ's default):** literals are seeds; operators
   tune live with `taskq actor-config set`; differing explicit literals log
   `actor-config-capacity-override` at info level and are auditable via `taskq actor-config diff`.
2. **Code-owned (`capacity_owner="code"`):** declare `capacity_owner="code"` on `@actor(...)` so
   worker startup converges stored capacity on every boot (logging each change at WARNING as
   `actor-config-capacity-code-change`). An explicit `max_concurrent=N` converges to `N`, an explicit
   `max_concurrent=None` clears the stored column to SQL `NULL` (uncapped), `result_ttl` always
   converges, an explicit `max_pending=N` converges to `N`, an explicit `max_pending=None` clears the
   stored column to SQL `NULL`, and omitting `max_concurrent` or `max_pending` preserves whatever is
   currently stored without drift logs: an omitted cap is how a code-owned actor leaves that one knob
   operator-owned. An operator's live tune reverts on the next boot for converged fields; reserve
   `capacity_owner="code"` for actors whose capacity belongs in version control rather than live
   overrides.

The queue assignment is operator-owned once a row exists: move an actor between queues
with `taskq actor-config move-queue ACTOR NEW_QUEUE`: the target inherits the old queue's
mode, cap, and pause first (when it has no row of its own) and only then does the actor's
pending/scheduled backlog move to it in bounded batches, so no moved row can be claimed
there under a configuration the target has not inherited; one final transaction flips
the stored assignment, and old-queue strays drain through the target's consumers.
Workers boot on either side of the matching code deploy (a
stale literal logs `actor-config-queue-override` and adopts the stored queue); ensure
workers consume the new queue, and keep consuming the old one until every producer runs
the new literal. Running jobs the move leaves behind finish on the workers that claimed
them; any that re-pend instead (failure retry, crash reclaim, operator retry) keep their
old queue label as an audit trail but are routed at dispatch by the actor's *current*
assignment, so the running-job tail drains through the target queue's consumers and
never strands on the retired source queue. A mid-drain abort (timeout, lost connection)
re-raises after the `actor-queue-move-aborted` event logs how many rows were already
committed onto the target; re-running the move continues where it stopped. `metadata`
is the remaining structural field: changing it after a row
exists **refuses to boot** (`ActorConfigDriftList`); set
`TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true` for exactly one boot. Never leave it set. See
[workers.md: ActorConfig sync](workers.md#actorconfig-sync).

### Pausing a queue

Pause is the operator's "stop taking new work here" switch, and it is the answer to a
class of incident that has no other safe remedy: a downstream system is melting down, a shard is
being migrated, a tenant is suspended pending payment. Cancelling the backlog throws work away;
scaling workers multiplies the damage. Pausing holds the queue exactly where it is.

```bash
taskq queues pause email       # stop new claims on `email`
taskq queues resume email      # start claiming again
taskq queues get email         # show mode, cap and the pause instant
```

The same two actions are buttons on the admin UI's `/queues` page.

**What pause does, exactly:**

- **No new claims.** The claim statement itself reads `queues.paused_at`, so every worker stops
  admitting the queue's jobs on its very next dispatch round. A worker that never heard the
  control notification (a disabled listener, a dropped NOTIFY) still honours the pause: the
  column is the authority and the notification is only the latency accelerator.
- **Running jobs are untouched.** They keep their lease, finish, and record their outcomes. That
  is the point of pause over cancel: in-flight work drains, queued work waits.
- **Schedules keep firing.** Cron is a producer, so a paused queue's backlog keeps growing while
  it is paused. This is deliberate (the work is preserved, not dropped), and it is counted: see
  `taskq.cron.fired_to_paused_queue` and the `cron fired to paused queue` log line.
- **Workflow nodes are the one exception, and it depends which driver runs them.** A workflow
  node the FLEET executes (`taskq.workflows.run(..., execute=False)`) is claimed through the same
  dispatch path as any job and honours the pause. The default in-process driver
  (`taskq.workflows.run(..., execute=True)`) claims its nodes itself and does not read
  `queues.paused_at`, so such a run keeps advancing while its queue is paused. Do not rely on a
  pause to stop an in-process DAG; gating that path is a product decision about mid-DAG pause
  semantics, not an oversight.
- **Depth stops draining.** A paused queue's `taskq.queue.depth` climbs while `taskq.queue.paused`
  is `1`. `TaskQQueueDepthHigh` carries the exclusion itself (`unless on(queue)
  (taskq_queue_paused == 1)`), and `taskq doctor` reports such a queue as `PAUSED` instead of
  `STARVED` / `STRANDED WORK` / `SLOW DRAIN` / `OVERPROVISIONED` / `CRON LAG`. Any rule of your own that keys on
  queue age needs the same exclusion, or the pause will page.
- **Nothing is stranded.** Paused queues stay in `workers.queues`, no new `jobs.stranded` reason
  exists, and the stranded-jobs detector is not taught about pause: an intentional operator state
  must not page like a fault.

Pausing a queue that has no `queues` row creates the row (the same UPSERT the mode and cap
setters use), so `taskq queues pause new-queue` works on a fresh deployment. Repeating the pause
is harmless and **keeps the original pause instant**, so
`taskq.queue.paused_age_seconds` reports how long the hold has really been in place rather than
resetting every time a controller re-asserts it. Alert on that age: a queue paused for hours is
usually a forgotten pause, and once the pause flag suppresses the starvation rules nothing else
reports the backlog behind it.

Resuming wakes every worker subscribed to the queue as the row commits, so draining starts
within the notification's latency rather than at the next poll interval. A worker that missed
the notification picks the resume up within one queue-state cache TTL (30 s).

The "next round" guarantee above is scoped to workers running this release: a pod still on a
pre-`01.00.49` build has no pause gate in its claim statement and no queue-control listener, so
during a rolling deploy it keeps claiming from a paused queue until it is replaced. Pause a queue
for an incident once the fleet is fully rolled, or expect the hold to take effect as each pod
restarts. See [upgrading.md: Per-queue pause/resume
(01.00.49)](upgrading.md#per-queue-pauseresume-010049).

### Starvation: priority and fairness

A deep backlog on one queue starves everything queued behind it, including small, urgent jobs,
no matter how much concurrency you add. "No output from family X" with family X jobs sitting
`pending` is *head-of-line blocking*, and it is fixed with ordering, not capacity:

- **`@actor(priority=N)` / `enqueue(priority=N)`**: higher priority dispatches first. Priority is
  stamped **at enqueue time**: a standing backlog keeps whatever priority it was enqueued with, so
  after an incident you may need to bulk-`UPDATE` the backlog's priority (or cancel and re-enqueue)
  to promote the victim family.
- **`round_robin` queue mode + `fairness_key`**: interleaves dispatch across `fairness_key`
  cohorts (typically tenant or entity ids) so one tenant's 10,000-job sync cannot starve the
  others. Two traps: the mode is **not the default** and nothing in TaskQ sets it for you: run
  `taskq queues set-mode <queue> round_robin` once or seed the `queues` row in your bootstrap
  (otherwise `fairness_key` is a column TaskQ writes and never reads); and jobs enqueued *without*
  a `fairness_key` all collapse into one `__null__` cohort where round-robin degenerates to plain
  FIFO; nothing warns you. See [workers.md: Queue dispatch modes](workers.md#queue-dispatch-modes).

### Thread-unsafe native libraries

A `def` actor dispatched through `asyncio.to_thread` runs on a real OS thread pool: several jobs
in one process can drive one native library from several threads at once. Libraries that are not
thread-safe (PDF rendering toolkits are a classic) will segfault the interpreter, kill every
in-flight job in the process, and corrupt output. The fix is not a number in a config file; it
is a strict `ConcurrencyReservation` with one slot shared by every actor that touches the
library, across queues and worker processes. "Any safety property expressed as a number in a
config file is one out-of-band edit away from being lost."

**Sync actors are bounded by the thread pool, not by `max_concurrency` alone.** A fleet of
blocking `def` actors is limited by CPython's default executor (`min(32, cpus + 4)` threads per
process), and each blocked thread still holds its job slot. Prefer async actors; for CPU work use
a dedicated low-`max_concurrency` worker pool.

---

## 4. Sizing: workers and Postgres connections

### Throughput math

Each worker process sustains, for one queue mix:

```
jobs_per_second ≈ max_concurrency / mean_job_seconds
```

I/O-bound actors multiplex cheaply (16-64 per process); CPU-bound actors block the event loop
(2-4 per core). The workload table is in
[deployment.md: Concurrency tuning](deployment.md#concurrency-tuning). Scale horizontally by
adding processes; the fleet-wide caps from [§3](#3-concurrency-process-actor-queue-fleet) still
apply. Remember your own app-side pools: an actor that opens a DB session per job needs its pool
sized to at least `max_concurrency` too; that counts against the same `max_connections`.

### The connection budget

A worker holds **up to four pools plus dedicated connections**:

| Resource | Count (default) | DSN | Notes |
|---|---|---|---|
| `dispatcher_pool` | 4 | **direct** | dispatch claims, sweeps, leader loops |
| `heartbeat_pool` | 4 | **direct** | heartbeat transaction every 10 s |
| `worker_pool` | `int(max_concurrency * 1.5)` | **pooled** (may traverse PgBouncer) | terminal writes, sub-enqueues, PG-backed rate limits, workflow step execution |
| slot pool (conditional) | `max_concurrency + 1` | **direct** | per-slot transaction pool: only when a LOOP-scope `asyncpg.Connection` is registered **and** `max_concurrency > 1`; carries every per-job transaction (the actor's own writes via its injected slot connection, the terminal write, transactional sub-enqueues), one connection per consumer slot + one for the readiness probe, fully warmed at boot |
| `notify_conn` | 1 | **direct** | LISTEN (session-scoped; cannot pool) |
| `leader_conn` | 1 | **direct** | the `maintenance_leader` row-lease claim/renew/resign (every worker) |
| leader-only monitor + cron | +2 | **direct** | only on the elected leader |

- Warm-up and idle expiry: the dispatcher, heartbeat, and worker pools open one warm connection
  (`init_size=1`); the conditional slot pool instead fully warms its `max_concurrency + 1`
  connections. At the default `TASKQ_POOL_MIN_SIZE=auto`, every pool MAINTAINS a floor of one
  (the resolution is one per pool on a static DSN and zero when a credential provider is active,
  where a pinned connection could
  never rotate onto a fresh credential). A worker without the conditional slot pool therefore
  settles at **5 sessions (7 as leader)**: one per role pool (dispatcher, heartbeat, worker), the
  LISTEN connection, the election connection, plus the leader's monitor and cron connections. On
  the per-slot path the maintained slot-pool floor makes it **6 sessions (8 as leader)** once
  connections above that floor expire. The floor connections are
  exempt from `TASKQ_POOL_MAX_INACTIVE_LIFETIME`; every connection above the floor expires after
  that lifetime (jittered by up to ±25% per pool so a fleet booted together does not recycle on
  one tick) and reopens on demand. Set `TASKQ_POOL_MIN_SIZE=0` for the older fully-recycling
  shape, where the role pools drain to zero and the next caller pays the connect.
- Default worker (`max_concurrency=8`): 10 direct + 12 pooled = **22 max**; 24 on the leader.
- Per-slot path (LOOP-scope connection registered, `max_concurrency > 1`): add
  `max_concurrency + 1` direct; at the default `max_concurrency=8` that is **19 direct +
  12 pooled = 31 max** (33 on the leader).
- Per-`TaskQ` client (web/API pod): one pool, ≤ **5** connections.
- Standalone admin UI process (`taskq ui serve`): one live pool, ≤ **4** connections
  in steady state (`taskq.constants.UI_POOL_MAX`, at most half held by `LISTEN` streams).
- Workgroup supervisor with child health checks: `health_workers + 1` extra.

Fleet formula:

```
direct  = M * (dispatcher_pool_size + heartbeat_pool_size + 2 + slot_pool) + 2   # +2 = the leader's extras
pooled  = M * int(max_concurrency * 1.5)
total   = direct + pooled + web_pods * 5 (+ supervisor health pool) + your app's own pools
# slot_pool: max_concurrency + 1 on the per-slot path, 0 otherwise
```

Add one such pool per standalone `taskq ui serve` process: like your app's own pools, it
sits outside `compute_connection_budget()`'s worker-and-web arithmetic. A provider-backed
UI builds its replacement pool before closing the old one during credential rotation, so
budget up to `2 × UI_POOL_MAX` per UI process for that drain window.

Worked example: 10 workers at `max_concurrency=16`, defaults elsewhere:

```
direct = 10 * (4 + 4 + 2) + 2 = 102    # 272 on the per-slot path (+ 10 * 17 slot connections)
pooled = 10 * 24              = 240
total  = 342  + your application's own connections    # 512 on the per-slot path
```

Check this against Postgres `max_connections` **including the app's pools**, and **including the
rolling-deploy doubling**: orchestrators (Kubernetes rolling updates, Azure Container Apps
revisions) bring the new pods up before draining the old ones, so your fleet briefly runs at
~2× steady state. Omitting that term is the single most common way this budget gets
underestimated.

On the per-slot path there is a second doubling term: a credential rotation (SIGHUP /
`TASKQ_RELOAD_INTERVAL`) rebuilds the slot pool, and for the drain window the worker briefly
holds **`2 × (max_concurrency + 1)`** slot-pool connections: the old pool draining plus the
new pool warm, bounded by the reload drain timeout. Plan `max_connections` against that peak
whenever rotations can coincide across the fleet (a scheduled `TASKQ_RELOAD_INTERVAL` is
exactly that); against the steady state only when rotations are staggered.

A provider-backed workgroup health pool has the same generation overlap: its steady-state
cost is `health_workers + 1`, but the old and replacement pools briefly coexist during
rotation. Budget up to `2 × (health_workers + 1)` for that drain window when health checks
are enabled.

The worker logs its own budget at startup (`worker-startup-budget`); the same arithmetic is
`taskq.worker.budget.compute_connection_budget()`, which flags `pgbouncer_recommended` when the
total exceeds 80 (conservative below the Postgres default `max_connections=100`). The startup
line's `direct` count excludes the conditional slot pool; on the per-slot path the
`transactional_consume_per_slot` startup event states its size (`slot_pool_size`).
**Small SKUs
break that assumption**: a 50-connection managed Postgres with ~15 reserved has ~35 usable and
often cannot run PgBouncer at all: two default workers (44-48 connections) already exceed it.
On small SKUs, lower `TASKQ_MAX_CONCURRENCY` (the derived `worker_pool` shrinks with it) until
`M × budget + app pools + rollout doubling` fits.

Changing `TASKQ_MAX_CONCURRENCY` is a **restart-only** operation: SIGHUP does not re-read
settings, and on the per-slot path the setting sizes the slot pool (`max_concurrency + 1`
direct connections, fully warmed at boot), so a change moves the direct-connection budget at
the next startup. On that path it is also boot-blocking; a worker that cannot open the slot
pool fails to boot, naming the pool and the DSN host.

!!! warning "PgBouncer: pooled DSN only"
    Only `worker_pool` may route through transaction-mode PgBouncer (`TASKQ_PG_DSN_POOLED`).
    `LISTEN`, advisory locks, and the sweeps require direct sessions
    (`TASKQ_PG_DSN_DIRECT`). Splitting the two DSNs is the supported pattern (see
    [configuration.md](configuration.md) and
    [workers.md: PgBouncer compatibility](workers.md#pgbouncer-compatibility)).

### Bring-your-own pools change the arithmetic

If you pass your own `PoolFactory` through `WorkerConnections`
([managed-identities.md](managed-identities.md)), TaskQ invokes it **once per role**:
dispatcher, heartbeat, and worker pools become **three distinct full-sized pools**, not one
shared pool, and a worker on the per-slot path adds a **fourth, conditional pool**: the
per-slot transaction pool. That pool deliberately has no `WorkerConnections` slot (it is
worker-internal, built by TaskQ on the direct DSN), but it derives its implicit credentials from
the three Postgres pool roles (`dispatcher`, `heartbeat`, `worker`; `build_worker_connections()`
wires all five roles uniformly): when those pool-role factories declare one
`PgCredentialProvider`, the slot pool authenticates with it, and - running that same provider -
it also rotates on the one `ReloadSchedule` those pool factories share. A provider declared only
on `notify_conn_factory` or `leader_conn_factory` leaves the slot pool on the direct DSN. A
fleet whose credentials live in its own pool objects (or whose pool-role factories declare
disagreeing providers) must pass `pg_credential_provider` to `worker_main` / `worker_main_async`
(the worker warns `slot_pool_own_credentials` at boot, on the per-slot path only, when nothing
could be adopted). Size and count accordingly.

!!! danger "Never hand TaskQ a pool your request handlers already use"
    asyncpg's `Pool.acquire()` has no default timeout. A request that holds one connection from a
    shared pool and then enqueues (which needs a *second* connection from the same pool) will, at
    `pool_max` concurrent requests, wait forever: a silent, permanent deadlock of the whole
    process, with green health probes. Give the `TaskQ` client its own small pool (≤5), always.

### Managed identities and token rotation

With token-based auth (Entra ID/AAD, IAM, Vault), asyncpg pools keep the password they were built
with: a worker that never rebuilds its pools looks perfectly healthy for the first hour and then
cannot open a new connection. Size `TASKQ_RELOAD_INTERVAL` inside your token lifetime with margin
(a common default is 40 minutes against ~60-minute tokens), or `SIGHUP` to force a reload.

A provider-backed slot pool rotates with the rest, keeping its boot-time size
(`TASKQ_MAX_CONCURRENCY` is boot-only). In-flight jobs get the reload drain timeout to finish;
past it the old pool terminates; the job's transaction rolls back, the row stays `running`,
and lock-lease expiry reclaims and retries it: a loud, retryable infrastructure failure, never
a false success. For the drain window's connection peak see the rotation note in
[§4](#the-connection-budget).

Cover **all five connection roles** (dispatcher/heartbeat/worker pools, notify, leader) in your
factories: a partial override yields a worker that starts, dispatches nothing, and never logs
`leader-elected`. The slot pool is not one of them - it is worker-internal - and it adopts the
one provider and one `ReloadSchedule` declared across the three Postgres pool roles
(`dispatcher`, `heartbeat`, `worker`). Because `build_worker_connections(...)` wires all five
roles uniformly, its result needs no separate `pg_credential_provider`, and a declared
`cap_by_lease` ceiling reaches the slot pool too. Full reference:
[managed-identities.md](managed-identities.md).

**The notify reconnect lock's worst-case hold.** A NOTIFY connection reconnect (health-check
failure, or a `SIGHUP` credential reload) serializes on `notify_reconnect_lock` for the sum of
every step inside it: the credential factory call (`TASKQ_RELOAD_FACTORY_TIMEOUT`, 30s default),
each of the six channels' `LISTEN` execute and `add_listener` registration
(`TASKQ_NOTIFY_LISTENER_SETUP_TIMEOUT`, 10s default, ×2 steps ×6 channels = 120s), and the failed
connection's bounded close (5s): **~155s at shipped defaults**. Every individual step is bounded,
so this is never a hang, but for that whole span a concurrent `SIGHUP` reload reports the notify
connection as failed and dispatch runs on the poll fallback instead of NOTIFY wakeups; to an
operator watching a rotation that looks identical to a wedged worker. It resolves on its own;
widening any of the three timeouts above raises this worst case by the same amount.

### Database performance knobs

Five Postgres-side settings worth deciding deliberately: each closes a measured incident class.

**`jit = off` for the queue role.** During enqueue/dispatch churn the planner's cost model crosses
`jit_above_cost` (measured at a planner cost of ~4.5M on a busy `jobs` table) and JIT compilation
made dispatch **45× slower**. Disable it once for the role TaskQ connects as:

```sql
ALTER ROLE taskq SET jit = off;
```

or per-pool, with no role-level access, by appending
`?options=-c%20jit%3Doff` (URL-encoded `-c jit=off`) to the DSN's query string. The repo's
`docker-compose.yml` passes `-c jit=off` on its Postgres service command, so the dev database has
the safeguard without an operator remembering it.

**Statement-cache sizing: set for you.** asyncpg caches prepared statements per connection in an
LRU of `statement_cache_size` entries (asyncpg default: 100, evicted after
`max_cached_statement_lifetime` seconds: 300). TaskQ's read paths render far more distinct SQL
texts than 100 (`list_jobs` emits 384+ filter-combination variants, and the admin pages add more)
so a client or dashboard whose filters vary thrashed the default cache: a measured **90-96 %
steady-state miss rate**, *slower than disabling the cache entirely* (each miss re-pays the
Parse/Describe round trips, +10-40 ms/call at managed-PG RTT). TaskQ's role-aware builders pass
`statement_cache_size=512` and `max_cached_statement_lifetime=3600` by default, enough for the
variant space with headroom, subject to the pooler overrides below. The per-slot actor pool caps
its cache at 32 entries because actor SQL is not a closed statement family; at the 128 KiB
cacheable cap that bounds large-text retention to 4 MiB per slot rather than 64 MiB. The write hot
loop (dispatch, enqueue, terminal writes, sweeps) is textually stable and unaffected.

Both knobs are settings, not hard-coded constants: `TASKQ_STATEMENT_CACHE_SIZE` and
`TASKQ_MAX_CACHED_STATEMENT_LIFETIME` (fields `statement_cache_size` / `max_cached_statement_lifetime`
on `TaskQSettings`) flow into every pool TaskQ builds. `0` is meaningful on each: the cache
disabled, or no lifetime cap.

**A third knob is what makes the largest statements cacheable at all.**
`TASKQ_MAX_CACHEABLE_STATEMENT_SIZE` (bytes, default 128 KiB) is asyncpg's cap on the statement
text it will prepare; its own default is 15 KiB, which is below the rendered dispatch claim
(~20 KB comment-stripped; the reclaim sweep is ~5 KB), so the claim was re-parsed and re-planned on
every round no matter what the cache size said. Those sizes are measured against the shipped SQL,
not estimated. TaskQ's role-aware builders pass the raised cap explicitly. The
standalone `make_pg_pool_factory` intentionally retains asyncpg's 15 KiB default because it has no
role/topology argument: a standalone dispatcher must not cache that claim without the custom-plan
guard. What the raised cap allows is bounded by
`TASKQ_MAX_CACHEABLE_STATEMENT_SIZE x TASKQ_STATEMENT_CACHE_SIZE` per connection, and prepared
statements invite PostgreSQL's generic-plan switch after five executions - a generic plan cannot
see the bound values' selectivity, the shape that once made a claim round admit a few rows where
fifty were due. Direct dispatcher connections therefore set `plan_cache_mode = force_custom_plan`
at connect and again in the same batch as each release reset (no startup-packet parameter and no
extra statement or round trip in the claim round). Behind a prepared-statement-capable transaction pooler the
dispatcher instead keeps asyncpg's 15 KiB cacheable cap for the claim, so it remains an unnamed,
custom-planned statement rather than depending on session state across a server remap. The round's
row work is also bounded structurally under `force_generic_plan`.
These knobs apply **only to pools TaskQ builds**: bring-your-own
pools (`WorkerConnections` factories, a caller-supplied `pool=`) must set the same three
`create_pool` kwargs themselves: TaskQ cannot resize a pool it did not build. A standalone
`make_pg_pool_factory` caller raising the cacheable cap for a dispatcher must also install the
`force_custom_plan` protection; `build_worker_connections` is the role-aware path that does both.

One topology forces them to `0` regardless: behind a transaction-mode pooler
(`TASKQ_PG_IS_POOLED=true`; PgBouncer `pool_mode=transaction` and friends remap server connections
between statements, so a cached prepared statement's Parse and Bind can land on different server
connections and fail with SQLSTATE `26000`). TaskQ then forces `statement_cache_size=0` and
`max_cached_statement_lifetime=0` on every pooler-facing pool it builds, overriding these two
knobs, and treats the pooler-remap statement errors as transient. A genuinely split-DSN topology
keeps the cache on the direct roles (`TASKQ_PG_DSN_DIRECT` names a different, non-pooler endpoint);
a PgBouncer >= 1.21 configured with `max_prepared_statements > 0` can keep caching on the pooled
roles too, via `TASKQ_PG_POOLER_PREPARED_STATEMENTS=true`.

**Hot-table storage and autovacuum tuning ships as a migration.**
`01.00.44_01_pre_pg18_storage_tuning.sql` sets per-table reloptions on the five
high-churn in-place tables (`jobs`, `rate_limit_buckets`, `reservation_slots`,
`wf_step_ledger`, `wf_signals`): `fillfactor` 80 on `jobs`, 70 on
`rate_limit_buckets`/`reservation_slots`, 85 on
`wf_step_ledger`/`wf_signals`, and vacuum arms of 1-2%
with an explicit row threshold and a bounded
`autovacuum_vacuum_max_threshold` (200k on `jobs`, where a whole-table scale factor would never
fire on a queue that grows faster than it is vacuumed).
`01.00.44_04_pre_pg18_event_storage_tuning.sql` sets the append-only
`job_events` table's INSERT-driven vacuum arm; it is a separate file because,
when `job_events` is a TimescaleDB hypertable, the setting propagates to
every chunk and that walk must not hold the other tables' locks.
`01.00.44_05`/`_06` apply the same vocabulary to the remaining hot and archive
tables (`wf_node_progress`, `wf_emit_capacity`, `wf_outbox`, `wf_edge`,
`wf_join_fire`, `wf_node_stream`, `wf_step_cache`, `job_attempts`,
`rate_limit_window_entries`, `jobs_archive`, `job_attempts_archive`), the
archive arm hypertable-isolated and guarded. The round's
`01.00.44_07`..`_09` files move the large columns (payloads, results,
tracebacks, signal/outbox documents) to LZ4 TOAST compression: values written
from then on use lz4, existing rows convert as they are rewritten, and on a
server built without LZ4 the files apply nothing.
An adopter gets that tuning from
`taskq migrate up`; there is nothing to copy, and hand-written `ALTER TABLE ... SET (...)` values
override it. If you re-tune for your own churn, read the migration's per-table reasoning first and
keep the bounded `autovacuum_vacuum_max_threshold`: the scale factor alone leaves a large table
vacuumed too rarely.

**Adding a `NOT NULL` column to a live hot table: two statements, no rewrite.** PostgreSQL 18
separates "enforce this from now on" from "prove the existing rows already satisfy it", which is
exactly what a table under write pressure needs. The syntax is a **constraint**, not a column
alteration — `ALTER COLUMN ... SET NOT NULL NOT VALID` is a syntax error on every release:

```sql
-- 1. AFTER the backfill, record the constraint without scanning existing rows. New inserts
--    and updates carrying NULL are rejected immediately; the brief lock is catalogue-only
--    (measured: AccessExclusiveLock).
ALTER TABLE taskq.jobs
  ADD CONSTRAINT jobs_tenant_id_nn NOT NULL tenant_id NOT VALID;

-- 2. Prove the existing rows. This scan does NOT block reads or writes (measured:
--    ShareUpdateExclusiveLock — it conflicts with VACUUM and other maintenance DDL, not DML).
ALTER TABLE taskq.jobs VALIDATE CONSTRAINT jobs_tenant_id_nn;
```

Order it around the backfill: deploy writers that populate the column, add the column
(metadata-only, no rewrite without a `DEFAULT`), backfill in bounded batches **while it is still
nullable**, then add and validate the constraint. Do not add the constraint before the backfill:
`NOT VALID` skips the initial validation scan but still enforces on every later insert and update,
so even an ordinary status transition on an existing NULL row fails (observed on live
PostgreSQL 18). A plain `ALTER COLUMN ... SET NOT NULL` instead takes
`AccessExclusiveLock` and scans the whole table under it — on a 10M-row `jobs` that is a write
outage for as long as the scan takes.

On a TimescaleDB hypertable the same two statements run against the parent and TimescaleDB
propagates them: measured on `timescale/timescaledb:2.32.1-pg18`, the `NOT VALID` constraint lands
on every existing chunk (`convalidated = false` per chunk), `VALIDATE CONSTRAINT` on the parent
validates the parent and all of its chunks, and a chunk created afterwards inherits the validated
constraint. Plan the validation for a low-churn window anyway: it walks every chunk's rows.

The verification is one row in `pg_constraint` — `convalidated = true` for the constraint on both
the table and (on a hypertable) each chunk. `taskq doctor`'s hot-table health line is the
independent signal that the table tolerated all of this: a new-page-update ratio that jumps after
the change says the added column's writes no longer fit the fillfactor you tuned for.

The *insert* scale factor is what matters for an append-only table: dead-tuple thresholds alone
may never fire autovacuum (which also refreshes the statistics the planner needs), so
`job_events` keeps its shipped `autovacuum_vacuum_insert_scale_factor`.

**`fillfactor` (70-90): consider, don't copy.** Job rows are written once, then updated in place
through their status transitions; a lowered `fillfactor` keeps those updates HOT (same page, no
index churn). Try 80-90 on `jobs` only if profiling shows HOT-chain fragmentation; changing it
rewrites the table (`VACUUM FULL` / `pg_repack`), so measure before and after.

**`io_method = worker`, never `io_uring` as a fleet default.** PostgreSQL 18 added the
`io_method` server setting, which selects how backends perform I/O (`sync`, `worker`, or
`io_uring`). Leave it at the default `worker`: `io_uring` is not offered on Azure Flexible
Server or AWS RDS, and Docker's default seccomp profile blocks the syscalls it needs, so a
cluster tuned for it on bare metal then fails to start on the platform you actually deploy to.
`worker` is what `docker-compose.yml` and every CI container run, and nothing in TaskQ needs
anything else. If a host genuinely exposes `io_uring` and you have measured a win there, opt in
per-deployment — do not make it the setting new clusters inherit.

---

## 5. Fan-out at scale: chunks, cursors, idempotency

### The antipattern: one giant job

A "sync everything" job that runs for five hours:

- occupies a concurrency slot for the whole run and **bottlenecks every pipeline behind it**:
  nothing downstream proceeds until *all* the work succeeds;
- gets killed by `start_to_close` if you set one (and if you didn't, a hang holds the slot
  forever), then **retried into the same death** until `max_attempts` or `schedule_to_close`
  gives up;
- makes a resync repeat the entire five hours; the processing never proceeds.

Batch-shaped work must be **chunked**. Three supported shapes:

For recurring passes over a population — the cron-triggered sweep — [sweeps.md](sweeps.md) develops
Pattern A into a full prescription: why the cron period must not become the throughput ceiling, the
keyset-vs-`OFFSET` drift mechanism, the cursor-column rule, and the root/successor/per-item
idempotency split that keeps a self-enqueuing chain alive.

### Pattern A: cursor chain (recommended default)

Process one page per job; each job enqueues the next page. Progress is durable, per-chunk
retries are cheap, downstream consumers start as soon as the *first* chunk lands, and the queue
drain rate is bounded by your concurrency/rate-limit settings instead of one job's runtime.

```python
from datetime import timedelta

from pydantic import BaseModel

from taskq import JobContext, actor


class RowPayload(BaseModel):
    run_id: str
    row: dict  # whatever `fetch_page` returns per row


class SyncPagePayload(BaseModel):
    run_id: str
    cursor: int  # your own pagination cursor; TaskQ has none to pass for you


async def fetch_page(cursor: int, limit: int) -> tuple[list[dict], int | None]: ...


@actor(start_to_close=timedelta(minutes=10))
async def sync_page(payload: SyncPagePayload, ctx: JobContext[SyncPagePayload]) -> None:
    rows, next_cursor = await fetch_page(payload.cursor, limit=500)
    for row in rows:
        await ctx.jobs.enqueue(
            process_row,
            RowPayload(run_id=payload.run_id, row=row),
            # Stable per-row key: without this a parent retry re-enqueues every
            # child (autonomous sub-enqueues commit immediately and do not roll
            # back with the parent).
            idempotency_key=f"row:{payload.run_id}:{row['id']}",
        )
    if next_cursor is not None:
        # Stable key: re-enqueueing this page after any failure dedups instead of duplicating.
        await ctx.jobs.enqueue(
            sync_page,
            SyncPagePayload(run_id=payload.run_id, cursor=next_cursor),
            idempotency_key=f"sync:{payload.run_id}:{next_cursor}",
        )
```

Why the pieces matter:

- **The cursor lives in the payload.** TaskQ's `cursor` type is keyset pagination for *read APIs*
  (`client.list(...)`); there is no built-in job-continuation cursor. Your cursor is your data.
- **The idempotency keys make re-dispatch safe.** Both the per-row enqueues and the
  successor page carry stable keys. If the parent is retried after enqueuing children,
  the duplicates are dropped and the existing jobs returned (`was_existing=True`); the
  chain cannot fork and rows are not processed twice.
- **Transactional vs autonomous sub-enqueue: know which one you are on.** Two modes, decided by
  your DI setup, not by the call:
    - *Autonomous* (the default worker): no LOOP-scope `asyncpg.Connection` is registered, so
      `ctx.jobs.enqueue` commits each child **immediately** through the worker pool. A parent
      failure does **not** roll back its children; the startup log warns
      `sub_enqueue_autonomous_fallback`. The idempotency keys are your correctness backstop (a
      re-run parent re-enqueues the same children, which dedup). Registering an `asyncpg.Pool`
      at `Scope.LOOP` does **not** leave this mode: the transactional path keys on
      `Connection`, so a Pool-only registration silently keeps autonomous commit in force.
    - *Transactional*: register a LOOP-scope `asyncpg.Connection` and children join the parent's
      transaction (rollback on failure). At `max_concurrency > 1` the worker opens a per-slot
      transaction pool: each job transacts on its own connection, and the actor receives that
      same slot connection by injection, so the actor's own writes join the transaction too,
      making transactional consume and throughput compatible at any concurrency. Keep the
      chaining actor on a dedicated `TASKQ_MAX_CONCURRENCY=1` worker only when the registered
      LOOP-scope connection carries session state (`SET ROLE`, `search_path`, an RLS-driving
      GUC) that the transactional writes must inherit (on the per-slot path the actor's writes
      run on fresh slot connections that never carried that session state), or to keep the
      connection budget minimal (no `max_concurrency + 1` slot pool).
- For a *self*-continuing poll loop (same job comes back), `raise Snooze(delay)` instead of
  enqueueing a successor; see [§7](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after).

### Pattern B: fan-out batch + finalizer

Enqueue up to 1,000 children in one `enqueue_batch(...)` call (or stream chunks of 1,000) and
gate completion with a finalizer that snoozes until all children are terminal. From inside an
actor, pass an explicit `batch_id` and enqueue the finalizer as its own job:

```python no-exec — not executed: fragment, names bound by an earlier fence
from uuid import NAMESPACE_URL, uuid5

from taskq.batch import EnqueueItem


items = [
    EnqueueItem(actor_ref=process_chunk, payload=p, idempotency_key=f"chunk:{run_id}:{i}")
    for i, p in enumerate(chunks)
]
# Deterministic id: a parent retry must reuse the same batch id. `new_uuid()`
# (UUIDv7) mints a fresh id per attempt, so deduped children keep attempt one's
# batch id while the finalizer points at an empty batch id, and
# `wait_for_batch` then returns `is_complete=True` on the wrong id. `uuid5`
# keeps the id stable across attempts; the finalizer's own idempotency key
# dedups the second enqueue (`was_existing=True`).
batch_id = uuid5(NAMESPACE_URL, f"taskq-batch:{run_id}")
await ctx.jobs.enqueue_batch(items, batch_id=batch_id)
await ctx.jobs.enqueue(
    finalize_run,
    FinalizePayload(batch_id=batch_id, expected=len(items)),
    idempotency_key=f"finalize:{run_id}",
)
```

!!! note "Always UUIDv7, never `uuid4()`, except retry-safe in-actor batch ids"
    TaskQ generates every internal id (jobs, workers, batches) as UUIDv7, time-ordered, so
    B-tree index inserts stay local and ids sort by creation time. Use `new_uuid` (exported from
    `taskq`) for any id you choose yourself, such as an explicit `batch_id`; **unless** the
    batch is enqueued from inside an actor that may retry, in which case derive the id
    deterministically from the run (e.g. `uuid5`) as above so every attempt reuses it.

The in-actor `ctx.jobs.enqueue_batch` accepts the same `failure_policy=` / `finalizer=`
parameters as the client's, and those managed-batch arms write the batch row, its members, and
the finalizer as one all-or-nothing unit through `Backend.enqueue_batch_atomic`. Any existing
batch row for the id raises `BatchIdExistsError`: the managed call is not retry-idempotent. An
autonomous attempt may already have committed, and a transactional `Snooze` / `RetryAfter`
deliberately replays the batch after rolling back the actor savepoint, so a later parent attempt
must not blindly re-enqueue the same managed batch id. Enqueueing the finalizer separately as
above stays the retry-tolerant shape for the plain arm: the deterministic
id plus the per-item idempotency keys let a retried parent dedupe into the same batch, and the
finalizer's own idempotency key dedups its second enqueue (`was_existing=True`). The finalizer's
`wait_for_batch(db, batch_id)` raises `Snooze` on a
10 s interval until the batch completes, then runs once. Worked example:
`examples/actors/batch.py` and
[jobs-clients.md: Batch finalizer](jobs-clients.md#batch-finalizer).

!!! warning "Size the finalizer's budget generously"
    A snooze whose `now + delay` would land past `schedule_to_close` fails the job with
    `DeadlineExceeded` instead of rescheduling. A finalizer that snoozes for hours needs either
    no deadline or (on a `kind="indefinite"` actor; `time_budget` is inert on any other kind)
    a `retry.time_budget` that comfortably exceeds the expected batch duration (plus retries).
    Note a default-kind (`transient`) finalizer that snoozes has neither a deadline nor an
    attempt ceiling (a snooze refunds the attempt instead of consuming it), so make it
    `indefinite` with a budget if you want it bounded.

### Pattern C: app-level run accounting + finalize sweep

When completion spans *generations* of jobs (a chunk enqueues chunks), a single `batch_id` cannot
cover the chain. Keep a durable counter on your own run/entity rows: increment at enqueue
(**gated on `was_existing`**; deduplicated enqueues must not double-count), decrement when a
job lands terminal (in the actor, or via `on_retry_exhausted`), and run a periodic sweep cron
that force-closes runs whose counter has been nonzero too long. This also catches wedged runs
that a pure finalizer would wait on forever.

### Choosing the enqueue API

| API | Size | Idempotency | Notes |
|---|---|---|---|
| `enqueue_batch` | ≤ 1,000 | per-item keys honored; same-actor collisions return existing jobs, a collision with another actor's job refuses the whole batch (`IdempotencyKeyActorMismatchError`) | single transaction; `max_pending` enforced per actor; over-cap actors' items refused (typed `BatchMaxPendingExceededError` naming the actor + item indices), everyone else's admitted |
| `enqueue_batch_streaming` | unbounded (chunks of ≤ 1,000) | per-item keys honored | generator input; `max_pending` enforced per chunk with the same per-actor partition; with no caller connection each chunk is its own committed transaction; a failure leaves the committed prefix durable (retry via idempotency keys or the error's refused indices) |
| `enqueue_batch_fast` | ≤ 50,000 | **none**: any duplicate key aborts the whole COPY with `DuplicateIdempotencyKeyError` (`IdempotencyKeyActorMismatchError` when the holder is another actor's) | bulk-import semantics; returns a count only; `max_pending` enforced per actor (same partition; COPY stays all-or-nothing on constraint violations) |

See [jobs-clients.md](jobs-clients.md) for the full tradeoff table.

### Choosing a dedup mechanism

| Mechanism | Semantics | Use when |
|---|---|---|
| `idempotency_key` (+ `idempotency_scope`) | **Exact.** DB unique index; duplicates return the existing job, no error | re-enqueue after failure/crash; exactly-once *scheduling* |
| `unique_for` + `identity_key` | **Windowed, single-flight.** A transaction-scoped advisory lock serializes the preflight-then-insert per identity on pool and bare-caller connections alike, so concurrent enqueues dedupe against the winner's row | suppressing duplicate *triggers* inside a freshness window |
| `singleton=True` | One active job per actor | "never two of me at once" (mind the cron interaction below) |

**Idempotency-key discipline**: every rule below was learned from a production incident:

- **There is no TTL.** A key dedups against any row that still exists; the horizon is retention:
  **30 d for `succeeded` rows, 90 d for `failed` rows** by default. Need a time window? Encode it
  in the scope: `idempotency_scope=f"daily-sync:{date}"`.
- **Keys are status-blind.** A terminal-`failed` job's key absorbs every re-post onto the dead
  job: your post-fix rerun of a failed batch will silently no-op. Encode an attempt or window
  axis (`key=f"...:{attempt}"`, or bump a version in the key when the entity's state changes).
- **Keys must encode every distinguishing payload dimension.** TaskQ cannot see payload contents:
  a key that carries only one dimension of a composite identity collapses two *different* work
  items onto one job, and the second item's work silently never runs: work *loss*, not
  duplication.
- **No stable key on a self-continuation successor.** A continuation job carrying the same key as
  its (now-`succeeded`) predecessor collides with it and is silently dropped. Successors of the
  same actor need either a fresh key dimension (the next cursor) or no key.
- **Namespace client-supplied keys.** A raw user-supplied string as the whole key lets one caller
  squat another caller's dedup slot; mix the caller identity into the key.
- **Length cap: 1024 bytes** (`TASKQ_IDEMPOTENCY_KEY_MAX_BYTES`); oversize keys raise at enqueue.
  Hash over-cap values (keep legible keys below the cap).
- `unique_for` without `identity_key` at enqueue is a **silent no-op** (logged warning).
- `unique_for` on a thin root does not single-flight its fan-out: a root that finishes in seconds
  frees the window while its child chain still runs; a cron cadence faster than the chain will
  overlap runs. Single-flight the *work*, not the root (a running-run guard in your own state, or
  a strict reservation).
- `metadata.batch_id` is library-reserved and stripped from caller-supplied metadata; a
  caller-supplied `metadata.singleton=True` on an ordinary actor is **not** stripped: it
  survives onto the row and triggers real single-flight behaviour (enqueue preflight and the
  `jobs_singleton_uniq` index key on it).
- `metadata.root_job_id` is library-reserved and stripped from caller-supplied metadata: the
  library stamps a child's tree root itself, so a caller cannot plant a job in someone else's
  fan-out tree.
- For fleet-wide completion *reactions* (rather than a finalizer), the durable-cursor pattern
  `TaskQ.watch_reclaims()` is documented in
  [architecture.md: which component drives each transition](../architecture.md#which-component-drives-each-transition).

**`tags`** are the group-operation tool: `enqueue(..., tags=[f"run-{run_id}"])` then
`JobFilter(tags=(...))` for status polling and bulk `cancel_where`. Tags must match
`\A\w(?:[\w\-:]*\w)?\Z` (interior colons are allowed for namespaced tags like
`tenant:acme`), and invalid tags raise at enqueue, so a bad tag factory fails
every trigger, not just one.

### Cron and scheduled workloads

- **`scheduled_at` is timezone-aware only** (naive datetimes raise), and promotion runs on the
  leader's ~1 s tick; that's your timing precision.
- **A cron fire inherits the actor's full enqueue contract.** The stored `actor_config` row is
  authoritative for the queue, `max_attempts`, retry kind and curve, the stored `max_pending`
  cap, and `result_ttl`; the declaration supplies `priority`, `start_to_close`, the
  `kind="indefinite"` budget's `schedule_to_close_interval`, and the `singleton` flag — the same
  values a client enqueue stamps, DST `allof` twins included. Admin "run now" builds its fire
  from the same projection when the admin process is wired with the actor registry
  (`create_router(actor_fire_policies=...)`); a backend-enabled router without the registry
  inherits the stored row only, including the standalone `taskq ui serve` process once admin
  actions are enabled. See [cron.md](cron.md#singleton-and-max_pending-interaction) and
  [admin-ui.md](admin-ui.md).
- **Cron fires on schedule regardless of the previous fire.** A cron actor slower than its
  cadence piles up overlapping runs. Overlap suppression options:
    - `singleton=True` on the actor: a fire landing while the previous fire is still
      active is **suppressed, not failed**: no `consecutive_failures` strike, no
      auto-disable. Safe for actors that routinely outrun their cadence.
    - `identity_key` on the schedule + `unique_for` on the actor: this pairs the schedule's
      identity with the actor's dedup window, but the window's preflight is a **single-enqueue**
      mechanism — an on-demand `enqueue(..., identity_key=...)` inside the window returns the
      recent fire's job (`was_existing=True`, no duplicate work), while the tick itself is a bulk
      dispatch and does not run the `unique_for` preflight, so consecutive cron fires are never
      deduped by it and this is **not** an overlap suppression. Size the window to cover the
      cadence for the on-demand direction to be useful, and note it single-flights the *root*
      only (see the dedup rule above).
    - An app-level running-run guard is the option that survives a chain whose
      runs outlast every suppression window: it checks the previous run's live
      state (the run key or a ledger row), not the fire timing.
- **Misses past the catch-up window are dropped, and counted.** A fire overdue by more than
  `TASKQ_CRON_CATCH_UP_WINDOW` is skipped: the recompute lands `next_fire_at` in the future and
  the dropped occurrences are never replayed. The drop is instrumented, not silent —
  `taskq.cron.skipped_slots` (per actor, in fire units), the skip depth on
  `taskq.cron.slots_behind`, and `skipped_slots` on both the `cron missed slots skipped` warning
  and the `cron fired` line. A sustained skip rate is the runaway fan-out (jobs clearing slower
  than the cron period): the `TaskQCronSkippedSlots` alert pages on it, and the fires-vs-clearance
  SQL in `taskq.insights` (`src/taskq/insights.py`) names the schedule.
- **Decorator registration is create-only by default (`definition_owner="operator"`).**
  `cron(...)` creates the schedule row on first sight and never updates an existing row unless
  the declaration opts into `definition_owner="code"` (which converges definition columns on
  worker boot while preserving `enabled`, `disabled_by`, and failure counters). A *removed*
  decorator never deletes an existing row. Manage live schedules with `client.update_schedule`
  (including `timezone` and `dst_strategy`), `client.converge_schedule`,
  `client.disable_schedules_for_actors`, `client.recover_auto_disabled_schedules`,
  `client.delete_schedule`, or the explicit post-rollout
  `client.prune_orphan_schedules(...)` for rows your code no longer declares.
- **Disabled schedules stay off until re-enabled**: alert on `taskq.cron.failure_disabled_schedules`
  (failure-count auto-disables, driving `TaskQCronScheduleDisabled`), monitor
  `taskq.cron.disabled_schedules` for total disabled fleet inventory (failure auto-disables,
  bulk lane teardowns, operator pauses, and disabled-at-birth rows — both sampled on the
  leader's periodic metrics cadence and immediately on auto-disabling ticks, absent when not
  leading), and watch the `cron schedule auto-disabled` log line (`kind="cron_fire"`;
  `cron.auto_disabled` is only an OTel span event, not a log event); a silently-disabled
  schedule is an outage with one log line.
- Give cron actors a `start_to_close`: an unbounded cron actor that hangs holds its queue.
  Cron fires carry the declared per-actor value (and an `indefinite` budget's
  `schedule_to_close_interval`) onto every fired row, twins included; the fleet-wide
  `TASKQ_DEFAULT_START_TO_CLOSE` remains the net for actors that declare none.

### The recurring run's display identity (a recipe)

TaskQ's operator identity surface is job id / actor / tags / idempotency
key / metadata — there is no per-run grouping object. A recurring run
whose ticks you want to see AS ONE RUN (filter, cancel, audit) stamps
the identity onto every tick by convention:

- **a run tag on every tick** — one tag naming the run namespace
  (`run:gaugefleet-nightly`), so the admin UI's tag filter and
  `cancel_where(tags=…)` address the whole run;
- **a per-tick tag for the cycle** (`cycle:2026-10-11T03`), so the
  ticks group by cycle inside the run;
- **the run namespace in the idempotency key's dimension** (the
  fresh-key-dimension rule, §5's dedup table) — a re-issued run gets a
  new key dimension instead of deduping silently against the previous
  run's `succeeded` rows.

With those three, the operator's run view is the admin UI's tag
filters plus `cancel_where` — no per-run state to store, and the
`taskq job show` tags line reads it back per tick.

---

## 6. Classifying failures: terminal, retryable, transient

TaskQ has **no exception subclass that marks "permanent"**. You classify by configuration, in
this order (first match wins):

1. `non_retryable_exceptions=(MyError,)` on the actor: isinstance match, subclasses included.
2. `BUILTIN_NON_RETRYABLE_EXCEPTIONS`, always terminal and never offered to the hook:
   `PayloadValidationError`, pydantic `ValidationError`, `ResultTooLarge`, `UnencodableValue`,
   `IsolatedPayloadTooLargeError`, `IsolatedResultValidationError`, and `RateLimitCostError`
   (with its `RateLimitCostExceededError` subclass). A re-run reproduces every one of them.
3. Per-instance refinement: a `retry_classifier` hook returning
   `RetryOverride(kind=..., delay=...)`. It runs **before** the declared policy, and its `kind`
   (when set) governs; steps 1 and 2 short-circuit it.
4. The actor's `RetryPolicy.kind`, for whatever the override left alone: `non_retryable` → fail;
   `transient` → retry while `attempt < max_attempts`; `indefinite` → retry until
   `schedule_to_close`.

Doctrine: put each failure class where it belongs:

| Failure class | Classification | Why |
|---|---|---|
| Malformed payload, schema violations, bad arguments | terminal (`PayloadValidationError` is auto-terminal) | deterministic: retries reproduce it |
| Auth failures, permission denied, "unknown resource" for the **job's whole subject** | terminal via `non_retryable_exceptions` or classifier `kind="non_retryable"` | the condition will not heal |
| **Per-item** faults inside a fan-out (one deleted file in a 500-item page) | per-item fault, skip and continue, **not** a job failure | one unreadable item must never fail the whole page/run; record it and move on. [`ctx.for_each()`](actors.md#per-item-fault-isolation-ctxfor_each) is the primitive |
| **Run-level** faults inside a fan-out (auth failure, upstream outage across a page) | re-raise out of the pass via `ctx.for_each(..., abort_on=...)` | stop iterating immediately and let the actor's retry policy or classifier fail or retry the whole job rather than collecting every remaining item as a per-item failure |
| Downstream 429 / `Retry-After` | transient with **the server's delay**: [`RetryAfter`](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after) or classifier `RetryOverride(delay=...)` | retrying *now* makes it worse; retrying *then* succeeds |
| 5xx, timeouts, connection resets | `transient` with bounded `max_attempts` | healable, but bound the budget |
| "Down until Tuesday" (maintenance window) | `Snooze` (no budget consumed) or `kind="indefinite"` + `time_budget` | known-duration waits should not burn attempts |

**Size the retry window to span a routine provider blip.** `RetryPolicy(max_attempts=4,
base=timedelta(seconds=10))` covers only ~70 s of cumulative delay (10 + 20 + 40 jitter-free); an ordinary object-store 5xx
blip outlasts that, exhaustion is terminal, and (if your `on_retry_exhausted` marks entities
dead) the entity silently disappears from downstream surfaces. For network-bound actors, prefer
fewer attempts with a longer `base` over many fast ones.

**Multiplicative jitter does not decorrelate a synchronized cohort.** The default ±20% around a
5 s base re-clusters a fleet that failed together into a ~2 s window at T+5s; at large fan-out
that is a synchronized retry wave. Disperse cohorts with a longer `base` and higher `jitter`, or
shed load with `max_pending` before the wave forms.

!!! warning "Never catch a failure and return a result"
    An actor that catches the provider's 429/5xx and returns `(ok=False, retryable=True)` has
    **succeeded** as far as TaskQ is concerned: the job is `succeeded`, the retry policy, the
    classifier, the advertised `Retry-After`, and `on_retry_exhausted` never engage. Raise, or
    translate to your typed retryable exception and raise that.

There is no separate **`poison` job status**. A job whose budget is exhausted lands in terminal
`failed` with
`error_class` `MaxAttemptsExceeded` / `DeadlineExceeded` / your exception's class, and stays
queryable in `jobs` (then `jobs_archive`) until retention prunes it.

**Exhaustion is captured, not dropped.** TaskQ keeps a formal dead-letter queue: every transition
into terminal `failed` or `crashed` — except a workflow run's `__flow__` root — opens an episode in
`{schema}.dead_letter_entries` stamped with the source job's id and attempt, its actor and queue,
the error class, and a structural `dlq_reason` evaluated top-down: `poison` (a corrupt,
unvalidatable, oversized or unencodable payload or result), `deadline_exceeded`, `crashed`,
`non_retryable`, `retries_exhausted`, `failed`. The episode is a *reference*: the payload,
traceback and result stay in the job row, so there is one source of truth for job data. An operator redrive or discard, or a retry of the source
row, closes it; a source that leaves `failed`/`crashed` closes its episode automatically as
`source_reopened`, so the queue and the row can never disagree.

Work it with `taskq dlq list` / `show` / `redrive` / `discard`
([cli.md: `taskq dlq`](cli.md#taskq-dlq)), the [`/dead-letters` Admin UI pages](admin-ui.md#dead-letter-routes),
or the [`JobsClient` / `TaskQ` dead-letter methods](jobs-clients.md#dead-letters):

```shell
taskq dlq list --reason retries_exhausted --limit 50
taskq dlq redrive <dead_letter_id> --max-attempts 5 --time-budget 2h
taskq dlq discard <dead_letter_id> --reason-text "provider contract retired"
```

A redrive queues a **fresh clone** of the source job (payload, tags and retry settings copied;
attempt `0`; a new id) and leaves the source terminal. **The clone is the re-run:** while the
episode is `redriven`, retrying the source is refused — `TaskQ.retry_job` returns `False`,
`POST /admin/jobs/{id}/retry` answers `409`, and `taskq job retry` exits non-zero, all leaving the
source terminal — so the same work cannot be pending twice. The clone is an ordinary job; if it
fails, its own episode opens and retrying it succeeds normally. A refusal that leaves an existing
source's episode open does not itself engage the redriven-source guard. `not_open` after an
earlier successful redrive is different: that `redriven` episode still refuses the source. A
redrive refuses rather than guesses where another
owner holds the verb: a workflow-owned node is retried with `taskq flows retry <flow_id>
<step_key>`, a batch member by re-enqueuing its batch, an `indefinite` row whose deadline has
elapsed only with an explicit time budget, and an active singleton by waiting for it to finish. The
clone needs the source row, read from `jobs` with `jobs_archive` as the fallback: when the source
has been purged from both tiers the episode fails closed as `source_unavailable` — nothing re-runs,
and the episode is closed by discarding it with a recorded reason. Closed episodes are pruned by
the leader after `TASKQ_DLQ_CLOSED_RETENTION_PERIOD` (default 90 days), with two exceptions that
outlive the window: an open episode is never age-deleted, and a `redriven` episode is retained for
as long as its source job is still in hot `jobs` because it is the record that makes the source's
retry refusal hold — it is deleted on a later sweep once the source is archived or deleted
([maintenance-sweeps.md](maintenance-sweeps.md#1-what-the-sweeps-are) has the full rule).

`on_retry_exhausted` (per actor) and the `ErrorReporter` (per worker, e.g. Sentry forwarding) remain
the hooks for external alerting and fan-out: the queue is where failed work waits for a decision,
the hooks are where the rest of your system hears about it. Note: `on_retry_exhausted` receives a
bare `JobRow` with no DI scope: hooks must build their own connections and cannot inject. See
[retries.md: `on_retry_exhausted`](retries.md#8-on_retry_exhausted-hook) and
[observability.md: Error reporting](observability.md#9-error-reporting-errorreporter-protocol).

Two more states worth naming because they mean *infrastructure*, not your code:

- **`crashed`**: the worker died (or lost its heartbeat) mid-attempt with the retry budget
  exhausted. Crash labels are `WorkerCrashed` (assumed gone) and `HeartbeatLost` (alive but
  partitioned).
- **`abandoned`**: only ever produced by *cancellation* escalation: a force-cancel whose cleanup
  did not finish within the grace periods after an operator's cancel request. A timeout or
  exception never produces `abandoned`, and **shutdown never produces it either**: a deploy
  releases (interrupts) the job back to the fleet instead, the spent attempt standing.

!!! note "Infra failures during the terminal write: confirmed recovery vs. lease reclaim"
    If Postgres itself errors while recording the outcome, the write is retried for about a
    second (waits of 50, 200 and 800 ms, four attempts, within a 5 s wall-time budget). That
    ends in one of two ways:

    - **Confirmed recovery (`terminal-write-ack-lost-recovered`)**: an earlier attempt
      committed on Postgres, only its acknowledgement was lost, and the worker's read-back
      verified the committed row (either after a retry fenced out or on the one bounded
      check after the budget ran out). The row is already in its committed terminal or
      deferred state, the worker runs its post-write hooks, state publication and metrics as
      usual, and the attempt is **not** reclaimed or re-run.
    - **Unconfirmed failure (`terminal-write-failed`, preceded by
      `terminal-write-ack-check-failed` if the final read-back itself errored or timed out)**:
      no commit was confirmed within the budget, so the worker disowns the job rather than
      misclassifying an infrastructure blip as your actor's failure. If no attempt committed,
      the row stays `running` until lease expiry reclaims it (~90 s worst case with
      defaults), and **the reclaim re-runs the attempt**: the actor's work finished but its
      outcome was never recorded, so this is the at-least-once delivery case that does not
      involve a worker crash. Actors whose side effects are not naturally idempotent should
      guard them with `idempotency_key` / `unique_for` on the jobs they enqueue and
      idempotent writes of their own ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)).

!!! warning "A routine SIGTERM drain sets the same cancel event an operator cancel does"
    `ctx.cancel_event` / `ctx.should_abort()` fire during *every* rolling deploy's drain phase.
    What the row records is the actor's own outcome: if your actor treats "cancelled" as "close
    the run as cancelled and return", the job records **`succeeded`** (it returned normally), no
    retry runs, and successor enqueues never happen; a chain whose actor returns early on cancel
    dies on every deploy. Read `ctx.cancel_origin` to tell the deploy apart from the operator:
    on `SHUTDOWN` the attempt is released and re-run by the fleet with the
    interrupted attempt spent, so checkpoint via progress state and
    re-raise; on `OPERATOR` the job terminalises, so the
    partial result you return is the one kept. See
    [cancellation.md: Shutdown is not an operator cancel](cancellation.md#shutdown-is-not-an-operator-cancel-ctxcancel_origin).

---

## 7. Waiting politely: rate limits, `Snooze`, `RetryAfter`, `Retry-After`

### Rate-limit denial is a snooze, not a failure

When an actor's rate limit or reservation denies admission, the actor body **never runs**: the
job is rescheduled at `now + retry_after` (computed by the limiter store in the DB/Redis clock
domain), the slot is freed, and **no retry budget is consumed**. A denial is admission control
with HTTP-429 semantics ("come back later", indefinitely retryable), not an execution, so it
writes no `job_attempts` and no `job_events` row: per-denial rows grow without bound under
sustained contention, so contention is carried by the aggregated `rate_limit_blocked_count` on
the job row (`snooze_count` for an actor-requested deferral), while `metadata.awaiting` names
the bucket being waited on. A denied job waits in Postgres; this is not busy-spinning in the
worker.

A denial never terminally fails a job either: the job reschedules until capacity frees, and its
only terminal exit is its own `schedule_to_close` deadline, reached through the ordinary
deadline path. To find jobs starving for admission rather than progressing, sort by
`rate_limit_blocked_count`.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.ratelimit import SlidingWindow, TokenBucket, registry

# Downstream allows 50 req/s fleet-wide (`capacity` is the burst allowance,
# `refill_per_second` is the sustained rate):
registry.register(
    TokenBucket(name="partner_api", capacity=50, refill_per_second=50.0, backend="redis")
)


@actor(rate_limits=["partner_api"])
async def call_partner(payload: Payload) -> Result: ...
```

Per-tenant / per-entity quotas use keyed refs; the bucket name is derived per payload key:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.ratelimit import KeyedRateLimitRef


@actor(
    rate_limits=[
        KeyedRateLimitRef.typed(
            Payload,
            base_name="partner_per_tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10,
            refill_per_second=0.5,
            backend="redis",
        ),
    ]
)
async def call_partner_per_tenant(payload: Payload) -> Result: ...
```

**Scope matching:** `rate_limits` is per *actor*. A quota shared across *several* actors (one
provider, many callers) needs a single shared bucket referenced by all of them; the limit
registry is global, so register the bucket once and list it on every actor that spends it. This
is separate from your HTTP-gateway rate limiting (429s at the edge); TaskQ limits govern
*background* consumption.

Backends: `redis` (default for `TokenBucket`/`SlidingWindow`; requires `TASKQ_REDIS_URL`; the
worker **fails fast at startup** if a Redis-backed limiter is served without Redis), `postgres`
(needs only the standard TaskQ schema), or `memory` (per-process, tests only). On Redis
connection errors the limiter falls back to the PG implementation by default
(`TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED`). Full reference:
[rate-limiting.md](rate-limiting.md).

### A saturated reservation does not tax its neighbours

Dispatch is reservation-aware at claim time. The claim statement reads live slot occupancy in
`reservation_slots` (which actors' running jobs currently hold live slots, and how many slots in
those buckets remain acquirable) and folds it into per-actor admission: an actor whose held bucket
is **full** is admitted nothing that round, and a partially free held bucket admits at most its
free count (times the dispatch oversample). Without this gate, a saturated actor's pending jobs
were claimed into the worker's shared `TASKQ_MAX_CONCURRENCY` consumer pool, denied by the
post-claim acquire, and snoozed, every cycle, for as long as the backlog and the exhaustion both
lasted, each denied job occupying a consumer slot while it was denied (measured: 25-45% throughput
loss for a healthy actor sharing the worker; after the gate, none).

What you observe instead:

- The saturated actor's rows stay `pending` (never claimed), so they appear in the per-actor
  backlog series (`taskq.jobs.actor_backlog` / `taskq.jobs.oldest_pending_age_seconds`) as what
  they are: work waiting on capacity. A saturated actor is *more* visible, not less.
- When capacity frees (a holder finishes, or its lease expires: the same acquirability definition
  the acquire path uses), the gate re-opens on the next dispatch round and the actor drains. The
  gate is a damper, never a starvation mechanism: the first claim of a never-running actor is never
  gated, so capacity can always be taken.
- The post-claim acquire remains the admission authority. A claim-to-acquire race (a peer takes the
  last slot in between) degrades to one bounded denial cycle per race, with the 429 semantics above
  intact: no retry budget spent, no per-denial rows, `rate_limit_blocked_count` bumped.

Because the gate derives pressure from holder state (`reservation_slots.job_id` -> the holding
job's actor) rather than from actor declarations, it covers static reservations and the per-queue
concurrency cap (`queues.max_concurrent`) alike. On `round_robin` queues carrying
`queues.max_concurrent_per_key`, the claim statement also folds **queue-partition buckets**
(`taskq:global:partition:<queue>:<digest>`) at claim time via `partition_headroom`: because a
partition bucket's identity comes from the pending row's own `fairness_key` rather than the job
payload, the claim reads live `reservation_slots.keyed = true` holders in that namespace and
withholds saturated partitions' rows while letting healthy tenants on the same queue flow (see
[rate-limiting.md: Per-partition concurrency budget](rate-limiting.md#per-partition-concurrency-budget)).

Three boundaries to know: **user payload-derived keyed reservations are deliberately excluded**
from `reservation_holdings` (`reservation_slots.keyed = false` is a predicate of the per-actor
fold) because a user keyed bucket's concrete name is derived from the job payload in-process, so
the claim cannot know which tenant's bucket a pending row will need and folding one in would let a
single saturated tenant gate every other tenant's claims: a user keyed cap is enforced only at the
post-claim `acquire_for_actor`, which is the admission authority; a bucket shared across
*different* actors gates only the actors currently holding it (a co-declarant with nothing running
is discovered by the ordinary post-claim denial path); and token-bucket / sliding-window *rate
limits* are not read by the gate at all (their denials are discovered post-claim and snoozed at
the limiter's retry hint, the behaviour described above).

!!! warning "A drained fixed-quota bucket repolls every 5 s, forever"
    A `TokenBucket` with `refill_per_second=0` never refills and returns `retry_after=None`, so
    denials fall back to the 5 s default backoff. Without a `schedule_to_close`, such a job
    re-queues every 5 s indefinitely. Either give the bucket a refill rate, or give the actor a
    deadline (`retry.time_budget` requires `kind="indefinite"`).

!!! warning "Dev/prod Redis asymmetry"
    A common compose/dev setup sets `TASKQ_REDIS_URL` while production deliberately runs
    Postgres-only. A Redis-backed limiter added in dev then **refuses to start the production
    worker**: fail-fast at bootstrap, naming the limiters. Decide the backend per environment,
    not per habit.

### The three "come back later" signals

| Signal | Consumes budget | Reschedules at | Use for |
|---|---|---|---|
| `raise Snooze(delay)` | **No**: the claim's attempt increment is released, so `attempt` returns to what it was and `max_attempts` never moves | `now + delay` | waiting for a condition (batch completion, external state) |
| `raise RetryAfter(delay)` | **Yes** (default); bounded by `max_attempts`, terminal `MaxAttemptsExceeded` when out | `now + delay` | a retry that should wait a *known* time (429s) |
| `raise RetryAfter(delay, consume_budget=False)` | No (snooze semantics) | `now + delay` | known-delay wait that must never exhaust the budget |

A deferral on a row carrying an operator's cancel request is refused (noop) and the cancel ladder terminalises the row; a deferral whose `schedule_to_close` lapses on such a row terminalises `cancelled`, never `DeadlineExceeded`: operator intent outranks the deadline.

A classifier `RetryOverride(delay=...)` is the type-level variant: it applies to a whole
exception class and **is** clamped by `max_retry_backoff`; `RetryAfter`'s delay is *not* clamped
(only `schedule_to_close` gates it).

### Honoring `Retry-After` (and `x-retry-after`) headers

No header sniffing happens unless you compose a built-in classifier that does it. TaskQ never
imports an HTTP client, so the header can only be read duck-typed off an exception you raise:
`rate_limit_aware_classifier` (and its factory `make_rate_limit_aware_classifier`) does exactly
that for a claimed 429 signal, by default returning `RetryOverride(kind="indefinite", delay=<hint>)` with
the parsed `retry-after` / `x-retry-after` value taken as the delay (the `max_retry_backoff`
ceiling still clamps it, and the deferral floor still applies). Composing it is opt-in
(`retry_classifier=rate_limit_aware_classifier`, or after your domain-specific classifiers in
`compose_retry_classifiers(...)`); nothing registers it for you. The other supported pattern is
to read the header yourself and translate it into a control-flow signal:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import RetryAfter, RetryPolicy, actor


@actor(retry=RetryPolicy(kind="transient", max_attempts=8))
async def call_api(payload: Payload) -> Result:
    resp = await http_post(payload.url)
    if resp.status == 429:
        # Standard header (seconds) or your gateway's x-retry-after; same translation.
        wait = float(resp.headers.get("Retry-After") or resp.headers.get("x-retry-after") or 60)
        raise RetryAfter(delay=timedelta(seconds=wait))
    if resp.status in (404, 410):
        raise UnknownResource(payload.url)  # listed in non_retryable_exceptions
    return parse(resp)
```

For per-status-code policy (429 → wait the header's delay, 404 → terminal, 5xx → bounded
transient), use the `retry_classifier` example in
[retries.md §5](retries.md#5-retry_classifier-hook-per-instance-retry-overrides); it carries the
header value through `RetryOverride(delay=...)` and inherits the `max_retry_backoff` clamp, so a
malformed `Retry-After: 999999999` cannot strand the job.

### Scheduled re-enqueue as the "snooze until it can run" fallback

When the wait is longer than any job should hold a slot, don't snooze: enqueue a successor with
a `scheduled_at` (timezone-aware; promotion tick ~1 s) plus an `idempotency_key`, and return
success. The job queue is your timer, and dedup makes the pattern crash-safe.

### Deferring a queued job from outside the actor

The three signals above are the actor's own decisions about a job it is running. An operator
sometimes needs the other direction: a queued `pending` or `scheduled` job whose work should not
start yet (an upstream vendor is down, a maintenance window is closing in), where the right answer
is to move the timer forward without spending the job's retry budget.

`Backend.snooze_job` (and `AdminMutationBackend.snooze_job_with_conn`, which the admin UI's
`POST /jobs/{job_id}/snooze` uses) does exactly that. The guards matter when you call it:

- **Only a queued job.** A `running` job defers itself with `Snooze`; a terminal job has nothing
  left to schedule. Both are structured refusals, not errors.
- **Monotonic.** A `scheduled` job is only ever moved later. Asking for an instant at or before
  its current `scheduled_at` is refused as `already_deferred_later` and writes nothing, so
  repeating a deferral never pulls a job forward and never undoes a longer one standing.
- **The deadline still wins.** A delay that would land past `schedule_to_close` is refused
  (`deadline`) instead of reporting a success that the next deadline sweep undoes.
- **No budget, no counter.** Like `Snooze`, the deferral spends no attempt, and it leaves
  `snooze_count` alone: that counter is the record of the actor's own deferrals, and an operator's
  should not inflate it.

An operator deferral is audited wherever it runs through the admin surface: one `job_events`
`state_change` with `reason: "admin_snooze"` (see
[lifecycle-events.md](lifecycle-events.md#the-operator-deferrals-event-detail)) and one
`admin_audit` row with action `job.snooze`, written in the same transaction as the reschedule.

### Cancelling a whole cohort from outside the actor

`Backend.cancel_where` (and `JobsClient.cancel_where`) cancels every job matching a `JobFilter`:
`pending` and `scheduled` rows go terminal `cancelled`, and `running` rows whose cancel has not
started are asked to stop. It runs as bounded committed batches, so a mid-run failure leaves
partial progress and a re-run converges; already-cancelled rows are skipped.

On `Backend.cancel_where`, the optional keyword-only `max_affected` caps the WRITE for callers
that must not cancel more than they showed someone. `JobsClient.cancel_where` and `TaskQ.cancel_where`
remain uncapped. A capped backend call stops once that many rows have committed and reports
`BulkCancelResult.cap_reached`, which means "the cap stopped this run and more matching jobs may
remain" rather than an error. The admin UI's `POST /jobs/bulk-cancel` uses it with
`TASKQ_ADMIN_BULK_CANCEL_MAX` (default `500`, bounded `1`-`10000`), after a bounded `max + 1`
preflight through the same backend (`Backend.list_cancel_candidates`) that refuses an over-limit
target with `409` and zero writes.

Two operator checks before running one against a tenant:

- **Narrow enough to review.** Rehearse the same filter on the jobs page first; the review page's
  probe runs through the configured backend with the write's own eligibility predicate. The
  confirmation carries a digest of those reviewed job ids, and a change visible to the POST's
  fresh probe is refused with `409`. The batched write is not atomic: rows arriving after that
  probe can still be affected, but the write-side cap bounds the total.
- **Workflow rows are not in it.** Workflow graph nodes and `__flow__` roots are left alone by
  design; cancel a run with `taskq flows cancel` instead. A vanilla job carrying a coincidental
  `metadata.flow_id` is still cancelled normally.

An admin UI run leaves one `admin_audit` row with action `job.bulk_cancel` and target type
`job_set`, whose `target_id` names the applied predicates and whose detail carries the counts, the
cap and whether it was reached. Direct Backend and client calls do not write that admin audit row.
An admin run that matched nothing writes none; one that failed mid-drain records
`status="failed_unknown"` with no invented counts.

---

## 8. Observability and alerting

### Wiring an exporter

TaskQ emits via the OpenTelemetry **API** and never overrides standard OTel vars. Two
supported shapes:

- **OTLP** (collector, Jaeger, Tempo, Datadog, Sentry, PostHog): install `taskq-py[otel]`
  and set `OTEL_EXPORTER_OTLP_ENDPOINT` (`:4317` gRPC / `:4318` HTTP), `OTEL_SERVICE_NAME`,
  `OTEL_RESOURCE_ATTRIBUTES`. `taskq worker` installs the SDK providers from those variables
  at startup and logs `otel-exporter-configured traces=otlp metrics=otlp source=env`
  (the console renderer's shape; under the default `TASKQ_LOG_FORMAT=json`
  the same fields ride the `otel-exporter-configured` JSON event)
  (`opentelemetry-instrument taskq worker` is the equivalent launcher; an embedded worker
  calls `taskq.obs.configure_exporters(settings)` or initializes the SDK in-process (
  `examples/otel_setup.py`).
- **Vendor SDK in-process** (e.g. Azure Monitor / App Insights): call the vendor's
  `configure_azure_monitor(...)` **inside the worker process** before it starts; the worker
  logs `otel-exporter-preconfigured` and leaves the vendor's providers alone.

!!! warning "A vendor connection string on the container does nothing by itself"
    `APPLICATIONINSIGHTS_CONNECTION_STRING` on a worker container exports nothing unless the
    worker process itself calls the vendor's configure function; it is not one of the
    standard `OTEL_*` variables the worker wires from. The standard variables set without
    the `[otel]` extra export nothing either; the worker says so at startup
    (`otel-exporter-unavailable`, naming the extra). Verify the startup line and that
    telemetry actually arrives (one trace, one metric series) before trusting the pipeline.

Every job emits an `enqueue` PRODUCER span, a `process` CONSUMER span (linked, with
`lifecycle.*` events), and an `attempt.N` child. Prometheus scraping and vendor receivers:
[observability.md](observability.md) and
[deployment.md: Observability Setup](deployment.md#observability-setup).

### The metrics that catch the failure modes in this page

| Metric / signal | Catches |
|---|---|
| `taskq.queue.depth` (by queue; counts `pending` **and** `scheduled`) | backlog growth, starved queues, fan-out storms |
| `taskq.jobs.by_status` (by status; `pending` and `scheduled` reported separately) | which side of promotion the backlog sits on |
| `taskq.jobs.actor_backlog` (by actor **and** queue; `pending` only; exact below the sampler's 1000-row per-pair cap, reading 1000 at/above it) | the unconsumed actor: one actor's series rises while its queue-mates stay flat, invisible in any queue-summed view |
| `taskq.jobs.queue_wait_seconds` (histogram by actor and queue) | what dispatched jobs actually waited; a rising p99 with flat depth is dispatch starvation (priority/fairness, admission caps), not backlog |
| `taskq.jobs.oldest_pending_age_seconds` (by actor and queue) | the same condition as a head-of-line age growing with wall clock; the series `TaskQQueueDepthHigh` fires on |
| `taskq.jobs.oldest_due_age_seconds` | how long the oldest due `scheduled` job has waited for promotion |
| `taskq.jobs.dead_letter_depth` / `taskq.jobs.dead_letter_oldest_age_seconds` | the dead-letter triage backlog: terminal failures the fleet gave up on that no operator has redriven or discarded; a depth that stops falling while the age climbs is triage that stopped ([§6](#6-classifying-failures-terminal-retryable-transient)) |
| `taskq_maintenance_leader_sweep_last_success_seconds` (by sweep) | per-sweep stalls: a sweep that stops completing |
| `taskq_maintenance_leader_sweep_timeouts_total` (by sweep) | batches aborted by deadlines or server-side cancels, and gauge-sampler reads that did not complete; an absent or frozen gauge beside a rising rate is a dead sampler, not a resolved alert |
| `taskq_worker_loop_unexpected_errors_total` (by loop) | a long-lived loop's backstop (`UnexpectedLoopErrorGuard`) caught a non-transient error — the leader maintenance loops, the worker producer, queue-cap refresh, and progress flush loops; anything above zero warrants investigation |
| `taskq.queue.live_workers` (by queue, same tick as depth) | a queue with work and no live worker; `TaskQQueueUnserved` joins it against `taskq.queue.depth` |
| `taskq.jobs.stranded` (by actor and `reason`) | pending/scheduled jobs that cannot make progress: `no_actor_config` (no `actor_config` row — dispatch-invisible), `unserved_queue` (no live worker on the routing queue — dispatch-invisible), `stamp_unresolved` (the row carries a `metadata.hold` stamp whose hold is no longer held — the dispatch fence refuses it until the hold-stamp reconcile clears it — dispatch-invisible), or `workflow_root_missing` (the row's own run has lost its `__flow__` root row — no claim fence admits the row and its body cannot resolve without the root's stamp, so the run can make no progress; control-plane data corruption, see the stranded-jobs runbook) |
| `taskq.dispatch.duration` | dispatch contention (PgBouncer/pool trouble) |
| `taskq.jobs.oldest_running_age_seconds` (by actor) | an attempt that outlived what the actor normally takes with `taskq.jobs.timeouts` flat; an actor with no `start_to_close` |
| `taskq.worker.active_jobs` / `taskq.worker.max_concurrency` (one series per process) and `taskq.jobs.running` (by actor) | slot saturation: utilisation ≥ 0.9 with `oldest_pending_age` rising is "add workers"; which actor holds the slots (see [§3: When to add workers](#when-to-add-workers-saturation-not-depth)) |
| `taskq.worker.slot_pool.acquire_failures` / `taskq.worker.slot_pool.connections_in_use` | per-slot pool exhaustion and saturation; an acquire failure is infrastructure (the job is left for lock-lease reclaim, not failed); the gauge pinned at the pool maximum with zero acquire failures is saturation, visible below the acquire-failure cliff |
| `messaging.process.duration` (by `outcome`) | actor latency, slow chunks; filter `outcome="succeeded"` for the healthy percentiles |
| `taskq.jobs.attempt_failures` (by actor, `error_type`, `retryable`) | a dependency failing under retry cover (`retryable="true"` rising while the terminal-failed share stays flat); the series `TaskQRetryRateHigh` fires on |
| `taskq.jobs.abandoned` (by actor) | an actor that ignores cancellation: an operator cancel outlasted both graces; never produced by a deploy |
| `taskq.lock.expires_in_seconds` | heartbeat trouble before it becomes `crashed` jobs |
| `taskq.jobs.timeouts` (by actor and `kind`) | `start_to_close` hits per attempt; `schedule_to_close` hits however the deadline was enforced (sweep or handler arm); `taskq.deadline_exceeded_sweep.jobs_failed` is the sweep's own count |
| `taskq.backpressure.errors` (filter `kind` to the capacity kinds) | `max_pending` rejections: producer pressure |
| `taskq.cron.disabled_schedules` / `taskq.cron.failure_disabled_schedules` | all disabled cron schedules (fleet inventory) and failure-count auto-disables (backing `TaskQCronScheduleDisabled`); sampled periodically by the leader and immediately on auto-disabling ticks, absent on demotion |
| `taskq.cron.skipped_slots` (by actor) + `taskq.cron.slots_behind` (depth, fire units) | the runaway fan-out: a cron-triggered sync whose jobs clear slower than the cron period — the leader is dropping fire slots past the catch-up window, counted, never replayed; run the fires-vs-clearance SQL in `taskq.insights` (`src/taskq/insights.py`) to name the schedule |
| `taskq.maintenance_leader.is_leader` summed != 1 | leader split-brain / no leader |

When metrics are unavailable or suspect, **query the tables, not the logs**; during one
production outage the console logs looked clean while the worker was down:

```sql
-- Replace {schema} with your TASKQ_SCHEMA_NAME.
SELECT id, worker_label, last_seen_at,
       last_seen_at < clock_timestamp() - interval '60 seconds' AS stale
FROM {schema}.workers ORDER BY last_seen_at DESC;

SELECT queue, status, count(*) FROM {schema}.jobs
WHERE status IN ('pending','scheduled','running')
GROUP BY queue, status ORDER BY count(*) DESC;
```

### The per-actor backlog sampler: every worker, every interval, depth-bounded

The two per-`(actor, queue)` series above are fed by the backlog-detection sampler, which runs on
**every worker** every `TASKQ_QUEUE_DEPTH_INTERVAL` (default 15 s), deliberately **not**
leader-gated, unlike the maintenance sweeps: a detector hosted behind the leadership gate would
emit nothing under exactly the failure it exists to expose (an election loss or a stuck lock mutes
every leader-gated loop at once). Your scrape target deduplicates the identical per-worker series.

Because N workers pay the read each interval, the read itself is bounded so its cost never grows
with backlog depth: a loose index scan over `jobs_actor_dispatch_idx` enumerates the distinct
pending (actor, queue) pairs (one index seek per pair, never one per row), and a per-pair probe
reads at most **1000** rows in dispatch-head order (`priority DESC, scheduled_at`). One tick costs
at most (#pairs holding pending work) × 1000 row visits (shaped by the deployment's actors and
queues, never by how deep a backlog gets) and touches no terminal rows. Measured on a single
100k-deep pair (local Postgres 18): ~14 ms and ~6000 shared buffers per tick before the bound,
~0.4 ms and ~100 buffers after, flat against the 10k case.

What the cap does to the numbers you read:

- `taskq.jobs.actor_backlog` is **exact below 1000 pending for a pair and reads 1000 at or above
  it**: a lower bound, never an under-count. A pair pinned at the cap is "at least this deep";
  dashboard over it with that meaning.
- `taskq.jobs.oldest_pending_age_seconds` is the age of the oldest row within the pair's
  dispatch-head sample: exactly the oldest pending row whenever the pair is below the cap (or
  priorities are uniform), and in every case the head-of-line age an unconsumed actor grows without
  bound, so the `TaskQQueueDepthHigh` alert's semantics are unchanged by the cap.
- When you need the exact depth of a pair at/above the cap, query the table directly:
  `SELECT count(*) FROM {schema}.jobs WHERE status='pending' AND actor='...' AND queue='...'`;
  the right tool for a one-off investigation, which is exactly what a fleet-wide every-15-s sampler
  cannot afford to be.

### Watch: large scheduled backlogs

A very large set of *due* `scheduled` jobs drains one bounded batch per one-second
tick (`TASKQ_EVENT_WRITER_BATCH_SIZE` rows, default 100, each batch its own committed
transaction with a server-side `statement_timeout`). Promotion always makes progress,
but a backlog larger than the drain rate still grows, and the fleet still looks
healthy from the outside while it does (workers heartbeat normally, dispatch reports
`count: 0`). An earlier design promoted the whole due set in one transaction under a
single `dispatcher_command_timeout` deadline, which wedged into timeout-rollback-timeout
past a backlog cliff; the bounded batches replaced it (see
[maintenance-sweeps.md](maintenance-sweeps.md)). The detection guidance below catches
*any* failure mode that grows the scheduled backlog. Symptoms: `scheduled` depth grows,
`pending` stays empty, throughput is zero, and **health probes stay green**. Detect it
before it bites:

```sql
SELECT count(*) FROM {schema}.jobs
WHERE status = 'scheduled' AND scheduled_at <= clock_timestamp();
```

Alert on that count, on `taskq.jobs.oldest_due_age_seconds`, and on the
`TaskQScheduledBacklogGrowing` / `TaskQPromotionStalled` rules in
[`src/taskq/contrib/prometheus/rules.yaml`](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/src/taskq/contrib/prometheus/rules.yaml)
(runbooks: [runbooks.md](runbooks.md)). Prevent it with `max_pending` on high-fan-out actors, retry policies that disperse
cohorts (longer `base`, higher `jitter`; see [§6](#6-classifying-failures-terminal-retryable-transient)),
and bounded fan-out per job (chunk sizes in the hundreds, not the tens of thousands).

### Alert rules

Ship-ready alert rules for the metrics above exist in the repo and are ready to import:
[`src/taskq/contrib/prometheus/rules.yaml`](https://github.com/AZX-PBC-OSS/TaskQ/blob/main/src/taskq/contrib/prometheus/rules.yaml)
(29 rules: queue depth, heartbeat misses, terminal-failed share, retried-failure share, abandoned
jobs, lease-renewal skips at risk, lock TTL, leader split-brain, dispatch latency, claim-latency
degradation, progress failures, disabled cron,
scheduled-backlog growth, promotion stall, sweep timeouts, sweep unexpected errors, sweep degraded
tier, maintenance-lock contention, rate-limit dependency outage, cron lock contention, cron budget
deferrals, cron skipped slots, unserved queue, stranded jobs, expired-lease zombies, workflow
blocked-stuck, chain-barrier stall, dead-letter depth, dead-letter age) and the equivalent PrometheusRule
CRD at `src/taskq/contrib/kubernetes/prometheus_rule.yaml`. Importing them is not enough; make
sure something **scrapes the workers** (or receives their OTLP metrics — for standalone workers, set
`TASKQ_METRICS_PORT` on every pod; in `taskq workgroup` deployments, ambient `TASKQ_METRICS_PORT` is
ignored on child workers so configure unique per-worker `[[workers]].metrics_port` entries or use
OTLP push; see [deployment.md: Prometheus scrape](deployment.md#observability-setup) and
[workgroups.md: Prometheus metrics in workgroups](workgroups.md#prometheus-metrics-in-workgroups)):
the rules read worker-side series the admin process's `/jobs/health/metrics` never carries. The
scrape listener binds nothing until a port is set, refuses startup (exit 1) if it cannot bind or
configure, and serves an unauthenticated endpoint: pin it to the pod network with a
`TASKQ_METRICS_HOST=127.0.0.1` sidecar scraper, or scope it by network policy. Per-platform env
blocks are in [deployment.md: Listener deployment recipes](deployment.md#listener-deployment-recipes).

---

## 9. Porting workers from other queue systems

TaskQ's core concepts and their operational equivalents for teams moving from background job systems:

| Concept | TaskQ feature | Notes |
|---|---|---|
| Concurrency model | `TASKQ_MAX_CONCURRENCY` | asyncio coroutines, not processes; CPU-bound work must move to threads/executors |
| Soft timeout per attempt | `start_to_close` | cooperative cancellation of the attempt |
| Hard process kill per job | `@actor(isolate=True)` (sync `def` actors only) | runs the attempt in a spawned child process group, so `start_to_close` expiry and cancellation `SIGTERM` then `SIGKILL` it after `TASKQ_ISOLATE_KILL_GRACE` (2 s default); plain `def` actors run via `asyncio.to_thread` and are not stoppable, see [§2](#2-timeouts-start_to_close-and-schedule_to_close) |
| Visibility timeout for dead workers | `lock_lease` (60 s) + leader sweep | worker death → reclaim → retry |
| At-least-once delivery | default behavior | lease reclaim on worker loss |
| Backoff algorithm | `RetryPolicy(max_attempts, backoff, base, cap, jitter)` | jitter is ±20% multiplicative, not full jitter, and it does not decorrelate synchronized cohorts (see [§6](#6-classifying-failures-terminal-retryable-transient)) |
| Retry configuration | default (all exceptions retry under the policy) | list the *terminal* ones instead: `non_retryable_exceptions` |
| Rate limiting per actor | `TokenBucket` / `SlidingWindow` on the actor | fleet-wide, Redis- or PG-backed; keyed refs for per-tenant quotas |
| Delayed scheduling | `scheduled_at` | timezone-aware; ~1 s promotion precision |
| Time budget for entire job lifetime | `retry.time_budget` → `schedule_to_close` (`time_budget` requires `kind="indefinite"`) | interval from enqueue, server clock |
| Deduplication of reruns | `idempotency_key` (+ scope) | DB-enforced; duplicates return the existing job; mind the key-discipline rules in [§5](#5-fan-out-at-scale-chunks-cursors-idempotency) |
| Job dependency chains (many-to-one) | batch `finalizer` + `wait_for_batch`, or app-level run accounting | [§5 Patterns B/C](#5-fan-out-at-scale-chunks-cursors-idempotency) |
| Job workflows (chaining) | `ctx.jobs.enqueue(...)` from the actor body | transactional on a LOOP-scope conn (per-slot connections make it safe at any `max_concurrency` and inherit the registered connection's `role` / `search_path` plus any declared init hook; a raw value registration cannot transfer its driver-sealed codecs), autonomous otherwise; see [§5](#5-fan-out-at-scale-chunks-cursors-idempotency) |
| Task routing | `@actor(queue=...)` + worker `TASKQ_QUEUES` | routing is by queue, not by broker exchange |
| Job priority | `@actor(priority=...)` / `enqueue(priority=...)` | higher dispatches first; stamped at enqueue; see [§3](#starvation-priority-and-fairness) |
| Per-tenant fairness | `round_robin` mode + `fairness_key` | the mode must be set explicitly; see [§3](#starvation-priority-and-fairness) |
| Worker labeling | `worker_label` (+ `worker_group` OTel label) | labels only; no routing semantics |
| Scheduled job execution (cron) | `cron(...)` | fires on schedule regardless of the previous fire; overlap suppression has traps; see [§5: Cron](#cron-and-scheduled-workloads) |
| Dead-letter queue | `dead_letter_entries` episodes, worked with `taskq dlq`, `/dead-letters`, or `JobsClient` / `TaskQ` | every terminal `failed`/`crashed` except a workflow `__flow__` root opens an episode; redrive clones the source; workflow-owned and batch-member rows refuse and name the verb that owns them ([§6](#6-classifying-failures-terminal-retryable-transient)) |

---

## 10. The footgun index

The condensed "know this before your first incident" list. Each row links to the deep dive.

**Configuration & routing**

| Footgun | Symptom | Fix / deep dive |
|---|---|---|
| `worker_group` expected to route or partition | jobs "not reaching" a group | it's an OTel label only; route with queues ([§1](#1-the-operating-model-in-five-minutes)) |
| Worker consumes no queue an actor enqueues to | jobs sit `pending` forever | check `actors-on-unconsumed-queues` warnings; see [workers.md](workers.md#actors-on-unconsumed-queues) |
| API and worker on different `TASKQ_SCHEMA_NAME` | every job stuck `pending`, no error anywhere | one source of truth for the schema, refuse-don't-default |
| `round_robin` expected but never set (or no `fairness_key`) | fairness silently off; `__null__` cohort = plain FIFO | set the queue mode; key every enqueue; see [§3](#starvation-priority-and-fairness) |
| `TASKQ_MIGRATE_ON_START=true` expected to run in the worker | warning `migrate-on-start-ignored-by-worker` | run migrations in a pre-deploy job / admin UI ([deployment.md](deployment.md#migration-strategy)) |
| `taskq queues set-max-concurrent` changed, jobs still run above the new cap | the stored cap is right; the holders were already running | a shrink or clear marks the surplus slots `draining`: they are jobs that started before the change and are never replaced as they finish (`/admin/queues` shows the draining count per queue). Only a raw `UPDATE queues SET max_concurrent = ...` bypasses the setter's bucket reconcile, and the leader's `leader.queue_caps` backstop converges it on a later pass |
| `@actor(max_concurrent=...)` added in code, no effect | `actor-config-capacity-override` log | under default `capacity_owner="operator"`, stored `actor_config` wins (`NULL` = uncapped); audit with `taskq actor-config diff` / `list`, tune with `taskq actor-config set`, or opt into `capacity_owner="code"` ([§3](#capacity-ownership-the-seed-only-trap)) |
| Actor's `metadata` changed after first registration | worker refuses to boot (`ActorConfigDriftList`) | one-boot `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` ([§3](#capacity-ownership-the-seed-only-trap)); a `queue` change is a move, not drift; `taskq actor-config move-queue` |
| `.env` files expected to lose to (or beat) process env | config resolves "backwards" | dotenvmodel 1.x: **process env beats `.env`** unless `DOTENV_OVERRIDE=true` ([configuration.md](configuration.md); and mind the loading CWD) |
| Actor registry passed as a generator (or generated actors missing from it) | zero/n actors registered | pass a mapping; test that every actor name is in the registry; see [workers.md: Actor registry](workers.md#actor-registry) |

**Timeouts & retries**

| Footgun | Symptom | Fix / deep dive |
|---|---|---|
| No `start_to_close` anywhere; an actor hangs | slot held forever | set `TASKQ_DEFAULT_START_TO_CLOSE` + per-actor overrides ([§2](#2-timeouts-start_to_close-and-schedule_to_close)) |
| Expecting `schedule_to_close` to kill a running attempt | long attempt survives past deadline | it only gates *future* dispatches ([§2](#2-timeouts-start_to_close-and-schedule_to_close)) |
| `start_to_close` expected to kill a sync actor's thread | job marked timed out, side effects continue anyway | sync actors keep running; poll `ctx.should_abort()` ([actors.md](actors.md#sync-actors)) |
| `heartbeat_timeout` set below one heartbeat interval | healthy jobs reclaimed on a single missed beat | size it `>= 2x` `TASKQ_HEARTBEAT_INTERVAL`: the per-job analogue of the `lock_lease >= 4 x heartbeat_interval` invariant ([§2](#2-timeouts-start_to_close-and-schedule_to_close)) |
| `heartbeat_timeout` at or above the fleet's `TASKQ_LOCK_LEASE` | the per-job budget silently never governs: the lease deadline (last beat + lease) always precedes the heartbeat deadline (last beat + timeout), so the lease arm reclaims first and the knob no-ops; the reclaim event names `cause='lock_expired'` directly | size it inside the window: `>= 2x` `TASKQ_HEARTBEAT_INTERVAL` and below `TASKQ_LOCK_LEASE` ([§2](#2-timeouts-start_to_close-and-schedule_to_close)) |
| Retry window shorter than routine provider blips | terminal exhaustion on an ordinary 5xx | fewer attempts, longer `base` ([§6](#6-classifying-failures-terminal-retryable-transient)) |
| Snoozing finalizer with a tight `time_budget` | `DeadlineExceeded` mid-batch | size the budget to batch duration + retries; `time_budget` requires `kind="indefinite"` ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) |
| `max_retry_backoff` raised, long backoffs still capped | retries at 24 h ceiling | the ceiling is `min(policy.cap, TASKQ_MAX_RETRY_BACKOFF)` ([retries.md](retries.md#3-backoff-algorithms)) |
| Catching failures and returning a result | job `succeeded`, retry machinery never engaged | raise; see [§6](#6-classifying-failures-terminal-retryable-transient) |
| Actor returns normally during a drain-cancel | job records `succeeded`, chain dies on every deploy | drain sets the same cancel event; never return normally on cancel ([§6](#6-classifying-failures-terminal-retryable-transient)) |
| Cron actor overlap "suppressed" with `singleton=True` | slot skipped, no strike, next due tick re-evaluates | suppression semantics; see [§5: Cron](#cron-and-scheduled-workloads) |

**Fan-out & dedup**

| Footgun | Symptom | Fix / deep dive |
|---|---|---|
| One giant "sync everything" job | pipeline blocked for hours; killed by `start_to_close`; resync repeats | chunk it; see [§5 Pattern A](#5-fan-out-at-scale-chunks-cursors-idempotency) |
| No `idempotency_key` on chunk jobs | retries fork the chain, duplicate work | stable business key per chunk ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) |
| Stable key on a self-continuation successor | continuation silently dropped (collides with succeeded predecessor) | fresh key dimension or no key ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) |
| Key missing a payload dimension / re-posting after terminal failure | work silently *lost* / rerun no-ops onto the dead job | keys are payload-blind and status-blind; encode dimensions and attempts ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) |
| `unique_for` without `identity_key` | dedup silently off | pass `identity_key` at enqueue; see [actors.md](actors.md#unique_for-deduplication) |
| `unique_for` on a thin root expected to single-flight the chain | overlapping runs despite the window | single-flight the work, not the root ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) |
| `enqueue_batch_fast` with duplicate keys | whole COPY aborts | pre-dedup or use `enqueue_batch` ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) |
| Blind retry after `BatchMaxPendingExceededError` | duplicate jobs: the within-cap actors' items were already committed | every enqueue tier enforces `max_pending` per actor; retry only the error's refused item indices, or use `idempotency_key`s ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)) |
| Huge synchronized `scheduled` cohort (mass retry wave) | promotion stalls; health green; throughput zero | disperse cohorts, `max_pending`, scheduled-depth alert; see [§8](#watch-large-scheduled-backlogs) |
| Tag factory emitting spaces, commas, or other unsafe characters | every enqueue 500s | tags must match `\A\w(?:[\w\-:]*\w)?\Z` (interior colons OK); see [§5](#5-fan-out-at-scale-chunks-cursors-idempotency) |

**Runtime & infrastructure**

| Footgun | Symptom | Fix / deep dive |
|---|---|---|
| Everything through transaction-mode PgBouncer | LISTEN/advisory-lock failures | only `worker_pool` may pool; split the DSNs ([§4](#4-sizing-workers-and-postgres-connections)) |
| Fleet sized without connection math | `too many connections` under load | per-worker 22 (default), rollout ×2: the budget formula ([§4](#4-sizing-workers-and-postgres-connections)) |
| BYO `PoolFactory` counted as one pool | three full-sized pools (plus the conditional per-slot pool on that path), budget blown | factory is invoked once per role ([§4](#bring-your-own-pools-change-the-arithmetic)) |
| TaskQ client handed the request handlers' pool | silent whole-process deadlock at `pool_max` | dedicated small pool; see [§4](#bring-your-own-pools-change-the-arithmetic) |
| Token auth without reload | healthy for an hour, then cannot connect | `TASKQ_RELOAD_INTERVAL` inside token lifetime, all five roles ([§4](#managed-identities-and-token-rotation)) |
| NOTIFY reconnect mid-rotation looks like a hang | dispatch on poll fallback, `SIGHUP` reload reports notify as failed, for up to ~155s | `notify_reconnect_lock`'s worst-case hold is the sum of its bounded steps, not a hang; see [§4](#managed-identities-and-token-rotation) |
| `terminationGracePeriodSeconds` < shutdown worst case | SIGKILL mid-drain, `crashed` jobs | grace ≥ cancellation + cleanup + ~42 s base close tail + 5 s rate-limit cleanup tail (+ `TASKQ_ISOLATE_KILL_GRACE + 2 s` when `@actor(isolate=True)` is registered) ([deployment.md](deployment.md#health-probes)) |
| DDL run against live tables mid-deploy | brief `InvalidCachedStatementError` (0A000) in worker logs | transient by design: the pool re-prepares next tick, no restart ([deployment.md](deployment.md#migrations-under-a-running-fleet-what-rides-what-must-wait)) |
| Migration hangs "waiting for lock" and the whole fleet's queries freeze with it | a queued `ACCESS EXCLUSIVE` parks every later statement on the table behind itself | the runner's 30 s `ddl_lock_timeout` gives up cleanly (`MigrationLockTimeoutError`); find the holder, re-run `migrate up` ([deployment.md](deployment.md#migrations-under-a-running-fleet-what-rides-what-must-wait)) |
| One job longer than the shutdown budget | watchdog force-exits; *sibling* in-flight jobs die too | size the grace to your slowest actor, or cap it with `start_to_close` ([§2](#2-timeouts-start_to_close-and-schedule_to_close)) |
| Actors longer than `cancellation_grace_period + cleanup_grace_period` | interrupted on every deploy and re-run from scratch (`interrupt_count` climbs, work restarts); only `schedule_to_close` ends the loop | bound them with `schedule_to_close`, or checkpoint via progress state and resume on re-claim ([§6](#6-classifying-failures-terminal-retryable-transient), [cancellation.md](cancellation.md#shutdown-is-not-an-operator-cancel-ctxcancel_origin)) |
| Drained `refill_per_second=0` bucket, no deadline | job re-queues every 5 s forever | add refill or `schedule_to_close` ([§7](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after)) |
| Redis in dev, none in prod | worker refuses to start in prod only | decide the limiter backend per environment ([§7](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after)) |
| Worker without a Redis client expected to publish progress | SSE/progress silently empty, no error | progress fanout needs Redis; PG snapshotting still works; see [progress.md](progress.md) |
| `max_concurrent=0` set as a "disable" | actor silently stops dispatching; jobs pile up `pending` | `0` is drain mode: use it deliberately, drain with it, then restore |
| Redis-backed limiter without `TASKQ_REDIS_URL` | worker refuses to start | fail-fast by design: configure Redis or use `backend="postgres"` ([§7](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after)) |
| Suppressing `asyncio.CancelledError` in an actor | cancel phase escalates to `abandoned` | never catch it; see [cancellation.md](cancellation.md) |
| Two workers pinned to the same `TASKQ_HEALTH_SOCKET_PATH` | second worker's health server fails | the default is per-process unique (`/tmp/taskq_health_<pid>.sock`); give explicitly pinned paths unique values |
| `leader_lease` below `4 * heartbeat_interval` | no error, no boot refusal | silently raised to the floor: the same `lock_lease >= 4 x heartbeat_interval` invariant, honoured rather than enforced, so raising `heartbeat_interval` alone raises the effective lease instead of shortening the renewal margin ([architecture.md](../architecture.md#leader-election)) |
| Cancel expected to survive a crash-retry | retried attempt runs uncancelled | retry arms reset cancel state by design; re-cancel if still needed |
| Exporter env var set, telemetry expected | nothing collected, silently | exporter must be configured in-process; see [§8](#8-observability-and-alerting) |
| PyPI release assumed current | fixed bugs recur; documented features missing | check the [CHANGELOG](../changelog.md), pin a rev, assert the pin (see the intro warning) |

---

## 11. Adoption checklist

Everything to verify before pointing production traffic at a new TaskQ fleet. (The deployment
mechanics of each item: [deployment.md: Production Checklist](deployment.md#production-checklist).)

- [ ] **Version**: git pin asserted by test, or release docs matched to the release (see the
      intro warning)
- [ ] **Migrations** run as a pre-deploy step (the worker ignores `TASKQ_MIGRATE_ON_START`);
      schema name is one source of truth shared by API and worker
- [ ] **Timeouts**: `TASKQ_DEFAULT_START_TO_CLOSE` set as a safety net; every long-runner declares
      its own `start_to_close`; every `kind="indefinite"` actor has a `time_budget`
- [ ] **Failure classification**: terminal exception types listed in `non_retryable_exceptions`
      (or classified via `retry_classifier`); per-item fan-out faults skip-and-continue while
      run-level faults abort the pass via `ctx.for_each(..., abort_on=...)`; default
      `RetryPolicy()` (3 attempts) reviewed per actor; no actor catches failures and returns
- [ ] **Dedup**: batch-shaped work chunked ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency));
      chunk/continuation jobs carry stable, dimension-complete `idempotency_key`s; self-continuations
      carry a fresh key dimension
- [ ] **Concurrency**: `TASKQ_MAX_CONCURRENCY` matched to workload class; strict caps (queue or
      `ConcurrencyReservation`) where a soft damper is not enough; thread-unsafe libraries
      serialized by a shared reservation
- [ ] **Capacity audit**: `taskq actor-config list`; every actor's `max_concurrent`/`max_pending`
      is the value you decided (NULL = uncapped); an ownership posture chosen (operator-owned vs
      boot-time convergence)
- [ ] **Queue modes**: `round_robin` + `fairness_key` set where tenants share queues; priorities
      assigned to latency-sensitive actors
- [ ] **Cron**: every schedule registered by this deploy still intended; actors have
      `start_to_close` (cron fires and registry-wired run-now carry the declared value; a
      backend-enabled admin router mounted without the registry falls back to the fleet-wide
      `TASKQ_DEFAULT_START_TO_CLOSE` and logs `admin-ui-no-actor-fire-policies` at startup);
      overlap strategy chosen with its
      trap understood
      ([§5: Cron](#cron-and-scheduled-workloads))
- [ ] **Connection budget**: computed for the target fleet size against `max_connections`
      (including app pools, BYO factory fan-out, rollout doubling, and the per-slot rotation
      peak where that path is in use); `pgbouncer_recommended`
      checked
- [ ] **DSN split**: `TASKQ_PG_DSN_DIRECT` (worker core) vs `TASKQ_PG_DSN_POOLED` (worker_pool)
- [ ] **Credentials**: reload interval inside token lifetime; all five connection roles covered
- [ ] **Shutdown budget**: supervisor/`terminationGracePeriodSeconds` ≥
      `cancellation_grace + cleanup_grace + ~42 s base close tail + 5 s rate-limit cleanup tail`
      (base default model: 87 s; add `TASKQ_ISOLATE_KILL_GRACE + 2 s` → 91 s at default 2 s kill
      grace when `@actor(isolate=True)` is registered, recommending 100 s worker grace / 120 s
      platform grace), and ≥ your slowest actor
- [ ] **Health probes**: for standalone workers, `taskq health live/ready` wired (exec probes;
      unauthenticated TCP `TASKQ_HEALTH_PORT` only where `httpGet` is forced) with a unique socket
      path AND unique probe port per process (a TCP bind collision refuses startup with
      `HealthTcpBindError`, while a Unix-socket collision warns and continues). For `taskq workgroup`
      deployments, child TCP health ports are disabled and the supervisor owns the token-gated
      aggregate TCP health listener (`[supervisor].health_port` / `TASKQ_HEALTH_PORT` +
      `TASKQ_HEALTH_TOKEN`; see
      [workgroups.md](workgroups.md#supervisor-aggregate-tcp-health-child-port-isolation))
- [ ] **Metrics scrape**: for standalone workers, `TASKQ_METRICS_PORT` set on every worker (off
      unless set; scrape endpoint unauthenticated, so pod network, loopback sidecar via
      `TASKQ_METRICS_HOST`, or SG-scoped); a bind or config failure exits the worker, so a bad port
      shows up at deploy. For `taskq workgroup` deployments, ambient `TASKQ_METRICS_PORT` is ignored
      on children — configure unique per-worker `[[workers]].metrics_port` entries or use OTLP push
      ([workgroups.md](workgroups.md#prometheus-metrics-in-workgroups))
- [ ] **Redis** provisioned iff using Redis-backed limiters or real-time progress; PG fallback
      decision made; dev/prod symmetry checked
- [ ] **Observability**: exporter wired *in-process* and verified to arrive; the alert rules from
      [§8](#8-observability-and-alerting) imported **and scraped**; someone watches
      `taskq.queue.depth`, scheduled depth, and `taskq.backpressure.errors`
- [ ] **DLQ triage** owned: someone watches `taskq.jobs.dead_letter_depth` /
      `taskq.jobs.dead_letter_oldest_age_seconds` and the `TaskQDeadLetterDepthHigh` /
      `TaskQDeadLetterAgeHigh` alerts; who may redrive (CLI, `JobsClient` and `TaskQ` always, the Admin UI
      only with `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE=true`); `TASKQ_DLQ_CLOSED_RETENTION_PERIOD`
      matches your evidence retention; `on_retry_exhausted` / `ErrorReporter` still own external
      alert fan-out ([§6](#6-classifying-failures-terminal-retryable-transient))
- [ ] **Idempotency of actor bodies** audited; delivery is at-least-once, including crash-reclaim
      re-dispatch

---

## 12. Scaling playbook: from signal to knob

Symptom-first: what the operator actually sees (an alert, an admin UI view, a metric series),
the knob(s) that address it, and how to confirm the knob worked. This table only *routes*:
the arithmetic behind each row is in the section it links; do not re-derive it here. Incident
*response* (what to do while it burns) lives in [runbooks.md](runbooks.md); this section is
about which knob to reach for once the fire is out. Admin routes referenced below are in
[admin-ui.md](admin-ui.md).

| You see | First knob(s) | Confirm it worked | Failure mode of over-tuning |
|---|---|---|---|
| **Actor saturated**: `taskq_worker_active_jobs / taskq_worker_max_concurrency > 0.9` sustained while `taskq.jobs.oldest_pending_age_seconds` climbs; `/admin/actors` shows the actor pinned at its cap. No shipped alert: this one is a dashboard check. | `taskq actor-config set ACTOR --max-concurrent N` (live; under default `capacity_owner="operator"` the stored row wins over the code literal, whereas on `capacity_owner="code"` actors a declared `max_concurrent` converges back to the code literal on the next boot and an omitted cap keeps the live tune; see [§3 seed-only trap](#capacity-ownership-the-seed-only-trap)); `TASKQ_MAX_CONCURRENCY` or more replicas when no per-actor cap binds (the math: [§3 when to add workers](#when-to-add-workers-saturation-not-depth), [§4 throughput](#4-sizing-workers-and-postgres-connections)) | Utilisation drops below 0.9 and `oldest_pending_age` flattens on the *other* actors first | Pushing `max_concurrent` high "to use the fleet" removes the damper that was protecting a downstream dependency; adding replicas when a strict queue cap or `ConcurrencyReservation` is the real bound buys idle pods |
| **Worker CPU / event-loop lag**: watchdog tier-1 `loop-lag` warnings with faulthandler dumps; `/admin/workers` shows beats arriving late. No shipped alert. The stall ATTRIBUTION names the actor: `taskq_worker_loop_stall_attributions_total` (and the worker's Stall hotspots column) tells you which actor's synchronous code is blocking the loop, and as `blocking_call` (released the GIL: move it to a thread) or `gil_held` (held the GIL: use `@actor(isolate=True)` for process-isolated execution, chunk it, or move it off the loop) | More worker processes (asyncio is one thread per process; CPU-bound actors block the loop, [§3](#3-concurrency-process-actor-queue-fleet)); lower `TASKQ_MAX_CONCURRENCY` per process. `TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET` / `TASKQ_WATCHDOG_LOOP_LAG_BUDGET` only after the host is provably not loaded | Lag warnings stop *without* having touched the budgets | Raising the lag budgets converts a designed trip-and-restart into a wedged worker that keeps serving slowly; the terminal detector exists so the supervisor restarts you |
| **Queue depth growing, live workers idle**: `TaskQQueueDepthHigh` fires while utilisation stays low; `taskq.jobs.queue_wait_seconds` p99 rises with flat depth; `/admin/queues/{queue}` shows depth sitting on one queue | Queue mode + fairness: `taskq queues set-mode <queue> round_robin` and `fairness_key` on the hot producers ([§3 starvation](#starvation-priority-and-fairness)); the actor's `max_concurrent` damper or a reservation holding slots; `TASKQ_DISPATCH_OVERSAMPLE` when identity collisions or many dispatchers poll the same actor+queue | `queue_wait_seconds` flattens while depth stays flat, then drains | `oversample` above the number of dispatchers that routinely poll the same actor+queue enlarges every candidate window for nothing; `round_robin` set without `fairness_key` collapses to FIFO with zero signal |
| **Pending backlog with `stranded > 0`**: `TaskQStrandedJobs`; `taskq.jobs.stranded` carries the `reason` (`no_actor_config` / `unserved_queue` / `stamp_unresolved` / `workflow_root_missing`); `/admin/actors` misses the actor | The first reason is routing: register the actor on a worker consuming that queue (`TASKQ_QUEUES` / `--queues`), or `taskq actor-config move-queue` ([§3 capacity ownership](#capacity-ownership-the-seed-only-trap)). The second is routing/infrastructure: no live worker serves the routing queue — subscribe one or fix the fleet. The third is a dead hold stamp: no knob — the leader's `wf_hold_stamp_reconcile` arm clears it on its next tick (see the [TaskQStrandedJobs runbook](runbooks.md#taskqstrandedjobs) for the incident read). The fourth is CONTROL-PLANE DATA CORRUPTION, not a routing or infrastructure condition: the run's own `__flow__` root row is gone — no worker knob and no registration repairs it; follow the stranded-jobs runbook's restore-or-quarantine recovery (per-run cancel no-ops without a root). `TASKQ_STRANDED_JOBS_INTERVAL` is detection cadence only for all four | The stranded gauge returns to 0 per actor (for a dead stamp, when the reconcile tick clears it; for a restored root, the reason disappears from the next tick) | Shortening the interval polls Postgres more often and recovers nothing; it is a detector period, not a repair loop |
| **Rate-limit denials**: `taskq_reservation_denials_total` climbing; `/admin/rate-limits` and `/admin/reservations` show saturated buckets; `TaskQRateLimitDependencyOutage` when the PG fallback path is the one struggling | Limiter rates and reservation capacity (application config, not env; see [§7](#7-waiting-politely-rate-limits-snooze-retryafter-retry-after)); `TASKQ_MAX_KEYED_RESERVATIONS` / `TASKQ_MAX_KEYED_RATE_LIMITS` when denials are cardinality-driven; `TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` / `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS` when fallback row locks are the bottleneck | The denials counter flattens and `queue_wait_seconds` resumes | Widening the lock budgets makes a saturated bucket *wait* longer instead of denying: latency replaces refusals; adding workers changes nothing because admission sits upstream of the worker |
| **Cron piling up at tick**: `TaskQScheduledBacklogGrowing` / `TaskQPromotionStalled` with `scheduled` depth growing; `/admin/schedules` shows the fire history; `TaskQCronLockContention` on the lock | Spread cron expressions across minutes rather than aligning every schedule at `* * * * *`; `TASKQ_CRON_TICK_LIMIT` for a catch-up burst larger than one tick plans ([§5 cron](#cron-and-scheduled-workloads), [§8 watch](#watch-large-scheduled-backlogs)); `TASKQ_CRON_CATCH_UP_WINDOW` bounds what a restart replays | Scheduled depth drains one bounded batch per tick and `taskq.jobs.oldest_due_age_seconds` falls | The tick limit is consumed by the single leader; raising it moves the pile downstream into dispatch instead of clearing it faster; only one process pays the knob no matter how many replicas run |
| **`terminal-write-failed` logs / disowned jobs**: the worker fails every attempt of a terminal write, disowns the row (lease stops renewing), and `TaskQRunningLeaseExpired` catches the reclaim; usually beside `TaskQHeartbeatMisses` or `TaskQLockExpiringSoon` | Not actor config: database health. PgBouncer saturation, `max_connections` exhaustion, a failover ([§4 connection budget](#the-connection-budget)). Fix the budget (`TASKQ_MAX_CONCURRENCY` down, a pooled DSN for `worker_pool`), never the actor | `terminal-write-failed` stops and no rows sit `running` past their lease | Raising `TASKQ_MAX_CONCURRENCY` grows the derived `worker_pool` and makes the exact connection pressure that caused the writes to fail worse |
| **p95 duration far above p50**: `messaging.process.duration{outcome="succeeded"}` tail; `/admin/history` sorted by `started_at` shows the long-running jobs | Review the outlier actors' `start_to_close` ([§2](#2-timeouts-start_to_close-and-schedule_to_close)) and chunk sizes ([§5](#5-fan-out-at-scale-chunks-cursors-idempotency)); `TASKQ_DEFAULT_START_TO_CLOSE` as the fleet-wide safety net; `fairness_key` when one cohort causes the tail | p95 tracks p50 and `taskq.jobs.timeouts` stays flat | A fleet-wide `start_to_close` sized above everyone's p95 silently kills legitimately slow attempts (and sync actors keep running past it anyway; only the slot is freed) |

Two rows in this table are deliberately "no knob": stranded rows and terminal-write failures
are *routing*, *infrastructure*, or — for the stranded detector's `workflow_root_missing`
reason — *control-plane persistence* conditions. The dispatch-invisible stranded reasons
are routing (or, for a dead hold stamp, the leader's own reconcile arm); terminal-write
failures are infrastructure; a missing run root is durable data
corruption whose recovery is the runbook's restore-or-quarantine procedure. All three failure
modes above where an operator reached for a per-process number to fix a fleet-wide condition
are the ones §3 and §4 exist to prevent.

---

## 13. TimescaleDB: plain Postgres or hypertables?

TaskQ's retention tables (`jobs_archive`, `job_attempts_archive`, `job_events`) are plain
Postgres by default, and that is the right default for most fleets. On a server with the
TimescaleDB extension they can convert to hypertables with Timescale-managed retention policies
and a columnstore on the two archive tables (`TASKQ_TIMESCALEDB_HYPERTABLES=true`, opt-in at the
`taskq migrate up` deploy step). The conversion mechanics, the DDL, and the retention-interplay
rules are [timescaledb.md](timescaledb.md)'s subject. This section is the **decision** and the
**day-2 operations**, built from the repo's own measured A/B runs
(`benchmarks/timescale_tradeoffs.py` and `benchmarks/timescale_compression.py`, results in
`benchmarks/results/timescale-*.json`; every number below is read off those artifacts).

### The mode dimension: three first-class storage modes

Every trade in this section sits on one dimension: the
**detected storage mode**. TaskQ detects it from the connected server (never from settings) —
`vanilla` (no extension installed), `timescale-apache` (extension installed, license `apache`),
or `timescale-tsl` (extension installed, full Timescale-license feature set) — and
`taskq doctor` leads every report with the detected mode and its capability consequences. The
full mode × capability matrix, cited from the detection code, is
[timescaledb.md's support matrix](timescaledb.md#the-three-storage-modes-the-support-matrix)
and mirrored in [deployment.md](deployment.md#storage-engine-plain-postgres-or-timescaledb).
The cells that matter to the decision framework below:

* **Compression exists in exactly one mode.** The columnstore — and therefore every compression
  number in this section (the 6.20x storage reduction, the 4.6x/9.3x cold-read wins, the
  decompression GUC prerequisite, the first-tick DML-decompression catch-up) — is
  **`timescale-tsl` only**. Under the `timescale-apache` license the server refuses every
  compression API (measured on the pinned `2.32.1-pg18` image), and `vanilla` has no extension
  at all: in both, the archive tables stay rowstore.
* **Policy-driven chunk-drop retention also exists in exactly one mode.** The retention
  policies — and therefore the policy floor, the faster drains, the first-run aged-tail drop,
  and the watermark gap — are **`timescale-tsl` only** too: the apache license refuses
  `add_retention_policy` alongside the compression APIs (measured on the pinned `2.32.1-pg18`
  image).
* **In `timescale-apache` and `vanilla`, retention is the row-level sweeps, full-range** —
  bounded batch deletes, `expire_at` honored exactly, the event-prune watermark kept on every
  deletion. The two modes differ in one cell only: the apache mode's hypertables (faster
  recent-history reads, chunk partitioning) with no policy machinery on top.

So when reading the decision table below: its "hypertable" column is the `timescale-tsl`
mode's behavior; if your server detects `timescale-apache`, take the table's *read* column
(where it cites hypertable reads — those hold, the partitioning is Apache-licensed) but the
*plain* column for every retention-drain and compression row.

### The decision table

| Your situation | Decision | The measured evidence |
|---|---|---|
| Archive below ~10,000 rows | **Stay plain.** | 10k is the smallest swept scale, and no measured advantage for the hypertable justifies the machinery there: the archive page is already 4.9× faster, but at that size it is single-digit milliseconds either way. Plain is the simplest machinery and keeps every row-exact deletion guarantee. |
| Big archive + read-heavy admin surfaces | **Hypertables win clearly.** | The admin archive tab's newest-first page at the 1M-job corpus: **8.6 ms vs 45.0 ms plain (~5.2×)** in the committed run (`timescale-tradeoffs.json`; plain p95 49.1 ms — the plain side carries the run-to-run spread, the hypertable side held 8.6 ms across runs). Since the retention-policy floor, the retention **drains run FASTER than plain**: event TTL 0.04 s vs 0.30 s (~6.8×), archive expiry 0.32 s vs 1.14 s (~3.6×). The columnstore shrinks archive storage **−84 % (6.18×)** on the 400k-row corpus. |
| Very high throughput fleets | **Mind the prune→archive move — it is a flat ~8× slower on the hypertable.** | Per 100k jobs moved: **4.5 s plain vs 35.9 s hypertable** at the 1M corpus. Scale-invariant above ~100k rows: the drain-total penalty is 7.8× at 100k, 8.0× at 400k, 8.1× at 2M, and the per-batch p50 carries the same ~8-9× at both 400k and 2M. The DELETE half of the move runs on the never-converted `jobs` table in both modes, so the entire penalty is the INSERT half — chunk routing and per-chunk index maintenance — which is inherent to the feature: no setting removes it. |
| Forensic-grade audit needs | **Read the guarantee gradient first.** | On hypertables, `expire_at` is honored **exactly inside chunk lifetime** (the expiry sweep stays row-exact there), but the aged end is **chunk-dropped silently, watermark-blind**: the policy advances no `pruned_through_id`, so a stale `watch_reclaims` cursor loses events with no gap signal — keep the cursor strictly inside `event_retention_period` (or one chunk interval, whichever is larger). The re-archive fold guard **can lose its witness**: "archived at most once" holds only while the archive chunk lives. And `job_attempts_archive`'s dropped cascade means **parentless attempt rows stay queryable up to one chunk interval** after the parent's chunk drops. Vanilla keeps all four guarantees; hypertables trade them for chunk-drop retention. |

Two write-path facts that do **not** decide the trade, but bound it: enqueue parity holds
(`enqueue_batch_fast` within ~3 % — `jobs` is plain in both modes), and the hypertable's
`job_events` insert pays ~6 %. There is no write cliff; the penalty that matters is the
prune→archive move in the third row.

### The shape of the scale curve: read/write mix decides, not scale

The scale sweep (10k / 100k / 400k / 2M archive rows, fresh identical container pair per scale)
measured both curves:

- **The read win exists from ~10k rows and decays slowly.** The archive tab's newest-first page
  is faster on the hypertable at **every** swept scale: 4.9× at 10k, 8.2× at 100k, 7.2× at 400k,
  3.2× at 2M. It never crosses over — it narrows.
- **The write penalty saturates at a flat ~8× above 100k rows.** The prune→archive drain-total
  penalty goes 4.9× at 10k → 7.8× → 8.0× → 8.1×, and the per-batch p50 sits at the same ~8-9×
  at both 400k and 2M. Above ~100k rows the penalty is a constant ratio, not a growing one.

So the decision above ~10k archive rows is **your read/write mix**: deployments whose admin
surfaces read recent history heavily win on the hypertable at any size; deployments that only
write the archive and rarely read it pay the flat insert tax for nothing. Live-table reads are
structurally untouched either way (`jobs` is never converted; the live pages measured at parity).
One recorded exception to re-check against your own fleet: the all-statuses count read 51.3 ms vs
14.1 ms on the hypertable engine at 1M — a planner artifact on a table that is plain in both
modes, so treat a count anomaly there with suspicion, not as an engine cost.

### Planning the enabling deploy

1. **Size the window for the constraint scans and the `migrate_data` copy together.** Both take
   `ACCESS EXCLUSIVE`: the copy rewrites existing rows into chunks, and before it runs the
   constraint surgery (the FK drop, the pkey drops, every `ADD CONSTRAINT ... UNIQUE`) each takes
   `ACCESS EXCLUSIVE` and full-scans its table to validate the uniqueness it asserts. On a big
   archive those scans are part of the deploy window, not a footnote to it.
2. **Deploy in a maintenance window when no worker archives.** The pkey drop and the unique add
   run one per transaction on the deploy connection's autocommit, and the migration advisory lock
   serializes migrators only — workers keep running through the whole conversion. Between a
   table's pkey drop and its unique add, that table holds no unique constraint on its id columns;
   a duplicate insert landing in that window makes every subsequent deploy fail on the unique add
   until the duplicates are removed by hand. The window is two adjacent statements — tiny and
   bounded, but not zero.
3. **Size the post-deploy window for the first policy run.** Every chunk older than the retention
   interval is drop-eligible the moment the enabling deploy finishes, so the first background
   policy run drops the whole aged tail in one sweep — potentially gigabytes of IO where vanilla
   mode expires the same rows gradually.
4. **Raise the decompression budget before relying on the columnstore.**
   `timescaledb.max_tuples_decompressed_per_dml_transaction` defaults to 100000, and at that
   default the archive-expiry sweep hard-errors on compressed chunks with
   `ConfigurationLimitExceededError` (one 10k-row expiry batch decompressed 356633
   tuples in the recorded run, whose image its own result file names). The deploy probes the setting and logs
   `hypertable-decompression-budget-at-default` when it sees the default — raise it (or set `0`
   = unlimited) server-wide, don't ignore the warning.
5. **Bounded runs convert anyway.** `migrate up --phase pre`, `--target`, and `--max-steps` all
   run the full hypertable work and re-register the policies when the flag is on: a run intended
   to apply one unrelated migration does the conversion too. Don't aim a bounded run at a
   fleet's schema casually.

### What to watch after enabling

- **The policy background jobs.** `timescaledb_information.jobs` carries one row per registered
  policy (`proc_name = 'policy_retention'`, plus the archive tables' compression-policy jobs);
  each row's `config` holds the `drop_after` / `compress_after` interval the last deploy
  registered. A policy that stops firing shows up as **chunk counts growing without bound on the
  aged end** — alert on chunk-count growth per hypertable
  (`timescaledb_catalog.chunk` joined on `hypertable_id`, or the friendlier
  `timescaledb_information.hypertables` view). Note the two failure shapes differ: a policy
  that is **paused** (`scheduled = false`) owns nothing — the row-level sweeps resume the
  aged end (row-exact, bounded batch deletes) instead of deferring to it — while a policy
  that is registered, scheduled, and failing on every run (the license-downgrade shape,
  `taskq doctor`'s storage-mode drift arm names it) still holds the floor and strands the
  aged end.
- **The sweeps' baseline changes shape after the policy-floor fix — read it as health, not
  breakage.** Above the floor the aged end belongs to the policy (silent, chunk-granular), so the
  event-TTL and archive-expiry sweeps' aged-end deleted counts fall toward zero and their
  durations collapse to the floor probe plus an empty-window index scan. "The expiry sweep
  deletes nothing" is the floor **working** on this mode — but it is not the ONLY zero, and the
  two must be told apart. On a compressed chunk, an expiry DELETE's **first execution can
  silently skip the qualifying rows that chunk holds** (deterministic,
  independent of `max_tuples_decompressed_per_dml_transaction` and of every
  `enable_dml_decompression`-family GUC: a probe with 40 qualifying rows — 12 in young chunks,
  28 in compressed ones — deleted 12 on the first execution, then 28 on the second, then 0;
  with the qualifying set entirely inside freshly compressed chunks the first tick deletes 0
  outright; the probe is a recorded measurement in
  `benchmarks/results/timescale-compression.json`'s `first_tick_probe` key, from
  `benchmarks/timescale_compression.py`, which also records the bare
  `DELETE WHERE expire_at < now` contrast — that shape deletes all 40 on the first execution).
  The mechanism is TimescaleDB's DML-decompression path trailing the chunk's
  compression state by one execution — the next sweep tick (the same statement, executed again)
  catches up, and there is no GUC workaround: `enable_dml_decompression = off` does not
  sidestep the lag, it hard-errors the delete. So a first-tick 0 on a compressed chunk can be
  this one-tick catch-up, while the floor's zero is the ZERO-DELETES-BECAUSE-NOTHING-QUALIFIED
  case. Distinguish them by counting what still qualifies: rows below the
  floor (the policy's) never appear in this count, so what it returns is the sweep's own
  work that did not happen yet (0 = the floor working; > 0 on a compressed chunk after a first
  0-tick = the catch-up; > 0 persisting across ticks = a stuck sweep, page):

  ```sql
  -- read drop_after from timescaledb_information.jobs.config (the policy's own horizon)
  SELECT count(*) FROM "{schema}".jobs_archive
  WHERE expire_at < statement_timestamp()
    AND finished_at >= statement_timestamp() - '{drop_after}'::interval;
  ```

  The signals that still mean what they
  meant are the stall families: `taskq_maintenance_leader_sweep_last_success_seconds` (a sweep
  that stops completing) and `taskq_maintenance_leader_sweep_timeouts_total` (batches aborted by
  deadlines). Watch those; do not alert on zero aged-end deletes.
- **The deploy-time decompression warning.** `hypertable-decompression-budget-at-default` in the
  deploy step's logs is the one configuration trap that fires later, at the first expiry batch on
  a compressed chunk — fix the GUC when you see it, not after the sweep pages you.

### Turning it back off

The symmetric disable path is wired into the CLI: `taskq migrate
disable-hypertables` (the CLI form of `disable_hypertables` in
`src/taskq/timescale.py`, the mirror of the deploy step's enable side). The
procedure and its semantics:

1. **Flip `TASKQ_TIMESCALEDB_HYPERTABLES=false` first** — the mirror of enable's gate. With the
   flag still true the command exits 1 with the remedy (the library-level gate is a zero-statement
   no-op; the CLI refuses to let a mistyped invocation look like a completed disable).
2. **Run the disable** under the same migration advisory lock context the enabling deploy used.
   It removes every registered retention and compression policy (refusing to swap tables under a
   live policy), then per hypertable, RENAME-FIRST: copies the rows into a restore heap and
   count-verifies the copy (this exercises the full read path — compressed chunks decompress —
   before any name moves), renames the hypertable to `{table}__hypertable_trash` (metadata-only:
   from that moment the rows exist in two places and the vanilla name is free), moves the
   migration-built vanilla table into place from the `{schema}__vanilla` scratch schema the
   **bundled migrations themselves build** — the restored pkeys, indexes, foreign keys, and
   defaults are the migrations' own output, never re-typed by hand — returns the rows FROM THE
   TRASH twin-verified against both copies, and only then drops the trash and the heap. The
   vanilla behaviors are restored idempotently: the bare primary keys reject duplicates again,
   the `job_attempts_archive → jobs_archive` cascade works again, and the event id sequence
   re-anchors past the restored maximum (forward-only, never backward; the re-anchor's one
   honest gap — an EMPTY restored table can re-issue an event id the prune watermark already
   claims — is stated in [timescaledb.md](timescaledb.md#turning-it-back-off)).
3. **A crashed run converges on re-run, structurally.** A crash at ANY swap stage leaves every
   row in at least two places, and the next disable's first act — before any `DROP SCHEMA
   CASCADE` — finishes every crashed table's move under the same count/twin verification: a
   stranded trash renames back, stranded copies are absorbed into the live table, and nothing
   holding a row whose live twin is missing is ever dropped. There is no hand-finishing step.
4. **Run it in a maintenance window when no worker archives anyway** — the same caveat the
   enabling deploy carries. Workers keep running through the whole disable (the advisory lock
   serializes migrators only); the rename-first swap returns the rows from the trash, so a row
   committed mid-swap lands in the trash and comes back — the copy window loses nothing — but
   the swap's locks and the widened-uniqueness edge (below) are sized for a quiet archive all
   the same. One loud refusal: rows the hypertable's widened uniqueness admitted (same id,
   different partition-column value) cannot come back into the restored table's bare primary
   key; the swap names the conflicts and stops rather than choosing which row survives.

Roll-forward semantics hold on both paths: the flag-off deploy issues zero statements and a
previously converted schema keeps its chunk retention at the last-registered intervals until a
disable run actually executes — nothing between the flip and the disable degrades a live fleet.

See [timescaledb.md](timescaledb.md) for the conversion DDL and the retention-interplay
rules; [configuration.md](configuration.md#archive-retention-and-expiry-schedule) for the
retention settings the chunk intervals and policies derive from.

---

## Related documentation

- [sweeps.md](sweeps.md): recurring passes — page/fan-out/recurse, keyset cursors, idempotency by role
- [retries.md](retries.md): retry policies, `start_to_close` vs `schedule_to_close`, classifier hooks
- [workers.md](workers.md): worker internals, concurrency model, `WorkerSettings` reference
- [jobs-clients.md](jobs-clients.md): enqueue/batch APIs, idempotency, dedup mechanics
- [actors.md](actors.md): `@actor` options, `unique_for`, sync actors, sub-job enqueuing
- [rate-limiting.md](rate-limiting.md): primitives, backends, reservations, queue-level strict caps
- [cron.md](cron.md): schedule registration, DST strategies, per-property dedup
- [managed-identities.md](managed-identities.md): credential providers, BYO connections, token rotation
- [deployment.md](deployment.md): production checklist, Kubernetes/systemd/Compose, scaling
- [observability.md](observability.md): OTel setup, metrics reference, error reporting
- [timescaledb.md](timescaledb.md): the hypertable opt-in, conversion mechanics, measured trade-offs
- [troubleshooting.md](troubleshooting.md): symptom-indexed diagnosis for everything above going wrong
