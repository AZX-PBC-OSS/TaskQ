# Configuration

TaskQ reads `TASKQ_*` environment variables through `dotenvmodel`. Use
`TaskQSettings.load()` for commands and `WorkerSettings.load()` for workers
rather than reading `os.environ` yourself. Embedded apps can pass settings
objects directly.

There are two settings classes:

- `TaskQSettings`: every command and the `TaskQ` client.
- `WorkerSettings`: adds worker-only fields.

For the full list of `TASKQ_*` variables with defaults, bounds, and
descriptions, see [Full Configuration Reference](configuration/reference.md).
This page explains how they load and behave.

## How settings resolve

`dotenvmodel` loads a cascade of `.env` files:

1. `.env` (committed base)
2. `.env.local` (local, never committed)
3. `.env.{ENV}` (for example `.env.production`)
4. `.env.{ENV}.local`

`ENV` defaults to `dev`. Later files win inside the file layer. Process
environment variables beat the files, which beat field defaults. Set
`DOTENV_OVERRIDE=true` to let files beat the process environment.

Blank values behave predictably:

- An empty non-optional number, boolean, duration, or DSN is treated as unset
  and falls back to the default. This includes auth and safety flags whose
  default is `true`.
- An empty optional variable resolves to `None`.
- Strings, secrets, and collections keep empty-string semantics.
- Durations accept seconds (`90`), human units (`1h30m`, `7d`), and ISO-8601
  (`PT5S`, `P120D`).
- DSNs accept single hosts, libpq comma-separated host lists, and Unix socket
  URLs.

`ENV` and the `DOTENV_*` knobs are read from the process environment or passed
to `load()` before any file is read. Setting them inside a `.env` file has no
effect on that load.

When `ENV=test`, `.env.local` and `.env.test.local` are skipped. Restore them
with `DOTENV_LOAD_LOCAL=true`.

Unknown `TASKQ_*` variables load silently so rolling deploys can carry extra
keys. `taskq doctor` scans the environment and `.env` files for names that
match no setting and suggests the closest real name. Run it as a deploy smoke
test.

## The zero convention

Several fields use `0` as a sentinel, and the meaning differs by family:

| Family | `0` means |
|---|---|
| statement cache size | cache disabled |
| statement cache lifetime | cache indefinitely |
| lock-wait budgets (`*_LOCK_TIMEOUT_MS`) | wait indefinitely server-side |
| deletion sweeps (`TASKQ_EVENT_RETENTION_PERIOD`, `TASKQ_KEYED_ROW_RECLAIM_PERIOD`, `TASKQ_DLQ_CLOSED_RETENTION_PERIOD`) | sweep disabled |
| workflow retention sweeps (`TASKQ_WORKFLOW_OUTBOX_RETENTION_PERIOD`, `TASKQ_WORKFLOW_STEP_CACHE_SWEEP_PERIOD`) | sweep disabled |
| prune and archive retention | archive or expire at the next sweep |
| `TASKQ_HEALTH_PORT` | bind an ephemeral port; unset is the real "off" |

A TaskQ-built pool still applies its per-query `command_timeout`, so a server
wait of `0` is bounded client-side. Prefer a large finite value.

## Postgres DSNs

| Variable | Default | Used for |
|---|---|---|
| `TASKQ_PG_DSN` | `postgresql://taskq:taskq@localhost:5432/taskq` | fallback for both role DSNs |
| `TASKQ_PG_DSN_DIRECT` | none | session-scoped work: dispatcher, heartbeat, slot pool, notify, leader, migrations, admin UI, doctor, workflow writes |
| `TASKQ_PG_DSN_POOLED` | none | transactional work: worker pool and CLI client commands |
| `TASKQ_PG_IS_POOLED` | `false` | declares that a DSN reaches a transaction-mode pooler |

A pooled-only configuration, with neither a base DSN nor a direct DSN, refuses
session-scoped operations instead of falling back to localhost.

Set `TASKQ_PG_IS_POOLED=true` when the pooled endpoint is a transaction-mode
pooler. TaskQ then disables the prepared-statement cache on every pool that
reaches the pooler and treats pooler remap errors as transient. Direct roles in
a real split keep their caches.

`TASKQ_PG_DIRECT_TLS=true` uses direct TLS instead of STARTTLS and requires an
explicit `sslmode=require`, `verify-ca`, or `verify-full` in the DSN.

`TASKQ_PG_TCP_KEEPALIVE` (default `true`) sets `SO_KEEPALIVE` on every Postgres
socket TaskQ owns.

## Pools and prepared statements

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_STATEMENT_CACHE_SIZE` | `512` | per-connection prepared-statement LRU. `0` disables it. |
| `TASKQ_MAX_CACHED_STATEMENT_LIFETIME` | `3600` | seconds before a cached statement expires. `0` means indefinitely. |
| `TASKQ_MAX_CACHEABLE_STATEMENT_SIZE` | `131072` | largest statement text asyncpg will prepare. The dispatch claim is about 20 KB. |
| `TASKQ_PG_POOLER_PREPARED_STATEMENTS` | `false` | keep caching across a pooler that tracks prepared statements (PgBouncer 1.21+ with `max_prepared_statements > 0`) |
| `TASKQ_POOL_MAX_INACTIVE_LIFETIME` | `300.0` | close idle connections after this many seconds, jittered by up to 25% per pool |
| `TASKQ_POOL_MIN_SIZE` | `auto` | keep a warm floor. `auto` is 1 for a static DSN and 0 with a credential provider. |
| `TASKQ_POOL_MAX_QUERIES` | `1000000` | queries a pooled connection serves before replacement |
| `TASKQ_PG_CONNECT_TIMEOUT` | `10.0` | per-host connect timeout |
| `TASKQ_DISPATCHER_POOL_SIZE` | `4` | dispatcher connections per worker |
| `TASKQ_HEARTBEAT_POOL_SIZE` | `4` | heartbeat connections per worker |
| `TASKQ_MAX_CONCURRENCY` | `8` | concurrent jobs per worker; worker pool is `int(max_concurrency * 1.5)` |

The statement-cache settings apply only to pools TaskQ builds. A pool you
create yourself must pass the same `create_pool` kwargs. The per-slot actor
pool caps its cache at 32 entries to bound memory.

## Worker timing and leases

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_HEARTBEAT_INTERVAL` | `10.0` | seconds between heartbeat ticks |
| `TASKQ_HEARTBEAT_COMMAND_TIMEOUT` | `2.0` | per-query and per-tick budget for the heartbeat |
| `TASKQ_LOCK_LEASE` | `60.0` | seconds before an unrenewed job lock is reclaimed |
| `TASKQ_LEADER_LEASE` | `40.0` | seconds before the maintenance leader lease lapses |
| `TASKQ_MAX_HEARTBEAT_FAILURES` | `3` | consecutive failures before the worker isolates and exits |
| `TASKQ_LEADER_ENABLED` | `true` | run leader election and leader-gated maintenance |
| `TASKQ_LEADER_WAKE_JITTER` | `0.25` | random delay before a waking follower re-runs election |
| `TASKQ_WORKFLOWS_ENABLED` | `true` | run workflow sweeps and execute workflow bodies |

The lease must cover the worst failed-beat cascade:

```text
lock_lease >= max(heartbeat_interval, heartbeat_command_timeout)
              + (max_heartbeat_failures + 1)
                * (heartbeat_interval + heartbeat_command_timeout)
```

At the defaults that is 58 s against a 60 s lease. The loader refuses a lease
below it. `TASKQ_LEADER_LEASE` is never honored below four heartbeat intervals.

`TASKQ_LEADER_ENABLED=false` is for replicas that process jobs only. Keep at
least one leader per schema, or recovery sweeps, promotion, cron, and pruning
stop.

## Run-time limiter and command timeouts

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_DISPATCHER_COMMAND_TIMEOUT` | `5.0` | per-query timeout for dispatcher and leader connections, the deadline around each one-second leader-loop iteration, each `leader.stranded_jobs` read, and the floor of the bounded leader sweep tick deadline, and the bound on a dispatched workflow attempt's own pool checkouts |
| `TASKQ_SLOT_COMMAND_TIMEOUT` | unset | per-statement timeout for the per-slot pool; unset means unbounded |
| `TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS` | `5000.0` | bounded wait for the max-pending advisory lock |
| `TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS` | `5000.0` | bounded wait for the unique-for lock |
| `TASKQ_IDEMPOTENCY_LOCK_TIMEOUT_MS` | `5000.0` | bounded wait for an idempotency-key conflict |
| `TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` | `5000.0` | bounded wait for a token-bucket row lock |
| `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS` | `5000.0` | bounded wait for a sliding-window admission lock |
| `TASKQ_MAX_RETRY_BACKOFF` | `24h` | global cap on retry delay |
| `TASKQ_DISPATCH_OVERSAMPLE` | `2` | candidate multiplier per actor in the dispatch query |

At default watchdog settings, `TASKQ_DISPATCHER_COMMAND_TIMEOUT` must stay
below 9 s: the watchdog load check requires `timeout + period < max(period x
watchdog_tick_grace_factor, watchdog_stale_floor)` for the period-1 leader loops
(`scheduled_wake`, `cron`), for each `leader.stranded_jobs` read (`period =
TASKQ_STRANDED_JOBS_INTERVAL`), and for the leader sweep loop (`leader.sweep`,
with `period = TASKQ_SWEEP_INTERVAL`). If raising the timeout or lowering
`TASKQ_STRANDED_JOBS_INTERVAL` or `TASKQ_SWEEP_INTERVAL` makes that gap reach
the budget, adjust `TASKQ_WATCHDOG_STALE_FLOOR` or
`TASKQ_WATCHDOG_TICK_GRACE_FACTOR` so the budget covers it. Each
`leader.stranded_jobs` read is wrapped in this timeout, and the sweep loop's
whole-tick deadline is always derived from that staleness budget arithmetic
(never below this timeout, reserving the trailing sleep and the cancellation
unwind), so slow dependencies cannot push either loop past the stale-loop
detector.

Lock-budget exhaustion maps to typed errors: `MaxPendingLockTimeoutError`,
`UniqueForLockTimeoutError`, `IdempotencyKeyLockTimeoutError`. Rate-limit
budget exhaustion is an admission denial, not a failure.

## Sweeps, prune, and retention

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_SWEEP_INTERVAL` | `30.0` | leader sweep loop period |
| `TASKQ_EVENT_WRITER_BATCH_SIZE` | `100` | rows per committed event-writer batch |
| `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` | `1750` | server-side timeout per batch |
| `TASKQ_SWEEP_DRAIN_BATCHES` | `8` | batches a sweep may run per tick |
| `TASKQ_SWEEP_BREAKER_WINDOW_SECS` | `600.0` | rolling window for the batch-size breaker |
| `TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY` | `2.0` | trailing-watermark margin for the crash-reclaim feed |
| `TASKQ_QUEUE_DEPTH_INTERVAL` | `15.0` | queue-depth and backlog sampler period |
| `TASKQ_STRANDED_JOBS_INTERVAL` | `60.0` | stranded-jobs detector period |
| `TASKQ_EVENT_RETENTION_PERIOD` | `7d` | `job_events` retention; `0` disables the sweep |
| `TASKQ_KEYED_ROW_RECLAIM_PERIOD` | `1h` | idle age for reclaiming keyed rows |
| `TASKQ_PRUNE_RETENTION_SUCCEEDED` | `30d` | hot-table dwell before archive |
| `TASKQ_PRUNE_RETENTION_FAILED` | `90d` | hot-table dwell for failed rows |
| `TASKQ_PRUNE_RETENTION_CANCELLED` | `30d` | hot-table dwell for cancelled rows |
| `TASKQ_PRUNE_RETENTION_ABANDONED` | `90d` | hot-table dwell for abandoned and crashed rows |
| `TASKQ_PRUNE_SCHEDULE_UTC` | `03:00` | daily prune time |
| `TASKQ_PRUNE_BATCH_SIZE` | `10000` | rows deleted per batch |
| `TASKQ_ARCHIVE_RETENTION_PERIOD` | `365d` | how long `jobs_archive` keeps rows |
| `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC` | `04:00` | daily archive expiry time |
| `TASKQ_DLQ_CLOSED_RETENTION_PERIOD` | `90d` | closed dead-letter episode retention |

Prune retention uses the opposite polarity from deletion sweeps: `0` archives
immediately at the next sweep. See [Maintenance sweeps](maintenance-sweeps.md)
and [Scaling](scaling.md).

### Storage planning and hot-table retention

The 1.0 defaults are a deliberate triage balance: succeeded and cancelled rows
stay hot for 30 days, failed and abandoned rows for 90 days (the abandoned
knob also governs crashed), and archive retention is 365 days. The daily prune
sweep does not delete terminal jobs: it moves `jobs` and `job_attempts` rows
into `jobs_archive` and `job_attempts_archive`, preserving job and attempt
history. On vanilla Postgres, a separate archive-expiry sweep hard-deletes
`jobs_archive` rows when their `expire_at`, stamped as archive time plus
`TASKQ_ARCHIVE_RETENTION_PERIOD`, passes, cascading their archived attempts.
TimescaleDB Apache mode runs the same row-level `expire_at` expiry. Because a
converted schema drops the `job_attempts_archive` to `jobs_archive` foreign key,
the expiry sweep drains each expired parent's attempts in bounded batches and
removes the parent only once its attempts are gone, then runs a bounded keyset
cleanup for any pre-existing orphan attempts (see
[Parentless archive attempts](timescaledb.md#parentless-archive-attempts)).
TimescaleDB TSL retention policies use the archive tables' partition timestamps
instead and can drop archived jobs before that stamp (see
[TimescaleDB](timescaledb.md#retention-under-policies)). Event
history is not archived: an archived job keeps its job and attempt rows but
not its event log (see [Admin UI](admin-ui.md#jobs)).

The primary dispatch and wake claim indexes are partial on the active
statuses (`pending`, `scheduled`, `running`), so how deep terminal history
stacks in `jobs` changes neither claim semantics nor the claim working set.
What terminal depth does cost:

- **Heap and VACUUM footprint.** Every day of retention keeps roughly a day's
  terminal throughput in the hot tables, so 30 days at 100k jobs per day is
  about 3M rows. The storage tuning (`fillfactor = 80`, bounded autovacuum
  thresholds) keeps vacuum steady under churn, but retained history still
  consumes heap space and adds to the table VACUUM must maintain.
- **All-row metadata and tag indexes.** `jobs_metadata_gin_idx` and
  `jobs_tags_gin_idx` index every row including terminal ones, so metadata and
  tag filtering grows with history depth, not with active work.
- **Filter and count scans.** `list_jobs` filters over `jobs`, with any
  query timeout its pool configures. The Admin `/jobs` page filters
  and counts over it under explicit read deadlines. Sparse filters and
  substring search scan through more terminal rows as history deepens; the
  Admin deadlines and 1,000-row count cap bound its response, not the scan.
- **DDL lock windows.** Transactional index builds on `jobs` can block
  writes for longer as the table grows.

Three couplings matter when you shorten hot retention:

- **`idempotency_key` deduplication lasts only while the row is hot.** The
  uniqueness index is a partial index over `jobs`, so a key stops colliding
  once the prune sweep moves its row to the archive. Hot dwell is the dedup
  window (see [Idempotency keys](jobs-clients.md#idempotency_key)).
- **Pruning cascades into `job_events`.** `job_events.job_id` references
  `jobs(id) ON DELETE CASCADE` and there is no event archive. Pruning a
  terminal job deletes its events and advances the `job_events_prune_state`
  watermark. A hot dwell below `TASKQ_EVENT_RETENTION_PERIOD` (7 days by
  default) therefore deletes that job's narration before the ordinary event-age
  window. In every storage mode, a resumed or live-tail `watch_reclaims` or
  `watch_events` cursor strictly behind the watermark fails with
  `EventRetentionGapError` (see
  [Lifecycle events](lifecycle-events.md)).
  TimescaleDB TSL chunk drops are a third retention path: they do not advance
  the watermark, so they can additionally drop events silently without that
  error (see [TimescaleDB](timescaledb.md#retention-under-policies)).
- **Per-actor `retention_days` overrides.** The `retention_days` entry in
  `actor_config.metadata` shortens hot dwell for one actor below the global
  knobs, with `0` archiving its terminal jobs at the next sweep. That actor's
  events cascade then too, regardless of the global event window.

### A lower hot-table footprint preset

For high-throughput fleets that triage in the fast surfaces and rarely audit
successes older than a day, export these settings into the worker environment:

```bash
export TASKQ_PRUNE_RETENTION_SUCCEEDED=24h
export TASKQ_PRUNE_RETENTION_CANCELLED=24h
export TASKQ_PRUNE_RETENTION_FAILED=7d
export TASKQ_PRUNE_RETENTION_ABANDONED=7d
export TASKQ_EVENT_RETENTION_PERIOD=24h
export TASKQ_ARCHIVE_RETENTION_PERIOD=365d
```

This lowers the hot-table footprint only. `TASKQ_ARCHIVE_RETENTION_PERIOD`
stays at 365 days, so `jobs_archive` and `job_attempts_archive` can remain the
dominant total-storage cost. The preset sets
`TASKQ_EVENT_RETENTION_PERIOD=24h` to match the shortest hot dwell, aligning
the ordinary event-age window with terminal-parent pruning. Keep
`watch_reclaims` and `watch_events` cursors inside that 24-hour window: a
cursor that falls behind can lose events. In every storage mode,
watermark-visible deletions report that loss to resumed or live-tail cursors as
`EventRetentionGapError`; TimescaleDB TSL chunk drops do not advance the
watermark and can additionally lose them silently. Per-actor
`retention_days` overrides can still cascade one actor's events earlier than
either window.

## Cron and schedules

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_CRON_TICK_LIMIT` | `100` | schedules one tick selects and fires |
| `TASKQ_CRON_CATCH_UP_WINDOW` | `1h` | how far back missed fires are caught up |
| `TASKQ_CRON_AUTO_DISABLE_THRESHOLD` | `3` | consecutive failures before auto-disable |
| `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` | `5.0` | per-call deadline for a payload factory |
| `TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS` | `4000` | statement timeout per batch of a foreground schedule drain |

A catch-up burst larger than `TASKQ_CRON_TICK_LIMIT` drains across ticks
instead of in one transaction. Only the leader plans ticks, so the limit does
not scale with replica count.

## Rate limits and keyed state

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED` | `true` | fall back to Postgres when Redis fails |
| `TASKQ_MAX_KEYED_RESERVATIONS` | `10000` | in-memory guardrail per process |
| `TASKQ_MAX_KEYED_RATE_LIMITS` | `10000` | in-memory guardrail per process |
| `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY` | warn | boot policy when reservation rows cannot serve their cap |

The keyed guardrails are per process and do not scale with replica count. Redis
-backed limiters require `TASKQ_REDIS_URL`, and the worker refuses to start
without it.

## Health, metrics, and logging

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_HEALTH_ENABLED` | `true` | health server on the Unix socket and optional TCP port |
| `TASKQ_HEALTH_SOCKET_PATH` | `/tmp/taskq_health.sock` | Unix socket path; give each process a unique path |
| `TASKQ_HEALTH_HOST` | `0.0.0.0` | bind host for the TCP and metrics listeners |
| `TASKQ_HEALTH_PORT` | none | TCP health listener; unset means none |
| `TASKQ_HEALTH_TOKEN` | empty | bearer token for the admin and supervisor health routes |
| `TASKQ_HEALTH_REQUIRE_TOKEN` | `true` | fail closed without a token outside dev, in `taskq ui serve` and the workgroup supervisor only |
| `TASKQ_HEALTH_PG_PING_TIMEOUT` | `0.2` | readiness ping budget |
| `TASKQ_HEALTH_TASKS_ENABLED` | `false` | privileged `/tasks` stack dump on the Unix socket |
| `TASKQ_METRICS_PORT` | none | Prometheus scrape listener; off until set |
| `TASKQ_LOG_FORMAT` | `json` | `json` or `console` |
| `TASKQ_LOG_LEVEL` | `INFO` | logger level |
| `TASKQ_LOG_EVENTS_LEVEL` | `info` | operational event stream: `info`, `warning`, `off`, `debug` |

The standalone worker's health and metrics listeners are unauthenticated:
`TASKQ_HEALTH_REQUIRE_TOKEN` is enforced by `taskq ui serve` and the workgroup
supervisor, not by a worker's own listeners. Leave `TASKQ_HEALTH_PORT` and
`TASKQ_METRICS_PORT` unset, or reach them only over the pod network.

## Shutdown and until-idle

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_CANCELLATION_GRACE_PERIOD` | `30.0` | cooperative cancel phase |
| `TASKQ_CLEANUP_GRACE_PERIOD` | `10.0` | forced cancel cleanup |
| `TASKQ_ISOLATE_KILL_GRACE` | `2.0` | SIGTERM to SIGKILL window for isolated actors |
| `TASKQ_IDLE_SETTLE_WINDOW` | `2.0` | quiet time before a drain declares itself done |
| `TASKQ_IDLE_POLL_INTERVAL` | `1.0` | drain monitor poll period |
| `TASKQ_IDLE_MAX_RUNTIME` | unset | maximum wall-clock drain time |

Your platform's stop grace must cover cancellation, cleanup, and the roughly
42 s bounded pool-close tail, plus 5 s of rate-limit cleanup. The default model
comes to about 87 s; add `TASKQ_ISOLATE_KILL_GRACE + 2 s` when isolated actors
are registered. A 100 s worker grace and 120 s platform grace cover it with
margin.

## Watchdog

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_WATCHDOG_ENABLED` | `true` | enable the in-worker detectors |
| `TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET` | `5.0` | warning threshold for event-loop lag |
| `TASKQ_WATCHDOG_LOOP_LAG_BUDGET` | `30.0` | terminal lag threshold; the watchdog exits |
| `TASKQ_WATCHDOG_TICK_GRACE_FACTOR` | `5.0` | multiplier on a loop's period before its tick is stale |
| `TASKQ_WATCHDOG_STALE_FLOOR` | `10.0` | minimum staleness budget |

The watchdog exists so a wedged worker is restarted rather than serving slowly.
Raise the budgets only after proving the host is not overloaded.

## Admin and SSO settings

Admin settings are documented in [Admin UI](admin-ui.md) and include the bind
address and port, polling interval, action opt-ins, SSE limits, framing policy,
cookie security, health token, and workflow surface switch.

SSO settings use `TASKQ_OIDC_*` and `TASKQ_SAML_*` prefixes. They stay
environment-backed even when the admin router receives programmatic settings.
See [SSO](sso.md).

`TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` (default `30`) drives the admin orphan
banner, the `taskq_queue_live_workers` gauge, the stranded-jobs detector, and
the leader's watchdog verdict. It must be comfortably larger than
`TASKQ_HEARTBEAT_INTERVAL`.

## Validation rules

The settings loader refuses configurations that would break safety:

| Rule | Why |
|---|---|
| `lock_lease` covers the failed-beat cascade | a dead worker's jobs must not look running past recovery |
| `lock_lease` exceeds `watchdog_loop_lag_budget + heartbeat_interval` | a stalled loop must die before its leases expire |
| `cancellation_grace + cleanup_grace < lock_lease` | a cancelling row must finish inside its lease |
| `TASKQ_DISPATCHER_COMMAND_TIMEOUT + period <` each bounded leader loop's staleness budget (`period` is 1.0 s for `scheduled_wake`/`cron`, `TASKQ_STRANDED_JOBS_INTERVAL` for `leader.stranded_jobs`, and `TASKQ_SWEEP_INTERVAL` for `leader.sweep`) | a timeout-capped iteration, sampler read, or sweep tick must not trip the stale-loop detector |
| `TASKQ_POOL_MIN_SIZE` is not above a pool's ceiling | asyncpg would refuse the pool |
| a non-zero pool floor with a credential provider | a maintained floor cannot rotate |
| `TASKQ_PG_DIRECT_TLS` has an explicit strict `sslmode` | avoid a silent STARTTLS fallback |

A failed load names the setting and the arithmetic.

## Derived values

These are computed, not configured:

| Value | Formula |
|---|---|
| `worker_pool_size` | `int(max_concurrency * 1.5)` |
| slot pool size | `max_concurrency + 1`, only with a loop-scope connection and `max_concurrency > 1` |
| resolved direct DSN | `TASKQ_PG_DSN_DIRECT`, else `TASKQ_PG_DSN` |
| resolved pooled DSN | `TASKQ_PG_DSN_POOLED`, else `TASKQ_PG_DSN`, else the direct DSN |
| dispatcher command timeout | raised when an admission lock budget needs a wider client bound (`budget / 0.8`) |
| client pool command timeout | raised with a widened schedule-drain or lock budget |

## PgBouncer topology

The supported split:

- `TASKQ_PG_DSN_DIRECT` points at Postgres directly. It carries the
  dispatcher, heartbeat, slot, notify, and leader connections, plus migrations,
  the admin UI, doctor, and workflow writes.
- `TASKQ_PG_DSN_POOLED` may point at a transaction-mode PgBouncer. It carries
  only the worker pool.
- `TASKQ_PG_IS_POOLED=true` declares the topology so TaskQ turns off prepared
  statements on pooler-facing pools.

Do not route session-scoped work through transaction pooling. `LISTEN` and
advisory locks break when the server connection changes underneath them.

## Programmatic settings

Three building blocks cover embedded use:

- `TaskQSettings.load_from_dict({...})` takes environment-variable spellings
  and reads nothing else. The result is loaded and validated.
- `TaskQSettings.load_with_overrides({...})` takes field names, resolves the
  normal cascade first, and applies the overrides on top. Unknown names raise
  `ValueError`.
- `is_loaded` is `True` after any load. Surfaces that accept a settings object
  refuse an unloaded instance.

Surfaces that accept `settings=`:

| Surface | Guide |
|---|---|
| `TaskQ(...)` | [Jobs and clients](jobs-clients.md) |
| `taskq.web.admin.create_router(...)` | [Admin UI](admin-ui.md) |
| `taskq.web.progress.create_router(...)` | [Progress](progress.md) |
| `taskq.web.runs.create_router(...)` | [Run review, decisions, and actor lineage](run-review-and-lineage.md) |

A surface also accepts a plain mapping of field names, resolved through
`load_with_overrides`, or `None` to keep the environment cascade. Explicit
keyword arguments (`dsn=`, `schema=`, `redis_url=`) outrank injected fields.

## Starting configurations

| Profile | Workers | `max_concurrency` | Postgres connections |
|---|---|---|---|
| Small | 2 | 4 | 34 |
| Medium | 5 | 8 | 112 |
| Large | 10 | 16 | 342 |

Add your application's own pools and the rolling-deploy peak. See
[Scaling](scaling.md).

A production `.env` starting point:

```bash
TASKQ_PG_DSN_DIRECT=postgresql://user:pass@db.internal:5432/mydb
TASKQ_PG_DSN_POOLED=postgresql://user:pass@pgbouncer.internal:6432/mydb
TASKQ_PG_IS_POOLED=true
TASKQ_SCHEMA_NAME=taskq
TASKQ_REDIS_URL=redis://redis.internal:6379/0

TASKQ_MAX_CONCURRENCY=16
TASKQ_DEFAULT_START_TO_CLOSE=5m

TASKQ_ENVIRONMENT=production
TASKQ_ADMIN_UI_REQUIRE_AUTH=true
TASKQ_HEALTH_REQUIRE_TOKEN=true
TASKQ_HEALTH_TOKEN=replace-with-a-secret

TASKQ_METRICS_PORT=9100
TASKQ_LOG_FORMAT=json
```

## Extending settings

Subclass `TaskQSettings` or `WorkerSettings` to add application fields. The
subclass inherits the `TASKQ_` prefix, so a field named `stripe_api_key` loads
from `TASKQ_STRIPE_API_KEY` through the same cascade:

```python
from dotenvmodel import Field

from taskq.settings import WorkerSettings


class AppSettings(WorkerSettings):
    stripe_api_key: str = Field(description="Stripe secret key")
    sentry_dsn: str | None = Field(default=None)


settings = AppSettings.load_from_dict({"TASKQ_STRIPE_API_KEY": "sk_test_123"})
print(settings.stripe_api_key, settings.sentry_dsn)
```

`AppSettings.load()` applies every `TASKQ_*` validation rule to the inherited
fields. Additional fields follow dotenvmodel's own resolution and `.env`
cascade. Do not read `os.environ` directly in application code; pass the loaded
settings object where it is needed.

## Related documentation

- [Full Configuration Reference](configuration/reference.md): every `TASKQ_*`
  variable, its default, and its bounds.
- [Deployment](deployment.md): applying these settings in containers.
- [Operations](ops.md): how the settings behave in practice.
- [CLI](cli.md): flag-level overrides.
- [Managed identities](managed-identities.md): credential providers and reload.
