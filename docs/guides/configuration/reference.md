# Configuration Reference

Every TaskQ setting is an environment variable with the `TASKQ_` prefix. This
page lists what each one changes, its default, and the bounds the loader
enforces. Use it when you need a specific knob;
[Configuration](../configuration.md) explains how the loader combines files,
the process environment, and defaults.

## How to read this page

- **Environment Variable** is the name you export or put in a `.env` file.
- **Field** is the setting's name on the class that owns it. Most rows are
  worker settings: `WorkerSettings` subclasses `TaskQSettings` and owns the
  worker-only leaves, so load those with
  `WorkerSettings.load_with_overrides({"field": value})`. A leaf that lives on
  `TaskQSettings` loads through `TaskQSettings.load_with_overrides(...)` too.
  The 21 SSO rows belong to the separate `OIDCSettings` and `SAMLSettings`
  models: read them as `settings.oidc.field` and `settings.saml.field`, and
  see [SSO](../sso.md).
- **Default** is the shipped value. `unset` means there is no value until you
  provide one, and `empty` means an empty string.
- **Bounds / Notes** holds the fixed limits and the related settings a value
  has to agree with.
- Durations accept plain seconds (`90`), unit suffixes (`1h30m`, `7d`), or
  ISO-8601 (`PT5S`). Booleans accept `true`, `false`, `1`, and `0`.

A value outside its bounds stops the load with an error that names the
variable. When several settings disagree, the loader reports all of the
conflicts at once.

## Client and worker scope

The following settings make up the field allowlist of a `TaskQ(settings={...})`
mapping:

- connection source: `pg_dsn`, `pg_dsn_direct`, `pg_dsn_pooled`, `schema_name`
- Redis: `redis_url`, `redis_protocol`
- enqueue lock budgets: `max_pending_lock_timeout_ms`,
  `unique_for_lock_timeout_ms`, `idempotency_lock_timeout_ms`
- pool and TLS tuning: `pg_direct_tls`, `pg_is_pooled`,
  `pg_pooler_prepared_statements`, `statement_cache_size`,
  `max_cached_statement_lifetime`, `max_cacheable_statement_size`,
  `pool_max_inactive_lifetime`, `pool_max_queries`, `pg_connect_timeout`,
  `pool_min_size`, `pg_tcp_keepalive`
- client behaviour: `idempotency_key_max_bytes`, `queues_strict`,
  `actor_defaults`, `schedule_drain_statement_timeout_ms`,
  `admin_worker_liveness_seconds`

A mapping that names anything else fails at construction, so a typo is caught
before a connection opens. The same list bounds what an environment-only
client reads, but each client takes its configuration differently:

- **`TaskQ()` with no arguments** resolves the pool, TLS, lock-budget, and
  client-behaviour fields above, plus `TASKQ_SCHEMA_NAME`, from the process
  environment and the `.env` cascade. It does not read `TASKQ_PG_DSN`,
  `TASKQ_PG_DSN_DIRECT`, or `TASKQ_PG_DSN_POOLED`: pass `dsn=`, `pool=`, or
  `pool_factory=`, or construction raises
  `ValueError: TaskQ requires one of 'dsn', 'pool' or 'pool_factory'`.
  `TASKQ_REDIS_URL` is read only when a `redis_provider` supplies the broker;
  pass `redis_url=` or `redis_client=` otherwise. A malformed unrelated
  variable such as `TASKQ_ADMIN_PORT` cannot fail this path.
- **`TaskQ(settings={...})`** checks the mapping against the client field names
  above and raises `ValueError` for an unsupported field.
- **`JobsClient(backend, settings=...)`** takes a whole `TaskQSettings` and
  reads the client fields it needs from it, including
  `idempotency_key_max_bytes`, `queues_strict`, `actor_defaults`, `schema_name`,
  `redis_url`, `redis_protocol`, and `admin_worker_liveness_seconds`. It applies
  no field allowlist.
- **`ActorsClient(pool, schema="taskq")`** takes an already-open pool and a
  schema name. It accepts no settings object and reads no variable.

The remaining settings belong to the worker, the CLI, the admin UI, the
workgroup supervisor, or a migrations command. One belongs to the example
trigger app: `TASKQ_ADMIN_URL` builds the redirect URLs `examples/app.py`
returns, while the trigger app's bind address and port come directly from
its uvicorn command in `examples/docker-compose.yml`. The
worker still validates every setting it loads, including the admin ones, but
it takes no action on them.

## Core and PostgreSQL

These four settings decide where TaskQ stores its data.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_PG_DSN` | `pg_dsn` | DSN | `postgresql://taskq:taskq@localhost:5432/taskq` | fallback for both role DSNs | Base connection string. A role DSN falls back to this one when it is unset. |
| `TASKQ_PG_DSN_DIRECT` | `pg_dsn_direct` | DSN | unset | required by the worker | Session-scoped endpoint for the dispatcher, heartbeat, slot pool, LISTEN connection, leader connections, migrations, admin UI, doctor, and workflow writes. Keep it off a transaction-mode pooler. |
| `TASKQ_PG_DSN_POOLED` | `pg_dsn_pooled` | DSN | unset | may point at a transaction-mode pooler | Endpoint for short transactions: the worker pool and the CLI client commands. |
| `TASKQ_SCHEMA_NAME` | `schema_name` | str | `taskq` | SQL identifier, 63 characters at most | Schema that holds every TaskQ table. It also forms the name of each NOTIFY channel. |

## Connection Pooling and Poolers

TaskQ builds its own pools from these sizes and transport settings. A pool you
create yourself needs the same `create_pool` keyword arguments; see
[Jobs and clients](../jobs-clients.md).

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_PG_IS_POOLED` | `pg_is_pooled` | bool | `false` | needed by the next row | Declares that the pooled DSN reaches a transaction-mode pooler such as PgBouncer with `pool_mode=transaction`, RDS Proxy, or Supavisor. TaskQ then keeps prepared statements off every pool that reaches it. |
| `TASKQ_PG_POOLER_PREPARED_STATEMENTS` | `pg_pooler_prepared_statements` | bool | `false` | requires `TASKQ_PG_IS_POOLED=true` | Turns the prepared-statement cache back on across a pooler that tracks server-side statements, such as PgBouncer 1.21 or newer with `max_prepared_statements` set. |
| `TASKQ_PG_DIRECT_TLS` | `pg_direct_tls` | bool | `false` | every dialled DSN needs `sslmode=require`, `verify-ca`, or `verify-full` | Connects with TLS from the first byte (PostgreSQL 17 and newer) instead of upgrading a plaintext connection with STARTTLS. |
| `TASKQ_PG_CREDENTIAL_PROVIDER` | `pg_credential_provider` | str | unset | `module:attr` | Reference to a `PgCredentialProvider`: an instance, a zero-argument factory, or the class itself. |
| `TASKQ_STATEMENT_CACHE_SIZE` | `statement_cache_size` | int | `512` | `>= 0`; `0` disables the cache | Entries in asyncpg's per-connection prepared-statement cache. |
| `TASKQ_MAX_CACHED_STATEMENT_LIFETIME` | `max_cached_statement_lifetime` | int | `3600` | `>= 0`, seconds; `0` means no expiry | How long a prepared statement stays in the cache. |
| `TASKQ_MAX_CACHEABLE_STATEMENT_SIZE` | `max_cacheable_statement_size` | int | `131072` | `>= 1024`, bytes | Longest statement text asyncpg will prepare and cache. |
| `TASKQ_POOL_MAX_INACTIVE_LIFETIME` | `pool_max_inactive_lifetime` | float | `300.0` | `>= 0.0`, seconds | Closes a connection that has been idle this long. Each pool varies it by up to 25 percent in either direction, so a fleet does not recycle in step. |
| `TASKQ_POOL_MAX_QUERIES` | `pool_max_queries` | int | `1000000` | `>= 1` | Queries one pooled connection serves before the pool replaces it. |
| `TASKQ_PG_CONNECT_TIMEOUT` | `pg_connect_timeout` | float | `10.0` | `>= 1.0`, seconds | Connect timeout per host. asyncpg's own default is 60 seconds. |
| `TASKQ_POOL_MIN_SIZE` | `pool_min_size` | str | `auto` | `auto` or an integer `>= 0`; must fit every pool ceiling; `0` or `auto` when a credential provider is set | Connections each pool keeps warm. `auto` resolves to 1 for a static DSN and 0 when a credential provider is active. |
| `TASKQ_PG_TCP_KEEPALIVE` | `pg_tcp_keepalive` | bool | `true` | | Sets `SO_KEEPALIVE` on every Postgres socket TaskQ owns. |
| `TASKQ_DISPATCHER_POOL_SIZE` | `dispatcher_pool_size` | int | `4` | `>= 1` | Connections in the dispatcher pool, which bypasses a pooler. |
| `TASKQ_HEARTBEAT_POOL_SIZE` | `heartbeat_pool_size` | int | `4` | `>= 1` | Connections in the heartbeat pool, which bypasses a pooler. |
| `TASKQ_DISPATCHER_COMMAND_TIMEOUT` | `dispatcher_command_timeout` | float | `5.0` | `>= 1.0`, seconds; must stay under the bounded leader-loop staleness budget | Per-query timeout for dispatcher and leader connections, the deadline around each one-second leader-loop iteration, the bound on each `leader.stranded_jobs` read (one per `TASKQ_STRANDED_JOBS_INTERVAL`), the floor of the whole-tick deadline for `leader.sweep` (always derived from the configured `sweep_interval`, `watchdog_tick_grace_factor`, and `watchdog_stale_floor`, reserving the trailing sleep and the cancellation unwind inside that staleness budget), the bound on a dispatched workflow attempt's own pool checkouts, and the checkout bound for immediate, pre-terminal, crash, transactional, and background job-progress flushes. When the configured watchdog staleness budget leaves room beyond the progress coalesce interval, the background flush tick is also clamped inside that budget so a hung pool or statement cannot get a healthy worker force-exited. Configurations without that room still bound the tick by this timeout, but do not carry the watchdog non-staleness guarantee. |
| `TASKQ_SLOT_COMMAND_TIMEOUT` | `slot_command_timeout` | float | unset | `>= 1.0`, seconds; unset means no statement timeout | Statement timeout for the slot pool, the connections actors run on when `max_concurrency` is above 1. |
| `TASKQ_RELOAD_INTERVAL` | `reload_interval` | float | unset | `> 0`, seconds | Rebuilds every provider-backed pool and connection on a fresh credential at this cadence, with no external signal. SIGHUP runs the same path. |
| `TASKQ_RELOAD_FACTORY_TIMEOUT` | `reload_factory_timeout` | float | `30.0` | `> 0`, seconds | Deadline for each factory call during a credential reload or a pool open at startup. |

## Redis and Broker

Redis carries progress fanout and the default rate-limit buckets. TaskQ runs
without it, but real-time progress needs it.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_REDIS_URL` | `redis_url` | DSN | unset | | Redis endpoint. Required for real-time progress fanout and for Redis-backed rate limits. |
| `TASKQ_REDIS_PROTOCOL` | `redis_protocol` | enum | unset | `2` or `3` | Wire protocol. Unset keeps any `?protocol=` in the URL, or redis-py's RESP3 default. |
| `TASKQ_REDIS_CREDENTIAL_PROVIDER` | `redis_credential_provider` | str | unset | `module:attr` | Reference to a `RedisCredentialProvider` for rotating Redis credentials. |

## Worker Concurrency and Leases

These settings set how many jobs one worker runs at once, which queues it
serves, and how long its locks survive a crash.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_MAX_CONCURRENCY` | `max_concurrency` | int | `8` | `>= 1` | Upper bound on jobs one worker runs at once. The worker pool is sized at `int(max_concurrency * 1.5)`. |
| `TASKQ_QUEUES` | `queues` | list[str] | `["default"]` | comma-separated; unique names; letters, digits, `_`, `.`, `-`; no `:` | Queues this worker consumes. |
| `TASKQ_QUEUE_CONCURRENCY_RESERVED` | `queue_concurrency_reserved` | JSON object | `{}` | values `>= 1`; total `<=` `TASKQ_MAX_CONCURRENCY`; subscribed queues only | Slots reserved for a queue that other queues cannot borrow. |
| `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` | `queue_concurrency_weights` | JSON object | `{}` | values `>= 1`; subscribed queues only | Relative weights for sharing the elastic slots that remain after the reserved counts. |
| `TASKQ_QUEUES_STRICT` | `queues_strict` | bool | `false` | | Refuses an enqueue whose queue no registered actor routes to, before any write, instead of storing a row no worker claims. `allow_unregistered=True` overrides it for one submit. |
| `TASKQ_LOCK_LEASE` | `lock_lease` | float | `60.0` | `>= 1.0`, seconds; must cover the failed-beat cascade and the cancel graces | Seconds before the recovery sweep reclaims a job lock that stopped renewing. |
| `TASKQ_LEADER_ENABLED` | `leader_enabled` | bool | `true` | | Runs leader election and the leader-only maintenance loops on this worker. |
| `TASKQ_LEADER_LEASE` | `leader_lease` | float | `40.0` | `>= 1.0`, seconds | Seconds a leader lease is trusted without renewal before another process takes over. |
| `TASKQ_LEADER_WAKE_JITTER` | `leader_wake_jitter` | float | `0.25` | `>= 0.0`, seconds | Upper bound of the random delay a follower waits before re-running election, so a fleet does not all wake at once. |

## Worker Identity and Boot Checks

These settings label the process and decide whether a mismatch between
registered actors and stored configuration stops the boot.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_ENVIRONMENT` | `environment` | str | unset | `dev` and `development` are the only values that lift fail-closed auth checks | Deployment label. The values `dev` and `development` are the only ones that let the admin, progress, runs, and health routes skip their auth requirements. |
| `TASKQ_WORKER_LABEL` | `worker_label` | str | unset | no NUL character | Human-readable label stored in the workers table for correlation with supervisors and external monitoring. |
| `TASKQ_WORKGROUP_INSTANCE` | `workgroup_instance` | str | unset | UUID | Identifier of the workgroup supervisor that launched this worker. |
| `TASKQ_DI_REGISTRY` | `di_registry` | str | unset | `module:attr` | Reference to this worker's `ProviderRegistry`: an instance or a synchronous zero-argument factory. |
| `TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES` | `allow_autonomous_sub_enqueues` | bool | `false` | | Treats autonomous sub-enqueue commits through `worker_pool` as intentional when no LOOP-scope `asyncpg.Connection` is registered: replaces the startup `sub_enqueue_autonomous_fallback` warning with one `sub_enqueue_autonomous_enabled` INFO event and suppresses the recurring per-100 warning. Warnings only: commit atomicity, transactional consume, per-slot mode, and `loop_scope_conn_dsn_mismatch` are unaffected. |
| `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` | `force_update_actor_config` | bool | `false` | | Lets the startup sync overwrite a stored actor configuration row whose metadata differs from the registered value. |
| `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` | `actor_queue_coverage_policy` | enum | `warn` | `warn` or `error` | Verdict at boot when the worker consumes no queues, or when a registered actor routes to a queue outside `TASKQ_QUEUES`. |
| `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` | `actor_queue_drift_policy` | enum | `warn` | `warn` or `error` | Verdict at boot when a registered actor's declared queue disagrees with its stored actor configuration. |

## Actor Defaults

The rollout switch for actor-declared priority and tag defaults. The stored
columns are nullable so a cleared or pre-`01.00.58` row stays distinguishable
from an authoritative `0` priority or empty `()` tag list.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_ACTOR_DEFAULTS` | `actor_defaults` | enum | `literal` | `literal` or `stored` | Selects where producer enqueue paths read an actor's priority and tag defaults. `literal` (the default) applies the `@actor(priority=..., tags=...)` declaration and ignores stored `actor_config` defaults. `stored` prefers a non-NULL stored `default_priority` and `actor_tags` (including `0` and `()`), falling back to the declaration when the column is NULL, the actor has no row, or the capacity cache is cold. `stored` requires a backend that implements `get_actor_snapshots` and fails fast with `TypeError` on a custom backend that does not implement `get_actor_snapshots`; transient or malformed snapshot reads keep the last good snapshot, or fall back to the declaration when no snapshot has loaded, logging `actor-capacity-cache-refresh-failed` with the configured `actor_defaults` mode. Roll out by setting `stored` on producers after workers have synced stored rows. Server-side fires (cron, DST `allof` twins, and Admin run-now) ignore this switch: non-NULL stored values always win there, with NULL falling back to the declaration. |

## Dispatch and Scheduling

Dispatch turns due rows into running jobs. These settings tune the claim
query, the wake-up channel, and the admission locks on the enqueue path.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_POLL_INTERVAL` | `poll_interval` | float | `1.0` | `> 0`, seconds | Polling cadence when the NOTIFY listener is unavailable. |
| `TASKQ_NOTIFY_ENABLED` | `notify_enabled` | bool | `true` | | Uses LISTEN/NOTIFY for low-latency wakeups, with polling as a fallback. |
| `TASKQ_NOTIFY_POLL_INTERVAL` | `notify_poll_interval` | float | `5.0` | `>= 0.5`, seconds | Fallback poll cadence while NOTIFY is enabled. |
| `TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL` | `notify_health_check_interval` | float | `5.0` | `> 0`, seconds | How often the listener runs `SELECT 1` on its connection. A dead connection is detected within this interval. |
| `TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL` | `notify_reconnect_backoff_initial` | float | `1.0` | `> 0`, seconds | First reconnect delay. Each attempt doubles it, up to 30 seconds. |
| `TASKQ_NOTIFY_LISTENER_SETUP_TIMEOUT` | `notify_listener_setup_timeout` | float | `10.0` | `> 0`, seconds | Deadline for each `LISTEN` and listener registration during setup and reconnect. |
| `TASKQ_DISPATCH_OVERSAMPLE` | `dispatch_oversample` | int | `2` | `1` to `1000` | Candidate multiplier per actor in the dispatch query. |
| `TASKQ_CLAIM_CURSOR_RESET_SECONDS` | `claim_cursor_reset_seconds` | float | `0.0` | `0` to `86400`, seconds; `0` disables | Keeps a per-queue high-water mark of claimed job IDs and bounds the claim query at it, then forgets the mark at this interval (jittered by 50 percent). Rows below the mark stay invisible until the reset, so leave it off unless your claim plans are measurably slow. |
| `TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE` | `dispatch_scope_by_home_queue` | bool | `false` | deprecated, no effect | Accepted so older configurations keep loading. Dispatch routes by assignment now. |
| `TASKQ_QUEUE_CAP_REFRESH_INTERVAL` | `queue_cap_refresh_interval` | float | `30.0` | `>= 1.0`, seconds | Fallback cadence for refreshing a queue's live `max_concurrent` value. |
| `TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS` | `max_pending_lock_timeout_ms` | float | `5000.0` | finite; milliseconds; `0` or less waits indefinitely server-side | Wait for the max-pending advisory lock on one enqueue. |
| `TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS` | `unique_for_lock_timeout_ms` | float | `5000.0` | finite; milliseconds; `0` or less waits indefinitely server-side | Wait for the `unique_for` single-flight lock on one enqueue. |
| `TASKQ_IDEMPOTENCY_LOCK_TIMEOUT_MS` | `idempotency_lock_timeout_ms` | float | `5000.0` | finite; milliseconds; `0` or less waits indefinitely server-side | Wait when another uncommitted transaction holds the same idempotency key. |
| `TASKQ_IDEMPOTENCY_KEY_MAX_BYTES` | `idempotency_key_max_bytes` | int | `1024` | `1` to `1300`, UTF-8 bytes | Longest idempotency key and scope accepted. The bound matches the composite unique index. |
| `TASKQ_MAX_RETRY_BACKOFF` | `max_retry_backoff` | duration | `24h` | positive | Ceiling on any single retry delay, applied on top of an actor's own retry cap. |
| `TASKQ_DEFAULT_START_TO_CLOSE` | `default_start_to_close` | duration | unset | positive | Per-attempt execution timeout used when neither the enqueue call nor the actor declares one. |

## Rate Limits and Keyed State

Rate limits and keyed reservations can be backed by Redis or by Postgres.
These settings bound the waits and the in-memory bookkeeping.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` | `token_bucket_lock_timeout_ms` | float | `5000.0` | finite; milliseconds | Wait for the bucket row lock during a token-bucket acquire or refund on Postgres. |
| `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS` | `sliding_window_lock_timeout_ms` | float | `5000.0` | finite; milliseconds | Wait for the admission lock of a sliding-window limiter on Postgres, either the per-bucket advisory lock or the bucket row lock. |
| `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED` | `rate_limit_pg_fallback_enabled` | bool | `true` | | Falls back to Postgres when a Redis operation fails. Set it to false to let Redis errors surface instead. |
| `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY` | `rate_limit_sync_failure_policy` | enum | `warn` | `warn` or `error` | Verdict at boot when publishing the registered buckets, reconciling this worker's reservation slots, or verifying their layout fails or times out. |
| `TASKQ_MAX_KEYED_RESERVATIONS` | `max_keyed_reservations` | int | `10000` | `>= 1` | In-memory guardrail on the number of distinct keyed reservations one process tracks. |
| `TASKQ_MAX_KEYED_RATE_LIMITS` | `max_keyed_rate_limits` | int | `10000` | `>= 1` | In-memory guardrail on the number of distinct keyed rate limits one process tracks. A new keyed limit beyond it raises `ReservationUnavailable`. |
| `TASKQ_MAX_PARTITION_RESERVATIONS` | `max_partition_reservations` | int | `10000` | `>= 1` | In-memory guardrail on the number of queue partitions one process tracks, one per round-robin queue and fairness key pair. |

## Isolation Pools

Isolated actors run in child processes. These settings size that pool and
bound how long a child may take.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_ISOLATE_POOL_SIZE` | `isolate_pool_size` | int | unset | `>= 1`; `<=` `TASKQ_MAX_CONCURRENCY`; unset means `min(max_concurrency, CPU count)` | Pre-warmed child processes for `@actor(isolate=True)` sync actors. |
| `TASKQ_ISOLATE_MAX_TASKS_PER_CHILD` | `isolate_max_tasks_per_child` | int | `1000` | `>= 1`; an empty value or `None` disables recycling | Replaces a child process after this many completed tasks. |
| `TASKQ_ISOLATE_MAX_MEMORY_MB` | `isolate_max_memory_mb` | int | unset | `>= 1`, MiB | Memory ceiling for a child, checked after each task. A child over it is recycled. |
| `TASKQ_ISOLATE_STARTUP_TIMEOUT` | `isolate_startup_timeout` | float | `30.0` | `> 0`, seconds | Deadline for a child to spawn, preload actor modules, verify declarations, and finish its ready handshake, and for waiting on a busy warm slot. |
| `TASKQ_ISOLATE_KILL_GRACE` | `isolate_kill_grace` | float | `2.0` | `>= 0.0`, seconds | Wait between `SIGTERM` and `SIGKILL` when a child group is terminated on a deadline, a forced cancel, a recycle, or shutdown. |

## Heartbeats, Cancellation, and Drain

A running job holds a lease that the heartbeat renews. These settings decide
the beat cadence, when a worker gives up, and how much time shutdown gets.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_HEARTBEAT_INTERVAL` | `heartbeat_interval` | float | `10.0` | `>= 0.5`, seconds | Time between heartbeat ticks. |
| `TASKQ_HEARTBEAT_COMMAND_TIMEOUT` | `heartbeat_command_timeout` | float | `2.0` | `> 0`, seconds | Per-query timeout for the heartbeat pool, and the single budget a heartbeat tick wraps around its whole command sequence. |
| `TASKQ_MAX_HEARTBEAT_FAILURES` | `max_heartbeat_failures` | int | `3` | `>= 1` | Consecutive failed beats before the worker stops itself. At the defaults, about six seconds of Postgres unavailability ends every worker at once, which lets the orchestrator restart them into a recovering database. |
| `TASKQ_CANCELLATION_GRACE_PERIOD` | `cancellation_grace_period` | float | `30.0` | `>= 0.0`, seconds | Time a running job gets to stop after a cancel request before the worker cancels it. |
| `TASKQ_CLEANUP_GRACE_PERIOD` | `cleanup_grace_period` | float | `10.0` | `>= 0.0`, seconds | Extra time for cleanup after a forced cancel. |
| `TASKQ_TERMINATION_GRACE_PERIOD` | `termination_grace_period` | float | `90.0` | `>= 5.0`, seconds | Wall-clock budget from the first shutdown signal to a forced exit. |
| `TASKQ_IDLE_SETTLE_WINDOW` | `idle_settle_window` | float | `2.0` | `>= 0.0`, seconds | Quiet time the drain monitor waits after queues look empty before it declares the worker drained. Used with `--until-idle`. |
| `TASKQ_IDLE_POLL_INTERVAL` | `idle_poll_interval` | float | `1.0` | `>= 0.1`, seconds | How often the drain monitor checks queue depth in until-idle mode. |
| `TASKQ_IDLE_MAX_RUNTIME` | `idle_max_runtime` | float | unset | `> 0`, seconds | Longest wall-clock time until-idle mode may run. Passing it forces a shutdown with exit code 4. |

## Health and Watchdog

The health server answers health checks, exposes metrics, and hosts the watchdog that
restarts a stuck worker.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_HEALTH_ENABLED` | `health_enabled` | bool | `true` | | Runs the health server on its Unix socket and on the optional TCP port. |
| `TASKQ_HEALTH_SOCKET_PATH` | `health_socket_path` | str | `/tmp/taskq_health.sock` | | Unix socket that serves `/live`, `/ready`, `/metrics`, and the optional `/tasks`. |
| `TASKQ_HEALTH_HOST` | `health_host` | str | `0.0.0.0` | | Bind address for the TCP health listener and the Prometheus listener. |
| `TASKQ_HEALTH_PORT` | `health_port` | int | unset | `0` to `65535`; unset means no TCP listener | TCP port for `/live` and `/ready`. Setting a port turns the listener on. |
| `TASKQ_HEALTH_REQUEST_TIMEOUT` | `health_request_timeout` | float | `2.0` | `> 0`, seconds | Time a health request gets to send its request line and headers before the connection is closed unanswered. |
| `TASKQ_HEALTH_MAX_HEADER_BYTES` | `health_max_header_bytes` | int | `16384` | `> 0`, bytes | Cap on the request line plus headers a health request may send. |
| `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT` | `health_readiness_check_timeout` | float | `5.0` | `> 0`, seconds | Time each registered readiness check may take before it counts as a failure. |
| `TASKQ_HEALTH_PG_PING_TIMEOUT` | `health_pg_ping_timeout` | float | `0.2` | `>= 0.0`, seconds | Time the readiness ping waits for a dispatcher connection. |
| `TASKQ_HEALTH_TASKS_ENABLED` | `health_tasks_enabled` | bool | `false` | | Exposes `/tasks`, which dumps every asyncio task and its stack, on the Unix socket. |
| `TASKQ_HEALTH_TOKEN` | `health_token` | secret | empty | | Bearer token for the health and metrics routes and for the supervisor's aggregate health listener. When set, those routes require it. |
| `TASKQ_HEALTH_REQUIRE_TOKEN` | `health_require_token` | bool | `true` | checked by `taskq ui serve` and the workgroup supervisor only | Fails closed at startup when `TASKQ_HEALTH_TOKEN` is empty outside a development environment. A standalone worker's health and metrics listeners, and a workgroup child's, never check it, so leave `TASKQ_HEALTH_PORT` and `TASKQ_METRICS_PORT` unset or protect them with network policy. |
| `TASKQ_METRICS_PORT` | `metrics_port` | int | unset | `1` to `65535`; unset means no listener | Port for the worker's own Prometheus scrape listener. |
| `TASKQ_METRICS_HOST` | `metrics_host` | str | unset | | Bind address for the Prometheus listener alone, overriding `TASKQ_HEALTH_HOST` so scrapes and health checks can sit on different interfaces. |
| `TASKQ_WATCHDOG_ENABLED` | `watchdog_enabled` | bool | `true` | | Master switch for the in-worker detectors: shutdown deadline, stale loop ticks, sibling contract, and event-loop lag. |
| `TASKQ_WATCHDOG_LOOP_LAG_BUDGET` | `watchdog_loop_lag_budget` | float | `30.0` | `> 0`, seconds; with `heartbeat_interval` it must stay under `lock_lease` | How long the event loop may go without running before the lag detector stops the worker. |
| `TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET` | `watchdog_loop_lag_warn_budget` | float | `5.0` | `> 0`; must exceed `watchdog_check_interval` and stay below `watchdog_loop_lag_budget` | Warning threshold for event-loop lag. Passing it writes a thread dump, a metric, and a delayed task-stack dump. |
| `TASKQ_WATCHDOG_LOOP_LAG_STARTUP_GRACE` | `watchdog_loop_lag_startup_grace` | float | `30.0` | `>= 0.0`, seconds | Delay before the lag detector starts, which covers import-heavy startup, DI setup, and the first dispatch. |
| `TASKQ_WATCHDOG_TICK_GRACE_FACTOR` | `watchdog_tick_grace_factor` | float | `5.0` | `> 0` | Multiplier on a loop's period before its liveness tick counts as stale. The result is never below `TASKQ_WATCHDOG_STALE_FLOOR`. |
| `TASKQ_WATCHDOG_STALE_FLOOR` | `watchdog_stale_floor` | float | `10.0` | `> 0`, seconds | Lowest staleness budget any loop may have. |
| `TASKQ_WATCHDOG_CHECK_INTERVAL` | `watchdog_check_interval` | float | `1.0` | `> 0`, seconds | How often the stale-tick sweep and the lag detector poll. |
| `TASKQ_WATCHDOG_DUMP_INTERVAL` | `watchdog_dump_interval` | float | `5.0` | `> 0`, seconds | Time between straggler logs while a shutdown is in progress. |
| `TASKQ_WATCHDOG_DUMP_AFTER_FRACTION` | `watchdog_dump_after_fraction` | float | `0.5` | greater than `0`, below `1` | Share of the shutdown deadline that must pass before straggler logs start. |

## Maintenance Sweeps and Retention

The elected leader runs the sweeps that reclaim lost work and delete old rows.
These settings set their cadence and their batch sizes.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_SWEEP_INTERVAL` | `sweep_interval` | float | `30.0` | `>= 1.0`, seconds | Time between leader sweep iterations. |
| `TASKQ_SWEEP_DRAIN_BATCHES` | `sweep_drain_batches` | int | `8` | `1` to `1000` | Most event-writer batches one sweep runs per tick. The rest waits for the next tick. |
| `TASKQ_SWEEP_BREAKER_FAILURE_THRESHOLD` | `sweep_breaker_failure_threshold` | int | `3` | `>= 1` | Consecutive cancelled batches within the breaker window before the batch size drops for the rest of the process lifetime. |
| `TASKQ_SWEEP_BREAKER_WINDOW_SECS` | `sweep_breaker_window_secs` | float | `600.0` | `>= 1.0`, seconds | Rolling window in which the breaker counts consecutive failures. |
| `TASKQ_EVENT_WRITER_BATCH_SIZE` | `event_writer_batch_size` | int | `100` | `1` to `10000` | Rows per committed batch for every writer of job events. |
| `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` | `event_writer_statement_timeout_ms` | float | `1750` | `50` to `86400000`, milliseconds | Server-side statement timeout for each event-writer batch. |
| `TASKQ_EVENT_WRITER_REDUCED_BATCH_DIVISOR` | `event_writer_reduced_batch_divisor` | int | `4` | `2` to `1000` | Divisor applied to the batch size after the breaker trips. The result is at least 1. |
| `TASKQ_EVENT_RETENTION_PERIOD` | `event_retention_period` | duration | `7d` | non-negative; `0` disables the sweep | Age at which job event rows are deleted, whatever their job's status. |
| `TASKQ_EVENT_RETENTION_BATCH_SIZE` | `event_retention_batch_size` | int | `10000` | `>= 1` | Job event rows deleted per sweep tick, in one committed batch. |
| `TASKQ_KEYED_ROW_RECLAIM_PERIOD` | `keyed_row_reclaim_period` | duration | `1h` | non-negative; `0` disables the sweep | Idle age at which reclaimable keyed rows are deleted, covering keyed reservation slots and keyed rate-limit buckets stored in Postgres. |
| `TASKQ_KEYED_ROW_RECLAIM_BATCH_SIZE` | `keyed_row_reclaim_batch_size` | int | `256` | `>= 1` | Buckets or rows the reclaim sweep deletes per committed batch, per tick. |
| `TASKQ_QUEUE_DEPTH_INTERVAL` | `queue_depth_interval` | float | `15.0` | `>= 1.0`, seconds | Time between queue depth metric samples. |
| `TASKQ_RESERVATION_SLOTS_INTERVAL` | `reservation_slots_interval` | float | `15.0` | `>= 1.0`, seconds | Time between reservation slot and tenant partition metric samples. |
| `TASKQ_STRANDED_JOBS_INTERVAL` | `stranded_jobs_interval` | float | `60.0` | `>= 1.0`, seconds | Time between stranded-job checks, which look for pending or scheduled rows that cannot make progress. |
| `TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY` | `reclaim_event_visibility_delay` | float | `2.0` | `>= 0.0`, seconds | Margin the event readers apply before returning a row, so an out-of-order sibling with a lower event ID can appear first. |
| `TASKQ_PRUNE_SCHEDULE_UTC` | `prune_schedule_utc` | str | `03:00` | `HH:MM` in UTC | Daily time for the prune sweep. Ignored when `TASKQ_PRUNE_CRON_EXPR` is set. |
| `TASKQ_PRUNE_CRON_EXPR` | `prune_cron_expr` | str | unset | five-field cron expression | Prune schedule. Takes precedence over `TASKQ_PRUNE_SCHEDULE_UTC`. |
| `TASKQ_PRUNE_BATCH_SIZE` | `prune_batch_size` | int | `10000` | `>= 1` | Rows deleted per batch. |
| `TASKQ_PRUNE_RETENTION_PERIOD` | `prune_retention_period` | duration | `30d` | non-negative; currently inert | Reserved as a global fallback for terminal statuses with no setting of their own. The prune reads the four per-status fields below, which already cover every terminal status, so setting this value changes nothing today. Size `TASKQ_PRUNE_RETENTION_SUCCEEDED`, `_FAILED`, `_CANCELLED`, and `_ABANDONED` instead. |
| `TASKQ_PRUNE_RETENTION_SUCCEEDED` | `prune_retention_succeeded` | duration | `30d` | non-negative; `0` archives at the next sweep | Time a succeeded job stays in the hot table before the prune moves it to the archive. |
| `TASKQ_PRUNE_RETENTION_FAILED` | `prune_retention_failed` | duration | `90d` | non-negative; `0` archives at the next sweep | Time a failed job stays in the hot table before the prune moves it to the archive. |
| `TASKQ_PRUNE_RETENTION_CANCELLED` | `prune_retention_cancelled` | duration | `30d` | non-negative; `0` archives at the next sweep | Time a cancelled job stays in the hot table before the prune moves it to the archive. |
| `TASKQ_PRUNE_RETENTION_ABANDONED` | `prune_retention_abandoned` | duration | `90d` | non-negative; `0` archives at the next sweep | Time an abandoned job stays in the hot table before the prune moves it to the archive. |
| `TASKQ_ARCHIVE_RETENTION_PERIOD` | `archive_retention_period` | duration | `365d` | non-negative | How long archived jobs stay in the archive table before hard deletion. |
| `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC` | `archive_expiry_schedule_utc` | str | `04:00` | `HH:MM` in UTC | Daily time for the archive expiry sweep. |
| `TASKQ_ARCHIVE_EXPIRY_CRON_EXPR` | `archive_expiry_cron_expr` | str | unset | five-field cron expression | Archive expiry schedule. Takes precedence over `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC`. |
| `TASKQ_TIMESCALEDB_HYPERTABLES` | `timescaledb_hypertables` | bool | `false` | read by `taskq migrate up` only; the worker and client never consult it | Converts the retention tables to TimescaleDB hypertables at deploy time and, on a server with the Timescale License, registers retention and compression policies. An Apache-licensed server converts the tables and registers no policies. Row-level sweeps keep running above the policy floor. See [TimescaleDB](../timescaledb.md). |

## Dead-Letter Queue

One setting governs how long closed dead-letter episodes are kept.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_DLQ_CLOSED_RETENTION_PERIOD` | `dlq_closed_retention_period` | duration | `90d` | non-negative | Age at which a closed dead-letter episode is deleted. A closed episode was redriven, discarded, or reopened by a source retry. |

## Cron Scheduling

Cron schedules are planned and fired by the leader. These settings bound one
tick and how far back a missed fire is caught up.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_CRON_TICK_LIMIT` | `cron_tick_limit` | int | `100` | `1` to `10000` | Most schedules one tick selects, plans, and fires. A larger catch-up waits for later one-second ticks. |
| `TASKQ_CRON_CATCH_UP_WINDOW` | `cron_catch_up_window` | duration | `1h` | non-negative | Missed firings within this window are caught up in order. Older misses are skipped. |
| `TASKQ_CRON_AUTO_DISABLE_THRESHOLD` | `cron_auto_disable_threshold` | int | `3` | `>= 1` | Consecutive failures before a schedule is disabled automatically. |
| `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` | `cron_payload_factory_timeout` | float | `5.0` | `> 0`, seconds | Deadline for one call to a schedule's payload factory. |
| `TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS` | `schedule_drain_statement_timeout_ms` | float | `4000` | `50` to `86400000`, milliseconds | Server-side statement timeout for each batch of a foreground schedule drain. |

## Workflows

Workflows keep their own tables. These settings switch the workflow runtime
on and decide how long its rows are kept.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_WORKFLOWS_ENABLED` | `workflows_enabled` | bool | `true` | | Runs the workflow sweeps, the progress and hold samplers, and the emit drain on this worker, and keeps it eligible to execute workflow bodies. |
| `TASKQ_WORKFLOW_OUTBOX_RETENTION_PERIOD` | `workflow_outbox_retention_period` | duration | `1d` | non-negative; `0` disables the sweep | Age at which a delivered outbox row is deleted. The row has already been consumed, so deleting it loses no work. |
| `TASKQ_WORKFLOW_STEP_CACHE_SWEEP_PERIOD` | `workflow_step_cache_sweep_period` | duration | `1h` | non-negative; `0` disables the sweep | How often the leader deletes expired rows from the cross-run step cache. Lookups already refuse expired rows; this removes them. |
| `TASKQ_WORKFLOW_EDGE_RETENTION_PERIOD` | `workflow_edge_retention_period` | duration | `0` (disabled) | non-negative; `0` disables the sweep | Age past a terminal flow's finish at which its edge rows are deleted. |
| `TASKQ_WORKFLOW_STEP_LEDGER_RETENTION_PERIOD` | `workflow_step_ledger_retention_period` | duration | `0` (disabled) | non-negative; `0` disables the sweep | Age past a terminal flow's finish at which its step ledger rows are deleted. This table grows fastest. |
| `TASKQ_WORKFLOW_JOIN_FIRE_RETENTION_PERIOD` | `workflow_join_fire_retention_period` | duration | `0` (disabled) | non-negative; `0` disables the sweep | Age past a terminal flow's finish at which its join fire rows are deleted. A terminal flow can never re-fire. |
| `TASKQ_WORKFLOW_SIGNALS_RETENTION_PERIOD` | `workflow_signals_retention_period` | duration | `0` (disabled) | non-negative; `0` disables the sweep | Age past a terminal flow's finish at which its signal rows are deleted, including signals still held by a wait that can never resume. |
| `TASKQ_WORKFLOW_NODE_PROGRESS_RETENTION_PERIOD` | `workflow_node_progress_retention_period` | duration | `0` (disabled) | non-negative; `0` disables the sweep | Age past a terminal flow's finish at which its node progress rows are deleted. |

## Admin UI and Actions

The admin UI has its own bind address, action switches, and safety gates.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_ADMIN_HOST` | `admin_host` | str | `0.0.0.0` | | Bind address for `taskq ui serve`. |
| `TASKQ_ADMIN_PORT` | `admin_port` | int | `8080` | `1` to `65535` | Bind port for `taskq ui serve`. |
| `TASKQ_ADMIN_URL` | `admin_url` | str | `http://localhost:8080` | | Public base URL of the admin UI as a browser sees it. The example trigger app uses it to build redirect URLs. |
| `TASKQ_ADMIN_MAX_SSE_CONNECTIONS` | `admin_max_sse_connections` | int | `50` | `>= 1` | Concurrent SSE connections the admin UI will serve. |
| `TASKQ_ADMIN_ACQUIRE_TIMEOUT` | `admin_acquire_timeout` | float | `5.0` | `> 0`, seconds | Shared across mounted web routers: bounds every wait an admin, progress, HTTP enqueue, or SAML callback request makes for a pool connection, strict queue resolution, or a Redis read before its own query runs, plus the pool checkouts of `taskq flows cancel` and `taskq flows retry`. |
| `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` | `admin_ui_polling_interval_seconds` | float | `2.0` | `>= 0.1`, seconds | How often polling admin pages refresh. Dead-letter pages do not poll. |
| `TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` | `admin_worker_liveness_seconds` | int | `30` | `>= 1`, seconds | How recent a worker's `last_seen_at` must be for the worker to count as alive. It drives the admin orphan banner, the live worker gauge, and the leader's watchdog verdict. |
| `TASKQ_ADMIN_ACTIONS_ENABLED` | `admin_actions_enabled` | bool | `false` | | Allows state-changing actions in the admin UI: run a schedule now, enable, disable, or skip a schedule, retry a job, cancel a job, pause or resume a queue, and set a queue's `max_concurrent` cap. |
| `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET` | `admin_ui_allow_rate_limit_reset` | bool | `false` | | Shows the rate-limit reset button and serves the reset endpoint. |
| `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` | `admin_ui_allow_dlq_redrive` | bool | `false` | requires `TASKQ_ADMIN_ACTIONS_ENABLED` | Shows the redrive controls and serves the redrive endpoints for dead letters. Both switches must be true. |
| `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` | `admin_ui_allow_bulk_cancel` | bool | `false` | requires `TASKQ_ADMIN_ACTIONS_ENABLED` | Serves the bulk cancel review page and the write behind it. Both switches must be true. |
| `TASKQ_ADMIN_BULK_CANCEL_MAX` | `admin_bulk_cancel_max` | int | `500` | `1` to `10000` | Most jobs one bulk cancel may write. A larger target is refused with a 409 before anything is written. |
| `TASKQ_ADMIN_UI_REQUIRE_AUTH` | `admin_ui_require_auth` | bool | `true` | | Fails closed when the router is mounted without an auth dependency outside a development environment. |
| `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED` | `admin_ui_workflows_enabled` | bool | `true` | | Set it to false to serve no workflow surface: the Workflows tab, the workflow pages, the run API, and the hold feed all answer 404. Governs `create_router()` and `taskq ui serve`; a router built with `compile_admin_router(enable_workflows=...)` fixes its workflow surface at compile time, and bound settings cannot add or remove routes there. |
| `TASKQ_ADMIN_UI_FRAME_ANCESTORS` | `admin_ui_frame_ancestors` | enum | `none` | `none` or `self` | Who may frame admin pages: nobody, or the admin UI's own origin for a host app that embeds it. |
| `TASKQ_ADMIN_UI_SECURE_COOKIES` | `admin_ui_secure_cookies` | bool | `true` | | Sets the `Secure` flag on the CSRF cookie. It is a configured value because a TLS-terminating edge makes the app see plain HTTP. |
| `TASKQ_MIGRATE_ON_START` | `migrate_on_start` | bool | `false` | | Applies pending migrations before the admin UI accepts its first request. |

## Progress and Results

Progress reporting and stored results have size limits. A payload over a limit
is refused rather than truncated.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_PROGRESS_MAX_SSE_CONNECTIONS` | `progress_max_sse_connections` | int | `50` | `>= 1` | Concurrent per-job progress streams each standalone progress router or admin app will serve. Each owns its own budget. Changing it by replacing an admin app's bundle installs a fresh budget for new streams while in-flight streams finish on the old one, so old and new streams can briefly overlap during the change. |
| `TASKQ_PROGRESS_REQUIRE_AUTH` | `progress_require_auth` | bool | `true` | | Fails closed when the progress router is mounted without an auth dependency outside a development environment. |
| `TASKQ_PROGRESS_COALESCE_INTERVAL` | `progress_coalesce_interval` | float | `0.5` | `>= 0.1`, seconds | Coalesce window before a wake-triggered flush, and between ticks while progress remains unwritten. |
| `TASKQ_PROGRESS_DATA_MAX_BYTES` | `progress_data_max_bytes` | int | `16384` | `1024` to `1048576`, bytes | Largest serialized progress payload. A larger one raises `ProgressTooLarge`. |
| `TASKQ_PROGRESS_PUBLISH_GLOBAL` | `progress_publish_global` | bool | `true` | | Also publishes progress events to the schema-wide global channel, not only the per-job channel. Postgres writes are unaffected. |
| `TASKQ_RESULT_MAX_BYTES` | `result_max_bytes` | int | `65536` | `1024` to `1048576`, bytes | Largest serialized job result. A larger one raises `ResultTooLarge`, which is not retryable because a re-run would return the same value. |

## HTTP Enqueue

Settings for `taskq.web.enqueue.create_router`. Strict omitted-queue resolution
and storage checkout timeouts on this router are bounded by the shared
`TASKQ_ADMIN_ACQUIRE_TIMEOUT` setting (default `5.0` seconds), which also
governs the admin UI, progress, and SAML callback routers in the same process.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_ENQUEUE_REQUIRE_AUTH` | `enqueue_require_auth` | bool | `true` | | Fails closed when the enqueue router is mounted without an auth dependency or `TASKQ_ENQUEUE_TOKEN` outside a development environment. |
| `TASKQ_ENQUEUE_TOKEN` | `enqueue_token` | secret | unset | empty loads as unset; otherwise printable ASCII with no spaces/tabs/control characters | Bearer token for the enqueue router when no explicit `auth_dependency` is passed. Distinct from the admin and health credentials. |
| `TASKQ_ENQUEUE_MAX_BODY_BYTES` | `enqueue_max_body_bytes` | int | `1048576` | `64` to `104857600`, bytes | Largest HTTP enqueue request body accepted. Declared lengths above the bound fail before the body is read; chunked or understated bodies are cut off during the read. |

## Run Review API

The runs JSON router has its own fail-closed authentication gate.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_RUNS_REQUIRE_AUTH` | `runs_require_auth` | bool | `true` | | Fails closed when the `taskq.web.runs` review router is mounted without an auth dependency outside a development environment. |

## OIDC and SAML SSO

Single sign-on for the admin UI uses `TASKQ_OIDC_*` or `TASKQ_SAML_*`, selected
by `TASKQ_SSO_BACKEND`. Install the matching extra: `taskq-py[oidc]` or
`taskq-py[saml]`.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_SSO_BACKEND` | `sso_backend` | enum | `none` | `none`, `oidc`, or `saml` | Selects the SSO backend for the admin UI. `none` leaves authentication to your own dependency. |
| `TASKQ_OIDC_ISSUER` | `issuer` | str | empty | discovery URL | OIDC issuer, for example `https://login.microsoftonline.com/{tenant}/v2.0`. |
| `TASKQ_OIDC_CLIENT_ID` | `client_id` | str | empty | | OAuth2 client ID registered at the identity provider. |
| `TASKQ_OIDC_CLIENT_SECRET` | `client_secret` | secret | empty | | OAuth2 client secret. |
| `TASKQ_OIDC_REDIRECT_URI` | `redirect_uri` | str | empty | must match the app registration | Redirect URI the provider will call back. |
| `TASKQ_OIDC_SESSION_SECRET` | `session_secret` | secret | empty | at least 32 random bytes recommended | Signing key for session cookies. Changing it invalidates every session. |
| `TASKQ_OIDC_SESSION_MAX_AGE_SECONDS` | `session_max_age_seconds` | int | `28800` | `>= 60`, seconds | Session lifetime. The default is 8 hours. |
| `TASKQ_OIDC_SCOPE` | `scope` | str | `openid profile email` | space-separated | OIDC scopes. Add `Group.Read.All` for the Entra group resolver. |
| `TASKQ_OIDC_GROUP_CLAIM` | `group_claim` | str | unset | | Token claim that carries groups, such as `groups` or `roles`. Unset means authentication only, with no group check. |
| `TASKQ_OIDC_ALLOWED_GROUPS` | `allowed_groups` | str | empty | comma-separated | Groups allowed to sign in. |
| `TASKQ_SAML_ENTITY_ID` | `entity_id` | str | empty | | Service provider entity ID. |
| `TASKQ_SAML_ACS_URL` | `acs_url` | str | empty | | Assertion consumer service URL. |
| `TASKQ_SAML_IDP_ENTITY_ID` | `idp_entity_id` | str | empty | | Identity provider entity ID. |
| `TASKQ_SAML_IDP_SSO_URL` | `idp_sso_url` | str | empty | | Identity provider sign-in endpoint. |
| `TASKQ_SAML_IDP_X509_CERT` | `idp_x509_cert` | str | empty | PEM | Identity provider signing certificate. |
| `TASKQ_SAML_SP_X509_CERT` | `sp_x509_cert` | str | unset | PEM | Service provider certificate for signed requests or encrypted assertions. |
| `TASKQ_SAML_SP_PRIVATE_KEY` | `sp_private_key` | secret | unset | PEM | Service provider private key. |
| `TASKQ_SAML_SESSION_SECRET` | `session_secret` | secret | empty | | Signing key for session cookies. |
| `TASKQ_SAML_SESSION_MAX_AGE_SECONDS` | `session_max_age_seconds` | int | `28800` | `>= 60`, seconds | Session lifetime. The default is 8 hours. |
| `TASKQ_SAML_GROUP_ATTRIBUTE` | `group_attribute` | str | unset | | SAML attribute that carries groups. |
| `TASKQ_SAML_ALLOWED_GROUPS` | `allowed_groups` | str | empty | comma-separated | Groups allowed to sign in. |
| `TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK` | `allow_cookieless_fallback` | bool | `false` | | Accepts a callback with no usable correlation cookie when its validated response names a sign-in request this process issued. |

## Observability and OpenTelemetry

These settings control spans, metrics, logs, and how much error text leaves the
process.

| Environment Variable | Field | Type | Default | Bounds / Notes | Description |
|---|---|---|---|---|---|
| `TASKQ_OTEL_ENABLED` | `otel_enabled` | bool | `true` | | Set it to false to suppress span and metric creation. Operations still succeed. |
| `TASKQ_OTEL_AUTOCONFIGURE` | `otel_autoconfigure` | bool | `true` | | Has `taskq worker` install tracer and meter providers from the standard `OTEL_*` variables and `TASKQ_METRICS_PORT`. |
| `TASKQ_EXCEPTION_MESSAGE_MAX_CHARS` | `exception_message_max_chars` | int | `2000` | `>= 100`, characters | Limit on exception text on spans, logs, durable worker `error_message` rows, and readiness `/ready` bodies, after scrubbing. |
| `TASKQ_EXCEPTION_REDACTION_ENABLED` | `exception_redaction_enabled` | bool | `true` | | Drops Postgres `DETAIL:` lines from exception text, because they quote row values such as idempotency keys and fairness keys. |
| `TASKQ_WORKER_GROUP` | `worker_group` | str | `default` | | Consumer group name reported on consumer spans. |
| `TASKQ_LOG_FORMAT` | `log_format` | enum | `json` | `json` or `console` | Log renderer. |
| `TASKQ_LOG_LEVEL` | `log_level` | enum | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` | Root logger level when logging is configured by TaskQ, otherwise the level of the `taskq` logger. |
| `TASKQ_LOG_EVENTS_LEVEL` | `log_events_level` | enum | `info` | `info`, `warning`, `off`, or `debug` | Verbosity of the operational event stream. The value is case-insensitive. |

## Rules the loader enforces

The loader refuses settings that would break safety, so a bad combination fails
at startup rather than at the first job. Each error names the variable and the
arithmetic behind it. Catch `DotEnvModelError` to cover a single error and
several at once; `MultipleValidationErrors` is also a `DotEnvModelError`.

| Rule | Why it matters |
|---|---|
| The worker needs a direct DSN: `TASKQ_PG_DSN_DIRECT` or `TASKQ_PG_DSN`. | Session-scoped work such as `LISTEN` and advisory locks cannot run through a transaction pooler. |
| With `TASKQ_PG_DIRECT_TLS=true`, every dialled DSN needs `sslmode=require`, `verify-ca`, or `verify-full`. | Direct TLS and a DSN that asks for no TLS, or for an unverified one, cannot both be honoured. |
| `TASKQ_PG_POOLER_PREPARED_STATEMENTS` needs `TASKQ_PG_IS_POOLED`. | Without a declared pooler, no role can use the cache it turns on. |
| `TASKQ_POOL_MIN_SIZE` must fit inside `TASKQ_DISPATCHER_POOL_SIZE`, `TASKQ_HEARTBEAT_POOL_SIZE`, and `int(max_concurrency * 1.5)`. | asyncpg refuses a pool whose minimum is above its maximum. |
| With a credential provider, `TASKQ_POOL_MIN_SIZE` must be `0` or `auto`. | A connection held open to serve as a minimum never picks up a fresh credential. |
| `TASKQ_LOCK_LEASE` must be at least `max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) * (heartbeat_interval + heartbeat_command_timeout)`. | The lease has to outlive the worst run of failed beats, or a live job's lock is reclaimed mid-run. At the defaults the minimum is 58 seconds against a 60 second lease. |
| `cancellation_grace_period + cleanup_grace_period` must stay below `lock_lease` and below `termination_grace_period - 5`. | A cancelling job has to finish inside its lease and inside the shutdown budget. |
| With the watchdog enabled, `watchdog_loop_lag_budget + heartbeat_interval` must stay below `lock_lease`. | A stalled event loop must stop the worker before its leases expire. |
| With the watchdog enabled, `watchdog_loop_lag_warn_budget` must exceed `watchdog_check_interval` and stay below `watchdog_loop_lag_budget`. | Otherwise the warning tier either fires on every healthy poll or never fires at all. |
| With the watchdog enabled, `dispatcher_command_timeout + period` must stay below `max(period * watchdog_tick_grace_factor, watchdog_stale_floor)` for the period-1 leader loops (`scheduled_wake`, `cron`), for `leader.stranded_jobs` (`period = TASKQ_STRANDED_JOBS_INTERVAL`), and for `leader.sweep` (`period = TASKQ_SWEEP_INTERVAL`). | A slow leader iteration, sampler read, or sweep tick must not look like a stuck loop. At the defaults the timeout has to stay under 9 seconds. |
| `TASKQ_ISOLATE_POOL_SIZE` must not exceed `TASKQ_MAX_CONCURRENCY`. | The worker cannot run more isolated actors than its concurrency allows. |
| Queue maps must name subscribed queues, use unique names, hold values of at least 1, and keep the reserved total within `TASKQ_MAX_CONCURRENCY`. | The capacity plan has to describe the queues the worker actually serves. |
| Subscribed `queues` must list each queue once. | Duplicate names produce duplicate dispatch candidates and fewer unique claims per round. This applies to each worker's effective queue list: its own or inherited from `[defaults]`. |
| `TASKQ_SCHEMA_NAME` must be a SQL identifier of 63 characters or fewer. | It reaches SQL as an identifier and forms the NOTIFY channel names. |
| Format checks cover queue names, `TASKQ_SSO_BACKEND`, `TASKQ_LOG_FORMAT`, `TASKQ_LOG_LEVEL`, `TASKQ_LOG_EVENTS_LEVEL`, the `HH:MM` times, the cron expressions, `TASKQ_ADMIN_UI_FRAME_ANCESTORS`, `TASKQ_WORKER_LABEL`, `TASKQ_WORKGROUP_INSTANCE`, `TASKQ_REDIS_PROTOCOL`, the three boot policies (`TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY`, `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY`, `TASKQ_ACTOR_QUEUE_DRIFT_POLICY`), and `TASKQ_ACTOR_DEFAULTS`. | A typo fails loudly instead of falling back to a value you did not choose. |

## Related pages

- [Configuration](../configuration.md): load order, the zero convention, and
  programmatic settings.
- [Deployment](../deployment.md): applying these values in containers.
- [Scaling](../scaling.md): pool arithmetic per fleet size.
- [Workers](../workers.md): how the worker consumes concurrency and leases.
- [Admin UI](../admin-ui.md): the surfaces behind the admin settings.
- [SSO](../sso.md): a working OIDC or SAML setup.
