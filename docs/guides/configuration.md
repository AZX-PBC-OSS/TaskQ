# Configuration Reference

## Overview

TaskQ's commands resolve configuration from `TASKQ_*` environment variables through `dotenvmodel`; use `TaskQSettings.load()` for all commands, or `WorkerSettings.load()` for worker processes, rather than reading `os.environ` yourself. Embedded applications that cannot configure themselves through process-global environment variables pass programmatic settings objects instead — see [Programmatic settings injection](#programmatic-settings-injection).

TaskQ's own surfaces that apply an explicit value on top of the cascade (a CLI flag, the workgroup supervisor's health-endpoint override) load through `TaskQSettings.load_with_overrides()`: it resolves the ordinary env/`.env` cascade, then applies the override under the env-var spelling the model itself derives for that field, and raises `ValueError` on a field name the model does not have (an override dotenvmodel would otherwise silently drop). An embedding application with its own overlays should use it too, rather than re-deriving the env-var names by hand.

There are two settings classes:

- **`TaskQSettings`**: base class; applies to every command (`worker`, `migrate`, `ui serve`, `health`).
- **`WorkerSettings`**: extends `TaskQSettings`; additional fields used only by the worker process.

dotenvmodel resolves a cascading chain of `.env` files at load time:

1. `.env`: base defaults, committed to the repo
2. `.env.local`: local overrides, never committed
3. `.env.{env}`, e.g. `.env.production`
4. `.env.{env}.local`: local env-specific overrides, never committed

`{env}` comes from the `ENV` environment variable (default `dev`): `ENV=production` loads `.env.production` and `.env.production.local`. Later files in the chain take precedence over earlier ones within the file layer. Never commit `.env.local` or production env files.

**Precedence.** Process environment variables beat the merged `.env` cascade, which beats field defaults (dotenvmodel 1.x semantics, adopted by TaskQ). To opt back into the older files-beat-env-vars behaviour, set `DOTENV_OVERRIDE=true` or call `TaskQSettings.load(override=True)`.

**Blank and whitespace-only values.** Setting a non-`Optional` numeric, boolean, duration, or DSN variable to `""` (or a non-string scalar variable to whitespace such as `"   "`) treats the variable as unset and falls back to the field's declared default — including `default=True` safety and auth flags. Setting an `Optional` variable to `""` (or whitespace for non-string scalars) resolves to `None`. String, `SecretStr`, and collection fields retain their empty/whitespace string semantics, and a whitespace-only DSN is rejected as malformed. A `Literal` choice field is not a non-string scalar: a whitespace-only value keeps its member validation, so a choice with a default (`TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY`) falls back to it while the `Optional` `TASKQ_REDIS_PROTOCOL` is refused with an error naming the allowed values; an empty value still means unset for both. Duration (`timedelta`) fields accept plain seconds (`"90"`), human-readable units (`"1h30m"`, `"7d"`), and ISO-8601 durations (`"PT5S"`, `"PT24H"`, `"P120D"`, `"P1DT2H"`). PostgreSQL DSN fields accept single-host URLs, libpq comma-separated multi-host lists (including bracketed IPv6 literals), and libpq Unix domain socket URLs (for example `postgresql:///taskq?host=/var/run/postgresql`).

**Load-time knobs are process-environment-only.** `ENV` and the `DOTENV_*` variables (`DOTENV_OVERRIDE`, `DOTENV_READ_DOTFILES`, `DOTENV_READ_ENVIRON`, `DOTENV_LOAD_LOCAL`, `DOTENV_DIR`) are read from the process environment, or passed explicitly to `load()`, *before* any `.env` file is read. Setting them inside a `.env` file has no effect on that load: a value in a file cannot influence which files are selected or how they are applied. The two read knobs are symmetric: `read_dotfiles=False` skips the `.env` cascade (fields resolve from the process environment and defaults); `read_environ=False` skips the process environment (fields resolve from `.env` files and defaults).

When the resolved env is `test` (case-insensitive), `.env.local` and `.env.test.local` are skipped, so gitignored local overrides cannot decide test outcomes. Restore them with `DOTENV_LOAD_LOCAL=true` (or `load_local=True`).

---

## The `0` convention

Several fields use `0` as a **sentinel**: a special meaning, not the quantity zero, and the polarity differs **per family**. Learn the families once: every sentinel-`0` field in this reference follows one of them, and each family's own entry links back here:

| Family | Fields | `0` means |
|---|---|---|
| Statement cache size | `TASKQ_STATEMENT_CACHE_SIZE` | cache **disabled** |
| Statement cache lifetime | `TASKQ_MAX_CACHED_STATEMENT_LIFETIME` | cached **indefinitely** |
| Lock-wait budgets | `TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS`, `TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS`, `TASKQ_IDEMPOTENCY_LOCK_TIMEOUT_MS`, `TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS`, `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS` | **wait indefinitely** server-side (the `lock_timeout` GUC convention). A TaskQ-built pool still applies its per-query `command_timeout`, so an unbounded server wait is still bounded client-side; prefer a large finite value; see [Derived Values](#derived-values) |
| Time-based deletion sweeps | `TASKQ_EVENT_RETENTION_PERIOD`, `TASKQ_KEYED_ROW_RECLAIM_PERIOD`, `TASKQ_DLQ_CLOSED_RETENTION_PERIOD` | sweep **disabled**: for a deletion loop the safe misconfiguration is off |
| Prune/archive retention | `TASKQ_PRUNE_RETENTION_SUCCEEDED`, `TASKQ_PRUNE_RETENTION_FAILED`, `TASKQ_PRUNE_RETENTION_CANCELLED`, `TASKQ_PRUNE_RETENTION_ABANDONED`, `TASKQ_ARCHIVE_RETENTION_PERIOD` | archive/expire **immediately** at the next sweep: the prune family's polarity is deliberately opposite to the deletion-sweep family's |
| Health listener | `TASKQ_HEALTH_PORT` | bind an **ephemeral** port (tests only). Note this field's real "off" is *unset*, not `0` |

The trap this table exists for: the first two rows sit two fields apart in
`WorkerSettings` and mean opposite things, and the lock-budget family's "wait
indefinitely" is the opposite of "fail fast". Never generalise `0` from one
family to another; check the table.

---

## `.env` File Setup

Minimal `.env` for a real deployment:

```bash
# Required for any real deployment
TASKQ_PG_DSN=postgresql://user:pass@localhost:5432/mydb

# Optional: enables real-time admin UI updates
TASKQ_REDIS_URL=redis://localhost:6379/0

# Schema name (default: taskq)
TASKQ_SCHEMA_NAME=taskq

# Suppress unauthenticated-admin warning in dev
TASKQ_ENVIRONMENT=development
```

`.env` is the committed base. `.env.local` overrides it on a developer's machine without affecting others. Setting `ENV=production` additionally loads `.env.production` and `.env.production.local`. `TASKQ_ENVIRONMENT` has nothing to do with file selection; it is a TaskQ deployment label that gates the unauthenticated-admin warning (`dev`/`development` suppress it; any other value triggers it). Never commit `.env.local` or production env files.

### Typo'd `TASKQ_*` variables: `taskq doctor` reports them

Unknown `TASKQ_*` environment variables and `.env` keys still load **noiselessly** at settings time: the loader reads only the field names it defines, so `TASKQ_MAX_CONCURENCY=4` (missing the second C), a wrong prefix (`TASKQ_MAXCONCURRENCY`), or a variable that never existed is ignored without a warning, and the field it was meant to set applies its documented default. The loader stays permissive on purpose — rejecting unknown keys would break forward and backward compatibility across rolling deploys (a newer pod's extra variable must not fail an older pod's load) and would fight the dotenv cascade, where keys legitimately migrate between files and the process environment.

The detection lives in **`taskq doctor`**, which scans the process environment and the `.env*` cascade for `TASKQ_`-prefixed names that match no field of the settings models (`TaskQSettings`, `WorkerSettings`, and the `TASKQ_OIDC_*` / `TASKQ_SAML_*` SSO sub-configs). It reads those two layers exactly as `load()` does, so `DOTENV_READ_ENVIRON=false` takes the process environment out of the scan and `DOTENV_READ_DOTFILES=false` takes the files out. Each unknown name is a finding naming it, stating the consequence ("a typo applies defaults silently"), and suggesting the closest real setting name — `TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS` is reported with "did you mean TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS?". Run it as the deploy smoke test's config-drift arm; the deprecated-`no-op` settings that do still load (e.g. `TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE`) are known names to the scan and keep their worker-startup announcement.

---

## TaskQSettings Reference

Applies to all commands: `worker`, `migrate`, `ui serve`, `health`.

| Env Var | Type | Default | Description | Used By |
|---|---|---|---|---|
| `TASKQ_PG_DSN` | `LibpqPostgresDsn` | `postgresql://taskq:taskq@localhost:5432/taskq` | Base Postgres DSN. Used as the fallback for `TASKQ_PG_DSN_DIRECT` and `TASKQ_PG_DSN_POOLED` when either role is unset (except a pooled-only configuration where `TASKQ_PG_DSN` and `TASKQ_PG_DSN_DIRECT` are both unset: direct/session-scoped operations then refuse rather than falling back to localhost). | all |
| `TASKQ_PG_DSN_DIRECT` | `LibpqPostgresDsn \| None` | `None` (falls back to `TASKQ_PG_DSN` unless pooled-only) | Direct (non-PgBouncer) Postgres endpoint for session-scoped and DDL roles: worker `dispatcher_pool`, `heartbeat_pool`, per-slot pool, `notify_conn`, and `leader_conn`, plus `taskq migrate up`, `taskq migrate disable-hypertables`, `taskq ui serve`, `taskq doctor`, and `taskq flows`. Combined with `TASKQ_PG_IS_POOLED` it is what keeps those roles' prepared-statement caches on: the split is real only when the two roles dial **different endpoints** (`same_pg_endpoint` percent-decodes host and database, with the host compared case-insensitively and the database compared case-sensitively, defaulting a missing port to 5432). Templating the same PgBouncer URL into both role variables is not a split — every role then reaches the pooler and is treated as pooler-facing, failing closed toward a cold statement cache rather than a cache on a remapping connection. | all |
| `TASKQ_PG_DSN_POOLED` | `LibpqPostgresDsn \| None` | `None` (falls back to explicit `TASKQ_PG_DSN`, else `TASKQ_PG_DSN_DIRECT`) | Pooled Postgres endpoint (may route through PgBouncer transaction mode; set `TASKQ_PG_IS_POOLED=true` when this endpoint is a transaction-mode pooler) for short transactional roles: worker `worker_pool` and CLI client commands (`taskq dlq *`, `taskq job cancel/retry/cancel-where`). Non-session commands (`migrate status`, `flows list/status/holds`, `queues *`, `actor-config *`, `job show/events`, `insights`, `wf cache *`) also fall back to this endpoint when only `TASKQ_PG_DSN_POOLED` is configured. | all |
| `TASKQ_PG_IS_POOLED` | `bool` | `false` | Declare that the DSN(s) TaskQ builds pools from route through a transaction-mode pooler (PgBouncer `pool_mode=transaction`, RDS Proxy, Supavisor). asyncpg cannot detect a pooler from the wire protocol, so the operator declares the topology. When `true`, every pool that actually reaches the declared pooler disables the prepared-statement cache (`statement_cache_size=0`, `max_cached_statement_lifetime=0`, overriding the two knobs below) so a prepared statement can never cross a pooler's server-connection remap. Direct roles in a split-DSN topology keep their caches; `TASKQ_PG_POOLER_PREPARED_STATEMENTS` can re-enable them on pooler-facing roles. The worker treats pooler-remap statement errors (SQLSTATE `26000`, `42P05`) as transient instead of loud errors. Applies only to pools TaskQ builds; bring-your-own pools must set the same `create_pool` kwargs themselves. | all |
| `TASKQ_PG_DIRECT_TLS` | `bool` | `false` | Connect to Postgres with direct TLS (TLS from the first byte, negotiated by the `postgresql` ALPN protocol) instead of STARTTLS. Applied to every pool TaskQ builds and every dedicated connection it opens, including the `TaskQ` client's pool and LISTEN connection. Requires an explicit `sslmode=require`, `verify-ca` or `verify-full` in the DSN; a missing sslmode or `disable`/`allow`/`prefer` raises dotenvmodel's `ValidationError` at settings load naming the conflict, never a silent fallback to STARTTLS. Leave `false` behind a PgBouncer or a server without TLS — except on PgBouncer 1.25+, which can terminate direct TLS on the client leg itself (see the [PgBouncer Configuration Pattern](#pgbouncer-configuration-pattern); its own server leg is configured separately). | all |
| `TASKQ_SCHEMA_NAME` | `str` | `taskq` | Postgres schema for all TaskQ tables. Must match `^[A-Za-z_][A-Za-z0-9_]*$`. Read by workers, the CLI, the admin UI **and** the `TaskQ` client. An explicit `schema=` argument wins, followed by an injected settings object's `schema_name`; with `settings=None`, the client resolves this variable through the same process-env → `.env` cascade the worker reads, validating it alone so an unrelated malformed `TASKQ_*` value cannot break `TaskQ()` construction. | all |
| `TASKQ_STATEMENT_CACHE_SIZE` | `int` | `512` | Size of the per-connection prepared-statement LRU asyncpg keeps on TaskQ's role pools (the per-slot actor pool caps it at 32 to bound generated-SQL memory). asyncpg's default of 100 thrashes on TaskQ's read paths (`list_jobs` alone renders 384+ filter-combination variants). `0` disables the cache (see [The `0` convention](#the-0-convention)). Applies only to pools TaskQ builds; bring-your-own pools must pass the same `create_pool` kwarg themselves. See [ops.md: Database performance knobs](ops.md#database-performance-knobs). | all |
| `TASKQ_MAX_CACHED_STATEMENT_LIFETIME` | `int` (seconds) | `3600` | How long a prepared statement may stay in asyncpg's per-connection cache on every pool TaskQ builds. asyncpg's default of 300 s re-prepares statements on long-lived workers. `0` caches indefinitely: the *opposite* polarity of `TASKQ_STATEMENT_CACHE_SIZE` two rows up (see [The `0` convention](#the-0-convention)). Same TaskQ-built-pools-only scope as `TASKQ_STATEMENT_CACHE_SIZE`. | all |
| `TASKQ_MAX_CACHEABLE_STATEMENT_SIZE` | `int` (bytes) | `131072` | Longest statement text asyncpg prepares and caches on every role-aware pool TaskQ builds. asyncpg's own default is 15 KiB, which is below TaskQ's largest rendered write statement (the comment-stripped dispatch claim is ~20 KB, the reclaim sweep ~5 KB), so with the shipped default the claim was re-parsed and re-planned on every round no matter what `TASKQ_STATEMENT_CACHE_SIZE` said. 128 KiB covers it with headroom. The per-connection cost is at most this value times `TASKQ_STATEMENT_CACHE_SIZE`; direct dispatcher connections pin `plan_cache_mode = force_custom_plan` at connect and in each release-reset batch, so every cached claim is planned against the values it binds without an extra claim-round statement; a dispatcher behind a transaction pooler keeps the large claim unnamed instead. The standalone `make_pg_pool_factory` retains asyncpg's 15 KiB default unless explicitly configured, because it has no role/topology argument. Min: 1024. | all |
| `TASKQ_PG_POOLER_PREPARED_STATEMENTS` | `bool` | `false` | Opt into prepared statements across a transaction-mode pooler, for a PgBouncer >= 1.21 configured with `max_prepared_statements > 0` (`0` disables tracking, so the opt-in has nothing to rely on). Under `TASKQ_PG_IS_POOLED` the cache is otherwise forced to `0`/`0`; setting this keeps the tuned statement-cache pair on the pooler-facing roles instead, and the dispatcher pool keeps asyncpg's 15 KiB cacheable cap (its claim statements are executed as unnamed, always custom-plan statements). Requires `TASKQ_PG_IS_POOLED=true`: with no declared pooler there is no pooler-facing role to act on, so the combination is refused at load rather than left as a silent no-op. Only correct when the pooler really does track prepared statements across server-connection remaps; on a plain transaction-mode pooler the first rebind fails with SQLSTATE `26000`. | all |
| `TASKQ_REDIS_URL` | `RedisDsn \| None` | `None` | Optional Redis URL. Required for real-time SSE progress fanout in the admin UI. A `TaskQ` client also uses it when supplied through `settings=` and no explicit `redis_url=`/`redis_client=` replaces it. | worker, ui serve, client (injected settings) |
| `TASKQ_REDIS_PROTOCOL` | `Literal[2, 3] \| None` | `None` | Optional Redis wire protocol version: `2` for RESP2 (e.g. Dragonfly or deployments requiring RESP2) or `3` for RESP3. Default `None` leaves redis-py's default (RESP3) or any `?protocol=` query parameter in `TASKQ_REDIS_URL` intact. When `TASKQ_REDIS_URL` carries a `?protocol=` query parameter, the URL parameter takes precedence in redis-py's `from_url`. Any value other than `2`, `3`, or unset/empty is rejected at settings load. | worker, ui serve, client |
| `TASKQ_PG_CREDENTIAL_PROVIDER` | `str \| None` | `None` | `module:attr` reference to a `PgCredentialProvider`. Overridden by `--pg-credential-provider` on the commands that accept it (see [CLI reference](cli.md)). See [Managed identities](managed-identities.md). | worker, workgroup, migrate, queues, actor-config, queue migrate, insights, dlq, job, flows, wf cache, doctor, ui serve |
| `TASKQ_REDIS_CREDENTIAL_PROVIDER` | `str \| None` | `None` | `module:attr` reference to a `RedisCredentialProvider`. Requires `TASKQ_REDIS_URL` unless the ref resolves to `taskq.auth:USE_STATIC_CREDENTIALS`, directly or from a factory. Overridden by `--redis-credential-provider`. | worker, workgroup, ui serve |
| `TASKQ_RELOAD_INTERVAL` | `float \| None` (seconds) | `None` (derived from the lease) | Cadence of the credential hot-reload (the same path as SIGHUP): every provider-backed pool and connection is rebuilt on a fresh credential with no external signal required; the rotation path for platforms without SIGHUP (e.g. Windows) and for hands-off scheduled rotation (e.g. ~720 s for AWS IAM's 15-minute tokens). Unset, the cadence is derived from the lease the provider grants when it reports one: a Vault dynamic credential is rebuilt at half its lease TTL (`taskq.auth.ReloadSchedule`); a dynamic username+password lease-pair provider that reports no lease warns at startup, and only SIGHUP / `deps.request_reload()` rotate it. Only factory-backed resources are rebuilt; DSN/static credentials are unaffected. Must be > 0. | worker, workgroup health pool, ui serve |
| `TASKQ_ENVIRONMENT` | `str \| None` | `None` | Deployment label; does not select `.env` files (that is `ENV`'s job). Values `dev` or `development` suppress the unauthenticated-admin warning. Any other value triggers it. | all |
| `TASKQ_POOL_MAX_INACTIVE_LIFETIME` | `float` (seconds) | `300.0` | asyncpg `max_inactive_connection_lifetime`: closes connections idle longer than this. Applied to every pool TaskQ builds (worker role pools, the per-slot pool, the `TaskQ` client pool, the CLI/UI pools), and each pool jitters the value by up to 25% in either direction so a fleet booted together does not recycle every warmed connection on the same tick. Every pool keeps its maintained floor at 0 unless `TASKQ_POOL_MIN_SIZE` says otherwise. | all |
| `TASKQ_POOL_MIN_SIZE` | `str` | `auto` | asyncpg `min_size` floor. `auto` resolves to `0` when a credential provider is active (a maintained floor pins a connection that then never rotates onto a fresh credential) and `1` for a static-DSN pool, so a quiet pool keeps one warm connection instead of draining to zero. The one deliberate exception: the `taskq flows` verbs' one-command pools pin `min_size=0` regardless of this setting — they live for exactly one command, so a maintained floor would only delay the close. A non-zero value exempts that many connections from `TASKQ_POOL_MAX_INACTIVE_LIFETIME`. Set a non-negative integer to pin the floor yourself on a static-credential pool; a non-zero floor is refused at load when `TASKQ_PG_CREDENTIAL_PROVIDER` names a real provider, because it would prevent credential rotation; the literal `taskq.auth:USE_STATIC_CREDENTIALS` ref is exempt because it selects the static DSN path. A value above a role pool's own maximum (`TASKQ_DISPATCHER_POOL_SIZE`, `TASKQ_HEARTBEAT_POOL_SIZE`, the derived `TASKQ_MAX_CONCURRENCY * 1.5`) is likewise refused at load, naming every ceiling that has to rise. | all |
| `TASKQ_POOL_MAX_QUERIES` | `int` | `1000000` | asyncpg `max_queries`: how many queries a pooled connection serves before the pool closes it and opens a replacement, inline on the releasing checkout. asyncpg's own 50 000 recycles a connection every few minutes on a busy worker, and each replacement pays a TCP connect, a TLS handshake and (on a managed identity) a credential fetch on the hot path. Min: 1. | all |
| `TASKQ_PG_CONNECT_TIMEOUT` | `float` (seconds) | `10.0` | Per-host connect timeout for every pool TaskQ builds (asyncpg's `timeout`; its own default is 60 s). Bounds connection establishment only, never a query (that is the pool's `command_timeout`). Must be >= 1.0. | all |
| `TASKQ_PG_TCP_KEEPALIVE` | `bool` | `true` | Set `SO_KEEPALIVE` (30 s idle, 5 s interval, 3 probes) on every PostgreSQL socket TaskQ owns: the pooled connections (worker role pools, the per-slot pool, the `TaskQ` client pool, the CLI/UI pools), the dedicated LISTEN and leader/election/cron connections, and the client's reclaim LISTEN connection. A load balancer or NAT between a worker and its database drops an idle flow silently; without keepalive the next statement discovers it as a dead connection mid-round. Set `false` only behind a proxy that strips the option. | all |
| `TASKQ_ADMIN_ACQUIRE_TIMEOUT` | `float` (seconds) | `5.0` | Bounds every wait an admin UI, progress, or SAML login callback request makes for a backend resource before its own query runs: Postgres pool checkouts (including shared SAML replay-store checkouts) and Redis reads. A pool with every connection wedged, or a black-holed broker, answers the request with `503` (`Retry-After: 2`) — or fails closed on SAML callback — after this long instead of hanging it, and every request behind it, until the client gives up; the query itself is bounded by the pool's `command_timeout`. Must be > 0. | ui serve |
| `TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS` | `float` (milliseconds) | `4000.0` | Server-side `statement_timeout` applied via `SET LOCAL` to each bounded batch of foreground schedule bulk drains (`disable_schedules_for_actors`, `recover_auto_disabled_schedules`, and `prune_orphan_schedules`). Decoupled from `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` because schedule drains write only `cron_schedules` rows (never `job_events`) and are not constrained by `reclaim_event_visibility_delay`. Range: `50.0`–`86400000.0` ms (one day). Widening past `8000.0` ms (80% of the 10 s TaskQ client pool floor) scales a TaskQ-built client pool's `command_timeout` upward (`budget / 0.8`) so server-side `57014` still fires before asyncpg's client timer; see [Derived Values](#derived-values). | client, worker |
| `TASKQ_ADMIN_MAX_SSE_CONNECTIONS` | `int` | `50` | Maximum concurrent SSE connections the admin UI will serve. Min: 1. | ui serve |
| `TASKQ_PROGRESS_MAX_SSE_CONNECTIONS` | `int` | `50` | Maximum concurrent per-job progress SSE streams each mounted progress router will serve. Every mount owns a separate budget; one mount's streams do not consume another's permits. Each stream holds a Redis pubsub subscription and an asyncio task for as long as the client stays connected, so an uncapped endpoint is a resource-exhaustion surface on the app hosting the pipeline. Min: 1. | ui serve, embedded progress routers |
| `TASKQ_PROGRESS_REQUIRE_AUTH` | `bool` | `true` | When `true` (the default), `taskq.web.progress.create_router` raises `RuntimeError` if `auth_dependency` is `None` in a non-dev environment, failing closed. Set to `false` to allow unauthenticated per-job progress/state endpoints in non-dev (not recommended, only for deployments that authenticate at the ingress). | ui serve |
| `TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` | `int` | `30` | How recently a worker must have written `last_seen_at` to count as alive: the admin UI's orphan-queue banner and leader `watchdog_healthy`, and on the worker side the leader's `taskq.queue.live_workers` gauge and the stranded-jobs detector's unserved-queue arm. Measured by Postgres against the statement clock. Must comfortably exceed `TASKQ_HEARTBEAT_INTERVAL`. Min: 1. | ui serve, worker (leader) |
| `TASKQ_ADMIN_HOST` | `str` | `0.0.0.0` | Bind address for `taskq ui serve`. | ui serve |
| `TASKQ_ADMIN_PORT` | `int` | `8080` | Bind port for `taskq ui serve`. Range: 1-65535. | ui serve |
| `TASKQ_ADMIN_URL` | `str` | `http://localhost:8080` | Public base URL of the admin UI as seen from a browser. Used to construct redirect URLs. Override when admin and app run on different hosts or ports. | ui serve |
| `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` | `float` | `2.0` | How often polling admin pages refresh PG in polling/degraded mode. The dead-letter pages do not poll. Min: 0.1. | ui serve |
| `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET` | `bool` | `false` | When `True`, the admin UI shows a reset button on the rate-limits page and serves the `POST /rate-limits/{bucket_name}/reset` endpoint. Default `False` for safety. | ui serve |
| `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` | `bool` | `false` | Second opt-in for the dead-letter redrive routes (`POST /dead-letters/{dead_letter_id}/redrive` and `POST /dead-letters/redrive`): a redrive runs the source actor again, so it needs this on top of `TASKQ_ADMIN_ACTIONS_ENABLED`. Discard is gated by the actions flag alone. Default `False` for safety. | ui serve |
| `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` | `bool` | `false` | Second opt-in for `GET` and `POST /jobs/bulk-cancel`, on top of `TASKQ_ADMIN_ACTIONS_ENABLED`. The GET reviews a filtered target and the POST cancels it up to `TASKQ_ADMIN_BULK_CANCEL_MAX`. Default `False` for safety. | ui serve |
| `TASKQ_ADMIN_BULK_CANCEL_MAX` | `int` | `500` | Most jobs one `POST /jobs/bulk-cancel` may write. The preflight counts at most this many plus one and refuses a larger target with `409` before any writes; the write carries the same cap. Range: `1`-`10000`. | ui serve |
| `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED` | `bool` | `true` | When `false`, the admin UI serves no workflow surface: the Workflows tab, the `/workflows*` pages, `/api/runs/*`, the flow progress stream, and the `/sse/holds` feed all answer `404`, and the pages that name a run render its id without a link. Workflow-row cancel/retry/redrive safety guards are unchanged. `create_router(enable_workflows=...)` overrides it per mount. | ui serve |
| `TASKQ_ADMIN_UI_REQUIRE_AUTH` | `bool` | `true` | When `true` (the default), `create_router` raises `RuntimeError` if `auth_dependency` is `None` in a non-dev environment, failing closed. Set to `false` to allow an unauthenticated admin UI in non-dev (not recommended; only for air-gapped or localhost-only deployments). | ui serve |
| `TASKQ_ADMIN_ACTIONS_ENABLED` | `bool` | `false` | When `true`, the admin UI permits destructive actions (run schedule now, retry job, cancel job, defer a queued job (snooze), pause/resume a queue, and set or clear a queue's `max_concurrent` and `max_concurrent_per_key` caps). Default `false`: prevents on-demand triggering of registered business logic, silent suppression of scheduled work, and unreviewed capacity changes via the admin UI without explicit opt-in. Separate from `auth_dependency`, which controls read access to all admin routes. | ui serve |
| `TASKQ_ADMIN_UI_FRAME_ANCESTORS` | `str` | `none` | Who may frame admin pages: `none` (the default, nobody) or `self` (the admin UI's own origin, for a host app that embeds the admin UI in its dashboard). Emitted as both `Content-Security-Policy: frame-ancestors ...` and the legacy `X-Frame-Options` (DENY / SAMEORIGIN). Anything else fails at settings load: a typo that silently became "no header" would take the clickjacking defence off in exactly the deployment that believed it had configured it. | ui serve |
| `TASKQ_ADMIN_UI_SECURE_COOKIES` | `bool` | `true` | Sets the `Secure` flag on the admin UI's CSRF cookie. A configured value, not one inferred from `request.url.scheme`: behind a TLS-terminating edge (Azure Application Gateway, App Service) the app sees plain http, so an inferred flag is silently dropped on a connection the browser reached over HTTPS. Set `false` only for local http dev, where the browser rejects a Secure cookie and the admin UI stops working. | ui serve |
| `TASKQ_SSO_BACKEND` | `str` | `none` | Selects the SSO backend for the admin UI: `none` (default, unauthenticated/BYO-auth), `oidc` (`taskq-py[oidc]`), or `saml` (`taskq-py[saml]`). See [sso.md](sso.md). | ui serve |
| `TASKQ_HEALTH_TOKEN` | `SecretStr` | `""` (empty) | Bearer token for machine-to-machine access to the health/metrics endpoints exposed by `taskq ui serve` and the workgroup supervisor's aggregate TCP health listener (`[supervisor].health_port` / `TASKQ_HEALTH_PORT`). When set, must be a non-empty printable ASCII token with no spaces, tabs, or ASCII control characters (`0x00`–`0x1F`, `0x7F`; trailing newlines from mounted secret files fail fast at startup/validation), and those surfaces require a matching `Authorization: Bearer <token>` header. Standalone/child worker TCP health (`taskq worker`) and Prometheus scrape listeners never check it. Leave empty for unauthenticated cluster-internal access, but see `TASKQ_HEALTH_REQUIRE_TOKEN`, which fails closed on an empty token outside dev. Typed `SecretStr`, so the value is masked in `repr` and logs. | ui serve, workgroup supervisor |
| `TASKQ_HEALTH_REQUIRE_TOKEN` | `bool` | `true` | When `true` (the default), both `taskq ui serve` and the workgroup supervisor's aggregate TCP health listener raise `RuntimeError` if `TASKQ_HEALTH_TOKEN` is empty in a non-dev environment, failing closed. Set to `false` to allow unauthenticated access in non-dev (e.g. when relying on network policy instead of a bearer token). | ui serve, workgroup supervisor |
| `TASKQ_MIGRATE_ON_START` | `bool` | `false` | Apply pending `pre`-phase migrations only before the process accepts its first request (does not apply `post`-phase migrations; run `taskq migrate up` on fresh installs or `taskq migrate up --phase post` after a rolling deploy so `SchemaStatus.is_current` converges, whereas `SchemaStatus.is_ready` ignores pending `post` migrations). Aborts startup if migrations fail. | ui serve |
| `TASKQ_EXAMPLE_HOST` | `str` | `0.0.0.0` | Bind address for the example trigger app. Ignored by worker and admin. | example app |
| `TASKQ_EXAMPLE_PORT` | `int` | `8000` | Bind port for the example trigger app. Ignored by worker and admin. | example app |

See [admin-ui.md](admin-ui.md) for admin-specific behaviour driven by these vars.

### Lock-wait budgets

Five knobs bound how long enqueue and admission statements wait on their advisory locks before giving up. The first three are `TaskQSettings` fields (the **client/enqueue path**: a producer process never loads `WorkerSettings`, so these budgets live on the base class); the last two are `WorkerSettings` fields (the **worker admission path**: the Postgres rate-limit acquires, see [rate-limiting.md](rate-limiting.md)). All five are finite floats in milliseconds, ship the same 5000 ms default, and share one `0` polarity: `0` or less waits indefinitely server-side (the `lock_timeout` GUC convention - see [The `0` convention](#the-0-convention); prefer a large finite value). Widening a budget past its default re-derives the per-query bound of every pool TaskQ builds, so the server-side refusal still fires before the pool's client-side timer; see [Derived Values](#derived-values).

| Env Var | Type | Default | Effect | Used By |
|---|---|---|---|---|
| `TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS` | `float` (milliseconds) | `5000.0` | Bounded wait for the `max_pending` advisory lock on the single-enqueue path (the count-then-insert serialisation per capped actor). Exhaustion raises `MaxPendingLockTimeoutError` - the same typed backpressure as a cap rejection, and the denial consumes retry budget - so widen during an outage that slows lock holders rather than letting the fixed ceiling convert slow holders into refused enqueues. | client (enqueue) |
| `TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS` | `float` (milliseconds) | `5000.0` | Bounded wait for the `unique_for` single-flight advisory lock on the single-enqueue path (the identity preflight-then-insert serialisation). Exhaustion raises `UniqueForLockTimeoutError` with retry-yields-dedup guidance: the correct contention outcome is usually the dedup return, so a `unique_for` caller may want a longer wait than the `max_pending` budget before giving up on the answer. | client (enqueue) |
| `TASKQ_IDEMPOTENCY_LOCK_TIMEOUT_MS` | `float` (milliseconds) | `5000.0` | Bounded wait for the idempotency token INSERT's speculative-lock conflict - another transaction's uncommitted row with the same `(idempotency_scope, idempotency_key)`; on a transactional consumer the holder is the actor's own open transaction, so this budget bounds the victim. Exhaustion raises `IdempotencyKeyLockTimeoutError`: the dedup answer could not be determined in time; retry the same enqueue, which typically dedupes against the now-visible winner. | client (enqueue) |
| `TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` | `float` (milliseconds) | `5000.0` | Bounded wait for the `rate_limit_buckets` row lock on the token-bucket Postgres acquire and refund. With the Postgres fallback enabled a Redis outage funnels every admission through this lock, so the bound is what stops one black-holed holder stalling a bucket's admission. Exhaustion is an admission **denial**, not a failure: the acquire fails closed and the denial's retry hint is one more budget. | worker (admission) |
| `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS` | `float` (milliseconds) | `5000.0` | Bounded wait for the sliding window's admission lock on Postgres: the per-bucket advisory lock on the log style, the `rate_limit_buckets` row lock on the GCRA style. Separate knob from `TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` because the two limiter shapes hold their locks across different critical sections. Exhaustion fails closed as a denial whose retry hint is one more budget. | worker (admission) |

### SSO sub-settings (`TASKQ_OIDC_*` / `TASKQ_SAML_*`)

Selecting `TASKQ_SSO_BACKEND=oidc` or `saml` activates two dedicated sub-config classes, `OIDCSettings` (loaded from `TASKQ_OIDC_*` env vars) and `SAMLSettings` (loaded from `TASKQ_SAML_*`). Each field carries a full description in `src/taskq/settings.py`; the walkthrough, defaults and per-field tables live in [sso.md](sso.md). Summary:

| Class | Env prefix | Fields |
|---|---|---|
| `OIDCSettings` | `TASKQ_OIDC_` | `ISSUER`, `CLIENT_ID`, `CLIENT_SECRET` (secret), `REDIRECT_URI`, `SESSION_SECRET` (secret), `SESSION_MAX_AGE_SECONDS`, `SCOPE`, `GROUP_CLAIM`, `ALLOWED_GROUPS` |
| `SAMLSettings` | `TASKQ_SAML_` | `ENTITY_ID`, `ACS_URL`, `IDP_ENTITY_ID`, `IDP_SSO_URL`, `IDP_X509_CERT`, `SP_X509_CERT`, `SP_PRIVATE_KEY` (secret), `SESSION_SECRET` (secret), `SESSION_MAX_AGE_SECONDS`, `GROUP_ATTRIBUTE`, `ALLOWED_GROUPS`, `ALLOW_COOKIELESS_FALLBACK` |

Both `SESSION_SECRET` fields sign session cookies: use at least 32 bytes of random data, and rotate to invalidate all sessions. `ALLOWED_GROUPS` is a comma-separated group allowlist on either backend.

These sub-configs stay **environment-backed**: `settings.oidc` and `settings.saml` read their `TASKQ_OIDC_*` / `TASKQ_SAML_*` variables lazily from the environment on first access, whatever a programmatically injected settings object carries — they are not fields a `settings=` mapping or instance overrides. Programmatic SSO configuration constructs the `OIDCAuthConfig` / `SAMLAuthConfig` factories directly; see [sso.md](sso.md).

---

## Programmatic settings injection

The env/`.env` cascade is one of two ways to configure TaskQ. An application that embeds TaskQ — a library inside someone else's service, or several isolated TaskQ surfaces in one process — cannot ask its host to mutate `os.environ`. Those hosts build settings objects programmatically and pass them to the surface that consumes them:

| Surface | Parameter | Guide |
|---|---|---|
| `TaskQ(...)` | `settings=` | [jobs-clients.md](jobs-clients.md#programmatic-settings-injection) |
| `taskq.web.admin.create_router(...)` | `settings=` | [admin-ui.md](admin-ui.md#programmatic-settings-injection) |
| `taskq.web.progress.create_router(...)` | `settings=` | [progress.md](progress.md#programmatic-settings) |

Three building blocks on `TaskQSettings` cover every form:

- **`load_from_dict({...})`** — keys are **env-var spellings** (`TASKQ_PG_DSN`, `TASKQ_SCHEMA_NAME`, …) and nothing but the dict is read: the fully hermetic constructor. The result is validated and `is_loaded` is `True`.
- **`load_with_overrides({...})`** — keys are **field names** (`pg_dsn`, `schema_name`, …). The ordinary env/`.env` cascade is resolved first and the overrides applied on top, so a field the dict does not name keeps its ambient value (a value of `None` unsets that field's ambient key). Unknown field names raise `ValueError` instead of being silently dropped.
- **`is_loaded`** — `True` after any load (`load()`, `load_from_dict`, `load_with_overrides`, `reload()`); `False` on a bare `TaskQSettings()`. Every surface that takes a caller-supplied settings object refuses an unloaded instance with `ValueError` rather than serving from field defaults nobody validated.

`load(overrides=...)`, `reload(overrides=...)`, and `with_overrides(...)` take field names too, and accept either an exact `str` (coerced through the ordinary pipeline) or an already-typed value. A typed value is adopted only when it already matches the field's declared type; anything else is refused with a `TypeCoercionError` naming both types rather than coerced. For the three PostgreSQL DSN fields that declared type is `taskq.settings.LibpqPostgresDsn`, a `PostgresDsn` restricted to `postgresql://` and `postgres://`. Pass the URL as a plain `str` to have it coerced, or construct `LibpqPostgresDsn` directly; a plain `PostgresDsn` does not satisfy the typed override and must be passed as its `str` form instead.

Each surface's `settings=` argument also accepts a plain `Mapping[str, str | None]` of field names as a shorthand for `load_with_overrides`, or `None` (the default) to keep the environment cascade. The mapping's cascade behaviour is surface-specific: `TaskQ` mappings are self-contained and restricted to client-consumed fields (rejecting `admin_port` and other fields the client does not read), while admin/progress mappings accept `TaskQSettings` field names and layer them over the full ambient cascade.

Explicit keyword arguments keep their rank over injected fields (`dsn=` over the settings' DSN, `schema=` over `schema_name`, `redis_url=`/`redis_protocol=` over the settings' Redis configuration), and `settings.reload_interval` is deliberately not honoured on `TaskQ(...)` (pass `reload_interval=`). `TaskQ` deep-copies a supplied settings instance into a detached snapshot at construction — later `open()`, retries, and reopen read that snapshot, and mutating or reloading the caller's instance afterwards cannot move the built client. Router factories do not copy a loaded instance, but their construction-time decisions (auth gate, schema default, polling/CSRF policy, and progress checkout/SSE limits) are fixed when the factory returns; rebuild the router to change those. Admin request handlers that resolve settings per request read the currently published `app.state.taskq_settings`. The per-surface precedence rules are in the guides linked above.

---

## WorkerSettings Reference

Extends `TaskQSettings`. All fields below apply to the worker process only.

### Pool Sizing

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_DISPATCHER_POOL_SIZE` | `int` | `4` | Max connections for the dispatcher pool. | Min: 1 |
| `TASKQ_DISPATCHER_COMMAND_TIMEOUT` | `float` (seconds) | `5.0` | Per-query timeout for the dispatcher pool and the TaskQ-built leader connections (election, cron, monitor), and the single deadline wrapped around each period-1 leader-loop iteration (`scheduled_wake`, cron): a stalled PG errors the iteration instead of hanging the loop past its staleness budget. On workers, this setting also bounds worker-pool checkouts for schedule writes (`create_schedule`, `converge_schedule`, `update_schedule`, `disable_schedules_for_actors`, `recover_auto_disabled_schedules`, `prune_orphan_schedules`) and derives `update_schedule`'s per-transaction `SET LOCAL lock_timeout` (`round(timeout × 1000)` ms) and `SET LOCAL statement_timeout` (`max(lock_ms + 500, lock_ms × 2)` ms); on `TaskQ` client instances (which load `TaskQSettings`, not `WorkerSettings`), those schedule-write pool checkouts stay fixed at the `5.0` s default (`5000` ms `lock_timeout` / `10000` ms `statement_timeout` on `update_schedule`). When the watchdog is enabled, load fails unless `timeout + 1.0 < max(1.0 × TASKQ_WATCHDOG_TICK_GRACE_FACTOR, TASKQ_WATCHDOG_STALE_FLOOR)` for the period-1 leader loops (the producer loop is not checked), so a timeout-capped iteration can never false-trip the stale-loop detector. **At defaults this caps the value just under `9.0`**: a larger value fails at settings load and the worker will not start. Raising it requires raising `TASKQ_WATCHDOG_STALE_FLOOR` too; see [Validation Constraints](#validation-constraints). (Default was 10.0 before 1.x: equal to the floor, which produced exactly that false trip.) For the dispatcher **pool** this configured value is the floor of the applied bound, not the bound itself; it is re-derived upward from a widened admission lock budget; see [Derived Values](#derived-values). | Min: 1.0; must be < 9.0 at default watchdog settings; cross-field, see above |
| `TASKQ_SLOT_COMMAND_TIMEOUT` | `float \| None` (seconds) | `None` (unbounded) | Per-statement timeout for the per-slot transaction pool — the connections actors run on above `max_concurrency=1`. Unset (the default) means no per-statement bound: the pool inherited `TASKQ_DISPATCHER_COMMAND_TIMEOUT`, which silently cancelled any actor query slower than 5 s above `max_concurrency=1` while the same actor ran unbounded at `max_concurrency=1`. Job execution is already bounded by `start_to_close` and the lock lease; set this only as an additional guard against a single runaway statement. The pool checkout stays bounded by `TASKQ_DISPATCHER_COMMAND_TIMEOUT`; the readiness probe keeps its dedicated `TASKQ_HEALTH_PG_PING_TIMEOUT` bound either way. | Min: 1.0 |
| `TASKQ_DISPATCH_OVERSAMPLE` | `int` | `2` | Multiplier for per-actor candidate gathering in the dispatch SQL. Each LATERAL reads `residual × oversample` candidates. Higher values absorb more identity-key collisions and multi-producer contention. Default 2 (tolerates 50% dupe identities). Set 1 when no `identity_key` is used and single-producer. Range: 1-1000. | Min: 1; Max: 1000 |
| `TASKQ_CLAIM_CURSOR_RESET_SECONDS` | `float` (seconds) | `0` (disabled) | OPT-IN. The claim cursor's jitter reset interval (backend/_claim_cursor.py): when enabled, each worker's dispatch keeps a per-queue high-water mark of successfully-claimed job ids (UUIDv7) and bounds the claim query's candidates at it, so the B-tree seek can land on live tuples instead of degenerating through the dead tuples a pinned MVCC horizon leaves behind. The bound is a selection predicate: a pending row whose id falls below it (a skewed producer's clock, a row the round's window never reached) is invisible to the claim query until the reset forgets the cursor - this interval, jittered ±50% per entry, armed at the entry's creating claim, never extended by later claims: the bound on how long any row can be stranded. Round-robin queues are exempt. Disabled by default on measured evidence (the bound's full-path win is plan-dependent on this codebase's multi-surface claim CTE - see the `TaskQClaimLatencyDegraded` runbook); enable it for single-queue, monotone claim streams with fresh statistics. | Min: 0.0 (0 disables the cursor); Max: 86400.0 |
| `TASKQ_HEARTBEAT_POOL_SIZE` | `int` | `4` | Max connections for the heartbeat pool. | Min: 1 |
| `TASKQ_HEARTBEAT_COMMAND_TIMEOUT` | `float` (seconds) | `2.0` | Per-query timeout for the heartbeat pool: deliberately tighter than `TASKQ_DISPATCHER_COMMAND_TIMEOUT`, since a beat slower than the tick cannot keep a lock lease alive. Raise it on a loaded or cross-region Postgres: `TASKQ_MAX_HEARTBEAT_FAILURES` consecutive timeouts self-terminate the worker. | > 0 |
| `TASKQ_MAX_CONCURRENCY` | `int` | `8` | Max concurrent jobs per worker process. `worker_pool` size is derived as `int(max_concurrency * 1.5)`. When a LOOP-scope `asyncpg.Connection` is registered, it also sizes the per-slot transaction pool (`max_concurrency + 1` direct connections, fully warmed at boot); changes require a worker restart and move the direct-connection budget. | Min: 1 |
| `TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE` | `bool` | `false` | Deprecated no-op, accepted so configurations that set it keep loading: dispatch is assignment-routed now, so the flag has nothing left to apply. The worker logs a deprecated-setting warning at startup when it is set; remove it from the environment. | n/a |

For the fleet-level connection budget these pools feed into (per-worker counts, idle floors, the
PgBouncer recommendation threshold), see [ops.md: Sizing](ops.md#4-sizing-workers-and-postgres-connections).

### Timing and Liveness

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_HEARTBEAT_INTERVAL` | `float` (seconds) | `10.0` | Period between heartbeat ticks. | Min: 0.5 |
| `TASKQ_LOCK_LEASE` | `float` (seconds) | `60.0` | Time before an unrenewed job lock is reclaimed by the sweep. Must be >= max(`TASKQ_HEARTBEAT_INTERVAL`, `TASKQ_HEARTBEAT_COMMAND_TIMEOUT`) + (`TASKQ_MAX_HEARTBEAT_FAILURES` + 1) × (`TASKQ_HEARTBEAT_INTERVAL` + `TASKQ_HEARTBEAT_COMMAND_TIMEOUT`), the worst coherent failed-beat cascade (58 at the defaults), and must exceed `TASKQ_WATCHDOG_LOOP_LAG_BUDGET` + `TASKQ_HEARTBEAT_INTERVAL` (a stalled loop dies before its leases expire). The group-crash corner (a crashed TaskGroup's cancel reaching a consumer before the shutdown anchor stamps, so the release park takes the unanchored cleanup-grace bound and the lease cap does not apply) is only exposed when `lock_lease < cleanup_grace_period + heartbeat_interval + 5s` (the unanchored park plus the terminal-write budget); the cascade invariant already excludes that for heartbeat intervals above `(cleanup_grace + 5s) / 3` (~5s at the default cleanup), and the `cancellation + cleanup < lock_lease` invariant squeezes what is left further (the exposed band also needs `cancellation_grace < heartbeat_interval + 5s`), so only a tightly-graced config with a tiny heartbeat can load into the corner, and it is a startup-warning tier concern, not a validation. | Min: 1.0; see [Validation Constraints](#validation-constraints) |
| `TASKQ_LEADER_LEASE` | `float` (seconds) | `40.0` | How long the maintenance leader's lease is trusted without a renewal; another pod takes leadership once it lapses, so this plus `TASKQ_HEARTBEAT_INTERVAL` bounds failover from a leader that went silent. Renewed every heartbeat interval, and never honoured at less than 4 of them: raising the heartbeat interval alone raises the effective lease rather than shortening the renewal margin. | Min: 1.0 |
| `TASKQ_LEADER_WAKE_JITTER` | `float` (seconds) | `0.25` | Upper bound of the random delay a follower waits between hearing a leader's resign broadcast (the leadership wake channel) and re-running its fenced elect, so a waking fleet does not land on the lease row in the same millisecond. `0` disables the damping delay. The broadcast is a hint: a follower that never hears it elects on the next heartbeat tick, which is also the bound for a leader killed before it can broadcast. | Min: 0.0 |
| `TASKQ_LEADER_ENABLED` | `bool` | `true` | Enable maintenance leader election and leader-gated maintenance loops on this worker. Set to `false` on dedicated job-processing replicas when a separate leader deployment owns cluster maintenance, or when the database role has no grants on `maintenance_leader`: `open_worker_deps` skips opening `leader_conn` (saving one dedicated direct Postgres connection per worker) and the leader runtime runs only the worker-local keyed-eviction sweep and `backlog_detection` loop. Ensure at least one replica in the schema keeps `TASKQ_LEADER_ENABLED=true` so recovery sweeps, scheduled promotion, cron, and pruning continue running. | n/a |
| `TASKQ_WORKFLOWS_ENABLED` | `bool` | `true` | Enable workflow maintenance sweeps, workflow progress and run-hold samplers, and the `wf_emit_capacity` drain loop on this worker, and keep it eligible to execute workflow bodies (`workers.metadata.workflow_execution`; `false` stamps `workflow_execution=False` at boot and logs `worker-workflows-disabled`, including on leaderless job-processing replicas). Set to `false` on deployments that run plain actors only or connect with a least-privilege database role that has no grants on `wf_*` tables: core retention/expiry maintenance then runs without the workflow-liveness holds, and a catalog warning (`expiry-workflow-hold-disabled` once per process, `prune-workflow-holds-disabled` once per prune invocation) fires when the schema still carries `wf_*` relations — the state where disabled holds can prune rows live workflow runs still need. When `true`, missing `wf_*` privileges surface loudly through the loop unexpected-error guard rather than being silently ignored. | n/a |
| `TASKQ_MAX_HEARTBEAT_FAILURES` | `int` | `3` | Consecutive heartbeat failures before the worker self-terminates. | Min: 1 |

### Leader Sweep Intervals

The leader runs periodic sweep cycles that reclaim expired locks, expire results, clean up stale workers, evict idle keyed refs, and collect metrics. These settings control the cadence of each sub-task within a sweep cycle, and the event-writer knobs bound each sweep's database work per batch.

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_SWEEP_INTERVAL` | `float` (seconds) | `30.0` | Period between leader sweep loop iterations: reclaim expired locks, sweep expired results, clean up stale workers, and evict idle keyed refs. Lower values reduce recovery latency for crashed workers at the cost of more frequent PG queries. | Min: 1.0 |
| `TASKQ_QUEUE_DEPTH_INTERVAL` | `float` (seconds) | `15.0` | Period between queue-depth metrics sampling iterations. | Min: 1.0 |
| `TASKQ_RESERVATION_SLOTS_INTERVAL` | `float` (seconds) | `15.0` | Period between reservation-slot and tenant-partition metrics sampling iterations. | Min: 1.0 |
| `TASKQ_QUEUE_CAP_REFRESH_INTERVAL` | `float` (seconds) | `30.0` | Fallback poll cadence for a worker's live queue `max_concurrent` refresh. The primary trigger is the `queue_control_channel` notification, which rides the worker's existing NOTIFY connection; this interval bounds how long a missed notification can keep a worker on a stale cap. For a cap the worker already holds, the slot rows remain authoritative across a stale shrink; a newly created cap takes effect at the worker's next refresh. | Min: 1.0 |
| `TASKQ_STRANDED_JOBS_INTERVAL` | `float` (seconds) | `60.0` | Period between stranded-jobs detector sweeps (the leader's checks for pending/scheduled rows that cannot make progress; the closed reason set is `no_actor_config`, `unserved_queue` and `stamp_unresolved` — the dispatch-invisible rows — plus `workflow_root_missing` — a workflow row whose run has lost its own `__flow__` root row; the full reason contract lives on `taskq.jobs.stranded` in observability.md and the runbook); each check publishes `taskq.jobs.stranded` and warns. | Min: 1.0 |
| `TASKQ_EVENT_WRITER_BATCH_SIZE` | `int` | `100` | Rows per committed batch for every writer of `job_events` rows (the expired-lock and deadline sweeps, bulk cancel, actor deregistration), and for the scheduled-to-pending promotion batch, which writes no event rows but takes the same per-tick bound. Keeps each batch transaction inside the `reclaim_event_visibility_delay` margin; the server-side `statement_timeout` remains the enforcement if a batch exceeds it. The loop drains the remainder across further batches/calls. | Range: 1-10000 |
| `TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS` | `float` (milliseconds) | `1750.0` | Server-side `statement_timeout` applied to each event-writer batch transaction via `SET LOCAL`. Defaults to 7/8 of the 2 s `reclaim_event_visibility_delay` margin: a batch that cannot finish inside the watermark margin is aborted by the server rather than silently corrupting reclaim-event delivery. | Range: 50.0-86400000.0 (one day) |
| `TASKQ_EVENT_WRITER_REDUCED_BATCH_DIVISOR` | `int` | `4` | Divisor for the reduced event-writer batch tier: once a worker's sweeps trip the batch-size breaker, batches shrink to `max(1, event_writer_batch_size / this)`. Only a degradation ceiling; raising it makes the degraded tier closer to the normal one. | Range: 2-1000 |
| `TASKQ_SWEEP_BREAKER_FAILURE_THRESHOLD` | `int` | `3` | Consecutive sweep-batch cancellations (within `TASKQ_SWEEP_BREAKER_WINDOW_SECS`) before the batch-size breaker latches to the reduced tier for the rest of the process lifetime. Any success between failures resets the consecutive count; a latched breaker does not unlatch. | Min: 1 |
| `TASKQ_SWEEP_BREAKER_WINDOW_SECS` | `float` (seconds) | `600.0` | Rolling window the sweep breaker counts consecutive failures within. | Min: 1.0 |
| `TASKQ_SWEEP_DRAIN_BATCHES` | `int` | `8` | Maximum event-writer batches the leader's sweep loop executes per sweep per tick before leaving the remainder to the next tick. Bounded so one iteration cannot monopolise the loop; every batch commits, so a stopped drain keeps its progress. | Range: 1-1000 |
| `TASKQ_EVENT_RETENTION_PERIOD` | `timedelta` | `7d` | The age at which `job_events` rows are deleted regardless of parent-job status. The crash-reclaim outbox slice (`kind='state_change' AND detail->>'reason'='lock_expired'`) is carved out of this window so an unread reclaim event survives it, but the carve-out is bounded: the same sweep deletes it at 100× this period, so a short retention bounds how far behind a lagging `TaskQ.watch_reclaims()` consumer may run before the stream ends with `EventRetentionGapError`. | Non-negative; `0` disables the sweep (see [The `0` convention](#the-0-convention)) |
| `TASKQ_KEYED_ROW_RECLAIM_PERIOD` | `timedelta` | `1h` | The idle age (each row's own `last_used_at` stamp) at which fleet-reclaimable keyed rows - keyed `reservation_slots` rows and PG-state-backed keyed `rate_limit_buckets` rows - are deleted. Static buckets and redis-backend keyed rows are never deleted by this sweep. | Non-negative; `0` disables the sweep (see [The `0` convention](#the-0-convention)) |
| `TASKQ_EVENT_RETENTION_BATCH_SIZE` | `int` | `10000` | `job_events` rows deleted per leader sweep tick, one committed batch, once `TASKQ_EVENT_RETENTION_PERIOD` has aged them out. | Min: 1 |
| `TASKQ_KEYED_ROW_RECLAIM_BATCH_SIZE` | `int` | `256` | Rows the fleet keyed-row reclaim sweep deletes per committed batch per tick (`reservation_slots` rows and PG-state-backed keyed `rate_limit_buckets` rows, once `TASKQ_KEYED_ROW_RECLAIM_PERIOD` has aged them idle). The constant-size bound keeps one tick's DELETE independent of the dead-worker backlog it is recovering from. | Min: 1 |

See [maintenance-sweeps.md](maintenance-sweeps.md) for why these bounds exist: the failure modes they prevent, the derivation of each default, the breaker's latching rationale, and the failure semantics of the bounded bulk operations.

### Graceful Shutdown

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_TERMINATION_GRACE_PERIOD` | `float` (seconds) | `90.0` | Total budget from SIGTERM to forced exit (the shutdown watchdog counts it down from the first shutdown signal). Must satisfy: `cancellation_grace + cleanup_grace < termination_grace − 5`, and should cover the modelled worst case `cancellation_grace + cleanup_grace + ~42s` bounded-close teardown tail (eight sequential closes, including the conditional per-slot pool and the two credential-provider closes, plus the 2s publish drain) `+ 5s` rate-limit cancellation-cleanup tail; the default does with 3s to spare (`30 + 10 + 42 + 5 = 87s`). Workers registering `@actor(isolate=True)` add the concurrent isolated-pool teardown envelope (`TASKQ_ISOLATE_KILL_GRACE + 2s`, i.e. `+4s` at the default 2s kill grace -> `46s` close tail / `91s` graceful worst case / `~96s` sibling crash) and emit `shutdown-budget-exceeds-termination-grace` under the 90s default (recommended: `TASKQ_TERMINATION_GRACE_PERIOD=100` and platform grace `>= 110s` / `120s`). Each distinct `WorkflowApp(deps_factory=...)` binding adds one more sequential 5s bounded release before the PG pools close (one binding makes the non-isolated graceful-shutdown model 92s); one or more cancelled rotations can leave superseded generations pending beside the current one, adding one bounded release per pending generation per affected binding beyond that startup model (the workflows guide's lifecycle section carries the mechanism); when that dynamic total exceeds the budget, startup logs `workflow-deps-shutdown-budget-exceeds-termination-grace` with the binding count and required grace. Before workflow deps releases and isolated actors, the ~92s sibling-crash path (nine closes) exceeds the default by 2s on per-slot workers; raise this setting when per-slot workers need a tight crash budget. A value below the worst case still loads but logs `shutdown-budget-exceeds-termination-grace` at startup. | Min: 5.0; see [Validation Constraints](#validation-constraints) |
| `TASKQ_CANCELLATION_GRACE_PERIOD` | `float` (seconds) | `30.0` | Duration of the cooperative cancel phase before force-cancel. | Min: 0.0 |
| `TASKQ_CLEANUP_GRACE_PERIOD` | `float` (seconds) | `10.0` | Force-cancel cleanup grace period. | Min: 0.0 |
| `TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY` | `float` (seconds) | `2.0` | Trailing-watermark margin that `poll_reclaim_events()` / `TaskQ.watch_reclaims()` and the lifecycle feed (`poll_job_events()` / `TaskQ.watch_events()`) apply before returning a `job_events` row, so an out-of-commit-order sibling with a lower `event_id` has time to appear first. Correctness assumes every `job_events` writer transaction commits within this margin of its INSERT; raise it if sweeps run under heavy lock contention or against very large batches, lower it if latency matters more and writes are known to be fast. A writer that exceeds the margin can cause a silently missed event. | Min: 0.0 |

See [workers.md](workers.md) for the shutdown sequence these values control.

### Watchdog (hang and deadlock detection)

Four independent detectors catch a worker that has stopped making
progress but is still running: a state that liveness probes miss,
because the event loop can be perfectly responsive while every loop that
matters has stopped. On a trip the worker logs the detector and a dump of
every asyncio task (name, coroutine, await site), then **force-exits with
code 2** so the supervisor restarts it. The event-loop lag detector is
two-tier: past `TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET` it warns (thread
dump + metric + a task dump deferred until the loop recovers, no exit);
past `TASKQ_WATCHDOG_LOOP_LAG_BUDGET` it trips.

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_WATCHDOG_ENABLED` | `bool` | `true` | Master switch for the force-exit detectors (shutdown deadline, stale loop ticks, sibling-contract enforcement, event-loop lag). Observability is NOT switched off with it: a sibling returning cleanly still emits the `sibling-returned-unexpectedly` error, and stale loops still flip `/ready`: a zombie worker must never report Ready. | n/a |
| `TASKQ_WATCHDOG_CHECK_INTERVAL` | `float` (seconds) | `1.0` | Poll cadence for the stale-tick sweep and the loop-lag thread. | Min: > 0; the lag detector's warn budget must stay above it (see `TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET`) |
| `TASKQ_WATCHDOG_TICK_GRACE_FACTOR` | `float` | `5.0` | Multiplier on a loop's own iteration period before its tick counts as stale. | Min: > 0 |
| `TASKQ_WATCHDOG_STALE_FLOOR` | `float` (seconds) | `10.0` | Lower bound on any staleness budget, so a short interval cannot produce a hair-trigger. | Min: > 0 |
| `TASKQ_WATCHDOG_LOOP_LAG_BUDGET` | `float` (seconds) | `30.0` | How long the event loop may fail to schedule before the lag detector trips. Tier 2 of the lag detector. Must stay inside `TASKQ_LOCK_LEASE` (see the lag-lease invariant below). | Min: > 0; `watchdog_loop_lag_budget + heartbeat_interval < lock_lease` |
| `TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET` | `float` (seconds) | `5.0` | Non-terminal tier 1 of the lag detector: past this much event-loop lag the worker emits a warning, a `faulthandler` thread dump, the `taskq.worker.watchdog_loop_lag_warns_total` metric, and a deferred asyncio task-stack dump that lands once the loop recovers. It never exits; the terminal tier is `TASKQ_WATCHDOG_LOOP_LAG_BUDGET`. | Min: > `TASKQ_WATCHDOG_CHECK_INTERVAL` and < `watchdog_loop_lag_budget`. The check-interval floor is the warning-storm's guard (the LedgerWatch adoption's case): the detector samples the loop once per check interval, so a healthy loop's observed lag is ~the FULL check interval — a warn budget at or below it warns and dumps every live task on EVERY healthy poll, the dump blocks the loop, and the block fires the next warn (a self-sustaining storm; the adoption team's mis-tuned-but-valid config produced 295 warn+dump pairs and starved the heartbeat). A warn budget at or above the terminal budget silently disables tier 1; the trip fires with no prior warning. Keep the warn budget comfortably above the check interval and below the terminal budget. |
| `TASKQ_WATCHDOG_LOOP_LAG_STARTUP_GRACE` | `float` (seconds) | `30.0` | Grace before the lag detector arms, covering import-heavy startup and DI bootstrap. | Min: ≥ 0 |
| `TASKQ_WATCHDOG_DUMP_INTERVAL` | `float` (seconds) | `5.0` | Interval between straggler logs (names + await sites of still-alive siblings) once the dump gate opens. | Min: > 0 |
| `TASKQ_WATCHDOG_DUMP_AFTER_FRACTION` | `float` | `0.5` | Fraction of the shutdown deadline that must be consumed before straggler dumps begin. A drain inside the front half of its budget is within expectations and stays quiet; one `shutdown-watchdog-armed` record is always logged when the countdown starts so the window is never blind. | Range: (0, 1), exclusive; at 1.0 the trip would always fire first |

The shutdown deadline is **not** a separate knob: it reuses
`TASKQ_TERMINATION_GRACE_PERIOD`, measured from the *first* shutdown
signal. That is what finally enforces the total budget the
[termination-budget constraint](#termination-budget) already validates.

#### Choosing values

Every trip is terminal, so the defaults err heavily towards *missing* a
hang rather than killing a healthy worker; a false trip under a
supervisor can become a restart loop. Two rules follow:

- **Raise budgets, don't lower them,** on constrained or heavily
  oversubscribed hosts. A loaded host with slow scheduling looks exactly
  like a mildly wedged one.
- **Keep the terminal lag budget inside the lease:**
  `watchdog_loop_lag_budget + heartbeat_interval < lock_lease` is
  validated at load: a stalled loop must die before its leases expire,
  or the leader sweep reclaims LIVE jobs' locks mid-stall.
- **Keep the warn budget above the check cadence:** the tier-1 warn
  fires when the observed loop lag passes `watchdog_loop_lag_warn_budget`,
  and a healthy loop's observed lag is ~the full
  `watchdog_check_interval` (the beat is scheduled by the same poll
  that measures it). The lattice refuses `warn_budget <= check_interval`
  at load — the mis-tuned fleet tuning (`check=0.5, warn=0.4`) is the
  warning storm that starved an adoption worker's heartbeat (each warn
  dumps every live task; the dump blocks the loop; the block fires the
  next warn). Tune `check=1.0, warn=1.5, budget=2.0`-shaped gaps.
- **Effective staleness budget** for a loop is
  `max(period × TASKQ_WATCHDOG_TICK_GRACE_FACTOR, TASKQ_WATCHDOG_STALE_FLOOR)`,
  where `period` is that loop's own interval. With the defaults, a 2 s
  sweep loop tolerates 10 s of silence and a 30 s loop tolerates 150 s.

Only loops with an unconditional periodic iteration are watched
(heartbeat, producer, the leader loops while leading). Loops that
legitimately park indefinitely (the NOTIFY listener, job consumers
waiting on an empty queue, the credential reload coordinator, and the
progress flush loop while no job has unflushed progress) drop their
liveness registration when they park, since a staleness budget would
fire on an idle worker. They are covered by the other three detectors.

Set `TASKQ_WATCHDOG_ENABLED=false` to disable detection entirely. Prefer
raising the budgets first: with it off, a wedged worker stays wedged and
silent, which is the failure mode this exists to remove. Two things are
deliberately NOT switched off with it: the sibling-contract **error log**
(a clean return outside shutdown still records
`sibling-returned-unexpectedly`; enforcement is off, the signal is not),
and the stale-loop **readiness check** (`/ready` still flips NotReady on
a dead loop, so the zombie stops receiving traffic).

While a shutdown counts down, straggler dumps are gated: nothing is
logged until `TASKQ_WATCHDOG_DUMP_AFTER_FRACTION` of the deadline is
consumed (one `shutdown-watchdog-armed` record marks the start), then
`TASKQ_WATCHDOG_DUMP_INTERVAL` cadence right up to the trip. A normal
drain stays quiet; a hung one dies fully diagnosed.

The stale-tick detector interacts with
`TASKQ_DISPATCHER_COMMAND_TIMEOUT`: a loop's worst-case tick gap is
`timeout + period`, so the timeout must fit inside
`max(period × TASKQ_WATCHDOG_TICK_GRACE_FACTOR, TASKQ_WATCHDOG_STALE_FLOOR)`
for the period-1 leader loops (the producer loop is exempt; its
multi-statement dispatch batch does not fit the `timeout + period` model).
This is enforced at load time when the watchdog is enabled, so an
over-large timeout prevents the worker from starting at all; at default
watchdog settings the ceiling is just under `9.0`; see
[Validation Constraints](#validation-constraints).

### Retry

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_MAX_RETRY_BACKOFF` | `timedelta` | `24h` | Global ceiling on per-attempt retry backoff. Caps `RetryPolicy.cap` fleet-wide to prevent misconfigured actors from stranding jobs indefinitely. | n/a |
| `TASKQ_DEFAULT_START_TO_CLOSE` | `timedelta \| None` | `None` (unbounded) | Worker-wide fallback per-attempt execution timeout, applied only when a job has no `start_to_close` of its own (neither passed at enqueue time nor declared as an `@actor(start_to_close=...)` default). Gives every actor on the worker a safety-net wall-clock budget per attempt without configuring it individually. | n/a |

See [retries.md](retries.md#7-start_to_close-vs-schedule_to_close) for the full `start_to_close` vs `schedule_to_close` precedence chain.

### Rate Limiting

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED` | `bool` | `true` | When `false`, Redis errors propagate instead of triggering the Postgres rate-limit fallback. | n/a |
| `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY` | `warn` \| `error` | `warn` | What worker boot does when publishing the registered rate-limit buckets, reconciling this worker's reservation slot rows, materialising them, or verifying their shape fails or overruns `TASKQ_DISPATCHER_COMMAND_TIMEOUT`. `warn` (default) logs `sync_rate_limit_buckets_failed` / `sync_slots_failed` / `ensure_slots_timeout` / `ensure_slots_failed` and boots, the historical behaviour; `error` refuses the boot with `RateLimitSynchronizationError` (a `WorkerBootError`), chaining the underlying failure on `__cause__` and deregistering any worker row it already registered. Independent of `TASKQ_QUEUES_STRICT`. See [Strict boot guards](workers.md#strict-boot-guards). | Must be `warn` or `error` (rejected at load) |
| `TASKQ_MAX_KEYED_RESERVATIONS` | `int` | `10000` | Guardrail on the number of distinct keyed-reservation entries tracked in memory. When the limit is reached, new keyed reservations raise `ReservationUnavailable`. Tune to your workload's expected key cardinality. | Min: 1 |
| `TASKQ_MAX_KEYED_RATE_LIMITS` | `int` | `10000` | Guardrail on the number of distinct keyed-rate-limit entries tracked in memory. When the limit is reached, new keyed rate limits raise `ReservationUnavailable`. Independent from `TASKQ_MAX_KEYED_RESERVATIONS`. Tune to your workload's expected key cardinality. | Min: 1 |
| `TASKQ_MAX_PARTITION_RESERVATIONS` | `int` | `10000` | Guardrail on the number of distinct queue-partition reservations tracked in memory, one per `(round-robin queue, fairness key)` pair this worker has admitted. When the limit is reached and no idle partition can be reclaimed, a new partition raises `ReservationUnavailable` with the `key_capacity` reason (a cardinality guardrail, not a saturated slot). Independent from the two keyed guardrails: partition keys come from callers, so a shared budget would let a noisy tenant population evict a user's declared keyed reservations. Tune to the fleet's expected tenant cardinality per worker. | Min: 1 |

See [rate-limiting.md](rate-limiting.md) for the fallback behaviour.

### Health Server

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_HEALTH_ENABLED` | `bool` | `true` | Master switch for the worker health server (both transports). | n/a |
| `TASKQ_HEALTH_SOCKET_PATH` | `str` | `/tmp/taskq_health.sock` | Unix socket path for the health server. A collision (a live peer owns the path; the bind refuses to steal it) warns via `health-server-unavailable` and the boot continues; with `TASKQ_HEALTH_PORT` set the TCP listener still serves probes, with it unset the worker runs with no listener at all. A worker booted with no explicit path (no CLI option, no value in the env/`.env` cascade) binds the per-process default `/tmp/taskq_health_<pid>.sock` instead — this fallback value applies only when the variable IS set, and one container/replica per worker needs no configuration. | n/a |
| `TASKQ_HEALTH_PORT` | `int \| None` | unset | TCP port for the HTTP health listener serving `/live` and `/ready`. Unset means **no TCP listener at all**: setting a port is the opt-in. Required on Azure Container Apps, whose probes support only `httpGet`/`tcpSocket` and cannot reach a Unix socket. In a workgroup (`taskq workgroup start`), `TASKQ_HEALTH_PORT` (or `[supervisor].health_port`) belongs exclusively to the supervisor's aggregate TCP listener (token-gated via `TASKQ_HEALTH_TOKEN` / `TASKQ_HEALTH_REQUIRE_TOKEN`) and is never bound by child workers. If the port cannot be bound startup logs an error and **refuses to start** (`HealthTcpBindError`; the probes target this port, and a booting process with dead probes is the silent kind of down; see [deployment.md: Health probes](deployment.md#health-probes)): give each replica a unique port. The unix socket's collision behavior is deliberately different (a live peer owns the path; the boot warns and continues), and the two transports bind independently, so a unix collision does not stop the TCP listener from coming up: with a port set, the boot warns (`health-server-unavailable` with `tcp_listener=serving`) and the port keeps answering probes. `0` binds an ephemeral port (tests only); this family's "off" is *unset*, not `0` (see [The `0` convention](#the-0-convention)). | 0-65535 |
| `TASKQ_HEALTH_HOST` | `str` | `0.0.0.0` | Bind address for the TCP health listener and the Prometheus scrape listener. Only used when `TASKQ_HEALTH_PORT`, `TASKQ_METRICS_PORT`, `[supervisor].health_port`, or `[[workers]].metrics_port` is set. Defaults to all interfaces because ACA and Kubernetes probe and scrape the replica over the pod network; narrow to `127.0.0.1` when only a local sidecar probes. The scrape listener alone can be pointed elsewhere with `TASKQ_METRICS_HOST`. | n/a |
| `TASKQ_HEALTH_PG_PING_TIMEOUT` | `float` (seconds) | `0.2` | Timeout for the readiness PG ping: the role-pool ping, and the per-slot transaction pool's ping when that pool exists (overlapping probes share a single ping). | Min: 0.0 |
| `TASKQ_HEALTH_REQUEST_TIMEOUT` | `float` (seconds) | `2.0` | Time a probe gets to send its whole request line and headers before the connection is dropped unanswered. Bounds a drip-feed client that would otherwise hold a connection open by staying just inside a per-line timeout. Keep at or below the shortest probe `timeoutSeconds` you configure. | > 0 |
| `TASKQ_HEALTH_MAX_HEADER_BYTES` | `int` | `16384` | Cap on a probe request's accumulated request line plus headers. Pairs with `TASKQ_HEALTH_REQUEST_TIMEOUT` to bound a peer sending many small lines fast enough to stay inside the deadline. | > 0 |
| `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT` | `float` (seconds) | `5.0` | Time each check registered via `taskq.worker.health.register_readiness_check` gets before it counts as a readiness failure. Matches the ACA default readiness probe `timeoutSeconds`. | > 0 |
| `TASKQ_HEALTH_TASKS_ENABLED` | `bool` | `false` | Expose the `/tasks` asyncio stack-dump endpoint for live debugging of a stuck worker. Off by default; see below. | n/a |

`TASKQ_HEALTH_ENABLED=false` disables **both** transports; a `TASKQ_HEALTH_PORT`
set alongside it is not honoured, and probes against that port will fail.

See [deployment.md](deployment.md#health-probes) for working Azure Container
Apps, Kubernetes and App Service probe configurations, and for registering your
own readiness checks.

`/tasks` returns every live task's name, coroutine and await site; never
locals or payload values. It is off by default because that still reveals
code structure and file paths. Enabling it also tightens the health
socket to mode `0600` (owner-only). It is served on the Unix socket only;
the TCP listener answers `/tasks` with `404` even when this setting is on,
because none of the socket's filesystem permissions apply there, and it is
never mounted on the admin UI surface.

The same dump is available without enabling the endpoint by sending
**`SIGUSR2`** to the worker, which writes it to the log. Reach for either
when a worker is alive but idle and you need to know what it is waiting
on — no rebuilt image with instrumentation required.

### NOTIFY Listener

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_POLL_INTERVAL` | `float` (seconds) | `1.0` | Fallback polling cadence when the NOTIFY listener is unavailable. | n/a |
| `TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL` | `float` (seconds) | `5.0` | How often the NOTIFY health check issues `SELECT 1`. Detection latency before reconnect is at most this interval. | n/a |
| `TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL` | `float` (seconds) | `1.0` | Initial backoff before the first NOTIFY reconnect. Doubles each attempt, capped at 30 s. Sequence: 1, 2, 4, 8, 16, 30. | n/a |
| `TASKQ_NOTIFY_LISTENER_SETUP_TIMEOUT` | `float` (seconds) | `10.0` | Bounds each `LISTEN` execute and `add_listener` call during NOTIFY listener setup and reconnect: a half-open PG connection that accepts TCP (or completes the reconnect factory handshake) but stalls on the LISTEN execute or registration would otherwise wedge the notify loop forever. On timeout the connection is closed (bounded) and the reconnect retry loop is entered (or the initial setup raises). | Must be > 0 |
| `TASKQ_NOTIFY_ENABLED` | `bool` | `true` | When `true`, the worker uses LISTEN/NOTIFY for near-zero-latency dispatch wakeups with poll interval as fallback. When `false`, the worker uses poll-only dispatch. | n/a |
| `TASKQ_NOTIFY_POLL_INTERVAL` | `float` (seconds) | `5.0` | Fallback poll cadence when NOTIFY is enabled. Uses `TASKQ_POLL_INTERVAL` when NOTIFY is disabled. | Min: 0.5 |

### Credential Hot-Reload

`TASKQ_RELOAD_INTERVAL` is a `TaskQSettings` field (see above): it drives the worker, the workgroup supervisor's own health-check pool, and `taskq ui serve` alike.

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_RELOAD_FACTORY_TIMEOUT` | `float` (seconds) | `30.0` | Bounds each individual factory call: during a credential hot-reload (`reload_credentials`), at bootstrap when the worker opens its per-slot transaction pool (a fully-warmed open means one connection, and on a managed-identity deployment one credential fetch, per consumer slot), and on the notify listener's health-check reconnect (`reconnect_notify_conn`). A hung token endpoint is marked failed for that resource, or logged as a reconnect attempt and retried, instead of wedging the reload coordinator (and all future SIGHUPs), worker boot, or the reconnect loop. | Must be > 0 |

A hot-reload rebuilds factory-backed resources; it never re-reads settings. `TASKQ_MAX_CONCURRENCY` changes require a worker restart; the setting sizes the per-slot transaction pool (`max_concurrency + 1` connections), and on the per-slot path (a LOOP-scope `asyncpg.Connection` registered plus `max_concurrency > 1`) that restart is boot-blocking: the worker opens the pool at startup and fails to boot if it cannot.

### Dependency injection

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_DI_REGISTRY` | `str \| None` | `None` | `module:attr` reference to this worker's application `ProviderRegistry` — an instance or a synchronous zero-arg factory returning one, left unvalidated. The worker registers its own providers (`WorkerSettings`, `Clock`, the asyncpg pool, and when configured Redis and the rate-limit registry) and then validates the merged graph, so application providers take precedence over the built-in defaults. Loading settings never resolves the ref; `taskq worker` (and `taskq workgroup validate`) resolves it during CLI startup, exiting `1` on a bad ref before any connection opens. In-process callers using `worker_main(settings, ...)` pass their registry explicitly via `di_registry=` rather than through this variable. Overridden by `--di-registry` on `taskq worker` (a `taskq dev --di-registry` reaches the child with the same effect). An empty value reads as unset; name `taskq.di:NO_DI_REGISTRY` to opt out explicitly — the sentinel defeats a registry named *lower* in the cascade (a `.env` file's value by default; the process environment's under `DOTENV_OVERRIDE=true`, which flips to files-beat-env-vars), never one named higher. In a workgroup, `[defaults].di_registry` / `[[workers]].di_registry` take precedence over this variable (the supervisor forwards them as the child's `--di-registry`), so opt a worker out with its own `di_registry` key rather than through this variable. See [Dependency injection](dependency-injection.md#wiring-a-registry-through-the-cli-environment-or-workgroup). | n/a |

### Queue Selection

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_QUEUES` | `list[str]` | `["default"]` | Queue names this worker consumes. Set as a comma-separated string: `TASKQ_QUEUES=default,priority`. Each name must match `[A-Za-z0-9_][A-Za-z0-9_.-]*`; rejected at load time otherwise. | n/a |
| `TASKQ_QUEUE_CONCURRENCY_RESERVED` | `dict[str, int]` | `{}` | Per-queue non-borrowable reserved worker slots, parsed from a JSON object (e.g. `'{"critical": 2}'`). Also configurable via CLI `--queue-concurrency-reserved`. Duplicate JSON keys are rejected. Validated by worker startup and `taskq workgroup validate`; ignored by non-worker commands (`doctor`, `migrate`, `health`) and the workgroup supervisor's own settings loads. See [Per-queue capacity budgets](workers.md#per-queue-capacity-budgets-reserved-slots-and-elastic-weights). | Keys must be subscribed queues; values ints `>= 1`; sum `<= max_concurrency` (worker/workgroup loads only) |
| `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` | `dict[str, int]` | `{}` | Per-queue integer DRR weights for the shared elastic pool (`max_concurrency - sum(reserved)`), parsed from a JSON object (e.g. `'{"critical": 3, "default": 1}'`). Omitted subscribed queues default to weight `1`. Also configurable via CLI `--queue-concurrency-weights`. Duplicate JSON keys are rejected. Validated by worker startup and `taskq workgroup validate`; ignored by non-worker commands (`doctor`, `migrate`, `health`) and the workgroup supervisor's own settings loads. | Keys must be subscribed queues; values ints `>= 1`; must be empty when elastic pool is `0` (worker/workgroup loads only) |
| `TASKQ_QUEUES_STRICT` | `bool` | `false` | When `true`, the enqueue-time unserved-queue check becomes hard: a submit whose queue is declared in NEITHER the fleet's registered assignments NOR the deploying process's own queue set (`TASKQ_QUEUES`, when it carries one) raises `UnknownQueueError` before any backend write (direct enqueues, every batch arm and finalizer, sub-job fan-out via `ctx.jobs`) instead of storing an orphaned row no worker claims. The asymmetry is the spine: refusals require positive two-source evidence; every ambiguous state — an EMPTY registration snapshot (no worker ever started, the first deploy), a failed snapshot read, env-vs-snapshot disagreement (a new queue mid-deploy), the TTL registration window — resolves to ALLOW + the diagnostic note. Over-rejection is strictly worse than over-permission. The worker-side twin fails the boot when a configured queue (`TASKQ_QUEUES`) has no registered actor routing to it — worker-only, because actors register only there; its inverse (stored assignments no one here serves or consumes — retired-actor drift) is a loud advisory at every worker boot, never a refusal. Safe deploy order for new queues: migrate → workers → clients; a web client whose settings declare no queue set judges on the registered snapshot alone, so workers-first is the operator's protection for a new queue's first submits (the refusal message says exactly this). Fails open on an unavailable registration snapshot (a database blip or migration window is never a submit outage; the check re-arms on the next refresh). Per-submit escape: `allow_unregistered=True` for genuinely dynamic queue names (the diagnostic note still fires on an escaped call). Recommended for production fleets with a fixed queue topology. | n/a |
| `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` | `warn` \| `error` | `warn` | What worker boot does when this worker consumes no queues, when a registered actor (vanilla or projected workflow cohort) routes to a queue outside `TASKQ_QUEUES`, or when the stored assignments cannot be read. `warn` (default) logs the aggregated `actors-on-unconsumed-queues` / `worker-consumes-no-queues` warning and boots, the historical behaviour: heterogeneous fleets legitimately split queues across workers, so one process cannot know whether a sibling consumes the queue. `error` refuses the boot with `ActorQueueCoverageError` (a `WorkerBootError`) naming every offending `actor -> queue` route and the consumed set, before any `sync_actor_config` write; an unreadable stored snapshot fails closed instead of degrading to the decorator literals. Orthogonal to `TASKQ_QUEUES_STRICT` — strict refuses a configured queue nothing routes to (and an enqueue no assignment serves), this refuses an actor routed to a queue this worker does not consume; both may be on together. See [Actor queue coverage](workers.md#actor-queue-coverage). | Must be `warn` or `error` (rejected at load) |
| `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` | `warn` \| `error` | `warn` | What worker boot does when an actor's declared queue (the `@actor(queue=...)` literal or a projected workflow cohort's queue) disagrees with its stored `actor_config.queue`, or when the stored assignments cannot be read. `warn` (default) keeps `sync_actor_config`'s `actor-config-queue-override` warning and preserves the stored queue, the blessed rolling-deploy window of `taskq actor-config move-queue`. `error` refuses the boot with `ActorQueueAssignmentDriftError` (a `WorkerBootError`) naming every drifted `actor (stored=…, declared=…)` before any `sync_actor_config` write; a missing stored row is allowed (the first boot seeds it), an unreadable snapshot fails closed, and `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` does not bypass it. See [Actor queue assignment drift](workers.md#actor-queue-assignment-drift) and [the drift-guarded rolling move](workers.md#rolling-an-actors-queue-with-the-drift-guard-on). | Must be `warn` or `error` (rejected at load) |
| `TASKQ_WORKER_LABEL` | `str \| None` | `None` | Human-readable label for this worker. Stored in `workers.worker_label` for correlation with workgroup supervisors and external monitoring. When omitted, hostname + pid is used. | n/a |
| `TASKQ_WORKGROUP_INSTANCE` | `str \| None` | `None` | UUIDv7 identifying the workgroup orchestrator that launched this worker. Stored in `workers.workgroup_instance` for cross-process correlation. Set automatically by the workgroup supervisor. | n/a |

`TASKQ_ACTOR_QUEUE_COVERAGE_POLICY`, `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` and [`TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY`](#rate-limiting) share one type, `WorkerBootPolicy` (`"warn"` | `"error"`, importable from `taskq`). They govern three independent boot-time questions, so enable them individually; the strict single-deploy posture enables all three. See [Strict boot guards](workers.md#strict-boot-guards).

#### Renaming or retiring a queue under strict mode

Queue names live in three places — the `@actor(queue=...)` literal, the worker's `TASKQ_QUEUES` declaration, and the fleet's stored `actor_config` assignments — and strict mode's refusals need TWO of those (the declared set and the stored snapshot) to agree a queue is missing before anything refuses. That gives the safe rename procedure; deploy order does the protecting, never luck:

1. **Declare the new queue.** Add it to `TASKQ_QUEUES` on the workers (and on any producer process that carries a queue set). A submit to the new name during this window is *allowed through the registration lag*: it is in the declared set even though no assignment routes to it yet, and the unserved-queue note fires as the advisory.
2. **Deploy the workers** so the actor(s) on the new queue register — `sync_actor_config` writes their stored assignments, and every client's snapshot picks the queue up within one TTL (5 s default). Strict refusals are now impossible for the new name on every source.
3. **Move the work**: redeploy the producers' `@actor(queue=...)` / per-call `queue=` onto the new name. For a window both names are declared and routed; strict has nothing to say about a queue both sources know.
4. **Remove the old declaration** once the fleet snapshot shows no new writes to the old queue (`taskq queues` / the admin UI's per-queue pending counts). Do not delete the old `actor_config` rows while in-flight jobs reference them — rows mid-retry route by their stored assignment.

**Retiring a queue entirely** follows the same tail: stop serving it, remove the declaration, and let the **retirement advisory** do the sweeping — every worker boot emits one aggregated `retired-queue-assignments` WARNING naming stored assignments that no registered actor serves and no declared set consumes (advisory, never a refusal; a sibling worker may still own the queue). When no worker mentions the queue anymore, the stored rows are provably dead and `taskq actor-config` deletes them.

**Genuinely dynamic names** (tenant-prefixed, sharded at runtime) are the escape hatch's job, not the rename ritual's: pass `allow_unregistered=True` at those submit sites — the diagnostic note still fires, so a typo on an escaped call stays visible.

### Observability

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_OTEL_ENABLED` | `bool` | `true` | When `false`, suppresses all OTel span and metric creation. Operations still succeed. | n/a |
| `TASKQ_EXCEPTION_REDACTION_ENABLED` | `bool` | `true` | When `false`, Postgres `DETAIL:` lines (which quote caller-supplied row values) are no longer dropped from exception text on spans and logs. Debugging aid only; the worker logs an `exception-redaction-disabled` WARNING at every startup while it is off. Credential and secret masking (URI credentials, libpq parameters, auth and cookie headers, OAuth/JWT tokens, presigned-URL signatures, vendor secrets) is always applied and is unaffected. | n/a |
| `TASKQ_WORKER_GROUP` | `str` | `default` | Consumer group name emitted as `messaging.consumer.group.name` on spans. | n/a |
| `TASKQ_LOG_FORMAT` | `str` | `json` | Log renderer. `json` for production; `console` for human-readable dev output. Only these two values are valid. | Must be `json` or `console` |
| `TASKQ_LOG_LEVEL` | `str` | `INFO` | Root logger level with `configure_logging=True`; only the `"taskq"` logger level with `configure_logging=False`. | n/a |
| `TASKQ_LOG_EVENTS_LEVEL` | `str` | `info` | The operational-event-stream verbosity knob: which structlog event lines the worker emits. `info` (default) is today's stream byte-identical; `warning` emits only the failure/anomaly stream; `off` emits only WARNING-and-above (for deployments consuming OTel spans or tailing `job_events`); `debug` adds the per-tick internals. The `job_events` ledger is untouched at every level — the knob suppresses the streaming duplicate only. See [the semantics table](#the-event-stream-verbosity) below. | Must be `info`, `warning`, `off`, or `debug` (case-insensitive) |
| `TASKQ_OTEL_AUTOCONFIGURE` | `bool` | `true` | When `true`, the `taskq worker` CLI installs SDK tracer and meter providers from the standard OTel environment variables (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER`, `OTEL_LOGS_EXPORTER`) and from `TASKQ_METRICS_PORT`, through the same configurator `opentelemetry-instrument` uses; only when the `[otel]` extra is installed and no provider is set yet. Set `false` when the embedding application or a vendor distro configures the SDK itself. `OTEL_SDK_DISABLED=true` is honoured either way. See [observability.md: setup](observability.md#1-opentelemetry-setup). | n/a |
| `TASKQ_EXCEPTION_MESSAGE_MAX_CHARS` | `int` | `2000` | Bound on exception message text on spans and logs, after scrubbing. Matches the admin UI's traceback bound so there is one number for how much error text is kept, not two. Truncation appends the dropped character count, so an operator can see text was cut and raise this. The stack trace is a separate field and is not bounded by this. | Min: 100 |
| `TASKQ_METRICS_PORT` | `int \| None` | `None` | TCP port for a standalone worker's Prometheus scrape listener, bound on `TASKQ_METRICS_HOST` (falling back to `TASKQ_HEALTH_HOST`). Unset means no listener, so setting a port is the opt-in (the `TASKQ_HEALTH_PORT` shape). Needs the `[prometheus]` extra and `TASKQ_OTEL_AUTOCONFIGURE=true`; the worker then serves every series it records at `http://<host>:<port>/metrics` (see [observability.md: Serving the metrics](observability.md#serving-the-metrics-the-prometheus-endpoint)). A listener that cannot be configured or bound raises `OtelExporterConfigurationError` and the worker **exits 1** rather than start with its scrape silently dead. Under `taskq workgroup start`, ambient `TASKQ_METRICS_PORT` is ignored and never forwarded to children (logged once as `workgroup-metrics-port-ignored` when at least one worker omits an explicit `[[workers]].metrics_port`); configure distinct per-worker `[[workers]].metrics_port` entries or use OTLP push instead. | Range: 1-65535 |
| `TASKQ_METRICS_HOST` | `str \| None` | `None` | Bind address for the Prometheus scrape listener alone, overriding `TASKQ_HEALTH_HOST` for that listener, so the scrape and the probes can sit on different interfaces: the loopback sidecar scraper next to a pod-network prober is the shape that needs this. Unset falls back to `TASKQ_HEALTH_HOST`. Only used when `TASKQ_METRICS_PORT` or `[[workers]].metrics_port` is set. The scrape endpoint is unauthenticated: SECURITY.md and [observability.md](observability.md#serving-the-metrics-the-prometheus-endpoint) document what it exposes; keep a loopback bind or the pod network. | n/a |

See [observability.md](observability.md) for OTel configuration.

#### The event-stream verbosity

Every state change is durably recorded in the `job_events` ledger inside the
same transaction as the state itself — the DB ledger **is** the audit trail.
The per-job JSON log lines are a streaming duplicate of those rows, and the
hot-path audit measured that duplicate stream at ~23% of the worker's on-CPU
time. This knob suppresses the streaming duplicate only; `job_events` receives
every event at every level, guaranteed.

| Value | Per-job happy-path lines (`state-change`, `cancel_phase_change`) | Failure/anomaly stream (`job-failed`, `heartbeat-tick-failure`, `isolate-self-*`, reclaims, `worker-watchdog-trip`, backpressure refusals, sweep/cron failures) | Per-tick internals (`loop-lag`, `poll-cadence`) |
|---|---|---|---|
| `info` (default) | emitted (byte-identical to pre-knob behavior) | emitted | suppressed |
| `warning` | suppressed | emitted (anomaly events survive even when logged at INFO) | suppressed |
| `off` | suppressed | WARNING-and-above emitted; INFO-level anomaly lines suppressed | suppressed |
| `debug` | emitted | emitted | emitted |

Key properties:

- **`off` never blinds the operator to failures.** WARNING-and-above anomaly
  lines (`job-failed`, `terminal-write-failed`, `heartbeat-tick-failure`,
  `worker-watchdog-trip`) emit at every level. `off` is short for "off for
  the event stream", never "off for failures".
- **The call sites are unconditional.** The knob is applied by a structlog
  processor in the canonical chain (before the serialization cost), not by
  branching at call sites, so a call site cannot drift from the setting.
  The one exception is the two per-tick internals (`loop-lag`,
  `poll-cadence`), which ask `is_debug_events_enabled()` — that processor's
  own DEBUG-ONLY arm — before emitting, so a beat or dispatch round costs no
  structlog entry at all when the level is not `debug`.
- **Unclassified events fail open.** A future event not in the classification
  table passes at every level — a new event can never be silently suppressed
  by a stale table.
- **The ledger is untouchable.** With `off`, `job_events` still receives every
  event.
- **Host-owned chains have two preconditions.** Under
  `configure_logging=False` (see
  [observability.md: embedding in a host that owns logging](observability.md#embedding-taskq-in-a-host-that-owns-logging)),
  the knob applies only when `taskq.obs.events_level_filter` is in the
  configured processor chain AND TaskQ's logger names (`"taskq"` /
  `"taskq.*"`) resolve before the filter runs:
  `structlog.stdlib.LoggerFactory()` loggers carry `.name`, while
  `PrintLoggerFactory` / `WriteLoggerFactory` loggers do not, so the filter
  fails open for them unless an earlier host processor sets
  `event_dict["logger"]` / `["logger_name"]`. At `warning` / `off` with
  either precondition unmet, worker startup warns once on
  `logging.getLogger("taskq")` — tokens `events-level-filter-not-installed`
  and `events-level-filter-unnamed-logger-factory` — before `TASKQ_LOG_LEVEL`
  is applied, so a level of `ERROR` cannot hide the diagnostic. At `info` /
  `debug` no warning is emitted (a missing filter is inert there: the two
  DEBUG_ONLY call sites gate themselves on `is_debug_events_enabled()`).

With OTel configured, the spans carry the same events (see
[observability.md](observability.md#4-structured-logging)): `warning`/`off`
keeps the traces while cutting the duplicate log stream.

### Actor Config

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` | `bool` | `false` | When `true`, silently overwrites a stored `actor_config` row's `metadata` if it differs from the registered value. When `false`, metadata drift raises `ActorConfigDriftList` and the worker refuses to start. Does not affect `queue` or determine capacity-field convergence (`max_concurrent` / `max_pending` / `result_ttl`): the queue is always operator-owned once a row exists, while capacity follows the actor's `capacity_owner` (under `capacity_owner="code"`, explicitly declared caps and `result_ttl` converge independently of this flag); move an actor's queue with `taskq actor-config move-queue`, tune capacity with `taskq actor-config set`. It also does not bypass `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error`: the queue column is not metadata. Use for one deploy when intentionally adopting a code-side `metadata` change, then unset. | n/a |
| `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` | `warn` \| `error` | `warn` | Refuse (under `error`) a boot whose declared actor queue disagrees with the operator-owned stored assignment, before any `sync_actor_config` write; the stored queue is never overwritten. See [Actor queue assignment drift](workers.md#actor-queue-assignment-drift). | Must be `warn` or `error` (rejected at load) |

### Cron Scheduler

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_CRON_CATCH_UP_WINDOW` | `timedelta` | `1h` | Missed firings within this window are caught up sequentially; older misses are skipped. | Must not be negative |
| `TASKQ_CRON_AUTO_DISABLE_THRESHOLD` | `int` | `3` | Consecutive failures before a schedule is auto-disabled. | Min: 1 |
| `TASKQ_CRON_TICK_LIMIT` | `int` | `100` | Maximum schedules one cron tick selects, plans and fires. A catch-up burst larger than this drains across successive one-second ticks instead of one oversized transaction; the remainder stays due and untouched until its tick. | Range: 1-10000 |
| `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` | `float` (seconds) | `5.0` | Per-call deadline for a cron schedule's payload factory (both the off-loop call and the coroutine a factory returns). The tick clamps it to stay strictly inside what is left of the leader's whole-tick deadline (`TASKQ_DISPATCHER_COMMAND_TIMEOUT`), so a value at or above that deadline is an upper bound, not the effective one. | Must be > 0 and finite |

See [cron.md](cron.md) for cron scheduling details.

### Until-idle drain mode

These settings only apply when the worker is started with `--until-idle` (run until the queues drain, then exit):

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_IDLE_SETTLE_WINDOW` | `float` (seconds) | `2.0` | Time the drain monitor waits after queues appear empty before declaring drained. | Min: 0.0 |
| `TASKQ_IDLE_POLL_INTERVAL` | `float` (seconds) | `1.0` | How often the drain monitor checks queue depth. | Min: 0.1 |
| `TASKQ_IDLE_MAX_RUNTIME` | `float \| None` (seconds) | `None` | Maximum wall-clock time for until-idle mode; when exceeded the worker exits with code 4. `None` means no limit. | Must be > 0 when set |

### Progress Fanout

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_PROGRESS_COALESCE_INTERVAL` | `float` (seconds) | `0.5` | Coalesce window waited before a wake-triggered flush and between ticks while dirty buffers remain. The loop parks with no dirty work; batch caps and transient failures can delay an individual buffer beyond one window. | Min: 0.1 |
| `TASKQ_PROGRESS_DATA_MAX_BYTES` | `int` | `16384` | Maximum serialised byte length of the `data` dict in a single progress call. Exceeding this raises `ProgressTooLarge`. Snapshot-style publishers (full-document progress snapshots) must size the cap at or above their payload bound: `data` only grows, so once one snapshot exceeds the cap every later snapshot raises too, and the durable row freezes at the last accepted state until the job reaches a terminal status. | Range: 1024-1048576 |
| `TASKQ_PROGRESS_PUBLISH_GLOBAL` | `bool` | `true` | When `true`, progress updates are published to the global fanout channel (e.g. Redis). When `false`, progress updates are only written to Postgres. | n/a |

See [progress.md](progress.md) for progress tracking details.

### Idempotency

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_IDEMPOTENCY_KEY_MAX_BYTES` | `int` | `1024` | Maximum UTF-8 byte length of `idempotency_key`, and of `idempotency_scope`, each. Bytes rather than characters because the real bound is the composite unique index `jobs_idempotency_scope_key_uniq`: a Postgres btree v4 entry cannot exceed 2704 bytes. Raise it when keys are derived from URLs, composite business keys or opaque vendor continuation cursors. | Range: 1-1300 |

The ceiling (1300) keeps scope + key + index-tuple overhead under the btree
limit, so no value of this setting can turn a valid enqueue into a raw
`index row size ... exceeds btree version 4 maximum` error from Postgres.

### Job Results

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_RESULT_MAX_BYTES` | `int` | `65536` | Maximum serialised byte length of a job's terminal result dict. A larger result raises `ResultTooLarge`, which is **non-retryable**: the actor already ran, so a re-run returns the same oversized value. | Range: 1024-1048576 |

### Process-isolated sync actors (`@actor(isolate=True)`)

Workers with zero `isolate=True` actors spawn zero child processes and ignore these knobs at runtime (validation still runs at load time).

| Env Var | Type | Default | Description | Validation |
|---|---|---|---|---|
| `TASKQ_ISOLATE_POOL_SIZE` | `int \| None` | `None` | Number of pre-warmed child worker processes **per worker process** for `@actor(isolate=True)` actors. When unset, resolves to `min(max_concurrency, max(1, available_cpu_count))`, respecting Linux cgroup v2 (`cpu.max`) and cgroup v1 (`cpu.cfs_quota_us` / `cpu.cfs_period_us`) CPU quotas as well as CPU affinity. Because each worker process pre-warms its own pool whenever any `@actor(isolate=True)` actor is in its registry — regardless of which queues the worker subscribes to, since `actor_config` queue assignments can change after boot — multiple worker replicas or multi-worker workgroups multiply the total child process count across workers. Each slot imports the isolated actor modules in a full Python interpreter, so set this explicitly against container memory limits when running multiple workers or memory-constrained containers. On mixed workers sharing `TASKQ_MAX_CONCURRENCY` between async/in-process actors and `@actor(isolate=True)` actors, consumer slots waiting on saturated isolated slots park up to `TASKQ_ISOLATE_STARTUP_TIMEOUT` before releasing unstarted with `released_reason="isolate-pool-saturated"` (refunding the attempt without incrementing `snooze_count`); isolate CPU-heavy queues onto dedicated workers or size `TASKQ_ISOLATE_POOL_SIZE` accordingly when async latency must stay unaffected under saturation. | Min: 1; must be `<= TASKQ_MAX_CONCURRENCY` |
| `TASKQ_ISOLATE_MAX_TASKS_PER_CHILD` | `int \| None` | `1000` | Recycle an isolated child process asynchronously after this many completed tasks. Leaving it unset keeps the default (`1000`); set it to an explicit empty string (`TASKQ_ISOLATE_MAX_TASKS_PER_CHILD=""`) or `None` in code to disable task-count recycling. | Min: 1 when set |
| `TASKQ_ISOLATE_MAX_MEMORY_MB` | `int \| None` | `None` | Post-task current RSS memory threshold (MiB) for recycling an isolated child process (checked after each task returns via `/proc/self/statm` on Linux or Mach `task_info` on macOS; never sets `RLIMIT_AS`). `None` disables memory-based recycling. | Min: 1 when set |
| `TASKQ_ISOLATE_STARTUP_TIMEOUT` | `float` (seconds) | `30.0` | Deadline for an isolated child process to spawn, preload actor modules, verify declaration fingerprints, and complete its `init`/`ready` handshake. Also bounds warm-pool slot acquisition waits: if all healthy slots remain busy past this deadline, the unstarted job releases with `released_reason="isolate-pool-saturated"` (vs `"isolate-pool-unavailable"` if the pool is closed or slots are failing to respawn), refunding the attempt without incrementing `snooze_count`. | `> 0`, finite |
| `TASKQ_ISOLATE_KILL_GRACE` | `float` (seconds) | `2.0` | Grace period between `SIGTERM` and `SIGKILL` when terminating an isolated child process group on timeout, forced cancellation, recycling, or shutdown. Shutdown pool teardown honours the full configured grace inside a single `TASKQ_ISOLATE_KILL_GRACE + 2.0s` envelope (additive to the shutdown budget when `@actor(isolate=True)` actors are registered). | `>= 0`, finite |

The ceiling matches `TASKQ_PROGRESS_DATA_MAX_BYTES`, so the durable result
can be configured as large as the transient progress payload. Raise it with
the row size in mind: the result is stored for the job's `result_ttl`.

### Job Retention and Archive

The **prune sweep** (Sweep 5) runs once daily and moves terminal jobs from `jobs` into `jobs_archive` after their per-status retention period has elapsed. The **archive expiry sweep** (Sweep 6) runs once daily and hard-deletes rows from `jobs_archive` once their archive retention period has expired. Both sweeps are batched, atomic, and advisory-locked.

#### Prune schedule and batch size

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_PRUNE_SCHEDULE_UTC` | `str` | `03:00` | Daily fire time for the prune sweep in `HH:MM` UTC format. Ignored when `TASKQ_PRUNE_CRON_EXPR` is set. | n/a |
| `TASKQ_PRUNE_CRON_EXPR` | `str \| None` | `None` | Full 5-field cron expression for the prune sweep. Takes precedence over `TASKQ_PRUNE_SCHEDULE_UTC`. A DAILY (or slower) expression runs the once-per-day prune with the day-latch; a SUB-DAILY expression (`*/5 * * * *` and friends) is a **retention policy, not a daily appointment**: the arm checks the retention thresholds every leader sweep tick (`TASKQ_SWEEP_INTERVAL`) instead of waiting for the next cron fire, and the day-latch never gates it (a sub-daily retention that silently pruned at most once a day is the measured defect this decoupling fixes). Each deferral the day-latch does make is logged (`prune-skipped-day-latch`) — never silent. | n/a |
| `TASKQ_PRUNE_BATCH_SIZE` | `int` | `10000` | Rows processed per CTE batch. The sweep repeats until no rows remain. | Min: 1 |
| `TASKQ_DLQ_CLOSED_RETENTION_PERIOD` | `timedelta` | `90d` | The age at which a **prune-ready** closed dead-letter episode is deleted by the leader's `dlq_prune` sweep, oldest-closed first, in bounded committed batches through `dead_letter_entries_closed_ready_prune_idx` (plus the bounded legacy arm through `dead_letter_entries_redriven_unverified_prune_idx`). An episode is a reference to its source job, not a copy, so a closed one is dead weight once resolved. Two kinds are never age-deleted: an **open** episode, which nobody has worked and so must stay visible however old it is (that is what `taskq.jobs.dead_letter_oldest_age_seconds` measures), and a **redriven** episode whose source job is still in hot `jobs` — that episode is the record `retry_job` reads to refuse re-pending an already-redriven source, so it stays retained until the source is archived or deleted, then follows the normal closure-age window. Sizing it shorter than the job retention period therefore costs storage, not safety: a redriven episode outlives the window until its source leaves hot `jobs`. `discarded` and `source_reopened` episodes become eligible once aged. | Non-negative; `0` disables the sweep (see [The `0` convention](#the-0-convention)) |
| `TASKQ_WORKFLOW_OUTBOX_RETENTION_PERIOD` | `timedelta` | `24h` | The age at which a **delivered** `wf_outbox` row is deleted (a delivered outbox row is narration: the drain's arbiter inserted the consumer rows and `wf_join_fire` is the exactly-once ledger). Undelivered rows are never touched — the drain owns them. | Non-negative; `0` disables the sweep (see [The `0` convention](#the-0-convention)) |
| `TASKQ_WORKFLOW_STEP_CACHE_SWEEP_PERIOD` | `timedelta` | `1h` | How often the leader's retention arm prunes the cross-run step cache's **expired** rows (the in-DB TTL's corpses — the lookup's freshness leg already refuses them; this arm deletes the dead weight). Fresh rows are never touched — a deleted fresh row is a re-execution the next run would have skipped. | Non-negative; `0` disables the sweep (see [The `0` convention](#the-0-convention)) |
| `TASKQ_WORKFLOW_EDGE_RETENTION_PERIOD` | `timedelta` | `0s` (disabled) | The flow-history arm for `wf_edge`: deletes a row when its flow's root is terminal (and, since the jobs archive moves old roots out, also when the root row is **gone**) and the root's `finished_at` is older than the period. One bounded batch per sweep pass, served by `wf_edge_flow_idx`. | Non-negative; `0` disables the arm (**the default** — these five prune flow *history*, not derived data; opt in deliberately) |
| `TASKQ_WORKFLOW_STEP_LEDGER_RETENTION_PERIOD` | `timedelta` | `0s` (disabled) | The flow-history arm for `wf_step_ledger` — the family's fastest grower (one row per attempt per map child). The same two-leg scoping and batch discipline as the edge arm. | Non-negative; `0` disables the arm (**the default**) |
| `TASKQ_WORKFLOW_JOIN_FIRE_RETENTION_PERIOD` | `timedelta` | `0s` (disabled) | The flow-history arm for `wf_join_fire` — the exactly-once fire ledger, aged by `fired_at`. The same scoping and discipline. | Non-negative; `0` disables the arm (**the default**) |
| `TASKQ_WORKFLOW_SIGNALS_RETENTION_PERIOD` | `timedelta` | `0s` (disabled) | The flow-history arm for `wf_signals`: a terminal flow's HELD signals delete with it (the abandoned-hold class — nothing will ever deliver them); a live hold on a **non-terminal** flow is never touched. | Non-negative; `0` disables the arm (**the default**) |
| `TASKQ_WORKFLOW_NODE_PROGRESS_RETENTION_PERIOD` | `timedelta` | `0s` (disabled) | The flow-history arm for `wf_node_progress` (+ the per-node `wf_node_stream` ring of a dead node): keyed through the node's flow link, with the node-gone and flow-gone orphan legs. | Non-negative; `0` disables the arm (**the default**) |

#### Per-status retention

These control how long a terminal job stays in the `jobs` table before being moved to `jobs_archive`. Shorter values keep the hot `jobs` table smaller; longer values make recent history available without querying the archive. For these fields `0` archives the status at the next daily sweep: the prune family's zero-means-now polarity, opposite to the deletion-sweep family's (see [The `0` convention](#the-0-convention)).

| Env Var | Type | Default | Description |
|---|---|---|---|
| `TASKQ_PRUNE_RETENTION_PERIOD` | `timedelta` | `30d` | Reserved as the global fallback for a terminal status without a per-status knob. **Currently inert**: the four per-status fields below cover every terminal status, so the sweep never falls back here and setting this changes nothing today. Size the per-status fields instead. |
| `TASKQ_PRUNE_RETENTION_SUCCEEDED` | `timedelta` | `30d` | Retention for `succeeded` jobs: usually the bulk of terminal volume; the first knob to lower when the hot table grows. |
| `TASKQ_PRUNE_RETENTION_FAILED` | `timedelta` | `90d` | Retention for `failed` jobs: kept hot longer by default because they are the first incident-audit trail. |
| `TASKQ_PRUNE_RETENTION_CANCELLED` | `timedelta` | `30d` | Retention for `cancelled` jobs. |
| `TASKQ_PRUNE_RETENTION_ABANDONED` | `timedelta` | `90d` | Retention for `abandoned` and `crashed` jobs. |

Per-actor retention overrides can be set in `actor_config.metadata` as `retention_days`. It accepts an integer or ASCII digit string from `0` through `999999999` days, the range supported by Python's `timedelta`; `0` archives terminal jobs on the next prune sweep. Invalid declarations raise immediately. Invalid legacy or manually edited database values are ignored with a warning, so the actor falls back to global retention without stopping the fleet-wide prune. When valid, an actor's jobs are pruned at `min(retention_days, global_per_status_retention)`. This allows short-lived high-volume actors (e.g. ping jobs) to be pruned faster without affecting the global defaults.

#### Archive retention and expiry schedule

| Env Var | Type | Default | Description | Constraints |
|---|---|---|---|---|
| `TASKQ_ARCHIVE_RETENTION_PERIOD` | `timedelta` | `365d` | How long a row stays in `jobs_archive` before the expiry sweep hard-deletes it. | Non-negative; `0` hard-deletes at the next expiry sweep (see [The `0` convention](#the-0-convention)) |
| `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC` | `str` | `04:00` | Daily fire time for the archive expiry sweep in `HH:MM` UTC format. Ignored when `TASKQ_ARCHIVE_EXPIRY_CRON_EXPR` is set. | n/a |
| `TASKQ_ARCHIVE_EXPIRY_CRON_EXPR` | `str \| None` | `None` | Full 5-field cron expression for the archive expiry sweep. Takes precedence over `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC`. | n/a |
| `TASKQ_TIMESCALEDB_HYPERTABLES` | `bool` | `false` | Opt in to TimescaleDB hypertables for `jobs_archive`, `job_attempts_archive` and `job_events`, with retention policies derived from `TASKQ_ARCHIVE_RETENTION_PERIOD` and `TASKQ_EVENT_RETENTION_PERIOD`. The same deploy arms columnstore (compression) policies on the two archive tables — `compress_after` derives from `TASKQ_ARCHIVE_RETENTION_PERIOD` like everything else; there is no separate compression knob, and `job_events` deliberately stays rowstore. With the flag off (the default), setup issues zero new statements and vanilla Postgres is fully supported. With the flag on, `taskq migrate up` requires the server to offer and load the `timescaledb` extension and fails loudly naming this setting when it does not. Flipping the flag off is also step one of the disable path (see [timescaledb.md](timescaledb.md)). For when to opt in, see the [ops guide's decision section](ops.md#13-timescaledb-plain-postgres-or-hypertables). | n/a |

> **Storage planning.** Each job row is approximately 1-4 KB depending on payload and result sizes. With the default retention settings (30 days in `jobs`, 365 days in `jobs_archive`) and 100 000 jobs/day, `jobs` holds roughly 3 M rows and `jobs_archive` holds roughly 35 M rows. Tune the retention values and monitor table sizes with `SELECT pg_size_pretty(pg_total_relation_size('"taskq".jobs_archive'))`. On the hypertable mode with the columnstore armed, the measured archive storage is ~6× (−84 %) smaller (`benchmarks/results/timescale-compression.json`); compressed chunks carry one server prerequisite — `timescaledb.max_tuples_decompressed_per_dml_transaction` must be raised above its 100000 default or the archive-expiry sweep hard-errors on compressed chunks (the deploy step probes and warns loudly; see [timescaledb.md](timescaledb.md)).

See [../architecture.md](../architecture.md) for the prune/archive schema design and the `jobs_archive` table structure.

---

## Validation Constraints

These cross-field constraints are enforced in `post_load` at startup. Violations raise `ValidationError` (or `MultipleValidationErrors` when several fire at once) before the process enters its main loop.

### Lock lease vs heartbeat cadence

```
lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) +
              (max_heartbeat_failures + 1) ×
              (heartbeat_interval + heartbeat_command_timeout)
```

Rationale: the lease must outlive the worst coherent failed-beat cascade to
the heartbeat's isolate decision, the `(max_heartbeat_failures + 1)`-th
consecutive failed beat: the last good beat's tail
(`max(heartbeat_interval, heartbeat_command_timeout)`, the gap from that
renewal point to the next tick's start) plus that many failed-beat cycles,
where each failed beat costs at most `heartbeat_interval +
heartbeat_command_timeout` (the pool acquire is bounded by the interval;
the tick's command sequence and its bounded teardown share one
`heartbeat_command_timeout` budget). At the defaults the
floor is `max(10, 2) + 4 × (10 + 2) = 58` against the 60 s lease. Prevents false
abandonment under transient PG connectivity issues AND under pool
contention, which the older `lock_lease >= 4 × heartbeat_interval` rule
ignored.

Error pattern: `lock_lease (...) must cover the worst coherent failed-beat cascade: max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) * (heartbeat_interval + heartbeat_command_timeout) = ...`

### Termination budget

```
cancellation_grace_period + cleanup_grace_period < termination_grace_period − 5
```

Rationale: reserves at least 5 seconds for post-shutdown bookkeeping after both cancel phases complete.

Error pattern: `cancellation_grace_period + cleanup_grace_period must be < termination_grace_period - 5`

### Cancellation phases vs lock lease

```
cancellation_grace_period + cleanup_grace_period < lock_lease
```

Rationale: ensures the worker finishes its shutdown sequence before the job lock expires and the sweep can reclaim the job.

Error pattern: `cancellation_grace_period + cleanup_grace_period must be < lock_lease`

### Lag watchdog vs lock lease (watchdog on)

```
watchdog_loop_lag_budget + heartbeat_interval < lock_lease
```

Rationale: a stalled event loop must die (the terminal lag watchdog trips at `watchdog_loop_lag_budget`) before its leases can expire, otherwise the leader sweep reclaims LIVE jobs' locks mid-stall and the worker wakes to find its work reassigned. The `heartbeat_interval` term is the worst-case age the last beat can carry when the stall starts, so the trip is guaranteed to land inside the lease. Skipped when `watchdog_enabled=false`, since no terminal lag detector is armed then. Keep the lag budget comfortably inside `lock_lease`; both knobs must move together.

Error pattern: `watchdog_loop_lag_budget ... must be < lock_lease`

### Dispatcher command timeout vs staleness budget (watchdog on)

Checked for the period-1 leader loops (`leader.scheduled_wake`, `leader.cron`), which are the loops wrapped in a single `asyncio.timeout`. With `period = 1.0`:

```
dispatcher_command_timeout + 1.0 < max(1.0 × watchdog_tick_grace_factor, watchdog_stale_floor)
```

The producer loop is deliberately **not** checked: `dispatch_batch` is a multi-statement transaction bounded per-statement by the pool's `command_timeout`, so its worst-case tick gap is `k × timeout + period` for `k` statements, a quantity the invariant cannot express at settings-load time.

!!! warning "You cannot raise `dispatcher_command_timeout` far: the usable ceiling is under 9.0s at defaults"
    With the default `watchdog_tick_grace_factor=5.0` and `watchdog_stale_floor=10.0`, the budget is `max(1.0 × 5.0, 10.0)` = **10.0**, so the timeout must satisfy `timeout + 1.0 < 10.0`, i.e. **strictly less than 9.0** (default `5.0`).

    This is enforced at **settings load**, so an out-of-range value does not degrade gracefully: the worker fails to start and a container restarts into `CrashLoopBackOff`. Setting `TASKQ_DISPATCHER_COMMAND_TIMEOUT=60` as an emergency mitigation for a slow database takes the fleet down rather than making it more patient.

    To raise it meaningfully, **both knobs must move together**: raise the budget first, then the timeout:

    ```bash
    # Budget becomes max(1.0 × 5.0, 30.0) = 30.0 → timeout may go up to 28.9
    TASKQ_WATCHDOG_STALE_FLOOR=30.0
    TASKQ_DISPATCHER_COMMAND_TIMEOUT=20.0
    ```

    Understand the trade before doing so: the staleness budget is how long a wedged leader loop goes undetected. Raising it to 30s means a genuinely stuck worker is force-exited 30s late, which is the cost of tolerating a slower Postgres. A long dispatcher timeout is rarely the right fix for a slow database; prefer fixing query latency, and see [Performance issues](troubleshooting.md#12-performance-issues).

Rationale: those loops tick once per iteration and sleep one period afterwards, so their worst-case tick gap is `timeout + period`. A gap that can reach the loop's staleness budget makes detector 2 force-exit a healthy worker in the middle of the PG degradation it should ride out (measured with the old 10.0 default against the 10.0 floor: an 11s gap and a trip at age 10.008s). Skipped when `watchdog_enabled=false`, since detector 2 is never spawned then. If the budget side is too small for any legal timeout (`budget <= period + 1.0`), the error is attributed to `watchdog_stale_floor` instead.

Error pattern: `dispatcher_command_timeout ... must be < the loop's staleness budget`

### Log format

```
log_format in {"json", "console"}
```

Error pattern: `log_format must be one of ['console', 'json'], got <value>`

### Log events level

```
log_events_level.lower() in {"info", "warning", "off", "debug"}
```

Case-insensitive (`WARNING` loads as `warning`). Error pattern:
`log_events_level must be one of ['debug', 'info', 'off', 'warning'], got <value>`

---

## Derived Values

These values are computed from settings rather than set directly.

### `worker_pool_size`

```python no-exec — not executed: fragment, names bound by an earlier fence
worker_pool_size = int(max_concurrency * 1.5)
```

The worker pool is sized at 1.5× `TASKQ_MAX_CONCURRENCY` to provide burst headroom: jobs that briefly block on I/O can release connections while new ones are dispatched, preventing pool exhaustion at full concurrency.

### `resolved_pg_dsn_direct`, `resolved_pg_dsn_pooled`, and `is_dsn_configured()`

Both split-DSN fields (`TASKQ_PG_DSN_DIRECT`, `TASKQ_PG_DSN_POOLED`) and their resolved properties live on `TaskQSettings` (inherited by `WorkerSettings`). Raw `settings.pg_dsn` is never overwritten; `post_load()` resolves `pg_dsn_direct` and `pg_dsn_pooled` on load (leaving `pg_dsn_direct` as `None` only in the pooled-only shape), and `resolved_pg_dsn_direct` / `resolved_pg_dsn_pooled` expose those resolved endpoints with fail-closed checks. Empty (`""`) DSN values follow the `unset` rules in the table below identically (`is_dsn_configured() == False` when all three are empty or unset):

| `TASKQ_PG_DSN` | `TASKQ_PG_DSN_DIRECT` | `TASKQ_PG_DSN_POOLED` | `is_dsn_configured()` | `resolved_pg_dsn_direct` | `resolved_pg_dsn_pooled` |
|---|---|---|---|---|---|
| unset / `""` | unset / `""` | unset / `""` | `False` | shipped localhost default | shipped localhost default |
| `B` | unset / `""` | unset / `""` | `True` | `B` | `B` |
| `B` | `D` | `P` | `True` | `D` | `P` |
| unset / `""` | `D` | `P` | `True` | `D` | `P` |
| `B` | `D` | unset / `""` | `True` | `D` | `B` |
| `B` | unset / `""` | `P` | `True` | `B` | `P` |
| unset / `""` | `D` | unset / `""` | `True` | `D` | `D` |
| unset / `""` | unset / `""` | `P` | `True` | raises `ValueError` (`WorkerSettings` rejects at load) | `P` |

- **`resolved_pg_dsn_direct`** is used by `dispatcher_pool`, `heartbeat_pool`, the per-slot pool, `notify_conn`, `leader_conn`, `taskq migrate up`, `taskq migrate disable-hypertables`, `taskq ui serve`, `taskq doctor`, and `taskq flows signal/resolve/abandon/cancel/retry`. When only `TASKQ_PG_DSN_POOLED` is configured (no base or direct DSN), accessing `resolved_pg_dsn_direct` raises `ValueError` naming `TASKQ_PG_DSN_DIRECT` / `TASKQ_PG_DSN` (CLI commands exit `1` before opening a connection), and `WorkerSettings.post_load()` rejects the configuration with `ValidationError`.
- **`resolved_pg_dsn_pooled`** is used by `worker_pool` and short transactional CLI commands (`taskq dlq *`, `taskq job cancel/retry/cancel-where`). Non-session commands (`migrate status`, `flows list/status/holds`, `queues *`, `actor-config *`, `job show/events`, `insights`, `wf cache *`) prefer `resolved_pg_dsn_direct` whenever present and fall back to `resolved_pg_dsn_pooled` only in pooled-only deployments (set `TASKQ_PG_IS_POOLED=true` when this endpoint is a transaction-mode pooler).
- **`is_dsn_configured()`** returns `True` iff at least one of `TASKQ_PG_DSN`, `TASKQ_PG_DSN_DIRECT`, or `TASKQ_PG_DSN_POOLED` was explicitly supplied as a non-empty value (including an explicit localhost URL matching the default), and `False` when all three are unset or empty (`""`) so only the shipped default applies, or when only `TASKQ_PG_CREDENTIAL_PROVIDER` is set.
- **Scheme.** All three settings take a plain PostgreSQL URL: `postgresql://` or `postgres://`. TaskQ connects through raw `asyncpg`, not SQLAlchemy, so a `+driver` scheme (`postgresql+asyncpg://`, `postgresql+psycopg://`) is refused at settings load with a `ValidationError` naming the setting and the offending scheme and never repeating the URL. Drop the `+driver` part of the scheme instead of waiting for the connection to fail.

### `dispatcher_pool` command timeout

```
pool command_timeout = max(TASKQ_DISPATCHER_COMMAND_TIMEOUT,
                           widest widened admission lock budget / 0.8)
```

The admission-path rate-limit acquires (token bucket / sliding window Postgres
locks; see [rate-limiting.md](rate-limiting.md)) run on the dispatcher pool
with **server-side** `lock_timeout` budgets from
`TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` / `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS`.
asyncpg enforces the pool's `command_timeout` as its own client-side
per-statement timer, independent of those budgets, so a budget widened past
the 5.0 s default would be silently truncated by the pool's own 5 s timer
before the server-side refusal (the typed denial with its retry hint) could
ever fire. To prevent that, every TaskQ-built dispatcher pool re-derives its
per-query bound exactly the way the client pool re-derives its own from the
enqueue lock budgets and `TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS`: the
configured value is the floor, and each budget configured **above** its
shipped default raises the bound to
`budget / 0.8` seconds, so the server-side `lock_timeout` / `statement_timeout`
always fires before the pool's client-side timer. At the shipped defaults the
applied bound is exactly `TASKQ_DISPATCHER_COMMAND_TIMEOUT` (or `10.0` s on the
`TaskQ` client pool); no behavior change unless you widen a budget, which is
the case that needs it.

Two corollaries:

- A **caller-supplied** dispatcher pool (`WorkerConnections.dispatcher_pool` /
  `..._factory`) keeps its own `command_timeout`; if you widen an admission
  budget there, size the pool's timeout above the budget yourself.
- A budget of **0 or less** asks the server for an unbounded wait (the
  `lock_timeout` GUC convention; the lock-wait budget family's `0` polarity,
  see [The `0` convention](#the-0-convention)). A TaskQ-built pool still applies its
  per-query bound to that statement; the black-hole guard every other
  statement relies on is not dropped for it, so if you truly need an
  unbounded admission wait, supply your own pool without a client-side bound.
  Prefer a large finite value.

---

## PgBouncer Configuration Pattern

When running PgBouncer in front of Postgres, split the DSN by connection type:

```bash
# Direct connection: used for LISTEN/NOTIFY, advisory locks, dispatcher, heartbeat
TASKQ_PG_DSN_DIRECT=postgresql://taskq:pass@postgres:5432/taskq

# Pooled connection: can go through PgBouncer transaction mode
TASKQ_PG_DSN_POOLED=postgresql://taskq:pass@pgbouncer:5432/taskq
```

If neither `TASKQ_PG_DSN_DIRECT` nor `TASKQ_PG_DSN_POOLED` is set, both resolve to `TASKQ_PG_DSN`. In that case `TASKQ_PG_DSN` must point directly at Postgres (not PgBouncer), because the direct-connection pools require session mode.

### The proven transaction-mode topology

This split is proven against a live PgBouncer in transaction mode: full
worker boot + job completion with the worker pool behind the pooler,
claims/heartbeats/LISTEN direct, admin reads concurrent, and the
prepared-statement mechanics below verified in both the working and the
failing topology. The essentials of the working `pgbouncer.ini`:

```ini
[databases]
taskq = host=postgres port=5432 dbname=taskq

[pgbouncer]
listen_port = 5432
pool_mode = transaction
auth_type = scram-sha-256     ; match the Postgres backend's pg_hba auth
; The prepared-statement decision — either way, TASKQ_PG_IS_POOLED=true is REQUIRED:
max_prepared_statements = 0   ; (a) untracked: declare TASKQ_PG_IS_POOLED=true; TaskQ's cache goes to 0
; max_prepared_statements = 200 ; (b) tracked (PgBouncer >= 1.21): declare TASKQ_PG_IS_POOLED=true
;                                ;     AND TASKQ_PG_POOLER_PREPARED_STATEMENTS=true to keep caching
default_pool_size = 20        ; the saturation point: many client conns, few server conns
```

**Why `TASKQ_PG_IS_POOLED=true` is required in both arms.** asyncpg cannot detect a
pooler from the wire protocol, so the operator's declaration is the only thing that
tells TaskQ which statements are safe on which role. A single-DSN deployment whose only
DSN points at transaction-mode PgBouncer is **not a supported worker topology**: the
direct roles need `LISTEN` and session-level advisory locks, which transaction pooling
does not preserve. Use the genuinely split endpoints above. The declaration still
matters as fail-safe hygiene when that misconfiguration exists: omitting
`TASKQ_PG_IS_POOLED=true` while the DSN points at the pooler means TaskQ prepares every
statement assuming a direct, session-mode server:
`prefer_sql` stays false so no capability statement is ever verified, the dispatcher
pool installs `DispatchConnection` and pins `SET plan_cache_mode = force_custom_plan`
as session state **on a connection the pooler remaps** (the GUC then leaks to
whatever other client later shares that server connection), the 128 KiB
cacheable cap stays on, and the transient handling for the pooler's own remap
errors (SQLSTATE `26000`/`42P05`) is disabled — the exact errors this topology
produces under saturation arrive as loud per-claim failures. `max_prepared_statements`
on the PgBouncer side does not substitute for the declaration; it only decides
whether the pooled roles may keep their caches once declared.

What TaskQ configures automatically once `TASKQ_PG_IS_POOLED=true` is set:

- Every TaskQ-built pool **that actually reaches the declared pooler** passes
  `statement_cache_size=0` and `max_cached_statement_lifetime=0` (overriding
  `TASKQ_STATEMENT_CACHE_SIZE` / `TASKQ_MAX_CACHED_STATEMENT_LIFETIME`), so a prepared
  statement can never cross a server-connection remap. This is not optional tuning: with an
  untracked pooler, two clients alternately executing their same-named cached
  statement take SQLSTATE `26000` ("prepared statement does not exist") or
  `42P05` ("already exists") as soon as they share a server connection.
- In a **split-DSN topology** the direct roles are exempt: `role_reaches_pooler`
  checks whether the direct DSN and the pooled DSN dial the same canonical endpoint
  (percent-decoded host and database, host case-insensitive and database case-sensitive,
  default port 5432), and only a genuinely different direct endpoint keeps its cache. A
  single-DSN deployment has no such exemption: every role reaches the pooler.
  Setting `TASKQ_PG_POOLER_PREPARED_STATEMENTS=true` re-enables the tuned cache on
  the pooler-facing roles too, for a PgBouncer >= 1.21 actually configured with
  `max_prepared_statements > 0` (it is refused at load without
  `TASKQ_PG_IS_POOLED=true`); the dispatcher's claim statements stay unnamed and
  custom-planned either way, never depending on session state across a remap.
- The worker treats the pooler-remap statement errors (`26000`, `42P05`) as
  transient instead of loud.
- Only pools TaskQ builds are touched; bring-your-own pools
  (`WorkerConnections` factories) must pass the same `create_pool` kwargs
  themselves.

What the operator must set: the genuine DSN split above (a single transaction-pooled
worker DSN is not supported), `TASKQ_PG_IS_POOLED=true` **always**,
`pool_mode=transaction`, the auth type matching the backend, and — when prepared
statements should survive remaps — `max_prepared_statements` high enough for the
fleet's statement variety **plus** `TASKQ_PG_POOLER_PREPARED_STATEMENTS=true`. The
combination PgBouncer >= 1.21 with `max_prepared_statements = 200` and no TaskQ
declaration is the hazardous one, not a supported configuration.

**TLS legs behind PgBouncer.** `TASKQ_PG_DIRECT_TLS` governs the leg TaskQ dials.
Behind PgBouncer that is the client leg, and it is PgBouncer that terminates it:
versions 1.25 and newer can accept direct TLS (TLS from the first byte, the
`postgresql` ALPN) from clients, so `TASKQ_PG_DIRECT_TLS=true` can be used on that
client leg; older PgBouncer only negotiates STARTTLS on the client leg, and the
refusal `TASKQ_PG_DIRECT_TLS` otherwise guarantees (naming the conflict at settings
load) becomes a connection failure instead. The server leg — PgBouncer to Postgres
— is PgBouncer's own configuration (`server_tls_sslmode` and friends), set
separately and invisible to TaskQ.

**Migrations widen role-level timeout defaults.** `taskq migrate` runs over a
dedicated connection that sets both `statement_timeout = 0` **and**
`transaction_timeout = 0`. Each widening warns rather than raising if the server
refuses it: the warning means that if either widening fails, the corresponding role
default still applies and a long DDL batch can still be killed. Your own long-running
scripts get no such widening — set the role or session yourself.

Measured on the pinned topology (single-job enqueue, sequential): the
pooler's per-statement overhead is roughly +0.5–1 ms p50 against the direct
DSN (~3–4 ms vs ~2.5–3.5 ms on localhost) — the parse/delegate hop, not a
per-query multiplexer; at real RTTs the pooler's connection compression
dominates.

---

## Starting configurations

Every value below is a **starting point, not a recommendation**: the right
numbers come from your actors' payload sizes, durations, and arrival rates.
The derivation is [ops.md §4: Sizing](ops.md#4-sizing-workers-and-postgres-connections);
the connection columns here are computed with its fleet formula
(`direct = M × (dispatcher_pool_size + heartbeat_pool_size + 2) + 2`,
`pooled = M × int(max_concurrency × 1.5)`, steady state, no per-slot
transaction pool); recompute before you scale, and keep the rolling-deploy
peak (roughly 2× steady, because orchestrators start new pods before
draining old ones) inside Postgres `max_connections` together with your
application's own pools.

| Profile | Workers | `TASKQ_MAX_CONCURRENCY` | PG connections (steady) | Rolling-deploy peak | Watch |
|---|---|---|---|---|---|
| Small (dev, small managed SKU) | 2 | 4 | 34 (22 direct + 12 pooled) | ~68 | Fits a 100-connection Postgres beside a small app pool. On a ~50-connection SKU, drop to 1 worker or lower concurrency further; two default workers (44-48 connections) already exceed it; see the small-SKU note in ops.md §4. |
| Medium | 5 | 8 (default) | 112 (52 direct + 60 pooled) | ~224 | Crosses TaskQ's 80-connection `pgbouncer_recommended` threshold (logged at worker startup): route `TASKQ_PG_DSN_POOLED` through PgBouncer. |
| Large | 10 | 16 | 342 (102 direct + 240 pooled) | ~684 | The worked example in ops.md §4. PgBouncer on the pooled DSN is mandatory in practice; the direct DSN must stay on session mode (LISTEN/NOTIFY, advisory locks). |

Everything not listed stays at its shipped default: pool sizes,
heartbeat, sweeps, and the retention family are deliberately non-silent
defaults (terminal jobs prune to `jobs_archive` daily; nothing accumulates
forever). Per-slot transactional actors (a LOOP-scope `asyncpg.Connection`
registered in DI) add `max_concurrency + 1` direct connections per worker;
budget that path with ops.md §4, not this table.

---

## Production Example `.env`

```bash
TASKQ_PG_DSN=postgresql://taskq:secret@postgres.internal:5432/taskq
TASKQ_PG_DSN_DIRECT=postgresql://taskq:secret@postgres.internal:5432/taskq
TASKQ_PG_DSN_POOLED=postgresql://taskq:secret@pgbouncer.internal:5432/taskq
TASKQ_REDIS_URL=redis://redis.internal:6379/0
TASKQ_SCHEMA_NAME=taskq
TASKQ_ENVIRONMENT=production
TASKQ_MAX_CONCURRENCY=16
TASKQ_QUEUES=default,priority
TASKQ_LOG_FORMAT=json
TASKQ_LOG_LEVEL=INFO
TASKQ_OTEL_ENABLED=true
TASKQ_HEALTH_SOCKET_PATH=/run/taskq/health.sock
TASKQ_TERMINATION_GRACE_PERIOD=120
TASKQ_CANCELLATION_GRACE_PERIOD=60
TASKQ_CLEANUP_GRACE_PERIOD=20
TASKQ_LOCK_LEASE=90
TASKQ_HEARTBEAT_INTERVAL=10
```

These values satisfy all cross-field constraints:
- `lock_lease (90) >= cascade floor (58)`: 90 >= 58 ✓
- `cancellation_grace (60) + cleanup_grace (20) < termination_grace (120) − 5`: 80 < 115 ✓
- `cancellation_grace (60) + cleanup_grace (20) < lock_lease (90)`: 80 < 90 ✓

`TASKQ_ENVIRONMENT=production` in this example is the deployment label; it gates the unauthenticated-admin warning, not file loading. Set `ENV=production` to load `.env.production` and `.env.production.local`.

---

## Extending Settings

Subclass `WorkerSettings` to add application-specific config alongside TaskQ settings:

```python
from taskq.settings import WorkerSettings
from dotenvmodel import Field


class AppSettings(WorkerSettings):
    stripe_api_key: str = Field(description="Stripe secret key")
    sentry_dsn: str | None = Field(default=None)
```

Load with `AppSettings.load()`: it is dotenvmodel's own classmethod, so the full parameter surface applies (`env`, `override`, `env_dir`, `read_dotfiles`, `read_environ`, `load_local`, `overrides`). All `TASKQ_*` validation constraints still apply. Additional fields follow the same dotenvmodel env-var resolution and `.env` cascade. String field defaults interpolate `${VAR}` references at load time (an unset reference resolves to `""` rather than keeping the literal `${...}` text).
