# CLI reference

The `taskq` CLI is the primary operational interface for managing migrations, running workers, probing health, rendering the operational insights, and serving the admin UI. All commands load settings from `TASKQ_*` environment variables or `.env` files via dotenvmodel; environment variables take precedence over `.env` files.

## Installation

The `taskq` command is installed as part of the `taskq-py` package:

```shell
uv add taskq-py
```

The console-script entry point is `taskq.cli:main`. See [../getting-started/quick-start.md](../getting-started/quick-start.md) for initial environment setup.

---

## Global environment variables

These variables are read by all commands via `TaskQSettings.load()` or `WorkerSettings.load()`.

| Variable | Default | Description |
|---|---|---|
| `TASKQ_PG_DSN` | `postgresql://taskq:taskq@localhost:5432/taskq` | Base Postgres connection string; fallback when split role variables are unset |
| `TASKQ_PG_DSN_DIRECT` | `None` | Direct (non-PgBouncer) Postgres DSN for session-scoped and DDL commands (`migrate up`, `migrate disable-hypertables`, `ui serve`, `doctor`, `flows signal/resolve/abandon/cancel/retry`, worker direct roles) |
| `TASKQ_PG_DSN_POOLED` | `None` | Pooled Postgres DSN (may route through PgBouncer transaction mode) for `worker_pool`, `taskq dlq *`, and `taskq job cancel/retry/cancel-where`, plus pooled-only fallback for non-session commands (`migrate status`, `flows list/status/holds`, `queues *`, `actor-config *`, `job show/events`, `insights`, `wf cache *`) |
| `TASKQ_SCHEMA_NAME` | `taskq` | Postgres schema for all TaskQ tables |

Worker-specific variables (pool sizes, heartbeat timing, cancellation grace periods, etc.) are documented in [workers.md](workers.md#workersettings-reference).

Every Postgres-backed command (`worker`, `migrate`, `queues`, `actor-config`, `queue migrate`, `insights`, `dlq`, `job`, `flows`, `wf cache`, `doctor`, and `ui serve`) accepts `--pg-credential-provider <module:attr>` and reads `TASKQ_PG_CREDENTIAL_PROVIDER` when the flag is omitted. Precedence is the flag, then `TASKQ_PG_CREDENTIAL_PROVIDER` (including a `.env` cascade entry; an empty value counts as unset), then the DSN's static password. Name a `PgCredentialProvider` there to authenticate every connection that command opens with a rotating credential instead of the DSN's static password, or `taskq.auth:USE_STATIC_CREDENTIALS` to keep the static DSN deliberately. A ref that cannot be used - it does not import, is not a `PgCredentialProvider`, or its factory returned `None` - exits `1` before any connection opens; there is no silent fallback to the DSN password. `worker` and `ui serve` take the matching `--redis-credential-provider` / `TASKQ_REDIS_CREDENTIAL_PROVIDER` too; a workgroup child gets it from its `[[workers]]` entry or the inherited environment (see [workgroups.md](workgroups.md)). See [Managed identities](managed-identities.md).

---

## `taskq dev`

Starts a worker in development mode with automatic restart on file changes. Useful during
local development: it saves manually killing and restarting the worker after every code edit.

```shell
taskq dev MODULE:ATTR [OPTIONS]
```

**Arguments:**

| Argument | Description |
|---|---|
| `MODULE:ATTR` | `module:attr` reference to the actor registry, same syntax as `taskq worker --actors`. |

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--watch` | `str` (repeatable) | current working directory | Path to watch for changes. Pass the flag multiple times to watch several directories. |
| `--grace-period` | `int` | `5` | Seconds between SIGTERM and SIGKILL when stopping the worker before a restart. `0` means send SIGTERM then kill immediately if still alive. |
| `--di-registry` | `str` | none | `module:attr` reference to the worker's ProviderRegistry (e.g. `myapp.di:build_registry`), forwarded to every spawned child worker. Syntax-checked by `taskq dev` without importing it — the child resolves it in its own interpreter. Use `taskq.di:NO_DI_REGISTRY` to declare that no application providers exist. Overrides the child's `TASKQ_DI_REGISTRY`; omit the flag to let ambient `TASKQ_DI_REGISTRY` inherit. |

**How it works:**

1. Imports `MODULE:ATTR` at startup and exits with a clear error if the module is not found or
   the attribute does not exist.
2. Spawns `taskq worker --actors MODULE:ATTR` as a child subprocess, forwarding
   `--di-registry` when given. The child inherits the parent's full environment, so
   `TASKQ_*` variables set in the shell are picked up normally.
3. Watches the specified paths with `watchfiles.awatch()` using `DefaultFilter` (ignores
   `.git`, `__pycache__`, editor temp files, etc.) and a 400 ms debounce window.
4. On any file change: sends SIGTERM to the running worker, waits up to `--grace-period`
   seconds, then SIGKILL if still alive. Re-validates the import, then spawns a fresh worker.
   If the re-import fails (e.g. a syntax error) it logs a warning and waits for the next
   change rather than crashing.
5. `Ctrl-C` (SIGINT) stops the worker cleanly and exits with code 0.

Each restart gets a **fresh Python interpreter**; no `importlib.reload()` is involved, so
module-level state (Pydantic models, actor registries, config objects) is always clean.

**Requirements:**

`taskq dev` requires the `reload` extra:

```shell
uv add "taskq-py[reload]"
```

This installs `watchfiles`. Without it the command prints an install hint and exits with code 1.

**Example: watch a single package directory**

```shell
taskq dev myapp.actors:registry --watch src/myapp
```

**Example: watch multiple directories**

```shell
taskq dev myapp.actors:registry --watch src/myapp --watch config
```

**Example: fast restart (no grace period)**

```shell
taskq dev myapp.actors:registry --grace-period 0
```

**Example: develop against DI-backed actors**

```shell
taskq dev myapp.actors:registry --di-registry myapp.di:build_registry
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Clean exit via Ctrl-C |
| `1` | Bad `MODULE:ATTR` syntax, bad `--di-registry` syntax, import failure, or `watchfiles` not installed |

> **Note:** `taskq dev` is intended for local development only. Do not run it in production;
> use `taskq worker` directly under a process supervisor (systemd, Docker, Kubernetes).

---

## `taskq migrate status`

Shows which migrations have been applied and which are pending.

```shell
taskq migrate status
```

Connects to the resolved Postgres DSN (`TASKQ_PG_DSN_DIRECT`, then `TASKQ_PG_DSN`, falling back to `TASKQ_PG_DSN_POOLED` in pooled-only pods), queries `{schema}.schema_migrations`, prints one line per discovered migration file, and reports any checksum drifts or `INVALID` indexes present in the schema.

**Example output:**

```
schema: taskq
applied: 1
  [✔] 01.00.00_01_pre_initial.sql
```

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--pg-credential-provider` | `str \| None` | `None` | `module:attr` reference to a `PgCredentialProvider`. The connection is opened through it instead of the DSN's static password. Overrides `TASKQ_PG_CREDENTIAL_PROVIDER`. See [Managed identities](managed-identities.md). |

A `✔` marker indicates the migration has been applied. An empty marker indicates it is pending. Migrations are discovered from the built-in migration directory in the package.

For a readiness probe inside an application, do not shell out to this command: `taskq.migrate.schema_status(conn, schema=...)` answers the same question read-only, with no advisory lock and at most two `SELECT`s. See [Deployment: programmatic readiness checks](deployment.md#programmatic-readiness-checks-schema_status).

**Exit codes:**

| Code | Meaning |
|---|---|
| `0` | No checksum drift and no detected `INVALID` indexes (all migrations applied, or clean pending migrations; also exits `0` when the `INVALID`-index catalog read itself fails and no checksum drift is present — see note below) |
| `1` | Blocking schema condition reported (`CHECKSUM DRIFT` on applied migrations or `INVALID` index(es) detected in the schema — exits non-zero after printing the full diagnostic summary), or connection/configuration error |

> **Note:** If the `INVALID`-index catalog read fails (for example, due to restricted catalog permissions), `migrate status` degrades fail-open: it emits a `migrate-status-invalid-index-check-failed` warning log event, prints `Note: could not inspect INVALID indexes (<error>); applied, pending, and checksum status above are unaffected.` to stderr, and still exits `0` when no checksum drift is present.

Without the flag the command uses `TASKQ_PG_DSN` and `TASKQ_SCHEMA_NAME` from the environment.

---

## `taskq migrate up`

Applies pending migrations in order.

```shell
taskq migrate up [OPTIONS]
```

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--phase` | `pre \| post \| None` | `None` | Restrict to only `pre` or only `post` phase migrations. When absent, applies both phases in order. |
| `--target` | `str \| None` | `None` | Stop after applying this migration version (inclusive). Version format matches the filename prefix, e.g. `01.00.00_01`. A version that has both a `pre` and a `post` file includes both unless `--phase` narrows the run. Re-running with an already-applied target applies nothing beyond it but still applies any earlier pending migration. An unknown version, or one that exists only in another phase, is refused. |
| `--max-steps` | `int \| None` | `None` | Maximum number of migrations to apply in this invocation. |
| `--ddl-lock-timeout` | `float` | `30` | Seconds a migration's DDL waits for a table lock before giving up (`SET LOCAL lock_timeout` for transactional migrations; scoped session `SET lock_timeout` around regular-table `CONCURRENTLY` index DDL, explicitly setting `0` when `0` is passed and restoring the connection's prior `lock_timeout` in `finally`; see [Upgrading: the migration gave up waiting for a table lock](upgrading.md#the-migration-gave-up-waiting-for-a-table-lock)). `0` waits indefinitely, parking conflicting statements behind queued DDL. Values below one millisecond and non-finite values (`nan`, `inf`) are refused: a sub-millisecond bound would truncate to `lock_timeout = 0` and wait indefinitely, the opposite of what was asked. |
| `--allow-checksum-drift` | `bool` | `false` | Proceed past a drifted checksum ledger: an APPLIED migration's ledger checksum differs from the bundled file, which refuses the run by default. Verify the edit is safe first; the drift is still logged as a `migration-checksum-drift` warning on every run and the ledger keeps the stored checksum. See [Upgrading: the checksum ledger](upgrading.md). |
| `--pg-credential-provider` | `str \| None` | `None` | `module:attr` reference to a `PgCredentialProvider`. The connection is opened through it instead of the DSN's static password. Overrides `TASKQ_PG_CREDENTIAL_PROVIDER`. See [Managed identities](managed-identities.md). |

The command is idempotent: each migration is recorded in `{schema}.schema_migrations` and is skipped on subsequent runs. Running `taskq migrate up` with no options applies all pending migrations.

On failure (exit code 1) the command never prints a traceback. When a migration fails during apply, the command diagnoses itself: it names the failed migration, reports the state the schema was left in: a clean rollback for transactional migrations, or for `-- taskq:no-transaction` migrations the statements that remain applied plus any INVALID indexes found, and prints the single action to take. When the database connection itself cannot be established, there is nothing to diagnose, so it prints a short report naming the connection error and the same re-run action.

**Example: apply all pending:**

```shell
taskq migrate up
```

**Example output:**

```
applied 2 migration(s):
  01.01.00_01_pre_add_reservation_slots.sql
  01.01.00_02_post_add_reservation_slots.sql
```

When there is nothing to apply:

```
no pending migrations
```

**Example: apply only pre-phase migrations up to a target version:**

```shell
taskq migrate up --phase pre --target 01.01.00_01
```

---

## `taskq migrate disable-hypertables`

Converts the TimescaleDB hypertables back to plain vanilla tables — the disable mirror of the `migrate up` deploy step's conversion. See [TimescaleDB: turning it back off](timescaledb.md#turning-it-back-off) for the full mechanics and the crash-safety guarantees.

```shell
taskq migrate disable-hypertables
```

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--pg-credential-provider` | `str \| None` | `None` | Same as `migrate up`'s. |

**The gate:** flip `TASKQ_TIMESCALEDB_HYPERTABLES=false` first. With the flag still true the command exits 1 with the remedy (the library-level gate it wraps is a zero-statement no-op, and the CLI refuses to let a mistyped invocation look like a completed disable). On a server without the extension it is a no-op success (nothing to disable).

The command runs under the same migration advisory lock `migrate up` holds, re-reads the same settings cascade the workers run with, and on failure prints the same self-diagnosing report (exit 1, never a traceback). A crashed run converges on the re-run.

**Example output:**

```
disabled hypertables on 3 table(s):
  restored to plain: jobs_archive
  restored to plain: job_attempts_archive
  restored to plain: job_events
  removed retention policy: jobs_archive:365 days
  removed retention policy: job_attempts_archive:365 days
  removed retention policy: job_events:7 days
  removed compression policy: jobs_archive
  removed compression policy: job_attempts_archive
```

When there is nothing to disable:

```
no hypertables to disable: the retention tables are already plain
```

---

## `taskq worker`

Starts a TaskQ worker process. Blocks until SIGTERM or SIGINT.

```shell
taskq worker --actors MODULE:ATTR [OPTIONS]
```

**Options:**

| Option | Type | Default | Env var override | Description |
|---|---|---|---|---|---|
| `--actors` | `str` | *required* | n/a | `module:attr` reference to the actor registry |
| `--queues` | `list[str]` | `None` | `TASKQ_QUEUES` | Queue names to consume; repeat the flag once per queue name |
| `--max-concurrency` | `int` | `None` | `TASKQ_MAX_CONCURRENCY` | Upper bound on concurrent jobs |
| `--queue-concurrency-reserved` | `str` | `None` | `TASKQ_QUEUE_CONCURRENCY_RESERVED` | JSON object mapping subscribed queue names to non-borrowable reserved slot counts (positive integers `>= 1`, duplicate keys rejected, sum `<= max_concurrency`). Applied before validation and overrides `TASKQ_QUEUE_CONCURRENCY_RESERVED`. Pass `'{}'` to clear an ambient env map. |
| `--queue-concurrency-weights` | `str` | `None` | `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` | JSON object mapping subscribed queue names to elastic-pool DRR weights (positive integers `>= 1`, duplicate keys rejected, must be empty when elastic pool is `0`). Applied before validation and overrides `TASKQ_QUEUE_CONCURRENCY_WEIGHTS`. Pass `'{}'` to clear an ambient env map. |
| `--poll-interval` | `float` | `None` | `TASKQ_POLL_INTERVAL` | Producer loop fallback polling cadence (seconds) |
| `--worker-group` | `str` | `None` | `TASKQ_WORKER_GROUP` | Consumer group name for observability spans |
| `--worker-label` | `str` | `None` | `TASKQ_WORKER_LABEL` | Human-readable label stored in the workers table |
| `--workgroup-instance` | `str` | `None` | `TASKQ_WORKGROUP_INSTANCE` | UUIDv7 identifying the workgroup orchestrator that launched this worker |
| `--health-socket-path` | `str` | `None` | `TASKQ_HEALTH_SOCKET_PATH` | Unix socket path for the health server (use unique paths when running multiple workers) |
| `--no-health-tcp` | `bool` | `False` | `n/a` | Disable the worker's TCP health listener (applied post-load; overrides `TASKQ_HEALTH_PORT` and `.env`) |
| `--no-metrics-tcp` | `bool` | `False` | `n/a` | Disable the worker's Prometheus TCP scrape listener (applied post-load; overrides `TASKQ_METRICS_PORT` and `.env`, and neutralizes `OTEL_METRICS_EXPORTER=prometheus` / `OTEL_EXPORTER_PROMETHEUS_*` while preserving other OTel exporters; mutually exclusive with `--metrics-port`) |
| `--metrics-port` | `int` | `None` | `TASKQ_METRICS_PORT` | TCP port (`1-65535`) for the worker's Prometheus scrape listener (applied post-load; overrides env and `.env`; mutually exclusive with `--no-metrics-tcp`) |
| `--force-update-actor-config` | `bool` | `False` | `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` | Overwrite metadata-drifted actor-config rows at startup (the queue is never boot-rewritten; capacity follows each actor's `capacity_owner`) |
| `--until-idle` | `bool` | `False` | n/a | Run until all subscribed queues are drained, then exit. Exit 0 if all jobs succeeded, 3 if any failed, 4 if idle-max-runtime was exceeded. Incompatible with cron-driven workloads. |
| `--idle-settle-window` | `float` | `None` | `TASKQ_IDLE_SETTLE_WINDOW` | Seconds to wait after queues appear empty before declaring drained. Default 2.0. Only used with `--until-idle`. |
| `--idle-poll-interval` | `float` | `None` | `TASKQ_IDLE_POLL_INTERVAL` | How often to check queue depth. Default 1.0. Only used with `--until-idle`. |
| `--idle-max-runtime` | `float` | `None` | `TASKQ_IDLE_MAX_RUNTIME` | Maximum wall-clock seconds before forcing exit (code 4). Only used with `--until-idle`. |
| `--pg-credential-provider` | `str` | `None` | `TASKQ_PG_CREDENTIAL_PROVIDER` | `module:attr` reference to a `PgCredentialProvider` (an instance, a zero-arg factory, or the provider class also work). Every Postgres pool and dedicated connection is then built through it, so SIGHUP / `TASKQ_RELOAD_INTERVAL` rotate real credentials. `taskq.auth:USE_STATIC_CREDENTIALS` selects the static DSN deliberately. See [Managed identities](managed-identities.md). |
| `--redis-credential-provider` | `str` | `None` | `TASKQ_REDIS_CREDENTIAL_PROVIDER` | `module:attr` reference to a `RedisCredentialProvider`, in the same shapes as `--pg-credential-provider`. Requires `TASKQ_REDIS_URL` unless the ref resolves to `taskq.auth:USE_STATIC_CREDENTIALS`, directly or from a factory. |
| `--di-registry` | `str` | `None` | `TASKQ_DI_REGISTRY` | `module:attr` reference to this worker's application `ProviderRegistry` — either an instance or a synchronous zero-arg factory returning one, left unvalidated (the worker registers its own providers and validates the merged graph). Resolved during startup, before any credential provider or OTel exporter is configured, so a bad ref exits `1` without opening a connection. Name `taskq.di:NO_DI_REGISTRY` to declare that no application providers exist, defeating an ambient `TASKQ_DI_REGISTRY`. An empty value is refused rather than read as unset. See [Dependency injection](dependency-injection.md#wiring-a-registry-through-the-cli-environment-or-workgroup). |

All remaining worker settings not listed in the table above are read from environment variables (and workgroup supervisors always forward explicit `--queue-concurrency-reserved` and `--queue-concurrency-weights` flags, including `'{}'`, so ambient environment variables cannot inject an unvalidated capacity policy). Non-worker commands (`taskq doctor`, `taskq migrate up`/`disable-hypertables`, `taskq health live`/`ready`/`metrics`) and the workgroup supervisor's own settings loads deliberately ignore `TASKQ_QUEUE_CONCURRENCY_RESERVED` and `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` so shared environments carrying worker-only capacity maps never fail non-worker operations; those two maps are validated by worker startup and `taskq workgroup validate`. See [workers.md](workers.md#workersettings-reference) for the full list.

### `--actors` format

The value must be a `module:attr` string with exactly one colon separator. Both `module` and `attr` must be non-empty.

```
myapp.actors:registry          # module=myapp.actors, attr=registry
myapp.workers.email:handlers   # module=myapp.workers.email, attr=handlers
```

The module is imported at startup via `importlib.import_module`. The attribute must resolve to one of:

- `Mapping[str, ActorRef]`: keys are actor names, values are `ActorRef` instances.
- `Iterable[ActorRef]`: names are read from `ActorRef.name` on each element.

Any other type (including a plain list of non-`ActorRef` objects) prints an error and exits with code 1.

**Example: iterable form**

```python
# myapp/actors.py
from taskq.actor import actor
from pydantic import BaseModel


class EmailPayload(BaseModel):
    to: str
    subject: str


@actor(queue="email")
async def send_email(payload: EmailPayload) -> None: ...


registry = [send_email]
```

```shell
taskq worker --actors myapp.actors:registry
```

**Example: mapping form**

```python no-exec — not executed: fragment, names bound by an earlier fence
# myapp/actors.py
registry = {"send_email": send_email, "resize_image": resize_image}
```

```shell
taskq worker --actors myapp.actors:registry
```

### `--queues` flag

`--queues` is a multi-value flag. Pass it once for each queue name:

```shell
taskq worker --actors myapp.actors:registry --queues default --queues priority --queues email
```

Do not pass a comma-separated string directly to `--queues` on the command line. Use the environment variable for comma-separated input:

```shell
TASKQ_QUEUES=default,priority,email taskq worker --actors myapp.actors:registry
```

On the command line the flag must be repeated once per queue.

### `--force-update-actor-config`

At startup the worker compares each registered actor's `metadata` value against the stored row in `{schema}.actor_config`. If it differs and this flag is absent, the worker refuses to start and prints:

```
ActorConfigDriftList: ...
Re-run with --force-update-actor-config to overwrite, or set TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true.
```

`max_concurrent`, `max_pending`, `result_ttl`, and `queue` never appear in this error. `queue` is always operator-owned once a stored row exists: a differing `queue` literal logs `actor-config-queue-override` at WARNING and the boot adopts the stored assignment (the rolling-deploy window of `taskq actor-config move-queue`). Under the default `capacity_owner="operator"`, `max_concurrent`, `max_pending`, and `result_ttl` are also operator-owned (the `@actor(...)` literal only seeds them on initial insert; a differing explicit literal logs `actor-config-capacity-override` at info, while omitting `max_concurrent` or `max_pending` logs nothing). Under `capacity_owner="code"`, `result_ttl` and explicit `max_concurrent=N` converge from the code literal on every boot, explicit `max_pending=N` converges to `N`, explicit `max_concurrent=None` / `max_pending=None` clear to SQL `NULL`, and omitting `max_concurrent` or `max_pending` preserves whatever is currently stored without drift logs (converging changes log `actor-config-capacity-code-change` at WARNING). Use `taskq actor-config set` to tune capacity live and `taskq actor-config move-queue` to move an actor's queue; see [ActorConfig sync](workers.md#actorconfig-sync).

Use this flag on the first new pod of a rolling deploy when an actor's `metadata` has changed. Remove it for subsequent pods; it is not safe to run permanently as it allows silent metadata drift. See [workers.md](workers.md#actorconfig-sync) for the full drift protocol.

### `taskq actor-config`

Inspect and tune stored `{schema}.actor_config` capacity fields without a code change or a worker restart:

```shell
taskq actor-config list
taskq actor-config get checkout_charge
taskq actor-config set checkout_charge --max-concurrent 20
taskq actor-config set checkout_charge --max-pending 5000
taskq actor-config set checkout_charge --clear-max-pending
```

Every `actor-config` verb (and `taskq queue migrate`, the same move under the queue noun) takes `--pg-credential-provider` (falling back to `TASKQ_PG_CREDENTIAL_PROVIDER`) and opens its one-shot Postgres connection through that provider, so a passwordless managed-identity or Vault deployment can inspect and tune `actor_config`; `taskq.auth:USE_STATIC_CREDENTIALS` keeps the static DSN deliberately. See [Managed identities](managed-identities.md).

All three capacity fields are live. `--max-concurrent` and `--result-ttl` take effect immediately for every worker in the fleet: the dispatch query re-reads `max_concurrent` every dispatch cycle, and the terminal-write path re-reads `result_ttl` on every job completion. `--max-pending` is enforced by every enqueue-side process (your web app, your workers' sub-job enqueues) through a TTL-bounded cache of the table (default 5s staleness), so a change propagates fleet-wide within seconds, with no redeploy and no worker restart.

Clearing a field writes NULL, which means different things per field on purpose: `--clear-max-concurrent` makes the actor *unlimited* (the dispatch SQL cannot see the code literal once a row exists), while `--clear-max-pending` / `--clear-result-ttl` *revert to the `@actor(...)` literal*; clearing undoes your override and restores the code default. For `result_ttl` the reverted literal is applied from each job's **completion** timestamp by the completing worker (never re-pinned to the enqueue time), so a job that sat in the queue longer than its TTL still gets its full result lifetime.

To see why a change is (or isn't) taking effect, diff the stored rows against the code literals in your registry:

```shell
taskq actor-config diff --actors myapp.actors:registry
```

Per actor this prints the registered `capacity_owner` (`operator` or `code`), and for each capacity field prints the `@actor(...)` literal (showing `literal=<unset>` when `max_concurrent` or `max_pending` was omitted rather than explicitly set to `None`), the stored value, and the value the engine currently enforces (`effective`). It also flags `queue` mismatches (assignment drift: boot adopts the stored queue, but the cron leader's fires follow it while producers enqueue by their own literal, so the two routing halves disagree until you run `taskq actor-config move-queue` or deploy the matching literal), `metadata` mismatches (startup-blocking), actors with no stored row yet, and leftover rows whose actor is no longer registered. Note the no-row case is field-dependent: an actor with no stored row **does not dispatch at all** (`max_concurrent` shows `effective=0`; the dispatch capacity gate reads only `actor_config` rows until a worker startup seeds it), while `max_pending` / `result_ttl` fall back to the code literal.

`taskq actor-config set` requires the actor to have a stored row already (created by a worker startup that registered it). `queue` is moved by `taskq actor-config move-queue`; `metadata` is structural and only ever changes by redeploying a new `@actor(...)` registration (plus `--force-update-actor-config` if a stored row already exists).

### `taskq actor-config list`

Lists every stored `actor_config` row, one line per actor:

```shell
taskq actor-config list
```

```
  checkout_charge: max_concurrent=20 max_pending=5000 queue=default result_ttl=None updated_at=2026-01-01 00:00:00+00:00
```

An empty table prints `no actor_config rows`. The list is the authoritative view of what can dispatch: rows exist only once a worker startup registered the actor, and the dispatch capacity gate reads only stored rows, so an actor whose row is missing does not appear here and does not dispatch at all. For stored-vs-code drift per field, use [`taskq actor-config diff`](#taskq-actor-config) instead.

### `taskq actor-config get`

Shows the stored `actor_config` row for one actor:

```shell
taskq actor-config get checkout_charge
```

The actor is named positionally, and unlike `set`, `get` does not need the actor to be in the loaded registry - it reads the row by name.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row printed |
| `1` | No stored `actor_config` row for that actor |

A missing row is a finding, not a cosmetic absence: the dispatch capacity gate reads only stored rows, so jobs for that actor accumulate pending with no error anywhere until a worker startup seeds the row.

### `taskq actor-config deregister`

Deregister an actor: delete its `actor_config` row with safety checks.

```bash
taskq actor-config deregister <ACTOR> [--force] [--purge-queue]
```

- `<ACTOR>`: actor name (positional argument)
- `--force`: cancel pending/scheduled jobs, disable enabled cron schedules,
  and proceed despite non-terminal jobs. Running jobs still block.
- `--purge-queue`: also delete the orphaned `queues` row if no other actor
  references it.

Exit code 0 on success, 2 on refusal (with error message), 3 on unknown actor.

### `taskq actor-config move-queue`

Move an actor to a different queue in one operator action, the one-step
replacement for the old four-write lockstep (code literal + stored row +
consumed-queue set + target `queues` row) whose fail-closed half refused
worker boot mid-move:

```bash
taskq actor-config move-queue <ACTOR> <NEW_QUEUE>
```

The actor's pending/scheduled backlog is rewritten onto the target queue as
bounded committed batches, and one final transaction flips the stored
assignment; the target inherits the old queue's `queues` row (mode +
`max_concurrent` + `max_concurrent_per_key` + pause) first, when it has no row
of its own, so no moved row is claimable under a configuration the target has
not inherited.
Old-queue strays drain through the target's consumers, and a crash mid-drain
re-runs cleanly (the abort logs `actor-queue-move-aborted` with the count
already committed). Running jobs finish on the workers that claimed them;
any that re-pend instead (failure retry, crash reclaim, operator retry) keep
their old queue label as an audit trail but are routed at dispatch by the
actor's *current* assignment, so the running-job tail drains through the
target queue's consumers; other actors
on the old queue are untouched; cron fires follow the moved assignment from
the flip on.

Deploy the matching `@actor(queue=...)` literal before, during, or after
the move, in any order. Workers boot on either side of the window (a
stale literal logs `actor-config-queue-override` and adopts the stored
assignment). Ensure workers consume the new queue, and keep consuming the
old queue until every producer runs the new literal; stale producers
keep enqueueing to it.

The command reports how many pending jobs still carry the old queue label.
That count is the residual stale producers keep adding to, and it is what
tells you when the retired queue can stop being consumed; keep its
consumers up until it reaches zero.

Exit code 0 on success, 2 on refusal (invalid queue name, the actor is
already on that queue, the assignment changed concurrently, or a drain
batch exceeded its statement timeout: batches committed before the abort
are kept, so the move is incomplete and safe to re-run), 3 on unknown
actor.

### `taskq queue migrate`

The same move under the queue noun, for when you are thinking about queue
lifecycle rather than about the `actor_config` table the assignment is
stored in:

```bash
taskq queue migrate <ACTOR> --to <QUEUE>
```

The target queue is named by an explicit `--to` rather than positionally.
Both arguments of a move are plain strings, and two bare positionals are
easy to transpose under pressure, with the consequence that the backlog
drains onto a queue that was never the target.

Behaviour, reporting and exit codes are identical to
`taskq actor-config move-queue`.

### `taskq doctor`

A read-only health report for the misconfigurations that produce no error
anywhere:

```bash
taskq doctor --actors myapp.actors:registry
```

The report's Postgres connection takes `--pg-credential-provider` (falling back to `TASKQ_PG_CREDENTIAL_PROVIDER`) and authenticates through that provider with the report's own statement and connect budgets; `taskq.auth:USE_STATIC_CREDENTIALS` keeps the static DSN deliberately. See [Managed identities](managed-identities.md).

The report's **first finding family is the detected storage mode** —
`vanilla`, `timescale-apache`, or `timescale-tsl`, detected from the
connected server (the extension catalog, then the extension's
`timescaledb.license` setting), never read from settings — with that
mode's capability consequences in one glance (which retention mechanisms
exist, what the sweeps own). The family's red arms: the flag on in an
environment whose server detects `vanilla` gets named as drift, because
the next `taskq migrate up` refuses; and a license downgrade — an
apache-licensed server still carrying conversion-era policy jobs from an
earlier timescale-license deployment (they fail on every run under the
downgraded license, and the sweeps defer the aged end to them, so aged
rows strand) gets named as drift with the license-restore remedy. If the
Apache policy-job catalog cannot be read, a **storage mode visibility** finding
states that doctor cannot distinguish healthy Apache from a license downgrade;
the empty probe is never presented as proof that no dead policies exist.
Restore a missing catalog, or grant SELECT on `timescaledb_information.jobs`
when the named cause is permissions, then re-run doctor. The mode × capability
matrix is [timescaledb.md's support matrix](timescaledb.md#the-three-storage-modes-the-support-matrix).

TaskQ refuses boot only on structural stored-config drift, so a whole
family of capacity and configuration problems fails silently, so their only
symptom is work that quietly does not happen. `doctor` names them together:

- a registered actor with **no stored row**, which never dispatches (the
  dispatch capacity gate reads only `actor_config` rows);
- **pending/scheduled jobs whose actor has no stored `actor_config` row**
  (a renamed or removed actor that old producers or old rows still
  reference): they wait forever with no error anywhere, and no registry
  walk can name them, because the registry no longer knows the name.
  Re-register the actor and seed its row (a worker startup does this), or
  purge the jobs if the actor was retired;
- **pending/scheduled jobs routed to a queue no live worker serves**: the
  routing queue is the job's own queue, or the actor's stored assignment
  once the row is re-pended. Start a worker subscribed to the queue or
  move the actor onto a served one (see
  [runbooks.md: TaskQStrandedJobs](runbooks.md#taskqstrandedjobs));
- a **stale `queues` row** whose queue no actor is assigned to; it is inert
  now, but silently applied to the next actor moved onto that name;
- **incoherent capacity combinations**: a `max_pending` below
  `max_concurrent` (the actor may queue fewer jobs than it may run at
  once, so its cap is unreachable), and an actor cap above its queue's cap
  (the queue binds first, so raising the actor cap changes nothing).

The report's **environment family** sits upstream of all of these: every
`TASKQ_`-prefixed process-environment variable or `.env*` cascade key that
matches no settings field is a **typo applying its intended setting's default
silently** (the settings loader reads only the names it defines — see
[configuration.md](configuration.md) for the full variable tables). Each
finding names the offender, states the consequence, and offers the closest
real setting name as the remedy hint (a typo is nearly always one character
of drift). The wrong value was in force before any worker registered, so
this family is checked before every stored-row condition in the report.

The **stranded-work family** reads the same statement the leader's
stranded-jobs sweep runs every tick (`taskq.insights.fetch_stranded_jobs`),
issued here on demand — `doctor` is the surface an operator reaches for
mid-incident, and it cannot wait on a leader tick. Because it is one
statement, the report and the sweep cannot describe one fleet differently.
Four shapes, one finding each, with the remedy the shape's repair needs
([runbooks.md: TaskQStrandedJobs](runbooks.md#taskqstrandedjobs) is the
incident guide):

- pending/scheduled jobs whose actor has **no stored `actor_config` row**
  are invisible to the dispatch capacity gate (re-register the actor and seed
  its row, or purge the jobs if the actor was retired);
- pending/scheduled jobs routed to a **queue no live worker serves** (start
  a worker subscribed to the queue, or move the actor onto a served one) —
  the queue tested is the one dispatch routes on, which for a re-pended row
  is the actor's stored assignment, not the label it carries;
- workflow jobs whose **run's `__flow__` root row is gone** — the statement's
  `workflow_root_missing` shape — is control-plane corruption, not a routing
  mistake: restore the exact missing root or quarantine the orphaned rows and
  recreate the run (actor registration and queue moves do not repair it);
- jobs waiting on a **dead hold stamp** (`stamp_unresolved`: the workflow
  hold is no longer `held`): only the leader's hold-stamp reconcile clears
  it, so the finding points at the leader and the `wf-hold-stamp-reclaimed`
  event.

The result is per actor, bounded by the distinct-actor count, never by
backlog depth, and each row owns one reason (the statement's precedence:
root-missing first, then the two routing shapes, then the dead stamp).

When a live worker's `workers` row metadata carries a non-empty event-loop
stall tally, `doctor` reports one finding per attributed actor: which
worker recorded it, the actor, the kind counts (`blocking_call`: a sync
call that released the GIL; `gil_held`: sync work that held it), and the
remedy. The tally is the rolling top-20 the worker's lag watchdog
attributed (see [runbooks.md: Event-loop stall attribution](runbooks.md#event-loop-stall-attribution-worker-warnings));
the worker's own `event-loop-stall-attributed` warnings name the exact
file:line.

A stored `max_concurrent=0` is labelled **drain mode** and a stored `NULL`
is labelled **uncapped**, so a deliberate drain is distinguishable from an
accidental zero and a real "no actor-level cap" from missing data.

Pass `--platform-grace-seconds` (Kubernetes `terminationGracePeriodSeconds`,
an ACA/ECS stop timeout, compose `stop_grace_period`, systemd
`TimeoutStopSec`) and doctor compares it against the worker's modelled
worst-case shutdown: a platform grace below the worst case gets SIGKILLed
mid-teardown, degrading every shutdown to crash reclaim (leases expire,
in-flight work re-runs); the report names the shortfall and the fix. The
worker itself cannot see the platform's number, so this is the one check
that needs the operator to supply it.

### The PostgreSQL engine findings

Second in every report, immediately after the storage mode, is what the
connected server itself says about the three things TaskQ runs on. It is
deliberately scoped to TaskQ's own tables and sessions: cluster-wide I/O and
checkpointer byte counters belong in a monitoring agent (pgmetrics, pgwatch),
where their baselines live, and they drift across PostgreSQL majors.

- **Version and capability.** The detected `server_version_num`, its
  `major.minor`, and the one capability flag `PgCapabilities` carries — whether
  this server offers unlocked `INSERT ... ON CONFLICT DO SELECT` (PostgreSQL
  19+). The line names the statements that vary on it: single and batch
  enqueue, the workflow run-key claim, and the emit-capacity stamp return an
  existing row in that one round trip on 19, and read it back with
  `ON CONFLICT DO NOTHING` + `SELECT` on 18. It also distinguishes the topology
  rule: behind a declared transaction-mode pooler (`TASKQ_PG_IS_POOLED`), the
  statement bundle uses the safe PG 18.6 floor render instead of trusting the
  pooler's startup metadata or attempting a rejected render inside a caller-owned
  transaction. Direct PG 19 connections use the one-round-trip render without an
  extra version query.
  The answer comes from the
  backend's own `probe_pg_capabilities`, asking the server over SQL only when
  doctor's direct role actually reaches a declared pooler, so it is the version
  this deployment's pools branch on, not a second opinion.
- **Hot-table health** for `jobs` and `job_events`: live and dead tuples with
  the dead ratio, in-place updates whose successor version landed on a NEW
  page (the fillfactor headroom the shipped `01.00.44_01` tuning buys), and
  the total time autovacuum has spent on the table. A finding fires when the
  new-page share passes **50 %** of in-place updates (the table lost its free
  space: check the fillfactor was not overridden, then vacuum it) or the dead
  share passes **20 %** of live + dead tuples (autovacuum is not keeping up).
  Both ratios are judged from a 500-row sample, so a statistics reset
  cannot fire them. When `job_events` is a TimescaleDB hypertable the numbers
  are summed across its chunks and the line says so — the parent relation's
  own `pg_stat_all_tables` row stays at zero, and reading it as-is would
  report the busiest table in the deployment as idle. If that aggregate cannot
  be read (the role lacks `SELECT` on `timescaledb_information`, or the
  catalog is gone under a detected extension), the report keeps the parent
  numbers and states the cause beside them rather than presenting the zeros
  as health. Restore a missing catalog, or grant the doctor role `SELECT` on the
  `timescaledb_information` views when the named cause is permissions, then re-run
  doctor to restore the aggregated line.
- **The MVCC horizon.** The oldest pinned snapshot (`max(age(backend_xmin))`
  over this database's other sessions) plus the database-level
  `age(datfrozenxid)`. A snapshot held past **half** of
  `autovacuum_freeze_max_age` is a finding (every vacuum it outlives reclaims
  nothing it can still see, and the forced anti-wraparound vacuum lands
  whenever the server decides); `age(datfrozenxid)` past **three quarters** is
  its own finding even when no single snapshot looks old. PostgreSQL 18
  reports `backend_xmin` for other sessions in the same database even to a
  role with neither `pg_monitor` nor `pg_read_all_stats` (only `state`,
  `query` and `backend_xid` are withheld), so on a restricted role a visible
  pin is reported rather than swallowed; the residual ambiguous case — other
  sessions present, no snapshot visible, no privilege to tell "nothing is
  pinned" from "not permitted" — says exactly that and falls back to the
  database age.
- **The three TaskQ-relevant server settings**, with their observed values:
  `transaction_timeout` (non-zero arms a timer on every transaction, so
  TaskQ's bounded maintenance batches cannot arm their own derived bound and
  log `batch-transaction-timeout-already-armed` — leave it `0` and let TaskQ
  derive per batch), `jit` (on, PostgreSQL compiles the claim once its
  estimated cost crosses `jit_above_cost`, the measured 45x dispatch
  regression — `ALTER ROLE <queue role> SET jit = off;`), and `io_method`
  (`io_uring` is refused by Azure Flexible Server, AWS RDS and Docker's default
  seccomp profile, while `sync` disables asynchronous I/O; TaskQ's portable
  baseline is `worker`). All three are the settings
  [ops.md's database-performance knobs](ops.md#database-performance-knobs)
  decide deliberately; the report tells you which of them this server has not
  had decided.

Every one of those reads is a SELECT on the report's own connection, and the
whole read set runs inside a bounded budget: a `command_timeout` on each
statement and a total wall-clock timeout around all of them, so a catalog read
parked behind a lock surfaces as `doctor failed: <cause>` instead of a hung
terminal.

### The operational-insight findings

Beyond stored config, doctor reads the live fleet through the
[operational-insights SQL layer](insights.md) — the same statements the
insights guide documents, run over the **24h window** (a member of that
layer's closed window set: 24h spans one full diurnal traffic cycle, the
shortest window that cannot mistake a nightly lull for a fleet to shrink,
while staying far inside the default 30-day prune retention). Four
families, each naming its data and its remedy:

- **STARVED** (queue): the queue's utilization — due depth ÷ effective
  capacity, where effective capacity is `sum(max_concurrent)` over the
  actors routed to the queue × live workers — exceeds **2x**, or the
  oldest due job's age exceeds the queue's own p95 wait by **4x** (with a
  **60s floor**). Threshold derivations: 2x means a full *second* claim
  wave of due work survives after the first drains entirely — one wave is
  a burst the dispatcher absorbs by design, two sustained waves is a
  fleet too small for its arrival rate, and the remedy's own granularity
  is one wave (one worker, or one `max_concurrent` step). "Sustained" is
  load-bearing: the utilization arm only fires when the oldest due job
  has outlived the 60s floor, because a depth snapshot younger than that
  is a burst in the act of being absorbed — an arrival-rate claim needs a
  depth that persisted past the claim-in-flight window. The 4x p95
  factor survives the burst confound because the p95 is computed over the
  *same* window the burst inflates; the 60s floor is 2x the 30s
  worker-liveness window, so a claim already in flight is never reported.
  The remedy names the only two levers that add dispatch capacity: start
  another worker serving the queue, or raise the serving actor's
  `max_concurrent`. When due work cannot be served, `utilization IS NULL`
  has two reportable shapes: no live worker on the queue is the
  stranded-jobs family's shape; a live worker behind a stored
  `max_concurrent = 0` is the deliberately-stopped drain mode, named by the
  stored-capacity line itself; neither is reported twice. A live queue
  routed only by uncapped actors also has a NULL ratio, but that means
  unbounded capacity, not starvation, and produces no such finding.
- **OVERPROVISIONED** (queue): live workers on a queue with zero due
  depth and fewer terminalisations across the whole window than workers —
  fewer than one completion per worker (the verdict
  `fetch_overprovisioning` computes). The remedy is to consolidate the
  workers serving the queue in the workgroup config — never anything
  destructive; the finding says explicitly that nothing is deleted.
- **SLOW DRAIN** (queue): the drain estimate (`fetch_drain_estimates`'s
  `eta_seconds` — due depth ÷ the window's completions per second)
  exceeds the **24h observation window itself**, with the due depth
  having persisted past the **60s persistence floor** (the imbalance
  read's oldest-due age). Derivation: the eta is a throughput
  extrapolation whose only honest input is the traffic the window
  actually carried, so the window is the longest horizon the rate has
  evidence for — and it is the operator's own "will this be done by
  tomorrow?" period; an eta beyond it means the depth exceeds everything
  the entire window completed. The persistence floor is what keeps the
  claim honest for an idle-capacity fleet, whose observed rate is
  demand-limited, not capacity-limited: a depth younger than the
  claim-in-flight window is a burst the idle workers are absorbing, and
  its "eta" is fiction (a 51-job burst against an idle 32-slot worker
  read as ~1.0 days without it). The finding states the eta and the
  confidence caveat: the estimate rests on the window's realised traffic
  (`has_traffic`), assumes the next window looks like the last one, and
  does not include the armed wave. A window with **no** traffic renders
  no estimate at all (`eta_seconds` is NULL — never zero, which would
  read as "already drained"), so no finding fires there.
- **CRON LAG** (schedule): a schedule whose fan-out outruns its
  clearance (`fetch_cron_ledger`) — either `runaway_trending` (fires >
  cleared in **both** the current and the prior window; one window is a
  burst, two consecutive is the runaway shape) or an outstanding backlog
  above **one catch-up window's slot capacity**, defined as the
  schedule's own demonstrated clearance in its best window
  (`max(cleared_window, cleared_prior)`, required positive): what the
  fleet actually cleared, not a theoretical ceiling — and never zero,
  because a schedule with no demonstrated clearance has nothing to
  compare against and its in-flight fires are honest work in flight, not
  a lag (a capacity of zero would read every first in-flight fire as an
  uncatchable backlog). The best-of-two guards the ledger's
  right-edge confound (clearance lags fires at the window's edge, so a
  burst of fresh fires does not read as uncatchable), and the backlog arm
  requires the schedule to have fired within the two-window horizon — a
  weekly cron with one long-running fire is work in flight, not a lag.
  The finding names the schedule id, actor and cron expression, sizes the
  backlog, and gives the two honest remedies: slow the cron (widen the
  interval or raise its budget), or add workers for the actor (raise its
  `max_concurrent` so more fires clear per wave).

These families read, they never write — the same read-only contract as
the stored-config families above. DST's `allof` double-fire and
budget-deferred fires are the ledger's documented confounds
([insights.md](insights.md) carries them per metric); read a CRON LAG
verdict against the schedule's `dst_strategy` before acting on it.

It issues no writing statement, so it is safe to run against production
mid-incident. It always exits 0: every condition it reports is one a worker
keeps running through, and a diagnostic that fails the shell gets wrapped
in `|| true` and then ignored. Gate CI on drift with
`taskq actor-config diff`, which exits non-zero by design.

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Clean shutdown (SIGTERM received and shutdown completed) |
| `1` | Startup failure or runtime error |
| `3` | `--until-idle`: some jobs failed during the drain |
| `4` | `--until-idle`: idle-max-runtime exceeded before drain completed |

The startup refusals the CLI recognises are caught and print a clean error message on stderr naming the option or the cause, with no traceback: `ActorConfigDriftList`, an unusable `--di-registry` / `--pg-credential-provider` / `--redis-credential-provider` reference, a DI graph failure (`MissingProvider`, `ScopeViolation`, `DependencyCycle`), and an authentication failure against the resolved DSN. Other bootstrap failures (import errors, wrong attribute type, etc.) produce a Python traceback on stderr. Both exit with code 1.

---

## `taskq job show`

Shows one job's stored row, reading `{schema}.jobs` first and falling back to `{schema}.jobs_archive`: a pruned terminal job is shown from the archive, not reported missing.

```shell
taskq job show JOB_ID
```

**Arguments:**

| Argument | Type | Description |
|---|---|---|
| `JOB_ID` | `UUID` | The job's id. A non-UUID value is rejected as a usage error before any database access. |

Prints the operator-facing fields of the stored row: id, actor, queue, status, priority, attempt, max_attempts, retry_kind, the four timestamps, the row's `tags` (the operator's grouping/filtering surface — `(none)` when the row carries none), and (only when set) `error_class`/`error_message` and `idempotency_key`. `payload`, `result` and `error_traceback` are deliberately not printed by default, keeping a terminal read from dragging arbitrarily large blobs onto the wire; `error_traceback` and `payload` are available under the opt-in flags below. A row found in `jobs_archive` is marked `archived: yes`; see [jobs-clients.md](jobs-clients.md) for the archival lifecycle.

**The lease face (live rows only).** For a non-terminal row (`pending`/`scheduled`/`running`) the command also prints the row's liveness: `locked_by_worker`, `last_heartbeat_at`, `lock_expires_at`, and the lease verdict — `lease: held (the heartbeat renews it while the holder lives)` while the lease is in the future, or, once `lock_expires_at` has passed:

```
lease: LAPSED (142s ago) — the holder is presumed DEAD: this is 'the worker
died', not 'the work is slow'. The reclaim sweep repends the row (or crashes
it past the attempt budget) within TASKQ_SWEEP_INTERVAL (default 30s) — but
only while a leader is up: a lapsed lease with no live worker stays running
until one returns. Confirm the death: taskq job events <id>
```

The distinction is the 3am question's answer: a `running` row whose lease is fresh is work in progress; a `running` row whose lease has lapsed has a dead holder. The reclaim sweep writes one `job_events` row per reclaimed job (`state_change`, `reason: lock_expired`, carrying the dead worker's id), so `taskq job events` confirms the death from the record. A terminal row prints no lease face — its lease columns are history, not liveness.

**The cache-hit receipt.** A workflow node whose result came from the cross-run step cache (the body never executed; an earlier run's result was delivered) prints the receipt the row carries at `metadata.wf_cache_hit`:

```
cache_hit: the body did NOT run — an earlier run's cached result was delivered (source: the jobs row's metadata.wf_cache_hit)
  producing run: 01a130f9-f20a-73a3-bb37-d5eac4d34b32
  address: 57fe1e0198696eeea7ecc518b27a0bd3c68fd05698267324983ca15c4befe041
  stored_at: 2026-10-12T16:36:28.241707+00:00
```

A step that succeeded without the line is a step that ran. The receipt is the audit trail's provenance face: the producing run's id is where the result actually came from. To poison-evict a bad cached result, delete the address's row (see the workflow diagnosis runbook's cache paragraph: `DELETE FROM taskq.wf_step_cache WHERE content_address = '<address>'`).

Under `retry_kind="indefinite"` the stored `max_attempts` ceiling is inert: the retry path never consults it, so the command renders it as `(indefinite)`, the same framing the admin UI uses; a bare number would advertise a budget the job is not enforcing. See [retries.md](retries.md#2-retry-kinds).

**Example output:**

```
id: 018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f
actor: send_email
queue: default
status: succeeded
priority: 0
attempt: 168
max_attempts: (indefinite)
retry_kind: indefinite
created_at: 2026-01-01 00:00:00+00:00
scheduled_at: 2026-01-01 00:00:00+00:00
started_at: 2026-01-01 00:00:01+00:00
finished_at: 2026-01-01 00:00:02+00:00
tags: run:nightly, cycle:2026-01-01T00
archived: yes
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row found in `jobs` or `jobs_archive` |
| `1` | Invalid job id (not a UUID), or no row with that id in either table |

Reads `TASKQ_PG_DSN` and `TASKQ_SCHEMA_NAME` from the environment. Every `taskq job` verb takes `--pg-credential-provider` (falling back to `TASKQ_PG_CREDENTIAL_PROVIDER`): `show`, `events`, and `cancel-where --dry-run` open one Postgres connection through that provider, while `cancel`, `retry`, and a live `cancel-where` run on a short-lived `TaskQ` client whose pool is built through it. `taskq.auth:USE_STATIC_CREDENTIALS` keeps the static DSN deliberately. See [Managed identities](managed-identities.md).

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--traceback` | flag | off | Also print the stored `error_traceback`. The default output stays blob-free; this flag is the operator asking for the traceback by name. |
| `--payload` | flag | off | Also print the stored `payload` jsonb. |

A blob the job does not carry prints as `(none)`, so an absent value is distinguishable from a flag that did nothing. Both blobs print in full and unbounded.

---

## `taskq job cancel`

Cancels one job, through the same backend mechanism the admin UI's cancel route calls.

```shell
taskq job cancel JOB_ID [--reason TEXT]
```

A `pending` or `scheduled` job moves straight to terminal `cancelled`. A `running` job gets a cooperative cancel request (`cancel_phase=1`): the worker running it stops the attempt at its next cancellation checkpoint and writes the terminal state itself, so the command prints `cooperative cancel requested` and the job's status stays `running` until that write lands. See [cancellation.md](cancellation.md).

This is a generic verb: it owns the vanilla estate only. A non-terminal workflow row — a graph node with a `step_key` under a `flow_id`, or the run's `__flow__` root — is refused with `WorkflowCancellationRequiredError`, naming the run. Nothing is written; cancel the run instead. Independent `wf_after_terminal_effect` leaf jobs and vanilla jobs whose free-form `metadata` happens to carry a `flow_id` (with no `step_key`) are ordinary matches. See [cancellation.md](cancellation.md#workflow-rows-are-cancelled-as-a-run-never-as-a-node).

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--reason` | `str` | `None` | Recorded on the job's `cancel_request` event. |

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Cancel applied (directly, or requested on a running job) |
| `1` | Invalid job id (not a UUID), no job with that id, the job is already in a terminal state, or the job is a live workflow row (`WorkflowCancellationRequiredError` — use `taskq flows cancel <flow_id>`) |

---

## `taskq job retry`

Re-pends a resting job, the same backend operation the admin UI's retry route calls.

```shell
taskq job retry JOB_ID
```

Every terminal status is a valid source: `failed`, `crashed`, `cancelled`, and also `succeeded` (a re-run after a bad deploy - the status records what the actor returned, never that its side effects were right) and `abandoned`. A `pending`, `scheduled`, or `running` job is refused: re-pending a row while an attempt is live can execute the job twice concurrently, and a job that is already queued has nothing to put back.

**A source with a redriven dead-letter episode is refused, not re-pended.** `taskq dlq redrive` already queued a clone of that job and that clone is the re-run; re-pending the source too would execute the same work twice. The refusal is the same conflict the other doors report (`TaskQ.retry_job` returns `False`, the Admin UI answers `409`), nothing is written, and the source stays terminal. `taskq dlq show <dead_letter_id>` names the episode and its clone. The clone itself is an ordinary job: if it fails, `taskq job retry <clone_id>` re-pends it. A redrive refusal that leaves the episode open does not engage this guard; the other retry rules still apply.

**A workflow row is refused, not re-pended.** A graph node (a `step_key` under a `flow_id`) or the run's `__flow__` root raises `WorkflowRetryRequiredError` naming the run and, for a `failed` node in a non-cancelled run, `taskq flows retry <run_id> <node_key>`. Other terminal node states, cancelled runs, and roots require a new run. Nothing is written — the root stays terminal and the node keeps its status and ledger row. `wf_after_terminal_effect` leaves, `loop.escalation` rows, and vanilla jobs with a coincidental `flow_id` are re-pended as usual.

The attempt counter is **not** reset: the re-pended job climbs to fresh attempt numbers, and `max_attempts` rises to at least `attempt + 1` so at least one fresh execution is possible.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Job re-pended (prints the read-back status, `pending`) |
| `1` | Invalid job id, no job with that id, the job is not in a terminal state, it left a terminal state between the pre-check and the write (a concurrent claim won the race; no rows changed), its attempt ceiling cannot rise, it already has a redriven dead-letter clone (the clone is the re-run), or it is a workflow graph node / `__flow__` root (`WorkflowRetryRequiredError` — for a failed node in a non-cancelled run use `taskq flows retry <run_id> <node_key>`; other terminal node states, cancelled runs, and roots require a new run) |

---

## `taskq job cancel-where`

Bulk-cancels the matching jobs in one set-based operation, through `JobsClient.cancel_where`'s bounded drain.

```shell
taskq job cancel-where [--queue NAME] [--status S]... [--actor NAME] [--tag T]... [--older-than DURATION] [--reason TEXT] [--dry-run]
```

Pending/scheduled matches move straight to terminal `cancelled`; running matches get `cancel_phase=1` (cooperative cancel). The write executes as bounded committed batches, so a mid-operation failure leaves partial progress rather than rolling everything back; re-running continues where it stopped (already-cancelled rows are skipped).

**Workflow rows are skipped, not cancelled.** A workflow graph node or a run's `__flow__` root that matches the filters is left untouched and never appears in the printed counts — in the dry run and the write alike. Those rows belong to their run: cancel the run with `taskq flows cancel <flow_id>` (or `POST /api/runs/<flow_id>/cancel`). Independent `wf_after_terminal_effect` leaf jobs and vanilla jobs whose free-form `metadata` happens to carry a `flow_id` (with no `step_key`) are ordinary matches. See [cancellation.md](cancellation.md#workflow-rows-are-cancelled-as-a-run-never-as-a-node).

Because of that skip, `total affected: N` is the count of vanilla rows this verb cancelled, not proof that a queue holds nothing else. Check the run side with `taskq flows list` before treating a queue as drained.

**Guardrail:** with no filter at all the command refuses to run - a filter with no predicates would cancel the entire table, and the CLI offers no `allow_empty_filter` bypass. Add at least one of `--queue`, `--status`, `--actor`, `--tag`, or `--older-than`.

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--queue` | `str` | `None` | Only jobs on this queue. |
| `--status` | `list[str]` | `[]` | Only jobs in this status. Repeatable. Valid: `pending`, `scheduled`, `running`, `succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`. |
| `--actor` | `str` | `None` | Only jobs for this actor name. |
| `--tag` | `list[str]` | `[]` | Only jobs carrying this tag. Repeatable; matches any of the given tags. |
| `--older-than` | duration | `None` | Only jobs enqueued before now minus this duration. Formats: `45` (seconds), `30m`, `2h`, `7d`, `2w`. |
| `--reason` | `str` | `None` | Recorded on every matched job's `cancel_request` event. |
| `--dry-run` | flag | off | Print the matching count and up to 5 sample ids (newest first) and write nothing. |

**Example:**

```shell
# Preview, then apply: the same predicate set, so the preview answers for the write.
taskq job cancel-where --queue email --status pending --older-than 7d --dry-run
taskq job cancel-where --queue email --status pending --older-than 7d --reason "stale backlog"
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Bulk cancel applied (or the dry run completed) |
| `1` | No filter predicate given, an unknown `--status` value, an unparseable `--older-than` duration, or the backend's empty-filter guardrail refused the write |

---

## `taskq job events`

Lists one job's `job_events` timeline: `occurred_at`, the event `kind` (`state_change`, `cancel_request`, `heartbeat_miss`, `progress`), and the `detail` jsonb rendered as one bounded line.

```shell
taskq job events JOB_ID
```

A long detail is truncated with the dropped-character count named. The job must exist in `jobs` or `jobs_archive`; a job with no events prints `no job_events rows`.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Timeline printed (possibly empty) |
| `1` | Invalid job id, or no job with that id in either table |

---

## `taskq dlq`

The operator verb for the formal dead-letter queue. Every transition into terminal `failed` or
`crashed` opens an episode in `{schema}.dead_letter_entries` (a workflow run's `__flow__` root
excepted; its failure is the run's own). The episode stores a *reference* to the source job (its
id and attempt, actor, queue, error class, owner kind, and the structural `dlq_reason`), never a
copy of the payload. The source's stored error text is read through `taskq dlq show`, which falls
back to `jobs_archive`. See
[ops.md §6](ops.md#6-classifying-failures-terminal-retryable-transient) for the reason ladder, and
[jobs-clients.md: Dead letters](jobs-clients.md#dead-letters) for the same operations on
`JobsClient` and `TaskQ`.

Every `dlq` verb takes `--pg-credential-provider` (falling back to `TASKQ_PG_CREDENTIAL_PROVIDER`) and opens its short-lived `TaskQ` client through that provider, so a passwordless managed-identity or Vault deployment can inspect, redrive, and discard dead letters; `taskq.auth:USE_STATIC_CREDENTIALS` keeps the static DSN deliberately. See [Managed identities](managed-identities.md).

Every command takes `--json`, and `list` plus the bulk forms of `redrive` and `discard` share the
filter flags below. Two rules hold across the group:

- **Everything is validated before the first round trip.** Closed-set values go through the
  domain parsers, cursors and UUIDs are decoded up front, and `--limit` is bounded, so a mistyped
  command costs a usage error rather than a connection, a lock, or a mutation.
- **A refusal is a failure.** A redrive outcome that neither completed nor previewed a redrive, or
  a named discard id that was not closed, exits `1` with the reason on stderr, so no script can
  read a refusal as success. A bulk filter that matched nothing is an answer rather than a refusal: it
  prints `no open dead letters match` in text mode and exits `0` (`--json` returns an empty result
  document).

**Shared filter flags** (`list`, and the bulk forms of `redrive` and `discard`):

| Option | Description |
|---|---|
| `--actor NAME` | Only episodes for this actor. |
| `--queue NAME` | Only episodes whose source ran on this queue. |
| `--error-class CLASS` | Only episodes whose source failed with this error class. |
| `--reason REASON` | Only episodes with this `dlq_reason` (`poison`, `deadline_exceeded`, `crashed`, `non_retryable`, `retries_exhausted`, `failed`). |
| `--owner-kind KIND` | Only episodes owned by `vanilla` or `workflow_node`. |

A filter is a target only when it carries at least one of these predicates; `--limit` and
`--dry-run` narrow *what happens*, not *what is selected*.

### `taskq dlq list`

Lists open dead-letter episodes, newest first.

```shell
taskq dlq list [--actor NAME] [--queue NAME] [--error-class CLASS] [--reason REASON]
               [--owner-kind KIND] [--limit N] [--cursor TOKEN] [--json]
```

One line per episode: dead-letter id, `dlq_reason`, owner kind, `actor/queue`, error class, state,
and the entry timestamp. `--limit` is the page size (`1`-`1000`, default `50`); a deeper backlog is
traversed with the `--cursor` token the previous page printed in its `next page:` hint, which
repeats the page's own filters because a cursor is only meaningful against the filter set that
produced it. A page that matches nothing prints `no open dead letters match`. Closed episodes are
not listed: read one through `show`.

**`--json`** prints one document on stdout:

```json
{
  "entries": [
    {"dead_letter_id": "...", "source_job_id": "...", "source_attempt": 3,
     "source_finished_at": "...", "actor": "send_email", "queue": "default",
     "error_class": "MaxAttemptsExceeded", "original_status": "failed",
     "dlq_reason": "retries_exhausted", "owner_kind": "vanilla", "flow_id": null,
     "step_key": null, "has_batch_id": false, "entered_at": "...", "state": "open",
     "request_id": null, "redriven_job_id": null, "closed_at": null, "closed_by": null,
     "close_reason": null}
  ],
  "next_cursor": null
}
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Page printed (possibly empty), in text or `--json` |
| `1` | An invalid `--reason` / `--owner-kind` value, an unparseable `--cursor`, or a `--limit` outside `1`-`1000` |

### `taskq dlq show`

Shows one episode — open or closed — and the source job's stored facts.

```shell
taskq dlq show DEAD_LETTER_ID [--json]
```

Prints the episode's id, state, reason, owner kind, actor and queue, error class, original status,
source job id/attempt/finished-at, entry timestamp, whether the source was a batch member, the
workflow identifiers (plus the exact `taskq flows retry <flow_id> <step_key>` command when the row
is workflow-owned), the redrive request id, and — for a closed episode — its `redriven_job_id`,
`closed_at`, `closed_by`, and `close_reason`.

The source row is read from `jobs` with `jobs_archive` as the fallback; a row found in the archive
is marked `archived`. When the source has been purged from **both** tiers the command prints
`source: unavailable (source_unavailable — purged from both jobs and jobs_archive)` and the rest
of the episode. Only an episode that does not exist at all is an error.

**`--json`** prints `{"entry": {...}, "source": {...} | null}`: the episode as in `list`, and
the source summary (`job_id`, `archived`, `actor`, `queue`, `status`, `attempt`, `max_attempts`,
`retry_kind`, `error_class`, `error_message`, `finished_at`) or `null` when the source is gone.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Episode found (the source may be unavailable: that is a state, not an error) |
| `1` | The id is not a UUID, or no episode with that id exists |

### `taskq dlq redrive`

Queues a fresh clone of the source job, for one episode or a bounded filtered set.

```shell
taskq dlq redrive [DEAD_LETTER_ID] [--actor NAME] [--queue NAME] [--error-class CLASS]
                  [--reason REASON] [--owner-kind KIND] [--all] [--limit N]
                  [--max-attempts N] [--time-budget DURATION] [--request-id UUID]
                  [--dry-run] [--json]
```

The clone is a new job (`pending`, attempt `0`, a new id) carrying the source's payload, tags and
retry settings; the source row stays terminal **and becomes unretryable**: while its episode is
`redriven`, `taskq job retry <source_id>`, the Admin UI's retry button and `TaskQ.retry_job` all
refuse the source, because the clone is the re-run and two pending copies would execute the same
work twice. The clone is an ordinary job, so if it fails its own episode is opened and retrying it
is normal. `--max-attempts` sets the clone's ceiling (default:
the actor's stored `actor_config.max_attempts`, else the source's), and `--time-budget` gives it a
new `schedule_to_close` (formats: `45`, `30m`, `2h`, `7d`). Without `--time-budget` the source's
deadline is kept — unless it has already elapsed, in which case the clone gets none. Episode-owned
metadata (a `batch_id`, workflow deferral marks, a previous `cancel_phase`) is stripped from the
clone; its metadata records `redriven_from_job_id` and `dead_letter_id` instead, and its
`idempotency_key` is cleared, so a redrive is never suppressed by a dedupe hit. The clone is
assignment-routed — dispatched by the actor's *current* queue rather than the source's queue label
— and the redrive wakes that queue, so a source that ran on a queue the actor has since left is
still picked up.

**Exactly one target, never a mixture.** Supply either one `DEAD_LETTER_ID` or a bulk target (at
least one filter, or `--all`). `--all` is a confirmation, not a filter: on its own it names every
open entry, and beside filters it only satisfies the "name a target" rule — the filters still
narrow. Supplying an id alongside any bulk flag (`--actor`, `--queue`, `--error-class`, `--reason`,
`--owner-kind`, `--all`, `--limit`, `--dry-run`) is refused naming the offending flags, and so is a
bare invocation with no target at all. `--limit` bounds a bulk run (`1`-`1000`, default `100`);
entries it does not reach stay open for the next run.

`--request-id` is the caller's idempotency token for a **single** redrive: replaying it against an
episode it already redrove returns `already_redriven` with the recorded clone id instead of a
second clone. On a bulk run it is recorded on each entry as audit provenance, not a replay token
(one id cannot say which entries an earlier filtered run covered; a re-run needs none because
redriven entries have left the open set).

**Refusals are outcomes, not exceptions.** Every examined entry reports one status, and any status
other than a completed (or previewed) redrive exits `1`:

| Status | Meaning | Next verb |
|---|---|---|
| `redriven` | A fresh clone was queued (`redriven_job_id` names it). | — |
| `already_redriven` | A redrive carrying this same `--request-id` already happened; the recorded clone id is returned instead of a second clone. | — |
| `would_redrive` | `--dry-run` preview: nothing was written. | — |
| `not_found` | No episode with that id. | `taskq dlq list` |
| `not_open` | The episode is already closed: redriven (by another request or with no request id), discarded, or reopened by a source retry. | `taskq dlq show <id>` |
| `source_unavailable` | The source is gone from `jobs` and `jobs_archive`; there is nothing to clone. | `taskq dlq discard <id> --reason-text ...` |
| `skipped_workflow_owned` | A workflow node: its run owns the retry, so the redrive refuses instead of cloning a node. The output names the exact workflow retry command. | `taskq flows retry <flow_id> <step_key>` |
| `skipped_batch_member` | A batch member: the batch owner retries members together. | Re-enqueue or retry the batch |
| `skipped_deadline_required` | The source retries `indefinite` and its deadline has already elapsed, so the clone needs a new budget. | `taskq dlq redrive <id> --time-budget 30m` |
| `skipped_singleton_active` | An active singleton of the same actor blocks the clone. | Wait for it, then redrive |

A bulk run that redrove some entries and refused others prints both counts and still exits `1`,
and one stderr line names every refusal count and each workflow retry command at the end.

**`--json`** prints `{"dry_run": false, "outcomes": [...]}` — one outcome document per examined
entry (`dead_letter_id`, `status`, `redriven_job_id`, `flow_id`, `step_key`, plus a derived
`retry_command`) — so single and bulk runs share one shape.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Every examined entry was `redriven` / `already_redriven`, or a `--dry-run` previewed `would_redrive` |
| `1` | Any blocking outcome (`not_found`, `not_open`, `source_unavailable`, `skipped_*`), missing or mixed target, invalid UUID / closed-set value / limit / duration, or an unenqueuable `--max-attempts` |

### `taskq dlq discard`

Closes episodes **without** redriving them: the escape hatch for work that can never be re-run (the
source was purged, the data is poison, the work is obsolete).

```shell
taskq dlq discard [DEAD_LETTER_ID ...] [--actor NAME] [--queue NAME] [--error-class CLASS]
                  [--reason REASON] [--owner-kind KIND] [--all] --reason-text TEXT [--limit N]
                  [--dry-run] [--json]
```

`--reason-text` is required and must not be blank after trimming: it is recorded on every closed
entry as `close_reason` (with `closed_by` carrying the operator principal) and an unattributable
closure is refused. The target is one or more ids, or a bulk filter / `--all`; mixing ids with
bulk flags is refused, as is a bare invocation, and `--dry-run` is accepted with either form.
Discarding by explicit ids bounds the run by the number of ids given, so every named episode is
closed in one call; a named id that was not closed (it does not exist, or was already closed) is
reported and the command exits `1`. A filtered run closes up to `--limit` newest matching open
episodes (`1`-`1000`, default `100`) and, in text mode, prints `no open dead letters match` when
nothing matched.

The source job is untouched by a discard — only the episode closes — so a discard is not a
cancellation and never re-runs anything.

**Text output:** `discarded: N` followed by one indented id per line; with `--dry-run`,
`dry run (nothing written): N entry(s) would be discarded`.

**`--json`** prints `{"dry_run": false, "dead_letter_ids": ["..."]}` — including the ids a
discard did close before reporting a missing one, so a parser never sees an empty document for a
partially applied run.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Every targeted episode was discarded (or the dry run completed) |
| `1` | Missing/blank `--reason-text`, no target or a mixed one, an invalid UUID / closed-set value / limit, or a named id that was not closed |

---

## `taskq queues`

Read the stored `queues` rows and tune the settings they hold: the dispatch ordering mode, the fleet-wide leased-slot concurrency cap, the per-partition (per-tenant) budget, and the pause state. Queues are implicit - enqueueing onto a name creates the work without creating a row - and a queue with no row runs on the defaults: `strict_fifo` ordering (so `fairness_key` has no effect), no concurrency cap, no per-partition budget, and not paused. See [workers.md: Queue dispatch modes](workers.md#queue-dispatch-modes) for the modes, [rate-limiting.md: Queue-level concurrency cap](rate-limiting.md#queue-level-concurrency-cap) for the cap's mechanics, [rate-limiting.md: Per-partition concurrency budget](rate-limiting.md#per-partition-concurrency-budget) for the per-tenant budget, and [ops.md: Pausing a queue](ops.md#pausing-a-queue) for the pause contract.

Every `queues` verb takes `--pg-credential-provider` (falling back to `TASKQ_PG_CREDENTIAL_PROVIDER`) and opens its one-shot Postgres connection through that provider, so a passwordless managed-identity or Vault deployment can read and retune the queue rows; `taskq.auth:USE_STATIC_CREDENTIALS` keeps the static DSN deliberately. See [Managed identities](managed-identities.md).

### `taskq queues depth`

Per-queue depth from one grouped pass over `{schema}.jobs`: pending/scheduled/running/failed counts plus the age of the oldest pending job.

```shell
taskq queues depth
```

```
queue   pending  scheduled  running  failed  oldest_pending
email         4          0        2       0           3m12s
default       0          0        1       9               -
```

The oldest-pending age is computed server-side (`clock_timestamp()`), never by subtracting the CLI process's clock from a database timestamp. `failed` is included alongside the live statuses because the command runs once on demand; a `-` oldest-pending age means the queue has no pending rows. Queues are ordered newest activity first. Read-only, like `queues list` and `queues get`.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Depth table printed (or `no jobs ... nothing to report` on an empty table) |

### `taskq queues list`

Lists every configured `queues` row, ordered by name:

```shell
taskq queues list
```

```
default  mode=strict_fifo  max_concurrent=unlimited  max_concurrent_per_key=unlimited  state=running
email  mode=round_robin  max_concurrent=8  max_concurrent_per_key=4  state=paused_since=2026-01-02T03:04:05+00:00
```

Queues absent from this list are not missing - queues are implicit and are created by enqueueing onto them. An absent queue runs on the defaults: `strict_fifo` ordering (so `fairness_key` has no effect), no concurrency cap, no per-partition budget, and not paused. An empty table prints `no configured queues (all queues run on defaults: mode=strict_fifo, max_concurrent=unlimited, max_concurrent_per_key=unlimited, not paused)`.

### `taskq queues get`

Shows one queue's stored row:

```shell
taskq queues get email
```

```
email  mode=round_robin  max_concurrent=8  max_concurrent_per_key=4  state=running
```

A queue with no stored row is not an error: the command prints the same runs-on-defaults explanation an absent list row implies - including that `fairness_key` has NO effect on a `strict_fifo` queue - and exits 0.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row printed, or the runs-on-defaults message for a queue with no row |

### `taskq queues set-mode`

Sets a queue's dispatch ordering mode, creating the row if needed:

```shell
taskq queues set-mode email round_robin
```

The mode is a positional argument, `strict_fifo` or `round_robin`. `round_robin` is what makes `fairness_key` do anything: on the default `strict_fifo` the key is accepted, stored, and ignored. The write is an UPSERT and takes effect on the next dispatch cycle - no worker restart.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row written and printed |
| `1` | Mode is not one of `strict_fifo`, `round_robin` (the accepted modes are in `--help`), or the queue name is not a valid queue name |

### `taskq queues set-max-concurrent`

Sets or clears a queue's fleet-wide leased-slot concurrency cap:

```shell
taskq queues set-max-concurrent email --max-concurrent 8
taskq queues set-max-concurrent email --clear
```

Exactly one of `--max-concurrent` and `--clear` is required; passing both or neither is refused with exit code 1.

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--max-concurrent` | `int` | `None` | New per-queue leased-slot cap. Must be between `1` and `10000` (the practical leased-slot ceiling — every cap materialises one slot row per unit; an out-of-range value is rejected by the option parser as a usage error). |
| `--clear` | flag | off | Remove the cap (unlimited): writes NULL. |

There is no 0 state: NULL (via `--clear`) is uncapped, and an emergency drain to 0 belongs to `actor-config set --max-concurrent 0`, which is per-actor. The write is live: it commits the `queues` row and the queue's slot bucket in one transaction, and the queue-control notification it fires makes every worker serving the queue re-read the cap. A shrink or clear also marks the surplus slots `draining`, so a worker that has not refreshed yet still cannot serve them - the slot rows are the authority, not the in-memory value. A worker that misses the notification converges on the bounded fallback poll (`TASKQ_QUEUE_CAP_REFRESH_INTERVAL`, default 30 s). See [rate-limiting.md: Queue-level concurrency cap](rate-limiting.md#queue-level-concurrency-cap) for the mechanism.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row written and printed |
| `1` | Both `--max-concurrent` and `--clear` given, neither given, or the queue name is not a valid queue name |
| `2` | `--max-concurrent` outside `1..10000` (option range check, before any database access) |

### `taskq queues set-max-concurrent-per-key`

Sets or clears a round-robin queue's per-partition (per fairness key)
concurrency budget:

```shell
taskq queues set-max-concurrent-per-key email --max-concurrent-per-key 4
taskq queues set-max-concurrent-per-key email --clear
```

Exactly one of `--max-concurrent-per-key` and `--clear` is required; passing
both or neither is refused with exit code 1. The budget bounds how many leased
slots **one** fairness-key partition of the queue may hold at once, fleet-wide.
It is not the queue's own cap, which `set-max-concurrent` owns: a partition
budget at or above the queue cap never binds.

Partitions are materialised lazily, so this command writes no slot rows and
touches no tenant's bucket. A shrink is picked up by the worker's live
queue-config refresh and reconciled on the next admission to that partition,
where surplus slots are marked `draining` and deleted as their holders release.
A clear immediately removes the partition policy on refresh so the next claim
holds no partition slot; existing slot rows are not synchronously marked
`draining` and instead go idle for lazy reclamation by worker eviction and the
maintenance leader's idle-keyed sweep (and re-materialise cleanly if a budget
is later restored). Only a queue
that already has a `queues` row in `round_robin` mode can carry a budget:
setting one on an absent queue, or on a `strict_fifo` queue, fails with the fix
in the message. Clearing a queue that has no row at all is an idempotent no-op.
Switching a queue back to `strict_fifo` while it still carries a budget is
refused; clear the budget first.

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--max-concurrent-per-key` | `int` | `None` | New per-partition leased-slot budget. Must be between `1` and `10000` (the same practical leased-slot ceiling the queue cap uses; an out-of-range value is rejected by the option parser as a usage error). |
| `--clear` | flag | off | Remove the budget (unlimited per key): writes NULL. |

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row written and printed, or `--clear` called on a queue with no stored row (idempotent no-op; prints the default queue view) |
| `1` | Both options given, neither given, the queue name is not a valid queue name, or `--max-concurrent-per-key` targets a queue with no stored row or a queue not in `round_robin` mode |
| `2` | `--max-concurrent-per-key` outside `1..10000` (option range check, before any database access) |

### `taskq queues partitions`

Lists the partitions of a round-robin queue that are holding slots right now:

```shell
taskq queues partitions email --limit 2
```

```
partition     held  in_cap  max_per_key
4f9c1a2b3c4d     3       3  4
8e7f6a5b4c3d     1       1  4

next page: taskq queues partitions email --limit 2 --after taskq:global:partition:email:8e7f6a5b4c3d9012e345f6789012a345b678c901d234e567f890123456789abc
```

One row per fairness-key partition with live worker-held leases: the digest its
log lines carry (so a `queue-partition-denied` or reconcile line can be traced
to it), every live slot it holds, the live slots below the current budget
(`in_cap`, the occupancy the claim damper charges), and the queue's stored
budget (`-` means the queue carries none, so the partition is bounded only by
the queue's own cap). Only partitions holding work appear; an idle partition's
bucket is reclaimed and has nothing to report. The raw fairness key never
appears here; the continuation cursor contains only its digest.

The read is bounded per page and keyset-paginated over complete partitions, so a
partition is never split across pages and its count is always whole. `--after`
takes the cursor the previous page printed.

**Options:**

| Option | Type | Default | Description |
|---|---|---|---|
| `--limit` | `int` | `50` | Partitions to print per page, `1..200`. |
| `--after` | `str` | `None` | Resume at the page boundary a previous run printed. |

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Page printed (or the no-partitions-holding message) |
| `1` | `--after` is not one of the queue's partition cursors |
| `2` | `--limit` outside `1..200` (option range check, before any database access) |

### `taskq queues pause`

Pauses a queue: new claims stop, running jobs finish, schedules keep producing onto it (so the
backlog keeps growing until you resume). Creates the row if the queue has none.

```shell
taskq queues pause email
```

The write is an UPSERT, and the effect is live on every worker's next dispatch round - no
restart. A repeated pause keeps the original pause instant, so the reported state never resets
under a controller that re-asserts the hold. Resuming wakes every worker subscribed to the queue
as the row commits.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row written, printed with `state=paused_since=<instant>` |
| `1` | The queue name is not a valid queue name |

### `taskq queues resume`

Resumes a paused queue. Listening workers wake as the resume commits; a worker
that misses the notification picks it up when the 30-second queue-state cache
TTL expires.

```shell
taskq queues resume email
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Row written, printed with `state=running` |
| `1` | The queue name is not a valid queue name |

---

## `taskq insights`

Renders the [`taskq.insights`](insights.md) SQL layer as operator tables: how long work waited, whether the fleet is imbalanced, how long a queue needs to drain, and whether a cron schedule is fanning out faster than it clears. The command is the terminal surface for that module — it writes no SQL of its own, every row comes from the module's statements (over BOTH retention tiers, live `jobs` + `jobs_archive`).

Read-only like `taskq doctor`: SELECT-only statements, exit 0 whether or not there is anything to report. Safe to run against production mid-incident.

Every `insights` verb takes `--pg-credential-provider` (falling back to `TASKQ_PG_CREDENTIAL_PROVIDER`) and opens its one-shot Postgres connection through that provider; `taskq.auth:USE_STATIC_CREDENTIALS` keeps the static DSN deliberately. See [Managed identities](managed-identities.md).

```shell
taskq insights [wait|balance|drain|cron|all]   # default: all
```

Options: `--window` selects the trailing window for the windowed reads (wait, drain, cron); one of `1h`, `6h`, `24h`, `7d` (the module's `INSIGHTS_WINDOWS`). On hypertables a window older than the archive retention answers over the surviving chunks — the retention floor is the analytics floor. `--actor` is a wait-only grouping switch (see below). `--queue` keeps only that queue's rows on wait, balance, and drain; it is refused on cron, whose ledger is per schedule and has no queue dimension.

### `taskq insights wait`

Per queue, how long terminalised attempts waited before their claim. Wait per attempt is `started_at - scheduled_at` (the dispatch claim latency); the rows are SEGMENTED clean vs deferred:

```
queue   segment  count    p50    p95   max
email     clean      4  1m15s  1m55s  2m0s
email  deferred      1   5.0s   5.0s  5.0s
```

* `count` — terminalised attempts in the window.
* `p50` / `p95` / `max` — the wait distribution's percentiles.
* `segment`: `clean` = first-delivery attempts (`snooze_count = 0` and `rate_limit_blocked_count = 0`), the subset a queue-latency SLO is written against. `deferred` = rows carrying a deferral counter: an actor's own `Snooze`, or a rate-limit / reservation denial. Both segments measure only the final due-to-claim leg, so deferred time is excluded from either percentile. Actor and rate-limit reschedules stay out of the clean percentiles. An operator snooze moves `scheduled_at` the same way but leaves `snooze_count` untouched, so such a row stays `clean` with its deferred time still excluded; `started_at - created_at` is NEVER wait, because it would fold every deferral into the queue's latency.

`--actor ACTOR` switches the statement to the module's per-(actor, queue) grouping and keeps one actor's rows — the plain per-queue read folds every actor's attempts together.

### `taskq insights balance`

Per queue, is the fleet imbalanced:

```
queue  depth  live  effective_capacity  utilization  oldest_due               flag
email    122     1                   4        30.50       15m2s  !! over threshold
idle       1     0                   0            -       10m2s     !! no capacity
```

* `depth` — pending rows due now (`scheduled_at <= now`): the work a worker could claim this instant.
* `live` — workers subscribed to the queue and heartbeating in the last 30s.
* `effective_capacity` — the routed actors' summed `max_concurrent` x live workers: the queue's in-flight ceiling under the current fleet.
* `utilization` — depth ÷ effective capacity; `-` renders the NULL case.
* `oldest_due` — age of the oldest due job: a large depth with a tiny age is a burst, a small depth with a large age is a strand.
* `flag`: the fault markers of the shared verdict vocabulary the `/insights` page and the fleet console render as badges, so the surfaces cannot disagree about one queue. Active markers render in triage order (joined by `, ` when more than one fires): `!! promotion stalled` when due `scheduled` rows have waited more than 300s without promotion; `!! no capacity` when due work exists and nothing can serve it (no live worker subscribed, no actor routed to the queue, or every routed actor capped at `0`: the starvation shape); `!! over threshold` when utilization > 1 (more due work than one wave of capacity can absorb). Two readings carry no flag: a paused queue, because pausing is intentional operator state and its climbing depth (and suppressed promotion) is expected, and a queue with a live worker routed only by uncapped actors (`utilization` renders `-`), because those actors are unbounded rather than starving. An uncapped actor with no live worker still earns `!! no capacity` when due work exists.

### `taskq insights drain`

Per queue, seconds-to-drain: due depth ÷ completions per second over the window.

```
queue  depth                   eta
email    122                  1d0h
idle       1  no traffic in window
```

The eta is a THROUGHPUT extrapolation, not a promise: it assumes the next window looks like the last one, that the queue's workers stay up, and that nothing enqueues behind the current depth. The `has_traffic` caveat is rendered honestly: a queue whose window carried no completions has NO estimate — its eta renders `no traffic in window`, never `0`, which would read as "already drained". Widen `--window` (up to the archive retention floor) before trusting anything else.

### `taskq insights cron`

Per schedule, the fan-out ledger:

```
schedule   actor       cron  fires  cleared  outstanding  verdict
ce6f7920  ticker  * * * * *      3        1            2       ok
```

* `schedule` — the schedule id, shortened to 8 characters.
* `fires` / `cleared` — jobs the schedule enqueued in the window (provenance `metadata cron_schedule_id`) and how many of those are terminalised. Clearance lags fires at the window's right edge by construction; the ratio is a trend, not an instant.
* `outstanding` — the schedule's non-terminal backlog right now, windowless (future-armed fires included, by design).
* `verdict` — `!! runaway trending` when fires > cleared in BOTH the current and the prior equal window (two consecutive windows is the runaway shape; one is a burst), `ok` otherwise.

Two confounds the verdict's reader must hold: a DST `allof` schedule legitimately doubles a fire in the overlap hour (read the verdict against the schedule's `dst_strategy`), and a budget-deferred fire enqueues NO row, so a deferral reads as zero fires here — its record is the `taskq.cron.budget_deferrals` counter, not this ledger.

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Tables printed (or a named nothing-to-report line per empty surface) |
| `1` | Unknown surface, invalid `--window`, `--actor` outside wait, `--queue` on cron, or an invalid schema name |

---

## `taskq health live`

Probes the worker's liveness endpoint.

```shell
taskq health live
```

Connects to the Unix socket at `TASKQ_HEALTH_SOCKET_PATH` and issues `GET /live`. There is no path auto-discovery: an unconfigured worker binds the per-process default `/tmp/taskq_health_<pid>.sock` (logged at boot as `health-server-started`'s `socket_path`), so set `TASKQ_HEALTH_SOCKET_PATH` to probe it — the static fallback `/tmp/taskq_health.sock` applies only when the variable IS set, and a probe with no socket at the resolved path exits 1 with `health socket unreachable` (plus a hint naming the per-process default). The health server schedules a `loop.call_later(0.01, ...)` callback and waits up to 1.0s for it to fire, confirming the event loop is responsive.

The Unix socket is not reachable via Kubernetes `httpGet` probes. Use an `exec` probe:

```yaml
livenessProbe:
  exec:
    command: ["taskq", "health", "live"]
  initialDelaySeconds: 5
  periodSeconds: 10
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | HTTP 2xx: event loop is responsive (`{"status":"ok"}`) |
| `1` | HTTP 5xx: event loop unresponsive or timeout exceeded |
| `1` | Socket unreachable (worker not running or wrong socket path) |

**Example:**

```shell
taskq health live && echo "worker is alive"
```

---

## `taskq health ready`

Probes the worker's readiness endpoint.

```shell
taskq health ready
```

Connects to the Unix socket and issues `GET /ready`. The health server checks:

1. `shutdown_phase == NONE` (worker is not draining or shutting down)
2. PG ping succeeds within `TASKQ_HEALTH_PG_PING_TIMEOUT` (default 0.2s)
3. when the worker runs a per-slot transaction pool, that pool is pinged too (overlapping probes share a single ping)

All conditions must pass for the response to be `200`. During any shutdown phase, the response is `503` regardless of the PG ping result.

**Response body (200):**

```json
{
  "ready": true,
  "redis_configured": false,
  "active_jobs": 4,
  "is_leader": false,
  "shutdown_phase": null
}
```

**Response body (503):**

```json
{
  "ready": false,
  "redis_configured": false,
  "active_jobs": 2,
  "is_leader": false,
  "shutdown_phase": 1
}
```

`shutdown_phase` is `null` when `NONE`; otherwise the integer value (1=DRAINING, 2=CANCELLING, 3=FORCING, 4=RELEASING).

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | HTTP 200: worker is ready |
| `1` | HTTP 503, not ready (shutting down or PG ping failed) |
| `1` | Socket unreachable |

**Example (Kubernetes readiness probe via exec):**

```yaml
readinessProbe:
  exec:
    command: ["taskq", "health", "ready"]
  initialDelaySeconds: 5
  periodSeconds: 10
```

---

## `taskq health metrics`

Fetches the worker's Prometheus-format metrics.

```shell
taskq health metrics
```

Connects to the Unix socket and issues `GET /metrics`. Always returns `200`. Prints the response body to stdout.

**Example output:**

```
# HELP taskq_active_jobs Currently in-flight jobs on this worker.
# TYPE taskq_active_jobs gauge
taskq_active_jobs 3
# HELP taskq_is_leader 1 if this worker holds the maintenance leader lock.
# TYPE taskq_is_leader gauge
taskq_is_leader 0
# HELP taskq_shutdown_phase Current shutdown phase enum value (0=NONE).
# TYPE taskq_shutdown_phase gauge
taskq_shutdown_phase 0
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | HTTP 200: metrics returned |
| `1` | Socket unreachable or request timed out |

---

## `taskq ui serve`

Starts the admin UI server (FastAPI + uvicorn).

```shell
taskq ui serve [OPTIONS]
```

**Options:**

| Option | Type | Env var fallback | Default | Description |
|---|---|---|---|---|
| `--pg-dsn` | `str` | `TASKQ_PG_DSN_DIRECT` / `TASKQ_PG_DSN` | `postgresql://taskq:taskq@localhost:5432/taskq` | Postgres DSN for the admin UI pool (overrides `TASKQ_PG_DSN`, `TASKQ_PG_DSN_DIRECT`, and `TASKQ_PG_DSN_POOLED`) |
| `--schema` | `str` | `TASKQ_SCHEMA_NAME` | `taskq` | Postgres schema |
| `--redis-url` | `str` | `TASKQ_REDIS_URL` | `None` | Redis URL for real-time SSE progress |
| `--host` | `str` | `TASKQ_ADMIN_HOST` | `0.0.0.0` | Bind address |
| `--port` | `int` | `TASKQ_ADMIN_PORT` | `8080` | Bind port |
| `--migrate` | `bool` | `TASKQ_MIGRATE_ON_START` | `false` | Apply pending `pre`-phase migrations only before starting (leaves `post`-phase migrations behind an explicit `taskq migrate up` / `taskq migrate up --phase post`, so `SchemaStatus.is_ready` can pass while `SchemaStatus.is_current` stays `False` until `post` converges). Aborts startup if migrations fail. |
| `--pg-credential-provider` | `str` | `None` | `TASKQ_PG_CREDENTIAL_PROVIDER` | `module:attr` reference to a `PgCredentialProvider` for the admin UI's Postgres pool. `taskq.auth:USE_STATIC_CREDENTIALS` selects the static DSN deliberately. See [Managed identities](managed-identities.md). |
| `--redis-credential-provider` | `str` | `None` | `TASKQ_REDIS_CREDENTIAL_PROVIDER` | `module:attr` reference to a `RedisCredentialProvider`. Requires `TASKQ_REDIS_URL` unless the ref resolves to `taskq.auth:USE_STATIC_CREDENTIALS`, directly or from a factory. |

**Relevant environment variables:**

| Variable | Default | Description |
|---|---|---|
| `TASKQ_ADMIN_MAX_SSE_CONNECTIONS` | `50` | Maximum concurrent SSE connections the admin UI will serve. Controls the connection-limit semaphore. |

All options fall back to the corresponding `TASKQ_*` environment variable when not supplied on the command line. The admin UI requires the `fastapi` optional dependency group:

```shell
uv add "taskq-py[fastapi]"
```

The server creates a small asyncpg pool (`min_size=1` on static DSNs or `0` on provider-backed pools by default, `max_size=UI_POOL_MAX` — 4 connections, from `taskq.constants` and re-exported by `taskq.cli` and `taskq.web.admin` for connection-budget tooling) and optionally a Redis client. The admin router is mounted at `/admin`. See [admin-ui.md](admin-ui.md) for the full UI reference.

**Example:**

```shell
taskq ui serve --port 8001
```

```shell
TASKQ_ADMIN_PORT=8001 taskq ui serve
```

The process blocks until killed. There is no graceful-shutdown option; use a process manager or container lifecycle hook.

The standalone server builds its own mutation Backend and serves the backend-mediated admin
mutations (job cancel, job retry, operator snooze, bulk cancel, schedule run-now, and dead-letter
redrive/discard) whenever `TASKQ_ADMIN_ACTIONS_ENABLED=true` is set, and mounts none when it
is not (the default), so those routes answer the actions-disabled `403`. Dead-letter redrive
additionally requires `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE=true`, and bulk cancel requires
`TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL=true`. The Backend resolves
the live admin pool per checkout, so a credential rotation (`SIGHUP` or
`TASKQ_RELOAD_INTERVAL`) is followed without a restart. Run-now from this process carries the
stored `actor_config` row alone, because the command loads no actor registry (see
[admin-ui.md](admin-ui.md)).

---

## `taskq workgroup validate`

Validates a workgroup TOML configuration file without starting any workers.

```shell
taskq workgroup validate CONFIG
```

**Arguments:**

| Argument | Type | Description |
|---|---|---|
| `CONFIG` | `PATH` | Path to the workgroup TOML configuration file. |

Prints a summary of each worker's configuration. Exits 1 if the config is missing, malformed, contains invalid values (e.g. negative poll interval, misconfigured health check thresholds), or names an `actors` reference that cannot be resolved: an unimportable module, a module that raises on import, or a missing attribute.

Unknown keys in the TOML (a typo'd `check_intervl`, an unrecognized top-level table) are a **warning on stderr, never a failure**: the same entries `workgroup start` logs at load time are printed here, one `warning: unknown config key(s) in <section>: ...` line per affected table naming the worker when the typo is in a `[[workers]]` entry. Unknown keys are ignored, so a config written for a newer TaskQ still validates; stderr is empty when the config names nothing unknown.

Validation **imports the `actors` module**, so it must run where the application is importable: the same interpreter and `PYTHONPATH` the workgroup would start under. Resolving the reference here is what makes the check worth having: every child imports it the moment it is spawned, so an unresolvable reference crashes each one at import and the supervisor sees only a run of child exits, restarting them on backoff until the burst budget is spent. A CI or lint invocation that runs without the application on `sys.path` will report a valid config as invalid; run it from the deployment image instead.

Resolving the reference is also what lets validate warn about an actor whose queue no `[[workers]]` entry consumes. That is a warning, never an exit-1 condition: another workgroup or deployment may consume the queue, and no single supervisor can know the whole fleet.

#### DI registry checks

Validate also resolves each worker's effective DI registry: the worker's own `di_registry` (inherited from `[defaults]` when unset, see [workgroups.md](workgroups.md#di-registry-for-the-workers)) or, when no TOML key names one, the ambient `TASKQ_DI_REGISTRY` this process's environment and `.env` cascade would pass on to the child. For every worker with an effective reference, validate runs the same startup resolution `taskq worker --di-registry` performs and then the child's DI graph check — missing providers, scope violations, dependency cycles, and Redis-backed rate limits with no Redis configured — without starting a worker. The validator does not register providers into, seal, or otherwise mutate the resolved registry.

Unlike the syntax-only check `workgroup start` runs on the same keys, the DI check invokes application code: the `module:attr` ref (an instance or a synchronous zero-arg factory) is imported and called here, so run validate where the application is importable. A worker with neither a TOML `di_registry` nor an ambient `TASKQ_DI_REGISTRY` is skipped, so validating a config whose registry is supplied at deploy time does not false-fail in an env-less CI checkout. A DI failure is an exit-1 config error, reported as `invalid config: worker['name'].di_registry (ref): reason`.

**Example:**

```shell
taskq workgroup validate workgroup.toml
# config OK, 2 worker(s), actors='billing.actors:registry'
#   api: queues=['default'] poll=0.5s concurrency=8 health=off di_registry=myapp.di:build_registry
#   batch: queues=['email', 'report'] poll=5.0s concurrency=2 health=on
```

A summary line without `di_registry=` means that worker resolved no reference from either the TOML or the environment, so its child will run on the worker's built-in providers alone.

---

## `taskq workgroup start`

Starts a workgroup supervisor that manages multiple worker subprocesses from a TOML configuration file.

```shell
taskq workgroup start CONFIG
```

**Arguments:**

| Argument | Type | Description |
|---|---|---|
| `CONFIG` | `PATH` | Path to the workgroup TOML configuration file. |

The supervisor spawns one `taskq worker` subprocess per `[[workers]]` entry, manages their lifecycle, and cleanly shuts them down on SIGTERM/SIGINT. See [workgroups.md](workgroups.md) for the full configuration reference and operational guidance. Workers can name a DI registry via `[defaults].di_registry` / `[[workers]].di_registry`; here the key is syntax-checked only — each child resolves the ref in its own interpreter at startup.

**Example config:**

```toml
actors = "myapp.actors:registry"

[[workers]]
name = "api"
queues = ["default"]
max_concurrency = 8

[[workers]]
name = "batch"
queues = ["email", "report"]
poll_interval = 5.0
max_concurrency = 2
```

**Example:**

```shell
taskq workgroup start workgroup.toml
```

**Exit codes:**

| Code | Condition |
|---|---|
| `0` | Clean shutdown after `SIGTERM` or `SIGINT` |
| `1` | Startup refusal: missing or unreadable config file (`OSError`), invalid config or unsafe worker name, resolved supervisor/worker port collision, invalid settings-cascade environment value (`DotEnvModelError`), missing `TASKQ_HEALTH_TOKEN` in a non-dev environment when TCP health is enabled, supervisor TCP health port bind failure (`HealthTcpBindError`), or health-check PG pool initialization failure |
| Non-zero (traceback) | Fatal background supervision loop crash (`ExceptionGroup`) or unexpected mid-run error after draining children and closing the health-check PG pool and owned TCP health listener in LIFO order (without logging `workgroup-shutdown-complete`) |

---

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Any failure: bad arguments, import errors, config drift, PG connection failures, health probe negative result |
| `2` | Watchdog force-exit (wedged worker), not returned by `taskq worker` itself; emitted by `os._exit(EXIT_WATCHDOG)` |
| `3` | `taskq worker --until-idle`: some jobs failed during the drain |
| `4` | `taskq worker --until-idle`: idle-max-runtime exceeded before drain completed |

The `taskq worker` command exits with the code returned by `worker_main()`. On clean SIGTERM, `worker_main()` returns `0`. With `--until-idle`, `worker_main()` returns `0` (all jobs succeeded), `3` (some jobs failed), or `4` (idle-max-runtime exceeded). A third SIGTERM calls `sys.exit(1)` while the worker's event loop is running; after a clean drain, the CLI ignores redundant SIGTERM through the rest of process exit.

The `taskq workgroup start` command exits `0` on clean shutdown after `SIGTERM`/`SIGINT`. It exits `1` on startup refusals (missing or unreadable config file, invalid config or unsafe worker name, resolved port collision, invalid settings-cascade environment value, missing non-dev `TASKQ_HEALTH_TOKEN`, supervisor TCP health bind failure, or health-check PG pool initialization failure). If a background supervision loop crashes fatally mid-run, the supervisor drains children, closes the health-check PG pool and owned TCP health listener in LIFO order (omitting `workgroup-shutdown-complete`), and exits non-zero with the propagating `ExceptionGroup` traceback.

---

## `taskq flows`

The workflow-run surface: **one question, one command** — each verb answers exactly one of the operator's questions, and each number in the output names its evidence source. The write verbs (signal, resolve, cancel, retry) ride the engine's own audit rows ("who did this" is a row, not a log line) with the CLI's principal spelled `cli:<user>`.

| Question | Command |
|----------|---------|
| Which runs exist? | `taskq flows list [--limit N]` |
| What happened / where is it blocked / what happens next? | `taskq flows status <run_id>` |
| What is this run waiting on? | `taskq flows holds <run_id>` |
| Deliver a typed signal (by run + node)? | `taskq flows signal <run_id> <node> '<json>' --app myapp.workflows:app` |
| Reply to a hold BY ID? | `taskq flows resolve <hold_id> '<json>' --app myapp.workflows:app` |
| Abandon a hold BY ID (the wait fails closed — the body sees `Expired`)? | `taskq flows abandon <hold_id> [--reason TEXT]` |
| Stop the run? | `taskq flows cancel <run_id> [--reason TEXT]` |
| Re-run a failed node (the manual resume)? | `taskq flows retry <run_id> <node> [--reason TEXT]` |

**The typed door.** `resolve` and `signal` validate the shell's JSON against the bound gate's declared pydantic models BEFORE any row moves: a wrong payload answers the named pydantic error (`pydantic refused the payload: verdict: Input should be 'approve' or 'reject'`) with exit 1, and the hold SURVIVES — nothing is delivered. The `--app` option names the module:attr of the `WorkflowApp` (the bound gates' source); without it the verbs refuse rather than deliver untyped.

**Postgres authentication.** Every verb accepts `--pg-credential-provider <module:attr>` (falling back to `TASKQ_PG_CREDENTIAL_PROVIDER`) and opens its short-lived pool or dedicated connection through the named `PgCredentialProvider`, so a passwordless managed-identity or Vault deployment can run the workflow surface. `taskq.auth:USE_STATIC_CREDENTIALS` keeps the static DSN deliberately. See [Managed identities](managed-identities.md).

**The output contract.** Every report renders an honest degraded state: an unknown run id is `no run <id>` + the remedy (exit 1); a run with no holds prints the healthy-zero line (a blank section never reads as a healthy zero); a stuck finding always names its remedy. When a provider is selected, the copy-pasteable remedies rendered by `flows status` and `flows holds` (`flows retry`/`resolve`/`cancel`/`status`/`list`/`holds`, and the running face's `job show`/`job events`) repeat the active `--pg-credential-provider`, so pasting them authenticates the same way. Missing-workflow-table remedies likewise name `taskq migrate up` with the active provider flag. Exit codes: 0 = the answer rendered (a no-op resolve is 0 — the idempotence), 1 = the refusal or the failure.

**Read-only.** `list`, `status`, `holds` issue only reads — safe to run against production mid-incident.

**The running face.** A node whose body hangs (a long wait inside the step's own code) is never a stuck finding — the row is `running`, which no why-stuck arm names. So `flows status` gives running rows their own face: every running row older than a minute prints its running AGE (since `started_at`, source-named) and the lease-check remedy that CAN distinguish stuck from slow:

```
  hang: RUNNING for 00:05:31 (since 16:24:50 UTC · source: the jobs row's started_at) — this face cannot tell stuck from slow; the lease check names the holder: taskq job show <job_id> + taskq job events <job_id>
```

The face states the age and hands you the check; it renders no verdict — a slow body and a hung body look identical until the lease says whether the holder still breathes (see `job show`'s lease face above).

**The reclaim-requires-a-leader marker.** When the lease check has already answered — a `running` row whose `lock_expires_at` has passed — the face renders the verdict, not the age:

```
  hang: RECLAIMABLE, awaiting a leader — the lease lapsed 00:02:00 ago (source: the jobs row's lock_expires_at): the holder is presumed DEAD — this is 'the fleet is dead', not 'the work is slow'. The reclaim sweep repends (or crashes) the row within TASKQ_SWEEP_INTERVAL (default 30s) once a leader is up; with no leader the row waits
       remedy: bring a worker up — the leader's reclaim sweep repends it within TASKQ_SWEEP_INTERVAL; the death's record: taskq job events <job_id>
```

This is the 3am question's row-visible answer: a lapsed lease with a dead fleet waits forever — the reclaim sweep runs only under a leader, so with no leader up nothing ever stamps the row and the row keeps saying `running` to the end of time. The marker is derived from the row's own lease column at read time (never a stamp the absent sweep would have to write), so the surfaces say "reclaimable, awaiting a leader" for exactly the rows a returning leader will repend.

---

## `taskq wf cache`

Inspect and evict entries in the workflow engine's cross-run step cache (`wf_step_cache`). Running `taskq wf` or `taskq wf cache` without a subcommand prints help.

### `taskq wf cache list`

Lists cached step results from `wf_step_cache` (showing `content_address`, `fresh`/`EXPIRED` status, `produced_by`, `stored_at`, and `expires_at`) together with recent `wf_cache_hit` receipts recorded on job rows in `jobs.metadata`.

```bash
taskq wf cache list [--address-prefix PREFIX] [--limit N]
```

| Option | Default | Description |
|--------|---------|-------------|
| `--address-prefix TEXT` | `""` | Filter both cache rows and hit receipts to addresses starting with `PREFIX`. |
| `--limit INTEGER` | `50` | Maximum number of cache rows and hit receipts to show (must be `>= 1`). |
| `--pg-credential-provider TEXT` | `None` | `module:attr` reference to a `PgCredentialProvider` for this command's Postgres connection. Overrides `TASKQ_PG_CREDENTIAL_PROVIDER`. See [Managed identities](managed-identities.md). |

Read-only. Exits `0` on success (printing `(no cache rows, no hit receipts)` when empty), or `1` if `--limit < 1`, the schema name is invalid, or the workflow tables have not been migrated yet.

### `taskq wf cache evict`

Evicts rows from `wf_step_cache` before their TTL expires (for example, to purge a poisoned or stale cached step result). **Dry-run by default**: without `--yes`, the command prints every matching row and exits `0` without deleting anything.

```bash
taskq wf cache evict [--address-prefix PREFIX] [--flow RUN_ID] [--step STEP_KEY] [--all] [--yes]
```

| Option | Default | Description |
|--------|---------|-------------|
| `--address-prefix TEXT` | `""` | Match cache rows whose `content_address` starts with `PREFIX`. |
| `--flow TEXT` | `None` | Match cache rows produced by the given run UUID (`run_id`). |
| `--step TEXT` | `None` | Match cache addresses referenced by `wf_cache_hit` receipts for `STEP_KEY`. |
| `--all` | `false` | Match every row in `wf_step_cache` (both fresh and expired). |
| `--yes` | `false` | Execute the `DELETE`. Without `--yes`, runs as a dry run only. |
| `--pg-credential-provider TEXT` | `None` | `module:attr` reference to a `PgCredentialProvider` for this command's Postgres connection. Overrides `TASKQ_PG_CREDENTIAL_PROVIDER`. See [Managed identities](managed-identities.md). |

At least one selector (`--address-prefix`, `--flow`, `--step`, or `--all`) is required; invoking `taskq wf cache evict` with no selector exits `1` rather than deleting the table. Combining multiple non-`--all` selectors intersects them (`AND`). Exits `1` if `--flow` is not a valid UUID, if `--step` matches no `wf_cache_hit` receipts, or if the workflow tables have not been migrated yet.
