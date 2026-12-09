# Workgroup supervisor

A workgroup is a lightweight process orchestrator that manages multiple `taskq worker` subprocesses within a single container or machine. Each child worker can be configured independently (different queues, poll intervals, concurrency caps) while the supervisor handles process lifecycle, crash recovery, and optional database-backed health checking.

The supervisor itself is a single async process that spawns N child processes and loops until a signal arrives. It is intentionally thin: all job execution logic lives in the worker processes, which remain unchanged.

## When to use a workgroup

- **Multi-queue deployments.** Run one worker per queue group with independent concurrency budgets. For example: high-throughput `api` workers polling at 0.5 s alongside a `batch` worker polling at 5 s.
- **Single-container deployments.** Bundle several logically distinct workers into one container or pod instead of managing separate deployment units.
- **Resource isolation.** CPU-bound actors can be assigned to a dedicated worker with a low concurrency cap without throttling I/O-bound actors.

## Configuration

Workgroup configuration is a TOML file. The only required top-level key is `actors` (the `module:attr` reference shared by all child workers).

### Full reference

```toml
# Required: actor registry shared by all workers.
actors = "myapp.actors:registry"

# Optional: default values inherited by any worker that omits them.
[defaults]
poll_interval = 1.0
max_concurrency = 4
worker_group = "default"
di_registry = "myapp.di:build_registry"                     # application DI registry served by every child
pg_credential_provider = "myapp.auth:pg_credentials"        # managed-identity Postgres auth
redis_credential_provider = "myapp.auth:redis_credentials"  # managed-identity Redis auth

# Optional: global supervisor behaviour.
[supervisor]
shutdown_grace = 100.0      # seconds to wait for children during shutdown (covers a child's 87s base / 91s isolated worst-case clean exit with margin)
backoff_initial = 0.5       # first restart delay (seconds)
backoff_max = 30.0          # ceiling on restart delay
backoff_factor = 2.0        # multiplier per successive crash
burst_limit = 10            # max restarts within burst_window
burst_window = 60.0         # rolling window for burst counting (seconds)
health_pg_credential_provider = "myapp.auth:pg_credentials"  # auth for the health-check pool
health_host = "0.0.0.0"     # bind address for the supervisor aggregate TCP health listener
health_port = 8600          # optional TCP port (0..65535; 0 = ephemeral) for aggregate /live and /ready

# Required: at least one worker definition.
[[workers]]
name = "api"                # unique ASCII segment [A-Za-z0-9._-]+ (not "."/".."), <= 43 bytes (health socket budget); used for DB correlation
queues = ["default"]        # >= 1 queue this worker consumes; omit to inherit [defaults].queues / ["default"]
max_concurrency = 8         # concurrent job limit
poll_interval = 0.5         # producer polling cadence (seconds)
worker_group = "default"    # observability span group name
force_update_actor_config = false  # set true for one deploy when an actor's queue/metadata changes
metrics_port = 9464         # optional per-worker Prometheus scrape port (1..65535; never inheritable via [defaults])

# Optional: per-worker health checking via the database.
[workers.health]
enabled = true
check_interval = 15         # seconds between DB checks
stale_after = 60            # seconds without a heartbeat before declaring hung
startup_grace = 15.0        # grace period after spawn before first health check
consecutive_failure_limit = 3  # consecutive DB query failures before declaring dead

[[workers]]
name = "batch"
queues = ["email", "report", "cleanup"]
poll_interval = 5.0
max_concurrency = 6
queue_concurrency_reserved = { email = 2 }
queue_concurrency_weights = { email = 2, report = 2, cleanup = 1 }
```

Each `[[workers]].name` must be unique within the workgroup, non-empty, match the single-segment ASCII charset `[A-Za-z0-9._-]+`, not be `.` or `..`, and stay within the 43-byte `AF_UNIX` `sun_path` budget so each child's per-generation Unix health socket (`/tmp/taskq_health_<name>_<uuid>.sock`) remains a safe filename directly inside `/tmp` on all supported platforms.

`queue_concurrency_reserved` and `queue_concurrency_weights` are supported on both `[defaults]` and `[[workers]]` tables. A worker-level table replaces the `[defaults]` map wholesale (no implicit per-key merge). If a worker overrides `queues` while inheriting `[defaults]` capacity maps whose keys are not in that worker's `queues`, validation fails — override the map or clear it explicitly with `{}` on that worker. The supervisor validates the resolved policy at `taskq workgroup validate` and startup, and always passes explicit `--queue-concurrency-reserved` and `--queue-concurrency-weights` flags (including `'{}'`) to each child so ambient environment variables cannot inject an unvalidated policy.

### `[supervisor]` options

| Key | Type | Default | Description |
|---|---|---|---|
| `shutdown_grace` | `float` | `100.0` | Seconds to wait for children to exit gracefully after SIGTERM. Children still alive after this window are SIGKILL'd. Sized from the children's modelled worst-case clean exit (`cancellation_grace_period` 30s + `cleanup_grace_period` 10s + the ~42s base bounded-close teardown tail + the 5s rate-limit cancellation-cleanup tail = 87s; 91s when hosting `@actor(isolate=True)` actors at the default 2s kill grace) plus margin for loop jitter and the watchdog's non-instantaneous deadline trip. The previous 30.0 default sat below even the 40s release floor, so a default workgroup SIGKILLed children before a held release landed and interrupted jobs rode the lease-expiry crash path. `load_workgroup_config` inspects the resolved `actors` registry for `isolate=True` actors and threads that into the supervisor's startup warning (`worst_case_shutdown_seconds(settings, has_isolated_actors=...)`), naming the exact numbers when a configured grace falls below either floor. |
| `backoff_initial` | `float` | `0.5` | Delay before the first restart attempt (seconds). |
| `backoff_max` | `float` | `30.0` | Ceiling on restart delay. The delay never exceeds this value. |
| `backoff_factor` | `float` | `2.0` | Multiplier applied to the delay on each successive crash. Must be >= 1.0. |
| `burst_limit` | `int` | `10` | Maximum restarts within `burst_window` before the supervisor stops restarting that worker and logs a critical error. |
| `burst_window` | `float` | `60.0` | Rolling window for burst counting (seconds). After a stable period of at least this length, the burst counter and backoff are reset. |
| `health_pg_dsn` | `str` | *none* | Override the Postgres DSN used for health checks. Falls back to `TASKQ_PG_DSN_DIRECT` from the environment when unset. |
| `health_pg_schema` | `str` | *none* | Override the Postgres schema for health checks. Falls back to `TASKQ_SCHEMA_NAME` when unset. |
| `health_pg_direct_tls` | `bool` | inherits `TASKQ_PG_DIRECT_TLS` | Override PostgreSQL direct TLS for an explicit `health_pg_dsn` (the DSN must carry `sslmode=require`, `verify-ca` or `verify-full` when enabled). Unset, the health pool follows `TASKQ_PG_DIRECT_TLS` whether its DSN is explicit or inherited. |
| `health_pg_credential_provider` | `str` | inherits `TASKQ_PG_CREDENTIAL_PROVIDER` | `module:attr` reference the health-check pool authenticates through, in the same shapes the worker accepts. It is the first tier of a three-tier precedence that applies whether `health_pg_dsn` is explicit or inherited: this key, then `TASKQ_PG_CREDENTIAL_PROVIDER`, then the health endpoint's static DSN password. Name `taskq.auth:USE_STATIC_CREDENTIALS` to keep a split health endpoint on its static DSN even when the deployment-wide variable names a real provider. A provider-backed pool is rebuilt on SIGHUP and on `TASKQ_RELOAD_INTERVAL` / the granted lease, keeping the live pool serving if a rebuild fails. |
| `health_port` | `int` | inherits `TASKQ_HEALTH_PORT` | Optional TCP port (`0..65535`, `0` binds an OS ephemeral port) for the supervisor's aggregate HTTP health listener (`/live` and `/ready`). Unset in both TOML and environment means no TCP listener. Ignored when `TASKQ_HEALTH_ENABLED=false`. |
| `health_host` | `str` | inherits `TASKQ_HEALTH_HOST` (`0.0.0.0`) | Bind address for the supervisor's aggregate TCP health listener. Only used when a supervisor `health_port` is resolved. |

The same three-tier precedence applies whether `health_pg_dsn` is explicit or inherited. Setting `health_pg_credential_provider` to `taskq.auth:USE_STATIC_CREDENTIALS` deliberately selects the static DSN for a split health database, even when `TASKQ_PG_CREDENTIAL_PROVIDER` is set; naming an unusable ref fails the startup (exit 1) instead of letting health checks authenticate with a password the operator did not choose. The startup log records the selected mode as `workgroup.health_pool_ready`'s `provider_backed=True|False` (never a DSN or credential).

### Credential providers for the workers

`pg_credential_provider` and `redis_credential_provider` accept a `module:attr`
reference to a credential provider, either per worker or once under `[defaults]`
(a worker key overrides the default for that worker). Each is forwarded to the
child as `--pg-credential-provider` / `--redis-credential-provider`, so the
children authenticate through the provider exactly as a hand-started
`taskq worker` would. Environment inheritance (`TASKQ_PG_CREDENTIAL_PROVIDER` /
`TASKQ_REDIS_CREDENTIAL_PROVIDER`) covers a fleet-wide provider; the per-worker
keys are what let one workgroup mix provider-backed and provider-less workers,
which a single environment variable cannot express. When `[defaults]` names a
provider, a worker can deliberately keep static credentials by setting its
provider field to `taskq.auth:USE_STATIC_CREDENTIALS`. A ref that is not a
`module:attr` reference is refused at load time, so a broken reference fails
`taskq workgroup validate` instead of restart-looping every child.

```toml
[defaults]
pg_credential_provider = "myapp.auth:pg_credentials"

[[workers]]
name = "api"
queues = ["default"]

[[workers]]
name = "reports"
queues = ["reports"]
pg_credential_provider = "myapp.auth:reports_credentials"
```

### DI registry for the workers

`di_registry` accepts a `module:attr` reference to an application
`ProviderRegistry` — an instance or a synchronous zero-arg factory returning
one — either per worker or once under `[defaults]` (a worker key overrides the
default for that worker). Each ref is forwarded to the child as
`--di-registry`, so the child resolves it during its own startup and serves
DI actors exactly as a hand-started `taskq worker --di-registry` would.
Environment inheritance (`TASKQ_DI_REGISTRY`) covers a fleet-wide
registry; per-worker keys let children use different registries. When
`[defaults]` names a registry, a worker can opt out explicitly with the
`taskq.di:NO_DI_REGISTRY` sentinel, which defeats both the inherited default
and the ambient `TASKQ_DI_REGISTRY`.

The opt-out is valid only when the workgroup's shared actor mapping needs no
application providers. Every child imports and validates that entire mapping,
including actors on queues it does not consume, so `NO_DI_REGISTRY` cannot make
one child plain while siblings serve DI actors from the same mapping. Split
plain and DI-backed actors into separate workgroups for that deployment shape.
A ref that is not a `module:attr` reference is refused at load time;
`taskq workgroup validate` additionally resolves each effective ref and runs
the child's DI graph check without sealing or mutating the resolved registry (see the
[CLI reference](cli.md#taskq-workgroup-validate)). Workers with no effective
`di_registry` reference (neither a TOML key nor an ambient `TASKQ_DI_REGISTRY`)
are skipped during DI graph validation so env-less CI checks of configs whose
registry is supplied at deploy time do not false-fail.

The supervisor itself only syntax-checks the key — it never imports the ref
or invokes a factory, so `workgroup start` stays a thin orchestrator. A child
that cannot resolve or validate its registry exits 1 at startup and is
restarted under the normal backoff policy; catch that shape before deploy
with `taskq workgroup validate`.

```toml
[defaults]
di_registry = "myapp.di:build_registry"

[[workers]]
name = "api"
queues = ["default"]

[[workers]]
name = "reports"
queues = ["reports"]
di_registry = "myapp.reports_di:build_registry"
```

### `[workers.health]` options

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | `bool` | `false` | When `true`, the supervisor queries the `workers` table for this child's heartbeat and kills the process if it appears hung. Requires a Postgres connection. |
| `check_interval` | `float` | `15.0` | Seconds between health-check queries for this worker. |
| `stale_after` | `float` | `60.0` | If the worker's `last_seen_at` is older than this many seconds, the process is considered hung and killed. |
| `startup_grace` | `float` | `15.0` | Grace period after spawn during which health checks are skipped. Prevents killing a worker that hasn't had time to register and heartbeat yet. |
| `consecutive_failure_limit` | `int` | `3` | Number of consecutive failed health-check queries before the worker is declared dead. Prevents a transient DB outage from killing healthy workers. |

### Process-isolated actors in a workgroup

Every worker child in a workgroup imports the shared `actors` registry and pre-warms its own isolated process pool whenever that registry contains any `@actor(isolate=True)` handler — regardless of which queues that worker subscribes to (because stored queue assignments in `actor_config` can change after boot). That means `TASKQ_ISOLATE_POOL_SIZE` (or its CPU-count default `min(max_concurrency, max(1, available_cpu_count))`) multiplies by the number of workers in the workgroup.

At startup, when `actors` contains isolated handlers, the supervisor emits `workgroup-isolated-pool-sizing` with `worker_count`, `per_worker_pool_sizes`, and `total_isolated_children`, and each worker logs `isolated-pool-opened` with its own `pool_size`, `actor_count`, and `queues`. In memory-constrained containers, set `TASKQ_ISOLATE_POOL_SIZE` explicitly or split isolated actors into a dedicated actor registry and workgroup so non-isolated workers do not pre-warm unused isolated child processes.

## Starting a workgroup

```shell
taskq workgroup start workgroup.toml
```

The supervisor blocks until SIGTERM or SIGINT. SIGHUP is not a stop signal: it is forwarded to every living child for credential rotation (see "Credential rotation (SIGHUP)" below).

### Validating a config

```shell
taskq workgroup validate workgroup.toml
```

Prints a summary of the config and each worker without starting any processes. Exits 1 if the config is invalid, including an `actors` reference that cannot be resolved or a worker DI registry (`di_registry`) that cannot be resolved or fails its DI graph check.

Unknown keys in the TOML are a warning, never a failure: the supervisor logs `workgroup.unknown_config_keys` naming the table (and the worker, when the typo is in a `[[workers]]` entry) at startup, and `workgroup validate` prints the same entries on stderr while still exiting 0. A typo'd key reads as configured but never reaches the setting it resembles - `check_intervl` leaves `check_interval` at its default - so treat the warning as a prompt to fix the spelling; stderr stays empty when a config names nothing unknown.

Validation imports the `actors` module to resolve that reference, so run it where the application is importable: the deployment image, not a bare CI checkout. Resolving up front turns a spawn-crash-and-respawn cascade, whose real cause is buried under the restarts, into one message naming the reference. It also lets validate warn about an actor whose queue no `[[workers]]` entry consumes; that stays a warning, because another workgroup or deployment may consume it and no single supervisor knows the whole fleet.

On shutdown:
1. `SIGTERM` is forwarded to every child process (and `/ready` immediately answers `503` `shutting_down` while `/live` remains `200`).
2. The supervisor waits up to `shutdown_grace` seconds for children to exit.
3. Any remaining children are force-killed with `SIGKILL` and stream/respawn tasks are reaped.
4. Owned supervisor resources tear down in LIFO order: the health-check PG pool closes first (if opened), then the supervisor's TCP health listener stops (cancelling any in-flight readiness probe and closing the listening socket).
5. On clean signal shutdown, the supervisor logs `workgroup-shutdown-complete` and exits `0`. If a background supervision loop (`liveness_monitor` or `health_loop`) crashes fatally, the supervisor logs `workgroup-background-task-failed`, runs the same child drain and LIFO resource teardown (closing the health-check PG pool and TCP health listener), omits `workgroup-shutdown-complete`, and propagates the `ExceptionGroup` so the process exits non-zero with a traceback.

### Exit codes

| Code | Condition |
|---|---|
| `0` | Clean shutdown after `SIGTERM` or `SIGINT` |
| `1` | Startup refusal: config file not found or unreadable (`OSError`), invalid config (including unsafe worker names or resolved supervisor/worker port collisions), invalid settings-cascade environment value (`DotEnvModelError`), missing non-dev `TASKQ_HEALTH_TOKEN` when TCP health is enabled, supervisor TCP health port bind failure (`HealthTcpBindError`), or health-check PG pool initialization failure |
| Non-zero (traceback) | Fatal background supervision loop crash (`ExceptionGroup`) or unexpected mid-run error after draining children and closing the health-check PG pool and owned TCP health listener in LIFO order |

## Supervisor aggregate TCP health & child port isolation

In a workgroup, TCP health port ownership belongs **exclusively to the supervisor**:

- Each child worker always receives `--no-health-tcp` and binds only its per-generation Unix health socket (`--health-socket-path`). Even when `TASKQ_HEALTH_PORT` is present in the environment or a `.env` file (including with `DOTENV_OVERRIDE=true`), children never bind a TCP health listener and never collide with each other.
- When `[supervisor].health_port` or `TASKQ_HEALTH_PORT` is configured (and `TASKQ_HEALTH_ENABLED` is `true`, the default), the supervisor binds one TCP HTTP listener on `[supervisor].health_host` / `TASKQ_HEALTH_HOST` serving `GET` and `HEAD` on `/live` and `/ready` (never `/tasks` or `/metrics`).
- When `TASKQ_HEALTH_ENABLED=false`, the supervisor skips both token-policy enforcement and TCP listener binding. If a supervisor `health_port` (via `[supervisor].health_port` or `TASKQ_HEALTH_PORT`) is still configured, startup emits a `workgroup-health-http-disabled-with-port` warning and `taskq workgroup validate` reports the suppressed port.
- When binding succeeds, the supervisor logs `workgroup-health-http-server-started` with `host`, `bound_host`, and `bound_port`. For ephemeral `health_port = 0`, the supervisor resolves and binds a single listening address (preferring IPv4 when available) so `bound_host` and `bound_port` unambiguously identify the live OS-assigned socket rather than binding separate ephemeral ports per address family. If the supervisor's TCP port cannot be bound, startup logs `workgroup-health-http-bind-failed` (`ERROR`) and fails closed with `HealthTcpBindError` before spawning any children.

### Aggregate `/live` and `/ready` semantics

- `GET` / `HEAD /live`: returns `200` (`{"status":"ok"}`) when the supervisor's event loop is responsive and at least one worker has not exhausted its restart burst budget; returns `503` (`{"status":"unhealthy"}`, plus `reason` when the event loop is unresponsive) if the event loop is unresponsive or every configured worker has latched `gave_up`. Remains responsive during graceful shutdown while children drain.
- `GET` / `HEAD /ready`: returns `200` only when the supervisor is not shutting down, its event loop is responsive, every configured worker has a live current-generation process, and every worker's current-generation Unix health socket answers HTTP `200` on `/ready`. Otherwise returns `503` with a structured per-worker status using stable reason codes (`starting`, `socket_unreachable`, `probe_timeout`, `probe_error`, `sweep_deadline_exceeded`, `not_ready`, `invalid_response`, `restarting`, `permanently_failed`, `shutting_down`), carrying bounded child `details` when a child returns `503` with readiness reasons. `probe_timeout` means that child exhausted its own per-child probe budget, `probe_error` means an unexpected supervisor-side error occurred while probing that child (distinct from `invalid_response` for a malformed child HTTP response), and `sweep_deadline_exceeded` means the overall aggregate sweep deadline expired before that child could start or complete a full per-child probe. On `SIGTERM` / `SIGINT`, `/ready` returns `503` (`shutting_down`) without starting new child probes.
- Concurrent `/ready` requests share a single in-flight aggregate probe across children, bounded by a concurrency cap of `16` concurrent Unix-socket probes (`waves = max(1, ceil(worker_count / 16))`) and a derived budget:
  - Per-child timeout: `per_child = TASKQ_HEALTH_READINESS_CHECK_TIMEOUT + 3 * TASKQ_HEALTH_PG_PING_TIMEOUT + 1.0s + 0.5s` (`7.1s` at the default `5.0s` readiness-check timeout and `0.2s` PG ping timeout — accounting for the child's dispatcher pool acquire + query (`2 * pg_ping_timeout`), slot-pool ping (`1 * pg_ping_timeout`), event-loop liveness check (`1.0s`), one readiness-check budget, and `0.5s` transport margin). Because checks registered via `register_readiness_check` execute sequentially on each child with `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT` applied per check, keep the combined duration of all custom checks within `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT` (or raise `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT` accordingly) so a passing child never hits `probe_timeout`.
  - Overall aggregate deadline: `waves * per_child + 1.0s` — `8.1s` for 1–16 workers (1 wave), `15.2s` for 17–32 workers (2 waves), and `29.4s` for 49 workers (4 waves) at defaults, so later waves always receive their full per-child probe budget.
  - Set your orchestrator probe `timeoutSeconds` above the aggregate deadline (for example `timeoutSeconds: 10` for 1–16 workers or `timeoutSeconds: 18` for 17–32 workers at defaults). Completed probes are never cached or reused.

### Authentication on the supervisor TCP health listener

The supervisor TCP health listener follows the same fail-closed bearer-token policy as `taskq ui serve`:

- Set `TASKQ_HEALTH_TOKEN` to a non-empty printable ASCII secret (no spaces, tabs, or ASCII control characters — trailing newlines from file-backed secrets are rejected at startup/validation): every `GET` and `HEAD` request must carry a single valid `Authorization: Bearer <token>` header; missing, wrong, or duplicate `Authorization` headers — or any malformed request header — receive `401 Unauthorized` with `WWW-Authenticate: Bearer`.
- Outside `dev` / `development` (`TASKQ_ENVIRONMENT`), leaving `TASKQ_HEALTH_TOKEN` empty with the default `TASKQ_HEALTH_REQUIRE_TOKEN=true` refuses startup (and fails `taskq workgroup validate`) before any child is spawned.
- In `dev` / `development`, or when you deliberately opt out with `TASKQ_HEALTH_REQUIRE_TOKEN=false` (for example behind strict pod network policy), the listener serves unauthenticated and logs a single `workgroup-health-no-token` startup warning.

#### Kubernetes authenticated probe example

Kubernetes does **not** expand `$(VAR)` environment-variable references inside `httpGet.httpHeaders[].value` (that syntax applies only to container `command` and `args`). Render the header value at deploy time from your secret store (for example via Helm, Kustomize, or ExternalSecrets) and set `timeoutSeconds` above the derived aggregate probe budget (`8.1s` for 1–16 workers at default `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT=5.0` and `TASKQ_HEALTH_PG_PING_TIMEOUT=0.2`, or higher for multi-wave workgroups):

```yaml
livenessProbe:
  httpGet:
    path: /live
    port: 8600
    httpHeaders:
      - name: Authorization
        value: "Bearer <rendered-health-token-from-secret>"
  timeoutSeconds: 5
readinessProbe:
  httpGet:
    path: /ready
    port: 8600
    httpHeaders:
      - name: Authorization
        value: "Bearer <rendered-health-token-from-secret>"
  timeoutSeconds: 10
```

#### Azure Container Apps authenticated probe example

```yaml
probes:
  - type: Liveness
    httpGet:
      path: /live
      port: 8600
      httpHeaders:
        - name: Authorization
          value: "Bearer <health-token-from-secret>"
    timeoutSeconds: 5
  - type: Readiness
    httpGet:
      path: /ready
      port: 8600
      httpHeaders:
        - name: Authorization
          value: "Bearer <health-token-from-secret>"
    timeoutSeconds: 10
```

If your platform probe configuration cannot attach custom headers and your network boundary restricts access to the container port, explicitly set `TASKQ_HEALTH_REQUIRE_TOKEN=false`.

### Prometheus metrics in workgroups

The supervisor does **not** aggregate `/metrics` across children. Ambient `TASKQ_METRICS_PORT` from the supervisor environment is never forwarded to child workers (when at least one worker omits an explicit `[[workers]].metrics_port`, the supervisor emits one `workgroup-metrics-port-ignored` warning at startup and passes `--no-metrics-tcp` to those children). For children without an explicit `[[workers]].metrics_port`, the supervisor and `--no-metrics-tcp` also neutralize inherited OTel Prometheus pull variables (`OTEL_METRICS_EXPORTER=prometheus`, `OTEL_EXPORTER_PROMETHEUS_PORT`, and `OTEL_EXPORTER_PROMETHEUS_HOST`) — emitting one `workgroup-otel-prometheus-pull-ignored` startup warning naming the affected workers and stripped variable names — while preserving non-prometheus OTel exporters such as `otlp` or `console` in comma-separated lists. For children with an explicit `[[workers]].metrics_port`, inherited `OTEL_EXPORTER_PROMETHEUS_PORT` is stripped so it cannot override or collide with the configured per-worker port.

To export worker metrics from a workgroup:

- **Recommended (OTLP push):** configure standard OpenTelemetry OTLP push (`OTEL_EXPORTER_OTLP_ENDPOINT`) so every child pushes its own series without opening per-child scrape ports.
- **Explicit per-worker scrape ports:** set a unique `metrics_port` (`1..65535`) on each `[[workers]]` entry. `metrics_port` is excluded from `[defaults]`, and both `taskq workgroup validate` and `taskq workgroup start` reject duplicate worker `metrics_port` values or any collision with the resolved supervisor `health_port`.

## How health checking works

The health-check loop queries the `workers` table with the supervisor's unique UUIDv7 instance ID and the worker's label:

```sql
SELECT pid, last_seen_at FROM workers
WHERE workgroup_instance = $1 AND worker_label = $2
ORDER BY last_seen_at DESC LIMIT 1
```

The query is covered by the `workers_wg_lookup_idx` partial index. A worker is considered healthy when:
- A matching row exists in the table.
- The `pid` in the row matches the OS process ID of the child.
- `last_seen_at` is within `stale_after` seconds of the current time.

If either the PID mismatches or the heartbeat is stale, the supervisor terminates and restarts the child process.

## Correlation model

Each workgroup instance generates a UUIDv7 at startup. This is passed to every child worker via `--workgroup-instance`. The child stores it in the `workers.workgroup_instance` column alongside its `worker_label`. Together these two columns uniquely identify a logical worker across process restarts, container replicas, and deployments.

- `worker_label` = the `name` from the `[[workers]]` TOML entry (e.g. `"api"`, `"batch"`).
- `workgroup_instance` = a UUIDv7 generated by the supervisor at startup. Different each time the supervisor starts, even across pod restarts.

## Restart policy

Two failures trigger a restart, and both consume the same budget:

- A child process exits (non-zero or zero).
- A child fails to spawn at all: a broken command line, a missing binary, a permission error. Never-spawned children are retried by the liveness monitor exactly like exited ones.

On either trigger the supervisor:

1. Records the attempt time in a rolling window of `burst_window` seconds.
2. If the number of attempts in the window exceeds `burst_limit`, latches give-up for that child: one critical `workgroup-burst-limit-exceeded` is logged and the child is never scheduled again; the workgroup supervisor deliberately stops handling it, so recovery requires restarting the workgroup itself (the deployment's process supervisor, or an operator).
3. Otherwise, waits for the exponential backoff delay, then spawns a fresh child process with the same configuration.

Each retry logs `workgroup.restart_scheduled` with a `reason` of `child_exit` or `spawn_failed`, so the two failure classes are distinguishable in the logs.

The backoff resets to `backoff_initial` after a stable period (no restart attempts within `burst_window`).

A failed output pump is not a restart trigger: the supervisor logs `workgroup.stream_pump_failed` and the child keeps running, with its output no longer forwarded.

## Credential rotation (SIGHUP)

Each child worker supports SIGHUP credential hot-reload: the signal triggers the child's reload coordinator, which rebuilds every factory-backed pool, connection, and Redis client with fresh credentials without dropping the process (see the workers guide's reload section). A single SIGHUP can therefore rotate credentials for a whole workgroup:

```shell
kill -HUP $(pgrep -f "taskq workgroup start")
```

The supervisor has a SIGHUP handler of its own. Without one, the signal's default disposition would terminate the supervisor itself and orphan every child. The handler rotates the supervisor's own health-check pool (when it is provider-backed) and forwards SIGHUP to each living child (`workgroup-reload-signal` is logged with the child count), so one signal rotates the whole workgroup: a supervisor-level rotation for a Vault-issued health credential, and each child then runs its own hot-reload independently.

Details that matter in production:

- **Children mid-restart are skipped.** A child with no live process (spawn failed, or exited and awaiting its backoff respawn) receives nothing; the replacement child starts with current credentials anyway. A child that exits between the liveness check and the signal delivery is similarly ignored rather than errored on; the liveness monitor owns that child's next lifecycle step.
- **A SIGHUP during shutdown is ignored.** Reloading pools that are about to be torn down is wasted churn, and the shutdown path may already be draining them.
- **Reload failures never kill anything.** A failed rotation is logged (`credentials-reload-failed`) and the resources it would have replaced stay live; re-send SIGHUP after fixing the credential source. For the supervisor's health pool that means the live pool keeps serving health checks while the next SIGHUP or interval retries.
- **Windows has no SIGHUP.** The handler is only registered where the signal exists; on platforms without it, use the `TASKQ_RELOAD_INTERVAL` timer rotation instead (it rotates both the children's resources and the supervisor's health pool).
- **The health-check pool rotates with the rest.** When it authenticates through a credential provider, its pool is rebuilt on SIGHUP and on `TASKQ_RELOAD_INTERVAL` (or half the lease TTL the provider grants), and a failed rebuild keeps the live pool serving. A static-DSN health pool has nothing to rotate and is left alone.

## Running in production

### Kubernetes

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: taskq-workers
spec:
  replicas: 1
  template:
    spec:
      containers:
        - name: workgroup
          image: myapp:latest
          command: ["taskq", "workgroup", "start", "/etc/taskq/workgroup.toml"]
          env:
            - name: TASKQ_PG_DSN
              valueFrom:
                secretKeyRef:
                  name: taskq-db
                  key: dsn
```

Each replica runs its own supervisor with its own `workgroup_instance` UUID. Workers spawned by different replicas are distinguishable in the database by `workgroup_instance`.

### Docker Compose / systemd

```shell
taskq workgroup start /etc/taskq/workgroup.toml
```

The process runs in the foreground, with no daemonisation. Use your init system or process manager to keep it alive.

## Limits

- The workgroup supervisor is a single process. If the supervisor itself crashes (e.g. OOM), all managed workers become orphaned and will eventually be reclaimed by the PG recovery sweep. Run the supervisor under a process manager (systemd, Docker, Kubernetes) for automatic restart.
- Worker processes do not inherit the supervisor's config changes at runtime. To change a worker's configuration, update the TOML file and restart the supervisor.
- Health checking requires a PG pool per supervisor instance, sized to `health_worker_count + 1` per generation. A provider-backed credential rotation briefly overlaps the old and replacement pools, so the connection peak during that drain is `2 × (health_worker_count + 1)`.
