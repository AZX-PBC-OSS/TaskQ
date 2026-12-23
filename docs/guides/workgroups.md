# Workgroup supervisor

A workgroup is a small process orchestrator that runs several `taskq worker`
subprocesses inside one container or machine. Each child can have its own queues,
poll intervals, and concurrency caps, while the supervisor handles process lifecycle,
crash recovery, and optional database-backed health checks. All job execution stays
in the children; the supervisor only starts, watches, and stops them.

## When to use a workgroup

- **Multi-queue deployments.** Run one worker per queue group with independent
  concurrency budgets: a high-throughput `api` worker polling at 0.5 s beside a
  `batch` worker polling at 5 s.
- **Single-container deployments.** Bundle several distinct workers into one pod
  instead of managing separate deployment units.
- **Resource isolation.** Put CPU-bound actors on a worker with a low concurrency cap
  without throttling I/O-bound actors.

## Configuration

A workgroup is configured with a TOML file. The only required top-level key is
`actors`, the `module:attr` reference shared by every child.

```toml
# Required: actor registry shared by all workers.
actors = "myapp.actors:registry"

# Optional: defaults for any worker that omits them.
[defaults]
poll_interval = 1.0
max_concurrency = 4
worker_group = "default"
di_registry = "myapp.di:build_registry"                     # application DI registry
pg_credential_provider = "myapp.auth:pg_credentials"        # managed-identity Postgres auth
redis_credential_provider = "myapp.auth:redis_credentials"  # managed-identity Redis auth

# Optional: supervisor behaviour.
[supervisor]
shutdown_grace = 100.0      # seconds to wait for children during shutdown
backoff_initial = 0.5       # first restart delay (seconds)
backoff_max = 30.0          # ceiling on restart delay
backoff_factor = 2.0        # multiplier per successive crash
burst_limit = 10            # max restarts within burst_window
burst_window = 60.0         # rolling window for burst counting (seconds)
health_pg_credential_provider = "myapp.auth:pg_credentials"  # auth for the health-check pool
health_host = "0.0.0.0"     # bind address for the aggregate TCP health listener
health_port = 8600          # optional TCP port for aggregate /live and /ready

# Required: at least one worker definition.
[[workers]]
name = "api"                # unique ASCII segment, <= 43 bytes; used for DB correlation
queues = ["default"]        # queues this worker consumes
max_concurrency = 8         # concurrent job limit
poll_interval = 0.5         # producer polling cadence (seconds)
worker_group = "default"    # observability span group name
force_update_actor_config = false  # true for one deploy when an actor's metadata changes
metrics_port = 9464         # optional per-worker Prometheus scrape port

# Optional: per-worker health checking through the database.
[workers.health]
enabled = true
check_interval = 15         # seconds between DB checks
stale_after = 60            # seconds without a heartbeat before declaring hung
startup_grace = 15.0        # grace period after spawn before the first check
consecutive_failure_limit = 3  # consecutive DB query failures before declaring dead

[[workers]]
name = "batch"
queues = ["email", "report", "cleanup"]
poll_interval = 5.0
max_concurrency = 6
queue_concurrency_reserved = { email = 2 }
queue_concurrency_weights = { email = 2, report = 2, cleanup = 1 }
```

Each `[[workers]].name` must be unique, non-empty, match `[A-Za-z0-9._-]+`, not be
`.` or `..`, and stay within the 43-byte `AF_UNIX` `sun_path` budget so each child's
per-generation Unix health socket (`/tmp/taskq_health_<name>_<uuid>.sock`) stays a
safe filename inside `/tmp`.

`queue_concurrency_reserved` and `queue_concurrency_weights` are accepted on both
`[defaults]` and `[[workers]]`. A worker-level table replaces the `[defaults]` map
wholesale (no per-key merge). If a worker overrides `queues` while inheriting capacity
maps whose keys are not in that worker's queues, validation fails; override the map
or clear it with `{}` on that worker. The supervisor always passes explicit
`--queue-concurrency-reserved` and `--queue-concurrency-weights` flags to each child,
including `'{}'`, so ambient environment variables cannot inject an unvalidated
policy.

`max_concurrency` is forwarded the same way: the supervisor appends
`--max-concurrency` to every child's command line, resolved from the `[[workers]]`
entry, then `[defaults]`, then the built-in default of `8`. An explicit command-line
flag overrides the environment, so `TASKQ_MAX_CONCURRENCY` set on the pod is ignored
by every child in the workgroup. Tune concurrency in the TOML and restart the
supervisor to apply it (see [Limits](#limits)).

### `[supervisor]` options

| Key | Type | Default | Description |
|---|---|---|---|
| `shutdown_grace` | `float` | `100.0` | Seconds to wait for children after SIGTERM before SIGKILL. Sized from the children's worst-case clean exit: 87 s at the base defaults (`cancellation_grace_period` 30 s + `cleanup_grace_period` 10 s + the ~42 s close tail + the 5 s rate-limit cleanup tail), 91 s when hosting `@actor(isolate=True)` actors at the default 2 s kill grace, plus margin. `load_workgroup_config` inspects the registry for isolated actors and the startup warning names the computed numbers when a configured grace falls below either floor. |
| `backoff_initial` | `float` | `0.5` | Delay before the first restart attempt. |
| `backoff_max` | `float` | `30.0` | Ceiling on restart delay. |
| `backoff_factor` | `float` | `2.0` | Multiplier per successive crash; must be `>= 1.0`. |
| `burst_limit` | `int` | `10` | Maximum restarts within `burst_window` before the supervisor gives up on that worker and logs a critical error. |
| `burst_window` | `float` | `60.0` | Rolling window for burst counting. After a stable period of at least this length, the counter and backoff reset. |
| `health_pg_dsn` | `str` | none | Postgres DSN for health checks. Falls back to `TASKQ_PG_DSN_DIRECT`. |
| `health_pg_schema` | `str` | none | Schema for health checks. Falls back to `TASKQ_SCHEMA_NAME`. |
| `health_pg_direct_tls` | `bool` | inherits `TASKQ_PG_DIRECT_TLS` | Override direct TLS for an explicit `health_pg_dsn` (the DSN must then carry `sslmode=require`, `verify-ca`, or `verify-full`). |
| `health_pg_credential_provider` | `str` | inherits `TASKQ_PG_CREDENTIAL_PROVIDER` | `module:attr` reference the health pool authenticates through. First tier of a three-tier precedence: this key, then `TASKQ_PG_CREDENTIAL_PROVIDER`, then the endpoint's static DSN password. Name `taskq.auth:USE_STATIC_CREDENTIALS` to keep a split health endpoint on its static DSN. A provider-backed pool is rebuilt on SIGHUP and on `TASKQ_RELOAD_INTERVAL`, and a failed rebuild keeps the live pool serving. |
| `health_port` | `int` | inherits `TASKQ_HEALTH_PORT` | Optional TCP port (`0..65535`; `0` binds an OS ephemeral port) for the aggregate `/live` and `/ready` listener. Unset in both TOML and environment means no TCP listener. Ignored when `TASKQ_HEALTH_ENABLED=false`. |
| `health_host` | `str` | inherits `TASKQ_HEALTH_HOST` (`0.0.0.0`) | Bind address for the aggregate listener. |

The startup log records the selected health auth mode as
`workgroup.health_pool_ready`'s `provider_backed=True|False`, never a DSN or
credential. Naming an unusable credential reference fails startup with exit 1
instead of letting health checks authenticate with a password nobody chose.

### Credential providers for the workers

`pg_credential_provider` and `redis_credential_provider` take a `module:attr`
reference, per worker or once under `[defaults]` (a worker key overrides the
default). Each is forwarded to the child as `--pg-credential-provider` or
`--redis-credential-provider`. Environment inheritance
(`TASKQ_PG_CREDENTIAL_PROVIDER`, `TASKQ_REDIS_CREDENTIAL_PROVIDER`) covers a
fleet-wide provider; per-worker keys are what let one workgroup mix provider-backed
and provider-less workers. A worker can keep static credentials while inheriting a
default provider by setting its own key to `taskq.auth:USE_STATIC_CREDENTIALS`. A ref
that is not a `module:attr` reference is refused at load time.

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

`di_registry` takes a `module:attr` reference to an application `ProviderRegistry`,
either an instance or a synchronous zero-arg factory returning one, per worker or
once under `[defaults]`. Each ref is forwarded to the child as `--di-registry`, so
the child resolves it during its own startup. `TASKQ_DI_REGISTRY` covers a fleet-wide
registry; per-worker keys let children use different registries. A worker can opt out
with the `taskq.di:NO_DI_REGISTRY` sentinel, which defeats both the inherited default
and the ambient variable.

The opt-out is valid only when the workgroup's shared actor mapping needs no
application providers. Every child imports and validates that entire mapping,
including actors on queues it does not consume, so split plain and DI-backed actors
into separate workgroups for that deployment pattern.

The supervisor only syntax-checks the key: it never imports the ref or calls a
factory, so `workgroup start` stays a thin orchestrator. A child that cannot resolve
its registry exits 1 and is restarted under the normal backoff policy; catch that
case before deploy with `taskq workgroup validate`, which resolves each effective ref
and runs the child's DI graph check without sealing or mutating it. Workers with no
effective reference (neither a TOML key nor an ambient `TASKQ_DI_REGISTRY`) are
skipped by that check, so env-less CI of a deploy-time-supplied registry does not
false-fail.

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

See [Dependency injection](dependency-injection.md#wiring-a-registry-through-the-cli-environment-or-workgroup).

### `[workers.health]` options

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | `bool` | `false` | Query the `workers` table for this child's heartbeat and kill it if it looks hung. Requires a Postgres connection. |
| `check_interval` | `float` | `15.0` | Seconds between checks for this worker. |
| `stale_after` | `float` | `60.0` | A `last_seen_at` older than this marks the process hung. |
| `startup_grace` | `float` | `15.0` | Grace period after spawn before checks start, so a child has time to register and heartbeat. |
| `consecutive_failure_limit` | `int` | `3` | Consecutive failed queries before the worker is declared dead, so a transient database outage does not kill healthy workers. |

### Process-isolated actors in a workgroup

Every child imports the shared `actors` registry and pre-warms its own isolated
process pool whenever that registry contains any `@actor(isolate=True)` handler,
regardless of which queues the child consumes (stored queue assignments can change
after boot). `TASKQ_ISOLATE_POOL_SIZE` (or its CPU-count default) therefore
multiplies by the number of workers.

At startup the supervisor emits `workgroup-isolated-pool-sizing` with
`worker_count`, `per_worker_pool_sizes`, and `total_isolated_children`, and each
worker logs `isolated-pool-opened` with its own `pool_size`, `actor_count`, and
`queues`. In memory-constrained containers, set `TASKQ_ISOLATE_POOL_SIZE` explicitly
or give isolated actors a dedicated registry and workgroup.

## Running a workgroup

```shell
taskq workgroup start workgroup.toml
```

The supervisor runs in the foreground until SIGTERM or SIGINT. SIGHUP is not a stop
signal; it is forwarded to every living child for credential rotation.

### Validating a config

```shell
taskq workgroup validate workgroup.toml
```

Prints a summary of the config and each worker without starting anything. It exits 1
when the config is invalid, when `actors` cannot be resolved, or when a worker's
`di_registry` cannot be resolved or fails its graph check. It also warns about an
actor whose queue no `[[workers]]` entry consumes; that stays a warning because
another workgroup may consume it.

Validation imports the `actors` module, so run it where the application is
importable: the deployment image, not a bare CI checkout. Resolving up front turns a
spawn-crash-and-respawn cascade into one message naming the reference.

Unknown TOML keys are a warning, never a failure. The supervisor logs
`workgroup.unknown_config_keys` naming the table (and the worker, for a `[[workers]]`
typo), and `workgroup validate` prints the same entries on stderr while exiting 0. A
typo reads as configured but never reaches the setting it resembles
(`check_intervl` leaves `check_interval` at its default), so fix the spelling.

### Shutdown and exit codes

On shutdown:

1. SIGTERM goes to every child, and `/ready` answers `503 shutting_down` while
   `/live` stays `200`.
2. The supervisor waits up to `shutdown_grace` seconds.
3. Remaining children are SIGKILLed and stream/respawn tasks are reaped.
4. Owned resources tear down in LIFO order: the health-check PostgreSQL pool closes
   first, then the TCP health listener stops.
5. A clean signal shutdown logs `workgroup-shutdown-complete` and exits 0. A fatal
   background loop crash logs `workgroup-background-task-failed`, runs the same child
   drain and LIFO teardown, omits the completion line, and propagates the
   `ExceptionGroup` so the process exits non-zero with a traceback.

| Code | Condition |
|---|---|
| `0` | Clean shutdown after `SIGTERM` or `SIGINT` |
| `1` | Startup refusal: unreadable config, invalid config (including unsafe worker names or port collisions), invalid environment value (`DotEnvModelError`), a missing non-dev `TASKQ_HEALTH_TOKEN` with TCP health enabled, a TCP health bind failure (`HealthTcpBindError`), or health-pool initialisation failure |
| Non-zero (traceback) | A fatal background loop crash or unexpected mid-run error, after draining children and closing owned resources |

## Supervisor aggregate TCP health & child port isolation

In a workgroup, TCP health port ownership belongs only to the supervisor:

- Every child receives `--no-health-tcp` and binds only its per-generation Unix
  socket, even when `TASKQ_HEALTH_PORT` is present in the environment or `.env`.
- When `[supervisor].health_port` or `TASKQ_HEALTH_PORT` is set and
  `TASKQ_HEALTH_ENABLED` is `true`, the supervisor binds one TCP listener on
  `[supervisor].health_host` serving `GET` and `HEAD` on `/live` and `/ready` (never
  `/tasks` or `/metrics`).
- With `TASKQ_HEALTH_ENABLED=false` the supervisor skips token enforcement and
  binding; a still-configured port emits `workgroup-health-http-disabled-with-port`
  and `workgroup validate` reports the suppressed port.
- On success the supervisor logs `workgroup-health-http-server-started` with `host`,
  `bound_host`, and `bound_port`. For `health_port = 0` it resolves and binds one
  listening address (preferring IPv4) so `bound_port` identifies the live socket. A
  port that cannot be bound logs `workgroup-health-http-bind-failed` and fails closed
  with `HealthTcpBindError` before any child spawns.

### Aggregate `/live` and `/ready` semantics

- `GET` or `HEAD /live` returns `200 {"status":"ok"}` when the supervisor's event loop
  is responsive and at least one worker has not exhausted its restart budget. It
  returns `503 {"status":"unhealthy"}` (with a `reason` when the loop is
  unresponsive) when the loop is unresponsive or every worker has latched `gave_up`.
  It stays responsive during graceful shutdown while children drain.
- `GET` or `HEAD /ready` returns `200` only when the supervisor is not shutting down,
  its loop is responsive, every worker has a live current-generation process, and
  every child's Unix socket answers HTTP `200` on `/ready`. Otherwise it returns
  `503` with a per-worker status using stable reason codes: `starting`,
  `socket_unreachable`, `probe_timeout`, `probe_error`, `sweep_deadline_exceeded`,
  `not_ready`, `invalid_response`, `restarting`, `permanently_failed`,
  `shutting_down`. `probe_timeout` means the child exhausted its own budget,
  `probe_error` means a supervisor-side error occurred, and `sweep_deadline_exceeded`
  means the aggregate deadline expired before that child's check finished. On
  SIGTERM or SIGINT, `/ready` answers `503 shutting_down` without starting new child
  checks.
- Concurrent `/ready` requests share one in-flight sweep, capped at 16 concurrent
  Unix-socket checks (`waves = max(1, ceil(worker_count / 16))`). The per-child
  budget is `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT + 3 * TASKQ_HEALTH_PG_PING_TIMEOUT
  + 1.0s + 0.5s` (7.1 s at the defaults: dispatcher pool acquire and query, slot-pool
  ping, event-loop check, one readiness-check budget, and transport margin). Because
  registered readiness checks run sequentially with
  `TASKQ_HEALTH_READINESS_CHECK_TIMEOUT` applied per check, keep their combined
  duration inside that budget. The aggregate deadline is `waves * per_child + 1.0s`:
  8.1 s for 1 to 16 workers, 15.2 s for 17 to 32, 29.4 s for 49. Set your
  orchestrator `timeoutSeconds` above the aggregate deadline. Completed checks are
  never cached.

### Authentication on the supervisor TCP health listener

The listener follows the same fail-closed bearer-token policy as `taskq ui serve`:

- Set `TASKQ_HEALTH_TOKEN` to a non-empty printable ASCII secret (no spaces, tabs, or
  control characters; trailing newlines from file-backed secrets are rejected).
  Every `GET` and `HEAD` must carry one valid `Authorization: Bearer <token>` header.
  Missing, wrong, or duplicate headers, or any malformed request header, receive
  `401` with `WWW-Authenticate: Bearer`.
- Outside `dev` / `development`, an empty token with the default
  `TASKQ_HEALTH_REQUIRE_TOKEN=true` refuses startup and fails
  `taskq workgroup validate` before any child spawns.
- In `dev`, or with `TASKQ_HEALTH_REQUIRE_TOKEN=false`, the listener serves
  unauthenticated and logs one `workgroup-health-no-token` warning.

#### Kubernetes authenticated health check

Kubernetes does not expand `$(VAR)` inside `httpGet.httpHeaders[].value`. Render the
header at deploy time (Helm, Kustomize, ExternalSecrets) and set `timeoutSeconds`
above the aggregate deadline:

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

#### Azure Container Apps authenticated health check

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

If your platform cannot attach custom headers and network policy already restricts the
container port, set `TASKQ_HEALTH_REQUIRE_TOKEN=false` explicitly.

### Prometheus metrics in workgroups

The supervisor does not aggregate `/metrics` across children. Ambient
`TASKQ_METRICS_PORT` is never forwarded: when at least one worker omits an explicit
`[[workers]].metrics_port`, the supervisor emits one `workgroup-metrics-port-ignored`
warning and passes `--no-metrics-tcp` to those children. For children without an
explicit port, the supervisor also neutralises inherited OTel Prometheus pull
variables (`OTEL_METRICS_EXPORTER=prometheus`, `OTEL_EXPORTER_PROMETHEUS_PORT`,
`OTEL_EXPORTER_PROMETHEUS_HOST`) and emits
`workgroup-otel-prometheus-pull-ignored`, while preserving other exporters such as
`otlp` or `console`. For children with an explicit port, inherited
`OTEL_EXPORTER_PROMETHEUS_PORT` is stripped so it cannot override or collide.

To export worker metrics from a workgroup:

- **Recommended: OTLP push.** Configure `OTEL_EXPORTER_OTLP_ENDPOINT` so every child
  pushes its own series without opening scrape ports.
- **Explicit per-worker scrape ports.** Set a unique `metrics_port` (`1..65535`) on
  each `[[workers]]` entry. The key is excluded from `[defaults]`, and both
  `validate` and `start` reject duplicate values or a collision with the supervisor
  `health_port`.

## How health checking works

The health-check loop queries the `workers` table with the supervisor's instance ID
and the worker's label:

```sql
SELECT pid, last_seen_at FROM workers
WHERE workgroup_instance = $1 AND worker_label = $2
ORDER BY last_seen_at DESC LIMIT 1
```

The query is covered by the `workers_wg_lookup_idx` partial index. A worker is
healthy when a matching row exists, its `pid` matches the child's OS process ID, and
`last_seen_at` is within `stale_after` seconds. A PID mismatch or a stale heartbeat
restarts the child.

## Correlation model

Each workgroup instance generates a UUIDv7 at startup and passes it to every child as
`--workgroup-instance`. The child stores it in `workers.workgroup_instance` beside its
`worker_label`:

- `worker_label` is the `[[workers]].name` (for example `"api"`, `"batch"`).
- `workgroup_instance` is regenerated on every supervisor start, so it distinguishes
  pod restarts and deployments.

## Restart policy

Two failures trigger a restart and consume the same budget:

- a child process exits, zero or non-zero;
- a child cannot spawn at all (broken command line, missing binary, permission
  error). Never-spawned children are retried exactly like exited ones.

On either trigger the supervisor:

1. Records the attempt in a rolling `burst_window`.
2. If attempts in the window exceed `burst_limit`, latches give-up for that child:
   one critical `workgroup-burst-limit-exceeded` is logged and the child is never
   scheduled again. Recovery requires restarting the workgroup.
3. Otherwise waits for the exponential backoff delay, then spawns a fresh child with
   the same configuration.

Each retry logs `workgroup.restart_scheduled` with `reason` of `child_exit` or
`spawn_failed`. The backoff resets to `backoff_initial` after a stable period with no
restart attempts.

A failed output pump is not a restart trigger: the supervisor logs
`workgroup.stream_pump_failed` and the child keeps running without forwarded output.

## Credential rotation (SIGHUP)

Each child supports SIGHUP credential hot-reload: the reload coordinator rebuilds
every factory-backed pool, connection, and Redis client with fresh credentials
without dropping the process. One signal therefore rotates a whole workgroup:

```shell
kill -HUP $(pgrep -f "taskq workgroup start")
```

The supervisor has its own SIGHUP handler, because the signal's default disposition
would terminate the supervisor and orphan every child. The handler rotates the
supervisor's health-check pool when it is provider-backed and forwards SIGHUP to each
living child (`workgroup-reload-signal`, with the child count).

Production details:

- **Children mid-restart are skipped.** A child with no live process receives
  nothing; its replacement starts with current credentials anyway.
- **A SIGHUP during shutdown is ignored.** Reloading pools that are about to be torn
  down is wasted work.
- **Reload failures never kill anything.** A failed rotation logs
  `credentials-reload-failed` and the resources it would have replaced stay live;
  re-send SIGHUP after fixing the credential source.
- **Windows has no SIGHUP.** Use `TASKQ_RELOAD_INTERVAL` instead, which rotates both
  the children's resources and the supervisor's health pool.
- **The health-check pool rotates with the rest.** A static-DSN health pool has
  nothing to rotate and is left alone.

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

Each replica runs its own supervisor with its own `workgroup_instance` UUID, so
workers from different replicas stay distinguishable in the database.

### Docker Compose or systemd

```shell
taskq workgroup start /etc/taskq/workgroup.toml
```

The process runs in the foreground with no daemonisation; your init system or process
manager keeps it alive.

## Limits

- The supervisor is a single process. If it dies (for example, OOM), its workers are
  orphaned and are eventually reclaimed by the PostgreSQL recovery sweep. Run it under
  a process manager for automatic restart.
- Workers do not pick up config changes at runtime. Update the TOML and restart the
  supervisor.
- Health checking needs one PostgreSQL pool per supervisor instance, sized to
  `health_worker_count + 1` per generation. A provider-backed rotation briefly
  overlaps the old and replacement pools, so the connection peak is
  `2 × (health_worker_count + 1)`.

## See also

- [Workers](workers.md): worker loops, concurrency, shutdown
- [Dependency injection](dependency-injection.md): registry shapes and validation
- [Deployment](deployment.md): platform recipes
- [Managed identities](managed-identities.md): credential providers
