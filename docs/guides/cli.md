# CLI reference

The `taskq` command runs workers, applies migrations, inspects and operates on
jobs, queues, schedules, workflow runs, and dead letters, and serves the admin
UI. This page groups the commands by task with the flags you will use most.

Run `taskq <command> --help` for the full option list.

## Installation and entry points

```sh
pip install taskq-py
python -m taskq --help
taskq --help
```

The package installs a `taskq` console script. `python -m taskq` is the same
entry point.

Optional extras:

| Extra | Adds |
|---|---|
| `taskq-py[fastapi]` | the admin UI |
| `taskq-py[oidc]` | OIDC SSO |
| `taskq-py[saml]` | SAML SSO |
| `taskq-py[prometheus]` | the Prometheus metrics reader |
| `taskq-py[otel]` | the OTLP exporter |
| `taskq-py[reload]` | `taskq dev` file watching |

## Global settings

Every Postgres-backed command reads:

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_PG_DSN` | `postgresql://taskq:taskq@localhost:5432/taskq` | base DSN, fallback for both role DSNs |
| `TASKQ_PG_DSN_DIRECT` | none | direct Postgres DSN for session-scoped work and DDL |
| `TASKQ_PG_DSN_POOLED` | none | pooled DSN for transactional work |
| `TASKQ_SCHEMA_NAME` | `taskq` | schema holding the TaskQ tables |

Commands that need session-scoped connections or DDL use the direct DSN:
`worker` direct roles, `migrate up`, `migrate disable-hypertables`,
`roles apply`, `roles verify`, `ui serve`, `doctor`,
`taskq actor-config move-queue`, `taskq queue migrate`, and the workflow write
verbs. Commands that only need short transactions can use the pooled DSN:
`taskq job cancel/retry/cancel-where`, `taskq dlq *`, and the read-only
commands.

Every Postgres-backed command accepts `--pg-credential-provider
<module:attr>` and falls back to `TASKQ_PG_CREDENTIAL_PROVIDER`. Use it for
rotating credentials instead of a static password. `taskq.auth:USE_STATIC_CREDENTIALS`
keeps the DSN password deliberately. An unusable reference exits `1` before a
connection opens.

`worker` and `ui serve` also accept `--redis-credential-provider`.

See [Configuration](configuration.md) for the full setting list.

## Running a worker

```sh
taskq worker --actors myapp.actors:registry --queues default --queues email
```

`--actors` is required and takes a `module:attr` reference to a mapping or
iterable of actors. The reference is resolved at startup.

Common flags:

| Flag | Purpose |
|---|---|
| `--queues QUEUE` | queues to consume; repeat per queue; overrides `TASKQ_QUEUES` |
| `--max-concurrency N` | concurrency for this process; overrides `TASKQ_MAX_CONCURRENCY` |
| `--poll-interval SECONDS` | fallback poll cadence |
| `--worker-label LABEL` | label recorded on the worker row and in telemetry |
| `--worker-group GROUP` | OTel consumer-group label; does not route work |
| `--queue-concurrency-reserved JSON` | per-queue reserved slots, for example `{"default": 2}` |
| `--queue-concurrency-weights JSON` | per-queue elastic sharing weights |
| `--health-socket-path PATH` | health Unix socket; give each process a unique path |
| `--no-health-tcp` | disable the TCP health listener |
| `--metrics-port PORT` | Prometheus scrape listener; off unless set |
| `--no-metrics-tcp` | disable the metrics listener |
| `--di-registry MODULE:ATTR` | the worker's provider registry |
| `--pg-credential-provider MODULE:ATTR` | rotating Postgres credential |
| `--redis-credential-provider MODULE:ATTR` | rotating Redis credential |

`--force-update-actor-config` allows one boot to adopt a code-side `metadata`
change. Never leave it set. It does not change queue assignment or capacity
fields.

### Worker exit codes

| Code | Meaning |
|---|---|
| `0` | clean shutdown, or `--until-idle` drained with all jobs succeeded |
| `1` | startup failure or runtime error |
| `2` | watchdog force-exit, emitted by the process rather than the CLI |
| `3` | `--until-idle`: some jobs failed during the drain |
| `4` | `--until-idle`: `--idle-max-runtime` expired before the drain finished |

Startup refusals such as `ActorConfigDriftList`, an unusable module reference,
a DI graph failure, or an authentication failure print a clean error naming the
cause and exit `1`.

### Until-idle mode

`--until-idle` drains the queues and exits instead of running forever. The
related flags are `--idle-settle-window` (default 2 s), `--idle-poll-interval`,
and `--idle-max-runtime`. The quiet window closes the race where a producer
enqueues between the drain check and shutdown.

```sh
taskq worker --actors myapp.actors:registry --queues default \
  --until-idle --idle-settle-window 1.0 --idle-poll-interval 0.5
```

## Development mode

```sh
taskq dev myapp.actors:registry --watch src/myapp
```

`taskq dev` spawns `taskq worker`, watches the given paths, and restarts the
worker on change with a fresh interpreter. `--grace-period` sets the seconds
between SIGTERM and SIGKILL (default 5). `--di-registry` is passed to each child.

It requires the `reload` extra; without `watchfiles` it exits `1` with an
install hint. Do not run it in production.

## Migrations

```sh
taskq migrate status
taskq migrate up
```

`migrate status` prints applied and pending migrations, the schema name, and
any invalid indexes or checksum drift. It exits `1` when a blocking condition
is present.

`migrate up` applies pending migrations. Useful flags:

| Flag | Purpose |
|---|---|
| `--phase` | apply only the pre or post phase |
| `--target` | stop at a specific migration |
| `--max-steps N` | bound how many migrations one run applies |
| `--ddl-lock-timeout SECONDS` | give up cleanly when a DDL lock is held |
| `--allow-checksum-drift` | adopt a changed migration body deliberately |

```sh
taskq migrate disable-hypertables
```

`migrate disable-hypertables` converts the TimescaleDB hypertables back to
plain tables. See [TimescaleDB](timescaledb.md).

Run migrations before workers claim work. The worker ignores
`TASKQ_MIGRATE_ON_START` and logs `migrate-on-start-ignored-by-worker`.

## Database roles

`taskq roles` implements the least-privilege role baseline and shared-owner
pattern described in [Database roles](database-roles.md). All three commands
take `--owner-role`, repeatable `--migration-role`, repeatable `--runtime-role`,
`--schema`, `--exclude-workflows`, and `--exclude-leader`.

| Command | Purpose |
| --- | --- |
| `taskq roles sql` | Render the apply or verify SQL to stdout without connecting. |
| `taskq roles apply` | Apply shared ownership, default privileges, and minimal runtime grants. |
| `taskq roles verify` | Run the read-only catalog check and exit `1` on any finding. |

`roles sql` accepts `--mode apply|verify` (default `apply`). Pipe its output to
`psql -v ON_ERROR_STOP=1`; verify mode raises when any finding is present.

`roles verify` accepts `--json` to print one document with `ok`, the schema and
role configuration, and per-finding `code`, `message`, `role`, `object_name`,
and `privilege` fields. It exits `0` when every check passes and `1` when any
finding is returned. `roles apply` prints a one-line summary and exits `0` on
success or `1` on validation, connection, or privilege failure. Both connect
through `TASKQ_PG_DSN_DIRECT` (falling back to `TASKQ_PG_DSN`) and accept
`--pg-credential-provider` with `TASKQ_PG_CREDENTIAL_PROVIDER` as the fallback.
Invalid identifiers and overlapping roles exit `1` before any connection opens,
and credentials never appear in error output.

## Inspecting jobs

```sh
taskq job show <job_id>
taskq job events <job_id>
```

`job show` reads `jobs` first and falls back to `jobs_archive`, so a pruned job
is shown rather than reported missing. `--payload` includes the payload.
`--traceback` includes the stored traceback.

`job events` prints the event timeline: kind, time, and detail. A job with no
events prints `no job_events rows` and exits `0`.

## Operating on jobs

```sh
taskq job cancel <job_id> --reason "operator request"
taskq job retry <job_id>
```

`job cancel` takes a pending or scheduled job straight to `cancelled`. A running
job gets a cooperative cancel request that the worker acts on.

`job retry` re-pends a resting job. Every terminal status is a valid source,
including `succeeded` and `abandoned`. It refuses a running job, a job that is
already queued, a job whose dead-letter episode was already redriven, and a
workflow graph node or `__flow__` root. The attempt counter is not reset; the
deadline is cleared only when it has already elapsed.

### Bulk cancel

```sh
taskq job cancel-where --queue default --status pending --dry-run
taskq job cancel-where --queue default --status pending --reason "bad deploy"
```

`cancel-where` refuses to run with no filter. Flags:

| Flag | Purpose |
|---|---|
| `--queue` | exact queue |
| `--status` | repeatable status filter |
| `--actor` | actor name |
| `--tag` | repeatable tag filter |
| `--older-than` | duration such as `30m`, `2h`, `7d` |
| `--reason` | recorded on every matched job's `cancel_request` event |
| `--dry-run` | print the count and sample ids; write nothing |

Workflow graph nodes and `__flow__` roots are skipped; cancel a run with
`taskq flows cancel`.

## Queues

### Inspect depth and configuration

```sh
taskq queues depth
taskq queues list
taskq queues get <queue>
taskq queues partitions <queue>
```

`queues depth` prints pending, scheduled, running, and failed counts per queue,
plus the age of the oldest pending job. Live rows (pending, scheduled, running)
are grouped by their effective routing queue, so override rows and
assignment-routed rows appear under the queue that serves them; failed rows
keep the recorded placement label. `queues get` shows mode, cap, per-key
budget, pause state, and `retiring_at`. `queues partitions` lists the
partitions of a round-robin queue that hold slots, with `--limit` and `--after`
for paging.

### Set the dispatch mode

```sh
taskq queues set-mode email round_robin
```

The default is `strict_fifo`. On a strict-FIFO queue, `fairness_key` is stored
and ignored. On a round-robin queue, jobs without a `fairness_key` collapse into
one cohort where round robin behaves like FIFO.

### Set caps

```sh
taskq queues set-max-concurrent email --max-concurrent 20
taskq queues set-max-concurrent email --clear

taskq queues set-max-concurrent-per-key email --max-concurrent-per-key 3
taskq queues set-max-concurrent-per-key email --clear
```

The queue cap is a strict leased-slot limit, 1 to 10000. A shrink or clear
marks surplus running jobs as draining. Setting `0` is refused; a per-actor
drain uses `taskq actor-config set ACTOR --max-concurrent 0`.

The per-key budget applies only to round-robin queues.

### Pause and resume

```sh
taskq queues pause email
taskq queues resume email
```

Pause stops new claims. Running jobs finish, and cron keeps producing, so depth
can keep growing by design. A repeated pause keeps the original pause instant.

### Retire a queue and retarget overrides

```sh
taskq queues retire email
taskq queues retirement-status email
taskq queues retirement-status email --json
# Choose one: move the pinned rows onto a new queue, or clear the pins.
taskq queues retarget-overrides --from email --to billing
#   -- or --
taskq queues retarget-overrides --from email --clear
# Optional recovery if the retirement was a mistake:
# taskq queues unretire email
```

`queues retire` closes a queue to new placements and refuses while any actor is
still assigned to it. It also refuses until the `01.00.61` post phase has
installed the assignment fence; apply that phase after the previous release's
workers are gone, then retry. `queues retirement-status` prints the bounded blocker
breakdown and exits `0` (reporting `safe_to_stop_consumers: true` in `--json`)
only when the queue is retiring (`retiring_at` set) and no blocker remains;
it exits `1` when the queue is not retiring (it still accepts new placements,
so stopping its consumers would strand them) or while any blocker remains. It
exits `2` on an invalid queue name or a read deadline: the reason goes to
stderr, no status document is printed (including with `--json`), nothing
changed, and the read is safe to re-run. Exit `2` is an input or read failure,
not a drain verdict; only exit `1` is the negative drain verdict.
`--json` prints the same document, including per-category counts, `blocking`,
`capped`, `retiring_at`, and `safe_to_stop_consumers`. Blockers are actor
assignments, hot override rows in any status (pending or scheduled, running,
and terminal retryable), non-override producer pending or scheduled rows, and
assignment-routed pending or scheduled rows. Each category is counted under a
bounded cap (`1000` by default) and reports `capped` when it saturates. `queues
retarget-overrides` rewrites only `queue_override` in bounded committed
batches, preserving the placement label, and wakes the target queue (or
broadcasts a wake on `--clear`). A retiring `--to` target is refused, and a
`--clear` whose ordinary routing target is retiring is refused the same way.
`--batch-size` sets rows per committed batch. A mid-run batch timeout leaves
committed progress and is safe to re-run. `queues unretire` clears the retiring
state. Retirement waits for an already-accepted transactional placement to
commit or roll back before it can complete, so a later zero-blocker read cannot
miss that row. `queues retire` and `unretire` exit `2` on
a refusal or invalid name. `queues retarget-overrides` exits `1` when the caller
does not supply exactly one of `--to` and `--clear`, and `2` for other argument
errors, a refusal, or an aborted batch.

## Actor configuration

```sh
taskq actor-config list
taskq actor-config get my_actor
taskq actor-config diff --actors myapp.actors:registry
```

`list` shows every stored row. `get` shows one. `diff` compares stored rows
with the code literals in a registry and reports the owner and each field.

`list`, `get`, and `set` print the actor's synced enqueue defaults beside
capacity. `diff` prints a header line stating the active `TASKQ_ACTOR_DEFAULTS`
mode and reports `literal`, `stored`, `client`, and `fire` (each with its
source) for `default_priority` and `actor_tags`. `client` reflects what
producer enqueues apply under `TASKQ_ACTOR_DEFAULTS`, while `fire` reflects
server-side fires (cron, DST `allof` twins, and Admin run-now), which always
prefer a non-NULL stored value over the declaration. A row no
defaults-declaring boot has synced yet carries SQL `NULL`, which prints as
`<unsynced>`; an authoritative empty tag list prints `()` and a zero priority
prints `0`. The three states are deliberately distinct: on client enqueue
paths under `TASKQ_ACTOR_DEFAULTS=stored` and on server-side fires, a stored
`0` or `()` wins over the declaration, while `NULL` falls back to it.

`diff` exits `1` only on gate-failing drift: a registry actor with no stored
row, a queue assignment mismatch, or a metadata mismatch. Capacity-only and
actor-defaults-only differences exit `0`: capacity differences are non-blocking
under either capacity owner, and both actor-default columns are code-owned,
converging at the next worker boot (`actor-config-defaults-change`).

```sh
taskq actor-config set my_actor --max-concurrent 10
taskq actor-config set my_actor --max-pending 500 --result-ttl 24h
taskq actor-config set my_actor --clear-max-concurrent
```

`set` changes capacity fields on an existing row. It does not create a row; a
worker registration does. `--clear-max-concurrent` stores `NULL`, which means
uncapped. `set` never writes `default_priority` or `actor_tags`: both columns
are code-owned and converge from the `@actor(...)` declaration at the next
worker boot.

```sh
taskq actor-config deregister my_actor
taskq actor-config deregister my_actor --force --purge-queue
```

`deregister` runs safety checks before deleting the row. `--force` cancels
pending and scheduled jobs and disables cron schedules while still refusing
active workflow-owned rows and running jobs. `--purge-queue` also removes the
queue definition only when no actor assignment remains, no hot row has a
`queue_override` pointing at it (any status), no pending, scheduled, or
running non-override row is effectively routed to it, and no actor queue move
onto it is in flight.

```sh
taskq actor-config move-queue my_actor new_queue
```

`move-queue` copies the old queue's mode, `max_concurrent`,
`max_concurrent_per_key`, and pause state to the target when the target has no
row, moves non-override pending and scheduled rows from the source and any
abandoned target queue in bounded batches, and then flips the assignment while
holding a per-actor move lock bounded by `lock_timeout_ms` (default 30 seconds
in the library and CLI). The move also holds the target queue's move slot,
shared, from the carry to the flip, so a concurrent `deregister` with
`--purge-queue` cannot delete the carried configuration mid-move: that purge
piece refuses and reports `queue_purged=false`. After the move, the moved
actor's assignment keeps the queue from being purged. Durable override rows
stay pinned to the source queue and are reported as
`override_jobs_on_old_queue`; retarget or clear them
before retiring that queue. A retiring target queue refuses the move. Re-running after an abort
continues where it stopped and drains rows already committed to an abandoned
target. Completion and abandoned-target recovery are guaranteed for the source
queue and every abandoned target the bounded drain observed. Before flipping
the assignment, the move takes the exclusive queue lifecycle lock on the source
queue and on each of those abandoned targets, then refuses completion while
stranded rows remain on an abandoned target. A producer placement still in
flight into an observed abandoned target either commits before that lock and
is refused by the guard, or waits until the flip completes. A source placement
still in flight at that lock is included in `pending_jobs_on_old_queue` when
it commits first. A producer that concurrently places a row on a queue absent
from the observed set, or keeps placing rows on
an old or abandoned queue after the flip commits, is producer-side residual
outside that guarantee and is served by that queue's consumers. Quiesce stale
producers targeting old or abandoned queues before moving.
Inside a caller transaction with a fixed snapshot (`REPEATABLE READ` or
`SERIALIZABLE`), the move can only see, drain, and guard rows visible in that
transaction's snapshot, so rows committed after the snapshot began remain
invisible and need a fresh `READ COMMITTED` transaction or an
out-of-transaction direct connection to recover. The CLI runs in `READ
COMMITTED` and gets this guard.

The move lock is session-scoped outside a caller transaction, so the command
dials `TASKQ_PG_DSN_DIRECT` and a pooled-only pod exits `1` before connecting.
Lock contention on either of the move's locks raises
`ActorMoveLockTimeoutError` with nothing written and
exits `2` with an actionable message. A move that cannot verify direct-session
affinity also exits `2`.

`taskq queue migrate` is the older single-actor move verb and has the same
connection, locking, recovery, and exit-code contract.

## Dead letters

```sh
taskq dlq list --limit 50
taskq dlq show <dead_letter_id>
taskq dlq redrive <dead_letter_id>
taskq dlq redrive --all --reason retries_exhausted --limit 100 --dry-run
taskq dlq discard <dead_letter_id> --reason-text "provider retired"
```

`list` filters by `--actor`, `--queue`, `--error-class`, `--reason`,
`--owner-kind`, and `--limit`, with `--cursor` for paging and `--json` for
machine output.

`redrive` clones the source job and leaves the source terminal. It accepts
`--all` with the same filters, `--max-attempts`, `--time-budget`, and
`--dry-run`. Workflow-owned nodes, batch members, indefinite rows past their
deadline, and active singletons refuse redrive and name the right command.

`discard` closes episodes without re-running them and requires
`--reason-text`.

## Workflow runs

```sh
taskq flows list --limit 20
taskq flows status <run_id>
taskq flows holds <run_id>
taskq flows status <run_id> --app myapp.workflows:app
```

`flows list` shows runs newest first with derived statuses. `flows status`
explains what happened, where the run is blocked, and what to do next. `holds`
lists pending human holds. With `--app`, `status` also compares the run's node
inventory against the current registry and names stranded nodes.

```sh
taskq flows signal <run_id> <node> '{"verdict": "approve"}' --app myapp.workflows:app
taskq flows resolve <hold_id> '{"verdict": "approve"}' --app myapp.workflows:app
taskq flows abandon <hold_id> --reason "no longer needed"
```

`signal` and `resolve` validate the JSON against the bound gate's models before
any row moves; a bad payload exits `1` and leaves the hold in place. Without
`--app`, both refuse.

`abandon` fails the wait closed; the body sees `Expired`. Timer holds refuse
because only the clock resolves them.

```sh
taskq flows cancel <run_id> --reason "superseded"
taskq flows retry <run_id> <node> --reason "dependency fixed"
```

`cancel` runs the engine's cancel cascade. `retry` re-opens a failed node and
its blocked closure. Other terminal node states, cancelled runs, and a
`__flow__` root need a new run under a new `run_key`. Both bound each pool
checkout by `TASKQ_ADMIN_ACQUIRE_TIMEOUT` (5 seconds by default), so a
saturated or wedged pool fails the command instead of hanging it.

`list`, `status`, and `holds` are read-only and safe against production.

## Workflow step cache

```sh
taskq wf cache list --limit 50
taskq wf cache evict --flow <run_id>
taskq wf cache evict --address-prefix myapp.report
taskq wf cache evict --all --yes
```

`wf cache list` shows entries in `wf_step_cache`, optionally filtered by
`--address-prefix`. `evict` removes entries by `--flow`, `--step`, or
`--address-prefix`, or all of them with `--all --yes`.

## Doctor

```sh
taskq doctor --actors myapp.actors:registry
taskq doctor --actors myapp.actors:registry --platform-grace-seconds 120
```

`doctor` reports stored actor and queue configuration issues, unserved or
stranded work, retiring queues and their remaining blockers, capacity
inconsistencies, attributed worker stalls, traffic insights, storage mode,
PostgreSQL engine and hot-table health. It does not report leader liveness or
migration state. Each retiring queue finding reports the blocker breakdown,
capped state, and the CLI remedies (`taskq queues retirement-status`,
`taskq queues retarget-overrides`, and `taskq actor-config move-queue`). Doctor
always exits `0`; findings are text, not exit codes.

`--platform-grace-seconds` compares your orchestrator's stop grace against the
worker's modelled shutdown and reports a shortfall.

## Insights

```sh
taskq insights --window 24h
taskq insights --window 1h --queue default
```

`insights` renders the operational SQL layer as tables: wait distribution,
queue imbalance, actor backlog, drain estimates, overprovisioning, and the cron
ledger. `--window` is one of `1h`, `6h`, `24h`, `7d`. `--actor` switches the
wait view to per-actor rows. `--queue` narrows the queue-based reads; the cron
ledger has no queue dimension and refuses it.

See [Insights](insights.md) for how to read each table.

## Health checks

```sh
taskq health live
taskq health ready
taskq health metrics
```

The commands read the worker's health socket. Configure the connection with:

| Variable | Purpose |
|---|---|
| `TASKQ_HEALTH_SOCKET_PATH` | Unix socket path |
| `TASKQ_HEALTH_HOST` / `TASKQ_HEALTH_PORT` | TCP listener |
| `TASKQ_HEALTH_TOKEN` | bearer token when the server requires one |

`health live` exits `0` when the worker answers liveness and `1` otherwise.
`health ready` prints the JSON readiness body and exits `0` only when ready.
`health metrics` prints the Prometheus text the socket serves, including
`taskq_active_jobs`, `taskq_is_leader`, and `taskq_shutdown_phase`.

These commands check a worker's socket. For the admin process's
`/jobs/health/*` routes, use HTTP with the same bearer token.

## Admin UI

```sh
taskq ui serve
taskq ui serve --host 127.0.0.1 --port 8080
taskq ui serve --migrate
```

`ui serve` starts the admin server. Flags:

| Flag | Purpose |
|---|---|
| `--pg-dsn DSN` | override both role DSNs |
| `--schema NAME` | override the schema |
| `--redis-url URL` | override the Redis URL |
| `--host` / `--port` | bind address |
| `--migrate` | apply pending migrations before serving |
| `--pg-credential-provider` | rotating Postgres credential |
| `--redis-credential-provider` | rotating Redis credential |

A pooled-only configuration without a direct DSN exits `1` before connecting,
because the admin's `LISTEN` streams need a direct session. The move commands
follow the same direct-DSN rule because their per-actor move lock is
session-scoped outside a caller transaction.

See [Admin UI](admin-ui.md).

## Workgroups

```sh
taskq workgroup validate path/to/workgroup.toml
taskq workgroup start path/to/workgroup.toml
```

`validate` parses the TOML and prints `config OK, N worker(s)` without starting
anything. `start` runs the supervisor, which spawns one child per `[[workers]]`
entry and restarts failed children with backoff. It exits `0` on clean shutdown
and `1` on startup refusal, including a missing non-dev health token or a port
collision.

See [Workgroups](workgroups.md).

## Exit codes

| Code | Meaning |
|---|---|
| `0` | success |
| `1` | general failure or a negative status or health verdict; see the command's help |
| `2` | a usage error, or a refusal declared by a specific command (for example `retarget-overrides`'s retiring-target refusal or an aborted batch); also watchdog force-exit, emitted by the worker process |
| `3` | command-specific outcome, including an unknown actor or `taskq worker --until-idle` job failures |
| `4` | `taskq worker --until-idle`: idle max runtime exceeded |

## Related documentation

- [Configuration](configuration.md): every setting.
- [Operations](ops.md): when to use each command.
- [Runbooks](runbooks.md): alert response procedures.
- [Jobs and clients](jobs-clients.md): the programmatic equivalents.
