# Actor Patterns Demo

A self-contained runnable package that demonstrates five core TaskQ
actor-layer patterns against a real PostgreSQL schema and real worker
processes. The package uses public TaskQ APIs for the demonstrated
operations. Direct SQL is limited to durable-row inspection, scenario setup,
and temporary-role administration: `defaults` writes operator-tuned
`default_priority` and `actor_tags` to `actor_config` because
`taskq actor-config set` covers only `max_concurrent`, `max_pending`, and
`result_ttl`; `events` ages its own `job_events` rows before the production
retention sweep; `reload` provisions, rotates, and drops only its temporary
roles.

## Prerequisites

- A reachable PostgreSQL 18 instance. Redis is not required.
- Repository dependencies installed (for example with `uv sync --locked
  --all-extras --group dev`).
- The `reload` scenario creates and drops two temporary PostgreSQL roles,
  so its database user needs role-creation privileges. The default
  `taskq` user started by the container command below is a superuser.
- The `isolation` scenario requires POSIX process-group support, and the
  `reload` scenario sends SIGHUP. Running `--scenario all` therefore
  requires a POSIX platform.

Start a local PostgreSQL 18 container if you do not already have one:

```sh
docker run -d --name taskq-actor-patterns-pg \
  -e POSTGRES_USER=taskq \
  -e POSTGRES_PASSWORD=taskq \
  -e POSTGRES_DB=taskq \
  -p 5432:5432 postgres:18-alpine
```

The demo reads `TASKQ_PG_DSN` for the database endpoint and
`TASKQ_SCHEMA_NAME` for the schema (default `actor_patterns_demo`). The
schema is migrated automatically when the command starts. The schema is
left in place for inspection after the run.

## Run

Run from the repository root:

```sh
export TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq
export TASKQ_SCHEMA_NAME=actor_patterns_demo

uv run --no-sync python -m examples.actor_patterns_demo --scenario defaults
uv run --no-sync python -m examples.actor_patterns_demo --scenario dlq
uv run --no-sync python -m examples.actor_patterns_demo --scenario events
uv run --no-sync python -m examples.actor_patterns_demo --scenario isolation
uv run --no-sync python -m examples.actor_patterns_demo --scenario reload
uv run --no-sync python -m examples.actor_patterns_demo --scenario all
```

Pass `--dsn` and `--schema` to override the environment for one run.
Every scenario prints plain story lines and one machine-readable
`EVIDENCE` JSON line describing the values it observed.

## What each scenario proves

### `defaults`

- A real worker boot sync writes each actor's declared `priority` and
  `tags` into `actor_config`.
- A client configured with `TASKQ_ACTOR_DEFAULTS=stored` applies the
  stored priority and tags instead of the declaration.
- A sub-job enqueued through `SubJobEnqueuer` merges tags in order:
  the child's stored actor defaults, then the inherited parent job tags,
  then the per-call tags.
- `taskq actor-config diff --actors ...`, `taskq actor-config get`, and
  `taskq actor-config list` read the stored rows and report the diff
  against the declarations.

### `dlq`

- A terminally failed job is captured as an open dead-letter entry.
- `list_dead_letters` returns the open entries.
- `redrive_dead_letter` creates and executes a new clone job; the
  redriven entry closes as `redriven` and names the clone.
- Retrying the redriven source job is refused and leaves it failed.
- `discard_dead_letters` closes the other entry as `discarded` without
  running it.

### `events`

- A consumer tails `watch_events` from a persisted cursor file.
- Progress after delivery is checkpointed atomically; a consumer that
  stops before persisting its cursor resumes from the stale cursor.
- The resumed consumer sees the duplicate delivery, deduplicates it by
  `event_id`, and catches up on every committed event while a burst of
  jobs runs through the worker.
- After the consumed events age past the retention window and the
  production retention deleter advances the prune watermark, resuming
  from the stale cursor raises `EventRetentionGapError` naming the lost
  cursor and the deleted watermark. The worker's scheduled retention is
  disabled so the scenario's explicit production sweep is the only deleter.

### `isolation`

- `ctx.for_each(..., abort_on=...)` collects an ordinary item failure,
  propagates the abort error immediately, and does not start later items.
- An `@actor(isolate=True)` crashing job runs in a child process with a
  different PID and parks on a gate file while a sibling isolated job
  completes in another child process.
- After the crashing child exits abruptly, the worker contains the death
  as `IsolatedProcessCrashedError`, stays alive, and completes a
  follow-up isolated job in a replacement child.

### `reload`

- Two temporary local PostgreSQL roles are created with runtime-generated
  passwords and published through a file-backed credential provider. No
  password is committed to the repository.
- `ReloadSchedule(configured=3600, cap_by_lease=True)` derives a shorter
  cadence from the granted lease duration.
- A live worker built through `build_worker_connections` rotates its
  dispatcher, heartbeat, and worker pools plus its notify connection and
  its leader, monitor, and cron connections in place on SIGHUP.
- `TaskQ.reload_credentials()` rotates the client pool to the second
  role.
- Connection counts stay the same under the second role, the maintenance
  leader and its election instant are preserved, and a job submitted
  after the rotation succeeds.
- Both temporary roles and all connection pools are removed on success,
  failure, cancellation, or timeout.
