# The Fleet Demo: TaskQ's flagship surfaces end to end

One script, eight acts, real services. Everything you see is the engine running
on PostgreSQL and Redis: no mocks, no stubs, no web framework. The worker's own
structlog events are the proof at every step.

```bash
uv run python -m examples.fleet_demo.run_demo
```

By default the script brings up its own isolated Docker Compose stack (project
`taskq-fleet-demo`, Postgres on port 5433, Redis on port 6380), applies the
schema migrations, runs a real TaskQ worker subprocess, and walks the eight
acts below. Re-runnable end to end; the cleanup step runs `down -v` so no
container or volume is left behind on a successful run.

## Running against external services

Set both `TASKQ_PG_DSN` and `TASKQ_REDIS_URL` to use externally managed
PostgreSQL and Redis and skip Docker Compose entirely. Act 0 still applies
migrations to the target database and schema.

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_REDIS_URL=redis://localhost:6379/0 \
TASKQ_SCHEMA_NAME=fleet_demo \
  uv run python -m examples.fleet_demo.run_demo --acts 1
```

Setting only one of `TASKQ_PG_DSN` and `TASKQ_REDIS_URL` fails at startup with
a message asking for both. `TASKQ_SCHEMA_NAME` selects the schema and defaults
to `taskq`.

## Selecting acts

Pass `--acts` with a comma-separated list of act numbers from 1 to 8, or `all`
(the default). Acts run in numeric order, and act 0 (infrastructure setup and
migrations) always runs first. Act 8 starts its own replacement worker after
act 5's deploy. Acts that inspect the run's stored state, such as act 6, expect
the earlier acts' rows, so select a prefix such as `--acts 1` or `--acts 1,2,3`
or run `all`.

```bash
# Run only the enqueue and dispatch smoke act.
uv run python -m examples.fleet_demo.run_demo --acts 1

# Run acts 1, 2, and 3.
uv run python -m examples.fleet_demo.run_demo --acts 1,2,3
```

Worker subprocesses, log files, and the Compose stack are cleaned up on normal
exit, failure, and cancellation. If the process is killed forcibly before Python
cleanup can run, recover from the repository root with
`docker compose -p taskq-fleet-demo -f examples/fleet_demo/docker-compose.yml down -v`
and re-run. On a re-run, act 0 may print `migrations applied: 0`, which means the
migrations were already applied.

## Act 1: enqueue, dispatch, and succeed

Three `ship_order` jobs go in through the client, the worker's dispatch loop
claims them (`"event":"dispatch"`, `pending` to `running`), and the rows become
terminal (`state-change`, `running` to `succeeded`). This is the spine every
later act builds on.

## Act 2: rate limiting, the denial and the Retry-After

Twelve jobs hit the two Redis-backed limiters registered in `actors.py`:

| Actor | Primitive | Quota |
|---|---|---|
| `token_metered` | Token bucket | capacity 2, refill 1/s |
| `window_metered` | GCRA sliding window | 3 per 15s |

Only a few dispatch immediately. Every denied dispatch emits the registry's
decision log (`"event":"rate-limit-decision"`, `"allowed":false`) with the
`retry_after_seconds` the limiter computed before a token or GCRA TAT slot
frees up.

The denied dispatch is rolled back and the row re-pends as `scheduled` after
the actor's retry jitter spreads the Retry-After hint, so the jittered hint
determines the row's due time without consuming retry budget
(`rate_limit_blocked_count` counts it, `attempt` does not move). The insights
`wait` table at the end of the act reads these rows as the `deferred` segment.

## Act 3: the operator cancel and the ownership verdict

A `long_haul` job (45 seconds of work, polling `ctx.should_abort()`) goes
running, and the operator cancels it:

```bash
taskq job cancel <id> --reason "operator drill"
```

The CLI reports a cooperative cancel request above the running state, because
the worker running the job owns the transition. The actor's next cancel
checkpoint observes the flag, the row terminalises `cancelled`, and
`taskq job events` shows the `cancel_request` entry with the operator's reason
followed by the `cancelled` state change.

The contract this act demonstrates: an operator cancel resolves to `cancelled`,
never `abandoned`, and the row keeps its cancel bookkeeping
(`cancel_requested_at`, `cancel_phase`). The operator-versus-shutdown origin is
the worker's in-memory routing stamp; act 5's `cancel_origin_counts` event is
where a shutdown origin surfaces.

## Act 4: the cron tick budget and the catch-up window

Three cron schedules register themselves at worker startup:

| Schedule | Cadence | Payload factory |
|---|---|---|
| `cron_digest` | every 15s | instant |
| `cron_greedy_one` | every 5s | sleeps 4.0s |
| `cron_greedy_two` | every 5s | sleeps 4.0s |

The leader's cron tick has a funded factory budget of about 4.5 seconds per
tick (`dispatcher_command_timeout` minus the write reserve). It can fund one
greedy factory. The second greedy on each tick finds the leftover (about 0.45s)
below the minimum fundable grant (a quarter of the funded budget) and is budget
deferred rather than struck: `next_fire_at` advances one cadence with no strike
and no retry budget consumed. The act prints the
`cron-fire-budget-deferred` events.

The catch-up window's budget skipping: the operator mutes the greedies and
replays `cron_digest`'s clock 65 minutes into the past, outside the one hour
catch-up window. The tick drops every owed slot and hops to the next future
occurrence, emitting `cron missed slots skipped` with `skipped_slots` counting
the dropped slots.

The catch-up crawl: replaying only 75 seconds back lands inside the window, so
the same schedule owes 5 slots at a 15 second cadence. Each tick fires the
oldest owed slot and advances `next_fire_at` by one cadence, giving a
sequential burst of `cron fired` events with no budget consumed and nothing
skipped.

## Act 5: the deploy story and SIGTERM mid-job

A second `long_haul` goes running and the demo sends SIGTERM to the worker
twice, like a real orchestrator's escalation probe. The shutdown orchestration
walks its phases (`DRAINING`, `CANCELLING`, `FORCING`, `RELEASING`, each a
`shutdown-phase` event), the in-flight job is interrupted, and then the
contract: a deploy never terminalises a job row. The interrupted row is
released back to the fleet as `pending` with its spent attempt standing. It is
not failed and not abandoned.

## Act 6: `taskq doctor` on a deliberately sick config

The worker is down after act 5's deploy. The demo stages six configuration
faults and runs the read-only report (exit 0 either way, because every
condition is one a worker keeps running through). Together with the always-on
storage-mode check and the stranded pending rows left by act 5's downed worker,
the report surfaces eight finding families:

| Staged or observed condition | Finding family |
|---|---|
| always | storage mode and its capability consequences |
| `TASKQ_NOT_A_REAL_KNOB=1` | unknown environment variable silently applying a default |
| `ghost_job` in the registry, never registered by a worker | no stored row, never dispatches |
| `offline_meter` in the doctor's registry only, its queue never subscribed | no stored row, never dispatches |
| `legacy-ingest` queues row with no actor assigned | stale queues row binding a future actor |
| `ship_order` tuned `max_pending=1 < max_concurrent=4` | incoherent stored config with an unreachable cap |
| `--platform-grace-seconds 1` | platform stop grace below the modelled worst case |
| pending rows due with zero live workers | stranded work on an unserved queue |

## Act 7: `taskq insights` reads the same run back

The terminal surface over the run's own ledger:

```bash
taskq insights
```

- `wait`: the `deferred` segment is act 2's rate-limit denials; the clean
  segment is act 1's first-delivery claims.
- `balance`: the worker is down, so the fleet shows no capacity for the pending
  rows.
- `drain`: the throughput extrapolation over the same window.
- `cron`: the digest schedule's fan-out ledger (fires versus cleared) for the
  schedules acts 4's budget and catch-up drove.

## Act 8: the workflow with a typed review hold

The demo starts a replacement worker and drives the smallest leg of the
doc-ingest shape: the chain source emits each document in one transaction, the
screen step's typed outcome routes `READABLE` to enrich and `UNREADABLE` to
`DONE`, and the enrich step holds on the typed `ReviewDecision` until the act
resolves it through `HitlClient.resolve`. The workflow definitions ride the
worker's import of `examples.fleet_demo.workflows`, and the workflow cohort is
subscribed on the `fleetwf` queue.

## What this demo does not cover

- Observability plumbing beyond structlog JSON. For OTLP tracing export see
  `examples/otel_setup.py`.
- The admin UI and its workflow explorer. See `examples/app.py` and
  `examples/admin_app.py`.
- Storage modes beyond vanilla. Doctor detects TimescaleDB modes from the
  server, so pointing `TASKQ_PG_DSN` at a TimescaleDB instance changes that
  report line.
