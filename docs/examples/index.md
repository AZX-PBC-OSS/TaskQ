# Examples

Working examples for the three ways people use TaskQ: evaluating it, building with it, and operating it. Each page states what it needs and gives you something you can run.

## Evaluating TaskQ

Start here if you are deciding whether TaskQ fits your stack.

| Page | What you get |
|---|---|
| [How TaskQ compares](../getting-started/comparing-taskq.md) | A practical comparison with other Python job libraries and queue systems. |
| [Quick start](../getting-started/quick-start.md) | Install, migrate, enqueue one job, and watch a worker run it. |

## Building with TaskQ

Start here once you have a database and a worker running.

| Page | What you get |
|---|---|
| [Developer recipes](developer-recipes.md) | Typed actors, batches, FastAPI streaming, rate limits, workflows, cron, and fast tests. |
| [Usage patterns](usage-patterns.md) | Picking the unit of work, transactional enqueues, deduplication, tenant isolation, rate-limited APIs, and long-running jobs. |
| [Testing patterns](testing-patterns.md) | Choosing a test tier, template-database tests, workflow tests, Admin UI tests, and DI overrides. |
| [Document ingestion pipeline](doc-ingest.md) | A complete fan-out pipeline that extracts, enriches, and indexes documents. |
| [Tutorial](../guides/tutorial.md) | The same core features assembled into a runnable application. |
| [LedgerWatch adoption story](../guides/ledgerwatch-adoption.md) | A compliance service built on TaskQ workflows, with the full example and the lessons from the build. |

## Operating and managing TaskQ

Start here when TaskQ is already deployed and you need to keep it healthy.

| Page | What you get |
|---|---|
| [Operations and administration recipes](operator-recipes.md) | Routine commands and SQL for queues, workers, retries, and maintenance. |
| [Admin UI](../guides/admin-ui.md) | The built-in console for jobs, queues, workers, schedules, and dead letters. |
| [Alert runbooks](../guides/runbooks.md) | What to do when a shipped alert fires, with confirmation queries and recovery steps. |

## The runnable examples in this repository

Beyond the recipe pages above, the repository ships runnable examples under
`examples/`. Each entry below states what the example demonstrates, what it
needs, the exact command to run it, and the tier that keeps it honest: a CI
smoke tier means the automated suites exercise it on every change, and a human
drill tier means you run the harder failure paths yourself against your own
services. The feature guides for what an example shows are linked from its
entry, and each example's own README in the repository carries the full setup
detail.

### Flagship demos

Each flagship demo is a package that runs against real worker processes, not
mocks. PostgreSQL 18.6 or newer is the common prerequisite; Redis is called out where a
demo uses it.

#### Actor patterns demo

Five actor-layer production patterns, one scenario each: stored actor
defaults and `taskq actor-config` (`defaults`), DLQ capture, redrive, and
discard (`dlq`), a resumable event consumer with a persisted cursor and
retention gaps (`events`), `ctx.for_each` aborts and `@actor(isolate=True)`
fault isolation (`isolation`), and live `SIGHUP` credential rotation across
worker pools and background connections (`reload`).

Prerequisites: a reachable PostgreSQL 18.6-or-newer instance, no Redis. The `reload`
scenario creates and drops two temporary PostgreSQL roles, so its database
user needs role-creation privileges, and the `isolation` and `reload`
scenarios need a POSIX platform. Running `--scenario all` covers all five.

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_SCHEMA_NAME=actor_patterns_demo \
TASKQ_ENVIRONMENT=dev \
  uv run --no-sync python -m examples.actor_patterns_demo --scenario all
```

The `events` scenario tails `watch_events()` with the default production
visibility margin (2 seconds) instead of a test shortcut, so it exercises the
same delayed-visibility window a live fleet runs with: progress is
checkpointed to a persisted cursor, a resumed consumer deduplicates
redelivered events, and once the consumed events age past the retention
window the production retention sweep makes the stale cursor fail loudly with
`EventRetentionGapError`.

Tier: CI smoke, the full scenario matrix in `tests/test_example_demos.py`.
Guides: [Dead letters](../guides/dead-letters.md), [Lifecycle
events](../guides/lifecycle-events.md), [Process-isolated sync
actors](../guides/actors.md#process-isolated-sync-actors), [Managed
identities](../guides/managed-identities.md#token-refresh-and-reload).

#### Tenant fairness demo

Round-robin actor fairness with fairness keys, per-key concurrency caps, and
partition inspection (`fairness`), a PostgreSQL-backed keyed `cost_fn` with an
observable over-capacity refusal (`cost`), and a multi-tenant workflow map
with a keyed rate limit (`workflow`).

Prerequisites: a reachable PostgreSQL 18.6-or-newer instance, no Redis.

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_SCHEMA_NAME=tenant_demo \
TASKQ_ENVIRONMENT=dev \
  uv run --no-sync python -m examples.tenant_fairness_demo.run_demo --scenario all
```

Use `--scenario fairness|cost|workflow` to run one scenario.

Tier: CI smoke, the full scenario matrix in `tests/test_example_demos.py`.
Guides: [Concurrency and
fairness](../guides/concurrency-and-fairness.md).

#### Fleet demo

The narrated eight-act tour on real services: enqueue and dispatch,
rate-limit denials with `Retry-After`, operator cancel ownership, cron tick
budgets and the catch-up window, SIGTERM mid-job, `taskq doctor` on a sick
config, `taskq insights`, and a workflow that resolves a typed review hold.

Prerequisites: Docker, by default. The script brings up its own isolated
Compose stack (Postgres on port 5433, Redis on port 6380); set both
`TASKQ_PG_DSN` and `TASKQ_REDIS_URL` to use externally managed services
instead.

```bash
uv run python -m examples.fleet_demo.run_demo
```

Pass `--acts` with a comma-separated list from 1 to 8, or `all` (the
default).

Tier: CI smoke for acts 1 and 8 (`tests/test_example_demos.py`, marked
`redis`); the full eight-act tour is a human drill on your own services.
Guides: [Operations](../guides/ops.md), [Alert
runbooks](../guides/runbooks.md).

#### Flows demo

Two real workflow graphs: a static DAG with fan-out and collected failures, a
typed route, a bounded loop, a HITL hold, a child flow, a durable timer,
reservations, windowed `unique_for`, a terminal hook, and run review, fork,
and diff (`static`), plus a streaming chain with paged emit, caller-owned
transactions, backpressure, cursor resume, and barrier conservation
(`streaming`).

Prerequisites: a reachable PostgreSQL 18.6-or-newer instance. A local web sidecar can
serve the runs in the admin UI (trusted local development only).

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.run_demo --scenario all
```

Run one scenario with `--scenario static` or `--scenario streaming`; the
streaming drills use `--drill crash` or `--drill branch-failure`. Review,
fork, and diff runs with
`uv run python -m examples.flows_demo.review_run`.

Tier: CI smoke, the full matrix in `tests/test_wf_flows_demo.py`, including
the FastAPI-marked web sidecar case. Guides: [Workflows](../guides/workflows.md),
[Run review and lineage](../guides/run-review-and-lineage.md).

#### FastAPI application

The canonical TaskQ-in-FastAPI assembly: an app factory and lifespan owning a
settings-built `TaskQ` client, a dedicated LISTEN pool, the admin UI, the
progress bridge, versioned enqueue and runs routers, and conditional health
and metrics routers for a real `WorkerDeps`.

Prerequisites: a reachable PostgreSQL 18.6-or-newer instance, migrated before first use
(`uv run taskq migrate up`). An example worker runs beside the app.

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run uvicorn examples.fastapi_app.main:create_app --factory --reload
```

Start the worker with `TASKQ_QUEUES=examples uv run python -m
examples.worker`. The Azure managed identity scaffold runs with `uv run
python -m examples.fastapi_app.aad worker` or `... serve`.

Tier: CI smoke in `tests/test_fastapi_app.py`. Guides: [FastAPI](../guides/fastapi.md),
[Managed identities](../guides/managed-identities.md).

#### DocShelf adoption story

A document-intelligence pipeline on real Postgres and worker processes:
chunk maps, flaky extraction calls, child flows, typed routes, durable
timers, a cursor, and an admin sidecar. External services are mocked at the
boundary; the TaskQ machinery is real.

Prerequisites: a reachable PostgreSQL 18.6-or-newer instance and a worker process with
the DocShelf queues. The commands below start the container, migrate the
schema, and start the worker.

```bash
docker run -d --name docshelf-pg -e POSTGRES_PASSWORD=taskq \
  -e POSTGRES_DB=taskq -p 5804:5432 postgres:18.7

TASKQ_PG_DSN=postgresql://postgres:taskq@localhost:5804/taskq \
TASKQ_SCHEMA_NAME=docshelf \
  uv run taskq migrate up

TASKQ_PG_DSN=postgresql://postgres:taskq@localhost:5804/taskq \
TASKQ_SCHEMA_NAME=docshelf \
  uv run taskq worker --actors examples.docshelf.worker_entry:ACTORS \
  --queues docshelf-feed,docshelf-cpu,docshelf-extract,docshelf-child,docshelf-summary,docshelf-ledger,docshelf-quarantine,docshelf-digest,docshelf-cron
```

The example also carries a chaos and drill suite for the pipeline. Tier:
CI smoke, the compact happy path in `tests/test_adoption_examples.py`; the
chaos and drill suite is a human drill, run with `DOCSHELF_PG_DSN=... uv run
pytest examples/docshelf/tests -x -q`. Guide: [DocShelf](../guides/docshelf.md).

#### LedgerWatch adoption story

A compliance-monitoring pipeline on real Postgres and worker processes:
batch ingest, flaky enrichment, risk routing, a HITL approval hold with
escalation, a typed completion report, and a durable reconciliation timer.

Prerequisites: a reachable PostgreSQL 18.6-or-newer instance for the drill suite to
point `LEDGERWATCH_TEST_DSN` at (the example DSN uses localhost:5802).

```bash
LEDGERWATCH_TEST_DSN=postgresql://postgres:taskq@localhost:5802/taskq \
  pytest examples/ledgerwatch/tests/ -q
```

Tier: CI smoke, the compact happy path in `tests/test_adoption_examples.py`;
the local drill suite is a human drill. Guide: [The LedgerWatch
adoption story](../guides/ledgerwatch-adoption.md).

#### Scenario grounds

Seven focused scenarios, one production behavior each, with a companion test
suite that checks each script's printed evidence against the rows: fan-out
with a hold, priority split, `max_concurrent`, reservation guard, live
retention, a retry ladder, and degraded behavior.

Prerequisites: a reachable PostgreSQL 18.6-or-newer instance and Redis.

```bash
export TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq
export TASKQ_REDIS_URL=redis://localhost:6379/0

uv run --no-sync python -m examples.scenario_grounds.s1_fanout_hold
uv run --no-sync python -m examples.scenario_grounds.s2_priority_split
uv run --no-sync python -m examples.scenario_grounds.s3_max_concurrent
uv run --no-sync python -m examples.scenario_grounds.s4_reservation_guard
uv run --no-sync python -m examples.scenario_grounds.s5_retention_live
uv run --no-sync python -m examples.scenario_grounds.s6_retry_ladder
uv run --no-sync python -m examples.scenario_grounds.s7_degraded_faces
```

Tier: CI smoke, a dedicated required CI job that runs all seven companion
test nodes with `--fail-on-skip`. Locally, the companion suite is opt-in:
`TASKQ_SCENARIO_GROUNDS=1 uv run --no-sync pytest
tests/test_scenario_grounds.py`. Guide: [Scenario
grounds](../guides/scenario-grounds.md).

### Compose showcase: trigger app and admin sidecar

`app.py`, `admin_app.py`, `worker.py`, `workflows.py`, `actors/`,
`templates/`, `docker-compose.yml`, and `Dockerfile` form the full trigger UI,
embedded admin, decoupled admin sidecar, and worker stack: enqueue forms,
batch COPY enqueue, rate-limit peeks, cancellation, tagging, progress,
retries, chained jobs, DI, and the doc-ingest workflow.

Prerequisites: Docker Compose (the stack runs its own Postgres and Redis),
or a reachable PostgreSQL instance when running the apps directly.

```bash
cd examples
docker compose up
```

Tier: CI smoke for actor imports, the ticker cron, the workgroup config, and
the trigger app's enqueue and admin wiring in `tests/test_examples_smoke.py`;
the full stack is a human drill. Guides: [Document ingestion
pipeline](doc-ingest.md), [Admin UI](../guides/admin-ui.md).

### Single-file workflow demos

| File | What it demonstrates | Prerequisites and guide | How to run it | CI tier |
|---|---|---|---|---|
| `deep_research.py` | A bounded loop with a `ContinueApproval` hold and fail-closed expiry | A migrated PostgreSQL pool and schema, plus `FlowRunner` or a workflow-enabled worker to drive the run; [Agent fleets](../guides/agent-fleet.md) | Library module: import `dr_app` into a host app or worker and `await trigger_deep_research(pool, schema, topic=...)` | CI smoke, pinned by `tests/test_wf_hitl_pubsub_pins.py` |
| `deep_research_web.py` | Hosting app approval board over SSE with per-run authorization | The `fastapi` extra, migrated PostgreSQL, and a separately triggered and driven `deep_research` run; [Agent fleets](../guides/agent-fleet.md#the-approval-board) | `TASKQ_HITL_DEMO=1 TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq TASKQ_WF_SCHEMA=taskq uv run uvicorn examples.deep_research_web:app --port 8088` | CI smoke, pinned by `tests/test_wf_hitl_web_demo.py` |
| `doc_mime_route.py` | Typed mime route, per-arm queue placement, and the chunk fan-in barrier | Migrated PostgreSQL; the script drives the flow in process, so no worker is needed; [Building flows](../guides/workflows/building-flows.md) | `TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq TASKQ_PG_SCHEMA=taskq uv run python examples/doc_mime_route.py` | CI smoke, pinned by `tests/test_wf_typed_route_pins.py` |
| `workflows.py` | The doc-ingest workflow behind the trigger app and admin sidecar | The Compose stack, or migrated PostgreSQL and a worker with the demo queues; [Document ingestion pipeline](doc-ingest.md) | Mounted by `app.py` and `admin_app.py` | CI smoke, pinned by `tests/test_wf_demo_legs.py` and the workflow admin integration suite |

### Utilities and standalone scripts

| File | What it demonstrates | Prerequisites and guide | How to run it | CI tier |
|---|---|---|---|---|
| `client_script.py` | Enqueue, backfill, cancel, and list jobs from a CLI script | Migrated PostgreSQL and a worker on the `examples` queue for enqueue modes; [Jobs and clients](../guides/jobs-clients.md) | `uv run python -m examples.client_script [--backfill N \| --cancel ID \| --list \| --realworld]` | CI smoke, CLI parse check in `tests/test_examples_smoke.py` |
| `otel_setup.py` | OpenTelemetry SDK initialization for OTLP exporters | The `otel` extra, migrated PostgreSQL, and a worker on the `examples` queue; an OTLP collector receives the exports; [Observability](../guides/observability.md) | `uv run python -m examples.otel_setup` | CI smoke, import check in `tests/test_examples_smoke.py` |
| `test_example.py` | In-process actor tests with `InMemoryBackend` and `FakeClock` | No services; [Testing](../guides/testing.md) | `uv run pytest examples/test_example.py -v` | CI smoke, direct pytest step |
| `workgroup.toml` | Workgroup supervisor config for multi-queue workers | The `redis` extra, migrated PostgreSQL, and Redis; [Workgroup supervisor](../guides/workgroups.md) | `TASKQ_REDIS_URL=redis://localhost:6379/0 uv run taskq workgroup start examples/workgroup.toml` | CI smoke, config-load check in `tests/test_examples_smoke.py` |
| `actors/` | The toy actor fleet used by the Compose showcase | Docker Compose; [Actors](../guides/actors.md) | `cd examples && docker compose up` | CI smoke, import and enqueue checks in `tests/test_examples_smoke.py` |
| `_demo_runtime.py` | Shared hermetic environment, worker lifecycle, and command helpers for the flagship packages | The calling demo's services; [Advanced testing](../guides/testing/advanced-testing.md) | Used by the demo packages, not run directly | Exercised through the flagship demo suites |

## Reading the code samples

Most examples are complete files. A bare `python` fence runs on its own with the prerequisites named above it. Fences tagged `python no-exec - reason` are excerpts or need a live service, such as PostgreSQL, Redis, FastAPI, or a worker process.

For local setup, see [Installation](../getting-started/installation.md).
