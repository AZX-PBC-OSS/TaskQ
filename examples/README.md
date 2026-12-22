# TaskQ Examples

Runnable TaskQ applications, compact demos, and test scripts. Every example
below lists how to run or use it and the CI coverage that keeps it honest.
Requirements vary: the flagship demos need PostgreSQL (and Redis where noted),
the Compose showcase runs its own stack, and the in-process unit example needs
neither service.

## Flagship examples

### Actor patterns demo

`actor_patterns_demo/` covers five actor-layer production patterns on real
workers, using public TaskQ APIs for the demonstrated operations: stored actor
defaults and `taskq actor-config`, DLQ
capture/redrive/discard, persisted event cursors with retention gaps,
`ctx.for_each` aborts and `@actor(isolate=True)` fault isolation, and live
`SIGHUP` credential rotation across worker pools and background connections.

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_SCHEMA_NAME=actor_patterns_demo \
TASKQ_ENVIRONMENT=dev \
  uv run --no-sync python -m examples.actor_patterns_demo --scenario all
```

Use `--scenario defaults|dlq|events|isolation|reload` to run one scenario.
See [the actor patterns README](actor_patterns_demo/README.md).

CI coverage: integration tests in `tests/test_example_demos.py` (full test
matrix).

### Tenant fairness demo

`tenant_fairness_demo/` runs round-robin actor fairness with fairness keys,
per-key concurrency caps, partition inspection, a PostgreSQL-backed keyed
`cost_fn` with an observable over-capacity refusal, and a multi-tenant
workflow map with a keyed rate limit on real worker composition.

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_SCHEMA_NAME=tenant_demo \
TASKQ_ENVIRONMENT=dev \
  uv run --no-sync python -m examples.tenant_fairness_demo.run_demo --scenario all
```

Use `--scenario fairness|cost|workflow` to run one scenario. See
[the tenant fairness README](tenant_fairness_demo/README.md).

CI coverage: integration tests in `tests/test_example_demos.py` (full test
matrix).

### Fleet demo

`fleet_demo/` is the narrated eight-act tour on real services: enqueue and
dispatch, rate-limit denials with Retry-After, operator cancel ownership, cron
tick budgets and the catch-up window, SIGTERM mid-job, `taskq doctor` on a
sick config, `taskq insights`, and a workflow that resolves a typed review
hold.

```bash
uv run python -m examples.fleet_demo.run_demo
```

It brings up its own isolated Compose stack by default (project
`taskq-fleet-demo`, Postgres on port 5433, Redis on port 6380). To use
externally managed services and skip Compose, set both overrides:

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_REDIS_URL=redis://localhost:6379/0 \
TASKQ_SCHEMA_NAME=fleet_demo \
  uv run python -m examples.fleet_demo.run_demo --acts 1
```

Pass `--acts` with a comma-separated list from 1 to 8, or `all` (the default).
See [the fleet demo README](fleet_demo/README.md).

CI coverage: the `--acts 1` and `--acts 8` integration cases in
`tests/test_example_demos.py`, marked `redis`, run in the full test matrix and
the Redis extra leg.

### Flows demo

`flows_demo/` contains two real workflow graphs: a static DAG with fan-out and
collected failures, typed route, bounded loop, HITL hold, child flow, durable
timer, reservations, windowed `unique_for`, terminal hook, and run review/fork/
diff, plus a streaming chain with paged emit, caller-owned transactions,
backpressure, cursor resume, and barrier conservation.

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.run_demo --scenario all
```

Run one scenario with `--scenario static` or `--scenario streaming`. The
streaming drills use `--drill crash` or `--drill branch-failure`. Review, fork,
and diff runs with the same `TASKQ_PG_DSN` and `TASKQ_ENVIRONMENT=dev`
environment via `uv run python -m examples.flows_demo.review_run`.

To inspect runs in the local web sidecar (trusted local development only; it
mounts `/admin` and `/v1` without auth hooks), run:

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_SCHEMA_NAME=flows_demo \
TASKQ_ENVIRONMENT=dev \
TASKQ_MIGRATE_ON_START=true \
TASKQ_ADMIN_ACTIONS_ENABLED=true \
TASKQ_ADMIN_UI_SECURE_COOKIES=false \
  uv run uvicorn examples.flows_demo.webapp:app --host 127.0.0.1 --port 8003
```

See [the flows demo README](flows_demo/README.md).

CI coverage: integration tests in `tests/test_wf_flows_demo.py` (full test
matrix), including the FastAPI-marked web sidecar case in the FastAPI extra
and otel+FastAPI cross legs.

### FastAPI application

`fastapi_app/` is the canonical TaskQ-in-FastAPI assembly: an app factory and
lifespan owning a settings-built `TaskQ` client, a dedicated LISTEN pool, the
admin UI, progress bridge, versioned enqueue and runs routers, and conditional
health and metrics routers for a real `WorkerDeps`.

Migrate the target schema before first use (`uv run taskq migrate up`), then
start the app:

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
  uv run taskq migrate up

TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run uvicorn examples.fastapi_app.main:create_app --factory --reload
```

Start the example worker beside it with
`TASKQ_QUEUES=examples uv run python -m examples.worker`. The Azure managed
identity scaffold runs with `uv run python -m examples.fastapi_app.aad worker`
or `... serve`; see [the FastAPI example README](fastapi_app/README.md).

CI coverage: `tests/test_fastapi_app.py` (FastAPI-marked; full test matrix,
FastAPI extra leg, Redis extra leg, Prometheus extra leg, and otel+FastAPI
cross leg).

### DocShelf adoption story

`docshelf/` is a document-intelligence pipeline on real Postgres and worker
processes: chunk maps, flaky extraction calls, child flows, typed routes,
durable timers, a cursor, and an admin sidecar. Its own chaos and drill suite
stays available for human runs.

```bash
TASKQ_PG_DSN=postgresql://postgres:taskq@localhost:5804/taskq \
TASKQ_SCHEMA_NAME=docshelf \
  uv run taskq migrate up

TASKQ_PG_DSN=postgresql://postgres:taskq@localhost:5804/taskq \
TASKQ_SCHEMA_NAME=docshelf \
  uv run taskq worker --actors examples.docshelf.worker_entry:ACTORS \
  --queues docshelf-feed,docshelf-cpu,docshelf-extract,docshelf-child,docshelf-summary,docshelf-ledger,docshelf-quarantine,docshelf-digest,docshelf-cron

DOCSHELF_PG_DSN=postgresql://postgres:taskq@localhost:5804/taskq \
  uv run pytest examples/docshelf/tests -x -q
```

See [the DocShelf README](docshelf/README.md).

CI coverage: compact happy-path smoke in `tests/test_adoption_examples.py`
(full test matrix); the local drill suite is not run in CI.

### LedgerWatch adoption story

`ledgerwatch/` is a compliance-monitoring pipeline on real Postgres and worker
processes: batch ingest, flaky enrichment, risk routing, a HITL approval hold
with escalation, a typed completion report, and a durable reconciliation
timer.

```bash
LEDGERWATCH_TEST_DSN=postgresql://postgres:taskq@localhost:5802/taskq \
  pytest examples/ledgerwatch/tests/ -q
```

See [the LedgerWatch README](ledgerwatch/README.md).

CI coverage: compact happy-path smoke in `tests/test_adoption_examples.py`
(full test matrix); the local drill suite is not run in CI.

### Scenario grounds

`scenario_grounds/` contains seven focused scenarios, one production behavior
each, with a companion test suite that checks each script's printed evidence
against the rows.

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

TASKQ_SCENARIO_GROUNDS=1 \
  uv run --no-sync pytest tests/test_scenario_grounds.py
```

See [the scenario grounds README](scenario_grounds/README.md).

CI coverage: runs in the required `scenario-grounds` CI job (listed in
`build.needs`), which sets `TASKQ_SCENARIO_GROUNDS=1` and executes all seven
`tests/test_scenario_grounds.py` nodes with `--fail-on-skip`. Locally,
`tests/test_scenario_grounds.py` is opt-in and skips unless
`TASKQ_SCENARIO_GROUNDS=1` is set.

## Compose showcase: trigger app and admin sidecar

`app.py`, `admin_app.py`, `worker.py`, `workflows.py`, `actors/`,
`templates/`, `docker-compose.yml`, and `Dockerfile` form the full trigger UI,
embedded admin, decoupled admin sidecar, and worker stack. The trigger app
shows enqueue forms, batch COPY enqueue, rate-limit peeks, cancellation,
tagging, progress, retries, chained jobs, DI, and the doc-ingest workflow with
its run page.

```bash
cd examples
docker compose up
```

Open the trigger UI at <http://localhost:8000> and the admin sidecar at
<http://localhost:8001/admin>. The trigger's embedded admin is at
<http://localhost:8000/taskq/queues>. The compose stack also serves
`fastapi_app` on port 8002 under the `example` profile.

The trigger CLI routes are:

| Method | Path | Description |
|---|---|---|
| `POST` | `/batch-fast` | Enqueue N counter jobs via `enqueue_batch_fast` (COPY FROM). JSON body `{"n": 5}`. |
| `GET` | `/rate-limits` | Peek registered rate-limit bucket states. |
| `POST` | `/cancel/{job_id}` | Cancel a running or pending job by ID. |

Without Compose, run the trigger app with
`TASKQ_PG_DSN=... TASKQ_ENVIRONMENT=dev TASKQ_MIGRATE_ON_START=true TASKQ_ADMIN_ACTIONS_ENABLED=true uv run uvicorn examples.app:app --host 0.0.0.0 --port 8000`
and the sidecar with
`TASKQ_PG_DSN=... TASKQ_ENVIRONMENT=dev uv run uvicorn examples.admin_app:app --host 0.0.0.0 --port 8001`.
The sidecar mounts the workflow definitions so its run page can resolve typed
holds.

The doc-ingest workflow serves `POST /workflows/doc_ingest/run` on the trigger
app and returns a run URL on the embedded admin. The deep-research, mime-route,
and embedding demos are single-file companions listed below.

CI coverage: non-integration smoke for actor imports, the ticker cron,
`workgroup.toml`, `client_script.py`, and `otel_setup.py` in
`tests/test_examples_smoke.py`; the trigger app's enqueue and admin wiring is
covered by the `redis`-marked integration case in the same module (full test
matrix and Redis extra leg).

## Single-file workflow demos

| File | What it demonstrates | How to run or use | CI coverage |
|---|---|---|---|
| `deep_research.py` | A bounded loop with a `ContinueApproval` hold and fail-closed expiry | Library module: import `dr_app` into a host app or worker and `await trigger_deep_research(pool, schema, topic=...)` | Pinned by `tests/test_wf_hitl_pubsub_pins.py` (full test matrix) |
| `deep_research_web.py` | Hosting app approval board over SSE with per-run authorization | `TASKQ_HITL_DEMO=1 TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq TASKQ_WF_SCHEMA=taskq uv run uvicorn examples.deep_research_web:app --port 8088` | Pinned by `tests/test_wf_hitl_web_demo.py` (full test matrix) |
| `doc_mime_route.py` | Typed mime route, per-arm queue placement, and the chunk fan-in barrier | `TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq TASKQ_PG_SCHEMA=taskq uv run python examples/doc_mime_route.py` | Pinned by `tests/test_wf_typed_route_pins.py` (full test matrix) |
| `workflows.py` | The doc-ingest workflow behind the trigger app and admin sidecar | Mounted by `app.py` and `admin_app.py` | Pinned by `tests/test_wf_demo_legs.py` (full test matrix) and `tests/test_wf_attack_demo.py` (full test matrix, FastAPI extra/cross legs, and `load-sensitive` lane) |

## Utilities and standalone scripts

| File | What it demonstrates | How to run or use | CI coverage |
|---|---|---|---|
| `client_script.py` | Enqueue, backfill, cancel, and list jobs from a CLI script | `uv run python -m examples.client_script [--backfill N \| --cancel ID \| --list \| --realworld]` | CLI parse smoke in `tests/test_examples_smoke.py` (non-integration smoke matrix) |
| `otel_setup.py` | OpenTelemetry SDK initialization for OTLP exporters | `uv run python -m examples.otel_setup` (requires the `[otel]` extra) | Import and provider-safety smoke in `tests/test_examples_smoke.py` (non-integration smoke matrix) |
| `test_example.py` | In-process actor tests with `InMemoryBackend` and `FakeClock` | `uv run pytest examples/test_example.py -v` | Direct pytest step in the `test` job on the full 3.13 shard 1 |
| `workgroup.toml` | Workgroup supervisor config for multi-queue workers | `TASKQ_REDIS_URL=redis://localhost:6379/0 uv run taskq workgroup start examples/workgroup.toml` | Config-load smoke in `tests/test_examples_smoke.py` (non-integration smoke matrix) |
| `actors/` | The toy actor fleet used by the Compose showcase | `cd examples && docker compose up` | Actor import and trigger enqueue cases in `tests/test_examples_smoke.py` |
| `_demo_runtime.py` | Shared hermetic environment, worker lifecycle, and command helpers for the flagship packages | Used by the demo packages | Exercised through the flagship demo test modules |

## Actor table

The Compose showcase's actor modules live under `actors/` (see the
[actors package README](actors/README.md) for module-by-module details).

| Name | Feature demonstrated | Payload fields | What to observe in the admin UI |
|---|---|---|---|
| `counter` | Normal success and cooperative cancellation | `n` (int, default 10) | `pending` to `running` to `succeeded`; cancel mid-run to see `cancelled`. |
| `flaky` | Retry on failure | `fail_count` (int, default 2) | Two failed attempts in attempt history, then `succeeded`. |
| `snoozer` | Snooze / deferred re-execution | `delay_seconds` (int, default 10), `snooze_cycles` (int, default 1) | Enters `scheduled` once per snooze cycle, then wakes and succeeds. |
| `deferred` | Future scheduling via `scheduled_at` | `delay_seconds` (int, default 30) | Stays `scheduled` until the delay elapses, then `running` to `succeeded`. |
| `window_rate_limited` | Redis-backed sliding window rate limit | none | Enqueue 5 or more: at most 3 dispatch in the first 15 seconds; the rest wait. |
| `token_rate_limited` | Redis-backed token bucket rate limit | none | Enqueue 5 or more: at most 3 dispatch immediately; further jobs dispatch as tokens refill at 1 per second. |
| `inmemory_rate_limited` | In-memory per-worker rate limit | none | At most 2 executions per 10 seconds per worker. |
| `reserved` | PostgreSQL-backed concurrency reservation | none | At most 2 running at once; others wait in `pending` until a slot releases. |
| `batch_counter` | `enqueue_batch` fan-out | `n` (int, default 5), `steps` (int, default 5) | Enqueues N child jobs and one `batch_finalizer`. |
| `batch_finalizer` | Fan-out-then-finalize via `wait_for_batch` | auto-enqueued by `batch_counter` | Repeats attempts separated by `snooze_interval` until children are terminal, then succeeds. |
| `step_one`, `step_two`, `fan_out` | Sub-job enqueueing from inside an actor | chain and fan-out payloads | Enqueue `step_one` to see `step_two` appear; `fan_out` spawns a batch. |
| `fetch`, `db_lookup` | Dependency injection scopes | `FetchPayload`, `DbLookupPayload` | Runs with the DI registry from `examples.worker`. |
| `singleton_job` | Fleet-wide singleton | none | A second concurrent enqueue returns HTTP 409. |
| `capped_job` | Soft concurrency cap | none | At most 2 running at once. |
| `deduplicated` | Per-identity deduplication | `key` | Repeating the same key returns the existing job. |
| `summer` | Typed result with TTL | `values` | Result page polls `handle.wait()` and renders the typed sum. |
| `ticker` | Cron-scheduled periodic actor | none | Fires every 30 seconds without an enqueue. |
| `file_processor` | Progress reporting and progress stream | `FileProcessorPayload` | Progress advances through parse, validate, transform, and write. |
| `tagged_lower`, `tagged_upper` | Job tagging and tag filtering | `label` (str, default "demo") | Both share the `alpha` tag; filter with `?tags=alpha`. |
| `count_words` | Plain `def` sync actor dispatched through `asyncio.to_thread` | `text` (str) | Returns `WordCountResult(word_count, char_count)`. |
| `send_digest_email` | Email digest with retry, dedup, DI, typed result | `user_id`, `email`, `period` (default "weekly") | Deduplicated per `user_id` within 30 minutes; retries up to 3 times on failure. |
| `process_csv_upload`, `process_csv_chunk` | ETL pipeline with progress and fan-out | `filename`, `row_count`, `chunk_size` | Spawns `process_csv_chunk` jobs visible in the queue overview. |
| `generate_thumbnail` | CPU-bound sync actor | `image_url`, `width`, `height`, `format` | Runs on a thread and returns `ThumbnailResult`. |
| `process_item` | FastAPI example actor | `name`, `steps` | Enqueued by `examples.fastapi_app` and served by `examples.worker`. |

## Job tags

Tagged actors (`tagged_lower`, `tagged_upper`) pass `tags=["alpha", "lower"]`
or `tags=["alpha", "upper"]` at enqueue time. Tags are stored in a PostgreSQL
`text[]` column with a GIN index. Filter with:

```bash
curl -s 'localhost:8000/taskq/jobs?tags=alpha'
```

## Sync actors

The `count_words` actor is a plain `def`, not `async def`. The worker
dispatches sync actors through `asyncio.to_thread`, so CPU-bound work runs on a
thread while the event loop stays responsive. Sync actors must poll
`ctx.should_abort()` for cooperative cancellation.

## Embedded admin UI

The trigger app serves the admin UI at `/taskq` using `create_router` and
`setup_admin_state` from `taskq.web.admin`. After `TaskQ` opens its pool in the
lifespan, `create_router` wraps it in an `AdminBundle` and `setup_admin_state`
populates `app.state` so the admin route dependencies resolve.

## Deployment shapes

The trigger app and embedded admin run in one process, which is the simplest
deployment shape. For a separate admin process with its own auth layer or
independent scaling, run `examples.admin_app:app` with the same PostgreSQL DSN
and schema; the sidecar's `app.py` and `admin_app.py` pairing is the decoupled
shape this directory demonstrates.

## Snooze-loop pattern

When `batch_finalizer` runs while child jobs are still in flight,
`wait_for_batch` raises `Snooze(snooze_interval)`. The worker transitions the
finalizer from `running` to `scheduled` without consuming retry budget. Once
all children are terminal, the finalizer succeeds on its next attempt and logs
the completion summary.

## Workflow demo

`examples/workflows.py` wires the doc-ingest pipeline behind HTTP with the
admin run explorer attached. `examples/deep_research.py` shows the
deep-research loop with a typed `ContinueApproval` gate and fail-closed expiry.
`examples/deep_research_web.py` is the hosting app's own approval board with a
single backend listener, per-user SSE streams scoped by run, row-backed hold
details, the typed resolve POST, and broadcast clearing. `examples/doc_mime_route.py`
is the document sync pipeline with a typed mime route, per-arm queue placement,
and a fan-in chunk barrier.

Package READMEs provide additional setup details. Standalone files use the
commands above.
