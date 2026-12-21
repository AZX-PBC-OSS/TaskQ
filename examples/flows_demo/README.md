# The flows demo

This package contains two separate TaskQ workflow graphs on real workers:

- `app.py` is the static DAG. It runs a map fan-out with collected failures, a
  typed route, a bounded review loop with a HITL `Approval` hold, a child flow
  spawned through `ctx.spawn_flow`, a durable `ctx.wait_until` timer, a
  run-level reservation, windowed `unique_for` deduplication, an `on_terminal`
  hook, and durable `ctx.record_decision` entries. It is the graph that
  `review_run.py` inspects, forks, and diffs.
- `streaming.py` is the streaming chain. It emits paged records through
  `chain_source`, uses a caller-owned connection and transaction for each page
  (`ctx.emit_batch(..., conn=conn)`), declares a `max_in_flight` bound that
  parks and resumes the source under backpressure, resumes from the durable
  cursor, and finishes through `chain_barrier` with a conservation report.

## Why two graphs

Streaming workflows are not fork targets: `RunReviewer.fork_run` and
`FlowRunner.fork_run` support static DAG nodes, joins, loops, and typed route
sources, while streaming `Chain` steps, `chain_source`, and `chain_barrier`
nodes are refused with `UnsupportedForkTargetError`. Keeping the streaming
chain in its own workflow keeps the forkable static graph honest and lets each
example stay focused on its own runtime contract.

## Prerequisites

A reachable PostgreSQL 18 is the only service:

```bash
docker run -d --name taskq-flows-demo -p 5432:5432 \
  -e POSTGRES_USER=taskq -e POSTGRES_PASSWORD=taskq -e POSTGRES_DB=taskq postgres:18.7
```

## Run the workflows

Run both happy paths on real worker subprocesses:

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.run_demo --scenario all
```

Run one workflow at a time:

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.run_demo --scenario static

TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.run_demo --scenario streaming
```

Each scenario command prints one `EVIDENCE` JSON line describing its run
(the `all` scenario emits one line per workflow). The static scenario resolves
the review hold, waits for the child flow, timer, and terminal hook, and
prints the typed `Digest`. The streaming scenario prints the barrier's
emitted, succeeded, failed, cancelled, cursor, and processed counts. Each
command accepts `--dsn` and `--schema` overrides and defaults to `flows_demo`
for the schema.

### Streaming drills

Two explicit drill flags keep the failure paths runnable without slowing the
default happy path:

```bash
# Crash the worker after the first committed page; a replacement worker
# resumes from the durable cursor and finishes the remaining pages.
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.run_demo --scenario streaming --drill crash

# Fail one chain branch; the barrier refuses to report a partial run and the
# root terminalizes failed.
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.run_demo --scenario streaming --drill branch-failure
```

## Inspect, fork, and diff a static run

`review_run.py` runs the static DAG on a real worker, reads it through
`RunReviewer` and `JobInspector`, creates a fork through
`RunReviewer.fork_run` with a replacement `classify` batch, runs the fork to
completion, and compares both runs with `RunReviewer.diff_runs` and
`RunReviewer.diff_step`:

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.review_run
```

## Web sidecar

The web app mounts the admin UI at `/admin` and `taskq.web.runs` at `/v1` over
the same schema without authentication or authorization hooks. Anyone who can
reach the bound port can view run inputs, step I/O, decisions, and lineage, and
invoke enabled admin actions. Non-dev defaults fail closed; keep this sidecar
for trusted local development only, bind it to `127.0.0.1`, and do not expose
it beyond a trusted local interface.

Runs are driven by real workers, so call `run_demo` or start the worker
separately before opening the UI:

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_ENVIRONMENT=dev \
  uv run python -m examples.flows_demo.worker static
```

```bash
TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \
TASKQ_SCHEMA_NAME=flows_demo \
TASKQ_ENVIRONMENT=dev \
TASKQ_MIGRATE_ON_START=true \
TASKQ_ADMIN_ACTIONS_ENABLED=true \
TASKQ_ADMIN_UI_SECURE_COOKIES=false \
  uv run uvicorn examples.flows_demo.webapp:app --host 127.0.0.1 --port 8003
```

Then open `http://127.0.0.1:8003/admin/` or query the JSON router at
`http://127.0.0.1:8003/v1/runs`.

## What to observe

- **Static digest**: `run_demo` prints the sorted published items (the doomed
  item is collected as a typed failure on the map join, not published), both
  routed channels, the approval note, `fired_by=timer` from the durable
  cooldown, and the child summary.
- **Decisions and hook**: `RunReviewer.list_decisions` on the static run
  returns the source, route, summary, report, and `run.terminal` decisions.
- **Fork and diff**: `review_run.py` prints the overridden and pending fork
  steps, the child fork link, and the changed step and step-diff operations.
- **Streaming conservation**: the streaming report conserves
  `emitted_records == succeeded_records + failed_records + cancelled_records`,
  matches the staged application row count, and reports the last committed
  cursor page. The crash drill shows the stage table has only page 0 committed
  before resume and all pages committed once without duplicate record rows.
- **Tabular inspection**: in PostgreSQL, the streaming staging table is
  `<schema>.flows_demo_stream_stage`, keyed by `(run_id, record_id)`.

## Tests

```bash
uv run --no-sync pytest tests/test_wf_flows_demo.py --fail-on-skip -q
```
