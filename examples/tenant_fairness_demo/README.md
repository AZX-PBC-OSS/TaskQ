# Tenant Fairness Demo

A self-contained runnable package that demonstrates three tenant isolation
surfaces on real TaskQ workers and public APIs: vanilla actor fairness on a
round-robin queue, a PostgreSQL-backed keyed cost function, and a
multi-tenant workflow map with a keyed rate limit.

## Prerequisites

- A reachable PostgreSQL 18 instance. Redis is not required.
- Repository dependencies installed (for example with
  `uv sync --locked --all-extras --group dev`).

Start a local PostgreSQL 18 container if you do not already have one:

```sh
docker run -d --name taskq-tenant-demo-pg \
  -e POSTGRES_USER=taskq \
  -e POSTGRES_PASSWORD=taskq \
  -e POSTGRES_DB=taskq \
  -p 5432:5432 postgres:18-alpine
```

The demo reads `TASKQ_PG_DSN` for the database endpoint and
`TASKQ_SCHEMA_NAME` for the schema (default `tenant_demo`). The schema is
migrated automatically when the command starts and is left in place for
inspection after the run. Each cost or workflow run resets only that scenario's
named demonstration buckets before starting its worker, so the same schema can
be used again without inheriting an exhausted fixed quota.

## Run

Run from the repository root:

```sh
export TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq
export TASKQ_SCHEMA_NAME=tenant_demo

uv run --no-sync python -m examples.tenant_fairness_demo.run_demo --scenario fairness
uv run --no-sync python -m examples.tenant_fairness_demo.run_demo --scenario cost
uv run --no-sync python -m examples.tenant_fairness_demo.run_demo --scenario workflow
uv run --no-sync python -m examples.tenant_fairness_demo.run_demo --scenario all
```

Pass `--dsn` and `--schema` to override the environment for one run. Running
without `--scenario` executes every scenario in order. Every scenario prints
plain story lines and one machine-readable `EVIDENCE` JSON line describing the
values it observed.

## What each scenario proves

### `fairness`

- A real worker serves a `round_robin` queue configured through
  `taskq queues set-mode` with a per-partition budget configured through
  `taskq queues set-max-concurrent-per-key`.
- The noisy tenant's first gated job holds that tenant's single partition
  slot. A second noisy job waits while a quiet tenant's job starts and
  completes on another worker slot, showing noisy-neighbor isolation.
- `fetch_queue_partitions` and `taskq queues partitions` both report the two
  live tenant partitions with one held slot each under the per-partition
  budget of one.
- Releasing the first noisy job lets the second noisy job run and complete
  under the same budget.

### `cost`

- A vanilla actor declares a `KeyedRateLimitRef` with a payload-derived
  `cost_fn` and the `postgres` backend.
- A job charging exactly four tokens succeeds. A job charging eleven tokens
  exceeds the bucket capacity of ten, fails terminally with
  `RateLimitCostExceededError`, and never runs the actor body.
- The exact remaining six tokens for that tenant are still admitted, and a
  second tenant spends from its own independent bucket.

### `workflow`

- Two tenant runs of one workflow graph each fork three map items through
  real worker composition.
- Every item child row carries its own tenant's concrete bucket name
  (`tenant-api:<tenant>`) resolved at the fork from the item payload.
- Both runs reach a succeeded terminal status and their typed results read
  back through the public `FlowRunner` API.
