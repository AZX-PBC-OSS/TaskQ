# FastAPI Example App

The canonical TaskQ-in-FastAPI assembly, in one runnable app. A single app
factory and lifespan own a `TaskQ` client built from `TaskQSettings`, a
dedicated LISTEN pool for live SSE feeds, the admin UI, the per-job progress
bridge, the versioned enqueue and runs JSON routers, and the worker health and
metrics routers when a real `WorkerDeps` is supplied. The application's own
routes are typed against `TaskQClient` and read their client through one
`get_tq` dependency, so a unit test can swap in an in-memory client with no
database.

Full walkthrough: [FastAPI Integration](https://AZX-PBC-OSS.github.io/TaskQ/guides/fastapi/).

## Running

```bash
TASKQ_ENVIRONMENT=dev uv run uvicorn examples.fastapi_app.main:create_app --factory --reload
```

`TASKQ_ENVIRONMENT=dev` permits starting without bearer tokens for local
development. Outside `dev`, each token-guarded surface group requires its
configured bearer token (environment or `.env`) and startup fails closed when a
required token is missing: `/admin` and `/progress` share
`TASKQ_DEMO_AUTH_TOKEN`, `/v1` enqueue uses `TASKQ_ENQUEUE_TOKEN`, `/v1` runs
uses `TASKQ_RUNS_TOKEN`, and mounted `/jobs/health/*` health and metrics routes
share `TASKQ_HEALTH_TOKEN`. Configured tokens must be distinct across surface
groups so a leak of one credential does not open another group.

The app only enqueues jobs; it does not run a worker. `process_item` is
registered in `examples/worker.py`'s `ACTORS` dict on the `examples` queue, so
start a worker in a second terminal or enqueued jobs stay `pending`:

```bash
TASKQ_QUEUES=examples uv run python -m examples.worker
```

`TASKQ_QUEUES=examples` matters: without it the worker consumes `default`
only, and `process_item` jobs never run.

## Mounted Surfaces

| Surface | Paths | Auth |
|---|---|---|
| App routes | `/`, `/login`, `/jobs`, `/jobs/{job_id}` | None by default; the demo's own job API |
| Admin UI | `/admin` | `TASKQ_DEMO_AUTH_TOKEN`; CSRF token required for mutations |
| Progress bridge | `/progress/api/job/{job_id}/state`, `/progress/api/job/{job_id}/progress/stream` | `TASKQ_DEMO_AUTH_TOKEN`; per-job tenant authorization |
| Enqueue router | `/v1/jobs`, `/v1/actors/{actor}/schema` | `TASKQ_ENQUEUE_TOKEN` |
| Runs router | `/v1/runs`, `/v1/runs/{run_id}`, `/v1/runs/{run_id}/forks`, diffs, decisions, and `/v1/jobs/{job_id}/tree`, `/v1/jobs/{job_id}/children`, `/v1/jobs/{job_id}/decisions` | `TASKQ_RUNS_TOKEN`; forking and listing hooks wired |
| Health router | `/jobs/health/live`, `/jobs/health/ready` | `TASKQ_HEALTH_TOKEN`; mounted only with `worker_deps` |
| Metrics router | `/jobs/health/metrics` | `TASKQ_HEALTH_TOKEN`; mounted only with `worker_deps` |

The health and metrics routers appear only when the app is built with a real
`WorkerDeps`; the producer-only app never fabricates one:

```python
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from examples.fastapi_app.main import create_app
from fastapi import FastAPI
from taskq.settings import WorkerSettings
from taskq.worker.deps import open_worker_deps


@asynccontextmanager
async def worker_attached_app(settings: WorkerSettings) -> AsyncIterator[FastAPI]:
    async with open_worker_deps(settings) as deps:
        yield create_app(worker_deps=deps)
```

The metrics router imports the optional `taskq-py[prometheus]` extra lazily;
producer-only deployments without that extra import and run normally.

The runs router is mounted with the example `workflow_app`, fork support, and
both `authorize_run` and `authorize_list_runs`. The demo owns one tenant, so
its runs token authorizes every run in the deployment; a multi-tenant host
replaces those callbacks with per-run tenant checks.

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `TASKQ_PG_DSN` | Yes | PostgreSQL DSN. Migrate the schema before first use. |
| `TASKQ_REDIS_URL` | No | Redis URL; serves live progress SSE and admin live state. Without it the progress stream answers `503` and clients poll `/progress/api/job/{job_id}/state`. |
| `TASKQ_SCHEMA_NAME` | No | TaskQ schema name (default: `taskq`). |
| `TASKQ_ENVIRONMENT` | No | Deployment environment label. Setting `dev` or `development` permits missing bearer tokens for local development. |
| `TASKQ_DEMO_AUTH_TOKEN` | Outside dev | Bearer token for the `/admin` and `/progress` mounts, resolved through TaskQ's `.env` cascade as well as the process environment. Distinct from the other surface-group tokens. |
| `TASKQ_ENQUEUE_TOKEN` | Outside dev | Bearer token for the `/v1` enqueue router and the AAD scaffold's `/enqueue` route. Distinct from `TASKQ_HEALTH_TOKEN` and the other surface-group tokens. |
| `TASKQ_RUNS_TOKEN` | Outside dev | Bearer token for the `/v1` runs router. |
| `TASKQ_HEALTH_TOKEN` | Worker-attached mode outside dev | Bearer token for `/jobs/health/*` when health and metrics routes are mounted. |
| `TASKQ_ADMIN_ACTIONS_ENABLED` | No | Opt-in to admin mutation actions such as cancel, retry, and run-now (default: `false`; mutations answer `403` until enabled). |
| `TASKQ_ADMIN_UI_SECURE_COOKIES` | No | Marks the admin CSRF cookie `Secure` (default: `true`). Set to `false` only for plain-HTTP local development. |

Outside a development environment, each surface also permits its matching
`TASKQ_ADMIN_UI_REQUIRE_AUTH`, `TASKQ_PROGRESS_REQUIRE_AUTH`,
`TASKQ_ENQUEUE_REQUIRE_AUTH`, `TASKQ_RUNS_REQUIRE_AUTH`, or
`TASKQ_HEALTH_REQUIRE_TOKEN` opt-out settings. Leaving a surface open without a
token is reported by a startup warning.

## API

The application's own job routes are typed against `TaskQClient`:

```bash
# Enqueue (body is optional; the demo's tenant is stamped on the job)
curl -X POST http://localhost:8000/jobs -H 'content-type: application/json' -d '{"name": "widget", "steps": 1}'
# -> 201 {"job_id": "019a..."}

# Read status and, once terminal, the result
curl http://localhost:8000/jobs/{job_id}
# -> {"job_id": "019a...", "status": "succeeded", "result": {"name": "widget", "steps_completed": 1}}

# Cancel; the answer reports what actually happened
curl -X DELETE http://localhost:8000/jobs/{job_id}
# -> {"job_id": "019a...", "previous_status": "pending", "new_status": "cancelled", "cancellation_initiated": true}
```

The enqueue router is the language-neutral HTTP contract under `/v1`:

```bash
curl -X POST http://localhost:8000/v1/jobs \
  -H "Authorization: Bearer $TASKQ_ENQUEUE_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"actor": "process_item", "payload": {"name": "widget", "steps": 1}}'
# -> 201 {"job_id": "019a...", "actor": "process_item", "queue": "examples", "status": "pending", ...}

curl http://localhost:8000/v1/actors/process_item/schema \
  -H "Authorization: Bearer $TASKQ_ENQUEUE_TOKEN"
```

The runs router serves run review, step I/O, decisions, diffs, fork mutations,
and actor lineage under the same `/v1` prefix:

```bash
curl http://localhost:8000/v1/runs -H "Authorization: Bearer $TASKQ_RUNS_TOKEN"
curl http://localhost:8000/v1/runs/{run_id} -H "Authorization: Bearer $TASKQ_RUNS_TOKEN"
curl -X POST http://localhost:8000/v1/runs/{run_id}/forks \
  -H "Authorization: Bearer $TASKQ_RUNS_TOKEN" \
  -H "Idempotency-Key: review-1" \
  -H 'content-type: application/json' \
  -d '{"overrides": {"draft": {"name": "forked", "steps": 5}}}'
```

The progress bridge is for the app's own users. Both routes are
`authorize_job`-protected: a job whose `tenant` metadata is not this demo's
tenant answers `403`.

```bash
# Durable poll-state (PostgreSQL only)
curl http://localhost:8000/progress/api/job/{job_id}/state

# Live SSE progress (needs Redis; a terminal job's stream carries the
# terminal frame and closes)
curl -N http://localhost:8000/progress/api/job/{job_id}/progress/stream
```

When `TASKQ_DEMO_AUTH_TOKEN` is set, add
`-H "Authorization: Bearer $TASKQ_DEMO_AUTH_TOKEN"` to every `/admin` and
`/progress` request. When a real `WorkerDeps` is attached, send
`-H "Authorization: Bearer $TASKQ_HEALTH_TOKEN"` to `/jobs/health/live`,
`/jobs/health/ready`, and `/jobs/health/metrics`.

The demo's job API is unauthenticated on purpose. Before exposing it, add your
deployment's authentication and object-level authorization to the application
router. The [FastAPI Integration](https://AZX-PBC-OSS.github.io/TaskQ/guides/fastapi/)
guide covers the separate `get_tq` client-injection seam and testing tiers.

## Admin UI

The lifespan mounts `taskq.web.admin.create_router(client=tq, settings=...)` at
`/admin`, binds its resources with `setup_admin_state(app, bundle)`, and calls
`teardown_admin_state(app)` on shutdown. The bundle serves reads and mutations
from the app's own client, so the admin always sees the same schema, pool, and
backend as the job API. See the
[Admin UI guide](https://AZX-PBC-OSS.github.io/TaskQ/guides/admin-ui/) for the
full route table and the host-authentication options.

## Azure Managed Identity Scaffold

`aad.py` is a deployment scaffold for a worker and web app that authenticate
to Azure Database for PostgreSQL and Azure Cache for Redis with Microsoft
Entra ID managed identities.

Prerequisites:

1. Install `taskq-py[aad,redis,fastapi]`.
2. Enable Microsoft Entra authentication on your Azure Database for PostgreSQL
   and Azure Cache for Redis instances.
3. Assign the managed identity to your compute and grant it access to the
   TaskQ schema and Redis keys.
4. Set `TASKQ_PG_DSN` without a password, `TASKQ_REDIS_URL`, and
   `TASKQ_QUEUES=examples` so the worker consumes the queue `process_item` is
   declared on. Outside development, also set `TASKQ_ENQUEUE_TOKEN`; the web
   scaffold's `POST /enqueue` route requires `Authorization: Bearer
   <TASKQ_ENQUEUE_TOKEN>` and startup fails closed without it. Development may
   omit the token, which logs an unauthenticated-surface warning.

Run the worker with `python -m examples.fastapi_app.aad worker` and the web
app with `python -m examples.fastapi_app.aad serve`. The worker shares one
`ReloadSchedule` across every credential-backed Postgres role, and the serve
client rebuilds its pools on the same capped cadence. This is a cloud
scaffold: the test suite exercises its enqueue route and schedule wiring with
a non-Azure provider and never calls Azure.

## Docker Compose

From the `examples/` directory:

```bash
docker compose --profile example up
```

This starts Postgres, Redis, two `examples/worker.py` replicas (`worker-1`,
`worker-2`), the `examples/app.py` and `examples/admin_app.py` demo apps, and
this FastAPI app on port 8002. The compose service runs with
`TASKQ_ENVIRONMENT=dev`, so the bearer tokens are optional locally; unlike the
standalone `uvicorn` command above, the compose stack always includes workers,
so enqueued jobs complete.
