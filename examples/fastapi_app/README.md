# FastAPI Example App

The canonical TaskQ-in-FastAPI assembly, in one runnable app: an app factory
whose lifespan owns a `TaskQ` client built from `TaskQSettings`, a dedicated
LISTEN pool for the admin's SSE feeds, the admin UI mounted at `/admin`, and a
per-job progress bridge at `/progress`. The application's own routes are typed
against `TaskQClient` and read their client through one `get_tq` dependency,
so a unit test can swap in an in-memory client with no database.

Full walkthrough: [FastAPI Integration](https://AZX-PBC-OSS.github.io/TaskQ/guides/fastapi/).

## Running

```bash
TASKQ_ENVIRONMENT=dev uv run uvicorn examples.fastapi_app.main:create_app --factory --reload
```

`TASKQ_ENVIRONMENT=dev` permits starting without `TASKQ_DEMO_AUTH_TOKEN` for
local development. Outside `dev`, set `TASKQ_DEMO_AUTH_TOKEN` (in your
environment or `.env`); otherwise the `/admin` and `/progress` router factories
refuse startup fail-closed.

The app only enqueues jobs; it does not run a worker. `process_item` is
registered in `examples/worker.py`'s `ACTORS` dict on the `examples` queue, so
start a worker in a second terminal or enqueued jobs stay `pending`:

```bash
TASKQ_QUEUES=examples uv run python -m examples.worker
```

`TASKQ_QUEUES=examples` matters: without it the worker consumes `default`
only, and `process_item` jobs never run.

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `TASKQ_PG_DSN` | Yes | PostgreSQL DSN. Migrate the schema before first use. |
| `TASKQ_REDIS_URL` | No | Redis URL; serves live progress SSE and admin live state. Without it the progress stream answers `503` and clients poll `/progress/api/job/{job_id}/state`. |
| `TASKQ_SCHEMA_NAME` | No | TaskQ schema name (default: `taskq`). |
| `TASKQ_ENVIRONMENT` | No | Deployment environment label. Setting `dev` or `development` permits unauthenticated `/admin` and `/progress` mounts when `TASKQ_DEMO_AUTH_TOKEN` is unset. |
| `TASKQ_DEMO_AUTH_TOKEN` | No | Bearer token required by the admin and progress mounts (resolved through TaskQ's `.env` cascade as well as process environment variables). Unset leaves them unauthenticated, which the routers only permit when `TASKQ_ENVIRONMENT` is `dev`/`development` or when `TASKQ_ADMIN_UI_REQUIRE_AUTH=false` / `TASKQ_PROGRESS_REQUIRE_AUTH=false` is explicitly configured. |
| `TASKQ_ADMIN_ACTIONS_ENABLED` | No | Opt-in to admin mutation actions such as cancel, retry, and run-now (default: `false`; mutations answer `403` until enabled). |
| `TASKQ_ADMIN_UI_SECURE_COOKIES` | No | Marks the admin CSRF cookie `Secure` (default: `true`). Set to `false` only for plain-HTTP local development (as the Docker Compose stack does). |

## API

```bash
# Enqueue (body is optional; the demo's tenant is stamped on the job)
curl -X POST http://localhost:8000/jobs -H 'content-type: application/json' -d '{"name": "widget", "steps": 1}'
# → 201 {"job_id": "019a…"}

# Read status and, once terminal, the result
curl http://localhost:8000/jobs/{job_id}
# → {"job_id": "019a…", "status": "succeeded", "result": {"name": "widget", "steps_completed": 1}}

# Cancel; the answer reports what actually happened
curl -X DELETE http://localhost:8000/jobs/{job_id}
# → {"job_id": "019a…", "previous_status": "pending", "new_status": "cancelled", "cancellation_initiated": true}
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
`/progress` request.

The demo's job API is unauthenticated on purpose. Before exposing it, add your
deployment's authentication and object-level authorization to the application
router. The [FastAPI Integration](https://AZX-PBC-OSS.github.io/TaskQ/guides/fastapi/)
guide covers the separate `get_tq` client-injection seam and testing tiers.

## Admin UI

The lifespan mounts `taskq.web.admin.create_router(client=tq, settings=…)` at
`/admin`, binds its resources with `setup_admin_state(app, bundle)`, and calls
`teardown_admin_state(app)` on shutdown. The bundle serves reads and mutations
from the app's own client, so the admin always sees the same schema, pool, and
backend as the job API. See the
[Admin UI guide](https://AZX-PBC-OSS.github.io/TaskQ/guides/admin-ui/) for the
full route table and the host-authentication options.

## Docker Compose

```bash
docker compose --profile example up
```

This starts 7 services: Postgres, Redis, two `examples/worker.py` replicas
(`worker-1`, `worker-2`), the `examples/app.py` and `examples/admin_app.py`
demo apps, and this FastAPI app on port 8002. Unlike the standalone `uvicorn`
command above, the compose stack always includes workers, so enqueued jobs
complete.
