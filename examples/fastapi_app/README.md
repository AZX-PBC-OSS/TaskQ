# FastAPI Example App

A minimal FastAPI application demonstrating enqueue, real-time job streaming
via SSE, and cancellation using only the public `taskq` surface.

## Running

```bash
uv run uvicorn examples.fastapi_app.main:app --reload
```

This app only enqueues jobs — it does not run a worker. The `process_item`
actor it enqueues is registered in `examples/worker.py`'s `ACTORS` dict, so
also start a worker in a separate terminal or the demo will hang with jobs
stuck `pending` (module form: the worker imports `examples.actors`, which
needs the repo root on the import path):

```bash
TASKQ_QUEUES=examples uv run python -m examples.worker
```

`TASKQ_QUEUES=examples` matters: the worker otherwise consumes the
`default` queue only, and the `process_item` actor is registered on the
`examples` queue — without it the demo still hangs with jobs stuck
`pending`.

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `TASKQ_PG_DSN` | Yes | Postgres DSN (e.g. `postgresql://user:pw@host/db`) |
| `TASKQ_REDIS_URL` | No | Redis URL; enables Redis transport for `tq.stream()` |
| `TASKQ_SCHEMA_NAME` | No | TaskQ schema name (default: `taskq`) |

## API

### Enqueue a job

```bash
curl -X POST http://localhost:8000/jobs
# → {"job_id": "a1b2c3d4-..."}
```

### Stream job events (SSE)

```bash
curl http://localhost:8000/jobs/{job_id}/stream
# → data: {"job_id":"...","status":"running","progress_state":{...},"progress_seq":1,"terminal":false}
# → data: {"job_id":"...","status":"succeeded","progress_state":{...},"progress_seq":3,"terminal":true}
```

**Note:** The SSE endpoint has no authentication — this is out of scope for
the demo. Production deployments must add auth.

### Cancel a job

```bash
curl -X DELETE http://localhost:8000/jobs/{job_id}
# → {"cancelled": true}
```

## Embedding the admin UI in production

`main.py` is a demo with no authentication. A production host mounts the admin
router behind its own auth dependency and tells the mount where its login and
home routes live, so a refused caller is handed back to the host rather than
to a dead end:

```python no-exec — fragment: require_admin and pool are supplied by the host
from fastapi import FastAPI

from taskq.web.admin import create_router, setup_admin_state

from .auth import require_admin  # your dependency: raise 401/403, return an identity

bundle = create_router(
    auth_dependency=require_admin,
    base_path="/admin",
    login_url="/login",  # same-origin path; the mount appends the caller's page
    home_url="/",  # same-origin path; offered as "Return to home"
)
app = FastAPI()
setup_admin_state(app, bundle, pg_pool=pool)  # call from your lifespan with its live pool
app.include_router(bundle.router, prefix="/admin")
```

When `require_admin` raises `401`, an unauthenticated browser navigation to `/admin/queues` becomes
`302 /login?next=%2Fadmin%2Fqueues`; the htmx and `admin.js` polls get the same
target as `HX-Redirect` and navigate the whole page; a `403` from your
dependency is shown as "Access denied" with a `Return to home` link and is
never redirected back to the IdP. Machine routes (`/admin/api/*`,
`/admin/jobs/api/*`, `/admin/sse/*`, `/admin/jobs/count`) always answer
`401 {"detail": ...}` instead, and both surfaces are `Cache-Control: no-store`.

Every admin page reads live state from PostgreSQL, so a production mount also
passes `pg_pool`/`schema` (or `client=`) and a `backend` for the mutation
buttons - see the admin UI guide's `create_router()` table.

## Docker Compose

```bash
docker compose --profile example up
```

This starts 7 services: Postgres, Redis, two `examples/worker.py` replicas
(`worker-1`, `worker-2`), the `examples/app.py` and `examples/admin_app.py`
demo apps, and the FastAPI app on port 8002. Unlike the standalone `uvicorn`
command above, this always includes a worker, so enqueued jobs complete.
