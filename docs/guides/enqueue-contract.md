# Language-neutral enqueue contract

TaskQ is a Python library, but producers do not have to be. Two surfaces let a
team that writes TypeScript, Go, Rust, or anything that speaks HTTP and SQL
enqueue jobs without importing Python:

- the **HTTP enqueue API**, an embeddable FastAPI router (`taskq.web.enqueue`)
  that non-Python services call over the network, and
- the **raw SQL contract**, two versioned statement files TaskQ packages and
  guarantees stable, that a non-Python service executes against PostgreSQL
  directly.

Both surfaces feed the same `jobs` table, so the same worker fleet, retries,
schedules, and observability apply to every job regardless of which surface
produced it. The [FastAPI integration guide](fastapi.md) covers the host
application as a whole; this page is the wire-level contract for producers.

The HTTP surface is the recommended default: it validates payloads against the
actor's model and enforces the admission limits the raw SQL path does not. Use
the SQL path when HTTP is not available between producer and host.

## Mount the HTTP router

The router exposes two routes and owns no version prefix. The host mounts it
wherever it likes; the conventional prefix is `/v1`, giving
`POST /v1/jobs` and `GET /v1/actors/{actor}/schema`.

```python no-exec - the host app and its settings live outside this page
from fastapi import FastAPI

from taskq import TaskQ
from taskq.web.enqueue import create_router

app = FastAPI()

client = TaskQ(settings=...)  # the host's loaded TaskQSettings

router = create_router(
    client=client,
    actors=[process_order],  # ActorRef declarations from the host's actors module
)
app.include_router(router, prefix="/v1")
```

`actors` is the registry of actors an HTTP caller may enqueue onto. Every
entry is an `@actor`-decorated reference; its payload model defines both the
runtime validation and the published schema. Pass a sequence or a mapping of
name to reference; duplicate or mismatched names fail at startup, not at
request time.

| Route | Purpose |
|---|---|
| `POST /jobs` | Enqueue one job. `201` when created, `200` when deduplicated. |
| `GET /actors/{actor}/schema` | The actor's payload JSON Schema, for client codegen. |

## Authenticate

The router is a write endpoint on your network, so it fails closed: outside a
dev environment (`TASKQ_ENVIRONMENT=dev` or `development`), starting the
router without either an `auth_dependency` or a `TASKQ_ENQUEUE_TOKEN` raises
`RuntimeError` at startup. Serving unauthenticated deliberately (ingress-level
auth) requires an explicit `TASKQ_ENQUEUE_REQUIRE_AUTH=false` and emits a
startup warning.

With a token configured, callers present it as a bearer credential:

```bash
curl -X POST https://jobs.internal/v1/jobs \
  -H "Authorization: Bearer $TASKQ_ENQUEUE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"actor": "process_order", "payload": {"order_id": "42"}}'
```

A missing or wrong token answers `401` with `WWW-Authenticate: Bearer`.
Duplicate `Authorization` headers are rejected rather than picking one.
`TASKQ_ENQUEUE_TOKEN` is distinct from the admin UI and health/metrics
credentials. An empty setting loads as unset; non-ASCII, whitespace, and
control characters are rejected. Outside dev, an unset token still fails
router startup unless an `auth_dependency` is configured or authentication is
explicitly disabled.

Authentication precedes the router's request-body validation. The
`Content-Type`, `Content-Length`, body-size, and JSON validation described
below run only after the credential check succeeds, so a missing or wrong
token answers `401` without the request body being read or parsed. A host
application can also configure its own, tighter request-body limit (for
example `FastAPI(max_body_size=...)` on FastAPI versions that support the
option); that limit applies alongside the router's. The framework enforces a
host limit differently for declared and streamed bodies:

- A declared `Content-Length` over the host limit does not refuse the request
  before authentication. The router's auth dependency still runs, and when
  the response starts the framework replaces it with a plain-text
  `413 Content Too Large` response, so such a request can answer plain-text
  `413` instead of `401` or the router error envelope.
- A body without a declared length is bounded as it is read. An
  unauthenticated chunked request is never read and remains `401`, while an
  authenticated chunked request over the host limit can surface through the
  router as `413 http_error`.

## Request body

`POST /jobs` takes a JSON object. Field names are snake_case; unknown fields
are refused.

| Field | Type | Notes |
|---|---|---|
| `actor` | string, required | Registered actor name. Unknown names answer `404 unknown_actor`. |
| `payload` | object, required | Validated against the actor's payload model; a mismatch answers `422 validation_error` and never echoes your values back. |
| `queue` | string | Explicit durable queue override. The job stores `queue` as its placement label and `queue_override` as its durable routing target, so every retry, reclaim, snooze, operator retry, and DLQ redrive stays on that queue. Omit it to resolve the actor's stored queue; that resolved queue is written with `durable=False`, so it never becomes a pin. By default an explicit queue no fleet `actor_config` row routes to is stored and logs an advisory when a queue snapshot is available. With `TASKQ_QUEUES_STRICT=true`, a confirmed unknown queue answers `422 unknown_queue`; empty or unavailable snapshots and queues declared through `TASKQ_QUEUES` remain fail-open during deployment ambiguity. A placement into a queue whose `retiring_at` is set answers `409 queue_retiring`. |
| `priority` | integer | Overrides the actor's configured default priority. |
| `scheduled_at` | RFC 3339 timestamp with offset | Future timestamps store the job as `scheduled`; the server clock is authoritative. |
| `identity_key` | string | Logical entity key; required for the actor's `unique_for` dedup to apply, and used by fairness scheduling. |
| `fairness_key` | string | Fairness scheduling key. |
| `idempotency_key` | string | Dedup key; see [Idempotency](#idempotency). |
| `idempotency_scope` | string | Namespace for the idempotency key; defaults to the empty scope. A non-empty scope requires `idempotency_key`. |
| `start_to_close_seconds` | number | Whole-job execution budget, greater than 0 and at most 31,536,000. |
| `heartbeat_timeout_seconds` | number | Execution heartbeat budget, same bounds. |
| `tags` | array of strings | Added to the actor's configured tags; union preserves order and deduplicates. |
| `metadata` | object | Free-form job metadata. The six reserved keys listed below are refused. |

Per-call `unique_for` and singleton/workflow control fields are deliberately
absent from the wire model. Actor-declared `unique_for` and `singleton` still
run through the same Python client preflights when the router enqueues. What a
caller cannot do is supply or forge those controls per request: attempting to
forge them through `metadata` answers `422 invalid_enqueue_options`. The
reserved metadata keys are `batch_id`, `cron_schedule_id`, `root_job_id`,
`singleton`, `flow_id`, and `wf_emit_reservation`.

The request must be JSON: anything else on `Content-Type` answers `415
unsupported_media_type`. Bodies are bounded by `TASKQ_ENQUEUE_MAX_BODY_BYTES`
(default 1 MiB, bounds 64 bytes to 100 MiB). An oversized declared
`Content-Length` answers `413 payload_too_large` before the body is read, and
chunked, absent, or understated lengths are cut off mid-read at the same
limit, so a body can never bypass the bound by lying about its size.

A well-formed body that names nothing registered answers `404 unknown_actor`
before any storage is touched.

## Idempotency

`Idempotency-Key` is accepted as a header alias for the body's
`idempotency_key`. Header only, body only, or both with identical values are
the same request; sending both with different values, or repeating the header,
answers `400 conflicting_idempotency_key`.

```bash
curl -X POST https://jobs.internal/v1/jobs \
  -H "Authorization: Bearer $TASKQ_ENQUEUE_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-42-receipt" \
  -d '{"actor": "process_order", "payload": {"order_id": "42"}}'
```

The semantics are get-or-create: uniqueness is `(idempotency_scope,
idempotency_key)` across the whole schema. Singleton and `max_pending`
preflights run before the idempotency lookup, so an active singleton answers
`409 singleton_collision` and an actor at its `max_pending` cap answers `429
max_pending_exceeded` rather than a deduplicated response. Once those preflights admit the request,
re-submitting a key returns the existing job as a `200` response with
`"deduplicated": true` even when the new payload differs; there is no payload
fingerprint comparison. When the key already belongs to a different actor the
request answers `409 idempotency_key_actor_mismatch`: returning another actor's
job would look exactly like a successful dedup while handing you a handle to
someone else's result.

A deduplicated response can also carry `"deduplicated_onto_terminal": true`,
meaning the matched job already reached a terminal state. The response is
still the truthful row; nothing is re-run by the dedup.

## Trace propagation

Pass a W3C `traceparent` header and the job row stores the upstream
`trace_id` and `span_id`, so the job's worker execution links to the
producer's trace even when no OpenTelemetry SDK is configured on the host. A
malformed `traceparent` is ignored, per the W3C specification, rather than
failing the enqueue.

## Response

`201 Created` for a new job, `200 OK` when deduplicated:

```json
{
  "job_id": "01952892-7d3f-7c31-b5a1-2d7f2ec46b31",
  "actor": "process_order",
  "queue": "orders",
  "status": "pending",
  "priority": 5,
  "scheduled_at": "2026-12-18T03:02:49.123456+00:00",
  "deduplicated": false,
  "deduplicated_onto_terminal": false
}
```

`status` is one of `pending`, `scheduled`, `running`, `succeeded`, `failed`,
`cancelled`, `crashed`, `abandoned`. `scheduled_at` preserves a supplied
timestamp, whether past or future; when omitted, it is the server clock at
insert.

## Status and error matrix

Every error handled by the enqueue router uses the same envelope,
`{"error": ..., "detail": ...}` with optional context fields, so clients
dispatch on `error`, not on prose. Framework-level unmatched-path `404` and
method-not-allowed `405` responses keep Starlette's standard `{"detail": ...}`
shape. A host-configured `FastAPI(max_body_size=...)` limit can also replace
the response at response start with the framework's plain-text
`413 Content Too Large` for a declared oversized body, bypassing this envelope
(see [Authenticate](#authenticate)).

Strict omitted-queue resolution and storage checkout on `POST /jobs` are
bounded by `TASKQ_ADMIN_ACQUIRE_TIMEOUT` (default `5.0` seconds). This setting
is shared across the admin UI, progress, SAML callback, and HTTP enqueue
routers in the same process, so changing it adjusts all of them together.

| Status | `error` value | Meaning |
|---|---|---|
| 400 | `invalid_json` | Body is not valid JSON. |
| 400 | `invalid_request` | Malformed or repeated `Content-Length`. |
| 400 | `conflicting_idempotency_key` | Header and body keys disagree, or the header repeats. |
| 401 | `unauthorized` | Missing or wrong bearer token. |
| 4xx / 5xx (host-defined, non-401) | `http_error` | A host `auth_dependency` raised a non-401 `HTTPException` (for example `403` or `429`); status code, headers, and `detail` come from the host exception. |
| 404 | `unknown_actor` | Actor is not in the router's registry. |
| 409 | `singleton_collision` | A singleton job is already active (includes `Retry-After` when the server can estimate one). |
| 409 | `idempotency_key_actor_mismatch` | The key belongs to another actor's job. |
| 409 | `queue_retiring` | The explicit `queue` or the resolved actor queue is retiring (`queues.retiring_at` is set), so the placement fence refuses the job and nothing is written. Unretire the queue or choose another queue. |
| 413 | `payload_too_large` | Body exceeds `max_body_bytes` (reported in the error). |
| 415 | `unsupported_media_type` | `Content-Type` is not JSON. |
| 422 | `validation_error` | Payload or field validation failed; `detail` lists sanitized `loc`, `msg`, `type` entries. |
| 422 | `invalid_enqueue_options` | A reserved metadata key was supplied. |
| 422 | `unknown_queue` | Under `TASKQ_QUEUES_STRICT=true`, validation positively confirms the explicit `queue` is absent from both fleet assignments and the process's declared queue set. |
| 429 | `max_pending_exceeded` | The actor's queue-depth cap is reached; retry after `Retry-After` seconds. |
| 429 | `max_pending_lock_timeout` | The capacity check timed out; safe to retry. |
| 503 | `postgres_unavailable` | Storage is unavailable or checkout timed out; retry after `Retry-After` seconds. |
| 503 | `actor_queue_unavailable` | The actor's queue could not be resolved (or resolution timed out); retry after `Retry-After` seconds. |
| 503 | `client_not_open` | The host client is not open; retry after `Retry-After` seconds. |
| 503 | `schema_not_migrated` | The TaskQ schema is not migrated; retry after `Retry-After` seconds once migrations have run. |
| 503 | `enqueue_lock_timeout` | A dedup lock timed out; retry after `Retry-After` seconds. |

`422 validation_error` and `422 invalid_enqueue_options` never echo raw input
values back in `detail`; only field locations, stable message kinds, and
Pydantic's error types cross the boundary.

## Actor schemas and client codegen

`GET /v1/actors/{actor}/schema` returns the actor's payload schema, a Draft
2020-12 JSON Schema derived from the actor's Pydantic payload model. The
response is static per actor and carries a strong `ETag`, plus
`Cache-Control: private, no-cache`; an unknown actor answers `404`. A `HEAD`
variant returns the same validators without a response body.

```bash
curl https://jobs.internal/v1/actors/process_order/schema \
  -H "Authorization: Bearer $TASKQ_ENQUEUE_TOKEN" \
  -o process_order.schema.json
```

Generate producer types from the schema with your stack's standard tooling:

```bash
# TypeScript
npx json-schema-to-typescript process_order.schema.json > process_order.ts

# Go
quicktype --src-lang schema --lang go \
  --top-level ProcessOrderPayload process_order.schema.json
```

Commit the generated types and regenerate them in CI when the schema changes.
To check for a change without downloading the schema body, issue `HEAD` and
compare its `ETag` with the value used for the last generation.

## The raw SQL contract

When a producer cannot reach the HTTP API but shares the PostgreSQL database,
TaskQ packages two versioned SQL statements under `taskq.contracts`:

- `core_insert_v1.sql` inserts one job, and
- `lookup_idempotency_v1.sql` resolves a zero-row insert to the existing job.

These files are the contract: a version never changes its meaning after
release, and new versions are added under new names, so a producer can pin the
version it integrates against. The canonical text is embedded below, exactly
as packaged.

### `core_insert_v1.sql`

```sql
--8<-- "taskq/contracts/core_insert_v1.sql"
```

Replace the literal `"{schema}"` token with your double-quoted configured
schema identifier (for example `"taskq"`, or `"MySchema"` to preserve case on a
mixed-case schema identifier), then execute the statement with the bind
parameters in order. `core_insert_v1` assumes the fully migrated
scoped-idempotency schema where the composite `(idempotency_scope,
idempotency_key)` unique index is active and the legacy single-column index has
been dropped:

| Bind | Type | Meaning |
|---|---|---|
| `$1` | text | Actor name. Must have an `actor_config` row. |
| `$2` | jsonb | Payload, stored as given: no schema validation runs on this path. |
| `$3` | smallint, nullable | Priority override; otherwise the actor's `default_priority`, else 0. |
| `$4` | timestamptz, nullable | Optional timestamp, preserved when supplied. A future value makes the status `scheduled`; a past or current value makes it `pending`. |
| `$5` | text, nullable | Identity key. |
| `$6` | text, nullable | Fairness key. |
| `$7` | text, nullable | Idempotency key. |
| `$8` | text, nullable | Idempotency scope; stored as the empty string when NULL. |
| `$9` | double precision, nullable | Start-to-close budget in seconds. |
| `$10` | double precision, nullable | Heartbeat budget in seconds. |
| `$11` | double precision, nullable | Schedule-to-close budget in seconds. |
| `$12` | text[], nullable | Caller tags, unioned in order onto the actor's configured tags. |
| `$13` | jsonb, nullable | Metadata, stored without the six reserved keys. |
| `$14` | text, nullable | Upstream W3C trace id. |
| `$15` | text, nullable | Upstream W3C span id. |

Queue, `max_attempts`, retry curve, and result TTL come from the actor's
`actor_config` row, not from the caller. The statement returns `id, actor,
queue, status, priority, scheduled_at` for a new job, and **zero rows** when
either the actor has no `actor_config` row or the idempotency key already
exists.

### `lookup_idempotency_v1.sql`

```sql
--8<-- "taskq/contracts/lookup_idempotency_v1.sql"
```

Binds `$1` idempotency scope (nullable, normalized to the empty string) and
`$2` idempotency key, returning the same columns for the existing job or zero
rows.

### Disambiguating a zero-row insert

A zero-row result from `core_insert_v1` has two causes: an idempotency conflict
or no `actor_config` row. This disambiguation sequence requires `READ COMMITTED`
so each statement observes a fresh snapshot (under `REPEATABLE READ` or
`SERIALIZABLE`, a concurrent winner committed after the transaction began would
stay invisible to the lookup and be misdiagnosed as a missing actor). Work the
steps in order and stop at the first match:

1. Run `lookup_idempotency_v1` with the same scope and key.
2. It returns a row for **your** actor: idempotent match. The earlier insert
   won and your job exists; treat the returned row as the enqueue result.
3. It returns a row for a **different** actor: cross-actor key mismatch. Stop
   and surface an error (the HTTP surface reports the same condition as `409
   idempotency_key_actor_mismatch`); while that row exists, re-submitting with
   the same key cannot produce your job.
4. It returns no row: a zero-row lookup can happen under `READ COMMITTED` when
   the conflicting row was pruned or popped between the insert's conflict and
   your lookup. Re-run `core_insert_v1` once. The retry either succeeds,
   matches an idempotent winner, or lands on step 5.
5. The retry also returned zero rows and the lookup is still empty: the actor
   has no `actor_config` row. Seed the actor configuration before enqueueing;
   do not loop on the insert.

### Limitations of the raw SQL path

The SQL contract is an insert, not a client. The following are enforced by the
Python client and the HTTP surface and are **not** enforced by
`core_insert_v1`:

| Limitation | Consequence |
|---|---|
| No payload validation | The JSON you bind is stored as given; no schema, type, or shape check runs. |
| No field-domain validation | Positive timeout bounds, idempotency-key length and character rules, tag grammar, and priority domain checks are not enforced; bound values are stored subject only to database column types and constraints. |
| No `unique_for` | Identity-window dedup does not apply; the same `identity_key` inserts freely. |
| No `max_pending` | Queue-depth caps are not consulted; a flood of inserts is admitted. |
| No `singleton` | No active-singleton preflight; two inserts both land. |
| No workflow columns | The six reserved metadata keys are stripped, so workflow provenance cannot be minted and workflow features cannot be driven from this path. |
| No producer metrics | No OpenTelemetry `PRODUCER` span and no `messaging.client.published.messages` counter are emitted; propagate traces by binding `$14` and `$15`. |
| No durable queue override | The statement writes the actor's `actor_config.queue` as the placement label and leaves `queue_override` NULL; a per-job durable override requires the HTTP or Python enqueue surface. |
| No typed retirement error | The placement fence still refuses an insert into a retiring queue with SQLSTATE `23514` and constraint name `jobs_queue_not_retiring`; map that constraint yourself. |

Everything else is first-class: rows inserted this way are dispatched by the
regular worker fleet, honor the actor's retry curve and priority defaults, wake
waiting workers through the insert trigger, and appear in the normal
observability views. When your producer can run Python client preflights
instead, use the HTTP surface; it validates payloads and enforces the caps this
table lists.

## Where to look next

- [FastAPI integration](fastapi.md) for the host application: app factory,
  lifespan, connection pools, and testing tiers.
- [API reference: Web](../api-reference/web.md) for the rendered
  `taskq.web.enqueue` parameter contract.
- [Jobs & clients](jobs-clients.md) for how the Python client treats the same
  fields, and for `unique_for` and singleton semantics in full.
