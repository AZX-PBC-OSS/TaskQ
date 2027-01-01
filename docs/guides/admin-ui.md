# Admin UI

The TaskQ admin UI is a FastAPI and Jinja2 dashboard over the TaskQ schema. It
shows jobs, queues, workers, schedules, actors, batches, workflows, rate
limits, reservations, dead letters, and fleet health from Postgres. It is
read-only by default. Writes are opt-in and CSRF-protected.

Use the standalone `taskq ui serve` command for a dedicated admin process, or
mount the router in your own FastAPI app. The second option, plus write
actions, CSRF hooks, dedicated pools, subpath mounting, and CSP, is covered in
[Configuration and embedding](admin-ui/configuration-and-embedding.md).

## Quick start

```sh
taskq ui serve
```

The command starts Uvicorn on `TASKQ_ADMIN_HOST:TASKQ_ADMIN_PORT` (default
`0.0.0.0:8080`) and serves the admin at `/admin`. It reads the usual `TASKQ_`
environment variables or `.env` files.

The settings you are most likely to touch:

| Variable | Default | Purpose |
|---|---|---|
| `TASKQ_ADMIN_HOST` | `0.0.0.0` | bind address |
| `TASKQ_ADMIN_PORT` | `8080` | bind port |
| `TASKQ_PG_DSN_DIRECT` | none | direct Postgres DSN; preferred because admin SSE uses `LISTEN` |
| `TASKQ_REDIS_URL` | none | enables live progress streams and live rate-limit state |
| `TASKQ_SCHEMA_NAME` | `taskq` | schema the admin reads |
| `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` | `2.0` | refresh interval for polling pages (`0.1` minimum) |
| `TASKQ_ADMIN_ACTIONS_ENABLED` | `false` | enables cancel, retry, snooze, schedule actions, queue caps, and pause/resume |
| `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET` | `false` | enables the rate-limit reset button |
| `TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE` | `false` | enables dead-letter redrive |
| `TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL` | `false` | enables the review-then-cancel bulk flow |
| `TASKQ_ADMIN_BULK_CANCEL_MAX` | `500` | maximum rows one bulk cancel may write (1 to 10000) |
| `TASKQ_ADMIN_UI_WORKFLOWS_ENABLED` | `true` | set to `false` to remove the whole workflow surface (governs `create_router()` and `taskq ui serve`; a `compile_admin_router(enable_workflows=...)` blueprint fixes its surface at compile time and bound settings cannot change it) |
| `TASKQ_ADMIN_UI_REQUIRE_AUTH` | `true` | fail closed when no auth dependency is configured |
| `TASKQ_ADMIN_MAX_SSE_CONNECTIONS` | `50` | global SSE connection cap |
| `TASKQ_ADMIN_ACQUIRE_TIMEOUT` | `5.0` | seconds to wait for a pool checkout or Redis read |
| `TASKQ_HEALTH_TOKEN` | none | bearer token for `/jobs/health/*` |
| `TASKQ_HEALTH_REQUIRE_TOKEN` | `true` | refuse to start without a health token outside dev |

A minimal Docker Compose service:

```yaml
services:
  taskq-admin:
    image: your-app
    command: taskq ui serve
    environment:
      TASKQ_PG_DSN: postgresql://taskq:taskq@postgres:5432/taskq
      TASKQ_REDIS_URL: redis://redis:6379/0
      TASKQ_ADMIN_HOST: "0.0.0.0"
      TASKQ_ADMIN_PORT: "8080"
    ports:
      - "8080:8080"
```

The process opens one Postgres pool with a ceiling of 4 connections
(`UI_POOL_MAX` from `taskq.constants`). At most half may be held by `LISTEN`
streams, which leaves the rest for page renders. A credential rotation briefly
holds up to 8 connections while old and new pools overlap.

## Mounting in FastAPI or running standalone

`taskq ui serve` builds the router, pool, and mutation backend for you. An
embedded mount gives you the same pages inside your app and lets you reuse your
own authentication.

The one-line difference:

- Standalone: `taskq ui serve`.
- Embedded: `create_router(...)`, then `setup_admin_state(app, bundle)`, then
  `app.include_router(bundle.router, prefix="/admin")`.

With actions enabled, the standalone command builds a `PostgresBackend` over
its own admin pool, so the cancel, retry, snooze, bulk cancel, schedule run-now,
and dead-letter routes work there too. With actions disabled it mounts no
backend; mutation routes answer `403` naming the setting, and buttons are not
rendered.

For the full parameter table, lifespan wiring, dedicated pools, and CSRF
details, see
[Configuration and embedding](admin-ui/configuration-and-embedding.md).

When one process builds several admin apps, such as a multi-tenant host or a
test suite with many app factories, compile the route table once with
`compile_admin_router()` and call `AdminBlueprint.bind()` for each app. Binding
reuses the frozen shared router while keeping each app's settings, templates,
caches, warning latches, and nested progress stream budget isolated. See
[Compile once and bind per app](admin-ui/configuration-and-embedding.md#compile-once-and-bind-per-app).

## Fleet overview and main views

All `GET` routes are read-only. Pages render HTML; routes under `/api/` answer
JSON. Every route checks out a connection with a bound: if the checkout does
not arrive within `TASKQ_ADMIN_ACQUIRE_TIMEOUT`, the response is `503` with
`Retry-After: 2`.

### Fleet overview (`/admin/`)

The front page renders the same snapshot as `GET /admin/api/fleet`. Both read
through a five-second single-flight cache, so a page refresh and an API poll
inside one window cost one six-read checkout. Every number comes from
`taskq.insights`.

The page has:

- Four key indicators: failure counts for the window against the prior equal
  window; the worst queue's clean claim-latency p95 with sample counts; the
  open dead-letter depth and oldest age; and the queue count with triage
  verdicts.
- A failure trend over two windows, with a table view behind a disclosure.
- A queue table with stored mode, pause state, caps, due work, capacity,
  clean p95, and verdicts.

Query parameters are `window` (`1h`, `6h`, `24h`, `7d`; default `24h`) and
`live` (`on` or `off`; default `on`). Unknown values or undeclared parameters
are `400`.

`?live=off` serves a page with no polling and no meta refresh, plus a resume
link. That satisfies the WCAG pause requirement without JavaScript.

### Queues

`GET /admin/queues` lists every queue with active jobs and every queue with a
stored row. For each it shows pending, scheduled, running, and failed counts,
live workers, stranded count, pause state, retirement state, and the stored cap
with held and draining slots. The roll-up is capped at 200 queues. Pending,
scheduled, and running counts are attributed to their effective routing queue:
a durable
`queue_override` first, then an unpinned re-pended row's actor assignment, then
the placement label. Failed counts keep the recorded placement label, so
terminal history never reads current actor assignments.

The **Retirement** column shows `Not retiring` for an open queue, or a retiring
badge with its age beside either `N blockers` (plus `(capped)` when a category
saturated the bounded read) or `Safe to stop consumers` when the blocker total
is zero.

`GET /admin/queues/{queue}` lists jobs by status (`pending` by default,
paginated 100 rows) and carries the capacity editor, the read-only retirement
section, and the active partition table. The capacity section is on the detail
page because that page suppresses auto-refresh, so typing in the editor is not
wiped. An open queue's detail page shows its own non-retiring copy (the queue
still accepts new placements; retire it before stopping its consumers) and
skips the retirement-status read entirely. A retiring queue's retirement
section shows `retiring_at`, the blocker total, and each
category: actor assignments, override pending or scheduled, override running,
override terminal retryable, non-override producer pending or scheduled,
assignment-routed pending or scheduled, assignment running, and active routed
rows. When blockers remain it prints the CLI remedies (`taskq actor-config
move-queue`, `taskq queues retarget-overrides`, and `taskq queues
retirement-status`).

The **Live Workers** column uses the same liveness window as the leader's
sampler (`TASKQ_ADMIN_WORKER_LIVENESS_SECONDS`). The **Stranded** column counts
the two routing reasons only: no actor config, or no live worker on the
effective routing queue, including a durable `queue_override` target.

The orphan warning banner names at most 200 queues with pending or scheduled
work that no live worker subscribes to, sorted by name (reading one extra row
to detect overflow). Orphan detection uses the effective routing queue. Above
200, it lists the first 200 and appends an explicit notice that more orphaned
queues exist, so a partial list never reads as complete.

All overview reads (queue roll-up, configured queues, stored queue state,
cap-slot occupancy, retirement statuses, orphaned queues, live workers, and
stranded work) run on one connection checkout, each inside its own `READ ONLY`
transaction with a transaction-local `statement_timeout = '2000ms'` under a 6 s
aggregate deadline. Seven statements always run; the grouped retirement-status
read joins them only when at least one rendered queue is retiring, so a
healthy fleet skips it entirely. When it runs it is one grouped bounded call
for the retiring rendered queue set, so the query count does not grow with the
number of retiring queues.
A statement or aggregate overrun answers `503` with `Retry-After: 5` (the
branded non-retrying timeout page on browser navigation, or the `role="alert"`
stale-data notice on an htmx poll tick); ordinary SQL errors stay `500`.

Queue writes:

| Route | Effect |
|---|---|
| `POST /admin/queues/{queue}/pause` | stops new claims; running jobs finish; cron keeps producing |
| `POST /admin/queues/{queue}/resume` | wakes subscribed workers as the row commits |
| `POST /admin/queues/{queue}/max-concurrent` | sets a leased-slot cap (`1` to `10000`) or clears it |
| `POST /admin/queues/{queue}/max-concurrent-per-key` | sets a round-robin per-partition budget, or clears it |

A repeated pause keeps the original pause instant, so the reported pause age
does not reset. A cap shrink or clear marks surplus slots as draining; those
slots retire as their holders finish. Setting a cap to `0` is refused; a
per-actor drain uses `taskq actor-config set --max-concurrent 0`.

Retirement state is read-only in the Admin UI. Retiring or unretiring a queue
and retargeting or clearing durable overrides stay on the CLI operator verbs
(`taskq queues retire`, `unretire`, `retirement-status`, `retarget-overrides`).
No Admin mutation route changes retirement state.

### Jobs

`GET /admin/jobs` has Live Jobs and Archived tabs. Filters cover status,
actor, queue, error class, time range, identity key, fairness key, search, and
tags. Sorting covers created time, start time, actor, queue, status, and
attempt. Live results refresh by polling. With the live toggle on, the jobs
list also opens an SSE stream on `/admin/sse/jobs`, which brings a refresh
forward when a cancel event arrives. Polling remains the source of truth;
terminal writes and dispatch do not notify that channel. A failed live poll
(`401`, `403`, `503`, or a network failure) leaves the previous rows on screen
and raises the page's `role="alert"` stale-data notice rather than letting stale
rows read as live.

The jobs page caps its filtered count at 1,000 rows (reading one extra row to
detect overflow). At or below 1,000 matches, the header count is exact; above
1,000, the header renders `1,000+` and carries `data-total` and
`data-total-capped` on the table fragment so every swap and poll stays aligned
without a separate count request. The page's row read and count read each run in
their own `READ ONLY` transaction with a transaction-local `statement_timeout =
'2000ms'` under one 6 s aggregate deadline; a timeout answers `503` with
`Retry-After: 5`, and ordinary SQL errors stay `500`.

`GET /admin/jobs/{job_id}` shows the job, its lineage (parent, root, and direct
children links with incomplete or truncated lineage named), its recorded
decisions, its attempts, and its event log. It shows the recorded `Queue`
placement label and, when set, a separate `Queue override` field for the durable
routing target. Tracebacks are truncated at 2000 characters. An archived job loads from `jobs_archive` and `job_attempts_archive`
and shows an archived banner. Its lineage section names the archived state. Its
event and decision logs are empty because the archive move cascades those rows,
and the page says so rather than claiming none were recorded.

The job page's action forms appear only when the deployment can serve them:

| Route | Behavior |
|---|---|
| `POST /admin/jobs/{job_id}/cancel` | writes a cancel request; `404` for an unknown id, `409` for a terminal job or a workflow row, `503` without a backend |
| `POST /admin/jobs/{job_id}/retry` | re-pends a resting job; `409` while running, already queued, workflow-owned, or already redriven through its dead-letter episode; clears an elapsed `schedule_to_close` and keeps a future one |
| `POST /admin/jobs/{job_id}/snooze` | defers a pending or scheduled job by 1 to 2592000 seconds; job row, event, and audit commit together |

A snooze refusal lands back on the job page with the reason named:

| Reason | Meaning |
|---|---|
| `terminal` | the job already finished |
| `running` | an attempt is live; use the actor's `Snooze` or cancel |
| `workflow` | the workflow engine schedules this row |
| `deps_pending` | the row waits on upstream workflow results |
| `cancelling` | a cancel request is in flight |
| `deadline` | the delay would pass the job's `schedule_to_close` |
| `already_deferred_later` | the job is already scheduled at or after the requested time |
| `stale_state` | a final guard failed; reload and retry |

Workflow rows show a panel naming the run and the command that owns the
action instead of a cancel or retry form.

`GET /admin/history` lists jobs from both the live `jobs` table and
`jobs_archive` (the five terminal statuses by default, or any of the eight when
filtered). It pages 50 rows at a time in newest-first history order and shows a
summary bar with total count, per-status counts, and success rate (`succeeded`
over `succeeded`, `failed`, `crashed`, and `abandoned`, excluding `cancelled`).
Above 1,000 matching rows, the summary counts the newest 1,000 rows in the same
two-tier history order (reading one extra sentinel row to detect overflow),
renders `1,000+` with the scope label `Latest 1,000 matching jobs (history
order)`, and labels the rate card `Success rate (latest 1,000)`. At or below
1,000 matches, every count and the success rate are exact.

The history page's row read, recent-window summary, and optional error-class
facet each run in their own `READ ONLY` transaction with a transaction-local
`statement_timeout = '2000ms'` on one connection checkout under a 6 s aggregate
deadline. A statement or aggregate overrun answers `503` with `Retry-After: 5`,
and ordinary SQL errors stay `500`. A facet read that fails or is cancelled at
its own statement bound degrades to no suggestions rather than failing the page,
while an overrun of the page's aggregate deadline answers `503` like the
required reads. `GET /admin/api/history/stats` runs its exact aggregate in a
`READ ONLY` transaction with `statement_timeout = '2000ms'` inside a 2.5 s
deadline, answering `503 {"detail": "postgres_timeout"}` with `Retry-After: 5`
on timeout.

`GET /admin/jobs/count` returns `{"count": <int>, "capped": <bool>}` for the same
`tab` and filter parameters as `GET /admin/jobs`. At or below 1,000 matching
rows, `count` is exact and `capped` is `false`; above 1,000, `count` is `1000`
and `capped` is `true` (a lower bound rendered as `1,000+` on the page). The
read runs in its own `READ ONLY` transaction with `statement_timeout = '2000ms'`
inside a 2.5 s outer deadline, answering `503 {"detail": "postgres_timeout"}`
with `Retry-After: 5` on timeout and `500` on ordinary SQL errors.

### Insights

`GET /admin/insights` renders the `taskq.insights` reads: wait distribution,
fleet imbalance with verdicts, actor backlog, drain estimates,
overprovisioning, and the cron fan-out ledger. It writes no SQL of its own.
Parameters are `window` and `per_actor`. See [Insights](insights.md) for how to
read each section.

The six insights reads run sequentially on one connection checkout, each in its
own `READ ONLY` transaction with a transaction-local `statement_timeout =
'2000ms'` under a 6 s aggregate deadline (pool checkout acquisition stays
governed by `TASKQ_ADMIN_ACQUIRE_TIMEOUT`). Because these are exact aggregates,
a timeout aborts the whole page instead of returning a partial snapshot:
statement and aggregate timeouts answer `503` with `Retry-After: 5`, ordinary
SQL errors stay `500`, and failed snapshots are never cached. The body displays
when the snapshot was read and its cache TTL so a cached poll tick is visibly
dated rather than looking like a fresh read.

Insights results are memoized per app for 5 seconds with single-flight sharing
through the same per-app snapshot memo as `/admin/api/fleet`, keyed separately
per surface, `window`, and `per_actor` grouping. Only the read data is cached;
realtime mode, the mode label, and full-page versus fragment rendering are
resolved per request, and teardown or a pool rotation clears the memo.

`GET /admin/api/fleet` returns the fleet snapshot as JSON with explicit `null`
for absent metrics. The read is all-or-nothing: six reads in read-only
transactions with a 2 s statement timeout each and a 6 s aggregate deadline.
Connectivity or capacity outages answer `503`; statement timeouts answer `503`
with `Retry-After: 5`.

### Workers, leader, and actors

`GET /admin/workers` lists registered workers with heartbeat age, queues,
labels, and stall hotspots. `GET /admin/workers/{worker_id}` shows one worker.
`GET /admin/leader` shows the maintenance lease and leader state.

`GET /admin/actors` shows each actor's stored config, routed queue, running
count, and capacity. `POST /admin/actors/{actor}/deregister` removes an actor
registration, optionally forcing it or purging its queue.

### Schedules

`GET /admin/schedules` lists cron schedules with next fire time, failure count,
disabled state, and each schedule's overlap mode (`allow` or `skip`, shown as
visible `Allow` / `Skip` text in the Overlap column). The page has no editor for
definition fields (`cron_expr`, `timezone`, `dst_strategy`, `overlap`): they
change through `update_schedule`, code declarations, and convergence, not a form
on this page. Writes:

| Route | Effect |
|---|---|
| `POST /admin/schedules/{schedule_id}/enable` | re-enables and resets failure state |
| `POST /admin/schedules/{schedule_id}/disable` | disables |
| `POST /admin/schedules/{schedule_id}/skip` | skips the next fire |
| `POST /admin/schedules/{schedule_id}/run` | enqueues a run now |

Run-now always fires with the stored `actor_config` row, including its
`default_priority` and `actor_tags`: a non-NULL stored value wins over the
declaration and a NULL one falls back to it. With `actor_fire_policies`
supplied, the fire also inherits the actor's declared `singleton`, the
`max_pending` fallback, `start_to_close`, and `schedule_to_close_interval`. A
registry-less backend-enabled router logs `admin-ui-no-actor-fire-policies` at
startup.

Run-now bypasses the schedule's `overlap="skip"` check for its own immediate
fire because it is an explicit operator action, but the enqueued job carries
the schedule's `cron_schedule_id` and therefore blocks later scheduled ticks
under `overlap="skip"` while it remains pending, scheduled, or running. Once
that job reaches a terminal state, the next due tick fires normally. Run-now
never advances `next_fire_at`.

### Rate limits and reservations

`GET /admin/rate-limits` shows configured buckets and their state, including
live Redis state when Redis is available. `POST
/admin/rate-limits/{bucket_name}/reset` clears a bucket to full capacity. It is
gated by `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET`, not by
`TASKQ_ADMIN_ACTIONS_ENABLED`, and resets are logged at warning level.

`GET /admin/reservations` shows reservation buckets and current slot holders.

### Batches and workflows

`GET /admin/batches` lists batch summaries. `GET /admin/batches/{batch_id}`
shows one batch and its members. Workflow pages under `/workflows` show runs
and node states; with the workflow surface disabled they answer `404`.

`GET /admin/workflows/{run_id}` renders the run graph, node table, step trace,
holds, audit trail, and node detail panel. When a run was created by a fork,
the page shows a fork provenance banner naming the source run and linking to
both the source run and the diff view for the source run against this run. A
source run's page lists up to 50 child forks with links to each fork and to the
same source-to-fork diff view, with a notice when more exist. Provenance comes
from the root row's `metadata.wf_fork`; child forks come from
`RunReviewer.list_forks`.

When `TASKQ_ADMIN_ACTIONS_ENABLED` is true and a `workflow_app` is mounted, the
node detail panel on a succeeded whole step offers a manual JSON override and
Fork action. Submitting it with a valid CSRF token posts to
`POST /admin/api/runs/{run_id}/nodes/{node_key}/fork`, creates a forked run
through `RunReviewer.fork_run`, returns a link to the new run page, and records
an `admin_audit` row with the authenticated principal and reason. Invalid JSON,
Pydantic override validation failures, unsupported targets, non-terminal source
runs, and other typed fork refusals return structured refusal feedback and
record an audited refusal row rather than a 500. A fork form whose displayed
result is redacted or truncated (whether by display limits or persistence
truncation on a bounded collect) is never pre-filled as the editable override:
the form explains why and expects the full JSON. Each form carries a
per-render idempotency nonce, so retrying after a dropped response adopts the
already-committed fork instead of creating a duplicate (reusing a nonce with a
different request is an audited `409`). A fork phase that exceeds its bound
rolls back (a write-phase timeout) or refuses before any write (a pre-write
timeout) and answers an audited `504` with `Retry-After: 2`, naming which
bound fired; source-row lock contention keeps its own lock-busy refusal
wording. The panel's affordance appears only on succeeded whole steps of
terminal runs, a presentation choice of the Admin UI itself. The fork
engine's gate is wider: `fork_run` and `POST /runs/{run_id}/forks` accept
any terminal run (`succeeded`, `failed`, or `cancelled`) and support
recovering a failed run by overriding the failed step or re-running from it,
so recovery is not limited to what the panel advertises. Without actions
enabled the route answers `403`; without `workflow_app` it answers `501`,
and the panel does not advertise the control.

`GET /admin/workflows/{run_a}/diff/{run_b}` renders the two-axis step diff from
`RunReviewer.diff_runs` with a summary of structural and value statuses and a
per-step table capped at 200 rows with a truncation notice; the summary covers
every compared step, and when the run diff service's 2,000-step cap truncates
the comparison the summary says so and reports the exact total. The default
read never detoasts or transfers `payload` or `result` values, and error text renders
bounded like the value fields. Each displayed row links to an on-demand
inspection of that step (`?step=<step_key>`, plus `&map_index=<n>` for map
children), which renders the redacted, walk-budgeted `RunReviewer.diff_step`
views and bounded structural path operations; the link targets the step diff
section (`#step-diff`) so the browser scrolls to and focuses it, the selected
row is highlighted with a visible marker and `aria-current="true"` on its
Inspect link, and the
clear-selection link returns to the steps table (`#diff-steps`). Truncation
notices render independently for the value walk/persistence budget and the
operation limit: a notice
that inspected values were cut says differences beyond the inspected prefix
may not be shown, never that no differences exist, and when both limits fire
both notices appear. Links and query parameters
honor `base_path`, and the page uses the same strict-CSP markup as the rest of
the admin.

### Dead letters

`GET /admin/dead-letters` lists open episodes, newest first, with age, reason,
error class, and a link to the source job. `GET
/admin/dead-letters/{dead_letter_id}` explains one episode.

Redrive requires `TASKQ_ADMIN_ACTIONS_ENABLED` and
`TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE`. Discard requires only the actions flag and
a non-empty operator reason. Both run the same backend verbs as the CLI, so a
page and a command agree on what a refusal means. Workflow-owned nodes refuse
redrive with `409` and name `taskq flows retry`.

### Bulk cancel

The jobs list offers **Bulk cancel matching jobs** only when both opt-ins are
on, a backend is wired, and at least one filter can be expressed as a write
predicate.

`GET /admin/jobs/bulk-cancel` reviews the target. The write can match `queue`,
`status`, `identity_key`, and `tags`. Filters it cannot express (`actor`,
`search`, `fairness_key`, time range, `error_class`) are named as dropped, and
the page says the target is wider than the list the operator came from. A
filter set with no expressible predicate is refused with `400`.

`POST /admin/jobs/bulk-cancel` re-checks the target and cancels through
`Backend.cancel_where` with `max_affected` set to
`TASKQ_ADMIN_BULK_CANCEL_MAX`. Statuses:

| Status | When |
|---|---|
| `400` | unknown parameter, no usable filter, archived tab, or missing review digest |
| `403` | either opt-in is off, or the CSRF token is missing or wrong |
| `409` | the target exceeds the cap, or the eligible set changed after review; nothing written |
| `422` | the confirmation checkbox was not submitted |
| `503` | no backend, a pre-write checkout timed out, or the drain failed mid-run |

A completed run writes one `admin_audit` summary row when at least one job was
affected.

### Audit trail

Each operator mutation writes one row in `{schema}.admin_audit`: principal,
action, target, reason or detail, and time. The principal is the subject your
`auth_dependency` returned, or `anonymous` in a dev deployment with no auth.
Control characters are escaped and the subject is capped at 512 characters.

Schedule, actor, queue, and snooze mutations write their audit row in the same
transaction as the mutation. Cancel and retry commit through the backend first,
then write the audit row; a failure there is logged as
`admin-audit-record-failed` and counted on
`taskq.admin.audit.record_failed`. Alert on a non-zero rate: a wedged
pool or a missing migration can degrade the trail indefinitely.

Operator-action refusals on the workflow action doors (typed HITL, node
retry, run rerun, and the manual override fork) write their own audit row with
`refused` and the refusal reason; ordinary idempotent no-ops such as an
already-terminal cancel write no row. The table has no foreign key to jobs on
purpose, so pruning a job cannot erase the record of who acted on it. Nothing
prunes `admin_audit`; archive or truncate it yourself if compliance requires a
bound.

To check that the table exists, look for the `01.00.19_03:pre` ledger row, not
`01.00.19_01:pre`.

## Authentication and security

### Fail closed by default

Outside dev, `create_router()` raises `RuntimeError` when no
`auth_dependency` is supplied and `TASKQ_ADMIN_UI_REQUIRE_AUTH` is true (the
default):

```sh
TASKQ_ENVIRONMENT=production taskq ui serve
# RuntimeError: admin UI requires auth_dependency in non-dev environments
```

To run behind a reverse proxy that authenticates, set
`TASKQ_ADMIN_UI_REQUIRE_AUTH=false`. The server starts and logs
`admin-ui-no-auth`. In dev (`TASKQ_ENVIRONMENT=dev` or `development`) the error
is bypassed but the warning still logs.

### Protect every dynamic route

Pass a FastAPI dependency as `auth_dependency`:

```python no-exec - fragment, names bound by your app
from fastapi import Depends, HTTPException, Security
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

bearer = HTTPBearer()


async def require_token(
    credentials: HTTPAuthorizationCredentials = Security(bearer),
) -> str:
    if credentials.credentials != "your-secret-admin-token":
        raise HTTPException(status_code=401, detail="invalid admin token")
    return "ops-admin"


bundle = create_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_token,
    base_path="/admin",
)
```

Pass `auth_dependency` rather than wrapping `include_router(...,
dependencies=[...])`. An outer dependency also covers `/static/*`, so an
unauthenticated error page loses the stylesheet and scripts it needs.

Any FastAPI dependency works: bearer tokens, basic auth, OAuth2, or session
middleware. Return an identity, never the credential itself; the returned
subject is what the audit trail records.

### Extra authorization after authentication

Use `dependencies=` for tenant checks or role checks that should run after
authentication:

```python no-exec - fragment, names bound by your app
bundle = create_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_token,
    dependencies=[Depends(require_admin_role)],
    base_path="/admin",
)
```

The entries run on every dynamic route after authentication and before the
admin's cache dependencies. Entries must be `Depends(...)` or `Security(...)`,
or construction raises `TypeError`.

### Login handoff

An embedded mount does not own your login or home page. Tell it where they are:

```python no-exec - fragment, names bound by your app
bundle = create_router(
    pg_pool,
    schema="taskq",
    auth_dependency=require_admin,
    base_path="/admin",
    login_url="/login",
    login_next_param="next",
    home_url="/",
)
```

Pre-auth refusals behave like this:

| Request | Answer |
|---|---|
| machine route (`/api/*`, `/jobs/api/*`, `/sse/*`, `/jobs/count`) or non-HTML `Accept` | `401` JSON with `Cache-Control: no-store` |
| htmx request on a page | `401` with `HX-Redirect` to the login page |
| browser `GET` or `HEAD` | `302` to `login_url`, with the requested page in `login_next_param` |
| browser `POST` | `401` page with a sign-in button; a mutation is never replayed through a redirect |
| pre-auth `403` | access-denied page with a home link |
| post-auth `401` or `403` | the ordinary authenticated error page |

Return paths come from the ASGI scope, never from `Host`, `Referer`, or
`X-Forwarded-Host`, so the login route cannot become an open redirect.

### Reverse proxy

For a standalone process, put authentication in the proxy:

```nginx
server {
    listen 443 ssl;
    server_name admin.example.com;

    location /admin/ {
        auth_basic "TaskQ Admin";
        auth_basic_user_file /etc/nginx/.htpasswd;
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    }
}
```

Caddy:

```caddy
admin.example.com {
    basicauth {
        admin $2a$14$...hashed-password...
    }
    reverse_proxy 127.0.0.1:8080
}
```

### Framing headers

Admin HTML responses carry `Content-Security-Policy: frame-ancestors '<value>'`
and the legacy `X-Frame-Options`. Set `TASKQ_ADMIN_UI_FRAME_ANCESTORS` to
`none` (the default) or `self`. A host CSP already on the response is kept;
TaskQ appends its framing header as a second policy, and browsers apply both.

TaskQ emits no `script-src` or `style-src` policy of its own; that is yours to
set. The admin works under `script-src 'self'` without `unsafe-inline`. For
non-workflow pages, `style-src 'self'` plus `style-src-attr 'unsafe-inline'`
covers the progress bars. Workflow pages that render Mermaid also need
`style-src-elem 'self' 'unsafe-inline'`.

A combined policy for a workflow-enabled mount:

```http
Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; style-src-attr 'unsafe-inline'; style-src-elem 'self' 'unsafe-inline'
```

Omit `style-src-elem` when the workflow surface is disabled.

### Health routes

`taskq ui serve` mounts:

| Route | Response |
|---|---|
| `GET /jobs/health/live` | `{"status": "ok"}` (200) or `{"status": "unresponsive"}` (503) |
| `GET /jobs/health/ready` | readiness report including a Postgres ping (200 or 503) |
| `GET /jobs/health/metrics` | Prometheus text (200), requires `taskq-py[prometheus]` |

The readiness check is a lightweight pool ping, not the worker's full health
report. The metrics endpoint is mounted automatically when the extra is
installed, and the `taskq_*` series are populated by the shipped startup
wiring.

Set `TASKQ_HEALTH_TOKEN` to a non-empty printable ASCII secret to require
`Authorization: Bearer <token>` on all health and metrics routes:

```sh
export TASKQ_HEALTH_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
taskq ui serve
```

When the token is empty, the endpoints are unauthenticated. Outside dev the
server fails closed if the token is empty and `TASKQ_HEALTH_REQUIRE_TOKEN` is
true (the default). To allow unauthenticated health routes behind a network
policy, set `TASKQ_HEALTH_REQUIRE_TOKEN=false`.

Kubernetes health checks must send the bearer token when one is set. Many
configurations do not send auth headers by default.

## How pages refresh

Postgres polling is the source of truth on every page. The dead-letter pages,
queue detail, and `/history` do not poll at all, because polling would wipe
unsubmitted filter or capacity input.

Two things sit on top:

- The jobs page opens `/admin/sse/jobs` when the live toggle is on. That is a
  `LISTEN` on the schema's events channel, which carries only the cancel
  fast-path today. An event can bring a refresh forward; it never replaces the
  poll.
- The job detail page streams progress over
  `/admin/jobs/api/job/{job_id}/progress/stream` when Redis is configured.
  Without Redis it polls `/admin/jobs/api/job/{job_id}/state`.

The polling interval is `TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS` (2 s
default).

The mode badge reports Redis health for the progress stream:

| Badge | Meaning |
|---|---|
| real-time mode | Redis is configured and reachable |
| polling mode | no Redis configured |
| polling mode (Redis unavailable) | Redis is configured but not answering |

The server re-checks Redis every 5 seconds and caches the verdict per app. The
job detail page re-checks client-side every 30 seconds through
`GET /admin/sse/mode`.

A polling page stays fully functional. The job-detail driver seeds its
conditional-poll validator from the server-rendered status and progress sequence,
skips DOM writes when a tick changes nothing, patches only changed values, never
scrolls the viewport, and sends `If-None-Match` so an unchanged non-terminal tick
is a `304` with no body. The endpoint's ETag names both status and
`progress_seq` (`"<status>:<progress_seq>"`), so lifecycle transitions answer
`200` with the new status; terminal rows always answer `200` with the full
snapshot, including archived terminal jobs, and database outages, a pool
resolver that does not answer within the read deadline, or read timeouts answer
`503` with `Retry-After: 2`.

When a background htmx refresh fails (for example, a `503` from a read timeout
or a lost connection), htmx discards the non-`2xx` response and leaves the last
good fragment on screen. Instead of letting stale data sit silently, `chrome.js`
shows a single `role="alert"` notice above the page content naming the failure
(the HTTP status or that the server did not answer) and stating that the visible
data is from the last successful refresh. The notice is static text built with
`textContent`, does not re-announce repeated identical failures, and disappears
on the next successful swap. Direct browser navigations still receive the
branded error page, and machine routes still receive their JSON envelope.

### SSE limits

All admin SSE endpoints share one budget,
`TASKQ_ADMIN_MAX_SSE_CONNECTIONS`. When it is exhausted, new connections get
`503` with `Retry-After: 2`.

`LISTEN` streams are additionally limited to half the primary pool's
`max_size`. A host-supplied `stream_pool` moves them off the primary pool and
the whole pool becomes the budget. When a stream cannot get a `LISTEN` slot,
flow progress falls back to bounded polling.

With a `session_verifier`, every admin SSE stream re-checks the session before
its first frame and once per keepalive tick. A revoked session ends the stream.

Each admin app's nested per-job progress routes have their own budget,
`TASKQ_PROGRESS_MAX_SSE_CONNECTIONS` (50 default), and reject excess
connections with `429`. Separate apps do not consume one another's permits,
even when they share a router.

## Error behavior

The admin renders branded error pages with the following statuses:

| Status | Cause |
|---|---|
| `400` | an undeclared or invalid query parameter, filter, or form field |
| `401` / `403` | authentication or authorization failure, or a disabled action |
| `404` | unknown job, queue, run, or episode |
| `409` | a conflicting state: terminal job, workflow-owned row, bulk target changed or over cap |
| `422` | missing required confirmation or reason |
| `500` | an ordinary SQL error |
| `503` | pool checkout timeout, Postgres unavailable, statement timeout, SSE cap, or missing backend |

A pool checkout timeout carries `Retry-After: 2`. A statement or aggregate read
timeout carries `Retry-After: 5` (with `{"detail": "postgres_timeout"}` on JSON
routes, the non-retrying branded timeout page on direct browser navigation, and
the `role="alert"` stale-data notice on an htmx poll tick). Ordinary SQL errors
stay `500`. Failed snapshots cache nothing.

## Related documentation

- [Configuration and embedding](admin-ui/configuration-and-embedding.md):
  write actions, CSRF, dedicated pools, subpaths, CSP, and customization.
- [Run review, decisions, and actor lineage](run-review-and-lineage.md):
  `RunReviewer`, the runs JSON router, fork lineage, and run diff.
- [Running workflows in production](workflows/operations.md): workflow
  capacity, fork replay, and row-level audit queries.
- [CLI](cli.md): `taskq ui serve` and every command the pages mirror.
- [Observability](observability.md): the metrics and classified log events
  behind the pages.
- [Runbooks](runbooks.md): what to do when a page shows a fault.
