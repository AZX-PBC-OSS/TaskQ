# Running workflows in production

Workflows run on the same workers as your other jobs, once a worker can prove
it has the flow definitions imported. This page covers worker setup, capacity
declarations, the maintenance sweeps, build-time checks, tracing, the admin
run explorer, and what to do when a run looks stuck.

## Running workflows on workers

A workflow row is a `jobs` row, but a worker that never imported the flow
definitions cannot resolve any body. Handing it a workflow row would produce a
claim, a snooze, and another claim forever. Three mechanisms prevent that.

**A capability stamp.** At boot a worker records
`metadata.workflow_execution = true` on its workers row when its import
mounted at least one `WorkflowApp` with at least one compilable workflow. The
claim statement admits workflow rows only for such a worker. A non-capable
worker never claims one, so the row waits for a capable worker.

**A boot projection.** Every imported app's workflows are compiled at boot.
Those compiles populate the definition registry, which is what body resolution
answers from at claim time. The compiled graphs' `(actor, queue)` pairs are
projected into `actor_config` rows, so dispatch capacity, the admin's actors
page, drift checks, and `TASKQ_QUEUES_STRICT` all see the workflow cohorts. A
process that imports an app whose workflows all fail to compile refuses to
boot and names the failures.

**An execution intercept.** A claimed row carrying `metadata.flow_id` executes
through the workflow machinery: the body resolves from the registry by the
run's stamped `workflow` name, and runs through the ledger claim, finalize,
and retry ladder. The in-process driver and the worker differ only in which
process claimed the row.

A row whose stamped name resolves to nothing (definitions not imported
anywhere, or a hand-written row) parks with
`released_reason='workflow-body-unresolvable'` and is surfaced by the
stranded-jobs detector. It never spins.

### Importing definitions

Definitions enter a worker through `--actors`, the boot's only registration
mechanism. The module at `module:attr` is imported, and that import is what
mounts every `WorkflowApp` it constructs.

```python no-exec - excerpt: a definitions module whose only content is the app
from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, step


class Ingest(BaseModel):
    doc_id: str


app = WorkflowApp()


@app.actor(max_attempts=7)
async def extract(ctx: StepContext, params: Ingest) -> str:
    return params.doc_id


@app.workflow("ingest")
def ingest_flow() -> Promise[object]:
    return build(step(extract, Ingest(doc_id="d"), key="extract"))


ACTORS = {}
```

The builder returns `Promise[object]` because `extract` is an `@app.actor`
handle whose `__call__` currently returns `object`; issue `#1148` tracks
inferring the actor handle's parameters and return.

```bash
taskq worker --actors myapp.workflows:ACTORS
```

The empty `ACTORS` mapping is legal when the import mounted at least one app.
The boot counts workflow capability from the same inputs the worker uses. A
module with neither actors nor a workflow app is still refused, and the error
names both ingredients.

### Queues

Every wiring verb defaults `queue` to `"default"`. A deployment whose workers
do not consume `"default"` will strand those rows silently: the insert
succeeds, no worker's claim matches, and nothing runs.

Declare `queue=` per step when your workers do not run `"default"`. A queue no
worker consumes fails loudly at boot when `TASKQ_QUEUES_STRICT` is set
(`WorkflowQueueUnconsumedError`). Without strict mode the boot proceeds with
one aggregated `workflow-cohorts-on-unconsumed-queues` warning, because a
per-queue worker specialization can legitimately import a shared app module
while a sibling worker consumes the foreign queues.

An app may also declare the contract in code with
`WorkflowApp(queues_strict=True)`. The two settings combine: either one makes
the boot refuse, and the environment variable can only add strictness.

### One actor, one queue

`actor_config` is keyed by actor name, so an actor belongs to exactly one
queue. Heterogeneous placement inside one flow therefore uses distinct actor
names per queue: a GPU step is a `wf-gpu` actor on the `gpu` queue. Declaring
one actor name over two queues is a cohort conflict, refused at boot with the
fix named.

### Orchestration-only drives

`drive(flow_id, execute=False)` runs only the sweep passes in this process and
executes nothing; the fleet's workers do the work. The default
`execute=True` is the in-process dev loop. Behavior that lives at claim time,
including rate limits, queue caps, and fairness, only happens on the fleet
path.

## Capacity declarations

`step()` and `@app.actor()` accept the same capacity terms as the plain actor
surface.

| Term | What it declares |
| --- | --- |
| `max_concurrent` | The per-round admission limit for the actor. It is a damper, not a hard fleet-wide cap: concurrent dispatchers can exceed it by up to `(producers - 1) * max_concurrent` in one round. A run's root row does not count toward it for cohorts written by the workflow runner. |
| `reservations` | Strict slots from `taskq.ratelimit.reservation.ConcurrencyReservation`, enforced through leased `reservation_slots` rows. Declare one when the bound must hold. |
| `result_ttl` | The in-database TTL for the node's stored result, in seconds. |
| `capacity_owner` | `"operator"` (the default) seeds the stored capacity once and leaves it to the operator. `"code"` rewrites `result_ttl` and an explicitly declared `max_concurrent` from the literal on every boot. |
| `priority` | The row's claim order. Per-call `priority=` beats the step's declaration, which beats the actor's, which beats the column default of `0`. |
| `start_to_close` | A per-attempt deadline, stored in `jobs.start_to_close`. The step's declaration beats the actor's, which beats the worker's `default_start_to_close`. A deadline expiry burns the attempt and re-pends on the ladder; it is never a snooze. |

`max_pending` is deliberately absent. The engine's fork and emit inserts bypass
the enqueue path, and the claim side cannot bound a backlog without wedging it,
so no enforcement point exists that would not strand rows. Bound a workflow
with `max_concurrent` or `reservations` instead.

Two steps of one actor that declare different `max_concurrent`,
`reservations`, `result_ttl`, or `capacity_owner` values are refused
(`WorkflowActorCapacityConflictError`): capacity belongs to the actor. Declare
different priorities or deadlines freely; those live on the row.

Keyed rate limits and reservations (`KeyedRateLimitRef`,
`KeyedReservationRef`) resolve per child on a fan-out, so two tenants' runs
carry distinct buckets. A keyed reservation on a map or route source inherits
the source row's names (one bucket per run), and a keyed reservation on a
route branch is refused.

## Maintenance sweeps

The leader's maintenance loop runs the workflow repair jobs, gated on the
backend supporting the workflow sweep surface. They run every
`TASKQ_SWEEP_INTERVAL` (default 30 seconds).

| Sweep | What it repairs |
| --- | --- |
| `wf_join_rederive` | Re-derives join counters from the edge ledger and fires joins that are ready. Repairs a crash between a node's result write and its counter decrement. |
| `wf_signal_sweep` | Expires overdue human holds and resolves due timers. |
| `wf_child_join_wake` | Wakes a parent whose child flow reached a terminal state. |
| `wf_outbox_drain` | Materialises consumer jobs for fired joins and terminal effects. |
| `wf_hold_stamp_reconcile` | Clears a node's hold stamp when its hold is no longer `held`, and re-pends the row. |
| `wf_loop_budget` | Enforces loop deadlines, including a loop whose driver died. |
| `wf_phantom_reap` | Fences running ledger rows on terminal flows. |
| `wf_cancelled_claims` | Settles a cancelled node whose worker died mid-cancel. |
| `wf_run_reservation_reclaim` | Frees a run's seats when its root is terminal or gone and its graph has drained. |
| `wf_nodeless_root_reap` | Reaps a root row with no nodes as failed. |
| `wf_terminal_hook_settle` | Finalises a run-level terminal hook that no other path finalised. |
| `wf_progress_ring_prune` | Trims the per-node progress ring. |
| `wf_emit_intent_drain`, `wf_emit_marker_sweep` | Promote parked streaming sources and reconcile emit markers. |

A sweep that keeps failing logs `sweep-wf-*-failed` with the kind named, so
alert on those events rather than on a silent gap.

### Retention of workflow tables

Seven retention settings cover the workflow tables. All of the flow-history ones
default to `timedelta(0)`, which means off, so an upgrade never deletes
history you did not ask it to delete. Negative values are refused at settings
load.

| Setting | Rows it removes |
| --- | --- |
| `TASKQ_WORKFLOW_OUTBOX_RETENTION_PERIOD` (default 24 h) | Delivered `wf_outbox` rows. |
| `TASKQ_WORKFLOW_STEP_CACHE_SWEEP_PERIOD` (default 1 h) | Expired `wf_step_cache` rows. |
| `TASKQ_WORKFLOW_EDGE_RETENTION_PERIOD` (off) | `wf_edge` rows, deleted once their flow is terminal and aged out. |
| `TASKQ_WORKFLOW_JOIN_FIRE_RETENTION_PERIOD` (off) | Spent `wf_join_fire` rows. |
| `TASKQ_WORKFLOW_STEP_LEDGER_RETENTION_PERIOD` (off) | `wf_step_ledger` attempt rows. |
| `TASKQ_WORKFLOW_SIGNALS_RETENTION_PERIOD` (off) | `wf_signals` holds and their resolutions. |
| `TASKQ_WORKFLOW_NODE_PROGRESS_RETENTION_PERIOD` (off) | `wf_node_progress` rows. |

The age clock is the flow root's `finished_at`, and the selection starts from
the root, so a live flow's rows are never touched and a flow terminalised
inside the period waits it out. Terminal rows whose `finished_at` never landed
are skipped and reported with the rate-limited
`wf-retention-null-finished-at` warning; fix or backfill the stamp rather than
deleting history with no honest age.

The pruner is also kept out of a live run's way in two other respects. A map
child's result is held while a join still counts it, and a finished run's root
is held while any child or outbox delivery is outstanding. A child without a
root would be unresolvable, so that guard also prevents orphaning work.

A deployment without a worker leader (a direct-only process) runs none of
these sweeps. Terminal status alone invokes no cleanup there, so plan a
maintenance process if you rely on the workflow tables staying small.

## Validate before you deploy

Call `compiled.validate()` in your test suite for every workflow app. It
returns a tuple of diagnostics, and an empty tuple is the only clean result:

```python no-exec - excerpt: a fast test over every declared workflow
for name in app.workflow_names():
    compiled = app.get(name)
    diagnostics = compiled.validate()
    assert diagnostics == (), (name, diagnostics)
```

Errors raise from `validate()`; warnings only appear in the tuple, so assert
the tuple when you want the zero-warning budget. The rule list lives in
[Typing and build-time validation](building-flows.md#typing-and-build-time-validation).

Set `TASKQ_QUEUES` to every queue your deployment consumes. Without it,
`W2-unknown-queue` warns on each placement it cannot verify.

## OpenTelemetry spans

Workflow rows do not pass through the plain consumer path, so the workflows
package emits its own spans using the same instrumentation and the same
privacy rules.

| Span | Kind | Created |
| --- | --- | --- |
| `run {workflow}` | INTERNAL, root | One per `run()` call, at the run's first claim, ended when the drive stops. It is linked to the ambient trace, not parented to it, so a caller's span is not held open. |
| `step {step_key}` | INTERNAL | One per node attempt. In-process it is a child of the run span. On a fleet worker it is a root for that process, correlated by the `taskq.flow_id` attribute. |

Attributes:

| Span | Attribute | Value |
| --- | --- | --- |
| run | `taskq.workflow` | The registered workflow name. |
| run | `taskq.flow_id` | The run's root row id. |
| run | `taskq.queue` | The root row's queue. |
| run | `taskq.run_key` | Present only when the caller declared a key. The value is caller-controlled and not redacted, so do not put secrets in keys. |
| run | `taskq.priority` | Present only when the caller declared a priority. |
| run | `taskq.outcome` | `terminal`, `held`, or `max_ticks`. |
| step | `taskq.flow_id`, `taskq.workflow`, `taskq.step` | The run link, the workflow name, the step key. |
| step | `taskq.attempt` | The attempt ordinal. |
| step | `taskq.queue` | The node's queue, when its declaration carries one. |
| step | `taskq.map_index` | The map item's index, when the row has one. |
| step | `taskq.outcome` | `succeeded`, `skipped`, `loop`, `held`, `deferred`, `fenced`, `laddered`, `cancelled`, or `crashed`. |

Status follows the plain consumer convention: OK for the succeeded class,
ERROR for the failed class, unset for the mid-states. Lifecycle events reuse
the standard grammar. Fan-out facts are span events, not extra spans:
`wf.forked`, `wf.join_fired`, `wf.held`, `wf.deferred`, and `wf.laddered`,
beside the scrubbed `exception` event.

A failing step's error passes the observability scrubber once, so database
detail rows, credentials in URIs and headers, tokens, and signed URLs never
reach the exporter.

With `TASKQ_OTEL_ENABLED=false` no span is created and no attribute document is
built, so a run under tracing and a run without it write the same rows. Workflow metrics are the leader's fleet gauge `taskq.wf_progress_nodes_total` plus
the fork lifecycle duration and timeout instruments documented in
[Observability](../observability.md); per-node truth lives in the rows.

## The admin run explorer

The admin UI's Workflows tab lists recent runs, newest first, capped at 200,
and its run page lives at `/admin/workflows/{run_id}`.

Setup notes:

- Mount the admin router with its auth posture configured: `TASKQ_ENVIRONMENT=dev`
  locally, or an `auth_dependency`. The mount refuses an unauthenticated
  configuration.
- The run page's Resolve, Deliver, Cancel, and manual override Fork actions
  need `TASKQ_ADMIN_ACTIONS_ENABLED=true`. Without it they return 403.
- The Resolve, Deliver, and manual override Fork actions return 501 when the
  admin process has no `WorkflowApp` mounted: resolving and delivering validate
  through the definitions, and the fork validates the JSON override against
  the compiled step's declared result type. Cancel, abandon, retry, and rerun
  act on the engine rows without a `WorkflowApp`. The node panel hides the
  fork control when either prerequisite is missing.
- An embedded host replaces `/admin` with its configured `base_path`. The
  bundle's links and form actions follow that prefix.

What the page shows:

- **The graph.** Rendered from the run's rows, so the admin never imports your
  module. A map collapses to one node with a `done/total` counter, so a
  10,000-item map still renders one node. Colors: green succeeded, blue
  running, red failed, amber held.
- **The node panel.** Open it by clicking a node row or activating the
  node key button. Status, attempts, retry kind, trace id, the captured error
  (display-capped, with the dropped count named), one upstream hop, the
  attempt ledger, routing/skip/exit metadata and blocking reason, resolved
  upstream parent inputs keyed by parent step (with omitted reasons when a
  parent did not succeed, expired, or exceeded the display budget), and the
  node's recorded actor and engine decisions. Each node row also links to that
  job's detail page.
- **The step trace.** A chronological list of step lifecycle and decision
  events from `RunReviewer.get_trace`, showing origin, outcome, reason, and
  bounded decision data.
- **The deferral line.** For a node sitting on a `Snooze` or `RetryAfter`: the
  signal, the next fire time, and the snooze count.
- **A deferral badge in the runs list.** A run with a node sitting on a live
  deferral shows the count and earliest next fire without opening the run.
- **Holds and decisions.** The waiting gate, node, epoch, deadline, reason,
  tool, args, declared payload schema, and a prefilled example. The Resolve
  form posts through the typed path; a wrong payload returns the pydantic
  error inline and the hold survives.
- **The audit trail.** Every operator action, including refused ones, is a row
  with the principal, the action, and the reason. Reads are not audited.
- **Fork provenance and child forks.** A run created by a fork shows a banner
  naming the source run, links to the source run and its diff, and the
  overridden/from/input-replaced summary from `metadata.wf_fork`. A source run
  lists up to 50 child forks with links to each fork and its diff.
- **Manual override and Fork.** On a succeeded whole step, the node panel
  offers a manual JSON override and Fork action when actions are enabled and a
  `WorkflowApp` is mounted. The form posts through the CSRF-protected
  `POST /admin/api/runs/{run_id}/nodes/{node_key}/fork` route, delegates to
  `RunReviewer.fork_run`, records an `admin_audit` row for both applied forks
  and audited refusals, and links to the new run.
- **The run diff page.** `/admin/workflows/{run_a}/diff/{run_b}` renders the
  two-axis `RunReviewer.diff_runs` summary and per-step table (up to 200 rows,
  with the summary covering every compared step; when the run diff service's
  2,000-step cap truncates the comparison, the summary says so and reports the
  exact total), and `?step=<step_key>` (plus `&map_index=<n>` for map
  children) renders the redacted, walk-budgeted `RunReviewer.diff_step` views
  and bounded structural operations. The Inspect link targets the step diff
  section (`#step-diff`) so the browser scrolls to and focuses it, the
  selected row is highlighted with a visible marker, and the clear-selection
  link returns to the steps table (`#diff-steps`).
- **The live stream.** `/admin/api/runs/{id}/stream` sends revisioned full
  snapshots over SSE. `Last-Event-ID` resumes the cursor, so a reconnect never
  loses state. A revoked admin session ends the stream at the next poll. An
  unknown run id is a 404 at subscribe.
- **Without JavaScript.** The page is the server-rendered snapshot from page
  load, and it says so where the live badge would be.

## Forking a run and comparing runs

A completed run (`succeeded`, `failed`, or `cancelled`) can be forked into a
new immutable run whose upstream nodes are seeded from the source and whose
downstream closure runs again. `FlowRunner.fork_run` uses the runner's
compiled workflow; `RunReviewer.fork_run` resolves the source run's workflow
through the mounted `WorkflowApp`. The standalone runs router exposes the same
service when `allow_forks=True` and `workflow_app` is mounted, and the Admin
run page exposes an audited, CSRF-protected override fork on succeeded steps
when `TASKQ_ADMIN_ACTIONS_ENABLED=true` and a `WorkflowApp` is mounted.

Operational properties:

- The source run is never modified. Fork creation locks its root row `FOR
  SHARE`, re-checks terminal status and the validated source fingerprint inside
  one write transaction, and materializes every seeded, pending, edge, child,
  and join row atomically.
- Replay is best-effort: copied and overridden nodes keep their recorded
  results, and downstream nodes run normally. TaskQ does not sandbox clocks,
  network calls, or external side effects.
- Seeded nodes (copied and overridden) are `succeeded` with `attempt = 0`, no
  `started_at`, zero `wf_step_ledger`, `job_attempts`, and `wf_join_fire` rows,
  and provenance under `metadata.wf_fork_seed`. Downstream pending rows run
  with `metadata.wf_bypass_cache = true` by default so a warm
  `wf_step_cache` entry does not hide a replay; pass `bypass_cache=False` to
  allow a cache hit.
- Forking a `map_source` or `route()` source spawns its children and derived
  join in the same transaction; an empty item list materializes a born-zero
  join. Direct `<source>.join` overrides seed the join result as a static row
  and wire its consumers. Per-item `map_index` and `iteration` targets,
  streaming chains, and `<source>.join` in `from_steps` are refused with typed
  errors. See [Run review, decisions, and actor lineage](../run-review-and-lineage.md)
  for the full topology scope and error table.
- The new root carries `metadata.wf_fork` with the source run id, overridden
  and `from_steps` lists, input-replacement flag, canonical request hash,
  principal, and reason. A supplied principal writes one `admin_audit` row
  (`workflow.fork`); the fork also records a best-effort `run.forked` decision
  event on the new root.
- HTTP fork idempotency is principal-scoped: `POST /runs/{run_id}/forks`
  requires an `Idempotency-Key` header, hashes it with the source run and
  authenticated principal into the persisted run key, returns `201` with a
  `Location` header on creation and `200` on an identical retry, and answers
  `409` Problem Details when the key is reused with a different canonical
  request. The fork POST body is read only after the auth, fork, and
  authorization gates, inside `max_fork_body_bytes` (default 1 MiB;
  `415`/`400`/`413` refusals otherwise). A fork phase that exceeds its
  statement timeout, its bounded lock wait (`lock_timeout`, PostgreSQL
  `55P03`), or its outer deadline refuses before any write (preflight) or rolls
  back (write, unless the timeout occurred while awaiting `COMMIT`, where the
  response notes that the fork may have committed) and answers `504` with
  `Retry-After: 2`. Authorization checks `fork` on the source,
  `diff` on both runs for the metadata diff, and both `diff` and `read_io` on
  both runs for the step diff; denied requests fail closed with `403`.
- Compare two runs with `RunReviewer.diff_runs`, `RunReviewer.diff_step`,
  `GET /runs/{run_a}/diff/{run_b}`,
  `GET /runs/{run_a}/diff/{run_b}/steps/{step_key}`, or
  `GET /admin/workflows/{run_a}/diff/{run_b}`. The default diff reads step
  metadata and result hashes without detoasting or transferring `payload` or
  `result` values; deep
  step diff always loads redacted, walk-budgeted presentation views.

See [Run review, decisions, and actor lineage](../run-review-and-lineage.md) for
the Python and HTTP reference, [Web API reference](../../api-reference/web.md)
for the runs router contract, [Admin UI](../admin-ui.md) for the browser
surfaces, and [Observability](../observability.md) for the `run.forked`
decision event and classified `runs-*` log events.

## Auditing a run from the rows

Every workflow fact is a row in your schema, so the CLI and the explorer are
conveniences, not the source. Start with:

```bash
taskq flows status <run_id>
```

The output names each node's state, every blocked row's reason, and the remedy.

Then use these tables:

| Table | One row per | Useful columns |
| --- | --- | --- |
| `jobs` | The run root (`step_key='__flow__'`), each node, each map child | `step_key`, `deps_pending`, `map_index`, `parent_id`, `code_version`, `metadata` (`flow_id`, `workflow`, `blocking_reason`, `failed_parent`, `wf_cache_hit`, `wf_fork`, `wf_fork_seed`, `wf_bypass_cache`), plus the usual status, attempt, lease, and error columns |
| `wf_edge` | A dependency edge | `child_id`, `parent_id`, `failure_policy`; the join counter's only truth |
| `wf_join_fire` | A fired join, unique per join node | Proves a join fired at most once |
| `wf_outbox` | A pending consumer delivery | `delivered` false means the drain still owes rows |
| `wf_step_ledger` | One attempt of one step | `flow_id`, `step_key`, `map_index`, `attempt`, `claim_epoch`, `status`, `result`, `error_class`, `error_message`, `capture` |
| `wf_signals` | One hold or delivery | `workflow_id`, `node_key`, `signal_name`, `hold_epoch`, `status`, `expires_at`, `payload_schema` |
| `wf_node_progress`, `wf_node_stream` | Progress state and stream rows | The progress read faces |
| `wf_step_cache` | One cached result | `content_address`, `run_id`, `result`, `expires_at` |

The vocabularies the surfaces use:

- A run id is one id everywhere. The Python argument is `flow_id=`, `run=`
  works in `HitlClient.list`, the CLI spells it `run_id`, and the admin URL
  uses `{run_id}`. All of them are the root `jobs` row.
- "Hold" is the user-facing word for a node waiting on a person, a deadline,
  or a typed signal. The tables call it `wf_signals`.
- A node row's `status` uses the plain job vocabulary: `pending`, `scheduled`,
  `running`, `succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`. Two
  pending variants matter: join-wait (`pending` with `deps_pending > 0`) and
  held (`pending` with an unresolved `wf_signals` row). `crashed` and
  `abandoned` are terminals that count as failures.
- The run's status is derived from its node rows: `running` while any node is
  live or a cancel is in flight, then `failed` for an unabsorbed failure,
  `blocked` for a hold or join-wait or blocked row, then `complete`, then
  `cancelled`, then `pending`. The root row's own status is a cache of that
  derivation.
- `metadata.blocking_reason` explains a pending row: `join` (healthy
  join-wait), `failed_parent` (a parent failed for good, with
  `metadata.failed_parent` and `metadata.failed_step` beside it),
  `orphan_parent` (a join with no edges), `flow_dead` (the flow ended and the
  join can never fire), or `body_unavailable` (a fired join whose workflow
  definition is absent from the healing worker's registry).

### The queries

Attempt history for one run:

```sql
SELECT step_key, attempt, status, error_class, created_at
FROM taskq.wf_step_ledger
WHERE flow_id = '<run_id>'
ORDER BY created_at;
```

A substep row's `step_key` starts with its node job's id (`<job id>/<name>`,
or `<job id>.iter<n>/<name>` in a loop), so join `jobs` when you need the node
key. A substep row is the latest outcome for its attempt, not an immutable
per-call record: a re-call after a caught failure clears the old error on the
same row and logs `workflow-substep-failure-retired`.

The graph's edges:

```sql
SELECT child.step_key, child.map_index, parent.step_key AS via
FROM taskq.wf_edge e
JOIN taskq.jobs child ON child.id = e.child_id
JOIN taskq.jobs parent ON parent.id = e.parent_id
WHERE e.flow_id = '<run_id>';
```

State changes, including lease reclaims with the dead worker's id:

```bash
taskq job events <job_id>
```

A node whose row has `metadata.wf_cache_hit` never executed. The receipt names
the producing run and the address, and the result is in `wf_step_cache`:

```sql
SELECT content_address, run_id, created_at
FROM taskq.wf_step_cache
WHERE content_address = '<address>';
```

To remove a bad cached result, evict its address with
`taskq wf cache evict --address-prefix <prefix> --yes` or delete the row. The
next run re-executes and refills it.

A forked run's root carries `metadata.wf_fork` with `forked_from_run_id`,
`overridden_steps`, `from_steps`, `input_replaced`, and `request_hash`. Seeded
fork nodes carry `metadata.wf_fork_seed` (`mode` is `copied` or `overridden`)
and no `wf_step_ledger` or `job_attempts` rows; fresh downstream rows carry
`metadata.wf_bypass_cache = true` when the fork was created with cache bypass.

## Troubleshooting

Work through these in order.

1. **What is the run's state?** `taskq flows status <run_id>` derives it from
   the node rows and names each stuck node's reason and remedy.
2. **Is it waiting on a person?** `taskq flows holds <run_id>` lists pending
   holds with deadlines. A hold with no deadline is the `W1` warning's
   subject; reply with `taskq flows resolve <hold_id> '<json>' --app
   myapp.workflows:app`.
3. **Did a node fail?** The status names it and shows its claim attempts
   against `max_attempts`. Reopen it with `taskq flows retry <run_id> <node>`;
   the spent attempts stay recorded and the blocked downstream nodes re-open.
4. **Is a join stuck?** A join blocked `failed_parent` re-opens when the failed
   parent's retry lands. A parent that ended `crashed` or `abandoned` cannot be
   re-armed, so re-run instead. A join over a cancelled parent is terminalised
   as `cancelled` with `error_class='CancelledByCancelledParent'`, so it never
   waits forever.
5. **Is this a fork or replay?** Check the run root's `metadata.wf_fork` for
   lineage and the run's `run.forked` decision. Seeded fork nodes are
   `succeeded` with `attempt = 0` and no ledger rows, so zero attempts there
   is expected rather than a failed claim; downstream nodes marked
   `metadata.wf_bypass_cache = true` intentionally ignore warm cache entries.
6. **Is it slow or is its holder dead?** A running row older than a minute
   prints its age and lease state. `taskq job show <job_id>` shows
   `locked_by_worker`, `last_heartbeat_at`, and `lock_expires_at`. A fresh
   lease means work in progress. A lapsed lease means a dead holder; the
   reclaim sweep re-pends it within `TASKQ_SWEEP_INTERVAL`, but only while a
   leader is running. If the whole fleet died, start a worker first. Confirm
   the death with `taskq job events <job_id>`, which carries a `state_change`
   row with `reason: lock_expired` and the dead worker's id.
7. **Still stuck?** Open the admin run page. It renders the same derivation,
   the attempt ledger, and the audit trail. If the CLI and the page disagree,
   the rows are right.

A node waiting on a timer or a human is not running: `taskq flows holds
<run_id>` names its deadline. A body hanging inside its own code is a `running`
row with a fresh lease, which is slow rather than stuck.
