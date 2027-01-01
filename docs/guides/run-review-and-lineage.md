# Run review, decisions, and actor lineage

TaskQ keeps the facts of a workflow run and an actor fan-out in ordinary rows:
run roots, node jobs, dependency edges, step ledger rows, hold signals, and
`job_events`. This guide covers the read surfaces over those rows:

- `RunReviewer` for workflow run summaries, steps, chronological traces,
  decisions, run inputs, and resolved step I/O.
- `RunReviewer.list_forks` for a run's child-fork lineage, and
  `RunReviewer.diff_runs` / `RunReviewer.diff_step` for two-axis run
  comparisons and redacted deep step diffs.
- `JobContext.record_decision` and `StepContext.record_decision` for durable
  structured decisions from actors and workflow steps.
- `JobInspector` and the `JobsClient` delegates for actor lineage trees, direct
  children, and job decision history.
- `taskq.web.runs.create_router` for a standalone, fail-closed JSON HTTP router
  over `RunReviewer` and `JobInspector`.
- The Admin UI pages that consume the same services.
- `FlowRunner.fork_run` and `RunReviewer.fork_run` for creating immutable,
  lineage-linked forked runs.

Read methods return trusted data or presentation views. The only writes are
explicit fork verbs such as `RunReviewer.fork_run` and `FlowRunner.fork_run`,
the opt-in standalone fork route, and the audited Admin fork action. They
create a new forked run in one atomic transaction and never mutate the source
run's rows. Read responses from the HTTP router and Admin UI use presentation
views, so redaction and display bounds happen before a response leaves the
process.

## Recording decisions

Actors and workflow steps record a decision with the same signature and
semantics:

```python no-exec - needs an actor or step context from a running job
receipt = await ctx.record_decision(
    "route.choose",
    "primary",
    reason="the primary source was eligible",
    alternatives=["primary", "fallback"],
    data={"region": "eu-west", "attempt": 1},
    correlation_key="batch-42",
)
```

`JobContext.record_decision` and `StepContext.record_decision` accept:

| Argument | Contract |
|---|---|
| `name` | Required. 1 to 128 characters matching `^[A-Za-z][A-Za-z0-9_.:-]{0,127}$`. |
| `outcome` | Required. Non-empty string up to 128 characters with no NUL bytes, redacted and bounded to 128 characters after redaction. |
| `reason` | Optional string, redacted and truncated to 1,024 characters. |
| `alternatives` | Optional sequence of up to 32 non-empty strings, each at most 128 characters. |
| `data` | Optional mapping or Pydantic model, JSON-encoded and redacted, capped at 8 KiB. An over-cap value carries the explicit `__truncated__` marker. |
| `correlation_key` | Optional string, redacted and capped at 128 characters. Metadata only, not a deduplication key. |

Invalid arguments raise `ValueError` or `TypeError` when the call is awaited,
before any write is attempted. The call returns a `DecisionReceipt`:

| Field | Meaning |
|---|---|
| `persisted` | `True` only when the decision row landed. |
| `event_id` | The appended `job_events` row id when persisted. |
| `dropped_reason` | `attempt_limit_exceeded` or `no_sink` when not persisted. |
| `error_class` | The sink exception class when persistence failed. |

Each actor attempt can persist at most 64 decisions. The 65th and later calls
return `DecisionReceipt(persisted=False, dropped_reason="attempt_limit_exceeded")`
and emit one warning for the attempt. Engine decisions do not consume that cap.
Decision persistence is best effort: a database or sink failure never fails the
actor or step. It logs a classified warning, counts
`taskq.decision.persist_failures`, and returns an error receipt.

`StepContext.record_decision` also stamps the workflow coordinates (`step_key`,
`map_index`, `attempt`, `claim_epoch`, and `iteration` inside a loop body) and
applies the workflow's `redact=` hook after TaskQ's built-in redaction chain.
`JobContext.record_decision` records `origin="actor"`; workflow engine
transitions record `origin="engine"`.

### Reading decisions from the event feed

Decisions land in `job_events` with `kind="decision"` and a versioned JSONB
envelope. They are readable through the normal lifecycle event feed:

```python no-exec - needs a live open TaskQ client
from taskq import DecisionRecord
from taskq.events import EVENT_KIND_DECISION

async for event in tq.watch_events(
    after_id=0,
    kinds=[EVENT_KIND_DECISION],
    poll_interval=0.1,
):
    record = DecisionRecord.from_event(event)
    print(record.origin, record.step_key, record.name, record.outcome)
```

A `DecisionRecord` carries `job_id`, `event_id`, `occurred_at`, `origin`,
`name`, `outcome`, `reason`, `alternatives`, `correlation_key`, `data`,
`step_key`, `map_index`, `attempt`, `claim_epoch`, and `iteration`.

The workflow engine records two durability classes of metadata on `jobs.metadata`
that survive event retention:

- **Transition-atomic metadata** written inside the transition's own transaction:
  `wf_route`, `wf_skip`, `wf_exit`, `wf_loop_outcome`, `wf_result_hash`, and the
  fork's `wf_fork`, `wf_fork_seed`, and `wf_bypass_cache`.
- **Best-effort post-commit receipts** written after finalize so a receipt write
  failure never fails a committed step: `wf_cache_hit` (logs
  `step-cache-receipt-lost` if lost) and `wf_collect_truncated` (logs
  `collect-truncation-receipt-lost` if lost).

Engine decision events in `job_events` are emitted best-effort after commit for
structural transitions (`route.selected`, `route.rejected`, `exit.selected`,
`step.skipped`, `loop.completed`, `cache.hit`, and `run.forked`), not for
per-item fan-out churn; check `taskq.decision.persist_failures` for sink errors and use the
transition-atomic `jobs.metadata` fields as the authoritative record of
committed transitions.

## Reviewing workflow runs with `RunReviewer`

`RunReviewer` is the public inspection service for workflow runs. It reads
summaries, traces, and decisions without selecting `payload` or `result`, so
those queries avoid large TOAST reads. Full step I/O loads on demand through
two-tier parent hydration.

```python no-exec - needs a live PostgreSQL pool and migrated schema
from taskq.workflows import RunReviewer, StepTarget

reviewer = RunReviewer(pool, schema, workflow_app=workflow_app)
run = await reviewer.get_run(run_id)
steps = await reviewer.list_steps(run_id)
trace = await reviewer.get_trace(run_id)
decisions = await reviewer.list_decisions(run_id, target=StepTarget.parse("combine"))
```

Constructor parameters:

| Parameter | Purpose |
|---|---|
| `pool` | PostgreSQL connection pool used for bounded checkouts and the fork creation transaction. |
| `schema` | Migrated schema name. |
| `workflow_app` | Optional `WorkflowApp` whose declared `redact=` hooks apply to presentation views. |
| `acquire_timeout` | Bound on each pool checkout wait, in seconds. |

Methods:

| Method | Returns |
|---|---|
| `list_runs(*, workflow=None, status=None, forked_from_run_id=None, cursor=None, limit=50)` | `Page[RunSummary]` in creation order, newest first (`status=` matches `root_status`; `forked_from_run_id=` filters child forks and combines with `workflow`). |
| `get_run(run_id)` | `RunReview | None` with root and derived status, timestamps, bounded family links, step counts, and bounded hold summaries (active `held` rows precede historical holds). |
| `run_exists(run_id)` | Whether the id names a workflow root. |
| `list_steps(run_id, *, cursor=None, limit=200)` | `Page[StepSummary]` with status, timing, attempts, error class, blocking reason, routing/skip/exit/loop metadata, cache hit, result hash, and result size. |
| `get_trace(run_id, *, cursor=None, limit=200)` | `TracePage` (a `Page[TraceEvent]` subclass) in chronological order, combining step lifecycle events and decisions plus `decisions_possibly_pruned`. |
| `get_run_input(run_id)` | Trusted raw Python input. |
| `get_run_input_view(run_id, *, budget=WalkBudget())` | Redacted, walk-budgeted `BoundedValueView`. |
| `get_step_io(run_id, target, *, include_upstream=True, max_parents=None, max_total_bytes=64 * 1024 * 1024)` | Trusted raw `ResolvedStepIO | None`. |
| `get_step_io_view(run_id, target, *, include_upstream=True, max_parents=50, max_parent_bytes=512 * 1024, max_total_bytes=None, budget=WalkBudget())` | Always-redacted, walk-budgeted `StepIOView | None`. |
| `iter_step_inputs(run_id, target, *, batch_size=16)` | Async iterator of raw `ResolvedInput` values streamed in bounded batches. |
| `list_decisions(run_id, *, target=None, cursor=None, limit=100)` | `DecisionPage` plus `decisions_possibly_pruned`. |
| `fork_run(source_run_id, *, overrides=None, from_steps=(), input=UNSET, key=None, run_key=None, priority=None, max_active_runs=None, bypass_cache=True, principal=None, reason=None, write_timeout=None)` | `ForkRunResult` for a new or idempotently adopted forked run; resolves the source workflow through `workflow_app`. |
| `list_forks(run_id, *, cursor=None, limit=50)` | `Page[ForkLink]` of the run's child forks in creation order (newest first), projected without payload or result reads. |
| `diff_runs(run_a, run_b, *, value_targets=(), max_value_bytes=8 * 1024 * 1024, max_steps=2000)` | `RunDiff` classifying each compared step on the structural and value axes; `total_steps` is the exact compared-step total and `truncated` is true when `steps` holds only the first `max_steps` of them. `value_targets` resolves legacy or hash-mismatched values through one batched in-PostgreSQL comparison bounded by `max_value_bytes`. |
| `diff_step(run_a, run_b, target, *, budget=WalkBudget(), max_diff_ops=256, max_total_bytes=2 * 1024 * 1024)` | `StepDiffView` with both sides' redacted, walk-budgeted views, a bounded structural path diff, and `truncated` true when the operation limit or the value walk budget cut the inspection. `max_total_bytes` bounds aggregate upstream hydration per side; omitted parents appear with `omitted_reason="budget_exceeded"`. |
| `cursor_for_run(summary)` | Opaque cursor anchored on one run summary. |
| `cursor_for_fork(link)` | Opaque cursor anchored on one fork link. |

Paged methods use forward-only live keyset pagination. A row committed behind
an emitted cursor is outside that continuation and appears on a fresh traversal
from `cursor=None`, not on a later page of the old traversal.

`get_run` derives status and per-status step counts in PostgreSQL, so it does
not stream the full node set into Python. Hold summaries and child flow links
are each bounded at 100 rows. `RunReview.holds_truncated` and
`RunReview.child_flow_ids_truncated` report when those projections were
capped. The derived status reads the canonical in-row hold fence on every node
(`metadata ? 'hold'`), so a truncated hold summary never changes the verdict.

### Forking a workflow run

`FlowRunner.fork_run` and `RunReviewer.fork_run` create a new run that copies
and overrides a source run's node rows without touching the source run. The
source must be terminal (`succeeded`, `failed`, or `cancelled`). Forking is
best-effort replay: TaskQ copies recorded results and runs new downstream work
but does not sandbox clocks, network calls, or external side effects.

```python no-exec - needs a terminal run id, a live PostgreSQL pool, and a compiled workflow or workflow_app
from taskq.actor_config import UNSET
from taskq.workflows import ForkRunResult, StepTarget

result: ForkRunResult = await runner.fork_run(
    source_run_id,
    overrides={StepTarget.parse("score"): {"n": 42}},
    from_steps=(),
    input=UNSET,
    run_key="retry-score",
    priority=5,
    bypass_cache=True,
    principal=principal,
    reason="corrected upstream score",
)
```

The call accepts at least one of `overrides`, `from_steps`, or a replaced
`input`:

| Argument | Contract |
|---|---|
| `overrides` | Mapping from `StepTargetLike` (`str`, `(step_key, map_index)`, or `StepTarget`) or a sequence of `StepOverride(target, value)`. Values are validated before any write against the node's compile-time `NodeDecl.result_type`; `Exit(...)` sentinels are refused. `map_source` and `route()` sources take a replacement item list, and a derived `<source>.join` takes a replacement result list. |
| `from_steps` | Collection of static targets to re-run along with their transitive downstream closure. Fan-out sources and derived `<source>.join` rows are refused here; override them directly instead. |
| `input` | Replacement run input. `UNSET` (the default, imported from `taskq.actor_config`) inherits the source input; any other value, including `None`, replaces it and re-runs parentless and `ctx.input`-reading nodes. If this taints a fan-out source, that source must also receive a replacement item-list override; otherwise the fork is refused. |
| `key` / `run_key` | Run-key aliases. Supplying disagreeing values raises `ValueError`. Reusing a run key with the same canonical request hash returns the existing fork; a different request raises `ForkRequestConflictError`. |
| `priority` | Per-call priority override for every row the fork materializes. |
| `max_active_runs` | Per-call cap that may only tighten the workflow's declared active-run cap. |
| `bypass_cache` | Defaults to `True`. Fresh downstream rows and spawned map/route children carry `metadata.wf_bypass_cache = true` and skip warm `wf_step_cache` entries; `False` allows cache hits. |
| `principal` / `reason` | Optional operator attribution. A supplied principal writes one `admin_audit` row with action `workflow.fork`. |
| `write_timeout` | Positive finite deadline in seconds bounding both fork phases (defaults to `FORK_WRITE_TIMEOUT_SECONDS`, 30 s): the pre-write read pass runs in one `READ ONLY` transaction and the write transaction holds `FOR SHARE`, each with a transaction-local `statement_timeout` (default `FORK_STATEMENT_TIMEOUT_MS`, 15 s, clamped below the deadline) and `lock_timeout` (derived inside both the statement ceiling and TaskQ's shipped UI/CLI pool bound). Exceeding any bound raises `ForkTimeoutError` naming the bound and phase; a write-phase timeout rolls the transaction back, and a pre-write timeout never claims a write occurred. The effective per-statement ceiling a statement actually faces is `min(FORK_STATEMENT_TIMEOUT_MS, write_timeout, the pool's command_timeout)`; hitting a tighter pool `command_timeout` reports `reason="statement_timeout"` with the measured wait rather than `reason="deadline"`. A custom pool with a tighter client bound can therefore pre-empt the lock wait and report `statement_timeout` rather than `lock_timeout`. |

Node partition and row invariants:

- Upstream overridden and copied nodes are written as seeded `succeeded` rows
  (`attempt = 0`, `started_at = NULL`, `deps_pending = 0`, explicit
  `metadata.wf_fork_seed.mode` of `overridden` or `copied`, recomputed
  `wf_result_hash`, and recomputed `result_expires_at`). Seeded rows have zero
  `wf_step_ledger`, `job_attempts`, and `wf_join_fire` rows, never copy a
  source `wf_cache_hit`, and overridden values are never stored in
  `wf_step_cache`.
- The tainted downstream closure is written as fresh `pending` rows with
  `deps_pending` equal to the number of pending parents, ready for ordinary
  `FlowRunner` workers. Edges from copied or overridden parents remain in the
  new run so argument resolution reads the seeded results. A `map_source` or
  `route()` override spawns its item children and derived join inside the same
  fork transaction; an empty list materializes a born-zero join that fires
  immediately. A direct `<source>.join` override is seeded as a static row and
  its consumer edges are written immediately without spawning item children.
- The source root is locked `FOR SHARE`, its terminal status and pre-validated
  fingerprint are re-checked inside the single write transaction, and no
  source row is modified.
- The new root carries `metadata.wf_fork` with `forked_from_run_id`,
  `overridden_steps`, `from_steps`, `input_replaced`, and the canonical
  `request_hash`. A best-effort post-commit `run.forked` decision event is
  written to the new run's event log.

Typed errors exported from `taskq.workflows`:

| Error | Meaning |
|---|---|
| `WorkflowForkError` | Base class for every fork refusal. |
| `ForkSourceNotFoundError` | The source run id does not name a workflow root. |
| `ForkSourceNotTerminalError` | The source run has not reached a terminal status. |
| `ForkWorkflowMismatchError` | The source run belongs to another workflow, or its workflow cannot be resolved through `workflow_app`. |
| `ForkOverrideValidationError` | An override target or value failed validation, including `Exit(...)` values, payloads a declared return type rejects, and types Pydantic cannot build a schema for. |
| `ForkSourceStateError` | Required copied prerequisites are missing, non-succeeded, or result-expired, a live-consumed parent holds an exit-skip envelope, or the compiled graph drifted from the source run's rows; `issues` lists every `(step_key, status)`. |
| `UnsupportedForkTargetError` | The target or live closure uses a topology outside the supported fork scope. |
| `ForkPlanTooLargeError` | The materialized row count or aggregate seeded payload and result bytes exceed the fork plan budget (65,536 rows or 256 MiB). |
| `ForkRequestConflictError` | A run key was already used for a fork with a different canonical request hash. |
| `ForkTimeoutError` | A fork phase exceeded a bound and was refused (or rolled back): `reason` names which bound fired (`statement_timeout`, `lock_timeout`, or `deadline`), `phase` names where (`preflight` never wrote; `write` rolled back unless `commit_ambiguous` is true because the timeout fired while awaiting `COMMIT`). Deliberately not a `TimeoutError` subclass, so web outage handlers report it as a typed, retryable refusal (HTTP 504), never a generic database outage, including the PostgreSQL `lock_timeout` (55P03) a contended source row fires, which the engine classifies itself. |

Current topology scope: static DAG nodes, `gather` joins, parallel static
joins, `skip=` predicates, whole-node `loop` overrides (validated against the
`Done` payload type), `map_source` source overrides and typed `route()` source
overrides (including empty-list born-zero joins and arm-typed children),
direct `<source>.join` overrides, `Exit` recovery (descendants of an overridden
or re-run exit-producing step become clean pending rows without skip
envelopes), and `input=` replacement. Route override elements are validated
against the declared arms, and fan-in and map-index ceilings are checked
before the write transaction. Overriding a fan-out source together with its
own derived join is refused with `ForkOverrideValidationError`. The same
applies to a nested derived join whose live intermediate join is itself a
fan-out source, because that intermediate would spawn the nested join.
Per-item `map_index` and `iteration` targets,
derived `<source>.item` and `<source>.item:<tag>` keys, streaming `Chain`
steps, `chain_source`, and `chain_barrier` nodes, and `<source>.join` targets
in `from_steps` are refused with `UnsupportedForkTargetError`; copying a
truncated `<source>.join` result also fails closed with that error. For a
non-truncated copied map join, `read_map_aggregate` reads the seeded full
result when the fork has no item rows. When result retention sweeps all or
part of a map's item results, the read uses one succeeded join row's full
collected result when that row supplies a valid full list. If item detail is
incomplete and no single succeeded join supplies the full list, including
while the join is still pending or failed, the read fails closed with
`WorkflowResultDetailUnavailableError` rather than returning a plausible
partial or empty aggregate.

### Comparing runs and inspecting fork lineage

`RunReviewer` reads a run's fork lineage and compares two runs without
reading result values:

- `list_forks(run_id)` pages the run's child forks (`ForkLink` carries
  `run_id`, `forked_from_run_id`, workflow, status, timestamps,
  `overridden_steps`, `from_steps`, `input_replaced`, and the redacted
  `reason`); `cursor_for_fork(link)` anchors the next page.
- `RunSummary.forked_from_run_id` and `RunReview.forked_from_run_id` name a
  run's own source when it is a fork, and `list_runs(forked_from_run_id=...)`
  filters a source's children.
- `diff_runs(run_a, run_b)` classifies every compared step on two axes:
  `structural_status` (`added`, `removed`, `unchanged_seeded`, `overridden`,
  `status_changed`, `error_changed`, `route_changed`, `code_changed`,
  `metadata_changed`, `unchanged`) and `value_status` (`seeded_identical`,
  `equal`, `different`, `unknown`, `unavailable`, `too_large`). The
  classification is symmetric across `(a, b)` and `(b, a)`, paired
  differences are never masked by fork provenance, and `unchanged_seeded`
  requires linked copy provenance. Compared steps are capped at
  `max_steps` (default 2000) while `RunDiff.total_steps` reports the exact
  total and `RunDiff.truncated` reports whether the page was cut; error
  text is compared as an md5 receipt so raw multi-megabyte messages never
  cross the wire. `value_targets` (at most 16) resolves legacy or
  hash-mismatched values through one batched in-PostgreSQL
  `a.result = b.result` comparison bounded by `max_value_bytes`; a legacy
  row without a stored `result_size_bytes` gets its exact size computed
  inside PostgreSQL before the budget is charged, so a NULL size never
  rides the comparison for free.
- `diff_step(run_a, run_b, target)` resolves both sides' redacted,
  walk-budgeted `StepIOView`s and a bounded structural path diff
  (`StepDiffView.ops`, capped at `max_diff_ops`). `StepDiffView.truncated`
  is true when the operation limit stopped the structural diff, the value
  walk budget cut one or more inspected values, or an upstream parent was
  omitted by the byte budget or the parent-count limit
  (`omitted_reason="budget_exceeded"` / `"parent_limit"`), so identical
  bounded prefixes are never reported as full equality. Parents omitted
  because they never succeeded or their result expired
  (`"not_succeeded"` / `"result_expired"`) carry no comparable value and
  do not mark the diff truncated. A persisted JSON `null` result and an
  absent result compare as different (`has_result` participates in the
  path diff). `max_total_bytes` (default 2 MiB) bounds aggregate upstream
  hydration per side; parents over the bound appear with
  `omitted_reason="budget_exceeded"`.

The standalone HTTP router serves the same reads as
`GET /runs/{run_a}/diff/{run_b}` and
`GET /runs/{run_a}/diff/{run_b}/steps/{step_key}` (see
[`docs/api-reference/web.md`](../api-reference/web.md)), and the Admin UI's
run diff page renders them.

### Choosing a step target

`StepTarget` names one step row by `step_key`, with an optional `map_index` or
`iteration`:

```python no-exec - fragment, names bound by an earlier fence
target = StepTarget.parse(("items", 3))
iteration = StepTarget.parse("refine", iteration=2)
```

`StepTarget.parse` accepts a step key string, a `(step_key, map_index)` tuple,
or an existing `StepTarget`. It refuses `__flow__`, negative indices or
iterations, NUL bytes, forbidden path characters, leading or trailing
whitespace, and a target that carries both `map_index` and `iteration`.

### Raw versus presentation views

The raw methods (`get_run_input`, `get_step_io`, `iter_step_inputs`) return
trusted Python values for server-side consumers. Never expose them directly to
a browser or untrusted caller.

The presentation methods (`get_run_input_view`, `get_step_io_view`) always
redact through TaskQ's built-in chain and the workflow's `redact=` hook, then
apply a `WalkBudget` (`max_depth=32`, `max_nodes=2048`, `max_chars=8000` by
default). A `BoundedValueView` carries `value`, `truncated`, `note`,
`nodes_walked`, `chars_served`, and `redacted` (whether masking changed the
served document). There is no unredacted flag on either presentation method.

### Resolved step I/O and bounded parent hydration

`get_step_io_view` resolves the targeted step's own input, result, and failure
capture, then hydrates upstream parent results in two tiers:

1. A payload-free parent manifest reads parent identity, step key, map index,
   status, result size, and whether the result is missing.
2. Ordered batches of 16 parent ids hydrate the results that fit within
   `max_parents` and `max_parent_bytes`.

Any parent that cannot be hydrated inline appears with an honest
`omitted_reason`:

| Reason | Meaning |
|---|---|
| `parent_limit` | The parent count exceeded `max_parents`. |
| `budget_exceeded` | The parent result exceeded the byte budget. |
| `result_expired` | The parent row's result is no longer stored. |
| `not_succeeded` | The parent did not succeed, so it has no result to resolve. |

`iter_step_inputs` streams every upstream parent without holding a transaction
or pooled connection across caller iteration. Each batch runs in its own bounded
checkout and is released before items are yielded.

## Actor lineage and job decisions

`JobInspector` reads actor fan-out lineage and durable job decisions without
importing `taskq.workflows`:

```python no-exec - needs a live PostgreSQL pool and migrated schema
from taskq import JobInspector

inspector = JobInspector(pool, schema)
tree = await inspector.get_job_tree(job_id)
children = await inspector.list_children(job_id)
decisions = await inspector.list_decisions(job_id)
```

`get_job_tree(job_id, *, max_ancestor_depth=128, max_depth=16, max_nodes=200)`
walks upward through `parent_id`, then downward from the discovered root,
excluding internal workflow node rows. It returns a `JobTreeView` with:

| Field | Meaning |
|---|---|
| `requested_job_id` | The job the caller asked about. |
| `root_job_id` | The topmost discovered physical job. |
| `nodes` | The returned `LineageNode` rows. |
| `lineage_complete` | True only when a proven root was reached and no bound or cycle cut the walk. |
| `truncated` | True when nodes were omitted by a bound or cycle. |
| `incomplete_reason` | `missing_parent`, `archived_parent`, `depth_limit`, `node_limit`, or `cycle`, or `None` when complete. |
| `connector_links` | Structural `(connector_job_id, parent_job_id)` edges for omitted internal workflow step rows linking returned nodes to included ancestors. |

A node's `root_job_id` comes from the canonical `metadata["root_job_id"]`
marker written at child enqueue. It is reported as `None` when the row carries
no canonical marker, including legacy rows; it is not inferred from `parent_id`
alone. The inspector returns `None` when the requested id is unknown, archived,
or an internal workflow node (so `GET /jobs/{job_id}/tree` returns `404` for
internal workflow rows). Cross-tier lineage for archived jobs is not
reconstructed; use the live rows while the job is hot.

`list_children(job_id, *, cursor=None, limit=50)` returns a forward-only keyset
page of direct hot-table children. Each `LineageNode` carries
`is_workflow_node: bool` (`False` on actor trees and actor children, `True` for
internal workflow step rows returned directly under a parent job).
`list_decisions(job_id, *, cursor=None, limit=100)` returns a forward-only
keyset page of the job's decisions in `(occurred_at, id)` order, with
`decisions_possibly_pruned` when event retention may have removed earlier rows.

`JobsClient` exposes the same reads over its backend:

```python no-exec - needs a JobsClient bound to a backend
tree = await jobs_client.get_job_tree(job_id)
children = await jobs_client.list_children(job_id, cursor=None, limit=50)
decisions = await jobs_client.list_decisions(job_id, cursor=None, limit=100)
```

## Embedding the runs JSON router

`taskq.web.runs.create_router` returns a standalone FastAPI `APIRouter` over
`RunReviewer` and `JobInspector`. It does not require the HTML Admin UI.

```python no-exec - needs a host pool, auth dependency, and authorization hooks
from fastapi import FastAPI

from taskq.web.runs import create_router

runs_router = create_router(
    pg_pool,
    schema="taskq",
    workflow_app=workflow_app,
    auth_dependency=require_operator,
    authorize_list_runs=can_list_runs,
    authorize_run=can_read_run,
    authorize_job=can_read_job,
)

app = FastAPI()
app.include_router(runs_router)
```

Factory parameters:

| Parameter | Default | Purpose |
|---|---|---|
| `pg_pool` | `None` | PostgreSQL pool the routes read through. Required unless `resolve_pg_pool` or `client` supplies the live pool. |
| `schema` | settings or client schema | Schema to read. |
| `settings` | `None` | Loaded `TaskQSettings`, mapping, or environment cascade. Drives the auth gate, schema default, and checkout timeout. |
| `client` | `None` | A `TaskQ` client to serve from. Supplies the live pool and schema; cannot be combined with `pg_pool` or `resolve_pg_pool`. A closed client answers `503`. |
| `resolve_pg_pool` | `None` | Optional per-request live pool resolver. |
| `workflow_app` | `None` | Optional `WorkflowApp` whose `redact=` hooks apply to run input and step I/O views and whose compiled workflows back fork creation. |
| `auth_dependency` | `None` | FastAPI dependency applied to every route. Its return value is the authenticated principal used for fork idempotency and audit attribution. |
| `authorize_run` | `None` | Optional async per-run hook `(request, run_id, action) -> bool`, with `action` in `read`, `read_io`, `diff`, or `fork`. |
| `authorize_list_runs` | `None` | Optional async collection hook `(request) -> bool`. |
| `authorize_job` | `None` | Optional async per-job hook `(request, job_id, action) -> bool`, with `action="read"`. |
| `allow_forks` | `False` | Opt-in switch for `POST /runs/{run_id}/forks`. The mutation also requires `workflow_app`; otherwise it answers `403`. |
| `max_fork_body_bytes` | `None` (1 MiB) | Maximum fork POST body size. The body is read only after authentication, the fork gate, and run authorization; invalid media types, malformed lengths, and oversize bodies are refused before workflow execution. |
| `mutation_dependencies` | `None` | Optional sequence of `fastapi.Depends(...)` or `fastapi.Security(...)` entries attached only to the fork mutation, after authentication. |
| `include_in_schema` | `True` | Whether the routes appear in the host OpenAPI schema. |
| `route_class` | `APIRoute` | Route class the router wraps for error translation and `Cache-Control: no-store`. |

Every response, including errors, carries `Cache-Control: no-store`. Every run,
step, decision, and lineage response comes from the redacted, walk-budgeted
presentation methods. There is no `redact=false` query parameter.

### Fail-closed authentication

`TASKQ_RUNS_REQUIRE_AUTH` defaults to `true`. Outside a development
environment, `create_router` raises `RuntimeError` when `auth_dependency` is
omitted. Set `TASKQ_RUNS_REQUIRE_AUTH=false` only for a deployment that
authenticates at the ingress; serving without authentication always logs the
classified `runs-router-no-auth` warning.

Supplying any authorization hook never satisfies or bypasses
`auth_dependency`. All three hooks are validated at construction and must be
async callables; anything else raises `TypeError`.

### Authorization semantics

Authorization hooks use exact-`True` semantics: only the literal `True` allows
access. Any other return, including truthy values such as `1`, denies the
request. On direct-resource routes a non-`True` return answers `403`; an
`HTTPException` raised by the host propagates unchanged, which allows a host to
answer `404` and hide whether an object exists. Authorization runs under a
bounded deadline with at most eight concurrent hook calls under one shared
request deadline. A timeout answers `503` with `Retry-After: 2`. An unexpected
hook error answers `500` without leaking internal details.

Route contracts:

| Route | Authorization |
|---|---|
| `GET /runs` | See collection rules below. |
| `GET /runs/{run_id}` | `authorize_run(request, run_id, "read")`. |
| `GET /runs/{run_id}/input` | `authorize_run(request, run_id, "read_io")`. |
| `GET /runs/{run_id}/steps` | `authorize_run(request, run_id, "read")`. |
| `GET /runs/{run_id}/trace` | `authorize_run(request, run_id, "read")`. |
| `GET /runs/{run_id}/forks` | `authorize_run(request, run_id, "read")` on the source and each returned child. |
| `POST /runs/{run_id}/forks` | `authorize_run(request, run_id, "fork")` on the source before any write. |
| `GET /runs/{run_a}/diff/{run_b}` | `authorize_run(..., "diff")` on both runs before reading diff data. |
| `GET /runs/{run_a}/diff/{run_b}/steps/{step_key}` | `authorize_run(..., "diff")` and `authorize_run(..., "read_io")` on both runs before reading diff or step-I/O data. |
| `GET /runs/{run_id}/steps/{step_key}/io` | `authorize_run(request, run_id, "read_io")`. |
| `GET /runs/{run_id}/decisions` | `authorize_run(request, run_id, "read")`. |
| `GET /jobs/{job_id}/tree` | `authorize_job(request, job_id, "read")` on the URL job and every other node in the tree. |
| `GET /jobs/{job_id}/children` | `authorize_job(request, job_id, "read")` on the parent and every child in the bounded window. |
| `GET /jobs/{job_id}/decisions` | `authorize_job(request, job_id, "read")`. |

Direct run and job routes invoke their hook before querying PostgreSQL.

### Collection and lineage filtering

`GET /runs` fails closed with `403` before any database query when
`authorize_run` is configured without `authorize_list_runs`. This prevents
cross-tenant enumeration from an incomplete hook configuration. When
`authorize_list_runs` is supplied, it runs first.

When `authorize_run` is also supplied, the router filters a bounded database
window (`scan_limit = min(max(limit * 4, 32), 100)`, with `limit` capped at 100)
using `authorize_run(request, run_id, "read")` at bounded concurrency under one
shared deadline. Denied runs are omitted from the response and never appear in
`next_cursor`; the cursor anchors strictly on the last authorized summary
included in the page. If an entire bounded window is denied while more rows
exist, the response has `items=[]`, `next_cursor=None`, and `truncated=true`.
This bounded-window cutoff is an intentional non-oracle limit so a denied
window never emits a cursor into another caller's rows or scans arbitrarily
deep across a shared table. Multi-tenant deployments filtering a shared schema
with `authorize_run` should scope collection queries with `?workflow=` or use
per-tenant schemas.
When neither hook is configured, `auth_dependency` gates the collection.

Related family links are also authorized with `authorize_run(..., "read")`.
A denied parent, child flow, or fork-source link is withheld and
`family_links_incomplete` is set to true. `GET /runs/{run_id}/forks` and
`GET /runs?forked_from_run_id=...` omit denied child runs from bodies and
cursors using the same bounded-window rules as the run collection. When a
child run's cascaded-cancel `error_message` names a
denied ancestor run, the router replaces it with
`"cancelled by ancestor workflow"` (scrubbing both the ancestor UUID and the
operator note) and sets `family_links_incomplete=true`; when a child-join hold
targets a denied child run, its `signal_name` becomes `"__child__:[withheld]"`
and `family_links_incomplete=true`. Cache provenance receives the same treatment: the router
checks `wf_cache_hit.run_id` and `cache.hit` decision data's `source_run_id`
using `authorize_run`, falling back to `authorize_job` on
`GET /jobs/{job_id}/decisions` when only `authorize_job` is configured.
A denied source id is withheld and `cache_provenance_incomplete` is set to
true on the step or decision response, including `GET /jobs/{job_id}/decisions`.
Engine `run.forked` decision data receives the same source-run check on run
trace, run decision, and job decision routes. A denied `source_run_id` is
removed from that decision's data and its response sets
`family_links_incomplete=true`.
Run detail bounds child flow links and hold summaries at 100 rows each in
every authorization mode. Child flow truncation sets
`child_flow_ids_truncated` and `family_links_incomplete`; hold truncation sets
`holds_truncated`. `derived_status` still reflects the complete node and hold
facts.

`GET /jobs/{job_id}/tree` caps `max_nodes` at 200. With `authorize_job`
configured, every other unique node in the returned tree is authorized under
the same bounded concurrency and shared deadline. A denied or disconnected node
is stripped. Only nodes connected to the requested job through authorized edges
remain, and any `parent_id` or `root_job_id` pointing at a stripped node is
cleared or recomputed to the highest authorized ancestor, so no denied UUID
survives in any field. Whenever a related node was stripped, the response sets
`lineage_complete=false`, `truncated=true`, and
`incomplete_reason="unauthorized"`.

`GET /jobs/{job_id}/children` caps `limit` at 100 and applies the same bounded
authorized-window filtering to the parent's direct children. Denied children
are omitted from the body and from `next_cursor`, which anchors on the last
authorized child included in the page. A child whose `root_job_id` is denied is
recomputed to the authorized direct parent and `truncated` becomes true. If an
entire bounded window is denied while more rows exist, the response has
`items=[]`, `next_cursor=None`, and `truncated=true`.

### Endpoint reference

| Route | Query parameters | Response |
|---|---|---|
| `GET /runs` | `workflow`, `status`, `forked_from_run_id`, `cursor`, `limit` (1 to 100, default 50) | `items`, `next_cursor`, `truncated` |
| `GET /runs/{run_id}` | none | Run summary, derived status, timestamps, bounded family links, step counts, bounded holds with truncation markers |
| `GET /runs/{run_id}/forks` | `cursor`, `limit` (1 to 100, default 50) | Child `ForkLink` items, `next_cursor`, `truncated` |
| `POST /runs/{run_id}/forks` | Required `Idempotency-Key` header; JSON `overrides`, `from_steps`, `input`, `bypass_cache`, `priority`, `max_active_runs`, `reason` | `201` plus `Location` on creation, `200` on identical replay, `409` Problem Details on key reuse with a different request |
| `GET /runs/{run_a}/diff/{run_b}` | Repeated `value_target` (maximum 16) | Two-axis run diff over step metadata and result hashes |
| `GET /runs/{run_a}/diff/{run_b}/steps/{step_key}` | Optional `map_index` | Redacted, walk-budgeted step views and bounded structural operations |
| `GET /runs/{run_id}/input` | none | `BoundedValueView` for the run input |
| `GET /runs/{run_id}/steps` | `cursor`, `limit` (1 to 200, default 200) | `items`, `next_cursor` |
| `GET /runs/{run_id}/trace` | `cursor`, `limit` (1 to 200, default 200) | `items`, `next_cursor`, `decisions_possibly_pruned` |
| `GET /runs/{run_id}/steps/{step_key}/io` | optional `map_index` | `StepIOView` with redacted input, result, capture, and upstream stubs |
| `GET /runs/{run_id}/decisions` | optional `step_key`, `map_index`, `cursor`, `limit` (1 to 100, default 100) | `items`, `next_cursor`, `decisions_possibly_pruned` |
| `GET /jobs/{job_id}/tree` | `max_nodes` (1 to 200, default 200) | `requested_job_id`, `root_job_id`, `nodes`, `lineage_complete`, `truncated`, `incomplete_reason` |
| `GET /jobs/{job_id}/children` | `cursor`, `limit` (1 to 100, default 50) | `items` (each carrying `is_workflow_node`), `next_cursor`, `truncated` |
| `GET /jobs/{job_id}/decisions` | `cursor`, `limit` (1 to 100, default 100) | `items`, `next_cursor`, `decisions_possibly_pruned` |

Most error responses use a consistent `{"detail": ...}` envelope; a shared
body-boundary refusal (415 non-JSON `Content-Type`, 400 malformed
`Content-Length`, 413 oversized body) arrives on the fork route as the string
`detail` form of that envelope. Fork `409` conflicts, `429` active-run
backpressure, and `504` fork timeouts instead use RFC 9457 Problem Details
with `application/problem+json`; backpressure and timeout also carry
`Retry-After: 2`. A missing or invalid `Idempotency-Key` answers `400`.
When `auth_dependency` is configured, a fork mutation whose dependency
yields no usable principal identity answers `403` (logged as
`runs-fork-principal-missing`) rather than silently hashing every
authenticated caller into one anonymous run-key namespace; only an
explicitly unauthenticated mount (`auth_dependency=None`, warned at
startup) uses the anonymous subject.
Invalid cursors, NUL-bearing text filters, invalid step targets, or `map_index`
without `step_key` answer `400`. Invalid query parameter shapes (including
unknown `status` enum values) and out-of-range limits answer `422`. Unknown
runs and unknown, archived, or internal workflow jobs on `/jobs/{job_id}/tree`
answer `404`. A closed client, an unavailable pool, a database outage, or an
authorization timeout answers `503` with `Retry-After: 2`. Unexpected server
failures answer `500` without internal detail.

## Admin UI review surfaces

The Admin UI is a thin presentation consumer over the same services. In these
paths, `{base_path}` is the router's configured mount prefix, which defaults to
an empty string:

- `GET {base_path}/workflows/{run_id}` renders the run graph, clickable node
  rows, each node's link to its job page, a chronological step trace from
  `RunReviewer.get_trace`, routing/skip/exit metadata, and a node panel that
  loads resolved upstream parent inputs and recorded decisions from
  `RunReviewer.get_step_io_view` and `RunReviewer.list_decisions`.
- `GET {base_path}/jobs/{job_id}` renders actor lineage (parent, root, direct
  children, and truncation or incomplete indicators) from
  `JobInspector.get_job_tree` and `JobInspector.list_children`, plus recorded
  decisions from `JobInspector.list_decisions`.

Mount the Admin UI router with `workflow_app` when the workflow definitions
declare a `redact=` hook so Admin pages and the runs router apply the same
redaction. Archived jobs show their archived state: cross-tier lineage is not
reconstructed, and decision history is gone with the archived event rows.

Both surfaces are described in
[Admin UI configuration and embedding](admin-ui/configuration-and-embedding.md).

## Operational notes

- `RunReviewer` inspection reads and all `JobInspector` PostgreSQL reads run
  in bounded checkouts and `REPEATABLE READ READ ONLY` transactions with a
  server-side `statement_timeout`. Fork creation uses the separate validation
  and single write-transaction path described above.
- `taskq.web.runs` imports `taskq.workflows` lazily inside request handlers, so
  importing `taskq`, `taskq.web.admin`, or `taskq.web.runs` does not load the
  workflow engine at module scope.
- Decisions live in `job_events` and follow event retention. When retention may
  have removed earlier decisions, the inspection APIs report
  `decisions_possibly_pruned=true`. Compact engine metadata on
  `jobs.metadata` survives event retention.
- `RunReviewer.list_runs` requires zero schema migrations. Unfiltered and
  status-filtered listings materialize root ids through the root-only partial
  index `jobs_wf_root_retention_idx` (`WHERE step_key = '__flow__'`, covering
  `id`) so non-root jobs are never scanned, then top-N sort by `id DESC` and
  fetch only the winning page rows by primary key under the 5s
  `statement_timeout`. Workflow-filtered and fork-lineage-filtered listings use
  `jobs_metadata_gin_idx` (`metadata @> '{"workflow": ...}'::jsonb` and
  `metadata @> '{"wf_fork": {"forked_from_run_id": ...}}'::jsonb`). The
  `status=` filter matches `root_status`.
- Map-target step I/O lookups resolve engine-created map, emit, and sweep
  children in O(1) through the existing `jobs_idempotency_scope_key_uniq` and
  `wf_step_ledger_claim_uniq` unique indexes, falling back to
  `jobs_wf_flow_nodes_idx` (bounded by run width under the 5s
  `statement_timeout`) only for non-standard or absent targets.
- `RunReviewer.list_steps` and `RunReviewer.get_trace` never select `payload` or
  `result`. Use `get_step_io_view` only for the step whose I/O you actually need.

## Related guides

- [Workflows](workflows.md): building and operating workflow DAGs.
- [Running workflows in production](workflows/operations.md): fork replay
  operations, the admin run explorer and diff page, and row-level audit
  queries.
- [Observability](observability.md): the `run.forked` decision event,
  classified `runs-*` log events, and decision-persistence metrics.
- [Admin UI](admin-ui.md): the run page views that render fork provenance,
  child forks, and run diff.
- [Admin UI configuration and embedding](admin-ui/configuration-and-embedding.md):
  mounting the Admin UI and the runs router together.
- [Lifecycle events](lifecycle-events.md): the event feed and decision records.
- [Configuration reference](configuration/reference.md): `TASKQ_RUNS_REQUIRE_AUTH`
  and related settings.
