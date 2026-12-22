# Workflows (DAG engine)

A workflow is a multi-step job whose steps run as ordinary TaskQ jobs, with
the relationships between them declared in Python. You wire steps with plain
function calls, hand the result to `build()`, and the engine turns that
graph into rows: one job per node, dispatched by the same claim path as any
other job.

Use workflows when a unit of work has several steps that must run on
different queues or workers, when the number of parallel items is only known
at runtime, when a step needs a human answer before continuing, or when you
need per-step retries and a readable record of what ran.

## When to use workflows

Reach for a workflow when at least one of these is true:

- The work has two or more dependent stages, and a stage should start only
  after its inputs exist.
- You need to fan out over a list whose size is a runtime fact, then combine
  the results.
- A human has to approve, edit, or answer something before the run can
  continue.
- Each stage deserves its own retry budget, queue, and concurrency limit.
- You need to answer "what happened in run X" months later, from rows.

A single background job is simpler with the plain queue API
([Jobs and clients](jobs-clients.md)). A periodic job with no internal
structure is simpler with [Cron](cron.md). Workflows add value once the
steps and their relationships are the interesting part.

## Five-minute quick start

Prerequisites:

```bash
uv add "taskq-py[flows]"
```

You also need a Postgres 18.6 or newer database and a DSN in
`TASKQ_PG_DSN`. The example below creates its own schema tables with
`taskq.migrate`, runs a three-node pipeline over four documents, and checks
its own output.

```python
import asyncio

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.settings import TaskQSettings
from taskq.workflows import (
    Promise,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    run,
    step,
)


class Batch(BaseModel):
    doc_ids: list[str] = []


class Enriched(BaseModel):
    doc_id: str
    text: str


class Report(BaseModel):
    published: list[str]


async def ingest_body(ctx: StepContext) -> list[str]:
    # The run input arrives on ctx.input. Wired arguments are each node's
    # own payload, so a body that starts the graph reads the input here.
    batch = Batch.model_validate(ctx.input)
    return batch.doc_ids


async def enrich_item(ctx: StepContext, doc_id: str) -> Enriched:
    return Enriched(doc_id=doc_id, text=f"the text of {doc_id}")


async def publish_body(ctx: StepContext, enriched: list[Enriched]) -> Report:
    return Report(published=sorted(e.doc_id for e in enriched))


app = WorkflowApp()


@app.workflow("doc_pipeline")
def doc_pipeline() -> Promise[Report]:
    ingested = step(ingest_body, key="ingest")  # a node with no wired parents
    enriched = map_source(ingested, enrich_item)  # one child per doc; join at ingest.join
    return build(step(publish_body, enriched, key="publish"))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)

    the_doc_ids = ["doc-1", "doc-2", "doc-3", "doc-4"]
    outcome = await run(
        app.get("doc_pipeline"),
        pool,
        schema,
        input=Batch(doc_ids=the_doc_ids),
    )
    print(f"claim={outcome.claim.kind} outcome={outcome.outcome} result={outcome.result}")
    report = Report.model_validate(outcome.result)
    assert report.published == the_doc_ids, report


asyncio.run(main())
```

Output on a fresh schema:

```
claim=created outcome=terminal result={'published': ['doc-1', 'doc-2', 'doc-3', 'doc-4']}
```

### What the example just did

1. `step(ingest_body, key="ingest")` declared one node. Its body reads the
   run input from `ctx.input` and returns the list of documents.
2. `map_source(ingested, enrich_item)` forked one child job per document
   when the ingest node finished, and derived a join node named
   `ingest.join` to collect their results.
3. `build(step(publish_body, enriched, key="publish"))` declared the last
   node, whose single argument is the join's collected `list[Enriched]`.
4. `run(...)` created the run, drove it to completion in this process, and
   returned the typed claim, the outcome, and the decoded result.

Change the input list and the published list changes with it. That is the
whole loop: typed values in, a validated result out, every step a row you can
query afterwards. The builder carries `Report` through `Promise[Report]`. The
run result is still JSONB-decoded at the boundary and typed `object | None`:
models decode to dicts rather than rehydrated instances, which is why the
example validates `outcome.result` with `Report.model_validate(...)`. The same
holds for `FlowRunner.result(...)`, which returns `object | None`.

`@app.workflow("doc_pipeline")` is one of five forms: bare `@app.workflow`
(which takes the builder's own `__name__`), `@app.workflow()`,
`@app.workflow("name")`, `@app.workflow(name="name")`, and a keyword-only
option form such as `@app.workflow(max_in_flight=2)`. Every form returns the
original builder function unchanged, so `run(app.get("doc_pipeline"), ...)` and
`run(doc_pipeline, ...)` run the same workflow without needing `app.get` at
all. `FlowRunner(doc_pipeline, ...)`, `app.get(doc_pipeline)`, and
`app.has(doc_pipeline)` accept the decorated function directly as well,
resolving by identity on the app that declared it (a same-named function from
another app returns `False` from `app.has` or raises `KeyError` from
`app.get`, while string names still look up by name). See
[The workflow declaration](../api-reference/workflows.md#the-workflow-declaration).

## Core concepts

**A node is a job row.** Every node of a run is a row in `jobs`, claimed and
executed by the normal worker path. There is no second task system and no
separate orchestrator process holding your graph in memory.

**Wired arguments are edges.** When you pass one step's return value into
another step, you declared that the consumer starts only after the producer
finishes. No separate edge list, no string names to keep in sync.

**A join is a node with several parents.** Pass two promises to one step and
that step waits for both; its body receives both decoded results. `gather`
builds the same node with a collected list, and a map's derived join collects
one result per item.

**Payloads are typed.** Bodies declare pydantic models and receive decoded
models, never raw dicts. The compile checks that a consumer's declared type
can accept what its producer declared, before any run exists.

**A run is a root row plus its nodes.** The root row carries
`step_key='__flow__'`, the run key, and the run-level policies. The run's
status is derived from the node rows on every read, so there is no cached
status to go stale.

**A hold is a row too.** When a node waits for a person, a deadline, or a
child flow, it releases its worker slot and parks as a `wf_signals` row.
Nothing is parked in a process, so a deploy can kill the worker and the run
still resumes.

## The verbs

| Verb | What it declares |
| --- | --- |
| `step(body, *args, key=...)` | One node. Wired `*args` are its parents; the promise's type comes from the body's return annotation, including an `@app.actor` handle's `WorkflowActor[P, R]` return type. |
| `build(result)` | The terminal node of the graph, plus a static check that every produced value is either consumed or explicitly sunk. |
| `sink(promise)` | Fire-and-forget: the node still runs and is still recorded, but nothing consumes its result. |
| `map_source(source, body, ...)` | Fan out over the source's list, one child job per item, and collect the results at `<source-key>.join`. |
| `route(source, {Type: RouteArm(...)})` | Fan out by element type: each element runs the branch declared for its class. |
| `gather([p1, p2], on_failure=...)` | Join several parents into one collected list. |
| `loop(name, body, initial=..., until=..., max_iterations=...)` | Re-run a body while it returns `Refine`, stopping on `Done`; the `Done[R]` payload types the promise as `Promise[R]`. |
| `chain_source(chain, source_body, key=...)` | A paged source that emits one record per chain branch, with a durable cursor. |
| `chain_barrier(source)` | A node that resolves after the source finished emitting and every emitted record finished. |
| `run(flow, pool, schema, ...)` | Create, drive, and read a run in one call (the in-process driver). `flow` is a `CompiledWorkflow` or a decorated workflow symbol. |
| `FlowRunner(flow, pool, schema)` | The long-form driver: `create_flow`, `drive`, `result`, `cancel_workflow`. `flow` is a `CompiledWorkflow` or a decorated workflow symbol. |

## Where each topic lives

The rest of the workflow documentation is split by task. Each entry below
opens the page that owns the detail.

### Building flows {#the-flow-api-the-concept}

Wiring rules, the body's input channels, dependency injection, typing,
fan-out, child flows, loops, and streaming chains: see
[Building flows](workflows/building-flows.md).

### Fan-out and reduce {#fan-out-reduce-the-one-flow-shape}

`map_source`, `gather`, join failure policies, and the 1000-parent fan-in
bound: see [Fan-out and reduce](workflows/building-flows.md#fan-out-and-reduce).

### Child flows {#child-flows-a-step-spawns-a-sub-flow-and-joins-its-result}

`ctx.spawn_flow(...)` creates a real child run, records the link in both
directions, and joins its typed result: see
[Child flows](workflows/building-flows.md#child-flows).

### Dependency injection {#the-deps-seam-the-bodys-dependency-door-the-di-capability}

`WorkflowApp(deps=...)` binds one instance for every body; `deps_factory=`
creates it lazily on the running loop: see
[Dependency injection](workflows/building-flows.md#dependency-injection).

### Static typing and the validators {#the-type-contract}

What the type checker proves at typing time and what `validate()` proves at
build time: see
[Typing and build-time validation](workflows/building-flows.md#typing-and-build-time-validation).

### Human approvals and holds {#hitl-humans-are-rows}

`ctx.wait_signal`, `HitlClient`, the hold status values, the broadcast
channels, and the operator's abandon path: see
[Human approvals and external signals](workflows/hitl-and-timers.md#human-approvals-and-external-signals).

### Durable timers {#the-durable-timer-the-clock-is-a-resolver}

`ctx.wait_until` parks the body and the database clock resumes it: see
[Durable timers](workflows/hitl-and-timers.md#durable-timers).

### Progress reporting {#progress-the-nodes-report}

`ctx.progress`, the state and stream channels, and the run display: see
[Progress reporting](workflows/hitl-and-timers.md#progress-reporting).

### Cancellation {#the-cancellation-surface-what-a-body-observes-when-a-run-is-stopped}

What a body sees when an operator cancels a run or a deploy drains a worker,
and how the two verdicts differ: see
[Cancellation](workflows/hitl-and-timers.md#cancellation).

### Chain execution policy {#chain-execution-policy-one-target-resolver}

One `ExecutionPolicy` (or `Chain.default_policy`) for a step, a whole chain, or
a chain source, plus `RetrySpec` declarations and authored terminal effects:
see [Chain execution policy](workflows/reliability.md#chain-execution-policy).

### Run keys and idempotency

The typed `RunClaim`, the three claim verdicts, and how a replayed key
behaves: see [Run keys and idempotency](workflows/reliability.md#run-keys-and-idempotency).

### The cross-run step cache {#operating-the-cache-the-eviction-face}

`cache=True` reuses an earlier run's result for the same body and input; the
CLI inspects and evicts it: see
[The cross-run step cache](workflows/reliability.md#the-cross-run-step-cache).

### Run reservations and active-run limits

`run_reservations=` bounds a whole graph, `max_active_runs=` bounds how many
runs are open: see
[Run reservations and active-run limits](workflows/reliability.md#run-reservations-and-active-run-limits).

### Failed-parent propagation {#the-failed-parent-propagation}

What happens to a join when one parent fails for good, under `fail_closed`
and under `collect`: see
[Failure propagation](workflows/reliability.md#failure-propagation).

### The in-flight versioning contract {#the-in-flight-versioning-contract}

Which code an in-flight run uses after a redeploy, and what to do about it:
see
[Redeploys and in-flight runs](workflows/reliability.md#redeploys-and-in-flight-runs).

### Running workflows on workers {#the-split-placement-one-actor-one-queue-the-design-law}

The execution proof a worker needs, the boot projection, and queue
placement: see
[Running workflows on workers](workflows/operations.md#running-workflows-on-workers).

### Maintenance sweeps {#the-sweep-arms-wired}

The leader's sweep jobs that heal joins, timers, outbox deliveries, and
run reservations: see
[Maintenance sweeps](workflows/operations.md#maintenance-sweeps).

### Retention of workflow tables {#the-workflow-tables-retention-arms-the-five-periods}

One retention setting per workflow table, all off by default: see
[Retention of workflow tables](workflows/operations.md#retention-of-workflow-tables).

### Traces and spans {#the-observability-contract-the-workflow-spans}

The run and step spans, their attributes, and the redaction rules: see
[OpenTelemetry spans](workflows/operations.md#opentelemetry-spans).

### The admin run explorer

The graph, node panel, holds, audit trail, and live stream: see
[The admin run explorer](workflows/operations.md#the-admin-run-explorer).

### Run review, decisions, and actor lineage {#run-review-decisions-and-actor-lineage}

`RunReviewer` for workflow summaries, traces, resolved step I/O, and
redacted views, `JobContext.record_decision` and `StepContext.record_decision`
for durable decisions, `JobInspector` and `JobsClient` for actor lineage, and
the standalone fail-closed JSON router `taskq.web.runs.create_router`: see
[Run review, decisions, and actor lineage](run-review-and-lineage.md).

### Auditing a run from the rows {#the-audit-recipe-what-did-this-run-actually-do}

The queries that reconstruct a run's story without application logs: see
[Auditing a run](workflows/operations.md#auditing-a-run-from-the-rows).

### Retention coupling {#the-retention-coupling}

How the pruner stays out of a live run's way: see
[Retention of workflow tables](workflows/operations.md#retention-of-workflow-tables).

## Related guides

- [Agent fleets](agent-fleet.md): a research loop with a human approval gate,
  worked end to end.
- [Event pipelines](event-pipeline.md): a paged feed through a typed router,
  with backpressure and per-record lineage.
- [Task stacks](task-stacks.md): the everyday multi-stage pipeline and the
  operator's day.
- [DocShelf](docshelf.md): a full document-intelligence example built on
  these verbs.
- [Pattern catalog](patterns.md): which orchestrator pattern maps to which
  API here.
- [Run review, decisions, and actor lineage](run-review-and-lineage.md):
  inspecting runs and steps, recording decisions, reading actor lineage, and
  embedding the runs JSON router.
- [Cancellation](cancellation.md), [Retries](retries.md), and
  [Rate limiting](rate-limiting.md): the runtime policies a step inherits.
- [Alert runbooks](runbooks.md): what to do when a workflow alert fires.
