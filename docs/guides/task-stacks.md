# Task stacks

A task stack is the everyday pattern: ingest, enrich, review, publish. Some
steps fan out over items, one step needs a human, and an operator has to be
able to answer "where is run X and what happens next" without reading code.

Three rules hold it together:

1. A workflow node is a `jobs` row, so there is one task system, one claim
   path, and one operator surface.
2. The run's status is derived from its rows, so there is no status column to
   go stale.
3. The typed wiring rejects a producer/consumer mismatch before any run exists.

## A complete stack

Three stages with a map in the middle, created and driven in one call:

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


async def ingest_body(ctx: StepContext, params: Batch) -> list[str]:
    return params.doc_ids or ["doc-1", "doc-2", "doc-3"]


async def enrich_item(ctx: StepContext, doc_id: str) -> Enriched:
    return Enriched(doc_id=doc_id, text=f"the text of {doc_id}")


async def publish_body(ctx: StepContext, enriched: list[Enriched]) -> Report:
    return Report(published=sorted(e.doc_id for e in enriched))


app = WorkflowApp()


@app.workflow("doc_pipeline")
def doc_pipeline() -> Promise[Report]:
    ingested = step(ingest_body, Batch(), key="ingest")
    enriched = map_source(ingested, enrich_item)  # the join: ingest.join
    return build(step(publish_body, enriched, key="publish"))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)

    compiled = app.get("doc_pipeline")
    # One call: create, drive, and decode the result.
    outcome = await run(compiled, pool, schema, input=Batch(doc_ids=["doc-1", "doc-2", "doc-3"]))
    print(f"claim={outcome.claim.kind} outcome={outcome.outcome} result={outcome.result}")

    # The same key twice is one run; a finished run's key is not reused.
    again = await run(compiled, pool, schema, input=Batch(doc_ids=["doc-1"]), key="doc-slot-1")
    print(f"first key use: claim={again.claim.kind}")
    rerun = await run(compiled, pool, schema, input=Batch(doc_ids=["doc-1"]), key="doc-slot-1")
    print(f"terminal replay: claim={rerun.claim.kind} status={rerun.claim.status}")


asyncio.run(main())
```

Output on a fresh schema:

```
claim=created outcome=terminal result={'published': ['doc-1', 'doc-2', 'doc-3']}
first key use: claim=created
terminal replay: claim=existing-terminal status=succeeded
```

## The wiring

The promise you pass to a step is the edge. Pass two promises and the step has
two parents, which makes it a join:

```python no-exec - excerpt from examples/workflows.py
barrier = gather([summaries, entities], on_failure="fail_closed")
collected_labels = gather([labels], on_failure="collect")
sink(routed)

review = loop(
    "review",
    review_iteration,
    initial=0,
    max_iterations=3,
    budget_s=3600.0,
    on_exhausted="escalate",
    gates=(REVIEW_GATE,),
)
published = step(
    publish_body,
    review,
    barrier,
    collected_labels,
    enriched,
    key="publish",
    actor="wf-demo-publish",
    queue="demo-publish",
)
return build(published)
```

The compile checks the graph. A consumer's parameters must match what its
producers declare: a single model producer feeds the parameter directly, and a
list parameter is fed by a join. A mismatch fails with
`E5-incompatible-consumer` before any run exists. Dangling promises and waits
with no deadline are named too, and the same module always compiles to the same
graph.

`actor=` and `queue=` place each step. Map children inherit the source's
actor unless the map declares a queue.

`sink(routed)` declares fire-and-forget: a result nobody reads is still checked
and still runs. Without `sink`, an unconsumed promise is a compile error.

## Retries and per-item isolation

Every step has its own retry ladder (`max_attempts`), and a map child's retry
is scoped to that child. A failed child re-runs alone; its siblings and every
succeeded item are untouched, because the step ledger discriminates children by
`map_index`.

```python no-exec - excerpt from examples/workflows.py
async def enrich_item(ctx: Any, doc_id: str, deps: EnrichClient) -> Summary | Unreadable:
    # Armed on the first attempt only: the ladder re-runs this child alone.
    if doc_id == "doc-doomed" and ctx.attempt < 2:
        raise RuntimeError("the demo's armed transient failure (doc-doomed)")
    text = deps.fetch(doc_id)
    if text is None:
        return Unreadable(doc_id=doc_id, reason="missing from the source")
    return Summary(doc_id=doc_id, text=text)
```

`ctx.attempt` is the attempt ordinal, which a crash reclaim and a hold resume
also advance. The ladder counts only failed attempts, not crashes. A lease
reclaim re-runs the attempt without spending the ladder, because an
infrastructure fault is not a body failure. The retry policy details live in
[Retries](retries.md); the workflow adds per-item isolation and the rule that a
child's retries never fire the join early.

## Idempotency

Two mechanisms cover two different duplicate cases:

- **The run key deduplicates concurrent triggers.** Two callers racing one key
  (a double-clicked submit, a redelivered cron tick) get one run; the loser
  receives the winner's id and the `existing-running` verdict.
- **The enqueue idempotency key deduplicates later submissions.** A job
  enqueued with `idempotency_key` inside an `idempotency_scope` is an upsert,
  so a re-submission after a crash or after a terminal state does not double
  the work.

```python no-exec - excerpt: the trigger path used by examples/workflows.py
async def trigger_run(pool: asyncpg.Pool, schema: str, run_key: str | None = None) -> RunClaim:
    runner = FlowRunner(wf_app.get("doc_ingest"), pool, schema)
    return await runner.create_flow(input=IngestBatch(doc_ids=list(DEMO_DOCS)), run_key=run_key)
```

The three verdicts map directly to an API contract: `created` and
`existing-running` answer 202, and `existing-terminal` answers 409 because a
finished run's key is never reused.

Inside a body, `ctx.substep("name", fn)` records its result and replays it on a
later attempt. The record is keyed on the calling node execution (its job row,
plus the loop iteration when there is one) and the name, not on the attempt.
A replay returns decoded ledger JSON (`object`), so validate with
`Model.model_validate(...)` when the body needs a model. `idempotent=False`
opts a call out. See [Substeps](workflows/reliability.md#substeps) for the
collision rules.

## The human gate in the middle

An approval step is a hold: the run parks as a row, the worker's slot releases,
a loop's budget pauses, and one typed resolve resumes it.

```python no-exec - excerpt from examples/workflows.py
async def review_iteration(ctx: StepContext, carry: int) -> Done[str] | Refine[int]:
    outcome = await ctx.wait_signal(
        (ReviewDecision,), timeout_s=7 * 24 * 3600.0, reason="editorial review (the demo)"
    )
    match outcome:
        case ReviewDecision() as decision:
            if decision.verdict == "approve":
                return Done(decision.note)
            return Refine(carry + 1)
        case Expired():
            return Done("the review expired, shipping with what we have")
```

Declaring the gate in the wiring (`gates=(REVIEW_GATE,)`) makes the hold
visible at compile time: the graph renders it, the admin's Resolve form knows
the payload, and `taskq flows resolve` validates against the declared models
before any row moves.

The full pattern, including the approval board and the kill-storm behavior, is
in [Agent fleets](agent-fleet.md).

## The operator's day

```bash no-exec - the operator's verbs (a shell session)
taskq flows list --limit 20        # recent runs with derived status
taskq flows status <run_id>        # what happened, what it waits on, what happens next
taskq flows holds <run_id>         # what this run waits on
```

Each answer names its evidence, and a stuck finding names its remedy:
`taskq flows resolve <hold_id> '<json>' --app yourapp.workflows:app` or
`taskq flows retry <run_id> <node>`. Write verbs record an audit row with the
principal; read verbs are safe mid-incident.

The run explorer at `/admin/workflows/{run_id}` shows the graph, the paths
taken, the failure badge, the held node in amber, and map children addressed by
`?map_index=N`. Its timeline is built from rows, so it also works after the
run finished.

Queue levers: `taskq queues depth`, `list`, `set-mode`, and `set-max-concurrent`
(the last commits a strict fleet-wide cap and its slot bucket in one
transaction; shrinking it marks surplus slots `draining`). `taskq job
cancel-where` is the bounded bulk stop, and `taskq doctor` reports named
refusals.

The shipped alerts cover the common failures: `TaskQQueueDepthHigh` for a
starved or misrouted queue, `TaskQRunningLeaseExpired` for a kill storm,
`TaskQFailedJobRateHigh` and `TaskQRetryRateHigh` for a body gone bad, and
`TaskQAbandonedJobs` for failures nobody consumed. Each has a section
in [Alert runbooks](runbooks.md) with its confirmation query.

## Where the limits are

- **Subflows are typed.** `await ctx.spawn_flow(name, input=..., result=Model)`
  returns a `ChildHandle[Model]`, and `await handle.wait()` joins the child's
  decoded result, failure, cancellation, or expiry. Calling
  `FlowRunner.create_flow` inside a body still works and is idempotent through
  the run key, but it records no parent-child lineage unless you stamp it.
- **The saga surface is not built.** Compensation steps are hand-rolled; the
  ledger and the cancel cascade's reverse walk are the existing precedent.
- **Dynamic control flow lives in the loop's typed union** (`Done`/`Refine`),
  not in an imperative jump. An unchecked cycle is the failure mode this design
  declines.
