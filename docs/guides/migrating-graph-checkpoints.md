# Migrating from a graph-checkpoint runtime

If your agent loops run on a state-graph framework with an `interrupt()` and a
checkpointer beside the process, the port is mechanical and the checkpoint
layer disappears. The interrupted node becomes a row, the resume becomes one
typed resolve, and durability is the database you already run.

## The feature map

| What you use today | The equivalent here | Where to read more |
| --- | --- | --- |
| `StateGraph`, `add_node`, string edges | `@app.workflow` plus `step(...)`: promise arguments are the edges, and the type rules refuse mismatches at compile | [The wiring](task-stacks.md#the-wiring) |
| A node function over a shared state dict | A step body `(ctx, params: Model) -> result` with typed pydantic payloads, so an undeclared key cannot vanish between hops | [What a body receives](workflows/building-flows.md#what-a-body-receives) |
| Conditional edges and `Command(goto=...)` | A typed branch: the body returns a union and the consumer matches it with `case _: assert_never(...)` | [The typed route](event-pipeline.md#the-typed-route) |
| `interrupt()` and `Command(resume=...)` | A hold: `ctx.wait_signal(...)`, resumed by one idempotent `HitlClient.resolve(hold_id, decision)` | [Human approvals](workflows/hitl-and-timers.md) |
| `MemorySaver` or an in-process checkpointer | Deleted. The step ledger and the node rows are the persistence: crash-safe, queryable, and nothing dies with the pod | [Reliability and idempotency](workflows/reliability.md) |
| Thread replay and resume from a checkpoint | The body replays from the top, and the ledger returns the recorded results, so side effects happen once across attempts | [What a deploy does to a held run](agent-fleet.md#what-a-deploy-does-to-a-held-run) |
| `Send` for dynamic map-reduce | `map_source`, with a runtime-sized fork and an exactly-once join | [Fan-out and reduce](workflows/building-flows.md#fan-out-and-reduce) |
| Time travel and a visual debugger | The admin run explorer, whose timeline is rebuilt from rows | [The admin run explorer](workflows/operations.md#the-admin-run-explorer) |
| Deterministic replay | Not the model here: status is re-derived from rows, and bodies may use `random`, wall-clock time, and threads | [Auditing a run](workflows/operations.md#auditing-a-run-from-the-rows) |

## The worked port

The pattern most teams migrate first is a document pipeline: enrich a document,
have a human approve the publish, then finish.

```python
import asyncio

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.settings import TaskQSettings
from taskq.workflows import (
    Expired,
    FlowRunner,
    HitlClient,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)


class DocIn(BaseModel):
    doc_id: str


class PublishApproval(BaseModel):
    verdict: str  # "approve" or "reject"
    note: str = ""


async def enrich_body(ctx: StepContext, params: DocIn) -> dict[str, str]:
    return {"enrichment": f"enriched({params.doc_id})"}


async def review_body(ctx: StepContext, enriched: dict[str, str]) -> dict[str, str]:
    # The hold: the slot releases, and a pod restart changes nothing because
    # the approval is a row. The resume delivers the typed payload or Expired.
    outcome = await ctx.wait_signal(PublishApproval, timeout_s=86400.0)
    match outcome:
        case PublishApproval() as decision:
            return {"verdict": decision.verdict}
        case Expired():
            return {"verdict": "expired"}


app = WorkflowApp()


@app.workflow("doc_ingest")
def doc_ingest() -> Promise[dict[str, str]]:
    enriched = step(enrich_body, DocIn(doc_id="d1"), key="enrich")
    reviewed = step(review_body, enriched, key="review")
    return build(reviewed)


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)

    runner = FlowRunner(app.get("doc_ingest"), pool, schema)
    flow_id = (await runner.create_flow(input=DocIn(doc_id="d1"))).flow_id
    await runner.drive(flow_id, until="held")  # the run pauses as a row

    hitl = HitlClient(pool, schema=schema)
    holds = await hitl.list(run=flow_id)
    result = await hitl.resolve(holds[0].hold_id, {"verdict": "approve", "note": "ship it"})
    print(f"resolve: {result.status}")

    await runner.drive(flow_id, until="terminal")
    print(f"result: {await runner.result(flow_id)}")


asyncio.run(main())
```

Output on a fresh schema:

```
resolve: delivered
result: {'verdict': 'approve'}
```

What disappears: the in-memory checkpoint store, its TTL eviction, the session
lock, and the resume protocol each client used to re-implement. What replaces
them: one hold row and one resolve by id.

The dynamic fan-out port is the same small move: replace `Send` with
`map_source` and the join semantics come with it.

## What does not map

| Capability | What exists here | The honest state |
| --- | --- | --- |
| Multi-key state channels with per-key reducers | The loop carry: a single-channel value, frozen at spawn and advanced once per iteration | A known gap. The carry covers the common case; multi-key merges are author-written single-transaction updates |
| Token-level streaming mid-step | The progress and stream channels plus the SSE faces | Composes today; a token stream belongs to the embedding app |
| An agent loop inside a node (message turns, tool calls) | Keep your agent runtime inside a step; TaskQ owns the durable graph around it | The documented boundary; the two layers compose |
| Arbitrary mid-graph jumps | The loop's `Done` and `Refine` control union | Deliberate: an unchecked cycle is the failure mode this design declines |

## Why the checkpoint layer can go

A graph runtime whose state lives beside the process loses every in-flight
session on restart, and each client then re-implements the resume sequence:
poll for the interrupt, fetch the state, send the resume value, handle the
races.

Here the interrupted node is a row. The restart contract belongs to the
engine, not to your application: the process that resumes needs only the run
id. That is the whole difference, and it is why the migration mostly deletes
code.
