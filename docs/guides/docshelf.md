# DocShelf — the adoption story (a document pipeline on the flow engine)

DocShelf is a WORKED ADOPTION: a document-intelligence pipeline built,
exercised, and shipped as an example (`examples/docshelf/`) — documents
arrive from an upload feed, each document chunks (the map face), each
chunk's extraction calls a flaky/slow/hanging MOCK extraction API,
documents with many chunks spawn CHILD FLOWS for the expensive
sub-analyses (spawn + join), the per-document results aggregate, the
documents branch by class (the typed route: contracts → the summary
arm, invoices → the ledger arm, unknown → the quarantine arm), and the
shelf publishes a digest. A nightly re-index runs on the durable timer
(cron) with a durable cursor (only NEW documents re-process).

Everything external is MOCKED at the boundary; the TaskQ machinery is
REAL — real Postgres, real rows, real worker PROCESSES (the crash
scenarios SIGKILL them). Its scenario suite (15 tests, the chaos suite
runs 5 iterations) passes against real workers; the measurements
(counts, retries, slot occupancy, the variance) are recorded with the
evidence runs.

This page is the BUILD-THROUGH: the shapes an adopting team needs, in
the order the team reached for them, with the constraints that bite
stated where they bite.

## The five-minute tour (runnable)

A miniature of DocShelf's extraction map: documents in, the flaky mock
API per chunk, the fan-in aggregate out. The fence runs end-to-end
against a real Postgres (the same env vars every docs fence reads):

```python
import asyncio

import asyncpg

import taskq.migrate
from examples.docshelf.mockapi import MockExtractionAPI, chunk_count
from examples.docshelf.config import AdverseDynamics
from examples.docshelf.models import ChunkRef, DocPayload, ExtractedChunk
from pydantic import BaseModel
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


class Shelf(BaseModel):
    extracted: int
    tokens: int


# The fence's mock runs with the adversity OFF (this tour shows the API
# shapes; the scenarios run the RECORDED profile — flake 20%, timeouts 7%).
API = MockExtractionAPI(AdverseDynamics(extract_flake_rate=0.0, extract_timeout_rate=0.0))


async def feed(ctx: StepContext) -> list[DocPayload]:
    # The upload feed's stand-in: three documents.
    return [
        DocPayload(doc_id=f"mini-{i}", content=f"the text of document {i} " * 9) for i in range(3)
    ]


async def extract_doc(ctx: StepContext, doc: DocPayload) -> list[ExtractedChunk]:
    # THE MAP'S ITEM = one document; its chunks call the mock API
    # (flaky ~20%, slow 30-200 ms, hanging ~7% — the recorded profile).
    n = chunk_count(doc.doc_id, doc.content)
    out = []
    for idx in range(n):
        out.append(
            await API.call(
                ChunkRef(
                    doc_id=doc.doc_id,
                    idx=idx,
                    text=f"{doc.content} [part {idx + 1}/{n}]",
                    chunk_key=f"{doc.doc_id}:{idx}",
                ),
                ctx.attempt,
            )
        )
    return out


async def aggregate(ctx: StepContext, extracted: list[list[ExtractedChunk]]) -> Shelf:
    flat = [c for chunks in extracted for c in chunks]
    return Shelf(extracted=len(flat), tokens=sum(c.tokens for c in flat))


app = WorkflowApp()


@app.workflow("docshelf_mini")
def docshelf_mini() -> Promise[object]:
    docs = step(feed, key="feed")
    extracted = map_source(docs, extract_doc)
    return build(step(aggregate, extracted, key="aggregate"))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)
    outcome = await run(app.get("docshelf_mini"), pool, schema)
    print(f"{outcome.outcome}: {outcome.result}")
    await pool.close()


asyncio.run(main())
```

Verified output (this guide's capture, on a fresh schema):

```
terminal: {'tokens': 846, 'extracted': 18}
```

The map's item is the DOCUMENT — not the chunk. That is the first scale
lesson: a 500-doc batch chunks to ~2300 chunks, and a join over more
than 1000 parents is refused (`FanInBoundExceededError`; a
runtime-cardinality map fails at its fork) — `map_source` over the
documents fans 500 children and the per-chunk mock calls run INSIDE
each item. The full example memoizes successful extractions through
`ctx.substep`; the miniature above calls the mock directly.

## The shapes, and where each one earned its keep

| shape | where DocShelf uses it | the scenario that proves it |
| --- | --- | --- |
| the map face | `map_source(ingested, extract_doc_chunks)` — the map over documents | the happy path: 50 docs → the fan-out's overlap measured from the rows |
| the fan-in | the map's derived join (`ingest.join`) | the flake scenario: 2335 chunks, all collected, nothing lost |
| the typed route | `route(classified, {ContractDoc: ..., InvoiceDoc: ..., UnknownDoc: ...})` | the route scenario: each class ran ONLY its arm |
| the child flow | `run_sub_analyses` spawns `docshelf_sub_analysis` per large doc via `FlowRunner.create_flow` + waits on ONE typed batch hold | the child scenario: the slot law MEASURED on a one-slot worker |
| the slot law | the hold is a row: the parent's slot releases while the children run | the child scenario's overlap: the children's 1-3 s executions INSIDE the parent's hold window |
| the collect | the sub flow's `map_source(..., on_failure="collect")` — the poison's failure fans in as the typed `FailureInfo` | the child scenario: the child's terminal failure DELIVERED into the parent's typed failure arm |
| the substep replay ledger | `ctx.substep(f"chunk:{idx}", ...)` — the SIGKILL's re-run REPLAYS the recorded extractions | the crash scenarios: zero double-extraction across a SIGKILL |
| the cross-run cache | `step(reprocess_doc, ..., cache=True)` | the cache scenario: the producing run's receipt on the hit's node row; the API never re-called |
| the durable timer | `cron(...)` + the tick actor | the timer scenario: the fire no earlier than `next_fire_at` |
| the durable cursor | `advance_cursor`'s GREATEST update | the timer scenario: only the increment re-processed; the cursor never rewinds |
| the typed success receipt | `FlowRunner.result(...)` → the decoded `ShelfDigest` | every scenario's final assertion |

## The child-flow face: spawn + join, in full

Subflows are TYPED: `await ctx.spawn_flow(name, input=..., result=ChildResult)`
returns a `ChildHandle[ChildResult]`, and `await handle.wait()` returns the
closed union — `ChildOk(result=...)` (decoded into the declared model),
`ChildFailed`, `ChildCancelled`, or `Expired`. The child is a REAL flow
(its own run rows, visible on the run explorer and operable from the
CLI), and the spawn's run key makes it idempotent: a resumed body's
re-spawn ADOPTS the same child. The run-key arbiter and the cancellation
cascade cover it exactly as they cover a top-level run.

DocShelf's child face is the BATCH variant — N children joined through
ONE hold — because the parent consumes one batch answer across the whole
fan-out:

1. **The spawn** — the parent body calls `FlowRunner(child).create_flow(input=..., run_key=...)`. The run key (`docshelf:sub:{parent}:{doc}`) makes the spawn idempotent: a resumed body's re-create returns the SAME run. (`ctx.spawn_flow(...)` is the typed per-child alternative: it also creates a real child run idempotently, and returns a `ChildHandle` for the join.)
2. **The wait** — the parent waits ONCE on a typed hold (`ctx.wait_signal((SubBatchDone,), timeout_s=..., reason=...)`). The hold is a row: the worker's slot releases while the children run.
3. **The delivery** — the child flow's TAIL records its typed outcome durably (an app table, idempotent by child run); the LAST tail to record assembles the batch and DELIVERS it into the parent's hold (`HitlClient.resolve`) — the resolve's CAS makes it exactly-once ('no-op' for the loser).
4. **The failure arm** — the child's absorbed failure (the collect's `FailureInfo` on the join row) rides the SAME delivery as the typed `SubFailed`: the parent's digest NAMES the failed child — never silent. A lost child (the hold expired) is the typed `Expired` arm — also named.
5. **The link** — a raw `create_flow` child gets no lineage unless the caller stamps it (`root_metadata_extra=`), so DocShelf records the parent↔child link in its own table (`docshelf_child_runs`) for the operator's join. `ctx.spawn_flow` stamps both directions for you: the parent node's `metadata.child_flows` receipt and the child root's `parent_flow_id` / `parent_node_id` / `parent_step_key`, both rendered on the run explorer.

**The hold's identity carries the map index.** Concurrent per-item holds
on ONE node key are addressable and individually resolvable, so a
wait-per-child is safe. The example keeps ONE batch hold and ONE resume
because the parent consumes ONE batch answer (the last-assembler's CAS
delivery is exactly-once).

## The scenarios

TaskQ's support floor applies here too: PostgreSQL 18.6 or newer (the
`cloud major - 1` policy with the managed clouds' 18.6 patch level as the
enforced floor — see
[Installation: prerequisites](../getting-started/installation.md#prerequisites));
an older server or an earlier 18.x patch is refused by `taskq migrate up`
before any migration statement runs.

```bash
docker run -d --name docshelf-pg -e POSTGRES_PASSWORD=taskq \
  -e POSTGRES_DB=taskq -p 5804:5432 postgres:18.7 -c max_connections=1000 -c fsync=off
export DOCSHELF_PG_DSN=postgresql://postgres:taskq@localhost:5804/taskq
uv run pytest examples/docshelf/tests -q --timeout=1200
```

The suite's own captured receipts (from the adoption run this page
documents — 15/15 green):

- **the happy path** (50 docs): every document in exactly one arm, the
  fan-out's effective concurrency measured > 2 (the overlap is real),
  the child flows' rows linked, the digest published once.
- **the flake scenario** (500 docs, 5 pages): 2335 chunks; 3140 extraction
  attempts; **625 transient failures + 180 timeouts injected**; 586
  chunks needed a retry; max 6 attempts observed on one chunk; **0
  documents died**; zero double-extraction (the substep ledger).
- **the route scenario**: per-class records — each document's element ran
  ONLY its class's arm.
- **the child scenario**: on a ONE-slot worker the children ran INSIDE the
  parent's hold window (the measured overlap 1.2-1.8 s of a 6.2 s
  hold); the poison child's failure landed in the parent's typed
  failure arm.
- **the crash scenarios**: SIGKILL mid-extraction-fan-out AND
  mid-child-join — the restart resumed, nothing lost, nothing
  duplicated (zero re-extracted chunks).
- **the timer + cursor scenario**: the tick enqueued at/after
  `next_fire_at`; a worker killed mid-timer-wait; the fire happened
  once; the second pass processed ONLY the increment (3 of 15); the
  cursor never rewound.
- **the duplicate-feed scenario**: the re-delivered delivery returned the
  SAME run; the overlapping re-delivery processed ZERO documents; the
  register held each document exactly once.
- **the cache scenario**: the re-run's node row named the PRODUCING run;
  the mock API's call count did not move.
- **the faces scenario**: the admin's run SSE captured live (mid-run +
  terminal); the run pages + the child runs rendered on the explorer.
- **the chaos suite**: 5 iterations of flake+SIGKILL at a different
  kill delay each — every iteration's invariant held; the honest
  variance: the walls ran 10-65 s, the injected flakes 25-59 and the
  timeouts 6-17 per iteration, zero re-extractions.

## Where the limits are (honest)

- **Subflows are typed, and DocShelf still joins one batch hold.**
  `ctx.spawn_flow(..., result=Model)` is the per-child typed join; the
  batch shape this page builds — N `create_flow` children waited on by
  ONE typed hold — is the design for a parent that consumes ONE answer
  across its whole fan-out.
- **`drive(until="held")` stops at the first hold.** The in-process
  driver returns as soon as ANY node holds, while sibling map children
  may still be mid-flight; a scenario that needs every concurrent
  child's hold driven individually runs real worker processes, the
  fleet mode the crash scenarios use.
- **The route join has one consumer, and the feed pages sequentially.**
  `publish_digest` is the route join's single consumer, and `deliver_batch`
  pages large deliveries (100 documents per page) and waits for each page's
  run to reach terminal before launching the next. While the in-process
  driver handles large route fans cleanly, concurrent multi-page route joins
  under a multi-worker fleet have not been proven free of a dispatch-before-
  terminal ordering race when a downstream consumer resolves join arguments;
  keeping sequential page delivery is a deliberate fleet-ordering safeguard
  rather than casual ceremony.
- **The 1000-parent fan-in bound is real for chunk-level maps.**
  `map_source`'s children are the documents, never the chunks;
  `child_driven=True` lifts the bound when one join genuinely needs
  more parents (the fire counts terminal children from the edge
  ledger), and partitioning the map stays the preferred shape.

The durability story is the point: the crash scenarios' resume is
clean, the substep ledger makes a replayed body's extractions free, and
the route's totality fence refuses a non-total graph at compile time.
