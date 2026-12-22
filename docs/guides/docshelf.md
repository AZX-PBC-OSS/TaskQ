# DocShelf: a document pipeline built on workflows

DocShelf is a worked example in `examples/docshelf/`. Documents arrive from an
upload feed, each document is chunked and extracted through a mock extraction
API that flakes, stalls, and hangs on schedule, large documents spawn child
flows for expensive sub-analyses, results aggregate per document, documents are
routed by class (contracts to summaries, invoices to the ledger, unknown to
quarantine), and the shelf publishes a digest. A nightly re-index runs on a
cron schedule with a durable cursor, so only new documents are processed.

Everything external is mocked at the boundary; the TaskQ machinery is real:
real Postgres, real rows, real worker processes, and SIGKILL in the crash
scenarios.

This page is the build-through, in the order an adopting team would need it.

## The five-minute tour

A miniature of DocShelf's extraction map: documents in, the mock API per
chunk, an aggregate out.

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


# The mock runs with adversity off here; the scenarios use the recorded
# profile (flake 20 percent, timeouts 7 percent).
API = MockExtractionAPI(AdverseDynamics(extract_flake_rate=0.0, extract_timeout_rate=0.0))


async def feed(ctx: StepContext) -> list[DocPayload]:
    return [
        DocPayload(doc_id=f"mini-{i}", content=f"the text of document {i} " * 9) for i in range(3)
    ]


async def extract_doc(ctx: StepContext, doc: DocPayload) -> list[ExtractedChunk]:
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
def docshelf_mini() -> Promise[Shelf]:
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

Output on a fresh schema:

```
terminal: {'tokens': 846, 'extracted': 18}
```

The map's item is the document, not the chunk. That is the first scaling
lesson: a 500-document batch chunks to roughly 2300 chunks, and a join over
more than 1000 parents is refused. Mapping over documents fans 500 children
and runs the per-chunk mock calls inside each item. The full example also
memoizes successful extractions through `ctx.substep`; because a replay
returns decoded ledger JSON (`object`), the body validates it back into
`ExtractedChunk`. This miniature calls the mock directly.

## The pieces, and what each one bought

| Piece | Where DocShelf uses it | What the scenarios show |
| --- | --- | --- |
| The map | `map_source(ingested, extract_doc_chunks)` over documents | The happy path: 50 documents, with real overlap measured from the rows |
| The fan-in | The map's derived join (`ingest.join`) | The flake scenario: 2335 chunks collected, nothing lost |
| The typed route | `route(classified, {ContractDoc: ..., InvoiceDoc: ..., UnknownDoc: ...})` | Each document class ran only its branch |
| The child flow | `run_sub_analyses` creates one child run per large document and waits on one typed batch hold | The slot rule measured on a one-slot worker |
| The slot rule | The hold is a row, so the parent's slot releases while children run | Children's 1 to 3 second executions happen inside the parent's hold window |
| The collect | The child's `map_source(..., on_failure="collect")` | A poisoned document's failure arrives in the parent's typed failure branch |
| The substep ledger | `ctx.substep(f"chunk:{idx}", ...)` | Zero double extractions across a SIGKILL |
| The cross-run cache | `step(reprocess_doc, ..., cache=True)` | The hit row names the producing run, and the API is not called again |
| The durable timer | `cron(...)` plus the tick actor | The fire happens no earlier than `next_fire_at` |
| The durable cursor | `advance_cursor`'s GREATEST update | Only the increment is reprocessed; the cursor never rewinds |
| The typed result | `FlowRunner.result(...)` returns decoded JSONB (`object \| None`), validated as a `ShelfDigest` | Every scenario's final assertion |

## Child flows in full

Subflows are typed: `await ctx.spawn_flow(name, input=..., result=ChildResult)`
returns a `ChildHandle[ChildResult]`, and `await handle.wait()` returns a closed
union of `ChildOk`, `ChildFailed`, `ChildCancelled`, and `Expired`.

DocShelf uses the batch variant, where N children are joined through one hold,
because the parent consumes one answer across its whole fan-out:

1. **The spawn.** The parent creates each child run with its own run key
   (`docshelf:sub:{parent}:{doc}`), so a resumed body's re-create returns the
   same child.
2. **The wait.** The parent waits once on a typed hold, so its worker slot is
   released while the children run.
3. **The delivery.** Each child's tail records its typed outcome durably, and
   the last tail to record assembles the batch and resolves the parent's hold.
   The resolve's compare-and-set makes the delivery exactly once.
4. **The failure branch.** A child's absorbed failure rides the same delivery as
   a typed `SubFailed`, so the digest names the failed child. An expired hold
   arrives as `Expired`.
5. **The link.** A raw `create_flow` child records no lineage unless the caller
   stamps it, so DocShelf records the parent-child link in its own table.
   `ctx.spawn_flow` stamps both directions for you: the parent node's
   `metadata.child_flows` receipt and the child root's `parent_flow_id`,
   `parent_node_id`, and `parent_step_key`, both shown in the run explorer.

A hold's identity includes the map index, so concurrent per-item holds on one
node key are individually addressable and resolvable. DocShelf keeps one batch
hold and one resume because the parent consumes one batch answer.

## Running the scenarios

TaskQ requires PostgreSQL 18.6 or newer, and `taskq migrate up` refuses an
older server before running any migration. The same floor applies here.

```bash no-exec - a local Postgres and the example's suite
docker run -d --name docshelf-pg -e POSTGRES_PASSWORD=taskq \
  -e POSTGRES_DB=taskq -p 5804:5432 postgres:18.7 -c max_connections=1000 -c fsync=off
export DOCSHELF_PG_DSN=postgresql://postgres:taskq@localhost:5804/taskq
uv run pytest examples/docshelf/tests -q --timeout=1200
```

What the suite covers:

- **The happy path** (50 documents): every document in exactly one branch, the
  fan-out's effective concurrency above 2, child runs linked, the digest
  published once.
- **The flake scenario** (500 documents, 5 pages): 2335 chunks and 3140
  extraction attempts, with injected transient failures and timeouts; 586
  chunks retried, at most 6 attempts on one chunk, no document lost, and no
  double extraction.
- **The route scenario**: each document's element ran only its class's branch.
- **The child scenario**: on a one-slot worker, children ran inside the
  parent's hold window, and the poisoned child's failure landed in the parent's
  typed failure branch.
- **The crash scenarios**: SIGKILL during the extraction fan-out and during the
  child join. The restart resumed with nothing lost and nothing duplicated.
- **The timer and cursor scenario**: the tick enqueued at or after
  `next_fire_at`, a worker was killed mid-wait, the fire happened once, and the
  second pass processed only the increment.
- **The duplicate-feed scenario**: a re-delivered batch returned the same run
  and processed zero documents.
- **The cache scenario**: the re-run's node row named the producing run, and
  the mock API's call count did not move.
- **The faces scenario**: the admin's run stream captured live, mid-run and at
  terminal, with the child runs rendered on the explorer.
- **The chaos suite**: repeated flake-plus-SIGKILL iterations at different kill
  delays, with every invariant holding.

## Where the limits are

- **Subflows are typed, and DocShelf still joins one batch hold.**
  `ctx.spawn_flow(..., result=Model)` is the per-child typed join; the batch
  pattern here is for a parent that consumes one answer across its fan-out.
- **`drive(until="held")` stops at the first hold.** The in-process driver
  returns as soon as any node holds, while sibling map children may still be
  running. Scenarios that need each concurrent child's hold driven separately
  use real worker processes.
- **The route join has one consumer, and the feed pages sequentially.**
  `publish_digest` is that consumer, and `deliver_batch` pages large deliveries
  at 100 documents per page, waiting for each page's run to reach a terminal
  state before starting the next. Concurrent multi-page route joins under a
  multi-worker fleet have not been proven free of an ordering race when a
  downstream consumer resolves join arguments, so sequential page delivery is a
  deliberate safeguard.
- **The 1000-parent fan-in bound is real for chunk-level maps.** Map over
  documents, not chunks. `child_driven=True` lifts the bound when a join truly
  needs more parents, and partitioning the map remains the better answer.

The durability story is the point: the crash scenarios resume cleanly, the
substep ledger makes a replayed body's extractions free, and the route's
totality check refuses a non-total graph at compile time.
