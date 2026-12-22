# Event pipelines

An event pipeline takes an open-ended feed of records (pages, messages,
sensor readings), routes each record through some processing, and reports what
happened to every record. Four properties decide whether it is production
ready:

1. The feed is unbounded, and a crash mid-page must not skip or double-process
   a record.
2. A fast source must not outrun its workers without a bound.
3. Every record's outcome is visible, including the failures.
4. A failed record never causes its siblings to re-run.

The pieces that answer them: the emit transaction with its cursor checkpoint,
a declared in-flight bound, the typed route with a totality check, and
per-item retry budgets. The worked example is `examples/workflows.py`.

## The cursor: one page, one transaction

A streaming source is a paged generator. Each page commits its children, their
edges, and a cursor in one transaction:

```python no-exec - excerpt from examples/workflows.py
async def source_body(ctx: Any) -> None:
    from taskq.workflows.chain import chain_start

    for ordinal, doc_id in enumerate(DEMO_DOCS):
        child = chain_start(SCREEN_CHAIN, doc_id, map_index=ordinal, trace_id=doc_id)
        await ctx.emit_batch([child], cursor={"page": 0, "doc": doc_id})
```

The contract is the Kafka consumer's committed offset, in your own database.
A kill between pages leaves the cursor at the last committed page. The resume
continues from there and re-emits exactly the lost page: nothing before it
re-runs, because the emitted children's ledger identity rejects duplicates,
and nothing after it is skipped.

`chain_start` stamps two fields per record: `map_index`, the per-record slot
that makes two records' children two rows with two ledger keys, and
`trace_id`, the lineage id carried by every row of that record's route, so one
query shows the whole route.

A resume that re-emits a committed page, or pages at a different width, fails
with a named error instead of corrupting the history. You find out at the
resume, not in the aggregates later.

## A runnable pipeline

This example emits three records, routes each by outcome, and prints every
record's terminal row.

```python
import asyncio
import enum

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.settings import TaskQSettings
from taskq.workflows import (
    DONE,
    Chain,
    FlowRunner,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
)

_CORPUS: dict[str, str] = {"a": "text a", "b": "", "c": "text c"}


class ScreenOutcome(enum.Enum):
    READABLE = "readable"
    UNREADABLE = "unreadable"


class IndexOutcome(enum.Enum):
    OK = "ok"


class DeadOutcome(enum.Enum):
    FILED = "filed"


async def screen_body(ctx: StepContext, item: str) -> ScreenOutcome:
    return ScreenOutcome.READABLE if _CORPUS.get(item) else ScreenOutcome.UNREADABLE


async def index_body(ctx: StepContext, item: str) -> IndexOutcome:
    return IndexOutcome.OK


async def dead_body(ctx: StepContext, item: str) -> DeadOutcome:
    return DeadOutcome.FILED


CHAIN = Chain(
    name="screen-chain",
    start="screen",
    actor="wf-demo-screen",
    queue="demo-screen",
    steps={
        "screen": Step(
            body=screen_body,
            outcomes=ScreenOutcome,
            route=Route(
                {
                    ScreenOutcome.READABLE: "index",
                    ScreenOutcome.UNREADABLE: "dead_letter",
                }
            ),
        ),
        "index": Step(
            body=index_body,
            outcomes=IndexOutcome,
            route=Route({IndexOutcome.OK: DONE}),
        ),
        "dead_letter": Step(
            body=dead_body,
            outcomes=DeadOutcome,
            route=Route({DeadOutcome.FILED: DONE}),
        ),
    },
)


async def source_body(ctx: StepContext) -> None:
    from taskq.workflows.chain import chain_start

    for ordinal, record in enumerate(_CORPUS):
        child = chain_start(CHAIN, record, map_index=ordinal, trace_id=record)
        await ctx.emit_batch([child], cursor={"page": 0, "record": record})


app = WorkflowApp()


@app.workflow("screen_router")
def screen_router() -> Promise[None]:
    return build(chain_source(CHAIN, source_body, key="screen_source"))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)

    runner = FlowRunner(app.get("screen_router"), pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id, until="terminal")

    # Every record's terminal outcome is a row, traceable by trace_id.
    rows = await pool.fetch(
        f'SELECT trace_id, step_key, status FROM "{schema}".jobs '
        "WHERE trace_id IN ('a', 'b', 'c') AND (metadata->>'flow_id')::uuid = $1 "
        "ORDER BY id",
        flow_id,
    )
    for row in rows:
        print(f"{row['trace_id']}: {row['step_key']} -> {row['status']}")


asyncio.run(main())
```

Output on a fresh schema:

```
a: screen -> succeeded
b: screen -> succeeded
c: screen -> succeeded
a: index -> succeeded
b: dead_letter -> succeeded
c: index -> succeeded
```

Record `b` had no readable text and took the dead-letter branch. Its siblings
were unaffected.

## The typed route

A chain is declared once and instantiated per record. Each step's body returns
a typed enum outcome, and a `Route` maps each outcome to the next step or to
`DONE`:

```python no-exec - excerpt from examples/workflows.py
SCREEN_CHAIN = Chain(
    name="doc-screen-chain",
    start="screen",
    actor="wf-demo-screen",
    queue="demo-screen",
    steps={
        "screen": Step(
            body=_screen_step_body,
            outcomes=ScreenOutcome,
            route=Route(
                {
                    ScreenOutcome.READABLE: "index",
                    ScreenOutcome.UNREADABLE: "dead_letter",
                }
            ),
        ),
        "index": Step(
            body=_index_step_body,
            outcomes=IndexOutcome,
            route=Route({IndexOutcome.OK: DONE}),
        ),
        "dead_letter": Step(
            body=_dead_step_body,
            outcomes=DeadOutcome,
            route=Route({DeadOutcome.FILED: DONE}),
        ),
    },
)
```

The totality check is what makes it safe: a route that does not cover every
outcome of its step's enum is refused at declaration, naming the missing
outcomes. At runtime, an outcome with no branch fails the step with
`RouterNotTotal`, so a record's chain dies visibly instead of a run quietly
"completing" minus one record.

A chain step forks at most one child, because there is no fan-in inside a
chain. For fan-out, use a map.

## Fan-out with a join

The batch pattern is one step producing N items, one job per item, and a join
collecting them:

```python no-exec - excerpt from examples/workflows.py
@wf_app.workflow("doc_ingest")
def doc_ingest() -> Promise[PublishReport]:
    ingested = step(
        ingest_body,
        IngestBatch(doc_ids=list(DEMO_DOCS)),
        key="ingest",
        actor="wf-demo-enrich",
        queue="demo-enrich",
    )
    enriched = map_source(ingested, enrich_item, queue="demo-enrich", max_attempts=3)
    ...
```

The shipped `examples/workflows.py` still annotates this builder
`Promise[object]` until `examples/` is swept to narrower types; the wiring's
terminal is `PublishReport`.

The map attaches to the source node, and its finalize forks the children, so
the item count is a runtime fact: a source returning 7 items creates 7 child
rows. The join key is derived (`ingest.join`), collects `list[R]`, and fires
exactly once, because a unique row records the fire.

## Backpressure

Fanning out a whole page with no bound is the unbounded-materialization
failure: 10k items become 10k rows, and only a queue-wide throttle slows it
down. The shipped answer is a declared per-workflow bound:

```python no-exec - excerpt: the bound is declared on the workflow
@wf_app.workflow("doc_screen_router", max_in_flight=6)
def doc_screen_router() -> Promise[None]:
    return build(chain_source(SCREEN_CHAIN, _screen_source_body, key="screen_source"))
```

The wiring's terminal is `Promise[None]` from `chain_source(...)`; the shipped
`examples/workflows.py` keeps `Promise[object]` here until `examples/` is
swept to narrower types.

When the bound is hit, the failure order is deliberate: observability degrades
first, correctness never. A page wider than the bound is refused outright. A
page that does not fit right now raises `EmitBackpressure` before writing
anything, and the source parks with an `awaited` ledger entry, not a failure.
A durable promotion intent wakes it when capacity frees. The run never lies and
never materialises without bound.

The default bound is 1000 rows per workflow. See
[Streaming sources and chains](workflows/building-flows.md#streaming-sources-and-chains)
for the caller-transaction variant and the rest of the emit contract.

## Progress and aggregates

Pipelines want dashboards: how far along is this window, how many records
finished.

- The state channel (`wf_node_progress`) keeps one row per node and channel,
  latest-wins, so its size is constant whatever the emission rate.
- The stream channel (`wf_node_stream`) keeps a bounded per-node ring (64 rows,
  drop-oldest with the dropped count recorded), which answers "what did it
  report at 14:32".

A map can declare a pure read-side `aggregate=` function over its children's
decoded results. It writes nothing during execution; the read face is
`read_map_aggregate(pool, wsql, flow_id, parent_id)`, exported with its
`AggregateRead` result. `parent_id` is the map or route source row's id. The
function reads all succeeded child results in id order into memory before
calling your function, so on a large map check the progress counts with
`run_display` first.

```python no-exec - excerpt: names bound by an earlier fence
from taskq.workflows import AggregateRead, keyed_display, read_map_aggregate, run_display

enriched = map_source(
    ingested,
    enrich_item,
    aggregate=lambda rows: {
        "readable": sum(1 for r in rows if isinstance(r, dict) and "text" in r)
    },
)

read: AggregateRead = await read_map_aggregate(pool, runner.wsql, flow_id, source_id)

display = await run_display(pool, runner.wsql, flow_id)
by_node = keyed_display(display)
```

Results arrive as decoded JSON values, so the example counts `Summary` results
by their `text` field rather than expecting model instances.

This is not a windowed aggregation engine. There are no tumbling or sliding
event-time windows, because there is one clock domain: the database's. The
loop, `gather`, and the read-side aggregate cover the real cases. If your
pipeline's core question is event-time semantics, that belongs in a stream
processor, upstream or beside.

## The partial-success report

When one record exhausts its retry budget, the pipeline does not fail
silently, retry everything, or drop the record. The failure is part of the
collected result, and the terminal report derives from it:

```python no-exec - excerpt from examples/workflows.py
class PublishReport(BaseModel):
    published: list[str]
    dead_lettered: list[str]
    failed: list[str]
    review_note: str = ""


async def publish_body(
    ctx: Any,
    review_note: str,
    ready: list[str],
    labels: list[str],
    enriched: list[Summary | Unreadable],
) -> PublishReport:
    published = sorted(set(ready) & set(labels))
    dead_lettered = sorted(it.doc_id for it in enriched if isinstance(it, Unreadable))
    raw = ctx.input
    batch_ids = (
        IngestBatch.model_validate(raw).doc_ids
        if raw is not None
        else [it.doc_id for it in enriched]
    )
    failed = sorted(set(batch_ids) - set(published) - set(dead_lettered))
    return PublishReport(
        published=published,
        dead_lettered=dead_lettered,
        failed=failed,
        review_note=review_note,
    )
```

Three properties, on one real run:

1. **The failed record's retry is per item.** `doc-doomed` fails its first
   attempt in `enrich_item`; the retry re-runs that child alone. The per-item
   ledger identity is what makes "alone" true at claim level rather than by
   convention.
2. **The report derives from the collect.** `dead_lettered` names the
   `Unreadable` branch, and `failed` is the residual: a document that neither
   published nor dead-lettered. A hardcoded `[]` would be a report that lies.
3. **Consumers match the union exhaustively** with `case _: assert_never(it)`,
   so a new outcome the report forgets is a type error at every consumer.

An operator reads the same story without the code: `taskq flows status
<run_id>` names the failed node, its attempt ledger, and the remedy, and the
run explorer shows the failing child under the map node, addressed by
`?map_index=N`.

## Where the limits are

- **No event-time windows.** One clock domain, deliberately.
- **A map forks all children of a page.** `max_in_flight` throttles execution,
  but the rows for an admitted page exist. Size your pages.
- **Backpressure bounds are per workflow and declared at wiring.** There is no
  global credit pool.
- **The chain router is total or refused.** There is no "route the rest
  somewhere" fallback; declare a branch for every outcome, even if it is a
  dead-letter step.
