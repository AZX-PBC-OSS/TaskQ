# The doc-ingest pipeline: workflows in one graph

A document-ingestion pipeline: documents arrive, get enriched, pass an
editorial review, and publish, with the failures reported instead of swallowed.
This page is the copy-paste version of that graph. The repository's `examples/`
directory runs the same wiring live, with the admin's run explorer attached.

If you are new to the engine, read [Workflows](../guides/workflows.md) first
for the verbs and joins, then come back here for a full graph.

## Prerequisites

Install the `fastapi` extra, because the example's resolve path writes its
audit row through the admin surface:

```bash
uv pip install "taskq-py[fastapi]"     # or: uv add "taskq-py[fastapi]"
```

The example's `main()` drives a real Postgres. Before copy-pasting, set these
variables:

```bash
export TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq
# Required. The example stops with a named error without it. Any reachable
# Postgres 18.6 or newer works:
#   docker run -d -p 5432:5432 -e POSTGRES_USER=taskq -e POSTGRES_PASSWORD=taskq \
#     -e POSTGRES_DB=taskq postgres:18-alpine

export TASKQ_SCHEMA_NAME=fence_first_hour
# Optional, defaults to "taskq". A fresh schema is the disposable first hour:
# the example migrates it on start, and you can drop it afterwards.

export TASKQ_QUEUES=enrich,cpu,io,classify
# Optional. The example's four placement queues. The in-process driver runs
# every body regardless, but declaring the queues keeps validate() at zero
# findings: the zero-warning budget counts warnings too, and a queue no worker
# may listen on is W2-unknown-queue.
```

Without a configured DSN the example stops at the named error instead of an
interpreter traceback.

## The graph

The example exercises nine parts of the authoring surface in one workflow:

1. A fork of N enrichment jobs across three queues.
2. A per-item map with a collect: 13 items (12 readable plus one unknown id)
   fan in as one collected list, and the partial result is carried forward.
3. A human approval hold with a typed payload (`ReviewDecision`).
4. A retry ladder with per-item isolation: a failed item re-runs alone, and
   `max_attempts` is declared on the map.
5. A barrier join with both failure policies in one graph: `fail_closed` over
   the required path and `collect` over the classifiable one.
6. A budget-capped loop around the held approval, where the budget pauses while
   a human reviews.
7. Union routing: `Summary | Unreadable` consumed with `match` and
   `assert_never`, so a missing branch is a type error.
8. A typed terminal payload: the run ends in a `PublishReport` derived from the
   collected results, with the dead letters named.
9. A cron-fired nightly refresh where the cron slot is the run key, so the same
   slot twice produces one run.

```python
import asyncio
from typing import assert_never

import asyncpg
from pydantic import BaseModel

from taskq.settings import TaskQSettings
from taskq.workflows import (
    Done,
    Expired,
    FlowRunner,
    HitlClient,
    Promise,
    Refine,
    StepContext,
    WorkflowApp,
    build,
    gather,
    loop,
    map_source,
    sink,
    step,
)
from taskq.workflows.api import GateDecl


# ── the payload contract (the typed doors' shapes) ──────────────────────


class IngestBatch(BaseModel):
    doc_ids: list[str]


class Summary(BaseModel):
    doc_id: str
    text: str


class Unreadable(BaseModel):
    doc_id: str
    reason: str


class ReviewDecision(BaseModel):
    verdict: str  # "approve" | "reject"
    note: str = ""


class PublishReport(BaseModel):
    """Shape 8 — the TYPED TERMINAL VERDICT: the run cannot look healthy
    while the work was wrong. The report DERIVES from the run's own
    collect (the envelope is the truth) — the dead letters NAMED, the
    failed chains the batch's residual. A field hardcoded `[]` here
    would be a report that lies by construction."""

    published: list[str]
    dead_lettered: list[str]
    failed: list[str]
    review_note: str = ""


# ── the bodies (one queue each — shape 1's heterogeneous placement) ─────

_DOC_SOURCE: dict[str, str] = {f"doc-{i:03}": f"the text of document {i}" for i in range(12)}

#: The batch's GHOST: a doc id the source does NOT have — the Unreadable
#: arm's LIVE demonstration. The route dead-letters it, and the terminal
#: report must NAME it (`dead_lettered == ["doc-999"]`); a report that
#: could not say this is decoration.
_BATCH = sorted(_DOC_SOURCE) + ["doc-999"]


async def ingest_body(ctx: StepContext, params: IngestBatch | None = None) -> list[str]:
    """The run's OWN input is the truth: `create_flow(input=…)`
    carries the batch and the body reads `ctx.input`. The wiring's
    declared batch below is the DEFAULT (a bare `create_flow()` still
    runs the demonstration corpus) — the caller's input is never
    ACCEPTED-AND-IGNORED: hand this flow a different batch and it
    enriches YOUR documents."""
    raw = ctx.input if ctx.input is not None else (params.model_dump() if params else None)
    return sorted(IngestBatch.model_validate(raw).doc_ids) if raw is not None else []


async def enrich_item(ctx: StepContext, doc_id: str) -> Summary | Unreadable:
    """Per-document enrichment — shape 2's map item. The UNION return is
    shape 7's type story: a document is readable, or it is NOT (named).
    `doc-999` (the batch's ghost) exercises the Unreadable arm LIVE."""
    text = _DOC_SOURCE.get(doc_id)
    if text is None:
        return Unreadable(doc_id=doc_id, reason="missing from the source")
    return Summary(doc_id=doc_id, text=text)


async def route_body(ctx: StepContext, enriched: list[Summary | Unreadable]) -> list[str]:
    """Shape 7 — the CONSUMED union: `match` + `assert_never` is the
    exhaustiveness idiom BOTH checkers reject a missing arm through.
    Deleting the `Unreadable` arm must fail the residual check. The dead
    letters ride a durable step; the router's own result is declared
    fire-and-forget (the wiring's `sink` — produced, recorded, never
    silently dropped)."""
    readable: list[str] = []
    dead: list[str] = []
    for item in enriched:
        match item:
            case Summary():
                readable.append(item.doc_id)
            case Unreadable():
                dead.append(item.doc_id)
            case _ as it:
                assert_never(it)
    if dead:
        print(f"dead-lettered: {dead}")
    return readable


def _summary_doc(item: Summary | Unreadable) -> str | None:
    """The READABLE arm's key, or None — the enrichers' own walk (the
    exhaustiveness idiom is PER-NODE: every consumer of the union
    matches it; a node that forgets an arm is a checker error)."""
    match item:
        case Summary():
            return item.doc_id
        case Unreadable():
            return None  # no text was readable — the ROUTER's verdict names it
        case _ as it:
            assert_never(it)


async def summarize_body(ctx: StepContext, enriched: list[Summary | Unreadable]) -> list[str]:
    """The summaries' keys — the readable arm ONLY (a summary exists
    only where the text was readable)."""
    return [k for it in enriched if (k := _summary_doc(it)) is not None]


async def extract_entities_body(
    ctx: StepContext, enriched: list[Summary | Unreadable]
) -> list[str]:
    """The entity pass — the second REQUIRED consumer (its own queue):
    it too runs where the text was readable; the walk is its own."""
    return [k for it in enriched if (k := _summary_doc(it)) is not None]


async def classify_body(ctx: StepContext, enriched: list[Summary | Unreadable]) -> list[str]:
    """The classifier labels EVERY document — both arms surface here
    (the MAYBE path's shape: the Unreadable id rides the labels, and
    the publish's AND-join reads them)."""
    return [_labeled_doc(it) for it in enriched]


def _labeled_doc(item: Summary | Unreadable) -> str:
    match item:
        case Summary():
            return item.doc_id
        case Unreadable():
            return item.doc_id  # the MAYBE path carries it as surfaced
        case _ as it:
            assert_never(it)


async def review_iteration(ctx: StepContext, carry: int) -> Done[str] | Refine[int]:
    """Hold inside the loop: the typed review pauses the budget while waiting
    for a decision, a reject refines, and an expired hold completes cleanly."""
    outcome = await ctx.wait_signal(
        (ReviewDecision,), timeout_s=7 * 24 * 3600.0, reason="editorial review before publish"
    )
    match outcome:
        case ReviewDecision() as decision:
            if decision.verdict == "approve":
                return Done(decision.note)
            return Refine(carry + 1)
        case Expired():
            return Done("review expired")


async def publish_body(
    ctx: StepContext,
    review_note: str,
    ready: list[str],
    labels: list[str],
    enriched: list[Summary | Unreadable],
) -> PublishReport:
    """Shape 8 — the report DERIVES, from the run's own rows (the
    envelope is the truth, never a hardcoded `[]`):
    * `dead_lettered` — the collect's Unreadable arm, NAMED (the ghost's
      doc id is in here, or the run did not happen as wired);
    * `failed` — the batch's residual: a doc that neither published nor
      dead-lettered is a chain that produced nothing (named, per-doc);
    * `published` — the barrier's fan-in DEDUPED to identities. The
      gather fans in BOTH enrichers (each covered the corpus, so the
      flatten carries every doc twice) — a document publishes ONCE, and
      the intersection with the classifier's labels is the AND-join's
      publish rule."""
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
        published=published, dead_lettered=dead_lettered, failed=failed, review_note=review_note
    )


# ── the wiring (ONE flow — the join-body rule makes that true) ──────────

app = WorkflowApp()

REVIEW_GATE = GateDecl(
    name="ReviewDecision", payload_models=(ReviewDecision,), timeout_s=7 * 24 * 3600.0
)


@app.workflow("doc_ingest")
def doc_ingest() -> Promise[PublishReport]:
    ingested = step(ingest_body, IngestBatch(doc_ids=_BATCH), key="ingest")
    # Shape 4 — the ITEM LADDER's knob, named where the ladder lives:
    # `max_attempts` on the map (each child re-runs ALONE up to this
    # bound; the siblings and the succeeded items never re-run).
    enriched = map_source(ingested, enrich_item, queue="enrich", max_attempts=3)

    # The collect's consumers: the router (dead-letters, sunk) + the three
    # enrichers (one queue each — shape 1's heterogeneous placement).
    routed = step(route_body, enriched, key="route", queue="cpu")

    summaries = step(summarize_body, enriched, key="summarize", queue="cpu")
    entities = step(extract_entities_body, enriched, key="extract_entities", queue="io")
    labels = step(classify_body, enriched, key="classify", queue="classify")

    # Shape 5 — THE WORKED DUALITY, both declarations in the wiring:
    # the summarize/entities gather is REQUIRED (a terminal failure fails
    # the barrier closed); the classification path is the MAYBE edge (the
    # barrier does not fail — the failure is surfaced in the report).
    barrier = gather([summaries, entities], on_failure="fail_closed")
    maybe_labels = gather([labels], on_failure="collect")
    sink(routed)  # THE FIRE-AND-FORGET DECLARATION: recorded, never silent

    review = loop(
        "review",
        review_iteration,
        initial=0,
        max_iterations=3,
        budget_s=3600.0,
        on_exhausted="escalate",
        gates=(REVIEW_GATE,),  # the typed door's compile visibility
    )
    # The publish consumes the collect TOO (its fourth parent): the
    # report derives from the map join's items — the dead letters named,
    # the failed chains the batch's residual (the envelope is the truth).
    published = step(publish_body, review, barrier, maybe_labels, enriched, key="publish")
    return build(published)


# Shape 9 — the CRON-FIRED NIGHTLY REFRESH (~15 lines): the schedule's
# cron-slot key IS the run key. The same slot twice produces ONE run (the
# run-key arbiter's claim); the stale-key silent-replay fossil is
# prevented by construction — the second call returns the FIRST run's id.


async def run_nightly_refresh(schema: str, pool: asyncpg.Pool, slot: str) -> str:
    """The nightly cron's arm: key = <flow>:<slot-timestamp> — run-level
    idempotency demonstrated (the same slot twice → one run). The
    caller's input IS the corpus (the body reads `ctx.input`)."""
    runner = FlowRunner(app.get("doc_ingest"), pool, schema)
    claim = await runner.create_flow(
        input=IngestBatch(doc_ids=_BATCH),
        run_key=f"doc_ingest:nightly:{slot}",
    )
    run_id = claim.flow_id
    # The FIRST wall: drive to the review HOLD (a drive to `terminal`
    # around a hold would spin its tick loop on a quiescent run — the
    # held answer IS the quiescent stop). A `max_ticks` return is a
    # DEFECT with a name — surfaced, never a silent stop. The TYPED
    # CLAIM: create_flow returns the RunClaim (the claim's `kind` states
    # created/existing — the 202-vs-409 distinction), and the run's id
    # rides `claim.flow_id`.
    state = await runner.drive(run_id, until="held")
    if state == "max_ticks":
        raise RuntimeError(
            "the drive exhausted max_ticks on a quiescent run — a bounded "
            "stop is a defect (the run wedged), never a wait"
        )
    return str(run_id)


async def main() -> None:
    from taskq.migrate import apply_pending

    # The prerequisites (the block at the top of this page): a Postgres DSN
    # is REQUIRED — answered with a named error, never a bare traceback;
    # the schema is OPTIONAL — the "taskq" default .env.example documents.
    settings = TaskQSettings.load()
    if not settings.is_dsn_configured():
        raise SystemExit(
            "no Postgres DSN configured — set TASKQ_PG_DSN (or the split "
            "TASKQ_PG_DSN_DIRECT / TASKQ_PG_DSN_POOLED); the fence drives a "
            "real Postgres (see the prerequisites block at the top of this page)"
        )
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    conn = await asyncpg.connect(dsn)
    await apply_pending(conn, schema=schema)
    await conn.close()

    pool = await asyncpg.create_pool(dsn)
    flow_id = await run_nightly_refresh(schema, pool, slot="2026-10-08T00:00Z")

    # THE FIRST WALL: the drive STOPPED AT THE HOLD (`until="held"` is
    # the quiescent answer). The narrative stops HERE — the run is held;
    # the resume line follows the resolve.
    client = HitlClient(pool, schema=schema)
    holds = await client.list(flow_id)
    assert holds, (
        "the run holds nothing — was this cron slot already run? The "
        "run-key's claim returned the FIRST run (terminal): use a fresh "
        "schema (the prerequisites' disposable first hour) or a new slot"
    )
    (hold,) = holds
    print("the run is now held — resolve the hold below to resume")
    print("hold:", hold.hold_id, "-", hold.signal_name)
    result = await client.resolve(hold.hold_id, {"verdict": "approve", "note": "ship it"})
    print("resolve:", result.status)

    resume_runner = FlowRunner(app.get("doc_ingest"), pool, schema)
    outcome = await resume_runner.drive(flow_id)  # the resume → the terminal
    if outcome != "terminal":
        raise RuntimeError(
            f"the resume ended {outcome!r} — a 'max_ticks' stop is a "
            "defect with a name, never a silent stop"
        )

    # THE TERMINAL REPORT, READ OFF THE RUN (the envelope is the truth):
    # the ghost is NAMED, every doc publishes ONCE.
    report = PublishReport.model_validate(await resume_runner.result(flow_id))
    print("report:", report.model_dump())
    assert report.dead_lettered == ["doc-999"], report
    assert len(report.published) == len(set(report.published)), report

    # The SAME slot again → the SAME run (the run-key's claim).
    same = await run_nightly_refresh(schema, pool, slot="2026-10-08T00:00Z")
    assert same == flow_id, "the cron-slot key's idempotency broke"

    await pool.close()
    print("done:", flow_id)


main_task = asyncio.run(main())
```

| # | Part | Where to look |
| --- | --- | --- |
| 1 | Heterogeneous fork across three queues | `queue=` on `summarize`, `extract_entities`, and `classify` |
| 2 | Per-item fork with a collect | `map_source(ingested, enrich_item, ...)` |
| 3 | Typed approval hold | `ctx.wait_signal((ReviewDecision,), ...)` inside the loop |
| 4 | Isolated retry ladder | `max_attempts=3` on `map_source`, so a child re-runs alone |
| 5 | Both failure policies in one graph | `gather([summaries, entities], on_failure="fail_closed")` versus `gather([labels], on_failure="collect")` |
| 6 | Budget-capped loop with a paused budget | `loop("review", ..., max_iterations=3, budget_s=3600.0)` |
| 7 | Union routing | `match item:` with `case _ as it: assert_never(it)` in `route_body` |
| 8 | Typed terminal verdict | `PublishReport`, derived from the run's collected results |
| 9 | Cron-slot run key | `run_key=f"doc_ingest:nightly:{slot}"` in `run_nightly_refresh` |

**Run it live.** Start the example app (`examples/app.py`, with the graph wired
in `examples/workflows.py`) to serve the same graph over HTTP with the run
explorer attached. The docs test lane executes the fence above, and the example
test suite compiles and validates the graph without containers.

---

## Four things to try

Each of these is a runnable path in the demo: trigger a run, watch it, recover
it, and read its rows.

| # | Capability | The path | What you are left with |
| --- | --- | --- | --- |
| 1 | Cancelling mid-flight | Trigger a run, let it hold, then `taskq flows cancel <run_id> --reason ...`. The run explorer shows the root `cancelled`, each node's named state, the resolved hold, and the audit row with the principal and the reason. | An audit row and a derived status you can read after the fact |
| 2 | Kill and resume | A production worker (`taskq worker --actors examples.workflows:ACTORS`) claims a node, you SIGKILL it, and a fresh worker's lease expiry and reclaim re-run the killed node. The run completes. | The attempt rows and the terminal run |
| 3 | Gauge rendering | Drive a run to its hold, run `WORKFLOW_PROGRESS_SQL` with the registered-name collapse in process, and render `taskq_wf_progress_nodes_total{workflow,state}` through `create_metrics_router`. For the live scrape, see [the observability guide](../guides/observability.md#metrics). | The metrics endpoint's response |
| 4 | The conditional router | Run the demo's `doc_screen_router`. The screen step routes each record: readable to `index`, unreadable to `dead_letter`. A non-total route is refused at declaration, and an outcome with no branch fails with `RouterNotTotal`. | Each record's terminal outcome, read from the rows |

## The two doors behave differently

`step(...)` accepts a pydantic model and re-validates it at the boundary, so the
body sees the type it declared. The example passes `IngestBatch(doc_ids=...)`
this way.

`ctx.emit_batch(...)` refuses pydantic models. Its payloads are dicts and
bytes, because the emission rides the wire's own vocabulary and never a
second, model-shaped encoding. A wrong value raises a refusal inside the body.
Pass `model.model_dump()` at the emit boundary, and pass the model itself to
`step`.

## Worker placement in the demo

The demo's compose stack gives each worker a subset of the queues. Worker 1
carries `demo-enrich,demo-cpu,demo-publish`; worker 2 carries
`demo-io,demo-classify,demo-screen`. Each cohort lands on exactly one worker,
so a queue's node runs on its own worker.

A worker subscribes with `TASKQ_QUEUES=demo-screen,demo-cpu,...`. The boot
projection declares the cohorts in `actor_config`, and the worker's import of
`examples.workflows` populates the definition registry the bodies resolve from.
The subscription itself is the operator's deployment choice.
