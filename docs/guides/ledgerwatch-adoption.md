# LedgerWatch: a worked adoption

LedgerWatch is a compliance-monitoring service built on TaskQ. A transaction
batch flows through ingest, enrichment (a fan-out over a flaky external API),
and a branch by risk class. High-risk transactions open a review run and wait
for a human decision; the rest clear automatically. A typed report closes the
batch, and a scheduled reconciliation pass runs on a durable timer.

The full product lives in `examples/ledgerwatch/` with a scenario suite that
runs real workers and covers crashes, duplicate feeds, and chaos cases. This
page is the build-through: one runnable example that wires both workflows,
drives the batch, answers the human holds, and reads the typed report.

## What the example shows

- Two workflows: `ledger_watch` for the batch and `txn_review` for one
  transaction's approval.
- A map fan-out with retries, a typed route with two branches, and a reduce that
  produces a report.
- A human hold whose identity includes the node key and map index, so sibling
  holds in a map are separate rows.
- A run key that keeps a re-delivered feed on the same review run.

## Run it

The example needs a Postgres database with the TaskQ migrations. It applies
pending migrations itself, so a fresh schema works:

```bash
export TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq
export TASKQ_SCHEMA_NAME=taskq
python ledgerwatch_example.py
```

Expected output:

```text
the batch's report: {'failed': [], 'cleared': ['T1', 'T3'], 'pending_review': ['T2', 'T4']}
the reviews' verdicts: ['T2', 'T4']
```

## The complete example

```python
import asyncio
from dataclasses import dataclass
from typing import Literal

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.settings import TaskQSettings
from taskq.workflows import (
    Expired,
    FlowRunner,
    HitlClient,
    Promise,
    RouteArm,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    route,
    step,
)


# ── the payload contract ────────────────────────────────────────────────
# The discriminator rule: every union member carries a required
# ``kind: Literal[...]`` tag. A tag with a default is optional; the
# validator reads only required fields when it proves a union decodable,
# and field-identical required faces are the build refusal (E16).


class Txn(BaseModel):
    txn_id: str
    amount_cents: int


class HighRiskTxn(BaseModel):
    kind: Literal["high"]
    txn_id: str
    score: float


class ClearableTxn(BaseModel):
    kind: Literal["clearable"]
    txn_id: str
    score: float


class ReviewRequest(BaseModel):
    txn_id: str


class ApprovalDecision(BaseModel):
    approved: bool


class ClearedTxn(BaseModel):
    kind: Literal["cleared"]
    txn_id: str


class PendingReviewTxn(BaseModel):
    kind: Literal["pending_review"]
    txn_id: str
    review_run_id: str


class ApprovedTxn(BaseModel):
    kind: Literal["approved"]
    txn_id: str


class EscalatedTxn(BaseModel):
    kind: Literal["escalated"]
    txn_id: str


RoutingVerdict = ClearedTxn | PendingReviewTxn
ReviewVerdict = ApprovedTxn | EscalatedTxn

# ── the mock external API (the chaos boundary) ──────────────────────────
# The enrichment "API" charges jitter and fails transiently; the retry
# lands it. Deterministic per (txn, call): the story is stable.

_CALLS: dict[str, int] = {}


def _draw(txn_id: str) -> Literal["ok", "flake"]:
    from random import Random

    _CALLS[txn_id] = _CALLS.get(txn_id, 0) + 1
    return "flake" if Random(f"{txn_id}#{_CALLS[txn_id]}").random() < 0.25 else "ok"


class TransientEnrichmentError(Exception):
    pass


async def enrich_item(ctx: StepContext, txn: Txn) -> HighRiskTxn | ClearableTxn:
    for attempt in range(6):  # the client's own retry policy
        await asyncio.sleep(0.01)  # the jitter
        if _draw(txn.txn_id) == "flake":
            if attempt == 5:
                raise TransientEnrichmentError(txn.txn_id)
            continue
        # the generic industry rule: a large amount is high risk
        if txn.amount_cents >= 50_000:
            return HighRiskTxn(kind="high", txn_id=txn.txn_id, score=88.0)
        return ClearableTxn(kind="clearable", txn_id=txn.txn_id, score=12.0)
    raise TransientEnrichmentError(txn.txn_id)


async def ingest_body(ctx: StepContext, params: list[Txn]) -> list[Txn]:
    # The run's own input wins: the trigger's create_flow(input=...)
    # is consumed; the wiring's declared batch is only the default.
    raw = ctx.input if ctx.input is not None else params
    return [Txn.model_validate(t) for t in raw]


async def branch_body(
    ctx: StepContext, enriched: list[HighRiskTxn | ClearableTxn]
) -> list[HighRiskTxn | ClearableTxn]:
    # The route's source: the typed route attaches to a wired source node.
    # A map's derived join declares no body, so the pass-through is the
    # correct way to express "the route's source is the enriched collect".
    _ = ctx
    return enriched


async def queue_for_review(
    ctx: StepContext, txn: HighRiskTxn, pool: asyncpg.Pool
) -> PendingReviewTxn:
    # The high-risk branch: open one review run for the transaction
    # (idempotent by the run key). The hold lives there: a hold's
    # identity is (workflow_id, node_key, signal_name, hold_epoch) plus
    # the map index, so concurrent holds from map siblings are
    # individually addressable; the separate review run is a design
    # choice (the review has its own graph and its own operator page).
    runner = FlowRunner(_APPS["review"].get("txn_review"), pool, SCHEMA)
    claim = await runner.create_flow(
        input=ReviewRequest(txn_id=txn.txn_id), run_key=f"review:{txn.txn_id}"
    )
    return PendingReviewTxn(
        kind="pending_review", txn_id=txn.txn_id, review_run_id=str(claim.flow_id)
    )


async def auto_clear(ctx: StepContext, txn: ClearableTxn) -> ClearedTxn:
    _ = ctx
    return ClearedTxn(kind="cleared", txn_id=txn.txn_id)


async def review_body(ctx: StepContext, req: ReviewRequest) -> ReviewVerdict:
    # The human-wait face: the typed wait; the checker forces the fail-close
    # branch (the union's Expired member). The run's own input is the truth.
    raw = ctx.input if ctx.input is not None else req
    txn_id = ReviewRequest.model_validate(raw).txn_id
    outcome = await ctx.wait_signal(
        (ApprovalDecision,), timeout_s=30.0, reason=f"the review of {txn_id}"
    )
    match outcome:
        case ApprovalDecision() as decision:
            if decision.approved:
                return ApprovedTxn(kind="approved", txn_id=txn_id)
            return EscalatedTxn(kind="escalated", txn_id=txn_id)
        case Expired():
            # The escalation case: nobody approved in the window.
            return EscalatedTxn(kind="escalated", txn_id=txn_id)


async def report_body(ctx: StepContext, verdicts: list[RoutingVerdict]) -> dict[str, list[str]]:
    _ = ctx
    seen = {v.txn_id for v in verdicts}
    return {
        "cleared": sorted(v.txn_id for v in verdicts if isinstance(v, ClearedTxn)),
        "pending_review": sorted(v.txn_id for v in verdicts if isinstance(v, PendingReviewTxn)),
        "failed": sorted(t.txn_id for t in _BATCH if t.txn_id not in seen),
    }


# ── the wiring (the pool is the deps instance, bound once at construction) ──

_BATCH: list[Txn] = [
    Txn(txn_id="T1", amount_cents=10_000),
    Txn(txn_id="T2", amount_cents=90_000),  # high risk
    Txn(txn_id="T3", amount_cents=20_000),
    Txn(txn_id="T4", amount_cents=70_000),  # high risk
]

_APPS: dict[str, WorkflowApp] = {}

SCHEMA = ""  # the deployment's schema, stamped in main()


def wire(app: WorkflowApp) -> None:
    """The two graphs (the app instance is recorded for the bodies that
    reach the review workflow's compiled face)."""
    _APPS["review"] = app

    @app.workflow("ledger_watch")
    def ledger_watch() -> Promise[dict[str, list[str]]]:
        ingested = step(ingest_body, _BATCH, key="ingest")
        enriched = map_source(ingested, enrich_item, max_attempts=3)
        branch = step(branch_body, enriched, key="branch")
        routed = route(
            branch,
            {
                HighRiskTxn: RouteArm(body=queue_for_review),
                ClearableTxn: RouteArm(body=auto_clear),
            },
        )
        return build(step(report_body, routed, key="report"))

    @app.workflow("txn_review")
    def txn_review() -> Promise[ReviewVerdict]:
        return build(
            step(
                review_body,
                ReviewRequest(txn_id="unwired"),
                key="review",
                gates=(_APPROVAL_GATE,),
            )
        )


from taskq.workflows import GateDecl  # noqa: E402  # Why: the gate declaration reads cleanest beside its wait's wiring.

_APPROVAL_GATE = GateDecl(
    name="ApprovalDecision", payload_models=(ApprovalDecision,), timeout_s=30.0
)


async def main() -> None:
    global SCHEMA
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    SCHEMA = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=SCHEMA, phase=None)
    pool = await asyncpg.create_pool(dsn)
    app = WorkflowApp(deps=pool)  # the deps bound once at construction
    wire(app)

    runner = FlowRunner(app.get("ledger_watch"), pool, SCHEMA)
    flow_id = (await runner.create_flow(input=[t.model_dump() for t in _BATCH])).flow_id

    # The batch pipeline reaches terminal: cleared names, and pending
    # reviews named (their holds live in their own runs).
    assert await runner.drive(str(flow_id), until="terminal", max_ticks=600) == "terminal"
    report = await runner.result(str(flow_id))
    print("the batch's report:", report)
    assert report["failed"] == []
    assert report["pending_review"] == ["T2", "T4"]

    # The operator face: the review runs hold; the typed resolve delivers
    # the human's answer; the verdicts are typed.
    client = HitlClient(pool, schema=SCHEMA)
    review_runner = FlowRunner(app.get("txn_review"), pool, SCHEMA)

    async def _verdicts() -> list[ReviewVerdict]:
        rows = await pool.fetch(
            f'SELECT id FROM "{SCHEMA}".jobs'  # noqa: S608  # Why: the schema identifier only.
            " WHERE step_key = '__flow__' AND metadata->>'workflow' = 'txn_review'"
        )
        out: list[ReviewVerdict] = []
        for r in rows:
            # The quiescent stop: drive to held (the hold registered),
            # resolve, then drive on to the terminal.
            held = await review_runner.drive(str(r["id"]), until="held", max_ticks=300)
            assert held == "held", f"the review run never held: {held}"
            for hold in await client.list(str(r["id"])):
                delivered = await client.resolve(hold.hold_id, {"approved": True})
                assert delivered.status == "delivered"
            assert (
                await review_runner.drive(str(r["id"]), until="terminal", max_ticks=300)
                == "terminal"
            )
            # the read face decodes once (a dict); the typed verdict is
            # the declared model re-validated over it
            raw = await review_runner.result(str(r["id"]))
            out.append(ApprovedTxn.model_validate(raw))
        return out

    verdicts = await _verdicts()
    approved = sorted(v.txn_id for v in verdicts if isinstance(v, ApprovedTxn))
    print("the reviews' verdicts:", approved)
    assert approved == ["T2", "T4"]
    await pool.close()


asyncio.run(main())
```


## Five lessons from the build

1. **Union tags must be required.** A `kind: Literal[...]` field with a default
   is optional, and the build reads only required fields when proving a union
   decodable. Two field-identical required faces are refused. Stamp the tag at
   every construction site, and the union decodes by tag.
2. **A route attaches to a wired source node.** A map's derived join declares
   no body, so a route cannot hang directly off the join. The identity
   pass-through step is the correct connection.
3. **A hold's identity includes the node key and map index.** The identity is
   `(workflow_id, node_key, signal_name, map_index, hold_epoch)`. Map siblings
   of one step share the node key, yet their holds are distinct rows and can be
   resolved separately. This example opens one review run per transaction
   because the review is its own graph with its own operator page, and the run
   key keeps re-delivery on the same run.
4. **A map item's retry ladder honors the wired `max_attempts`.**
   `map_source(..., max_attempts=6)` allows up to six failed ledger rows per
   item. A reclaim after a worker death re-runs the attempt without spending
   one. The example also keeps a short retry loop in the body for the flaky
   API, which is a performance choice, not a replacement for the ladder.
5. **Use `ctx.substep` only for calls that cannot tolerate a re-run.**
   `ctx.substep` memoizes by node execution and name, not by attempt, so a
   replayed body returns the recorded result instead of calling again. A replay
   returns decoded ledger JSON (`object`), so validate with
   `Model.model_validate(...)` when the body needs a model. The enrichment call
   is deliberately not memoized: its result is a pure function of the
   transaction, so a re-run lands the same value. The claim and the terminal
   write each take their own pool acquisition, so the body holds no connection
   between them.

## The full product

| Module | What it contains |
|---|---|
| `examples/ledgerwatch/config.py` | the adverse-world profile: transient flakes, hangs past the declared timeout, and jitter |
| `examples/ledgerwatch/enrichment.py` | the mock external API with typed transient errors and a durable call journal |
| `examples/ledgerwatch/feed.py` | the at-least-once feed with deterministic batches |
| `examples/ledgerwatch/app.py` | the three graphs: pipeline, review, and reconciliation |
| `examples/ledgerwatch/store.py` | the app's own idempotent tables |
| `examples/ledgerwatch/worker.py` | the real worker entrypoint |
| `examples/ledgerwatch/tests/` | the scenario suite |

Run the scenarios against your own Postgres:

```bash
LEDGERWATCH_TEST_DSN=postgresql://postgres:taskq@localhost:5802/taskq \
  pytest examples/ledgerwatch/tests/ -q
```

## The durable timer

The reconciliation pass uses a hold whose database-clock deadline is the timer.
The body creates the schedule once through `ctx.substep`, so a resume replays the
recorded schedule and cannot drift. It then waits on a declared gate and
enforces the schedule against the database clock on every wake. An early nudge
waits again; the `Expired` face fires the pass at or after the deadline.

A worker death mid-hold costs nothing. The hold is a row, and the sweep's
expiry sweep is the only live timer.

## What the scenarios verify

The example's tests cover:

- the 1000-transaction flake scenario's journal: every external call, its
  outcome, and its latency
- the fan-out's measured concurrency from the rows
- the engine's attempt histograms
- SIGKILL resume: reclaim carries children past attempt 1
- the duplicate-feed scenario
- the timer firing no earlier than scheduled, and surviving a SIGKILL
- a chaos suite with per-iteration variance

The invariants hold unconditionally: every transaction reaches a typed
terminal state, nothing is lost, and nothing is duplicated.

## Related documentation

- [Workflows](workflows.md): the graph, DI, fan-out, and HITL reference.
- [Retries](retries.md): retry policies and crash versus shutdown.
- [Jobs and clients](jobs-clients.md): idempotency and run keys.
