# Agent fleets

An agent fleet runs an autonomous loop (research, tool calls, drafting) where
some continuations need a human's approval, the loop must not run forever,
and a deploy must not lose its state. The loop lives in rows rather than in a
process, which is what makes those three requirements hold at once.

Two shipped examples carry the pattern end to end:

- `examples/deep_research.py`: the loop, the gate, the budget walls, and the
  fail-close.
- `examples/deep_research_web.py`: the approval board, one broadcast listener,
  per-user streams, and the resolve path.

## The minimal approval gate

The smallest complete version: one node runs, parks on a typed approval, and
resumes when someone answers.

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


class Research(BaseModel):
    topic: str


class ContinueApproval(BaseModel):
    approved: bool
    note: str = ""


async def research_body(ctx: StepContext, params: Research) -> str:
    outcome = await ctx.wait_signal(
        (ContinueApproval,), timeout_s=120.0, reason="continue past the free passes?"
    )
    match outcome:
        case ContinueApproval() as approval:
            return f"approved: {approval.approved} ({approval.note})"
        case Expired():
            return "nobody watching, finished with what we have"


app = WorkflowApp()


@app.workflow("mini_research")
def mini_research() -> Promise[str]:
    return build(step(research_body, Research(topic="notify-broadcasts"), key="research"))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)

    runner = FlowRunner(app.get("mini_research"), pool, schema)
    flow_id = (await runner.create_flow(input=Research(topic="notify-broadcasts"))).flow_id

    # Drive to the gate: the run pauses as a row and the slot is released.
    await runner.drive(flow_id, until="held")
    print("held: a row, not a process")

    hitl = HitlClient(pool, schema=schema)
    holds = await hitl.list(run=flow_id)
    print(f"open holds: {[(h.node_key, h.reason) for h in holds]}")

    delivered = await hitl.resolve(holds[0].hold_id, {"approved": True, "note": "ship it"})
    print(f"deliver: {delivered.status}")

    await runner.drive(flow_id, until="terminal")
    print(f"result: {await runner.result(flow_id)}")


asyncio.run(main())
```

Output on a fresh schema:

```
held: a row, not a process
open holds: [('research', 'continue past the free passes?')]
deliver: delivered
result: approved: True (ship it)
```

Three things to notice:

1. **The hold is a row.** `drive(until="held")` returns while the run waits.
   No process, thread, or task is parked, so killing the process loses
   nothing.
2. **The slot is released.** The held node's `locked_by_worker` is NULL, so
   the worker moved on to other work. Waiting is not capacity.
3. **The resolve is typed and idempotent.** The decision is validated against
   the declared model, and delivering twice is a no-op.

## The deep-research loop

The full pattern is in `examples/deep_research.py`. It runs a few free
research passes, asks a human whether to continue, adds one more pass per
approval, and finishes with a report.

### The carry and the gate payload

```python no-exec - excerpt from examples/deep_research.py
from pydantic import BaseModel, Field


class ContinueApproval(BaseModel):
    """The human's answer to 'keep researching?'."""

    approved: bool
    note: str = ""


class ResearchState(BaseModel):
    """The carry: notes so far, the gate's verdict, and the report status."""

    topic: str = "notify-broadcasts"
    notes: list[str] = Field(default_factory=list)
    approved: bool = False
    status: str = "researching"
    note: str = ""
```

The carry is a pydantic model handed to the body each iteration. The body
returns the next one, and the engine advances it exactly once per iteration. A
field that is not produced cannot be consumed, so a note cannot silently
disappear between hops.

### One iteration

```python no-exec - excerpt from examples/deep_research.py
async def research_iteration(
    ctx: StepContext, carry: ResearchState
) -> Done[ResearchState] | Refine[ResearchState]:
    # The first three passes need nobody.
    if not carry.notes:
        carry = carry.research_passes(FREE_PASSES)
    if not carry.approved:
        outcome = await ctx.wait_signal(
            (ContinueApproval,),
            timeout_s=APPROVAL_TIMEOUT_S,  # 120.0
            reason="the research loop wants to continue past the free passes",
            tool="continue_approval",
            args={"topic": carry.topic, "passes_done": len(carry.notes)},
        )
        match outcome:
            case ContinueApproval() as approval:
                if not approval.approved:
                    return Done(carry.finish_with_what_you_have(note=approval.note))
                carry = carry.model_copy(update={"approved": True})
            case Expired():
                # Nobody watching: finish with what we have.
                return Done(carry.finish_with_what_you_have())
    carry = carry.research_passes(1)
    if len(carry.notes) >= REPORT_PASSES:
        return Done(carry.model_copy(update={"status": _REPORT_COMPLETE}))
    return Refine(carry)
```

Read it as three decisions, each typed:

- `Done` ends the loop with a payload; `Refine` runs another iteration with
  the returned carry. There is no `while` loop to forget to exit.
- The wait returns `ContinueApproval | Expired`, and the `match` handles both.
  A body that forgets the `Expired` branch is a type error, so the fail-close
  is forced rather than hoped for.
- Every exit is a named result: a human said stop, nobody watched, or the bar
  was met. The run succeeds in all three cases and the carried state says
  which happened.

### The declaration and the walls

```python no-exec - excerpt from examples/deep_research.py
CONTINUE_GATE = GateDecl(
    name="ContinueApproval", payload_models=(ContinueApproval,), timeout_s=APPROVAL_TIMEOUT_S
)


@dr_app.workflow("deep_research")
def deep_research() -> Promise[Any]:
    research = loop(
        "research",
        research_iteration,
        initial=ResearchState(),
        max_iterations=6,
        budget_s=3600.0,
        on_exhausted="escalate",
        gates=(CONTINUE_GATE,),
    )
    return build(research)
```

The declared `Promise[Any]` is the loop's current terminal boundary: `loop(...)`
returns `Promise[Any]` until `Done[R]` inference lands, and the shipped
`examples/deep_research.py` keeps its own `Promise[object]` annotation until
`examples/` is swept to the narrower types.

| Wall | Value | What it stops |
| --- | --- | --- |
| `max_iterations` | 6 | A body whose `Refine` never terminates |
| `budget_s` | 3600 | Slow passes and accumulated waits. A held loop pauses the budget, so a human's thinking time is not counted. |
| `timeout_s` | 120 | A single hold outliving its window. Expiry is the typed `Expired` value. |

`on_exhausted="escalate"` sends the exhausted run to a registered escalation
step (`loop.escalation`), so the escalation is a real job. `gates=...` declares
the hold at compile time: it renders on the graph, and the admin's Resolve form
knows the payload before any run exists.

A loop body declares one wait per iteration. The answer queue's position is
the iteration counter, so a body that waits on only some iterations would
mis-index later answers. The three free passes are three passes inside the
first iteration; the loop's own iterations are the approved extensions.

### Fail-close as a product decision

The 120-second window is the real default. If nobody answers, the body matches
`Expired` and finishes with what it has. Nobody watching is an expected event,
not an incident. A body that needs an explicit approval, where expiry must
stop and alarm, raises `SignalTimeoutError` from the `Expired` branch instead.
The mechanism is the same; the policy is the body's `match`.

## The approval board

`examples/deep_research_web.py` is the web half: the hosting application's own
approval UI. Four decisions matter.

**One listener per process**, started in the app's lifespan:

```python no-exec - excerpt from examples/deep_research_web.py
@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    live_pool = await asyncpg.create_pool(pool) if owned else pool
    listener = HitlListener(live_pool, schema)
    await listener.start()
    _app.state.listener = listener
    try:
        yield
    finally:
        await listener.stop()
        if owned and isinstance(live_pool, asyncpg.Pool):
            await live_pool.close()
```

A single dedicated LISTEN connection is the hub. Every watching browser
subscribes to it. Do not open one LISTEN connection per user; each holds a pool
slot for the life of the stream.

**The stream is scoped by the app's own authorization.** The demo's token to
run map stands in for a real identity system; the pattern is the product's. The
forwarder only passes a run's own events, so one user's stream cannot show
another run's holds.

**The event is a pointer; the row is the truth.** A broadcast frame names the
hold, and the board reads the context from `HitlClient.get`, which applies the
read-side redaction. A canary in tool args reaches neither the listing nor the
notification.

**The `Backfilled` snapshot closes the outage window.** On subscribe, and
after every reconnect, the board drops any card the snapshot omits. A hold
resolved while the board was down never announces its own death, and the
snapshot is how the card disappears anyway.

The resolve POST uses the same typed path as the admin form, and the winning
compare-and-set broadcasts a resolution that clears the card on every
subscribed stream. No polling, no refresh.

```bash no-exec - the demo's run command (a long-running server)
TASKQ_HITL_DEMO=1 TASKQ_PG_DSN=postgresql://... TASKQ_WF_SCHEMA=taskq \
  uv run uvicorn examples.deep_research_web:app --port 8088
```

## One run per slot

Trigger endpoints get retried: a browser refresh, a redelivered message, a
cron tick that overlaps the previous one. The run key makes the same request
produce one run.

```python no-exec - excerpt: the trigger path
runner = FlowRunner(dr_app.get("deep_research"), pool, schema)
claim = await runner.create_flow(input={"topic": topic}, run_key=f"research:{user_id}:{topic}")
# claim.kind: "created", "existing-running", or "existing-terminal"
```

| Verdict | Answer |
| --- | --- |
| `created` | 202 |
| `existing-running` | 202 with the same run id (the concurrent duplicate) |
| `existing-terminal` | 409: the key belongs to a finished run and is not reused |

A failed run never silently re-fires under its own key. The re-run is the
caller's choice of a new key. A cron entry uses the slot as the run key, so the
same slot twice produces one run.

## What a deploy does to a held run

A rolling deploy kills worker processes while runs are held. The behavior is
derived from the design, not hoped for:

- **A held run.** The hold is a row, and the kill touches nothing it owns. On
  wake the body replays from the top, with `ctx.substep` making the replay
  cheap, and the answer queue delivers the remembered answer in order.
- **A running node.** Its lease expires, another worker reclaims the row, and
  the reclaim does not spend the retry ladder: an infrastructure fault is not a
  body failure.
- **A mid-fork kill.** The children, edges, and counter were one transaction,
  so the whole fork rolls back and the reclaim re-forks. A half-forked map
  cannot exist.
- **The run's status.** Re-derived from the committed node rows. There is no
  status cache to go stale and no orchestrator to lose.

To see where everything stands after a storm, run `taskq flows status
<run_id>`. For a stuck run, the output names the reason and the remedy.

## Operating the fleet

- **The run explorer** at `/admin/workflows/{run_id}` shows the graph, the
  paths taken, the map's counter, and the held node in amber. The timeline is
  built from rows, so it works after the fact.
- **The CLI**: `taskq flows list`, `taskq flows status <run_id>`, `taskq flows
  holds <run_id>`, `taskq flows resolve <hold_id> '<json>' --app
  yourapp.workflows:app`. Write verbs validate against the declared models and
  write audit rows; read verbs are safe mid-incident.
- **The alerts**: `TaskQQueueDepthHigh` for a starved or misrouted queue,
  `TaskQRunningLeaseExpired` for a kill storm, `TaskQFailedJobRateHigh` and
  `TaskQRetryRateHigh` for a body gone bad, `TaskQAbandonedJobs` for abandoned
  failures nobody consumed. [Alert runbooks](runbooks.md) carries the
  confirmation queries and the remedies.

## Where the limits are

- **The agent loop inside a node is yours.** TaskQ owns the durable graph
  around the loop: fan-out, joins, holds, retries. Message turns and tool calls
  inside one node belong to the agent framework, which composes by staying
  inside the step body.
- **Token-level streaming into a hold's UI has no first-class channel.** The
  progress channels and the SSE faces are the shipped surfaces; a token stream
  is the embedding app's own.
- **The saga (compensation) surface is not built.** The ledger records every
  terminal outcome a compensator needs, and the cancel cascade walks the
  reverse edges, but there is no `on_failure="compensate"` verb. Hand-rolled
  compensation steps are the current answer.
- **A loop can only wait once per iteration.** That is what keeps the answer
  queue aligned with the iteration counter.

If your fleet runs its loops on a graph runtime with an in-process checkpoint
store, the port is mechanical and the checkpoint layer disappears. See
[Migrating graph-checkpoint workflows](migrating-graph-checkpoints.md).
