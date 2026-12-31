# Human approvals and external signals

Some steps cannot finish on their own. A person has to approve a publish, pick
a category, or answer a question. TaskQ models that as a hold: the node parks
as a row, releases its worker slot, and resumes when someone answers or when a
deadline passes.

This page covers the waits (`wait_signal`, `wait_until`), the client that
resolves them, the notifications, progress reporting, and what a body sees when
a run is cancelled.

## A runnable approval

The smallest complete case: a node runs, parks on a typed approval, and
resumes with the answer.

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

    # Drive to the hold: the run pauses as a row and the slot is released.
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

Three properties make this durable:

- The hold is a row (`wf_signals`). `drive(until="held")` returns while the
  run waits; no process, thread, or task is parked.
- The held node's `locked_by_worker` is NULL. The worker moved on, so waiting
  costs no capacity.
- The resolve is typed and idempotent. The payload is validated against the
  declared models, and resolving twice is a no-op.

## Waiting on a signal

```python no-exec - excerpt: the signature's options
from taskq.workflows import StepContext


async def review(ctx: StepContext) -> None:
    outcome = await ctx.wait_signal(
        (ContinueApproval, Escalate),  # the accepted payload models
        timeout_s=3600.0,  # None waits forever, and is a W1 validate() warning
        reason="a human must choose",  # shown in the UI
        tool="continue_approval",  # an optional tool name for a rendering UI
        args={"step": 3},  # optional context for the UI
    )
```

| Argument | Meaning |
| --- | --- |
| `signals` | One model class or a tuple of them. The tuple form returns the union of those models plus `Expired`. |
| `timeout_s` | A deadline in seconds or a `timedelta`. `None` waits indefinitely and triggers the `W1` warning. |
| `reason` | Author-supplied text shown to whoever answers. |
| `tool`, `args` | Optional UI hints carried on the hold context. |
| `discriminator` | A callable that picks the payload model when several fit. |

The return is a closed union: the declared models plus `Expired`. The type
checker forces you to handle `Expired`, which is the fail-close path.

### The resume contract

The body re-executes from the top when the hold resumes. There is no
determinism requirement, because side effects before the wait are recorded
with `ctx.substep` and replay from the ledger. A substep replay returns the
decoded ledger JSON (`object`), so validate with `Model.model_validate(...)`
when the resumed body needs a model.

Delivered holds form the node's answer queue. Each execution consumes answers
in epoch order, so a retry or a resume replays the answers already delivered
instead of asking again. A wait that runs past the end of the queue registers
a new hold with a new epoch, which is how a body can hold more than once in
one execution.

The answer is the row's payload: `ctx.signal(name)` reads it after delivery.
Calling it before delivery raises `SignalUnavailableError` rather than
returning `None`.

### Hold status values

| `status` | How it gets there | What the wait returns |
| --- | --- | --- |
| `held` | The wait registered the hold and nothing has resolved it. | The wait re-reads it; the body stays parked. |
| `delivered` | A resolve or deliver won the row's compare-and-set. | The payload, decoded into its declared model. |
| `abandoned` | The expiry sweep passed `expires_at`, or an operator abandoned it. | `Expired`, with `abandoned_by` set to `"timeout"` or `"operator"`. |
| `cancelled` | The run's cancel cascade reached it. | Nothing; the run is terminal, so the body does not resume. |

`resolved_at` is set by every transition out of `held`.

### Map siblings hold independently

A map child's hold identity includes its `map_index`, so two items of one map
can wait on the same signal name and are two separate rows. `HitlClient.list`
returns both, each with its own `hold_id`, and resolving one wakes exactly
that item. Give concurrent substeps or holds distinct names; a collision in
one execution is refused with `DuplicateSubstepError` before it claims
anything.

## Resolving holds

`HitlClient(pool, schema)` is the programmatic path. The run explorer and the
CLI use the same API.

| Method | Purpose |
| --- | --- |
| `list(run=..., flow_id=...)` | Every pending hold for one run, including map siblings. |
| `get(hold_id)` | One hold's full context: payload, schema, reason, tool, args, deadline, epoch, map index. Returns `None` if the id is unknown. |
| `resolve(hold_id, decision, reason=..., principal=...)` | Validate the payload against the declared models, then deliver it. |
| `abandon(hold_id, reason=..., principal=...)` | Fail the wait closed as `Expired` without an answer. |

The context also carries `payload_schema`, which is what lets a separate UI
render a form before any run exists.

**Validation is by structure.** A payload that fits no declared model, or
fits more than one without a `discriminator`, is refused before the row
changes. The hold survives, nothing is consumed, and the refusal is audited
so the operator can see why. A union wait narrows to the model the payload
actually fits, so a lenient first model cannot swallow a strict second one.

**Exactly one resolution wins.** The audit row and the notification ride the
same transaction as the compare-and-set, so two concurrent resolves produce
one resolution, one audit row, and one notification. The loser writes
nothing.

**Redaction runs before storage.** The hold context passes the workflow's
`redact=` hook and the built-in masks before the row is written. The
`HitlClient(redact=...)` hook is a different signature: it receives the whole
decoded document on read and returns the document to render.

### Operator doors

| Surface | Verb |
| --- | --- |
| CLI | `taskq flows holds <run_id>`, `taskq flows resolve <hold_id> '<json>' --app myapp.workflows:app`, `taskq flows signal <run_id> <node> '<json>' --app myapp.workflows:app`, `taskq flows abandon <hold_id> --reason ...` |
| Admin | The run page's Resolve form and Abandon button. |
| Python | `HitlClient.resolve`, `HitlClient.abandon`. |

An abandon is a stop-wait, not a verdict: the wait returns `Expired` with
`abandoned_by="operator"`, and the body decides what that means. If you want
an abandon to fail the node, raise `SignalAbandonedError` yourself from that
branch. Timer holds refuse the abandon path; the clock is their only resolver.

## Notifications

Three transactional broadcast channels announce hold activity:

| Channel | Fires when |
| --- | --- |
| `taskq_wf_hold_created` | A hold is inserted, inside the insert's transaction. |
| `taskq_wf_hold_resolved` | A resolve or deliver wins, carrying the payload model that validated. |
| `taskq_wf_hold_expired` | A hold expires or is abandoned, carrying `abandoned_by`. |

The channels are global to the database, and the payload names the schema, so
a listener filters by payload. A rolled-back insert or resolve sends nothing,
because Postgres delivers `NOTIFY` only on commit.

`HitlListener` is the typed consumer and is directly async-iterable:

```python no-exec - excerpt: the listener's lifecycle in an app
from taskq.workflows import HitlListener

listener = HitlListener(pool, schema)
await listener.start()
async for event in listener:
    ...
await listener.stop()
```

The event union is `HoldCreated`, `HoldResolved`, `HoldExpired`, and
`Backfilled`. On start it listens first and then snapshots the open holds, so
a hold created before the listener existed is still delivered, and a duplicate
notification is dropped by `hold_id`. Every `Backfilled` snapshot is the
reconcile point: a hold resolved while the listener was down never announces
its own death, so the consumer drops any card the snapshot omits.

Operational notes, each of which has bitten real deployments:

- **PgBouncer in transaction pooling mode breaks LISTEN silently.** The
  listener needs a direct connection, or a session-pooling port.
- **The listener holds one pool connection for the life of the stream.** Size
  the pool for the listeners you run.
- **Start the listener after any fork.** An asyncpg connection is bound to the
  loop and process that opened it, so a preloaded multi-worker server must
  start one listener per worker.
- **Expiry is at-least.** The deadline fires on the database clock at the
  first sweep pass at or after it, so the real delay is `timeout_s` plus up to
  one sweep interval, or more across a leader failover.

## Expiry

If the deadline passes, the sweep marks the hold `abandoned` and the resumed
wait returns `Expired`. The body decides:

- Finish with partial results. This is what the runnable example does, and it
  is the recommended default when nobody watching is expected.
- Raise `SignalTimeoutError` from the `Expired` branch. The node then fails
  and follows its retry and failure policy.

A deliberate re-wait after an expiry is a new hold with a new epoch, and it is
allowed. The one exception is a child-flow join, which keeps one replay slot
per node attempt so a re-wait replays `Expired` instead of minting a new hold.

## Durable timers

A timer is a hold whose resolver is the clock. `ctx.wait_until` parks the body
and resumes it at the deadline; the wake is the payload, not an expiry.

```python
import asyncio

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.settings import TaskQSettings
from taskq.workflows import (
    Promise,
    StepContext,
    TimerWake,
    WorkflowApp,
    build,
    run,
    step,
)

app = WorkflowApp()


class FollowUp(BaseModel):
    ticket: str


@app.workflow("reminder_flow")
def reminder_flow() -> Promise[str]:
    return build(step(remind_body, FollowUp(ticket="T-1"), key="remind"))


async def remind_body(ctx: StepContext, params: FollowUp) -> str:
    # In production: when = datetime.now(timezone.utc) + timedelta(days=1).
    # A float of seconds is used here so the example finishes quickly.
    wake: TimerWake = await ctx.wait_until(1.0, key="remind")
    return (
        f"ticket={params.ticket} wake={wake.key} by={wake.fired_by} late={wake.lateness_s >= 0.0}"
    )


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)
    outcome = await run(app.get("reminder_flow"), pool, schema)
    print(f"claim={outcome.claim.kind} outcome={outcome.outcome} result={outcome.result}")


asyncio.run(main())
```

Output on a fresh schema:

```
claim=created outcome=terminal result=ticket=T-1 wake=remind by=timer late=True
```

How it behaves:

- The row is the truth: a `wf_signals` row under the reserved `__timer__`
  signal name. The worker slot is released while the body sleeps, and a
  loop's budget pauses.
- The leader's sweep resolves due timers to `delivered` with a wake record
  (`fired_by='timer'`, the key, the scheduled and fired instants). The
  `held` to `delivered` compare-and-set means a timer cannot fire twice, and a
  cancelled run's timer never wakes.
- A worker death changes nothing. The next sweep fires the wake and the body
  resumes from the top, with `ctx.substep` covering the side effects.
- The wake lands at the first sweep pass at or after the deadline, never
  early. `TimerWake.lateness_s` reports the difference.

`when` accepts a `float` of seconds (relative to the database clock) or a
`datetime`. A naive `datetime` is interpreted as UTC, silently: `17:00` without
a timezone means `17:00 UTC`, not your server's local time. Pass a timezone
aware value (`datetime.now(timezone.utc) + timedelta(...)`) to mean what you
wrote.

Timers refuse hand-delivered payloads, including a well-formed forgery of the
wake payload. They also do not appear in `HitlClient.list`, which shows human
holds only.

## Progress reporting

A body reports its own progress with `ctx.progress`:

```python no-exec - excerpt: any body may report progress
await ctx.progress(75, "page 3/4", {"page": 3})
```

| Argument | Bound |
| --- | --- |
| `pct` | An int from 0 to 100, or `None`. |
| `message` | Text, capped at 1024 characters. |
| `data` | A `dict[str, object]` of JSON values, capped at 8 KiB. |

The call is best-effort by design. It updates an in-memory buffer
latest-wins and arms a cadence flush (about 20 writes per second at the 50 ms
cadence), so a body emitting 1000 times per second produces the same write
rate. It never waits on the network and never touches the finalize path. A
failed flush is counted and warned once, and the node still terminalises
normally. A lost emission costs freshness; it never costs correctness.

Two channels carry the reports:

| Channel | Table | Content | Bound |
| --- | --- | --- | --- |
| State | `wf_node_progress` | One row per node and channel, upserted latest-wins, with an occurrence counter and a dropped counter. | Constant, whatever the emission rate. |
| Stream | `wf_node_stream` | Append rows in a per-node ring, dropping the oldest first and counting the drops on the record. | 64 rows per node, pruned by the retention sweep. |

The state channel answers "where is this node now". The stream channel answers
"what did it report along the way"; the state channel keeps no history.

Declaring `step(body, ..., progress_schema=Page)` validates every `data`
payload against that model, and a wrong payload raises `TypeError` inside the
body (the internal `ProgressRefusedError` is a `TypeError` subclass). On a
map source the declaration reaches the children.

The engine also projects node start and terminal events into the same stream
with `class='auto'`, next to the body's `class='user'` emissions, so one
cursor serves both. The status always comes from the ledger: a body that
reports 99% and then fails shows as failed, with 99% inside. Progress is
advisory.

For a dashboard, `run_display(pool, runner.wsql, flow_id)` returns every
node's ledger state with its latest progress, and `keyed_display(display)`
renders it keyed by node name. `read_map_aggregate(pool, runner.wsql,
flow_id, source_id)` evaluates a map's declared `aggregate=` function over its
children's decoded results at read time, mid-flight and writing nothing. A map
can hold up to 32,768 children, so check `run_display` first on very large
maps.

The admin router streams progress at
`/admin/api/flow/{flow_id}/progress/stream`: a `display` frame first, then
`progress` frames in sequence order, and a named `resync` frame when a
reconnecting client's cursor has fallen behind a node's retained ring that
rotated past the cursor's successor. Partial is conservative loss evidence
over the shared `seq` space: a ring that rotated away only pre-cursor events
can also resync, and a complete run at a ring boundary may report partial. The
resync is safe and reconciling, and a late-starting unrotated node stays full.
While retained ring rows provide loss evidence, a pruned-past cursor does not
silently report full; after the whole ring retires, the initial ledger/state
display is the reconciliation baseline. Exact per-node drop evidence requires
a persisted watermark and schema migration, which this version does not provide.
Progress is not a
metric label, so per-child series never appear; the rows and these read faces
are the source.

## Cancellation

An operator cancel and a deploy drain both reach a running body through the
same cooperative channel, read from `ctx`.

| Member | What it gives you |
| --- | --- |
| `ctx.cancellation_requested` | A non-blocking boolean, safe to check in tight loops. |
| `ctx.cancel_event` | The live `asyncio.Event`; awaiting it wakes the instant a cancel lands. |
| `await ctx.wait_cancelled()` | Suspends until this attempt is cancelled, then returns the origin at wake time. |
| `ctx.cancel_origin` | `CancelOrigin.NONE`, `OPERATOR`, or `SHUTDOWN`, read live. |
| `ctx.cancel_reason` | The operator's reason, or `None`. Treat it as untrusted text: it is bounded but not output-encoded. |
| `ctx.cancel_principal` | Who asked, on the same trust terms. |

These are live reads, so a mid-body transition from shutdown to operator
cancel is observed immediately.

```python no-exec - excerpt: a body that holds something expensive reads the origin
import asyncio

from taskq.workflows import CancelOrigin, StepContext


async def close_or_checkpoint(ctx: StepContext) -> None:
    if not ctx.cancellation_requested:
        return
    if ctx.cancel_origin is CancelOrigin.OPERATOR:
        await archive_domain_record(ctx.job_id)
        return
    # SHUTDOWN: the attempt is released and re-run elsewhere, so record a
    # checkpoint through the memoized ledger and stop.
    await ctx.substep("shutdown-checkpoint", checkpoint_domain_record, ctx.job_id)
    raise asyncio.CancelledError
```

The two origins route to opposite verdicts:

| | `SHUTDOWN` (a deploy drain) | `OPERATOR` (an operator cancel) |
| --- | --- | --- |
| The attempt | Released back to the fleet: `pending`, or `scheduled` while a detached task unwinds. No cancel verdict is written. | Terminalised `cancelled`, idempotently. The run is over. |
| Retry budget | Preserved: the release writes no failed ledger row, and the spent attempt stands. | The recorded attempts stand; the run is not resumed. |
| On re-claim | The step ledger replays completed substeps, the chain cursor re-emits only the lost page, and a loop continues at its recorded iteration. | Nothing resumes. |
| Race | An operator cancel that lands mid-drain wins. | Final; a later shutdown signal never downgrades it. |

A body that sees `SHUTDOWN` and returns normally commits `succeeded` if its
claim still holds: a completed result is never discarded by a deploy.

Cancellation is cooperative. A body that never reads the surface is
interrupted by the operator's escalation after `cancellation_grace_period`, or
by the shutdown orchestration's forcing phase. In the normal fleet the wake is
sub-second; a lost notification falls back to the heartbeat poll
(`heartbeat_interval`, default 10 s), so observation is delayed, never lost.

The database fences stay authoritative regardless of what a body observed: a
pending child of a cancelled flow is unclaimable, and the finalize checks the
claim epoch, so a body that misses the signal cannot commit a competing
verdict or fork new work.
