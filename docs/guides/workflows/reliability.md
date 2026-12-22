# Reliability and idempotency

Workflows are designed around the assumption that processes die. A worker can
be killed between two statements, a deploy can replace code mid-run, and a
caller can submit the same request twice. This page explains how runs stay
correct under those conditions, and which knobs exist when you need stronger
guarantees.

## Run keys and idempotency

A run key makes "the same request twice" produce one run. Pass `key=` (the
canonical spelling) or `run_key=` (an accepted alias) to `run()` or
`FlowRunner.create_flow()`:

```python no-exec - excerpt: the claim's three verdicts
claim = await runner.create_flow(input=payload, run_key="research:acme:q3")
# claim.kind is "created", "existing-running", or "existing-terminal"
```

| `claim.kind` | Meaning |
| --- | --- |
| `created` | This call created the run. |
| `existing-running` | Another caller already owns this key and the run is still open. You get that run's id. |
| `existing-terminal` | The key belongs to a finished run. The run is not reused or restarted. |

The terminal verdict is deliberate. A failed run squatting its key silently
would hide the failure, so a replay returns the prior run's id and status and
leaves the decision to the caller: start a new run under a new key.

The packaged `run()` helper is louder: on a terminal replay it re-raises the
prior run's error, and the exception carries `claim_verdict ==
"existing-terminal"`, so a handler can tell a replay refusal from a fresh
failure. An HTTP layer can map the verdicts to 202 for the first two and 409
for the terminal one.

Creation is atomic: the root row, the static nodes, the edges, and the start
event commit in one transaction. A crash at any point leaves either a complete
run or nothing, never a root with no nodes. A run with zero nodes could never
be finalized or pruned, so the `wf_nodeless_root_reap` sweep reaps such a root
as failed if one ever appears.

Cron uses the same mechanism: the schedule slot is the run key, so a
double-fired tick produces one run.

### Substeps

`ctx.substep(name, fn, *args)` records the result of `fn` and replays it on a
retry or a resume instead of calling `fn` again. The record is scoped to the
calling node execution (its job row, plus the loop iteration when there is
one) and to the name. The same name in two nodes, two map children, or two
iterations is a different record.

`ctx.substep` returns `object`: the first run returns `fn`'s result, while a
replay returns the decoded ledger JSON. Validate with
`Model.model_validate(...)` when the body needs a model.

Within one execution, calling a succeeded name again returns the recorded
result. Calling it again after a failure runs `fn` and records the new
outcome; the previous error is replaced and logged. Calling a name that is
still running (for example from two tasks in one `asyncio.gather`) raises
`DuplicateSubstepError` before claiming anything, so give concurrent substeps
distinct names.

`idempotent=False` writes no row and is exempt. Use it for calls whose repeat
is harmless or handled elsewhere.

Substeps do not hold a connection between the claim and the terminal write.
Holding one would collapse a wide fan-out's concurrency to the number of
dispatcher connections, so the request and the result are two short
statements on their own pool checkouts.

## Execution model

Every node, map child, and loop iteration is a row in `jobs`. The claim path
is the ordinary one: workers claim rows, heartbeats renew leases, and a lapsed
lease is reclaimed.

A node's completion runs in two steps:

1. The result write, guarded by the claim (worker, attempt, and claim epoch).
   A row whose claim was reclaimed updates nothing. The result, the step
   ledger's terminal record, and any captured error commit together.
2. Only if step 1 updated a row, the join counter is decremented for the
   node's outgoing edges, and a join that reaches zero fires once, inside the
   same transaction.

The `wf_edge` table is the truth for dependencies; the `deps_pending` counter
on a row is a cache. The maintenance sweep re-derives counters from the edge
ledger, so a crash between the two steps is repaired without replaying work.

The guarantee this gives you: a node body runs at least once — a claim whose
worker dies is reclaimed and re-run — and database effects written through the
ledger and the composite arbiter happen exactly once. Make external side
effects idempotent. `ctx.substep` replays a result only after its terminal
write commits; a crash after `fn` performs an external effect but before that
write can repeat the effect on the next attempt.

### Cancellation is fenced

A cancel flips the run root first, and every other statement re-checks flow
status inside its own statement: the join fire, the dispatch claim, and the
finalize. A pending child of a cancelled flow is unclaimable, so cancelling a
run stops its work without a race.

## Failure propagation

When a parent node fails for good (its retry ladder is exhausted, or the
failure is not retryable), each join that counts it applies that edge's
declared policy.

**`fail_closed`** (the default) fails the run:

- The join row is marked `blocking_reason='failed_parent'`, with the failed
  node's id and key recorded beside it.
- Running peers are cancelled with `error_class='CancelledByPeerFailure'`
  and `metadata.peer_cancel = {"by": "peer_failure", "cascade_from": ...}`.
- The flow root becomes `failed`.

Peers are cancelled only on a terminal failure, not on an intermediate
attempt, so a long retry ladder keeps its peers running until it exhausts.

**`collect`** absorbs the failure:

- Each failed child contributes a `FailureInfo` item to the join row's
  `metadata.failures` array, with the error class, message, traceback,
  attempt history, node key, map index, and policy.
- The join fires with the survivors' results, and the run succeeds with the
  partial result. The failure detail lives on the ledger and the attempt
  rows; the join row carries a bounded summary.
- A skipped child contributes no ledger attempt.

The array is capped at 64 KiB. Past the cap the row keeps a `__truncated__`
count and a pointer to the detail rows, so the record never loses the
information.

One caveat: a child killed mid-attempt reaches the `crashed` terminal through
lease reclaim, and a crashed child currently contributes no `FailureInfo`
item. Its slot in a packed list is `null`, and a decode into a typed union
fails loudly rather than silently substituting a value. If you need to
tolerate crash-class children, type the join's union accordingly or decode
defensively, and read the crash record from the child's own row.

## Retries and backoff

| Knob | Where | Meaning |
| --- | --- | --- |
| `max_attempts` | `step()`, `map_source()`, `route()`, `@app.actor()` | Body-failure attempts before the node fails for good. |
| `retry_kind` | `step()`, `@app.actor()` | `"permanent"` means no ladder: the first failure is terminal. |

A transient failure re-pends with a delay of `0.05 * 2**failed_count` seconds:
50 ms, then 100 ms, 200 ms, 400 ms, and so on, uncapped inside the ladder.

Two budgets stack. The retry ladder counts the node's failed ledger rows, and
the crash reclaim counts the row's claim attempts. On a transient step, a
node that never holds or defers can therefore run up to `2 * max_attempts - 1`
times across body failures and crashes. A `permanent` step runs once: its
first crash or failure is terminal.

An infrastructure fault in the runner's own bookkeeping after the body
returned re-pends the row without spending the ladder.

## The cross-run step cache

The run key deduplicates concurrent submissions, and `ctx.substep`
deduplicates work within a run. Neither helps when you re-run the same
expensive body in a later run with the same input. The cross-run cache does:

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
    run,
    step,
)


class Doc(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


calls = {"ocr": 0}


async def ocr(ctx: StepContext, d: Doc) -> Report:
    calls["ocr"] += 1
    return Report(ref=d.doc_id)


async def consume(ctx: StepContext, r: Report) -> str:
    return r.ref


app = WorkflowApp()


@app.workflow("cache_flow")
def cache_flow() -> Promise[str]:
    report = step(ocr, Doc(doc_id="d1"), key="ocr", cache=True, cache_ttl=3600.0)
    return build(step(consume, report, key="consume"))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)

    first = await run(app.get("cache_flow"), pool, schema, input=None, key="cache:demo-1")
    second = await run(app.get("cache_flow"), pool, schema, input=None, key="cache:demo-2")
    receipt = await pool.fetchval(
        f"SELECT metadata->'wf_cache_hit'->>'run_id' FROM \"{schema}\".jobs "
        "WHERE metadata->>'flow_id' = $1 AND step_key = 'ocr'",
        str(second.flow_id),
    )
    print(f"first={first.claim.kind} second={second.claim.kind} ocr_calls={calls['ocr']}")
    print(f"the hit's receipt names the producing run: {receipt == str(first.flow_id)}")


asyncio.run(main())
```

Output on a fresh schema. The second run's body never ran:

```
first=created second=created ocr_calls=1
the hit's receipt names the producing run: True
```

How it behaves:

- **Only successes are stored.** A failed run writes nothing, so a failure
  can never squat an address.
- **A hit goes through the normal finalize.** The body never runs, the
  downstream decodes the same typed value, and the node row records
  `metadata.wf_cache_hit` with the address, the producing run, and the store
  time.
- **The default TTL is 24 hours.** `cache_ttl` requires `cache=True` and must
  be positive. An expired row is a miss, and the next success refills it.
- **The cache is opt-in and dangerous for nondeterministic bodies.** The
  address promises "same body, same input", not "same world". A body that
  reads a clock or a random source with `cache=True` will serve a stale
  answer on purpose.

The address is a hash of the body's own source (module, qualified name, and
source text) plus the wired arguments. Two consequences:

- A changed helper does not change the address. When the helper's behaviour
  changes, change the body's source too, even a comment line.
- The flow input (`ctx.input`) is never part of the address. A body that
  reads `ctx.input` is refused at wiring with `cache=True`, and so is a source
  node doing the same, because one run's answer could be served to another
  run with different input.

To cache per tenant or per input, read the input in an uncached upstream step
and wire the value in:

```python no-exec - excerpt: the uncached step lifts the input into the dataflow
from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, step


class Tenant(BaseModel):
    tenant_id: str


async def read_tenant(ctx: StepContext) -> Tenant:
    return Tenant.model_validate(ctx.input)


async def price_for(ctx: StepContext, tenant: Tenant) -> str:
    return f"{tenant.tenant_id}:price"


app = WorkflowApp()


@app.workflow("tenant_cache_flow")
def tenant_cache_flow() -> Promise[str]:
    tenant = step(read_tenant, key="tenant")
    return build(step(price_for, tenant, key="price", cache=True, cache_ttl=3600.0))


app.get("tenant_cache_flow")
```

Three more declarations are refused at wiring:

- A typed-route source, because a cache hit cannot rebuild the fork.
- A body that returns `Exit`, because the success-only store never sees it.
- A body whose source cannot be read (a builtin, a partial, an `exec`'d
  fragment), because the address cannot be computed and the step would be
  silently uncached.

### Operating the cache

| Command | Purpose |
| --- | --- |
| `taskq wf cache list [--address-prefix P] [--limit N]` | Show cached rows (address, fresh or expired, producing run, store and expiry times) and the hit receipts. |
| `taskq wf cache evict [--address-prefix P] [--flow RUN_ID] [--step STEP_KEY] [--all] [--yes]` | Delete cached rows. Dry run by default; `--yes` deletes. |

`--step` resolves addresses through that step's hit receipts, which is the
only place the address-to-step pairing exists. For an address no receipt
names, use `--address-prefix`. After an eviction the next run is a miss, runs
the body, and refills the cache on success.

Expired rows are pruned by the leader's `wf_step_cache_retention` sweep,
controlled by `TASKQ_WORKFLOW_STEP_CACHE_SWEEP_PERIOD` (default 1 hour;
`timedelta(0)` disables it).

## Chain execution policy

A chain step, a whole chain, and a chain source can share one execution policy
instead of repeating placement and capacity on every step.

```python no-exec - excerpt: one policy, resolved per target
from taskq.workflows import ExecutionPolicy

policy = ExecutionPolicy(actor="gpu-workers", queue="gpu", max_concurrent=4)


Step(body=screen_app, outcomes=ScreenOutcome, route=..., policy=policy)
Chain(name="gpu-chain", start="screen", steps={...}, default_policy=policy)
chain_source(CHAIN, source_body, key="source", policy=policy)
```

`ExecutionPolicy` carries `actor`, `queue`, the rate-limit and reservation
declarations, `max_concurrent`, `result_ttl`, `capacity_owner`, `priority`,
`start_to_close`, and an optional `RetrySpec`. Omission (`None`) inherits the
next layer; the `CLEAR_POLICY` sentinel clears an inherited value explicitly.

The precedence is: the target's own policy, then the target actor handle's
defaults, then the chain default, then compatibility placement. A run's
explicit `priority=` still outranks all of them, including rows forked later.
Contradictory declarations fail at build with `E21-execution-policy`; an
equivalent redeclaration is accepted.

A chain source's policy comes from its own arguments and handle, never from
`Chain.default_policy`, because the source is not a record leaf. The same
resolved target governs chain starts, routed forks, row stamps, boot cohort
projection, and retry lookup.

### Retry declarations

`RetrySpec` wraps a validated `RetryPolicy`. Its `exceptions` map accepts
exception classes mapped to a canonical retry kind, a `RetryOverride`, or a
`WorkflowRetryOverride`. The most specific class wins, and a mapped `None`
selects the default policy rather than falling through. A custom `classifier`
falls back safely if it raises or returns a malformed value.

Only body-raised exceptions enter a `RetrySpec`. Engine authoring faults,
`Snooze`, `RetryAfter`, deadline enforcement, cancellation, and infrastructure
persistence faults stay in their own domains.

Declared `exponential`, `linear`, and `fixed` curves share the live ladder's
backoff arithmetic. New workflow declarations reject `time_budget` (use
per-attempt `start_to_close`) and reject `indefinite`. Already-persisted legacy
rows keep their vocabulary. A legacy `retry_kind="permanent"` normalizes to
`non_retryable`, which also outranks a consuming `RetryAfter`.

`WorkflowRetryOverride(delay=..., consume_budget=False)` does not consume
`max_attempts`, does not advance the failure ordinal, and does not increment
`snooze_count`, but it must declare a positive finite `non_consuming_limit`. At
the bound the step terminates with `RetryDeferralBudgetExceeded`. A
non-consuming `Snooze` without such a declaration stays unbounded, which is a
documented compatibility limitation rather than a guarantee.

A chain keyed reservation whose name depends on a record must use
`FiniteReservationCohort(ref=..., keys=(...))`, which materialises exactly
those slots at boot. Emit and fork verify the payload-derived name is in the
set, and an arbitrary new per-record slot is refused rather than created.

### Authored terminal effects

`RetrySpec(on_exhaustion=TerminalEffect(body=..., policy=...))` declares one
typed effect for a step that exhausts its budget. The effect's own
`ExecutionPolicy` must name a non-empty `actor` and `queue`; its retries,
priority, deadline, reservations, and dependencies run through the ordinary
worker path. The body receives `(ctx, event: ExhaustionEvent)` with the flow,
node and record identity, attempt, `run_epoch`, the current record, an
`ErrorInfo`, and the terminal reason.

On a winning terminal, the node's result, its failed ledger row, and one stable
`wf_outbox` intent commit together. Replay and idempotency materialise exactly
one ordinary job, and a later cancel cannot erase an already committed intent.
Callback execution is at least once, so make external calls idempotent. There
is no generic `exactly_once=True` flag. The effect's completion is its job's
terminal write plus your own idempotent domain closure; a root status of
`failed` or `cancelled` does not prove the effect has run.

## Run reservations and active-run limits

These are the workflow-level bounds in the
[Concurrency and fairness](../concurrency-and-fairness.md) decision guide. A node
`reservations=` bounds that node, while a run-level declaration bounds the whole
graph or the number of open runs.

`reservations=` on a node bounds that node: the slot is taken at claim and
returned at terminal. When a whole graph must not overlap another run's graph,
declare the bound on the workflow instead:

```python
from datetime import timedelta

from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

app = WorkflowApp()
tenant_imports = ConcurrencyReservation(name="tenant-import", slots=1, lease=timedelta(minutes=30))


async def fetch(ctx: StepContext) -> str:
    return "tenant documents"


async def publish(ctx: StepContext, fetched: str) -> str:
    return fetched


@app.workflow("tenant_import", run_reservations=(tenant_imports,))
def tenant_import() -> Promise[str]:
    fetched = step(fetch, key="fetch")
    return build(step(publish, fetched, key="publish"))


app.get("tenant_import")  # compile and validate the declaration
```

`run_reservations=` accepts a bucket name, a `ConcurrencyReservation`, a
`KeyedReservationRef` (resolved from the run input, one bucket per run), or a
`FiniteReservationCohort`. The names are resolved once at create and stored on
the root row, so every later reader sees one set of names.

The hold belongs to the run, not the worker: the slot row has the run's root
id and no lease or expiry, so a worker kill, a retry, a human hold, or a timer
cannot release it. Two runs of a `slots=1` bucket never interleave their
graphs. The slot is taken when a node is admitted and released when the run
drains. A root that terminalises with no live graph work releases its seats in
the same transaction. An operator cancel can terminalise the root while bodies
are still unwinding; their seats remain held until the last body finishes and
the post-cancel drain releases them. The maintenance sweep
`wf_run_reservation_reclaim` is the backstop for a crash between acquisition
and release.

A run-level bucket that overlaps a bucket the same workflow's nodes acquire is
refused at compile. A child flow whose reservations intersect a live
ancestor's is refused at spawn with `RunReservationAncestorConflictError`; a
child whose bucket only resolves at runtime fails its first attempt with the
same error instead of waiting forever.

Guarded runs require a schema-3-capable worker and refuse in-process
execution (`FlowRunner.drive(execute=True)` raises
`WorkflowWorkerCapabilityError`). Deploy the workers first.

Handoff latency is real: a released bucket reaches the next waiter at that
waiter's next claim. Denied waiters back off on 1, 2, 4, 8, 15, and 30 seconds,
each with 20 percent jitter, so a long-contended bucket can take up to about
30 seconds to hand over. There is no sub-second wake.

### Active-run limits

`max_active_runs=N` bounds how many runs of one workflow may be open at once.
Open means `pending`, `scheduled`, or `running`, which includes a run parked on
a hold, a run waiting out a retry, and a run whose nodes are all resting.

```python
from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

app = WorkflowApp()


async def ingest(ctx: StepContext) -> dict[str, int]:
    return {"rows": 0}


@app.workflow("tenant_ingest", max_active_runs=2)
def tenant_ingest() -> Promise[dict[str, int]]:
    return build(step(ingest, key="ingest"))


app.get("tenant_ingest")  # compile and validate the declaration
```

A create past the cap raises `MaxActiveRunsExceededError`, which subclasses
`BackpressureError`, so an HTTP layer that already maps that class to 503 with
`Retry-After` needs no change. The count is taken under a per-workflow
advisory lock; a caller that cannot get the lock in time raises
`MaxActiveRunsLockTimeoutError` (5 seconds by default).

A per-call `max_active_runs=` may only tighten the declared value. Raising it
raises `ValueError`, because the cap is a property of the graph. `None` means
no override, not "disabled". The cap applies to `create_flow`, `run`, and
`ctx.spawn_flow`; a nested spawn that adopts an existing child is not a fresh
run and bypasses it. A create carrying an explicit `run_key` reads that run
before taking any lock, so a webhook retry storm on one key does not queue
behind the cap.

## Windowed deduplication

"At most one run per account per hour" is one declaration plus an identity per
create:

```python no-exec - declaration excerpt: a windowed dedupe
from datetime import timedelta

from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

app = WorkflowApp()


async def reconcile(ctx: StepContext) -> dict[str, str]:
    return {"account": "acct-7"}


@app.workflow("account_reconcile", unique_for=timedelta(hours=1))
def account_reconcile() -> Promise[dict[str, str]]:
    return build(step(reconcile, key="reconcile"))


app.get("account_reconcile")
```

The producer names the entity on the create:
`await runner.create_flow(identity_key="acct-7")`. A second create inside the
window returns the first run with `dedup_reason="unique_for"` instead of
creating another. The window is per workflow and identity, and matches the run
states in `unique_states`. The default declaration is `pending`, `scheduled`,
`running`, and `succeeded`, with `pending` always skipped for workflow roots as
noted below. A deduplicated create consumes no active-run capacity.

Four rules:

- A committed `pending` workflow root is never matched, regardless of what
  `unique_states` contains. A committed root still in `pending` is the
  interrupted-create signature (its create died between the root commit and the
  node rows), so it is an orphan rather than a run. The window skips it and
  creation proceeds to admission, matching explicit `run_key` replay. Skipping
  the orphan does not guarantee insertion: the pending orphan still counts
  toward `max_active_runs` until the nodeless-root reaper clears it after its
  grace window, so a capped workflow can still raise
  `MaxActiveRunsExceededError` until reaping completes.
- An explicit `run_key` wins. Naming an existing run returns that run with
  `dedup_reason="run_key"`, even when another run of the same identity is
  inside the window.
- A window without an identity cannot be enforced. Either side may declare
  `unique_for`, and without `identity_key` the runner warns once
  (`workflow_unique_for_ignored`) instead of pretending.
- Losing the identity lock raises `UniqueForLockTimeoutError`, which is not a
  backpressure error: nothing is saturated, the answer was simply not
  available in time, so retry the same create.

## Run-level terminal hooks

`on_exhaustion` hangs off a node's retry policy. When you want one callback per
run, declare `on_terminal`:

```python no-exec - declaration excerpt: one callback per run
from taskq.workflows import (
    ExecutionPolicy,
    Promise,
    RunTerminalEvent,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    step,
)

app = WorkflowApp()


async def report(ctx: StepContext, event: RunTerminalEvent) -> None:
    # event.outcome is "succeeded", "failed", or "cancelled"; event.flow_id,
    # event.run_key, event.run_epoch, event.error, and the failing node keys
    # are the run's own terminal facts.
    print(event.flow_id, event.outcome)


async def import_rows(ctx: StepContext) -> dict[str, int]:
    return {"rows": 0}


@app.workflow(
    "tenant_import_report",
    on_terminal=TerminalEffect(
        body=report, policy=ExecutionPolicy(actor="reports", queue="default")
    ),
)
def tenant_import_report() -> Promise[dict[str, int]]:
    return build(step(import_rows, key="import"))


app.get("tenant_import_report")
```

The hook is an ordinary bounded job, materialised through the same outbox the
join fires use, with its own actor, queue, retry policy, priority, deadline,
and reservations. It receives a frozen `RunTerminalEvent`.

The guarantees:

- One durable intent and one queue row per `(flow_id, run_epoch)`. A manual
  node retry advances `run_epoch`, so the reopened run earns its own intent.
- Callback execution is at least once. A crashed worker re-runs the body.
- It is resolved from the run's own rows, never another run's. A child run
  settles its own hook.
- A run whose body was reclaimed and whose budget is spent ends `crashed` or
  `abandoned`, and its hook still fires with `outcome="failed"` and the
  engine's error class.

A run settles when its root is terminal and no ordinary node of its graph can
still do work. A fail-closed cascade can terminalise the root while a peer
body is still running; the hook waits for that body. Post-terminal
obligations, such as a node's `on_exhaustion` effect or a loop's escalation
row, are excluded so they cannot hold the hook open.

Exactly-once domain effects are yours to build: write an idempotency marker
keyed by `(flow_id, run_epoch)` and the domain write in one transaction. The
engine guarantees the intent's and the job's uniqueness; your database
constraint guarantees the marker's.

A payload-keyed rate limit or reservation on the hook is refused at
declaration (`WorkflowPolicyError`) because there is no payload to derive a
bucket from. A workflow with a hook stamps `required_worker_schema = 4` on its
runs, so an older worker never claims one, and in-process execution refuses
the guarded run.

## Redeploys and in-flight runs

A redeployed definition is adopted by in-flight runs at each node's next
claim. The graph's structure is the create-time snapshot: nodes, edges, and
wiring never change mid-run. Bodies resolve from the current registry at claim
time, falling back to the compiled node's own body. Keep node keys stable
across deploys and a redeploy simply runs the new code for the remaining
nodes.

Every claim stamps `jobs.code_version`, a content hash of the body's module,
qualified name, and source. That is how you see which side of a deploy an
attempt ran on:

```sql
SELECT step_key, attempt, code_version
FROM taskq.jobs
WHERE (metadata->>'flow_id')::uuid = $1
ORDER BY id;
```

A node whose rows carry two different hashes was executed across the deploy.
A body whose source cannot be hashed (a builtin or a partial) records `NULL`
and logs the loss; the claim never fails for it.

There is no per-run code lock in this release. If a run must not continue on new
code, cancel it and start a new run under a new key.

The edge cases all re-enter the new body at the next claim:

- A run mid-loop resumes the iteration with the new code, and an unkeyed spawn
  inside that iteration can mint its child again. Drain or cancel the run when
  a duplicated child side effect is unacceptable.
- A run mid-wait resumes with the new body, and the answer queue still replays
  the delivered answers, so the operator is never asked twice.
- A cached step gets a new address, because the hash includes the body's
  source, so new code never reads an old cache line.

**Renaming or removing a node** is the sharp edge. A run that reaches a node
key present in its snapshot but absent from both the current registry and the
compiled graph fails with `VanishedNodeError`, and the run follows failure
propagation. To find the affected nodes before you cancel:

```bash
taskq flows status <run_id> --app myapp.workflows:app
```

The command compares the run's node inventory against the current registry and
names the nodes it cannot find. The remedy is cancel and re-run.

A mid-map redeploy can mix results from two code versions in one run, because
children claim one at a time. The per-node `code_version` stamps are how you
see it. Cancel and restart, or redeploy the old definition to let the run
finish first.
