# Workflows API reference (`taskq-py[flows]`)

The flow API is the authoring surface over the DAG engine. The import rule:
`import taskq` never imports this package. The sanctioned entry is `import
taskq.workflows`, or a submodule, by a caller that opted into the
`taskq-py[flows]` extra. The engine has no dependencies beyond the core package;
the extra carries no requirements of its own.

The guides are the tutorial and this page is the dictionary. The
[workflows guide](../guides/workflows.md) teaches the wiring, joins, routes,
retry ladder, dependency injection, and the body's input channels. The
[rate limiting guide](../guides/rate-limiting.md) owns the `rate_limits=`
authoring surface and explains which execution path honors the buckets. The
[progress guide](../guides/progress.md) owns run display and the listener
surfaces.

## A complete example

```python
from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, gather, step


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


app = WorkflowApp()


@app.actor(queue="cpu")
async def fetch(ctx: StepContext, params: Ingest) -> Report:
    return Report(ref=f"r-{params.doc_id}")


@app.actor(queue="cpu")
async def summarize(ctx: StepContext, reports: list[Report]) -> dict[str, int]:
    return {"count": len(reports)}


@app.workflow("doc_ingest")
def doc_ingest() -> Promise[object]:
    fetched = step(fetch, Ingest(doc_id="d1"), queue="cpu")
    both = gather([fetched])
    return build(step(summarize, both, queue="cpu"))


compiled = app.get("doc_ingest")
compiled.validate()
print(compiled.mermaid())
```

`Promise[T]` is the wiring. A promise consumed downstream becomes an edge, and a
call with several promise arguments is the fan-in join whose user body is that
node's body. Plain types travel as data. Nothing about the tree is stored: the
graph is spelled by the wiring and compiled fresh, and the same module compiles
to the same bytes.

## The wiring verbs

| Verb | Signature | Notes |
|---|---|---|
| `step` | `step(body, *args, key=None, actor="wf", queue="default", on_failure="fail_closed", max_attempts=None, retry_kind=None, skip=None, gates=(), progress_schema=None, rate_limits=(), max_concurrent=None, reservations=(), result_ttl=None, priority=None, start_to_close=None, cache=False, cache_ttl=None)` returns `Promise[R]` | Promise arguments become the node's incoming edges (several means a fan-in). Plain arguments are the node's data, in signature order. `max_attempts=None` is the unset sentinel: the wired actor handle's declared `max_attempts` applies when it declares one, otherwise the three-attempt default. Omitting the argument and passing `3` explicitly are different declarations, and the step's explicit count wins over the handle's. `skip` is a dispatch-time predicate, refused on a fan-out source (`map_source`, `route`) with `E22-skip-fan-out-source`; return `[]` from the source body instead. `progress_schema=` declares the payload schema that `ctx.progress` emissions are validated against. `priority=` sets the node rows' claim order: the value lands in `jobs.priority`, which the dispatch claim orders by. `None` means the actor's declaration applies, or the column default `0`. Precedence: per-call override, then the step's declaration, then the actor's declaration, then the default. The capacity terms mirror `@app.actor`, and an explicit step value overrides the handle's, never the reverse. `rate_limits=` stamps bucket names onto the row metadata, honored at the fleet's dispatch claim; a denial snoozes the row without spending budget. `max_concurrent=` is a per-round admission damper seeded on the cohort's `actor_config`, not a strict cap; declare `reservations=` when the bound must hold. `reservations=` takes a list of `ConcurrencyReservation` whose slot rows the boot materializes; an unnamed or malformed entry parks the row fail-closed with a loud error. `result_ttl=` is the node result's in-database TTL in seconds, stamped on the succeeded terminal row from the cohort's stored term. `max_pending` is deliberately absent: the engine's inserts bypass enqueue admission, and a claim-side gate would wedge the backlog. `cache=True` opts into the cross-run cache, where the result serves a later run of the same body and input; `cache_ttl` is the in-database expiry in seconds, default 24 hours. Cache hazards are refused at the wiring with `E17` to `E20`: the cache address covers the body's own source and the wired arguments, so a changed helper is invisible to it (bump the body's own source when the closure changes); the flow input never enters the address, so a body reading `ctx.input` is refused as a cross-tenant leak; a typed-route source carrying `cache=True` is refused because the hit path cannot rebuild the route fork; an `Exit`-returning body is refused because the success-only store would silently never cache it; and a body whose source cannot be verified is refused rather than silently left uncached. |
| `gather` | `gather(promises, *, on_failure="fail_closed")` maps `list[Promise[A]]` to `Promise[list[A]]` | The all-upstream join, flat, with the element type preserved: a homogeneous join over `Promise[Report]` values is a `Promise[list[Report]]`, and a heterogeneous join upcasts honestly to `Promise[list[object]]`. `gather([])` is refused at the verb. |
| `route` | `route(source, arms, *, queue="default", on_failure="fail_closed", max_attempts=3, aggregate=None, child_driven=False)` maps `Promise[list[S]]` and a mapping of member type to `RouteArm[R]` or a callable to `Promise[list[R]]` | The typed route. The source body returns the element list, and `arms` maps each union member's type to its branch body. Each element runs its own type's branch as a fresh job named `<source>.item:<module.qualname>`, the branch's placement stamps the child's queue and actor, and the derived `<source>.join` packs the branches' return values verbatim. A branch returning `list[X]` packs that list as one element. Totality is fenced three ways: the verb refuses a non-total route, `E15-route-totality` re-proves it from the compiled graph, and a body that lies about its union raises `RouterNotTotal` at runtime. The router takes a list source; a single-value `Promise[A \| B]` is refused at build, because the chain step's in-body `Route` is the single-value routing face. `aggregate=` declares a read-side function over the children's decoded results: it is recorded on the workflow definition and evaluated at read time without writing, through `read_map_aggregate(pool, wsql, flow_id, parent_id)`. `child_driven=True` lets the join count terminal children from the edge ledger instead of the fan-in bound. Per-branch placement and admission use `RouteArm(body=fn, actor=None, queue=None, rate_limits=(), max_concurrent=None, reservations=(), result_ttl=None, priority=None, start_to_close=None, capacity_owner="operator")`, where `queue=None` inherits the route's `queue` and `actor=None` inherits the source's actor. A bare callable becomes `RouteArm(body=fn)`. The capacity fields are the branch's own declaration: a capped handle wired under an actor override has to re-declare its terms here, and an override that would drop them is refused at the wiring. `priority=None` means the branch does not override, so the source node's resolution applies; the branch may raise or lower freely, and the join keeps the source's value. `capacity_owner` is the branch's own declaration and is never inherited by the other branches or the join. |
| `chain_source` | `chain_source(chain, source_body, *args, key=None, actor="wf", queue="default", max_attempts=3, policy=None)` returns `Promise[None]` | The streaming chain's source. `source_body` is a paged generator, and each `ctx.emit_batch` yield is one page's emit transaction. The chain's step rows exist only from the emit onward, and the runner routes them from the compiled chain rather than as graph nodes. |
| `chain_barrier` | `chain_barrier(source, *, actor=None, queue=None)` returns `Promise[ChainBarrierSummary]` | The all-emitted barrier over a `chain_source`. The derived `<source.key>.barrier` node arms at create with its dependency reserved and no edge from the source, then hands a `ChainBarrierSummary` downstream once the source has finished emitting and every emitted record's chain branch is terminal. It is fail-closed only, with no `on_failure` collection mode. `actor=None` and `queue=None` inherit the source's resolved placement, an explicit value overrides that field alone, and empty values are refused at build. The barrier and every static node downstream do not occupy the run's in-flight budget while their dependencies are pending, so a barrier behind a full page cannot deadlock its own chain. |
| `map_source` | `map_source(source, body, *, queue="default", on_failure="fail_closed", max_attempts=3, aggregate=None, rate_limits=(), child_driven=False)` maps `Promise[list[T]]` and a body to `Promise[list[R]]` | The map: the source's finalize forks one fresh job per item with its own ledger identity, and the join collects. One map per source, because a node finalizes once. The join key is derived as `<source>.join`, since the fork addresses the map join by the source's own key; a custom join key is refused rather than ignored. `aggregate=` and `rate_limits=` behave as on `route`, with `rate_limits` applying to the children. `child_driven=True` lets the join count terminal children from the edge ledger. The dict form `{Type: branch}` is the typed route and lowers the same way. |
| `sink` | `sink(*promises)` returns `None` | Explicit fire-and-forget. The sink is recorded in the compiled metadata, never silent. |
| `build` | `build(result, *residuals)` maps `Promise[R]` and `Promise[Never]` to `Promise[R]` | The terminal completeness point: it names the result and accounts for every residual. The residual slot is `Promise[Never]`, a produces-nothing body's handle, and because `Promise` is covariant every real data handle in the slot is a type-checker error. That is the static half of `E2-produced-never-consumed`. |
| `loop` | `loop(name, body, *, initial=None, carry_type=None, until=None, max_iterations=None, budget_s=None, on_exhausted="escalate", escalates_to=None, gates=())` returns `Promise[Any]` | The loop node, described below. `initial=` is the initial carry value, `carry_type=` declares the carry type and is derived from the instance when `initial=` is a model, `until` is awaited per iteration as `Callable[[], Awaitable[bool]]`, and `gates=` declares the body's hold gates for the admin resolve and deliver routes. |

## Typed chain execution policy

`Step[Record, Outcome]` keeps its body's record and outcome types and accepts
`policy=ExecutionPolicy(...)`. `Chain(default_policy=...)` supplies record-leaf
defaults, and a source's `chain_source(policy=...)` remains its own declaration.
`None` means inherit at every layer, and `CLEAR_POLICY` is the explicit
clearing sentinel. Equivalent redeclarations are accepted; contradictory ones
raise `WorkflowPolicyError` (`E21-execution-policy`) before any row exists.

`ExecutionPolicy` is frozen and typed. Placement uses strings, reservations and
rate limits reuse their existing declarations, capacity ownership is the
existing `CapacityOwner`, priority and `start_to_close` use their existing
domains, and retry is `RetrySpec`, which wraps the shared validated
`RetryPolicy`. Its typed exception map supports subclass precedence and `None`
as an explicit default-policy result, and `RetrySpec` also accepts an isolated
classifier.

The workflow-only `WorkflowRetryOverride` may advertise `delay=...,
consume_budget=False` without changing the vanilla `Retry`, `RetryDecision`, or
`RetryOverride` types. Such classifications require a positive finite
`RetrySpec.non_consuming_limit` and increment the durable
`metadata.wf_retry.non_consuming_count` under the existing claim fence. The
limit has its own terminal `RetryDeferralBudgetExceeded` and never advances a
source's logical failure ordinal or consumes `max_attempts`. New workflow
policies reject `time_budget` and `indefinite` with actionable validation, and
saved legacy rows are not reinterpreted. Generic legacy `Snooze` and
non-consuming `RetryAfter` remain compatibility behavior.

Dynamic chain reservations whose keys vary per record must declare
`FiniteReservationCohort(ref=..., keys=(...))`. The key function decides each
concrete name deterministically, emit and fork refuse names outside the finite
set, and worker boot registers and materializes exactly those slot rows.
Per-record slot creation with arbitrary cardinality, or identity derived from a
process hash or modulo, is not a supported policy.

`Step.outcomes` still accepts the enum or type-union route vocabulary. The
`Chain.steps` container is heterogeneous by design, and each step carries its
own record and outcome typing. `ExecutionPolicy` has no terminal-effect callback
field: a terminal effect is declared only through
`RetrySpec(on_exhaustion=TerminalEffect(...))`, and retry configuration never
implies one.

The full precedence, retry, strict-reservation, capacity-owner, deadline,
legacy-default, and failure-boundary rules are in [the workflows
guide](../guides/workflows.md).

## Emit backpressure (`max_in_flight`, `EmitBackpressure`)

`@app.workflow(name, ..., max_in_flight=N)` declares the run's whole-page
materialization bound. `None` is explicitly unbounded, and the unset default is
1000.

Every `ctx.emit_batch` call admits its whole page against the run's real rows as
they stand at the call: the other live rows plus their valid page-width
reservations, with the running source's own row excluded. The check runs once
outside the transaction and again inside it under the run's intent and admission
lock, so concurrent emitters of one run cannot both admit past the bound.

Only a compiled `chain_source` node owns this surface. It is the one node kind
carrying the durable `wf_source_logical_attempt` that the park restores, so its
replay resumes at the same `ctx.attempt` the run's wait answers were minted
under. Calling `ctx.emit_batch` from any other body, or letting an
`EmitBackpressure` escape one directly, inside an `ExceptionGroup`, or through
an explicit `__cause__`, fails closed deterministically with
`taskq.workflows.EmitOutsideChainSourceError`. No emit child, edge, or cursor is
written, nothing parks, and the node terminal-fails on its first attempt with
that class on the record, unless another deterministic authoring failure in the
same exception tree takes precedence. A `loop` body carries no claim view, so
`ctx.emit_batch` there raises `WorkflowRunError` before reaching the emit
surface, and a raised `EmitBackpressure` exhausts the loop as a body failure
whose record names `EmitOutsideChainSourceError`. The remedy is in the message:
move the emit into a `chain_source(...)` body.

When the page does not fit, `emit_batch` raises
`taskq.workflows.EmitBackpressure`, a typed capacity control rather than an
error. No child, edge, or cursor row exists when it escapes. The source runner
then parks the claimed source:

- `status='scheduled'` with `scheduled_at` holding the park instant, which is
  not a due date: no lease, no worker slot, no heartbeat
- the physical attempt refunded, so `max_attempts` is never consumed
- the current ledger claim resting `awaited`, never `failed`
- an exact marker (`metadata.blocking_reason='backpressure'` plus the typed
  deferral and the version-1 record) carrying the page width, bound,
  outstanding count, and deferral and wake counters

The body's `ctx.attempt` does not move.

Wake-up combines a threshold-created durable intent with an event-driven drain.
Each terminal or park event checks the exact marker once, and only a
marker-positive event whose oldest fitting waiter newly fits creates the durable
promotion intent, plus its accelerator notification, in the same transaction.
The drain is the producing route's own post-commit call, the maintenance
leader's notification, leadership, or reconnect branches, or the bounded
maintenance-interval fallback. It promotes the oldest fitting waiter to
`pending` under the run's advisory lock, attaches a durable page-width
reservation, and removes the marker atomically.

A reserved replay may present fewer records than its reservation and may not
present more. The excess raises `taskq.workflows.EmitReservationExceededError`
with nothing written, and the source terminalizes on the first violation through
the deterministic grant-violation path without spending retry budget, its
reservation removed in the same winning terminal statement. That error is
distinct from a genuine `PageDivergedError`, which is an idempotency arbiter
collision whose remedy is a cursor re-sync.

A parked source under a terminal root is never re-armed; an operator cancel
terminalizes and fences it. Real failures such as body errors, diverged cursors,
and poisoned pages are unaffected and still consume the retry ladder. A
committed terminal-root failure after a genuine child failure exhausted its
retry policy, while an exact parked source still holds un-emitted work
(including the first page when no cursor has committed, since an absent key
means zero pages committed), fences the parked source with the durable
`error_class='WorkflowNotDrainingError'`, a string value rather than an
importable class.

The admin surface renders a parked source as scheduled with the backpressure
marker, shown as `deferred (backpressure)` with the park time and never a next
fire, and never as a failure.

`ctx.emit_batch(..., backpressure_timeout_s=...)` is accepted for compatibility
and is diagnostic input only: no value turns healthy saturation into a failure.
A page whose width alone can never fit under the declared bound raises
`ValueError` immediately, so shrink the page or raise the bound.

## The streaming source's caller-owned transaction (`conn=`)

`ctx.cursor(conn=conn)` and `ctx.emit_batch(children, cursor=..., conn=conn)`
join a transaction the source body already owns. Pass an open `asyncpg`
connection with an active transaction, and your application writes, the page's
chain-start children, their edges, and the cursor checkpoint commit or roll back
together.

```python no-exec - the importer's own pool, tables, and staging helper
from taskq.workflows import StepContext, chain_start


async def import_page(ctx: StepContext) -> None:
    async with app_pool.acquire() as conn:
        async with conn.transaction():
            seen = await ctx.cursor(conn=conn)  # committed checkpoint
        raw_page = seen.get("page", -1)
        start = raw_page + 1 if isinstance(raw_page, int) and not isinstance(raw_page, bool) else 0
        for page in range(start, len(pages)):
            async with conn.transaction():  # one commit per page
                await stage_application_rows(conn, pages[page])
                await ctx.emit_batch(
                    [
                        chain_start(CHAIN, record, map_index=index, trace_id=f"row-{index}")
                        for index, record in pages[page]
                    ],
                    cursor={"page": page},
                    conn=conn,
                )
```

`conn` must be an `asyncpg.Connection` or an `asyncpg.pool.PoolConnectionProxy`.
Other wrappers, such as SQLAlchemy's `AsyncConnection`, are refused with
`taskq.workflows.EmitTransactionError`; unwrap to `.driver_connection` or open
the transaction on an asyncpg connection or pool.

**One-round-trip preflight.** Before taking any lock or writing, `emit_batch`
and `ctx.cursor(conn=...)` inspect `conn` with `pg_catalog`-qualified reads that
a caller-modified `search_path` cannot spoof: `transaction_isolation`,
`transaction_read_only`, `current_database()`, and
`(pg_control_system()).system_identifier`, together with asyncpg's `is_closed()`
and `is_in_transaction()`. Anything other than an asyncpg-owned, open,
`READ COMMITTED`, read-write transaction on the pool's own database and cluster
raises `EmitTransactionError`, a deterministic `WorkflowRunError` subclass that
is never retried and never parked. A raw-SQL `BEGIN`, meaning a transaction
asyncpg did not open, is refused by the managed savepoint described below, which
converts asyncpg's `InterfaceError`. Roles without `pg_control_system` access
are refused fail-closed too. Transport and aborted-transaction errors propagate
unchanged.

Cluster identity is `(current_database(), system_identifier)`, resolved once per
pool and cached. It is primed before a `chain_source` body runs, so the page's
own `conn=` call resolves it from the cache and performs no pool acquire. If the
pool cannot be read, the prime is a logged best-effort miss and never fails the
body. What a page that then passes `conn=` sees depends on why the prime missed:
a restricted `pg_control_system` role is an authoring or configuration error and
is refused deterministically with `EmitTransactionError`, while a saturated pool
is transient and raises a `TimeoutError` after the one-second bounded
checkout. The runner reclaims the attempt without spending its retry budget, so
the next claim completes the source once the pool frees a connection. A page
that does not pass `conn=` is unaffected either way. A writable physical
clone from `pg_basebackup` or PITR keeps the same `system_identifier`, so this
check cannot tell it apart from the primary cluster; point `conn` at the pool's
own cluster yourself.

Guarantees and caller responsibilities:

- **Single-task connection ownership.** asyncpg keeps one top-level transaction
  per connection, and a concurrent `async with conn.transaction()` silently
  becomes a nested savepoint whose commit only runs `RELEASE SAVEPOINT`. TaskQ
  refuses an overlapping in-flight `conn=` call on the same connection, keyed on
  the connection object, so one connection serves one unit of work at a time.
  Parallel pages need one connection each.
- **Savepoint isolation.** Each `conn=` page runs inside `async with
  conn.transaction()`, a savepoint within your open transaction. If
  `EmitFencedError`, `PageDivergedError`, or `MapIndexExhaustedError` is raised
  and caught, the savepoint rolls back and committing your outer transaction
  leaves no leaked children, edges, or cursor changes.
- **No TaskQ pool acquires.** Every emit and cursor statement runs on `conn`.
  The only thing read from the pool is its `(database, cluster)` identity, which
  is cached per pool and primed before a `chain_source` body runs.
- **Whole-page poison refusal.** Under `conn=`, any `map_index` past the
  schema's ceiling raises `MapIndexExhaustedError` before any write, so a
  partial page is never committed.
- **Admission lock ordering.** After confirming the page fits, a `conn=` page
  takes `pg_catalog.pg_advisory_xact_lock(hashtext(<flow_id>))` before touching
  the source row, on both the reserved-replay and unreserved paths, which
  prevents lock-order inversion across multi-page transactions. If a locked
  recheck rejects the page inside its savepoint, rolling back the savepoint
  releases the lock immediately. An admitted page's `RELEASE SAVEPOINT` holds
  the lock until your outer commit or rollback, serializing sibling emitters and
  the promotion drain for that run.
- **Codecs and `search_path` safety.** JSONB parameters are bound text-first
  (`::text::jsonb`, `::text[]::jsonb[]`), so custom `jsonb` codecs on your pool
  cannot corrupt payloads or cursors, and every emit statement is
  `pg_catalog`-qualified. The `INSERT INTO jobs` also fires the invoker-rights
  `notify_job_insert` trigger under your session's `search_path`, so keep
  `pg_catalog` reachable and unshadowed; a schema that defines its own `text` or
  `convert_to` ahead of `pg_catalog` breaks the trigger. That misconfiguration
  is refused deterministically as `EmitTransactionError` and rolls the page
  savepoint back whole.
- **Lease refresh without session settings.** The cursor checkpoint refreshes
  `last_heartbeat_at` and `lock_expires_at` from the claim's lease and leaves a
  one-lease reclaim deferral on commit, so a caller that commits slightly past
  its emit-time lease is not reclaimed mid-page. TaskQ never issues `SET LOCAL`
  on `conn`, because such a setting would leak past `RELEASE SAVEPOINT` into
  your outer transaction.
- **Capacity control still applies.** If the page does not fit,
  `EmitBackpressure` is raised with nothing written and your transaction remains
  usable. Let it escape the caller body: the park, and the resume from the last
  committed checkpoint, happen only because that control signal reaches the
  runner. Catching and swallowing it returns your body normally, the source then
  finalizes `succeeded` with its previous cursor, and the refused page is
  silently omitted from the run.

**Keep transactions short.** Heartbeats renew other jobs with `SKIP LOCKED`, so
holding the source row does not stall sibling renewals on the worker. However,
the source row's own lease cannot be renewed until your transaction commits. Long
caller transactions also hold the run's admission lock and, past `lock_lease`,
trigger the `TaskQRunningLeaseExpired` alert (see the runbook).

**Fleet only.** Re-stamping the claim lease requires a real lease.
`workflows.run()` constructs `FlowRunner` without `lock_lease=`, so `conn=`
emits under it raise `EmitTransactionError`. Run under a fleet worker or an
explicit `FlowRunner(..., lock_lease=...)`.

## The all-emitted chain barrier (`chain_barrier`, `ChainBarrierSummary`)

`chain_barrier(src)` wires a derived `<src.key>.barrier` node over a
`chain_source`. It resolves once the source has succeeded and every emitted
record's chain branch is terminal, then passes a `ChainBarrierSummary`
downstream.

```python no-exec - the consumer body is the application's own
from taskq.workflows import (
    ChainBarrierSummary,
    Promise,
    StepContext,
    build,
    chain_barrier,
    chain_source,
    step,
)


async def commit_import(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    await write_import_manifest(summary.source_key, summary.emitted_records, summary.cursor)
    return summary.model_dump()


@app.workflow("durable_import", max_in_flight=2)
def durable_import() -> Promise[dict[str, object]]:
    src = chain_source(CHAIN, source_body, key="import", actor="import-runner", queue="import-q")
    return build(step(commit_import, chain_barrier(src), key="commit_import"))
```

The summary:

```text
ChainBarrierSummary(
    source_key: str,             # the source node's key
    emitted_records: int,        # chain-start rows the source emitted
    succeeded_records: int,
    failed_records: int,
    cancelled_records: int,
    cursor: dict[str, object],   # the source's final committed checkpoint
)
```

`emitted == succeeded + failed + cancelled` holds exactly, and a record with
both a failed and a succeeded hop counts once, in `failed_records`. The barrier
body verifies conservation, zero live records, and one group per emitted record
before returning, and fails on any discrepancy.

**Placement and capacity.** `actor=None` and `queue=None` inherit the source's
resolved placement, and explicit non-empty values override individually; empty
or whitespace-only values fail at build. The barrier and all static nodes
downstream are marked post-barrier at create and do not count against
`max_in_flight` while pending, so a barrier behind a full page cannot deadlock
its own chain.

**Fail-closed only.** There is no `on_failure=` collection mode. If the source
fails, crashes, or poisons a page, or any emitted record's chain step fails,
in-flight siblings drain without a peer-cancel storm, the barrier is fenced
`failed_parent`, the run fails with `UnabsorbedNodeFailure` on the root, and
downstream steps do not run. For partial-success workflows, route degraded
records to a fallback step inside the chain, or query the chain rows directly.

**Wait scope.** The barrier waits for every emitted record's chain steps to
reach a terminal state, including steps parked in `ctx.wait_signal(...)` or
`ctx.wait_until(...)` and awaited `ctx.spawn_flow(...).wait()` child flows. It
does not wait for detached fire-and-forget `spawn_flow` children or for
asynchronous terminal effects declared with `RetrySpec(on_exhaustion=...)`.

**Runtime mechanics and build refusals.** The barrier is created armed
(`deps_pending=1`, `metadata.blocking_reason='chain_barrier'`) with no `wf_edge`
from the source. The engine releases it reactively in the finalizing
transaction of the last branch, or of the source itself when zero records were
emitted, with one `wf_join_fire` row, and the workflow sweep heals any missed
release. Operator retry re-arms a `failed_parent` or `flow_dead` barrier, and
run cancellation fences it like any waiting row. Build-time refusals: a
non-`chain_source` parent, a second barrier on the same source, a cross-graph
source, and a downstream consumer incompatible with `ChainBarrierSummary`.

## The loop (`loop`, `Done`, `Refine`)

`loop(name, body, ...)` wires a loop node. Each iteration is fresh jobs, and the
iteration-scoped step keys `<loop>.iter<i>` keep the idempotency ledger
per-iteration. The body receives `(ctx, carry)` and returns the control union:

- `Done(payload)` is the typed exit: the loop stops and the payload is the loop
  node's result.
- `Refine(feedback)` is the typed continue: the feedback threads the carry into
  the next iteration, advanced exactly once per iteration in the advance
  statement, one atomic write shared with the cap guard (`iteration <
  max_iterations` is part of the same statement's `WHERE`). A carry advanced at
  hold or retry time is refused.
- Anything else is the typed body error, `LoopBodyShapeError`. The iteration's
  ledger terminal records it as failed, because the ledger records the truth and
  a wrong-format return is never laundered into a succeeded row that the memo
  replay would re-thread as a `Refine`. The loop then exhausts with the named
  class and the flow terminalizes.

**The carry's type is the contract.** A type-only declaration's initial carry is
the empty `None`, and the body receives `None` until its first `Refine` commits
a value. Every committed carry is revalidated at each boundary: the advance, a
resume, and the memo replay. `carry_type=`, or the type derived from the
`initial=` model instance, is re-applied at the one point a carry reaches the
body. Because the jsonb round trip is typeless, the driver re-hydrates through
the declared type's validator, which may be a pydantic model, a dict subclass,
or a JSON-native type. A declared type the jsonb boundary cannot honor raises
`LoopCarryContractError`, and so does a committed `None` against a declared
model or dict; the pre-first-carry seed is the only `None` the contract passes,
while a JSON-native declared type keeps the untyped `None`. The compile side
check is `E8`.

**The two walls are different.** `max_iterations` bounds total spawns, while
`budget_s` is the time wall, and it is paused while the loop holds on a human.
Holds are free. Exhaustion is named, never silent: the cap or the budget wall
terminates the loop into the `iteration_cap_exhausted` or `budget_exhausted`
state, recorded in the metadata's `iteration_state` and the typed failure class
`IterationLimitExhausted` or `LoopBudgetExhausted`, and the flow terminalizes in
the same transaction. The advance and exhaust statements carry the claim
identity's fence (worker, attempt, and `claim_epoch`, the same parts every other
terminal write carries), so a zombie driver's stale advance or exhaust is
refused and a healthy loop is never killed.

**`on_exhausted="escalate"`**, the default, enqueues the escalation through the
same outbox the fired joins use, addressed to the workflow's registered
escalation step `loop.escalation`. `escalates_to=` declares the body, and the
framework's default warns and records otherwise. The escalation consumer is
dispatchable after the flow's terminal, because a flow's death must not orphan
its duty to page a human; this is the one workflow row that a terminal flow's
claim still admits. `on_exhausted="fail"` terminal-fails the flow and enqueues
nothing.

## The workflow declaration

```text
@app.workflow(name=None, *, actor=None, queue=None, capture_policy=None,
              capture=None, redact=None, max_in_flight=1000,
              run_reservations=None, max_active_runs=None, unique_for=None,
              unique_states=("pending", "scheduled", "running", "succeeded"),
              on_terminal=None)
```

Five authoring forms declare the same workflow:

```python no-exec - declaration forms only; graph bodies live in the example above
@app.workflow  # name defaults to the builder's __name__
def doc_ingest() -> Promise[object]: ...


@app.workflow()  # same, spelled as a call
def called_doc_ingest() -> Promise[object]: ...


@app.workflow("positional_doc_ingest")  # explicit name, positionally
def positional_builder() -> Promise[object]: ...


@app.workflow(name="keyword_doc_ingest")  # explicit name, as a keyword
def keyword_builder() -> Promise[object]: ...


@app.workflow(max_active_runs=2)  # workflow options, name from __name__
def options_doc_ingest() -> Promise[object]: ...
```

Every form returns the original builder: the same function object with its
`__name__` and `__doc__` intact, so a direct call runs the author's body and
Go-to-Definition lands on it. The decorator stamps the registered name
(`__wf_name__`) and the owning app (`__wf_app__`) onto the function. That
decorated function is the workflow symbol, typed as `WorkflowSymbol[R]`
(`Callable[[], Promise[R]]`, exported from `taskq.workflows`), and you can pass
it directly instead of repeating a string name:

```python no-exec - symbol usage across workflow entry points; pool, schema, and doc_child come from the caller
from taskq.workflows import FlowRunner, run

compiled = app.get(doc_ingest)  # same as app.get("doc_ingest")
assert app.has(doc_ingest)
runner = FlowRunner(doc_ingest, pool, schema)
result = await run(doc_ingest, pool, schema, input=...)


@app.actor(queue="cpu")
async def investigate(ctx: StepContext, params: Ingest) -> Digest:
    handle = await ctx.spawn_flow(doc_child, input=..., result=ChildResult)
```

Symbols resolve by identity on the app that declared them. `app.get` and
`app.has` answer only for the exact function that app registered (another app's
same-named builder returns `False` from `app.has` and raises `KeyError` from
`app.get`), while `run`, `FlowRunner`, and `ctx.spawn_flow` compile the graph
through the declaring app and refuse a callable that was never decorated.
String names keep working at the doors that take a name (`app.get`, `app.has`,
`ctx.spawn_flow`); `run` and `FlowRunner` accept a symbol or a
`CompiledWorkflow` (the product of `app.get(...)`), never a bare string. The
builder's return annotation remains statically checked: a builder annotated
`-> object`, or an `async def` builder, is a static type error at the
decoration site.

`capture_policy=` and `capture=` are two spellings of one policy, defaulting to
`"errors-only"`; declaring both with different values raises `ValueError`.

`max_active_runs=` caps how many non-terminal runs of the workflow may exist at
once, where `None` is unbounded and `0` refuses every fresh run.

`unique_for=` and `unique_states=` declare the windowed-dedupe terms a create's
`identity_key=` dedupes against. A window without an `identity_key` is a warned
no-op. The three producer access paths are among the `01.00.46` pre-migration
indexes ([migration notes](../guides/upgrading/migrations.md));
the creates answer correctly without them and scan more.

`run_reservations=` declares buckets the whole run holds instead of one claimed
node. An entry may be a bucket name, a `ConcurrencyReservation`, a
`KeyedReservationRef` resolved from the run's input, or a
`FiniteReservationCohort`. `create_flow` resolves them once from the run's
input, stamps the sorted concrete names on the root
(`metadata.run_reservations`, which `root_metadata_extra=` may not write), and
stamps `required_worker_schema = 3` so a pre-upgrade worker refuses the run
instead of ignoring its exclusion. The root also carries the engine-owned
`metadata.wf_run_reservation_lineage`, which marks the run as part of a
reservation lineage so a spawned descendant inherits the schema-3 minimum even
after retention archives the run that declared the reservation.

A seat is a `reservation_slots` row keyed by the run's root id, with no worker
lease and no expiry. It is held from the run's first admitted node to its root's
terminal, across worker crashes, drains, retry backoff, human holds, and timers.
The root-terminalizing paths release it, or the node whose terminal leaves no
live work releases it eagerly. The next acquisition steals it when its run is
dead, and the maintenance leader's `wf_run_reservation_reclaim` sweeps it. Every
release honors the cooperative-cancel barrier: the root must be terminal and no
reservation-scoped node may still be running under a live lease.

A run-level bucket that overlaps one the graph's own nodes, route branches,
chain steps, or terminal effects acquire is refused at compile
(`E23-run-reservation-overlap`). A child spawned under a live ancestor holding
one of its buckets is refused at `ctx.spawn_flow` with
`RunReservationAncestorConflictError`. A guarded run is fleet-only:
`FlowRunner.drive(execute=True)` refuses it with `WorkflowWorkerCapabilityError`,
and a denied waiter parks as a capacity denial on the capped jittered ladder
(`1s` to `30s`, plus or minus 20 percent) keyed on its row's
`rate_limit_blocked_count`.

`taskq.workflows.RunReservationAncestorConflictError` is the typed refusal of a
nested run that would wait on a bucket its own live ancestor holds. It has two
paths but one class. `ctx.spawn_flow` raises it before the child's rows exist
when the child's buckets resolve at spawn time. The admission gate raises it for
a child whose bucket only resolves at run time, such as a per-record or chain
step, once the ancestor walk proves the deadlock: every link waiting on the
child below through an unbounded `ChildHandle.wait()`, and the ancestors holding
every slot of the denied bucket. In the runtime case the child's node fails on
its first attempt with `snooze_count` still 0 and no retry budget spent, and the
child run terminalizes failed, which wakes the waiting parent's join with
`ChildFailed`. The walk is full-depth and cycle-safe. A fire-and-forget spawn, a
bounded or expired wait, a terminal ancestor, or a non-ancestor slot holder are
ordinary contention.

The redact hook is per value: it takes one string and returns one string, and it
post-composes on the default chain's output (chain first, then hook,
unconditionally), so it never receives the raw text the chain masked. The hook's
own return value is what persists, so it must preserve those masks and must not
introduce sensitive text from elsewhere. Its signature is `Callable[[str],
str]`. It runs over the run's persisted failure text as well as its hold
context: a failed node's `error_message`, whether on the job row, the ledger
terminal, the absorbed fan-in envelope, or the terminal-effect record, passes
the chain and then the hook once, with the persisted message and traceback
bounds applied after redaction. `capture_policy="none"` suppresses the capture
row only, never that redaction. If the hook raises while a failure is persisted,
the write fails closed: it stores `[redacted: redaction hook failed]` and emits
the `workflow-redact-hook-failed` warning carrying only the hook exception's
class, never its message. Finalizers requested as succeeded or cancelled do not
invoke the hook and write no capture.

The read side uses a different hook. `HitlClient(pool, schema, redact=...)`
receives the whole decoded hold payload document,
`Callable[[dict[str, Any]], dict[str, Any]]`, after the built-in chain has
masked it, and returns the document to render. The same rule applies: the
document hook must preserve the built-in masks and must not introduce sensitive
text from elsewhere.

## `@app.actor`

`@app.actor` is a different decorator from `taskq.actor`, but it projects into
the same registry and config-sync surface. The config-drift checks, the
deregistration guards, the admin actors page, and `TASKQ_QUEUES_STRICT`'s
fail-fast all see workflow actors, so there is no second, invisible actor
population. The vanilla path is unchanged.

```text
@app.actor(fn=None, /, *, name=None, queue="default", max_attempts=3,
           retry_kind="transient", max_concurrent=None, reservations=None,
           result_ttl=None, priority=None, capacity_owner="operator",
           start_to_close=None)
```

The capture policy and the redaction hook are workflow-level declarations
(`@app.workflow(capture=..., redact=...)`), never per actor. A step's capture
rows and error text belong to the run that failed, so the policy is declared
once for the workflow rather than per actor handle.

The capacity terms are the step surface's own:

- `max_concurrent` is the per-round damper.
- `reservations` is the strict slots, a `ConcurrencyReservation` list; a
  keyed-rate-limit object here raises `ValueError` at the declaration site
  rather than being silently dropped.
- `result_ttl` is the cohort's in-database result expiry.
- `priority` is the actor's declared claim-order default for its nodes' rows.
  The step's own `priority=` overrides it, and the per-call override overrides
  both.
- `capacity_owner` governs stored-capacity ownership. `"operator"`, the default,
  is the seed-only rule: the operator owns the row thereafter, and a later
  literal change logs a mismatch instead of writing. `"code"` hands `result_ttl`
  and an explicitly declared `max_concurrent` to the declaration, so the boot
  sync rewrites them from the literal on every boot; a cohort that declares no
  `max_concurrent` projects it as omitted and keeps the stored value. On this
  handle, `None` remains the omitted default, while a chain policy's explicit
  `CLEAR_POLICY` projects a clear to SQL `NULL`.

The queue stays operator-owned under both owners. Because `max_pending` is not
on the workflow surface, workflow cohorts project it as omitted so any stored
`max_pending` is preserved untouched. On vanilla `@actor`, explicit
`max_pending=N` or `None` converges under `capacity_owner="code"`, while an
omitted `max_pending` preserves stored state. The reason `max_pending` is absent
here: the engine's inserts bypass enqueue admission, and a claim-side gate would
wedge the backlog. The declaration seeds the cohort's `actor_config` row, and
the one-capacity-per-actor rule refuses two different declarations for one actor
name.

## `validate()`: the checker-independent validator

`compiled.validate()` runs in pytest, in CI, and at worker boot. It returns the
diagnostics as a tuple of validation errors, empty when clean, so a doc example
that claims a zero-warning compile can assert against the return. Error-class
diagnostics also raise.

The validator ships 31 rules, each registered in its own rule table. Every rule
is classified, and the governing rule is zero false positives: refusing a valid
graph is the compile's version of over-rejection.

| Rule | Class | Rejects |
|---|---|---|
| `E1-acyclicity` | error | A cyclic wiring. Ownership of this check is unconditional here; the type checker cannot see it. |
| `E2-produced-never-consumed` | error | A promise nobody consumes, sinks, or terminates: work that would never be acknowledged. |
| `E3-edgeless-join` | error | A join with zero incoming edges, the stranded invisible join. |
| `E4-unannotated-step` | error | A body without a return annotation. The annotation is the wiring. |
| `E5-incompatible-consumer` | error | An unrelated payload model consumed downstream. This is the checker-independent half of the typing story. |
| `E6-fan-in-bound` | error | A join over `MAX_FAN_IN_PER_JOIN` parents, which is 1000. |
| `E7-cross-graph-promise` | error | A promise wired from another app's recorder, which would splice two graphs together invisibly. |
| `E8-carrier-type` | error | The loop's declared `carry_type=` model, or the model instance passed as `initial=`, disagrees with the body's `Refine[...]` feedback type. Unrelated carry models promise data the next iteration cannot receive. |
| `E9-ctx-annotation` | error | A body whose `ctx` annotation is not `StepContext` or a subclass. The annotation is verification, not documentation, so a fabricated stand-in is refused at compile. |
| `E10-arity` | error | A body's parameters beyond `ctx` do not match the wired sources' count. |
| `E11-loop-promise-carry` | error | A promise handle wired as the loop's `initial=`. The initial carry is a value, never a handle. Wire the parent's result through a first step's return, or read it in the body. |
| `E12-deps-contract` | error | A body declaring the deps parameter, one beyond `ctx` and the wired sources, where the app binds no deps (`WorkflowApp(deps=...)` never ran), or whose declared deps type the bound instance does not satisfy. Under a `deps_factory=` binding the check reads the factory's product type from its return annotation without invoking it: `() -> T`, `() -> Awaitable[T]`, `-> AsyncContextManager[T]`, `-> AsyncIterator[T]`, `-> AsyncGenerator[T, None]`, a class factory, or a concrete async context manager class through its `__aenter__` result. Unverifiable products, meaning `Any`, `object`, no annotation, a union, or a non-runtime-checkable protocol, skip the check under the zero-false-positive rule. The message names the fix and, on the factory path, both type names: bind one instance on the app, or drop the parameter, which is never a fourth data source. |
| `E13-gate-door` | error | A node's `gates=` carrying anything other than the declaration, `GateDecl(name=..., payload_models=..., timeout_s=...)`, in the declaration seat. The declaration is what the compile's hold nodes, the timeout warning, and the delivery runtime read. |
| `E14-gate-wiring` | error | The gate seat and the bodies' waits disagree, checked in both provable directions. A declared gate whose body carries no `wait_signal` reference is a hold with no waiter. A body's `wait_signal` with no declared gate is a hold the compile's surfaces cannot see: the Mermaid hold nodes, `W1`'s read, and the admin resolve and deliver routes. The conditional-interior wait is not statically provable; that loop case is `W5`'s. |
| `E15-route-totality` | error | The totality fence at the graph level, in both provable directions. The branch keys must cover the source's declared union exactly: a missing member would route nothing, which is the silent drop the rule exists to refuse, and an unknown member would never fire. Every branch body must declare its branch's model on the item parameter, because a duck-typed branch (`dict`, unannotated, or `Any`) consumes the element unvalidated, and the declared model must be the exact union member: a superclass passes an `issubclass` check while the runtime decode drops the subclass's own fields and loses data silently. An unrelated model is the wiring promising data the branch cannot accept. The wiring verbs refuse the same breaches at the wiring site, and this rule re-proves the fence from the compiled graph, which stays publicly mutable. The runtime refusal for a body that lied about its union is `RouterNotTotal`. |
| `E16-union-discriminator` | error or warning | The consumer discriminator rule. A body parameter decoded as a union of models, the typed sum's consumer side, is decoded by the codec's left-to-right smart union: the first member whose required fields the payload satisfies wins. Field-identical required sets are the hard refusal, because the mispick is guaranteed and silent. A one-directional subset relation is a warning naming the mispick risk. Distinct members, where each requires a field the other lacks, are clean. The fix either way is a `Literal` discriminator field on each member, such as `kind: Literal['image']`, so the union decodes by tag rather than by field-count luck. |
| `E17-cache-route-source` | error | `cache=True` on a typed-route source. At the first cache hit the hit path cannot rebuild the route fork, because the branch dispatch reads the element's runtime type and the cached envelope carries only encoded dicts. The route's children and join would never spawn, and the run would wedge forever with the source reading `succeeded` and carrying a cache-hit receipt. Cache the route's branches' work instead. |
| `E18-cache-ctx-input` | error | `cache=True` on a body reading `ctx.input`. The flow input never enters the cache address, so an answer produced under one input could serve a later run whose input differs, which is a cross-tenant leak delivered as a clean success. The fix is to lift the flow input into the dataflow with an uncached upstream step and wire its result as a parameter. |
| `E19-cache-exit-body` | error | `cache=True` on an `Exit`-returning body. The sentinel terminalizes through the exit finalize, which the success-only store never sees, so the cache silently never fills while the operator believes it does. |
| `E20-cache-unverifiable-source` | error | `cache=True` on a body whose own source cannot be verified: a builtin, a partial, or an exec'd fragment. The address requires the code-version canon, and accepting the declaration while never caching is the silent failure. The refusal is deterministic, because the claim path hashes the same source through the same code. |
| `E22-skip-fan-out-source` | error | `skip=` on a fan-out source: a node carrying `map_item` or `map_arms`, or the parent of the derived `map_join` the fork writes. The first time the predicate returns true, the dispatch-time skip finalizes the source `succeeded` without spawning its fork, so the derived `<source>.join` row never exists. A downstream consumer reserved on that join then waits forever, with the root sitting `running` and no error row anywhere, and a terminal map reads `succeeded` over a `result()` of `None`. Refused at the `map_source` or `route` attachment, and the runner's graph-aware guard terminal-fails a graph mutated after construction. Return `[]` from the source body instead: the empty join fires immediately with an honest empty list. |
| `E23-run-reservation-overlap` | error | A workflow's `run_reservations` bucket that overlaps one its own nodes, route branches, chain steps, or terminal effects acquire. The run holds its run-level buckets for as long as it lives, so the node waits on a bucket its own run holds: a self-deadlock no retry, sweep, or operator action can break. Checked as an exact bucket-name collision, as a keyed base name against a concrete bucket beneath it in either direction, and over a finite cohort's own declared keys. |
| `E24-chain-barrier-source` | error | A node whose `kind == 'chain_barrier'` must have `barrier_source` naming a `chain_source` node in the same graph. A step carrying a `barrier_source` would consume the source's promise without arming a wait, and a barrier with no source, or one naming a non-`chain_source`, would arm a wait nothing resolves. The wiring verbs build both fields together, and this rule re-proves them on the compiled graph. |
| `E25-run-terminal-effect` | error | A workflow's `on_terminal` effect must resolve its own placement from the declaration alone. It is stamped on the run root at `create_flow` and carries no payload, so a payload-keyed rate limit or reservation could never name its bucket and the hook job would be admitted under nothing. The declaration path refuses the same input with `WorkflowPolicyError`, and this rule re-proves it from the compiled graph. |
| `W6-actor-queue-cohort` | warning | The derived join's cohort rule. A route attachment whose derived join queue, the verb's `queue=` defaulting to `default`, differs from the source node's own queue under the same actor splits one actor name across two queues. `actor_config` is keyed by actor with one queue per actor, so a fleet deployment's boot projection would refuse the graph or strand its rows at deploy time. This rule reports the conflict at the wiring instead. The remedy for a fleet is distinct actor names per queue through `RouteArm(actor=..., queue=...)`, or wiring the route's `queue=` to the source's own. The plain map's explicit `queue=` is an explicit author placement and stays silent here. |
| `W1-eternal-wait` | warning | A gate with no declared timeout: a workflow that waits forever on a human becomes a support ticket. |
| `W2-unknown-queue` | warning | A node projected onto a queue this app cannot see, which is the actor-not-found parking case, named at validate time. |
| `W7-join-for-progress` | warning | A join sunk for display only. The DAG still blocks on it, so declare the map's `aggregate=` function instead. |
| `W3-eternal-loop` | warning | A loop with no `until=` and neither wall set (`max_iterations` or `budget_s`), so it can never stop on its own. |
| `W4-gate-timeout-split` | warning | The double-sourced gate timeout disagrees where it can be cross-checked: `GateDecl.timeout_s` and the body's statically readable literal `timeout_s=` differ, and the message names both values. The wait site's value arms the runtime hold expiry; the declaration feeds the compile surfaces such as the Mermaid output and `W1`, and never arms the runtime. |
| `W5-loop-wait-shape` | warning | The loop wait rule, named rather than left to prose. A loop body whose `wait_signal` sits in a conditional interior mis-indexes the answer cursor, because the row's iteration counter is the cursor and an iteration that does not wait drifts the sequence. The unconditional wait is the supported form; a plain step's conditional wait is the claim-scoped cursor's honest replay. |

The report is one pass, in the style of `tsc`: every rule's verdict, not the
first failure alone.

Two diagnostic codes fire while a body runs rather than at compile time, and
never appear in the table above:

- `E26-uniform-loop-wait` is the runtime face of the static
  `W5-loop-wait-shape` rule: a loop body whose conditional wait or timer only
  some iterations run mis-indexes the answer and wake queue, so the wait site
  refuses the misaligned state by name.
- `E27-reserved-timer-prefix` refuses, at mint time and before any row exists, a
  hold named inside the durable timer's reserved `__timer__` namespace.

## The Mermaid emission

`compiled.mermaid()` is a pure function of the wiring: byte-stable and
golden-testable. Node formats by kind: a stadium `([])` for a map source, a
hexagon `{{}}` for the collapsed map's join, a rectangle `[]` for a plain actor,
`[[...]]` for the gather join, and `([(...)])` for human-in-the-loop hold nodes,
rendered with their gate name and timeout policy because the hold gate consumes
the same declaration. Edge labels are the promise types. Every compiled node and
edge appears in the emission, and nothing else does.

## Authored terminal effects

`RetrySpec(on_exhaustion=TerminalEffect(body, policy=ExecutionPolicy(...)))` is
the typed terminal-effect declaration. The independent policy explicitly names
its handler actor and queue and may carry ordinary bounded retry, admission,
deadline, and priority terms. Its invocation receives `(ctx, event:
ExhaustionEvent)` plus the standard optional dependency tail. `ExhaustionEvent`
is a validated pydantic model containing the flow, workflow, and node keys,
`map_index`, claim attempt, positive durable `run_epoch`, trace, current record,
`ErrorInfo`, and the reason.

A policy-owned terminal commits the failed node, the current attempt ledger, and
one stable effect intent atomically, and exactly one ordinary effect job
materializes through the physical idempotency keys. The effect runs with
ordinary bounded retry after its own node's `failed` terminal and may execute
after the run root is already `failed` or `cancelled`. Root maintenance derives
root status from graph node rows and may derive `failed` while the durable
effect intent is still undelivered, so a terminal root does not prove the effect
has run.

The stable effect key guarantees one durable intent and one ordinary effect-job
materialization, while callback execution and external effects are at-least-once
rather than exactly-once. An operator cancel that commits first terminalizes the
root `cancelled`, and a committed intent survives it and then runs on that
cancelled root. Cancellation before the winning terminal prevents the intent.
Missing handlers stay visibly unclaimed. Same-database, completed-once domain
settlement requires the application's own marker and its effects in one
transaction; the engine never claims exactly-once execution for arbitrary or
external work.

These guarded flows require the capability, run-epoch, and intent `pre`
migrations (see [the 01.00.38 and 01.00.41 notes](../guides/upgrading/migrations.md))
and capable fleet workers. Direct execution refuses them.

## The run-level terminal hook

`@app.workflow(name, on_terminal=TerminalEffect(body, policy=ExecutionPolicy(...)))`
declares the run-level hook. It is the same typed `TerminalEffect` an
`on_exhaustion` declaration uses, delivered to `body(ctx, event:
RunTerminalEvent)` once the run, not one node, reaches a quiescent terminal
state: `succeeded`, `failed`, or `cancelled`. It is an ordinary bounded job
materialized through the same `wf_outbox`, addressed at its own actor and queue
and carrying the declaration's rate-limit, reservation, deadline, priority, and
retry terms.

The event is a frozen snapshot of the run's own terminal row:

| Field | Content |
|---|---|
| `flow_id`, `flow_name`, `run_key`, `identity_key` | The run's identity. The last is the create's `identity_key=`. |
| `outcome` | A `RunTerminalOutcome`: `"succeeded"`, `"failed"`, or `"cancelled"`. |
| `run_epoch` | The incarnation's epoch. A manual retry opens a new one. |
| `trace_id` | The run root's trace, when it has one. |
| `error` | The root's terminal cause as `ErrorInfo`, `None` for a clean success. |
| `failed_node_key`, `terminal_node_key` | The newest failure-class member (`failed`, `crashed`, or `abandoned`) and the newest member that reached a terminal state. |
| `started_at`, `finished_at` | The run's create instant and its terminal stamp. |

Settlement is pure row work. `create_flow` stamps the declaration's resolved
placement and policy on the run root (`metadata.wf_on_terminal`) together with a
settlement marker (`metadata.wf_on_terminal_pending`), so a leader can settle a
run whose workflow it never compiled. A run settles when its root is terminal
and nothing ordinary can still work; post-terminal effect leaves and loop
escalation rows are excluded by construction because they run after the run.
Settlement writes exactly one intent per `(flow_id, run_epoch)` and strips the
marker in one statement, and the intent is then drained into the ordinary job.

Because the hook is per incarnation, a run reopened by `retry_workflow_node`
settles the epoch it is about to leave before advancing `run_epoch`, then
re-arms the marker on the reopened root, so epoch 1 and epoch 2 each deliver
their own event. A reopen that cannot settle the prior epoch, because a peer is
still working, is refused rather than abandoning it. An effect-only retry never
reopens the run.

Boundaries:

- Exactly one intent and one consumer row per `(flow_id, run_epoch)`.
- The body, any external I/O, and provider effects are at-least-once.
- The hook is scoped to its own run, and a run reclaimed or abandoned by the
  engine still reports the verdict the derivation gave it.
- The declaration's placement must resolve from the declaration alone, so a
  payload-keyed rate limit or reservation is refused with `WorkflowPolicyError`
  and compile rule `E25-run-terminal-effect`.
- A workflow declaring a hook stamps `required_worker_schema = 4` on its run, so
  a pre-4 worker refuses the claim instead of running a hook it cannot settle.
- Direct in-process execution (`drive(execute=True)` or `run(execute=True)`)
  refuses the guarded run; use capable fleet workers. The fleet-first rollout is
  the [migration note](../guides/upgrading/migrations.md).
- Retention holds a terminal root whose marker is still set, preserving the
  root's identity and binding template until the durable intent exists. Node
  rows are not held, so if retention archives them first the event's node-key
  fields can be `None`.

## Forking a run (`fork_run`)

`FlowRunner.fork_run(source_run_id, *, overrides=None, from_steps=(), input=UNSET,
key=None, run_key=None, priority=None, max_active_runs=None,
bypass_cache=True, principal=None, reason=None, write_timeout=None)` and
`RunReviewer.fork_run(...)` create one immutable, lineage-linked forked run in
a single PostgreSQL transaction and return `ForkRunResult`:

- `claim`: the `RunClaim` for the new or idempotently adopted run.
- `source_run_id`: the source run the fork derives from.
- `seeded_steps`: every seeded node (copied and overridden).
- `overridden_steps`: the overridden node keys.
- `pending_steps`: the fresh downstream node keys ready for workers.

`FlowRunner.fork_run` uses the runner's compiled workflow;
`RunReviewer.fork_run` resolves the source root's declared workflow through
its `workflow_app` and raises `ForkWorkflowMismatchError` when it cannot.
Forking requires a terminal source (`succeeded`, `failed`, or `cancelled`) —
the engine deliberately accepts failed runs, so a failed run is recoverable
by overriding the failed step with a corrected value or re-running from it —
and at least one of `overrides`, `from_steps`, or an explicit `input` (with `UNSET`
as the omission sentinel). `key` and `run_key` are aliases; a disagreement
raises `ValueError`. Reusing a run key with the same canonical request hash
adopts the existing fork; a different request raises
`ForkRequestConflictError`.

Override targets come from `StepTarget`/`StepTargetLike`, and values may be
given as a mapping or a sequence of `StepOverride(target, value)`. Override
values are validated against the compile-time `NodeDecl.result_type` before any
write transaction opens, including `Done` payload types inferred for whole-node
`loop` overrides; `Exit(...)` sentinels are refused. `input=` replacement
re-runs parentless and `ctx.input`-reading nodes with the new input.
`bypass_cache=True` stamps fresh downstream rows with
`metadata.wf_bypass_cache = true` so they skip warm `wf_step_cache` entries;
`bypass_cache=False` allows cache hits.

The source root is locked `FOR SHARE`, its status and pre-validated fingerprint
are re-checked inside the write transaction, and no source row is mutated.
Overridden and copied prefix nodes are seeded as `succeeded` rows with
`attempt = 0`, zero `wf_step_ledger`/`job_attempts`/`wf_join_fire` rows,
`metadata.wf_fork_seed.mode` of `"overridden"` or `"copied"`, recomputed
`wf_result_hash`, and recomputed `result_expires_at`; they never copy
`wf_cache_hit`. The new root carries `metadata.wf_fork` with the source id,
override/from lists, `input_replaced`, and `request_hash`. A supplied principal
writes one `admin_audit` row (`workflow.fork`), and a best-effort post-commit
`run.forked` decision event lands on the new run.

Public types and errors exported from `taskq.workflows` (and never from the
top-level `taskq` package): `StepTargetLike`, `StepOverride`, `ForkRunResult`,
`WorkflowForkError`, `ForkSourceNotFoundError`, `ForkSourceNotTerminalError`,
`ForkWorkflowMismatchError`, `ForkOverrideValidationError`,
`ForkSourceStateError`, `UnsupportedForkTargetError`, `ForkPlanTooLargeError`,
`ForkRequestConflictError`, and `ForkTimeoutError`.

Topology scope: static DAGs, `gather` joins, parallel static joins, `skip=`
predicates, whole-node `loop` overrides, `map_source` and typed `route()`
source overrides (including empty-list born-zero joins and arm-typed
children), direct `<source>.join` overrides, `Exit` recovery, and `input=`
replacement are supported. Override values are validated against the step's
declared result type — PEP 695 type aliases resolve to their underlying
type while `Annotated` validation metadata (Field constraints, union
discriminators) survives the resolution, so a constrained or discriminated
declaration refuses values its own type rejects. Route override elements are
validated against the declared arms, and fan-in and map-index ceilings are
checked before the write transaction. Overriding a fan-out source together
with its own derived join is
refused with `ForkOverrideValidationError`, as is a nested derived join whose
live intermediate join is itself a fan-out source. Per-item
`map_index`/`iteration` targets, derived `<source>.item`/`<source>.item:<tag>`
keys, streaming `Chain`/`chain_source`/`chain_barrier` targets or closures,
`<source>.join` targets in `from_steps`, and truncated copied `<source>.join`
results fail closed with `UnsupportedForkTargetError`. A non-truncated copied
map join supplies `read_map_aggregate` from its seeded full result when no
item rows were materialized. Forking is best-effort replay and does not
sandbox clocks, network calls, or external side effects. The task-oriented
walkthrough, row invariants, and operational guidance live in the
[Run review, decisions, and actor lineage guide](../guides/run-review-and-lineage.md)
and [Running workflows in production](../guides/workflows/operations.md).

## Fork lineage and run diff (`list_forks`, `diff_runs`, `diff_step`)

`RunReviewer` exposes fork lineage and run comparison without schema
migrations. `RunSummary` and `RunReview` project
`forked_from_run_id: JobId | None` from the root row's already-fetched
`metadata.wf_fork`, and `list_runs(..., forked_from_run_id=...)` combines that
filter with `workflow` as one metadata containment filter served by
`jobs_metadata_gin_idx`.

- `RunReviewer.list_forks(run_id, *, cursor=None, limit=50) -> Page[ForkLink]`
  returns child forks ordered newest first with a `(created_at, id)` keyset
  cursor. `ForkLink` carries `run_id`, `forked_from_run_id`, `workflow`,
  `status`, `created_at`, `finished_at`, `overridden_steps`, `from_steps`,
  `input_replaced`, and `reason` (redacted at the library boundary, like
  every sibling presentation DTO), with no payload or result reads.
- `RunReviewer.cursor_for_fork(link)` returns the opaque `(created_at, id)`
  cursor that anchors the next fork page on one `ForkLink`.
- `RunReviewer.diff_runs(run_a, run_b, *, value_targets=(),
  max_value_bytes=8 * 1024 * 1024, max_steps=2000) -> RunDiff` compares two
  runs by metadata without detoasting or transferring `payload` or `result` values. `RunDiff` carries
  `run_a`, `run_b`, `steps`, `total_steps`, and `truncated`; compared steps
  are capped at `max_steps` while `total_steps` reports the exact compared-step
  total and `truncated` is true when `steps` holds only the first `max_steps`
  of them. Each `StepDiff` carries `step_key`, `map_index`, optional
  `a_job_id`/`b_job_id` and `a_status`/`b_status`, plus a
  `structural_status` (`"added"`, `"removed"`,
  `"unchanged_seeded"`, `"overridden"`, `"status_changed"`, `"error_changed"`,
  `"route_changed"`, `"code_changed"`, `"metadata_changed"`, or
  `"unchanged"`) and a `value_status` (`"seeded_identical"`, `"equal"`,
  `"different"`, `"unknown"`, `"unavailable"`, or `"too_large"`).
  Classification is symmetric across `(a, b)` and `(b, a)`, paired status,
  error, route, code, and structural-metadata differences are never masked by
  fork provenance, and `"unchanged_seeded"` requires linked copy provenance
  (a direct copy, a sibling copy of the same source row, or a fork-of-a-fork
  copying an overridden source). Error text is compared as an md5 receipt, so
  raw error messages never cross the wire. `value_status` uses
  `wf_result_hash` only when both rows carry the same
  algorithm version. Direct or shared copied-value provenance can establish
  `"seeded_identical"` even for a legacy source, but differing comparable
  hashes still report `"different"` when a source was replayed after forking;
  other legacy pre-hash rows
  remain `"unknown"` — a legacy row with no stored `result_size_bytes` still
  holds a comparable result, while `"unavailable"` marks a side with no
  persisted result at all — and matching `result_size_bytes` alone never
  establishes equality. Supplying up to 16 `value_targets` resolves
  `"unknown"` targets through one batched in-PostgreSQL `a.result = b.result`
  comparison within `max_value_bytes`; legacy rows without a stored size get
  their exact size computed inside PostgreSQL before the budget is charged,
  overflow targets report `"too_large"`, and result bytes never cross the
  wire.
- `RunReviewer.diff_step(run_a, run_b, target, *, budget=WalkBudget(),
  max_diff_ops=256, max_total_bytes=2 * 1024 * 1024) -> StepDiffView` loads
  both step views exclusively through
  `get_step_io_view` (built-in redaction, the workflow's `redact=` hook, and
  walk budgeting) and emits a deterministic list of `StepDiffOp` path
  operations (`path`, `kind`, `a_value`, `b_value`) capped at `max_diff_ops`,
  with `StepDiffView.truncated` set when the operation limit stopped the
  structural diff, the value walk budget cut one or more inspected values
  (input, result, capture, or any hydrated upstream), or an upstream parent
  was omitted by the byte budget or the parent-count limit
  (`omitted_reason="budget_exceeded"` / `"parent_limit"`), so identical
  bounded prefixes are never reported as full equality. Parents omitted
  because they never succeeded or their result expired carry no comparable
  value and do not mark the diff truncated. `max_total_bytes` bounds
  aggregate upstream hydration per side; parents over the bound appear with
  `omitted_reason="budget_exceeded"` and remain represented in the path
  diff, which also compares `has_result` so a persisted JSON `null` and an
  absent result are never equated. The view carries `run_a`, `run_b`,
  `target`, both redacted views `a` and `b`, `ops`, and `truncated`.

Both fork phases are bounded: `execute_fork` (and both `fork_run` faces)
accept positive finite `write_timeout` seconds (default `FORK_WRITE_TIMEOUT_SECONDS`,
30 s). The pre-write read pass runs in one `READ ONLY` transaction and the
write transaction holds `FOR SHARE` on the source root, each with a
transaction-local `statement_timeout` clamped below the deadline
(`FORK_STATEMENT_TIMEOUT_MS`, 15 s) and a `lock_timeout` derived inside both
the statement ceiling and TaskQ's shipped UI/CLI pool bound. At those
defaults, 4 s lock wait < 5 s pool bound < 15 s statement
ceiling < 30 s deadline. A custom pool with a tighter `command_timeout`
can pre-empt the lock wait and report `statement_timeout` instead. Exceeding
any bound raises `ForkTimeoutError` — a
plain `WorkflowForkError` subclass carrying `source_run_id`, `reason`
(`"statement_timeout"`, `"lock_timeout"`, or `"deadline"`), `phase`
(`"preflight"` refused before any write; `"write"` rolled the transaction
back), and `timeout_s`, deliberately not a `TimeoutError`/`OSError` subclass
so the web surfaces answer it as a typed, retryable refusal (HTTP 504 with
`Retry-After: 2`) rather than a generic database outage. The effective
per-statement ceiling a statement actually faces is
`min(FORK_STATEMENT_TIMEOUT_MS, write_timeout, the pool's command_timeout)`;
a tighter pool `command_timeout` firing first reports
`reason="statement_timeout"` with the measured wait. The
`workflow-fork-timeout` warning, the `taskq.workflow.fork.timeouts` counter,
and the `taskq.workflow.fork.duration_seconds` histogram (recorded from one
`finally` around the whole lifecycle — pre-write reads, adoptions,
validation refusals, and the write — under `outcome`) make the failure and
replay paths visible.

The public lineage and diff types exported from `taskq.workflows` (and never
from the top-level `taskq` package) are `ForkLink`, `RunDiff`, `StepDiff`,
`StepDiffOp`, `StepDiffOpKind`, `StepDiffView`, `StructuralStatus`,
`ValueStatus`, and the `has_truncated_value` predicate. See [Run review, decisions, and actor lineage](../guides/run-review-and-lineage.md)
for the rendered views and the HTTP and Admin UI consumers, and
[Observability](../guides/observability.md) for the `run.forked` decision
event and classified `runs-*` log events.

## The runner (create, drive, result)

`FlowRunner(compiled, pool, schema)` is the API's reference worker and the
test and demo driver. `compiled` is a `CompiledWorkflow` (returned by
`app.get(...)`) or a builder decorated with `@app.workflow` (the symbol
compiles through the app that declared it).

`create_flow(*, input=None, key=None, run_key=None, root_metadata_extra=None,
priority=None, max_active_runs=None, max_active_runs_lock_timeout_ms=5000.0,
identity_key=None, unique_for=None, unique_states=None,
unique_for_lock_timeout_ms=5000.0)` returns a `RunClaim`.

- The run carries its input on the root row, because cross-flow data never dies
  in a Python closure; bodies read `ctx.input`.
- `root_metadata_extra=` stamps extra keys onto the root row's metadata in the
  same create transaction, so child flows' provenance pointers land atomically
  with the root rather than in a post-create update.
- `priority=` is the per-call claim-order override. Every row this create
  materializes lands at that value in `jobs.priority`, and the root's metadata
  stamps it as `wf_priority` so rows materialized later, such as the map and
  route children a worker forks, resolve the same override. Precedence: this
  override, then the step's declaration, then the actor's declaration, then the
  column default `0`.
- The claim reports `created`, or not, when an existing run holds the same
  `run_key`.

`max_active_runs=` tightens, never raises, the workflow's declared
non-terminal-run cap for this one create. A fresh run at the cap raises
`MaxActiveRunsExceededError`, and a lock-wait expiry raises
`MaxActiveRunsLockTimeoutError`. Both are `BackpressureError` subclasses and
both are counted on `taskq.backpressure.errors`.

`identity_key=` names the business entity the run belongs to, `unique_for=` is
the dedupe window for this create and overrides the workflow's declaration, and
`unique_states=` is the set of run states the window matches (default
declaration: `pending`, `scheduled`, `running`, `succeeded`, with `pending`
always skipped for workflow roots). With both an `identity_key` and a window, a
run of that identity created inside the window is returned instead of creating a
second one: `RunClaim(created=False, dedup_reason="unique_for")`. A deduped
create is never refused by a full `max_active_runs` window, because it consumes
no capacity. A committed `pending` workflow root is never matched regardless of
what `unique_states=` contains: a `pending` root is the interrupted-create
signature (its node pass never committed), so the window skips it and creation
proceeds. An explicit `run_key` outranks the window when it names a run
(`dedup_reason="run_key"`) and does not pre-empt it when it does not. A window
without an `identity_key` is a documented no-op that warns once per runner
(`workflow_unique_for_ignored`), exactly as the vanilla enqueue does.

`drive(flow_id, *, until="held" | "terminal", tick, max_ticks, execute=True)`
returns `str` and is the only driver you need; no consumer hand-rolls a
dispatch-poll loop. The drive is bounded by `max_ticks`, so a hang is a defect
with no stack trace rather than a stuck process. Check the returned verdict:

- `"terminal"`: the flow row reached `succeeded`, `failed`, or `cancelled`.
- `"held"`: only with `until="held"`, when a node waits on a human or a
  deadline.
- `"max_ticks"`: the tick budget was spent without reaching `until`. This is a
  bounded give-up, not a status.

A `"max_ticks"` return with rows still `running` means the run's work is not
moving under this driver. The in-process drive runs no lock-reclaim sweep, which
belongs to the worker maintenance leader, so a killed process's `running` rows
never re-pend through `drive(execute=True)`; the drive ticks to `max_ticks`
silently and changes nothing. Resume a crashed run through the fleet path
(`execute=False` plus a real worker), not by re-driving in-process. `tick` is
the idle poll's starting interval: an iteration that runs no node spaces its
next poll out, up to a bounded ceiling, so a waiting drive is not a tight query
loop, and running a node returns it to `tick` immediately.

`result(flow_id)` returns the terminal node's result, decoded rather than as a
raw jsonb string. A failed run's read raises the typed `WorkflowRunError`
carrying the failing node's error class and message, so the failure surface is
at the read.

The packaged verbs are re-exported at `taskq.workflows`' top level. They are
ID-addressed and need no `FlowRunner` in hand.

`run(flow, pool, schema, *, input=None, key=None, run_key=None,
until="terminal", max_ticks=5000, execute=True, deps=None, deps_factory=None,
deps_teardown=None, priority=None, max_active_runs=None,
max_active_runs_lock_timeout_ms=5000.0, identity_key=None, unique_for=None,
unique_states=None, unique_for_lock_timeout_ms=5000.0, cancel_state=None,
prefer_sql=None)` returns a `WorkflowRunResult`.

This is the one-call path: create the run, drive it to `until`, and return the
claim, the drive's outcome, and the decoded result. `flow` is a
`CompiledWorkflow` or a decorated workflow symbol, as in `FlowRunner`. `key` is
the run key, and `run_key=` rides as the alias.

- `execute=True`, the default, runs the bodies in this process for development.
- `execute=False` is the orchestration-only pass, where the fleet's workers
  execute the rows.
- `deps=` overrides the dependency-injection binding for this call; the app's
  bound instance is the default.
- `deps_factory=`, with its optional `deps_teardown=`, is the same binding's
  lazy form: the factory runs on this call's event loop at the first body
  execution and releases when the call returns, on the success and failure paths
  alike. Passing `deps=` and `deps_factory=` together is refused.
- `prefer_sql=None`, the default, keeps the PostgreSQL 18 render safe behind a
  transaction-mode pooler. Pass `prefer_sql=False` on a known direct PostgreSQL
  19 pool to use `ON CONFLICT DO SELECT`.

`retry_workflow_node(pool, *, schema, flow_id, node_key, reason=None,
principal=None, acquire_timeout=None)` returns `int` and is the ID-addressed
manual resume: it uses the exit operations' own compare-and-set statements for
a caller holding no compiled definition. It re-arms the node's terminal-failed
rows, re-opens the run, and re-arms its exit-skipped branches, now pending with
the skip envelope cleared, in one transaction. A cancelled run refuses, because
the cancel was deliberate. The return is the number of node rows re-armed, or 0
when nothing was resumable; a map's failed children share one step key, so one
grant re-arms every failed row of that key at once. The action is written to the
audit row. `acquire_timeout` bounds each pool checkout the verb makes, so a
saturated pool fails the call instead of parking it. `None` is unbounded on a
raw `asyncpg.Pool` and inherits a default bound only from a pool adapter such
as `BoundedPool`.

`cancel_workflow_run(pool, *, schema, flow_id, reason=None, principal=None,
acquire_timeout=None)` returns `int` and is the ID-addressed cancel. The flow
flip is the linearization point: every non-terminal node and held signal
resolves in the same snapshot, and the children's cancels follow iteratively
through a worklist walk rather than Python recursion. It is idempotent, so
cancelling twice is one cancel, and who cancelled is a row rather than a log
line. The return is the sum over every run the cascade visited, the root plus
each cascaded child, of that run's held signals cancelled plus one. An
already-terminal run contributes 0 as the idempotent no-op, so a family of two
runs holding 3 and 1 signals returns 6, while a terminal run returns 0.
`acquire_timeout` bounds each pool checkout the verb and its cascade make.
`None` is unbounded on a raw `asyncpg.Pool` and inherits a default bound only
from a pool adapter such as `BoundedPool`.

The dispatch contract: fleet bodies resolve from the registered definition,
while a direct run of an unregistered compiled graph uses the graph's own node
bodies. A per-call body map is never accepted. The claim is fenced, the finalize
uses the engine's two-transaction form, and a body exception climbs the retry
ladder with no terminal written on attempt failures, with `retry_kind` routing
(`"permanent"` takes no ladder) and per-node `max_attempts`.

## The read-side progress surface (`run_display`, `read_map_aggregate`)

Both readers are read-only views over the run's own rows, never a second model,
and both are re-exported at `taskq.workflows`.

`run_display(pool, wsql, flow_id)` returns `dict[str, dict]`: the ledger-derived
display with the latest progress state inside. `keyed_display(display)` re-keys
it by node name.

`read_map_aggregate(pool, wsql, flow_id, parent_id, fn=None)` returns an
`AggregateRead`. It evaluates the map's or typed route's declared `aggregate=`
function at read time over the succeeded children's decoded `result` rows,
ordered deterministically by `id` to match the join's ordered collect.
`parent_id` is the map or route source row's id, the id the children's
`parent_id` points at. `pool` takes the same checkout surface `run_display`
does: a bare `asyncpg.Pool` or a bounded adapter. This is a whole-list in-memory
read up to the 32,768-child map ceiling, so for large maps check progress counts
first through `run_display`, `map_progress_line`, or `children` before polling
it repeatedly. With neither a declared aggregate nor an explicit `fn`, `value`
is the list of decoded child results and `children` is their count. `read_ms` is
the elapsed read time, covering the database fetch, row filtering, and canonical
envelope decode, and `fn_ms` is the user function's own runtime. The read writes
nothing: progress aggregation is observability, never a blocking node. The join
node exists for dataflow.

```python no-exec - standalone call; pool, runner, flow_id, and source_id come from the caller
from taskq.workflows import AggregateRead, read_map_aggregate

read: AggregateRead = await read_map_aggregate(pool, runner.wsql, flow_id, source_id)
print(read.value, read.children, read.read_ms, read.fn_ms)
```

## The body's cancellation surface (`StepContext`)

`StepContext` composes the cancellation mixin. The members below are what a body
sees of an operator cancel, through `cancel_workflow_run`, or of a deploy's
drain. Every read is live through the attempt's cancel context: the worker's
`JobContext` on the fleet path, or an injected `CancelState` on the direct path.
A mid-body origin transition is observed the moment it lands.

| Member | Signature | Contract |
|---|---|---|
| `cancellation_requested` | `bool` property | The live "is a cancel in flight" read, from `cancel_event.is_set()`. Non-blocking, so it is safe in tight loops. |
| `cancel_event` | `asyncio.Event` | Set the moment a shutdown, an isolate, or an operator cancel reaches this attempt. Read-only for step bodies: await it, or hand it to `asyncio.wait` or a `TaskGroup`, but never set it. The writers stamp the origin first, and a body-set event raises `RuntimeError` from `cancel_origin` or `wait_cancelled` rather than reporting a cancel nobody owns. |
| `wait_cancelled()` | `async () -> CancelOrigin` | Suspends until cancellation and returns the origin at wake time. Every writer stamps the origin and then sets the event in one step, so the waiter wakes on the transition itself. A wake after an operator cancel over an earlier shutdown signal reports `OPERATOR`. |
| `cancel_origin` | `CancelOrigin` | Who asked: `NONE`, `OPERATOR`, or `SHUTDOWN`, read live. Raises `RuntimeError` if the event was set with `NONE`. |
| `cancel_reason` | `str \| None` | The operator's reason, or `None` when no operator metadata is present. Treat it as untrusted input: it is operator free text. The fleet record is bounded only (control characters escaped, length capped by `bound_reason`), and a direct-path `CancelState` carries its embedder's values as supplied. Neither path output-encodes, so escape it for the sink that renders it. |
| `cancel_principal` | `str \| None` | Who asked for the operator cancel, under the same rule: fleet-bounded or embedder-supplied, and the same untrusted-input terms. |

The origin vocabulary is available from the package root: `from taskq.workflows
import CancelOrigin, StepContext`. `CancelOrigin` is the `taskq.context` enum
re-exported, with `NONE = 0`, `OPERATOR = 1`, and `SHUTDOWN = 2`. Each origin's
disposition, meaning the drain's release-or-terminalize rule, the resume
contracts, and the observation-latency guarantee, is in the [workflows guide's
cancellation section](../guides/workflows.md).
The vanilla-row face of the same channels is in
[cancellation.md](../guides/cancellation.md).

`CancelState`, the direct path's mutable context, is exported for embedders that
drive `run(...)` or `FlowRunner` without a worker. Pass it as `cancel_state=` to
either entry point, then call `request_cancel(origin, *, reason=None,
principal=None)`. That stamps the origin before the event is set, so a woken
body always reads coherent state, is repeatable, refuses `CancelOrigin.NONE`,
and never downgrades an operator origin to a later shutdown signal.

Direct injection is an observation interface, not the durable operator verb: it
does not flip the run root, write a cancel request, or invoke the worker's
shutdown release. An embedder that needs the operator's terminal verdict must
call `cancel_workflow_run` for the durable request and signal the context to
wake the direct body. The guide's release-versus-terminalize table is the fleet
path's contract.

## The dependency binding (`deps=` / `deps_factory=`)

The body's dependency injection: declare a deps type per app, have bodies opt in
with a last parameter annotated as `deps:`, and the binding supplies one
instance.

The [workflows guide's deps section](../guides/workflows.md)
covers when to pick each form, the lifecycles, and the scope. This page lists
the contracts.

The declaration surfaces and their deps-binding keywords:

- `WorkflowApp(deps=None, deps_factory=None, deps_teardown=None,
  deps_generation=None)` is the app's one binding, carried by the compile into
  every entry point. The worker-hosted execution path and the packaged `run(...)`
  read it from the compiled object.
- `FlowRunner(compiled, pool, schema, *, worker_id=None, deps=None,
  deps_factory=None, deps_teardown=None, deps_generation=None,
  default_start_to_close=None, cancel_state=None)` is the direct path. An
  explicit `deps=` or `deps_factory=` overrides the compiled binding, and `E12`
  re-runs against the effective binding. Passing both is refused.
- `run(flow, pool, schema, *, ..., deps=None, deps_factory=None,
  deps_teardown=None)` is the packaged one-call path, where the instance is
  released when the call returns.

Declaration-site refusals raise `ValueError`: `deps=` with `deps_factory=`,
`deps_teardown=` or `deps_generation=` without a `deps_factory=`, and an async
context-manager or async-generator factory paired with `deps_teardown=`.
Non-callable factory, teardown, or generation arguments raise `TypeError` at the
same boundary. The resolve-time refusal covers what the declaration cannot see:
a plain factory that produces an async context manager while `deps_teardown=`
is also given. At rotation, a generation source answering any other type
produces a `TypeError` through the rotation's error channel, and the current
instance keeps serving.

The factory forms and the single-teardown-owner precedence, with at most one
teardown attempt per resolved instance:

1. An async context manager or async generator factory, including a plain
   factory whose product is an async context manager: its `__aexit__` or
   finalisation is the sole owner.
2. A plain sync or async factory plus `deps_teardown=callback`: the callback is
   the sole owner even when the product exposes `aclose()`.
3. A plain factory with no callback: the product's `aclose()` when it has one,
   otherwise no teardown.

The factory is invoked lazily, never at declaration, compile, or validation
time, on the running event loop at the first body execution that declares the
deps parameter. It is serialized by an `asyncio.Lock`, so concurrent first
claims run it exactly once. A failing factory caches nothing: the exception
propagates to that body and the next claim retries.

The scope: the worker-hosted path resolves the app's factory once per (declared
binding, worker identity, event loop). Every workflow of the app on that worker
shares the instance, workgroup children (separate loops) and co-resident workers
each resolve their own, and one worker's teardown never reaches another's. The
direct path is per runner, so each drive-created child runner owns its own.

The lifecycle order on the worker, for a graceful shutdown and for a crash
unwind where the exit stack runs: TaskGroup drain, then every already-resolved
factory-created deps instance released exactly once, each with its own bounded
attempt, then the Postgres role pools close. Every reload (SIGHUP,
`request_reload()`, or scheduled) runs the deps hand-off before any pool swap:
the generation is re-read, in-flight bodies drain with a bound, the superseded
instance releases once, and, when the generation advanced, the cached runners
are evicted. A hard-killed worker (`SIGKILL`, OOM) runs no teardown.

The drain bound is not an unlimited clean-completion promise: protection ends at
the bound. A changed generation's superseded instance is released anyway,
old-pool closure proceeds after its own bounded claim drain, and a body or
finalize still running after that point can fail and follows ordinary durable
job-failure recovery. Its later unwind runs no second teardown, and the worker
emits `workflow-deps-drain-timeout`.

Direct-path disposal and rotation: `FlowRunner` is an async context manager
(`async with FlowRunner(...)` or `await runner.aclose()`), which releases the
resolution it minted plus every child runner, attempting each owner even when an
earlier one fails, then propagating the failure.

`await runner.reload_deps(drain_timeout=...)` rotates the binding to its current
generation and returns a `DepsRotation`, exported at `taskq.workflows`:
`rotated`, `generation`, `previous_generation`, `had_instance`, `drained`,
`error`. It returns `drained=False` when the bound expired before releasing the
superseded instance anyway, and a body still using that instance can then fail
and follows ordinary durable job-failure recovery. A generation-source or
superseded-release failure is returned in `error`, not raised. The call is
refused only when neither the runner nor any drive-created child has a factory
binding, or when the runner's resolution is worker-owned.

Telemetry: on the worker-hosted path, the structured log events
`workflow-deps-resolved`, `workflow-deps-torn-down`, `workflow-deps-rotated`,
`workflow-deps-drain-timeout`, `workflow-deps-resolve-failed`,
`workflow-deps-teardown-timeout`, `workflow-deps-teardown-error`, and
`workflow-deps-rotate-failed` carry `workflow`, `worker_id`, and `generation`.
The metrics `taskq.workflows.deps_resolved` carries `workflow` and `generation`,
and `taskq.workflows.deps_torn_down` adds `outcome` (`ok` or `failed`).
`worker_id` stays off the metrics, per the cardinality rule.
