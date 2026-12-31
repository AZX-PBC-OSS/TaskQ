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
def doc_ingest() -> Promise[dict[str, int]]:
    fetched = step(fetch, Ingest(doc_id="d1"), queue="cpu")
    both = gather([fetched])
    return build(step(summarize, both, queue="cpu"))


compiled = app.get("doc_ingest")
compiled.validate()
print(compiled.mermaid())
```

The builder returns `Promise[dict[str, int]]`: both wired bodies are
`@app.actor` handles, and each `WorkflowActor[P, R]` handle carries its
declared return type through `step`, `gather`, and `build`.

`Promise[T]` is the wiring. A promise consumed downstream becomes an edge, and a
call with several promise arguments is the fan-in join whose user body is that
node's body. Plain types travel as data. Nothing about the tree is stored: the
graph is spelled by the wiring and compiled fresh, and the same module compiles
to the same bytes.

## Wiring Verbs & App {#wiring-verbs-app}

The authoring surface: the workflow app, compiled workflows, the wiring verbs,
and the step and workflow declarations. The detailed parameter contracts render
below on each symbol.

::: taskq.workflows
    options:
      show_source: false
      members:
        - CompiledWorkflow
        - Exit
        - GateDecl
        - Promise
        - RouteArm
        - WorkflowApp
        - WorkflowSymbol
        - build
        - gather
        - map_source
        - route
        - sink
        - step
        - loop
        - Done
        - Refine
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"
      heading_level: 3
      show_root_heading: false
      show_root_toc_entry: false

### The wiring verbs {#the-wiring-verbs}

`step()` is the only verb that names a node, and most policy lives on its
arguments. `gather`, `map_source`, `route`, `sink`, `build`, and `loop` cover
the remaining graph shapes. `gather([p])` keeps the element type: a list of
`Promise[Report]` becomes `Promise[list[Report]]`, and mixed inputs keep
their union when the list is annotated, so
`mixed: list[Promise[Report | Config]]` gathers to
`Promise[list[Report | Config]]` and an explicit `list[Promise[object]]`
upcast gathers to `Promise[list[object]]`; an unannotated mixed list is not
promised across type checkers. The
[Building flows guide](../guides/workflows/building-flows.md) walks through the
arguments, joins, fan-out, fan-in bounds, skipping, early exit, and route
contracts.

### The workflow declaration {#the-workflow-declaration}

`@app.workflow` accepts five authoring forms and returns the original builder
as a `WorkflowSymbol`. `app.get`, `app.has`, `run`, `FlowRunner`, and
`ctx.spawn_flow` accept that symbol by identity on the declaring app. The
[Building flows guide](../guides/workflows/building-flows.md) covers the
declaration forms and the [Reliability guide](../guides/workflows/reliability.md)
covers run keys, max active runs, windowed deduplication, run reservations,
and the run-level terminal hook.

### `@app.actor` {#appactor}

`@app.actor` wraps a body in a reusable `WorkflowActor[P, R]` handle carrying
retry, capacity, and row-default terms. Wiring that handle with `step()` seeds
those terms onto the node, and explicit step arguments override them. The
handle's `queue` is recorded in the app's known-queue universe for validation.
Placement (`actor=`/`queue=`) stays the step's decision: the handle's `name`
and `queue` are not inherited. Boot projection compiles the workflows and
projects `ActorConfig` rows from the compiled effective placement and folded
capacity terms.
An `@app.actor` body is a `WorkflowActor[P, R]` handle, with `P` inferred from
the parameters after `ctx` and `R` from the body's return annotation; `step`,
`map_source`, `route`, and `build` preserve `R`. A direct call
`await handle(ctx, ...)` returns `R` with positional arguments erased to
`object`; keyword arguments are rejected. The handle type is exported from
`taskq.workflows.api`; a strict external annotation that does not name the
parameters uses `WorkflowActor[..., object]`. See [Building
flows](../guides/workflows/building-flows.md) and [Capacity
declarations](../guides/workflows/operations.md).

::: taskq.workflows.api.WorkflowActor
    options:
      show_source: false
      heading_level: 4
      show_root_heading: true
      show_root_full_path: false
      show_root_toc_entry: false
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"

### `validate()`: the checker-independent validator {#validate-the-checker-independent-validator}

`compiled.validate()` runs in pytest, in CI, and at worker boot. It returns the
diagnostics as a tuple of validation errors, empty when clean, so a doc example
that claims a zero-warning compile can assert against the return. Error-class
diagnostics also raise.

The validator ships 31 rules, listed below. Every rule is classified, and the
governing rule is zero false positives: refusing a valid graph is the compile's
version of over-rejection.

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

### The Mermaid emission {#the-mermaid-emission}

`compiled.mermaid()` is a pure function of the wiring: byte-stable and
golden-testable. The node and edge formats are documented on
`CompiledWorkflow.mermaid` above.

### The loop (`loop`, `Done`, `Refine`) {#the-loop-loop-done-refine}

`loop()` runs fresh jobs per iteration, stops on `Done`, and threads
`Refine(feedback)` into the next iteration. It infers `Promise[R]` from a
callable or `@app.actor` body returning `Done[R] | Refine[Any]`; a
`Refine`-only, unresolved, or otherwise unshaped body stays accepted on the
permissive `Promise[Any]` fallback. The carry contract, iteration bounds,
escalation policy, and wait-shape rules are documented on `loop` and in the
[Building flows guide](../guides/workflows/building-flows.md).

## Execution & Context {#execution-context}

The runner, the packaged one-call path, the body's runtime context, the
cancellation carriers, dependency rotation, and the read-side progress surface.

::: taskq.workflows
    options:
      show_source: false
      members:
        - AggregateRead
        - CancelOrigin
        - CancelState
        - DepsRotation
        - FlowRunner
        - RunClaim
        - StepContext
        - WorkflowRunResult
        - cancel_workflow_run
        - keyed_display
        - read_map_aggregate
        - retry_workflow_node
        - run
        - run_display
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"
      inherited_members:
        - spawn_flow
        - wait_signal
        - signal
        - wait_until
        - cancel_event
        - cancellation_requested
        - cancel_origin
        - cancel_reason
        - cancel_principal
        - wait_cancelled
        - retry_node
      heading_level: 3
      show_root_heading: false
      show_root_toc_entry: false

### The runner (create, drive, result) {#the-runner-create-drive-result}

`FlowRunner(compiled, pool, schema)` is the reference worker, while `run(...)`
is the packaged one-call path that creates, drives, and reads a run.
`WorkflowRunResult.result` and `FlowRunner.result(...)` are typed
`object | None`: the result is decoded JSONB, models decode to dicts rather
than rehydrated instances, and callers validate with
`Model.model_validate(...)`. The [Running workflows in production
guide](../guides/workflows/operations.md) and the [Reliability
guide](../guides/workflows/reliability.md) cover worker capability,
orchestration-only drives, run keys, and failure recovery.

### The read-side progress surface (`run_display`, `read_map_aggregate`) {#the-read-side-progress-surface-run_display-read_map_aggregate}

`run_display`, `keyed_display`, and `read_map_aggregate` are read-only views
over the run's own rows. The [Progress guide](../guides/progress.md) covers the
state and stream channels, display rendering, and aggregate reads.

### The body's cancellation surface (`StepContext`) {#the-bodys-cancellation-surface-stepcontext}

`StepContext` composes the cancellation mixin. The members render on
`StepContext` above; `input` is typed `object` and `substep(...)` returns
`object`, so validate the run input with `Model.model_validate(ctx.input)` and
a replayed substep value with `Model.model_validate(...)` when a model is
needed. The [Cancellation guide](../guides/cancellation.md) and the [Human
approvals and timers guide](../guides/workflows/hitl-and-timers.md) cover the
origin dispositions, resume contracts, and observation latency.

### The dependency binding (`deps=` / `deps_factory=`) {#the-dependency-binding-deps-deps_factory}

`WorkflowApp`, `FlowRunner`, and `run` share one binding door: a static
`deps=` instance or a lazy `deps_factory=` with optional teardown.
`deps_generation` (generation rotation) is accepted by `WorkflowApp` and
`FlowRunner` only, not by `run()`. The [Building flows guide](../guides/workflows/building-flows.md)
covers the selection table, teardown-owner precedence, lifecycle, and rotation.

## Streaming Chains & Execution Policy {#streaming-chains-execution-policy}

The chain surface, streaming sources and barriers, execution policy, emit
backpressure, and terminal effects.

::: taskq.workflows
    options:
      show_source: false
      members:
        - CLEAR_POLICY
        - Chain
        - ChainBarrierSummary
        - DONE
        - ExecutionPolicy
        - ExhaustionEvent
        - FiniteReservationCohort
        - RetrySpec
        - Route
        - RunTerminalEvent
        - RunTerminalOutcome
        - Step
        - TerminalEffect
        - WorkflowRetryOverride
        - chain_barrier
        - chain_fork
        - chain_source
        - chain_start
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"
      heading_level: 3
      show_root_heading: false
      show_root_toc_entry: false

### Typed chain execution policy {#typed-chain-execution-policy}

`Step`, `Chain`, and `chain_source` accept one shared `ExecutionPolicy`.
`RetrySpec` wraps the validated retry policy and carries typed exception
overrides and optional terminal effects. The [Reliability
guide](../guides/workflows/reliability.md) covers precedence, retry
declarations, strict reservations, capacity ownership, and deadlines.

### Emit backpressure (`max_in_flight`, `EmitBackpressure`) {#emit-backpressure-max_in_flight-emitbackpressure}

`@app.workflow(..., max_in_flight=N)` bounds the whole-page admission of a
streaming source. When a page does not fit, `ctx.emit_batch` raises
`EmitBackpressure` and the runner parks the source without spending retry
budget. The full park, wake, reservation, and admin display contract renders on
`EmitBackpressure`.

### The streaming source's caller-owned transaction (`conn=`) {#the-streaming-sources-caller-owned-transaction-conn}

`ctx.cursor(conn=conn)` and `ctx.emit_batch(..., conn=conn)` join a transaction
the source body already owns. The preflight, savepoint, lock-order, codec, and
lease-refresh contract renders on `StepContext.emit_batch`. The [Building flows
guide](../guides/workflows/building-flows.md) shows a runnable importer shape.

### The all-emitted chain barrier (`chain_barrier`, `ChainBarrierSummary`) {#the-all-emitted-chain-barrier-chain_barrier-chainbarriersummary}

`chain_barrier(src)` wires a derived `<src.key>.barrier` node over a
`chain_source`. The summary fields, conservation guarantees, wait scope,
placement, runtime mechanics, and build refusals render on `chain_barrier` and
`ChainBarrierSummary`.

### Authored terminal effects {#authored-terminal-effects}

`RetrySpec(on_exhaustion=TerminalEffect(...))` declares a typed effect for a
node that exhausts its budget. The independent policy, atomic intent, at-least
once guarantees, and guard requirements render on `TerminalEffect`,
`ExhaustionEvent`, and `RetrySpec`. The guarded migrations are in the
[migration notes](../guides/upgrading/migrations.md).

### The run-level terminal hook {#the-run-level-terminal-hook}

`@app.workflow(..., on_terminal=TerminalEffect(...))` declares one hook per
run incarnation. The settlement marker, epoch handling, boundaries, and schema
requirements render on `WorkflowApp.workflow`, `RunTerminalEvent`, and
`TerminalEffect`. The fleet-first rollout is covered in the
[migration notes](../guides/upgrading/migrations.md).

## HITL & Progress Listeners {#hitl-progress-listeners}

The programmatic hold client, typed hold and progress listener families, and
their event unions.

::: taskq.workflows
    options:
      show_source: false
      members:
        - Backfilled
        - DeliveryResult
        - Expired
        - HitlClient
        - HitlListener
        - HoldCreated
        - HoldEvent
        - HoldExpired
        - HoldResolved
        - ProgressBackfilled
        - ProgressEvent
        - ProgressListener
        - ProgressUpdated
        - TimerWake
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"
      inherited_members:
        - start
        - stop
      heading_level: 3
      show_root_heading: false
      show_root_toc_entry: false

The [Human approvals and timers guide](../guides/workflows/hitl-and-timers.md)
covers waits, hold status values, notifications, expiry, timers, and progress
reporting. The [Progress guide](../guides/progress.md) covers the listeners and
streaming surfaces.

## Child Flows {#child-flows}

Child flows are real runs spawned from a step through `ctx.spawn_flow`, with a
typed result contract and a closed outcome union.

::: taskq.workflows
    options:
      show_source: false
      members:
        - DEFAULT_SPAWN_MAX_DEPTH
        - ChildCancelled
        - ChildFailed
        - ChildHandle
        - ChildOk
        - ChildOutcome
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"
      heading_level: 3
      show_root_heading: false
      show_root_toc_entry: false

The [Child flows section of the Building flows
guide](../guides/workflows/building-flows.md) covers lineage, slots and keys,
depth, result contracts, target contracts, and retention.

## Run Review, Fork & Diff {#run-review-fork-diff}

The review service, presentation views, durable fork lineage, two-axis run
diffs, and fork inputs.

::: taskq.workflows
    options:
      show_source: false
      members:
        - FORK_STATEMENT_TIMEOUT_MS
        - FORK_TERMINAL_STATUSES
        - FORK_WRITE_TIMEOUT_SECONDS
        - ForkLink
        - ForkRunResult
        - HoldSummary
        - OmittedReason
        - ResolvedInput
        - ResolvedStepIO
        - RunDiff
        - RunReview
        - RunReviewer
        - RunSummary
        - StepDiff
        - StepDiffOp
        - StepDiffOpKind
        - StepDiffView
        - StepIOView
        - StepOverride
        - StepSummary
        - StepTarget
        - StepTargetLike
        - StructuralStatus
        - TraceEvent
        - TraceKind
        - TracePage
        - UpstreamInput
        - ValueStatus
        - has_truncated_value
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"
      heading_level: 3
      show_root_heading: false
      show_root_toc_entry: false

### Forking a run (`fork_run`) {#forking-a-run-fork_run}

`FlowRunner.fork_run` uses the runner's compiled workflow;
`RunReviewer.fork_run` resolves the source root's declared workflow through
`workflow_app`. The [Run review, decisions, and actor lineage
guide](../guides/run-review-and-lineage.md) covers arguments, row invariants,
topology scope, timeout bounds, and typed errors.

### Fork lineage and run diff (`list_forks`, `diff_runs`, `diff_step`) {#fork-lineage-and-run-diff-list_forks-diff_runs-diff_step}

`RunReviewer` exposes fork lineage and run comparison without schema
migrations. The [Run review, decisions, and actor lineage
guide](../guides/run-review-and-lineage.md) covers the rendered views,
classification axes, walk budgets, and HTTP and Admin UI consumers.

## Workflow Exceptions {#workflow-exceptions}

The typed exceptions raised by the workflow engine, including fork, child-flow,
emit, substitution, loop, and reservation refusals. The [Exceptions API
reference](exceptions.md) indexes the package-wide taxonomy; the [Workflows
guide](../guides/workflows.md) links each failure contract to its task-oriented
explanation.

::: taskq.workflows
    options:
      show_source: false
      members:
        - ChainBarrierConservationError
        - ChildFlowLostError
        - ChildResultContractError
        - ChildWorkflowNoTerminalError
        - ChildWorkflowUnknownError
        - DuplicateSubstepError
        - EmitBackpressure
        - EmitOutsideChainSourceError
        - EmitReservationExceededError
        - EmitTransactionError
        - FanInBoundExceededError
        - ForkOverrideValidationError
        - ForkPlanTooLargeError
        - ForkRequestConflictError
        - ForkSourceNotFoundError
        - ForkSourceNotTerminalError
        - ForkSourceStateError
        - ForkTimeoutError
        - ForkWorkflowMismatchError
        - LoopWaitShapeError
        - MapIndexSchemaError
        - MaxActiveRunsExceededError
        - MaxActiveRunsLockTimeoutError
        - RetryDeferralBudgetExceeded
        - RouterNotTotal
        - RunReservationAncestorConflictError
        - SpawnDepthExceededError
        - SpawnKeyReservedError
        - SpawnResultModelError
        - SpawnRootNotLiveError
        - SpawnTargetNotAWorkflowError
        - UnsupportedForkTargetError
        - WorkflowBuildError
        - WorkflowForkError
        - WorkflowPolicyError
        - WorkflowRunCancelledError
        - WorkflowRunError
      filters:
        - "!^_[^_]"
        - "!^__slots__$"
        - "!^__post_init__$"
        - "!^__repr__$"
        - "!^__cause__$"
      heading_level: 3
      show_root_heading: false
      show_root_toc_entry: false
