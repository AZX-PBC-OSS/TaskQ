# Building flows

This page covers the authoring surface: how steps are wired, what a body can
receive, how types are checked, and how to fan out, branch, loop, spawn child
flows, and stream records. The overview and a runnable quick start live in
[Workflows](../workflows.md).

## A runnable fan-out and reduce

Two independent steps feed one reducer, and a fourth step consumes the
reduction. The example compiles and validates the graph; it needs no
database.

```python
from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

app = WorkflowApp()


class Ingest(BaseModel):
    doc_id: str


class Stats(BaseModel):
    n: int


@app.actor(queue="cpu")
async def stage_a(ctx: StepContext, params: Ingest) -> Stats:
    return Stats(n=1)


@app.actor(queue="cpu")
async def stage_b(ctx: StepContext, params: Ingest) -> Stats:
    return Stats(n=2)


@app.actor(queue="cpu")
async def reduce(ctx: StepContext, a: Stats, b: Stats) -> Stats:
    return Stats(n=a.n + b.n)


@app.actor(queue="cpu")
async def tail(ctx: StepContext, total: Stats) -> Stats:
    return total


@app.workflow("doc_ingest")
def doc_ingest() -> Promise[Stats]:
    a = step(stage_a, Ingest(doc_id="d1"), key="a")
    b = step(stage_b, Ingest(doc_id="d1"), key="b")
    reducer = step(reduce, a, b, key="reducer")  # two parents: a join
    return build(step(tail, reducer, key="tail"))  # a normal downstream step


compiled = app.get("doc_ingest")
compiled.validate()  # returns a tuple of diagnostics; empty here
```

This builder is annotated `Promise[Stats]` because `stage_a`, `stage_b`,
`reduce`, and `tail` are `@app.actor` handles: each `WorkflowActor` handle
carries its body's return type through `step` and `build`, so the terminal
`Stats` reaches the builder without a cast.

The reducer declares two `Stats` parameters and receives two decoded parent
results, in wiring order. Nothing in its body knows it is a join; the second
promise argument is what made it one.

`@app.workflow` works in five forms: bare `@app.workflow` (using the builder's
`__name__`), `@app.workflow()`, `@app.workflow("name")`,
`@app.workflow(name="name")`, and keyword-only options such as
`@app.workflow(max_active_runs=2)`. Every form returns the original builder
function, so `app.get(doc_ingest)`, `app.has(doc_ingest)`,
`run(doc_ingest, ...)`, and `FlowRunner(doc_ingest, ...)` accept the decorated
function directly. `app.get` and `app.has` match a symbol by identity on the
app that declared it (string names still look up by name).

## Step arguments

`step()` is the only verb that names a node, so most policy lives here.

| Argument | Default | Meaning |
| --- | --- | --- |
| `body` | required | An async callable whose first parameter is `ctx: StepContext`. |
| `*args` | none | Promise arguments become parents (edges); plain values ride the node payload. |
| `key` | the function name | The node's step key. Keep it stable across runs, retries, and redeploys. |
| `actor` | `"wf"` | The actor whose capacity and placement the row belongs to. |
| `queue` | `"default"` | The queue a worker must consume to run this row. |
| `on_failure` | `"fail_closed"` | What this node does when a parent fails: fail the run, or absorb the failure as a `FailureInfo` item (`"collect"`, also spelled `"maybe"`). |
| `max_attempts` | `3` | Body-failure attempts before the node fails for good. |
| `retry_kind` | inherit | `"permanent"` turns the retry ladder off. |
| `skip` | none | A predicate `state -> bool` evaluated at dispatch; `True` skips the node with a recorded result. |
| `gates` | `()` | The typed holds this node may wait on, declared at compile time. |
| `progress_schema` | none | A model that validates this node's `ctx.progress(data=...)` payloads. |
| `rate_limits` | `()` | Token buckets the claim path acquires before the body runs. |
| `max_concurrent` | none | The actor's per-round admission limit (a damper, not a hard cap). |
| `reservations` | `()` | Strict leased concurrency slots for this node. |
| `result_ttl` | none | Seconds before the stored result is eligible for expiry. |
| `priority` | none | The row's claim priority; higher claims first. |
| `start_to_close` | none | A `timedelta` deadline per attempt. |
| `cache` | `False` | Reuse an earlier run's result for the same body and input. |
| `cache_ttl` | 24 hours | The in-database expiry for a cached result. Requires `cache=True`. |

Every duration argument (`cache_ttl`, `result_ttl`, `budget_s`, `timeout_s`)
accepts a `datetime.timedelta` or a plain number of seconds.
`start_to_close` is the exception: it accepts a `timedelta` only.

Which verb accepts which term:

| Term | `step` | `map_source` | `route` | `RouteArm` | `gather` | `loop` |
| --- | --- | --- | --- | --- | --- | --- |
| `key=` | yes | no (the join key is derived) | no | no | no | yes |
| `actor=` / `queue=` | yes | `queue=` | `queue=` | both | no | no |
| `on_failure=` | yes | yes | yes | no | yes | no (the loop uses `on_exhausted=`) |
| `max_attempts=` / `retry_kind=` | yes | `max_attempts=` | `max_attempts=` | no | no | no |
| `rate_limits=` | yes | yes | no | yes | no | no |
| `max_concurrent=` / `reservations=` | yes | no | no | yes | no | no |
| `result_ttl=` / `priority=` / `start_to_close=` | yes | no | no | yes | no | no |
| `skip=` / `gates=` / `progress_schema=` | yes | no | no | no | no | `gates=` |
| `cache=` / `cache_ttl=` | yes | no | no | no | no | no |

A term absent from a verb's signature is not accepted there; passing one
raises `TypeError` at wiring time, before any row exists.

### Actors as reusable bodies

`@app.actor(...)` wraps a body in a reusable `WorkflowActor[P, R]` handle with
retry, capacity, and row-default terms, and adds the handle's `queue` to the
app's known queues for validation. Wiring that handle with `step()` makes its
declared retry and capacity terms the node's defaults
(`step(extract, "doc-1", key="extract")` picks up the handle's
`max_attempts=`), and an explicit `step()` argument wins.

The decorator's own defaults (`max_attempts=3`, `retry_kind="transient"`) are
not declarations: an actor that does not state them leaves the node as an
unwired body would be. Placement stays the step's decision, so the handle's
`name` and `queue` do not become the node's actor and queue. Boot projection
projects `actor_config` rows from compiled effective placement, not from a
standalone handle's `name` or `queue`.

## What a body receives

A body's parameters arrive through three channels, in positional order.

| Channel | Position | What it carries | Declared by |
| --- | --- | --- | --- |
| Context | first parameter, always `ctx: StepContext` | The run's machinery: `ctx.input`, `ctx.progress`, `ctx.substep`, `ctx.emit_batch`, the cancellation surface. | Fixed, never wired. |
| Wired payload | parameters after `ctx`, in wired order | Each parent's decoded result, then any plain values declared at the wiring site. | The wiring arguments. |
| Dependencies | last parameter, opt-in | The app's bound deps object: clients, pools, handles. | The parameter's annotation plus `WorkflowApp(deps=...)` or `WorkflowApp(deps_factory=...)`. |

The common confusion is between `ctx.input` and a wired payload. `ctx.input`
is the run's input: the same value in every node of the run. A node's own
payload is its wired arguments, which are a producer's decoded result.
`run(flow, input=...)` seeds `ctx.input` only; it does not seed any body's
wired parameters. Read run-wide facts once, in a source body, and pass them
downstream as data.

## Dependency injection

Steps often need a client, a pool, or a configuration object. Module globals
make bodies hard to test and impossible to swap per environment. Declare a
deps type per app, bind one instance at the app or runner, and let bodies opt
in by declaring the parameter:

```python no-exec - declaration excerpt: the bodies live in the application's own module
from dataclasses import dataclass

from taskq.workflows import Promise, StepContext, WorkflowApp, build, map_source, step


@dataclass(frozen=True, slots=True)
class EnrichDeps:
    marker: str = "enrich-client"


app = WorkflowApp(deps=EnrichDeps())  # one instance, bound once


@app.actor(queue="cpu")
async def enrich(ctx: StepContext, doc_id: str, deps: EnrichDeps) -> str:
    # The third parameter is the deps declaration: the signature is the opt-in.
    return f"{deps.marker}:{doc_id}"


@app.workflow("doc_enrich")
def doc_enrich() -> Promise[list[str]]:
    ingested = step(list_docs, key="ingest")
    enriched = map_source(ingested, enrich)  # map children get the same instance
    return build(enriched)
```

`doc_enrich` returns `Promise[list[str]]`: `map_source` preserves the list
shape, and the `@app.actor` handle `enrich` carries its `str` return type
into the mapped element type. The intermediate handles keep their inferred
types without explicit annotations.

The checks at `app.get(...)`:

- A body that declares the deps parameter while the app binds nothing is
  refused, and the message names the fix.
- A body whose annotation the bound instance does not satisfy is refused,
  with both type names.
- Any other mismatch in argument count is the ordinary arity error.

The bound instance is the same object for every body of the app: step bodies,
map children, loop iterations, and hold resumes. The runner never inspects
it; the type check happens at decoration and compile time.

### Static deps and lazy factories

| | `WorkflowApp(deps=...)` | `WorkflowApp(deps_factory=...)` |
| --- | --- | --- |
| When the instance exists | At the declaration site, before any event loop. | On the running loop, at the first body that declares the deps parameter. |
| Good for | Cheap, loop-agnostic objects: config, pure client wrappers. | Loop-bound resources: `asyncpg` pools, async HTTP clients, anything with an async release. |
| Teardown | The app owns none; release it where you created it. | The factory declaration owns it and releases it on shutdown, reload, and close. |

`deps=` and `deps_factory=` are mutually exclusive at every entry point
(`WorkflowApp`, `FlowRunner`, `run`). A static `deps=` also refuses
`deps_teardown=` and `deps_generation=`, which only make sense for a
factory-created instance.

A factory is never called at declaration, compile, or validation time. The
accepted forms:

```python no-exec - declaration excerpt: the factory shapes, one teardown owner each
from contextlib import asynccontextmanager

from taskq.workflows import WorkflowApp


class Deps:
    async def aclose(self) -> None: ...


@asynccontextmanager
async def managed_deps():  # this exit is the teardown
    resource = Deps()
    yield resource
    await resource.aclose()


def sync_factory() -> Deps:  # the product's aclose() is the teardown
    return Deps()


app = WorkflowApp(deps_factory=managed_deps)  # or a bare async generator function
```

Each instance has exactly one teardown owner, chosen in this order:

1. The context-manager factory. Its exit or finalisation releases what it
   yielded. Pairing this form with `deps_teardown=` is refused.
2. The explicit `deps_teardown=` callback, even when the object also has
   `aclose()`.
3. The product's own `aclose()`, when a plain factory produced an object that
   has one.

A factory that raises caches nothing: the exception reaches the body and the
next claim retries the factory.

On a worker, the factory resolves once per binding, per worker, per event
loop, under a lock, so concurrent first claims serialise. A second worker, a
workgroup child, or a second loop gets its own instance. A `FlowRunner` resolves
once per runner and releases it when you close the runner
(`async with FlowRunner(...) as runner:` or `await runner.aclose()`).

Shutdown drains in-flight claims, releases each resolved instance once with a
bounded attempt, then closes the Postgres pools. A SIGKILL runs no teardown.

To rotate on reload, declare `deps_generation=`, a callable returning an `int`
or `str` that changes with the factory's inputs. A reload swaps in the new
instance, lets running bodies finish within a bound, releases the superseded
instance once, and evicts cached runners. The direct path is
`await runner.reload_deps(drain_timeout=...)`. The worker logs
`workflow-deps-resolved`, `workflow-deps-torn-down`, `workflow-deps-rotated`,
and the failure events beside them, with `workflow`, `worker_id`, and
`generation`; the metrics `taskq.workflows.deps_resolved` and
`taskq.workflows.deps_torn_down` carry `workflow` and `generation`.

## Typing and build-time validation

Two independent checks run on every graph, and they answer different
questions.

| Question | Checked by | When |
| --- | --- | --- |
| Is a data handle passed to `build()` as a residual? | The type checker | In your editor and in CI |
| Is a promise passed where a decoded value is expected? | The type checker | In your editor and in CI |
| Does `gather` keep its element type? | The type checker | In your editor and in CI |
| Can a consumer's declared payload type accept the producer's declared type? | `validate()` | At compile, and at worker boot |
| Can a consumer's parameter be checked at all (not `Any` or `dict`)? | `validate()` | At compile, and at worker boot |
| Is every produced value consumed or explicitly sunk? | `validate()` | At compile, and at worker boot |

The workflow builder's type is `WorkflowSymbol[R]`, which is
`Callable[[], Promise[R]]`, not `Callable[[], object]`. `step`,
`map_source`, `route`, `gather`, and `build` carry `R` from a body's return
annotation. An `@app.actor` body is a `WorkflowActor[P, R]` handle: the
decorator infers `P` from the post-context parameters and `R` from the
body's return annotation, and the wiring verbs preserve `R` through the
graph. A direct call on the handle returns `R`; its positional arguments
are erased to `object`, and keyword arguments are rejected. Strict external
annotations that do not name the parameter list spell the erased handle
`WorkflowActor[..., object]`; call sites need no explicit type arguments or
casts. The table below records the boundaries that stay wide by design and
their reasons.

| Boundary | Annotation | Why this boundary has this type |
| --- | --- | --- |
| Actor handle | `WorkflowActor[P, R]` | Carries the body's parameter and return types through the wiring verbs; `step`, `map_source`, `route`, and `build` preserve `R`. |
| Flow input | `StepContext.input: object` | Runtime-decoded input JSON; no declared input model; validate with `Model.model_validate(ctx.input)`. |
| Substep | `substep(...) -> object` | Replay returns decoded ledger JSON; the first run returns `fn`'s result; validate with `Model.model_validate(...)` when a model is needed. |
| Progress data | `dict[str, object] \| None` | Arbitrary optional JSON validated by `progress_schema=`; runtime requires a dict. |
| Decision data | `Mapping[str, object] \| BaseModel \| None` | Redacted JSON/model detail, normalized to bounded jsonb. |
| `for_each` callback | `Callable[[T], Awaitable[object]]` | Callback result is awaited and discarded; item type `T` is preserved in `ItemOutcomes[T]`. |
| Handle attribute forwarding | `WorkflowActor.__getattr__ -> object` | Forwards wrapped-function attributes (`__name__`, `__doc__`, stamps); only the known API is typed. |
| Direct actor call | `__call__(ctx, /, *args: object) -> R` | Positional-only runtime call; payload and arity are not statically checked; the return type `R` is preserved; keyword arguments are rejected. |
| Wiring arguments | `step(*args: object)` | Bodies receive decoded data, not handles; `validate()` owns payload compatibility (`E5`/`E15`). |
| Compiled graph | `CompiledWorkflow` unparameterized; `app.get(str)` | A name/shared-registry mutable graph has no static terminal type; pass a typed `WorkflowSymbol[R]` if needed. |
| Run / runner result | `WorkflowRunResult.result: object \| None`; `FlowRunner.result(...) -> object \| None` | JSONB-decoded result; models become dicts, not rehydrated; validate with `Model.model_validate(...)`. |
| Loop terminal | `Promise[R]` for `Done[R]`; `Promise[Any]` fallback | A plain callable or `@app.actor` body returning `Done[R] \| Refine[Any]` infers `Promise[R]`; a `Refine`-only, unresolved, or otherwise unshaped body stays on the permissive `Promise[Any]` fallback. |

Wired arguments are erased to `object` at the `step()` call, because a value
may be a promise or plain data. That is why a producer/consumer mismatch is not
a checker error at the wiring line, and why `validate()` exists: it sees the
compiled graph. It returns a tuple of diagnostics, empty when clean;
`compiled.validate()` raises on errors, so read the tuple when you also want
warnings.

| Rule | What it refuses |
| --- | --- |
| `E1` | A cycle. |
| `E2` | A promise nobody consumes, sinks, or returns from `build`. |
| `E3` | A join with no incoming edges. |
| `E4` | A body parameter with no type annotation. |
| `E5` | A consumer whose declared type cannot accept its producer's type, including an unannotated or `Any` parameter that hides the mismatch. |
| `E6` | A join with more than 1000 declared parents. |
| `E7` | A promise recorded by another app's graph. |
| `E8` | A loop body refining an unrelated model against its declared `carry_type`. |
| `E9` | A first parameter that is not `StepContext` (or the explicitly unchecked `Any`). |
| `E10` | A body whose parameter count does not match its wired arguments. |
| `E12` | A deps parameter with no binding, or with a binding of the wrong type. |
| `E15` | A route branch declared for a superclass or an unrelated model. |
| `E22` | A `skip=` predicate on a fan-out source. |
| `W1` | A wait with no deadline. |
| `W2` | A queue that no actor declares and `TASKQ_QUEUES` does not name. |

`W1` and `W2` are warnings, not refusals. A queue that no worker consumes
still fails loudly at worker boot when `TASKQ_QUEUES_STRICT` is set.

## Fan-out and reduce

`map_source` takes the list from a source node at runtime. The source's
finalize forks one child per item, and the derived join at
`<source-key>.join` collects them.

```python no-exec - excerpt: the bodies are the application's own
from taskq.workflows import Promise, map_source, step


@app.workflow("scored_rows")  # app: the application's WorkflowApp
def scored_rows() -> Promise[list[object]]:
    rows = step(list_rows, key="rows")  # Promise[list[Row]]
    scores = map_source(rows, score, queue="cpu", max_attempts=5)
    return build(scores)
```

`scored_rows` retains the wide `Promise[list[object]]` here only because its
bodies (`list_rows`, `score`) live in the application, not in this excerpt,
so the mapped element type is not visible; the list shape is still explicit.
In the application, replace `object` with `score`'s declared result `R`,
giving `Promise[list[R]]`.

`map_source` takes no `key=`: naming the node means naming the source. Its
`max_attempts` is stamped on every child row, so each child gets its own
ladder.

`gather` joins separate promises, for parents that are distinct nodes rather
than items of one list:

```python no-exec - excerpt: the parents are wired elsewhere in the graph
from taskq.workflows import gather

required = gather([summaries, entities], on_failure="fail_closed")
optional = gather([labels], on_failure="collect")
```

`route` dispatches by element type. The source returns a list of union
members, and each branch declares the exact member type it handles:

```python no-exec - excerpt: the branch bodies are the application's own
from taskq.workflows import RouteArm, route

routed = route(
    docs,  # a step whose body returns list[TextDoc | ImageDoc]
    {
        TextDoc: RouteArm(body=extract_text, queue="cpu"),
        ImageDoc: RouteArm(body=ocr_text, queue="gpu"),
    },
)
```

The branch contract is exact. Declaring a superclass of a union member builds
past the type check and then loses the subclass's fields in the decode.
Declaring an unrelated model promises data the branch cannot accept. Both are
refused at compile.

A route's source must be a node with a body, because the route dispatches that
node's return. A map's derived join has no body, so routing a map's collected
list is refused; insert a pass-through step (`def branch_here(ctx, items):
return items`) and route that node instead.

### Decoding unions

A parameter decoded as a union of models uses pydantic's left-to-right smart
union: the first member whose required fields the payload satisfies wins.
When two members' required fields are identical, every payload decodes as the
first member, and `validate()` refuses the graph. A one-directional subset is
reported as a warning. Distinct members decode cleanly.

Add a discriminator field to each member to remove the ambiguity:

```python no-exec - excerpt: the discriminated union decodes by tag
from typing import Literal

from pydantic import BaseModel


class ImageResult(BaseModel):
    kind: Literal["image"] = "image"
    url: str


class AudioResult(BaseModel):
    kind: Literal["audio"] = "audio"
    url: str
```

### Skipping a node

`skip=predicate` runs when the node dispatches, against the flow state
(`{"input": ..., "results": {...}}`), so a sibling's completed result can
decide it. A skipped node succeeds with a recorded skip result and fans into a
`collect` join as a typed item. A skip writes no step-ledger attempt row.

A `skip=` predicate on the source of `map_source` or `route` is refused: the
skip path finalizes the source without spawning the fork, so the derived join
would never exist and a downstream consumer would wait forever. Return an
empty list from the source body when there is nothing to fan out; the join
then fires immediately with an empty result.

### Exiting early with a typed value

A body returns `Exit(payload)` to succeed its node immediately with a typed
result. Every downstream node that has not run is recorded as skipped with
`{"skipped": true, "exit_from": ...}`, and the run completes. A body
annotated `-> Exit[Report]` that returns a bare value is a checker error.

### Fan-in limits

A join accepts at most 1000 declared parents. Past that, the compile refuses
with `FanInBoundExceededError`, and a runtime-sized map that would exceed it
fails its fork with the same class. Partition a large map instead of raising
the bound.

For a genuinely larger fan-in, `map_source(..., child_driven=True)` (or
`route(..., child_driven=True)`) counts terminal children from the edge ledger
instead of the per-row counter. The counter is a `smallint` on a pre-upgrade
schema, so a map past 32,768 items fails first with `MapIndexExhaustedError`
whichever mode is on.

A collected result is capped at 64 KiB per row. Past that, the row keeps a
prefix, a `__truncated__` count, and a `detail_home` pointer, and readers
rebuild the list from the detail rows. If those rows were pruned, the read
raises `WorkflowResultDetailUnavailableError` on the first attempt.

## Child flows

`ctx.spawn_flow` starts another workflow as a real run: its own root row, its
own nodes, its own run key, visible in the run explorer and operable from the
CLI. The spawning node then waits on the child, and the wait releases its
worker slot like any hold.

```python
import asyncio

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.settings import TaskQSettings
from taskq.workflows import (
    ChildCancelled,
    ChildFailed,
    ChildOk,
    Expired,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)


class Probe(BaseModel):
    topic: str


class SubReport(BaseModel):
    findings: list[str] = []


class Digest(BaseModel):
    verdict: str
    findings: list[str] = []


child_app = WorkflowApp()


@child_app.actor(queue="default", max_attempts=1)
async def sub_investigate(ctx: StepContext) -> SubReport:
    probe = Probe.model_validate(ctx.input)
    return SubReport(findings=[f"looked at {probe.topic}"])


@child_app.workflow("docs_childflow_child")
def docs_childflow_child() -> Promise[SubReport]:
    return build(step(sub_investigate, key="probe"))


parent_app = WorkflowApp()


@parent_app.actor(queue="default", max_attempts=3)
async def investigate(ctx: StepContext, params: Probe) -> Digest:
    # The child is a real run. The derived run key makes a retried body
    # adopt the same child instead of creating a second one.
    handle = await ctx.spawn_flow(
        "docs_childflow_child",
        input=Probe(topic=params.topic),
        result=SubReport,
    )
    outcome = await handle.wait()
    match outcome:
        case ChildOk(result=report):
            return Digest(verdict="ok", findings=report.findings)
        case ChildFailed():
            return Digest(verdict="child-failed")
        case ChildCancelled():
            return Digest(verdict="child-cancelled")
        case Expired():
            return Digest(verdict="expired")


@parent_app.workflow("docs_childflow_parent")
def docs_childflow_parent() -> Promise[Digest]:
    return build(step(investigate, Probe(topic="the-estate"), key="spawn_join"))


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)

    from taskq.workflows import FlowRunner

    child_app.get("docs_childflow_child")  # register the child's definitions
    runner = FlowRunner(parent_app.get("docs_childflow_parent"), pool, schema)
    claim = await runner.create_flow(input=Probe(topic="the-estate"))
    outcome = await runner.drive(claim.flow_id, until="terminal")
    assert outcome == "terminal", outcome
    result = Digest.model_validate(await runner.result(claim.flow_id))
    assert result.verdict == "ok", result
    assert result.findings == ["looked at the-estate"], result
    await pool.close()


asyncio.run(main())
```

The builders return `Promise[SubReport]` and `Promise[Digest]` because the
wired bodies (`sub_investigate`, `investigate`) are `@app.actor` handles,
and each `WorkflowActor` handle preserves its declared return type through
`step` and `build`.

The wait is a closed union, so the checker forces you to handle failure,
cancellation, and expiry.

`ctx.spawn_flow` accepts either the child workflow's registered name or the
decorated child builder itself (`await ctx.spawn_flow(docs_childflow_child,
input=..., result=SubReport)`). Passing the symbol avoids repeating the string
name at the call site, and `result=` remains mandatory in both forms because
the join's typed contract is declared explicitly rather than inferred.

**Lineage both ways.** The parent's node row records the child run ids under
`metadata.child_flows`; the child's root row records `parent_flow_id`,
`parent_node_id`, and `parent_step_key`. Cancelling the parent walks the
child-root lineage and cancels the children, including a child whose
post-commit receipt append lost a race with the cancel or a newer claim (the
child row itself carries the parent pointers). A spawn from an already
cancelled or terminal run is refused with `SpawnRootNotLiveError` before any
child or cursor write. The refusal is deterministic, so an uncaught refusal
spends no retry budget, and child creation locks the parent root against
cancellation: a spawn that commits before the cancel is walked and cancelled
with the rest of the lineage, while one that arrives after refuses, so no live
orphan child survives a cancelled parent.

**Slots and keys.** The default child key derives from the parent run, the
node, and a per-claim slot counter, so a retry adopts the child it already
created. Concurrent spawns take distinct slots and mint distinct children. A
fan-out that must survive resumes should pass `key=`: slot order is the
scheduler's, your key is yours. Numeric-only keys are refused with
`SpawnKeyReservedError`, because that spelling is the default slot's. A stale
claim (an older `claim_epoch`, a missing node row, or a node that is no longer
running) is fenced out on both unkeyed and keyed spawns: it neither advances
the slot cursor nor mints a duplicate child, and the stale execution unwinds as
fenced without touching the live claim. A still-running claim that carries a
cancel mark also refuses the spawn without side effects, and its execution
settles cancelled (keeping the peer cause when the cancel came from a peer's
failure) instead of fencing as stale.

**Depth.** The spawn walks the parent chain, capped at 32 levels by default.
Past the bound the node fails with `SpawnDepthExceededError` without spending
its retry ladder. Raise it with `max_depth=` on the spawn.

**Result contract.** `result=` must be a pydantic model with a buildable JSON
schema. A plain type or bare `BaseModel` is refused with
`SpawnResultModelError` before the child exists. A child result the model
cannot decode raises `ChildResultContractError` at the join, also without
spending the ladder.

**Target contract.** The child's workflow must be registered in the process
doing the spawn (`ChildWorkflowUnknownError`), must have a terminal node
(`ChildWorkflowNoTerminalError`), and when passed as a callable must have been
decorated with `@app.workflow` (`SpawnTargetNotAWorkflowError`). Passing a
decorated symbol compiles and validates the child through its owning app on
first resolution and reuses the compiled graph on subsequent spawns; if that
compile hits a conflicting registration under the same name
(`DuplicateWorkflowError`) or an invalid child graph
(`WorkflowValidationError`), those refusals are also deterministic authoring
failures that spend no retry budget. Both `ChildWorkflowNoTerminalError` and
`SpawnTargetNotAWorkflowError` subclass `ChildWorkflowUnknownError` and are
deterministic authoring failures that spend no retry budget and write no child
flow row, spawn cursor, or receipt; an unregistered string name keeps
`ChildWorkflowUnknownError`'s rolling-deploy retry tolerance. Alert queries
match `error_class` strings, which record the concrete class name, so match
all relevant refusal names.

**Retention.** Do not purge a child's rows while its parent is live: a
dangling pointer raises `ChildFlowLostError` and fails the parent, rather than
silently re-running the child's side effects.

## Loops

`loop()` runs a body repeatedly while it returns `Refine`, and stops on
`Done`. Each iteration is a fresh job, and the carry value is advanced exactly
once per iteration.

```python no-exec - excerpt: the loop body and its declaration
from pydantic import BaseModel

from taskq.workflows import Done, Promise, Refine, StepContext, WorkflowApp, build, loop

app = WorkflowApp()


class Draft(BaseModel):
    text: str = ""
    rounds: int = 0


async def improve(ctx: StepContext, carry: Draft) -> Done[Draft] | Refine[Draft]:
    carry = carry.model_copy(update={"rounds": carry.rounds + 1, "text": carry.text + "."})
    if carry.rounds >= 3:
        return Done(carry)
    return Refine(carry)


@app.workflow("drafting")
def drafting() -> Promise[Draft]:
    return build(
        loop(
            "improve",
            improve,
            initial=Draft(),
            max_iterations=6,
            budget_s=3600.0,
            on_exhausted="fail",
        )
    )


app.get("drafting")
```

The builder declares `Promise[Draft]` because `loop(...)` infers `R` from
the body's `Done[R] | Refine[...]` return annotation. A `Refine`-only,
unresolved, or otherwise unshaped body stays accepted through the permissive
`Promise[Any]` fallback.

| Argument | Meaning |
| --- | --- |
| `initial` | The carry for the first iteration. A model instance also declares the carry type. |
| `carry_type` | The declared carry model, for the type-only form where `initial` is `None`. Every committed carry is revalidated against it. |
| `until` | A predicate (`Callable[[], Awaitable[bool]]`) awaited once per iteration; `True` stops the loop. |
| `max_iterations` | The total spawn bound, independent of time. |
| `budget_s` | A wall-clock bound measured on the database clock. It pauses while the loop holds on a human. |
| `on_exhausted` | Defaults to `"escalate"`, which enqueues the escalation body (`escalates_to=` or the framework default) and runs to a terminal state. `"fail"` fails the run. |
| `gates` | The holds the loop body may wait on, declared at compile time. |

Both walls are named. Hitting the iteration cap lands the loop in
`iteration_cap_exhausted`, and the budget in `budget_exhausted`; either way
the flow terminalises in the same transaction.

An infrastructure failure inside the driver reclaims the iteration without
spending the retry ladder. An exception raised by the body is a body failure
even when it is a `ConnectionError`, because the classifier reads where the
error came from.

`until=` is awaited by the driver on each iteration, including a synchronous
wrapper that returns an awaitable. Any `Exception` raised while calling or
awaiting `until=` is treated as author-code failure rather than machinery, so it
immediately exhausts the loop as `LoopBodyFailure` (writing the same named
state, terminal ledger row, and `on_exhausted` policy, default `"escalate"`),
even when the exception is a `ConnectionError`. An I/O-polling `until=`
predicate must catch transient failures itself and return `False` to keep
polling. Only `asyncio.CancelledError` propagates to cancellation recovery. A
sync predicate returning a non-awaitable value such as `until=lambda: True`
raises `TypeError` at the await and fails the loop the same way.

A loop body may declare one wait per iteration. The answer queue's position is
the iteration counter, so a body that waits on only some iterations would
mis-index later answers, and the wait site refuses that state with
`LoopWaitShapeError`.

## Streaming sources and chains

A streaming source is a body that pages through an upstream feed and calls
`ctx.emit_batch` once per page. Each call commits the page's children, their
edges, and the cursor in one transaction, so a crash between pages re-emits
exactly the lost page.

```python no-exec - excerpt: the emit call refuses pydantic models; pass dicts
async def import_pages(ctx, pages, chain):
    for index, page in enumerate(pages):
        children = [
            chain_start(chain, record, map_index=i, trace_id=record["id"])
            for i, record in enumerate(page)
        ]
        await ctx.emit_batch(children, cursor={"page": index})
```

Two stamps make a record's rows unique: `map_index` (the per-record slot) and
`trace_id` (the record's lineage id, carried by every row of its chain). A
child without both is refused before any row exists.

**Page identity.** A resume that re-emits a committed page, or pages at a
different width, raises a named error instead of corrupting the history.

**Backpressure.** A page wider than the workflow's `max_in_flight` is refused
outright. A page that does not fit right now raises `EmitBackpressure` before
writing anything, and the source parks until capacity frees. Let the signal
escape your body: swallowing it would let the source succeed with its previous
cursor and silently drop the page. The default is 1000; declare
`@app.workflow(..., max_in_flight=N)` to change it.

**The caller's transaction.** By default the page commits on TaskQ's own
connection, separately from any writes your source body makes elsewhere.
Passing an open `asyncpg` connection to both `ctx.cursor(conn=conn)` and
`ctx.emit_batch(..., conn=conn)` puts your application writes, the page's
children, and the cursor in one commit:

```python no-exec - excerpt: the importer owns its pool, tables, and staging helper
from taskq.workflows import StepContext, chain_start


async def import_pages(ctx: StepContext) -> None:
    async with app_pool.acquire() as conn:
        async with conn.transaction():
            seen = await ctx.cursor(conn=conn)
        start = seen.get("page", -1) + 1
        for page in range(start, len(pages)):
            async with conn.transaction():  # one commit per page
                await stage_application_rows(conn, pages[page])
                await ctx.emit_batch(
                    [
                        chain_start(CHAIN, record, map_index=index, trace_id=f"row-{index}")
                        for index, record in enumerate(pages[page])
                    ],
                    cursor={"page": page},
                    conn=conn,
                )
```

Requirements for `conn=`:

- An `asyncpg.Connection` or `PoolConnectionProxy` (unwrap ORM wrappers, for
  example SQLAlchemy's `AsyncConnection.driver_connection`), holding an open,
  read-write, `READ COMMITTED` transaction on the pool's database and cluster.
  Any mismatch raises `EmitTransactionError`.
- One task per connection, and one page per transaction. A long hold blocks
  lease renewal, so it delays sibling emitters and can page
  `TaskQRunningLeaseExpired`. `conn=` is refused under `workflows.run()`; use a
  worker or a `FlowRunner` with a `lock_lease`.
- Keep `pg_catalog` reachable and unshadowed on the session `search_path`.

**The all-emitted barrier.** `chain_barrier(src)` adds a node that resolves
after the source finished emitting and every emitted record's branch
terminalised, and hands a `ChainBarrierSummary` downstream:

```python no-exec - excerpt: the consumer body is the application's own
from taskq.workflows import ChainBarrierSummary, chain_barrier, chain_source


async def commit_import(ctx, summary: ChainBarrierSummary) -> dict[str, object]:
    await write_import_manifest(summary.source_key, summary.emitted_records, summary.cursor)
    return summary.model_dump()


@app.workflow("durable_import", max_in_flight=2)
def durable_import() -> Promise[dict[str, object]]:
    src = chain_source(CHAIN, source_body, key="import", actor="import-runner", queue="import-q")
    return build(step(commit_import, chain_barrier(src), key="commit_import"))
```

The summary carries `source_key`, `emitted_records`, `succeeded_records`,
`failed_records`, `cancelled_records`, and `cursor`. The barrier checks that
emitted equals succeeded plus failed plus cancelled, and fails rather than
reporting inconsistent counts. It is fail-closed only: a failed record fails
the run unless you route it to a fallback step inside the chain.

### The chain router

A chain is a per-record state machine: each step's body returns a typed
outcome, and a `Route` maps outcomes to the next step or `DONE`.

```python no-exec - excerpt: the step bodies are the application's own
import enum

from taskq.workflows import DONE, Chain, Route, Step


class ScreenOutcome(enum.Enum):
    CLEAN = "clean"
    FLAGGED = "flagged"


CHAIN = Chain(
    name="application-enrichment",
    start="screen",
    steps={
        "screen": Step(
            body=screen_app,
            outcomes=ScreenOutcome,
            route=Route({ScreenOutcome.CLEAN: "review", ScreenOutcome.FLAGGED: "review"}),
        ),
        "review": Step(
            body=manual_review,
            outcomes=ReviewOutcome,  # a second enum, declared above
            route=Route({ReviewOutcome.APPROVE: DONE, ReviewOutcome.REJECT: DONE}),
        ),
    },
)
```

A route that is not total over its step's outcome enum is refused at
declaration, naming the missing outcomes. At runtime, an outcome with no
branch fails the step with `RouterNotTotal`; the record's chain dies visibly.

Pick the structure by what has to converge:

- A chain is the per-record stream: one path per record, at most one child per
  step, no joins.
- A DAG (`step`, `gather`, `map_source`) is for results that converge: a
  reducer with two parents, a collected map, a gathered set.
- A typed route is a map whose branches differ per element, with the branches
  fanning back in at the next step.

## Snooze and RetryAfter

A body can raise `taskq.exceptions.Snooze` or `RetryAfter` to defer itself
without counting a failure. Neither enters the retry ladder.

| Signal | Effect on the row |
| --- | --- |
| `Snooze(delay)` | The node reschedules at `clock_timestamp() + delay`, the attempt increment is refunded, and `snooze_count` increments. The ledger re-claims the same attempt. |
| `RetryAfter(delay, consume_budget=False)` | The same as `Snooze`. |
| `RetryAfter(delay, consume_budget=True)` | The attempt increment stands, so the delay counts against `max_attempts`. Past the budget the node fails with `MaxAttemptsExceeded`. |

A zero or negative delay is floored at a small minimum so the row does not
park at the head of the dispatch order. A deferral refused by a cancel that
arrived in flight terminalises the node as `cancelled`.

A `Snooze` raised inside a step's `start_to_close` window wins the race: the
deferral happens. A deadline expiry is a real attempt burn, not a deferral,
so converting its cancellation into a `Snooze` loses. A cancel in flight
outranks the deadline.
