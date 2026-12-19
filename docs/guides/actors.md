# Actor API

An actor is a function registered with the worker. The `@actor` decorator reads
the handler's signature, validates it at import time, and returns an
`ActorRef[P, R]` that carries the payload and result types through to
`enqueue()`, `JobHandle[R]`, and `handle.wait()`.

You need an actor whenever a worker should run a piece of work as a durable job,
with retries, cancellation, rate limits, or a typed result.

## A complete actor in 20 lines

```python
import asyncio

from pydantic import BaseModel

from taskq import actor


class ResizePayload(BaseModel):
    image_id: str
    width: int
    height: int


class ResizeResult(BaseModel):
    url: str


@actor
async def resize_image(payload: ResizePayload) -> ResizeResult:
    return ResizeResult(url=f"https://cdn.example.com/{payload.image_id}")


async def main() -> None:
    # Calling the ref runs the handler in process, without a queue.
    result = await resize_image(ResizePayload(image_id="abc", width=800, height=600))
    print(result.url)


asyncio.run(main())
```

Register the same object with a worker's actor registry to run it as a job, and
pass the ref to `JobsClient.enqueue()` or `TaskQ.enqueue()` to queue it. See
[Jobs and Clients](jobs-clients.md).

## Sections

- [The `@actor` decorator](#the-actor-decorator)
- [Choosing a concurrency control](#choosing-a-concurrency-control)
- [Handler signatures](#handler-signatures)
- [Sync actors](#sync-actors)
- [`ActorRef` and `with_options()`](#actorref-and-with_options)
- [`JobContext`](#jobcontext)
- [Per-item fault isolation](#per-item-fault-isolation-ctxfor_each)
- [Payload and result types](#payload-and-result-types)
- [Singleton actors](#singleton-actors)
- [`unique_for` deduplication](#unique_for-deduplication)
- [`max_pending` backpressure](#max_pending-backpressure)
- [Rate limits and reservations](#rate-limits-and-reservations)
- [Retry policy](#retry-policy)
- [Control-flow exceptions](#control-flow-exceptions)
- [Dependency injection](#dependency-injection)
- [Sub-jobs](#sub-jobs)
- [Progress reporting](#progress-reporting)
- [Testing actors without a database](#testing-actors-without-a-database)
- [Full worked example](#full-worked-example)
- [Actor deregistration](#actor-deregistration)

## The `@actor` decorator

Both the bare and the parameterised forms are supported.

```python no-exec - fragment, payload types are declared by the caller
from taskq import RetryPolicy, actor


# Bare: every option takes its default.
@actor
async def send_email(payload: EmailPayload) -> EmailResult: ...


# Parameterised.
@actor(queue="priority", max_concurrent=10, retry=RetryPolicy(max_attempts=5))
async def process_order(payload: OrderPayload) -> OrderResult: ...
```

### Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | `str \| None` | `fn.__qualname__` | Name stored in `actor_config` and on every job row. Override it when the qualified name would change across refactors. |
| `queue` | `str` | `"default"` | Queue this actor is dispatched on. Must match `[A-Za-z0-9_][A-Za-z0-9_.-]*`; `:` is excluded because it separates segments in the `taskq:global:queue:` concurrency-cap namespace. Can be overridden per enqueue. |
| `retry` | `RetryPolicy \| None` | `RetryPolicy()` | Retry policy. `None` resolves to the default. |
| `result_ttl` | `timedelta \| None` | `None` | How long the result JSONB is kept after success. `None` keeps it indefinitely. Under the default `capacity_owner="operator"` this is a seed value only; see [Who owns capacity](#who-owns-capacity). |
| `singleton` | `bool` | `False` | Allow at most one active job of this actor across the whole fleet. See [Singleton actors](#singleton-actors). |
| `max_concurrent` | `int \| Unset \| None` | omitted | Fleet-wide concurrency cap, best-effort rather than strict. `None` means unbounded and `0` means drain mode. See [Choosing a concurrency control](#choosing-a-concurrency-control). |
| `max_pending` | `int \| Unset \| None` | omitted | Queue-depth cap. See [`max_pending` backpressure](#max_pending-backpressure). |
| `capacity_owner` | `"operator" \| "code"` | `"operator"` | Who wins when the decorator and the stored row disagree. See [Who owns capacity](#who-owns-capacity). |
| `metadata` | `dict[str, object] \| None` | `{}` | Arbitrary metadata stored in `actor_config.metadata`. Must be a plain `dict`; the `"singleton"` key is reserved. |
| `unique_for` | `timedelta \| None` | `None` | Deduplication window. See [`unique_for` deduplication](#unique_for-deduplication). |
| `unique_states` | `tuple[JobStatus, ...]` | `("pending", "scheduled", "running", "succeeded")` | Statuses a `unique_for` window matches. |
| `start_to_close` | `timedelta \| None` | `None` | Per-attempt execution timeout. Precedence: per-enqueue value, then this default, then `TASKQ_DEFAULT_START_TO_CLOSE`. |
| `rate_limits` | `list[str \| KeyedRateLimitRef \| TokenBucket \| SlidingWindow] \| None` | `[]` | Named rate-limit buckets this actor consumes. |
| `reservations` | `list[str \| KeyedReservationRef \| ConcurrencyReservation] \| None` | `[]` | Named concurrency reservations this actor claims. A `KeyedReservationRef` derives per-key buckets from the payload at dispatch. |
| `non_retryable_exceptions` | `tuple[type[BaseException], ...]` | `()` | Exception types that fail the job immediately. |
| `retry_classifier` | `RetryClassifierHook \| None` | `None` | Per-exception override for retry decisions, called as `(exception, attempt)`. Return a `RetryOverride` to refine `kind` or delay for one occurrence, or `None` to fall back to the static policy. See [Retries](retries.md). |
| `on_retry_exhausted` | `OnRetryExhausted \| None` | `None` | Callback run after the retry budget runs out and the job is marked `failed`. |
| `on_retry_exhausted_timeout` | `float` | `3.0` | Seconds allowed for `on_retry_exhausted`. |
| `on_success` | `OnSuccess \| None` | `None` | Callback run after success commits, called as `(job_row, result)`. |
| `on_success_timeout` | `float` | `3.0` | Seconds allowed for `on_success`. |
| `on_cancel` | `OnCancel \| None` | `None` | Callback run when a running job ends `cancelled`, called as `(job_row)`. See [Cancellation](cancellation.md). |
| `on_cancel_timeout` | `float` | `3.0` | Seconds allowed for `on_cancel`. |
| `priority` | `int` | `0` | Default dispatch priority for jobs enqueued without `priority=`. Must fit the `smallint` range. Under `TASKQ_ACTOR_DEFAULTS=stored` a non-NULL stored `default_priority` wins over this value. |
| `tags` | `Sequence[str] \| None` | `None` | Default job tags for this actor, composed into every job it enqueues. See [Tags](#tags). |
| `isolate` | `bool` | `False` | Run a sync actor in a child process pool instead of a thread. See [Process-isolated sync actors](#process-isolated-sync-actors). |

!!! warning "`on_cancel` cannot fire for a job cancelled before it ran"
    The hook runs on the worker that was executing the attempt. A job cancelled
    while still `pending` or `scheduled` never reached a worker, so no hook runs
    for it. That covers the most common operator cancel, the one issued on a job
    sitting in the queue, so cleanup that must happen for every cancellation
    belongs on the caller's side of the enqueue.

    The row tells the two apart. A cancel that reached a running actor stamps
    `error_class = 'CancelledCooperatively'`, or `'CancelledForced'` once the
    escalation had to interrupt it. A cancel that never started stamps
    `'CancelledBeforeStart'`, and an actor taken away after the grace period
    stamps `'CancelAbandoned'`.

### Tags

`@actor(tags=[...])` declares the actor's default job tags:

```python no-exec - fragment, payload types are declared by the caller
@actor(queue="reports", tags=["reports", "tenant:acme"])
async def build_report(payload: ReportPayload) -> ReportResult: ...
```

Tags use the same grammar as per-call job tags: one non-empty string of word
characters with interior hyphens and colons allowed (`tenant:acme`,
`env:us-east:1`), at most 255 characters. A single string is refused rather
than iterated into one-character tags. Declared tags are deduplicated keeping
the first occurrence, and the validated result is stored as the immutable
`ActorRef.tags` tuple that the enqueue paths read as the actor's default.

`with_options(tags=...)` keeps the declaration on `KEEP`, clears it to `()` on
`None`, `()`, or `[]`, and otherwise replaces it after the same validation.
See [Jobs and Clients: Tags](jobs-clients.md#tags) for the per-call tag rules,
and [Actor defaults](jobs-clients.md#actor-defaults-priority-and-tags) for the
`TASKQ_ACTOR_DEFAULTS=literal|stored` rollout and how the declaration composes
with stored `actor_tags`, inherited parent tags, and per-call tags.

### Who owns capacity

`max_concurrent`, `max_pending`, and `result_ttl` are stored in the
`actor_config` table. With the default `capacity_owner="operator"`, the
decorator values are seeds: they are written when the row is first created, and
the stored values win from then on. The operator-owned startup UPSERT omits those
columns from its `DO UPDATE SET` clause.

The consequence is worth knowing before it bites you. On any deployment where
the actor has booted once under `capacity_owner="operator"`, editing
`@actor(max_concurrent=...)` and shipping it changes nothing, and nothing fails
to draw your attention to it. An info-level `actor-config-capacity-override` log
line at startup reports each actor whose literal differs from the stored row.

Inspect and change the stored values:

```bash
taskq actor-config diff          # registered owner, literal, and stored row, per actor
taskq actor-config get send_email
taskq actor-config set send_email --max-concurrent 4
```

`taskq actor-config set` is idempotent and takes effect on the next dispatch
cycle. A first deploy seeds whatever the literal says, so this only matters from
the second change onward.

To make decorator literals authoritative at every boot, set
`capacity_owner="code"`. Startup then converges an explicit `max_concurrent=N`
to `N`, an explicit `max_concurrent=None` to SQL `NULL` (uncapped), and
`result_ttl` unconditionally, and it preserves a cap you omit entirely. Each
converging change logs at warning level as `actor-config-capacity-code-change`.
Omitting a cap is how you hand that one field back to the operator while the
rest of the actor deploys from code.

A stored `NULL` `max_concurrent` means uncapped. It does not mean "fall back to
the literal". See [Workers: ActorConfig sync](workers.md#actorconfig-sync).

## Choosing a concurrency control

TaskQ limits concurrency at several independent scopes. They are not
interchangeable, and only the leased-slot mechanisms are strict.

| You want to | Use | Scope | Strict |
| --- | --- | --- | --- |
| Protect one actor that must not run twice at once (thread-unsafe library, single GPU, non-reentrant native code) | `@actor(reservations=[...])` with a [`ConcurrencyReservation`](rate-limiting.md#concurrencyreservation) | Fleet-wide, per named bucket | Yes, leased slot rows |
| Bound a whole queue across the fleet | `taskq queues set-max-concurrent <queue> --max-concurrent N` | Fleet-wide, per queue | Yes, same slot machinery |
| Damp one actor's share of the fleet without an exact bound | `@actor(max_concurrent=N)` or `taskq actor-config set` | Fleet-wide, per actor | No, best-effort |
| Size a single process | `TASKQ_MAX_CONCURRENCY` | Per worker process | Per process only |

!!! danger "Only a reservation is strict"
    `actor_config.max_concurrent` is a per-round admission damper. Dispatch
    reads the running count once, before it takes `FOR UPDATE SKIP LOCKED` row
    locks, and never rechecks. Concurrent dispatchers each see the same count,
    each admit up to the residual, and lock disjoint rows, so every one of them
    succeeds. The over-dispatch bound is `(num_producers - 1) * max_concurrent`
    per round, and those jobs really do run.

    `identity_key` does not fix this. Its `running_identities` snapshot is read
    in the same statement, before the same row locks, so two dispatchers can
    each see an identity as idle and both admit a job for it.
    `max_concurrent=1` plus an `identity_key` gives you roughly one job per
    identity, which is useful for fairness and useless as a mutex.

    `singleton=True` is a different guarantee, not a stronger one. It is
    enforced at enqueue time by a partial unique index, it is actor-scoped
    rather than identity-scoped, and the producer gets
    `SingletonCollisionError` instead of a queued job. It bounds how many jobs
    exist, not how many run at once.

    If two concurrent executions would corrupt data, none of the above is
    enough. Use a reservation.

### A real mutex: one slot for a thread-unsafe library

```python no-exec - fragment, payload and handler are declared by the caller
from datetime import timedelta

from taskq import actor
from taskq.ratelimit import ConcurrencyReservation


# slots=1 gives a fleet-wide mutex. Acquire is one read-and-write
# statement against a single slot row, so no second dispatcher can slip
# through a read-then-decide window.
@actor(
    reservations=[
        ConcurrencyReservation(
            name="pdf_render",
            slots=1,
            lease=timedelta(minutes=5),  # must exceed the worst-case runtime
        )
    ],
)
async def render_pdf(payload: RenderPayload) -> RenderResult:
    return await do_render(payload)
```

Declaring the reservation inline needs no separate registration: the worker
registers it and pre-allocates its slot rows at bootstrap. Use
[`sync_slots`](rate-limiting.md) when you change `slots` on a running
deployment.

Two details matter:

- **`lease` must exceed the job's worst-case runtime.** The heartbeat renews it
  while the job runs, but a job that outlives its lease without heartbeating has
  its slot swept as leaked, and a second job can take it.
- **`ReservationUnavailable` rises when every slot is held.** The job is retried
  rather than run without a slot, so the cap never degrades into best-effort
  under load.

!!! warning "Do not size a queue for its narrowest actor"
    A queue cap bounds a tier and cannot tell a PDF render from an HTTP call.
    Throttling a queue to `1` to protect one thread-unsafe actor also serializes
    every unrelated actor on that queue. Put the limit on the actor that needs
    it, or move that actor to its own queue.

### What the decorator rejects

The decorator raises at import time, not at runtime, when:

- the payload parameter has no type annotation;
- the return annotation is missing;
- the payload annotation is not a `pydantic.BaseModel` subclass;
- a `JobContext` parameter's payload type does not match the handler's payload type;
- a DI parameter has no annotation;
- `max_concurrent` or `max_pending` is a negative integer;
- `metadata` is not a plain `dict` or `None`;
- `singleton` is not a `bool`.

## Handler signatures

Declare only what the body needs. All four forms are accepted.

```python no-exec - fragment, types and the actor above are already declared
from taskq import actor
from taskq.context import JobContext


# Payload and context.
@actor
async def resize_image(payload: ResizePayload, ctx: JobContext[ResizePayload]) -> ResizeResult:
    ctx.check_cancelled()
    return ResizeResult(url=f"https://cdn.example.com/{payload.image_id}")
```

```python no-exec - fragment, dependency types are declared by the caller
import asyncpg
from taskq import actor


# Payload and DI dependencies.
@actor
async def resize_image(
    payload: ResizePayload,
    *,
    db: asyncpg.Pool,
    http: HttpClient,
) -> ResizeResult:
    row = await db.fetchrow("SELECT * FROM images WHERE id = $1", payload.image_id)
    ...
```

```python no-exec - fragment, dependency types are declared by the caller
from taskq import actor
from taskq.context import JobContext


# Payload, context, and DI dependencies.
@actor(queue="priority")
async def resize_image(
    payload: ResizePayload,
    ctx: JobContext[ResizePayload],
    *,
    db: asyncpg.Pool,
) -> ResizeResult:
    ctx.log.info("starting", attempt=ctx.attempt)
    ...
```

DI parameters may be keyword-only or positional; the worker always passes them
as keyword arguments. Each needs a concrete class annotation that the DI
resolver can map to a provider at dispatch time.

## Sync actors

`@actor` also accepts a plain `def`. Sync actors run through
`asyncio.to_thread()`, so a blocking call never stops the event loop.

```python
from pydantic import BaseModel
from taskq import actor


class PdfPayload(BaseModel):
    html: str
    filename: str


class PdfResult(BaseModel):
    s3_key: str


@actor(queue="media")
def generate_pdf(payload: PdfPayload) -> PdfResult:
    # CPU-bound PDF generation: runs in a thread, not the event loop.
    return PdfResult(s3_key=f"pdfs/{payload.filename}")
```

### Cancelling a sync actor

A running thread cannot be interrupted. `task.cancel()` cancels the await, not
the thread, and CPython offers no API to interrupt one. A sync actor must
cooperate by polling `ctx.should_abort()`.

```python no-exec - fragment, types and the actor above are already declared
import asyncio


@actor
def long_loop(payload: BigPayload, ctx: JobContext[BigPayload]) -> None:
    for item in payload.items:
        if ctx.should_abort():
            raise asyncio.CancelledError  # cooperative exit; job marked cancelled
        process(item)
```

The three cancel phases behave like this for a sync actor:

1. **Cooperative.** `ctx.should_abort()` starts returning `True`. The body must
   raise to cancel it. Returning normally marks the job `succeeded`, because the
   attempt's outcome is whatever the actor returned.
2. **Forced.** The cancel controller writes `cancel_phase=2` but cannot
   interrupt the thread. The actor runs on until it polls or hits
   `start_to_close`.
3. **Abandoned.** If the actor never polls, the job is abandoned after
   `cancel_grace + cleanup_grace`.

### Sync actors and shutdown

SIGTERM and SIGINT start the worker's graceful shutdown (see
[Workers: Graceful shutdown](workers.md#graceful-shutdown)). For a sync actor:

- **Cancelling** sets the cancel event, so `should_abort()` starts returning `True`.
- **Forcing** cancels the asyncio task. The await unwinds; the thread keeps running to its own end.
- **Releasing** does not assume the actor unwound. The thread is exit-tracked, and the row's release is held back until the thread has provably exited or the exit budget is spent. The row stays `scheduled` behind the remaining `termination_grace_period` plus the watchdog tail, capped by `lock_lease`.
- **The exit is enforced.** The shutdown watchdog stays active until every tracked actor handle is reaped. Either the thread finishes, or the deadline trips and `os._exit` ends the process with the thread inside it.

What the body should do:

- Poll `should_abort()` at least every few seconds, and raise when it turns
  `True`, so the body lands well inside `cancellation_grace_period` (30 s by
  default).
- Prefer `async def` for work that must be cancellable. An async actor unwinds
  with the await, and the row is released `pending` immediately.

What the body must not do:

- Block forever on a call that never returns; no poll opportunity means the
  grace period cannot reach you.
- Install its own signal handlers or fight the shutdown order.
- Spawn threads or subprocesses and expect shutdown to reap them. Only TaskQ's
  own executor thread is tracked.

A wedged sync thread can outlive the heartbeat-loss join. Its row then falls to
the lock-lease expiry backstop; see [Workers: Heartbeat and liveness](workers.md#heartbeat-and-liveness).

### DI thread safety

DI resolution happens on the event loop before the sync function is handed to the
thread, and the resolved values are passed through.

| Scope | Safe in a sync actor | Notes |
| --- | --- | --- |
| `PROCESS` | Depends on the object | Shared between the loop and the thread |
| `LOOP` | No | `asyncpg.Connection` and `redis.asyncio.Redis` are not thread-safe |
| `TRANSIENT` | Safe if the object is thread-safe | Fresh per call |

The worker logs a warning when a sync actor declares a `LOOP`-scoped dependency.
For thread-safe database access, register a sync driver through a
`Scope.PROCESS` generator factory that closes it at shutdown, or open a fresh
connection at `Scope.TRANSIENT`.

Rate-limit acquire and release run on the event loop around
`asyncio.to_thread()`, so no change is needed there. Sub-job enqueues from a sync
actor use the autonomous commit path, which acquires a fresh pool connection,
because the transactional connection is not reachable from a thread.

### Process-isolated sync actors

A CPU-bound pure-Python loop, or a C extension that holds the GIL, can still
starve the parent worker's event loop under `asyncio.to_thread()`, and Python
threads cannot be forcibly interrupted when `start_to_close` expires. Set
`isolate=True` to run the sync actor in a pre-warmed `spawn` child process pool.

```python no-exec - fragment illustrating a module-level isolated actor declaration
from pydantic import BaseModel
from taskq import actor


class RenderInput(BaseModel):
    document_id: str
    dpi: int = 300


class RenderOutput(BaseModel):
    byte_count: int


@actor(isolate=True, queue="cpu")
def render_document(payload: RenderInput) -> RenderOutput:
    # Runs in a dedicated child process; never holds the parent worker's GIL.
    return RenderOutput(byte_count=payload.dpi * 1024)
```

Constraints, enforced at decoration time and at worker boot:

- **Sync and payload-only.** `isolate=True` rejects `async def` handlers,
  `JobContext` parameters, and DI parameters with `ValueError`. A non-`bool`
  `isolate` raises `TypeError`.
- **Importable target.** Lambdas, closures, and functions defined in
  `__main__` are rejected. Worker boot imports and verifies every isolated
  actor's `ActorRef` and declaration fingerprint before it opens the pool.
- **POSIX only.** Isolation uses `asyncio.create_subprocess_exec` with `spawn`
  (never `fork`), process groups, and length-prefixed `meteorjson` framing with
  no `pickle`. Other platforms refuse to boot rather than silently fall back to
  threads.
- **Zero cost when unused.** A worker whose registry has no isolated actors
  spawns no child processes.
- **Hard timeouts and cancel.** When `start_to_close` expires or shutdown forces
  a cancel, only the offending slot's process group gets `SIGTERM`, then
  `SIGKILL` after `TASKQ_ISOLATE_KILL_GRACE`, then `waitpid()`. Sibling slots
  keep serving. Process-group termination contains leftover child processes; it
  is not a security sandbox.
- **Crash recovery.** A mid-flight crash reaps the slot, logs
  `isolated-worker-crashed` with a scrubbed `stderr` tail, respawns
  asynchronously, and raises `IsolatedProcessCrashedError`, which bypasses
  custom `retry_classifier` hooks and follows the static `RetryPolicy`.
- **Request size limit.** Encoded parent-to-child frames are capped at 64 MiB.
  An oversized request fails terminally with `IsolatedPayloadTooLargeError`
  without crashing or respawning a slot.
- **Saturation vs unavailability.** When every healthy slot stays busy past
  `TASKQ_ISOLATE_STARTUP_TIMEOUT`, the unstarted job goes back to the queue with
  `released_reason="isolate-pool-saturated"`. A closed or unspawnable pool
  reports `"isolate-pool-unavailable"` instead. Both refund the claim's attempt
  increment without raising `snooze_count` or `rate_limit_blocked_count`.
- **Memory sizing.** Each slot pre-warms a separate interpreter that imports
  every isolated actor module, per worker process, whether or not the worker
  subscribes to those queues (stored queue assignments can change after boot).
  Size `TASKQ_ISOLATE_POOL_SIZE` against your container memory limit, and see
  [Workgroups](workgroups.md) when several worker replicas share a host.
- **Testing.** `InMemoryBackend.run_until_drained()` does not spawn child
  processes and does not auto-invoke isolated handlers. Register an explicit
  stub to run the handler inline. Stubbed runs do not exercise child IPC,
  `IsolatedProcessCrashedError`, or child-side retry classification.

## `ActorRef` and `with_options()`

`ActorRef[P, R]` is what `@actor` returns. It does not enqueue anything; pass it
to `JobsClient.enqueue()` or `TaskQ.enqueue()`. Calling it directly runs the
handler in process, which suits tests and simulators.

| Property | Type | Description |
| --- | --- | --- |
| `name` | `str` | Actor name, from `name=` or `fn.__qualname__` |
| `queue` | `str` | Default queue |
| `tags` | `tuple[str, ...]` | Validated, deduplicated default job tags |
| `payload_type` | `type[P]` | Payload model, used to validate raw payloads at dispatch |
| `result_adapter` | `TypeAdapter[R]` | Serialises the result to JSONB and deserialises it in `wait()` and `poll_result()` |
| `retry` | `RetryPolicy` | The retry policy |
| `result_ttl` | `timedelta \| None` | Result retention window |
| `singleton` | `bool` | Whether singleton enforcement is active |
| `max_concurrent` | `int \| None` | Normalised fleet-wide cap, `None` when omitted or explicitly `None` |
| `declared_max_concurrent` | `int \| Unset \| None` | As declared: `UNSET` when omitted, `None` when explicitly cleared, or the integer |
| `max_pending` | `int \| None` | Normalised queue-depth cap |
| `declared_max_pending` | `int \| Unset \| None` | As declared, same three cases |
| `capacity_owner` | `"operator" \| "code"` | Ownership policy for stored capacity columns |
| `metadata` | `dict[str, object]` | Actor metadata |
| `unique_for` | `timedelta \| None` | Deduplication window |
| `unique_states` | `tuple[JobStatus, ...]` | Statuses counted by the window |
| `rate_limits` | `list[...] \| None` | Rate-limit names, keyed refs, or bucket objects |
| `reservations` | `list[...] \| None` | Reservation names, keyed refs, or objects |
| `wants_ctx` | `bool` | Whether the handler declares a `JobContext` |
| `is_sync` | `bool` | `True` for a plain `def` handler |
| `isolate` | `bool` | `True` when the sync handler runs in the isolated process pool |
| `dependencies` | `dict[str, type[object]]` | DI parameter names mapped to their annotations |
| `fn` | `Callable[..., object]` | The underlying handler |

`with_options(...)` returns a new `ActorRef[P, R]` with operational options
overridden. It reuses the handler-derived identity, so a variant costs one object
construction rather than a re-decoration. The clone is not registered anywhere;
pass it to `enqueue()` directly.

```python
from pydantic import BaseModel

from taskq import RetryPolicy, actor


class ReportPayload(BaseModel):
    account_id: str


class ReportResult(BaseModel):
    url: str


@actor(queue="default", max_concurrent=4, max_pending=100)
async def build_report(payload: ReportPayload) -> ReportResult:
    return ReportResult(url=f"https://reports.example.com/{payload.account_id}")


# A code-owned dispatch variant: replace build_report with this in the registry.
draining = build_report.with_options(max_concurrent=0, capacity_owner="code")

# A test variant with its own queue and a cheaper retry curve.
test_variant = build_report.with_options(
    queue="reports-test", retry=RetryPolicy(max_attempts=1), metadata={"purpose": "test"}
)

assert draining is not build_report
assert build_report.max_concurrent == 4
assert draining.max_concurrent == 0
assert test_variant.queue == "reports-test"
assert test_variant.fn is build_report.fn
```

Omitted options keep the parent's value. Passing `None` clears a nullable
option: `retry` resets to a fresh `RetryPolicy()`, `name` re-derives
`fn.__qualname__`, `metadata` becomes `{}`, `rate_limits` and `reservations`
become `[]`, and the TTLs, hooks, `retry_classifier`, `unique_for`, and
`start_to_close` are cleared. `tags` keeps the parent's declaration on `KEEP`,
clears to `()` on `None`, `()`, or `[]`, and otherwise replaces it after
validation. `max_concurrent` and `max_pending` are tri-state: omit to preserve
the parent's declaration, pass `UNSET` (from `taskq.actor_config`) to declare it
omitted, or pass `None` to record an explicit clear to SQL `NULL`.

To change dispatch-side options such as `max_concurrent`, `rate_limits`,
`reservations`, or lifecycle hooks, put the same-name clone in the worker's
`actor_registry` in place of the parent. Registry keys must equal each ref's
`name`, so a clone cannot sit beside its parent under a second key. A clone that
overrides `name` is a distinct actor: register it under the new name, or its jobs
enqueue and nothing dispatches them.

Container copies are shallow. A clone gets its own `metadata`, `dependencies`,
`rate_limits`, and `reservations` containers, but nested metadata values and list
elements are shared; use `copy.deepcopy` at the call site when a variant must own
those too.

An isolated actor is resolved in the child process by module and qualname and
checked against its declaration fingerprint at boot, so `with_options` refuses to
change `name`, `retry_classifier`, or `non_retryable_exceptions` and raises
`ValueError`. Every other option stays overridable.

### Direct invocation (`__call__`)

```python no-exec - fragment, names bound by an earlier fence
# Handler with no ctx:
result = await resize_image(ResizePayload(image_id="abc", width=800, height=600))

# Handler with ctx: supply a real or stub JobContext.
result = await resize_image(payload, ctx, db=db_stub)
```

Passing `ctx` to a handler that does not declare it raises `TypeError`, and so
does omitting it for one that does. Missing DI dependencies surface as
`TypeError` from Python's argument binding.

## `JobContext`

`JobContext[P]` is a frozen dataclass built per attempt. A handler receives it as
the second positional parameter when it declares `ctx: JobContext[YourPayload]`.

| Field | Type | Description |
| --- | --- | --- |
| `job_id` | `UUID` | The job's identifier |
| `actor` | `str` | Actor name |
| `queue` | `str` | Queue the job is running on |
| `attempt` | `int` | Current attempt, 1-indexed |
| `worker_id` | `UUID` | The worker running this attempt |
| `payload` | `P` | Fully validated payload instance |
| `parent_id` | `UUID \| None` | Immediate parent job, when one was recorded |
| `root_job_id` | `UUID \| None` | Root ancestor of the fan-out tree, when one was recorded |
| `snooze_count` | `int` | Completed non-consuming deferrals at dispatch. Use it, not `attempt`, to count snooze cycles. |
| `jobs` | `SubJobEnqueuer` | Enqueue sub-jobs from the body |
| `log` | `structlog.BoundLogger` | Logger pre-bound with `job_id`, `actor`, and `attempt` |
| `span` | `Span \| None` | Active OTel span, or `None` when tracing is off |
| `cancel_event` | `asyncio.Event` | Set when the job enters cooperative cancellation |
| `progress(...)` | async method | Report progress; see [Progress reporting](#progress-reporting) |
| `cancellation_requested` | `bool` property | `True` when `cancel_event` is set |
| `check_cancelled()` | method | Raises `asyncio.CancelledError` when a cancel is pending |
| `for_each(items, fn, ...)` | async method | Per-item fault isolation; see below |
| `should_abort()` | method | Thread-safe cancel check for sync actors |

Poll `cancellation_requested` or call `check_cancelled()` in long loops:

```python no-exec - fragment, names bound by an earlier fence
@actor
async def long_job(payload: LongPayload, ctx: JobContext[LongPayload]) -> None:
    for item in payload.items:
        ctx.check_cancelled()
        await process(item)
```

`await ctx.cancel_event.wait()` is the alternative when the body can block on
the event itself.

## Per-item fault isolation: `ctx.for_each()`

A fan-out actor that processes many items should not fail the whole run because
one item is unreadable. `for_each` awaits the callback for each item
sequentially, records each ordinary exception instead of raising it, and keeps
going.

```python no-exec - fragment, payload and handler are declared by the caller
from taskq.context import ItemOutcomes


@actor
async def index_page(payload: PagePayload, ctx: JobContext[PagePayload]) -> IndexResult:
    async def index_one(item_id: str) -> None:
        document = await fetch(item_id)  # may raise: this item is unreadable
        await index(document)

    outcomes: ItemOutcomes[str] = await ctx.for_each(payload.item_ids, index_one)
    for item_id, error in outcomes.failed:
        ctx.log.warning("index-item-failed", item_id=item_id, error=str(error))
    return IndexResult(indexed=outcomes.succeeded, failed=outcomes.failed_count)
```

`ItemOutcomes` carries `total`, `succeeded`, and `failed`, where `failed` holds
each failed item beside its exception in item order. `failed_count` is
`len(failed)`, and a returned tally always satisfies
`total == succeeded + failed_count`. `for_each` logs nothing, so redaction and
alerting stay in your code.

| Argument | Default | Effect |
| --- | --- | --- |
| `on_error` | `"collect"` | `"raise"` stops at the first ordinary failure and re-raises it, so `max_failures` can never fire |
| `max_failures` | `None` | Re-raise once failures exceed this bound. `0` fails on the first. Counts ordinary item exceptions only. |
| `abort_on` | `()` | An exception class or tuple of classes that aborts the pass immediately, without recording the item or starting later ones. Use it for run-level faults such as auth errors or upstream outages. |

Control-flow signals always propagate regardless of `on_error` or `abort_on`:
`asyncio.CancelledError` (checked before each item), `Snooze`, `RetryAfter`, and
`ReservationUnavailable`. The pass raises instead of returning, so outcomes
collected before the signal are discarded and a retry restarts the body from the
beginning. `BatchAbortedError` is a batch outcome, not a signal, so it is
collected like any other item failure unless you list it in `abort_on`.

The callback must be async. `for_each` never moves synchronous work to a thread:
a callable returning something unawaitable raises `TypeError` naming the call.
That callable runs once for the first item, side effects included, before the
error.

## Payload and result types

Both `P` and `R` must be `pydantic.BaseModel` subclasses. `R` may be `None` for
fire-and-forget actors.

```python no-exec - fragment, payload types are declared by the caller
from pydantic import BaseModel


class OrderPayload(BaseModel):
    order_id: str
    items: list[str]
    total_cents: int


class OrderResult(BaseModel):
    confirmation_number: str
    estimated_delivery: str


@actor
async def process_order(payload: OrderPayload) -> OrderResult: ...


# Fire-and-forget: R = None.
@actor
async def audit_log(payload: AuditPayload) -> None: ...
```

Plain `dict`, `dataclass`, and `TypedDict` are not accepted as payload or result
types. Pydantic v2 models are required for the JSONB round trip.

## Singleton actors

`singleton=True` allows at most one active job of this actor across all queues
and workers.

```python no-exec - fragment, payload type is declared by the caller
@actor(singleton=True)
async def daily_report(payload: ReportPayload) -> None: ...
```

- "Active" means `status IN ('pending', 'scheduled', 'running')`. A snoozed
  singleton in `scheduled` blocks new enqueues until it terminates.
- Enforcement is actor-scoped, not identity-scoped. Different `identity_key`
  values for the same singleton actor are still blocked.
- For one active job per entity, use `max_concurrent=1` with an `identity_key`,
  and remember that it is best-effort. For a strict per-entity bound, use a
  `KeyedReservationRef`, which gives one strict slot bucket per key.
- The library sets `metadata["singleton"] = True` on every enqueue and
  overwrites anything you put there.
- A collision raises `SingletonCollisionError`.

!!! warning "A singleton cannot enqueue its own successor"
    The running tick is an active job of the actor, so a tick body that enqueues
    the next tick of the same singleton actor collides with itself and raises
    `SingletonCollisionError`. This is the semantics working, not a race you can
    time around. Two patterns work for a periodic singleton:

    - **Let cron be the scheduler.** Declare a cron schedule for the actor
      instead of self-enqueueing; cron suppresses an overrunning tick rather
      than failing. See [Cron: singleton interaction](cron.md#singleton-and-max_pending-interaction).
    - **Use a separate continuator actor.** The tick enqueues the next round on a
      different, non-singleton actor, guarded at the application level with
      `max_concurrent=1` plus an identity key, or with a reservation.

```python no-exec - fragment, names bound by an earlier fence
from taskq.exceptions import SingletonCollisionError

try:
    handle = await client.enqueue(daily_report, ReportPayload(date="2025-01-01"))
except SingletonCollisionError as exc:
    print(f"blocked by job {exc.blocking_job_id}, retry_after={exc.retry_after}")
```

`blocking_job_id` is the UUID of the existing job found by the pre-flight query,
or `None` on the race path where the unique constraint caught it. `retry_after`
comes from the blocking job's `schedule_to_close` when that is available, and is
`None` otherwise.

## `unique_for` deduplication

`unique_for` deduplicates enqueues for the same `(actor, identity_key)` inside a
sliding window.

```python no-exec - fragment, payload type is declared by the caller
from datetime import timedelta


@actor(
    unique_for=timedelta(minutes=15),
    unique_states=("pending", "scheduled", "running"),
)
async def sync_account(payload: SyncPayload) -> None: ...
```

Semantics:

- **`unique_for` only takes effect when you also pass `identity_key` at enqueue
  time.** Without it, the window is a silent no-op: the library logs a warn-once
  `actor_config_unique_for_ignored` event and creates a fresh job every time.
  Configuring `unique_for` on the actor and forgetting `identity_key` at the call
  site is the most common mistake with this feature.
- **Deduplication is single-flight.** A transaction-scoped advisory lock
  serializes the check-then-insert per `(actor, identity_key)`, so concurrent
  enqueues dedupe against the winner's row instead of both inserting. The
  dispatch `running_identities` filter remains as a backstop for cross-window
  races.
- **A match returns the existing job.** `JobHandle.was_existing` is `True` and
  the handle wraps the existing row.
- **`unique_states` decides which statuses count.** The default is
  `("pending", "scheduled", "running", "succeeded")`. Including `succeeded` is
  what makes the window mean "at most one job for this identity in this period":
  without it the identity frees up the moment the first job completes, so a
  re-delivered webhook inside an open window would run the work twice. Failure
  states are excluded because they mean the work did not happen. To block only
  concurrent execution, pass
  `unique_states=("pending", "scheduled", "running")`.
- **A dedup onto a finished job is reported.** The enqueue logs a warning-level
  `enqueue_deduplicated` line naming the matched status, and
  `JobHandle.deduplicated_onto_terminal` is `True`.

```python no-exec - fragment, names bound by an earlier fence
handle = await client.enqueue(
    sync_account,
    SyncPayload(account_id="acct_123"),
    identity_key="acct_123",  # required; unique_for is a no-op without it
)
if handle.was_existing:
    print("deduplicated, returning the existing job handle")
```

!!! warning "`unique_for` does not apply to bulk batch enqueue"
    `unique_for` is a single-enqueue contract. It applies to
    `JobsClient.enqueue()` and `TaskQ.enqueue()`, and to
    `SubJobEnqueuer.enqueue()`, which also accepts a per-call override.

    Inside an actor body it also applies to one batch arm only: a plain
    `SubJobEnqueuer.enqueue_batch()` call with no connection to write on
    falls back to writing each item on its own, and that fallback evaluates
    `unique_for` per item, so two items sharing an `(actor, identity_key)`
    inside the window collapse onto the first stored job.

    Every other batch arm uses bulk writes and skips the preflight:
    `enqueue_batch()`, `enqueue_batch_fast()`, and
    `enqueue_batch_streaming()` on the client, plus a
    `SubJobEnqueuer.enqueue_batch()` call that has a connection to write on
    (the worker's transaction, or a `connection=` handed in; plain or managed
    with `failure_policy` / `finalizer`). Those paths write every item, so two
    items with the same `(actor, identity_key)` both insert; the dispatch
    identity filter still ensures only one runs at a time. Use per-item
    `idempotency_key`s to deduplicate on the paths that resolve collisions;
    `enqueue_batch_fast()` instead rejects a duplicate key and rolls back its
    batch. Batch items from an actor with `unique_for` are also counted in full
    toward `max_pending`. See [Batches](jobs/batches.md).

The `identity_key` is passed per enqueue; there is no per-call `unique_for`
override on `JobsClient.enqueue()`, which always uses the actor-declared window.

## `max_pending` backpressure

`max_pending` caps how many `pending` plus `scheduled` jobs may exist before
`enqueue()` refuses.

```python no-exec - fragment, payload type is declared by the caller
@actor(max_pending=1000)
async def ingest_event(payload: EventPayload) -> None: ...
```

- `None`, the default, means unbounded.
- `0` rejects every enqueue.
- A negative value raises `ValueError` at decoration time.
- At the limit, `MaxPendingExceededError` is raised synchronously and the caller
  decides whether to retry, back off, or drop.

```python no-exec - fragment, names bound by an earlier fence
from taskq.exceptions import MaxPendingExceededError

try:
    handle = await client.enqueue(ingest_event, EventPayload(data=raw))
except MaxPendingExceededError as exc:
    print(f"queue full: {exc.current_count}/{exc.max_pending} pending for {exc.actor}")
```

**Evaluation order at enqueue:** `unique_for` dedup, then the singleton
pre-flight, then the `max_pending` count check, then the `idempotency_key`
upsert, then the job INSERT. A `unique_for` hit skips everything after it. A
singleton collision fires before `max_pending`.

**Operator-owned limit.** The enforced value is the effective `max_pending`: a
non-NULL stored `actor_config.max_pending` wins over the literal, and a cleared
or absent stored value falls back to the literal. Enqueue-side processes read
the stored value through a cache with a 5 s TTL, so an operator change takes
effect fleet-wide within seconds with no redeploy and no restart. Run
`taskq actor-config diff --actors myapp.actors:registry` to see the literal, the
stored value, and which one is enforced. See
[Who owns capacity](#who-owns-capacity).

**Per-call argument.** `SubJobEnqueuer.enqueue(..., max_pending=N)` is resolved
against the effective limit rather than replacing it: against a stored cap the
tighter of the two wins, so actor code can never widen an operator's fleet cap.
With nothing stored, the per-call value wins outright in both directions.

## Rate limits and reservations

Declare named buckets and slots on the actor:

```python no-exec - fragment, payload types are declared by the caller
@actor(
    rate_limits=["openai", "vendor_x"],
    reservations=["gpu_pool"],
)
async def run_inference(payload: InferencePayload) -> InferenceResult: ...
```

`rate_limits` and `reservations` name buckets and slot pools defined in the
rate-limiting configuration. See [Rate Limiting](rate-limiting.md) for the
configuration syntax, `KeyedRateLimitRef`, and `KeyedReservationRef`.

## Retry policy

```python no-exec - fragment, payload types are declared by the caller
from datetime import timedelta
from taskq import actor
from taskq.retry import RetryPolicy


@actor(
    retry=RetryPolicy(
        kind="transient",  # "transient" | "indefinite" | "non_retryable"
        max_attempts=5,  # ignored for kind="indefinite"
        backoff="exponential",  # "exponential" | "linear" | "fixed"
        base=timedelta(seconds=10),
        cap=timedelta(hours=2),
        jitter=0.2,
        time_budget=None,  # only used for kind="indefinite"
    )
)
async def flaky_call(payload: CallPayload) -> CallResult: ...
```

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `kind` | `"transient" \| "indefinite" \| "non_retryable"` | `"transient"` | Retry tier. `"transient"` retries up to `max_attempts`, `"indefinite"` retries until `time_budget` or `schedule_to_close`, `"non_retryable"` never retries. |
| `max_attempts` | `int` | `3` | Maximum attempts, at least 1. Used only for `kind="transient"`. |
| `time_budget` | `timedelta \| None` | `None` | Total wall-clock budget. Used only for `kind="indefinite"`. |
| `backoff` | `"exponential" \| "linear" \| "fixed"` | `"exponential"` | Backoff curve |
| `base` | `timedelta` | 5 s | Base delay. Must be greater than zero. |
| `cap` | `timedelta` | 1 h | Maximum per-attempt delay. Must be at least `base`. |
| `jitter` | `float` | `0.2` | Multiplicative jitter in `[0.0, 1.0]`, applied symmetrically as `delay * uniform(1-jitter, 1+jitter)` |

For the decision logic and the backoff formula, see
[Retries](retries.md) and [Workers](workers.md).

## Control-flow exceptions

These are signals, not errors. Raise them from a body to drive state transitions.

### `Snooze`

Reschedules the job at `now + delay` without spending retry budget. The job
re-enters `scheduled`.

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta
from taskq.exceptions import Snooze


@actor
async def poll_external_api(payload: PollPayload, ctx: JobContext[PollPayload]) -> None:
    result = await check_status(payload.task_id)
    if result.status == "pending":
        raise Snooze(timedelta(minutes=2))
    # ... handle completion
```

`Snooze(delay)` raises `ValueError` for a negative delay. A snoozed singleton
stays in `scheduled` and keeps blocking new enqueues until it finishes, fails, or
is cancelled.

### `RetryAfter`

Schedules a retry at a specific delay and consumes retry budget by default.

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta
from taskq.exceptions import RetryAfter


@actor
async def call_rate_limited_api(payload: ApiPayload) -> ApiResult:
    response = await api_client.call(payload.endpoint)
    if response.status == 429:
        retry_in = timedelta(seconds=int(response.headers.get("Retry-After", 60)))
        raise RetryAfter(retry_in)
    return ApiResult(data=response.json())
```

`RetryAfter(delay, consume_budget=False)` reschedules without counting the
attempt against `max_attempts`. A negative delay raises `ValueError`.

## Dependency injection

Declare DI dependencies as parameters with type annotations. The worker resolves
them from a `ProviderRegistry` at dispatch time.

### Registering providers

```python no-exec - fragment, dependency types are declared by the caller
from taskq.di import ProviderRegistry, Scope

registry = ProviderRegistry()

# A pre-built value, living for the worker process.
registry.register_value(Database, Scope.PROCESS, db_instance)


# An async factory, called once per scope lifetime. Use an async generator
# to run teardown code.
async def create_http_client():
    client = HttpClient()
    try:
        yield client
    finally:
        await client.aclose()


registry.register_factory(HttpClient, Scope.LOOP, create_http_client)

# A class the DI engine instantiates, detecting aclose() or close().
registry.register_class(MyService, Scope.LOOP)

# Pass the registry to the worker. Do not call validate() yourself.
```

Pass it as `worker_main(di_registry=registry)`. The worker seals the registry
once it validates, and later registrations raise `RuntimeError`.

| Scope | Lifetime | Typical use |
| --- | --- | --- |
| `Scope.PROCESS` | Worker process | Config, shared read-only singletons |
| `Scope.LOOP` | Event loop | asyncpg pools, HTTP clients, Redis clients |
| `Scope.TRANSIENT` | One actor call | Per-request helpers, one-shot contexts |

A provider may depend only on providers of the same or a wider scope. A
violation raises `ScopeViolation` at `validate()` time.

### Declaring dependencies in an actor

```python no-exec - fragment, dependency types are declared by the caller
@actor
async def send_email(
    payload: SendEmailPayload,
    *,
    db: Database,
    http: HttpClient,
) -> None:
    record = await db.get(payload.recipient_id)
    await http.post("/send", json={"to": record.email})
```

`payload` and `ctx` come from the consumer and must not be registered as
providers. Every other annotated parameter is resolved from the registry, and a
missing provider raises `MissingProvider` at `validate()` time rather than at
runtime.

See [Dependency Injection](dependency-injection.md).

## Sub-jobs

Enqueue child jobs from inside a body through `ctx.jobs`, a `SubJobEnqueuer`.

```python no-exec - fragment, payload types are declared by the caller
@actor
async def process_batch(payload: BatchPayload, ctx: JobContext[BatchPayload]) -> None:
    for item_id in payload.item_ids:
        await ctx.jobs.enqueue(
            process_item,
            ItemPayload(item_id=item_id),
            priority=1,
        )
```

`ctx.jobs` also exposes `enqueue_batch()` with the same signature as
`JobsClient.enqueue_batch()`. See
[Jobs and Clients: SubJobEnqueuer](jobs-clients.md#subjobenqueuer).

### Transaction semantics

Sub-job enqueues join the parent's transaction when the worker has a LOOP-scope
`asyncpg.Connection` registered in DI. On a `TASKQ_MAX_CONCURRENCY=1` worker
that transaction runs on the registered connection. At higher concurrency the
worker opens a per-slot transaction pool, and each job transacts on its own slot
connection, which the actor also receives by injection, so the actor's own writes
join the same transaction. Either way:

- **Parent succeeds:** the transaction commits and the sub-jobs become visible.
- **Parent raises an ordinary exception:** the transaction rolls back and the
  sub-jobs vanish with it.
- **Parent raises `Snooze` or `RetryAfter`:** the savepoint rolls back and the
  consumer replays every transactional sub-enqueue outside it, in call order, so
  children enqueued before the deferral still run. Because those children
  persist, a re-dispatched attempt must not blindly repeat the same fan-out:
  give per-item `idempotency_key`s to scalar and plain-batch children, and do not
  re-issue a managed `ctx.jobs.enqueue_batch(..., failure_policy=...,
  finalizer=...)` call after a deferral. An existing deterministic `batch_id`
  raises `BatchIdExistsError`, and an auto-generated id creates a second batch
  and re-runs its finalizer.

**Tag inheritance.** Sub-jobs inherit the parent's tags unless you pass
`inherit_tags=False`, so they stay findable by `JobFilter(tags=...)` and
cancellable by `cancel_where`. Explicit `tags=[...]` merge with the inherited
ones. See [Jobs and Clients: Tags](jobs-clients.md#tags).

**Autonomous fallback.** With no LOOP-scope `asyncpg.Connection` registered,
`ctx.jobs.enqueue()` and `ctx.jobs.enqueue_batch()` fall back to the worker pool
and commit sub-jobs independently of the parent transaction, so sub-jobs persist
even if the parent later raises. The worker logs `sub_enqueue_autonomous_fallback`
once at startup and again whenever autonomous sub-enqueues cross a 100-job
boundary. Registering an
`asyncpg.Pool` at `Scope.LOOP` does not enable the transactional path; the path
keys on `Connection`. Set `TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES=true` when
autonomous sub-enqueues are intentional: the startup warning is replaced by one
`sub_enqueue_autonomous_enabled` INFO event and the per-100 warning is
suppressed. This changes warnings only: commit atomicity is unchanged, and a
worker with a registered LOOP-scope `Connection` (including
`loop_scope_conn_dsn_mismatch` and per-slot transactional consume) is unaffected.

**Handle limitations.** Handles returned by `ctx.jobs.enqueue()` and
`ctx.jobs.enqueue_batch()` have no client bound to them. Calling `.status()`,
`.refresh()`, `.attempts()`, or `.cancel()` raises `RuntimeError`. `.wait()` and
`.poll_result()` work. To re-read a sub-job from application code, take its
`job_id` to a full client:

```python no-exec - fragment, names bound by an earlier fence
sub_handle = await ctx.jobs.enqueue(process_item, ItemPayload(item_id=item_id))
job_id = sub_handle.job_id  # always available

# Later, from application code with a full client:
result_handle = await client.get(job_id, result_adapter=process_item.result_adapter)
```

## Progress reporting

Actors can emit progress that is buffered in memory, published to Redis in real
time, and flushed to Postgres on coalesced ticks. Consumers read it through
`JobHandle.progress_stream()` or the HTTP SSE endpoint.

```python no-exec - fragment, payload types are declared by the caller
@actor(queue="media")
async def transcode_video(payload: TranscodePayload, ctx: JobContext[TranscodePayload]) -> None:
    segments = await split_into_segments(payload.url)
    total = len(segments)

    for i, segment in enumerate(segments):
        await transcode_segment(segment)
        await ctx.progress(
            step=i + 1,
            percent=round((i + 1) / total * 100, 1),
            detail=f"Transcoded segment {i + 1}/{total}",
        )

    await ctx.progress(percent=100.0, detail="Done")
```

| Parameter | Type | Description |
| --- | --- | --- |
| `step` | `int \| None` | Incremental step counter, for example items processed |
| `percent` | `float \| None` | Completion percentage in `[0.0, 100.0]` |
| `detail` | `str \| None` | Human-readable status message |
| `data` | `dict[str, object] \| None` | Structured data. Must serialise to JSON with string keys; a non-`str` key raises `TypeError`. |

Every argument is optional, and each call merges the fields you pass into the
accumulated state; fields you omit keep their previous value.

**Coalescing.** Calls between flush ticks collapse to the latest value per field.
Redis publishes are coalesced too: at most one publish per job is in flight, and
the final one always lands, so SSE consumers see current state rather than every
call.

**Sequence numbers.** Each call increments a monotone `seq` that serves as the
progress cursor. State-change events on the same stream (the `running` transition,
retries, snoozes, terminal exits) normally consume the next value too, while a
terminal state change can stay at or behind the current cursor (for example after
a lost flush or a `GREATEST(...)` terminal write) and is still delivered. Consumers
deduplicate `progress` events by cursor, always apply `terminal` frames, and resume
with `Last-Event-ID`.

**Size limit.** `ProgressTooLarge` is raised when serialised `data` exceeds
`WorkerSettings.progress_data_max_bytes`. Keep `data` small and put human text in
`detail`.

**Without Redis.** `ctx.progress()` publishes nothing, and progress state is
still flushed to Postgres at the end of the job.

See [Progress and Streaming](progress.md).

## Testing actors without a database

`InMemoryBackend` and `FakeClock` run the whole enqueue, dispatch, and execute
cycle in process, including `unique_for` dedup, singleton enforcement, and
`max_pending` backpressure.

```python
from datetime import UTC, datetime

from pydantic import BaseModel
from taskq import FakeClock, actor
from taskq.client import JobsClient
from taskq.testing.in_memory import InMemoryBackend


class MyPayload(BaseModel):
    value: int


class MyResult(BaseModel):
    doubled: int


@actor
async def double_value(payload: MyPayload) -> MyResult:
    return MyResult(doubled=payload.value * 2)


async def test_double_value():
    clock = FakeClock(start=datetime.now(UTC))
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)

    # Register a stub so run_until_drained knows how to execute the actor.
    # Pass the ActorRef, not the bare name: the ref carries the declared
    # payload model, so the stub validates payloads against it.
    backend.register_stub(
        double_value,
        lambda payload, ctx: {"doubled": payload["value"] * 2},
    )

    handle = await client.enqueue(double_value, MyPayload(value=21))
    await backend.run_until_drained()
    result = await handle.wait()
    assert result.doubled == 42
```

The stub receives `(payload: dict, ctx)`, where `ctx` carries `job_id`,
`attempt`, `payload`, and `cancel_event` plus `check_cancelled()`,
`should_abort()`, `await ctx.progress(...)`, and `await ctx.for_each(...)`.

For direct invocation without a stub:

```python no-exec - fragment, names bound by an earlier fence
async def test_actor_direct():
    result = await double_value(MyPayload(value=21))
    assert result.doubled == 42
```

Direct invocation skips the queue entirely and is the simplest option when the
actor has no DI dependencies and you do not need to test enqueue or dispatch
behaviour.

**`JobsClient` lifecycle.** `JobsClient` does no I/O at construction. Create one
per application and share it for the life of the process. The pool belongs to the
`Backend`, not the client, so a per-request client adds overhead and no
isolation.

See [Testing](testing.md) and the
[Testing API reference](../api-reference/testing.md).

## Full worked example

An actor tying together payload, result, context, a DI dependency, retry,
`unique_for`, and a sub-job.

```python
from datetime import timedelta

from pydantic import BaseModel
from taskq import actor
from taskq.context import JobContext
from taskq.exceptions import RetryAfter
from taskq.retry import RetryPolicy


# --- Models ---


class OrderPayload(BaseModel):
    order_id: str
    customer_id: str
    amount_cents: int


class OrderResult(BaseModel):
    confirmation_number: str
    charged_at: str


class ReceiptPayload(BaseModel):
    order_id: str
    email: str


# --- DI dependency, registered with the worker's DI container ---


class PaymentGateway:
    async def charge(self, order_id: str, amount_cents: int) -> dict[str, str]: ...
    async def status(self, order_id: str) -> str: ...


# --- Actors ---


class RateLimitError(Exception):
    retry_after_seconds: int = 30


@actor
async def send_receipt(payload: ReceiptPayload) -> None:
    print(f"receipt for {payload.order_id} to {payload.email}")


@actor(
    name="process_order",
    queue="payments",
    retry=RetryPolicy(kind="transient", max_attempts=5, base=timedelta(seconds=10)),
    result_ttl=timedelta(hours=24),
    unique_for=timedelta(minutes=10),
    unique_states=("pending", "scheduled", "running"),
    max_pending=5000,
)
async def process_order(
    payload: OrderPayload,
    ctx: JobContext[OrderPayload],
    *,
    gateway: PaymentGateway,
) -> OrderResult:
    ctx.log.info("charging", order_id=payload.order_id, attempt=ctx.attempt)

    ctx.check_cancelled()

    current_status = await gateway.status(payload.order_id)
    if current_status == "already_charged":
        return OrderResult(confirmation_number="DEDUP", charged_at="")

    try:
        charge = await gateway.charge(payload.order_id, payload.amount_cents)
    except RateLimitError as exc:
        raise RetryAfter(timedelta(seconds=exc.retry_after_seconds))

    # Enqueue the receipt as a sub-job, in the same transaction.
    await ctx.jobs.enqueue(
        send_receipt,
        ReceiptPayload(order_id=payload.order_id, email=payload.customer_id),
    )

    return OrderResult(
        confirmation_number=charge["confirmation"],
        charged_at=charge["charged_at"],
    )


# --- Enqueue ---


async def submit_order(client, order_id: str, customer_id: str, amount_cents: int):
    handle = await client.enqueue(
        process_order,
        OrderPayload(
            order_id=order_id,
            customer_id=customer_id,
            amount_cents=amount_cents,
        ),
        identity_key=order_id,  # required for unique_for to take effect
    )

    if handle.was_existing:
        print(f"order {order_id} already queued: {handle.job_id}")
        return handle.job_id

    result: OrderResult = await handle.wait(timeout=30.0)
    print(f"confirmed: {result.confirmation_number}")
    return handle.job_id
```

For a runnable set of small demos, `examples/actors/` has one module per feature
domain, each with a docstring naming what to observe. For the production tour of
the same engine, run the fleet demo:

```bash
uv run python -m examples.fleet_demo.run_demo
```

## Actor deregistration

Worker startup creates an `actor_config` row per actor, and that row persists
until something removes it. For long-lived deployments that is intentional: the
row is the source of truth for capacity and routing. For ephemeral deployments,
such as `my-actor.<run-id>`, each run leaves a row behind.

```python no-exec - excerpt of a larger listing, does not stand alone
from taskq import TaskQ

async with TaskQ(dsn=...) as tq:
    result = await tq.actors.deregister("my-actor.run-123")
    # force=False refuses while non-terminal jobs or enabled schedules exist.
```

With `force=False`, deregistration refuses when any `pending`, `scheduled`, or
`running` job references the actor, or when any enabled cron schedule does.

With `force=True`, it still refuses while **running** jobs exist, because those
are actively executing. It cancels pending and scheduled jobs, stamping
`error_class='ActorDeregistered'`, and disables enabled cron schedules.

Terminal job history is never deleted. `jobs.actor` is plain text rather than a
foreign key, so terminal rows stay queryable by actor name.

Pass `purge_queue=True` to delete the `queues` row when no other `actor_config`
shares that queue. A shared queue is never purged.

### Refusals and the return value

Every refusal subclasses `ActorDeregistrationError`, itself a subclass of
`TaskQError`, so one `except ActorDeregistrationError` catches all three.

| Exception | Raised when | Fields |
| --- | --- | --- |
| `ActorHasActiveJobsError` | Non-terminal jobs reference the actor. With `force=True` it is still raised while running jobs exist. | `actor`, `active_count`, `status_counts` |
| `ActorHasEnabledSchedulesError` | Enabled cron schedules reference the actor. | `actor`, `schedule_ids` |
| `ActorNotFoundError` | No stored `actor_config` row exists. | `actor` |

On success, `deregister()` returns a `DeregisterResult`:

| Field | Type | Meaning |
| --- | --- | --- |
| `actor` | `str` | Actor name |
| `queue` | `str` | The actor's queue |
| `actor_config_deleted` | `bool` | Always `True`; a missing row raises instead |
| `schedules_disabled` | `int` | Schedules disabled by this call, `force=True` only |
| `jobs_cancelled` | `int` | Pending and scheduled jobs cancelled by this call, `force=True` only |
| `terminal_jobs_remaining` | `int` | Terminal rows left in place |
| `queue_purged` | `bool` | Whether the queue row was deleted |

The read methods on `tq.actors` (`get`, `list`) return `ActorConfigRow`:
`actor`, `max_concurrent`, `max_pending`, `queue`, `result_ttl`, `metadata`,
`updated_at`, `default_priority`, and `actor_tags`. The two actor-default
fields are `None` until a defaults-declaring worker boot syncs the row, which is
a different state from an authoritative `0` priority or empty tag tuple. Both
types live in `taskq.actor_config_ops`.

### Enqueue after deregistration

Any client can still `enqueue()` a deregistered actor name. The INSERT succeeds,
because nothing foreign-keys `jobs.actor` to `actor_config.actor`, and the job
then sits `pending` forever: the dispatch query inner-joins `actor_config`, and
no sweep reaps it.

Stop enqueuing before you deregister, and stop the actor's workers first. A
concurrent worker startup can re-create the `actor_config` row with capacity
fields reset to the decorator defaults.

A second `deregister` call raises `ActorNotFoundError`, so cleanup automation can
treat that as success:

```python no-exec - fragment, names bound by an earlier fence
from taskq.exceptions import ActorNotFoundError

try:
    await tq.actors.deregister(actor_name, force=True, purge_queue=True)
except ActorNotFoundError:
    pass  # already deregistered
```

From the CLI:

```bash
taskq actor-config deregister my-actor.run-123
taskq actor-config deregister my-actor.run-123 --force --purge-queue
```

The admin UI `/admin/actors` page lists every `actor_config` row with active job
and schedule counts, and offers a deregister form with `force` and `purge_queue`
checkboxes, which requires `TASKQ_ADMIN_ACTIONS_ENABLED=true`. See
[Admin UI](admin-ui.md).

See also the [Exceptions API reference](../api-reference/exceptions.md).
