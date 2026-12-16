# Job Cancellation

Cancellation is a request; it is not an immediate kill. When a caller cancels a job, TaskQ records the
request and immediately terminalises jobs that have not started. A running job has to
cooperate: the worker's heartbeat detects the request, signals the actor, and escalates
if the actor does not exit. This guide covers how to request a cancel, how to handle it
inside an actor, and how to read what happened afterwards.

## 1. Overview

`JobsClient.cancel()` records the request and, for jobs not yet running, moves them to
`cancelled` at once. For a running job, the heartbeat loop polls Postgres on each tick
that owes job statements, detects the flag, and signals the actor through
`JobContext.cancel_event`. If the actor does not exit within
`cancellation_grace_period`, the worker raises `asyncio.CancelledError` inside the
actor task. If it still does not exit within `cleanup_grace_period`, the row is
terminalised: a vanilla job becomes `abandoned`, while a workflow node is recorded as
`cancelled` through the workflow engine, because its step ledger, reservation, and
completion wake-ups belong to that engine. This cooperative-then-forced sequence is
the three-phase protocol: `COOPERATIVE`, `FORCED`, `ABANDON_PENDING`.

---

## 2. Requesting cancellation

### Via `JobsClient.cancel()`

```python no-exec - fragment, names bound by an earlier fence
from taskq.client import JobsClient

result = await client.cancel(job_id, reason="user requested")
```

`cancel()` reads the row first (a missing job raises `KeyError`), then calls
`Backend.write_cancel_request`, re-reads the row, and returns a `CancelResult`.
`reason` is optional free text recorded in `job_events`.

### Via `JobHandle.cancel()`

```python no-exec - fragment, names bound by an earlier fence
handle = await client.enqueue(my_actor, payload)
# ... later
result = await handle.cancel(reason="deadline exceeded")
```

The handle delegates to `JobsClient.cancel(handle.job_id, reason)`. It needs a client,
so a handle obtained from `ctx.jobs.enqueue()` inside an actor body raises
`RuntimeError`.

### Via `JobsClient.cancel_where()`

```python no-exec - fragment, names bound by an earlier fence
from taskq import JobFilter

result = await client.cancel_where(
    JobFilter(tags=("tenant-acme",), unfinished=True),
    reason="tenant offboarded",
)
```

`cancel_where()` targets every eligible job matching a `JobFilter` with set-based SQL
drained in bounded committed batches. Pending and scheduled jobs go straight to `cancelled`;
running jobs get `cancel_phase=1`. It returns a `BulkCancelResult` with counts and
affected ids. Convergence across the batches is a bounded fixpoint, not absolute: the
drain re-scans the match set for a bounded number of rounds (currently at most three)
to catch jobs re-pended mid-drain behind the scan cursor, and under sustained
concurrent re-pends a residual may remain after a normal return. When no eligible
matching job may remain, re-run the call until it reports zero affected jobs.
Re-runs skip jobs already cancelled or requested, so they converge once
concurrent churn subsides. Zero affected does not prove the original filter is
empty: terminal jobs, already-requested running jobs, and workflow-owned rows
are outside the write set. See [jobs-clients.md](jobs-clients.md#cancel_where).

### Effect by prior status

| Prior status | Effect |
|---|---|
| `pending` | Immediately `cancelled`; `cancellation_initiated=True` |
| `scheduled` | Immediately `cancelled`; `cancellation_initiated=True` |
| `running` | Request recorded; the worker must cooperate; `cancellation_initiated=True` |
| `succeeded`, `failed`, `cancelled`, `crashed`, `abandoned` | No state change; `cancellation_initiated=False` |

A second `cancel()` on an already-cancelled job returns
`cancellation_initiated=False`.

### Workflow rows are cancelled as a run, never as a node

The generic surfaces own the vanilla estate only. A row that belongs to a workflow
graph (a node with a `step_key` under a `flow_id`, or the `__flow__` root) is refused
rather than half-cancelled:

- `cancel()` or `JobHandle.cancel()` on a non-terminal workflow row raises
  `WorkflowCancellationRequiredError`, naming the run and the verb that owns it.
  Nothing is written: the row keeps its status, its `cancel_phase`, and its
  `wf_step_ledger` claim.
- `cancel_where()` skips those rows; they never appear in the `BulkCancelResult`.

Cancel the run instead: `cancel_workflow_run(flow_id=...)`, `taskq flows cancel
<flow_id>`, or `POST /api/runs/<flow_id>/cancel`. A generic write would terminalise a
node around its ledger and dependents, and a `cancel_phase=1` stamped on a row no
workflow cancel controller watches would mislead the operator forever.

Two shapes that look like workflow rows stay generic on purpose:
`wf_after_terminal_effect` jobs (independent durable leaf obligations outside the
graph) and vanilla jobs whose free-form `metadata` happens to carry a `flow_id` with
no `step_key`.

### Workflow rows are retried as a run's node, never generically

`retry_job()` (the admin Retry button, `taskq job retry`, `TaskQ.retry_job`) refuses a
workflow node and the `__flow__` root with `WorkflowRetryRequiredError` and writes
nothing. Use instead:

- `retry_workflow_node(flow_id=..., node_key=...)` or `taskq flows retry <run_id>
  <node_key>` re-arms a `failed` node under the root lock, reopens its blocked closure,
  clears the `failed_parent` stamps, closes the prior epoch, and advances `run_epoch`.
- A new run (`create_flow` or the admin run page) covers the root, other terminal node
  states, and cancelled runs.

Three shapes stay generically retryable: `wf_after_terminal_effect` leaves,
`loop.escalation` rows, and vanilla jobs whose metadata carries a `flow_id` with no
`step_key`.

---

## 3. The three-phase cancellation protocol

The protocol runs inside the heartbeat loop, which ticks every `heartbeat_interval`
(default 10 s). On a tick that owes job statements, `CancelController.run_in_tx()`
runs inside the heartbeat transaction; `run_post_tx()` is called after it on every
tick.

### Phase 0: None (`CancelPhase.NONE`)

No cancellation is in progress.

### Phase 1: Cooperative (`CancelPhase.COOPERATIVE`)

The heartbeat fetches outstanding cancel flags for this worker. When it finds
`cancel_phase >= 1` on a running job, it:

- sets `ctx.cancel_event`;
- records `cancel_observed_at` from `asyncio.get_running_loop().time()` (monotonic,
  not wall clock);
- marks the in-process phase as `COOPERATIVE`;
- logs the transition and increments `taskq.cancellation.phase_transitions`.

No Postgres write happens at phase 1. The actor can now observe
`ctx.cancellation_requested == True` and exit cleanly; if it does, the consumer calls
`backend.mark_cancelled()`.

### Phase 2: Forced (`CancelPhase.FORCED`)

When `loop.time() - cancel_observed_at > cancellation_grace_period` (default 30 s):

1. Writes `cancel_phase = 2` to the row. A zero rowcount (another worker already wrote
   it) skips the escalation.
2. Writes a `state_change` event with `cancel_phase_from=1`, `cancel_phase_to=2`, and
   `worker_id`.
3. Calls `task.cancel()` on the actor's asyncio task.

The write happens before `task.cancel()` with no intervening `await`. If the write
raises, `task.cancel()` is not called and the exception reaches the heartbeat handler.
When `CancelledError` propagates out of the actor, the consumer calls
`mark_cancelled()` and re-raises.

**PG-observation fast-advance:** if the heartbeat sees `db_phase == 2` while the local
phase is `NONE` or `COOPERATIVE`, it advances locally without a write or a
`task.cancel()`.

### Phase 3: Abandon pending (`CancelPhase.ABANDON_PENDING`)

An in-process sentinel, never persisted (the column has a `CHECK (cancel_phase BETWEEN
0 AND 2)` constraint). When `loop.time() - cancel_observed_at >=
cancellation_grace_period + cleanup_grace_period` (40 s at the defaults), the job is
queued into `_pending_abandons`. After the heartbeat transaction commits and releases
its row lock, `run_post_tx()` drains the queue: it writes the terminal verdict under
`shield_with_retrieval`, then deregisters the job.

The verdict follows the cancel's ownership. An unheld entry, and a held entry while
the worker runs normally, get `backend.mark_abandoned()`; a held entry while shutdown
orchestration is active gets `backend.mark_cancelled()`, the operator's own verdict, so
the row reads `cancelled` whichever write commits. A workflow node is handed to
`terminalize_workflow_operator_cancel` first, so it ends `cancelled` through the
engine and never `abandoned`. See
[Shutdown is not an operator cancel](#shutdown-is-not-an-operator-cancel-ctxcancel_origin).

`mark_abandoned` and `mark_cancelled` use a separate pool connection, because running
them inside the heartbeat transaction would self-deadlock on the row lock.

When the consumer's `CancelledError` handler fires after phase 3 is queued, it sees
`entry.cancel_phase >= ABANDON_PENDING` and re-raises without calling
`mark_cancelled`; `run_post_tx` owns the write.

---

## 4. Handling cancellation in an actor

### Cooperative cancellation

Check `ctx.cancellation_requested` at loop boundaries or between I/O calls:

```python no-exec - fragment, names bound by an earlier fence
from taskq import actor
from taskq.context import JobContext


@actor
async def long_running(payload: Payload, ctx: JobContext[Payload]) -> Result:
    for chunk in payload.chunks:
        if ctx.cancellation_requested:
            await cleanup()
            return  # or raise; either exits the actor
        await process(chunk)
    return Result(...)
```

`ctx.cancellation_requested` is `ctx.cancel_event.is_set()`: non-blocking and safe in
tight loops.

Cancellation is a request, and the actor's own outcome decides the terminal state. An
actor that observes the request, winds down deliberately, and returns a value has
succeeded: the result is persisted and the job records `succeeded`. An actor that
abandons its unit of work signals that by raising `asyncio.CancelledError`; the job
records `cancelled`. A request that lands while the actor runs never discards a
completed result by itself.

For actors with one long await, awaiting `ctx.cancel_event.wait()` wakes as soon as the
signal arrives.

### Do not suppress `asyncio.CancelledError`

When the grace period expires, `task.cancel()` raises `CancelledError` at the next
await point. Suppressing it defeats the force-cancel path:

```python no-exec - fragment, names bound by an earlier fence
# Wrong: suppressing CancelledError prevents force-cancel
try:
    await some_long_io()
except asyncio.CancelledError:
    pass  # Never do this: re-raise it
```

Always re-raise it or let it propagate; the consumer's handler writes the terminal
state.

### Shutdown is not an operator cancel: `ctx.cancel_origin`

A rolling deploy (SIGTERM, a drain trigger) signals the same `cancel_event`, but it is
an infrastructure event, not a request to discard work. When the grace windows expire
with the job still running, the worker releases it back to the fleet (`pending`, or
`scheduled` behind a hold) and bumps `interrupt_count`. The attempt is not refunded:
it did start executing, and a refund would recreate the attempt epoch the interrupted
handler holds and let its late terminal write land on the re-dispatched attempt. A
surviving pod claims and runs it at a fresh attempt.

Shutdown never invents a verdict for a row whose outcome is unknown. The one terminal
write it adds is the operator's own verdict landing: a row that already carries an
operator cancel when the process dies (or picks one up between the forced-cancel check
and the release) is handed to `mark_cancelled` at release time, the same fenced write
the unwinding consumer races. Shutdown never writes `abandoned`.

The same routing covers the two teardown paths that never run the orchestrator. A
sibling task crash (the task group cancels the consumers) and a bare cancel of the
worker task both stamp every in-flight job's `cancel_origin` as `SHUTDOWN` before
delivering the cancellations, so the job is released rather than terminalised.

Actors can tell the two signals apart with `ctx.cancel_origin`:

```python no-exec - fragment, names bound by an earlier fence
from taskq.context import CancelOrigin


@actor
async def exporter(payload: Payload, ctx: JobContext[Payload]) -> Result:
    ...
    if ctx.cancellation_requested:
        if ctx.cancel_origin is CancelOrigin.SHUTDOWN:
            # The process is going away and this attempt will be re-run:
            # checkpoint what you can and raise, rather than returning a
            # partial result the fleet cannot use as-is.
            await ctx.progress(data={"cursor": cursor})
            raise asyncio.CancelledError
        # An operator asked to stop this job for good: returning the
        # partial result records the job succeeded.
        return Result(partial=True, rows_written=n)
```

On `SHUTDOWN` the attempt is retried by another pod without writing a failed ledger
row, so checkpoint (progress state is carried onto the released row) and raise. On
`OPERATOR` the job terminalises, so a returned partial result is kept. The row itself
is the final arbiter, so an operator cancel that races a deploy still ends the job.

---

## 5. Cancelling scheduled or pending jobs

Cancelling a job that has not been dispatched is immediate and needs no worker:

```python no-exec - fragment, names bound by an earlier fence
from datetime import UTC, datetime, timedelta

handle = await client.enqueue(
    my_actor,
    payload,
    scheduled_at=datetime.now(UTC) + timedelta(hours=1),
)
result = await handle.cancel()
assert result.new_status == "cancelled"
assert result.cancellation_initiated is True  # immediate, no worker involved
```

`Backend.write_cancel_request` applies `pending -> cancelled` or `scheduled ->
cancelled` atomically.

---

## 6. Checking cancellation status

```python no-exec - fragment, names bound by an earlier fence
result = await client.cancel(job_id)
if not result.cancellation_initiated:
    # Job was already terminal: nothing to wait for
    print(f"job was already {result.previous_status}")
else:
    # For running jobs, wait for the worker to finish cancelling
    handle = await client.get(job_id, result_adapter=TypeAdapter(None))
    if handle is not None:
        final_row = handle.row  # the row get() just fetched; no second backend read
```

`handle.wait()` blocks until any terminal status and raises `JobFailed` for
`cancelled`, `failed`, `crashed`, or `abandoned`:

```python no-exec - fragment, names bound by an earlier fence
from taskq.exceptions import JobFailed

try:
    await handle.wait(timeout=60.0)
except JobFailed as exc:
    if exc.row.status == "cancelled":
        print("job was cancelled as requested")
```

`wait()` polls every 0.5 s and raises `TimeoutError` if no terminal status arrives in
time.

---

## 7. `CancelResult` reference

A frozen Pydantic model returned by `JobsClient.cancel()` and `JobHandle.cancel()`.

| Field | Type | Description |
|---|---|---|
| `job_id` | `UUID` | The job identifier passed to `cancel()`. |
| `previous_status` | `JobStatus` | Status at the first read, before any write. Concurrent writes may change it before the cancel write. |
| `new_status` | `JobStatus` | Status after the cancel write, read back with a second `get()`. |
| `cancellation_initiated` | `bool` | `True` when the write changed state. `False` when the job was already terminal. |

---

## 8. Job statuses and cancellation

| Status | Meaning in a cancellation context |
|---|---|
| `cancelled` | The job was cancelled through the cooperative or forced path. |
| `abandoned` | A vanilla job whose actor did not exit within `cancellation_grace_period + cleanup_grace_period` after an operator's cancel. A workflow node never lands here: it ends `cancelled` through the workflow engine. Shutdown never writes `abandoned`. |
| `failed` | The job failed before the request was processed. `cancel()` returns `cancellation_initiated=False`. |
| `crashed` | The lock expired and the recovery sweep reclaimed the job; any cancel request was not processed. |

A cancel against any terminal status has no effect and returns
`cancellation_initiated=False`.

### Why it stopped: the cancel-origin marker

Every terminal cancel write stamps a distinguishing `error_class`, the same
self-describing channel every failure path uses. Three cancelled rows read side by side
say which actor yielded, which had to be interrupted, and which never ran:

| `error_class` | Terminal write | Meaning |
|---|---|---|
| `CancelledCooperatively` | `mark_cancelled` at `cancel_phase = 1` | The actor observed the request while it was still being asked and stopped cleanly. |
| `CancelledForced` | `mark_cancelled` at `cancel_phase = 2` | The actor did not yield; the worker escalated and `task.cancel()` interrupted it. |
| `CancelAbandoned` | `mark_abandoned` | The actor did not exit within both grace windows, so the worker took the row away (status `abandoned`). |
| `CancelledBeforeStart` | `write_cancel_request` or `cancel_where` on a pending or scheduled row | The job never reached a worker: no attempt exists and no hook ran. |
| `CancelledByCancelledParent` | The workflow sweep's `cancelled_parent` path and root maintenance | A workflow join row whose fan-in can never land because a parent terminalised `cancelled`. The sweep terminalises the row and names the parent in `metadata.cancelled_parent` / `metadata.cancelled_step`; root maintenance then converges the run `cancelled`. No operator verb produces this marker. |

The marker also lands on the `job_attempts` row for running-job paths and in the
`state_change` detail, and a job cancelled while pending or scheduled keeps its
transition row, so no cancelled job has an empty timeline.

A run whose rows carry `CancelledByCancelledParent` is one the graph could not finish.
Once no live work remains the root derives `cancelled`, unless an unabsorbed node
failure takes precedence and derives `failed`. Root maintenance only finalises a
still-running root, so an operator's own marker and reason are never touched. The next
step for the unreachable path is a re-run under a new `run_key` rather than a retry,
since a cancelled parent is not re-armable.

One case carries no marker by design: a worker crash after a cancel was requested but
before the protocol finished. The crash-reclaim sweep honours the in-flight request and
lands the row `cancelled` with `error_class = NULL`. Read the cause off the attempt row
(`WorkerCrashed`, naming the deadline that fired) and the `state_change` event's
`cause` key (`lock_expired` or `heartbeat_timeout`). A `cancelled` row with a NULL
marker therefore always means the cancel was in flight when the worker died.

---

## 9. Cancellation and retries

Cancellation does not consume retry budget. Once a job is `cancelled` or `abandoned`
it is terminal and is not retried, whatever `max_attempts` or `retry_kind` say.

An interruption by shutdown does spend the interrupted attempt: the claim's increment
is not refunded, and `interrupt_count` records the release. A job interrupted on every
deploy therefore walks toward `max_attempts` one attempt per deploy; give such jobs
`schedule_to_close` (a release never parks a row past it) or checkpoint through
progress state. This keeps the attempt epoch monotonic, which is what fences a delayed
handler's terminal write out of a re-dispatched attempt; the fence is the row's
`claim_epoch` beside the attempt number.

A `TimeoutError` or unhandled exception is different: both go through
`decide_after_failure` and may reschedule the job while budget remains.

### If the worker dies mid-cancel

A worker that dies during the protocol leaves the row `running` with the cancel columns
set. Two recoveries pick it up, and which one owns it depends on the row:

- **Vanilla jobs:** sweep 1 (`reclaim_expired_locks`) and the worker's own
  `isolate_self` settle them, cancel path first, landing `cancelled` with
  `cancel_phase` and `cancel_requested_at` kept as the audit trail. Their graces
  differ deliberately. Sweep 1 waits a flat extra 60 s on top of
  `cancellation_grace_period + cleanup_grace_period`, measured from `lock_expires_at`,
  so a merely slow cancellation is not mistaken for a crash. `isolate_self` applies the
  cancel path immediately: this worker's heartbeat connection is gone and it is walking
  away, so no lock holder remains to finish the cooperative protocol. See
  [architecture.md](../architecture/reliability-and-storage.md#crash-reclaim-interaction).
- **Workflow nodes:** excluded from both. A node's terminal belongs to the workflow
  engine, so the owning recovery is the leader's `wf_cancelled_claims` path, which
  finalises the node through the same fenced operator-cancel route once the request has
  outlived `lock_lease + cancellation_grace_period + cleanup_grace_period + 60 s`. It
  is leader-gated and requires the backend to implement the workflow sweep surface.

---

## 10. Observability

Every `JobsClient.cancel()` increments `taskq.cancellation.requested` exactly once,
whether or not the request took effect, and even when `KeyError` is raised.

Each phase transition calls `log_cancel_phase_change()` and increments
`taskq.cancellation.phase_transitions` with `from_phase` and `to_phase`:

| `from_phase` | `to_phase` | Trigger |
|---|---|---|
| `0` | `1` | Cooperative observation |
| `1` | `2` | Forced escalation |
| `2` | `3` | Abandonment queued |
| `0` | `2` | PG-observation fast-advance |

The heartbeat tick duration is recorded in `taskq.heartbeat.tick_duration_seconds`,
and consecutive failures appear in the `taskq.heartbeat.consecutive_failures` gauge.
See [Observability](observability.md) for exporter setup and the full metric list.

---

## 11. The `on_cancel` hook

Work cut short usually holds something that must be released: a reservation, a remote
session, a caller waiting on a callback. `@actor` accepts `on_cancel` for that cleanup,
alongside `on_success` and `on_retry_exhausted`:

```python no-exec - fragment, names bound by an earlier fence
from taskq import actor
from taskq.backend import JobRow


@actor(on_cancel=my_cleanup)
async def provision(payload: Payload, ctx: JobContext[Payload]) -> Result: ...
```

The hook fires when a running job ends `cancelled`: the actor observed the cancellation
and the consumer's terminal write moved the row. It receives the terminal `JobRow` and
nothing else, because a cancelled attempt produced no result.

Its contract matches the other lifecycle hooks:

- **Best-effort:** a raising hook is logged and swallowed; it can never break the
  terminal write.
- **Timeout-bounded:** an async hook is abandoned after `on_cancel_timeout` seconds
  (default `3.0`), so it can never stall the job going terminal.
- **Ordered after the write:** the hook runs once the row is durably `cancelled`, so
  `job_row.status` reads `cancelled` inside it.

**The hook cannot fire for a job cancelled before it ran.** A job cancelled while
pending or scheduled never enters a worker, so no hook of any kind runs and there is no
attempt to clean up. Bookkeeping on that path stays with whoever issued the cancel,
which matters because a job sitting in the queue is exactly the one an operator
cancels most often. Cleanup that must happen for every cancellation belongs on the
caller's side of the enqueue. Tell the paths apart with the
[cancel-origin marker](#why-it-stopped-the-cancel-origin-marker):
`CancelledBeforeStart` means no worker was involved.

A shutdown interruption is also not a cancel: when `ctx.cancel_origin` is
`CancelOrigin.SHUTDOWN`, the attempt is released back to the fleet and `on_cancel` does
not fire. An operator cancel that races a deploy still wins the row, and the hook fires.

For in-process embedders: do not stop the worker by cancelling its loop tasks directly.
The tracked-exit gate that keeps the shutdown watchdog armed until actor threads are
reaped lives in the worker's own exit path. Stop through the shutdown event, the same
path a signal takes. Cancelling the task running `worker_main` or `worker_main_async`
itself is a supported stop: it raises the shutdown flag, every sibling drains, and the
watchdog bounds the exit, with in-flight jobs interrupted (recoverable) rather than
phantom-cancelled.

## See also

- [Actors](actors.md): `JobContext` fields and the `@actor` decorator
- [Jobs & clients](jobs-clients.md): `JobsClient`, `JobHandle`, `enqueue()`, `wait()`
- [Workers](workers.md): the heartbeat loop and grace-period settings
- [Retries](retries.md): retry policies, `Snooze`, `RetryAfter`
- [API reference: workflows](../api-reference/workflows.md)
