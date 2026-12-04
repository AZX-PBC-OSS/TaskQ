# Job Cancellation

## 1. Overview

Cancellation in TaskQ is a request, not an immediate kill. When a caller invokes `JobsClient.cancel()`, the library records the request and, for jobs that are not yet running, immediately moves them to `cancelled`. For a running job, the worker must cooperate: the heartbeat loop polls Postgres on every tick that owes job statements, detects the cancel flag, and signals the actor via `JobContext.cancel_event`. If the actor does not exit within `cancellation_grace_period` seconds, the worker escalates by raising `asyncio.CancelledError` inside the actor task. If the actor still does not exit within the subsequent `cleanup_grace_period`, the job is terminalised: a vanilla job is marked `abandoned`, while a workflow node is settled as `cancelled` through the workflow engine (its terminal owns a step ledger, a reservation and completion wake-ups that `mark_abandoned` would settle around — see [§8](#8-job-statuses-and-cancellation)). This cooperative-then-forced sequence is the three-phase cancellation protocol (`COOPERATIVE` → `FORCED` → `ABANDON_PENDING`).

---

## 2. Requesting cancellation

### Via `JobsClient.cancel()`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.client import JobsClient

result = await client.cancel(job_id, reason="user requested")
```

`cancel()` reads the job row first. If the job does not exist, `KeyError` is raised. Otherwise it calls `Backend.write_cancel_request`, re-reads the row, and returns a `CancelResult`.

`reason` is optional free-form text recorded in the Postgres `job_events` table.

### Via `JobHandle.cancel()`

```python no-exec — not executed: fragment, names bound by an earlier fence
handle = await client.enqueue(my_actor, payload)
# ... later
result = await handle.cancel(reason="deadline exceeded")
```

`JobHandle.cancel()` delegates directly to `JobsClient.cancel(handle.job_id, reason)`. The handle must have been constructed with a `JobsClient` (i.e. via `client.enqueue()` or `client.get()`); handles obtained from inside an actor body via `ctx.jobs.enqueue()` do not have a client and will raise `RuntimeError`.

### Via `JobsClient.cancel_where()`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import JobFilter

result = await client.cancel_where(
    JobFilter(tags=("tenant-acme",), unfinished=True),
    reason="tenant offboarded",
)
```

`cancel_where()` cancels all jobs matching a `JobFilter` using set-based SQL, drained in
bounded committed batches. Pending/scheduled jobs go straight to terminal `cancelled`; running jobs get
`cancel_phase=1` (cooperative cancel). Returns a `BulkCancelResult` with counts and
affected IDs. See [jobs-clients.md](jobs-clients.md#cancel_where) for the full API.

### Effect by prior status

| Prior status | Effect |
|---|---|
| `pending` | Immediately transitioned to `cancelled`; `cancellation_initiated=True` |
| `scheduled` | Immediately transitioned to `cancelled`; `cancellation_initiated=True` |
| `running` | Cancel request recorded in PG; worker must cooperate; `cancellation_initiated=True` |
| `succeeded`, `failed`, `cancelled`, `crashed`, `abandoned` | No state change; `cancellation_initiated=False` |

When `cancellation_initiated=False`, the job was already in a terminal state and the cancel request had no effect. A second `cancel()` call on the same job after it is already `cancelled` returns `cancellation_initiated=False`.

### Workflow rows are cancelled as a run, never as a node

These are the generic surfaces, and they own the vanilla estate only. A row
belonging to a workflow graph — a node with a `step_key` under a `flow_id`, or
the `__flow__` root — is refused rather than half-cancelled:

- `cancel()` / `JobHandle.cancel()` on a non-terminal workflow row raises
  `WorkflowCancellationRequiredError`, naming the run and the verb that owns
  it. Nothing is written: the row keeps its status, its `cancel_phase` and its
  `wf_step_ledger` claim.
- `cancel_where()` **skips** those rows; they never appear in the returned
  `BulkCancelResult`.

Cancel the run instead: `cancel_workflow_run(flow_id=...)`, `taskq flows cancel
<flow_id>`, or `POST /api/runs/<flow_id>/cancel`. A generic write would
terminalise a node around its ledger and its dependents, and a
`cancel_phase=1` stamped on a node or root that no workflow cancel controller
is watching would lie to the operator forever.

Two shapes that look like workflow rows stay generic on purpose:
`wf_after_terminal_effect` jobs (independent durable leaf obligations outside
the graph) and vanilla jobs whose free-form `metadata` happens to carry a
`flow_id` with no `step_key`. Both are cancelled by these surfaces as usual.

### Workflow rows are retried as a run's node, never generically

`retry_job()` (the admin UI's Retry button, `taskq job retry`,
`JobHandle`-independent `TaskQ.retry_job`) refuses a workflow graph node and the
`__flow__` root with `WorkflowRetryRequiredError`, writing nothing. The
refusal names the run and the verb that owns the re-arm; for a root it says
the root is not a retryable node and a new run is the route:

- `retry_workflow_node(flow_id=..., node_key=...)` / `taskq flows retry
  <run_id> <node_key>` re-arms a `failed` node under the root lock, then
  reopens its blocked closure, clears the `failed_parent` stamps, settles the
  prior epoch and advances `run_epoch`. A generic re-pend does none of that.
- A new run (`create_flow` / the admin run page) is the route for the root,
  other terminal node states, and cancelled runs.

Three shapes stay generically retryable: `wf_after_terminal_effect` leaves,
`loop.escalation` rows (both admitted by the dispatch root-existence fence
under a terminal run), and vanilla jobs whose metadata happens to carry a
`flow_id` with no `step_key`.

---

## 3. The three-phase cancellation protocol

The protocol runs inside the heartbeat loop, which ticks every `heartbeat_interval` seconds (default: 10 s). On each tick that owes job statements, `CancelController.run_in_tx()` executes inside the open heartbeat transaction; a truly idle tick skips the poll. `run_post_tx()` is still called after the transaction on every tick.

### Phase 0: None (`CancelPhase.NONE`)

No cancellation is in progress. The job is running normally.

### Phase 1: Cooperative (`CancelPhase.COOPERATIVE`)

The heartbeat loop calls `POLL_CANCEL_FLAGS_SQL` to fetch outstanding cancel flags for this worker. When it finds `cancel_phase >= 1` in Postgres for a running job:

- `ctx.cancel_event.set()` is called on the job's `JobContext`.
- `cancel_observed_at` is recorded using `asyncio.get_running_loop().time()` (monotonic event-loop clock, not wall clock).
- The job's in-process `cancel_phase` is set to `CancelPhase.COOPERATIVE`.
- `log_cancel_phase_change` is called and the `taskq.cancellation.phase_transitions` counter is incremented.

No Postgres write occurs at phase 1. The actor can now observe `ctx.cancellation_requested == True` and exit cleanly. If it does, the consumer calls `backend.mark_cancelled()`.

### Phase 2: Forced (`CancelPhase.FORCED`)

If `loop.time() - cancel_observed_at > cancellation_grace_period` (default: 30 s), the heartbeat loop escalates:

1. Writes `cancel_phase = 2` to the Postgres `jobs` row via `CANCEL_ESCALATION_SQL`. If the UPDATE rowcount is 0 (another worker already wrote phase 2), the escalation is skipped.
2. Writes a `state_change` event to `job_events` including `cancel_phase_from=1`, `cancel_phase_to=2`, and `worker_id`.
3. Calls `task.cancel()` on the actor's asyncio task.

The PG write is guaranteed to happen before `task.cancel()` with no intervening `await` between them. If the PG write raises, `task.cancel()` is not called and the exception propagates to the heartbeat loop's error handler.

When `asyncio.CancelledError` propagates out of the actor, the consumer catches it and calls `backend.mark_cancelled()`, then re-raises.

**PG-observation fast-advance:** If the heartbeat loop observes `db_phase == 2` while the local phase is still `NONE` or `COOPERATIVE` (e.g. because another worker's heartbeat already wrote phase 2), the local phase is advanced to `FORCED` without any PG write or `task.cancel()` call.

### Phase 3: Abandon pending (`CancelPhase.ABANDON_PENDING`)

This is an in-process sentinel. It is never persisted to Postgres (the `cancel_phase` column has a `CHECK (cancel_phase BETWEEN 0 AND 2)` constraint).

If `loop.time() - cancel_observed_at >= cancellation_grace_period + cleanup_grace_period` (defaults: 30 s + 10 s = 40 s), the job is queued into `_pending_abandons`. After the heartbeat transaction commits and its row lock is released, `run_post_tx()` drains the queue: for each entry it writes the entry's terminal verdict under `shield_with_retrieval`, then deregisters the job from `ActiveJobRegistry`. The verdict follows the cancel's ownership: an UNHELD entry (no registry entry - the unheld walk's orphan) and a held entry while the worker runs normally (the holder-ignored-the-cancel expiry) get `backend.mark_abandoned()`; a held entry while the shutdown orchestration is active gets `backend.mark_cancelled()` - the operator's OWN verdict, the same fenced write the unwinding consumer and the orchestrator's RELEASING phase race, so the row reads `cancelled` whichever of the two commits. `mark_abandoned` belongs to the vanilla estate only: a workflow node is handed to `terminalize_workflow_operator_cancel` first (the workflow seam), so its row settles `cancelled` through the engine's fenced finalize and never `abandoned` - a generic row write would leave its `wf_step_ledger` claim, its reservation and its completion wake-ups behind. See [Shutdown is not an operator cancel](#shutdown-is-not-an-operator-cancel-ctxcancel_origin).

`mark_abandoned`/`mark_cancelled` use a separate pool connection, which is why neither can run inside the heartbeat transaction (doing so would self-deadlock on the row lock).

When the consumer's `asyncio.CancelledError` handler fires after phase 3 is queued, it checks `entry.cancel_phase >= CancelPhase.ABANDON_PENDING` and re-raises without calling `mark_cancelled`. The `run_post_tx` path owns the terminal write.

---

## 4. Handling cancellation in an actor

### Cooperative cancellation

Check `ctx.cancellation_requested` at natural loop boundaries or between I/O calls:

```python no-exec — not executed: fragment, names bound by an earlier fence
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

`ctx.cancellation_requested` is `ctx.cancel_event.is_set()`: a non-blocking, non-awaited property. It is safe to check inside tight loops.

Cancellation is a request, and the actor's own outcome decides the terminal state: an actor that observes the request, winds down deliberately (flush what it computed, close what it opened), and **returns** a value has *succeeded*: the result is persisted and the job records `succeeded`. An actor that abandons its unit of work signals that by **raising** `asyncio.CancelledError` (or letting it propagate); the job records `cancelled`. A cancel request that lands while the actor runs never by itself discards a completed result.

For actors with a single long `await`, awaiting `ctx.cancel_event.wait()` directly allows the actor to wake as soon as the signal arrives:

```python no-exec — not executed: fragment, names bound by an earlier fence
@actor
async def long_io(payload: Payload, ctx: JobContext[Payload]) -> None:
    try:
        await asyncio.wait_for(do_work(), timeout=None)
    except asyncio.CancelledError:
        raise  # always re-raise
```

### Do not suppress `asyncio.CancelledError`

If the grace period expires, `task.cancel()` raises `asyncio.CancelledError` inside the actor at the next `await` point. Suppressing it prevents the force-cancel path from working:

```python no-exec — not executed: fragment, names bound by an earlier fence
# BAD: suppressing CancelledError prevents force-cancel
try:
    await some_long_io()
except asyncio.CancelledError:
    pass  # Never do this: re-raise it
```

Always re-raise `asyncio.CancelledError` or let it propagate. The consumer's exception handler takes care of the terminal write.

### Shutdown is not an operator cancel: `ctx.cancel_origin`

A rolling deploy (SIGTERM, a drain-monitor trigger) signals the same `cancel_event`, but it is an *infrastructure* event, not a request to discard the work. When the grace windows expire with the job still running, the worker **releases** it back to the fleet (`pending`, or `scheduled` behind a hold) and the row's `interrupt_count` bumps. The attempt is not refunded: the interrupted attempt did start executing, so its increment stands (a refund would re-create the attempt epoch the interrupted handler holds and let its late terminal write land on the re-dispatched attempt). The job is then claimed and run by a surviving pod at a fresh attempt. Shutdown never fabricates a verdict for a row whose outcome isn't known: an interruption with no operator cancel behind it is released back to the fleet, never written `cancelled` or `abandoned`. The one terminal write shutdown adds for a cancelled row is the operator's OWN verdict landing: a row that already carries an operator's cancel request when the process dies (or picks one up between the forced-cancel probe and the release phase) is handed to `mark_cancelled` at release time — the same fenced write the unwinding consumer races, so the row reads `cancelled` (forced) whichever of the two commits — rather than released, which would resurrect the exact execution the operator asked to kill. Shutdown never writes `abandoned`.

The same routing covers the two worker-teardown paths that never run the shutdown orchestrator. A sibling task crashing (the TaskGroup tears the consumers down by cancellation) and a bare cancel of the worker task itself (a supervisor stopping the worker without a signal) both stamp every in-flight job's `cancel_origin` as `SHUTDOWN` before the cancellations are delivered, so the job takes the interruption route above: released to the fleet as `pending`, `interrupt_count` bumped, no cancel write, no `on_cancel`. Before that stamp existed, both paths terminalised every running job `cancelled` with `cancel_requested_at` left `NULL`, a phantom operator cancel that spent an attempt and fired the hook for a request no operator made. A `cancelled` row always carries a real cancel request (or a worker death with one in flight); an infrastructure interruption is always recoverable instead.

Actors can tell the two signals apart with `ctx.cancel_origin`:

```python no-exec — not executed: fragment, names bound by an earlier fence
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
        # An operator asked to stop this job for good: the partial result
        # is the answer: returning it records the job succeeded.
        return Result(partial=True, rows_written=n)
```

The read model: on `SHUTDOWN` the attempt is retried by another pod without writing a failed workflow-ledger row (the spent job-attempt increment stands), so prefer to checkpoint (progress state is carried onto the released row) and raise; on `OPERATOR` the job terminalises, so a partial result you return is kept. The distinction is by origin, not by exception type; the row itself is the final arbiter, so an operator cancel that races a deploy still ends the job.

---

## 5. Cancelling scheduled or pending jobs

Cancelling a job that has not yet been dispatched to a worker is immediate. No worker involvement is required:

```python no-exec — not executed: fragment, names bound by an earlier fence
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

The status transitions `pending → cancelled` or `scheduled → cancelled` are applied atomically by `Backend.write_cancel_request`.

---

## 6. Checking cancellation status

After calling `cancel()`, inspect `CancelResult.cancellation_initiated` to determine whether the request did anything:

```python no-exec — not executed: fragment, names bound by an earlier fence
result = await client.cancel(job_id)
if not result.cancellation_initiated:
    # Job was already terminal: nothing to wait for
    print(f"job was already {result.previous_status}")
else:
    # For running jobs, wait for the worker to finish cancelling
    handle = await client.get(job_id, result_adapter=TypeAdapter(None))
    if handle is not None:
        final_row = handle.row  # the row get() just fetched; no second backend read
        # final_row.status will be "cancelled" or "abandoned" once the worker finishes
```

Alternatively, `handle.wait()` blocks until any terminal status is reached and raises `JobFailed` when the status is `cancelled`, `failed`, `crashed`, or `abandoned`:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.exceptions import JobFailed

try:
    await handle.wait(timeout=60.0)
except JobFailed as exc:
    if exc.row.status == "cancelled":
        print("job was cancelled as requested")
```

`wait()` polls Postgres every 0.5 s. It raises `TimeoutError` if no terminal status is reached within the given `timeout`.

---

## 7. `CancelResult` reference

`CancelResult` is a frozen Pydantic model returned by `JobsClient.cancel()` and `JobHandle.cancel()`.

| Field | Type | Description |
|---|---|---|
| `job_id` | `UUID` | The job identifier passed to `cancel()`. |
| `previous_status` | `JobStatus` | The job's status at the time of the first `backend.get()` call, before any write. Subject to TOCTOU: concurrent writes may have changed the status between the read and the `write_cancel_request`. |
| `new_status` | `JobStatus` | The job's status after the cancel write, read back via a second `backend.get()`. |
| `cancellation_initiated` | `bool` | `True` if `write_cancel_request` changed state (the job was not already terminal). `False` if the job was already in a terminal status and the request had no effect. |

---

## 8. Job statuses and cancellation

| Status | Meaning in cancellation context |
|---|---|
| `cancelled` | The job was cancelled successfully via the cooperative or forced path. |
| `abandoned` | A *vanilla* job whose actor did not exit within `cancellation_grace_period + cleanup_grace_period` after an *operator's* cancel request; the worker wrote `abandoned` via `mark_abandoned` (the holder-ignored expiry, and the unheld orphan class whose body exited before the ladder terminalised the row). A workflow node never lands here: its terminal routes through `terminalize_workflow_operator_cancel` and the workflow engine, which settles the row as `cancelled`. Shutdown never writes `abandoned` for anything: an operator-cancelled row the process dies with is terminalised at release with the operator's OWN verdict (`mark_cancelled`, forced - the same fenced write the unwinding consumer races), and an interruption with no operator cancel behind it is always released, never abandoned. |
| `failed` | The job failed before the cancel request was processed. A `cancel()` call on a `failed` job returns `cancellation_initiated=False`. |
| `crashed` | The worker's lock expired and the recovery sweep reclaimed the job. The cancel request, if any, was not processed. |

A cancel request against a job in any terminal status (`succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`) has no effect and returns `cancellation_initiated=False`.

### Why it stopped: the cancel-origin marker

Every terminal cancel write stamps a distinguishing `error_class` on the job row, the same self-describing channel every terminal failure path uses (`DeadlineExceeded`, `WorkerCrashed`, ...). Three cancelled rows read side by side say which actor yielded, which had to be interrupted, and which never ran:

| `error_class` | Terminal write | Meaning |
|---|---|---|
| `CancelledCooperatively` | `mark_cancelled` at `cancel_phase = 1` | The actor observed the request while it was still being asked and stopped cleanly. |
| `CancelledForced` | `mark_cancelled` at `cancel_phase = 2` | The actor did not yield to the request; the worker escalated and `task.cancel()` interrupted it. |
| `CancelAbandoned` | `mark_abandoned` | The actor did not exit within both grace windows; the worker took the row away (status `abandoned`). |
| `CancelledBeforeStart` | `write_cancel_request` / `cancel_where` on a `pending`/`scheduled` row | The job never reached a worker: no attempt exists and no actor hook ran. The bulk path stamps the same marker as the single-job path, so a mass cancellation reads identically to the same jobs cancelled one at a time. |
| `CancelledByCancelledParent` | the workflow sweep: its `cancelled_parent` arm (`REDERIVE_SWEEP_SQL`) on the join row, and root maintenance (`WORKFLOW_ROOT_MAINTAIN_SQL`) on the still-running `__flow__` root row as it converges | A workflow *join* row whose fan-in can never land because one of its parents terminalized `cancelled`: a cancel resolves no edge on any failure policy, so the join can neither fire nor reconcile. The sweep terminalizes the row instead of leaving it (and its run) live forever, and names the parent on the record (`metadata.cancelled_parent` / `metadata.cancelled_step`). Once no live work remains, root maintenance converges the run `cancelled` and stamps the same marker plus a message naming the graph origin on the `__flow__` root row, so the run's own verdict reads as the graph stop it was. **No operator verb produces this marker**: it is the sweep's own resolution of a run the operator may never have touched, and it says the *graph* stopped, not that anyone cancelled this row (or run) by name. |

The marker also lands on the `job_attempts` row for the running-job paths (the attempt history a postmortem queries after retention reclaims the job row) and in the `state_change` event detail. A job cancelled while pending or scheduled additionally keeps its terminal `pending → cancelled` / `scheduled → cancelled` transition on the `job_events` timeline; no cancelled job has an empty timeline. The workflow sweep's `CancelledByCancelledParent` transition writes that same `state_change` row.

A workflow run whose rows carry `CancelledByCancelledParent` is a run the graph could not finish: at least one join parent is cancelled, while any other live parents still finish under their ordinary rules. Once no live work remains, the root derives `cancelled` unless an unabsorbed node failure takes precedence and derives `failed`; in the cancelled case the root row itself carries the marker and the message naming the graph origin, so a caller reading the run gets the cause rather than a reasonless cancel. Root maintenance only finalizes a still-running root, and an operator cancel stamps the root terminal itself, so an operator's marker and reason are never touched by it. The honest next step for the unreachable path is a re-run under a new `run_key` — not a retry, since the cancelled parent is not re-armable.

One shape carries no marker, deliberately: a worker can crash after a cancel was requested but before the protocol finished. The crash-reclaim sweep then honours the in-flight request and lands the row `cancelled` with `error_class = NULL`: none of the request-driven origins above describes that shape (the actor neither yielded nor was interrupted, the ladder never took the row, and the job did run). Read the cause off the attempt row, which says `WorkerCrashed` and names the deadline that fired, and the `state_change` event's `cause` key (`lock_expired` / `heartbeat_timeout`). A `cancelled` row with a NULL marker therefore always means "cancel was in flight when the worker died"; a `crashed` row self-describes with `WorkerCrashed` and the same deadline message on the row itself.


---

## 9. Cancellation and retries

Cancellation does not consume retry budget. Once a job transitions to `cancelled` or `abandoned`, it is immediately terminal and will not be retried, regardless of `max_attempts` or `retry_kind`.

An interruption by shutdown spends the interrupted attempt: the claim's increment is **not** refunded (the attempt started executing, so it counts against `max_attempts`; `interrupt_count` on the row counts the release). A job interrupted on every deploy therefore walks toward `max_attempts` one attempt per deploy; give such jobs `schedule_to_close` (the release never parks a row past it) or checkpoint via progress state. This keeps the attempt epoch monotonic, which is what fences a delayed (zombie) handler's terminal write out of a re-dispatched attempt; the fence itself is the row's `claim_epoch` beside the attempt number (see `01.00.18_02_pre_claim_epoch.sql` for the invariant).

This is distinct from a `TimeoutError` or unhandled exception, both of which go through the normal retry decision logic (`decide_after_failure`) and may reschedule the job if budget remains.

### If the worker dies mid-cancel

A worker that dies during the cancellation protocol leaves the row `running` with the cancel columns set. Two crash recoveries pick it up, and which one owns the row depends on what the row is:

- **Vanilla jobs** — Sweep 1 (`reclaim_expired_locks`, leader) and the worker's own `isolate_self` settle them, the cancel leg first: the row lands `cancelled` keeping its `cancel_phase`/`cancel_requested_at` as the audit trail. Their two grace budgets differ, deliberately. Sweep 1 waits a flat extra 60 s on top of `cancellation_grace_period + cleanup_grace_period`, **measured from `lock_expires_at`** (not from the cancel request), so a merely-slow cancellation is not mistaken for a crash. `isolate_self` applies the cancel branch **immediately** with no grace headroom: it means this worker's own heartbeat connection is gone and it is walking away now, so there is no lock holder left to finish the cooperative protocol — the same deliberate asymmetry [architecture.md](../architecture.md#crash-reclaim-interaction) documents.
- **Workflow nodes** — excluded from both of those legs. A node's terminal belongs to the workflow engine (its `wf_step_ledger` row, its reservation, its completion wake-ups), so the owning recovery is the leader's `wf_cancelled_claims` arm, which settles the node through the same fenced operator-cancel door the cancel ladder uses once the request has outlived `lock_lease + cancellation_grace_period + cleanup_grace_period + 60 s`. It is leader-gated and gated on the backend implementing the workflow sweep surface (`workflow_sweeps_capable`, a class-level constant on `PostgresBackend`); see [architecture.md](../architecture.md#crash-reclaim-interaction).

---

## 10. Observability

Every `JobsClient.cancel()` call increments the `taskq.cancellation.requested` OTel counter exactly once, regardless of whether `cancellation_initiated` is `True` or `False`, and regardless of whether `KeyError` is raised for a missing job.

Each phase transition in the heartbeat loop calls `log_cancel_phase_change()` (structlog) and increments the `taskq.cancellation.phase_transitions` counter with `from_phase` and `to_phase` integer attributes. The four valid transition pairs are:

| `from_phase` | `to_phase` | Trigger |
|---|---|---|
| `0` | `1` | Phase-1 cooperative observation |
| `1` | `2` | Phase-2 forced escalation |
| `2` | `3` | Phase-3 abandonment queued |
| `0` | `2` | PG-observation fast-advance (worker saw `db_phase=2` before its own phase-1) |

The heartbeat tick duration is recorded in the `taskq.heartbeat.tick_duration_seconds` histogram. Consecutive heartbeat failures are exposed as the `taskq.heartbeat.consecutive_failures` observable gauge.

For OTel configuration, exporter setup, and the full list of metrics and log events, see [observability.md](observability.md).

---

## 11. The `on_cancel` hook

Work cut short mid-flight usually holds something that has to be released: an external reservation, a remote session, a caller waiting on a callback. `@actor` accepts an optional `on_cancel` callback for that cleanup, alongside `on_success` and `on_retry_exhausted`:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import actor
from taskq.backend import JobRow


@actor(on_cancel=my_cleanup)
async def provision(payload: Payload, ctx: JobContext[Payload]) -> Result: ...
```

The hook fires when a running job ends `cancelled`: the actor observed the cancellation (cooperatively or under escalation), and the consumer's terminal write moved the row. It receives the terminal `JobRow` and nothing else: a cancelled attempt produced no result.

The contract is the same one the other lifecycle hooks carry:

- **Best-effort**: a raising hook is logged and swallowed; it can never break or change the terminal write it runs beside.
- **Timeout-bounded**: an async hook is abandoned after `on_cancel_timeout` seconds (default `3.0`, the same default the other hooks use); it can never stall the job going terminal.
- **Ordered after the write**: the hook runs once the row is durably `cancelled`, so `job_row.status` reads `cancelled` inside it.

**Boundary: the hook cannot fire for a job cancelled before it ran.** A job cancelled while still `pending` or `scheduled` never enters a worker, so no hook of any kind can run for it, so there is no attempt to clean up after. Bookkeeping on that path stays with whoever issued the cancel. This matters because the cancel an operator issues most often, on a job sitting in the queue, is exactly the one the hook cannot see; cleanup that must happen for every cancellation belongs on the caller's side of the enqueue. Tell the paths apart on the row via the [cancel-origin marker](#why-it-stopped-the-cancel-origin-marker): `CancelledBeforeStart` means no worker was ever involved.

A shutdown interruption is also not a cancel: when `ctx.cancel_origin is CancelOrigin.SHUTDOWN`, the attempt is released back to the fleet (`pending` again; the spent attempt stands, it is not refunded) rather than terminalised, so `on_cancel` does not fire. An operator cancel that races a deploy still wins the row; the job ends `cancelled` and the hook fires.

For in-process embedders: do not stop the worker by cancelling its loop tasks directly. The tracked-exit gate (which keeps the shutdown watchdog armed until actor threads are reaped) lives in the worker's own exit path and never runs on an external cancel. Stop through the worker's shutdown event, the same path a signal takes, and the gate holds. Cancelling the task running `worker_main`/`worker_main_async` itself IS a supported stop path: it raises the worker's shutdown flag, every sibling drains, and the shutdown watchdog bounds the exit exactly as on the signal path, in-flight jobs included: they land interrupted (recoverable), never a phantom cancel.

---

## See also

- [actors.md](actors.md): `JobContext` fields, `@actor` decorator (including `on_cancel`), actor lifecycle
- [jobs-clients.md](jobs-clients.md): `JobsClient`, `JobHandle`, `enqueue()`, `wait()`
- [workers.md](workers.md): heartbeat loop, `WorkerSettings`, grace period configuration
- [retries.md](retries.md): retry policies, `RetryAfter`, `Snooze`
