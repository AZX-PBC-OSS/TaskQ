# Reliability and storage

TaskQ assumes workers die: a process is killed, a host is paused, a deploy
replaces a pod mid-job. Every guarantee below states the assumption it rests on and
the mechanism that makes a violated assumption visible instead of silent.

This page covers cancellation, crash recovery, the reclaim event feed, leases and
heartbeats, shutdown, the watchdog, clock domains, bounded operational reads,
archival and retention, schema evolution, and the observability layout. For
claiming and scheduling, see [dispatch and
scheduling](dispatch-and-scheduling.md).

## Cancellation protocol

Source: `src/taskq/worker/cancel.py`.

Cancellation proceeds through three database phases plus one in-process sentinel:

| Phase | Value | Location | Meaning |
|---|---|---|---|
| `NONE` | 0 | Postgres and in-process | No cancellation requested |
| `COOPERATIVE` | 1 | Postgres and in-process | Cancel requested; the actor's cancel event will be set |
| `FORCED` | 2 | Postgres and in-process | Grace elapsed; the asyncio task is cancelled |
| `ABANDON_PENDING` | 3 | In-process only | Queued for post-transaction abandonment |

`ABANDON_PENDING` is never written to Postgres, which a `cancel_phase BETWEEN 0
AND 2` check constraint enforces.

### Three-phase walkthrough

`CancelController.run_in_tx(conn)` runs inside the heartbeat transaction on every
tick that owes job statements. A truly idle tick skips the poll; held work,
claim-side activity, and unsettled unheld cancellations all keep it running.

**Phase 1, cooperative.** The heartbeat reads this worker's running rows carrying
either `cancel_requested_at` or a workflow node's legacy `metadata.cancel_phase`
mark. On first observing a database phase at or above 1, it sets the actor's
cancel event, records `cancel_observed_at` from the monotonic loop clock, and
raises its local phase to `COOPERATIVE`. There is no database write in this phase.

**Fast advance.** If the database phase is already `FORCED` while the local phase
is lower, the controller advances locally without writing, because another
controller already escalated.

**Phase 2, forced.** Once `cancellation_grace_period` has elapsed since
`cancel_observed_at`, the controller sets `cancel_phase = 2` where it was 1,
inserts a `job_events` row recording the 1 to 2 transition, and delivers the
cancellation through `deliver_first_cancel(active.task)`. The database write
happens before the cancel delivery, with no intervening `await`, and the delivery
is first-delivery-only, so a task already cancelling or done takes no second one.

**Phase 3, abandonment.** Once `cancellation_grace_period + cleanup_grace_period`
has elapsed, the controller marks the job `ABANDON_PENDING` in process and appends
its id to the pending-abandon queue. It does not call `mark_abandoned` here,
because the heartbeat transaction holds an update lock on the row and a separate
pool connection would self-deadlock.

`CancelController.run_post_tx()` runs after the heartbeat transaction commits. It
drains the pending queue and calls `mark_abandoned`, gated on `cancel_phase = 2`,
for unheld entries, and for held entries while the worker runs normally, which is
the holder-ignored expiry. While the shutdown orchestration is active, a held entry
drains as the operator's own verdict instead, through `mark_cancelled`, the same
fenced write the unwinding consumer and the release phase race. The row reads
`cancelled` whichever writer commits, never `abandoned`. Finally the controller
deregisters the job from the active set.

### Consumer skip guard

The consumer skips `mark_cancelled` when `cancel_phase >= ABANDON_PENDING`.
`run_post_tx` owns the terminal write for phase-3 jobs, which prevents a race where
both the consumer and the heartbeat attempt one.

### `CancelController` protocol

```python no-exec - a protocol excerpt; test stubs implement these two methods
@runtime_checkable
class CancelController(Protocol):
    async def run_in_tx(self, conn: asyncpg.Connection) -> None: ...
    async def run_post_tx(self) -> None: ...
```

The production implementation is constructed through
`make_cancel_controller(deps, worker_id, backend)`.

## Crash-reclaim interaction

**Workflow nodes are not the reclaim sweep's to settle when a cancel is in
flight.** The sweep's cancel branch and `isolate_self` both exclude cancel-flagged
workflow node rows: a row with `metadata.flow_id` and a non-null, non-`__flow__`
`step_key`. A node's terminal belongs to the workflow engine, which writes the
`wf_step_ledger` terminal, releases the reservation, and wakes the dependents,
never a generic job row write. The owning recovery is the leader's
`wf_cancelled_claims` branch (`taskq.workflows._sweep.reclaim_cancelled_claims`).
It is leader-gated and gated on the backend implementing the workflow sweep
surface, runs every `sweep_interval` as a drain of `event_writer_batch_size`
candidates, and only picks a node up once its cancel request has outlived the whole
ladder: a lapsed lease or a silent holder past its per-job heartbeat, plus
`cancel_grace + cleanup_grace + 60s`. It then settles the node through the same
fenced operator-cancel path the cancel ladder and shutdown use, so no cancelled
workflow claim falls between the two owners. The isolate path's immediate cancel
branch applies to vanilla rows only, under the same exclusion.

**The same partition governs the generic cancel verbs.** `cancel_where` and
`write_cancel_request` both refuse to touch these rows. The exclusion covers the
`__flow__` root and every graph node that is not an independent
`wf_after_terminal_effect` leaf, so a bulk drain's match set, its target set, and
its review read all carry the predicate, and a single-job cancel raises
`WorkflowCancellationRequiredError` naming the run. That decision is made inside
the existing `prev ... FOR UPDATE` statement, so there is no check-then-write
window. `wf_after_terminal_effect` leaves stay generically cancellable, and so does
a vanilla job carrying a coincidental `metadata.flow_id` with a NULL `step_key`.
Runs are cancelled as runs, through `cancel_workflow_run`, `taskq flows cancel`, or
`POST /api/runs/<id>/cancel`.

**The generic retry verb follows the same partition, with one carve-out.**
`retry_job` refuses a graph node and a `__flow__` root, raising
`WorkflowRetryRequiredError` with the run and the node retry named, and a root
additionally says a new run is the route. The node retry accepts only `failed`
nodes in non-cancelled runs, so other terminal node states and cancelled runs
require a new run. Re-pending a graph node generically would skip the root lock,
the closure reopen, the `failed_parent` clear, the prior-epoch settlement, and the
run-epoch advance, so the node would come back pending while its run still counts
it complete, or the dispatch root-existence fence would refuse it forever. The
`loop.escalation` row is the one row the retry partition does not take from
cancel: the dispatch fence admits it under a terminal run, so a generic re-pend
cannot strand it, and the node retry treats it as non-ordinary.

The cancel phases advance only on the lock-holding worker. If that worker dies
mid-protocol, the reclaim sweep eventually takes the job, after a flat extra 60
seconds on top of `cancel_grace + cleanup_grace`, so a merely slow cancellation is
not mistaken for a crash. What the reclaim does with the in-flight cancel state
puts operator intent first:

- **Cancel branch** (`cancel_phase != 0`, any retry budget): the job lands
  `cancelled`, not `crashed`, because the caller's explicit request is the honest
  terminal label. The row keeps `cancel_phase` and `cancel_requested_at` as the
  audit trail of the honored request, exactly as the worker-honored write does. The
  attempt row still records `outcome='crashed'` with `WorkerCrashed`, because that
  is what happened to the attempt.
- **Retry branch** (`cancel_phase = 0`, retries remaining): the row returns to
  `pending` on its own backoff curve. Its cancel columns were already clean,
  because the cancel branch took every cancel-carrying row, so the next claimant
  never inherits a phase.

An earlier design evaluated the retry budget before `cancel_phase`, so a retryable
job with a cancel in flight went back to pending with its cancel columns wiped and
the operator's request silently lost. Ordering the cancel branch first removes the
re-cancel loop structurally: the cancel branch never re-pends, so no branch of the
sweep can produce a re-pended row carrying cancel columns, and the retry branch
resets columns that are already clean.

`isolate_self`, the worker's own recovery on heartbeat loss, mirrors this ordering
branch for branch. Its one deliberate asymmetry is that it applies the cancel
branch immediately, with no grace headroom, because the isolating worker is leaving
now and no lock holder remains to complete the cooperative protocol.

`isolate_self` also writes the same reclaim event the sweep writes, with
`reason='lock_expired'`, so `poll_reclaim_events` and `watch_reclaims` carry
heartbeat-loss reclaims exactly like leader-sweep reclaims. Its rows' `cause` reads
`isolate_self`, where the sweep's names the deadline that fired (`lock_expired` or
`heartbeat_timeout`). A worker recovering its own jobs after a heartbeat blackout
is a transition a feed consumer must see, or a job that both the row and the
attempt history call finished stays outstanding on every fan-out that keys on the
feed.

VANILLA-only note: the isolate path's cancel branch excludes cancel-flagged
workflow node rows, which settle through the leader's `wf_cancelled_claims`
branch. The attempt row is still the complete heartbeat-loss record, because the
isolate path writes a `job_attempts` row with `error_class='HeartbeatLost'`
whichever branch a job lands on. A `jobs`-table query for `status='crashed'` with
`error_class='HeartbeatLost'` sees only the terminal branch, because a
heartbeat-lost job with retry budget left re-pends to `pending` and keeps whatever
error class the row already had. The admin UI's jobs page reads the same tables.

## The reclaim feed

Delivery is at-least-once, and gap-free under a bounded-transaction assumption,
rather than unconditional. `job_events.id` is a `bigserial` allocated at insert
time, so under concurrent sweep transactions, id order and commit order can
diverge. A transaction holding a lower id can commit after one holding a higher id.
A naive `id > cursor` poll would return the higher-id row, advance the cursor, and
permanently lose the lower-id row once its transaction committed.

Two SQL-only fixes do not close the gap, and the reasons are worth recording so
they are not retried:

- Comparing each row's inserting transaction against `pg_snapshot_xmin` only
  checks whether that row's own transaction is complete. It cannot detect a
  different, still-uncommitted transaction at a lower id, because that row is
  invisible to any plain `SELECT`.
- Treating any hole in the visible id sequence as "possibly forthcoming" fails for
  a structural reason: `job_events` is a shared table written continuously by
  unrelated paths, so some transaction is almost always touching it, and the
  signal is effectively always true. That would stall delivery indefinitely rather
  than only under contention.

`poll_reclaim_events` therefore uses a trailing watermark, also called a visibility
delay. `id` from `nextval` and `occurred_at` from `clock_timestamp()` are stamped
by the same insert statement, so an earlier id has an earlier or equal
`occurred_at`. Only rows older than `RECLAIM_EVENT_VISIBILITY_DELAY` (2 seconds by
default) are returned. By the time a row clears that margin, any transaction that
could have inserted a still-lower id has had at least as long to commit, so it has
either committed and been returned in order, or aborted and is safe to skip.

Co-monotonicity is itself an assumption: the two values come from separate
volatile calls that Postgres does not evaluate atomically across transactions, so
one transaction can in principle stamp a lower id with a later timestamp. The
window is nanosecond scale and no occurrence is known, so the watermark is only as
exact as that non-interleaving assumption.

The stronger assumption is that no `job_events` writer takes longer than the margin
between its insert and its commit. That holds for TaskQ's short single-round-trip
sweeps and terminal writes, and for the batch event writers it is enforced: each
batch is capped at `event_writer_batch_size` rows and its transaction carries a
server-side `statement_timeout` at seven eighths of the margin, so a batch that
cannot fit inside the window is aborted by the server instead of silently blowing
it. A stalled or GC-paused worker holding a transaction open, or a non-batch
writer, could still exceed the margin, which is why the detector below exists.
Consumers must be idempotent and dedupe on `event_id`.

The delay is configurable through
`WorkerSettings.reclaim_event_visibility_delay` and
`TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY`, and per call through
`poll_reclaim_events(..., visibility_delay=...)`. Raise it under heavy sweep
contention or large batches; lower it if latency matters more and writes are known
to be fast.

**Detecting a violation.** A silent failure nobody can see is worse than a slower
one that is visible, so detection is wired in by default. Every
`TaskQ.watch_reclaims()` consumer runs
`PostgresBackend.check_reclaim_visibility_delay_risk` once a minute, far outside
the per-poll path, and logs a `watch-reclaims-visibility-delay-at-risk` warning for
every transaction it finds holding `job_events` open past the margin. The detector
reads `pg_locks` and `pg_stat_activity` and remains available standalone for a
monitoring loop that wants a tighter cadence. It is a proxy signal, not proof: it
cannot see whether the transaction will insert a row before committing, only that
it has held the table open unusually long, so it can both false-positive and
false-negative.

**The general lifecycle feed.** `Backend.poll_job_events` and
`TaskQ.watch_events` run the same cursor protocol over the whole log rather than
the reclaim slice: one forward primary-key page, the same trailing watermark and
held-back ceiling, and a join to `jobs` by primary key only when actors or queues
filter the page. A page reports the raw scan's `next_cursor` and `has_more`, so a
window the filters reject still advances past itself, and a full batch is re-polled
immediately instead of at one page per interval. The reclaim outbox keeps its own
partial-index query and its notification fast wake; the general feed is poll-only
by design, so any number of subscribers share the client's bounded pool behind a
transaction-pooling proxy with no dedicated `LISTEN` connection to leak. The same
risk check runs on this stream's cadence.

### Retention gaps

Event retention deletes by age, and the terminal prune
cascades events away with their job. Both record the highest deleted id in
`job_events_prune_state.pruned_through_id` in the same transaction as the delete. A
resumed or live-tail cursor strictly below that bound has lost events no poll can
refill, so the stream ends with `EventRetentionGapError` rather than skipping to
live. Checking the watermark once before the scan is not enough: a sweep committing
between the check and the scan deletes rows the scan then never sees, and the
consumer advances over the hole with no error. The poll therefore reads the
watermark again after the scan and compares it against the pre-poll cursor,
refusing the page before a single event is delivered or the cursor moves. Both
reads are single-row reads of the prune-state singleton. An explicit replay from
`after_id=0` reads them too, with the watermark at its first read as the baseline,
and an advance above that baseline while the cursor is still 0 ends the stream
instead of skipping silently. A `"latest"` subscriber whose startup snapshot is 0
is gated the same way, because its zero is a subscribed tail, not a replay.

**Worked example: fan-out completion.** A producer fans out N jobs and must fire a
callback when all of them reach a terminal state. Without a reclaim feed, a
`SIGKILL`ed worker leaves those jobs invisible forever: the job is retried or
crashed in SQL, and no application code hears about it. Count the remaining jobs
from the `jobs` table and use the feed as a wake signal, never as the ledger. The
reclaim feed only carries crash-reclaim events, so a consumer that decrements a
counter once per event can never reach zero when a fan-out succeeds cleanly,
because a clean success delivers no event at all:

```python no-exec - fragment; the cursor store, counters, and callback are the application's own
async def track_completions(tq: TaskQ, job_ids: list[JobId]) -> None:
    cursor = await load_reclaim_cursor()  # your own durable store
    wake = asyncio.Event()

    async def drain_feed() -> None:
        nonlocal cursor
        # watch_reclaims is an infinite generator: it ends only by cancellation,
        # so this task runs until the tracker finishes.
        async for evt in tq.watch_reclaims(after_id=cursor):
            cursor = evt.event_id
            await save_reclaim_cursor(cursor)  # persist after processing; a crash
            # before this re-delivers the event, so dedupe on event_id if your
            # recount is not idempotent
            wake.set()  # a reclaim landed; recount now

    feed = asyncio.create_task(drain_feed())
    try:
        while True:
            # Recount, never decrement: this feed carries only crash-reclaim
            # events, so a normal-path completion delivers nothing and a
            # per-event count can never reach zero.
            if await count_unfinished(tq, job_ids) == 0:  # your own query
                await fire_completion_callback()
                return
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(wake.wait(), RECOUNT_INTERVAL)
            wake.clear()
    finally:
        feed.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await feed
```

Terminal states reached on the normal path need no feed at all: the recount sees
them as soon as each job's own terminal write commits, which is why the loop
recounts on a fixed cadence and treats a reclaim event as an early wake.
`watch_reclaims` exists to close the crash gap, where no application code runs. A
producer must only prune `job_events` rows older than every live consumer's
persisted cursor, because rows pruned before a slow consumer reads them are lost to
that consumer.

`TaskQ.watch_reclaims()`'s Postgres `LISTEN` transport wakes on the reclaim
notification for low latency, but a notification-triggered poll can still come up
empty before the event clears the visibility margin. It then retries on a short
bounded cadence until the margin elapses, rather than falling back to a full poll
timeout. Redis-configured `TaskQ` clients use the bounded poll loop instead of
opening an additional Postgres `LISTEN` connection. This is the standard polling
publisher mitigation for the transactional outbox's bigserial ordering hazard; a
fully exact fix would read commit order from the WAL through logical decoding,
which is out of scope.

Two operational notes on the reclaim path:

- The reclaim sweep fires one notification per call that reclaims at least one row
  of either kind. The wake channel therefore means both "new dispatchable work" and
  "something changed on `job_events`", so every crash reclaim wakes every
  subscriber, including pure-dispatch workers. Crashes are rare, so the added cost
  is low, but the channel's meaning is broader than it was.
- Migration `01.00.02_01_pre_job_events_outbox.sql` adds the outbox index with a
  plain `CREATE INDEX`. The build holds a `SHARE` lock on `job_events`, so writes
  queue for the build's duration while reads keep flowing, because `ACCESS SHARE`
  is compatible with `SHARE`. The migration file's frozen header describes an
  exclusive lock blocking all readers and writers; the writer-blocking half is
  right and the reader-blocking half is not. Migration bytes are checksummed, so
  the header stands and this note carries the correction. The operational advice is
  unchanged.

## Leases and heartbeats

A claim writes `locked_by_worker` and `lock_expires_at`, with the lease length from
`lock_lease` (60 seconds by default). The worker's heartbeat loop renews every
claimed job's lease at `heartbeat_interval` and also carries the cancel poll. Both
the renewal and the cancel poll are bounded by `dispatcher_command_timeout`.

Renewals use `FOR UPDATE SKIP LOCKED`, so one job's held row does not stall the
renewal of its siblings, and a lease is renewed only for a row that is still this
worker's running row. An id whose terminal write failed past its retry budget is
disowned: the heartbeat stops renewing it, so lock expiry rather than the process
lifetime bounds how long the row stays orphaned, and the reclaim sweep hands it
back to the fleet.

A per-job `heartbeat_timeout` can be shorter than the fleet lease. The reclaim
sweep enforces it even while the lease is valid, using the same crash-recovery
transitions and the same `reason='lock_expired'` outbox channel with
`cause='heartbeat_timeout'`. A job that outlives the fleet's ability to prove its
holder alive is therefore recovered on its own schedule.

`isolate_self` is the worker's own recovery path. On heartbeat loss it opens a
fresh direct connection and transitions its running rows to `pending`, `crashed`,
or `cancelled` before signalling shutdown, writing `HeartbeatLost` attempt rows.
The loop that keeps every lease alive is the one component that must never die by
exception, which is why its unexpected failures count toward the same isolate
threshold as its transient ones (see [the watchdog
subsystem](#watchdog-subsystem)).

## Shutdown orchestration

Source: `src/taskq/worker/shutdown.py`.

### Phases

The worker uses a four-phase shutdown. Each phase is recorded in
`deps.shutdown_phase` before any per-phase work begins, so health endpoints and
consumers can observe it.

| Phase | Value | Meaning |
|---|---|---|
| `NONE` | 0 | Running normally |
| `DRAINING` | 1 | Stop accepting new dispatch; re-pend locked but unstarted jobs, refunding the attempt |
| `CANCELLING` | 2 | Cooperative cancel of remaining in-flight jobs: set the cancel event and stamp the shutdown origin |
| `FORCING` | 3 | Force-cancel grace: the first delivery of a cancel to each task, plus a phase-2 escalation write per job, which lands only on rows carrying an operator's cancel request |
| `RELEASING` | 4 | Release never-unwound jobs back to the fleet through `mark_interrupted`, with the spent attempt standing. Operator-cancelled jobs are terminalized with the operator's verdict, never `abandoned`. |

The order is fixed: `NONE`, `DRAINING`, `CANCELLING`, `FORCING`, `RELEASING`.

### Signal handling

`install_signal_handlers` registers three handlers:

- **SIGTERM and SIGINT** use a three-signal escalation counter. The first schedules
  the shutdown orchestration, the second fast-advances CANCELLING to FORCING, and
  the third calls `sys.exit(1)`. A platform `SIGKILL` is the hard backstop.
- **SIGHUP** triggers a credential hot reload. Several arriving during a reload
  coalesce into one follow-up reload.
- **SIGUSR2** dumps the live asyncio task stacks for on-demand debugging without an
  image rebuild. It emits one structured record per live task with the name, the
  coroutine qualifier, and await-site frames, plus a raw stderr fallback. No locals
  or payload values are included.

`SIGQUIT` is not registered, because it produces a core dump on Linux. Use `tini`
or `ulimit -c 0` in containers.

### Drain phase

`drain_local_queue_to_pending` issues one bounded-timeout update that clears the
lock on rows where `locked_by_worker` is this worker, `status = 'running'`, and
`started_at IS NULL`: jobs the worker locked in its local queue but never started.
On pool exhaustion or connection error it logs a warning and returns 0, and the
recovery sweep acts as the backstop.

### Orchestration

`orchestrate_shutdown` runs the four phases in order, then closes the leader
connection if TaskQ owns it, and sets the shutdown event. The close is bounded, so
a dead Postgres cannot wedge shutdown. The event is set before the close waits, so
the election loop stops and the worker entry's wait releases, which lets the
dependency exit stack unwind concurrently.

### The no-concurrent-run promise

An interruption release is held back until the interrupted actor has provably
exited. The promise is that no other pod can claim a row while this process might
still run or touch the work.

An async actor proves it by unwinding, with the `CancelledError` propagating
through its frames. A sync `def` actor proves it only when its executor thread
finishes, because cancelling the task cancels the await and never the thread. The
transactional path proves it when its task finishes unwinding the rollback.

The consumer's cancellation branch waits on the tracked exit handles, bounded by
the remaining termination budget and capped by the lease, computed as `lock_lease -
heartbeat - write budget`, because the heartbeat stops at the shutdown event and
the wait must never outlive the lease the reclaim sweep reads. It releases
`pending` with no hold only for a provable exit inside that window. Otherwise the
release is `scheduled` behind the rest of the process's exit window: the
termination deadline plus the watchdog's exit tail, which is check lag plus a
bounded flush plus render slack, because the deadline trip is not instantaneous. An
actor that outlives the window is still released, never stranded.

The exit bound is enforced, not modelled. The shutdown watchdog stays active until
every tracked actor handle is reaped, which gates its disarm in the worker's exit
path. The process therefore either exits cleanly with no live actor, its remaining
lifetime bounded by pool closes that touch no row, or the deadline trip exits it
with the still-running thread under the dedicated
`tracked-actor-outlived-teardown` reason. Without that gate, the clean path stopped
the watchdog and then joined the detached thread in `asyncio.Runner.close()` with a
300 second timeout, and a released row could become claimable while its actor still
ran. A hard exit on every clean path is rejected because TaskQ is a library, and
embedders run the worker in-process, so a hard exit would kill the host's own
cleanup.

The promise is scoped. It holds when the watchdog is enabled, or when the platform
`SIGKILL` lands by `termination_grace_period` plus the exit tail. With
`watchdog_enabled = false` there is no trip to enforce the bound, the hold degrades
to `lock_lease`, and the platform grace must supply the ceiling the watchdog would
have provided.

The timeout path re-pends, and its coverage is narrower by construction. A
`start_to_close` timeout fires while the process is otherwise healthy, so there is
no shutdown deadline to anchor an enforced exit on, and the timeout handler cannot
prove a sync actor's exit the way the interruption release can. It reuses the same
exit-proof machinery before the re-pend: it waits on the job's tracked exit
handles, bounded by the cleanup grace when no shutdown anchors it, and re-pends
with the retry decision's delay only on a provable exit. A sync actor still running
at the window's expiry defers the re-pend behind the release hold, which is a bound
rather than a proof. A sync actor that outlives both the wait and the release
window can still overlap a later re-claim of its retry.

The deadline is enforced against the body, not just the clock. The actor runs in
its own task under a first-completed race with the deadline, and three properties
hold that a bare `wait_for` does not give:

1. The expiry raises its own private `TimeoutError` subclass, so an actor that
   raises its own `TimeoutError` is classified as the actor's failure rather than a
   deadline hit.
2. The deadline wins over the body. A body that catches the expiry's cancellation
   and returns does not succeed past its own time limit: the result is discarded
   and the attempt is a timeout.
3. The deadline is not deferrable. A body whose `finally` awaits cannot hold the
   attempt past the deadline on the autonomous path, and past the deadline plus a
   bounded exit wait on the transactional path. The still-unwinding task is tracked,
   the shutdown watchdog accounts for it, and the re-pend's exit wait reads its
   handle.

The unwind is never re-cancelled. On the autonomous path the body's connections are
its own, so nothing the machinery does can touch them. On the transactional path
the body runs inside a transaction, whose exit answers the deadline's marker with a
rollback on the shared connection, so that path first waits for the unwind before
the marker propagates. That keeps the rollback from colliding with the unwind's own
statement on asyncpg's one-operation-at-a-time guard. A hostile unwind that
outlives the wait proceeds detached, and a rollback collision arriving under the
enforcement's stamp is re-labelled to the truthful timeout outcome with its log
event and metric. A body-caused `InterfaceError` never arrives under the stamp and
keeps its own class on the row.

### The interruption release contract

TaskQ's interruption release rejects the at-least-once overlap other queue
libraries accept when they requeue a job whose worker died mid-run. An
interruption releases with a hold sized to the releaser's own enforced exit, at the
cost of one exit window of latency for an actor that outlives its budget. The
heartbeat continues through the drain, so a slow but alive worker's leases are not
reclaimed out from under it: the warm-shutdown convention of waiting for in-flight
work before exit, kept on the worker's own clock.

## Watchdog subsystem

Source: `src/taskq/worker/_watchdog.py` and `src/taskq/worker/_transient.py`.

The watchdog is an in-worker hang and deadlock detector with four independent
detectors and a terminal force-exit on trip. A wedged process cannot be trusted to
unwind gracefully, so a trip dumps diagnostics and calls `os._exit(EXIT_WATCHDOG)`
with exit code 2 and no further awaits. The supervisor restarts the worker, and the
leader sweep reclaims in-flight jobs on lease expiry, which is the existing,
tested recovery path.

### Detectors

| # | Detector | Mechanism | Location | Trip condition |
|---|---|---|---|---|
| 1 | Shutdown deadline | `ShutdownWatchdog` | Outside the task group | Shutdown still incomplete after `termination_grace_period` |
| 2 | Stale loop ticks | `loop_watchdog_loop` with `LoopLiveness` | Inside the task group | An interval-driven sibling has not ticked within `period * grace_factor`, floored at `watchdog_stale_floor` |
| 3 | Sibling contract | `_make_sibling_spawner` | In the sibling spawner | A sibling returns cleanly while the shutdown event is clear |
| 4 | Event-loop lag | `LoopLagWatchdog` | Daemon thread | The loop has not scheduled a beat within `watchdog_loop_lag_budget` |

Detectors 1 and 4 live outside the task group because, as children, they would be
cancelled by the very sibling crash they exist to catch. `ShutdownWatchdog` parks
on the shutdown event and is active only during shutdown. `LoopLagWatchdog` runs on
a daemon thread because a fully blocked event loop cannot run an in-loop detector,
and `asyncio.all_tasks` is not thread-safe.

### Trip behavior

`trip(detector, reason)` is the terminal path for detectors 1, 2, and 3:

1. Increment `taskq.worker.watchdog_trips_total`, labelled by detector.
2. Emit a critical structured log record.
3. Dump the task stacks, one record per live task.
4. Flush stdout and stderr.
5. Flush metrics on a daemon thread with a 2 second join deadline, so a hung
   collector costs at most 2 seconds.
6. Call `os._exit(EXIT_WATCHDOG)`.

Detector 4 follows the same pattern but inlines the dump with
`faulthandler.dump_traceback`, because it runs off-loop.

### Task-stack dump

`dump_task_stacks(reason, *, detector, tasks)` is the single implementation behind
four callers: the trip dump, the `SIGUSR2` handler, the `/tasks` health endpoint
when enabled, and the straggler logger that names still-alive siblings during
shutdown. Each call emits one structured record per live task with the task name,
the coroutine qualifier, and await-site frames as `file:line`, plus a raw stderr
fallback so the dump survives a broken logging pipeline. No locals or payload
values are included.

### `LoopLiveness`

`LoopLiveness` is the per-loop monotonic tick registry used by detector 2.
Interval-driven loops call `tick(name, period=...)` once per iteration, and the
staleness budget is `period * grace_factor` with a 10 second minimum floor, so tiny
test intervals cannot false-trip under load. Event-driven loops that never tick,
such as the notify listener, consumers, and the reload coordinator, are not
tracked; detectors 1, 3, and 4 cover them.

Gated loops, such as the leadership watchdog, call `forget(name)` when their gate
closes, so a legitimately stopped loop does not trip, and they re-register on the
next tick. Ages are read from the lag watchdog's daemon thread while the event loop
mutates the tick table, so a lock guards all access, with the order always liveness
lock before tick-age cache lock.

### `ShutdownWatchdog`

It parks on the shutdown event and, once set, counts down
`termination_grace_period`, which makes that setting enforceable rather than
validation-only. While counting, it logs one `shutdown-watchdog-armed` record with
the deadline and the dump threshold, and logs straggler dumps every
`watchdog_dump_interval` once shutdown has consumed at least
`watchdog_dump_after_fraction` of its budget, which defaults to the back half. A
drain in its front half is within expectations and stays quiet. On the deadline it
trips with reason `shutdown-deadline`; on a clean exit it is cancelled and records
`shutdown_duration_seconds`.

The deadline is anchored on the first shutdown signal rather than on the shutdown
event, because orchestration spends the cancel and cleanup graces before the event
is set, and anchoring on the event would double-count them.

### `LoopLagWatchdog`

A daemon thread that measures event-loop scheduling lag. It arms after
`watchdog_loop_lag_startup_grace` seconds or the first liveness tick, whichever
comes first, so import-heavy startup and DI bootstrap cannot trip it. On each poll
at `watchdog_check_interval` it checks whether it is armed, computes lag from the
last beat, and either trips inline or schedules the next beat on the loop. If the
loop is closed, the thread exits cleanly. The thread catches `BaseException` and
logs loudly, because a dead watchdog thread takes detector 4 with it and leaves the
worker unprotected.

### Stale-tick sweep

`loop_watchdog_loop` runs inside the task group and, every
`watchdog_check_interval`, reads the tick ages and the stale set, then trips if any
loop is stale. Loops that are deliberately parked have no cadence and are not
tracked.

### Sibling-contract check

The check lives in the sibling spawner. Siblings are long-lived loops that should
only exit on shutdown, so a clean return while the shutdown event is clear is a
contract violation. The violation is re-raised, which propagates into the task
group and tears the worker down, and the other detectors ensure the process exits.

### Transient error handling

Every long-lived worker loop that awaits Postgres treats the same set of errors as
"Postgres is having a moment; log and retry next tick". `TRANSIENT_PG_ERRORS` is
the single tuple that defines the set:

- `TimeoutError` for client-side deadlines
- `PostgresConnectionError` for a lost connection
- `InterfaceError` and `OSError` for an unusable connection or dead socket
- `QueryCanceledError` for a server-side command timeout
- `AdminShutdownError` for `57P01`, a restart or shutdown
- `CannotConnectNowError` for `57P03`, crash recovery
- `TooManyConnectionsError` for `53300`, a saturated server
- `DeadlockDetectedError` and `SerializationError` for `40P01` and `40001`
- `IdleSessionTimeoutError` and `IdleInTransactionSessionTimeoutError`

Auth failures such as `InvalidPasswordError` are deliberately excluded: they are
not transient for a static DSN and must not retry silently.

`UnexpectedLoopErrorGuard` is the per-loop backstop for errors outside that set. It
tolerates isolated surprises with a loud, alertable record per occurrence, and
re-raises after `max_consecutive` unexpected errors, 5 by default, so a permanent
fault kills the worker deliberately instead of retrying forever into a zombie. Only
a fully successful work iteration resets the streak, so an idle or
transiently-failing iteration does not buy the fault more time.

The heartbeat loop is the deliberate exception. Its unexpected failures count
toward the same `max_heartbeat_failures` isolate threshold as its transient
failures, with one ledger and one reset-on-success rule. The guard's exit is fatal
by design, and the loop that keeps every lease alive must never die by exception,
while `isolate_self` proactively transitions the running rows on a fresh
connection. The lease arithmetic is also sized against that one threshold: the
renewal gate's floor is `(max_heartbeat_failures + 1)` failed beats, so a second
budget would desynchronize the isolate decision from the floor the `lock_lease`
invariant enforces.

### Watchdog settings

| Setting | Default | Description |
|---|---|---|
| `watchdog_enabled` | `True` | Master switch for all four detectors |
| `watchdog_loop_lag_budget` | 30s | How long the event loop may go without scheduling before detector 4 trips |
| `watchdog_loop_lag_startup_grace` | 30s | Grace before detector 4 arms |
| `watchdog_tick_grace_factor` | 5.0 | Multiplier on a loop's period before its tick is stale |
| `watchdog_stale_floor` | 10s | Minimum staleness budget for any loop |
| `watchdog_dump_interval` | 5s | Interval between straggler logs during shutdown |
| `watchdog_dump_after_fraction` | 0.5 | Fraction of the shutdown deadline before straggler dumps begin |
| `watchdog_check_interval` | 1s | Poll cadence for the stale-tick sweep and the lag thread |

A load-time invariant checks that `dispatcher_command_timeout + loop_period` fits
inside the staleness budget, `max(period * grace_factor, stale_floor)`, for every
bounded loop, so a timeout-capped iteration cannot false-trip on a healthy worker.

### Relationship to the worker lifecycle

- **Leader loops** (election, sweeps, cron, scheduled wake) tick the liveness
  registry once per iteration. The command-timeout invariant ensures a stalled
  Postgres errors the loop instead of hanging past the budget.
- **The heartbeat loop** ticks the registry, and its cancel poll and lock renewal
  are bounded by `dispatcher_command_timeout`.
- **The notify listener** is exempt from the stale-tick detector. Its cadence
  tracks I/O rather than progress, it returns early on legitimate paths, and its
  reconnect backoff would otherwise trip during exactly the outage it exists to
  survive. Detectors 1, 3, and 4 cover it.
- **The producer loop** ticks the registry with its poll interval as the period.
- **Consumers** are event-driven and not tracked by detector 2; detector 4 and the
  sibling contract cover them.
- **`ShutdownWatchdog`** works with the orchestrator, which runs the four phases
  while the watchdog ensures the total wall clock does not exceed
  `termination_grace_period`.

## Clock domains

TaskQ runs two independent clocks: the Postgres server clock, through
`clock_timestamp()` and `now()` in SQL, and each process's Python wall clock, the
injectable `Clock` in `src/taskq/backend/clock.py`. Divergence from NTP drift or a
paused VM is a production reality, so the rule is one arbiter per predicate: the
store that owns the row also owns the time the row is compared against.

- Every skew-sensitive timestamp decision lives in the SQL statement that owns its
  predicate: lease and liveness writes and expiry checks, sweep and dispatch gates,
  retry and retry-after guards, rate-limit window predicates and token epoch math,
  and the cron due check, catch-up cutoff, and beyond-window recompute.
- The retry path is single-arbiter end to end. `mark_failed_or_retry` takes a
  delay, and the backend derives `scheduled_at`, the resulting status, and the
  `schedule_to_close` deadline outcome from its own clock in one statement. The
  Python `RetryClassifier` decides retry kind and backoff only, and takes no
  deadline and no clock input.
- Rate-limit Lua scripts read Redis `TIME` rather than a client timestamp, so a
  multi-node fleet shares one clock. The in-memory limiters keep their injected
  clock, because a single process is a single domain.
- `create_schedule` and `converge_schedule` seed `next_fire_at` from the backend's
  own clock, so application to database skew does not shift the first fire. Timing
  updates lock the row, read `clock_timestamp()`, and recompute atomically only
  when the effective tuple changed.
- `JobFilter`-driven admin reads and the progress feed are not predicates. Ephemeral
  progress events carry a timestamp from the publishing process, are ordered by
  `seq`, are never persisted, and are never compared, so skew only makes the
  displayed progress time disagree with `job_events.occurred_at`.
- One residual mixes domains by design: `SingletonCollisionError.retry_after`
  subtracts a Python now from a server-read `schedule_to_close` to steer a caller's
  retry timing. It is advisory metadata and is never stored or compared.

## Operational reads

Three bounded reads answer "what is happening right now" without paging a single
row: `queue_summary`, `list_workers`, and `dead_letter_summary`. They exist so a
dashboard never composes them from `list_jobs` pages, which is unbounded work taken
at different instants. Their DTOs (`QueueSummary`, `QueueDepthSummary`,
`WorkerFleetSummary`, `WorkerInfo`, and `DeadLetterSummary`) are frozen slotted
dataclasses defined beside the protocol and beside the dead-letter vocabulary, and
re-exported identically from `taskq`, `taskq.types`, and `taskq.backend`.

Each read keeps the same properties:

- **One snapshot.** `queue_summary` and `list_workers` run in a single repeatable
  read-only transaction, so totals, the page, and the liveness classification
  describe one server-clock instant. `dead_letter_summary` answers depth and oldest
  age in one statement. In `queue_summary`, every live status (pending,
  scheduled, and running) is attributed to its effective routing queue (durable
  override, then actor assignment for an unpinned re-pended row, then placement
  label), so one queue row's counts describe the same routing population.
- **Bounded by live state, never by history.** No statement reads a terminal job, an
  archived row, or an attempt. The reads walk the per-status partial indexes, the
  worker liveness index, the running-by-worker index, the one-row leader primary
  key, and the open dead-letter index. Growing the terminal population by an order
  of magnitude changes only table size.
- **A page cap that reports itself.** `limit`, and `sample_cap` for dead-letter
  depth, is the row budget, and each read fetches at most one row past it so
  `truncated` distinguishes "exactly at the cap" from "more than the cap" without
  materializing the rest. Fleet-wide counts describe the whole fleet, not the page.
- **Validated before the pool is touched.** A non-positive `limit`,
  `liveness_seconds`, or `sample_cap`, or a non-finite or non-positive `timeout`,
  raises `ValueError` from both backends identically, so a bad dashboard request
  costs no connection checkout. `timeout` bounds pool acquisition and is armed as a
  transaction-local `statement_timeout`.
- **Absence is a value, never a zero.** `oldest_due_age_seconds` and
  `oldest_open_age_seconds` are `None` when nothing is due or open, so "nothing is
  late" stays distinguishable from "nothing is one second late".

`InMemoryBackend` mirrors `queue_summary` and `dead_letter_summary` exactly, with
the same live-status set, the same due and expiry predicates against its injected
clock, the same paused-first page and truncation, and the same open-episode
saturation. `list_workers` is the deliberate exception: it has no worker registry,
and fabricating an empty fleet would read as "no workers are registered" for a
healthy fleet, so it validates the bounds and raises `NotImplementedError`.

`dead_letter_summary` degrades to `installed=False` only for a schema it can
positively identify as a pre-`01.00.48` installation. An unmigrated or unrelated
schema, or a post-`01.00.48` schema whose table has gone missing, re-raises the
driver error so the client keeps translating it to `SchemaNotMigratedError` with
the cause attached: a broken schema must not look like a healthy empty queue.

## Descendant liveness

`has_active_descendants(root_job_id)` answers one question for root-tree progress
streaming: does any job in that root's tree still owe work? A descendant is a hot
job row whose library-stamped `metadata["root_job_id"]` names the root and whose
status is pending, scheduled, or running. The root row never carries the marker, so
a live root alone is not a live descendant, and terminal or archived descendants
never count, so `False` means the tree is at rest and a stream whose root has
terminated may close.

On Postgres the check is one existence read with `LIMIT 1`, inside a read-only
transaction with the caller's timeout armed as a transaction-local
`statement_timeout`. The query repeats the partial predicate of
`jobs_active_root_descendants_idx` from migration `01.00.54_01`, which keys the
metadata expression over hot rows that carry a root marker, have not finished, and
hold a rendered job id's 36 bytes, so the equality is an index condition and the
cost is bounded by the live tree. The byte-length bound is redundant for the
result, since a value equal to a 36-byte job id is itself 36 bytes, and it keeps an
oversized pre-lineage string under the reserved key from blocking the online index
build. The rendered statement lives in `SqlTemplates.has_active_descendants`, and
the helper that runs it accepts any checkout pool, so the FastAPI progress bridge
runs the identical statement and timeout guard from its own bounded pool.

`InMemoryBackend` applies the same conditions to its job store and reads the same
active status set the SQL renders. Archived rows are never candidates, because the
mirror keeps them in a separate tier. Both backends validate the deadline
identically before touching a connection.

The marker participates in lineage only as canonical lowercase UUID text, the one
rendering every TaskQ stamp stores and the one the read's text equality matches.
`taskq._ids.canonical_job_id` parses that form once for both lineage resolution and
the in-memory read, so a pre-lineage row holding another UUID-parseable rendering,
such as uppercase, hyphenless, or braced, is consistently non-lineage on both: a
parentless pre-lineage row starts its own tree, a legacy child with a parent id
leaves its root unknown, and the read reports no descendant instead of the parser
and the stream disagreeing about the same row.

## Archival and retention

Retention is two sweeps. Prune moves terminal jobs from `jobs` to `jobs_archive`
once their per-status retention has elapsed, in batches of 10,000 rows with an
atomic move and delete per batch. Archive expiry then hard-deletes archived rows
once `expire_at` has passed, which is `archived_at + archive_retention_period` with
a one-year default.

`job_events` rows are not archived: they are deleted by cascade when their parent
job is pruned, and the event-retention sweep deletes them by age as well. The
`job_events_prune_state` watermark records the highest deleted id, which is what
lets a lagging stream fail loudly. See [retention
gaps](#retention-gaps).

`dead_letter_entries` follows its own rule: a closed episode is pruned once it is
older than `TASKQ_DLQ_CLOSED_RETENTION_PERIOD`, 90 days by default, and an open
episode is never age-deleted.

## Migrations and schema evolution

The runner discovers the bundled `*.sql` files in version and phase order, applies
what the schema ledger does not record, and stores a SHA-256 of the rendered SQL
for each. A recorded checksum that no longer matches refuses the run before any
statement executes, which is what makes shipped migrations immutable in practice.

`pre` migrations are additive and safe while old workers run. `post` migrations are
applied once, by hand, after the last worker is on the new release, and that is
where a destructive change ships. Migrations that cannot run in a transaction
declare `-- taskq:no-transaction`, which is what allows `CREATE INDEX
CONCURRENTLY` and `DROP INDEX CONCURRENTLY`.

The [migration notes](../guides/upgrading/migrations.md) cover the lock profile of
each recent round, the recovery steps, and the version-specific rollout order.

## Observability architecture

Source: `src/taskq/obs/`.

### Span layout

```text
PRODUCER span: "enqueue <actor>" (SpanKind.PRODUCER)
  → trace_id + span_id stored on the jobs row at enqueue

DISPATCH span: "dispatch" (SpanKind.INTERNAL)
  → wraps the dispatch_batch SQL call

CONSUMER span: "process <actor>" (SpanKind.CONSUMER)
  → linked to the PRODUCER span via trace_id/span_id from the job row
  → wraps the full actor execution (payload validation → terminal write)
```

The consumer span is linked to the producer span rather than being its child,
which matches messaging conventions: the producer and consumer are separate traces
that happen to be causally related.

### Metric names

| Metric | Kind | Description |
|---|---|---|
| `taskq.dispatch.duration` | Histogram | SQL latency of the dispatch statement |
| `messaging.process.duration` | Histogram | Full actor execution duration |
| `messaging.client.consumed.messages` | Counter | Completed jobs by actor, queue, and outcome |
| `taskq.backpressure.errors` | Counter | Enqueue backpressure rejections by actor and kind: `max_pending` and `max_pending_lock_timeout` |
| `taskq.deadline_exceeded_sweep.jobs_failed` | Counter | Jobs failed by the deadline sweep |
| `taskq.cancellation.requested` | Counter | Bumped once per cancel call, whatever the outcome |
| `taskq.cancellation.phase_transitions` | Counter | Cancel phase changes |
| `taskq.notify.received` | Counter | Notification callbacks from asyncpg |
| `taskq.notify.reconnects` | Counter | Notify connection reconnects |
| `taskq.notify.connected` | Observable gauge | 1 while the notify listener is healthy |
| `taskq.notify.cancel_received` | Counter | Cancel notifications delivered to this worker |
| `taskq.maintenance_leader.is_leader` | Observable gauge | 1 on the elected pod |
| `taskq.worker.watchdog_trips_total` | Counter | Watchdog trips that led to a force-exit, by detector |
| `taskq.worker.loop_tick_age_seconds` | Observable gauge | Seconds since each interval-driven loop ticked |
| `taskq.worker.shutdown_duration_seconds` | Histogram | Wall-clock seconds from the first shutdown signal to a clean exit |
| `taskq.worker.loop_unexpected_errors_total` | Counter | Unexpected errors tolerated by a long-lived loop's backstop, by loop |

The table is illustrative rather than exhaustive; the codebase defines more than
25 instruments. For the full list, see `src/taskq/obs/_otel.py` and the worker
observability modules.

### Log context

`bind_job_context` adds `job_id`, `actor`, `queue`, `attempt`, `identity_key`, and
`trace_id` to the structlog context for the duration of a job execution, so every
log line emitted inside an actor or consumer path carries them. The `queue` value
is the recorded placement label (`jobs.queue`), not a durable `queue_override`
target.

### Vendor-neutral by design

TaskQ never imports Sentry, Datadog, PostHog, or Application Insights SDKs. All
observability goes out through OTLP, so you point
`OTEL_EXPORTER_OTLP_ENDPOINT` at whichever collector is in your stack.

## Platform primitives

Source: `src/taskq/backend/_pg_capabilities.py`,
`src/taskq/worker/_isolate_child.py`, `src/taskq/_json.py`, and
`src/taskq/obs/_redact_exc.py`.

### PostgreSQL 18.6 or newer

The minimum supported server is PostgreSQL 18.6: `MIN_PG_VERSION_NUM` is `180006`,
and `require_supported_pg` rejects anything older with
`UnsupportedPostgresVersionError` naming the detected version, so a client, a
worker, or `taskq migrate` fails at startup rather than on a later syntax error.
The minimum is a patch level because the cancel and terminal paths read pre-update
rows, which PostgreSQL reports correctly from 18.6 on. The bundled migrations use
PostgreSQL 18 SQL: native `uuidv7()` column defaults, storage and autovacuum
settings on the high-churn tables, and the query plans the dispatch statement
relies on.

Pools are checked at startup and after credential rotation, and the worker records
the worker pool's answer on its backend. The check prefers asyncpg's startup
metadata and falls back to a `server_version_num` read behind a transaction-mode
pooler or when the metadata is unusable. It yields `PgCapabilities` with
`server_version_num`, `major`, `minor`, `version_text`, and
`supports_on_conflict_do_select`. The one capability so far is PostgreSQL 19's
`ON CONFLICT ... DO SELECT`, which resolves an upsert and reads the surviving row
in one statement. On 18.x, and behind a declared transaction-mode pooler where a
cached statement must not cross a server remap, the backend keeps the two-step
path, so one binary runs on both majors.

### Process isolation: `@actor(isolate=True)`

A plain `def` actor runs on the worker's event loop through `asyncio.to_thread`. It
cannot be killed, so `start_to_close` frees the slot while the thread runs on.
`@actor(isolate=True)` moves the attempt into the worker's pre-warmed child process
pool instead, which is what buys a hard kill: expiry, forced cancellation,
recycling, and shutdown terminate the child's whole process group with `SIGTERM`
and then `SIGKILL` after `TASKQ_ISOLATE_KILL_GRACE`, 2 seconds by default.

It is deliberately restrictive. The handler must be a top-level importable
`def handler(payload)`, and `async def`, `JobContext`, DI dependencies, lambdas,
local closures, and `__main__` functions are rejected with `ValueError`.

The process boundary is also a state boundary. The child is a fresh interpreter
that re-imports the actor's module, so it inherits none of the parent's live
objects such as clients, circuit breakers, counters, or cached state, and receives
only the payload. It evaluates `non_retryable_exceptions`,
`BUILTIN_NON_RETRYABLE_EXCEPTIONS`, and `retry_classifier` against the live
exception, then hands the parent a scrubbed, framed `IsolatedActorError` carrying
that judged outcome. A mid-flight child crash surfaces as
`IsolatedProcessCrashedError`, bypasses the classifier, and falls back to the
actor's static retry policy. Payload crossing the boundary is size-bounded with
`IsolatedPayloadTooLargeError`, which is terminal. Result encoding enforces the
persisted-result cap with `ResultTooLarge`, also terminal, and parent-side result
validation raises `IsolatedResultValidationError`.

### JSON and secret redaction

Serialization and redaction are library primitives, never hand-rolled.
`taskq._json` is the only JSON path: it uses `meteorjson` for encoding with an
explicit standard-library parser for the strict duplicate-key rejection meteorjson
does not provide, and every payload, result, metadata, and progress write goes
through it, so NUL rejection, lone-surrogate sanitization, and UUID and datetime
encoding have exactly one implementation.

Redaction is `tors`, called from `taskq.obs._redact_exc` for exception messages and
telemetry-bound tracebacks. Spans and logs receive the scrubbed message and
stacktrace, and worker `ErrorInfo` durable `error_message` rows are scrubbed too
(credentials masked and `DETAIL:` dropped, then NUL-escaped, from the one
rendering every channel shares). The durable `error_traceback` is a separate
surface: it strips rejected validation inputs and masks credentials, and for
ordinary in-process failures deliberately keeps Postgres `DETAIL:` row values
inside the database trust boundary (a failure raised inside an isolated actor
process ships its traceback across the process boundary already `DETAIL:`-dropped).
The credential mask is unconditional. Durable messages and telemetry-bound
tracebacks drop `DETAIL:`; ordinary in-process durable tracebacks retain it. Do
not treat stored tracebacks as free of row values.

The pre-existing workflow terminal path is distinct from the worker `ErrorInfo`
contract: `finalize_node` passes the message and traceback separately through
`redact_capture`, then slices the terminal message to the fixed 500-character
`MESSAGE_TERMINAL_MAX` with no remainder marker and no NUL escaping.

On scrubbed surfaces, `scrub_secrets` rewrites recognized vendor secret material
and marker-scoped JWTs into short correlation tokens, and the canonical
`scrub_log_text` chain masks URI and libpq credentials, authorization headers
(including strict fail-closed handling for schemes such as Digest, Hawk, ApiKey,
and AWS4), API-key and cookie header values, OAuth token fields, and presigned
URL signatures, and drops Postgres `DETAIL:` lines. The credential-masking stages
are unconditional, so a library update that adds a secret family is picked up
without a Python prefilter;
only the `DETAIL` drop is toggled by `TASKQ_EXCEPTION_REDACTION_ENABLED`. Scrubbed
message text is then bounded at `TASKQ_EXCEPTION_MESSAGE_MAX_CHARS`, 2000 by
default, with an explicit truncation marker.
