# Architecture Reference

Internal architecture reference for TaskQ. Covers component topology,
the backend protocol, state machine, dispatch mechanics, DI engine, cancellation
protocol, leader election, NOTIFY wiring, shutdown orchestration, watchdog hang
detection, transient error handling, rate limiting, batch subsystem, schema
design, and observability.

This document is useful both for contributors working on TaskQ internals and
for users who want to understand the system's correctness guarantees before
relying on it in production.

Related docs: [api-reference/testing.md](api-reference/testing.md), [index.md](index.md),
[guides/workers.md](guides/workers.md), [guides/actors.md](guides/actors.md), [guides/rate-limiting.md](guides/rate-limiting.md).

---

## High-Level Component Diagram

```
                   ┌─────────────┐
                   │ JobsClient  │
                   └──────┬──────┘
                          │ enqueue()
                          ▼
┌──────────────────────────────────────────┐
│              Backend (Protocol)          │
│   PostgresBackend / InMemoryBackend      │
└──────────────┬───────────────────────────┘
               │ asyncpg
               ▼
          ┌──────────┐
          │ Postgres │
          └──────────┘
               ▲
               │ LISTEN / NOTIFY
               │
┌──────────────────────────────────────────────────────────┐
│                     Worker TaskGroup                     │
│                                                          │
│  ┌───────────────┐   ┌───────────────┐                  │
│  │  HeartbeatLoop │   │ NotifyListener │                  │
│  │  (cancel-poll, │   │ (wake/events) │                  │
│  │   lock renewal)│   └───────┬────────┘                 │
│  └───────────────┘           │ asyncio.Event             │
│                               ▼                          │
│  ┌───────────────┐   ┌───────────────────────────────┐   │
│  │ MaintenanceLeader │   │     ProducerLoop             │   │
│  │ (row lease,    │   │  dispatch_batch() →           │   │
│  │  sweeps, cron) │   │  ConsumerLoop × N             │   │
│  └───────────────┘   └───────────────────────────────┘   │
│                                                          │
│  ┌────────────────────────────────────────────────────┐  │
│  │ Watchdog (det. 2: stale-tick, det. 3: sibling)     │  │
│  └────────────────────────────────────────────────────┘  │
│  ┌───────────────┐                                       │
│  │  DrainMonitor  │  (until-idle only)                  │
│  │  count_active  │                                       │
│  │  _jobs() →     │                                       │
│  │  shutdown      │                                       │
│  └───────────────┘                                       │
└──────────────────────────────────────────────────────────┘
               ▲
               │ FastAPI routes
               │
          ┌──────────┐
          │ Admin UI │
          └──────────┘

  Outside TaskGroup (not cancelled by sibling crashes):
    ShutdownWatchdog (det. 1)    LoopLagWatchdog (det. 4, daemon thread)
    SIGUSR2 → dump_task_stacks()
```

The `Backend` protocol is the single abstraction layer. `PostgresBackend` wires to
Postgres via asyncpg; `InMemoryBackend` holds all state in Python dicts and is used
exclusively in tests.

The watchdog subsystem runs both inside and outside the worker's `TaskGroup`.
The stale-tick sweep (detector 2) and sibling-contract check (detector 3) are
TaskGroup children. `ShutdownWatchdog` (detector 1) and `LoopLagWatchdog`
(detector 4, daemon thread) live outside the TaskGroup so a sibling crash
cannot cancel the very watchdog that catches it. See
[Watchdog Subsystem](#watchdog-subsystem) below.

---

## Backend Protocol

Defined in `src/taskq/backend/_protocol.py`.

### Protocol declaration

```python no-exec — not executed: fragment, names bound by an earlier fence
@runtime_checkable
class Backend(Protocol):
    BACKEND_PROTOCOL_VERSION: ClassVar[int]
    supports_transactional_simulation: ClassVar[bool]

    # Enqueue
    async def enqueue(self, args: EnqueueArgs) -> JobRow: ...
    async def enqueue_batch(
        self, args_list: list[EnqueueArgs], *, connection=None
    ) -> list[JobRow]: ...  # one JobRow per item; idempotency collisions return existing row
    async def enqueue_batch_fast(
        self, args_list: list[EnqueueArgs], *, connection=None
    ) -> int: ...  # COPY FROM; returns inserted count; no ON CONFLICT, no RETURNING
    async def enqueue_with_conn(self, conn, args: EnqueueArgs) -> JobRow: ...

    # Dispatch
    # never claims a paused queue; each claimed row projects its claim-time
    # routing queue into JobRow.claimed_routing_queue
    async def dispatch_batch(
        self, worker_id: UUID, queues: list[str], limit: int, lock_lease: timedelta
    ) -> list[JobRow]: ...

    # Heartbeat
    async def heartbeat_jobs(
        self, worker_id: UUID, lock_lease: timedelta, *, disowned: Collection[UUID] = ()
    ) -> int: ...
    async def extend_reservation_leases(
        self, worker_id: UUID, lock_lease: timedelta, *, disowned: Collection[UUID] = ()
    ) -> int: ...

    # Terminal writes
    async def mark_succeeded(
        self,
        job_id: JobId,
        worker_id: UUID,
        result: dict | None = None,
        progress_seq: int = 0,
        progress_state: dict | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> bool: ...  # result OR result_bytes (its taskq._json.dumps encoding); never both
    async def mark_succeeded_with_conn(
        self,
        conn,
        job_id: JobId,
        worker_id: UUID,
        result: dict | None = None,
        progress_seq: int = 0,
        progress_state: dict | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> bool: ...
    async def mark_failed_or_retry(
        self,
        job_id: JobId,
        worker_id: UUID,
        error_info: ErrorInfo,
        retry_delay: timedelta | None,
        progress_seq: int = 0,
        progress_state: dict | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow: ...
    async def mark_cancelled(
        self,
        job_id: JobId,
        worker_id: UUID,
        progress_seq: int = 0,
        progress_state: dict | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> bool: ...
    async def write_cancel_escalation(
        self,
        job_id: JobId,
        worker_id: UUID,
        phase: Literal[2],
    ) -> bool: ...
    async def mark_abandoned(
        self,
        job_id: JobId,
        progress_seq: int = 0,
        progress_state: dict | None = None,
    ) -> bool: ...
    async def mark_snoozed(
        self,
        job_id: JobId,
        worker_id: UUID,
        delay: timedelta,
        *,
        metadata_update: dict | None = None,
        progress_seq: int = 0,
        progress_state: dict | None = None,
        outcome: SnoozeOutcome = "snoozed",
        attempt: int | None = None,
        claim_epoch: int | None = None,
        denial_reason: DenialReason = "capacity",
    ) -> Literal["scheduled", "failed", "noop"]: ...
    async def mark_retry_after(
        self,
        job_id: JobId,
        worker_id: UUID,
        delay: timedelta,
        *,
        consume_budget: bool = True,
        progress_seq: int = 0,
        progress_state: dict | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> Literal["scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"]: ...

    # Attempt history
    async def write_attempt(self, attempt: AttemptRow) -> None: ...
    async def get_attempts(self, job_id: JobId) -> list[AttemptRow]: ...
    async def get_events(self, job_id: JobId) -> list[EventRow]: ...

    async def poll_reclaim_events(
        self,
        after_id: int,
        limit: int = 100,
        *,
        visibility_delay: timedelta | None = None,
    ) -> list[EventRow]: ...  # durable cursor for crash-reclaim events; visibility-delay filter

    # Event cursor (the general lifecycle feed; retention gaps are the
    # stream layer's gate, not the poll's)
    async def poll_job_events(
        self,
        after_id: int,
        *,
        kinds: Sequence[str] | None = None,
        actors: Sequence[str] | None = None,
        queues: Sequence[str] | None = None,
        job_ids: Sequence[UUID | str] | UUID | str | None = None,
        limit: int = 100,
        visibility_delay: timedelta | None = None,
    ) -> EventBatch: ...  # one bounded forward page; jobs joined only for actor/queue filters
    async def latest_event_id(
        self,
        *,
        visibility_delay: timedelta | None = None,
    ) -> int: ...  # startup watermark: GREATEST(newest id older than the margin and below the lowest held-back row, pruned_through_id)

    # Cancel signals
    async def write_cancel_request(self, job_id: JobId, reason: str | None) -> bool: ...
    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None,
        *,
        max_affected: int | None = None,
    ) -> BulkCancelResult: ...
    # The bounded review twin of cancel_where: the ids the write would act on.
    async def list_cancel_candidates(
        self,
        filter: JobFilter,
        *,
        limit: int,
    ) -> tuple[UUID, ...]: ...
    async def poll_cancel_flags(self, worker_id: UUID) -> list[CancelFlag]: ...

    # Admin operations
    # retry_job refuses a workflow graph node or `__flow__` root with
    # WorkflowRetryRequiredError. Failed nodes in non-cancelled runs use
    # retry_workflow_node; other terminal states, cancelled runs, and roots
    # require a new run.
    async def retry_job(self, job_id: JobId) -> bool: ...
    async def snooze_job(
        self,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult: ...
    async def snooze_job_with_conn(
        self,
        conn,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult: ...

    # Scheduling / sweeps: no `now` parameter; the backend's own clock
    # (PG: clock_timestamp() in the statement; InMemory: the injected
    # Clock) is the arbiter.
    async def scheduled_to_pending(self) -> int: ...
    async def deadline_sweep(self) -> int: ...
    async def reclaim_expired_locks(self, cancel_grace, cleanup_grace) -> int: ...

    # Read
    async def get(self, job_id: JobId) -> JobRow | None: ...
    async def list_jobs(self, filters: JobFilter) -> list[JobRow]: ...
    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]: ...
    async def get_actor_max_pending(self) -> dict[str, int | None]: ...

    # Operational reads: one consistent, index-bounded snapshot each; never a
    # terminal `jobs` or `job_attempts` scan. See "Operational reads" below.
    async def queue_summary(self, *, limit: int = 200, timeout: float = 5.0) -> QueueSummary: ...
    async def list_workers(
        self, *, liveness_seconds: int = 30, limit: int = 200, timeout: float = 5.0
    ) -> WorkerFleetSummary: ...
    async def dead_letter_summary(
        self, *, sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP, timeout: float = 5.0
    ) -> DeadLetterSummary: ...

    # Count
    async def count_active_jobs(self, queues: list[str]) -> int: ...

    # Root-tree liveness: one index-bounded existence read over the hot table.
    # See "Descendant liveness" below.
    async def has_active_descendants(self, root_job_id: JobId, *, timeout: float = 5.0) -> bool: ...

    # NOTIFY hook
    def subscribe_wake(self) -> AsyncContextManager[asyncio.Event]: ...
    def subscribe_cancel_wake(self) -> AsyncContextManager[asyncio.Event]: ...

    # Schedule CRUD, convergence & bulk lifecycle
    async def create_schedule(self, args: ScheduleCreateArgs) -> ScheduleRecord: ...
    async def converge_schedule(self, args: ScheduleCreateArgs) -> ScheduleConvergenceResult: ...
    async def list_schedules(
        self,
        *,
        actor: str | None = None,
        enabled: bool | None = None,
    ) -> list[ScheduleRecord]: ...
    async def get_schedule_by_name(self, actor: str, name: str = "") -> ScheduleRecord | None: ...
    async def update_schedule(
        self,
        schedule_id: UUID,
        args: ScheduleUpdateArgs,
    ) -> ScheduleRecord: ...
    async def delete_schedule(self, schedule_id: UUID) -> None: ...
    async def delete_schedule_by_name(self, actor: str, name: str = "") -> bool: ...
    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = 200,
    ) -> int: ...
    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = 200,
    ) -> int: ...
    async def prune_orphan_schedules(
        self,
        declared: Collection[tuple[str, str]],
        *,
        owned_actors: Collection[str] = (),
        removed_actors: Collection[str] = (),
        batch_size: int = 200,
    ) -> int: ...

    # Batch operations
    async def enqueue_batch_atomic(
        self,
        items: Iterable[EnqueueArgs],
        *,
        batch_id: UUID,
        batch_row: BatchRow | None,
        finalizer_args: EnqueueArgs | None,
        chunk_size: int = 1000,
        connection: ConnLike | None = None,
    ) -> list[JobRow]: ...
    async def create_batch(
        self,
        batch_id: UUID,
        queue: str,
        expected_size: int,
        failure_threshold: int | None,
        finalizer_job_id: UUID | None,
        originating_actor: str | None,
        *,
        connection=None,
    ) -> None: ...
    async def increment_batch_failures(
        self, batch_id: UUID, *, connection=None
    ) -> tuple[int, int | None, int]: ...
    async def reset_batch_failures(self, batch_id: UUID, *, connection=None) -> int: ...
    async def abort_batch(self, batch_id: UUID, *, connection=None) -> int: ...
    async def complete_batch(self, batch_id: UUID, *, connection=None) -> None: ...
    async def get_batch(self, batch_id: UUID) -> BatchRow | None: ...
    async def list_batches(self, filter: BatchFilter) -> list[tuple[BatchRow, BatchCounts]]: ...
    async def count_batch_non_terminal(self, batch_id: UUID, *, connection=None) -> int: ...
    async def prune_old_batches(self, cutoff: datetime) -> int: ...
```

`enqueue_batch_atomic` accepts an optional `connection`: with it, the batch row,
finalizer, and member chunks are written on the caller's connection inside
`connection.transaction()` — a nested `SAVEPOINT` when the caller already has a
transaction open (asyncpg semantics: an inner failure rolls back only this call's
rows and leaves the outer transaction usable) and a top-level transaction when the
connection is bare. Without `connection=` the backend owns the scope (a bounded
pool checkout).

`list_jobs` accepts a `JobFilter` whose `status` field may be a single
`JobStatus` or a sequence of statuses (e.g. `["pending", "running"]`).  The
PG backend renders a single status as `status = $n` and a sequence as
`status = ANY($n)` with bound parameters.  An empty sequence
(`status=[]`) matches no jobs, not all jobs; unknown status values are
rejected with `ValueError` at `JobFilter` construction so both backends
fail identically.  `status` and `unfinished` are mutually exclusive:
specifying both raises `ValueError`.

The `unfinished` meta-filter (renamed from `active`; the old name stays
accepted as a deprecated alias) selects statuses by terminality.
`unfinished=True` selects all non-terminal statuses (pending, scheduled,
running: 'not yet finished') and `unfinished=False` the terminal ones;
the non-terminal set is derived from `ACTIVE_STATUSES` in
`statemachine.py`.

`BACKEND_PROTOCOL_VERSION` is a `ClassVar[int]` (currently `3`). Both backends
assert this constant matches at import time, preventing silent protocol drift.

**When the version bumps:** increment it whenever a change alters an existing
protocol member's observable contract such that an implementation written
against the previous version would *silently* misbehave (return wrong rows,
ignore inputs) instead of failing loudly.  Purely additive changes that an old
implementation can ignore without producing incorrect behaviour (a new optional
method with a default, a new carrier field old code never reads) do not
require a bump.  History: **v3** (unreleased; folds in every protocol
change since the last shipped release): `list_jobs`; `JobFilter.status`
widened to accept a sequence and the `active` meta-filter was added (a v2
implementation returns 0 rows for `status=[...]` and ignores `active`, with
no error).  `get_actor_max_pending` added as a required method (a v2
implementation lacks it; the client capacity cache's fail-open would
otherwise swallow the `AttributeError` and silently enforce code literals
forever; the cache raises `TypeError` at first use instead).
`mark_succeeded` / `mark_succeeded_with_conn` gained the
`fallback_result_ttl` keyword (without it, a cleared stored `result_ttl`
keeps the enqueue-pinned `result_expires_at`, silently expiring results at
completion; a v2 implementation errors loudly on the unexpected keyword at
the first succeeded job).  The same methods gained the `result_bytes`
keyword: the result's `taskq._json.dumps` encoding, produced once by the worker
consumer.  An implementation that ignores it stores a NULL result (and NULL
`result_size_bytes`) for every consumer-completed job, silently; it must
bind `result_bytes.decode("utf-8")`, store `result_size_bytes =
len(result_bytes)`, NUL-guard the bytes exactly as the dict form is
guarded, reject bytes that are not valid JSON with the `ValueError`
family (bound as text and cast server-side, non-JSON surfaces as a
`PostgresError` the terminal-write classification reads as transient
infrastructure: a permanent data defect looping the job through
reclaim), and reject a call passing both `result` and `result_bytes`.
Any valid JSON value the guard accepts (an array or scalar, not just
an object) stores and reads back verbatim, exactly as PG's jsonb
column holds it: `result`'s `dict[str, object] | None` type describes
the actor contract, not a runtime guarantee for direct `result_bytes`
callers, so a read path must not assume a dict. All of this validation
precedes the fencing write, so a misuse or an unstorable value raises
loudly whatever the job's state. `retry_job` now refuses workflow graph nodes
and `__flow__` roots with `WorkflowRetryRequiredError`: an older implementation
would silently re-pend them without the workflow root lock, closure reopen, or
run-epoch advance, so this existing-member change also folds into v3.
`set_queue_paused` / `paused_queues` added as required members (the per-queue
pause seam; a v2 implementation lacks both methods, so a caller gating on a
pause raises `AttributeError` rather than admitting into a deliberately
stopped queue), and `dispatch_batch` gained the pause-refusal obligation: it
must not claim a row whose queue row carries `paused_at`. A v2 implementation
has no pause concept and keeps claiming, so a queue an operator paused drains
silently instead of holding. `dispatch_batch` also gained the
`claimed_routing_queue` projection obligation: each claimed row carries its
claim-time routing queue (the actor's stored assignment for a re-pended
`assignment_routed` row, the row's own `queue` label otherwise). The field
defaults to `None`, so an implementation that skips the projection silently
falls worker admission back to the historical label — the moved-actor
queue-cap bypass — which is the silent-misbehaviour class the bump rule covers.
`enqueue_batch_atomic` gained the optional `connection` keyword (see above) and
dropped the unused `queue` parameter (the batch row's queue comes from
`batch_row.queue`) as documented no-bump incompatibilities in the unreleased v3
contract. Because `JobsClient` passes `connection=connection` unconditionally
(even when `None`), an older third-party backend passes the version-3 assertion
and fails loudly with `TypeError` on its first managed client batch of any kind;
`TypeError` is the only runtime signal.
`dispatch_budgeted` was added as a required member for per-queue reserved-slot
and elastic-weight dispatch, with two obligations: every claimed row must
project `JobRow.claimed_routing_queue` so worker occupancy accounting charges
the dispatching queue, and a mid-round failure after earlier per-queue claims
already committed must raise `BudgetedDispatchError` carrying those committed
rows so the producer can register or hand them back instead of orphaning them.
`converge_schedule`, `disable_schedules_for_actors`,
`recover_auto_disabled_schedules`, and `prune_orphan_schedules` were added as
required members for atomic
schedule definition convergence and bounded bulk lane-lifecycle drains (a pre-v3
implementation lacks them and raises `AttributeError`), with explicit protocol
obligations:

- `converge_schedule` atomically inserts or updates by `(actor, name)`,
  reporting `ScheduleConvergenceResult(schedule, created)` accurately; on
  conflict it updates only definition columns (`cron_expr`, `timezone`,
  `dst_strategy`, `payload_factory`, `identity_key`, and
  `metadata['static_payload']`), preserves lifecycle/failure state (`enabled`,
  `disabled_by`, `last_fired_at`, `last_fire_error`, `consecutive_failures`)
  and unrelated `metadata` keys, and updates `next_fire_at` only when the
  effective `(cron_expr, timezone, dst_strategy)` tuple changed.
- `disable_schedules_for_actors` and `recover_auto_disabled_schedules` commit
  in bounded batches of at most `batch_size` rows and return the exact number
  of rows changed (not merely matched); on mid-drain failure, timeout, or
  cancellation, earlier batches remain committed and re-running converges
  idempotently.
- `prune_orphan_schedules` deletes only the rows of the caller's scoped actors
  that no declared `(actor, name)` key owns, drains in bounded batches of at
  most `batch_size` rows with the same mid-drain and re-run contract, and
  refuses any scope that would widen coverage beyond the caller's declaration
  (overlapping `owned_actors`/`removed_actors`, an owned actor with no declared
  pair, or a removed actor that is still declared).
- `get_schedule_by_name` and `delete_schedule_by_name` read and delete the
  schedule keyed by `(actor, name)`, the table's own unique key, in a single
  statement each, so a caller that knows the key never pays a per-actor list
  scan. `get_schedule_by_name` returns the row or `None`;
  `delete_schedule_by_name` reports whether a row was deleted (derived from the
  DELETE's own `RETURNING`, never a preceding read), so a repeat call is a
  reported no-op rather than an error.
- `update_schedule` gained the atomic timing-recompute and same-value-phase
  contract: when `ScheduleUpdateArgs.next_fire_at` is `None` and at least one
  of `cron_expr`, `timezone`, or `dst_strategy` is provided, the backend must
  lock the target row, compare the effective `(cron_expr, timezone,
  dst_strategy)` tuple against the stored row, and recompute `next_fire_at`
  from its authoritative clock only when the effective tuple actually changed
  (same-value updates preserve the stored `next_fire_at`). When `enabled=True`
  is combined with explicit `consecutive_failures` or `last_fire_error`, the
  explicitly supplied fields take precedence over the default reset. An
  implementation that ignores `timezone`/`dst_strategy` or unconditionally
  re-phases on same-value updates silently misbehaves, so this contract change
  folds into the unreleased v3 contract.

`queue_summary`, `list_workers` and `dead_letter_summary` were added as
required members: the three bounded operational reads an operator dashboard
needs (see [Operational reads](#operational-reads)). A pre-v3 implementation
lacks each method, so a caller raises `AttributeError` — loud, not silent.
That matters more than usual here, because the tempting failure mode is the
silent one: a backend that answered with an empty snapshot would read as "no
backlog", "no workers registered" and "nothing to triage" while all three
populations were non-empty, so the dashboard would look healthy exactly when it
is not.

`has_active_descendants` was added as a required member for the root-tree
liveness read (see [Descendant liveness](#descendant-liveness)). A pre-v3
implementation lacks it, so a caller raises `AttributeError`; the silent
failure mode it avoids is a fabricated "tree at rest", which would let a
progress stream close while descendants were still pending, scheduled, or
running.

`snooze_job` and `snooze_job_with_conn` were added as required members for
operator deferral of eligible `pending` and `scheduled` jobs. An implementation
predating these members lacks both and raises `AttributeError` when called, so these
additive members also fold into v3 without a
version bump. The autonomous form owns its checkout and transaction; the
caller-supplied-connection form joins the caller's transaction so the admin
route can commit the job row, lifecycle event, and admin audit together.

`list_cancel_candidates` was added as a required member beside `cancel_where`:
the bounded review probe returning the ids the write would act on, so a
review-then-confirm caller binds the exact eligible set it showed an operator
(a count alone cannot tell "the jobs I reviewed" from "the same number of
different jobs") and reads it from the same backend the write runs through -
never from a pool that happens to be mounted next to it. An implementation
predating this member lacks the method and raises `AttributeError` when the admin's
bulk-cancel review is reached (loud, not silent), so it folds into v3 without
a version bump.

Third-party backends should declare the version they implement as
`BACKEND_PROTOCOL_VERSION: ClassVar[int]` and assert it against the canonical
constant at import time, the same pattern `PostgresBackend` and
`InMemoryBackend` use (`_EXPECTED_PROTOCOL_VERSION` + `RuntimeError`), so a
contract bump fails fast instead of drifting silently.

`retry_job` puts a job that has come to rest back to `pending` so it can be
re-dispatched. Every resting state is a valid source (`failed`, `crashed`,
`cancelled`, `abandoned` and `succeeded`), because an operator re-run means
"run this again": `succeeded` records that the actor returned without raising,
not that the result was right, and `abandoned` means a deploy interrupted the
job. A `running` job is refused, because re-pending a row while an attempt is
live races that attempt's terminal write and the job could execute twice; a
`pending` or `scheduled` job is refused because it is already queued to run.
A source whose dead-letter episode is `redriven` is refused too: the redrive
clone is the re-run, so re-pending the source would execute the same work
twice. (The clone itself is an ordinary job.)
A workflow graph node or `__flow__` root raises `WorkflowRetryRequiredError`
without writing. The workflow node retry accepts only a `failed` node in a
non-cancelled run; other terminal node states, cancelled runs, and roots require
a new run. Returns `True` if the job was retried, `False` for an ordinary
non-retryable or missing row. The admin UI exposes this via the `POST /jobs/{job_id}/retry`
endpoint.

`subscribe_cancel_wake` is the cancel-signal analogue of `subscribe_wake`: it
yields an `asyncio.Event` that is set whenever a cancel NOTIFY arrives, allowing
the heartbeat loop to interrupt its sleep immediately on cancellation rather
than waiting for the next scheduled tick.

### Why Protocol, not ABC

The `Backend` is a `Protocol` (structural subtyping) rather than an abstract base
class. This means:

- `InMemoryBackend` and `PostgresBackend` satisfy it without inheriting from it.
- Third-party backends can satisfy the interface without importing TaskQ internals.
- `@runtime_checkable` allows `isinstance(obj, Backend)` checks at wiring time.

### `supports_transactional_simulation`

`PostgresBackend` sets this to `False`: atomicity comes from real PG transactions.
The enqueuer writes each operation immediately inside the caller's transaction —
scalar sub-jobs directly, a managed batch (`failure_policy` / `finalizer`) as one
atomic unit through `enqueue_batch_atomic` in a nested `SAVEPOINT` — and records
both shapes, in call order, in an ordered replay log. The parent's commit clears
the log without replaying it; a `Snooze` / `RetryAfter` savepoint rollback drains
it and replays every entry — scalars via `enqueue`, managed batches atomically via
`enqueue_batch_atomic` — in the same relative order, so nothing is written twice
and nothing is lost.

`InMemoryBackend` sets this to `True`: it has no transaction concept, so
`SubJobEnqueuer` buffers scalar `EnqueueArgs` and managed batch entries alike,
flushing them in call order on actor success, discarding on failure, and draining
them for the same replay on `Snooze` / `RetryAfter` to simulate rollback semantics.

---

## Operational reads

Three narrow, composable reads answer "what is happening right now" without
paging a single row: `queue_summary` (live backlog per status and per queue),
`list_workers` (the registered fleet, its liveness and its leader), and
`dead_letter_summary` (open dead-letter depth and the oldest open episode's
age). They exist so an operator dashboard never has to compose them from
`list_jobs`/`list_dead_letters` pages, which is both unbounded work and a set of
reads taken at different instants.

Their DTOs (`QueueSummary`, `QueueDepthSummary`, `WorkerFleetSummary`,
`WorkerInfo`, `DeadLetterSummary`) are frozen slotted dataclasses defined beside
the protocol (`backend/_protocol.py`) and beside the dead-letter vocabulary
(`dlq.py`), re-exported identically from `taskq`, `taskq.types` and
`taskq.backend`.

Each read keeps the same shape:

- **One snapshot.** `queue_summary` and `list_workers` run in a single
  `REPEATABLE READ READ ONLY` transaction, so the totals, the per-row page and
  the liveness classification all describe one server-clock instant.
  `dead_letter_summary` answers depth and oldest-episode age in one statement.
- **Bounded by live state, never by history.** No statement reads a terminal
  `jobs` row, an archived row, or a `job_attempts` row. `queue_summary` walks the
  per-status partial indexes (`jobs_dispatch_idx`, `jobs_scheduled_wake_idx`,
  `jobs_running_lock_expires_idx`), `list_workers` walks
  `workers_last_seen_idx`, `jobs_locked_by_worker_running_idx` and the one-row
  `maintenance_leader` primary key, and `dead_letter_summary` walks
  `dead_letter_entries_open_entered_idx`. Growing the terminal population by an
  order of magnitude changes neither the rows these reads visit nor the work they
  do, only the table size.
- **A page cap that reports itself.** `limit` (and `sample_cap` for the
  dead-letter depth) is the row budget; each read fetches at most one row past
  it so `truncated` distinguishes "exactly at the cap" from "more than the cap"
  without materialising the rest. Fleet-wide counts and the leader verdict
  describe the whole fleet, not just the returned page.
- **Validated before the pool is touched.** A non-positive `limit`,
  `liveness_seconds` or `sample_cap`, or a non-finite/non-positive `timeout`,
  raises `ValueError` from both backends identically (`validate_*_bounds` in
  `_protocol.py`), so a bad dashboard request costs no connection checkout.
  `timeout` bounds pool acquisition and is armed as a transaction-local
  `statement_timeout` for each statement.
- **Absence is a value, never a zero.** `oldest_due_age_seconds` and
  `oldest_open_age_seconds` are `None` when nothing is due or open, so "nothing
  is late" and "nothing is one second late" stay distinguishable.

`InMemoryBackend` mirrors `queue_summary` and `dead_letter_summary` exactly —
the same live-status set and due/expiry predicates against its injected clock,
the same paused-first queue page and `limit`/`sample_cap` truncation, the same
open-episode saturation and age arithmetic — so a test that reads a summary
cannot pass against semantics the production backend does not have.
`list_workers` is the deliberate exception: it has no worker registry, and
fabricating an empty fleet would read as "no workers are registered" for a
perfectly healthy fleet, so it validates the bounds and then raises
`NotImplementedError` instead.

`dead_letter_summary` degrades to `installed=False` only for a schema it can
positively identify as a pre-`01.00.48` installation (its migration ledger
records the initial migration and not the one that creates
`dead_letter_entries`). An unmigrated or unrelated schema, and a
post-`01.00.48` schema whose table has gone missing, re-raise the driver error so
`JobsClient` keeps translating it to `SchemaNotMigratedError` with the cause
attached: a broken schema must not masquerade as a healthy empty queue.

---

## Descendant liveness

`has_active_descendants(root_job_id)` answers one question for root-tree progress
streaming: does any job in that root's tree still owe work? A descendant is a
hot `jobs` row whose library-stamped `metadata["root_job_id"]` names the root and
whose status is non-terminal (pending, scheduled, or running). The root row
never carries the marker itself, so a live root alone is not a live descendant;
terminal descendants and archived rows never count, so `False` means the tree
has come to rest and a stream whose root has terminated may close.

On Postgres the check is a single existence read —
`(metadata->>'root_job_id') = $1`, the marker existence check, a byte-length
bound on the extracted text, and the state machine's non-terminal status set,
`LIMIT 1` — inside a `READ ONLY` transaction with the caller's *timeout* armed
as a transaction-local `statement_timeout`; the same timeout bounds raw-pool
acquisition. The query repeats exactly the partial predicate of
`jobs_active_root_descendants_idx` (migration `01.00.54_01`), which keys the
metadata expression over hot rows that carry a root marker, have not finished,
and hold a rendered job id's 36 bytes, so the equality is an index condition
and the cost is bounded by the live tree: neither terminal history nor
`jobs_archive` is ever read. The byte-length bound is redundant for the
result (a value equal to a 36-byte job id is itself 36 bytes) and keeps an
oversized pre-lineage string under the reserved key from blocking the online
index build or ever entering the index. The rendered statement lives in
`SqlTemplates.has_active_descendants` and
the helper that executes it (`taskq.backend._reads._has_active_descendants`)
accepts any `CheckoutPool`, so the FastAPI progress bridge runs the identical
statement and timeout guard from its bounded pool rather than restating the SQL.

`InMemoryBackend` applies the same data conjuncts to its job store, reading the
same `ACTIVE_STATUSES` set the SQL renders, and archived rows are never
candidates because the mirror keeps them in a separate tier. Both backends
validate the deadline identically before touching a connection.

The marker participates in lineage only as canonical lowercase UUID text — the
one rendering every TaskQ stamp stores, and the one the read's text equality
matches. `taskq._ids.canonical_job_id` parses that form once for both
`resolve_job_lineage` and the in-memory read, so a pre-lineage row holding
another UUID-parseable rendering (uppercase, hyphenless, braced) is
consistently non-lineage on both: a parentless pre-lineage row starts its own
tree, a legacy child with `parent_id` leaves its root unknown, and the read
reports no descendant, instead of the parser and the stream disagreeing about
the same row.

---

## State Machine

Defined in `src/taskq/backend/statemachine.py` and mirrored as a PG enum in
`src/taskq/migrations/01.00.00_01_pre_initial.sql`.

### Statuses

| Status | Terminal | Description |
|---|---|---|
| `pending` | No | Queued, ready for dispatch |
| `scheduled` | No | Deferred; `scheduled_at` is in the future |
| `running` | No | Dispatched, held by a worker lock |
| `succeeded` | Yes | Actor returned successfully |
| `failed` | Yes | Actor raised a non-retryable error, or retry budget exhausted |
| `cancelled` | Yes | Cancelled before or during execution |
| `crashed` | Yes | Worker died (lock expired) with no retries remaining |
| `abandoned` | Yes | Forced cancellation completed (cancel_phase=2 + grace elapsed) |

### Valid transitions

```
pending   → running (dispatch), cancelled (cancel request), failed (deadline sweep),
            scheduled (operator snooze)
scheduled → pending (scheduled_to_pending sweep), cancelled, failed (deadline sweep),
            scheduled (operator snooze, monotonic re-delay)
running   → succeeded, failed, cancelled, crashed, abandoned, scheduled (snooze/retry/RetryAfter),
            pending/scheduled (shutdown interrupt), failed (hold past schedule_to_close)
succeeded → (terminal)
failed    → (terminal)
cancelled → (terminal)
crashed   → (terminal)
abandoned → (terminal)
```

`assert_valid_transition(from_status, to_status, job_id)` is the application-level
guard. The SQL `WHERE status = 'X'` predicate is the authoritative serialization
gate: two concurrent writers cannot both transition the same row because only one
can hold the row lock from the dispatch CTE's `FOR UPDATE SKIP LOCKED`.

`statemachine.py` also exports `ACTIVE_STATUSES`: the complement of
`TERMINAL_STATUSES` over the full `JobStatus` set (pending, scheduled, running),
derived from `VALID_TRANSITIONS` keys.  `JobFilter(unfinished=True)` uses this set
so that adding a new non-terminal state to the state machine automatically
extends the active filter without a second edit.

### Which component drives each transition

| Transition | Driver |
|---|---|
| pending → running | Dispatch CTE (producer loop) |
| pending/scheduled → scheduled | `snooze_job` / `snooze_job_with_conn` (operator deferral; scheduled rows move later only) |
| scheduled → pending | `scheduled_to_pending` sweep (leader) |
| running → succeeded | Consumer after actor returns |
| running → failed | Consumer after error / deadline |
| running → scheduled | Consumer on `Snooze` / `RetryAfter` / transient retry |
| running → cancelled | Consumer after cancel_phase=1 (cooperative) |
| running → cancelled | `reclaim_expired_locks` sweep (leader, Sweep 1: cancel in-flight, ANY retry budget -- operator intent outranks the budget once the grace ladder lapses; see [Crash-reclaim interaction](#crash-reclaim-interaction)) |
| running → cancelled | Shutdown RELEASING phase (operator cancel in flight: `mark_cancelled`, the operator's own verdict, the same fenced write the unwinding consumer races) |
| running → abandoned | `CancelController.run_post_tx` (heartbeat, post-phase-3: the holder-ignored expiry, and the unheld orphan class) |
| running → crashed | `reclaim_expired_locks` sweep (leader, Sweep 1) |
| running → pending/scheduled | `mark_interrupted` (consumer on a shutdown-origin cancel; shutdown RELEASING phase); the attempt is NOT refunded (it started executing), `interrupt_count` bumps; `pending` when the actor has provably exited (async actor unwound, sync actor's thread finished, transactional unwind done; the consumer parks on the tracked exit handles, bounded by the remaining termination budget, before writing), `scheduled` behind the process's exit window (deadline + watchdog exit tail) when it has not |
| pending/scheduled → cancelled | `write_cancel_request` (client) |
| pending/scheduled → failed | `deadline_sweep` (leader, Sweep 2) |

Sweep 1 (`running → crashed` / `running → cancelled` / `running → pending`)
additionally writes a fleet-wide-pollable `job_events` outbox row in the same
transaction as the reclaim UPDATE.  Consumers observe crash-reclaimed jobs via
`Backend.poll_reclaim_events(after_id)` or `TaskQ.watch_reclaims(after_id)`
without enumerating every `job_id`.

Coverage note: the feed carries both reclaim writers.  The leader's sweep
rows name the deadline that fired (`lock_expired` / `heartbeat_timeout`);
`isolate_self` (worker heartbeat loss) performs the same `running →
pending` / `running → crashed` transitions -- and, like the sweep, its own
`running → cancelled` when a cancel was in flight (VANILLA rows: cancel-flagged
workflow nodes are excluded from both, and settle through the leader's
`wf_cancelled_claims` arm — see [Crash-reclaim interaction](#crash-reclaim-interaction))
-- and writes the same
`reason='lock_expired'` event with `cause='isolate_self'` (see the isolate
asymmetries under
[Crash-reclaim interaction](#crash-reclaim-interaction)).  The attempt row
is still the complete HeartbeatLost source: the isolate path writes a
`job_attempts` row under `error_class='HeartbeatLost'` whichever arm a job
lands on, while a `jobs`-table query (`status='crashed'` with
`error_class='HeartbeatLost'`) catches the terminal arm only -- a
heartbeat-lost job with retry budget left re-pends to `status='pending'`
and keeps whatever `error_class` the row had before.  The admin UI's Jobs
page (`GET /admin/jobs`) reads the same tables.

A `running → pending` reclaim (crash or heartbeat) reschedules through the
job's own `RetryPolicy` (base, cap, backoff kind and jitter), exactly as an
application-level failure does, not a hardcoded flat interval, and clamped at
the same effective cap: the lesser of the policy's `cap` and the operator's
`TASKQ_MAX_RETRY_BACKOFF` ceiling (24 h default). The sweep
runs on a leader that need not host the crashed job's actor at all, so the
curve cannot be read from a live registration; instead it is stamped onto
the row at enqueue time (`retry_base_seconds` / `retry_cap_seconds` /
`retry_backoff` / `retry_jitter`, migration
`01.00.12_03_pre_reclaim_retry_policy.sql`) from the enqueuing client's
`ActorRef.retry`, the same way `max_attempts` and `retry_kind` already are.
Jitter is evaluated per row, so a fleet-wide event that reclaims a whole
cohort at once spreads their `scheduled_at` across a band instead of
stamping every row with the same instant.

Delivery is **at-least-once, and gap-free under a bounded-transaction-duration
assumption**, not an unconditional guarantee. `job_events.id` (`bigserial`)
is allocated at INSERT time, so under concurrent sweep transactions, id
allocation order and commit order can diverge: a transaction holding a lower
id can commit *after* one holding a higher id. A naive `id > cursor` poll
would return the higher-id row immediately, advance the cursor past it, and
permanently lose the lower-id row once its transaction finally committed.

Two SQL-only fixes were tried and both failed to close this gap, for
reasons worth recording so they aren't retried:

- A per-row filter comparing each row's inserting-transaction id against
  `pg_snapshot_xmin(pg_current_snapshot())` only checks whether *that row's
  own* transaction is complete: it cannot detect a *different*,
  still-uncommitted transaction sitting at a lower `event_id`, because that
  row is invisible under MVCC to any plain `SELECT`, not merely filtered out.
  No predicate computed only over visible rows can bound something it cannot
  see.
- A gap-detection variant (treat any hole in the visible `id` sequence as
  "possibly still forthcoming" while `pg_current_snapshot()` reports any
  transaction in progress) fails for a structural reason: `job_events` is a
  shared, multi-kind table (state changes, cancel requests, progress) written
  continuously by unrelated code paths, so some transaction is touching it
  almost continuously in a live system: the "anything in progress" signal is
  effectively always true, which would stall reclaim-event delivery
  indefinitely rather than only during genuine contention. (Separately, this
  environment's `pg_snapshot_xmin`/`pg_snapshot_xmax` did not reflect a
  confirmed-active concurrent transaction in ad hoc testing; a further reason
  not to depend on them here without deeper investigation.)

Instead, `poll_reclaim_events` uses a **trailing-watermark (visibility delay)
filter**: `id` (`nextval`) and `occurred_at` (`clock_timestamp()`) are stamped
by the same INSERT statement, so they are co-monotonic: an earlier id has an
earlier-or-equal `occurred_at`. (Co-monotonicity itself is an assumption, not
a guarantee: the two values come from separate volatile calls that Postgres
does not evaluate atomically across concurrent transactions, so one
transaction can in principle evaluate both of its own between another's
`nextval` and `clock_timestamp()`, stamping a lower id with a later
`occurred_at`; the window is nanosecond-scale and no occurrence is known,
but the watermark is only as exact as this non-interleaving assumption.)
Only rows older than
`taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY` (2 seconds by default) are
returned: by the time a row clears that margin, any transaction that could
have inserted a still-lower id has had at least as long to commit, so it must
have either committed (returned, correctly ordered, in this or an earlier
poll) or aborted (permanently gone, safe to skip). **This assumes no
`job_events` writer takes longer than the margin between its INSERT and its
commit**: true for TaskQ's short, single-round-trip sweep and terminal-write
transactions, and for the batch event-writers (sweeps 1-3, bulk cancel,
deregistration) it is now an *enforced* property rather than a hope: each
batch is capped at `event_writer_batch_size` rows and its transaction carries
a server-side `statement_timeout` at 7/8 of the margin, so a batch that
cannot fit inside the watermark margin is aborted by the server instead of
silently blowing it (see
[Maintenance Sweeps](guides/maintenance-sweeps.md)). The assumption remains
conditional, not a guarantee the SQL can make on its own: a stalled or
GC-paused worker holding a transaction open, or a non-batch writer, could
still in principle exceed the margin and reproduce the gap, which is what the
`check_reclaim_visibility_delay_risk` detector below watches for. Consumers
must be idempotent (dedupe on `event_id`).
Configurable via `WorkerSettings.reclaim_event_visibility_delay` /
`TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY` (and per-call via
`poll_reclaim_events(..., visibility_delay=...)`); raise it under heavy
sweep contention or large batches, lower it if latency matters more and
writes are known to be fast.

**Detecting a violation.** A silent-failure mode nobody can see is worse
than a slower one that's visible, so detection is wired in by default,
not left for operators to discover: every `TaskQ.watch_reclaims()`
consumer runs `PostgresBackend.check_reclaim_visibility_delay_risk` on a
slow cadence (once a minute; cheap, and far outside the per-poll hot
path, which is why the diagnostic is *not* part of the `Backend`
protocol) and logs a loud structured
`watch-reclaims-visibility-delay-at-risk` warning for every transaction
it finds holding `job_events` open past the margin. The diagnostic
itself (`PostgresBackend.check_reclaim_visibility_delay_risk`) queries
`pg_locks`/`pg_stat_activity` and returns `LongRunningJobEventsWriter`
rows; it remains available standalone for a dedicated
monitoring/alerting loop that wants tighter cadence or its own sink.
Either way it is a *proxy* signal, not proof of an actual miss; it
cannot see whether that transaction will insert a `job_events` row
before committing, only that it has held the table open unusually long,
so it can both false-positive (an unrelated long-running transaction
that merely touched `job_events` once) and false-negative (a writer
that inserts and commits within the margin every time, even if some
other assumption about the deployment is wrong).

**The general lifecycle feed.** `Backend.poll_job_events` and
`TaskQ.watch_events` run the same cursor protocol over the whole log rather
than the reclaim slice: one forward primary-key page
(`id > $after ORDER BY id LIMIT $limit`), the same trailing watermark and
held-back ceiling, and `jobs` joined by primary key only when `actors` or
`queues` filter the page. A page reports the raw scan's `next_cursor` and
`has_more`, so a window the filters reject still advances past itself, and a
full batch is re-polled immediately instead of at one page per
`poll_interval`. The reclaim outbox keeps its own partial-index query
(`job_events_reclaim_idx`) and its LISTEN fast wake; the general feed is
poll-only by design, so any number of subscribers share the client's bounded
pool behind a transaction-pooling proxy, with no dedicated `LISTEN`
connection to leak. The same visibility-delay risk probe runs on this stream's
cadence, logging `watch-events-visibility-delay-at-risk`.

**Retention gaps, and why one check is not enough.** Event retention deletes
by age and the terminal prune cascades events away with their job; both
record the highest deleted id in `job_events_prune_state.pruned_through_id`,
in the same transaction as the delete. A resumed or live-tail cursor strictly
below that bound has lost events no poll can refill, so the stream ends with
`EventRetentionGapError` (`taskq.client._event_cursor`) rather than skipping
to live. Checking the watermark once *before* the scan is not sufficient: a
sweep committing between the check and the scan deletes rows the scan then
never sees, and the consumer advances its cursor over the hole with no error
anywhere. The poll therefore reads the watermark again after the scan and
compares it against the **pre-poll** cursor, refusing the page — before a
single event is delivered or the cursor moves — when the horizon passed it.
Both reads are single-row reads of the prune-state singleton. An explicit
replay (`after_id=0`) reads them too: the watermark as of its first read is
its baseline (whatever retention deleted before the subscription started
took rows the consumer never asked for), and an advance above that baseline
while the cursor is still `0` — a post-startup prune passing the replay's
first undelivered event — ends the stream rather than skipping silently; a
`"latest"` subscriber whose startup snapshot is `0` is gated the same way,
because its zero is a subscribed tail, not a replay.

**Worked example: fan-out completion.** The motivating use case: a
producer fans out N jobs and must fire a callback when *all* of them
reach a terminal state. Without a reclaim feed, a SIGKILLed worker
leaves those jobs invisible forever (the job is retried or crashed in
SQL, and nobody in application code hears about it). Count the
remaining jobs from the `jobs` table and use the feed as a wake
signal, never as the ledger: the reclaim feed only ever carries
crash-reclaim events (the leader sweep's, and `isolate_self`'s under
`cause='isolate_self'`), so a consumer that decrements a counter once
per event can never reach zero -- a fan-out whose jobs all succeed
delivers no reclaim event at all, and the counter stalls above zero
while the feed looks healthy:

```python no-exec — not executed: fragment, names bound by an earlier fence
async def track_completions(tq: TaskQ, job_ids: list[JobId]) -> None:
    cursor = await load_reclaim_cursor()  # your own durable store
    wake = asyncio.Event()

    async def drain_feed() -> None:
        nonlocal cursor
        # watch_reclaims is an infinite generator: it ends only by
        # cancellation (break out of the async for, or cancel the
        # task), so this task runs until the tracker finishes.
        async for evt in tq.watch_reclaims(after_id=cursor):
            cursor = evt.event_id
            await save_reclaim_cursor(cursor)  # persist AFTER processing;
            # a crash before this re-delivers the event (at-least-once;
            # dedupe on event_id if your recount isn't idempotent)
            wake.set()  # a reclaim landed; recount now

    feed = asyncio.create_task(drain_feed())
    try:
        while True:
            # Recount, don't decrement: this feed only ever carries
            # crash-reclaim events (sweep or isolate_self), so a
            # normal-path completion (success, failure, cooperative
            # cancel) delivers no event and per-event counting can
            # never reach zero. The recount query is the ledger.
            if await count_unfinished(tq, job_ids) == 0:  # your own query
                await fire_completion_callback()
                return
            # The feed is a wake optimisation, not the ledger: normal-
            # path terminal writes (success, failure, cooperative
            # cancel) land no reclaim event, so a fan-out that never
            # crashes delivers no event and only this cadence fires
            # the callback.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(wake.wait(), RECOUNT_INTERVAL)
            wake.clear()
    finally:
        feed.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await feed
```

Terminal states reached on the normal path (success, failure,
cooperative cancel) need no feed at all: the recount sees them as soon
as each job's own terminal write commits, which is why the loop recounts
on a fixed cadence (`RECOUNT_INTERVAL`) and treats a reclaim event only
as an early wake.  `watch_reclaims` exists to
close the crash gap, where *no* application code runs, and to wake the
tracker the moment a reclaim lands instead of leaving it to a fixed
polling cadence. The producer must only prune
`job_events` rows older than every live consumer's persisted cursor;
rows pruned before a slow consumer reads them are permanently lost to
that consumer.

`TaskQ.watch_reclaims()`'s PG LISTEN transport wakes on the reclaim
`pg_notify` for low latency, but a NOTIFY-triggered poll can still come up
empty if the event hasn't cleared the visibility-delay margin yet; it then
retries on a short, bounded cadence (`_catch_up_after_notify`) until the
margin elapses, rather than falling back to a full (possibly much longer)
`poll_timeout` wait. Redis-configured `TaskQ` clients (constructed with
`redis_url=`, `redis_client=`, `redis_factory=`, or `redis_provider=`) use the
bounded `poll_timeout` poll loop instead of opening an additional PostgreSQL
`LISTEN` connection.
This is the standard "polling publisher" mitigation for the transactional
outbox pattern's well-known bigserial-ordering hazard; the alternative,
fully exact fix is to read commit order directly off the WAL (logical
decoding / CDC), which is out of scope here.

Sweep 1 now fires one `pg_notify` per sweep call that reclaims at least one
row of *either* kind (previously only when the retry branch produced a
row), which is a **wake-channel semantics change**, not purely a bugfix:
`wake_channel` previously meant only "new dispatchable work"; it now also
means "something changed on job_events," so every crash-reclaim wakes every
subscriber (including pure-dispatch workers with no interest in it).
Crashes are rare so the added wakeup cost is low, but the channel's meaning
has broadened.

The index added by migration `01.00.02_01_pre_job_events_outbox.sql` uses
`CREATE INDEX` (not `CONCURRENTLY`). The build holds a `SHARE` lock on
`job_events`: writes to that heavily-written table queue for the build's
duration, reads keep flowing (`ACCESS SHARE` is compatible with `SHARE`).
Those two behaviours were observed on PostgreSQL 18 against a 3M-row
`job_events` in an uncommitted one-off measurement -- to reproduce, run
the migration's `CREATE INDEX` in one psql session, then issue `SELECT
count(*) FROM job_events` in a second (it returns immediately, inside its
no-migration control band) and an `INSERT` in a third (it waits out the
build). The migration file's header describes this as "an EXCLUSIVE lock
blocking all readers and writers"; the writer-blocking half of that is
right, the reader-blocking half is not -- `SHARE` conflicts with the
`ROW EXCLUSIVE` mode writers take, not with the `ACCESS SHARE` mode
readers take. Migration files are ledger-checksummed, so the header
stands as applied and this paragraph carries the correction. The
operational advice is unchanged.
The migration runner supports a per-migration opt-out
from its default transaction wrapper: the `-- taskq:no-transaction` header
directive, which unlocks `CONCURRENTLY` forms (see
[Non-transactional migrations](guides/upgrading.md#non-transactional-migrations)).
Waiting migrators poll `pg_try_advisory_lock` while `idle` (no open
transaction or snapshot), so new `-- taskq:no-transaction` migrations can
safely execute single-statement `CREATE INDEX CONCURRENTLY IF NOT EXISTS`
under the runner's advisory lock with automatic `INVALID`-index recovery,
atomic post-flight validity verification, and explicit
`-- taskq:hypertable-fallback=blocking` opt-in for hypertables and native
partitioned tables. Historical bundled migrations (`01.00.00` through
`01.00.52`, including `01.00.02_01`) predated that non-blocking poll loop
(under the earlier blocking `pg_advisory_lock`, concurrent index builds
deadlocked against waiting sessions' snapshots) and remain frozen and
checksummed as shipped — only the allowlisted concurrent-drop files in that
history (`test_bundled_migrations_are_transactional_except_the_allowlist`)
carry `-- taskq:no-transaction`. For those older transactional `CREATE INDEX`
migrations on already-large tables, pre-building the index with
`CREATE INDEX CONCURRENTLY IF NOT EXISTS` out of band still works seamlessly.

Migration `01.00.06_01_pre_cancel_and_cascade_indexes.sql` shares that same
shipped-history caveat: its frozen plain transactional `CREATE INDEX`
statements take a write-blocking lock on `jobs` (the hottest table; enqueue,
dispatch and heartbeat all write it) and `job_attempts` for the duration of
each build. Because it predated the non-blocking advisory-lock poll loop and
shipped migrations are immutable, apply it during a maintenance window (or
pre-build the indexes `CONCURRENTLY` out of band, or when `jobs` is
small/quiescent, e.g. right after a prune sweep) on any deployment where
`jobs` is large; the migration file's header carries the historical
derivation. The archive-candidate index
migration `01.00.17_01` has a strictly wider profile still: its `DROP INDEX`
takes `ACCESS EXCLUSIVE` on `jobs` and holds it, same transaction as the
`CREATE INDEX`, for the whole build, so reads queue behind it too (see
[the `01.00.17_01` note in the upgrading guide](guides/upgrading.md#migration-010017_01-holds-access-exclusive-on-jobs-for-the-whole-index-rebuild)).

---

## Dispatch CTE

Source: `src/taskq/backend/_dispatch_sql.py`.

The dispatch CTE is a single atomic `UPDATE … RETURNING *` statement. It acquires
row locks and transitions `pending` → `running` for a batch of jobs. TaskQ ships
two dispatch SQL variants selected per-queue at dispatch time:

- **`DISPATCH_STRICT_FIFO_SQL`**: priority-then-time ordering. Best for queues
  with no fairness requirements.
- **`DISPATCH_ROUND_ROBIN_SQL`**: per-fairness-key interleaving (lateral dispatch).
  Prevents deep queues of one actor or tenant from starving others. See [Queue modes](#queue-modes) below.

### Queue modes

Each queue has a `mode` column in the `queues` table: `strict_fifo` (default) or
`round_robin`. A dispatch round resolves each polled queue's mode AND pause flag
in one read: `_dispatch_batch` asks the per-worker `QueueStateCache` (30 s TTL)
first, and only a miss runs `_resolve_queue_states_by_queue`, the one indexed
`queues` read whose result refills the cache. A cache hit adds no query to the
round; `taskq queues set-mode` / `set-max-concurrent` / `pause` / `resume`
(`set_queue_paused`) invalidate every live cache in the process that wrote, and
the queue-control notification does the same in every listening process, so a
mode or pause flip reaches the fleet within the TTL even when a notification is
lost. (`max_concurrent` is live too, but through the cap's own path rather than
the cache: its slot rows in `reservation_slots` are the authority, and the queue
control channel wakes the queue-cap refresh loop - see [Queue-level concurrency
cap](guides/rate-limiting.md#queue-level-concurrency-cap).)
Queues absent from the table default to `strict_fifo` and unpaused.

Mode selection uses the CLAIMABLE queues only - a paused round-robin row must
neither switch a running strict-FIFO round to the round-robin variant nor disable
its claim cursor. The pause-aware round shapes are:

| Cache state | Pool checkout | SQL |
|---|---|---|
| warm, every polled queue paused | none | none (the `dispatch-skipped-all-paused` debug line, no pool-acquire observation) |
| cold/stale, resolved queues all paused | one (the resolve) | the resolve only |
| warm or cold, some queue claimable | one | resolve on a miss, then the claim |

The statement itself still gates every admission on `queues.paused_at`
(`_QUEUE_PAUSED_GATE_SQL`), so the cache and the claimable-only queue list are
accelerators and that gate is the authority for any state this process has not
observed yet.

A dispatch round runs in autocommit: no `BEGIN`/`COMMIT` around the claim.
The claim is one atomic `UPDATE … RETURNING` whose row locks end with the
statement, the mode resolve and the claimable probe are read-only, and an
empty round holds no locks between window expansions, so a transaction added
two round trips per round and nothing else (asyncpg sends `BEGIN` and `COMMIT`
as separate statements). A cache-hit round that claims is exactly one
statement; an empty round is the claim plus one probe.

| Mode | Ordering | Use case |
|---|---|---|
| `strict_fifo` | `priority DESC, scheduled_at, id` within an actor; across actors sharing the queue the round rotates (each eligible actor's rank-1 job admits before any actor's rank-2, so the LIMIT cuts per-actor prefixes, never a global priority order) | No fairness requirement; simple priority queue |
| `round_robin` | `fairness_rank, priority DESC, scheduled_at` within an actor; the same cross-actor rotation applies | Multi-tenant or multi-cohort queues where one busy actor must not starve others |

The round-robin mode computes `fairness_rank` via:
```sql
ROW_NUMBER() OVER (PARTITION BY COALESCE(fairness_key, '__null__')
                   ORDER BY priority DESC, scheduled_at)
```
Jobs without a `fairness_key` collapse into a single `__null__` cohort, equivalent
to `strict_fifo` within that cohort. See [guides/jobs-clients.md](guides/jobs-clients.md) for `fairness_key` usage.

### Common CTE structure

Both variants are rendered from one shared template (`_DISPATCH_SQL_TEMPLATE`);
the per-mode differences are the label-routed keys enumeration, the
round-robin-only `partition_headroom` CTE (and its `repend_capacity`
routing-queue projection), the `fairness_rank` the two candidate arms produce,
and the `ORDER BY` prefixes in `ranked` and `eligible_candidates`. The full
pipeline, in statement order:

```
params               → $1 queues (pause-filtered: paused queues leave the array
                       before any fan-out), $2 limit_n, $3 worker_id, $4 lock_lease,
                       $5 oversample
wf_exec_capable      → this round's worker's workflow-execution capability
pa_keys / rr_keys    → recursive loose index scans enumerating the round's
                       producer-placed (queue, actor) [strict_fifo] or
                       (actor, queue, fairness cohort) [round_robin] keys —
                       one bounded index seek per distinct key, never a backlog scan
pa_actors            → the DISTINCT actor set of that enumeration
rr_tail_keys         → the same geometry over the re-pended population (pending
                       rows carrying assignment_routed), keyed (actor, cohort)
capped_running       → one row per live actor; the running-count subplan executes
                       only for capped actors (an uncapped fleet pays zero
                       running-row work per round); on `wf` the count subtracts
                       live flow roots, which hold no unit of the cap
running_identities   → (actor, identity_key) of running rows, for identity
                       serialization
reservation_holdings → live worker-held reservation slots, resolved to their
                       holder actors
reservation_headroom → per-actor MIN of acquirable slots across that actor's held
                       STATIC reservation buckets
queue_cap_headroom   → per-(actor, queue) MIN of acquirable slots across held
                       QUEUE-CAP buckets
partition_headroom   → (round_robin only) per-partition remaining
                       max_concurrent_per_key budget across polled queues,
                       read from reservation_slots_partition_held_idx
per_actor_capacity   → label-routed per-actor residual: max_concurrent − in_flight
                       (or limit_n when uncapped), LEAST-ed with static reservation
                       headroom
repend_capacity      → the same residual for re-pended actors, additionally
                       LEAST-ed with the actor's assignment queue's cap headroom
```

`candidates` then reads two disjoint populations (the routing contract: a
producer-placed row routes by its own queue label; a re-pended row routes by its
actor's current assignment — `actor_config.queue` — so a moved actor's tails
drain through the target queue's consumers and never strand on a retired one):

```
candidates → label-routed arm: per_actor_capacity × the round's queues × a
             per-(actor, queue) LATERAL probe
             UNION ALL
             assignment-routed arm: repend_capacity × rr_tail_keys cohorts, same bound
```

- **`strict_fifo`:** sorts each probe by `priority DESC, scheduled_at, id`;
  `fairness_rank` is `NULL`.
- **`round_robin`:** computes `fairness_rank` via `ROW_NUMBER() OVER
  (PARTITION BY COALESCE(fairness_key, '__null__') …)`.

Every candidate probe carries two bounds in different units: the SCAN bound
(`$2 * $5`, a foldable parameter expression the planner can price exactly — an
unfoldable `residual * oversample` keeps the plan's ESTIMATED cost
depth-proportional even though execution stops at the bound, which arms JIT),
and the ADMISSION window (`residual * oversample`, re-imposed one level up over
the bounded probe output by a rank-window cut). Label-routed probes first
LEAST the residual with that `(actor, queue)` pair's queue-cap headroom; the
re-pended residual already includes its assignment queue's headroom. On
`round_robin` queues carrying `max_concurrent_per_key`, the `partition_headroom`
CTE computes each active partition's remaining budget from
`reservation_slots_partition_held_idx`, and both arms fold `ph.headroom` into
that same `LEAST` (an absent row leaves `ph.headroom` NULL, which `LEAST`
ignores so a never-held partition takes its first claim immediately). The rank
cut sits before `identity_dedup` deliberately, so identity-duplicate rows do not
widen the window.

After `candidates`, both variants share identical downstream CTEs:

```
identity_dedup      → DISTINCT ON (actor, identity_key) for identity-gated jobs
                      whose identity is not already running, UNION ALL non-identity jobs
ranked              → ROW_NUMBER() OVER (PARTITION BY actor ORDER BY …) as pending_rank
                      (round_robin: ORDER BY fairness_rank, priority;
                       strict_fifo: ORDER BY priority)
                      MATERIALIZED: the optimization fence that finalizes ranks before the cut
capped_ranked       → the ranked rows of actors carrying a max_concurrent cap
top_ids             → capped actors only: the pre-lock window, LIMIT limit_n
locked              → capped: FOR UPDATE SKIP LOCKED over the top_ids window
sliding_locked      → uncapped: ORDER BY + LIMIT limit_n + FOR UPDATE SKIP LOCKED at one
                      query level, so the lock node slides past peers' locked rows down
                      the window instead of stopping at it
claimed             → locked UNION ALL sliding_locked
eligible_candidates → ROW_NUMBER() OVER (PARTITION BY actor …) as actor_rank, plus the
                      capped_running in_flight value (the same statement snapshot the
                      residual arithmetic read, so the post-lock re-check sees the
                      identical count)
eligible            → cap: actor_rank <= max_concurrent - in_flight
                      ORDER BY pending_rank, fairness_rank, priority DESC,
                               actor_claimed_at, scheduled_at; LIMIT limit_n
                      (the rotation order the lock stages cut on: each eligible
                       actor's rank-1 job admits before any actor's rank-2)
stamp_rows / stamp  → statement_timestamp() written to actor_config.last_claimed_at
                      for each admitted actor whose registry row the SKIP LOCKED
                      driver acquires (a peer-held row skips only the stamp, never
                      the claim); the cross-round rotation key the ORDER BYs read
                      (never-claimed actors first, then least-recently-claimed)
UPDATE jobs         → WHERE j.id = ANY(ARRAY(SELECT id FROM eligible))
                      AND j.status = 'pending'
                      SET status='running', started_at=clock_timestamp(),
                      attempt = LEAST(attempt + 1, 32767), claim_epoch = claim_epoch + 1, …
                      RETURNING … claimed_routing_queue (the queue the consumer's
                      admission gate reads: the actor's current assignment for a
                      re-pended row, the row's own label otherwise)
```

One additional claim render hangs off the same template:
`DISPATCH_STRICT_FIFO_CURSOR_SQL` adds a `$6::uuid` id lower bound — the
worker's per-queue claim cursor — to the strict-FIFO label-routed and
capacity probes; re-pended rows stay exempt from that cursor bound. The
separate, standalone `DISPATCH_CLAIMABLE_PROBE_SQL` and
`DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL`
statements answer "does any routable row remain" for the window-expansion loop
described in invariant 5; they are not renders of the claim CTE template.

### Key correctness invariants

1. `FOR UPDATE SKIP LOCKED` is confined to the two lock-step CTEs (`locked` for
   capped actors, `sliding_locked` for uncapped) and the rotation stamp's
   registry driver (`stamp_rows`). PostgreSQL forbids window functions and
   `FOR UPDATE` in the same `SELECT`; the materialized `ranked` passthrough
   keeps the lock steps window-free.

2. The snapshot gate (`in_flight < max_concurrent` in `eligible_candidates`) is
   necessary but not sufficient alone. The `actor_rank <= max_concurrent -
   in_flight` cap in `eligible` re-checks admission after locking, so a single
   producer never exceeds the cap even when the pre-lock window oversampled
   past it.

3. The final `WHERE j.status = 'pending'` race guard prevents re-dispatch if
   another producer transitioned the row between lock acquisition and the UPDATE.

4. `max_concurrent` is a best-effort per-round admission damper, NOT a hard
   fleet-wide cap. The in_flight count is read once per claim statement under
   that statement's snapshot and is never re-checked after the lock steps take
   their row locks: two concurrent dispatchers can see the same count, each admit
   up to `max_concurrent - in_flight`, and SKIP LOCKED hands them disjoint rows,
   so both succeed. Over-dispatch bound: `(num_producers - 1) * max_concurrent`
   jobs beyond the cap per round, and those jobs genuinely run — stale-lock
   reclaim does not undo an over-dispatch while its holders remain live. Only
   after a lease or heartbeat liveness deadline fails does reclaim re-pend or
   terminalize the abandoned jobs. Callers that need a strict fleet-wide cap use
   the leased-slot queue-level concurrency cap (`queues.max_concurrent`), where
   the free-slot read and slot write are atomic in one statement and no such
   window exists.

5. Per-probe oversampling (admission window `residual * oversample`, default
   `oversample=2` via `TASKQ_DISPATCH_OVERSAMPLE`) absorbs filtering from
   max_concurrent caps, reservation headroom, and identity serialization.
   `residual` is the actor's remaining dispatch slots this attempt (capacity minus
   in-flight, LEAST-ed with static reservation headroom; the label-routed probe's
   admission LIMIT additionally LEASTs in that pair's queue-cap headroom, while the
   re-pended residual already includes its assignment queue's headroom, and on
   `round_robin` queues carrying `max_concurrent_per_key` both candidate arms'
   admission LIMITs additionally LEAST in `partition_headroom`);
   oversampling reads a multiple of that per candidate LATERAL probe
   (per actor/queue, and per fairness cohort where applicable), not a multiple of
   the overall `limit_n`. If every candidate shares an already-running identity,
   the claimable probe deliberately still answers true, so the round can spend
   its bounded expansions before deferring to the next tick. The window also
   bounds the SKIP LOCKED slide under concurrent dispatchers: a round whose whole
   window is row-locked by peers re-runs the claim with a geometrically doubled
   window (up to 8× the initial window, gated by a bounded `LIMIT 1`
   claimable-rows probe so an idle round pays one claim plus one probe), then
   defers to the next tick.

---

## DI Engine

Source: `src/taskq/_di/`.

### Component overview

| File | Role |
|---|---|
| `registry.py` | `ProviderRegistry`: registration, validation, plan cache |
| `scope.py` | Re-export shim for `Scope`: the canonical definition lives in `src/taskq/_scope.py` (PROCESS=0, THREAD=1, LOOP=2, TRANSIENT=3) |
| `scopes.py` | `ScopeContainer`, `ProcessScope`, `ThreadScope`, `LoopScope`, `build_actor_scope` |
| `solver.py` | `solve_dependencies`: resolves kwargs dict for a callable |
| `lifecycle.py` | Detects provider lifecycle from class/factory shape |
| `_validate.py` | Five-phase startup validation (cycle detection, scope rules, missing providers) |

### Scope nesting

```
PROCESS (widest)
  └── THREAD
        └── LOOP
              └── TRANSIENT (narrowest, per actor invocation)
```

A narrower scope may depend on a wider scope (a TRANSIENT provider may inject a
LOOP-scoped connection). A wider scope must not depend on a narrower scope; this
would mean the longer-lived singleton depends on something that might not exist.
Violations are detected at `registry.validate()` time and raise `ScopeViolation`.

### Solver algorithm

`solve_dependencies(func, registry, scope_containers, passthrough_kwargs)`:

1. Calls `get_type_hints(func, include_extras=True)` to collect annotated parameter
   types.
2. For each parameter (excluding `return` and any name present in the caller-supplied
   `passthrough_kwargs` dict; in practice this is how `payload` and `ctx` are
   excluded from DI lookup, since callers pass them through by name rather than the
   solver hardcoding those parameter names):
   - Unwraps `Annotated[T, Scope.X]` to extract the type `T` and any scope override.
   - Looks up `T` in the registry to get the `ProviderEntry`.
   - Selects the effective scope (override if present, else the entry's registered
     scope).
   - Calls `scope_containers[effective_scope].get_or_create(T, entry)`.
3. Returns a `kwargs` dict ready for `**kwargs` injection.

The solver never calls factories directly. Factory invocation, caching, and
teardown registration are the `ScopeContainer`'s responsibility (Decision 6).

### Per-invocation actor scope

`build_actor_scope` (an async context manager) opens a `TRANSIENT` scope container,
resolves all DI kwargs for the actor function, yields a `ResolvedActorScope`, and
on exit closes the TRANSIENT scope in LIFO order via the log-and-continue teardown
policy (every teardown runs even if earlier teardowns fail; `CancelledError` is
re-raised after all teardowns complete).

The TRANSIENT container teardown is shielded with `asyncio.shield` to prevent
a cancellation in the actor body from short-circuiting cleanup and leaking resources.

---

## Cancellation Protocol

Source: `src/taskq/worker/cancel.py`.

Cancellation proceeds through three in-DB phases plus one in-process sentinel:

| Phase | Value | Location | Meaning |
|---|---|---|---|
| `NONE` | 0 | PG + in-process | No cancellation requested |
| `COOPERATIVE` | 1 | PG + in-process | Cancel requested; actor's `cancel_event` will be set |
| `FORCED` | 2 | PG + in-process | Grace elapsed; asyncio task cancelled |
| `ABANDON_PENDING` | 3 | In-process only | Queued for post-transaction `mark_abandoned` |

`ABANDON_PENDING` is never written to PG (`cancel_phase BETWEEN 0 AND 2` check
constraint enforces this).

### Three-phase walkthrough

`CancelController.run_in_tx(conn)` runs inside the heartbeat transaction on every
tick that owes job statements. A truly idle tick skips the poll; held work,
claim-side activity, and unsettled unheld cancellations all keep it armed:

**Phase 1: Cooperative**

The heartbeat reads this worker's `status='running'` rows carrying either
`cancel_requested_at` or a genuine workflow node's legacy `metadata.cancel_phase`
mark via `POLL_CANCEL_FLAGS_SQL`. On first observation of `db_phase >= 1`:
- Sets `active.ctx.cancel_event.set()` (signals the actor).
- Records `cancel_observed_at = loop.time()` (monotonic, not wall clock).
- Sets local `cancel_phase = COOPERATIVE`. No PG write in this phase.

**Fast-advance**

If `db_phase == FORCED` while local is still `< FORCED`, the controller advances
locally without writing to PG (another controller already escalated).

**Phase 2: Forced**

After `cancellation_grace_period` elapses since `cancel_observed_at`:
- Executes `CANCEL_ESCALATION_SQL` (`SET cancel_phase = 2 WHERE cancel_phase = 1`).
- Inserts a `job_events` row (`kind='state_change'`, phase 1→2 detail).
- Delivers the cancellation through the shared helper
  `deliver_first_cancel(active.task)` — the first delivery only, so a task
  already cancelling or done takes no second one.
- **PG write happens BEFORE the cancel delivery with no intervening `await`.**

**Phase 3: Abandonment**

After `cancellation_grace_period + cleanup_grace_period` elapses:
- Sets `active.cancel_phase = ABANDON_PENDING` (in-process sentinel).
- Appends `job_id` to `_pending_abandons` deque.
- Does NOT call `mark_abandoned` here; the heartbeat transaction holds an UPDATE
  lock on the row; calling `mark_abandoned` (which opens a separate pool connection)
  would self-deadlock.

`CancelController.run_post_tx()` runs after the heartbeat transaction commits:
- Drains `_pending_abandons`.
- Calls `mark_abandoned(job_id)` (gated on `cancel_phase = 2`) for the UNHELD
  class, and for held entries while the worker runs normally - the
  holder-ignored expiry.
- While the shutdown orchestration is active, a HELD entry drains as the
  operator's own verdict instead (`mark_cancelled`, the same fenced write
  the unwinding consumer and the orchestrator's RELEASING phase race):
  the row reads `cancelled` whichever writer commits, never `abandoned`.
- Calls `active_jobs.deregister(job_id)`.

### Consumer skip guard

The consumer skips `mark_cancelled` when `cancel_phase >= ABANDON_PENDING` (phase 3).
`run_post_tx` owns the terminal write for phase-3 jobs. This prevents a race where
both the consumer and the heartbeat attempt a terminal write.

### Crash-reclaim interaction

**Workflow nodes are not Sweep 1's to reclaim when a cancel is in flight.**
Sweep 1's cancel leg and `isolate_self` both exclude the cancel-flagged
workflow node rows (`WORKFLOW_NODE_ROW_SQL`: a `metadata.flow_id` with a
non-null, non-`__flow__` `step_key`) — a node's terminal is the workflow
engine's to write (the `wf_step_ledger` terminal, the reservation release, the
dependent/completion wake-ups), never a generic `jobs`-row write. The owning
recovery is the leader's `wf_cancelled_claims` arm
(`taskq.workflows._sweep.reclaim_cancelled_claims`): it is leader-gated and
gated on the backend implementing the workflow sweep surface
(`workflow_sweeps_capable`, a class-level constant on `PostgresBackend`), runs
every `sweep_interval` as a
drain (`event_writer_batch_size` candidates per pass), and only picks a node up
once its cancel request has outlived the whole ladder — a lapsed lease, or a
silent holder past its per-job heartbeat, **plus**
`cancel_grace + cleanup_grace + 60 s` — before settling it through the same
fenced operator-cancel door the cancel ladder and the shutdown use. Both the
lease and the heartbeat deadlines Sweep 1 covers are covered by that arm, so no
cancelled workflow claim falls between the two owners. `isolate_self`'s
immediate cancel branch applies to vanilla rows only, on the same exclusion.

**The same partition governs the generic CANCEL verbs.** `cancel_where` (bulk)
and `write_cancel_request` (single job) both refuse to touch these rows:
`WORKFLOW_CANCEL_EXCLUDED_ROW_SQL` excludes the `__flow__` root and every graph
node that is not an independent `wf_after_terminal_effect` leaf, so a bulk
drain does not match a node (its keyset `matching` CTE and its EPQ-safe
target both carry the predicate, and `list_cancel_candidates`' review probe
carries it too, so a review never counts a row the write refuses) and a
single-job cancel raises
`WorkflowCancellationRequiredError` naming the run. That decision is made
inside the existing `prev ... FOR UPDATE` statement, so there is no
check/write window. `wf_after_terminal_effect` leaves stay generically
cancellable, and so does a vanilla job carrying a coincidental
`metadata.flow_id` (NULL `step_key`) — the two shapes
`WORKFLOW_NODE_ROW_SQL` distinguishes. The
reason is the same one this section opens with: terminalising a graph node
around its `wf_step_ledger` claim strands its dependents, and stamping
`cancel_phase` on a node or root that no workflow cancel controller watches
leaves a request nothing acts on. Runs are cancelled as runs
(`cancel_workflow_run`, `taskq flows cancel`, `POST /api/runs/<id>/cancel`).

**The generic RETRY verb follows the same partition, minus one carve-out.**
`retry_job` refuses a graph node and a `__flow__` root
(`WORKFLOW_RETRY_EXCLUDED_ROW_SQL`, derived from the cancel fragment), raising
`WorkflowRetryRequiredError` with the run and the node retry
(`retry_workflow_node`, `taskq flows retry <run_id> <node_key>`, the admin run
page) named; a root additionally says a new run is the route. That node retry
accepts only `failed` nodes in non-cancelled runs, so other terminal node states
and cancelled runs require a new run too. Re-pending a graph node generically
skips the root lock, the closure/barrier reopen, the
`failed_parent` clear, the prior-epoch settlement and the run-epoch advance,
so the node comes back pending while its run still counts it settled — or the
dispatch root-existence fence refuses it forever. The `loop.escalation` row is
the one shape the retry partition does not take from cancel: the dispatch
fence admits it under a terminal run, so a generic re-pend cannot strand it,
and the node retry treats it as non-ordinary. `wf_after_terminal_effect`
leaves and vanilla rows stay generically retryable.

The phases above only ever advance on the lock-holding worker. If that worker
dies mid-protocol, Sweep 1 (`reclaim_expired_locks`) eventually reclaims the job
, after a flat extra 60s of headroom on top of `cancel_grace + cleanup_grace`,
so a merely-slow cancellation isn't mistaken for a crash. What the reclaim does
with the in-flight cancel state puts operator intent first:

- **Cancel branch** (`cancel_phase != 0`, any retry budget): the job lands on
  **`cancelled`**, not `crashed`; the caller's explicit request is the honest
  terminal label: anyone reconciling terminal states sees the cancel was
  honored. The row **keeps** `cancel_phase`/`cancel_requested_at` as the audit
  trail of the honored request, exactly as the worker-honored terminal write
  (`mark_cancelled`) does. The `job_attempts` row still records
  `outcome='crashed'` (`WorkerCrashed`): that IS what happened to the attempt.
- **Retry branch** (`cancel_phase = 0`, retries remaining): `running → pending`
  on the row's own backoff curve. The row's cancel columns were already clean
  (the cancel branch took every cancel-carrying row), so the next claimant
  never inherits a phase.

The earlier design evaluated the retry budget *before* `cancel_phase`, so a
retryable job with a cancel in flight went back to `pending` with its cancel
columns wiped, the operator's request silently lost: the cancel call itself
had returned normally (the request was initiated), while the row was re-pended
uncancelled with no surviving marker of the request. The reset-on-re-pend that
design carried existed to prevent a re-cancel loop (a re-pended row still
carrying `cancel_phase` would be re-cancelled by each new claimant, then
reclaimed again). Ordering the cancel branch first removes the loop
structurally instead: the cancel branch never re-pends (it terminalises), so
no arm of the sweep can produce a re-pended row carrying cancel columns, and
the retry branch resets columns that are already clean. `isolate_self`
(worker heartbeat loss) mirrors this ordering branch for branch; its one
deliberate asymmetry in the SET clause is that it applies the cancel branch
immediately, with no grace headroom, because the isolating worker is by
definition going away now and no lock-holder remains to complete the
cooperative protocol.

`isolate_self` also writes the same reclaim event the sweep's caller writes
(kind `state_change`, detail `reason='lock_expired'`), so
`poll_reclaim_events` and `watch_reclaims` carry heartbeat-loss reclaims
exactly like leader-sweep reclaims; its rows' `cause` key reads
`isolate_self`, where the sweep's name the deadline that fired
(`lock_expired` / `heartbeat_timeout`). A worker recovering its own jobs
after a heartbeat blackout is a recovery transition a feed consumer must
see, otherwise a job the row and the attempt history both call finished
stays outstanding on every fan-out that keys on the feed.

### `CancelController` Protocol

```python no-exec — not executed: fragment, names bound by an earlier fence
@runtime_checkable
class CancelController(Protocol):
    async def run_in_tx(self, conn: asyncpg.Connection) -> None: ...
    async def run_post_tx(self) -> None: ...
```

Test stubs need only implement these two methods. The production implementation is
`_CancelController`, constructed via `make_cancel_controller(deps, worker_id, backend)`.

---

## Leader Election

Source: `src/taskq/worker/leader.py`.

### Mechanism

Leadership is a lease on the `maintenance_leader` row. The holder writes an
`expires_at` of its own choosing (`leader_lease`, default 40 s) and renews it
every `heartbeat_interval` over `deps.leader_conn` (a dedicated, non-pooled
connection) under a term fenced by `(worker_id, elected_at)`. Any pod may
take the row over once that instant has passed.

On each heartbeat tick, a pod that is not leading runs one statement that
claims the row if it is unclaimed or its holder has gone quiet, and returns
nothing if a live holder owns it. A pod that is leading renews instead, and
its renewal returning nothing means a successor holds the row.

"Gone quiet" means both of the liveness signals the row can carry have
stopped: the lease the holder chose has expired, and its `last_seen_at` has
been silent for four heartbeat intervals. Two are needed because during a
roll the row can be written by two protocols: a pod from a release that
predates the lease names four columns in its upsert and leaves whatever
`expires_at` it found in place, so the expiry alone would judge a pod that is
pinging every tick to be dead. Requiring both costs nothing against the
failover bound: the lease is never shorter than four heartbeat intervals, so
for a pod that does lease the expiry is always the later horizon.

Split-brain is prevented by a local trust window rather than a per-statement
fence: the leader trusts its term only until `attempt_started + leader_lease -
1 s` on its own monotonic clock and stands down before that, while peers may
take over only after the server's `expires_at`, which was written after that
same instant plus the full lease. Every leader-gated loop consults
`deps.leading()` on each iteration rather than the bare `is_leader` event, so
a process resuming from a suspension finds the gate already closed. Clock
offset between machines is irrelevant; each side measures a duration from its
own instant.

The election loop sets the event and the term together and clears them
together, and it clears them before any await that could release the courtesy
lock: a peer must never be able to elect while this process still reads
`leading()` as true. The two are exposed separately because `is_leader` is
what the watchdog parks on and what the gauge and health report publish, while
the term is what narrows how long that role is trusted between renewals.
Clearing also sets `leader_demoted_event`, which carries the role's END as an
edge: a loop already holding leader work - the capacity-drain subscription -
has no flag it can await for its teardown (an `asyncio.Event` is awaited
until set, never until cleared), and waiting for the next notification or for
shutdown instead would keep a demoted pod in the fleet's wake-up path. The
edge lives on the flag itself (`LeaderFlag`), so an embedder's direct
`is_leader.clear()` demotes exactly like `stop_leading()` does, and raising
the flag discards a previous role's edge. The capacity-drain, scheduled-wake,
and cron loops park on `is_leader` whenever they hold no role, so a follower
runs neither those timers nor that subscription.

The schema-qualified advisory lock (`taskq:maintenance_leader:<schema>`, built
by `taskq.constants.schema_lock_name`) is still taken after winning. It keeps a
pod from a release that knows only the lock from leading beside a lease holder
during a roll. It is never required and never waited on: the row alone decides
the election in every state (held, lapsed, or absent), so a lock that
outlives the row behind it (a candidate dead between its lock attempt and its
election write, a departed leader's lingering session) blocks nothing.
Recovery from a holder that died without closing its session depends only on
the lease, and so needs no privilege beyond `UPDATE` on the row. A graceful
stop hands over faster than the lapse, and before any of the work it drains:
the shutdown orchestrator fires the stop signal before its first phase
touches a row, a heartbeat-lost worker's `isolate_self` arms the same
signal on entry, and the leader runtime's election loop - which also
observes the worker-wide `shutdown` event directly, since
non-orchestrator exits fire it without the orchestrator - parks on
either (no attempts, no renewals for the rest of the shutdown), and a
leader hands the row back right there - the fenced resign at shutdown
START, over a connection that survives the later close. A follower's next election cycle (or the resign
broadcast wake) elects while the stopping pod is still draining its jobs.
Failover from a holder that dies without a FIN is bounded by `leader_lease +
heartbeat_interval` plus one round trip.

A pod that keeps *winning* the row but cannot finish the assume (the
dedicated monitor and cron connections refuse to open (connection-count
pressure, a credential-factory outage) is handed back on the same budget.
The own-row arm lets it re-win every heartbeat, which refreshes the row's
lease and ping, so peers' lapse predicate never matches: left alone, nobody
leads for as long as the failure lasts, fleet-wide. The election loop
therefore anchors the first such failure's trust window and, once it is
spent, resigns the row through the fence (`_hand_back_unassumable_lease`,
fenced on the current win's term so a peer that already took over is never
deleted); the anchor is cleared by a successful assume or by an observed
election loss (a peer holds the row; a later win starts a fresh episode),
so a pod that re-wins while still broken hands the row straight back rather
than buying a fresh window. One failed open inside the window is a blip that
costs nothing: the own-row arm's cheap route back (a credential reload) is
exactly what that window preserves, and the worst case is the dead-leader
SLA plus the duration of one failing cycle's connection attempts (each
bounded by `reload_factory_timeout`, 30 s at defaults, so roughly
`leader_lease + heartbeat_interval + 30 s` ≈ 80 s at defaults): the bound
rests on the hand-back, not the lapse, because sub-lease re-wins keep
refreshing `expires_at` and the lapse backstop cannot fire while the pod
keeps winning.

### What the leader does

`MaintenanceLeader` runs fifteen cooperative loops in a `TaskGroup`:

1. **Election loop**: claims and renews the leadership lease.
2. **Watchdog**: detects a lost connection to Postgres on a dedicated monitor
   connection, faster than the renewal cadence would.
3. **Scheduled-wake (Sweep 3)**: promotes `scheduled` → `pending` when
   `scheduled_at <= statement_timestamp()` (a STABLE bound, so
   `jobs_scheduled_wake_idx` serves it as an index condition). Sends
   `pg_notify` after promoting to wake consumer loops. One bounded batch per
   one-second tick (`event_writer_batch_size` rows); a larger due backlog
   drains across ticks.
4. **Cron**: fires cron-scheduled actors at their declared cadence, at most
   `cron_tick_limit` schedules per one-second tick under the schema-qualified
   cron advisory lock (`taskq:cron:<schema>`, transaction-scoped).
5. **Sweep (Sweeps 1, 2, 4)**: **leader-only** (gated on `ctx.deps.leading()`,
   the trust-narrowed gate, not the bare event),
   runs every `sweep_interval` (default 30 s): `reclaim_expired_locks`
   (Sweep 1, uses `FOR UPDATE SKIP LOCKED`), `deadline_sweep` (Sweep 2), and,
   when the backend supports them, `sweep_leaked_reservation_slots` (Sweep 4),
   `sweep_expired_results`, `cleanup_stale_workers`,
   `sweep_expired_events`, `sweep_idle_keyed_rows`, `prune_closed_dead_letters`
   (`dlq_prune`: closed dead-letter episodes past
   `TASKQ_DLQ_CLOSED_RETENTION_PERIOD`; an open episode and a `redriven` episode
   whose source is still in `jobs` are never age-deleted), and
   `complete_stale_batches` (see [Batch Subsystem](#batch-subsystem)). The
   workflow recovery arms ride the same leader-only loop, gated on the backend
   implementing the workflow sweep surface (`workflow_sweeps_capable`, a
   class-level constant on `PostgresBackend` — not on the worker having
   compiled a workflow app): the cancelled-claim arm
   `wf_cancelled_claims` (Sweep 1's owner for cancel-flagged workflow nodes —
   see [Crash-reclaim interaction](#crash-reclaim-interaction)), the phantom
   ledger reaper, the hold-stamp reconcile, the loop-budget sweep and the
   nodeless-root reap.
   The
   keyed machinery also has a second, deliberately **not** leader-gated half
   on this same loop: every worker evicts its own registry's idle keyed
   reservations and rate limits and drains the pending reservation-reclaim
   set (a non-leader's registry would otherwise receive no periodic
   eviction). Every
   event-writing sweep is a bounded batch writer: one call transitions at
   most `event_writer_batch_size` rows in one short transaction carrying a
   server-side `statement_timeout`, and a non-empty call drains up to
   `sweep_drain_batches` batches per tick before leaving the remainder to the
   next tick (see [Maintenance Sweeps](guides/maintenance-sweeps.md) for the
   derivation).
6. **Emit-capacity drain**: wakes on the emit-capacity channel and drains durable pending intents; the channel is an accelerator, while the bounded maintenance selection remains the authority.
7. **Prune (Sweep 5)**: runs daily (default 03:00 UTC). Moves terminal jobs
   (`succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`) from `jobs` to
   `jobs_archive` once their per-status retention period has elapsed. Batched at
   10 000 rows per CTE; atomic move+delete within each batch. After job pruning
   completes, `prune_old_batches` deletes completed batch rows past the same
   cutoff (see [Batch Subsystem](#batch-subsystem)). Controlled by
   `TASKQ_PRUNE_*` settings.
8. **Archive expiry (Sweep 6)**: runs daily (default 04:00 UTC, 1 hour after
   prune). Hard-deletes rows from `jobs_archive` once their `expire_at` has
   passed. Cascades to `job_attempts_archive` (vanilla Postgres only: under
   hypertables the foreign key is dropped — no table may reference a
   hypertable — and chunk retention replaces the cascade, both tables
   registering policies from the same `archive_retention_period`, see
   [timescaledb.md](guides/timescaledb.md#what-the-conversion-does)).
   Controlled by `TASKQ_ARCHIVE_EXPIRY_*` settings.
9. **Queue-depth sampling**: samples queue counts every 15 seconds for OTel
   gauges.
10. **Reservation sampling**: samples reservation-slot usage every 15 seconds
   for OTel gauges.
11. **Backlog detection**: samples jobs-by-status and oldest-due-age gauges
    every `queue_depth_interval`. Deliberately **not** leader-gated, unlike
    every sibling sampler: a detector hosted behind the leadership gate emits
    nothing under the very failure (election loss, another schema holding the
    old-style lock) it exists to expose, so every worker samples.
12. **Stranded-jobs detector**: runs every 60 s. Warns about pending/scheduled
    rows that cannot make progress, with four distinct meanings on the `reason`
    label: `no_actor_config` (the actor has no `actor_config` row — e.g. the
    actor was removed from the registry but jobs remain enqueued; the row is
    invisible to every dispatch round), `unserved_queue` (no live worker serves
    the row's routing queue — likewise never dispatched), `stamp_unresolved`
    (a workflow row whose `metadata.hold` stamp points
    at a hold that is no longer `held`: the dispatch fence refuses it until
    the leader's hold-stamp reconcile clears the stamp), and
    `workflow_root_missing` (a workflow node whose run has lost its own
    `__flow__` root row — no claim fence admits it, since the body resolves
    from the root's stamp, and the run cannot progress; control-plane data
    corruption, the runbook owns the remedy).
13. **Queue-cap reconciliation**: reconciles stored `queues.max_concurrent` values against their slot buckets in bounded rotation batches, catching direct SQL edits and queues no live worker consumes.
14. **Queue-partition gauge sampling** (`leader.queue_partitions`): samples live held partition load in bounded keyset batches over `reservation_slots_partition_held_idx` on the `reservation_slots_interval` cadence and publishes the queue-only `taskq.queue.partition_active_count`, `taskq.queue.partition_saturated_count`, and `taskq.queue.partition_held_slots` gauges, clearing the cache to absent on batch failure or leader demotion.
15. **Rate-limit bucket sampling**: samples rate-limit bucket state for OTel gauges.

Failover SLA: a graceful stop resigns the row, so a follower's next election
cycle already finds it free, and the leader gap is `heartbeat_interval` plus
one round trip, about 11s at defaults. A killed leader resigns nothing, so
its `expires_at` stands until it lapses and the gap is `leader_lease +
heartbeat_interval` plus one round trip, about 50s at defaults. A pod that
wins the row but cannot assume it adds one failing cycle's connection
attempts on top (each bounded by `reload_factory_timeout`, 30 s at
defaults), about 80s at defaults.

---

## NOTIFY / Wake Mechanism

Source: `src/taskq/worker/notify.py`, `src/taskq/constants.py`.

### Channels

Six Postgres LISTEN channels are subscribed per worker (one connection, one
registry — see `notify_listener_loop`):

| Channel | Format | Payload |
|---|---|---|
| `taskq_wake_{tag}` | `wake_channel(schema)` | The changed row's dispatch-routing queue (empty = wake every subscriber; see below) |
| `taskq_events_{tag}` | `events_channel(schema)` | JSON: `{"type": "cancel", "worker_id": "...", "job_id": "..."}` |
| `taskq_worker_{tag}_{worker_id}` | `worker_channel(schema, worker_id)` | Same JSON format; no worker_id filtering needed |
| `taskq_leader_wake_{tag}` | `leader_wake_channel(schema)` | JSON `{"type": "leader_resigned", "worker_id": "..."}`: the resigning leader's vacancy broadcast, so a waiting pod re-elects instead of sleeping to its heartbeat tick |
| `taskq_qctrl_{tag}` | `queue_control_channel(schema)` | The queue name, on every `queues` row INSERT/UPDATE/DELETE. Its callback flushes the process's queue-state caches and then wakes only the subscribers polling that queue, so a resume drains immediately rather than at the next poll. `reconnect_backfill`: a reconnect is exactly the window those notifications were missed, so the reconnect pass replays it |
| `taskq_wf_emit_capacity_{tag}` | `wf_emit_capacity_channel(schema)` | The emit-capacity drain signal; only the current fenced leader arms its event, `reconnect_backfill` like the wake and queue-control entries |

`reconnect_backfill=True` on an entry means the reconnect path hands that
entry one simulated wake (its own channel, its own callback, empty payload)
after every LISTEN succeeds, so state cached from notifications (the queue
config, the armed capacity event) is re-read instead of trusted across the
gap.

`{tag}` is `schema_channel_tag(schema)`: the first 10 hex digits of
`sha224(schema)` (`taskq` → `124a200651`). Channels are Postgres identifiers
bounded by 63 bytes (`LISTEN` silently truncates a longer name and
`pg_notify` rejects it), while a schema name may itself be 63 characters, so
a channel that interpolated the schema stopped matching its listener past a
schema length (14 characters for the per-worker channel). The fixed-width tag
makes every channel's length independent of the schema; `check_channels_fit`
runs at settings load so a template change cannot reintroduce the cliff. The
wake trigger derives the same tag in SQL
(`left(encode(sha224(...), 'hex'), 10)`), so no channel can outgrow the
identifier limit. The progress channels
(`taskq:{tag}:progress:{job_id}`, `taskq:{tag}:tree:{root_job_id}`,
`taskq:{tag}:progress`) and the cron
commit-gate channel (`taskq_cron_commit_{tag}`) use the same tag.

Channel name helpers validate the schema identifier against `_IDENT_RE` before
hashing. Each schema gets its own set of channels, enabling multi-tenant
deployments on a single PG instance. The per-worker channel enables targeted
event delivery without fleet-wide fanout.

### Enqueue path

The wake is the `tr_notify_job_insert` row trigger's: `AFTER INSERT ON jobs
… WHEN (NEW.status = 'pending')`, it issues `pg_notify(wake_channel(schema),
NEW.queue)` for every row a worker can claim on arrival: `status = 'pending'`,
`deps_pending = 0`, and not the workflow run's `__flow__` root sentinel. The
payload names the row's queue, which the listener side filters on. An insert
that lands unclaimable — a dependency-blocked row (`deps_pending > 0`) or a
`__flow__` root — issues no wake. A dependency-blocked row later becomes
claimable through an `UPDATE`, which this insert trigger never observed; a
root remains a state container. The single and batch
INSERT paths issue no notify of their own and decide `status` server-side in
the INSERT (a future `scheduled_at` lands as `scheduled`), so the WHEN clause
is what keeps a future-dated enqueue from waking the fleet; Postgres coalesces
identical `(channel, payload)` notifications within a batch INSERT transaction
so a batch costs one delivery per distinct queue. The COPY path cannot decide
status in its write: its rows land as `scheduled` (the trigger stays silent)
and the fixup UPDATE that flips the runnable rows to `pending` issues one
`pg_notify` per distinct newly pending queue directly via `SELECT DISTINCT
queue`, so a future-dated COPY batch wakes nobody and a mixed batch wakes only
the queues that received runnable work without calling `pg_notify` once per
row. An app-side broadcast after the INSERT was
redundant with the trigger and produced a second delivery on a caller's bare
connection. A plain pool
enqueue is therefore exactly one statement, `INSERT … RETURNING *`, in autocommit.

An empty payload wakes every subscriber unfiltered: it comes from lock-expiry
reclaim (`reclaim_expired_locks`), admin retry (`retry_job`), an older producer
or trigger in a rolling deploy, a manual wake, or the reconnect backfill's
simulated wake. The non-empty payload is the row's routing queue. Lock-expiry
reclaim and admin retry re-pend rows by UPDATE (which the insert trigger does
not observe) and intentionally broadcast an empty payload because a re-pended
row follows its actor's current queue assignment, just as dispatch does, rather
than its retained original queue label. The scheduled promotion sweep resolves
the promoted rows' distinct dispatch-routing queues (following the actor's
current assignment for re-pended rows) and issues one queue-named notification
per distinct queue in a single `pg_notify` statement, so a worker serving an
untouched queue is not woken by a promotion on another.

### Consumer path

`notify_listener_loop` holds a dedicated `deps.notify_conn` (non-pooled, direct
DSN, TCP keepalives enabled) and subscribes to all six channels:

- **Wake channel**: the callback iterates `backend._wake_subscribers` and calls
  `event.set()` on each. The payload selects which subscribers wake (the queue filter); an empty payload wakes all of them.
- **Events channel**: `_make_events_callback` parses the JSON payload, checks the
  `"type"` discriminator (currently only `"cancel"`), and filters by `worker_id`.
  Matching cancel events set `backend._cancel_subscribers` events.
- **Worker channel**: `_make_worker_events_callback` does the same but without
  worker_id filtering (the channel is already targeted to this worker).
- **Leader-wake channel**: `_make_leader_wake_callback` accepts only a peer's
  `leader_resigned` envelope and arms the election loop's wake subscribers.
- **Queue-control channel**: `_make_queue_control_callback` clears every live
  queue-state cache, then applies the wake channel's queue filter. Reconnect
  backfill repeats that flush with an empty payload, which also wakes everyone.
- **Workflow emit-capacity channel**: `_make_wf_emit_capacity_callback` arms the
  current fenced leader's emit-capacity subscribers; durable intents remain the
  authority.

Consumer loops register via `backend.subscribe_wake()` (an async context manager)
which adds a fresh `asyncio.Event` to `_wake_subscribers` on enter and removes it
on exit. The consumer loop awaits the event; on wake it polls `dispatch_batch`.

The wake channel is schema-wide; the payload names the row's queue, so a subscriber's event
fires only when its served queue set includes that queue (an empty payload wakes everyone). A
worker for an unserved queue skips the claim round entirely; a filtered wake costs one fallback
poll interval, never work. After a round that came back short (fewer
rows than requested, or none) the producer waits a small jittered cooldown
(`_CLAIM_COOLDOWN_SECONDS`, 50 ms) before its next round; wakes and freed
slots that land meanwhile are folded into that one round. A full round
re-claims immediately, a wake that lands mid-round always yields one
follow-up round, and the fallback poll keeps its own cadence. The cost is up to
one cooldown of claim latency for a job that arrives right after a short
round.

A `_health_check_loop` runs concurrently with the listener, executing `SELECT 1`
on the notify connection at `notify_health_check_interval`. On failure it
reconnects with bounded exponential backoff (initial delay × 2, max 30s). After
reconnect, the callback is re-registered and fires once to drain any jobs that
arrived while disconnected. The reconnect uses `deps.notify_conn_factory` when
set (credential-provider-backed) so a factory deployment reconnects through the
same source rather than falling back to a stale DSN.

The health-check loop is deliberately exempt from watchdog detector 2 (stale-tick)
; see [Watchdog Subsystem](#watchdog-subsystem) for details.

---

## Shutdown Orchestration

Source: `src/taskq/worker/shutdown.py`.

### Shutdown phases

The worker uses a four-phase shutdown model. Each phase is recorded in
`deps.shutdown_phase` (a `ShutdownPhase` enum) **before** any per-phase work
begins, so health endpoints and consumers can observe the current phase:

| Phase | Value | Meaning |
|---|---|---|
| `NONE` | 0 | Running normally |
| `DRAINING` | 1 | Stop accepting new dispatch; re-pend locked-but-unstarted jobs (attempt refunded) |
| `CANCELLING` | 2 | Cooperative cancel of remaining in-flight jobs (set `cancel_event`, stamp the shutdown origin) |
| `FORCING` | 3 | Force-cancel grace: the first delivery only of `deliver_first_cancel(active.task)` (an attempt already cancelling or done takes no second cancel; an entry at `ABANDON_PENDING` is left to the abandon drain) — delivered even when a job's escalation PG write fails — plus `write_cancel_escalation(phase=2)` per job, which lands only on rows carrying an operator's cancel request |
| `RELEASING` | 4 | Release never-unwound jobs back to the fleet via `mark_interrupted` (the spent attempt stands, no refund; held behind the remaining termination budget **plus the watchdog's exit tail** past the deadline; the dump-interval check lag and the bounded pre-`os._exit` flush); operator-cancelled jobs are terminalised with the operator's own verdict (`mark_cancelled`, forced - the same fenced write the unwinding consumer races), never `abandoned` |

Phase ordering invariant: `NONE → DRAINING → CANCELLING → FORCING → RELEASING`.

### Signal handling

`install_signal_handlers` registers three signal handlers:

- **SIGTERM / SIGINT**: three-signal escalation counter.
  1. First signal: schedules `orchestrate_shutdown` via `loop.create_task`.
  2. Second signal: sets `escalate_event` to fast-advance CANCELLING → FORCING.
  3. Third signal: `sys.exit(1)` (Kubernetes SIGKILL is the hard backstop).
- **SIGHUP**: sets `deps.reload_event` to trigger a credential hot-reload
  (see `reload_credentials` in `deps.py`). Multiple SIGHUPs during a reload
  coalesce into one follow-up reload.
- **SIGUSR2**: calls `dump_task_stacks("sigusr2")` for an on-demand asyncio
  task-stack dump: live debugging without an image rebuild. Emits one
  structured log record per live task (name, coro qualifier, await-site
  frames) plus a raw stderr fallback. No locals or payload values are
  included.

SIGQUIT is not registered; it produces a core dump on Linux. Use `tini` or
`ulimit -c 0` for containerised deployments.

### Drain phase

`drain_local_queue_to_pending` issues a single bounded-timeout `UPDATE` that
clears the lock on rows where `locked_by_worker = $worker_id AND status =
'running' AND started_at IS NULL`: jobs the worker locked in its local queue
but never started executing. On pool exhaustion or connection error, it logs a
warning and returns 0 so the recovery sweep acts as the backstop.

### Orchestration

`orchestrate_shutdown` runs the four phases in order, then closes the
`leader_conn` (if TaskQ-owned) and sets `shutdown_event`. The close uses
`close_conn_bounded` so a dead PG cannot wedge shutdown on an unbounded close.
The `shutdown_event.set()` is ordered before the close park to stop the
election loop and release `_main`'s `await shutdown_event.wait()` inside the
`open_worker_deps` context, allowing the deps exit-stack guard to unwind
concurrently.

### The no-concurrent-run promise

An interruption release (`mark_interrupted`) is held back until the
interrupted actor has *provably exited*: the promise is that no other pod can
claim a row while this process might still run or touch the work. An async
actor proves it by unwinding (the `CancelledError` propagated through its
frames); a sync `def` actor proves it only when its executor thread finishes,
because `task.cancel()` cancels the await, never the thread; the transactional
path proves it when its tx task finishes unwinding the rollback. The consumer's
cancellation arm parks on the tracked exit handles, bounded by the remaining
termination budget and capped by the lease
(`lock_lease - heartbeat - write budget`: the heartbeat stops at
`shutdown_event`, so the park must never outlive the lease the reclaim sweep
reads), and releases `pending` (hold=0) only on a provable exit inside that
window; otherwise the release is `scheduled` behind the rest of the process's
exit window: the termination deadline **plus the watchdog's exit tail**
(check lag + bounded flush + render slack), because the deadline trip is not
instantaneous. An actor that outlives the window is still released, never
stranded.

The exit bound is **enforced, not modelled**: the shutdown watchdog stays
armed until every tracked actor handle is reaped (`await_tracked_actor_reap`
gates the disarm in the worker's exit path), so the process either exits
cleanly with no live actor; its remaining lifetime is bounded pool closes,
which touch no row, or the deadline trip `os._exit`s it with the
still-running thread inside, under the dedicated
`tracked-actor-outlived-teardown` reason. Without that gate the clean path
disarmed the watchdog and then joined the detached thread in
`asyncio.Runner.close()` (`THREAD_JOIN_TIMEOUT`, 300s): a released row became
claimable while its actor still ran. The alternative closure (a hard
`os._exit(0)` on every clean exit) is rejected because TaskQ is a library:
embedders run the worker in-process (the host's own CLI and worker
entrypoints), and
a hard exit on the clean path would kill the host's own cleanup. In-process
embedders with the watchdog enabled get the closure for free: the watchdog is
TaskQ's own task on the embedder's loop, and the trip semantics are unchanged.

The promise is scoped: it holds when the watchdog is enabled, or when the
platform SIGKILL lands by `termination_grace_period + exit tail`. With
`watchdog_enabled = false` there is no trip to enforce the bound, the hold
degrades to `lock_lease` (the bound the lease-expiry path already imposes),
and the platform grace must supply the ceiling the watchdog would have (see
the platform-grace window in docs/guides/workers.md).

The timeout path re-pends, and its coverage is narrower by construction. A
`start_to_close` timeout fires while the process is otherwise healthy: there
is no shutdown deadline to anchor an enforced exit on, so the timeout handler
cannot prove a sync actor's exit the way the interruption release can. What it
does is reuse the same exit-proof machinery before the re-pend: it parks on
the job's tracked exit handles, bounded by the exit-wait budget (the cleanup
grace when no shutdown anchors it), and re-pends with the retry decision's own
delay only on a provable exit inside that window. A sync actor still running
at the window's expiry defers the re-pend behind the release hold, the same
exit window the interruption release parks behind, but that deferral is a
bound, not a proof: a sync actor that outlives both the park and the release
window can still overlap a later re-claim of its retry. The enforced exit
boundary (the watchdog gate) protects the interruption release; the timeout
path's promise is exactly the park plus the deferral, and no more.

The deadline itself is enforced against the BODY, not just the clock. The
actor runs in its own task under a first-completed race with the deadline,
and three properties hold that a bare `wait_for` does not give. First, the
machinery's expiry raises its own marker (a private `TimeoutError` subclass),
so an actor that raises its own `TimeoutError` (a nested wait, a socket
read) is classified as the actor's failure, never as a deadline hit
(the queue-library conflation the private marker exists to prevent). Second, the deadline wins over the body: a
body that catches the expiry's cancellation and returns does not succeed
past its own time limit, the result is discarded and the attempt is a
timeout. Third, the deadline is not deferrable: a body whose `finally`
awaits (worse, awaits a shielded cleanup) cannot hold the attempt past the
deadline on the autonomous path, and past the deadline plus a bounded
exit-wait on the transactional path; the still-unwinding task is detached
tracked, the shutdown watchdog accounts for it, and the re-pend's
exit-proof park reads its handle. The unwind itself is never re-cancelled,
and how far "a finally honouring the deadline's cancellation gets to
finish" goes is path-scoped. On the autonomous path, unconditionally: the
body's connections are its own, nothing the machinery does can touch
them. On the transactional path the body runs inside
`transaction_conn.transaction()`, whose `__aexit__` answers the deadline's
marker with a ROLLBACK on the SHARED connection, so the transactional path
first bound-waits the unwind (the exit-wait budget) before the marker
propagates: the rollback runs on a quiesced connection instead of
colliding with the unwind's own statement on asyncpg's
one-operation-at-a-time guard, a collision that once replaced the marker
and made the row record `InterfaceError` instead of the truthful
`TimeoutError`. A hostile unwind outliving the budget proceeds detached --
the deadline's win survives, bounded by the budget -- and past the budget
the ROLLBACK can still collide with a hostile statement still in flight on
the shared connection. That residual collision is translated back to the
truthful timeout disposition at the capture boundary: the enforcement
stamps a rollback-collision window on the ctx at the moment the marker
starts propagating, and the transactional consumer re-labels an
`InterfaceError` arriving under that stamp (only the enforcement's own
rollback's collision can arrive under it, the body's own exceptions being
confined to its detached task once the deadline has fired) to the
`TimeoutError` the deadline path records, with its `job_timeout` log and
its timeouts metric. A body-caused `InterfaceError` never arrives under
the stamp and keeps its own class on the row.

#### The interruption release contract

TaskQ's interruption release rejects the at-least-once overlap other
queue libraries accept when they requeue a job whose worker died
mid-run: an interruption *releases with a hold sized to the releaser's
own enforced exit*, at the cost of one exit-window of latency for an
actor that outlives its budget. The heartbeat continues through the
drain, so a slow-but-alive worker's leases are not reclaimed out from
under it: the warm-shutdown convention of waiting for in-flight work
before exit, kept on the worker's own clock.

The `ShutdownWatchdog` (detector 1) runs concurrently outside the TaskGroup
and enforces `termination_grace_period` as a hard wall (see
[Watchdog Subsystem](#watchdog-subsystem)).

---

## Watchdog Subsystem

Source: `src/taskq/worker/_watchdog.py`, `src/taskq/worker/_transient.py`.

The watchdog is an in-worker hang/deadlock detection system with four
independent detectors and a terminal force-exit on trip. A wedged process
cannot be trusted to unwind gracefully, so a trip dumps diagnostics and calls
`os._exit(EXIT_WATCHDOG)` (exit code 2) with no further awaits: the
supervisor restarts the worker, and in-flight jobs are reclaimed by the
leader sweep on lock-lease expiry (the existing, tested recovery path).

### Detectors

| # | Detector | Mechanism | Location | Trip condition |
|---|---|---|---|---|
| 1 | Shutdown deadline | `ShutdownWatchdog` | Outside TaskGroup | Shutdown still incomplete after `termination_grace_period` |
| 2 | Stale loop ticks | `loop_watchdog_loop` + `LoopLiveness` | Inside TaskGroup | Interval-driven sibling loop hasn't ticked within `period × grace_factor` (floor `watchdog_stale_floor`) |
| 3 | Sibling contract | `_make_sibling_spawner` | In sibling spawner | A sibling returns cleanly while `shutdown_event` is clear (contract violation) |
| 4 | Event-loop lag | `LoopLagWatchdog` | Daemon thread | Event loop hasn't scheduled a beat within `watchdog_loop_lag_budget` |

**Why detectors 1 and 4 live outside the TaskGroup:** as TaskGroup children,
they would be cancelled by the very sibling crash they exist to catch.
`ShutdownWatchdog` parks on `shutdown_event` and is only active during
shutdown. `LoopLagWatchdog` runs on a daemon thread because a fully blocked
event loop cannot run an in-loop detector, and `asyncio.all_tasks` is not
thread-safe.

### Trip semantics

`trip(detector, reason)` is the terminal path for detectors 1, 2, and 3:

1. Increments `taskq.worker.watchdog_trips_total` (labelled by detector).
2. Emits a critical structured log record.
3. Calls `dump_task_stacks` (one record per live task).
4. Flushes stdout/stderr.
5. Best-effort OTel metrics flush on a daemon thread with a 2-second join
   deadline: a hung OTLP collector costs at most 2 seconds, never more.
6. `os._exit(EXIT_WATCHDOG)`: no further awaits.

Detector 4 (`LoopLagWatchdog`) follows the same pattern but inlines the dump
(`faulthandler.dump_traceback` for thread frames) because it runs off-loop
and cannot use `asyncio.all_tasks`.

### Task-stack dump

`dump_task_stacks(reason, *, detector, tasks)` is the single implementation
behind four callers:

- The trip dump (detectors 1, 2, 3).
- The SIGUSR2 handler (on-demand, via `shutdown.py`'s signal handler).
- The `/tasks` health endpoint (when `health_tasks_enabled=True`).
- The straggler logger (still-alive siblings during shutdown).

Each call emits one structured log record per live asyncio task (task name,
coro qualifier, await-site frames as `file:line`), plus a raw stderr fallback
so the dump survives a broken logging pipeline. No locals or payload values
are included: the dump reveals code structure and file paths only.

### LoopLiveness

`LoopLiveness` is the per-loop monotonic tick registry used by detector 2.
Interval-driven loops call `tick(name, period=...)` once per iteration. The
staleness budget is `period × grace_factor` with a `watchdog_stale_floor`
minimum (default 10s) so tiny test intervals cannot false-trip under load.
Loops that never tick (event-driven: notify listener, consumers, reload
coordinator) are not tracked; they are covered by detectors 1, 3, and 4
instead.

Gated loops (e.g. the leadership watchdog) call `forget(name)` when their
gate closes, so a legitimately stopped loop doesn't false-trip. The loop
re-registers on its next tick when the gate reopens.

Thread-safety: `ages()` is called from the `LoopLagWatchdog` daemon thread
while the event-loop thread mutates `_ticks` via `tick()` and `forget()`. A
`threading.Lock` guards all access; a separate lock guards the OTel gauge
cache. Lock order is always `LoopLiveness._lock → _tick_age_cache_lock`.

### ShutdownWatchdog (detector 1)

Lives outside the worker TaskGroup. Parks on `shutdown_event`; once set,
counts down `termination_grace_period` (finally making that setting
enforceable rather than validation-only). While counting:

- Logs one `shutdown-watchdog-armed` record at the start (deadline, dump
  threshold).
- Logs straggler dumps (names + await sites of still-alive siblings) every
  `watchdog_dump_interval`, but only once the shutdown has consumed at least
  `watchdog_dump_after_fraction` of its hard budget (default 0.5; only in
  the back half). A drain in its front half is within expectations and stays
  quiet.
- On deadline: `trip("shutdown-deadline", ...)`.
- On clean exit: cancelled by `_main`, records `shutdown_duration_seconds`.

The deadline is anchored on the **first shutdown signal** (not
`shutdown_event.set()`) because orchestration spends the cancel/cleanup
graces before `shutdown_event` is set; anchoring on the event alone would
double-count them against `termination_grace_period`.

### LoopLagWatchdog (detector 4)

A daemon thread that measures event-loop scheduling lag. Arms after
`watchdog_loop_lag_startup_grace` seconds or the first liveness tick,
whichever comes first: import-heavy startup and DI bootstrap must never
trip it. On each poll interval (`watchdog_check_interval`, default 1s):

1. Checks if armed (startup grace elapsed or any liveness tick landed).
2. Computes lag = `now - last_beat`.
3. If lag > `watchdog_loop_lag_budget` (default 30s): trips inline (critical
   log + `faulthandler.dump_traceback` + metrics flush + `os._exit`).
4. Otherwise: `loop.call_soon_threadsafe(self._beat)` schedules the next
   beat on the event loop. If the loop is closed (`RuntimeError`), the
   thread exits cleanly.

The thread catches `BaseException` and logs loudly rather than dying
silently: a dead watchdog thread takes detector 4 with it, leaving the
worker unprotected with no indication.

### Stale-tick sweep (detector 2)

`loop_watchdog_loop` runs inside the worker TaskGroup. Every
`watchdog_check_interval` (default 1s), it calls `liveness.ages()` (which
also updates the OTel tick-age gauge) and `liveness.stale()`. If any loop is
stale, it trips. Deliberately parked loops (notify listener, consumers,
reload coordinator) have no cadence and are not tracked; they are covered
by detectors 1, 3, and 4.

### Sibling-contract check (detector 3)

Lives in the sibling spawner (`_make_sibling_spawner`), not in
`_watchdog.py`. A sibling returning cleanly while `shutdown_event` is clear
is a contract violation: siblings are long-lived loops that should only
exit on shutdown. The violation is re-raised, which propagates into the
TaskGroup and tears the worker down (the watchdog's other detectors then
ensure the process exits).

### Transient error handling

Source: `src/taskq/worker/_transient.py`.

Every long-lived worker loop that awaits Postgres treats the same set of
errors as "PG is having a moment; log and retry next tick".
`TRANSIENT_PG_ERRORS` is the single tuple that defines this set: one home
for every transient shape, so any error a site learns, every site learns:

- `TimeoutError` (client-side deadlines)
- `PostgresConnectionError` (connection gone)
- `InterfaceError` / `OSError` (unusable connection / dead socket)
- `QueryCanceledError` (server-side command_timeout)
- `AdminShutdownError` (57P01, PG restart/shutdown)
- `CannotConnectNowError` (57P03, PG in crash recovery)
- `TooManyConnectionsError` (53300, server saturated)
- `DeadlockDetectedError` / `SerializationError` (40P01/40001, retry pair)
- `IdleSessionTimeoutError` / `IdleInTransactionSessionTimeoutError`

Deliberately excluded: auth failures (`InvalidPasswordError` et al.) are not
transient for static DSNs and must not retry silently.

`UnexpectedLoopErrorGuard` is the per-loop backstop for errors **outside**
the transient set. It tolerates isolated surprises with a loud, distinct,
alertable record per occurrence, but re-raises after `max_consecutive`
(default 5) consecutive unexpected errors, so a permanent fault (a code
bug, not a PG blip) still kills the worker deliberately instead of retrying
forever into a zombie that ticks but does no work. Only a fully successful
work iteration resets the streak; an idle or transiently-failing iteration
must not buy the fault more time.

The heartbeat loop is the deliberate exception to the guard: its unexpected
failures count toward the same `max_heartbeat_failures` isolate threshold as
its transient failures (one ledger, one reset-on-success rule, the halfway
early warning and the miss counter shared). Two reasons. The guard's exit is
deliberately fatal, the loop dies by exception and recovery falls to the
lease-expiry sweeps, while the heartbeat's own doctrine is stronger:
`isolate_self` proactively transitions the running rows (`pending` /
`crashed` / `cancelled`, with `HeartbeatLost` attempt rows) on a fresh direct
connection before signalling shutdown, and the loop that keeps every lease
alive is the one component that must never die by exception. And the lease
arithmetic is sized against this one threshold: the renewal gate's floor is
`(max_heartbeat_failures + 1)` failed beats, so a second, independent budget
for the unexpected arm would desynchronise the isolate decision from the
floor the `lock_lease` invariant enforces.

### Watchdog settings

| Setting | Default | Description |
|---|---|---|
| `watchdog_enabled` | `True` | Master switch for all four detectors |
| `watchdog_loop_lag_budget` | 30s | How long the event loop may go without scheduling before detector 4 trips |
| `watchdog_loop_lag_startup_grace` | 30s | Grace before detector 4 arms (import/DI startup) |
| `watchdog_tick_grace_factor` | 5.0 | Multiplier on loop period before its tick is stale (detector 2) |
| `watchdog_stale_floor` | 10s | Minimum staleness budget for any loop |
| `watchdog_dump_interval` | 5s | Interval between straggler logs during shutdown (detector 1) |
| `watchdog_dump_after_fraction` | 0.5 | Fraction of shutdown deadline before straggler dumps begin |
| `watchdog_check_interval` | 1s | Poll cadence for stale-tick sweep and loop-lag thread |

A load-time invariant checks that `dispatcher_command_timeout + loop_period`
fits within the staleness budget `max(period × grace_factor, stale_floor)`
for every bounded loop, so a timeout-capped iteration can never false-trip
the stale-loop detector on a healthy worker.

### Relationship to worker lifecycle

The watchdog monitors all worker sibling loops but is deliberately not a
component those loops depend on:

- **Leader loops** (election, sweeps, cron, scheduled-wake): tick
  `LoopLiveness` once per iteration. The `dispatcher_command_timeout`
  invariant ensures a stalled-PG iteration errors the loop instead of
  hanging past the staleness budget. Transient PG errors are swallowed by
  `TRANSIENT_PG_ERRORS`; unexpected errors go through
  `UnexpectedLoopErrorGuard`.
- **Heartbeat loop**: ticks `LoopLiveness`. Cancel-poll and lock-renewal
  are bounded by `dispatcher_command_timeout`.
- **Notify listener**: deliberately exempt from detector 2 (stale-tick).
  Its cadence tracks IO, not progress; it returns early on legitimate paths
  (conn dropped, poll-fallback), and its reconnect backoff (up to 30s)
  would put the budget at the floor and trip during exactly the PG outage
  the reconnect logic exists to survive. Detectors 1, 3, and 4 cover it.
- **Producer loop**: ticks `LoopLiveness` with its poll interval as the
  period. The staleness invariant is checked at load time.
- **Consumers**: event-driven (not interval-driven), so not tracked by
  detector 2. Covered by detector 4 (loop lag) and the sibling-contract
  check (detector 3).
- **ShutdownWatchdog** interacts with `shutdown.py`'s
  `orchestrate_shutdown`: the orchestrator runs the four phases, and the
  watchdog ensures the total wall-clock doesn't exceed
  `termination_grace_period`.

---

## Rate Limiting Architecture

Source: `src/taskq/ratelimit/`.

### Backend options

`RateLimitBackend = Literal["redis", "postgres", "memory"]`

- `redis`: token-bucket and sliding-window using Lua scripts against Redis. Requires
  the `redis` extra.
- `postgres`: falls back to the `rate_limit_buckets` table (token bucket) or
  `rate_limit_window_entries` table (sliding window) in PG.
- `memory`: in-process only; useful for tests.

### `RateLimitRegistry`

Actors declare rate limits via `rate_limits: list[str | KeyedRateLimitRef | TokenBucket | SlidingWindow]`
and concurrency reservations via `reservations: list[str | KeyedReservationRef | ConcurrencyReservation]`
on the `@actor` decorator.
Plain entries are name strings resolved against statically pre-registered primitives;
`KeyedReservationRef` / `KeyedRateLimitRef` entries lazily materialize a per-key primitive
from the job payload on first acquisition. At startup,
`ProviderRegistry.validate(...)` (`src/taskq/_di/registry.py`) runs the DI
validation algorithm in `src/taskq/_di/_validate.py::run_validation`, which
includes a phase that checks each actor's static `rate_limits` and `reservations`
name entries against the `RateLimitRegistry`'s registered names, raising
`MissingProvider` for unknown names.

The registry is an ownable, injectable dependency. `worker_main`/`_main`
accept `rate_limit_registry=`; resolution order is explicit argument →
`RateLimitRegistry` **value** provider at `Scope.LOOP` in the user DI registry
(factory/class providers raise `TypeError` at bootstrap; non-LOOP scope and
explicit+DI co-presence likewise)
→ the module-level `registry` singleton (the backwards-compatible default).
Actor-declared primitive instances are collected into the resolved registry
at bootstrap before `validate()` runs. The admin app mirrors the same default
via `create_router(..., rate_limit_registry=)` → `app.state.taskq_rate_limit_registry`
→ `Depends(get_rl_registry)`. Keyed idle-eviction sweeps run on every
worker's own registry (not leader-gated) since eviction is process-local
bookkeeping.

In addition to actor-declared reservations, the worker registers and keeps live a fleet-wide
`ConcurrencyReservation` per queue while the `queues.max_concurrent` column is set
(via `queue_concurrency_reservation_name(queue)`) - refreshed on every queue-control
notification and on a bounded fallback poll - and prepends it to the acquire list at
dispatch time; see the [Queue-level concurrency cap](guides/rate-limiting.md#queue-level-concurrency-cap)
guide section for details. For `round_robin` queues carrying `queues.max_concurrent_per_key`,
the same refresh publishes per-queue partition policies, and both vanilla dispatch and
workflow execution prepend a worker-constructed `QueuePartitionReservationRef` (keyed by
`(admission_queue, COALESCE(fairness_key, '__null__'))` under
`taskq:global:partition:<queue>:<sha256_hex>`) whose slot bucket is lazily materialized and
reconciled against the `queues` row under `FOR SHARE`; see
[Per-partition concurrency budget](guides/rate-limiting.md#per-partition-concurrency-budget).

### Dispatch integration

Before executing the actor body, `consume_one_job` checks the rate-limit decision.
The already-validated payload model (constructed in `dispatch_one_job` and passed as
`validated_payload`) is passed to `acquire_for_actor`. `KeyedRateLimitRef` and
`KeyedReservationRef` declare a required `payload_type`; the registry validates the payload
against it and `key_fn` always receives the validated Pydantic model:
- If `RateLimitDecision.allowed`: proceed.
- If denied with `retry_after`: call `mark_retry_after(delay=retry_after)` and
  release the job back to `scheduled` status without consuming the retry budget
  (when `consume_budget=False`).

Reservation slots are pre-allocated in `reservation_slots` rows and held with a
lease for the job's duration; `extend_reservation_leases` renews them on heartbeat.

---

## Clock Domains

TaskQ runs two independent clocks: the PG server clock (`clock_timestamp()` /
`now()` in SQL) and each process's Python wall clock (the injectable
`Clock` in `src/taskq/backend/clock.py`). Divergence between them (NTP drift,
VM pause) is a production reality, so the architecture rule is **one arbiter
per predicate (the data store that owns the row also owns the time it is
compared against)**:

- Every skew-sensitive timestamp decision lives in the SQL statement that owns
  its predicate: lease/liveness writes and expiry checks, sweep and dispatch
  gates, retry/retry-after guards, rate-limit window predicates and
  TAT/token epoch math (`EXTRACT(EPOCH FROM clock_timestamp())`), and the cron
  due-check, catch-up cutoff, and beyond-window recompute (read inside the
  tick's transaction). This now includes the retry path end-to-end:
  `mark_failed_or_retry` takes a *delay*: the backend derives
  `scheduled_at = now() + delay`, the scheduled/pending status, AND the
  `schedule_to_close` deadline outcome from its own clock in one statement;
  the Python retry classifier (`taskq.retry.RetryClassifier`) decides
  retry-kind and backoff only and takes no deadline and no clock input, so
  no second, skewable arbiter can disagree with the SQL.
- Known residual: the enqueue-time singleton collision hint
  (`SingletonCollisionError.retry_after`) mixes domains *by design* (a
  server-read `schedule_to_close` minus a Python now) to steer the
  caller's retry timing. It is advisory metadata only and is never stored
  or compared as a predicate.
- Rate-limit Lua scripts read Redis `TIME` (`redis.call('TIME')`) rather than a
  client-supplied timestamp, so multi-node fleets share one clock; scripts are
  non-deterministic but replication-safe under Redis ≥ 5 effect replication
  (see the [EVAL docs](https://redis.io/docs/latest/commands/eval/)). The
  in-memory limiter backends keep their injected `Clock`: a single process is
  a single domain by construction.
- `JobsClient.create_schedule` and `JobsClient.converge_schedule` seed
  `next_fire_at` anchored to the backend's own clock (for Postgres backends,
  computed from the **server** clock — the same arbiter the cron due-check and
  catch-up recompute use — so app↔DB skew does not shift the first fire). For
  timing updates, `Backend.update_schedule` locks the schedule row
  (`SELECT ... FOR UPDATE`), reads `clock_timestamp()` from the server clock,
  and recomputes `next_fire_at` atomically only when the effective
  `(cron_expr, timezone, dst_strategy)` tuple actually changes. The in-memory
  backend keeps its injected `Clock`: a single process is a single domain by
  construction.
- Known residual: ephemeral progress events (Redis pub/sub → SSE, built in
  `src/taskq/progress/_publish.py`) carry a `ts` stamped from the publishing
  process's clock (`datetime.now(UTC)`), not the PG clock. They are ordered
  by `seq`, never persisted, and never used as a predicate, so neither
  ordering nor correctness is affected, but under app↔DB skew the
  timestamps the UI shows for progress/state-change events can disagree with
  the `job_events.occurred_at` values recorded server-side for the same job.

---

## Data model

Source of truth: `src/taskq/migrations/` (the `CREATE TABLE` statements and
the `COMMENT ON` annotations the migrations carry). The three core tables'
roles and the archive tiers are described in [Schema Design Decisions](#schema-design-decisions);
the `jobs` / `job_attempts` / `job_events` subsections below are the column-level
reference for the hot path, transcribed from those comments.

### Tables at a glance

Every table lives inside the taskq schema (see [Multi-schema coexistence](guides/maintenance-sweeps.md#4-multi-schema-coexistence));
nothing is in `public`.

| Table | Holds | Written by |
|---|---|---|
| `jobs` | Current snapshot of every live and terminal job, including the retry curve stamped at enqueue (`retry_base_seconds`, `retry_cap_seconds`, `retry_backoff`, `retry_jitter`) so a reclaim can reconstruct the policy. | enqueue, dispatch claim, consumer terminal writes, sweeps |
| `job_attempts` | Per-attempt history, keyed `(job_id, attempt)`; cascades from its job. | consumer, reclaim/deadline sweeps, heartbeat isolate |
| `job_events` | Immutable append-only transition/cancel/heartbeat/progress log; the cursor `watch_events` and `poll_reclaim_events` resume from. | consumer, sweeps, cancel/retry paths, progress flush |
| `job_events_prune_state` | The event-retention watermark: highest `job_events` id a retention deleter has committed below-or-at. A stream cursor behind it fails visible (`EventRetentionGapError`). | event-retention and terminal-prune sweeps |
| `jobs_archive`, `job_attempts_archive` | Terminal rows moved out of the hot tables by the daily prune sweep, hard-deleted by archive expiry once `expire_at` passes. | prune / archive-expiry sweeps |
| `workers` | Worker liveness and membership: hostname, pid, queues, `worker_label`, `workgroup_instance`, `last_seen_at`. | worker heartbeat, `cleanup_stale_workers` |
| `maintenance_leader` | The leadership row lease: `worker_id`, `elected_at`, `last_seen_at`, and the holder-written `expires_at`. The row alone decides the election (see [Leader Election](#leader-election)). | `leader_conn` claim/renew/resign |
| `actor_config` | The per-actor config row: `max_concurrent`, `max_pending`, `queue`, retry defaults, `result_ttl`, structural `metadata`. Under `capacity_owner="operator"`, stored capacity values (`max_concurrent`, `max_pending`, `result_ttl`) win over decorator literals; queue and metadata have separate ownership rules. | `sync_actor_config`, `taskq actor-config *` |
| `queues` | Registered queue names and their `mode` (`strict_fifo` / `round_robin`), `max_concurrent`, `max_concurrent_per_key`, and `paused_at`. | dispatch/actor-config registration, `taskq queues *`, Admin UI |
| `cron_schedules` | One row per `(actor, name)`: expression, timezone, DST strategy, `next_fire_at`, enable state and failure strikes. | worker registration/tick, client schedule CRUD, Admin UI |
| `reservation_slots` | The physical concurrency slots, keyed `(bucket_name, slot_index)`, with the holder `job_id`, `held_by_worker_id`, lease and the `keyed`/`draining` markers. This table is the cap's authority, never an in-process counter. | `sync_slots`, acquire/release, lease sweeps |
| `rate_limit_buckets`, `rate_limit_window_entries` | Postgres-backed token-bucket / sliding-window state, whether Postgres is the declared backend or the Redis fallback. | PG limiter backends, keyed-bucket publication, admin reset |
| `batches` | Batch lifecycle for `enqueue_batch` / `wait_for_batch`: expected size, failure policy, terminal state. | client and in-actor batch enqueue, consumer terminal outcomes, `complete_stale_batches` |
| `dead_letter_entries` | The formal dead-letter queue: one episode per terminal `failed` / `crashed` transition (except a workflow run's `__flow__` root), referencing the source job's id, attempt, actor, queue, error class and structural `dlq_reason`. No payload, traceback or result is duplicated here. | the `dead_letter_entry_capture` trigger on `jobs` (so every terminal writer is covered), the source-reopen trigger, operator redrive/discard, `dlq_prune` |
| `wf_edge` | The workflow dependency-edge ledger; the join counter's only truth source. | workflow fork and join |
| `wf_join_fire` | The exactly-once join fire ledger, `UNIQUE(join_job_id)`. | join finalize |
| `wf_outbox` | The fired join's consumer bindings, drained idempotently. | join finalize, outbox drain |
| `wf_step_ledger` | Attempt records whose claim arbiter keys `(flow, step, map_index, attempt, claim_epoch)`; the unique index physically blocks double-recording one claim. | workflow runner |
| `wf_signals` | Human-in-the-loop hold rows: the row is the truth, the notification only a knock. A partial unique index covers unresolved holds, each hold carrying its own `hold_epoch`. | workflow hold/resolve, `taskq flows *` |
| `wf_node_progress`, `wf_node_stream` | The progress STATE channel (latest-wins per `(node, channel)` plus an occurrence counter) and the bounded append-only STREAM ring. | workflow progress writers |
| `wf_step_cache` | The cross-run step cache, content-addressed by code-version hash plus canonical input, success-only, with an in-DB TTL. | workflow runner, retention sweep, `taskq wf cache *` |
| `wf_emit_capacity`, `wf_emit_intent_rotation` | One row per bounded run carrying its immutable bound plus wake/handled promotion-intent generations, and the singleton fairness-rotation cursor. Neither stores capacity totals or executable work. | workflow creation, emit-capacity drain |
| `wf_rootless_sweep_state` | The persisted cursors of the rootless flow-history walks, one row per arm. | workflow recovery sweeps |
| `schema_migrations` | The applied-migration ledger: `version` (`{version}:{phase}`) → the SHA-256 checksum recorded when it ran. | the migration runner |
| `admin_audit` | Audit trail of administrative and workflow-operator mutations: principal, action, target, reason, extras. No FK to `jobs` (it must outlive pruned targets). | Admin UI, administrative CLI commands, workflow API mutations |
| `saml_replay_store` | Cross-replica single-use store for SAML assertion IDs and answered AuthnRequest IDs, each with an expiry. | SAML admin auth |

### `jobs` (the hot table)

Current snapshot of every job, live and terminal (until pruned to
`jobs_archive`). `status` is the `{schema}.job_status` enum — the eight
values and their transitions are in [State Machine](#state-machine).

| Column | Type | Notes |
|---|---|---|
| `id` | `uuid` | Primary key (UUIDv7). |
| `actor` | `text NOT NULL` | Actor name. Plain text, no FK to `actor_config` (deregistration keeps terminal history queryable). |
| `queue` | `text NOT NULL` | Queue assignment. |
| `identity_key` | `text` | "User-derived logical work unit. Used for serialization and unique-for. NOT idempotency." |
| `fairness_key` | `text` | "User-derived cohort key. NULL collapses to one cohort via COALESCE in dispatch. Workflow rows are stamped at birth (their run's `flow_id`), so each run is its own cohort." |
| `payload` | `jsonb NOT NULL` | The actor's input. |
| `payload_schema_ver` | `int NOT NULL DEFAULT 1` | Payload discriminator version. |
| `status` | `job_status NOT NULL DEFAULT 'pending'` | See [State Machine](#state-machine). |
| `priority` | `smallint NOT NULL DEFAULT 0` | Dispatch order within a queue. |
| `attempt` | `smallint NOT NULL DEFAULT 0` | The displayed, saturating retry counter. |
| `claim_epoch` | `bigint NOT NULL DEFAULT 0` (migration `01.00.18_02`) | "Non-saturating claim-epoch fence. Bumped by exactly 1 on every successful dispatch claim"; worker-owned terminal and hand-back writes fence on it (the `mark_abandoned` exception is in Key Invariant #3). |
| `max_attempts` | `smallint NOT NULL` | Retry budget; ceiling `MAX_ATTEMPTS_SMALLINT_CEILING` (32767). |
| `retry_kind` | `text NOT NULL` | `transient` / `indefinite` / `non_retryable` (CHECK-constrained). |
| `retry_base_seconds`, `retry_cap_seconds`, `retry_backoff`, `retry_jitter` | migration `01.00.12_03` | The actor's retry curve, stamped on the row so a reclaim can reconstruct the policy. |
| `schedule_to_close` | `timestamptz` | Total-deadline, enforced in SQL at the retry write. |
| `start_to_close` | `interval` | Per-attempt deadline. |
| `heartbeat_timeout` | `interval` | Holder-liveness promise enforced by the reclaim sweep. |
| `created_at`, `scheduled_at` | `timestamptz NOT NULL DEFAULT now()` | `scheduled_at` is when the attempt *became due*; deferrals and retries re-stamp it (see [Operational Insights](guides/insights.md#what-every-consumer-must-know-first)). |
| `started_at`, `finished_at` | `timestamptz` | Current attempt's start / terminal time. |
| `last_heartbeat_at` | `timestamptz` | Worker heartbeat. |
| `locked_by_worker` | `uuid` | Owning worker. No FK to `workers(id)` (see [Schema Design Decisions](#no-fk-on-locked_by_worker)). |
| `lock_expires_at` | `timestamptz` | Lease expiry; the reclaim sweep reads it. |
| `cancel_requested_at` | `timestamptz` | When cooperative cancellation was requested. |
| `cancel_phase` | `smallint NOT NULL DEFAULT 0` | "0 = no cancellation; 1 = cooperative cancel requested; 2 = force cancel issued." |
| `error_class`, `error_message`, `error_traceback` | `text` | Terminal failure verdict; "Last attempt error only. Full per-attempt history in job_attempts table." |
| `progress_state` | `jsonb NOT NULL DEFAULT '{}'` | Last progress snapshot written by the worker. |
| `progress_seq` | `bigint NOT NULL DEFAULT 0` (widened from `int` by `01.00.20_03`) | Strictly-monotone progress sequence. |
| `result` | `jsonb` | The actor's return value, TTL-governed by `result_expires_at`. |
| `result_size_bytes`, `result_expires_at` | `int` / `timestamptz` | Result size and TTL stamp. |
| `idempotency_key` | `text` | "Caller-provided. Used to make enqueue idempotent. Distinct from identity." |
| `idempotency_scope` | `text NOT NULL DEFAULT ''` (migration `01.00.03`) | "Namespacing scope for idempotency_key"; NOT NULL because Postgres unique indexes treat NULL as distinct. |
| `trace_id`, `span_id` | `text` | OTel trace correlation. |
| `metadata` | `jsonb NOT NULL DEFAULT '{}'` | Row-contract dict (`batch_id`, `singleton`, `awaiting`, ...); GIN-indexed. |
| `tags` | `text[] NOT NULL DEFAULT '{}'` | Free-form labels for filtering and `cancel_where`; GIN-indexed. |
| `snooze_count` | `int NOT NULL DEFAULT 0` (migration `01.00.08`) | "Coalesced count of non-consuming deferrals (Snooze, RetryAfter(consume_budget=False)) since enqueue." |
| `rate_limit_blocked_count` | `int NOT NULL DEFAULT 0` (migration `01.00.08`) | "Coalesced count of admission denials (reservation/rate-limit) since enqueue." |
| `interrupt_count` | `int NOT NULL DEFAULT 0` (migration `01.00.12_02`) | "Times a running attempt of this job was released back to the queue by a worker shutdown." The released claim's attempt increment is **spent, not refunded** — the attempt started executing, so it stands; see the `running → pending/scheduled` row above and `guides/retries.md`. |
| `assignment_routed` | `boolean NOT NULL DEFAULT false` (migration `01.00.12_05`) | Workgroup assignment-routing marker. |
| `parent_id` | `uuid` (migration `01.00.23_01`) | The fan-out ledger: the enqueuing parent's job id, stamped by every child enqueue made under a parent's context (the sibling of tag inheritance, set at worker entry). **Plain column, deliberately no foreign key**: an FK would key-share-lock the parent row per child insert and block a retention purge of a parent while children pend; a dangling `parent_id` (parent purged, children pending) is a defined, harmless state — the pending-children count never joins to the parent row. Served by the partial index `jobs_parent_pending_idx` (`WHERE status IN ('pending','scheduled') AND parent_id IS NOT NULL`), the predicate the client's `backpressure()` count repeats verbatim. Mirrored into `jobs_archive`. |

### `job_attempts` (per-attempt history)

"Full history of every execution attempt of every job. Pruned with parent
job via ON DELETE CASCADE." Primary key `(job_id, attempt)`.

| Column | Type | Notes |
|---|---|---|
| `job_id` | `uuid NOT NULL` | FK to `jobs(id)` ON DELETE CASCADE. |
| `attempt` | `smallint NOT NULL` | 1-indexed attempt number. |
| `started_at` | `timestamptz NOT NULL` | Attempt start. |
| `finished_at` | `timestamptz` | Attempt end (`NULL` while running). |
| `outcome` | `text` | "Valid values: succeeded, failed, snoozed, cancelled, crashed. Error class distinguishes sub-types (e.g. DeadlineExceeded, WorkerCrashed, MaxAttemptsExceeded)." — the outcome vocabulary every attempt-quality query groups by. |
| `error_class`, `error_message`, `error_traceback` | `text` | This attempt's failure. The message is scrubbed; the traceback strips rejected validation inputs but may retain PostgreSQL `DETAIL:` row values inside the database trust boundary. |
| `duration_ms` | `int` | Attempt wall-clock duration. |
| `worker_id` | `uuid` | FK to `workers(id)` ON DELETE SET NULL. |
| `metadata` | `jsonb NOT NULL DEFAULT '{}'` | Attempt-level detail. |
| `due_at` | `timestamptz` (migration `01.00.20_04`) | The claim-time due time this attempt was dispatched against; `NULL` = a pre-migration attempt (historical due times are unrecoverable). A retry chain reconstructs as `due_at(k) → started_at(k) → due_at(k+1)`. |

### `job_events` (the audit log)

Immutable, append-only; "Event type; one of: state_change | cancel_request |
heartbeat_miss | progress" (`job_events.kind`). Rows are deleted by cascade
when the parent job is pruned and are NOT archived. The events-prune
watermark (`job_events_prune_state`, migration `01.00.20_02`) bounds what
retention may delete — a resumed stream cursor behind it raises
`EventRetentionGapError` rather than silently skipping the hole. Two read
seams serve this log: `Backend.poll_reclaim_events` (the crash-reclaim
outbox slice, behind `TaskQ.watch_reclaims`) and the general forward cursor
`Backend.poll_job_events` (behind `TaskQ.watch_events` / `taskq.events`).

| Column | Type | Notes |
|---|---|---|
| `id` | `bigserial` | Primary key; the cursor `watch_reclaims` and `TaskQ.watch_events` resume from. |
| `job_id` | `uuid NOT NULL` | FK to `jobs(id)` ON DELETE CASCADE. |
| `occurred_at` | `timestamptz NOT NULL DEFAULT now()` | Server-side time. |
| `kind` | `text NOT NULL` | `state_change` / `cancel_request` / `heartbeat_miss` / `progress`. |
| `detail` | `jsonb NOT NULL DEFAULT '{}'` | Kind-specific payload. |

### The read models

Two Python projections mirror these tables; neither is the storage shape:

- `EventRow` (`taskq.backend._protocol`) — the backend-level read model of a
  `job_events` row: `event_id`, `job_id`, `occurred_at`, `kind` (the
  column's own unconstrained `text`, so a kind a future writer mints reads
  back verbatim; `EVENT_KIND_*` names the column's documented kinds), `detail`.
- `JobEvent` (`taskq.client._taskq`, a frozen pydantic model) — the
  point-in-time snapshot `TaskQ.stream()` yields: `job_id`, `status`,
  `progress_state`, `progress_seq`, `terminal` (the final event always has
  `terminal=True`). Fields are deliberately flat so callers can forward the
  event as JSON without transformation.

## Schema Design Decisions

Source: `src/taskq/migrations/`.

### Forward-only migrations

Migrations only ever ADD to the schema. Destructive changes (DROP COLUMN, DROP
TABLE) require a `post` migration applied after all workers are on the new version.
The `pre`/`post` phase distinction is explicit in the filename and prevents
rolling-deploy races.

### `{schema}` placeholder

Every migration uses `{schema}` as a placeholder for the Postgres schema name.
The migration runner substitutes it at apply time after validating the name against
`_IDENT_RE`. This enables multi-tenancy: multiple isolated TaskQ instances can
coexist in the same Postgres cluster in different schemas.

**Never hardcode the schema name** in SQL files or application code. Always use
the placeholder in SQL files and `_IDENT_RE`-validated interpolation in Python.

### `jobs` vs `job_attempts` vs `job_events`

- `jobs` is the hot table. Columns hold the current snapshot: `status`,
  `attempt`, `claim_epoch`, `locked_by_worker`, `error_class`, `result`, etc.
- `job_attempts` records every execution attempt with outcome, duration, and
  error. Pruned via `ON DELETE CASCADE`.
- `job_events` records every state transition and cancel request as an immutable
  audit log. Also pruned via `ON DELETE CASCADE`.

`attempt` is the displayed, saturating retry counter; `claim_epoch` is its
non-saturating fencing twin, a `bigint` bumped by exactly 1 per claim and
compared by worker-owned terminal and hand-back writes (the `mark_abandoned`
exception is in Key Invariant #3). See `01.00.18_02_pre_claim_epoch.sql` for
the invariant.

This separation keeps the `jobs` hot path narrow (fewer columns updated per
transaction) while providing full per-attempt forensics in `job_attempts` and
a queryable audit trail in `job_events`.

### `jobs_archive` and `job_attempts_archive`

When the prune sweep (Sweep 5) moves a terminal job out of `jobs`, it inserts
an identical row into `jobs_archive` plus two extra columns:

- `archived_at` (`timestamptz`): wall-clock time the row was moved.
- `expire_at` (`timestamptz`): when the row becomes eligible for hard-deletion
  by Sweep 6. Computed as `archived_at + archive_retention_period` (default
  1 year).

"An identical row" includes every later `jobs` column — the archive INSERT
builds both sides of its column list from the same explicit tuple
(`COPY_FROM_COLUMNS`), so `parent_id` (migration `01.00.23_01`) rides along
and a fan-out child's lineage survives its archive.

`job_attempts_archive` mirrors `job_attempts` with the same schema and an FK to
`jobs_archive(id) ON DELETE CASCADE`. Sweeps 5 and 6 are both batched atomic
CTEs, so `jobs_archive` and `job_attempts_archive` stay in sync by construction.
This is the vanilla-Postgres contract only: with
`TASKQ_TIMESCALEDB_HYPERTABLES=true` no table may reference a hypertable, so
this FK is dropped and the two tables align by chunk retention instead (an
attempt can outlive its parent's chunk by up to one chunk interval; see
[timescaledb.md](guides/timescaledb.md#what-the-conversion-does)).

`job_events` rows are **not** archived: they are deleted by cascade when the
parent `jobs` row is pruned. Historical event data is not available in the
archive. The admin UI job-detail page shows an empty event log for archived
jobs and displays an "archived" banner to make this clear.

### No FK on `locked_by_worker`

`jobs.locked_by_worker` is a UUID column with no foreign key to `workers(id)`.
A real FK would cause an implicit `FOR KEY SHARE` lock on the `workers` row
during every dispatch UPDATE, creating SLRU contention under concurrent dequeue.
Worker liveness is tracked separately via `workers.last_seen_at`.

### Identifier validation

`_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")` is the canonical guard
before any schema-name interpolation into SQL. asyncpg does not support
parameter binding for SQL identifiers, so interpolation is unavoidable. Rather
than relying on a single check, TaskQ uses **defence-in-depth**: the schema
name is validated at `PostgresBackend.__init__` (and `migrate.py`) construction
time, **and** independently re-checked at every call site that interpolates the
schema into a SQL string; 20+ sites across `backend/`, `worker/`, `ratelimit/`,
`web/admin/`, `testing/pg.py`, and `batch.py`. Each call site runs
`_IDENT_RE.match(schema)` immediately before the f-string/`.format()` that
embeds it, so a schema that bypassed construction-time validation (e.g. one
sourced from a different code path or a test fixture) is still rejected before
it reaches the database. All user-supplied values continue to use `$N`
parameter binding; only the schema identifier is interpolated, and it is
validated at both the construction boundary and each use site.

---

## Batch Subsystem

Source: `src/taskq/batch.py`, `src/taskq/batch_policy.py`,
`src/taskq/backend/_batch_sql.py`, `src/taskq/worker/_leader_shared.py`.

The batch subsystem adds opt-in tracking, failure policies, and finalizer
enqueuing for groups of jobs. A row in the `batches` table is created only
when the caller supplies a `failure_policy` or `finalizer` to
`enqueue_batch()` / `enqueue_batch_streaming()`: plain batch enqueues without
these arguments insert no `batches` row and carry only the `metadata.batch_id`
tag on each job.

### `batches` table

| Column | Type | Description |
|---|---|---|
| `id` | `uuid` | Primary key; matches `metadata.batch_id` on child jobs. |
| `queue` | `text` | Queue the batch was enqueued on. |
| `status` | `text` | `active`, `complete`, or `aborted`. |
| `expected_size` | `int` | Number of child jobs enqueued. |
| `consecutive_failures` | `int` | Running failure count, reset on success. |
| `failure_threshold` | `int` | Threshold from `AbortBatchAfter`; `NULL` if no policy. |
| `finalizer_job_id` | `uuid` | Job ID of the finalizer, if one was enqueued. |
| `originating_actor` | `text` | Reserved for future use; currently always `NULL`. Will be populated from the actor context in a future release. |
| `created_at` | `timestamptz` | Batch creation time. |
| `completed_at` | `timestamptz` | When the batch reached `complete` or `aborted`. |
| `metadata` | `jsonb` | Arbitrary batch-level metadata. |

### Batch lifecycle

```
active → complete   (all child jobs terminal, failure threshold not reached)
active → aborted    (consecutive_failures >= failure_threshold)
```

A batch starts as `active` when `create_batch` inserts the row. The
`apply_batch_terminal_outcome` hook drives completion and abort; the
`complete_stale_batches` leader sweep is the safety net.

### `apply_batch_terminal_outcome` hook

Called after every terminal write (consumer and in-memory runner). For
non-batched jobs (no `metadata.batch_id`) it returns immediately: zero
overhead. For batched jobs:

| Outcome | Action |
|---|---|
| `succeeded` | Resets `consecutive_failures` to 0. If no non-terminal jobs remain, marks batch `complete`. |
| `failed` | Increments `consecutive_failures`. If `>= failure_threshold`, aborts the batch. Otherwise, if no non-terminal jobs remain, marks batch `complete`. |
| `cancelled` / `crashed` | Counts non-terminal jobs; if none remain, marks batch `complete`. Does not touch the failure counter. |
| `snoozed` / `reservation_denied` / `rate_limit_denied` / `scheduled` | Returns immediately: the job is rescheduled, not terminal. |

"No non-terminal jobs remain" is decided by `complete_batch`'s own `NOT
EXISTS` guard in its statement's snapshot (the count the counter writes
return is advisory). Both the guard and that count are the open-member
probe served by `jobs_batch_open_members_idx`: a partial index over
exactly the non-terminal members, keyed by `batch_id`, so each terminal
write costs an index range over the members still open, never a walk of
the batch's whole membership.

Aborting cancels all pending and scheduled child jobs (`pending` /
`scheduled` → `cancelled`) with a hardcoded `error_message = 'Batch
aborted due to consecutive failures'` and sets the batch row to
`aborted`. Running jobs continue to completion.

### `complete_stale_batches` leader sweep

Runs every 30 s on the leader (inside the Sweep loop, alongside Sweep 4).
Marks any `active` batch with zero non-terminal child jobs as `complete`.
This is the safety net for batches whose `apply_batch_terminal_outcome` hook
was lost (e.g. consumer crash before the hook ran) and for
intentionally-empty batches (`expected_size=0`).

### `prune_old_batches`

Called by the prune loop (Sweep 5) **after** job pruning completes. Deletes
`batches` rows whose `completed_at` is older than the job prune cutoff and
that have no remaining child jobs in the `jobs` table. This ordering ensures
batch rows are not removed while their child jobs are still visible.

### `wait_for_batch` decision table

`wait_for_batch` queries both the `batches` row and live job counts, then
decides according to this table (first matching row wins):

| Condition | Action |
|---|---|
| Batch row `status = 'aborted'`, `pending = 0` | Raise `BatchAbortedError` |
| Batch row `status = 'aborted'`, `pending > 0` | Raise `Snooze(interval)` |
| `expect_at_least` set, `pending = 0`, `total < expect_at_least` | Raise `EmptyBatchError` |
| `total = 0` and batch row exists | Return empty `BatchCompletionStatus` |
| `total = 0`, no batch row, `on_empty = "ok"` | Return empty `BatchCompletionStatus` |
| `total = 0`, no batch row, `on_empty = "error"` | Raise `EmptyBatchError` |
| `pending > 0` (snooze mode) | Raise `Snooze(interval)` |
| `pending > 0` (blocking mode) | Sleep and re-query |
| Otherwise | Return `BatchCompletionStatus` |

The finalizer job is automatically excluded from counts via the batch row's
`finalizer_job_id`; pass `exclude_job_id` to override.

### `BatchFilter`

Batch queries use `BatchFilter`, not `JobFilter`. `BatchFilter` carries only
fields relevant to batch queries: `queue`, `active` (status terminality),
`batch_id`, and `limit`. Job-oriented fields (`status`, `actor`, `tags`,
`cursor`, `order_by`, `identity_key`) are intentionally absent: using
`JobFilter` for batch queries would silently ignore those fields.

### `enqueue_batch_streaming`

Accepts an `Iterable[EnqueueItem[R]]` (including generators) and inserts in
chunks of `chunk_size` (1-1000). All items share the same `batch_id`. When
`failure_policy` or `finalizer` is set, the entire operation is delegated to
`Backend.enqueue_batch_atomic` on every connection mode: with no connection the
backend owns one transaction; with a caller-owned `connection` the writes join
the caller's transaction as a nested `SAVEPOINT`, so a refusal rolls back only
this call's rows and leaves the caller's outer transaction usable. A sized
managed batch writes the finalizer, then the batch row, then the members; a
streaming managed batch (`expected_size == 0`) writes the members first and the
batch row last, once the final count is known. Plain batches (no
`failure_policy`/`finalizer`) are inserted chunk by chunk via
`Backend.enqueue_batch`.

### Security

Schema identifiers are validated against `_IDENT_RE` before interpolation
into SQL, following the same defence-in-depth pattern as the rest of the
codebase (see [Identifier validation](#identifier-validation)). All
user-supplied values use `$N` parameter binding. The abort
`error_message` is a hardcoded SQL literal (`'Batch aborted due to
consecutive failures'`), not user input, so it carries no injection risk.

---

## Observability Architecture

Source: `src/taskq/obs/`.

### OTel span hierarchy

```
PRODUCER span: "enqueue <actor>" (SpanKind.PRODUCER)
  → trace_id + span_id stored on jobs row at enqueue

DISPATCH span: "dispatch" (SpanKind.INTERNAL)
  → wraps the dispatch_batch SQL call

CONSUMER span: "process <actor>" (SpanKind.CONSUMER)
  → linked to PRODUCER span via trace_id/span_id from job row
  → wraps the full actor execution (payload validation → terminal write)
```

The consumer span is linked (not a child) to the producer span, matching
messaging semconv: the producer and consumer are separate traces that happen
to be causally related.

### OTel metric names

| Metric | Kind | Description |
|---|---|---|
| `taskq.dispatch.duration` | Histogram | SQL-execution latency for dispatch_batch |
| `messaging.process.duration` | Histogram | Full actor execution duration |
| `messaging.client.consumed.messages` | Counter | Count of completed jobs by actor/queue/outcome |
| `taskq.backpressure.errors` | Counter | Enqueue backpressure rejections by actor/kind: `max_pending` (cap reached) and `max_pending_lock_timeout` (serialization-lock wait budget exhausted) |
| `taskq.deadline_exceeded_sweep.jobs_failed` | Counter | Jobs failed by the deadline sweep |
| `taskq.cancellation.requested` | Counter | Bumped once per `JobsClient.cancel()` call (regardless of outcome) |
| `taskq.cancellation.phase_transitions` | Counter | Cancel phase changes |
| `taskq.notify.received` | Counter | NOTIFY callbacks from asyncpg |
| `taskq.notify.reconnects` | Counter | NOTIFY connection reconnects |
| `taskq.notify.connected` | Observable Gauge | 1 if NOTIFY listener healthy |
| `taskq.notify.cancel_received` | Counter | Cancel NOTIFY callbacks delivered to this worker |
| `taskq.maintenance_leader.is_leader` | Observable Gauge | 1 on elected pod |
| `taskq.worker.watchdog_trips_total` | Counter | Watchdog trips leading to force-exit, by detector |
| `taskq.worker.loop_tick_age_seconds` | Observable Gauge | Seconds since each interval-driven loop last ticked |
| `taskq.worker.shutdown_duration_seconds` | Histogram | Wall-clock seconds from first shutdown signal to clean exit |
| `taskq.worker.loop_unexpected_errors_total` | Counter | Unexpected (non-transient) errors tolerated by a long-lived loop's backstop (the leader maintenance loops and the worker producer loop), by loop label |

The table above is illustrative, not exhaustive: the codebase defines 25+ instruments. For the complete list, see `src/taskq/obs/_otel.py` and the worker observability modules in `src/taskq/worker/` (`notify.py`, `cancel.py`, `leader.py`, `_leader_shared.py`, `heartbeat.py`, `_watchdog.py`, `_transient.py`, `shutdown.py`).

### structlog context propagation

`bind_job_context` adds `job_id`, `actor`, `queue`, `attempt`, `identity_key`,
and `trace_id` to the structlog context for the duration of a job execution. Every
log line emitted inside an actor or consumer path carries these fields automatically.

### Vendor-neutral design

TaskQ never imports Sentry, Datadog, PostHog, or App Insights SDKs. All
observability is emitted via OTLP. Point `OTEL_EXPORTER_OTLP_ENDPOINT` at
whichever backend's collector is in the stack.

---

## Key Invariants

These invariants must remain true across all changes.

1. **`lock_lease` covers the worst coherent failed-beat cascade**:
   `lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) × (heartbeat_interval + heartbeat_command_timeout)`
   (58 s at the defaults) - the lease must outlive the last renewal's tail plus
   every failed beat's detect-and-reclaim cycle, or a slow heartbeat tick
   expires the lock before the next renewal arrives (validated at startup,
   `settings.py`'s `post_load`).

2. **PG-write before cancel delivery**: in the phase-2 cancel path, the
   `CANCEL_ESCALATION_SQL` UPDATE is executed and the `job_events` row is
   inserted BEFORE `deliver_first_cancel(active.task)` is called, with no
   intervening `await`. If the write fails, the exception propagates and the
   cancel is never delivered; the job retains phase 1 and the heartbeat
   retries on the next tick. The delivery is first-delivery-only: a task
   already cancelling or done takes no second cancel.

3. **Terminal writes own their row**: the worker-owned writers `mark_succeeded`,
   `mark_failed_or_retry`, and `mark_cancelled` guard with
   `WHERE status = 'running' AND locked_by_worker = $worker_id AND attempt = $attempt`,
   where `attempt` is the epoch the writing execution's own claim returned. Because the
   displayed `attempt` counter saturates at the `smallint` ceiling (32767), the fence also
   carries `claim_epoch = $epoch`, the row's non-saturating claim counter (a `bigint`
   bumped by exactly 1 on every successful dispatch claim, migration `01.00.18_02`).
   Fences compare equality, never magnitude, so a stale execution is fenced out on
   every path, including at the attempt ceiling where `attempt` alone can no longer
   tell two executions apart; the reclaim sweeps that clear a lock deliberately leave
   `claim_epoch` untouched, and the next claim bumps it. `mark_abandoned` is the deliberate
   exception: the cancel ladder's post-commit writer takes only the job id and guards on
   `status = 'running'` plus `(cancel_phase = 2 OR lock_expires_at IS NULL)`. Its controller
   queues that write only when the same tick's PG poll still proves this worker owns the row.
   For `mark_succeeded` and `mark_cancelled`, a rowcount of 0 returns `False`: the fenced write
   was a no-op because a concurrent writer already moved the row. `mark_failed_or_retry` instead
   raises `WorkerOwnershipMismatch` on a fenced-out write; `safe_mark_failed_or_retry` translates
   that into the `None` its handlers treat as a no-op.
   A pool-path terminal write that fails with an infrastructure error is
   retried a bounded number of times (`terminal-write-retry`); when the budget
   is spent without a confirmed committed outcome, the worker **disowns** the
   job (`WorkerDeps.disowned_jobs`). The row ordinarily stays `running`: the
   heartbeat's lease renewal excludes disowned ids, so lock-lease expiry, not
   the process's lifetime, bounds how long the row stays orphaned, and the
   reclaim sweep hands it back to the fleet. The producer re-owns an id it
   claims again; the heartbeat drops ids
   whose row is no longer this worker's running row.
   A write can also commit while its acknowledgement is lost (the socket dies
   after the server processed the statement). Its retry then fences out
   against the row the commit moved, so the worker reads the row back by id
   and, when it proves the transition, answers with the committed outcome
   (`terminal-write-ack-lost-recovered`) instead of the fence-miss no-op: the
   recovered outcome's hooks, state publication and metrics are not skipped.
   The same bounded read-back runs
   once on an exhausted budget, bounded by the wall time left; a read-back that
   cannot run is reported as `terminal-write-ack-check-failed` and the write's
   failure stands. That failure means the outcome is unconfirmed, not proof
   that no attempt committed: an inconclusive check never runs success-side
   work on a maybe-committed row.

4. **Schema identifier validation is defence-in-depth, not single-point**:
   `PostgresBackend.__init__` validates `schema_name` against `_IDENT_RE` once
   at construction, and every call site that interpolates the schema into SQL
   re-validates it independently (20+ sites). asyncpg cannot bind identifiers
   as parameters, so interpolation is unavoidable; the redundant per-site
   checks ensure a schema reaching SQL through any path is always rejected if
   it is not a plain `[A-Za-z_][A-Za-z0-9_]*` identifier. All user-supplied
   values use `$N` parameter binding.

5. **`ABANDON_PENDING` is in-process only**: `CancelPhase.ABANDON_PENDING = 3`
   is never written to PG. `parse_cancel_phase(value)` raises `ValueError` if it
   encounters value `3` from a PG row.

6. **`InMemoryBackend` is single-threaded**: do not share an `InMemoryBackend`
   across threads or event loops. The single-writer contract is enforced by
   documentation; the `_single_threaded()` guard is a no-op.

7. **Migration files are append-only**: never modify an applied migration.
   The migration runner stores a SHA-256 checksum of each applied file's
   rendered SQL in `schema_migrations` and refuses to apply anything on top
   of a mismatch (`ChecksumDriftError`, fail-closed: the refusal fires
   before any statement runs, so tampering surfaces as a blocked deploy,
   not a silent mismatch). The library-level
   `allow_checksum_drift=True` override proceeds past the refusal, but the
   ledger keeps the stored checksum, so the drift warning re-fires on every
   later run; applied migrations never re-run. This applies to prose too:
   migration comments are part of the checksummed bytes, so rewording a
   comment in an applied file is the same break as editing its SQL. Released
   migration files are frozen byte-for-byte (one recorded checksum per shipped
   file in a checked-in manifest) and are never edited, prose included.

8. **`BACKEND_PROTOCOL_VERSION` is checked at import time**: both
   `PostgresBackend` and `InMemoryBackend` assert the version constant at module
   load, not at runtime. A version bump without updating both implementations
   raises `RuntimeError` on import, not on the first query. The version bumps
   only when an existing member's contract changes in a way old implementations
   would silently mishandle (see *When the version bumps* under
   §Backend protocol above).

## Platform and shared primitives

Source: `src/taskq/backend/_pg_capabilities.py`, `src/taskq/worker/_isolate_child.py`,
`src/taskq/_json.py`, `src/taskq/obs/_redact_exc.py`.

### PostgreSQL 18.6+ (19 supported)

The server floor is **PostgreSQL 18.6**: `MIN_PG_VERSION_NUM` is `180006`, and `require_supported_pg`
rejects anything older up front with `UnsupportedPostgresVersionError` naming the detected version,
so a client, a worker, or `taskq migrate` fails at startup rather than on a later syntax error. The
floor is a *patch* level because the cancel and terminal paths read pre-update rows (`RETURNING OLD`),
which PostgreSQL reports correctly from 18.6 on. The bundled migrations use PostgreSQL 18 SQL —
native `uuidv7()` column defaults, storage/autovacuum reloptions on the high-churn tables, and the
plan shapes the dispatch CTE relies on.

Pools are floor-checked at startup and after credential rotation; the worker records the worker
pool's answer on its backend. The probe prefers asyncpg's startup metadata and falls back to a
`server_version_num` read when the connection reaches a transaction-mode pooler or the metadata is
unusable. It yields `PgCapabilities` (`server_version_num`, `major`, `minor`, `version_text`,
`supports_on_conflict_do_select`). The one capability so far is PostgreSQL 19's
`ON CONFLICT ... DO SELECT`, which lets a single statement resolve an upsert and read the surviving
row. On 18.x, and on a declared transaction-mode pooler (where a cached statement must not cross a
server remap), the backend keeps the two-step path, so one binary runs on both majors.

### Process isolation: `@actor(isolate=True)`

A plain `def` actor runs on the worker's event loop via `asyncio.to_thread`: it cannot be killed, so
`start_to_close` frees the slot but the thread runs on. `@actor(isolate=True)` moves the attempt into
the worker's pre-warmed `spawn` child-process pool instead, which is what buys a hard kill: expiry,
forced cancellation, recycling and shutdown terminate the child's whole process group with `SIGTERM`
then `SIGKILL` after `TASKQ_ISOLATE_KILL_GRACE` (default 2 s). It is deliberately restrictive — the
handler must be a top-level importable `def handler(payload)`; `async def`, `JobContext`, DI
dependencies, lambdas, local closures and `__main__` functions are rejected with `ValueError`. The
process boundary is also a state boundary: the child is a fresh interpreter that re-imports the
actor's module, so it inherits none of the parent's live objects (clients, circuit breakers,
counters, cached state) and receives only the payload. It evaluates `non_retryable_exceptions`,
`BUILTIN_NON_RETRYABLE_EXCEPTIONS` and `retry_classifier` against the *live* exception and hands the
parent a scrubbed, framed `IsolatedActorError` carrying that judged outcome. A mid-flight
child crash surfaces as `IsolatedProcessCrashedError` and bypasses the classifier, falling back to
the actor's static `RetryPolicy`. Payload crossing the boundary is size-bounded
(`IsolatedPayloadTooLargeError`, terminal); result encoding enforces the persisted-result cap
(`ResultTooLarge`, terminal), and parent-side result validation raises
`IsolatedResultValidationError` (also terminal).

### JSON and secret redaction (`meteorjson`, `tors`)

Serialization and redaction are library primitives, never hand-rolled. `taskq._json` is the only
JSON seam: it uses `meteorjson` for encoding (with an explicit stdlib-`json` parser for the strict
duplicate-key rejection meteorjson does not provide), and every payload, result, metadata and
progress write goes through it, so NUL rejection (`NUL_JSONB_ERROR`), lone-surrogate sanitisation and
UUID/datetime encoding have exactly one implementation.

Redaction is `tors`, called from `taskq.obs._redact_exc` for exception messages and telemetry-bound
tracebacks. Spans and logs receive the scrubbed `message` / `stacktrace`; the durable `error_message`
is scrubbed too. The durable `error_traceback` is a separate surface: it strips rejected validation
inputs but, for ordinary in-process failures, deliberately retains PostgreSQL `DETAIL:` row values
inside the database trust boundary. Do not treat stored tracebacks as secret-free.

On the scrubbed surfaces, `scrub_secrets` rewrites recognised vendor secret material and marker-scoped
JWTs into short correlation tokens, and the canonical `scrub_log_text` chain masks URI and libpq
credentials, authorization and cookie header values, OAuth token fields and presigned-URL
signatures and drops PostgreSQL `DETAIL:` lines. The credential-masking stages are unconditional (a
library update that adds a secret family is picked up without a Python prefilter); only the
`DETAIL` drop is toggled by
`TASKQ_EXCEPTION_REDACTION_ENABLED`. Scrubbed message text is then character-bounded
(`TASKQ_EXCEPTION_MESSAGE_MAX_CHARS`, default 2000) with an explicit truncation marker.

## Performance Benchmarking Toolkit

The CPU hot paths (DI solving, jsonb serialization, cron next-fire, job-row
decode) are tracked by an A/B benchmark harness in `benchmarks/`. Each hotspot
is measured as *current code* vs a *proposed variant* in interleaved batches,
with a correctness assertion proving the variant is output-identical before any
timing is trusted.

- Spot-check: `make bench` (full suite) or `make bench-profile` (cProfile /
  pyinstrument a single bench).
- Regression gate: `make bench-save` commits `benchmarks/results/baseline.json`,
  then `make bench-check` fails (exit 1) when any bench is slower by more than
  1.20× **and** more than 100 ns/op: medians of interleaved batches, both
  conditions required so sub-microsecond benches don't flip on timer jitter.
- Cross-version: `make bench-matrix` runs the suite under Python 3.12/3.13/3.14
  via uv and prints a bench × version table.
- Event-loop stall probes and a GIL sampler (py-spy needs root on macOS) are
  included; see `benchmarks/README.md` for the full ops manual, the rules for
  adding a new A/B bench, and the results JSON schema.
