# Architecture overview

TaskQ is a Postgres-backed job queue and workflow engine. A `Backend` protocol
is the single storage abstraction, `PostgresBackend` is the production
implementation, and `InMemoryBackend` holds all state in Python dicts for tests.
Workers claim jobs with one atomic SQL statement, renew their claims with a
heartbeat, and recover from crashes through leader sweeps.

This page covers the component layout, the design principles, the backend
protocol, the data model, and the job lifecycle. Two deep dives follow:

- [Dispatch and scheduling](architecture/dispatch-and-scheduling.md): the claim
  statement, queue modes and tenant partitions, worker wake-ups, leader election,
  cron, and rate limiting.
- [Reliability and storage](architecture/reliability-and-storage.md): leases,
  cancellation, the reclaim feed, shutdown, the watchdog, clock domains,
  archival and retention, and the observability layout.

Related reading: [Workers](guides/workers.md), [Actors](guides/actors.md), [Rate
limiting](guides/rate-limiting.md), and the [Testing API
reference](api-reference/testing.md).

## Component overview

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
│  │ HeartbeatLoop │   │ NotifyListener │                  │
│  │ (cancel-poll, │   │ (wake/events) │                  │
│  │  lock renewal)│   └───────┬────────┘                 │
│  └───────────────┘           │ asyncio.Event             │
│                               ▼                          │
│  ┌───────────────┐   ┌───────────────────────────────┐   │
│  │MaintenanceLeader│  │     ProducerLoop             │   │
│  │ (row lease,   │   │  dispatch_batch() →           │   │
│  │  sweeps, cron)│   │  ConsumerLoop × N             │   │
│  └───────────────┘   └───────────────────────────────┘   │
│                                                          │
│  ┌────────────────────────────────────────────────────┐  │
│  │ Watchdog (det. 2: stale-tick, det. 3: sibling)     │  │
│  └────────────────────────────────────────────────────┘  │
│  ┌───────────────┐                                       │
│  │  DrainMonitor │  (until-idle only)                   │
│  │  count_active │                                       │
│  │  _jobs() →    │                                       │
│  │  shutdown     │                                       │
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

The watchdog subsystem runs both inside and outside the worker's task group.
The stale-tick sweep and the sibling-contract check are task group children.
`ShutdownWatchdog` and `LoopLagWatchdog` live outside it, so a sibling crash
cannot cancel the watchdog that catches the crash. See [the watchdog
subsystem](architecture/reliability-and-storage.md).

## Design principles

- **One storage abstraction.** Every read and write goes through the `Backend`
  protocol, so a custom backend can replace Postgres and the in-memory backend
  can stand in for tests.
- **Claim by atomic statement.** A job is claimed by a single `UPDATE ...
  RETURNING` with `FOR UPDATE SKIP LOCKED`, so two dispatchers never hand the
  same row to two workers. See [the dispatch
  statement](architecture/dispatch-and-scheduling.md).
- **Forward-only schema.** Migrations only add. A destructive change ships as a
  `post` phase applied after the last worker is upgraded, and a recorded checksum
  makes shipped files immutable. See [migration
  notes](guides/upgrading/migrations.md).
- **One clock arbiter per predicate.** A timestamp decision is evaluated by the
  store that owns the row, so application and database clock skew cannot change
  an outcome. See [clock
  domains](architecture/reliability-and-storage.md).
- **At-least-once with visible gaps.** Every delivery guarantee states its
  assumption, and a violated assumption produces a typed error or a warning
  rather than silent loss. See [the reclaim
  feed](architecture/reliability-and-storage.md) and [event
  retention](architecture/reliability-and-storage.md).
- **Capability gates for mixed fleets.** A workflow run can declare the worker
  schema it needs, and the database refuses the claim to an older worker instead
  of running it with weaker guarantees.
- **Validate identifiers at every boundary.** asyncpg cannot bind SQL
  identifiers, so the schema name is checked at construction and again at each
  interpolation site.

## Backend protocol

The protocol is defined in `src/taskq/backend/_protocol.py`. It covers enqueue
(single, batch, COPY, transactional), dispatch, heartbeat and lease extension,
terminal writes, attempt and event history, event cursors, cancel signals, admin
operations, scheduling sweeps, reads, operational reads, NOTIFY subscriptions,
schedule CRUD and bulk lifecycle, and the batch surface.

```python no-exec - an excerpt of the protocol; the full declaration is in the module
@runtime_checkable
class Backend(Protocol):
    BACKEND_PROTOCOL_VERSION: ClassVar[int]
    supports_transactional_simulation: ClassVar[bool]

    async def enqueue(self, args: EnqueueArgs) -> JobRow: ...
    async def dispatch_batch(
        self, worker_id: UUID, queues: list[str], limit: int, lock_lease: timedelta
    ) -> list[JobRow]: ...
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
    ) -> JobRow | None: ...
    async def poll_reclaim_events(self, after_id: int, limit: int = 100) -> list[EventRow]: ...
```

Behavior worth knowing at this layer:

- **`enqueue_batch_atomic` joins the caller's transaction.** With a
  `connection=`, the batch row, finalizer, and member chunks are written on that
  connection inside `connection.transaction()`. That is a nested savepoint when
  the caller already has a transaction open, so an inner failure rolls back only
  this call's rows and leaves the outer transaction usable. Without a connection
  the backend owns the scope and checks out a pool connection.
- **`list_jobs` accepts one status or a sequence.** A single status renders as
  `status = $n` and a sequence as `status = ANY($n)`. An empty sequence matches no
  jobs, not all jobs. Unknown status values are rejected at `JobFilter`
  construction so both backends fail identically, and `status` and `unfinished`
  are mutually exclusive.
- **`unfinished` selects by terminality.** `True` selects pending, scheduled, and
  running, and `False` the terminal statuses. The set is derived from
  `ACTIVE_STATUSES`, so a new non-terminal state extends the filter automatically.
- **`retry_job` returns `False` for every non-retryable case.** A nonexistent id,
  an already queued job, a running job, a full attempt budget, and a source whose
  dead-letter episode is `redriven` all report `False` without writing. A
  workflow graph node or `__flow__` root raises `WorkflowRetryRequiredError`
  instead; the admin UI exposes the verb as `POST /jobs/{job_id}/retry`.
- **`subscribe_cancel_wake` mirrors `subscribe_wake`.** It yields an
  `asyncio.Event` that is set whenever a cancel notification arrives, so the
  heartbeat interrupts its sleep immediately instead of waiting for the next tick.
- **`snooze_job` and `snooze_job_with_conn`** defer an eligible pending or
  scheduled job. The autonomous form owns its checkout and transaction; the
  caller-connection form joins the caller's transaction so the admin route can
  commit the job row, the lifecycle event, and the audit row together.
- **`list_cancel_candidates`** is the bounded review read beside `cancel_where`:
  the ids the write would act on, read from the same backend the write runs
  through, so a review-then-confirm flow binds the exact eligible set.
- **`get_actor_snapshots` folds the actor-config reads into one round trip.**
  It is deliberately not a `Backend` member and needs no protocol bump:
  the client capability-detects it and
  falls back to `get_actor_max_pending` (plus `get_actor_queues` when the
  backend has it) when it is absent. Each returned `ActorSnapshot` carries the
  actor's `queue`, `max_pending`, `default_priority`, and `actor_tags`, so one
  statement resolves everything an enqueue needs. A capability-less backend
  keeps working under `TASKQ_ACTOR_DEFAULTS=literal` and fails fast with
  `TypeError` under `stored`, where its absence would otherwise silently
  ignore the stored defaults. See
  [actor defaults](guides/jobs-clients.md#actor-defaults-priority-and-tags).
- **`queue_summary`, `list_workers`, and `dead_letter_summary`** are the three
  bounded operational reads. See [operational
  reads](architecture/reliability-and-storage.md).
- **`has_active_descendants`** answers whether a root's tree still owes work. See
  [descendant
  liveness](architecture/reliability-and-storage.md).

### Why a Protocol rather than a base class

`Backend` is a `typing.Protocol`, so structural subtyping applies:

- `InMemoryBackend` and `PostgresBackend` satisfy it without inheriting from it.
- A third-party backend can satisfy it without importing TaskQ internals.
- `@runtime_checkable` allows `isinstance(obj, Backend)` checks at wiring time.

### `supports_transactional_simulation`

`PostgresBackend` sets this to `False`, because atomicity comes from real
transactions. The sub-job enqueuer writes each operation immediately inside the
caller's transaction, scalar sub-jobs directly, plain batch entries through
`enqueue_batch`, and a managed batch as one atomic unit through
`enqueue_batch_atomic` in a nested savepoint, and records all three forms in
call order in an ordered replay log. The parent's commit clears the log without
replaying it. A `Snooze` or `RetryAfter` savepoint rollback drains the log and
replays every entry in the same relative order, so nothing is written twice and
nothing is lost.

`InMemoryBackend` sets this to `True`, because it has no transaction concept.
`SubJobEnqueuer` buffers scalar entries, plain batch entries, and managed batch
entries, flushes them in call order on actor success, discards them on failure,
and drains them for the same replay on `Snooze` or `RetryAfter` to simulate
rollback.

### When the protocol version bumps

`BACKEND_PROTOCOL_VERSION` is a `ClassVar[int]`, currently `5`. Both backends
assert the constant at import time, which prevents silent drift.

The version bumps whenever a change alters an existing member's observable
contract such that an implementation written against the previous version would
silently misbehave, returning wrong rows or ignoring inputs, instead of failing
loudly. Purely additive changes that an old implementation can ignore without
producing incorrect behavior do not require a bump.

Version 5 adds durable queue overrides, queue retirement, schedule-listing
pagination, and terminal-row returns:

- `list_schedules` gained keyword-only `disabled_by`, `limit`, and `cursor` and
  always orders by `id ASC` over the existing primary key. `JobsClient.list_schedules`
  passes the three keywords unconditionally, so an older third-party backend fails loudly
  with `TypeError` on its first listing instead of silently returning unordered rows (the
  same no-bump precedent as v3's `enqueue_batch_atomic`).
- The three success/cancel terminal writes return the `JobRow` their statement
  produced, or `None` when fenced out. A v4 backend's `True` would otherwise
  reach a lifecycle hook as though it were the terminal row, which is exactly
  the silent contract drift the version guard exists to prevent.
- `EnqueueArgs` gained the trailing defaulted `queue_override`, persisted by
  the single, batch, COPY, archive mirror, and DLQ clone write paths. A v4
  backend accepts the same args object but ignores `queue_override`, silently
  routing a durable override by the actor's assignment instead of the pinned
  target.
- The `jobs` placement fence refuses inserts and `queue`/`queue_override`
  updates into a queue with `queues.retiring_at` set, and backend enqueue
  paths translate the check violation into `QueueRetiringError`.
- `set_queue_retiring` and `retiring_queues` are required methods, the
  per-queue retirement write and read halves mirroring `set_queue_paused` and
  `paused_queues`.

Version 4 adds the per-schedule overlap setting and the bounded batch lookup read:

- `ScheduleCreateArgs`, `ScheduleUpdateArgs`, and `ScheduleRecord` gained
  `overlap` (`"allow"` or `"skip"`), and `create_schedule`,
  `converge_schedule`, and `update_schedule` persist and return it, with
  `update_schedule` accepting `None` to leave the stored value unchanged. A v3
  implementation accepts the same args object without error but ignores
  `overlap`, so a caller opting into `"skip"` reports success while every fire
  keeps enqueuing.
- `lookup_batch` is a required additive member, returning the managed row,
  retained live or archive member evidence, or absence of retained evidence in
  one bounded snapshot. An implementation predating it raises `AttributeError`
  when the method is called, which is loud rather than silently reporting a
  batch as not retained, so the addition folds into the same v4 contract.

Version 3 (shipped) folded in every protocol change since v2:

- `list_jobs`, and `JobFilter.status` widened to accept a sequence. A v2
  implementation returns zero rows for a status list.
- `get_actor_max_pending`, as a required method. Without it the client capacity
  cache would swallow the `AttributeError` and enforce code literals forever.
- `mark_succeeded` gained `fallback_result_ttl`, `result_bytes`, `attempt`, and
  `claim_epoch`. An implementation that ignores `result_bytes` stores a NULL
  result for every consumer-completed job.
- `retry_job` refuses workflow rows. An older implementation would re-pend them
  without the root lock, the closure reopen, or the run-epoch advance.
- `set_queue_paused` and `paused_queues`, plus the obligation that
  `dispatch_batch` never claims a row from a paused queue.
- `dispatch_batch` must project `JobRow.claimed_routing_queue` for each claimed
  row, and `dispatch_budgeted` must raise `BudgetedDispatchError` with the
  already-committed rows when a round fails mid-way.
- `enqueue_batch_atomic` gained the optional `connection` keyword. `JobsClient`
  passes it unconditionally, so an older third-party backend fails loudly with
  `TypeError` on its first managed batch.
- `converge_schedule`, `disable_schedules_for_actors`,
  `recover_auto_disabled_schedules`, `prune_orphan_schedules`,
  `get_schedule_by_name`, and `delete_schedule_by_name`, with the atomic
  definition-convergence and bounded-drain contracts documented in the module.
- `update_schedule` gained the atomic timing recompute: with `next_fire_at=None`
  and at least one of `cron_expr`, `timezone`, or `dst_strategy` provided, the
  backend locks the row, compares the effective tuple, and recomputes only when it
  changed.
- `queue_summary`, `list_workers`, `dead_letter_summary`, `has_active_descendants`,
  `snooze_job`, `snooze_job_with_conn`, and `list_cancel_candidates` as required
  members. A pre-v3 implementation raises `AttributeError`, which is loud, and
  that matters most where the tempting failure is silent: a fabricated empty
  snapshot would read as "no backlog" and "no workers" while both populations
  were non-empty.
- `prune_old_batches` gained the keyword-only `drain_gate`, `acquire_timeout`,
  `statement_timeout_ms` (defaulting to `DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS`,
  with explicit `None` to opt out), and `batch_size` arguments for the bounded
  drain contract. The maintenance leader passes these keywords, so an older
  backend rejects them loudly with `TypeError` instead of running an unbounded
  delete.
- `BatchMaxPendingExceededError.admitted_rows` was added so `enqueue_batch`
  returns the `JobRow`s resolved for admitted items in admitted-item order on a
  partial cap refusal. The COPY path (which returns only a row count) and the
  chunked streaming remap leave `admitted_rows` empty because neither returns
  per-item handles to reconcile. A pre-v3 backend that omits `admitted_rows`
  fails loudly with `RuntimeError` during deferred sub-batch replay rather than
  reconciling handles against stale synthetic ids.

Third-party backends should declare the version they implement and assert it
against the canonical constant at import time, the same pattern both bundled
backends use, so a contract bump fails fast.

## Data model

The source of truth is `src/taskq/migrations/`: the `CREATE TABLE` statements and
the `COMMENT ON` annotations they carry. Every table lives inside the taskq
schema, and nothing is in `public`.

### Tables at a glance

| Table | Holds | Written by |
|---|---|---|
| `jobs` | Current snapshot of every live and terminal job, including the retry curve stamped at enqueue (`retry_base_seconds`, `retry_cap_seconds`, `retry_backoff`, `retry_jitter`) so a reclaim can reconstruct the policy. | Enqueue, dispatch claim, consumer terminal writes, sweeps |
| `job_attempts` | Per-attempt history, keyed `(job_id, attempt)`, cascading from its job. | Consumer, reclaim and deadline sweeps, heartbeat isolate |
| `job_events` | Immutable append-only transition, cancel, heartbeat, progress, and decision log. The cursor `watch_events` and `poll_reclaim_events` resume from. | Consumer, sweeps, cancel and retry paths, progress flush, decision writers |
| `job_events_prune_state` | The event-retention watermark: the highest `job_events` id a retention deleter has committed at or below. A stream cursor behind it fails visibly. | Event-retention and terminal-prune sweeps |
| `jobs_archive`, `job_attempts_archive` | Terminal rows moved out of the hot tables by the daily prune sweep, then hard-deleted by archive expiry once `expire_at` passes. | Prune and archive-expiry sweeps |
| `workers` | Worker liveness and membership: hostname, pid, queues, `worker_label`, `workgroup_instance`, `last_seen_at`. | Worker heartbeat, `cleanup_stale_workers` |
| `maintenance_leader` | The leadership row lease: `worker_id`, `elected_at`, `last_seen_at`, and the holder-written `expires_at`. The row alone decides the election. | The leader connection's claim, renew, and resign |
| `actor_config` | The per-actor config row: `max_concurrent`, `max_pending`, `queue`, retry defaults, `result_ttl`, structural metadata, and the worker-synced `default_priority` / `actor_tags`. Under `capacity_owner="operator"`, stored capacity values win over decorator literals; the retry contract and the two enqueue defaults are code-owned and converge on every boot. | `sync_actor_config`, `taskq actor-config` |
| `queues` | Registered queue names and their `mode` (`strict_fifo` or `round_robin`), `max_concurrent`, `max_concurrent_per_key`, `paused_at`, and `retiring_at`. | Dispatch registration, `taskq queues`, Admin UI |
| `queue_retirement_fences` | Internal marker rows mirroring the queues whose `retiring_at` is set, maintained transactionally by the `queues` sync trigger so snapshot-isolated job placements can check the fence against committed rows. | The `queues` trigger installed by migration 01.00.61 |
| `queue_assignment_fences` | Internal marker rows mirroring the queues that at least one `actor_config` row still assigns an actor to, maintained transactionally by the `actor_config` fence triggers so `retire_queue`'s guard can check committed assignments under snapshot isolation. Under a fixed snapshot the removal arms skip the marker DELETE (fail closed); a `READ COMMITTED` `retire_queue` self-heals a stale marker once its exclusive lifecycle lock proves the queue unassigned. | The `actor_config` triggers installed by migration 01.00.61 |
| `actor_assignment_fences` | Internal marker rows mirroring each `actor_config` row's committed queue assignment. Its unique twin proves the committed assignment is exactly a probed queue; its exclusion twin names the existing committed pair when it is not, so assignment-resolving guards (the jobs fence's cleared-override branch and assignment-routed unpinned INSERT arm - the DLQ redrive's clone - with the redrive's preflight as their advisory twin) can prove their selection, or a proved absence, against committed rows under snapshot isolation. The guard takes the actor-scoped shared assignment lock FIRST, resolves once under it, and holds it through the write; every `actor_config` fence trigger takes the lock's exclusive twin (also first) so no reader/writer pair can interleave into a cycle. | The `actor_config` triggers installed by migration 01.00.61 |
| `cron_schedules` | One row per `(actor, name)`: expression, timezone, DST strategy, overlap policy, `next_fire_at`, enable state, and failure strikes. | Worker registration and tick, client schedule CRUD, Admin UI |
| `reservation_slots` | The physical concurrency slots, keyed `(bucket_name, slot_index)`, with the holder job id, worker id, lease, and the `keyed` and `draining` markers. This table is the cap's authority, never an in-process counter. | Slot sync, acquire and release, lease sweeps |
| `rate_limit_buckets`, `rate_limit_window_entries` | Postgres-backed token-bucket and sliding-window state, whether Postgres is the declared backend or the Redis fallback. | Limiter backends, keyed-bucket publication, admin reset |
| `batches` | Batch lifecycle for `enqueue_batch` and `wait_for_batch`: expected size, failure policy, terminal state. | Client and in-actor batch enqueue, consumer terminal outcomes, `complete_stale_batches` |
| `dead_letter_entries` | The formal dead-letter queue: one episode per terminal failed or crashed transition, referencing the source job's id, attempt, actor, queue, error class, and structural reason. No payload, traceback, or result is duplicated. | The capture trigger on `jobs`, the source-reopen trigger, operator redrive and discard, `dlq_prune` |
| `wf_edge` | The workflow dependency-edge ledger, the join counter's only truth source. | Workflow fork and join |
| `wf_join_fire` | The exactly-once join fire ledger, unique per join job. | Join finalize |
| `wf_outbox` | The fired join's consumer bindings, drained idempotently. | Join finalize, outbox drain |
| `wf_step_ledger` | Attempt records whose claim arbiter keys `(flow, step, map_index, attempt, claim_epoch)`. A unique index physically blocks recording one claim twice. | Workflow runner |
| `wf_signals` | Human-in-the-loop hold rows. The row is the truth and the notification is only a knock. A partial unique index covers unresolved holds, each carrying its own `hold_epoch`. | Workflow hold and resolve, `taskq flows` |
| `wf_node_progress`, `wf_node_stream` | The progress state channel, latest-wins per node and channel with an occurrence counter, and the bounded append-only stream ring. | Workflow progress writers |
| `wf_step_cache` | The cross-run step cache, content-addressed by code-version hash and canonical input, success-only, with an in-database TTL. | Workflow runner, retention sweep, `taskq wf cache` |
| `wf_emit_capacity`, `wf_emit_intent_rotation` | One row per bounded run carrying its immutable bound and promotion-intent generations, and the singleton fairness-rotation cursor. Neither stores capacity totals or executable work. | Workflow creation, emit-capacity drain |
| `wf_rootless_sweep_state` | The persisted cursors of the rootless flow-history walks, one row per branch. | Workflow recovery sweeps |
| `schema_migrations` | The applied-migration ledger: `{version}:{phase}` to the SHA-256 checksum recorded when it ran. | The migration runner |
| `admin_audit` | Audit trail of administrative and workflow-operator mutations: principal, action, target, reason, extras. No foreign key to `jobs`, because it must outlive pruned targets. | Admin UI, administrative CLI commands, workflow API mutations |
| `saml_replay_store` | Cross-replica single-use store for SAML assertion ids and answered request ids, each with an expiry. | SAML admin auth |

### The hot table and its history

`jobs` holds the current snapshot, in which `status` is the schema's `job_status`
enum. The columns that matter most when reading a row:

- `id` is a UUIDv7 primary key, and `actor`, `queue`, `payload`, and `status` are
  the routing basics.
- `identity_key` is the user-derived logical work unit used for serialization and
  `unique_for`; `idempotency_key` and `idempotency_scope` make enqueue
  idempotent. They are different concepts and are not interchangeable.
- `fairness_key` is the user-derived cohort key. NULL collapses to one cohort,
  and workflow rows are stamped at birth with their run's `flow_id`.
- `attempt` is the displayed, saturating retry counter. `claim_epoch` is its
  non-saturating twin: a `bigint` bumped by exactly 1 on every claim, compared by
  worker-owned terminal and hand-back writes. Equality is what fences, never
  magnitude, so a stale execution is fenced out even at the attempt ceiling.
- `schedule_to_close` is the total deadline, `start_to_close` the per-attempt
  deadline, and `heartbeat_timeout` the holder-liveness promise the reclaim sweep
  enforces.
- `scheduled_at` is when the attempt became due. Deferrals and retries re-stamp
  it, so it is not the creation time.
- `locked_by_worker` and `lock_expires_at` are the claim, and `cancel_phase`
  records cancellation progress: `0` for none, `1` for cooperative, `2` for
  forced.
- `progress_state` and `progress_seq` are the worker's latest progress snapshot
  and its monotone sequence.
- `result`, `result_size_bytes`, and `result_expires_at` carry the actor's return
  value and its TTL.
- `metadata` holds row-contract keys such as `batch_id`, `singleton`, and
  `awaiting`, and is GIN-indexed. `tags` is a GIN-indexed array used for filtering
  and `cancel_where`.
- `parent_id` is the fan-out ledger, stamped by every child enqueue made under a
  parent's context. It deliberately has no foreign key: an FK would key-share-lock
  the parent row per child insert and block a retention purge while children were
  pending, and a dangling `parent_id` is a defined, harmless state.
- `queue_override` is the durable routing target. NULL keeps the two-way
  label/assignment rule; a non-NULL value takes precedence over both for the job's
  life while `queue` remains the first-placement label. An explicit `queue=`
  writes both columns by default, `durable=False` leaves the override NULL, and
  rows from before `01.00.61` stay NULL without a backfill.
- `queues.retiring_at` closes a queue to new placements through the jobs
  placement fence while existing rows drain; see the [dispatch and scheduling
  guide](architecture/dispatch-and-scheduling.md) and the [migration
  notes](guides/upgrading/migrations.md#durable-queue-overrides-and-retirement-fence-010061).

`job_attempts` records every execution attempt with `started_at`, `finished_at`,
`outcome`, error fields, `duration_ms`, `worker_id`, and `due_at`, and is pruned
with its job through `ON DELETE CASCADE`. The `outcome` vocabulary is
`succeeded`, `failed`, `snoozed`, `cancelled`, and `crashed`, with the error class
distinguishing sub-types such as `DeadlineExceeded`, `WorkerCrashed`, and
`MaxAttemptsExceeded`.

`job_events` is append-only and immutable. `kind` is one of `state_change`,
`cancel_request`, `heartbeat_miss`, `progress`, or `decision`, and `detail` holds the
kind-specific payload. Rows are deleted by cascade when their parent job is
pruned and are never archived, which is why the admin job-detail page shows an
empty event log for an archived job and displays an archived banner.

Two Python projections mirror these tables: `EventRow` in
`taskq.backend._protocol`, the backend-level read model of one `job_events` row,
and `JobEvent` in `taskq.client._taskq`, the frozen pydantic snapshot
`TaskQ.stream()` yields with `job_id`, `status`, `progress_state`, `progress_seq`,
and `terminal`.

### Archive tiers

When the prune sweep moves a terminal job out of `jobs`, it inserts an identical
row into `jobs_archive` plus two columns: `archived_at`, the time of the move, and
`expire_at`, when archive expiry may hard-delete it, computed as `archived_at +
archive_retention_period` with a one-year default.

"Identical" includes every later `jobs` column, because the archive insert builds
both column lists from the same explicit tuple, so `parent_id` and `queue_override`
ride along and a fan-out child's lineage and durable routing target survive its
archive. `job_attempts_archive` mirrors
`job_attempts` with a foreign key to `jobs_archive`. Both sweeps are batched
atomic statements, so the two tiers stay in step by construction.

That is the vanilla PostgreSQL contract. With `TASKQ_TIMESCALEDB_HYPERTABLES=true`
no table may reference a hypertable, so the foreign key is dropped and the two
tables align through chunk retention instead, which means an attempt can outlive
its parent's chunk by up to one chunk interval.

### Schema design decisions

- **Forward-only migrations.** Migrations only add. Destructive changes ship as a
  `post` phase applied after every worker is on the new version. The phase is part
  of the filename, which keeps rolling-deploy races out of the apply.
- **The `{schema}` placeholder.** Every migration uses `{schema}` for the schema
  name, and the runner substitutes it after validating against the identifier
  pattern. This is what lets several isolated TaskQ instances share one Postgres
  cluster. Never hardcode a schema name in SQL or in application code.
- **Three tables, three jobs.** `jobs` is the hot current snapshot, `job_attempts`
  is the per-attempt record, and `job_events` is the immutable audit log. The
  split keeps the hot row narrow while providing full forensics and a queryable
  history.
- **No foreign key on `locked_by_worker`.** A real FK would take an implicit
  `FOR KEY SHARE` lock on the `workers` row during every dispatch update, which
  creates SLRU contention under concurrent dequeue. Worker liveness is tracked
  through `workers.last_seen_at` instead.
- **Identifier validation at every use.** `_IDENT_RE =
  re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")` is the canonical guard, applied at
  `PostgresBackend.__init__` and again at every call site that interpolates a
  schema into SQL, more than 20 of them across the backend, worker, rate-limit,
  admin, testing, and batch modules. All user-supplied values use `$N` parameter
  binding; only the schema identifier is interpolated, and it is validated at both
  the construction boundary and each use.

## Job lifecycle

### Statuses

| Status | Terminal | Description |
|---|---|---|
| `pending` | No | Queued and ready for dispatch |
| `scheduled` | No | Deferred, with `scheduled_at` in the future |
| `running` | No | Dispatched and held by a worker lock |
| `succeeded` | Yes | The actor returned successfully |
| `failed` | Yes | The actor raised a non-retryable error, or the retry budget ran out |
| `cancelled` | Yes | Cancelled before or during execution |
| `crashed` | Yes | The worker died (lock expired) with no retries remaining |
| `abandoned` | Yes | Forced cancellation completed |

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
gate: two concurrent writers cannot both transition one row, because only one can
hold the row lock from the dispatch statement's `FOR UPDATE SKIP LOCKED`.

`statemachine.py` also exports `ACTIVE_STATUSES`, the complement of
`TERMINAL_STATUSES` over the full status set, derived from the transition map so
that adding a non-terminal state extends `JobFilter(unfinished=True)`
automatically.

### Which component drives each transition

| Transition | Driver |
|---|---|
| pending to running | The dispatch statement, in the producer loop |
| pending or scheduled to scheduled | `snooze_job` and `snooze_job_with_conn`, the operator deferral. Scheduled rows only move later. |
| scheduled to pending | The `scheduled_to_pending` sweep, on the leader |
| running to succeeded | The consumer, after the actor returns |
| running to failed | The consumer, after an error or a deadline |
| running to scheduled | The consumer, on `Snooze`, `RetryAfter`, or a transient retry |
| running to cancelled | The consumer, after `cancel_phase=1`, which is cooperative cancellation |
| running to cancelled | The `reclaim_expired_locks` sweep, when a cancel was in flight. See [crash-reclaim interaction](architecture/reliability-and-storage.md). |
| running to cancelled | The shutdown release phase, for an operator cancel in flight |
| running to abandoned | `CancelController.run_post_tx`, after the grace ladder, for forced expiry |
| running to crashed | The `reclaim_expired_locks` sweep, on the leader |
| running to pending or scheduled | `mark_interrupted`, when a shutdown interrupted the attempt. The attempt is not refunded and `interrupt_count` bumps. |
| pending or scheduled to cancelled | `write_cancel_request`, from the client |
| pending or scheduled to failed | The `deadline_sweep`, on the leader |

The reclaim sweep additionally writes a fleet-wide `job_events` row in the same
transaction as its update, so consumers observe crash-reclaimed jobs through
`Backend.poll_reclaim_events(after_id)` or `TaskQ.watch_reclaims(after_id)`
without enumerating job ids. See [the reclaim
feed](architecture/reliability-and-storage.md).

A running-to-pending reclaim reschedules through the job's own `RetryPolicy`,
using the curve stamped on the row at enqueue time, clamped at the lesser of the
policy's cap and `TASKQ_MAX_RETRY_BACKOFF` (24 hours by default). Jitter is
evaluated per row, so a fleet-wide event that reclaims a cohort spreads their
scheduled times across a band instead of stamping one instant.

## Operational reads

Three narrow reads answer "what is happening right now" without paging a single
row: `queue_summary` for live backlog per status and queue, `list_workers` for
the registered fleet and its leader, and `dead_letter_summary` for open
dead-letter depth and the oldest open episode's age. They exist so an operator
dashboard never composes them from `list_jobs` pages, which is unbounded work
taken at different instants.

Each read keeps the same structure: one snapshot, a row budget that reports its own
truncation, validation before any pool checkout, and `None` rather than zero for
an absent age. [Operational
reads](architecture/reliability-and-storage.md) documents the
per-read details.

## Batch subsystem

The batch subsystem adds opt-in tracking, failure policies, and finalizer
enqueuing for groups of jobs. A `batches` row is created only when the caller
passes a `failure_policy` or `finalizer` to `enqueue_batch()` or
`enqueue_batch_streaming()`. A plain batch inserts no `batches` row and carries
only `metadata.batch_id` on each job.

A batch starts `active`, becomes `complete` when all children are terminal and the
failure threshold was not reached, and becomes `aborted` when
`consecutive_failures` reaches `failure_threshold`. The
`apply_batch_terminal_outcome` hook, called after every terminal write, drives both
outcomes: a success resets the failure count and completes the batch when nothing
non-terminal remains, a failure increments the count and aborts at the threshold,
and cancelled or crashed children complete the batch without touching the counter.
Snoozed, denied, and rescheduled jobs return immediately because they are not
terminal. Aborting cancels all pending and scheduled children with a fixed
`error_message` and leaves running jobs to finish.

The `complete_stale_batches` leader sweep runs every 30 seconds and marks any
active batch with zero non-terminal children complete. It is the safety net for a
lost hook, for example a consumer crash before the hook ran, and for intentionally
empty batches. After job pruning, `prune_old_batches` deletes batch rows whose
`completed_at` is older than the prune cutoff and that have no remaining child
jobs, which keeps a batch row from disappearing before its children.

### `wait_for_batch` decision table

`wait_for_batch` reads both the `batches` row and live job counts, then decides
with the first matching row:

| Condition | Action |
|---|---|
| Batch row `status = 'aborted'`, `pending = 0` | Raise `BatchAbortedError` |
| Batch row `status = 'aborted'`, `pending > 0` | Raise `Snooze(interval)` |
| `expect_at_least` set, `pending = 0`, `total < expect_at_least` | Raise `EmptyBatchError` |
| `total = 0` and a batch row exists | Return an empty `BatchCompletionStatus` |
| `total = 0`, no batch row, `on_empty = "ok"` | Return an empty `BatchCompletionStatus` |
| `total = 0`, no batch row, `on_empty = "error"` | Raise `EmptyBatchError` |
| `pending > 0` in snooze mode | Raise `Snooze(interval)` |
| `pending > 0` in blocking mode | Sleep and re-read |
| Otherwise | Return a `BatchCompletionStatus` |

The finalizer job is excluded from counts through the batch row's
`finalizer_job_id`; pass `exclude_job_id` to override.

Batch queries use `BatchFilter`, not `JobFilter`. `BatchFilter` carries only
`queue`, `active`, `batch_id`, and `limit`, because a `JobFilter` would silently
ignore its job-oriented fields.

`enqueue_batch_streaming` accepts any `Iterable[EnqueueItem[R]]`, including
generators, and inserts in chunks of `chunk_size` from 1 to 1000, with every item
sharing one `batch_id`. With `failure_policy` or `finalizer` set, the whole
operation delegates to `Backend.enqueue_batch_atomic` on every connection mode:
the backend owns one transaction when there is no connection, and the writes join
a caller's transaction as a nested savepoint when there is one. A sized managed
batch writes the finalizer, then the batch row, then the members. A streaming
managed batch writes the members first and the batch row last, once the final
count is known. Plain batches are inserted chunk by chunk through
`Backend.enqueue_batch`.

## Dependency injection engine

The DI engine lives in `src/taskq/_di/`. `ProviderRegistry` handles registration,
validation, and the plan cache; `ScopeContainer` family classes hold one cache per
scope; `solve_dependencies` resolves a callable's keyword arguments; and
`_validate.py` runs five-phase startup validation covering cycle detection, scope
rules, and missing providers.

```text
PROCESS (widest)
  └── THREAD
        └── LOOP
              └── TRANSIENT (narrowest, per actor invocation)
```

A narrower scope may depend on a wider one, so a transient provider can inject a
loop-scoped connection. A wider scope must not depend on a narrower one, because a
longer-lived singleton would then depend on something that might not exist.
Violations are caught at `registry.validate()` and raise `ScopeViolation`.

The solver reads type hints, unwraps `Annotated[T, Scope.X]` to get the type and
any scope override, looks the type up in the registry, selects the effective
scope, and asks that scope's container to get or create the instance. It never
calls a factory directly: factory invocation, caching, and teardown registration
belong to the scope container.

`build_actor_scope` opens a transient container, resolves the actor's DI
arguments, yields the resolved scope, and on exit closes the container in reverse
order. Every teardown runs even if an earlier one fails, and a `CancelledError` is
re-raised after all teardowns complete. The transient teardown is shielded so a
cancellation in the actor body cannot short-circuit cleanup and leak resources.

## Key invariants

These must remain true across all changes.

| # | Invariant |
|---|---|
| 1 | `lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) * (heartbeat_interval + heartbeat_command_timeout)`, which is 58 seconds at the defaults. The lease must outlive the last renewal's tail plus every failed beat's detect-and-reclaim cycle. It is validated at startup in `settings.py`'s `post_load`. |
| 2 | In the phase-2 cancel path, the escalation update and the `job_events` insert run before the cancel is delivered, with no intervening `await`. If the write fails, the exception propagates and the cancel is never delivered, so the job stays at phase 1 and the heartbeat retries. Delivery happens once. |
| 3 | Terminal writes own their row. `mark_succeeded`, `mark_failed_or_retry`, and `mark_cancelled` guard on `status = 'running'`, `locked_by_worker`, `attempt`, and `claim_epoch`, where the attempt and epoch are the values the writing execution's own claim returned. Fences compare equality, never magnitude. `mark_abandoned` is the deliberate exception: it guards on `status = 'running'` plus `(cancel_phase = 2 OR lock_expires_at IS NULL)`, and the controller queues it only when the same tick's poll still proves this worker owns the row. A fenced-out `mark_succeeded` or `mark_cancelled` returns `None` (landed, either answers with the row it wrote, captured by the statement itself so a lifecycle hook receives this attempt's terminal row with no read-back an operator `retry_job` replay can race), while a fenced-out `mark_failed_or_retry` raises `WorkerOwnershipMismatch`. |
| 4 | Schema identifier validation is defence in depth, not a single check. Construction validates once, and every interpolation site re-validates independently. All user-supplied values use parameter binding. |
| 5 | `CancelPhase.ABANDON_PENDING = 3` is in-process only and is never written to Postgres. A value of 3 read from a row raises `ValueError`. |
| 6 | `InMemoryBackend` is single-threaded. Do not share one across threads or event loops. The `_single_threaded()` guard is a no-op, so the contract is enforced by documentation. |
| 7 | Migration files are append-only. The runner stores a SHA-256 of each applied file's rendered SQL and refuses anything on top of a mismatch before any statement runs, so tampering surfaces as a blocked deploy. `allow_checksum_drift=True` proceeds but keeps the stored checksum, so the warning re-fires on every later run. Comments are part of the checksummed bytes. |
| 8 | `BACKEND_PROTOCOL_VERSION` is checked at import time, not at runtime, so a bump without updating both implementations raises `RuntimeError` on import rather than on the first query. |

Invariant 3 also covers the write that commits while its acknowledgement is lost.
The retry then fences out against the row the commit moved, so the worker reads
the row back by id and, when it can prove the transition, answers with the
committed outcome (`terminal-write-ack-lost-recovered`) instead of the fence-miss
no-op, which keeps the recovered outcome's hooks, publication, and metrics. A
pool-path terminal write that fails with an infrastructure error is retried a
bounded number of times (`terminal-write-retry`). When the budget is spent without
a confirmed outcome, the worker disowns the job, the heartbeat stops renewing its
lease, and the reclaim sweep hands the row back to the fleet.

## Contributor tooling

The CPU hot paths (DI solving, jsonb serialization, cron next-fire, and job-row
decode) are tracked by an A/B benchmark harness in `benchmarks/`. Each hot spot is
measured as current code against a proposed variant in interleaved batches, with a
correctness assertion proving the variant is output-identical before any timing is
trusted.

- `make bench` runs the suite, and `make bench-profile` profiles a single bench.
- `make bench-save` records `benchmarks/results/baseline.json`, and
  `make bench-check` fails when any bench is slower by more than 1.20 times and by
  more than 100 ns per operation, both conditions required so sub-microsecond
  benches do not flip on timer jitter.
- `make bench-matrix` runs the suite across Python 3.12, 3.13, and 3.14.

See `benchmarks/README.md` for the operations manual and the rules for adding a
bench.
