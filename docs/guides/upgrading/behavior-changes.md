# Behaviour changes

This page lists changes that alter what TaskQ does or what configuration it
accepts. Most of them raise nothing, so nothing points you at the call site;
configuration rejections name the offending value and the remediation. Audit
them explicitly, then check the defaults, the log and metric renames, and the
recent additions.

## Unreleased

### Duplicate subscribed queue names are rejected at worker and workgroup load

`TASKQ_QUEUES`, repeated `--queues` flags, and each workgroup worker's effective
`queues` array (its own or inherited from `[defaults]`) now
reject duplicate queue names at load, even when no per-queue capacity budgets
are configured. `WorkerSettings.load_from_dict` raises `DotEnvModelError`
(`taskq worker` prints the message and exits `1`), and direct
`QueueCapacityPolicy.from_values` or workgroup validation raises `ValueError`
naming the duplicate queue(s) and asking you to list each queue once. Before
this change, worker and unbudgeted workgroup load accepted duplicates, and a
duplicated queue list could make PostgreSQL dispatch fan out duplicate
identity-less candidates and claim fewer unique jobs in a bounded round than
were available. Non-worker commands (`taskq doctor`, `taskq health *`, and
hypertable migrations) do not read or validate `TASKQ_QUEUES`.

Fix affected configs by listing each queue once: `TASKQ_QUEUES=default,priority`
or `--queues default --queues priority`. Direct
`PostgresBackend.dispatch_batch(queues=[...])` callers that still pass
duplicates now get the same deduplicated candidate set as `InMemoryBackend`.

### Reservation denial retries are bounded and reschedule on a short growing ladder

Two timings change for jobs refused a concurrency reservation slot (leased-slot
buckets, queue caps, per-partition budgets, and workflow step-level buckets):

- The consumer's local re-probe of a denied acquire is now an initial acquire plus
  ten re-attempts at a 0.1 s cadence (about one second), woken immediately by a
  local release. It no longer scales with `max_concurrency`, which previously
  allowed up to
  `2 × max_concurrency` re-attempts and amplified database load and consumer-slot
  contention on large workers. A bare call without settings uses the same bound.
- When the local window exhausts, a reservation concurrency refusal reschedules on
  a shared short growing jittered ladder (`1s → 2s → 4s → 8s → 15s → 30s`,
  ±20%), keyed on `rate_limit_blocked_count` and capped by the denial's lease hint.
  Before this change the job was parked for the holder's remaining lease (typically
  60 s or more), so a live holder finishing moments later left the job waiting
  until lease expiry. The ladder applies uniformly to every unexpired held-slot
  refusal, including a slot abandoned by a dead worker before its lease expires;
  dead-worker slot reclaim, lease-expiry sweeps, and heartbeat slot renewal are
  unchanged. Run-level `run_reservations` waiting already used this ladder and its
  pacing is unchanged.

Rate-limit denials (`source="rate_limit"`) and vanilla or workflow step-level
`key_capacity` guardrails do not use this lease-capped ladder; their existing
`retry_after` handling is unchanged, including actor retry jitter on the vanilla
actor path. Run-level keyed-materialisation refusals keep the existing uncapped
run ladder described above. A denied job still consumes no retry budget and
writes no attempt or event rows. The denial never terminalises it by itself;
`schedule_to_close` can still expire through the ordinary deadline path.

### `GET /api/job/{job_id}/state` validates status and sequence and serves archived terminal snapshots

The poll-state endpoint's `ETag` now names both the job status and the
progress sequence as `"<status>:<progress_seq>"`, and its `If-None-Match`
check compares that full validator. An unchanged non-terminal row still
answers `304 Not Modified` with the matching `ETag` and no body. A status
change that leaves `progress_seq` unchanged now answers `200` with the new
status and `ETag`, where a sequence-only validator answered `304`. Clients
that still send a sequence-only `If-None-Match` value never match and fail
open to a full `200` snapshot, so update stored validators to the
status-aware form to keep conditional polling.

A terminal row always answers `200` with its full snapshot and `ETag` even
when `If-None-Match` matches, because the terminal body is the final
download that ends a polling loop. On a miss in `jobs`, the lookup reads
`jobs_archive` and returns an archived terminal snapshot as `200` instead
of the previous `404`; a row present in neither table still answers `404`.
Any client that treated a poll-state `404` as a retention or purge signal
must stop relying on the endpoint for that signal. A terminal job remains
readable from the archive until its archived row is removed by its own
retention policy, and only a purged job answers `404`.

The read runs under the stream read deadline inside a `READ ONLY`
transaction with a transaction-local `statement_timeout`, and a deferred
`resolve_pg_pool` resolver is bounded by the same deadline. A database
outage, pool checkout timeout, resolver that does not answer, or a read
that outlives the deadline answers `503` with
`{"detail": "postgres_unavailable"}` and `Retry-After: 2`; a genuine SQL
error still surfaces as `500`.

### `list_schedules` orders deterministically and accepts pagination keywords

`list_schedules` now returns schedules in deterministic `id ASC` order and
accepts optional keyword-only `disabled_by`, `limit`, and `cursor` arguments,
with filters composed using AND and an exclusive `id > cursor` keyset bound.
The client forwards these three keywords unconditionally, so a third-party
backend written against the earlier signature now raises `TypeError` on its
first listing instead of silently returning unordered rows. `BACKEND_PROTOCOL_VERSION`
is `5` with this and the other protocol changes listed below.

### Terminal hooks receive the row their own write produced; the three success/cancel terminal writes return it

`mark_succeeded`, `mark_succeeded_with_conn`, and `mark_cancelled` now return
the `JobRow` the terminal statement itself wrote, or `None` when their fence
matched no row, where they previously returned a bare `True`/`False`.
`BACKEND_PROTOCOL_VERSION` bumps 4 → 5 with it: a backend written against v4
answers `True` for a landed write, and the consumer now hands that `True` to a
lifecycle hook as the attempt's terminal `JobRow`.

Why: `on_success` and `on_cancel` are documented to receive the persisted
terminal `JobRow` of the attempt that just finished. Recovering that row with a
separate post-write read had an unfixable race: an operator `retry_job` (which
deliberately accepts `succeeded` and `cancelled` rows) can re-pend the row
between the write and any later read, handing the hook a `pending` row for the
next run instead of this attempt's terminal row. The only replay-proof source
for "this attempt's terminal row" is the write's own result, the doctrine
`mark_failed_or_retry` already carried. The fused statements keep their single
round trip; the row rides the statement's `RETURNING`, which already carried
the attempt field.

Custom `Backend` implementations must return the row their write produced (or
`None` on a fenced-out write) from these three methods. Callers that only
checked the boolean outcome keep working unchanged: a landed row is truthy and
`None` is falsy, so `if not landed:` still means "fenced out". Callers that
compared with `is True` / `is False` must switch to `is not None` / `is None`.

### Explicit `enqueue(queue=...)` is a durable override by default

Silent for callers that omit `queue`; observable for any caller that passes an
explicit per-job `queue=`.

An explicit `queue=` now writes both `jobs.queue` and `jobs.queue_override`, so
the job stays pinned to that queue across failure retries, reclaims, snooze and
admission denials, shutdown interruption, operator retries, and dead-letter
redrive. Before this change the override steered first placement only, and a
re-pended job followed the actor's stored `actor_config.queue`. Pass keyword-only
`durable=False` beside `queue=` to keep the earlier first-placement-only
behavior. Omitting `queue` is unchanged: Python enqueue uses the actor's
declared `ref.queue` for first placement with `queue_override = NULL` and no
pin, then follows the stored assignment after a re-pend. `durable` is ignored.

- **HTTP enqueue:** an explicit body `queue` writes a durable override. An
  omitted body `queue` resolves the stored actor queue with `durable=False`, so
  it never becomes a pin. A placement into a retiring queue answers `409
  queue_retiring`.
- **Batch enqueue:** `EnqueueItem.queue` is a durable per-item override across
  every batch mode and finalizer. There is no per-item opt-out.
- **Out of scope:** workflow node queues, cron fires, and `SubJobEnqueuer` stay
  unpinned. `SubJobEnqueuer` has no queue parameter and rejects any `EnqueueItem`
  with `queue` set using `ValueError` before backend I/O or buffer mutation.
- **Labels and history:** `jobs.queue` remains the placement and historical
  label, exposed as `JobHandle.queue` and `JobContext.queue`. Live dispatch,
  pause, cap, partition, round-robin, wake, queue-depth, stranded, and Admin
  queue reads use the effective routing target: `queue_override` first, then an
  unpinned re-pended row's actor assignment, then `jobs.queue`. The same
  applies to every reported per-queue count: `backpressure()` depth and
  children depth, `queue_summary()` pending, scheduled, and running columns,
  insight status counts, and the drain monitor behind `--until-idle`, which
  now waits on work routed to the drained queues and stops waiting on rows
  those queues will never serve.
- **Live versus historical analytics:** terminal histories, wait distributions,
  failure trends, and event `queues` filters stay keyed on the recorded
  `jobs.queue` placement label and never join current `actor_config`. Insight
  reads that mix live due depth with terminalisations document that boundary.
- **Actor moves:** `move_actor_queue` no longer rewrites or carries override
  rows. They stay pinned to the source queue and the move reports them as
  `override_jobs_on_old_queue`; a retiring target refuses the move. Retarget or
  clear pinned overrides with `taskq queues retarget-overrides --from OLD --to
  NEW` or `--from OLD --clear`.
- **Queue retirement:** `queues.retiring_at` closes a queue to new placements.
  The database placement fence refuses every insert and `queue`/`queue_override`
  update into a retiring queue with the `23514` `jobs_queue_not_retiring`
  check violation, while re-pend updates keep draining existing rows. TaskQ's
  enqueue and operator paths translate that violation into
  `QueueRetiringError` (an HTTP enqueue answers `409 queue_retiring`), a cron
  fire records a schedule strike, and raw SQL or a raw workflow insert raises
  the database's own check violation directly. For an assignment-routed
  unpinned row the fence refuses on the actor's committed current assignment -   the queue the row will actually dispatch through - proven under the
  actor-scoped assignment lock and held through the write (`01.00.61_13`,
  which the post phase installs; until then, during the rolling-deploy
  window, the fence resolves the transaction-visible assignment), so
  a stale selection cannot place work onto a queue retired behind its
  snapshot, and an assignment created after the caller's own proof is
  discovered at the write itself.
  `retire_queue` refuses with `QueueRetirementBlockedError` while actors remain
  assigned, and with `QueueRetirementSchemaError` until the `01.00.61` post
  phase has applied the assignment fence (a pre-fence schema cannot prove the
  queue unassigned against the previous release's still-running writers).
  New CLI verbs are `taskq queues retire`, `unretire`,
  `retirement-status`, and `retarget-overrides`; `queues list` and `get` show
  `retiring_at`. The Admin UI shows retirement state read-only and `taskq doctor`
  reports retiring queues and blockers; no Admin retirement mutation route was
  added. `deregister --purge-queue` now also refuses to delete a queue row while
  hot override rows (any status) or active non-override rows effectively routed
  to it still reference it.
- **Pre-upgrade boundary:** migration `01.00.61` adds `jobs.queue_override` with
  no backfill. Existing rows stay `NULL` and keep their original two-way routing,
  so explicit `enqueue(queue=...)` rows created before the upgrade remain
  first-placement-only. This is a one-time boundary.
- **Protocol and rollout:** `BACKEND_PROTOCOL_VERSION` is now `5`; an older
  backend would ignore `queue_override` and route a durable override by the
  actor's assignment. Apply the `01.00.61` pre phase, deploy the new release to
  every worker, deploy producers that write durable overrides, then apply the
  post phase. See the [01.00.61 migration notes](migrations.md#durable-queue-overrides-and-retirement-fence-010061).

### Actor queue moves serialize, recover abandoned targets, and fail closed

`move_actor_queue` and the `taskq actor-config move-queue` / `taskq queue
migrate` commands now share one bounded, serialized move contract. These
changes are silent for operators who never move actors; they are observable in
the CLI, library connection requirements, and move recovery.

- **CLI connection and exit codes:** the move commands dial the direct
  Postgres DSN because the move lock is session-scoped outside a caller
  transaction, so a pooled-only pod exits `1` before connecting. Lock
  contention on the per-actor move lock or the target queue's move slot raises
  `ActorMoveLockTimeoutError` with nothing written and exits `2`; invalid or
  unchanged targets, a retiring target, a concurrent assignment change,
  stranded rows on an abandoned target, and drain deadlines also exit `2`.
- **Abandoned-target recovery and stranded-row refusal:** an aborted move
  leaves committed batches on its target; a re-run or a move to another target
  drains the actor's non-override pending and scheduled rows from every
  abandoned non-target queue the bounded drain observed. Before flipping the
  assignment, the move holds the exclusive queue lifecycle lock on the source
  queue and on each observed abandoned target, and refuses completion while
  stranded rows remain on an abandoned target.
- **Snapshot-relative visibility:** inside a caller transaction with a fixed
  snapshot (`REPEATABLE READ` or `SERIALIZABLE`), the move sees, drains, and
  guards only rows visible in that snapshot; rows committed after it began
  need a fresh `READ COMMITTED` transaction or an out-of-transaction
  connection. The CLI runs in `READ COMMITTED`.
- **Producer quiescence:** a producer placement still in flight into an
  observed abandoned target either commits before the flip lock and is refused
  by the guard or waits until the flip completes. A producer that places onto
  a queue outside the observed set, or keeps placing on an old or abandoned
  queue after the flip, is producer-side residual outside the guarantee; quiesce
  stale producers targeting old or abandoned queues before moving.
- **Library connection contract:** outside a caller transaction the session
  move lock requires a connection with stable backend affinity for the whole
  call: a direct `asyncpg.Connection` or a pool connection held for the whole
  call (`async with pool.acquire()`). A `get_server_pid()` value that disagrees
  with `SELECT pg_backend_pid()`, as through a transaction-mode pooler, still
  fails closed with `ValueError` before any lock or write. Inside a caller
  transaction both a direct connection and a transaction-pinned pool connection
  work. Pooled fallback through `TASKQ_PG_DSN_POOLED` remains CLI-direct only.
- **Fail-closed unlock:** an ambiguous or failed release of a held session move
  lock deliberately closes the caller-supplied connection so PostgreSQL drops
  any surviving session lock. A pool connection proxy recovers on its next
  acquire; a caller reusing a direct connection must handle its being closed.

### Retention sweeps park on followers and catch up within the failover window

No configuration or API change; observable for log alerts and dashboards that
match the old follower warning lines, and for retention timing around failover.

Non-leading workers no longer keep prune or archive-expiry timers armed.
Followers park both loops with no timers, no database checkouts, no new retry debt,
and no missed-fire warnings, so the `WARNING prune-fire-missed-leaderless` and
`WARNING archive-expiry-fire-missed-leaderless` events are removed. A leader
sleeping between scheduled fires now wakes immediately when leadership is lost
and parks.

When a daily prune or archive-expiry fire falls inside the leader failover
window (resolved leader lease plus `TASKQ_HEARTBEAT_INTERVAL` plus twice
`TASKQ_DISPATCHER_COMMAND_TIMEOUT` plus twice the larger of
`TASKQ_RELOAD_FACTORY_TIMEOUT` and `TASKQ_PG_CONNECT_TIMEOUT`, plus the
observed pre-promotion takeover-recovery duration; 120 s at the defaults when
no recovery ran), the next leader runs it immediately and emits INFO
`prune-fire-catchup` or `archive-expiry-fire-catchup` with `kind`,
`worker_id`, `scheduled_fire`, and `delay_secs`. Both events are classified as happy path for
`TASKQ_LOG_EVENTS_LEVEL`: they appear at `info` and `debug` and are suppressed
at `warning` and `off`. If the most recent daily fire is older than that window,
whether because of a longer leaderless outage or a routine daytime rolling
deploy, it still waits for the next scheduled fire once no retry debt remains.
A failed or demotion-cut attempt arms the intra-day backoff ladder (60 s
doubling, capped at 30 minutes), a follower stay shorter than the longer of
the failover window and that cap preserves the debt, and the same pod regaining
leadership finishes the unfinished day at its backoff wake, so a sweep resuming
minutes past the missed fire is recovery, not an off-schedule run. A drain
cut by a shutdown signal, either the graceful shutdown start (rolling
deploys and self-isolation arm it first, and the worker hands over
leadership on it before the final shutdown event) or the final worker-wide
shutdown, leaves the day unstamped, arms no retry, and logs
`prune-drain-cut-shutdown` or `archive-expiry-drain-cut-shutdown` at INFO;
a drain cut by demotion outside a shutdown leaves the day unstamped and
logs `prune-drain-cut-demotion` or `archive-expiry-drain-cut-demotion` at
WARNING. Both prune and archive-expiry classify cuts this way, and the cut
can land between batches or just after the final batch before the
completion fence. The INFO shutdown cuts are classified as happy path for
`TASKQ_LOG_EVENTS_LEVEL`: they appear at `info` and `debug` and are suppressed
at `warning` and `off`. Update log alerts or dashboards that matched the
removed event names.

With the watchdog enabled, the configuration-load staleness invariant
`dispatcher_command_timeout + period < max(period * watchdog_tick_grace_factor,
watchdog_stale_floor)` now also covers `leader.sweep` (`period =
TASKQ_SWEEP_INTERVAL`) and `leader.stranded_jobs` (`period =
TASKQ_STRANDED_JOBS_INTERVAL`); configs that load today can be rejected at
startup. See [breaking changes](breaking-changes.md#configuration-that-no-longer-loads)
for the defaults that now fail and the remedy.

### Credential reload rotates leader connections in place without demotion

Silent for workloads that only monitor queue throughput and leadership
continuity; observable for dashboards, log alerts, and session audits that
expect a reload to demote the active leader.

`reload_credentials` (triggered by `SIGHUP`, `TASKQ_RELOAD_INTERVAL`, or
`deps.request_reload()`) previously closed and cleared `deps.leader_conn`,
causing the maintenance leader to step down on its next election tick, clear
leader-sampled OpenTelemetry gauges, and re-elect a new term. A running
maintenance leader now registers a reload hook that rotates `leader_conn`,
`leader_monitor_conn`, and `cron_conn` in place:

- **Leadership and metrics stay intact:** `is_leader`, `leader_term.elected_at`,
  and leader-sampled gauges (`taskq_queue_depth`, sweep health, and lease TTL)
  are preserved across healthy rotations instead of dropping to absent during a
  re-election cycle.
- **Changed log signature and resource labels:** healthy reloads no longer emit
  `WARNING leader-conn-died` or `WARNING leadership-lost` for the leader
  connection. For active open slots on a leading worker, the
  `INFO credentials-reloaded` summary includes `"leader_conn"`,
  `"leader_monitor_conn"`, and `"cron_conn"` in `resources` (omitting slots
  that are absent or skipped, and reporting per-slot failures individually in
  `failed` while leaving the remaining connections and leadership active).
- **Best-effort advisory-lock PID handoff:** after the retired `leader_conn`
  drains and closes, the leader makes a bounded best-effort attempt to
  reacquire the courtesy `pg_try_advisory_lock` on the replacement `leader_conn`
  session without clearing `is_leader`. If the lock cannot be reacquired
  immediately (for example, while the server is still tearing down a
  drain-timed-out session), TaskQ logs `INFO leader-advisory-lock-unavailable`
  and keeps leading on the lease row.

Standalone callers that invoke `reload_credentials(deps)` without a running
`MaintenanceLeader` keep the previous close-and-null fallback for `leader_conn`.

### Actor priority and tag defaults are stored, and server-side fires carry them

Silent for producer enqueues that keep the default
`TASKQ_ACTOR_DEFAULTS=literal`; visible once a worker has synced the
declaration, on every cron, DST twin, and Admin run-now fire, and for producers
that opt into `stored`.

Worker boot now writes each actor's declared `priority` and `tags` into the
`actor_config` `default_priority` and `actor_tags` columns (migration
`01.00.58`, nullable, `NULL` until a worker boots after the migration). The
first boot over a `NULL` row is silent; a changed declaration that overwrites a
non-NULL value is
logged at WARNING as `actor-config-defaults-change`. Because both columns are
code-owned, the next boot converges them, which is why `taskq actor-config diff`
reports them as a non-blocking difference rather than gate-failing drift.

Producer enqueue paths read the stored values only under
`TASKQ_ACTOR_DEFAULTS=stored`; `literal` (the default) keeps applying the
declaration, so an upgrade changes no producer behaviour on its own. Under
`stored` a non-NULL stored value wins over the declaration (an authoritative
`0` priority or `()` tag tuple is an answer, not an absence), and a stored
`NULL` falls back to the declaration.

Two server-side consequences are not gated on that switch:

- **Cron fires, DST `allof` twins, and Admin run-now apply a non-NULL stored
  value unconditionally**, falling back to the declaration (or `0` and `()`)
  only on `NULL`. A standalone Admin UI host with no actor registry therefore
  fires with the priority and tags its workers synced instead of the enqueue
  defaults.
- **Those fires now carry the actor's tags.** Cron and run-now jobs previously
  had no tags, so tag-filtered consumers (`cancel_where`, job listing through
  `JobFilter(tags=...)`, and the admin UI's tag filter) now include them. A
  standalone Admin UI host with no registry also gains the synced priority on
  its fires instead of `0`.

To back out, set `TASKQ_ACTOR_DEFAULTS` back to `literal`. The switch has no
effect on server-side fires, so for a durable backout also roll workers back to
a release without the defaults sync and then clear the two columns out of band.
Clearing them while workers on this release remain in service is only temporary:
a later boot re-syncs them.

### Live `pg_pool` overrides on rate-limit release and `consume_one_job`

Silent for standard workers and callers that omit `pg_pool` or pass `deps=None`;
observable for direct callers of `RateLimitRegistry.release_for_actor` or
`consume_one_job` that pass an explicit `pg_pool` or `worker_pool`.

`RateLimitRegistry.release_for_actor(..., pg_pool=...)` previously ignored a
caller-supplied `pg_pool`. It now honors a non-`None` `pg_pool` as a live
override for built-in Postgres reservation and rate-limit handles so in-flight
releases can run on a replacement pool after credential hot-reload. Passing a
pool bound to a different schema or an already-closed pool now fails the
release instead of acting as a no-op; omitting `pg_pool` (or passing `None`)
keeps the previous fallback to the pool captured at acquisition time.

Direct callers of `consume_one_job(deps=..., worker_pool=...)` now resolve
`deps.worker_pool` authoritatively whenever `deps` is provided for rate-limit
acquisition and release as well as post-actor writes, instead of using the
explicit `worker_pool` argument for rate-limit calls. Distinct caller-supplied
`redis_client` overrides on rate-limit acquire are still preserved when
`redis_client_is_worker_owned=False`.

### Workflow machinery pool checkouts are bounded, and an expired one reclaims

Silent for runs whose database stays reachable; visible when the pool is
saturated, where a workflow attempt now fails fast and reclaims instead of
waiting indefinitely.

Every pool checkout a dispatched workflow attempt makes (its claim, ledger
writes, step cache, progress flush, waits, emits, finalizes, and the
`TASKQ_ADMIN_ACQUIRE_TIMEOUT`-bounded `taskq flows cancel` and
`taskq flows retry` commands) now carries a finite bound:
`TASKQ_DISPATCHER_COMMAND_TIMEOUT` for the runner, `TASKQ_ADMIN_ACQUIRE_TIMEOUT`
for the two operator commands. A saturated pool therefore ends the wait with
`TimeoutError` instead of parking the worker or the command. The one checkout
with a bound of its own is a `ctx.emit_batch(conn=...)` page's target
verification: on a cold cache the machinery must confirm the pool's cluster
identity while the caller holds the pool's connections, so that wait is capped
at a fixed short bound (one second) rather than the dispatcher timeout.

At a machinery boundary that timeout is now classified like the other transport
faults: the attempt's ledger row records `crashed`, the node re-pends, and the
retry budget is untouched, so the next claim completes the work. The same holds
when the expiry happens while the body is running, in a read the body awaited
through its own context (a substep's ledger claim, a wait's hold mint, a spawn's
slot, an emit page, a caller-owned emit's target verification, a parent or
state read, the step cache): those checkouts are
machinery, so they reclaim too. A `TimeoutError` raised by a step body, a loop
body, or a `loop_until` predicate is unchanged and still burns the retry ladder
as an ordinary body failure. Likewise, because the machinery timeout inherits
from `TimeoutError`, a body that catches `TimeoutError` around a context helper
and raises its own exception (with or without `from exc`) is treated as an
ordinary body failure rather than a reclaim.

The same rule covers a statement, not just a checkout. A pool you supply to
`WorkerConnections` (or to `FlowRunner` directly) may set asyncpg's
`command_timeout`, and a query that outlives it raises `TimeoutError`. For the
machinery's own statements that expiry is a database stall, so it reclaims with
the same `crashed` row and unspent budget; the runner's default pool sets no
`command_timeout`, so this only changes behaviour when one is configured.

Best-effort progress flushes, automatic projections, and cache or receipt writes
keep their existing degradation contract: a bounded failure is logged and the
node continues rather than reclaiming. The finite wait still prevents those
optional writes from parking the attempt on a saturated pool.

The boundary is the machinery's own database work, never the author's code the
machinery calls on the way: an input serializer, a keyed payload or child-result
model's validator, or a signal payload schema hook that raises `TimeoutError` is
still the author's failure, never a machinery reclaim. When that hook runs inside
a step or loop body's await, its `TimeoutError` still spends the retry ladder.
At a declaration or finalization seat outside that await, it surfaces as the
existing authoring refusal instead, not as a `crashed` machinery attempt.

### Plain sub-batch deferred replay runs as one bulk write

Silent for callers that rely on per-item `idempotency_key` deduplication;
observable for callers that previously relied on `unique_for` collapsing items
during a deferred sub-batch replay.

When an actor calls `enqueue_batch` without `failure_policy` or `finalizer` and
the batch is replayed after a `Snooze` or `RetryAfter` rollback (or flushed on
`InMemoryBackend`), TaskQ now replays the plain sub-batch through a single
`enqueue_batch` bulk write instead of replaying each item as a singleton
`enqueue`. Because `unique_for` is a single-enqueue contract, replay no longer
collapses duplicate `(actor, identity_key)` items via `unique_for`, matching
direct `enqueue_batch` behavior. Use per-item `idempotency_key` values when
batch items must deduplicate.

### Terminal `running -> failed` state-change logs emit `retryable=False` and normalized timeout causes

Silent for consumers that read `to_state == "failed"`; observable for log
parsers that matched `retryable=True` on terminal transitions or internal
timeout sentinel class names in `cause`.

Every `running -> failed` `state-change` event now unconditionally emits
`retryable=False`, including when a retryable failure is turned terminal by a
`schedule_to_close` deadline refusal. Timeout transitions also normalize
internal start-to-close sentinel exceptions to the public timeout error class
in `cause` instead of leaking private sentinel names.

### Failure text is scrubbed in worker durable error columns, `/ready` bodies, and admin detail pages

Breaking for readers who consumed raw durable failure text; silent otherwise.

Worker `ErrorInfo` durable `error_message` rows now store the same scrubbed,
bounded text the log channel carries: credentials masked, Postgres `DETAIL:`
lines dropped, NUL-escaped after the scrub, and truncated at
`TASKQ_EXCEPTION_MESSAGE_MAX_CHARS` (2000 by default) with the
dropped-remainder marker, where the row previously kept the full raw text.
The durable `error_traceback` masks credentials and, for ordinary in-process
failures, keeps `DETAIL:` row values inside the database trust boundary. Both
columns come from the single rendering every channel already shared. The
message is scrubbed once; durable and telemetry tracebacks each get their
required credential pass because the combined telemetry `DETAIL:` scrub cannot
be derived from already-masked durable text.

The pre-existing workflow terminal path is unchanged and separate from this
worker contract: `finalize_node` passes the message and traceback separately
through `redact_capture`, then slices the terminal message to the fixed
500-character `MESSAGE_TERMINAL_MAX` with no remainder marker and no NUL
escaping. Workflow terminal rows do not use the worker `ErrorInfo`
`TASKQ_EXCEPTION_MESSAGE_MAX_CHARS` bound.

Rows written by older versions (or by external writers) can still carry raw
credentials, so the admin job detail and dead-letter detail pages mask
credentials on read, before any display truncation. A `/ready` body keeps a
check's own returned reason verbatim but scrubs a raising check's exception
text. Exception-bearing structured log fields are scrubbed recursively inside
nested `dict`/`list`/`tuple` values, and the `fail_error`,
`cause`, and `reason` field names join the scrubbed set.

Failure-path log fields (`error`, `detail`, and the other exception-bearing
names above) no longer apply per-site display cuts of 200-500 characters
before the scrubber. They now pass the full guarded text and are masked and
then bounded once at the log boundary, so a credential cannot be split from
its framing (a URI password cut from its `@host`) and shipped raw. Operators
matching or storing these lines should expect up to
`TASKQ_EXCEPTION_MESSAGE_MAX_CHARS` (2000 by default) of exception text where
the old lines carried at most a few hundred characters, with the
dropped-remainder marker when the bound bites. The worker boot refusal the
CLI prints when no runnable workflow projects (`nothing to dispatch ... The
defects:`) follows the same contract: each defect line now carries the
guarded, masked, bounded text of its build failure where it previously
carried at most 200 raw characters.

### Admin `/jobs/count` caps at 1,000 and reports `"capped"`

Silent for parsers that read `"count"` as an integer; breaking for thresholds or
exporters that assumed `"count"` is an unbounded exact total.

`GET /admin/jobs/count` previously ran an unbounded `COUNT(*)` over the filtered
`jobs` or `jobs_archive` table. It now stops one row past 1,000, clamps `"count"`
to `1000` when more rows match, and adds an additive boolean `"capped"` field:

- **At or below 1,000 matches:** returns `{"count": <exact>, "capped": false}`.
- **Above 1,000 matches:** returns `{"count": 1000, "capped": true}`, meaning
  "at least 1,000 matching jobs" rather than an exact total.

Existing scripts, dashboards, or alerts that compare `"count"` against a
threshold above 1,000 (for example, alerting when `count > 5000`) will never
trigger once the filtered set is clamped to `1000`. Update consumers to inspect
`"capped"` (treat `"capped": true` as `>= 1000`), or monitor backlog depth and
age from the Prometheus metrics (`taskq_queue_depth` and
`taskq_jobs_oldest_pending_age_seconds`) instead of scraping the admin UI's
filtered count route.

### SSE terminal frames can arrive at or behind the last emitted `seq`

Silent for consumers that dedupe `progress` events only; breaking for
third-party SSE consumers that dedupe every frame by `seq`.

The single-job progress stream used to drop any frame whose `seq` was at
or below the last emitted one, whatever its kind. It now delivers
terminal frames there: a terminal write's durable `seq` expression is
`GREATEST(progress_seq, ...)`, so the status can flip terminal while the
durable `progress_seq` stands still (or trails the wire cursor after a
lost flush), and the stream still delivers the `event: terminal` frame.
A terminal recovered from Postgres on a keepalive tick after a dropped
Redis publish lands the same way, and a replayed older `state_change`
can also arrive after a newer `progress`. On the wire, SSE `id:` always
carries the stream's monotonic resume cursor and never rewinds, even
when delivering an older `state_change` or a reconciled `terminal` whose
payload `seq` is at or behind the cursor.

A consumer that dedupes across every event kind discards the terminal
snapshot and can keep stale final progress even after the following
`done` frame closes the stream. Dedupe `progress` frames only, and
deliver a terminal frame whatever its `id:` carries. TaskQ's bundled
consumers (the admin UI and the Python client) already dedupe
`progress` only. The publisher-side allocation rule is unchanged: every
published event still consumes the next `seq` within a worker attempt,
as [State-change events consume the progress
`seq`](#state-change-events-consume-the-progress-seq) records.

## Job lifecycle changes

### Terminal outcome writes raise on drift

Backend implementors and test-twin drivers see a new exception in the drift
window; application code using the client API through a worker is unchanged.

Terminal writes used to resolve through a final catch-all branch. When a job row
no longer matched the branch's preconditions, such as an operator cancel landing
between the read and the write, a claim epoch moving, or a sibling attempt
terminalizing first, the write quietly reported success while writing nothing,
and the drift was invisible. The outcome branches are now typed and exhaustive: a
row outside every branch's preconditions raises, so the drift surfaces at the
write. `denial_reason` also persists on the snoozed-deadline exit, where it used
to be dropped.

Code that drives terminal writes directly, meaning a custom `Backend`
implementation or tests driving the `taskq.testing` in-memory twin, must handle
the raised error. Application code enqueues and awaits through `JobsClient` and
`JobHandle` and never touches a terminal write. The Postgres backend and the
in-memory twin enforce the same contract.

### A crash reclaim honours an in-flight cancel

If a job's holder died while a cancel request was in flight, and the lock stayed
expired past `cancel_grace + cleanup_grace + 60s`, the crash-reclaim sweep used to
put the row back to `pending` with `cancel_phase` and `cancel_requested_at` wiped
whenever retries remained. The retried attempt then ran to completion even though
a cancel had been requested.

The reclaim now evaluates operator intent first. A row carrying `cancel_phase !=
0` past that horizon terminalizes `cancelled` whatever its retry budget, keeps
`cancel_phase` and `cancel_requested_at` as the audit trail of the honored
request, and stamps `finished_at`. The attempt row still records
`outcome='crashed'` with `WorkerCrashed`, and the job row left by a worker that
isolated itself on heartbeat loss now also carries `error_class='HeartbeatLost'`
where it used to be NULL. Automation that expected a cancel-addressed row to
re-run after its holder crashed now sees a terminal `cancelled` row. See
[Cancellation](../cancellation.md) and the [crash-reclaim
interaction](../../architecture/reliability-and-storage.md).

### `unique_for`'s default `unique_states` includes `succeeded`

Breaking for actors that use `unique_for` without an explicit `unique_states`.

The default was `("pending", "scheduled", "running")` and is now `("pending",
"scheduled", "running", "succeeded")`. `unique_for` reads as "at most one job for
this identity in this period", and leaving `succeeded` out freed the identity the
instant the first job completed, so a re-delivered webhook or a double-clicked
button inside a still-open window could run the work a second time. The failure
states (`failed`, `cancelled`, `crashed`, `abandoned`) remain excluded, because
they mean the work did not happen, and matching them would let one transient
failure suppress every later attempt for the rest of the window.

To keep the old "block only concurrent execution" behavior, pass
`unique_states=("pending", "scheduled", "running")` explicitly on the actor.

A dedup onto a job that already finished is now visible: the enqueue logs a
`WARN`-level `enqueue_deduplicated` line naming the matched status, and
`JobHandle.deduplicated_onto_terminal` is `True`.

### Bulk cancel and force deregistration make bounded committed progress

Changes the failure semantics of `JobsClient.cancel_where()` and
`deregister_actor(force=True)`; both remain correct to re-run.

These operations previously did all of their work in one unbounded transaction.
They now drain their match set in bounded committed batches:
`event_writer_batch_size` rows per transaction, each with a server-side
`statement_timeout`. A mid-operation failure therefore leaves the batches that
already committed as durable partial progress instead of rolling everything back,
and a re-run continues where the stopped one left off, because already-cancelled
rows fall out of the match set.

If you relied on all-or-nothing semantics, for example aborting a tenant offboard
on any error and expecting zero cancels, check the returned counts before
retrying: they now reflect only the completed batches. See [maintenance
sweeps](../maintenance-sweeps.md) for the full semantics, including why the drain
terminates on the window count rather than the affected-row count.

### Sub-jobs inherit parent tags by default

Silent for code that did not rely on sub-job tags being empty.

Every `ctx.jobs.enqueue()` call inside an actor body now propagates the parent
job's tags to the sub-job, which makes sub-jobs findable by `JobFilter(tags=...)`
and cancellable by `cancel_where`. Pass `inherit_tags=False` per call to opt out.
Inherited tags make sub-jobs visible to tag-based filters and bulk cancels.

### `start_to_close` cancels the running actor

Silent unless an actor runs past its deadline.

`start_to_close` now cancels the running actor on the transactional path.
`_run_actor_in_tx` wrapped the actor in `asyncio.shield()` inside the `wait_for`
that enforced the deadline, and a shield keeps the shielded awaitable running when
its waiter is cancelled, so the timeout applied to the wait and never to the
actor. The attempt was marked timed out and became eligible for retry on another
worker while the original body kept executing, running every side effect past the
timeout point twice.

An actor that previously ran past its `start_to_close` deadline now sees
`CancelledError` at that deadline, so any cleanup it needs on interruption belongs
in a `finally`. The autonomous path already used a bare `wait_for` and is
unchanged. The outer `shield(_run_actor_in_tx())`, which decouples external
cancellation from an in-flight commit, is untouched.

### Cancel state is cleared on every retry branch

Silent, and it fixes cancels of jobs that retry mid-cancel.

A cancel that escalated to `cancel_phase=2` in the same instant the actor raised
an ordinary retryable exception survived the retry write. `mark_retry`,
`mark_snoozed`, and both `mark_retry_after` variants rewrote `status` and
`scheduled_at` but left `cancel_phase` and `cancel_requested_at` on the row, and a
retry reuses the same row. The next attempt was therefore dispatched already at
FORCED, so the cancel controller's fast-advance jumped straight to FORCED without
ever calling `task.cancel()`, and the job could never be cancelled again: it could
only be abandoned while its coroutine kept running. Both backends now clear the
cancel columns on every retry branch. Terminal branches still keep both columns,
because they are the audit trail and `mark_abandoned`'s `cancel_phase=2` guard
reads them.

### The terminal-write fence survives the attempt ceiling

Correctness fix with one additive `pre` migration,
`01.00.18_02_pre_claim_epoch.sql`. Apply it before rolling the code.

At the attempt ceiling the terminal writes could record the wrong outcome. The
displayed `attempt` counter is stamped by the claim with a saturating increment
(`LEAST(attempt + 1, 32767)`), so a row parked at the smallint ceiling claims at
32767 again and again. A reclaim plus a redispatch to the same worker then gave
the stale execution and the live one the same `(status, locked_by_worker,
attempt)` fence: the stale execution's `mark_succeeded` won, the job recorded the
stale result, and the live execution's write read `WorkerOwnershipMismatch`.
Because the clamped row must still run, the displayed counter keeps its
saturating semantics, and the fix adds a second, non-saturating fence column.

Every row now carries `claim_epoch bigint NOT NULL DEFAULT 0` on `jobs` and
`jobs_archive`. `ADD COLUMN` with a constant default is metadata-only and does not
rewrite the table. The dispatch claim bumps it by exactly 1 per claim, and every
terminal and ownership write that already fenced on `attempt` gained the conjunct
`claim_epoch = <the writer's own claim view>`: `mark_succeeded`, `mark_failed`,
`mark_cancelled`, `mark_retry`, `mark_snoozed`, both `mark_retry_after`
variants, and `mark_interrupted`, including every branch of the multi-branch
statements.

The value a writer presents is the `claim_epoch` of the `JobRow` its own dispatch
returned, and of the actor context's `ctx.claim_epoch`, which the shutdown release
reads. A caller that cannot present one, with a `None` bind, no-ops through the
same machinery the attempt fence uses. The in-memory testing backend mirrors the
semantics exactly. No operator action is needed beyond applying the migration
first: the column is never read by user-facing surfaces, and the displayed
`attempt` counter is unchanged.

### Per-attempt due times are recorded

Observability addition with one additive `pre` migration,
`01.00.20_04_pre_attempt_due_at.sql`. Apply it before rolling the code.

Every `job_attempts` row, and its `job_attempts_archive` twin, now carries
`due_at timestamptz`: the `jobs.scheduled_at` the attempt's claim took the row
against, which is the due time the attempt was waiting for when it was
dispatched. Before this, only the first attempt's wait was reconstructable,
because `jobs.scheduled_at` is overwritten by every retry's reschedule, so
attempts 2 through N had no surviving due time.

The stamp is written by every attempt-row writer: the terminal `mark_*`
statements, the reclaim sweeps' batched inserts, and the isolate write. Each
sources `due_at` from the job row's `scheduled_at` as it stood at that attempt's
claim. On the branches that reschedule in the same statement that writes an
attempt row, such as `mark_retry`'s retried branch, the update returns
`OLD.scheduled_at AS due_at` for the attempt insert, because the locked
pre-update row carries the claim-time value while the `RETURNING` row carries the
next attempt's. The chain therefore reconstructs from the ledger alone:
`due_at(k)`, then `started_at(k)`, then `due_at(k+1)` is attempt k's wait, its
execution, and the next attempt's wait. There is deliberately no index on the
column, because its reads are per job, served by the primary key, or
archive-analytics scans that already bound by time.

NULL means a pre-migration attempt, or during a rolling deploy a row written by an
old worker that named no such column. Historical due times are unrecoverable, so
there is no backfill: a backfill would fabricate data the ledger never recorded.
Treat `due_at IS NULL` as "wait span unknown", never as "zero wait".

### Worker startup rewrites `actor_config.max_attempts` and `retry_kind`

Correctness fix with no migration, because both columns already exist and are
`NOT NULL` with defaults.

Before this fix, `sync_actor_config`'s upsert wrote these two columns only in the
insert branch, so the row kept the DDL defaults (3 and `'transient'`) or whatever
the first registration seeded, forever. Server-side fires build their enqueue
arguments from the stored row, so cron ticks and the admin run-now in the cron
leader fired an actor whose code declared, say, `RetryPolicy(kind="indefinite",
max_attempts=50)` with 3 transient attempts. Producer-side enqueues were never
affected, because they carry the actor reference's literal directly.

The conflict branch now assigns both columns from the registered literal on every
boot. These columns are code-owned, the opposite of the capacity family
(`max_concurrent`, `max_pending`, `result_ttl`, and `queue`), which stay
operator-owned once created and untouched by boots. No operator surface can write
the retry contract: `taskq actor-config set` moves capacity and `move-queue` moves
the queue, and neither touches these columns, so the code literal is the only
declaration of record.

If you have edited these columns out of band with direct SQL against
`actor_config`, the next worker boot overwrites your edit with the code literal
and logs `actor-config-retry-contract-change` at warning level, per actor, with
both the registered and the stored pair. To make a hand edit durable, change the
`@actor(...)` literal in code to match.

### `heartbeat_timeout` interacts with the lease

`heartbeat_timeout` is now enforced by the reclaim sweep, as described in
[breaking changes](breaking-changes.md).
Two related rules matter when you size it: the lease invariant below, and the
rule that a heartbeat tick's command budget counts toward the lease.

### The `lock_lease` invariant accounts for heartbeat command timeouts

Tightened validation: a lease between the old edge and the new floor stops
loading.

The load-time invariant on `WorkerSettings.lock_lease` was `lock_lease >= 4 *
heartbeat_interval`. It ignored the per-command timeouts a heartbeat tick pays: a
failed beat's cycle spans the interval plus one `heartbeat_command_timeout`
budget, and the isolate decision lands on the `(max_heartbeat_failures + 1)`-th
consecutive failed beat, so the lease could lapse before that decision even at the
defaults under contention.

The validator now requires:

```text
lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) +
              (max_heartbeat_failures + 1) *
              (heartbeat_interval + heartbeat_command_timeout)
```

This is the same sizing the lease-renewal threshold derives in
`taskq.worker.heartbeat._lease_renewal_threshold`, so the threshold's floor can
never exceed the lease it guards. The `max(...)` term is the last good beat's
tail, from its mid-tick renewal point to the next tick's start, which the failed
cycles do not cover. At the defaults this is `10 + 4 * (10 + 2) = 58` against the
60-second lease, so the shipped defaults still load. A configuration tightened to
the old edge, meaning a lease at exactly `4 * heartbeat_interval` or any lease
below the new minimum, stops loading with a message naming the command-timeout
term. Raise `TASKQ_LOCK_LEASE` past the minimum, or lower
`TASKQ_HEARTBEAT_COMMAND_TIMEOUT` or `TASKQ_MAX_HEARTBEAT_FAILURES`.

## Dispatch and scheduling changes

### The wake payload names the inserted row's queue

The insert trigger's notification carried an empty payload and woke every
worker's producer. It now names the row's queue (migration `01.00.16_01`, applied
automatically), and a worker's listener wakes its producer only when the payload
names a queue the worker serves.

The COPY bulk path (`enqueue_batch_fast_fixup`) now follows the same contract:
instead of emitting an empty payload, it emits one queue-named payload per
distinct newly pending queue (and nothing when all imported rows remain
scheduled). An empty payload still wakes every subscriber unfiltered: it comes
from lock-expiry reclaim, admin retry, a manual wake, the reconnect backfill, or
an older trigger still live in a rolling deploy. A filtered wake never drops
work, because the worker's jittered fallback poll stays authoritative, so the
worst case for a dropped wake is one poll interval of added latency. External
code that listens on the wake channel and parses payloads, which nothing in TaskQ
does, sees queue-named payloads for both trigger inserts and COPY batches instead
of `''`.

### NOTIFY channels embed a hash of the schema: adopt by restart

Silent for correctly deployed fleets. A rolling deploy across the rename leaves
old workers polling instead of being woken. It also fixes a bug for schema names
of 14 characters or more.

Every NOTIFY channel now embeds `schema_channel_tag(schema)`, the first 10 hex
digits of `sha224(schema)`, in place of the schema name: `taskq_wake_taskq`
becomes `taskq_wake_124a200651`. Channels are Postgres identifiers bounded by 63
bytes, `LISTEN` silently truncates longer ones, and `pg_notify` rejects them,
while a schema name alone may be 63 characters. With the name interpolated, the
per-worker cancel channel broke from a 14-character schema on: every cancel's
notification errored, was logged as `cancel-request-notify-failed`, and
cancellation fell back to the heartbeat poll. The wake channel broke every
enqueue from a 53-character schema. The tag makes every channel's length
independent of the schema, and settings loading now refuses any schema whose
channels would not fit.

Migration `01.00.14_01_pre_wake_channel_schema_tag.sql` redefines the wake
trigger to compute the same tag in SQL. Once it applies, workers of the previous
release stop receiving wakes, because they listen on the old name, and claim on
their poll interval until restarted. New workers are woken normally, and nothing
errors. Adopt by restarting the fleet onto the new release after migrating,
rather than rolling it, the same rule as the schema-qualified advisory locks
below.

Anything outside TaskQ that issued `SELECT pg_notify('taskq_wake_<schema>', '')`
must switch to the derived name. [workers.md](../workers.md)
carries the SQL expression.

### Schema-qualified advisory locks: adopt by restart

Silent for correctly deployed fleets. A rolling deploy across the rename has a
split-leader window.

The advisory-lock names are now schema-qualified:
`taskq:maintenance_leader:<schema>`, `taskq:cron:<schema>`, `taskq:prune:<schema>`,
`taskq:archive_expiry:<schema>`, and `taskq:migrate:<schema>`, replacing the
unqualified forms outright. Advisory locks live in a per-database namespace, so
the unqualified names serialized every schema in the database against each other:
two schemas sharing one Postgres instance meant one schema's leader could starve
the other's.

The upgrade hazard is a rolling deploy. Old and new workers hold different lock
names, so during the roll both an old and a new worker can act as leader of the
same schema at once. The maintenance sweeps stay row-safe in that window, because
every snapshot uses `FOR UPDATE SKIP LOCKED`, but cron gains a double-fire window,
because its advisory lock is what serializes ticks. Nothing errors anywhere, and
the fleet-level signal is `sum(taskq_maintenance_leader_is_leader) != 1`.

Adopt by restarting the fleet onto the new release rather than rolling it: stop
the old workers, then start the new ones. The exposure window is the deploy
itself, not the steady state.
[Upgrade discipline for lock names](../maintenance-sweeps.md#upgrade-discipline-for-lock-names)
has the reasoning, and the `TaskQLeaderLockContention` runbook entry carries the
same note.

### Retries at the backoff cap spread under the cap

Silent. Only the distribution of capped retry delays changes; the documented
bounds are unchanged and `jitter=0` remains the identity.

Jitter was applied to the saturated curve value and the draw was clipped at the
effective cap, so the upper half of the band collapsed onto the cap exactly, and
about half of a cohort retrying at the cap came due at the same instant. That is
the herd the jitter exists to spread, on the retries most likely to follow a
fleet-wide event. The band is now fitted under the cap before the draw, so a
capped retry (the default exponential policy from attempt 11, any `fixed` or
`linear` policy whose base reaches the cap, any curve above `max_retry_backoff`,
and every reclaimed cohort at the ceiling) is drawn uniformly from `[cap × (1 -
jitter), cap]`, which is 48 to 60 minutes for the default policy. The random path
and the row-derived reclaim path, in Python and in SQL, evaluate the same
expressions, so they stay bit-for-bit equal. See
[retries.md](../retries.md).

### The dispatch fence refuses every row stamped `metadata.hold`

That refusal costs one heap visit per standing held row per dispatch round.

A stamped row is the held representation, because the in-process claim already
refused it and the fleet now agrees, so a dead stamp can no longer be re-claimed.
The predicate is not indexable: `jobs`' only GIN index serves `@>`, not `?`. On a
human-in-the-loop queue with deep standing untimed holds, both dispatch
statements' row work therefore grows linearly with the held rows ahead of the
first routable one, on every round, for as long as those holds stand. The old
depth-flat behavior still holds for vanilla and routable rows.

The trade-off: a queue whose pending population is mostly parked on human holds
now pays a proportional read at the dispatch poll cadence. Keep standing untimed
holds bounded where you can, since timed waits expire and the reconcile clears
dead stamps, and size a human-in-the-loop fleet from the measured held-backlog
numbers rather than the vanilla depth curve.

### `dispatch_scope_by_home_queue` is a deprecated no-op

The setting is accepted again so configurations that set it keep loading, but
dispatch is assignment-routed now and the flag has nothing left to apply. The
worker logs a `deprecated-setting-ignored` WARNING at startup when it is set.
Delete `TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE` from the environment.

### Worker pools send no per-connection settings in the startup packet

Breaking only in the sense that a worker which failed to boot behind a strict
pooler now boots, and a client-side `jit = off` that silently rode every
dispatcher connection is gone. Set it server-side if you want it.

Every pool the worker builds opens with no `server_settings=`. asyncpg sends each
entry in the Postgres startup packet, and a pooler that rejects unknown startup
parameters (PgBouncer: `unsupported startup parameter: jit`) refuses the
connection before authentication. With a single `TASKQ_PG_DSN` pointing at the
pooler, the eagerly opened boot pools never came up, and the error named neither
the parameter nor the pool.

The dispatcher pool's `jit = off` entry was a guard whose measured win had already
moved into the dispatch statement itself. A per-claim `SET LOCAL jit = off` is not
a replacement, because the claim runs in autocommit and has no transaction to
scope it to. Operators who want the guard should set it where no startup packet is
involved:

```sql
ALTER ROLE taskq SET jit = off;
```

Or append `?options=-c%20jit%3Doff` to the DSN; see
[ops.md](../ops.md).

The per-slot transaction pool's inherited `search_path` and `role` remain startup
parameters by design: they are session state a loop-scope connection declared,
they must survive the pool's release-time `RESET ALL` (startup-packet values do,
a post-connect `SET` does not), and the slot pool always uses the direct DSN. If
your direct DSN itself routes through a pooler and you register a loop-scope
connection, add `ignore_startup_parameters=search_path,role`, or whichever
parameters you actually inherit, to the pooler's config.

### The dead-connection retry no longer re-runs committed writes

Silent unless your database kills connections mid-flight. When it does, the
behavior you get is the one you already wanted.

The retry guard behind the enqueue paths and the bulk-cancel drain
(`_with_fresh_connection_retry`) covered the whole acquire, run, and release
cycle. A pooled connection whose server died between the operation's last
acknowledged statement and the pool's release-time reset raised asyncpg's
`InternalClientError` from the release. The old wrapper read that as dead on
acquire and re-ran the operation with the same arguments. Because the enqueue
table's `id` is the primary key and the operation carries its id, that re-run could
not land a second row: it raised `UniqueViolationError` for an enqueue that had
already committed and would run. The harm was that an error came back for work
that succeeded, and the invitation it created: a caller that retried on the error
issued a fresh-id enqueue, and that row landed, which is the route that runs the
job twice.

Two mechanisms now split the concern:

- The guard's checkout bounds the release with `pool.release(conn, timeout=...)`
  at 5 seconds and never raises a release failure, so an operation whose work
  committed gets its result back and one `pool-release-failed` WARNING is logged.
  The bound also unwedges the hang the old path could hit: against a silently dead
  server, with no FATAL, no FIN, and a frozen or partitioned endpoint, the
  unbounded reset parked the caller's task and `pool.close()` forever. It now
  times out after 5 seconds, asyncpg terminates the connection, and the pool opens
  one on the next acquire.
- The retry is refused once the operation marked a write durable: the insert's
  acknowledgement on the autocommit branches, and the transaction commit's on the
  batch, COPY, and cancel branches. A connection that dies between the write and a
  later statement of the same attempt surfaces its error instead of re-issuing the
  write, so the ambiguous outcome is handed to the caller. A connection poisoned
  before the first statement still costs exactly one transparent retry, because
  nothing was sent.

A mid-query kill is unchanged: it raises `ConnectionDoesNotExistError`, a Postgres
error this wrapper does not retry, and whether the statement committed before the
server died is unknowable from the client. Idempotency keys remain the dedup
channel for the retry you choose to issue in that case.

### The bootstrap's ensure-slots pass is bounded

Robustness fix; a hang is gone. The worker bootstrap's per-reservation ensure pass
called `ConcurrencyReservation.ensure_slots` with no bound, so under dispatcher
pool starvation the bare `pool.acquire` waited forever. The pass now carries the
same `dispatcher_command_timeout` budget every sibling bootstrap await has, and an
acquire lapse logs the typed `ensure_slots_timeout` event, distinct from the
generic `ensure_slots_failed`, and continues booting. The next restart re-runs the
idempotent materialization.

`ensure_slots`, `slot_rows_exist`, and `ConcurrencyReservation.acquire` grew an
optional `timeout=` forwarded to `asyncpg.Pool.acquire` for callers with a budget
in hand. The default `None` keeps the previous unbounded behavior.

## Clock, retention, and result changes

### Time is unified on the database clock

Breaking for `Backend` implementors and for callers passing absolute
`schedule_to_close` datetimes.

`EnqueueArgs.scheduled_at` is now nullable: an immediate enqueue passes `None`
and the server stamps it, with no client-side `now()` default, and `Backend`
implementations that require a non-`None` datetime fail loudly. The raw
`schedule_to_close` datetime form is deprecated in favor of
`schedule_to_close_interval`, or of declaring `retry.time_budget` on the actor,
because absolute datetimes cross clock domains and can misbehave under skew. Every
enqueue branch writes the deadline from one domain: server clock plus interval.
The rate-limit Redis Lua scripts derive `now` from `redis.call('TIME')`, and the
caller-supplied `now` argument is gone.

### Every mixed-clock decision is single-arbiter on the store's clock

Silent; behavior under clock skew changes.

The application process and the database server keep separate clocks that can
diverge or step, from VM pause and resume to NTP drift. Every place that mixed the
two domains in one decision is now anchored to the database clock: workgroup
supervisor freshness is computed server-side, cron ticks read the server clock
inside the leader transaction with the catch-up cutoff and beyond-window recompute
server-anchored, rate limiting runs on the store's clock, prune and archive
cutoffs and enqueue-pinned result TTLs are stamped server-side, and the batch COPY
path is server-stamped through an in-transaction fixup.

### `job_events` rows past the retention period are deleted

Silent, except that event history older than the retention window disappears. A
`watch_reclaims` consumer whose cursor the horizon passed now fails visibly with
`EventRetentionGapError` instead of skipping silently.

`job_events` rows older than `TASKQ_EVENT_RETENTION_PERIOD`, 7 days by default,
are now deleted by a leader sweep regardless of parent-job status, and
`timedelta(0)` disables it. The crash-reclaim outbox slice
(`kind='state_change' AND detail->>'reason'='lock_expired'`) is carved out of the
ordinary window so an unread reclaim event survives it, but the carve-out is
bounded: the same sweep deletes that slice once it is older than 100 times the
retention period (`RECLAIM_OUTBOX_RETENTION_MULTIPLIER`), because a fleet with no
`watch_reclaims` consumer would otherwise retain every reclaim event forever.

Shortening the retention period shortens that window proportionally, so a
`TaskQ.watch_reclaims` consumer lagging past 100 times retention loses events. The
event-prune watermark, `job_events_prune_state`, records the highest deleted
event id, so the resumed stream ends loudly with `EventRetentionGapError` naming
the cursor and the watermark instead of skipping to live. Size the retention
period against your slowest consumer's worst outage, not only against event
volume. Recovery after a crash-before-consume is to recreate the watcher fresh
with `watch_reclaims(after_id=0)`, accepting the loss the error reported, because
the deleted events cannot be refilled.

### An expired result reads as expired

Silent, other than that a late poller's error is now distinguishable and
`result_expires_at` survives the sweep that stamps it.

Before this change, the result-TTL sweep nulled `result`, `result_size_bytes`, and
`result_expires_at` together, so a client polling `JobHandle.wait` after the TTL
got a `ResultUnavailable` that read exactly like a job whose actor returned
`None`. The loss was observable but not explainable. The sweep now nulls only
`result` and `result_size_bytes` and keeps the past `result_expires_at` stamp, and
`ResultUnavailable` grew a `reason` attribute:

- `"result_ttl_expired"`, with the expiry instant in the message, when the row
  carries the past stamp.
- `"not_stored"` when it carries no stamp or a future one.

One honesty note: the stamp proves the result's TTL elapsed, no more. The
completion write stamps `result_expires_at` even when the actor returned `None`
for a non-`None` result type, and the sweep's `AND result IS NOT NULL` guard never
touches such a row, so a past stamp cannot distinguish a swept result from a row
that never stored one. The message asserts only that: the TTL elapsed at time T
and no result is stored, whether swept after expiry or never stored. The in-memory
backend's read view applies the identical rule, so tests see the same failure on
both backends. A retried job cannot inherit a stale receipt: `retry_job` re-pends
with `result_expires_at = NULL`, and the terminal write recomputes from the
actor's TTL at the new completion.

```python no-exec - fragment; inspected inside a handler around JobHandle.wait()
if isinstance(exc, ResultUnavailable):
    if exc.reason == "result_ttl_expired":
        ...  # the TTL passed; re-run if the value matters
    elif exc.reason == "not_stored":
        ...  # the actor returned None, or the result was never written
```

### TaskQ-built client pools carry a 10-second per-query bound

Silent, other than that a black-holed database now raises instead of parking the
client forever.

Every pool TaskQ builds for a client, the DSN pool at `TaskQ.open()` and the
`pg_provider` sugar's factory pools, now carries an asyncpg `command_timeout` of
10 seconds. Previously a black-holed Postgres, with packets dropped and no reset,
parked the client's first `enqueue`, `get`, or `cancel` indefinitely, because
client processes install no watchdogs. The query now fails with `TimeoutError` after
10 seconds.

The trade-off cuts the other way for a slow but alive database: a legitimate
client query exceeding 10 seconds is now cancelled, so size client-side
expectations and any outer retry accordingly. The bound is deliberately above the
enqueue-path lock budgets, which default to 5 seconds, so server-side
`lock_timeout` still fires first and a lock refusal surfaces as the typed
`MaxPendingLockTimeoutError`, `UniqueForLockTimeoutError`, or
`IdempotencyKeyLockTimeoutError` rather than a bare `TimeoutError`. Pools you
supply yourself through `pool=` or `pool_factory=` stay caller-owned, and their
timeouts are your choice.

### TaskQ client reads the `.env` cascade for lock budgets and the schema default

Silent widening, and a constructor failure class is gone.

The `TaskQ` client's lock-budget read for `TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS` and
its two siblings previously read the process environment only, so a value set in
`.env` reached the worker's server-side budgets but not the client pool's derived
`command_timeout`, and the two sides silently disagreed. The read now resolves
through the same layers the worker's `TaskQSettings.load()` reads: the process
environment, then the `.env` cascade, honoring `DOTENV_OVERRIDE`,
`DOTENV_READ_DOTFILES`, and `DOTENV_READ_ENVIRON`. It never writes into
`os.environ`.

The default schema resolution also changed:

- **In v0.2.2 and earlier:** the default was the literal `"taskq"`, and no
  environment or `.env` value was read at all.
- **In the first connection-stack landings:** the constructor ran a full
  validating `TaskQSettings.load()`, so `TASKQ_SCHEMA_NAME` was honored from the
  process environment and `.env`, but any other malformed `TASKQ_*` value, such as
  `TASKQ_ADMIN_PORT=not-a-port`, raised inside an embedder's constructor.
- **Now:** the value resolves through the same cascade and then validates alone. A
  malformed `TASKQ_SCHEMA_NAME` still raises, because it is the client's own field
  and reaches raw SQL, and the worker's load fails the same value. An unrelated
  malformed setting can no longer break `TaskQ()` construction.

An explicit `schema=` argument still wins over every layer, so embedders that pass
their loaded schema explicitly are unaffected.

### Missing `.env` files no longer emit a warning

Silent; real dotenvmodel warnings remain visible. TaskQ's custom missing-dotfiles
filter is removed. dotenvmodel 1.8 and later reports an empty cascade at INFO
rather than WARNING, so ordinary CLI loads stay quiet without suppressing
unrelated misconfiguration warnings, such as an invalid `DOTENV_*` value or a
duplicate key.

## Logging, metric, and error-text changes

### The structured-log event `state_change` is renamed to `state-change`

Breaking for log pipelines; `state_change` shipped in v0.2.2.

The job state-transition event is emitted as `state-change` from every backend
that logs a transition, so one name covers the Postgres and in-memory paths.
Nothing fails, but saved searches and alert rules stop matching. Update any query,
dashboard panel, or alert rule that selects on `state_change` before upgrading, or
you lose visibility silently.

Three other event names were kebab-cased in the same pass
(`batch_streaming_enqueued`, `pg_credential_refresh_failed`, and
`cancel_where_notify_failed`), but none of them ever appeared in a release, so no
consumer can be matching the old spellings.

### State-change events consume the progress `seq`

Publisher-side sequence allocation now orders progress and state changes
strictly within a worker attempt.

A state-change event, meaning the dispatch `running` transition, retries,
snoozes, and every terminal or interrupted exit, used to carry the last progress
event's `seq` unchanged. On the publisher side it now consumes one past it, and
the durable `jobs.progress_seq` advances with `GREATEST(progress_seq, ...)` so
it normally ends at the terminal event's consumed value (though a terminal row
can still land at or behind a subscriber's wire cursor after a lost flush or a
reclaimed attempt; see [SSE terminal frames can arrive at or behind the last
emitted `seq`](#sse-terminal-frames-can-arrive-at-or-behind-the-last-emitted-seq)).
The reason: consumers deduping or resuming by `seq` alone treated every
state-change event as a duplicate of the progress event sharing its number and
dropped it, so a terminal event could never arrive and an SSE stream never closed.

Consumers that dedupe progress events see extra, correctly ordered values and need
no change. Consumers that special-cased the old repeats, or that snapshotted from
Postgres on every reconnect because seq-cursor delivery of state was unreliable,
can drop the special cases.

Scope the guarantee to events whose durable write landed. Across worker death it
does not hold, because the reclaim sweep does not touch `progress_seq`, so the
reclaimed job's next attempt re-publishes `running` at a seq the wire already
carried; a terminal publish whose `mark_*` write failed repeats its seq on retry
the same way. A consumer can therefore see the same seq twice with different
payloads, and the Postgres snapshot stays authoritative across the gap. During a
rolling deploy, workers still on the previous release repeat the head instead of
consuming a new seq until they are upgraded, and a seq-cursor guard already drops
those duplicates. There is no migration: the counter keeps its column, type, and
monotonicity.

### `ctx.progress()` coalesces Redis publishes and no longer blocks

Progress publishing was fire-and-forget in name only: `ctx.progress()` blocked
the actor on a synchronous Redis round trip. It now publishes through background
tasks with a drain on shutdown.

At most one publish per job is in flight at a time. A call that races a running
publish latches onto the buffer, and the running task re-publishes the latch when
its round trip lands, so the final publish always lands and the latest state is
what subscribers see. Intermediate events under publish pressure are skipped,
which the consumer-side seq-discard rule already treats as replaceable.
Postgres-side coalescing is unchanged.

### Cron payload-factory budget exhaustion defers instead of striking

A factory-backed cron schedule that the tick's funded budget could not pay for
used to take a failure strike: `consecutive_failures` incremented,
`last_fire_error` set to a "tick budget exhausted" reason, and healthy schedules
marched behind one hung factory to auto-disable in lockstep. It now advances
`next_fire_at` one leader tick and retries, with no strike and no error text.

Micro-grants are gone too. A leftover too small to honor was previously granted as
a micro-grant, cutting slower factories into manufactured
"timed-out-after-0.08s" strikes behind a slow but successful monopolizer. A
factory is now called only when the leftover can fund at least
`TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` or a quarter of the tick's funded budget,
whichever is smaller, and smaller leftovers defer. Operators keying on the old
`last_fire_error` text should watch the `cron-fire-budget-deferred` log event and
the `taskq.cron.budget_deferrals` counter instead. Genuinely slow or hung
factories still strike exactly as before.

### `taskq.cron.consecutive_failures` is relabeled and bounded

Breaking for dashboards and alert rules keyed on the old label.

The metric's dimension is now the schedule row's `actor`, bounded to the first 100
distinct names a worker process sees, with later names collapsing onto `_other_`,
instead of the per-schedule UUID. Dashboards grouping by `schedule_id` lose their
series on upgrade. Per-schedule attribution lives on the `cron fired` and `cron
fire failed` log lines and on the `cron fire` span's `taskq.cron_schedule_id`
attribute.

The per-actor balance is reconciled against the database every tick: each tick
re-derives the per-actor sum over the whole `cron_schedules.consecutive_failures`
table, so disable, re-enable, and delete actions taken in any process self-correct
on the next tick with due work, and the value returns to zero once no schedule is
failing. `cron_schedules.consecutive_failures` and the logs remain the
authoritative per-schedule record. Alert on
`taskq.cron.failure_disabled_schedules > 0` for failure-count auto-disables
(`TaskQCronScheduleDisabled`), and monitor `taskq.cron.disabled_schedules` for
total disabled fleet inventory, sampled on the leader's metrics cadence and on
auto-disabling ticks.

### `taskq_leader_lock_contention_total` stops rising in a healthy fleet

It previously incremented on every follower's every heartbeat, so the
sustained-rate alert fired permanently wherever more than one pod ran. It now
records one event per distinct holder a pod finds in its way. Dashboards that
graphed the old always-rising counter go flat.

### Scrub messages and cookie values

Scrubbed exception messages on the `job_exception` and `job_timeout` log lines are
bounded at 2000 characters. The durable `ErrorInfo` row now carries the same
scrubbed, bounded message text as the log line (credentials masked, `DETAIL:`
dropped, NUL-escaped), while the durable `error_traceback` is not subject to
that message bound. Ordinary in-process failures keep Postgres `DETAIL:` row
values for operators; isolated-actor tracebacks cross the process boundary
with those lines already dropped. The bound follows
`TASKQ_EXCEPTION_MESSAGE_MAX_CHARS` when raised.

`Cookie:` and `Set-Cookie:` header values are also masked in scrubbed exception
messages and logs. Exception messages, tracebacks, spans, and structured log
fields scrubbed by TaskQ's exception redaction now mask those header values, in
bare HTTP, JSON, Python repr, and backslash-escaped frames, to `***`. The masking
is unconditional and is not disabled by `TASKQ_EXCEPTION_REDACTION_ENABLED=false`,
so any dashboard or alert inspecting raw cookie values in error payloads now sees
`***`. See [exception redaction](../observability.md).

### Keyed rate-limit `key_fn` errors no longer embed the payload

Silent; the error text changes. The `RateLimitRegistry`'s "key_fn returned an
empty key" `ValueError` interpolated the whole payload, and that exception
propagates into the persisted `error_message` and the web admin through generic
exception handling, where payload values are attacker-controlled. The message now
names only the ref, matching the sanitization contract `PayloadValidationError`
follows in `taskq._validation`.

### Worker failure diagnostics are no longer swallowed

Silent; log volume and log fields change.

Timeout and generic-exception attempts log `job_timeout` and `job_exception`
WARNING events carrying `error_class`, `error_message`, and `error_traceback`.
Every terminal, non-retryable failure across all five handlers emits exactly one
`job_failed` ERROR event with `job_id`, `actor`, `attempt`, `cause`, `error_class`,
and handler context such as `snooze_count`, `consume_budget`, and `bucket_name`.
That gives one alertable event per dead job, with per-attempt diagnostics at
WARNING so retryable attempts produce no ERROR noise.

A retry that the row's `schedule_to_close` deadline refuses at the write, leaving
the job `failed` with `cause=DeadlineExceeded`, is a terminal failure like any
other: it emits the same `job_failed` event and fires `on_retry_exhausted` and the
`ErrorReporter` once. Tracebacks are formatted from the explicit exception object
rather than the ambient `sys.exception()`, so handler calls outside an `except`
block no longer record `'NoneType: None'`. The `terminal-write-failed` event now
includes `job_error_traceback` and `infra_error_traceback`. Timeout spans
(`lifecycle.scheduled` and `lifecycle.failed`) report the concrete exception class
instead of a hardcoded `TimeoutError`, agreeing with the log fields. Snooze,
`RetryAfter`, and `ReservationUnavailable` terminal outcomes and the stranded-jobs
leader sweep also log their failure details.

### `on_retry_exhausted` awaits any Awaitable

Silent, and non-coroutine awaitable callbacks now actually run.
`on_retry_exhausted` uses `inspect.isawaitable()` instead of
`inspect.iscoroutine()`, so a callback returning a `Task` or a custom awaitable is
awaited instead of silently skipped.

### The queue-depth alert fires on oldest-pending age

Operator-visible: the bundled `TaskQQueueDepthHigh` alert's expression changed,
and any override of it must be re-expressed.

The rule previously fired on raw depth, `taskq_queue_depth > 1000`. It now fires
on the oldest pending job's age, `max by (actor, queue)
(taskq_jobs_oldest_pending_age_seconds) > 900`, sustained for five minutes.
Depth alone is ambiguous: a deep queue that drains is healthy throughput, and a
queue-summed number cannot tell a busy shared queue from an actor nobody consumes.
A misrouted actor produces no refusal and no failed job, and its rows pile up
pending while every check stays green and its age series rises without bound while
its queue-mates stay flat. The per-`(actor, queue)` attribution names exactly
whose `TASKQ_QUEUES` coverage to check.

`taskq_queue_depth` is still emitted, so dashboards and any rules you wrote
against it keep working. If you overrode the bundled alert's threshold, re-express
the override in seconds of oldest-pending age.

### Packaging and dependency changes

Silent; install behavior changes.

- `humanize` moved from the core install to the `[fastapi]` extra, because it was
  bloating core installs.
- `starlette` and `prometheus_client` are declared as direct dependencies rather
  than relied on transitively.
- Dependency ranges in `pyproject.toml` use lower bounds without speculative upper
  caps, and reproducibility comes from `uv.lock` and `uv sync --locked`.
- There is no `[web]` extra: the admin UI and FastAPI integration install with
  `taskq-py[fastapi]`.
- Documentation correction: `TASKQ_ENVIRONMENT` is a deployment label that gates
  the unauthenticated-admin warning, not the variable that selects `.env.{env}`
  files. `ENV` does that.

## Default changes

### The default termination grace period rose from 75 to 90 seconds

Action required before upgrading for any deployment that set its platform's stop
grace against the old 75-second number: Kubernetes
`terminationGracePeriodSeconds`, an Azure Container Apps or ECS stop timeout,
Docker Compose `stop_grace_period`, or systemd `TimeoutStopSec`.

`TASKQ_TERMINATION_GRACE_PERIOD`, the worker's own SIGTERM-to-forced-exit budget,
now defaults to 90 seconds. Nothing rejects the old value: an explicitly set
number keeps working, and a deployment that never set the variable picks up the
new default on its next image roll.

Why: two provider-release closes joined the modelled teardown tail, and rate-limit
cancellation cleanup joined the model. The bounded-close unwind that runs at the
end of every shutdown (`taskq._close.worst_case_teardown_tail`) went from 6
sequential closes (about 32 seconds) to 8 (about 42): the credential providers a
managed-identity deployment resolves, one Postgres and one Redis, each close once
after every resource built through them. Separately, a consumer cancelled
mid-admission during the unwind pays a bounded rate-limit rollback of up to 5
seconds before those closes start (`taskq._close.RATE_LIMIT_CLEANUP_TIMEOUT_SECS`).
At the default phase graces of 30 and 10 seconds, the modelled worst case rose
from 72 to 87 seconds, so the old 75-second default no longer covered it.

The action: a platform grace pinned to 75 seconds now sits about 12 seconds below
what the worker needs, so the platform kills the worker mid-teardown, right in the
provider-release step that motivated the change. The kill truncates in-flight
terminal writes, the jobs' leases expire, and the leader's crash-reclaim sweep
re-runs the work later, so the shutdown degrades to the crash-reclaim path instead
of finishing cleanly. Before upgrading:

- Raise the platform grace above the worker's worst case. At the shipped defaults,
  87 seconds is the safe base and 90 leaves 3 seconds of margin for non-isolated
  workers. If the worker hosts `@actor(isolate=True)` sync actors, isolated process
  pool teardown adds `TASKQ_ISOLATE_KILL_GRACE + 2` seconds, which is 4 seconds at
  the default 2-second kill grace, for a 46-second close tail and a 91-second
  graceful worst case. In that case set `TASKQ_TERMINATION_GRACE_PERIOD=100` and a
  platform grace of at least 110 seconds, with 120 recommended.
- Or compute it from your settings: `TASKQ_CANCELLATION_GRACE_PERIOD +
  TASKQ_CLEANUP_GRACE_PERIOD + ~42s base bounded-close tail + 5s rate-limit
  cancellation-cleanup tail`, plus `TASKQ_ISOLATE_KILL_GRACE + 2s` when isolated
  actors are registered. The formula and its caveats are in
  [deployment.md](../deployment.md).
- Keep the platform grace at or above `TASKQ_TERMINATION_GRACE_PERIOD` itself, so
  the worker's own watchdog, not the platform, owns the shutdown deadline.

Two signals help confirm the sizing. The worker logs
`shutdown-budget-exceeds-termination-grace` at startup when its own settings fall
short of the model, but that compares settings to settings: the platform's grace
is invisible to the worker, so a manifest still pinned to 75 seconds produces no
warning anywhere and can only be caught by auditing the deployment config against
the formula above. The settings tables in
[configuration.md](../configuration.md) and
[workers.md](../workers.md) carry the new default.

### Workflow steps default to the `default` queue

Strict-mode workers, meaning `TASKQ_QUEUES_STRICT=1` or an app declaring
`WorkflowApp(queues_strict=True)`, that import a `WorkflowApp` whose cohorts
project onto queues the worker does not consume now refuse the boot with
`WorkflowQueueUnconsumedError`. Non-strict boots warn. Deployments whose workers
consume `default` are unaffected.

Every workflow wiring verb places its node on the `default` queue unless told
otherwise: `step`'s `queue=`, the map's `map_queue=`, the typed route's `RouteArm`
fallback, the chain's rows, and the loop's nodes, the same default the vanilla
`@actor` carries. The trap is the deployment layout, not the default: a fleet whose
workers are queue specialists, each consuming its own `TASKQ_QUEUES` subset and
nobody consuming `default`, never claims the workflow's rows. The strand is silent
by construction, because the fork's insert succeeds, the dispatch claim matches
only the claiming worker's own queues, and the rows sit pending with no error and
no log.

If your workers do not run `default`, declare the queue: pass `queue=` explicitly
on the wiring verbs and on per-branch and per-chain placements, keeping the
one-actor-one-queue rule, so a heterogeneous placement uses distinct actor names
per queue (see [Workflows](../workflows.md)).

The boot-time check runs when the app declares `queues_strict=True` or
`TASKQ_QUEUES_STRICT` is set. Every worker that imports the app projects its
cohorts, and a boot whose consumed set names none of a projected cohort's queues
fails loudly in strict mode, with `WorkflowQueueUnconsumedError` naming the
unconsumed queues, the consumed set, and the two remedies: add each queue to a
worker's `TASKQ_QUEUES` or `--queues`, or route the step elsewhere. Non-strict
boots proceed with one aggregated `workflow-cohorts-on-unconsumed-queues` warning,
whose message spells the remedy, since a sibling worker may legitimately consume
the queue.

The two declarations combine with OR: the boot refuses when either is set, and the
environment variable can only add strictness. One app's `queues_strict=True`
tightens the check for every co-resident app too, so in a process importing
several apps, a co-resident app's sibling-served cohorts refuse as well. The check
runs before the cohorts' `actor_config` sync, so a refusing process writes
nothing. A worker consuming nothing at all keeps the separate
`worker-consumes-no-queues` warning.

### The admin SSE gained a fifth topic: `holds`

Breaking for any consumer that derives resource budgets from the admin SSE topic
list, because a budget derived from that list now under-counts by one.

`GET /admin/sse/{topic}` validates `topic` against a closed set, and workflow
support adds `holds`, the hold and decision stream the run explorer's holds panel
reads, alongside `jobs`, `workers`, `queues`, and `history`. Anything that
enumerates the topic list to size its own resources, such as a semaphore keyed per
topic or a connection-pool budget allocated per topic, now comes up one short.
Count `holds`. The endpoint is capped per topic by `TASKQ_ADMIN_MAX_SSE_CONNECTIONS`;
see [the admin UI](../admin-ui.md).

### Bulk enqueues partition `max_pending` admission per actor

Breaking for handlers of bulk cap refusals.

`enqueue_batch()`, `enqueue_batch_fast()`, and the chunked form of
`enqueue_batch_streaming()` now admit the within-cap actors' items and refuse only
the over-cap actors' items as whole groups, raising
`BatchMaxPendingExceededError` after the admitted items are stored. Previously one
capped actor aborted the whole call with `MaxPendingExceededError` and nothing was
enqueued.

- `except MaxPendingExceededError` no longer catches bulk cap refusals, because the
  new error is deliberately not its subclass. Catch it explicitly; it names each
  refused actor (`refusals`), the refused item indices (`refused_indices`), and the
  admitted count (`admitted_count`).
- `except BackpressureError` now catches an error under which part of the batch is
  stored, so a handler that blindly retries the whole batch duplicates the admitted
  items. Consult `admitted_count` and `refused_indices` and retry only the refused
  items, or rely on `idempotency_key`s.
- Durability is path dependent: committed when the call owned its transaction,
  uncommitted on a caller-supplied open transaction, and on the streaming
  no-connection path a refusal surfaces after a durably committed prefix, with
  indices global to the stream. The atomic path keeps the all-or-nothing contract
  and still raises plain `MaxPendingExceededError`.

### Default-on workflow leader sweeps

Two leader-sweep branches switch on with this upgrade and start acting at the
first post-upgrade sweep, with no flag and no migration step:

- The workflow outbox branch prunes delivered outbox rows past the retention
  period, one bounded batch per pass, with a 24-hour default.
- The step-cache sweep prunes the cross-run cache's expired results on the
  leader's cadence, with a 1-hour default.

The other five flow-history retention branches stay off until an operator sets
their retention period, because nothing runs until a period is declared. The
two default-on branches delete only expired or delivered data, never a run's
history.

### Rolling deploys from 0.2.2: old pods' prune sweep fails after `01.00.03`

Known, bounded, and self-healing. The behavior is documented in the
`01.00.03_01_pre_idempotency_scope.sql` header and repeated here because it is the
one rolling-deploy case the migration chain cannot protect.

A fleet rolling from 0.2.2, whose schema predates `01.00.03`, hits this: 0.2.2's
prune and archive sweep moves terminal rows with a positional `INSERT INTO
jobs_archive SELECT j.*, ...`, which relies on `jobs` and `jobs_archive` sharing
physical column order. `01.00.03` appends `idempotency_scope` to both tables, and
`ADD COLUMN` always appends at the end of each table's own order, so on
`jobs_archive` the new column lands after `archived_at` and `expire_at` while on
`jobs` it lands after `tags`. The orders diverge, and every old-pod prune attempt
fails with a type error until the last old pod exits.

The failure is non-destructive: the sweep's statement rolls back cleanly, nothing
is lost or corrupted, and dispatch, enqueue, and dequeue are unaffected. The cost
is retention lag while old pods lead: terminal rows accumulate for the window and
the old leader logs a prune failure per sweep tick. This release's sweep names
every column explicitly, so pruning drains as soon as a new pod holds leadership.
Fleets that need a bounded window can apply the migrations and roll the pods back
to back, or promote a new pod to the maintenance leadership before the retention
cutoff matters.

## Platform and deployment changes

### Workgroup health and metrics port ownership

If you run `taskq workgroup start` with `TASKQ_HEALTH_PORT` or
`TASKQ_METRICS_PORT` set in the container environment or `.env`, including
single-worker workgroups, these behaviors changed:

- **`TASKQ_HEALTH_PORT` is owned by the workgroup supervisor and enforces
  bearer-token auth outside dev.** Previously it was inherited by every child
  worker, so multi-worker workgroups failed with `HealthTcpBindError` crash loops
  while single-worker workgroups served an unauthenticated worker listener.
  Children now always run with `--no-health-tcp` and use only their per-generation
  Unix health sockets, while the supervisor serves aggregate `GET` and `HEAD`
  `/live` and `/ready` on `[supervisor].health_port` or `TASKQ_HEALTH_PORT`.
  Outside `dev` and `development`, the supervisor fails closed at startup unless
  `TASKQ_HEALTH_TOKEN` is configured, with `Authorization: Bearer <token>` from
  your probes, or you opt out with `TASKQ_HEALTH_REQUIRE_TOKEN=false`. Both `taskq
  ui serve` and the supervisor validate the token at startup as a non-empty
  printable ASCII bearer token with no spaces, tabs, or control characters.
  Secrets with trailing newlines or whitespace now fail fast instead of booting
  into permanent 401 responses.
- **Ambient `TASKQ_METRICS_PORT` and OTel Prometheus pull variables are no longer
  forwarded to children.** When ambient `TASKQ_METRICS_PORT` is set and at least
  one worker omits `[[workers]].metrics_port`, the supervisor emits one
  `workgroup-metrics-port-ignored` warning and passes `--no-metrics-tcp` to those
  children. Inherited `OTEL_METRICS_EXPORTER=prometheus` and
  `OTEL_EXPORTER_PROMETHEUS_PORT` or `_HOST` are neutralized the same way, with
  one `workgroup-otel-prometheus-pull-ignored` warning naming the affected workers
  and stripped variables, while other exporters such as `otlp` and `console` are
  preserved. To scrape child metrics, assign distinct `metrics_port` values from 1
  to 65535 on each `[[workers]]` entry, which `taskq workgroup validate` checks
  against duplicates and supervisor `health_port` collisions, or migrate to OTLP
  push with `OTEL_EXPORTER_OTLP_ENDPOINT`.
- **`[[workers]].name` is restricted to safe single-segment ASCII names.** Each
  name must match `[A-Za-z0-9._-]+`, cannot be `.` or `..`, and must stay within
  the 43-byte Unix socket path budget so each child's health socket remains a safe
  single filename under `/tmp`. Configs with spaces, path separators, or non-ASCII
  characters now fail `taskq workgroup validate` and `taskq workgroup start`.
  Rename them: `name = "api v2"` becomes `name = "api-v2"` or `name = "api.v2"`.
- **Fatal supervision-loop crashes propagate and exit non-zero.** An unexpected
  exception in `liveness_monitor` or `health_loop` used to be logged and then exit
  0 after cleanup. The supervisor now drains children, closes the health-check
  Postgres pool and the owned TCP health listener in last-in-first-out order,
  omits `workgroup-shutdown-complete`, and propagates the `ExceptionGroup`, so
  orchestrators see a non-zero exit with a traceback and restart the container.
- **Health HTTP listeners require strict CRLF framing.** Both the standalone
  worker health listener and the supervisor listener require `\r\n` line endings
  and `\r\n\r\n` header termination, rejecting bare-LF terminators. Standard HTTP
  clients and platform probes are unaffected; custom raw-socket probes sending a
  bare `\n` must send `\r\n`.

### Embedded admin `app.state` keys are namespaced

The admin UI's router factories read everything they need from namespaced
`app.state` keys, such as `app.state.taskq_settings`, `app.state.taskq_pg_pool`,
and `app.state.taskq_schema`, so embedding the admin UI inside a host FastAPI app
never clobbers generic host state like `app.state.settings` or
`app.state.templates`. `create_router(...)` builds the bundle, and
`setup_admin_state(app, bundle)` writes those keys at lifespan time, before the
first request. The un-namespaced legacy keys still work as a fallback so
hand-assembled apps keep running.

If your lifespan sets `app.state.settings`, `app.state.pg_pool`,
`app.state.schema`, `app.state.templates`, `app.state.rate_limit_registry`,
`app.state.actor_fire_policies`, or `app.state.workflow_app` by hand, move those
values into the corresponding `create_router(...)` arguments and call
`setup_admin_state`:

```python no-exec - illustrative wiring; the pool, settings, and actors come from the host app
from taskq.web.admin import create_router, project_actor_fire_policy

admin_bundle = create_router(
    pg_pool,
    schema=settings.schema_name,
    redis_client=redis_client,
    base_path="/taskq",
    rate_limit_registry=rl_registry,  # was app.state.rate_limit_registry
    actor_fire_policies={
        name: project_actor_fire_policy(ref) for name, ref in actors.items()
    },  # was app.state.actor_fire_policies, projected from the host's actor refs
    workflow_app=wf_app,  # was app.state.workflow_app
    backend=tq.backend,
)
setup_admin_state(app, admin_bundle)
app.include_router(admin_bundle.router, prefix="/taskq")
```

From that call on, the admin routes read only the `taskq_*` names. A host that
still carries TaskQ-typed values on the legacy keys gets one structured startup
warning, `admin-state-legacy-keys-shadowed`, naming the shadowed keys. Writes to
the legacy keys after that point silently do nothing, which is what the warning
exists to say. A host's own objects on the same key names, such as its own
settings class or pool handle, never warn; only TaskQ-typed values do.

Host routes and middleware that read the admin's state should read the namespaced
keys, such as `request.app.state.taskq_pg_pool` and
`request.app.state.taskq_schema`. Reading the legacy keys keeps working only
while nothing has called `setup_admin_state`, and afterwards the `taskq_*` keys
are authoritative. `taskq ui serve` publishes its live pool reference as
`app.state.taskq_pg_pool` and replaces it in place on every credential rotation,
so reading that key per request keeps host-side health checks on the live pool
across rotations.

### `setup_admin_state()` no longer mutates `AdminBundle` fields

Compatibility change for embedded hosts that inspect `AdminBundle` attributes
after calling `setup_admin_state(app, bundle, ...)`.

`setup_admin_state` no longer writes readiness-time resources back onto the
bundle. On a deferred bundle built before its FastAPI lifespan, with no pool or
client at `create_router()` time, all five resource fields stay `None`, so a
module-level bundle can be mounted once and reused across repeated lifespans.

Read live per-lifespan resources from `app.state` instead:

| `AdminBundle` field (unchanged on deferred bundles) | Authoritative `app.state` key |
|---|---|
| `bundle.pg_pool` | `app.state.taskq_pg_pool` |
| `bundle.client` | `app.state.taskq_client` |
| `bundle.backend` | `app.state.taskq_backend` |
| `bundle.redis_client` | `app.state.taskq_redis_client` |
| `bundle.stream_pool` | `app.state.taskq_stream_pool` |

Pair `setup_admin_state()` with `teardown_admin_state(app)` during lifespan
shutdown. It deletes every `app.state.taskq_*` binding, invalidates the bundle's
per-app clock and Redis health caches, and restores `app.exception_handlers`
without closing host-owned pools or clients. See
[admin-ui.md](../admin-ui.md).

### Admin UI checkouts are bounded

Behavior change for embedded hosts that supply a concrete `PostgresBackend`, or a
`client=`, to `create_router()` or `setup_admin_state()`, and for admin workflow
action routes.

All admin UI routes now enforce `TASKQ_ADMIN_ACQUIRE_TIMEOUT`, 5.0 seconds by
default, rather than waiting indefinitely on a saturated pool. That covers
backend-mediated mutations, workflow actions, PostgreSQL read-adapter queries,
and shared SAML replay-store checkouts:

- **Backend-mediated mutations** (`POST /jobs/{id}/cancel`, `/jobs/{id}/retry`,
  `/schedules/{id}/run`, and the dead-letter redrive and discard routes) wrap
  concrete `PostgresBackend` instances in a narrow bounded view, so every checkout
  bounds to `TASKQ_ADMIN_ACQUIRE_TIMEOUT` and answers 503 with `Retry-After: 2`,
  logging `pool-acquire-timeout` with `role="admin-mutation"`, without mutating
  the caller's backend.
- **Workflow actions** (`POST /api/runs/{run_id}/resolve`, `/abandon`, `/deliver`,
  `/cancel`, `/nodes/{node_key}/retry`, and `/rerun`) pass the request's bounded
  pool directly into `HitlClient`, `cancel_workflow_run`, and
  `retry_workflow_node`, so every checkout bounds the same way with `role="admin"`.
- **Dead-letter reads** go through the shared bounded PostgreSQL read adapter over
  the admin `pg_pool` under the bundle's schema, with `role="admin-read"`, instead
  of the supplied backend's worker pool. Non-PostgreSQL backends such as
  `InMemoryBackend` pass through unchanged. If a post-commit list refresh hits
  pool saturation after a successful mutation, the response still renders the
  completed summary with a notice to re-check the list rather than a generic 503.
  If your admin `pg_pool` connects with a different role or endpoint than
  `backend`, confirm it targets the same database and schema with read access to
  the bundle schema.
- **Schema mismatch is refused at startup.** Passing a concrete `PostgresBackend`
  whose `backend.schema != schema` raises `ValueError` at `create_router()`
  construction or `setup_admin_state()` readiness, so reads and mutations cannot
  silently target different schemas. The comparison is on schema names, not
  database identity, and is not re-validated on a later mid-life
  `app.state.taskq_backend` swap.
- **The shared SAML replay store** honors `TASKQ_ADMIN_ACQUIRE_TIMEOUT` with
  `role="admin-saml"` and fails closed through the callback's error redirect when
  the pool is saturated.

### The admin session cookie is scoped to the admin mount path

Silent, but expect one session lifetime of cookie overlap on upgrade.

`taskq_session` carried no `path=`, so it defaulted to `/` and the browser
attached it to every request to the host application that mounts the admin UI,
including routes with no reason to see an admin session. Both SSO backends now set
`path` to their base path, and logout clears it on the same path; a delete on a
different path clears nothing, which would leave a live session behind.

A stale `path=/` cookie written by a previous version is not replaced by the new
one: the browser keeps both and sends both, and the broader one can shadow the
narrower until it expires. Operators upgrading should clear the `taskq_session`
cookie, or expect one session lifetime (`session_max_age_seconds`, 8 hours by
default) of overlap.

### Azure UAMI Postgres: a token-derived `user=` yields to the DSN's role

A behavior change for existing Entra ID deployments. No migration and no setting
change is required. A deployment whose DSN names one PostgreSQL role while the
identity's ARM resource name is another now authenticates as the DSN's role
instead of the derived one.

`EntraIdPgProvider`, and the Postgres half of `EntraIdProvider`, still derives a
PostgreSQL `user=` from the acquired token by default: the JWT's `xms_mirid` claim
names the managed identity's ARM resource, which for a user-assigned identity is
the resource name you gave it in Azure. What changed is which slot that name may
fill. A derived name is a fallback: it fills a DSN that names no user and yields
to one that does, in either place asyncpg reads it, the userinfo
(`postgresql://role@host/db`) or a `?user=` query parameter. An explicit
`username=` or `pg_username=` still replaces the DSN's role, and a Vault dynamic
pair still overrides it, so those deployments see no change.

Who is affected: a deployment whose DSN names a role and whose identity's resource
name differs, for example `postgresql://taskq_admin@server/...` with an identity
named `taskq-worker`. Before this change the worker authenticated as
`taskq-worker`; now it authenticates as `taskq_admin`. Either role can be correct;
the DSN is simply the one that wins.

What to check:

```python no-exec - fragment; credential is your own asyncpg-compatible Entra credential
from taskq.aad import EntraIdPgProvider

# 1. Keep the DSN's role (recommended, and now the default): make sure that role
#    carries the worker's grants. Nothing else to do.

# 2. Or authenticate as the managed identity's ARM resource name: name no user in
#    the DSN, so the derived name fills the empty slot.
#    dsn = "postgresql://taskq-pg.postgres.database.azure.com/taskq"

# 3. Or pin the principal explicitly, because an explicit username replaces the
#    DSN's role:
provider = EntraIdPgProvider(credential, username="taskq-worker")
```

The combined `EntraIdProvider` spells the same knobs `pg_username=` and
`derive_pg_username=`; its Redis half derives the ACL username from the JWT `oid`
claim unless `redis_username=` pins it. See
[managed-identities.md](../managed-identities.md) for the
full role precedence table and the token-to-username derivation. When a derived
name yields, the factory logs `pg-credential-dsn-username-preserved` at INFO with
the connection role label and the fallback principal that yielded
(`credential_username`), never the token, the DSN, or the winning Postgres role.

## Recent additions

The features below land with the next release. Until then this list is the record;
after release, the generated changelog takes over.

### Workflows

- **Admin workflow-run explorer** at `/admin/workflows/{run_id}`: the runs list
  and run page, a rows-only Mermaid graph with the collapsed map as one hexagon
  plus a done and total counter, a node detail panel with attempts, trace id,
  captured error, one upstream hop, and the attempt ledger, a holds and decisions
  panel with the waiting state, the declared payload schema, and a prefilled
  example, an audit trail where every operator action is a row, and an SSE
  revisioned-snapshot feed with seq-cursor and `Last-Event-ID` replay. The page
  sets `suppress_refresh`, is keyboard operable, and ships a server-rendered
  snapshot for no-JS clients. A vendored `mermaid.min.js` joins alpine, htmx, and
  lucide under `/static`, with no bundler, no React, and no CDN.
- **Typed admin actions**: `resolve` and `deliver` validate through the mounted
  `WorkflowApp`'s bound gates, so without definitions the routes answer 501.
- **`taskq flows`**: `list`, `status`, `holds`, `signal`, `resolve`, `cancel`,
  `retry`. Write verbs record audit rows with the `cli:<user>` principal; read
  verbs are read-only.
- **Doc-ingest example**: nine shapes in one runnable flow, covering a
  heterogeneous fork, a batch collect with partial failures, a typed human hold
  inside a budget-capped loop, the edge policies, union routing with
  `assert_never`, a typed terminal verdict, and a cron-slot run key.
- **Context contract**: the body context carries the flow name, the queue, the
  claim timestamp, the loop's `budget_remaining_ms`, and the consumed hold's
  epoch.
- **Loop gates**: `loop(gates=...)` declares a mid-loop hold's gate at wiring.
- **Failure propagation**: a parent's terminal failure resolves the joins counting
  it by the edge's declared `failure_policy`. `fail_closed`, the default, blocks
  the join, peer-cancels running siblings, and fails the flow; `collect` fans the
  failure in as a typed `FailureInfo` item and fires the join with the partial
  result. A skip fans in with zero ledger rows.
- **Fan-in bounds**: a declared maximum fan-in of 1000 per join, refused at
  validate with the child-driven alternative named, plus `JoinSpec(child_driven=True)`
  and the `maybe` edge policy.
- **Status and progress rollup**: the status derivation table, rows-only
  reconstruction, the `taskq.wf_progress_nodes_total{workflow,state}` gauge, the
  `TaskQWorkflowBlockedStuck` alert in both rule files, the runbook row, the
  insights queries, and the index-driven rollup.
- **Fixed**: a downstream node of a map-join consumer could dispatch before its
  parent existed, so the gather fired on an empty collect and the run
  terminalized `succeeded` with nothing done. Every non-item node now exists
  before the run is live, the fork adopts the pre-inserted join, and the drain's
  spawn waits on the join. Also fixed: the held-drive livelock and starvation, the
  coercion of list, union, and generic parameters, and the gather packer's flat
  output.

### Jobs, batches, and reads

- `JobsClient.cancel_where(filter, reason)`: set-based bulk cancel returning a
  `BulkCancelResult` with counts and affected ids. An empty filter is refused with
  `EmptyFilterError` unless `allow_empty_filter=True`.
- Batch failure policies through `AbortBatchAfter`, batch finalizers enqueued in
  the same transaction, `list_batches` with `BatchSummary`, and
  `enqueue_batch_streaming` for unbounded iterables.
- `wait_for_batch` gained `expect_at_least`, `on_empty`, and `exclude_job_id`, and
  the backend protocol gained ten batch methods.
- Operational reads: `queue_summary()`, `list_workers()`, and
  `dead_letter_summary()`, each a bounded, internally consistent snapshot with
  frozen DTOs exported from `taskq`. No migration or protocol-version bump of
  their own is required, so a third-party backend that predates them fails
  loudly with `AttributeError` on the first call rather than answering a
  fabricated empty snapshot. `list_workers()` raises `NotImplementedError` on the
  in-memory backend, and `dead_letter_summary()` answers `installed=False` on a
  schema that predates `01.00.48`.

### Managed identities and connections

- `WorkerConnections` carries per-role pre-constructed resources or zero-argument
  async factories for the worker's three Postgres pools, its notify and leader
  connections, and its Redis client. `worker_main(..., connections=...)` and
  `open_worker_deps(..., connections=...)` accept it.
- `taskq.auth` provides vendor-neutral `PgCredentialProvider` and
  `RedisCredentialProvider` protocols with reusable factory builders. The
  Postgres factories pass the credential as asyncpg `user=` and `password=`
  keyword arguments, so the token never appears in the DSN.
- Workgroup configs accept a per-worker `pg_credential_provider = "module:attr"`,
  forwarded to the child command line.
- Extras: `taskq-py[aad]` for Entra ID, `taskq-py[aws]` for RDS IAM, and
  `taskq-py[vault]` for Vault dynamic database credentials.
- Credential hot reload on SIGHUP, on `TASKQ_RELOAD_INTERVAL`, or through
  `WorkerDeps.request_reload()` and `reload_credentials(deps)`. Each factory call
  is bounded by `TASKQ_RELOAD_FACTORY_TIMEOUT`, the swap is atomic, and a SIGHUP
  arriving mid-reload triggers one follow-up reload.
- The notify listener rebuilds a dropped connection through the supplied factory,
  and caller-owned resources are never closed by TaskQ.

### Cron and admin

- Code-owned cron definition convergence through `definition_owner`, with
  `converge_schedule`, atomic schedule timing updates under a row lock, and the
  `owner=` parameter on schedule creation.
- Bounded bulk schedule lifecycle operations:
  `disable_schedules_for_actors(..., batch_size=200)`,
  `recover_auto_disabled_schedules(...)`, and `prune_orphan_schedules(...)`. The
  last is deliberately not a boot hook, because deleting at boot would race a
  rolling deploy.
- A schedule ownership model with a `disabled_by` column (`01.00.19_02` and the
  `01.00.19_05` backfill) that distinguishes auto-disable from operator disable,
  plus a startup pass and a leadership pass that recover only code-owned
  auto-disables.
- `name` and `identity_key` on `CronScheduleSpec`, and `JobSortField` with
  `JobFilter.order_by`.
- Admin security settings: `admin_actions_enabled` and `admin_ui_require_auth`,
  both fail-closed in non-dev environments.
  `TASKQ_ADMIN_UI_SECURE_COOKIES` defaults to `True` and sets the `Secure` flag on
  the CSRF cookie, which previously followed `request.url.scheme` and so was
  dropped behind a TLS-terminating edge. `TASKQ_ADMIN_UI_FRAME_ANCESTORS` defaults
  to `none`, so admin pages can no longer be iframed unless you set `self`.
- SSO for the admin UI: an OIDC backend with PKCE, JWKS validation, and
  signed-cookie sessions, a SAML backend with SP metadata and attribute
  extraction, a shared session and allowlist model, `token_auth()` for
  machine-to-machine bearer tokens, and `TASKQ_SSO_BACKEND=none/oidc/saml` for
  `taskq ui serve`. The `taskq-py[oidc]` extra no longer installs `httpx`.
