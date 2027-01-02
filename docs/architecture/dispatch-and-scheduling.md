# Dispatch and scheduling

A worker gets work in one of two ways: a notification wakes it, or its fallback
poll comes due. Either way the claim is a single SQL statement that selects
routable rows, applies per-actor and per-queue admission, and flips the chosen
rows to `running` under row locks. Scheduling the rest of the system, which means
promoting deferred jobs, firing cron, reclaiming dead leases, and sampling
metrics, belongs to one elected maintenance leader.

This page covers the claim statement, queue modes and tenant partitions, worker
wake-ups, leader election, cron, and rate limiting. For recovery and shutdown, see
[reliability and storage](reliability-and-storage.md).

## The dispatch statement

Source: `src/taskq/backend/_dispatch_sql.py`.

The dispatch statement is one atomic `UPDATE ... RETURNING *`. It takes row locks
and transitions `pending` to `running` for a batch of jobs. Two variants are
rendered from one template and selected per queue at dispatch time:

- `DISPATCH_STRICT_FIFO_SQL` orders by priority then time. This suits queues with
  no fairness requirement.
- `DISPATCH_ROUND_ROBIN_SQL` interleaves per fairness key through a lateral
  subquery, so a deep queue of one actor or tenant cannot starve the others.

A dispatch round runs in autocommit: there is no `BEGIN` or `COMMIT` around the
claim. The claim is one `UPDATE ... RETURNING` whose row locks end with the
statement, and the mode lookup is a read. An empty round holds no locks between
window expansions. A transaction would add two round trips per round and nothing
else, because asyncpg sends `BEGIN` and `COMMIT` as separate statements. A round
that hits the queue-state cache and claims is exactly one statement; an empty
round is the claim plus one claimable check.

Each queue has a `mode` column in `queues`: `strict_fifo`, the default, or
`round_robin`. A round resolves each polled queue's mode and pause flag in one
read. `_dispatch_batch` asks the per-worker `QueueStateCache`, which has a 30
second TTL, and only a miss runs the indexed `queues` read that refills it. A
cache hit adds no query.

The operator commands `taskq queues set-mode`, `set-max-concurrent`, `pause`, and
`resume` invalidate every live cache in the process that wrote them, and the
queue-control notification does the same in every listening process, so a mode or
pause flip reaches the fleet within the TTL even when a notification is lost.
`max_concurrent` is live too, but through its own path: the slot rows in
`reservation_slots` are the authority, and the queue-control channel wakes the
capacity refresh loop. Queues absent from the table default to `strict_fifo` and
unpaused.

Mode selection uses only claimable queues, so a paused round-robin row neither
switches a running strict-FIFO round to the round-robin variant nor disables its
claim cursor. The pause-aware round shapes:

| Cache state | Pool checkout | SQL |
|---|---|---|
| Warm, every polled queue paused | None | None, with a `dispatch-skipped-all-paused` debug line and no pool-acquire observation |
| Cold or stale, resolved queues all paused | One, for the resolve | The resolve only |
| Warm or cold, some queue claimable | One | The resolve on a miss, then the claim |

The statement also gates every admission on `queues.paused_at`, so the cache and
the claimable-only queue list are accelerators, and that gate is the authority for
any state the process has not observed yet.

### Ordering

| Mode | Ordering | Use case |
|---|---|---|
| `strict_fifo` | `priority DESC, scheduled_at, id` within an actor. Across actors sharing a queue, the round rotates: each eligible actor's rank-1 job admits before any actor's rank-2, so the limit cuts per-actor prefixes rather than a global priority order. | No fairness requirement, and priority should win |
| `round_robin` | `fairness_rank, priority DESC, scheduled_at` within an actor, with the same cross-actor rotation. | Multi-tenant or multi-cohort queues where one busy actor must not starve others |

Round-robin computes `fairness_rank` with:

```sql
ROW_NUMBER() OVER (PARTITION BY COALESCE(fairness_key, '__null__')
                   ORDER BY priority DESC, scheduled_at)
```

Jobs without a `fairness_key` collapse into a single `__null__` cohort, which
behaves like `strict_fifo` inside that cohort. Workflow rows are stamped with their
run's `flow_id` at birth, so each run becomes its own cohort. See
[jobs-clients.md](../guides/jobs-clients.md) for `fairness_key` usage.

### Tenant partitions

A `round_robin` queue can also carry `max_concurrent_per_key`. The worker
publishes per-queue partition policies from the same refresh that follows
`queues.max_concurrent`, and both vanilla dispatch and workflow execution prepend
a worker-constructed `QueuePartitionReservationRef`, keyed by `(admission_queue,
COALESCE(fairness_key, '__null__'))`, whose slot bucket is created on demand and
reconciled against the `queues` row under `FOR SHARE`.

During the claim, the `partition_headroom` step computes each active partition's
remaining budget from `reservation_slots_partition_held_idx`, and both candidate
branches fold it into their admission limit. An absent row leaves the headroom
NULL, which `LEAST` ignores, so a never-held partition takes its first claim
immediately.

## The claim pipeline

Both variants render from one shared template. The per-mode differences are the
row-routed key enumeration, the round-robin-only `partition_headroom` step and
its routing projection, the `fairness_rank` the two candidate branches produce,
and the `ORDER BY` prefixes in `ranked` and `eligible_candidates`.

The pipeline, in statement order:

```text
params               → $1 queues (pause-filtered: paused queues leave the array
                       before any fan-out), $2 limit_n, $3 worker_id, $4 lock_lease,
                       $5 oversample
wf_exec_capable      → this round's worker's workflow-execution capability
pa_keys / rr_keys    → recursive loose index scans enumerating the round's
                       row-routed (effective queue, actor) [strict_fifo] or
                       (actor, effective queue, fairness cohort) [round_robin] keys:
                       one bounded index seek per distinct key, never a backlog scan
pa_actors            → the DISTINCT actor set of that enumeration
rr_tail_keys         → the same geometry over the unpinned re-pended population
                       (pending rows with assignment_routed and no override),
                       keyed (actor, cohort)
capped_running       → one row per live actor; the running-count subplan executes
                       only for capped actors, so an uncapped fleet pays zero
                       running-row work per round
reservation_holdings → live worker-held reservation slots, resolved to their
                       holder actors
reservation_headroom → per-actor MIN of acquirable slots across that actor's held
                       STATIC reservation buckets
queue_cap_headroom   → per-(actor, queue) MIN of acquirable slots across held
                       QUEUE-CAP buckets
partition_headroom   → (round_robin only) per-partition remaining
                       max_concurrent_per_key budget across polled queues
per_actor_capacity   → row-routed per-actor residual: max_concurrent − in_flight
                       (or limit_n when uncapped), LEAST-ed with static reservation
                       headroom
repend_capacity      → the same residual for re-pended actors, additionally
                       LEAST-ed with the assignment queue's cap headroom
```

`candidates` then reads two disjoint populations, which is the routing contract.
A row with a durable `queue_override` routes to that override target regardless of
how it was placed or re-pended. With no override, a producer-placed row routes by
its own queue label, while a re-pended row routes by its actor's current
assignment in `actor_config.queue`, so a moved actor's pending work drains through
the target queue's consumers instead of stranding on a retired queue.

An explicit `enqueue(queue=X)` writes `queue = X` and `queue_override = X` by
default; `durable=False` keeps the legacy first-placement-only behavior and
leaves `queue_override` NULL. An omitted queue and rows written before
`01.00.61` leave it NULL as well. Re-pends never update `queue` or
`queue_override`, and retargeting updates only `queue_override`, so the placement
label stays as history while live dispatch reads the effective target. The same
effective routing expression drives pause, cap, partition, round-robin, wake,
and live read surfaces.

The two arms ride the `01.00.61` partial indexes:
`jobs_row_routed_actor_dispatch_idx`,
`jobs_row_routed_round_robin_probe_idx`, and
`jobs_row_routed_queue_actor_dispatch_idx` for the row-routed population, and
`jobs_assignment_routed_unpinned_probe_idx` for unpinned re-pended rows.
`jobs_queue_override_retarget_idx` serves override retargeting,
`jobs_queue_override_status_idx` serves the bounded retirement-status counts,
`jobs_unpinned_queue_backlog_idx` and `jobs_unpinned_queue_running_idx` serve
the non-override retirement probes, and
`jobs_unpinned_actor_queue_backlog_idx` serves the actor-move drain.
`jobs_queue_running_idx` gives the admin queue pages' running listings the same
queue-keyed seek `jobs_queue_active_idx` gives their pending and scheduled
listings. On strict-FIFO queues the claim cursor bounds the row-routed probes
at the worker's last claimed id; the cursor-rendered statements union a
disjoint below-cursor probe over `jobs_cursor_exempt_override_dispatch_idx`,
whose predicate covers exactly the two override shapes that re-enter pending
below a live cursor - pinned re-pends and retargeted rows - so they claim
immediately instead of stranding for a reset window, while the fresh
explicit-queue producer path keeps the cursor's MVCC dead-tuple protection.
The same version's post phase drops the four superseded pre-`01.00.61` dispatch
indexes. See the [migration notes](../guides/upgrading/migrations.md#durable-queue-overrides-and-retirement-fence-010061)
for rollout and revert DDL.

```text
candidates → row-routed branch: per_actor_capacity × the round's queues × a
             per-(actor, effective queue) LATERAL subquery (override rows plus
             producer-placed rows, keyed by COALESCE(queue_override, queue))
             UNION ALL
             assignment-routed branch: repend_capacity × rr_tail_keys cohorts
             (unpinned re-pended rows only), the same bound
```

`strict_fifo` sorts each candidate read by `priority DESC, scheduled_at, id` and leaves
`fairness_rank` NULL. `round_robin` computes it with the window function above.

Every candidate read carries two bounds in different units:

- The scan bound, `$2 * $5`, a foldable parameter expression the planner can price
  exactly. An unfoldable `residual * oversample` keeps the plan's estimated cost
  proportional to depth even though execution stops at the bound, which is what
  enables JIT.
- The admission window, `residual * oversample`, re-imposed by a rank-window cut
  over the bounded candidate output.

Row-routed probes first take the lesser of the residual and that `(actor,
queue)` pair's cap headroom. The re-pended residual already includes its
assignment queue's headroom. On round-robin queues carrying
`max_concurrent_per_key`, both branches also fold in `partition_headroom`. The rank
cut runs before `identity_dedup` so duplicate identities do not widen the window.

After `candidates`, both variants share the same downstream steps:

```text
identity_dedup      → DISTINCT ON (actor, identity_key) for identity-gated jobs
                      whose identity is not already running (a candidate-scoped
                      LIMIT 1 index probe on jobs_identity_status_idx per
                      candidate (or the partial jobs_identity_active_idx),
                      never a fleet-wide running-identity scan),
                      UNION ALL non-identity jobs
ranked              → ROW_NUMBER() OVER (PARTITION BY actor ORDER BY …) as pending_rank
                      MATERIALIZED: the optimization fence that finalizes ranks before the cut
capped_ranked       → the ranked rows of actors carrying a max_concurrent cap
top_ids             → capped actors only: the pre-lock window, LIMIT limit_n
locked              → capped: FOR UPDATE SKIP LOCKED over the top_ids window
sliding_locked      → uncapped: ORDER BY + LIMIT limit_n + FOR UPDATE SKIP LOCKED
                      at one query level, so the lock step slides past peers' locked
                      rows instead of stopping at them
claimed             → locked UNION ALL sliding_locked
eligible_candidates → ROW_NUMBER() OVER (PARTITION BY actor …) as actor_rank, plus
                      the capped_running in_flight value from the same snapshot
eligible            → cap: actor_rank <= max_concurrent - in_flight, ordered by
                      pending_rank, fairness_rank, priority DESC, actor_claimed_at,
                      scheduled_at
stamp_rows / stamp  → statement_timestamp() written to actor_config.last_claimed_at
                      for each admitted actor whose registry row the SKIP LOCKED
                      driver acquires; this is the cross-round rotation key
UPDATE jobs         → WHERE j.id = ANY(ARRAY(SELECT id FROM eligible))
                      AND j.status = 'pending'
                      SET status='running', started_at=clock_timestamp(),
                      attempt = LEAST(attempt + 1, 32767), claim_epoch = claim_epoch + 1, …
                      RETURNING … claimed_routing_queue
```

One more render hangs off the same template: `DISPATCH_STRICT_FIFO_CURSOR_SQL` adds
a `$6::uuid` id lower bound, the worker's per-queue claim cursor, to the strict-FIFO
row-routed and capacity probes. Unpinned re-pended rows stay exempt from that bound.
Row-routed claims advance the cursor for their effective routing queue; unpinned
re-pended claims do not advance any cursor. The standalone
`DISPATCH_CLAIMABLE_PROBE_SQL` and `DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL`
statements answer "does any routable row remain" for the window-expansion loop in
invariant 5; they are not renders of the claim template.

### Correctness invariants

1. `FOR UPDATE SKIP LOCKED` appears only in the two lock steps (`locked` for capped
   actors and `sliding_locked` for uncapped) and in the rotation stamp's registry
   driver. PostgreSQL forbids window functions and `FOR UPDATE` in the same
   `SELECT`, and the materialized `ranked` passthrough keeps the lock steps
   window-free.
2. The snapshot gate, `in_flight < max_concurrent` in `eligible_candidates`, is
   necessary but not sufficient. The `actor_rank <= max_concurrent - in_flight`
   cap in `eligible` re-checks admission after locking, so one producer never
   exceeds the cap even when the pre-lock window oversampled past it.
3. The final `WHERE j.status = 'pending'` guard prevents a re-dispatch when another
   producer transitioned the row between lock acquisition and the update.
4. `max_concurrent` is a best-effort per-round admission damper, not a hard
   fleet-wide cap. The in-flight count is read once per claim statement under that
   statement's snapshot and is never re-checked after the lock steps take their row
   locks. Two concurrent dispatchers can see the same count, each admit up to
   `max_concurrent - in_flight`, and `SKIP LOCKED` hands them disjoint rows, so
   both succeed. The over-dispatch bound is `(num_producers - 1) * max_concurrent`
   jobs beyond the cap per round, and those jobs genuinely run, because stale-lock
   reclaim does not undo an over-dispatch while its holders remain live. For a
   strict fleet-wide cap, use the leased-slot queue-level cap,
   `queues.max_concurrent`, where the free-slot read and the slot write are atomic
   in one statement.
5. Per-candidate oversampling absorbs filtering from caps, reservation headroom, and
   identity serialization. `residual` is the actor's remaining dispatch slots this
   attempt: capacity minus in-flight, LEAST-ed with static reservation headroom,
   then with the pair's queue-cap headroom on the row-routed branch, and with
   `partition_headroom` on partitioned round-robin queues. Oversampling reads a
   multiple of that per-candidate residual, not a multiple of the overall `limit_n`.
   If every candidate shares an already-running identity, the claimable check still
   answers true, so the round can spend its bounded expansions before deferring to
   the next tick.

   The window also bounds the `SKIP LOCKED` slide under concurrent dispatchers. A
   round whose whole window is locked by peers re-runs the claim with a
   geometrically doubled window, up to 8 times the initial one, gated by a bounded
   `LIMIT 1` claimable check so an idle round pays one claim plus one check, then
   defers to the next tick. The oversample factor defaults to 2 through
   `TASKQ_DISPATCH_OVERSAMPLE`.

## NOTIFY / Wake Mechanism

Source: `src/taskq/worker/notify.py` and `src/taskq/constants.py`.

### Channels

Six Postgres `LISTEN` channels are subscribed per worker, over one connection and
one registry:

| Channel | Format | Payload |
|---|---|---|
| `taskq_wake_{tag}` | `wake_channel(schema)` | The changed row's dispatch-routing queue. An empty payload wakes every subscriber. |
| `taskq_events_{tag}` | `events_channel(schema)` | JSON: `{"type": "cancel", "worker_id": "...", "job_id": "..."}` |
| `taskq_worker_{tag}_{worker_id}` | `worker_channel(schema, worker_id)` | The same JSON, with no worker-id filtering needed |
| `taskq_leader_wake_{tag}` | `leader_wake_channel(schema)` | JSON `{"type": "leader_resigned", "worker_id": "..."}`: the resigning leader's vacancy broadcast, so a waiting pod re-elects instead of sleeping to its heartbeat tick |
| `taskq_qctrl_{tag}` | `queue_control_channel(schema)` | The queue name, on every `queues` row insert, update, or delete. The callback flushes the process's queue-state caches and then wakes only the subscribers polling that queue. |
| `taskq_wf_emit_capacity_{tag}` | `wf_emit_capacity_channel(schema)` | The emit-capacity drain signal. Only the current fenced leader reacts to it. |

`reconnect_backfill=True` on an entry means the reconnect path hands that entry
one simulated wake, on its own channel and callback with an empty payload, after
every `LISTEN` succeeds, so state cached from notifications is re-read instead of
trusted across the gap.

`{tag}` is `schema_channel_tag(schema)`, the first 10 hex digits of
`sha224(schema)`, so `taskq` becomes `124a200651`. Channels are Postgres
identifiers bounded by 63 bytes: `LISTEN` silently truncates a longer name and
`pg_notify` rejects it, while a schema name may itself be 63 characters. A channel
that interpolated the schema stopped matching its listener past a schema length of
14 characters for the per-worker channel. The fixed-width tag makes every
channel's length independent of the schema, and `check_channels_fit` runs at
settings load so a template change cannot reintroduce the limit. The wake trigger
derives the same tag in SQL with `left(encode(sha224(...), 'hex'), 10)`. The
progress channels (`taskq:{tag}:progress:{job_id}`, `taskq:{tag}:tree:{root_job_id}`,
and `taskq:{tag}:progress`) and the cron commit-gate channel
(`taskq_cron_commit_{tag}`) use the same tag.

Channel name helpers validate the schema against the identifier pattern before
hashing. Each schema gets its own set of channels, which is what allows
multi-tenant deployments on one instance, and the per-worker channel allows
targeted delivery without a fleet-wide fan-out.

### Enqueue path

The wake comes from the `tr_notify_job_insert` row trigger:
`AFTER INSERT ON jobs ... WHEN (NEW.status = 'pending')`. It issues
`pg_notify(wake_channel(schema), effective_queue)` for every row a worker can
claim on arrival: `status = 'pending'`, `deps_pending = 0`, and not the workflow
run's `__flow__` root. The effective queue is the durable `queue_override` when
set, otherwise the current actor assignment for an assignment-routed unpinned
row, otherwise the placement label. The listener filters on that routing queue,
not merely `NEW.queue`.
An insert that lands unclaimable, such as a dependency-blocked row or a root,
issues no wake. A dependency-blocked row later becomes claimable through an
`UPDATE`, which this insert trigger never saw, and a root stays a state container.

The single and batch insert paths issue no notification of their own and decide
`status` server-side in the insert, so a future `scheduled_at` lands as
`scheduled`, and the `WHEN` clause is what keeps a future-dated enqueue from waking
the fleet. Postgres coalesces identical `(channel, payload)` notifications within
a batch insert transaction, so a batch costs one delivery per distinct queue. The
COPY path cannot decide status in its write: its rows land as `scheduled`, the
trigger stays silent, and the fixup update (`enqueue_batch_fast_fixup`) that flips
runnable rows to `pending` issues one `pg_notify` per distinct newly pending queue
via `SELECT DISTINCT queue`. A future-dated COPY batch therefore wakes nobody, and
a mixed batch wakes only the queues that received runnable work without calling
`pg_notify` once per row. A plain pool enqueue is exactly one statement,
`INSERT ... RETURNING *`, in autocommit.

An empty payload wakes every subscriber unfiltered. It comes from lock-expiry
reclaim (`reclaim_expired_locks`), admin retry (`retry_job`), an older producer or
trigger in a rolling deploy, a manual wake, or the reconnect backfill's simulated
wake. A non-empty payload is the row's routing queue. Lock-expiry reclaim and admin
retry re-pend rows by update, which the insert trigger does not observe, and
broadcast an empty payload because a re-pended row follows the shared effective
routing rule, just as dispatch does, rather than its retained original queue
label. The scheduled promotion sweep resolves the promoted rows' distinct
dispatch-routing queues (durable override first, then the actor's current
assignment for an unpinned re-pended row, then the placement label) and issues one
queue-named notification per distinct queue in a single `pg_notify` statement, so a
worker serving an untouched queue is not woken by a promotion elsewhere.

### Consumer path

`notify_listener_loop` holds a dedicated, non-pooled notify connection on the
direct DSN with TCP keepalives enabled, and subscribes to all six channels:

- **Wake channel:** the callback iterates the backend's wake subscribers and sets
  each matching event. The payload selects which subscribers wake; an empty
  payload wakes all of them.
- **Events channel:** the callback parses the JSON payload, checks the `"type"`
  discriminator, currently only `"cancel"`, and filters by `worker_id`.
- **Worker channel:** the same handling without the worker filter, because the
  channel is already targeted.
- **Leader-wake channel:** accepts only a peer's `leader_resigned` envelope and
  wakes the election loop.
- **Queue-control channel:** clears every live queue-state cache, then applies the
  wake channel's queue filter. The reconnect backfill repeats that flush with an
  empty payload, which also wakes everyone.
- **Workflow emit-capacity channel:** wakes the current fenced leader's
  emit-capacity subscribers. Durable intents remain the authority.

Consumer loops register through `backend.subscribe_wake()`, an async context
manager that adds a fresh `asyncio.Event` on enter and removes it on exit. The
loop awaits the event, then polls `dispatch_batch`. A subscriber's event fires only
when its served queue set includes the payload's queue, so a worker for an unserved
queue skips the claim round entirely, and a filtered wake costs one fallback poll
interval rather than work.

After a round that came back short, the producer waits a short jittered cooldown of
50 milliseconds before its next round, folding any wake or freed slot that lands
meanwhile into that round. A full round re-claims immediately, a wake that lands
mid-round always yields one follow-up round, and the fallback poll keeps its own
cadence. The cost is up to one cooldown of claim latency for a job that arrives
right after a short round.

A health-check loop runs beside the listener and issues `SELECT 1` at
`notify_health_check_interval`. On failure it reconnects with bounded exponential
backoff, doubling from the initial delay to a 30 second maximum. After reconnect it
re-registers the callback and fires once to drain any jobs that arrived while
disconnected. The reconnect uses `deps.notify_conn_factory` when set, so a
credential-provider deployment reconnects through the same source instead of a
stale DSN. The health-check loop is deliberately exempt from the stale-tick
watchdog detector, because its cadence tracks I/O rather than progress.

## Leader Election

Source: `src/taskq/worker/leader.py`.

Leadership is a lease on the `maintenance_leader` row. The holder writes an
`expires_at` of its own choosing, from `leader_lease` with a 40 second default, and
renews it every `heartbeat_interval` over a dedicated, non-pooled connection under
a term fenced by `(worker_id, elected_at)`. Any pod may take the row once that
instant has passed.

On each heartbeat tick, a pod that is not leading runs one statement that claims
the row if it is unclaimed or its holder has gone quiet, and returns nothing if a
live holder owns it. A pod that is leading renews instead, and a renewal that
returns nothing means a successor holds the row.

"Gone quiet" means both liveness signals the row can carry have stopped: the
holder's lease expired, and its `last_seen_at` has been silent for four heartbeat
intervals. Both are needed because during a roll the row can be written by two
protocols. A pod from a release that predates the lease names four columns in its
upsert and leaves whatever `expires_at` it found in place, so the expiry alone
would judge a pod that is pinging every tick to be dead. Requiring both costs
nothing against the failover bound, because the lease is never shorter than four
heartbeat intervals, so for a leasing pod the expiry is always the later horizon.

Split-brain is prevented by a local trust window rather than a per-statement fence.
The leader trusts its term only until `attempt_started + leader_lease - 1s` on its
own monotonic clock, and stands down before that, while peers may take over only
after the server's `expires_at`, which was written after that same instant plus the
full lease. Every leader-gated loop consults `deps.leading()` on each iteration
rather than the bare `is_leader` event, so a process resuming from a suspension
finds the gate already closed. Clock offset between machines is irrelevant, because
each side measures a duration from its own instant.

The election loop sets the event and the term together and clears them together,
and it clears them before any await that could release the courtesy lock, so a peer
can never elect while this process still reads `leading()` as true. The two are
exposed separately because `is_leader` is what the watchdog parks on and what the
gauge and health report publish, while the term narrows how long the role is
trusted between renewals. Clearing also sets `leader_demoted_event`, which carries
the role's end as an edge, so a loop already holding leader work can await its own
teardown. The capacity-drain, scheduled-wake, cron, prune, and archive-expiry loops park
on `is_leader` whenever they hold no role, so a follower runs neither those
timers nor that subscription and logs no missed-fire warnings. A leader waiting
between scheduled retention fires wakes immediately on demotion and parks. A
daily prune or archive-expiry fire missed inside the derived leader failover
window (resolved leader lease plus heartbeat interval plus twice the
dispatcher command timeout plus twice the larger of reload factory timeout
and Postgres connect timeout, plus the observed pre-promotion takeover-recovery
duration; 120 s at the defaults when no recovery ran) is caught up by the next
leader and logged at INFO as
`prune-fire-catchup` or
`archive-expiry-fire-catchup`. A retention drain cut by a shutdown signal,
either the graceful shutdown start (rolling deploys and self-isolation arm
it first, and the worker hands over leadership on it before the final
shutdown event) or the final worker-wide shutdown, leaves the day
unstamped, arms no retry, and logs `prune-drain-cut-shutdown` or
`archive-expiry-drain-cut-shutdown` at INFO; a drain cut by demotion
outside a shutdown leaves the day unstamped and logs
`prune-drain-cut-demotion` or `archive-expiry-drain-cut-demotion` at
WARNING.

The schema-qualified advisory lock, `taskq:maintenance_leader:<schema>`, is still
taken after winning. It keeps a pod from a release that knows only the lock from
leading beside a lease holder during a roll. It is never required and never waited
on: the row alone decides the election in every state, so a lock that outlives the
row behind it blocks nothing. Recovering from a holder that died without closing
its session depends only on the lease, and so needs no privilege beyond `UPDATE` on
the row.

A graceful stop hands over faster than the lapse, and before any of the work it
drains. The shutdown orchestrator fires the stop signal before its first phase
touches a row, a heartbeat-lost worker's `isolate_self` arms the same signal on
entry, and the election loop observes the worker-wide shutdown event directly,
since non-orchestrator exits fire it without the orchestrator. The loop then parks,
with no attempts and no renewals for the rest of the shutdown, and a leader hands
the row back at once through a fenced resign. A follower's next election cycle, or
the resign broadcast wake, elects while the stopping pod is still draining its
jobs. Failover from a holder that dies without a FIN is bounded by `leader_lease +
heartbeat_interval` plus one round trip.

A pod that keeps winning the row but cannot finish the assume, because the
dedicated monitor and cron connections refuse to open under connection pressure or
a credential-factory outage, is handed back on the same budget. Left alone it
would re-win every heartbeat, which refreshes the row's lease and ping, so peers'
lapse predicate never matches and nobody leads for as long as the failure lasts.
The election loop therefore anchors the first such failure's trust window and, once
it is spent, resigns the row through the fence, fenced on the current win's term so
a peer that already took over is never deleted. The anchor is cleared by a
successful assume or by an observed election loss, so a pod that re-wins while
still broken hands the row straight back. One failed open inside the window costs
nothing: the own-row path's cheap route back after a transient connection drop
or reconnect blip is what that window preserves (scheduled and SIGHUP
credential reloads on an active leader rotate connections in place without
stepping down).

Failover time at the defaults:

- A graceful stop resigns the row, so the gap is `heartbeat_interval` plus one
  round trip, about 11 seconds.
- A killed leader resigns nothing, so its `expires_at` stands until it lapses and
  the gap is `leader_lease + heartbeat_interval` plus one round trip, about 50
  seconds.
- A pod that wins the row but cannot assume it adds one failing cycle's connection
  attempts, each bounded by `reload_factory_timeout` at 30 seconds, for about 80
  seconds.

### What the leader does

`MaintenanceLeader` runs fifteen cooperative loops in a task group:

1. **Election:** claims and renews the leadership lease.
2. **Watchdog:** detects a lost Postgres connection on a dedicated monitor
   connection, faster than the renewal cadence would.
3. **Scheduled wake:** promotes `scheduled` to `pending` when `scheduled_at <=
   statement_timestamp()`, a stable bound that `jobs_scheduled_wake_idx` serves as
   an index condition, and notifies after promoting. One bounded batch per
   one-second tick, so a larger due backlog drains across ticks.
4. **Cron:** fires cron-scheduled actors at their declared cadence, at most
   `cron_tick_limit` schedules per one-second tick, under the schema-qualified
   transaction-scoped cron advisory lock.
5. **Sweeps**, every `sweep_interval` with a 30 second default, gated on
   `ctx.deps.leading()`: reclaim expired locks, sweep deadlines, and, when the
   backend supports them, sweep leaked reservation slots, expired results, stale
   workers, expired events, idle keyed rows, closed dead letters, and stale
   batches. The workflow recovery branches ride the same loop, gated on the backend
   implementing the workflow sweep surface rather than on the worker having
   compiled a workflow app: cancelled-claim recovery, the phantom ledger reaper,
   the hold-stamp reconcile, the loop-budget sweep, and the rootless reap. The
   keyed machinery has a second, deliberately not leader-gated half on this loop,
   so every worker evicts its own idle keyed reservations and drains its own
   pending reclaim set. Every event-writing sweep is a bounded batch writer: one
   call transitions at most `event_writer_batch_size` rows in one short transaction
   with a server-side `statement_timeout`, and a non-empty call drains up to
   `sweep_drain_batches` batches per tick.
6. **Emit-capacity drain:** wakes on the emit-capacity channel and drains durable
   pending intents. The channel is an accelerator; the bounded maintenance
   selection remains the authority.
7. **Prune**, daily at 03:00 UTC by default: moves terminal jobs to
   `jobs_archive` once their per-status retention has elapsed, in batches of 10,000
   rows per statement with an atomic move and delete inside each batch. After job
   pruning, it deletes completed batch rows past the same cutoff. Controlled by
   `TASKQ_PRUNE_*`.
8. **Archive expiry**, daily at 04:00 UTC by default: hard-deletes archived rows
   once `expire_at` has passed, cascading to `job_attempts_archive` on vanilla
   Postgres. On hypertables the foreign key is dropped, so the sweep drains
   each expired parent's attempts in bounded batches first and removes the
   parent only once its attempts are gone, then runs a bounded keyset
   orphan-attempt cleanup pass; TSL chunk retention additionally owns the
   aged end below its policy horizon. Controlled by `TASKQ_ARCHIVE_EXPIRY_*`.
9. **Queue-depth sampling:** every 15 seconds, for the gauges.
10. **Reservation sampling:** every 15 seconds, for the gauges.
11. **Backlog detection:** samples jobs by status and the oldest due age every
    `queue_depth_interval`. It is deliberately not leader-gated: a detector hosted
    behind the leadership gate emits nothing under the very failure it exists to
    expose.
12. **Stranded-jobs detector:** every 60 seconds, warns about pending or scheduled
    rows that cannot make progress. The `reason` label names one of four cases:
    `no_actor_config`, `unserved_queue`, `stamp_unresolved` (a workflow hold stamp
    pointing at a hold that is no longer held), and `workflow_root_missing` (a
    workflow node whose run lost its own root row).
13. **Queue-cap reconciliation:** reconciles stored `queues.max_concurrent` values
    against their slot buckets in bounded rotation batches, which catches direct
    SQL edits and queues no live worker consumes.
14. **Queue-partition gauge sampling:** samples live held partition load in bounded
    keyset batches and publishes the partition active, saturated, and held-slot
    gauges, clearing them on batch failure or leader demotion.
15. **Rate-limit bucket sampling:** samples bucket state for the gauges.

## Rate limiting architecture

Source: `src/taskq/ratelimit/`.

`RateLimitBackend = Literal["redis", "postgres", "memory"]`:

- `redis` uses token-bucket and sliding-window Lua scripts and requires the
  `redis` extra.
- `postgres` falls back to the `rate_limit_buckets` table for token buckets and
  `rate_limit_window_entries` for sliding windows.
- `memory` is in-process only and useful for tests.

Actors declare `rate_limits` as a list of names, keyed refs, or primitive
instances, and `reservations` the same way, on the `@actor` decorator. Plain
entries are name strings resolved against statically registered primitives, while
`KeyedRateLimitRef` and `KeyedReservationRef` entries create a per-key primitive
from the job payload on first acquisition. At startup, DI validation includes a
phase that checks every actor's static names against the registry and raises
`MissingProvider` for an unknown one.

The registry is an ownable, injectable dependency. `worker_main` and the worker
entry accept `rate_limit_registry=`, and resolution order is: the explicit
argument, then a `RateLimitRegistry` value provider at loop scope in the user DI
registry, then the module-level singleton. Actor-declared primitive instances are
collected into the resolved registry before validation. The admin app mirrors the
same default through `create_router(..., rate_limit_registry=)`. Keyed
idle-eviction sweeps run on every worker's own registry rather than on the leader,
because eviction is process-local bookkeeping.

Besides actor-declared reservations, the worker keeps one fleet-wide reservation
per queue alive while `queues.max_concurrent` is set, refreshing it on every
queue-control notification and on a bounded fallback poll, and prepends it to the
acquire list at dispatch time. For partitioned round-robin queues it publishes
partition policies and prepends the keyed partition reservation described above.
See [the queue-level concurrency
cap](../guides/rate-limiting.md) and [the partition
budget](../guides/rate-limiting.md).

Before the actor body runs, `consume_one_job` checks the rate-limit decision. The
validated payload model is passed to `acquire_for_actor`, and keyed refs validate
the payload against their declared type before `key_fn` sees the model. An allowed
decision proceeds. A denial with `retry_after` calls `mark_retry_after` and
returns the job to `scheduled` without consuming retry budget when
`consume_budget=False`.

Reservation slots are rows in `reservation_slots`, pre-allocated and held under a
lease for the job's duration, with `extend_reservation_leases` renewing them on
each heartbeat.
