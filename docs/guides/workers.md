# Worker

A TaskQ worker is a long-running asyncio process that claims jobs from Postgres,
runs their actor handlers, and keeps the fleet healthy through heartbeats, leader
election, and graceful shutdown. One process runs a single `asyncio.TaskGroup`:
a heartbeat loop, a NOTIFY listener, a maintenance-leader loop, a queue-cap
refresh loop, a producer, and `max_concurrency` consumer loops all observe one
shared `shutdown_event`.

## Prerequisites

- Python 3.12+
- TaskQ installed (`uv add taskq-py`); the core install includes `asyncpg`
- A Postgres database with the TaskQ schema applied (`taskq migrate up`)

See [Quick start](../getting-started/quick-start.md) for first setup and
[Architecture](../architecture.md) for the system view.

## Starting a worker

### From the CLI

```shell
taskq worker --actors myapp.actors:registry
```

`--actors` is required. Every other setting loads from environment variables or
`.env` files. See [CLI](cli.md) for the full option list.

### Programmatically via `worker_main()`

`worker_main` is the production entry point. It configures logging, starts an
`asyncio.Runner`, and wires the full task group:

```python no-exec - continues the user-local module the guide is building
from taskq.settings import WorkerSettings
from taskq.worker import worker_main
from myapp.actors import registry

settings = WorkerSettings.load()
exit_code = worker_main(settings, actor_registry=registry)
```

`actor_registry` must be a `Mapping[str, ActorRef]` (or an iterable of refs, see
[Actor registry](#actor-registry)). Passing `None` runs stub consumers only.
Always build settings with `load()` or `load_from_dict()`, never the constructor
directly, because `post_load()` must run. The return value is an `int` exit code,
0 on a clean shutdown.

In a multi-role fleet, also pass `actor_fire_policies` so whichever role wins
maintenance leadership can stamp the declaring actor's full policy on schema-wide
cron fires; see [Multi-role fleet fire policies](#multi-role-fleet-fire-policies).

A container entrypoint looks like this:

```python no-exec - continues the user-local module the guide is building
import sys
from taskq.settings import WorkerSettings
from taskq.worker import worker_main
from myapp.actors import registry

if __name__ == "__main__":
    # ignore_sigterm_on_exit=True: this process's next act is its own exit.
    code = worker_main(
        WorkerSettings.load(),
        actor_registry=registry,
        ignore_sigterm_on_exit=True,
    )
    sys.exit(code)
```

**The drain-verdict guard.** With `ignore_sigterm_on_exit=False` (the default),
`worker_main` never touches the host's SIGTERM disposition or signal mask, because
an ignored disposition is process-global and inherited by every later fork. The
trade: between the worker returning and the entrypoint's own exit, a redundant stop
signal from a supervisor that has not noticed the drain finished would be delivered
by the default disposition and kill the process with `-15`, replacing the drain's
exit code.

`ignore_sigterm_on_exit=True` closes that window for a dedicated worker process:
SIGTERM is blocked across the loop's teardown, set to `SIG_IGN` once the loop is
closed, then unblocked. Set it only from an entrypoint whose remaining work is
bounded teardown and exit. A caller that keeps running, or forks children
afterwards, must leave it `False`: an ignored disposition survives `exec`, so a
later child would ignore its own SIGTERM. The guard needs the main thread, because
`signal.signal` raises elsewhere. `worker_main_async` takes the same flag and
covers its handover back to the caller's loop. `SIGINT` is untouched; its
`KeyboardInterrupt` contract stays live.

### Embedded in your own loop (`worker_main_async`)

`worker_main_async` is the same worker with the loop supplied by the caller: it
awaits the full bootstrap and run on an already-running loop, so an application can
build loop-bound dependencies (asyncpg pools) and its actors first. It takes the
same parameters plus `ready_event`, and returns the same exit codes.

Pass `ready_event` to learn when startup finished: pools open, the `workers` row
registered, capacity, rate limits and reservations synced, crons converged, the
isolated pool warmed, listeners started, and every long-lived sibling spawned. The
event is raised synchronously at that boundary. It does not promise a heartbeat has
landed, so `/ready` may answer `503` for a beat; `/live` answers as soon as the
listener serves.

A startup failure never raises the event, so wait on the event and the worker task
together with `asyncio.wait(..., return_when=asyncio.FIRST_COMPLETED)`: the failure
then arrives as the task's own exception. The
[testing guide](testing.md#embedded-worker-readiness) carries the full pattern and
its teardown. `ready_event` is deliberately absent from `worker_main`, which owns
its loop and returns only once the worker stopped.

### Host-managed logging (`configure_logging=False`)

Both entry points default to `configure_logging=True`, calling
`taskq.obs.setup_logging()` with `settings.log_level`, `log_format`, and
`log_events_level`. A service that configures `structlog` and the stdlib root
handlers itself should pass `configure_logging=False`: TaskQ then leaves the host's
`structlog` chain, `logging.root.handlers`, and `logging.root.level` untouched,
while still applying `TASKQ_LOG_LEVEL` to `logging.getLogger("taskq")` and
`TASKQ_LOG_EVENTS_LEVEL` through `taskq.obs.set_events_level()`. Add
`taskq.obs.events_level_filter` to your processor list, or call
`install_events_level_filter()` once at bootstrap. See
[Observability](observability.md#structured-logging).

## Actor registry

The worker accepts actors as a `Mapping[str, ActorRef]` (keys are actor names) or
an `Iterable[ActorRef]` (names come from `ActorRef.name`).

```python
# myapp/actors.py
from pydantic import BaseModel
from taskq import actor, RetryPolicy


class SendEmailPayload(BaseModel):
    to: str
    subject: str
    body: str


@actor(queue="email", retry=RetryPolicy(kind="transient", max_attempts=5))
async def send_email(payload: SendEmailPayload) -> None: ...


# Iterable form: pass the ActorRef objects directly.
registry = [send_email]

# Mapping form: keyed by actor name.
registry_map: dict[str, object] = {"send_email": send_email}
```

Point `--actors` at either attribute:

```shell
taskq worker --actors myapp.actors:registry
taskq worker --actors myapp.actors:registry_map
```

The `module:attr` string must resolve to a `Mapping[str, ActorRef]` or an
`Iterable[ActorRef]` at import time. Anything else prints an error and exits 1.

**Generator registries are unsafe.** The resolved object must be a reusable
`Mapping` or a `list`/`tuple`, not a generator. The CLI iterates it twice while
type-checking: the first pass exhausts a generator, the second sees an empty
sequence, and the worker boots with an empty registry. Every dispatched job then
fails with `dispatch-actor-not-found`.

## Queue selection

A worker consumes one or more named queues. Precedence, highest first:

1. `--queues` on the command line (one flag per queue name)
2. `TASKQ_QUEUES` (comma-separated)
3. The default, `["default"]`

```shell
taskq worker --actors myapp.actors:registry --queues default --queues priority --queues email
```

```shell
TASKQ_QUEUES=default,priority taskq worker --actors myapp.actors:registry
```

The dispatch query filters each job's effective routing queue against the requested
set. A durable `queue_override` wins. Without one, a re-pended
(`assignment_routed`) row follows the actor's stored assignment, while other rows
use `jobs.queue`. An override row obeys its target queue's pause state,
concurrency cap, partition budget, and round-robin cohort, not the actor's home
queue settings. One process serves any subset of queues per polling round. Actors
choose their home queue with `@actor(queue="...")`; a worker that does not subscribe
to a job's effective queue never claims that job. Pass `--queues` once per name;
use `TASKQ_QUEUES` for comma-separated input. Queue names must be unique: a
repeated name in `TASKQ_QUEUES`, repeated `--queues` flags, or each workgroup
worker's effective `queues` array (its own or inherited from `[defaults]`) is
rejected at load, so list each queue once.

### Actors on unconsumed queues

An actor registered on a queue this worker does not consume is stranded from this
worker's view: `enqueue` keeps succeeding, but this worker never claims the row. If
no other worker consumes the queue, the jobs sit `pending` with no error. This is a
warning rather than a fatal error because split-queue topologies are legitimate.

The check reads the stored `actor_config.queue` when a row exists (the assignment
`taskq actor-config move-queue` rewrites, and the one cron fires follow), falling
back to the `@actor(queue=...)` literal only before the first seed. A worker whose
literal has not caught up with a fleet-wide move is the normal rolling-deploy
window and stays quiet. At bootstrap, every worker with an actor routed outside its
own subscription logs one warning:

```
actors-on-unconsumed-queues  actors={"mailer": "email", "nightly": "cron"}  queues=["cron", "email"]  worker_queues=["default"]
```

The bootstrap warning and `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` read stored
actor assignments; a durable override pinned to an unconsumed queue is reported
by stranded detection and `taskq doctor` instead.

Finding and fixing stranding:

- **At startup:** the warning names every affected actor, the queue that routes it,
  and this worker's subscription.
- **After the fact:** `taskq actor-config list` shows each actor's stored `queue`.
  Cross-check that some worker consumes each one. The admin UI's Jobs page
  (`taskq ui serve`) makes a growing per-queue backlog visible.
- **Fix:** add the queue to this worker (`TASKQ_QUEUES=default,cron`), or move the
  actor with `taskq actor-config move-queue` and align its declaration. See
  [Troubleshooting](troubleshooting.md), "Jobs stuck in `pending`".

### Worker consumes no queues

A second bootstrap warning covers the blunter mistake: `TASKQ_QUEUES` resolving to
an empty list (usually the variable set to an empty value). The dispatch query then
matches no queue, so the worker never claims a job anywhere:

```
worker-consumes-no-queues  worker_queues=[]
```

**Fix:** set `TASKQ_QUEUES` or pass `--queues`. Setting
[`TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error`](#actor-queue-coverage) refuses the boot
instead of warning.

### Queue dispatch modes

Each queue row has a `mode` column that controls dispatch ordering, read through a
30-second per-worker cache. Queues with no row default to `strict_fifo`.

| Mode | Behaviour |
|---|---|
| `strict_fifo` (default) | Priority-then-time order (`priority DESC, scheduled_at, id`). A deep queue of one actor can starve others that share its priority. |
| `round_robin` | Jobs interleave by `fairness_key` cohort. Inside a cohort the order is priority-then-time; across cohorts the dispatcher takes one job per cohort per round. |

Use `round_robin` for multi-tenant queues where one tenant's backlog must not block
its neighbours, and for any queue where strict FIFO would cause head-of-line
blocking across unrelated work.

```bash
taskq queues set-mode multi round_robin
```

The change lands within the 30-second cache TTL; no restart is needed.

!!! danger "`round_robin` alone does nothing: it needs `fairness_key` on the jobs"
    Cohorts are formed by `fairness_key`, and the dispatch query partitions on
    `COALESCE(fairness_key, '__null__')`. Jobs enqueued without a key all land in
    one `__null__` cohort, so round-robin over a single cohort is exactly
    priority-then-time order. A `round_robin` queue with no keys behaves like
    `strict_fifo`.

    The workflow engine is the one producer that stamps keys by itself: every
    claimable workflow row is born with its run's `flow_id` as the `fairness_key`,
    so runs interleave with each other and with keyed vanilla jobs.

    The worker warns for both silent mistakes: a claim on a `round_robin` queue
    whose row carries no key logs `queue-round-robin-unkeyed-claims`, and a key
    sent to a `strict_fifo` queue logs `queue-fairness-key-ignored-on-strict-fifo`.
    Each fires at most once per queue per window and never carries the key.

    The key is an enqueue-time argument, so fixing starvation means changing the
    producer:

    ```python no-exec - excerpt of a larger listing (does not stand alone)
    # Without fairness_key, set-mode round_robin is inert.
    await client.enqueue(process_doc, payload, fairness_key=payload.tenant_id)
    ```

    Confirm cohorts exist before trusting the mode:

    ```sql
    SELECT coalesce(j.fairness_key, '__null__') AS cohort, count(*)
    FROM {schema}.jobs j
    LEFT JOIN {schema}.actor_config ac ON ac.actor = j.actor
    WHERE COALESCE(j.queue_override,
                   CASE WHEN j.assignment_routed
                        THEN COALESCE(ac.queue, j.queue)
                        ELSE j.queue END) = 'multi'
      AND j.status = 'pending'
    GROUP BY 1 ORDER BY 2 DESC;
    ```

    A single `__null__` row is the signature of an inert `round_robin` queue.
    The query covers producer-placed rows, durable override rows, and unpinned
    re-pended rows whose actors moved.

**`dispatch_oversample`.** The dispatch query gathers `residual × oversample`
candidates per actor, where `residual` is the actor's remaining capacity. The
multiplier (default `2`, `TASKQ_DISPATCH_OVERSAMPLE`) absorbs identity-key
collisions and multi-producer contention. Set it to `1` when no `identity_key` is
used and one producer dispatches. The candidate window also bounds how far one round
slides past rows locked by concurrent dispatchers: a round that finds its whole
window locked expands it geometrically (up to 8×) while claimable rows remain. Size
`oversample` at or above the number of dispatchers that routinely poll the same
actor and queue.

**Per-tenant budgets.** A `round_robin` queue can also carry a per-partition
concurrency budget (`queues.max_concurrent_per_key`) that bounds one fairness key's
in-flight jobs fleet-wide. See
[Rate limiting](rate-limiting.md#per-partition-concurrency-budget).

## Concurrency model

Concurrency is limited independently at the process, queue, actor, and shared
resource layers. A job must satisfy every bound that applies to it, and the
process layer multiplies across replicas: `TASKQ_MAX_CONCURRENCY=8` across 5
replicas is up to 40 concurrent jobs before any fleet-wide cap applies. See
[Concurrency and fairness](concurrency-and-fairness.md) for the full decision
guide across all controls.

### Which one do I want?

The canonical
[decision table](concurrency-and-fairness.md#start-with-the-question) maps each
goal to one control. In short, a fleet-wide resource mutex is a
`ConcurrencyReservation` with `slots=1`; a fleet-wide queue cap is
`taskq queues set-max-concurrent`; a per-actor share is actor `max_concurrent`;
and per-process capacity is `TASKQ_MAX_CONCURRENCY`.

### Process-level bound

`max_concurrency` (default `8`, `TASKQ_MAX_CONCURRENCY`) bounds simultaneously
executing jobs, and also the rows this worker holds locked at once: the producer
sizes every claim by the slots genuinely free (queue capacity minus queued rows
minus running jobs). A worker whose consumers are all busy claims nothing further;
its next claim fires at the deregister that frees a slot, not on the next poll tick.
A claim can overshoot the free-slot count by at most the consumer count for one
scheduler step.

The trade: exact slot accounting gives up local prefetch's hiding of one dispatch
round trip. The win is that a busy worker never locks 2× `max_concurrency` rows,
which would double crash-reclaim exposure.

`worker_pool_size` is derived as `int(max_concurrency * 1.5)`, leaving headroom for
terminal writes that land just after a job finishes. This pool carries
`mark_succeeded`, `mark_failed_or_retry`, `mark_cancelled`, and `mark_abandoned`, and
may route through PgBouncer in transaction mode; see
[PgBouncer compatibility](#pgbouncer-compatibility).

With a LOOP-scope `asyncpg.Connection` and `max_concurrency > 1`, the setting also
sizes the per-slot transaction pool (`max_concurrency + 1` direct connections,
warmed at boot). Every per-job transaction runs on it: the actor's own writes (it
receives its slot connection by injection), the terminal write, and transactional
sub-enqueues. It is worker-internal, always on the direct DSN, and a worker that
cannot open it fails to boot. Its authentication follows the worker's three Postgres
pool roles; see
[Managed identities](managed-identities.md#worker-wiring-with-workerconnections).

#### Session state on slot connections

At `max_concurrency = 1` the actor runs on the registered connection itself, so its
session state applies by construction. Above that the actor runs on a slot
connection. Before building the pool, the worker reads the registered connection's
live `search_path` and `role` and opens every slot connection with those values as
startup settings. Unqualified table references and RLS-driving roles therefore
resolve identically at every concurrency, whether the application set them with a
connect keyword, an `init` hook, or a plain `SET`. The worker logs
`slot_pool_inherits_registered_session`; if a value cannot be read it logs
`slot-pool-registered-session-unreadable` at WARN rather than falling back silently.
This also makes the state survive a SIGHUP credential rotation, which rebuilds the
pool from the same factory.

**Type codecs and init hooks carry only through a hook-declaring registration.** A
codec registered on a live connection with `set_type_codec` lives inside the
driver's per-connection state, with no read-back path:

- **Factory that declares its init hook:** carried. Register the connection with
  `register_factory(asyncpg.Connection, Scope.LOOP, ...)`, where the factory is
  wrapped in `taskq.connections.with_connection_init(factory, init)` or built by
  `taskq.auth.make_dedicated_conn_factory(..., setup=...)`. The worker installs the
  declared hook as the slot pool's `init`.
- **Raw, already-built connection:** not carried, and warned.
  `register_value(asyncpg.Connection, Scope.LOOP, conn)` hands over a finished
  connection whose codecs are sealed inside the driver; the worker logs
  `slot_pool_registered_setup_not_inherited` at WARN. Queries that rely on such a
  codec return the driver's default representation (for example raw strings for
  `json`).

`dispatcher_pool_size` (default `4`) and `heartbeat_pool_size` (default `4`) are
independent pools and always use the direct DSN.

The worker spawns exactly `max_concurrency` consumer coroutines. They are
cooperatively concurrent (asyncio, not threads); CPU-bound work belongs in an
executor via `asyncio.get_running_loop().run_in_executor`. For fleet sizing against
`max_connections`, see [Ops: sizing](ops.md#sizing-workers-and-postgres-connections).

### Per-queue capacity budgets

When one process serves several queues (`TASKQ_QUEUES=critical,default,bulk`), a
deep backlog on one queue can consume every local slot. Two optional mappings divide
`max_concurrency` ($C$) into a reserved tranche ($R = \sum r_q$) and a shared
elastic pool ($E = C - R$):

- `TASKQ_QUEUE_CONCURRENCY_RESERVED` (`dict[str, int]`, JSON object): non-borrowable
  per-queue reservations. Idle reserved slots are never lent to other queues.
- `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` (`dict[str, int]`, JSON object): integer
  deficit-round-robin weights that divide $E$ across subscribed queues. Omitted
  queues default to weight `1`.

Both default to `{}`. With both empty, budgeted dispatch is off and the worker uses
the standard multi-queue path with no overhead.

**Validation** runs at `WorkerSettings` load, `taskq worker` startup, and
`taskq workgroup validate`: every key must be a subscribed queue name, duplicate
JSON keys are rejected, every count and weight must be a non-boolean integer `>= 1`,
`sum(reserved.values()) <= max_concurrency`, and when `E == 0` every subscribed
queue must carry a reservation (explicit weights are then rejected as inert).

**Dispatch semantics.** Each producer round checks out at most one dispatcher
connection and runs bounded per-queue claims on it. Pass 1 grants each queue its
remaining reserved slots plus its DRR share of the elastic pool; slots returned short
are redistributed in at most one bounded pass 2. If pass 2 also returns short while
free capacity remains, the producer schedules follow-up rounds, tracking queues
already found empty, then parks on the normal wake or poll wait. Local occupancy is
tracked by each job's claim-time routing queue (`claimed_routing_queue or queue`), so
a re-pended job whose actor moved is charged to the queue that dispatched it. When a
capacity policy is configured the worker logs `worker-queue-capacity-configured` at
boot with the resolved `C`, `R`, and `E`, and warns with
`worker-queue-reserved-exceeds-fleet-cap` when a queue reserves more local slots than
its stored fleet cap.

## Internal components

**Producer.** Claims `pending` rows through the dispatch query, one
`dispatcher_pool` connection per tick, and pushes them onto `local_queue` (sized to
`max_concurrency`, so a full queue throttles the producer).

**Consumers.** `max_concurrency` coroutines pop a row, resolve the actor's DI scope,
validate the payload, register the job with `ActiveJobRegistry`, invoke the actor,
write the terminal state, and deregister. Terminal writes are shielded against
cancellation.

**Heartbeat and NOTIFY.** The heartbeat renews the worker row and its leases (see
[Heartbeat and liveness](#heartbeat-and-liveness)). The NOTIFY listener holds a
dedicated direct connection on `wake_channel(schema)` (see
[NOTIFY / Wake Mechanism](../architecture/dispatch-and-scheduling.md#notify-wake-mechanism)):
a queue-named payload (from an insert, a scheduled promotion, or a COPY batch
fixup) wakes only subscribers serving that routing queue, while an empty payload
(from lock-expiry reclaim or admin retry, where an unpinned re-pended row follows
the actor's current queue assignment and an override row keeps its durable target,
or from an older producer or trigger in a rolling deploy, a manual wake, or the
reconnect backfill) wakes every subscriber.

External code can wake sleeping workers without going through the enqueue path. The
channel name embeds a hash of the schema, so it fits Postgres's 63-byte identifier
limit:

```sql
SELECT pg_notify('taskq_wake_' || left(encode(sha224('taskq'::bytea), 'hex'), 10), '');
-- for the default schema this is the channel taskq_wake_124a200651
```

In Python, `taskq.constants.wake_channel(schema)` returns the same name.

**Maintenance leader.** One worker per schema holds a row lease in
`{schema}.maintenance_leader` and runs fifteen cooperative loops in one task group:
election, watchdog, scheduled wake, cron, sweep, workflow emit-capacity drain,
prune, archive expiry, queue depth, backlog detection, reservation slots, queue
partition gauges, stranded jobs, queue caps, and rate-limit buckets. Non-leaders
retry election each `heartbeat_interval`. See
[Maintenance sweeps](maintenance-sweeps.md) and [Leader election](#leader-election).

**Cancel controller.** Runs inside the heartbeat transaction on ticks that owe job
statements: cooperative observation (set `cancel_event`), forced escalation (write
`cancel_phase=2`, then `task.cancel()`), and abandonment queuing. Phase-3 terminal
writes run in `run_post_tx` after the transaction releases its row locks.

**Health server and watchdog.** The health server answers `/live`, `/ready`, and
`/metrics` (see [Health server](#health-server)). The watchdog's four detectors
(`TASKQ_WATCHDOG_ENABLED=true`, the default) catch hangs that heartbeat and `/live`
cannot see:

1. **Shutdown deadline.** A `ShutdownWatchdog` task outside the worker task group
   parks on `shutdown_event`, counts down `termination_grace_period` from the first
   shutdown signal, and trips at the deadline.
2. **Stale loop ticks.** Interval-driven siblings call `liveness.tick(name,
   period=...)`; a loop is stale when its tick age exceeds
   `max(period × watchdog_tick_grace_factor, watchdog_stale_floor)`. Gated loops
   call `liveness.forget(name)` when their gate closes.
3. **Sibling contract.** A long-lived sibling that returns cleanly while no shutdown
   is in progress sets `shutdown_event` and raises `RuntimeError`; one that raises
   also sets `shutdown_event` and increments `taskq.worker.sibling_crashes_total`.
4. **Event-loop lag.** A daemon thread measures scheduling lag and trips when no
   beat lands within `watchdog_loop_lag_budget`, dumping `faulthandler` frames first.

A trip emits `worker-watchdog-trip` at CRITICAL, dumps every live asyncio task (name,
coroutine, await-site frames; never locals or payloads), flushes, and calls
`os._exit(2)` with no further awaits. In-flight jobs are reclaimed by the leader
sweep on lease expiry, and the non-zero exit makes the supervisor restart the worker.
Send `SIGUSR2` to dump the same stacks on demand (not on Windows); `GET /tasks`
serves them as JSON when `TASKQ_HEALTH_TASKS_ENABLED=true`; `/ready` reports
`loop_tick_ages` and `shutdown_elapsed_seconds`, and a stale loop flips readiness to
`503` with a `stale_loops` reason. See
[Observability](configuration.md#watchdog).

**Shutdown orchestrator and DI scopes.** SIGTERM/SIGINT drive the four shutdown
phases described below. `ProcessScope`, `ThreadScope`, and `LoopScope` are
bootstrapped after `open_worker_deps`; `build_actor_scope` opens a per-invocation
TRANSIENT scope whose teardown runs after each job regardless of outcome.

## Dispatch sequence

Each consumer iteration:

1. **Dequeue** from `local_queue`, racing `shutdown_event` and
   `producer_stop_event`. A row taken on a shutdown-only race still dispatches
   in this iteration; when `producer_stop_event` is set (draining), the row is
   not dispatched and the drain hand-back re-pends it to the fleet.
2. **Actor lookup.** A missing actor logs `dispatch-actor-not-found` and releases
   the claim (`outcome="released"`, `released_reason="actor-not-found"`) with a 10 s
   snooze, so the row returns to `scheduled` without consuming an attempt or
   incrementing `snooze_count`, while the stranded-jobs detector surfaces the
   misconfiguration.
3. **Payload validation** against `actor_ref.payload_type`. A
   `PayloadValidationError` is non-retryable and fails the job immediately.
4. **DI resolution** of every `Annotated[T, Scope.X]` parameter the handler declares.
5. **Context construction:** a `JobContext[P]` with the validated payload, a fresh
   `cancel_event`, the worker ID, the attempt number, and a consumer span linked to
   the producer span.
6. **Rate-limit and reservation acquire** when the actor declares them and a
   registry is registered at LOOP scope. A denial snoozes the job and the actor is
   not invoked. A reservation concurrency refusal is first re-probed locally with
   an initial acquire plus ten re-attempts at a 0.1 s cadence (independent of
   `max_concurrency`, woken immediately by a local bucket release); once that
   window exhausts, the job reschedules on a shared short growing jittered ladder
   (`1s → 2s → 4s → 8s → 15s → 30s`, ±20%) keyed on
   `rate_limit_blocked_count` and capped by the denial's lease hint, so a short
   wait is not parked for a full lease. The ladder applies uniformly to every
   unexpired held-slot refusal, including a slot whose holder died before lease
   expiry; dead-worker slot reclaim and lease expiry are unchanged. Rate-limit
   denials and `key_capacity` guardrails keep the raw `retry_after` hint spread
   by the actor's retry jitter.
7. **Actor invocation** with `(payload, ctx, **di_kwargs)`. With a LOOP-scope
   `asyncpg.Connection`, the invocation and `mark_succeeded_with_conn` share one
   transaction, so the status update and any sub-enqueues commit together.
8. **Result or exception handling.** See [Retries](retries.md) and
   [Cancellation](cancellation.md).
9. **TRANSIENT teardown**, unconditionally.
10. **Rate-limit release** in the `finally` block, inside a shared 5-second envelope
    that gives every handle one attempt and logs each failure.

## Heartbeat and liveness

Every `heartbeat_interval` (default `10.0` s, `TASKQ_HEARTBEAT_INTERVAL`) the loop:

1. Checks out a `heartbeat_pool` connection with `timeout=interval`.
2. Opens a transaction and updates `workers.last_seen_at`, extends
   `jobs.lock_expires_at` by `lock_lease` (threshold-gated, so a healthy beat does
   not rewrite every running row), and extends `reservation_slots.lease_expires_at`.
   If the `workers` update matches zero rows the row was reaped while this process
   was alive; the tick restores it idempotently in the same transaction and logs
   `worker-registration-restored`. `maintenance_leader` is not written here: the
   election loop renews it, fenced on its held term.
3. On ticks that owe job statements, runs the cancel controller's `run_in_tx`.
4. After commit, publishes the tick's disowns and calls `run_post_tx`.

The `workers` liveness update runs on every beat; the job statements do not. A
worker holding nothing in memory and with no claim-side activity outstanding runs
only the liveness write. `WorkerDeps.job_dml_window` keeps a beat full when the
in-memory maps cannot say so: the producer holds it open while a dispatch is in
flight, and the cancel controller arms it while it still owns cancellations. It
closes on the beat that runs the statements a full `lock_lease` past the activity.

`lock_lease` (default `60.0` s, `TASKQ_LOCK_LEASE`) is how long a job's lock stays
valid without a heartbeat. Startup validates the cascade invariant:

```
lock_lease >= max(heartbeat_interval, heartbeat_command_timeout)
              + (max_heartbeat_failures + 1) * (heartbeat_interval + heartbeat_command_timeout)
```

Everything that must fit inside the lease, with the boot check that enforces it:

| Invariant | Formula | Default arithmetic | What breaks if violated |
|---|---|---|---|
| Failed-beat cascade | `lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) × (heartbeat_interval + heartbeat_command_timeout)` | 58 s vs 60 s | The reclaim sweep takes a live worker's locks during transient delays, so running jobs dispatch twice |
| Cancellation and cleanup graces | `cancellation_grace_period + cleanup_grace_period < lock_lease` | 30 + 10 = 40 s vs 60 s | A cancelling job's unwind outlives the lease, and the sweep re-dispatches it |
| Watchdog lag budget | `watchdog_loop_lag_budget + heartbeat_interval < lock_lease` | 30 + 10 = 40 s vs 60 s | A stalled loop's leases outlive its own death detection |

Two further lease relationships surface as startup warnings rather than refusals;
see [Graceful shutdown](#graceful-shutdown).

A tick counts as failed when the pool acquire times out, a connection error occurs,
`run_in_tx` raises `OSError`, or the tick raises any other unexpected error.
Transient and unexpected failures share one counter, one gauge, and one threshold,
because a persistent non-transient fault fails every tick exactly as a dead Postgres
does. Only a fully successful tick resets the count. When `heartbeat_failures >
max_heartbeat_failures` (default `3`), `isolate_self` runs:

1. Stops the producer and arms the leader runtime's stop signal, so the election
   loop parks and a held lease is resigned rather than carried through the unwind.
2. Opens a fresh direct connection, bypassing `heartbeat_pool`.
3. Reads every `running` job owned by this worker.
4. Transitions retryable jobs to `pending` (on the row's deterministic reclaim
   backoff, about 5 s at defaults) and non-retryable jobs to `crashed`, writing an
   attempt record with `error_class=HeartbeatLost`.
5. Sets `shutdown_event` so the process exits.

The isolate path writes the same reclaim event the leader sweep writes
(`reason='lock_expired'`, `cause='isolate_self'`), so heartbeat-loss reclaims reach
`TaskQ.watch_reclaims()` exactly like sweep reclaims.

One residual: locally running sync actors are cancelled and joined with a bound, but
a sync actor's thread cannot be interrupted. One that outlives the join keeps its
row out of the re-pend, and the row's release falls back to lease expiry. See
[Actors: sync actors and shutdown](actors.md#sync-actors-and-shutdown).

## Leader election

Every worker competes for the row lease in `{schema}.maintenance_leader` on a
dedicated direct connection (`leader_conn`). The holder writes `expires_at` from
`TASKQ_LEADER_LEASE` and renews it every `heartbeat_interval`. A peer can claim the
row once that instant has passed and the holder has been quiet for four heartbeat
intervals, so failover does not depend on the server reaping a dead connection.

After winning, the worker takes
`pg_try_advisory_lock(hashtextextended($1, 0))` for
`taskq:maintenance_leader:<schema>` as roll protection for older releases. A refused
advisory lock neither costs nor gates leadership; the row lease stays authoritative.

The elected leader:

- claims and renews the `maintenance_leader` row;
- runs the sweep loop every `TASKQ_SWEEP_INTERVAL` (default 30 s):
  `reclaim_expired_locks`, `deadline_sweep`, and, where supported,
  `sweep_leaked_reservation_slots`, `sweep_expired_results`,
  `cleanup_stale_workers`, and `complete_stale_batches`. Each event-writing sweep
  commits one bounded batch per call (`TASKQ_EVENT_WRITER_BATCH_SIZE` rows) and
  drains up to `TASKQ_SWEEP_DRAIN_BATCHES` per tick;
- promotes due `scheduled` jobs to `pending` every 1 s (`scheduled_at <=
  statement_timestamp()`) and issues a `pg_notify` wake;
- runs the cron loop every 1 s on a dedicated connection under the
  `taskq:cron:<schema>` advisory lock, at most `TASKQ_CRON_TICK_LIMIT` schedules per
  tick;
- runs the prune loop daily at `TASKQ_PRUNE_SCHEDULE_UTC` (default `03:00` UTC),
  moving terminal jobs to `jobs_archive` and pruning old batch rows;
- runs the archive-expiry loop daily at `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC` (default
  `04:00` UTC), hard-deleting expired archive rows;
- runs the stranded-jobs detector every 60 s, warning (never deleting or
  reassigning) on four reasons: jobs for an actor with no `actor_config` row, jobs
  whose effective routing queue no live worker serves, `stamp_unresolved` rows
  carrying a dead `metadata.hold` stamp, and `workflow_root_missing` nodes whose
  run lost its `__flow__` root;
- samples queue depth and reservation slots every 15 s for OTel gauges. The backlog
  detector is deliberately not leader-gated, so every worker samples it.

A watchdog checks `leader_monitor_conn` every 5 s; on failure it clears `is_leader`
and closes the leader-owned connections, releasing the advisory lock. Another worker
claims the row once it lapses. A graceful shutdown resigns the row at shutdown start
instead. Non-leaders retry election every `heartbeat_interval`.

Non-leaders park the prune and archive-expiry loops until elected, holding no
timers, performing no database checkouts, and logging no missed-fire warnings.
A leader sleeping between fires wakes immediately on demotion and parks. A daily
fire missed inside the leader failover window is caught up on promotion and
logged at INFO as `prune-fire-catchup` or `archive-expiry-fire-catchup`; a fire
missed past that window waits for the next scheduled fire once no retry debt
remains. A failed or demotion-cut attempt arms the intra-day backoff ladder
(60 s doubling, capped at 30 minutes), a follower stay shorter than the longer
of the failover window and that cap preserves the debt, and the same pod
regaining leadership finishes the unfinished day at its backoff wake. A drain
cut by a shutdown signal, either the graceful shutdown start (rolling
deploys and self-isolation arm it first, and the worker hands over
leadership on it before the final shutdown event) or the final worker-wide
shutdown, leaves the day unstamped, arms no retry, and logs
`prune-drain-cut-shutdown` or `archive-expiry-drain-cut-shutdown` at INFO; a
drain cut by demotion outside a shutdown leaves the day unstamped and logs
`prune-drain-cut-demotion` or `archive-expiry-drain-cut-demotion` at WARNING.

### Dedicated-leader and least-privilege deployments

- **`TASKQ_LEADER_ENABLED=false`** (default `true`) opts a worker out of election.
  `open_worker_deps` does not open `leader_conn`, the worker does not subscribe to
  the leadership wake channel, and `MaintenanceLeader.run()` logs
  `leader-election-disabled` and starts only the worker-local `leader.sweep` (keyed
  rate-limit and reservation eviction plus reclaim drains) and
  `leader.backlog_detection` loops. Keep at least one worker per schema with the flag
  on, so expired-lock reclaim, scheduled promotion, cron, and retention run.
- **`TASKQ_WORKFLOWS_ENABLED=false`** (default `true`) disables workflow maintenance
  on the leader and marks the replica ineligible to execute workflow bodies
  (bootstrap stamps `workers.metadata.workflow_execution=False` and logs
  `worker-workflows-disabled`). The leader logs `workflows-disabled`, skips
  `wf_emit_capacity`, the workflow sweep paths, workflow progress sampling, and the
  run-hold reads, and uses the core result-TTL query. Use it for actor-only
  deployments whose Postgres role excludes the `wf_*` tables. Because every migrated
  schema still has those relations, the expiry sweep warns once per process
  (`expiry-workflow-hold-disabled`) and the prune once per invocation
  (`prune-workflow-holds-disabled`). With the flag on, missing `wf_*` privileges
  propagate through `UnexpectedLoopErrorGuard` and fail loudly.

## Graceful shutdown

SIGTERM or SIGINT triggers `orchestrate_shutdown`. A second signal fast-advances
cancelling to forcing. A third calls `sys.exit(1)` while the loop runs; Kubernetes
SIGKILL is the hard backstop.

| Phase | `shutdown_phase` | Action |
|---|---|---|
| `draining` | 1 | Sets `producer_stop_event` and re-pends locked-but-unstarted rows with `drain_local_queue_to_pending` (the claim's attempt increment is refunded) |
| `cancelling` | 2 | Sets `cancel_event` on in-flight jobs, stamps their cancel origin as the shutdown, and waits up to `cancellation_grace_period` |
| `forcing` | 3 | Delivers the first and only cancellation to remaining jobs (`deliver_first_cancel`) and writes `cancel_phase=2` per job, which lands only on rows already carrying an operator request |
| `releasing` | 4 | Releases still-running jobs to the fleet with `mark_interrupted`: the spent attempt stands, one `interrupted` event, the row held unclaimable through the remaining grace budget plus the watchdog's exit tail (or `lock_lease` when the watchdog is disabled) |

**Draining** re-pends rows where `status='running' AND locked_by_worker` is this
worker, excluding jobs with a live consumer. The claim stamps `started_at`, so the
SQL predicate cannot tell "claimed but unstarted" from "executing"; only this
process's active-jobs registry can, and that is what the exclusion reads.

**Releasing** covers rows whose actors never unwound, written externally (not from
the job's own task) with `mark_interrupted`. A job under an operator cancel is the
exception: the release's `cancel_phase = 0` fence declines it and the operator's
verdict is written instead, through the workflow engine for a workflow claim and the
fenced `mark_cancelled` for a vanilla row. Releasing never writes `abandoned`.

**The release waits for the actor to exit.** An async actor has provably unwound by
the time `CancelledError` reaches the consumer, so the row is released `pending` and
claimable immediately. A sync `def` actor has not: `task.cancel()` cancels the await
on the executor thread, never the thread. The consumer parks on the tracked handles,
bounded by the remaining termination budget minus the release write's retry budget,
and capped by `lock_lease - heartbeat_interval - write budget`. An actor that
outlives the window is still released, never stranded.

The shutdown watchdog stays armed until every tracked actor handle is reaped: either
the handle completes, or the deadline trip calls `os._exit` with the still-running
thread inside it (reason `tracked-actor-outlived-teardown`, with the live handle
count). Without that gate the clean path disabled the watchdog and then parked in the
default executor's join (`THREAD_JOIN_TIMEOUT`, 300 s) waiting for the very thread
the hold assumed was gone.

The exit tail exists because the deadline trip is not instantaneous: the watchdog
checks once per `watchdog_dump_interval`, then dumps stacks and joins a bounded
metrics flush before `os._exit`. The stack render and the critical log write have no
bound of their own, so the tail's slack is a heuristic under a pathological logging
driver.

**Timing constraints**, validated at startup:

```
cancellation_grace_period + cleanup_grace_period < termination_grace_period - 5.0
cancellation_grace_period + cleanup_grace_period < lock_lease
```

Defaults: `cancellation_grace_period=30.0`, `cleanup_grace_period=10.0`,
`termination_grace_period=90.0`, `lock_lease=60.0`.

**The platform grace window.** The platform's SIGTERM-to-SIGKILL patience must cover
the worker's own timing:

- **Floor:** at least `cancellation_grace_period + cleanup_grace_period` (40 s at
  defaults) for any release to land, and `worst_case_shutdown_seconds` (87 s at the
  base defaults: the graces plus the 42 s bounded-close tail plus the 5 s rate-limit
  cleanup tail) for a clean exit. Workers hosting `@actor(isolate=True)` add
  `isolate_kill_grace + 2 s`, for a 91 s worst case at the default 2 s kill grace;
  set `TASKQ_TERMINATION_GRACE_PERIOD=100` and platform grace at 110 s or more.
- **Ceiling:** matters only with `watchdog_enabled=false`, where the platform SIGKILL
  must land by `termination_grace_period + exit tail` (98 s at defaults). With the
  watchdog on there is no ceiling: the process polices its own exit.

So the no-concurrent-run promise holds when the watchdog is enabled, or when the
platform SIGKILL lands by `termination_grace_period + exit tail`.

**For sync-actor fleets**, give actors a cooperative stop by polling
`ctx.should_abort()` in long loops, so they exit inside the cancellation grace and
get the immediate `pending` release. An actor that cannot check in still gets the
held release. "Provably exited" is wrapper-level: threads or subprocesses the actor
spawned itself are not proven gone.

Two lease relationships are startup warnings rather than validations. `lock_lease`
below `termination - cancellation - cleanup + heartbeat` caps the release park short
of the full budget (safe, but interrupted sync actors release earlier with longer
holds). `lock_lease` below that plus the exit tail (about 68 s against 60 s at
defaults) leaves a small residue where the reclaim sweep can take a disowned row
before the deadline trip ends its actor.

## Health server

With `TASKQ_HEALTH_ENABLED=true` (the default) the worker binds a Unix socket at
`TASKQ_HEALTH_SOCKET_PATH` and serves `/live`, `/ready`, `/metrics`, and the opt-in
`/tasks` stack dump.

A worker booted with no explicit path binds `/tmp/taskq_health_<pid>.sock`, so two
co-located workers cannot collide. The setting's fallback value is still the shared
`/tmp/taskq_health.sock`, applied only when the variable is set. Because
`taskq health` runs in its own process and reads the same cascade, point it at an
unconfigured worker explicitly with the path the worker logs at boot
(`health-server-started`).

The Unix socket is not reachable from Kubernetes `httpGet` checks; use exec checks:

```yaml
livenessProbe:
  exec:
    command: ["taskq", "health", "live"]
  initialDelaySeconds: 5
  periodSeconds: 10
readinessProbe:
  exec:
    command: ["taskq", "health", "ready"]
  initialDelaySeconds: 5
  periodSeconds: 10
```

For standalone workers on platforms without exec checks (Azure Container Apps), set
`TASKQ_HEALTH_PORT` to serve `/live`, `/ready`, and `/metrics` over TCP on
`TASKQ_HEALTH_HOST` (default `0.0.0.0`). That listener is off unless the port is set,
answers `/tasks` with `404`, and carries no token check: keep it pod-network-only. A
TCP port that cannot be bound refuses startup (`HealthTcpBindError`); a Unix-socket
collision costs the Unix listener alone (`HealthUnixBindCollisionError`, with the
`health-server-unavailable` WARN). The Prometheus scrape listener
(`TASKQ_METRICS_PORT`) is a separate, unauthenticated standalone surface; see
[Observability](observability.md#prometheus-from-a-worker). In
`taskq workgroup` deployments children never bind TCP health ports; the supervisor
owns the single token-gated listener. See
[Workgroups](workgroups.md#supervisor-aggregate-tcp-health-child-port-isolation).

| Path | Succeeds when | Success | Failure |
|---|---|---|---|
| `GET /live` | The event loop responds within 1.0 s | `200 {"status":"ok"}` | `503 {"status":"unresponsive"}` |
| `GET /ready` | `shutdown_phase == NONE` and the PG ping succeeds within `health_pg_ping_timeout` (including the slot pool, when it exists) | `200 {"ready":true,...}` | `503 {"ready":false,...}` |
| `GET /metrics` | Always | `200` Prometheus text | n/a |

The `/ready` body:

```json
{
  "ready": true,
  "live": true,
  "reasons": [],
  "redis_configured": false,
  "active_jobs": 3,
  "is_leader": true,
  "maintenance": {
    "degraded": false,
    "reasons": ["no sweep has completed yet"]
  },
  "loop_tick_ages": {"heartbeat": 0.4, "producer": 0.1},
  "shutdown_elapsed_seconds": null,
  "shutdown_phase": null
}
```

`maintenance` is this process's view of its own sweep health: `degraded: true` when
any sweep's last success is more than three of its own intervals old, or any sweep is
running at the reduced batch tier. It is deliberately not part of the 200/503
verdict: degraded means "up, but sweeps are unhealthy". See
[Maintenance sweeps](maintenance-sweeps.md#what-degradation-looks-like).

## ActorConfig sync

After `register_worker`, the worker calls `sync_actor_config` for every registered
actor. The row's fields fall into four ownership families:

- **Capacity** (`max_concurrent`, `max_pending`, `result_ttl`) follows
  `capacity_owner`.
  - Under the default `capacity_owner="operator"` all three are operator-owned. The
    `@actor(...)` literal only seeds the value when the row is first created (an
    omitted cap seeds SQL `NULL`). On later boots the stored value wins: a differing
    explicit literal logs `actor-config-capacity-override` at info, while an omitted
    cap logs nothing. The UPSERT never rewrites these columns for an operator-owned
    row, so a stored value survives every boot.
  - Under `capacity_owner="code"` the boot converges declared capacity and logs each
    change at WARNING (`actor-config-capacity-code-change`): `result_ttl` always
    converges, an explicit `max_concurrent=N` or `max_pending=N` writes `N`, an
    explicit `None` clears the column to SQL `NULL`, and an omitted cap leaves the
    stored value untouched.
  - Omission and `None` differ. `@actor(max_concurrent=4)` converges; `@actor()`
    declares nothing, so the stored cap survives every boot.
    `taskq actor-config diff` renders the first as `literal=<unset>` and the second
    as `literal=None`.
- **The retry contract** (`max_attempts`, `retry_kind`) and **the actor's
  declared defaults** (`default_priority`, `actor_tags`) are code-owned on
  every boot, independently of `capacity_owner`. The UPSERT rewrites both from
  the `@actor(...)` literal whenever it declares them — an explicit `0`
  priority and an empty tag list are declarations, not omissions — while a
  carrier that declares neither leaves the stored value alone. A changed
  non-NULL default logs `actor-config-defaults-change` at WARNING naming the
  field and both values; the first boot after an upgrade fills the pre-existing
  `NULL` rows without a warning, because `NULL` there means "never synced",
  not "declared empty". Producer enqueue paths read these stored values only under
  `TASKQ_ACTOR_DEFAULTS=stored`; the default `literal` mode keeps applying the
  declaration. Server-side fires (cron, DST `allof` twins, and Admin run-now) always
  apply non-NULL stored values regardless of that mode, falling back to the declaration
  on NULL ([Actor defaults](jobs-clients.md#actor-defaults-priority-and-tags)).
- **The queue assignment** is operator-owned the same way, moved only by
  `taskq actor-config move-queue`. A literal that differs from the stored queue logs
  `actor-config-queue-override` at WARNING and boots; the UPSERT never writes the
  column back. Set `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error` to refuse that window, and
  follow [the drift-guarded rolling move](#rolling-an-actors-queue-with-the-drift-guard-on).
  The warning is louder than the capacity one because cron fires follow the stored
  queue while producers enqueue by their own literal.
- **Metadata** still guards against real bugs: a mismatch raises
  `ActorConfigDriftList` and the worker refuses to start unless
  `--force-update-actor-config` / `TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true` is set, in
  which case each drifted field logs `actor-config-drift-overwrite` at ERROR and is
  overwritten.

The sync uses a transactional select-then-upsert to avoid races between concurrent
worker startups.

!!! danger "Under the default `capacity_owner=\"operator\"`, `@actor(max_concurrent=...)` is seed-only"
    On a deployment where the actor has booted once, editing `max_concurrent`,
    `max_pending`, or `result_ttl` in code changes nothing: the rollout succeeds and
    dispatch keeps using the stored value. A row seeded before the argument existed
    holds `NULL`, which for `max_concurrent` means uncapped. Nothing fails; the only
    signal is one info-level `actor-config-capacity-override` line per diverging
    actor.

    Reconcile deliberately, or opt the actor into `capacity_owner="code"`:

    ```bash
    taskq actor-config diff                                # owner and code literal vs stored
    taskq actor-config set my_actor --max-concurrent 4     # effective next dispatch cycle
    ```

    An unexpected `max_concurrent = NULL` in `taskq actor-config list` is the
    signature of this trap.

`ActorConfigDriftList` wraps one `ActorConfigDriftError` per drifted structural field
per actor, so one startup check can report several.

**Tuning capacity on a live deployment:**

```shell
taskq actor-config set checkout_charge --max-concurrent 20
taskq actor-config set checkout_charge --max-pending 5000
taskq actor-config get checkout_charge
taskq actor-config list
taskq actor-config diff --actors myapp.actors:registry
```

All three fields take effect without a restart:

- `max_concurrent`: the dispatch query re-reads it every cycle.
- `result_ttl`: the terminal write re-reads it per completion.
- `max_pending`: each enqueue-side process holds a TTL-bounded snapshot of the table
  (`taskq/client/_capacity.py`) and refreshes at most once per TTL (default 5 s). The
  cache fails open: a failed refresh keeps the last good snapshot and retries no
  sooner than the TTL. A process that cannot wait calls
  `JobsClient.invalidate_actor_capacity_cache()`; see
  [Client API](jobs-clients.md#invalidate_actor_capacity_cache).

Clearing a field writes `NULL`. For `max_concurrent` that means unlimited; for
`max_pending` and `result_ttl` it reverts to the `@actor(...)` literal. A reverted
`result_ttl` is applied from the job's completion timestamp, so a job that waited
longer than its TTL still gets a full result lifetime.

**Moving an actor between queues:**

```shell
taskq actor-config move-queue mailer email_tier
```

The actor's non-override pending and scheduled backlog is rewritten onto the target
queue in bounded committed batches, then one transaction flips the stored assignment.
The target inherits the old queue's `queues` row (mode, `max_concurrent`,
`max_concurrent_per_key`, and pause state) first when it has no row of its own.
Running jobs finish where they were claimed; any non-override rows that re-pend keep
their old queue label as an audit trail but route by the actor's current assignment.
Durable queue-override rows are never rewritten or carried by the move: they stay
pinned to the source queue and are reported as `override_jobs_on_old_queue` (hot
rows of any status pinned to the source queue). Retarget or clear them with
`taskq queues retarget-overrides`, then prove the queue safe with
`taskq queues retirement-status`. A retiring target queue refuses the move. Cron
fires follow the moved assignment from the flip on. Deploy the matching
`@actor(queue=...)` literal before, during, or after the move, and keep workers on the
old queue until every producer runs the new literal. The CLI command dials the
direct Postgres DSN because the move lock is session-scoped outside a caller
transaction, so a pooled-only pod exits `1` before connecting. Lock contention
on either move lock raises `ActorMoveLockTimeoutError` with nothing written and
exits `2`; a re-run after an abort continues from committed progress and drains
rows left on an abandoned target, and the flip refuses completion while
stranded rows remain there. See the [Actor configuration CLI
contract](cli.md#actor-configuration) for the full connection, locking,
recovery, and exit-code details, and [Durable queue
overrides](jobs-clients.md#durable-queue-overrides) in the jobs clients guide.

**Retiring a queue:** decommissioning a queue is an operator lifecycle over the
same worker fleet. Existing rows keep draining while retirement only closes new
placements. Apply the `01.00.61` post phase after the previous release's workers
are gone and before starting this procedure; `taskq queues retire` refuses until
its assignment fence exists.

1. Move every actor off the queue with `taskq actor-config move-queue ACTOR
   NEW_QUEUE`. `taskq queues retire QUEUE` refuses while any `actor_config.queue`
   row still assigns it. The move leaves override rows pinned and reports their
   count.
2. Retarget or clear the pinned overrides with `taskq queues retarget-overrides
   --from QUEUE --to NEW` or `--from QUEUE --clear`. The command updates only
   `queue_override` in bounded committed batches, wakes the target queue (or
   broadcasts on clear), and is safe to re-run after an aborted batch. A retiring
   target queue is refused.
3. Announce retirement with `taskq queues retire QUEUE`. The `jobs` placement
   fence now refuses new placements into the queue, including batch, COPY, raw
   SQL, workflow and cron inserts, and DLQ redrive clones. Which callers see
   the typed refusal depends on the boundary: TaskQ's enqueue and operator
   paths raise `QueueRetiringError`, a cron fire records a schedule strike,
   and raw SQL or a raw workflow insert raises the database's own `23514`
   `jobs_queue_not_retiring` check violation. Re-pend updates do not touch
   `queue` or `queue_override`, so rows already placed drain freely.
4. Keep consumers running and prove the queue drained with `taskq queues
   retirement-status QUEUE`. It exits `0` - and reports
   `safe_to_stop_consumers: true` in `--json` - only when the queue is
   retiring and no blocker remains, and `1` when the queue is not retiring
   (it still accepts new placements) or while blockers remain. Blockers
   include actor assignments, hot override rows in any status, non-override
   producer pending or scheduled rows, and assignment-routed pending or
   scheduled rows. Per-category counts are bounded (`1000` by default) and
   flag `capped`; a reported `blocking` of `0` is exact.
5. Stop the queue's consumers once the status command exits `0`. To reopen the
   queue instead, run `taskq queues unretire QUEUE`.

The Admin UI shows retiring state, blocker counts, and capped flags read-only on
the queues pages, and `taskq doctor` reports each retiring queue with its blocker
breakdown and CLI remedies. Neither writes retirement state; the lifecycle stays
on the CLI operator verbs. See [CLI](cli.md#retire-a-queue-and-retarget-overrides)
and [Operations](ops.md#retiring-a-queue).

Structural drift is checked on `metadata` only. Actor renames have no detection; they
require a migration.

## Strict boot guards

Three opt-in settings turn a warning-only bootstrap condition into a refused boot.
Each is a `WorkerBootPolicy`: `"warn"` (the default) or `"error"`; any other value
fails settings load. The type is importable (`from taskq import WorkerBootPolicy`).

| Setting | Default | Boot refuses under `"error"` when |
|---|---|---|
| `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY` | `warn` | Publishing buckets, reconciling this worker's slot rows, materialising them, or verifying their structure fails or overruns `TASKQ_DISPATCHER_COMMAND_TIMEOUT` |
| `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` | `warn` | `TASKQ_QUEUES` is empty, a registered actor routes to a queue this worker does not consume, or the stored assignments cannot be read |
| `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` | `warn` | An actor's declared queue disagrees with its stored `actor_config.queue`, or the stored assignments cannot be read |

Each refusal raises a subclass of `WorkerBootError` (itself a `TaskQError`), and a
refusal that wraps an underlying failure chains it on `__cause__`:

```python no-exec - fragment of a supervisor's boot wrapper
from taskq import (
    ActorQueueAssignmentDriftError,
    ActorQueueCoverageError,
    RateLimitSynchronizationError,
    WorkerBootError,
)
from taskq.worker import worker_main_async

try:
    exit_code = await worker_main_async(settings)
except RateLimitSynchronizationError:
    ...  # buckets or slots unusable; fix the store and let the supervisor retry
except ActorQueueCoverageError:
    ...  # this worker serves actors whose work it can never claim
except ActorQueueAssignmentDriftError:
    ...  # declared routing disagrees with the operator-owned assignment
except WorkerBootError:
    ...  # the base class, for a wrapper that treats every refusal alike
except Exception:
    ...  # an ordinary boot failure, not a policy refusal
```

A refusal is a clean boot failure, never a half-started worker. The actor-queue
guards and the slot gate run after `register_worker`; the initial bucket and slot
sync can refuse earlier. Every refusal lands before either `sync_actor_config` write,
cron registration, signal installation, the health server, and the worker task group.
A refusing process leaves stored `actor_config` rows unchanged and deregisters any
worker row it registered.

The three are independent opt-ins; enabling all is the strict single-deploy posture.

### Rate-limit and reservation slot synchronization

`TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error` covers four bounded bootstrap steps:
publishing the registered buckets (`sync_rate_limit_buckets`), reconciling this
worker's slot rows (`sync_slots`), materialising its own reservations
(`ensure_slots`), and verifying their stored slot structure
(`verify_reservation_slots`, see
[rate-limiting.md](rate-limiting.md#verify_reservation_slotsreservations-pool-schemataskq-timeoutnone-none)).

The scope is this worker's statically declared reservations. Operator-mutable
queue-cap buckets (`taskq:global:queue:<queue>`) are excluded, because the queue-cap
pass reconciles them and refreshes them live. A non-empty `SyncResult.skipped_held`
is a report, never a failure: those are the excess rows an active rolling shrink
marked `draining` and left to their holders. Before verifying, boot reconciles the
exact set it verifies.

The default `"warn"` keeps the historical events
(`sync_rate_limit_buckets_failed`, `sync_slots_failed`, `ensure_slots_timeout`,
`ensure_slots_failed`) and boots anyway. That is the failure mode this policy exists
for: green health checks while every reservation acquire denies and snoozes its jobs.

### Actor queue coverage

`TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error` refuses the boot when this worker serves
work it can never dispatch: `TASKQ_QUEUES` is empty (even with no vanilla actor
registered), a registered actor's effective queue is outside `TASKQ_QUEUES`, or the
stored assignments cannot be read. Every offending `actor -> queue` route is named in
one aggregated, deterministically sorted refusal, alongside the worker's consumed set.

This is a different question from [`TASKQ_QUEUES_STRICT`](#queue-selection): strict
mode refuses a configured queue nothing routes to, while this policy refuses an actor
routed to a queue this worker does not consume. The two are orthogonal and can be
enabled together. The default `"warn"` keeps the aggregated
`actors-on-unconsumed-queues` and `worker-consumes-no-queues` warnings, which are
correct for heterogeneous fleets.

### Actor queue assignment drift

`TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error` refuses the boot when a declared queue
disagrees with the operator-owned stored assignment. Under `"warn"` the divergence is
the `actor-config-queue-override` warning from
[ActorConfig sync](#actorconfig-sync).

- A missing stored row is not drift: the first boot seeds it. If two declarations in
  the same boot disagree before any row exists, the guard refuses as a same-boot
  declaration conflict and asks you to align the declarations.
- Every stored drift is named as `actor (stored=…, declared=…)` in one aggregated,
  sorted refusal, with the remediation.
- The stored assignment is never overwritten by a boot.
- `TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true` does not bypass it: that flag owns
  structural `metadata` only.

### Rolling an actor's queue with the drift guard on

With `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error`, the normal rolling-move window (stored
assignment flipped, some pods still on the old literal) is exactly what the policy
refuses. With `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error` also on, flipping to a target
queue that pods do not yet consume refuses restarts too. Relax the guards first:

1. **Relax both actor-queue guards to `warn` and roll the fleet.** Every pod must be
   running with `warn` before the next step.
2. **Run the move:** `taskq actor-config move-queue mailer email_tier`. The stored
   assignment flips; old-literal pods keep booting and logging
   `actor-config-queue-override` until the target queue joins `TASKQ_QUEUES`.
3. **Add the target queue to `TASKQ_QUEUES` (keeping the old queue) and deploy the
   matching declarations.** Doing this after step 2 satisfies
   `TASKQ_QUEUES_STRICT=true`. Keep every worker on the old queue until every
   producer runs the new literal and its backlog has drained.
4. **Restore `error` and roll again** once every pod consumes the target queue and
   declares the moved assignment. Drop the old queue after its backlog drains.

For a fleet where moves are operator actions, leave the policies at `error` between
moves and repeat the four steps per move.

## Running multiple workers

Multiple worker processes against one database are fully supported. Each registers
its own row in `{schema}.workers` with its own UUID, hostname, and PID.

**Dispatch safety.** The dispatch query uses `SELECT ... FOR UPDATE SKIP LOCKED`, so
two workers polling at once cannot claim the same job.

**Single leader.** Only one worker holds the `maintenance_leader` row lease. Others
retry election every `heartbeat_interval`. A graceful resignation deletes the row and
wakes a peer without waiting for the lease.

**Rolling deploy with a queue change.** Old and new versions that declare different
queue literals for one actor both boot: one logs `actor-config-queue-override`, the
other matches, and the stored assignment stays authoritative. With
`TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error` that window is a refusal; follow
[the drift-guarded rolling move](#rolling-an-actors-queue-with-the-drift-guard-on).

A rolling deploy that changes `metadata` for the same actor still trips the startup
guard. Deploy the first new pod with `--force-update-actor-config` (or
`TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true`), which overwrites the stored metadata and
logs at ERROR with `force=true`, then deploy the rest without it. Never leave the
flag on permanently: it removes the guard against accidental mis-deploys.

A deploy that changes only `max_concurrent`, `max_pending`, or `result_ttl` never
trips the metadata guard. Under `capacity_owner="operator"` the stored row stays
authoritative throughout; use `taskq actor-config set` to make the new value take
effect. Under `capacity_owner="code"` each boot rewrites `result_ttl` and explicitly
declared caps from that pod's literal while preserving omitted caps.

### Multi-role fleet fire policies

A schema-wide cron schedule is fired by whichever worker holds maintenance
leadership, regardless of which role registered the declaring actor. Each worker's
`actor_registry` normally contains only the actors that role runs, so a leader from
another role cannot derive the declaring actor's `singleton`, `max_pending` literal,
`start_to_close`, `schedule_to_close_interval`, or NULL-column fallback `priority` and
`tags` from its local registry. The supported model is to pass the complete fleet
policy map through `actor_fire_policies` on `worker_main` or `worker_main_async`:

```python no-exec - fragment, names bound by the guide's actor registry example
from taskq import project_actor_fire_policy
from taskq.worker import worker_main

fleet_actors = {**role_a_actors, **role_b_actors}
fleet_policies = {name: project_actor_fire_policy(ref) for name, ref in fleet_actors.items()}
exit_code = worker_main(
    settings,
    actor_registry=role_b_actors,
    actor_fire_policies=fleet_policies,
)
```

Build each entry with `project_actor_fire_policy`; an object with at least
`singleton` and `max_pending` also satisfies the contract. The mapping is validated
fail-closed at startup, snapshotted, and merged over the local `actor_registry`
projection: supplied entries override local actors of the same name, unmentioned
local actors keep their projected policies, and a supplied map works with
`actor_registry=None`. Supplying remote policies does not register those actors for
dispatch or queue coverage, so keep `actor_registry` to the handlers this role runs.
Omitting `actor_fire_policies` projects only the local registry, as before.

Stored `actor_config` precedence is unchanged: non-NULL stored columns remain
authoritative for the queue, retry kind and curve, `max_attempts`, `result_ttl`, and
stored `default_priority`, `actor_tags`, and `max_pending`. The supplied policy
supplies `singleton`, `start_to_close`, `schedule_to_close_interval`, and the
fallback `priority`, `tags`, and `max_pending` while those stored columns are NULL.
The CLI and Workgroup supervisor carry no flag for this map, so supply it
programmatically through `worker_main` or `worker_main_async`.

## Workgroup supervisor

The workgroup supervisor (`taskq workgroup start`) runs several worker processes with
per-worker configuration from a TOML file. It handles child health checks, crash
restarts, and shutdown propagation.

```toml
# workgroup.toml
actors = "myapp.actors:registry"

[defaults]
poll_interval = 1.0
max_concurrency = 4

[[workers]]
name = "api"
queues = ["default"]
max_concurrency = 8
poll_interval = 0.5

[workers.health]
enabled = true
check_interval = 15
stale_after = 60

[[workers]]
name = "media"
queues = ["media"]
max_concurrency = 2
```

```shell
taskq workgroup start workgroup.toml
```

Key behaviours:

- Each child is launched as `taskq worker` with per-worker arguments derived from the
  TOML.
- The supervisor assigns a `workgroup_instance` UUIDv7 to correlate children in the
  `workers` table.
- Health checks poll `workers.last_seen_at` for the child's PID; a stale child is
  SIGKILLed.
- Crash restart is burst-limited: rapid restarts back off exponentially and a child
  that exhausts its burst budget is not restarted again.
- Graceful shutdown sends SIGTERM to every child, then SIGKILLs any that outlive the
  configured grace.

See [Workgroups](workgroups.md) for the full configuration reference.

## PgBouncer compatibility

The worker opens up to four asyncpg pools and two dedicated connections, each on a
specific DSN:

| Connection | DSN | Why |
|---|---|---|
| `dispatcher_pool` | `pg_dsn_direct` | Shares infrastructure with session-mode connections |
| `heartbeat_pool` | `pg_dsn_direct` | Same rationale |
| `worker_pool` | `pg_dsn_pooled` | Terminal writes and workflow step execution use short transactions and transaction-scoped advisory locks only |
| slot pool (conditional) | `pg_dsn_direct` | Per-slot transactions: a transaction-mode pool would break every boundary |
| `notify_conn` | `pg_dsn_direct` | LISTEN state is session-scoped |
| `leader_conn` | `pg_dsn_direct` | `pg_try_advisory_lock` is session-scoped |

```shell
TASKQ_PG_DSN_DIRECT=postgresql://user:pass@pg-primary:5432/mydb
TASKQ_PG_DSN_POOLED=postgresql://user:pass@pgbouncer:5432/mydb
```

When neither is set, both fall back to `TASKQ_PG_DSN`.

`TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES=true` silences only the autonomous sub-enqueue
fallback warnings for a worker with no LOOP-scope `asyncpg.Connection`. It does not
change commit atomicity, does not silence the `loop_scope_conn_dsn_mismatch` warning,
and leaves per-slot transactional consume (the slot pool and
`transactional_consume_per_slot`) unaffected when a LOOP-scope connection is
registered.

!!! note "The dispatcher pool carries `jit = off`; leave it there"
    Every dispatcher-role pool opens with `server_settings={"jit": "off"}`. The
    dispatch claim, the leader sweeps, and the admission lock acquires are short
    bounded OLTP round trips that LLVM compilation cannot help, and the dispatch
    statement's estimated cost at deep backlogs crosses Postgres's
    `jit_above_cost`, which would add about a second of compilation to a scan that
    takes about 2 ms. If you supply your own dispatcher pool, do not enable JIT on
    it for "more speed".

If a LOOP-scope `asyncpg.Connection` provider is registered but the two DSNs differ,
the worker warns `loop_scope_conn_dsn_mismatch` at startup. Either point both DSNs at
the same direct endpoint, or drop the LOOP-scope provider.

## Fork safety

A process that forks while TaskQ's connections are live (a job body calling
`os.fork()`, a `multiprocessing` fork context, a prefork server such as
`gunicorn --preload`) inherits every socket TaskQ owns: pool sockets, the NOTIFY
connection, Redis clients. Two processes sharing one TCP stream corrupt both protocol
state machines, so TaskQ installs an at-fork guard and refuses the inherited wire.

Every wire resource TaskQ builds records the process that created it. In a forked
child, the first touch of such a resource raises a `RuntimeError` subclass naming what
was refused and what to use instead, before a byte reaches the shared socket. The
parent keeps running, and the worker's loops log `fork-detected-in-worker-process`
once per fork.

Guarded: every asyncpg pool and dedicated connection TaskQ opens (including COPY and
custom-codec methods), every `redis.asyncio` client TaskQ builds (including pipeline
executes), and the worker's own loops. Not guarded: a pool or connection the
application built itself before worker startup without TaskQ's guarded connection
class, and OpenTelemetry exporters' background threads (open telemetry after the fork
instead).

**Remediation:** a child that needs its own TaskQ opens one after the fork; a child
that only runs another program keeps `subprocess.Popen`'s default `close_fds=True`;
an application that pre-builds pools in a master moves that creation after the fork.

## Until-idle mode

For CLI tools and batch scripts that enqueue a finite set of jobs and need an exit
code, pass `--until-idle` (or `until_idle=True` to `worker_main()`):

```shell
taskq worker --actors myapp.actors:registry --until-idle
```

```python no-exec - fragment, names bound by an earlier fence
exit_code = worker_main(settings, actor_registry=registry, until_idle=True)
# 0 = all jobs succeeded
# 3 = some jobs failed
# 4 = idle-max-runtime exceeded
```

The worker polls its queues every `idle_poll_interval` (default 1 s). When no
pending, scheduled, or running jobs remain for the settle window
(`idle_settle_window`, default 2 s), it triggers a normal graceful shutdown.
The count is by effective routing queue: a durable override or a re-pended
row following a moved actor counts under the queue that will dispatch it, so
the drain neither exits while routed work is still waiting nor waits on rows
those queues will never serve. `--idle-max-runtime` (or `TASKQ_IDLE_MAX_RUNTIME`) forces exit code 4 if the drain
takes too long.

Scheduled jobs count as active: the worker waits for them to become due and processes
them. `--until-idle` is incompatible with cron-driven workloads, which enqueue
forever; a startup WARNING is emitted when both are active. With several workers on
one queue, the drain waits for all of them.

`idle_settle_window = 0` disables the settle period, which is safe when the producer
finished enqueuing before the worker started. Keep the default for shared queues or
concurrent producers.

**Limits of the `drain_failures` counter.** It counts only jobs dispatched by this
worker that returned `"failed"`, so exit code 0 is still possible when the deadline
sweep failed a job, another worker's consumer failed one, the shutdown cancelled one
(an interruption, not a failure), or an actor is missing from this worker's registry
so its job cycles scheduled → pending → claimed → snoozed forever. Use
`--idle-max-runtime` as the escape hatch, and query terminal statuses after the drain
for exact accounting.

## WorkerSettings reference

All variables use the `TASKQ_` prefix. `WorkerSettings` extends `TaskQSettings`;
inherited variables are marked with a dagger (†).

| Env var | Type | Default | Description |
|---|---|---|---|
| `TASKQ_PG_DSN` † | `LibpqPostgresDsn` | `postgresql://taskq:taskq@localhost:5432/taskq` | Direct DSN, the fallback for both split DSNs |
| `TASKQ_SCHEMA_NAME` † | `str` | `taskq` | Postgres schema for all TaskQ tables |
| `TASKQ_REDIS_URL` † | `RedisDsn \| None` | `None` | Optional Redis URL, enabling progress fanout and Redis-backed limiters |
| `TASKQ_ENVIRONMENT` † | `str \| None` | `None` | Deployment environment label |
| `TASKQ_ADMIN_HOST` † | `str` | `0.0.0.0` | Bind address for `taskq ui serve` |
| `TASKQ_ADMIN_PORT` † | `int` | `8080` | Bind port for `taskq ui serve` |
| `TASKQ_ADMIN_URL` † | `str` | `http://localhost:8080` | Public base URL of the admin UI |
| `TASKQ_PG_DSN_DIRECT` | `LibpqPostgresDsn \| None` | falls back to `TASKQ_PG_DSN` | Direct DSN; bypasses PgBouncer |
| `TASKQ_PG_DSN_POOLED` | `LibpqPostgresDsn \| None` | falls back to `TASKQ_PG_DSN` | Pooled DSN; may route through PgBouncer |
| `TASKQ_DISPATCHER_POOL_SIZE` | `int` | `4` | Max connections in `dispatcher_pool` |
| `TASKQ_HEARTBEAT_POOL_SIZE` | `int` | `4` | Max connections in `heartbeat_pool` |
| `TASKQ_MAX_CONCURRENCY` | `int` | `8` | Max concurrent jobs; sizes `worker_pool_size` |
| `TASKQ_HEARTBEAT_INTERVAL` | `float` | `10.0` | Seconds between heartbeat ticks |
| `TASKQ_LOCK_LEASE` | `float` | `60.0` | Seconds before a lock is reclaimed; must satisfy the cascade invariant |
| `TASKQ_MAX_HEARTBEAT_FAILURES` | `int` | `3` | Consecutive failures before `isolate_self` |
| `TASKQ_TERMINATION_GRACE_PERIOD` | `float` | `90.0` | Seconds from SIGTERM to forced exit |
| `TASKQ_CANCELLATION_GRACE_PERIOD` | `float` | `30.0` | Seconds for the cooperative cancel phase |
| `TASKQ_CLEANUP_GRACE_PERIOD` | `float` | `10.0` | Seconds for the force-cancel cleanup phase |
| `TASKQ_MAX_RETRY_BACKOFF` | `timedelta` | `PT24H` | Global ceiling on per-attempt retry backoff |
| `TASKQ_DEFAULT_START_TO_CLOSE` | `timedelta \| None` | `None` | Worker-wide fallback per-attempt timeout. See [retries.md](retries.md#7-start_to_close-vs-schedule_to_close) |
| `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED` | `bool` | `True` | Fall back to Postgres when Redis errors during rate limiting |
| `TASKQ_HEALTH_ENABLED` | `bool` | `True` | Enable the health server, both transports |
| `TASKQ_HEALTH_SOCKET_PATH` | `str` | `/tmp/taskq_health.sock` | Unix socket path; an unconfigured worker binds a per-PID path |
| `TASKQ_HEALTH_PORT` | `int \| None` | `None` | Optional TCP health listener; see [workgroups.md](workgroups.md#supervisor-aggregate-tcp-health-child-port-isolation) |
| `TASKQ_HEALTH_HOST` | `str` | `0.0.0.0` | Bind host for TCP health, and the `TASKQ_METRICS_HOST` fallback |
| `TASKQ_HEALTH_TASKS_ENABLED` | `bool` | `False` | Expose the privileged `/tasks` dump on the Unix socket (mode `0600`) |
| `TASKQ_HEALTH_REQUEST_TIMEOUT` | `float` | `2.0` | Seconds a check gets to send its request line and headers |
| `TASKQ_METRICS_PORT` | `int \| None` | `None` | Optional Prometheus scrape listener; needs `taskq-py[prometheus]`. See [workgroups.md](workgroups.md#prometheus-metrics-in-workgroups) |
| `TASKQ_METRICS_HOST` | `str \| None` | `None` | Bind host override for the scrape listener |
| `TASKQ_HEALTH_PG_PING_TIMEOUT` | `float` | `0.2` | Seconds to wait for the readiness PG ping |
| `TASKQ_POLL_INTERVAL` | `float` | `1.0` | Fallback producer cadence when NOTIFY is disabled |
| `TASKQ_NOTIFY_ENABLED` | `bool` | `true` | Use LISTEN/NOTIFY for wakeups; `false` means poll-only |
| `TASKQ_NOTIFY_POLL_INTERVAL` | `float` | `5.0` | Fallback poll cadence when NOTIFY is enabled |
| `TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL` | `float` | `5.0` | NOTIFY listener health-check cadence |
| `TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL` | `float` | `1.0` | Initial reconnect backoff (doubles, capped at 30 s, ±25% jitter) |
| `TASKQ_QUEUES` | `list[str]` | `["default"]` | Queues this worker consumes; comma-separated |
| `TASKQ_QUEUE_CONCURRENCY_RESERVED` | `dict[str, int]` | `{}` | JSON object of non-borrowable reserved slots per queue |
| `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` | `dict[str, int]` | `{}` | JSON object of elastic DRR weights per queue |
| `TASKQ_POOL_MAX_INACTIVE_LIFETIME` | `float` | `300.0` | Seconds before an idle pool connection closes |
| `TASKQ_SLOT_COMMAND_TIMEOUT` | `float \| None` | `None` | Per-statement timeout for the slot pool; must be `>= 1.0` when set |
| `TASKQ_WORKER_LABEL` | `str \| None` | `None` | Label stored in `workers.worker_label` |
| `TASKQ_WORKGROUP_INSTANCE` | `str \| None` | `None` | UUIDv7 of the launching workgroup |
| `TASKQ_DI_REGISTRY` | `str \| None` | `None` | `module:attr` application registry; `taskq.di:NO_DI_REGISTRY` opts out |
| `TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES` | `bool` | `False` | Suppress autonomous sub-enqueue fallback warnings when no LOOP-scope `asyncpg.Connection` is registered; replaces the startup warning with one `sub_enqueue_autonomous_enabled` INFO event |
| `TASKQ_OTEL_ENABLED` | `bool` | `True` | Enable OTel spans and metrics |
| `TASKQ_WORKER_GROUP` | `str` | `default` | Consumer group name on consumer spans |
| `TASKQ_LOG_FORMAT` | `str` | `json` | `json` or `console` |
| `TASKQ_LOG_LEVEL` | `str` | `INFO` | Root level, or only the `"taskq"` logger with `configure_logging=False` |
| `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` | `bool` | `False` | Overwrite metadata-drifted rows; capacity still follows `capacity_owner` |
| `TASKQ_QUEUES_STRICT` | `bool` | `False` | Refuse a submit whose queue no assignment serves, and a boot whose queue nothing routes to |
| `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY` | `warn` \| `error` | `warn` | See [Strict boot guards](#strict-boot-guards) |
| `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` | `warn` \| `error` | `warn` | See [Actor queue coverage](#actor-queue-coverage) |
| `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` | `warn` \| `error` | `warn` | See [Actor queue assignment drift](#actor-queue-assignment-drift) |
| `TASKQ_PRUNE_SCHEDULE_UTC` | `str` | `03:00` | Daily prune fire time, `HH:MM` UTC |
| `TASKQ_PRUNE_CRON_EXPR` | `str \| None` | `None` | Full 5-field cron for the prune; overrides the schedule |
| `TASKQ_PRUNE_BATCH_SIZE` | `int` | `10000` | Rows per prune batch |
| `TASKQ_PRUNE_RETENTION_PERIOD` | `timedelta` | `30d` | Global fallback retention before archival |
| `TASKQ_PRUNE_RETENTION_SUCCEEDED` | `timedelta` | `30d` | Retention for `succeeded` jobs |
| `TASKQ_PRUNE_RETENTION_FAILED` | `timedelta` | `90d` | Retention for `failed` jobs |
| `TASKQ_PRUNE_RETENTION_CANCELLED` | `timedelta` | `30d` | Retention for `cancelled` jobs |
| `TASKQ_PRUNE_RETENTION_ABANDONED` | `timedelta` | `90d` | Retention for `abandoned` and `crashed` jobs |
| `TASKQ_ARCHIVE_RETENTION_PERIOD` | `timedelta` | `365d` | Time in `jobs_archive` before hard deletion |
| `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC` | `str` | `04:00` | Daily archive-expiry fire time, `HH:MM` UTC |
| `TASKQ_ARCHIVE_EXPIRY_CRON_EXPR` | `str \| None` | `None` | Full 5-field cron for archive expiry |
| `TASKQ_IDLE_SETTLE_WINDOW` | `float` | `2.0` | Settle window for `--until-idle` |
| `TASKQ_IDLE_POLL_INTERVAL` | `float` | `1.0` | Drain-monitor poll cadence for `--until-idle` |
| `TASKQ_IDLE_MAX_RUNTIME` | `float \| None` | `None` | Wall-clock cap for until-idle mode; exit code 4 |
| `TASKQ_ISOLATE_POOL_SIZE` | `int \| None` | `None` | Pre-warmed child slots for `@actor(isolate=True)` actors. See [configuration.md](actors.md#process-isolated-sync-actors) |
| `TASKQ_ISOLATE_MAX_TASKS_PER_CHILD` | `int \| None` | `1000` | Recycle isolated children after this many tasks; `""` or `None` disables |
| `TASKQ_ISOLATE_MAX_MEMORY_MB` | `int \| None` | `None` | Post-task RSS threshold (MiB) for recycling |
| `TASKQ_ISOLATE_STARTUP_TIMEOUT` | `float` | `30.0` | Seconds for isolated child spawn and handshake |
| `TASKQ_ISOLATE_KILL_GRACE` | `float` | `2.0` | Seconds between SIGTERM and SIGKILL for isolated children |

## See also

- [Concurrency and fairness](concurrency-and-fairness.md): the decision guide for every concurrency and fairness control
- [Dead letters](dead-letters.md): capture, reason precedence, triage, redrive, discard, and pruning
- [Workgroups](workgroups.md): multi-worker orchestration, health, restarts
- [Retries](retries.md): retry policies and control-flow signals
- [Cancellation](cancellation.md): the cancel protocol and actor-side handling
- [Rate limiting](rate-limiting.md): tokens, windows, reservations, queue caps
- [Maintenance sweeps](maintenance-sweeps.md): what the leader loops do
- [Deployment](deployment.md): platform recipes and liveness checks
