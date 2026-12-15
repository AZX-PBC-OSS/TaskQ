# Worker

The TaskQ worker is a long-running asyncio process that polls a Postgres-backed job queue, dispatches jobs to registered actor handlers, and keeps the cluster healthy through heartbeating, leader election, and graceful shutdown. Every worker process runs a single `asyncio.TaskGroup` whose long-lived siblings include a heartbeat loop, a NOTIFY listener, a maintenance-leader loop, a queue-cap refresh loop, a producer stub, and `max_concurrency` consumer loops. All siblings observe a shared `shutdown_event`; when it is set every sibling returns cleanly and the process exits.

## Prerequisites

- Python 3.12+
- TaskQ installed (`uv add taskq-py`); core includes `asyncpg`, no extra needed
- A running Postgres instance with the TaskQ schema applied (`taskq migrate up`)

See [../getting-started/quick-start.md](../getting-started/quick-start.md) for initial setup and [../architecture.md](../architecture.md) for system-level context.

---

## Internal components

**Producer loop.** Polls the `jobs` table for `pending` rows via the dispatch CTE. Each tick acquires a direct connection from `dispatcher_pool`, runs the strict-FIFO dispatch SQL (atomic `FOR UPDATE SKIP LOCKED` + `UPDATE … SET status='running'`), and pushes dispatched rows onto an in-process `asyncio.Queue[JobRow]` (`local_queue`). The local queue's `maxsize` is set to `max_concurrency`; back-pressure from a full queue naturally throttles the producer.

**Consumer loops.** `max_concurrency` concurrent coroutines drain `local_queue`. Each iteration pops one `JobRow`, resolves the actor's DI scope via `build_actor_scope`, validates the payload against `actor_ref.payload_type`, registers the job with `ActiveJobRegistry`, invokes the actor function, writes the terminal state to Postgres, and deregisters. Terminal Postgres writes are shielded against cancellation; pre-registration release-and-cancel sequences also stay owned by the consumer until they finish, so shutdown cannot detach the row's only remaining writer before its pool closes.

**Heartbeat loop.** On every `heartbeat_interval` tick, acquires one connection from `heartbeat_pool`, opens a single transaction, and updates `workers.last_seen_at` (the election loop renews `maintenance_leader.last_seen_at` separately, fenced on its held term). When the worker holds running jobs or reservations, or is draining a recent release, the same transaction also extends `jobs.lock_expires_at`, extends `reservation_slots.lease_expires_at`, and polls `jobs.cancel_phase`; on truly idle ticks it runs the liveness write alone. After the transaction commits, runs the cancel-controller's `run_post_tx` to drain any phase-3 abandonment queue. Consecutive failures increment `heartbeat_failures`; exceeding `max_heartbeat_failures` triggers `isolate_self`.

**NOTIFY listener.** Holds a dedicated direct connection (`notify_conn`) subscribed to the schema's wake channel (`wake_channel(schema)`, see [architecture.md](../architecture.md#notify-wake-mechanism)). When a NOTIFY arrives, the listener reads the payload (the changed row's dispatch-routing queue, from an insert or scheduled promotion) and calls `event.set()` only for subscribers whose served queue set includes that queue; an empty payload (the COPY fixup's bulk wake, or an older trigger still live in a rolling deploy) wakes every subscriber. A wake that never arrives, filtered or dropped, costs one fallback poll interval, never work: the poll is authoritative. A health-check coroutine issues `SELECT 1` every `notify_health_check_interval` seconds and reconnects with jittered bounded exponential backoff (±25% multiplicative jitter around each doubling delay) on failure.

External code (for example a bulk-enqueue script) can wake sleeping workers immediately without going through the normal enqueue path. The channel name embeds a hash of the schema rather than the schema itself (so it fits Postgres's 63-byte identifier limit for any schema name); derive it in SQL from the value of `TASKQ_SCHEMA_NAME` (default `taskq`):

```sql
SELECT pg_notify('taskq_wake_' || left(encode(sha224('taskq'::bytea), 'hex'), 10), '');
-- for the default schema this is the channel taskq_wake_124a200651
```

In Python, `taskq.constants.wake_channel(schema)` returns the same name.

**Maintenance leader.** One worker per schema claims a row lease in `{schema}.maintenance_leader` and becomes the maintenance leader. The holder renews `expires_at` every heartbeat interval; after winning it also takes the schema-qualified advisory lock as a courtesy to older releases, never as the election authority. The leader runs fifteen cooperative sub-loops inside a single `asyncio.TaskGroup`: `_election_loop`, `_watchdog_loop`, `_scheduled_wake_loop`, `_cron_loop`, `_sweep_loop`, `_wf_emit_capacity_drain_loop`, `_prune_loop`, `_archive_expiry_loop`, `_queue_depth_loop`, `_backlog_detection_loop`, `_reservation_slots_loop`, `_queue_partition_gauges_loop`, `_stranded_jobs_loop`, `_queue_caps_loop`, and `_ratelimit_buckets_loop`. Non-leader workers re-attempt election each `heartbeat_interval`. See [maintenance-sweeps.md](maintenance-sweeps.md) for what the sweep loops do and why their database work is bounded.

**Cancel controller.** Runs inside the heartbeat transaction on each tick that owes job statements. Polls `jobs.cancel_phase` for all jobs owned by this worker. Drives three phases: cooperative observation (set `cancel_event`, record timestamp), forced escalation (write `cancel_phase=2` to Postgres, then `task.cancel()`), and abandonment queuing (hand the job ID to `_pending_abandons` for post-transaction cleanup). Phase-3 terminal writes run in `run_post_tx` after the transaction releases its row locks to avoid deadlock.

**Health server.** An `asyncio`-based Unix-domain-socket HTTP server exposing `/live`, `/ready`, and `/metrics`. Started at worker boot when `health_enabled=True`; stopped gracefully during teardown.

The Unix socket is not reachable via Kubernetes `httpGet` probes. Use `exec` probes instead:

```yaml
livenessProbe:
  exec:
    command: ["taskq", "health", "live"]
```

**In-worker watchdog.** Four detectors (`TASKQ_WATCHDOG_ENABLED=true`, the default) catch hangs and deadlocks that heartbeat and `/live` cannot see, and force the process down so the supervisor restarts it instead of leaving it wedged:

1. **Shutdown deadline.** A `ShutdownWatchdog` task lives outside the worker TaskGroup (as a group child it would be cancelled by the very sibling crash it exists to catch). It parks on `shutdown_event`, then counts down `termination_grace_period`, anchored on the first shutdown signal (`deps.shutdown_started_at`) so the cancel and cleanup graces are not double-counted against the budget. While counting it logs still-alive siblings every `watchdog_dump_interval`; at the deadline it trips. This is what makes `termination_grace_period` an enforced budget rather than a validation-only one.
2. **Stale loop ticks.** Interval-driven siblings opt in via `liveness.tick(name, period=...)` once per iteration; a loop is stale when its tick age exceeds `max(period × watchdog_tick_grace_factor, watchdog_stale_floor)`. The sweep runs every `watchdog_check_interval`. Loops that legitimately park (the NOTIFY listener, consumers, the reload coordinator) have no cadence and are covered by the other detectors instead, and gated loops call `liveness.forget(name)` when their gate closes (for example the leader watchdog while not leader) so an idle gate cannot false-trip.
3. **Sibling contract.** A long-lived sibling that returns cleanly while no shutdown is in progress is a bug: the sibling spawner sets `shutdown_event` and raises `RuntimeError`, so the worker exits instead of running half-staffed. A sibling that raises also sets `shutdown_event` and increments `taskq.worker.sibling_crashes_total`. This check stays armed even when the watchdog is disabled.
4. **Event-loop lag.** A daemon thread measures loop scheduling lag (a fully blocked loop cannot run an in-loop detector). It arms after `watchdog_loop_lag_startup_grace` or the first liveness tick, whichever comes first, and trips when no beat has been scheduled within `watchdog_loop_lag_budget`, dumping `faulthandler` thread frames first.

A trip emits `worker-watchdog-trip` at CRITICAL (labelled by detector), dumps every live asyncio task (name, coroutine, await-site frames; never locals or payload values), flushes, and calls `os._exit(2)` with no further awaits: a wedged process cannot be trusted to unwind. In-flight jobs are reclaimed by the leader sweep on `lock_lease` expiry, and the non-zero exit code guarantees the supervisor restarts the worker.

Observability surfaces: send `SIGUSR2` to dump the same task-stack payload on demand (not available on Windows); `GET /tasks` on the health socket serves it as JSON when `TASKQ_HEALTH_TASKS_ENABLED=true`; the `/ready` body reports `loop_tick_ages` and `shutdown_elapsed_seconds`, and a stale loop flips readiness to 503 with a `stale_loops` reason. The OTel instruments are `taskq.worker.event_loop_lag_seconds` (per-beat scheduling latency), `taskq.worker.watchdog_loop_lag_warns_total` and `taskq.worker.watchdog_trips_total` (by detector), `taskq.worker.shutdown_duration_seconds`, `taskq.worker.loop_tick_age_seconds` (by loop), and `taskq.worker.sibling_crashes_total` (by loop); see [observability.md: The watchdog family](observability.md#the-watchdog-family).

**Shutdown orchestrator.** Handles SIGTERM/SIGINT. Drives the four-phase sequence: DRAINING → CANCELLING → FORCING → RELEASING, then sets `shutdown_event` so all TaskGroup siblings return.

**DI scope chain.** Three scope containers (`ProcessScope`, `ThreadScope`, `LoopScope`) are bootstrapped in sequence after `open_worker_deps`. They resolve declared dependencies for actors at dispatch time using `build_actor_scope`, which opens a per-invocation TRANSIENT scope. TRANSIENT teardown runs after each job regardless of outcome.

---

## Starting a worker

### Via the CLI

```shell
taskq worker --actors myapp.actors:registry
```

See [cli.md](cli.md) for the full option reference. The `--actors` argument is required. All other settings load from environment variables or `.env` files.

### Programmatically via `worker_main()`

`worker_main` is the production entry point. It sets up logging, starts an `asyncio.Runner`, and calls `_main` which wires the full TaskGroup.

```python no-exec — not executed: continues the user-local module the guide is building
from taskq.settings import WorkerSettings
from taskq.worker import worker_main
from myapp.actors import registry

settings = WorkerSettings.load()
exit_code = worker_main(settings, actor_registry=registry)
```

`actor_registry` must be a `Mapping[str, ActorRef]`. Passing `actor_registry=None` runs stub consumers only; production code must always pass a registry.

`WorkerSettings.load()` reads all `TASKQ_*` environment variables and applies DSN fallback and invariant validation. Always construct settings through `load()` or `load_from_dict()`, never via the constructor directly, because `post_load()` must run.

`worker_main` returns an `int` exit code (0 on clean shutdown). In a container entrypoint:

```python no-exec — not executed: continues the user-local module the guide is building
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

**The entrypoint-side drain-verdict guard.** Left at its default (`False`), `worker_main` does not touch the host's SIGTERM disposition or signal mask: an ignored disposition is process-global and inherited, so one that leaked from the worker loop would land in every process the host forks afterwards (a proven `-9`-class CI failure). The trade is that between the worker returning and the entrypoint's own exit, a redundant stop-signal — from a supervisor that has not yet noticed the drain finished — would be delivered by the *default* disposition and kill the process with `-15`, replacing the drain's exit code the same way a SIGKILL would.

`ignore_sigterm_on_exit=True` closes that window for a *dedicated worker process*: SIGTERM is blocked across the event loop's teardown, set to `SIG_IGN` once the loop is closed (which discards any pending blocked signal), and then unblocked. For a process with no other live threads at exit, nothing between `worker_main` returning and `sys.exit` can then kill it. The scope matters: POSIX signal masks are per-thread while the disposition is process-global, so a straggler non-main thread that does not block SIGTERM can still take a process-directed signal in the window where `asyncio` has reset `SIG_DFL` and before `SIG_IGN` is installed. Set it only from an entrypoint whose remaining work after the worker returns is bounded teardown and exit — flushing a profiler dump, closing a caller-owned pool, calling `sys.exit`. A caller that keeps running, or forks children afterwards, must leave it `False`: an ignored disposition survives `exec`, so a child spawned later would ignore its own SIGTERM.

The guard needs the main thread: the disposition is process-global and `signal.signal` raises elsewhere, while the mask is per-thread and covers the main thread's close transition. Called from a worker thread it cannot install the disposition. `worker_main_async` takes the same flag, with the guard covering its handover back to the caller's loop: the worker's own SIGTERM handler is removed and `SIG_IGN` installed, so the caller's later `loop.close()` finds no handler to reset.

`SIGINT` is untouched everywhere; its `KeyboardInterrupt` contract stays live throughout.

### Embedded in your own loop (`worker_main_async`)

`worker_main_async` is the same worker with the loop taken from the caller: it
awaits the full bootstrap and run on the loop that is already running, so an
application can build loop-bound dependencies (asyncpg pools) and its actors
first. Same parameters (plus the `ready_event` signal below) and same exit
codes as `worker_main`.

When you launch it as a background task, pass `ready_event` to learn when
startup finished: pools open, the `workers` row registered, actor and queue
capacity synced, rate limits and reservations synced, crons converged, the
isolated process pool warmed, health/metrics listener startup finished (when
health is enabled), and every long-lived sibling task spawned. The event is
raised synchronously at that boundary, before the worker parks on its shutdown
event. It does not promise
that a heartbeat has landed, so `/ready` may still answer `503` for a beat;
`/live` answers as soon as the listener is serving.

A startup that raises before the live loop never raises the event, so wait on
the event and the worker task together with
`asyncio.wait(..., return_when=asyncio.FIRST_COMPLETED)`: the failure then
arrives as the task's own exception instead of a wait that outlives its
timeout. The [testing guide](testing.md#embedded-worker-readiness) carries the
full pattern and its teardown.

`ready_event` is deliberately absent from `worker_main`: the synchronous
wrapper owns its loop and returns only once the worker has stopped, so it has
no live-loop readiness handoff to offer its caller.

### Host-managed logging (`configure_logging=False`)

Both `worker_main` and `worker_main_async` default to `configure_logging=True`, calling `taskq.obs.setup_logging()` with `settings.log_level`, `settings.log_format`, and `settings.log_events_level`. Services that configure `structlog` and stdlib root handlers themselves should pass `configure_logging=False`: TaskQ leaves the host's `structlog` chain, `logging.root.handlers`, and `logging.root.level` untouched while still applying `TASKQ_LOG_LEVEL` to `logging.getLogger("taskq")` and `TASKQ_LOG_EVENTS_LEVEL` via `taskq.obs.set_events_level()`. Include `taskq.obs.events_level_filter` in your processor list (or call `taskq.obs.install_events_level_filter()` once at worker bootstrap) to wire event-stream filtering. See [Structured logging — embedding in a host that owns logging](observability.md#embedding-taskq-in-a-host-that-owns-logging) for full details and caveats.

---

## Actor registry

The worker accepts actors as either a `Mapping[str, ActorRef]` (keys are actor names) or an `Iterable[ActorRef]` (names are read from `ActorRef.name`).

**Defining actors in a module:**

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


# Iterable form: pass the ActorRef objects directly
registry = [send_email]

# Mapping form: keyed by actor name
registry_map: dict[str, object] = {"send_email": send_email}
```

**CLI invocation using the iterable form:**

```shell
taskq worker --actors myapp.actors:registry
```

**CLI invocation using the mapping form:**

```shell
taskq worker --actors myapp.actors:registry_map
```

The `module:attr` string must resolve to a `Mapping[str, ActorRef]` or an `Iterable[ActorRef]` at import time. If the attribute is neither, the CLI prints an error and exits with code 1.

**Generator registries are unsafe.** The attribute resolved from `MODULE:ATTR` must be a reusable `Mapping` or a `list`/`tuple` of `ActorRef`, not a generator or other one-shot iterable. The CLI iterates the resolved object twice during type-checking: the first pass exhausts a generator, and the second pass sees an empty sequence and silently builds an empty registry, causing all dispatched jobs to be dropped with `dispatch-actor-not-found` errors.

See [actors.md](actors.md) for the full `@actor` decorator reference.

---

## Queue selection

Each worker consumes from one or more named queues. The queue list can be set three ways (highest to lowest precedence):

1. `--queues` CLI flag (one flag per queue name)
2. `TASKQ_QUEUES` environment variable (comma-separated)
3. Default: `["default"]`

**Multiple queues per worker:**

```shell
taskq worker --actors myapp.actors:registry --queues default --queues priority --queues email
```

```shell
TASKQ_QUEUES=default,priority taskq worker --actors myapp.actors:registry
```

The `--queues` flag is a multi-value Typer option: pass it once per queue name. Do not pass a single comma-separated string to `--queues` on the command line; use the environment variable form for comma-separated input.

The dispatch CTE filters `jobs.queue = ANY($queues)`, so one worker process can consume from any subset of queues in a single polling round.

Actors declare which queue they target via `@actor(queue="...")`. A worker that does not include that queue in its `TASKQ_QUEUES` list will never pick up those jobs.

### Actors on unconsumed queues

An actor registered on a queue this worker does not consume is **stranded from this worker's perspective**: `enqueue` keeps succeeding (any client can insert into any queue), but this worker's dispatch CTE filters `jobs.queue = ANY($queues)` and will never claim those jobs. If no *other* worker consumes the queue either, the jobs sit `pending` forever with no error anywhere: the silent pile-up failure mode.

This is deliberately a warning, not a fatal error, because a split-queue topology is legitimate: one process consuming `["default"]` while another consumes `["cron"]` is a normal deployment shape. A single-worker deployment has no such excuse, so [`TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error`](#actor-queue-coverage) turns this observation into a refused boot. The check is judged against the **stored** `actor_config.queue` when a stored row already exists, the assignment `taskq actor-config move-queue` rewrites and the cron leader's fires follow, falling back to the `@actor(queue=...)` literal only for an actor with no stored row yet (this check runs before the row is seeded on a first-ever boot). A worker whose code literal has not yet caught up with a fleet-wide queue move is the normal state during a rolling deploy: the stored assignment already routes its work, so the coverage check judges that and stays quiet. At bootstrap, every worker whose registry contains an actor routed to a queue outside its own subscription logs one warning:

```
actors-on-unconsumed-queues  actors={"mailer": "email", "nightly": "cron"}  queues=["cron", "email"]  worker_queues=["default"]
```

The `note` field spells out the condition under which it is a real problem: only when no other worker consumes those queues.

How to detect and resolve stranding:

- **At startup**: the `actors-on-unconsumed-queues` warning names every affected actor, the queue that actually routes it (the stored assignment when one exists), and this worker's subscription, with the distinct unconsumed queue names in the `queues` field.
- **After the fact**: `taskq actor-config list` shows each registered actor's stored `queue` column; cross-check that every queue appearing there is consumed by *some* worker's `TASKQ_QUEUES` / `--queues`. The admin UI's Jobs page (`taskq ui serve`) shows pending jobs per queue and makes a growing backlog on one queue visible.
- **Fix**: either add the actor's queue to this worker (`TASKQ_QUEUES=default,cron` / repeat the `--queues` flag), or move the actor to a consumed queue with `taskq actor-config move-queue` and align its declaration (see [troubleshooting.md](troubleshooting.md), "Jobs stuck in `pending`").

### Worker consumes no queues

A second bootstrap warning covers the blunter misconfiguration: `TASKQ_QUEUES` resolving to an **empty list** (typically the variable set to an empty value; unset, it defaults to `["default"]`). The dispatch CTE then matches no queue at all, so this worker never claims a job, on any queue: every job meant for it sits `pending` forever unless another worker consumes the queue: the same silent pile-up as above, but for every queue at once. Unlike the warning above, no fleet legitimately runs a worker that consumes nothing, so there is no split-queue caveat to spell out. It fires once at bootstrap, with or without registered actors:

```
worker-consumes-no-queues  worker_queues=[]
```

**Fix:** set `TASKQ_QUEUES` (or pass `--queues` once per queue) to the queues this worker should consume. [`TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error`](#actor-queue-coverage) refuses the boot on this condition instead of warning.

### Queue dispatch modes

Each queue has a `mode` column in the `queues` table that controls how the dispatch CTE
orders candidates. The mode is resolved through the worker's 30-second queue-state cache, with one
indexed lookup on a cache miss. Queues not present in the table default to `strict_fifo`.

| Mode | Behaviour |
|---|---|
| `strict_fifo` (default) | Jobs are dispatched in priority-then-time order (`priority DESC, scheduled_at, id`). Every pending job competes freely: a deep queue of one actor can starve others if all candidates share high priority. |
| `round_robin` | **Per-actor lateral dispatch.** Jobs are interleaved by `fairness_key` cohort. Within a cohort, ordering is priority-then-time. Across cohorts, dispatch picks round-robin: one job from each fairness cohort per round. This prevents a deep queue of one tenant/actor from starving all others. |

**When to use `round_robin`:**
- Multi-tenant queues where one busy tenant's backlog must not block others.
- Queues with distinct fairness cohorts (e.g. per-customer processing).
- Any scenario where strict FIFO would cause head-of-line blocking across unrelated
  work streams.

**Setting a queue's mode:**

```bash
taskq queues set-mode multi round_robin
```

The change takes effect within the queue-mode cache's 30 s TTL: no worker
restart needed (dispatch serves queue modes from a per-worker TTL cache; the
process running `set-mode` invalidates its own caches immediately, and each
worker picks the flip up on its next cache refill). Queues with no
row default to `strict_fifo`, and nothing in TaskQ creates rows, so a queue is
`strict_fifo` until you run this command.

!!! danger "`round_robin` alone does nothing: it needs `fairness_key` on the jobs"
    Setting a queue's mode is only **half** the change. Cohorts are formed by
    `fairness_key`, and the dispatch CTE partitions on
    `COALESCE(fairness_key, '__null__')`, so jobs enqueued without one all
    collapse into a **single** `__null__` cohort. Round-robin across one cohort
    is exactly priority-then-time order: a `round_robin` queue where nothing
    sets a `fairness_key` behaves **identically to `strict_fifo`**.

    The one producer that stamps by itself is the workflow engine: every
    claimable workflow row (static steps, fork/emit children, join nodes,
    outbox-drained consumers) is born with its run's `flow_id` as the
    `fairness_key`, so workflow runs each get their own cohort on a
    `round_robin` queue and interleave with each other and with any
    vanilla keyed jobs. Vanilla `enqueue` calls still need the explicit
    argument.

    Nothing stops the queue reporting `round_robin` while the starvation you
    set out to fix continues unchanged, so the worker warns for you: a claim on
    a `round_robin` queue whose row carries no `fairness_key` logs
    `queue-round-robin-unkeyed-claims` at most once per queue per window, and a
    key sent to a `strict_fifo` queue logs
    `queue-fairness-key-ignored-on-strict-fifo` the same way. Neither line
    carries the key itself.

    The key is an **enqueue-time** argument; there is no actor-level
    declaration, so fixing starvation means changing the *producer*, not just
    the queue:

    ```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
    # Without fairness_key, set-mode round_robin is inert.
    await client.enqueue(process_doc, payload, fairness_key=payload.tenant_id)
    ```

    Verify cohorts actually exist before trusting the mode:

    ```sql
    SELECT coalesce(fairness_key, '__null__') AS cohort, count(*)
    FROM {schema}.jobs
    WHERE queue = 'multi' AND status = 'pending'
    GROUP BY 1 ORDER BY 2 DESC;
    ```

    One `__null__` row is the fingerprint of an inert `round_robin` queue.

**`fairness_key` and `round_robin`:** `fairness_key` is an enqueue-time
argument (`JobsClient.enqueue(..., fairness_key=...)`); there is no actor-level
declaration, and the key travels on each job's row. The key only
affects dispatch on a `round_robin` queue; on the default `strict_fifo` it is stored
and ignored. See [jobs-clients.md](jobs-clients.md) for the `fairness_key` enqueue
parameter.

**Per-tenant budgets:** a `round_robin` queue can also carry a per-partition
concurrency budget (`queues.max_concurrent_per_key`), which bounds one fairness
key's in-flight jobs fleet-wide. The claim-time damper keeps a saturated tenant's
rows out of the fleet's consumer slots while its neighbours keep flowing; see
[rate-limiting.md: Per-partition concurrency budget](rate-limiting.md#per-partition-concurrency-budget)
for the cap lifecycle, the `__null__` coalescing rule, the inspection commands
and the two footgun warnings.

**`dispatch_oversample`:** The dispatch CTE gathers `residual × oversample` candidates
per actor in the LATERAL subquery. `residual` is the actor's remaining concurrency
capacity. The `oversample` multiplier (default `2`, env `TASKQ_DISPATCH_OVERSAMPLE`)
absorbs identity-key collisions and multi-producer contention without reducing dispatch
yield. Set to `1` when no `identity_key` is used and single-producer deployment.

The candidate window also bounds how far one dispatch round can slide past rows locked
by concurrent dispatchers: `oversample` dispatchers polling the same (actor, queue) can
hold the whole window at once, and a round that finds its whole window locked expands
the window geometrically (up to 8×) while claimable rows remain. The expansion covers
transient oversubscription; size `oversample` at or above the number of dispatchers
that routinely poll the same actor+queue so the steady state never pays the expansion
round trip.

---

## Concurrency model

TaskQ limits concurrency at **four independent scopes**. They compose: a job
must satisfy all four, and they are not substitutes for one another. Reaching
for the wrong one is the most common configuration mistake in production.

| Layer | Knob | Scope | Strict? | Change takes effect |
|---|---|---|---|---|
| **Process** | `TASKQ_MAX_CONCURRENCY` | One worker process | Per-process only | Worker restart |
| **Queue** | `queues.max_concurrent` (`taskq queues set-max-concurrent`) | Fleet-wide, per queue | **Yes** (leased slots) | Immediately - the queue-control notification re-reads the cap fleet-wide, and the slot rows bind even an unrefreshed worker |
| **Actor** | `actor_config.max_concurrent` (`taskq actor-config set`) | Fleet-wide, per actor | **No** (best-effort) | Next dispatch cycle |
| **Resource** | `@actor(reservations=[...])` ([`ConcurrencyReservation`](rate-limiting.md#concurrencyreservation)) | Fleet-wide, per named slot bucket | **Yes** (leased slots) | Worker restart |

Total fleet concurrency for an actor is bounded by the *lowest* of these that
applies. Note the process layer multiplies: `TASKQ_MAX_CONCURRENCY=8` across 5
replicas is up to 40 concurrent jobs before any fleet-wide cap applies.

### Finding the layer that actually binds

Raising a cap and observing no change means you raised a layer that was not the
binding one. Because the effective limit is the minimum across four scopes
configured in four different places, the binding layer is usually the one you
are not looking at:

| You raised | It had no effect because | Check |
|---|---|---|
| `@actor(max_concurrent=...)` in code | Capacity fields are **seed-only** — a stored `actor_config` row wins and the literal is logged at `actor-config-capacity-override` (info level) | `taskq actor-config list` |
| `actor_config.max_concurrent` via the CLI | The queue cap or a reservation is lower, or the process bound is | the queue's `max_concurrent`; `TASKQ_MAX_CONCURRENCY` per pod |
| A queue cap | Queue caps are read **at worker startup** | restart the workers |
| `TASKQ_MAX_CONCURRENCY` in the image | The deployed environment still carries the old value, or a workgroup child overrides it | the container's actual env; the workgroup TOML |

Two mechanisms in that table deserve stating plainly, because both make a code
change invisible at runtime:

**An image deploy does not update container environment variables.** A changed
default in code and the value the deployment actually sets are two different
facts, and nothing reconciles them. A fleet can run for months on a
`TASKQ_MAX_CONCURRENCY` nobody has looked at since it was first set, while the
repository's default says something else entirely. Verify concurrency against
the running container's environment (or the manifest that sets it), never
against the code.

**A workgroup child's concurrency comes from the TOML, not the environment.**
The supervisor passes `--max-concurrency` on each child's command line from
`[[workers]] max_concurrency` (default `8`, with a `[defaults]` fallback), and
that flag overwrites the setting after the environment is loaded. So
`TASKQ_MAX_CONCURRENCY` set on a workgroup pod is **ignored by every child** —
raising it changes nothing at all. Tune workgroup concurrency in the TOML and
restart the supervisor; see [workgroups.md](workgroups.md#configuration).

### Which one do I want?

- **"This one actor must never run in parallel with itself."**: a
  `ConcurrencyReservation` with `slots=1`, declared via
  `@actor(reservations=[...])`. This is the only real mutex. See
  [Choosing a concurrency control](actors.md#choosing-a-concurrency-control).
- **"This one actor should not hog the fleet."**:
  `taskq actor-config set <actor> --max-concurrent N`. Best-effort is fine here;
  you want a damper, not a guarantee.
- **"At most N jobs from this queue, fleet-wide, whatever publishes to it."**:
  `taskq queues set-max-concurrent <queue> --max-concurrent N`.
- **"How much work should one pod do at once?"**: `TASKQ_MAX_CONCURRENCY`,
  sized against the pod's CPU/memory and pool sizes.

!!! danger "Never size a queue for its narrowest actor"
    A queue cap bounds a whole tier and cannot distinguish a thread-unsafe
    native call from an HTTP round-trip. Setting a queue's cap to `1` to protect
    one unsafe actor serializes **every other actor on that queue**; a fleet
    that looks correctly configured, reports healthy, and produces almost
    nothing. The symptom is low throughput with idle workers and a growing
    `pending` backlog on one queue only.

    Put the constraint where the constraint actually is: a reservation on the
    offending actor, or move it to its own queue.

### Process-level bound

`max_concurrency` (default `8`, env `TASKQ_MAX_CONCURRENCY`) is the upper bound on simultaneously executing jobs; and, since the producer sizes every claim by the slots genuinely free (`local_queue` capacity minus queued rows minus actively running jobs), also the upper bound on rows this worker holds **locked** at once. A worker whose consumers are all busy claims nothing further: its next claim fires the moment a job finishes (the consumer wakes the producer at the deregister that frees the slot), not on the next poll tick. The transient window between a consumer taking a row from the queue and registering it in the active-jobs registry is one scheduler step wide, so a claim can overshoot the free-slot count by at most the consumer count for that instant.

The trade this makes: exact slot accounting gives up local prefetch's hiding of one dispatch round trip for sub-millisecond actors (the producer claiming a fresh batch while the last one was still executing). A finished row's replacement claim waits for the accounting to settle, bounded by the same-tick deregister wake, not a poll interval. The win is that a busy worker never locks up 2× `max_concurrency` rows (double the crash-reclaim exposure, and pending work locked behind long jobs while peer workers idle).

`worker_pool_size` is derived automatically:

```
worker_pool_size = int(max_concurrency * 1.5)
```

The 1.5 factor provides headroom for terminal writes that occur just after a job finishes while the slot is being recycled. This pool is used for worker-path Postgres writes (`mark_succeeded`, `mark_failed_or_retry`, `mark_cancelled`, `mark_abandoned`). It may route through PgBouncer in transaction mode; see [PgBouncer compatibility](#pgbouncer-compatibility).

When a LOOP-scope `asyncpg.Connection` is registered and `max_concurrency > 1`, the setting also sizes a fourth pool: the per-slot transaction pool (`max_concurrency + 1` direct connections, fully warmed at boot) that carries every per-job transaction: the actor's own writes (the actor receives its slot connection by injection), the terminal write, and transactional sub-enqueues. It is always dialed on the direct DSN (a transaction-mode pooler would break every transaction boundary) and worker-internal: there is deliberately no `WorkerConnections` slot for it, and a worker that cannot open it fails to boot. Its *authentication* follows the worker's three Postgres pool roles (`dispatcher`, `heartbeat`, `worker`; `build_worker_connections()` wires all five roles uniformly): the pool uses the one `PgCredentialProvider` those pool-role factories declare (or an explicit `pg_credential_provider=` to `worker_main`, which wins), and running that same provider it also rebuilds on the one `ReloadSchedule` they share. A provider declared only on `notify_conn_factory` or `leader_conn_factory` leaves the slot pool on the direct DSN. Without a provider it uses the direct DSN; `slot_pool_own_credentials` fires at boot when caller-supplied pools expose no provider to adopt or the pool-role factories disagree, and only when this per-slot path is active. See [managed-identities.md](managed-identities.md#worker-workerconnections).

#### Session state on slot connections

At `max_concurrency = 1` the actor runs on the registered connection itself, so everything configured on it applies by construction. Above that the actor runs on a slot connection. Before it builds the pool, the worker reads the registered connection's **live session state** (its `search_path` and its `role`) and opens every slot connection with those values as startup settings. Unqualified table references and RLS-driving roles therefore resolve identically at every concurrency, whether the application set them with a connect keyword, from an `init` hook, or with a plain `SET` after connecting. The worker logs `slot_pool_inherits_registered_session` naming what it carried across; if a value cannot be read it logs `slot-pool-registered-session-unreadable` at WARN rather than falling back silently.

Reading before the build is what keeps the pool warm: the slot connections are opened during the build, so state applied afterwards would reach only connections re-established lazily on first acquire, putting connection establishment, and a managed-identity credential fetch, back into the dispatch path. It is also what makes the state survive a SIGHUP credential rotation, which rebuilds the pool from the same factory.

**Type codecs and init hooks carry only through a hook-declaring registration.** A codec registered on a live connection with `set_type_codec` is stored inside the driver's per-connection state, which exposes no way to read it back, so what the worker can replay onto slot connections depends on how the LOOP-scope connection was registered:

* **Registered through a factory that declares its init hook, carried.** Register the connection with `register_factory(asyncpg.Connection, Scope.LOOP, ...)`, where the factory is wrapped in `taskq.connections.with_connection_init(factory, init)` (for a hand-rolled or plain-DSN factory) or built by `taskq.auth.make_dedicated_conn_factory(..., setup=...)` (for a credential-provider deployment; the factory applies `setup` to the fresh connection itself, `asyncpg.connect` takes no `setup` parameter). The worker reads the declared hook off the registration and installs it as the slot pool's `init`, so every slot connection runs the same per-connection setup and decodes identically at every concurrency. The boot log records it as `slot_pool_inherits_registered_session` with `init_hook=true`.
* **Registered as a raw, already-built connection, not carried, and warned.** `register_value(asyncpg.Connection, Scope.LOOP, conn)` hands the worker a finished connection whose codecs and hooks are sealed inside the driver; there is nothing to read back and nothing to replay. When the per-slot pool activates on such a registration the worker logs `slot_pool_registered_setup_not_inherited` at WARN, naming this boundary and the factory channel above. The slot connections still work, but a query relying on such a codec returns the driver's default representation (e.g. raw strings for `json`), not the application's decoded form, and only this warning says so. At `max_concurrency = 1` the actor runs on the registered connection itself, so the codec is present there and absent above it.

Either way, the session-state read-back (`search_path`, `role`) applies independently of the codec channel.

`dispatcher_pool_size` (default `4`) and `heartbeat_pool_size` (default `4`) are independent pools; both always use the direct DSN.

The worker spawns exactly `max_concurrency` consumer loop coroutines. They are cooperatively concurrent (asyncio, not threads). CPU-bound work should be offloaded to a thread pool executor via `asyncio.get_running_loop().run_in_executor`.

For fleet-sizing math (connections per worker against `max_connections`, throughput per process) see [ops.md: Sizing](ops.md#4-sizing-workers-and-postgres-connections).

### Per-queue capacity budgets (reserved slots and elastic weights)

When a single worker process subscribes to multiple queues (`TASKQ_QUEUES=critical,default,bulk`), a deep backlog on one queue can consume every local slot unless the worker enforces per-queue capacity budgets.

Two optional mapping settings divide `max_concurrency` ($C$) into a **reserved tranche** ($R = \sum r_q$) and a shared **elastic pool** ($E = C - R$):

- `TASKQ_QUEUE_CONCURRENCY_RESERVED` (`dict[str, int]`, JSON object in env): non-borrowable per-queue slot reservations. Reserved slots for queue `q` are dedicated strictly to `q` — idle reserved slots are **never borrowed** by other queues, so urgent work always finds free capacity immediately.
- `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` (`dict[str, int]`, JSON object in env): integer deficit round-robin (DRR) weights governing how the shared elastic pool $E$ is split across subscribed queues. Subscribed queues omitted from sparse weights default to weight `1`.

Both maps default to `{}`. When both are empty, budgeted dispatch is disabled and the worker runs the standard multi-queue dispatch path with zero overhead.

**Validation rules** (enforced at worker `WorkerSettings` load, `taskq worker` CLI startup, and `taskq workgroup validate`; non-worker commands — `taskq doctor`, `taskq migrate up`/`disable-hypertables`, `taskq health`, and the workgroup supervisor's own health-pool and shutdown-grace settings loads — exclude both worker-only capacity maps from their settings load so shared deployment environments do not block commands that never run a worker):

- Every map key must be a valid, subscribed queue name, and budgeted mode requires unique `queues` entries.
- Duplicate JSON object keys in environment or CLI values are rejected.
- Every reserved count and weight must be a non-boolean integer `>= 1`.
- `sum(reserved.values()) <= max_concurrency`.
- When `E == 0` (`sum(reserved.values()) == max_concurrency`), every subscribed queue must carry a reservation and explicit non-empty `queue_concurrency_weights` is rejected as inert.

**Dispatch and fairness semantics:**

- **Single-checkout `O(|Q|)` budgeted dispatch:** Each producer round acquires at most one dispatcher-pool connection and executes bounded independent autocommit per-queue claims on that connection.
- **Two-pass work-conserving elastic redistribution:** Pass 1 grants each queue its remaining reserved slots plus its pure-Python DRR share of `elastic_free`. Any elastic slots left unused by queues that returned short (never idle reserved slots) are redistributed across queues that did not return short in Pass 1 in at most one bounded Pass-2 claim on the same connection. If Pass 2 also returns short while unprobed eligible queues and free capacity remain, the producer schedules immediate follow-up rounds; consecutive zero-claim follow-up rounds track which queues have already been probed empty and stop as soon as every eligible queue has been checked (at most `len(queues)` rounds), then park on the normal wake/poll wait.
- **Claim-time routing occupancy:** Local slot occupancy is tracked by each job's claim-time routing queue (`claimed_routing_queue or queue`), so re-pended jobs whose actor moved via `taskq actor-config move-queue` are charged to the queue that actually dispatched them.
- **Coexistence with strict fleet caps:** Worker-local budgets compose with fleet-wide `queues.max_concurrent` leased slots. When a capacity policy is configured, the worker logs `worker-queue-capacity-configured` at boot with the resolved policy (`C`, `R`, `E`) and emits a zero-extra-query warning if a queue reserves more local slots than its stored fleet cap:
  - `worker-queue-reserved-exceeds-fleet-cap`: a queue reserves more local slots than its stored fleet-wide `queues.max_concurrent` cap (surplus reserved slots cannot be used or borrowed).

---

## Dispatch sequence

Each consumer loop iteration follows this sequence:

1. **Dequeue from local queue.** The consumer races `local_queue.get()` against `shutdown_event.wait()`. On shutdown win, the consumer returns cleanly.

2. **Actor lookup.** The job's `actor` field is looked up in `actor_registry`. If not found, logs `dispatch-actor-not-found` and releases the claim with `outcome="released"`, `released_reason="actor-not-found"` and a short (10 s) snooze: the row goes back to `scheduled` **without** consuming an attempt or incrementing `snooze_count`, so a worker whose registry does have the actor can claim it when that delay expires, while the stranded-jobs detector surfaces the misconfiguration. It is not deliberately left `running` waiting for the lease to expire.

3. **Payload validation.** `actor_ref.payload_type.model_validate(job.payload)` validates the raw JSONB dict against the declared Pydantic model. A `PayloadValidationError` is non-retryable and immediately fails the job.

4. **DI scope resolution.** `build_actor_scope` opens a TRANSIENT scope, resolves all `Annotated[T, Scope.X]` parameters declared by the actor handler, and returns them as `resolved.di_kwargs`.

5. **JobContext construction.** A `JobContext[P]` is built with the validated payload, a fresh `cancel_event`, the worker ID, attempt number, and an OTel consumer span linked to the producer span via `trace_id` / `span_id` from the job row.

6. **Rate-limit / reservation acquire.** If the actor declares `rate_limits` or `reservations` and a `RateLimitRegistry` is registered at LOOP scope, `acquire_for_actor` is called. On denial (`ReservationUnavailable`), the job is snoozed and the actor is not invoked.

7. **Actor invocation.** The actor function is called with `(payload, ctx, **di_kwargs)`. If a LOOP-scope `asyncpg.Connection` is registered, the invocation and `mark_succeeded_with_conn` are wrapped in a single transaction, making the job status update and any sub-enqueues transactional. On a single-slot worker (`TASKQ_MAX_CONCURRENCY=1`) that transaction runs on the registered LOOP-scope connection; at higher concurrency the worker opens a per-slot transaction pool, each job transacts on its own slot connection, and the actor receives that same slot connection by injection, so the actor's own writes join the transaction and concurrent slots never share a connection.

8. **Result / exception handling.** See [Retry and backoff](#retry-and-backoff). Terminal Postgres writes are owned through cancellation in two shapes: a write for a registered attempt is detached with `shield_with_retrieval` (an `asyncio.shield` that retrieves and logs the detached outcome), while the pre-registration release-and-cancel sequence - whose row has no registry entry yet, so the write is its only writer - is held to completion by `shield_until_complete` before the consumer's cancellation is re-raised. The hold, not the shield, is what keeps that write off a pool the teardown is about to close.

9. **TRANSIENT scope teardown.** Runs unconditionally after each invocation regardless of outcome.

10. **Rate-limit release.** `release_for_actor` is awaited directly in the `finally` block. Its shared 5-second cleanup envelope gives every handle one attempt, logs and counts each failure, and releases the remaining handles. A teardown cancellation is absorbed until those attempts finish and then re-raised, so the consumer cannot unwind into pool teardown while a detached release still needs the pool.

---

## Retry and backoff

Each actor carries a `RetryPolicy`. The default policy is:

```python no-exec — not executed: fragment, names bound by an earlier fence
RetryPolicy(
    kind="transient",
    max_attempts=3,
    backoff="exponential",
    base=timedelta(seconds=5),
    cap=timedelta(hours=1),
    jitter=0.2,
)
```

**Policy fields:**

| Field | Type | Default | Description |
|---|---|---|---|
| `kind` | `"transient" \| "indefinite" \| "non_retryable"` | `"transient"` | Retry strategy |
| `max_attempts` | `int` | `3` | Maximum attempts before failing (used by `transient`) |
| `time_budget` | `timedelta \| None` | `None` | Optional wall-clock deadline for `indefinite` retries; see below |
| `backoff` | `"exponential" \| "linear" \| "fixed"` | `"exponential"` | Delay formula |
| `base` | `timedelta` | `5s` | Base delay |
| `cap` | `timedelta` | `1h` | Per-attempt backoff ceiling |
| `jitter` | `float` | `0.2` | Multiplicative jitter fraction in `[0.0, 1.0]` |

**`time_budget` on indefinite retries.** When `kind="indefinite"` and `time_budget` is set, the enqueue path automatically computes `schedule_to_close = enqueue_time + time_budget`. Callers do not need to compute an absolute deadline themselves. See [retries.md](retries.md) for details.

**Policy kinds:**

| `kind` | Behavior |
|---|---|
| `transient` | Retries up to `max_attempts`. `attempt >= max_attempts` → `failed`. |
| `indefinite` | Retries until `schedule_to_close` deadline. `max_attempts` is ignored for the retry decision. |
| `non_retryable` | Never retried; any exception immediately fails the job. |

**Backoff formulas** (all capped at `min(policy.cap, max_retry_backoff)`):

| `backoff` | Formula |
|---|---|
| `exponential` | `base * 2^(attempt-1)` |
| `linear` | `base * attempt` |
| `fixed` | `base` |

After computing the raw delay, multiplicative jitter is applied: `delay = raw * uniform(1 - jitter, 1 + jitter)`. The default `jitter=0.2` gives ±20% variation.

**Global backoff ceiling:** `TASKQ_MAX_RETRY_BACKOFF` (default `24h`) is applied as `effective_cap = min(policy.cap, max_retry_backoff)`. This prevents a misconfigured `cap=timedelta(days=365)` from stranding jobs silently.

**Retry-delay floor:** every failure-retry, snooze, and non-consuming retry-after delay is floored at 1 second (`MIN_DEFERRAL_INTERVAL`), applied after the cap and — on the computed-curve path, the only one jittered — the jitter draw, so a sub-second `base` (or a zero `Retry-After`) cannot produce a zero-period claim/run/fail loop monopolising a worker slot; for a `cap` below 1 second the floor, not the cap, is the binding bound on the stamped delay. The exception is a **consuming** `RetryAfter` (`consume_budget=True`), which keeps its raw delay: an immediate consuming retry is a real execution, bounded by the budget it spends.

**Control-flow exceptions:**

- `Snooze(delay: timedelta)`: re-schedules the job with `mark_snoozed` and increments the row's `snooze_count` counter column. If `schedule_to_close` has passed, the job is failed with `DeadlineExceeded`.
- `RetryAfter(delay: timedelta, consume_budget: bool)`: re-schedules the job immediately. When `consume_budget=True`, the re-schedule counts against `max_attempts`. When `False`, it does not. Fails the job if `schedule_to_close` has passed or `max_attempts` is exhausted.

Both exceptions are raised from inside the actor body; they are not errors.

---

## Cancellation

Cancellation is a three-phase protocol coordinated between the API layer (which writes `cancel_phase` to Postgres) and the heartbeat loop (which polls it). The phases map to `CancelPhase` enum values:

| Phase | Value | Trigger | Worker action |
|---|---|---|---|
| `NONE` | 0 | n/a | Job running normally |
| `COOPERATIVE` | 1 | Cancel flag written by API | Sets `ctx.cancel_event`; the actor calls `ctx.check_cancelled()` (or otherwise raises `CancelledError`) to exit cooperatively |
| `FORCED` | 2 | `cancellation_grace_period` elapsed | Writes `cancel_phase=2` to Postgres, then calls `task.cancel()` |
| `ABANDON_PENDING` | 3 | `cleanup_grace_period` elapsed | Queues job for `mark_abandoned` after heartbeat transaction commits |

**Actor-side cooperative cancellation:**

```python no-exec — not executed: fragment, names bound by an earlier fence
@actor
async def long_running(payload: MyPayload, ctx: JobContext[MyPayload]) -> None:
    for chunk in chunks:
        # Raises CancelledError once a cancel is requested, which routes the
        # attempt to `cancelled`. Returning instead marks the job `succeeded`.
        ctx.check_cancelled()
        await process(chunk)
```

The `CancelController` protocol has two methods called by the heartbeat loop:

- `run_in_tx(conn)`: phases 1-3 eligibility check, runs inside the heartbeat transaction.
- `run_post_tx()`: drains the phase-3 abandonment queue after the transaction commits.

`run_post_tx` must always be called after `run_in_tx` on the same tick, even if `run_in_tx` raises. The heartbeat loop calls it unconditionally.

The consumer skips `mark_cancelled` when `cancel_phase >= 3` (ABANDON_PENDING), because `run_post_tx` owns that terminal write.

---

## Heartbeat and liveness

Every `heartbeat_interval` seconds (default `10.0`s, env `TASKQ_HEARTBEAT_INTERVAL`) the heartbeat loop:

1. Acquires a connection from `heartbeat_pool` with a `timeout=interval`.
2. Opens a transaction and executes its writes atomically: updates `workers.last_seen_at` (merging the tick's own metadata, e.g. the loop-stall tally), extends `jobs.lock_expires_at` by `lock_lease` (threshold-gated: only leases at or under the renewal threshold are rewritten, so a healthy beat stops paying a non-hot update per running row per tick), and extends `reservation_slots.lease_expires_at`. If that `workers` update matches zero rows the row was reaped while this process was alive (the staleness sweep crossed its grace, e.g. a stalled tick), and the tick restores it idempotently in the same transaction with the boot registration's own column list and metadata (`INSERT ... ON CONFLICT (id) DO NOTHING`; a concurrent restore by the election loop no-ops) and logs `worker-registration-restored` once the commit confirms. `maintenance_leader` is deliberately not written here: the election loop renews it, fenced on the term it holds, so an unfenced refresh from this loop could keep a lapsed holder's row un-takeable.
3. On ticks that owe job statements, runs the cancel-controller `run_in_tx` inside the same transaction.
4. After the transaction commits, publishes the tick's disowns and calls `run_post_tx`.

The `workers` liveness update runs on every beat. The job statements do not:
a worker holding nothing in memory (no registered job, claim intent, locally
queued row, or disowned row) and with no claim-side activity outstanding runs
only step 2's liveness write, skipping the lock/lease renewals, the claim-loss
reconcile, and the cancel poll. `WorkerDeps.job_dml_window` is what keeps a
beat full when the in-memory maps cannot say so: the producer holds it open
while a dispatch is in flight (its claim may commit before the reply) and arms
it when a round claims (a post-stop claim may never reach the local maps) or
raises (its claim may have committed with the response lost), the cancel
controller arms it while it still owns cancellations the
poll is the only writer for, and the loop arms it on its first beat and after
a failed one. It closes on the beat that runs the statements a full
`lock_lease` past the activity, which is the age the claim-loss reconcile's
`started_at` test needs.

`lock_lease` (default `60.0`s, env `TASKQ_LOCK_LEASE`) is the duration a job's lock remains valid without a heartbeat. The invariant `lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) * (heartbeat_interval + heartbeat_command_timeout)` is enforced at startup and prevents the recovery sweep from reclaiming locks on a live worker that experienced transient heartbeat delays: the lease must outlive the worst coherent failed-beat cascade to the heartbeat's isolate decision, including the command timeout a contended beat can burn and the last good beat's tail. At the defaults that floor is 58s against the 60s lease.

**Everything that must fit inside the lock lease — the three invariants in one place.** The quick start pins the first; boot validation enforces all three (surfacing as `MultipleValidationErrors` at worker boot). Size `TASKQ_LOCK_LEASE` once, against all of them:

| the invariant | the formula | the default arithmetic | what breaks if violated |
| --- | --- | --- | --- |
| the failed-beat cascade | `lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) × (heartbeat_interval + heartbeat_command_timeout)` | 58s vs 60s | the reclaim sweep takes a live worker's locks during transient heartbeat delays (double dispatch of running jobs) |
| the cancellation/cleanup graces | `cancellation_grace_period + cleanup_grace_period < lock_lease` | 30 + 10 = 40s vs 60s | a cancelling job's graceful unwind outlives the lease — the reclaim sweep re-dispatches a job whose cancel is still unwinding |
| the watchdog lag budget | `watchdog_loop_lag_budget + heartbeat_interval < lock_lease` | 30 + 10 = 40s vs 60s | a stalled event loop's leases outlive the loop's own death detection — a wedged loop looks alive past its lease |

Two more lease relationships surface as startup WARNINGS rather than validations (the release park's cap and the exit tail, see [graceful shutdown](#graceful-shutdown)); the three above are the hard boot refusals.

If `heartbeat_pool.acquire()` times out, raises a connection error, `run_in_tx` raises an `OSError`, or the tick fails with any other unexpected (non-transient) error, `heartbeat_failures` is incremented. The transient and unexpected arms share one ledger: the same counter, the same `heartbeat_consecutive_failures` gauge, the same miss record, the same halfway early warning, and the same threshold. Only a fully successful tick resets the count. This is deliberate: a persistent non-transient fault (a revoked `UPDATE` grant, a driver contract violation) fails every tick exactly as a dead Postgres does, and an unexpected error that only logged while the counter stayed at zero would tick forever on a worker that looks healthy (green `/ready`, gauge pinned at 0) while its locks expire underneath every running job. The heartbeat loop deliberately does not use `UnexpectedLoopErrorGuard`, the leader loops' backstop: the guard's contract is deliberately fatal (re-raise into the TaskGroup, recover by lease expiry), while `isolate_self` proactively transitions the running rows before signalling shutdown, and the lease arithmetic (`lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) * (heartbeat_interval + heartbeat_command_timeout)`) is sized against this one threshold. When `heartbeat_failures > max_heartbeat_failures` (default `3`), `isolate_self` is called:

1. On entry, stops the producer and arms the leader runtime's stop signal (`shutdown_start_event`), so the election loop parks immediately - no election attempts, renewals, or `workers`-row re-inserts while the isolation runs, and a held lease is handed over (the fenced resign) rather than carried through the unwind. The shutdown timestamps the orchestrator owns stay unset.
2. Opens a fresh direct connection (bypassing `heartbeat_pool`, which may be exhausted).
3. In a transaction, reads all `running` jobs owned by this worker.
4. For each job: transitions retryable jobs to `pending` (scheduled on the row's deterministic reclaim backoff, ≈5s at defaults) and non-retryable jobs to `crashed`. Writes an attempt record with `error_class=HeartbeatLost`.
5. Always sets `shutdown_event` so the process exits.

The isolate path writes the same reclaim event the leader's sweep writes (`reason='lock_expired'`, `cause='isolate_self'`), so heartbeat-loss reclaims reach the `Backend.poll_reclaim_events()` / `TaskQ.watch_reclaims()` feed exactly like sweep reclaims.

One residual to know about: locally-running sync actors are cancelled and joined bounded (`cancellation_grace_period + cleanup_grace_period` plus close slack), but a sync actor's thread cannot be interrupted, and one that outlives the join keeps its row out of the re-pend; when that consumer's unwinding never completes, the interrupt write never lands, so the row's release falls to the same lock-lease expiry backstop the sweep's reclaims rest on. The operator-facing contract for sync actors at shutdown is in [actors.md — Sync actors and shutdown](actors.md#sync-actors-and-shutdown).

---

## Leader election

Every worker competes for the row lease in `{schema}.maintenance_leader` on a dedicated direct connection (`leader_conn`). The holder writes `expires_at` from `TASKQ_LEADER_LEASE` and renews it every `heartbeat_interval`; a peer can claim the row once that instant has passed and the holder has been quiet for four heartbeat intervals. The row alone decides leadership in every state, so failover does not depend on the server reaping a dead connection.

After winning, the worker calls `pg_try_advisory_lock(hashtextextended($1, 0))` for `taskq:maintenance_leader:<schema>` (built by `taskq.constants.schema_lock_name`) as roll protection for older releases that understand only the lock. The courtesy lock is session-scoped, which is why `leader_conn` uses `pg_dsn_direct` rather than PgBouncer in transaction mode. A refused advisory lock does not cost or gate leadership; the row lease remains authoritative.

The elected leader:

- Claims and renews the `maintenance_leader` row (worker ID, elected timestamp, last-seen timestamp and expiry).
- Runs the maintenance sweep loop every `TASKQ_SWEEP_INTERVAL` (default 30 s): `reclaim_expired_locks` (sweep 1), `deadline_sweep` (sweep 2), and, when the backend supports them, `sweep_leaked_reservation_slots` (sweep 4), `sweep_expired_results`, `cleanup_stale_workers`, and `complete_stale_batches` (marks `active` batches with zero non-terminal child jobs as `complete`, the safety net for lost `apply_batch_terminal_outcome` hooks). Each event-writing sweep transitions at most one bounded batch per call (`TASKQ_EVENT_WRITER_BATCH_SIZE` rows, its own committed transaction with a server-side `statement_timeout`); a call that returns rows drains up to `TASKQ_SWEEP_DRAIN_BATCHES` batches per tick before leaving the remainder to the next tick; every batch commits, so a stopped drain keeps its progress. See [maintenance-sweeps.md](maintenance-sweeps.md) for the reasoning and the tuning knobs.
- Runs the scheduled-wake loop every 1 second, promoting due `scheduled` jobs to `pending` (`scheduled_at <= statement_timestamp()`: a STABLE bound so the partial index serves the scan) and issuing a `pg_notify` wake signal. One bounded batch per tick; a larger due backlog drains across the one-second ticks.
- Runs the cron loop every 1 second on a dedicated connection, firing due schedules under the schema-qualified cron advisory lock (`taskq:cron:<schema>`). One tick fires at most `TASKQ_CRON_TICK_LIMIT` schedules; a catch-up burst drains across successive ticks. Per-schedule failures (payload factory, missing actor) are isolated per schedule; an insert-level failure aborts the whole tick and the next one-second tick retries.
- Runs the **prune loop** (Sweep 5) once daily at `TASKQ_PRUNE_SCHEDULE_UTC` (default `03:00` UTC). Moves terminal jobs from `jobs` to `jobs_archive` after their per-status retention period has elapsed. After job pruning completes, `prune_old_batches` deletes completed batch rows past the same cutoff (see [Batch Subsystem](../architecture.md#batch-subsystem)). Acquires the schema-qualified advisory lock `taskq:prune:<schema>` to prevent concurrent runs across a rolling deploy.
- Runs the **archive expiry loop** (Sweep 6) once daily at `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC` (default `04:00` UTC, 1 hour after the prune). Hard-deletes rows from `jobs_archive` once their `expire_at` has passed. Acquires the schema-qualified advisory lock `taskq:archive_expiry:<schema>`.
- Runs the **stranded-jobs detector** (`_stranded_jobs_loop`) every 60 seconds: warns (does not delete or reassign) on all four `reason` classes — `pending`/`scheduled` jobs for an actor with no `actor_config` row (typically the actor was removed from the registry but jobs referencing it are still enqueued), `pending`/`scheduled` jobs whose effective routing queue no live worker serves, `stamp_unresolved`: rows carrying a dead `metadata.hold` stamp (the dispatch fence refuses every stamped row; the leader's hold-stamp reconcile clears it), and `workflow_root_missing`: workflow nodes whose own run has lost its `__flow__` root row (control-plane data corruption — no claim fence admits them, because no body can resolve without the root's stamp, and the run cannot progress; the runbook owns the restore-or-quarantine remedy).
- Samples queue depth and reservation slot counts every 15 seconds for OTel gauges. The **backlog detector** (`_backlog_detection_loop`, jobs-by-status and oldest-due-age gauges) is deliberately not leader-gated: every worker samples it, so the promotion-stall signature stays visible under the exact election failure it exists to expose.

A watchdog coroutine probes `leader_monitor_conn` (a second dedicated direct connection) every 5 seconds. On connection failure, the watchdog clears `is_leader` and closes the leader-owned connections, releasing the courtesy advisory lock. Another worker claims the row lease once it lapses; a graceful shutdown instead resigns the row at shutdown start so a peer can take over without waiting for the lease to lapse.

Non-leader workers re-attempt election every `heartbeat_interval` seconds.

### Dedicated-leader and least-privilege deployments

Two boolean switches decouple maintenance leadership and workflow sweeps from job-processing replicas:

- **`TASKQ_LEADER_ENABLED=false`** (default `true`): opts a worker out of leader election entirely. `open_worker_deps` does not open `leader_conn` (saving one dedicated direct Postgres connection per replica and avoiding `maintenance_leader` table access), the worker does not subscribe to the leadership wake channel, and `MaintenanceLeader.run()` logs `leader-election-disabled` and starts only the two worker-local loops: `leader.sweep` (which runs process-local keyed rate-limit/reservation eviction and pending reclaim drains while skipping all leader-gated sweeps) and `leader.backlog_detection`. Use this on high-replica job-processing fleets backed by a small dedicated maintenance deployment with `TASKQ_LEADER_ENABLED=true`, or when the worker's Postgres role does not hold grants on `maintenance_leader`. At least one worker per schema must keep `TASKQ_LEADER_ENABLED=true` so expired-lock reclaim, scheduled promotion, cron, and retention sweeps continue running.
- **`TASKQ_WORKFLOWS_ENABLED=false`** (default `true`): disables workflow-specific maintenance work on the leader without disabling core maintenance, and marks this replica ineligible to execute workflow bodies (bootstrap stamps `workers.metadata.workflow_execution=False` and logs `worker-workflows-disabled` at boot — visible on leaderless job-processing replicas too, where the leader's own `workflows-disabled` line never fires). The leader logs `workflows-disabled`, omits `leader.wf_emit_capacity` (never subscribing to `wf_emit_capacity` or querying `wf_emit_intent`), skips all workflow sweep arms in `_sweep_loop`, uses the core unguarded result-TTL query, and skips `WORKFLOW_PROGRESS_SQL` and run-hold sampling in `_queue_depth_loop` and `_reservation_slots_loop`. Use this when a deployment runs plain actors only and connects with a least-privilege Postgres role whose grants exclude the `wf_*` tables. Core retention/expiry maintenance then runs without the workflow-liveness holds; because every fully-migrated schema still carries the `wf_*` relations, the expiry sweep warns once per process (`expiry-workflow-hold-disabled`) and the prune once per invocation (`prune-workflow-holds-disabled`) when it detects them through the catalogs — those warnings name the state where disabled holds can drop rows live workflow runs still need, so a schema with active runs must keep the flag enabled. When `TASKQ_WORKFLOWS_ENABLED=true`, missing `wf_*` table privileges are never swallowed: they propagate through `UnexpectedLoopErrorGuard` so misconfigured grants fail loudly.

---

## Graceful shutdown

SIGTERM (or SIGINT) triggers `orchestrate_shutdown`. A second signal fast-advances CANCELLING → FORCING. A third signal calls `sys.exit(1)` while the worker's event loop is running (Kubernetes SIGKILL is the hard backstop). Once the worker has returned and an entrypoint passed `ignore_sigterm_on_exit=True`, the loop is closed and SIGTERM is ignored through the rest of the process's exit; SIGINT and SIGKILL are unaffected. A third signal sent while the tracked-actor reap gate is waiting exits through `sys.exit(1)`'s interpreter unwind, which joins the default executor like any join: a still-running actor thread is waited out, not killed. That shape is operator-forced, predates this design, and the two-legged promise below does not cover it.

**Phase sequence:**

| Phase | `shutdown_phase` value | Action |
|---|---|---|
| DRAINING | 1 | Sets `producer_stop_event`; calls `drain_local_queue_to_pending` to re-pend locked-but-not-started rows (the claim's attempt increment is refunded) |
| CANCELLING | 2 | Sets `cancel_event` on all in-flight jobs and stamps their cancel origin as the shutdown; waits up to `cancellation_grace_period` for cooperative exit |
| FORCING | 3 | Delivers the first and only cancellation to remaining jobs via `deliver_first_cancel` — first delivery only, never a second one that would interrupt a consumer already unwinding its terminal write — even when a job's `write_cancel_escalation` PG write fails; an entry already at `ABANDON_PENDING` belongs to the abandon drain. Also issues `write_cancel_escalation(phase=2)` per job, which lands only on rows already carrying an operator's cancel request (the row says who asked) |
| RELEASING | 4 | Releases still-running jobs back to the fleet via `mark_interrupted`; the spent attempt stands (no refund), one `interrupted` event, held `scheduled` behind the remaining `termination_grace_period` budget **plus the watchdog's exit tail** (the dump-interval lag before the deadline trip is observed, and the bounded metrics flush before `os._exit`); or `lock_lease` when the shutdown watchdog is disabled; jobs under an operator cancel are terminalised here with the operator's OWN verdict (`mark_cancelled`, forced - the same fenced write the unwinding consumer races), never `abandoned`; closes `leader_conn` (the row lease was already resigned at shutdown start) |

**DRAINING phase detail.** `drain_local_queue_to_pending` re-pends DB-level rows where `status='running' AND locked_by_worker` is this worker, excluding jobs with a live consumer. The claim stamps `started_at` at claim time, so the predicate cannot distinguish "claimed but unstarted" from "executing"; only this process's active-jobs registry can, which is what the exclusion reads. The producer loop repeats the same hand-back on its own exit, so a claim round that was in flight when the stop event landed is caught too. Rows the consumer loops took off the local queue before the stop signal are never dispatched past it.

**RELEASING phase detail.** The RELEASING phase releases rows whose actors never unwound, externally (not from the job's own task) via `mark_interrupted`: the row goes back to the fleet with the spent attempt standing (no refund; the attempt started executing), held unclaimable until this process is provably gone; so the fleet never has two live runners for one row. A job under an operator cancel is the exception: the release's `cancel_phase = 0` fence declines it and the operator's own verdict is written instead — the workflow engine's `cancelled` terminal for a workflow claim, and the fenced generic `mark_cancelled` for a vanilla row (a vanilla row may carry a user `metadata.flow_id` with no `step_key`, so the workflow seam's `NOT_WORKFLOW` answer falls back to that generic verdict rather than dropping the operator's cancel). RELEASING never writes `abandoned`. The job's asyncio task was already cancelled at FORCING; any pending shield calls in the consumer may or may not succeed.

**The release is held back until the actor has provably exited.** The consumer's own cancellation arm (not just the orchestrator's RELEASING pass) writes the release, and it no longer assumes the actor unwound with the await. An async actor has provably unwound by the time the `CancelledError` reaches the consumer, the row is released `pending`, claimable immediately. A sync `def` actor has not: `task.cancel()` cancels the await on the executor thread, never the thread, and the transactional path's `tx_task` unwinds its rollback asynchronously after the cancel. Both leave tracked handles on the job's context, and the consumer parks on them, bounded by the remaining termination budget minus the release write's own retry budget, then **capped by the lease** (`lock_lease - heartbeat_interval - write budget`; the heartbeat stops at `shutdown_event`, so the park must never outlive the lease the reclaim sweep reads), releasing `pending` (hold=0) only on a provable exit inside that window. An actor that outlives the window (an unbounded sync loop, say) is still released, never stranded: the hold is the rest of the process's exit window plus the watchdog's exit tail. A cancellation landing on the park (the TaskGroup teardown after RELEASING) ends the waiting, never the release.

**The exit the hold models is enforced, not hoped for.** "Until this process is provably gone" is true by construction, on both exits. The shutdown watchdog stays armed until every tracked actor handle is reaped: either the handle completes (the actor finished on its own; the remaining process lifetime is bounded pool closes, which touch no row), or the deadline trip fires and `os._exit` ends the process **with the still-running thread inside it**; the trip's reason says exactly that (`tracked-actor-outlived-teardown`, with the live handle count, so a dump is not misread as a loop stall). Without that gate the clean path disarmed the watchdog and then parked in the default executor's join (`THREAD_JOIN_TIMEOUT`, 300s) waiting for the very thread the hold assumed was gone: a released row became claimable while its actor still ran. The thread's post-release completion accomplishes nothing (its row was already released-with-hold; the fleet re-attempts the work), so ending an outlived attempt at the deadline loses nothing.

The exit tail exists because the deadline trip is not instantaneous: the watchdog checks the deadline once per `watchdog_dump_interval` (the final sleep is clipped to the deadline, so real check lag is loop jitter and the dump-interval term is margin) and then dumps stacks and joins a bounded (~2s) metrics flush before `os._exit`, so the process can be alive a few seconds past the deadline. A hold that ended at the bare deadline would leave exactly that window in which the released row is claimable while the dying process could still touch it. Residual: the stack render and the critical log write inside the trip have no bound of their own; the ~1s of slack in the tail is a heuristic, and a full stderr pipe under a slow Docker logging driver can outlive any fixed slack. Everything else in the tail is bounded; this one term is documented padding, and the cost of under-padding it is overlap only in the pathological-logger case.

**The platform-grace window.** What the platform does around SIGTERM must fit the worker's own timing, and it is a window, not a single number:

- **Floor**: the platform's SIGTERM→SIGKILL patience must exceed the shutdown phases or no release lands at all: at least `cancellation_grace_period + cleanup_grace_period` (40s at the defaults), and for a *clean* exit (not just the release write) `worst_case_shutdown_seconds` (87s at the base defaults: the graces plus the 42s bounded-close tail plus the 5s rate-limit cancellation-cleanup tail; workers hosting `@actor(isolate=True)` add `isolate_kill_grace + 2s` → 46s close tail and 91s worst case at the default 2s kill grace, so set `TASKQ_TERMINATION_GRACE_PERIOD=100` and platform grace `>= 110s` / `120s`). Kubernetes `terminationGracePeriodSeconds`, Docker `stop_grace_period`, and the workgroup's `supervisor.shutdown_grace` (default 100s, sized from that worst case plus margin, so a default workgroup lets a child's held release and clean exit land; a startup warning names the computed numbers when a configured grace falls below the release floor (40s) or the clean-exit floor (87s base)) are the three knobs that hold this end.
- **Ceiling**: matters only when `watchdog_enabled=false`: with no deadline trip to bound the process, the platform SIGKILL must land by `termination_grace_period + exit tail` (98s at the defaults) or a lingering executor thread can outlive a released row's hold. With the watchdog enabled there is no ceiling: the process polices its own exit, and a platform grace larger than the trip bound never engages.

The no-concurrent-run promise is scoped accordingly: it holds when the watchdog is enabled, or when the platform SIGKILL lands by `termination_grace_period + exit tail`.

**For sync-actor fleets** (plain `def` handlers, the only execution shape a deploy can never interrupt mid-body): give actors a cooperative stop by polling `ctx.should_abort()` in long loops so they exit inside the cancellation grace and get the immediate `pending` release; an actor that cannot check in still gets the held release, at the cost of the exit window's latency on every deploy it outlives, and its thread is ended at the deadline trip, by design, per the exit paragraph above. "Provably exited" is wrapper-level: threads or subprocesses the *actor itself* spawned are not proven gone (a subprocess outlives even `os._exit`); the guarantee is about TaskQ's own executor thread, not the actor's fan-out.

After RELEASING completes, `shutdown_event` is set and all TaskGroup siblings return.

**Timing constraints** (validated at startup):

```
cancellation_grace_period + cleanup_grace_period < termination_grace_period - 5.0
cancellation_grace_period + cleanup_grace_period < lock_lease
```

Defaults: `cancellation_grace_period=30.0`, `cleanup_grace_period=10.0`, `termination_grace_period=90.0`, `lock_lease=60.0`. The releasing hold additionally covers the watchdog's exit tail past the deadline (`watchdog_dump_interval` + ~2s flush + ~1s render slack ≈ 8s at the defaults): the process's own exit is enforced to that bound (see the exit paragraph above), so size the platform grace (`terminationGracePeriodSeconds` / `stop_grace_period`) from the same worst case, not from the hold. Two lease relationships are surfaced as startup warnings rather than validated: `lock_lease` below `termination - cancellation - cleanup + heartbeat` caps the release park short of the full budget (safe: the cap is what keeps the parked release write ahead of the lease reclaim, but interrupted sync actors release earlier with longer holds), and `lock_lease` below `termination - cancellation - cleanup + heartbeat + exit tail` (~68 vs 60 at the defaults) leaves a ~8s double-write-failure residue in which the reclaim sweep can take a disowned row before the deadline trip ends its actor.

---

## Health server

When `TASKQ_HEALTH_ENABLED=true` (the default), the worker binds a Unix-domain socket at `TASKQ_HEALTH_SOCKET_PATH` and serves HTTP endpoints over it: `/live`, `/ready`, `/metrics`, and the opt-in `/tasks` stack-dump endpoint (see below).

A worker booted with no explicit path — no `--health-socket-path`, no `TASKQ_HEALTH_SOCKET_PATH` in the process environment or `.env` — binds a **per-process default**, `/tmp/taskq_health_<pid>.sock`, so two co-located workers cannot collide on one path. The setting's fallback value remains the shared `/tmp/taskq_health.sock`; it applies only when the variable IS set. Because the `taskq health` CLI runs in its own process and reads the same cascade, point it at an unconfigured worker explicitly: set `TASKQ_HEALTH_SOCKET_PATH` to the path the worker logs at boot (`health-server-started`'s `socket_path`).

The Unix socket is not reachable via Kubernetes `httpGet` probes. Use `exec` probes:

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

For **standalone workers** (`taskq worker`) on platforms without exec probes (Azure Container Apps), or when an orchestrator or scraper should reach the worker over the network, set `TASKQ_HEALTH_PORT` to serve the same `/live`, `/ready`, and `/metrics` over TCP on `TASKQ_HEALTH_HOST` (default `0.0.0.0`, the pod-network address container probes need). On a standalone worker, the TCP listener is off unless the port is set, answers `/tasks` with `404` (the socket's filesystem permissions do not apply to a TCP port), and carries no token check: keep it pod-network-only. The two transports bind independently: a TCP port that cannot be bound refuses the worker's startup (`HealthTcpBindError`: the probes target that port), while a unix-socket collision (a live peer owns the path) costs the Unix listener alone; the TCP listener is still bound, so port-routed probes keep answering (`HealthUnixBindCollisionError`, the same `health-server-unavailable` WARN as when no port is set). With no `health_port` configured at all, the collision warns and boots with no listener, as it always has. The Prometheus scrape listener (`TASKQ_METRICS_PORT`, host `TASKQ_METRICS_HOST` falling back to `TASKQ_HEALTH_HOST`) is a separate, unauthenticated standalone-worker surface documented in [observability.md](observability.md#serving-the-metrics-the-prometheus-endpoint) and refuses startup on a bind failure the same way. In **`taskq workgroup` deployments**, child workers never bind TCP health ports (`--no-health-tcp`) and never inherit ambient `TASKQ_METRICS_PORT` or OTel Prometheus pull ports — instead, the supervisor owns the single token-gated aggregate TCP health listener (`[supervisor].health_port` / `TASKQ_HEALTH_PORT` + `TASKQ_HEALTH_TOKEN`), and Prometheus pull scraping requires explicit per-worker `[[workers]].metrics_port` entries or OTLP push; see [workgroups.md: Supervisor aggregate TCP health & child port isolation](workgroups.md#supervisor-aggregate-tcp-health-child-port-isolation). Full per-platform recipes: [deployment.md: Listener deployment recipes](deployment.md#listener-deployment-recipes).

**Endpoints:**

| Path | Success condition | Success response | Failure response |
|---|---|---|---|
| `GET /live` | Event loop responsive within 1.0s | `200 {"status":"ok"}` | `503 {"status":"unresponsive"}` |
| `GET /ready` | `shutdown_phase == NONE` and PG ping succeeds within `health_pg_ping_timeout` (the per-slot transaction pool is pinged too, when it exists) | `200 {"ready":true,...}` | `503 {"ready":false,...}` |
| `GET /metrics` | Always | `200` Prometheus text format | n/a |

The `/ready` response body includes:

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

`maintenance` is this process's view of its own sweep health: `degraded: true`
when any sweep's last success is more than three of its own intervals old
(`sweep_interval`, or the arm's own period when its setting names a cadence —
the step-cache prune runs hourly by default), or any sweep is running at the
reduced batch tier (the batch-size breaker latched).
It is deliberately **not** part of the 200/503 verdict: degraded means "up,
but sweeps are unhealthy", an operator signal in the body, not a probe
failure. `"no sweep has completed yet"` is the informational reason a process
that has never completed a sweep (fresh, or never leader) reports instead of
degraded. See [maintenance-sweeps.md](maintenance-sweeps.md#what-degradation-looks-like).

The `/metrics` response body:

```
# HELP taskq_active_jobs Currently in-flight jobs on this worker.
# TYPE taskq_active_jobs gauge
taskq_active_jobs 3
# HELP taskq_is_leader 1 if this worker holds the maintenance leader lock.
# TYPE taskq_is_leader gauge
taskq_is_leader 1
# HELP taskq_shutdown_phase Current shutdown phase enum value (0=NONE).
# TYPE taskq_shutdown_phase gauge
taskq_shutdown_phase 0
```

Probe these from a Kubernetes sidecar or `taskq health live` / `taskq health ready`. See [cli.md](cli.md) for the CLI commands.

---

## ActorConfig sync

At startup, after `register_worker`, the worker calls `sync_actor_config` for every registered actor. This writes (or updates) rows in `{schema}.actor_config`, and treats the row's fields as two different kinds of state:

- **Capacity fields** (`max_concurrent`, `max_pending`, `result_ttl`) follow `capacity_owner`:
  - Under the default **`capacity_owner="operator"`**, all three columns are **operator-owned**. The `@actor(...)` literal only *seeds* the value the first time a row is created for that actor (an omitted `max_concurrent` or `max_pending` seeds SQL `NULL`). On every subsequent startup, the stored value wins: a differing explicit literal is expected (an operator tuned it), is never an error, and is logged at info level as `actor-config-capacity-override`, while omitting `max_concurrent` or `max_pending` (`UNSET`) emits no drift log. The operator UPSERT omits these columns from `DO UPDATE SET`, so nothing a worker does at startup can clobber an operator's change.
  - Under the opt-in **`capacity_owner="code"`**, the startup UPSERT converges declared capacity on every boot and logs each change at WARNING (`actor-config-capacity-code-change`): `result_ttl` always converges to the code literal; an explicit `max_concurrent=N` / `max_pending=N` converges to `N`, an explicit `max_concurrent=None` / `max_pending=None` clears the stored column to SQL `NULL`, and omitting either cap (`UNSET`) leaves whatever is currently stored untouched with no drift log. Omitting a cap is how a code-owned actor hands that one knob back to the operator while the rest deploys by code.
  - **Omission and `None` are different declarations.** `@actor(max_concurrent=4)` is a declaration that converges; `@actor()` carries no declaration, so the stored cap survives every boot. Only the explicit `None` clears a column, which is why `taskq actor-config diff` renders an omitted `max_concurrent` as `literal=<unset>` and an explicit one as `literal=None`.
- **The queue assignment** is operator-owned the same way, moved by `taskq actor-config move-queue`, never by a boot. A registered literal that differs from the stored queue is the rolling-deploy window of a move (or a literal that has not followed the assignment yet): the worker logs `actor-config-queue-override` at WARNING and boots, and the UPSERT never writes the column back on conflict, so a stale-literal pod cannot undo the move. Set [`TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error`](#actor-queue-assignment-drift) to refuse that window instead, and follow [the drift-guarded rolling move](#rolling-an-actors-queue-with-the-drift-guard-on) when you do. The warning is louder than the capacity one on purpose: the cron leader's fires follow the stored queue while producers enqueue by their own literal, so a persistent mismatch means the fleet's two routing halves disagree; reconcile with `taskq actor-config move-queue` or by deploying the matching literal.
- **Metadata** still guards against real bugs (no operator surface can move it, so any mismatch is one) and behaves exactly as before:
  - **`force=False` (default):** a mismatch raises `ActorConfigDriftList` and the worker refuses to start. The CLI prints the drift details and instructs the operator to re-run with `--force-update-actor-config`.
  - **`force=True`:** logs `actor-config-drift-overwrite` at ERROR for each drifted field and overwrites the stored value.

The sync uses a transactional SELECT-then-UPSERT to prevent races between concurrent worker startups.

!!! danger "Consequence: under default `capacity_owner=\"operator\"`, `@actor(max_concurrent=...)` is seed-only on existing deployments"
    With the default `capacity_owner="operator"`, operator-owned means the
    decorator literal is read **only** when the row is first created. Editing
    `max_concurrent`, `max_pending` or `result_ttl` in code and deploying it
    changes nothing on any deployment where the actor has already booted once:
    the rollout succeeds, the code review passes, and dispatch keeps using the
    stored value. A row seeded before the argument existed holds `NULL`, which
    for `max_concurrent` means **uncapped**, so a "we capped it" change can
    leave every operator-owned actor running unbounded.

    Nothing fails. Under `capacity_owner="operator"`, the only signal is an
    info-level `actor-config-capacity-override` line per diverging actor at
    startup.

    Reconcile deliberately (or opt the actor into `capacity_owner="code"`):

    ```bash
    taskq actor-config diff                                # owner + code literal vs what is stored
    taskq actor-config set my_actor --max-concurrent 4     # effective next dispatch cycle
    ```

    If you want the decorator declaration to converge stored capacity on every
    worker boot, set `capacity_owner="code"` on `@actor(...)`: an explicit
    `max_concurrent=N` writes `N`, explicit `max_concurrent=None` clears it to
    SQL `NULL`, `result_ttl` always converges, explicit `max_pending=N` writes
    `N`, explicit `max_pending=None` clears stored `max_pending` to SQL `NULL`,
    and omitting `max_concurrent` or `max_pending` (`UNSET`) preserves whatever
    is currently stored without logging drift (converging mismatches log
    `actor-config-capacity-code-change` at WARNING). For operator-owned actors,
    `taskq actor-config set` is idempotent, so a deploy step or boot-time hook
    that applies your intended capacities is a safe way to reconcile them.
    Verify with `taskq actor-config list`; an unexpected `max_concurrent = NULL`
    is the fingerprint of this trap.

**`ActorConfigDriftList` wraps one `ActorConfigDriftError` per drifted *structural* field per actor.** A single startup check can produce multiple `ActorConfigDriftError` instances, one for each combination of actor × structural field that differs.

**Tuning capacity on a live deployment.** For operator-owned actors (where a worker restart leaves stored capacity untouched), or to apply an immediate live change before the next deploy, use `taskq actor-config set`:

```shell
taskq actor-config set checkout_charge --max-concurrent 20
taskq actor-config set checkout_charge --max-pending 5000
taskq actor-config get checkout_charge
taskq actor-config list
taskq actor-config diff --actors myapp.actors:registry
```

All three capacity fields take effect without a worker restart, through three different mechanisms:

- `max_concurrent`: the dispatch query re-reads `actor_config.max_concurrent` on every dispatch cycle. Effective immediately.
- `result_ttl`: the terminal-write UPDATE re-reads `actor_config.result_ttl` on every job completion. Effective immediately for jobs completing after the change.
- `max_pending`: every enqueue-side process (web apps, workers' sub-job enqueues) holds a TTL-bounded in-process snapshot of the table (`taskq/client/_capacity.py`) and refreshes it at most once per TTL (default 5s). Effective fleet-wide within seconds. The cache fails open: if the refresh query fails, enqueue falls back to the last good snapshot (or the code literal) and retries no sooner than the TTL, so a sick database never turns into a per-enqueue failing query storm. A process that cannot wait out the TTL — ops tooling that just rewrote a stored cap and must admit against it on its very next enqueue — drops the snapshot immediately with `JobsClient.invalidate_actor_capacity_cache()`; see [Client API](jobs-clients.md#invalidate_actor_capacity_cache).

Clearing a field (`--clear-max-concurrent` etc.) writes NULL. For `max_concurrent` that means *unlimited*: the dispatch SQL cannot see the code literal once a row exists. For `max_pending` and `result_ttl` NULL means *revert to the `@actor(...)` literal*; clearing undoes the operator override and restores the code default. The reverted `result_ttl` literal is supplied by the completing worker and applied from the job's **completion** timestamp: a job that sat in the queue longer than its TTL still gets its full result lifetime rather than completing already expired.

**Upgrading note.** Before this change, stored capacity always matched the last deployed literal (any drift blocked startup, or `--force-update-actor-config` rewrote it), so existing deployments upgrade in place: enforcement continues from the stored values. Do not run `taskq actor-config set` until every pod runs the new version; an old-version pod that *restarts* mid-rollout still crashes on capacity drift.

**Moving an actor between queues.** One operator action, two phases:

```shell
taskq actor-config move-queue mailer email_tier
```

The actor's pending/scheduled backlog is rewritten onto the target queue as bounded committed batches, and one final transaction flips the stored assignment; the target inherits the old queue's `queues` row (mode + `max_concurrent` + pause) first, when it has no row of its own, so no moved row is claimable under a configuration the target has not inherited, old-queue strays drain through the target's consumers, and a crash mid-drain re-runs cleanly (the abort logs `actor-queue-move-aborted` with the count already committed). Running jobs finish on the workers that claimed them; any that re-pend instead (failure retry, crash reclaim, operator retry) keep their old queue label as an audit trail but are routed at dispatch by the actor's *current* assignment, so the running-job tail drains through the target queue's consumers; other actors on the old queue are untouched; cron fires follow the moved assignment from the flip on. Deploy the matching `@actor(queue=...)` literal before, during, or after the move, in any order, and keep workers consuming the old queue until every producer runs the new literal (stale producers keep enqueueing to it). The same rule governs a per-job `enqueue(queue=...)` override: it places the job's **first attempt** only, and any re-pend follows the actor's current assignment; see [Queue overrides: first placement only](jobs-clients.md#queue-overrides-first-placement-only).

The fields checked for structural drift are: `metadata`. Actor name changes require a migration; rename detection is not implemented.

---

## Strict boot guards

Three opt-in settings turn a bootstrap condition that is warning-only by
default into a refused boot. Each is a `WorkerBootPolicy` — `"warn"` (the
default) or `"error"` — and any other value fails settings load rather than
booting a replica with the guard silently off. The type is importable
(`from taskq import WorkerBootPolicy`) for code that assembles
`WorkerSettings` programmatically.

| Setting | Default | Boot refuses under `"error"` when … |
|---|---|---|
| `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY` | `warn` | publishing the registered rate-limit buckets, reconciling this worker's reservation slot rows, materialising them, or verifying their shape fails or overruns `TASKQ_DISPATCHER_COMMAND_TIMEOUT` |
| `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` | `warn` | `TASKQ_QUEUES` is empty, a registered actor (vanilla or projected workflow cohort) routes to a queue this worker does not consume, or the stored assignments cannot be read |
| `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` | `warn` | an actor's declared queue disagrees with its stored `actor_config.queue`, or the stored assignments cannot be read |

Every refusal raises a subclass of `WorkerBootError` (itself a `TaskQError`),
and a refusal that wraps an underlying failure chains it on `__cause__`, so a
supervisor can log the exact cause and not just the policy verdict:

```python no-exec — not executed: fragment of a supervisor's boot wrapper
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
    ...  # buckets/slots unusable; fix the store and let the supervisor retry
except ActorQueueCoverageError:
    ...  # this worker serves actors whose work it can never claim
except ActorQueueAssignmentDriftError:
    ...  # declared routing disagrees with the operator-owned assignment
except WorkerBootError:
    ...  # the base, for a wrapper that treats every opt-in refusal alike
except Exception:
    ...  # an ordinary boot failure, not a policy refusal
```

A refusal is a clean boot failure, never a half-started worker. The actor-queue
guards and the reservation materialisation/shape gate run after
`register_worker`; the initial bucket/slot synchronization can refuse earlier.
Every refusal lands before either `sync_actor_config` write, cron registration,
signal installation, the health server and the worker `TaskGroup`. A refusing
process therefore leaves stored `actor_config` rows unchanged and deregisters
any worker row it registered (no fresh-heartbeated ghost for the staleness
sweep).

All three are independent opt-ins. Enabling them together is the strict
single-deploy posture: the three silent boot-time degradations these policies
cover become refusals a process supervisor retries.

### Rate-limit and reservation slot synchronization

`TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error` covers four bootstrap steps, each
bounded by `TASKQ_DISPATCHER_COMMAND_TIMEOUT` (pool checkout and statement
alike):

1. publishing the registered rate-limit buckets (`sync_rate_limit_buckets`),
2. reconciling this worker's reservation slot rows (`sync_slots`),
3. materialising each of this worker's own reservations (`ensure_slots`), and
4. verifying the stored slot shape of those reservations
   (`verify_reservation_slots`, see
   [rate-limiting.md](rate-limiting.md#verify_reservation_slotsreservations-pool-schemataskq-timeoutnone-none)).

The scope is this worker's **statically declared** reservations — the vanilla
actors' and workflow nodes' `ConcurrencyReservation`s. Operator-mutable
queue-cap buckets (`taskq:global:queue:<queue>`) are excluded: they are
reconciled by the queue-cap startup pass and refreshed live, so a concurrent
`taskq queues set-max-concurrent` cannot make this shape gate refuse a boot.

A non-empty `SyncResult.skipped_held` is a report, never a failure: those are
the excess rows an active rolling shrink marked `draining` and left to their
holders. Before verifying, boot reconciles the exact set it verifies, so a
bucket shrunk since its last boot does not fail on the stale rows the previous
cap left behind. The verifier itself only judges the capacity a bucket can
serve, not whether it is busy: held rows pass.

The default `"warn"` keeps the historical events (`sync_rate_limit_buckets_failed`,
`sync_slots_failed`, `ensure_slots_timeout`, `ensure_slots_failed`) and boots
anyway. That is the silent failure mode this policy exists for: the worker
serves green health probes while every reservation acquire denies and snoozes
its jobs. Reach for `"error"` wherever a process supervisor exists to retry.

### Actor queue coverage

`TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error` refuses the boot when this worker
serves work it can never dispatch:

- `TASKQ_QUEUES` resolves to an empty list — also when no vanilla actor is
  registered, because a pure-workflow process strands its cohorts the same way;
- a registered actor's **effective** queue — the stored `actor_config.queue`
  when a row exists, the `@actor(queue=...)` (or the projected workflow
  cohort's) literal only on a first boot — is outside `TASKQ_QUEUES`;
- the stored assignments cannot be read: a policy that judges coverage must
  never silently fall back to literals nothing routes by.

Every offending `actor -> queue` route is named in one aggregated,
deterministically sorted refusal, alongside the worker's consumed set. It covers
vanilla actors and projected workflow cohorts in the same judgement, before
either sync writes.

The judgment is deliberately *not* the same question as
[`TASKQ_QUEUES_STRICT`](#queue-selection): strict mode's worker-side gate refuses
a **configured queue nothing routes to** (and its submit-side gate refuses an
enqueue no assignment serves), while this policy refuses an **actor routed to a
queue this worker does not consume**. The two are orthogonal and may be enabled
together; together they close the loop from both ends. The default `"warn"` keeps
the aggregated `actors-on-unconsumed-queues` / `worker-consumes-no-queues`
warnings, which are correct for heterogeneous fleets where a sibling worker
legitimately consumes the queue.

### Actor queue assignment drift

`TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error` refuses the boot when an actor's declared
queue disagrees with the operator-owned stored assignment. The stored queue is
what routes cron fires and re-pended rows, so a build whose literal never
followed a move keeps a fleet's two routing halves apart; under the default
`"warn"` that divergence is `sync_actor_config`'s
[`actor-config-queue-override`](#actorconfig-sync) warning.

- A **missing** stored row is not drift: the first boot seeds it, and refusing
  there would crash-loop every new actor's first deploy. If two declarations in
  that same boot (for example a vanilla `@actor` and a workflow step sharing an
  actor name) disagree on the queue before any row exists, the guard refuses the
  boot as a same-boot declaration conflict and tells you to align the
  declarations rather than run `move-queue`.
- Every stored drift is named in one aggregated, sorted refusal as
  `actor (stored=…, declared=…)`, with the remediation (`taskq actor-config
  move-queue` or align the literal); same-boot declaration conflicts are
  reported separately with both declared queues and prescribe aligning the
  declarations.
- The stored assignment is never overwritten by a boot. Move it with
  `taskq actor-config move-queue`.
- `TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true` does **not** bypass it: that flag owns
  structural `metadata` only, and the queue column is not metadata.

Under the default `"warn"`, `sync_actor_config` keeps emitting
`actor-config-queue-override` and booting, which is the correct behaviour during
an ordinary rolling move (see the procedure below).

### Rolling an actor's queue with the drift guard on

With `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error`, the normal rolling-move window —
stored assignment already flipped, some pods still running the old literal — is
exactly what the policy refuses. When `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error`
is also enabled, flipping the stored assignment to a target queue that pods do
not yet consume refuses restarts with `ActorQueueCoverageError` as well (and
under `TASKQ_QUEUES_STRICT=true`, adding an as-yet unrouted target queue to
`TASKQ_QUEUES` *before* the flip refuses boot as an unrouted queue). A pod
restart or autoscale during the move would crash-loop unless the active
actor-queue guards are relaxed before the assignment flips:

1. **Relax the actor-queue guards to `warn` and roll the fleet.** Set
   `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=warn` — and, if
   `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error` is enabled, set
   `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=warn` too — in the deployment
   configuration and roll the fleet. Every pod must be running with `warn`
   before the next step; a pod still booted with `error` that restarts mid-move
   will refuse.
2. **Run the move:** `taskq actor-config move-queue mailer email_tier`. The
   stored assignment flips; old-literal pods keep booting (logging
   `actor-config-queue-override`, plus `actors-on-unconsumed-queues` until the
   target queue is added to `TASKQ_QUEUES`) and the stored queue routes the
   work.
3. **Add the target queue to `TASKQ_QUEUES` (while retaining the old queue) and
   deploy the matching declarations across the fleet.** Add `email_tier` to
   `TASKQ_QUEUES` — doing so after step 2 satisfies `TASKQ_QUEUES_STRICT=true`
   because the stored assignment now routes to it — deploy the matching
   `@actor(queue=...)` and workflow `step(..., queue=...)` declarations, and
   keep every worker consuming the old queue until every producer runs the new
   literal and its backlog has drained (see
   [Moving an actor between queues](#actorconfig-sync)).
4. **Restore `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error` (and
   `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY=error` when used) and roll the fleet
   again** once every pod consumes the target queue and declares the moved
   assignment. Drop the old queue from `TASKQ_QUEUES` once its backlog has
   drained and no actor routes to it. From then on a stale literal or uncovered
   subscription fails the boot instead of silently drifting.

For a fleet where moves are operator actions (not code changes), leave the
policies at `error` between moves and re-run the four steps per move; nothing in
the move itself requires the guards to be off beyond the window where
subscriptions, literals, and the stored assignment are transitioning.

---

## Running multiple workers

Multiple worker processes against the same database are fully supported. Each process registers a separate row in `{schema}.workers` with its own UUID, hostname, and PID.

**Dispatch safety.** The dispatch CTE uses `SELECT ... FOR UPDATE SKIP LOCKED`, so two workers polling simultaneously cannot pick up the same job. Each job row is locked by exactly one worker at a time.

**Single leader.** Only one worker holds the `{schema}.maintenance_leader` row lease at a time. Other workers retry election on every `heartbeat_interval` tick. If the leader pod dies, another worker claims the row once `expires_at` lapses; a graceful resignation deletes the row and wakes a peer without waiting for the lease to lapse.

**Rolling deploy gotcha.** Old and new worker versions that declare different `queue` literals for the same actor name both boot: each logs `actor-config-queue-override` (the old side) or matches (the new side), and the stored assignment (the newest one, moved by `taskq actor-config move-queue`) stays authoritative throughout the rollout. With `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error` that window is a refusal instead — follow [the drift-guarded rolling move](#rolling-an-actors-queue-with-the-drift-guard-on). Make sure workers consume both queues for the duration of the window and drop the old queue from `TASKQ_QUEUES` only after every producer runs the new literal and its backlog has drained.

A rolling deploy that changes `metadata` for the same actor name still trips the startup guard: new pods fail with `ActorConfigDriftList`. Best practice:

1. Deploy the first new pod with `--force-update-actor-config` (or `TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true`). This overwrites the stored metadata and logs the change at ERROR with `force=true`.
2. Deploy all remaining pods without the flag. By the time they start, the stored config already matches the new registration, so no drift is detected.

Do not leave `--force-update-actor-config` set permanently. It allows any future metadata drift to be silently overwritten, removing the startup guard that protects against accidental mis-deploys.

A rolling deploy that only changes `max_concurrent`, `max_pending`, or `result_ttl` in the `@actor(...)` decorator never trips the metadata guard. Under `capacity_owner="operator"`, old and new pods can register different literals for the same actor without either one failing to start; the stored row stays authoritative throughout the rollout. Use `taskq actor-config set` if you actually want the new literal to take effect. Under `capacity_owner="code"`, each boot instead rewrites `result_ttl` and explicitly declared caps from that pod's literal while preserving omitted caps, so the rollout converges the stored row as the new pods start.

---

## Workgroup supervisor

The workgroup supervisor (`taskq workgroup start`) manages multiple worker processes with per-worker configuration from a TOML file. It handles child health checks, crash restart, and graceful shutdown propagation.

### Configuration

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

### Starting

```shell
taskq workgroup start workgroup.toml
```

### Key behaviours

- Each child process is launched as `taskq worker` with per-worker CLI args derived from the TOML spec.
- The supervisor assigns a `workgroup_instance` UUIDv7 to correlate child workers in the `workers` table.
- **Health checks** (when `health.enabled = true`) poll the `workers.last_seen_at` column for the child's registered PID. Stale workers are SIGKILL'd.
- **Crash restart** with burst-limiting: the supervisor tracks restart counts and throttles rapid restarts.
- **Graceful shutdown:** sends SIGTERM to all children on supervisor shutdown. Children that don't exit within a timeout are SIGKILL'd.
- The supervisor label (`worker_label`) and workgroup instance (`workgroup_instance`) are stored in WorkerSettings and the `workers` table for cross-process correlation.

---

## PgBouncer compatibility

The worker opens up to four asyncpg connection pools and two dedicated connections. Each targets a specific DSN for correctness reasons:

| Connection | DSN used | Why |
|---|---|---|
| `dispatcher_pool` | `pg_dsn_direct` | Shares infrastructure with session-mode connections; direct connection avoids transaction-mode complications |
| `heartbeat_pool` | `pg_dsn_direct` | Same rationale as dispatcher_pool |
| `worker_pool` | `pg_dsn_pooled` | Terminal writes and workflow step execution use short transactions and transaction-scoped advisory locks only (no session state, no LISTEN); transaction-mode PgBouncer is safe here |
| slot pool (conditional) | `pg_dsn_direct` | Per-slot transaction connections: a transaction-mode pool would break every transaction boundary; opened only when a LOOP-scope `asyncpg.Connection` is registered and `max_concurrency > 1` |
| `notify_conn` | `pg_dsn_direct` | LISTEN state is session-scoped; a transaction-mode pool would drop the subscription between transactions |
| `leader_conn` | `pg_dsn_direct` | `pg_try_advisory_lock` produces a session-scoped lock; a transaction-mode pool would release the lock between transactions, allowing another worker to win the lock silently |

**Configuration:**

```shell
TASKQ_PG_DSN_DIRECT=postgresql://user:pass@pg-primary:5432/mydb
TASKQ_PG_DSN_POOLED=postgresql://user:pass@pgbouncer:5432/mydb
```

When neither is set, both fall back to `TASKQ_PG_DSN`. When both DSNs are the same (no PgBouncer), the worker operates identically.

!!! note "The dispatcher pool carries `jit = off`; leave it there"
    Every pool TaskQ builds for the dispatcher role is opened with
    `server_settings={"jit": "off"}`. Everything that pool runs: the dispatch
    claim statement, the leader sweeps, the admission lock acquires, is a
    short bounded OLTP round trip that LLVM compilation cannot help, and the
    dispatch statement's estimated cost at deep backlogs crosses Postgres's
    `jit_above_cost`, which would make Postgres compile the plan (~1 s of
    Optimization+Emission measured at a 30k-row due backlog, where the bounded
    scan itself takes ~2 ms) on top of the work itself. This is an operational
    guard: the statement's own estimate is fixed at the source, and the guard
    keeps any *future* estimate surprise from ever paying compile time on a
    hot dispatch loop. If you supply your own dispatcher pool
    (`WorkerConnections.dispatcher_pool_factory`), do not enable JIT on it for
    "more speed"; if a dispatch-path statement ever genuinely benefits from
    compilation, that is a measured statement-level change, not a pool knob.

If a LOOP-scope `asyncpg.Connection` provider is registered but the two DSNs differ, the worker emits a `loop_scope_conn_dsn_mismatch` warning at startup. PgBouncer in transaction mode breaks session semantics required by LOOP-scope connection providers. Either set both DSNs to the same direct endpoint for workers that use LOOP-scope connections, or omit the LOOP-scope connection provider and use the autonomous commit path.

---

## Fork safety

A process that forks while TaskQ's connections are live - a job body calling
`os.fork()`, a `multiprocessing` fork context, a prefork server such as
`gunicorn --preload` that built its TaskQ in the master and forks its
workers - inherits every socket TaskQ owns: the asyncpg pools' sockets, the
NOTIFY LISTEN connection, the Redis clients' sockets. Two processes sharing
one TCP stream corrupt both protocol state machines silently (a parent
reading the server's answer to the CHILD's statement as the answer to its
own, a terminal ledger writable by both processes). TaskQ installs an
`at-fork` guard and refuses the inherited wire.

**The fork contract:** every wire resource TaskQ BUILDS records the process
that created it. In a forked child, the first touch of one of those
resources raises a `RuntimeError` subclass naming what was refused and what to
use instead, BEFORE a byte reaches the shared socket. The parent keeps
running; the worker's loops also consume an at-fork stamp and emit
`fork-detected-in-worker-process` once per fork, so the log carries one honest
signal that a fork happened and what it put at risk.

**What is guarded** (the resources TaskQ builds, with the guard riding the
`connection_class=` TaskQ passes itself):

- every asyncpg pool and dedicated connection TaskQ opens - the query
  methods, and the COPY / custom-codec methods too (those reach asyncpg's
  protocol object directly and carry their own overrides);
- every `redis.asyncio` client TaskQ builds - plain commands (`send_command`)
  AND pipeline executes (redis-py's `Pipeline` packs all queued commands
  and writes them with one direct `send_packed_command` call, which is
  guarded separately);
- the worker's own loops (the parent-side report above).

**What is NOT guarded:**

- A pool or connection the APPLICATION built itself BEFORE `TaskQ.open()` /
  worker startup - plain `asyncpg.create_pool()` or
  `redis.asyncio.from_url()` called without TaskQ's guarded connection
  class - carries no guard, even in a process that also opened a TaskQ.
  The guard cannot see sockets it did not create.
- The OpenTelemetry exporters' background threads are not recoverable in a
  forked child (the child's copies of the exporter threads do not exist;
  its telemetry is lost or flushed through inherited pipes). Documented
  Python behavior; open telemetry after the fork instead.

**Remediation:**

- A child that needs its own TaskQ opens one AFTER the fork (fresh
  sockets, its own event loop).
- A child that only runs another program keeps `subprocess.Popen`'s default
  `close_fds=True`, which drops the inherited descriptors.
- An application that pre-builds its own pools in a master process moves
  that creation after the fork. The guard rides only the connections TaskQ
  builds itself and is internal machinery with no public entry point, so
  there is no supported way to attach it to a pool your application built;
  a forked child must not use one.

---

## Until-idle mode

For CLI tools and batch processing scripts that enqueue a finite set of jobs
and need to exit with a status code, pass `--until-idle` (or `until_idle=True`
to `worker_main()`):

```shell
taskq worker --actors myapp.actors:registry --until-idle
```

```python no-exec — not executed: fragment, names bound by an earlier fence
exit_code = worker_main(settings, actor_registry=registry, until_idle=True)
# 0 = all jobs succeeded
# 3 = some jobs failed
# 4 = idle-max-runtime exceeded
```

The worker polls its subscribed queues every `idle_poll_interval` (default 1s).
When no pending, scheduled, or running jobs remain for the settle window
(`idle_settle_window`, default 2s), the worker triggers its normal graceful
shutdown and exits.

An optional `--idle-max-runtime` cap (or `TASKQ_IDLE_MAX_RUNTIME`) forces exit
with code 4 if the drain takes too long: useful for CI pipelines with
time budgets.

**Scheduled jobs:** Jobs with a future `scheduled_at` count as "active":
the worker waits for them to become due, dispatches them, and processes
them before exiting. Use `--idle-max-runtime` if you don't want to wait for
far-future scheduled jobs.

**Cron:** `--until-idle` is incompatible with cron-driven workloads, which
enqueue jobs indefinitely. Do not combine `--until-idle` with active cron
schedules (declared with `cron(...)`). A startup WARNING is emitted when both
`until_idle` and cron schedules are active.

**Multi-worker:** If multiple workers consume the same queue, `--until-idle`
waits for the queue to drain across ALL workers, not just this one. This
is correct for finite-batch scenarios but may cause unexpected waiting
in shared-queue deployments.

**`idle_settle_window = 0`:** Setting the settle window to 0 disables the
settle period, making drain detection near-instant (one poll interval).
This is safe when the
producer has finished enqueuing before the worker starts (typical for CI
and batch workloads). For shared-queue or concurrent-producer scenarios,
keep the default 2s settle window to handle the race where a producer
enqueues between the drain monitor's check and the shutdown trigger.

**Known limitations of `drain_failures` (worker-local counter):**

The `drain_failures` counter tracks only jobs dispatched *by this worker*
that returned `"failed"` from `dispatch_one_job`. It does NOT capture:

- **Deadline-exceeded sweep failures:** Jobs that reach `failed` via the
  maintenance leader's deadline sweep (pending/scheduled → failed without
  any consumer dispatch) are never seen by `di_consumer_loop` and do not
  increment `drain_failures`. Exit 0 is possible with deadline-exceeded
  failures in the batch.
- **Other-worker failures:** If multiple workers share the queue and
  another worker's consumer fails a job, this worker's `drain_failures`
  stays 0. Exit 0 is possible with failures on other workers.
- **Jobs cancelled during shutdown:** Jobs cancelled by the shutdown phase
  (CANCELLING → FORCING) propagate `CancelledError` out of
  `dispatch_one_job` without incrementing `drain_failures`;
  timeout-interrupted, not user-failed. This is correct: a cancelled job
  during drain is NOT a "failure".
- **Actor-not-found jobs:** A misconfigured job whose actor is not in this
  worker's registry is released via `mark_snoozed(10s)` and cycles
  scheduled→pending→claimed→snoozed indefinitely. Since `scheduled`
  counts as active, the queue never reads as drained, and the worker
  hangs until `--idle-max-runtime` is hit. Use `--idle-max-runtime` as the escape
  hatch.

For batch workflows requiring exact failure accounting, query the backend
for terminal job statuses after the drain completes.

---

## WorkerSettings reference

All variables use the `TASKQ_` prefix. `WorkerSettings` extends `TaskQSettings`; variables from `TaskQSettings` are marked with a dagger (†).

| Env var | Type | Default | Description |
|---|---|---|---|
| `TASKQ_PG_DSN` † | `LibpqPostgresDsn` | `postgresql://taskq:taskq@localhost:5432/taskq` | Direct DSN, used as fallback for both split DSNs |
| `TASKQ_SCHEMA_NAME` † | `str` | `taskq` | Postgres schema for all TaskQ tables |
| `TASKQ_REDIS_URL` † | `RedisDsn \| None` | `None` | Optional Redis URL: enables real-time progress fanout, and is what the Redis-backed rate limiters (`backend="redis"`, the `TokenBucket` / `SlidingWindow` constructor default) acquire from. Without it, construct those limiters with `backend="postgres"`. Concurrency reservations never use Redis; they are leased Postgres slot rows. |
| `TASKQ_ENVIRONMENT` † | `str \| None` | `None` | Deployment environment label |
| `TASKQ_ADMIN_HOST` † | `str` | `0.0.0.0` | Bind address for `taskq ui serve` |
| `TASKQ_ADMIN_PORT` † | `int` | `8080` | Bind port for `taskq ui serve` |
| `TASKQ_ADMIN_URL` † | `str` | `http://localhost:8080` | Public base URL of the admin UI |
| `TASKQ_PG_DSN_DIRECT` | `LibpqPostgresDsn \| None` | `None` (falls back to `TASKQ_PG_DSN`) | Direct Postgres DSN; bypasses PgBouncer |
| `TASKQ_PG_DSN_POOLED` | `LibpqPostgresDsn \| None` | `None` (falls back to `TASKQ_PG_DSN`) | Pooled DSN; may route through PgBouncer |
| `TASKQ_DISPATCHER_POOL_SIZE` | `int` | `4` | Max connections in `dispatcher_pool` |
| `TASKQ_HEARTBEAT_POOL_SIZE` | `int` | `4` | Max connections in `heartbeat_pool` |
| `TASKQ_MAX_CONCURRENCY` | `int` | `8` | Max concurrent jobs; `worker_pool_size = int(max_concurrency * 1.5)` |
| `TASKQ_HEARTBEAT_INTERVAL` | `float` | `10.0` | Seconds between heartbeat ticks |
| `TASKQ_LOCK_LEASE` | `float` | `60.0` | Seconds before a lock is reclaimed; must be `>= max(heartbeat_interval, heartbeat_command_timeout) + (max_heartbeat_failures + 1) * (heartbeat_interval + heartbeat_command_timeout)` (58 at the defaults) |
| `TASKQ_MAX_HEARTBEAT_FAILURES` | `int` | `3` | Consecutive heartbeat failures before `isolate_self` |
| `TASKQ_TERMINATION_GRACE_PERIOD` | `float` | `90.0` | Total seconds from SIGTERM to forced exit; sized to cover the base default shutdown worst case (87s: the graces plus the 42s close tail plus the 5s rate-limit cancellation-cleanup tail). Workers hosting `@actor(isolate=True)` add `TASKQ_ISOLATE_KILL_GRACE + 2s` (91s at default 2s kill grace → recommended `100.0` worker grace and `>= 110s` / `120s` platform grace) |
| `TASKQ_CANCELLATION_GRACE_PERIOD` | `float` | `30.0` | Seconds for cooperative cancel phase |
| `TASKQ_CLEANUP_GRACE_PERIOD` | `float` | `10.0` | Seconds for force-cancel cleanup phase |
| `TASKQ_MAX_RETRY_BACKOFF` | `timedelta` | `PT24H` | Global ceiling on per-attempt retry backoff |
| `TASKQ_DEFAULT_START_TO_CLOSE` | `timedelta \| None` | `None` | Worker-wide fallback per-attempt execution timeout, applied only when neither the enqueue call nor the actor sets `start_to_close`. `None` = unbounded. See [retries.md: `start_to_close` vs `schedule_to_close`](retries.md#7-start_to_close-vs-schedule_to_close) |
| `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED` | `bool` | `True` | Fall back to Postgres when Redis errors occur during rate limiting |
| `TASKQ_HEALTH_ENABLED` | `bool` | `True` | Enable the health server, both transports (Unix socket and the optional TCP listener) |
| `TASKQ_HEALTH_SOCKET_PATH` | `str` | `/tmp/taskq_health.sock` | Path for the health Unix socket (the field fallback; a worker booted with no explicit path binds the per-process default `/tmp/taskq_health_<pid>.sock` instead — see [Health server](#health-server)) |
| `TASKQ_HEALTH_PORT` | `int \| None` | `None` | Optional TCP health listener (`/live`, `/ready`, and `/metrics` on standalone workers; `/live` and `/ready` on workgroup supervisors); off unless set, required on Azure Container Apps. Unauthenticated on standalone workers; in `taskq workgroup`, bound only by the supervisor as a token-gated aggregate listener while child TCP health is disabled. See [Health server](#health-server) and [workgroups.md](workgroups.md#supervisor-aggregate-tcp-health-child-port-isolation) |
| `TASKQ_HEALTH_HOST` | `str` | `0.0.0.0` | Bind host for TCP health (and fallback for `TASKQ_METRICS_HOST`); pod-network default |
| `TASKQ_HEALTH_TASKS_ENABLED` | `bool` | `False` | Expose the privileged `/tasks` stack dump on the Unix socket (mode `0600`); TCP answers `404` |
| `TASKQ_HEALTH_REQUEST_TIMEOUT` | `float` | `2.0` | Seconds a probe gets to send its request line and headers before the connection is dropped |
| `TASKQ_METRICS_PORT` | `int \| None` | `None` | Optional Prometheus scrape listener for standalone workers; off unless set, needs `taskq-py[prometheus]`. Ignored on `taskq workgroup` child workers (set per-worker `[[workers]].metrics_port` or use OTLP push; see [workgroups.md](workgroups.md#prometheus-metrics-in-workgroups)) |
| `TASKQ_METRICS_HOST` | `str \| None` | `None` | Bind host override for the scrape listener alone; falls back to `TASKQ_HEALTH_HOST` |
| `TASKQ_HEALTH_PG_PING_TIMEOUT` | `float` | `0.2` | Seconds to wait for the readiness PG ping |
| `TASKQ_POLL_INTERVAL` | `float` | `1.0` | Fallback producer polling cadence (seconds) when NOTIFY is disabled |
| `TASKQ_NOTIFY_ENABLED` | `bool` | `true` | When `true`, the worker uses LISTEN/NOTIFY for near-zero-latency dispatch wakeups. When `false`, uses poll-only dispatch with `poll_interval`. |
| `TASKQ_NOTIFY_POLL_INTERVAL` | `float` | `5.0` | Fallback poll cadence when NOTIFY is enabled (rarely reached; NOTIFY handles the common case). Uses `poll_interval` when NOTIFY is disabled. |
| `TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL` | `float` | `5.0` | How often the NOTIFY listener health-checks its connection |
| `TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL` | `float` | `1.0` | Initial backoff before first NOTIFY reconnect attempt (doubles per attempt, capped at 30s; each delay carries ±25% multiplicative jitter so a fleet that loses PG simultaneously does not reconnect in lockstep) |
| `TASKQ_QUEUES` | `list[str]` | `["default"]` | Queue names this worker consumes; comma-separated |
| `TASKQ_QUEUE_CONCURRENCY_RESERVED` | `dict[str, int]` | `{}` | JSON object mapping subscribed queue names to non-borrowable worker-local reserved slots (each `>= 1`, sum `<= max_concurrency`) |
| `TASKQ_QUEUE_CONCURRENCY_WEIGHTS` | `dict[str, int]` | `{}` | JSON object mapping subscribed queue names to elastic DRR weights (each `>= 1`; omitted subscribed queues default to `1`) |
| `TASKQ_POOL_MAX_INACTIVE_LIFETIME` | `float` | `300.0` | Seconds before an idle pool connection is closed (jittered by up to 25% per pool) |
| `TASKQ_SLOT_COMMAND_TIMEOUT` | `float \| None` | `None` | Per-statement timeout for the per-slot transaction pool (the connections actors run on above `max_concurrency = 1`). `None` = no per-statement bound, matching what an actor gets at `max_concurrency = 1`; job execution is bounded by `start_to_close` and the lease. The pool checkout stays bounded by `TASKQ_DISPATCHER_COMMAND_TIMEOUT`. Must be >= 1.0 when set. |
| `TASKQ_WORKER_LABEL` | `str \| None` | `None` | Human-readable label for this worker, stored in `workers.worker_label` |
| `TASKQ_WORKGROUP_INSTANCE` | `str \| None` | `None` | UUIDv7 identifying the workgroup orchestrator that launched this worker |
| `TASKQ_DI_REGISTRY` | `str \| None` | `None` | `module:attr` reference to this worker's application `ProviderRegistry`, resolved by `taskq worker` and `taskq workgroup validate` (in-process `worker_main` callers pass `di_registry=` directly); use `taskq.di:NO_DI_REGISTRY` to opt out explicitly |
| `TASKQ_OTEL_ENABLED` | `bool` | `True` | Enable OTel span and metric creation |
| `TASKQ_WORKER_GROUP` | `str` | `default` | Consumer group name on CONSUMER spans |
| `TASKQ_LOG_FORMAT` | `str` | `json` | `json` or `console` |
| `TASKQ_LOG_LEVEL` | `str` | `INFO` | Root logger level with `configure_logging=True`; only the `"taskq"` logger level with `configure_logging=False` |
| `TASKQ_FORCE_UPDATE_ACTOR_CONFIG` | `bool` | `False` | Overwrite metadata-drifted actor-config rows without raising (the queue is never boot-rewritten, capacity follows each actor's `capacity_owner`, and this flag does not bypass `TASKQ_ACTOR_QUEUE_DRIFT_POLICY=error`); see [ActorConfig sync](#actorconfig-sync) |
| `TASKQ_QUEUES_STRICT` | `bool` | `False` | Refuse a submit whose queue no registered assignment and no declared queue set serves, and a worker boot whose configured queue nothing routes to; orthogonal to the actor-queue boot policies below |
| `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY` | `warn` \| `error` | `warn` | Refuse the boot when rate-limit bucket publish, slot reconcile/materialisation, or slot-shape verification fails; see [Strict boot guards](#strict-boot-guards) |
| `TASKQ_ACTOR_QUEUE_COVERAGE_POLICY` | `warn` \| `error` | `warn` | Refuse the boot when this worker consumes no queues or serves an actor routed to a queue it does not consume; see [Actor queue coverage](#actor-queue-coverage) |
| `TASKQ_ACTOR_QUEUE_DRIFT_POLICY` | `warn` \| `error` | `warn` | Refuse the boot when a declared queue disagrees with the stored assignment; see [Actor queue assignment drift](#actor-queue-assignment-drift) |
| `TASKQ_PRUNE_SCHEDULE_UTC` | `str` | `03:00` | Daily fire time for the prune sweep (Sweep 5) in `HH:MM` UTC. Ignored when `TASKQ_PRUNE_CRON_EXPR` is set. |
| `TASKQ_PRUNE_CRON_EXPR` | `str \| None` | `None` | Full 5-field cron for the prune sweep; overrides `TASKQ_PRUNE_SCHEDULE_UTC`. |
| `TASKQ_PRUNE_BATCH_SIZE` | `int` | `10000` | Rows per prune CTE batch. |
| `TASKQ_PRUNE_RETENTION_PERIOD` | `timedelta` | `30d` | Global fallback retention in `jobs` before archival. |
| `TASKQ_PRUNE_RETENTION_SUCCEEDED` | `timedelta` | `30d` | Per-status retention for `succeeded` jobs. |
| `TASKQ_PRUNE_RETENTION_FAILED` | `timedelta` | `90d` | Per-status retention for `failed` jobs. |
| `TASKQ_PRUNE_RETENTION_CANCELLED` | `timedelta` | `30d` | Per-status retention for `cancelled` jobs. |
| `TASKQ_PRUNE_RETENTION_ABANDONED` | `timedelta` | `90d` | Per-status retention for `abandoned` and `crashed` jobs. |
| `TASKQ_ARCHIVE_RETENTION_PERIOD` | `timedelta` | `365d` | How long a row stays in `jobs_archive` before hard-deletion by Sweep 6. |
| `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC` | `str` | `04:00` | Daily fire time for the archive expiry sweep (Sweep 6) in `HH:MM` UTC. |
| `TASKQ_ARCHIVE_EXPIRY_CRON_EXPR` | `str \| None` | `None` | Full 5-field cron for the archive expiry sweep; overrides `TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC`. |
| `TASKQ_IDLE_SETTLE_WINDOW` | `float` | `2.0` | Seconds the drain monitor waits after queues appear empty before declaring drained. Only used with `--until-idle`. |
| `TASKQ_IDLE_POLL_INTERVAL` | `float` | `1.0` | How often the drain monitor checks queue depth. Only used with `--until-idle`. |
| `TASKQ_IDLE_MAX_RUNTIME` | `float \| None` | `None` | Maximum wall-clock seconds for until-idle mode. When exceeded, exit code 4. None = no limit. Only used with `--until-idle`. |
| `TASKQ_ISOLATE_POOL_SIZE` | `int \| None` | `None` | Pre-warmed child process slots for `@actor(isolate=True)` sync actors (defaults to `min(max_concurrency, max(1, available_cpu_count))`, cgroup-quota aware). See [configuration.md](configuration.md#process-isolated-sync-actors-actorisolatetrue). |
| `TASKQ_ISOLATE_MAX_TASKS_PER_CHILD` | `int \| None` | `1000` | Recycle isolated child processes after this many tasks; unset keeps `1000`, explicit empty string `""` (or `None` in code) disables task-count recycling. |
| `TASKQ_ISOLATE_MAX_MEMORY_MB` | `int \| None` | `None` | Post-task current RSS threshold (MiB) for recycling isolated child processes (`None` disables). |
| `TASKQ_ISOLATE_STARTUP_TIMEOUT` | `float` | `30.0` | Seconds allowed for isolated child spawn/handshake (and warm-pool slot acquire wait). |
| `TASKQ_ISOLATE_KILL_GRACE` | `float` | `2.0` | Seconds between `SIGTERM` and `SIGKILL` for isolated child process groups (full grace honoured on shutdown inside `isolate_kill_grace + 2.0s`). |
