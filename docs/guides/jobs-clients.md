# Jobs & Clients

`JobsClient` is the primary entry point for enqueuing, querying, and cancelling jobs. It wraps a
`Backend` and adds typed payload serialisation, `JobHandle[R]` construction, and
`CancelResult` building.

**Actor management:** `tq.actors` provides `list()`, `get()`, `set_capacity()`,
and `deregister()`; see [Actor deregistration](actors.md#actor-deregistration).

---

## Job lifecycle

```
pending   → running   → succeeded
                       → failed        (retried → pending | terminal fail)
                       → cancelled
                       → crashed
                       → abandoned
                       → scheduled     (Snooze: job reschedules itself)

pending   → scheduled (operator snooze)

scheduled → pending   (scheduled_to_pending sweep, every ~1 s)
          → scheduled (operator snooze, later only)

running   → scheduled (Snooze or RetryAfter with future scheduled_at)
```

| Status | Meaning |
|---|---|
| `pending` | Waiting in the queue; eligible for dispatch. |
| `scheduled` | Enqueued with a future `scheduled_at`; not yet eligible. Also the shape of an interrupted job whose hold has not elapsed (see below). |
| `running` | Claimed by a worker; actor is executing. |
| `succeeded` | Actor returned successfully; result stored. |
| `failed` | Actor raised an unhandled exception and retry budget is exhausted, or `DeadlineExceeded`. |
| `cancelled` | Cancelled before or during execution. |
| `crashed` | Worker process died mid-execution (SIGKILL, OOM, etc.). |
| `abandoned` | An operator's cancel request escalated and the actor did not exit within `cancellation_grace_period + cleanup_grace_period`. Never produced by a worker shutdown; a deploy releases the job back to the fleet instead. |

Terminal statuses (`succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`) have no further transitions.

**Interruptions.** A graceful shutdown that reaches a still-running job releases it: the row
returns to `pending` (or `scheduled` behind the remaining termination budget when the actor never
unwound), with the interrupted attempt spent and `interrupt_count` bumped. The spent attempt is
what guarantees a re-run can never share the attempt epoch with the process that was still
shutting down; the row's `interrupt_count` column counts how often this has happened, and each
release
writes one `job_events` transition with `reason = 'interrupted'`. An operator cancel in flight
when the deploy lands still wins the row. The mirror image, a crash (SIGKILL, OOM, a lost
heartbeat), *also* spends the attempt and additionally writes a `job_attempts` audit row; see
[retries.md §12](retries.md#12-crash-vs-shutdown-what-happens-to-the-attempt-count) for the
crash-vs-shutdown accounting.

**Archival lifecycle.** After a terminal job's per-status retention period elapses (default: 30-90 days depending on status), the maintenance leader's prune sweep moves it from `jobs` to `jobs_archive`. After the archive retention period elapses (default: 1 year), the archive expiry sweep hard-deletes the row. The admin UI job-detail page follows this chain automatically. See [Configuration](configuration.md) for retention settings.

**Deferred jobs.** Pass a timezone-aware `scheduled_at` datetime to delay execution. The job is stored with `status="scheduled"` and is not dispatched until `scheduled_at` is reached. An operator can also defer an eligible `pending` or `scheduled` job with `Backend.snooze_job`; a scheduled job moves only later, never earlier. The elected maintenance leader runs a `scheduled_to_pending` sweep every **1 second**, promoting any job whose `scheduled_at <= now` from `scheduled` to `pending`. After promotion the leader sends a `pg_notify` wake signal so idle workers pick up work immediately. **The ~1 s promotion needs a LIVE leader.** After a leader dies, takeover waits out its lease (`TASKQ_LEADER_LEASE`, 40 s at the default; see [Configuration: timing and liveness](configuration.md#timing-and-liveness) and [maintenance-sweeps.md's leader failover](maintenance-sweeps.md#leader-failover-after-a-leader-death)), so a `scheduled_at` job can sit unpromoted for up to the lease plus the sweep cadence before the new leader's first pass. Size deadline-critical `scheduled_at` windows against the LEASE, not the 1 s sweep.

**Timing precision.** The sweep fires roughly once per second, so a job may be promoted up to ~1 second after its `scheduled_at`. Always pass UTC-aware datetimes (`datetime.now(UTC)`); naive datetimes are not accepted at the backend boundary.

---

## Contents

1. [Job lifecycle](#job-lifecycle)
2. [`TaskQ()`](#taskq)
3. [Programmatic settings injection](#programmatic-settings-injection)
4. [`JobsClient`](#jobsclient)
5. [The `TaskQClient` injection type](#the-taskqclient-injection-type)
6. [Redis configuration & the broker probe](#redis-configuration-the-broker-probe)
7. [`enqueue()`](#enqueue)
8. [`enqueue_batch()`](#enqueue_batch)
9. [`enqueue_batch_fast()`](#enqueue_batch_fast)
10. [Batch failure policies](#batch-failure-policies)
11. [Batch finalizer](#batch-finalizer)
12. [`enqueue_batch_streaming()`](#enqueue_batch_streaming)
13. [`wait_for_batch()`](#wait_for_batch)
14. [`list_batches()`](#list_batches)
15. [`BatchSummary`](#batchsummary)
16. [`JobHandle[R]`](#jobhandler)
17. [`get()`](#get)
18. [`get_row()`](#get_row)
19. [`cancel()`](#cancel)
20. [`cancel_where()`](#cancel_where)
21. [`list()`](#list)
22. [Operational reads](#operational-reads)
23. [Dead letters](#dead-letters)
24. [`backpressure()`](#backpressure)
25. [`SubJobEnqueuer`](#subjobenqueuer)
26. [Error handling](#error-handling)
27. [Full enqueue-and-wait example](#full-enqueue-and-wait-example)
28. [Idempotency example](#idempotency-example)
29. [Batch enqueue example](#batch-enqueue-example)
30. [Tags](#tags)

---

## `TaskQ()`

`TaskQ` is the top-level client: it owns the connection plumbing (pool,
Redis, LISTEN transport) and exposes the job operations (`tq.enqueue(...)`,
`tq.get(...)`, `tq.stream(...)`, `tq.progress_stream(...)`) plus `tq.actors`. It supports both the async
context-manager pattern and explicit `open()` / `close()` for frameworks
that manage their own lifecycle. The full parameter reference also renders
from the class docstring on the [Client API reference](../api-reference/client.md);
this table consolidates the constructor surface in one place.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dsn` | `str \| None` | `None` | Explicit Postgres DSN string. Mutually exclusive with `pool` and `pool_factory`. When all three are omitted, a supplied `settings` object or mapping must configure a DSN; construction refuses the implicit localhost default otherwise. |
| `pool` | `asyncpg.Pool \| None` | `None` | An already-open pool. Caller-owned: `close()` will not close it. |
| `pool_factory` | `PoolFactory \| None` | `None` | Zero-arg async factory returning an `asyncpg.Pool`, invoked and **owned** by TaskQ at `open()`; `reload_credentials()` re-invokes it to rotate the pool in place. Pair with `taskq.auth.make_pg_pool_factory` for rotating-credential deployments. |
| `pg_provider` | `PgCredentialProvider \| None` | `None` | Sugar for `pool_factory=make_pg_pool_factory(dsn, pg_provider, init_size=..., max_size=..., reload_schedule=..., lifecycle_kwargs=...)` - requires an explicit `dsn` or a DSN resolved from supplied `settings`, and is mutually exclusive with `pool_factory`. The provider stays caller-owned by default; a shared PG/Redis instance is released when either role opts in. |
| `close_pg_provider` | `bool` | `False` | Delegates the `pg_provider`'s teardown to the client: `close()` releases it once, after every pool built through it has drained. Requires `pg_provider` (never inferred from an opaque `pool_factory`); a non-`bool` raises `TypeError`. An opted-in client serves **one lifecycle**: `open()` after `close()` raises `RuntimeError`. See [Credential-provider ownership](#credential-provider-ownership). |
| `schema` | `str \| None` | `None` | TaskQ schema name. An explicit value wins; otherwise supplied `settings.schema_name` applies. With `settings=None`, the client resolves `TASKQ_SCHEMA_NAME` from the environment / `.env` cascade, with final default `"taskq"`. |
| `min_pool_size` | `int` | `1` | Initial connection count; with `TASKQ_POOL_MIN_SIZE=auto`, static-DSN pools maintain `min_size=1` while provider-backed pools keep `min_size=0` so idle connections can expire. Used for every pool TaskQ builds itself — from an explicit `dsn`, a DSN supplied `settings` resolve, or the `pg_provider` sugar; a caller-owned `pool`/`pool_factory` is used as-is. |
| `max_pool_size` | `int` | `5` | Maximum pool connections. Same scope as `min_pool_size`: every pool TaskQ builds itself, never a caller-owned `pool`/`pool_factory`. |
| `redis_url` | `str \| None` | `None` | Redis URL for real-time progress fanout. TaskQ creates and owns the client; `close()` closes it. With `redis_provider`, the endpoint goes to the credential-backed factory instead. Otherwise mutually exclusive with `redis_client`, `redis_factory`, and `enable_redis=False`. When omitted, supplied `settings.redis_url` applies. |
| `redis_client` | `redis.asyncio.Redis \| None` | `None` | An already-open Redis client. Caller-owned; `close()` will not close it. Suppresses any Redis URL/protocol on supplied `settings`. Mutually exclusive with `redis_url`, `redis_factory`, `redis_provider`, and `enable_redis=False`. |
| `redis_factory` | `RedisFactory \| None` | `None` | Zero-arg async factory returning a Redis client. TaskQ runs `initialize()` on the initial result at `open()` (unless `lazy_redis_open=True`) and **owns** it, closes it on `close()`, and replaces it on `reload_credentials()`, which always initializes replacement clients eagerly even when `lazy_redis_open=True` - an already-open `stream()` / `progress_stream()` subscription follows the replacement generation transparently (its transport resolves the live handle per read), instead of ending with the retired one. Suppresses Redis URL/protocol on supplied `settings`; mutually exclusive with `redis_url`, `redis_client`, `redis_provider`, `redis_protocol`, and `enable_redis=False`. |
| `redis_provider` | `RedisCredentialProvider \| None` | `None` | Sugar for `redis_factory=make_redis_client_factory(redis_url, redis_provider, protocol=...)`. Requires an explicit `redis_url`, one from supplied `settings`, or `TASKQ_REDIS_URL` when `settings=None`. TaskQ owns and rotates the resulting client; the provider stays caller-owned by default; a shared PG/Redis instance is released when either role opts in. Mutually exclusive with `redis_client`, `redis_factory`, and `enable_redis=False`. |
| `close_redis_provider` | `bool` | `False` | The Redis counterpart of `close_pg_provider`: `close()` releases the `redis_provider` once, after every Redis client built through it has drained. Requires `redis_provider`, cannot be combined with `enable_redis=False`, and a non-`bool` raises `TypeError`. |
| `enable_redis` | `bool` | `True` | `False` opts out of Redis and suppresses Redis URL/protocol from supplied `settings`, a settings mapping, or the ambient environment without mutating the caller's settings. Explicit Redis arguments contradict the opt-out and raise `ValueError`; non-boolean values raise `TypeError`. |
| `lazy_redis_open` | `bool` | `False` | `True` skips the eager `initialize()` that `open()` otherwise runs on the Redis client TaskQ owns; accepted for every owned source (`redis_url`, a supplied `settings.redis_url`, `redis_factory`, or `redis_provider`). TaskQ-built pooled clients (`redis_url`, `settings.redis_url`, `redis_provider`) already connect on first command because `redis-py`'s pooled `Redis.initialize()` is a no-op, so `lazy_redis_open=True` only changes broker-connection timing for a custom `redis_factory` returning a dialing client (such as a single-connection client or a cluster), and a successful `open()` is never itself proof of Redis readiness (call `ping_redis()` for readiness checks). Beside a caller-owned `redis_client`, `enable_redis=False`, or no owned source it raises `ValueError`, and non-boolean values raise `TypeError`. `reload_credentials()` always initializes replacement clients eagerly. See [Deferring the eager open](#deferring-the-eager-open). |
| `redis_protocol` | `Literal[2, 3] \| None` | `None` | RESP protocol for the TaskQ-built or credential-backed Redis client. Requires an explicit `redis_url` or one from supplied `settings`, cannot be combined with caller-owned `redis_client`, `redis_factory`, or `enable_redis=False`, and overrides the settings' protocol when supplied. An explicit `?protocol=` query parameter on the winning Redis URL retains redis-py's URL precedence. |
| `pg_conn_factory` | `ConnFactory \| None` | `None` | Zero-arg async factory returning an `asyncpg.Connection` for the LISTEN/NOTIFY transport behind `watch_reclaims()`. For deployments with no DSN (e.g. AAD-managed-identity auth) that still want the reclaim wake-up. Mutually exclusive with `listen_conn`. |
| `listen_conn` | `asyncpg.Connection \| None` | `None` | A pre-constructed LISTEN connection. Caller-owned; TaskQ does not close it. Share one across callers. |
| `reload_interval` | `float \| None` | `None` | Seconds between automatic credential-reload rebuilds of every factory-built pool and Redis client. This is an explicit constructor argument: `settings.reload_interval` is not honoured on `TaskQ(...)`. `None` derives the cadence from the PG credential's lease; a Redis-only or other leaseless factory is never rebuilt automatically. Requires `pool_factory`, `pg_provider`, `redis_factory`, or `redis_provider` and a finite positive value — a `ValueError` at construction otherwise, never a silent ignore. Mutually exclusive with `reload_schedule`. |
| `reload_schedule` | `ReloadSchedule \| None` | `None` | The `taskq.auth.ReloadSchedule` the `pg_provider` sugar's factory records each issued credential on, shared **verbatim** — the client reads that exact instance for its rotation cadence instead of wrapping it in a second schedule, so a `ReloadSchedule(cap_by_lease=True)` keeps capping. Requires `pg_provider`; an opaque `pool_factory` declares its own schedule, which the client adopts only when `reload_interval` is absent or equals the declared `configured` — a conflicting `reload_interval` wins instead, and the declared `cap_by_lease=True` ceiling no longer applies (a warning at construction names the discarded ceiling and the cadence in force). A `TypeError` for anything that is not a `ReloadSchedule`. |
| `lifecycle_kwargs` | `Callable[[], PoolLifecycleKwargs] \| None` | `None` | A zero-arg callable returning the pool lifecycle kwargs (`taskq.connections.pool_lifecycle_kwargs`), forwarded to the `pg_provider` sugar's factory and invoked **per pool build** so the idle-lifetime jitter is drawn for each replacement rather than frozen at construction. Defaults to the settings-derived bounds. Requires `pg_provider`; a `TypeError` when it is not callable. |
| `poll_timeout` | `float` | `30.0` | Maximum seconds between transport wakeups before re-fetching job state. On Postgres alone, `stream()` has no wakeups and polls every `min(poll_timeout, 0.5)` seconds (never below 0.1 s, jittered ±20%). |
| `reclaim_event_visibility_delay` | `timedelta \| None` | `None` (`taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY`, 2 s) | The margin `watch_reclaims()` and `watch_events()` assume between a `job_events` writer's INSERT and its COMMIT. Must match the worker fleet's margin: the correctness depends on writer transaction duration, not reader preference. |
| `settings` | `TaskQSettings \| Mapping[str, str \| None] \| None` | `None` | Programmatic configuration for embedders that must not configure themselves through process-global environment variables. See [Programmatic settings injection](#programmatic-settings-injection). |

`TaskQ` is also the actor-management surface: `tq.actors` (an `ActorsClient`)
exposes `list()` / `get()` / `set_capacity()` / `deregister()`; see
[Actor deregistration](actors.md#actor-deregistration).

**Method parity with `JobsClient`:** `TaskQ` implements every `JobsClient`
method except one (`invalidate_actor_capacity_cache()`, a knob for long-lived
raw clients, is reachable only on `JobsClient`) and adds what the raw client
does not carry: the lifecycle (`open()` / `close()`), `stream()`,
`progress_stream()` and `retry_job()`, `watch_reclaims()`, `watch_events()`,
`reload_credentials()`, and the `tq.actors` surface. When this guide shows
`tq.some_method(...)`, the call works on both faces unless it is one of those.

`tq.retry_job(job_id)` re-pends a terminal vanilla job. It returns `False`,
leaving the row terminal, when the job already has a **redriven** dead-letter
episode: the redrive clone is the re-run, and re-pending the source as well
would execute the same work twice. A refusal that leaves an existing source's
episode open does not itself engage this guard; `not_open` after an earlier
successful redrive is different, because that `redriven` episode still owns
the source's re-run. A redriven *clone* that later fails is retried like any
other job. A workflow graph node or
the run's `__flow__` root raises `WorkflowRetryRequiredError` naming the run and
the retry door that owns it (`retry_workflow_node` / `taskq flows retry <run_id>
<node_key>`). That door re-arms only a `failed` node in a non-cancelled run;
other terminal node states, cancelled runs, and roots require a new run.
`wf_after_terminal_effect` leaves, `loop.escalation` rows, and vanilla jobs with
a coincidental `metadata.flow_id` are re-pended as usual.

### Credential-provider ownership

A `pg_provider` / `redis_provider` is **caller-owned by default**: the client
closes every pool and Redis client it built through the provider, never the
provider itself. A caller whose provider exists solely for this client can hand
its teardown over with `close_pg_provider=True` / `close_redis_provider=True`
and drop the outer scaffolding:

```python no-exec — not executed: fragment, `dsn` and `redis_url` are the deployment's own and the provider needs the `aad` extra
from taskq import TaskQ
from taskq.aad import EntraIdProvider

provider = EntraIdProvider(close_credential=True)
tq = TaskQ(
    dsn=dsn,
    pg_provider=provider,
    redis_url=redis_url,
    redis_provider=provider,
    close_pg_provider=True,
    close_redis_provider=True,
)
async with tq:  # close() now also releases the provider, exactly once
    ...
```

The contract:

- **Validation order.** A non-`bool` flag is a `TypeError`;
  `close_redis_provider=True` beside `enable_redis=False` is a `ValueError`;
  then an opt-in with no provider behind it is a `ValueError` (including when
  the connection comes from `dsn=` / `pool=` / `pool_factory=` / `redis_url=` /
  `redis_client=` / `redis_factory=` - ownership is never inferred from an
  opaque source). A provider is never required to expose a release method at
  construction: teardown prefers a callable `aclose()`, falls back to a
  callable `close()`, runs coroutine functions inline, offloads non-coroutine
  callables to a worker thread (awaiting any returned awaitable on the event
  loop), and treats a provider with neither as a clean no-op.
- **Shared providers close once.** One instance serving both stores
  (`pg_provider is redis_provider`) is released exactly once, under any opt-in
  combination of the two flags. Deduplication is by identity: two distinct
  providers that compare equal own two credential sessions and are each
  released, hashable or not.
- **Two-phase ordering.** `close()` drains every current and retired
  `JobsClient`, pool and Redis client to completion **before** it starts any
  provider teardown, so no connection still in use loses its credential.
  Distinct providers close concurrently, each bounded by
  `CLOSE_TIMEOUT_SECS`. `worst_case_close_timeout` reports the total the model
  adds up to; see [Sizing a host lifespan around `close()`](#sizing-a-host-lifespan-around-close).
- **Failure isolation.** A failing or hung provider teardown is logged
  (`provider-teardown-close-error` / `provider-teardown-close-timeout`, with
  `label="client"`), never raised from `close()`, and never blocks a sibling
  provider's close. `CLOSE_TIMEOUT_SECS` bounds the `await`, not an in-flight
  synchronous worker-thread call: when an offloaded sync release outlives the
  deadline, `provider-teardown-close-timeout` carries `offloaded=True` (versus
  `offloaded=False` for a cancelled async coroutine) to signal that the
  background thread may still be running and delay default-executor or process
  shutdown. Repeated and concurrent `close()` calls release each provider once
  and join any in-flight provider drain; cancelling `close()` leaves the drains
  tracked for a retry.
- **One lifecycle.** A released credential cannot be reopened safely, so an
  opted-in client refuses `open()` after `close()` with a `RuntimeError`
  before it invokes any factory. A failed or cancelled `open()` (settings
  resolution, the pool factory, the PostgreSQL floor probe, Redis setup, or
  cancellation mid-open) drains what it acquired first, then releases the
  providers in the same order. Calling `await tq.close()` again from the
  caller's `finally:` block is safe and idempotent: it releases nothing twice
  and joins any tracked drain still in flight. Default clients keep their
  existing reopen and retry semantics untouched.
- **Rotation is not close.** A failed or cancelled `reload_credentials()`
  leaves the serving generation and its provider in place; only `close()`
  releases providers.

### Sizing a host lifespan around `close()`

`close()` runs two sequential phases, each bounded per resource by
`CLOSE_TIMEOUT_SECS` (5 s):

1. **Resource drains, concurrently.** The `JobsClient` (including the Redis
   client on its exit stack), the Redis clients TaskQ built for the current and
   any retired generation, and the pool. A hung pool close is terminated at the
   bound and then drains asyncpg's cancelled maintenance task for up to one
   more second, so this phase models at 6 s.
2. **Delegated provider drains, concurrently.** Only for a client that opted in
   with `close_pg_provider` / `close_redis_provider`: every provider closes
   under the same 5 s bound, all at once, so it adds one step of at most 5 s
   rather than one per provider.

`tq.worst_case_close_timeout` reports that model for the client in hand: 6 s
without delegated provider teardown, 11 s with it (a client wrapping a
caller-owned `pool` never closes that pool, so the model safely over-provisions
by 1 s). Read it before `open()`, and use it to size the outer lifespan or
shutdown timeout the host wraps `close()` in. Any outer shutdown cap below the
reported modelled tail can cut the pool's maintenance drain or Phase 2 provider
teardown short, leaving timed-out closes in the logs and a release that has to
finish later or not at all. Compare that against real platform defaults:
Docker's `stop_grace_period` defaults to 10 s, which is still below the 11 s
provider-delegated tail and can cancel provider release on a hung backend,
whereas Kubernetes's `terminationGracePeriodSeconds` defaults to 30 s.

```python no-exec - not executed: fragment, the host's own shutdown deadline and client are supplied by the application
import asyncio

from taskq.client import worst_case_client_close_timeout

# Before a client exists, for example to configure the server's own lifespan
# timeout: 6.0 without delegated providers, 11.0 with them.
worst_case_client_close_timeout()
worst_case_client_close_timeout(close_providers=True)


async def shutdown(tq):
    # + 5.0 covers scheduling headroom in steady state. On deployments running
    # scheduled credential rotation where close() can land mid-rotation, add
    # one additional pool-close bound (6.0 s at defaults) for provisional
    # cleanup.
    async with asyncio.timeout(tq.worst_case_close_timeout + 5.0):
        await tq.close()
```

The number is a model, not a hard wall-clock guarantee. See
`taskq.client.worst_case_client_close_timeout` for the canonical exclusion
list: event-loop scheduling headroom, pre-publication cleanup of an in-flight
scheduled rotation (cancelling an active scheduled `reload_credentials()`
before publication awaits a bounded provisional pool close of up to one
additional pool-close bound, 6 s at defaults, before Phase 1 starts), a
concurrent explicit `reload_credentials()` holding the reload lock, generator
cleanup for active `watch_reclaims()` / `stream()` iterators, coroutines that
resist cancellation under `asyncio.wait_for`, and a synchronous provider
`close()` that outlives the await bounding it (the bound covers the await, not
the worker thread; such a release logs `provider-teardown-close-timeout` with
`offloaded=True`). In steady state, `+ 5.0` covers scheduling headroom; on
deployments running scheduled rotation where a close can land mid-rotation, add
one additional pool-close bound (6 s at defaults). When close overruns the
model, check those exclusions and the close-timeout logs before attributing it
to a dead or hung backend.

---

## Programmatic settings injection

By default `TaskQ` resolves its configuration from the process environment and
the `.env` cascade. An application that embeds TaskQ — a library inside someone
else's service, or several isolated clients in one process — cannot ask its host
to mutate `os.environ`. For those hosts, `TaskQ(..., settings=...)` accepts the
configuration programmatically:

```python
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings


async def main() -> None:
    # A loaded settings object. load_from_dict builds one without the
    # environment cascade; load_with_overrides deliberately layers over it
    # (see configuration.md). Here the environment supplies the DSN, as in
    # any normal deployment.
    settings = TaskQSettings.load()
    async with TaskQ(settings=settings) as tq:
        print(f"schema: {tq.schema}")


asyncio.run(main())
```

### Accepted forms

| Form | Behaviour |
|---|---|
| `None` (default) | The process environment and `.env` cascade, exactly as `TaskQ` has always resolved them. |
| `TaskQSettings` (including a `WorkerSettings` subclass) | Deep-copied into a detached snapshot at construction; that snapshot's validated values drive the client, with zero `os.environ` or `.env` reads at construction or `open()`. A `WorkerSettings` snapshot keeps its `queues` / `queues_strict` semantics. |
| `Mapping[str, str \| None]` | Field names mapped to raw values, scoped strictly to the settings a client consumes (connection source, schema, Redis, pool/TLS tuning, enqueue lock budgets, and client behaviour fields). A field the client does not read is refused rather than silently ignored. |

A mapping's keys are **settings field names** (`pg_dsn`, `schema_name`,
`redis_url`, …), the same spelling `TaskQSettings.load_with_overrides({...})`
takes. An embedder that wants a fully validated settings object of its own —
rather than a per-surface mapping — builds one with
`TaskQSettings.load_from_dict({...})` (keys are env-var spellings, and nothing
but the dict is read) or `load_with_overrides({...})` (the fields it does not
name keep their ambient env/`.env` values); see
[configuration.md](configuration.md#programmatic-settings-injection).

The mapping form, naming only the fields this client consumes:

```python
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings


async def main() -> None:
    # In a real embedder these values come from the host's own configuration,
    # not from the environment; the loaded settings only stand in for them
    # in this runnable example.
    loaded = TaskQSettings.load()
    client_settings = {
        "pg_dsn": str(loaded.resolved_pg_dsn_pooled),
        "schema_name": loaded.schema_name,
    }
    async with TaskQ(settings=client_settings) as tq:
        print(f"schema: {tq.schema}")


asyncio.run(main())
```

### Fail-fast at construction

An invalid `settings` argument is refused at construction, before any I/O:

- A `TaskQSettings` (or `WorkerSettings`) instance that never ran a load — a
  bare `TaskQSettings()` — raises `ValueError`: its field defaults carry no
  validated topology. Load it first (`load()`, `load_from_dict({...})`, or
  `load_with_overrides({...})`); `TaskQSettings.is_loaded` tells the two
  apart.
- A mapping naming a field `TaskQ` does not read — an unknown name, or a known
  field that belongs to another surface (`admin_port`, `health_token`,
  `reload_interval`, the SSO and worker-only knobs) — raises `ValueError`
  naming the unsupported field(s), so a typo can never silently configure
  nothing.
- Any other type raises `TypeError` naming the accepted forms.

```python no-exec — not executed: fragment, documents refusals that must raise
from taskq import TaskQ
from taskq.settings import TaskQSettings

TaskQ(settings=TaskQSettings())  # ValueError: the instance never ran a load
TaskQ(settings={"admin_port": "8080", "pg_dsn": "postgresql://u:p@h/db"})
# ValueError: unsupported field(s): admin_port
```

### Snapshot discipline

A supplied settings object is deep-copied into a detached snapshot at
construction (the copy keeps a `WorkerSettings` subclass). Every later
`open()`, failed-open retry, and close/reopen reuses that snapshot with zero
environment or `.env` reads — even if `os.environ` changes in between — and
the caller's own instance is never mutated: mutating it or calling its
`reload()` after construction does not move an already-built client. Two
clients built from one settings instance stay isolated from each other.

### Precedence

| Concern | Rule |
|---|---|
| Connection source | Explicit `dsn=`, `pool=`, or `pool_factory=` wins (existing mutual-exclusion rules unchanged). With no explicit source, the settings' explicitly configured, resolved pooled DSN is the dial target; when the settings declare no DSN and no source was given, construction raises `ValueError` instead of silently dialing the localhost default. |
| Schema | Explicit `schema=` > supplied settings' `schema_name` > `"taskq"`. With `settings=None`, the environment / `.env` cascade supplies `schema_name` before that final default. |
| Redis | An explicit `redis_client=`, `redis_factory=` or `enable_redis=False` suppresses the settings' Redis configuration entirely (nothing is dialled); `redis_provider=` instead *consumes* the settings' `redis_url` as the endpoint its factory authenticates to. Otherwise explicit `redis_url=` / `redis_protocol=` win over the settings'; a blank `redis_url=""` is still a `ValueError`. |

`settings.reload_interval` is deliberately **not** honoured on `TaskQ(...)` —
the credential-reload cadence stays a constructor/factory-driven argument
(`reload_interval=`, or a `reload_schedule=` carrying its own `configured`),
which also raises `ValueError` where there is nothing to rebuild (`dsn=` /
`pool=`). A mapping that names `reload_interval` is refused as a non-client
field, per the fail-fast rules above.

---

## `JobsClient`

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
from taskq import TaskQ
from taskq.settings import TaskQSettings

settings = TaskQSettings.load()
async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
    ...  # tq is a TaskQClient-compatible client
```

`JobsClient` is lightweight: it performs no I/O at construction. Create one instance per
application and share it for the lifetime of the process. The connection pool is owned by the
`Backend`, not the client. Creating a `JobsClient` per-request adds unnecessary overhead and does
not provide isolation benefits.

### Constructor

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
class JobsClient:
    def __init__(
        self,
        backend: Backend,
        *,
        clock: Clock | None = None,
        settings: TaskQSettings | None = None,
        capacity_cache_ttl: float = 5.0,
    ) -> None: ...
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `backend` | `Backend` | required | The backend to delegate to. In production this is a `PostgresBackend`. In tests, use `InMemoryBackend`. |
| `clock` | `Clock \| None` | `SystemClock()` | Retained for API compatibility; it stamps nothing on the enqueue path: "immediate" jobs pass `scheduled_at=None` and the backend's server stamps and decides it. Inject a `FakeClock` in tests for the in-memory backend's own sweep/time-travel semantics. |
| `settings` | `TaskQSettings \| None` | `None` | Settings instance threaded through to `JobHandle` for features (e.g. Redis-backed progress fanout) that need config beyond the backend connection. |
| `capacity_cache_ttl` | `float` | `5.0` (`DEFAULT_CAPACITY_CACHE_TTL`) | TTL in seconds of the per-actor `max_pending` capacity cache: how long a cached headroom reading is trusted before it is re-counted from the database. This is the TTL behind the "operator `max_pending` change takes effect fleet-wide within seconds" behavior. |

`InMemoryBackend` and `FakeClock` come from the test-support namespace; see the
[Testing API reference](../api-reference/testing.md) for its full surface.

### `invalidate_actor_capacity_cache()`

```python no-exec — not executed: fragment, names bound by an earlier fence
def invalidate_actor_capacity_cache(self) -> None: ...
```

Drops the cached `actor_config.max_pending` snapshot immediately, so the next
`enqueue()` re-counts headroom from the backend instead of waiting out the
`capacity_cache_ttl`. Not needed in normal operation — staleness is bounded by
the TTL — but it is the escape hatch for ops tooling (and tests) that just
changed the table and cannot wait out the TTL, e.g. a config editor that wrote
a new `max_pending` via `taskq actor-config set` and must see its next enqueue
admit against the new cap immediately:

```python
import asyncio
from datetime import UTC, datetime

from pydantic import BaseModel

from taskq import FakeClock, JobsClient, actor
from taskq.testing.in_memory import InMemoryBackend


class PingPayload(BaseModel):
    n: int = 0


@actor(max_pending=10)
async def ping(payload: PingPayload) -> None:
    print("ping", payload.n)


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=datetime.now(UTC)))
    client = JobsClient(backend)

    handle = await client.enqueue(ping, PingPayload())
    print(handle.job_id)

    # The tool just rewrote a stored max_pending; drop the cached snapshot
    # so the next enqueue re-counts headroom immediately instead of within
    # capacity_cache_ttl (5s by default).
    client.invalidate_actor_capacity_cache()
    print("capacity snapshot dropped; next enqueue re-reads the backend")


asyncio.run(main())
```

The same invalidation is available to any process holding a `JobsClient`;
an operator `taskq actor-config set` on another pod needs no call from this
one — its enqueues pick the change up within the TTL on their own.

### `backend` property

```python no-exec — not executed: fragment, names bound by an earlier fence
@property
def backend(self) -> Backend: ...
```

Returns the injected backend. Exposed so `JobHandle` and tooling can read the backend without
accessing the private `_backend` attribute.

---

## The `TaskQClient` injection type

`TaskQClient` is the structural `typing.Protocol` for a service that enqueues,
queries, cancels, schedules, or inspects jobs. Both `TaskQ` (production) and
`JobsClient` (tests, bound to an `InMemoryBackend`) satisfy it, so application
code can annotate `client: TaskQClient` and take either:

```python
from datetime import UTC, datetime

from taskq import FakeClock, JobFilter, JobPage, TaskQClient
from taskq.client import JobsClient
from taskq.testing.in_memory import InMemoryBackend


async def pending_jobs(client: TaskQClient) -> JobPage:
    return await client.list(JobFilter(status="pending"))


clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
client: TaskQClient = JobsClient(InMemoryBackend(clock=clock))
page = await pending_jobs(client)
assert page.jobs == []
```

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import TaskQ


async def production_client(tq: TaskQ) -> JobPage:
    return await pending_jobs(tq)
```

`TaskQClient` deliberately excludes lifecycle and backend-specific escape
hatches — `open()`, `close()`, `pg_pool`, `redis_client`, `backend`, `actors`,
`stream()`, `watch_events()`, `watch_reclaims()`, `retry_job()`, `schema`, and
`reload_credentials()`. They are lifecycle- or backend-specific rather than
portable consumer operations, so a service that takes a `TaskQClient` must not
depend on them; take the concrete client when it genuinely needs one of those
surfaces.

The protocol is not `@runtime_checkable`: `isinstance()` on a runtime-checkable
protocol tests attribute presence but not signatures, so it would accept a
wrong-shaped client. Use `TaskQClient` in annotations and let the type checker
verify a candidate.

## Redis configuration & the broker probe

Both `TaskQ` and `JobsClient` expose a zero-I/O configuration predicate and a bounded
connectivity probe, so callers can gate optional Redis behaviour and run readiness
checks without reaching into private attributes:

```python no-exec — not executed: fragment, names bound by an earlier fence
@property
def redis_configured(self) -> bool: ...


async def ping_redis(self, *, timeout: float = 2.0) -> bool: ...
```

### `redis_configured`

`True` when a Redis client is configured — a caller-supplied `redis_client=`, the one
TaskQ/JobsClient builds from `redis_url=`, or the credential-backed one it owns through
`redis_factory=` / `redis_provider=` — `False` otherwise. It performs **no I/O** and
is usable on `TaskQ` before `open()` (it reads the constructor's Redis configuration) and
after `close()` (it still reports the configuration; it is a configuration predicate, not
a liveness check). `JobsClient` has no pre-`open()` state, and its `close()` drops the
handle, so the predicate reads `False` there. It says nothing about broker reachability —
that is what `ping_redis()` is for.

### `ping_redis()`

Sends one `PING` to the broker, bounded by `timeout` seconds (default 2.0), and returns
`True` on `PONG`. Safe to call repeatedly; it never closes or replaces the
client and never calls `initialize()` itself. On a lazily opened handle, the
first probe may perform the driver's deferred initialization. Error semantics:

| Outcome | When |
|---|---|
| `True` | The broker answered `PONG` within `timeout`. |
| `ValueError` | `timeout` cannot bound a probe: a `bool`, a non-number, `NaN`/`inf`, or `<= 0`. Rejected before `PING` is sent. |
| `TimeoutError` | The probe exceeded `timeout`; the scheduler's timeout is chained as `__cause__`. |
| `RuntimeError("Redis is not configured on this client")` | Redis is unconfigured — deliberately **never** returns `False`, which would conflate a PG-only deployment with a broker outage. Guard with `redis_configured` or `redis_client is not None`. |
| `ClientNotOpenError` (a `RuntimeError` subclass, `TaskQ` only) | Called before `open()` or after `close()`. |
| Driver errors (`redis.RedisError`, `OSError`, …) and `asyncio.CancelledError` | Propagate unchanged. |

```python
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings


async def main() -> None:
    settings = TaskQSettings.load()

    tq = TaskQ(
        dsn=str(settings.resolved_pg_dsn_pooled),
        redis_url=str(settings.redis_url) if settings.redis_url else None,
    )
    # Zero I/O, valid before open(): gate optional Redis wiring on it.
    print(f"redis configured: {tq.redis_configured}")

    async with tq:
        if not tq.redis_configured:
            print("redis not configured; skipping broker probe")
            return
        from redis.exceptions import RedisError

        try:
            healthy = await tq.ping_redis(timeout=2.0)
            print(f"redis reachable: {healthy}")
        except (TimeoutError, OSError, RedisError) as exc:
            print(f"redis unavailable: {exc}")


asyncio.run(main())
```

### Deferring the eager open

By default `open()` calls `initialize()` on the Redis client TaskQ owns and
turns a failure into a failed open. Passing `lazy_redis_open=True` skips that
eager `initialize()` call and is accepted for every owned shape (`redis_url`, a
supplied `settings` URL, `redis_factory`, or `redis_provider`).

TaskQ-built pooled clients (`redis_url`, a supplied `settings` URL, and
`redis_provider`) already connect on first command because `redis-py`'s pooled
`Redis.initialize()` is a no-op. As a result, `lazy_redis_open=True` only
changes broker-connection timing for a custom `redis_factory` returning a
dialing client (such as a single-connection client or a cluster), and a
successful `open()` is never itself proof of Redis readiness (call
`ping_redis()` for readiness checks).

```python no-exec - not executed: fragment, `dsn` and `redis_url` are the deployment's own configuration
import redis.asyncio as redis_async

from taskq import TaskQ


async def make_single_connection_redis() -> redis_async.Redis:
    return redis_async.Redis.from_url(redis_url, single_connection_client=True)


lazy = TaskQ(
    dsn=dsn,
    redis_factory=make_single_connection_redis,
    lazy_redis_open=True,
)
await lazy.open()  # skips the dialing initialize(); first command connects
```

What the flag does not change:

- **Ownership and teardown.** The handle is owned and closed exactly as before;
  `aclose()` on a never-initialized client is a clean no-op, and every
  generation is still closed exactly once.
- **The factory still runs.** A `redis_factory` / `redis_provider` is invoked at
  `open()`, and a provider's build-time credential preflight
  (`provider.get_redis_credential()`) still runs once per build; both the
  factory call and provider credential acquisition retain their timeouts in lazy
  mode. An unreachable credential issuer still fails the open; TaskQ defers only
  the client's eager `initialize()`, not the factory or its preflight.
- **Rotation stays eager.** `reload_credentials()` always initializes
  replacement clients eagerly before publication, so a rotation never publishes
  a handle nobody has verified, and a failed replacement drains while the live
  generation keeps serving.
- **A caller-owned handle is never initialized.** `lazy_redis_open=True` beside
  `redis_client=` is a `ValueError`, as is `enable_redis=False`, as is having no
  owned Redis source at all (an ambient `TASKQ_REDIS_URL` without `settings` or
  `redis_provider` is not one: an ordinary client never resolves it). A
  non-`bool` is a `TypeError`.

Validation runs at construction, before any factory is built: the non-`bool`
`TypeError` comes first, then the conflicts with `redis_client=` and
`enable_redis=False`, and the missing-owned-source check runs after settings
resolution, so a `redis_provider` without an endpoint still reports its own,
more specific "requires 'redis_url'" error.

When `lazy_redis_open=True` skips a dialing `initialize()`, the first operation
(or `ping_redis()`) raises the driver error if the broker is unreachable, never
`False`, and never closes or replaces the handle, so the next call retries on
the same client.

---

## `enqueue()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def enqueue(
    self,
    ref: ActorRef[P, R],
    payload: P,
    *,
    queue: QueueName | None = None,
    allow_unregistered: bool = False,
    scheduled_at: datetime | None = None,
    priority: int | None = None,
    schedule_to_close: datetime | None = None,
    start_to_close: timedelta | None = None,
    heartbeat_timeout: timedelta | None = None,
    identity_key: IdentityKey | None = None,
    fairness_key: str | None = None,
    idempotency_key: IdempotencyKey | None = None,
    idempotency_scope: str | None = None,
    trace_id: str | None = None,
    span_id: str | None = None,
    metadata: dict[str, object] | None = None,
    tags: list[str] | None = None,
    connection: "asyncpg.Connection | PoolConnectionProxy | None" = None,
) -> JobHandle[R]: ...
```

Serialises the payload through `ref.payload_type`, enqueues the job, and returns a typed
`JobHandle[R]`.

### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ref` | `ActorRef[P, R]` | required | The actor to dispatch. |
| `payload` | `P` | required | The payload model instance. Re-validated through `ref.payload_type` before insertion. |
| `queue` | `QueueName \| None` | `ref.queue` | Override the actor's default queue **for this job's first placement only**; retries and every other re-pend route by the actor's current queue assignment; see [Queue overrides: first placement only](#queue-overrides-first-placement-only). Must match `[A-Za-z0-9_][A-Za-z0-9_.-]*` (note `:` is excluded; it separates segments in the `taskq:global:queue:` concurrency-cap namespace). |
| `allow_unregistered` | `bool` | `False` | Per-call escape from `TASKQ_QUEUES_STRICT` for genuinely dynamic queue names that no registered actor assignment predicts. The unserved-queue warning still logs on an escaped call; inert when strict mode is off. |
| `scheduled_at` | `datetime \| None` | `None` | When to make the job eligible for dispatch. `None` means immediate: the backend's server stamps `scheduled_at` and decides `pending`/`scheduled` (the single-arbiter rule; immune to app↔DB clock skew). Pass a future **timezone-aware** `datetime` for deferred execution; naive datetimes raise `ValueError`. |
| `priority` | `int \| None` | `None` | Dispatch priority. Higher values are dispatched first within the same queue. |
| `schedule_to_close` | `datetime \| None` | derived from `retry.time_budget` | **Deprecated** (emits `DeprecationWarning`): an absolute datetime crosses clock domains (the app clock that produced it vs the database clock that evaluates it) and can misbehave under skew. Declare `retry.time_budget` on the actor instead: the interval form is anchored to the database clock. When supplied (timezone-aware; naive raises `ValueError`) it overrides the `time_budget`-derived interval. Hard deadline: if the job has not reached a terminal state by this datetime it fails with `DeadlineExceeded`. |
| `start_to_close` | `timedelta \| None` | `None` | Per-attempt execution timeout measured from when the worker locks the job, enforced via `asyncio.wait_for` around the actor invocation. Distinct from `schedule_to_close`; see [`start_to_close` vs `schedule_to_close`](retries.md#7-start_to_close-vs-schedule_to_close) for the precedence chain and full explanation. |
| `heartbeat_timeout` | `timedelta \| None` | `None` | Per-job holder-liveness promise, enforced by the leader's reclaim sweep: a running job whose holder has been silent (no heartbeat) past this timeout is crash-reclaimed even while its global `TASKQ_LOCK_LEASE` is still valid: the shorter of the two deadlines governs. Must be `> 0` (a zero-or-negative value anchors the deadline in the past and reclaims a healthy job on the first sweep tick). Size it `>= 2x` the fleet's `TASKQ_HEARTBEAT_INTERVAL`: the per-job analogue of the `lock_lease >= 4 x heartbeat_interval` invariant (see [workers.md](workers.md)). The reclaim event rides the existing `reason='lock_expired'` outbox channel with `cause='heartbeat_timeout'`. |
| `identity_key` | `IdentityKey \| None` | `None` | Opaque string identifying the logical entity this job belongs to (e.g. `"account:42"`). Required for `unique_for` deduplication to take effect. Also used for fairness scheduling. |
| `fairness_key` | `str \| None` | `None` | Partitions the dispatch order so no single key monopolises the queue. **Requires the target queue to be in `round_robin` mode** (`taskq queues set-mode <queue> round_robin`); on the default `strict_fifo` the key is stored and ignored. See [workers.md](workers.md#queue-dispatch-modes). |
| `idempotency_key` | `IdempotencyKey \| None` | `None` | String preventing duplicate insertion, unique within its `idempotency_scope`. See [Idempotency key](#idempotency_key). |
| `idempotency_scope` | `str \| None` | `None` | Namespacing scope for `idempotency_key`. `None` or `""` means the global/default scope (preserves prior global-dedupe behavior). An explicit scope (e.g. a run/batch/epoch id) allows the same business key in different scopes to both succeed. ≤ `idempotency_key_max_bytes` (default 1024 UTF-8 bytes). |
| `trace_id` | `str \| None` | extracted from OTel span | Trace ID for distributed tracing. Automatically extracted from the active OTel span when one is valid; pass explicitly to override. |
| `span_id` | `str \| None` | extracted from OTel span | Span ID for distributed tracing. See `trace_id`. |
| `metadata` | `dict[str, object] \| None` | `{}` | Per-job metadata stored in the `jobs.metadata` JSONB column. Merged with the library-injected `singleton` key when applicable. The caller's dict is never mutated. **Reserved keys are stripped, not rejected**: `batch_id`, `cron_schedule_id`, and `root_job_id` are silently removed from caller-supplied metadata (a caller cannot self-assert batch membership, cron provenance, or fan-out ancestry) — every other key lands as written. |
| `tags` | `list[str] \| None` | `[]` | Per-job tags stored in `jobs.tags text[]`. Must match `\A\w(?:[\w\-:]*\w)?\Z` (1-255 chars; interior colons allowed for namespaced tags like `tenant:acme`). Used for filtering and categorization in queries and the admin UI. See [Tags](#tags). |
| `connection` | `asyncpg.Connection \| PoolConnectionProxy \| None` | `None` | Caller-owned PostgreSQL connection (raw or pool-acquired) to run the job INSERT on instead of checking out from the pool. Inside `async with conn.transaction():`, the job commits or rolls back atomically with surrounding domain writes; a second concurrent write on the same in-flight connection is refused with `ConcurrentConnectionError`. See [Transactional enqueue (`connection=`)](#transactional-enqueue-connection). |

### Queue overrides: first placement only

A `queue=` override governs **where a consumer first claims the job**: nothing more. The row is
placed on that queue with its label and is dispatched by that queue's consumers for its first
attempt. The moment the job is handed back to the fleet by anything other than a fresh enqueue (
a failure retry, an admission-denial or actor snooze, a crash reclaim, a shutdown interrupt, an
operator `retry_job`), it is routed at dispatch by the actor's **current stored queue
assignment** (`actor_config.queue`), not by the label it still carries.

The label is kept as the audit trail of first placement, so be aware when reading job listings
(admin UI, CLI): the `queue` column shows that label, and after a retry it no longer names the
queue that will claim the row. The queue that **will** claim it is the actor's current
assignment: the same routing queue the stranded-jobs detectors and the queues overview group
by.

Fleet-wide queue-cap admission follows that same claim-time routing queue: the cap a re-pended
row is admitted against is its actor's current assignment's cap, never the historical label's —
see [Rate Limiting: At dispatch time](rate-limiting.md#at-dispatch-time) for the full rule.

Concretely: `enqueue(ref, payload, queue="gpu")` for an actor whose home queue is `default` puts
the first attempt in front of `gpu` consumers, and, if that attempt fails, the retry is
claimable by `default` consumers only. The override is **not** a durable affinity: it does not
follow the job across attempts, and it is not re-applied by any retry path.

This is a deliberate routing contract, not an oversight, and it is what keeps a queue move safe:
`taskq actor-config move-queue` (see [ActorConfig sync](workers.md#actorconfig-sync)) rewrites an
actor's stored assignment in one operator action, and every re-pended row of that actor follows
the new assignment immediately; otherwise the move's left-behind tail (running jobs that
re-pend after the flip) would be claimable only by consumers of the queue the operator just
retired, and would strand the moment that queue's last consumer goes away. The same mechanism
that rescues moved jobs is the one that retires your override after the first attempt.

If you need a job class to run on dedicated consumers for its whole life:

- **Put the actor on that queue**: declare `@actor(queue="gpu")` (or move it there with
  `taskq actor-config move-queue`) and let every placement, first or retried, route there. This
  is the supported way to express resource affinity.
- A per-job `queue=` override is for steering **first placement** only (for example landing a
  one-off job on a warm pool) and must not be relied on to keep a job off the actor's home
  queue after a retry.


### Enqueue evaluation order

Each call to `enqueue()` runs these checks in order. A match at step 1 short-circuits all
remaining steps. Later steps only execute when earlier ones did not match or raise.

1. **Payload validation**: Pydantic re-validates the payload through `ref.payload_type`. Raises
   `PayloadValidationError` on failure (non-retryable).
2. **`unique_for` dedup check**: if `identity_key` is provided and the actor has `unique_for`
    set, scans for an existing job with the same `(actor, identity_key)` within the window and the
    configured `unique_states`. On match, returns the existing handle with `was_existing=True` and
    skips all remaining steps. The check-then-insert is serialized per
    `(schema, actor, identity_key)` by a transaction-scoped advisory lock (keyed
    `taskq:unique_for:<schema>:<actor>:<identity_key>`, hashed via `hashtextextended`), so two
    producers racing on the same logical entity cannot both insert: the loser's preflight finds
    the winner's row and returns it as the dedup hit. The lock **wait is bounded**: 5 s by
    default, tunable with `TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS` (see the `max_pending` paragraph
    below for how pools the `TaskQ` client builds itself deliver a widened budget): the
    acquire is two-tier: an uncontended producer pays exactly one
    `pg_try_advisory_xact_lock` statement; a contended one queues
    server-side (Postgres' own lock scheduler hands the lock to the next waiter as each holder's
    transaction ends), with the wait bounded by a `lock_timeout` set inside a savepoint (and
    restored before the savepoint releases, so nothing leaks to the caller's later statements),
    plus a client-side backstop that bounds the network-black-hole case where the server never
    answers. A producer that exhausts the budget gets `UniqueForLockTimeoutError` (this enqueue
    wrote nothing; on a caller-owned transaction durability is the caller's decision) instead of
    queueing indefinitely behind a same-key stampede or a black-holed holder. That error is
    deliberately **not** in the `BackpressureError` family: nothing about capacity is wrong;
    the dedup answer for one identity could not be determined in time, but it still records
    against the `taskq.backpressure.errors` counter under its own
    `kind='unique_for_lock_timeout'` label, so the refusal shows up on an operator's dashboard
    without tripping alerts keyed on the capacity kinds; alerting meant for capacity pressure
    must filter on the `kind` label rather than the raw counter. The correct response is to
    **retry the same enqueue**: once the winner's row is visible, the retry typically returns it
    as a dedup hit (`was_existing=True`). `0` or less disables the bound entirely (the unbounded
    queueing
    behavior), matching Postgres' own `lock_timeout = 0` convention.
3. **Singleton pre-flight**: if `ref.singleton` is `True`, checks for an existing active job for
   this actor. Raises `SingletonCollisionError` on collision — **including the actor's own
   self-enqueued successor** (a singleton tick that enqueues its own next round collides with
   itself; the working shapes are in [actors.md's singleton section](actors.md#singleton-actors)).
   Cron fires carry the same
   `metadata["singleton"]` stamp and pre-flight as client enqueues
   (see [Cron Scheduling: singleton and `max_pending` interaction](cron.md#singleton-and-max_pending-interaction)).
 4. **`max_pending` count check**: if `ref.max_pending` is set, counts `pending + scheduled` jobs
    for this actor. Raises `MaxPendingExceededError` when `count >= max_pending`. Single enqueues
    are **exact under concurrency**: the count and the INSERT are serialized per `(schema, actor)`
    by a transaction-scoped advisory lock (the same two-tier mechanism `unique_for` uses: one
    try-lock statement when uncontended, a server-side bounded blocking acquire when contended),
    so concurrent producers cannot slip between the check and the insert. The lock wait is
    bounded: 5 s by default, tunable with `TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS` (its
    `unique_for` and `idempotency_key` siblings are `TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS` and
    `TASKQ_IDEMPOTENCY_LOCK_TIMEOUT_MS`): a producer that cannot acquire the lock within its
    budget gets `MaxPendingLockTimeoutError` instead of queueing behind every other racer, so
    burst tail latency is capped by the budget rather than growing linearly with the number of
    producers, while contended racers still queue server-side (draining at holder-release rate,
    not at a client poll cadence), so realistic bursts are admitted rather than shed. Treat the
    timeout exactly like a cap rejection: retry later or shed load (both errors sit in the
    `BackpressureError` family and both record against the `taskq.backpressure.errors` counter).
    `0` or less disables the bound entirely, matching Postgres' own `lock_timeout = 0`
    convention.

    On pools the `TaskQ` client builds itself (the `dsn=` and `pg_provider=` constructions),
    the pool's per-query `command_timeout` has a 10 s floor (`_CLIENT_POOL_COMMAND_TIMEOUT_SECS`
    in `src/taskq/client/_taskq.py`), and each lock budget is delivered clamped to 80% of that
    bound (`bounded_lock_budget_ms` and `_LOCK_BUDGET_COMMAND_TIMEOUT_SHARE` in
    `src/taskq/connections.py`): an 8 s share at the floor, which exceeds the 5 s default budget
    (`max_pending_lock_timeout_ms` in `src/taskq/settings.py`), so the shipped defaults are
    delivered in full. The margin is what lets the server-side `lock_timeout` fire, and the
    typed error reach you, before the pool's client-side timer would end the wait as a bare
    `TimeoutError`. Widening a budget past its 5 s default re-derives the pool's bound upward
    (`lock_budget_command_timeout_secs` in `src/taskq/connections.py`): the widened budget keeps
    the same 80% share, so the bound moves only once a budget exceeds the 8 s share the floor
    already affords, and a larger `TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS` (or its siblings) takes
    effect end to end; budgets at or below the defaults change nothing about the pool. The knobs
    resolve through the same layers the worker reads: process environment, then the `.env`
    cascade, with
    `DOTENV_OVERRIDE`/`DOTENV_READ_DOTFILES`/`DOTENV_READ_ENVIRON` honored, so a widening
    set only in `.env` reaches the client pool's bound exactly as it reaches the worker's
    server-side budgets. `0` or less asks the
    server to wait indefinitely, which no client-built pool can honor; its per-query bound
    still applies, so on that construction set a large finite value instead. Caller-supplied
    pools (`pool=` / `pool_factory=`) keep their own `command_timeout` and budgets are
    delivered as configured; keep your pool's per-query bound above any budget you widen.

    Bulk paths (`enqueue_batch`,
    `enqueue_batch_fast`) and cron suppressions deliberately do **not** take the lock: their
    aggregated pre-insert count is exact for the batch it admits but **approximate under
    concurrency**: separate bulk connections can still race the count and the insert, and the
    overshoot is bounded by the number of racing batches (documented, not silent). Crons and
    single-process producers therefore stay exact in practice.

   Operational note: the lock exists only for capped actors on the single-enqueue path, is keyed
   `taskq:max_pending:<schema>:<actor>` (hashed via `hashtextextended`), and is transaction-scoped.
   On a connection TaskQ opens and commits itself for the enqueue, it shows in `pg_locks` only for
   the duration of that contended enqueue. But when the enqueue runs on a **caller-owned, already
   open transaction** (the shape `ctx.jobs` uses for a transactional actor's sub-enqueue), the
   lock is held until *that caller's* commit or rollback, not released early. A transactional
   actor's `start_to_close` is unbounded by default, so a sub-enqueue to a capped actor early in
   the actor body can hold the lock for the actor's entire run. Any other producer to that same
   actor queues behind the whole parent transaction and can hit `MaxPendingLockTimeoutError` even
   though the actor is nowhere near its cap. This is deliberate: releasing the lock before the
   caller's commit would let the count and the insert drift apart across the caller's own
   uncommitted work, but it means the lock's true duration is the caller transaction's lifetime,
   not "one contended enqueue," whenever the caller supplies the connection. Actors without
   `max_pending` never touch it. **In-memory backend note:** `InMemoryBackend` enforces
   `max_pending` with a plain in-process count and takes no advisory lock at all, so
   InMemoryBackend-based tests cannot reproduce or catch a regression of this transactional-holder
   lock-duration cost; only a Postgres-backed test observes it.
5. **`idempotency_key` upsert**: if `idempotency_key` is provided and matches an existing row
   **of the same actor**, returns the existing handle with `was_existing=True`. A match on
   another actor's row raises `IdempotencyKeyActorMismatchError` (see below).
6. **Job INSERT**: inserts the new row and returns a handle with `was_existing=False`.

### `idempotency_key`

- Keys are unique within their `idempotency_scope` (composite
  `(idempotency_scope, idempotency_key)` uniqueness). The default scope
  (`None` or `""`) preserves the prior global-dedupe behavior exactly.
  Pass an explicit scope (e.g. a run/batch/epoch id) to allow the same
  business key in different scopes to both succeed, decoupling the dedupe
  horizon from `prune_retention_*`. Namespace keys to avoid collisions
  between actors: `"send_receipt:order_123"`, not `"order_123"`.
- **A hit on another actor's job is refused, not returned.** Uniqueness is
  per scope across *all* actors, so `enqueue(send_receipt, key="order-1")`
  after `enqueue(refund, key="order-1")` finds the refund's row. That is not a
  dedup of the receipt job, and handing back the refund's handle (whose
  `.result()` is the refund's) would be indistinguishable from one, so the
  enqueue raises `IdempotencyKeyActorMismatchError`, naming both actors and
  the existing job id, with nothing enqueued. In `enqueue_batch` the refusal
  is all-or-nothing: the whole batch is withdrawn, like a singleton
  collision, so it can be resubmitted after fixing the key without
  duplicating its other items. `enqueue_batch_fast` classifies its COPY
  abort the same way: a pair held by another actor raises the mismatch error
  (with `existing_job_id=None` when the holder was an earlier item of the
  same batch, whose row never persisted) and only a same-actor pair raises
  `DuplicateIdempotencyKeyError`. (Other queue libraries fold the actor or
  worker into their unique key, so their index itself rejects a
  cross-actor hit; TaskQ's index cannot include the actor
  without a migration, so the hit is checked instead.) The same-actor case
  is unchanged: the existing handle comes back with `was_existing=True`.
- Maximum length: **1024 UTF-8 bytes** (`TASKQ_IDEMPOTENCY_KEY_MAX_BYTES`, raisable to 1300). The bound is the composite unique index `jobs_idempotency_scope_key_uniq`: a Postgres btree v4 entry cannot exceed 2704 bytes, counted encoded, so the cap is in bytes, not characters.
- Empty strings and whitespace-only strings raise `ValueError` before any backend call.
- **No TTL.** `idempotency_scope` decouples the dedupe horizon by *namespace*, not by *time*;
  there is no `idempotency_ttl` parameter. A key within a scope still dedupes **until pruned**,
  same as before scope existed, just confined to that namespace. This is deliberate: a real
  sliding-window TTL cannot be enforced by a single static unique index. TaskQ uses scope
  to decouple the horizon, preserving the atomic `ON CONFLICT` insert. Need "dedupe for an
  hour, not forever"? Encode the window into the scope string yourself for now.
- **Rolling-deploy note:** mid-upgrade (the `pre` migration applied, `post` not yet), reusing a
  key under two *different* scopes raises `ScopedIdempotencyMigrationPendingError` instead of
  silently deduping against the wrong scope's job, in either direction, so an unscoped call
  that reuses a key first written under a non-default scope raises it too. Only brand-new keys
  and same-scope repeats are unaffected. The error message tells the operator to run
  `taskq migrate up --phase post`.

**Migrating from key-string embedding to scopes.** If you previously embedded a run/batch id into
the key string to work around global uniqueness, move it to the scope and keep the key as the
pure business key:

```python no-exec — not executed: fragment, names bound by an earlier fence
# Before: run id baked into the key string
await client.enqueue(
    sync_actor,
    payload,
    idempotency_key=f"fetch:{sync_run_id}:{doc.id}",
)

# After: scope carries the run id, key carries the business key
await client.enqueue(
    sync_actor,
    payload,
    idempotency_key=f"fetch:{doc.id}",
    idempotency_scope=sync_run_id,
)
```

Both forms dedupe within one run; the scoped form additionally lets the same `doc.id` be
re-fetched by a *later* run without waiting for prune. Note the two forms do **not** dedupe
against each other: a key written as `fetch:{run}:{doc}` is a different key than `fetch:{doc}`
in scope `{run}`. Cut over per-actor at a quiet point, or keep the old embedding for in-flight
runs and scope only new ones.

- `idempotency_key` does **not** bypass `max_pending`. The `max_pending` count check (step 4)
  runs **before** the idempotency-key upsert (step 5). On the **first** call with a new key,
  `max_pending` is evaluated normally: if the queue is full, `MaxPendingExceededError` is
  raised and the job is not inserted. The same applies to a **duplicate** key: re-enqueuing
  with a key that already exists raises `MaxPendingExceededError` when the actor is at its
  cap - the cap check fires first, so the dedupe upsert never runs and the existing
  `JobHandle` is not returned past a full queue. Only on a queue with headroom does a
  duplicate key return the existing handle at the upsert. Only `unique_for` (step 2)
  bypasses `max_pending` unconditionally.

### Dedup is status-blind; `unique_for` is not

The two mechanisms differ in one property that decides which of them a given job wants, and the
difference is not a matter of degree.

**`idempotency_key` has no status predicate.** The insert arbitrates with
`ON CONFLICT (idempotency_scope, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING` —
that `WHERE` clause matches the partial unique index, it is not a filter on `status`. A key
therefore collides against a row in **any** status, `succeeded` and `failed` included, for as long
as the row exists in `jobs` (see [No TTL](#idempotency_key) above; the horizon is
`prune_retention_*`). The collision is silent and successful: `DO NOTHING` fires, the follow-up
SELECT returns the old row, and you get a handle with `was_existing=True` for a job that may have
finished weeks ago.

**`unique_for` does filter on status** — it matches only `unique_states` (default
`("pending", "scheduled", "running", "succeeded")`) inside the window — but the preflight runs only
when **both** `unique_for` and `identity_key` are present. Supply one without the other and dedup
is silently off: both `JobsClient.enqueue` and `SubJobEnqueuer.enqueue` log a once-per-actor
`actor_config_unique_for_ignored` warning and enqueue a fresh job — a warning, not a silence, but
one most callers never grep for.

That gives each role in a job chain a different correct answer:

| Role | Wants | Why |
|---|---|---|
| **A recurring root** (cron fire, trigger) | `unique_for` + `identity_key`; **no** `idempotency_key` | Status-scoped dedup: suppresses a second chain while one is live **and** while a completed run is still inside the `unique_for` window — the default `unique_states` include `succeeded`, so a root also blocks on its own `succeeded` row within the window. Size the window to the cadence you want, or narrow `unique_states` if a finished run should not block the next fire. A stable `idempotency_key` here dedups onto the first-ever run forever; a fresh key dedups nothing. |
| **A self-continuation successor** (the same actor enqueuing its next step) | `idempotency_key` **containing the advancing value** (cursor, page, step); **no** `unique_for` | The key must differ from its predecessor's or it collapses onto that `succeeded` row and the chain stops. `unique_for` would dedup it against its own still-`running` parent. |
| **A per-item child** (one job per row) | `idempotency_key` from the run id plus the item id | Makes a parent retry a no-op per already-enqueued item. |

The failure that follows from getting the middle row wrong has no error and no failed job: the
enqueue returns a handle, the chain simply never advances. Guard against it by asserting
`was_existing is False` on a successor enqueue, or by keeping the advancing value in the key by
construction. The chain-level treatment is in
[sweeps.md — Idempotency by role](sweeps.md#idempotency-by-role).

### `unique_for` and `singleton` interaction

`singleton=True` and `unique_for` can coexist on the same actor. They enforce different
constraints:

- `singleton=True` blocks a second enqueue as long as **any** active job for this actor exists,
  regardless of `identity_key`.
- `unique_for` + `identity_key` deduplicates within the configured window **per identity**.

When both are set and `identity_key` is provided, `unique_for` is evaluated first (step 2). A
dedup hit returns the existing handle without reaching the singleton pre-flight check at step 3.
If the `unique_for` window has elapsed and a new job is being inserted, the singleton check at
step 3 fires and may raise `SingletonCollisionError`.

### `was_existing`

`JobHandle.was_existing` is `True` when either the `unique_for` dedup (step 2) or the
`idempotency_key` upsert (step 5) matched an existing job row. Use this instead of comparing
`created_at` timestamps to detect a deduplicated return:

```python no-exec — not executed: fragment, names bound by an earlier fence
handle = await client.enqueue(my_actor, payload, idempotency_key="order-123")
if handle.was_existing:
    print("job already enqueued, reusing:", handle.job_id)
```

The same field is set for `unique_for` dedup:

```python no-exec — not executed: fragment, names bound by an earlier fence
handle = await client.enqueue(
    sync_account,
    SyncPayload(account_id="acct_123"),
    identity_key="acct_123",
)
if handle.was_existing:
    print("deduplicated within unique_for window:", handle.job_id)
```

### OTel trace propagation

When an active OTel span is valid, `trace_id` and `span_id` are extracted automatically. Pass
`trace_id=` and `span_id=` explicitly to override or to propagate an external trace context.

### Transactional enqueue (`connection=`)

Pass an `asyncpg.Connection` — or a pool-acquired `PoolConnectionProxy`, what
`async with pool.acquire() as conn:` yields — via `connection=` to run the job
INSERT on your own database connection instead of checking one out from
TaskQ's pool. Both `TaskQ.enqueue()` and `JobsClient.enqueue()` accept
`connection=` as a keyword-only parameter, as do the batch doors
(`enqueue_batch`, `enqueue_batch_streaming`, `enqueue_batch_fast`) and the
in-actor `ctx.jobs` enqueuer (`SubJobEnqueuer.enqueue`, `enqueue_batch`).

- **One connection, one unit of work:** a connection that carries transaction
  state is never shared across concurrent units of work. asyncpg allows one
  operation per connection at a time; overlapping writes surface as a raw
  `asyncpg.InterfaceError` and can strand your open transaction. Every
  transactional-enqueue door refuses an overlapping second write up front with
  `ConcurrentConnectionError` (a `TaskQError`) — the write already in flight
  is unaffected, and the refused caller's transaction stays usable. Give each
  concurrent task its own connection (acquire one per task from the pool), and
  await writes on a shared connection sequentially.
- **Atomic commit and rollback:** Inside `async with conn.transaction():`, your domain writes and
  the job row commit together or roll back together.
- **Transactional wake `NOTIFY`:** The `jobs` INSERT trigger's `pg_notify` wake signal is
  transactional in PostgreSQL — idle workers receive the wake only after your outer transaction
  commits, and receive nothing if it rolls back.
- **Advisory locks (`unique_for`, `max_pending`):** Transaction-scoped advisory locks taken during
  the enqueue are held until your outer transaction commits or rolls back. Keep caller transactions
  short and avoid external network I/O while holding the transaction open.
- **Savepoint isolation:** When `connection` is already in a transaction, `singleton` collisions
  (`SingletonCollisionError`) and bounded `idempotency_key` speculative-lock waits
  (`IdempotencyKeyLockTimeoutError`) run inside a PostgreSQL savepoint. Catching the error rolls
  back only the savepoint and leaves your outer transaction usable. Cross-actor
  `IdempotencyKeyActorMismatchError` also leaves your outer transaction intact.
- **Bare connections:** Passing a connection that is not currently inside a transaction
  (`not conn.is_in_transaction()`) autocommits plain enqueues directly and opens a short internal
  transaction for `max_pending` and `unique_for` preflight checks.
- **In-memory testing:** `InMemoryBackend` accepts `connection=` via `enqueue_with_conn` with full
  idempotency, mismatch, singleton, and `unique_for` parity, without simulating SQL transaction
  rollback. The concurrency refusal is identical on both backends.

```python
import asyncio
import asyncpg
from pydantic import BaseModel
from taskq import TaskQ, actor
from taskq.migrate import apply_pending_locked
from taskq.settings import TaskQSettings


class ReceiptPayload(BaseModel):
    order_id: str


@actor(queue="billing")
async def send_receipt(payload: ReceiptPayload) -> None:
    print(f"sending receipt for {payload.order_id}")


async def main() -> None:
    settings = TaskQSettings.load()
    schema = str(settings.schema_name)

    conn = await asyncpg.connect(str(settings.resolved_pg_dsn_direct))
    try:
        # phase=None applies every migration phase, matching `taskq migrate up`.
        await apply_pending_locked(conn=conn, schema=schema, phase=None)
        await conn.execute(
            f'CREATE TABLE IF NOT EXISTS "{schema}".orders (order_id TEXT PRIMARY KEY)'
        )

        async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled), schema=schema) as tq:
            async with conn.transaction():
                await conn.execute(
                    f'INSERT INTO "{schema}".orders (order_id) VALUES ($1)',
                    "ord_101",
                )
                handle = await tq.enqueue(
                    send_receipt,
                    ReceiptPayload(order_id="ord_101"),
                    idempotency_key="receipt:ord_101",
                    connection=conn,
                )

            # Both the domain row and the job row are now committed together.
            stored = await tq.get(handle.job_id)
            assert stored is not None
            print(f"committed order and job {stored.job_id}")
    finally:
        await conn.close()


asyncio.run(main())
```

---

## `enqueue_batch()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def enqueue_batch[R: BaseModel | None](
    self,
    items: Sequence[EnqueueItem[R]],
    *,
    batch_id: UUID | None = None,
    connection: "asyncpg.Connection | PoolConnectionProxy | None" = None,
    failure_policy: BatchFailurePolicy | None = None,
    finalizer: EnqueueItem[Any] | None = None,
) -> BatchHandle[R]: ...
```

Enqueues multiple jobs in a single batched INSERT and returns a `BatchHandle` containing one
`JobHandle` per item, typed by the items' result model (see [`BatchHandle[ResultT]`](#batchhandleresultt)).

All items share a single `batch_id` UUID written into each job's `metadata.batch_id` field.
Supply `batch_id` to set it explicitly; omit it and a UUIDv7 is generated automatically.

### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `items` | `Sequence[EnqueueItem[R]]` | required | 1-1000 items to enqueue. |
| `batch_id` | `UUID \| None` | auto-generated UUIDv7 | Shared identifier for all jobs in this batch. |
| `connection` | `asyncpg.Connection \| PoolConnectionProxy \| None` | `None` | Specific connection to use (raw or pool-acquired); useful for transactional enqueues. |
| `failure_policy` | `BatchFailurePolicy \| None` | `None` | Abort the batch after observing a run of consecutive job failures. See [Batch failure policies](#batch-failure-policies). |
| `finalizer` | `EnqueueItem[Any] \| None` | `None` | A job enqueued alongside the batch and dispatched immediately; the in-actor `wait_for_batch` snooze pattern gates on child-job completion. See [Batch finalizer](#batch-finalizer). |

### `EnqueueItem[R]`

Generic over the actor's result model `R`: the item carries the actor's result type, so the
batch it is enqueued with comes back as a `BatchHandle[R]`.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import EnqueueItem

EnqueueItem(
    actor_ref=my_actor,  # ActorRef[P, R]
    payload=MyPayload(...),  # validated against actor.payload_type
    scheduled_at=None,  # datetime | None
    priority=None,
    fairness_key=None,
    idempotency_key=None,  # str | None, ≤ 1024 UTF-8 bytes by default
    idempotency_scope=None,  # str | None, ≤ 1024 UTF-8 bytes by default
    identity_key=None,
    metadata={},
    start_to_close=None,  # timedelta | None, per-attempt execution timeout
)
```

| Field | Type | Default | Description |
|---|---|---|---|
| `actor_ref` | `ActorRef[Any, R]` | required | The actor to dispatch. |
| `payload` | `BaseModel` | required | Payload instance; validated against `actor_ref.payload_type` before any INSERT. |
| `scheduled_at` | `datetime \| None` | `None` | Deferred execution time. |
| `priority` | `int \| None` | `None` | Dispatch priority within the queue. |
| `fairness_key` | `str \| None` | `None` | Fairness grouping key. Only affects dispatch on a `round_robin` queue -- see [workers.md](workers.md#queue-dispatch-modes). |
| `idempotency_key` | `IdempotencyKey \| str \| None` | `None` | Per-item idempotency token (≤ `idempotency_key_max_bytes`, default 1024 UTF-8 bytes). |
| `idempotency_scope` | `str \| None` | `None` | Per-item idempotency scope (≤ `idempotency_key_max_bytes`, default 1024 UTF-8 bytes). `None` or `""` = global/default scope. |
| `identity_key` | `IdentityKey \| None` | `None` | Opaque identity string; required for `unique_for` dedup to take effect. |
| `metadata` | `dict[str, object]` | `{}` | Per-job metadata. Do **not** set `batch_id` here; the library overwrites it. |
| `tags` | `list[str] \| None` | `None` | Per-job tags. See [Tags](#tags). |
| `start_to_close` | `timedelta \| None` | `None` | Per-item per-attempt execution timeout, same semantics as `enqueue()`'s `start_to_close`. |

### Deadline anchoring on the batch/COPY arms

On **every** enqueue arm (single, batch, and COPY (`enqueue_batch_fast`)),
an interval-form `schedule_to_close` (`retry.time_budget` on the actor) is
anchored to the **database clock at enqueue time**
(`clock_timestamp() + interval`), never to
`scheduled_at + interval`: a future-scheduled batch item with a short
`time_budget` fails
`DeadlineExceeded` (via the deadline sweep) **before it is ever
dispatched**. If you batch future-scheduled jobs with deadlines, size
`time_budget` from enqueue time, not from `scheduled_at`.

### Validation

- `len(items) == 0` raises `ValueError`.
- `len(items) > 1000` raises `ValueError`.
- **All** item and finalizer payloads are validated before any INSERT. A single validation
  failure raises `PayloadValidationError` and leaves no rows inserted.
- `max_pending` admission is **partitioned per actor**: the backend counts existing
  `pending + scheduled` per actor in one aggregated query, admits every within-cap
  actor's items, and refuses an over-cap actor's items as a whole group (never
  partially filled up to the cap). When any actor is refused, the within-cap actors'
  items are still enqueued and `BatchMaxPendingExceededError` raises afterwards;
  it names each refused actor, the refused item indices into `items`, and the
  admitted count. Retry only the refused items, or give items `idempotency_key`s
  so a whole-batch retry deduplicates. The atomic path (`failure_policy`/`finalizer`
  set, with or without a caller-owned `connection`) keeps all-or-nothing: a cap
  violation rolls back the whole unit and raises plain `MaxPendingExceededError`
  with nothing committed.
- Idempotency-key collisions return the existing `JobHandle` with `was_existing=True`,
  same as single-item `enqueue()`.

### `BatchHandle[ResultT]`

`enqueue_batch()` returns a `BatchHandle` typed by the batch's result model: a batch of one
actor's items is `BatchHandle[OrderResult]`, and a batch mixing actors is
`BatchHandle[ResultA | ResultB]`. If your checker falls back to `Unknown` when constructing
inline items, annotate the item list explicitly (for example,
`items: list[EnqueueItem[ResultA | ResultB]]`) before enqueueing it. `ResultT` is invariant,
so a handle typed for one result model is not accepted where another is expected.

| Field | Type | Description |
|---|---|---|
| `batch_id` | `UUID` | Shared ID for all jobs in this batch. |
| `job_handles` | `list[JobHandle[ResultT]]` | One handle per item in the original list. When a finalizer was enqueued, the finalizer's handle is appended as the **last** entry of this list (and also set as `finalizer_handle`). |
| `item_handles` | `list[JobHandle[ResultT]]` | The batch's own items' handles (`job_handles[:size]`), in enqueue order: the finalizer's handle is excluded. A fresh list each access. |
| `size` | `int` | The number of non-finalizer items - `len(job_handles) - (1 if finalizer_handle is not None else 0)`; the finalizer's handle is the last entry of `job_handles` and is excluded from `size`. |
| `finalizer_handle` | `JobHandle[Any] \| None` | The finalizer job's handle, or `None` when no finalizer was enqueued. |

```python no-exec — not executed: fragment, names bound by an earlier fence
batch = await client.enqueue_batch(
    [EnqueueItem(actor_ref=process_order, payload=OrderPayload(order_id="o_1"))]
)
first_item: JobHandle[OrderResult] = batch.item_handles[0]
result = await first_item.wait()
```

#### `BatchHandle.status()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def status(
    self,
    db: asyncpg.Connection,
    *,
    schema: str = "taskq",
) -> BatchCompletionStatus: ...
```

Issues a single GROUP BY query against the `jobs` table (using the GIN-indexed `metadata @>`
containment filter) and returns aggregated counts:

| Field | Type | Description |
|---|---|---|
| `total` | `int` | Total jobs in the batch. |
| `pending` | `int` | Jobs still in flight (`pending + scheduled + running`). |
| `succeeded` | `int` | Jobs that completed successfully. |
| `failed` | `int` | Jobs that exhausted retries. |
| `cancelled` | `int` | Cancelled jobs. |
| `crashed` | `int` | Jobs that crashed without a clean failure. |
| `abandoned` | `int` | Jobs abandoned after an operator cancel outlasted the grace periods. |
| `is_complete` | `bool` (computed) | `True` when `pending == 0`. |

```python no-exec — not executed: fragment, names bound by an earlier fence
status = await batch_handle.status(db_connection)
if status.is_complete:
    print(f"batch done: {status.succeeded} succeeded, {status.failed} failed")
else:
    print(f"{status.pending}/{status.total} jobs still running")
```

**Writing your own status SQL?** The `status` column is the `taskq.job_status`
Postgres **enum**, not text — a literal comparison in raw SQL fails with
``operator does not exist: taskq.job_status = text``. Cast it:
`WHERE status::text = 'succeeded'` (or compare against a cast literal). This
is invisible through `BatchHandle.status()` and the client faces, which
bind the column natively; it surfaces the moment an operator script writes
its own queue-depth query.

**`BatchHandle.status()` vs `wait_for_batch()`.** `BatchHandle.status()` is a one-shot poll:
call it from client-side code (a request handler, a script, a poll loop) whenever you want a
snapshot of a batch's completion. `taskq.batch.wait_for_batch(db, batch_id)` defaults to the
**in-actor** form: it raises `Snooze(snooze_interval)` while jobs are still in flight so the
actor's own retry/snooze loop drives the wait, and returns `BatchCompletionStatus` once all jobs
are terminal. Client-side code that wants to block instead passes `snooze_via_exception=False`,
as in the [batch enqueue example](#batch-enqueue-example); use `BatchHandle.status()` when you
want only the current snapshot.

---

## `enqueue_batch_fast()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def enqueue_batch_fast(
    self,
    items: list[EnqueueItem[Any]],
    *,
    batch_id: UUID | None = None,
    connection: "asyncpg.Connection | PoolConnectionProxy | None" = None,
) -> int: ...
```

Enqueues jobs via the PG `COPY FROM` protocol for maximum throughput. Returns the count of inserted rows: no `BatchHandle` or `JobHandle` instances.

### Tradeoffs vs `enqueue_batch()`

| Feature | `enqueue_batch()` | `enqueue_batch_fast()` |
|---------|-------------------|------------------------|
| Protocol | UNNEST INSERT | COPY FROM |
| Throughput | ~10K-50K rows/s | ~100K-500K rows/s |
| Max batch size | 1,000 | 50,000 |
| Idempotency key | Yes (ON CONFLICT) | No (duplicate key aborts entire batch) |
| Return value | `BatchHandle` with `JobHandle` per item | `int` (row count) |
| `max_pending` check | Yes: per-actor partition | Yes: per-actor partition |
| Partial success | Cap refusals partition per actor (typed error after partial write); idempotency collisions return existing handles | Cap refusals partition per actor (typed error after partial write); COPY is all-or-nothing on constraint violations |

### Limitations

- **No idempotency-key collision handling.** A duplicate `(idempotency_scope, idempotency_key)` pair (repeated within the batch or already stored) aborts the entire batch with `DuplicateIdempotencyKeyError` (nothing is written; the abort itself is deliberate bulk-import semantics), or with `IdempotencyKeyActorMismatchError` when the pair's holder belongs to a different actor (see [idempotency_key](#idempotency_key)). Callers must pre-deduplicate. One carve-out: during the `01.00.03` pre→post migration window, a key reused across *different* scopes raises `ScopedIdempotencyMigrationPendingError` instead, matching the other enqueue paths.
- **`max_pending` is enforced with the same per-actor partition as `enqueue_batch()`**: within-cap actors' rows are written, an over-cap actor's items are refused, and `BatchMaxPendingExceededError` raises after the COPY commits; retry only the refused items (indices on the error), or rely on idempotency keys.
- **No JobHandle instances.** Only the inserted count is returned. Use `batch_id` to query rows post-insert.
- **All-or-nothing on constraint violations.** The COPY fails entirely on any constraint violation: singleton, unique index, or CHECK constraint. Only cap admission partitions.

See [ops.md: Fan-out at scale](ops.md#5-fan-out-at-scale-chunks-cursors-idempotency) for the
batch-API chooser table and the chunking patterns that avoid these limits.

### Validation

- `len(items) == 0` raises `ValueError`.
- `len(items) > 50_000` raises `ValueError`.
- ALL payloads are validated before any INSERT. A single `PayloadValidationError` aborts the batch.

Use for bulk import / backfill with 1K-50K rows where throughput matters more than idempotency guarantees.

---

## Batch failure policies

A `BatchFailurePolicy` decides whether a batch should be aborted after observing
a run of consecutive job failures. Pass it to `enqueue_batch()` or
`enqueue_batch_streaming()` via the `failure_policy` parameter.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import AbortBatchAfter

batch = await client.enqueue_batch(
    items,
    failure_policy=AbortBatchAfter(consecutive_failures=5),
)
```

When `failure_policy` is set, a `batches` row is created. After each child job
reaches a terminal state, the `apply_batch_terminal_outcome` hook inspects the
outcome:

- **`succeeded`** resets the consecutive-failure counter to 0.
- **`failed`** increments the counter. If it reaches the threshold, the batch
  is **aborted**: all pending and scheduled jobs are cancelled
  (`pending` / `scheduled` → `cancelled`) and the batch row is set to
  `aborted`. Running jobs continue to completion.
- **`cancelled`** / **`crashed`** do not touch the failure counter; they issue a
  completion attempt, and the batch completes if no members remain. The
  attempt is arbitrated server-side against the live member set, so a stale
  or concurrent attempt can delay completion but never complete a batch that
  still has non-terminal members. All of these writes are best-effort: a
  crash (or a bounded lock wait) between a job's terminal write and its
  counter/abort/complete write loses that one write, and the leader's
  stale-batch sweep reconciles the batch's status; a lost failure increment
  delays a threshold abort (it fires on the next failure) rather than
  preventing it.

### `AbortBatchAfter`

```python
from taskq import AbortBatchAfter

AbortBatchAfter(consecutive_failures=5)  # abort after 5 consecutive failures
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `consecutive_failures` | `int` | required | Abort once consecutive failures reach this count. Must be `>= 1`. |

### `BatchAbortedError`

Raised by `wait_for_batch()` when the batch row has `status = 'aborted'` and
all child jobs are terminal.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import BatchAbortedError, wait_for_batch

try:
    status = await wait_for_batch(db, batch_id)
except BatchAbortedError as exc:
    print(
        f"batch {exc.batch_id} aborted after {exc.consecutive_failures} failures (threshold={exc.threshold})"
    )
```

---

## Batch finalizer

A **finalizer** is a job enqueued alongside the batch that is dispatched
immediately; the in-actor `wait_for_batch` snooze pattern gates on
child-job completion. Pass an `EnqueueItem` to the `finalizer` parameter:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import EnqueueItem, AbortBatchAfter

finalizer = EnqueueItem(
    actor_ref=summarize_results,
    payload=SummarizePayload(batch_id=batch_id),
)

batch = await client.enqueue_batch(
    items,
    failure_policy=AbortBatchAfter(consecutive_failures=5),
    finalizer=finalizer,
)
```

### Transactional enqueue

When `failure_policy` or `finalizer` is set, the entire operation (batch row +
all child jobs + finalizer) is inserted in a single atomic unit via
`Backend.enqueue_batch_atomic`, on every connection mode. With no `connection`
the backend owns the transaction; with a caller-owned `connection` the unit
joins that transaction as a nested `SAVEPOINT` (PostgreSQL), so a refusal rolls
back only this call's rows and leaves the caller's outer transaction usable. If
any insert fails, none of this call's rows are committed.

A sized call writes the finalizer, then the batch row, then the members; a
streaming call writes the member chunks, then the finalizer, then the batch row
with the final member count (see [`enqueue_batch_streaming()`](#enqueue_batch_streaming)).

### Finalizer is NOT stamped with `batch_id`

The finalizer job's `metadata` does **not** include `batch_id`. This is
deliberate: if the finalizer were stamped, `wait_for_batch` would count it as
a child, and the finalizer would wait for itself: a deadlock. The batch row's
`finalizer_job_id` column records the link instead, and `wait_for_batch`
automatically excludes that job from counts.

The enforcement is mechanical, not advisory: `batch_id` is a **reserved
metadata key** and every enqueue strips a caller-supplied value (see
[the `enqueue()` metadata row](#enqueue)), so a finalizer enqueued with
`metadata={"batch_id": ...}` lands unstamped — the deadlock is unreachable
through the public API. Link the finalizer to the batch through its
payload, as the committed example does.

### `wait_for_batch` snooze pattern

Inside the finalizer actor, call `wait_for_batch()` to block until all child
jobs are terminal. The snooze pattern uses `Snooze` exceptions so the actor's
own retry/snooze loop drives the wait without consuming retry budget:

```python no-exec — not executed: fragment, names bound by an earlier fence
from datetime import timedelta

import asyncpg

from taskq import wait_for_batch


@actor(queue="finalizers")
async def summarize_results(payload: SummarizePayload, *, db: asyncpg.Pool) -> None:
    # The worker auto-registers an asyncpg.Pool at Scope.LOOP; the batch status
    # read runs through that pool, no client-side pool needed.
    status = await wait_for_batch(
        db,
        payload.batch_id,
        snooze_interval=timedelta(seconds=15),
    )
    # All child jobs are terminal: proceed with finalization
    print(f"batch done: {status.succeeded} succeeded, {status.failed} failed")
```

`wait_for_batch()` raises `Snooze(snooze_interval)` while children are in
flight; the consumer transitions the finalizer to `scheduled` and retries it
after `snooze_interval` without consuming retry budget. Once all children are
terminal, it returns `BatchCompletionStatus`.

!!! warning "Size the finalizer's deadline generously"
    A snooze whose `now + delay` would land past `schedule_to_close` fails the job with
    `DeadlineExceeded` instead of rescheduling. A finalizer gating on a long-running batch needs
    either no deadline or (on a `kind="indefinite"` actor; `time_budget` is inert on any other
    kind) a `retry.time_budget` well above the batch's expected duration plus retries.
    Repeated snoozes refund the claim's attempt increment rather than consuming
    `max_attempts`, and a default-kind (`transient`) finalizer gets no deadline from
    `retry.time_budget`; without an explicit `schedule_to_close`, an indefinitely waiting
    batch has no terminal bound.

Pattern guidance (when to use a finalizer vs a cursor chain vs recursive fan-out, and how to
key chunk jobs for idempotency) is in [ops.md: Fan-out at
scale](ops.md#5-fan-out-at-scale-chunks-cursors-idempotency).

---

## `enqueue_batch_streaming()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def enqueue_batch_streaming[R: BaseModel | None](
    self,
    items: Iterable[EnqueueItem[R]],
    *,
    batch_id: UUID | None = None,
    connection: "asyncpg.Connection | PoolConnectionProxy | None" = None,
    failure_policy: BatchFailurePolicy | None = None,
    finalizer: EnqueueItem[Any] | None = None,
    chunk_size: int = 1000,
) -> BatchHandle[R]: ...
```

Enqueues jobs from a lazy `Iterable[EnqueueItem[R]]` (including generators) in
chunks of `chunk_size` (1-1000). All items share the same `batch_id`. Useful
for unbounded iterables where materialising the full list in memory is
undesirable.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import EnqueueItem


async def enqueue_from_generator(client: JobsClient, doc_ids: Iterable[str]) -> None:
    def gen() -> Iterable[EnqueueItem[Any]]:
        for doc_id in doc_ids:
            yield EnqueueItem(actor_ref=process_doc, payload=DocPayload(id=doc_id))

    batch = await client.enqueue_batch_streaming(gen(), chunk_size=500)
    print(f"enqueued {batch.size} jobs, batch_id={batch.batch_id}")
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `items` | `Iterable[EnqueueItem[R]]` | required | Lazy iterable of items. Must not be empty. |
| `batch_id` | `UUID \| None` | auto-generated UUIDv7 | Shared identifier for all jobs. |
| `connection` | `asyncpg.Connection \| PoolConnectionProxy \| None` | `None` | Caller-owned connection (raw or pool-acquired) for transactional enqueue. |
| `failure_policy` | `BatchFailurePolicy \| None` | `None` | Failure policy for the batch. **Setting it flips the call to the atomic path on every connection mode**: the whole stream commits in one unit (a nested `SAVEPOINT` on a caller-owned connection), nothing lands until the iterable drains — chunk-by-chunk incremental commits are gone. |
| `finalizer` | `EnqueueItem[Any] \| None` | `None` | Finalizer job to enqueue alongside the batch. **Setting it flips the call to the atomic path on every connection mode**: the whole stream commits in one unit (a nested `SAVEPOINT` on a caller-owned connection), nothing lands until the iterable drains — the eager handoff the streaming API was chosen for is silently undone. |
| `chunk_size` | `int` | `1000` | Items per INSERT (1-1000). |

When `failure_policy` or `finalizer` is set, the entire operation is delegated
to `Backend.enqueue_batch_atomic` on every connection mode: with no connection
the backend owns the transaction, and with a caller-owned connection the writes
join it as a nested `SAVEPOINT`, so a refusal rolls back only this call's rows.
The atomic arm resolves each actor's `max_pending` limit once at call entry from
the capacity snapshot (live `pending + scheduled` counts are still enforced per
chunk by the backend); plain streams without extras keep per-chunk limit
resolution. Otherwise, chunks are inserted via `Backend.enqueue_batch`: with a
caller-supplied connection all chunks share that connection's open transaction
(one transaction aggregate; the caller owns the boundary); with **no connection
each chunk is its own pool transaction**, so progress commits incrementally,
chunk by chunk.

A streaming managed batch writes its `batches` row last because its final size
is only known once the iterable drains (a sized `enqueue_batch()` writes the
row first). Because the whole unit runs inside one atomic transaction, the
members and the `batches` row become visible together on commit.

**Plain-batch no-connection failure surface:** when chunk *N* fails (cap refusal,
payload validation, a driver error), chunks `1..N-1` (plus the refusing
chunk's within-cap actors, under the per-actor `max_pending` partition)
are already durably committed, nothing is returned (the `BatchHandle` is
only constructed after the stream drains), and the call raises. A cap
refusal raises `BatchMaxPendingExceededError` with stream-global refused
item indices and an `admitted_count` covering every committed item; items
after the refusing chunk were never attempted. **A blind retry of the full
iterable would duplicate the committed prefix**: retry safely by giving
items `idempotency_key`s (a retry deduplicates against the committed rows)
or by resuming from the refused items.

---

## `wait_for_batch()`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import wait_for_batch


async def wait_for_batch(
    db: "asyncpg.Connection | asyncpg.Pool",
    batch_id: UUID,
    *,
    schema: str = "taskq",
    snooze_interval: timedelta = timedelta(seconds=10),
    snooze_via_exception: bool = True,
    expect_at_least: int | None = None,
    on_empty: Literal["error", "ok"] = "error",
    exclude_job_id: UUID | None = None,
) -> BatchCompletionStatus: ...
```

In-actor helper for the fan-out-then-finalize pattern. Queries batch children
by `batch_id` using the GIN-indexed `WHERE metadata @> $1::jsonb` predicate.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `db` | `Connection \| Pool` | required | asyncpg connection or pool. |
| `batch_id` | `UUID` | required | Batch to wait on. |
| `schema` | `str` | `"taskq"` | PG schema name. |
| `snooze_interval` | `timedelta` | `10s` | Snooze/sleep interval (clamped to minimum 1s). |
| `snooze_via_exception` | `bool` | `True` | `True` raises `Snooze` (in-actor); `False` blocks via `asyncio.sleep` (scripts/tests). |
| `expect_at_least` | `int \| None` | `None` | Raise `EmptyBatchError` if fewer than this many jobs exist and none are in flight. |
| `on_empty` | `"error" \| "ok"` | `"error"` | Behaviour when zero jobs and no `batches` row: `"error"` raises `EmptyBatchError`; `"ok"` returns empty status. |
| `exclude_job_id` | `UUID \| None` | `None` | Omit a specific job from counts. Defaults to the batch row's `finalizer_job_id`. |

### `expect_at_least` and `on_empty`

`expect_at_least` validates that the batch has at least the expected number of
jobs. If fewer jobs are present and none are in flight, `EmptyBatchError` is
raised:

```python no-exec — not executed: fragment, names bound by an earlier fence
status = await wait_for_batch(
    db,
    batch_id,
    expect_at_least=100,  # raise if fewer than 100 jobs
)
```

`on_empty` controls the behaviour when the batch has zero jobs and no
`batches` row exists (e.g. the batch was never created, or all jobs were
pruned):

```python no-exec — not executed: fragment, names bound by an earlier fence
status = await wait_for_batch(
    db,
    batch_id,
    on_empty="ok",  # return empty status instead of raising
)
```

See the [architecture reference](../architecture.md#wait_for_batch-decision-table)
for the full decision table.

---

## `list_batches()`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import BatchFilter


async def list_batches(
    self,
    filter: BatchFilter,
) -> list[BatchSummary]: ...
```

Lists batches matching `filter`, returning `BatchSummary` objects with live job
counts.

### `BatchFilter`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import BatchFilter

BatchFilter(
    queue="notifications",  # str | None
    active=True,  # bool | None; True: active, False: terminal
    batch_id=UUID(...),  # UUID | None
    limit=50,  # int (>= 0, default 100)
)
```

| Field | Type | Default | Description |
|---|---|---|---|
| `queue` | `str \| None` | `None` | Filter by queue name. |
| `active` | `bool \| None` | `None` | `True` selects `active` batches; `False` selects `complete`/`aborted`. |
| `batch_id` | `UUID \| None` | `None` | Filter by batch ID. |
| `limit` | `int` | `100` | Maximum results (must be `>= 0`). |

`BatchFilter` is distinct from `JobFilter`: it carries only batch-relevant
fields. Using `JobFilter` for batch queries would silently ignore job-oriented
fields like `status`, `actor`, and `tags`.

---

## `BatchSummary`

```python
from taskq import BatchSummary
```

| Field | Type | Description |
|---|---|---|
| `batch_id` | `UUID` | Batch ID. |
| `queue` | `str` | Queue the batch was enqueued on. |
| `status` | `"active" \| "complete" \| "aborted"` | Batch lifecycle status. |
| `expected_size` | `int` | Number of child jobs enqueued. |
| `consecutive_failures` | `int` | Current consecutive failure count. |
| `failure_threshold` | `int \| None` | Threshold from `AbortBatchAfter`, or `None`. |
| `finalizer_job_id` | `UUID \| None` | Finalizer job ID, if one was enqueued. |
| `originating_actor` | `str \| None` | Reserved for future use; currently always `None`. Will be populated from the actor context in a future release. |
| `created_at` | `datetime` | Batch creation time. |
| `completed_at` | `datetime \| None` | When the batch reached a terminal status. |
| `completion` | `BatchCompletionStatus` | Live job counts (see [`BatchCompletionStatus`](#batchhandlestatus)). |

---

## `JobHandle[R]`

Returned by `enqueue()`, `enqueue_batch()`, and `get()`. The type parameter `R` flows from the actor's declared return
type.

```python no-exec — not executed: fragment, names bound by an earlier fence
handle: JobHandle[OrderResult] = await client.enqueue(process_order, payload)
```

### Properties

| Property | Type | Description |
|---|---|---|
| `job_id` | `JobId` (UUID) | The job's unique identifier. |
| `actor_name` | `str` | The actor this job targets. |
| `queue` | `str` | The queue the job was enqueued on. |
| `row` | `JobRow` | The last row this handle observed: seeded at construction by the row `enqueue()`/`get()` fetched, advanced by every row fetch through the handle (`refresh()`, `status()`, `poll_result()`, `wait()`), and free to read (no backend round trip). `progress_stream()` does not advance it; see [`progress_stream()`](#progress_stream). Read-only; assignment raises `AttributeError`. |
| `was_existing` | `bool` | `True` when the handle wraps a deduplicated (existing) job rather than a fresh insert. |

### Methods

#### `wait()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def wait(self, *, timeout: float | None = None) -> R: ...
```

Polls the backend at 0.5 s intervals until the job reaches a terminal status, then validates the
stored result through `result_adapter` and returns `R`. Each poll advances the handle's `row`
property to the fetched row; on return, `row` is the terminal row the result was extracted from.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `timeout` | `float \| None` | `None` | Maximum seconds to wait. `None` means wait indefinitely. Otherwise this must be a finite non-negative number; invalid values raise `ValueError` before any backend call. Zero raises `TimeoutError` immediately. |

**Returns:** `R`: the actor's validated return value. Never `R | None`.

**Raises:**

| Exception | When |
|---|---|
| `JobFailed` | Terminal status is not `"succeeded"` (`"failed"`, `"cancelled"`, `"crashed"`, `"abandoned"`). The `row` attribute carries the full `JobRow` for inspection. |
| `ResultUnavailable` | Status is `"succeeded"` but no result is stored (TTL expired, actor returned `None` while `R` is non-`None`). The `row` attribute is available; `reason` distinguishes `"result_ttl_expired"` (the row carries the past `result_expires_at` stamp; the message names the expiry instant and says only that no result is stored, swept after expiry or the actor stored none, the stamp cannot distinguish the two) from `"not_stored"`. |
| `pydantic.ValidationError` | The stored result does not match `R`. |
| `TimeoutError` | `timeout` elapsed before a terminal transition was observed. |
| `ValueError` | `timeout` is a `bool`, non-number, `NaN`, `±inf`, or negative; raised before any backend call. |

#### `poll_result()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def poll_result(self, *, read_timeout: float | None = None) -> R | NotFinished: ...
```

One bounded backend read: at most one `backend.get`, never a poll or a sleep. Use it when the
caller owns the poll cadence — an HTTP polling endpoint, a non-blocking orchestrator checking for
a terminal result, or a `ctx.jobs` sub-handle. It works identically on client-backed and
backend-only handles, and advances the handle's `row` property (and `archived`) to the row it
read, exactly as `wait()` does.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `read_timeout` | `float \| None` | `None` | Maximum seconds for the single backend read. `None` leaves it unbounded. Must be a finite positive number; anything else raises `ValueError` before the backend is touched. |

**Returns:** `NotFinished(status=...)` when the job is not terminal (`pending`, `scheduled`, or
`running`), otherwise the validated `R`. For `JobHandle[None]`, a terminal success returns
`None`, which is distinct from `NotFinished`. `NotFinished` is a frozen, slotted dataclass
exported from both `taskq` and `taskq.client`.

**Raises:**

| Exception | When |
|---|---|
| `JobFailed` | Terminal status is not `"succeeded"`; `row` carries the full terminal row. |
| `ResultUnavailable` | Status is `"succeeded"` but no usable result is stored. |
| `pydantic.ValidationError` | The stored result does not match `R`. |
| `KeyError` | The job exists in neither `jobs` nor `jobs_archive`; the handle keeps its last observed row. |
| `TimeoutError` | `read_timeout` elapsed before the read returned. A timeout raised by the driver propagates as itself. |
| `ValueError` | `read_timeout` is a `bool`, non-number, `NaN`, `±inf`, or `<= 0`; raised before any backend call. |

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import NotFinished

outcome = await handle.poll_result(read_timeout=2.0)
if isinstance(outcome, NotFinished):
    return {"status": outcome.status}
return {"status": "succeeded", "result": outcome}
```

#### `status()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def status(self) -> JobStatus: ...
```

Single non-blocking backend read returning the current `JobStatus`. Does not poll. Advances the
handle's `row` property to the fetched row. Raises `RuntimeError` if the handle was created via
`ctx.jobs.enqueue()` (no client available).

#### `refresh()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def refresh(self) -> JobRow: ...
```

Re-reads the full `JobRow` from the backend. Returns the current row regardless of status; does
not block on terminal state. Raises `RuntimeError` without a client.

The re-read also advances the handle's `row` property: after a `refresh()`, `handle.row` and the
return value are the same row, so a long-lived handle's `row` stays current as its owner keeps
refreshing. For a one-shot fresh read, `handle = await client.get(job_id)` then `handle.row` needs
no second fetch; `get()` already read the row.

#### `attempts()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def attempts(self) -> list[AttemptRow]: ...
```

Returns all `AttemptRow` records for this job, ordered by attempt number. Raises `RuntimeError`
without a client.

#### `cancel()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def cancel(self, reason: str | None = None) -> CancelResult: ...
```

Delegates to `JobsClient.cancel()`. Raises `RuntimeError` without a client, and therefore
raises `WorkflowCancellationRequiredError` for a non-terminal workflow row exactly as the
client call does.

#### `progress_stream()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def progress_stream(
    self, *, include_children: bool = False
) -> AsyncIterator[ProgressEvent]: ...
```

Streams live progress events for this job. When Redis is configured, subscribes to the per-job
Redis pub/sub channel and yields `ProgressEvent` objects in real time. When Redis is not
available, falls back to polling Postgres every 500 ms and synthesising events from row diffs.

Yields until a `terminal=True` event is produced (the job reached a terminal status). The
first event is the row as it stands when the stream opens — the same contract `TaskQ.stream()`
documents — so a consumer attaching to an already-running job does not starve until the
actor's next publish.

`include_children=True` streams the whole fan-out tree rooted at this job instead: its own
channel plus the tree channel every descendant publishes to, on one subscription, at any
depth. The stream then ends only when Postgres reports both that the root is terminal and that
no descendant is still live, so a root that finishes before its children keeps streaming. That
mode requires Redis (a descendant set has no bounded poll fallback) and fails closed with
`ProgressTreeTooLargeError` past 4096 distinct jobs.
`TaskQ.progress_stream(job_id, *, include_children=False)` is the same transport from the
client facade. See
[Progress & Streaming: Streaming a fan-out tree](progress.md#streaming-a-fan-out-tree).

`progress_stream()` does not advance the handle's `row` property; its transport reads are not
recorded on the handle, and advancing only on the PG fallback would make the semantics
backend-dependent.

**`ProgressEvent` fields:**

| Field | Type | Description |
|---|---|---|
| `kind` | `"progress" \| "state_change"` | Event class: an incremental progress update or a status transition (terminal exits included). |
| `job_id` | `UUID` | The job this event belongs to. |
| `parent_id` | `UUID \| None` | The job's immediate parent when it was enqueued as a sub-job, `None` otherwise. |
| `root_job_id` | `UUID \| None` | Root ancestor of the fan-out tree the job belongs to, `None` when the job is standalone, is itself the tree's root, or predates the root-lineage stamp. |
| `actor` | `str` | Actor name. |
| `ts` | `datetime` | Server-side timestamp. |
| `seq` | `int` | Strictly-monotone sequence number: the total order over the job's whole event stream (state-change events consume it too). Use for dedup and `Last-Event-ID` resumption. |
| `status` | `str` | Current job status at publish time. |
| `step` | `int \| None` | Step counter, if reported by the actor. |
| `percent` | `float \| None` | Completion percentage, if reported. |
| `detail` | `str \| None` | Human-readable status message, if reported. |
| `data` | `dict[str, object] \| None` | Custom progress data, if reported. |
| `terminal` | `bool` | `True` when the job has reached a terminal state. |

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
async for event in handle.progress_stream():
    if event.percent is not None:
        print(f"{event.percent:.0f}%: {event.detail}")
    if event.terminal:
        print(f"job finished with status: {event.status}")
        break
```

**Limitations:**
- Raises `NotImplementedError` when using `InMemoryBackend`: the in-memory backend does not
  support pub/sub.
- `include_children=True` requires Redis (there is no descendant poll fallback), raises
  `KeyError` for a root row that exists in neither tier, rejects a sub-job with `ValueError`
  naming its root (a sub-job's children publish to the root's tree channel), and ends with
  `ProgressTreeTooLargeError` past 4096 tracked jobs.
- Requires the `redis` extra (`uv add "taskq-py[redis]"`) for real-time delivery. Without Redis the
  fallback polls Postgres at 500 ms intervals. On either transport, a database failure
  lasting at least the transport's failure budget ends the stream with `StreamUnavailable` —
  the PG poll transport's fetches, and on the Redis path, the safety-net re-reads behind the
  subscription (shorter blips retry silently; the last failure is chained as `__cause__`) —
  see the [Exceptions API reference](../api-reference/exceptions.md).

For the HTTP SSE endpoint that browser clients can subscribe to, see
[Progress & Streaming](progress.md).

---

## `get()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def get(
    self,
    job_id: JobId,
    *,
    result_adapter: TypeAdapter[R] | None = None,
) -> JobHandle[R] | None: ...
```

Look up a job by ID. Returns `None` when the job does not exist. `result_adapter` is optional
because a lookup by ID does not carry actor identity; when omitted it defaults to
`TypeAdapter(type(None))`, which is suitable for status-only lookups. Typical sources:

```python no-exec — not executed: fragment, names bound by an earlier fence
# When you know the actor:
handle = await client.get(job_id, result_adapter=process_order.result_adapter)

# When you only need row metadata (e.g. status, timestamps):
from pydantic import TypeAdapter

handle = await client.get(job_id, result_adapter=TypeAdapter(type(None)))
```

---

## `get_row()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def get_row(self, job_id: JobId) -> JobRow | None: ...
```

Looks up a job by ID and returns the raw `JobRow`: no `JobHandle`, no result adapter. Mirrors
`get()`'s contract: a single backend read, `None` when the job does not exist. This is the direct
form for callers that never need the typed-result machinery:

```python no-exec — not executed: fragment, names bound by an earlier fence
row = await client.get_row(job_id)
if row is not None:
    print(row.status, row.attempt, row.error_class)
```

When you *do* want a handle, `get()` plus the handle's `row` property is still one round trip:
`get()` already fetched the row, and `handle.row` exposes it without re-reading:

```python no-exec — not executed: fragment, names bound by an earlier fence
handle = await client.get(job_id)
if handle is not None:
    row = handle.row  # the row get() just fetched; no second backend read
```

---

## `cancel()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def cancel(
    self,
    job_id: JobId,
    reason: str | None = None,
) -> CancelResult: ...
```

Requests cancellation of a job and returns a `CancelResult`.

**Semantics:**

1. Reads the current row. Raises `KeyError` if the job does not exist.
2. Calls `backend.write_cancel_request(job_id, reason)`.
3. Reads the row again to capture the new status.

`previous_status` reflects the row at step 1, not atomically at write time (TOCTOU).

**Workflow rows are refused, not cancelled.** A row that is a graph node of a workflow
run (a `step_key` under a `flow_id`) or the run's `__flow__` root raises
`WorkflowCancellationRequiredError` from step 2, naming the run and the door that owns
it. Nothing is written: the row keeps its status, its `cancel_phase` and its step-ledger
claim, and `cancellation_initiated` is never reached. Cancel the run instead with
`cancel_workflow_run(flow_id=...)`, `taskq flows cancel <flow_id>`, or
`POST /api/runs/<flow_id>/cancel`. Independent `wf_after_terminal_effect` leaf jobs and
vanilla jobs whose free-form `metadata` happens to carry a `flow_id` (with no `step_key`)
are cancelled as usual. See
[cancellation.md](cancellation.md#workflow-rows-are-cancelled-as-a-run-never-as-a-node).

### `CancelResult`

Frozen Pydantic model returned by `cancel()`.

| Field | Type | Description |
|---|---|---|
| `job_id` | `UUID` | The job that was targeted. |
| `previous_status` | `JobStatus` | Status at the first read (before the cancel write). |
| `new_status` | `JobStatus` | Status after the cancel write. |
| `cancellation_initiated` | `bool` | `True` when the cancel write applied a transition: a pending or scheduled row moved to `cancelled`, or a running row had `cancel_phase` set to `1` (`COOPERATIVE`). `False` when nothing was written, because the row was already terminal or already carrying a cancel request. |

```python no-exec — not executed: fragment, names bound by an earlier fence
result = await client.cancel(handle.job_id, reason="user_requested")
if result.cancellation_initiated:
    print(f"cancel request applied to job {result.job_id}; current status: {result.new_status}")
else:
    print(f"no new cancel request; current status: {result.new_status}")
```

---

## `cancel_where()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def cancel_where(
    self,
    filter: JobFilter,
    reason: str | None = None,
    *,
    allow_empty_filter: bool = False,
) -> BulkCancelResult: ...
```

Cancel all jobs matching `filter` using set-based SQL, drained in bounded committed
batches. Pending/scheduled jobs go straight to terminal `cancelled`; running jobs get
`cancel_phase=1` (cooperative cancel): the worker's heartbeat observes the phase change
and sets the in-process `cancel_event` at the next tick.

**Workflow rows are skipped.** A workflow graph node or a run's `__flow__` root that
matches the filter is left untouched and never appears in `BulkCancelResult` (neither in
`cancelled_ids` nor `cancel_requested_ids`). Those rows belong to their run: cancel it
with `cancel_workflow_run(flow_id=...)` or `taskq flows cancel <flow_id>`. Independent
`wf_after_terminal_effect` leaf jobs and vanilla jobs whose free-form `metadata` happens
to carry a `flow_id` (with no `step_key`) are ordinary matches, so `total_affected` is a
count of vanilla rows only. See
[cancellation.md](cancellation.md#workflow-rows-are-cancelled-as-a-run-never-as-a-node).

**Guardrail:** a filter with no predicates (no `queue`, `status`, `actor`,
`identity_key`, `batch_id`, `tags`, or `active`) is rejected with `EmptyFilterError`
unless `allow_empty_filter=True` is passed. This prevents accidental full-table cancels.

**Filter fields used:** `queue`, `status`, `actor`, `identity_key`, `batch_id`, `tags`,
`active`. The `limit`, `cursor`, and `order_by` fields are ignored; a bulk cancel is
not paginated.

**Snapshot boundary:** the drain re-runs its driving statement per batch, each under a
fresh snapshot, so a matching job enqueued mid-drain is picked up by a later batch. Jobs
enqueued after the *final* batch's snapshot escape this call. Stop producers first, or
issue a follow-up call; the returned counts make non-convergence detectable. A
mid-operation failure leaves the batches that already committed as durable partial
progress, and a re-run continues where it stopped; already-cancelled rows are skipped.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import JobFilter

result = await client.cancel_where(
    JobFilter(tags=("tenant-acme",), unfinished=True),
    reason="tenant offboarded",
)
print(
    f"cancelled {result.cancelled_directly} pending, "
    f"requested cancel for {result.cancel_requested} running"
)
```

### `BulkCancelResult`

Frozen Pydantic model returned by `cancel_where()`.

| Field | Type | Description |
|---|---|---|
| `cancelled_directly` | `int` | Pending/scheduled jobs moved straight to terminal `cancelled`. |
| `cancel_requested` | `int` | Running jobs with `cancel_phase=1` set (cooperative cancel). |
| `cancelled_ids` | `list[UUID]` | IDs of jobs cancelled directly. |
| `cancel_requested_ids` | `list[UUID]` | IDs of running jobs with cancel requested. |
| `cap_reached` | `bool` | `True` when a `max_affected`-capped call wrote exactly `max_affected` jobs, so more matching jobs may remain; uncapped calls report `False`. |
| `total_affected` | `int` (property) | `cancelled_directly + cancel_requested`. |

For tenant-scale cancels (10^5+ matching rows), the drain makes progress batch by
batch; no single transaction ever holds locks on more than `event_writer_batch_size`
rows, so a very large match set costs time, not lock-hold. The cancel NOTIFYs to
running jobs' workers are sent once, after the drain completes, in one batched
statement. Partitioning via filter (e.g. `JobFilter(queue=..., tags=...)` to split by
queue) is no longer required for lock safety, but remains useful when you want
per-partition counts or parallel calls. The counts let the caller verify completeness
and issue follow-up calls for remaining partitions.

---

## `list()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def list(self, filter: JobFilter) -> JobPage: ...
```

Lists jobs matching the filter. Returns a `JobPage`.

### `JobFilter`

Frozen dataclass. All fields are optional.

| Field | Type | Default | Description |
|---|---|---|---|
| `queue` | `str \| None` | `None` | Filter by queue name. |
| `status` | `JobStatus \| Sequence[JobStatus] \| None` | `None` | Filter by current status: a single status (`"pending"`) or a sequence (`["pending", "running"]`). An empty sequence matches no jobs; unknown values raise `ValueError`. Mutually exclusive with `unfinished`. |
| `unfinished` | `bool \| None` | `None` | Meta-filter by terminality: `True` selects non-terminal statuses (pending, scheduled, running), `False` selects terminal ones. This is broader than just currently-executing jobs: it includes all work not yet finished. Mutually exclusive with `status`. (Renamed from `active`; the old name stays accepted as a deprecated alias.) |
| `actor` | `str \| None` | `None` | Filter by actor name. |
| `identity_key` | `IdentityKey \| None` | `None` | Filter by identity key. |
| `batch_id` | `UUID \| None` | `None` | Filter by batch ID. |
| `tags` | `tuple[str, ...] \| None` | `None` | Filter by tags. Uses `&&` (array overlap) with a GIN index. Returns jobs that match any of the given tags. |
| `order_by` | `JobSortField \| None` | `None` | Sort order for results. `None` resolves to `JobSortField.SCHEDULED_AT_ASC`; see [JobSortField](#jobsortfield). |
| `limit` | `int` | `100` | Maximum number of rows to return: one page. `JobsClient.list()` rejects a limit above `10_000` (a page materialises every row it returns, so a larger result set is paged with `cursor`). Ignored by `cancel_where`. |
| `cursor` | `str \| None` | `None` | Opaque keyset-pagination token from `JobPage.next_cursor`. |

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import JobFilter

# "Everything still in flight": pending + scheduled + running:
page = await client.list(JobFilter(queue="payments", unfinished=True, limit=50))

# A specific set of statuses:
page = await client.list(JobFilter(status=["pending", "running"], limit=50))
```

### `JobSortField`

Enum controlling the sort order of `list()` results. Import from `taskq`:

```python
from taskq import JobSortField
```

| Member | Sort order | Use case |
|---|---|---|
| `JobSortField.SCHEDULED_AT_ASC` | Earliest `scheduled_at` first | Default (`None` resolves to this). FIFO / queue-depth inspection. |
| `JobSortField.CREATED_AT_DESC` | Latest `created_at` first | "Most recently enqueued" queries. |
| `JobSortField.FINISHED_AT_DESC` | Latest `finished_at` first | "Latest completed run" queries. Jobs with `finished_at IS NULL` sort last (`NULLS LAST`). |

!!! note "Cursors are per-ordering"
    Every ordering pages with a cursor, but a cursor encodes the sort
    columns of the ordering that produced it: `(priority, scheduled_at,
    id)` for the default, `(created_at, id)` and `(finished_at, id)` for
    the others, so cursors are not interchangeable between orderings.
    `JobsClient.list()` fills in `JobPage.next_cursor` for every ordering,
    encoded from that ordering's own columns, so feed a page's cursor back
    with the same `order_by` you listed with. Changing `order_by` while
    reusing a cursor is a caller error, not a supported way to re-sort.

    Each ordering tie-breaks on `id` in the **same** direction as its
    primary column (`created_at DESC, id DESC`). That is what makes a page
    seam expressible as a single keyset comparison; `id` is UUIDv7 and
    therefore time-ordered, so it reorders nothing in practice.

### Querying the latest run by `identity_key`

Combine `identity_key` filtering with `FINISHED_AT_DESC` to find the most
recent completed run of a logical entity:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import JobFilter, JobSortField

page = await client.list(
    JobFilter(
        actor="sync_tenant",
        identity_key="tenant:acme",
        order_by=JobSortField.FINISHED_AT_DESC,
        limit=1,
    )
)
if page.jobs:
    latest = page.jobs[0]
    print(f"last run: {latest.status} at {latest.finished_at}")
```

For "most recently enqueued" (regardless of completion), use
`CREATED_AT_DESC`:

```python no-exec — not executed: fragment, names bound by an earlier fence
page = await client.list(
    JobFilter(
        actor="sync_tenant",
        identity_key="tenant:acme",
        order_by=JobSortField.CREATED_AT_DESC,
        limit=1,
    )
)
```

### `JobPage`

Frozen dataclass.

| Field | Type | Description |
|---|---|---|
| `jobs` | `list[JobRow]` | The matched job rows. |
| `next_cursor` | `str \| None` | Pagination token for the next page. `None` exactly when no more rows exist: the client looks one row past `limit`, so a last page that happens to fill the limit still ends the walk without an empty trailing page (at the `10_000` ceiling there is no room to look past it, and a full page there may lead to one empty page). |

```python no-exec — not executed: fragment, names bound by an earlier fence
page = await client.list(JobFilter(queue="payments", status="pending", limit=50))
for job in page.jobs:
    print(job.id, job.actor, job.status)

if page.next_cursor:
    page2 = await client.list(JobFilter(queue="payments", limit=50, cursor=page.next_cursor))
```

---

## Operational reads

Three reads answer "what is happening right now" for an operator dashboard or a
health check: the live queue backlog, the registered worker fleet, and the open
dead-letter queue. Each is one bounded, consistent snapshot — use them instead
of paging `list()` / `list_dead_letters()` and aggregating in the caller, which
costs unbounded work and mixes instants.

```python no-exec — not executed: fragment, names bound by an earlier fence
async def queue_summary(self, *, limit: int = 200, timeout: float = 5.0) -> QueueSummary: ...


async def list_workers(
    self, *, liveness_seconds: int | None = None, limit: int = 200, timeout: float = 5.0
) -> WorkerFleetSummary: ...


async def dead_letter_summary(
    self, *, sample_cap: int = 1000, timeout: float = 5.0
) -> DeadLetterSummary: ...
```

All three are available on `JobsClient` and forwarded unchanged by an open
`TaskQ` facade; the DTOs (`QueueSummary`, `QueueDepthSummary`, `WorkerInfo`,
`WorkerFleetSummary`, `DeadLetterSummary`) are importable from `taskq`.

**Boundedness.** Every count and predicate is served by the live-status partial
indexes, so cost follows the live backlog and the registered fleet, never the
terminal job or attempt history: a year of archived jobs costs no more than an
empty one. `limit` (and `sample_cap`) is the row budget each read fetches,
plus one look-ahead row so `truncated` can tell "exactly at the cap" from "more
than the cap" without materialising the rest.

**One consistent instant.** `queue_summary` and `list_workers` execute inside a
single `REPEATABLE READ READ ONLY` transaction, so the fleet-wide totals, the
returned page and the liveness classification all describe one server-clock
instant. `dead_letter_summary` answers depth and age in one statement, for the
same reason.

**Failure and absence.** A non-positive `limit`, `liveness_seconds` or
`sample_cap`, or a non-finite/non-positive `timeout`, raises `ValueError` before
a connection is acquired. `timeout` bounds both pool acquisition and each
server-side statement, so a saturated pool or a read blocked behind a lock fails
rather than hanging the dashboard. An age
field is `None` when there is nothing aged to report — never a fabricated `0.0`
that would read as "one just arrived".

### `queue_summary()`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import QueueDepthSummary, QueueSummary
```

| `QueueSummary` field | Type | Description |
|---|---|---|
| `captured_at` | `datetime` | The server-clock instant established at snapshot start that every value below describes. |
| `pending_jobs` | `int` | Fleet-wide count of `pending` jobs. |
| `scheduled_jobs` | `int` | Fleet-wide count of `scheduled` jobs, due or not. |
| `running_jobs` | `int` | Fleet-wide count of `running` jobs. |
| `oldest_due_age_seconds` | `float \| None` | Age of the oldest scheduled job that is already due — the promotion sweep's lag. `None` when nothing is due. |
| `expired_lease_jobs` | `int` | Every `running` job whose `lock_expires_at` has elapsed, including cancel-in-flight jobs — distinct from the `taskq.jobs.running.lease_expired` actionable-zombie gauge, which excludes in-flight cancellations within the cancel grace ladder. |
| `queues` | `tuple[QueueDepthSummary, ...]` | At most `limit` per-queue rows, paused queues first and then by name. |
| `truncated` | `bool` | More queues exist than `queues` returned. |

Each `QueueDepthSummary` carries the `queue` name, its live `pending`,
`scheduled` and `running` counts, and the queue's stored configuration: `paused`
and `max_concurrent` (`None` when the queue is uncapped or has no `queues` row).
Terminal statuses never contribute to any count or row, and the fleet totals
above cover the whole deployment even when `truncated` is true.

### `list_workers()`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import WorkerFleetSummary, WorkerInfo
```

| `WorkerFleetSummary` field | Type | Description |
|---|---|---|
| `captured_at` | `datetime` | The server-clock instant the liveness ages are measured against. |
| `workers` | `tuple[WorkerInfo, ...]` | At most `limit` workers, freshest `last_seen_at` first. |
| `active_count` / `stale_count` | `int` | The whole fleet split by `liveness_seconds`, not just the returned page. |
| `has_live_leader` | `bool` | A leader holds the maintenance lease *and* is inside it (its recorded expiry when it leases, otherwise its last ping within `liveness_seconds`). |
| `liveness_window_seconds` | `int` | The window that classified the fleet, echoed back. When `liveness_seconds` is omitted or `None`, `JobsClient` and `TaskQ` resolve it from `settings.admin_worker_liveness_seconds` (`TASKQ_ADMIN_WORKER_LIVENESS_SECONDS`, default `30`; a bare `JobsClient` without settings falls back to `30`). |
| `truncated` | `bool` | More workers are registered than `workers` returned. |

Each `WorkerInfo` carries `worker_id`, `hostname`, `pid`, the worker's configured
`queues`, `started_at`, `last_seen_at`, `last_seen_age_seconds`, `is_alive`,
`is_leader` (row membership — see `has_live_leader` for whether that leadership
is live), `running_jobs` (the live `running` jobs it holds now, not its attempt
history), and the operator-assigned `worker_label` (`None` when unset).

`InMemoryBackend` has no worker registry, and a fabricated empty fleet would
read as "no workers registered" for a healthy deployment, so `list_workers()`
against it raises
`NotImplementedError("list_workers requires a Postgres-backed worker registry")`.

### `dead_letter_summary()`

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import DeadLetterSummary
```

| `DeadLetterSummary` field | Type | Description |
|---|---|---|
| `installed` | `bool` | `False` only for a positively identified pre-`01.00.48` schema; see below. |
| `open_count` | `int` | Open episodes, exact up to `sample_cap`; past it, the sampled floor with `truncated` true. |
| `truncated` | `bool` | More episodes are open than `sample_cap`. |
| `sample_cap` | `int` | The row budget this read stopped at. The default is `DEAD_LETTER_DEPTH_SAMPLE_CAP` (`taskq.constants`, 1000) — the same cap the maintenance leader's depth gauge samples at. |
| `oldest_open_age_seconds` | `float \| None` | Age of the oldest open episode, exact even when the depth is truncated. `None` when nothing is open. |

Only open episodes count: redriven, discarded and source-reopened episodes are
history. The depth saturates rather than walking an episode storm, so read
`truncated` as "at least this many" — paging `list_dead_letters()` remains the
way to enumerate them.

**Pre-`01.00.48` degradation.** `installed=False` is returned only for a schema
that is positively a pre-`01.00.48` installation: its migration ledger records
TaskQ's initial migration and not the one that creates `dead_letter_entries`.
Every other reason the table cannot be read is an error — an unmigrated or
unrelated schema raises `SchemaNotMigratedError`, and a post-`01.00.48` schema
whose table has gone missing surfaces the underlying error — so a broken schema
never masquerades as a healthy empty queue.

`InMemoryBackend` implements the same semantics as the Postgres backend (open
episodes only, the same saturation at `sample_cap`, the same age against its
injected clock), so both backends answer identically for the same state.

```python no-exec — not executed: fragment, names bound by an earlier fence
queues = await client.queue_summary()
print(queues.pending_jobs, queues.oldest_due_age_seconds)
for depth in queues.queues:
    if depth.paused or depth.pending > 100:
        print(depth.queue, depth.pending, depth.paused)

fleet = await client.list_workers(liveness_seconds=30)
if not fleet.has_live_leader:
    print(f"no live leader: {fleet.stale_count} stale of {len(fleet.workers)} shown")

dead = await client.dead_letter_summary()
if dead.installed and dead.open_count:
    print(f"{dead.open_count} open, oldest {dead.oldest_open_age_seconds:.0f}s")
```

---

## Dead letters

Every transition of a job into terminal `failed` or `crashed` opens a dead-letter episode (a
workflow run's `__flow__` root is excluded; its failure is the run's own). The episode is a
*reference* — the source job's id and attempt, actor, queue, error class, owner kind, and the
structural `dlq_reason` — so the payload stays in exactly one place, the job row. Work the queue
through `JobsClient`'s dead-letter methods, the [`taskq dlq`](cli.md#taskq-dlq) commands, or the
Admin UI's [`/dead-letters`](admin-ui.md#dead-letter-routes) pages; all three delegate to the same
`Backend` verbs. An open `TaskQ` facade mirrors the six methods — the five below
plus [`dead_letter_summary()`](#dead_letter_summary), the cheap triage read — and
forwards them to its `JobsClient`, with the same
signatures and outcomes shown here.

```python no-exec — not executed: fragment, names bound by an earlier fence
async def list_dead_letters(
    self, filters: DeadLetterFilter | None = None, *, limit: int = 50, cursor: str | None = None
) -> DeadLetterPage: ...


async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None: ...


async def redrive_dead_letter(
    self,
    dead_letter_id: UUID,
    *,
    request_id: UUID | None = None,
    actor_by: str | None = None,
    max_attempts: int | None = None,
    time_budget: timedelta | None = None,
) -> RedriveOutcome: ...


async def redrive_dead_letters(
    self,
    filters: DeadLetterFilter | None = None,
    *,
    limit: int = 100,
    batch_size: int = 100,
    request_id: UUID | None = None,
    actor_by: str | None = None,
    max_attempts: int | None = None,
    time_budget: timedelta | None = None,
    dry_run: bool = False,
) -> RedriveBatchResult: ...


async def discard_dead_letters(
    self,
    target: DeadLetterFilter | Sequence[UUID],
    *,
    reason: str,
    actor_by: str | None = None,
    limit: int = 100,
    batch_size: int = 100,
    dry_run: bool = False,
) -> DiscardBatchResult: ...
```

**Reading.** `list_dead_letters` pages open episodes newest first; `filters=None` means every open
entry (the read is open-set scoped, so no empty-filter guard applies), and `cursor` is the token a
previous page returned in `DeadLetterPage.next_cursor` — page until it comes back `None`. Closed
episodes are history while retained: read one with `get_dead_letter`, which answers `None` when no
episode with that id remains — either because it never existed or because `dlq_prune` deleted a
closed episode after its retention window. That window is a prune-*readiness* rule, not just an
age: `discarded` and `source_reopened` episodes go once aged, while a `redriven` episode is kept
for as long as its source job is still in hot `jobs` — it is the record `retry_job` reads to refuse
re-pending that source — and is deleted on a following sweep once the source is archived or
deleted.

**`DeadLetterFilter`** (frozen dataclass; every field optional) — `actor`, `queue`, `error_class`,
`dlq_reason`, `owner_kind` (`vanilla` / `workflow_node`), `source_job_id`. The same predicate set
drives a paginated read and an unpaginated bulk write, exactly as `JobFilter` does for `list()` and
`cancel_where()`.

**`DeadLetterEntry`** carries the episode's scalars (`dead_letter_id`, `source_job_id`,
`source_attempt`, `source_finished_at`, `actor`, `queue`, `error_class`, `original_status`,
`dlq_reason`, `owner_kind`, `flow_id`, `step_key`, `has_batch_id`, `entered_at`, `state`) plus the
closure fields (`request_id`, `redriven_job_id`, `closed_at`, `closed_by`, `close_reason`). It
carries no payload or traceback by design: read the source row with `get_row(entry.source_job_id)`,
which falls back to `jobs_archive`.

**Redriving** queues a fresh clone of the source job (a new id, `pending`, attempt `0`, the source's
payload, tags and retry settings; `max_attempts` defaults to the actor's stored ceiling, and
`time_budget` replaces the source's deadline — without it the source's deadline is kept unless it
has already elapsed). The source row stays terminal, and the episode closes as `redriven` with the
clone linked in `redriven_job_id`. **The clone is the re-run:** while the episode is `redriven`,
`retry_job(source_job_id)` returns `False` and leaves the source terminal (the Admin UI answers
`409`, the CLI exits non-zero), so the same non-idempotent work cannot be pending twice. The clone
itself is an ordinary job — if it fails, its own episode is opened and retrying it works normally.
`request_id` is the idempotency token for a single redrive:
replaying it returns `already_redriven` with the recorded clone. On a bulk run it is recorded as
audit provenance only. `redrive_dead_letters` examines up to `limit` entries in bounded committed
batches of `batch_size`. A completed call returns one `RedriveOutcome` per examined entry; an
exception after an earlier batch commits that batch but returns no aggregate result. Refused entries
stay open and can be selected again newest-first, so resolve or exclude them before re-running to
reach older entries. `dry_run=True` previews with `would_redrive` and writes nothing.

**A refusal is a value, never an exception and never success.** `RedriveOutcome.status` is one of
`redriven`, `already_redriven`, `would_redrive`, `not_found`, `not_open`, `source_unavailable`,
`skipped_workflow_owned`, `skipped_batch_member`, `skipped_deadline_required`,
`skipped_singleton_active`; `RedriveOutcome.ok` is true only for `redriven` / `already_redriven`.
Workflow-owned entries carry `flow_id` and `step_key` so the caller can name the verb that owns the
retry (`taskq flows retry <flow_id> <step_key>`); [cli.md's status table](cli.md#taskq-dlq-redrive)
maps each status to that next step. `source_unavailable` means the source is gone from both `jobs`
and `jobs_archive`: nothing can be cloned, and the episode can only be discarded.

**Discarding** closes the targeted episodes with the caller's `reason` recorded as `close_reason`
and `actor_by` as `closed_by`; it never touches the source row and never runs anything.
`DiscardBatchResult.dead_letter_ids` lists the episodes a write actually closed (`.discarded` is
the count); a dry run instead lists the ids it would close. An id the target named that was already
closed does not appear in either form.

```python no-exec — not executed: fragment, names bound by an earlier fence
from datetime import timedelta

from taskq import DeadLetterFilter

page = await client.list_dead_letters(DeadLetterFilter(dlq_reason="retries_exhausted"), limit=20)
first = page.entries[0]

outcome = await client.redrive_dead_letter(
    first.dead_letter_id, max_attempts=5, time_budget=timedelta(hours=2)
)
if not outcome.ok:
    print(outcome.status)  # e.g. skipped_workflow_owned, source_unavailable

closed = await client.discard_dead_letters(
    [first.dead_letter_id], reason="provider contract retired", actor_by="ops@example.com"
)
print(closed.discarded)
```

The vocabulary is importable from `taskq`: `DeadLetterEntry`, `DeadLetterFilter`,
`DeadLetterOwnerKind`, `DeadLetterPage`, `DeadLetterReason`, `DeadLetterSourceStatus`,
`DeadLetterState`, `DiscardBatchResult`, `RedriveBatchResult`, `RedriveOutcome`, `RedriveStatus`.

---

## `backpressure()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def backpressure(
    self,
    queues: Sequence[str],
    *,
    parent_id: UUID | None = None,
) -> BackpressureSnapshot: ...
```

A read-only typed read of the submit path's backpressure state, mirroring
the reader methods (`get_row`, `list`) — deliberately **not** an `enqueue`
kwarg: `enqueue` is generic `JobHandle[R]` and no flag may flip the reply
type. One call answers, per queue: "is this queue at or past its admission
boundary?"

```python no-exec — not executed: fragment, names bound by an earlier fence
snapshot = await client.backpressure(["payments"])
entry = snapshot.queues["payments"]
if entry.state == "over":
    shed_or_delay()
elif entry.state == "unknown":
    log.warning(entry.reason)  # what could not be seen, never a fake verdict
```

### The three halves of every verdict

| Field | What it is | Cost |
|---|---|---|
| `depth` | Jobs holding a pending slot **in this queue** (pending + scheduled) — the queue-local, ops view. **Reported, not verdict-bearing.** | One indexed aggregate per call (`count_pending_jobs_by_queue`, the `count_active_jobs` pattern), all queried queues in one round trip. |
| `binding_actor` / `admission_load` / `effective_max_pending` | **The verdict's basis.** The admission cap is per-ACTOR and governs the actor's pending+scheduled count across **all** queues (`enqueue_max_pending_count`: `WHERE actor = $1`, enforced at every enqueue). The binding actor is the queue's routing actor with the smallest headroom (its own cap minus its own all-queue count); `admission_load` is that actor's count; `effective_max_pending` is its stored cap, read from the client-side `ActorCapacityCache` TTL snapshot (default 5s staleness bound — the same snapshot enqueue admission itself resolves through). | Zero I/O beyond one warm-up refresh per TTL window (shared with the enqueue path) plus one `count_pending_jobs` aggregate for the union of the routing actors. |
| `children_depth` | The fan-out parent's pending children **outside** this queue — the exact `parent_id` ledger. **Reported, not verdict-bearing:** every pending child already counts toward its OWN actor's cap (wherever it sits), which is the number admission enforces — the fan-out pressure reaches the verdict through the routing actors' admission loads, and this field is the parent-attributed view of the same rows. | One more aggregate round trip, only when a parent is in play. |

The verdict: `state` is `"over"` when any routing actor's own all-queue
count is at or over its stored cap — the next enqueue for that actor is
likely refused with `MaxPendingExceededError` — and `"ok"` only when every
routing actor resolves and none is over.

### Why the verdict is actor-scoped, not queue-scoped

The cap is `WHERE actor = $1` — an actor's traffic split across queues
(an explicit `queue=` override, or a queue move) accumulates in ONE
count that the queue-local depth cannot see. A queue-local verdict
false-OKs exactly there: 9 pending in the assigned queue + 9 via the
override read "9 < 10, ok" while the next enqueue is refused at 18 >=
10. The verdict therefore compares what the cap actually governs (the
actor's own count), and the queue-local `depth` stays as the ops view.

### The fan-out half: exact `parent_id` accounting

A fan-out parent (a dispatcher enqueuing thousands of children) needs its
children's pending depth visible. The ledger is **exact**: every child
enqueue made under a parent's context stamps `jobs.parent_id` with the
parent's job id (a plain column, migration `01.00.23_01` — deliberately
**no foreign key**, so it never serializes child inserts behind the parent
row and never blocks a retention purge; a dangling `parent_id` — parent
purged, children pending — is a defined, harmless state the count handles
by construction).

Inside a worker, the parent context is already installed (the same
contextvar pair that drives tag inheritance, set at worker entry), so an
actor body needs no arguments:

```python no-exec — not executed: fragment, names bound by an earlier fence
from datetime import timedelta

from taskq import Snooze


@actor()
async def dispatch_orders(payload, ctx) -> None:
    snapshot = await ctx.jobs.backpressure(["order_items"])  # ambient parent = THIS job
    entry = snapshot.queues["order_items"]
    if entry.state == "over":
        # Shed by re-scheduling this attempt: a Snooze returns the slot to the
        # worker instead of holding it inside an in-actor sleep.
        raise Snooze(timedelta(seconds=1))
    for order in payload.orders:
        await ctx.jobs.enqueue(enrich_item, order)  # child: parent_id stamped
```

Outside a worker (or for an explicit parent), pass `parent_id=`. The
fan-out pressure reaches the verdict through the routing actors' own
counts: every pending child is a row of ITS target actor, and that
actor's cap governs its all-queue count — so children piling up on the
target queue turn the TARGET queue's verdict `over`, which is exactly
the admission truth (the next child will be refused by the same
arithmetic). `children_depth` is the parent-attributed ledger view of
those same rows (pending children of the parent outside the queried
queue), reported for observability; children already in the queried
queue are in its `depth` and are never counted twice.

### Fail-open: `unknown`, never a fabricated verdict

Any half the verdict needs that cannot be seen forces `state="unknown"`
with `reason` naming it: a sick database (the read fails or exceeds its
bounded wait), a backend built before the staged reads existed, no
capacity snapshot, a queue no stored assignment routes (the unserved-queue
corner), or a routing actor whose cap lives only in the
`@actor(max_pending=...)` **literal** — code is invisible to another
process, so set a stored override (`taskq actor-config set --max-pending`)
to make the read exact. When SOME routing actors resolve and others do
not, a resolved actor that is over still reads `over` (that actor's
refusal is certain), but `ok` is withheld (an unresolved actor may be
over — claiming ok would be the false-ok). The read never raises on
backend trouble; the one exception is a missing schema, which surfaces as
`SchemaNotMigratedError` — a setup defect is not degraded data (the actor
body's `ctx.jobs.backpressure()` translates it identically).

### As-of: the snapshot states its own age

The snapshot carries `as_of` (the UTC instant of the read) and
`cap_age_seconds` (how old the capacity snapshot the caps came from was —
computed from the last refresh that SUCCEEDED, so a sustained-failure
regime reports the data's real age instead of resetting fresh on every
failed retry; bounded by the TTL, default 5s; `None` when no snapshot
exists, then every cap half reads `unknown` with its reason). The depth
half was **exact at `as_of`** and advisory from it on; a caller surfacing
the number to users can show the staleness story honestly instead of
guessing (the stale-state lesson every cache-and-refresh design learns
the hard way: a stale verdict presented as fresh).

### Dangling parents: first-class states, never errors

`parent_id` has no foreign key, so nothing in the database distinguishes a
parent that **never existed** (a stale or fabricated id) from one
**purged by retention** from one **not yet inserted** (children stamped
before the parent's row commits). The snapshot makes no attempt to
distinguish them either — all three are just "children pending", the count
counts children by `parent_id` and never joins to the parent row, and the
verdict is the same well-formed `ok`/`over` in all three cases. That is
deliberate pricing, not an oversight: an advisory signal measures
admission pressure, which is a property of the CHILDREN; telling the
three dangling cases apart would cost a join per read and buy a
distinction no caller can act on. Oban Pro needed three separate
mechanisms (Lifeline, `ignore_deleted`, `preserve_workflows`) to mop up
this ambiguity because its signals special-case missing parents; this
read defines the dangling state as ordinary instead. The one honest
posture note: pending children of a purged parent run **orphaned** (no
parent to observe them) — that is a lifecycle question for the caller,
not a count question, and the snapshot refuses to fabricate a difference.

### Retention is linkage-safe by construction

The prune sweep's candidates are TERMINAL rows only (`finished_at`-bounded);
a pending child — of a live parent or a purged one — is never a purge
candidate, so a purge pass running mid-workflow cannot strand or corrupt
pending children.

### Advisory semantics

The read is a check; the enqueue is a later act. The race between them is
acceptable by design — the signal **predicts** admission, it does not
reserve it. The cap half carries the capacity cache's TTL staleness bound
(default 5s); the depth half is a real count but ages the moment it is
taken. Callers needing certainty use `enqueue`'s own typed refusal
(`MaxPendingExceededError`), which stays the single enforcement point.

Measured cost (100k-row hot table, PG 18, min of 5): the depth aggregate
serves the whole call from `jobs_parent_pending_idx`-shaped index walks —
a 10k-pending-children fan-out counts in ~2.6 ms; the enqueue COPY path's
parented vs unparented rate difference is inside noise (the partial index
only touches parent-stamped rows). See `scripts/measure_parent_id_cost.py`.

---

## `SubJobEnqueuer`

`SubJobEnqueuer` is accessed as `ctx.jobs` inside an actor body. It is not instantiated directly
by application code. For actor-side usage see [Actor API: Sub-job enqueuing](actors.md#sub-job-enqueuing).

!!! warning "Transactional sub-enqueue: session state, not concurrency, is the constraint"
    Sub-enqueues join the actor's transaction only when a LOOP-scope `asyncpg.Connection` is
    registered in DI. With `max_concurrency > 1` the worker opens a dedicated per-slot
    transaction pool, each job transacts on its own connection, and the actor receives that
    same slot connection by injection: its own writes join the transaction, and concurrent
    slots never share a connection, so the transactional path is correct at any concurrency
    (the startup event `transactional_consume_per_slot` announces the mode). The slot
    connections are fresh direct-DSN connections, but they are not stripped of the
    registration's session state: before building the pool the worker reads the registered
    connection's live `search_path` and `role` and opens every slot connection with them as
    startup settings (logging `slot_pool_inherits_registered_session`), so unqualified table
    references and RLS-driving roles resolve identically at every concurrency, and a
    `with_connection_init` / `make_dedicated_conn_factory(setup=...)` registration also
    replays its per-connection setup (type codecs included). A raw, already-built value
    (`register_value`) or a factory that does not declare its init hook cannot hand
    driver-sealed codecs across; the worker logs
    `slot_pool_registered_setup_not_inherited` at WARN when that boundary is
    crossed, and a query relying on such a codec sees the driver's default representation.
    The per-slot pool costs `max_concurrency + 1` direct connections, so a
    `TASKQ_MAX_CONCURRENCY=1` worker is the minimal-connection-budget shape. Without a
    LOOP-scope `Connection` (the default worker,
    including a LOOP-scope `asyncpg.Pool` registration, which does not activate the
    transactional path), `ctx.jobs` commits each child immediately through the worker pool
    (autonomous mode; the startup log warns `sub_enqueue_autonomous_fallback`). See
    [ops.md: Fan-out at scale](ops.md#5-fan-out-at-scale-chunks-cursors-idempotency) for the
    consequences for chaining patterns.

### Handle limitations

Handles returned by `ctx.jobs.enqueue()` and `ctx.jobs.enqueue_batch()` do **not** have a client
bound to them. Calling `.status()`, `.refresh()`, `.attempts()`, or `.cancel()` on these handles
raises `RuntimeError`. `.wait()` and `.poll_result()` work because they read through the backend
directly. To re-read a sub-job from application code, pass its `job_id` to a full `JobsClient`
instance:

```python no-exec — not executed: fragment, names bound by an earlier fence
sub_handle = await ctx.jobs.enqueue(process_item, ItemPayload(item_id=item_id))
sub_job_id = sub_handle.job_id  # safe: job_id is always available

# Later, from application code with a full client:
result_handle = await client.get(sub_job_id, result_adapter=process_item.result_adapter)
```

### `enqueue()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def enqueue(
    self,
    actor_ref: ActorRef[P, R],
    payload: P,
    *,
    connection: asyncpg.Connection | PoolConnectionProxy | None = None,
    scheduled_at: datetime | None = None,
    priority: int | None = None,
    fairness_key: str | None = None,
    metadata: dict[str, object] | None = None,
    identity_key: IdentityKey | None = None,
    idempotency_key: IdempotencyKey | str | None = None,
    idempotency_scope: str | None = None,
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] | None = None,
    max_pending: int | None = None,
    tags: list[str] | None = None,
    inherit_tags: bool = True,
    schedule_to_close: datetime | None = None,
    start_to_close: timedelta | None = None,
    heartbeat_timeout: timedelta | None = None,
) -> JobHandle[R]: ...
```

Enqueues a single sub-job. Accepts the same options as `JobsClient.enqueue()` except:

- No `queue` override (sub-jobs use the actor's declared queue).
- No explicit `trace_id` / `span_id` (extracted from the active OTel span).
- `connection` may be passed to use a specific `asyncpg.Connection` or pool-acquired
  `PoolConnectionProxy` rather than the LOOP-scope connection. Overlapping writes on one
  in-flight connection are refused with `ConcurrentConnectionError` — one connection is one
  unit of work.

#### Tag inheritance

Sub-jobs inherit the parent job's tags by default (`inherit_tags=True`). When no
explicit `tags` are passed, the sub-job carries the parent's tags. When explicit
`tags` are passed, they merge with the parent's tags (parent first, deduplicated).

| `inherit_tags` | `tags` | Resulting job tags |
|---|---|---|
| `True` (default) | `None` | Parent job's tags (or `()` if parent has none) |
| `True` (default) | `["new-tag"]` | Parent tags + explicit tags, merged (union, parent-first, deduped) |
| `False` | `None` | `()` (no inheritance) |
| `False` | `["new-tag"]` | `("new-tag",)` (explicit only) |

Pass `inherit_tags=False` to suppress inheritance for a specific sub-job.

#### Setting the parent context: `parent_tags`

Inside a built-in worker, the parent context (tags and job id) is installed at worker
entry, so an actor body needs no arguments. Consumers writing their own dispatch loop
or test harness install the same context with
[`parent_tags`](../api-reference/client.md), a public re-export from
`taskq.client` (and from `taskq`); an actor body can also nest it to re-scope tags
for a subset of children:

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.client import parent_tags


@actor()
async def dispatch_tagged_orders(payload, ctx) -> None:
    with parent_tags(("tenant:acme", "priority:high"), job_id=ctx.job_id):
        for order in payload.orders:
            # child inherits ("tenant:acme", "priority:high"), parent_id stamped
            await ctx.jobs.enqueue(enrich_item, order)
```

The block sets the parent's tags for tag inheritance and — when `job_id=` is passed
(accepting either `JobId` or a plain `UUID`, such as `ctx.job_id`) — the parent's job id
for the fan-out ledger (`parent_id` stamped on every child enqueue, see
[the fan-out half](#the-fan-out-half-exact-parent_id-accounting)). Omitting `job_id`
leaves the ambient parent id (and root lineage) in place, so a nested
`with parent_tags(("extra",)):` block can re-scope tags without disturbing parentage.
Both tags and any installed parent id reset on exit within the current task (success,
exception, or cancellation). Tag inheritance applies to sub-job enqueuing (`ctx.jobs`
inside an actor body), not to a plain `JobsClient.enqueue()`. The `job_id=` half also
applies to `JobsClient`: its single and batch enqueues stamp the ambient parent id for
the fan-out ledger, while leaving their explicitly supplied tags unchanged.

**Blast radius:** inherited tags make sub-jobs visible to `cancel_where` filters
matching those tags. A shared/utility sub-job enqueued by a tenant-tagged parent
will be swept up in that tenant's `cancel_where`.

`enqueue_batch()` does **not** inherit parent tags: batch items carry their own
`EnqueueItem.tags`. This asymmetry is deliberate: batch fan-out callers typically
set per-item tags explicitly.

#### `schedule_to_close` / `start_to_close` / `heartbeat_timeout`

`schedule_to_close` and `start_to_close` override the actor's declared defaults for
this specific sub-job. `heartbeat_timeout` has no actor-level declaration and is
call-site-only: it sets this sub-job's holder-liveness promise, enforced by the
leader's reclaim sweep (a holder silent past it is crash-reclaimed even while the
global `TASKQ_LOCK_LEASE` is still valid). `schedule_to_close` bounds total
wall-clock time *including* time snoozed on `wait_for_batch`; finalizer-style
sub-jobs that snooze for long periods should set it generously or not at all.

The per-call `max_pending=` argument is resolved against the operator-owned stored cap and
the `@actor(...)` literal, not in place of them: against a non-NULL stored
`actor_config.max_pending` the tighter of the two wins (`min(stored, per_call)`): explicit
load shedding is never widened by an operator override, and no code path can raise the
operator's cap. With nothing stored, the per-call argument wins outright over the literal
(historical behavior; actor code may loosen its own declaration).

### `enqueue_batch()`

```python no-exec — not executed: fragment, names bound by an earlier fence
async def enqueue_batch[R: BaseModel | None](
    self,
    items: Sequence[EnqueueItem[R]],
    *,
    batch_id: UUID | None = None,
    connection: asyncpg.Connection | PoolConnectionProxy | None = None,
    failure_policy: BatchFailurePolicy | None = None,
    finalizer: EnqueueItem[Any] | None = None,
) -> BatchHandle[R]: ...
```

Enqueues multiple sub-jobs and returns a [`BatchHandle[R]`](#batchhandleresultt) — the same
signature and return type as the client's [`enqueue_batch()`](#enqueue_batch), one call site
down: the actor body's fan-out and the client's are one operation. `R` is typed by the items'
result model: a single-actor batch infers `BatchHandle[EmailResult]`, and a batch mixing actors
infers `BatchHandle[ResultA | ResultB]` so `await handle.wait()` narrows accordingly. Each
`EnqueueItem` carries `actor_ref`, `payload`, and the per-job options (`scheduled_at`, `priority`,
`fairness_key`, `metadata`).

Read the batch through its typed accessors — the return is a handle, not a list, so index
subscripting is gone:

```python no-exec — not executed: fragment, names bound by an earlier fence
batch = await ctx.jobs.enqueue_batch(items)

batch_id: UUID = batch.batch_id  # shared id stamped into every item's metadata.batch_id
first: JobHandle[EmailResult] = batch.item_handles[0]  # one handle per item, enqueue order
result = await first.wait()
if batch.finalizer_handle is not None:
    await batch.finalizer_handle.wait()
```

All items share a single `batch_id` UUID written into each job's `metadata.batch_id` field. When
`batch_id` is omitted a UUIDv7 is auto-generated; pass it explicitly to correlate the sub-jobs
with a finalizer job enqueued separately.

**Managed batches (`failure_policy` / `finalizer`) are all-or-nothing.** With either given, the
batch row, its members, and the finalizer are inserted as one atomic unit through
`Backend.enqueue_batch_atomic` on every connection mode. A `max_pending` cap refusal surfaces as
the backend's plain `MaxPendingExceededError` with nothing written (not a
`PartialBatchError`), and any existing batch row for the id — active or terminal — raises
`BatchIdExistsError`; on a backend that simulates transactions
(`supports_transactional_simulation=True`, e.g. `InMemoryBackend`) the managed batch is deferred
with the rest of the buffer instead, so the call returns a synthetic handle and the refusal
surfaces when `flush_buffer()` replays the batch after the parent commits — reported as
`SubEnqueueError` with the batch's members and finalizer in `failed_items` (see
[Sub-job enqueuing: the deferred flush](actors.md#sub-job-enqueuing)). The finalizer's handle is
appended last in `batch.job_handles` and exposed
as `batch.finalizer_handle`, and the finalizer is not stamped with `batch_id` metadata (see
[Batch finalizer](#batch-finalizer)); `failure_policy` drives the abort-on-consecutive-failures
semantics ([Batch failure policies](#batch-failure-policies)).

**Without extras, the batch keeps its partial-failure and append contract.** An existing ACTIVE
batch row keeps accepting appends (resumption); an existing TERMINAL row raises
`BatchIdExistsError` — except on a backend that simulates transactions
(`supports_transactional_simulation=True`, e.g. `InMemoryBackend`), where the plain batch is
buffered in memory and terminal batch-id refusal is deferred to `flush_buffer()`, surfacing in
`SubEnqueueError` alongside any other lost buffered sub-jobs.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq import EnqueueItem

await ctx.jobs.enqueue_batch(
    [
        EnqueueItem(actor_ref=send_email, payload=EmailPayload(to="a@example.com")),
        EnqueueItem(actor_ref=send_email, payload=EmailPayload(to="b@example.com"), priority=1),
    ]
)
```

**Partial failure raises `PartialBatchError` on the no-extras arms.** The autonomous mode (no
LOOP-scope connection) attempts every item independently; every successful item is committed,
including items after a failure, and the call raises with the house shape for partial batch
admission: `succeeded_count` (items committed by this call), `failed_items` (a list of
`(index, exception)` pairs into the caller's `items` list), and `total` (the original batch
size). The connection arm speaks the same contract: a per-actor `max_pending` partition refusal
there is converted to `PartialBatchError` (within-cap actors' items are inserted first). Retry
only the failed indices — a blind whole-batch retry duplicates the committed items — or give
items `idempotency_key`s so the retry dedupes. On a LOOP-scope connection the inserted items
ride the parent's transaction: catching the error inside the actor body and returning normally
commits them; letting it propagate rolls everything back. See the
[Exceptions API reference](../api-reference/exceptions.md).

---

## Error handling

All exceptions are in `taskq.exceptions`. Import directly:

```python
from taskq.exceptions import (
    BatchMaxPendingExceededError,
    MaxPendingExceededError,
    MaxPendingLockTimeoutError,
    SingletonCollisionError,
    PayloadValidationError,
    JobFailed,
    ResultUnavailable,
)
```

| Exception | Raised when |
|---|---|
| `MaxPendingExceededError` | `enqueue()` called when `pending + scheduled` count >= `max_pending`. Fields: `actor` (str), `current_count` (int), `max_pending` (int). |
| `MaxPendingLockTimeoutError` | `enqueue()` on a capped actor could not acquire the per-`(schema, actor)` serialization advisory lock within its budget (default 5 s): cap check never ran. Two distinct causes: too many concurrent producers racing the same actor, **or** a single long-running caller transaction holding the lock for its own lifetime (e.g. a transactional actor's `ctx.jobs` sub-enqueue to a capped actor, held until that actor's commit/rollback; see the operational note above). Same `BackpressureError` family as `MaxPendingExceededError`; same response (retry later or shed load; for the transactional-holder cause, also check for a long-running actor sub-enqueueing to this capped actor). Fields: `actor` (str), `timeout_ms` (float). |
| `UniqueForLockTimeoutError` | `enqueue()` with `unique_for` + `identity_key` could not acquire the per-`(schema, actor, identity_key)` single-flight advisory lock within its budget (default 5 s, `DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS`): the dedup answer for one identity could not be determined in time; nothing was inserted. NOT a `BackpressureError` (no capacity problem), though it is counted in `taskq.backpressure.errors` under `kind="unique_for_lock_timeout"` alongside the capacity kinds. Response: retry the same enqueue: it typically dedupes against the winner's row (`was_existing=True`). Fields: `actor` (str), `identity_key` (str), `timeout_ms` (float). |
| `BatchMaxPendingExceededError` | A bulk enqueue (`enqueue_batch()` / `enqueue_batch_fast()` / the chunked arm of `enqueue_batch_streaming()`) partitioned admission per actor and refused some: the within-cap actors' items were inserted first, then this raises. Fields: `refusals` (list of `MaxPendingExceededError`, one per over-cap actor), `refused_indices` (actor -> indices into the caller's items), `admitted_count` (int). Not a `MaxPendingExceededError` subclass: part of the batch is already stored; retry only the refused items or rely on idempotency keys. An `except BackpressureError` handler catches this too and must consult `admitted_count` / `refused_indices` before any whole-batch retry. |
| `SingletonCollisionError` | `enqueue()` called for a singleton actor that already has an active job. Fields: `actor` (str), `blocking_job_id` (UUID or None), `retry_after` (timedelta or None). |
| `PayloadValidationError` | Pydantic validation of the payload fails at enqueue time or at dispatch time. Non-retryable regardless of retry policy. Fields: `actor`, `payload_schema_ver`, `validation_errors`, `item_index`. |
| `JobFailed` | `JobHandle.wait()` or `JobHandle.poll_result()` observed a non-success terminal status. Field: `row` (JobRow) with `status`, `error_class`, `error_message`, `error_traceback`. |
| `ResultUnavailable` | `JobHandle.wait()` or `JobHandle.poll_result()` observed `"succeeded"` but no usable result is stored (TTL expired, `None` returned where `R` is non-`None`). Fields: `row` (JobRow), `reason` (`"result_ttl_expired"` | `"not_stored"`; the past stamp in the `"result_ttl_expired"` case proves the TTL elapsed, not whether a sweep removed the result). |

**Catching backpressure generically.** `MaxPendingExceededError`, `SingletonCollisionError`, and
`BatchMaxPendingExceededError` all subclass `BackpressureError`, so `except BackpressureError` is a
valid catch-all for enqueue-time backpressure, with one hazard: the batch variant raises **after
the within-cap actors' items are stored**, so a generic handler that retries the whole batch
duplicates them. Consult `admitted_count` / `refused_indices` before retrying (retry only the
refused items, or rely on `idempotency_key`s to deduplicate a whole-batch retry).

For the retention gap signal (`EventRetentionGapError`, raised by a resumed `watch_reclaims`
stream whose cursor the event-prune watermark passed): recovery after a crash-before-consume is
to recreate the watcher fresh (`watch_reclaims(after_id=0)`), accepting the loss the error
reported, the deleted events cannot be refilled.

**The catch-all.** Every library-raised error subclasses `TaskQError` — the table above is the
typed layer, and `except TaskQError` is the correct fallback in handlers that must never let a
library error escape uncaught. Two deliberate escapees do NOT subclass it: `UnencodableValue`
subclasses `TypeError` (the historical orjson contract — an `except TypeError` swallows it) and
`RateLimitDependencyUnavailable` (with its subclass `RateLimitStoreCorrupt`) subclasses
`RuntimeError`. If those three matter to your handler, catch them explicitly beside the
`TaskQError` clause. The full taxonomy — every class, its fields, and its remedy — is indexed
in the [Exceptions API reference](../api-reference/exceptions.md).

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.exceptions import JobFailed, ResultUnavailable

try:
    result = await handle.wait(timeout=30.0)
except JobFailed as exc:
    print(f"job {exc.row.id} failed: {exc.row.error_class}: {exc.row.error_message}")
except ResultUnavailable as exc:
    print(f"job {exc.row.id} succeeded but result is gone (TTL?)")
except TimeoutError:
    print("job did not finish within 30 seconds")
```

---

## Full enqueue-and-wait example

```python
import asyncio
from pydantic import BaseModel
from taskq import TaskQ, actor
from taskq.exceptions import JobFailed, MaxPendingExceededError


class TranscribePayload(BaseModel):
    media_url: str
    language: str = "en"


class TranscribeResult(BaseModel):
    transcript: str
    confidence: float


@actor(queue="media", max_pending=500)
async def transcribe_audio(payload: TranscribePayload) -> TranscribeResult:
    # ... call transcription service ...
    return TranscribeResult(transcript="Hello world", confidence=0.98)


async def main() -> None:
    from taskq.settings import TaskQSettings

    settings = TaskQSettings.load()

    # First run on a fresh database: apply the schema migrations
    # (`taskq migrate up` does the same from the CLI).
    import asyncpg
    from taskq.migrate import apply_pending_locked

    conn = await asyncpg.connect(str(settings.resolved_pg_dsn_direct))
    try:
        # phase=None applies every migration phase, matching `taskq migrate up`.
        await apply_pending_locked(conn=conn, schema=str(settings.schema_name), phase=None)
    finally:
        await conn.close()

    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        try:
            handle = await tq.enqueue(
                transcribe_audio,
                TranscribePayload(media_url="https://media.example.com/clip.mp3"),
            )
        except MaxPendingExceededError as exc:
            print(f"queue full ({exc.current_count}/{exc.max_pending}), try later")
            return

        print(f"enqueued job {handle.job_id}, was_existing={handle.was_existing}")

        try:
            result: TranscribeResult = await handle.wait(timeout=30.0)
            print(f"transcript: {result.transcript} (confidence {result.confidence:.0%})")
        except JobFailed as exc:
            print(f"failed: {exc.row.error_class}: {exc.row.error_message}")
        except TimeoutError:
            print("timed out waiting for transcript")


asyncio.run(main())
```

!!! note "The worker must consume the actor's queue"
    This actor is declared on `queue="media"`; a worker started without
    `--queues media` consumes only `default`, so `handle.wait()` would time
    out with the job parked and nothing to claim it:
    `taskq worker --actors myapp.actors:registry --queues media`.

This example is the spine of the fleet demo (`examples/fleet_demo/`; run with
`uv run python -m examples.fleet_demo.run_demo`): it enqueues through the
client, cancels through `taskq job cancel`, and reads the run back through
`taskq insights` — on real containers, with a real worker subprocess.

---

## Idempotency example

Use `idempotency_key` to prevent duplicate execution when a caller may retry the enqueue call
(e.g. after a network error):

```python no-exec — not executed: fragment, names bound by an earlier fence
async def send_order_confirmation(client: JobsClient, order_id: str) -> str:
    """Enqueue a confirmation email, safe to call multiple times for the same order."""
    handle = await client.enqueue(
        send_confirmation_email,
        ConfirmationPayload(order_id=order_id),
        # Namespace the key to avoid collisions with other actors.
        idempotency_key=f"send_confirmation_email:{order_id}",
    )
    if handle.was_existing:
        print(f"order {order_id}: email already enqueued, returning existing job")
    return str(handle.job_id)
```

**Rules:**

- The key is unique within its `idempotency_scope` (the default scope `None`/`""`
  preserves the prior global-dedupe behavior). Always namespace it:
  `"actor_name:entity_id"`.
- Maximum length: **1024 UTF-8 bytes** (`TASKQ_IDEMPOTENCY_KEY_MAX_BYTES`, raisable to 1300). The bound is the composite unique index `jobs_idempotency_scope_key_uniq`: a Postgres btree v4 entry cannot exceed 2704 bytes, counted encoded, so the cap is in bytes, not characters. Empty and whitespace-only keys raise `ValueError`.
- A duplicate key returns a handle with `was_existing=True` pointing at the original job.
- `idempotency_key` does not bypass `max_pending` - the `max_pending` count check runs
  **before** the idempotency-key upsert. If the queue is full, `MaxPendingExceededError` is
  raised and no row is inserted, whether the key is new or a duplicate: re-enqueuing with an
  existing key on an actor already at its cap raises the error rather than returning the
  existing handle. On a queue with headroom, a duplicate key returns a handle with
  `was_existing=True`. Only `unique_for` (evaluated at step 2, before `max_pending`) bypasses
  the queue-depth check unconditionally.

---

## Batch enqueue example

Enqueue a fan-out of notifications and poll until the whole batch is done:

```python
from pydantic import BaseModel

from taskq import EnqueueItem, TaskQ, actor, wait_for_batch
from taskq.exceptions import BatchMaxPendingExceededError


class NotifyPayload(BaseModel):
    user_id: str
    message: str


@actor(queue="notifications", max_pending=10_000)
async def send_notification(payload: NotifyPayload) -> None:
    # ... deliver notification ...
    pass


async def notify_users(tq: TaskQ, user_ids: list[str], message: str) -> None:
    items = [
        EnqueueItem(
            actor_ref=send_notification,
            payload=NotifyPayload(user_id=uid, message=message),
            idempotency_key=f"send_notification:{uid}:{message[:32]}",
        )
        for uid in user_ids
    ]

    try:
        batch = await tq.enqueue_batch(items)
    except BatchMaxPendingExceededError as exc:
        refusal = exc.refusals[0]
        print(f"notification queue full ({refusal.current_count}/{refusal.max_pending})")
        return

    print(f"enqueued {batch.size} notifications, batch_id={batch.batch_id}")

    # wait_for_batch owns the poll cadence (snooze_via_exception=False blocks
    # until every child is terminal) on the client's own pool: no hand-rolled
    # loop, no second pool, nothing to leak.
    status = await wait_for_batch(
        tq.pg_pool,
        batch.batch_id,
        schema=tq.schema,
        snooze_via_exception=False,
    )
    print(f"batch done: {status.succeeded} ok, {status.failed} failed")
```

---

## Tags

Tags are user-defined keyword labels stored in `jobs.tags text[]`. They have no functional behaviour: no routing, no priority, no lifecycle side effects, and are meant entirely as a user-specified construct for grouping, filtering, and categorizing jobs.

### Adding tags at enqueue

```python no-exec — not executed: fragment, names bound by an earlier fence
handle = await client.enqueue(
    send_email,
    EmailPayload(to="user@example.com"),
    tags=["notification", "priority-high", "tenant-acme"],
)
```

Tags can also be set per-item in batch enqueues:

```python no-exec — not executed: fragment, names bound by an earlier fence
items = [
    EnqueueItem(actor_ref=process, payload=p, tags=["batch-abc", "chunk-1"]),
    EnqueueItem(actor_ref=process, payload=q, tags=["batch-abc", "chunk-2"]),
]
await client.enqueue_batch(items)
```

### Tag validation

Tags must match `\A\w(?:[\w\-:]*\w)?\Z`:
- At least 1 character
- Starts and ends with a word character (`[a-zA-Z0-9_]`)
- Middle can contain word characters, hyphens, or colons (so namespaced tags like `tenant:acme` and `env:us-east:1` work)
- No leading or trailing hyphen or colon
- Maximum 255 characters per tag
- Duplicates are silently removed (first-occurrence order preserved)
- Empty or invalid tags raise `ValueError` at enqueue time

### Filtering by tags

Use `JobFilter.tags` with array-overlap semantics (matches jobs that have **any** of the given tags):

```python no-exec — not executed: fragment, names bound by an earlier fence
page = await client.list(
    JobFilter(
        actor="send_email",
        status="failed",
        tags=["priority-high", "tenant-acme"],
        limit=50,
    )
)
```

SQL: `WHERE tags && $n::text[]` backed by a GIN index. Tags filtering works in the admin UI via `?tags=comma,separated,values`.

