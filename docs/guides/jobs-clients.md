# Jobs and Clients

`JobsClient` is the entry point for enqueuing, reading, and cancelling jobs. It
wraps a `Backend` and adds typed payload serialisation, `JobHandle[R]`
construction, and result models. `TaskQ` is the same client with the connection
lifecycle: it owns the Postgres pool, the Redis client, and the LISTEN
transport, so it is what application code should use in production.

This page covers the single-job path. Batch enqueue, failure policies, and
finalizers live on [Batches](jobs/batches.md).

## A first client call

```python
import asyncio
from datetime import UTC, datetime

from pydantic import BaseModel

from taskq import FakeClock, JobFilter, JobsClient, actor
from taskq.testing import InMemoryBackend


class GreetPayload(BaseModel):
    name: str


class GreetResult(BaseModel):
    message: str


@actor
async def greet(payload: GreetPayload) -> GreetResult:
    return GreetResult(message=f"hello {payload.name}")


async def main() -> None:
    backend = InMemoryBackend(clock=FakeClock(start=datetime.now(UTC)))
    client = JobsClient(backend)
    backend.register_stub(greet, lambda payload, ctx: {"message": f"hello {payload['name']}"})

    handle = await client.enqueue(greet, GreetPayload(name="ada"))
    print(handle.job_id, handle.was_existing)

    await backend.run_until_drained()
    result = await handle.wait()
    print(result.message)

    row = await client.get_row(handle.job_id)
    print(row.status if row is not None else "missing")

    page = await client.list(JobFilter(actor="greet", limit=10))
    print(len(page.jobs))


asyncio.run(main())
```

Against Postgres, swap `JobsClient(InMemoryBackend(...))` for
`TaskQ(dsn=...)` and run a worker. Every method below works on both.

## Job lifecycle

```
pending   -> running   -> succeeded
                       -> failed        (retried -> pending, or terminal)
                       -> cancelled
                       -> crashed
                       -> abandoned
                       -> scheduled     (Snooze: the job reschedules itself)

pending   -> scheduled (operator snooze)

scheduled -> pending   (scheduled-to-pending sweep, about once per second)
          -> scheduled (operator snooze, later only)

running   -> scheduled (Snooze, or RetryAfter with a future scheduled_at)
```

| Status | Meaning |
| --- | --- |
| `pending` | Waiting in the queue and eligible for dispatch |
| `scheduled` | Not yet eligible: either enqueued with a future `scheduled_at`, or an interrupted job still inside its hold |
| `running` | Claimed by a worker and executing |
| `succeeded` | The actor returned and the result is stored |
| `failed` | The actor raised and the retry budget is exhausted, or `DeadlineExceeded` |
| `cancelled` | Cancelled before or during execution |
| `crashed` | The worker process died mid-execution |
| `abandoned` | An operator cancel escalated and the actor did not exit within `cancellation_grace_period + cleanup_grace_period` |

Terminal statuses (`succeeded`, `failed`, `cancelled`, `crashed`, `abandoned`)
never transition again.

**Interruptions.** A graceful shutdown that reaches a still-running job releases
it: the row returns to `pending`, or to `scheduled` behind the remaining
termination budget when the actor never unwound, with the interrupted attempt
spent and `interrupt_count` bumped. The spent attempt is what guarantees a re-run
cannot share an attempt epoch with the process that was shutting down. Each
release writes one `job_events` transition with `reason = 'interrupted'`. An
operator cancel already in flight still wins the row. A crash (SIGKILL, OOM, a
lost heartbeat) also spends the attempt and additionally writes a
`job_attempts` audit row.

**Archival.** When a terminal job's per-status retention period elapses, default
30 to 90 days depending on status, the maintenance leader's prune sweep moves it
from `jobs` to `jobs_archive`. When the archive retention period elapses, default
one year, the archive expiry sweep deletes the row. The admin UI job page follows
this chain. See [Configuration](configuration.md) for the retention settings.

**Deferred jobs.** Pass a timezone-aware `scheduled_at` to delay execution. The
job is stored as `scheduled` and is not dispatched until then. The elected
maintenance leader runs a `scheduled_to_pending` sweep about once per second,
promotes due jobs, and sends a `pg_notify` wake signal so idle workers pick them
up immediately.

Two timing notes:

- **Promotion needs a live leader.** After a leader dies, takeover waits out its
  lease (`TASKQ_LEADER_LEASE`, 40 s by default), so a `scheduled_at` job can wait
  that long before the new leader's first pass. Size deadline-critical windows
  against the lease, not the sweep interval.
- **Always pass UTC-aware datetimes.** Naive datetimes are rejected at the
  backend boundary, and promotion can lag by up to about a second.

## `TaskQ()`

`TaskQ` owns the pool, the Redis client, and the LISTEN transport, and exposes
the job operations plus `tq.actors`. Use it as an async context manager, or call
`open()` and `close()` yourself when a framework owns the lifecycle.

```python no-exec - needs a running Postgres
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings


async def main() -> None:
    settings = TaskQSettings.load()
    async with TaskQ(dsn=str(settings.resolved_pg_dsn_pooled)) as tq:
        print(tq.schema)


asyncio.run(main())
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `dsn` | `str \| None` | `None` | Explicit Postgres DSN. Mutually exclusive with `pool` and `pool_factory`. With all three omitted, a supplied `settings` object or mapping must configure a DSN, otherwise construction refuses the implicit localhost default. |
| `pool` | `asyncpg.Pool \| None` | `None` | An open pool you own. `close()` will not close it. |
| `pool_factory` | `PoolFactory \| None` | `None` | Zero-argument async factory returning a pool. TaskQ owns the result, and `reload_credentials()` re-invokes it to rotate the pool. |
| `pg_provider` | `PgCredentialProvider \| None` | `None` | Shorthand for `pool_factory=make_pg_pool_factory(...)`. Needs an explicit or settings-resolved `dsn`, and conflicts with `pool_factory`. |
| `close_pg_provider` | `bool` | `False` | Let `close()` release the provider. Requires `pg_provider`; a non-`bool` raises `TypeError`. See [Credential provider ownership](#credential-provider-ownership). |
| `schema` | `str \| None` | `None` | Schema name. An explicit value wins, then `settings.schema_name`, then `TASKQ_SCHEMA_NAME` from the environment, then `"taskq"`. |
| `min_pool_size` | `int` | `1` | Initial connections for every pool TaskQ builds itself |
| `max_pool_size` | `int` | `5` | Maximum connections for every pool TaskQ builds itself |
| `redis_url` | `str \| None` | `None` | Redis URL for progress fanout. TaskQ owns the client and closes it. Conflicts with `redis_client`, `redis_factory`, `redis_provider`, and `enable_redis=False`. |
| `redis_client` | `redis.asyncio.Redis \| None` | `None` | An open Redis client you own. `close()` will not close it. |
| `redis_factory` | `RedisFactory \| None` | `None` | Zero-argument async factory returning a Redis client. TaskQ owns it, initialises it at `open()` unless `lazy_redis_open=True`, and replaces it on `reload_credentials()`. |
| `redis_provider` | `RedisCredentialProvider \| None` | `None` | Shorthand for `redis_factory=make_redis_client_factory(...)` |
| `close_redis_provider` | `bool` | `False` | The Redis counterpart of `close_pg_provider` |
| `enable_redis` | `bool` | `True` | `False` suppresses every Redis setting without mutating your settings object. Explicit Redis arguments beside it raise `ValueError`. |
| `lazy_redis_open` | `bool` | `False` | Skip the eager `initialize()` at `open()`. See [Deferring the eager open](#deferring-the-eager-open). |
| `redis_protocol` | `Literal[2, 3] \| None` | `None` | RESP protocol for a TaskQ-built or provider-backed Redis client |
| `pg_conn_factory` | `ConnFactory \| None` | `None` | Factory for the LISTEN connection behind `watch_reclaims()`, for deployments with no DSN |
| `listen_conn` | `asyncpg.Connection \| None` | `None` | A pre-built LISTEN connection you own and can share |
| `poll_timeout` | `float` | `30.0` | Longest gap between transport wakeups before job state is re-fetched. Must be a finite positive number of seconds; zero, negative, non-finite, boolean, and non-numeric values raise `ValueError` at construction. The `watch_reclaims(poll_timeout=...)` override is validated the same way at call time. On Postgres alone, `stream()` polls every `min(poll_timeout, 0.5)` seconds, never below 0.1 s and jittered by 20%. |
| `reclaim_event_visibility_delay` | `timedelta \| None` | 2 s | Margin `watch_reclaims()` and `watch_events()` assume between a `job_events` INSERT and its COMMIT. It must match the worker fleet's margin. |
| `reload_interval` | `float \| None` | `None` | Seconds between credential-reload rebuilds. This is a constructor argument only; `settings.reload_interval` is ignored here. Requires a factory or provider and a positive finite value. |
| `reload_schedule` | `ReloadSchedule \| None` | `None` | A `taskq.auth.ReloadSchedule` the provider shorthand's factory records credentials on. Requires `pg_provider` and conflicts with `reload_interval`. |
| `lifecycle_kwargs` | `Callable[[], PoolLifecycleKwargs] \| None` | `None` | Callable returning pool lifecycle kwargs, invoked per pool build. Requires `pg_provider`. |
| `settings` | `TaskQSettings \| Mapping[str, str \| None] \| None` | `None` | Programmatic configuration. See [Programmatic settings injection](#programmatic-settings-injection). |

The full class docstring also renders on the
[Client API reference](../api-reference/client.md).

**Method parity with `JobsClient`.** `TaskQ` implements every `JobsClient` method
except `invalidate_actor_capacity_cache()`, which stays on the raw client for
long-lived tooling. It adds the lifecycle (`open()`, `close()`), `stream()`,
`progress_stream()`, `retry_job()`, `watch_reclaims()`, `watch_events()`,
`reload_credentials()`, and `tq.actors`. Wherever this page shows `tq.some_method(...)`,
the call works on either face unless it is one of those.

`tq.retry_job(job_id)` re-pends a terminal job. It returns `False`, leaving the
row terminal, when the job already has a redriven dead-letter episode: the clone
is the re-run, and re-pending the source too would run the same work twice. A
workflow graph node, or a run's `__flow__` root, raises
`WorkflowRetryRequiredError` naming the run; retry those through
`retry_workflow_node` or `taskq flows retry <run_id> <node_key>`, which only
retries a `failed` node inside a non-cancelled run.

### Credential provider ownership

A `pg_provider` or `redis_provider` is yours by default: the client closes every
pool and Redis client it built through the provider, never the provider itself.
When the provider exists only for this client, hand its teardown over:

```python no-exec - fragment, the DSN and URL belong to the deployment and this needs the aad extra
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
async with tq:  # close() also releases the provider, exactly once
    ...
```

- **Validation order.** A non-`bool` flag raises `TypeError`, then
  `close_redis_provider=True` beside `enable_redis=False` raises `ValueError`,
  then an opt-in with no provider behind it raises `ValueError`. Ownership is
  never inferred from an opaque source.
- **Shared providers close once.** One instance behind both stores is released
  exactly once, under any combination of the two flags. Deduplication is by
  identity, so two distinct providers that compare equal are each released.
- **Two phases.** `close()` drains every current and retired client, pool, and
  Redis client before it starts provider teardown. Distinct providers then close
  concurrently, each bounded by `CLOSE_TIMEOUT_SECS` (5 s).
- **Failure isolation.** A failing or hung provider teardown is logged
  (`provider-teardown-close-error` or `provider-teardown-close-timeout`) and
  never raised from `close()`, and it never blocks a sibling provider.
- **One lifecycle.** An opted-in client refuses `open()` after `close()` with
  `RuntimeError`. Calling `close()` twice is safe and idempotent.
- **Rotation is not close.** A failed or cancelled `reload_credentials()` leaves
  the serving generation and its provider in place.

### Sizing a host lifespan around `close()`

`close()` runs two sequential phases, each bounded at 5 s per resource: resource
drains first (the `JobsClient`, the Redis clients, and the pool, which models at
6 s because a hung pool close is terminated at the bound and then drains
asyncpg's cancelled maintenance task for up to one more second), then delegated
provider drains (one concurrent step of at most 5 s).

`tq.worst_case_close_timeout` reports that model for the client in hand: 6 s
without delegated provider teardown, 11 s with it. Read it before `open()` and
use it to size the outer shutdown deadline.

```python no-exec - fragment, the host's own shutdown deadline and client come from the application
import asyncio

from taskq.client import worst_case_client_close_timeout

# Before a client exists: 6.0 without delegated providers, 11.0 with them.
worst_case_client_close_timeout()
worst_case_client_close_timeout(close_providers=True)


async def shutdown(tq):
    # + 5.0 covers scheduling headroom. Add one more pool-close bound when
    # scheduled credential rotation can land mid-close.
    async with asyncio.timeout(tq.worst_case_close_timeout + 5.0):
        await tq.close()
```

The number is a model, not a guarantee. It excludes event-loop scheduling
headroom, cleanup of an in-flight scheduled rotation, generator cleanup for
active `watch_reclaims()` or `stream()` iterators, coroutines that resist
cancellation, and a synchronous provider `close()` that outlives the await
bounding it. When a close overruns, check those before blaming the backend. For
scale: Docker's `stop_grace_period` defaults to 10 s, below the 11 s
provider-delegated tail, while Kubernetes defaults to 30 s.

## Programmatic settings injection

By default `TaskQ` reads configuration from the process environment and the
`.env` cascade. An application that embeds TaskQ cannot ask its host to mutate
`os.environ`, so `TaskQ(..., settings=...)` accepts the configuration directly.

```python
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings


async def main() -> None:
    # load_from_dict builds settings without the env cascade;
    # load_with_overrides deliberately layers over it. Here the environment
    # supplies the DSN, as in any normal deployment.
    settings = TaskQSettings.load()
    async with TaskQ(settings=settings) as tq:
        print(f"schema: {tq.schema}")


asyncio.run(main())
```

### Accepted forms

| Form | Behaviour |
| --- | --- |
| `None` (default) | The process environment and `.env` cascade |
| `TaskQSettings`, including a `WorkerSettings` subclass | Deep-copied into a detached snapshot at construction. That snapshot drives the client with no `os.environ` or `.env` reads, and a `WorkerSettings` snapshot keeps its `queues` and `queues_strict` semantics. |
| `Mapping[str, str \| None]` | Settings field names mapped to raw values, scoped to the fields a client reads. A field the client does not read is refused rather than ignored. |

Mapping keys are settings field names (`pg_dsn`, `schema_name`, `redis_url`, and
so on), the same spelling `TaskQSettings.load_with_overrides({...})` accepts. An
embedder that wants a fully validated settings object can build one with
`TaskQSettings.load_from_dict({...})`, whose keys are environment-variable
spellings and which reads nothing else, or with `load_with_overrides({...})`,
which keeps the ambient values for fields it does not name. See
[Configuration](configuration.md).

```python
import asyncio

from taskq import TaskQ
from taskq.settings import TaskQSettings


async def main() -> None:
    # In a real embedder these values come from the host's own configuration.
    loaded = TaskQSettings.load()
    client_settings = {
        "pg_dsn": str(loaded.resolved_pg_dsn_pooled),
        "schema_name": loaded.schema_name,
    }
    async with TaskQ(settings=client_settings) as tq:
        print(f"schema: {tq.schema}")


asyncio.run(main())
```

### Fail fast at construction

An invalid `settings` argument is refused before any I/O:

- A `TaskQSettings` instance that never ran a load, such as a bare
  `TaskQSettings()`, raises `ValueError`, because its field defaults carry no
  validated topology. Load it with `load()`, `load_from_dict({...})`, or
  `load_with_overrides({...})` first. `TaskQSettings.is_loaded` distinguishes the
  two.
- A mapping that names a field `TaskQ` does not read raises `ValueError` naming
  the unsupported fields, so a typo cannot silently configure nothing. That
  covers unknown names and known fields belonging to another surface, such as
  `admin_port`, `health_token`, `reload_interval`, and the SSO and worker-only
  knobs.
- Any other type raises `TypeError` naming the accepted forms.

```python no-exec - fragment, documents refusals that must raise
from taskq import TaskQ
from taskq.settings import TaskQSettings

TaskQ(settings=TaskQSettings())  # ValueError: the instance never ran a load
TaskQ(settings={"admin_port": "8080", "pg_dsn": "postgresql://u:p@h/db"})
# ValueError: unsupported field(s): admin_port
```

### Snapshot behaviour

A supplied settings object is deep-copied into a detached snapshot at
construction. Every later `open()`, failed-open retry, and reopen reuses that
snapshot with no environment reads, even if `os.environ` changes in between. Your
instance is never mutated: calling its `reload()` afterwards does not move an
already-built client. Two clients built from one settings instance stay isolated.

### Precedence

| Concern | Rule |
| --- | --- |
| Connection source | An explicit `dsn`, `pool`, or `pool_factory` wins. With none, the settings' resolved pooled DSN is the target. With neither, construction raises `ValueError` instead of dialling localhost. |
| Schema | Explicit `schema=` beats the settings' `schema_name`, which beats `"taskq"`. With `settings=None`, the environment supplies `schema_name` before that default. |
| Redis | An explicit `redis_client`, `redis_factory`, or `enable_redis=False` suppresses the settings' Redis configuration entirely. `redis_provider=` instead consumes the settings' `redis_url` as the endpoint its factory authenticates to. Otherwise an explicit `redis_url` or `redis_protocol` wins. A blank `redis_url=""` is still a `ValueError`. |

`settings.reload_interval` is deliberately not honoured on `TaskQ(...)`. The
reload cadence comes from `reload_interval=` or a `reload_schedule=`, and asking
for it where there is nothing to rebuild (`dsn=` or `pool=`) raises `ValueError`.
A mapping that names `reload_interval` is refused as a non-client field.

## `JobsClient`

`JobsClient` is lightweight: construction performs no I/O. Create one per
application and share it for the life of the process. The pool belongs to the
`Backend`, not the client, so a per-request client adds overhead and no
isolation.

```python no-exec - excerpt of a larger listing, does not stand alone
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
| --- | --- | --- | --- |
| `backend` | `Backend` | required | The backend to delegate to: `PostgresBackend` in production, `InMemoryBackend` in tests |
| `clock` | `Clock \| None` | `SystemClock()` | Kept for API compatibility. It stamps nothing on the enqueue path, because an immediate job passes `scheduled_at=None` and the backend's server decides. Inject a `FakeClock` for the in-memory backend's sweep and time-travel behaviour. |
| `settings` | `TaskQSettings \| None` | `None` | Settings threaded to `JobHandle` for features such as Redis-backed progress fanout |
| `capacity_cache_ttl` | `float` | `5.0` | How long a cached per-actor `max_pending` headroom reading is trusted before it is re-counted. This is the TTL behind "an operator `max_pending` change takes effect within seconds". |

`InMemoryBackend` and `FakeClock` come from `taskq.testing`. See the
[Testing API reference](../api-reference/testing.md).

### `invalidate_actor_capacity_cache()`

Drops the cached `actor_config.max_pending` snapshot so the next `enqueue()`
re-counts headroom instead of waiting out the TTL. Normal operation does not
need it; it is the escape hatch for tooling and tests that just changed the table.

```python
import asyncio
from datetime import UTC, datetime

from pydantic import BaseModel

from taskq import FakeClock, JobsClient, actor
from taskq.testing import InMemoryBackend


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

    # A tool just rewrote the stored max_pending. Drop the cached snapshot so
    # the next enqueue re-counts headroom instead of waiting out the TTL.
    client.invalidate_actor_capacity_cache()
    print("capacity snapshot dropped")


asyncio.run(main())
```

An operator running `taskq actor-config set` on another pod needs no call from
this one: enqueues here pick the change up within the TTL.

`client.backend` returns the injected backend, so `JobHandle` and tooling can
read it without touching a private attribute.

## The `TaskQClient` injection type

`TaskQClient` is the structural `typing.Protocol` for a service that enqueues,
queries, cancels, schedules, or inspects jobs. `TaskQ` and `JobsClient` both
satisfy it, so application code can annotate `client: TaskQClient` and accept
either.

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

```python no-exec - fragment, names bound by an earlier fence
from taskq import TaskQ


async def production_client(tq: TaskQ) -> JobPage:
    return await pending_jobs(tq)
```

`TaskQClient` deliberately excludes lifecycle and backend-specific escape
hatches: `open()`, `close()`, `pg_pool`, `redis_client`, `backend`, `actors`,
`stream()`, `watch_events()`, `watch_reclaims()`, `retry_job()`, `schema`, and
`reload_credentials()`. A service that takes a `TaskQClient` must not depend on
them; take the concrete client when it needs one of those surfaces.

The protocol is not `@runtime_checkable`. `isinstance()` on a runtime-checkable
protocol checks attribute presence, not signatures, so it would accept a
mismatched client. Use `TaskQClient` in annotations and let the type checker
verify the candidate.

## Redis configuration and the broker check

Both clients expose a zero-I/O configuration predicate and a bounded
connectivity check, so callers can gate optional Redis behaviour and run
readiness checks without touching private attributes.

```python no-exec - fragment, names bound by an earlier fence
@property
def redis_configured(self) -> bool: ...


async def ping_redis(self, *, timeout: float = 2.0) -> bool: ...
```

### `redis_configured`

`True` when a Redis client is configured: a caller-supplied `redis_client`, the
one built from `redis_url`, or the credential-backed one from `redis_factory` or
`redis_provider`. It performs no I/O. On `TaskQ` it is usable before `open()`
and after `close()`, because it reports configuration rather than liveness. On
`JobsClient` it reads `False` after `close()`.

It says nothing about whether the broker answers. That is what `ping_redis()` is
for.

### `ping_redis()`

Sends one `PING` bounded by `timeout` seconds (default 2.0) and returns `True`
on `PONG`. It never closes or replaces the client and never calls `initialize()`
itself, though a lazily opened handle may initialize on this first command.

| Outcome | When |
| --- | --- |
| `True` | The broker answered `PONG` within `timeout` |
| `ValueError` | `timeout` cannot bound the check: a `bool`, a non-number, `NaN`, `inf`, or `<= 0`. Rejected before anything is sent. |
| `TimeoutError` | The check exceeded `timeout`. The scheduler's timeout is chained as `__cause__`. |
| `RuntimeError("Redis is not configured on this client")` | Redis is unconfigured. It never returns `False`, because that would conflate a Postgres-only deployment with a broker outage. Guard with `redis_configured`. |
| `ClientNotOpenError` | Called before `open()` or after `close()` on `TaskQ` |
| Driver errors and `asyncio.CancelledError` | Propagate unchanged |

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
            print("redis not configured; skipping broker check")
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
turns a failure into a failed open. `lazy_redis_open=True` skips that call and is
accepted for every owned source.

Pooled clients built from `redis_url`, a settings URL, or `redis_provider`
already connect on the first command, because `redis-py`'s pooled
`Redis.initialize()` is a no-op. So the flag only changes connection timing for
a custom `redis_factory` that returns a dialing client, such as a
single-connection client or a cluster. A successful `open()` is never proof of
Redis readiness; use `ping_redis()` for that.

```python no-exec - fragment, the DSN and URL belong to the deployment
import redis.asyncio as redis_async

from taskq import TaskQ


async def make_single_connection_redis() -> redis_async.Redis:
    return redis_async.Redis.from_url(redis_url, single_connection_client=True)


lazy = TaskQ(
    dsn=dsn,
    redis_factory=make_single_connection_redis,
    lazy_redis_open=True,
)
await lazy.open()  # skips the dialing initialize(); the first command connects
```

What the flag does not change:

- **Ownership and teardown.** The handle is owned and closed exactly as before,
  and `aclose()` on a never-initialised client is a no-op.
- **The factory still runs.** A `redis_factory` or `redis_provider` is invoked at
  `open()`, and a provider's credential preflight still runs once per build. Both
  keep their timeouts, so an unreachable credential issuer still fails the open.
- **Rotation stays eager.** `reload_credentials()` initialises replacements
  before publishing them, so a rotation never publishes an unverified handle.
- **A caller-owned handle is never initialized.** `lazy_redis_open=True` beside
  `redis_client=`, beside `enable_redis=False`, or with no owned Redis source at
  all raises `ValueError`. A non-`bool` raises `TypeError`.

When the skip leaves the first command to dial, an unreachable broker raises the
driver error on that command or on `ping_redis()`. It never returns `False`, and
it never closes the handle, so the next call retries.

## `enqueue()`

```python no-exec - fragment, names bound by an earlier fence
async def enqueue(
    self,
    ref: ActorRef[P, R],
    payload: P,
    *,
    queue: QueueName | None = None,
    durable: bool = True,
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
    acquire_timeout: float | None = None,
) -> JobHandle[R]: ...
```

Serialises the payload through `ref.payload_type`, inserts the job, and returns a
typed `JobHandle[R]`.

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `ref` | `ActorRef[P, R]` | required | The actor to dispatch |
| `payload` | `P` | required | Payload instance, re-validated through `ref.payload_type` |
| `queue` | `QueueName \| None` | `ref.queue` | Explicit queue placement. By default this is a durable override that pins the job to that queue for its life. See [Durable queue overrides](#durable-queue-overrides). |
| `durable` | `bool` | `True` | With an explicit `queue=`, `True` writes a durable `queue_override`; `False` keeps first-placement-only routing where re-pends follow the actor's assignment. Ignored when `queue` is omitted. A non-`bool` value raises `TypeError` before backend I/O. |
| `allow_unregistered` | `bool` | `False` | Per-call escape from `TASKQ_QUEUES_STRICT` for dynamic queue names no registered actor predicts. The unserved-queue warning still logs. Inert when strict mode is off. |
| `scheduled_at` | `datetime \| None` | `None` | When the job becomes eligible. `None` means now, and the backend's server stamps `scheduled_at` and picks `pending` or `scheduled`. A future value must be timezone-aware; naive datetimes raise `ValueError`. |
| `priority` | `int \| None` | `None` | Dispatch priority inside the queue. Higher runs first. An explicit value always wins; otherwise the actor's effective default applies. See [Actor defaults](#actor-defaults-priority-and-tags). |
| `schedule_to_close` | `datetime \| None` | derived from `retry.time_budget` | **Deprecated**, and it emits a `DeprecationWarning`: an absolute datetime crosses clock domains. Declare `retry.time_budget` on the actor instead, which anchors to the database clock. When supplied, a timezone-aware value overrides the derived interval, and a job not terminal by then fails with `error_class='DeadlineExceeded'`. Must be strictly later than `scheduled_at` when both are supplied; an inverted or equal window raises `ValueError` (dispatch requires `scheduled_at <= now < schedule_to_close`, so the job could never execute). |
| `start_to_close` | `timedelta \| None` | `None` | Per-attempt timeout measured from when a worker locks the job, enforced with `asyncio.wait_for` around the actor call |
| `heartbeat_timeout` | `timedelta \| None` | `None` | Per-job holder-liveness promise, enforced by the leader's reclaim sweep. A running job whose holder has been silent past this is crash-reclaimed even while `TASKQ_LOCK_LEASE` is still valid. Must be greater than zero, and at least twice the fleet's `TASKQ_HEARTBEAT_INTERVAL`. |
| `identity_key` | `IdentityKey \| None` | `None` | Opaque identifier for the logical entity, for example `"account:42"`. Required for `unique_for` to take effect, and used by fairness scheduling. |
| `fairness_key` | `str \| None` | `None` | Partitions dispatch order so one key cannot monopolise the queue. Requires the queue in `round_robin` mode; on the default `strict_fifo` it is stored and ignored. See [Workers](workers.md#queue-dispatch-modes). |
| `idempotency_key` | `IdempotencyKey \| None` | `None` | Prevents duplicate insertion, unique within its scope. See [`idempotency_key`](#idempotency_key). |
| `idempotency_scope` | `str \| None` | `None` | Namespace for `idempotency_key`. `None` or `""` is the global scope. At most `idempotency_key_max_bytes` (1024 by default). A non-empty scope requires `idempotency_key`; without a key the uniqueness index never fires, so the pair is refused with `ValueError`. |
| `trace_id` | `str \| None` | active OTel span | Trace ID for distributed tracing |
| `span_id` | `str \| None` | active OTel span | Span ID for distributed tracing |
| `metadata` | `dict[str, object] \| None` | `{}` | Per-job metadata in the `jobs.metadata` JSONB column. The `singleton` key is merged in when applicable, and your dict is never mutated. The reserved keys `batch_id`, `cron_schedule_id`, and `root_job_id` are stripped rather than rejected, so a caller cannot self-assert batch membership, cron provenance, or fan-out ancestry. |
| `tags` | `list[str] \| None` | `[]` | Per-job tags in `jobs.tags`. Must match `\A\w(?:[\w\-:]*\w)?\Z`, 1 to 255 characters, with interior colons allowed. Unioned with the actor's default tags; `None` and `[]` add nothing. See [Tags](#tags). |
| `connection` | `asyncpg.Connection \| PoolConnectionProxy \| None` | `None` | Your own connection for the INSERT. See [Transactional enqueue](#transactional-enqueue-connection). |
| `acquire_timeout` | `float \| None` | `None` | Maximum seconds to wait when checking out a pool connection before SQL hits the wire; raises `TimeoutError` on expiry. Must be a finite positive float (not `bool`), and is mutually exclusive with `connection=` (passing both raises `ValueError`). |

### Durable queue overrides

An explicit `queue=` is a durable placement override by default. The client
writes both `jobs.queue = X` and `jobs.queue_override = X`. The placement label
`jobs.queue` stays the job's first-placement and historical label, while
`queue_override` pins live routing to `X` for the job's whole life. The pin
survives failure retries, reclaims, snooze and admission denials, shutdown
interruption, operator retries, and dead-letter redrive clones.

Pass `durable=False` beside an explicit `queue=` to keep the earlier
first-placement-only behavior. That stores `queue = X` with
`queue_override = NULL`: the first attempt routes to `X`, and once the row
re-pends it follows the actor's stored assignment in `actor_config.queue`.
`durable` is ignored when `queue` is omitted. Python enqueue then uses the
actor's declared `ref.queue` for first placement with no override; later
re-pends follow the actor's stored assignment. HTTP enqueue is different: its
omitted body `queue` resolves the stored assignment before writing, also with
no override. A non-`bool` value raises `TypeError` before any backend I/O.

The effective routing target of a row is the first of these that applies:

1. `jobs.queue_override` when it is set.
2. For an unpinned re-pended row (`assignment_routed` true), the actor's current
   `actor_config.queue`.
3. Otherwise the recorded `jobs.queue` placement label.

Dispatch, queue pauses, concurrency caps, partition budgets, round-robin
cohorts, scheduled and DLQ wakes, stranded detection, `queue_summary()`, the CLI
`queues depth`, the Admin queue pages, the Insights queue reads, and the live
queue gauges all use that effective target. A job with `queue_override="gpu"`
for an actor whose home queue is `default` is claimed by `gpu` consumers and
obeys `gpu`'s pause, cap, and fairness settings on every attempt, not just its
first. Terminal and
historical analytics stay keyed on the recorded `jobs.queue` placement label.
Retargeting changes only `queue_override` and preserves the placement label.

`JobRow.queue_override` exposes the durable target. `JobHandle.queue` and
`JobContext.queue` remain the placement label, so read `handle.row.queue_override`
when you need the durable target rather than the label. The admin job page shows
the override beside the placement label.

Rows written before the `01.00.61` migration have `queue_override = NULL` and
keep their original behavior. An explicit `enqueue(queue=...)` made before the
upgrade stays first-placement-only; the migration does not backfill.

An actor move (`taskq actor-config move-queue`) never rewrites or carries
override rows. They stay pinned to the source queue and the move reports them as
`override_jobs_on_old_queue`; retarget or clear them with
`taskq queues retarget-overrides --from OLD --to NEW` or `--clear` before
retiring that queue. An actor move also refuses a retiring target queue.

A queue with `retiring_at` set refuses new placements with
`QueueRetiringError`. Existing rows continue to drain. The same error is raised
by an enqueue, a batch item, a dead-letter redrive clone, or an operator move
or retarget that targets a retiring queue.

Workflow node queues, cron fires, and `SubJobEnqueuer` stay out of scope and
write no `queue_override`. `SubJobEnqueuer` has no queue parameter and rejects
any `EnqueueItem` carrying `queue` with `ValueError` before any backend write or
buffered mutation.

### Enqueue evaluation order

Each call runs these checks in order. A match at step 1 or 2 short-circuits the
rest.

1. **Payload validation.** Pydantic re-validates through `ref.payload_type` and
   raises `PayloadValidationError` on failure, which is non-retryable.
2. **`unique_for` dedup.** With `identity_key` provided and `unique_for` set on
   the actor, the client scans for an existing job with the same
   `(actor, identity_key)` inside the window and matching `unique_states`. On a
   match it returns the existing handle with `was_existing=True` and skips
   everything below. The check-then-insert is serialized per
   `(schema, actor, identity_key)` by a transaction-scoped advisory lock keyed
   `taskq:unique_for:<schema>:<actor>:<identity_key>`, so two racing producers
   cannot both insert. The lock wait is bounded at 5 s by default
   (`TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS`); a producer that exhausts the budget gets
   `UniqueForLockTimeoutError`, which wrote nothing. Retry the same enqueue: once
   the winner's row is visible, the retry usually returns it as a dedup hit. A
   value of `0` or less disables the bound.
3. **Singleton pre-flight.** For `singleton=True`, the client checks for an
   existing active job and raises `SingletonCollisionError` on collision,
   including when a tick enqueues its own successor. See
   [Actors: Singleton actors](actors.md#singleton-actors).
4. **`max_pending` count check.** With `max_pending` set, the client counts
   `pending + scheduled` for this actor and raises `MaxPendingExceededError` when
   the count is at or over the cap. Single enqueues are exact under concurrency:
   the count and the INSERT are serialized per `(schema, actor)` by a
   transaction-scoped advisory lock, with a wait bounded at 5 s by default
   (`TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS`). Exhausting that budget raises
   `MaxPendingLockTimeoutError` instead of queueing behind every other producer.
   Treat it exactly like a cap rejection: retry later or shed load. A value of
   `0` or less disables the bound.
5. **`idempotency_key` upsert.** With a key provided and one matching row for the
   same actor, the client returns that handle with `was_existing=True`. A match
   on another actor's row raises `IdempotencyKeyActorMismatchError`.
6. **INSERT.** A new row is written and the handle reports
   `was_existing=False`. A placement into a retiring queue raises
   `QueueRetiringError` and writes nothing.

Bulk paths (`enqueue_batch`, `enqueue_batch_fast`) and cron suppression
deliberately skip the `max_pending` lock: their aggregated pre-insert count is
exact for the batch they admit but approximate under concurrency, and the
overshoot is bounded by the number of racing batches.

**Lock duration with a caller-owned connection.** When the enqueue runs on a
transaction you already opened, the advisory lock is held until *your* commit or
rollback, not released early. A transactional actor's `start_to_close` is
unbounded by default, so a sub-enqueue to a capped actor early in the body can
hold that lock for the whole run, and other producers to the same actor can time
out even though the queue is nowhere near its cap. Actors without `max_pending`
never touch the lock. `InMemoryBackend` enforces `max_pending` with a plain
in-process count and no lock, so tests on it cannot catch a regression here.

### `idempotency_key`

- **Scope.** Keys are unique within `(idempotency_scope, idempotency_key)`. The
  default scope (`None` or `""`) is global. Pass an explicit scope, such as a run
  or batch id, to let the same business key succeed in different scopes.
  Namespace the key per actor: `"send_receipt:order_123"`, not `"order_123"`.
- **A scope needs a key.** A non-empty `idempotency_scope` with no
  `idempotency_key` raises `ValueError` before any write: the uniqueness index
  only fires when a key is present, so the pair would look armed while silently
  disabling idempotency. `None` and `""` scopes remain the global/default scope.
- **A hit on another actor's job is refused.** Uniqueness is per scope across all
  actors, so `enqueue(send_receipt, key="order-1")` after
  `enqueue(refund, key="order-1")` finds the refund's row. Returning that handle
  would be indistinguishable from a real dedup, so the enqueue raises
  `IdempotencyKeyActorMismatchError` naming both actors, with nothing enqueued.
  In `enqueue_batch` the refusal is all-or-nothing, so the batch can be
  resubmitted after fixing the key.
- **Length.** At most 1024 UTF-8 bytes (`TASKQ_IDEMPOTENCY_KEY_MAX_BYTES`,
  raisable to 1300). The bound comes from the composite unique index, whose
  Postgres btree entry cannot exceed 2704 bytes. Empty and whitespace-only keys
  raise `ValueError` before any backend write.
- **No TTL, and no status predicate.** There is no `idempotency_ttl`. The
  insert conflict clause is
  `ON CONFLICT (idempotency_scope, idempotency_key) WHERE idempotency_key IS NOT NULL`:
  the `WHERE` is the partial unique index predicate, not a filter on job status.
  A key therefore collides with a row in any status, `succeeded` and `cancelled`
  included, for as long as that row stays in the hot `jobs` table. The prune
  sweep moves terminal rows to `jobs_archive` rather than deleting them
  immediately: 30 days by default for `succeeded` and `cancelled`, 90 days for
  `failed` and `abandoned` (which also governs `crashed`). Archived rows remain
  there for `archive_retention_period` before hard deletion, and the hot
  `(scope, key)` is released once the row leaves `jobs`. Scope decouples the
  horizon by namespace, not by time. To dedupe for an hour, encode the window
  into the scope string.
- **Collisions are not silent.** A dedup onto a terminal target logs
  `enqueue_deduplicated` at `WARNING`; a dedup onto a non-terminal target logs
  the same event at `INFO`. At batch scale the per-hit terminal `WARNING` lines
  are bounded per call and the remaining hits are reported in one aggregate
  summary `WARNING`. Every dedup increments the `taskq.enqueue.dedups` counter
  (exported as `taskq_enqueue_dedups_total`) with its `dedup_reason`, and
  `JobHandle.deduplicated_onto_terminal` is `True` when the matched row was
  already terminal. `JobHandle.was_existing` is `True` for any dedup hit. See
  [Sweep Patterns: Idempotency by role](sweeps.md#idempotency-by-role) for
  keying rules that let retries deduplicate their own work without letting new
  work collide with finished rows.
- **`idempotency_key` does not bypass `max_pending`.** The cap check at step 4
  runs before the upsert at step 5, so a duplicate key on an actor at its cap
  raises `MaxPendingExceededError` rather than returning the existing handle.
  Only `unique_for` bypasses the cap.

Migrating from an embedded run id to a scope:

```python no-exec - fragment, names bound by an earlier fence
# Before: the run id was baked into the key string.
await client.enqueue(
    sync_actor,
    payload,
    idempotency_key=f"fetch:{sync_run_id}:{doc.id}",
)

# After: the scope carries the run id, the key carries the business key.
await client.enqueue(
    sync_actor,
    payload,
    idempotency_key=f"fetch:{doc.id}",
    idempotency_scope=sync_run_id,
)
```

Both forms dedupe within one run, and the scoped form also lets a later run
re-fetch the same `doc.id` without waiting for prune. The two forms do not dedupe
against each other, so cut over per actor at a quiet point.

### `unique_for` and `singleton` together

Both can be set on one actor, and they enforce different constraints.
`singleton=True` blocks a second enqueue while any active job for the actor
exists, whatever its `identity_key`. `unique_for` plus `identity_key` dedupes per
identity inside the window.

With both set and an `identity_key` provided, `unique_for` is evaluated first. A
dedup hit returns the existing handle without reaching the singleton check. If
the window has elapsed and a new row is being inserted, the singleton check
fires and may raise `SingletonCollisionError`.

`unique_for` is the status-scoped alternative: its preflight runs only when
both `unique_for` and `identity_key` are present, and it matches only jobs whose
status is in `unique_states` inside the window. Omitting `identity_key` leaves
the window inert and emits a warn-once `actor_config_unique_for_ignored` event
on both `JobsClient.enqueue()` and `SubJobEnqueuer.enqueue()`. The default
`unique_states` is `("pending", "scheduled", "running", "succeeded")`, which
includes `succeeded` so the window means "at most one job for this identity in
this period"; `cancelled`, `failed`, `crashed`, and `abandoned` are excluded.
Pass `unique_states=("pending", "scheduled", "running")` explicitly to block
only concurrent execution and let a completed predecessor free the identity. A
match on a `succeeded` row is still a terminal dedup: it logs
`enqueue_deduplicated` at `WARNING`, increments `taskq.enqueue.dedups`, and sets
`JobHandle.deduplicated_onto_terminal`.

Both dedup terms are validated wherever they reach the enqueue boundary: a
resolved `unique_for` must be a positive `timedelta` and a resolved
`unique_states` a non-empty tuple of known job statuses. `JobsClient.enqueue()`,
`TaskQ.enqueue()`, `SubJobEnqueuer.enqueue()` (including per-call overrides),
batch items, and direct `EnqueueArgs` construction raise `ValueError` naming the
field before the invalid job row is written. `unique_states` without
`unique_for` stays valid.

### Idempotency by sweep role

| Property | `idempotency_key` | `unique_for` |
| --- | --- | --- |
| Uniqueness | `(idempotency_scope, idempotency_key)`, schema-wide | `(actor, identity_key)` inside the window |
| Status filter | None; collides with any status in hot `jobs` | Only `unique_states`; default includes `succeeded`, excludes `cancelled`, `failed`, `crashed`, and `abandoned` |
| Lifetime | Until the hot row is pruned to `jobs_archive`: 30 days for `succeeded` and `cancelled`, 90 days for `failed` and `abandoned` (also `crashed`) | Sliding `unique_for` window from `created_at` |
| Preconditions | Key within length and non-blank | Both `unique_for` and `identity_key`; `unique_for` positive `timedelta` and `unique_states` non-empty known-status tuple; omitted `identity_key` is warn-once `actor_config_unique_for_ignored` |
| Observability | `enqueue_deduplicated` at `WARNING` on terminal targets, `INFO` otherwise, aggregate batch `WARNING`, `taskq.enqueue.dedups`, `JobHandle.deduplicated_onto_terminal`, `was_existing` | Same signals |

The three sweep roles use different mechanisms: the root relies on an
enumeration-chain run guard, the successor on an `idempotency_key` carrying the
run identity and advancing link ordinal, and the child on a per-item
`idempotency_key` under the run scope. See
[Sweep Patterns: Idempotency by role](sweeps.md#idempotency-by-role) for the
detailed role table and keying rules, and
[Single-flight the chain](sweeps.md#single-flight-the-chain) and
[When a sweep legitimately cannot chain](sweeps.md#when-a-sweep-legitimately-cannot-chain)
for the surrounding guidance.

### `unique_for` applies to single enqueue and one sub-job batch arm

`unique_for` is a single-enqueue contract. It applies to `TaskQ.enqueue()`,
`JobsClient.enqueue()`, and `SubJobEnqueuer.enqueue()`, which also accepts a
per-call override.

Inside an actor body it applies to exactly one batch shape: a plain
`SubJobEnqueuer.enqueue_batch()` with no connection to write on falls back to
writing each item on its own, and that fallback evaluates `unique_for` per item.
Two items sharing an `(actor, identity_key)` inside the window therefore
collapse onto the first stored job, the same result two `ctx.jobs.enqueue()`
calls would give.

It does **not** apply to `enqueue_batch()`, `enqueue_batch_fast()`, or
`enqueue_batch_streaming()`, nor to a `SubJobEnqueuer.enqueue_batch()` call with
`failure_policy` / `finalizer`, or one that has a connection (the worker's
transaction, a pooled connection, or a `connection=` handed in). Those paths
write every item through bulk inserts, without a
per-identity preflight, because those round trips are exactly what bulk
throughput exists to avoid. Two batch items with the same
`(actor, identity_key)` therefore both insert, and the dispatch identity filter
only ensures one runs at a time. Use per-item `idempotency_key`s to deduplicate
on the paths that resolve collisions; `enqueue_batch_fast()` instead rejects a
duplicate key and rolls back its batch. Items from an actor with `unique_for`
are also counted in full toward `max_pending`. See
[Batches](jobs/batches.md).

### `was_existing`

`JobHandle.was_existing` is `True` when the `unique_for` dedup or the
`idempotency_key` upsert matched an existing row. Use it rather than comparing
`created_at` timestamps.

```python no-exec - fragment, names bound by an earlier fence
handle = await client.enqueue(my_actor, payload, idempotency_key="order-123")
if handle.was_existing:
    print("already enqueued, reusing:", handle.job_id)
```

```python no-exec - fragment, names bound by an earlier fence
handle = await client.enqueue(
    sync_account,
    SyncPayload(account_id="acct_123"),
    identity_key="acct_123",
)
if handle.was_existing:
    print("deduplicated within the unique_for window:", handle.job_id)
```

### Tracing

When an active OTel span is valid, `trace_id` and `span_id` are extracted
automatically. Pass them explicitly to override, or to propagate an external
trace context.

### Transactional enqueue (`connection=`)

Pass an `asyncpg.Connection`, or a pool-acquired `PoolConnectionProxy` as
yielded by `async with pool.acquire() as conn:`, to run the INSERT on your own
connection. `TaskQ.enqueue()` and `JobsClient.enqueue()` both accept it, as do
the three batch methods and the in-actor `ctx.jobs` enqueuer.

- **One connection, one unit of work.** A connection carrying transaction state
  is never shared across concurrent units. asyncpg allows one operation per
  connection at a time, and overlapping writes surface as a raw
  `asyncpg.InterfaceError` that can strand your transaction. Every transactional
  enqueue path refuses an overlapping write up front with
  `ConcurrentConnectionError`, leaving the in-flight write and your transaction
  intact. Give each concurrent task its own connection, or await writes on a
  shared connection sequentially.
- **Atomic commit and rollback.** Inside `async with conn.transaction():`, your
  domain writes and the job row commit or roll back together.
- **Transactional wake.** The `jobs` INSERT trigger's `pg_notify` fires only
  after your outer transaction commits, and never on rollback.
- **Advisory locks.** Locks taken for `unique_for` and `max_pending` are held
  until your outer transaction ends. Keep those transactions short and avoid
  network I/O while they are open.
- **Savepoint isolation.** When the connection is already in a transaction,
  `singleton` collisions and bounded `idempotency_key` waits run inside a
  Postgres savepoint, so catching the error rolls back only the savepoint.
- **Bare connections.** A connection with no transaction open autocommits plain
  enqueues and opens a short internal transaction for the `max_pending` and
  `unique_for` preflight checks.
- **In-memory testing.** `InMemoryBackend` supports `connection=` through
  `enqueue_with_conn`, with full idempotency, mismatch, singleton, and
  `unique_for` parity, without simulating SQL rollback. The concurrency refusal
  is identical on both backends.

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

            # The domain row and the job row are now committed together.
            stored = await tq.get(handle.job_id)
            assert stored is not None
            print(f"committed order and job {stored.job_id}")
    finally:
        await conn.close()


asyncio.run(main())
```

## `JobHandle[R]`

Returned by `enqueue()` and `get()`. `R` flows from the actor's declared return
type.

```python no-exec - fragment, names bound by an earlier fence
handle: JobHandle[OrderResult] = await client.enqueue(process_order, payload)
```

| Property | Type | Description |
| --- | --- | --- |
| `job_id` | `UUID` | The job's identifier |
| `actor_name` | `str` | The actor this job targets |
| `queue` | `str` | The recorded placement label (`jobs.queue`), not necessarily the live effective route when `queue_override` is set or an actor move routes the job. See [Durable queue overrides](#durable-queue-overrides). |
| `row` | `JobRow` | The last row this handle observed. Seeded at construction by the row `enqueue()` or `get()` fetched, advanced by `refresh()`, `status()`, `poll_result()`, and `wait()`, and free to read with no round trip. `progress_stream()` does not advance it. Read-only. |
| `was_existing` | `bool` | `True` when the handle wraps a deduplicated job rather than a fresh insert |

### `wait()`

```python no-exec - fragment, names bound by an earlier fence
async def wait(self, *, timeout: float | None = None) -> R: ...
```

Polls at 0.5 s intervals until the job is terminal, then validates the stored
result through `result_adapter` and returns `R`. Each poll advances `row`, and on
return `row` is the terminal row the result came from.

`timeout` defaults to `None`, meaning wait indefinitely. Otherwise it must be a
finite non-negative number; invalid values raise `ValueError` before any backend
call, and zero raises `TimeoutError` immediately.

| Exception | When |
| --- | --- |
| `JobFailed` | The terminal status is not `succeeded`. `exc.row` carries the full row. |
| `ResultUnavailable` | The job succeeded but no result is stored, because the TTL expired or the actor returned `None` for a non-`None` `R`. `exc.row` is available and `reason` is `"result_ttl_expired"` or `"not_stored"`. |
| `pydantic.ValidationError` | The stored result does not match `R`. |
| `TimeoutError` | `timeout` elapsed before any terminal transition. |
| `ValueError` | `timeout` is a `bool`, a non-number, `NaN`, `±inf`, or negative. |

### `poll_result()`

```python no-exec - fragment, names bound by an earlier fence
async def poll_result(self, *, read_timeout: float | None = None) -> R | NotFinished: ...
```

One bounded backend read: at most one `get`, never a poll and never a sleep. Use
it when your code owns the cadence, such as an HTTP polling endpoint or a
non-blocking orchestrator. It works on client-backed and backend-only handles and
advances `row` exactly as `wait()` does.

It returns `NotFinished(status=...)` for `pending`, `scheduled`, or `running`,
and the validated `R` otherwise. For `JobHandle[None]`, a terminal success
returns `None`, which is distinct from `NotFinished`.

| Exception | When |
| --- | --- |
| `JobFailed` | The terminal status is not `succeeded` |
| `ResultUnavailable` | Succeeded with no usable result |
| `pydantic.ValidationError` | The stored result does not match `R` |
| `KeyError` | The job is in neither `jobs` nor `jobs_archive`. The handle keeps its last observed row. |
| `TimeoutError` | `read_timeout` elapsed before the read returned |
| `ValueError` | `read_timeout` is a `bool`, a non-number, `NaN`, `±inf`, or `<= 0` |

```python no-exec - fragment, names bound by an earlier fence
from taskq import NotFinished

outcome = await handle.poll_result(read_timeout=2.0)
if isinstance(outcome, NotFinished):
    return {"status": outcome.status}
return {"status": "succeeded", "result": outcome}
```

### `status()`, `refresh()`, `attempts()`, `cancel()`

```python no-exec - fragment, names bound by an earlier fence
async def status(self) -> JobStatus: ...


async def refresh(self) -> JobRow: ...


async def attempts(self) -> list[AttemptRow]: ...


async def cancel(self, reason: str | None = None) -> CancelResult: ...
```

- `status()` is a single non-blocking read that advances `row`.
- `refresh()` re-reads the full row without waiting for terminal state, and
  leaves `handle.row` equal to what it returned.
- `attempts()` returns every `AttemptRow` in attempt order.
- `cancel()` delegates to `JobsClient.cancel()`.

`status()`, `refresh()`, `attempts()`, and `cancel()` raise `RuntimeError` on a
handle created through `ctx.jobs`, which has no client bound. `wait()` and
`poll_result()` work there because they read through the backend directly.

### `progress_stream()`

```python no-exec - fragment, names bound by an earlier fence
async def progress_stream(
    self, *, include_children: bool = False
) -> AsyncIterator[ProgressEvent]: ...
```

Streams live progress events. With Redis configured it subscribes to the job's
pub/sub channel and yields in real time; without Redis it polls Postgres every
500 ms and synthesises events from row differences. It yields until a
`terminal=True` event. A terminal row always yields first. A non-terminal row
replays first only when its sequence or status differs from the handle's snapshot;
a matching snapshot receives no duplicate opening event, and the live tail starts
at the current sequence and status. A consumer whose snapshot is behind therefore
does not wait for the next publish.

`include_children=True` streams the whole fan-out tree rooted at this job: its
own channel plus the tree channel every descendant publishes to, at any depth.
The stream then ends only when the root is terminal and no descendant is live.
That mode requires Redis and fails closed with `ProgressTreeTooLargeError` past
4096 tracked jobs.

`progress_stream()` does not advance `row`, because its transport reads are not
recorded on the handle, and advancing only on the Postgres fallback would make
the behaviour backend-dependent.

`ProgressEvent` carries `kind` (`"progress"` or `"state_change"`), `job_id`,
`parent_id`, `root_job_id`, `actor`, `ts`, `seq`, `status`, `step`, `percent`,
`detail`, `data`, and `terminal`.

```python no-exec - excerpt of a larger listing, does not stand alone
async for event in handle.progress_stream():
    if event.percent is not None:
        print(f"{event.percent:.0f}%: {event.detail}")
    if event.terminal:
        print(f"job finished with status: {event.status}")
        break
```

Limits worth knowing:

- `InMemoryBackend` raises `NotImplementedError`, because it has no pub/sub.
- `include_children=True` raises `KeyError` for a root in neither tier,
  `ValueError` for a sub-job (its children publish to the root's tree channel),
  and `ProgressTreeTooLargeError` past 4096 jobs.
- Real-time delivery needs the `redis` extra. Without it, the fallback polls.
- On either transport, a database failure lasting the transport's failure budget
  ends the stream with `StreamUnavailable`, chaining the last error as
  `__cause__`.

See [Progress and Streaming](progress.md) for the HTTP SSE endpoint.

## `get()` and `get_row()`

```python no-exec - fragment, names bound by an earlier fence
async def get(
    self,
    job_id: JobId,
    *,
    result_adapter: TypeAdapter[R] | None = None,
) -> JobHandle[R] | None: ...


async def get_row(self, job_id: JobId) -> JobRow | None: ...
```

`get()` looks a job up by id. Both `get()` and `get_row()` read the hot `jobs`
table first and fall back to `jobs_archive`, so a row the prune sweep moved to
the archive still comes back: an archive hit is stamped `JobRow.archived=True`,
and `JobHandle.archived` reads the same flag. `None` means the row is in
neither retained tier, which covers an id that never existed and a row the
archive expired under `TASKQ_ARCHIVE_RETENTION_PERIOD` (`archive_retention_period`).
`result_adapter` is optional because an id carries no actor identity; when
omitted it defaults to `TypeAdapter(type(None))`, which suits status-only
lookups.

```python no-exec - fragment, names bound by an earlier fence
# When you know the actor:
handle = await client.get(job_id, result_adapter=process_order.result_adapter)

# When you only need the row:
from pydantic import TypeAdapter

handle = await client.get(job_id, result_adapter=TypeAdapter(type(None)))
```

`get_row()` returns the raw `JobRow` with no handle and no adapter. It is one
backend call with the same hot-then-archive lookup, and `None` when the row is
in neither retained tier. This is the direct call for code that never needs the
typed-result machinery. `JobRow.queue` is the placement label and
`JobRow.queue_override` is the durable routing target, `None` when the job is
unpinned.

```python no-exec - fragment, names bound by an earlier fence
row = await client.get_row(job_id)
if row is not None:
    print(row.status, row.attempt, row.error_class)
```

When you do want a handle, `get()` plus `handle.row` avoids another backend
call, because `get()` already fetched the row.

```python no-exec - fragment, names bound by an earlier fence
handle = await client.get(job_id)
if handle is not None:
    row = handle.row  # the row get() just fetched, no second read
```

The archive-aware job read is already satisfied by `get()` and `get_row()` via
`JobRow.archived`; no separate row lookup helper is needed. Batch-level presence
is separate: `get_batch()` returns the current `batches` row or `None`, while
`lookup_batch()` returns the three-way `BatchLookup` result (`BatchFound`,
`BatchMembersRetained`, or `BatchNotRetained`) from one bounded snapshot. See the
[Batches guide](jobs/batches.md#lookup_batch).

## `cancel()`

```python no-exec - fragment, names bound by an earlier fence
async def cancel(
    self,
    job_id: JobId,
    reason: str | None = None,
) -> CancelResult: ...
```

`cancel()` reads the row through the same hot-then-archive lookup and raises
`KeyError` when the row is in neither retained tier. It writes the cancel
request, then re-reads to capture the new status. An archived terminal row
returns `CancelResult` with `cancellation_initiated=False`. `previous_status`
reflects the first read, not an atomic read at write time.

**Workflow rows are refused.** A graph node (a `step_key` under a `flow_id`) or a
run's `__flow__` root raises `WorkflowCancellationRequiredError` naming the run,
and nothing is written. Cancel the run with `cancel_workflow_run(flow_id=...)`,
`taskq flows cancel <flow_id>`, or `POST /api/runs/<flow_id>/cancel`. Independent
`wf_after_terminal_effect` leaf jobs, and ordinary jobs whose free-form metadata
happens to carry a `flow_id`, cancel as usual.

`CancelResult` is a frozen model: `job_id`, `previous_status`, `new_status`, and
`cancellation_initiated`. The last is `True` when the write applied a transition:
a pending or scheduled row moved to `cancelled`, or a running row had
`cancel_phase` set to `1`. It is `False` when nothing was written because the row
was already terminal or already cancelling.

```python no-exec - fragment, names bound by an earlier fence
result = await client.cancel(handle.job_id, reason="user_requested")
if result.cancellation_initiated:
    print(f"cancel applied to {result.job_id}, status now {result.new_status}")
else:
    print(f"no new cancel request, status now {result.new_status}")
```

## `cancel_where()`

`cancel_where()` targets every eligible job matching a filter with set-based SQL,
drained in bounded committed batches:

```python no-exec - fragment, names bound by an earlier fence
async def cancel_where(
    self,
    filter: JobFilter,
    reason: str | None = None,
    *,
    allow_empty_filter: bool = False,
) -> BulkCancelResult: ...
```

Pending and scheduled jobs go straight to terminal `cancelled`. Running jobs get
`cancel_phase=1`, and the worker's heartbeat sets the in-process cancel event at
its next tick.

- **Workflow rows are skipped entirely.** They never appear in the result.
- **An empty filter is refused** with `EmptyFilterError` unless
  `allow_empty_filter=True`, which prevents accidental full-table cancels.
- **Filter fields used:** `queue`, `status`, `actor`, `identity_key`, `batch_id`,
  `tags`, `created_before`, and `unfinished`. `limit`, `cursor`, and `order_by` are ignored,
  because a bulk cancel is not paginated.
- **Snapshot boundary.** The drain re-runs its driving statement per batch under
  a fresh snapshot, so a job enqueued mid-drain can be picked up by a later
  batch. Jobs enqueued after the final batch's snapshot escape the call. Stop
  producers first, or issue a follow-up call.
- **Partial progress is durable.** A mid-operation failure leaves already
  committed batches cancelled, and a re-run continues where it stopped. Already
  cancelled rows are skipped.
- **Convergence is bounded, not absolute.** The drain re-scans the match set
  for a bounded number of rounds (currently at most three) so a job re-pended
  mid-drain behind the scan cursor, by a snooze denial, a shutdown interrupt,
  or a reclaim, is still caught. Under sustained concurrent re-pends a residual
  can outlive the call: it returns normally, but a matching job may remain.
  When no eligible matching job may remain, re-run `cancel_where()` until it
  reports zero affected jobs. Each re-run skips jobs earlier calls already
  cancelled or requested, so repeated calls converge once concurrent churn
  subsides. Zero affected does not prove the original filter is empty:
  terminal jobs, already-requested running jobs, and workflow-owned rows are
  outside the write set.

```python no-exec - fragment, names bound by an earlier fence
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

`BulkCancelResult` carries `cancelled_directly`, `cancel_requested`,
`cancelled_ids`, `cancel_requested_ids`, `cap_reached`, and the `total_affected`
property. `cap_reached` reports a `max_affected` cap, which only
`Backend.cancel_where` accepts (see
[Cancelling a cohort](ops.md#cancelling-a-cohort)); the client path is
uncapped, so it is always `False` here.

For very large match sets the drain makes progress batch by batch, so no single
transaction holds locks on more than `event_writer_batch_size` rows. Cancel
notifications to running jobs' workers are sent once, after the drain, in one
batched statement.

## `list()`

```python no-exec - fragment, names bound by an earlier fence
async def list(self, filter: JobFilter) -> JobPage: ...
```

`JobFilter` is a frozen dataclass with every field optional.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `queue` | `str \| None` | `None` | Filter by queue name |
| `status` | `JobStatus \| Sequence[JobStatus] \| None` | `None` | One status or a sequence. An empty sequence matches nothing, and unknown values raise `ValueError`. Mutually exclusive with `unfinished`. |
| `unfinished` | `bool \| None` | `None` | `True` selects pending, scheduled, and running; `False` selects terminal rows. Mutually exclusive with `status`. The old name `active` is accepted as a deprecated alias. |
| `actor` | `str \| None` | `None` | Filter by actor name |
| `identity_key` | `IdentityKey \| None` | `None` | Filter by identity key |
| `batch_id` | `UUID \| None` | `None` | Filter by batch ID |
| `tags` | `tuple[str, ...] \| None` | `None` | Array overlap, so a job matches when it has any of the given tags |
| `order_by` | `JobSortField \| None` | `None` | Sort order. `None` resolves to `SCHEDULED_AT_ASC`. |
| `limit` | `int` | `100` | Rows in one page. `list()` rejects a limit above `10_000`; page larger result sets with `cursor`. |
| `cursor` | `str \| None` | `None` | Opaque keyset token from `JobPage.next_cursor` |

```python no-exec - fragment, names bound by an earlier fence
from taskq import JobFilter

# Everything still in flight: pending, scheduled, and running.
page = await client.list(JobFilter(queue="payments", unfinished=True, limit=50))

# A specific set of statuses.
page = await client.list(JobFilter(status=["pending", "running"], limit=50))
```

### `JobSortField`

| Member | Order | Use |
| --- | --- | --- |
| `SCHEDULED_AT_ASC` | Earliest `scheduled_at` first | The default; queue-depth inspection |
| `CREATED_AT_DESC` | Latest `created_at` first | Most recently enqueued |
| `FINISHED_AT_DESC` | Latest `finished_at` first | Latest completed run; nulls sort last |

!!! note "Cursors are per ordering"
    A cursor encodes the sort columns of the ordering that produced it, so
    cursors are not interchangeable between orderings. Feed a page's cursor back
    with the same `order_by` you listed with. Each ordering tie-breaks on `id` in
    the same direction as its primary column, and `id` is UUIDv7, so it reorders
    nothing in practice.

### Latest run by identity

```python no-exec - fragment, names bound by an earlier fence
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

### `JobPage`

| Field | Type | Description |
| --- | --- | --- |
| `jobs` | `list[JobRow]` | The matched rows |
| `next_cursor` | `str \| None` | Token for the next page. It is `None` exactly when no more rows exist, because the client looks one row past `limit`. At the `10_000` ceiling there is no room to look past, so a full page there may lead to one empty page. |

```python no-exec - fragment, names bound by an earlier fence
page = await client.list(JobFilter(queue="payments", status="pending", limit=50))
for job in page.jobs:
    print(job.id, job.actor, job.status)

if page.next_cursor:
    page2 = await client.list(JobFilter(queue="payments", limit=50, cursor=page.next_cursor))
```

## Operational reads

Three reads answer "what is happening right now" for a dashboard or a health
check: the live queue backlog, the registered worker fleet, and open dead-letter
episodes. Each is one bounded, consistent snapshot, so use them instead of paging
`list()` and aggregating in the caller.

```python no-exec - fragment, names bound by an earlier fence
async def queue_summary(self, *, limit: int = 200, timeout: float = 5.0) -> QueueSummary: ...


async def list_workers(
    self, *, liveness_seconds: int | None = None, limit: int = 200, timeout: float = 5.0
) -> WorkerFleetSummary: ...


async def dead_letter_summary(
    self, *, sample_cap: int = 1000, timeout: float = 5.0
) -> DeadLetterSummary: ...
```

All three work on `JobsClient` and are forwarded by an open `TaskQ`. The result
types are importable from `taskq`.

- **Bounded.** Every count is served by the live-status partial indexes, so cost
  follows the live backlog and the registered fleet, not the archived history.
  `limit` and `sample_cap` bound the rows each read fetches, plus one look-ahead
  row so `truncated` can tell "exactly at the cap" from "more than the cap".
- **One instant.** `queue_summary` and `list_workers` run inside a single
  `REPEATABLE READ READ ONLY` transaction, so totals, the returned page, and the
  liveness classification describe one server-clock instant.
  `dead_letter_summary` answers depth and age in one statement.
- **Validation.** A non-positive `limit`, `liveness_seconds`, or `sample_cap`, or
  a non-finite or non-positive `timeout`, raises `ValueError` before a connection
  is acquired. An age field is `None` when nothing is old enough to report, never
  a fabricated `0.0`.

`QueueSummary` carries `captured_at`, `pending_jobs`, `scheduled_jobs`,
`running_jobs`, `oldest_due_age_seconds` (the promotion sweep's lag, `None` when
nothing is due), `expired_lease_jobs`, `queues` (at most `limit`
`QueueDepthSummary` rows, paused queues first), and `truncated`. Each
`QueueDepthSummary` carries the queue name, live `pending`, `scheduled`, and
`running` counts, and its stored `paused` and `max_concurrent`. Every live
status is attributed to its effective routing queue (durable override, then
actor assignment for an unpinned re-pended row, then placement label), so one
queue row's three counts describe the same routing population.

`WorkerFleetSummary` carries `captured_at`, `workers`, `active_count`,
`stale_count`, `has_live_leader`, `liveness_window_seconds`, and `truncated`.
Each `WorkerInfo` carries `worker_id`, `hostname`, `pid`, `queues`, `started_at`,
`last_seen_at`, `last_seen_age_seconds`, `is_alive`, `is_leader`, `running_jobs`,
and the operator-assigned `worker_label`. `has_live_leader` is stricter than
`is_leader`: it means a leader holds the maintenance lease and is inside it.
When `liveness_seconds` is omitted, both clients resolve it from
`TASKQ_ADMIN_WORKER_LIVENESS_SECONDS` (default 30), and a bare `JobsClient` falls
back to 30.

`InMemoryBackend` has no worker registry, and a fabricated empty fleet would read
as "no workers registered" for a healthy deployment, so `list_workers()` raises
`NotImplementedError` there.

`DeadLetterSummary` carries `installed`, `open_count`, `truncated`, `sample_cap`,
and `oldest_open_age_seconds`. Only open episodes count, and the depth saturates
at `sample_cap`, so read `truncated` as "at least this many". `installed=False`
is returned only for a schema positively identified as pre-dead-letter support;
an unmigrated or unrelated schema raises `SchemaNotMigratedError` instead, so a
broken schema never looks like an empty queue.

```python no-exec - fragment, names bound by an earlier fence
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

## Dead letters

Every transition of a job into terminal `failed` or `crashed` opens a dead-letter
episode. A workflow run's `__flow__` root is excluded, because its failure is the
run's own. An episode is a reference to the source job, not a copy of its payload
or traceback. The [Dead letters](dead-letters.md) guide is the canonical
reference for capture, reason precedence, `vanilla` versus `workflow_node`
ownership, triage, redrive clone semantics and source exclusion, discard, and
pruning.

Work episodes through these methods, the [`taskq dlq`](cli.md#dead-letters)
commands, or the admin UI; all three call the same backend operations.

```python no-exec - fragment, names bound by an earlier fence
async def list_dead_letters(
    self, filters: DeadLetterFilter | None = None, *, limit: int = 50, cursor: str | None = None
) -> DeadLetterPage: ...


async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None: ...


async def dead_letter_summary(
    self, *, sample_cap: int = 1000, timeout: float = 5.0
) -> DeadLetterSummary: ...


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

`DeadLetterFilter` is a frozen dataclass with `actor`, `queue`, `error_class`,
`dlq_reason`, `owner_kind`, and `source_job_id`. The same predicate set drives a
paginated read and an unpaginated bulk write, just as `JobFilter` does for
`list()` and `cancel_where()`. `dead_letter_summary(sample_cap=..., timeout=...)`
returns a bounded `DeadLetterSummary` with open depth, an `installed` flag, a
`truncated` flag when open depth exceeds the sample cap, and the oldest open
age, without paging the queue.

`DeadLetterEntry` carries the episode's scalars and its closure fields, and no
payload or traceback. Read the source row with `get_row(entry.source_job_id)`,
which falls back to `jobs_archive`.

**Redriving** queues a fresh clone of the source job and leaves the source
terminal. While the episode is `redriven`, `retry_job(source_job_id)` returns
`False` and leaves the source terminal; the clone is the re-run. `request_id` is
the idempotency token for a single redrive: replaying it returns
`already_redriven` with the recorded clone. `redrive_dead_letters` examines up to
`limit` entries in committed batches of `batch_size`. Refused entries stay open
and are selectable again, so resolve or exclude them before re-running to reach
older entries. `dry_run=True` previews with `would_redrive` and writes nothing.
See [Dead letters: redrive](dead-letters.md#redrive) for the clone fields and the
full redrive workflow.

**A refusal is a value.** `RedriveOutcome.status` is one of `redriven`,
`already_redriven`, `would_redrive`, `not_found`, `not_open`,
`source_unavailable`, `skipped_workflow_owned`, `skipped_batch_member`,
`skipped_deadline_required`, or `skipped_singleton_active`. `ok` is true only for
`redriven` and `already_redriven`. Workflow-owned entries carry `flow_id` and
`step_key` so the caller can use the verb that owns the retry:
`taskq flows retry <flow_id> <step_key>`. `source_unavailable` means the source
is gone from both tiers, or its current attempt and finish time no longer match
the recorded episode, so it cannot be cloned safely and can only be discarded.
See [Dead letters: single redrive](dead-letters.md#single-redrive) for each
status's meaning and remedy.

**Discarding** closes the targeted episodes with your `reason` as `close_reason`
and `actor_by` as `closed_by`. It never touches the source row and never runs
anything. For an applied call, `DiscardBatchResult.dead_letter_ids` lists the
episodes a write actually closed; for a dry run, it lists the episodes that
would be closed. An id that was already closed appears in neither form. See
[Dead letters: discard](dead-letters.md#discard).

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta

from taskq import DeadLetterFilter

page = await client.list_dead_letters(DeadLetterFilter(dlq_reason="retries_exhausted"), limit=20)
first = page.entries[0]

outcome = await client.redrive_dead_letter(
    first.dead_letter_id, max_attempts=5, time_budget=timedelta(hours=2)
)
if not outcome.ok:
    print(outcome.status)  # for example skipped_workflow_owned or source_unavailable

closed = await client.discard_dead_letters(
    [first.dead_letter_id], reason="provider contract retired", actor_by="ops@example.com"
)
print(closed.discarded)
```

The vocabulary is importable from `taskq`: `DeadLetterEntry`, `DeadLetterFilter`,
`DeadLetterOwnerKind`, `DeadLetterPage`, `DeadLetterReason`,
`DeadLetterSourceStatus`, `DeadLetterState`, `DeadLetterSummary`,
`DiscardBatchResult`, `RedriveBatchResult`, `RedriveOutcome`, and `RedriveStatus`.

## `backpressure()`

```python no-exec - fragment, names bound by an earlier binding
async def backpressure(
    self,
    queues: Sequence[str],
    *,
    parent_id: UUID | None = None,
) -> BackpressureSnapshot: ...
```

A read-only, typed read of the submit path's pressure. It is a reader method
rather than an `enqueue` argument, because `enqueue` returns `JobHandle[R]` and no
flag may change its result type. One call answers, per queue, "is this queue at
or past its admission boundary?"

```python no-exec - fragment, names bound by an earlier fence
snapshot = await client.backpressure(["payments"])
entry = snapshot.queues["payments"]
if entry.state == "over":
    shed_or_delay()
elif entry.state == "unknown":
    log.warning(entry.reason)  # what could not be seen, never a fabricated verdict
```

Each `QueueBackpressure` entry reports three things:

| Field | Meaning |
| --- | --- |
| `depth` | Jobs holding a pending slot in this queue (`pending` plus `scheduled`), grouped by effective routing queue so a durable override or a re-pended assignment-routed row counts under the queue that will dispatch it. This is the queue-local ops view, reported and not verdict-bearing. |
| `binding_actor`, `admission_load`, `effective_max_pending` | The verdict's basis. The cap is per actor and governs that actor's `pending + scheduled` count across every queue. The binding actor is the queue's routing actor with the least headroom, `admission_load` is its count, and `effective_max_pending` is its stored cap from the client's capacity cache. |
| `children_depth` | The fan-out parent's pending children outside this queue, grouped by effective routing queue like `depth`. Reported, not verdict-bearing: every pending child already counts toward its own actor's cap. |

`backpressure()` reads stored actor assignments and routes every reported
count through the effective routing queue, so a retargeted override counts
under its new target and a queue never reports occupancy for work its
workers will never serve. It does not credit a queue with actors assigned
elsewhere.

`state` is `"over"` when any routing actor's all-queue count is at or over its
stored cap, so the next enqueue for that actor will probably be refused with
`MaxPendingExceededError`. It is `"ok"` only when every routing actor resolves and
none is over.

The verdict is actor-scoped rather than queue-scoped because the cap is. An
actor's traffic split across queues accumulates in one count the queue-local
depth cannot see: 9 pending on its assigned queue plus 9 through a `queue=`
override reads "9 < 10, ok" while the next enqueue is refused at 18.

Inside a worker the parent context is already installed, so a body needs no
arguments and can shed with `Snooze` instead of holding the slot:

```python no-exec - fragment, names bound by an earlier fence
from datetime import timedelta

from taskq import Snooze


@actor()
async def dispatch_orders(payload, ctx) -> None:
    snapshot = await ctx.jobs.backpressure(["order_items"])
    entry = snapshot.queues["order_items"]
    if entry.state == "over":
        # Shed by rescheduling: a Snooze returns the slot to the worker.
        raise Snooze(timedelta(seconds=1))
    for order in payload.orders:
        await ctx.jobs.enqueue(enrich_item, order)
```

**Fail open.** Anything the verdict needs but cannot see forces
`state="unknown"` with `reason` naming it: a sick database, no capacity snapshot,
a queue no stored assignment routes, or a routing actor whose cap exists only in
the decorator literal, which another process cannot read. Set a stored override
with `taskq actor-config set --max-pending` to make the read exact. When some
routing actors resolve and others do not, a resolved actor that is over still
reads `over`, but `ok` is withheld. The read never raises on backend trouble; a
missing schema surfaces as `SchemaNotMigratedError`, because a setup defect is
not degraded data.

**As-of.** The snapshot carries `as_of` and `cap_age_seconds`, so a caller
surfacing the number can show its real age instead of implying freshness. The
depth half was exact at `as_of` and is advisory from then on.

**Advisory, not a reservation.** The read is a check and the enqueue is a later
act, so the race between them is by design: the signal predicts admission rather
than reserving it. Enforcement stays with `enqueue()` and its typed refusals.

## `SubJobEnqueuer`

`SubJobEnqueuer` is `ctx.jobs` inside an actor body. Application code never
constructs one. For the actor-side view, see
[Actors: Sub-jobs](actors.md#sub-jobs).

!!! warning "Transactional sub-enqueue: session state, not concurrency, is the constraint"
    Sub-enqueues join the actor's transaction only when a LOOP-scope
    `asyncpg.Connection` is registered in DI. At `max_concurrency > 1` the worker
    opens a per-slot transaction pool, and each job transacts on its own
    connection, which the actor receives by injection, so the transactional path
    is correct at any concurrency; the startup event
    `transactional_consume_per_slot` announces the mode. Slot connections are
    fresh direct-DSN connections that inherit the registered connection's live
    `search_path` and `role` as startup settings, so unqualified table references
    and RLS-driving roles resolve identically, and a `with_connection_init` or
    `make_dedicated_conn_factory(setup=...)` registration also replays its
    per-connection setup, type codecs included. A raw `register_value` value or a
    factory without an init hook cannot hand sealed codecs across; the worker logs
    `slot_pool_registered_setup_not_inherited` at warning level when that boundary
    is crossed.

    The per-slot pool costs `max_concurrency + 1` direct connections, so
    `TASKQ_MAX_CONCURRENCY=1` is the minimal budget. Without a LOOP-scope
    `Connection`, including when only a `Pool` is registered, `ctx.jobs` commits
    each child immediately through the worker pool and logs
    `sub_enqueue_autonomous_fallback`. Set
    `TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES=true` to acknowledge intentional
    autonomous commits, replace the startup warning with one
    `sub_enqueue_autonomous_enabled` INFO event, and suppress the recurring
    `sub_enqueue_autonomous_fallback` warnings. This setting controls warnings
    only: commit atomicity, transactional consume, a registered LOOP-scope
    `Connection`, and the `loop_scope_conn_dsn_mismatch` warning remain
    unchanged.

### `enqueue()`

```python no-exec - fragment, names bound by an earlier fence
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

It accepts the same options as `JobsClient.enqueue()` except:

- No `queue` or `durable` override; sub-jobs stay unpinned (`queue_override =
  NULL`), use the actor's declared queue for first placement, and follow its
  stored assignment after a re-pend.
- No explicit `trace_id` or `span_id`; they come from the active OTel span.
- `connection` selects a specific connection instead of the LOOP-scope one.
  Overlapping writes on one in-flight connection raise
  `ConcurrentConnectionError`.

`enqueue()` here is the only caller-facing enqueue surface that takes a per-call
`unique_for`, and the same rule applies: without `identity_key` it is a no-op
that logs a warn-once event.

**Tag inheritance.** Sub-jobs inherit the parent's tags by default.

The resulting job tags are the union of three groups, in this order: the
actor's default tags, the inherited parent tags, then the per-call tags. Each
tag keeps its first occurrence.

| `inherit_tags` | `tags` | Resulting job tags |
| --- | --- | --- |
| `True` | `None` | The actor's default tags plus the parent's tags |
| `True` | `["new-tag"]` | Actor tags, then parent tags, then the explicit tags, merged and deduplicated |
| `False` | `None` | The actor's default tags only |
| `False` | `["new-tag"]` | The actor's default tags plus the explicit tags |

`None` and `[]` are the union's identity element: an empty list adds nothing
rather than suppressing the actor's or the parent's tags. `inherit_tags=False`
is the one way to drop the parent group, and it never drops the actor's own
tags. The actor group is the `@actor(tags=...)` declaration under
`TASKQ_ACTOR_DEFAULTS=literal`, and the stored `actor_config.actor_tags` under
`stored` (see [Actor defaults](#actor-defaults-priority-and-tags)).

Inherited tags make sub-jobs visible to `cancel_where` filters matching those
tags, so a shared utility sub-job enqueued by a tenant-tagged parent is swept up
in that tenant's cancel. `ctx.jobs.enqueue_batch()` does not inherit parent tags;
batch items carry the actor's default tags plus their own `EnqueueItem.tags`.

**Per-call `max_pending=`** is resolved against the effective limit rather than
replacing it: against a stored cap the tighter of the two wins, and with nothing
stored the per-call value wins outright over the decorator literal.

#### Setting the parent context: `parent_tags`

Inside a built-in worker the parent context, meaning the tags and the job id, is
installed at worker entry, so an actor body needs no arguments. A consumer
writing its own dispatch loop or test harness installs the same context with
`parent_tags`, a public re-export from `taskq.client` and from `taskq`. An actor
body can also nest it to re-scope tags for a subset of children.

```python no-exec - fragment, names bound by an earlier fence
from taskq.client import parent_tags


@actor()
async def dispatch_tagged_orders(payload, ctx) -> None:
    with parent_tags(("tenant:acme", "priority:high"), job_id=ctx.job_id):
        for order in payload.orders:
            # The child inherits both tags and gets parent_id stamped.
            await ctx.jobs.enqueue(enrich_item, order)
```

The block sets the parent's tags for inheritance and, when `job_id=` is passed,
the parent's job id for the fan-out ledger. It accepts a `JobId` or a plain
`UUID`, such as `ctx.job_id`. Omitting `job_id` leaves the ambient parent id in
place, so a nested `with parent_tags(("extra",)):` block can re-scope tags
without disturbing parentage. Both tags and any installed parent id reset on exit
within the current task, whether that exit is normal, exceptional, or a
cancellation.

Tag inheritance applies to sub-job enqueuing, not to a plain
`JobsClient.enqueue()`. The `job_id=` half does apply to `JobsClient`: its single
and batch enqueues stamp the ambient parent id for the fan-out ledger while
leaving explicitly supplied tags unchanged.

### `enqueue_batch()`

```python no-exec - fragment, names bound by an earlier fence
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

The same signature and return type as `JobsClient.enqueue_batch()`, one call site
down, so an actor's fan-out and a client's are one operation. Read the result
through the typed accessors rather than indexing:

```python no-exec - fragment, names bound by an earlier fence
batch = await ctx.jobs.enqueue_batch(items)

batch_id: UUID = batch.batch_id  # stamped into every item's metadata.batch_id
first: JobHandle[EmailResult] = batch.item_handles[0]  # enqueue order
result = await first.wait()
if batch.finalizer_handle is not None:
    await batch.finalizer_handle.wait()
```

`SubJobEnqueuer.enqueue_batch()` takes no queue parameter and has no durable
opt-out. Passing an `EnqueueItem` with `queue` set, as a member or as the
finalizer, raises `ValueError` before any backend write or transactional buffer
mutation, because sub-job fan-out stays unpinned.

With `failure_policy` or `finalizer` set, the batch row, its members, and the
finalizer are one atomic unit through `enqueue_batch_atomic` on every connection
mode. A cap refusal surfaces as plain `MaxPendingExceededError` with nothing
written, and an existing batch row for the id, active or terminal, raises
`BatchIdExistsError`. On a backend that simulates transactions, such as
`InMemoryBackend`, the managed batch is deferred with the rest of the buffer and
surfaces through `SubEnqueueError` when `flush_buffer()` replays it after the
parent commits.

Without those extras, an existing **active** batch row keeps accepting appends
and an existing **terminal** row raises `BatchIdExistsError`. A partial failure
raises `PartialBatchError` with `succeeded_count`, `failed_items` as
`(index, exception)` pairs, and `total`. Every successful item is already
committed, including items after a failure, so retry only the failed indices or
give items `idempotency_key`s. On a LOOP-scope connection the inserted items ride
the parent's transaction: catching the error and returning normally commits them,
and letting it propagate rolls everything back.

See [Batches](jobs/batches.md) for failure policies, finalizers, and
`wait_for_batch()`.

## Error handling

All exceptions live in `taskq.exceptions`.

```python
from taskq.exceptions import (
    BatchMaxPendingExceededError,
    JobFailed,
    MaxPendingExceededError,
    MaxPendingLockTimeoutError,
    PayloadValidationError,
    QueueRetiringError,
    ResultUnavailable,
    SingletonCollisionError,
)
```

| Exception | Raised when |
| --- | --- |
| `MaxPendingExceededError` | `enqueue()` ran with `pending + scheduled` at or over `max_pending`. Fields: `actor`, `current_count`, `max_pending`. |
| `MaxPendingLockTimeoutError` | `enqueue()` on a capped actor could not take the per-actor lock within its budget, default 5 s, so the cap check never ran. Causes: many producers racing one actor, or one long caller transaction holding the lock. Fields: `actor`, `timeout_ms`. |
| `UniqueForLockTimeoutError` | `enqueue()` with `unique_for` and `identity_key` could not take the per-identity lock within its budget, default 5 s. Nothing was inserted. Fields: `actor`, `identity_key`, `timeout_ms`. |
| `BatchMaxPendingExceededError` | A bulk enqueue partitioned admission per actor and refused some. The within-cap items were inserted first. Fields: `refusals`, `refused_indices`, `admitted_count`, `admitted_rows` (the stored rows the admitted items resolved to, in admitted order; empty on the COPY fast path and the chunked streaming remap, which return no per-item rows). |
| `SingletonCollisionError` | `enqueue()` ran for a singleton actor that already has an active job. Fields: `actor`, `blocking_job_id`, `retry_after`. |
| `PayloadValidationError` | Pydantic validation failed at enqueue or dispatch. Non-retryable. Fields: `actor`, `payload_schema_ver`, `validation_errors`, `item_index`. |
| `QueueRetiringError` | An explicit `queue=` or an effective routing target names a queue whose `retiring_at` is set. Fields: `queue` when the target is attributable. |
| `JobFailed` | `wait()` or `poll_result()` observed a non-success terminal status. Field: `row`. |
| `ResultUnavailable` | `wait()` or `poll_result()` saw `succeeded` but no usable result is stored. Fields: `row`, `reason`. |

`MaxPendingExceededError`, `SingletonCollisionError`, and
`BatchMaxPendingExceededError` all subclass `BackpressureError`, so
`except BackpressureError` catches enqueue-time pressure generically. One hazard:
the batch variant raises **after** the within-cap items are stored, so a handler
that retries the whole batch duplicates them. Consult `admitted_count` and
`refused_indices` first.

Every library error subclasses `TaskQError`, which makes `except TaskQError` the
correct fallback in handlers that must not let one escape. Two classes
deliberately do not: `UnencodableValue` subclasses `TypeError`, and
`RateLimitDependencyUnavailable`, with its subclass `RateLimitStoreCorrupt`,
subclasses `RuntimeError`. Catch those explicitly if they matter to you.

```python no-exec - fragment, names bound by an earlier fence
from taskq.exceptions import JobFailed, ResultUnavailable

try:
    result = await handle.wait(timeout=30.0)
except JobFailed as exc:
    print(f"job {exc.row.id} failed: {exc.row.error_class}: {exc.row.error_message}")
except ResultUnavailable as exc:
    print(f"job {exc.row.id} succeeded but the result is gone")
except TimeoutError:
    print("job did not finish within 30 seconds")
```

The full taxonomy, with every class, its fields, and its remedy, is in the
[Exceptions API reference](../api-reference/exceptions.md).

## A full enqueue-and-wait example

```python
import asyncio

import asyncpg
from pydantic import BaseModel

from taskq import TaskQ, actor
from taskq.exceptions import JobFailed, MaxPendingExceededError
from taskq.migrate import apply_pending_locked
from taskq.settings import TaskQSettings


class TranscribePayload(BaseModel):
    media_url: str
    language: str = "en"


class TranscribeResult(BaseModel):
    transcript: str
    confidence: float


@actor(queue="media", max_pending=500)
async def transcribe_audio(payload: TranscribePayload) -> TranscribeResult:
    return TranscribeResult(transcript="Hello world", confidence=0.98)


async def main() -> None:
    settings = TaskQSettings.load()

    # First run on a fresh database: apply the schema migrations.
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
            print("timed out waiting for the transcript")


asyncio.run(main())
```

!!! note "The worker must consume the actor's queue"
    This actor declares `queue="media"`. A worker started without `--queues
    media` consumes only `default`, so the job is parked with nothing to claim it
    and `wait()` times out. Start it with
    `taskq worker --actors myapp.actors:registry --queues media`.

## Idempotent enqueue

Use `idempotency_key` when a caller may retry the enqueue itself, for example
after a network error.

```python no-exec - fragment, names bound by an earlier fence
async def send_order_confirmation(client: JobsClient, order_id: str) -> str:
    """Enqueue a confirmation email, safe to call more than once per order."""
    handle = await client.enqueue(
        send_confirmation_email,
        ConfirmationPayload(order_id=order_id),
        # Namespace the key so it cannot collide with another actor's.
        idempotency_key=f"send_confirmation_email:{order_id}",
    )
    if handle.was_existing:
        print(f"order {order_id}: already enqueued, returning the existing job")
    return str(handle.job_id)
```

- The key is unique within its `idempotency_scope`. Always namespace it as
  `"actor_name:entity_id"`.
- A duplicate key returns a handle with `was_existing=True` pointing at the
  original job.
- `idempotency_key` does not bypass `max_pending`: the cap check runs first, so a
  duplicate key on an actor at its cap raises `MaxPendingExceededError` instead of
  returning the handle.

## Actor defaults: priority and tags

Every producer enqueue path resolves an actor's priority and tags from two places:

- the **declaration**, `@actor(priority=..., tags=...)`, carried on the
  `ActorRef`;
- the **stored row**, `actor_config.default_priority` and
  `actor_config.actor_tags`, written by worker startup from the declaration so
  producers do not have to restate it.

`TASKQ_ACTOR_DEFAULTS` selects which source wins for those producer paths. It
defaults to `literal`, so nothing changes until you opt in:

| Mode | Priority | Tags |
| --- | --- | --- |
| `literal` (default) | per-call `priority`, else the declaration's | actor default tags, then inherited parent tags (single `SubJobEnqueuer.enqueue()` only), then per-call tags |
| `stored` | per-call `priority`, else a non-NULL stored `default_priority`, else the declaration's | a non-NULL stored `actor_tags` (else the declaration's), then inherited parent tags (single `SubJobEnqueuer.enqueue()` only), then per-call tags |

For priority, an explicit per-call value always wins, including `0`. Under
`stored`, a non-NULL stored value comes next, then the declaration; under
`literal`, the declaration follows the per-call value directly. A stored SQL
`NULL` means *unsynced* and falls back to the declaration, while an
authoritative `0` or `()` is distinct from `NULL` and does win under `stored`.

Within one producer enqueue, tag groups are unioned rather than replaced by
later groups. The selected actor default group leads, then inherited parent
tags on single `SubJobEnqueuer.enqueue()` calls, then the per-call tags, with
each tag keeping its first occurrence. `SubJobEnqueuer.enqueue_batch()` does
not inherit parent tags; batch items carry only the selected actor default
tags plus their own `EnqueueItem.tags`. `None` and `[]` are the union's
identity element, so an empty list adds nothing and never strips another group;
`inherit_tags=False` is the way to suppress the parent group on
`SubJobEnqueuer.enqueue()`.

The rule covers every submit surface: `enqueue()`, `enqueue_batch()` (members
and the finalizer), `enqueue_batch_streaming()` (both the plain chunked arm and
the managed atomic arm, finalizer included), `enqueue_batch_fast()`,
`ctx.jobs.enqueue()`, and `ctx.jobs.enqueue_batch()`. A sized batch resolves the
snapshot only after every item is validated, so invalid input refuses before
any backend read. A managed stream pre-warms the snapshot once at entry and
validates lazily as it drains, so a later invalid item rolls the whole unit back
with nothing committed; a plain stream validates each chunk before that chunk's
resolution and write.

Set the mode once for the process:

```python no-exec - fragment, names bound by an earlier fence
# via the environment (or .env): TASKQ_ACTOR_DEFAULTS=stored
async with TaskQ(dsn=..., settings={"actor_defaults": "stored"}) as client:
    ...
```

Under `stored` the values are read through the same TTL-bounded `actor_config`
snapshot that serves `max_pending` (5 seconds by default), so a worker-synced
change reaches producers within that window and no enqueue costs an extra query. A
transient read failure keeps the last good snapshot, while a failure before any
successful read falls back to the declaration; both log
`actor-capacity-cache-refresh-failed` with the configured mode. A custom backend
that does not implement `get_actor_snapshots` fails fast with `TypeError` at
first use rather than silently ignoring stored defaults. The columns arrive in
schema `01.00.58`, so upgrade the worker fleet (which syncs them) before
flipping producers to `stored`.

Server-side fires — the cron tick, its DST `allof` twins, and Admin run-now — do
not consult this switch: they always stamp a non-NULL stored value and fall back
to the declaration the process projected. See [Cron: singleton and max_pending
interaction](cron.md#singleton-and-max_pending-interaction).

## Tags

Tags are user-defined labels in `jobs.tags text[]`. They have no routing,
priority, or lifecycle effect; they exist for grouping, filtering, and
categorisation.

```python no-exec - fragment, names bound by an earlier fence
handle = await client.enqueue(
    send_email,
    EmailPayload(to="user@example.com"),
    tags=["notification", "priority-high", "tenant-acme"],
)
```

Tags must match `\A\w(?:[\w\-:]*\w)?\Z`:

- 1 to 255 characters;
- starts and ends with a word character (`[a-zA-Z0-9_]`);
- interior hyphens and colons allowed, so `tenant:acme` and `env:us-east:1` work;
- no leading or trailing hyphen or colon;
- duplicates are dropped, keeping first-occurrence order;
- an empty or invalid tag raises `ValueError` at enqueue time.

The stored `jobs.tags` of an enqueued job are the union of the actor's default
tags and the per-call tags (plus inherited parent tags for a sub-job), as
[Actor defaults](#actor-defaults-priority-and-tags) describes.

Filter with array overlap, which matches jobs carrying **any** of the given tags:

```python no-exec - fragment, names bound by an earlier fence
page = await client.list(
    JobFilter(
        actor="send_email",
        status="failed",
        tags=["priority-high", "tenant-acme"],
        limit=50,
    )
)
```

The SQL is `WHERE tags && $n::text[]`, backed by a GIN index. The admin UI filters
on the same field with `?tags=comma,separated,values`.

## Next steps

- [Batches](jobs/batches.md): `enqueue_batch`, failure policies, finalizers, `wait_for_batch`, `get_batch`, `lookup_batch`.
- [Actors](actors.md): the `@actor` decorator, retries, concurrency limits, DI.
- [Cancellation](cancellation.md): the cancel protocol end to end.
- [Progress and Streaming](progress.md): progress events and the SSE endpoint.
- [Concurrency and Fairness](concurrency-and-fairness.md): choosing a concurrency, queue, rate-limit, or workflow bound.
- [Dead Letters](dead-letters.md): capture, reason precedence, triage, redrive, discard, and pruning.
- [Rate Limiting](rate-limiting.md): queues, buckets, and reservations.
- [Workers](workers.md): queue modes, pools, heartbeats, shutdown.
