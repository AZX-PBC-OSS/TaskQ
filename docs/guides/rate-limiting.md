# Rate Limiting

TaskQ has three rate-limiting primitives, backed by Redis, Postgres, or an in-memory
store, that compose through a registry and attach to actors by name. Use them to
bound how often an actor calls an external service, and reservations to bound how many
jobs hold a shared resource at once.

| Primitive | Controls | Typical use |
|---|---|---|
| `TokenBucket` | Throughput with burst tolerance | API calls where a short burst is fine |
| `SlidingWindow` | Throughput over a rolling window | Per-minute or per-hour limits (`"log"` is a hard `<= limit` ceiling; deployed GCRA admits up to `limit + 1` at a window boundary) |
| `ConcurrencyReservation` | Slot-based concurrency | Limiting how many jobs run at once |

This page covers the primitives, registry, and configuration in detail. For the
decision across worker processes, queues, actors, reservations, rate limits, and
workflow bounds, see [Concurrency and fairness](concurrency-and-fairness.md).

## Prerequisites

- Redis backends need the `taskq-py[redis]` extra (`uv sync --extra redis`).
- Postgres backends need `taskq migrate up`, which creates `rate_limit_buckets` and
  `rate_limit_window_entries`.
- Primitives referenced by name must be registered before the worker starts.
  Instances declared on an actor are registered by the worker at bootstrap. See
  [Wiring to Actors](#wiring-to-actors).

---

## `TokenBucket`

Starts full, drains on each `acquire()`, and refills continuously at
`refill_per_second`. `refill_per_second=0` creates a fixed quota that never refills.

### Constructor

```python no-exec - excerpt of a larger listing (does not stand alone)
from taskq.ratelimit import TokenBucket
from datetime import timedelta


class TokenBucket:
    def __init__(
        self,
        name: str,
        capacity: float,
        refill_per_second: float,
        backend: Literal["redis", "postgres", "memory"] = "redis",
        ttl: timedelta | None = None,
    ) -> None: ...
```

| Parameter | Description |
|---|---|
| `name` | Unique bucket name, used in the Redis key and the Postgres `bucket_name` column. |
| `capacity` | Maximum tokens; a finite number `> 0`. |
| `refill_per_second` | Refill rate; a finite number `>= 0`. Use `0` for a fixed quota. |
| `backend` | Default `"redis"`. `"memory"` is per-process only and not shared across workers; never use it in a multi-worker deployment. |
| `ttl` | Redis key TTL as whole seconds `>= 1`. Default: `ceil(capacity / refill * 2) + 60` seconds, or 86 400 s when `refill=0`. |

Construction raises `ValueError` for a non-finite or non-positive `capacity`, a
negative or non-finite refill rate, or a bad `ttl`. `bool`, non-numeric, `nan`, and
`inf` values are rejected rather than coerced. The keyword-only `keyed: bool = False`
parameter is internal.

### `acquire(count=1.0, *, redis_client, pg_pool, clock, settings) -> RateLimitDecision`

Attempts to withdraw `count` tokens. All four keyword arguments default to `None`.

`clock` drives the memory backend only; Redis and Postgres run on the store's own
clock (Redis `TIME` inside the Lua scripts, Postgres `clock_timestamp()`).

- `backend="memory"`: only `clock` is required.
- `backend="redis"`: `redis_client` and `settings` are required. `pg_pool` is used
  only when `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED=true` and Redis is unreachable.
- `backend="postgres"`: `pg_pool` and `settings` are required.

On denial, `decision.retry_after` holds how long to wait (`None` when
`refill_per_second=0`: the quota is exhausted with no automatic recovery).

### `refund(decision, *, count, redis_client, pg_pool, clock, settings) -> None`

Returns tokens on the rollback path only; do not call it after an actor succeeds.
Refunds work for every backend and style: GCRA restores the acquire's `tat` from
`decision.previous_state`, log-style deletes the entry named by `decision.request_id`.
Refunds dispatch on `decision.backend`, the store that actually paid, so an acquire
that fell through to Postgres during a Redis outage is refunded there.

### Example

```python
import asyncio
from datetime import timedelta, UTC, datetime
from taskq import FakeClock
from taskq.ratelimit import TokenBucket

bucket = TokenBucket(
    name="stripe_api",
    capacity=100,
    refill_per_second=10,
    backend="memory",  # use "redis" in production
)

clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))


async def main() -> None:
    result = await bucket.acquire(clock=clock)
    if result.allowed:
        print(f"allowed, {result.remaining} tokens left")
    else:
        print(f"denied, retry in {result.retry_after}")


asyncio.run(main())
```

---

## `SlidingWindow`

A sliding-window limiter with two algorithms, chosen with `style`.

### Constructor

```python no-exec - excerpt of a larger listing (does not stand alone)
from taskq.ratelimit import SlidingWindow
from datetime import timedelta


class SlidingWindow:
    def __init__(
        self,
        name: str,
        limit: int,
        window: timedelta,
        backend: Literal["redis", "postgres", "memory"] = "redis",
        style: Literal["log", "gcra"] = "log",
        ttl: timedelta | None = None,
    ) -> None: ...
```

| Parameter | Description |
|---|---|
| `name` | Unique bucket name. |
| `limit` | Maximum requests per `window`; an integer `>= 1`. `style="log"` enforces it as a hard ceiling; deployed GCRA admits up to `limit + 1` at a boundary. |
| `window` | Rolling window; at least 1 millisecond (the backends' storage resolution). |
| `backend` | Default `"redis"`. `"memory"` is per-process only. |
| `style` | `"log"` tracks request timestamps; `"gcra"` stores one theoretical-arrival-time cell. |
| `ttl` | Redis key TTL, at least as long as `window` (a shorter TTL would evict admissions still inside the window). Default: `2 * window + 60 s` for log, `window + 60 s` for GCRA. |

Construction raises `ValueError` for a bad `limit`, a window shorter than 1 ms, or an
unknown `style`.

### `SlidingWindowStyle`: `"log"` vs `"gcra"`

**`"log"`** stores a timestamped entry per accepted request in a Redis sorted set (or
the Postgres `rate_limit_window_entries` table). Each acquire evicts entries older
than the boundary and checks the remaining count. It is exact, but memory scales with
volume. Log decisions carry a `request_id`, which enables `refund()`.

**`"gcra"`** stores one value, the theoretical arrival time, with no per-request log.
It is more memory-efficient for high throughput. `refund()` restores the pre-acquire
TAT from `decision.previous_state`; `request_id` is `None`.

!!! note "Window boundary counts differ by style and backend"
    `style="log"` enforces a hard ceiling: it records a new request only when fewer
    than `limit` entries are live. After a rolling deploy lowers `limit`, entries
    recorded under the old limit can remain live above the new ceiling; acquires deny
    normally until enough age out rather than treating the stored count as
    corruption. Similarly, shortening `window` or `ttl` on a live Redis GCRA bucket
    can produce a denial wait longer than the new TTL; TaskQ keeps that denial on
    Redis and clamps its advisory `retry_after` hint.

    Deployed Redis and Postgres GCRA intentionally admit up to `limit + 1` requests
    at a zero-spread boundary: the burst bound is `int((window + arrival spread) /
    emission_interval) + 1`. Do not assert an exact `limit` ceiling against
    GCRA-backed buckets in tests or alerts; calibrate to that bound instead.

    `backend="memory"` is a stricter test twin: its GCRA also caps the in-window
    count at `limit`, so a memory-backed run can deny one request earlier.

!!! note "Postgres log-style acquire: bounded lock wait, fail-closed denial"
    The log-style Postgres acquire serialises its per-bucket delete, count, and
    insert behind a transaction-scoped advisory lock with a bounded wait: 5 s by
    default, tunable with `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS` (`0` or less waits
    indefinitely). An uncontended racer pays one `pg_try_advisory_xact_lock`
    statement; a contended one queues server-side, with the wait bounded by a
    `lock_timeout` set inside a savepoint, plus a client-side backstop for a network
    black hole.

    A racer that exhausts the budget is denied, never admitted: it receives
    `RateLimitDecision(allowed=False)` with `retry_after` set to one more budget. The
    dispatch layer treats it like a window denial (the job snoozes and is
    re-promoted), so a stuck bucket becomes backpressure instead of stalling
    dispatch. Repeated `ratelimit-lock-timeout` warnings mean the bucket is contended
    or sick, not merely busy. Refunding a lock-timeout denial is a no-op.

!!! note "Postgres admission: bounded pool checkout"
    Every Postgres admission checkout - the token bucket, GCRA, log-style, and the
    Redis-to-Postgres fallback - waits at most `TASKQ_DISPATCHER_COMMAND_TIMEOUT`
    (5 s by default) for a pooled connection. A saturated pool therefore surfaces
    as the same dependency failure a store outage does: the job snoozes without
    consuming its retry budget instead of parking a worker's consumer slot. The
    keyed-bucket metadata publish uses the same bound but stays best-effort, so a
    pool hiccup never fails a healthy Redis or memory keyed limit.

### `acquire(*, redis_client, pg_pool, clock, settings) -> RateLimitDecision`

Same contract as `TokenBucket.acquire`: `clock` is required only for
`backend="memory"` (and raises `RuntimeError` there if omitted), Redis needs
`redis_client` and `settings`, Postgres needs `pg_pool` and `settings`.

### Log-style example

```python
from datetime import timedelta, UTC, datetime
from taskq import FakeClock
from taskq.ratelimit import SlidingWindow

sw_log = SlidingWindow(
    name="vendor_x_per_min",
    limit=60,
    window=timedelta(minutes=1),
    backend="memory",
    style="log",
)

clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))

result = await sw_log.acquire(clock=clock)
print(result.allowed, result.remaining)
```

### GCRA example

```python no-exec - fragment, names bound by an earlier fence
sw_gcra = SlidingWindow(
    name="vendor_y_per_min",
    limit=60,
    window=timedelta(minutes=1),
    backend="memory",
    style="gcra",
)

result = await sw_gcra.acquire(clock=clock)
print(result.allowed, result.remaining)
```

---

## `ConcurrencyReservation`

Bounds how many jobs hold a resource at once with pre-allocated slot rows in
`taskq.reservation_slots`. Slots are acquired with `FOR UPDATE SKIP LOCKED` and held
for a configurable `lease`; the worker heartbeat extends slot leases automatically.

### Constructor

```python no-exec - excerpt of a larger listing (does not stand alone)
from taskq.ratelimit import ConcurrencyReservation
from datetime import timedelta


class ConcurrencyReservation:
    def __init__(
        self,
        name: str,
        slots: int,
        lease: timedelta | float,
        lock_lease: timedelta | None = None,
        *,
        clock: Clock | None = None,
        schema: str = "taskq",
    ) -> None: ...
```

| Parameter | Description |
|---|---|
| `name` | Unique name matching `[A-Za-z_][A-Za-z0-9_]*`. |
| `slots` | Concurrent slots; an integer `>= 1`. |
| `lease` | How long a slot is held. Accepts `timedelta` or finite seconds, and must stay `> 0`. |
| `lock_lease` | When given and `lease < lock_lease`, a warning is logged. |
| `clock` | Pass a `Clock` (or `FakeClock`) to use the in-memory backend in tests. |
| `schema` | Postgres schema, default `"taskq"`. Must match `TASKQ_SCHEMA_NAME` when you use a non-default schema; pass `settings.schema_name`. |

Construction raises `ValueError` for a bad `slots` or `lease`, and
`asyncpg.UndefinedTableError` when `reservation_slots` does not exist (run
`taskq migrate up`). The keyword-only `keyed: bool = False` parameter is internal.

### `acquire(job_id, worker_id, pool=None, *, timeout=None) -> SlotLease`

Returns the `slot_index` as a `SlotLease`, an `int` subclass that also carries the
fence token `release()` needs to tell this lease from an earlier, expired one on the
same slot. Raises `ReservationUnavailable` when every slot is held. `timeout` bounds
the pool checkout and is forwarded to `asyncpg.Pool.acquire`; the default `None` waits
unboundedly under pool starvation. With `pool=None` it uses the in-memory backend,
which requires `clock=` at construction.

### `release(slot_index, worker_id, pool=None) -> None`

No-op when `worker_id` does not match the held worker. The release is fenced when you
pass back the `SlotLease` from `acquire()`: a stale lease whose fence no longer
matches is a no-op, so a zombie attempt cannot free the slot its live successor holds.
A plain `int` releases unfenced.

### `sync_slots(reservations, pool, *, schema="taskq", timeout=None) -> SyncResult`

Module-level. Synchronises slot rows to the current `slots` configuration: inserts
missing rows, deletes excess free rows, and skips rows held by active jobs. Returns
`SyncResult(inserted, deleted, skipped_held)`. Call it after changing slot counts on a
running deployment. `timeout` bounds the whole pass and raises `TimeoutError` when it
fires; a reservation whose statement already committed stays synced, so the pass is
safe to re-run. A slot won mid-shrink survives and appears in `skipped_held`.

```python no-exec - fragment, names bound by an earlier fence
from taskq.ratelimit import sync_slots

result = await sync_slots([gpu_reservation], pool=pg_pool)
print(result.inserted, result.deleted, result.skipped_held)
```

!!! warning "A never-synced reservation denies exactly like a saturated one"
    Acquiring a slot reads the `reservation_slots` rows. If no rows were ever
    materialised for the name (a registry you built and `.register()`ed for non-job
    use never writes them; only a worker bootstrap or an explicit
    `sync_slots`/`ensure_slots` call does), every acquire is denied, and the denial is
    indistinguishable from real saturation: same `ReservationUnavailable`, same
    `retry_after_seconds=5.0`, same `reservation-unavailable` log line.

    The distinguishing signal is the row count:

    ```sql
    SELECT count(*) FROM "{schema}".reservation_slots
    WHERE bucket_name = 'gpu_slots';
    ```

    `0` means never materialised: no acquire can succeed. Call `sync_slots`, or
    declare the reservation on an actor so bootstrap syncs it. `N` rows means the
    reservation is live and the denial is ordinary contention: wait, or raise `slots`
    and sync again. The programmatic twin is
    `await reservation.slot_rows_exist(pool)`. The `/admin/reservations` page renders
    a configured-but-never-synced reservation as all-free, so the row count is the
    source of truth.

### Example

```python
from datetime import timedelta, UTC, datetime
from taskq import FakeClock, new_uuid
from taskq.ratelimit import ConcurrencyReservation

clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))

gpu_res = ConcurrencyReservation(
    name="gpu_slots",
    slots=4,
    lease=timedelta(seconds=60),
    clock=clock,  # omit in production; pass pg_pool to acquire() instead
)

job_id = new_uuid()
worker_id = new_uuid()

slot_index = await gpu_res.acquire(job_id, worker_id)
try:
    # ... run job ...
    pass
finally:
    await gpu_res.release(slot_index, worker_id)
```

### `verify_reservation_slots(reservations, pool, *, schema="taskq", timeout=None) -> None`

Module-level. Proves that a bucket's stored `reservation_slots` rows can serve its
declared cap, and raises `ReservationSlotShapeError` naming every violating bucket
when they cannot. It is the read-only companion of `sync_slots`.

A bucket passes when every declared index `0..N-1` exists and is not `draining`, no
row has a negative `slot_index`, and no row at an index `>= N` exists that is not
`draining`. Occupancy does not matter: a fully held bucket is healthy capacity, and so
is an active rolling shrink whose excess rows are marked `draining`. What it does not
tolerate is a bucket whose rows no longer match what a healthy reconcile produces: a
missing index, a negative one, a desired index still `draining`, or a non-draining
excess row left by a cap change nobody reconciled. Call `sync_slots` first; an
`ensure` pass materialises missing rows but never drains a shrink's excess.

All buckets are verified in one set-based statement: one checkout and one round trip,
however many reservations you pass. An empty `reservations` does no database work,
duplicate entries are checked once, and two different `slots` for one bucket name
raise `ValueError` before the database is touched. `timeout` bounds the whole pass.

The error is a plain `TaskQError`, deliberately not a `WorkerBootError`, so the helper
is usable outside boot. Its `.violations` carries one
`ReservationSlotShapeViolation(bucket_name, desired_slots, usable_slots,
conflicting_slots)` per broken bucket.

Set `TASKQ_SCHEMA_NAME` to a scratch schema before running this example: it writes
`gpu_slots` and deliberately adds an invalid row.

```python
import asyncio

import asyncpg
import taskq.migrate
from taskq import ReservationSlotShapeError, new_uuid, verify_reservation_slots
from taskq.ratelimit import ConcurrencyReservation, sync_slots
from taskq.settings import TaskQSettings


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    pool = await asyncpg.create_pool(dsn)
    try:
        four = ConcurrencyReservation(name="gpu_slots", slots=4, lease=600.0, schema=schema)
        await sync_slots([four], pool, schema=schema)

        # A live shrink: all four slots are busy when the cap drops to two, so
        # the excess rows stay behind, marked draining, for their holders.
        for _ in range(4):
            await four.acquire(new_uuid(), new_uuid(), pool)
        shrunk = ConcurrencyReservation(name="gpu_slots", slots=2, lease=600.0, schema=schema)
        result = await sync_slots([shrunk], pool, schema=schema)
        # The shrink left the two slots their holders still occupy in place.
        assert result.skipped_held == [("gpu_slots", 2), ("gpu_slots", 3)], result.skipped_held

        # Held desired rows and the shrink's draining excess rows are healthy.
        await verify_reservation_slots([shrunk], pool, schema=schema)

        # A row no acquire can ever use is the refusal.
        await pool.execute(
            f'INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index) VALUES ($1, -1)',
            "gpu_slots",
        )
        try:
            await verify_reservation_slots([shrunk], pool, schema=schema)
        except ReservationSlotShapeError as exc:
            print([v.bucket_name for v in exc.violations])
        else:
            raise AssertionError("a negative slot index must be refused")
    finally:
        await pool.close()


asyncio.run(main())
```

!!! note "At worker boot"
    Under `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error` the worker reconciles its own
    declared reservations (vanilla actors and workflow nodes) and then runs this
    check, refusing the boot with `RateLimitSynchronizationError` on failure.
    Operator-mutable queue-cap buckets are excluded. See
    [workers.md](workers.md#rate-limit-and-reservation-slot-synchronization).

---

## Queue-level concurrency cap

`actor_config.max_concurrent` is a best-effort per-actor damper rather than a hard cap:
dispatch reads its `running` count once per round before taking row locks, so
concurrent dispatchers can over-admit by up to `(num_producers - 1) * max_concurrent`
(see [deployment.md](deployment.md#scaling-notes)). There was also no
way to cap "at most N jobs from queue X, fleet-wide" regardless of which actors publish
to it.

The queue-level cap fills both gaps. It is leased-slot based, so a successful acquire
is a single atomic read-and-write statement (a denial adds only a read-only hint
query), with no read-then-decide window, and it is a hard cap.

### Mechanism

Set `max_concurrent` on the queue's row in `"{schema}".queues`:

```bash
taskq queues set-max-concurrent external-api --max-concurrent 20
```

Or in SQL. Note the upsert: nothing in TaskQ inserts a `queues` row, so a plain
`UPDATE ... WHERE name = ...` matches zero rows on a fresh deployment.

```sql
INSERT INTO "taskq".queues (name, max_concurrent) VALUES ('external-api', 20)
ON CONFLICT (name) DO UPDATE SET max_concurrent = EXCLUDED.max_concurrent, updated_at = clock_timestamp();
```

The column is nullable, and `NULL` means uncapped. This differs from
`actor_config.max_concurrent` at one point: the actor setting accepts `0` as a drain
mode, while a queue cap of `0` is rejected (minimum `1`, maximum `10,000`). For a
queue, uncapped is `NULL`, and a hard stop belongs at the actor level.

The value lives in Postgres rather than a per-worker setting on purpose: a
settings-based cap would drift across a rolling deploy, and two workers disagreeing
about a queue's cap would make `RateLimitRegistry.register()`'s idempotency check
raise `ValueError`. A cap stored above `10,000` by an older release keeps enforcing;
the ceiling bounds new writes only.

### At worker startup

For every queue in `settings.queues` with a non-null `max_concurrent`, the worker
registers a `ConcurrencyReservation` named by the internal
`queue_concurrency_reservation_name(queue)` helper (which returns
`f"taskq:global:queue:{queue}"`) and pre-allocates its slots, reusing the same leased
slot machinery as any other reservation. It is the same pass the live refresh runs, so
boot and a live change cannot diverge.

If the slot sync fails, startup crashes rather than continuing: the cap is registered
before its rows are synced, dispatch has no retry path, and a warn-and-continue would
leave every dispatch on that queue denied until a manual restart. The supervisor
retries the worker, and the sync is idempotent.

### Live updates (no worker restart)

A cap change reaches running workers through the `queue_control_channel`
notification every `queues` write broadcasts. Each worker's queue-cap refresh loop
re-reads the stored caps for its own `settings.queues`: a new or resized cap replaces
the registry's reservation and reconciles the bucket, and a cleared cap retires the
reservation and drains the bucket. The wake rides the existing NOTIFY connection, so
live refresh costs no extra connection; a bounded fallback poll
(`TASKQ_QUEUE_CAP_REFRESH_INTERVAL`, default 30 s) covers a missed notification, and
the reconnect backfill re-reads immediately.

Admission never depends on a worker having heard the latest change. The
`reservation_slots` rows are the authority: a shrink marks surplus rows `draining`,
every acquire and headroom check skips a marked row, and a marked row is deleted when
its holder releases. A worker still running the pre-change cap cannot serve the retired
surplus; a cleared cap it has not dropped yet can only under-admit. A newly created
cap is the propagation boundary: until a worker's first refresh learns it, that worker
has no reservation to acquire.

The maintenance leader's `leader.queue_caps` loop is the backstop for edits that move
no slot row: a direct `UPDATE queues SET max_concurrent = ...` notifies the fleet but
reconciles nothing, and a queue no worker consumes has nobody to notice. The leader
reconciles every stored queue in bounded rotation batches; see
[maintenance-sweeps.md](maintenance-sweeps.md#what-runs).

### At dispatch time

If a job's claim-time routing queue has a registered cap, the worker prepends that
reservation to the job's acquire list before running the actor, transparent to actor
code. A durable `queue_override` wins first; otherwise a producer-placed row routes
by its `jobs.queue` label and an unpinned re-pended row whose actor moved routes by
the actor's current assignment. The historical label stays on the row, in job
logs and context, and in terminal analytics without governing admission.

The claim's reservation-headroom check also reads queue-cap occupancy for the same
routing queue: an actor whose running jobs hold a queue's cap slots is admitted nothing
on that queue while the bucket is full, while its claims on other queues flow
untouched.

#### Workflow rows honor the same cap

A workflow row claims through the same fleet dispatch and executes through the
workflow intercept, which acquires the same queue-cap reservation from the same
registry through the same denial-retry helper. A rate-limited queue's flow therefore
fires at the limit's cadence, never a burst. A denial snoozes the row back to the
pending pool budget-free (the worker is not parked, the consumer loop moves on), bumps
the same `taskq.ratelimit.denials` counter, and the slot releases when the attempt is
over, so a held node is not occupancy: the queue's capacity returns while the run
waits. A held-slot refusal uses the same fixed local retry window and short growing
ladder capped by the denial's lease hint; a run's own reservation seat has no lease to
price, so its waiter climbs the same ladder uncapped.

#### Workflow steps declare their own buckets

A queue cap bounds concurrency ("5 concurrent"); a step's own bucket bounds cadence
("50/min"), and the two are different instruments. The workflow authoring surface
takes the vanilla `rate_limits=` face: on a `step`, on a `route` branch, and on a
`map_source` for its children.

The buckets bind at the fleet's dispatch claim: the worker's consumer acquires the
row's buckets through the same registry and denial path as the vanilla pre-flight. The
in-process driver (`FlowRunner.drive(..., execute=True)`) claims and executes nodes
directly and runs no rate-limit acquire, so a run driven in-process finishes at full
speed with `rate_limit_blocked_count=0` on every row. To see buckets honored, drive the
orchestration-only face (`drive(flow_id, execute=False)`) and let a real worker execute
the rows. The fence below runs as-is under the docs-example harness and proves the
wiring, the stamp, and the boot registration, not the throttle:

```python
import asyncio
from typing import Literal

import asyncpg
from pydantic import BaseModel

import taskq.migrate
from taskq.ratelimit import TokenBucket
from taskq.settings import TaskQSettings
from taskq.workflows import (
    FlowRunner,
    Promise,
    RouteArm,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    route,
    step,
)


class Ingest(BaseModel):
    doc_id: str = "d1"


class Image(BaseModel):
    # The DISTINCT required faces are what the union consumer's
    # discriminator demands: field-identical members decode by
    # first-match luck downstream: carry the discriminator even when
    # this page never decodes the union.
    kind: Literal["image"]
    v: int


class Audio(BaseModel):
    kind: Literal["audio"]
    v: int


class Report(BaseModel):
    ref: str


# The buckets: python-llm at 50/min, gpu-ocr at 2 concurrent-equivalents
# of cadence (2 tokens, refilled at 1/s), the audio branch its own.
llm_bucket = TokenBucket("fleet-llm", capacity=50, refill_per_second=50 / 60)
ocr_bucket = TokenBucket("fleet-ocr", capacity=2, refill_per_second=1.0)
audio_bucket = TokenBucket("fleet-audio", capacity=10, refill_per_second=1.0)


async def split(ctx: StepContext, params: Ingest) -> list[Image | Audio]:
    return [Image(kind="image", v=1), Audio(kind="audio", v=2)]


async def ocr_arm(ctx: StepContext, item: Image) -> Report:
    return Report(ref="ocr")


async def audio_arm(ctx: StepContext, item: Audio) -> Report:
    return Report(ref="audio")


app = WorkflowApp()


@app.workflow("step_rate_limit_demo")
def demo() -> Promise[list[Report]]:
    source = step(split, Ingest(), key="split", rate_limits=[llm_bucket])
    return build(
        route(
            source,
            {
                Image: RouteArm(body=ocr_arm, rate_limits=[ocr_bucket]),
                Audio: RouteArm(body=audio_arm, rate_limits=[audio_bucket]),
            },
        )
    )


async def main() -> None:
    settings = TaskQSettings.load()
    dsn = str(settings.resolved_pg_dsn_direct)
    schema = str(settings.schema_name)
    # phase=None applies every migration phase, matching `taskq migrate up`.
    await taskq.migrate.apply_pending_locked(dsn, schema=schema, phase=None)
    runner = FlowRunner(app.get("step_rate_limit_demo"), await asyncpg.create_pool(dsn), schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id, until="terminal")
    print("done")


asyncio.run(main())
```

How the buckets reach the rows:

- **The fork stamps the rows.** A map or route fork writes the bucket names onto each
  child row's metadata; a static step's row carries its own the same way.
- **The claim path honors them.** The workflow intercept's gate acquires the row's
  buckets in one call with the queue cap: same registry, same helper, same denial
  path.
- **The boot registers the instances.** The worker collects every workflow-declared
  bucket into the same `RateLimitRegistry` the vanilla actors fill. A same-name,
  different-config conflict refuses the boot.
- **An unregistered name warns** (`workflow-rate-limit-name-unregistered`), which is
  usually a typo and never a refusal. At claim time a row naming an unknown bucket
  parks budget-free and loud, never admitted unprotected.
- **A keyed ref resolves per child.** Declare it on a map or route fan-out or on the
  entry step; the fork runs each child's `key_fn` against that child's own payload and
  stamps the concrete name (`f"{base_name}:{key}"`). At claim the name resolves back
  through the collected declarations, and the per-key bucket materializes on first
  acquire, so each tenant's children queue on their own bucket. A key that cannot
  resolve fails the fork loudly. The RESERVATION face is cohort-scoped: a fan-out
  source's children ride the source row's resolved names, and a route branch's keyed
  reservation is refused. The runnable demonstration is `examples/tenant_fairness_demo/`.

**The denial receipt lives on the job row and in telemetry.** Both the vanilla
pre-flight path and the workflow flow-dispatch path increment
`rate_limit_blocked_count`. A vanilla row names the bucket in `metadata.awaiting`;
a workflow row names it in `metadata.released_bucket` beside
`metadata.released_reason="flow-rate-limit-denied"`. The throttled cadence is also
visible through the rows' `started_at` timestamps and the
`taskq.ratelimit.denials` counter; workflow denials emit
`dispatch-flow-rate-limit-denied`.

---

## Per-partition concurrency budget

A queue cap bounds the queue; a per-partition budget bounds one tenant of a
`round_robin` queue: at most N jobs for one `fairness_key` at once, fleet-wide. It
answers "one customer's burst must not consume the whole queue".

The budget lives in the same `queues` row, in `max_concurrent_per_key`:

```bash
taskq queues set-max-concurrent-per-key multi --max-concurrent-per-key 4
taskq queues set-max-concurrent-per-key multi --clear
```

It is nullable and only meaningful on a `round_robin` queue. Clearing it before
switching back to `strict_fifo` is your step: setting `strict_fifo` on a queue that
still carries a budget fails closed with the fix in the message, because a
per-partition budget cannot bind where claims are arrival-ordered. Setting a budget on
a queue with no row fails for the same reason; clearing one on an absent queue is an
idempotent no-op.

### Partition identity and `NULL` fairness keys

A partition is `(queue, COALESCE(fairness_key, '__null__'))`, the dispatch query's own
coalescing. A row enqueued with no key and a row enqueued with the literal key
`'__null__'` land in the same partition, so a producer cannot escape the budget by
omitting the key. Each partition's slot bucket is named
`taskq:global:partition:<queue>:<sha256-hex of the key>`; the raw key never appears in
a bucket name, metric label, or log line, and operator surfaces show the queue plus a
truncated digest.

### Lifecycle

Partitions are created lazily on a job's first admission and reconciled against the
stored budget as the worker read it:

- **grow:** the next admission adds the new slots.
- **shrink:** the next admission marks surplus slots `draining`; holders finish and the
  marked rows are deleted on release. Holders above the new budget keep running.
- **clear:** the next queue-config refresh removes the policy so subsequent claims
  hold no partition slot, with no synchronous per-tenant drain rewrite. Existing rows
  go idle once holders release and are reclaimed by per-worker idle eviction and the
  leader's idle-keyed sweep after the one-hour threshold. Restoring a budget
  re-materializes the bucket on the next admission.
- **deleted `queues` row:** follows the same immediate relaxation as clear.

Two writes race here: an operator changing the budget and a worker reconciling from its
last read. The bucket's reconcile is fenced by the `queues` row, so a sync measured
against a stale budget is refused rather than written; the worker re-reads and
re-applies. `taskq.queue.partition_capacity_reconciliations` counts each outcome
(`created`, `grown`, `shrunk`, `unchanged`, `rejected`, `retired`).

### Claim-time damper and admission authority

Two mechanisms cooperate, and only the second is an authority:

- **The damper** keeps a saturated partition's rows from being claimed at all. The
  claim query reads each candidate cohort's live held slots, so an unkeyed or idle
  partition has its full budget and its first claim lands immediately, while a
  partition at its budget contributes no candidates that round. Neighbouring
  partitions keep flowing. An expired lease, or a row above a shrunken budget, is not
  occupancy.
- **The admission authority** is the post-claim acquire, exactly as for the queue cap:
  a slot is taken before the actor body runs, and a denial is a capacity result, not a
  failure. `taskq.queue.partition_denials{queue,reason}` separates contention
  (`concurrency`, waiting helps) from this worker's own tracked-partition guardrail
  (`key_capacity`, a new partition waits for idle eviction or a raised budget).

The damper is what keeps a saturated tenant's backlog from consuming consumer slots;
without it, every one of those rows would be claimed, denied, and rescheduled.

### The two silent footguns

- A `fairness_key` sent to a `strict_fifo` queue is stored and ignored, so tenants are
  not isolated at all. The worker logs
  `queue-fairness-key-ignored-on-strict-fifo` once per queue per window.
- Rows with no `fairness_key` on a `round_robin` queue all claim in the single
  `__null__` partition, so a per-partition budget binds them together. The worker logs
  `queue-round-robin-unkeyed-claims` once per queue per window.

Neither line carries the key, and neither costs the hot path a query.

### Inspecting the partitions holding work

```bash
taskq queues partitions multi --limit 50
```

One row per partition holding live leases right now: the digest its logs carry, every
live slot it holds, the live slots below the current budget (`in_cap`, the occupancy
the damper charges), and the queue's stored budget (`-` when none). Output is
keyset-paginated by complete partitions and prints the next cursor. The same read
backs the admin UI's queue detail page and `taskq.insights.fetch_queue_partitions`;
the leader's sampler publishes the aggregates `taskq.queue.partition_active_count`,
`taskq.queue.partition_saturated_count`, and `taskq.queue.partition_held_slots`.

`taskq.reservation.slots_used{bucket}` deliberately omits partition buckets: one
series per tenant would be unbounded.

---

## `RateLimitDecision`

Returned by every `acquire()`. Frozen dataclass.

```python no-exec - fragment, names bound by an earlier fence
@dataclass(frozen=True, slots=True)
class RateLimitDecision:
    allowed: bool
    remaining: float
    retry_after: timedelta | None
    bucket_name: str
    backend: RateLimitBackend
    request_id: str | None = None
    previous_state: dict[str, object] | None = None
    requested: float = 1.0
```

| Field | Description |
|---|---|
| `allowed` | Whether the request was granted. |
| `remaining` | Tokens or slots left after the call. For GCRA this is an estimate. |
| `retry_after` | How long to wait. `timedelta(0)` on allowed decisions; `None` when a fixed quota is exhausted with no recovery time. |
| `bucket_name` | Name of the primitive. |
| `backend` | `"redis"`, `"postgres"`, or `"memory"`. |
| `request_id` | UUID string on log-style sliding-window decisions, required for `refund()`. `None` otherwise. |
| `previous_state` | GCRA only: the TAT snapshot carried for refund. |
| `requested` | Tokens this request asked to spend (`1.0` by default; a keyed `cost_fn` sets it per job). |

`RateLimitDecision.retry_after` can be `None`, while
`ReservationUnavailable.retry_after` is always a non-`None` `timedelta`: the registry
substitutes `DEFAULT_RESERVATION_BACKOFF = timedelta(seconds=5)` before raising, so
callers of `acquire_for_actor` never get a `None` backoff.

---

## `RateLimitState` (peek)

`peek()` returns a read-only snapshot on every primitive without consuming anything:

```python no-exec - fragment, names bound by an earlier fence
from taskq.ratelimit.decision import RateLimitState


@dataclass(frozen=True, slots=True)
class RateLimitState:
    bucket_name: str
    backend: RateLimitBackend
    is_exhausted: bool  # True when no tokens/capacity remain
    tokens_remaining: float  # TB only: current tokens after refill
    remaining: float  # SW only: remaining capacity
    retry_after: timedelta | None  # If exhausted, time until next availability
    capacity: float | None  # TB only
    limit: int | None  # SW only
    window: timedelta | None  # SW only
    style: str | None  # SW only: "log" or "gcra"
    refill_per_second: float | None  # TB only
```

For Redis backends pass `redis_client=` and `settings=`; for Postgres pass `pg_pool=`
and `settings=`; the memory backend needs only `clock`.

```python no-exec - fragment, names bound by an earlier fence
# Read current bucket state without consuming tokens
state = await bucket.peek(clock=clock)
print(state.tokens_remaining, state.is_exhausted)

# Reset a bucket to full capacity (single DEL on Redis, DELETE on Postgres)
await bucket.reset()

# Registry-level access
states = await registry.peek_all(clock=clock)
state = await registry.peek("stripe_api", clock=clock)
await registry.reset("stripe_api", redis_client=..., settings=...)
```

`reset()` is idempotent: no error when the bucket does not exist. The
`/admin/rate-limits` page shows decoded peek state and offers a Reset button when
`TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET=true` (default `false`). Resets are
CSRF-protected and logged at WARNING.

---

## Backends

| Backend | Value | Storage | Notes |
|---|---|---|---|
| Redis | `"redis"` | Sorted set or hash | Fastest. Needs `taskq-py[redis]` and `TASKQ_REDIS_URL`; atomic Lua scripts prevent races. |
| Postgres | `"postgres"` | `rate_limit_buckets`, `rate_limit_window_entries` | No extra dependencies. Each acquire is one fused `INSERT ... ON CONFLICT DO UPDATE ... RETURNING` (token bucket, GCRA) or one CTE statement (log-style), with bounded lock waits (`TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS`, `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS`). Also the Redis fallback. |
| Memory | `"memory"` | Per-process, `asyncio.Lock`-guarded | No dependencies, but state is lost on restart and not shared across processes. Tests and single-process development only. |

!!! warning "One bucket name, one Postgres row kind"
    `TokenBucket` and the GCRA `SlidingWindow` share `rate_limit_buckets` on Postgres
    (and on the Redis-to-Postgres fallback), discriminated by a `kind` column. Give
    each primitive its own name: a `TokenBucket` acquiring a name a GCRA window owns,
    or the reverse, raises `RateLimitBucketKindConflictError` (a `RuntimeError`
    subclass registered as non-retryable) naming the colliding kind instead of
    touching the other row. `peek`, `refund`, and `reset` are scoped to their own
    kind too.

!!! warning "Redis backend without the `[redis]` extra"
    Creating a `TokenBucket(backend="redis")` or `SlidingWindow(backend="redis")`
    without the `redis` package raises `ImportError` at acquire time with an install
    instruction. Use `backend="postgres"`, or install the extra:

    ```bash
    pip install "taskq-py[redis]"
    ```

### Redis PG fallback

When `backend="redis"` and Redis raises `ConnectionError` or `TimeoutError`, TaskQ
retries the acquire against Postgres if `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED=true`
(the default). Set it to `false` to let Redis errors propagate. The fallback logs a
WARNING with `backend="redis"` and `fallback="postgres"` before delegating.

---

## `RateLimitRegistry`

The registry holds every registered primitive and performs AND-composition for actors.

```python no-exec - excerpt of a larger listing (does not stand alone)
class RateLimitRegistry:
    def register(self, primitive: TokenBucket | SlidingWindow | ConcurrencyReservation) -> None: ...
    def get_rate_limit(self, name: str) -> TokenBucket | SlidingWindow: ...
    def get_reservation(self, name: str) -> ConcurrencyReservation: ...
    async def peek(self, name: str, **options: Any) -> RateLimitState: ...
    async def peek_all(self, **options: Any) -> dict[str, RateLimitState]: ...
    async def reset(self, name: str, **options: Any) -> None: ...
```

`register()` is a debug-logged no-op when a primitive with the same name and identical
config (and matching `schema` for a reservation) is already registered. A differing
config raises `ValueError` naming the differing fields. A reservation with identical
config but a different `schema` rebinds the stored entry to the incoming copy (last
registration wins). `TokenBucket`/`SlidingWindow` and `ConcurrencyReservation` live in
separate namespaces, so one name can be used in both. `get_rate_limit()` and
`get_reservation()` raise `KeyError` when the name is unknown.

### Ownership: where the registry lives

- **Declare on the actor (primary).** `@actor(rate_limits=[...], reservations=[...])`
  accepts instances alongside names and keyed refs:

  ```python no-exec - excerpt of a larger listing (does not stand alone)
  from taskq import actor


  @actor(
      queue="io",
      rate_limits=[TokenBucket("graph", capacity=300, refill_per_second=5, backend="redis")],
      reservations=[ConcurrencyReservation("sharepoint", slots=4, lease=timedelta(minutes=2))],
  )
  async def sync_binding(payload: SyncPayload) -> None: ...
  ```

  At bootstrap the worker collects every instance declared across its registry and
  registers them before validation. Same name and identical config re-registered is a
  debug no-op; same name and different config is a `ValueError` at startup.

- **Own an instance (shared or non-job use).** Construct a `RateLimitRegistry()`,
  `.register()` primitives, and pass it to `worker_main(...,
  rate_limit_registry=rl)` and/or `create_router(..., rate_limit_registry=rl)`. Use
  this when a primitive is shared outside actor dispatch, such as a non-job
  `registry.acquire()` in a FastAPI handler. In a multi-process deployment, construct
  the same-configured instance in each process; the underlying state (Redis hashes,
  Postgres rows) is shared. A reservation acquired only this way has no bootstrap to
  materialise its rows: call `sync_slots`, or every acquire denies.

- **Inject through DI.** Register the owned instance as a value provider at
  `Scope.LOOP` in your `di_registry`; the worker resolves it at bootstrap. Factory or
  class providers and non-LOOP scopes raise `TypeError`, as does passing both the
  argument and a DI provider.

- **The default registry.** `from taskq.ratelimit import registry` is a module-level
  singleton and the default at every entry point. New code should prefer an owned
  registry.

**Decision rule:** declare instances on the actor by default; own a registry when the
primitive is shared outside dispatch. In tests, always use a fresh
`RateLimitRegistry()` rather than the singleton.

### `acquire()` context manager (non-job code)

```python no-exec - excerpt of a larger listing (does not stand alone)
async with registry.acquire(
    "stripe_api",
    count=1.0,
    clock=clock,
    # For redis backend, also pass: redis_client=..., settings=...
    # For postgres backend, also pass: pg_pool=..., settings=...
) as decision:
    if decision.allowed:
        # proceed
        pass
```

All four keyword arguments default to `None`; pass what the backend requires. It
cannot be used with reservation names (raises `TypeError`).

### `acquire_for_actor()` return type

`acquire_for_actor()` returns `list[AcquiredResource]`, a list of `RateLimitHandle` or
`ReservationHandle` objects. It does not return `CompositionResult`, which is defined
in `taskq.ratelimit.composition` as a reserved dataclass for future introspection and
is not returned by any public API today.

---

## Wiring to Actors

Attach rate limits and reservations by name:

```python
from taskq.actor import actor
from pydantic import BaseModel


class SendEmailPayload(BaseModel):
    to: str


@actor(
    rate_limits=["mailgun_per_minute"],
    reservations=["email_slots"],
)
async def send_email(payload: SendEmailPayload) -> None: ...
```

Or declare the instances directly, with no separate registration step:

```python no-exec - fragment, names bound by an earlier fence
@actor(
    rate_limits=[
        TokenBucket("mailgun_per_minute", capacity=100, refill_per_second=2, backend="redis")
    ],
    reservations=[ConcurrencyReservation("email_slots", slots=4, lease=timedelta(minutes=2))],
)
async def send_email(payload: SendEmailPayload) -> None: ...
```

Names, instances, and keyed refs may be mixed freely. `rate_limits` accepts names,
`TokenBucket`/`SlidingWindow` instances, and `KeyedRateLimitRef` entries;
`reservations` accepts names, `ConcurrencyReservation` instances, and
`KeyedReservationRef` entries.

```python
from datetime import timedelta
from pydantic import BaseModel
from taskq.actor import actor
from taskq.ratelimit import KeyedRateLimitRef, KeyedReservationRef


class MyPayload(BaseModel):
    tenant_id: str
    session_id: str


@actor(
    rate_limits=[
        "global-bucket",
        KeyedRateLimitRef.typed(
            MyPayload,
            base_name="api-per-tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10,
            refill_per_second=1.0,
        ),
    ],
    reservations=[
        "global-slots",
        KeyedReservationRef.typed(
            MyPayload,
            base_name="session-slots",
            key_fn=lambda p: p.session_id,
            slots=3,
            lease=timedelta(minutes=5),
        ),
    ],
)
async def my_actor(payload: MyPayload) -> None: ...
```

At dispatch time the worker calls `registry.acquire_for_actor()`:

1. Reservations are acquired first, in declaration order.
2. Rate limits are acquired next, in declaration order.
3. If any acquisition is denied, everything acquired so far is released in reverse
   order and `ReservationUnavailable` is raised. The same rollback runs when the
   composition is cancelled: `asyncio.CancelledError` is handled explicitly, so every
   handle gets a rollback attempt. The whole cleanup draws on one shared 5-second
   envelope, divided proportionally across the handles still to release, so a hung
   release consumes at most its slice. Failures are reported on
   `ratelimit-rollback-failure` and counted in `taskq.ratelimit.refund_failures`; no
   handle is skipped, and the cancellation is re-raised unchanged.
4. A rate-limited job or a `key_capacity` guardrail denial is rescheduled, not
   failed and not retried: it moves to `scheduled` at the denial's backoff
   (spread by the actor's retry jitter on the vanilla actor path) and is
   re-promoted when that time arrives.
   A reservation concurrency denial first re-probes locally with an initial
   acquire plus ten re-attempts at a 0.1 s cadence (independent of
   `max_concurrency`, woken immediately by a local bucket release) and, if still
   denied, reschedules on
   the shared short growing jittered ladder
   (`1s → 2s → 4s → 8s → 15s → 30s`, ±20%) keyed on `rate_limit_blocked_count`
   and capped by the denial's lease hint. The ladder applies uniformly to every
   unexpired held-slot refusal: a live holder's completion frees a slot promptly
   instead of stranding the job for the full lease, and a slot abandoned by a
   dead worker follows the same capped ladder until its lease expires (dead-worker
   slot reclaim and lease-expiry mechanics are unchanged). There is no `snoozed`
   status; query `scheduled` rows and read `rate_limit_blocked_count` on the job
   row.
5. After the actor completes, reservation slots are released and rate-limit tokens are
   consumed permanently. Release uses the same bounded, cancellation-safe helper as
   rollback.

If `RateLimitDecision.retry_after` is `None` (a fixed quota with
`refill_per_second=0`), the registry substitutes `DEFAULT_RESERVATION_BACKOFF =
timedelta(seconds=5)` before raising.

**Queue depth under sustained rate limiting.** Jobs accumulate as `scheduled` and do
not consume retry budget. A denial writes no `job_events` and no `job_attempts` row;
per-denial rows would grow without bound, so the aggregated `rate_limit_blocked_count`
column is the contention record. Denial is admission control with HTTP 429 semantics:
a denied job is rescheduled until capacity frees or `schedule_to_close` expires and the
ordinary deadline path fails it. A denial never terminalises a job by itself. There is
no built-in backpressure beyond `max_pending` on the actor; monitor queue depth and
`rate_limit_blocked_count`.

Primitives referenced by name must be registered before the worker starts:

```python
from taskq.ratelimit import registry, TokenBucket, SlidingWindow, ConcurrencyReservation
from datetime import timedelta

registry.register(
    TokenBucket(
        name="mailgun_per_minute",
        capacity=100,
        refill_per_second=100 / 60,
        backend="redis",
    )
)
registry.register(
    SlidingWindow(
        name="mailgun_sliding",
        limit=1000,
        window=timedelta(hours=1),
        backend="redis",
        style="log",
    )
)
registry.register(
    ConcurrencyReservation(
        name="email_slots",
        slots=5,
        lease=timedelta(seconds=120),
    )
)
```

---

## `RateLimitRef` and `ReservationRef`

`RateLimitRef` and `ReservationRef` are typed name helpers in `taskq.ratelimit.refs`:

```python
from taskq.ratelimit import RateLimitRef, ReservationRef

ref = RateLimitRef(name="stripe_api", count=2.0)
res_ref = ReservationRef(name="gpu_slots")
```

They are Pydantic models for callers that resolve primitives manually and need
structured metadata. `@actor` does not accept a `RateLimitRef`, and its `count` field
has no effect at dispatch: the dispatch path charges exactly `1.0` token per rate-limit
name (a `KeyedRateLimitRef` may charge a per-job `cost_fn` instead).

`RateLimitRef.count` must be `> 0`, while a keyed `cost_fn` and a direct
`TokenBucket.acquire(count=0)` accept `0` as a legitimate no-op spend: a static
zero-token declaration imposes no limit and usually hides a mistake, while a per-job
zero means "this one costs nothing".

---

## `KeyedReservationRef`: dynamic per-key concurrency caps

A static `reservations=["name"]` entry caps concurrency globally. Some workloads need
a cap scoped to a value from the job's payload, such as concurrent calls per customer
session, so one noisy session cannot starve the rest even while the global cap has
room. `KeyedReservationRef` derives a concrete reservation name per job from the
validated payload, layered on top of a static reservation:

```python
from datetime import timedelta
from pydantic import BaseModel
from taskq.actor import actor
from taskq.ratelimit import registry, ConcurrencyReservation, KeyedReservationRef


class GeocodeRequest(BaseModel):
    session_id: str
    address: str


registry.register(
    ConcurrencyReservation(
        name="geocode-global",
        slots=20,
        lease=timedelta(minutes=2),
    )
)


@actor(
    reservations=[
        "geocode-global",
        KeyedReservationRef.typed(
            GeocodeRequest,
            base_name="geocode-session",
            key_fn=lambda p: p.session_id,
            slots=3,
            lease=timedelta(minutes=5),
        ),
    ],
)
async def geocode_address(payload: GeocodeRequest) -> None:
    # At most 20 concurrent geocode calls across all sessions, AND at most 3
    # concurrent geocode calls for any single session_id.
    ...
```

`key_fn` receives the validated Pydantic model and must return a non-empty string.
Defaults, aliases, and validation are applied first. Use `.typed()` for compile-time
type checking of `key_fn` against the model:

```python
from datetime import timedelta
from pydantic import BaseModel, Field
from taskq.ratelimit import KeyedReservationRef


class GeocodeRequest(BaseModel):
    session_id: str = Field(alias="sessionId")  # wire name differs from attribute


KeyedReservationRef.typed(
    GeocodeRequest,
    base_name="geocode-session",
    key_fn=lambda p: p.session_id,  # p is GeocodeRequest; typed, alias applied
    slots=3,
    lease=timedelta(minutes=5),
)
```

`payload_type` (required) is the model the registry validates the payload against
before calling `key_fn`. Validation errors surface as `PayloadValidationError` (a
non-retryable payload error) rather than `KeyError` (a limiter fault). `base_name`
namespaces the derived reservations: the concrete name is `f"{base_name}:{key}"`, so
distinct refs never collide. `slots` and `lease` apply to every key from a ref; use a
separate ref when keys need different caps.

### Lazy registration and reuse

The concrete reservation for a key is registered on first use and reused after that.
Registration is idempotent for identical config, which every acquisition from one ref
produces.

!!! note "Claim-time admission never gates on keyed buckets"
    Dispatch folds live reservation occupancy into per-actor admission, but keyed
    buckets are excluded: their names are payload-derived per job, and the claim
    cannot know which pending row will need which key. Folding one in would let a
    saturated tenant block every other tenant's claims of the same actor.

    The trade: a saturated tenant's extra jobs are claimed, denied by the post-claim
    `acquire_for_actor` (which resolves the key from the validated payload), and
    rescheduled per the 429 semantics. The cap is still enforced exactly where the key
    is known.

!!! warning "Registry growth under high key cardinality"
    Concrete per-key reservations are registered lazily and, absent eviction, never
    removed. Every worker's 30-second sweep calls
    `RateLimitRegistry.evict_idle_keyed_reservations(idle_for=...)` against its own
    registry with a one-hour threshold, and eviction is process-local and not
    leader-gated. Call it directly only for a custom window:

    ```python no-exec - excerpt of a larger listing (does not stand alone)
    from datetime import timedelta
    from taskq.ratelimit import registry

    # A tighter 15-minute window, run hourly from a cron actor or external
    # scheduler; on your owned instance if you pass one to worker_main().
    evicted = registry.evict_idle_keyed_reservations(idle_for=timedelta(minutes=15))
    ```

    Eviction removes the in-memory bookkeeping (the reservation object and its
    last-used timestamp) for keys idle past `idle_for`, and records the name so the
    worker's pending-reclaim drain deletes the underlying `reservation_slots` rows on
    the next sweep; the leader's fleet sweep is the backstop. A bucket is reclaimed
    whole: the drain and sweep both refuse a bucket with any live-held row, any row
    they could not lock, or any row outside the keyed lifecycle. A key acquired again
    after eviction is re-registered, so calling it is always safe.

---

## `KeyedRateLimitRef`: dynamic per-key token buckets

A static `rate_limits=["name"]` entry caps request rate globally. To cap calls per
tenant so one noisy tenant cannot exhaust a shared budget, `KeyedRateLimitRef` derives
a concrete `TokenBucket` per job from the payload, layered on top of a static limit:

> **Concurrency caps vs rate limits.** A reservation bounds how many jobs run at once;
> a token bucket bounds how many requests per unit time. N concurrent slots with fast
> responses can still burst past a per-second budget, so the two answer different
> questions and are often needed together.

```python
from pydantic import BaseModel
from taskq.actor import actor
from taskq.ratelimit import registry, TokenBucket, KeyedRateLimitRef


class ApiRequest(BaseModel):
    tenant_id: str
    endpoint: str


registry.register(
    TokenBucket(
        name="api-global",
        capacity=100,
        refill_per_second=10,
        backend="redis",
    )
)


@actor(
    rate_limits=[
        "api-global",
        KeyedRateLimitRef.typed(
            ApiRequest,
            base_name="api-per-tenant",
            key_fn=lambda p: p.tenant_id,
            capacity=10,
            refill_per_second=1.0,
        ),
    ],
)
async def call_external_api(payload: ApiRequest) -> None:
    # At most 100 burst / 10/sec globally, AND at most 10 burst / 1/sec
    # for any single tenant_id.
    ...
```

`key_fn` receives the validated model and must return a non-empty string. Use
`.typed()` for compile-time checking:

```python
from pydantic import BaseModel, Field
from taskq.ratelimit import KeyedRateLimitRef


class ApiRequest(BaseModel):
    tenant_id: str = Field(alias="tenantId")  # wire name differs from attribute


KeyedRateLimitRef.typed(
    ApiRequest,
    base_name="api-per-tenant",
    key_fn=lambda p: p.tenant_id,  # p is ApiRequest; typed, alias applied
    capacity=10,
    refill_per_second=1.0,
)
```

`base_name` namespaces the derived buckets: the concrete name is
`f"{base_name}:{key}"`. `capacity` and `refill_per_second` apply to every key from a
ref. The optional `backend` field (default `"redis"`) controls the materialized
bucket's storage; set `backend="postgres"` or `"memory"` in deployments without Redis.

### Per-job variable cost

By default every job spends one token. When the cost varies with the payload (an LLM
call billed in tokens-per-minute, a batch sized by its input), pass a `cost_fn` that
derives the cost from the same validated model `key_fn` receives:

```python
from pydantic import BaseModel
from taskq.ratelimit import KeyedRateLimitRef


class LlmRequest(BaseModel):
    tenant_id: str
    max_tokens: int


KeyedRateLimitRef.typed(
    LlmRequest,
    base_name="tpm-per-tenant",
    key_fn=lambda p: p.tenant_id,
    cost_fn=lambda p: p.max_tokens,  # tokens this job will spend
    capacity=100_000,  # tokens-per-minute budget per tenant
    refill_per_second=100_000 / 60,
)
```

The cost is evaluated at dispatch from the payload the actor is about to receive, and
that many tokens are charged. `cost_fn` must return a finite number `>= 0`; a `bool`,
non-numeric, `nan`/`inf`, or negative value raises `RateLimitCostError`
(non-retryable) without leaking payload values. A cost above the bucket's `capacity`
can never be admitted and raises `RateLimitCostExceededError` (non-retryable, carrying
`bucket_name`, `requested`, and `capacity`) before token state changes; earlier
acquisitions in the same composition roll back.

Variable cost is an `@actor` dispatch feature. A ref with `cost_fn` declared on a
workflow (`step`, `map_source`, `RouteArm`, chain policy) is refused at build with
`WorkflowBuildError`, because the claim path has no payload to re-evaluate. Only keyed
token buckets support it; `SlidingWindow` stays fixed-cost.

### Lazy registration and reuse

The concrete bucket for a key is registered on first use and reused after that. There
is no slot pre-allocation step: a `TokenBucket` is usable immediately after
`register()`.

**Admin UI visibility.** Each freshly materialized keyed bucket is also published to
`rate_limit_buckets` (best-effort, idempotent) on first acquisition, so
`/admin/rate-limits` shows it even in a standalone `taskq ui serve` deployment whose
registry never dispatches jobs. With Redis configured, the page also fetches live
per-key state. A publish failure logs a warning and never fails the acquisition.

!!! warning "Concrete-name collisions"
    `:` is allowed in keys, so one ref's `base_name` can be a prefix of another's
    concrete name: `base_name="a"` with key `"b:c"` and `base_name="a:b"` with key
    `"c"` both resolve to `a:b:c`. Identical configs then silently share the primitive;
    different configs raise `ValueError` rather than silently over- or under-admitting.
    Choose distinct `base_name`s. A concrete name you registered statically is reused
    as-is and is never removed by idle-key eviction.

### Bounding registry growth

Three independent mechanisms bound growth:

1. **Per-worker sweep eviction.** Every worker's 30-second sweep calls
   `RateLimitRegistry.evict_idle_keyed_rate_limits(idle_for=...)` on its own registry,
   with a one-hour default threshold. It is deliberately not leader-gated.
2. **Opportunistic eviction on the acquisition path.** When a new key would otherwise
   be denied because `max_keyed_rate_limits` is reached, the registry first evicts idle
   entries, amortized to at most one scan per 30 seconds. Only if the cap is still
   exceeded does it raise `ReservationUnavailable`.
3. **Redis TTL.** Each key's Redis hash carries its own `EXPIRE`, so Redis memory is
   self-bounding regardless of the in-process registry.

!!! note "Memory fixed-quota buckets are exempt from idle eviction"
    A `backend="memory"` bucket with `refill_per_second=0` that has consumed any quota
    is not idle-evicted, because its token state lives only on the instance and
    eviction would silently refill it (the Redis backend deliberately keeps that state
    for 24 h). Such buckets count against `max_keyed_rate_limits` until their quota is
    refunded, reset, or the process restarts, so under sustained high-cardinality
    fixed-quota memory keys the cap can fill and deny new keys. The cap fails closed
    rather than resetting quotas. Full and refilling buckets are evicted normally.

    `backend="postgres"` fixed-quota buckets are evicted normally: their state lives
    in the row, and both deletion paths refuse a partly spent fixed quota, so a
    re-materialized bucket resumes from the surviving row.

!!! note "Independent caps for keyed reservations and keyed rate limits"
    `settings.max_keyed_reservations` (default `10_000`) governs keyed reservations
    only, and `settings.max_keyed_rate_limits` (default `10_000`) governs keyed rate
    limits only, so a high cardinality of one kind cannot starve the other.

!!! note "Redis-unavailable behavior matches a static bucket"
    A keyed bucket is a plain `TokenBucket` under the hood, so it inherits the
    `with_pg_fallback` path automatically: on Redis `ConnectionError` or
    `TimeoutError` the acquire falls back to `rate_limit_buckets`, governed by
    `settings.rate_limit_pg_fallback_enabled`. In a deployment with no Redis at all,
    set `backend="postgres"` or `"memory"` on the ref: a `"redis"` backend with no
    client raises `RuntimeError`, which the fallback does not catch.

---

## Complete Setup Example

```python
# actors.py
from pydantic import BaseModel
from datetime import timedelta
from taskq.actor import actor
from taskq.ratelimit import registry, TokenBucket, SlidingWindow, ConcurrencyReservation
from taskq.settings import TaskQSettings

_tq_schema = TaskQSettings.load().schema_name

# 1. Define and register primitives.
registry.register(
    TokenBucket(
        name="stripe_calls",
        capacity=100,
        refill_per_second=10,
        backend="redis",
    )
)
registry.register(
    SlidingWindow(
        name="stripe_hourly",
        limit=3600,
        window=timedelta(hours=1),
        backend="redis",
        style="gcra",
    )
)
registry.register(
    ConcurrencyReservation(
        name="stripe_concurrent",
        slots=8,
        lease=timedelta(seconds=30),
        schema=_tq_schema,  # Must match TASKQ_SCHEMA_NAME
    )
)


# 2. Wire to actor.
class ChargePayload(BaseModel):
    amount: int
    currency: str


@actor(
    queue="payments",
    rate_limits=["stripe_calls", "stripe_hourly"],
    reservations=["stripe_concurrent"],
)
async def charge_card(payload: ChargePayload) -> None:
    # This actor runs at most 8 concurrently, at most 100 burst calls,
    # at most 3600 per hour.
    ...
```

```python no-exec - continues the user-local module the guide is building
# worker.py
from taskq.worker import worker_main
from taskq.settings import WorkerSettings
import actors  # noqa: F401: registers primitives as a side effect

settings = WorkerSettings.load()
exit_code = worker_main(
    settings=settings,
    actor_registry={"charge_card": charge_card},
)
```

---

## Sizing against denial churn

A denial is cheap one at a time and expensive a million times a day, and the
arithmetic that decides which you get is oversubscription: the concurrency every
actor feeding a shared ceiling requests, divided by what that ceiling allows. A
queue capped at 20 jobs whose actors' `max_concurrent` values sum to 389 runs at
19.4x oversubscription, so nearly every admission attempt lands in a full bucket.

A production deployment in exactly that shape measured about 1.06M denials per
day. Moving the socket-bound actors to their own tier with its own ceiling cut
the ratio to 1.60x and denials to 6,341 per day: a 167x reduction, with no other
change. Two lessons carry the result:

- **Tier by the resource a job occupies.** A socket-bound actor (LLM and API
  calls) holds its slot waiting on a remote peer; a CPU-bound actor (OCR, image
  work) holds the host instead. Mixing them under one ceiling lets whichever
  resource runs scarce first deny the other's jobs. Give each resource class its
  own queue cap or `ConcurrencyReservation` so one tier's saturation cannot deny
  the other's admissions.
- **Trade denial churn against held-slot occupancy.** A bounded wait inside the
  actor body (`await asyncio.sleep(...)`) generates zero admission denials, but
  the worker slot and any reservation stay occupied until the work finishes.
  For a short, predictable wait where competing jobs need the same resource,
  that can be cheaper than the admission path's release-and-reschedule cycle,
  which costs a dispatch round, a denial counter bump, and a re-promotion pass
  per denial. For a long wait, or when other work could use the slot, releasing
  and re-queuing is the better trade despite that cost. Keep any in-body wait
  inside the actor's timeout budgets, and do not trade a lower denial count for
  lower fleet throughput.

How denials are accounted is not repeated here. For queue-cap or reservation
tuning, watch `taskq.reservation.denials` (Prometheus
`taskq_reservation_denials_total`, with `source="reservation"` for queue-cap
denials). Limiter decisions are logged by the decision logger into
`taskq.ratelimit.denials` (`taskq_ratelimit_denials_total`), which remains the
counter for rate-limit tuning. Denials refund the claim's attempt and do not
consume retry budget. The `rate_limit_blocked_count` column, the absence of
denial event and attempt rows, and the `schedule_to_close` interaction are
covered under **Queue depth under sustained rate limiting** above,
[Backpressure](ops.md#backpressure-rate-limits-snooze-retryafter) in the
operations guide, and [Jobs stay scheduled](troubleshooting.md#jobs-stay-scheduled).

---

## Testing Rate Limits

Use `backend="memory"` and `FakeClock` for deterministic tests with no external
dependencies. Build a fresh registry per test: isolation by construction, nothing to
clean up.

```python
import pytest
from taskq.ratelimit import RateLimitRegistry


@pytest.fixture
def rl_registry() -> RateLimitRegistry:
    return RateLimitRegistry()
```

- Unit tests: memory primitives need no Redis or Postgres. Pass a `FakeClock` through
  `acquire(clock=...)` (`TokenBucket`, `SlidingWindow`) or the `clock=` constructor
  parameter (`ConcurrencyReservation`).
- Worker-level tests: pass the fresh instance to
  `worker_main(..., rate_limit_registry=...)`; actor-declared instances auto-populate
  it.
- Calling `acquire_for_actor` directly with actor-declared instances? Register them
  first, because registration is the worker's job:

  ```python no-exec - excerpt of a larger listing (does not stand alone)
  from taskq.ratelimit import ConcurrencyReservation, SlidingWindow, TokenBucket

  for entry in actor_ref.rate_limits:
      if isinstance(entry, TokenBucket | SlidingWindow):
          rl_registry.register(entry)
  for entry in actor_ref.reservations:
      if isinstance(entry, ConcurrencyReservation):
          rl_registry.register(entry)
  ```

- If you must use the module singleton, `registry.clear()` resets all state between
  tests. It is a test aid only: never call it while a worker runs.

```python
from datetime import UTC, datetime, timedelta
from taskq import FakeClock
from taskq.ratelimit import TokenBucket

START = datetime(2025, 1, 1, tzinfo=UTC)


async def test_token_bucket_refill() -> None:
    tb = TokenBucket(
        name="test",
        capacity=10,
        refill_per_second=10,
        backend="memory",
    )
    clock = FakeClock(START)

    # Drain the bucket.
    for _ in range(10):
        r = await tb.acquire(clock=clock)
        assert r.allowed
    # 11th acquire is denied.
    r = await tb.acquire(clock=clock)
    assert not r.allowed
    assert r.retry_after is not None

    # Advance clock 1 second: 10 tokens refill.
    clock.advance(timedelta(seconds=1))
    r = await tb.acquire(clock=clock)
    assert r.allowed
```

`FakeClock` is importable from `taskq` (canonical) and re-exported by `taskq.clock`
and `taskq.testing`; `clock.advance(delta)` moves it forward without sleeping.
Backward steps are safe; elapsed time is clamped to zero. See
[Testing API reference](../api-reference/testing.md#fakeclock-one-class-four-import-paths).

```python
from taskq.ratelimit import SlidingWindow


async def test_sliding_window_deny_then_allow() -> None:
    sw = SlidingWindow(
        name="test_sw",
        limit=5,
        window=timedelta(seconds=10),
        backend="memory",
        style="log",
    )
    clock = FakeClock(START)

    for _ in range(5):
        r = await sw.acquire(clock=clock)
        assert r.allowed

    r = await sw.acquire(clock=clock)
    assert not r.allowed

    # Advance past the window.
    clock.advance(timedelta(seconds=10, milliseconds=1))
    r = await sw.acquire(clock=clock)
    assert r.allowed
```

For the denial side against real Redis, the fleet demo
(`uv run python -m examples.fleet_demo.run_demo`) hammers two Redis-backed limiters
and shows what a denial does to the job row: the dispatch rolls back, the row
re-pends as `scheduled` after the actor's retry jitter spreads the limiter's
`retry_after_seconds` hint, and no retry budget is consumed.

---

## `ReservationUnavailable`

Raised by `ConcurrencyReservation.acquire()` and `RateLimitRegistry.acquire_for_actor()`
when a slot or token cannot be acquired.

```python
from taskq.exceptions import ReservationUnavailable
from taskq.constants import DEFAULT_RESERVATION_BACKOFF
```

| Attribute | Type | Description |
|---|---|---|
| `bucket_name` | `str` | Name of the primitive that denied the request. |
| `retry_after` | `timedelta` | Advisory retry hint; always a non-`None` `timedelta >= timedelta(0)`. Rate-limit denials and vanilla or workflow step-level `key_capacity` guardrails derive their wait from it; leased reservation concurrency refusals use it to cap the growing reschedule ladder. |

`DEFAULT_RESERVATION_BACKOFF` is `timedelta(seconds=5)`. The registry substitutes it
when `RateLimitDecision.retry_after` is `None` (a fixed quota exhausted with
`refill_per_second=0`). Do not compute it with a truthiness coalesce
(`x or DEFAULT_RESERVATION_BACKOFF`): `timedelta(0)` is falsy and would be replaced
incorrectly.

## See also

- [Concurrency and fairness](concurrency-and-fairness.md): the decision guide for every concurrency and fairness control
- [Actors](actors.md): `@actor` decorator, concurrency controls
- [Workers](workers.md): queue caps, per-queue capacity budgets, boot guards
- [Retries](retries.md): rate-limit-aware retry classification
- [API reference: rate limiting](../api-reference/ratelimit.md)
