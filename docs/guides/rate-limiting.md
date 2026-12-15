# Rate Limiting

TaskQ provides three rate-limiting primitives backed by Redis, Postgres, or an in-memory store. They compose through a registry and wire to actors by name.

**When to use each primitive:**

| Primitive | Controls | Typical use |
|---|---|---|
| `TokenBucket` | Throughput with burst tolerance | API calls where a short burst is acceptable |
| `SlidingWindow` | Throughput with a rolling time window | Per-minute/per-hour limits (`"log"` is a hard `<= limit` ceiling; deployed GCRA admits up to `limit + 1` at a window boundary) |
| `ConcurrencyReservation` | Slot-based concurrency | Limiting how many jobs run simultaneously |

---

## Prerequisites

- For Redis backends: install the `taskq-py[redis]` extra (`uv sync --extra redis`).
- For Postgres backends: run `taskq migrate up` to create the `rate_limit_buckets` and `rate_limit_window_entries` tables.
- Primitives referenced **by name** must be registered before the worker starts;
  actor-declared **instances** are registered by the worker at bootstrap. See [Wiring to actors](#wiring-to-actors).

---

## `TokenBucket`

Implements the token-bucket algorithm. The bucket starts full; tokens drain on each `acquire()` and refill continuously at `refill_per_second`. Setting `refill_per_second=0` creates a fixed quota that never refills.

### Constructor

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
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
| `name` | Unique bucket name. Used as part of the Redis key and the Postgres `bucket_name` column. |
| `capacity` | Maximum tokens. Must be a finite number `> 0`. |
| `refill_per_second` | Token refill rate. Must be a finite number `>= 0`. Use `0` for a fixed daily/window quota. |
| `backend` | Storage backend. Default `"redis"`. **`"memory"` is per-process only; state is not shared across worker processes. Not suitable for multi-worker deployments.** |
| `ttl` | Override the Redis key TTL, as a `timedelta` of whole seconds `>= timedelta(seconds=1)` (Redis `EXPIRE` is whole-second; sub-second and fractional-second values are rejected rather than silently clamped or truncated). Default: `ceil(capacity / refill * 2) + 60` seconds. For `refill=0`, defaults to 86 400 s (24 h). |

Raises `ValueError` if `capacity` is not a finite number `> 0` or `refill_per_second` is not a finite number `>= 0`. `bool`, non-numeric, `nan`, and `inf` values are rejected rather than coerced. The keyword-only `keyed: bool = False` parameter is **internal**: it marks keyed-materialised instances as fleet-reclaimable and is not intended for hand-written code.

### `acquire(count=1.0, *, redis_client, pg_pool, clock, settings) -> RateLimitDecision`

Attempts to withdraw `count` tokens. Returns a `RateLimitDecision`. All four keyword arguments default to `None`.

`clock` drives the memory backend only. The Redis and Postgres backends run on the store's own clock (Redis `TIME` inside the Lua scripts, PG `clock_timestamp()`), so `clock` is accepted but never required there.

- For `backend="memory"`: only `clock` is required; pass it explicitly.
- For `backend="redis"`: `redis_client` and `settings` are required. `pg_pool` is only used if `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED=true` and Redis is unreachable.
- For `backend="postgres"`: `pg_pool` and `settings` are required.

If denied, `decision.retry_after` holds how long to wait before trying again (`None` when `refill_per_second=0`: the quota is exhausted with no automatic recovery).

### `refund(decision, *, count, redis_client, pg_pool, clock, settings) -> None`

Returns `count` tokens to the bucket. Used on the rollback path only; do not call after the actor completes successfully. Refunds are real for every backend and style (token bucket, log-style sliding window, GCRA, memory): GCRA refunds restore the acquire's `tat` from `decision.previous_state` and log-style refunds delete the entry named by `decision.request_id`, so a decision without the matching field has nothing to refund. Refunds dispatch on `decision.backend` — the store that actually paid — not the primitive's configured backend: an acquire that fell through to the Postgres fallback during a Redis outage is refunded there, not in Redis.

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

Implements a sliding-window rate limiter. Two algorithms are available via the `style` parameter.

### Constructor

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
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
| `limit` | Maximum requests within `window`. Must be an integer `>= 1`. `style="log"` enforces this as a hard ceiling; deployed Redis and Postgres GCRA admit up to `limit + 1` at a window boundary (see `SlidingWindowStyle` below). |
| `window` | The rolling time window. Must be a `timedelta` of at least 1 millisecond (the backends' storage resolution). |
| `backend` | Storage backend. Default `"redis"`. **`"memory"` is per-process only; state is not shared across worker processes. Not suitable for multi-worker deployments.** |
| `style` | Algorithm. `"log"` tracks individual request timestamps; `"gcra"` uses a single theoretical-arrival-time cell. |
| `ttl` | Override the Redis key TTL, as a `timedelta` at least as long as `window` (a shorter TTL would let `PEXPIRE` evict admissions still inside the window — silent over-admission — and is rejected at construction). Default for `"log"`: `2 * window + 60 s`. Default for `"gcra"`: `window + 60 s`. |

Raises `ValueError` if `limit` is not an integer `>= 1`, `window` is not a `timedelta` of at least 1 millisecond, or `style` is not `"log"` or `"gcra"`. `bool`, non-integral, and `nan`/`inf` limits are rejected rather than coerced.

### `SlidingWindowStyle`: `"log"` vs `"gcra"`

**`"log"` (timestamp log):** Stores a timestamped entry for every accepted request in a Redis sorted set (or Postgres `rate_limit_window_entries` table). On each acquire, entries older than the window boundary are evicted, and the remaining count is checked against `limit`. Exact, but memory scales with request volume. Log-style decisions carry a `request_id` that enables rollback via `refund()` (removes the entry: `ZREM` on Redis, a `DELETE` on Postgres).

**`"gcra"` (Generic Cell Rate Algorithm):** Stores a single value (the theoretical arrival time, TAT) in Redis or Postgres. No per-request log. More memory-efficient for high-throughput buckets. `refund()` restores the pre-acquire TAT from `decision.previous_state` (a no-op when the decision carries none). The `request_id` field is `None` on GCRA decisions.

!!! note "Window boundary counts differ by style and backend"

    `style="log"` enforces a hard admission ceiling: it records a new request only when fewer than `limit` entries are live. After a rolling deploy lowers `limit`, entries recorded under the old limit can remain live above the new ceiling; acquires deny normally until enough entries age out, rather than treating the stored count as corruption. Similarly, when a rolling deploy shortens `window` or `ttl` on a live Redis GCRA bucket, an existing theoretical arrival time (TAT) written under the older configuration can legitimately produce a denial wait longer than the new key TTL; TaskQ keeps that denial on Redis and clamps its advisory `retry_after` hint instead of treating the reply as store corruption or falling back to Postgres.

    Deployed Redis and Postgres pure-GCRA intentionally admit up to `limit + 1` requests at a zero-spread window boundary: the algorithm's burst bound is `int((window + arrival spread) / emission_interval) + 1`, so even at zero arrival spread the boundary cell admits one extra request, and any non-zero arrival spread over a burst adds additional emissions proportionally. Do not assert an exact `limit` ceiling (or an uncalibrated `limit + 1` bound under concurrent or spread-out arrivals) against GCRA-backed buckets in tests or alerting; calibrate the assertion or alert threshold to `int((window + arrival spread) / emission_interval) + 1` (which simplifies to `limit + 1` only when arrival spread is zero).

    `backend="memory"` is a stricter test twin: its GCRA also caps the in-window count at `limit`, so memory-backed runs can deny one request earlier than a deployed Redis or Postgres run at the same boundary.

!!! note "Postgres log-style acquire: bounded lock wait, fail-closed denial"

    The log-style Postgres acquire serialises its per-bucket DELETE/count/INSERT behind a transaction-scoped advisory lock, taken with a **bounded** wait: 5 s by default, tunable with `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS` (`0` or less waits indefinitely). The acquire is two-tier: an uncontended racer pays exactly one `pg_try_advisory_xact_lock` statement, while a contended one queues **server-side**: Postgres' own lock scheduler hands the lock to the next waiter as each holder's transaction ends), with the wait bounded by a `lock_timeout` set inside a savepoint (and restored before the savepoint releases, so nothing leaks to later statements in the transaction), plus a client-side backstop that bounds the network-black-hole case where the server never answers. The window itself is unchanged and exact either way.

    A racer that exhausts the wait budget (a pathologically contended bucket, or a holder whose connection died without releasing the lock) is **denied, never admitted**: it receives `RateLimitDecision(allowed=False)` with `retry_after` set to exactly one more budget. This is fail-closed: a racer that could not check the window must not admit past the limit. The dispatch layer treats it exactly like a window denial (job snoozed, then re-promoted), so a stuck bucket degrades to backpressure instead of stalling dispatch. A lock-timeout denial is *not* an empty bucket: repeated `ratelimit-lock-timeout` warnings in the worker logs are the signal that the bucket (or its lock holder) is contended or sick rather than merely busy. Refunding a lock-timeout denial is a no-op: nothing was admitted, so there is nothing to remove.

### `acquire(*, redis_client, pg_pool, clock, settings) -> RateLimitDecision`

All four keyword arguments default to `None`. `clock` drives the memory backend only; the store backends run on the store's own clock (Redis `TIME` in the scripts, PG `clock_timestamp()`). This matches `TokenBucket`'s contract: `clock` is required only for `backend="memory"` and raises `RuntimeError` there if not provided.

- For `backend="memory"`: only `clock` is required.
- For `backend="redis"`: `redis_client` and `settings` are required.
- For `backend="postgres"`: `pg_pool` and `settings` are required.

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

```python no-exec — not executed: fragment, names bound by an earlier fence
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

Controls how many jobs can hold a resource simultaneously using pre-allocated slot rows in Postgres (`taskq.reservation_slots`). Slots are acquired with `FOR UPDATE SKIP LOCKED` and held for a configurable `lease` duration. The worker heartbeat loop extends slot leases automatically.

### Constructor

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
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
| `name` | Unique reservation name. Must match `[A-Za-z_][A-Za-z0-9_]*`. |
| `slots` | Number of concurrent slots. Must be an integer `>= 1`. |
| `lease` | Duration a slot is held. Accepts `timedelta` or seconds as a finite number. Must remain `> 0` after conversion to `timedelta`. |
| `lock_lease` | If provided and `lease < lock_lease`, a warning is logged. Used to detect misconfiguration with the worker lock lease. |
| `clock` | Pass a `Clock` (or `FakeClock`) to use the in-memory backend for testing. If `None`, a real Postgres pool must be provided at acquire time. |
| `schema` | Postgres schema name. Default `"taskq"`. **Must match `TASKQ_SCHEMA_NAME`** when using a non-default schema. Pass `settings.schema_name` from `WorkerSettings.load()`. |

Raises `ValueError` if `slots` is not an integer `>= 1` or `lease` is not a positive `timedelta`/finite numeric seconds representable as a positive `timedelta`. `bool`, non-integral, non-numeric, and non-finite values are rejected rather than coerced. Raises `asyncpg.UndefinedTableError` if the `reservation_slots` table has not been created; run `taskq migrate up` first. The keyword-only `keyed: bool = False` parameter is **internal**: it marks keyed-materialised instances as fleet-reclaimable and is not intended for hand-written code.

### `acquire(job_id, worker_id, pool=None, *, timeout=None) -> SlotLease`

Acquires a slot, returning the `slot_index` as a `SlotLease` — an `int` subclass that also carries the fence token `release()` needs to tell this lease apart from an earlier, expired one on the same slot. Raises `ReservationUnavailable` when all slots are held. The keyword-only `timeout` bounds the pool acquire (forwarded to `asyncpg.Pool.acquire`); `None`, the default, waits unboundedly under pool starvation — callers with their own budget wrapper in hand should pass it. When `pool=None`, uses the in-memory backend (requires `clock=` at construction).

### `release(slot_index, worker_id, pool=None) -> None`

Releases a slot. No-op if `worker_id` does not match the held worker (prevents accidental double-release). The release is **fenced** when you pass back the `SlotLease` from `acquire()`: a stale lease whose fence no longer matches the slot row is a no-op, so a zombie attempt (heartbeats stalled, job reclaimed and redispatched) cannot free the slot its live successor holds. A plain `int` releases unfenced.

### `sync_slots(reservations, pool, *, schema="taskq", timeout=None) -> SyncResult`

Module-level function. Synchronises slot rows in Postgres to match the current `slots` configuration: inserts missing rows, deletes excess free rows, and skips rows held by active jobs. Returns a `SyncResult(inserted, deleted, skipped_held)`. Call this after changing slot counts on a running deployment. The keyword-only `timeout` bounds the whole pass — one connection checkout and one statement per reservation, O(reservations) round trips — and raises `TimeoutError` when it fires; a reservation whose statement already committed stays synced, so the pass is safe to re-run. `None` (the default) keeps the unbounded shape for callers that manage their own deadline. The pass takes no advisory locks or bucket-wide lock sweep, only the ordinary row locks its writes need. A slot an acquire wins mid-shrink survives and is reported in `skipped_held` rather than silently deleted.

```python no-exec — not executed: fragment, names bound by an earlier fence
from taskq.ratelimit import sync_slots

result = await sync_slots([gpu_reservation], pool=pg_pool)
print(result.inserted, result.deleted, result.skipped_held)
```

!!! warning "A never-synced reservation denies exactly like a saturated one"
    Acquiring a slot reads the `reservation_slots` rows. If no rows were ever
    materialised for the name: the owned-instance pattern above
    (a registry you construct and `.register()` on for non-job use) never
    writes them; only a worker bootstrap (actor-declared instances, queue
    caps) or an explicit `sync_slots`/`ensure_slots` call does; then **every
    acquire is denied**, and the denial is indistinguishable from real
    saturation at the point it bites: same `ReservationUnavailable`, same
    `retry_after_seconds=5.0` (the default backoff; there is no held lease
    to derive a hint from), same `reservation-unavailable` log line.

    The distinguishing signal is the slot-row count:

    ```sql
    SELECT count(*) FROM "{schema}".reservation_slots
    WHERE bucket_name = 'gpu_slots';
    ```

    `0` rows means **never materialised**: no acquire can ever succeed; fix
    it by calling `sync_slots` (or passing the reservation through a worker's
    actor declarations so bootstrap syncs it). `N` rows means the reservation
    is live and a denial is ordinary contention: wait, or raise `slots` and
    call `sync_slots` again. The programmatic twin of the row count is
    `await reservation.slot_rows_exist(pool)`, the same read-only probe the
    acquire path's own heal uses to tell "rows deleted out from under it"
    apart from "rows present, all held".

    Note what does **not** discriminate: the `/admin/reservations` page
    renders a configured-but-never-synced reservation from its declared
    config (all slots shown free), so the page alone cannot tell
    "never materialised" from "materialised and idle": the row count is the
    ground truth.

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

Module-level function. Verifies that a bucket's stored `reservation_slots` rows
can serve its declared cap, and raises `ReservationSlotShapeError` naming every
violating bucket when they cannot. It is the read-only companion of
`sync_slots`: `sync_slots` reconciles the rows to the cap (inserting missing
indices, deleting free excess, marking held excess `draining`), this proves the
result can serve it.

A bucket passes iff:

- every declared index `0..N-1` exists and is not `draining`,
- no row has a negative `slot_index`, and
- no row at an index `>= N` exists that is not `draining`.

Occupancy does not matter: a fully held bucket is healthy capacity. So is an
**active rolling shrink** — the excess rows `sync_slots` cannot delete because a
job still holds them are marked `draining`, and this check treats that mark as
the stash it is. What it does not tolerate is a bucket whose stored rows no
longer match what a healthy reconcile produces (a missing index, a negative
one, a desired index still marked `draining`, or a non-draining excess row left
by a cap change nobody reconciled): those states can deny every acquire, leave
the bucket a slot short, or admit work above its declared cap. On its own the
check therefore assumes the bucket has been reconciled — an `ensure` pass materialises missing rows but never drains the
excess a shrink leaves behind, so call `sync_slots` first.

All buckets are verified in **one** set-based statement: one connection
checkout and one round trip, however many reservations are passed. An empty
`reservations` performs no database work at all; duplicate entries for one
bucket are checked once, and two different `slots` for one bucket name raise
`ValueError` before the database is touched. The keyword-only `timeout` bounds
the whole pass (checkout and statement) and raises `TimeoutError` when it
fires; `None` keeps the unbounded shape for callers that manage their own
deadline.

The error is a plain `TaskQError` — deliberately not a `WorkerBootError`,
because this helper is usable outside worker boot — and its `.violations`
carries one `ReservationSlotShapeViolation(bucket_name, desired_slots,
usable_slots, conflicting_slots)` per broken bucket, so callers and probes can
act on the counts instead of parsing the message.

Set `TASKQ_SCHEMA_NAME` to a **scratch schema** before running this example: it
writes `gpu_slots` and deliberately adds an invalid row.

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
    Under `TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error` the worker bootstrap
    reconciles this worker's own declared reservations (vanilla actors and
    workflow nodes) and then runs this check over them, refusing the boot with
    `RateLimitSynchronizationError` if it fails. Operator-mutable queue-cap
    buckets (`taskq:global:queue:<queue>`) are excluded — they are reconciled
    by the queue-cap pass and refreshed live. See
    [workers.md: Rate-limit and reservation slot synchronization](workers.md#rate-limit-and-reservation-slot-synchronization).

---

## Queue-level concurrency cap

`actor_config.max_concurrent` (set via `@actor(max_concurrent=...)`) is a **best-effort**
per-actor damper, not a hard cap: dispatch reads its `running` count once per round before
taking row locks, so concurrent dispatchers can over-admit by up to
`(num_producers - 1) * max_concurrent` (see
[deployment.md](deployment.md#max_concurrent-and-max_pending)). There was also no way to cap
"at most N jobs from queue X, fleet-wide" independent of which or how many actors publish to
that queue.

The queue-level concurrency cap fills both gaps. It is leased-slot based: acquiring a slot
is a single read-and-write statement against one physical row: so unlike
`actor_config.max_concurrent` it has no read-then-decide window and **is** a hard cap.

### Mechanism

Set the `max_concurrent` column on the `"{schema}".queues` table row for a queue:

```bash
taskq queues set-max-concurrent external-api --max-concurrent 20
```

Or in SQL. Note the **UPSERT**: nothing in TaskQ ever inserts a `queues` row, so a plain
`UPDATE ... WHERE name = ...` matches zero rows and silently does nothing on a fresh
deployment.

```sql
INSERT INTO "taskq".queues (name, max_concurrent) VALUES ('external-api', 20)
ON CONFLICT (name) DO UPDATE SET max_concurrent = EXCLUDED.max_concurrent, updated_at = clock_timestamp();
```

The column is nullable: `NULL` means uncapped. This deliberately diverges from the
`actor_config.max_concurrent` convention at one point: the actor setting accepts `0`
as an emergency-drain mode, but a queue cap of `0` is rejected (minimum `1`, maximum
`10,000`, the practical leased-slot ceiling — every cap materialises one slot row
per unit, and the reconcile stays inside its statement timeouts at that bound;
queues needing more concurrent work run uncapped with per-actor controls); for a
queue, uncapped is `NULL`, and a hard stop belongs at the actor level. This is DB
configuration, not a decorator argument, deliberately: a per-worker
settings/env-var approach was considered and rejected because it risks configuration drift
across a fleet during rolling deploys (two workers disagreeing on a queue's cap would make
`RateLimitRegistry.register()`'s idempotency check raise `ValueError`). A single
Postgres-resident value avoids that drift, mirroring how `queues.mode`
already works for dispatch fairness. A cap stored above `10,000` by an older
release keeps enforcing on every worker read and can be lowered or cleared
through the normal seams — the ceiling bounds new writes only.

### At worker startup

For every queue in `settings.queues` with a non-null `max_concurrent`, the worker registers a
`ConcurrencyReservation` named via the internal `queue_concurrency_reservation_name(queue)`
helper (which returns `f"taskq:global:queue:{queue}"`) and pre-allocates its slots, reusing
the exact same distributed, leased-slot machinery as any other `ConcurrencyReservation`
(Postgres `FOR UPDATE SKIP LOCKED`, heartbeat-renewed leases), not a new mechanism. It is the
same pass the live refresh runs (see below), so boot and a live cap change cannot diverge.

If the slot-sync step fails, **worker startup crashes loudly** rather than continuing: the cap
is registered before its slot rows are synced, and dispatch has no retry path, so a
warn-and-continue would leave every dispatch on that queue denied until a manual restart. A
crashed worker is retried by the process supervisor, and the sync is idempotent: the next boot
reconciles the rows.

### Live updates (no worker restart)

A cap change reaches running workers through the `queue_control_channel` notification every
`queues` write already broadcasts. Each worker's queue-cap refresh loop re-reads the stored
caps for its own `settings.queues` and applies them: a new or resized cap replaces the
registry's reservation and reconciles the bucket, and a cleared cap retires the reservation and
drains the bucket. The wake rides the worker's existing NOTIFY connection, so live refresh costs
no extra PostgreSQL connection; a bounded fallback poll
(`TASKQ_QUEUE_CAP_REFRESH_INTERVAL`, default 30 s) covers a missed notification and the
reconnect backfill re-reads immediately after the listener reconnects.

For a cap a worker already holds, admission does not depend on that worker having heard the
latest change. The `reservation_slots` rows are the authority: a shrink marks the surplus
`draining`, every acquire and every headroom probe skips a marked row, and a marked row is
deleted when its holder releases. A worker still running the pre-change cap therefore cannot
serve the retired surplus; a cleared cap whose reservation it has not yet dropped can only
under-admit. A newly created cap is the propagation boundary: until a worker's first refresh
learns it, that worker has no reservation to acquire. The notification and fallback poll bound
that convergence window.

The maintenance leader's `leader.queue_caps` loop is the backstop for edits that move no slot
row: a direct `UPDATE queues SET max_concurrent = ...` notifies the fleet (so workers refresh
their registries) but reconciles nothing, and a queue no worker consumes has nobody to notice
either. The leader reconciles every stored queue in bounded rotation batches; see
[maintenance-sweeps.md](maintenance-sweeps.md#1-what-the-sweeps-are).

### At dispatch time

If a job's claim-time routing queue has a registered cap, the worker prepends that
reservation to the job's acquire list before running the actor, transparent to actor code,
no `@actor` argument needed. For a producer-placed row, the routing queue is its `jobs.queue`
label. For a re-pended row whose actor has moved queues, it is the actor's current assignment;
the historical label remains on the row and in the job context, logs, and metrics, but its cap
does not govern admission.

The claim's reservation-headroom gate also reads queue-cap occupancy, scoped to the same
routing queue: an actor whose running jobs hold a queue's cap slots is admitted nothing **on
that queue** while the cap bucket is full, while its claims on every other queue flow
untouched. An actor holding nothing in the cap bucket is never gated by it (the first-claim
doctrine: post-claim acquire stays the admission authority).

#### Workflow rows honor the same cap (the one-mechanism law)

A workflow row — a step's dispatch, the map's child fan, the loop's advance — claims through
the SAME fleet dispatch and executes through the workflow intercept. The intercept acquires
the SAME queue-cap reservation from the SAME registry through the SAME denial-retry helper
the vanilla pre-flight uses, so a rate-limited queue's flow fires at the limit's cadence,
never a burst. The slot law is the holds' own: a denial snoozes the row back to the pending
pool (budget-free — the worker is NOT parked, the consumer loop moves on), the deny bumps the
same `taskq.ratelimit.denials` counter, and the slot RELEASES when the attempt is over — a
held node (a human gate) is not occupancy: the queue's capacity is back while the run waits.
The dispatch SQL's reservation-headroom damper reads a workflow row's held slot exactly as it
reads a vanilla row's (the `reservation_slots.job_id → jobs.actor` derivation is row
kind-blind), so one mechanism gates both populations.

#### Workflow steps declare their own buckets (the authoring face)

A QUEUE cap bounds concurrency ("5 concurrent"). A STEP's own bucket
bounds CADENCE ("50/min") — the LLM fleet's varying latency makes the
two different instruments. The workflow authoring surface takes the
vanilla `rate_limits=` face: on a `step`, on a `route` arm (per-arm
buckets), and on a `map_source` (its children's buckets).

**WHICH DOOR HONORS THE BUCKETS — the two drivers are not the same
instrument.** The buckets bind at the FLEET's dispatch claim: the
worker's consumer acquires the row's buckets (the same registry, the
same denial path as the vanilla pre-flight — a deny snoozes the row
budget-free and re-promotes it). The IN-PROCESS driver
(`FlowRunner.drive(..., execute=True)`, the dev-loop door) claims and
executes nodes directly and runs NO rate-limit acquire — a fence driven
in-process finishes at full speed with `rate_limit_blocked_count=0` on
every row, no matter what the buckets declare. That is not the
rate limiting being broken; it is the gate living at the door the
in-process driver does not pass through. To see the buckets honored,
drive the orchestration-only face — `drive(flow_id, execute=False)` —
and let a real worker execute the rows (`docs/guides/workflows.md`'s
"the orchestration-only drive"; the worker must register the buckets —
the boot's registry collection below). The fence below runs as-is
under the docs-example harness (in-process — it proves the WIRING, the
stamp and the boot registration, not the throttle):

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
    # first-match luck downstream — carry the discriminator even when
    # this page never decodes the union.
    kind: Literal["image"]
    v: int


class Audio(BaseModel):
    kind: Literal["audio"]
    v: int


class Report(BaseModel):
    ref: str


# The buckets: python-llm at 50/min, gpu-ocr at 2 concurrent-equivalents
# of cadence (2 tokens, refilled at 1/s), the audio arm its own.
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
def demo() -> Promise[object]:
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

How it honors them — ONE mechanism, the authoring face added:

- **The fork stamps the rows.** The map/route fork writes the buckets'
  NAMES onto each child row's metadata; a static step's row carries its
  own the same way. The ROW holds its admission terms.
- **The claim path honors them.** The workflow intercept's rate-limit
  gate acquires the row's buckets in ONE call with the queue cap — the
  same registry, the same acquire helper, the same denial path: a deny
  snoozes the row budget-free (the worker is NOT parked) and bumps the
  same `taskq.ratelimit.denials` counter.
- **The boot registers the instances.** The worker's boot collects
  every workflow-declared bucket instance into the same
  `RateLimitRegistry` the vanilla actors fill (a same-name/different-
  config conflict refuses the boot — the bootstrap's own law).
- **A name nothing registers warns** (`workflow-rate-limit-name-
  unregistered` — probably a typo, never a refusal; it may be declared
  on another app the fleet serves). At claim time a row naming an
  unknown bucket is the FAIL-CLOSED arm: the row parks budget-free,
  LOUD — never admitted unprotected.
- **A keyed ref (`KeyedRateLimitRef`) resolves per child.** Declare it
  on a map/route fan-out (`map_source(src, item,
  rate_limits=[KeyedRateLimitRef.typed(ItemModel, ...)])`) or on the
  entry step (the run's own input first, then its data args — two runs,
  two inputs, two buckets): the fork/static-insert runs each child's
  `key_fn` against THAT child's own declared payload and stamps the
  concrete name (`f"{base_name}:{key}"`) onto the child's row. At claim
  the concrete name resolves back through the boot's collected decls —
  the per-key bucket materializes on first acquire (lazy registration,
  the same entry cap — a cap hit is the budget-free park at the gate —
  and idle-eviction bound the vanilla keyed acquires run), so each
  tenant's children queue on THEIR OWN bucket. A child whose key cannot
  resolve fails the fork loudly (the error names the child) — no row
  lands half-stamped. A keyed term on a node whose args resolve from
  parent results is refused at the wiring (no payload exists at
  create). The RESERVATION face is cohort-scoped: a fan-out source's
  children ride the source row's already-resolved names (one bucket per
  run), a keyed reservation on a fan-out source must bind the source's
  declared payload face, and an arm's keyed reservation refuses.
  The runnable demonstration (two tenants, one keyed rate limit, one
  `round_robin` queue) is `examples/tenant_fairness_demo/` — its run
  prints the per-child bucket names, the per-key acquire/deny trace,
  and both tenants' completion.

**WHERE THE DENIAL RECEIPT LIVES — read the column for what it
counts.** The job row's `rate_limit_blocked_count` column is bumped on
the VANILLA actor's pre-flight denial path only. A WORKFLOW row's
flow-dispatch denial (the intercept's acquire above) currently writes
NO row-column receipt: the throttled cadence is proven by the rows'
`started_at` timestamps, the `taskq.ratelimit.denials` counter, and
the worker's `dispatch-flow-rate-limit-denied` log event — an operator
grepping the job rows for denial counts on throttled workflow children
will find zeros. The honest observability face for a flow's throttling
is the counter + the worker log; the per-job column answers the
vanilla actors' contention question (`rate-limiting.md`'s "How it
works" below), not the flow rows'.

### How it works

The queue-level cap is a fleet-wide limit applied per-queue rather than opted into per
worker or actor. This ensures consistent behavior across all workers in a deployment without
requiring per-actor configuration.

---

## Per-partition concurrency budget

A queue cap bounds the queue. A **per-partition budget** bounds one tenant of a
`round_robin` queue: at most N jobs for one `fairness_key` at once, fleet-wide. It
is the answer to "one customer's burst must not consume the whole queue", where
the queue cap answers "this queue must not consume the whole database".

The budget is stored in the same `queues` row, in `max_concurrent_per_key`:

```bash
taskq queues set-max-concurrent-per-key multi --max-concurrent-per-key 4
taskq queues set-max-concurrent-per-key multi --clear
```

It is nullable (`NULL` means no per-partition budget) and only meaningful on a
`round_robin` queue. Clearing it before switching a queue back to `strict_fifo` is
the operator's step: setting `strict_fifo` on a queue that still carries a budget
fails closed with the fix in the message, because a per-partition budget cannot bind
where claims are arrival-ordered. Setting a budget on a queue that has no row fails
for the same reason (an absent queue runs `strict_fifo`); clearing one on an absent
queue is an idempotent no-op.

### Partition identity and `NULL` fairness keys

A partition is identified by `(queue, COALESCE(fairness_key, '__null__'))`. The
coalescing is the dispatch CTE's own: a row enqueued with **no** fairness key and a
row enqueued with the literal fairness key `'__null__'` land in the **same**
partition, so a producer cannot escape the budget by omitting the key. Every
partition's slot bucket is the reserved-prefix name
`taskq:global:partition:<queue>:<sha256-hex of the key>`, and the raw key never
appears in a bucket name, a metric label, or a log line; operator surfaces carry
the queue plus a truncated digest instead.

### Lifecycle

Partitions are created lazily, on a job's first admission, and reconciled against
the stored budget as the worker read it:

- **grow**: the next admission to that partition adds the new slots.
- **shrink**: the next admission to that partition marks surplus slots
  `draining`, the live holders finish, and the marked rows are deleted when they
  release. Holders above the new budget keep running; they are the surplus being
  retired, not a violation.
- **clear**: the worker's next queue-config refresh removes the partition policy
  immediately so subsequent claims hold no partition slot, and no synchronous
  per-tenant `draining` rewrite is performed. Existing slot rows go idle once
  in-flight holders release and are lazily reclaimed by per-worker idle eviction
  and the maintenance leader's idle-keyed sweep (after the one-hour idle
  threshold); restoring a budget later re-materializes or reconciles the bucket
  on the next admission.
- a **deleted `queues` row**: follows the same immediate-relaxation lifecycle as
  clear. Refresh drops the partition policy so subsequent claims hold nothing,
  and existing slot rows go idle for lazy worker eviction and the fleet
  idle-keyed sweep. Only a worker racing a clear or delete while reconciling a
  stale budget enters the fenced zero-slot retirement drain (always authorized
  when the stored budget is absent).

Two writes race here: an operator changing the budget and a worker reconciling from
its last read. The bucket's reconcile is fenced by the `queues` row itself, so a
sync measured against a stale budget is refused rather than written; the worker
re-reads the stored value and re-applies. `taskq.queue.partition_capacity_reconciliations`
counts each outcome (`created`, `grown`, `shrunk`, `unchanged`, `rejected`,
`retired`).

### Claim-time damper and admission authority

Two mechanisms cooperate, and only the second one is an authority:

- **The damper** keeps a saturated partition's rows from being claimed at all. The
claim CTE reads each candidate cohort's live held slots, so an unkeyed or idle
partition (no slot row at all) has its full budget and its first claim lands
immediately, while a partition at its budget contributes no candidates that round.
Its neighbours on the same queue keep flowing. An expired lease, or a row above a
shrunken budget, is not occupancy.
- **The admission authority** is the post-claim acquire, exactly as for the queue
cap: a slot is taken before the actor body runs, and a denial is a capacity
result, not a failure. `taskq.queue.partition_denials{queue,reason}` separates
contention (`concurrency`, the budget is fully held, so waiting helps) from this
worker's own tracked-partition guardrail (`key_capacity`, a new partition waits
for idle eviction or an operator raising the budget).

The claim-time damper is what keeps a saturated tenant's backlog from consuming
consumer slots: without it, every one of those rows would be claimed, denied and
rescheduled. The release's isolation SLO pins that behaviour.

### The two silent footguns, now warned about

Both mistakes look like a working configuration from the operator's side:

- A `fairness_key` sent to a `strict_fifo` queue is stored and ignored (claims are
arrival-ordered), so tenants are not isolated at all. The worker logs
`queue-fairness-key-ignored-on-strict-fifo` at most once per queue per window.
- Rows with **no** `fairness_key` on a `round_robin` queue all claim in the single
`__null__` partition, so the queue round-robins over one bucket and a
per-partition budget binds them all together. The worker logs
`queue-round-robin-unkeyed-claims` at most once per queue per window.

Neither line carries the fairness key, and both cost the hot path no query: they
are derived from the claimed row and the queue policy the worker already holds.

### Inspecting the partitions holding work

```bash
taskq queues partitions multi --limit 50
```

One row per partition holding live leases right now: the digest its log lines
carry, every live slot it holds, the live slots below the current budget
(`in_cap`, the occupancy the claim damper charges), and the queue's stored
budget (`-` when none). The output is keyset-paginated by complete partitions
and prints the next page's cursor, so a high-cardinality tenant population is
walked a page at a time. The
same read backs the Admin UI's queue detail page and
`taskq.insights.fetch_queue_partitions`; the leader's partition sampler publishes
the queue-only aggregates `taskq.queue.partition_active_count`,
`taskq.queue.partition_saturated_count` and `taskq.queue.partition_held_slots`
(see [observability.md: Metrics reference](observability.md#3-metrics-reference)).

`taskq.reservation.slots_used{bucket}` deliberately does **not** report partition
buckets: one series per tenant would be unbounded.

---

## `RateLimitDecision`

Returned by every `acquire()` call. Frozen dataclass.

```python no-exec — not executed: fragment, names bound by an earlier fence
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
| `allowed` | `True` if the request was granted. |
| `remaining` | Tokens/slots remaining after this call. For GCRA, this is an estimate. |
| `retry_after` | How long to wait before retrying. `timedelta(0)` on allowed decisions. `None` when `refill_per_second=0` and the quota is exhausted: there is no automatic recovery time. |
| `bucket_name` | Name of the rate-limit primitive. |
| `backend` | Which backend processed the request: `"redis"`, `"postgres"`, or `"memory"`. |
| `request_id` | UUID string set on log-style sliding window decisions. Required for `refund()` on the Redis log-style path. `None` for all other primitives and styles. |
| `previous_state` | GCRA only: theoretical-arrival-time snapshot carried for refund; `None` otherwise. |
| `requested` | Tokens this request asked to spend. `1.0` is the fixed-cost default; a keyed rate limit's `cost_fn` sets it per job (`log_decision` emits it only when it differs from `1.0`). |

**`retry_after` vs `ReservationUnavailable.retry_after`:** `RateLimitDecision.retry_after` can be `None` (when `refill_per_second=0`). `ReservationUnavailable.retry_after` is always a non-`None` `timedelta`: the registry substitutes `DEFAULT_RESERVATION_BACKOFF = timedelta(seconds=5)` before raising, so callers of `acquire_for_actor` never receive a `None` backoff on the exception.

---

## `RateLimitState` (peek)

Returned by `peek()` on all rate-limit primitives. A read-only snapshot of current bucket state; no tokens are consumed.

```python no-exec — not executed: fragment, names bound by an earlier fence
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

### `peek()` usage

```python no-exec — not executed: fragment, names bound by an earlier fence
# Read current bucket state without consuming tokens
state = await bucket.peek(clock=clock)
print(state.tokens_remaining, state.is_exhausted)
```

For Redis backends, pass `redis_client=...` and `settings=...`. For Postgres backends, pass `pg_pool=...` and `settings=...`. For memory backend, only `clock` is required; the store backends run on the store's own clock and ignore it.

### `reset()` usage

Reset a bucket to full capacity instantly:

```python no-exec — not executed: fragment, names bound by an earlier fence
await bucket.reset()  # or with DI: redis_client=..., pg_pool=..., settings=...
```

Redis: single `DEL` call. Postgres: `DELETE FROM rate_limit_buckets`. Memory: restore `capacity` and reset timestamp. Idempotent: no error if the bucket doesn't exist.

### Registry-level peek/reset

```python no-exec — not executed: fragment, names bound by an earlier fence
# Peek all registered rate limits
states = await registry.peek_all(clock=clock)

# Peek a single bucket by name
state = await registry.peek("stripe_api", clock=clock)

# Reset a bucket (available programmatically and via admin UI)
await registry.reset("stripe_api", redis_client=..., settings=...)
```

### Admin UI reset

The `/admin/rate-limits` page shows decoded peek state. A **Reset** button per bucket is available when `TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET=true` (default `false`). Resets are CSRF-protected and logged at WARNING level.

---

## Testing

Construct a fresh registry per test: isolation by construction, nothing to
clean up:

```python
import pytest
from taskq.ratelimit import RateLimitRegistry


@pytest.fixture
def rl_registry() -> RateLimitRegistry:
    return RateLimitRegistry()
```

- Unit tests: `backend="memory"` primitives need no Redis/Postgres: pass a
  `FakeClock` via `acquire(clock=...)` (`TokenBucket` / `SlidingWindow`) or
  the `clock=` constructor parameter (`ConcurrencyReservation`).
- Worker-level tests: pass the fresh instance to
  `worker_main(..., rate_limit_registry=...)`; actor-declared instances
  auto-populate it.
- Calling `acquire_for_actor` directly (no bootstrap) with actor-declared
  instances? Register them first: registration is the worker's job, not the
  acquisition path's. Filter to instances: mixed lists may also contain
  `str` names and keyed refs, which `register()` does not accept:

  ```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
  from taskq.ratelimit import ConcurrencyReservation, SlidingWindow, TokenBucket

  for entry in actor_ref.rate_limits:
      if isinstance(entry, TokenBucket | SlidingWindow):
          rl_registry.register(entry)
  for entry in actor_ref.reservations:
      if isinstance(entry, ConcurrencyReservation):
          rl_registry.register(entry)
  ```

- If you must use the module singleton, `registry.clear()` resets all state
  between tests (test aid only; NOT safe to call while a worker runs).

For full `FakeClock` walkthroughs, see
[Testing Rate Limits](#testing-rate-limits).

---

## Backends

| Backend | Value | Storage | Notes |
|---|---|---|---|
| Redis | `"redis"` | Redis sorted set / hash | Fastest. Requires `taskq-py[redis]` extra and `TASKQ_REDIS_URL`. Atomic Lua scripts prevent race conditions. |
| Postgres | `"postgres"` | `rate_limit_buckets`, `rate_limit_window_entries` | No extra dependencies. Each acquire is a single fused `INSERT … ON CONFLICT DO UPDATE … RETURNING` (token bucket, GCRA) or one CTE statement (log-style window) doing the arithmetic server-side under a bounded lock: 4 round trips in bounded mode (BEGIN + `set_config` + statement + COMMIT), 1 in indefinite mode. Lock waits are bounded (`FOR UPDATE` row lock for token bucket/GCRA, `TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS` / `TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS`; per-bucket advisory lock, log-style, same setting as GCRA). Also serves as fallback when Redis is unavailable. |
| Memory | `"memory"` | Per-process `asyncio.Lock`-guarded data structure | No external dependencies. State is lost on restart and **not shared across worker processes**. Use in tests and single-process development only. |

!!! warning "One bucket name, one Postgres row kind"
    `TokenBucket` and the GCRA `SlidingWindow` share the `rate_limit_buckets`
    table on `backend="postgres"` (and on either primitive's Redis-to-Postgres
    fallback), discriminated by a `kind` column. Give each primitive its own
    name: a `TokenBucket` acquiring a name a GCRA window already owns, or the
    reverse, raises `RateLimitBucketKindConflictError` (a `RuntimeError`
    subclass registered as built-in non-retryable, so affected jobs fail
    terminally under both `transient` and `indefinite` retry policies) naming
    the colliding kind instead of touching the other primitive's row.
    `peek`, `refund`, and `reset` are also scoped to their own `kind` and never
    read, overwrite, or delete a row of the other kind (so on a collided name,
    `peek` reports a full bucket and `reset` is a no-op against the foreign
    row). Existing rows are not automatically rewritten; rename one of the
    colliding registrations.

!!! warning "Redis backend without the `[redis]` extra"
    Creating a `TokenBucket(backend="redis")` or `SlidingWindow(backend="redis")`
    without the `redis` package installed raises `ImportError` at acquire time with
    a clear install instruction. Use `backend="postgres"` as a zero-dependency
    alternative, or install the extra:

    ```bash
    pip install "taskq-py[redis]"
    ```

### Redis PG fallback

When `backend="redis"` and Redis raises `ConnectionError` or `TimeoutError`, TaskQ automatically retries the acquire against Postgres if `TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED=true` (the default). Set it to `false` to let Redis errors propagate instead.

```
TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED=false
```

The fallback logs a `WARNING` event with `backend="redis"` and `fallback="postgres"` before delegating to Postgres.

---

## `RateLimitRegistry`

The registry holds all registered primitives and exposes AND-composition for actors.

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
class RateLimitRegistry:
    def register(self, primitive: TokenBucket | SlidingWindow | ConcurrencyReservation) -> None: ...
    def get_rate_limit(self, name: str) -> TokenBucket | SlidingWindow: ...
    def get_reservation(self, name: str) -> ConcurrencyReservation: ...
    async def peek(self, name: str, **options: Any) -> RateLimitState: ...
    async def peek_all(self, **options: Any) -> dict[str, RateLimitState]: ...
    async def reset(self, name: str, **options: Any) -> None: ...
```

- `register()` is a debug-logged no-op when a primitive with the same name and identical config (and matching `schema` for `ConcurrencyReservation`) is already registered in the same namespace, and raises `ValueError` naming the differing fields when the config differs. A `ConcurrencyReservation` with identical config but a different `schema` rebinds the stored entry to the incoming copy (last registration wins — embedders should register a settings-bound copy or register before worker bootstrap). `TokenBucket`/`SlidingWindow` and `ConcurrencyReservation` live in separate namespaces, so the same name can be used in both.
- `get_rate_limit()` and `get_reservation()` raise `KeyError` if the name is not found.

### Ownership: where the registry lives

`RateLimitRegistry` is an ordinary object: you can own one:

- **Declare on the actor (primary).** `@actor(rate_limits=[...], reservations=[...])`
  accepts primitive *instances* alongside names and keyed refs:

  ```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
  from taskq import actor


  @actor(
      queue="io",
      rate_limits=[TokenBucket("graph", capacity=300, refill_per_second=5, backend="redis")],
      reservations=[ConcurrencyReservation("sharepoint", slots=4, lease=timedelta(minutes=2))],
  )
  async def sync_binding(payload: SyncPayload) -> None: ...
  ```

  At bootstrap the worker collects every instance declared across its actor
  registry and registers them into its resolved registry before validation
  runs. Same name + identical config (and matching `schema` for
  `ConcurrencyReservation`) re-registered = debug-logged no-op; same name +
  identical config with a differing `ConcurrencyReservation.schema` rebinds the
  stored entry to the incoming copy (last registration wins — register a
  settings-bound copy or register before bootstrap); same name + different
  config = `ValueError` at startup naming the differing fields (fail fast).

- **Own an instance (shared / non-job use).** Construct a
  `RateLimitRegistry()`, `.register()` primitives on it, and pass it to
  `worker_main(..., rate_limit_registry=rl)` and/or
  `create_router(..., rate_limit_registry=rl)`. Use this when a primitive is
  shared outside actor dispatch (a non-job `registry.acquire()` in a FastAPI
  handler, or one primitive referenced by name from many actors). In a
  multi-process deployment, construct a same-configured instance in EACH
  process: Python objects cannot cross process boundaries; the underlying
  limiter state (Redis hashes, PG rows) is shared. A `ConcurrencyReservation`
  acquired only this way has no worker bootstrap to materialise its slot
  rows: call `sync_slots` yourself, or every acquire denies (see the warning
  under [`sync_slots`](#concurrencyreservation)).

- **Inject via DI (worker bootstrap).** Register the owned instance as a
  **value** provider at `Scope.LOOP` in your `di_registry`; the worker
  resolves it at bootstrap, equivalent to the explicit argument. Factory/
  class providers and non-LOOP scopes raise `TypeError` (dispatch resolves
  the registry from the LOOP-scope cache only), as does passing both the
  argument and a DI provider (ambiguous).

- **The default registry (convenience).** `from taskq.ratelimit import registry`
  is a module-level singleton and remains the default at every entry point:
  import-time `.register()` plus `worker_main(...)` with no
  `rate_limit_registry` argument behaves exactly as before. New code should
  prefer one of the two owned patterns above.

**Decision rule:** default to declaring instances on the actor; use an
explicit registry + `.register()` when a primitive is shared outside
dispatch.

**Warning for tests:** use a fresh `RateLimitRegistry()` instance rather
than the module-level `registry` singleton in tests, to avoid cross-test
contamination. The singleton is shared across the entire test process.

### `acquire()` context manager (non-job code)

For use outside actor dispatch, e.g. in a FastAPI handler that shares a rate limit with job actors:

```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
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

All four keyword arguments (`redis_client`, `pg_pool`, `clock`, `settings`) default to `None`. Pass whichever ones the underlying backend requires (see the backend requirements listed under `TokenBucket.acquire()` above).

Cannot be used with `ConcurrencyReservation` names (raises `TypeError`).

### `acquire_for_actor()` return type

`acquire_for_actor()` returns `list[AcquiredResource]`: a list of handle objects (either `RateLimitHandle` or `ReservationHandle`). It does not return `CompositionResult`. `CompositionResult` is defined in `taskq.ratelimit.composition` as a reserved dataclass for future introspection use; it is not currently returned by any public API.

---

## Wiring to Actors

Attach rate limits and reservations to an actor by name:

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

You can also declare the primitive **instances** directly, with no separate
registration step needed; the worker registers them at bootstrap:

```python no-exec — not executed: fragment, names bound by an earlier fence
@actor(
    rate_limits=[
        TokenBucket("mailgun_per_minute", capacity=100, refill_per_second=2, backend="redis")
    ],
    reservations=[ConcurrencyReservation("email_slots", slots=4, lease=timedelta(minutes=2))],
)
async def send_email(payload: SendEmailPayload) -> None: ...
```

Names, instances, and keyed refs may be mixed freely in one list.

The `rate_limits` parameter accepts plain names, `TokenBucket` / `SlidingWindow` instances, and/or
`KeyedRateLimitRef` entries; `reservations` accepts plain names, `ConcurrencyReservation`
instances, and/or `KeyedReservationRef` entries. Names are
resolved against the registry at dispatch time. See
[`KeyedRateLimitRef`](#keyedratelimitref-dynamic-per-key-token-buckets) and
[`KeyedReservationRef`](#keyedreservationref-dynamic-per-key-concurrency-caps) for the keyed
variants.

A mixed list of static names and keyed refs is allowed:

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
3. If any acquisition is denied, all previously acquired resources are released in reverse order (rollback) and `ReservationUnavailable` is raised. The same rollback runs when the composition is cancelled: `asyncio.CancelledError` is handled explicitly, so every handle recorded before cancellation gets a rollback attempt instead of being abandoned. The whole cleanup — settlement plus every handle release — draws on one shared 5-second envelope per composition (the same bound as a teardown close): the rollback divides whatever remains of it proportionally across the handles still to release, so a hung release consumes at most its slice and the healthy handles behind it keep a real budget; each failure is reported on `ratelimit-rollback-failure` (with the slice it ran under) and `taskq.ratelimit.refund_failures`, and no handle is skipped. The cancellation is then re-raised unchanged; if a cancellation lands while rollback is unwinding an ordinary denial, that cancellation is re-raised rather than swallowed behind the denial. Each store acquire runs in its own task, so a cancellation that arrives while a reservation-slot or rate-limit write is in flight does not abandon a write that commits just before returning: the acquire is settled against the same envelope — all of it when the composition holds no handles yet, half of it (2.5 s at the defaults) when earlier handles must keep the rest for their rollback, so a contended in-flight acquire cannot starve slots and tokens already held — its handle joins the rollback ahead of the earlier ones and its spend is refunded. A denied in-flight acquire yields no handle to roll back; one that settles with an ordinary reservation denial is retrieved quietly, and one that settles with a store error is reported on `ratelimit-cancel-inflight-error` and `taskq.ratelimit.refund_failures` (the store may have committed before the response failed, leaving no decision to refund), with the matching `taskq.ratelimit.acquire_dependency_failures` increment as well when the error is a store-dependency failure. One still running at its settlement bound is cancelled and reported on `ratelimit-cancel-inflight-timeout` plus `taskq.ratelimit.refund_failures` — the honest residual, because an abandoned acquire's committed spend cannot be refunded; its late-arriving outcome, if one lands after abandonment, is retrieved and discarded so asyncio never reports it as never retrieved.
4. A rate-limited job is rescheduled (not failed and not retried): it goes to `scheduled` with a future `scheduled_at` (the denial's backoff), and is re-promoted to `pending` when that time arrives. There is no `snoozed` job status: query for `scheduled` rows, and read `rate_limit_blocked_count` on the job row to see how many denials the job has met.
5. After the actor completes, reservation slots are released and rate-limit tokens are consumed permanently (not refunded). Release uses the same bounded, cancellation-safe helper as rollback: each handle gets one bounded attempt, a failure is logged and counted while its siblings still release, and a successful reservation release wakes local retries parked on that bucket.

If `RateLimitDecision.retry_after` is `None` (fixed quota with `refill_per_second=0`), the registry substitutes `DEFAULT_RESERVATION_BACKOFF = timedelta(seconds=5)` before raising `ReservationUnavailable`.

**Queue depth under sustained rate limiting:** Jobs accumulate as `scheduled` under sustained rate-limit pressure. They do not consume retry budget. A denial writes no `job_events` and no `job_attempts` row; per-denial rows would grow without bound under sustained contention, so the aggregated `rate_limit_blocked_count` column on the job row is the contention record. Denial is admission control with HTTP-429 semantics: a denied job is rescheduled indefinitely until capacity frees or its `schedule_to_close` deadline expires and the ordinary deadline path fails it; a denial never terminalises a job by itself. There is no built-in backpressure beyond `max_pending` on the actor; monitor queue depth via the admin UI or OTel metrics, and `rate_limit_blocked_count` on the job row for the per-job contention a single job absorbed.

Primitives referenced **by name** must be registered before the worker starts (actor-declared
**instances** are registered by the worker at bootstrap instead; see
[Ownership](#ownership-where-the-registry-lives)). Registration on the module-level `registry`
singleton looks like:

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

`RateLimitRef` and `ReservationRef` are typed name-reference helpers defined in `taskq.ratelimit.refs`:

```python
from taskq.ratelimit import RateLimitRef, ReservationRef

ref = RateLimitRef(name="stripe_api", count=2.0)
res_ref = ReservationRef(name="gpu_slots")
```

These are Pydantic models for callers that resolve primitives manually and need structured metadata. The `@actor` decorator takes
`list[str | KeyedRateLimitRef | TokenBucket | SlidingWindow]` for `rate_limits` and
`list[str | KeyedReservationRef | ConcurrencyReservation]` for `reservations`; a `RateLimitRef` is not
accepted by `@actor`, and its `count` field has no effect at dispatch time. The dispatch path charges
exactly `1.0` token per rate-limit name (a `KeyedRateLimitRef` may charge a per-job `cost_fn`
instead).

`RateLimitRef.count` must be `> 0` while a dynamic `KeyedRateLimitRef.cost_fn` and a direct `TokenBucket.acquire(count=0)` accept `0` as a legitimate no-op spend: a static zero-token declaration would impose no limit and usually hides a configuration mistake, so it fails at construction; a per-job or per-call zero merely means "this one costs nothing".

---

## `KeyedReservationRef`: dynamic per-key concurrency caps

A static `reservations=["name"]` entry caps concurrency globally: every job that declares it
competes for the same fixed pool of slots. Some workloads need a cap that is scoped to a value
computed from the job's own payload, e.g. capping total concurrent calls to an external API
globally *and* capping concurrent calls per customer session, so that one noisy session can't
starve every other session even though the global cap has room to spare.

`KeyedReservationRef` (from `taskq.ratelimit`) does this by deriving a concrete reservation name
per job from the validated payload, layered on top of, not instead of: a static reservation:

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

`key_fn` receives the actor's validated Pydantic model and must return a non-empty string.
The model has defaults, aliases, and validation applied. Use the `.typed()` classmethod for
compile-time type checking of `key_fn` against the payload model:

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

The `payload_type` field (required) declares the model class the registry validates the
payload against before calling `key_fn`. Pydantic defaults populate fields absent from the
serialized payload, aliases map wire names to model attributes, and validation errors surface
as `PayloadValidationError` (a non-retryable payload error) rather than `KeyError` (a limiter fault).
`base_name` namespaces the derived
reservations: the concrete name registered for a given key is `f"{base_name}:{key}"`, so
distinct `KeyedReservationRef` declarations never collide. `slots` and `lease` apply identically
to every key derived from a given ref; use a separate `KeyedReservationRef` if different keys
need different caps.

### Lazy registration and reuse

The concrete `ConcurrencyReservation` for a given key is registered the first time that key is
seen, and reused for every subsequent job with the same key; it is not re-created on every
dispatch. Registration is idempotent for identical config, which every acquisition for a given
`KeyedReservationRef` always produces (its `slots`/`lease` are fixed).

!!! note "Claim-time admission never gates on keyed buckets"
    The dispatch claim folds live reservation occupancy into per-actor admission (the
    `reservation_holdings` / `reservation_headroom` CTEs), but **keyed buckets are excluded from that fold**:
    their concrete names are payload-derived per job (`f"{base_name}:{key}"`), and the claim
    cannot know which pending row will need which key. Folding a keyed bucket in would let one
    saturated tenant block every other tenant's claims of the same actor.

    The trade: a keyed bucket's saturation never stops the claim from admitting the actor's
    rows, so a saturated tenant's extra jobs are claimed, denied by the post-claim
    `acquire_for_actor` (which resolves the key from the validated payload, the admission
    authority), and rescheduled per the 429 semantics. That bounded claim → deny → snooze
    cycle is the accepted cost of not gating a whole actor on one tenant's occupancy; the
    per-key cap itself is enforced exactly where the key is known.

!!! warning "Registry growth under high key cardinality"
    Concrete per-key reservations are registered lazily and, absent eviction, never removed.
    Under high key cardinality (for example, one reservation per customer session over a
    long-running worker's lifetime), the in-memory registry entry count would grow without
    bound.

    Eviction is scheduled for you: every worker's 30-second sweep calls
    `RateLimitRegistry.evict_idle_keyed_reservations(idle_for=...)` against its own registry
    (process-local, not leader-gated) with a 1-hour idle threshold (`_KEYED_IDLE_THRESHOLD`).
    Call it directly (against the registry your workers use) only for custom eviction
    windows, e.g. a shorter `idle_for` from your own maintenance code (a scheduled task, an
    admin CLI command, whatever fits your deployment):

    ```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
    from datetime import timedelta
    from taskq.ratelimit import registry

    # e.g. a tighter 15-minute window, run hourly from a cron actor or external
    # scheduler; on your owned instance if you pass one to worker_main().
    evicted = registry.evict_idle_keyed_reservations(idle_for=timedelta(minutes=15))
    ```

    Eviction removes the in-memory registry bookkeeping (the registered
    `ConcurrencyReservation` object and its last-used timestamp) for keys that have not been
    acquired within `idle_for`, and records the name so the worker's pending-reclaim drain
    deletes the underlying Postgres `reservation_slots` rows on the next sweep tick (the
    maintenance leader's fleet sweep is the backstop for rows a dead process leaves behind).
    A bucket is only ever reclaimed **whole**: the drain and the sweep both refuse a bucket
    with any live-held row, any row they could not lock, or any row that does not belong to
    the keyed lifecycle. Slot materialisation upserts and locks every configured row, so a
    concurrent grower either changes the reclaim decision or waits and restores the full bucket.
    A key that is acquired again
    after eviction is re-registered on next use, so calling
    `evict_idle_keyed_reservations()` is always safe, including while other keys are
    mid-acquisition.

---

## Migrating from dict `key_fn` (pre-1.0)

If you have existing keyed-ref declarations from before 1.0, update them as follows:

1. **Add `payload_type`**: pass the actor's payload model class as the first argument to `.typed()`:

   ```python no-exec — not executed: excerpt of a larger listing (does not stand alone)
   from datetime import timedelta
   from pydantic import BaseModel
   from taskq.ratelimit import KeyedRateLimitRef


   class MyPayload(BaseModel):
       tenant_id: str


   # BEFORE (broken):
   KeyedRateLimitRef(
       base_name="api-per-tenant", key_fn=lambda p: p["tenant_id"], capacity=10, refill_per_second=1.0
   )

   # AFTER:
   KeyedRateLimitRef.typed(
       MyPayload,
       base_name="api-per-tenant",
       key_fn=lambda p: p.tenant_id,
       capacity=10,
       refill_per_second=1.0,
   )
   ```

2. **Change dict access to model-attribute access**: `p["tenant_id"]` → `p.tenant_id`. Pydantic defaults, aliases, and validators are now applied before `key_fn` runs.

3. **Aliases are transparent**: `Field(alias="tenantId")` maps the wire name to the model attribute. `key_fn` uses `p.tenant_id`, not `p["tenantId"]`.

4. **Budget reset hazard:** if you change a model default or alias that affects a key-deriving field, existing concrete bucket names in Redis/PG will differ from new ones. Drain affected queues before deploying such changes.

---

## `KeyedRateLimitRef`: dynamic per-key token buckets

A static `rate_limits=["name"]` entry caps request rate globally: every job that declares it
draws from the same token bucket. Some workloads need a rate limit scoped to a value computed
from the job's own payload, e.g. capping API calls per tenant so that one noisy tenant can't
exhaust a shared budget even though the global cap has room to spare.

`KeyedRateLimitRef` (from `taskq.ratelimit`) does this by deriving a concrete `TokenBucket`
per job from the validated payload, layered on top of, not instead of: a static rate limit:

> **Concurrency caps vs. rate limits.** A reservation (`ConcurrencyReservation` /
> `KeyedReservationRef`) bounds *how many jobs run at once*. A token bucket (`TokenBucket` /
> `KeyedRateLimitRef`) bounds *how many requests per unit time*. N concurrent slots with fast
> responses can still burst well past a per-second budget, so the two primitives answer
> different questions and are often needed together on the same actor.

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

`key_fn` receives the actor's validated Pydantic model and must return a non-empty string.
The model has defaults, aliases, and validation applied. Use the `.typed()` classmethod for
compile-time type checking of `key_fn` against the payload model:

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

The `payload_type` field (required) declares the model class the registry validates the
payload against before calling `key_fn`. Pydantic defaults populate fields absent from the
serialized payload, aliases map wire names to model attributes, and validation errors surface
as `PayloadValidationError` (a non-retryable payload error) rather than `KeyError` (a limiter fault).
`base_name` namespaces the derived buckets:
the concrete name registered for a given key is `f"{base_name}:{key}"`, so distinct
`KeyedRateLimitRef` declarations never collide. `capacity` and `refill_per_second` apply
identically to every key derived from a given ref; use a separate `KeyedRateLimitRef` if
different keys need different budgets. The optional `backend` field (default `"redis"`)
controls which storage backend the materialized `TokenBucket` uses, mirroring the `backend`
constructor parameter on a static `TokenBucket`: set `backend="postgres"` or
`backend="memory"` in deployments without Redis configured.

### Per-job variable cost

By default every job spends **one** token. When a job's cost varies with its payload — an LLM
call billed in tokens-per-minute, a batch sized by its input — pass a `cost_fn` that derives the
cost from the same validated payload model `key_fn` receives:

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

The cost is evaluated at dispatch, from the payload the actor is about to receive, and that
many tokens are charged from the key's bucket. `cost_fn` must return a finite number `>= 0`;
`bool`, non-numeric, `nan`/`inf`, and negative values raise `RateLimitCostError` (non-retryable)
without leaking payload values into the message. A cost greater than the bucket's `capacity` can
never be admitted no matter how long the job waits: it raises `RateLimitCostExceededError`
(non-retryable, carrying `bucket_name`, `requested`, and `capacity`) before any bucket state
changes, and any earlier bucket or reservation acquired in the same composition rolls back.

Variable cost is an `@actor`-dispatch feature. A `KeyedRateLimitRef` with `cost_fn` declared on a
workflow (`step`, `map_source`, `RouteArm`, chain policy) is refused at build with
`WorkflowBuildError`: a workflow row is admitted by its resolved concrete bucket name, and the
claim path has no payload to re-evaluate the cost against.

Variable cost is supported by keyed token buckets. `SlidingWindow` remains fixed-cost at one
admission per job.

### Lazy registration and reuse

The concrete `TokenBucket` for a given key is registered the first time that key is seen, and
reused for every subsequent job with the same key; it is not re-created on every dispatch.
Registration is idempotent for identical config, which every acquisition for a given
`KeyedRateLimitRef` always produces (its `capacity`/`refill_per_second` are fixed).

Unlike keyed reservations, there is no PG slot pre-allocation step: a `TokenBucket` is
immediately usable after `register()` (there is no `ensure_slots` equivalent). The bucket is
ready as soon as it is registered.

**Admin UI visibility.** Each freshly materialized keyed bucket is also published to the
`rate_limit_buckets` table (best-effort, idempotent) on first acquisition, so the
`/admin/rate-limits` page surfaces it alongside statically registered buckets, including in a
standalone `taskq ui serve` deployment whose in-process registry never dispatches jobs. When
Redis is configured, the page also fetches the live per-key state (tokens / GCRA TAT) for these
PG-published rows. A publish failure only logs a warning; it never fails the acquisition.

!!! warning "Concrete-name collisions"
    Because `:` is an allowed character in keys, one ref's `base_name` can be a prefix of
    another ref's concrete name: `base_name="a"` with key `"b:c"` and `base_name="a:b"` with
    key `"c"` both resolve to `a:b:c`. If two refs collide with **identical** configs they
    silently share the primitive (bounded, but probably not what you meant); with
    **different** configs the second resolution raises `ValueError` rather than silently
    over- or under-admitting relative to one ref's declared config. Choose distinct
    `base_name`s to avoid ambiguity. The same rule applies to `KeyedReservationRef`.
    A concrete name you registered **statically** (via `registry.register(...)`) is reused
    as-is when a keyed ref resolves to it, and is never removed by idle-key eviction.

### Bounding registry growth

Concrete per-key `TokenBucket` instances are registered lazily and, absent eviction, never
removed. Under high key
cardinality (for example, one bucket per tenant over a long-running worker's lifetime), the
in-memory registry dict grows without bound unless pruned. Three distinct, complementary
mechanisms bound this growth:

1. **Per-worker sweep eviction.** Every worker's 30-second sweep calls
   `RateLimitRegistry.evict_idle_keyed_rate_limits(idle_for=...)` against its own registry:
   eviction is process-local bookkeeping and is deliberately not leader-gated (a non-leader's
   registry would otherwise receive no periodic eviction), so this always runs in any topology
   capable of materializing keyed primitives in the first place. The default idle threshold is
   1 hour (`_KEYED_IDLE_THRESHOLD`).

2. **Opportunistic eviction on the acquisition path.** When `_resolve_rate_limit_name` would
   otherwise deny a new key because the `max_keyed_rate_limits` cap has been reached, it
   first attempts an opportunistic eviction of idle entries, so hitting the cap is never
   purely an artefact of sweep timing. Only if the cap is still exceeded after the
   opportunistic eviction does the method raise `ReservationUnavailable`. The scan is
   amortized to at most one per 30 seconds (`_OPPORTUNISTIC_EVICT_MIN_INTERVAL`), so a
   registry sitting at its cap under sustained denials stays O(1) per request rather than
   rescanning the whole tracking dict on every denied acquisition.

3. **Redis TTL (self-bounding Redis memory).** Independently of the in-process registry,
   when the underlying `TokenBucket` uses the Redis backend, each key's Redis hash has its own
   `EXPIRE` TTL set by the Lua script (computed from `capacity`/`refill_per_second`). Redis
   memory is therefore self-bounding regardless of the in-process registry dict, even if
   eviction has not yet run, stale keys expire in Redis on their own schedule.

These are three independent bounds, not one mechanism: the sweep and opportunistic eviction
bound the Python-process-local registry dict; the Redis TTL bounds Redis memory.

!!! note "Memory fixed-quota buckets are exempt from idle eviction"
    A `backend="memory"` bucket with `refill_per_second=0` that has consumed any of its quota
    is **not** idle-evicted (neither by the per-worker sweep nor by opportunistic eviction): its
    token state lives only on the in-process bucket instance, so eviction would silently reset
    the drained quota to full, whereas the Redis backend deliberately retains that same state
    for 24h. The trade-off is deliberate: such buckets count against `max_keyed_rate_limits`
    until their quota returns to full (refund/reset) or the process restarts, so under
    sustained high-cardinality fixed-quota **memory** keys the cap can fill and deny *new*
    keys. The cap fails closed rather than silently resetting quotas. Buckets that are full
    (no quota consumed) and refilling buckets are evicted normally; the latter self-heal
    because their state converges back toward full on its own.

    `backend="postgres"` fixed-quota buckets are evicted normally (they are *not* exempt):
    their quota state lives in the `rate_limit_buckets` row, and eviction of the registry
    entry cannot lose it. Both row-deletion paths (the per-worker pending-reclaim drain and
    the maintenance leader's fleet sweep) refuse to delete a row whose fixed quota is partly
    spent, and a re-materialized bucket resumes from the surviving row (the acquire preseeds
    `ON CONFLICT DO NOTHING` and reads the existing state under the row lock). Recycling the
    registry entry is what keeps `max_keyed_rate_limits` from filling with never-again-used
    fixed-quota keys and refusing every new key past the cap.

!!! note "Independent caps for keyed reservations and keyed rate limits"
    `settings.max_keyed_reservations` (default `10_000`) governs keyed
    **reservations** only, and `settings.max_keyed_rate_limits` (default
    `10_000`) governs keyed **rate limits** only. Each kind is tracked
    against its own independent counter and cap, so a high cardinality of
    one kind cannot starve the other.

!!! note "Redis-unavailable behavior is identical to a static bucket"
    A keyed bucket is a plain `TokenBucket` under the hood: `_resolve_rate_limit_name`
    constructs it with the `backend` from the `KeyedRateLimitRef` (default `"redis"`) and calls
    its normal `.acquire()`. The existing `with_pg_fallback` path in
    `token_bucket._acquire_redis_wrapped` (see `src/taskq/ratelimit/_redis_utils.py`) is
    therefore inherited automatically: on Redis `ConnectionError`/`TimeoutError`, the acquire
    falls back to the PG `rate_limit_buckets` table governed by
    `settings.rate_limit_pg_fallback_enabled`. No second fallback mechanism is built or needed:
    a keyed bucket behaves identically to a static bucket when Redis is unavailable, with zero
    special-casing. In a deployment without Redis configured at all, set
    `backend="postgres"` or `backend="memory"` on the `KeyedRateLimitRef` to avoid the
    Redis-required failure mode (a `"redis"` backend with no `redis_client` raises
    `RuntimeError` on acquire, which is not caught by `with_pg_fallback`).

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

```python no-exec — not executed: continues the user-local module the guide is building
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

## Testing Rate Limits

Use `backend="memory"` and `FakeClock` for fully deterministic tests with no external dependencies.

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

`FakeClock` is importable from `taskq` (canonical) and re-exported by `taskq.clock` and `taskq.testing`; `clock.advance(delta)` moves the clock forward without sleeping. Backward steps are safe; the implementation clamps elapsed time to zero — see [Testing API reference](../api-reference/testing.md#fakeclock-one-class-four-import-paths).

For sliding window tests:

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
(`examples/fleet_demo/`; run with
`uv run python -m examples.fleet_demo.run_demo`) hammers two Redis-backed
limiters and shows what a denial does to the job row: the dispatch rolls
back, the row re-pends as `scheduled` at `now + retry_after_seconds`, and no
retry budget is consumed (act 2 of its README).

---

## `ReservationUnavailable`

Raised by `ConcurrencyReservation.acquire()` and `RateLimitRegistry.acquire_for_actor()` when a slot or rate-limit token cannot be acquired.

```python
from taskq.exceptions import ReservationUnavailable
from taskq.constants import DEFAULT_RESERVATION_BACKOFF
```

| Attribute | Type | Description |
|---|---|---|
| `bucket_name` | `str` | Name of the primitive that denied the request. |
| `retry_after` | `timedelta` | How long to wait. Always a non-`None` `timedelta >= timedelta(0)`. |

`DEFAULT_RESERVATION_BACKOFF` is `timedelta(seconds=5)`. The registry substitutes it when `RateLimitDecision.retry_after` is `None` (fixed quota exhausted with `refill_per_second=0`). Do not use a truthiness coalesce (`x or DEFAULT_RESERVATION_BACKOFF`) to compute the backoff: `timedelta(0)` is falsy and would be incorrectly replaced.
