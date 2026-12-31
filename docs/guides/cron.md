# Cron Scheduling

TaskQ runs periodic jobs from cron expressions you declare in code. `cron(...)`
registers a schedule at import time, the worker stores it in `cron_schedules`, and the
elected maintenance leader fires it at the declared cadence. Use it for anything that
must happen on a clock: nightly reports, hourly syncs, per-tenant refreshes.

## How cron works

1. Declare a schedule with `cron(expression, actor, ...)` at module import time. The
   actor is either an `ActorRef` symbol or its registered name.
2. `cron()` validates the expression and registers the spec with `register_cron()`.
3. At worker startup the bootstrap iterates the registered specs: by default
   (`definition_owner="operator"`) it calls `create_schedule()`, which is create-only,
   skips on conflict, and warns on drift. Specs that opt into `definition_owner="code"`
   call `converge_schedule()` to update their definition columns on conflict.
4. The elected maintenance leader's cron loop checks `cron_schedules.next_fire_at` and
   enqueues a job for each due schedule, honouring the schedule's `overlap` mode and
   the actor's `singleton` / `max_pending` policy preflight.
5. After firing (or suppressing) a due slot, the leader computes the next fire time
   and updates `next_fire_at`.

The loop ticks once a second inside a short transaction. A tick first probes the
schema's cron advisory try-lock, then reads the planning clock and due schedules in a
second statement only after the lock is held, so the due read's snapshot postdates the
lock. An idle tick costs `BEGIN`, those two statements, and `COMMIT`; the due bound
stays an index condition. A leader that loses the try-lock during a handover reads
nothing and records `taskq.cron.lock_contention`.

## Cadence starts work, it does not pace it

A cron expression decides when work starts. It is not a throughput control for
work that continues after the fire. When a schedule enqueues a job that fans out
a page and continues the rest by self-enqueue, each full page enqueues its
successor immediately; the cron cadence only starts the next sweep run. If a
sweep moves one fixed page per period and stops, the period becomes the
throughput ceiling while every pass still reports success. See
[Sweep Patterns](sweeps.md) for page, fan-out, and recurse chains, and
[when a sweep legitimately cannot chain](sweeps.md#when-a-sweep-legitimately-cannot-chain)
for the cases where rows are only excluded after their leaves finish and the
cadence genuinely paces the work.

Cron overlap behavior has two independent layers:

- **Per-schedule `overlap`** (the cron-level control; default `"allow"`).
  `overlap="skip"` suppresses a due fire while a job from that same schedule
  is still active. See [Cron overlap suppression](#cron-overlap-suppression).
- **Actor-wide `singleton` and `max_pending`** flags through cron's policy
  preflight (`singleton` checks for an active job of the actor; `max_pending`
  counts its pending and scheduled jobs). A fire blocked by either flag is
  suppressed: `next_fire_at` advances without writing `last_fired_at` or
  `last_fire_error` and without changing `consecutive_failures`. That means
  no strike and no auto-disable for a busy actor's healthy schedule. See
  [Singleton and `max_pending` interaction](#singleton-and-max_pending-interaction)
  for the full suppression semantics.

## The `cron()` function

```python
from decimal import Decimal

from pydantic import BaseModel

from taskq import actor, cron


class ReportRequest(BaseModel):
    batch_size: int = 100
    threshold: Decimal = Decimal("0.5")


@actor(name="daily_report")
async def daily_report(payload: ReportRequest) -> None: ...


# Typed: the actor symbol binds the payload model statically and the payload
# is validated and stored JSON-safe at declaration time.
cron("0 3 * * *", daily_report, static_payload=ReportRequest(batch_size=250))

# Legacy string actor with a plain dict payload still works unchanged.
cron("*/15 * * * *", "health_check", static_payload={"endpoint": "/api/health"})

# Fire every Monday at 09:00 America/New_York
cron("0 9 * * 1", "weekly_summary", timezone="America/New_York")

# Fire every 30 seconds: the optional 6th field is seconds, appended after
# the standard 5-field expression, so */30 must be placed last for sub-minute
# intervals.
cron("* * * * * */30", "ticker")

# Skip a due fire while this schedule's previous job is still active.
cron("*/5 * * * *", "sync_inventory", overlap="skip")
```

### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `expression` | `str` | required | Standard 5-field cron (`minute hour day month day_of_week`), validated with `croniter.is_valid()`. An optional 6th field is appended after the standard 5 as a seconds field, so `"* * * * * */30"` fires every 30 seconds. This is croniter's non-standard extension, not a leading seconds field: `*/30` in the first field fires every second during minutes 0 and 30. Calendar rules are croniter's: day-of-month and day-of-week combine with OR, `L` in day-of-month means the last day of the month, and a day that does not exist in a month (the 31st in April) is skipped, never clamped. |
| `actor` | `ActorRef` or `str` | required | The actor to enqueue: an `ActorRef` symbol (the payload model is checked statically) or its registered name. |
| `payload_factory` | `str \| PayloadFactoryCallable \| None` | `None` | Dotted path to a callable returning a `dict` or `BaseModel`, or a module-level callable matching `PayloadFactoryCallable` (importable from `taskq`, stored as its dotted path; typed `ActorRef` schedules check against `Callable[[], P \| Awaitable[P]]`). A lambda, closure, bound method, callable instance, or `__main__` function raises `ValueError` because the worker cannot import it by name. Bounded by `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` (default 5 s). |
| `static_payload` | `BaseModel \| dict[str, object] \| None` | `None` | Fixed payload for every fire. With an `ActorRef` actor static typing checks the payload against that actor's model, and at runtime a raw dict validating against that model is also accepted; both are validated at declaration time and stored in JSON mode, the same projection `enqueue()` uses for `Decimal`, enums, and custom serialisers. Mutually exclusive with `payload_factory`. |
| `name` | `str` | `""` | Schedule discriminator. Multiple schedules for one actor need distinct names; `(actor, name)` is the unique key. `""` is the single legacy schedule for that actor. |
| `identity_key` | `str \| None` | `None` | Opaque key passed to `enqueue()` on every fire, enabling an on-demand `enqueue()` with the same key to dedup against a recent fire through the actor's `unique_for`. |
| `timezone` | `str` | `"UTC"` | IANA timezone controlling when the expression fires. |
| `dst_strategy` | `"skip" \| "firstof" \| "allof"` | `"skip"` | Handling for DST gaps and overlaps; see [DST strategies](#dst-strategies). |
| `overlap` | `"allow" \| "skip"` | `"allow"` | Per-schedule active-job suppression; see [Cron overlap suppression](#cron-overlap-suppression). `"skip"` suppresses a due fire while a job from this schedule is `pending`, `scheduled`, or `running`, advancing `next_fire_at` without a strike. |
| `enabled` | `bool` | `True` | Whether the schedule is active at registration time. |
| `definition_owner` | `"operator" \| "code"` | `"operator"` | Whether startup leaves existing definitions untouched (create-only) or converges them to match code. Orthogonal to lifecycle `owner`. |

`cron()` raises `ValueError` for an invalid expression, timezone, DST strategy,
`overlap`, or `definition_owner`, or when both payload options are given.

## Cron overlap suppression

Every schedule carries `overlap`, defaulting to `"allow"`:

| Value | Behavior |
|---|---|
| `"allow"` | Every due fire enqueues a job (the default, unchanged behavior). |
| `"skip"` | A due fire is suppressed while a job stamped with this schedule's id is still active. |

The suppression predicate is strictly schedule-scoped. A due fire is
suppressed when at least one job row has
`metadata->>'cron_schedule_id' = schedule.id` and status `pending`,
`scheduled`, or `running`:

- **Only this schedule blocks itself.** Another schedule on the same actor
  does not block this one, and an on-demand job sharing the schedule's
  `identity_key` does not block it. A schedule does not need an
  `identity_key` for overlap suppression to work.
- **Retries stay active.** A job in retry backoff remains `pending` or
  `scheduled`, so it keeps blocking until it reaches a terminal state.
- **Terminal states do not block.** A job that is `succeeded`, `failed`,
  `crashed`, `cancelled`, or `abandoned` (including a dead-lettered job)
  no longer blocks the next due fire.
- **Recreate means a new id.** Delete a schedule and create one with the
  same `(actor, name)` and the new row has a new schedule id, so active jobs
  from the deleted row do not block the recreated schedule.
- **Admin run-now bypasses the check for its own fire.** `POST
  /admin/schedules/{id}/run` enqueues an immediate job even under
  `overlap="skip"` (it honors the stored `max_pending` cap and, when the
  actor's fire policy is configured, `singleton`). That job carries the schedule id
  like any other fire,
  so while it remains active it blocks later scheduled ticks under `skip`;
  once terminal, the next due tick fires normally. Run-now never advances
  `next_fire_at`.
- **Paused queues still receive the first fire.** Queue pause holds claims,
  not production: a cron fire onto a paused queue enqueues one job (and
  reports `cron fired to paused queue`), which then stays `pending` (or
  `scheduled`) and suppresses later slots under `skip` until the queue
  resumes and the job reaches a terminal state or is cancelled.

A suppressed fire is a healthy skip, not a failure:

- It advances `next_fire_at` to the next computed cron slot and is not
  counted in `tick_cron`'s fired count.
- It does not resolve the payload: a `payload_factory` is never called for
  a blocked fire.
- It leaves `last_fired_at` and `last_fire_error` untouched and does not
  change `consecutive_failures` in either direction. There is no strike and
  no auto-disable.
- Overdue suppressed schedules run the same catch-up handling as ordinary
  fires, including `skipped_slots` / `skipped_slots_partial` accounting
  against `TASKQ_CRON_CATCH_UP_WINDOW`.
- When a row is blocked both by its own active job and by an actor policy,
  the overlap check runs first before payload resolution and records the
  suppression as `overlap_active`; the policy preflight is not reached for
  that row in that tick.

### DST `allof` under `overlap="skip"`

An `overlap="skip"` schedule never pre-schedules the repeated-hour twin in
the same tick (mirroring a `singleton` actor): when unblocked it enqueues
only the first occurrence, and the later occurrence is evaluated on its own
due tick: suppressed if the first job is still active, fired normally once
it is terminal. A preflight-blocked fire reserves no twin. A singleton actor's
deferral is logged as `singleton-dst-overlap-second-deferred` (that check runs
before the overlap branch in `_plan_fire`), while a non-singleton
`overlap="skip"` schedule logs `cron-dst-overlap-second-deferred` with
`reason="overlap_skip"`; both paths defer the repeated-hour twin to its own
due tick.

### Changing the mode, convergence, and drift

`overlap` is a definition field:

- `cron(...)`, `create_schedule(...)`, and `converge_schedule(...)` accept
  `overlap`. `update_schedule(schedule_id, overlap=...)` changes it;
  `overlap=None` leaves the stored value unchanged.
- Changing `overlap` **never recomputes** `next_fire_at`. Only a change to
  `(cron_expr, timezone, dst_strategy)` does.
- Under `definition_owner="code"`, worker bootstrap convergence updates the
  stored `overlap` along with the other definition columns. Under
  `definition_owner="operator"` (the default, create-only), worker startup
  compares the stored value and warns `cron-schedule-drift` on an `overlap`
  mismatch; apply the change explicitly with `update_schedule` or opt into
  convergence.
- A concurrent `overlap` change between the tick's due read and its
  suppression UPDATE is a snapshot edge: the current tick uses the value it
  read, and the next tick uses the new value. The suppression UPDATE keeps
  its existing timing identity guard on `cron_expr`, `timezone`,
  `dst_strategy`, and the original `next_fire_at`.

### Rolling deploys and the preflight race

The `overlap_policy` column defaults to `'allow'`, so pre-existing rows and
an old pod's inserts keep current behavior during a rolling deploy. A leader
still running pre-upgrade code does not read `overlap_policy` and ignores
`'skip'`; its schedules keep enqueuing on every due tick until leadership
moves to an upgraded worker, which then enforces `skip`. There is no
readiness gate for this handover.

The overlap preflight is best-effort, matching the existing `singleton` /
`max_pending` advisory preflight. The cron advisory lock serializes ticks,
but an admin run-now or concurrent manual enqueue can land between the
preflight and the batched insert and add one active job during that tick.
The next tick observes it and suppresses; the window is bounded and
transient.

### Operator signals

The `cron-overlap-suppressed` log event and the per-actor counter are emitted
only after the tick's transaction commits (`_emit_on_commit`); a rolled-back
tick emits neither. The planning `cron fire` span is emitted before commit and
records the attempt, including its `blocking_job_id` and skipped-slot
attributes, even when the transaction rolls back.

- **Log:** INFO event `cron-overlap-suppressed` with `kind="cron_fire"`,
  `actor`, `schedule_id`, `worker_id`, `blocking_job_id` (the oldest active
  blocker, chosen deterministically by job id), the committed
  `next_fire_at`, `skipped_slots`, and `skipped_slots_partial`. When a
  concurrent timing edit preserved the schedule's own row, the event carries
  `next_fire_at_preserved=true` with the preserved timestamp.
- **Metric:** per-actor counter `taskq.cron.overlap_suppressions{actor}`
  (bounded actor label, same cap as `taskq.cron.consecutive_failures`).
  `schedule_id` and `blocking_job_id` stay on the log line and cron-fire
  span, never on metric labels.
- **Other signals:** the Admin schedules page shows the schedule's mode,
  `last_fired_at` stops advancing while suppression continues, and the
  existing skipped-slots / slots-behind telemetry covers overdue dropping.

An overlap skip is not failure telemetry: it emits no error span status, no
failure log event, and no backpressure error. No default alert threshold
ships for this counter; use the log event and counter to spot sustained
skipping (work outlasting its period) and the schedules page to confirm the
mode.

## Payload resolution

Each fire resolves its payload one of two ways.

### Static payload

Pass `static_payload={"key": "value"}` to include a fixed dict with every fire. With an
`ActorRef` actor you can pass the payload model itself: it is validated against that
actor's model at declaration time, so a wrong model or a missing required field raises
`PayloadValidationError` before anything is stored. Either form is stored in JSON mode
(`model_dump(mode="json")`), the same projection `enqueue()` uses, so a `Decimal`, an
enum, a date, or a custom serialiser round-trips identically whether the cron tick or a
direct enqueue produced the job. The client's `create_schedule` and `converge_schedule`
accept a raw dict alongside an `ActorRef` as well, for callers written before the typed
door; it is validated the same way.

```python no-exec - not executed: fragment, names bound by an earlier fence
cron(
    "0 * * * *",
    "hourly_sync",
    static_payload={"source": "internal", "batch_size": 100},
)
```

### Payload factory

Pass `payload_factory="module.path.to_callable"` for dynamic payloads, or pass the
module-level function itself (`from taskq import PayloadFactoryCallable`, aliased as
`Callable[[], BaseModel | dict[str, Any] | Awaitable[BaseModel | dict[str, Any]]]`).
`PayloadFactoryCallable` is the erased alias for string-actor schedules; with a typed
`ActorRef[P, ...]` door, annotate factories with the concrete payload model `P`
(`Callable[[], P | Awaitable[P]]`) so static checking verifies the return type directly.
Only its dotted path is stored, and a lambda, closure, bound method, callable instance,
or `__main__` function is rejected with `ValueError` because the worker must be able to
import it by name. The path is resolved with `importlib` and cached. A coroutine factory
is awaited on the event loop; any other callable runs on an executor reserved for payload
factories, never the pool sync actor bodies run on, so a busy fleet cannot stall a
schedule tick and a hung factory cannot consume actor capacity. A sync factory must
therefore be thread-safe and must not need the event loop.

That executor's threads are daemons: a factory that blocks forever is abandoned at
interpreter shutdown instead of hanging process exit, and with it a worker's SIGTERM
shutdown. Waiting calls and permanently hung threads are both bounded per process
(4 workers per generation, retiring with `cron-factory-pool-saturated-retired` when all
4 are abandoned, up to a 16-thread process-wide residue ceiling), so a saturated pool
refuses new calls immediately rather than accumulating threads for the life of the
process. In the cron tick, a pool admission refusal defers the schedule with no strike
(because its factory never ran) through the same one-tick retry path used for
tick-budget deferrals (`deferral_reason="factory_pool_refused"`). A transient hang that
returns releases its slot and self-heals; permanently parked threads require disabling or
fixing the hanging factory and restarting the worker.

Module resolution and both execution phases share one
`TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` budget (default 5 s): a cold import or sync factory
call that spends part of the grant leaves only the remainder for the factory or returned
awaitable, so the call can never hold twice the configured deadline or overshoot into the
tick's write reserve. That budget is clamped to stay inside what remains of the tick's
own deadline, counted from the instant the leader's iteration started rather than from
the tick's own entry, so time the leader spent before the tick (for example, repairing a
connection) shrinks the grant instead of pushing it past the deadline that will cancel
the tick. A hung factory therefore takes a named per-schedule failure rather than
cancelling the whole tick.

```python no-exec - not executed: fragment, names bound by an earlier fence
# myapp/payloads.py
from pydantic import BaseModel


class SyncPayload(BaseModel):
    cutoff: str


def make_sync_payload() -> dict:
    from datetime import datetime, UTC

    return {"cutoff": datetime.now(UTC).isoformat()}


# In your schedule declaration:
cron("0 * * * *", "hourly_sync", payload_factory="myapp.payloads.make_sync_payload")
```

The factory may return a `dict` (used as-is) or a `BaseModel` (converted with
`model_dump(mode="json")`, matching `enqueue()`). Any other return type raises `TypeError`.

### Tick budget and deferral

A tick plans its due batch inside one deadline: the leader's
`asyncio.timeout(TASKQ_DISPATCHER_COMMAND_TIMEOUT)` (default 5 s). The last 10% is a
write reserve the factory path may not spend, so the funded factory budget is 90% of the
deadline (4.5 s at defaults). Each factory's grant is
`min(TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT, what remains of the funded budget)`, tracked by
elapsed time, so a batch's factory waits can never sum past the tick deadline.

A factory is called only when the remaining budget can fund at least the minimum
fundable grant, `min(TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT, a quarter of the funded
budget)` (1.125 s at defaults). A smaller leftover funds no call and the schedule is
deferred. The distinction matters:

- a factory that ran and outlived its grant takes a strike (`last_fire_error` names the
  factory and the effective deadline), which is the path to auto-disable;
- a factory the tick could not fund never ran, so the schedule is deferred with no
  strike. Striking it would let one hung factory march every healthy factory-backed
  schedule behind it into auto-disable, and granting a sliver would manufacture strikes
  on slow-but-successful factories.

The floor is a refusal threshold rather than a guaranteed minimum: a grant never exceeds the
remaining budget, so hung batches still cannot overrun the tick; the floor only shrinks
the set of granted waits. Under a `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` below a quarter of
the funded budget, the rule reads "call a factory only with its full declared budget".

A deferred schedule advances `next_fire_at` by one leader tick (`server_now + 1s`): for a
punctual schedule this retries on the next tick instead of skipping to the next cron
slot, because the owed slot is still landable and only its funding (or a free pool slot)
was missing. When a schedule was already overdue past `TASKQ_CRON_CATCH_UP_WINDOW`,
advancing `next_fire_at` to `server_now + 1s` moves it out of the beyond-window state, so
those historical missed occurrences are dropped on commit: the committed deferral counts
them once on `taskq.cron.skipped_slots`, updates `taskq.cron.slots_behind`, emits the
`cron missed slots skipped` warning, and records `skipped_slots` on
`cron-fire-budget-deferred`. How long a deferral lasts depends on the blocker:

- a **failing** blocker (its factory hangs or raises) strikes every tick, stays first in
  `next_fire_at` order, and auto-disables after `TASKQ_CRON_AUTO_DISABLE_THRESHOLD` ticks
  (3 by default). The budget frees and every deferred schedule fires.
- a **slow-but-successful** blocker fits its grant every tick, so it never strikes and
  never disables. At cadences at or below the tick it reappears first in every tick and
  re-consumes the budget, so its peers defer indefinitely: delayed, never struck, never
  disabled, and not self-rescuing.

Every deferral emits `cron-fire-budget-deferred` (INFO, with `schedule_id`,
`skipped_slots`, and `deferral_reason` set to either `"tick_budget"` or
`"factory_pool_refused"`) and counts `taskq.cron.budget_deferrals` under the
schedule's actor. A deferral or two is catch-up draining; a sustained rate means
either tick-budget monopolization or factory-pool refusal, and the remediation
depends on `deferral_reason`:

For `deferral_reason="tick_budget"` (resolve with knobs rather than a restart):

1. **Tighten `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` below the monopolizer's real
   duration.** It then outruns its grant, takes the strike it earned, and auto-disables,
   freeing its peers. This is the fairness lever.
2. **Raise `TASKQ_DISPATCHER_COMMAND_TIMEOUT`**, so the funded budget fits the blocker
   plus a grant for its peers. Mind the watchdog interplay documented on that setting.
3. **Fix the factory.** Payload factories run inside the leader's tick holding the cron
   advisory lock; work slower than a fraction of a tick belongs in the job the schedule
   enqueues.

For `deferral_reason="factory_pool_refused"` (full pool queue, failed worker start, or
the 16-thread process-wide residue ceiling reached after saturated generations retired
with `cron-factory-pool-saturated-retired`):

1. **Transient hangs self-heal** when blocked factories return and release their slots.
2. **Permanently hung factories require a worker restart.** Tuning timeout knobs will
   not unblock already-parked threads, and auto-disabling a schedule stops new fires
   without interrupting Python threads stuck in user code. Disable or fix the hanging
   factory, then restart the worker process to reclaim the parked daemon threads.

A sparse expression whose catch-up window lapses re-anchors to the next real occurrence
and consumes it as the immediate fire, so a monthly schedule's phase can shift:
`0 0 31 * *` can fire its October 31 occurrence weeks early as the catch-up, with
December 31 next.

The dropped-slot count walks the schedule forward one occurrence at a time, so its cost
is the backlog's depth. A fine-grained schedule (`* * * * * */5`) after a multi-week
outage can owe hundreds of thousands of slots, so the walk is bounded by a slice of the
tick deadline: a deeper backlog still fires and re-anchors in one tick, but the count is
a floor flagged `skipped_slots_partial=true` on the `cron missed slots skipped` warning,
the `cron fired` line, and the fire span.

## DST strategies

| Strategy | Gaps (spring forward) | Overlaps (fall back) |
|---|---|---|
| `"skip"` (default) | A match inside the gap fires once at the gap's end | Use the first (earlier) occurrence |
| `"firstof"` | Same as `skip` | Explicitly select the earlier wall-clock time |
| `"allof"` | Same as `skip` (a gap has no fold pair) | Fire at both occurrences (two jobs; `singleton` actors and `overlap="skip"` schedules deliver the second occurrence on its own tick; see below) |

A gap match is delayed rather than skipped: a daily `30 2 * * *` schedule in a zone whose
02:00 to 03:00 spring-forward removes 02:30 still fires that day at 03:00. Matches after
the gap are unaffected. UTC schedules ignore DST and always behave as `"skip"`. The
`"allof"` two-job overlap row is the default `overlap="allow"` behavior for a
non-singleton actor; a `singleton` actor or an `overlap="skip"` schedule is
sequential, as described next.

### When a fire lands inside a repeated hour

A schedule's `next_fire_at` can land on an occurrence of a repeated hour, most often
after a leader outage spanning the fall-back.

- `"skip"` and `"firstof"` treat the repeated hour as one slot at the earlier occurrence.
  Firing it consumes the slot, so the next fire is the following match.
- `"allof"` still owes the later pass. The tick that fires the last earlier-pass match
  advances `next_fire_at` to the next occurrence still owed: for a range with one match,
  the fired slot's own later occurrence; for several, the later pass's first match. Any
  occurrence that already has a queued job is skipped past, so every occurrence of the
  repeated range is delivered exactly once.

Singleton-flagged actors and `overlap="skip"` schedules are the sequential cases:
nothing is pre-scheduled for them, so the schedule's own ticks deliver the later pass
one occurrence at a time. Under `overlap="skip"` the later occurrence is suppressed if
the earlier job is still active and fires once that job reaches a terminal state; a
fire blocked at preflight schedules no twin. See
[Cron overlap suppression](#cron-overlap-suppression).

```python no-exec - not executed: fragment, names bound by an earlier fence
# Fire at 02:30 every day in a timezone with DST transitions.
# "allof" means the job fires twice during fall-back overlap.
cron("30 2 * * *", "dst_aware_job", timezone="Europe/Amsterdam", dst_strategy="allof")
```

## Per-property schedules

By default an actor has at most one schedule, because the unique key is `(actor, name)`
and `name` defaults to `""`. `name` and `identity_key` extend this to several schedules
per actor, each targeting a different logical entity.

### `name`: multiple schedules per actor

```python
from taskq import cron

# Daily report for each tenant: one schedule per tenant, same actor.
cron("0 3 * * *", "daily_report", name="tenant:acme")
cron("0 4 * * *", "daily_report", name="tenant:globex")
cron("0 5 * * *", "daily_report", name="tenant:initech")
```

Each schedule fires independently with its own `next_fire_at`, `consecutive_failures`,
and `enabled` state. Disabling one (`handle.disable()`) does not affect the others.

### `identity_key`: on-demand dedup against cron fires

`identity_key` is passed to `enqueue()` on every fire. When the actor has `unique_for`,
an on-demand enqueue for the same entity can dedup against a recent fire:

```python no-exec - not executed: fragment, names bound by an earlier fence
from datetime import timedelta
from taskq import actor


@actor(unique_for=timedelta(hours=6))
async def sync_tenant(payload: TenantPayload) -> None: ...


# Cron schedule that fires hourly for tenant "acme".
cron(
    "0 * * * *",
    "sync_tenant",
    name="tenant:acme",
    identity_key="tenant:acme",
    static_payload={"tenant_id": "acme"},
)
```

If an operator then triggers an on-demand sync:

```python no-exec - not executed: fragment, names bound by an earlier fence
await client.enqueue(
    sync_tenant,
    TenantPayload(tenant_id="acme"),
    identity_key="tenant:acme",
)
```

the `unique_for` window dedups: if the cron fired within the last 6 hours, the enqueue
returns the existing handle with `was_existing=True` instead of creating a duplicate.

The direction matters. The dedup runs in the on-demand enqueue's `unique_for` preflight,
a single-enqueue mechanism. The cron tick is a bulk dispatch and does not run that
preflight, so a fire never dedups against a recent on-demand job or an earlier fire; it
is always the on-demand enqueue that dedups against the recent cron row. See
[`unique_for` deduplication](actors.md#unique_for-deduplication) and
[enqueue evaluation order](jobs-clients.md#enqueue-evaluation-order).

`overlap="skip"` is a separate per-schedule mechanism and does not change this. It
suppresses a due fire based on an active job stamped with the same schedule id, not based
on `identity_key` or the actor's `unique_for` / `unique_states` settings: an on-demand
job sharing the schedule's `identity_key` does not block the schedule, and a cron fire
still does not run the actor `unique_for` preflight.

### Full per-property example

```python
from datetime import timedelta
from pydantic import BaseModel
from taskq import actor, cron


class SyncPayload(BaseModel):
    tenant_id: str


@actor(queue="sync", unique_for=timedelta(hours=6))
async def sync_tenant(payload: SyncPayload) -> None:
    # ... sync logic per tenant ...
    ...


# Register one cron schedule per tenant. Each carries a distinct name
# (so the (actor, name) constraint is satisfied) and an identity_key
# (so on-demand enqueues can dedup against recent cron fires).
for tenant_id in ("acme", "globex", "initech"):
    cron(
        "0 * * * *",
        "sync_tenant",
        name=f"tenant:{tenant_id}",
        identity_key=f"tenant:{tenant_id}",
        static_payload={"tenant_id": tenant_id},
    )
```

## Schedule management

### `CronScheduleSpec`

`cron()` returns a `CronScheduleSpec`, an immutable dataclass describing the schedule.
It is registered in the module-level registry at call time.

```python
from taskq import CronScheduleSpec

spec = CronScheduleSpec(
    actor="daily_report",
    cron_expr="0 3 * * *",
    timezone="UTC",
    overlap="skip",
    enabled=True,
)
```

Its fields mirror the `cron()` parameters, including `name`, `identity_key`, and
`overlap`. `ScheduleRecord` carries the same `overlap` value as a read-only snapshot.

### `ScheduleHandle`

`JobsClient` methods return a `ScheduleHandle` with async runtime management. The handle
exposes the stored `overlap` mode alongside the schedule's timing fields:

```python no-exec - not executed: fragment, names bound by an earlier fence
schedules = await client.list_schedules()
# Find the schedule by actor name or inspect schedule_id
handle = await client.create_schedule("daily_report", "0 3 * * *")
# handle.overlap is the stored overlap mode: "allow" or "skip"

await handle.disable()  # enabled=False, disabled_by='operator'; a restart never reverts it
# set enabled=True (resets consecutive_failures, clears last_fire_error and disabled_by)
await handle.enable()
await handle.delete()  # remove the schedule row
```

### Listing, filtering, and paginating schedules

`list_schedules(*, actor=None, enabled=None, disabled_by=None, limit=None, cursor=None)`
returns `ScheduleRecord` rows in deterministic `id ASC` order. Filters compose with
literal `AND`: `actor` matches the actor name (a `str` or an `ActorRef`, and `""` is a
legal actor), `enabled` matches the stored flag, and `disabled_by` matches the
provenance (`"auto"` or `"operator"`, typed as `ScheduleDisabledBy`).
`disabled_by=None` leaves provenance unfiltered rather than selecting `NULL` rows.

`limit=None` keeps the unbounded read; a supplied `limit` must be in `1..10_000`.
`cursor` is an exclusive `id > cursor` keyset bound, accepted as a `UUID` or a canonical
lowercase hyphenated UUID string. Advance with `cursor=page[-1].id` and stop at the first
short page (`len(page) < limit`); an exact multiple returns one trailing empty page. A
cursor-only call returns the unbounded suffix. The ordering promise is immutable UUID
order over independent `READ COMMITTED` pages, not UUIDv7 creation-time monotonicity and
not a cross-page snapshot: concurrent inserts below the cursor are not revisited, and
deleting the cursor row does not break the walk because the query never looks up the
cursor row.

Arguments are validated before any storage is touched: wrong-typed `actor`,
`enabled`, `disabled_by`, or `cursor` raise `TypeError`; a NUL in `actor`, an unknown
`disabled_by`, an invalid `limit` (`bool`, non-`int`, below `1`, or above `10_000`), or
a malformed or non-canonical `cursor` (`InvalidQueryError`, a `ValueError`) raise
`ValueError`. The same contract applies through `TaskQ`, `JobsClient`, and
`TaskQClient`.

The recovery listing filters auto-disabled rows and pages through them in bounded
batches:

```python no-exec - not executed: fragment, names bound by an earlier fence
# Walk auto-disabled schedules in id order, 200 rows at a time.
cursor = None
while True:
    page = await client.list_schedules(
        enabled=False,
        disabled_by="auto",
        limit=200,
        cursor=cursor,
    )
    for schedule in page:
        ...
    if len(page) < 200:
        break
    cursor = page[-1].id
```

### Disable and delete versus an in-flight tick

A disable or delete takes effect for every tick that starts after it commits. A tick
already in flight (it selected the schedule as due and planned the fire) may still land
that fire exactly once. The failure path is guarded, so a schedule disabled mid-tick
takes no strike and records no error, but the enqueue and success advance cannot carry
the same guard: guarding the advance after the job is enqueued would strand the
delivered slot behind an un-advanced `next_fire_at`, and re-enabling would deliver it
again. So the two writes agree: the planned fire lands once, the disable survives (the
success advance touches no `enabled` column), the row moves past the delivered slot, and
re-enabling does not re-deliver. A delete behaves the same; the delivered job carries the
schedule id in `cron_schedule_id` metadata.

### Manual registration

```python
from taskq import register_cron, CronScheduleSpec

register_cron(
    CronScheduleSpec(
        actor="cleanup_job",
        cron_expr="0 4 * * *",
        timezone="UTC",
    )
)
```

`register_cron()` validates the expression at call time. The registry is a plain list, so
deduplication is the caller's job; the database `(actor, name)` unique constraint keeps
duplicates out of the table. With `name=""`, at most one schedule per actor is allowed.

### Auto-discovery at startup and definition convergence

At startup the bootstrap iterates `get_registered_crons()` and handles each spec
according to its `definition_owner` (orthogonal to lifecycle `owner`):

| `definition_owner` | `owner` | Boot behaviour |
|---|---|---|
| `"operator"` (default) | `"code"` (default) | Create-only (`create_schedule`), skip on conflict with a `cron-schedule-drift` warning; reverts `'auto'` disables when `spec.enabled=True` |
| `"code"` | `"code"` | Converges the stored definition (`converge_schedule`); preserves `enabled`, `disabled_by`, failure counters, and unrelated metadata; then reverts `'auto'` disables when `spec.enabled=True` |
| `"code"` | `"operator"` | Converges the definition; never reverts `enabled` or `disabled_by` |
| `"operator"` | `"operator"` | Create-only with a drift warning; never reverts `enabled` or `disabled_by` |

`owner="operator"` rows are registered through `CronScheduleSpec(..., owner="operator")`
plus `register_cron()`, because `cron(...)` always declares `owner="code"`.

With `definition_owner="code"`:

- Fresh inserts emit `cron-schedule-registered`; updates emit `cron-schedule-converged`
  and skip drift warnings.
- Only definition columns change (`cron_expr`, `timezone`, `dst_strategy`, `overlap`,
  `payload_factory`, `identity_key`, and the `static_payload` key inside `metadata`).
  Unrelated metadata is preserved; switching from `static_payload` to `payload_factory`
  strips only that key.
- `next_fire_at` is recomputed only when `cron_expr`, `timezone`, or `dst_strategy`
  changed, so unchanged restarts, payload-only edits, and `overlap`-only edits keep the
  stored value.
- Create-only (`definition_owner="operator"`) drift warnings compare `cron_expr`,
  `timezone`, `dst_strategy`, and `overlap`; an `overlap` mismatch logs
  `cron-schedule-drift` with `drift.overlap`. Apply the change with
  `update_schedule(schedule_id, overlap=...)`, or opt into convergence.
- `enabled`, `disabled_by`, `last_fired_at`, `last_fire_error`, and
  `consecutive_failures` are never touched by convergence. A `code` declaration with
  `enabled=False` that converges an already-enabled row leaves it enabled and warns
  `cron-schedule-converged-remains-enabled`.
- **Mixed-version rolling deploys:** convergence runs at worker boot only (leader
  takeover runs auto-disable recovery only), so old and new pods with different `code`
  declarations for one `(actor, name)` mean the last booting declaration wins until the
  roll finishes. An old leader that does not read the `overlap` column ignores `skip`
  until leadership moves; see [Rolling deploys and the preflight race](#rolling-deploys-and-the-preflight-race).

### Client schedule CRUD and bulk lifecycle operations

The `TaskQ` and `JobsClient` surfaces cover dynamic and operator schedules:

- **`create_schedule(..., owner="operator")`** accepts `owner` (`"operator"` by default,
  or `"code"`) and `overlap` (`"allow"` by default, or `"skip"`). The actor is an
  `ActorRef` symbol or its name. With a ref, a
  `BaseModel` `static_payload` must match that actor's model (a raw dict is still
  accepted for legacy callers and validated the same way), a `payload_factory` may be a
  module-level callable as well as a dotted path, and both are stored the way `cron()`
  stores them. `converge_schedule` accepts the same shapes, including `overlap`.
- **`update_schedule(schedule_id, *, cron_expr=..., timezone=..., dst_strategy=..., overlap=..., ...)`**
  updates any subset of `cron_expr`, `timezone`, `dst_strategy`, `overlap`, `enabled`,
  `payload_factory`, `static_payload`, or `clear_payload_factory`. `overlap=None` leaves
  the stored mode unchanged. `payload_factory`
  takes a dotted path or a module-level callable; `static_payload` takes a `BaseModel`
  (stored in JSON mode) or a plain dict (stored unchanged). The call is keyed by
  schedule id, so there is no actor model to validate a payload against here;
  `create_schedule` and `converge_schedule` do that validation. When a timing column
  is passed, the backend locks the row, reads its own clock, and recomputes
  `next_fire_at` only when the effective `(cron_expr, timezone, dst_strategy)` tuple
  changed; changing `overlap` never recomputes `next_fire_at`.
- **`converge_schedule(...) -> ScheduleConvergenceResult`** is a definition-only atomic
  insert-or-update by `(actor, name)`, returning `(schedule, created)`. It converges
  `overlap` along with the other definition columns and never recomputes `next_fire_at`
  for an `overlap`-only change, and it never flips `enabled` or `disabled_by` on an
  existing row.
- **`get_schedule_by_name(actor, name="")`** and **`delete_schedule_by_name(actor,
  name="")`** are the by-key pair: one indexed statement instead of a filtered list.
  `get` returns the row or `None`; `delete` returns whether a row went, so a re-run is a
  no-op rather than an error. `name=""` is the canonical default name, not a wildcard.
  Both accept a `str` or an `ActorRef`, reject a non-string actor or name with
  `TypeError` and a blank actor or NUL-containing name with `ValueError`, before any
  read or delete. `list_schedules(actor=...)` takes either form too.
- **`disable_schedules_for_actors(actors, *, batch_size=200)`** and
  **`recover_auto_disabled_schedules(actors, *, names=None, batch_size=200)`** are
  symmetric, bounded keyset-draining bulk operations. `batch_size` caps rows per
  committed transaction. `disable_schedules_for_actors` flips currently enabled
  schedules to `enabled=False, disabled_by='auto', consecutive_failures=0,
  last_fire_error=NULL` without overwriting an existing `disabled_by='operator'` row.
  `recover_auto_disabled_schedules` flips only `disabled_by='auto'` rows back, preserving
  `next_fire_at`, so recovered schedules whose stored `next_fire_at` is still inside
  `TASKQ_CRON_CATCH_UP_WINDOW` fire on the next tick while older misses skip forward.
  Each batch commits independently; a later failure leaves earlier batches committed and
  logs `schedule-bulk-drain-aborted` with the committed count, and re-running converges.

  **`disable_schedules_for_actors` is not a durable pause for a live declared lane.**
  Worker boot and leader takeover automatically recover `disabled_by='auto'` rows that
  match a live `owner="code", enabled=True` declaration. For a durable operator pause,
  call `update_schedule(schedule_id, enabled=False)`, which stamps
  `disabled_by='operator'`.

```python no-exec - not executed: fragment, names bound by an earlier fence
# Converge dynamic per-tenant bindings and manage lane toggles explicitly
result = await client.converge_schedule(
    "sync_tenant",
    "*/15 * * * *",
    name="tenant:acme",
    timezone="America/New_York",
    dst_strategy="firstof",
    static_payload={"tenant_id": "acme"},
)
await client.update_schedule(result.schedule.id, timezone="Europe/London")

# Read or remove one schedule by its (actor, name) key.
schedule = await client.get_schedule_by_name("sync_tenant", name="tenant:acme")
removed = await client.delete_schedule_by_name("sync_tenant", name="tenant:acme")

# Tear down an undeclared or feature-flagged lane, then recover dynamic rows.
disabled = await client.disable_schedules_for_actors(["sync_tenant"])
recovered = await client.recover_auto_disabled_schedules(["sync_tenant"])
single = await client.recover_auto_disabled_schedules(["sync_tenant"], names=["tenant:acme"])
```

The three recovery paths stay distinct:

1. **Deliberate operator enable** (`handle.enable()` or `update_schedule(..., enabled=True)`)
   re-enables any schedule regardless of `disabled_by`.
2. **Bulk recovery** (`recover_auto_disabled_schedules`) re-enables only
   `disabled_by='auto'` rows.
3. **Boot or takeover recovery** re-enables `disabled_by='auto'` rows for code-declared
   `owner="code", enabled=True` schedules, plus the legacy unmarked fingerprint
   described under [Schedule ownership](#schedule-ownership).

### Pruning orphaned schedules after a rename or actor retirement

Registration converges what your code declares; it never deletes the row of a schedule
you renamed or removed, or of an actor you retired. That row keeps firing through its
stored `payload_factory` (or keeps erroring into `disabled_by='auto'`) and keeps
appearing in `list_schedules`. Deleting at boot would be unsafe during a rolling deploy,
where an old pod restarting mid-roll would delete a schedule the new release just added,
so pruning is an explicit step you run after the rollout completes.

```python no-exec - not executed: fragment, `client` is bound by an earlier fence
# Deployment pipeline, after all workers are on the new code.
from taskq import CronScheduleSpec

# The complete set of schedules this deploy still keeps (or pass get_registered_crons()).
declared = [
    CronScheduleSpec(actor="sync_tenant", cron_expr="*/15 * * * *"),
    CronScheduleSpec(
        actor="daily_report",
        name="nightly",
        cron_expr="0 3 * * *",
    ),
]

deleted = await client.prune_orphan_schedules(
    declared,
    owned_actors=["sync_tenant", "daily_report"],  # lose only their undeclared rows
    removed_actors=["legacy_sync"],  # retired actor: lose every row
)
```

Semantics:

- `specs` is your complete current keep-set, not a delta. Each entry is a
  `CronScheduleSpec` or an `(actor, name)` tuple; only `(actor, name)` is read, and
  `name=""` is a valid keep key.
- Keep-set membership is authoritative for `owned_actors`: any stored schedule on an
  actor in that list whose `(actor, name)` is not in `specs` is deleted, including ad-hoc
  operator rows. To protect such a row, omit its actor from `owned_actors` or include its
  key. `removed_actors` lose every row.
- **Anti-empty-registry guard:** every `owned_actors` entry must have at least one
  declared pair, so a forgotten or empty `specs` raises `ValueError` instead of wiping
  the actor. To delete everything for an actor, name it in `removed_actors`.
- Every `removed_actors` entry must declare nothing (`ValueError` otherwise), and the two
  lists must not overlap.
- Backend callers take
  `prune_orphan_schedules(declared, *, owned_actors=(), removed_actors=(), batch_size=200)`
  directly.
- It returns the exact deleted count, draining in bounded keyset batches with one
  transaction per batch, so a mid-drain failure leaves earlier batches committed and a
  re-run is idempotent.

A successful prune emits `cron-orphan-schedules-pruned` (INFO) with `deleted_count`,
`owned_actors`, and `removed_actors`. A deadline abort increments
`taskq.schedule.bulk_drain_timeouts{operation="prune_orphan_schedules"}` and logs
`schedule-bulk-drain-aborted`; see
[Schedule Bulk-Drain Timeouts](runbooks.md#schedule-bulk-drain-timeouts).

## Failure handling

When a schedule's payload factory raises (import error, `TypeError`, or a timeout on its
granted deadline, meaning it ran), the cron loop increments `consecutive_failures`,
records `last_fire_error` with the class and message, leaves `next_fire_at` unchanged
(so the schedule stays due and retries on the next leader tick until it succeeds or
auto-disables), and continues. A factory the tick could not fund, or that the saturated
payload-factory pool refused to admit, never ran, so it is deferred rather than failed:
no strike, no error text, and one leader tick of retry. The failure path stays reserved
for genuine defects.

After a configurable number of consecutive failures the schedule auto-disables.
`taskq.cron.consecutive_failures` reports the outstanding count per actor: schedules on
one actor share a series, and each tick reconciles it against the database's own sum
across the whole table, so enables, disables, and deletes performed anywhere self-correct
on the next tick with due work and the value returns to zero once nothing is failing.
Per-schedule attribution lives on the `cron fired`, `cron fire failed`, `cron schedule
auto-disabled`, and `cron-fire-budget-deferred` log lines and on the
`taskq.cron_schedule_id` attribute of the `cron fire` span.

Two leader-only gauges track disabled schedules:
`taskq.cron.disabled_schedules` counts every disabled row for fleet inventory, while
`taskq.cron.failure_disabled_schedules` counts failure-count auto-disables specifically
(`enabled = false AND disabled_by = 'auto' AND last_fire_error IS NOT NULL`) and drives
the shipped `TaskQCronScheduleDisabled` alert without paging on intentional pauses.

Failure telemetry is emitted only after the tick's transaction commits, so a rolled-back
strike leaves no log line, span, or metric behind. `handle.enable()` resets
`consecutive_failures` and clears `last_fire_error`; the metric reconciles on the next
tick with due work.

## Schedule ownership

`cron_schedules.disabled_by` records who disabled a schedule, because the two ways a
schedule ends up disabled need opposite treatment at restart:

| `disabled_by` | Meaning | At the next worker restart |
|---|---|---|
| `'auto'` | Failure-count auto-disable, or a bulk lane teardown | Reverted for code-owned, code-enabled specs (`owner="code", enabled=True`), because the boot or takeover proves the declaration is live again. Dynamic or undeclared schedules stay disabled until `recover_auto_disabled_schedules` |
| `'operator'` | A deliberate disable: handle `disable()`, the CLI, the admin UI, actor deregistration, or a disabled-at-birth operator schedule | Never reverted, whatever owns the spec |
| NULL | Enabled, a code-owned disabled-at-birth row, or a row an old pod wrote during a mixed-version deploy | Reverted only when the row also carries the old failure fingerprint (`consecutive_failures` at or past the threshold and `last_fire_error` set). Otherwise it stays disabled, and a booting worker that declares `enabled=True` warns `cron-schedule-disabled-unowned` with the explicit `update_schedule(schedule_id, enabled=True)` remedy |

Disabled-at-birth provenance follows the same `owner` split on fresh inserts:

- **`enabled=False, owner="operator"`** inserts `disabled_by='operator'`: a durable
  pause that boot and bulk recovery never revert.
- **`enabled=False, owner="code"`** inserts `enabled=false, disabled_by=NULL`, an
  unowned disabled row. Flipping the declaration to `enabled=True` does not auto-enable
  it, because convergence preserves `enabled` and recovery targets only `'auto'` or
  legacy fingerprinted rows; boot leaves it disabled and warns
  `cron-schedule-disabled-unowned`.

The revert runs at every re-declaration of ownership: the boot's registration pass and
each new leader's assumption of leadership. The takeover run exists because during a
rolling deploy the previous release can hold leadership after every new pod has booted,
so its unmarked auto-disable can postdate every boot pass; the new leader re-applies the
predicates and logs `cron-schedule-auto-disable-reverted-at-takeover`.

The revert is narrow: it re-enables the row, resets `consecutive_failures`, clears
`last_fire_error` and the marker, and logs `cron-schedule-auto-disable-reverted`. It
fires only when the registering spec declares `owner="code"` (the default) and
`enabled=True`. It cannot oscillate on its own: it runs once per boot per schedule and
once per leadership assumption, matches only a disabled `'auto'` row or a legacy
fingerprinted one, and resets the counter, so re-disabling needs three fresh failing
fires. A crash-looping worker therefore bounds `TaskQCronScheduleDisabled` to one
disable/revert cycle per boot per schedule; the crash loop is the defect to alert on.

`CronScheduleSpec(owner=...)` declares lifecycle ownership: `"code"` (default) means a
`cron(...)` call declares it and the registration pass owns the enable state in the
narrow sense above, while `"operator"` means an operator manages it and the registration
pass never re-enables it. Operator intent is never reverted in any configuration.

## Singleton and `max_pending` interaction

Cron fires honor the actor's `singleton` and `max_pending` flags exactly like client
enqueues: every fire carries the same `metadata["singleton"]` stamp (the partial unique
index keys on it) and the same `max_pending` cap. The projection goes further: every
fire, DST `allof` twins included, inherits the actor's full enqueue contract, supplying
`start_to_close` and the `kind="indefinite"` budget's `schedule_to_close_interval`
exactly as a client enqueue stamps them, while the stored `actor_config` row is
authoritative for the queue, `max_attempts`, retry kind and curve, and `result_ttl`.

`default_priority` and `actor_tags` are synced into `actor_config` from the declaration
at boot, and a non-NULL stored value is authoritative for fires too: a stored `0` or an
empty tag array is the stored answer, not an absence. A NULL column (a row that predates
migration `01.00.58`, or an actor no worker has synced yet) leaves the declaration's
`priority` and `tags` standing when a policy is available. Once the row is synced, an
upgraded leader whose registry lacks the actor still fires with the stored defaults
instead of the enqueue defaults; with neither a synced value nor a policy, the fallback
is `0` and `()`. A pre-upgrade leader does not read these columns and continues firing
with its own declaration priority (or `0`) and no tags until leadership moves to an
upgraded worker. This precedence is not gated on `TASKQ_ACTOR_DEFAULTS`: that switch
governs producer-side client enqueues, while a fire always reads the row workers synced.

Those stored fields follow the ownership families described in
[workers.md](workers.md#actorconfig-sync). The queue assignment is always
operator-owned once seeded; under the default `capacity_owner="operator"`,
`max_pending`, `max_concurrent`, and `result_ttl` are operator-owned once seeded too, so
a queue move or an operator-set `result_ttl` makes fires differ from client enqueues by
exactly that override. On a `capacity_owner="code"` actor, `result_ttl` and every
explicitly declared cap converge from the declaration on each boot, and an omitted cap
preserves whatever is stored. `max_attempts` and the retry kind are code-owned and
re-synced every boot, visible as `actor-config-retry-contract-change`. The four
retry-curve columns are seeded at first registration only.

A schedule whose actor is blocked is suppressed rather than failed:

- A singleton actor with an active job suppresses the slot. Watch for
  `singleton-collision` with `detection_path="cron_tick_preflight"`, the same event the
  enqueue path emits, with `schedule_id` and `worker_id` added.
- An actor at its `max_pending` cap suppresses the slot. Watch for
  `max-pending-exceeded` and `taskq.backpressure.errors` with `kind="max_pending"`.

A suppressed slot advances `next_fire_at` and nothing else: no `last_fired_at`, no
`last_fire_error`, and no change to `consecutive_failures` in either direction.
Suppression says nothing about the schedule's health. Routing a collision into the
failure path instead would strike the schedule, and three consecutive collisions (the
default `TASKQ_CRON_AUTO_DISABLE_THRESHOLD`) would permanently disable a healthy, busy
actor's own schedule.

A budget-deferred slot shares the suppression accounting but advances differently: one
leader tick of retry instead of the next cron slot. A policy-suppressed slot is genuinely
unlandable while the blocker holds, so retrying would hot-loop; a budget-deferred slot is
landable and merely unfunded, so it retries on the very next tick. Its trail is
`cron-fire-budget-deferred` plus `taskq.cron.budget_deferrals{actor}`; unlike a
suppression, it has no self-rescuing drain when the monopolizer is slow but successful,
so a sustained rate is the operator signal.

Suppression is re-evaluated every tick and is never sticky: once the blocker goes
terminal or capacity frees, the next due tick fires normally, and the fire itself carries
the singleton flag.

### Multi-role fleets and supplied fire policies

A schema-wide cron schedule is fired by whichever worker holds maintenance leadership, and that leader resolves the actor's declared fire policy from the map its bootstrap received. In a multi-role fleet each worker registers only its own actors, so a leader from another role cannot learn the declaring actor's `singleton`, `max_pending` literal, `start_to_close`, `schedule_to_close_interval`, or NULL-column fallback `priority` and `tags` from its local `actor_registry`. Supply the fleet-wide map explicitly on the worker entrypoint:

```python no-exec - fragment, shows how to project and pass a fleet policy map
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

`actor_fire_policies` maps each actor name to its fire policy (`project_actor_fire_policy` builds the canonical object; any object carrying at least `singleton` and `max_pending` is accepted). Bootstrap validates the mapping fail-closed, takes a defensive snapshot, and merges supplied entries over the local `actor_registry` projection: a supplied entry overrides the local actor of the same name, unmentioned local actors keep their projected policy, and a supplied map works with `actor_registry=None` too. Supplying remote policies never registers those actors for dispatch or queue coverage, so keep `actor_registry` limited to handlers this role actually runs. Omitting `actor_fire_policies` preserves the previous behavior of projecting only the local registry.

Precedence against `actor_config` is unchanged. Non-NULL stored values still win for the stored-row fields (`queue`, retry kind and curve, `max_attempts`, `result_ttl`, and stored `default_priority`, `actor_tags`, and `max_pending`). The supplied policy supplies the declaration-only fields (`singleton`, `start_to_close`, `schedule_to_close_interval`) and the fallback `priority`, `tags`, and `max_pending` while those stored columns are NULL. The CLI and Workgroup supervisor have no flag for this map; supply it by embedding the worker with `worker_main` or `worker_main_async`.

## Admin UI

The admin UI serves `/admin/schedules`, listing schedules ordered by `next_fire_at` with
actor, expression, timezone, enabled state, overlap mode (`Allow` or `Skip` badge),
and next fire time. The page has no editor for definition fields (`cron_expr`,
`timezone`, `dst_strategy`, `overlap`): they change through `update_schedule`,
code declarations, and convergence, not a form on this page. If the cron migration
is missing, the page shows a notice pointing at `taskq migrate up`.

Run-now (`POST /schedules/{id}/run`, the "Run now" button) resolves the payload and
enqueues one immediate job. It builds that fire from the same projection the tick uses,
so the operator-stored `actor_config.max_pending` cap is honored exactly: a fire refused
by the cap redirects back with the reason instead of landing a job past the operator's
drain, and there is no bypass of that cap. The stored `default_priority` and `actor_tags`
apply to every run-now fire, registry or not; the declaration supplies them only while
those columns are NULL. When the admin process is wired with the actor registry
(`create_router(..., actor_fire_policies=...)`), the fire also carries the
declaration's `start_to_close` and `schedule_to_close_interval`, stamps
`metadata["singleton"]`, and redirects naming a live singleton collision. A
registry-less host cannot know the code declaration, so its run-now fires carry no
declared timeouts and no singleton stamp. A backend-enabled router without
`actor_fire_policies` announces that gap at startup
(`admin-ui-no-actor-fire-policies`); a supplied mapping that omits the actor, or legacy
manual wiring the factory could not inspect, discloses it on the actor's first run-now.

Run-now bypasses the schedule's `overlap="skip"` check for its own immediate fire
because it is an explicit operator action. The job does carry the schedule's
`cron_schedule_id`, the same key the tick stamps, so while it remains `pending`,
`scheduled`, or `running` it blocks later scheduled ticks under `overlap="skip"` until
it reaches a terminal state. Run-now never advances `next_fire_at` itself; the
ordinary tick owns every later advance.

!!! note "Run-now is an admin surface; the CLI has no schedule commands"
    The `taskq` CLI carries no schedule family (no list, no run-now). Schedules are
    declared in code, observed on the admin schedules page, and fired by the leader's
    tick. Run-now lives at `POST /schedules/{id}/run` and the button. A CLI-side
    scenario therefore waits out the tick or points an HTTP client at the endpoint.

## See also

- [Actors](actors.md): `@actor` decorator reference
- [Workers](workers.md): maintenance leader, cron loop, sweep loops
- [Sweep Patterns](sweeps.md): page, fan-out, and recurse chains, idempotency by
  role, and when a sweep cannot chain
- [Configuration](configuration.md): `TASKQ_CRON_CATCH_UP_WINDOW`,
  `TASKQ_CRON_AUTO_DISABLE_THRESHOLD`, and other settings
- [Admin UI](admin-ui.md): the schedules page
- [CLI reference](../api-reference/cli.md): the `taskq` command reference
