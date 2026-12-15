# Cron Scheduling

TaskQ provides built-in cron scheduling for periodic job execution. Declare schedules with
the `cron(...)` function, and the worker's maintenance leader fires them at their declared
cadence. Schedules are persisted in the `cron_schedules` table and auto-discovered at worker
startup.

---

## How cron works

1. You declare a schedule with `cron(expression, actor_name, ...)` at module import time.
2. The `cron()` function validates the expression and auto-registers the spec via
   `register_cron()`.
3. At worker startup, the bootstrap iterates registered specs: by default
   (`definition_owner="operator"`) it calls `create_schedule()` (create-only,
   skip-on-conflict, warning on drift), while specs opting into
   `definition_owner="code"` call `converge_schedule()` to atomically update
   their definition columns on conflict.
4. The elected maintenance leader runs a `_cron_loop` that checks `cron_schedules.next_fire_at`
   and enqueues a job for each due schedule.
5. After firing, the leader computes the next fire time and updates `next_fire_at`.

The cron loop runs inside the maintenance leader's `TaskGroup` alongside the scheduled-wake
loop, sweep loops, and prune/archive loops. It ticks once a second inside a short
transaction, and a tick opens with **one** statement: the schema's cron advisory try-lock
(a materialized CTE, so it is taken exactly once and before the read), the planning clock,
and the due read gated on the lock verdict; the idle tick, by far the commonest, costs
`BEGIN`, that statement, `COMMIT` (one data statement; the due bound stays an index
condition). A leader that loses the try-lock during a handover
reads nothing and records `taskq.cron.lock_contention`.

---

## The `cron()` function

```python
from taskq import cron

# Fire every day at 03:00 UTC
cron("0 3 * * *", "daily_report")

# Fire every 15 minutes with a static payload
cron("*/15 * * * *", "health_check", static_payload={"endpoint": "/api/health"})

# Fire every Monday at 09:00 America/New_York
cron("0 9 * * 1", "weekly_summary", timezone="America/New_York")

# Fire every 30 seconds: the optional 6th field is seconds, appended after
# the standard 5-field expression, so */30 must be placed last for sub-minute
# intervals.
cron("* * * * * */30", "ticker")
```

### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `expression` | `str` | required | Standard 5-field cron expression (`minute hour day month day_of_week`), validated via `croniter.is_valid()`. An optional 6th field is also supported, appended **after** the standard 5 as a seconds field (e.g. `"* * * * * */30"` fires every 30 seconds); this is `croniter`'s non-standard extension, not a leading seconds field. For sub-minute intervals, place the step in the 6th field; `*/30` in the first (minute) field fires every second during minutes 0 and 30, not every 30 seconds. Calendar rules are croniter's: day-of-month and day-of-week combine with OR (a `0 0 1 * 1` schedule fires on the 1st of the month *and* on Mondays); `L` in the day-of-month field means the last day of the month; a day-of-month with no such day in a month (e.g. the 31st in April, the 29th of February in a non-leap year) is skipped, never clamped. |
| `actor` | `str` | required | Name of the actor to enqueue. Must match a registered `ActorRef.name`. |
| `payload_factory` | `str \| None` | `None` | Dotted path to a callable that returns the payload `dict` or `BaseModel`. Bounded by `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` (default 5s). |
| `static_payload` | `dict[str, object] \| None` | `None` | Fixed payload dict included with every fire. Mutually exclusive with `payload_factory`. |
| `name` | `str` | `""` | Schedule discriminator. When multiple schedules target the same actor (per-property scheduling), each must have a distinct `name`. Combined with `actor` to form the unique constraint `(actor, name)`. Defaults to `""` (empty string) which is treated as the single (legacy) schedule for that actor. See [Per-property schedules](#per-property-schedules). |
| `identity_key` | `str \| None` | `None` | Opaque identity key passed through to `enqueue()` on every fire. Enables an ad-hoc single `enqueue()` with the same `identity_key` to dedup against a recent cron fire via the actor's `unique_for`; the cron tick's bulk dispatch does not dedup in the reverse direction. See [Per-property schedules](#per-property-schedules). |
| `timezone` | `str` | `"UTC"` | IANA timezone name (e.g. `"America/New_York"`). Controls when the cron expression fires. |
| `dst_strategy` | `"skip" \| "firstof" \| "allof"` | `"skip"` | How DST gaps and overlaps are handled; see [DST strategies](#dst-strategies). |
| `enabled` | `bool` | `True` | Whether the schedule is active at registration time. |
| `definition_owner` | `CronDefinitionOwner` (`"operator" \| "code"`) | `"operator"` | Controls whether worker startup leaves existing schedule definitions untouched (`"operator"`, create-only) or converges them to match code (`"code"`). Orthogonal to lifecycle `owner` (`CronScheduleOwner`, `"code" \| "operator"`). |

`cron()` raises `ValueError` on invalid cron expressions, invalid timezones, invalid DST
strategies, invalid `definition_owner`, or when both `payload_factory` and `static_payload`
are provided.

---

## Payload resolution

Each fire resolves the payload through one of two mechanisms:

### Static payload

Pass `static_payload={"key": "value"}` to include a fixed dict with every fire:

```python no-exec — not executed: fragment, names bound by an earlier fence
cron(
    "0 * * * *",
    "hourly_sync",
    static_payload={"source": "internal", "batch_size": 100},
)
```

### Payload factory

Pass `payload_factory="module.path.to_callable"` for dynamic payloads. The factory is
resolved via `importlib.import_module` + `getattr` and cached.

A coroutine factory is called on the event loop and awaited there. Any other callable may
block, so it runs on an executor reserved for payload factories, never the pool sync
actor bodies run on, so a busy fleet of actors cannot stall a schedule tick and a factory
that never returns cannot consume the worker's actor execution capacity. A sync factory
must therefore be thread-safe and must not require the event loop.

Both phases are bounded by `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` (default 5 seconds),
clamped to stay inside what remains of the tick's own deadline so a hung factory takes a
named per-schedule failure rather than cancelling the whole tick. Factory waits are
funded from the tick's remaining budget, so a batch of simultaneously-due hung factories
cannot overrun it: when no fundable grant remains (the budget is spent, or the leftover
is below the minimum fundable grant), a factory-backed schedule is **deferred** rather
than struck. See [Tick budget and deferral](#tick-budget-and-deferral) below for the
boundary, the retry semantics, and the fairness lever.

```python no-exec — not executed: fragment, names bound by an earlier fence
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

The factory may return a `dict` (used as-is) or a `BaseModel` (converted via `.model_dump()`).
Any other return type raises `TypeError`.

### Tick budget and deferral

One cron tick plans its due batch inside a single deadline: the leader's
`asyncio.timeout(TASKQ_DISPATCHER_COMMAND_TIMEOUT)` (default 5 seconds). The last 10% of
that deadline is a write reserve the factory path may not spend, so the **funded factory
budget** is 90% of the whole-tick deadline (4.5 seconds at defaults). Each factory's
granted deadline is `min(TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT, what remains of the funded
budget)`, tracked by actual elapsed time, so a batch's factory waits can never sum past
the whole-tick deadline, however many schedules are due.

A factory is only **called** when the remaining funded budget can fund at least a
**minimum fundable grant**: `min(TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT, a quarter of the
funded budget)` (1.125 seconds at defaults). A smaller leftover funds no call;
schedule is **deferred**, and the boundary is deliberate and crisp:

- a factory that **ran** and outlived its granted deadline takes a strike
  (`last_fire_error` names the factory and the effective deadline), its own evidence,
  the path to auto-disable;
- a factory the tick **could not fund a grant for** (the budget is spent, or the
  leftover is below the minimum fundable grant) is deferred with no strike. The
  factory never ran, so there is no evidence against the schedule; striking it anyway
  let one hung factory march every healthy factory-backed schedule behind it to
  auto-disable in lockstep (the lockstep auto-disable bug), and granting the leftover as a micro-grant marched
  them just as surely behind a *slow-successful* monopolizer (the manufactured-strike bug): a factory called
  under a ~0.08s grant it cannot fit is cut by `wait_for` into a plain timeout:
  manufactured strike. A micro-grant is a lottery ticket, not a budget; the floor makes
  the outcome deterministic and strike-free.

The floor is a REFUSAL threshold, not a guaranteed minimum: a granted wait never exceeds
the remaining budget, so hung batches still cannot sum past the whole-tick deadline;
the floor only shrinks the set of granted waits. Under a tight
`TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` (below a quarter of the funded budget) the rule
reads "call a factory only with its full declared budget": no partial grants below what
the operator declared adequate. The floor also cannot make every granted call succeed:
a leftover in the band between the floor and a peer's actual factory time still grants a
partial call that can time out and strike, inherent to any floor below the funded
budget. That band is only reachable when the peer's factory needs more than a quarter of
the tick's funded budget, which this guide already classes as mis-scaled (work slower
than a fraction of a tick belongs in the job the schedule enqueues); the remedy is the
lever below: tighten `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` below the funded budget, and
such a factory's timeouts become the strike-and-drain path.

The same honesty applies one window wider: a sparse expression whose catch-up window
lapses re-anchors to the next **real** occurrence and consumes it as the immediate fire,
so a monthly schedule's phase can shift — `0 0 31 * *` can fire its October 31st
occurrence weeks early as the catch-up, with December 31st the next scheduled fire.

The dropped-slot count is computed by walking the schedule forward one occurrence at a
time from the owed slot to the re-anchored one, so its cost is the backlog's depth — and
a fleet that was down for weeks leaves a fine-grained schedule (`* * * * * */5`) owing
hundreds of thousands of slots. The walk is therefore bounded by a slice of the tick's
own deadline: a backlog deeper than the budget's reach still fires and re-anchors in one
tick (a walk that outlived the deadline would cancel the tick, roll it back, and re-walk
the same backlog every second — a fleet-wide cron livelock), but its count is a FLOOR,
flagged `skipped_slots_partial=true` on the `cron missed slots skipped` warning, the
`cron fired` line and the fire span. Every consumer tolerates the floor: the runaway
predicate compares the depth against the cron period, and a backlog that deep is past any
period.

A deferred schedule advances `next_fire_at` by one leader tick (~1 second): a retry,
NOT a skip to the next cron slot, because the owed slot is still perfectly landable;
only its funding was missing. How long the retry lasts depends entirely on the
monopolizer's shape, and the two shapes are NOT symmetric:

- a **failing** monopolizer (its factory hangs or raises) strikes every tick, stays
  un-advanced at the front of the `next_fire_at` order, and is auto-disabled after
  `TASKQ_CRON_AUTO_DISABLE_THRESHOLD` ticks (3 by default): the budget frees and every
  deferred schedule fires, bounded, self-rescuing;
- a **slow-successful** monopolizer (its factory fits its grant every tick) never
  strikes and never auto-disables. At cadences at or below the tick, or for the
  duration of a catch-up crawl, it re-appears at the front of every tick's order and
  re-consumes the budget, its peers defer **indefinitely**: delayed, never struck,
  never disabled, their owed slots kept alive by the retry advance and the catch-up
  window, but not self-rescuing.

That second shape is what the observability exists to expose: every deferral emits the
`cron-fire-budget-deferred` log event (INFO, with `schedule_id`) and counts the
`taskq.cron.budget_deferrals` counter under the schedule's actor. A deferral or two is
catch-up draining in tick-sized batches; a **sustained** rate means one schedule is
monopolizing the tick budget; resolve it with the knobs, not a restart:

1. **Tighten `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` below the monopolizing factory's real
   duration.** That factory then outruns its granted deadline, takes the strike it has
   earned, and auto-disables after the threshold, freeing its peers. This is the
   fairness lever: an operator-chosen ceiling is an explicit decision, and the strike
   path is exactly where a too-slow factory belongs.
2. **Or raise `TASKQ_DISPATCHER_COMMAND_TIMEOUT`**, so the funded budget (and with it the
   minimum fundable grant) fits the monopolizer *plus* a fundable grant for its peers,
   they then fire in the same tick. Mind the watchdog interplay documented on that
   setting before widening it.
3. Or fix the factory: payload factories run inside the leader's tick, holding the cron
   advisory lock for the whole planning batch; work slower than a fraction of a tick
   belongs in the job the schedule enqueues, not in the payload build.

The per-factory grant is intentionally NOT capped at any hardcoded fraction of the tick
deadline: any baked-in ceiling below `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` would strike
factories that legitimately need more than the ceiling (a timeout on a factory that
*ran* must stay a strike, or genuinely-hung factories would never reach auto-disable),
silently re-imposing the manufactured-strike harm on slow-but-healthy schedules and
making the timeout knob unable to grant what it promises. First-come funding, the
minimum fundable grant, and deferral keep every never-funded schedule strike-free,
and the operator-held `TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT` is the lever when
first-come turns into monopoly.

---

## DST strategies

When a cron expression fires at a time that falls in a DST gap (spring-forward) or overlap
(fall-back), the `dst_strategy` controls behaviour:

| Strategy | Gaps (spring-forward) | Overlaps (fall-back) |
|---|---|---|
| `"skip"` (default) | A match inside the gap fires once at the gap's end | Use the first (earlier) occurrence |
| `"firstof"` | Same as `skip` | Explicitly select the earlier wall-clock time |
| `"allof"` | Same as `skip` (a gap has no fold pair: one fire) | Fire at **both** occurrences (enqueue two jobs) |

A gap match is *delayed*, not skipped: a daily `30 2 * * *` schedule in a zone
whose 02:00→03:00 spring-forward makes 02:30 nonexistent still fires that day,
at 03:00 (the gap's end). Matches after the gap are unaffected; a minutely
schedule's gap minutes collapse to the single fire at the gap's end. For UTC
schedules, DST handling is irrelevant and `"skip"` is always used.

### When a fire lands inside a repeated hour

A schedule's `next_fire_at` can end up ON an occurrence of a repeated hour, most commonly
after a leader outage spanning the fall-back, or a manual edit. The strategies answer this
consistently with their meaning above:

- `"skip"` and `"firstof"` treat the repeated hour as **one slot at the earlier occurrence**.
  Firing that occurrence consumes the slot, so the next fire is the following match; nothing
  is owed.
- `"allof"` still owes the **later pass**. The tick that fires the last earlier-pass match
  advances `next_fire_at` to the next occurrence the schedule still owes: for a range with
  one match that is the fired slot's own later occurrence; for a range with several it is
  the later pass's first match. Any occurrence that already has a queued job (a tick firing
  an earlier-pass match pre-schedules the next match's later occurrence) is skipped past,
  however many are queued in a row, so every occurrence of the repeated range is delivered
  exactly once, either by its pre-scheduled job or by the schedule's own later tick, never both.

Singleton-flagged actors are the sequential case: nothing is ever pre-scheduled for them, so
the schedule's own ticks deliver the later pass one occurrence at a time, each exactly once.

Before this behaviour was fixed, an `"allof"` schedule whose `next_fire_at` landed on the
earlier occurrence jumped straight to the following year: the naive wall-clock walk cannot
distinguish the two occurrences, so the later one was silently lost; reachable after any
leader outage spanning a fall-back.

```python no-exec — not executed: fragment, names bound by an earlier fence
# Fire at 02:30 every day in a timezone with DST transitions.
# "allof" means the job fires twice during fall-back overlap.
cron("30 2 * * *", "dst_aware_job", timezone="Europe/Amsterdam", dst_strategy="allof")
```

---

## Per-property schedules

By default, each actor has at most one cron schedule: the `cron_schedules`
table's uniqueness key is `(actor, name)`, so with `name` left at its `""` default a
second schedule for the same actor collides. The `name` and `identity_key`
parameters extend this to support **multiple schedules per actor**, each
targeting a different logical entity (a "property").

### `name`: multiple schedules per actor

The unique constraint is `(actor, name)`, not just `actor`. When `name` is
`""` (the default) the schedule is the single legacy schedule for that
actor. Pass a distinct `name` to create additional schedules for the same
actor:

```python
from taskq import cron

# Daily report for each tenant: one schedule per tenant, same actor.
cron("0 3 * * *", "daily_report", name="tenant:acme")
cron("0 4 * * *", "daily_report", name="tenant:globex")
cron("0 5 * * *", "daily_report", name="tenant:initech")
```

Each schedule fires the `daily_report` actor independently with its own
`next_fire_at`, `consecutive_failures`, and `enabled` state. Disabling one
schedule (via `handle.disable()`) does not affect the others.

### `identity_key`: on-demand dedup against cron fires

The `identity_key` parameter is passed through to `enqueue()` on every cron
fire. When the actor has `unique_for` configured, an ad-hoc on-demand enqueue
for the same logical entity can dedup against a recent cron-fired job:

```python no-exec — not executed: fragment, names bound by an earlier fence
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

If an operator triggers an on-demand sync via:

```python no-exec — not executed: fragment, names bound by an earlier fence
await client.enqueue(
    sync_tenant,
    TenantPayload(tenant_id="acme"),
    identity_key="tenant:acme",
)
```

…the `unique_for` window deduplicates: if the cron already fired within the
last 6 hours, the on-demand enqueue returns the existing job handle with
`was_existing=True` rather than creating a duplicate. Note the direction: the dedup runs in
the on-demand enqueue's `unique_for` preflight, a single-enqueue mechanism — the cron tick is
a bulk dispatch and does not run that preflight, so a fire never dedups against a recent
on-demand job (or against an earlier fire); it is always the on-demand enqueue that dedups
against the recent cron-fired row. See
[`unique_for` deduplication](actors.md#unique_for-deduplication) and
[Jobs & Clients: enqueue evaluation order](jobs-clients.md#enqueue-evaluation-order).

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

---

## Schedule management

### `CronScheduleSpec`

The `cron()` function returns a `CronScheduleSpec`, an immutable dataclass that describes
the schedule. It is registered in the module-level registry at call time.

```python
from taskq import CronScheduleSpec

spec = CronScheduleSpec(
    actor="daily_report",
    cron_expr="0 3 * * *",
    timezone="UTC",
    enabled=True,
)
```

`CronScheduleSpec` fields mirror the `cron()` parameters above, including
`name` and `identity_key` for per-property scheduling.

### `ScheduleHandle`

When a schedule is created in the database, a `ScheduleHandle` is returned by
`JobsClient` methods. The handle provides async methods for runtime management:

```python no-exec — not executed: fragment, names bound by an earlier fence
schedules = await client.list_schedules()
# Find the schedule by actor name or inspect schedule_id
handle = await client.create_schedule("daily_report", "0 3 * * *")

await handle.disable()  # set enabled=False, stamps disabled_by='operator' (a deliberate disable; a restart never reverts it)
# set enabled=True (resets consecutive_failures, clears last_fire_error and disabled_by)
await handle.enable()
await handle.delete()  # remove the schedule row
```

### Disable and delete versus an in-flight tick

A disable (or delete) takes effect for every tick that STARTS after it commits. A
tick that is already in flight - it selected the schedule as due and planned the
fire inside its transaction - may still land the fire it planned, exactly once.
The failure arm of that race is guarded (a schedule disabled mid-tick takes no
strike and has no error stamped), but the enqueue and the success advance cannot
carry the same guard: guarding the advance while the job is already enqueued
would strand the delivered slot behind an un-advanced `next_fire_at`, and
re-enabling would then re-deliver the fired slot a second time. So the two
writes agree instead: the planned fire lands once, the disable survives (the
success advance touches no `enabled` column), the row records the fire that
happened and moves past the delivered slot, and re-enabling does not re-deliver.
A delete behaves the same: the in-flight fire lands, the deletion survives (no
success advance can resurrect the row), and the delivered job carries the
schedule id in its `cron_schedule_id` provenance metadata.

### Manual registration

You can register schedules programmatically without the decorator:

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

`register_cron()` validates the cron expression at call time. The registry is a plain list;
deduplication is the caller's responsibility. The database `(actor, name)` unique constraint
prevents duplicate schedules from persisting at startup. When `name` is `""` (the default),
at most one schedule per actor is allowed, the legacy single-schedule behaviour.

### Auto-discovery at startup and definition convergence

At worker startup, the bootstrap iterates `get_registered_crons()` and handles
each spec according to its `definition_owner` (orthogonal to lifecycle `owner`
in [Schedule ownership](#schedule-ownership)):

| `definition_owner` | `owner` | Boot registration behaviour |
|---|---|---|
| `"operator"` (default) | `"code"` (default) | Create-only (`create_schedule`), skip-on-conflict with `cron-schedule-drift` warning; reverts `'auto'` disables when `spec.enabled=True` |
| `"code"` | `"code"` | Converges stored definition (`converge_schedule`); preserves `enabled`, `disabled_by`, failure counters, and unrelated metadata; then reverts `'auto'` disables when `spec.enabled=True` |
| `"code"` | `"operator"` | Converges stored definition (`converge_schedule`); never reverts `enabled` or `disabled_by` |
| `"operator"` | `"operator"` | Create-only (`create_schedule`) with drift warning; never reverts `enabled` or `disabled_by` |

Note: `owner="operator"` rows in the matrix above are registered via `CronScheduleSpec(..., owner="operator")` + `register_cron()`, since `cron(...)` always declares `owner="code"`.

When `definition_owner="code"`:

- Fresh inserts emit `cron-schedule-registered`; updates to an existing
  `(actor, name)` row emit `cron-schedule-converged` and skip drift warnings.
- Only definition columns are updated (`cron_expr`, `timezone`, `dst_strategy`,
  `payload_factory`, `identity_key`, and the `'static_payload'` key inside
  `metadata`). Unrelated `metadata` keys are preserved; switching from
  `static_payload` to `payload_factory` strips only `'static_payload'`.
- `next_fire_at` is recomputed **only** when `cron_expr`, `timezone`, or
  `dst_strategy` actually changed. Unchanged restarts and payload- or
  identity-only edits preserve the exact stored `next_fire_at`.
- `enabled`, `disabled_by`, `last_fired_at`, `last_fire_error`, and
  `consecutive_failures` are never modified by convergence itself. When a
  `definition_owner="code"` declaration specifies `enabled=False` and converges
  an already-enabled row, the row stays enabled and worker startup emits a
  `cron-schedule-converged-remains-enabled` warning directing operators to call
  `update_schedule(schedule_id, enabled=False)` (or `handle.disable()`) if they
  intended to stop firing.
- **Mixed-version rolling deploys:** convergence runs at worker boot only
  (leader takeover runs auto-disable recovery only). During a rolling deploy
  where old and new pods carry different `definition_owner="code"`
  declarations for the same `(actor, name)`, **the last booting declaration
  wins** until the roll finishes.

### Client schedule CRUD, convergence, and bulk lifecycle operations

Application code managing dynamic or operator schedules through `TaskQ` or
`JobsClient` has the full schedule surface:

- **`create_schedule(..., owner="operator")`**: both `TaskQ.create_schedule`
  and `JobsClient.create_schedule` accept `owner` (`"operator"` by default, or
  `"code"`).
- **`update_schedule(schedule_id, *, cron_expr=..., timezone=..., dst_strategy=..., ...)`**:
  updates any subset of `cron_expr`, `timezone`, `dst_strategy`, `enabled`,
  `payload_factory`, `static_payload`, or `clear_payload_factory`. When any
  timing column is passed, the backend locks the row (`FOR UPDATE`), reads its
  authoritative clock (`clock_timestamp()` on PostgreSQL), and recomputes
  `next_fire_at` only when the effective `(cron_expr, timezone, dst_strategy)`
  tuple actually changed — idempotent same-value updates preserve the stored
  `next_fire_at`.
- **`converge_schedule(...) -> ScheduleConvergenceResult`**: public
  definition-only atomic insert-or-update by `(actor, name)`, returning
  `ScheduleConvergenceResult(schedule, created)`. It never implicitly flips
  `enabled` or `disabled_by` on an existing row.
- **`get_schedule_by_name(actor, name="") -> ScheduleRecord | None`** and
  **`delete_schedule_by_name(actor, name="") -> bool`**: the by-key pair.
  `(actor, name)` is the schedule's unique key, so each is one indexed
  statement instead of a `list_schedules(actor=...)` scan filtered in Python.
  `get_schedule_by_name` returns the stored row or `None`;
  `delete_schedule_by_name` returns whether a row was deleted, so a repeated
  call reports `False` rather than raising. `name=""` is the canonical
  default schedule name, not a wildcard. Both accept a `str` or an `ActorRef`,
  reject a non-string actor/name with `TypeError` and a blank actor or a
  whitespace-only or NUL-containing name with `ValueError`, all before any
  read or delete is issued.
- **`disable_schedules_for_actors(actors, *, batch_size=200)`** and
  **`recover_auto_disabled_schedules(actors, *, names=None, batch_size=200)`**: symmetric,
  bounded keyset-draining bulk operations for feature-flagged or disabled
  integration lanes. `batch_size` (must be a positive integer `>= 1`, rejecting
  `bool`) caps rows per committed transaction; bare `str`/`bytes` or non-string
  collection items raise `TypeError` and NUL bytes raise `ValueError`.
  `disable_schedules_for_actors` flips currently-enabled
  schedules for the given actors to `enabled=False, disabled_by='auto',
  consecutive_failures=0, last_fire_error=NULL` (keeping bulk teardowns cleanly
  distinguishable from failure-count auto-disables) without
  overwriting existing `disabled_by='operator'` rows. Writing `'auto'` is
  **intentional for feature-flagged / disabled integration lanes**: when the
  lane is later re-enabled and deployed with a code-owned declaration
  (`owner="code", enabled=True`), worker startup (`_register_cron_schedules`)
  and leader takeover (`revert_stale_auto_disables`) automatically recover it,
  while dynamic/undeclared schedules recover via
  `recover_auto_disabled_schedules(...)`. `recover_auto_disabled_schedules`
  flips only `enabled=False AND disabled_by='auto'` schedules (optionally
  scoped by `names`) back to `enabled=True, disabled_by=NULL,
  consecutive_failures=0, last_fire_error=NULL`, preserving `next_fire_at`,
  `disabled_by='operator'`, and `disabled_by IS NULL`. Because `next_fire_at`
  is preserved, recovered schedules whose stored `next_fire_at` still falls
  inside `TASKQ_CRON_CATCH_UP_WINDOW` will fire on the next cron tick, while
  older misses skip forward past the window. Each batch commits
  independently in one forward-only keyset pass over `cron_schedules.id`
  (concurrently newly eligible rows behind the cursor are handled by a rerun);
  if a later batch fails or times out, earlier batches remain
  committed, a structured `schedule-bulk-drain-aborted` warning records the
  committed count, batch timing, and exception detail (and timeout aborts
  increment `taskq.schedule.bulk_drain_timeouts` labeled by `operation`; see
  [Schedule Bulk-Drain Timeouts](runbooks.md#schedule-bulk-drain-timeouts)), and
  re-running the call converges idempotently.

  **Important:** Because worker boot (`_register_cron_schedules`) and leader
  takeover (`revert_stale_auto_disables`) automatically recover
  `disabled_by='auto'` rows matching a live `owner="code", enabled=True`
  declaration, `disable_schedules_for_actors` is **NOT** a durable incident
  pause for a still-declared live lane. For a durable operator pause that
  survives worker restarts and leader takeovers, call
  `update_schedule(schedule_id, enabled=False)` (which stamps
  `disabled_by='operator'`).

```python no-exec — not executed: fragment, names bound by an earlier fence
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

# Read or remove one schedule by its (actor, name) key, without listing the
# actor's other schedules. delete reports whether a row went, so a re-run is
# a no-op rather than an error.
schedule = await client.get_schedule_by_name("sync_tenant", name="tenant:acme")
removed = await client.delete_schedule_by_name("sync_tenant", name="tenant:acme")

# Tear down an undeclared / feature-flagged integration lane without touching operator disables,
# then recover dynamic rows explicitly (code-owned owner="code", enabled=True lanes also recover
# automatically at worker boot / leader takeover once re-declared)
disabled = await client.disable_schedules_for_actors(["sync_tenant"])
recovered = await client.recover_auto_disabled_schedules(["sync_tenant"])
single = await client.recover_auto_disabled_schedules(["sync_tenant"], names=["tenant:acme"])
```

The three recovery paths remain deliberately distinct:

1. **Deliberate operator enable** (`handle.enable()` / `update_schedule(..., enabled=True)`):
   re-enables any schedule regardless of `disabled_by`.
2. **Public bulk recovery** (`recover_auto_disabled_schedules`): re-enables only
   explicit `disabled_by='auto'` rows (such as dynamic/undeclared lanes torn
   down with `disable_schedules_for_actors` or failure-count auto-disables);
   never touches `disabled_by='operator'` or `disabled_by IS NULL`.
3. **Worker boot / takeover recovery** (`_register_cron_schedules` /
   `revert_stale_auto_disables`, for code-declared `owner="code", enabled=True`
   schedules): automatically re-enables `disabled_by='auto'` rows (including
   those marked by `disable_schedules_for_actors` when a feature-flagged lane
   is re-enabled and deployed) plus the mixed-version unmarked failure
   fingerprint described in [Schedule ownership](#schedule-ownership).

### Pruning orphaned schedules after a rename or actor retirement

Registration converges the schedules your code declares; it never deletes the
row of a schedule you renamed or removed, or of an actor you retired. The tick
fires straight from `cron_schedules`, so that row keeps enqueuing jobs through
its stored `payload_factory` (or, once the factory is gone, keeps erroring into
`disabled_by='auto'`) and keeps appearing in `list_schedules`. Deleting it at
worker boot would be unsafe during a rolling deploy — an old pod restarting
mid-roll would delete a schedule the new release just added — so pruning is an
explicit operation you run **after** the rollout completes.

```python no-exec — not executed: fragment, `client` is bound by an earlier fence
# Deployment pipeline, after all workers are on the new code:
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

- `specs` is your **complete current keep-set**, not a delta. Each entry is a
  `CronScheduleSpec` or an `(actor, name)` tuple; `name=""` is the canonical
  default schedule name and is a valid keep key. Only `(actor, name)` is read
  from each `CronScheduleSpec` — both default `definition_owner="operator"`
  specs (including the output of `get_registered_crons()`) and
  `definition_owner="code"` specs work identically. Definition convergence is
  separate and happens at worker boot for `definition_owner="code"`.
- **Keep-set membership is authoritative for `owned_actors`:** any stored
  schedule on an actor in `owned_actors` whose `(actor, name)` is not in
  `specs` — including ad-hoc operator-created rows on that actor — is deleted.
  `removed_actors` are retired actors; every stored row for them is deleted,
  `name=""` included. Rows of actors in neither collection are never
  candidates. To protect ad-hoc operator-created rows on an actor, either omit
  that actor from `owned_actors` or include their `(actor, name)` pairs in
  `specs`.
- **Anti-empty-registry guard:** every `owned_actors` entry must have at least
  one declared `(actor, name)` pair. A forgotten or empty `specs` therefore
  fails with `ValueError` instead of wiping the actor — if you do want to delete
  everything for an actor, name it in `removed_actors`.
- Every `removed_actors` entry must declare nothing (`ValueError` otherwise):
  retiring an actor your code still declares would delete a live schedule.
  `owned_actors` and `removed_actors` must not overlap.
- Backend callers (`PostgresBackend` / `InMemoryBackend`) take
  `prune_orphan_schedules(declared: Collection[tuple[str, str]], *, owned_actors=(), removed_actors=(), batch_size=200)`
  directly. Actor names must be non-blank, schedule names NUL-free and either
  `""` or non-blank; a bare `str`/`bytes` collection raises `TypeError`.
- Returns the exact count of deleted rows. Deletion drains in bounded
  keyset-ordered batches of at most `batch_size` rows, one transaction per
  batch: on a mid-drain failure or timeout the completed batches stay
  committed, so re-running the same call converges idempotently.

Observability: a successful client prune emits the `cron-orphan-schedules-pruned`
INFO event carrying `deleted_count`, `owned_actors`, and `removed_actors` (it
is classified as a happy-path event, so `TASKQ_LOG_EVENTS_LEVEL=warning` or
`off` drops it). A batch aborted by a deadline increments
`taskq.schedule.bulk_drain_timeouts{operation="prune_orphan_schedules"}` and
logs `schedule-bulk-drain-aborted` with the committed row count; see
[Schedule Bulk-Drain Timeouts](runbooks.md#schedule-bulk-drain-timeouts).

---

## Cadence starts work; it does not pace it

A cron cadence is the answer to "how promptly should new work be noticed?" It is not the answer to
"how fast should the work drain?" Conflating the two is the most common cron design error, and it
is invisible because the failing configuration reports success on every fire.

The shape to recognise: a fired actor selects a fixed batch, processes or fans it out, notices
more remains, and returns to wait for the next fire. The batch limit reads like a slice size and
behaves like a rate limiter — throughput is pinned at `batch_size` per period regardless of how
much capacity the fleet has. At 500 rows twice a day, a 10,000-row backlog takes ten days, and if
the population grows faster than 1,000/day it never drains at all. Coverage is also unprovable:
"stopped at the batch limit" and "reached the end" produce the same successful fire.

The fix is not a bigger batch or a tighter cadence. Make the cron a *starter* and let the work
continue itself: the fired job enqueues its own successor with an advanced cursor while a full page
remains, and enqueues nothing when the page is short. Throughput then comes from concurrency and
rate limits, and the schedule only decides how soon a new backlog is picked up. The full pattern,
including the cursor and idempotency rules a self-enqueuing chain requires, is
[sweeps.md](sweeps.md).

Because a chain can then outlive its own cadence, decide overlap deliberately. A cron fire does
**not** check whether the previous fire is still running, and there is no cron-level overlap
setting. The suppression options are set out in
[ops.md — Cron and scheduled workloads](ops.md#cron-and-scheduled-workloads) and
[sweeps.md — Single-flight the chain](sweeps.md#single-flight-the-chain); note the two behaviours
differ — a `singleton=True` collision is a strike-free suppression (the schedule advances to the
next slot and re-evaluates), while *real* consecutive fire failures disable the schedule after
`TASKQ_CRON_AUTO_DISABLE_THRESHOLD` (default 3).

Some passes genuinely must be cron-paced: one whose next query returns the same rows until its
children finish cannot chain, because a successor would re-read an unmoved head and starve the
children it is waiting on. [sweeps.md](sweeps.md#when-a-sweep-legitimately-cannot-chain) gives the
one-question test that separates that case from the throughput bug above.

---

## Failure handling

When a schedule's payload factory raises an exception (import error, `TypeError`, timeout
on its granted deadline, so the factory **ran**), the cron loop:

1. Increments `consecutive_failures` on the schedule row.
2. Records `last_fire_error` with the exception class and message.
3. Computes `next_fire_at` as usual and continues.

A factory the tick's budget could not fund never ran, so it is **deferred**, not failed;
no strike, no error text, `next_fire_at` advances one leader tick (see
[Tick budget and deferral](#tick-budget-and-deferral)). The failure path stays reserved
for genuine defects: evidence a schedule's own factory gave.

After a configurable number of consecutive failures, the schedule is auto-disabled. The
`taskq.cron.consecutive_failures` up-down counter reports the outstanding failure count
per actor: schedules on one actor share one series, and each tick reconciles the series
against the database's own sum of `cron_schedules.consecutive_failures` per actor; read
over the whole table, not just the tick's own batch, so an actor is corrected even when
none of its schedules were due. Enables, disables and deletes performed by any process,
a client, the CLI, the admin UI, therefore self-correct on the next tick with due work,
and the value returns to zero once no schedule is failing. Per-schedule attribution lives
on the `cron fired`, `cron fire failed`, `cron schedule auto-disabled` and
`cron-fire-budget-deferred` log lines and
the `taskq.cron_schedule_id` attribute of the `cron fire` span. Two leader-only
observable gauges track disabled schedules (sampled on the leader's periodic
metrics cadence and immediately on auto-disabling cron ticks, and cleared to
absent on leader demotion): `taskq.cron.disabled_schedules` counts all disabled
rows (`enabled = false`, including failure-count auto-disables, bulk lane
teardowns, operator pauses, and disabled-at-birth rows) for fleet inventory,
while `taskq.cron.failure_disabled_schedules` counts failure-count auto-disables
specifically (`enabled = false AND disabled_by = 'auto' AND last_fire_error IS NOT NULL`)
and drives the shipped `TaskQCronScheduleDisabled` alert without paging on
intentional operator pauses or bulk teardowns.

Failure telemetry is emitted only once the tick's transaction commits, so a strike the
database rolled back leaves no log line, span or metric delta behind, and a connection's
telemetry recovers on its very next tick regardless: the commit gate re-establishes itself
per tick rather than assuming a prior tick's registration survived.

Calling `handle.enable()` resets `consecutive_failures` to 0 and clears `last_fire_error`;
the metric reconciles to match on the next tick with due work, not immediately.

---

## Schedule ownership

`cron_schedules.disabled_by` records **who disabled a schedule** (migration
`01.00.19_02_pre_cron_disabled_by`; the historical `COMMENT ON COLUMN` from that
migration predates `disable_schedules_for_actors`, while `'auto'` now covers both
failure-count auto-disables and bulk lane teardown without requiring a schema
migration), because the two ways a schedule ends up
disabled need opposite treatment at worker restart:

| `disabled_by` | Meaning | At the next worker restart |
|---|---|---|
| `'auto'` | The cron loop's failure-count auto-disable (see [Failure handling](#failure-handling)), or bulk lane teardown via `disable_schedules_for_actors` | **Reverted** for code-owned, code-enabled specs (`owner="code", enabled=True`): the boot or leader takeover is proof the `cron(...)` declaration is live again, so the disable is recovered automatically (dynamic/undeclared schedules stay disabled until `recover_auto_disabled_schedules`) |
| `'operator'` | A deliberate disable: schedule handle `disable()`, the CLI, the admin UI, actor deregistration, or a disabled-at-birth operator schedule (`owner="operator", enabled=False`) | **Never reverted**, whatever owns the spec |
| NULL | Enabled, a code-owned disabled-at-birth row (`owner="code", enabled=False` or `CronScheduleSpec(enabled=False)`), or a row an old pod wrote during a mixed-version deploy (the backfill migration `01.00.19_05` stamped every disabled row that predates it `'operator'`) | Reverted **only** when the row also carries the old failure arm's fingerprint (`consecutive_failures` at or past the threshold, `last_fire_error` set): that is an old pod's auto-disable from the deploy window. Without the fingerprint (either a code-owned disabled-at-birth row or an old pod's operator disable), the row stays disabled; if a booting worker declares `enabled=True` for it, startup emits a `cron-schedule-disabled-unowned` warning naming the schedule and the explicit `update_schedule(schedule_id, enabled=True)` remedy |

Disabled-at-birth provenance follows the same `owner` split on fresh inserts
(`create_schedule` and `converge_schedule`):

- **`enabled=False, owner="operator"`** (the default on `JobsClient` / `TaskQ`
  calls) inserts `disabled_by='operator'` — a durable operator pause that worker
  boot and `recover_auto_disabled_schedules` never revert.
- **`enabled=False, owner="code"`** (including `CronScheduleSpec(enabled=False)`
  and `cron(..., enabled=False)`) inserts `enabled=false, disabled_by=NULL` — an
  unowned disabled row. Flipping a staged declaration from `enabled=False` to
  `enabled=True` in code does **not** auto-enable the stored row (convergence
  preserves `enabled`, and recovery targets only `disabled_by='auto'` or legacy
  failure-fingerprinted rows); worker boot leaves the row disabled and emits a
  `cron-schedule-disabled-unowned` warning directing operators to enable it
  explicitly with `update_schedule(schedule_id, enabled=True)` (or
  `handle.enable()`).

The revert runs at **every** re-declaration of ownership over the cron table:
the boot's registration pass, and each new-release leader's assumption of
leadership. The takeover run exists because during a rolling deploy the
previous release can hold (or win) leadership after every new pod has booted;
its cron tick keeps firing, so its unmarked auto-disable can postdate every
boot pass. The new leader re-applies the same predicates when it inherits the
table (log line `cron-schedule-auto-disable-reverted-at-takeover`), which is
what recovers an old leader's disable without waiting for the next full
restart.

The revert is narrow: it re-enables the row, resets `consecutive_failures` to 0,
clears `last_fire_error` and the marker, and logs
`cron-schedule-auto-disable-reverted`. It fires only when the registering spec
declares `owner="code"` (the default) and `enabled=True`. Why it exists: a
transient partial-database blip (fires fail while the strike writes commit,
realistic during failover or saturation) reaches the auto-disable threshold in
three ticks, and without ownership the schedule would stay disabled forever
until a human noticed. Code re-declaring the schedule is the recovery signal.

The revert cannot oscillate on its own: it runs once per worker boot per
schedule (the registration pass is a startup step) plus once per leadership
assumption, it only matches a row that
is `enabled = false AND disabled_by = 'auto'`, or a NULL-marked row carrying
the old failure arm's fingerprint (`consecutive_failures` at or past the
threshold, `last_fire_error` set -- an old pod's auto-disable from a
mixed-version deploy, whose failure UPDATE cannot name the marker), and it resets
`consecutive_failures` to 0, so re-disabling requires three fresh failing
fires after every revert. A worker that is crash-looping therefore bounds the
`TaskQCronScheduleDisabled` alert (a gauge, not a counter) to at most one
disable/revert cycle per boot per schedule, at the crash loop's own rate and
never faster; each flap reflects the row's real state, and the crash loop
itself is the defect to alert on, not the revert.

`CronScheduleSpec(owner=...)` declares who owns the lifecycle:

* `"code"` (default): the schedule is declared by a `cron(...)` call, and the
  registration pass owns the enable state at startup in the narrow sense above.
* `"operator"`: the schedule is managed by an operator (for example created
  through `JobsClient.create_schedule`). The registration pass never re-enables
  it, even after an auto-disable: an operator who wants it running re-enables it.

Operator intent is never reverted in any configuration; only the `'auto'`
marker is ever cleared by a boot.

---

## Singleton and `max_pending` interaction

Cron fires honor the actor's `singleton` and `max_pending` flags exactly like client
enqueues: every fire carries the same `metadata["singleton"]` stamp (the partial
unique index that enforces one active singleton job per actor keys on exactly that
flag) and the same `max_pending` cap. The projection goes further — every fire, DST
`allof` twins included, inherits the actor's full enqueue contract: the declaration
supplies `priority`, `start_to_close`, and the `kind="indefinite"` budget's
`schedule_to_close_interval` — the same values a client enqueue stamps — while the
stored `actor_config` row is authoritative for the queue, `max_attempts`, retry kind
and curve, and `result_ttl`. Those stored fields are not one undifferentiated
operator's row: they follow the stored-row protocol's three ownership families
([workers.md](workers.md#actorconfig-sync)). The queue assignment is always operator-owned once
seeded; under the default `capacity_owner="operator"`, `max_pending`, `max_concurrent`, and
`result_ttl` are operator-owned once seeded too — a queue move
(`taskq actor-config move-queue`) or an operator-set `result_ttl`
(`taskq actor-config set --result-ttl`) makes fires differ from client enqueues by
exactly that override for as long as it holds. On an actor that declares
`capacity_owner="code"`, `result_ttl` converges from the declaration on every boot,
and so does each cap the declaration sets explicitly (`max_concurrent=N` or
`max_pending=N`, and an explicit `=None` clearing that cap back to uncapped).
Omitting either cap (`max_concurrent` or `max_pending`) preserves whatever cap is
currently stored. `max_attempts` and the retry kind are code-owned and re-synced
from the declaration on every worker boot — a changed literal deploys by code, visible
as `actor-config-retry-contract-change`. The four retry-curve columns (`retry_base`,
`retry_cap`, `retry_backoff`, `retry_jitter`) are seeded at first registration only,
with neither a boot re-sync nor a CLI tuning surface. A schedule whose actor is blocked is
**suppressed**, not failed:

- A singleton actor with an active job suppresses the slot. Watch for the
  `singleton-collision` log event with `detection_path="cron_tick_preflight"`;
  same event shape the enqueue path emits, with `schedule_id` and `worker_id` added
  for cron attribution.
- An actor whose `pending + scheduled` count is at its `max_pending` cap suppresses
  the slot. Watch for the `max-pending-exceeded` log event and the
  `taskq.backpressure.errors` counter with `kind="max_pending"`: the same counter
  the enqueue path records.

A suppressed slot advances `next_fire_at` and nothing else: no `last_fired_at` stamp
(nothing fired), no `last_fire_error` write, and no `consecutive_failures` change in
either direction. Suppression says nothing about the schedule's health: the actor is
merely busy, so it must neither punish nor amnesty. The classification
is essential to the invariant: a collision routed into the failure path instead would strike the
schedule, and three consecutive collisions (the default
`TASKQ_CRON_AUTO_DISABLE_THRESHOLD`) would permanently auto-disable a healthy, busy
actor's own schedule. The failure path stays reserved for genuine defects: payload
factory errors, missing `actor_config` rows, and the like.

A budget-deferred slot (see [Tick budget and deferral](#tick-budget-and-deferral))
shares this bucket and this accounting; its factory was never called, so there is
nothing to punish it for, but advances differently: one leader tick of retry instead
of the next cron slot. A policy-suppressed slot is genuinely unlandable while the
blocker holds, so retrying it would hot-loop against the blocker; a budget-deferred
slot is perfectly landable, only its funding was missing, so it retries on the very
next tick and never loses the owed slot. The `cron-fire-budget-deferred` log event
(same `schedule_id`/`worker_id` attribution, INFO level) and the
`taskq.cron.budget_deferrals` counter (actor label) are its observability trail:
unlike a policy suppression, a budget deferral has no self-rescuing drain when the
monopolizer is slow-but-successful, so the sustained rate is the operator signal.

Suppression is re-evaluated on every tick and is never sticky: once the blocker goes
terminal or pending capacity frees up, the next due tick fires normally, and the fire
itself carries the singleton flag (so it becomes the next blocker; the guarantee is
held by the schedule's own fires, not by the client alone).

---

## Admin UI

The admin UI provides a schedules page at `/admin/schedules` that lists all cron schedules
ordered by `next_fire_at`, showing the actor, expression, timezone, enabled status, and next
fire time. If the cron migration has not been applied, the page shows a notice directing the
operator to run `taskq migrate up`.

Run-now (`POST /schedules/{id}/run`, "Run now" on the schedules page) resolves the
schedule's payload and enqueues one immediate job for its actor. It builds that fire from
the same shared projection the tick uses: the operator-stored `actor_config.max_pending`
cap is honored exactly like the tick and the client enqueue path — a fire refused by the cap
redirects back with the reason instead of landing a job past the operator's own drain. The
stored cap is the same value every fire path reads, so a stale or orphaned config row (an
actor deleted without its `actor_config` row, a cap left at 0) refuses run-now exactly as it
refuses the tick and every client enqueue; the remedy is the config row itself, there is no
run-now bypass. When the admin process is wired with the actor registry
(`create_router(..., actor_fire_policies=...)`, the same mapping the tick gets), the fire
carries the declaration's `priority`, `start_to_close`, and
`schedule_to_close_interval`, stamps `metadata["singleton"]` like every other fire, and a
collision with a live singleton job redirects naming it. The registry-less residual: a
backend-enabled host that passes no mapping (an embedded mount, or the standalone
`taskq ui serve` process, which mounts a backend whenever admin actions are enabled and loads
no actor registry) cannot know the code declaration, so its
run-now fires use the stored row alone: no priority, no declared timeouts, and no singleton
stamp (such a fire can run alongside an active singleton blocker; see
[admin-ui.md](admin-ui.md#post-adminschedulesschedule_idrun)). A router whose Backend was
passed to `create_router` announces the gap at startup
(`admin-ui-no-actor-fire-policies`); legacy manual `app.state.backend` wiring discloses it
on the actor's first run-now instead. An actor capped only by its
registry literal (no stored `actor_config.max_pending`) is likewise invisible to a
registry-less admin process; the tick and client paths enforce that literal. Run-now never
advances `next_fire_at` — the schedule's next regular fire still happens as scheduled. The job does
carry the schedule's `cron_schedule_id` provenance stamp, the same key the tick stamps: the
allof twin-coverage walk (see "When a fire lands inside a repeated hour") reads it to scope
delivered instants to the schedule that enqueued them, so a run-now fire that lands inside a
due overlap window counts as that occurrence's delivery and the walk advances past it - the
manual fire satisfies the owed occurrence, the tick does not double-deliver it.

!!! note "Run-now is a UI/admin face; the CLI has no schedule commands"
    The `taskq` CLI does not carry a schedule command family (no list, no
    run-now) — schedules are declared in code (`client.create_schedule(...)` /
    `register_cron`), observed on the admin schedules page, and fired by the
    leader's tick. Run-now lives at `POST /schedules/{id}/run` and the "Run
    now" button. A CLI-side scenario proving the scheduled face therefore waits
    out the tick (or points an HTTP client at the admin endpoint); there is no
    `taskq schedule run-now` to shortcut it.

---

## See also

- [Actors](actors.md): `@actor` decorator reference
- [Sweeps](sweeps.md): the page/fan-out/recurse pattern for cron-triggered batch work
- [Operations & Adoption](ops.md#cron-and-scheduled-workloads): overlap suppression and its traps
- [Workers](workers.md): maintenance leader, cron loop, sweep loops
- [Configuration](configuration.md): `TASKQ_CRON_CATCH_UP_WINDOW`, `TASKQ_CRON_AUTO_DISABLE_THRESHOLD`, and other settings
- [Admin UI](admin-ui.md): schedules page
- [API Reference: CLI](../api-reference/cli.md): `taskq` command reference
