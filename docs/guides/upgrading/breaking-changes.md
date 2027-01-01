# Breaking changes

These changes make existing code, configuration, or log queries stop working.
Each entry says what changed and what to edit. Some are already released and some
are unreleased; where a version matters it is stated. TaskQ is pre-1.0, so a
breaking change can land in a minor version bump.

## Unreleased

### Progress polling timeouts and SSE limits are refused eagerly

Invalid timing and stream-limit overrides now raise `ValueError` where they
were previously accepted or not validated until later use. Correct the value
at the call site; no environment setting or compatibility flag re-enables the
old inputs.

- **`TaskQ(poll_timeout=...)`:** the client constructor requires a finite
  positive number of seconds. Zero, negative, non-finite (`nan`, `inf`, or
  `-inf`), boolean, non-numeric, and out-of-range values raise `ValueError`
  naming `poll_timeout` at construction, before any connection is opened.
  Callers that constructed `TaskQ` with such a value must pass a positive
  finite number or omit the argument for the 30-second default.
- **`TaskQ.watch_reclaims(poll_timeout=...)`:** the call-time override follows
  the same positive finite number contract and is validated when
  `watch_reclaims()` is called, before the returned async iterator is
  iterated, rather than when iteration starts. Pass `None` or omit the
  override to use the client's own `poll_timeout`. This applies to every
  `TaskQ` instance and to callers of the method directly.
- **`taskq.web.progress.create_router(sse_heartbeat_interval=..., max_sse_connections=...)`:**
  `sse_heartbeat_interval` must be a positive `timedelta` (zero, negative,
  and non-`timedelta` values raise `ValueError`), and `max_sse_connections`
  must be an integer at least 1 (zero, negative, boolean, fractional,
  non-numeric, and non-finite values raise `ValueError`). Both are checked
  before the router is built. Fix the factory call or pass a valid settings
  value for the stream cap. A positive `sse_heartbeat_interval` above the
  60-second heartbeat cap is still clamped and logged rather than refused.

### Incoherent enqueue and dedup options are refused

Several option combinations that previously looked armed but could never take effect
now raise `ValueError` before the invalid job row is written:

- A non-empty `idempotency_scope` requires an `idempotency_key`. Pass a key, or
  drop the scope (or use `""`) to keep the global/default scope.
- `unique_for` must be a positive `timedelta`, and `unique_states` must be a
  non-empty tuple of known job statuses. This applies to actor declarations and
  clones, resolved enqueue values, and direct `EnqueueArgs` construction. Valid
  `unique_states` without `unique_for` remain accepted, and scalar enqueue with
  a valid `unique_for` but no `identity_key` remains a warn-once no-op rather than
  an error.
- On client enqueue, when both absolute datetimes are supplied,
  `schedule_to_close` must be strictly later than `scheduled_at`. Correct the
  window, or declare `retry.time_budget` on the actor instead of using the
  deprecated absolute form. Direct `EnqueueArgs` construction remains permissive
  on this relation for backend and sweep use cases that need expired deadlines.

Update declarations and call sites that relied on those values being accepted.

### `example_host` and `example_port` settings are removed (0.4.0)

Breaking for code that reads `TaskQSettings.example_host`,
`TaskQSettings.example_port`, or the same attributes through `WorkerSettings`.

Neither setting was ever consumed by the library, the worker, or the admin UI:
the example trigger app's bind address and port come directly from its uvicorn
command (`uvicorn examples.app:app --host 0.0.0.0 --port 8000`), so these were
dead configuration surface. Leftover `TASKQ_EXAMPLE_HOST` and
`TASKQ_EXAMPLE_PORT` environment variables are ignored by `TaskQSettings` and
`WorkerSettings` and flagged by `taskq doctor` as unknown settings. Remove them
from deployment configuration and pass the bind address and port straight to
the uvicorn command (the compose stack's `app` service already does); nothing
else changes.

### `loop(until=...)` predicate exceptions exhaust the loop as `LoopBodyFailure`

Breaking for workflows whose `until=` predicate previously relied on transient
exceptions escaping to lease reclaim and succeeding on a later drive.

Exceptions raised while calling or awaiting a workflow loop's `until=` predicate
are now treated as author-code failures rather than machinery faults:

- **Previously:** an exception from `until=` (including a `ConnectionError` or a
  `TypeError` from a non-awaitable sync predicate) escaped the loop driver to
  lease reclaim, leaving the loop node to be re-claimed and retried later.
- **Now:** the first `Exception` from `until=` immediately exhausts the loop as
  `LoopBodyFailure` (writing the terminal ledger row and applying the loop's
  `on_exhausted` policy, which defaults to `"escalate"`). Only
  `asyncio.CancelledError` propagates to cancellation recovery.

An I/O-polling `until=` predicate that should keep polling across transient
errors must catch those failures itself and return `False`.

### Workflow `unique_for` window dedupe skips committed `pending` orphan roots

Behavior change for workflows using `unique_for` and `identity_key` when an
interrupted create left a committed `pending` root without node rows.

`FLOW_UNIQUE_FOR_PREFLIGHT_SQL` now excludes `status = 'pending'` workflow roots
regardless of `unique_states`:

- **Previously:** a retry with the same `identity_key` inside the `unique_for`
  window matched a committed `pending` orphan root (when `'pending'` was in
  `unique_states`, including the default) and returned
  `RunClaim(created=False, dedup_reason="unique_for")` pointing at the nodeless
  root.
- **Now:** committed `pending` roots are skipped by window deduplication
  (matching explicit `run_key` adoption), and the retry proceeds to admission
  and creation. Because a pending orphan still counts against `max_active_runs`
  until reaped, a workflow at its active-run cap can still raise
  `MaxActiveRunsExceededError` until the orphan is reaped.

## Import path changes

### `taskq.worker.actor_config` moved to `taskq.actor_config`

Released in v0.2.0 to v0.2.2 and moved since. `ActorConfig` is shared by the
client, CLI, and admin UI, so it now lives at the top level. The old path raises
`ImportError`:

```python no-exec - deliberately broken: the old import path raises ImportError
from taskq.worker.actor_config import ActorConfig
```

```python
from taskq.actor_config import ActorConfig
```

### `taskq.worker.actor_config_ops` moved to `taskq.actor_config_ops`

The module that lists, inspects, tunes, and deregisters actors moved to the top
level. It existed only on the unreleased branch, so update any development import:

```python no-exec - deliberately broken: the old import path raises ImportError
from taskq.worker.actor_config_ops import (
    list_actor_configs,
    get_actor_config,
    set_actor_config_capacity,
    deregister_actor,
)
```

```python
from taskq.actor_config_ops import (
    list_actor_configs,
    get_actor_config,
    set_actor_config_capacity,
    deregister_actor,
)
```

### State-machine constants moved to `taskq.backend`

The old path still imports, so this is guidance rather than a break.
`TERMINAL_STATUSES`, `ACTIVE_STATUSES`, `VALID_TRANSITIONS`, and
`assert_valid_transition` are re-exported from the public `taskq.backend`
package. `taskq.backend.statemachine` is an internal layout detail, and every
`taskq.backend.__all__` entry resolves to the same object as its submodule source,
so `taskq.backend` is the path that stays stable.

```python no-exec - the internal defining module; it works today but is not the covered surface
from taskq.backend.statemachine import TERMINAL_STATUSES
```

```python
from taskq.backend import TERMINAL_STATUSES
```

The same one-line switch applies to the other three names. `TERMINAL_STATUSES` and
the `JobStatus` literal alias are also re-exported from `taskq`:

```python
from taskq import TERMINAL_STATUSES, JobStatus
```

Both paths hold the same objects, so they cannot diverge.

## API changes

### `validate_actor_payload`: `actor_name=` becomes `actor=`

Breaking only for callers that pass the third argument by keyword.

The public export used to resolve to a duplicate implementation that embedded the
raw payload in its exception message and attached pydantic errors with
`include_input`. That message is persisted to `error_message` and rendered in the
web admin, so payload values could leak into both. The export now resolves to the
sanitized implementation in `taskq._validation`, whose third parameter is `actor`.

```python no-exec - fragment; the payload names are bound by the caller
from taskq import validate_actor_payload

model = validate_actor_payload(MyPayload, raw_payload, actor_name="send_email")
```

```python no-exec - fragment; the payload names are bound by the caller
from taskq import validate_actor_payload

model = validate_actor_payload(MyPayload, raw_payload, actor="send_email")
```

The positional form works on both versions:

```python no-exec - fragment; the payload names are bound by the caller
model = validate_actor_payload(MyPayload, raw_payload, "send_email")
```

Three further changes do not fail loudly:

- `actor` is optional and defaults to `None`, so omitting it no longer raises
  `TypeError`.
- The message is now `Payload validation failed for actor '<name>': <model
  title>`. The pydantic detail and the `Raw payload: {...}` dump are gone, so
  anything parsing `error_message` needs an update.
- `validation_errors` entries no longer carry `input` or `url`, so code reading
  `err["input"]` raises `KeyError`.

`raw_payload` also accepts an existing `BaseModel`, a widening with no action
required.

### Keyed rate limits and reservations require `payload_type`

Every `KeyedRateLimitRef` and `KeyedReservationRef` declaration changes:
`payload_type` is required, and `key_fn` receives the validated pydantic model
rather than the raw dict. Use `.typed()` for compile-time checking of `key_fn`.

```python no-exec - fragment; the old declaration form
KeyedRateLimitRef(
    base_name="api-per-tenant",
    key_fn=lambda p: p["tenant_id"],
    capacity=10,
    refill_per_second=1.0,
)
```

```python no-exec - fragment; the new declaration form
KeyedRateLimitRef.typed(
    MyPayload,
    base_name="api-per-tenant",
    key_fn=lambda p: p.tenant_id,
    capacity=10,
    refill_per_second=1.0,
)
```

Deploy hazard: if defaults or validators change a key-deriving field relative to
the raw row, new concrete names create fresh full-capacity buckets beside the old
ones, which over-admits until the old buckets drain. Drain affected queues first.

### `map_source` no longer takes `key=`

Every value already raised `WorkflowBuildError`, because the join key is derived:
the fork addresses the join by the source's key plus `.join`. Delete the argument.
To name the map's node, name the source with `step(source_body, key=...)`; the
join's key follows.

### `skip=` is refused on a fan-out source

A `step(..., skip=...)` used as the source of `map_source` or `route` used to
compile and run while the predicate returned `False`, then wedge the run the first
time it returned `True`. The skip path finalizes the source `succeeded` without
spawning the fork, so the derived `<source>.join` row never exists and a
downstream consumer waits forever, with the root `running` and no error row.

The wiring now raises `WorkflowBuildError` at the attachment, and a mutated graph
is refused by `validate_compiled` (`E22-skip-fan-out-source`) in
`CompiledWorkflow.validate()` and `FlowRunner.__init__`. Return `[]` from the
source body when there is nothing to fan out, or move `skip=` to a step that does
not fork.

A fleet boot does not fail. The boot's projection logs
`workflow-projection-skipped` at ERROR with the error class and the remedy, leaves
that workflow's cohorts unprojected, and boots the rest, so treat the ERROR line
as a deployment failure of that workflow. A graph mutated after construction is
caught by the runner's guard, which terminal-fails the source with
`SkippedFanOutSourceError`.

### New workflow declarations refuse `retry_kind="indefinite"`

`@app.actor(retry_kind="indefinite")`, `step(..., retry_kind="indefinite")`,
`chain_fork(..., retry_kind=...)`, and `RetrySpec(exceptions={...: "indefinite"})`
now raise `WorkflowPolicyError` (`E21-execution-policy`) at decoration, compile,
construction, or call time. Switch to `"transient"` with a finite `max_attempts`, or
to `"non_retryable"` (legacy spelling `"permanent"`).

The same refusal covers `ForkSpec` and `NodeSpec(retry_kind=...)`,
`WorkflowDef(retry_kind=...)` at construction, and `emit_batch(...,
retry_kind=...)`, `drain_outbox(..., default_retry_kind=...)`, and
`insert_flow_run(..., entry.retry_kind=...)` at call time, before any pool
acquisition. None of those six is exported from `taskq.workflows`.

A workflow row never sets `schedule_to_close`, so an indefinite workflow row has no
crash ceiling: a reclaim re-pends it forever. Already-persisted legacy workflow
rows and vanilla non-workflow indefinite actors keep their vocabulary. A legacy
indefinite workflow row can only exist on a deployment that tracked unreleased
`main`, and cancelling the run is the only remedy, because `taskq flows retry`
never writes `retry_kind`.

### `ctx.substep` names are scoped to the calling node

Breaking for workflows that reuse a `ctx.substep` name across nodes, maps, or loop
iterations, for SQL that selects substep rows by their bare name, and for a deploy
that runs old and new workflow executors at once.

A substep record now belongs to the node execution that made it: the calling node's
job row and, inside a loop, the loop iteration. Before, the record was keyed by the
bare name across the whole run, so a second node calling `ctx.substep("x")` replayed
the first node's result and skipped its own side effect, two concurrent nodes shared
one row, and later loop iterations replayed iteration 0's value. Cross-node sharing
was never documented; move a shared effect into one node.

Two concurrent calls with one name in one body used to run both functions silently.
The second now raises `DuplicateSubstepError` before claiming anything, and the
first keeps running. Uncaught, the error fails the node on its first attempt without
spending retry budget; in a loop body the loop exhausts as a body failure naming
it. Fix the collision rather than retrying, because an operator retry can run the
first call's effect twice. Calls with `idempotent=False` write no row and are
exempt.

A substep row's `step_key` is now `<job id>/<name>`, or `<job id>.iter<n>/<name>` in
a loop body. Replace `step_key = '<name>'` with:

```sql
-- every post-upgrade layout, loops included
SELECT 1
FROM wf_step_ledger
WHERE job_id = $1
  AND starts_with(step_key, $1::text)
  AND substr(step_key, strpos(step_key, '/') + 1) = '<name>';
```

Rows written before the upgrade keep the bare name, so a query that spans the drain
window needs both forms:

```sql
-- spans the drain window: scoped rows plus pre-upgrade bare rows
SELECT 1
FROM wf_step_ledger
WHERE job_id = $1
  AND (
    (starts_with(step_key, $1::text)
      AND substr(step_key, strpos(step_key, '/') + 1) = '<name>')
    OR step_key = '<name>'
  );
```

The post-upgrade predicate alone can never match a bare row, because it tests the
row against its own `job_id`. Node rows keep the node key.

Runs in flight: a bare row is still replayed by its own node job, because the read
checks the owner, and inside a loop only by the iteration that recorded it. Each
such replay logs `workflow-substep-legacy-replay` with the run, job, and bare key.
Only pre-upgrade code writes bare rows, so the warnings stop once no pre-upgrade
run is in flight; one for a run started after the upgrade means an old executor ran
part of it. Four cases cannot be recovered as written: a substep named after its own
node, one row shared by two concurrent nodes, a bare row written under a later
node's key, and a loop-body substep named like an iteration key. Each re-runs once.

The executor cutover is required, because this change has no migration. Do not run
old and new executors on the same workflow queues: drain and stop the old ones
first. That also holds in the pre-`post` window of the `01.00.42_02` `map_index`
widening. In a mixed window an old executor that retries, reclaims, or resumes a
node misses the scoped record and re-runs the side effect, and it can adopt another
node's bare row, both silently. A new executor can also re-run a side effect when
an old call is still inside the function.

The drain is the only fence. This change does not raise the workflow
execution-schema level, because a stamp would make the in-process `FlowRunner`
refuse every run, and `ctx.substep` use is not declared per workflow.

Rollback is not safe for live runs: a pre-upgrade binary re-runs, once, every
substep the new code recorded. Keep the workflow queues quarantined as described in
[the quarantine step](../upgrading.md), or accept one re-run per substep.

### Queue and actor names are bounded at 255 characters

Both are carried in btree indexes, and a btree item caps at 2704 bytes. An
incompressible name past that bound used to fail the insert with an opaque
`ProgramLimitExceededError` at enqueue, far from the declaration that caused it.
The queue name is now checked at enqueue and the actor name at `@actor(...)`
registration, and both raise `ValueError` naming the bound and echoing at most the
first 64 characters.

The bound counts characters, which is stricter than the bytes the storage forces,
because the composite dispatch index item holds the actor name and the queue name
side by side. Two names of 255 characters, at UTF-8's worst case, fit inside one
item; a byte-measured single-name bound would admit a queue name that fails when
paired with a legal actor name. Shorten any name over 255 characters before
deploying.

### `/logout` is a POST with a session-bound CSRF token

Both SSO backends accepted a GET, so a navigation, link, image, or redirect from
any page cleared the admin session. Logout is now POST-only with a CSRF token
derived from the live session cookie: a GET answers 405 and a POST without the
token answers 403. The admin UI's Sign out control posts the token. Switch scripts
to a POST; see [sso.md](../sso.md).

The same change scopes the OIDC state cookie to the callback route and caches the
discovery document and JWKS per issuer with a 300-second TTL, so an unauthenticated
`/login` flood no longer triggers one outbound identity provider fetch per request.

### `consume_one_job`: payload validation moved before rate-limit acquisition

No action is required for workers. On the normal dispatch path, `dispatch_one_job`
already validates the payload and passes `validated_payload`, so nothing changes.

For direct callers using `validated_payload=None`, the fallback validation now runs
before the rate-limit acquire block, and `acquire_for_actor` receives the validated
model:

1. `PayloadValidationError` escapes before any token is consumed. Previously the
   consumer acquired first, so an invalid payload burned a non-refunded token for a
   body that could never run.
2. The caller owns the terminal write for the escaping error. That was already
   true, but it now propagates earlier.

This also fixes a defect: the registry used to re-validate the raw dict against a
keyed ref's `payload_type`, discarding the actor model's defaults, so an actor
defaulting `tenant_id` against a ref requiring it failed non-retryably. A
redundant default added as a workaround can go.

### Truncated workflow joins read their full collect

A join (`map_join` or `gather`) that collects more than the 64 KiB cap stores a
bounded summary and keeps the full list on the parent rows. Readers now rebuild the
list:

- `ChildOk.result` is the full collected list, not the 64 KiB prefix, so a parent
  that counted, deduplicated, or derived a key from `len(items.root)` sees every
  item.
- A `skip=` predicate's `state["results"][<join>]` is the full list, with a
  truncated `gather` flattened as it was packed. A predicate written as "skip when
  fewer than N items are visible" flipped from always-skip to never-skip.

When the list cannot be rebuilt, because the parent rows were purged or their TTL
was swept, the read raises `WorkflowResultDetailUnavailableError` on the first
attempt instead of degrading to the prefix or to `None`. The ladder spends no
retries on it, the consuming node terminal-fails with the class, and the remedy is
to re-run the flow. See [Workflows](../workflows.md).

### A map on a truncated join or `gather` forks every collected item

A `map_source` wired on a map join or `gather` whose result passed the 64 KiB cap
used to fork only the prefix the join row still spelled, so the run succeeded on
partial data. It now forks one child per collected item.

Past 1000 items the source terminal-fails with `FanInBoundExceededError` unless the
map declares `child_driven=True`. On a widened (`post`) schema, or at 32,768 items
on any schema, it fails even with `child_driven`, on the join counter. While the
identity columns are still `smallint`, a map past 32,768 items fails first with
`MapIndexExhaustedError`. Partition the source to stay under the bounds.

A join that finalized before the upgrade keeps its children, and a join claimed by
a still-running pre-upgrade worker keeps the old behavior until the wave reaches
every worker. To audit older runs, look for the `"__truncated__"` marker on a join
row's result envelope and the `wf_collect_truncated` receipt in its metadata.

### Dispatch-path malformed payloads fail immediately

Dispatch-path malformed payloads now raise `PayloadValidationError`, which is
non-retryable, instead of a generic `ValidationError` that was retried. In-flight
legacy rows with invalid payloads fail on first dispatch instead of exhausting the
retry budget.

### `wait_for_batch` defaults to `on_empty="error"`

Calling it with a batch id that has zero jobs and no `batches` row used to return
an empty `BatchCompletionStatus`. It now raises `EmptyBatchError`. Pass
`on_empty="ok"` to keep the old return.

### Sub-enqueue failure events carry `error_class` and `error_message`

`sub_enqueue_re_enqueue_error` and `sub_enqueue_flush_error` now carry
`error_class` and `error_message` instead of `message`, matching every other error
event. Pipelines querying `fields.message` on these two must switch.

### `JobFilter.active` is renamed to `unfinished`

Not breaking: the old name still constructs, and positional callers are unaffected
because `unfinished` was appended after `created_before` rather than taking
`active`'s slot.

`active` read as "currently executing", but the predicate tests terminality:
`True` selects pending, scheduled, and running, and `False` the terminal statuses.
The old name now raises a `DeprecationWarning` once per filter and feeds the same
predicate.

### `firstof` and `allof` DST strategies become live

The cron tick never selected the `dst_strategy` column and read it as `skip`, so
the stored value was always `skip` and the branch that enqueues a second job for a
DST fall-back overlap was unreachable. The column is now read, so a schedule
configured `allof` or `firstof` changes behavior on upgrade with no configuration
change and nothing raised: on the autumn fall-back night an `allof` schedule
enqueues two jobs for the repeated local hour. Audit non-`skip` schedules before
rolling out, and make sure their actors are idempotent.

### `worker_id` is no longer a metric dimension

`taskq.lock.expires_in_seconds`, `taskq.heartbeat.misses`,
`taskq.leader.election_attempts`, `taskq.leader.election_failures`,
`taskq.cron.lock_contention`, and `taskq.heartbeat.consecutive_failures` now emit
one undimensioned series each. `worker_id` is a fresh UUID per process, so every
deploy, restart, and autoscale event minted unbounded series, and Azure Monitor
throttles every custom metric once a subscription passes 50,000 active series in a
region.

Per-worker attribution stays where cardinality is free: `worker_id` is bound onto
every log line, and `taskq.worker_id` is a cron-fire span attribute. The
`record_*` helpers still accept the argument.

`taskq.cron.consecutive_failures` is labeled by `actor` rather than `schedule_id`,
bounded to the first 100 names a worker sees with later names collapsing onto
`_other_`. A dashboard grouped by `schedule_id` loses its series; group by `actor`
and read per-schedule attribution from the cron-fire span and logs.
`cron_auto_disable_threshold` is still evaluated per schedule in the database.

### `taskq._json.dumps()` requires string dict keys

It no longer passes `OPT_NON_STR_KEYS` to orjson, so dict keys that are not `str`
raise `TypeError` instead of being coerced. Stringify keys before enqueue.
Pydantic-validated payloads are unaffected, because `dict[str, ...]` fields reject
non-string keys. Non-string keys were always lossy on the wire, since JSON objects
and `jsonb` carry only string keys, and dropping the flag is also faster on
string-keyed input.

### `heartbeat_timeout` is enforced by the reclaim sweep

The value was accepted and ignored by every enqueue API; it is now enforced. The
leader's reclaim sweep reclaims a running job whose holder has been silent past its
`heartbeat_timeout`, through the same crash-recovery transitions and the same
`reason='lock_expired'` channel with `cause='heartbeat_timeout'`, even while the
fleet lease is valid. A non-positive value raises `ValueError` at enqueue, because
it would reclaim a healthy job on the first tick. Size it at least twice
`TASKQ_HEARTBEAT_INTERVAL`. The partial index ships as `01.00.10_01`, and fleets
that set no `heartbeat_timeout` keep an empty index.

### Reservation and rate-limit denials are counters, not event rows

A denial now increments `snooze_count` or `rate_limit_blocked_count` and emits a
metric. It writes no `job_attempts` or `job_events` row and no longer raises
`max_attempts`. Dashboards over `job_events` must read the counters or the metric.

### Snoozing and denials refund the claim's attempt

`max_attempts` is now immutable: no automatic path raises it. The one exception is
the operator re-run below.

- **Actor-requested deferrals are unbounded and never spend budget.** A `Snooze`,
  or a `RetryAfter(consume_budget=False)` honoring a server 429, refunds the
  claim's attempt increment (`attempt - 1`, floored at 0), so `attempt` oscillates
  and backoff keys off real executions only.
- **Admission denials have 429 semantics.** The body never ran, so the denial
  refunds the attempt, writes no rows, and never by itself fails the job. A denied
  job is rescheduled with backoff while the bucket stays saturated. The single
  bound is `schedule_to_close`, so a limiter misconfiguration cannot kill a job
  whose only fault was a busy fleet. Sustained contention stays visible on the
  counters and the denial metrics.

A consuming `RetryAfter` (`consume_budget=True`, the default) is unaffected: its
budget exhaustion still fails the job terminally.

### Operator re-runs keep the attempt and raise the ceiling

`retry_job` no longer resets `attempt` to 0 as v0.2.2 did. The row keeps its attempt
count, so no `job_attempts` write collides on a spent epoch's key, and
`max_attempts` rises to `GREATEST(max_attempts, attempt + 1)`, capped at 32767. An
exhausted 3-of-3 job comes back as 3-of-4: one fresh execution. A 1-of-5 job stays
1-of-5.

At the cap the retry is refused and the row stays terminal, rather than re-pending a
job whose next claim would overflow the column. Every terminal status is now a valid
source, `succeeded` and `abandoned` included, while `running` stays excluded because
re-pending a live row races its terminal write.

### Graceful shutdown interrupts work instead of terminalising it

This ships one additive `pre` migration, `01.00.12_02_pre_job_interrupt_count.sql`.
Apply it before rolling the code.

When the grace windows expire with a job still running, the worker no longer writes
a terminal state. It releases the job as `pending` when the actor provably exited,
or as `scheduled` behind the remaining termination budget plus the watchdog's exit
tail when it did not. An async actor proves exit by unwinding, a sync actor's
thread by finishing, and the transactional path by completing its unwind. With
`TASKQ_WATCHDOG_ENABLED=false` the hold is `TASKQ_LOCK_LEASE`.

The attempt is not refunded, because it did start executing and a refund would let
the interrupted handler's late write land on the re-dispatched attempt. A job
interrupted on every deploy climbs its budget until it finishes or
`schedule_to_close` fails it. The release writes one `job_events` transition with
`reason='interrupted'` and bumps `interrupt_count`. The metrics are
`taskq.jobs.interrupted{actor,hold}` and `taskq.jobs.interrupted_noop`.

What to audit:

- **Sync actors are no longer assumed gone.** A plain `def` actor's thread cannot be
  interrupted, so its row used to return to `pending` while the body ran, letting a
  second worker claim it. The release now waits for the thread, bounded by the
  remaining budget and capped by the lease, and holds the row behind the process's
  exit window when the thread outlives the wait. Teach long sync loops to poll
  `ctx.should_abort()` so they exit inside the cancellation grace.
- **An actor that outlives its budget is ended at the deadline trip.** The shutdown
  watchdog stays active until every tracked actor handle is reaped, and the trip
  carries `tracked-actor-outlived-teardown`. Previously the clean path stopped the
  watchdog and joined the detached thread for up to 300 seconds.
- **Two startup warnings, no new validation.** `release-park-lease-capped` fires
  when the lease caps the hold before the budget bound does.
  `lock-lease-below-disown-exit-floor` fires at the shipped defaults of 60 versus
  68, which leaves about 8 seconds in which the reclaim sweep can take a disowned
  row. Raising `TASKQ_LOCK_LEASE` to 68 or more closes it.
- **`abandoned` now means operator cancel.** A graceful shutdown never produces
  `cancelled` or `abandoned` for infrastructure reasons.
- **Actors that return early on cancel persist that result.** A cancel no longer
  overrides an actor that returns a value. Actors that must not keep a partial
  result should read `ctx.cancel_origin` and re-raise on `SHUTDOWN`; see
  [cancellation.md](../cancellation.md).
- **The phase-4 name changed** from `ABANDONING` to `RELEASING`. The integer value
  4 is unchanged, so health JSON and the CLI keep their numbers, but the
  `phase="RELEASING"` log string and imports of the old member must move.
- **Long actors re-run from scratch on every deploy.** Anything longer than the two
  graces is interrupted and re-claimed, so bound such actors with
  `schedule_to_close` or checkpoint through progress state.

### Maintenance leadership is a bounded lease

`maintenance_leader` gains an `expires_at` column in
`01.00.12_01_pre_leader_lease.sql`. Leadership is held while the lease is unexpired
and renewed on the heartbeat cadence, so a leader that dies without closing its
connection is replaced within `TASKQ_LEADER_LEASE` plus one heartbeat instead of
waiting on the server's connection-reaping horizon.

The migration is `pre`-phase and rolling-safe. Recovering a dead leader now needs no
privilege beyond table access, so the `pg_terminate_backend` steps are gone. The
advisory lock a new leader also takes is a courtesy for mixed-version fleets and is
never waited on. Size `TASKQ_LEADER_LEASE` at four or more heartbeat intervals; the
default of 40 seconds already is.

### The SAML cookie-less ACS fallback is opt-in and defaults off

The ACS callback used to accept a response with no correlation cookie whenever its
`InResponseTo` named a pending request, which was a fallback for browsers that block
the cross-site cookie. That allowed login CSRF, and it rejected every login whose
callback landed on a different replica than the one that issued it.

The signed correlation cookie is now the binding, verifiable by every replica that
shares `session_secret`, so cross-replica callbacks work with no sticky sessions.
The cookie-less fallback moved behind `TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK`,
default `false`:

- **Default deployments:** cookie-less callbacks are refused with the standard
  login error. A user who hits it should retry from the same browser.
- **Deployments that must serve cookie-blocking browsers:** set the flag to `true`
  and accept the login-CSRF tradeoff, which
  [sso.md](../sso.md) spells out. With the flag on, put the SSO routes behind
  sticky sessions, because the pending-request record is per process.
- Sticky sessions are no longer required for the default cookie path.

### `ctx.jobs.enqueue_batch()` returns a `BatchHandle`

`SubJobEnqueuer.enqueue_batch` now returns a [`BatchHandle[R]`](../jobs-clients.md),
the same handle the client returns, instead of `list[JobHandle[R]]`. It also
accepts `failure_policy` and `finalizer`, so an actor's fan-out is the same
operation as the client's. `BatchHandle` is not subscriptable, so `batch[0]` raises
`TypeError`:

```python no-exec - migration sketch; the item list is bound at your call site
# Before: batch[0].job_id was the first item's own job id.
batch = await ctx.jobs.enqueue_batch(items)
batch_id = batch[0].job_id

# After: the handle's typed accessors.
batch = await ctx.jobs.enqueue_batch(items)
batch_id = batch.batch_id  # the shared id stamped into metadata.batch_id
first = batch.item_handles[0]  # one handle per item, in enqueue order
finalizer = batch.finalizer_handle  # None unless finalizer= was given
```

`batch.job_handles` still holds one handle per item, with the finalizer last, and
`batch.size` is the non-finalizer count. Managed branches (`failure_policy=` or
`finalizer=`) are all-or-nothing and raise `BatchIdExistsError` for an existing
batch row; the no-extras branches keep partial-failure (`PartialBatchError`) and
append behavior.

Batch and scalar payload validation now raise the sanitized `PayloadValidationError`
everywhere instead of pydantic's raw `ValidationError`, whose message embedded the
rejected payload. That applies to `ctx.jobs.enqueue_batch()`, the client's
`enqueue_batch()` and `enqueue_batch_streaming()`, and scalar `enqueue()` on every
surface. `render_exception` and `safe_str` also strip `input_value` from any
`ValidationError` reachable through a cause, context, or `ExceptionGroup`, while
keeping `loc`, `type`, and `msg`. Idempotency-key abuse stays a plain `ValueError`.

Migrate payload-validation guards to `except
taskq.exceptions.PayloadValidationError`, and keep the `ValueError` handler for the
remaining argument checks: batch size, idempotency keys, naive datetimes,
non-positive timeouts or TTLs, out-of-range priority, invalid tags, and invalid
queue names.

### Caller-connection managed batches are atomic

With `failure_policy=` or `finalizer=` and a caller-owned `connection=`,
`enqueue_batch()` and `enqueue_batch_streaming()` now write the whole unit inside
`Backend.enqueue_batch_atomic`: a nested savepoint on Postgres, a compensating
rollback in the in-memory backend. Two contract changes follow:

- A cap refusal raises the plain `MaxPendingExceededError` with nothing committed,
  not `BatchMaxPendingExceededError`. The partition error's `refusals`,
  `refused_indices`, and `admitted_count` are gone from this path, though they
  remain for plain batches. Migrate those handlers and retry the whole batch after
  shedding capacity, or give the items `idempotency_key`s.
- Each actor's pending limit is resolved once at call entry, while live counts are
  still enforced per chunk. Plain streams without extras keep per-chunk resolution.

The old behavior wrote the finalizer and `batches` row before the members, so a
refusal stranded both on the caller's connection. Nothing is left behind now.

### Rate-limit refunds credit the store that paid

With `backend="redis"` and the default `rate_limit_pg_fallback_enabled`, refunds
used to go to Redis even when a Redis outage had pushed the acquire to Postgres, so
Postgres was never repaid and Redis gained a token it never spent.

Refunds now dispatch on the store the acquire used. Expect quotas to shift:
Postgres buckets that had drained recover, and Redis buckets that had inflated
return to capacity. Re-check any `capacity` raised to compensate.

Two refund defects are fixed as well: the in-memory and Postgres sliding-window
`refund()` was a no-op and now frees slots, and the Postgres token-bucket
`refund()` was a no-op and now refunds tokens, capped at capacity, through `FOR
UPDATE`.

### `@actor(...)` capacity literals no longer win over the stored row

`max_concurrent`, `max_pending`, and `result_ttl` are operator-owned.
`sync_actor_config` seeds them on first registration and never writes them again,
logging `actor-config-capacity-override` at INFO when a literal differs. That is
what lets an operator retune a live fleet without a redeploy, and all three take
effect without a restart.

The hazard is on schemas that have already run a worker: a row exists, so changing
an `@actor(max_concurrent=...)` literal and redeploying now has no effect, silently.
On 0.2.2 the same mismatch aborted startup. Audit two cases:

- Capacity tuned in code and applied by redeploy no longer works. Move it to the
  operator surface, or clear the override.
- An environment variable feeding an `@actor(...)` capacity argument stops being
  effective on any existing schema.

`--clear-max-pending` and `--clear-result-ttl` write NULL, which those paths read as
"use the literal". `--clear-max-concurrent` does not: the dispatch SQL reads NULL as
unlimited.

### A cross-actor `idempotency_key` hit raises

A hit that resolved to a different actor used to return that job's handle with
`was_existing=True`, so `.result()` belonged to another actor. It now raises
`IdempotencyKeyActorMismatchError`, naming both actors, the key, the scope, and the
existing job id, with nothing enqueued. In `enqueue_batch` the whole batch is
withdrawn, and `enqueue_batch_fast` classifies the abort the same way while keeping
its all-or-nothing COPY semantics. Same-actor hits are unchanged. Namespace keys per
actor; see [jobs-clients.md](../jobs-clients.md).

### Postgres rate-limit bucket names cannot be shared across primitive kinds

`TokenBucket` and GCRA `SlidingWindow` share `rate_limit_buckets`, keyed by
`bucket_name` and discriminated by `kind`. `TokenBucket` used to overwrite a
colliding GCRA row's state, and its `peek`, `refund`, and `reset` paths were not
scoped by `kind`. Both now isolate every operation:

- **Acquire refuses collisions terminally.** Acquiring a name owned by the other
  kind raises `RateLimitBucketKindConflictError`, a `RuntimeError` subclass
  registered in `BUILTIN_NON_RETRYABLE_EXCEPTIONS`, so affected jobs fail under
  both `transient` and `indefinite` policies and the foreign row is untouched.
- **`peek`, `refund`, and `reset` ignore foreign rows.** On a collided name, `peek`
  reports a missing own-kind row and `reset` is a no-op.
- **Existing rows are not rewritten.** Rename one of the colliding registrations
  and clean up any legacy row by hand.

### `migrate.apply_pending_locked`: provider lifecycle and `direct_tls` errors

Additive for callers adopting `pg_provider=` and `close_pg_provider=`. Breaking for
programmatic callers that bypass `TaskQSettings` and catch `SystemExit`, or match
`"migration failed, aborting startup"`, for a static-DSN `direct_tls=True`
misconfiguration.

`apply_pending_locked` accepts `pg_provider=`, mutually exclusive with `conn` and
`conn_factory` and requiring `dsn`, plus `close_pg_provider=False`, an opt-in to
bounded teardown after the owned connection closes. `direct_tls=True` validation
now runs before the migration `try` block on both DSN paths:

- **Previously:** an invalid static DSN raised `ValueError` inside
  `asyncpg.connect(...)`, which was converted to `SystemExit("migration failed,
  aborting startup: ...")`.
- **Now:** it escapes as `ValueError` before any credential fetch or connection
  open. The same boundary raises `TypeError` for a non-`bool` `close_pg_provider`
  and `ValueError` for invalid source combinations.

Settings-driven CLI and UI callers are unaffected, because `TaskQSettings` rejects
the conflict at load. Direct callers should handle `ValueError` and `TypeError` as
configuration errors, separately from post-transfer `SystemExit` failures.

### `apply_pending_locked` applies only the `pre` phase by default

Called without `phase`, it used to apply every pending migration. The entry point
fires on lifecycle events nobody sequences, and a `post` migration exists to be
withheld until the fleet is upgraded, so letting a restart apply one closes the
rolling-deploy overlap window mid-rollout. Pass `phase=None` explicitly to restore
the old default from a context that knows the fleet is current; `taskq migrate up
--phase post` remains the sequenced path.

### Workflow rows carry a fairness cohort

Every claimable workflow row is born with its run's `flow_id` as
`jobs.fairness_key`, so on a `round_robin` queue each run dispatches as its own
cohort. Previously every workflow row collapsed into the `__null__` cohort and a
deep run could starve a shallow one. Queues serving no workflows see no dispatch
change, vanilla callers still pass `fairness_key` explicitly, and `strict_fifo`
stores the stamp and ignores it.

The cost applies on every queue mode: about 40 bytes of UUID text per workflow row,
plus, while the row is pending, one entry in the common pending check and a second
in the population checks. Vanilla rows carry NULL and add nothing.

Rows still pending from pre-stamp code keep the NULL cohort until they terminalize.
The `post` migration backfills every workflow row, terminal ones included, and adds
the `NOT VALID` check constraint that refuses an unstamped insert.

Deploy: apply `--phase pre` while the workers roll, since the `pre` phase for this
feature is empty, then apply `--phase post` once after the last worker is up, and
run one validation pass:

```sql
-- Find a violator: a workflow row whose stamp disagrees with its run.
SELECT j.id, j.metadata->>'flow_id' AS run_id, j.fairness_key
FROM jobs j
WHERE j.step_key <> '__flow__'
  AND j.metadata ? 'flow_id'
  AND j.fairness_key IS DISTINCT FROM j.metadata->>'flow_id';

-- Fix it from its run.
UPDATE jobs j
SET fairness_key = j.metadata->>'flow_id'
WHERE j.step_key <> '__flow__'
  AND j.metadata ? 'flow_id'
  AND j.fairness_key IS DISTINCT FROM j.metadata->>'flow_id';

-- Validate. This shares the table briefly.
ALTER TABLE jobs VALIDATE CONSTRAINT jobs_wf_fairness_cohort_check;
```

The finder names the common violator pattern but is only a finding aid: the check's
predicate also covers a JSON-null `flow_id` link with a NULL stamp and a linked row
with a NULL `step_key`. The validation fails loudly on any survivor, so run it even
if the finder reads empty.

Once the `post` phase is applied, an old worker cannot write workflow work: the root
insert passes, but static node inserts are refused, so its `create_flow`, forks, and
emits fail. A mixed wave is viable only in the pre-phase window. The restart-based
paths apply the pre phase by default and cannot do this for you.

A keyed admission term's concrete name is stamped on the row at the fork, and the
claiming worker materializes the bucket. During a rolling deploy, an old worker
claiming a keyed-stamped row cannot resolve the name against its pre-keyed registry,
so the row parks budget-free with a warning until upgraded workers claim it. It is
never admitted unprotected and never lost.

## Configuration changes

### Configuration that no longer loads

`WorkerSettings` gained load-time validators. Any of these values stops the worker
from starting, which is better than an opaque mid-startup failure. Check them
before rolling out.

| Setting | Now rejected | Previously |
|---|---|---|
| `schema_name` | Longer than 63 characters | Postgres truncated it silently while Redis channels used the full string, so the two stores diverged |
| `workgroup_instance` | Not a valid UUID | A raw `ValueError` mid-registration |
| `worker_label` | Contains a NUL | An opaque asyncpg `22021` at startup |
| `queues[*]` | Outside the queue-name character set | Accepted, so jobs stranded on a queue no worker drains |
| `TASKQ_PG_DSN`, `TASKQ_PG_DSN_DIRECT`, `TASKQ_PG_DSN_POOLED` | A SQLAlchemy `+driver` scheme such as `postgresql+asyncpg://` | Accepted at load, then the first pool failed with asyncpg's DSN error |
| `TASKQ_REDIS_PROTOCOL` | Whitespace-only input, which raises `TypeCoercionError`; `""` still resolves to `None` | An optional `int \| None` field |

The queue-name character set is letters, digits, `_`, `.`, and `-`, with the first
character a letter or `_`.

The DSN and `TASKQ_REDIS_PROTOCOL` rows are new: TaskQ connects through raw
`asyncpg`, which takes `postgresql://` and `postgres://` only, and the refusal names
the setting without repeating the URL. Drop the `+driver` part of the scheme, and
pass an empty string or unset variable rather than whitespace.

Workgroup TOML configs follow the same rule through `WorkgroupConfig.from_toml`:

- `[[workers]] name` is capped at 43 characters, because the supervisor binds a
  health socket at `/tmp/taskq_health_<name>_<uuid>.sock` and the path must fit
  every platform's `AF_UNIX` budget (104 bytes on macOS and BSD, 108 on Linux). A
  name of 44 to 64 characters previously died at child spawn with `OSError:
  AF_UNIX path too long`.
- `queues = []`, on a worker or in `[defaults]`, is refused. Omit the key to inherit
  `[defaults].queues`, or use `["default"]`.

Both raise `ValueError` from `taskq workgroup start` or `validate` before any
process spawns.

Three invariants apply only when `watchdog_enabled=True`:

- `watchdog_loop_lag_budget + heartbeat_interval` must be less than `lock_lease`, so
  a stalled loop dies before its leases expire.
- `watchdog_loop_lag_budget` must be greater than `watchdog_check_interval`, because
  a healthy loop's observed lag is roughly the check interval by construction. A
  budget of `1.0` against the default `1.0` second interval force-exits an idle
  worker on its first checked poll.
- `dispatcher_command_timeout + period` must be less than
  `max(period * watchdog_tick_grace_factor, watchdog_stale_floor)` for
  `leader.sweep` (period `TASKQ_SWEEP_INTERVAL`) and `leader.stranded_jobs`
  (period `TASKQ_STRANDED_JOBS_INTERVAL`), alongside the period-1 leader loops
  (`scheduled_wake`, `cron`) this already covered. With the other defaults,
  `TASKQ_WATCHDOG_TICK_GRACE_FACTOR=1.0` now rejects the default 30s sweep
  (budget 30s against a 35s worst-case gap) and 60s stranded-jobs interval
  (budget 60s against a 65s worst-case gap). Raise
  `TASKQ_WATCHDOG_STALE_FLOOR` or `TASKQ_WATCHDOG_TICK_GRACE_FACTOR` so the
  budget exceeds `period + dispatcher_command_timeout`, or lower
  `TASKQ_DISPATCHER_COMMAND_TIMEOUT` or the loop period. The failure surfaces
  as a validation/config load error before the worker starts, not as a
  mid-loop refusal.

These raise dotenvmodel's `ValidationError` or `MultipleValidationErrors`, not
`ValueError`, and the cross-field invariants that used to raise `ValueError` now do
the same. Catch `DotEnvModelError` to cover both single and aggregate cases.
`ConstraintViolationError` from field validators was already not a `ValueError`.

### Empty and whitespace-only scalar environment variables load defaults

A non-`Optional` numeric, boolean, duration, or DSN variable set to `""`, and a
non-string scalar set to whitespace, now resolves to its declared default instead
of being refused or, for `default=True` booleans, coercing to `False`. The
exception is `TASKQ_REDIS_PROTOCOL`, which raises `TypeCoercionError` on
whitespace-only input while resolving `""` to `None`.

Under dotenvmodel 1.8 and later, those fields treat `""` as "leave this setting at
its default":

- **DSN:** `TASKQ_PG_DSN=""` resolves to the shipped default with
  `is_dsn_configured() == False`, preserving split-DSN compatibility. Multi-host
  libpq strings and Unix socket forms still validate.
- **Booleans:** `default=True` flags such as `TASKQ_ADMIN_UI_REQUIRE_AUTH`,
  `TASKQ_HEALTH_REQUIRE_TOKEN`, and `TASKQ_WATCHDOG_ENABLED` stay `True` for `""`
  or whitespace, while `False`-defaulted flags stay `False`.
- **Numeric and duration fields:** load their defaults instead of failing. ISO-8601
  durations (`PT5S`, `P1DT2H`) still parse alongside `7d` and plain seconds.

Strings, secret strings, and collections keep their existing empty-value
semantics, and a whitespace-only DSN is rejected as malformed. `Optional` fields
resolve `""` to `None`. A defaulted literal choice falls back to its default for a
blank value, while an optional choice such as `TASKQ_REDIS_PROTOCOL` rejects
whitespace.

### dotenvmodel 1.x flips environment-variable precedence

Process environment variables now beat `.env` files by default. Previously `.env`
overwrote `os.environ`. Restore the old order with `DOTENV_OVERRIDE=true` or
`TaskQSettings.load(override=True)`.

`load()` no longer mutates `os.environ`, so read `TASKQ_*` from the settings
instance. `load()` now forwards dotenvmodel's full parameter surface (`env`,
`override`, `env_dir`, `read_dotfiles`, `read_environ`, `load_local`,
`overrides`). A bare `reload()` replays the recorded override layer and
`reload(overrides={})` clears it. `${VAR}` references in subclass defaults are
interpolated at load time, with unset references resolving to `""`.

### `WorkerSettings` post-load validation runs on every load path

`WorkerSettings` uses dotenvmodel's `post_load()` hook, which runs on `load()`,
`load_from_dict()`, and `reload()`, including under `validate=False`, so a
`reload()` producing invariant-violating values now fails instead of silently
succeeding.

`log_format` validation moved from dotenvmodel's `choices=` constraint, which
`load_from_dict(..., validate=False)` skipped, to a validator that runs regardless
of `validate=`. Its message is now ``log_format must be one of ['console',
'json'], got <value>``.

### `TaskQ(redis_url=...)` is validated at construction

The URL now goes through `RedisDsn` coercion, so an invalid URL raises
`TypeCoercionError` at `open()` instead of a late `ValueError` from redis-py, and an
empty or whitespace-only value raises `ValueError` at construction instead of
silently disabling Redis.

### Trailing newlines in queue names, tags, and keyed keys

The patterns are anchored with `\A...\Z` instead of `^...$`, because Python's `$`
also matches before a trailing newline. `"default\n"`, `"mytag\n"`, and `"key\n"`
are now rejected with `ValueError`. The usual sources are a shell `$(...)`
substitution, a value read from a file, and an unstripped environment variable:

```python no-exec - fragment; pathlib, queue, and the file path come from the caller
# This used to pass validation and now raises ValueError:
queue = pathlib.Path("/etc/taskq/queue").read_text()  # "default\n"

# Strip at the boundary:
queue = pathlib.Path("/etc/taskq/queue").read_text().strip()
```

A queue name with a trailing newline was never usable, because no worker's `queue =
ANY($1)` matched. Queue names are also validated at the enqueue and
actor-declaration check points, so a typo that used to strand jobs now stops the
process from starting, at import time in the common case.

### Rate-limit constructors and refs no longer coerce

`TokenBucket`, `SlidingWindow`, `ConcurrencyReservation`, `RateLimitRef`,
`KeyedReservationRef`, and `KeyedRateLimitRef` reject values that pydantic used to
coerce or clamp: `SlidingWindow(limit=10.0)`,
`ConcurrencyReservation(slots=1.0)`, `TokenBucket(capacity=Decimal("10"))`,
`KeyedReservationRef(lease="PT1H")`, and `RateLimitRef(count="2")` now raise at
construction.

Explicit `ttl=` is validated too. `TokenBucket(ttl=timedelta(0))` and
`TokenBucket(ttl=timedelta(milliseconds=1500))`, previously clamped to a one-second
Redis key lifetime and silently truncated, and `SlidingWindow(ttl=30s, window=60s)`,
which let Redis evict admissions still inside the window, now raise `ValueError`.
Fix the value at the declaration site; no configuration re-enables coercion.

### Bounded inputs

New upper bounds reject input that was previously accepted. Each is a clean error
rather than a crash.

| Surface | New bound | Failure |
|---|---|---|
| `taskq queues set-max-concurrent --max-concurrent` | `1` to `10,000`, where it was `>= 1` with no upper limit | A typer parsing error, exit 2 |
| `taskq.worker.queue_ops.set_queue_max_concurrent` | `1` to `10,000`, or `None` | `ValueError` |
| `SubJobEnqueuer.enqueue_batch(items)` | At least one item | `ValueError` |
| `BatchFilter(limit=...)` | At most 500, default 100, with `0` still meaning "no rows" | `ValueError` at construction |
| Admin `/jobs`, `/jobs/count`, `/history` (`status`) | Values outside the closed status set | HTTP 400 |
| Admin `/jobs`, `/jobs/count` (`tab`) | Values outside `live` and `archived`, including a blank `tab=` | HTTP 400 |
| Admin `/jobs`, `/jobs/count` (`time_range`) | Values outside `5m`, `15m`, `1h`, `6h`, `24h`, `7d`, `30d`; blank still means no range | HTTP 400 |
| Admin `/jobs` (`sort`) | Columns outside the active tab's sortable set; blank selects the default | HTTP 400 |
| Admin `/jobs` (`order`) | Values outside `asc` and `desc`, including blank | HTTP 400 |
| Admin `/jobs` (`tags`) | 255 characters each, with no item-count cap | HTTP 400 |
| `JobFilter`: `queue`, `actor`, `identity_key`, `tags` | No NUL bytes | `ValueError` in `__post_init__` |
| `ScheduleCreateArgs`: `actor`, `name`, `timezone`, `payload_factory`, `identity_key` | No NUL bytes | `ValueError` in `__post_init__` |
| Admin text filters: `actor`, `queue`, `search`, `identity_key`, `fairness_key`, `tags` | No NUL bytes | HTTP 400 |
| `ScheduleCreateArgs.dst_strategy` | A value in `taskq.cron.DST_STRATEGIES` | `ValueError` in `__post_init__` |
| `BatchHandle.status()` and `wait_for_batch()`: `schema` | The schema-identifier pattern | `ValueError` |
| `taskq.testing.pg`: `schema` | The schema-identifier pattern | `ValueError` |

Notes:

- **`max_concurrent=0`.** Zero previously passed both guards and then hit the
  table's `CHECK`, producing a raw asyncpg traceback, so scripts passing `0` were
  already failing messily. `NULL` through `--clear` is the uncapped state; an
  emergency drain to 0 belongs to `taskq actor-config set --max-concurrent 0`.
- **`enqueue_batch([])`.** It returned `[]` silently when no connection was in play,
  while the client already raised. Guard the call site if an empty list is legal.
- **Admin `status`.** Values are deduplicated in first-occurrence order, so only
  requests containing a value outside the set are rejected.
- **Admin closed-set parameters.** Unrecognized values used to fall back silently.
  They now return 400, while blank `sort=` and `time_range=` keep their default or
  no-filter meaning. Bookmarks with legacy values must be updated. `/admin/jobs`
  cursor parameters still fall back to page 1 on an absent or malformed cursor,
  unlike `/admin/history` and `/admin/queues/{queue}`.
- **NUL bytes.** They used to reach Postgres and come back as an opaque `22021`
  that the admin routes turned into a 500.
- **`dst_strategy`.** An unknown value used to construct fine and take the default
  branch at tick time. The known set is exported as `taskq.cron.DST_STRATEGIES`,
  and a schedule declaring `firstof` or `allof` also changes firing behavior.
- **SQL interpolation.** The `schema` parameter of `BatchHandle.status()` and
  `wait_for_batch()` was interpolated unvalidated, which was an injection surface.
  It is now checked against the canonical pattern, and `taskq.testing.pg` follows
  the same rule.
