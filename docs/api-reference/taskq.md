# Package Overview

The `taskq` package re-exports the primary types application code uses: the
`@actor` decorator, `JobsClient` and `TaskQ`, `JobHandle`, the exceptions,
`RetryPolicy`, cron scheduling, and the batch helpers.

The lifecycle-event feed lives in [`taskq.events`](events.md):
`TaskQ.watch_events`, `taskq.events.watch_events`, the `EventRow` read model,
its `EVENT_KIND_*` names, and `EventRetentionGapError`.

```python
from taskq import JobFailed, JobHandle, RetryPolicy, TaskQ, actor, cron, ScheduleHandle
from taskq.context import JobContext
from taskq.di import ProviderRegistry, Scope
```

::: taskq

## `cron()`

`taskq.cron` is both a submodule (`src/taskq/cron.py`) and, through `from
taskq.cron import cron`, the name of a re-exported function on the `taskq`
package. Because mkdocstrings resolves `taskq.cron` to the submodule, the
function does not render under the package-level directive above. The explicit directive below documents the function; the type alias
`PayloadFactoryCallable` used by `payload_factory=` is re-exported on `taskq`
(`from taskq import PayloadFactoryCallable`). The [Cron scheduling
guide](../guides/cron.md) covers usage.

::: taskq.cron.cron

Schedules carry a per-schedule overlap mode, `CronOverlap = Literal["allow", "skip"]`
(default `"allow"`). `cron()` accepts `overlap=`, and the stored value is exposed on
`CronScheduleSpec.overlap`, `ScheduleHandle.overlap`, and `ScheduleRecord.overlap`.
`TaskQ` and `JobsClient` `create_schedule` / `converge_schedule` accept `overlap`;
`update_schedule(..., overlap=None)` leaves it unchanged and changing it never
recomputes `next_fire_at`. `CronOverlap`, `CRON_OVERLAPS`, and
`validate_cron_overlap` are exported on `taskq` and `taskq.cron`. See the
[Cron scheduling guide](../guides/cron.md#cron-overlap-suppression).

## Durable queue overrides and queue retirement

`taskq` re-exports the public queue-retirement errors `QueueRetiringError` (a
placement, retarget, or actor move targets a queue with `queues.retiring_at`
set), `QueueRetirementBlockedError` (`retire_queue` refused because actors
are still assigned to the queue), and `QueueRetirementSchemaError` (retirement
was refused before the `01.00.61_12` assignment fence exists).
`JobRow.queue_override` is the durable routing
target, `EnqueueItem.queue` is the per-item durable override, and
`enqueue(..., queue=..., durable=False)` keeps first-placement-only routing.
`JobHandle.queue` and `JobContext.queue` remain the recorded placement label,
not the effective route. The HTTP enqueue surface maps `QueueRetiringError` to
`409 queue_retiring`.

Operator writes and override retargeting live in `taskq.worker.queue_ops`; the
bounded retirement-status reads and their value types live in
`taskq.queue_retirement` (importable by the admin web package and doctor without
the worker package).
See the [Clients guide](../guides/jobs-clients.md#durable-queue-overrides), the
[Capacity and queue controls reference](capacity.md), the
[Exceptions reference](exceptions.md), and the [Migration notes for
01.00.61](../guides/upgrading/migrations.md#durable-queue-overrides-and-retirement-fence-010061).

## Error contracts at a glance

The client answers "is this target there?" in several different ways. Mixing
them up is the most common integration bug.

| Operation | Missing or nonexistent target |
|---|---|
| `TaskQ.get` / `get_row` | Returns `None`. The read checks the jobs table first, then the archive; an archive hit is stamped `archived=True`. `None` means the row is in neither retained tier, including after archive expiry. |
| `TaskQ.get_batch` / `JobsClient.get_batch` | Returns `None` when no current `batches` row exists. Plain batches (enqueued without `failure_policy` or `finalizer`, `enqueue_batch_fast()` included) never write a row, and `prune_old_batches` deletes completed rows past the prune cutoff once no member jobs remain in the `jobs` table, so `None` does not prove the batch never existed. Use `lookup_batch` to distinguish a current row, retained member evidence, and absence of evidence. |
| `TaskQ.lookup_batch` / `JobsClient.lookup_batch` | Returns the three-way `BatchLookup` result from one bounded snapshot: `BatchFound` when a current `batches` row exists, `BatchMembersRetained(tier="live" | "archive")` when no row exists but member evidence remains in hot jobs or the archive, and `BatchNotRetained` when no retained evidence exists at that snapshot. Absence of evidence never proves the batch never existed. |
| `TaskQ.cancel` / `JobHandle.cancel` | Raises `KeyError` carrying the job id when the row is in neither retained tier. A typo'd id and an archive-expired id are indistinguishable; an archived terminal row returns `CancelResult` with `cancellation_initiated=False`. |
| `TaskQ.stream` | Raises `KeyError` when the row is in neither retained tier, at the opening read or a later poll. A terminal row pruned to `jobs_archive` still yields the promised terminal event. |
| `TaskQ.retry_job` | Returns `False` for a nonexistent id, a non-terminal status, the attempt-ceiling conflict, and a source whose dead-letter episode is `redriven` (the clone is the re-run). All four are the same `False` by design. A workflow graph node or `__flow__` root raises `WorkflowRetryRequiredError` instead. `retry_workflow_node` re-arms only a `failed` node in a non-cancelled run; other terminal node states, cancelled runs, and roots need a new run. |
| `wait_for_batch` with a foreign or typo'd batch id | Raises `EmptyBatchError` ("is empty or unknown to this client"). Pass `on_empty="ok"` when an empty batch is legitimate. |

The batch lookup result carriers (`BatchLookup`, `BatchFound`,
`BatchMembersRetained`, and `BatchNotRetained`) are exported from `taskq`,
`taskq.backend`, and `taskq.backend._protocol`; they are not part of
`taskq.batch`. `lookup_batch(batch_id, *, timeout=5.0)` validates the timeout
before any connection checkout and translates a missing schema to
`SchemaNotMigratedError` on the client faces. See the [Batches
guide](../guides/jobs/batches.md#lookup_batch).

`enqueue` performs no actor-registration check. A ref whose actor no worker
declares is enqueued successfully and then parked at the snooze cadence
(`released_reason: "actor-not-found"`, budget-free, surfaced by the
stranded-jobs detector). Check the actor spelling and `taskq job show` before
looking at queues or capacity.

A second release reason behaves the same way: `released_reason:
"workflow-root-missing"`. A workflow row whose run has lost its own `__flow__`
root row gets the same bounded, budget-free release. Actor spelling and
registration checks do not repair it; the stranded-jobs runbook owns the
restore-or-quarantine recovery.

### Dead letters

Dead-letter parsing helpers fail loudly on vocabulary drift: an unknown
reason, state, owner kind, or source status raises `ValueError` from the
corresponding `parse_dead_letter_*` helper, and an invalid cursor raises
`ValueError` from `decode_dead_letter_cursor`. Redrive refusals are returned
as a `RedriveOutcome` status (`not_found`, `not_open`, `source_unavailable`,
`skipped_workflow_owned`, `skipped_batch_member`,
`skipped_deadline_required`, `skipped_singleton_active`) rather than raised;
`RedriveOutcome.is_refusal` is true for every status except `redriven`,
`already_redriven`, and the dry-run preview `would_redrive`. Invalid
`max_attempts` or a negative `time_budget` raises
`ValueError` from `validate_redrive_arguments` before any database work. See
the [Dead letters API reference](dlq.md) and the [Dead letters
guide](../guides/dead-letters.md).

### Queue partitions

Setting a per-partition cap with `set_queue_max_concurrent_per_key` raises
`ValueError` when the target queue is absent or not in `round_robin` mode, or
when the value is a `bool` or outside `1..MAX_QUEUE_MAX_CONCURRENT`; clearing
the cap on an absent queue is an idempotent no-op. Switching a queue back to
`strict_fifo` while a per-partition cap is stored also raises `ValueError`,
and the cap must be cleared first. Invalid `queue_concurrency_reserved` or
`queue_concurrency_weights` maps raise `QueueCapacityValidationError`, a
`ValueError` subclass carrying `field_name`. Admission denial at a partition
budget is not a terminal error: the job reschedules and the denial is counted
on `taskq.queue.partition_denials` with a `queue-partition-denied` log event.
See the [Capacity and queue controls API reference](capacity.md) and the
[Concurrency and fairness guide](../guides/concurrency-and-fairness.md).

### Actor defaults

`TASKQ_ACTOR_DEFAULTS` accepts only `literal` or `stored`; any other value
fails settings loading, and `validate_actor_defaults_mode` raises `ValueError`
for the same inputs. Under `stored`, a custom backend without
`get_actor_snapshots` raises `TypeError` on first use instead of silently
ignoring stored defaults. Transient or malformed snapshot reads keep the last
good snapshot, or fall back to the declaration when no snapshot has loaded.
See the [Settings API reference](settings.md) and the [Clients guide's actor
defaults section](../guides/jobs-clients.md#actor-defaults-priority-and-tags).

### `JobContext.for_each`

`JobContext.for_each` validates its arguments before the first item:
`ValueError` for an `on_error` other than `"collect"` or `"raise"`, or for a
negative `max_failures`, and `TypeError` for an `abort_on` value that is not
an exception class or a tuple of exception classes. A callback result that is
not awaitable raises `TypeError` when encountered, because `for_each` never
offloads synchronous work to a thread. Ordinary item exceptions are collected
unless `on_error="raise"` or the `max_failures` bound is exceeded, in which
case the pass re-raises. `asyncio.CancelledError` and the control-flow signals
`Snooze`, `RetryAfter`, and `ReservationUnavailable` always propagate, as do
exceptions matching `abort_on`; a pass that raises returns no tally. See the
[Job context API reference](context.md) and the [Actors guide's per-item fault
isolation section](../guides/actors.md#per-item-fault-isolation-ctxfor_each).

### Process isolation

Decorating with `isolate=True` rejects a non-bool value with `TypeError` and
rejects `async def` handlers, `JobContext` parameters, and DI parameters with
`ValueError`. At runtime, a child crash raises `IsolatedProcessCrashedError`
and bypasses custom `retry_classifier` hooks; a child-side exception arrives as
`IsolatedActorError` carrying the remote class, message, and traceback. An
oversized request raises `IsolatedPayloadTooLargeError` before anything is
written to the child, and a result that fails parent-side validation raises
`IsolatedResultValidationError`; both are non-retryable and both classify as
the `poison` dead-letter reason. See the [Exceptions API
reference](exceptions.md) and the [Actors guide's process-isolated sync actors
section](../guides/actors.md#process-isolated-sync-actors).

The full exception taxonomy is indexed on the [Exceptions API
reference](exceptions.md). The retry engine's module surface is on the [Retry
API reference](retry.md).

!!! warning "Settings typos are silent"

    The settings loader ignores unknown `TASKQ_*` environment variables: it
    loads only its known fields and logs no warning. A misspelled knob such as
    `TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS` silently applies that knob's default
    instead of failing.

    Run [`taskq doctor`](../guides/cli.md). Its environment
    findings name every unknown `TASKQ_*` variable in the environment and
    suggest the closest real setting. Verify spellings against
    [`TaskQSettings`][taskq.settings.TaskQSettings] when a setting appears to
    have no effect.
