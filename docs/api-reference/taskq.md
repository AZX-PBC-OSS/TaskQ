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

## Error contracts at a glance

The client answers "is this job there?" in four different ways. Mixing them up
is the most common integration bug.

| Operation | Missing or nonexistent target |
|---|---|
| `TaskQ.get` / `get_row` | Returns `None`. The read checks the jobs table first, then the archive. |
| `TaskQ.cancel` / `JobHandle.cancel` | Raises `KeyError` carrying the job id. A typo'd id and a pruned job are indistinguishable. |
| `TaskQ.stream` | Raises `KeyError` at the opening read, and also if the row is pruned mid-stream: it cannot fabricate the promised terminal event. |
| `TaskQ.retry_job` | Returns `False` for a nonexistent id, a non-terminal status, the attempt-ceiling conflict, and a source whose dead-letter episode is `redriven` (the clone is the re-run). All four are the same `False` by design. A workflow graph node or `__flow__` root raises `WorkflowRetryRequiredError` instead. `retry_workflow_node` re-arms only a `failed` node in a non-cancelled run; other terminal node states, cancelled runs, and roots need a new run. |
| `wait_for_batch` with a foreign or typo'd batch id | Raises `EmptyBatchError` ("is empty or unknown to this client"). Pass `on_empty="ok"` when an empty batch is legitimate. |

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
