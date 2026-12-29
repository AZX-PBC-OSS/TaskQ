# Batch

`taskq.batch` defines the batch enqueue carriers and helpers: `EnqueueItem`,
`BatchHandle`, `BatchCompletionStatus`, `BatchSummary`, `wait_for_batch()`,
`decide_batch_status()`, `apply_batch_terminal_outcome()`, and the batch-size
and snooze-interval bounds. `taskq.batch_policy` defines the failure policies
that abort a batch after consecutive failures: `BatchFailurePolicy` and
`AbortBatchAfter`.

`EnqueueItem.queue` carries a durable queue override for one item or finalizer:
an explicit value writes `queue` and `queue_override` and pins the job for its
life across retries, reclaims, snoozes, operator retries, and dead-letter
redrive, while `None` leaves the item unpinned and uses the actor's declared
queue for first placement. There is no per-item opt-out for a set `queue`;
scalar `enqueue(..., durable=False)` is the first-placement-only form. An item
or finalizer targeting a retiring queue raises
`QueueRetiringError`, and `SubJobEnqueuer` rejects any queued `EnqueueItem` with
`ValueError` before backend I/O or buffer mutation.

The [Batch enqueue guide](../guides/jobs/batches.md) covers `enqueue_batch()`,
`enqueue_batch_streaming()`, `enqueue_batch_fast()`, failure policies,
finalizers, `get_batch()`, `lookup_batch()`, `wait_for_batch()`, and
`list_batches()`. The `BatchLookup`, `BatchFound`, `BatchMembersRetained`, and
`BatchNotRetained` result carriers are defined in `taskq.backend._protocol`
and re-exported from `taskq.backend` and `taskq`; they are not part of
`taskq.batch`. The [Clients
API reference](client.md) documents the client methods that accept `EnqueueItem`
objects.

::: taskq.batch
    options:
      members:
        - MAX_BATCH_SIZE
        - MIN_SNOOZE_INTERVAL
        - BatchCompletionStatus
        - BatchHandle
        - BatchSummary
        - EnqueueItem
        - apply_batch_terminal_outcome
        - decide_batch_status
        - wait_for_batch

::: taskq.batch_policy
    options:
      members:
        - AbortBatchAfter
        - BatchFailurePolicy
