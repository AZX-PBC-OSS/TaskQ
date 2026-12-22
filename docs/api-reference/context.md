# Job Context

`taskq.context` defines the per-job execution context handed to actors:
`JobContext`, the `CancelOrigin` enum, and the `ItemOutcomes` tally returned
by `JobContext.for_each()`.

The [Actors guide](../guides/actors.md#jobcontext) covers the context fields,
`ctx.for_each()` per-item fault isolation, cancellation polling, and progress
reporting. The [Cancellation guide](../guides/cancellation.md) explains the
cooperative cancellation contract and the shutdown versus operator origins.

`JobContext.for_each()` is a method on the context and is not a module-level
export. The [Actors guide's per-item fault isolation
section](../guides/actors.md#per-item-fault-isolation-ctxfor_each) documents
`on_error`, `max_failures`, `abort_on`, and the control-flow signals that
always propagate.

::: taskq.context
    options:
      members:
        - CancelOrigin
        - ItemOutcomes
        - JobContext
