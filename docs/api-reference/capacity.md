# Capacity and Queue Controls

`taskq.actor_config` defines the stored actor configuration carrier and its
validation helpers. `taskq.actor_config_ops` is the operator surface for
reading and tuning `actor_config` rows, deregistering actors, and moving actors
between queues. `taskq.queue_capacity` implements per-queue worker capacity
budgets and the deficit round-robin planner. `taskq.worker.queue_ops` is the
operator surface for `queues` rows: dispatch mode, queue and partition caps,
pause state, and retirement state.

The [Concurrency and fairness guide](../guides/concurrency-and-fairness.md)
maps each control to the problem it solves. The [Rate limiting
guide](../guides/rate-limiting.md) covers reservations, queue caps, and
per-partition budgets. The [Actors guide](../guides/actors.md#who-owns-capacity)
explains capacity ownership.

**Queue retirement lifecycle.** `set_queue_retiring`, `unretire_queue`, and
`retire_queue` write `queues.retiring_at`, exposed as `QueueRow.retiring_at`
(`None` while the queue accepts placements); the `jobs` placement fence refuses
new placements into a retiring queue with `QueueRetiringError`, while existing
rows keep draining. `retire_queue` raises `QueueRetirementBlockedError` while
any `actor_config.queue` row still assigns the queue, and
`QueueRetirementSchemaError` before the `01.00.61_12` assignment fence exists.
Apply the post phase after the previous release's workers are gone, then retry.
`queue_retirement_status`
and `queue_retirement_statuses` are the bounded per-category blocker reads shared
by the CLI, Admin UI, and Doctor: blockers are actor assignments, hot override
rows in any status, non-override producer pending or scheduled rows, and
assignment-routed pending or scheduled rows. `retarget_queue_overrides` rewrites
or clears `jobs.queue_override` in bounded committed batches, preserving the
`jobs.queue` placement label and waking the target queue (or broadcasting on
clear). `InMemoryBackend` mirrors `set_queue_retiring`, `queue_retirement_status`,
`queue_retirement_statuses`, and `retarget_queue_overrides` for tests. See the
[Queues CLI section](../guides/cli.md#retire-a-queue-and-retarget-overrides) and
[Upgrading: 01.00.61](../guides/upgrading/migrations.md#durable-queue-overrides-and-retirement-fence-010061).

::: taskq.actor_config
    options:
      members:
        - ActorConfig
        - actor_config_from_ref
        - Unset
        - UNSET
        - CapacityOwner
        - CAPACITY_OWNER_OPERATOR
        - CAPACITY_OWNER_CODE
        - CAPACITY_FIELDS
        - MAX_ACTOR_RETENTION_DAYS
        - encode_actor_tags_json
        - validate_capacity_owner
        - normalize_retention_days

::: taskq.actor_config_ops
    options:
      members:
        - UNSET
        - ActorConfigRow
        - ActorQueueMoveResult
        - DeregisterResult
        - Unset
        - deregister_actor
        - get_actor_config
        - list_actor_configs
        - list_actor_summaries
        - move_actor_queue
        - set_actor_config_capacity

::: taskq.queue_capacity
    options:
      members:
        - BudgetedDispatchState
        - BudgetedPassStage
        - Pass1Plan
        - QueueCapacityBudgets
        - QueueCapacityPolicy
        - QueueCapacityValidationError
        - QueueWakeSignal
        - allocate_drr
        - execute_budgeted_round
        - parse_queue_int_mapping
        - plan_pass1
        - validate_queue_int_mapping

::: taskq.queue_retirement
    options:
      members:
        - QUEUE_RETIREMENT_BLOCKER_CAP
        - OverrideRetargetResult
        - QueueRetirementStatus

::: taskq.worker.queue_ops
    options:
      members:
        - DEFAULT_QUEUE_MODE
        - QUEUE_MODES
        - OverrideRetargetResult
        - QueueRetirementStatus
        - QueueRow
        - get_queue
        - list_queues
        - queue_retirement_status
        - queue_retirement_statuses
        - retarget_queue_overrides
        - retire_queue
        - set_queue_max_concurrent
        - set_queue_max_concurrent_per_key
        - set_queue_mode
        - set_queue_paused
        - set_queue_retiring
        - unretire_queue
