# Operations

`taskq.timescale` owns TimescaleDB hypertable detection, conversion, retention
policy registration, and capability reporting. `taskq.audit` is the writer for
the `admin_audit` trail shared by the Admin UI, CLI, and workflow engine.

The [TimescaleDB guide](../guides/timescaledb.md) covers storage modes,
enabling hypertables, columnstore trade-offs, and turning the conversion off.
The [Admin UI guide](../guides/admin-ui.md#audit-trail) documents the audit
trail contract. The [Observability guide](../guides/observability.md) lists the
metrics and log events around both surfaces.

::: taskq.timescale
    options:
      members:
        - STORAGE_MODE_SUMMARY
        - HypertableReport
        - StorageMode
        - TimescaleCapability
        - TimescaleDBUnavailableError
        - clear_timescaledb_availability_cache
        - detect_storage_mode
        - disable_hypertables
        - enable_hypertables
        - probe_registered_policy_jobs
        - probe_timescale_capability
        - retention_policy_floor

::: taskq.audit
    options:
      members:
        - ACTION_ACTOR_DEREGISTER
        - ACTION_DLQ_DISCARD
        - ACTION_DLQ_REDRIVE
        - ACTION_JOB_BULK_CANCEL
        - ACTION_JOB_CANCEL
        - ACTION_JOB_RETRY
        - ACTION_JOB_SNOOZE
        - ACTION_QUEUE_PAUSE
        - ACTION_QUEUE_RESUME
        - ACTION_QUEUE_SET_MAX_CONCURRENT
        - ACTION_QUEUE_SET_MAX_CONCURRENT_PER_KEY
        - ACTION_RATE_LIMIT_RESET
        - ACTION_SCHEDULE_DISABLE
        - ACTION_SCHEDULE_ENABLE
        - ACTION_SCHEDULE_RUN
        - ACTION_SCHEDULE_SKIP
        - ANONYMOUS_SUBJECT
        - REASON_MAX_LENGTH
        - SUBJECT_MAX_LENGTH
        - TARGET_TYPE_ACTOR
        - TARGET_TYPE_DEAD_LETTER
        - TARGET_TYPE_JOB
        - TARGET_TYPE_JOB_SET
        - TARGET_TYPE_QUEUE
        - TARGET_TYPE_RATE_LIMIT_BUCKET
        - TARGET_TYPE_SCHEDULE
        - bound_reason
        - fold_principal_into_cancel_event
        - principal_subject
        - record_admin_action
        - record_admin_action_safe
