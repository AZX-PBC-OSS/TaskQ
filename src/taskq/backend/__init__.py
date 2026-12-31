"""Backend protocol and data carriers for TaskQ.

Re-exports the :class:`Backend` protocol, dataclass carriers, and
``BACKEND_PROTOCOL_VERSION`` from :mod:`taskq.backend._protocol`, and
the concrete :class:`PostgresBackend` from :mod:`taskq.backend.postgres`.
Also re-exports state machine constants and the transition guard from
:mod:`taskq.backend.statemachine`, and the TimescaleDB retention-policy
floor helpers from :mod:`taskq.backend._retention_floor`
(``retention_policy_floor`` and ``clear_timescaledb_availability_cache``,
both also re-exported from :mod:`taskq.timescale`).

The protocol definitions live in a dedicated submodule so that concrete
backend implementations can import them without creating a circular
dependency through this re-export boundary.
"""

# pyright: reportUnsupportedDunderAll=false

from taskq.backend._cursor import (
    decode_batch_cursor,
    decode_cursor,
    encode_batch_cursor,
    encode_cursor,
)
from taskq.backend._protocol import (
    BACKEND_PROTOCOL_VERSION,
    CRON_OVERLAPS,
    EVENT_KIND_CANCEL_REQUEST,
    EVENT_KIND_DECISION,
    EVENT_KIND_HEARTBEAT_MISS,
    EVENT_KIND_PROGRESS,
    EVENT_KIND_STATE_CHANGE,
    ActorSnapshot,
    AttemptOutcome,
    AttemptRow,
    Backend,
    BackendDeps,
    BatchFound,
    BatchLookup,
    BatchMembersRetained,
    BatchNotRetained,
    BulkCancelResult,
    CancelFlag,
    CronOverlap,
    CronScheduleOwner,
    DstStrategy,
    EnqueueArgs,
    ErrorInfo,
    EventBatch,
    EventKind,
    EventRow,
    JobFilter,
    JobPage,
    JobRow,
    JobStatus,
    LongRunningJobEventsWriter,
    OperatorSnoozeRefusal,
    OperatorSnoozeResult,
    QueueDepthSummary,
    QueueSummary,
    ScheduleConvergenceResult,
    ScheduleDisabledBy,
    ScheduleRecord,
    SnoozeOutcome,
    WorkerFleetSummary,
    WorkerInfo,
    normalize_event_job_id_filter,
    normalize_event_string_filter,
    validate_cron_overlap,
    validate_event_poll_bounds,
)
from taskq.backend._retention_floor import (
    clear_timescaledb_availability_cache,
    retention_policy_floor,
)
from taskq.backend.statemachine import (
    ACTIVE_STATUSES,
    TERMINAL_STATUSES,
    VALID_TRANSITIONS,
    assert_valid_transition,
)
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterOwnerKind,
    DeadLetterPage,
    DeadLetterReason,
    DeadLetterState,
    DeadLetterSummary,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
    RedriveStatus,
)


def __getattr__(name: str) -> object:
    if name == "PostgresBackend":
        from taskq.backend.postgres import PostgresBackend

        return PostgresBackend
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [  # pyright: ignore[reportUnsupportedDunderAll]  # Why: __getattr__ lazily provides PostgresBackend at module level
    "ACTIVE_STATUSES",
    "BACKEND_PROTOCOL_VERSION",
    "CRON_OVERLAPS",
    "EVENT_KIND_CANCEL_REQUEST",
    "EVENT_KIND_DECISION",
    "EVENT_KIND_HEARTBEAT_MISS",
    "EVENT_KIND_PROGRESS",
    "EVENT_KIND_STATE_CHANGE",
    "TERMINAL_STATUSES",
    "VALID_TRANSITIONS",
    "ActorSnapshot",
    "AttemptOutcome",
    "AttemptRow",
    "Backend",
    "BackendDeps",
    "BatchFound",
    "BatchLookup",
    "BatchMembersRetained",
    "BatchNotRetained",
    "BulkCancelResult",
    "CancelFlag",
    "CronOverlap",
    "CronScheduleOwner",
    "DeadLetterEntry",
    "DeadLetterFilter",
    "DeadLetterOwnerKind",
    "DeadLetterPage",
    "DeadLetterReason",
    "DeadLetterState",
    "DeadLetterSummary",
    "DiscardBatchResult",
    "DstStrategy",
    "EnqueueArgs",
    "ErrorInfo",
    "EventBatch",
    "EventKind",
    "EventRow",
    "JobFilter",
    "JobPage",
    "JobRow",
    "JobStatus",
    "LongRunningJobEventsWriter",
    "OperatorSnoozeRefusal",
    "OperatorSnoozeResult",
    "PostgresBackend",
    "QueueDepthSummary",
    "QueueSummary",
    "RedriveBatchResult",
    "RedriveOutcome",
    "RedriveStatus",
    "ScheduleConvergenceResult",
    "ScheduleDisabledBy",
    "ScheduleRecord",
    "SnoozeOutcome",
    "WorkerFleetSummary",
    "WorkerInfo",
    "assert_valid_transition",
    "clear_timescaledb_availability_cache",
    "decode_batch_cursor",
    "decode_cursor",
    "encode_batch_cursor",
    "encode_cursor",
    "normalize_event_job_id_filter",
    "normalize_event_string_filter",
    "retention_policy_floor",
    "validate_cron_overlap",
    "validate_event_poll_bounds",
]
