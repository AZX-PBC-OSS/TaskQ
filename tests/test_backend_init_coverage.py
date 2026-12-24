"""Coverage for ``taskq.backend.__init__`` lazy ``__getattr__`` re-exports.

The backend package re-exports protocol definitions eagerly and
``PostgresBackend`` lazily via ``__getattr__`` (to avoid importing
``asyncpg`` at package import time).  These tests verify the lazy
``PostgresBackend`` path resolves, unknown names raise ``AttributeError``,
and every name in ``__all__`` is importable from the package.
"""

import importlib

import pytest

import taskq.backend
from taskq.backend import (
    BACKEND_PROTOCOL_VERSION,
    CRON_OVERLAPS,
    TERMINAL_STATUSES,
    VALID_TRANSITIONS,
    AttemptOutcome,
    AttemptRow,
    Backend,
    BackendDeps,
    CancelFlag,
    CronOverlap,
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterOwnerKind,
    DeadLetterPage,
    DeadLetterReason,
    DeadLetterState,
    DeadLetterSummary,
    DiscardBatchResult,
    DstStrategy,
    EnqueueArgs,
    ErrorInfo,
    JobFilter,
    JobPage,
    JobRow,
    JobStatus,
    QueueDepthSummary,
    QueueSummary,
    RedriveBatchResult,
    RedriveOutcome,
    RedriveStatus,
    ScheduleRecord,
    WorkerFleetSummary,
    WorkerInfo,
    assert_valid_transition,
    clear_timescaledb_availability_cache,
    decode_cursor,
    encode_cursor,
    retention_policy_floor,
    validate_cron_overlap,
)


def test_postgres_backend_resolves_lazily() -> None:
    """``PostgresBackend`` resolves via ``__getattr__`` to the real class."""
    from taskq.backend.postgres import PostgresBackend

    resolved = taskq.backend.PostgresBackend  # type: ignore[attr-defined]  # Why: triggers __getattr__ lazy import path.
    assert resolved is PostgresBackend


def test_unknown_attribute_raises_attribute_error() -> None:
    """An attribute not provided by ``__getattr__`` raises AttributeError."""
    with pytest.raises(AttributeError, match=r"has no attribute"):
        _ = taskq.backend.does_not_exist  # type: ignore[attr-defined]


def test_all_names_importable() -> None:
    """Every name in ``__all__`` can be fetched from the package."""
    for name in taskq.backend.__all__:
        obj = getattr(taskq.backend, name)
        assert obj is not None, f"taskq.backend.{name} resolved to None"


def test_eager_reexports_match_submodules() -> None:
    """Eagerly imported names match their source submodule objects."""
    pairs: list[tuple[object, str, str]] = [
        (BACKEND_PROTOCOL_VERSION, "taskq.backend._protocol", "BACKEND_PROTOCOL_VERSION"),
        (AttemptOutcome, "taskq.backend._protocol", "AttemptOutcome"),
        (AttemptRow, "taskq.backend._protocol", "AttemptRow"),
        (Backend, "taskq.backend._protocol", "Backend"),
        (BackendDeps, "taskq.backend._protocol", "BackendDeps"),
        (CancelFlag, "taskq.backend._protocol", "CancelFlag"),
        (CRON_OVERLAPS, "taskq.backend._protocol", "CRON_OVERLAPS"),
        (CronOverlap, "taskq.backend._protocol", "CronOverlap"),
        (DstStrategy, "taskq.backend._protocol", "DstStrategy"),
        (EnqueueArgs, "taskq.backend._protocol", "EnqueueArgs"),
        (ErrorInfo, "taskq.backend._protocol", "ErrorInfo"),
        (JobFilter, "taskq.backend._protocol", "JobFilter"),
        (JobPage, "taskq.backend._protocol", "JobPage"),
        (JobRow, "taskq.backend._protocol", "JobRow"),
        (JobStatus, "taskq.backend._protocol", "JobStatus"),
        (QueueDepthSummary, "taskq.backend._protocol", "QueueDepthSummary"),
        (QueueSummary, "taskq.backend._protocol", "QueueSummary"),
        (WorkerFleetSummary, "taskq.backend._protocol", "WorkerFleetSummary"),
        (WorkerInfo, "taskq.backend._protocol", "WorkerInfo"),
        (ScheduleRecord, "taskq.backend._protocol", "ScheduleRecord"),
        (DeadLetterEntry, "taskq.dlq", "DeadLetterEntry"),
        (DeadLetterFilter, "taskq.dlq", "DeadLetterFilter"),
        (DeadLetterOwnerKind, "taskq.dlq", "DeadLetterOwnerKind"),
        (DeadLetterPage, "taskq.dlq", "DeadLetterPage"),
        (DeadLetterReason, "taskq.dlq", "DeadLetterReason"),
        (DeadLetterState, "taskq.dlq", "DeadLetterState"),
        (DeadLetterSummary, "taskq.dlq", "DeadLetterSummary"),
        (DiscardBatchResult, "taskq.dlq", "DiscardBatchResult"),
        (RedriveBatchResult, "taskq.dlq", "RedriveBatchResult"),
        (RedriveOutcome, "taskq.dlq", "RedriveOutcome"),
        (RedriveStatus, "taskq.dlq", "RedriveStatus"),
        (decode_cursor, "taskq.backend._cursor", "decode_cursor"),
        (encode_cursor, "taskq.backend._cursor", "encode_cursor"),
        (validate_cron_overlap, "taskq.backend._protocol", "validate_cron_overlap"),
        (TERMINAL_STATUSES, "taskq.backend.statemachine", "TERMINAL_STATUSES"),
        (VALID_TRANSITIONS, "taskq.backend.statemachine", "VALID_TRANSITIONS"),
        (assert_valid_transition, "taskq.backend.statemachine", "assert_valid_transition"),
        (
            clear_timescaledb_availability_cache,
            "taskq.backend._retention_floor",
            "clear_timescaledb_availability_cache",
        ),
        (
            retention_policy_floor,
            "taskq.backend._retention_floor",
            "retention_policy_floor",
        ),
    ]
    for obj, module_name, attr in pairs:
        direct = getattr(importlib.import_module(module_name), attr)
        assert obj is direct, f"{attr} from {module_name} differs from package re-export"
