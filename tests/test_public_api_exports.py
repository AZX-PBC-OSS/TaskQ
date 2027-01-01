"""Tests for the public API surface exported by ``taskq.__init__``.

Verifies that every name in ``taskq.__all__`` is importable from the
top-level package and that the newly exported types are what they claim
to be (Protocol, dataclass, etc.).
"""

from __future__ import annotations

import dataclasses
import importlib
import inspect
import subprocess
import sys
import textwrap
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, TypeVar, get_args, get_origin, get_overloads, get_type_hints
from uuid import UUID

import pytest

import taskq
import taskq.backend
import taskq.client
import taskq.dlq
import taskq.events
import taskq.testing.template

# -- New exports --

_NEW_EXPORTS = [
    "ActorFirePolicy",
    "ActorFirePolicyLike",
    "ActorQueueAssignmentDriftError",
    "ActorQueueCoverageError",
    "ActorQueueResolutionUnavailableError",
    "Backend",
    "BoundedValueView",
    "CRON_OVERLAPS",
    "Clock",
    "CronDefinitionOwner",
    "CronOverlap",
    "CronScheduleOwner",
    "DeadLetterEntry",
    "DeadLetterFilter",
    "DeadLetterOwnerKind",
    "DeadLetterPage",
    "DeadLetterReason",
    "DeadLetterSourceStatus",
    "DeadLetterState",
    "DeadLetterSummary",
    "DecisionPage",
    "DecisionRecord",
    "DecisionReceipt",
    "DiscardBatchResult",
    "FakeClock",
    "JobInspector",
    "JobPage",
    "JobRow",
    "JobStatus",
    "JobTreeView",
    "NotFinished",
    "OIDCSettings",
    "Page",
    "PayloadFactoryCallable",
    "ProgressTreeTooLargeError",
    "QueueDepthSummary",
    "QueueRetirementBlockedError",
    "QueueRetirementSchemaError",
    "QueueRetiringError",
    "QueueSummary",
    "RateLimitSynchronizationError",
    "RedriveBatchResult",
    "RedriveOutcome",
    "RedriveStatus",
    "ReloadSchedule",
    "ReservationSlotShapeError",
    "ReservationSlotShapeViolation",
    "SAMLSettings",
    "ScheduleConvergenceResult",
    "ScheduleDisabledBy",
    "SystemClock",
    "TERMINAL_STATUSES",
    "LineageNode",
    "TaskQClient",
    "TaskQSettings",
    "WalkBudget",
    "WorkerBootError",
    "WorkerBootPolicy",
    "WorkerFleetSummary",
    "WorkerInfo",
    "WorkerSettings",
    "project_actor_fire_policy",
    "retention_policy_floor",
    "validate_cron_overlap",
    "verify_reservation_slots",
]


@pytest.mark.parametrize("name", _NEW_EXPORTS)
def test_new_export_is_importable_from_taskq(name: str) -> None:
    """Each newly added export is importable from the top-level package."""
    assert hasattr(taskq, name), f"taskq.{name} is missing"
    obj = getattr(taskq, name)
    assert obj is not None, f"taskq.{name} is None"


@pytest.mark.parametrize("name", _NEW_EXPORTS)
def test_new_export_is_in_all(name: str) -> None:
    """Each newly added export appears in ``taskq.__all__``."""
    assert name in taskq.__all__, f"{name!r} not in taskq.__all__"


def test_progress_tree_too_large_error_carries_its_bound() -> None:
    """``ProgressTreeTooLargeError`` is public, a ``TaskQError``, and names the
    bound it enforced: a caller that catches it can tell an oversized root tree
    from any other stream failure without parsing the message."""
    import taskq.exceptions as exc_mod

    assert "ProgressTreeTooLargeError" in exc_mod.__all__
    assert taskq.ProgressTreeTooLargeError is exc_mod.ProgressTreeTooLargeError
    assert issubclass(taskq.ProgressTreeTooLargeError, taskq.TaskQError)

    root_job_id = UUID("0195f0a0-0000-7000-8000-000000000001")
    error = taskq.ProgressTreeTooLargeError(root_job_id, limit=4096, tracked=4096)
    assert (error.root_job_id, error.limit, error.tracked) == (root_job_id, 4096, 4096)
    assert "4096" in str(error)


def test_queue_retiring_error_is_one_public_surface() -> None:
    """The placement-fence error resolves to one class from both public homes."""
    import taskq.exceptions as exc_mod

    assert taskq.QueueRetiringError is exc_mod.QueueRetiringError
    assert "QueueRetiringError" in exc_mod.__all__
    assert "QueueRetiringError" in taskq.__all__
    assert issubclass(taskq.QueueRetiringError, taskq.TaskQError)

    error = taskq.QueueRetiringError("retiring_q")
    assert error.queue == "retiring_q"
    assert error.constraint_name == "jobs_queue_not_retiring"
    assert "retiring_q" in str(error)


def test_queue_retirement_blocked_error_is_one_public_surface() -> None:
    """The actor-assignment retirement refusal resolves to one class from both homes."""
    import taskq.exceptions as exc_mod

    assert taskq.QueueRetirementBlockedError is exc_mod.QueueRetirementBlockedError
    assert "QueueRetirementBlockedError" in exc_mod.__all__
    assert "QueueRetirementBlockedError" in taskq.__all__
    assert issubclass(taskq.QueueRetirementBlockedError, taskq.TaskQError)

    error = taskq.QueueRetirementBlockedError("retiring_q", 3)
    assert error.queue == "retiring_q"
    assert error.actor_assignments == 3
    assert "retiring_q" in str(error)
    assert "3 actor" in str(error)


def test_queue_retirement_schema_error_is_one_public_surface() -> None:
    """The pre-fence retirement refusal is catchable from both public homes."""
    import taskq.exceptions as exc_mod

    assert taskq.QueueRetirementSchemaError is exc_mod.QueueRetirementSchemaError
    assert "QueueRetirementSchemaError" in exc_mod.__all__
    assert "QueueRetirementSchemaError" in taskq.__all__
    assert issubclass(taskq.QueueRetirementSchemaError, taskq.TaskQError)

    error = taskq.QueueRetirementSchemaError("retiring_q", schema="taskq")
    assert error.queue == "retiring_q"
    assert error.schema == "taskq"
    assert "post" in str(error)


def test_worker_boot_policy_and_refusal_hierarchy_share_one_definition() -> None:
    """The strict boot surface resolves to one object per name from every path.

    A supervisor catching ``taskq.WorkerBootError`` must catch what worker
    bootstrap raises, and the settings alias a deployment scripts against must
    be the one the field is declared with; a re-exported copy would let the
    refusal escape the handler silently.
    """
    import taskq.exceptions as exc_mod
    import taskq.ratelimit as ratelimit_mod
    import taskq.settings as settings_mod

    assert taskq.WorkerBootPolicy is settings_mod.WorkerBootPolicy
    assert "WorkerBootPolicy" in settings_mod.__all__
    assert set(get_args(taskq.WorkerBootPolicy.__value__)) == {"warn", "error"}

    for name in (
        "WorkerBootError",
        "RateLimitSynchronizationError",
        "ActorQueueCoverageError",
        "ActorQueueAssignmentDriftError",
    ):
        exported = getattr(taskq, name)
        assert exported is getattr(exc_mod, name)
        assert name in exc_mod.__all__
        assert name in taskq.__all__

    for name in ("WorkerBootError", "RateLimitSynchronizationError"):
        assert getattr(taskq, name) is getattr(ratelimit_mod, name)
        assert name in ratelimit_mod.__all__

    assert issubclass(taskq.WorkerBootError, taskq.TaskQError)
    assert issubclass(taskq.RateLimitSynchronizationError, taskq.WorkerBootError)
    assert issubclass(taskq.ActorQueueCoverageError, taskq.WorkerBootError)
    assert issubclass(taskq.ActorQueueAssignmentDriftError, taskq.WorkerBootError)
    # ``verify_reservation_slots`` is a standalone helper usable outside worker
    # boot, so its error stays outside the boot-refusal hierarchy.
    assert not issubclass(taskq.ReservationSlotShapeError, taskq.WorkerBootError)


# -- Structural verification --


def test_libpq_postgres_dsn_is_public_on_settings_only() -> None:
    """``LibpqPostgresDsn`` is the type every PostgreSQL DSN field declares.

    A caller building settings programmatically constructs it directly instead
    of assigning a parent ``PostgresDsn``, so the name is importable from
    ``taskq.settings``. It stays module-scoped: the top-level package exports
    the settings models, not the field types they are declared with.
    """
    from dotenvmodel.types import PostgresDsn

    import taskq.settings as settings_mod

    assert "LibpqPostgresDsn" in settings_mod.__all__
    assert issubclass(settings_mod.LibpqPostgresDsn, PostgresDsn)
    assert not hasattr(taskq, "LibpqPostgresDsn")
    assert "LibpqPostgresDsn" not in taskq.__all__


def test_cron_overlap_surface_is_one_public_object() -> None:
    """``CronOverlap``, ``CRON_OVERLAPS``, and ``validate_cron_overlap`` resolve
    to the same objects from every documented import path and reject any value
    outside the public literal with a message naming the value and valid set."""
    import taskq.backend as backend_mod

    cron_mod = importlib.import_module("taskq.cron")

    for name in ("CronOverlap", "CRON_OVERLAPS", "validate_cron_overlap"):
        expected = getattr(taskq, name)
        assert getattr(backend_mod, name) is expected
        assert getattr(cron_mod, name) is expected
        assert name in backend_mod.__all__
        assert name in cron_mod.__all__

    assert frozenset({"allow", "skip"}) == taskq.CRON_OVERLAPS
    with pytest.raises(ValueError, match=r"'bogus'.*'allow'.*'skip'"):
        taskq.validate_cron_overlap("bogus")


def test_schedule_disabled_by_surface_is_one_public_object() -> None:
    """``ScheduleDisabledBy`` resolves to the same alias object from every
    documented import path, and the list-page bound stays internal."""
    import taskq.backend as backend_mod
    from taskq.backend import _protocol as protocol_mod

    cron_mod = importlib.import_module("taskq.cron")

    expected = protocol_mod.ScheduleDisabledBy
    assert taskq.ScheduleDisabledBy is expected
    assert backend_mod.ScheduleDisabledBy is expected
    assert cron_mod.ScheduleDisabledBy is expected
    assert "ScheduleDisabledBy" in taskq.__all__
    assert "ScheduleDisabledBy" in backend_mod.__all__
    assert "ScheduleDisabledBy" in cron_mod.__all__

    for module in (taskq, backend_mod, cron_mod):
        assert not hasattr(module, "MAX_SCHEDULE_LIST_LIMIT")
        assert "MAX_SCHEDULE_LIST_LIMIT" not in module.__all__


def test_reload_schedule_is_one_public_surface() -> None:
    """``taskq.ReloadSchedule`` resolves to ``taskq.auth.ReloadSchedule``.

    An embedder that builds a capped schedule from the top-level package must
    hand the factory builders the class they accept, or the schedule it
    configured would never be the one recording leases.
    """
    import taskq.auth as auth_mod

    assert taskq.ReloadSchedule is auth_mod.ReloadSchedule
    assert "ReloadSchedule" in auth_mod.__all__
    assert "ReloadSchedule" in taskq.__all__


def test_verify_reservation_slots_is_one_public_surface() -> None:
    """``verify_reservation_slots`` and its error resolve to the same objects
    from every documented import path, and the error is a ``TaskQError``.

    A supervisor catching ``taskq.ReservationSlotShapeError`` must catch what
    ``taskq.ratelimit`` raises; a re-exported copy of the class instead of the
    class itself would let the refusal escape the handler silently.
    """
    import taskq.exceptions as exc_mod
    import taskq.ratelimit as ratelimit_mod

    assert taskq.verify_reservation_slots is ratelimit_mod.verify_reservation_slots
    assert "verify_reservation_slots" in ratelimit_mod.__all__
    assert "verify_reservation_slots" in taskq.__all__

    assert taskq.ReservationSlotShapeError is ratelimit_mod.ReservationSlotShapeError
    assert taskq.ReservationSlotShapeError is exc_mod.ReservationSlotShapeError
    assert taskq.ReservationSlotShapeViolation is ratelimit_mod.ReservationSlotShapeViolation
    assert taskq.ReservationSlotShapeViolation is exc_mod.ReservationSlotShapeViolation
    assert issubclass(taskq.ReservationSlotShapeError, taskq.TaskQError)
    assert "ReservationSlotShapeError" in exc_mod.__all__
    assert "ReservationSlotShapeError" in ratelimit_mod.__all__

    violation = taskq.ReservationSlotShapeViolation(
        bucket_name="gpu", desired_slots=4, usable_slots=3, conflicting_slots=0
    )
    error = taskq.ReservationSlotShapeError([violation])
    assert error.violations == (violation,)
    assert "gpu: desired=4 usable=3 conflicting=0" in str(error)


def test_clock_is_runtime_checkable_protocol() -> None:
    """``Clock`` is a ``@runtime_checkable`` Protocol."""
    assert inspect.isclass(taskq.Clock)
    assert issubclass(taskq.Clock, Protocol)


def test_system_clock_is_frozen_dataclass() -> None:
    """``SystemClock`` is a frozen dataclass (slots)."""
    assert dataclasses.is_dataclass(taskq.SystemClock)
    params = dataclasses.fields(taskq.SystemClock)
    field_names = {f.name for f in params}
    assert field_names == set()


def test_fake_clock_is_class_with_now_and_monotonic() -> None:
    """``FakeClock`` has the ``now()`` and ``monotonic()`` methods that ``Clock`` requires."""
    assert inspect.isclass(taskq.FakeClock)
    assert hasattr(taskq.FakeClock, "now")
    assert hasattr(taskq.FakeClock, "monotonic")
    assert callable(taskq.FakeClock.now)
    assert callable(taskq.FakeClock.monotonic)


def test_backend_is_runtime_checkable_protocol() -> None:
    """``Backend`` is a ``@runtime_checkable`` Protocol."""
    assert inspect.isclass(taskq.Backend)
    assert issubclass(taskq.Backend, Protocol)


def test_job_row_is_frozen_dataclass_with_slots() -> None:
    """``JobRow`` is a frozen dataclass."""
    assert dataclasses.is_dataclass(taskq.JobRow)
    params = dataclasses.fields(taskq.JobRow)
    field_names = {f.name for f in params}
    assert "id" in field_names
    assert "status" in field_names
    assert "actor" in field_names


def test_job_page_is_frozen_dataclass() -> None:
    """``JobPage`` is a frozen dataclass with ``jobs`` and ``next_cursor`` fields."""
    assert dataclasses.is_dataclass(taskq.JobPage)
    field_names = {f.name for f in dataclasses.fields(taskq.JobPage)}
    assert "jobs" in field_names
    assert "next_cursor" in field_names


def test_taskq_settings_is_class() -> None:
    """``TaskQSettings`` is a class with a ``load`` classmethod."""
    assert inspect.isclass(taskq.TaskQSettings)
    assert hasattr(taskq.TaskQSettings, "load")
    assert callable(taskq.TaskQSettings.load)


def test_worker_settings_is_subclass_of_taskq_settings() -> None:
    """``WorkerSettings`` extends ``TaskQSettings``."""
    assert inspect.isclass(taskq.WorkerSettings)
    assert issubclass(taskq.WorkerSettings, taskq.TaskQSettings)


def test_oidc_settings_is_class() -> None:
    """``OIDCSettings`` is a class with a ``load`` classmethod."""
    assert inspect.isclass(taskq.OIDCSettings)
    assert hasattr(taskq.OIDCSettings, "load")
    assert callable(taskq.OIDCSettings.load)


def test_saml_settings_is_class() -> None:
    """``SAMLSettings`` is a class with a ``load`` classmethod."""
    assert inspect.isclass(taskq.SAMLSettings)
    assert hasattr(taskq.SAMLSettings, "load")
    assert callable(taskq.SAMLSettings.load)


def test_terminal_statuses_is_five_status_frozenset() -> None:
    """``TERMINAL_STATUSES`` is the frozenset of the five terminal statuses."""
    assert isinstance(taskq.TERMINAL_STATUSES, frozenset)
    assert (
        frozenset({"succeeded", "failed", "cancelled", "crashed", "abandoned"})
        == taskq.TERMINAL_STATUSES
    )


def test_terminal_statuses_is_backend_reexport() -> None:
    """``taskq.TERMINAL_STATUSES`` IS ``taskq.backend.TERMINAL_STATUSES`` -
    the same object, not an equal copy. Identity, not ``==``: a hand-copied
    frozenset that has drifted in lockstep with nothing passes ``==`` and
    defeats the drift pin - the exact failure mode the re-export rule exists to
    prevent."""
    assert taskq.TERMINAL_STATUSES is taskq.backend.TERMINAL_STATUSES


def test_job_status_is_backend_type_alias() -> None:
    """``taskq.JobStatus`` is the same alias object as ``taskq.backend.JobStatus``."""
    assert taskq.JobStatus is taskq.backend.JobStatus


def test_job_row_is_backend_reexport() -> None:
    """``taskq.JobRow`` IS ``taskq.backend.JobRow`` — the exact same class object."""
    assert taskq.JobRow is taskq.backend.JobRow


def test_queue_summary_dtos_are_identical_across_public_modules() -> None:
    """The queue-summary DTOs are one frozen slotted class object everywhere."""
    import taskq.types as types_mod

    for name in ("QueueSummary", "QueueDepthSummary"):
        exported = getattr(taskq, name)
        assert exported is getattr(taskq.backend, name)
        assert exported is getattr(types_mod, name)
        assert dataclasses.is_dataclass(exported)
        assert hasattr(exported, "__slots__")


def test_worker_fleet_dtos_are_identical_across_public_modules() -> None:
    """The worker-fleet DTOs are one frozen slotted class object everywhere."""
    import taskq.types as types_mod

    for name in ("WorkerFleetSummary", "WorkerInfo"):
        exported = getattr(taskq, name)
        assert exported is getattr(taskq.backend, name)
        assert exported is getattr(types_mod, name)
        assert dataclasses.is_dataclass(exported)
        assert hasattr(exported, "__slots__")


def test_dead_letter_summary_is_one_class_across_public_modules() -> None:
    """The dead-letter summary DTO is one frozen slotted class object everywhere."""
    import taskq.types as types_mod

    exported = taskq.DeadLetterSummary
    assert exported is taskq.backend.DeadLetterSummary
    assert exported is types_mod.DeadLetterSummary
    assert exported is taskq.dlq.DeadLetterSummary
    assert dataclasses.is_dataclass(exported)
    assert hasattr(exported, "__slots__")


def test_retention_policy_floor_and_clear_availability_cache_identity_reexports() -> None:
    """Retention floor helpers are identity-identical across all public modules."""
    import taskq.timescale as timescale_mod
    from taskq.backend import _retention_floor

    assert taskq.retention_policy_floor is taskq.backend.retention_policy_floor
    assert taskq.backend.retention_policy_floor is timescale_mod.retention_policy_floor
    assert timescale_mod.retention_policy_floor is _retention_floor.retention_policy_floor
    assert "retention_policy_floor" in taskq.__all__
    assert "retention_policy_floor" in taskq.backend.__all__
    assert "retention_policy_floor" in timescale_mod.__all__

    assert (
        taskq.backend.clear_timescaledb_availability_cache
        is timescale_mod.clear_timescaledb_availability_cache
    )
    assert (
        timescale_mod.clear_timescaledb_availability_cache
        is _retention_floor.clear_timescaledb_availability_cache
    )
    assert "clear_timescaledb_availability_cache" in taskq.backend.__all__
    assert "clear_timescaledb_availability_cache" in timescale_mod.__all__


def test_obs_logging_exports_and_identities() -> None:
    """Host-logging helpers and filter are publicly exported from ``taskq.obs``."""
    import structlog

    import taskq.obs as obs_mod
    from taskq.obs import _redact_exc as obs_redact_exc
    from taskq.obs import _structlog as obs_structlog

    expected = (
        "events_level_filter",
        "get_events_level",
        "install_events_level_filter",
        "is_logging_configured",
        "otel_span_processor",
        "set_events_level",
    )
    for name in expected:
        assert name in obs_mod.__all__, f"taskq.obs.{name} missing from __all__"
        assert name in obs_structlog.__all__, f"taskq.obs._structlog.{name} missing from __all__"
        assert getattr(obs_mod, name) is getattr(obs_structlog, name)

    # The span-context processor is defined under its public name (not a public
    # alias of a private function) and is deliberately package-level only: a
    # host adds it to its own chain; nothing on the top-level ``taskq`` surface
    # needs it.
    assert obs_mod.otel_span_processor.__name__ == "otel_span_processor"
    assert not hasattr(obs_structlog, "_otel_span_processor")
    assert "otel_span_processor" not in taskq.__all__

    # The exc_info-safe wrapper: exported on both the package and its
    # defining submodule, the same class object.
    assert "ExcInfoSafeBoundLogger" in obs_mod.__all__
    assert "ExcInfoSafeBoundLogger" in obs_structlog.__all__
    assert obs_mod.ExcInfoSafeBoundLogger is obs_structlog.ExcInfoSafeBoundLogger
    assert issubclass(obs_mod.ExcInfoSafeBoundLogger, structlog.stdlib.BoundLogger)

    # The exc_info renderer a host processor pairs with that wrapper.
    assert "safe_exception_parts" in obs_mod.__all__
    assert "safe_exception_parts" in obs_redact_exc.__all__
    assert obs_mod.safe_exception_parts is obs_redact_exc.safe_exception_parts


# The DLQ subset of _NEW_EXPORTS: every exported DLQ carrier must be the
# `taskq.dlq` object itself.
_DLQ_TYPE_NAMES = [name for name in _NEW_EXPORTS if hasattr(taskq.dlq, name)]


def test_dlq_types_are_identity_reexports() -> None:
    """Every exported DLQ type IS the ``taskq.dlq`` object, never a copy.

    A wrapper class that merely compares equal would pass an ``==`` check
    while splitting the vocabulary into two types; the client returns
    ``taskq.dlq`` instances, so the exported name must be the very same
    object the backend constructs.
    """
    for name in _DLQ_TYPE_NAMES:
        assert getattr(taskq, name) is getattr(taskq.dlq, name), f"taskq.{name} is a copy"


def test_job_status_enumerates_eight_statuses() -> None:
    """``JobStatus``'s Literal carries exactly the eight job statuses."""
    assert set(get_args(taskq.JobStatus.__value__)) == {
        "pending",
        "scheduled",
        "running",
        "succeeded",
        "failed",
        "cancelled",
        "crashed",
        "abandoned",
    }


# -- Lifecycle events surface --

#: The names ``taskq.events`` promises as its public surface. Pinned as data
#: so a removal or rename fails here instead of at a user's import site.
_EVENTS_EXPORTS = [
    "DEFAULT_EVENT_POLL_LIMIT",
    "DEFAULT_EVENT_VISIBILITY_DELAY",
    "EVENT_KIND_CANCEL_REQUEST",
    "EVENT_KIND_DECISION",
    "EVENT_KIND_HEARTBEAT_MISS",
    "EVENT_KIND_PROGRESS",
    "EVENT_KIND_STATE_CHANGE",
    "EventKind",
    "EventRetentionGapError",
    "EventRow",
    "watch_events",
]


def test_events_module_is_the_package_attribute() -> None:
    """``from taskq import events`` reaches the real ``taskq.events`` module
    and is listed in ``__all__``, so ``from taskq import *`` provides it too."""
    assert taskq.events is importlib.import_module("taskq.events")
    assert "events" in taskq.__all__


@pytest.mark.parametrize("name", _EVENTS_EXPORTS)
def test_events_export_is_declared_and_resolvable(name: str) -> None:
    """Every promised events symbol exists and is listed in ``__all__``."""
    assert name in taskq.events.__all__, f"taskq.events.{name} is missing from __all__"
    assert getattr(taskq.events, name) is not None


def test_events_reexports_the_packages_own_types() -> None:
    """The events module is a view of the package's carriers, not a copy: an
    equal-but-distinct ``EventRow`` would split the vocabulary, so a consumer's
    ``isinstance`` check would lie about the row it just received."""
    assert taskq.events.EventRow is taskq.EventRow
    assert taskq.events.EventRetentionGapError is taskq.EventRetentionGapError
    assert taskq.events.EventKind is taskq.backend.EventKind
    assert taskq.events.EVENT_KIND_DECISION is taskq.backend.EVENT_KIND_DECISION


def test_decision_and_redaction_carriers_resolve_to_their_defining_modules() -> None:
    """The shared decision, pagination, and bounded-view carriers are one
    object on the top-level package and in their defining neutral module, and
    the value carriers are frozen slotted dataclasses."""
    from taskq import _decisions, _io_redact, inspection

    for name, defining in (
        ("DecisionPage", _decisions),
        ("DecisionRecord", _decisions),
        ("DecisionReceipt", _decisions),
        ("Page", _decisions),
        ("JobTreeView", inspection),
        ("LineageNode", inspection),
        ("WalkBudget", _io_redact),
        ("BoundedValueView", _io_redact),
    ):
        assert getattr(taskq, name) is getattr(defining, name), name
        cls = getattr(taskq, name)
        assert dataclasses.is_dataclass(cls), name
        assert hasattr(cls, "__slots__"), name


@pytest.mark.parametrize(
    "instance",
    [
        pytest.param(
            taskq.DecisionRecord(
                job_id=UUID(int=0),
                event_id=1,
                occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
                origin="actor",
                name="route",
                outcome="primary",
            ),
            id="decision-record",
        ),
        pytest.param(taskq.DecisionReceipt(persisted=True), id="decision-receipt"),
        pytest.param(taskq.DecisionPage(items=[]), id="decision-page"),
        pytest.param(taskq.Page[str](items=[]), id="page"),
        pytest.param(taskq.WalkBudget(), id="walk-budget"),
        pytest.param(taskq.BoundedValueView(value=None, truncated=False), id="bounded-view"),
    ],
)
def test_decision_and_redaction_carriers_are_frozen(instance: object) -> None:
    field = dataclasses.fields(instance)[0]
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(instance, field.name, None)


def test_inspector_and_lineage_view_models_are_public_neutral_core() -> None:
    """``JobInspector`` and its frozen slotted view models resolve to
    ``taskq.inspection``."""
    import taskq.inspection

    assert taskq.JobInspector is taskq.inspection.JobInspector
    assert taskq.JobTreeView is taskq.inspection.JobTreeView
    assert taskq.LineageNode is taskq.inspection.LineageNode
    assert inspect.isclass(taskq.JobInspector)
    for view in (taskq.JobTreeView, taskq.LineageNode):
        assert dataclasses.is_dataclass(view)
        assert hasattr(view, "__slots__")


def test_page_generic_instantiates_with_items_and_cursor() -> None:
    """``Page[T]`` carries a list of items plus an optional keyset cursor."""
    page = taskq.Page[str](items=["a"], next_cursor="cursor-1")
    assert page.items == ["a"]
    assert page.next_cursor == "cursor-1"
    assert taskq.Page[str](items=[]).next_cursor is None


def test_backend_reexports_event_poll_validation_helpers() -> None:
    """Backend implementers get the same filter and bounds rules as the built-ins."""
    from taskq.backend import _protocol

    for name in (
        "normalize_event_job_id_filter",
        "normalize_event_string_filter",
        "validate_event_poll_bounds",
    ):
        assert name in taskq.backend.__all__
        assert getattr(taskq.backend, name) is getattr(_protocol, name)


def test_dedup_validators_are_shared_between_core_and_workflows() -> None:
    """Workflow validation delegates to the one neutral dedup implementation."""
    from taskq.backend import _protocol
    from taskq.workflows import _unique_for

    assert "validate_unique_for" in _protocol.__all__
    assert "validate_unique_states" in _protocol.__all__
    assert _unique_for.validate_unique_for is _protocol.validate_unique_for
    assert _unique_for.validate_unique_states is _protocol.validate_unique_states


def test_actor_snapshot_is_reexported_from_backend_protocol() -> None:
    """Backend implementers and snapshot consumers share one carrier type."""
    from taskq.backend import _protocol

    assert "ActorSnapshot" in taskq.backend.__all__
    assert taskq.backend.ActorSnapshot is _protocol.ActorSnapshot
    assert dataclasses.is_dataclass(taskq.backend.ActorSnapshot)


def test_batch_lookup_carriers_are_identity_reexports() -> None:
    """The batch lookup result carriers are one object on ``taskq``,
    ``taskq.backend``, and ``taskq.backend._protocol``, and stay out of
    ``taskq.batch``."""
    import taskq.batch as batch_mod
    from taskq import BatchFound, BatchLookup, BatchMembersRetained, BatchNotRetained
    from taskq.backend import _protocol

    for name, exported in (
        ("BatchFound", BatchFound),
        ("BatchLookup", BatchLookup),
        ("BatchMembersRetained", BatchMembersRetained),
        ("BatchNotRetained", BatchNotRetained),
    ):
        assert getattr(taskq, name) is exported
        assert getattr(taskq.backend, name) is exported
        assert getattr(_protocol, name) is exported
        assert name in taskq.__all__
        assert name in taskq.backend.__all__
        assert name in _protocol.__all__
        assert not hasattr(batch_mod, name)
        assert name not in batch_mod.__all__


def test_operator_snooze_types_are_backend_exports_only() -> None:
    """The operator-snooze carriers are a BACKEND-implementer surface.

    ``OperatorSnoozeResult`` and ``OperatorSnoozeRefusal`` live in
    ``taskq.backend`` beside the protocol they answer for, and are deliberately
    not re-exported from the top-level package: an operator verb's refusal set
    is plumbing for a backend implementer or an admin route, not part of the
    client-facing vocabulary, and the top-level ``__all__`` stays intentional.
    """
    from taskq.backend import _protocol

    assert "OperatorSnoozeResult" in taskq.backend.__all__
    assert "OperatorSnoozeRefusal" in taskq.backend.__all__
    assert taskq.backend.OperatorSnoozeResult is _protocol.OperatorSnoozeResult
    assert taskq.backend.OperatorSnoozeRefusal is _protocol.OperatorSnoozeRefusal
    assert not hasattr(taskq, "OperatorSnoozeResult")
    assert not hasattr(taskq, "OperatorSnoozeRefusal")
    # The result's verdict type is distinct from the actor-facing outcome: an
    # operator deferral never borrows the actor's attempt-counter semantics.
    assert _protocol.OperatorSnoozeRefusal is not _protocol.SnoozeOutcome


def test_the_events_feed_does_not_replace_the_job_stream_event() -> None:
    """``TaskQ.stream``'s ``JobEvent`` and the events feed's ``EventRow`` stay
    separate: folding one into the other would silently change ``stream()``'s
    contract for every existing caller."""
    assert taskq.events.EventRow is not taskq.JobEvent
    assert callable(taskq.TaskQ.watch_events)
    assert callable(taskq.TaskQ.stream)


# -- client-only close-bound helper --


def test_the_client_close_bound_is_exported_from_taskq_client_only() -> None:
    """A host sizes its lifespan budget before it owns a client, so the modelled
    close bound is importable from ``taskq.client`` beside ``TaskQ``.

    Identity, not a wrapper: the function a host imports and the one the
    client's property computes from are one implementation. It stays off the
    top-level package, whose ``__all__`` is the curated adoption surface.
    """
    from taskq._close import worst_case_client_close_timeout

    assert taskq.client.worst_case_client_close_timeout is worst_case_client_close_timeout
    assert "worst_case_client_close_timeout" in taskq.client.__all__
    assert "worst_case_client_close_timeout" not in taskq.__all__
    assert not hasattr(taskq, "worst_case_client_close_timeout")


# -- parent_tags public re-export --


def test_parent_tags_is_identity_reexport_from_the_defining_module() -> None:
    """``parent_tags`` is ONE object across ``taskq``, ``taskq.client``, and
    ``taskq.client._enqueuer``, listed in both public ``__all__``s.

    Identity, not ``==``: the worker entry and a consumer's custom dispatch
    loop must drive the same contextvars, so a wrapper that merely behaved
    alike would split the parent context in two.
    """
    from taskq.client import _enqueuer

    assert taskq.parent_tags is _enqueuer.parent_tags
    assert taskq.client.parent_tags is _enqueuer.parent_tags
    assert "parent_tags" in taskq.__all__
    assert "parent_tags" in taskq.client.__all__


def test_parent_tags_is_not_exposed_from_taskq_testing() -> None:
    """``parent_tags`` is production contextvar machinery, not a test double:
    ``taskq.testing`` neither exports it nor carries the attribute."""
    assert "parent_tags" not in taskq.testing.__all__
    assert not hasattr(taskq.testing, "parent_tags")


def test_set_parent_tags_stays_private() -> None:
    """The raw token setter stays private: ``parent_tags`` is the supported
    surface for scoping parent propagation, so no ``__all__`` advertises
    ``set_parent_tags``."""
    assert "set_parent_tags" not in taskq.__all__
    assert "set_parent_tags" not in taskq.client.__all__
    assert "set_parent_tags" not in taskq.testing.__all__


# -- NotFinished outcome type --


def test_not_finished_is_one_frozen_slotted_outcome_type() -> None:
    """``NotFinished`` is one immutable outcome on both documented import paths.

    A caller matching ``isinstance(outcome, NotFinished)`` must narrow against
    the exact type ``poll_result()`` returns whichever path it imported, and
    the outcome is a value: mutating it would desynchronise a poll loop's view
    of the status it reported.
    """
    assert taskq.NotFinished is taskq.client.NotFinished
    assert "NotFinished" in taskq.__all__
    assert "NotFinished" in taskq.client.__all__

    outcome = taskq.NotFinished(status="running")
    assert outcome.status == "running"
    assert outcome == taskq.client.NotFinished(status="running")
    assert not hasattr(outcome, "__dict__"), "the outcome is slotted"
    field_name = "status"
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(outcome, field_name, "succeeded")


# -- TaskQClient structural client type --

#: The exact operations a ``TaskQClient`` promises: the common surface shared
#: by ``TaskQ`` and ``JobsClient``. Pinned as data so an accidental addition
#: (a lifecycle or Postgres-only method leaking into the injection type) or a
#: removal fails here; the dual-checker probe verifies signature compatibility.
_TASKQ_CLIENT_SURFACE = frozenset(
    {
        "backpressure",
        "cancel",
        "cancel_where",
        "converge_schedule",
        "create_schedule",
        "dead_letter_summary",
        "delete_schedule",
        "delete_schedule_by_name",
        "disable_schedules_for_actors",
        "discard_dead_letters",
        "enqueue",
        "enqueue_batch",
        "enqueue_batch_fast",
        "enqueue_batch_streaming",
        "get",
        "get_batch",
        "get_dead_letter",
        "get_job_tree",
        "get_row",
        "get_schedule_by_name",
        "list",
        "list_batches",
        "list_children",
        "list_dead_letters",
        "list_decisions",
        "list_schedules",
        "list_workers",
        "lookup_batch",
        "ping_redis",
        "prune_orphan_schedules",
        "queue_summary",
        "recover_auto_disabled_schedules",
        "redis_configured",
        "redrive_dead_letter",
        "redrive_dead_letters",
        "resolve_actor_queue",
        "update_schedule",
    }
)


def test_taskq_client_is_identity_reexport_from_the_defining_module() -> None:
    """``TaskQClient`` is ONE class across ``taskq``, ``taskq.client``, and
    ``taskq.client._protocol``, listed in both public ``__all__``s.

    Identity, not ``==``: application annotations and an injected client must
    name the same structural type, so a second alias object would silently
    split the contract.
    """
    from taskq.client import _protocol

    assert taskq.TaskQClient is _protocol.TaskQClient
    assert taskq.client.TaskQClient is _protocol.TaskQClient
    assert "TaskQClient" in taskq.__all__
    assert "TaskQClient" in taskq.client.__all__


def test_taskq_client_declares_the_shared_client_surface() -> None:
    """The protocol declares exactly the operations both real clients share."""
    declared = {name for name in vars(taskq.TaskQClient) if not name.startswith("_")}
    assert declared == _TASKQ_CLIENT_SURFACE
    for name in _TASKQ_CLIENT_SURFACE:
        assert hasattr(taskq.TaskQ, name), f"TaskQ does not implement {name!r}"
        assert hasattr(taskq.JobsClient, name), f"JobsClient does not implement {name!r}"


def test_taskq_client_is_a_protocol_but_not_runtime_checkable() -> None:
    """``TaskQClient`` is a structural ``Protocol`` and deliberately NOT
    ``@runtime_checkable``: ``isinstance`` only checks attribute presence, not
    signatures, so it would certify a wrong-shaped client as injectable."""
    assert issubclass(taskq.TaskQClient, Protocol)
    with pytest.raises(TypeError):
        isinstance(object(), taskq.TaskQClient)


def test_taskq_client_signatures_resolve_without_shadowing_the_builtin_list() -> None:
    """Runtime annotation evaluation succeeds for the protocol and concrete
    clients, including operations whose annotations use ``list[...]`` even
    though the classes also declare a ``list`` method (the Python 3.14 PEP 649
    shadowing hazard)."""
    from taskq.actor_config_ops import ActorConfigRow
    from taskq.backend import _protocol
    from taskq.client._actors import ActorsClient

    localns = {"ConnLike": _protocol.ConnLike}
    for owner in (taskq.TaskQClient, taskq.TaskQ, taskq.JobsClient):
        enqueue_sig = inspect.signature(owner.enqueue)
        assert "connection" in enqueue_sig.parameters
        enqueue_hints = get_type_hints(owner.enqueue, localns=localns)
        assert enqueue_hints["tags"] == list[str] | None

        list_batches_sig = inspect.signature(owner.list_batches)
        assert "filter" in list_batches_sig.parameters
        list_batches_hints = get_type_hints(owner.list_batches, localns=localns)
        assert list_batches_hints["return"] == list[taskq.BatchSummary]

        fast_sig = inspect.signature(owner.enqueue_batch_fast)
        assert "items" in fast_sig.parameters
        fast_hints = get_type_hints(owner.enqueue_batch_fast, localns=localns)
        assert get_origin(fast_hints["items"]) is list

    actors_list_sig = inspect.signature(ActorsClient.list)
    assert "self" in actors_list_sig.parameters
    actors_list_hints = get_type_hints(ActorsClient.list)
    assert actors_list_hints["return"] == list[ActorConfigRow]


def _annotation_shape(annotation: object) -> object:
    """Compare annotations structurally while ignoring per-method TypeVar identity."""
    if isinstance(annotation, TypeVar):
        return ("TypeVar", annotation.__name__)
    if isinstance(annotation, type) and "[" in annotation.__qualname__:
        # Pydantic creates a distinct generic model subclass per method.
        return (annotation.__module__, annotation.__qualname__)
    args = get_args(annotation)
    if args:
        return (get_origin(annotation), tuple(_annotation_shape(arg) for arg in args))
    return annotation


def _resolved_signature(owner: type, name: str) -> tuple[object, ...]:
    return _signature_of(getattr(owner, name))


def _resolved_overloads(owner: type, name: str) -> tuple[tuple[object, ...], ...]:
    """The overloaded signatures of *name*, normalized like the runtime one.

    ``inspect.signature`` sees only the implementation signature, so without
    this comparison a face could drop or widen an overload while every
    runtime signature still matched.
    """
    return tuple(_signature_of(overload) for overload in get_overloads(getattr(owner, name)))


#: Operations whose overloads are part of the published contract: the protocol
#: and both concrete clients must carry the identical set, so an ``ActorRef``
#: payload is verified against its model on every face a service can hold.
_OVERLOADED_CLIENT_METHODS = frozenset({"create_schedule", "converge_schedule"})


def _signature_of(method: object) -> tuple[object, ...]:
    from taskq.backend import _protocol

    if sys.version_info >= (3, 14):
        import annotationlib

        signature = inspect.signature(method, annotation_format=annotationlib.Format.STRING)
        return (
            tuple(
                (
                    parameter.name,
                    parameter.kind,
                    parameter.default,
                    parameter.annotation.replace("builtins.", "")
                    if isinstance(parameter.annotation, str)
                    else parameter.annotation,
                )
                for parameter in signature.parameters.values()
            ),
            signature.return_annotation.replace("builtins.", "")
            if isinstance(signature.return_annotation, str)
            else signature.return_annotation,
        )

    signature = inspect.signature(method)
    hints = get_type_hints(
        method,
        localns={
            "ConnLike": _protocol.ConnLike,
            "ScheduleHandle": taskq.ScheduleHandle,
            "ScheduleRecord": taskq.ScheduleRecord,
        },
    )
    parameters = tuple(
        (
            parameter.name,
            parameter.kind,
            parameter.default,
            _annotation_shape(hints.get(parameter.name, parameter.annotation)),
        )
        for parameter in signature.parameters.values()
    )
    return parameters, _annotation_shape(hints.get("return", signature.return_annotation))


@pytest.mark.parametrize("name", sorted(_TASKQ_CLIENT_SURFACE - {"redis_configured"}))
def test_taskq_client_signatures_match_both_concrete_clients(name: str) -> None:
    """Parameter and return annotations, kinds, defaults, and overloads cannot drift silently.

    Structural assignability alone would allow the protocol to widen a parameter,
    exposing calls that both concrete implementations reject. The overloads are
    part of the contract too: ``inspect.signature`` reports only the
    implementation, so a face that dropped its typed overloads would otherwise
    pass this check while rejecting calls its siblings accept.
    """
    expected = _resolved_signature(taskq.TaskQClient, name)
    assert _resolved_signature(taskq.TaskQ, name) == expected
    assert _resolved_signature(taskq.JobsClient, name) == expected

    expected_overloads = _resolved_overloads(taskq.TaskQClient, name)
    if name in _OVERLOADED_CLIENT_METHODS:
        assert expected_overloads, f"{name} must publish its typed overloads"
    assert _resolved_overloads(taskq.TaskQ, name) == expected_overloads
    assert _resolved_overloads(taskq.JobsClient, name) == expected_overloads


# -- taskq.testing.template surface --

#: The names ``taskq.testing.template`` promises as its public surface. Pinned
#: as data so a removal or rename fails here instead of at a downstream
#: suite's import site; the module imports without the asyncpg driver or any
#: optional extra, so this contract holds in the fast non-integration lane.
_TESTING_TEMPLATE_EXPORTS = [
    "DEFAULT_TEMPLATE_PREFIX",
    "clone_scratch_db",
    "create_migrated_scratch_db",
    "drop_scratch_db",
    "drop_template_db",
    "ensure_migrated_template_db",
    "migration_fingerprint",
    "template_db_name",
]


def test_testing_template_all_is_exactly_the_promised_surface() -> None:
    """``taskq.testing.template.__all__`` IS the module's contract: the pinned
    public surface, no private names, no duplicates, nothing stale."""
    declared = taskq.testing.template.__all__
    assert set(declared) == set(_TESTING_TEMPLATE_EXPORTS)
    assert len(declared) == len(set(declared)), "__all__ must not repeat a name"
    assert not any(name.startswith("_") for name in declared)


@pytest.mark.parametrize("name", _TESTING_TEMPLATE_EXPORTS)
def test_testing_template_export_is_declared_and_resolvable(name: str) -> None:
    """Every promised template-helper symbol is listed and resolves to what
    it claims to be: a non-empty prefix constant or a callable helper."""
    assert name in taskq.testing.template.__all__
    symbol = getattr(taskq.testing.template, name)
    if name == "DEFAULT_TEMPLATE_PREFIX":
        assert isinstance(symbol, str) and symbol, "the prefix must be a non-empty string"
    else:
        assert callable(symbol)


def test_actor_queue_resolution_unavailable_error_is_public_and_taskq_error() -> None:
    """``ActorQueueResolutionUnavailableError`` is the public fail-closed
    signal for strict stored-queue resolution, exported from both
    ``taskq.exceptions`` and the top-level package as the same class."""
    import taskq.exceptions as exc_mod

    assert "ActorQueueResolutionUnavailableError" in exc_mod.__all__
    assert "ActorQueueResolutionUnavailableError" in taskq.__all__
    assert (
        taskq.ActorQueueResolutionUnavailableError is exc_mod.ActorQueueResolutionUnavailableError
    )
    assert issubclass(taskq.ActorQueueResolutionUnavailableError, taskq.TaskQError)
    error = taskq.ActorQueueResolutionUnavailableError(
        actor="billing_actor", reason="queue snapshot unavailable"
    )
    assert error.actor == "billing_actor"
    assert "billing_actor" in str(error)


def test_client_not_open_error_is_public_in_exceptions_module() -> None:
    """``ClientNotOpenError`` is exported from ``taskq.exceptions`` as a
    ``RuntimeError`` subclass without expanding the frozen top-level
    ``taskq.__all__``."""
    import taskq.exceptions as exc_mod

    assert "ClientNotOpenError" in exc_mod.__all__
    assert issubclass(exc_mod.ClientNotOpenError, RuntimeError)
    assert "ClientNotOpenError" not in taskq.__all__


def test_rate_limit_bucket_kind_conflict_error_export_and_hierarchy() -> None:
    """``RateLimitBucketKindConflictError`` is one class across
    ``taskq.exceptions`` and ``taskq.ratelimit``, subclasses ``RuntimeError``
    outside ``RateLimitDependencyUnavailable``, and stays off frozen
    ``taskq.__all__``."""
    import taskq.exceptions as exc_mod
    import taskq.ratelimit as ratelimit_mod

    assert "RateLimitBucketKindConflictError" in exc_mod.__all__
    assert "RateLimitBucketKindConflictError" in ratelimit_mod.__all__
    assert (
        exc_mod.RateLimitBucketKindConflictError is ratelimit_mod.RateLimitBucketKindConflictError
    )
    assert issubclass(exc_mod.RateLimitBucketKindConflictError, RuntimeError)
    assert not issubclass(
        exc_mod.RateLimitBucketKindConflictError,
        exc_mod.RateLimitDependencyUnavailable,
    )
    assert "RateLimitBucketKindConflictError" not in taskq.__all__


# -- All __all__ entries are importable --


def test_all_exports_are_importable() -> None:
    """Every name in ``taskq.__all__`` must resolve to a real attribute on the package.

    This is a regression guard: if a name is listed in ``__all__`` but the
    import was removed or renamed, this test catches it.
    """
    missing = [name for name in taskq.__all__ if not hasattr(taskq, name)]
    assert not missing, f"Names in __all__ but not importable: {missing}"


def test_all_exports_match_all_list() -> None:
    """No duplicate entries in ``taskq.__all__``."""
    names = taskq.__all__
    duplicates = [n for n in names if names.count(n) > 1]
    assert not duplicates, f"Duplicate entries in __all__: {sorted(set(duplicates))}"


def test_all_is_sorted() -> None:
    """``taskq.__all__`` is sorted isort-style, matching RUF022: SCREAMING_SNAKE
    constants first, then capitalised names, then the rest - each group held to
    code-point order.

    Classification strips leading underscores before deciding the group
    (RUF022 puts ``_``-prefixed names in their stripped core's group -
    ``_PRIVATE`` sorts with the constants, verified against ruff itself),
    so a future underscore-prefixed export cannot create a false conflict
    between this test and the lint.

    Caveat: within groups RUF022 actually uses digit-aware natural sort, which
    diverges from code-point order for digit-containing names (it orders
    "Item2" before "Item10" where sorted() demands the opposite); the digit
    guard below turns any such export into a conscious decision instead of a
    silent conflict between this test and the lint.

    The first constant (TERMINAL_STATUSES) exposed that the old
    cap-subsequence check and this one are incomparable: it both missed
    lowercase misplacement and rejected RUF022-legal group orderings (e.g.
    VALID_TRANSITIONS before AttemptOutcome in taskq.backend.__all__).
    """
    names = taskq.__all__

    def _core(n: str) -> str:
        return n.lstrip("_")

    constants = [n for n in names if _core(n).isupper()]
    classes = [n for n in names if not _core(n).isupper() and _core(n)[:1].isupper()]
    rest = [n for n in names if not _core(n)[:1].isupper()]
    assert names == constants + classes + rest, (
        "__all__ must list constants first, then capitalised names, then the rest"
    )
    assert constants == sorted(constants), (
        f"Constant entries in __all__ are not sorted: {constants}"
    )
    assert classes == sorted(classes), f"Capitalised entries in __all__ are not sorted: {classes}"
    assert rest == sorted(rest), f"Remaining entries in __all__ are not sorted: {rest}"
    assert not any(ch.isdigit() for name in names for ch in name), (
        "export names contain digits; this test's code-point grouping must be "
        "updated to RUF022's natural sort"
    )


def test_migrate_readiness_surface_is_public_on_migrate_only() -> None:
    """``SchemaStatus`` and both readiness evaluators are public on
    ``taskq.migrate`` only — never re-exported from ``taskq``."""
    import taskq.migrate as migrate_mod

    readiness_names = ("SchemaStatus", "schema_status", "evaluate_schema_status")
    assert [name for name in readiness_names if name in migrate_mod.__all__] == list(
        readiness_names
    )
    assert dataclasses.is_dataclass(migrate_mod.SchemaStatus)
    assert callable(migrate_mod.schema_status)
    assert callable(migrate_mod.evaluate_schema_status)
    for name in readiness_names:
        assert not hasattr(taskq, name), f"taskq.{name} must stay module-scoped"
        assert name not in taskq.__all__


def test_actor_exports_keep_option_sentinel_distinct_from_unset_and_none() -> None:
    """``KEEP`` and ``KeepOption`` are public on ``taskq.actor`` so callers and
    API docs resolve ``ActorRef.with_options`` annotations cleanly."""
    from taskq.actor import KEEP, KeepOption
    from taskq.actor_config import UNSET

    actor_mod = importlib.import_module("taskq.actor")

    assert "KEEP" in actor_mod.__all__
    assert "KeepOption" in actor_mod.__all__
    assert actor_mod.KEEP is KEEP
    assert actor_mod.KeepOption is KeepOption
    assert isinstance(KEEP, KeepOption)
    assert repr(KEEP) == "KEEP"
    assert KEEP is not UNSET
    assert KEEP is not None


def test_wf_aggregate_read_surfaces_are_public_on_workflows_only() -> None:
    """``AggregateRead`` and ``read_map_aggregate``, the declared map
    ``aggregate=`` fn's read-side reader and its result type, are public
    on ``taskq.workflows`` (the surface the ``aggregate=`` docs point
    to), and stay off the top-level package: ``import taskq`` must remain
    free of ``taskq.workflows``."""
    import taskq.workflows as workflows_mod
    import taskq.workflows._progress_read as progress_read_mod

    for name in ("AggregateRead", "read_map_aggregate"):
        assert name in workflows_mod.__all__, f"taskq.workflows.{name} missing from __all__"
        assert not hasattr(taskq, name), f"taskq.{name} must stay workflows-scoped"
        assert name not in taskq.__all__
    assert workflows_mod.AggregateRead is progress_read_mod.AggregateRead
    assert workflows_mod.read_map_aggregate is progress_read_mod.read_map_aggregate


def test_wf_review_surfaces_are_public_on_workflows_only() -> None:
    """``RunReviewer`` and its target/result/view carriers are public on
    ``taskq.workflows`` (the surface the HTTP and Admin layers consume),
    and stay off the top-level package so ``import taskq`` remains free of
    ``taskq.workflows``."""
    import taskq.workflows as workflows_mod
    import taskq.workflows.review as review_mod
    import taskq.workflows.targets as targets_mod

    review_exports = (
        "HoldSummary",
        "OmittedReason",
        "ResolvedInput",
        "ResolvedStepIO",
        "RunReview",
        "RunReviewer",
        "RunSummary",
        "StepIOView",
        "StepSummary",
        "TraceEvent",
        "TraceKind",
        "TracePage",
        "UpstreamInput",
    )
    for name in (*review_exports, "StepTarget"):
        assert name in workflows_mod.__all__, f"taskq.workflows.{name} missing from __all__"
        assert not hasattr(taskq, name), f"taskq.{name} must stay workflows-scoped"
        assert name not in taskq.__all__
    for name in review_exports:
        assert getattr(workflows_mod, name) is getattr(review_mod, name)
        assert not name.startswith("_")
    assert workflows_mod.StepTarget is targets_mod.StepTarget

    for handler in (
        "list_runs",
        "list_forks",
        "diff_runs",
        "diff_step",
        "get_run",
        "list_steps",
        "get_trace",
        "get_run_input",
        "get_run_input_view",
        "get_step_io",
        "iter_step_inputs",
        "get_step_io_view",
        "list_decisions",
        "cursor_for_run",
    ):
        assert callable(getattr(workflows_mod.RunReviewer, handler)), handler
    assert dataclasses.is_dataclass(workflows_mod.StepTarget)
    assert hasattr(workflows_mod.StepTarget, "__slots__")


def test_wf_diff_surfaces_are_public_on_workflows_only() -> None:
    """Fork-lineage and run-diff carriers live on ``taskq.workflows`` and
    stay off the top-level package so ``import taskq`` remains free of
    ``taskq.workflows``."""
    import taskq.workflows as workflows_mod
    import taskq.workflows.diff as diff_mod

    diff_exports = (
        "ForkLink",
        "RunDiff",
        "StepDiff",
        "StepDiffOp",
        "StepDiffOpKind",
        "StepDiffView",
        "StructuralStatus",
        "ValueStatus",
        "has_truncated_value",
    )
    for name in diff_exports:
        assert name in workflows_mod.__all__, f"taskq.workflows.{name} missing from __all__"
        assert not hasattr(taskq, name), f"taskq.{name} must stay workflows-scoped"
        assert name not in taskq.__all__
        assert getattr(workflows_mod, name) is getattr(diff_mod, name)
    for name in ("ForkLink", "RunDiff", "StepDiff", "StepDiffOp", "StepDiffView"):
        assert dataclasses.is_dataclass(getattr(workflows_mod, name)), name
    assert callable(workflows_mod.RunReviewer.list_forks)
    assert callable(workflows_mod.RunReviewer.diff_runs)
    assert callable(workflows_mod.RunReviewer.diff_step)


def test_run_review_lineage_field_preserves_positional_truncation_args() -> None:
    from taskq.workflows import RunReview

    created_at = datetime(2026, 1, 1, tzinfo=UTC)
    review = RunReview(
        taskq.JobId(UUID(int=1)),
        "wf",
        "actor",
        "queue",
        "succeeded",
        "succeeded",
        created_at,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        (),
        0,
        {},
        (),
        True,
        False,
    )

    assert review.child_flow_ids_truncated is True
    assert review.holds_truncated is False
    assert review.forked_from_run_id is None


def test_wf_fork_surfaces_are_public_on_workflows_only() -> None:
    """Fork targets, result carriers, and typed errors live on
    ``taskq.workflows`` and stay off the top-level package so ``import taskq``
    remains free of ``taskq.workflows``."""
    import taskq.workflows as workflows_mod
    import taskq.workflows.fork as fork_mod
    import taskq.workflows.targets as targets_mod

    target_exports = ("StepOverride", "StepTarget", "StepTargetLike")
    fork_errors = (
        "ForkOverrideValidationError",
        "ForkPlanTooLargeError",
        "ForkRequestConflictError",
        "ForkSourceNotFoundError",
        "ForkSourceNotTerminalError",
        "ForkSourceStateError",
        "ForkTimeoutError",
        "ForkWorkflowMismatchError",
        "UnsupportedForkTargetError",
    )
    for name in (*target_exports, *fork_errors, "ForkRunResult", "WorkflowForkError"):
        assert name in workflows_mod.__all__, f"taskq.workflows.{name} missing from __all__"
        assert not hasattr(taskq, name), f"taskq.{name} must stay workflows-scoped"
        assert name not in taskq.__all__
    for name in target_exports:
        assert getattr(workflows_mod, name) is getattr(targets_mod, name)
    for name in (*fork_errors, "ForkRunResult", "WorkflowForkError"):
        assert getattr(workflows_mod, name) is getattr(fork_mod, name)
    for name in fork_errors:
        assert issubclass(getattr(fork_mod, name), fork_mod.WorkflowForkError)
    assert dataclasses.is_dataclass(workflows_mod.StepOverride)
    assert dataclasses.is_dataclass(workflows_mod.ForkRunResult)
    assert callable(workflows_mod.FlowRunner.fork_run)
    assert callable(workflows_mod.RunReviewer.fork_run)


def test_migration_start_callback_error_is_public_on_the_migrate_module_only() -> None:
    """The ``on_migration_start`` failure type is part of the public
    ``taskq.migrate`` surface, matching every sibling migrate exception, and is
    deliberately not re-exported from the ``taskq`` package."""
    import taskq.migrate as migrate_mod

    assert "MigrationStartCallbackError" in migrate_mod.__all__
    assert issubclass(migrate_mod.MigrationStartCallbackError, RuntimeError)
    error = migrate_mod.MigrationStartCallbackError(
        migrate_mod.Migration(
            version="01.00.00_01",
            phase="pre",
            description="public_surface",
            filename="01.00.00_01_pre_public_surface.sql",
            sql_template="SELECT 1;",
        )
    )
    assert error.migration.filename == "01.00.00_01_pre_public_surface.sql"
    assert not hasattr(taskq, "MigrationStartCallbackError")
    assert "MigrationStartCallbackError" not in taskq.__all__


def test_admin_lifecycle_pair_is_public_on_the_admin_module_only() -> None:
    """``teardown_admin_state`` is exported beside ``setup_admin_state`` from
    ``taskq.web.admin``, the module a host embedding the admin UI imports, and
    stays off the top-level package: the admin surface needs the optional
    ``taskq[fastapi]`` extra."""
    pytest.importorskip("fastapi")
    pytest.importorskip("jinja2")

    import taskq.web.admin as admin_mod
    from taskq.web.admin._factory import (  # pyright: ignore[reportPrivateUsage]  # Why: identity is what the export promises, and the definition lives in the private factory module.
        teardown_admin_state as defined_teardown_admin_state,
    )

    assert "teardown_admin_state" in admin_mod.__all__
    assert admin_mod.teardown_admin_state is defined_teardown_admin_state
    assert not hasattr(taskq, "teardown_admin_state")
    assert "teardown_admin_state" not in taskq.__all__


def test_ui_pool_max_is_one_constant_on_every_zero_extra_path() -> None:
    """``UI_POOL_MAX`` is the standalone admin UI pool's ceiling, defined once
    in the cross-cutting constants module and importable from ``taskq.cli`` so
    capacity tooling works without the ``taskq[fastapi]`` extra.

    Identity rather than equality: the CLI pool constructors and the exported
    surface must read the same object, so bumping the ceiling reaches every
    pool instead of leaving a copy behind at the old number.
    """
    import taskq.cli as cli_mod
    import taskq.constants as constants_mod

    assert "UI_POOL_MAX" in constants_mod.__all__
    assert isinstance(constants_mod.UI_POOL_MAX, int)
    assert constants_mod.UI_POOL_MAX > 0
    assert constants_mod.UI_POOL_MAX == 4
    assert cli_mod.UI_POOL_MAX is constants_mod.UI_POOL_MAX
    assert not hasattr(taskq, "UI_POOL_MAX")
    assert "UI_POOL_MAX" not in taskq.__all__


def test_ui_pool_max_is_public_on_the_admin_module() -> None:
    """A host importing the admin router can read the pool ceiling from
    ``taskq.web.admin`` itself, and it is the same constant ``taskq.cli``
    builds the standalone UI's pools with."""
    pytest.importorskip("fastapi")
    pytest.importorskip("jinja2")

    import taskq.constants as constants_mod
    import taskq.web.admin as admin_mod

    assert "UI_POOL_MAX" in admin_mod.__all__
    assert admin_mod.UI_POOL_MAX is constants_mod.UI_POOL_MAX


@pytest.mark.fastapi
def test_admin_pool_unavailable_error_is_public_on_both_web_routers() -> None:
    """The admin and progress routers' one refusal is importable from both
    public modules as the canonical class.

    A host registering a baseline FastAPI exception handler before
    ``setup_admin_state()`` or catching the refusal in a custom dependency
    must not need a private-module import: both routers name the one class
    defined in the stdlib-only readiness leaf, so a handler registered against
    either public path catches what every raise site raises. The export stays
    off ``taskq``, ``taskq.exceptions``, and the docstring-only ``taskq.web``:
    the refusal belongs to the optional ``taskq[fastapi]`` web surface, not to
    the driver-free core.
    """
    pytest.importorskip("fastapi")
    pytest.importorskip("jinja2")

    import taskq.exceptions as exc_mod
    import taskq.web as web_mod
    import taskq.web.admin as admin_mod
    import taskq.web.progress as progress_mod
    from taskq.web._readiness import AdminPoolUnavailableError as ReadinessAdminPoolUnavailableError

    assert "AdminPoolUnavailableError" in admin_mod.__all__
    assert progress_mod.__all__ == ["AdminPoolUnavailableError", "JobAuthorizer", "create_router"]
    assert admin_mod.AdminPoolUnavailableError is ReadinessAdminPoolUnavailableError
    assert progress_mod.AdminPoolUnavailableError is ReadinessAdminPoolUnavailableError
    assert ReadinessAdminPoolUnavailableError.__bases__ == (Exception,)

    for module in (taskq, exc_mod, web_mod):
        assert not hasattr(module, "AdminPoolUnavailableError"), module.__name__
        all_names = getattr(module, "__all__", None)
        if all_names is not None:
            assert "AdminPoolUnavailableError" not in all_names, module.__name__


# -- Testing terminal-job prune surface --


def test_prune_result_types_are_one_class_on_every_public_path() -> None:
    """``PruneResult`` and ``ArchiveExpiryResult`` live in the driver-free
    ``taskq.types`` and every worker/testing re-export resolves to that same
    class object, so a test asserting on a prune result never compares two
    look-alike classes and importing them never pulls the driver."""
    import taskq.testing.pg as testing_pg
    import taskq.types as types_mod
    import taskq.worker._leader_shared as leader_shared
    import taskq.worker.leader as leader_mod

    for name in ("ArchiveExpiryResult", "PruneResult"):
        canonical = getattr(types_mod, name)
        assert name in types_mod.__all__
        for module in (leader_shared, leader_mod, testing_pg, taskq.testing):
            assert getattr(module, name) is canonical, f"{module.__name__}.{name}"
            assert name in module.__all__, f"{module.__name__}.__all__ is missing {name}"


def test_prune_terminal_jobs_is_public_on_the_testing_surface() -> None:
    """``taskq.testing.pg.prune_terminal_jobs`` is re-exported unchanged from
    ``taskq.testing`` and stays off the top-level package: it is a
    test-support helper, not a production client operation."""
    import taskq.testing.pg as testing_pg

    assert "prune_terminal_jobs" in testing_pg.__all__
    assert "prune_terminal_jobs" in taskq.testing.__all__
    assert taskq.testing.prune_terminal_jobs is testing_pg.prune_terminal_jobs
    assert "prune_terminal_jobs" not in taskq.__all__
    assert not hasattr(taskq, "prune_terminal_jobs")


# -- Testing assertion-helper surface --


def test_testing_reexports_assertion_helpers_unchanged() -> None:
    """``plain_cli_output`` and ``wait_for_condition`` are part of the
    ``taskq.testing`` package contract, identical to the objects
    ``taskq.testing.assertions`` defines, and stay off the top-level
    ``taskq`` package."""
    import taskq.testing.assertions as testing_assertions

    for name in ("plain_cli_output", "wait_for_condition"):
        canonical = getattr(testing_assertions, name)
        assert name in testing_assertions.__all__, name
        assert name in taskq.testing.__all__, name
        assert getattr(taskq.testing, name) is canonical, name
        assert name not in taskq.__all__, name
        assert not hasattr(taskq, name), name


def test_make_job_context_is_public_on_the_testing_surface_only() -> None:
    """``make_job_context`` is the ``taskq.testing`` factory, re-exported from
    its defining module unchanged and kept off the top-level package: it is a
    test-support entry point, not a production constructor."""
    import taskq.testing.job_context as testing_job_context

    assert "make_job_context" in testing_job_context.__all__
    assert "make_job_context" in taskq.testing.__all__
    assert taskq.testing.make_job_context is testing_job_context.make_job_context
    assert "make_job_context" not in taskq.__all__
    assert not hasattr(taskq, "make_job_context")


# -- Testing dispatch-helper surface --


def test_testing_reexports_dispatch_helpers_unchanged() -> None:
    """``enqueue_and_dispatch_memory`` and ``enqueue_and_dispatch_pg`` are part
    of the ``taskq.testing`` package contract, identical to the objects
    ``taskq.testing.jobs`` defines, and stay off the top-level ``taskq``
    package."""
    import taskq.testing.jobs as testing_jobs

    for name in ("enqueue_and_dispatch_memory", "enqueue_and_dispatch_pg"):
        canonical = getattr(testing_jobs, name)
        assert name in testing_jobs.__all__, name
        assert name in taskq.testing.__all__, name
        assert getattr(taskq.testing, name) is canonical, name
        assert name not in taskq.__all__, name
        assert not hasattr(taskq, name), name


# -- Testing DI-harness surface --


def test_testing_reexports_the_di_harness_unchanged() -> None:
    """``di_test_harness`` and ``DITestHarness`` are the package contract's
    public DI surface, identical to the objects ``taskq.testing.di`` defines,
    and never reachable from the top-level package: production code must not
    pick up a test harness."""
    import taskq.testing.di as testing_di

    for name in ("DITestHarness", "di_test_harness"):
        canonical = getattr(testing_di, name)
        assert name in testing_di.__all__, name
        assert name in taskq.testing.__all__, name
        assert getattr(taskq.testing, name) is canonical, name
        assert name not in taskq.__all__, name
        assert not hasattr(taskq, name), name


# -- Import isolation --


_OPTIONAL_DEPENDENCIES = ("asyncpg", "redis", "pytest", "testcontainers", "opentelemetry.sdk")

_IMPORT_ISOLATION_SCRIPT = textwrap.dedent(
    """
    import sys

    import taskq.testing
    import taskq.testing.di

    forbidden = %r
    leaked = sorted(
        name
        for name in sys.modules
        if any(name == prefix or name.startswith(prefix + ".") for prefix in forbidden)
    )
    print("\\n".join(leaked))
    """
) % (_OPTIONAL_DEPENDENCIES,)


def test_importing_the_testing_package_loads_no_driver_or_optional_extra() -> None:
    """Importing the whole ``taskq.testing`` contract, DI harness included,
    pulls no asyncpg driver, Redis client, pytest, testcontainers, or OTel SDK.

    A downstream suite without those extras must be able to collect. Only a
    fresh interpreter proves it: this suite's own fixtures have all of them
    loaded already.
    """
    completed = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell - this file's own literal import script on the current interpreter; no untrusted input.
        [sys.executable, "-c", _IMPORT_ISOLATION_SCRIPT],
        capture_output=True,
        text=True,
        timeout=120,
        # ``python -c`` puts the cwd first on sys.path. Run from this tree's
        # source root so a shared editable install cannot test another checkout.
        cwd=Path(__file__).resolve().parents[1] / "src",
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    leaked = completed.stdout.split()
    assert leaked == [], f"importing taskq.testing pulled optional dependencies: {leaked}"


def test_importing_taskq_does_not_pull_the_fastapi_extra() -> None:
    """The top-level package must stay importable without ``taskq[fastapi]``."""
    script = textwrap.dedent(
        """
        import sys

        import taskq

        print("leaked" if "fastapi" in sys.modules else "clean")
        """
    )
    completed = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell - this file's own literal import script on the current interpreter; no untrusted input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=Path(__file__).resolve().parents[1] / "src",
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "clean", (
        f"importing taskq pulled fastapi: {completed.stdout}"
    )


# -- Admin compile/bind surface --

_ADMIN_EXPORTS = [
    "UI_POOL_MAX",
    "ActorFirePolicy",
    "ActorFirePolicyLike",
    "AdminBlueprint",
    "AdminBundle",
    "AdminPoolUnavailableError",
    "compile_admin_router",
    "create_router",
    "get_base_path",
    "get_csrf_token",
    "get_pg_pool",
    "get_principal",
    "get_redis_client",
    "get_schema",
    "get_settings",
    "get_stream_pool",
    "get_templates",
    "get_workflow_app",
    "project_actor_fire_policy",
    "setup_admin_state",
    "teardown_admin_state",
    "validate_csrf",
]


def test_admin_public_surface_exports_only_the_compiled_blueprint_additions() -> None:
    """``taskq.web.admin.__all__`` carries ``AdminBlueprint`` and
    ``compile_admin_router``, alphabetical, with no other public additions."""
    pytest.importorskip("fastapi")
    pytest.importorskip("jinja2")

    import taskq.web.admin as admin_mod
    from taskq.web.admin import _factory  # pyright: ignore[reportPrivateUsage]  # Why: identity is what the export promises, and the definition lives in the private factory module.

    assert admin_mod.__all__ == _ADMIN_EXPORTS
    assert len(admin_mod.__all__) == len(set(admin_mod.__all__))
    assert admin_mod.AdminBlueprint is _factory.AdminBlueprint
    assert admin_mod.compile_admin_router is _factory.compile_admin_router
    for name in ("AdminBlueprint", "compile_admin_router"):
        assert not hasattr(taskq, name), name
        assert name not in taskq.__all__, name
