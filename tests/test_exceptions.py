"""Unit tests for control-flow exception constructor validation (no PG required)."""

from datetime import timedelta
from uuid import UUID

import pytest
from pydantic import BaseModel

import taskq
from taskq._di.scope import Scope
from taskq.constants import DEFAULT_RESERVATION_BACKOFF
from taskq.exceptions import (
    ActorConfigDriftError,
    ActorConfigDriftList,
    ActorMoveLockTimeoutError,
    BackpressureError,
    DependencyCycle,
    DIError,
    EventRetentionGapError,
    MaxActiveRunsExceededError,
    MaxActiveRunsLockTimeoutError,
    MaxPendingExceededError,
    MissingProvider,
    PayloadValidationError,
    ReservationUnavailable,
    RetryAfter,
    SchemaNotMigratedError,
    ScopeViolation,
    SingletonCollisionError,
    Snooze,
    TaskQError,
)

# ── Snooze delay validation ────────────────────────────────


def test_snooze_negative_delay_raises_value_error() -> None:
    """Snooze rejects negative delay at construction."""
    with pytest.raises(ValueError, match=r"delay must be non-negative"):
        Snooze(timedelta(seconds=-1))


def test_snooze_zero_delay_accepted() -> None:
    """Snooze accepts zero delay (immediate retry)."""
    exc = Snooze(timedelta(0))
    assert exc.delay == timedelta(0)


# ── RetryAfter delay validation ─────────────────────────────────────────────


def test_retry_after_negative_delay_raises_value_error() -> None:
    """RetryAfter rejects negative delay at construction."""
    with pytest.raises(ValueError, match=r"delay must be non-negative"):
        RetryAfter(timedelta(seconds=-1))


def test_retry_after_zero_delay_accepted() -> None:
    """RetryAfter accepts zero delay (immediate retry)."""
    exc = RetryAfter(timedelta(0))
    assert exc.delay == timedelta(0)


# ── ReservationUnavailable retry_after validation ───────────────────────────


def test_reservation_unavailable_zero_retry_after_accepted() -> None:
    """ReservationUnavailable accepts zero retry_after (immediate retry)."""
    exc = ReservationUnavailable("bucket", timedelta(0))
    assert exc.retry_after == timedelta(0)


# ── retry_after coalesce contract (is None, not truthiness) ────────


def _coalesce(retry_after_in: timedelta | None) -> timedelta:
    return retry_after_in if retry_after_in is not None else DEFAULT_RESERVATION_BACKOFF


def test_coalesce_preserves_timedelta_zero() -> None:
    """Coalesce uses `is None`, not truthiness - `timedelta(0)` MUST pass through unchanged."""
    coerced = _coalesce(timedelta(0))
    assert isinstance(coerced, timedelta)
    assert coerced.total_seconds() >= 0
    assert coerced == timedelta(0)
    exc = ReservationUnavailable("b", retry_after=coerced)
    assert exc.retry_after == timedelta(0)


def test_coalesce_substitutes_default_when_none() -> None:
    """When retry_after is None, DEFAULT_RESERVATION_BACKOFF (5 s) is substituted."""
    coerced = _coalesce(None)
    assert isinstance(coerced, timedelta)
    assert coerced.total_seconds() >= 0
    assert coerced == DEFAULT_RESERVATION_BACKOFF
    assert coerced.total_seconds() == 5.0
    exc = ReservationUnavailable("b", retry_after=coerced)
    assert exc.retry_after == DEFAULT_RESERVATION_BACKOFF


def test_reservation_unavailable_negative_retry_after_raises_value_error() -> None:
    """ReservationUnavailable rejects negative retry_after at construction."""
    with pytest.raises(ValueError, match=r"retry_after must be non-negative"):
        ReservationUnavailable("bucket", timedelta(seconds=-1))


# ── public import surface ────────────────────────────────────────────


def test_exceptions_importable_from_taskq() -> None:
    """Control-flow exceptions are importable from taskq top-level."""
    import taskq

    assert taskq.Snooze is Snooze
    assert taskq.RetryAfter is RetryAfter
    assert taskq.ReservationUnavailable is ReservationUnavailable
    assert taskq.BackpressureError is BackpressureError
    assert taskq.SingletonCollisionError is SingletonCollisionError
    assert taskq.ActorMoveLockTimeoutError is ActorMoveLockTimeoutError


def test_actor_move_lock_timeout_error_carries_actor_budget_and_no_write_claim() -> None:
    exc = ActorMoveLockTimeoutError("mailer", 250)

    assert exc.actor == "mailer"
    assert exc.timeout_ms == 250
    assert isinstance(exc, TaskQError)
    message = str(exc)
    assert "mailer" in message
    assert "250" in message
    assert "Nothing was written" in message


# ── ActorConfigDriftError construction and message shape ─────────────────────


def test_drift_error_numeric_values_inside_metadata() -> None:
    """str() contains actor, field, and the numeric values nested in a
    metadata dict - ActorConfigDriftError formats whatever registered/stored
    hold via repr(), regardless of what's inside.
    """
    exc = ActorConfigDriftError(
        actor="my_actor",
        field="metadata",
        registered={"limit": 5},
        stored={"limit": 10},
    )
    msg = str(exc)
    assert "my_actor" in msg
    assert "metadata" in msg
    assert "5" in msg
    assert "10" in msg


def test_drift_error_metadata() -> None:
    """str() contains the metadata field and dict registered/stored values."""
    exc = ActorConfigDriftError(
        actor="my_actor",
        field="metadata",
        registered={"key1": "val1"},
        stored={"key2": "val2"},
    )
    msg = str(exc)
    assert "metadata" in msg
    assert "key1" in msg
    assert "val1" in msg
    assert "key2" in msg
    assert "val2" in msg


def test_drift_error_none_values() -> None:
    """str() renders None registered/stored as None.

    registered/stored are typed ``dict[str, object] | None`` - production
    call sites (sync_actor_config) never pass None for metadata, but the
    constructor stays defensively None-safe.
    """
    exc = ActorConfigDriftError(
        actor="my_actor",
        field="metadata",
        registered=None,
        stored=None,
    )
    msg = str(exc)
    assert "None" in msg


# ── ActorConfigDriftList construction and message shape ──────────────────────


def test_drift_list_zero_drifts() -> None:
    """str() shows zero count and no drift lines."""
    exc = ActorConfigDriftList(())
    msg = str(exc)
    assert "0 actor(s) have config drift:" in msg


def test_drift_list_one_drift() -> None:
    """str() shows count and one indented drift line."""
    drift = ActorConfigDriftError(actor="a", field="metadata", registered={"k": 1}, stored={"k": 2})
    exc = ActorConfigDriftList((drift,))
    msg = str(exc)
    assert "1 actor(s) have config drift:" in msg
    assert "  ActorConfigDrift: actor=a" in msg


def test_drift_list_three_drifts() -> None:
    """str() shows three indented drift lines."""
    d1 = ActorConfigDriftError(actor="a1", field="metadata", registered={"k": 1}, stored={"k": 2})
    d2 = ActorConfigDriftError(actor="a2", field="metadata", registered={"k": 3}, stored={"k": 4})
    d3 = ActorConfigDriftError(actor="a3", field="metadata", registered={"k": "v"}, stored=None)
    exc = ActorConfigDriftList((d1, d2, d3))
    msg = str(exc)
    assert "3 actor(s) have config drift:" in msg
    assert "  ActorConfigDrift: actor=a1" in msg
    assert "  ActorConfigDrift: actor=a2" in msg
    assert "  ActorConfigDrift: actor=a3" in msg


# ── isinstance invariants ────────────────────────────────────────────────────


def test_drift_error_isinstance_taskqerror() -> None:
    """ActorConfigDriftError is a TaskQError subclass."""
    exc = ActorConfigDriftError(actor="a", field="metadata", registered={"k": 1}, stored={"k": 2})
    assert isinstance(exc, TaskQError)


def test_drift_list_isinstance_taskqerror() -> None:
    """ActorConfigDriftList is a TaskQError subclass."""
    exc = ActorConfigDriftList(())
    assert isinstance(exc, TaskQError)


# ── drifts tuple invariant ───────────────────────────────────────────────────


def test_drift_list_drifts_is_tuple() -> None:
    """The drifts field is a tuple, not a list."""
    d1 = ActorConfigDriftError(actor="a", field="metadata", registered={"k": 1}, stored={"k": 2})
    exc = ActorConfigDriftList((d1,))
    assert type(exc.drifts) is tuple


def test_drift_list_drifts_is_iterable() -> None:
    """The drifts tuple is iterable for diagnostic logging."""
    d1 = ActorConfigDriftError(actor="a1", field="metadata", registered={"k": 1}, stored={"k": 2})
    d2 = ActorConfigDriftError(actor="a2", field="metadata", registered={"k": 3}, stored={"k": 4})
    exc = ActorConfigDriftList((d1, d2))
    items = list(exc.drifts)
    assert len(items) == 2
    assert items[0] is d1
    assert items[1] is d2


# ── BackpressureError constructor ─────────────────────────────────────


def test_backpressure_error_defaults() -> None:
    """BackpressureError(actor="x") sets actor, pending=0, max_pending=None."""
    exc = BackpressureError(actor="x")
    assert exc.actor == "x"
    assert exc.pending == 0
    assert exc.max_pending is None
    assert "actor=x" in str(exc)


def test_backpressure_error_full_args() -> None:
    """BackpressureError(actor="x", pending=3, max_pending=5) stores all attributes."""
    exc = BackpressureError(actor="x", pending=3, max_pending=5)
    assert exc.actor == "x"
    assert exc.pending == 3
    assert exc.max_pending == 5
    assert "pending=3" in str(exc)
    assert "max_pending=5" in str(exc)


# ── SingletonCollisionError construction and hierarchy ────────────────────────


def test_singleton_collision_defaults() -> None:
    """SingletonCollisionError(actor="a") has blocking_job_id=None, retry_after=None."""
    exc = SingletonCollisionError(actor="a")
    assert exc.actor == "a"
    assert exc.blocking_job_id is None
    assert exc.retry_after is None


def test_singleton_collision_is_subclass_of_backpressure_error() -> None:
    """SingletonCollisionError caught as BackpressureError."""
    exc = SingletonCollisionError(actor="a")
    assert isinstance(exc, BackpressureError)
    assert isinstance(exc, TaskQError)


def test_singleton_collision_full_args() -> None:
    """SingletonCollisionError with blocking_job_id and retry_after stores verbatim."""
    jid = UUID("12345678-1234-5678-1234-567812345678")
    exc = SingletonCollisionError(
        actor="a",
        blocking_job_id=jid,
        retry_after=timedelta(seconds=30),
    )
    assert exc.actor == "a"
    assert exc.blocking_job_id == jid
    assert exc.retry_after == timedelta(seconds=30)


# ── MaxPendingExceededError construction and hierarchy ──────────────────────


def test_max_pending_constructor_stores_all_attributes() -> None:
    """MaxPendingExceededError stores actor, current_count, max_pending, and pending."""
    exc = MaxPendingExceededError("my_actor", current_count=10, max_pending=10)
    assert exc.actor == "my_actor"
    assert exc.current_count == 10
    assert exc.max_pending == 10
    assert exc.pending == 10


def test_max_pending_is_subclass_of_backpressure_error() -> None:
    """MaxPendingExceededError caught as BackpressureError (LSP compat)."""
    exc = MaxPendingExceededError("my_actor", 5, 20)
    assert isinstance(exc, BackpressureError)
    assert isinstance(exc, TaskQError)


def test_max_pending_importable_from_taskq() -> None:
    """MaxPendingExceededError is importable from taskq (top-level re-export)."""
    import taskq

    assert taskq.MaxPendingExceededError is MaxPendingExceededError


def test_max_pending_importable_from_taskq_exceptions() -> None:
    """MaxPendingExceededError is importable from taskq.exceptions."""
    from taskq.exceptions import MaxPendingExceededError as DirectImport

    assert DirectImport is MaxPendingExceededError


def test_max_pending_pending_matches_current_count() -> None:
    """BackpressureError.pending equals the current_count passed (LSP compat)."""
    exc = MaxPendingExceededError("actor", current_count=42, max_pending=100)
    assert exc.pending == exc.current_count
    assert exc.pending == 42


def test_max_pending_with_zero_current_count() -> None:
    """MaxPendingExceededError handles zero current_count."""
    exc = MaxPendingExceededError("actor", current_count=0, max_pending=5)
    assert exc.current_count == 0
    assert exc.pending == 0
    assert exc.max_pending == 5


def test_max_pending_exceeded_error_has_snooze_hint() -> None:
    """MaxPendingExceededError should expose a `hint` pointing readers at Snooze.

    Raised inside an actor body, this error reaches the generic
    retry classifier and burns attempts on the actor's static policy, when
    the correct response is `raise Snooze(delay)` (backpressure, not a
    failure). The library already has this convention -- ActorConfigDriftError
    exposes a class-level `hint` (see _ACTOR_CONFIG_DRIFT_HINT in
    src/taskq/exceptions.py) -- but MaxPendingExceededError does not, so the
    reader gets no pointer toward the correct primitive.
    """
    exc = MaxPendingExceededError("actor", current_count=10, max_pending=10)
    assert hasattr(exc, "hint"), (
        "MaxPendingExceededError has no `hint` attribute; readers who catch it "
        "inside an actor body get no pointer toward `raise Snooze(delay)` "
        "instead of letting it reach the retry classifier"
    )
    assert "snooze" in exc.hint.lower()


# ── workflow active-run admission exceptions ────────────────────────────────


def test_max_active_runs_exceeded_carries_the_observed_window() -> None:
    """The workflow cap refusal names the workflow, the count it saw under
    the admission lock, and the effective cap — and stays a
    ``BackpressureError`` so shared backpressure handlers keep working."""
    exc = MaxActiveRunsExceededError("nightly", active_runs=5, max_active_runs=5)
    assert isinstance(exc, BackpressureError)
    assert (exc.workflow, exc.active_runs, exc.max_active_runs) == ("nightly", 5, 5)
    # BackpressureError's own fields stay coherent for handlers that read them.
    assert (exc.actor, exc.pending, exc.max_pending) == ("nightly", 5, 5)
    assert "5 active runs" in str(exc) and "max_active_runs=5" in str(exc)
    assert "snooze" in exc.hint.lower()


def test_max_active_runs_lock_timeout_is_backpressure_and_carries_the_budget() -> None:
    """An admission-lock budget expiry is distinct from a full cap (no count
    was taken) but rides the same ``BackpressureError`` family with its own
    typed budget."""
    exc = MaxActiveRunsLockTimeoutError("nightly", timeout_ms=100.0)
    assert isinstance(exc, BackpressureError)
    assert not isinstance(exc, MaxActiveRunsExceededError)
    assert (exc.workflow, exc.timeout_ms) == ("nightly", 100.0)
    assert (exc.pending, exc.max_pending) == (0, None)
    assert "100 ms" in str(exc)


def test_workflow_admission_errors_are_importable_from_taskq() -> None:
    """Both admission errors are top-level ``taskq`` re-exports (the
    exception surface docs and HTTP 503 mappings import them there)."""
    assert taskq.MaxActiveRunsExceededError is MaxActiveRunsExceededError
    assert taskq.MaxActiveRunsLockTimeoutError is MaxActiveRunsLockTimeoutError


# ── DIError exception surface ────────────────────────────────────────────────


def test_di_error_importable_from_taskq() -> None:
    """DIError is importable from the taskq top-level package."""
    import taskq

    assert taskq.DIError is DIError


def test_di_error_is_subclass_of_taskq_error() -> None:
    """DIError inherits from TaskQError."""
    assert issubclass(DIError, TaskQError)


def test_di_error_message_in_str() -> None:
    """Raising DIError with a message produces an exception whose str() contains it."""
    msg = "multiple Scope markers on parameter 'db'"
    exc = DIError(msg)
    assert msg in str(exc)


def test_di_error_caught_as_taskq_error() -> None:
    """try/except TaskQError catches a raised DIError (hierarchy contract)."""
    with pytest.raises(TaskQError):
        raise DIError("unresolvable forward reference 'DbConn'")


def test_di_error_not_subclass_of_di_peers() -> None:
    """DIError is a peer of MissingProvider/ScopeViolation/DependencyCycle, not a subclass."""
    assert not issubclass(DIError, MissingProvider)
    assert not issubclass(DIError, ScopeViolation)
    assert not issubclass(DIError, DependencyCycle)


# ── ScopeViolation construction and message shape ──────────────────────────────


def test_scope_violation_construction() -> None:
    """ScopeViolation stores all attributes and message contains scope names and type strings."""
    exc = ScopeViolation(
        from_scope=Scope.LOOP,
        to_scope=Scope.TRANSIENT,
        type_name="MyType",
        dependent="my_actor",
    )
    assert exc.from_scope is Scope.LOOP
    assert exc.to_scope is Scope.TRANSIENT
    assert exc.type_name == "MyType"
    assert exc.dependent == "my_actor"
    msg = str(exc)
    assert "LOOP" in msg
    assert "TRANSIENT" in msg
    assert "MyType" in msg
    assert "my_actor" in msg


def test_scope_violation_isinstance_taskqerror() -> None:
    """ScopeViolation is a TaskQError subclass."""
    exc = ScopeViolation(
        from_scope=Scope.LOOP,
        to_scope=Scope.TRANSIENT,
        type_name="X",
        dependent="Y",
    )
    assert isinstance(exc, TaskQError)


# ── DependencyCycle construction and message shape ─────────────────────────────


def test_dependency_cycle_construction() -> None:
    """DependencyCycle stores cycle_path and message uses ' -> ' joining."""
    exc = DependencyCycle(["A", "B", "A"])
    assert exc.cycle_path == ["A", "B", "A"]
    msg = str(exc)
    assert "A -> B -> A" in msg


def test_dependency_cycle_isinstance_taskqerror() -> None:
    """DependencyCycle is a TaskQError subclass."""
    exc = DependencyCycle(["A", "B", "A"])
    assert isinstance(exc, TaskQError)


def test_dependency_cycle_defensive_copy() -> None:
    """Mutating the original list does not affect the exception's cycle_path."""
    original = ["A", "B", "A"]
    exc = DependencyCycle(original)
    original.append("C")
    assert exc.cycle_path == ["A", "B", "A"]


def test_dependency_cycle_rejects_empty_path() -> None:
    """cycle_path=[] raises ValueError."""
    with pytest.raises(ValueError, match=r"cycle_path must contain at least 2 entries"):
        DependencyCycle([])


def test_dependency_cycle_rejects_single_entry_path() -> None:
    """cycle_path=['A'] raises ValueError."""
    with pytest.raises(ValueError, match=r"cycle_path must contain at least 2 entries"):
        DependencyCycle(["A"])


def test_dependency_cycle_self_loop_accepted() -> None:
    """cycle_path=['A', 'A'] is accepted (self-dependency in repeat-first-and-last form)."""
    exc = DependencyCycle(["A", "A"])
    assert exc.cycle_path == ["A", "A"]
    assert "A -> A" in str(exc)


# ── MissingProvider construction and message shape ────────────────────────────


def test_missing_provider_construction() -> None:
    """MissingProvider stores attributes and message contains both strings."""
    exc = MissingProvider(type_name="asyncpg.Connection", required_by="my_actor")
    assert exc.type_name == "asyncpg.Connection"
    assert exc.required_by == "my_actor"
    msg = str(exc)
    assert "asyncpg.Connection" in msg
    assert "my_actor" in msg


def test_missing_provider_isinstance_taskqerror() -> None:
    """MissingProvider is a TaskQError subclass."""
    exc = MissingProvider(type_name="X", required_by="Y")
    assert isinstance(exc, TaskQError)


class TestActorDeregistrationErrors:
    """Tests for the deregistration refusal exception hierarchy."""

    def test_actor_has_active_jobs_error_carries_counts(self) -> None:
        from taskq.exceptions import ActorHasActiveJobsError

        err = ActorHasActiveJobsError(
            actor="my-actor.run-123",
            active_count=3,
            status_counts={"pending": 2, "running": 1},
        )
        assert err.actor == "my-actor.run-123"
        assert err.active_count == 3
        assert err.status_counts == {"pending": 2, "running": 1}
        assert err.workflow_jobs is False
        assert "3 non-terminal" in str(err)
        assert "force=True" in str(err)

    def test_actor_has_active_jobs_error_force_true_message(self) -> None:
        from taskq.exceptions import ActorHasActiveJobsError

        err = ActorHasActiveJobsError(
            actor="my-actor.run-123",
            active_count=2,
            status_counts={"running": 2},
            force=True,
        )
        assert err.actor == "my-actor.run-123"
        assert err.active_count == 2
        assert err.status_counts == {"running": 2}
        assert err.workflow_jobs is False
        msg = str(err)
        assert "2 running job(s)" in msg
        assert "cannot be cancelled by force=True" in msg
        assert "wait for them to finish" in msg
        # Must not contain the force=False remediation advice
        assert "pass" not in msg.lower().split("force=true")[0]

    @pytest.mark.parametrize("force", [True, False])
    def test_actor_has_active_jobs_error_workflow_jobs_message(self, *, force: bool) -> None:
        from taskq.exceptions import ActorHasActiveJobsError

        err = ActorHasActiveJobsError(
            actor="my-actor.run-123",
            active_count=2,
            status_counts={"running": 1, "pending": 1},
            force=force,
            workflow_jobs=True,
        )
        assert err.actor == "my-actor.run-123"
        assert err.active_count == 2
        assert err.status_counts == {"running": 1, "pending": 1}
        assert err.workflow_jobs is True
        msg = str(err)
        assert "2 active workflow job(s)" in msg
        assert "cancel_workflow_run" in msg
        assert "taskq flows cancel" in msg
        assert "wait for them to finish" not in msg

    def test_actor_has_enabled_schedules_error_carries_ids(self) -> None:
        from taskq.exceptions import ActorHasEnabledSchedulesError

        err = ActorHasEnabledSchedulesError(
            actor="my-actor.run-123",
            schedule_ids=["sched-1", "sched-2"],
        )
        assert err.actor == "my-actor.run-123"
        assert err.schedule_ids == ["sched-1", "sched-2"]
        assert "2 enabled cron schedule" in str(err)
        assert "force=True" in str(err)

    def test_actor_not_found_error(self) -> None:
        from taskq.exceptions import ActorNotFoundError

        err = ActorNotFoundError("ghost-actor")
        assert err.actor == "ghost-actor"
        assert "no stored actor_config row" in str(err)

    def test_deregistration_errors_inherit_taskq_error(self) -> None:
        from taskq.exceptions import (
            ActorDeregistrationError,
            ActorHasActiveJobsError,
            ActorHasEnabledSchedulesError,
            ActorNotFoundError,
            TaskQError,
        )

        for cls in (
            ActorDeregistrationError,
            ActorHasActiveJobsError,
            ActorHasEnabledSchedulesError,
            ActorNotFoundError,
        ):
            assert issubclass(cls, TaskQError)

    def test_specific_errors_inherit_deregistration_error(self) -> None:
        from taskq.exceptions import (
            ActorDeregistrationError,
            ActorHasActiveJobsError,
            ActorHasEnabledSchedulesError,
            ActorNotFoundError,
        )

        for cls in (
            ActorHasActiveJobsError,
            ActorHasEnabledSchedulesError,
            ActorNotFoundError,
        ):
            assert issubclass(cls, ActorDeregistrationError)


# ── validate_actor_payload public export ─────────────────────────────


class _IntFieldPayload(BaseModel):
    """Payload whose only field is an int - a str value fails validation."""

    count: int


def test_payload_validation_error_validation_errors_round_trip() -> None:
    """The ``validation_errors`` attribute stores the list the
    constructor received verbatim (the machine-readable copy the docs
    promise): an ``or []`` / ``and []`` default swap would silently
    empty it and every ``for err in exc.validation_errors`` consumer
    would read a canary-blind zero list."""
    errors = [{"loc": ["count"], "msg": "bad"}]
    exc = PayloadValidationError("the detail", validation_errors=errors)
    assert exc.validation_errors == errors
    assert exc.item_index is None


def test_public_validate_actor_payload_does_not_embed_payload_values() -> None:
    """The top-level ``taskq.validate_actor_payload`` export is the
    sanitized ``taskq._validation`` implementation: neither the raised
    message nor the attached ``validation_errors`` embed attacker-controlled
    payload values, which can otherwise be persisted to the jobs row and
    surfaced in the web admin via ``error_message``."""
    canary = "TOP-SECRET-canary-a1b2c3"

    with pytest.raises(PayloadValidationError) as exc_info:
        taskq.validate_actor_payload(_IntFieldPayload, {"count": canary}, "leak_probe")

    assert canary not in str(exc_info.value)
    assert all(canary not in str(err) for err in exc_info.value.validation_errors)


def test_validate_actor_payload_single_sanitized_implementation() -> None:
    """``taskq.validate_actor_payload`` and the ``taskq.exceptions``
    re-export are the same sanitized implementation from
    ``taskq._validation`` - the unsanitized duplicate that embedded the raw
    payload in its message is gone from the public surface."""
    from taskq import exceptions as exceptions_mod
    from taskq._validation import validate_actor_payload as impl

    assert taskq.validate_actor_payload is impl
    assert exceptions_mod.validate_actor_payload is impl


# ── EventRetentionGapError names the stream and both cursors ───────────


class TestEventRetentionGapError:
    """Every resumable event stream raises this one error, so its message
    must name the stream that ended and both numbers an operator needs to
    position a replacement consumer."""

    def test_custom_stream_name_appears_with_both_cursors(self) -> None:
        exc = EventRetentionGapError(41, 97, "watch_events")

        assert exc.cursor == 41
        assert exc.pruned_through_id == 97
        message = str(exc)
        assert message.startswith("watch_events cursor 41")
        assert "watermark 97" in message

    def test_default_stream_name_is_generic(self) -> None:
        """A caller that does not name its stream still gets a message that
        reads as a sentence, never a stray leading space or an empty
        subject."""
        message = str(EventRetentionGapError(1, 2))

        assert message.startswith("event stream cursor 1")
        assert "watermark 2" in message

    def test_is_a_taskq_error(self) -> None:
        assert isinstance(EventRetentionGapError(1, 2), TaskQError)


# ── SchemaNotMigratedError message vs. actual TASKQ_MIGRATE_ON_START behavior


def test_schema_not_migrated_error_does_not_claim_worker_auto_migrates() -> None:
    """``SchemaNotMigratedError`` is raised on the *client* enqueue/get/list/
    cancel path (see ``taskq.client._jobs``) when the backend reports
    ``UndefinedTableError``, i.e. the schema was never migrated.

    Per ``settings.py`` (``migrate_on_start`` is "Consumed only by
    ``taskq ui serve`` -- the worker ignores it") and the startup warning
    emitted in ``_bootstrap.py`` (`migrate-on-start-ignored-by-worker`), the
    worker process does not read ``TASKQ_MIGRATE_ON_START`` and will never
    "automatically migrate at worker startup" because of it.

    The exception message must not tell operators the opposite: that setting
    ``TASKQ_MIGRATE_ON_START=true`` will cause automatic migration "at worker
    startup". That remedy is false and, followed literally, leads to a
    crash-loop at worker boot (see the pending-migrations guard in
    ``_bootstrap.py``) rather than a silent no-op.
    """
    exc = SchemaNotMigratedError(schema="taskq")
    message = str(exc)

    assert "TASKQ_MIGRATE_ON_START" not in message or "worker startup" not in message, (
        "SchemaNotMigratedError still tells operators that "
        "TASKQ_MIGRATE_ON_START causes automatic migration 'at worker "
        "startup' -- but the worker ignores this setting entirely "
        "(settings.py: 'Consumed ONLY by `taskq ui serve`'). "
        f"Got message: {message!r}"
    )
