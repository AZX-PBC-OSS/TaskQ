"""Tests for the Backend protocol, data carriers, and BACKEND_PROTOCOL_VERSION.

Covers the Definition of Done items:
- Protocol is @runtime_checkable
- BACKEND_PROTOCOL_VERSION == 5
- All 80 public members present (73 async methods + 5 sync
  subscribe_wake/subscribe_cancel_wake/subscribe_leader_wake/
  subscribe_wf_emit_capacity/subscribe_queue_control_wake +
  supports_transactional_simulation + supports_progress_stream)
- mark_succeeded / mark_succeeded_with_conn / mark_cancelled return JobRow | None;
  the two remaining bool-returning terminal writes (cancel escalation,
  abandonment) have bool return annotations
- mark_snoozed returns tri-state Literal; mark_retry_after returns cause-specific failed Literal
- mark_failed_or_retry returns JobRow; write_attempt returns None
- Each dataclass round-trips through dataclasses.asdict / construction
"""

from contextlib import AbstractAsyncContextManager as AsyncContextManager
from dataclasses import MISSING, FrozenInstanceError, asdict, fields
from datetime import UTC, datetime, timedelta
from typing import Literal, get_type_hints

import pytest

from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str
from taskq.backend import (
    BACKEND_PROTOCOL_VERSION,
    AttemptOutcome,
    AttemptRow,
    Backend,
    BatchFound,
    BatchLookup,
    BatchMembersRetained,
    BatchNotRetained,
    CancelFlag,
    EnqueueArgs,
    ErrorInfo,
    JobFilter,
    JobPage,
    JobRow,
    JobStatus,
)
from taskq.backend._protocol import BatchRow, CancelPhase, JobId

# ── Helpers ────────────────────────────────────────────────────────────

_FIXED_UUID = new_uuid()
_NOW = datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC)

_ENQUEUE_DEFAULTS: dict[str, object] = {
    "id": _FIXED_UUID,
    "actor": "test_actor",
    "queue": "default",
    "payload": {"key": "value"},
    "max_attempts": 3,
    "retry_kind": "transient",
    "scheduled_at": _NOW,
}


def _make_enqueue_args(**overrides: object) -> EnqueueArgs:
    """Build a valid EnqueueArgs, applying keyword overrides."""
    merged = {**_ENQUEUE_DEFAULTS, **overrides}
    return EnqueueArgs(**merged)  # type: ignore[arg-type] # Why: override dict has broader value types than field annotations


_JOB_ROW_DEFAULTS: dict[str, object] = {
    "id": _FIXED_UUID,
    "actor": "test_actor",
    "queue": "default",
    "identity_key": None,
    "fairness_key": None,
    "payload": {"key": "value"},
    "payload_schema_ver": 1,
    "status": "pending",
    "priority": 0,
    "attempt": 0,
    "max_attempts": 3,
    "retry_kind": "transient",
    "schedule_to_close": None,
    "start_to_close": None,
    "heartbeat_timeout": None,
    "created_at": _NOW,
    "scheduled_at": _NOW,
    "started_at": None,
    "finished_at": None,
    "last_heartbeat_at": None,
    "locked_by_worker": None,
    "lock_expires_at": None,
    "cancel_requested_at": None,
    "cancel_phase": 0,
    "error_class": None,
    "error_message": None,
    "error_traceback": None,
    "progress_state": dict[str, object](),
    "progress_seq": 0,
    "result": None,
    "result_size_bytes": None,
    "result_expires_at": None,
    "idempotency_key": None,
    "idempotency_scope": "",
    "trace_id": None,
    "span_id": None,
    "metadata": dict[str, object](),
    "tags": (),
}


def _make_job_row(**overrides: object) -> JobRow:
    """Build a valid JobRow, applying keyword overrides."""
    merged = {**_JOB_ROW_DEFAULTS, **overrides}
    return JobRow(**merged)  # type: ignore[arg-type] # Why: override dict has broader value types than field annotations


_ATTEMPT_ROW_DEFAULTS: dict[str, object] = {
    "job_id": _FIXED_UUID,
    "attempt": 1,
    "started_at": _NOW,
    "finished_at": _NOW,
    "outcome": "succeeded",
    "error_class": None,
    "error_message": None,
    "error_traceback": None,
    "duration_ms": 100,
    "worker_id": _FIXED_UUID,
    "metadata": dict[str, object](),
}


def _make_attempt_row(**overrides: object) -> AttemptRow:
    """Build a valid AttemptRow, applying keyword overrides."""
    merged = {**_ATTEMPT_ROW_DEFAULTS, **overrides}
    return AttemptRow(**merged)  # type: ignore[arg-type] # Why: override dict has broader value types than field annotations


# ── BACKEND_PROTOCOL_VERSION ────────────────────────────────────────────


class TestProtocolVersion:
    def test_version_is_five(self) -> None:
        """Pins the current protocol version and the bump rule.

        v5: ``mark_succeeded``, ``mark_succeeded_with_conn``, and
        ``mark_cancelled`` return the ``JobRow`` the terminal write itself
        produced, ``None`` when their fence matched no row, where v4
        answered a bare ``bool``. A backend written against v4 answers
        ``True`` for a landed write, and the consumer hands that ``True``
        to a lifecycle hook as the attempt's terminal ``JobRow`` -
        silently misbehaving instead of failing loudly, exactly the drift
        this constant exists to prevent. ``EnqueueArgs`` also gained
        trailing defaulted ``queue_override``, the storage layers persist
        it, the jobs placement fence refuses retiring queues, and
        ``set_queue_retiring``/``retiring_queues`` were added. A backend
        written against v4 accepts the same args object but ignores
        ``queue_override`` and has no retirement concept, silently routing
        durable overrides by assignment and accepting placements into a
        retiring queue - the same drift this constant exists to prevent.

        Bump this constant whenever a change alters an existing protocol
        member's observable contract such that an implementation written
        against the previous version would silently misbehave instead of
        failing loudly; purely additive, ignorably-compatible changes do
        not require a bump (see docs/architecture.md).
        """
        assert BACKEND_PROTOCOL_VERSION == 5

    def test_version_is_int(self) -> None:
        assert isinstance(BACKEND_PROTOCOL_VERSION, int)


# ── B-TG-10: BACKEND_PROTOCOL_VERSION consistency across three modules ────


class TestProtocolVersionConsistency:
    """B-TG-10: all three protocol-implementing modules must declare
    BACKEND_PROTOCOL_VERSION == 5. Importing from each module's namespace
    guards against accidental shadowing or divergence on future bumps.
    """

    def test_protocol_module_version_is_five(self) -> None:
        import taskq.backend._protocol as proto_mod

        assert proto_mod.BACKEND_PROTOCOL_VERSION == 5

    def test_postgres_module_version_is_five(self) -> None:
        import taskq.backend.postgres as pg_mod

        assert pg_mod.BACKEND_PROTOCOL_VERSION == 5

    def test_in_memory_module_version_is_five(self) -> None:
        import taskq.testing.in_memory as mem_mod

        assert mem_mod.BACKEND_PROTOCOL_VERSION == 5

    def test_all_three_versions_equal(self) -> None:
        import taskq.backend._protocol as proto_mod
        import taskq.backend.postgres as pg_mod
        import taskq.testing.in_memory as mem_mod

        versions = {
            "protocol": proto_mod.BACKEND_PROTOCOL_VERSION,
            "postgres": pg_mod.BACKEND_PROTOCOL_VERSION,
            "in_memory": mem_mod.BACKEND_PROTOCOL_VERSION,
        }
        assert len(set(versions.values())) == 1, (
            f"BACKEND_PROTOCOL_VERSION diverged across modules: {versions}"
        )

    def test_fake_backend_version_matches_canonical(self) -> None:
        """``testing.actor.FakeBackend`` must track the canonical constant.

        A hardcoded literal here drifts (stays ``2`` across a
        contract change); it is now bound to the canonical constant, and
        this pin keeps it that way.
        """
        from taskq.testing.actor import FakeBackend

        assert FakeBackend.BACKEND_PROTOCOL_VERSION == BACKEND_PROTOCOL_VERSION


# ── Runtime checkability ───────────────────────────────────────────────


class TestRuntimeCheckable:
    def test_isinstance_dummy_object_is_false(self) -> None:
        assert not isinstance(object(), Backend)

    def test_isinstance_dict_is_false(self) -> None:
        assert not isinstance({}, Backend)


# ── Protocol method count ──────────────────────────────────────────────


class TestMethodCount:
    def test_exactly_eighty_public_members(self) -> None:
        public = [m for m in dir(Backend) if not m.startswith("_")]
        assert len(public) == 80, f"Expected 80 public members, got {len(public)}: {public}"

    def test_all_member_names_present(self) -> None:
        expected = {
            "enqueue",
            "enqueue_batch",
            "enqueue_batch_fast",
            "enqueue_with_conn",
            "supports_transactional_simulation",
            "supports_progress_stream",
            "dispatch_batch",
            "dispatch_budgeted",
            "paused_queues",
            "set_queue_paused",
            "retiring_queues",
            "set_queue_retiring",
            "heartbeat_jobs",
            "extend_reservation_leases",
            "mark_succeeded",
            "mark_succeeded_with_conn",
            "mark_failed_or_retry",
            "mark_cancelled",
            "write_cancel_escalation",
            "mark_abandoned",
            "mark_snoozed",
            "mark_retry_after",
            "mark_interrupted",
            "retry_job",
            "snooze_job",
            "snooze_job_with_conn",
            "write_attempt",
            "get_attempts",
            "get_events",
            "poll_reclaim_events",
            "poll_job_events",
            "latest_event_id",
            "write_cancel_request",
            "cancel_where",
            "list_cancel_candidates",
            "poll_cancel_flags",
            "scheduled_to_pending",
            "deadline_sweep",
            "reclaim_expired_locks",
            "get",
            "list_jobs",
            "count_pending_jobs",
            "count_active_jobs",
            "has_active_descendants",
            "get_actor_max_pending",
            "queue_summary",
            "list_workers",
            "subscribe_wake",
            "subscribe_cancel_wake",
            "subscribe_leader_wake",
            "subscribe_wf_emit_capacity",
            "subscribe_queue_control_wake",
            "create_schedule",
            "converge_schedule",
            "list_schedules",
            "get_schedule_by_name",
            "update_schedule",
            "delete_schedule",
            "delete_schedule_by_name",
            "disable_schedules_for_actors",
            "recover_auto_disabled_schedules",
            "prune_orphan_schedules",
            "enqueue_batch_atomic",
            "create_batch",
            "increment_batch_failures",
            "reset_batch_failures",
            "abort_batch",
            "complete_batch",
            "get_batch",
            "lookup_batch",
            "list_batches",
            "count_batch_non_terminal",
            "prune_old_batches",
            "list_dead_letters",
            "get_dead_letter",
            "dead_letter_summary",
            "redrive_dead_letter",
            "redrive_dead_letters",
            "discard_dead_letters",
            "prune_closed_dead_letters",
        }
        actual = {m for m in dir(Backend) if not m.startswith("_")}
        assert actual == expected


async def test_protocol_has_cancel_where() -> None:
    """Backend protocol declares cancel_where."""
    from taskq.backend._protocol import Backend

    assert hasattr(Backend, "cancel_where")


# ── Return-type annotations ────────────────────────────────────────────


class TestReturnAnnotations:
    """The three terminal writes that hand back the row they wrote
    (``JobRow | None``); the remaining bool writers (cancel escalation,
    abandonment); mark_snoozed and mark_retry_after return tri-state;
    mark_failed_or_retry -> JobRow; write_attempt -> None.
    """

    ROW_METHODS = frozenset(
        {
            "mark_succeeded",
            "mark_succeeded_with_conn",
            "mark_cancelled",
        }
    )

    BOOL_METHODS = frozenset(
        {
            "write_cancel_escalation",
            "mark_abandoned",
        }
    )

    def test_row_returning_terminal_writes(self) -> None:
        import asyncpg

        from taskq.backend._protocol import ConnLike

        for name in self.ROW_METHODS:
            fn = getattr(Backend, name)
            # Why the injected globalns: Backend's conn parameters carry
            # string annotations over TYPE_CHECKING-only imports, so the
            # evaluation namespace must supply both names.
            hints = get_type_hints(
                fn, globalns={**globals(), "asyncpg": asyncpg, "ConnLike": ConnLike}
            )
            assert hints.get("return") == (JobRow | None), (
                f"{name} return annotation should be JobRow | None, got {hints.get('return')}"
            )

    def test_bool_returning_methods(self) -> None:
        for name in self.BOOL_METHODS:
            fn = getattr(Backend, name)
            hints = get_type_hints(fn)
            assert hints.get("return") is bool, (
                f"{name} return annotation should be bool, got {hints.get('return')}"
            )

    def test_mark_failed_or_retry_returns_job_row(self) -> None:
        hints = get_type_hints(Backend.mark_failed_or_retry)
        assert hints.get("return") is JobRow, (
            f"mark_failed_or_retry should return JobRow, got {hints.get('return')}"
        )

    def test_mark_snoozed_returns_tri_state(self) -> None:
        from typing import get_args

        hints = get_type_hints(Backend.mark_snoozed)
        ret = hints.get("return")
        # Non-consuming deferrals/denials refund the claim's attempt
        # increment unconditionally, so the statement has no
        # max-attempts arm: 'failed' is the schedule_to_close deadline
        # exit only.
        expected = {"scheduled", "failed", "noop"}
        assert ret is not None and set(get_args(ret)) == expected, (
            f"mark_snoozed should return Literal['scheduled', 'failed', 'noop'], got {ret}"
        )

    def test_mark_snoozed_outcome_parameter_is_snooze_outcome(self) -> None:
        """The outcome parameter admits exactly the three deferral
        outcomes the statement's arms key on.

        The narrower ``AttemptOutcome`` Literal (eight values, five of
        which key no arm: with ``outcome='succeeded'`` at budget, PG
        fired no arm (job stranded ``running``, call returned ``noop``)
        while the in-memory twin silently rescheduled it uncounted. The
        narrowed Literal makes that disagreement unrepresentable.
        """
        from typing import get_args

        hints = get_type_hints(Backend.mark_snoozed)
        outcome = hints.get("outcome")
        expected = {"snoozed", "reservation_denied", "rate_limit_denied", "released"}
        assert outcome is not None and set(get_args(outcome.__value__)) == expected, (  # type: ignore[attr-defined] # Why: PEP 695 type alias introspection
            f"mark_snoozed's outcome parameter should be SnoozeOutcome - "
            f"the Literal{sorted(expected)} deferral outcomes its arms key "
            f"on - got {outcome!r}"
        )

    def test_mark_retry_after_returns_tri_state(self) -> None:
        from typing import get_args

        hints = get_type_hints(Backend.mark_retry_after)
        ret = hints.get("return")
        expected = {
            "scheduled",
            "failed:DeadlineExceeded",
            "failed:MaxAttemptsExceeded",
            "noop",
        }
        assert ret is not None and set(get_args(ret)) == expected, (
            f"mark_retry_after should return cause-specific failed literals, got {ret}"
        )

    def test_write_attempt_returns_none(self) -> None:
        hints = get_type_hints(Backend.write_attempt)
        assert hints.get("return") is type(None), (
            f"write_attempt should return None, got {hints.get('return')}"
        )


# ── FakeBackend tracks the protocol signature it pins ──────────────────


class TestFakeBackendMarkSnoozedParity:
    """``FakeBackend`` exists to pin the worker against the protocol; a
    stale annotation on its own seam certifies calls the protocol
    forbids. ``mark_snoozed``'s return Literal must carry
    ``"failed:MaxAttemptsExceeded"`` and its ``outcome`` parameter was
    the wide ``AttemptOutcome`` - both drifted behind the contract the
    fake is there to enforce.
    """

    def test_return_literal_matches_protocol(self) -> None:
        from typing import get_args

        from taskq.testing.actor import FakeBackend

        protocol_ret = get_type_hints(Backend.mark_snoozed)["return"]
        fake_ret = get_type_hints(FakeBackend.mark_snoozed)["return"]
        assert set(get_args(fake_ret)) == set(get_args(protocol_ret)), (
            f"FakeBackend.mark_snoozed return Literal drifted from the "
            f"protocol: {fake_ret!r} vs {protocol_ret!r}"
        )

    def test_outcome_parameter_matches_protocol(self) -> None:
        from typing import get_args

        from taskq.testing.actor import FakeBackend

        protocol_outcome = get_type_hints(Backend.mark_snoozed)["outcome"]
        fake_outcome = get_type_hints(FakeBackend.mark_snoozed)["outcome"]
        assert set(get_args(fake_outcome.__value__)) == set(  # type: ignore[attr-defined] # Why: PEP 695 type alias introspection
            get_args(protocol_outcome.__value__)  # type: ignore[attr-defined] # Why: same
        ), (
            f"FakeBackend.mark_snoozed outcome parameter drifted from the "
            f"protocol: {fake_outcome!r} vs {protocol_outcome!r}"
        )


class TestListSchedulesSignatureParity:
    """The protocol's schedule list carries the keyword-only pagination
    contract, and ``FakeBackend`` mirrors its signature and return type."""

    def test_backend_accepts_keyword_only_pagination_arguments(self) -> None:
        import inspect

        from taskq.backend._protocol import ScheduleRecord

        params = inspect.signature(Backend.list_schedules).parameters
        for name in ("disabled_by", "limit", "cursor"):
            assert name in params
            assert params[name].kind is inspect.Parameter.KEYWORD_ONLY
            assert params[name].default is None
        assert get_type_hints(Backend.list_schedules)["return"] == list[ScheduleRecord]

    def test_fake_backend_matches_protocol_pagination_shape(self) -> None:
        from taskq.testing.actor import FakeBackend

        protocol_hints = get_type_hints(Backend.list_schedules)
        fake_hints = get_type_hints(FakeBackend.list_schedules)
        for name in ("disabled_by", "limit", "cursor", "return"):
            assert fake_hints[name] == protocol_hints[name], (
                f"FakeBackend.list_schedules {name} annotation drifted from the protocol"
            )


# ── subscribe_wake is sync, returns AsyncContextManager[Event] ──────────


class TestSubscribeWakeSignature:
    def test_is_not_coroutine_function(self) -> None:
        import inspect

        assert not inspect.iscoroutinefunction(Backend.subscribe_wake)

    def test_return_annotation(self) -> None:
        hints = get_type_hints(Backend.subscribe_wake)
        ret = hints.get("return")
        assert ret is not None
        origin = getattr(ret, "__origin__", None)
        assert origin is AsyncContextManager, (
            f"subscribe_wake return origin should be AsyncContextManager, got {origin}"
        )


# ── Type aliases ────────────────────────────────────────────────────────


class TestTypeAliases:
    def test_job_status_literal_values(self) -> None:
        expected = {
            "pending",
            "scheduled",
            "running",
            "succeeded",
            "failed",
            "cancelled",
            "crashed",
            "abandoned",
        }
        # PEP 695 type aliases wrap the value in TypeAliasType; access
        # the underlying Literal via.__value__ before reading.__args__.
        args = set(JobStatus.__value__.__args__)  # type: ignore[attr-defined] # Why: PEP 695 type alias introspection
        assert args == expected

    def test_attempt_outcome_literal_values(self) -> None:
        expected = {
            "succeeded",
            "failed",
            "snoozed",
            "cancelled",
            "crashed",
            "scheduled",
            "reservation_denied",
            "rate_limit_denied",
        }
        args = set(AttemptOutcome.__value__.__args__)  # type: ignore[attr-defined] # Why: PEP 695 type alias introspection
        assert args == expected

    def test_snooze_outcome_literal_values(self) -> None:
        """SnoozeOutcome - the narrowed outcome set mark_snoozed's arms
        key on - exists as its own alias so every layer (protocol, PG
        terminal, in-memory twin, FakeBackend) shares one source of
        truth instead of re-declaring a Literal that can drift wide."""
        from taskq.backend._protocol import SnoozeOutcome

        expected = {"snoozed", "reservation_denied", "rate_limit_denied", "released"}
        args = set(SnoozeOutcome.__value__.__args__)  # type: ignore[attr-defined] # Why: PEP 695 type alias introspection
        assert args == expected


# ── Dataclass round-trip tests ──────────────────────────────────────────


class TestEnqueueArgsRoundTrip:
    def test_construction_and_asdict(self) -> None:
        args = _make_enqueue_args()
        d = asdict(args)
        rebuilt = EnqueueArgs(**d)
        assert rebuilt == args

    def test_scheduled_at_has_no_default(self) -> None:
        """scheduled_at must be explicitly provided -- no dataclass default."""
        flds = {f.name: f for f in fields(EnqueueArgs)}
        assert flds["scheduled_at"].default is MISSING
        assert flds["scheduled_at"].default_factory is MISSING

    def test_field_count(self) -> None:
        # +4 retry-curve scalars (retry_base/retry_cap/retry_backoff/
        # retry_jitter): stamped onto the jobs row at enqueue so the
        # reclaim sweep can reschedule on the job's own policy.
        # +2 jsonb memos (payload_jsonb_memo/metadata_jsonb_memo): lazy
        # encoding caches the PG binding reuses across statement retries,
        # never constructor input, compare/repr excluded (see the fields).
        # +1 fan-out ledger (parent_id, LIB-2 issue #670): the caller
        # arm reads the ambient parent context and passes it here, the
        # builder stays pure.
        # +1 durable queue override (queue_override): the placement target
        # pinned for the job's life; NULL keeps two-way routing.
        expected = 33
        assert len(fields(EnqueueArgs)) == expected

    def test_pre_v5_positional_construction_preserves_the_retry_curve(self) -> None:
        """The new field must not shift existing positional arguments."""
        args = _make_enqueue_args(
            retry_base=timedelta(seconds=7),
            retry_cap=timedelta(minutes=9),
            retry_backoff="linear",
            retry_jitter=0.35,
        )
        pre_v5_values = [
            getattr(args, field.name)
            for field in fields(EnqueueArgs)
            if field.name != "queue_override"
        ]

        rebuilt = EnqueueArgs(*pre_v5_values)

        assert rebuilt == args
        assert rebuilt.queue_override is None

    def test_frozen(self) -> None:
        args = _make_enqueue_args()
        with pytest.raises(AttributeError):
            args.actor = "changed"  # type: ignore[misc] # Why: deliberately mutating frozen dataclass to test immutability

    def test_optional_fields_accept_none(self) -> None:
        args = _make_enqueue_args(
            identity_key=None,
            fairness_key=None,
            idempotency_key=None,
            trace_id=None,
            span_id=None,
            schedule_to_close=None,
            start_to_close=None,
            heartbeat_timeout=None,
        )
        d = asdict(args)
        for key in (
            "identity_key",
            "fairness_key",
            "idempotency_key",
            "trace_id",
            "span_id",
            "schedule_to_close",
            "start_to_close",
            "heartbeat_timeout",
        ):
            assert d[key] is None


class TestEnqueueArgsJsonbMemo:
    """The lazy jsonb memos: encode once per args, reuse across bindings.

    The double serialization this closes: build_enqueue_args dumps the
    payload into the dict form, and the PG INSERT re-encoded the same dict
    to jsonb text on every statement execution (the bounded retry arms
    re-execute it). The memo carries the encoding on the args instead.
    """

    def test_memo_encodes_exactly_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import taskq.backend._records as records_mod

        args = _make_enqueue_args()
        expected = records_mod.jsonb_param(args.payload)

        count = 0
        real = dumps_jsonb_str

        def counting(value: object) -> str:
            nonlocal count
            count += 1
            return real(value)

        monkeypatch.setattr(records_mod, "dumps_jsonb_str", counting)

        first = records_mod.payload_jsonb_param(args)
        second = records_mod.payload_jsonb_param(args)

        assert count == 1
        assert first == second == expected

    def test_metadata_memo_encodes_exactly_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import taskq.backend._records as records_mod

        args = _make_enqueue_args(metadata={"batch_id": "b1"})
        expected = records_mod.jsonb_param(args.metadata)

        count = 0
        real = dumps_jsonb_str

        def counting(value: object) -> str:
            nonlocal count
            count += 1
            return real(value)

        monkeypatch.setattr(records_mod, "dumps_jsonb_str", counting)

        first = records_mod.metadata_jsonb_param(args)
        second = records_mod.metadata_jsonb_param(args)

        assert count == 1
        assert first == second == expected

    def test_replace_drops_a_stale_memo(self) -> None:
        """dataclasses.replace copies every field; a memo computed for the
        previous payload must not ride onto the replaced struct, or the new
        payload would bind the old encoding."""
        import dataclasses

        import taskq.backend._records as records_mod

        args = _make_enqueue_args()
        memo = records_mod.payload_jsonb_param(args)
        assert memo is not None

        replaced = dataclasses.replace(args, payload={"key": "changed"})
        assert replaced.payload_jsonb_memo is None
        fresh = records_mod.payload_jsonb_param(replaced)
        assert fresh is not None
        assert fresh != memo
        assert "changed" in fresh

    def test_memo_is_not_value_identity(self) -> None:
        """compare/repr excluded: two args differing only in a memo are
        equal, so the cache cannot leak into dedup or assertion diffs."""
        import taskq.backend._records as records_mod

        args = _make_enqueue_args()
        twin = _make_enqueue_args()
        records_mod.payload_jsonb_param(twin)
        assert args == twin
        assert repr(args) == repr(twin)


class TestJobRowRoundTrip:
    def test_construction_and_asdict(self) -> None:
        row = _make_job_row()
        d = asdict(row)
        rebuilt = JobRow(**d)
        assert rebuilt == row

    def test_status_literal_type(self) -> None:
        """status field annotation must be the JobStatus Literal, not str."""
        flds = {f.name: f for f in fields(JobRow)}
        assert flds["status"].type is JobStatus

    def test_field_count(self) -> None:
        # Includes the claim-epoch fence, retry-curve scalars,
        # assignment-routed marker, archive-tier marker, fan-out parent
        # ledger, claim-scoped routing queue, and durable queue override.
        expected = 51
        assert len(fields(JobRow)) == expected

    def test_frozen(self) -> None:
        row = _make_job_row()
        with pytest.raises(AttributeError):
            row.status = "succeeded"  # type: ignore[misc] # Why: deliberately mutating frozen dataclass to test immutability

    def test_all_job_status_values_round_trip(self) -> None:
        for status in JobStatus.__value__.__args__:  # type: ignore[attr-defined] # Why: PEP 695 type alias introspection
            row = _make_job_row(status=str(status))  # type: ignore[arg-type] # Why: str(status) satisfies JobStatus at runtime
            assert row.status == status
            d = asdict(row)
            assert JobRow(**d) == row


class TestAttemptRowRoundTrip:
    def test_construction_and_asdict(self) -> None:
        row = _make_attempt_row()
        d = asdict(row)
        rebuilt = AttemptRow(**d)
        assert rebuilt == row

    def test_outcome_literal_type(self) -> None:
        flds = {f.name: f for f in fields(AttemptRow)}
        assert flds["outcome"].type is AttemptOutcome

    def test_field_count(self) -> None:
        # + the claim-time due_at stamp
        # (01.00.20_04_pre_attempt_due_at.sql): the jobs.scheduled_at the
        # attempt's claim dispatched against; None for a pre-migration
        # attempt (historical due times are unrecoverable, no backfill).
        expected = 12
        assert len(fields(AttemptRow)) == expected

    def test_frozen(self) -> None:
        row = _make_attempt_row()
        with pytest.raises(AttributeError):
            row.outcome = "failed"  # type: ignore[misc] # Why: deliberately mutating frozen dataclass to test immutability


class TestCancelFlagRoundTrip:
    def test_construction_and_asdict(self) -> None:
        flag = CancelFlag(job_id=JobId(_FIXED_UUID), cancel_phase=CancelPhase.COOPERATIVE)
        d = asdict(flag)
        rebuilt = CancelFlag(**d)
        assert rebuilt == flag

    def test_exactly_two_fields(self) -> None:
        names = {f.name for f in fields(CancelFlag)}
        assert names == {"job_id", "cancel_phase"}

    def test_frozen(self) -> None:
        flag = CancelFlag(job_id=JobId(_FIXED_UUID), cancel_phase=CancelPhase.COOPERATIVE)
        with pytest.raises(AttributeError):
            flag.cancel_phase = 2  # type: ignore[misc] # Why: deliberately mutating frozen dataclass to test immutability


class TestJobFilterRoundTrip:
    def test_construction_with_defaults(self) -> None:
        f = JobFilter()
        d = asdict(f)
        rebuilt = JobFilter(**d)
        assert rebuilt == f

    def test_defaults_are_none_or_limit(self) -> None:
        f = JobFilter()
        assert f.queue is None
        assert f.status is None
        assert f.actor is None
        assert f.identity_key is None
        assert f.batch_id is None
        assert f.limit == 100
        assert f.cursor is None

    def test_field_count(self) -> None:
        # 11 predicate/paging fields + the deprecated `active` alias
        # field (compare=False, repr=False). The alias keeps the
        # pre-rename positional slot (10, before created_before) and
        # `unfinished` is appended last, so pre-rename positional calls
        # still bind their arguments the way they did before the rename.
        expected = 12
        assert len(fields(JobFilter)) == expected

    def test_frozen(self) -> None:
        f = JobFilter()
        with pytest.raises(AttributeError):
            f.queue = "q1"  # type: ignore[misc] # Why: deliberately mutating frozen dataclass to test immutability


class TestErrorInfoRoundTrip:
    def test_construction_and_asdict(self) -> None:
        info = ErrorInfo(
            error_class="ValueError",
            error_message="bad input",
            error_traceback=None,
        )
        d = asdict(info)
        rebuilt = ErrorInfo(**d)
        assert rebuilt == info

    def test_field_count(self) -> None:
        expected = 3
        assert len(fields(ErrorInfo)) == expected

    def test_frozen(self) -> None:
        info = ErrorInfo(
            error_class="ValueError",
            error_message="bad input",
            error_traceback=None,
        )
        with pytest.raises(AttributeError):
            info.error_class = "TypeError"  # type: ignore[misc] # Why: deliberately mutating frozen dataclass to test immutability


class TestJobPageRoundTrip:
    def test_construction_and_asdict(self) -> None:
        row = _make_job_row()
        page = JobPage(jobs=[row], next_cursor=None)
        d = asdict(page)
        # asdict recursively converts nested dataclasses to dicts, so
        # JobPage(**d) would produce jobs=list[dict] instead of list[JobRow].
        # Reconstruct each JobRow from its dict representation.
        rebuilt = JobPage(
            jobs=[JobRow(**j) for j in d["jobs"]],  # type: ignore[arg-type] # Why: asdict produces dicts; runtime types are correct
            next_cursor=d["next_cursor"],
        )
        assert rebuilt == page

    def test_field_count(self) -> None:
        expected = 2
        assert len(fields(JobPage)) == expected

    def test_frozen(self) -> None:
        page = JobPage(jobs=[], next_cursor=None)
        with pytest.raises(AttributeError):
            page.next_cursor = "abc"  # type: ignore[misc] # Why: deliberately mutating frozen dataclass to test immutability


# ── No forbidden imports ───────────────────────────────────────────────


class TestNoForbiddenImports:
    def test_backend_module_does_not_import_pytest(self) -> None:
        import taskq.backend as backend_mod

        assert "pytest" not in dir(backend_mod)

    def test_backend_module_does_not_import_testcontainers(self) -> None:
        import sys

        mod = sys.modules.get("taskq.backend")
        assert mod is not None
        assert "testcontainers" not in dir(mod)

    def test_backend_module_does_not_import_redis(self) -> None:
        import sys

        mod = sys.modules.get("taskq.backend")
        assert mod is not None
        assert "redis" not in dir(mod)


class TestBatchLookupCarriers:
    def test_carriers_are_frozen_slotted_and_round_trip(self) -> None:
        row = BatchRow(
            id=_FIXED_UUID,
            queue="default",
            status="active",
            expected_size=1,
            consecutive_failures=0,
            failure_threshold=None,
            finalizer_job_id=None,
            originating_actor="test_actor",
            created_at=_NOW,
            completed_at=None,
            metadata={"nested": {"value": 1}},
        )
        found = BatchFound(row=row)
        retained = BatchMembersRetained(batch_id=_FIXED_UUID, tier="archive")
        missing = BatchNotRetained(batch_id=_FIXED_UUID)

        assert BatchFound(row=BatchRow(**asdict(found)["row"])) == found
        assert not hasattr(found, "__dict__")
        assert not hasattr(retained, "__dict__")
        assert not hasattr(missing, "__dict__")
        for carrier, field_name in (
            (found, "row"),
            (retained, "tier"),
            (missing, "batch_id"),
        ):
            with pytest.raises(FrozenInstanceError):
                setattr(carrier, field_name, None)

    def test_batch_lookup_alias_names_the_three_carriers(self) -> None:
        from typing import get_args

        assert set(get_args(BatchLookup.__value__)) == {  # type: ignore[attr-defined] # Why: PEP 695 type alias introspection
            BatchFound,
            BatchMembersRetained,
            BatchNotRetained,
        }

    def test_carriers_and_validator_are_exported_once(self) -> None:
        import taskq.backend as backend_mod
        from taskq.backend import _protocol

        for name in (
            "BatchFound",
            "BatchLookup",
            "BatchMembersRetained",
            "BatchNotRetained",
        ):
            assert getattr(backend_mod, name) is getattr(_protocol, name)
            assert name in backend_mod.__all__
        for name in (
            "BatchFound",
            "BatchLookup",
            "BatchMembersRetained",
            "BatchNotRetained",
            "validate_batch_lookup_bounds",
        ):
            assert name in _protocol.__all__


# ── write_cancel_escalation phase annotation ────────────────────────────


class TestWriteCancelEscalationPhaseLiteral:
    def test_phase_is_literal_two(self) -> None:
        hints = get_type_hints(Backend.write_cancel_escalation)
        phase_type = hints.get("phase")
        assert phase_type is not None
        origin = getattr(phase_type, "__origin__", None)
        assert origin is Literal
        args = getattr(phase_type, "__args__", ())
        assert args == (2,)
