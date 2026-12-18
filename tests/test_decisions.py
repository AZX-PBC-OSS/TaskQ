"""Behavioural contract for structured decision records and bounded redaction.

Covers the neutral-core decision surface: argument validation (before any sink
attempt, even on an unwired context), durable version-1 envelope persistence
through both in-memory actor entry points and PostgreSQL, the 64-per-attempt
actor cap, best-effort sink failure handling, secret redaction and bounds, and
the shared bounded-walk redaction pipeline.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest
import structlog
from pydantic import BaseModel
from structlog.testing import capture_logs

from taskq import BoundedValueView, DecisionReceipt, DecisionRecord, WalkBudget
from taskq._decisions import DecisionAttemptState, DecisionCoordinates, record_decision
from taskq._ids import new_job_id, new_uuid
from taskq._io_redact import (
    WALK_PRUNED_MARKER,
    bounded_value_view,
    redact_json_doc,
)
from taskq._json import dumps, dumps_str
from taskq.backend._protocol import EVENT_KIND_DECISION, EventRow, JobId
from taskq.backend.clock import SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.client._jobs import JobsClient
from taskq.client._taskq import TaskQ
from taskq.context import JobContext
from taskq.events import watch_events
from taskq.settings import TaskQSettings
from taskq.testing.actor import default_actor_config
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ActorRunnerCallable, JobsApp
from taskq.testing.in_memory import InMemoryBackend, PassthroughPayload
from taskq.testing.job_context import make_job_context
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.pg import create_running_job, create_worker
from taskq.worker._consumer import consume_one_job

_START = datetime(2025, 1, 1, tzinfo=UTC)
_ENVELOPE_KEYS = {
    "version",
    "origin",
    "name",
    "outcome",
    "reason",
    "alternatives",
    "correlation_key",
    "data",
    "step_key",
    "map_index",
    "attempt",
    "claim_epoch",
    "iteration",
}


class _DataModel(BaseModel):
    password: str
    count: int


class _FailingDecisionSinkBackend(InMemoryBackend):
    async def append_decision_event(self, job_id: JobId, envelope: dict[str, object]) -> int:
        raise RuntimeError("decision store unavailable")


def _unwired_context() -> JobContext[BaseModel]:
    """A context with no decision sink wired (jobs supplied, no backend)."""
    backend = InMemoryBackend(clock=FakeClock(_START))
    jobs = SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=backend)
    return make_job_context(PassthroughPayload(), jobs=jobs)


def _taskq_over(backend: InMemoryBackend) -> TaskQ:
    """A TaskQ client whose backend is *backend*, for the watch_events feed."""
    tq = TaskQ.__new__(TaskQ)
    tq._client = JobsClient(  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ cannot be constructed with an in-memory backend; this is the established injection seam for the event-feed contract.
        backend,
        settings=TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"}),
    )
    return tq


# ── Validation and bounds ─────────────────────────────────────────────


@pytest.mark.parametrize(
    ("kwargs", "expected_exc", "match"),
    [
        pytest.param(
            {"name": 123, "outcome": "ok"}, TypeError, "decision name must be a str", id="name-type"
        ),
        pytest.param(
            {"name": "", "outcome": "ok"},
            ValueError,
            "decision name must be",
            id="name-empty",
        ),
        pytest.param(
            {"name": "1bad", "outcome": "ok"},
            ValueError,
            "decision name must be",
            id="name-leading-digit",
        ),
        pytest.param(
            {"name": "has space", "outcome": "ok"},
            ValueError,
            "decision name must be",
            id="name-bad-char",
        ),
        pytest.param(
            {"name": "a" * 129, "outcome": "ok"},
            ValueError,
            "decision name must be",
            id="name-too-long",
        ),
        pytest.param(
            {"name": "bad\x00name", "outcome": "ok"},
            ValueError,
            "decision name must be",
            id="name-nul",
        ),
        pytest.param({"name": "ok", "outcome": ""}, ValueError, "non-empty", id="outcome-empty"),
        pytest.param(
            {"name": "ok", "outcome": "o" * 129},
            ValueError,
            "at most 128 characters",
            id="outcome-too-long",
        ),
        pytest.param(
            {"name": "ok", "outcome": "bad\x00outcome"},
            ValueError,
            "NUL character",
            id="outcome-nul",
        ),
        pytest.param(
            {"name": "ok", "outcome": 5},
            TypeError,
            "decision outcome must be a str",
            id="outcome-type",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "reason": 5},
            TypeError,
            "decision reason must be a str",
            id="reason-type",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "reason": "bad\x00reason"},
            ValueError,
            "NUL character",
            id="reason-nul",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "correlation_key": 5},
            TypeError,
            "decision correlation_key must be a str",
            id="correlation-key-type",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "correlation_key": "bad\x00key"},
            ValueError,
            "NUL character",
            id="correlation-key-nul",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "alternatives": "primary"},
            TypeError,
            "alternatives must be a sequence of strings",
            id="alternatives-bare-string",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "alternatives": [1]},
            TypeError,
            r"alternatives\[0\] must be a str",
            id="alternatives-element-type",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "alternatives": [""]},
            ValueError,
            r"alternatives\[0\] must be non-empty",
            id="alternatives-element-empty",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "alternatives": ["a" * 129]},
            ValueError,
            "at most 128 characters",
            id="alternatives-element-too-long",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "alternatives": ["a"] * 33},
            ValueError,
            "at most 32 entries",
            id="alternatives-too-many",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "alternatives": ["bad\x00alt"]},
            ValueError,
            "NUL character",
            id="alternatives-nul",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "data": "not-a-mapping"},
            TypeError,
            "mapping or BaseModel",
            id="data-type",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "data": [1, 2]},
            TypeError,
            "mapping or BaseModel",
            id="data-list",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "data": {"nested": {"value": "bad\x00value"}}},
            ValueError,
            "NUL character",
            id="data-nul",
        ),
        pytest.param(
            {"name": "ok", "outcome": "ok", "data": {1: "value"}},
            TypeError,
            "Dict key must be str",
            id="data-non-string-key",
        ),
    ],
)
async def test_record_decision_rejects_invalid_arguments_on_an_unwired_context(
    kwargs: dict[str, object],
    expected_exc: type[Exception],
    match: str,
) -> None:
    """Malformed arguments raise ValueError/TypeError before any sink attempt,
    even when no sink is wired and nothing could be persisted."""
    ctx = _unwired_context()

    with pytest.raises(expected_exc, match=match):
        await ctx.record_decision(**kwargs)  # pyright: ignore[reportArgumentType]  # Why: the parametrize table exercises malformed runtime arguments against the validation boundary.


async def test_over_cap_alternatives_are_rejected_without_consuming_the_sequence() -> None:
    """The 32-entry guard uses the sequence's length before iteration, so an
    over-cap input cannot make validation allocate and walk the whole input."""

    class OverCapAlternatives(Sequence[str]):
        def __init__(self) -> None:
            self.items_read = 0

        def __len__(self) -> int:
            return 33

        def __getitem__(self, index: int) -> str:  # pyright: ignore[reportIncompatibleMethodOverride]  # Why: Sequence's iterator consumes integer indices only; this 33-item double deliberately omits slice support.
            if index >= 33:
                raise IndexError(index)
            self.items_read += 1
            return "alternative"

    alternatives = OverCapAlternatives()
    ctx = _unwired_context()

    with pytest.raises(ValueError, match="at most 32 entries"):
        await ctx.record_decision("bounded.alternatives", "ok", alternatives=alternatives)

    assert alternatives.items_read == 0


async def test_unwired_context_drops_decisions_honestly_and_still_enforces_the_cap() -> None:
    """A valid call on an unwired context returns persisted=False with
    dropped_reason='no_sink', emits one debug notice per attempt, and the
    65th call returns the cap refusal (the cap is counted per context)."""
    ctx = _unwired_context()

    with capture_logs() as logs:
        receipts = [await ctx.record_decision("noop.decision", "ok") for _ in range(65)]

    assert [receipt.persisted for receipt in receipts] == [False] * 65
    assert {receipt.dropped_reason for receipt in receipts[:64]} == {"no_sink"}
    assert receipts[64].dropped_reason == "attempt_limit_exceeded"
    no_sink = [entry for entry in logs if entry["event"] == "decision-dropped-no-sink"]
    assert len(no_sink) == 1
    assert no_sink[0]["log_level"] == "debug"
    capped = [entry for entry in logs if entry["event"] == "decision-attempt-limit-exceeded"]
    assert len(capped) == 1
    assert capped[0]["log_level"] == "warning"


# ── Persistence through the in-memory actor entry points ──────────────


async def test_actor_records_a_decision_through_actor_runner(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """An actor's record_decision call persists a version-1 decision row that
    watch_events(kinds=[EVENT_KIND_DECISION]) observes and DecisionRecord
    decodes, with secrets masked before persistence."""
    job_id = new_job_id()
    receipts: list[DecisionReceipt] = []

    async def handler(payload: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        receipts.append(
            await ctx.record_decision(
                "route.choose",
                "primary",
                reason="password=hunter2 selected primary",
                alternatives=["primary", "fallback"],
                data={
                    "nested": {
                        "password": "password=hunter2",
                        "sk-live-canary-1234567890": "value",
                    },
                    "note": "ok",
                },
                correlation_key="postgresql://u:hunter2@db.internal/taskq",
            )
        )
        return {"ok": True}

    result = await actor_runner(
        handler, {}, backend=memory_jobs, job_id=job_id, attempt=2, claim_epoch=7
    )

    assert result == {"ok": True}
    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt.persisted is True
    assert isinstance(receipt.event_id, int)
    assert receipt.dropped_reason is None
    assert receipt.error_class is None

    events = await memory_jobs.get_events(job_id)
    assert len(events) == 1
    event = events[0]
    assert event.event_id == receipt.event_id
    assert event.kind == EVENT_KIND_DECISION
    detail = event.detail
    assert set(detail) == _ENVELOPE_KEYS
    assert detail["version"] == 1
    assert detail["origin"] == "actor"
    assert detail["name"] == "route.choose"
    assert detail["outcome"] == "primary"
    assert detail["alternatives"] == ["primary", "fallback"]
    assert detail["step_key"] is None
    assert detail["map_index"] is None
    assert detail["attempt"] == 2
    assert detail["claim_epoch"] == 7
    assert detail["iteration"] is None
    serialized = dumps_str(detail)
    assert "hunter2" not in serialized
    assert "sk-live-canary-1234567890" not in serialized
    assert "***" in serialized

    tq = _taskq_over(memory_jobs)
    async with contextlib.aclosing(
        watch_events(tq, after_id=0, kinds=[EVENT_KIND_DECISION], poll_interval=0.01)
    ) as stream:
        watched = await asyncio.wait_for(anext(stream), timeout=2.0)
    assert watched.event_id == receipt.event_id

    record = DecisionRecord.from_event(watched)
    assert record.job_id == job_id
    assert record.event_id == receipt.event_id
    assert record.occurred_at == event.occurred_at
    assert record.origin == "actor"
    assert record.name == "route.choose"
    assert record.outcome == "primary"
    assert record.alternatives == ("primary", "fallback")
    assert record.attempt == 2
    assert record.claim_epoch == 7
    assert record.step_key is None
    assert isinstance(record.data, dict)


async def test_record_decision_persists_through_run_until_drained() -> None:
    """The in-memory runner's stub context wires the same decision sink: a
    stub's record_decision call lands a decision event and the job succeeds."""
    backend = InMemoryBackend(clock=FakeClock(_START))
    receipts: list[DecisionReceipt] = []

    async def stub(payload: object, ctx: object) -> object:
        receipts.append(
            await ctx.record_decision(  # pyright: ignore[reportAttributeAccessIssue]  # Why: _StubContext is duck-typed; this pins the documented actor-facing surface.
                "stub.decision", "yes", reason="password=hunter2"
            )
        )
        return {"ok": True}

    backend.register_stub("decision_stub", stub, payload_type=PassthroughPayload)
    args = make_enqueue_args(actor="decision_stub", scheduled_at=_START)
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded"
    assert len(receipts) == 1
    assert receipts[0].persisted is True
    events = await backend.get_events(args.id)
    decisions = [event for event in events if event.kind == EVENT_KIND_DECISION]
    assert len(decisions) == 1
    assert decisions[0].detail["name"] == "stub.decision"
    assert "hunter2" not in dumps_str(decisions[0].detail)


async def test_actor_decision_cap_is_64_per_attempt_with_one_warning(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """66 actor decisions persist the first 64, drop the rest with the named
    reason, and emit exactly one warning for the attempt; a fresh attempt's
    context owns a fresh counter."""
    job_id = new_job_id()
    receipts: list[DecisionReceipt] = []

    async def spam(payload: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        for _ in range(66):
            receipts.append(await ctx.record_decision("cap.decision", "ok"))
        return {"ok": True}

    with capture_logs() as logs:
        result = await actor_runner(spam, {}, backend=memory_jobs, job_id=job_id)

    assert result == {"ok": True}
    assert [receipt.persisted for receipt in receipts] == [True] * 64 + [False, False]
    assert [receipt.dropped_reason for receipt in receipts[64:]] == [
        "attempt_limit_exceeded",
        "attempt_limit_exceeded",
    ]
    assert all(receipt.event_id is not None for receipt in receipts[:64])
    assert len(await memory_jobs.get_events(job_id)) == 64
    warnings = [entry for entry in logs if entry["event"] == "decision-attempt-limit-exceeded"]
    assert len(warnings) == 1
    assert warnings[0]["log_level"] == "warning"
    assert warnings[0]["limit"] == 64
    assert warnings[0]["attempt"] == 1

    fresh: list[DecisionReceipt] = []

    async def one(payload: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        fresh.append(await ctx.record_decision("cap.decision", "ok"))
        return {"ok": True}

    await actor_runner(one, {}, backend=memory_jobs, job_id=job_id, attempt=2)
    assert fresh[0].persisted is True


async def test_sink_failure_returns_receipt_logs_warning_bumps_metric_and_job_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing decision sink never fails the actor: the receipt names the
    error class, one classified warning is logged, the persist-failure metric
    is bumped, and the job still reaches succeeded."""
    pytest.importorskip("opentelemetry.sdk", reason="decision metric assertion requires [otel]")
    from taskq.testing.otel import attribute_str, counter_data_points, setup_meter

    reader = setup_meter(monkeypatch)
    backend = _FailingDecisionSinkBackend(clock=FakeClock(_START))
    receipts: list[DecisionReceipt] = []

    async def stub(payload: object, ctx: object) -> object:
        receipts.append(
            await ctx.record_decision(  # pyright: ignore[reportAttributeAccessIssue]  # Why: _StubContext is duck-typed; this pins the actor-facing surface.
                "failing.decision", "ok"
            )
        )
        return {"ok": True}

    backend.register_stub("failing_sink_stub", stub, payload_type=PassthroughPayload)
    args = make_enqueue_args(actor="failing_sink_stub", scheduled_at=_START)
    await backend.enqueue(args)
    with capture_logs() as logs:
        await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded"
    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt.persisted is False
    assert receipt.error_class == "RuntimeError"
    assert receipt.event_id is None
    assert receipt.dropped_reason is None

    failures = [entry for entry in logs if entry["event"] == "decision-persist-failed"]
    assert len(failures) == 1
    assert failures[0]["log_level"] == "warning"
    assert failures[0]["decision_name"] == "failing.decision"
    assert failures[0]["error_class"] == "RuntimeError"
    assert failures[0]["error_message"] == "decision store unavailable"

    points = counter_data_points(reader, "taskq.decision.persist_failures")
    assert len(points) == 1
    assert points[0].attributes is not None
    assert attribute_str(points[0].attributes["error_type"]) == "RuntimeError"
    assert points[0].value == 1


# ── Redaction and bounds on stored decision fields ────────────────────


async def test_scalar_fields_are_redacted_and_bounded_with_markers(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """Outcome, reason, correlation_key, and alternatives are redacted, then
    bounded to their caps with an explicit marker when redaction inflates them."""
    job_id = new_job_id()

    async def handler(payload: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        receipt = await ctx.record_decision(
            "bounds.decision",
            "password=hunter2",
            reason="password=hunter2 " + "a" * 2_000,
            alternatives=["password=hunter2"],
            correlation_key="postgresql://u:hunter2@db.internal/taskq/" + "x" * 200,
            data={"password": "password=hunter2", "note": "plain"},
        )
        assert receipt.persisted is True
        return {"ok": True}

    result = await actor_runner(handler, {}, backend=memory_jobs, job_id=job_id)
    assert result == {"ok": True}

    detail = (await memory_jobs.get_events(job_id))[0].detail
    outcome = detail["outcome"]
    assert isinstance(outcome, str)
    assert outcome == "password=***"
    assert len(outcome) <= 128

    reason = detail["reason"]
    assert isinstance(reason, str)
    assert len(reason) <= 1_024
    assert reason.endswith("… [truncated]")
    assert len(reason) > 100, "the kept head uses the budget instead of cutting at a word edge"

    correlation_key = detail["correlation_key"]
    assert isinstance(correlation_key, str)
    assert len(correlation_key) <= 128
    assert correlation_key.endswith("… [truncated]")

    alternatives = detail["alternatives"]
    assert isinstance(alternatives, list)
    assert alternatives == ["password=***"]

    data = detail["data"]
    assert isinstance(data, dict)
    assert "hunter2" not in dumps_str(data)
    assert dumps_str(detail).count("hunter2") == 0

    from taskq._decisions import DecisionCoordinates, prepare_decision_envelope

    hook_envelope = prepare_decision_envelope(
        coordinates=DecisionCoordinates(job_id=job_id, origin="actor"),
        name="bounds.hook",
        outcome="tenant-token-secret",
        redact=lambda text: text.replace("tenant-token-secret", "[redacted:" + "x" * 200 + "]"),
    )
    hook_outcome = hook_envelope["outcome"]
    assert isinstance(hook_outcome, str)
    assert "tenant-token-secret" not in hook_outcome
    assert len(hook_outcome) <= 128
    assert hook_outcome.endswith("… [truncated]")


async def test_large_data_is_pre_trimmed_redacted_and_capped_with_marker(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """A multi-megabyte data mapping is bounded, secret-masked, and stored as
    an explicit ``__truncated__`` envelope whose own encoding fits 8 KiB."""
    job_id = new_job_id()

    async def handler(payload: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        receipt = await ctx.record_decision(
            "large.data",
            "ok",
            data={
                "blob": "password=hunter2 " + "A" * 200_000,
                "password": "password=hunter2",
                "sk-live-canary-key-1234567890": "value",
            },
        )
        assert receipt.persisted is True
        return {"ok": True}

    result = await actor_runner(handler, {}, backend=memory_jobs, job_id=job_id)
    assert result == {"ok": True}

    detail = (await memory_jobs.get_events(job_id))[0].detail
    data = detail["data"]
    assert isinstance(data, dict)
    assert data["__truncated__"] is True
    preview = data["preview"]
    assert isinstance(preview, str)
    assert len(dumps(data)) <= 8 * 1024
    serialized = dumps_str(detail)
    assert "hunter2" not in serialized
    assert "sk-live-canary-key-1234567890" not in serialized
    assert "A" * 200_000 not in serialized


async def test_data_under_8_kib_persists_intact_while_over_8_kib_truncates(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """Structured data up to the 8 KiB cap persists intact without being cut
    by the smaller display walk budget, while payloads over 8 KiB truncate
    cleanly within 8 KiB."""
    job_id = new_job_id()
    under_cap = {"blob": "x" * 7900}
    exact_cap = {"blob": "y" * (8 * 1024 - len(b'{"blob":""}'))}
    over_cap = {"blob": "z" * (8 * 1024 - len(b'{"blob":""}') + 1)}
    assert len(dumps(under_cap)) < 8 * 1024
    assert len(dumps(exact_cap)) == 8 * 1024
    assert len(dumps(over_cap)) == 8 * 1024 + 1

    async def handler(payload: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        assert (await ctx.record_decision("cap.under", "ok", data=under_cap)).persisted is True
        assert (await ctx.record_decision("cap.exact", "ok", data=exact_cap)).persisted is True
        assert (await ctx.record_decision("cap.over", "ok", data=over_cap)).persisted is True
        return {"ok": True}

    assert await actor_runner(handler, {}, backend=memory_jobs, job_id=job_id) == {"ok": True}
    events = await memory_jobs.get_events(job_id)
    by_name = {str(event.detail["name"]): event.detail["data"] for event in events}
    assert by_name["cap.under"] == under_cap
    assert by_name["cap.exact"] == exact_cap
    over_stored = by_name["cap.over"]
    assert isinstance(over_stored, dict)
    assert over_stored["__truncated__"] is True
    assert isinstance(over_stored["preview"], str)
    assert len(dumps(over_stored)) <= 8 * 1024

    from taskq._decisions import prepare_decision_envelope

    inflated = prepare_decision_envelope(
        coordinates=DecisionCoordinates(job_id=job_id, origin="actor"),
        name="cap.inflated",
        outcome="ok",
        data={"token": "expand-me"},
        redact=lambda text: text.replace("expand-me", "R" * 9_000),
    )["data"]
    assert isinstance(inflated, dict)
    assert inflated["__truncated__"] is True
    assert len(dumps(inflated)) <= 8 * 1024


async def test_decision_data_accepts_a_pydantic_model_and_masks_secret_keys(
    actor_runner: ActorRunnerCallable,
    memory_jobs: InMemoryBackend,
) -> None:
    """A BaseModel data argument is dumped to JSON, redacted through the
    shared walker (values and keys), and persisted under the cap."""
    job_id = new_job_id()

    async def handler(payload: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        receipt = await ctx.record_decision(
            "model.data",
            "ok",
            data=_DataModel(password="password=hunter2", count=2),
            correlation_key="sk-live-canary-key-1234567890",
        )
        assert receipt.persisted is True
        return {"ok": True}

    result = await actor_runner(handler, {}, backend=memory_jobs, job_id=job_id)
    assert result == {"ok": True}

    detail = (await memory_jobs.get_events(job_id))[0].detail
    data = detail["data"]
    assert isinstance(data, dict)
    assert data["count"] == 2
    assert data["password"] == "password=***"
    correlation_key = detail["correlation_key"]
    assert isinstance(correlation_key, str)
    assert "sk-live-canary-key-1234567890" not in correlation_key
    assert "hunter2" not in dumps_str(detail)


# ── DecisionRecord decoding ───────────────────────────────────────────


@pytest.mark.parametrize("version", [True, 1.0, "1"], ids=["bool", "float", "string"])
def test_decision_record_from_event_rejects_a_non_integer_version(version: object) -> None:
    event = EventRow(
        event_id=3,
        job_id=new_job_id(),
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        kind=EVENT_KIND_DECISION,
        detail={"version": version, "origin": "actor", "name": "n", "outcome": "o"},
    )

    with pytest.raises(ValueError, match="unsupported decision envelope version"):
        DecisionRecord.from_event(event)


def test_decision_record_from_event_rejects_non_decision_and_unknown_version() -> None:
    job_id = new_job_id()
    occurred_at = datetime(2025, 1, 1, tzinfo=UTC)
    state_event = EventRow(
        event_id=1,
        job_id=job_id,
        occurred_at=occurred_at,
        kind="state_change",
        detail={"from_state": "running", "to_state": "succeeded"},
    )
    with pytest.raises(ValueError, match="expected a 'decision' event row"):
        DecisionRecord.from_event(state_event)

    future_event = EventRow(
        event_id=2,
        job_id=job_id,
        occurred_at=occurred_at,
        kind=EVENT_KIND_DECISION,
        detail={"version": 2, "origin": "actor", "name": "n", "outcome": "o"},
    )
    with pytest.raises(ValueError, match="unsupported decision envelope version"):
        DecisionRecord.from_event(future_event)


# ── Shared bounded redaction pipeline (_io_redact) ────────────────────


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_depth": -1},
        {"max_nodes": -1},
        {"max_chars": -1},
    ],
)
def test_walk_budget_rejects_negative_limits(kwargs: dict[str, int]) -> None:
    with pytest.raises(ValueError):
        WalkBudget(**kwargs)


def test_walk_budget_rejects_a_char_limit_that_cannot_hold_a_cut_marker() -> None:
    with pytest.raises(ValueError, match="max_chars"):
        WalkBudget(max_chars=1)


def test_bounded_value_view_pre_trims_before_redacting_a_multi_megabyte_document() -> None:
    """The walk is bounded before redaction runs, the served value carries the
    named marker, and a secret inside the kept band is still masked."""
    view = bounded_value_view({"blob": "password=hunter2 " + "A" * 2_000_000})

    assert isinstance(view, BoundedValueView)
    assert view.truncated is True
    assert view.note is not None
    assert "walk budget" in view.note
    assert view.chars_served <= 8_000
    assert view.nodes_walked <= 2_048
    served = dumps_str(view.value)
    assert len(served) <= view.chars_served
    assert WALK_PRUNED_MARKER in served
    assert "hunter2" not in served


def test_bounded_value_view_leaves_a_small_document_unchanged() -> None:
    small: dict[str, object] = {"small": "ok", "list": [1, 2, 3]}

    view = bounded_value_view(small)

    assert view.truncated is False
    assert view.note is None
    assert view.value == small
    assert view.nodes_walked > 0
    assert view.chars_served > 0


def test_bounded_value_view_handles_pathologically_deep_nesting() -> None:
    deep: object = "leaf"
    for _ in range(50_000):
        deep = [deep]

    view = bounded_value_view(deep)

    assert view.truncated is True
    assert view.note is not None
    assert view.nodes_walked <= 2_048


def test_bounded_value_view_honors_a_custom_budget() -> None:
    budget = WalkBudget(max_depth=1, max_nodes=3, max_chars=200)

    view = bounded_value_view(
        {"a": [1, 2, 3], "b": "x" * 500},
        budget=budget,
    )

    assert view.truncated is True
    assert view.note is not None
    assert view.nodes_walked <= budget.max_nodes
    assert view.chars_served <= budget.max_chars
    assert len(dumps_str(view.value)) <= view.chars_served


def test_bounded_value_view_bounds_accounting_for_an_oversized_key() -> None:
    oversized_key = "k" * 2_000_000

    view = bounded_value_view({oversized_key: "value"})

    assert view.truncated is True
    assert view.chars_served <= 8_000
    assert view.nodes_walked <= 2_048
    served = dumps_str(view.value)
    assert len(served) <= view.chars_served
    assert oversized_key not in served
    assert WALK_PRUNED_MARKER in served


def test_bounded_value_view_pre_trims_a_multi_megabyte_tuple_value() -> None:
    """A tuple encodes as a JSON array, so the pre-trim walks and bounds its
    elements before redaction (a multi-megabyte tuple element cannot ride as
    an unbounded leaf)."""
    view = bounded_value_view({"items": ("password=hunter2 " + "A" * 2_000_000,)})

    assert view.truncated is True
    assert view.chars_served <= 8_000
    served = dumps_str(view.value)
    assert len(served) <= view.chars_served
    assert "hunter2" not in served


def test_bounded_value_view_preserves_a_marker_keyed_entry() -> None:
    doc: dict[str, object] = {WALK_PRUNED_MARKER: "legit-entry"}
    for index in range(2_000):
        doc[f"k{index}"] = "x"

    view = bounded_value_view(doc)

    assert isinstance(view.value, dict)
    assert view.value[WALK_PRUNED_MARKER] == "legit-entry"
    assert WALK_PRUNED_MARKER + "[2]" in view.value


def test_bounded_value_view_bounds_json_escape_inflation() -> None:
    view = bounded_value_view("\n" * 7_000)

    assert view.truncated is True
    assert view.chars_served <= 8_000
    assert len(dumps_str(view.value)) <= 8_000


def test_bounded_value_view_rebounds_redact_hook_inflation() -> None:
    budget = WalkBudget(max_chars=200)

    view = bounded_value_view({"text": "ok"}, budget=budget, redact=lambda text: text * 200)

    assert view.truncated is True
    assert view.chars_served <= budget.max_chars
    assert len(dumps_str(view.value)) <= budget.max_chars


def test_shared_redact_json_doc_masks_values_and_keys_and_hooks_values_only() -> None:
    """One walker masks value and key strings through the vetted chain and
    token-head pass, and post-composes the optional hook on values only."""
    out = redact_json_doc(
        {
            "sk-live-canary-key-1234567890": "value",
            "plain": "password=hunter2",
        },
        redact=lambda text: f"{text}|hook",
    )

    assert isinstance(out, dict)
    assert "sk-live-canary-key-1234567890" not in out
    assert all("|hook" not in key for key in out)
    rendered = dumps_str(out)
    assert "hunter2" not in rendered
    assert "|hook" in rendered


# ── PostgreSQL integration ────────────────────────────────────────────


@pytest.mark.integration
async def test_record_decision_persists_to_job_events_on_postgres(clean_jobs_app: JobsApp) -> None:
    """A running actor's record_decision persists a version-1 kind='decision'
    row through the PostgreSQL backend, redacted and bounded, observable via
    the decision-kind event poll."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema: str = deps.settings.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = JobId(await create_running_job(conn, schema, worker_id, with_events=False))
    job_row = await backend.get(job_id)
    assert job_row is not None

    receipts: list[DecisionReceipt] = []

    async def run_actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        receipts.append(
            await ctx.record_decision(
                "route.choose",
                "primary",
                reason="password=hunter2 selected primary",
                alternatives=["primary", "fallback"],
                data={"blob": "password=hunter2 " + "A" * 200_000},
                correlation_key="postgresql://u:hunter2@db.internal/taskq",
            )
        )
        return {"ok": True}

    outcome = await consume_one_job(
        backend,
        job_row,
        worker_id,
        run_actor=run_actor,
        actor_config=default_actor_config(),
        payload_type=PassthroughPayload,
        clock=SystemClock(),
        deps=deps,
        active_jobs=deps.active_jobs,
    )
    assert outcome == "succeeded"
    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt.persisted is True
    assert isinstance(receipt.event_id, int)

    events = await backend.get_events(job_id)
    decision_rows = [event for event in events if event.kind == EVENT_KIND_DECISION]
    assert len(decision_rows) == 1
    decision_row = decision_rows[0]
    assert decision_row.event_id == receipt.event_id
    assert decision_row.detail["version"] == 1
    assert decision_row.detail["origin"] == "actor"
    assert decision_row.detail["attempt"] == 1
    assert decision_row.detail["claim_epoch"] == job_row.claim_epoch
    serialized = dumps_str(decision_row.detail)
    assert "hunter2" not in serialized
    assert "A" * 200_000 not in serialized

    record = DecisionRecord.from_event(decision_row)
    assert record.name == "route.choose"
    assert record.outcome == "primary"
    assert record.alternatives == ("primary", "fallback")
    assert isinstance(record.data, dict)
    assert record.data["__truncated__"] is True
    assert len(dumps(record.data)) <= 8 * 1024

    batch = await backend.poll_job_events(
        0, kinds=[EVENT_KIND_DECISION], visibility_delay=timedelta(0)
    )
    assert any(event.event_id == receipt.event_id for event in batch.events)


@pytest.mark.integration
async def test_decision_write_times_out_with_an_error_receipt(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blocked event write reaches its server-side deadline and returns an
    error receipt instead of parking the caller behind the database lock."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema: str = deps.settings.schema_name
    worker_id = new_uuid()
    monkeypatch.setattr(deps.settings, "event_writer_statement_timeout_ms", 50.0)

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = JobId(await create_running_job(conn, schema, worker_id, with_events=False))

    lock_conn = await deps.worker_pool.acquire()
    try:
        await lock_conn.execute("BEGIN")
        await lock_conn.execute(f'LOCK TABLE "{schema}".job_events IN ACCESS EXCLUSIVE MODE')
        receipt = await asyncio.wait_for(
            record_decision(
                sink=backend,
                state=DecisionAttemptState(),
                log=structlog.get_logger("test.decisions"),
                coordinates=DecisionCoordinates(job_id=job_id, attempt=1, claim_epoch=1),
                name="bounded.write",
                outcome="degraded",
            ),
            timeout=2.0,
        )
    finally:
        await lock_conn.execute("ROLLBACK")
        await deps.worker_pool.release(lock_conn)

    assert receipt.persisted is False
    assert receipt.error_class == "QueryCanceledError"
