"""Unit tests for OTel span events and CONSUMER span.

Covers lifecycle events, CONSUMER span creation,
attempt span child, span status, and rate-limit /
reservation acquire-release integration.
"""

import asyncio
import json
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID

import asyncpg
import pytest
import structlog
from opentelemetry import trace
from pydantic import BaseModel, Field

import taskq.obs as obs_mod
from taskq._ids import new_uuid
from taskq.backend._protocol import EnqueueArgs, ErrorInfo, JobRow
from taskq.backend.clock import Clock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import CancelOrigin, JobContext
from taskq.exceptions import (
    PayloadValidationError,
    ReservationUnavailable,
    RetryAfter,
    Snooze,
    WorkerOwnershipMismatch,
)
from taskq.progress._buffer import _ProgressBuffer
from taskq.ratelimit.refs import KeyedRateLimitRef
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.testing.actor import (
    EmptyPayload,
    FakeBackend,
    StubActorConfig,
    as_backend,
    default_actor_config,
)
from taskq.testing.clock import FakeClock
from taskq.testing.jobs import make_job_row
from taskq.testing.otel import setup_tracer
from taskq.worker._consumer import consume_one_job
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import ReloadGate, _drain_old_pool  # pyright: ignore[reportPrivateUsage]  # Why: the close-race pin drives the reload side's own drain helper, the counterpart of the consumer's claim.
from tests._ratelimit_pool_doubles import RecordingCheckoutPool

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()


class _FakeBackend(FakeBackend):
    """Extends FakeBackend to record enqueue calls for test assertions."""

    def __init__(self, **kwargs: object) -> None:
        super().__init__(**kwargs)  # pyright: ignore[reportArgumentType]  Why: FakeBackend.__init__ expects specific Literal-typed keyword args; **kwargs forwarded from test call sites that pass correct values.
        self.enqueue_calls: list[EnqueueArgs] = []

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        self.enqueue_calls.append(args)
        return make_job_row()


class _SlowQueryTimeout(TimeoutError):  # noqa: N818  Why: the concrete class name is the assertion target - it pins that span/log error_class report the subclass name verbatim, not a hardcoded 'TimeoutError'.
    """TimeoutError subclass: pins log/span error_class agreement."""


# ── indefinite-tier Retry - no taskq.indefinite_retry event ────


async def test_indefinite_retry_emits_lifecycle_scheduled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """indefinite-tier Retry emits `lifecycle.scheduled` (taskq.indefinite_retry was dropped - it was a debug annotation,
    not a state transition)."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("transient failure")

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=1,
        retry_kind="indefinite",
        max_attempts=3,
        schedule_to_close=_NOW + timedelta(hours=1),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="indefinite", jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    events = exporter.events_on("test-span", "lifecycle.scheduled")
    assert len(events) == 1
    attrs = events[0].attributes  # type: ignore[reportUnknownMemberType]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert attrs is not None
    assert attrs["from_state"] == "running"
    assert attrs["to_state"] == "scheduled"

    assert len(backend.mark_failed_or_retry_calls) == 1
    call = backend.mark_failed_or_retry_calls[0]
    assert call["retry_delay"] is not None


# ── indefinite-tier deadline: the consumer defers to the SQL arbiter ──


async def test_indefinite_deadline_emits_lifecycle_scheduled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """indefinite-tier job failing near its deadline emits
    `lifecycle.scheduled` and passes a retry DELAY - the classifier is not
    a deadline arbiter (C2).  Whether the deadline actually kills the
    retry is decided by the SQL guard in mark_failed_or_retry and pinned
    at the backend layer (tests/test_clock_domain_isolation.py::
    test_retry_deadline_arbitrated_server_side)."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("transient failure")

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=1,
        retry_kind="indefinite",
        max_attempts=3,
        schedule_to_close=_NOW + timedelta(seconds=1),
    )
    cfg = StubActorConfig(
        retry=RetryPolicy(kind="indefinite", base=timedelta(seconds=30), jitter=0.0),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    failed_events = exporter.events_on("test-span", "lifecycle.failed")
    assert failed_events == []
    events = exporter.events_on("test-span", "lifecycle.scheduled")
    assert len(events) == 1
    attrs = events[0].attributes  # type: ignore[reportUnknownMemberType]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert attrs is not None
    assert attrs["from_state"] == "running"
    assert attrs["to_state"] == "scheduled"

    assert len(backend.mark_failed_or_retry_calls) == 1
    call = backend.mark_failed_or_retry_calls[0]
    assert call["retry_delay"] == timedelta(seconds=30)


# ── transient-tier near-deadline: same single-arbiter contract ──────


async def test_transient_deadline_emits_lifecycle_scheduled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """transient-tier job failing near its deadline also emits
    `lifecycle.scheduled` with a retry delay - same C2 contract as the
    indefinite tier (the deadline outcome belongs to the SQL guard)."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("transient failure")

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=1,
        retry_kind="transient",
        max_attempts=5,
        schedule_to_close=_NOW + timedelta(seconds=1),
    )
    cfg = StubActorConfig(
        retry=RetryPolicy(kind="transient", base=timedelta(seconds=30), jitter=0.0),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    failed_events = exporter.events_on("test-span", "lifecycle.failed")
    assert failed_events == []
    events = exporter.events_on("test-span", "lifecycle.scheduled")
    assert len(events) == 1
    attrs = events[0].attributes  # type: ignore[reportUnknownMemberType]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert attrs is not None


# ── indefinite-tier Retry does not emit taskq.indefinite_retry ────────


async def test_no_taskq_indefinite_retry_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """taskq.indefinite_retry event is dropped - it was a debug
    annotation, not a state transition."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("transient failure")

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=1,
        retry_kind="indefinite",
        max_attempts=3,
        schedule_to_close=_NOW + timedelta(hours=24),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="indefinite", jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    assert len(exporter.events_on("test-span", "taskq.indefinite_retry")) == 0


# ── Rate-limit / reservation acquire-release integration ────────────


class _StubRateLimitRegistry:
    """Minimal RateLimitRegistry stub for consumer unit tests.

    Records acquire_for_actor and release_for_actor calls so tests can
    verify the consumer's wrapping logic without real backends.
    """

    def __init__(
        self,
        *,
        acquire_side_effect: BaseException | None = None,
        release_gate: asyncio.Event | None = None,
    ) -> None:
        self.acquire_calls: list[dict[str, object]] = []
        self.release_calls: list[dict[str, object]] = []
        self.release_entered = asyncio.Event()
        self._acquire_side_effect = acquire_side_effect
        self._acquired: list[object] = [_STUB_HANDLE]
        self._release_event = asyncio.Event()
        # When set, the release parks until the test frees it, so a reload
        # can be driven against a release that is provably still in flight.
        self._release_gate = release_gate

    async def acquire_for_actor(
        self,
        rate_limits: list[str],
        reservations: list[str],
        *,
        job_id: UUID,
        worker_id: UUID,
        payload: dict[str, object] | BaseModel | None = None,
        redis_client: Any | None = None,
        pg_pool: Any | None = None,
        clock: Clock | None = None,
        settings: WorkerSettings | None = None,
    ) -> list[object]:
        self.acquire_calls.append(
            {
                "rate_limits": rate_limits,
                "reservations": reservations,
                "job_id": job_id,
                "worker_id": worker_id,
                "payload": payload,
                "redis_client": redis_client,
                "pg_pool": pg_pool,
            }
        )
        if self._acquire_side_effect is not None:
            raise self._acquire_side_effect
        return list(self._acquired)

    def bucket_release_event(self, bucket_name: str) -> asyncio.Event:
        return asyncio.Event()

    async def release_for_actor(
        self,
        acquired: list[object],
        *,
        pg_pool: object | None = None,
    ) -> None:
        self.release_calls.append(
            {
                "acquired": acquired,
                "pg_pool": pg_pool,
            }
        )
        self.release_entered.set()
        if self._release_gate is not None:
            await self._release_gate.wait()


_STUB_HANDLE = object()


async def test_actor_mid_body_exception_releases_resources() -> None:
    """Actor raises mid-body - resources released in finally;
    the consumer handles the exception and release_for_actor is called."""
    rl_reg = _StubRateLimitRegistry()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()

    async def failing_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("boom")

    await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=failing_actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        rate_limit_registry=rl_reg,
        rate_limits=["tb"],
        reservations=[],
    )

    assert len(rl_reg.acquire_calls) == 1
    assert rl_reg.acquire_calls[0]["rate_limits"] == ["tb"]
    assert len(rl_reg.release_calls) == 1
    assert rl_reg.release_calls[0]["acquired"] == [_STUB_HANDLE]
    assert len(backend.mark_failed_or_retry_calls) == 1


async def test_rate_limit_denial_snoozes_with_awaiting() -> None:
    """Rate-limit denial translates to snooze with awaiting metadata and rate_limit_denied outcome."""
    rl_reg = _StubRateLimitRegistry(
        acquire_side_effect=ReservationUnavailable(
            bucket_name="tb",
            retry_after=timedelta(seconds=5),
            source="rate_limit",
        ),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise AssertionError("actor body should not run on denial")

    await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=never_called_actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        rate_limit_registry=rl_reg,
        rate_limits=["tb"],
        reservations=[],
    )

    assert len(backend.mark_snoozed_calls) == 1
    snooze_call = backend.mark_snoozed_calls[0]
    assert snooze_call["metadata_update"] == {"awaiting": "rate_limit:tb"}
    assert snooze_call["outcome"] == "rate_limit_denied"


async def test_reservation_denial_snoozes_with_awaiting() -> None:
    """Reservation denial translates to snooze with awaiting metadata."""
    rl_reg = _StubRateLimitRegistry(
        acquire_side_effect=ReservationUnavailable(
            bucket_name="gpu_pool",
            retry_after=timedelta(seconds=5),
        ),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise AssertionError("actor body should not run on denial")

    await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=never_called_actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        rate_limit_registry=rl_reg,
        rate_limits=[],
        reservations=["gpu_pool"],
    )

    assert len(backend.mark_snoozed_calls) == 1
    snooze_call = backend.mark_snoozed_calls[0]
    assert snooze_call["metadata_update"] == {"awaiting": "reservation:gpu_pool"}


async def test_sub_enqueue_does_not_call_acquire_for_actor() -> None:
    """Sub-actor enqueue does not call acquire_for_actor on the
    child actor's rate limits/reservations."""
    from unittest.mock import MagicMock

    import asyncpg

    from taskq.actor import actor

    rl_reg = _StubRateLimitRegistry()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()

    @actor(rate_limits=["child_rl"], reservations=["child_res"])
    async def child_actor(payload: EmptyPayload) -> None: ...

    fake_pool: asyncpg.Pool = MagicMock(spec=asyncpg.Pool)  # type: ignore[assignment]  Why: MagicMock stand-in for asyncpg.Pool satisfies SubJobEnqueuer's None-check without a real PG pool; the _FakeBackend.enqueue path does not use the pool.

    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=fake_pool,
        backend=as_backend(backend),
        clock=clk,
    )

    async def actor_with_sub_enqueue(_job: object, ctx: JobContext[BaseModel]) -> object:
        assert isinstance(ctx, JobContext)
        await ctx.jobs.enqueue(child_actor, EmptyPayload())
        return None

    await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor_with_sub_enqueue,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        rate_limit_registry=rl_reg,
        rate_limits=["tb"],
        reservations=[],
        enqueuer=enqueuer,
    )

    assert len(rl_reg.acquire_calls) == 1
    assert rl_reg.acquire_calls[0]["rate_limits"] == ["tb"]
    assert len(rl_reg.release_calls) == 1
    assert len(backend.enqueue_calls) == 1


# ── Acquire-time denial observability (findings-2 Warning fix) ────────


async def test_reservation_denial_acquire_time_passes_outcome_and_span(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acquire-time reservation denial passes outcome='reservation_denied'
    to mark_snoozed and emits lifecycle.scheduled span event."""
    rl_reg = _StubRateLimitRegistry(
        acquire_side_effect=ReservationUnavailable(
            bucket_name="gpu_pool",
            retry_after=timedelta(seconds=5),
        ),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise AssertionError("actor body should not run on denial")

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=never_called_actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            rate_limit_registry=rl_reg,
            rate_limits=[],
            reservations=["gpu_pool"],
        )

    assert len(backend.mark_snoozed_calls) == 1
    snooze_call = backend.mark_snoozed_calls[0]
    assert snooze_call["outcome"] == "reservation_denied"
    assert snooze_call["metadata_update"] == {"awaiting": "reservation:gpu_pool"}

    events = exporter.events_on("test-span", "lifecycle.scheduled")
    assert len(events) == 1
    attrs = events[0].attributes  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert attrs is not None
    assert attrs["to_state"] == "scheduled"
    assert attrs["bucket_name"] == "gpu_pool"


async def test_rate_limit_denial_acquire_time_emits_span_and_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acquire-time rate-limit denial emits lifecycle.scheduled span
    event and snoozes with outcome='rate_limit_denied'."""
    rl_reg = _StubRateLimitRegistry(
        acquire_side_effect=ReservationUnavailable(
            bucket_name="tb",
            retry_after=timedelta(seconds=5),
            source="rate_limit",
        ),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise AssertionError("actor body should not run on denial")

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=never_called_actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            rate_limit_registry=rl_reg,
            rate_limits=["tb"],
            reservations=[],
        )

    assert len(backend.mark_snoozed_calls) == 1
    snooze_call = backend.mark_snoozed_calls[0]
    assert snooze_call["outcome"] == "rate_limit_denied"
    assert snooze_call["metadata_update"] == {"awaiting": "rate_limit:tb"}

    events = exporter.events_on("test-span", "lifecycle.scheduled")
    assert len(events) == 1
    attrs = events[0].attributes  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert attrs is not None
    assert attrs["to_state"] == "scheduled"
    assert attrs["bucket_name"] == "tb"


# ── Resource leak regression (findings-2 Observation fix) ──────────


class _StrictPayload(BaseModel):
    """Payload that rejects empty dicts - triggers validation failure."""

    required_field: str


async def test_payload_validation_failure_skips_rate_limit_acquire() -> None:
    """For a direct caller (``validated_payload=None``), the consumer's own
    ``validate_actor_payload`` call runs before rate-limit acquisition: a
    payload that cannot even validate must not acquire (and non-refundably
    burn) a rate-limit token. The ``PayloadValidationError`` propagates to
    the caller - the same escape contract as every other pre-actor failure
    (acquire-path errors escape too); callers own the terminal write."""
    rl_reg = _StubRateLimitRegistry()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    actor_ran: list[bool] = []

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        actor_ran.append(True)
        raise AssertionError("actor body should not run on validation failure")

    with pytest.raises(PayloadValidationError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=never_called_actor,
            actor_config=cfg,
            payload_type=_StrictPayload,
            clock=clk,
            rate_limit_registry=rl_reg,
            rate_limits=["tb"],
            reservations=[],
        )

    assert actor_ran == []
    assert rl_reg.acquire_calls == []
    assert rl_reg.release_calls == []


# ── Typed key_fn receives validated model, not raw dict ────────────────


class _KeyFnRecordingRegistry:
    """Registry stub that calls ``key_fn`` on ``KeyedRateLimitRef`` entries.

    Records the validated model passed to ``key_fn`` so tests can assert the
    consumer forwards the ``BaseModel`` (not the raw ``dict``) to the registry.
    """

    def __init__(self) -> None:
        self.acquire_calls: list[dict[str, object]] = []
        self.release_calls: list[dict[str, object]] = []
        self.key_fn_received: list[BaseModel] = []
        self._release_event = asyncio.Event()

    def bucket_release_event(self, bucket_name: str) -> asyncio.Event:
        return self._release_event

    async def acquire_for_actor(
        self,
        rate_limits: Any,
        reservations: Any,
        *,
        job_id: UUID,
        worker_id: UUID,
        payload: dict[str, object] | BaseModel | None = None,
        redis_client: Any | None = None,
        pg_pool: Any | None = None,
        clock: Any | None = None,
        settings: Any | None = None,
    ) -> list[object]:
        self.acquire_calls.append(
            {
                "rate_limits": rate_limits,
                "reservations": reservations,
                "job_id": job_id,
                "worker_id": worker_id,
                "payload": payload,
            }
        )
        if payload is not None:
            for ref in rate_limits:
                if isinstance(ref, KeyedRateLimitRef):
                    validated = ref.payload_type.model_validate(payload)
                    self.key_fn_received.append(validated)
                    ref.key_fn(validated)
        return [_STUB_HANDLE]

    async def release_for_actor(
        self,
        acquired: list[object],
        *,
        pg_pool: object | None = None,
    ) -> None:
        self.release_calls.append(
            {
                "acquired": acquired,
                "pg_pool": pg_pool,
            }
        )


class _ApiPayload(BaseModel):
    """Payload with a wire alias - proves the validated model (not the raw
    dict) reaches ``key_fn``."""

    tenant_id: str = Field(alias="tenantId")


async def test_consumer_passes_validated_model_to_key_fn() -> None:
    """The consumer passes the validated ``BaseModel`` (not the raw ``dict``)
    to ``acquire_for_actor`` so ``key_fn`` receives a model with aliases
    already resolved."""
    reg = _KeyFnRecordingRegistry()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(payload={"tenantId": "acme"})

    ref = KeyedRateLimitRef.typed(
        _ApiPayload,
        base_name="api_per_tenant",
        key_fn=lambda p: p.tenant_id,
        capacity=3,
        refill_per_second=1.0,
    )

    async def noop_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        return None

    await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=noop_actor,
        actor_config=cfg,
        payload_type=_ApiPayload,
        clock=clk,
        validated_payload=_ApiPayload.model_validate({"tenantId": "acme"}),
        rate_limit_registry=reg,
        rate_limits=[ref],
        reservations=[],
    )

    assert len(reg.key_fn_received) == 1
    received = reg.key_fn_received[0]
    assert isinstance(received, _ApiPayload)
    assert received.tenant_id == "acme"
    assert len(reg.release_calls) == 1

    # The consumer itself hands the validated BaseModel to acquire_for_actor;
    # the registry's isinstance fast path then
    # applies, and key_fn never sees the raw wire dict.
    assert len(reg.acquire_calls) == 1
    acquire_payload = reg.acquire_calls[0]["payload"]
    assert isinstance(acquire_payload, _ApiPayload)
    assert acquire_payload.tenant_id == "acme"


class _StrictTenantPayload(BaseModel):
    """Payload with a required field and no default - triggers
    ``PayloadValidationError`` when the raw dict lacks the field."""

    tenant_id: str


async def test_consumer_validates_payload_and_fails_non_retryable_for_direct_callers() -> None:
    """When ``validated_payload`` is ``None``, the consumer validates the raw
    dict before acquiring rate limits. A ``PayloadValidationError``
    propagates to the caller (non-retryable per the classifier) - without
    acquiring any rate-limit token, even for a keyed ref whose own
    ``payload_type`` would also reject the payload."""
    rl_reg = _StubRateLimitRegistry()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(payload={"wrong_field": "x"})
    actor_ran: list[bool] = []

    ref = KeyedRateLimitRef.typed(
        _StrictTenantPayload,
        base_name="strict_per_tenant",
        key_fn=lambda p: p.tenant_id,
        capacity=3,
        refill_per_second=1.0,
    )

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        actor_ran.append(True)
        raise AssertionError("actor body should not run on validation failure")

    with pytest.raises(PayloadValidationError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=never_called_actor,
            actor_config=cfg,
            payload_type=_StrictTenantPayload,
            clock=clk,
            rate_limit_registry=rl_reg,
            rate_limits=[ref],
            reservations=[],
        )

    assert actor_ran == []
    assert rl_reg.acquire_calls == []
    assert rl_reg.release_calls == []


async def test_consumer_validates_dict_and_passes_model_to_key_fn() -> None:
    """When validated_payload is None, consume_one_job validates job.payload
    (a raw dict with wire aliases) and passes the validated model to
    acquire_for_actor - key_fn receives the model with aliases applied."""
    from taskq.ratelimit import KeyedRateLimitRef, RateLimitRegistry
    from taskq.ratelimit.token_bucket import TokenBucket

    class ApiPayload(BaseModel):
        tenant_id: str = Field(alias="tenantId")

    key_fn_received: list[object] = []
    ref = KeyedRateLimitRef.typed(
        ApiPayload,
        base_name="test-api",
        key_fn=lambda p: (key_fn_received.append(p), p.tenant_id)[1],
        capacity=1,
        refill_per_second=0,
        backend="memory",
    )

    reg = RateLimitRegistry()
    reg.register(
        TokenBucket(name="test-api:acme", capacity=1, refill_per_second=0, backend="memory")
    )
    clk: Clock = FakeClock(_NOW)
    backend = _FakeBackend()

    job = make_job_row(payload={"tenantId": "acme"})

    async def _run_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        return None

    await consume_one_job(
        as_backend(backend),
        job,
        new_uuid(),
        run_actor=_run_actor,
        actor_config=StubActorConfig(retry=RetryPolicy(), non_retryable_exceptions=()),
        payload_type=ApiPayload,
        clock=clk,
        rate_limit_registry=reg,
        rate_limits=[ref],
        reservations=[],
        validated_payload=None,
    )

    assert len(key_fn_received) == 1
    assert isinstance(key_fn_received[0], ApiPayload)
    assert key_fn_received[0].tenant_id == "acme"


# ── Cross-model keyed refs honor actor-model defaults ──────────────────


class _OrderPayloadWithDefault(BaseModel):
    """Actor payload model: tenant_id is defaulted - a job row stored
    without tenant_id still validates, attributing to the default."""

    order_id: str
    tenant_id: str = "unattributed"


class _RefRequiresTenant(BaseModel):
    """Keyed-ref payload model: tenant_id is REQUIRED - a raw dict without
    it fails validation (the unguarded failure mode the consumer must not
    hit, because the actor model already filled the default)."""

    tenant_id: str


async def test_consumer_cross_model_keyed_ref_honors_actor_model_defaults() -> None:
    """The consumer hands the registry the actor's VALIDATED model, so a
    keyed ref whose payload_type is a different (stricter) model re-validates
    the model_dump - which includes the actor model's applied defaults.
    A job whose raw dict lacks ``tenant_id`` still proceeds under the
    actor model's default instead of failing non-retryably inside the
    ref's re-validation of the raw dict."""
    from taskq.ratelimit import KeyedRateLimitRef, RateLimitRegistry

    ref = KeyedRateLimitRef.typed(
        _RefRequiresTenant,
        base_name="cross_per_tenant",
        key_fn=lambda p: p.tenant_id,
        capacity=1,
        refill_per_second=0,
        backend="memory",
    )
    reg = RateLimitRegistry()
    clk: Clock = FakeClock(_NOW)
    backend = _FakeBackend()

    job = make_job_row(payload={"order_id": "o1"})
    seen_tenants: list[str] = []

    async def _run_actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        payload = ctx.payload
        assert isinstance(payload, _OrderPayloadWithDefault)
        seen_tenants.append(payload.tenant_id)
        return None

    outcome = await consume_one_job(
        as_backend(backend),
        job,
        new_uuid(),
        run_actor=_run_actor,
        actor_config=StubActorConfig(retry=RetryPolicy(), non_retryable_exceptions=()),
        payload_type=_OrderPayloadWithDefault,
        clock=clk,
        rate_limit_registry=reg,
        rate_limits=[ref],
        reservations=[],
        validated_payload=None,
    )

    assert outcome == "succeeded"
    assert seen_tenants == ["unattributed"]
    assert len(backend.mark_succeeded_calls) == 1
    # The keyed bucket materialized under the actor model's defaulted value.
    assert reg.has_rate_limit("cross_per_tenant:unattributed")


async def test_validated_payload_short_circuits_job_payload_validation() -> None:
    """When ``validated_payload`` is provided, the consumer does not
    re-validate ``job.payload`` - a valid model alongside a dict that
    would fail validation succeeds, proving the short-circuit works."""
    rl_reg = _StubRateLimitRegistry()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()

    # job.payload is a dict that would fail validation against _StrictPayload
    # (missing required_field), but validated_payload is a valid model.
    job = make_job_row(payload={"wrong_field": "x"})

    async def noop_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        return None

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=noop_actor,
        actor_config=cfg,
        payload_type=_StrictPayload,
        clock=clk,
        validated_payload=_StrictPayload(required_field="ok"),
        rate_limit_registry=rl_reg,
        rate_limits=["tb"],
        reservations=[],
    )

    assert result == "succeeded"
    assert len(backend.mark_succeeded_calls) == 1


# ── lifecycle events ────────────────────────────────────


async def test_consume_success_emits_lifecycle_running_and_succeeded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Successful job emits lifecycle.running then lifecycle.succeeded."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row()
    cfg = default_actor_config()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    running = exporter.events_on("test-span", "lifecycle.running")
    assert len(running) == 1
    assert running[0].attributes is not None  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert running[0].attributes["from_state"] == "pending"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert running[0].attributes["to_state"] == "running"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes

    succeeded = exporter.events_on("test-span", "lifecycle.succeeded")
    assert len(succeeded) == 1
    assert succeeded[0].attributes is not None  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert succeeded[0].attributes["from_state"] == "running"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert succeeded[0].attributes["to_state"] == "succeeded"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes

    attempt = exporter.span_named("attempt.1")
    assert attempt is not None
    assert len(attempt.events) == 0


async def test_consume_cancelled_emits_lifecycle_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelled job emits lifecycle.cancelled."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row()
    cfg = default_actor_config()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-span"), pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    events = exporter.events_on("test-span", "lifecycle.cancelled")
    assert len(events) == 1
    assert events[0].attributes is not None  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert events[0].attributes["from_state"] == "running"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert events[0].attributes["to_state"] == "cancelled"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes


async def test_lifecycle_failed_carries_error_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """lifecycle.failed events carry error_class attribute."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("boom")

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    events = exporter.events_on("test-span", "lifecycle.failed")
    assert len(events) == 1
    assert events[0].attributes is not None  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert events[0].attributes["error_class"] == "RuntimeError"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert events[0].attributes["from_state"] == "running"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert events[0].attributes["to_state"] == "failed"  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes


async def test_generic_exception_logs_traceback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_handle_generic_exception logs job_exception at WARNING with
    error_class, error_message, and error_traceback on every attempt, and
    exactly one terminal job-failed at ERROR after the write persists."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("boom")

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    warning_calls = [
        c for c in mock_log.warning.call_args_list if c.args and c.args[0] == "job_exception"
    ]
    assert len(warning_calls) == 1, f"expected 1 job_exception log, got {len(warning_calls)}"
    kwargs = warning_calls[0].kwargs
    assert kwargs["error_class"] == "RuntimeError"
    assert kwargs["error_message"] == "boom"
    assert "Traceback" in kwargs["error_traceback"]
    assert "RuntimeError: boom" in kwargs["error_traceback"]
    assert str(job.id) == kwargs["job_id"]
    assert kwargs["actor"] == job.actor
    assert kwargs["attempt"] == job.attempt

    error_calls = [c for c in mock_log.error.call_args_list if c.args and c.args[0] == "job-failed"]
    assert len(error_calls) == 1, f"expected 1 job-failed log, got {len(error_calls)}"
    kwargs = error_calls[0].kwargs
    assert kwargs["cause"] == "RuntimeError"
    assert kwargs["error_class"] == "RuntimeError"
    assert kwargs["error_message"] == "boom"
    assert "RuntimeError: boom" in kwargs["error_traceback"]


async def test_timeout_logs_actual_exception_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A body-raised ``TimeoutError`` is the body's own failure since the
    #791 de-conflation: the ``job_exception`` diagnostic (the generic
    failure path) carries the ACTUAL exception details, not hardcoded
    values. The machinery's own deadline logs ``job_timeout`` with its
    ``start_to_close`` constant instead (pinned at
    test_timeout_retry_path_logs_warning_only)."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise TimeoutError("database query took too long")

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    warning_calls = [
        c for c in mock_log.warning.call_args_list if c.args and c.args[0] == "job_exception"
    ]
    assert len(warning_calls) == 1, f"expected 1 job_timeout log, got {len(warning_calls)}"
    kwargs = warning_calls[0].kwargs
    assert kwargs["error_class"] == "TimeoutError"
    assert kwargs["error_message"] == "database query took too long"
    assert "Traceback" in kwargs["error_traceback"]
    assert "TimeoutError: database query took too long" in kwargs["error_traceback"]
    assert str(job.id) == kwargs["job_id"]
    assert kwargs["actor"] == job.actor

    error_calls = [c for c in mock_log.error.call_args_list if c.args and c.args[0] == "job-failed"]
    assert len(error_calls) == 1, f"expected 1 job-failed log, got {len(error_calls)}"
    kwargs = error_calls[0].kwargs
    assert kwargs["cause"] == "TimeoutError"
    assert kwargs["error_class"] == "TimeoutError"
    assert kwargs["error_message"] == "database query took too long"


async def test_timeout_retry_emits_log_state_change() -> None:
    """_handle_timeout emits log_state_change running→scheduled when the
    retry decision is Retry - mirroring _handle_generic_exception."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise TimeoutError("slow query")

    job = make_job_row(attempt=1, max_attempts=3, retry_kind="transient")
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()

    import structlog

    with structlog.testing.capture_logs() as captured:
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            logger=structlog.get_logger("test"),
        )

    state_changes = [
        e for e in captured if e.get("kind") == "state_change" and e.get("to_state") == "scheduled"
    ]
    assert len(state_changes) == 1, f"expected 1 state_change log, got {len(state_changes)}"
    entry = state_changes[0]
    assert entry["from_state"] == "running"
    assert entry["cause"] == "TimeoutError"
    assert entry["job_id"] == str(job.id)
    assert entry["actor"] == job.actor


async def test_timeout_terminal_emits_log_state_change() -> None:
    """_handle_timeout emits log_state_change running→failed when retries are
    exhausted - mirroring _handle_generic_exception."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise TimeoutError("slow query")

    job = make_job_row(attempt=3, max_attempts=3, retry_kind="transient")
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()

    import structlog

    with structlog.testing.capture_logs() as captured:
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            logger=structlog.get_logger("test"),
        )

    state_changes = [
        e for e in captured if e.get("kind") == "state_change" and e.get("to_state") == "failed"
    ]
    assert len(state_changes) == 1, f"expected 1 state_change log, got {len(state_changes)}"
    entry = state_changes[0]
    assert entry["from_state"] == "running"
    assert entry["cause"] == "TimeoutError"
    assert entry["retryable"] is False
    assert entry["job_id"] == str(job.id)
    assert entry["actor"] == job.actor


async def test_snooze_terminal_failure_logs_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_handle_snooze terminal 'failed' outcome logs job-failed at ERROR level."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise Snooze(timedelta(seconds=1))

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="indefinite",
        schedule_to_close=_NOW + timedelta(seconds=1),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="indefinite", jitter=0.0))
    backend = _FakeBackend(mark_snoozed_return="failed")
    clk: Clock = FakeClock(_NOW + timedelta(seconds=2))

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    error_calls = [c for c in mock_log.error.call_args_list if c.args and c.args[0] == "job-failed"]
    assert len(error_calls) == 1, f"expected 1 job-failed log, got {len(error_calls)}"
    kwargs = error_calls[0].kwargs
    assert kwargs["cause"] == "DeadlineExceeded"
    assert kwargs["error_class"] == "DeadlineExceeded"
    assert str(job.id) == kwargs["job_id"]
    assert kwargs["actor"] == job.actor
    # None-valued optionals are omitted from the event, not logged as null.
    assert "error_message" not in kwargs


async def test_retry_after_terminal_failure_logs_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_handle_retry_after terminal 'failed' outcome logs job-failed at ERROR level."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RetryAfter(timedelta(seconds=1))

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="indefinite",
        schedule_to_close=_NOW + timedelta(seconds=1),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="indefinite", jitter=0.0))
    backend = _FakeBackend(mark_retry_after_return="failed:DeadlineExceeded")
    clk: Clock = FakeClock(_NOW + timedelta(seconds=2))

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    error_calls = [c for c in mock_log.error.call_args_list if c.args and c.args[0] == "job-failed"]
    assert len(error_calls) == 1, f"expected 1 job-failed log, got {len(error_calls)}"
    kwargs = error_calls[0].kwargs
    assert kwargs["cause"] == "DeadlineExceeded"
    assert kwargs["error_class"] == "DeadlineExceeded"
    assert str(job.id) == kwargs["job_id"]
    assert kwargs["actor"] == job.actor


async def test_reservation_denied_terminal_failure_logs_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_handle_reservation_class_denied terminal 'failed' outcome logs job-failed at ERROR level."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise ReservationUnavailable(bucket_name="test-bucket", retry_after=timedelta(seconds=1))

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="indefinite",
        schedule_to_close=_NOW + timedelta(seconds=1),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="indefinite", jitter=0.0))
    backend = _FakeBackend(mark_snoozed_return="failed")
    clk: Clock = FakeClock(_NOW + timedelta(seconds=2))

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    error_calls = [c for c in mock_log.error.call_args_list if c.args and c.args[0] == "job-failed"]
    assert len(error_calls) == 1, f"expected 1 job-failed log, got {len(error_calls)}"
    kwargs = error_calls[0].kwargs
    assert kwargs["cause"] == "DeadlineExceeded"
    assert kwargs["bucket_name"] == "test-bucket"
    assert str(job.id) == kwargs["job_id"]
    assert kwargs["actor"] == job.actor


# ── attempt span is child of consumer span ────────────────────


async def test_attempt_span_created_as_internal_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """consume_one_job creates an INTERNAL attempt.{N} child span."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(attempt=2)
    cfg = default_actor_config()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-consumer"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    attempt = exporter.span_named("attempt.2")
    assert attempt is not None
    assert attempt.kind == trace.SpanKind.INTERNAL

    consumer = exporter.span_named("test-consumer")
    assert consumer is not None
    if attempt.parent is not None and consumer.context is not None:
        assert attempt.parent.span_id == consumer.context.span_id


# ── Lifecycle events are on the consumer span, not the attempt span ────


async def test_lifecycle_events_on_consumer_span_not_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """lifecycle events are emitted on the consumer span (the
    current span at entry), not on the attempt.{N} child span."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(attempt=1)
    cfg = default_actor_config()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-consumer"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    consumer = exporter.span_named("test-consumer")
    assert consumer is not None
    assert len(exporter.events_on("test-consumer", "lifecycle.running")) == 1
    assert len(exporter.events_on("test-consumer", "lifecycle.succeeded")) == 1

    attempt = exporter.span_named("attempt.1")
    assert attempt is not None
    assert len(attempt.events) == 0


# ── JobContext.span wired to consumer span ──────────────────────────────


async def test_job_context_span_is_consumer_span(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """JobContext.span is set to the current (consumer) span when
    the span is a real recording span; None when NonRecordingSpan."""
    captured_ctx: JobContext[BaseModel] | None = None

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        nonlocal captured_ctx
        assert isinstance(ctx, JobContext)
        captured_ctx = ctx
        return None

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row()
    cfg = default_actor_config()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    with tracer.start_as_current_span("test-consumer"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    assert captured_ctx is not None
    assert captured_ctx.span is not None
    assert not isinstance(captured_ctx.span, trace.NonRecordingSpan)

    consumer = exporter.span_named("test-consumer")
    assert consumer is not None
    assert captured_ctx.span.get_span_context().span_id == consumer.context.span_id


async def test_job_context_span_none_when_otel_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When otel_enabled=False, JobContext.span is None (the
    NonRecordingSpan is not exposed to the actor)."""
    captured_ctx: JobContext[BaseModel] | None = None

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        nonlocal captured_ctx
        assert isinstance(ctx, JobContext)
        captured_ctx = ctx
        return None

    setup_tracer(monkeypatch)
    obs_mod.set_otel_enabled(False)

    job = make_job_row()
    cfg = default_actor_config()
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )

    assert captured_ctx is not None
    assert captured_ctx.span is None


# ── AttemptOutcome return contract ───────────────────────────────────────


async def test_consume_success_returns_succeeded() -> None:
    """consume_one_job returns 'succeeded' on successful actor completion."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )
    assert result == "succeeded"


async def test_consume_snooze_returns_scheduled() -> None:
    """consume_one_job returns 'scheduled' on Snooze."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise Snooze(timedelta(seconds=30))

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )
    assert result == "scheduled"


async def test_consume_retry_after_returns_scheduled() -> None:
    """consume_one_job returns 'scheduled' on RetryAfter."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RetryAfter(timedelta(seconds=10))

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )
    assert result == "scheduled"


async def test_consume_reservation_unavailable_returns_scheduled() -> None:
    """consume_one_job returns 'scheduled' on ReservationUnavailable."""
    rl_reg = _StubRateLimitRegistry(
        acquire_side_effect=ReservationUnavailable(
            bucket_name="tb",
            retry_after=timedelta(seconds=5),
        ),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise AssertionError("actor body should not run on denial")

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=never_called_actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        rate_limit_registry=rl_reg,
        rate_limits=["tb"],
        reservations=[],
    )
    assert result == "scheduled"


async def test_consume_failed_returns_failed() -> None:
    """consume_one_job returns 'failed' when retries exhausted."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("boom")

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=1, jitter=0.0))
    job = make_job_row(attempt=1, max_attempts=1)
    obs_mod.set_otel_enabled(False)

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )
    assert result == "failed"


async def test_consume_timeout_returns_failed() -> None:
    """consume_one_job returns 'failed' on terminal TimeoutError (retries exhausted)."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise TimeoutError()

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=1, jitter=0.0))
    job = make_job_row(attempt=1, max_attempts=1)
    obs_mod.set_otel_enabled(False)

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )
    assert result == "failed"


async def test_consume_cancelled_raises_and_does_not_return() -> None:
    """consume_one_job re-raises CancelledError instead of returning."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )


# ── pre-terminal flush before mark_succeeded ──────────────────────


async def test_pre_terminal_flush_before_mark_succeeded() -> None:
    """Buffer is flushed before mark_succeeded; the flush pool
    acquire is called and the buffer is clean after the job completes."""
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock, MagicMock

    from taskq.worker.deps import WorkerDeps

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    buffers: dict[UUID, _ProgressBuffer] = {}
    checkout_budgets: list[float | None] = []

    pool = AsyncMock()
    conn = AsyncMock()
    conn.fetchrow.return_value = {"progress_seq": 1}

    @asynccontextmanager
    async def _acquire(
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature; the flush's checkout budget must reach the double.
    ) -> AsyncGenerator[AsyncMock, None]:
        checkout_budgets.append(timeout)
        yield conn

    pool.acquire = _acquire

    settings = WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})

    deps = MagicMock(spec=WorkerDeps)
    deps.progress_buffers = buffers
    deps.worker_pool = pool
    deps.settings = settings
    deps.redis_client = None
    deps.disowned_jobs = set()

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        assert isinstance(ctx, JobContext)
        await ctx.progress(step=5)
        return {"ok": True}

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        deps=deps,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )
    assert result == "succeeded"
    assert conn.fetchrow.call_count >= 1
    assert checkout_budgets == [settings.dispatcher_command_timeout], (
        "the pre-terminal flush's checkout must carry the worker's dispatcher budget"
    )


class _ProgressRecordingBackend(_FakeBackend):
    """Backend double that records the progress fields a terminal write carries."""

    def __init__(self) -> None:
        super().__init__()
        self.progress_writes: list[tuple[int, dict[str, object] | None]] = []

    async def mark_succeeded(
        self,
        job_id: UUID,
        worker_id: UUID,
        result: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        self.progress_writes.append((progress_seq, progress_state))
        return await super().mark_succeeded(
            job_id,
            worker_id,
            result,
            progress_seq,
            progress_state,
            fallback_result_ttl,
            result_bytes=result_bytes,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )


class _UndeliverableTerminalWriteBackend(_FakeBackend):
    """Backend whose retry write fails at the database, so the row is disowned.

    That is the state the consumer's crash-flush ``finally`` exists for: the
    attempt is over, its progress never reached the terminal write, and the
    detached crash flush is the only surface left to carry it.
    """

    async def mark_failed_or_retry(
        self,
        job_id: UUID,
        worker_id: UUID,
        error_info: ErrorInfo,
        retry_delay: timedelta | None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow:
        raise asyncpg.PostgresConnectionError("connection lost during the terminal write")


async def test_saturated_pool_bounds_the_pre_terminal_flush_and_the_write_keeps_progress() -> None:
    """A saturated pool loses the flush at the worker's budget, never the delta.

    The pre-terminal flush fails at ``dispatcher_command_timeout`` (the
    checkout, not a statement), records the pool stage with the timeout's own
    class name, and the terminal write still carries the absolute
    ``progress_seq`` / ``progress_state`` the buffer holds, so the row never
    regresses and no progress event is lost.
    """
    from unittest.mock import MagicMock

    from taskq.worker.deps import WorkerDeps

    backend = _ProgressRecordingBackend()
    clk: Clock = FakeClock(_NOW)
    job = make_job_row()
    buffers: dict[UUID, _ProgressBuffer] = {}
    pool = RecordingCheckoutPool(times_out=True)
    settings = WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})

    deps = MagicMock(spec=WorkerDeps)
    deps.progress_buffers = buffers
    deps.worker_pool = pool
    deps.settings = settings
    deps.redis_client = None
    deps.disowned_jobs = set()
    captured: list[_ProgressBuffer] = []

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=5)
        captured.append(buffers[job.id])
        return {"ok": True}

    with structlog.testing.capture_logs() as logs:
        result = await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=clk,
        )

    assert result == "succeeded"
    assert pool.acquire_timeouts == [settings.dispatcher_command_timeout]
    [pool_error] = [e for e in logs if e.get("kind") == "progress_flush_pool_error"]
    assert pool_error["job_id"] == str(job.id)
    assert pool_error["error_class"] == "TimeoutError"
    assert pool_error["stage"] == "pool"
    assert pool_error["error"] == "TimeoutError"

    # The flush lost nothing: the buffer still holds its unflushed delta, and
    # the terminal write sets the head absolutely, one seq past it.
    [buffer] = captured
    assert buffer.pending_seq_delta >= 1, "the failed flush must not retire the delta"
    assert buffer.flush_in_flight is False
    assert backend.progress_writes == [
        (buffer.base_seq + buffer.pending_seq_delta + 1, {"step": 5})
    ]


async def test_saturated_pool_bounds_the_crash_flush_after_a_failed_terminal_write() -> None:
    """The detached crash flush is bounded and never retires a failed delta.

    When the terminal write itself fails, the crash-flush ``finally`` runs
    inside ``shield_with_retrieval``: a checkout that never lapsed would keep
    that detached task (and its pool connection) for the life of the process.
    It must lapse at the worker's budget, report the pool stage, and leave the
    buffer's delta unretired rather than falsely adopting a flushed sequence.
    """
    from unittest.mock import MagicMock

    from taskq.worker.deps import WorkerDeps

    backend = _UndeliverableTerminalWriteBackend()
    job = make_job_row()
    buffers: dict[UUID, _ProgressBuffer] = {}
    pool = RecordingCheckoutPool(times_out=True)
    settings = WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})
    disowned: set[UUID] = set()

    deps = MagicMock(spec=WorkerDeps)
    deps.progress_buffers = buffers
    deps.worker_pool = pool
    deps.settings = settings
    deps.redis_client = None
    deps.disowned_jobs = disowned
    captured: list[_ProgressBuffer] = []

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1, detail="halfway")
        captured.append(buffers[job.id])
        raise RuntimeError("actor blew up")

    with structlog.testing.capture_logs() as logs:
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
        )

    assert job.id in disowned, "a failed terminal write disowns the row for lease-expiry reclaim"
    assert pool.acquire_timeouts == [settings.dispatcher_command_timeout] * 2, (
        f"both the pre-terminal and the crash flush must be bounded: {pool.acquire_timeouts}"
    )
    pool_errors = [e for e in logs if e.get("kind") == "progress_flush_pool_error"]
    assert [e["job_id"] for e in pool_errors] == [str(job.id), str(job.id)]
    assert {e["error_class"] for e in pool_errors} == {"TimeoutError"}
    assert {e["stage"] for e in pool_errors} == {"pool"}
    assert {e["error"] for e in pool_errors} == {"TimeoutError"}
    [buffer] = captured
    assert buffer.dirty is True, "the failed crash flush keeps the delta for the next tick"


# ── cancel path passes progress_state=None to mark_cancelled ─────


async def test_cancel_path_passes_progress_state_none() -> None:
    """On cancel, mark_cancelled receives progress_state=None so
    COALESCE preserves last periodic-flush snapshot in PG."""
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    assert len(backend.mark_cancelled_calls) == 1
    call = backend.mark_cancelled_calls[0]
    assert call["job_id"] == job.id
    assert call["worker_id"] == _WORKER_ID
    assert call["progress_state"] is None


# ── Regression: cancel path with clean buffer preserves base_seq ──────────


async def test_cancel_clean_buffer_consumes_one_past_base_seq() -> None:
    """Regression for findings-3 Critical: when the progress buffer is clean
    (post-flush, base_seq > 0, pending_seq_delta=0), the cancel path must
    pass a consumed seq one past the buffer's head to mark_cancelled, not 0
    and not the head itself (a seq-cursor consumer would dedupe the cancel
    event into the event before it)."""
    from unittest.mock import MagicMock

    from taskq.progress._buffer import _ProgressBuffer
    from taskq.worker.deps import WorkerDeps

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(progress_seq=5)
    buffers: dict[UUID, _ProgressBuffer] = {}

    settings = WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})

    deps = MagicMock(spec=WorkerDeps)
    deps.progress_buffers = buffers
    deps.worker_pool = None
    deps.settings = settings
    deps.redis_client = None
    deps.disowned_jobs = set()

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
        )

    assert len(backend.mark_cancelled_calls) == 1
    call = backend.mark_cancelled_calls[0]
    assert call["job_id"] == job.id
    assert call["worker_id"] == _WORKER_ID
    assert call["progress_state"] is None
    # The critical assertion: progress_seq reads the buffer's head (base 5)
    # plus the running transition's consumed seq (6) and consumes one past
    # that head for the cancel event itself (7): the cancel event strictly
    # follows the running event on the stream, never repeating its seq.
    assert call["progress_seq"] == 7


# ── Regression: dispatch path passes deps so progress_buffers is live ────


async def test_deps_parameter_enables_buffer_registration() -> None:
    """Deps wire the progress buffer and its wake signal onto the worker loop."""
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock, MagicMock

    from taskq.progress._buffer import _ProgressBuffer
    from taskq.worker.deps import WorkerDeps

    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    buffers: dict[UUID, _ProgressBuffer] = {}

    pool = AsyncMock()
    conn = AsyncMock()
    conn.fetchrow.return_value = {"progress_seq": 1}

    @asynccontextmanager
    async def _acquire(
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature; the flush's checkout budget must reach the double.
    ) -> AsyncGenerator[AsyncMock, None]:
        del timeout  # The wiring pin asserts the wake signal, not the checkout budget.
        yield conn

    pool.acquire = _acquire

    settings = WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})

    deps = MagicMock(spec=WorkerDeps)
    deps.progress_buffers = buffers
    deps.worker_pool = pool
    deps.settings = settings
    deps.redis_client = None
    deps.disowned_jobs = set()
    dirty_event = asyncio.Event()
    deps.progress_dirty_event = dirty_event

    progress_called = False

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        nonlocal progress_called
        assert isinstance(ctx, JobContext)
        assert ctx._progress_event_loop is asyncio.get_running_loop()  # pyright: ignore[reportPrivateUsage]  # Why: this wiring pin proves a sync actor can signal the worker's loop rather than its temporary executor loop.
        await ctx.progress(step=1)
        progress_called = True
        return {"ok": True}

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        deps=deps,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )
    assert result == "succeeded"
    assert progress_called
    assert dirty_event.is_set()


# ── Live deps resolution across credential hot-reload ────────────────────
#
# A credential reload swaps ``deps.worker_pool`` and ``deps.redis_client`` in
# place and then drains and closes what it replaced. A job body that outlives
# the reload must therefore resolve both at each use, never capture them
# before the body starts, and its short PG acquire/release round trips must
# hold the pool under ``deps.reload_gate`` so the drain cannot close it
# mid-statement.


def _worker_settings() -> WorkerSettings:
    # Single-channel publishes keep the recording client's surface to
    # ``publish`` alone; the pipelined multi-channel fan-out is pinned in
    # tests/test_progress_publish.py.
    return WorkerSettings.load_from_dict(
        {"TASKQ_SCHEMA_NAME": "taskq_test", "TASKQ_PROGRESS_PUBLISH_GLOBAL": "false"}
    )


def _reloadable_deps(
    *,
    worker_pool: object,
    redis_client: object,
    settings: WorkerSettings,
    reload_gate: ReloadGate | None = None,
) -> SimpleNamespace:
    """A ``WorkerDeps`` shell whose pool and Redis client a test can swap.

    The consumer reads these fields through ``_live_worker_pool`` /
    ``_live_redis_client``, so a namespace models the reloadable surface
    without a second bootstrap; ``_swap`` below plays the reload.
    """
    return SimpleNamespace(
        worker_pool=worker_pool,
        redis_client=redis_client,
        settings=settings,
        progress_buffers={},
        disowned_jobs=set(),
        reload_gate=reload_gate,
    )


def _swap(deps: SimpleNamespace, **fields: object) -> None:
    """Model a credential reload swapping the deps' live resources in place."""
    for name, value in fields.items():
        setattr(deps, name, value)


class _RecordingRedis:
    """Redis client double recording every publish it is asked to make."""

    def __init__(self) -> None:
        self.publishes: list[tuple[str, str]] = []

    async def publish(self, channel: str, payload: str) -> int:
        self.publishes.append((channel, payload))
        return 1

    def state_changes(self) -> list[str]:
        """The status of each state-change event this client was sent."""
        statuses: list[str] = []
        for _channel, payload in self.publishes:
            event = json.loads(payload)
            if event["kind"] == "state_change":
                statuses.append(event["status"])
        return statuses

    def progress_steps(self) -> list[int | None]:
        """The step of each progress event this client was sent."""
        steps: list[int | None] = []
        for _channel, payload in self.publishes:
            event = json.loads(payload)
            if event["kind"] == "progress":
                steps.append(event["step"])
        return steps


class _RecordingFlushPool(RecordingCheckoutPool):
    """Worker-pool double recording every progress-flush checkout it serves.

    The checkout contract (healthy, or ``times_out`` for a saturated pool) is
    :class:`RecordingCheckoutPool`'s; this only supplies the healthy
    connection's row, so the pre-terminal and crash flushes complete and
    retire their delta.
    """

    def __init__(self, *, times_out: bool = False) -> None:
        conn = AsyncMock()
        conn.fetchrow.return_value = {"progress_seq": 1}
        super().__init__(conn, times_out=times_out)


class _RecordingClosePool:
    """Pool double whose close() the reload drain is expected to reach."""

    def __init__(self) -> None:
        self.close_started = asyncio.Event()

    async def close(self) -> None:
        self.close_started.set()

    def terminate(self) -> None:
        raise AssertionError("the drain terminated a pool whose claims settled")


class _RecordingReloadGate(ReloadGate):
    """A real reload gate that reports what it held and where a drain waits.

    ``await_quiet_entered`` fires as a drain enters the gate and
    ``await_quiet_done`` once its answer is computed, so a test can prove the
    drain was *parked inside* the gate (the claim is held) rather than merely
    having reached it.
    """

    def __init__(self) -> None:
        super().__init__()
        self.claimed: list[object] = []
        self.await_quiet_entered = asyncio.Event()
        self.await_quiet_done = asyncio.Event()

    @asynccontextmanager
    async def claim(self, pool: object) -> AsyncGenerator[object, None]:
        self.claimed.append(pool)
        async with super().claim(pool) as held_pool:
            yield held_pool

    async def await_quiet(self, pool: object, *, drain_timeout: float) -> bool:
        self.await_quiet_entered.set()
        quiet = await super().await_quiet(pool, drain_timeout=drain_timeout)
        self.await_quiet_done.set()
        return quiet


class _RotatingDenialRegistry:
    """Registry double that denies one admission and rotates deps in the gap.

    The release event the retry waits on is already set, so the retry wakes
    without the backoff cadence elapsing, and every attempt's
    ``(pg_pool, redis_client)`` is recorded so a test can see what the woken
    attempt used.
    """

    def __init__(self, rotate: Callable[[], None]) -> None:
        self._rotate = rotate
        self.attempts: list[tuple[object, object]] = []
        self._release_event = asyncio.Event()
        self._release_event.set()

    async def acquire_for_actor(self, **kwargs: object) -> list[object]:
        self.attempts.append((kwargs["pg_pool"], kwargs["redis_client"]))
        if len(self.attempts) == 1:
            self._rotate()
            raise ReservationUnavailable(
                bucket_name="queue-cap",
                retry_after=timedelta(seconds=5),
                source="reservation",
            )
        return [_STUB_HANDLE]

    def bucket_release_event(self, bucket_name: str) -> asyncio.Event:
        return self._release_event


class _TransactionConn:
    """Minimal asyncpg.Connection stand-in with the tx path's two faces."""

    class _Transaction:
        async def __aenter__(self) -> "_TransactionConn._Transaction":
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

    def transaction(self) -> "_TransactionConn._Transaction":
        return self._Transaction()

    async def execute(self, query: str, *args: object) -> str:
        return ""


async def test_release_after_a_pool_rotation_uses_the_live_pool() -> None:
    """A job that outlives a credential reload acquires and releases through
    the pool deps carries at each round trip, not the pool it started on, and
    holds each under the reload gate so the drain cannot close it mid-call."""
    rl_reg = _StubRateLimitRegistry()
    backend = _FakeBackend()
    job = make_job_row()
    old_pool, new_pool = object(), object()
    gate = _RecordingReloadGate()
    deps = _reloadable_deps(
        worker_pool=old_pool, redis_client=None, settings=_worker_settings(), reload_gate=gate
    )
    actor_entered, release_actor = asyncio.Event(), asyncio.Event()

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        actor_entered.set()
        await release_actor.wait()
        return {"ok": True}

    task = asyncio.create_task(
        consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            rate_limit_registry=rl_reg,
            rate_limits=["tb"],
            worker_pool=old_pool,
        )
    )
    await actor_entered.wait()
    _swap(deps, worker_pool=new_pool)
    release_actor.set()

    assert await task == "succeeded"
    assert [call["pg_pool"] for call in rl_reg.acquire_calls] == [old_pool]
    assert [call["pg_pool"] for call in rl_reg.release_calls] == [new_pool]
    assert gate.claimed == [old_pool, new_pool], (
        "both the acquire and the release must hold the pool they use"
    )


async def test_release_without_deps_uses_the_pool_the_caller_passed() -> None:
    """A direct caller carrying no deps releases through the pool it passed,
    the documented fallback the live resolution falls back to."""
    rl_reg = _StubRateLimitRegistry()
    pool = object()

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    assert (
        await consume_one_job(
            as_backend(_FakeBackend()),
            make_job_row(),
            _WORKER_ID,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            rate_limit_registry=rl_reg,
            rate_limits=["tb"],
            worker_pool=pool,
        )
        == "succeeded"
    )
    assert [call["pg_pool"] for call in rl_reg.release_calls] == [pool]


async def test_old_pool_close_waits_for_an_in_flight_release_claim() -> None:
    """The reload drain cannot close the pool under a release still running.

    The consumer's outer ``finally`` claims the live pool for its release
    round trip; ``_drain_old_pool`` waits for that claim before calling
    ``close()``, so a rotation mid-release lands after the statement instead
    of closing the pool underneath it.
    """
    allow_release = asyncio.Event()
    rl_reg = _StubRateLimitRegistry(release_gate=allow_release)
    old_pool = _RecordingClosePool()
    gate = _RecordingReloadGate()
    deps = _reloadable_deps(
        worker_pool=old_pool,
        redis_client=None,
        settings=_worker_settings(),
        reload_gate=gate,
    )
    actor_entered, release_actor = asyncio.Event(), asyncio.Event()

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        actor_entered.set()
        await release_actor.wait()
        return {"ok": True}

    task = asyncio.create_task(
        consume_one_job(
            as_backend(_FakeBackend()),
            make_job_row(),
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            rate_limit_registry=rl_reg,
            rate_limits=["tb"],
        )
    )
    await actor_entered.wait()
    release_actor.set()
    await rl_reg.release_entered.wait()

    # The gate's graceful bound, far larger than this test needs: the claim,
    # never the timeout, must be what keeps the drain waiting.
    _drain_old_pool(old_pool, "worker", 30.0, gate=gate)
    await gate.await_quiet_entered.wait()
    try:
        assert not gate.await_quiet_done.is_set(), (
            "the drain's gate wait answered while a release still held the pool"
        )
        assert not old_pool.close_started.is_set(), (
            "the reload closed the pool while an in-flight release still held it"
        )
    finally:
        # Released on every path so a failing assertion above cannot leave the
        # consumer parked inside its release past the end of the test.
        allow_release.set()

    assert await task == "succeeded"
    await old_pool.close_started.wait()


async def test_autonomous_success_flushes_and_publishes_on_the_rotated_clients() -> None:
    """The autonomous success path flushes and publishes through the pool and
    Redis client deps carries after a mid-body reload - the same live
    resolution ``JobContext.progress()`` makes for its own publishes. The
    dispatch-time arguments deliberately name the retired objects too: live
    deps remain authoritative rather than merely filling in absent arguments."""
    backend = _FakeBackend()
    job = make_job_row()
    settings = _worker_settings()
    old_pool, new_pool = _RecordingFlushPool(), _RecordingFlushPool()
    old_redis, new_redis = _RecordingRedis(), _RecordingRedis()
    deps = _reloadable_deps(worker_pool=old_pool, redis_client=old_redis, settings=settings)

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1)
        _swap(deps, worker_pool=new_pool, redis_client=new_redis)
        await ctx.progress(step=2)
        return {"ok": True}

    assert (
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            worker_pool=old_pool,
            redis_client=old_redis,
        )
        == "succeeded"
    )

    assert old_pool.acquire_timeouts == [], (
        "the pre-terminal flush used the pool the reload replaced"
    )
    assert new_pool.acquire_timeouts == [settings.dispatcher_command_timeout]
    assert old_redis.state_changes() == ["running"]
    assert new_redis.state_changes() == ["succeeded"]
    assert old_redis.progress_steps() == [1]
    assert new_redis.progress_steps() == [2], (
        "the consumer must wire the live deps getter into the actor's JobContext"
    )


@pytest.mark.parametrize("transactional", [False, True], ids=["autonomous", "transactional"])
async def test_failure_path_flushes_and_publishes_on_the_rotated_clients(
    transactional: bool,
) -> None:
    """The exception dispatch path resolves the live pool for its
    pre-terminal flush and the live Redis client for its terminal publish."""
    job = make_job_row(attempt=3, max_attempts=3)
    settings = _worker_settings()
    old_pool, new_pool = _RecordingFlushPool(), _RecordingFlushPool()
    old_redis, new_redis = _RecordingRedis(), _RecordingRedis()
    deps = _reloadable_deps(worker_pool=old_pool, redis_client=old_redis, settings=settings)

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1)
        _swap(deps, worker_pool=new_pool, redis_client=new_redis)
        raise RuntimeError("actor blew up")

    assert (
        await consume_one_job(
            as_backend(_FakeBackend()),
            job,
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            transaction_conn=_TransactionConn() if transactional else None,  # pyright: ignore[reportArgumentType]  # Why: the double models the asyncpg connection faces the transactional path uses.
        )
        == "failed"
    )

    assert old_pool.acquire_timeouts == []
    assert new_pool.acquire_timeouts == [settings.dispatcher_command_timeout]
    assert old_redis.state_changes() == ["running"]
    assert new_redis.state_changes() == ["failed"]


async def test_cancel_publishes_through_the_rotated_redis_client() -> None:
    """A cancellation that arrives after a reload publishes its terminal
    state change through the live Redis client and crash-flushes through the
    live pool."""
    settings = _worker_settings()
    old_pool, new_pool = _RecordingFlushPool(), _RecordingFlushPool()
    old_redis, new_redis = _RecordingRedis(), _RecordingRedis()
    deps = _reloadable_deps(worker_pool=old_pool, redis_client=old_redis, settings=settings)

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1)
        _swap(deps, worker_pool=new_pool, redis_client=new_redis)
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(_FakeBackend()),
            make_job_row(),
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
        )

    assert old_pool.acquire_timeouts == []
    assert new_pool.acquire_timeouts == [settings.dispatcher_command_timeout]
    assert old_redis.state_changes() == ["running"]
    assert new_redis.state_changes() == ["cancelled"]


async def test_interrupt_publishes_through_the_rotated_redis_client() -> None:
    """A shutdown interruption resolves the replacement Redis client for its
    non-terminal state change and the replacement pool for its crash flush."""
    settings = _worker_settings()
    old_pool, new_pool = _RecordingFlushPool(), _RecordingFlushPool()
    old_redis, new_redis = _RecordingRedis(), _RecordingRedis()
    deps = _reloadable_deps(worker_pool=old_pool, redis_client=old_redis, settings=settings)
    active_jobs = ActiveJobRegistry()
    backend = _FakeBackend()

    async def actor(running: JobRow, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1)
        entry = active_jobs.get(running.id)
        assert entry is not None
        entry.cancel_origin = CancelOrigin.SHUTDOWN
        _swap(deps, worker_pool=new_pool, redis_client=new_redis)
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            make_job_row(),
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            active_jobs=active_jobs,
        )

    assert len(backend.mark_interrupted_calls) == 1
    assert backend.mark_cancelled_calls == []
    assert old_pool.acquire_timeouts == []
    assert new_pool.acquire_timeouts == [settings.dispatcher_command_timeout]
    assert old_redis.state_changes() == ["running"]
    assert new_redis.state_changes() == ["pending"]


async def test_crash_flush_after_a_pool_rotation_uses_the_live_pool() -> None:
    """When the pre-terminal flush and the terminal write both fail, the
    crash flush still resolves the pool deps carries now, never the pool the
    attempt started on."""
    settings = _worker_settings()
    old_pool = _RecordingFlushPool()
    new_pool = _RecordingFlushPool(times_out=True)
    deps = _reloadable_deps(worker_pool=old_pool, redis_client=None, settings=settings)

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1, detail="halfway")
        _swap(deps, worker_pool=new_pool)
        raise RuntimeError("actor blew up")

    with structlog.testing.capture_logs():
        await consume_one_job(
            as_backend(_UndeliverableTerminalWriteBackend()),
            make_job_row(),
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
        )

    assert old_pool.acquire_timeouts == [], (
        "a post-rotation flush used the pool the reload replaced"
    )
    assert new_pool.acquire_timeouts == [settings.dispatcher_command_timeout] * 2, (
        "both the pre-terminal and the crash flush must resolve the live pool"
    )


async def test_transactional_success_flushes_and_publishes_on_the_rotated_clients() -> None:
    """The transactional success path flushes and publishes through the live
    pool and Redis client while the transaction stays attempt-scoped."""
    settings = _worker_settings()
    old_pool, new_pool = _RecordingFlushPool(), _RecordingFlushPool()
    old_redis, new_redis = _RecordingRedis(), _RecordingRedis()
    deps = _reloadable_deps(worker_pool=old_pool, redis_client=old_redis, settings=settings)

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        await ctx.progress(step=1)
        _swap(deps, worker_pool=new_pool, redis_client=new_redis)
        return {"ok": True}

    assert (
        await consume_one_job(
            as_backend(_FakeBackend()),
            make_job_row(),
            _WORKER_ID,
            deps=deps,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            transaction_conn=_TransactionConn(),  # pyright: ignore[reportArgumentType]  # Why: the double models the two asyncpg.Connection faces the tx path uses (transaction(), execute()).
        )
        == "succeeded"
    )

    assert old_pool.acquire_timeouts == []
    assert new_pool.acquire_timeouts == [settings.dispatcher_command_timeout]
    assert old_redis.state_changes() == ["running"]
    assert new_redis.state_changes() == ["succeeded"]


async def test_denial_retry_rotates_to_the_live_worker_pool_and_redis() -> None:
    """A consumer woken from a reservation denial acquires through the pool
    and built-in Redis client deps carries then: the reload ran while it
    waited, so the wait must not pin the retired clients."""
    from taskq.worker._consumer import (  # pyright: ignore[reportPrivateUsage]  # Why: the pin drives the retry helper directly, the seam the acquire boundary and the workflow gate share.
        _acquire_for_actor_with_denial_retry,
        _wait_for_bucket_release,
    )

    settings = _worker_settings()
    old_pool, new_pool = object(), object()
    old_redis, new_redis = object(), object()
    gate = _RecordingReloadGate()
    deps = _reloadable_deps(
        worker_pool=old_pool, redis_client=old_redis, settings=settings, reload_gate=gate
    )

    class _RetryClaimRegistry(_RotatingDenialRegistry):
        async def acquire_for_actor(self, **kwargs: object) -> list[object]:
            if self.attempts:
                assert await gate.await_quiet(old_pool, drain_timeout=0.0), (
                    "the denied attempt's pool claim must end before the retry wait"
                )
            return await super().acquire_for_actor(**kwargs)

    registry = _RetryClaimRegistry(
        lambda: _swap(deps, worker_pool=new_pool, redis_client=new_redis)
    )

    acquired = await _acquire_for_actor_with_denial_retry(
        registry,  # pyright: ignore[reportArgumentType]  # Why: the double models the registry surface this helper uses (acquire_for_actor, bucket_release_event).
        rate_limits=["tb"],
        reservations=(),
        job_id=make_job_row().id,
        worker_id=_WORKER_ID,
        payload=None,
        redis_client=old_redis,  # pyright: ignore[reportArgumentType]  # Why: an identity token stands in for the client; only identity is under test.
        pg_pool=old_pool,  # pyright: ignore[reportArgumentType]  # Why: an identity token stands in for the pool; only identity is under test.
        clock=FakeClock(_NOW),
        settings=settings,
        job_log=structlog.get_logger("test_consumer"),
        wait_for_release=_wait_for_bucket_release,
        deps=deps,  # pyright: ignore[reportArgumentType]  # Why: the namespace carries exactly the fields the helper's live resolution reads.
    )

    assert acquired == [_STUB_HANDLE]
    assert registry.attempts == [(old_pool, old_redis), (new_pool, new_redis)]
    assert gate.claimed == [old_pool, new_pool], "each attempt claims the pool it acquires on"
    assert await gate.await_quiet(new_pool, drain_timeout=0.0), (
        "the acquire claim must be released before the retry waits again"
    )


_DEPS_OWNED_REDIS = object()
_USER_DI_REDIS = object()


@pytest.mark.parametrize(
    ("deps_redis", "caller_redis"),
    [
        pytest.param(_DEPS_OWNED_REDIS, _USER_DI_REDIS, id="distinct-user-di-client"),
        pytest.param(None, _USER_DI_REDIS, id="deps-redis-off"),
        pytest.param(_DEPS_OWNED_REDIS, None, id="workflow-gate-passes-none"),
    ],
)
async def test_denial_retry_keeps_a_callers_own_redis_client(
    deps_redis: object | None,
    caller_redis: object | None,
) -> None:
    """Only the worker's own built-in Redis client follows deps across
    retries: a user-registered DI provider, and the workflow gate's
    deliberate None, belong to the caller and survive the reload."""
    from taskq.worker._consumer import (  # pyright: ignore[reportPrivateUsage]  # Why: the pin drives the retry helper directly, the seam the acquire boundary and the workflow gate share.
        _acquire_for_actor_with_denial_retry,
        _wait_for_bucket_release,
    )

    rotated = object()
    settings = _worker_settings()
    deps = _reloadable_deps(worker_pool=object(), redis_client=deps_redis, settings=settings)
    registry = _RotatingDenialRegistry(lambda: _swap(deps, redis_client=rotated))

    await _acquire_for_actor_with_denial_retry(
        registry,  # pyright: ignore[reportArgumentType]  # Why: the double models the registry surface this helper uses (acquire_for_actor, bucket_release_event).
        rate_limits=["tb"],
        reservations=(),
        job_id=make_job_row().id,
        worker_id=_WORKER_ID,
        payload=None,
        redis_client=caller_redis,  # pyright: ignore[reportArgumentType]  # Why: an identity token stands in for the client; only identity is under test.
        pg_pool=None,
        clock=FakeClock(_NOW),
        settings=settings,
        job_log=structlog.get_logger("test_consumer"),
        wait_for_release=_wait_for_bucket_release,
        deps=deps,  # pyright: ignore[reportArgumentType]  # Why: the namespace carries exactly the fields the helper's live resolution reads.
    )

    assert [redis for _pool, redis in registry.attempts] == [caller_redis, caller_redis]


# ── TimeoutError subclass: span/log error_class agreement ─────────────


async def test_timeout_subclass_span_log_agree_on_retry_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A TimeoutError subclass raised by the BODY is the body's own
    failure since the #791 de-conflation: the generic path reports the
    concrete class in both the lifecycle.scheduled span event and the
    job_exception warning - not a hardcoded 'TimeoutError', and none of
    the deadline machinery's signals."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise _SlowQueryTimeout("query exceeded deadline")

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    events = exporter.events_on("test-span", "lifecycle.scheduled")
    assert len(events) == 1
    attrs = events[0].attributes  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert attrs is not None
    assert attrs["error_class"] == "_SlowQueryTimeout"

    warning_calls = [
        c for c in mock_log.warning.call_args_list if c.args and c.args[0] == "job_exception"
    ]
    assert len(warning_calls) == 1, f"expected 1 job_exception log, got {len(warning_calls)}"
    kwargs = warning_calls[0].kwargs
    assert kwargs["error_class"] == "_SlowQueryTimeout"


async def test_timeout_subclass_span_log_agree_on_terminal_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same agreement pin on the terminal path: lifecycle.failed carries
    the concrete subclass name."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise _SlowQueryTimeout("query exceeded deadline")

    _, exporter = setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    events = exporter.events_on("test-span", "lifecycle.failed")
    assert len(events) == 1
    attrs = events[0].attributes  # type: ignore[reportUnknownMemberAccess]  # Why: events_on returns list[Any]; at runtime these are Event objects with .attributes
    assert attrs is not None
    assert attrs["error_class"] == "_SlowQueryTimeout"


# ── Retry path: warning only, zero error noise ────────────────────────


async def test_generic_exception_retry_path_logs_warning_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retryable generic exception logs job_exception at WARNING and
    nothing at ERROR - the single job-failed ERROR is reserved for the
    terminal failure."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("transient boom")

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    warning_calls = [
        c for c in mock_log.warning.call_args_list if c.args and c.args[0] == "job_exception"
    ]
    assert len(warning_calls) == 1, f"expected 1 job_exception log, got {len(warning_calls)}"
    kwargs = warning_calls[0].kwargs
    assert kwargs["error_class"] == "RuntimeError"
    assert kwargs["error_message"] == "transient boom"
    mock_log.error.assert_not_called()

    assert len(backend.mark_failed_or_retry_calls) == 1
    call = backend.mark_failed_or_retry_calls[0]
    assert call["retry_delay"] is not None


async def test_timeout_retry_path_logs_warning_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retryable timeout logs job_timeout at WARNING and nothing at
    ERROR. The deadline must be the MACHINERY's (a real start_to_close
    the actor runs past): a body-raised TimeoutError is the body's own
    failure since the #791 de-conflation and logs job_exception."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        await asyncio.sleep(30)

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        start_to_close=timedelta(milliseconds=100),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    warning_calls = [
        c for c in mock_log.warning.call_args_list if c.args and c.args[0] == "job_timeout"
    ]
    assert len(warning_calls) == 1, f"expected 1 job_timeout log, got {len(warning_calls)}"
    kwargs = warning_calls[0].kwargs
    assert kwargs["error_class"] == "TimeoutError"
    # The machinery's deadline message is its own constant: the actor was
    # cancelled by the enforcement, it raised nothing.
    assert kwargs["error_message"] == "start_to_close"
    mock_log.error.assert_not_called()

    assert len(backend.mark_failed_or_retry_calls) == 1
    call = backend.mark_failed_or_retry_calls[0]
    assert call["retry_delay"] is not None


# ── Ownership mismatch: terminal write lost → no job-failed ─────────────


class _OwnershipMismatchBackend(_FakeBackend):
    """mark_failed_or_retry always loses the ownership race."""

    async def mark_failed_or_retry(
        self,
        job_id: UUID,
        worker_id: UUID,
        error_info: ErrorInfo,
        retry_delay: timedelta | None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow:
        raise WorkerOwnershipMismatch(job_id=job_id, expected=worker_id, actual=new_uuid())


async def test_generic_exception_terminal_ownership_mismatch_logs_no_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Terminal generic exception whose write loses the ownership race emits
    no job-failed ERROR - the job is not dead by our hand. The per-attempt
    job_exception diagnostic and the ownership-mismatch WARNING still fire."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("boom")

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _OwnershipMismatchBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    mock_log.error.assert_not_called()

    mismatch_warnings = [
        c
        for c in mock_log.warning.call_args_list
        if c.args and c.args[0] == "mark-failed-or-retry-ownership-mismatch"
    ]
    assert len(mismatch_warnings) == 1, (
        f"expected 1 ownership-mismatch warning, got {len(mismatch_warnings)}"
    )

    warning_calls = [
        c for c in mock_log.warning.call_args_list if c.args and c.args[0] == "job_exception"
    ]
    assert len(warning_calls) == 1, f"expected 1 job_exception log, got {len(warning_calls)}"
    kwargs = warning_calls[0].kwargs
    assert kwargs["error_class"] == "RuntimeError"
    assert kwargs["error_message"] == "boom"


async def test_timeout_terminal_ownership_mismatch_logs_no_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Terminal timeout whose write loses the ownership race emits no
    job-failed ERROR - the job is not dead by our hand. The per-attempt
    job_timeout diagnostic and the ownership-mismatch WARNING still fire.
    The deadline is the MACHINERY's (a real start_to_close the actor runs
    past), the same arm the sweep-refused retries land in."""

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        await asyncio.sleep(30)

    setup_tracer(monkeypatch)
    tracer = obs_mod.get_tracer()

    job = make_job_row(
        attempt=3,
        max_attempts=3,
        retry_kind="transient",
        start_to_close=timedelta(milliseconds=100),
    )
    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    backend = _OwnershipMismatchBackend()
    clk: Clock = FakeClock(_NOW)

    from unittest.mock import MagicMock

    import structlog

    mock_log = MagicMock(spec=structlog.stdlib.BoundLogger)
    mock_log.bind.return_value = mock_log

    with tracer.start_as_current_span("test-span"):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            logger=mock_log,
        )

    mock_log.error.assert_not_called()

    mismatch_warnings = [
        c
        for c in mock_log.warning.call_args_list
        if c.args and c.args[0] == "mark-failed-or-retry-ownership-mismatch"
    ]
    assert len(mismatch_warnings) == 1, (
        f"expected 1 ownership-mismatch warning, got {len(mismatch_warnings)}"
    )

    warning_calls = [
        c for c in mock_log.warning.call_args_list if c.args and c.args[0] == "job_timeout"
    ]
    assert len(warning_calls) == 1, f"expected 1 job_timeout log, got {len(warning_calls)}"
    kwargs = warning_calls[0].kwargs
    assert kwargs["error_class"] == "TimeoutError"
    # The machinery's deadline message is its own constant: the actor was
    # cancelled by the enforcement, it raised nothing.
    assert kwargs["error_message"] == "start_to_close"


# ── Cancelled consumer must re-raise when the terminal write fails ─────────


async def test_cancelled_consumer_reraises_when_terminal_write_fails() -> None:
    """A cancelled consumer whose shielded ``mark_cancelled`` fails must
    still propagate ``CancelledError``.

    Regression: the infra error (e.g. dead PG) escaped the shield and was
    routed into generic job-failure handling, which returned ``"failed"``
    normally - the task's cancellation was silently eaten, so a cancelling
    TaskGroup (``__aexit__``) waited on the consumer forever. This is the
    hang the PG-restart chaos path exposes.
    """
    from taskq.worker.cancel import ActiveJobRegistry

    backend = _FakeBackend()

    async def _failing_mark_cancelled(*args: object, **kwargs: object) -> bool:
        raise OSError(111, "Connect call failed")

    backend.mark_cancelled = _failing_mark_cancelled  # type: ignore[method-assign]  # Why: force the shielded terminal write onto the infra-failure path.

    # Why an event at actor entry: the cancel must land while the actor is
    # running (the shielded-mark_cancelled path under test). A fixed sleep
    # raced consumer startup under load - cancelled too early, the
    # CancelledError propagates from setup (outside the actor-run handler)
    # and mark_cancelled never runs. The event is set at the exact point
    # the pin needs.
    actor_entered = asyncio.Event()

    async def blocking_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        actor_entered.set()
        await ctx.cancel_event.wait()

    job = make_job_row(attempt=1)
    active = ActiveJobRegistry()
    cfg = StubActorConfig(retry=RetryPolicy(kind="non_retryable", max_attempts=1))
    clk: Clock = FakeClock(_NOW)
    task = asyncio.create_task(
        consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=blocking_actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            active_jobs=active,
        )
    )
    try:
        await asyncio.wait_for(actor_entered.wait(), timeout=5.0)
    except TimeoutError:
        pytest.fail("consumer never reached the actor within 5s")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_denial_on_budget_exhausted_job_never_reaches_a_terminal_write() -> None:
    """An admission denial routes to the deferral seam no matter how spent
    the job's retry budget is.

    The consumer is where a denial could most easily be mistaken for a
    failure: it is fielded in the same region of code that handles actor
    exceptions, and the job in hand already carries an incremented attempt
    from the claim. Pinning the routing at its worst case -- a
    ``non_retryable`` job already at its ceiling, the shape for which every
    failure path leads straight to a terminal write -- proves the branch is
    chosen by what happened (nothing ran) rather than by the job's budget
    state.

    Operationally this is the guarantee that a saturated bucket or a
    mis-sized rate limit cannot kill work. A denial says the fleet had no
    slot; it says nothing about the job, so the terminal-write seam must
    stay untouched and the job must leave the consumer rescheduled.
    """
    rl_reg = _StubRateLimitRegistry(
        acquire_side_effect=ReservationUnavailable(
            bucket_name="gpu_pool",
            retry_after=timedelta(seconds=5),
            source="reservation",
        ),
    )
    backend = _FakeBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = StubActorConfig(retry=RetryPolicy(kind="non_retryable", max_attempts=1, jitter=0.0))
    # Already at the ceiling, and with no schedule_to_close there is no
    # deadline arm that could legitimately end this job either.
    job = make_job_row(
        attempt=1,
        max_attempts=1,
        retry_kind="non_retryable",
        schedule_to_close=None,
    )

    async def never_called_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise AssertionError("actor body should not run on denial")

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=never_called_actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        rate_limit_registry=rl_reg,
        rate_limits=[],
        reservations=["gpu_pool"],
    )

    assert result == "scheduled", (
        f"a denied job left the consumer as {result!r}. An admission denial "
        "is 'come back later': the job must be rescheduled until capacity "
        "frees or its schedule-to-close expires, whatever its retry budget."
    )
    assert len(backend.mark_failed_or_retry_calls) == 0, (
        "the consumer routed an admission denial through the terminal-write "
        "seam because the job's budget was spent. The budget bounds failed "
        "EXECUTIONS, and a denied job never executed -- routing on budget "
        "state lets a queue misconfiguration terminally fail work that "
        "merely never got a slot."
    )
    assert len(backend.mark_snoozed_calls) == 1, (
        "an admission denial must be expressed as a deferral on the snooze "
        "seam -- the one write that reschedules without spending budget and "
        "without minting a per-denial attempt or event row."
    )
    snooze_call = backend.mark_snoozed_calls[0]
    assert snooze_call["outcome"] == "reservation_denied", (
        f"the deferral carried outcome {snooze_call['outcome']!r}; the "
        "outcome keys the aggregated denial counter on the job row, which "
        "is the only durable record of contention now that denials write no "
        "job_events and no job_attempts rows."
    )


async def test_consume_one_job_uses_the_caller_bound_job_log() -> None:
    """A caller that already bound the job's logger (the dispatch path
    binds one for the interim context) hands it in as ``job_log`` and the
    actor's ctx logs through that very logger - no second binding."""
    import structlog

    from taskq.obs import bind_job_context
    from taskq.testing.actor import FakeBackend, StubActorConfig, as_backend
    from taskq.testing.clock import FakeClock
    from taskq.testing.jobs import make_job_row

    job = make_job_row()
    caller_log = bind_job_context(
        structlog.get_logger("test.caller"),
        job_id=job.id,
        actor=job.actor,
        queue=job.queue,
        attempt=job.attempt,
        identity_key=None,
        trace_id="",
    )
    seen: list[structlog.stdlib.BoundLogger] = []

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        seen.append(ctx.log)
        return {}

    outcome = await consume_one_job(
        as_backend(FakeBackend()),
        job,
        job.locked_by_worker or _WORKER_ID,
        run_actor=actor,
        actor_config=StubActorConfig(retry=RetryPolicy()),
        payload_type=EmptyPayload,
        clock=FakeClock(_NOW),
        job_log=caller_log,
    )

    assert outcome == "succeeded"
    assert seen == [caller_log]
