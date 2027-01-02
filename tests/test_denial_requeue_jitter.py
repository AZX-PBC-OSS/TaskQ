"""Jitter and pacing on denial requeues - same-round denials desynchronize.

A rate-limit denial's raw ``retry_after`` is advisory timing, but until it
is jittered it is also a synchroniser: N jobs denied in one dispatch round
carry near-identical hints, so the herd re-attempts in lockstep - each
cycle costing claim + acquire + snooze per job. That path keeps the raw
hint and spreads it with the actor's ``RetryPolicy.jitter``, so
``jitter=0.0`` stays the identity and deterministic suites stay pinned.

A reservation concurrency refusal instead reschedules on the shared short
growing ladder (``1s -> 2s -> 4s -> 8s -> 15s -> 30s``, ±20% per rung)
keyed on the job's ``rate_limit_blocked_count`` and capped by the denial's
lease hint, so a job recovers promptly when a live holder finishes without
spinning on a saturated bucket. ``key_capacity`` guardrails keep the raw
hint path.
"""

import random
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID

import pytest
import structlog
from opentelemetry.trace import INVALID_SPAN_CONTEXT, NonRecordingSpan

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import CancelPhase, EnqueueArgs, JobId, JobRow
from taskq.constants import MIN_DEFERRAL_INTERVAL, RESERVATION_RETRY_HINT_MARGIN
from taskq.exceptions import ReservationUnavailable
from taskq.retry import RetryPolicy
from taskq.testing.actor import FakeBackend, StubActorConfig, as_backend
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker._handlers import (  # pyright: ignore[reportPrivateUsage]  # Why: the handler is the unit under test; no public seam routes a denial without a full consumer stack.
    _handle_reservation_class_denied,
)

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_RAW = timedelta(seconds=30)


def _running_job_row(rate_limit_blocked_count: int = 0) -> JobRow:
    """A running job row shaped the way the dispatcher produces one."""
    return JobRow(
        id=new_job_id(),
        actor="jitter_actor",
        queue="default",
        identity_key=None,
        fairness_key=None,
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=10,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        created_at=_NOW,
        scheduled_at=_NOW,
        started_at=_NOW,
        finished_at=None,
        last_heartbeat_at=None,
        locked_by_worker=new_uuid(),
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=CancelPhase.NONE,
        error_class=None,
        error_message=None,
        error_traceback=None,
        progress_state={},
        progress_seq=0,
        result=None,
        result_size_bytes=None,
        result_expires_at=None,
        idempotency_key=None,
        idempotency_scope="",
        trace_id=None,
        span_id=None,
        metadata={},
        tags=(),
        rate_limit_blocked_count=rate_limit_blocked_count,
    )


async def _field_denial(
    backend: FakeBackend,
    job: JobRow,
    e: ReservationUnavailable,
    *,
    jitter: float,
) -> None:
    """Run one denial through the handler exactly as the consumer does."""
    result = await _handle_reservation_class_denied(
        as_backend(backend),
        job,
        job.locked_by_worker,
        e,
        NonRecordingSpan(INVALID_SPAN_CONTEXT),
        structlog.get_logger("taskq.test"),
        StubActorConfig(retry=RetryPolicy(jitter=jitter)),
        awaiting_prefix="reservation:",
        outcome="reservation_denied",
        debug_event="consume-reservation-denied-noop",
    )
    assert result == "scheduled"


# ── Same-round denials desynchronize ────────────────────────────────────


@pytest.mark.parametrize(
    ("source", "reason"),
    [
        pytest.param("rate_limit", "concurrency", id="rate-limit"),
        pytest.param("reservation", "key_capacity", id="key-capacity"),
    ],
)
async def test_same_round_raw_hint_denials_get_desynchronized_retry_after(
    source: Literal["reservation", "rate_limit"],
    reason: Literal["concurrency", "key_capacity"],
) -> None:
    """N rate-limit or key_capacity denials fielded with the same
    ``retry_after`` (the mass-denial shape: one round, one token deficit)
    must not requeue at N identical delays - the actor's jitter policy
    spreads them inside its symmetric band, exactly as ``compute_backoff``
    spreads failure retries.

    Observable: the delay each denial hands to ``mark_snoozed`` - the
    backend records every call, so the spread is read off the write the
    requeue actually made, not off an intermediate.
    """
    backend = FakeBackend()
    denial = ReservationUnavailable("gpu_pool", _RAW, source=source, reason=reason)
    n = 8

    for _ in range(n):
        await _field_denial(backend, _running_job_row(), denial, jitter=0.2)

    delays = [c["delay"] for c in backend.mark_snoozed_calls]
    assert len(delays) == n
    raw_s = _RAW.total_seconds()
    for d in delays:
        d_s = d if isinstance(d, timedelta) else timedelta(seconds=float(d))  # pyright: ignore[reportUnknownMemberType]  # Why: the fake backend records the delay as an object; the pin asserts the timedelta band, so coerce the recorded value.
        assert raw_s * 0.8 <= d_s.total_seconds() <= raw_s * 1.2, (
            f"jittered delay {d} escaped the ±20% band around the raw "
            f"{_RAW} - the jitter must be multiplicative-symmetric "
            "(uniform(1 - jitter, 1 + jitter)), the same formula "
            "compute_backoff applies to failure backoff."
        )
    assert len(set(delays)) > 1, (
        f"{n} same-round denials requeued at a single delay {delays[0]!r} - "
        "the herd re-attempts in lockstep and every cycle costs claim + "
        "acquire + snooze per job; the denial requeue must jitter like the "
        "failure backoff does."
    )


@pytest.mark.parametrize(
    ("source", "reason"),
    [
        pytest.param("rate_limit", "concurrency", id="rate-limit"),
        pytest.param("reservation", "key_capacity", id="key-capacity"),
    ],
)
async def test_zero_jitter_passes_raw_hint_denial_delay_through(
    source: Literal["reservation", "rate_limit"],
    reason: Literal["concurrency", "key_capacity"],
) -> None:
    """``jitter=0.0`` is the deterministic-suite contract for the raw-hint
    arms: the raw ``retry_after`` reaches ``mark_snoozed`` unchanged
    (``uniform(1, 1)`` is the identity multiplier), so pinned suites stay
    pinned."""
    backend = FakeBackend()

    await _field_denial(
        backend,
        _running_job_row(),
        ReservationUnavailable("gpu_pool", _RAW, source=source, reason=reason),
        jitter=0.0,
    )

    assert [c["delay"] for c in backend.mark_snoozed_calls] == [_RAW]


@pytest.mark.parametrize(
    ("blocked_count", "expected_seconds"),
    [(0, 1.0), (1, 2.0), (2, 4.0), (3, 8.0), (4, 15.0), (5, 30.0), (6, 30.0)],
)
async def test_reservation_concurrency_refusal_climbs_the_growing_ladder(
    blocked_count: int,
    expected_seconds: float,
) -> None:
    """A reservation concurrency refusal waits on the short growing ladder
    rung selected by the job's ``rate_limit_blocked_count``, jittered ±20%
    around the rung even when the actor asks for zero retry jitter."""
    backend = FakeBackend()

    await _field_denial(
        backend,
        _running_job_row(rate_limit_blocked_count=blocked_count),
        ReservationUnavailable("gpu_pool", timedelta(seconds=60), source="reservation"),
        jitter=0.0,
    )

    delay = backend.mark_snoozed_calls[-1]["delay"]
    assert isinstance(delay, timedelta)
    assert expected_seconds * 0.8 <= delay.total_seconds() <= expected_seconds * 1.2


async def test_same_round_reservation_concurrency_denials_jitter_around_the_ladder_rung() -> None:
    """Denials of the same bucket with the same counter desynchronize around
    the ladder rung instead of landing on one instant."""
    backend = FakeBackend()
    denial = ReservationUnavailable("gpu_pool", _RAW, source="reservation")
    n = 8

    for _ in range(n):
        await _field_denial(
            backend, _running_job_row(rate_limit_blocked_count=2), denial, jitter=0.0
        )

    delays = [c["delay"] for c in backend.mark_snoozed_calls]
    assert len(delays) == n
    for delay in delays:
        assert isinstance(delay, timedelta)
        assert 4.0 * 0.8 <= delay.total_seconds() <= 4.0 * 1.2
    assert len(set(delays)) > 1, "same-round reservation denials must desynchronize"


async def test_reservation_concurrency_refusal_never_exceeds_a_shorter_lease_hint() -> None:
    """The ladder is capped by the denial's lease hint so a bucket with a
    shorter remaining lease is never parked past that advisory hint."""
    backend = FakeBackend()
    hint = timedelta(seconds=5)

    await _field_denial(
        backend,
        _running_job_row(rate_limit_blocked_count=5),
        ReservationUnavailable("gpu_pool", hint, source="reservation"),
        jitter=0.0,
    )

    delay = backend.mark_snoozed_calls[-1]["delay"]
    assert isinstance(delay, timedelta)
    assert hint * 0.8 <= delay <= hint


async def test_same_round_capped_reservation_denials_stay_desynchronized() -> None:
    """A short lease hint caps the jitter band, not each drawn value: a
    saturated cohort must not collapse onto one lease-priced retry instant."""
    backend = FakeBackend()
    hint = timedelta(seconds=5)
    denial = ReservationUnavailable("gpu_pool", hint, source="reservation")

    for _ in range(8):
        await _field_denial(
            backend,
            _running_job_row(rate_limit_blocked_count=5),
            denial,
            jitter=0.0,
        )

    delays: list[timedelta] = []
    for call in backend.mark_snoozed_calls:
        delay = call["delay"]
        assert isinstance(delay, timedelta)
        delays.append(delay)
    assert all(hint * 0.8 <= delay <= hint for delay in delays)
    assert len(set(delays)) > 1, "capping after jitter re-synchronizes the whole denial cohort"


async def test_workflow_step_bucket_refusal_uses_the_ladder_capped_by_hint() -> None:
    """The workflow step-level bucket path shares the ladder and its cap,
    while a run's own seat (no lease to price) climbs it uncapped."""
    from taskq.worker.run import _flow_denial_terms, _FlowSlotGate  # pyright: ignore[reportPrivateUsage]  # Why: the workflow denial-terms seam is the unit under test.

    job = _running_job_row(rate_limit_blocked_count=3)
    step_gate = _FlowSlotGate(
        [],
        None,
        ReservationUnavailable("step_pool", _RAW, source="reservation"),
        None,
    )
    delay, outcome, reason = _flow_denial_terms(step_gate, job)
    assert (outcome, reason) == ("reservation_denied", "capacity")
    assert 8.0 * 0.8 <= delay.total_seconds() <= 8.0 * 1.2

    short_step_gate = _FlowSlotGate(
        [],
        None,
        ReservationUnavailable("step_pool", timedelta(seconds=2), source="reservation"),
        None,
    )
    capped, _, _ = _flow_denial_terms(short_step_gate, job)
    assert timedelta(seconds=1.6) <= capped <= timedelta(seconds=2)

    run_gate = _FlowSlotGate(
        [],
        None,
        ReservationUnavailable("run_pool", timedelta(seconds=2), source="reservation"),
        None,
        run_reservation_denied=True,
    )
    uncapped, _, _ = _flow_denial_terms(run_gate, job)
    assert 8.0 * 0.8 <= uncapped.total_seconds() <= 8.0 * 1.2, (
        "a run seat has no lease to price; its ladder must not be capped by the default retry_after"
    )


def test_workflow_key_capacity_refusal_keeps_the_lease_hint() -> None:
    """A workflow partition-entry guardrail keeps its original hint rather
    than climbing the live-holder concurrency ladder."""
    from taskq.worker.run import _flow_denial_terms, _FlowSlotGate  # pyright: ignore[reportPrivateUsage]  # Why: the workflow denial-terms seam is the unit under test.

    gate = _FlowSlotGate(
        [],
        None,
        ReservationUnavailable(
            "partition_pool",
            _RAW,
            source="reservation",
            reason="key_capacity",
        ),
        None,
    )

    delay, outcome, reason = _flow_denial_terms(gate, _running_job_row(rate_limit_blocked_count=3))

    assert delay == _RAW
    assert (outcome, reason) == ("reservation_denied", "capacity")


async def test_reservation_slot_refusals_over_an_abandoned_lease_stay_growing_and_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A full 60 s abandoned lease costs a small bounded number of writes.

    Every unexpired refusal uses the short growing ladder capped by the
    remaining lease hint, so the first wait is short and later waits grow
    instead of spinning through claim/denial writes.
    """
    monkeypatch.setattr(
        "taskq.retry._production_rng",
        random.Random(7),  # noqa: S311  # Why: deterministic scheduling jitter, not cryptography.
    )
    clock = FakeClock(_NOW)
    backend = FakeBackend()
    lease_end = _NOW + timedelta(seconds=60)
    delays: list[timedelta] = []
    blocked_count = 0

    while clock.now() < lease_end:
        remaining = lease_end - clock.now()
        hint = remaining + RESERVATION_RETRY_HINT_MARGIN
        await _field_denial(
            backend,
            _running_job_row(rate_limit_blocked_count=blocked_count),
            ReservationUnavailable("abandoned_slots", hint),
            jitter=0.0,
        )
        delay = backend.mark_snoozed_calls[-1]["delay"]
        assert isinstance(delay, timedelta)
        assert delay <= hint, "a refusal must never wait past the remaining lease hint"
        delays.append(delay)
        clock.advance(delay)
        blocked_count += 1
        assert len(delays) <= 8, f"unbounded reschedule writes over one lease: {delays}"

    assert 6 <= len(delays) <= 8, (
        f"a 60 s abandoned lease took {len(delays)} reschedule writes ({delays}): "
        "the growing ladder must keep the total bounded"
    )
    for delay, expected_s in zip(delays[:4], (1.0, 2.0, 4.0, 8.0), strict=True):
        assert expected_s * 0.8 <= delay.total_seconds() <= expected_s * 1.2, (
            f"ladder rung around {expected_s}s produced {delay.total_seconds()}s"
        )
    assert delays[0] < timedelta(seconds=2), (
        "the first refusal must wait far shorter than the 60 s lease, or a live holder's "
        "completion moments later is stranded in scheduled"
    )


# ── The deferral floor still applies under jitter ───────────────────────


async def _mem_running_job(clock: FakeClock) -> tuple[InMemoryBackend, JobId, UUID]:
    """One running job on the in-memory twin, claimed by a fresh worker."""
    backend = InMemoryBackend(clock=clock)
    # Register the actor so dispatch_batch finds it (mirrors PG's
    # actor_config requirement - candidates come FROM the registry).
    backend.register_actor_config(actor="jitter_actor")
    args = EnqueueArgs(
        id=new_job_id(),
        actor="jitter_actor",
        queue="default",
        payload={},
        max_attempts=10,
        retry_kind="transient",
        scheduled_at=_NOW - timedelta(seconds=1),
    )
    await backend.enqueue(args)
    worker_id = new_uuid()
    dispatched = await backend.dispatch_batch(worker_id, ["default"], 1, timedelta(seconds=60))
    assert len(dispatched) == 1
    return backend, args.id, worker_id


async def test_jittered_denial_reschedules_at_least_min_deferral_interval_out() -> None:
    """Jitter is timing-only: a denial whose jittered delay collapses
    toward zero (``retry_after`` 0.4 s at the maximum jitter band, where
    draws land in [0, 0.8] s) still reschedules at least
    ``MIN_DEFERRAL_INTERVAL`` out - the snooze arm's floor is applied by
    ``mark_snoozed`` downstream of the jitter, never defeated by it.

    The scheduled row is the observable: every one of the sampled
    denials lands ``scheduled`` strictly past the floor.
    """
    for _ in range(6):
        clock = FakeClock(_NOW)
        backend, job_id, worker_id = await _mem_running_job(clock)
        job = await backend.get(job_id)
        assert job is not None
        result = await _handle_reservation_class_denied(
            backend,
            job,
            worker_id,
            ReservationUnavailable("gpu_pool", timedelta(seconds=0.4), source="rate_limit"),
            NonRecordingSpan(INVALID_SPAN_CONTEXT),
            structlog.get_logger("taskq.test"),
            StubActorConfig(retry=RetryPolicy(jitter=1.0)),
            awaiting_prefix="reservation:",
            outcome="reservation_denied",
            debug_event="consume-reservation-denied-noop",
        )
        assert result == "scheduled"
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "scheduled"
        assert row.scheduled_at >= _NOW + MIN_DEFERRAL_INTERVAL, (
            f"a jittered denial requeued at {row.scheduled_at - _NOW} out - "
            f"the {MIN_DEFERRAL_INTERVAL} deferral floor must survive the "
            "jitter, or a collapsed draw parks the job pending at "
            "clock_timestamp() at the head of the dispatch order."
        )
