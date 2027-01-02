"""The burst claim-stall pins: a denied admission must not park a claimed
job for a lease, and the producer must not sleep through frees.

Three mechanisms these pins hold, each measured end to end against real
Postgres before the fix (the 500-job burst repro: 500 root jobs on a
queue capped at 12 by a fleet-wide ``ConcurrencyReservation``, chained
two deep, two real worker subprocesses at ``TASKQ_MAX_CONCURRENCY``
24/8, the reported topology):

* A denied admission that snoozes at the acquire's lease-expiry hint
  (``lock_lease``, 60s) prices the CRASH bound, never
  a live holder's completion, so every over-admitted claim parked in
  ``scheduled`` for a full lease while the slots it lost to freed within
  one body length. The consumer now re-probes the acquisition locally
  within a fixed short window independent of its consumer count (woken
  by local releases), then reschedules on the growing denial ladder
  capped by the lease hint.
* The producer's empty-round wait did not listen for the consumers'
  slot-release event: a round the cap damper closed (headroom 0 while a
  cohort holds the cap) self-corrects the moment that cohort completes,
  but the producer slept the whole fallback poll (5s shipped) with
  pending work, free slots, and an idle DB - the reported ~0.6 jobs/s
  per-worker ceiling regardless of backlog.
* The producer's availability arithmetic did not count claim intents,
  so the get()-to-register window (DI resolution and the admission
  acquire run before ``register``) was a blind spot a burst fills with
  double claims - the reported "claimed-but-stalled exceeds the queue's
  cap" (io 17 > 12) at twice the worker's ``max_concurrency``.

The assembled pin at the foot of the module runs all of these together
through the real production composition - validated ``WorkerSettings``,
Postgres ``dispatch_batch`` rounds, ``di_consumer_loop`` with its shared
take waiters, and the real PG ``ConcurrencyReservation`` - and holds the
cross-slice contract on one capped queue with an identity-keyed job pair.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Literal, cast

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq._ids import new_base62, new_uuid
from taskq.actor import actor
from taskq.backend._protocol import Backend, EnqueueArgs, IdentityKey, JobId, JobRow
from taskq.backend.clock import Clock, SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit._provider import register_rate_limit_registry
from taskq.ratelimit.registry import (
    RateLimitRegistry,
    queue_concurrency_reservation_name,
)
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.testing.assertions import wait_for, wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import JobDmlWindow
from taskq.worker.leader import MaintenanceLeader
from taskq.worker.run import di_consumer_loop, producer_loop
from tests._di_scopes import BootstrappedScopes
from tests._dispatch_admission import register_pg_queue_cap
from tests._fleet import Fleet, fleet_actor_config, open_fleet
from tests.conftest import interpreter_is_traced

pytestmark = pytest.mark.integration

_QUEUE = "claim_stall_burst_q"


# ── Unit: the producer's empty round wakes on a slot release ┹───────────


class _ScriptedBackend:
    """dispatch_batch answering from a script of per-round lists.

    An empty script entry is the cap damper's closed gate: the round
    claims nothing while pending work exists. Later entries (appended by
    the test) are the rounds after the cohort's completion re-opened
    admission.
    """

    def __init__(self, rounds: list[list[JobRow]]) -> None:
        self.rounds = rounds
        self.dispatch_calls: list[float] = []

    async def dispatch_batch(
        self,
        *,
        worker_id: object,
        queues: object,
        limit: int,
        lock_lease: object,
    ) -> list[JobRow]:
        self.dispatch_calls.append(time.monotonic())
        if self.rounds and limit > 0:
            return self.rounds.pop(0)
        return []


class _NoopPool:
    class _Conn:
        async def __aenter__(self) -> _NoopPool._Conn:
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def execute(self, *_args: object) -> str:
            return "UPDATE 0"

    def acquire(self, *, timeout: float | None = None) -> _NoopPool._Conn:
        return self._Conn()


def _producer_deps(poll_interval: float) -> SimpleNamespace:
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
            "TASKQ_QUEUES": _QUEUE,
            "TASKQ_POLL_INTERVAL": str(poll_interval),
            "TASKQ_NOTIFY_ENABLED": "false",
            "TASKQ_MAX_CONCURRENCY": "2",
        }
    )
    registry = ActiveJobRegistry()
    return SimpleNamespace(
        settings=settings,
        liveness=SimpleNamespace(tick=lambda *a, **k: None, forget=lambda *a, **k: None),
        active_jobs=SimpleNamespace(
            all=list,
            count=lambda: 0,
            intent_count=lambda: 0,
            mark_enqueued=registry.mark_enqueued,
            queued_ids=registry.queued_ids,
            mark_claimed=registry.mark_claimed,
            held_ids=registry.held_ids,
            held_claims=registry.held_claims,
            queued_claims=registry.queued_claims,
        ),
        disowned_jobs=set(),
        dispatcher_pool=_NoopPool(),
        job_dml_window=JobDmlWindow(),
    )


async def test_empty_round_wakes_on_slot_release_before_the_poll_interval() -> None:
    """An empty round (the cap damper closed while a cohort holds the cap)
    must not park the producer for a poll interval: the cohort's
    completion sets the slot-release event, and that event is in the
    empty-round wait set, so the next claim starts the moment capacity
    frees. With a 30s poll, a producer that sleeps the poll cannot pass
    the 2s bound; under the unguarded wait set this pin is red.
    """
    from taskq.testing.assertions import wait_for_condition
    from taskq.testing.jobs import make_job_row

    backend = _ScriptedBackend(rounds=[[make_job_row(status="pending")], []])
    deps = _producer_deps(poll_interval=30.0)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=4)
    slot_freed = asyncio.Event()
    shutdown_event = asyncio.Event()
    stop_event = asyncio.Event()

    task = asyncio.create_task(
        producer_loop(
            deps,  # type: ignore[arg-type]  # Why: SimpleNamespace stand-in for WorkerDeps, the established producer-loop unit pattern.
            local_queue,
            shutdown_event,
            stop_event,
            backend=cast(Backend, backend),
            worker_id=new_uuid(),
            slot_freed_event=slot_freed,
        )
    )
    try:
        # Round 1 claims (the damper's snapshot said free), round 2 is the
        # damper-closed empty round: pending work exists (the script has
        # none left to give, the shape is "admission closed, not drained").
        await wait_for_condition(
            lambda: len(backend.dispatch_calls) >= 2,
            description="the damper-closed empty round",
            timeout=2.0,
        )
        released_at = time.monotonic()
        # The cohort's completion: a holder released its slot. The producer
        # has no wake but this event and the 30s poll.
        slot_freed.set()
        backend.rounds.append([make_job_row(status="pending")])

        await wait_for_condition(
            lambda: len(backend.dispatch_calls) >= 3,
            description="claim after slot release",
            timeout=2.0,
        )
        assert backend.dispatch_calls[2] - released_at < 2.0, (
            "the producer slept through the slot release after an empty round: "
            f"the next claim landed {backend.dispatch_calls[2] - released_at:.2f}s "
            "after the release, the fallback-poll park this pin exists to hold"
        )
    finally:
        stop_event.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_availability_counts_claim_intents() -> None:
    """count() misses the take-to-register window; intent_count() is the
    third term of the producer's slot arithmetic, a conservative upper
    bound on the in-process hold (a stale queued entry or registration can
    make one row count twice), and register absorbs the intent for the
    claim it registers."""
    registry = ActiveJobRegistry()
    job_id = new_uuid()
    registry.mark_enqueued(job_id, 1)
    assert registry.intent_count() == 0, "a queued row is not yet a claim intent"

    token = registry.mark_claimed(job_id, 1)
    assert registry.count() == 0
    assert registry.intent_count() == 1, (
        "a taken-but-unregistered job must be counted: the producer's "
        "availability subtracts it, or a burst double-claims every slot "
        "whose consumer is mid DI-resolution or admission retry"
    )

    task = asyncio.current_task()
    assert task is not None
    from taskq.context import JobContext

    ctx = JobContext(
        job_id=job_id,
        actor="a",
        queue=_QUEUE,
        attempt=1,
        claim_epoch=1,
        snooze_count=0,
        worker_id=new_uuid(),
        payload=None,
        jobs=None,  # type: ignore[arg-type]
        log=None,  # type: ignore[arg-type]
    )
    entry = await registry.register(job_id, task, ctx)
    assert registry.intent_count() == 0, "register absorbs the intent"
    assert registry.count() == 1

    await registry.deregister(job_id, entry)
    registry.resolve_claim(job_id, token)
    assert registry.count() == 0 and registry.intent_count() == 0


# ── Unit: the denial retry's budget and routing ─────────────────────────


class _FlakyRegistry:
    """acquire_for_actor that denies N times (recording calls) then wins."""

    def __init__(
        self,
        denials: int,
        *,
        source: Literal["reservation", "rate_limit"] = "reservation",
        reason: Literal["concurrency", "key_capacity"] = "concurrency",
    ) -> None:
        self.denials = denials
        self.source = source
        self.reason = reason
        self.calls = 0
        self.bucket_requests = 0
        self.release_event = asyncio.Event()

    def bucket_release_event(self, _name: str) -> asyncio.Event:
        self.bucket_requests += 1
        return self.release_event

    async def acquire_for_actor(self, **_kwargs: object) -> list[object]:
        self.calls += 1
        if self.calls <= self.denials:
            raise ReservationUnavailable(
                "bucket",
                timedelta(seconds=60),
                source=self.source,
                reason=self.reason,
            )
        return []


_EPOCH = datetime(2026, 1, 1, tzinfo=UTC)


class _ClockDrivenReleaseWait:
    """Deterministic stand-in for the release wait, driven by a FakeClock.

    A timeout advances the clock by the requested cadence; *wake_on_call*
    (1-based) models a local release landing on that wait, setting the
    bucket event and returning woken without advancing the clock.
    """

    def __init__(self, clock: FakeClock, *, wake_on_call: int | None = None) -> None:
        self.clock = clock
        self.wake_on_call = wake_on_call
        self.calls: list[tuple[float, bool]] = []

    async def __call__(self, release_event: asyncio.Event, timeout_s: float) -> bool:
        call_no = len(self.calls) + 1
        if self.wake_on_call == call_no:
            release_event.set()
        woken = release_event.is_set()
        self.calls.append((timeout_s, woken))
        if not woken:
            self.clock.advance(timedelta(seconds=timeout_s))
        return woken


async def test_denial_retry_wins_when_a_local_release_lands() -> None:
    """A denied acquire re-probes on the bucket's release event and wins
    the freed slot without a snooze or elapsed backoff: the retry is the
    mechanism that keeps a burst's over-admitted claims from parking at
    the lease hint."""
    from taskq.worker._consumer import _acquire_for_actor_with_denial_retry

    registry = _FlakyRegistry(denials=1)
    clock = FakeClock(_EPOCH)
    wait = _ClockDrivenReleaseWait(clock, wake_on_call=1)
    started = clock.monotonic()
    acquired = await _acquire_for_actor_with_denial_retry(
        registry,  # type: ignore[arg-type]
        rate_limits=(),
        reservations=(),
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=None,
        redis_client=None,
        pg_pool=None,
        clock=clock,
        settings=None,
        job_log=_quiet_log(),
        wait_for_release=wait,
    )
    assert acquired == []
    assert registry.calls == 2, "one denial then the local-release win"
    assert registry.bucket_requests == 1, "the retry waits on the denied bucket's release event"
    assert wait.calls == [(0.1, True)], "the release woke the retry without burning the cadence"
    assert clock.monotonic() == started, "a local release must retry immediately, not after a wait"


@pytest.mark.parametrize(
    "settings",
    [
        pytest.param(None, id="unknown-concurrency"),
        pytest.param(SimpleNamespace(max_concurrency=2), id="max-concurrency-2"),
        pytest.param(SimpleNamespace(max_concurrency=50), id="max-concurrency-50"),
        pytest.param(SimpleNamespace(max_concurrency=200), id="max-concurrency-200"),
    ],
)
async def test_denial_retry_budget_and_window_are_fixed_independent_of_max_concurrency(
    settings: object,
) -> None:
    """A bucket that never frees exhausts one fixed re-attempt budget and
    window regardless of the worker's consumer count, then re-raises the
    last denial so the caller's growing reschedule path takes over."""
    from taskq.worker._consumer import _acquire_for_actor_with_denial_retry

    registry = _FlakyRegistry(denials=10**9)
    clock = FakeClock(_EPOCH)
    wait = _ClockDrivenReleaseWait(clock)
    started = clock.monotonic()
    with pytest.raises(ReservationUnavailable) as exc_info:
        await _acquire_for_actor_with_denial_retry(
            registry,  # type: ignore[arg-type]
            rate_limits=(),
            reservations=(),
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=None,
            redis_client=None,
            pg_pool=None,
            clock=clock,
            settings=settings,  # type: ignore[arg-type]  # Why: the parameter models WorkerSettings' max_concurrency alone, the only attribute the old budget read.
            job_log=_quiet_log(),
            wait_for_release=wait,
        )
    assert exc_info.value.retry_after == timedelta(seconds=60)
    assert registry.calls == 11, "10 fixed re-attempts plus the initial attempt"
    assert wait.calls == [(0.1, False)] * 10
    assert clock.monotonic() - started == pytest.approx(1.0), (
        "the local retry window is a fixed second independent of max_concurrency"
    )


async def test_key_capacity_denial_is_never_retried() -> None:
    """A registry guardrail has no idle entry for another immediate acquire
    to reclaim. Its typed reason propagates after the first denial."""
    from taskq.worker._consumer import _acquire_for_actor_with_denial_retry

    clock = FakeClock(_EPOCH)
    wait = _ClockDrivenReleaseWait(clock)
    registry = _FlakyRegistry(denials=10**9, reason="key_capacity")
    with pytest.raises(ReservationUnavailable) as denial:
        await _acquire_for_actor_with_denial_retry(
            registry,  # type: ignore[arg-type]
            rate_limits=(),
            reservations=(),
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=None,
            redis_client=None,
            pg_pool=None,
            clock=clock,
            settings=SimpleNamespace(max_concurrency=8),  # type: ignore[arg-type]  # Why: the parameter models WorkerSettings' max_concurrency alone.
            job_log=_quiet_log(),
            wait_for_release=wait,
        )

    assert denial.value.reason == "key_capacity"
    assert registry.calls == 1
    assert wait.calls == [], "a key_capacity denial must not enter the retry wait"


async def test_rate_limit_denial_is_never_retried() -> None:
    """A rate limit's own denial (source='rate_limit') keeps its routing:
    no local retry, the first denial propagates."""
    from taskq.worker._consumer import _acquire_for_actor_with_denial_retry

    clock = FakeClock(_EPOCH)
    wait = _ClockDrivenReleaseWait(clock)
    registry = _FlakyRegistry(denials=5, source="rate_limit")
    with pytest.raises(ReservationUnavailable):
        await _acquire_for_actor_with_denial_retry(
            registry,  # type: ignore[arg-type]
            rate_limits=(),
            reservations=(),
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=None,
            redis_client=None,
            pg_pool=None,
            clock=clock,
            settings=SimpleNamespace(max_concurrency=8),  # type: ignore[arg-type]  # Why: the parameter models WorkerSettings' max_concurrency alone.
            job_log=_quiet_log(),
            wait_for_release=wait,
        )
    assert registry.calls == 1, "a rate-limit denial routes, never retries"
    assert wait.calls == [], "a rate-limit denial must not enter the retry wait"


def _quiet_log() -> object:
    import structlog

    return structlog.get_logger("test_load_claim_stall")


# ── Integration: the burst shape end to end ─────────────────────────────


_BURST_CAP_SLOTS = 2
_BURST_N_JOBS = 30
_BURST_BODY_S = 0.15
_BURST_MAX_CONCURRENCY = 6
# Healthy arithmetic: 30 bodies x 0.15s through a 2-slot cap is ~2.3s of
# work. The unguarded mechanism parks the over-admitted claims at the lease
# hint (minutes away here), which cannot pass even a heavily rounded
# ceiling.
_BURST_DRAIN_CEILING_S = 20.0
_BURST_RUN_CEILING_S = 60.0


@pytest.mark.load_sensitive
@pytest.mark.slow
async def test_burst_fan_out_does_not_stall_on_a_queue_cap(pg_dsn: str) -> None:
    if interpreter_is_traced():
        pytest.skip("the drain ceiling measures the scheduler, not the code")
    """A burst deeper than a queue's cap drains at execution pace: no job
    parks in ``scheduled`` at the lease hint, and no outcome snoozes.

    Under the unguarded mechanism this shape stalls for a full lease per
    over-admitted claim (measured: 145s where ~13s is healthy), the
    reported 30-60x drain collapse.
    """
    schema = f"claim_stall_burst_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_QUEUE, _QUEUE),),
        settings_overrides={"max_concurrency": str(_BURST_MAX_CONCURRENCY)},
    ) as fleet:
        pod = fleet.pod("pod-1")
        registry = RateLimitRegistry()
        reservation = ConcurrencyReservation(
            name="claim_stall_burst_cap",
            slots=_BURST_CAP_SLOTS,
            lease=timedelta(minutes=10),
            schema=fleet.schema,
        )
        await reservation.ensure_slots(pod.deps.worker_pool)
        registry.register(reservation)

        await fleet.enqueue(_BURST_N_JOBS, actor=_QUEUE, queue=_QUEUE)

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=_BURST_MAX_CONCURRENCY)
        stop = asyncio.Event()
        outcomes: list[object] = []
        slot_freed = asyncio.Event()

        async def producer() -> None:
            while not stop.is_set():
                available = (
                    local_queue.maxsize
                    - local_queue.qsize()
                    - pod.deps.active_jobs.count()
                    - pod.deps.active_jobs.intent_count()
                )
                if available <= 0:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(slot_freed.wait(), timeout=0.1)
                    slot_freed.clear()
                    continue
                claimed = await pod.claim([_QUEUE], available)
                for job in claimed:
                    pod.deps.active_jobs.mark_enqueued(job.id, job.claim_epoch)
                    await local_queue.put(job)
                if not claimed:
                    await asyncio.sleep(0.02)

        async def consumer() -> None:
            while not stop.is_set():
                try:
                    job = await asyncio.wait_for(local_queue.get(), timeout=0.05)
                except TimeoutError:
                    continue
                claim = pod.deps.active_jobs.mark_claimed(job.id, job.claim_epoch)
                slot_freed.set()

                async def _run_actor(_row: JobRow, ctx: object) -> None:
                    await asyncio.sleep(_BURST_BODY_S)

                outcome = await pod.run(job, _run_actor, actor_config=fleet_actor_config())
                pod.deps.active_jobs.resolve_claim(job.id, claim)
                outcomes.append(outcome)
                if len(outcomes) >= _BURST_N_JOBS:
                    stop.set()

        t0 = time.monotonic()
        prod_task = asyncio.create_task(producer())
        cons_tasks = [asyncio.create_task(consumer()) for _ in range(_BURST_MAX_CONCURRENCY)]
        deadline = t0 + _BURST_RUN_CEILING_S
        while not stop.is_set() and time.monotonic() < deadline:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=0.05)
        stop.set()
        prod_task.cancel()
        for t in cons_tasks:
            t.cancel()
        await asyncio.gather(prod_task, *cons_tasks, return_exceptions=True)
        drain_s = time.monotonic() - t0

        assert len(outcomes) == _BURST_N_JOBS, (
            f"only {len(outcomes)}/{_BURST_N_JOBS} burst jobs completed within the "
            f"{_BURST_RUN_CEILING_S:.0f}s ceiling (drain={drain_s:.1f}s): the burst "
            "stalled on the queue cap"
        )
        snoozed = [o for o in outcomes if o == "scheduled"]
        assert not snoozed, (
            f"{len(snoozed)} burst jobs snoozed instead of winning a freed slot: "
            "the denied claims parked at the lease hint rather than re-probing "
            "the bucket locally"
        )
        assert drain_s < _BURST_DRAIN_CEILING_S, (
            f"the burst drained in {drain_s:.1f}s (ceiling {_BURST_DRAIN_CEILING_S}s, "
            f"healthy ~{_BURST_N_JOBS * _BURST_BODY_S / _BURST_CAP_SLOTS:.1f}s): "
            "the claim-stall pacing is back"
        )

        states = await fleet.job_states()
        assert all(s == "succeeded" for s in states.values()), (
            "every burst job must reach succeeded: a denied claim that "
            "exhausts its local retry must still recover, never strand"
        )


# ── Integration: the assembled hot path, all five slices together ───────


_ASSEMBLED_QUEUE = "assembled_hotpath_q"
_HOLDER_ACTOR = "assembled_holder_actor"
_PEER_ACTOR = "assembled_peer_actor"
_UNRELATED_ACTOR = "assembled_unrelated_actor"
# One slot: the round admits the holder and the peer together (the cap
# damper only folds actors that HOLD, the acquire is the admission
# authority), so the peer's post-claim acquire is denied against a full
# bucket - the production over-admission shape, deterministically.
_ASSEMBLED_CAP_SLOTS = 1
_ASSEMBLED_CAP_LEASE = timedelta(seconds=60)


class _AssembledPayload(BaseModel):
    marker: str = ""


async def _seed_unrelated_running_identity_row(fleet: Fleet, identity_key: str) -> None:
    """A running row on an identity this worker never dispatches.

    The assembled round must dispatch correctly with an unrelated
    identity-keyed running population in ``jobs`` - the candidate-scoped
    identity anti-join reads only the round's own candidates' identities,
    so this row neither blocks a claim nor prices into the round.
    """
    await fleet.fetch(
        'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, priority, scheduled_at, max_attempts, "
        "retry_kind, attempt, locked_by_worker, lock_expires_at, started_at, "
        "last_heartbeat_at, identity_key) "
        "VALUES ($1, $2, $3, '{{\"v\": 1}}'::jsonb, 'running', 0, statement_timestamp(), "
        "3, 'transient', 1, $4, statement_timestamp() + interval '30 minutes', "
        "statement_timestamp(), statement_timestamp(), $5)",
        new_uuid(),
        _UNRELATED_ACTOR,
        "assembled_unrelated_q",
        new_uuid(),
        identity_key,
    )


async def _assembled_job_state(fleet: Fleet, job_id: JobId) -> asyncpg.Record:
    """The one job's assembled-path observable: status, denial counter,
    the awaiting stamp, and PG's own clock beside ``scheduled_at``."""
    rows = await fleet.fetch(
        "SELECT id, status, attempt, rate_limit_blocked_count, "
        "metadata->>'awaiting' AS awaiting, "
        'scheduled_at, statement_timestamp() AS read_at FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert len(rows) == 1, f"job {job_id} vanished from jobs"
    return rows[0]


async def test_assembled_hotpath_claims_denies_and_recovers_on_a_capped_queue(
    pg_dsn: str,
) -> None:
    """The five hot-path changes, working together on one real worker loop.

    Composition under test (no stubbed dispatch, no mocked reservation
    SQL): validated ``WorkerSettings`` feed ``producer_loop``'s PG
    ``dispatch_batch`` rounds; ``di_consumer_loop`` takes the rows through
    its loop-scoped take waiters; the queue's leased-slot cap is a real PG
    ``ConcurrencyReservation`` resolved through the DI loop scope; the
    maintenance leader owns the scheduled-row re-promotion the denial
    recovery depends on; a denied claim rides the bounded local retry and
    the short growing reschedule ladder; a clean shutdown reaps every
    waiter task.

    Choreography, synchronized by events and PG state (no wall-clock
    sleeps): the holder's body blocks while it owns the queue's only
    slot; the identity-less peer is enqueued into a full bucket, denied,
    and must reschedule on the ladder - seconds, never the 60 s lease
    hint; the holder's same-identity twin must stay pending the whole
    time (identity dedup); releasing the holder drains everything and the
    loops shut down without leaking a task.
    """
    schema = f"claim_stall_assembled_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_HOLDER_ACTOR, _ASSEMBLED_QUEUE), (_PEER_ACTOR, _ASSEMBLED_QUEUE)),
        settings_overrides={
            "queues": _ASSEMBLED_QUEUE,
            "max_concurrency": "4",
            "poll_interval": "0.05",
            "notify_enabled": "false",
            "lock_lease": str(int(_ASSEMBLED_CAP_LEASE.total_seconds())),
        },
    ) as fleet:
        pod = fleet.pod("pod-1")
        settings = pod.deps.settings
        assert tuple(settings.queues) == (_ASSEMBLED_QUEUE,), (
            "the worker boots on validated, duplicate-free subscribed queues"
        )

        # The queue's fleet-wide leased-slot cap, stored on the queues row
        # and registered in the worker's registry exactly as the cap
        # refresh loop does; the acquire runs against the real bucket.
        cap_bucket = queue_concurrency_reservation_name(_ASSEMBLED_QUEUE)
        registry = RateLimitRegistry()
        await register_pg_queue_cap(
            pod.deps.worker_pool,
            fleet.schema,
            _ASSEMBLED_QUEUE,
            slots=_ASSEMBLED_CAP_SLOTS,
            lease=_ASSEMBLED_CAP_LEASE,
            registry=registry,
        )

        await _seed_unrelated_running_identity_row(fleet, "unrelated:1")
        await _seed_unrelated_running_identity_row(fleet, "unrelated:2")

        now = datetime.now(UTC)
        holder_id = JobId(new_uuid())
        await pod.backend.enqueue(
            EnqueueArgs(
                id=holder_id,
                actor=_HOLDER_ACTOR,
                queue=_ASSEMBLED_QUEUE,
                payload={"marker": str(holder_id)},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=now - timedelta(seconds=1),
                identity_key=IdentityKey("assembled:holder"),
            )
        )

        holder_started = asyncio.Event()
        holder_release = asyncio.Event()
        peer_ran = asyncio.Event()

        @actor(name=_HOLDER_ACTOR, queue=_ASSEMBLED_QUEUE)
        async def _holder_job(
            payload: _AssembledPayload, ctx: JobContext[_AssembledPayload]
        ) -> None:
            del payload, ctx
            holder_started.set()
            await holder_release.wait()

        @actor(name=_PEER_ACTOR, queue=_ASSEMBLED_QUEUE)
        async def _peer_job(payload: _AssembledPayload, ctx: JobContext[_AssembledPayload]) -> None:
            del payload, ctx
            peer_ran.set()

        di_registry = ProviderRegistry()
        di_registry.register_value(Clock, Scope.PROCESS, SystemClock())
        register_rate_limit_registry(di_registry, registry)

        async with BootstrappedScopes(di_registry, settings=settings) as scopes:
            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=pod.deps.worker_pool,
                backend=pod.backend,
            )
            local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
            shutdown_event = asyncio.Event()
            slot_freed = asyncio.Event()
            loop = asyncio.get_running_loop()
            tasks_before = set(asyncio.all_tasks(loop))

            producer_task = asyncio.create_task(
                producer_loop(
                    pod.deps,
                    local_queue,
                    shutdown_event,
                    pod.deps.producer_stop_event,
                    backend=pod.backend,
                    worker_id=pod.worker_id,
                    slot_freed_event=slot_freed,
                )
            )
            leader_task = asyncio.create_task(
                MaintenanceLeader(
                    pod.deps,
                    pod.worker_id,
                    pod.backend,
                    clock=SystemClock(),
                    rate_limit_registry=registry,
                ).run(shutdown_event)
            )
            consumer_tasks = [
                asyncio.create_task(
                    di_consumer_loop(
                        pod.deps,
                        local_queue,
                        shutdown_event,
                        backend=pod.backend,
                        worker_id=pod.worker_id,
                        registry=di_registry,
                        process_scope=scopes.process_scope,
                        thread_scope=scopes.thread_scope,
                        loop_scope=scopes.loop_scope,
                        actor_registry={_HOLDER_ACTOR: _holder_job, _PEER_ACTOR: _peer_job},
                        enqueuer=enqueuer,
                        slot_freed_event=slot_freed,
                    )
                )
                for _ in range(settings.max_concurrency)
            ]
            try:
                # The holder's body only runs after its post-claim acquire
                # won the queue's only slot through the real PG reservation.
                await wait_for(holder_started, timeout=15.0, description="the holder's acquire")
                slots = await fleet.fetch(
                    "SELECT job_id, lease_expires_at, statement_timestamp() AS read_at "
                    'FROM "{schema}".reservation_slots '
                    "WHERE bucket_name = $1 AND job_id IS NOT NULL AND NOT draining",
                    cap_bucket,
                )
                assert len(slots) == 1 and slots[0]["job_id"] == holder_id, (
                    "the holder must own the queue's one leased slot in the real bucket"
                )
                assert slots[0]["lease_expires_at"] - slots[0][
                    "read_at"
                ] > _ASSEMBLED_CAP_LEASE - timedelta(seconds=10), (
                    "the held slot's lease is the configured long lease"
                )

                # The over-admission shape, enqueued into a full bucket: the
                # peer's actor holds nothing so the claim round admits it,
                # and its post-claim acquire is the authority that denies it.
                peer_id = JobId(new_uuid())
                await pod.backend.enqueue(
                    EnqueueArgs(
                        id=peer_id,
                        actor=_PEER_ACTOR,
                        queue=_ASSEMBLED_QUEUE,
                        payload={"marker": str(peer_id)},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=datetime.now(UTC),
                    )
                )
                # The holder's same-identity twin: identity dedup must keep
                # it unclaimed for the entire life of the running holder.
                twin_id = JobId(new_uuid())
                await pod.backend.enqueue(
                    EnqueueArgs(
                        id=twin_id,
                        actor=_HOLDER_ACTOR,
                        queue=_ASSEMBLED_QUEUE,
                        payload={"marker": str(twin_id)},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=datetime.now(UTC),
                        identity_key=IdentityKey("assembled:holder"),
                    )
                )

                async def _peer_rescheduled() -> bool:
                    row = await _assembled_job_state(fleet, peer_id)
                    return (
                        row["status"] == "scheduled"
                        and row["rate_limit_blocked_count"] >= 1
                        and row["awaiting"] == f"reservation:{cap_bucket}"
                    )

                await wait_for_condition(
                    _peer_rescheduled,
                    description="the denied peer's bounded retry exhausting into a reschedule",
                    timeout=15.0,
                )
                row = await _assembled_job_state(fleet, peer_id)
                delay = row["scheduled_at"] - row["read_at"]
                assert timedelta(0) < delay <= timedelta(seconds=10), (
                    f"the denied peer rescheduled {delay.total_seconds():.2f}s out: the "
                    "growing ladder must price seconds, not the lease hint"
                )
                assert delay < _ASSEMBLED_CAP_LEASE, (
                    "the denial must never park the job for the holder's remaining lease"
                )

                twin = await _assembled_job_state(fleet, twin_id)
                assert twin["status"] == "pending" and twin["attempt"] == 0, (
                    "the holder's same-identity twin must stay unclaimed while the "
                    "holder runs: identity dedup on the assembled path"
                )

                # The holder frees its slot (and its identity): the peer's
                # next ladder rung wins the slot, and the twin dispatches.
                holder_release.set()
                await wait_for(
                    peer_ran,
                    timeout=30.0,
                    description="the denied peer completing once the holder released",
                )

                async def _all_three_succeeded() -> bool:
                    states = [
                        (await _assembled_job_state(fleet, j))["status"]
                        for j in (holder_id, peer_id, twin_id)
                    ]
                    return all(s == "succeeded" for s in states)

                await wait_for_condition(
                    _all_three_succeeded,
                    description="the holder, the peer and the twin draining to succeeded",
                    timeout=30.0,
                )

                # Clean shutdown, part of the claim: the loops exit on the
                # event, the shared take waiters reap every task, and nothing
                # new is left pending. Verified here so a graceful-exit
                # failure fails the test itself.
                shutdown_event.set()
                await asyncio.wait_for(
                    asyncio.gather(producer_task, leader_task, *consumer_tasks),
                    timeout=30.0,
                )
                leaked = set(asyncio.all_tasks(loop)) - tasks_before
                assert not leaked, (
                    f"{len(leaked)} task(s) leaked past shutdown: "
                    f"{[t.get_name() or t.get_coro() for t in leaked]}"
                )
                assert not pod.deps.disowned_jobs, "no job may be disowned on this path"
                assert pod.deps.drain_failures == 0, (
                    "a denial reschedule is not a failure: the drain counter must stay clean"
                )
            finally:
                # Failure-path teardown: stop the loops and reap without
                # raising, so a body failure propagates unmasked.
                shutdown_event.set()
                for task in (producer_task, leader_task, *consumer_tasks):
                    if not task.done():
                        task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
