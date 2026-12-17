"""Unit pins for the bootstrap's rate-limit and reservation-slot boot guards.

The first half pins the default ``rate_limit_sync_failure_policy="warn"``
behaviour: every wait is bounded by ``dispatcher_command_timeout`` (the budget
every sibling bootstrap await already carries), a lapse surfaces as the typed
``ensure_slots_timeout`` warning (distinct from the generic
``ensure_slots_failed`` so a starvation stall is diagnosable from startup logs)
without aborting the loop, and no slot-shape query runs. Before the pass called
``ensure_slots`` with no bound at all: under dispatcher-pool starvation the bare
``pool.acquire()`` waited forever, which is the observed 300s CI hang.

The second half pins the opt-in ``"error"`` policy: each failing step refuses
the boot with ``RateLimitSynchronizationError`` carrying the exact underlying
exception on ``__cause__`` (including a slot-shape violation), and the shape
verification runs over exactly this worker's reservations with the boot budget.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest
import structlog

from taskq.constants import queue_partition_bucket_name
from taskq.exceptions import (
    RateLimitSynchronizationError,
    ReservationSlotShapeError,
    ReservationSlotShapeViolation,
)
from taskq.ratelimit import queue_concurrency_reservation_name
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.settings import WorkerSettings
from taskq.worker._bootstrap import (
    _ensure_own_reservation_slots,
    _is_static_own_reservation,
    _sync_rate_limit_buckets,
    _sync_reservation_slots,
    _verify_own_reservation_slots,
)
from taskq.worker.deps import WorkerDeps


class _StarvedThenHealthyPool:
    """Asyncpg-shaped pool double for checkout and statement failures.

    Starved acquires raise ``TimeoutError`` once their budget lapses, matching
    the driver's contract; a hanging execute models a pool without a
    driver-level command timeout.
    """

    def __init__(
        self,
        *,
        starved_acquires: int = 0,
        execute_raises: bool = False,
        execute_hangs: bool = False,
    ) -> None:
        self._pending_starvation = starved_acquires
        self._execute_raises = execute_raises
        self._execute_hangs = execute_hangs
        self.acquire_timeouts: list[float | None] = []
        self.executes = 0

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[Any, None]:
        self.acquire_timeouts.append(timeout)
        if self._pending_starvation > 0:
            self._pending_starvation -= 1
            if timeout is None:
                await asyncio.Event().wait()  # never resolves: the hang
            await asyncio.sleep(min(timeout, 5.0))
            raise TimeoutError("starved: could not acquire a pool connection")
        yield self

    async def execute(self, *_args: object) -> str:
        self.executes += 1
        if self._execute_raises:
            raise RuntimeError("ensure_slots boom")
        if self._execute_hangs:
            await asyncio.Event().wait()
        return "INSERT 0 0"


def _deps(pool: object, *, policy: str = "warn") -> WorkerDeps:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            # The ge= floor: the smallest budget the validator allows, so
            # each timeout lapse costs one real second, not five.
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "1.0",
            "TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY": policy,
        }
    )
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]  # Why: test double for asyncpg.Pool
        heartbeat_pool=pool,  # type: ignore[arg-type]
        worker_pool=pool,  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )


def _reservation(name: str, *, slots: int = 1, schema: str = "taskq") -> ConcurrencyReservation:
    return ConcurrencyReservation(name=name, slots=slots, lease=30.0, schema=schema)


async def _never_completes(*_args: object, **_kwargs: object) -> None:
    """A sync call that never returns: only an enclosing bound ends the wait."""
    await asyncio.Event().wait()


class _Recorder:
    """A stand-in for one ``taskq.ratelimit`` sync/verify coroutine."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        order: list[str] | None = None,
        label: str = "",
    ) -> None:
        self.calls: list[tuple[tuple[object, ...], dict[str, object]]] = []
        self._error = error
        self._order = order
        self._label = label

    async def __call__(self, *args: object, **kwargs: object) -> None:
        if self._order is not None:
            self._order.append(self._label)
        self.calls.append((args, kwargs))
        if self._error is not None:
            raise self._error


# ── default "warn": bounded, logged, never a gate ────────────────────


@pytest.mark.asyncio
async def test_starved_ensure_slots_logs_typed_timeout_and_continues() -> None:
    """A pool-acquire lapse must log ``ensure_slots_timeout`` and move on.

    The bound is the whole point of: the loop must finish (here under
    a generous outer wait_for, on the unguarded code the first acquire never
    resolves and the outer wait fires instead), the typed event must name
    the bucket and the budget, and the next reservation's ensure must still
    run.
    """
    pool = _StarvedThenHealthyPool(starved_acquires=1)
    res_a = _reservation("res_a")
    res_b = _reservation("res_b")

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(
            _ensure_own_reservation_slots(_deps(pool), [res_a, res_b]),
            timeout=30.0,
        )

    timeouts = [e for e in captured if e.get("event") == "ensure_slots_timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["bucket_name"] == "res_a"
    assert timeouts[0]["timeout_seconds"] == 1.0
    # The typed event is DISTINCT from the generic failure: a starvation
    # lapse must not masquerade as a statement error in the logs.
    assert not any(e.get("event") == "ensure_slots_failed" for e in captured)
    # And the loop continued: res_b's materialisation ran.
    assert pool.executes >= 1


@pytest.mark.asyncio
async def test_ensure_slots_statement_is_bounded_by_the_boot_budget() -> None:
    """A hung statement must not outlive the materialisation deadline.

    The reservation's ``timeout`` argument bounds only the pool checkout. The
    outer bootstrap bound must also cover statement execution, including a
    caller-supplied dispatcher pool with no driver-level command timeout.
    """
    pool = _StarvedThenHealthyPool(execute_hangs=True)

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(
            _ensure_own_reservation_slots(_deps(pool), [_reservation("res_a")]),
            timeout=2.0,
        )

    timeouts = [e for e in captured if e.get("event") == "ensure_slots_timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["bucket_name"] == "res_a"
    assert timeouts[0]["timeout_seconds"] == 1.0
    assert pool.acquire_timeouts == [1.0], "the driver-level checkout bound must remain"


@pytest.mark.asyncio
async def test_ensure_slots_generic_failure_keeps_the_generic_event() -> None:
    """Non-timeout failures keep the existing ``ensure_slots_failed`` event
    (with ``bucket_name``) and still do not abort the loop."""
    pool = _StarvedThenHealthyPool(execute_raises=True)
    res_a = _reservation("res_a")
    res_b = _reservation("res_b")

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(
            _ensure_own_reservation_slots(_deps(pool), [res_a, res_b]),
            timeout=30.0,
        )

    failures = [e for e in captured if e.get("event") == "ensure_slots_failed"]
    assert len(failures) == 2
    assert {e["bucket_name"] for e in failures} == {"res_a", "res_b"}
    assert not any(e.get("event") == "ensure_slots_timeout" for e in captured)


@pytest.mark.asyncio
async def test_warn_policy_bounds_bucket_sync_and_keeps_the_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged bucket publish is cut at the boot budget and only warned about.

    The never-completing sync returns only because the helper's
    ``asyncio.wait_for`` fires; the outer bound turns a missing bound into a
    visible TimeoutError instead of a hung lane.
    """
    monkeypatch.setattr("taskq.ratelimit.sync_rate_limit_buckets", _never_completes)
    deps = _deps(_StarvedThenHealthyPool())

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(
            _sync_rate_limit_buckets(deps.settings, RateLimitRegistry(), deps),
            timeout=30.0,
        )

    failures = [e for e in captured if e.get("event") == "sync_rate_limit_buckets_failed"]
    assert len(failures) == 1
    assert failures[0]["error_type"] == "TimeoutError"
    assert failures[0]["timeout_seconds"] == 1.0
    # The call returning at all is the proof the boot budget fired: the
    # surrounding wait_for (30s) is the outer tripwire for a missing bound.


@pytest.mark.asyncio
async def test_warn_policy_slot_sync_forwards_the_boot_budget_and_warns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The whole slot pass is bounded by ``dispatcher_command_timeout`` and a
    failure is the historical ``sync_slots_failed`` warning, not a refusal."""
    sync = _Recorder(error=RuntimeError("slots sync boom"))
    monkeypatch.setattr("taskq.ratelimit.sync_slots", sync)
    deps = _deps(_StarvedThenHealthyPool())
    reservations = [_reservation("res_a")]

    with structlog.testing.capture_logs() as captured:
        await _sync_reservation_slots(deps.settings, reservations, deps)

    ((args, kwargs),) = sync.calls
    assert args == (reservations, deps.worker_pool)
    assert kwargs == {"schema": "taskq", "timeout": 1.0}
    failures = [e for e in captured if e.get("event") == "sync_slots_failed"]
    assert len(failures) == 1
    assert "slots sync boom" in str(failures[0]["error"])


@pytest.mark.asyncio
async def test_warn_policy_slot_sync_timeout_logs_the_failure_type_and_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A timed-out reconcile must remain diagnosable when boot continues.

    ``str(TimeoutError())`` is empty, so the warning needs the exception type
    and configured budget as structured fields rather than an empty error.
    """
    monkeypatch.setattr("taskq.ratelimit.sync_slots", _Recorder(error=TimeoutError()))
    deps = _deps(_StarvedThenHealthyPool())

    with structlog.testing.capture_logs() as captured:
        await _sync_reservation_slots(deps.settings, [_reservation("res_a")], deps)

    failures = [e for e in captured if e.get("event") == "sync_slots_failed"]
    assert len(failures) == 1
    assert failures[0]["error_type"] == "TimeoutError"
    assert failures[0]["timeout_seconds"] == 1.0


@pytest.mark.asyncio
async def test_warn_policy_never_queries_slot_shapes(monkeypatch: pytest.MonkeyPatch) -> None:
    """The default boot must not pay for (or depend on) the shape check, and
    the reconcile that check needs is part of the opt-in path only."""
    sync = _Recorder()
    verify = _Recorder()
    monkeypatch.setattr("taskq.ratelimit.sync_slots", sync)
    monkeypatch.setattr("taskq.ratelimit.verify_reservation_slots", verify)
    deps = _deps(_StarvedThenHealthyPool())

    await _verify_own_reservation_slots(deps, [_reservation("res_a")])

    assert (sync.calls, verify.calls) == ([], [])


# ── opt-in "error": refuse with the exact cause ──────────────────────


@pytest.mark.asyncio
async def test_error_policy_ensure_slots_timeout_refuses_the_boot() -> None:
    """A starved materialisation is a refusal naming the bucket, chained to the
    TimeoutError the pool raised."""
    pool = _StarvedThenHealthyPool(starved_acquires=1)

    with pytest.raises(RateLimitSynchronizationError) as raised:
        await _ensure_own_reservation_slots(_deps(pool, policy="error"), [_reservation("res_a")])

    assert isinstance(raised.value.__cause__, TimeoutError)
    assert "res_a" in str(raised.value)
    assert "TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY" in str(raised.value)


@pytest.mark.asyncio
async def test_error_policy_ensure_slots_failure_refuses_the_boot() -> None:
    """A materialisation error refuses the boot instead of logging and serving
    a worker whose reservations can never be acquired."""
    pool = _StarvedThenHealthyPool(execute_raises=True)

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(RateLimitSynchronizationError) as raised,
    ):
        await _ensure_own_reservation_slots(_deps(pool, policy="error"), [_reservation("res_a")])

    cause = raised.value.__cause__
    assert isinstance(cause, RuntimeError)
    assert "ensure_slots boom" in str(cause)
    assert "res_a" in str(raised.value)
    # One refusal, one report: the layer that raises must not also log the
    # same failure the caller is about to receive.
    assert not any(e.get("event") == "ensure_slots_failed" for e in captured)


@pytest.mark.asyncio
async def test_bucket_sync_forwards_the_boot_budget_to_the_publish_checkout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The startup publish forwards ``dispatcher_command_timeout`` as the
    per-checkout bound, so a saturated pool fails one publish statement under
    ``rate_limit_sync_failure_policy`` rather than parking the whole boot."""
    sync = _Recorder()
    monkeypatch.setattr("taskq.ratelimit.sync_rate_limit_buckets", sync)
    deps = _deps(_StarvedThenHealthyPool())
    registry = RateLimitRegistry()

    await _sync_rate_limit_buckets(deps.settings, registry, deps)

    ((args, kwargs),) = sync.calls
    assert args == (registry, deps.worker_pool)
    assert kwargs == {"schema": "taskq", "acquire_timeout": 1.0}


@pytest.mark.asyncio
async def test_error_policy_bucket_sync_timeout_refuses_the_boot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bucket publish's bound firing is a refusal, cause ``TimeoutError``."""
    monkeypatch.setattr("taskq.ratelimit.sync_rate_limit_buckets", _never_completes)
    deps = _deps(_StarvedThenHealthyPool(), policy="error")

    with pytest.raises(RateLimitSynchronizationError) as raised:
        await asyncio.wait_for(
            _sync_rate_limit_buckets(deps.settings, RateLimitRegistry(), deps),
            timeout=30.0,
        )

    assert isinstance(raised.value.__cause__, TimeoutError)
    assert "publishing rate-limit buckets" in str(raised.value)


@pytest.mark.asyncio
async def test_error_policy_slot_sync_failure_refuses_the_boot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed reconcile refuses the boot with the underlying error chained."""
    boom = RuntimeError("slots sync boom")
    monkeypatch.setattr("taskq.ratelimit.sync_slots", _Recorder(error=boom))
    deps = _deps(_StarvedThenHealthyPool(), policy="error")

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(RateLimitSynchronizationError) as raised,
    ):
        await _sync_reservation_slots(deps.settings, [_reservation("res_a")], deps)

    assert raised.value.__cause__ is boom
    assert "reconciling reservation slot rows" in str(raised.value)
    assert not any(e.get("event") == "sync_slots_failed" for e in captured)


@pytest.mark.asyncio
async def test_error_policy_reconciles_then_verifies_own_reservations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shape check runs after a reconcile of the complete set it verifies,
    on this worker's own pools and the boot budget."""
    order: list[str] = []
    sync = _Recorder(order=order, label="sync")
    verify = _Recorder(order=order, label="verify")
    monkeypatch.setattr("taskq.ratelimit.sync_slots", sync)
    monkeypatch.setattr("taskq.ratelimit.verify_reservation_slots", verify)
    deps = _deps(_StarvedThenHealthyPool(), policy="error")
    reservations = [_reservation("res_a"), _reservation("res_b")]

    await _verify_own_reservation_slots(deps, reservations)

    assert order == ["sync", "verify"]
    ((sync_args, sync_kwargs),) = sync.calls
    assert sync_args == (reservations, deps.worker_pool)
    assert sync_kwargs == {"schema": "taskq", "timeout": 1.0}
    ((verify_args, verify_kwargs),) = verify.calls
    assert verify_args == (reservations, deps.dispatcher_pool)
    assert verify_kwargs == {"schema": "taskq", "timeout": 1.0}


@pytest.mark.asyncio
async def test_error_policy_never_verifies_operator_mutable_queue_caps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A queue-cap bucket a reused registry still carries is operator-mutable
    live state: the shape gate covers only this worker's own declarations, so a
    concurrent ``taskq queues set-max-concurrent`` can never fail a boot. A
    queue-partition bucket is excluded for the same reason, one namespace further:
    its row set is a function of the tenants this worker admitted, not of a
    declaration, and its reconcile is fenced where it is used."""
    sync = _Recorder()
    verify = _Recorder()
    monkeypatch.setattr("taskq.ratelimit.sync_slots", sync)
    monkeypatch.setattr("taskq.ratelimit.verify_reservation_slots", verify)
    deps = _deps(_StarvedThenHealthyPool(), policy="error")
    own = _reservation("res_a")
    queue_cap = _reservation(queue_concurrency_reservation_name("critical"))
    partition = _reservation(queue_partition_bucket_name("critical", "tenant-a"))

    await _verify_own_reservation_slots(deps, [own, queue_cap, partition])

    assert sync.calls[0][0] == ([own], deps.worker_pool)
    assert verify.calls[0][0] == ([own], deps.dispatcher_pool)


@pytest.mark.asyncio
async def test_a_partition_bucket_is_never_a_static_own_reservation() -> None:
    """The boot's own-reservations collection rule, stated once: the internal merge
    and partition namespaces are never "a declaration this boot materializes"."""
    assert _is_static_own_reservation(_reservation("res_a"))
    assert not _is_static_own_reservation(
        _reservation(queue_concurrency_reservation_name("critical"))
    )
    assert not _is_static_own_reservation(
        _reservation(queue_partition_bucket_name("critical", "tenant-a"))
    )


@pytest.mark.asyncio
async def test_error_policy_slot_shape_violation_refuses_the_boot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unusable bucket shape is a refusal whose cause is the verifier's own
    error, so ``ReservationSlotShapeError``'s per-bucket detail survives."""
    shape_error = ReservationSlotShapeError(
        [
            ReservationSlotShapeViolation(
                bucket_name="gpu", desired_slots=2, usable_slots=1, conflicting_slots=0
            )
        ]
    )
    monkeypatch.setattr("taskq.ratelimit.sync_slots", _Recorder())
    monkeypatch.setattr("taskq.ratelimit.verify_reservation_slots", _Recorder(error=shape_error))
    deps = _deps(_StarvedThenHealthyPool(), policy="error")

    with pytest.raises(RateLimitSynchronizationError) as raised:
        await _verify_own_reservation_slots(deps, [_reservation("gpu", slots=2)])

    assert raised.value.__cause__ is shape_error
    assert "verifying the slot shape" in str(raised.value)
