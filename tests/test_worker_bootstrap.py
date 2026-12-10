"""Integration tests for worker bootstrap config sync.

pytestmark = pytest.mark.integration - all tests use the real PG container
via the ``jobs_app`` fixture (session-scoped ``pg_container``).

The "sync ordering" (dispatch-after-bootstrap visibility) assertion is
owned by integration tests.
"""

import asyncio
import contextlib
import json
import os
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, cast

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._di import ProviderRegistry, Scope
from taskq._ids import new_base62, new_uuid
from taskq.actor import ActorRef, actor
from taskq.backend.clock import Clock
from taskq.cron import CronScheduleSpec
from taskq.exceptions import (
    ActorConfigDriftList,
    MissingProvider,
    RateLimitSynchronizationError,
    ReservationSlotShapeError,
    ReservationSlotShapeViolation,
)
from taskq.migrate import apply_pending
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.registry import registry as rl_registry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.settings import WorkerSettings
from taskq.testing.health import unique_health_sock_path
from taskq.worker.run import _main

pytestmark = pytest.mark.integration

_SCHEMA_LABEL = f"twb_{new_base62()}".lower()


# ── Generic per-test schema helpers (unique label per new test) ─────────


async def _prepare_schema_for(pg_dsn: str, schema: str) -> None:
    """Drop and recreate *schema*, apply migrations."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()


async def _cleanup_schema_for(pg_dsn: str, schema: str) -> None:
    """Drop *schema*."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


def _settings_for(pg_dsn: str, schema: str, **overrides: str) -> WorkerSettings:
    data: dict[str, str] = {"pg_dsn": pg_dsn, "schema_name": schema}
    # _main starts a real HealthServer - never the shared default path.
    data.setdefault("health_socket_path", unique_health_sock_path("worker_bootstrap"))
    data.update(overrides)
    return WorkerSettings.load_from_dict(data)


async def _run_and_cancel(coro_factory: Any, *, sleep: float = 1.5) -> None:
    """Run ``_main``-wrapping coroutine briefly, then cancel it cleanly."""

    async def _runner() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await coro_factory()

    task = asyncio.create_task(_runner())
    await asyncio.sleep(sleep)
    if not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    else:
        await task


#: Boot-poll headroom: 30s is ~15x the measured solo boot (~2s) — the same
#: bound the ensure_slots poll below already carries. Under a loaded box the
#: boot slows; the poll follows it instead of racing a fixed sleep.
_BOOT_POLL_TIMEOUT = 30.0


async def _run_until_ready(
    coro_factory: Any,
    ready: Any,
    *,
    timeout: float = _BOOT_POLL_TIMEOUT,  # noqa: ASYNC109  # Why: the timeout is the poll deadline's bound, not an async-with timeout pattern — the poll loop is the condition wait.
) -> None:
    """Run ``_main``-wrapping coroutine until ``ready()`` answers truthy —
    the boot-race fix: poll the CONDITION, never the clock.

    A boot test that
    sleeps a fixed 2-4s and then asserts the boot's durable effects (the
    actor_config sync, the worker registration) is sized on a
    quiet box; under a loaded one — a parallel battery, the 10-container
    co-tenancy this campaign's own lanes created — the boot takes longer,
    the sleep expires before the sync, and the assertion reads the PRE-boot
    table: the "never registered within the window" flake, every victim
    green solo. The condition poll (0.05s cadence, bounded by a generous
    deadline with headroom) follows the boot's actual pace. A deadline
    expiry falls through to the caller's assertion, which names the missing
    state — a slow boot reads as a slow failure, never a wrong one.
    """

    async def _runner() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await coro_factory()

    task = asyncio.create_task(_runner())
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    try:
        while not task.done() and loop.time() < deadline:
            if await ready():
                break
            await asyncio.sleep(0.05)
    finally:
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


class _Payload(BaseModel):
    x: int


# ── Schema setup helpers ─────────────────────────────────────────────


async def _prepare_schema(pg_dsn: str) -> None:
    """Drop and recreate the test schema, apply migrations."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA_LABEL}" CASCADE')
    finally:
        await conn.close()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=_SCHEMA_LABEL)
    finally:
        await conn.close()


async def _cleanup_schema(pg_dsn: str) -> None:
    """Drop the test schema."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA_LABEL}" CASCADE')
    finally:
        await conn.close()


def _settings(pg_dsn: str, **overrides: str) -> WorkerSettings:
    data: dict[str, str] = {"pg_dsn": pg_dsn, "schema_name": _SCHEMA_LABEL}
    # _main starts a real HealthServer - never the shared default path.
    data.setdefault("health_socket_path", unique_health_sock_path("worker_bootstrap"))
    data.update(overrides)
    return WorkerSettings.load_from_dict(data)


# ── Happy path ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_bootstrap_populates_actor_config(pg_dsn: str) -> None:
    await _prepare_schema(pg_dsn)

    @actor(name="actor_a", max_concurrent=2)  # type: ignore[call-overload] # Why: test-only stub; ActorHandler protocol with *args/**kwargs is stricter than runtime.
    async def actor_a(payload: _Payload) -> None: ...

    @actor(name="actor_b", max_concurrent=None)  # type: ignore[call-overload] # Why: test-only stub.
    async def actor_b(payload: _Payload) -> None: ...

    registry: Mapping[str, ActorRef[Any, Any]] = {
        "actor_a": actor_a,  # type: ignore[dict-item] # Why: registry holds heterogeneous ActorRef types.
        "actor_b": actor_b,  # type: ignore[dict-item] # Why: registry holds heterogeneous ActorRef types.
    }

    settings = _settings(pg_dsn)

    async def _ready() -> bool:
        poll_conn = await asyncpg.connect(pg_dsn)
        try:
            n = await poll_conn.fetchval(f"SELECT count(*) FROM {_SCHEMA_LABEL}.actor_config")
        finally:
            await poll_conn.close()
        return n == 2

    await _run_until_ready(lambda: _main(settings, actor_registry=registry), _ready)

    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            f"SELECT actor, max_concurrent, queue FROM {_SCHEMA_LABEL}.actor_config ORDER BY actor"
        )
        assert len(rows) == 2, f"boot registered {len(rows)} actor rows, expected 2"
        assert rows[0]["actor"] == "actor_a"
        assert rows[0]["max_concurrent"] == 2
        assert rows[0]["queue"] == "default"
        assert rows[1]["actor"] == "actor_b"
        assert rows[1]["max_concurrent"] is None
        assert rows[1]["queue"] == "default"
    finally:
        await conn.close()

    await _cleanup_schema(pg_dsn)


# ── Drift refusal (default) ─────────────────────────────────────


@pytest.mark.asyncio
async def test_metadata_drift_refuses_start(pg_dsn: str) -> None:
    """Metadata drift still refuses startup.

    Metadata is the remaining structural field - no operator surface can
    move it, so any mismatch is a bug. The queue assignment is not the
    oracle here: it is operator-owned once a row exists (moved by
    `taskq actor-config move-queue`) and a differing literal boots with a
    warning instead - see test_capacity_drift_does_not_block_start and
    tests/test_actor_queue_move.py for that contract.
    """
    await _prepare_schema(pg_dsn)

    @actor(name="X", metadata={"team": "platform"})  # type: ignore[call-overload] # Why: test-only stub.
    async def actor_x(payload: _Payload) -> None: ...

    registry: Mapping[str, ActorRef[Any, Any]] = {
        "X": actor_x,  # type: ignore[dict-item] # Why: registry holds heterogeneous ActorRef types.
    }

    settings = _settings(pg_dsn)

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f"INSERT INTO {_SCHEMA_LABEL}.actor_config (actor, max_concurrent, queue, metadata) "
            "VALUES ('X', 5, 'default', '{\"team\": \"ops\"}'::jsonb)"
        )
    finally:
        await conn.close()

    with pytest.raises(ActorConfigDriftList) as exc_info:
        await _main(settings, actor_registry=registry)

    drift_list = exc_info.value
    assert len(drift_list.drifts) == 1
    assert drift_list.drifts[0].actor == "X"
    assert drift_list.drifts[0].field == "metadata"
    assert drift_list.drifts[0].registered == {"team": "platform"}
    assert drift_list.drifts[0].stored == {"team": "ops"}

    conn = await asyncpg.connect(pg_dsn)
    try:
        row = await conn.fetchrow(
            f"SELECT queue FROM {_SCHEMA_LABEL}.actor_config WHERE actor = 'X'"
        )
        assert row is not None
        assert row["queue"] == "default"
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_capacity_drift_does_not_block_start(pg_dsn: str) -> None:
    """max_concurrent divergence never raises and never blocks startup.

    Registers max_concurrent=3 against a stored row of 5; _main must run
    past config sync without raising, and the stored 5 must survive.
    """
    await _prepare_schema(pg_dsn)

    @actor(name="X", max_concurrent=3)  # type: ignore[call-overload] # Why: test-only stub.
    async def actor_x(payload: _Payload) -> None: ...

    registry: Mapping[str, ActorRef[Any, Any]] = {
        "X": actor_x,  # type: ignore[dict-item] # Why: registry holds heterogeneous ActorRef types.
    }

    settings = _settings(pg_dsn)

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f"INSERT INTO {_SCHEMA_LABEL}.actor_config (actor, max_concurrent, queue, metadata) "
            "VALUES ('X', 5, 'default', '{}'::jsonb)"
        )
    finally:
        await conn.close()

    await _run_and_cancel(lambda: _main(settings, actor_registry=registry), sleep=2.0)

    conn = await asyncpg.connect(pg_dsn)
    try:
        row = await conn.fetchrow(
            f"SELECT max_concurrent FROM {_SCHEMA_LABEL}.actor_config WHERE actor = 'X'"
        )
        assert row is not None
        assert row["max_concurrent"] == 5, "stored capacity must survive a differing literal"
    finally:
        await conn.close()

    await _cleanup_schema(pg_dsn)


# ── Drift force overwrite (force=True) ──────────────────────────


@pytest.mark.asyncio
async def test_drift_force_overwrites_metadata_but_not_queue(pg_dsn: str) -> None:
    """force=True overwrites metadata drift but leaves the queue assignment
    and capacity (max_concurrent) untouched - neither was ever gated by
    force, and a force-boot rewriting the assignment from a stale literal
    is exactly the move-undo hazard the UPSERT's conflict clause forecloses.
    """
    await _prepare_schema(pg_dsn)

    @actor(name="X", queue="critical", max_concurrent=3, metadata={"team": "platform"})  # type: ignore[call-overload] # Why: test-only stub.
    async def actor_x(payload: _Payload) -> None: ...

    registry: Mapping[str, ActorRef[Any, Any]] = {
        "X": actor_x,  # type: ignore[dict-item] # Why: registry holds heterogeneous ActorRef types.
    }

    settings = _settings(pg_dsn, force_update_actor_config="true")

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f"INSERT INTO {_SCHEMA_LABEL}.actor_config (actor, max_concurrent, queue, metadata) "
            "VALUES ('X', 5, 'default', '{\"team\": \"ops\"}'::jsonb)"
        )
    finally:
        await conn.close()

    await _run_and_cancel(lambda: _main(settings, actor_registry=registry), sleep=2.0)

    conn = await asyncpg.connect(pg_dsn)
    try:
        row = await conn.fetchrow(
            f"SELECT max_concurrent, queue, metadata FROM {_SCHEMA_LABEL}.actor_config "
            "WHERE actor = 'X'"
        )
        assert row is not None
        assert row["queue"] == "default", "force=True must not overwrite the queue assignment"
        assert row["max_concurrent"] == 5, "force=True must not touch capacity fields"
        assert json.loads(row["metadata"]) == {"team": "platform"}, (
            "force=True must overwrite metadata drift"
        )
    finally:
        await conn.close()

    await _cleanup_schema(pg_dsn)


# ── Empty registry ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_empty_registry_starts_cleanly(pg_dsn: str) -> None:
    await _prepare_schema(pg_dsn)

    registry: Mapping[str, ActorRef[Any, Any]] = {}

    settings = _settings(pg_dsn)

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f"INSERT INTO {_SCHEMA_LABEL}.actor_config (actor, max_concurrent, queue, metadata) "
            "VALUES ('legacy', 1, 'default', '{}'::jsonb)"
        )
    finally:
        await conn.close()

    async def _ready() -> bool:
        poll_conn = await asyncpg.connect(pg_dsn)
        try:
            n = await poll_conn.fetchval(f"SELECT count(*) FROM {_SCHEMA_LABEL}.actor_config")
        finally:
            await poll_conn.close()
        return n == 1

    await _run_until_ready(lambda: _main(settings, actor_registry=registry), _ready)

    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            f"SELECT actor, max_concurrent FROM {_SCHEMA_LABEL}.actor_config ORDER BY actor"
        )
        assert len(rows) == 1, f"boot left {len(rows)} actor rows, expected 1 (legacy)"
        assert rows[0]["actor"] == "legacy"
        assert rows[0]["max_concurrent"] == 1
    finally:
        await conn.close()

    await _cleanup_schema(pg_dsn)


# ── Pool provider pre-registered - skip auto-registration ───────────


@pytest.mark.asyncio
async def test_pool_provider_preregistered_skips_registration(pg_dsn: str) -> None:
    """When asyncpg.Pool is already registered, _main must not attempt to
    register it again - ``register_value`` raises ``ValueError`` on a
    duplicate registration, so a clean bootstrap here proves the guard
    at ``if not registry.has_provider(asyncpg.Pool)`` took the skip path."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    settings = _settings_for(pg_dsn, schema)

    registry = ProviderRegistry()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    sentinel_pool = object()
    registry.register_value(asyncpg.Pool, Scope.LOOP, cast(asyncpg.Pool, sentinel_pool))

    await _run_and_cancel(lambda: _main(settings, _registry=registry))

    await _cleanup_schema_for(pg_dsn, schema)


# ── sync_rate_limit_buckets / sync_slots failures - warn and continue ──


@pytest.mark.asyncio
async def test_ratelimit_sync_failures_logged_and_bootstrap_continues(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both ``sync_rate_limit_buckets`` and ``sync_slots`` raising during
    startup are caught, logged as warnings, and do not abort bootstrap."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    settings = _settings_for(pg_dsn, schema)

    async def _raise_buckets(*args: object, **kwargs: object) -> None:
        raise RuntimeError("buckets sync boom")

    async def _raise_slots(*args: object, **kwargs: object) -> None:
        raise RuntimeError("slots sync boom")

    monkeypatch.setattr("taskq.ratelimit.sync_rate_limit_buckets", _raise_buckets)
    monkeypatch.setattr("taskq.ratelimit.sync_slots", _raise_slots)

    with structlog.testing.capture_logs() as captured:
        await _run_and_cancel(lambda: _main(settings))

    events = {e.get("event") for e in captured}
    assert "sync_rate_limit_buckets_failed" in events
    assert "sync_slots_failed" in events

    await _cleanup_schema_for(pg_dsn, schema)


# ── Clock type guard - non-Clock value registered at process scope ───


@pytest.mark.asyncio
async def test_clock_type_guard_raises_missing_provider(pg_dsn: str) -> None:
    """A pre-registered ``Clock`` provider whose value is not actually a
    ``Clock`` instance trips the defensive type-guard and raises
    ``MissingProvider`` before the TaskGroup starts."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    settings = _settings_for(pg_dsn, schema)

    registry = ProviderRegistry()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.register_value(Clock, Scope.PROCESS, cast(Clock, object()))

    with pytest.raises(MissingProvider) as exc_info:
        await _main(settings, _registry=registry)

    assert exc_info.value.type_name == "Clock"

    await _cleanup_schema_for(pg_dsn, schema)


# ── rate_limit_sync_failure_policy="error" - refuse the boot ────────


async def _assert_refused_boot_left_no_live_state(
    pg_dsn: str,
    schema: str,
    settings: WorkerSettings,
) -> None:
    """A refused boot leaves no worker row, no cron schedule, no health probe.

    The observables a boot produces around the verification gate: a supervisor
    retrying this replica must find nothing registered and nothing listening,
    or the refusal looks like a healthy half-started worker.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        workers = await conn.fetchval(f"SELECT count(*) FROM {schema}.workers")
        schedules = await conn.fetchval(f"SELECT count(*) FROM {schema}.cron_schedules")
    finally:
        await conn.close()
    assert workers == 0, "a refused boot must deregister the worker row it registered"
    assert schedules == 0, "a refused boot must not have reached cron registration"
    assert not await asyncio.to_thread(os.path.exists, settings.health_socket_path), (
        "a refused boot must not have started the health server"
    )


def _boom(message: str) -> Callable[..., Awaitable[None]]:
    async def _raise(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError(message)

    return _raise


def _cron_spec(actor: str) -> CronScheduleSpec:
    return CronScheduleSpec(actor=actor, cron_expr="0 0 * * *", timezone="UTC")


@pytest.mark.asyncio
async def test_error_policy_bucket_sync_failure_refuses_boot(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed rate-limit bucket publish refuses the boot under "error".

    The worker's limiters would never be discoverable/spendable from PG, so
    the refusal carries the original exception on ``__cause__`` for the
    supervisor's log instead of booting a replica whose limits are unusable.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(pg_dsn, schema, rate_limit_sync_failure_policy="error")
    monkeypatch.setattr("taskq.ratelimit.sync_rate_limit_buckets", _boom("buckets sync boom"))

    with pytest.raises(RateLimitSynchronizationError) as raised:
        await _main(settings, _cron_registry=[_cron_spec("refused_bucket_sync")])

    cause = raised.value.__cause__
    assert isinstance(cause, RuntimeError)
    assert "buckets sync boom" in str(cause)
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_error_policy_slot_sync_failure_refuses_boot(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed slot reconcile refuses the boot under "error" - the buckets
    the reservations acquire from may not exist, and every acquire would deny."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(pg_dsn, schema, rate_limit_sync_failure_policy="error")
    monkeypatch.setattr("taskq.ratelimit.sync_slots", _boom("slots sync boom"))

    with pytest.raises(RateLimitSynchronizationError) as raised:
        await _main(settings)

    cause = raised.value.__cause__
    assert isinstance(cause, RuntimeError)
    assert "slots sync boom" in str(cause)
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_error_policy_slot_materialisation_failure_refuses_boot(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reservation whose rows cannot be materialised refuses the boot.

    This refusal happens after ``register_worker``, so it also pins the
    deterministic teardown: the exit-stack callback deregisters the worker row
    while the pools are still open.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    bucket = f"res_{new_base62()}".lower()
    registry = RateLimitRegistry()
    registry.register(ConcurrencyReservation(name=bucket, slots=1, lease=30.0, schema=schema))
    settings = _settings_for(pg_dsn, schema, rate_limit_sync_failure_policy="error")

    async def _raise_ensure_slots(
        self: ConcurrencyReservation, pool: object, **_kwargs: object
    ) -> None:
        raise RuntimeError("ensure_slots boom")

    monkeypatch.setattr(ConcurrencyReservation, "ensure_slots", _raise_ensure_slots)

    with pytest.raises(RateLimitSynchronizationError) as raised:
        await _main(
            settings,
            rate_limit_registry=registry,
            _cron_registry=[_cron_spec("refused_ensure_slots")],
        )

    cause = raised.value.__cause__
    assert isinstance(cause, RuntimeError)
    assert "ensure_slots boom" in str(cause)
    assert bucket in str(raised.value)
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_error_policy_deregistration_failure_does_not_mask_the_refusal(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cleanup failure is reported without replacing the boot refusal.

    The supervisor must still receive the synchronization error and its exact
    cause; the stale-worker sweep, not a changed exception contract, is the
    backstop when the best-effort deregistration itself cannot complete.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    try:
        registry = RateLimitRegistry()
        registry.register(
            ConcurrencyReservation(
                name=f"res_{new_base62()}".lower(), slots=1, lease=30.0, schema=schema
            )
        )
        settings = _settings_for(pg_dsn, schema, rate_limit_sync_failure_policy="error")
        ensure_failure = RuntimeError("ensure_slots boom")

        async def _raise_ensure_slots(
            self: ConcurrencyReservation, pool: object, **_kwargs: object
        ) -> None:
            raise ensure_failure

        async def _raise_deregister(*_args: object, **_kwargs: object) -> None:
            raise RuntimeError("deregister boom")

        monkeypatch.setattr(ConcurrencyReservation, "ensure_slots", _raise_ensure_slots)
        monkeypatch.setattr("taskq.worker.run.deregister_worker", _raise_deregister)

        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(RateLimitSynchronizationError) as raised,
        ):
            await _main(settings, rate_limit_registry=registry)

        assert raised.value.__cause__ is ensure_failure
        assert any(
            event.get("event") == "deregister_worker_failed_in_boot_backstop" for event in captured
        )
        conn = await asyncpg.connect(pg_dsn)
        try:
            workers = await conn.fetchval(f"SELECT count(*) FROM {schema}.workers")
        finally:
            await conn.close()
        assert workers == 1, "the fixture must prove deregistration really failed"
    finally:
        await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_error_policy_unusable_slot_shape_refuses_boot(
    pg_dsn: str,
) -> None:
    """A bucket whose stored rows cannot serve its cap refuses the boot.

    A negative slot index survives every reconcile, so it is the shape only
    the verifier catches; the refusal chains the verifier's own error, whose
    per-bucket detail names the desired, usable, and conflicting counts.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    bucket = f"res_{new_base62()}".lower()
    registry = RateLimitRegistry()
    registry.register(ConcurrencyReservation(name=bucket, slots=2, lease=30.0, schema=schema))
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f"INSERT INTO {schema}.reservation_slots (bucket_name, slot_index) VALUES ($1, -1)",
            bucket,
        )
    finally:
        await conn.close()
    settings = _settings_for(pg_dsn, schema, rate_limit_sync_failure_policy="error")

    with pytest.raises(RateLimitSynchronizationError) as raised:
        await _main(
            settings,
            rate_limit_registry=registry,
            _cron_registry=[_cron_spec("refused_slot_shape")],
        )

    cause = raised.value.__cause__
    assert isinstance(cause, ReservationSlotShapeError)
    assert cause.violations == (
        ReservationSlotShapeViolation(
            bucket_name=bucket, desired_slots=2, usable_slots=2, conflicting_slots=1
        ),
    )
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_error_policy_boots_a_bucket_left_by_a_rolling_shrink(pg_dsn: str) -> None:
    """A held, draining excess row from a live shrink must not fail boot.

    That is the healthy state a rolling deploy shrinks into: the holder keeps
    its slot until it finishes, and a version that treats the bucket's row
    count as its cap would crash-loop every replica through the roll.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    bucket = f"res_{new_base62()}".lower()
    registry = RateLimitRegistry()
    registry.register(ConcurrencyReservation(name=bucket, slots=2, lease=30.0, schema=schema))
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f"INSERT INTO {schema}.reservation_slots "
            "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
            "lease_expires_at, draining) "
            "VALUES ($1, 0, NULL, NULL, NULL, NULL, false), "
            "       ($1, 1, NULL, NULL, NULL, NULL, false), "
            "       ($1, 2, $2, $3, now(), now() + interval '1 hour', true)",
            bucket,
            new_uuid(),
            new_uuid(),
        )
    finally:
        await conn.close()
    settings = _settings_for(pg_dsn, schema, rate_limit_sync_failure_policy="error")

    async def _booted() -> bool:
        # The health server binds its unix socket last, after the shape gate,
        # cron registration and signal installation, so the file appearing is
        # the whole boot passed (and it is the same observable the refusal
        # tests assert stays absent).
        return await asyncio.to_thread(os.path.exists, settings.health_socket_path)

    await _run_until_ready(
        lambda: _main(
            settings,
            rate_limit_registry=registry,
            _cron_registry=[_cron_spec("shrink_actor")],
        ),
        _booted,
    )

    conn = await asyncpg.connect(pg_dsn)
    try:
        schedules = await conn.fetchval(
            f"SELECT count(*) FROM {schema}.cron_schedules WHERE actor = 'shrink_actor'"
        )
        rows = await conn.fetch(
            f"SELECT slot_index, draining FROM {schema}.reservation_slots "
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    finally:
        await conn.close()

    assert schedules == 1, "the boot must pass the shape gate and reach cron registration"
    assert [(row["slot_index"], row["draining"]) for row in rows] == [
        (0, False),
        (1, False),
        (2, True),
    ], "the shrink's held excess row must survive the boot untouched"
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_error_policy_reconciles_a_workflow_reservation_before_verifying_it(
    pg_dsn: str,
) -> None:
    """A workflow bucket's stale excess row is reconciled before the shape gate.

    Workflow reservations join the boot set after the first slot-sync pass. A
    non-draining excess row left by the old, larger declaration must therefore
    be removed by the reconcile paired with verification, not refuse a healthy
    rolling shrink before the worker starts.
    """
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    try:
        bucket = f"res_{new_base62()}".lower()
        previous = ConcurrencyReservation(name=bucket, slots=3, lease=30.0, schema=schema)
        conn = await asyncpg.connect(pg_dsn)
        try:
            await previous.ensure_slots_on(conn)
        finally:
            await conn.close()

        declared = ConcurrencyReservation(name=bucket, slots=2, lease=30.0)
        app = WorkflowApp()

        @app.actor(reservations=[declared])
        async def workflow_guard(ctx: StepContext, payload: _Payload) -> None: ...

        @app.workflow(f"strict_boot_{bucket}")
        def strict_boot_flow() -> Promise[object]:
            return build(step(workflow_guard, _Payload(x=1), key="guarded"))

        settings = _settings_for(pg_dsn, schema, rate_limit_sync_failure_policy="error")

        async def _booted() -> bool:
            return await asyncio.to_thread(os.path.exists, settings.health_socket_path)

        await _run_until_ready(
            lambda: _main(
                settings,
                actor_registry={},
                _cron_registry=[_cron_spec("workflow_shrink_actor")],
            ),
            _booted,
        )

        conn = await asyncpg.connect(pg_dsn)
        try:
            indices = await conn.fetch(
                f"SELECT slot_index FROM {schema}.reservation_slots "
                "WHERE bucket_name = $1 ORDER BY slot_index",
                bucket,
            )
            schedules = await conn.fetchval(
                f"SELECT count(*) FROM {schema}.cron_schedules "
                "WHERE actor = 'workflow_shrink_actor'"
            )
        finally:
            await conn.close()

        assert [row["slot_index"] for row in indices] == [0, 1]
        assert schedules == 1
        assert declared.schema == "taskq", "boot must rebind a copy, not mutate the declaration"
    finally:
        await _cleanup_schema_for(pg_dsn, schema)


# ── ensure_slots failure during reservation sync - warn and continue ──


@pytest.mark.asyncio
@pytest.mark.load_sensitive
async def test_ensure_slots_failure_logged_and_bootstrap_continues(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reservation's ``ensure_slots`` raising is caught, logged as a
    warning (with ``bucket_name``), and does not abort bootstrap."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    reservation_name = f"res_{new_base62()}".lower()
    reservation = ConcurrencyReservation(name=reservation_name, slots=1, lease=30.0, schema=schema)
    rl_registry.register(reservation)

    @actor(name="ensure_slots_actor")  # type: ignore[call-overload] # Why: test-only stub.
    async def ensure_slots_actor(payload: _Payload) -> None: ...

    registry: Mapping[str, ActorRef[Any, Any]] = {
        "ensure_slots_actor": ensure_slots_actor,  # type: ignore[dict-item]
    }

    settings = _settings_for(pg_dsn, schema)

    async def _raise_ensure_slots(
        self: ConcurrencyReservation, pool: object, **_kwargs: object
    ) -> None:
        raise RuntimeError("ensure_slots boom")

    monkeypatch.setattr(ConcurrencyReservation, "ensure_slots", _raise_ensure_slots)

    async def _run() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await _main(settings, actor_registry=registry)

    try:
        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(_run())
            # Poll for the expected log instead of a fixed sleep - under a
            # loaded container, bootstrap may need more than a fixed window
            # to reach the ensure_slots loop.
            deadline = asyncio.get_running_loop().time() + 30.0
            while asyncio.get_running_loop().time() < deadline:
                if any(e.get("event") == "ensure_slots_failed" for e in captured):
                    break
                if task.done():
                    break
                await asyncio.sleep(0.05)
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
    finally:
        rl_registry._reservations.pop(reservation_name, None)  # pyright: ignore[reportPrivateUsage]

    matches = [e for e in captured if e.get("event") == "ensure_slots_failed"]
    assert len(matches) >= 1
    assert matches[0]["bucket_name"] == reservation_name

    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
@pytest.mark.load_sensitive
async def test_cancelling_main_terminates_the_worker(pg_dsn: str) -> None:
    """Cancelling ``_main`` from outside must terminate the worker.

    A parent task cancelling the worker (the embedding pattern every
    ``_run_and_cancel`` caller in this file models) delivers its
    CancelledError while ``_main`` is parked on the shutdown event, before
    any sibling has a reason to be exiting. Siblings that absorb
    cancellation by design (the consumer's cooperative job-cancel, loops
    parking under ``suppress``) re-check
    ``while not shutdown_event.is_set()`` and park again while the event is
    clear: the group's exit then waits forever, the worker never
    terminates, and the shutdown watchdog is never disarmed. ``_main`` now
    raises the shutdown flag on the way out of that park so every sibling
    observes a shutdown in progress, drains, and exits; this pin holds the
    exit to a bounded window on the real backend.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    settings = _settings_for(pg_dsn, schema)

    async def _run() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await _main(settings)

    task = asyncio.create_task(_run())
    # The cancel must land on a parked, fully-booted worker — the pre-cancel
    # state the pin is about. Poll the boot registration (the workers row)
    # instead of a fixed sleep: the fixed 4s window expired before the boot
    # finished under a loaded box, cancelling mid-bootstrap and failing on a
    # path this pin never meant to exercise (the boot-race class — see
    # _run_until_ready).
    poll_conn = await asyncpg.connect(pg_dsn)
    try:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _BOOT_POLL_TIMEOUT
        while loop.time() < deadline:
            registered = await poll_conn.fetchval(f"SELECT count(*) FROM {schema}.workers")
            if registered:
                break
            if task.done():
                break
            await asyncio.sleep(0.05)
    finally:
        await poll_conn.close()
    task.cancel()
    # A drained exit is seconds of work. The bound must not await the task:
    # a worker absorbing its cancellation is exactly the regression this
    # pin exists for, and waiting on it would hang the lane the same way
    # the bug hangs a deploy. ``asyncio.wait`` returns at the deadline and
    # the assert turns the hang into a failure.
    done, _pending = await asyncio.wait({task}, timeout=60.0)
    assert done, "cancelling _main left the worker running past the bounded exit window"

    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
@pytest.mark.load_sensitive
async def test_cancelling_main_interrupts_in_flight_jobs_not_phantom_cancels(
    pg_dsn: str,
) -> None:
    """Cancelling ``_main`` mid-job releases the job as interrupted.

    The bare cancel of ``_main`` never runs ``orchestrate_shutdown`` (the
    orchestrator is reachable only from the signal and drain paths), so
    before the fix the consumers' teardown cancellations read origin-less
    registry entries and fell through to ``mark_cancelled``: the job landed
    status='cancelled' with ``cancel_phase = 0`` and
    ``cancel_requested_at = NULL``, a phantom operator cancel that spent an
    attempt and wrote an ``outcome='cancelled'`` attempt row. A bare cancel
    of the worker task is the supervisor tearing the process down, the same
    external event a SIGTERM delivers, so it stamps the SHUTDOWN origin and
    lands the exact shape the signal path produces: pending again,
    ``interrupt_count`` bumped, no attempt row, no cancel write.
    """
    from taskq.testing.pg import create_pending_job

    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    job_running = asyncio.Event()

    class _CrashPayload(BaseModel):
        key: str

    @actor(name="test_actor", max_concurrent=1)  # type: ignore[call-overload] # Why: test-only stub; ActorHandler protocol with *args/**kwargs is stricter than runtime.
    async def test_actor(payload: _CrashPayload) -> None:
        del payload
        job_running.set()
        await asyncio.sleep(3600)

    conn = await asyncpg.connect(pg_dsn)
    try:
        job_id = await create_pending_job(conn, schema)
    finally:
        await conn.close()

    settings = _settings_for(pg_dsn, schema)

    async def _run() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await _main(settings, actor_registry={"test_actor": test_actor})

    task = asyncio.create_task(_run())
    # Bounded: the job must actually be running before the cancel, the
    # pre-cancel state the pin is about.
    try:
        await asyncio.wait_for(job_running.wait(), timeout=30.0)
    except TimeoutError:
        await task
        raise
    task.cancel()
    done, _pending = await asyncio.wait({task}, timeout=60.0)
    assert done, "cancelling _main left the worker running past the bounded exit window"

    conn = await asyncpg.connect(pg_dsn)
    try:
        row = await conn.fetchrow(
            f"SELECT status::text AS status, cancel_phase, cancel_requested_at, "
            f"interrupt_count FROM {schema}.jobs WHERE id = $1",
            job_id,
        )
        attempts = await conn.fetch(
            f"SELECT outcome::text AS outcome FROM {schema}.job_attempts WHERE job_id = $1",
            job_id,
        )
    finally:
        await conn.close()

    assert row is not None, "the job row vanished"
    assert row["status"] == "pending", (
        f"a bare cancel of _main must leave the job recoverable as an "
        f"interruption (pending), got {row['status']!r}"
    )
    assert row["cancel_phase"] == 0 and row["cancel_requested_at"] is None, (
        "no operator issued a cancel: the row must not carry a cancel "
        "request it would take a database autopsy to disprove"
    )
    assert row["interrupt_count"] >= 1, (
        "the interruption must be counted on the row, the honest record of "
        "what happened to this attempt"
    )
    assert attempts == [], (
        f"a phantom cancel spends an attempt; the interrupt release writes "
        f"no attempt row, got {[dict(a) for a in attempts]}"
    )

    await _cleanup_schema_for(pg_dsn, schema)


# ── Cron registry auto-registration ──────────────────────────────────


@pytest.mark.asyncio
async def test_cron_registry_creates_schedule_with_metadata(pg_dsn: str) -> None:
    """A ``CronScheduleSpec`` with ``name`` and ``static_payload`` set is
    registered via ``backend.create_schedule``; the row's ``name`` column
    carries the schedule name and the metadata jsonb carries the static payload."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    settings = _settings_for(pg_dsn, schema)

    spec = CronScheduleSpec(
        actor="cron_actor_a",
        cron_expr="0 0 * * *",
        timezone="UTC",
        static_payload={"x": 1},
        name="nightly-a",
    )

    await _run_and_cancel(lambda: _main(settings, _cron_registry=[spec]))

    conn = await asyncpg.connect(pg_dsn)
    try:
        row = await conn.fetchrow(
            f"SELECT actor, cron_expr, name, metadata FROM {schema}.cron_schedules WHERE actor = 'cron_actor_a'"
        )
        assert row is not None
        assert row["cron_expr"] == "0 0 * * *"
        assert row["name"] == "nightly-a"
        metadata = (
            json.loads(row["metadata"]) if isinstance(row["metadata"], str) else row["metadata"]
        )
        assert metadata["static_payload"] == {"x": 1}
    finally:
        await conn.close()

    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_cron_registry_duplicate_skipped_on_unique_violation(pg_dsn: str) -> None:
    """Registering the same cron spec twice: the second pass hits
    ``UniqueViolationError`` on the actor UNIQUE constraint, is logged at
    debug level, and does not raise or duplicate the row."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)

    settings = _settings_for(pg_dsn, schema)

    spec = CronScheduleSpec(
        actor="cron_actor_b",
        cron_expr="*/5 * * * *",
        timezone="UTC",
    )

    await _run_and_cancel(lambda: _main(settings, _cron_registry=[spec]))
    await _run_and_cancel(lambda: _main(settings, _cron_registry=[spec]))

    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            f"SELECT actor FROM {schema}.cron_schedules WHERE actor = 'cron_actor_b'"
        )
        assert len(rows) == 1
    finally:
        await conn.close()

    await _cleanup_schema_for(pg_dsn, schema)
