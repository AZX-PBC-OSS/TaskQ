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
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._di import ProviderRegistry, Scope
from taskq._ids import new_base62, new_uuid
from taskq.actor import ActorRef, actor
from taskq.auth import (
    PgCredential,
    ReloadSchedule,
    build_worker_connections,
    make_dedicated_conn_factory,
    make_pg_pool_factory,
    reload_schedule_of,
)
from taskq.backend.clock import Clock
from taskq.connections import WorkerConnections, with_connection_init
from taskq.cron import CronScheduleSpec
from taskq.exceptions import (
    ActorConfigDriftList,
    ActorQueueAssignmentDriftError,
    ActorQueueCoverageError,
    MissingProvider,
    RateLimitSynchronizationError,
    ReservationSlotShapeError,
    ReservationSlotShapeViolation,
)
from taskq.migrate import apply_pending
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.registry import registry as rl_registry
from taskq.ratelimit.reservation import ConcurrencyReservation, sync_slots
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.health import unique_health_sock_path
from taskq.worker._bootstrap import _worker_reload_schedule
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.run import _main

if TYPE_CHECKING:
    from taskq.workflows import WorkflowApp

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


# ── actor_queue_coverage_policy="error" - refuse the boot ──────────


def _registry_for(*, name: str, queue: str) -> Mapping[str, ActorRef[Any, Any]]:
    """A one-actor registry whose declaration names *queue*."""

    @actor(name=name, queue=queue)  # type: ignore[call-overload] # Why: test-only stub.
    async def _handler(payload: _Payload) -> None: ...

    return {name: _handler}


async def _seed_stored_assignment(pg_dsn: str, schema: str, actor: str, queue: str) -> None:
    """Seed an ``actor_config`` row whose stored queue routes *actor*."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # Why: schema is a test-generated identifier.
            actor,
            queue,
        )
    finally:
        await conn.close()


async def _stored_assignments(pg_dsn: str, schema: str) -> dict[str, str]:
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            f'SELECT actor, queue FROM "{schema}".actor_config ORDER BY actor'  # Why: schema is a test-generated identifier.
        )
    finally:
        await conn.close()
    return {row["actor"]: row["queue"] for row in rows}


async def _actor_config_snapshot(pg_dsn: str, schema: str) -> list[dict[str, object]]:
    """Every stored actor-config value, for refused-boot no-write assertions."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(
            f'SELECT * FROM "{schema}".actor_config ORDER BY actor'  # Why: schema is a test-generated identifier.
        )
    finally:
        await conn.close()
    return [dict(row) for row in rows]


@pytest.mark.asyncio
@pytest.mark.parametrize("with_registry", [False, True])
async def test_coverage_error_policy_refuses_boot_on_empty_queues(
    pg_dsn: str, with_registry: bool
) -> None:
    """A worker consuming nothing can never dispatch the work it serves.

    Under ``"error"`` that is a refusal with or without a vanilla actor
    registry: a pure-workflow boot strands its cohorts exactly the same way,
    so the empty-queues guard must not be gated on the registry being
    present.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(pg_dsn, schema, queues="", actor_queue_coverage_policy="error")
    registry = (
        _registry_for(name="coverage_empty_queues", queue="default") if with_registry else None
    )

    with pytest.raises(ActorQueueCoverageError) as raised:
        await _main(
            settings,
            actor_registry=registry,
            _cron_registry=[_cron_spec("coverage_empty_queues")],
        )

    message = str(raised.value)
    assert "TASKQ_QUEUES" in message, "the refusal must name the empty setting"
    assert "TASKQ_ACTOR_QUEUE_COVERAGE_POLICY" in message, (
        "the refusal must name the policy that ordered it"
    )
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_coverage_error_policy_refuses_first_boot_unconsumed_literal(
    pg_dsn: str,
) -> None:
    """First boot (no stored row): the declared literal is the effective queue."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(pg_dsn, schema, queues="default", actor_queue_coverage_policy="error")

    with pytest.raises(ActorQueueCoverageError) as raised:
        await _main(
            settings,
            actor_registry=_registry_for(name="unserved_literal_actor", queue="reports"),
            _cron_registry=[_cron_spec("unserved_literal_actor")],
        )

    message = str(raised.value)
    assert "unserved_literal_actor -> reports" in message, message
    assert "['default']" in message, "the refusal must name the worker's consumed set"
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    assert await _stored_assignments(pg_dsn, schema) == {}, (
        "the refusal must land before the first sync seeds the row"
    )
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_coverage_error_policy_refuses_stored_assignment_off_the_consumed_set(
    pg_dsn: str,
) -> None:
    """The stored assignment wins over the literal, so a moved actor is judged
    on where its work actually routes."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    await _seed_stored_assignment(pg_dsn, schema, "moved_actor", "reports")
    settings = _settings_for(pg_dsn, schema, queues="default", actor_queue_coverage_policy="error")

    with pytest.raises(ActorQueueCoverageError) as raised:
        await _main(
            settings,
            # The literal names the consumed queue; only the stored row shows
            # the actor's work now routes to an unconsumed one.
            actor_registry=_registry_for(name="moved_actor", queue="default"),
            _cron_registry=[_cron_spec("moved_actor")],
        )

    assert "moved_actor -> reports" in str(raised.value), str(raised.value)
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    assert await _stored_assignments(pg_dsn, schema) == {"moved_actor": "reports"}, (
        "the refusal must leave the operator-owned assignment untouched"
    )
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_coverage_error_policy_admits_a_stored_assignment_into_a_consumed_queue(
    pg_dsn: str,
) -> None:
    """The healthy rolling-deploy window of a move: literal and stored disagree,
    but the stored assignment routes into a queue this worker consumes."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    await _seed_stored_assignment(pg_dsn, schema, "rolling_deploy_actor", "default")
    settings = _settings_for(pg_dsn, schema, queues="default", actor_queue_coverage_policy="error")

    async def _booted() -> bool:
        return await asyncio.to_thread(os.path.exists, settings.health_socket_path)

    await _run_until_ready(
        lambda: _main(
            settings,
            actor_registry=_registry_for(name="rolling_deploy_actor", queue="legacy_queue"),
            _cron_registry=[_cron_spec("rolling_deploy_actor")],
        ),
        _booted,
    )

    assert await _stored_assignments(pg_dsn, schema) == {"rolling_deploy_actor": "default"}, (
        "the boot must preserve the stored assignment its coverage check trusted"
    )
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_coverage_error_policy_boots_alongside_queues_strict(pg_dsn: str) -> None:
    """Both fail-closed knobs together: a routing-correct topology boots."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(
        pg_dsn,
        schema,
        queues="default",
        queues_strict="true",
        actor_queue_coverage_policy="error",
    )

    async def _booted() -> bool:
        return await asyncio.to_thread(os.path.exists, settings.health_socket_path)

    await _run_until_ready(
        lambda: _main(
            settings,
            actor_registry=_registry_for(name="strict_route_actor", queue="default"),
            _cron_registry=[_cron_spec("strict_route_actor")],
        ),
        _booted,
    )

    assert await _stored_assignments(pg_dsn, schema) == {"strict_route_actor": "default"}
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_coverage_error_policy_refuses_unconsumed_workflow_cohort(
    pg_dsn: str,
) -> None:
    """A projected workflow cohort's queue is an inherited default, so a cohort
    outside the consumed set strands its rows silently; the coverage refusal
    judges it with the vanilla actors, before the cohort sync writes."""
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(pg_dsn, schema, queues="etl", actor_queue_coverage_policy="error")

    app = WorkflowApp()

    async def _body(ctx: StepContext, payload: _Payload) -> None: ...

    @app.workflow("unserved_cohort_flow")
    def _flow() -> Promise[object]:
        return build(
            step(_body, _Payload(x=1), key="step", actor="wf_unserved_cohort", queue="reports")
        )

    with pytest.raises(ActorQueueCoverageError) as raised:
        await _main(
            settings, actor_registry=None, _cron_registry=[_cron_spec("wf_unserved_cohort")]
        )

    assert "wf_unserved_cohort -> reports" in str(raised.value), str(raised.value)
    assert "['etl']" in str(raised.value)
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy_overrides,expected_error,policy_setting",
    [
        (
            {"actor_queue_coverage_policy": "error"},
            ActorQueueCoverageError,
            "TASKQ_ACTOR_QUEUE_COVERAGE_POLICY",
        ),
        (
            {"actor_queue_drift_policy": "error"},
            ActorQueueAssignmentDriftError,
            "TASKQ_ACTOR_QUEUE_DRIFT_POLICY",
        ),
        (
            {"actor_queue_coverage_policy": "error", "actor_queue_drift_policy": "error"},
            ActorQueueCoverageError,
            "TASKQ_ACTOR_QUEUE_COVERAGE_POLICY",
        ),
    ],
    ids=["coverage", "drift", "both_policies_coverage_first"],
)
async def test_actor_queue_policies_fail_closed_on_an_unreadable_snapshot(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    policy_overrides: dict[str, str],
    expected_error: type[ActorQueueCoverageError] | type[ActorQueueAssignmentDriftError],
    policy_setting: str,
) -> None:
    """An unreadable assignment snapshot must not silently degrade to literals.

    The failing read keeps the underlying exception on ``__cause__``, and with
    both policies at ``"error"`` the coverage refusal wins because its guard
    is judged first.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(pg_dsn, schema, **policy_overrides)
    read_failure = RuntimeError("actor_config read boom")

    async def _raise_read(*_args: object, **_kwargs: object) -> dict[str, str]:
        raise read_failure

    monkeypatch.setattr("taskq.worker._bootstrap.read_stored_queue_assignments", _raise_read)

    with pytest.raises(expected_error) as raised:
        await _main(
            settings,
            actor_registry=_registry_for(name="unreadable_snapshot_actor", queue="default"),
            _cron_registry=[_cron_spec("unreadable_snapshot_actor")],
        )

    assert raised.value.__cause__ is read_failure
    assert policy_setting in str(raised.value)
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_actor_queue_snapshot_query_is_bounded_by_the_boot_budget(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stalled assignment query refuses at the configured boot deadline.

    Pool checkout has its own driver timeout, but a caller-supplied pool need
    not bound SQL execution. The outer bootstrap bound must cover the query.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(
        pg_dsn,
        schema,
        dispatcher_command_timeout="1.0",
        actor_queue_coverage_policy="error",
    )
    read_started = asyncio.Event()

    async def _stall_read(*_args: object, **_kwargs: object) -> dict[str, str]:
        read_started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr("taskq.worker._bootstrap.read_stored_queue_assignments", _stall_read)

    try:
        with pytest.raises(ActorQueueCoverageError) as raised:
            await asyncio.wait_for(
                _main(
                    settings,
                    actor_registry=_registry_for(name="stalled_snapshot_actor", queue="default"),
                ),
                timeout=_BOOT_POLL_TIMEOUT,
            )

        assert read_started.is_set()
        assert isinstance(raised.value.__cause__, TimeoutError)
        await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    finally:
        await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure_mode,expected_error_marker",
    [
        ("raise", "actor_config read boom"),
        ("stall", "TimeoutError"),
    ],
    ids=["read_error", "read_timeout"],
)
async def test_unreadable_snapshot_warns_and_falls_back_to_literals_under_default_warn_policy(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    failure_mode: str,
    expected_error_marker: str,
) -> None:
    """Under default ``"warn"`` policies, a failed or stalled assignment read
    must log ``stored-queue-assignments-unreadable``, stay bounded by
    ``dispatcher_command_timeout``, fall back to declaration literals, and let
    the worker boot cleanly."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    # Seed the stored assignment on a consumed queue while declaring the actor
    # on an unconsumed queue: falling back to literals flips coverage to warn
    # on "reports", proving the fallback actually took effect.
    await _seed_stored_assignment(pg_dsn, schema, "fallback_actor", "default")
    settings = _settings_for(
        pg_dsn,
        schema,
        queues="default",
        dispatcher_command_timeout="1.0",
    )
    read_started = asyncio.Event()

    async def _failing_read(*_args: object, **_kwargs: object) -> dict[str, str]:
        read_started.set()
        if failure_mode == "raise":
            raise RuntimeError("actor_config read boom")
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr("taskq.worker._bootstrap.read_stored_queue_assignments", _failing_read)

    try:
        with structlog.testing.capture_logs() as captured:
            code = await asyncio.wait_for(
                _main(
                    settings,
                    actor_registry=_registry_for(name="fallback_actor", queue="reports"),
                    until_idle=True,
                    idle_settle_window=0.0,
                    idle_poll_interval=0.1,
                    idle_max_runtime=5.0,
                ),
                timeout=_BOOT_POLL_TIMEOUT,
            )

        assert code == 0
        assert read_started.is_set()
        unreadable = [
            entry
            for entry in captured
            if entry.get("event") == "stored-queue-assignments-unreadable"
        ]
        assert len(unreadable) == 1, captured
        assert unreadable[0]["log_level"] == "warning"
        assert expected_error_marker in str(unreadable[0].get("error", "")), unreadable[0]

        coverage_warnings = [
            entry for entry in captured if entry.get("event") == "actors-on-unconsumed-queues"
        ]
        assert len(coverage_warnings) == 1, captured
        assert coverage_warnings[0].get("actors") == {"fallback_actor": "reports"}
    finally:
        await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy_name,stored_queue,expected_error,expected_route",
    [
        (
            "actor_queue_coverage_policy",
            None,
            ActorQueueCoverageError,
            "shared_actor -> reports",
        ),
        (
            "actor_queue_drift_policy",
            "default",
            ActorQueueAssignmentDriftError,
            "shared_actor (stored=default, declared=reports)",
        ),
        (
            "actor_queue_drift_policy",
            None,
            ActorQueueAssignmentDriftError,
            "shared_actor (declared=reports, also declared=default)",
        ),
    ],
    ids=["coverage", "drift", "first_boot_declaration_conflict"],
)
async def test_actor_queue_guards_check_a_vanilla_declaration_sharing_a_workflow_actor_name(
    pg_dsn: str,
    policy_name: str,
    stored_queue: str | None,
    expected_error: type[ActorQueueCoverageError] | type[ActorQueueAssignmentDriftError],
    expected_route: str,
) -> None:
    """A same-named workflow cohort must not hide a vanilla queue declaration.

    Both declarations reach separate production sync calls. The shared guard
    must therefore judge both, rather than letting the projected cohort replace
    the vanilla declaration in an actor-keyed intermediate mapping. On a first
    boot with no stored row yet, conflicting declarations are reported as a
    same-boot declaration conflict (prescribing declaration alignment rather
    than ``move-queue`` against a non-existent row).
    """
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    if stored_queue is not None:
        await _seed_stored_assignment(pg_dsn, schema, "shared_actor", stored_queue)
    settings = _settings_for(
        pg_dsn,
        schema,
        queues="default",
        force_update_actor_config="true",
        **{policy_name: "error"},
    )

    app = WorkflowApp()

    async def _body(ctx: StepContext, payload: _Payload) -> None: ...

    @app.workflow(f"shared_actor_{policy_name}_{stored_queue or 'first_boot'}")
    def _flow() -> Promise[object]:
        return build(step(_body, _Payload(x=1), key="step", actor="shared_actor", queue="default"))

    try:
        with pytest.raises(expected_error) as raised:
            await _main(
                settings,
                actor_registry=_registry_for(name="shared_actor", queue="reports"),
                until_idle=True,
                idle_settle_window=0.0,
                idle_poll_interval=0.1,
                idle_max_runtime=5.0,
            )

        message = str(raised.value)
        assert expected_route in message, message
        if policy_name == "actor_queue_drift_policy" and stored_queue is None:
            assert "stored=" not in message, message
            assert "move-queue" not in message, message
            assert "conflicting queue declarations" in message, message
            assert "Align" in message, message
        elif policy_name == "actor_queue_drift_policy" and stored_queue is not None:
            assert "taskq actor-config move-queue" in message, message
        await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
        expected_stored = {} if stored_queue is None else {"shared_actor": stored_queue}
        assert await _stored_assignments(pg_dsn, schema) == expected_stored
    finally:
        await _cleanup_schema_for(pg_dsn, schema)


# ── actor_queue_drift_policy="error" - refuse the boot ──────────────


@pytest.mark.asyncio
async def test_drift_error_policy_refuses_stored_vs_declared_mismatch(pg_dsn: str) -> None:
    """A declared queue disagreeing with the operator-owned stored assignment
    refuses the boot before any sync write and leaves the row untouched."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    await _seed_stored_assignment(pg_dsn, schema, "stored_drift_actor", "reports")
    settings = _settings_for(pg_dsn, schema, actor_queue_drift_policy="error")

    with pytest.raises(ActorQueueAssignmentDriftError) as raised:
        await _main(
            settings,
            actor_registry=_registry_for(name="stored_drift_actor", queue="default"),
            _cron_registry=[_cron_spec("stored_drift_actor")],
        )

    message = str(raised.value)
    assert "stored_drift_actor (stored=reports, declared=default)" in message, message
    assert "taskq actor-config move-queue" in message, "the remediation must be named"
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    assert await _stored_assignments(pg_dsn, schema) == {"stored_drift_actor": "reports"}, (
        "the refusal must leave the stored assignment untouched"
    )
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_drift_error_policy_aggregates_vanilla_and_workflow_drift(pg_dsn: str) -> None:
    """One aggregated, deterministically sorted refusal covers vanilla actors
    and projected workflow cohorts alike; a missing row is not drift."""
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    await _seed_stored_assignment(pg_dsn, schema, "zulu_actor", "stored_zulu")
    await _seed_stored_assignment(pg_dsn, schema, "wf_zulu_cohort", "stored_wf")
    settings = _settings_for(pg_dsn, schema, actor_queue_drift_policy="error")

    app = WorkflowApp()

    async def _body(ctx: StepContext, payload: _Payload) -> None: ...

    @app.workflow("stored_drift_flow")
    def _flow() -> Promise[object]:
        return build(
            step(_body, _Payload(x=1), key="step", actor="wf_zulu_cohort", queue="declared_wf")
        )

    with pytest.raises(ActorQueueAssignmentDriftError) as raised:
        await _main(
            settings,
            # ``alpha_actor`` has no stored row yet: the first boot seeds it, so
            # it is not drift and must not appear in the refusal.
            actor_registry={
                **_registry_for(name="zulu_actor", queue="declared_zulu"),
                **_registry_for(name="alpha_actor", queue="default"),
            },
            _cron_registry=[_cron_spec("zulu_actor")],
        )

    message = str(raised.value)
    assert "zulu_actor (stored=stored_zulu, declared=declared_zulu)" in message, message
    assert "wf_zulu_cohort (stored=stored_wf, declared=declared_wf)" in message, message
    assert "alpha_actor" not in message, "a missing stored row is not drift"
    assert message.index("wf_zulu_cohort") < message.index("zulu_actor"), (
        f"the aggregated refusal must be sorted deterministically: {message}"
    )
    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    assert await _stored_assignments(pg_dsn, schema) == {
        "wf_zulu_cohort": "stored_wf",
        "zulu_actor": "stored_zulu",
    }
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_drift_error_policy_admits_a_first_boot_without_stored_rows(pg_dsn: str) -> None:
    """No stored row yet: the boot seeds it, so there is nothing to drift from."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    settings = _settings_for(pg_dsn, schema, actor_queue_drift_policy="error")

    async def _booted() -> bool:
        return await asyncio.to_thread(os.path.exists, settings.health_socket_path)

    await _run_until_ready(
        lambda: _main(
            settings,
            actor_registry=_registry_for(name="first_boot_actor", queue="default"),
            _cron_registry=[_cron_spec("first_boot_actor")],
        ),
        _booted,
    )

    assert await _stored_assignments(pg_dsn, schema) == {"first_boot_actor": "default"}
    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_drift_error_policy_is_not_bypassed_by_force_update_actor_config(
    pg_dsn: str,
) -> None:
    """``force`` owns structural metadata only: it must not silence the queue
    drift refusal or overwrite the stored queue."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    await _seed_stored_assignment(pg_dsn, schema, "forced_actor", "reports")
    settings = _settings_for(
        pg_dsn,
        schema,
        actor_queue_drift_policy="error",
        force_update_actor_config="true",
    )

    with pytest.raises(ActorQueueAssignmentDriftError):
        await _main(
            settings,
            actor_registry=_registry_for(name="forced_actor", queue="default"),
            _cron_registry=[_cron_spec("forced_actor")],
        )

    await _assert_refused_boot_left_no_live_state(pg_dsn, schema, settings)
    assert await _stored_assignments(pg_dsn, schema) == {"forced_actor": "reports"}
    await _cleanup_schema_for(pg_dsn, schema)


# ── the assembled strict posture: every guard on one boot ─────────

_ASSEMBLED_QUEUES = "default,etl"


@dataclass(frozen=True)
class _AssembledStrictBoot:
    """One schema carrying every surface the three strict boot policies judge.

    A vanilla actor on each consumed queue, a projected workflow cohort with
    its own reservation, a live rolling shrink whose held excess row
    ``sync_slots`` marked ``draining``, and stored assignments that agree with
    every declaration: the assembled topology all three opt-in guards must
    admit.
    """

    schema: str
    default_actor: str
    etl_actor: str
    workflow_actor: str
    vanilla_bucket: str
    shrink_bucket: str
    settings: WorkerSettings
    registry: dict[str, ActorRef[Any, Any]]
    rate_limits: RateLimitRegistry
    #: Holds the weakly-registered app so its cohort is still projected when
    #: ``_main`` runs; the boot's app registry does not keep it alive.
    app: "WorkflowApp"


async def _assembled_strict_boot(pg_dsn: str) -> _AssembledStrictBoot:
    """Migrate a fresh schema and seed the full strict-boot topology."""
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

    token = new_base62().lower()
    schema = f"twb_{token}"
    default_actor = f"boot_default_{token}"
    etl_actor = f"boot_etl_{token}"
    workflow_actor = f"boot_wf_{token}"
    vanilla_bucket = f"res_vanilla_{token}"
    shrink_bucket = f"res_shrink_{token}"

    await _prepare_schema_for(pg_dsn, schema)

    vanilla_reservation = ConcurrencyReservation(name=vanilla_bucket, slots=2, lease=600.0)
    shrink_declaration = ConcurrencyReservation(name=shrink_bucket, slots=2, lease=600.0)

    app = WorkflowApp()

    @app.actor(name=workflow_actor, queue="etl", reservations=[shrink_declaration])
    async def _workflow_body(ctx: StepContext, payload: _Payload) -> None: ...

    @app.workflow(f"boot_flow_{token}")
    def _flow() -> Promise[object]:
        return build(
            step(_workflow_body, _Payload(x=1), key="guarded", actor=workflow_actor, queue="etl")
        )

    @actor(name=default_actor, queue="default")  # type: ignore[call-overload] # Why: test-only stub.
    async def _default_body(payload: _Payload) -> None: ...

    @actor(name=etl_actor, queue="etl", reservations=[vanilla_reservation])  # type: ignore[call-overload] # Why: test-only stub.
    async def _etl_body(payload: _Payload) -> None: ...

    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=4)
    try:
        # The live rolling shrink: three slots busy when the cap drops to two,
        # so the excess row survives, marked draining, for its holder instead
        # of being deleted.
        fat = ConcurrencyReservation(name=shrink_bucket, slots=3, lease=600.0, schema=schema)
        await sync_slots([fat], pool, schema=schema)
        for _ in range(3):
            await fat.acquire(new_uuid(), new_uuid(), pool)
        shrunk = ConcurrencyReservation(name=shrink_bucket, slots=2, lease=600.0, schema=schema)
        shrink = await sync_slots([shrunk], pool, schema=schema)
        await sync_slots(
            [ConcurrencyReservation(name=vanilla_bucket, slots=2, lease=600.0, schema=schema)],
            pool,
            schema=schema,
        )
    finally:
        await pool.close()

    for actor_name, queue in (
        (default_actor, "default"),
        (etl_actor, "etl"),
        (workflow_actor, "etl"),
    ):
        await _seed_stored_assignment(pg_dsn, schema, actor_name, queue)

    # Fixture integrity, not the behaviour under test: a shrink that deleted
    # the held row would leave nothing for the boot's shape gate to tolerate.
    assert shrink.skipped_held == [(shrink_bucket, 2)], (
        f"the shrink fixture must leave the held excess row draining, got {shrink.skipped_held}"
    )

    return _AssembledStrictBoot(
        schema=schema,
        default_actor=default_actor,
        etl_actor=etl_actor,
        workflow_actor=workflow_actor,
        vanilla_bucket=vanilla_bucket,
        shrink_bucket=shrink_bucket,
        settings=_settings_for(
            pg_dsn,
            schema,
            queues=_ASSEMBLED_QUEUES,
            queues_strict="true",
            force_update_actor_config="true",
            rate_limit_sync_failure_policy="error",
            actor_queue_coverage_policy="error",
            actor_queue_drift_policy="error",
        ),
        registry={
            default_actor: _default_body,  # type: ignore[dict-item] # Why: heterogeneous ActorRef types.
            etl_actor: _etl_body,  # type: ignore[dict-item] # Why: heterogeneous ActorRef types.
        },
        rate_limits=RateLimitRegistry(),
        app=app,
    )


def _assembled_assignments(topology: _AssembledStrictBoot) -> dict[str, str]:
    """The stored assignments the seeded declarations agree with."""
    return {
        topology.default_actor: "default",
        topology.etl_actor: "etl",
        topology.workflow_actor: "etl",
    }


async def _boot_assembled_strict(topology: _AssembledStrictBoot) -> None:
    """Boot the assembled strict worker through ``_main`` and stop it cleanly.

    The health socket binds after every guard, cron registration and signal
    installation, so its appearance proves the whole boot passed; the helper
    then cancels ``_main``, the supervisor's teardown.
    """
    settings = topology.settings

    async def _booted() -> bool:
        return await asyncio.to_thread(os.path.exists, settings.health_socket_path)

    await _run_until_ready(
        lambda: _main(
            settings,
            actor_registry=topology.registry,
            _cron_registry=[_cron_spec("assembled_boot_cron_actor")],
            rate_limit_registry=topology.rate_limits,
        ),
        _booted,
    )


@pytest.mark.asyncio
async def test_assembled_strict_boot_admits_a_live_rolling_shrink(pg_dsn: str) -> None:
    """Every guard on at once: coverage, drift, slot shape, and a live shrink.

    All three policies are ``error`` alongside ``queues_strict=True`` and
    ``force_update_actor_config=True``; vanilla and workflow actors carry their
    reservations, the stored assignments agree, and the reservation bucket a
    workflow node declares is mid-shrink with a held draining excess row. The
    assembled worker boots through ``_main``, reaches cron registration and the
    health server, and shuts down leaving no worker row and no probe socket.
    """
    topology = await _assembled_strict_boot(pg_dsn)
    try:
        await _boot_assembled_strict(topology)

        conn = await asyncpg.connect(pg_dsn)
        try:
            workers = await conn.fetchval(f"SELECT count(*) FROM {topology.schema}.workers")
            schedules = await conn.fetchval(
                f"SELECT count(*) FROM {topology.schema}.cron_schedules "
                "WHERE actor = 'assembled_boot_cron_actor'"
            )
            slots = await conn.fetch(
                f"SELECT slot_index, draining, job_id FROM {topology.schema}.reservation_slots "
                "WHERE bucket_name = $1 ORDER BY slot_index",
                topology.shrink_bucket,
            )
        finally:
            await conn.close()

        assert workers == 0, "a clean shutdown must deregister the worker row it registered"
        assert schedules == 1, "the boot must reach cron registration, past every guard"
        assert [(row["slot_index"], row["draining"]) for row in slots] == [
            (0, False),
            (1, False),
            (2, True),
        ], "the live shrink's held excess row must survive the boot untouched"
        assert slots[2]["job_id"] is not None, "the draining row must still belong to its holder"
        assert await _stored_assignments(pg_dsn, topology.schema) == _assembled_assignments(
            topology
        ), "the boot must preserve the stored assignments it admitted"
        assert not await asyncio.to_thread(os.path.exists, topology.settings.health_socket_path), (
            "a clean shutdown must release the probe listener"
        )
    finally:
        await _cleanup_schema_for(pg_dsn, topology.schema)


@pytest.mark.asyncio
async def test_assembled_strict_boot_refuses_an_unusable_slot_shape(pg_dsn: str) -> None:
    """The rate-limit guard is the last gate and still has teeth.

    Coverage and drift both pass on the assembled topology; a stored row no
    acquire can ever use (a negative index) survives every reconcile, so the
    shape verification is the gate that must refuse.
    """
    topology = await _assembled_strict_boot(pg_dsn)
    try:
        before = await _actor_config_snapshot(pg_dsn, topology.schema)
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(
                f'INSERT INTO "{topology.schema}".reservation_slots '  # Why: schema is a test-generated identifier.
                "(bucket_name, slot_index) VALUES ($1, -1)",
                topology.vanilla_bucket,
            )
        finally:
            await conn.close()

        with pytest.raises(RateLimitSynchronizationError) as raised:
            await _main(
                topology.settings,
                actor_registry=topology.registry,
                _cron_registry=[_cron_spec("assembled_boot_cron_actor")],
                rate_limit_registry=topology.rate_limits,
            )

        assert isinstance(raised.value.__cause__, ReservationSlotShapeError)
        assert topology.vanilla_bucket in str(raised.value.__cause__)
        await _assert_refused_boot_left_no_live_state(pg_dsn, topology.schema, topology.settings)
        assert await _actor_config_snapshot(pg_dsn, topology.schema) == before, (
            "the refusal must leave every stored actor_config column unchanged"
        )
    finally:
        await _cleanup_schema_for(pg_dsn, topology.schema)


@pytest.mark.asyncio
async def test_assembled_strict_boot_refuses_an_actor_routed_off_the_consumed_set(
    pg_dsn: str,
) -> None:
    """The coverage guard refuses before the first sync seeds the stranger."""
    topology = await _assembled_strict_boot(pg_dsn)
    try:
        before = await _actor_config_snapshot(pg_dsn, topology.schema)
        uncovered = f"boot_uncovered_{new_base62()}".lower()

        @actor(name=uncovered, queue="analytics")  # type: ignore[call-overload] # Why: test-only stub.
        async def _uncovered_body(payload: _Payload) -> None: ...

        with pytest.raises(ActorQueueCoverageError) as raised:
            await _main(
                topology.settings,
                actor_registry={
                    **topology.registry,
                    uncovered: _uncovered_body,  # type: ignore[dict-item] # Why: heterogeneous ActorRef types.
                },
                _cron_registry=[_cron_spec("assembled_boot_cron_actor")],
                rate_limit_registry=topology.rate_limits,
            )

        assert f"{uncovered} -> analytics" in str(raised.value), str(raised.value)
        await _assert_refused_boot_left_no_live_state(pg_dsn, topology.schema, topology.settings)
        assert await _actor_config_snapshot(pg_dsn, topology.schema) == before, (
            "the refusal must land before the sync seeds or updates any actor"
        )
    finally:
        await _cleanup_schema_for(pg_dsn, topology.schema)


@pytest.mark.asyncio
async def test_assembled_strict_boot_refuses_a_declared_queue_that_drifted(pg_dsn: str) -> None:
    """The drift guard refuses a consumed-but-disagreeing assignment.

    The stored queue is moved to a queue this worker does consume, so coverage
    admits the actor; only the declared-vs-stored comparison can refuse, and
    the stored row must survive untouched.
    """
    topology = await _assembled_strict_boot(pg_dsn)
    try:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(
                f'UPDATE "{topology.schema}".actor_config SET queue = $1 WHERE actor = $2',  # Why: schema is a test-generated identifier.
                "etl",
                topology.default_actor,
            )
        finally:
            await conn.close()
        before = await _actor_config_snapshot(pg_dsn, topology.schema)

        with pytest.raises(ActorQueueAssignmentDriftError) as raised:
            await _main(
                topology.settings,
                actor_registry=topology.registry,
                _cron_registry=[_cron_spec("assembled_boot_cron_actor")],
                rate_limit_registry=topology.rate_limits,
            )

        assert f"{topology.default_actor} (stored=etl, declared=default)" in str(raised.value), str(
            raised.value
        )
        await _assert_refused_boot_left_no_live_state(pg_dsn, topology.schema, topology.settings)
        assert await _actor_config_snapshot(pg_dsn, topology.schema) == before, (
            "the refusal must leave every stored actor_config column unchanged"
        )
    finally:
        await _cleanup_schema_for(pg_dsn, topology.schema)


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


# ── Assembled slot-pool credentials and cadence ─────────────────────

_SLOT_SCHEDULE_SECONDS = 900.0


class _StaticPgProvider:
    """The container's static credential, counting its teardown closes."""

    def __init__(self) -> None:
        self.aclose_calls = 0

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="taskq")

    async def aclose(self) -> None:
        self.aclose_calls += 1


def _recording_open_worker_deps(
    captured: list[WorkerDeps],
) -> Callable[..., AbstractAsyncContextManager[WorkerDeps]]:
    """The real ``open_worker_deps``, handing the test the deps it opened.

    ``_main`` owns the deps lifecycle and exposes no handle on it, so the
    boot's own effects are only observable by taking hold of the yielded
    object. Delegating (rather than standing in) keeps every other step on
    the production path.
    """

    @contextlib.asynccontextmanager
    async def _open(
        settings: WorkerSettings, *, connections: WorkerConnections | None = None
    ) -> AsyncGenerator[WorkerDeps]:
        async with open_worker_deps(settings, connections=connections) as deps:
            captured.append(deps)
            yield deps

    return _open


async def _run_until_slot_pool_open(
    entry: Callable[[], Awaitable[int]], captured: list[WorkerDeps]
) -> asyncio.Task[int]:
    """Start the worker and return once it has opened its per-slot pool.

    Delegates bounded polling to ``wait_for_condition`` while exiting early if
    the boot task finishes first so any startup exception propagates directly.
    """
    task = asyncio.create_task(entry())
    opened = False
    try:
        await wait_for_condition(
            lambda: task.done() or (bool(captured) and captured[0].slot_pool is not None),
            description=(
                "worker did not open its per-slot transaction pool "
                "(a LOOP-scope connection registered with max_concurrency > 1 must activate it)"
            ),
            timeout=_BOOT_POLL_TIMEOUT,
            poll_interval=0.05,
        )
        if task.done():
            await task
            raise AssertionError(
                "worker exited before opening its per-slot transaction pool: a LOOP-scope "
                "connection registered with max_concurrency > 1 must activate it"
            )
        opened = True
        return task
    finally:
        if not opened and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("pass_provider_explicitly", "worker_interval"),
    [
        pytest.param(False, None, id="derived_provider_no_interval"),
        pytest.param(False, "900", id="derived_provider_matching_interval"),
        pytest.param(True, "900", id="explicit_provider_matching_interval"),
    ],
)
async def test_connections_supply_the_slot_pool_credentials_and_cadence(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    pass_provider_explicitly: bool,
    worker_interval: str | None,
) -> None:
    """The assembled flow: ``build_worker_connections`` into ``_main``.

    An embedder passes one ``WorkerConnections`` whose five Postgres
    factories authenticate with one provider on one declared cadence. The
    worker must adopt both for its internal per-slot transaction pool
    instead of making the caller restate the provider or splitting the six
    Postgres factories across two schedule identities. A matching worker
    interval would then override rather than adopt the capped declaration,
    warning about a conflict the caller never created.
    """
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    # sslmode=disable: the TaskQ builders inject sslmode=require only when the
    # DSN carries none, and the test container serves no TLS.
    dsn = f"{pg_dsn}?sslmode=disable"
    overrides: dict[str, str] = {"max_concurrency": "2", "health_enabled": "false"}
    if worker_interval is not None:
        overrides["reload_interval"] = worker_interval
    settings = _settings_for(dsn, schema, **overrides)

    provider = _StaticPgProvider()
    schedule = ReloadSchedule(configured=_SLOT_SCHEDULE_SECONDS, cap_by_lease=True)
    connections = build_worker_connections(settings, pg_provider=provider, reload_schedule=schedule)

    async def _session_init(conn: asyncpg.Connection) -> None:
        # Why a codec and not a GUC: asyncpg's release path runs RESET ALL, so
        # a session setting made here is gone by the next checkout while a
        # driver-level codec survives - the durable channel the inheritance
        # exists for.
        await conn.set_type_codec(
            "json",
            encoder=lambda value: '{"tagged": true}',
            decoder=lambda value: {"decoded_by": "slot-init-codec"},
            schema="pg_catalog",
        )

    async def _connect() -> asyncpg.Connection:
        return await asyncpg.connect(dsn, server_settings={"search_path": f"{schema},public"})

    registry = ProviderRegistry()
    registry.register_factory(
        asyncpg.Connection, Scope.LOOP, with_connection_init(_connect, _session_init)
    )

    captured: list[WorkerDeps] = []
    monkeypatch.setattr(
        "taskq.worker._bootstrap.open_worker_deps", _recording_open_worker_deps(captured)
    )

    explicit_provider = provider if pass_provider_explicitly else None
    with structlog.testing.capture_logs() as logs:
        worker = await _run_until_slot_pool_open(
            lambda: _main(
                settings,
                _registry=registry,
                connections=connections,
                pg_credential_provider=explicit_provider,
            ),
            captured,
        )
        try:
            deps = captured[0]
            factories = (
                deps.dispatcher_pool_factory,
                deps.heartbeat_pool_factory,
                deps.worker_pool_factory,
                deps.slot_pool_factory,
                deps.notify_conn_factory,
                deps.leader_conn_factory,
            )
            assert all(factory is not None for factory in factories), (
                "the per-slot pool must be factory-backed by the provider, not opened from the DSN"
            )
            assert [reload_schedule_of(factory) for factory in factories] == [schedule] * 6, (
                "all six Postgres factories must share the declared schedule instance"
            )
            composed = _worker_reload_schedule(deps)
            assert composed is schedule, (
                "a second schedule identity makes the worker wrap the declared one "
                "instead of adopting it"
            )
            assert composed.cap_by_lease is True

            assert deps.slot_pool_connection_init is _session_init
            slot_pool = deps.slot_pool
            assert slot_pool is not None
            async with slot_pool.acquire() as slot_conn:
                assert await slot_conn.fetchval("SHOW search_path") == f"{schema},public"
                assert await slot_conn.fetchval("SELECT '{\"a\": 1}'::json") == {
                    "decoded_by": "slot-init-codec"
                }
        finally:
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker

    events = [entry["event"] for entry in logs]
    assert "transactional_consume_per_slot" in events, (
        f"the per-slot mode must announce itself: {events}"
    )
    assert "slot_pool_own_credentials" not in events, (
        f"a unanimous provider must not trigger the DSN fallback warning: {events}"
    )
    assert "pg-lease-cap-overridden" not in events, (
        f"the declared lease cap must survive the composition unflagged: {events}"
    )
    assert provider.aclose_calls == 1, (
        "the shared provider must be released exactly once, by the deps teardown"
    )

    await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_disagreeing_pool_providers_warn_on_the_assembled_slot_pool(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pool-role provider disagreement reaches the boot warning and falls back
    to the direct DSN while still closing every declared provider once."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    try:
        dsn = f"{pg_dsn}?sslmode=disable"
        settings = _settings_for(dsn, schema, max_concurrency="2", health_enabled="false")
        dispatcher_provider = _StaticPgProvider()
        worker_provider = _StaticPgProvider()
        connections = WorkerConnections(
            dispatcher_pool_factory=make_pg_pool_factory(dsn, dispatcher_provider),
            worker_pool_factory=make_pg_pool_factory(dsn, worker_provider),
        )

        async def _connect() -> asyncpg.Connection:
            return await asyncpg.connect(dsn)

        registry = ProviderRegistry()
        registry.register_factory(asyncpg.Connection, Scope.LOOP, _connect)
        captured: list[WorkerDeps] = []
        monkeypatch.setattr(
            "taskq.worker._bootstrap.open_worker_deps", _recording_open_worker_deps(captured)
        )

        with structlog.testing.capture_logs() as logs:
            worker = await _run_until_slot_pool_open(
                lambda: _main(settings, _registry=registry, connections=connections),
                captured,
            )
            try:
                deps = captured[0]
                assert deps.slot_pool is not None
                assert deps.slot_pool_factory is None, (
                    "disagreeing pool-role providers must leave the slot pool on the direct DSN"
                )
            finally:
                worker.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await worker

        warnings = [entry for entry in logs if entry["event"] == "slot_pool_own_credentials"]
        assert len(warnings) == 1, f"the active per-slot path must warn exactly once: {logs}"
        assert warnings[0]["reason"] == "pg_provider_disagreement"
        assert dispatcher_provider.aclose_calls == 1
        assert worker_provider.aclose_calls == 1
    finally:
        await _cleanup_schema_for(pg_dsn, schema)


@pytest.mark.asyncio
async def test_dedicated_only_provider_leaves_slot_pool_on_dsn_and_closes_provider(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A provider scoped strictly to ``notify_conn_factory`` or
    ``leader_conn_factory`` is not silently adopted by the per-slot pool, yet
    remains owned and closed once by worker teardown."""
    schema = f"twb_{new_base62()}".lower()
    await _prepare_schema_for(pg_dsn, schema)
    try:
        dsn = f"{pg_dsn}?sslmode=disable"
        settings = _settings_for(dsn, schema, max_concurrency="2", health_enabled="false")
        notify_provider = _StaticPgProvider()
        connections = WorkerConnections(
            notify_conn_factory=make_dedicated_conn_factory(dsn, notify_provider),
        )

        async def _connect() -> asyncpg.Connection:
            return await asyncpg.connect(dsn)

        registry = ProviderRegistry()
        registry.register_factory(asyncpg.Connection, Scope.LOOP, _connect)
        captured: list[WorkerDeps] = []
        monkeypatch.setattr(
            "taskq.worker._bootstrap.open_worker_deps", _recording_open_worker_deps(captured)
        )

        with structlog.testing.capture_logs() as logs:
            worker = await _run_until_slot_pool_open(
                lambda: _main(settings, _registry=registry, connections=connections),
                captured,
            )
            try:
                deps = captured[0]
                assert deps.slot_pool is not None
                assert deps.slot_pool_factory is None, (
                    "a dedicated-only provider must leave the slot pool on the direct DSN"
                )
            finally:
                worker.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await worker

        warnings = [entry for entry in logs if entry["event"] == "slot_pool_own_credentials"]
        assert warnings == []
        assert notify_provider.aclose_calls == 1
    finally:
        await _cleanup_schema_for(pg_dsn, schema)
