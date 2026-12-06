"""Live ``queues.max_concurrent`` propagation: the worker refresh and the
leader backstop.

A stored cap change reaches a running fleet through two writers, and this
module pins both against real PostgreSQL:

* ``queue_config_refresh_loop`` — every worker re-reads the stored caps when
  ``queue_control_channel`` fires (and on its bounded fallback poll) and
  applies them to its own registry and slot buckets, so no restart is needed.
* ``leader.queue_caps`` — the maintenance leader reconciles every stored
  ``queues`` row's bucket in bounded rotation batches. It is the writer that
  catches a direct SQL edit and a queue no live worker consumes: neither the
  operator setter nor a worker's registry refresh necessarily sees those.

The admission authority is the slot rows, never a registry: a worker that has
not heard about a shrink cannot serve the surplus, because the reconcile marks
it ``draining`` and every acquire skips it. The stale-registry test below holds
that line with a real in-flight lease and its captured ``ReservationHandle``.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
import structlog.testing

from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import QUEUE_CONCURRENCY_PREFIX, queue_control_channel
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit.composition import ReservationHandle
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import (
    ConcurrencyReservation,
    SlotLease,
    SlotSyncTarget,
    sync_slots_with_conn,
)
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.pg import create_worker
from taskq.worker import _leader_sweeps
from taskq.worker import _transient as transient_mod
from taskq.worker import queue_caps as queue_caps_mod
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.leader import MaintenanceLeader
from taskq.worker.notify import (
    _make_queue_control_callback,  # pyright: ignore[reportPrivateUsage]  # Why: the production callback is the listener half under test.
    _NotifyEntry,  # pyright: ignore[reportPrivateUsage]  # Why: the production registry entry shape is what the reconnect backfill walks.
    reconnect_notify_conn,
)
from taskq.worker.queue_caps import (
    queue_config_refresh_loop,
    read_queue_caps,
    reconcile_drifted_queue_caps,
    reconcile_queue_cap_registry,
    refresh_subscribed_queue_caps,
)
from taskq.worker.queue_ops import set_queue_max_concurrent
from taskq.worker.run import _main

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=30)
_START = datetime(2025, 1, 1, tzinfo=UTC)


# ── Helpers ───────────────────────────────────────────────────────────────


@asynccontextmanager
async def _pool(dsn: str) -> AsyncGenerator[asyncpg.Pool, None]:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    try:
        yield pool
    finally:
        await pool.close()


def _bucket(queue: str) -> str:
    return queue_concurrency_reservation_name(queue)


def _unique_queue(prefix: str) -> str:
    return f"{prefix}_{new_base62()}".lower()


async def _bucket_rows(
    conn: asyncpg.Connection, schema: str, queue: str
) -> dict[int, tuple[bool, bool]]:
    """``slot_index -> (draining, held)`` for *queue*'s bucket."""
    rows = await conn.fetch(
        f"SELECT slot_index, draining, job_id IS NOT NULL AS held "  # noqa: S608  # Why: the schema is the fixture-owned identifier; the bucket name is bound.
        f'FROM "{schema}".reservation_slots WHERE bucket_name = $1 ORDER BY slot_index',
        _bucket(queue),
    )
    return {int(r["slot_index"]): (bool(r["draining"]), bool(r["held"])) for r in rows}


async def _write_cap(conn: asyncpg.Connection, schema: str, queue: str, cap: int | None) -> None:
    """The raw-SQL cap write: no slot reconcile, no operator seam.

    The shape the leader backstop exists for. The trigger still notifies, so a
    live worker refreshes its registry, but no ``reservation_slots`` row moves.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, $2) '  # noqa: S608  # Why: the schema is the fixture-owned identifier; both values are bound.
        "ON CONFLICT (name) DO UPDATE SET max_concurrent = EXCLUDED.max_concurrent",
        queue,
        cap,
    )


async def _reset_queue_caps(conn: asyncpg.Connection, schema: str) -> None:
    """Start a backstop test from an empty queue table.

    The module schema is shared, and the leader scans every stored ``queues``
    row, so a sibling test's leftover cap would otherwise join the rotation and
    make this test's batch counts depend on execution order.
    """
    await conn.execute(f'DELETE FROM "{schema}".queues')  # noqa: S608  # Why: the schema is the fixture-owned identifier; nothing is interpolated from user input.
    await conn.execute(
        f'DELETE FROM "{schema}".reservation_slots WHERE bucket_name LIKE $1',  # noqa: S608  # Why: same.
        f"{QUEUE_CONCURRENCY_PREFIX}%",
    )


def _deps_for(settings: WorkerSettings, pool: Any) -> WorkerDeps:
    """``WorkerDeps`` over *pool*; the loop only ever touches ``dispatcher_pool``."""
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )


def _backend(settings: WorkerSettings) -> PostgresBackend:
    """A real PG backend whose NOTIFY subscriber registries the test can drive."""
    from unittest.mock import Mock

    deps = Mock()
    deps.settings = settings
    return PostgresBackend(
        deps=deps,
        clock=FakeClock(_START),
        cancellation_grace_period=_LEASE,
        cleanup_grace_period=_LEASE,
    )


def _settings(*, dsn: str, schema: str, **overrides: str) -> WorkerSettings:
    data: dict[str, str] = {
        "pg_dsn": dsn,
        "schema_name": schema,
        "queue_cap_refresh_interval": "300",
    }
    data.update(overrides)
    return WorkerSettings.load_from_dict(data)


def _leader_context(
    pool: asyncpg.Pool,
    schema: str,
    *,
    batch_size: int = 100,
    is_leader: bool = True,
) -> SweepContext:
    settings = _settings(
        dsn="postgresql://leader-unused",
        schema=schema,
        event_writer_batch_size=str(batch_size),
        event_writer_statement_timeout_ms="2000",
        sweep_interval="1",
    )
    deps = _deps_for(settings, pool)
    if is_leader:
        deps.is_leader.set()
    return SweepContext(
        deps=deps,
        backend=InMemoryBackend(clock=FakeClock(_START)),
        clock=FakeClock(_START),
        worker_id=new_uuid(),
    )


def _record_sweep_samples(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, int]]:
    """Capture the leader arm's own sample stream (duration/rows/stamps)."""
    events: list[tuple[str, str, int]] = []

    def _duration(name: str, _start: float) -> None:
        if name == "queue_caps":
            events.append(("duration", name, 0))

    def _rows(name: str, count: int) -> None:
        if name == "queue_caps":
            events.append(("rows", name, count))

    def _success(name: str, **_kwargs: object) -> None:
        if name == "queue_caps":
            events.append(("success", name, 0))

    monkeypatch.setattr(_leader_sweeps, "_metric_duration", _duration)
    monkeypatch.setattr(_leader_sweeps, "_metric_rows", _rows)
    monkeypatch.setattr(_leader_sweeps, "record_sweep_success", _success)
    return events


async def _run_one_leader_batch(ctx: SweepContext) -> list[tuple[str, str, int]]:
    """Run the leader's ``queue_caps`` arm until its first batch has sampled."""
    events: list[tuple[str, str, int]] = []
    with pytest.MonkeyPatch.context() as monkeypatch:
        events = _record_sweep_samples(monkeypatch)
        shutdown = asyncio.Event()
        task = asyncio.create_task(_leader_sweeps._queue_caps_loop(ctx, shutdown))  # pyright: ignore[reportPrivateUsage]  # Why: the arm under test.
        try:
            await wait_for_condition(
                lambda: any(event[0] == "duration" for event in events),
                description="the leader's queue_caps arm must reconcile a batch",
                timeout=15.0,
            )
        finally:
            shutdown.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
    return events


async def _await_registry_slots(registry: RateLimitRegistry, queue: str, slots: int) -> None:
    name = _bucket(queue)

    def _settled() -> bool:
        try:
            return registry.get_reservation(name).slots == slots
        except KeyError:
            return False

    await wait_for_condition(
        _settled,
        description=f"the worker's registry must hold a {slots}-slot cap for {queue!r}",
        timeout=20.0,
    )


async def _await_registry_absent(registry: RateLimitRegistry, queue: str) -> None:
    await wait_for_condition(
        lambda: not registry.has_reservation(_bucket(queue)),
        description=f"the worker's registry must drop the cap for {queue!r}",
        timeout=20.0,
    )


async def _await_bucket_size(conn: asyncpg.Connection, schema: str, queue: str, count: int) -> None:
    async def _settled() -> bool:
        return len(await _bucket_rows(conn, schema, queue)) == count

    await wait_for_condition(
        _settled,
        description=f"{queue!r}'s bucket must hold {count} slot row(s)",
        timeout=20.0,
    )


# ── The refresh pass ──────────────────────────────────────────────────────


async def test_refresh_registers_a_cap_on_a_previously_uncapped_queue(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """``None -> N``: the pass registers the reservation and materialises its rows."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_none")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 4)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        refresh = await refresh_subscribed_queue_caps(
            pool,
            registry,
            [queue],
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )

    assert refresh == (SlotSyncTarget(name=_bucket(queue), slots=4),)
    assert registry.get_reservation(_bucket(queue)).slots == 4
    assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1, 2, 3]


async def test_refresh_grows_and_then_clears_a_cap(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """``M -> K`` and ``K -> None`` through the same pass, on real rows."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_grow")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 2)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        await refresh_subscribed_queue_caps(
            pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
        )
        await _write_cap(clean_pg_conn, schema, queue, 5)
        grown = await refresh_subscribed_queue_caps(
            pool,
            registry,
            [queue],
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )
        assert grown == (SlotSyncTarget(name=_bucket(queue), slots=5),)
        assert registry.get_reservation(_bucket(queue)).slots == 5
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1, 2, 3, 4]

        await _write_cap(clean_pg_conn, schema, queue, None)
        cleared = await refresh_subscribed_queue_caps(
            pool,
            registry,
            [queue],
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )

    assert cleared == (SlotSyncTarget.drained(_bucket(queue)),)
    assert not registry.has_reservation(_bucket(queue))
    # Every row was free, so clearing the cap retired all of them.
    assert await _bucket_rows(clean_pg_conn, schema, queue) == {}


async def test_an_unchanged_cap_owes_the_slot_table_no_statement(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A notification about a pause or a mode change must not write slot rows.

    ``queue_control_channel`` carries every ``queues`` write, so the pass runs
    far more often than a cap changes. A no-op pass issues the read alone.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_stable")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 3)
    calls: list[object] = []
    real_sync = sync_slots_with_conn

    async def _counting_sync(*args: object, **kwargs: object) -> Any:
        calls.append(args)
        return await real_sync(*args, **kwargs)  # pyright: ignore[reportArgumentType]  # Why: forwards the production seam's own signature unchanged.

    monkeypatch.setattr(queue_caps_mod, "sync_slots_with_conn", _counting_sync)
    async with _pool(module_pg_schema.pg_dsn) as pool:
        first = await refresh_subscribed_queue_caps(
            pool,
            registry,
            [queue],
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )
        assert first == (SlotSyncTarget(name=_bucket(queue), slots=3),)
        calls.clear()
        second = await refresh_subscribed_queue_caps(
            pool,
            registry,
            [queue],
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )

    assert second == ()
    assert calls == [], "a pass that changed no cap must not issue a bucket statement"


async def test_a_delayed_refresh_cannot_undo_a_newer_operator_shrink(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale read must not recreate capacity after a newer shrink commits.

    The refresh reads four slots, then pauses before its write. The operator's
    transactional setter shrinks the same queue to two and commits first. The
    delayed four-slot reconcile must yield to that newer database state.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_stale_write")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 1)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        await refresh_subscribed_queue_caps(
            pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
        )
        await _write_cap(clean_pg_conn, schema, queue, 4)

        stale_write_started = asyncio.Event()
        finish_stale_write = asyncio.Event()
        real_sync = sync_slots_with_conn

        async def _pause_stale_sync(*args: object, **kwargs: object) -> Any:
            stale_write_started.set()
            await finish_stale_write.wait()
            return await real_sync(*args, **kwargs)  # pyright: ignore[reportArgumentType]  # Why: forwards the production seam's signature unchanged.

        monkeypatch.setattr(queue_caps_mod, "sync_slots_with_conn", _pause_stale_sync)
        refresh_task = asyncio.create_task(
            refresh_subscribed_queue_caps(
                pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
            )
        )
        try:
            await asyncio.wait_for(stale_write_started.wait(), timeout=15.0)
            await set_queue_max_concurrent(clean_pg_conn, queue, 2, schema=schema)
            finish_stale_write.set()
            await asyncio.wait_for(refresh_task, timeout=15.0)
        finally:
            finish_stale_write.set()
            if not refresh_task.done():
                refresh_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await refresh_task

        reservation = registry.get_reservation(_bucket(queue))
        acquired: list[tuple[SlotLease, UUID]] = []
        try:
            for _ in range(2):
                worker_id = new_uuid()
                lease = await reservation.acquire(new_uuid(), worker_id, pool)
                acquired.append((lease, worker_id))
            with pytest.raises(ReservationUnavailable):
                await reservation.acquire(new_uuid(), new_uuid(), pool)
        finally:
            for lease, worker_id in acquired:
                await reservation.release(lease, worker_id, pool)

    assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1]


@pytest.mark.parametrize("new_cap", [1, None], ids=["shrink", "clear"])
async def test_a_failed_slot_reconcile_is_retried_by_the_next_refresh(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
    new_cap: int | None,
) -> None:
    """A registry update must not make a failed slot write look completed."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_retry")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 3)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        await refresh_subscribed_queue_caps(
            pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
        )
        await _write_cap(clean_pg_conn, schema, queue, new_cap)
        real_sync = sync_slots_with_conn
        attempts = 0

        async def _fail_once(*args: object, **kwargs: object) -> Any:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise TimeoutError("reconcile interrupted")
            return await real_sync(*args, **kwargs)  # pyright: ignore[reportArgumentType]  # Why: forwards the production seam's signature unchanged.

        monkeypatch.setattr(queue_caps_mod, "sync_slots_with_conn", _fail_once)
        with pytest.raises(TimeoutError, match="reconcile interrupted"):
            await refresh_subscribed_queue_caps(
                pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
            )

        await refresh_subscribed_queue_caps(
            pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
        )

    assert attempts == 2, "the next pass must retry the interrupted slot reconcile"
    expected_indices = [] if new_cap is None else list(range(new_cap))
    assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == expected_indices
    if new_cap is None:
        assert not registry.has_reservation(_bucket(queue))
    else:
        assert registry.get_reservation(_bucket(queue)).slots == new_cap


async def test_a_refresh_pass_checks_out_one_connection_for_every_cap_it_changes(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """The live refresh costs no per-bucket connection.

    Two caps change in one pass and both are registered and reconciled on a
    single checkout of the worker's existing dispatcher pool — the loop opens
    no connection of its own, and the notification that woke it rode the
    NOTIFY connection the worker already runs.
    """
    schema = module_pg_schema.schema_name
    queues = [_unique_queue("qcap_pool_a"), _unique_queue("qcap_pool_b")]
    registry = RateLimitRegistry()
    for queue in queues:
        await _write_cap(clean_pg_conn, schema, queue, 2)

    class _CountingPool:
        def __init__(self, pool: asyncpg.Pool) -> None:
            self._pool = pool
            self.checkouts = 0

        def acquire(
            self, *, timeout: float | None = None
        ) -> Any:  # Why: forwards asyncpg.Pool.acquire's own signature.
            self.checkouts += 1
            return self._pool.acquire(timeout=timeout)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        counting = _CountingPool(pool)
        refresh = await refresh_subscribed_queue_caps(
            counting,
            registry,
            queues,
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )

    assert set(refresh) == {SlotSyncTarget(name=_bucket(queue), slots=2) for queue in queues}
    assert counting.checkouts == 1, (
        "the pass must reconcile every changed bucket on one checkout, not one per bucket"
    )
    for queue in queues:
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1]


async def test_a_stale_registry_cannot_reacquire_a_shrunk_caps_surplus(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """The rows, not the registry, decide admission — and in-flight releases land.

    A worker that has not refreshed yet still holds the pre-shrink reservation.
    After the shrink marks the surplus ``draining``, that stale reservation can
    neither re-acquire a surplus slot nor resurrect one when its holder
    releases: the release deletes the marked row, and the captured
    ``ReservationHandle`` is what performs it.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_stale")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 4)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        await refresh_subscribed_queue_caps(
            pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
        )
        stale = registry.get_reservation(_bucket(queue))
        handles: dict[int, ReservationHandle] = {}
        for _ in range(4):
            job_id, worker_id = new_uuid(), new_uuid()
            lease = await stale.acquire(job_id, worker_id, pool)
            assert isinstance(lease, SlotLease)
            handles[int(lease)] = ReservationHandle(
                name=_bucket(queue),
                reservation=stale,
                slot_index=lease,
                job_id=job_id,
                worker_id=worker_id,
                pool=pool,
            )

        await _write_cap(clean_pg_conn, schema, queue, 2)
        shrunk = await refresh_subscribed_queue_caps(
            pool,
            registry,
            [queue],
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )
        assert shrunk == (SlotSyncTarget(name=_bucket(queue), slots=2),)
        assert registry.get_reservation(_bucket(queue)).slots == 2
        rows = await _bucket_rows(clean_pg_conn, schema, queue)
        assert {index for index, (draining, _held) in rows.items() if draining} == {2, 3}, (
            "the shrink must mark the held surplus, not delete or free it"
        )

        with pytest.raises(ReservationUnavailable):
            await stale.acquire(new_uuid(), new_uuid(), pool)

        # The stale worker's job finishes: its captured handle retires the
        # marked row, and the surplus must not come back.
        await handles[2].release()
        assert 2 not in await _bucket_rows(clean_pg_conn, schema, queue)
        with pytest.raises(ReservationUnavailable):
            await stale.acquire(new_uuid(), new_uuid(), pool)

        # Releasing the two slots still inside the cap frees exactly two, and
        # the refreshed reservation is what claims them.
        await handles[0].release()
        await handles[1].release()
        refreshed = registry.get_reservation(_bucket(queue))
        claimed_workers = [new_uuid(), new_uuid()]
        claimed = [
            await refreshed.acquire(new_uuid(), worker_id, pool) for worker_id in claimed_workers
        ]
        with pytest.raises(ReservationUnavailable):
            await stale.acquire(new_uuid(), new_uuid(), pool)
        for lease, worker_id in zip(claimed, claimed_workers, strict=True):
            await refreshed.release(lease, worker_id, pool)
        await handles[3].release()

        assert await _bucket_rows(clean_pg_conn, schema, queue) == {
            0: (False, False),
            1: (False, False),
        }


async def test_registry_reconcile_covers_every_queue_it_is_given() -> None:
    """Capped, shrunk, and cleared queues all converge from one pass (no I/O)."""
    registry = RateLimitRegistry()
    queues = ["alpha", "beta", "gamma"]

    first = reconcile_queue_cap_registry(
        registry, queues, {"alpha": 2, "gamma": 3}, lease=_LEASE, schema="taskq"
    )
    assert registry.get_reservation(_bucket("alpha")).slots == 2
    assert not registry.has_reservation(_bucket("beta"))
    assert registry.get_reservation(_bucket("gamma")).slots == 3
    assert first == (
        SlotSyncTarget(name=_bucket("alpha"), slots=2),
        SlotSyncTarget(name=_bucket("gamma"), slots=3),
    )

    second = reconcile_queue_cap_registry(
        registry, queues, {"alpha": 5}, lease=_LEASE, schema="taskq"
    )
    assert registry.get_reservation(_bucket("alpha")).slots == 5
    assert not registry.has_reservation(_bucket("gamma"))
    # The grown cap asks for five rows; the cleared one drains its bucket.
    assert second == (
        SlotSyncTarget(name=_bucket("alpha"), slots=5),
        SlotSyncTarget.drained(_bucket("gamma")),
    )


async def test_read_queue_caps_reports_only_stored_caps(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """Uncapped and unknown queues are absent — never zero."""
    schema = module_pg_schema.schema_name
    capped = _unique_queue("qcap_read")
    uncapped = _unique_queue("qcap_read_null")
    await _write_cap(clean_pg_conn, schema, capped, 7)
    await _write_cap(clean_pg_conn, schema, uncapped, None)

    caps = await read_queue_caps(
        clean_pg_conn, [capped, uncapped, "never_configured"], schema=schema
    )

    assert caps == {capped: 7}


# ── A running worker follows the stored caps ──────────────────────────────


async def test_a_running_worker_follows_cap_changes_without_a_restart(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """Set, shrink, grow, and clear — all live in one running worker.

    The worker's registry and slot bucket both follow each stored change, with
    no restart in between. The refresh interval is short here so the loop's
    wiring into the real worker lifecycle (its fallback poll) is what the
    assertions can attribute the convergence to; the notification and
    reconnect paths are pinned by their own tests below.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_live")
    registry = RateLimitRegistry()
    settings = _settings(
        dsn=module_pg_schema.pg_dsn,
        schema=schema,
        queues=queue,
        max_concurrency="1",
        queue_cap_refresh_interval="1",
        health_socket_path=unique_health_sock_path("queue_cap_live"),
    )
    await _write_cap(clean_pg_conn, schema, queue, 2)

    async def _run() -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await _main(settings, rate_limit_registry=registry)

    task = asyncio.create_task(_run())
    try:
        await _await_registry_slots(registry, queue, 2)
        await _await_bucket_size(clean_pg_conn, schema, queue, 2)

        await _write_cap(clean_pg_conn, schema, queue, 5)
        await _await_registry_slots(registry, queue, 5)
        await _await_bucket_size(clean_pg_conn, schema, queue, 5)

        await _write_cap(clean_pg_conn, schema, queue, 1)
        await _await_registry_slots(registry, queue, 1)
        await _await_bucket_size(clean_pg_conn, schema, queue, 1)

        await _write_cap(clean_pg_conn, schema, queue, 4)
        await _await_registry_slots(registry, queue, 4)
        await _await_bucket_size(clean_pg_conn, schema, queue, 4)

        await _write_cap(clean_pg_conn, schema, queue, None)
        await _await_registry_absent(registry, queue)
        await _await_bucket_size(clean_pg_conn, schema, queue, 0)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


# ── The wake paths ────────────────────────────────────────────────────────


async def test_the_queue_control_notification_wakes_the_cap_refresher(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """``queues`` write → trigger → NOTIFY → the callback → the refresher's wake.

    The production callback runs on a real LISTEN connection, so this is the
    end-to-end notification path: it is what makes a cap change reach a running
    fleet without waiting out the fallback poll.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_notify")
    backend = _backend(_settings(dsn=module_pg_schema.pg_dsn, schema=schema))
    callback = _make_queue_control_callback(backend)
    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with backend.subscribe_queue_control_wake() as wake:
            await listener.add_listener(  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type; runtime accepts sync callbacks.
                queue_control_channel(schema), callback
            )
            await _write_cap(clean_pg_conn, schema, queue, 3)
            await asyncio.wait_for(wake.wait(), timeout=15.0)
    finally:
        await listener.close()


async def test_the_reconnect_backfill_reconciles_a_missed_cap_change(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """A reconnect is the window in which queue-config notifications are missed.

    Nothing is LISTENing while the cap is cleared, so only the reconnect's
    backfill wake can explain a converged registry well inside the 300 s
    fallback poll: ``reconnect_notify_conn`` offers every
    ``reconnect_backfill`` entry one simulated wake, and this one reaches the
    queue-cap refresher's own subscription.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_backfill")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 3)
    settings = _settings(dsn=module_pg_schema.pg_dsn, schema=schema, queues=queue)
    backend = _backend(settings)

    class _Conn:
        async def execute(self, *_args: object) -> None:
            return None

        async def add_listener(self, *_args: object) -> None:
            return None

    async def _factory() -> object:
        return _Conn()

    async with _pool(module_pg_schema.pg_dsn) as pool:
        deps = _deps_for(settings, pool)
        deps.notify_conn_factory = cast("Any", _factory)
        deps.owns_notify_conn = True
        shutdown = asyncio.Event()
        task = asyncio.create_task(
            queue_config_refresh_loop(deps, backend, registry, shutdown)  # type: ignore[arg-type]  # Why: PostgresBackend satisfies the Backend protocol; the loop only needs its subscribe seam.
        )
        try:
            await _await_registry_slots(registry, queue, 3)
            await _write_cap(clean_pg_conn, schema, queue, None)
            channels = [
                _NotifyEntry(
                    queue_control_channel(schema),
                    _make_queue_control_callback(backend),
                    reconnect_backfill=True,
                )
            ]
            with structlog.testing.capture_logs():
                await reconnect_notify_conn(deps, backend, channels)
            await _await_registry_absent(registry, queue)
        finally:
            shutdown.set()
            await asyncio.wait_for(task, timeout=15.0)


async def test_the_fallback_poll_covers_a_missed_notification(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """With no wake ever delivered, the bounded poll still converges.

    This is the state of a poll-only deployment (``notify_enabled=False``) and
    of a listener that lost its connection: nothing sets the wake, and the
    interval bounds how long the process can keep serving a stale cap.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_poll")
    registry = RateLimitRegistry()
    await _write_cap(clean_pg_conn, schema, queue, 2)
    settings = _settings(
        dsn=module_pg_schema.pg_dsn,
        schema=schema,
        queues=queue,
        queue_cap_refresh_interval="1",
    )
    async with _pool(module_pg_schema.pg_dsn) as pool:
        deps = _deps_for(settings, pool)
        # InMemoryBackend never emits the queue-configuration wake, so the
        # fallback poll is the only path left.
        backend = InMemoryBackend(clock=FakeClock(_START))
        shutdown = asyncio.Event()
        task = asyncio.create_task(queue_config_refresh_loop(deps, backend, registry, shutdown))
        try:
            await _await_registry_slots(registry, queue, 2)
            await _write_cap(clean_pg_conn, schema, queue, 5)
            await _await_registry_slots(registry, queue, 5)
            await _await_bucket_size(clean_pg_conn, schema, queue, 5)
            assert not any(
                event.is_set()
                for event in backend._queue_control_subscribers  # pyright: ignore[reportPrivateUsage]  # Why: the hint never fired; the poll alone converged.
            )
        finally:
            shutdown.set()
            await asyncio.wait_for(task, timeout=15.0)


# ── The four exit paths ───────────────────────────────────────────────────


class _CountingPool:
    """Pool double that counts checkouts; the refresh seam is doubled beside it."""

    def __init__(self) -> None:
        self.acquire_count = 0

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[object, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature.
        self.acquire_count += 1
        yield object()


def _exit_deps() -> tuple[WorkerDeps, _CountingPool]:
    pool = _CountingPool()
    settings = _settings(
        dsn="postgresql://unused",
        schema="taskq",
        queues="default",
        queue_cap_refresh_interval="1",
    )
    return _deps_for(settings, pool), pool


def _no_change_refresh() -> tuple[SlotSyncTarget, ...]:
    return ()


def _assert_no_task_leaked(known: set[asyncio.Task[Any]]) -> None:
    """No waiter the loop spawned may outlive it.

    The park helper waits on two events, one task each; a leaked one outlives
    its loop and keeps writing state a later generation owns.
    """
    leaked = {task for task in asyncio.all_tasks() - known if not task.done()}
    assert not leaked, f"the loop leaked task(s): {sorted(task.get_name() for task in leaked)}"


async def test_shutdown_exits_with_no_subscriber_or_liveness_left(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shutdown exit: subscription gone, liveness entry forgotten."""
    calls: list[int] = []

    async def _refresh(*_args: object, **_kwargs: object) -> tuple[SlotSyncTarget, ...]:
        calls.append(1)
        return _no_change_refresh()

    monkeypatch.setattr(queue_caps_mod, "refresh_subscribed_queue_caps", _refresh)
    deps, _pool_double = _exit_deps()
    backend = InMemoryBackend(clock=FakeClock(_START))
    shutdown = asyncio.Event()
    known = asyncio.all_tasks()
    task = asyncio.create_task(
        queue_config_refresh_loop(deps, backend, RateLimitRegistry(), shutdown)
    )
    await wait_for_condition(lambda: bool(calls), description="the loop must run its first pass")
    assert backend._queue_control_subscribers  # pyright: ignore[reportPrivateUsage]  # Why: the live subscription is the observable.
    shutdown.set()
    await asyncio.wait_for(task, timeout=15.0)

    assert backend._queue_control_subscribers == set()  # pyright: ignore[reportPrivateUsage]  # Why: the same registry, now released.
    assert "queue_config_refresh" not in deps.liveness.ages()
    _assert_no_task_leaked(known)


async def test_cancellation_exits_with_no_subscriber_left(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A straight task cancel (a sibling crash tearing the group down) releases."""
    entered = asyncio.Event()

    async def _refresh(*_args: object, **_kwargs: object) -> tuple[SlotSyncTarget, ...]:
        entered.set()
        return _no_change_refresh()

    monkeypatch.setattr(queue_caps_mod, "refresh_subscribed_queue_caps", _refresh)
    deps, _pool_double = _exit_deps()
    backend = InMemoryBackend(clock=FakeClock(_START))
    shutdown = asyncio.Event()
    known = asyncio.all_tasks()
    task = asyncio.create_task(
        queue_config_refresh_loop(deps, backend, RateLimitRegistry(), shutdown)
    )
    await asyncio.wait_for(entered.wait(), timeout=15.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert backend._queue_control_subscribers == set()  # pyright: ignore[reportPrivateUsage]  # Why: the released registry.
    assert "queue_config_refresh" not in deps.liveness.ages()
    _assert_no_task_leaked(known)


async def test_a_transient_failure_warns_and_keeps_refreshing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A PG blip must not kill the refresher: the next wake retries it."""
    calls: list[int] = []

    async def _refresh(*_args: object, **_kwargs: object) -> tuple[SlotSyncTarget, ...]:
        calls.append(1)
        raise TimeoutError("pool checkout timed out")

    monkeypatch.setattr(queue_caps_mod, "refresh_subscribed_queue_caps", _refresh)
    deps, _pool_double = _exit_deps()
    backend = InMemoryBackend(clock=FakeClock(_START))
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(
            queue_config_refresh_loop(deps, backend, RateLimitRegistry(), shutdown)
        )
        try:
            await wait_for_condition(
                lambda: len(calls) >= 2,
                description="a transient failure must not stop the refresh loop",
            )
        finally:
            shutdown.set()
            await asyncio.wait_for(task, timeout=15.0)

    assert [entry["event"] for entry in captured].count("queue-cap-refresh-transient") >= 2


async def test_an_unexpected_failure_becomes_fatal_after_the_backstop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A real defect ends the worker instead of retrying it forever."""
    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 2)
    calls: list[int] = []

    async def _refresh(*_args: object, **_kwargs: object) -> tuple[SlotSyncTarget, ...]:
        calls.append(1)
        raise ValueError("not a PG moment")

    monkeypatch.setattr(queue_caps_mod, "refresh_subscribed_queue_caps", _refresh)
    deps, _pool_double = _exit_deps()
    backend = InMemoryBackend(clock=FakeClock(_START))
    shutdown = asyncio.Event()
    task = asyncio.create_task(
        queue_config_refresh_loop(deps, backend, RateLimitRegistry(), shutdown)
    )
    with pytest.raises(ValueError, match="not a PG moment"):
        await asyncio.wait_for(task, timeout=15.0)

    assert calls == [1, 1], "the backstop tolerates (cap - 1) iterations, then re-raises"
    assert backend._queue_control_subscribers == set()  # pyright: ignore[reportPrivateUsage]  # Why: the released registry.
    assert "queue_config_refresh" not in deps.liveness.ages()


# ── The leader backstop ───────────────────────────────────────────────────


async def test_maintenance_leader_run_reconciles_a_direct_cap_edit(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """The production leader composition starts the queue-cap backstop.

    No worker refresh loop exists in this test. A direct SQL edit can therefore
    converge only if ``MaintenanceLeader.run()`` starts its queue-cap arm.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_leader_wiring")
    settings = _settings(
        dsn=module_pg_schema.pg_dsn,
        schema=schema,
        sweep_interval="1",
    )
    async with open_worker_deps(settings) as deps:
        backend = PostgresBackend(
            deps=deps,
            clock=SystemClock(),
            cancellation_grace_period=_LEASE,
            cleanup_grace_period=_LEASE,
        )
        worker_id = new_uuid()
        async with deps.dispatcher_pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=15.0)
            await _write_cap(clean_pg_conn, schema, queue, 3)
            await _await_bucket_size(clean_pg_conn, schema, queue, 3)
        finally:
            shutdown.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_the_leader_reconciles_direct_sql_cap_edits(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """Set, shrink, grow, and clear — with no worker and no notification.

    Each edit is raw SQL, so nothing but the leader's own reconcile can move
    the bucket. The registry is never involved: this writer owns the rows.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_leader")
    await _reset_queue_caps(clean_pg_conn, schema)
    await _write_cap(clean_pg_conn, schema, queue, 3)
    async with _pool(module_pg_schema.pg_dsn) as pool:
        ctx = _leader_context(pool, schema)

        events = await _run_one_leader_batch(ctx)
        assert ("duration", "queue_caps", 0) in events
        assert ("rows", "queue_caps", 1) in events
        assert ("success", "queue_caps", 0) in events
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1, 2]
        # A reconciled bucket is no longer drift: a second batch owes nothing.
        assert ("rows", "queue_caps", 0) in await _run_one_leader_batch(ctx)

        await _write_cap(clean_pg_conn, schema, queue, 1)
        await _run_one_leader_batch(ctx)
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0]

        await _write_cap(clean_pg_conn, schema, queue, 4)
        await _run_one_leader_batch(ctx)
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1, 2, 3]

        await _write_cap(clean_pg_conn, schema, queue, None)
        await _run_one_leader_batch(ctx)
        assert await _bucket_rows(clean_pg_conn, schema, queue) == {}


async def test_the_leader_clears_draining_marks_when_a_grow_covers_held_slots(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """A grow must reactivate surviving held rows, not just recreate free ones."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_regrow_held")
    await _reset_queue_caps(clean_pg_conn, schema)
    await _write_cap(clean_pg_conn, schema, queue, 3)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        async with pool.acquire() as conn:
            await sync_slots_with_conn(
                conn, [SlotSyncTarget(name=_bucket(queue), slots=3)], schema=schema
            )
        reservation = ConcurrencyReservation(
            name=_bucket(queue), slots=3, lease=_LEASE, schema=schema
        )
        acquired: list[tuple[SlotLease, UUID]] = []
        try:
            for _ in range(3):
                worker_id = new_uuid()
                lease = await reservation.acquire(new_uuid(), worker_id, pool)
                acquired.append((lease, worker_id))

            await _write_cap(clean_pg_conn, schema, queue, 1)
            await _run_one_leader_batch(_leader_context(pool, schema))
            rows = await _bucket_rows(clean_pg_conn, schema, queue)
            assert {index for index, (draining, _held) in rows.items() if draining} == {1, 2}

            await _write_cap(clean_pg_conn, schema, queue, 3)
            await _run_one_leader_batch(_leader_context(pool, schema))

            rows = await _bucket_rows(clean_pg_conn, schema, queue)
            assert not any(draining for draining, _held in rows.values()), (
                "the larger cap covers all three surviving rows, so none may remain draining"
            )
        finally:
            for lease, worker_id in acquired:
                await reservation.release(lease, worker_id, pool)


async def test_the_leader_retires_an_expired_draining_row(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """A held surplus row whose lease expired is deleted, not left marked.

    Expiry is abandonment: the acquire hands the row to the next job, so a
    ``draining`` row past its lease can only be retired. Left in place it would
    be row-locked garbage on every dispatch round.
    """
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_expired")
    await _reset_queue_caps(clean_pg_conn, schema)
    await _write_cap(clean_pg_conn, schema, queue, 2)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".reservation_slots '  # noqa: S608  # Why: the schema is the fixture-owned identifier; every value is bound.
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
        "lease_expires_at, draining) "
        "VALUES ($1, $2, $3, $4, clock_timestamp() - INTERVAL '2 hours', "
        "clock_timestamp() - INTERVAL '1 hour', true)",
        _bucket(queue),
        5,
        new_uuid(),
        new_uuid(),
    )
    async with _pool(module_pg_schema.pg_dsn) as pool:
        ctx = _leader_context(pool, schema)
        await _run_one_leader_batch(ctx)

    rows = await _bucket_rows(clean_pg_conn, schema, queue)
    assert sorted(rows) == [0, 1], "the expired draining row must be retired"
    assert not any(draining for draining, _held in rows.values())


async def test_the_leader_rotates_past_drift_it_cannot_retire(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """A permanently-drifting bucket must not starve the queue order behind it.

    The anchor bucket sorts first and its only surplus is a LIVE hold: the
    reconcile cannot retire it, so the bucket reports drift on every pass
    forever. A batch window that always restarted at the beginning of the name
    order would pick the anchor every time and never reach the queues behind
    it; the rotation cursor is what makes them converge.
    """
    schema = module_pg_schema.schema_name
    suffix = new_base62()
    anchor = f"qcap_rot_anchor_{suffix}".lower()
    followers = [f"qcap_rot_{label}_{suffix}".lower() for label in ("b", "c", "d")]
    await _reset_queue_caps(clean_pg_conn, schema)
    await _write_cap(clean_pg_conn, schema, anchor, 1)
    # A live hold above the anchor's cap: drift the reconcile cannot retire.
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".reservation_slots '  # noqa: S608  # Why: the schema is the fixture-owned identifier; every value is bound.
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
        "lease_expires_at, draining) "
        "VALUES ($1, 1, $2, $3, clock_timestamp(), clock_timestamp() + INTERVAL '1 hour', true)",
        _bucket(anchor),
        new_uuid(),
        new_uuid(),
    )
    for queue in followers:
        await _write_cap(clean_pg_conn, schema, queue, 2)

    cursor = ""
    batches = 0
    async with _pool(module_pg_schema.pg_dsn) as pool, pool.acquire() as conn:
        while batches < 20:
            settled = True
            for queue in followers:
                if not await _bucket_rows(conn, schema, queue):
                    settled = False
                    break
            if settled:
                break
            batches += 1
            _, cursor = await reconcile_drifted_queue_caps(
                conn,
                batch_size=1,
                after=cursor,
                schema=schema,
                statement_timeout_ms=2000,
            )
        for queue in followers:
            assert sorted(await _bucket_rows(conn, schema, queue)) == [0, 1], (
                f"{queue} never converged: the rotation starved it behind the anchor"
            )
        anchor_rows = await _bucket_rows(conn, schema, anchor)
        assert anchor_rows[1][1] is True, (
            "the anchor's live hold must survive the reconcile: a shrink never preempts a holder"
        )

    assert batches < 20, "the rotation must cover the backlog in bounded batches"
