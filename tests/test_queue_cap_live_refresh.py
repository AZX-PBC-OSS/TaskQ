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

The last section assembles the whole operator journey rather than one writer:
a live ``_main`` worker fleet consuming a real queue with jobs held in flight,
driven through the real Admin UI ``POST /queues/{queue}/max-concurrent`` route
and the real ``taskq queues set-max-concurrent`` command against the migrated
database, with the page's held/draining counts and the leader's direct-SQL
backstop asserted around them.
"""

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

import asyncpg
import httpx
import pytest
import structlog.testing
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq import TaskQ
from taskq._ids import new_base62, new_uuid
from taskq.actor import actor
from taskq.backend._protocol import QueueMode
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.cli import app as cli_app
from taskq.constants import QUEUE_CONCURRENCY_PREFIX, queue_control_channel
from taskq.context import JobContext
from taskq.exceptions import ReservationUnavailable
from taskq.obs import get_logger
from taskq.ratelimit.composition import ReservationHandle
from taskq.ratelimit.refs import QueuePartitionPolicy
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import (
    ConcurrencyReservation,
    SlotLease,
    SlotSyncTarget,
    sync_slots_with_conn,
)
from taskq.settings import WorkerSettings
from taskq.testing.assertions import plain_cli_output, wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.pg import create_worker
from taskq.worker import _leader_sweeps
from taskq.worker import _transient as transient_mod
from taskq.worker import queue_caps as queue_caps_mod
from taskq.worker._consumer import (
    _acquire_for_actor_with_denial_retry,
    _wait_for_bucket_release,
)
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.leader import MaintenanceLeader
from taskq.worker.notify import (
    _make_queue_control_callback,  # pyright: ignore[reportPrivateUsage]  # Why: the production callback is the listener half under test.
    _NotifyEntry,  # pyright: ignore[reportPrivateUsage]  # Why: the production registry entry shape is what the reconnect backfill walks.
    reconnect_notify_conn,
)
from taskq.worker.queue_caps import (
    QueueAdmissionConfig,
    queue_config_refresh_loop,
    read_queue_admission_configs,
    reconcile_drifted_queue_caps,
    reconcile_queue_cap_registry,
    refresh_subscribed_queue_caps,
    warn_queue_partition_footguns,
)
from taskq.worker.queue_ops import set_queue_max_concurrent
from taskq.worker.run import _main
from tests.web_admin._fixtures import (
    QUEUE_DRAINING_BADGE_RE,
    admin_app,
    get_csrf_then_post,
    queue_cap_cell_markup,
    render_queues_page,
    set_admin_test_env,
)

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


def _admission_config(
    queue: str,
    *,
    max_concurrent: int | None = None,
    mode: QueueMode = "strict_fifo",
    max_concurrent_per_key: int | None = None,
) -> QueueAdmissionConfig:
    """One queue's stored admission configuration, as the single read returns it."""
    return QueueAdmissionConfig(
        name=queue,
        mode=mode,
        max_concurrent=max_concurrent,
        max_concurrent_per_key=max_concurrent_per_key,
    )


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


async def test_clearing_a_cap_during_denial_retry_admits_the_waiting_dispatch(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Clearing a queue cap while a dispatch is parked on a denial retry must
    admit the waiting dispatch uncapped rather than raising ``KeyError``."""
    schema = module_pg_schema.schema_name
    queue = _unique_queue("qcap_clear_retry")
    bucket = _bucket(queue)
    registry = RateLimitRegistry()
    await set_queue_max_concurrent(clean_pg_conn, queue, 1, schema=schema)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        await refresh_subscribed_queue_caps(
            pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
        )
        reservation = registry.get_reservation(bucket)
        holder_worker = new_uuid()
        holder = await reservation.acquire(new_uuid(), holder_worker, pool)
        try:
            with structlog.testing.capture_logs() as captured:
                task = asyncio.create_task(
                    _acquire_for_actor_with_denial_retry(
                        registry,
                        rate_limits=(),
                        reservations=[bucket],
                        job_id=new_uuid(),
                        worker_id=new_uuid(),
                        payload=None,
                        redis_client=None,
                        pg_pool=pool,
                        clock=SystemClock(),
                        settings=None,
                        job_log=get_logger("test.queue_cap_clear_retry"),
                        wait_for_release=_wait_for_bucket_release,
                    )
                )
                try:
                    await wait_for_condition(
                        lambda: any(
                            entry.get("event") == "reservation-denial-local-retry"
                            for entry in captured
                        ),
                        description="denied acquire must enter the local denial-retry loop",
                        timeout=5.0,
                    )
                    assert not task.done(), "denied acquire must still be retrying before clear"

                    await set_queue_max_concurrent(clean_pg_conn, queue, None, schema=schema)
                    await refresh_subscribed_queue_caps(
                        pool, registry, [queue], lease=_LEASE, schema=schema, acquire_timeout=5.0
                    )

                    acquired = await asyncio.wait_for(task, timeout=15.0)
                finally:
                    if not task.done():
                        task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await task
            assert acquired == [], (
                "a cleared queue cap leaves no reservation slot to acquire; the job proceeds"
            )
        finally:
            await reservation.release(holder, holder_worker, pool)


async def test_partial_refresh_failure_preserves_registry_for_committed_buckets(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """When a multi-bucket refresh commits the first bucket in PostgreSQL and
    fails on the second, only the uncommitted bucket's registry entry reverts."""
    schema = module_pg_schema.schema_name
    first_queue = _unique_queue("qcap_part_a")
    second_queue = _unique_queue("qcap_part_b")
    unattempted_queue = _unique_queue("qcap_part_c")
    queues = [first_queue, second_queue, unattempted_queue]
    registry = RateLimitRegistry()
    for queue in queues:
        await _write_cap(clean_pg_conn, schema, queue, 2)

    async with _pool(module_pg_schema.pg_dsn) as pool:
        await refresh_subscribed_queue_caps(
            pool, registry, queues, lease=_LEASE, schema=schema, acquire_timeout=5.0
        )
        for queue in queues:
            await _write_cap(clean_pg_conn, schema, queue, 1)

        class _FailSecondSyncConn:
            def __init__(self, inner: asyncpg.Connection) -> None:
                self._inner = inner
                self._sync_calls = 0

            async def fetch(self, query: str, *args: object) -> Any:
                if "reservation_slots" in query:
                    self._sync_calls += 1
                    if self._sync_calls == 2:
                        raise TimeoutError("second bucket sync interrupted")
                return await self._inner.fetch(query, *args)

        class _FailSecondSyncAcquire:
            def __init__(self, inner_cm: Any) -> None:
                self._inner_cm = inner_cm

            async def __aenter__(self) -> _FailSecondSyncConn:
                conn = await self._inner_cm.__aenter__()
                return _FailSecondSyncConn(conn)

            async def __aexit__(self, *exc_info: object) -> Any:
                return await self._inner_cm.__aexit__(*exc_info)

        class _FailSecondSyncPool:
            def __init__(self, inner: asyncpg.Pool) -> None:
                self._inner = inner

            def acquire(self, *, timeout: float | None = None) -> _FailSecondSyncAcquire:
                return _FailSecondSyncAcquire(self._inner.acquire(timeout=timeout))

        with pytest.raises(TimeoutError, match="second bucket sync interrupted"):
            await refresh_subscribed_queue_caps(
                _FailSecondSyncPool(pool),  # pyright: ignore[reportArgumentType]  # Why: forwards asyncpg.Pool.acquire for the fault-injection seam.
                registry,
                queues,
                lease=_LEASE,
                schema=schema,
                acquire_timeout=5.0,
            )

    assert sorted(await _bucket_rows(clean_pg_conn, schema, first_queue)) == [0]
    assert sorted(await _bucket_rows(clean_pg_conn, schema, second_queue)) == [0, 1]
    assert sorted(await _bucket_rows(clean_pg_conn, schema, unattempted_queue)) == [0, 1]
    assert registry.get_reservation(_bucket(first_queue)).slots == 1, (
        "the first bucket already committed in PostgreSQL and must not revert in the registry"
    )
    assert registry.get_reservation(_bucket(second_queue)).slots == 2, (
        "the failed second bucket must revert so the next refresh pass retries it"
    )
    assert registry.get_reservation(_bucket(unattempted_queue)).slots == 2, (
        "the queue after the failed bucket was never attempted and must keep its prior entry"
    )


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
        registry,
        queues,
        {
            "alpha": _admission_config("alpha", max_concurrent=2),
            "gamma": _admission_config("gamma", max_concurrent=3),
        },
        lease=_LEASE,
        schema="taskq",
    )
    assert registry.get_reservation(_bucket("alpha")).slots == 2
    assert not registry.has_reservation(_bucket("beta"))
    assert registry.get_reservation(_bucket("gamma")).slots == 3
    assert first == (
        SlotSyncTarget(name=_bucket("alpha"), slots=2),
        SlotSyncTarget(name=_bucket("gamma"), slots=3),
    )

    second = reconcile_queue_cap_registry(
        registry,
        queues,
        {"alpha": _admission_config("alpha", max_concurrent=5)},
        lease=_LEASE,
        schema="taskq",
    )
    assert registry.get_reservation(_bucket("alpha")).slots == 5
    assert not registry.has_reservation(_bucket("gamma"))
    # The grown cap asks for five rows; the cleared one drains its bucket.
    assert second == (
        SlotSyncTarget(name=_bucket("alpha"), slots=5),
        SlotSyncTarget.drained(_bucket("gamma")),
    )


async def test_read_queue_admission_configs_reports_one_row_per_stored_queue(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """The single read answers every admission field, capped or not.

    A present row answers whether or not it is capped (the caller needs its
    mode and per-partition budget from the same read), and an unknown queue is
    absent so the caller applies the defaults rather than inventing a row.
    """
    schema = module_pg_schema.schema_name
    capped = _unique_queue("qcap_read")
    capped_per_key = _unique_queue("qcap_read_per_key")
    uncapped = _unique_queue("qcap_read_null")
    await _write_cap(clean_pg_conn, schema, capped, 7)
    await _write_cap(clean_pg_conn, schema, uncapped, None)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '  # noqa: S608  # Why: the schema is the fixture-owned identifier; every value is bound.
        "VALUES ($1, 'round_robin', 3)",
        capped_per_key,
    )

    configs = await read_queue_admission_configs(
        clean_pg_conn, [capped, uncapped, capped_per_key, "never_configured"], schema=schema
    )

    assert set(configs) == {capped, uncapped, capped_per_key}
    assert configs[capped].max_concurrent == 7
    assert configs[capped].max_concurrent_per_key is None
    assert configs[uncapped].max_concurrent is None
    assert configs[capped_per_key].mode == "round_robin"
    assert configs[capped_per_key].max_concurrent_per_key == 3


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


# ── The assembled operator → fleet journey ────────────────────────────────
#
# Every test above pins one writer. These assemble the system the operator
# actually drives: a live ``_main`` worker fleet consuming a real queue with
# jobs held open inside the actor body, the real Admin UI route and the real
# CLI command against the migrated database, the page's held/draining census,
# and the maintenance leader's backstop for a raw SQL edit. Nothing here
# substitutes a collaborator inside the system: the database, the trigger,
# the worker's own loops, the admin router and the CLI are all production
# code. The only stand-ins are the actor body's release gates (a deterministic
# "work is still running" signal) and, in the leader test, the arm's metric
# sink, captured through the same sample helper the writer-level tests use.

_LIVE_QUEUE = "qcap_e2e_live"
_LIVE_TAG = f"{_LIVE_QUEUE}_jobs"


class _CapHolderPayload(BaseModel):
    marker: str = ""


class _HoldGates:
    """Release gates for the held actor body, keyed by job id.

    Keyed state, never one shared "release everything" flag: a test retires
    exactly the holders it means to (the surplus above a shrunken cap) and
    leaves the others running.
    """

    def __init__(self) -> None:
        self.release: dict[UUID, asyncio.Event] = {}

    def reset(self) -> None:
        self.release.clear()

    def gate(self, job_id: UUID) -> asyncio.Event:
        return self.release.setdefault(job_id, asyncio.Event())

    def release_job(self, job_id: UUID) -> None:
        self.gate(job_id).set()

    def release_all(self) -> None:
        for event in self.release.values():
            event.set()


_HOLD_GATES = _HoldGates()


@actor(name="queue_cap_holder", queue=_LIVE_QUEUE)
async def queue_cap_holder(
    payload: _CapHolderPayload, ctx: JobContext[_CapHolderPayload]
) -> dict[str, str]:
    """A real job body the test can hold open, so its slot stays actively held."""
    await _HOLD_GATES.gate(ctx.job_id).wait()
    return {"marker": payload.marker}


_LIVE_ACTORS: dict[str, Any] = {"queue_cap_holder": queue_cap_holder}


def _live_settings(dsn: str, schema: str) -> WorkerSettings:
    """Worker settings for a live fleet: real PG, prompt dispatch, short fallbacks."""
    return WorkerSettings.load_from_dict(
        {
            "pg_dsn": dsn,
            "schema_name": schema,
            "queues": _LIVE_QUEUE,
            "max_concurrency": "6",
            # NOTIFY is on (the default), so this is the dispatch round's
            # fallback cadence: a small interval keeps a round prompt when only
            # the table changed (a cap write fires the queue-control channel,
            # not the wake channel).
            "notify_poll_interval": "0.5",
            # The bounded fallback poll, so a missed wake costs latency rather
            # than hanging the test; the notification path itself is pinned by
            # the wake tests above.
            "queue_cap_refresh_interval": "1",
            "sweep_interval": "1",
            "health_socket_path": unique_health_sock_path("queue_cap_e2e"),
        }
    )


@asynccontextmanager
async def _live_worker(
    settings: WorkerSettings, registry: RateLimitRegistry
) -> AsyncGenerator[None, None]:
    """Run the real worker entry point on *settings* for the test's lifetime.

    ``_main`` is production's bootstrap: it registers the worker, syncs the
    actor_config rows, opens its own pools and notify connection, and spawns
    the producer, consumers, refresh loop and maintenance leader. Nothing
    inside it is substituted; the registry is owned by the test so the live
    refresh is observable.
    """

    async def _runner() -> int:
        with contextlib.suppress(asyncio.CancelledError):
            return await _main(settings, actor_registry=_LIVE_ACTORS, rate_limit_registry=registry)
        return 0

    task = asyncio.create_task(_runner(), name="queue-cap-e2e-worker")
    try:
        yield
    finally:
        _HOLD_GATES.release_all()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=60.0)


async def _await_worker_registered(conn: asyncpg.Connection, schema: str, queue: str) -> None:
    async def _registered() -> bool:
        return bool(
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".workers '  # noqa: S608  # Why: the schema is the fixture-owned identifier; the queue is bound.
                "WHERE queues @> ARRAY[$1::text]",
                queue,
            )
        )

    await wait_for_condition(
        _registered,
        description=f"a live worker must register itself for queue {queue!r}",
        timeout=30.0,
    )


async def _await_leader_elected(conn: asyncpg.Connection, schema: str) -> None:
    async def _elected() -> bool:
        return bool(
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".maintenance_leader'  # noqa: S608  # Why: the schema is the fixture-owned identifier.
            )
        )

    await wait_for_condition(
        _elected,
        description="the live worker must win the maintenance-leader election",
        timeout=30.0,
    )


async def _enqueue_held(client: TaskQ, marker: str) -> UUID:
    handle = await client.enqueue(
        queue_cap_holder, _CapHolderPayload(marker=marker), tags=[_LIVE_TAG]
    )
    # Create the gate at enqueue time, so a job that has not started yet is
    # still covered by a later ``release_all``: the actor finds its gate
    # already set instead of parking on a fresh one nobody owns.
    _HOLD_GATES.gate(handle.job_id)
    return handle.job_id


async def _live_job_count(conn: asyncpg.Connection, schema: str, queue: str, status: str) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: the schema is the fixture-owned identifier; every value is bound.
            "WHERE queue = $1 AND status::text = $2 AND tags @> ARRAY[$3::text]",
            queue,
            status,
            _LIVE_TAG,
        )
    )


async def _await_live_job_count(
    conn: asyncpg.Connection,
    schema: str,
    queue: str,
    status: str,
    want: int,
    *,
    description: str,
) -> None:
    async def _settled() -> bool:
        return await _live_job_count(conn, schema, queue, status) == want

    await wait_for_condition(_settled, description=description, timeout=30.0)


async def _job_status(conn: asyncpg.Connection, schema: str, job_id: UUID) -> str | None:
    return cast(
        "str | None",
        await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: the schema is the fixture-owned identifier; the id is bound.
            job_id,
        ),
    )


async def _await_job_status(
    conn: asyncpg.Connection, schema: str, job_id: UUID, status: str
) -> None:
    async def _settled() -> bool:
        return await _job_status(conn, schema, job_id) == status

    await wait_for_condition(
        _settled,
        description=f"job {job_id} must reach {status!r}",
        timeout=30.0,
    )


async def _await_exactly_one_running(
    conn: asyncpg.Connection, schema: str, job_ids: list[UUID]
) -> None:
    """Wait until exactly one of *job_ids* is running.

    The shape a partly-free bucket produces: one admitted job. A dispatch
    round may over-claim its admission window (the cap gate is a damper, not
    the authority) and the loser is denied on acquire and snoozed, so the
    settled state is one running job and no second one.
    """

    async def _settled() -> bool:
        statuses = [await _job_status(conn, schema, job_id) for job_id in job_ids]
        return statuses.count("running") == 1

    await wait_for_condition(
        _settled,
        description=f"exactly one of {job_ids} must be admitted by the freed in-cap slot",
        timeout=30.0,
    )


async def _await_bucket_all_held(
    conn: asyncpg.Connection, schema: str, queue: str, indices: list[int]
) -> None:
    """Wait until *queue*'s bucket is exactly *indices*, all held and none draining.

    A claim marks the job running before its slot acquire lands, so a bucket
    read immediately after a running-count wait can still show a free row;
    this is the settle point for "the cap is fully occupied".
    """

    async def _settled() -> bool:
        rows = await _bucket_rows(conn, schema, queue)
        return sorted(rows) == indices and all(
            held and not draining for draining, held in rows.values()
        )

    await wait_for_condition(
        _settled,
        description=f"{queue!r}'s bucket must be fully held as {indices}",
        timeout=30.0,
    )


async def _bucket_holders(
    conn: asyncpg.Connection, schema: str, queue: str
) -> dict[int, UUID | None]:
    rows = await conn.fetch(
        f'SELECT slot_index, job_id FROM "{schema}".reservation_slots '  # noqa: S608  # Why: the schema is the fixture-owned identifier; the bucket name is bound.
        "WHERE bucket_name = $1 ORDER BY slot_index",
        _bucket(queue),
    )
    return {int(row["slot_index"]): cast("UUID | None", row["job_id"]) for row in rows}


async def _await_bucket_indices(
    conn: asyncpg.Connection, schema: str, queue: str, indices: list[int]
) -> None:
    async def _settled() -> bool:
        return sorted(await _bucket_rows(conn, schema, queue)) == indices

    await wait_for_condition(
        _settled,
        description=f"{queue!r}'s bucket must hold exactly slot(s) {indices}",
        timeout=30.0,
    )


async def _live_stored_cap(conn: asyncpg.Connection, schema: str, queue: str) -> int | None:
    return cast(
        "int | None",
        await conn.fetchval(
            f'SELECT max_concurrent FROM "{schema}".queues WHERE name = $1',  # noqa: S608  # Why: the schema is the fixture-owned identifier; the name is bound.
            queue,
        ),
    )


async def _cap_audit_entries(conn: asyncpg.Connection, schema: str) -> list[dict[str, Any]]:
    """The Admin UI cap writes in ``admin_audit``, oldest first."""
    rows = await conn.fetch(
        f'SELECT target_id, detail FROM "{schema}".admin_audit '  # noqa: S608  # Why: the schema is the fixture-owned identifier; the action is bound.
        "WHERE action = $1 ORDER BY id",
        "queue.set_max_concurrent",
    )
    entries: list[dict[str, Any]] = []
    for row in rows:
        detail = row["detail"]
        if isinstance(detail, str):
            detail = json.loads(detail)
        entries.append({"target_id": row["target_id"], "detail": detail})
    return entries


def _live_admin_app(pool: asyncpg.Pool, schema: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    """The real admin app on the module pool, with its mutation gate enabled.

    ``create_router`` loads ``TaskQSettings`` itself, so the shared test
    environment is applied before the build - ``set_admin_test_env`` is the
    same definition the admin suite's autouse fixture calls.
    """
    pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
    set_admin_test_env(monkeypatch)
    return admin_app(pool, schema)


async def _post_cap(app: Any, queue: str, action: str, value: int | None = None) -> httpx.Response:
    data = {"action": action}
    if value is not None:
        data["max_concurrent"] = str(value)
    return await get_csrf_then_post(app, "/queues", f"/queues/{queue}/max-concurrent", data)


def _run_queues_cli(args: list[str]) -> Any:
    """Invoke the real CLI app; the caller runs it off the event loop."""
    return CliRunner().invoke(cli_app, args)


async def test_the_admin_cap_surface_drives_a_live_fleet_through_shrink_and_clear(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One live fleet, one queue, the whole operator journey on real PostgreSQL.

    The Admin UI sets a cap, four held jobs fill it, a shrink retires the two
    surplus slots until draining is zero without re-acquiring them, a freed
    in-cap slot still serves work, and clearing the cap makes the same
    already-running worker fleet uncapped - no restart anywhere.
    """
    schema = module_pg_schema.schema_name
    queue = _LIVE_QUEUE
    _HOLD_GATES.reset()
    app = _live_admin_app(module_pg_pool, schema, monkeypatch)
    registry = RateLimitRegistry()
    settings = _live_settings(module_pg_schema.pg_dsn, schema)

    async with (
        _live_worker(settings, registry),
        TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as client,
    ):
        await _await_worker_registered(clean_pg_conn, schema, queue)

        # 1. The real Admin UI route sets the cap. The audit row, the stored
        #    row and the slot bucket must all be there afterwards: one
        #    committed transaction, none of the three optional.
        response = await _post_cap(app, queue, "set", 4)
        assert response.status_code == 303, response.text
        assert await _live_stored_cap(clean_pg_conn, schema, queue) == 4
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1, 2, 3]
        await _await_registry_slots(registry, queue, 4)

        # Four real jobs run and hold every slot of the cap.
        for index in range(4):
            await _enqueue_held(client, f"hold-{index}")
        await _await_live_job_count(
            clean_pg_conn,
            schema,
            queue,
            "running",
            4,
            description="four held jobs must occupy the whole cap",
        )
        await _await_bucket_all_held(clean_pg_conn, schema, queue, [0, 1, 2, 3])

        # 2. Shrink while the surplus is actively held: the two slots above
        #    the new cap stay with their holders and are marked draining.
        response = await _post_cap(app, queue, "set", 2)
        assert response.status_code == 303, response.text
        rows = await _bucket_rows(clean_pg_conn, schema, queue)
        assert sorted(rows) == [0, 1, 2, 3], (
            "the shrink must keep the held surplus rows, not delete or free them"
        )
        assert {index for index, (draining, _held) in rows.items() if draining} == {2, 3}
        assert all(held for _draining, held in rows.values())
        await _await_registry_slots(registry, queue, 2)

        audit = await _cap_audit_entries(clean_pg_conn, schema)
        assert [entry["detail"] for entry in audit] == [
            {"max_concurrent": 4, "queue": queue},
            {"max_concurrent": 2, "queue": queue},
        ], "the audit trail must carry each accepted cap, atomically with its write"
        assert {entry["target_id"] for entry in audit} == {queue}

        html = await render_queues_page(app)
        assert queue_cap_cell_markup(2) in html
        assert "4 held" in html
        badge = QUEUE_DRAINING_BADGE_RE.search(html)
        assert badge is not None and badge.group(1) == "2", (
            "GET /queues must surface the two slots still held above the shrunken cap"
        )

        # The fleet now dispatches nothing above the shrunken cap: the
        # cap's headroom is zero, so the queued work stays pending until an
        # in-cap slot frees - the shrunken cap is what live dispatch measures.
        # (Settled below: _await_exactly_one_running after a slot frees is
        # the assertion that proves the fleet admits exactly one.)
        queued = [await _enqueue_held(client, f"queued-{index}") for index in range(2)]
        for job_id in queued:
            await _await_job_status(clean_pg_conn, schema, job_id, "pending")

        # 2b. The surplus holders finish: their draining rows are deleted, so
        #     the surplus can never be re-acquired, and draining returns to 0.
        holders = await _bucket_holders(clean_pg_conn, schema, queue)
        surplus = [holders[2], holders[3]]
        assert all(job_id is not None for job_id in surplus)
        for job_id in surplus:
            _HOLD_GATES.release_job(cast("UUID", job_id))
        await _await_bucket_indices(clean_pg_conn, schema, queue, [0, 1])
        remaining = await _bucket_rows(clean_pg_conn, schema, queue)
        assert remaining == {0: (False, True), 1: (False, True)}, (
            "the released surplus must leave no row behind for a later acquire"
        )

        html = await render_queues_page(app)
        assert QUEUE_DRAINING_BADGE_RE.search(html) is None, (
            "the draining count must return to 0 once the surplus holders released"
        )

        # 2c. A freed in-cap slot still serves work, and it serves exactly
        #     one: the bucket holds two rows, so the queued pair cannot both
        #     be admitted - the fleet is enforcing the new cap, not wedged at
        #     it and not secretly back at the old one.
        holders = await _bucket_holders(clean_pg_conn, schema, queue)
        _HOLD_GATES.release_job(cast("UUID", holders[0]))
        await _await_exactly_one_running(clean_pg_conn, schema, queued)
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1], (
            "the shrunken bucket must never grow back to the old cap's slot set"
        )

        # 3. Clear the cap through the same Admin UI route: the stored row is
        #    NULL, the audit row records the clear, and the live holders are
        #    marked draining as their bucket retires.
        response = await _post_cap(app, queue, "clear")
        assert response.status_code == 303, response.text
        assert await _live_stored_cap(clean_pg_conn, schema, queue) is None
        cleared = await _bucket_rows(clean_pg_conn, schema, queue)
        assert sorted(cleared) == [0, 1]
        assert all(draining and held for draining, held in cleared.values()), (
            "a cleared cap keeps its live holders marked, never free to re-acquire"
        )
        await _await_registry_absent(registry, queue)

        audit = await _cap_audit_entries(clean_pg_conn, schema)
        assert audit[-1]["detail"] == {"max_concurrent": None, "queue": queue}

        html = await render_queues_page(app)
        assert "unlimited" in html
        badge = QUEUE_DRAINING_BADGE_RE.search(html)
        assert badge is not None and badge.group(1) == "2", (
            "a cleared cap still has work above it; the page must keep it visible"
        )

        # 3b. The same fleet is uncapped: six jobs run at once on a worker
        #     whose local bound is six, which a still-registered two-slot cap
        #     could never admit.
        _HOLD_GATES.release_all()
        await _await_live_job_count(
            clean_pg_conn,
            schema,
            queue,
            "running",
            0,
            description="the cleared cap's holders must finish before the burst",
        )
        await _await_bucket_indices(clean_pg_conn, schema, queue, [])
        for index in range(6):
            await _enqueue_held(client, f"uncapped-{index}")
        await _await_live_job_count(
            clean_pg_conn,
            schema,
            queue,
            "running",
            6,
            description="the cleared cap must let the whole local fleet run at once",
        )


async def test_the_cli_grow_reaches_a_live_fleet_without_a_restart(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq queues set-max-concurrent`` on the real DSN, live fleet included.

    The real command loads real settings, opens its own PostgreSQL connection
    and commits the transactional setter. The already-running worker admits
    the two extra slots it was never restarted to learn about.
    """
    schema = module_pg_schema.schema_name
    queue = _LIVE_QUEUE
    _HOLD_GATES.reset()
    registry = RateLimitRegistry()
    await set_queue_max_concurrent(clean_pg_conn, queue, 2, schema=schema)
    settings = _live_settings(module_pg_schema.pg_dsn, schema)
    monkeypatch.setenv("TASKQ_PG_DSN", module_pg_schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)

    async with (
        _live_worker(settings, registry),
        TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as client,
    ):
        await _await_worker_registered(clean_pg_conn, schema, queue)
        await _await_registry_slots(registry, queue, 2)

        for index in range(2):
            await _enqueue_held(client, f"held-{index}")
        await _await_live_job_count(
            clean_pg_conn,
            schema,
            queue,
            "running",
            2,
            description="the seeded cap must be enforced by the live fleet",
        )
        await _await_bucket_all_held(clean_pg_conn, schema, queue, [0, 1])
        # Two more jobs are queued behind the full cap; they are the work the
        # raise below must admit. The bucket is fully held first, so a dispatch
        # round cannot claim them into the acquire-denied path.
        queued = [await _enqueue_held(client, f"queued-{index}") for index in range(2)]
        for job_id in queued:
            await _await_job_status(clean_pg_conn, schema, job_id, "pending")

        cli_result = await asyncio.to_thread(
            _run_queues_cli,
            ["queues", "set-max-concurrent", queue, "--max-concurrent", "4"],
        )

        assert cli_result.exit_code == 0, cli_result.stderr
        assert "max_concurrent=4" in plain_cli_output(cli_result.output)
        assert await _live_stored_cap(clean_pg_conn, schema, queue) == 4
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0, 1, 2, 3]
        await _await_registry_slots(registry, queue, 4)

        await _await_live_job_count(
            clean_pg_conn,
            schema,
            queue,
            "running",
            4,
            description="the raised cap must admit the queued pair without a restart",
        )
        await _await_bucket_all_held(clean_pg_conn, schema, queue, [0, 1, 2, 3])
        rows = await _bucket_rows(clean_pg_conn, schema, queue)
        assert not any(draining for draining, _held in rows.values())


async def test_the_leader_backstop_reconciles_a_direct_sql_edit_on_a_live_fleet(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raw SQL cap edit on an unconsumed queue converges through ``leader.queue_caps``.

    The live worker consumes only ``_LIVE_QUEUE``, so nothing in its refresh
    loop reads the other queue - only the maintenance leader that
    ``_main`` starts reconciles it. Duration and row-count telemetry are
    captured from the arm's own sample stream.
    """
    schema = module_pg_schema.schema_name
    queue = _LIVE_QUEUE
    unconsumed = f"{queue}_idle"
    _HOLD_GATES.reset()
    registry = RateLimitRegistry()
    await set_queue_max_concurrent(clean_pg_conn, queue, 1, schema=schema)
    await set_queue_max_concurrent(clean_pg_conn, unconsumed, 3, schema=schema)
    settings = _live_settings(module_pg_schema.pg_dsn, schema)
    events = _record_sweep_samples(monkeypatch)

    async with _live_worker(settings, registry):
        await _await_leader_elected(clean_pg_conn, schema)
        sampled_before = len(events)

        # The raw edit no operator helper performs: no slot row moves.
        await _write_cap(clean_pg_conn, schema, unconsumed, 1)
        await _await_bucket_indices(clean_pg_conn, schema, unconsumed, [0])
        # The arm samples its duration and row count in the batch's ``finally``,
        # which runs after the reconcile call returns, so wait for the sample
        # rather than racing it with an immediate slice.
        await wait_for_condition(
            lambda: ("rows", "queue_caps", 1) in events[sampled_before:],
            description="the leader must sample the one reconciled bucket",
            timeout=30.0,
        )

        sampled = events[sampled_before:]
        assert any(kind == "duration" for kind, _name, _count in sampled), (
            "the leader must sample the arm's duration on the reconcile batch"
        )

        # The worker's own subscribed bucket was already consistent, so the
        # backstop left it alone rather than churning it.
        assert sorted(await _bucket_rows(clean_pg_conn, schema, queue)) == [0]


# ── The partition policy the same read publishes ─────────────────────────


async def test_refresh_publishes_the_per_partition_policy_of_every_read_queue(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """One read answers both admission dimensions: the queue-cap reconcile and
    the per-partition policy (mode + ``max_concurrent_per_key``) the dispatch and
    workflow paths enforce with no query of their own. A requested queue with no
    row publishes the defaults; an unrequested queue remains unread."""
    schema = module_pg_schema.schema_name
    partitioned = _unique_queue("qcap_part")
    defaulted = _unique_queue("qcap_default")
    unread = _unique_queue("qcap_unread")
    registry = RateLimitRegistry()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '  # noqa: S608  # Why: the schema is the fixture-owned identifier; values are bound.
        "VALUES ($1, 'round_robin', 3)",
        partitioned,
    )

    async with _pool(module_pg_schema.pg_dsn) as pool:
        await refresh_subscribed_queue_caps(
            pool,
            registry,
            [partitioned, defaulted],
            lease=_LEASE,
            schema=schema,
            acquire_timeout=5.0,
        )

        policy = registry.queue_partition_policy(partitioned)
        assert policy is not None
        assert policy.mode == "round_robin"
        assert policy.max_concurrent_per_key == 3
        ref = registry.partition_admission_ref(partitioned, "tenant-a", lease=_LEASE)
        assert ref is not None and ref.slots == 3
        assert registry.queue_partition_policy(unread) is None
        default_policy = registry.queue_partition_policy(defaulted)
        assert default_policy is not None
        assert default_policy.mode == "strict_fifo"
        assert default_policy.max_concurrent_per_key is None
        with structlog.testing.capture_logs() as captured:
            warn_queue_partition_footguns(registry, defaulted, "tenant-a")
        assert [event["event"] for event in captured] == [
            "queue-fairness-key-ignored-on-strict-fifo"
        ], (
            "a requested queue with no stored row is known to use the strict-FIFO "
            "default; its fairness-key warning must not disappear with the row"
        )

        # A clear reaches the policy in the same pass that drops the cap, so the
        # very next dispatch stops building a partition term for the queue.
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".queues SET max_concurrent_per_key = NULL WHERE name = $1',  # noqa: S608  # Why: fixture-owned schema; the queue is bound.
            partitioned,
        )
        await refresh_subscribed_queue_caps(
            pool, registry, [partitioned], lease=_LEASE, schema=schema, acquire_timeout=5.0
        )

    cleared = registry.queue_partition_policy(partitioned)
    assert cleared is not None and cleared.max_concurrent_per_key is None
    assert registry.partition_admission_ref(partitioned, "tenant-a", lease=_LEASE) is None


# ── The two silent footguns ──────────────────────────────────────────────


def _publish_policy(
    registry: RateLimitRegistry, queue: str, *, mode: str, budget: int | None
) -> None:
    registry.set_queue_partition_policies(
        {queue: QueuePartitionPolicy(mode=mode, max_concurrent_per_key=budget)}
    )


def test_a_fairness_key_on_a_strict_fifo_queue_warns_once_per_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The key is silently inert on a strict-FIFO queue; the warning is the only
    signal, so it fires - once per queue per window, never carrying the key."""
    monkeypatch.setattr(queue_caps_mod, "_partition_footgun_warned", {})
    times = iter([0.0, 0.0, queue_caps_mod._QUEUE_PARTITION_FOOTGUN_LOG_WINDOW_S])
    monkeypatch.setattr(queue_caps_mod, "monotonic", lambda: next(times))
    registry = RateLimitRegistry()
    _publish_policy(registry, "orders", mode="strict_fifo", budget=None)

    with structlog.testing.capture_logs() as captured:
        warn_queue_partition_footguns(registry, "orders", "tenant-secret")
        warn_queue_partition_footguns(registry, "orders", "tenant-secret")
        warn_queue_partition_footguns(registry, "orders", "tenant-secret")

    events = [e for e in captured if e.get("event") == "queue-fairness-key-ignored-on-strict-fifo"]
    assert len(events) == 2, (
        "the second occurrence inside the window is silent; the first occurrence "
        "after it warns again rather than suppressing the footgun forever"
    )
    assert events[0]["queue"] == "orders"
    assert "tenant-secret" not in repr(events)


def test_unkeyed_claims_on_a_round_robin_queue_warn_once_per_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every unkeyed row claims in the single ``'__null__'`` partition, so the
    queue round-robins over one bucket. That is worth a line - per queue, not
    per job."""
    monkeypatch.setattr(queue_caps_mod, "_partition_footgun_warned", {})
    registry = RateLimitRegistry()
    registry.set_queue_partition_policies(
        {
            "orders": QueuePartitionPolicy(mode="round_robin", max_concurrent_per_key=2),
            "other": QueuePartitionPolicy(mode="round_robin", max_concurrent_per_key=2),
        }
    )

    with structlog.testing.capture_logs() as captured:
        warn_queue_partition_footguns(registry, "orders", None)
        warn_queue_partition_footguns(registry, "orders", None)
        warn_queue_partition_footguns(registry, "other", None)

    events = [e for e in captured if e.get("event") == "queue-round-robin-unkeyed-claims"]
    assert [e["queue"] for e in events] == ["orders", "other"], (
        "one line per queue per window: the first queue's repeat is silent and the "
        "second queue is a separate signal"
    )


@pytest.mark.parametrize(
    ("mode", "fairness_key", "expected_events"),
    [
        pytest.param("strict_fifo", None, [], id="unkeyed-on-strict-fifo-is-correct"),
        pytest.param("round_robin", "t", [], id="keyed-on-round-robin-is-correct"),
    ],
)
def test_a_correctly_configured_queue_warns_about_nothing(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    fairness_key: str | None,
    expected_events: list[str],
) -> None:
    """The warnings are evidence-accurate: a queue whose claim order and
    fairness-key usage agree says nothing at all."""
    monkeypatch.setattr(queue_caps_mod, "_partition_footgun_warned", {})
    registry = RateLimitRegistry()
    _publish_policy(registry, "orders", mode=mode, budget=None)

    with structlog.testing.capture_logs() as captured:
        warn_queue_partition_footguns(registry, "orders", fairness_key)

    footgun_events = [e["event"] for e in captured if str(e.get("event", "")).startswith("queue-")]
    assert footgun_events == expected_events


def test_a_queue_with_no_policy_warns_about_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unread queue is not evidence of anything: the worker has no policy for
    it, so it must not guess at the mode."""
    monkeypatch.setattr(queue_caps_mod, "_partition_footgun_warned", {})
    registry = RateLimitRegistry()

    with structlog.testing.capture_logs() as captured:
        warn_queue_partition_footguns(registry, "orders", "tenant-a")

    assert [e for e in captured if str(e.get("event", "")).startswith("queue-")] == []
