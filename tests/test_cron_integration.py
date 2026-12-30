"""Integration, chaos, and negative tests for cron scheduler.

Test IDs. Each test uses per-test schema
isolation against the session-scoped PG container.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
import structlog.testing

from taskq._ids import new_base62, new_uuid
from taskq._json import dumps_str, loads
from taskq.actor import actor
from taskq.actor_config import actor_config_from_ref
from taskq.backend._protocol import Backend, JobId, ScheduleUpdateArgs
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.client._jobs import JobsClient
from taskq.constants import cron_commit_gate_channel, schema_lock_name
from taskq.cron import compute_next_fire_after, cron
from taskq.migrate import apply_pending
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import _create_worker
from taskq.testing.otel import counter_data_points, setup_meter, setup_tracer
from taskq.worker._bootstrap import _register_cron_schedules
from taskq.worker.cron_loop import ActorFirePolicy, _dispatch_commit_gate, tick_cron
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.leader import MaintenanceLeader
from taskq.worker.run import worker_main_async
from taskq.worker.startup import sync_actor_config

pytestmark = [
    pytest.mark.integration,
    # asyncpg warns (InterfaceWarning) when a pooled connection is released
    # with a notification listener still registered: a released conn must be
    # clean, or the pool hands another waiter a session that still LISTENs
    # and still runs a foreign callback.  Escalating the warning to an error
    # here pins that rule for this module's tick checkouts: the commit gate
    # (see _tick) is the only listener a tick may arm, and _tick must retire
    # it before the pool reclaims the conn.
    pytest.mark.filterwarnings("error::asyncpg.exceptions.InterfaceWarning"),
]

_HEARTBEAT_INTERVAL = 1.0
_LOCK_LEASE = 1250.0
# These modules pass max_heartbeat_failures=999 (isolation must never
# fire mid-test); the cascade floor sizes the lease with it:
# 1000 beats x (0.5 + 2 x 0.1) = 700s of worst coherent gap, and the
# validator refuses anything under it. Nothing here waits on the lease:
# rows are stamped with explicit expiry timestamps.


_HOURLY = "0 * * * *"

_OVERLAP_FLOW_FACTORY_CALLS: list[int] = []


def _overlap_flow_payload_factory() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Payload factory whose invocation sequence makes call counts observable."""
    invocation = len(_OVERLAP_FLOW_FACTORY_CALLS) + 1
    _OVERLAP_FLOW_FACTORY_CALLS.append(invocation)
    return {"invocation": invocation}


def _build_cron_settings(pg_dsn: str, schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": pg_dsn,
            "TASKQ_SCHEMA_NAME": schema.lower(),
            "TASKQ_HEARTBEAT_INTERVAL": str(_HEARTBEAT_INTERVAL),
            "TASKQ_LOCK_LEASE": str(_LOCK_LEASE),
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "2.0",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.5",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",  # the lag lattice: check < warn (the F6 storm refusal)
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.1",
            "TASKQ_MAX_HEARTBEAT_FAILURES": "999",
            "TASKQ_CRON_AUTO_DISABLE_THRESHOLD": "3",
        }
    )


def _worker_boot_settings(pg_dsn: str, schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": pg_dsn,
            "TASKQ_SCHEMA_NAME": schema.lower(),
            "TASKQ_HEARTBEAT_INTERVAL": str(_HEARTBEAT_INTERVAL),
            "TASKQ_LOCK_LEASE": str(_LOCK_LEASE),
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "2.0",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.5",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.1",
            "TASKQ_MAX_HEARTBEAT_FAILURES": "999",
            "TASKQ_CRON_AUTO_DISABLE_THRESHOLD": "3",
            "TASKQ_CRON_CATCH_UP_WINDOW": "P3650D",
            "TASKQ_QUEUES": "default",
            "TASKQ_HEALTH_ENABLED": "false",
        }
    )


async def _prepare_worker_schema(pg_dsn: str, schema: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()


async def _drop_worker_schema(pg_dsn: str, schema: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


async def _await_worker_ready(
    ready_event: asyncio.Event,
    worker: asyncio.Task[int],
    *,
    timeout: float = 60.0,  # noqa: ASYNC109  # Why: forwarded to asyncio.timeout; naming the bound keeps the deadline visible.
) -> None:
    ready_waiter = asyncio.create_task(ready_event.wait())
    try:
        async with asyncio.timeout(timeout):
            await asyncio.wait({ready_waiter, worker}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        if not ready_waiter.done():
            ready_waiter.cancel()
        with suppress(asyncio.CancelledError):
            await ready_waiter
    if ready_event.is_set():
        return
    code = await worker
    pytest.fail(f"the worker exited with {code} before it signalled readiness")


async def _cancel_worker(worker: asyncio.Task[int]) -> None:
    if not worker.done():
        worker.cancel()
    with suppress(asyncio.CancelledError):
        await worker


@asynccontextmanager
async def _open_cron_single(
    pg_dsn: str, schema: str
) -> AsyncGenerator[tuple[str, AsyncExitStack, WorkerDeps, PostgresBackend, UUID], None]:
    from taskq.migrate import apply_pending

    settings = _build_cron_settings(pg_dsn, schema)

    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{settings.schema_name}" CASCADE')
        await apply_pending(conn, schema=settings.schema_name)
    finally:
        await conn.close()

    assert settings.pg_dsn_direct is not None

    stack = AsyncExitStack()
    deps: WorkerDeps = await stack.enter_async_context(open_worker_deps(settings))
    try:
        backend: PostgresBackend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=0),
            cleanup_grace_period=timedelta(seconds=0),
        )
    except BaseException:
        await stack.aclose()
        raise

    worker_id = new_uuid()
    async with deps.dispatcher_pool.acquire() as conn:
        await _create_worker(conn, settings.schema_name, worker_id)

    try:
        yield settings.schema_name, stack, deps, backend, worker_id
    finally:
        await stack.aclose()


@asynccontextmanager
async def _open_cron_two(
    pg_dsn: str, schema: str
) -> AsyncGenerator[
    tuple[
        str,
        AsyncExitStack,
        WorkerDeps,
        PostgresBackend,
        UUID,
        AsyncExitStack,
        WorkerDeps,
        PostgresBackend,
        UUID,
    ],
    None,
]:
    from taskq.migrate import apply_pending

    settings = _build_cron_settings(pg_dsn, schema)

    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{settings.schema_name}" CASCADE')
        await apply_pending(conn, schema=settings.schema_name)
    finally:
        await conn.close()

    assert settings.pg_dsn_direct is not None

    wid_a, wid_b = new_uuid(), new_uuid()

    stack_a = AsyncExitStack()
    deps_a: WorkerDeps = await stack_a.enter_async_context(open_worker_deps(settings))
    try:
        backend_a: PostgresBackend = PostgresBackend(
            deps_a,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=0),
            cleanup_grace_period=timedelta(seconds=0),
        )
    except BaseException:
        await stack_a.aclose()
        raise

    stack_b = AsyncExitStack()
    deps_b: WorkerDeps = await stack_b.enter_async_context(open_worker_deps(settings))
    try:
        backend_b: PostgresBackend = PostgresBackend(
            deps_b,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=0),
            cleanup_grace_period=timedelta(seconds=0),
        )
    except BaseException:
        await stack_b.aclose()
        await stack_a.aclose()
        raise

    async with deps_a.dispatcher_pool.acquire() as c_a:
        await _create_worker(c_a, settings.schema_name, wid_a)
    async with deps_b.dispatcher_pool.acquire() as c_b:
        await _create_worker(c_b, settings.schema_name, wid_b)

    try:
        yield (
            settings.schema_name,
            stack_a,
            deps_a,
            backend_a,
            wid_a,
            stack_b,
            deps_b,
            backend_b,
            wid_b,
        )
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


async def _insert_actor_config(
    conn: asyncpg.Connection,
    schema: str,
    actor: str,
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: str = "transient",
    *,
    max_pending: int | None = None,
    retry_base: timedelta | None = None,
    retry_cap: timedelta | None = None,
    retry_backoff: str | None = None,
    retry_jitter: float | None = None,
    result_ttl: float | None = None,
    default_priority: int | None = None,
    actor_tags: tuple[str, ...] | None = None,
) -> None:
    """One stored config row.  The curve columns / ``result_ttl`` / the
    actor-declared defaults default to NULL, the shape of a row that predates
    them."""
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue, max_attempts, retry_kind, '
        "max_pending, retry_base, retry_cap, retry_backoff, retry_jitter, result_ttl, "
        "default_priority, actor_tags) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) "
        "ON CONFLICT (actor) DO UPDATE SET "
        "queue = EXCLUDED.queue, max_attempts = EXCLUDED.max_attempts, "
        "retry_kind = EXCLUDED.retry_kind, max_pending = EXCLUDED.max_pending, "
        "retry_base = EXCLUDED.retry_base, retry_cap = EXCLUDED.retry_cap, "
        "retry_backoff = EXCLUDED.retry_backoff, retry_jitter = EXCLUDED.retry_jitter, "
        "result_ttl = EXCLUDED.result_ttl, default_priority = EXCLUDED.default_priority, "
        "actor_tags = EXCLUDED.actor_tags, updated_at = now()",
        actor,
        queue,
        max_attempts,
        retry_kind,
        max_pending,
        retry_base,
        retry_cap,
        retry_backoff,
        retry_jitter,
        result_ttl,
        default_priority,
        None if actor_tags is None else list(actor_tags),
    )


async def _insert_schedule(
    conn: asyncpg.Connection,
    schema: str,
    actor: str,
    cron_expr: str = _HOURLY,
    *,
    next_fire_at: datetime | None = None,
    payload_factory: str | None = None,
    metadata: dict[str, object] | None = None,
    enabled: bool = True,
    timezone: str = "UTC",
    dst_strategy: str = "skip",
    overlap_policy: str = "allow",
) -> UUID:
    schedule_id = new_uuid()
    nfa = next_fire_at or compute_next_fire_after(cron_expr, timezone, datetime.now(UTC))[0]
    meta_json = dumps_str(metadata) if metadata else "{}"
    await conn.execute(
        f'INSERT INTO "{schema}".cron_schedules '
        "(id, actor, cron_expr, timezone, dst_strategy, overlap_policy, payload_factory, "
        "enabled, next_fire_at, metadata) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb)",
        schedule_id,
        actor,
        cron_expr,
        timezone,
        dst_strategy,
        overlap_policy,
        payload_factory,
        enabled,
        nfa,
        meta_json,
    )
    return schedule_id


def _jsonb_to_dict(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return value  # type: ignore[return-value] # Why: asyncpg jsonb may return dict when custom codec registered
    if isinstance(value, str):
        return loads(value)
    return {}


# ── Cron fire with next_fire_at in the past ────────────────────────


@pytest.mark.asyncio
async def test_ti1_cron_fire_past_schedule(pg_dsn: str) -> None:
    """Insert a schedule with next_fire_at = now() - 5min.
    Trigger one tick. Oracle: 1 job row exists with correct actor;
    last_fired_at is not NULL; next_fire_at advanced beyond now()."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "test_actor")
            await _insert_schedule(
                conn,
                schema,
                "test_actor",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn:
            async with conn.transaction():
                await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            job_count: int = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                "test_actor",
            )
            sched = await conn.fetchrow(
                f'SELECT last_fired_at, next_fire_at FROM "{schema}".cron_schedules WHERE actor = $1',
                "test_actor",
            )

        assert job_count == 1
        assert sched is not None
        assert sched["last_fired_at"] is not None
        assert sched["next_fire_at"] > datetime.now(UTC) - timedelta(hours=1)


async def test_cron_fire_reads_the_actor_queues_pause_state(pg_dsn: str) -> None:
    """The real actor-config read supplies the pause flag used by the
    commit-gated report; the schedule still enqueues while claims are held."""
    import structlog

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "paused_actor", queue="held")
            await conn.execute(
                f'INSERT INTO "{schema}".queues (name, paused_at) VALUES ($1, clock_timestamp())',
                "held",
            )
            schedule_id = await _insert_schedule(
                conn,
                schema,
                "paused_actor",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        with structlog.testing.capture_logs() as captured:
            await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            job = await conn.fetchrow(
                f'SELECT queue, status FROM "{schema}".jobs WHERE actor = $1',
                "paused_actor",
            )

        assert job is not None and job["queue"] == "held" and job["status"] == "pending"
        reports = [e for e in captured if e["event"] == "cron fired to paused queue"]
        assert len(reports) == 1
        assert reports[0]["queue"] == "held"
        assert reports[0]["schedule_id"] == str(schedule_id)


# ── Auto-disable after 3 failures ──────────────────────────────────


@pytest.mark.asyncio
async def test_ti2_auto_disable_after_3_failures(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Insert schedule with always-failing payload_factory.
    Run 3 ticks. Oracle: enabled = false, consecutive_failures = 3,
    last_fire_error set; OTel cron.auto_disabled event emitted."""
    _, exporter = setup_tracer(monkeypatch)

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "failing_actor")
            await _insert_schedule(
                conn,
                schema,
                "failing_actor",
                payload_factory="tests.fixtures.always_failing_factory",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        for _ in range(3):
            async with _tick_conn(deps.dispatcher_pool, schema) as conn:
                async with conn.transaction():
                    await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            sched = await conn.fetchrow(
                f"SELECT enabled, consecutive_failures, last_fire_error "
                f'FROM "{schema}".cron_schedules WHERE actor = $1',
                "failing_actor",
            )

        assert sched is not None
        assert sched["enabled"] is False
        assert sched["consecutive_failures"] == 3
        assert sched["last_fire_error"] is not None

        auto_disabled_spans = [
            s
            for s in exporter.spans_named("cron fire")
            if any(ev.name == "cron.auto_disabled" for ev in s.events)
        ]
        assert len(auto_disabled_spans) >= 1


# ── Advisory lock prevents double-fire ─────────────────────────────


@pytest.mark.asyncio
async def test_ti3_advisory_lock_prevents_double_fire(pg_dsn: str) -> None:
    """Two concurrent transactions call tick_cron for the same due
    schedule. The transaction-scoped advisory xact lock ensures only one
    fires the schedule: exactly 1 job row."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "lock_actor")
            await _insert_schedule(
                conn,
                schema,
                "lock_actor",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        async def _tick_in_tx(pool: asyncpg.Pool) -> None:
            async with _tick_conn(pool, schema) as c:
                async with c.transaction():
                    await tick_cron(c, deps.settings, backend, schema, worker_id)

        results = await asyncio.gather(
            _tick_in_tx(deps.dispatcher_pool),
            _tick_in_tx(deps.dispatcher_pool),
            return_exceptions=True,
        )
        for r in results:
            assert not isinstance(r, BaseException), f"tick_cron raised: {r!r}"

        async with deps.dispatcher_pool.acquire() as conn:
            job_count: int = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                "lock_actor",
            )
        assert job_count == 1


# ── Static payload schedule ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_ti4_static_payload_schedule(pg_dsn: str) -> None:
    """Insert schedule with payload_factory=NULL and
    metadata={"static_payload": {"key": "value"}}. Trigger tick.
    Oracle: job row has payload = {"key": "value"}."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "static_actor")
            await _insert_schedule(
                conn,
                schema,
                "static_actor",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
                metadata={"static_payload": {"key": "value"}},
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn:
            async with conn.transaction():
                await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT payload FROM "{schema}".jobs WHERE actor = $1',
                "static_actor",
            )

        assert row is not None
        payload = _jsonb_to_dict(row["payload"])
        assert payload.get("key") == "value"


# ── Import-error at fire time ───────────────────────────────────────


@pytest.mark.asyncio
async def test_ti5_import_error_at_fire_time(pg_dsn: str) -> None:
    """Insert schedule with payload_factory="nonexistent.module.fn".
    Trigger tick. Oracle: consecutive_failures >= 1; last_fire_error not NULL;
    last_fired_at still NULL."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "bad_import_actor")
            await _insert_schedule(
                conn,
                schema,
                "bad_import_actor",
                payload_factory="nonexistent.module.fn",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn:
            async with conn.transaction():
                await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            sched = await conn.fetchrow(
                f"SELECT consecutive_failures, last_fire_error, last_fired_at "
                f'FROM "{schema}".cron_schedules WHERE actor = $1',
                "bad_import_actor",
            )

        assert sched is not None
        assert sched["consecutive_failures"] >= 1
        assert sched["last_fire_error"] is not None
        assert sched["last_fired_at"] is None


async def test_success_tick_resets_the_failure_ladder(pg_dsn: str) -> None:
    """Two failing ticks, then a fire that succeeds: the success tick
    resets consecutive_failures to 0, clears last_fire_error, stamps
    last_fired_at, and advances next_fire_at - the recovering schedule
    re-arms fully, on the real rows the batched UPDATEs touch.

    (Converted from tests/test_cron_loop.py's fake arm in the
    mock-subtraction cure: the fake asserted the UPDATE's SET spelling;
    this pins the STATE the spelling buys.)
    """
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "recovering_actor")
            await _insert_schedule(
                conn,
                schema,
                "recovering_actor",
                payload_factory="nonexistent.module.fn",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        for _ in range(2):
            async with _tick_conn(deps.dispatcher_pool, schema) as conn:
                async with conn.transaction():
                    await tick_cron(conn, deps.settings, backend, schema, worker_id)

        # The factory is fixed: a static payload fires without one.
        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".cron_schedules '
                "SET payload_factory = NULL, "
                'metadata = \'{"static_payload": {"recovered": true}}\'::jsonb '
                "WHERE actor = 'recovering_actor'"
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn:
            async with conn.transaction():
                await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            sched = await conn.fetchrow(
                f"SELECT consecutive_failures, last_fire_error, last_fired_at, "
                f'next_fire_at FROM "{schema}".cron_schedules '
                "WHERE actor = 'recovering_actor'",
            )

        assert sched is not None
        assert sched["consecutive_failures"] == 0, "the success tick must reset the ladder"
        assert sched["last_fire_error"] is None, "the success tick must clear the error"
        assert sched["last_fired_at"] is not None, "the success tick must stamp the fire"
        assert sched["next_fire_at"] > datetime.now(UTC) - timedelta(hours=1), (
            "the success tick must advance next_fire_at into the future"
        )


# ── Tick query uses partial index ────────────────────────────────────


@pytest.mark.asyncio
async def test_ti6_tick_query_uses_partial_index(pg_dsn: str) -> None:
    """EXPLAIN ANALYZE on the tick query.
    Oracle: plan contains cron_schedules_next_fire_idx; no Seq Scan.

    PostgreSQL's planner prefers sequential scans for small tables in
    testcontainers. Seed enough rows to make the index attractive, and
    disable seqscan as a test-only technique to verify the partial index
    exists and covers the query. This confirms the index definition
    matches the tick query's WHERE clause.
    """
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        _backend,
        _worker_id,
    ):
        future = datetime.now(UTC) + timedelta(days=1)
        async with deps.dispatcher_pool.acquire() as conn:
            for i in range(200):
                await conn.execute(
                    f'INSERT INTO "{schema}".cron_schedules '
                    "(id, actor, cron_expr, timezone, enabled, next_fire_at) "
                    "VALUES ($1, $2, '0 * * * *', 'UTC', true, $3)",
                    new_uuid(),
                    f"seed_enabled_{i}",
                    future,
                )
            for i in range(50):
                await conn.execute(
                    f'INSERT INTO "{schema}".cron_schedules '
                    "(id, actor, cron_expr, timezone, enabled, next_fire_at) "
                    "VALUES ($1, $2, '0 * * * *', 'UTC', false, $3)",
                    new_uuid(),
                    f"seed_disabled_{i}",
                    datetime.now(UTC) - timedelta(hours=2),
                )
            await conn.execute(f'ANALYZE "{schema}".cron_schedules')

            await conn.execute("SET enable_seqscan = off")
            try:
                plan_json = await conn.fetchval(
                    f"EXPLAIN (ANALYZE, FORMAT JSON) "
                    f"SELECT id, actor, cron_expr, timezone, payload_factory, "
                    f"metadata, last_fired_at, consecutive_failures, next_fire_at "
                    f'FROM "{schema}".cron_schedules '
                    f"WHERE enabled = true AND next_fire_at <= now() "
                    f"ORDER BY next_fire_at"
                )
            finally:
                await conn.execute("SET enable_seqscan = on")

        plan_str = str(plan_json)
        assert "cron_schedules_next_fire_idx" in plan_str
        assert "Seq Scan" not in plan_str


# ── Migration schema correctness ─────────────────────────────────────


@pytest.mark.asyncio
async def test_ti7_migration_schema_correctness(pg_dsn: str) -> None:
    """Apply M0 migration against fresh schema.
    Oracle: consecutive_failures column exists with not NULL DEFAULT 0;
    freshly inserted row defaults to 0; column appears exactly once in
    information_schema.columns."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        _backend,
        _worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            col_rows = await conn.fetch(
                "SELECT column_name, column_default, is_nullable "
                "FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = 'cron_schedules' "
                "AND column_name = 'consecutive_failures'",
                schema,
            )

        assert len(col_rows) == 1
        col = col_rows[0]
        assert col["column_default"] is not None
        assert "0" in str(col["column_default"])
        assert col["is_nullable"] == "NO"

        async with deps.dispatcher_pool.acquire() as conn:
            sid = new_uuid()
            await conn.execute(
                f'INSERT INTO "{schema}".cron_schedules '
                "(id, actor, cron_expr, timezone, enabled, next_fire_at) "
                "VALUES ($1, $2, $3, $4, $5, now())",
                sid,
                "schema_test_actor",
                _HOURLY,
                "UTC",
                True,
            )
            cf_val: int = await conn.fetchval(
                f'SELECT consecutive_failures FROM "{schema}".cron_schedules WHERE id = $1',
                sid,
            )

        assert cf_val == 0


# ── Re-enable after auto-disable ─────────────────────────────────────


@pytest.mark.asyncio
async def test_ti8_reenable_after_auto_disable(pg_dsn: str) -> None:
    """Auto-disable a schedule (3 failures), then
    update_schedule(enabled=True). Oracle: consecutive_failures = 0,
    last_fire_error = NULL, enabled = true; next tick fires normally."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "reenable_actor")
            schedule_id = await _insert_schedule(
                conn,
                schema,
                "reenable_actor",
                payload_factory="tests.fixtures.always_failing_factory",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        for _ in range(3):
            async with _tick_conn(deps.dispatcher_pool, schema) as conn:
                async with conn.transaction():
                    await tick_cron(conn, deps.settings, backend, schema, worker_id)

        client = JobsClient(backend)
        await client.update_schedule(schedule_id, enabled=True, clear_payload_factory=True)

        async with deps.dispatcher_pool.acquire() as conn:
            sched = await conn.fetchrow(
                f"SELECT enabled, consecutive_failures, last_fire_error "
                f'FROM "{schema}".cron_schedules WHERE id = $1',
                schedule_id,
            )

        assert sched is not None
        assert sched["enabled"] is True
        assert sched["consecutive_failures"] == 0
        assert sched["last_fire_error"] is None

        async with _tick_conn(deps.dispatcher_pool, schema) as conn:
            await _insert_actor_config(conn, schema, "reenable_actor")
            async with conn.transaction():
                await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            job_count: int = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                "reenable_actor",
            )

        assert job_count == 1


# ── Leader failover mid-tick ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_tc1_leader_failover_mid_tick(pg_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Leader A acquires the advisory lock and begins processing
    a due schedule, but the tick is interrupted (connection dies) before
    the UPDATE commits. Leader B becomes leader and fires the schedule
    on its next tick. Oracle: exactly 1 job in taskq.jobs (created by
    leader B, not leader A - verified by asserting 0 jobs after leader A
    shutdown, before leader B starts).

    The mid-tick interruption is simulated by patching the leader's
    ``tick_cron`` callee to raise on every tick while leader A is running
    (the tick was rewritten to plan per-schedule fires internally, so the
    injection moved from the old per-schedule ``fire_schedule`` seam to the
    tick itself - a tick-level RuntimeError is the failure shape that rolls
    the whole transaction back rather than being recorded per-schedule).
    Each tick from leader A opens a transaction, acquires the advisory
    lock, then the patched tick raises - causing the transaction to roll
    back (advisory lock released, no UPDATEs committed). Leader A can never
    successfully fire. Leader B then acquires the lock and completes the
    tick successfully.
    """
    import taskq.worker.leader as leader_mod

    async with _open_cron_two(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack_a,
        deps_a,
        backend_a,
        wid_a,
        _stack_b,
        deps_b,
        backend_b,
        wid_b,
    ):
        async with deps_a.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "failover_actor")
            await _insert_schedule(
                conn,
                schema,
                "failover_actor",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        async def _tick_always_crash(*args: object, **kwargs: object) -> int:
            raise RuntimeError("injected mid-tick failure")

        monkeypatch.setattr(leader_mod, "tick_cron", _tick_always_crash)

        leader_a = MaintenanceLeader(deps_a, wid_a, backend_a, clock=SystemClock())
        shutdown_a = asyncio.Event()
        task_a = asyncio.create_task(leader_a.run(shutdown_a))
        try:
            await asyncio.wait_for(deps_a.is_leader.wait(), timeout=_HEARTBEAT_INTERVAL + 3)
            await asyncio.sleep(2)
        except TimeoutError:
            pass
        finally:
            shutdown_a.set()
            task_a.cancel()
            with suppress(asyncio.CancelledError):
                await task_a
            if deps_a.leader_conn is not None and not deps_a.leader_conn.is_closed():
                with suppress(asyncpg.InterfaceError, OSError):
                    await deps_a.leader_conn.execute(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                        schema_lock_name("maintenance_leader", schema),
                    )
                with suppress(asyncpg.InterfaceError, OSError):
                    await deps_a.leader_conn.close()
                deps_a.leader_conn = None
            if (
                leader_a._leader_monitor_conn is not None
                and not leader_a._leader_monitor_conn.is_closed()
            ):
                with suppress(asyncpg.InterfaceError, OSError):
                    await leader_a._leader_monitor_conn.close()
                leader_a._leader_monitor_conn = None

        monkeypatch.undo()

        async with deps_b.dispatcher_pool.acquire() as conn:
            job_count_before_b: int = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                "failover_actor",
            )
        assert job_count_before_b == 0

        leader_b = MaintenanceLeader(deps_b, wid_b, backend_b, clock=SystemClock())
        shutdown_b = asyncio.Event()
        task_b = asyncio.create_task(leader_b.run(shutdown_b))
        try:
            await asyncio.wait_for(deps_b.is_leader.wait(), timeout=_HEARTBEAT_INTERVAL + 8)
            await asyncio.sleep(2)

            async with deps_b.dispatcher_pool.acquire() as conn:
                job_count: int = await conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                    "failover_actor",
                )
            assert job_count == 1
        finally:
            shutdown_b.set()
            task_b.cancel()
            with suppress(asyncio.CancelledError):
                await task_b


# ── payload_factory raises BaseException ─────────────────────────────


@pytest.mark.asyncio
async def test_tc2_base_exception_propagates(pg_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Factory raises SystemExit (BaseException, not Exception).
    The except Exception handler does not catch it; consecutive_failures
    is not incremented; the _cron_loop task terminates."""
    import taskq.worker.cron_loop as cron_loop_mod

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "base_exc_actor")
            await _insert_schedule(
                conn,
                schema,
                "base_exc_actor",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        async def _raise_system_exit(
            row: asyncpg.Record,
            *,
            timeout_s: float | None = None,
        ) -> dict[str, object]:
            raise SystemExit("deliberate BaseException")

        monkeypatch.setattr(cron_loop_mod, "resolve_payload", _raise_system_exit)
        with pytest.raises((SystemExit, BaseExceptionGroup)):  # type: ignore[name-defined]
            async with _tick_conn(deps.dispatcher_pool, schema) as conn:
                async with conn.transaction():
                    await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            cf: int = await conn.fetchval(
                f'SELECT consecutive_failures FROM "{schema}".cron_schedules WHERE actor = $1',
                "base_exc_actor",
            )

        assert cf == 0


# ── Invalid cron expression at create_schedule() ────────────────────


@pytest.mark.asyncio
async def test_tn1_invalid_cron_expression_raises_value_error(
    pg_dsn: str,
) -> None:
    """JobsClient.create_schedule with invalid cron_expr raises
    ValueError; no row in cron_schedules."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        _worker_id,
    ):
        client = JobsClient(backend)
        with pytest.raises(ValueError, match="Invalid cron expression"):
            await client.create_schedule("test_actor", "invalid")

        async with deps.dispatcher_pool.acquire() as conn:
            count: int = await conn.fetchval(f'SELECT count(*) FROM "{schema}".cron_schedules')
        assert count == 0


# ── Both payload_factory and static_payload at create_schedule() ─────


@pytest.mark.asyncio
async def test_tn2_both_payload_factory_and_static_payload_raises_value_error(
    pg_dsn: str,
) -> None:
    """JobsClient.create_schedule with both payload_factory and
    static_payload raises ValueError; no row inserted."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        _worker_id,
    ):
        client = JobsClient(backend)
        with pytest.raises(ValueError, match="mutually exclusive"):
            await client.create_schedule(
                "test_actor",
                "*/5 * * * *",
                payload_factory="some.factory",
                static_payload={"key": "value"},
            )

        async with deps.dispatcher_pool.acquire() as conn:
            count: int = await conn.fetchval(f'SELECT count(*) FROM "{schema}".cron_schedules')
        assert count == 0


# ── Actor existence not validated at create_schedule() ──────────────


@pytest.mark.asyncio
async def test_tn3_actor_not_validated_at_create_time(pg_dsn: str) -> None:
    """Insert a schedule for an unregistered actor. Oracle: schedule
    row inserted successfully; on tick, last_fire_error is set (actor not
    found in actor_config). This pins fire-time validation behavior."""
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        client = JobsClient(backend)
        handle = await client.create_schedule("unregistered_actor", _HOURLY)
        assert handle.enabled is True

        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f"UPDATE \"{schema}\".cron_schedules SET next_fire_at = now() - interval '5 minutes' "
                f"WHERE actor = $1",
                "unregistered_actor",
            )

        async with deps.dispatcher_pool.acquire() as conn:
            count: int = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".cron_schedules WHERE actor = $1',
                "unregistered_actor",
            )
        assert count == 1

        async with _tick_conn(deps.dispatcher_pool, schema) as conn:
            async with conn.transaction():
                await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            sched = await conn.fetchrow(
                f"SELECT last_fire_error, consecutive_failures "
                f'FROM "{schema}".cron_schedules WHERE actor = $1',
                "unregistered_actor",
            )

        assert sched is not None
        assert sched["last_fire_error"] is not None
        assert sched["consecutive_failures"] >= 1


# ── Clock-domain isolation: server clock owns the fire chain ──
#
# The due-check is server-side (`next_fire_at <= now()`), so every seed the
# loop feeds croniter must come from the same domain: the catch-up cutoff
# and the beyond-window recompute read the PG clock inside the tick
# transaction. These tests shim `cron_loop.datetime` (the module's only
# Python-clock read) and assert the leader's skewed wall clock cannot move
# a fire decision.


async def _server_now(pool: asyncpg.Pool) -> datetime:
    async with pool.acquire() as conn:
        return await conn.fetchval("SELECT clock_timestamp()")


async def _job_count(pool: asyncpg.Pool, schema: str, actor: str) -> int:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',  # Why: schema is fixture-generated; actor is $1-bound
            actor,
        )


async def _dispatch_eligible_count(pool: asyncpg.Pool, schema: str, actor: str) -> int:
    """Count jobs a dispatcher could pick up right now: ``status='pending'``
    and ``scheduled_at <= clock_timestamp()`` - both measured in the server
    clock domain, so a skewed leader cannot influence the predicate."""
    async with pool.acquire() as conn:
        return await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs '  # Why: schema is fixture-generated; actor is $1-bound
            f"WHERE actor = $1 AND status = 'pending' "
            f"AND scheduled_at <= clock_timestamp()",
            actor,
        )


@asynccontextmanager
async def _tick_conn(
    pool: asyncpg.Pool, schema: str
) -> AsyncGenerator[asyncpg.pool.PoolConnectionProxy, None]:
    """A pooled checkout fit to hand to :func:`tick_cron`.

    The tick arms its telemetry on a notification listener registered on the
    conn it is given (``_emit_on_commit``'s commit gate) and leaves it there
    by design: the shipped leader passes its dedicated ``cron_conn``, which
    keeps the listener for the conn's lifetime.  A pooled checkout must come
    back to the pool CLEAN, or asyncpg flags the release with an
    InterfaceWarning (escalated to an error by this module's pin): the pool
    would hand another waiter a session that still LISTENs on the gate
    channel and still runs a foreign callback.  So on every exit path,
    including a tick that raised (a rollback leaves the client-side
    registration even though Postgres discarded the LISTEN), retire the
    gate: one round trip first, so the self-NOTIFY a committed tick sent is
    read and dispatched before the listener goes away.
    """
    async with pool.acquire() as conn:
        try:
            yield conn
        finally:
            try:
                await conn.fetchval("SELECT 1")
                await conn.remove_listener(cron_commit_gate_channel(schema), _dispatch_commit_gate)
            except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
                # A dead conn cannot leak anything: the release discards it
                # and asyncpg's release check never runs.  Swallowing here
                # only stops cleanup from masking the test's own failure;
                # a live conn raises nothing above, so its remove_listener
                # always completes.
                pass


async def _tick(
    pool: asyncpg.Pool, settings: WorkerSettings, backend: Backend, schema: str, worker_id: UUID
) -> None:
    async with _tick_conn(pool, schema) as conn:
        async with conn.transaction():
            await tick_cron(conn, settings, backend, schema, worker_id)


class _SkewedCronDatetime:
    """Shim for ``cron_loop.datetime`` - offsets ``now()`` by *skew*.

    The cron loop no longer reads the Python clock on the fire path (the
    enqueue is server-stamped via ``scheduled_at=None``); patching the
    module attribute keeps these tests an end-to-end proof that a skewed
    Python clock cannot move any fire decision or stamp.
    """

    def __init__(self, skew: timedelta) -> None:
        self._skew = skew

    def now(self, tz: object = None) -> datetime:
        return datetime.now(tz if tz is not None else UTC) + self._skew


@pytest.mark.asyncio
async def test_ti9_catch_up_recompute_anchored_to_server_clock_no_fire_loop(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """C7 pin: a schedule stale beyond the catch-up window (2h vs the 1h
    default) catch-up-fires exactly once and re-anchors its chain to the
    SERVER clock. The leader's Python clock is shimmed 10 minutes BEHIND:
    unguarded the beyond-window recompute seeds croniter from the skewed now,
    landing ``next_fire_at`` in the server's past - the next tick sees it
    due again and fires in a loop. The recompute seeds from
    ``clock_timestamp()`` read inside the tick transaction, so the second
    tick finds nothing due."""
    import taskq.worker.cron_loop as cron_loop_mod

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "anchor_actor")
            await _insert_schedule(
                conn,
                schema,
                "anchor_actor",
                cron_expr="* * * * *",
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        monkeypatch.setattr(cron_loop_mod, "datetime", _SkewedCronDatetime(timedelta(minutes=-10)))

        await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)
        assert await _job_count(deps.dispatcher_pool, schema, "anchor_actor") == 1
        assert await _dispatch_eligible_count(deps.dispatcher_pool, schema, "anchor_actor") == 1, (
            "a fired job must land status='pending' with scheduled_at <= "
            "clock_timestamp() - immediately dispatch-eligible"
        )

        async with deps.dispatcher_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT next_fire_at, last_fired_at "  # Why: schema is fixture-generated
                f'FROM "{schema}".cron_schedules WHERE actor = $1',
                "anchor_actor",
            )
        assert row is not None
        assert row["last_fired_at"] is not None
        assert row["next_fire_at"] > await _server_now(deps.dispatcher_pool), (
            "next_fire_at must be anchored to the server clock - a skewed "
            "leader must not recompute it into the server's past"
        )

        await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)
        assert await _job_count(deps.dispatcher_pool, schema, "anchor_actor") == 1, (
            "a server-anchored chain must not fire again while next_fire_at "
            "is in the server's future"
        )


@pytest.mark.asyncio
async def test_ti10_catch_up_continues_when_python_clock_ahead(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """C7 pin: a schedule stale WITHIN the catch-up window (55 min vs the
    1h default) catches up sequentially even when the leader's Python clock
    is 10 minutes AHEAD. A cutoff computed from the skewed now
    (server_now + 10min - 1h) makes a 55-minute-old miss look beyond-window
    and the whole backlog is silently skipped; the server-clock cutoff
    keeps the miss within-window, and the next tick
    fires the next missed slot."""
    import taskq.worker.cron_loop as cron_loop_mod

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "catchup_actor")
            await _insert_schedule(
                conn,
                schema,
                "catchup_actor",
                cron_expr="* * * * *",
                next_fire_at=datetime.now(UTC) - timedelta(minutes=55),
            )

        monkeypatch.setattr(cron_loop_mod, "datetime", _SkewedCronDatetime(timedelta(minutes=10)))

        await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)
        assert await _job_count(deps.dispatcher_pool, schema, "catchup_actor") == 1
        assert await _dispatch_eligible_count(deps.dispatcher_pool, schema, "catchup_actor") == 1, (
            "a fired job must land status='pending' with scheduled_at <= "
            "clock_timestamp() - a leader skewed AHEAD must not stamp the "
            "job into the server's future"
        )

        await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)
        assert await _job_count(deps.dispatcher_pool, schema, "catchup_actor") == 2, (
            "a within-window miss must keep catching up slot-by-slot; a "
            "skewed-ahead leader must not skip the backlog"
        )
        assert await _dispatch_eligible_count(deps.dispatcher_pool, schema, "catchup_actor") == 2, (
            "every fired job must be immediately dispatch-eligible - "
            "status='pending' and scheduled_at <= clock_timestamp()"
        )


@pytest.mark.asyncio
async def test_ti11_due_by_server_clock_fires_under_python_clock_skew(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """C7 regression guard, behavior statement: a cron job whose due time
    passed while the leader's Python clock was skewed fires EXACTLY once
    when the clock catches up - the fire decision and the chained next
    fire are server-anchored, with no wall-clock luck involved.

    The skew is controlled explicitly (the module's ``cron_loop.datetime``
    shim, 10 minutes behind), not raced against a live second boundary.
    The due seed is 30 minutes stale by the SERVER clock on a monthly
    cron: within the 1h catch-up window, so the fire is a plain due fire,
    and the chained next fire is the first of next month - weeks into the
    server's future, so no assertion here depends on where the test
    happens to land inside a minute or hour boundary (the date_trunc seed
    this test used before could leave the chained next fire 60ms ahead of
    the server clock, making the final assertion a boundary coin flip).
    """
    import taskq.worker.cron_loop as cron_loop_mod

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        server_now = await _server_now(deps.dispatcher_pool)
        # Pick a day of the month ~2 weeks away (1..28) so the chained next
        # fire never collides with server_now even at 00:00-00:30 UTC on the
        # 1st of a month.
        target_day = ((server_now.day + 13) % 28) + 1
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "due_actor")
            await _insert_schedule(
                conn,
                schema,
                "due_actor",
                cron_expr=f"0 0 {target_day} * *",
                next_fire_at=server_now - timedelta(minutes=30),
            )

        monkeypatch.setattr(cron_loop_mod, "datetime", _SkewedCronDatetime(timedelta(minutes=-10)))

        await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)

        assert await _job_count(deps.dispatcher_pool, schema, "due_actor") == 1

        # Exactly once: the chain re-anchored to the server clock, so a
        # second tick after the clock caught up finds nothing due and
        # fires no twin.
        await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)
        assert await _job_count(deps.dispatcher_pool, schema, "due_actor") == 1, (
            "a schedule whose due time passed while the leader's clock was "
            "skewed must fire exactly once - a second tick after the clock "
            "caught up must not double-fire it"
        )

        async with deps.dispatcher_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT next_fire_at, last_fired_at "  # Why: schema is fixture-generated
                f'FROM "{schema}".cron_schedules WHERE actor = $1',
                "due_actor",
            )
        assert row is not None
        assert row["last_fired_at"] is not None
        assert row["next_fire_at"] > await _server_now(deps.dispatcher_pool), (
            "the chained next fire must be anchored to the server clock - "
            "a leader skewed behind must not chain the schedule into the "
            "server's past"
        )


@pytest.mark.asyncio
async def test_ti12_fired_job_dispatch_eligible_under_ahead_clock_skew(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """C7 pin: a schedule due by the SERVER clock fires while the leader's
    Python clock is 10 minutes AHEAD, and the fired job is immediately
    dispatch-eligible - ``status='pending'`` and ``scheduled_at <=
    clock_timestamp()``. An enqueue stamping the job with the
    skewed Python ``datetime.now(UTC)`` (10 min in the server's future) lands it
    ``status='scheduled'`` and invisible to dispatch for the
    skew duration. The fire passes ``scheduled_at=None`` so the
    enqueue SQL stamps the server clock (``COALESCE($n, now())``) and
    decides status in the same statement."""
    import taskq.worker.cron_loop as cron_loop_mod

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "eligible_actor")
            schedule_id = await _insert_schedule(
                conn,
                schema,
                "eligible_actor",
                cron_expr="* * * * *",
                next_fire_at=datetime.now(UTC),
            )
            # Why date_trunc: due by the server clock (the current minute
            # boundary is always in the past) without the fixed-offset
            # wall-clock race noted in ti11.
            await conn.execute(
                f'UPDATE "{schema}".cron_schedules '  # Why: schema is fixture-generated; id is $1-bound
                f"SET next_fire_at = date_trunc('minute', clock_timestamp()) "
                f"WHERE id = $1",
                schedule_id,
            )

        monkeypatch.setattr(cron_loop_mod, "datetime", _SkewedCronDatetime(timedelta(minutes=10)))

        await _tick(deps.dispatcher_pool, deps.settings, backend, schema, worker_id)

        assert await _job_count(deps.dispatcher_pool, schema, "eligible_actor") == 1
        assert (
            await _dispatch_eligible_count(deps.dispatcher_pool, schema, "eligible_actor") == 1
        ), (
            "a cron-fired job must be immediately dispatch-eligible even when "
            "the leader's Python clock is skewed ahead - the enqueue must "
            "stamp the server clock, not the leader's"
        )


# ── dst_strategy survives the round trip through the database ──────
#
# `dst_strategy` is a persisted, check-constrained column set through the
# public schedule API, and `fire_schedule` has a whole branch that enqueues a
# second job for the repeated hour when it is 'allof'.  That branch is only
# reachable if the tick actually reads the column back.


@pytest.mark.asyncio
async def test_allof_schedule_fires_both_occurrences_of_a_repeated_hour(pg_dsn: str) -> None:
    """A schedule stored with ``dst_strategy='allof'`` whose next fire lands in
    a DST fall-back overlap enqueues both occurrences of the ambiguous local
    time - the contract 'allof' exists to provide.

    America/New_York fell back on 2025-11-02 at 02:00 EDT → 01:00 EST, so local
    01:30 happened twice: 05:30Z and 06:30Z. Firing from 01:00 EDT, an 'allof'
    schedule owes a job for each; 'skip' owes one.

    The catch-up window is widened for this test so the fixed historical fire
    time is caught up rather than skipped - the DST dates are calendar facts
    and cannot be expressed relative to now.
    """
    schema_name = f"test_cron_{new_base62()}"
    async with _open_cron_single(pg_dsn, schema_name) as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_CRON_CATCH_UP_WINDOW": "P3650D",
            }
        )
        fire_at = datetime(2025, 11, 2, 5, 0, tzinfo=UTC)  # 01:00 edt, before the repeat

        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "allof_actor")
            await _insert_schedule(
                conn,
                schema,
                "allof_actor",
                cron_expr="30 1 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                next_fire_at=fire_at,
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn, conn.transaction():
            await tick_cron(conn, settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            scheduled_ats: list[datetime] = [
                r["scheduled_at"]
                for r in await conn.fetch(
                    f'SELECT scheduled_at FROM "{schema}".jobs WHERE actor = $1 '  # Why: schema is fixture-derived; the value is $1-bound
                    f"ORDER BY scheduled_at",
                    "allof_actor",
                )
            ]

        assert len(scheduled_ats) == 2, (
            f"'allof' must enqueue both occurrences of the repeated hour, got {scheduled_ats}"
        )
        # The due fire is enqueued immediately (server-stamped "now"); the
        # second occurrence of the ambiguous 01:30 is enqueued for its own
        # instant, 06:30Z - the one a 'skip' schedule never produces.
        assert datetime(2025, 11, 2, 6, 30, tzinfo=UTC) in scheduled_ats


@pytest.mark.asyncio
async def test_skip_schedule_fires_a_repeated_hour_only_once(pg_dsn: str) -> None:
    """The control for the test above: the same schedule stored with the
    default ``dst_strategy='skip'`` owes exactly one job for the repeated
    hour. Without this pair, 'allof' passing would not prove the column was
    read - only that two jobs appeared."""
    schema_name = f"test_cron_{new_base62()}"
    async with _open_cron_single(pg_dsn, schema_name) as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_CRON_CATCH_UP_WINDOW": "P3650D",
            }
        )

        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "skip_actor")
            await _insert_schedule(
                conn,
                schema,
                "skip_actor",
                cron_expr="30 1 * * *",
                timezone="America/New_York",
                dst_strategy="skip",
                next_fire_at=datetime(2025, 11, 2, 5, 0, tzinfo=UTC),
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn, conn.transaction():
            await tick_cron(conn, settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            job_count: int = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',  # Why: schema is fixture-derived; the value is $1-bound
                "skip_actor",
            )

        assert job_count == 1


@pytest.mark.asyncio
async def test_cron_fire_stamps_stored_actor_defaults_without_a_declared_policy(
    pg_dsn: str,
) -> None:
    """A fire whose actor has no in-process fire policy still carries the
    priority and tags workers synced into ``actor_config``: the stored row is
    the one source an upgraded leader whose registry lacks the actor can reach,
    and a fire that dropped them would dispatch behind its peers and be
    invisible to tag-scoped consumers. A pre-upgrade leader does not read these
    columns and continues firing with its own declaration priority (or 0) and
    no tags until leadership moves."""
    schema_name = f"test_cron_{new_base62()}"
    async with _open_cron_single(pg_dsn, schema_name) as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(
                conn,
                schema,
                "defaults_actor",
                default_priority=6,
                actor_tags=("nightly", "billing"),
            )
            await _insert_schedule(
                conn, schema, "defaults_actor", next_fire_at=datetime.now(UTC) - timedelta(hours=2)
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn, conn.transaction():
            fired = await tick_cron(conn, deps.settings, backend, schema, worker_id)

        assert fired == 1
        async with deps.dispatcher_pool.acquire() as conn:
            job = await conn.fetchrow(
                f'SELECT priority, tags FROM "{schema}".jobs WHERE actor = $1',  # Why: schema is fixture-derived; the actor is $1-bound
                "defaults_actor",
            )

        assert job is not None
        assert job["priority"] == 6
        assert job["tags"] == ["nightly", "billing"]


@pytest.mark.asyncio
async def test_cron_fire_carries_the_worker_synced_defaults_without_a_policy(
    pg_dsn: str,
) -> None:
    """The assembled cron path: a real ``@actor(...)`` declaration boot-syncs
    into ``actor_config``, and a leader tick with no in-process policy for the
    actor still fires with those stored defaults.

    This covers an upgraded leader whose registry lacks the actor; a
    pre-upgrade leader continues firing with its own declaration priority (or
    0) and no tags until leadership moves. Dropping the row's stored defaults
    on an upgraded leader would land priority 0 with no tags.
    """
    from taskq.testing.actor import EmptyPayload
    from taskq.worker.startup import sync_actor_config

    @actor(
        name="synced_defaults_actor",
        queue="defaults_queue",
        priority=4,
        tags=["billing", "nightly"],
    )
    async def synced_defaults_actor(payload: EmptyPayload) -> None:
        pass

    schema_name = f"test_cron_{new_base62()}"
    async with _open_cron_single(pg_dsn, schema_name) as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await sync_actor_config(
                conn, [actor_config_from_ref(synced_defaults_actor)], schema=schema
            )
            await _insert_schedule(
                conn,
                schema,
                synced_defaults_actor.name,
                next_fire_at=datetime.now(UTC) - timedelta(hours=2),
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn, conn.transaction():
            fired = await tick_cron(conn, deps.settings, backend, schema, worker_id)

        assert fired == 1
        async with deps.dispatcher_pool.acquire() as conn:
            job = await conn.fetchrow(
                f'SELECT priority, tags FROM "{schema}".jobs WHERE actor = $1',  # Why: schema is fixture-derived; the actor is $1-bound
                synced_defaults_actor.name,
            )

        assert job is not None
        assert job["priority"] == 4
        assert job["tags"] == ["billing", "nightly"]


@pytest.mark.asyncio
async def test_cron_fire_falls_back_to_the_declared_policy_when_stored_defaults_are_null(
    pg_dsn: str,
) -> None:
    """The other half of the precedence: a row that predates the defaults sync
    keeps the declaration's priority and tags, so an upgrade boot that has not
    yet re-synced every actor still fires exactly as before."""
    schema_name = f"test_cron_{new_base62()}"
    async with _open_cron_single(pg_dsn, schema_name) as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "unsynced_actor")
            await _insert_schedule(
                conn, schema, "unsynced_actor", next_fire_at=datetime.now(UTC) - timedelta(hours=2)
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn, conn.transaction():
            fired = await tick_cron(
                conn,
                deps.settings,
                backend,
                schema,
                worker_id,
                actor_policies={"unsynced_actor": ActorFirePolicy(priority=4, tags=("declared",))},
            )

        assert fired == 1
        async with deps.dispatcher_pool.acquire() as conn:
            job = await conn.fetchrow(
                f'SELECT priority, tags FROM "{schema}".jobs WHERE actor = $1',  # Why: schema is fixture-derived; the actor is $1-bound
                "unsynced_actor",
            )

        assert job is not None
        assert job["priority"] == 4
        assert job["tags"] == ["declared"]


@pytest.mark.asyncio
async def test_allof_twin_preserves_complete_fire_defaults(pg_dsn: str) -> None:
    """Both rows of a DST ``allof`` overlap carry the actor's complete fire
    contract through real Postgres: the stored retry curve, ``result_ttl`` and
    attempts, plus priority and tags and the registry's ``start_to_close`` and
    schedule-to-close interval. Both occurrences of one repeated hour must
    run under the same contract; a separate twin constructor could otherwise
    drop the stored curve, the stored actor defaults, or the declaration's
    timeouts.
    """
    schema_name = f"test_cron_{new_base62()}"
    async with _open_cron_single(pg_dsn, schema_name) as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_CRON_CATCH_UP_WINDOW": "P3650D",
            }
        )
        fire_at = datetime(2025, 11, 2, 5, 0, tzinfo=UTC)  # 01:00 EDT, before the repeat
        schedule_to_close_interval = timedelta(hours=2)
        result_ttl = timedelta(seconds=900)

        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(
                conn,
                schema,
                "allof_actor",
                max_attempts=5,
                retry_kind="indefinite",
                max_pending=4,
                retry_base=timedelta(seconds=600),
                retry_cap=timedelta(seconds=7200),
                retry_backoff="fixed",
                retry_jitter=0.0,
                result_ttl=result_ttl.total_seconds(),
                default_priority=2,
                actor_tags=("allof", "nightly"),
            )
            schedule_id = await _insert_schedule(
                conn,
                schema,
                "allof_actor",
                cron_expr="30 1 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                next_fire_at=fire_at,
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn, conn.transaction():
            await tick_cron(
                conn,
                settings,
                backend,
                schema,
                worker_id,
                actor_policies={
                    "allof_actor": ActorFirePolicy(
                        # The stored cap (4) is authoritative over this
                        # literal, so both occurrences fit one tick; under
                        # the literal the twin would be deferred.
                        max_pending=1,
                        # The stored priority (2) and tags are authoritative
                        # over this declaration, so the assertions below
                        # prove the twin inherits the STORED contract.
                        priority=7,
                        tags=("declared",),
                        start_to_close=timedelta(minutes=3),
                        schedule_to_close_interval=schedule_to_close_interval,
                    )
                },
            )

        async with deps.dispatcher_pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT scheduled_at, priority, tags, max_attempts, retry_kind, "  # Why: schema is fixture-derived; every value below is read back, none bound
                f"retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter, "
                f"start_to_close, schedule_to_close, result_expires_at, metadata "
                f'FROM "{schema}".jobs WHERE actor = $1 ORDER BY scheduled_at',
                "allof_actor",
            )

        assert len(rows) == 2, "'allof' owes both occurrences of the repeated hour"
        scheduled_ats = [row["scheduled_at"] for row in rows]
        assert scheduled_ats[0] != scheduled_ats[1], (
            "the twin is enqueued at its own instant, the primary immediately"
        )
        assert datetime(2025, 11, 2, 6, 30, tzinfo=UTC) in scheduled_ats, (
            "the twin's instant is the second occurrence of the repeated 01:30"
        )
        # The engine's deadline rule is always ``schedule_to_close =
        # enqueue_clock + interval``, where the twin's interval carries its
        # lead wait from the tick's server clock. This scenario seeds a past
        # overlap (the widened catch-up window covers the 2025-11-02 dates),
        # so the twin's scheduled_at predates the tick and the overdue clamp
        # zeroes its wait: both rows collapse to ``enqueue_clock + budget``,
        # which is exactly ``max(enqueue_clock, row.scheduled_at) + budget``.
        # Anchoring the checks to the INSERT statement's own server clock
        # keeps them independent of read latency and app<->DB drift; the
        # tolerance covers the statement's distinct clock_timestamp() calls,
        # which are microseconds apart.
        statement_clock = max(scheduled_ats)
        deadline_tolerance = timedelta(seconds=1)
        for row in rows:
            assert row["priority"] == 2
            assert row["tags"] == ["allof", "nightly"]
            assert row["max_attempts"] == 5
            assert row["retry_kind"] == "indefinite"
            assert row["retry_base_seconds"] == 600.0
            assert row["retry_cap_seconds"] == 7200.0
            assert row["retry_backoff"] == "fixed"
            assert row["retry_jitter"] == 0.0
            assert row["start_to_close"] == timedelta(minutes=3)
            assert row["schedule_to_close"] is not None, (
                "the declared schedule-to-close interval never reached the row"
            )
            assert (
                row["schedule_to_close"]
                >= row["scheduled_at"] + schedule_to_close_interval - deadline_tolerance
            ), (
                "the engine's law: a row's deadline never lands meaningfully "
                "before its own due instant plus the inherited budget, overdue "
                "or future (the tolerance absorbs the INSERT's distinct "
                "clock_timestamp() reads, microseconds apart)"
            )
            assert (
                abs((row["schedule_to_close"] - statement_clock) - schedule_to_close_interval)
                <= deadline_tolerance
            ), "the interval form reached the row, anchored to the fire"
            assert row["result_expires_at"] is not None
            assert abs((row["result_expires_at"] - statement_clock) - result_ttl) <= (
                deadline_tolerance
            ), "the stored result TTL reached the row, anchored to the fire"
            metadata = _jsonb_to_dict(row["metadata"])
            assert metadata == {"cron_schedule_id": str(schedule_id)}


# ── One declaration, every fire path (assembled cross-path parity) ───────


# America/New_York's 2025 fall-back: local 01:30 occurs at both 05:30Z and
# 06:30Z, the daily expression's due slot that makes an ``allof`` schedule
# fire the primary and the twin in one tick. Anchored to the schedule row's
# own ``next_fire_at`` with a catch-up window covering it (the established
# shape of ``test_allof_twin_preserves_complete_fire_defaults`` above), so
# the scenario does not re-arm with the wall calendar.
_FALLBACK_PRE_2025_UTC = datetime(2025, 11, 2, 5, 0, tzinfo=UTC)
_FALLBACK_SECOND_2025_UTC = datetime(2025, 11, 2, 6, 30, tzinfo=UTC)


@pytest.mark.asyncio
async def test_one_declaration_feeds_cron_allof_twin_and_admin_run_now_identically(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The assembled pin: ONE real ``@actor(...)`` declaration, synced by the
    real startup path and projected once, fires through the cron tick (its
    immediate slot and the DST ``allof`` twin) and a registry-wired admin
    run-now against real Postgres, and every persisted job row agrees on the
    queue, priority, ``max_attempts``, retry kind and curve, ``start_to_close``,
    payload, and the schedule provenance stamp.

    The deadline columns are the one thing separate enqueues may not share:
    each is asserted relative to ITS OWN enqueue's DB clock (the interval,
    not an absolute instant, is the contract), so the assertion is immune to
    the separate statement clocks of the tick and the run-now enqueue.
    """
    pytest.importorskip("fastapi")
    import httpx
    from fastapi import FastAPI

    from taskq._fire_policy import project_actor_fire_policy
    from taskq.testing.actor import EmptyPayload
    from taskq.web.admin import create_router, setup_admin_state
    from taskq.worker.startup import sync_actor_config

    # The admin router reads its gates from settings at create_router time.
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    # httpx, like a browser, will not store a Secure cookie over http://testserver.
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")

    @actor(
        name="parity_actor",
        queue="parity_queue",
        priority=7,
        max_pending=9,
        start_to_close=timedelta(minutes=3),
        result_ttl=timedelta(seconds=900),
        retry=RetryPolicy(
            kind="indefinite",
            max_attempts=4,
            time_budget=timedelta(hours=2),
            base=timedelta(seconds=90),
            cap=timedelta(minutes=30),
            backoff="linear",
            jitter=0.1,
        ),
    )
    async def parity_actor(payload: EmptyPayload) -> None:
        pass

    ref = parity_actor
    policy = project_actor_fire_policy(ref)

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_CRON_CATCH_UP_WINDOW": "P3650D",
            }
        )

        async with deps.dispatcher_pool.acquire() as conn:
            # The startup path itself: the same carrier construction the
            # worker bootstrap runs, through the real sync.
            await sync_actor_config(conn, [actor_config_from_ref(ref)], schema=schema)
            schedule_id = await _insert_schedule(
                conn,
                schema,
                ref.name,
                cron_expr="30 1 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                next_fire_at=_FALLBACK_PRE_2025_UTC,
                metadata={"static_payload": {"source": "parity"}},
            )

        # The bootstrap's projection, verbatim: one map handed to the tick.
        tick_policies = {ref.name: policy}
        clock_before_tick = await deps.dispatcher_pool.fetchval("SELECT clock_timestamp()")
        async with _tick_conn(deps.dispatcher_pool, schema) as conn, conn.transaction():
            await tick_cron(
                conn,
                settings,
                backend,
                schema,
                worker_id,
                actor_policies=tick_policies,
            )
        clock_after_tick = await deps.dispatcher_pool.fetchval("SELECT clock_timestamp()")

        async with deps.dispatcher_pool.acquire() as conn:
            tick_rows = await conn.fetch(
                f"SELECT id, status, scheduled_at, queue, priority, max_attempts, "
                f"retry_kind, retry_base_seconds, retry_cap_seconds, retry_backoff, "
                f"retry_jitter, start_to_close, schedule_to_close, result_expires_at, "
                f"payload, metadata "
                f'FROM "{schema}".jobs WHERE actor = $1 ORDER BY scheduled_at',
                ref.name,
            )

        assert len(tick_rows) == 2, "the due slot is the fall-back overlap: tick + allof twin"
        twin, primary = tick_rows[0], tick_rows[1]
        assert twin["scheduled_at"] == _FALLBACK_SECOND_2025_UTC, (
            "the twin is enqueued at the repeated hour's second occurrence"
        )

        # The deadline interval anchored to the tick's own enqueue statement:
        # the enqueue's clock ran between the two reads, so the stamped
        # deadline must land inside the window the reads bound, exactly.
        # The seeded overlap is past (2025-11-02 against the live clock), so
        # the twin's overdue clamp zeroes its lead wait and both rows carry
        # ``enqueue_clock + budget`` -- which is also
        # ``max(enqueue_clock, row.scheduled_at) + budget``, the engine's
        # law for a twin of any due instant.
        schedule_to_close_interval = timedelta(hours=2)
        result_ttl = timedelta(seconds=900)
        deadline_tolerance = timedelta(seconds=1)
        for row in tick_rows:
            assert (
                row["schedule_to_close"]
                >= row["scheduled_at"] + schedule_to_close_interval - deadline_tolerance
            ), (
                "a row's deadline never lands meaningfully before its own due "
                "instant plus the inherited budget, overdue or future (the "
                "tolerance absorbs the INSERT's distinct clock_timestamp() "
                "reads, microseconds apart)"
            )
            assert clock_before_tick + schedule_to_close_interval <= row["schedule_to_close"]
            assert row["schedule_to_close"] <= clock_after_tick + schedule_to_close_interval
            assert clock_before_tick + result_ttl <= row["result_expires_at"]
            assert row["result_expires_at"] <= clock_after_tick + result_ttl

        bundle = create_router(
            deps.dispatcher_pool,
            schema=schema,
            backend=backend,
            base_path="/admin",
            actor_fire_policies={ref.name: policy},
        )
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            follow_redirects=False,
        ) as client:
            await client.get("/admin/schedules")
            resp = await client.post(
                f"/admin/schedules/{schedule_id}/run",
                data={"csrf_token": client.cookies.get("taskq_csrf_token", "")},
            )
        assert resp.status_code == 303, f"run-now refused: {resp.status_code}"

        async with deps.dispatcher_pool.acquire() as conn:
            run_now_rows = await conn.fetch(
                f"SELECT status, scheduled_at, queue, priority, max_attempts, "
                f"retry_kind, retry_base_seconds, retry_cap_seconds, retry_backoff, "
                f"retry_jitter, start_to_close, schedule_to_close, result_expires_at, "
                f"payload, metadata "
                f'FROM "{schema}".jobs WHERE actor = $1 AND id <> ALL($2)',
                ref.name,
                [row["id"] for row in tick_rows],
            )

        assert len(run_now_rows) == 1, "run-now enqueued exactly one further fire"
        run_now = run_now_rows[0]
        assert run_now["status"] == "pending", "run-now is immediate, server-stamped"
        # The run-now row's deadlines, anchored to its own enqueue clock (the
        # statement stamps scheduled_at and both deadlines from the same
        # statement's clock reads): the interval is the contract, not an
        # absolute instant, and the tolerance absorbs the reads' microsecond
        # spread.
        assert (
            abs(
                (run_now["schedule_to_close"] - run_now["scheduled_at"])
                - schedule_to_close_interval
            )
            <= deadline_tolerance
        )
        assert abs((run_now["result_expires_at"] - run_now["scheduled_at"]) - result_ttl) <= (
            deadline_tolerance
        )

        # The assembled contract: every row, all three fire paths, one agreement.
        for row in (twin, primary, run_now):
            assert row["queue"] == "parity_queue"
            assert row["priority"] == 7
            assert row["max_attempts"] == 4
            assert row["retry_kind"] == "indefinite"
            assert row["retry_base_seconds"] == 90.0
            assert row["retry_cap_seconds"] == 1800.0
            assert row["retry_backoff"] == "linear"
            assert row["retry_jitter"] == 0.1
            assert row["start_to_close"] == timedelta(minutes=3)
            assert _jsonb_to_dict(row["payload"]) == {"source": "parity"}
            assert _jsonb_to_dict(row["metadata"]) == {"cron_schedule_id": str(schedule_id)}


@pytest.mark.asyncio
async def test_assembled_overlap_skip_flow_from_declaration_through_admin_to_tick(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Assembled overlap="skip" flow on real Postgres: declared cron spec and
    worker bootstrap registration, Admin schedules display, run-now bypass,
    due-tick suppression with commit-gated observability, and post-terminal
    firing through real production entry points."""
    pytest.importorskip("fastapi")
    import httpx
    from fastapi import FastAPI

    import taskq.scheduler as scheduler_mod
    from taskq.web.admin import create_router, setup_admin_state

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    monkeypatch.setattr(scheduler_mod, "_CRON_REGISTRY", [])
    _OVERLAP_FLOW_FACTORY_CALLS.clear()
    reader = setup_meter(monkeypatch)

    actor_name = "overlap_e2e_actor"
    schedule_name = "assembled-overlap"
    cron_expr = "* * * * *"
    spec = cron(
        cron_expr,
        actor_name,
        name=schedule_name,
        overlap="skip",
        payload_factory="tests.test_cron_integration._overlap_flow_payload_factory",
    )
    assert spec.overlap == "skip"
    assert schedule_name in {s.name for s in scheduler_mod.get_registered_crons()}

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        await _register_cron_schedules(
            backend, deps, deps.settings, scheduler_mod.get_registered_crons()
        )
        registered = await backend.get_schedule_by_name(actor_name, schedule_name)
        assert registered is not None
        assert registered.overlap == "skip"
        schedule_id = registered.id

        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, actor_name)

        now = await _server_now(deps.dispatcher_pool)
        due = now - timedelta(minutes=2)
        updated = await backend.update_schedule(schedule_id, ScheduleUpdateArgs(next_fire_at=due))
        assert updated.overlap == "skip"
        assert updated.next_fire_at == due

        bundle = create_router(
            deps.dispatcher_pool,
            schema=schema,
            backend=backend,
            base_path="/admin",
        )
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            follow_redirects=False,
        ) as client:
            page = await client.get("/admin/schedules")
            assert page.status_code == 200
            actor_rows = [row for row in page.text.split("<tr") if actor_name in row]
            assert len(actor_rows) == 1, "expected exactly one schedules row for the actor"
            assert ">Skip</span>" in actor_rows[0]

            # A real scheduled fire creates the first active job for this
            # schedule, so the run-now below exercises the overlap bypass
            # while an active stamped job already exists.
            async with _tick_conn(deps.dispatcher_pool, schema) as tick_conn:
                async with tick_conn.transaction():
                    fired = await tick_cron(tick_conn, deps.settings, backend, schema, worker_id)
            assert fired == 1
            assert _OVERLAP_FLOW_FACTORY_CALLS == [1]

            csrf_token = page.cookies.get("taskq_csrf_token", "")
            run_resp = await client.post(
                f"/admin/schedules/{schedule_id}/run",
                data={"csrf_token": csrf_token},
            )
            assert run_resp.status_code == 303

        async with deps.dispatcher_pool.acquire() as conn:
            jobs = await conn.fetch(
                f'SELECT id, status, payload, metadata FROM "{schema}".jobs '  # Why: schema is fixture-generated; actor is bound below.
                "WHERE actor = $1",
                actor_name,
            )
        assert len(jobs) == 2, "the scheduled fire and the run-now fire both landed"
        assert _OVERLAP_FLOW_FACTORY_CALLS == [1, 2]
        by_invocation = {_jsonb_to_dict(job["payload"])["invocation"]: job for job in jobs}
        assert sorted(by_invocation) == [1, 2]
        for job in jobs:
            assert job["status"] == "pending"
            assert _jsonb_to_dict(job["metadata"])["cron_schedule_id"] == str(schedule_id)
        scheduled_job_id = by_invocation[1]["id"]
        run_now_job_id = by_invocation[2]["id"]

        # Retire the earlier scheduled job so the run-now job is the active
        # blocker the next due tick observes. A prior error and two strikes
        # make any failure-accounting write visible to this assembled check.
        assert await backend.write_cancel_request(
            JobId(scheduled_job_id), "terminal setup for overlap flow"
        )
        await backend.update_schedule(
            schedule_id,
            ScheduleUpdateArgs(consecutive_failures=2, last_fire_error="prior failure"),
        )

        before_suppression = await backend.get_schedule_by_name(actor_name, schedule_name)
        assert before_suppression is not None
        assert before_suppression.consecutive_failures == 2
        assert before_suppression.last_fire_error == "prior failure"
        next_before = before_suppression.next_fire_at
        last_fired_before = before_suppression.last_fired_at
        assert last_fired_before is not None
        expected_next = compute_next_fire_after(cron_expr, "UTC", next_before)[0]

        with structlog.testing.capture_logs() as captured:
            async with _tick_conn(deps.dispatcher_pool, schema) as tick_conn:
                async with tick_conn.transaction():
                    fired = await tick_cron(tick_conn, deps.settings, backend, schema, worker_id)
        assert fired == 0
        assert _OVERLAP_FLOW_FACTORY_CALLS == [1, 2], (
            "a suppressed fire must not call its payload factory"
        )
        after_suppression = await backend.get_schedule_by_name(actor_name, schedule_name)
        assert after_suppression is not None
        assert after_suppression.next_fire_at == expected_next
        assert after_suppression.next_fire_at > next_before
        assert after_suppression.last_fired_at == last_fired_before
        assert after_suppression.last_fire_error == "prior failure"
        assert after_suppression.consecutive_failures == 2
        assert after_suppression.enabled is True

        events = [e for e in captured if e["event"] == "cron-overlap-suppressed"]
        assert len(events) == 1, f"expected one suppression event; saw {captured}"
        event = events[0]
        assert event["log_level"] == "info"
        assert event["kind"] == "cron_fire"
        assert event["actor"] == actor_name
        assert event["schedule_id"] == str(schedule_id)
        assert event["worker_id"] == str(worker_id)
        assert event["blocking_job_id"] == str(run_now_job_id)
        assert datetime.fromisoformat(str(event["next_fire_at"])) == expected_next
        assert event["skipped_slots"] == 0
        assert event["skipped_slots_partial"] is False
        assert not [e for e in captured if e["event"] in ("cron fired", "cron fire failed")]
        counter_points = counter_data_points(reader, "taskq.cron.overlap_suppressions")
        assert [(p.attributes["actor"], p.value) for p in counter_points if p.attributes] == [
            (actor_name, 1)
        ]

        # The run-now job reaches a terminal state; the next due tick fires.
        assert await backend.write_cancel_request(
            JobId(run_now_job_id), "terminal transition for overlap flow"
        )
        with structlog.testing.capture_logs() as recovery_logs:
            async with _tick_conn(deps.dispatcher_pool, schema) as tick_conn:
                async with tick_conn.transaction():
                    fired = await tick_cron(tick_conn, deps.settings, backend, schema, worker_id)
        assert fired == 1
        assert not [e for e in recovery_logs if e["event"] == "cron-overlap-suppressed"]
        assert _OVERLAP_FLOW_FACTORY_CALLS == [1, 2, 3]
        after_recovery = await backend.get_schedule_by_name(actor_name, schedule_name)
        assert after_recovery is not None
        assert after_recovery.next_fire_at > expected_next
        assert after_recovery.last_fired_at is not None
        assert after_recovery.last_fired_at > last_fired_before
        assert after_recovery.consecutive_failures == 0
        async with deps.dispatcher_pool.acquire() as conn:
            all_jobs = await conn.fetch(
                f'SELECT id, status, payload, metadata FROM "{schema}".jobs WHERE actor = $1',
                actor_name,
            )
        assert len(all_jobs) == 3
        fresh = [job for job in all_jobs if job["id"] not in {scheduled_job_id, run_now_job_id}]
        assert len(fresh) == 1
        assert fresh[0]["status"] == "pending"
        assert _jsonb_to_dict(fresh[0]["metadata"])["cron_schedule_id"] == str(schedule_id)
        assert _jsonb_to_dict(fresh[0]["payload"]) == {"invocation": 3}


@pytest.mark.asyncio
async def test_future_twin_interval_survives_the_postgres_deadline_sweep(pg_dsn: str) -> None:
    """The ``wait > 0`` half of the twin deadline contract, on real PG: a
    pre-scheduled future row carrying ``schedule_to_close_interval =
    lead + budget`` (the exact pair shape ``_plan_fire`` emits for a DST
    ``allof`` twin) stays viable through a deadline sweep that expires its
    already-due sibling, and the sweep past its own due instant plus budget
    is what fails it with ``DeadlineExceeded``.

    Calendar-independent: the twin is due ``lead`` from the enqueue clock,
    not on any DST date. The two bounded waits are sized for ``-n 4``
    parallel contention, and the sweep's arbiter is PostgreSQL's own
    ``clock_timestamp()``.
    """
    from taskq._fire_policy import ActorFireConfig, ActorFirePolicy, build_fire_enqueue_args

    budget = timedelta(milliseconds=100)
    lead = timedelta(seconds=2)

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        _worker_id,
    ):
        schedule_id = new_uuid()
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "future_twin_actor")

        # Keep the future instant in the same clock domain as the INSERT and
        # sweep; an app-clock read would make the clock-safe assertion below
        # depend on app<->database skew.
        now = await deps.dispatcher_pool.fetchval("SELECT clock_timestamp()")
        config = ActorFireConfig(queue="default", max_attempts=3, retry_kind="indefinite")
        provenance = {"cron_schedule_id": str(schedule_id)}
        # The exact pair shape _plan_fire emits: the immediate occurrence
        # carries the actor's declared budget; the future twin's interval is
        # that budget extended by the lead wait to its own due instant.
        primary_args = build_fire_enqueue_args(
            actor="future_twin_actor",
            payload={},
            config=config,
            policy=ActorFirePolicy(schedule_to_close_interval=budget),
            scheduled_at=None,
            metadata=provenance,
        )
        twin_args = build_fire_enqueue_args(
            actor="future_twin_actor",
            payload={},
            config=config,
            policy=ActorFirePolicy(schedule_to_close_interval=lead + budget),
            scheduled_at=now + lead,
            metadata=provenance,
        )
        primary, twin = await backend.enqueue_batch([primary_args, twin_args])

        assert twin.scheduled_at is not None
        assert twin.schedule_to_close is not None
        # Clock-safe: the INSERT's clock_timestamp() >= the `now` captured
        # before it, so the persisted twin deadline covers its own due
        # instant plus the budget -- an enqueue-clock-anchored twin would be
        # born expired, exactly the defect this shape exists to prevent.
        assert twin.schedule_to_close >= twin.scheduled_at + budget
        assert twin.status == "scheduled"

        # First wait: just past the primary's 100 ms budget, with ~2 s of
        # slack before the twin's lead + budget. The sweep must fail the
        # unclaimed primary and leave the pre-scheduled twin intact.
        await asyncio.sleep(0.15)
        await backend.deadline_sweep()

        twin_row = await backend.get(twin.id)
        assert twin_row is not None
        assert twin_row.status == "scheduled", (
            "the sweep expired a future twin that was never due -- the twin's "
            "deadline landed before its own instant"
        )
        assert twin_row.error_class is None
        primary_row = await backend.get(primary.id)
        assert primary_row is not None
        assert primary_row.status == "failed"
        assert primary_row.error_class == "DeadlineExceeded"

        # Second wait: past the twin's lead + budget, so the inherited
        # deadline still binds (the fix must not drop the twin's deadline
        # to unbounded either).
        await asyncio.sleep((lead + budget + timedelta(milliseconds=200)).total_seconds())
        await backend.deadline_sweep()

        swept_twin = await backend.get(twin.id)
        assert swept_twin is not None
        assert swept_twin.status == "failed"
        assert swept_twin.error_class == "DeadlineExceeded"


@pytest.mark.asyncio
async def test_leader_forwards_actor_policies_to_the_cron_tick(pg_dsn: str) -> None:
    """The production forwarding chain end to end on real PG: a real
    ``MaintenanceLeader`` built with ``actor_policies`` elects, its cron
    loop ticks, and the fired job row carries every declared fire default.
    The unit suite pins ``_plan_fire`` and ``test_worker_di_bootstrap``
    inspects only the bootstrap kwargs -- this closes the unverified hop
    between them (``MaintenanceLeader.__init__`` -> ``self._actor_policies``
    -> ``_cron_loop`` -> ``tick_cron`` -> persisted row), so dropping the
    forwarding at either end fails here.
    """
    from taskq import project_actor_fire_policy
    from taskq.testing.actor import EmptyPayload
    from taskq.worker.startup import sync_actor_config

    @actor(
        name="forwarded_actor",
        queue="forwarded_queue",
        singleton=True,
        priority=7,
        start_to_close=timedelta(minutes=3),
        result_ttl=timedelta(seconds=900),
        retry=RetryPolicy(
            kind="indefinite",
            max_attempts=4,
            time_budget=timedelta(hours=2),
            base=timedelta(seconds=90),
            cap=timedelta(minutes=30),
            backoff="linear",
            jitter=0.1,
        ),
    )
    async def forwarded_actor(payload: EmptyPayload) -> None:
        pass

    ref = forwarded_actor

    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await sync_actor_config(conn, [actor_config_from_ref(ref)], schema=schema)
            schedule_id = await _insert_schedule(
                conn,
                schema,
                ref.name,
                next_fire_at=datetime.now(UTC) - timedelta(minutes=30),
            )

        leader = MaintenanceLeader(
            deps,
            worker_id,
            backend,
            clock=SystemClock(),
            actor_policies={ref.name: project_actor_fire_policy(ref)},
        )
        shutdown = asyncio.Event()
        run_task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=_HEARTBEAT_INTERVAL + 3)
            # Bounded poll: the tick runs each second, so a due schedule
            # lands within a few iterations; no blind fixed sleep.
            row: asyncpg.Record | None = None
            for _ in range(60):
                async with deps.dispatcher_pool.acquire() as conn:
                    row = await conn.fetchrow(
                        f"SELECT queue, priority, max_attempts, retry_kind, "  # Why: schema is fixture-derived; every value below is read back, none bound
                        f"retry_base_seconds, retry_cap_seconds, retry_backoff, "
                        f"retry_jitter, start_to_close, schedule_to_close, "
                        f"scheduled_at, result_expires_at, metadata "
                        f'FROM "{schema}".jobs WHERE actor = $1',
                        ref.name,
                    )
                if row is not None:
                    break
                await asyncio.sleep(0.25)
            assert row is not None, "the leader never fired the due schedule"
        finally:
            shutdown.set()
            run_task.cancel()
            with suppress(asyncio.CancelledError):
                await run_task

        assert row is not None
        schedule_to_close_interval = timedelta(hours=2)
        result_ttl = timedelta(seconds=900)
        deadline_tolerance = timedelta(seconds=1)
        assert row["queue"] == "forwarded_queue"
        assert row["priority"] == 7, "the declared priority reached the fire via the leader"
        assert row["max_attempts"] == 4
        assert row["retry_kind"] == "indefinite"
        assert row["retry_base_seconds"] == 90.0
        assert row["retry_cap_seconds"] == 1800.0
        assert row["retry_backoff"] == "linear"
        assert row["retry_jitter"] == 0.1
        assert row["start_to_close"] == timedelta(minutes=3)
        assert row["schedule_to_close"] is not None
        assert (
            abs((row["schedule_to_close"] - row["scheduled_at"]) - schedule_to_close_interval)
            <= deadline_tolerance
        ), "the declared indefinite budget reached the fire via the leader"
        assert row["result_expires_at"] is not None
        assert abs((row["result_expires_at"] - row["scheduled_at"]) - result_ttl) <= (
            deadline_tolerance
        )
        assert _jsonb_to_dict(row["metadata"]) == {
            "cron_schedule_id": str(schedule_id),
            "singleton": True,
        }, "the declared singleton flag reached the fire via the leader"


# ── The due-check is statement time, not the tick transaction's start ────


@pytest.mark.asyncio
async def test_cron_due_check_is_statement_time_not_transaction_start(pg_dsn: str) -> None:
    """A schedule that falls due *while* the tick transaction is open fires.

    ``tick_cron`` contractually requires an already-open transaction (the
    advisory lock is transaction-scoped), and it is never the first statement
    in it - the lock and the ``server_now`` read come first, and on a leader
    handling a catch-up burst the transaction can be open for seconds.  Under
    the transaction-start ``now()`` the due-check would be pinned to BEGIN, so
    every schedule that came due after the transaction opened is skipped and
    only fires a tick later - repeatedly, whenever ticks run back to back.

    The schedule here becomes due 2 s after BEGIN and the tick runs 3 s in:
    ``clock_timestamp()`` sees it due, ``now()`` does not.
    """
    async with _open_cron_single(pg_dsn, f"test_cron_{new_base62()}") as (
        schema,
        _stack,
        deps,
        backend,
        worker_id,
    ):
        async with deps.dispatcher_pool.acquire() as conn:
            await _insert_actor_config(conn, schema, "test_actor")
            await _insert_schedule(
                conn,
                schema,
                "test_actor",
                next_fire_at=datetime.now(UTC) + timedelta(hours=1),
            )

        async with _tick_conn(deps.dispatcher_pool, schema) as conn:
            async with conn.transaction():
                await conn.execute(
                    f'UPDATE "{schema}".cron_schedules '
                    "SET next_fire_at = clock_timestamp() + interval '2 seconds'"
                )
                await conn.execute("SELECT pg_sleep(3)")
                await tick_cron(conn, deps.settings, backend, schema, worker_id)

        async with deps.dispatcher_pool.acquire() as conn:
            job_count: int = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                "test_actor",
            )

        assert job_count == 1, (
            "schedule that fell due inside the open tick transaction did not fire - "
            "the due-check read transaction-start time instead of statement time"
        )


# ── Cross-role maintenance leader fire policy parity ───────────────────


@pytest.mark.asyncio
async def test_cross_role_worker_leader_stamps_supplied_policy_and_enforces_it(
    pg_dsn: str,
) -> None:
    """A worker that registers only role B actors, booted through
    ``worker_main_async`` with a supplied fleet fire-policy map, fires role A's
    schema-wide schedules with role A's declared policy: full stamping,
    stored-row precedence, singleton preflight suppression, ``max_pending``
    enforcement, and DST ``allof`` twin stamping."""
    from taskq.testing.actor import EmptyPayload

    @actor(name="cross_role_full_actor", queue="remote_queue")
    async def full_actor(payload: EmptyPayload) -> None:
        del payload

    @actor(name="cross_role_singleton_actor", queue="remote_queue")
    async def singleton_actor(payload: EmptyPayload) -> None:
        del payload

    @actor(name="cross_role_capped_actor", queue="remote_queue")
    async def capped_actor(payload: EmptyPayload) -> None:
        del payload

    @actor(name="cross_role_dst_actor", queue="remote_queue", priority=1, tags=["declared"])
    async def dst_actor(payload: EmptyPayload) -> None:
        del payload

    @actor(name="cross_role_role_b_actor", queue="default")
    async def role_b_actor(payload: EmptyPayload) -> None:
        del payload

    schema = f"test_cron_{new_base62()}".lower()
    await _prepare_worker_schema(pg_dsn, schema)
    full_policy = ActorFirePolicy(
        singleton=True,
        max_pending=8,
        priority=4,
        start_to_close=timedelta(minutes=3),
        schedule_to_close_interval=timedelta(hours=2),
        tags=("policy",),
    )
    singleton_policy = ActorFirePolicy(singleton=True)
    capped_policy = ActorFirePolicy(max_pending=2)
    dst_policy = ActorFirePolicy(
        singleton=False,
        # Keep later historical ticks from adding jobs before the disable lands.
        max_pending=2,
        priority=6,
        start_to_close=timedelta(minutes=4),
        schedule_to_close_interval=timedelta(hours=2),
        tags=("dst",),
    )
    fleet_policies = {
        full_actor.name: full_policy,
        singleton_actor.name: singleton_policy,
        capped_actor.name: capped_policy,
        dst_actor.name: dst_policy,
    }
    conn = await asyncpg.connect(pg_dsn)
    ready_event = asyncio.Event()
    worker: asyncio.Task[int] | None = None
    try:
        await sync_actor_config(
            conn,
            [
                actor_config_from_ref(full_actor),
                actor_config_from_ref(singleton_actor),
                actor_config_from_ref(capped_actor),
                actor_config_from_ref(dst_actor),
            ],
            schema=schema,
        )
        await conn.execute(
            f'UPDATE "{schema}".actor_config '
            "SET default_priority = 9, actor_tags = ARRAY['stored'], max_pending = 2 "
            "WHERE actor = $1",
            full_actor.name,
        )
        await conn.execute(
            f'UPDATE "{schema}".actor_config SET max_pending = 1 WHERE actor = $1',
            capped_actor.name,
        )
        await conn.execute(
            f'UPDATE "{schema}".actor_config '
            "SET default_priority = NULL, actor_tags = NULL WHERE actor = $1",
            dst_actor.name,
        )
        due_at = await conn.fetchval("SELECT date_trunc('year', clock_timestamp())")
        assert isinstance(due_at, datetime)
        full_sid = await _insert_schedule(
            conn, schema, full_actor.name, cron_expr="0 0 1 1 *", next_fire_at=due_at
        )
        singleton_sid = await _insert_schedule(
            conn, schema, singleton_actor.name, next_fire_at=due_at
        )
        capped_sid = await _insert_schedule(
            conn, schema, capped_actor.name, cron_expr="0 0 1 1 *", next_fire_at=due_at
        )
        dst_sid = await _insert_schedule(
            conn,
            schema,
            dst_actor.name,
            cron_expr="30 1 2 11 *",
            timezone="America/New_York",
            dst_strategy="allof",
            overlap_policy="allow",
            next_fire_at=datetime(2025, 11, 2, 5, 0, tzinfo=UTC),
        )
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, max_attempts, retry_kind, status, metadata) "
            "VALUES ($1, $2, 'remote_queue', '{}'::jsonb, 3, 'transient', "
            "$3, '{\"singleton\": true}'::jsonb)",
            new_uuid(),
            singleton_actor.name,
            "pending",
        )
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, max_attempts, retry_kind, status) "
            "VALUES ($1, $2, 'remote_queue', '{}'::jsonb, 3, 'transient', 'pending')",
            new_uuid(),
            capped_actor.name,
        )

        worker = asyncio.create_task(
            worker_main_async(
                _worker_boot_settings(pg_dsn, schema),
                actor_registry={role_b_actor.name: role_b_actor},
                actor_fire_policies=fleet_policies,
                cron_registry=[],
                ready_event=ready_event,
            )
        )
        await _await_worker_ready(ready_event, worker)

        async def _effects_landed() -> bool:
            full_count = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                full_actor.name,
            )
            dst_count = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                dst_actor.name,
            )
            singleton_next = await conn.fetchval(
                f'SELECT next_fire_at FROM "{schema}".cron_schedules WHERE id = $1',
                singleton_sid,
            )
            capped_next = await conn.fetchval(
                f'SELECT next_fire_at FROM "{schema}".cron_schedules WHERE id = $1',
                capped_sid,
            )
            return (
                full_count == 1
                and dst_count == 2
                and isinstance(singleton_next, datetime)
                and singleton_next > due_at
                and isinstance(capped_next, datetime)
                and capped_next > due_at
            )

        await wait_for_condition(
            _effects_landed,
            description="cross-role leader fires and suppresses the seeded schedules",
            timeout=30.0,
            poll_interval=0.02,
        )
        await conn.execute(
            f'UPDATE "{schema}".cron_schedules SET enabled = false WHERE id = ANY($1::uuid[])',
            [full_sid, singleton_sid, capped_sid, dst_sid],
        )

        full_row = await conn.fetchrow(
            f"SELECT queue, priority, tags, start_to_close, schedule_to_close, scheduled_at, metadata "
            f'FROM "{schema}".jobs WHERE actor = $1',
            full_actor.name,
        )
        assert full_row is not None
        assert full_row["queue"] == "remote_queue"
        assert full_row["priority"] == 9, "stored priority stays authoritative"
        assert full_row["tags"] == ["stored"], "stored tags stay authoritative"
        assert full_row["start_to_close"] == timedelta(minutes=3)
        assert abs(
            (full_row["schedule_to_close"] - full_row["scheduled_at"]) - timedelta(hours=2)
        ) <= timedelta(seconds=1)
        assert _jsonb_to_dict(full_row["metadata"]) == {
            "cron_schedule_id": str(full_sid),
            "singleton": True,
        }

        singleton_row = await conn.fetchrow(
            f'SELECT next_fire_at, consecutive_failures FROM "{schema}".cron_schedules WHERE id = $1',
            singleton_sid,
        )
        assert singleton_row is not None
        assert singleton_row["next_fire_at"] > due_at
        assert singleton_row["consecutive_failures"] == 0
        assert (
            await conn.fetchval(
                f"SELECT count(*) FROM \"{schema}\".jobs WHERE metadata->>'cron_schedule_id' = $1",
                str(singleton_sid),
            )
            == 0
        ), "the active singleton blocker suppresses the slot using the supplied policy"

        capped_row = await conn.fetchrow(
            f'SELECT next_fire_at, consecutive_failures FROM "{schema}".cron_schedules WHERE id = $1',
            capped_sid,
        )
        assert capped_row is not None
        assert capped_row["next_fire_at"] > due_at
        assert capped_row["consecutive_failures"] == 0
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                capped_actor.name,
            )
            == 1
        ), "stored max_pending=1 overrides supplied max_pending=2 and suppresses the full slot"

        dst_rows = await conn.fetch(
            f"SELECT scheduled_at, priority, tags, start_to_close, schedule_to_close, metadata "
            f'FROM "{schema}".jobs WHERE actor = $1 ORDER BY scheduled_at',
            dst_actor.name,
        )
        assert len(dst_rows) == 2
        twin = next(
            row
            for row in dst_rows
            if row["scheduled_at"] == datetime(2025, 11, 2, 6, 30, tzinfo=UTC)
        )
        for row in dst_rows:
            assert row["priority"] == 6
            assert row["tags"] == ["dst"]
            assert row["start_to_close"] == timedelta(minutes=4)
            assert row["schedule_to_close"] is not None
            assert _jsonb_to_dict(row["metadata"]) == {"cron_schedule_id": str(dst_sid)}
        assert twin["scheduled_at"] == datetime(2025, 11, 2, 6, 30, tzinfo=UTC)

        stored_full = await conn.fetchrow(
            f"SELECT queue, default_priority, actor_tags, max_pending "
            f'FROM "{schema}".actor_config WHERE actor = $1',
            full_actor.name,
        )
        assert stored_full is not None
        assert stored_full["queue"] == "remote_queue"
        assert stored_full["default_priority"] == 9
        assert stored_full["actor_tags"] == ["stored"]
        assert stored_full["max_pending"] == 2, (
            "supplying a remote policy must not sync or overwrite the remote actor_config row"
        )
    finally:
        if worker is not None:
            await _cancel_worker(worker)
        await conn.close()
        await _drop_worker_schema(pg_dsn, schema)


@pytest.mark.asyncio
async def test_cross_role_leader_matches_owning_leader_fire_policy(pg_dsn: str) -> None:
    """The same schema-wide schedule fired by an owning leader (remote actor
    registered locally) and by a cross-role leader (remote actor absent from
    the registry, policy supplied) persists identical fire policy fields."""
    from taskq import project_actor_fire_policy
    from taskq.testing.actor import EmptyPayload

    @actor(
        name="parity_remote_actor",
        queue="remote_queue",
        singleton=True,
        max_pending=4,
        priority=3,
        start_to_close=timedelta(minutes=2),
        result_ttl=timedelta(seconds=900),
        tags=["parity"],
        retry=RetryPolicy(
            kind="indefinite",
            max_attempts=4,
            time_budget=timedelta(hours=2),
            base=timedelta(seconds=30),
            cap=timedelta(minutes=15),
            backoff="linear",
            jitter=0.1,
        ),
    )
    async def remote_actor(payload: EmptyPayload) -> None:
        del payload

    @actor(name="parity_role_b_actor", queue="default")
    async def role_b_actor(payload: EmptyPayload) -> None:
        del payload

    async def _fire_and_capture(*, register_remote: bool) -> dict[str, object]:
        schema = f"test_cron_{new_base62()}".lower()
        await _prepare_worker_schema(pg_dsn, schema)
        conn = await asyncpg.connect(pg_dsn)
        ready_event = asyncio.Event()
        worker: asyncio.Task[int] | None = None
        try:
            await sync_actor_config(conn, [actor_config_from_ref(remote_actor)], schema=schema)
            due_at = await conn.fetchval("SELECT date_trunc('year', clock_timestamp())")
            assert isinstance(due_at, datetime)
            schedule_id = await _insert_schedule(
                conn, schema, remote_actor.name, next_fire_at=due_at
            )
            registry = {role_b_actor.name: role_b_actor}
            supplied = None
            if register_remote:
                registry[remote_actor.name] = remote_actor
            else:
                supplied = {remote_actor.name: project_actor_fire_policy(remote_actor)}
            worker = asyncio.create_task(
                worker_main_async(
                    _worker_boot_settings(pg_dsn, schema),
                    actor_registry=registry,
                    actor_fire_policies=supplied,
                    cron_registry=[],
                    ready_event=ready_event,
                )
            )
            await _await_worker_ready(ready_event, worker)

            async def _fired() -> bool:
                count = await conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                    remote_actor.name,
                )
                return bool(count == 1)

            await wait_for_condition(
                _fired,
                description="the seeded schedule fires through the booted leader",
                timeout=30.0,
                poll_interval=0.01,
            )
            await conn.execute(
                f'UPDATE "{schema}".cron_schedules SET enabled = false WHERE id = $1',
                schedule_id,
            )
            row = await conn.fetchrow(
                f"SELECT queue, priority, tags, max_attempts, retry_kind::text AS retry_kind, "
                "retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter, "
                "start_to_close, schedule_to_close, scheduled_at, result_expires_at, metadata "
                f'FROM "{schema}".jobs WHERE actor = $1',
                remote_actor.name,
            )
            assert row is not None
            meta = _jsonb_to_dict(row["metadata"])
            return {
                "queue": row["queue"],
                "priority": row["priority"],
                "tags": row["tags"],
                "max_attempts": row["max_attempts"],
                "retry_kind": row["retry_kind"],
                "retry_base_seconds": row["retry_base_seconds"],
                "retry_cap_seconds": row["retry_cap_seconds"],
                "retry_backoff": row["retry_backoff"],
                "retry_jitter": row["retry_jitter"],
                "start_to_close": row["start_to_close"],
                "schedule_to_close_seconds": round(
                    (row["schedule_to_close"] - row["scheduled_at"]).total_seconds()
                ),
                "result_ttl_seconds": round(
                    (row["result_expires_at"] - row["scheduled_at"]).total_seconds()
                ),
                "singleton": meta.get("singleton"),
            }
        finally:
            if worker is not None:
                await _cancel_worker(worker)
            await conn.close()
            await _drop_worker_schema(pg_dsn, schema)

    owning = await _fire_and_capture(register_remote=True)
    cross_role = await _fire_and_capture(register_remote=False)

    assert cross_role == owning


@pytest.mark.asyncio
async def test_cross_role_capped_dst_fold_delivery_through_worker_main(
    pg_dsn: str,
) -> None:
    """Assembled end to end: a cross-role worker booted with a supplied
    max_pending=1 policy fires a DST allof multi-match schedule, keeps
    next_fire_at on 05:30Z after the first trim, and delivers every fold-0 and
    fold-1 occurrence without exceeding max_pending=1."""
    from taskq.testing.actor import EmptyPayload

    @actor(name="cross_role_dst_capped_actor", queue="remote_queue")
    async def dst_actor(payload: EmptyPayload) -> None:
        del payload

    @actor(name="cross_role_dst_role_b_actor", queue="default")
    async def role_b_actor(payload: EmptyPayload) -> None:
        del payload

    schema = f"test_cron_{new_base62()}".lower()
    await _prepare_worker_schema(pg_dsn, schema)
    first = datetime(2026, 11, 1, 5, 0, tzinfo=UTC)
    expected_steps = [
        datetime(2026, 11, 1, 5, 30, tzinfo=UTC),
        datetime(2026, 11, 1, 6, 0, tzinfo=UTC),
        datetime(2026, 11, 1, 6, 30, tzinfo=UTC),
        datetime(2026, 11, 2, 6, 0, tzinfo=UTC),
    ]
    conn = await asyncpg.connect(pg_dsn)
    gate_conn = await asyncpg.connect(pg_dsn)
    ready_event = asyncio.Event()
    worker: asyncio.Task[int] | None = None
    lock_name = schema_lock_name("cron", schema)
    locked = False
    try:
        await sync_actor_config(conn, [actor_config_from_ref(dst_actor)], schema=schema)
        stored_cap = await conn.fetchval(
            f'SELECT max_pending FROM "{schema}".actor_config WHERE actor = $1',
            dst_actor.name,
        )
        assert stored_cap is None, "the max_pending cap must come from the supplied policy map"
        schedule_id = await _insert_schedule(
            conn,
            schema,
            dst_actor.name,
            cron_expr="*/30 1 * * *",
            timezone="America/New_York",
            dst_strategy="allof",
            overlap_policy="allow",
            next_fire_at=first,
        )

        await gate_conn.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", lock_name)
        locked = True
        worker = asyncio.create_task(
            worker_main_async(
                _worker_boot_settings(pg_dsn, schema),
                actor_registry={role_b_actor.name: role_b_actor},
                actor_fire_policies={dst_actor.name: ActorFirePolicy(max_pending=1)},
                cron_registry=[],
                ready_event=ready_event,
            )
        )
        await _await_worker_ready(ready_event, worker)

        async def _leader_elected() -> bool:
            count = await conn.fetchval(f'SELECT count(*) FROM "{schema}".maintenance_leader')
            return bool(count)

        await wait_for_condition(
            _leader_elected, description="the worker elects maintenance leadership", timeout=30.0
        )

        for expected_jobs, expected_next in enumerate(expected_steps, start=1):
            await gate_conn.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", lock_name)
            locked = False

            async def _tick_landed(target: int = expected_jobs) -> bool:
                count = await conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                    dst_actor.name,
                )
                return bool(count >= target)

            await wait_for_condition(
                _tick_landed,
                description=f"tick delivers occurrence {expected_jobs}",
                timeout=10.0,
                poll_interval=0.01,
            )
            await gate_conn.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", lock_name)
            locked = True

            job_count = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                dst_actor.name,
            )
            assert job_count == expected_jobs
            schedule = await conn.fetchrow(
                f'SELECT next_fire_at FROM "{schema}".cron_schedules WHERE id = $1',
                schedule_id,
            )
            assert schedule is not None
            assert schedule["next_fire_at"] == expected_next, (
                f"after tick {expected_jobs} the schedule must keep {expected_next}; "
                f"got {schedule['next_fire_at']}"
            )
            active = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs '
                "WHERE actor = $1 AND status IN ('pending', 'scheduled', 'running')",
                dst_actor.name,
            )
            assert active == 1, "the delivered occurrence never exceeds max_pending=1"
            await conn.execute(
                f'UPDATE "{schema}".jobs SET status = \'succeeded\'::"{schema}".job_status '
                "WHERE actor = $1 AND status IN ('pending', 'scheduled', 'running')",
                dst_actor.name,
            )

        rows = await conn.fetch(
            f'SELECT queue, metadata FROM "{schema}".jobs WHERE actor = $1',
            dst_actor.name,
        )
        assert len(rows) == 4
        for row in rows:
            assert row["queue"] == "remote_queue"
            meta = _jsonb_to_dict(row["metadata"])
            assert meta == {"cron_schedule_id": str(schedule_id)}
    finally:
        if locked:
            await gate_conn.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", lock_name)
        await gate_conn.close()
        if worker is not None:
            await _cancel_worker(worker)
        await conn.close()
        await _drop_worker_schema(pg_dsn, schema)
