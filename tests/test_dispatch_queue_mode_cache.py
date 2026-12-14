"""Queue-mode resolution cache pins: TTL pickup and explicit invalidation.

Every ``dispatch_batch`` opened its transaction with a queue-mode resolve
round trip (``SELECT name, mode FROM queues WHERE name = any($1)``) for
data that changes only through queue ops. The worker-side
:class:`~taskq.backend._dispatch.QueueStateCache` collapses that per-round
statement to a per-TTL resolve. These pins hold the two halves that make
the collapse safe:

* TTL - a mode change made out of band (another process, raw SQL) is
  picked up once the entry expires: the next dispatch re-resolves through
  the existing query, never through a cached stale mode.
* invalidation - a mode change made in THIS process through the queue-ops
  seam (``set_queue_mode``) is picked up by the very next dispatch: the
  seam clears every live cache, so no TTL window applies to the process
  that made the change.
* the miss path - unknown queues still resolve through the query with the
  ``strict_fifo`` fallback, and an absent row is cached with the same TTL
  bound (a queue configured mid-flight is picked up within the TTL, the
  same propagation bound a mode change gets).

These pins CONVERTED to the real fixture (the mock-subtraction cure): the
statements are the REAL pool's own - a RECORDING PROXY over
``module_pg_pool`` counts the resolve/dispatch statements the real
``_dispatch_batch`` issues (the house pattern:
``tests/test_cancel_where_bounded.py::_StatementRecordingPool``) - the
assertion counts real statements, it never answers for them. The only
double left is the CACHE's clock: the TTL arithmetic is the unit under
test's own domain, and a FakeClock's monotonic advances it without
sleeping.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
import structlog

from taskq._ids import new_base62, new_uuid
from taskq.actor_config_ops import deregister_actor, move_actor_queue
from taskq.backend._dispatch import (
    QUEUE_STATE_CACHE_TTL_SECONDS,
    QueueStateCache,
    _dispatch_batch,
)
from taskq.backend._sql_templates import render
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.queue_ops import set_queue_max_concurrent_per_key, set_queue_mode

pytestmark = pytest.mark.integration

_CLOCK_START = datetime(2025, 1, 1, tzinfo=UTC)


def _fake_clock() -> FakeClock:
    return FakeClock(_CLOCK_START)


class _RecordingDispatchPool:
    """RECORDING PROXY over the real pool (COUNT, DON'T ANSWER).

    Every call delegates to the real connection untouched; the proxy only
    COUNTS: the queue-mode resolves (the resolve reads the queues *table*,
    ``.queues WHERE`` - the dispatch CTE's ``queues`` is a params column,
    so qualified references like ``p.queues`` in the idle-actor prefilter
    never match) and the dispatch-CTE fetches (the claim, whose rendered
    body names the mode variant)."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        resolve_pause: tuple[asyncio.Event, asyncio.Event] | None = None,
    ) -> None:
        self._pool = pool
        self._resolve_pause = resolve_pause
        self.acquire_calls = 0
        self.resolve_fetches = 0
        self.dispatch_fetches = 0
        self.dispatch_sqls: list[str] = []

    @asynccontextmanager
    async def acquire(
        self,
        **kwargs: object,  # Why: asyncpg.Pool.acquire's own kwargs forwarded verbatim.
    ) -> AsyncGenerator[asyncpg.Connection]:
        outer = self
        self.acquire_calls += 1
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]

            class _RecordingConn:
                async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
                    if ".queues WHERE" in sql:
                        outer.resolve_fetches += 1
                    elif "WITH RECURSIVE params AS (" in sql:
                        outer.dispatch_fetches += 1
                        outer.dispatch_sqls.append(sql)
                    rows = await conn.fetch(sql, *args)
                    if outer._resolve_pause is not None and ".queues WHERE" in sql:
                        resolve_read, resume_resolve = outer._resolve_pause
                        resolve_read.set()
                        await resume_resolve.wait()
                    return rows

                def __getattr__(self, name: str) -> object:
                    return getattr(conn, name)

            yield _RecordingConn()  # type: ignore[return-value]


async def _seed_queue(
    pool: asyncpg.Pool, schema: str, name: str, mode: str = "strict_fifo"
) -> None:
    await pool.execute(
        f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '  # noqa: S608  # Why: schema is the fixture-derived test identifier; name/mode are $-bound.
        "ON CONFLICT (name) DO UPDATE SET mode = EXCLUDED.mode",
        name,
        mode,
    )


async def _dispatch(
    pool: _RecordingDispatchPool,
    cache: QueueStateCache | None,
    *,
    queues: list[str],
    schema: str = "taskq",
) -> None:
    """One real _dispatch_batch round through the recording proxy."""
    await _dispatch_batch(
        pool,  # type: ignore[arg-type]  # Why: the proxy is the pool's exact surface; only acquire() is used.
        render(schema),
        2,
        5.0,
        schema,
        new_uuid(),
        queues,
        10,
        timedelta(seconds=30),
        queue_state_cache=cache,
    )


@pytest.fixture
def dispatch_schema(module_pg_schema: ModulePgSchema) -> ModulePgSchema:
    return module_pg_schema


# ── The collapse: one resolve per TTL, not one per round ────────────────


async def test_resolve_runs_once_per_ttl_not_once_per_round(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """Within the TTL every dispatch round skips the resolve statement;
    the round still dispatches (the real CTE fetch happens each time)."""
    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_default")
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=clock.monotonic)

    for _ in range(5):
        await _dispatch(pool, cache, queues=["qm_default"], schema=schema)

    assert pool.resolve_fetches == 1, (
        f"expected ONE queue-mode resolve for 5 dispatch rounds inside the "
        f"TTL, got {pool.resolve_fetches} - the per-round statement is back"
    )
    assert pool.dispatch_fetches == 5, "every round must still dispatch (real claims)"
    assert len(pool.dispatch_sqls) == 5


async def test_mode_change_is_picked_up_within_the_ttl(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """An out-of-band mode change (raw SQL / another process) is picked up
    once the TTL expires: the entry goes stale, the next dispatch
    re-resolves, and the newly-read mode selects the SQL variant."""
    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_ttl_flip", mode="strict_fifo")
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=clock.monotonic)
    tmpl = render(schema)

    await _dispatch(pool, cache, queues=["qm_ttl_flip"], schema=schema)
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_strict_fifo

    # Out-of-band flip on the real row - invisible to this process until
    # the TTL expires.
    await _seed_queue(module_pg_pool, schema, "qm_ttl_flip", mode="round_robin")
    clock.advance(timedelta(seconds=QUEUE_STATE_CACHE_TTL_SECONDS + 0.1))
    await _dispatch(pool, cache, queues=["qm_ttl_flip"], schema=schema)

    assert pool.resolve_fetches == 2, "an expired entry must re-resolve"
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_round_robin, (
        "the re-resolved mode must select the round-robin SQL variant - a "
        "stale cached mode after TTL expiry silently changes dispatch "
        "ordering"
    )


async def test_idle_poll_cadence_rounds_reuse_one_resolve(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """An idle worker's dispatch rounds arrive on the notify fallback poll
    cadence; those rounds must reuse the cached mode, not re-resolve.

    The TTL is measured against the real ``notify_poll_interval`` default,
    so a TTL a poll cadence can catch up with (the miss this pins away)
    fails here.
    """
    assert QUEUE_STATE_CACHE_TTL_SECONDS == 30.0, (
        "the queue-mode cache contract is explicitly 30 seconds; a shorter "
        "TTL can accidentally survive the five-round cadence probe"
    )
    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_idle_polls")
    poll_interval = timedelta(
        seconds=WorkerSettings.load_from_dict(
            {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": schema}
        ).notify_poll_interval
    )
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=clock.monotonic)

    for _ in range(5):
        clock.advance(poll_interval)
        await _dispatch(pool, cache, queues=["qm_idle_polls"], schema=schema)

    assert pool.resolve_fetches == 1, (
        f"5 idle poll rounds ({5 * poll_interval}) inside the queue-mode TTL "
        f"paid {pool.resolve_fetches} queue-mode resolves - a TTL on the poll "
        "cadence expires on the same jittered boundary the poll arrives on, "
        "so idle polls miss the cache and re-read the queues table"
    )
    assert pool.dispatch_fetches == 5, "every round must still dispatch"


async def test_paused_queue_mode_does_not_select_the_running_round_variant(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """A paused queue is absent from the round's mode decision as well as
    its claim list: its round-robin mode must not change how a running
    strict-FIFO queue dispatches or disable that queue's claim cursor."""
    schema = module_pg_schema.schema_name
    running = "qm_running_strict"
    paused = "qm_paused_round_robin"
    await _seed_queue(module_pg_pool, schema, running, mode="strict_fifo")
    await _seed_queue(module_pg_pool, schema, paused, mode="round_robin")
    await module_pg_pool.execute(
        f'UPDATE "{schema}".queues SET paused_at = clock_timestamp() WHERE name = $1',  # noqa: S608  # Why: schema is the fixture-derived test identifier; name is $-bound.
        paused,
    )
    pool = _RecordingDispatchPool(module_pg_pool)

    await _dispatch(
        pool,
        QueueStateCache(clock=_fake_clock().monotonic),
        queues=[running, paused],
        schema=schema,
    )

    tmpl = render(schema)
    assert pool.dispatch_sqls == [tmpl.dispatch_strict_fifo], (
        "a queue the round does not poll must not select the SQL variant; "
        "the paused round-robin row changed the running strict-FIFO round"
    )


# ── Explicit invalidation at the queue-ops seam ─────────────────────────


async def test_mode_change_is_picked_up_immediately_after_queue_ops_invalidation(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """A mode change made in this process through the queue-ops seam is
    visible to the very next dispatch - no TTL window applies to the
    process that made the change, because set_queue_mode clears every
    live cache."""
    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_seam", mode="strict_fifo")
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=clock.monotonic)
    tmpl = render(schema)

    await _dispatch(pool, cache, queues=["qm_seam"], schema=schema)
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_strict_fifo

    async with module_pg_pool.acquire() as ops_conn:
        row = await set_queue_mode(ops_conn, "qm_seam", "round_robin", schema=schema)
    assert row.mode == "round_robin"

    # Clock not advanced: only the seam's invalidation can make this miss.
    await _dispatch(pool, cache, queues=["qm_seam"], schema=schema)
    assert pool.resolve_fetches == 2, (
        "set_queue_mode must clear the live cache - a same-process mode "
        "change served stale for a full TTL is a self-inflicted "
        "propagation delay"
    )
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_round_robin


async def test_partition_cap_clear_invalidates_the_queue_state_cache(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """A cap write through the operator seam clears this process's cache.

    The cache holds resolved queue state; the contract the operator seams share
    is that a queue write made in this process never leaves its own dispatch
    loop serving the pre-write state for a whole TTL. The clock does not move
    here, so only the seam's invalidation can make the next round resolve
    again.
    """
    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_partition_cap", mode="round_robin")
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=clock.monotonic)

    await _dispatch(pool, cache, queues=["qm_partition_cap"], schema=schema)
    assert pool.resolve_fetches == 1

    async with module_pg_pool.acquire() as ops_conn:
        await set_queue_max_concurrent_per_key(ops_conn, "qm_partition_cap", 2, schema=schema)
        cleared = await set_queue_max_concurrent_per_key(
            ops_conn, "qm_partition_cap", None, schema=schema
        )
    assert cleared.max_concurrent_per_key is None

    await _dispatch(pool, cache, queues=["qm_partition_cap"], schema=schema)
    assert pool.resolve_fetches == 2, (
        "clearing a partition cap must clear the live cache - a same-process "
        "change served stale for a full TTL is a self-inflicted propagation "
        "delay"
    )


async def test_invalidation_during_resolve_does_not_restore_a_stale_mode(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A resolve that read before invalidation must not refill afterwards.

    The operator write and the worker's dispatch are concurrent in a process
    hosting both. The in-flight round may finish with the mode it already
    read, but the next round must resolve the newly committed mode rather
    than hitting the stale entry that the older resolve completed with.
    """
    schema = module_pg_schema.schema_name
    queue = "qm_concurrent_invalidation"
    await _seed_queue(module_pg_pool, schema, queue, mode="strict_fifo")
    resolve_read = asyncio.Event()
    resume_resolve = asyncio.Event()
    pool = _RecordingDispatchPool(
        module_pg_pool,
        resolve_pause=(resolve_read, resume_resolve),
    )
    cache = QueueStateCache(clock=_fake_clock().monotonic)
    tmpl = render(schema)

    in_flight = asyncio.create_task(_dispatch(pool, cache, queues=[queue], schema=schema))
    try:
        async with asyncio.timeout(5):
            await resolve_read.wait()
        async with module_pg_pool.acquire() as ops_conn:
            await set_queue_mode(ops_conn, queue, "round_robin", schema=schema)
    finally:
        resume_resolve.set()
        await in_flight
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_strict_fifo, (
        "the in-flight round uses the mode its already-completed read returned"
    )

    await _dispatch(pool, cache, queues=[queue], schema=schema)
    assert pool.resolve_fetches == 2, (
        "the resolve that read before invalidation must not repopulate the "
        "cleared cache with its older result"
    )
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_round_robin


async def test_actor_queue_move_invalidates_a_carried_queue_mode(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Moving an actor can create the target's queue row with a new mode.

    The target may already be negatively cached as strict FIFO. Carrying a
    round-robin source row is a queue-mode mutation, so the next dispatch
    must re-resolve rather than serving the stale fallback for the full TTL.
    """
    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_move_source", mode="round_robin")
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) '  # noqa: S608  # Why: schema is the validated test-fixture identifier.
        "VALUES ('qm_move_actor', 'qm_move_source')",
    )
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=_fake_clock().monotonic)
    tmpl = render(schema)

    # The absent target negatively caches the strict-FIFO fallback.
    await _dispatch(pool, cache, queues=["qm_move_target"], schema=schema)
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_strict_fifo

    moved = await move_actor_queue(
        clean_pg_conn,
        "qm_move_actor",
        "qm_move_target",
        schema=schema,
    )
    assert moved.queues_row_carried, "the move must create the target with the source's mode"

    await _dispatch(pool, cache, queues=["qm_move_target"], schema=schema)
    assert pool.resolve_fetches == 2, "the queue-mode write must invalidate the cached fallback"
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_round_robin, (
        "the carried round-robin mode must govern the very next dispatch, not "
        "wait out the TTL on the target's stale negative entry"
    )


async def test_actor_deregistration_invalidates_a_purged_queue_mode(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Purging an orphaned queue row restores the strict-FIFO fallback.

    A worker may have cached the row's round-robin mode. The deletion is a
    queue-mode mutation just like an upsert or a move's row carry, so the
    very next dispatch must re-resolve rather than retaining the deleted
    mode for the full TTL.
    """
    schema = module_pg_schema.schema_name
    queue = "qm_deregister_purge"
    actor = "qm_deregister_actor"
    await _seed_queue(module_pg_pool, schema, queue, mode="round_robin")
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) '  # noqa: S608  # Why: schema is the validated test-fixture identifier.
        "VALUES ($1, $2)",
        actor,
        queue,
    )
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=_fake_clock().monotonic)
    tmpl = render(schema)

    await _dispatch(pool, cache, queues=[queue], schema=schema)
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_round_robin

    result = await deregister_actor(
        clean_pg_conn,
        actor,
        purge_queue=True,
        schema=schema,
    )
    assert result.queue_purged, "the deregistration must delete the orphaned queue row"

    await _dispatch(pool, cache, queues=[queue], schema=schema)
    assert pool.resolve_fetches == 2, "the queue-row deletion must invalidate the cached mode"
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_strict_fifo, (
        "once the queue row is gone, the next dispatch must use the same "
        "strict-FIFO fallback as any other unconfigured queue"
    )


# ── The miss path and the fallback ─────────────────────────────────────


async def test_unknown_queue_resolves_via_the_query_and_caches_the_fallback(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """A queue with no row resolves through the existing query with the
    strict_fifo fallback (first round), and the absent row is cached with
    the same TTL bound (second round issues no resolve)."""
    schema = module_pg_schema.schema_name
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=clock.monotonic)
    tmpl = render(schema)

    missing = f"qm_missing_{new_base62()}"
    await _dispatch(pool, cache, queues=[missing], schema=schema)
    assert pool.resolve_fetches == 1
    assert pool.dispatch_sqls[-1] == tmpl.dispatch_strict_fifo

    await _dispatch(pool, cache, queues=[missing], schema=schema)
    assert pool.resolve_fetches == 1, "an absent row is cached, not re-read"


async def test_without_a_cache_every_round_resolves(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """queue_state_cache=None preserves the helper's standalone contract:
    resolve per call, exactly the pre-cache behaviour."""
    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_nocache")
    pool = _RecordingDispatchPool(module_pg_pool)

    for _ in range(3):
        await _dispatch(pool, None, queues=["qm_nocache"], schema=schema)

    assert pool.resolve_fetches == 3


# ── Per-backend-instance ownership ─────────────────────────────────────


async def test_backend_instances_cache_independently(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """Two PostgresBackend instances never share mode state: a resolve
    that filled one backend's cache does nothing for the other backend's
    next dispatch - each pays its own one resolve per TTL."""
    from taskq.backend.postgres import PostgresBackend

    schema = module_pg_schema.schema_name
    await _seed_queue(module_pg_pool, schema, "qm_two_backends")
    mock_clock = FakeClock(_CLOCK_START)

    pool_a = _RecordingDispatchPool(module_pg_pool)
    pool_b = _RecordingDispatchPool(module_pg_pool)

    def _settings_for(s: ModulePgSchema) -> object:
        return WorkerSettings.load_from_dict(
            {"pg_dsn": s.pg_dsn, "schema_name": s.schema_name},
        )

    def _deps(proxy: _RecordingDispatchPool) -> object:
        class _Deps:
            dispatcher_pool = proxy
            # The backend reads the capability probe's pool from worker_pool
            # (the role every BackendDeps carries); dispatch is what this
            # test measures, so the same proxy stands in for it.
            worker_pool = proxy

        deps = _Deps()
        deps.settings = _settings_for(module_pg_schema)  # type: ignore[reportAttributeAccessIssue]  # Why: the stub deps satisfies BackendDeps structurally at runtime.
        return deps

    backend_a = PostgresBackend(  # type: ignore[arg-type]  # Why: the stub deps satisfies BackendDeps structurally at runtime.
        deps=_deps(pool_a),
        clock=mock_clock,
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )
    backend_b = PostgresBackend(  # type: ignore[arg-type]  # Why: same as above.
        deps=_deps(pool_b),
        clock=mock_clock,
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )

    for backend in (backend_a, backend_b):
        for _ in range(2):
            await backend.dispatch_batch(
                worker_id=new_uuid(),
                queues=["qm_two_backends"],
                limit=10,
                lock_lease=timedelta(seconds=30),
            )

    assert pool_a.resolve_fetches == 1
    assert pool_b.resolve_fetches == 1, (
        "backend B must pay its own resolve - a cache shared across "
        "backend instances couples workers that share a process (two "
        "workers, two schemas) into one mode view"
    )


async def test_paused_queues_reads_authoritatively_past_warm_cache(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """``PostgresBackend.paused_queues`` must read authoritatively from
    ``queues`` even when ``QueueStateCache`` is warm, matching
    ``InMemoryBackend``'s exact-read contract after an out-of-band SQL pause."""
    from taskq.backend.postgres import PostgresBackend

    schema = module_pg_schema.schema_name
    queue = f"qm_auth_pause_{new_base62()}".lower()
    await _seed_queue(module_pg_pool, schema, queue)
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)

    class _Deps:
        dispatcher_pool = pool
        worker_pool = pool
        settings = WorkerSettings.load_from_dict(
            {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": schema}
        )

    backend = PostgresBackend(  # type: ignore[arg-type]  # Why: stub deps matches BackendDeps structurally.
        deps=_Deps(),
        clock=clock,
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )

    # Warm QueueStateCache with the queue running.
    await backend.dispatch_batch(
        worker_id=new_uuid(),
        queues=[queue],
        limit=10,
        lock_lease=timedelta(seconds=30),
    )
    assert await backend.paused_queues([queue]) == set()

    # Out-of-band SQL pause (does not invalidate this process's QueueStateCache).
    await module_pg_pool.execute(
        f'UPDATE "{schema}".queues SET paused_at = clock_timestamp() WHERE name = $1',  # noqa: S608  # Why: schema is the fixture-derived test identifier; name is $-bound.
        queue,
    )

    # Without advancing TTL, paused_queues must see the authoritative DB state.
    assert await backend.paused_queues([queue]) == {queue}, (
        "PostgresBackend.paused_queues returned a stale QueueStateCache view "
        "after an out-of-band SQL pause instead of reading the queues table authoritatively"
    )


async def test_warm_all_paused_round_skips_pool_checkout_and_sql(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """Once ``QueueStateCache`` is warm and every polled queue is paused,
    ``_dispatch_batch`` must short-circuit before checking out a pool
    connection or issuing any SQL, while an unpaused control round still
    acquires and dispatches."""
    schema = module_pg_schema.schema_name
    paused_q = f"qm_all_paused_{new_base62()}".lower()
    running_q = f"qm_all_running_{new_base62()}".lower()
    await module_pg_pool.execute(
        f'INSERT INTO "{schema}".queues (name, paused_at) '  # noqa: S608  # Why: schema is the fixture-derived test identifier; names are $-bound.
        "VALUES ($1, clock_timestamp()), ($2, NULL) "
        "ON CONFLICT (name) DO UPDATE SET paused_at = EXCLUDED.paused_at",
        paused_q,
        running_q,
    )
    clock = _fake_clock()
    pool = _RecordingDispatchPool(module_pg_pool)
    cache = QueueStateCache(clock=clock.monotonic)

    # Cold round acquires once to resolve, then short-circuits with zero claim SQL.
    await _dispatch(pool, cache, queues=[paused_q], schema=schema)
    assert pool.acquire_calls == 1
    assert pool.resolve_fetches == 1
    assert pool.dispatch_fetches == 0

    # Steady-state warm all-paused rounds must not even check out a connection.
    with structlog.testing.capture_logs() as logs:
        for _ in range(3):
            await _dispatch(pool, cache, queues=[paused_q], schema=schema)

    assert [entry["event"] for entry in logs].count("dispatch-skipped-all-paused") == 3, (
        "a skipped all-paused round must stay observable on the debug line: an "
        "idle paused worker and an idle running one are otherwise identical in the logs"
    )
    assert all(entry["queues"] == [paused_q] for entry in logs if "queues" in entry)
    assert pool.acquire_calls == 1, (
        f"expected 0 additional pool checkouts on 3 warm all-paused rounds "
        f"(total acquire_calls=1), got {pool.acquire_calls}"
    )
    assert pool.resolve_fetches == 1
    assert pool.dispatch_fetches == 0

    # Control: an unpaused queue still checks out a connection and dispatches.
    await _dispatch(pool, cache, queues=[running_q], schema=schema)
    assert pool.acquire_calls == 2
    assert pool.dispatch_fetches == 1
