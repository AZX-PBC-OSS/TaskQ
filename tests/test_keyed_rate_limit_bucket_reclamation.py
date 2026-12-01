"""Unit pins for keyed rate-limit bucket-row reclamation.

The PG tier of this contract is
``tests/test_rt_keyed_bucket_reclamation.py``: an evicted keyed rate
limit's published ``rate_limit_buckets`` row must be reclaimed by the
pending-reclaim drain. This file pins the same contract one level down,
against the module's real schema instead of a container per test - the
registry bookkeeping that records an evicted bucket for reclamation, the
drain statement it issues, and the bounds that keep that statement
constant-size against any evicted-key backlog.

What each observable pins:

- **The drain statement** - one batched ``DELETE`` against
  ``"{schema}".rate_limit_buckets`` whose predicate is
  ``bucket_name = any($1)`` over the drain's bounded name slice: the
  same statement shape the reservation twin
  (``_RECLAIM_SLICE_DELETE_SQL_TEMPLATE`` in ``ratelimit/reservation.py``)
  uses for ``reservation_slots``, minus the lease guard - a bucket row
  has no holder, so there is no survivor probe to run and every sliced
  name leaves the pending set in one pass. Rows can still survive the
  statement, on three proofs: the consumed-quota veto, the ownership
  re-check and the freshness re-check (see the next two bullets).
- **Ownership and freshness** - a pending name records who published the
  row, not who owns it now. Two independent things can make the name
  stale, and the DELETE re-checks both on the row itself: the ``keyed``
  mark is rewritten to the current owner's on every PG acquire, so a
  static bucket can legally take an evicted keyed ref's concrete name
  over (the registry's collision guard is process-local) - an owned,
  state-carrying row must survive; and the same concrete name is derived
  independently by every worker holding the same keyed ref, so a peer
  worker's re-acquisition after the eviction leaves a live, MARKED,
  state-carrying row that only a freshness proof can spare. The drain
  therefore carries the evicted bucket's last PG row stamp (the server's
  ``last_used_at`` as the bucket's own write returned it) and deletes a
  state-carrying row only while the row's stamp has not moved since,
  while an untouched empty publish (which carries no state at all) is
  still reclaimed promptly.
- **The gate** - ``has_pending_reservation_reclaims`` is the sweep
  loop's drain gate, so it must cover rate-limit pendings too: a
  pending rate-limit row with no pending reservation must still run the
  drain, or the reclamation never happens in production.
- **Live buckets** - a name that re-registered since eviction is
  dropped from the pending set without a statement (a re-activated key
  owns its row again), and a bucket materialized with no PG pool
  published no row, so its eviction records nothing and the drain
  acquires no connection at all.
- **The bound** - one drain call deletes at most ``batch_names``
  buckets' rows per schema, the front of the insertion-ordered pending
  set, so one tick's write set is constant-size against any backlog.
- **The cap** - eviction refuses to record past
  ``max_pending_reclaims``; the overflow entries stay registered and
  re-scanned on the next sweep (fail-closed, the reservation twin's
  veto).
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import Any, NamedTuple

import asyncpg
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.ratelimit.refs import KeyedRateLimitRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _TenantPayload(BaseModel):
    tenant_id: str


def _settings(pg_dsn: str, schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": pg_dsn,
            "TASKQ_SCHEMA_NAME": schema,
        },
        validate=False,
    )


def _ref(base_name: str) -> KeyedRateLimitRef:
    return KeyedRateLimitRef.typed(
        _TenantPayload,
        base_name=base_name,
        key_fn=lambda p: p.tenant_id,
        capacity=5,
        refill_per_second=0.5,
        backend="memory",
    )


class _RecordedStatement(NamedTuple):
    sql: str
    args: tuple[object, ...]


class _RecordingPool:
    """Recording proxy over the module's real pool - COUNT, DON'T ANSWER
    (the house pattern of
    tests/test_cancel_where_bounded.py::_StatementRecordingPool).

    It records every statement the publish and the drain issue, then lets
    the real statement run untouched: the ``DELETE ... RETURNING
    bucket_name`` rowcount the drain reports is the database's own answer
    over real published rows, not an echo of the input."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[_RecordedStatement] = []

    @asynccontextmanager
    async def acquire(
        self,
        **kwargs: object,
    ) -> AsyncGenerator[Any, None]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[call-overload]  # Why: the real pool's acquire timeout kwarg passes through untouched.
            outer = self

            class _Recorder:
                def __init__(self, inner: Any) -> None:
                    self._inner = inner

                async def execute(self, sql: str, *args: object) -> str:
                    outer.statements.append(_RecordedStatement(sql, args))
                    return await self._inner.execute(sql, *args)

                async def fetch(self, sql: str, *args: object) -> list[object]:
                    outer.statements.append(_RecordedStatement(sql, args))
                    return await self._inner.fetch(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._inner, name)

            yield _Recorder(conn)


class _AcquireRaisingPool:
    """A pool whose ``acquire`` raises - proves a drain touches no connection."""

    def acquire(self, *, timeout: float | None = None) -> Any:
        raise asyncpg.PostgresConnectionError("no drain should reach the pool")


class _DedicatedConnectionPool:
    """Run one acquire on a connection whose outer transaction the test owns."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any, None]:
        yield self._conn


async def _materialize(
    reg: RateLimitRegistry,
    ref: KeyedRateLimitRef,
    pool: _RecordingPool | None,
    *,
    tenant_id: str,
    pg_dsn: str,
    schema: str,
) -> str:
    """Register a keyed bucket and publish its row without acquiring."""
    return await reg._resolve_rate_limit_name(  # pyright: ignore[reportPrivateUsage]  # Why: materializing a keyed bucket without acquiring, matching test_keyed_reservation_drain_rotation.py's pattern.
        ref,
        _TenantPayload(tenant_id=tenant_id),
        settings=_settings(pg_dsn, schema),
        pg_pool=pool,  # type: ignore[arg-type]  # Why: the recording proxy over the real pool; only acquire()/execute() are reached.
    )


def _seed_idle(reg: RateLimitRegistry, *buckets: str) -> None:
    """Stamp every bucket's tracking entry far past the idle threshold."""
    for bucket in buckets:
        reg._keyed_rate_limit_last_used[bucket] = monotonic() - 7200.0  # pyright: ignore[reportPrivateUsage]  # Why: seeding entries idle for eviction, matching test_keyed_reservation_drain_rotation.py's pattern.


def _rate_limit_delete_statements(pool: _RecordingPool) -> list[_RecordedStatement]:
    return [
        s for s in pool.statements if "DELETE" in s.sql.upper() and "rate_limit_buckets" in s.sql
    ]


async def test_evicted_published_keyed_rate_limit_bucket_row_is_drained(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Evicting an idle keyed rate limit must feed the pending-reclaim
    drain a ``rate_limit_buckets`` DELETE for its published row - the
    unit tier of the PG pin in test_rt_keyed_bucket_reclamation.py. The
    publish and the DELETE run against real rows on the module's pool."""
    schema = module_pg_schema.schema_name
    reg = RateLimitRegistry()
    pool = _RecordingPool(module_pg_pool)
    settings = _settings(module_pg_schema.pg_dsn, schema)

    acquired = await reg.acquire_for_actor(
        rate_limits=[_ref("krl-reclaim")],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_TenantPayload(tenant_id="acme"),
        pg_pool=pool,  # type: ignore[arg-type]  # Why: the recording proxy satisfies the publish path's acquire()/execute() surface.
        clock=FakeClock(_START),
        settings=settings,
    )
    assert len(acquired) == 1
    bucket = "krl-reclaim:acme"
    assert any(f'INSERT INTO "{schema}".rate_limit_buckets' in s.sql for s in pool.statements), (
        "fixture broken: the keyed bucket's publish did not land"
    )

    evicted = reg.evict_idle_keyed_rate_limits(idle_for=timedelta(0))
    assert evicted == 1, "fixture broken: the idle keyed bucket was not evicted"
    assert reg.has_pending_reservation_reclaims, (
        "an evicted keyed rate limit's published row must reach the pending-reclaim "
        "set - and has_pending_reservation_reclaims is the sweep loop's drain gate, "
        "so a pending rate-limit row that does not trip it is never drained in "
        "production"
    )

    deleted = await reg.drain_pending_reservation_reclaims(pool)  # type: ignore[arg-type]  # Why: the recording proxy; the DELETE's RETURNING is the database's own.

    assert deleted == 1, "the drain must report the reclaimed bucket row"
    deletes = _rate_limit_delete_statements(pool)
    assert len(deletes) == 1, "the drain must issue exactly one bucket-row DELETE"
    assert f'FROM "{schema}".rate_limit_buckets' in deletes[0].sql, (
        "the drain must delete the bucket row from the schema the publish wrote it to"
    )
    assert "bucket_name = ANY($1)" in deletes[0].sql, (
        "the drain's DELETE must scope by the bounded name slice (ANY($1)), "
        "the same statement shape as the reservation twin - an unscoped DELETE "
        "is the backlog-sized write the bounded-write guard exists for"
    )
    assert deletes[0].args[0] == [bucket], "the DELETE's slice must name the evicted bucket"
    assert deletes[0].args[1] is None, (
        "a bucket that never wrote its row carries no freshness evidence (the "
        "memory backend never touches PG), so the cutoff must be passed as NULL: "
        "NULL satisfies no comparison, which is what keeps the state-carrying arm "
        "from deleting a row nothing vouches for"
    )
    assert not reg.has_pending_reservation_reclaims, "the drained bucket must leave the pending set"


async def test_drain_preserves_row_after_static_owner_retires_keyed_mark(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A static acquire can retire a colliding keyed row's mark before the
    old owner's drain runs; the pending delete must re-check that ownership."""
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema.pg_dsn, schema)
    reg = RateLimitRegistry()
    ref = KeyedRateLimitRef.typed(
        _TenantPayload,
        base_name="krl-static-owner",
        key_fn=lambda p: p.tenant_id,
        capacity=5,
        refill_per_second=0.5,
        backend="postgres",
    )
    acquired = await reg.acquire_for_actor(
        rate_limits=[ref],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_TenantPayload(tenant_id="acme"),
        pg_pool=module_pg_pool,
        settings=settings,
    )
    assert len(acquired) == 1
    bucket = "krl-static-owner:acme"
    assert reg.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 1

    static = TokenBucket(
        name=bucket,
        capacity=5,
        refill_per_second=0.5,
        backend="postgres",
        keyed=False,
    )
    decision = await static.acquire(1.0, pg_pool=module_pg_pool, settings=settings)
    assert decision.allowed
    before = await module_pg_pool.fetchrow(
        f"SELECT state->>'tokens' AS tokens FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
        "WHERE bucket_name = $1",
        bucket,
    )
    assert before is not None and before["tokens"] is not None

    deleted = await reg.drain_pending_reservation_reclaims(module_pg_pool)

    row = await module_pg_pool.fetchrow(
        f"SELECT keyed, state->>'tokens' AS tokens FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
        "WHERE bucket_name = $1",
        bucket,
    )
    assert row is not None, (
        "the old keyed owner's pending drain deleted the row after a static "
        "acquire retired its keyed mark, losing the static limiter's state"
    )
    assert row["keyed"] is False
    assert row["tokens"] == before["tokens"], (
        "the static row survived but its token state was reset by reclamation"
    )
    assert deleted == 0
    assert not reg.has_pending_reservation_reclaims


async def test_materialize_only_drain_preserves_static_gcra_state(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A keyed publish conflicts doing nothing, so materialize-only eviction
    must not delete a static GCRA row whose state has no token-bucket keys."""
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema.pg_dsn, schema)
    bucket = "krl-materialized-gcra:acme"
    static = SlidingWindow(
        name=bucket,
        limit=5,
        window=timedelta(seconds=10),
        backend="postgres",
        style="gcra",
    )
    decision = await static.acquire(pg_pool=module_pg_pool, settings=settings)
    assert decision.allowed
    before = await module_pg_pool.fetchrow(
        f"SELECT kind, keyed, state->>'tat' AS tat FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
        "WHERE bucket_name = $1",
        bucket,
    )
    assert before is not None and before["kind"] == "gcra"
    assert before["keyed"] is False and before["tat"] is not None

    reg = RateLimitRegistry()
    reg.register_keyed_rate_limit_ref(
        KeyedRateLimitRef.typed(
            _TenantPayload,
            base_name="krl-materialized-gcra",
            key_fn=lambda p: p.tenant_id,
            capacity=5,
            refill_per_second=0.5,
            backend="postgres",
        )
    )
    assert (
        await reg.materialize_keyed_rate_limits([bucket], settings=settings, pg_pool=module_pg_pool)
        == []
    )
    assert reg.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 1

    deleted = await reg.drain_pending_reservation_reclaims(module_pg_pool)

    row = await module_pg_pool.fetchrow(
        f"SELECT kind, keyed, state->>'tat' AS tat FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
        "WHERE bucket_name = $1",
        bucket,
    )
    assert row is not None, "the materialize-only keyed drain deleted the static GCRA row"
    assert row["kind"] == before["kind"]
    assert row["keyed"] is False
    assert row["tat"] == before["tat"]
    assert deleted == 0
    assert not reg.has_pending_reservation_reclaims


async def test_drain_preserves_row_reactivated_by_another_worker(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A pending name in worker A must not delete worker B's fresh keyed state.

    A's local re-registration check cannot see B's registry, while both workers
    derive the same concrete name from the same keyed ref and payload key.
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema.pg_dsn, schema)
    worker_a = RateLimitRegistry()
    worker_b = RateLimitRegistry()
    ref = KeyedRateLimitRef.typed(
        _TenantPayload,
        base_name="krl-cross-worker-owner",
        key_fn=lambda p: p.tenant_id,
        capacity=5,
        refill_per_second=0.5,
        backend="postgres",
    )

    acquired_a = await worker_a.acquire_for_actor(
        rate_limits=[ref],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_TenantPayload(tenant_id="acme"),
        pg_pool=module_pg_pool,
        settings=settings,
    )
    assert len(acquired_a) == 1
    bucket = "krl-cross-worker-owner:acme"
    assert worker_a.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 1

    acquired_b = await worker_b.acquire_for_actor(
        rate_limits=[ref],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_TenantPayload(tenant_id="acme"),
        pg_pool=module_pg_pool,
        settings=settings,
    )
    assert len(acquired_b) == 1
    before = await module_pg_pool.fetchrow(
        f"SELECT keyed, state->>'tokens' AS tokens FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
        "WHERE bucket_name = $1",
        bucket,
    )
    assert before is not None and before["keyed"] is True
    assert before["tokens"] is not None

    deleted = await worker_a.drain_pending_reservation_reclaims(module_pg_pool)

    row = await module_pg_pool.fetchrow(
        f"SELECT keyed, state->>'tokens' AS tokens FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
        "WHERE bucket_name = $1",
        bucket,
    )
    assert row is not None, (
        "worker A's stale pending drain deleted the row after worker B "
        "reactivated the same keyed name, losing B's current token state"
    )
    assert row["keyed"] is True
    assert row["tokens"] == before["tokens"]
    assert deleted == 0
    assert not worker_a.has_pending_reservation_reclaims

    # Fail-closed freshness must not disable ordinary PG reclamation: the
    # latest owner's unchanged row still matches the stamp its acquire wrote.
    assert worker_b.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 1
    assert await worker_b.drain_pending_reservation_reclaims(module_pg_pool) == 1
    assert (
        await module_pg_pool.fetchval(
            f'SELECT count(*) FROM "{schema}".rate_limit_buckets WHERE bucket_name = $1',  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
            bucket,
        )
        == 0
    )


async def test_drain_rechecks_freshness_after_waiting_for_peer_commit(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A DELETE that waits behind a peer's uncommitted acquire must re-check
    ``last_used_at`` on the committed row instead of deleting its old snapshot."""
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema.pg_dsn, schema)
    worker_a = RateLimitRegistry()
    worker_b = RateLimitRegistry()
    ref = KeyedRateLimitRef.typed(
        _TenantPayload,
        base_name="krl-cross-worker-commit",
        key_fn=lambda p: p.tenant_id,
        capacity=5,
        refill_per_second=0.5,
        backend="postgres",
    )
    acquired_a = await worker_a.acquire_for_actor(
        rate_limits=[ref],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_TenantPayload(tenant_id="acme"),
        pg_pool=module_pg_pool,
        settings=settings,
    )
    assert len(acquired_a) == 1
    bucket = "krl-cross-worker-commit:acme"
    assert worker_a.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 1

    conn_b = await asyncpg.connect(module_pg_schema.pg_dsn)
    conn_probe = await asyncpg.connect(module_pg_schema.pg_dsn)
    drain_task: asyncio.Task[int] | None = None
    try:
        # The dedicated connection has only this one unit of work. Its outer
        # transaction keeps B's real fused acquire uncommitted while A drains
        # on an independent pool connection; the inner transaction is merely
        # the acquire's own savepoint and cannot commit B's row prematurely.
        async with conn_b.transaction():
            acquired_b = await worker_b.acquire_for_actor(
                rate_limits=[ref],
                reservations=[],
                job_id=new_uuid(),
                worker_id=new_uuid(),
                payload=_TenantPayload(tenant_id="acme"),
                pg_pool=_DedicatedConnectionPool(conn_b),  # type: ignore[arg-type]  # Why: the dedicated-connection adapter supplies the pool.acquire surface used by the real acquire.
                settings=settings,
            )
            assert len(acquired_b) == 1
            before = await conn_b.fetchrow(
                f"SELECT state->>'tokens' AS tokens FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
                "WHERE bucket_name = $1",
                bucket,
            )
            assert before is not None and before["tokens"] is not None

            drain_task = asyncio.create_task(
                worker_a.drain_pending_reservation_reclaims(module_pg_pool)
            )
            for _ in range(250):
                if drain_task.done():
                    raise AssertionError("the drain did not wait for B's uncommitted row write")
                waiting = await conn_probe.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "  AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' "
                    "  AND query LIKE ('%DELETE FROM \"' || $1 || '\".rate_limit_buckets%')",
                    schema,
                )
                if waiting:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("the drain never blocked behind B's row write")

        # B's commit wakes A. PostgreSQL's re-evaluation must observe B's newer
        # stamp and veto the delete, not act on A's pre-wait snapshot.
        deleted = await asyncio.wait_for(drain_task, timeout=10)
        drain_task = None
        row = await module_pg_pool.fetchrow(
            f"SELECT keyed, state->>'tokens' AS tokens FROM \"{schema}\".rate_limit_buckets "  # noqa: S608  # Why: schema is the fixture-owned identifier; the bucket name is $1-bound.
            "WHERE bucket_name = $1",
            bucket,
        )
        assert row is not None, "A deleted B's row after waiting for B's commit"
        assert row["keyed"] is True
        assert row["tokens"] == before["tokens"]
        assert deleted == 0
        assert not worker_a.has_pending_reservation_reclaims
    finally:
        if drain_task is not None:
            drain_task.cancel()
            await asyncio.gather(drain_task, return_exceptions=True)
        await conn_probe.close()
        await conn_b.close()


async def test_re_registered_keyed_bucket_is_dropped_without_a_statement(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A key that re-activates after eviction owns its row again: the
    drain drops the pending name without touching PG, and nothing
    pending means the next drain acquires no connection at all."""
    schema = module_pg_schema.schema_name
    reg = RateLimitRegistry()
    pool = _RecordingPool(module_pg_pool)
    ref = _ref("krl-reregistered")

    bucket = await _materialize(
        reg, ref, pool, tenant_id="k1", pg_dsn=module_pg_schema.pg_dsn, schema=schema
    )
    _seed_idle(reg, bucket)
    assert reg.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 1
    assert reg.has_pending_reservation_reclaims

    # The key re-activates before any drain ran.
    await _materialize(
        reg, ref, pool, tenant_id="k1", pg_dsn=module_pg_schema.pg_dsn, schema=schema
    )
    pool.statements.clear()

    assert await reg.drain_pending_reservation_reclaims(pool) == 0  # type: ignore[arg-type]  # Why: the recording proxy.
    assert not _rate_limit_delete_statements(pool), (
        "a re-registered bucket's row must not be deleted - the drain drops "
        "the pending name without a statement"
    )
    assert not reg.has_pending_reservation_reclaims

    # Nothing pending on either side: the next drain must return before
    # acquiring a connection.
    assert await reg.drain_pending_reservation_reclaims(_AcquireRaisingPool()) == 0  # type: ignore[arg-type]  # Why: a minimal stand-in for asyncpg.Pool; only acquire() is reached, and only if the bug is present.


async def test_unpublished_keyed_rate_limit_records_no_pending_reclaim(
    module_pg_schema: ModulePgSchema,
) -> None:
    """A bucket materialized with no PG pool published no row, so its
    eviction records nothing and the drain never reaches a connection."""
    reg = RateLimitRegistry()
    ref = _ref("krl-nopublish")

    await _materialize(
        reg,
        ref,
        None,
        tenant_id="k1",
        pg_dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
    )
    assert reg.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 1
    assert not reg.has_pending_reservation_reclaims, (
        "evicting a bucket that never published a row must not record a "
        "pending reclaim - there is nothing to delete, and a phantom pending "
        "entry would burn drain ticks and pending-cap budget forever"
    )
    assert await reg.drain_pending_reservation_reclaims(_AcquireRaisingPool()) == 0  # type: ignore[arg-type]  # Why: a minimal stand-in for asyncpg.Pool; only acquire() is reached, and only if the bug is present.


async def test_rate_limit_pending_cap_vetoes_eviction(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Eviction refuses to record past max_pending_reclaims: the set never
    exceeds the cap, and the overflow entries stay registered (re-scanned
    next sweep) - the fail-closed bound, the reservation twin's veto."""
    schema = module_pg_schema.schema_name
    reg = RateLimitRegistry()
    pool = _RecordingPool(module_pg_pool)
    ref = _ref("krl-cap")

    for i in range(7):
        await _materialize(
            reg, ref, pool, tenant_id=f"k{i}", pg_dsn=module_pg_schema.pg_dsn, schema=schema
        )

    evicted = reg.evict_idle_keyed_rate_limits(idle_for=timedelta(0), max_pending_reclaims=5)

    assert evicted == 5, "the pending cap must veto the excess evictions"
    assert reg.has_pending_reservation_reclaims
    assert len(reg.rate_limits) == 2, "vetoed entries must stay registered for the next sweep"
    assert len(reg._keyed_rate_limit_last_used) == 2  # pyright: ignore[reportPrivateUsage]  # Why: the veto is observable as tracked entries the eviction left behind.


async def test_drain_delete_slice_is_bounded_by_batch_names(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """One drain call's bucket-row DELETE carries at most ``batch_names``
    names - the front of the insertion-ordered pending set - so one tick's
    write set is constant-size against any evicted-key backlog, and the
    next drain continues where the slice bound stopped the last. The
    deleted rows are real published rows."""
    schema = module_pg_schema.schema_name
    reg = RateLimitRegistry()
    pool = _RecordingPool(module_pg_pool)
    ref = _ref("krl-slice")

    buckets = [
        await _materialize(
            reg, ref, pool, tenant_id=f"k{i}", pg_dsn=module_pg_schema.pg_dsn, schema=schema
        )
        for i in range(1, 4)
    ]
    _seed_idle(reg, *buckets)
    assert reg.evict_idle_keyed_rate_limits(idle_for=timedelta(0)) == 3

    await reg.drain_pending_reservation_reclaims(pool, batch_names=2)  # type: ignore[arg-type]  # Why: the recording proxy.
    deletes = _rate_limit_delete_statements(pool)
    assert len(deletes) == 1
    assert deletes[0].args[0] == buckets[:2], (
        "one drain must delete only the front slice of pending buckets, not "
        "the whole backlog - an unbounded DELETE is the backlog-ricochet "
        "defect the bounded-write guard exists for"
    )
    assert deletes[0].args[1] is None, (
        "memory-backend buckets never wrote their rows, so the slice carries no "
        "freshness evidence and the cutoff must be NULL"
    )
    assert reg.has_pending_reservation_reclaims, "the unsliced tail must stay pending"

    pool.statements.clear()
    await reg.drain_pending_reservation_reclaims(pool, batch_names=2)  # type: ignore[arg-type]  # Why: the recording proxy.
    deletes = _rate_limit_delete_statements(pool)
    assert deletes[0].args[0] == [buckets[2]], "the next drain must continue at the tail"
    assert deletes[0].args[1] is None, (
        "the tail's cutoff is the same NULL as the front slice's: these buckets "
        "never wrote their rows"
    )
    assert not reg.has_pending_reservation_reclaims


async def test_sweep_loop_drains_pending_rate_limit_reclaims(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The per-worker sweep tick - the production driver - must evict an
    idle keyed rate limit, record its published row as pending, and drain
    it through the dispatcher pool on the same tick (the wiring twin of
    test_leader_sweep_reclaim_drain_wiring.py's reservation pin)."""
    from taskq.worker._leader_shared import SweepContext
    from taskq.worker.deps import WorkerDeps

    class _SimpleBackend:
        """Backend whose reclaim/deadline sweeps return 0 and lacks PG-only sweeps."""

        async def reclaim_expired_locks(self, now: datetime, cg: timedelta, ug: timedelta) -> int:
            return 0

        async def deadline_sweep(self, now: datetime) -> int:
            return 0

    schema = module_pg_schema.schema_name
    reg = RateLimitRegistry()
    pool = _RecordingPool(module_pg_pool)
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": module_pg_schema.pg_dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_SWEEP_INTERVAL": "0.05",
        },
        validate=False,
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]  # Why: the recording proxy over the real pool.
        heartbeat_pool=module_pg_pool,  # type: ignore[arg-type]  # Why: the heartbeat/worker pools are never read by this loop; the real pool satisfies the surface.
        worker_pool=module_pg_pool,  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )
    ctx = SweepContext(
        deps=deps,
        backend=_SimpleBackend(),  # type: ignore[arg-type]  # Why: test double for the Backend protocol
        clock=FakeClock(_START),
        worker_id=new_uuid(),
        rate_limit_registry=reg,
    )

    bucket = await _materialize(
        reg, _ref("krl-wiring"), pool, tenant_id="k1", pg_dsn=module_pg_schema.pg_dsn, schema=schema
    )
    _seed_idle(reg, bucket)

    import taskq.worker._leader_sweeps as sweeps_mod
    from tests._loop_control import managed_loop

    async with managed_loop(lambda shutdown: sweeps_mod._sweep_loop(ctx, shutdown)):
        for _ in range(200):
            if _rate_limit_delete_statements(pool):
                break
            await asyncio.sleep(0.01)

    deletes = _rate_limit_delete_statements(pool)
    assert deletes, (
        "the sweep tick must drain an evicted keyed rate limit's published row "
        "through the dispatcher pool - the gate it consults "
        "(has_pending_reservation_reclaims) has to see rate-limit pendings"
    )
    assert deletes[0].args[0] == [bucket]
    assert deletes[0].args[1] is None, (
        "the wiring path must pass the freshness cutoff through: a bucket that "
        "never wrote its row has none, and NULL authorises no state-carrying "
        "delete"
    )
    assert not reg.has_pending_reservation_reclaims
