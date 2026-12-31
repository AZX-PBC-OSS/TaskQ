# ruff: noqa: S608  # Why: schema is fixture-derived (module_pg_schema / new_base62), not user input; every value is $n-bound.

"""Real-PostgreSQL integration and PG <-> InMemoryBackend parity tests for
single-checkout budgeted dispatch, create-only queue-cap seeding, and boot
capacity diagnostics."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq import migrate as migrate_mod
from taskq._close import close_pool_bounded
from taskq._ids import new_base62, new_job_id, new_uuid
from taskq.actor import ActorRef, actor
from taskq.actor_config import ActorConfig
from taskq.actor_config_ops import list_actor_configs, move_actor_queue
from taskq.backend._dispatch import _dispatch_budgeted
from taskq.backend._protocol import EnqueueArgs
from taskq.backend._sql_templates import render
from taskq.exceptions import BudgetedDispatchError
from taskq.obs import set_otel_enabled
from taskq.queue_capacity import (
    BudgetedDispatchState,
    QueueCapacityBudgets,
    QueueCapacityPolicy,
)
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema, _open_pg_backend
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.otel import counter_data_points, histogram_points, setup_meter
from taskq.testing.pg import _create_worker as create_worker
from taskq.worker.queue_ops import (
    get_queue,
    list_queues,
    set_queue_max_concurrent,
    set_queue_mode,
)
from taskq.worker.run import _emit_resolved_capacity_startup_lines
from taskq.worker.startup import sync_actor_config

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=60)
_PAST = datetime(2025, 1, 1, tzinfo=UTC)


class _EmptyPayload(BaseModel):
    pass


class _CountingPool:
    """Thin proxy around a real asyncpg.Pool counting acquire() checkouts."""

    def __init__(self, real_pool: asyncpg.Pool) -> None:
        self._real = real_pool
        self.acquire_calls = 0

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.acquire_calls += 1
        return self._real.acquire(timeout=timeout)

    async def release(
        self,
        conn: Any,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.release signature in test proxy.
    ) -> None:
        await self._real.release(conn, timeout=timeout)


async def _fresh_schema(pg_conn: asyncpg.Connection) -> str:
    schema = f"tbd_{new_base62()}".lower()
    await migrate_mod.apply_pending(pg_conn, schema=schema)
    return schema


async def _count_slots(conn: asyncpg.Connection, schema: str, queue: str) -> int:
    bucket = queue_concurrency_reservation_name(queue)
    val = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".reservation_slots '
        "WHERE bucket_name = $1 AND NOT draining",
        bucket,
    )
    return int(val or 0)


# ── Single checkout and zero checkout on paused/empty ─────────────────────


@pytest.mark.asyncio
async def test_single_pool_checkout_per_round_and_zero_checkout_when_all_paused(
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    stack, deps, backend = await _open_pg_backend(module_pg_schema.pg_dsn, schema)
    try:
        pool = deps.dispatcher_pool
        worker_id = new_uuid()
        async with pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            await sync_actor_config(
                conn,
                [
                    ActorConfig(actor="a1", max_concurrent=None, queue="q1"),
                    ActorConfig(actor="a2", max_concurrent=None, queue="q2"),
                    ActorConfig(actor="a3", max_concurrent=None, queue="q3"),
                ],
                schema=schema,
            )

        # q1 has 1 job (short in Pass 1), q2 has 0 jobs, q3 has 10 jobs (absorbs Pass 2).
        await backend.enqueue(make_enqueue_args(actor="a1", queue="q1", scheduled_at=_PAST))
        for i in range(10):
            await backend.enqueue(
                make_enqueue_args(actor="a3", queue="q3", payload={"i": i}, scheduled_at=_PAST)
            )

        policy = QueueCapacityPolicy.from_values(
            queues=["q1", "q2", "q3"],
            max_concurrency=6,
            reserved={"q1": 2},
            weights={"q1": 1, "q2": 1, "q3": 1},
        )
        assert policy is not None
        state = BudgetedDispatchState()
        budgets = QueueCapacityBudgets.from_occupancy(policy, {})

        counting_pool = _CountingPool(pool)
        deps.dispatcher_pool = counting_pool  # type: ignore[assignment]
        try:
            claimed = await backend.dispatch_budgeted(
                worker_id,
                capacity=6,
                budgets=budgets,
                state=state,
                candidate_queues=None,
                lock_lease=_LEASE,
            )
            # Exactly ONE checkout for resolve + Pass 1 + Pass 2.
            assert counting_pool.acquire_calls == 1
            # q1 got 1 (1 idle reserved slot NOT borrowed!), q3 got all 4 elastic slots.
            assert sum(1 for r in claimed if r.queue == "q1") == 1
            assert sum(1 for r in claimed if r.queue == "q3") == 4
            assert len(claimed) == 5

            # Pause all queues, warm the cache once, then assert ZERO checkouts on subsequent rounds.
            for q in ("q1", "q2", "q3"):
                await backend.set_queue_paused(q, True)
            await backend.dispatch_budgeted(
                worker_id,
                capacity=6,
                budgets=budgets,
                state=state,
                candidate_queues=None,
                lock_lease=_LEASE,
            )
            before_warm_paused = counting_pool.acquire_calls
            res = await backend.dispatch_budgeted(
                worker_id,
                capacity=6,
                budgets=budgets,
                state=state,
                candidate_queues=None,
                lock_lease=_LEASE,
            )
            assert res == []
            assert counting_pool.acquire_calls == before_warm_paused, (
                "warm all-paused round must perform ZERO pool checkouts"
            )

            # Also zero checkouts when budgets allow 0 slots (full occupancy).
            full_budgets = QueueCapacityBudgets.from_occupancy(policy, {"q1": 2, "q3": 4})
            res_full = await backend.dispatch_budgeted(
                worker_id,
                capacity=0,
                budgets=full_budgets,
                state=state,
                candidate_queues=None,
                lock_lease=_LEASE,
            )
            assert res_full == []
            assert counting_pool.acquire_calls == before_warm_paused
        finally:
            deps.dispatcher_pool = pool
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_partial_claim_preservation_and_failure_metrics_on_real_pg(
    pg_dsn: str,
    pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When queue B fails after queue A already committed autocommit claims on
    the single checkout, _dispatch_budgeted raises BudgetedDispatchError
    carrying queue A's committed rows and records duration + failure stage."""
    schema = await _fresh_schema(pg_conn)
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    assert pool is not None
    try:
        worker_id = new_uuid()
        async with pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            await sync_actor_config(
                conn,
                [
                    ActorConfig(actor="act_a", max_concurrent=None, queue="qa"),
                    ActorConfig(actor="act_b", max_concurrent=None, queue="qb"),
                ],
                schema=schema,
            )
            job_a = new_job_id()
            job_b = new_job_id()
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '
                "(id, actor, queue, payload, status, priority, scheduled_at, max_attempts, retry_kind) "
                "VALUES ($1, 'act_a', 'qa', '{}'::jsonb, 'pending', 0, $3, 3, 'transient'), "
                "       ($2, 'act_b', 'qb', '{}'::jsonb, 'pending', 0, $3, 3, 'transient')",
                job_a,
                job_b,
                _PAST,
            )

        policy = QueueCapacityPolicy.from_values(
            queues=["qa", "qb"],
            max_concurrency=4,
            reserved={"qa": 1},
            weights={"qa": 1, "qb": 1},
        )
        assert policy is not None
        budgets = QueueCapacityBudgets.from_occupancy(policy, {})
        state = BudgetedDispatchState()
        templates = render(schema)

        # Proxy connection that executes qa's real SQL commit and injects an error on qb.
        class _FailOnSecondClaimConn:
            def __init__(self, real_conn: asyncpg.Connection) -> None:
                self._real = real_conn
                self._claim_calls = 0

            async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
                if "UPDATE" in query and "RETURNING" in query:
                    self._claim_calls += 1
                    if self._claim_calls == 2:
                        raise asyncpg.exceptions.QueryCanceledError("injected fault on qb")
                return await self._real.fetch(query, *args, **kwargs)

            def __getattr__(self, name: str) -> Any:
                return getattr(self._real, name)

        class _SingleFaultPool:
            def __init__(self, real_pool: asyncpg.Pool) -> None:
                self._real = real_pool
                self._wrapped: dict[int, Any] = {}

            async def acquire(
                self,
                *,
                timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature in test proxy.
            ) -> Any:
                real_conn = await self._real.acquire(timeout=timeout)
                proxy = _FailOnSecondClaimConn(real_conn)
                self._wrapped[id(proxy)] = real_conn
                return proxy

            async def release(
                self,
                conn: Any,
                *,
                timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.release signature in test proxy.
            ) -> None:
                real_conn = self._wrapped.pop(id(conn), conn)
                await self._real.release(real_conn, timeout=timeout)

        set_otel_enabled(True)
        reader = setup_meter(monkeypatch)

        with pytest.raises(BudgetedDispatchError) as exc_info:
            await _dispatch_budgeted(
                _SingleFaultPool(pool),  # type: ignore[arg-type]
                templates,
                2,
                5.0,
                schema,
                worker_id,
                capacity=4,
                budgets=budgets,
                state=state,
                candidate_queues=None,
                lock_lease=_LEASE,
            )

        err = exc_info.value
        assert err.failing_queue == "qb"
        assert isinstance(err.cause, asyncpg.exceptions.QueryCanceledError)
        assert [r.id for r in err.claimed_rows] == [job_a]

        # Confirm qa's row truly committed in PG independently while qb stayed pending.
        async with pool.acquire() as conn:
            statuses = {
                row["id"]: row["status"]
                for row in await conn.fetch(
                    f'SELECT id, status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
                    [job_a, job_b],
                )
            }
        assert statuses == {job_a: "running", job_b: "pending"}

        # Failure and duration metrics fired on the error path.
        failure_pts = [
            int(p.value)
            for p in counter_data_points(reader, "taskq.dispatch.budgeted_round_failures")
            if dict(p.attributes or {}) == {"stage": "pass1"}
        ]
        assert failure_pts == [1]
        assert (
            sum(p.count for p in histogram_points(reader, "taskq.dispatch.budgeted_round_duration"))
            >= 1
        )
    finally:
        await close_pool_bounded(pool, "test-partial-claim", 5.0)


@pytest.mark.asyncio
async def test_budgeted_dispatch_discovers_assignment_routed_repended_rows(
    pg_dsn: str,
) -> None:
    """With >= 3 claimable queues, budgeted dispatch discovers and claims a
    re-pended row whose historical label is a retired queue but whose actor
    moved to one of this worker's queues."""
    schema = f"tbd_{new_base62()}".lower()
    stack, deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        pool = deps.dispatcher_pool
        worker_id = new_uuid()
        async with pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            await sync_actor_config(
                conn,
                [
                    ActorConfig(actor="moved", max_concurrent=None, queue="retired"),
                    ActorConfig(actor="a2", max_concurrent=None, queue="q2"),
                    ActorConfig(actor="a3", max_concurrent=None, queue="q3"),
                ],
                schema=schema,
            )

        # Enqueue on 'retired', claim once, move actor to 'q1', then retry (assignment_routed=True).
        row = await backend.enqueue(
            make_enqueue_args(actor="moved", queue="retired", scheduled_at=_PAST)
        )
        claimed_initial = await backend.dispatch_batch(worker_id, ["retired"], 1, _LEASE)
        assert [r.id for r in claimed_initial] == [row.id]

        conn = await asyncpg.connect(pg_dsn)
        try:
            await move_actor_queue(conn, "moved", "q1", schema=schema)
        finally:
            if not conn.is_closed():
                await conn.close()

        outcome = await backend.mark_retry_after(
            row.id,
            worker_id,
            timedelta(0),
            attempt=claimed_initial[0].attempt,
            claim_epoch=claimed_initial[0].claim_epoch,
        )
        assert outcome == "scheduled"
        async with pool.acquire() as conn:
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET status = 'pending', scheduled_at = $2 WHERE id = $1",
                row.id,
                _PAST,
            )

        policy = QueueCapacityPolicy.from_values(
            queues=["q1", "q2", "q3"],
            max_concurrency=4,
            reserved={"q1": 1},
            weights={"q1": 1, "q2": 1, "q3": 1},
        )
        assert policy is not None
        claimed = await backend.dispatch_budgeted(
            worker_id,
            capacity=4,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=BudgetedDispatchState(),
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        assert [r.id for r in claimed] == [row.id]
        assert claimed[0].queue == "retired"
        assert claimed[0].claimed_routing_queue == "q1"
    finally:
        await stack.aclose()


# ── Strict multi-worker queues.max_concurrent coexistence ───────────────────


@pytest.mark.asyncio
async def test_budgeted_dispatch_coexists_with_strict_fleet_queue_cap(
    pg_dsn: str,
) -> None:
    """Two workers running budgeted dispatch both respect a strict fleet-wide
    queues.max_concurrent cap via reservation_slots headroom."""
    schema = f"tbd_{new_base62()}".lower()
    stack, deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        pool = deps.dispatcher_pool
        w1, w2 = new_uuid(), new_uuid()
        async with pool.acquire() as conn:
            await create_worker(conn, schema, w1)
            await create_worker(conn, schema, w2)
            await sync_actor_config(
                conn,
                [
                    ActorConfig(actor="cap_act", max_concurrent=None, queue="capped"),
                    ActorConfig(actor="free_act", max_concurrent=None, queue="free"),
                ],
                schema=schema,
            )
            await set_queue_max_concurrent(conn, "capped", 2, schema=schema)

        for i in range(6):
            await backend.enqueue(
                make_enqueue_args(
                    actor="cap_act", queue="capped", payload={"i": i}, scheduled_at=_PAST
                )
            )
            await backend.enqueue(
                make_enqueue_args(
                    actor="free_act", queue="free", payload={"i": i}, scheduled_at=_PAST
                )
            )

        policy = QueueCapacityPolicy.from_values(
            queues=["capped", "free"],
            max_concurrency=6,
            reserved={"capped": 2},
            weights={"capped": 1, "free": 1},
        )
        assert policy is not None

        # Worker 1 claims 2 from capped and acquires the 2 fleet reservation slots.
        w1_rows = await backend.dispatch_budgeted(
            w1,
            capacity=6,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=BudgetedDispatchState(),
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        capped_res = ConcurrencyReservation(
            name=queue_concurrency_reservation_name("capped"),
            slots=2,
            lease=_LEASE,
            schema=schema,
        )
        capped_w1 = [r for r in w1_rows if r.queue == "capped"]
        assert len(capped_w1) >= 2
        for r in capped_w1[:2]:
            await capped_res.acquire(r.id, w1, pool)

        # Now all 2 fleet slots of 'capped' are held -> Worker 2's budgeted dispatch
        # sees 0 headroom on 'capped' and claims 0 from 'capped', while 'free' gets
        # its elastic slots (capped's 2 reserved slots remain non-borrowable!).
        w2_rows = await backend.dispatch_budgeted(
            w2,
            capacity=6,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=BudgetedDispatchState(),
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        assert sum(1 for r in w2_rows if r.queue == "capped") == 0
        assert sum(1 for r in w2_rows if r.queue == "free") == 4
    finally:
        await stack.aclose()


# ── PG <-> InMemoryBackend semantic parity for dispatch_budgeted ──────────


@pytest.mark.asyncio
async def test_dispatch_budgeted_pg_and_in_memory_parity(
    pg_dsn: str,
) -> None:
    """Drive identical jobs, reservations, weights, occupancy, pause state, and
    two-pass shortfall through both PostgresBackend and InMemoryBackend and
    assert identical per-queue claimed sets and DRR state."""
    schema = f"tbd_{new_base62()}".lower()
    stack, deps, pg_backend = await _open_pg_backend(pg_dsn, schema)
    try:
        pool = deps.dispatcher_pool
        mem_backend = InMemoryBackend(FakeClock(_PAST + timedelta(seconds=10)))
        worker_id = new_uuid()
        queues = ["q_res", "q_empty", "q_heavy", "q_paused"]

        async with pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            await sync_actor_config(
                conn,
                [ActorConfig(actor=f"act_{q}", max_concurrent=None, queue=q) for q in queues],
                schema=schema,
            )
        for q in queues:
            mem_backend.register_actor_config(actor=f"act_{q}", queue=q)

        # Seed identical job IDs on both backends.
        def _build(actor: str, queue: str, idx: int) -> EnqueueArgs:
            return EnqueueArgs(
                id=new_job_id(),
                actor=actor,
                queue=queue,
                payload={"idx": idx},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_PAST + timedelta(milliseconds=idx),
            )

        seed_items = [
            *[_build("act_q_res", "q_res", i) for i in range(5)],
            *[_build("act_q_heavy", "q_heavy", i) for i in range(8)],
            *[_build("act_q_paused", "q_paused", i) for i in range(3)],
        ]
        for args in seed_items:
            await pg_backend.enqueue(args)
            await mem_backend.enqueue(args)

        await pg_backend.set_queue_paused("q_paused", True)
        await mem_backend.set_queue_paused("q_paused", True)

        policy = QueueCapacityPolicy.from_values(
            queues=queues,
            max_concurrency=8,
            reserved={"q_res": 2},
            weights={"q_res": 1, "q_empty": 2, "q_heavy": 3, "q_paused": 1},
        )
        assert policy is not None
        occ = {"q_res": 1}  # 1 reserved slot already held -> phase_a[q_res]=1, elastic_free=6
        budgets = QueueCapacityBudgets.from_occupancy(policy, occ)
        pg_state = BudgetedDispatchState()
        mem_state = BudgetedDispatchState()

        pg_claimed = await pg_backend.dispatch_budgeted(
            worker_id,
            capacity=7,
            budgets=budgets,
            state=pg_state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        mem_claimed = await mem_backend.dispatch_budgeted(
            worker_id,
            capacity=7,
            budgets=budgets,
            state=mem_state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )

        assert {r.id for r in pg_claimed} == {r.id for r in mem_claimed}
        assert {r.claimed_routing_queue for r in pg_claimed} == {
            r.claimed_routing_queue for r in mem_claimed
        }
        assert pg_state.cursor_idx == mem_state.cursor_idx
        assert pg_state.deficit == mem_state.deficit
        assert pg_state.needs_followup == mem_state.needs_followup
        assert all(r.queue != "q_paused" for r in pg_claimed)
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_dispatch_budgeted_warm_cache_matches_cold_and_in_memory_with_multiple_paused_queues(
    pg_dsn: str,
) -> None:
    """When two or more queues are paused and the DRR cursor starts on a paused
    queue, warm-cache PG dispatch must reset each paused queue only once so DRR
    rotation and claims match both cold-cache PG and InMemoryBackend identically."""
    schema_warm = f"tbd_{new_base62()}".lower()
    schema_cold = f"tbd_{new_base62()}".lower()
    stack_warm, deps_warm, pg_warm = await _open_pg_backend(pg_dsn, schema_warm)
    stack_cold, deps_cold, pg_cold = await _open_pg_backend(pg_dsn, schema_cold)
    try:
        mem_backend = InMemoryBackend(FakeClock(_PAST + timedelta(seconds=10)))
        worker_id = new_uuid()
        queues = ["a", "b", "c", "d"]

        for deps_item, schema_item in ((deps_warm, schema_warm), (deps_cold, schema_cold)):
            async with deps_item.dispatcher_pool.acquire() as conn:
                await create_worker(conn, schema_item, worker_id)
                await sync_actor_config(
                    conn,
                    [ActorConfig(actor=f"act_{q}", max_concurrent=None, queue=q) for q in queues],
                    schema=schema_item,
                )
        for q in queues:
            mem_backend.register_actor_config(actor=f"act_{q}", queue=q)

        # Pause {"a", "d"} — starting at cursor_idx=3 ("d"), a duplicate reset
        # advances cursor_idx from 3 -> 0 ("a") -> 1 ("b"), whereas a single
        # reset advances cursor_idx from 3 -> 0 ("a") and stops.
        for backend in (pg_warm, pg_cold, mem_backend):
            await backend.set_queue_paused("a", True)
            await backend.set_queue_paused("d", True)

        # Seed identical jobs on the two unpaused queues "b" and "c".
        seed_items = [
            EnqueueArgs(
                id=new_job_id(),
                actor=f"act_{q}",
                queue=q,
                payload={"idx": idx},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_PAST + timedelta(milliseconds=idx),
            )
            for q in ("b", "c")
            for idx in range(3)
        ]
        for args in seed_items:
            await pg_warm.enqueue(args)
            await pg_cold.enqueue(args)
            await mem_backend.enqueue(args)

        policy = QueueCapacityPolicy.from_values(
            queues=queues,
            max_concurrency=2,
            reserved={},
            weights={"a": 1, "b": 1, "c": 1, "d": 1},
        )
        assert policy is not None
        budgets = QueueCapacityBudgets.from_occupancy(policy, {})

        # Populate pg_warm's QueueStateCache from PostgreSQL while keeping
        # pg_cold's cache empty so the two paths exercise warm vs cold resolve.
        pg_warm._queue_state_cache.clear()  # pyright: ignore[reportPrivateUsage]
        async with deps_warm.dispatcher_pool.acquire() as conn:
            from taskq.backend._dispatch import _resolve_queue_states_by_queue

            warm_states = await _resolve_queue_states_by_queue(conn, queues, schema_warm)
        pg_warm._queue_state_cache.store(warm_states)  # pyright: ignore[reportPrivateUsage]
        pg_cold._queue_state_cache.clear()  # pyright: ignore[reportPrivateUsage]

        warm_state = BudgetedDispatchState(cursor_idx=3)
        cold_state = BudgetedDispatchState(cursor_idx=3)
        mem_state = BudgetedDispatchState(cursor_idx=3)

        warm_claimed = await pg_warm.dispatch_budgeted(
            worker_id,
            capacity=1,
            budgets=budgets,
            state=warm_state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        cold_claimed = await pg_cold.dispatch_budgeted(
            worker_id,
            capacity=1,
            budgets=budgets,
            state=cold_state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        mem_claimed = await mem_backend.dispatch_budgeted(
            worker_id,
            capacity=1,
            budgets=budgets,
            state=mem_state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )

        assert [r.id for r in warm_claimed] == [r.id for r in cold_claimed]
        assert [r.id for r in warm_claimed] == [r.id for r in mem_claimed]
        assert warm_state.cursor_idx == cold_state.cursor_idx == mem_state.cursor_idx
        assert warm_state.deficit == cold_state.deficit == mem_state.deficit
        assert warm_state.needs_followup == cold_state.needs_followup == mem_state.needs_followup
    finally:
        await stack_warm.aclose()
        await stack_cold.aclose()


# ── Race-free create-only set_queue_max_concurrent(..., if_unset=True) ────


@pytest.mark.asyncio
async def test_set_queue_max_concurrent_if_unset_seeding_drift_and_race(
    pg_dsn: str,
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    schema = await _fresh_schema(pg_conn)

    # 1. Rejects if_unset=True with max_concurrent=None.
    with pytest.raises(ValueError, match="if_unset=True"):
        await set_queue_max_concurrent(pg_conn, "q_bad", None, schema=schema, if_unset=True)

    # 2. Seeds virgin queue and syncs reservation_slots to 4.
    row1 = await set_queue_max_concurrent(pg_conn, "q_seed", 4, schema=schema, if_unset=True)
    assert row1.max_concurrent == 4
    assert await _count_slots(pg_conn, schema, "q_seed") == 4
    assert not [e for e in structlog_capture if e["event"] == "queue-max-concurrent-drift"]

    # 3. Calling again with matching default is quiet; different default preserves
    #    stored cap (4) and slots (4), and emits WARNING queue-max-concurrent-drift.
    row_same = await set_queue_max_concurrent(pg_conn, "q_seed", 4, schema=schema, if_unset=True)
    assert row_same.max_concurrent == 4
    assert not [e for e in structlog_capture if e["event"] == "queue-max-concurrent-drift"]

    row_drift = await set_queue_max_concurrent(pg_conn, "q_seed", 10, schema=schema, if_unset=True)
    assert row_drift.max_concurrent == 4
    assert await _count_slots(pg_conn, schema, "q_seed") == 4
    drifts = [e for e in structlog_capture if e["event"] == "queue-max-concurrent-drift"]
    assert len(drifts) == 1
    assert drifts[0]["queue"] == "q_seed"
    assert drifts[0]["stored"] == 4
    assert drifts[0]["default"] == 10

    # 4. Existing queue row with max_concurrent IS NULL (created via set_queue_mode)
    #    IS seeded by if_unset=True and gets its slots synced.
    await set_queue_mode(pg_conn, "q_null_cap", "round_robin", schema=schema)
    before_null = await get_queue(pg_conn, "q_null_cap", schema=schema)
    assert before_null is not None and before_null.max_concurrent is None
    seeded_null = await set_queue_max_concurrent(
        pg_conn, "q_null_cap", 3, schema=schema, if_unset=True
    )
    assert seeded_null.max_concurrent == 3
    assert seeded_null.mode == "round_robin"
    assert await _count_slots(pg_conn, schema, "q_null_cap") == 3

    # 5. Concurrent race on a virgin queue: two connections call if_unset=True with
    #    different defaults (5 vs 9); PG 18 OLD/NEW ensures atomic winner, and
    #    reservation_slots count matches the actual stored cap.
    conn_a = await asyncpg.connect(pg_dsn)
    conn_b = await asyncpg.connect(pg_dsn)
    try:
        res_a, res_b = await asyncio.gather(
            set_queue_max_concurrent(conn_a, "q_race", 5, schema=schema, if_unset=True),
            set_queue_max_concurrent(conn_b, "q_race", 9, schema=schema, if_unset=True),
        )
        assert res_a.max_concurrent == res_b.max_concurrent
        winner = res_a.max_concurrent
        assert winner in (5, 9)
        assert await _count_slots(pg_conn, schema, "q_race") == winner
    finally:
        await conn_a.close()
        await conn_b.close()


# ── Real-PG boot-time capacity diagnostics ────────────────────────────────


@pytest.mark.asyncio
async def test_boot_capacity_diagnostics_from_real_pg_tables(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Verify boot-time capacity diagnostics when driven by real PostgreSQL
    ``actor_config`` and ``queues`` rows."""
    schema = await _fresh_schema(pg_conn)
    await sync_actor_config(
        pg_conn,
        [
            ActorConfig(actor="bulk_job", max_concurrent=None, queue="bulk"),
            ActorConfig(actor="critical_job", max_concurrent=None, queue="critical"),
        ],
        schema=schema,
    )
    # Fleet cap on 'critical' is 2; 'bulk' is uncapped.
    await set_queue_max_concurrent(pg_conn, "critical", 2, schema=schema)

    stored_rows = {r.actor: r for r in await list_actor_configs(pg_conn, schema=schema)}
    queue_rows = {q.name: q for q in await list_queues(pg_conn, schema=schema)}

    # Build a minimal actor registry matching the stored rows.
    @actor(name="bulk_job", queue="bulk")
    async def _bulk_job(payload: _EmptyPayload) -> None:
        return None

    @actor(name="critical_job", queue="critical")
    async def _critical_job(payload: _EmptyPayload) -> None:
        return None

    registry: dict[str, ActorRef[Any, Any]] = {
        "bulk_job": _bulk_job,
        "critical_job": _critical_job,
    }

    # Case 1: worker reserves 4 on 'critical' while PG fleet cap is 2, and leaves 'bulk' unreserved.
    structlog_capture.clear()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,bulk",
            "TASKQ_MAX_CONCURRENCY": "6",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 4}',
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": "{}",
        }
    )
    _emit_resolved_capacity_startup_lines(
        settings,
        registry,
        stored_rows=stored_rows,
        queue_rows=queue_rows,
        log=structlog.get_logger("test.boot.pg"),
        capacity_policy=QueueCapacityPolicy.from_settings(settings),
    )

    exceeded = [
        e for e in structlog_capture if e["event"] == "worker-queue-reserved-exceeds-fleet-cap"
    ]
    assert len(exceeded) == 1
    assert exceeded[0]["queue"] == "critical"
    assert exceeded[0]["reserved"] == 4
    assert exceeded[0]["fleet_cap"] == 2
    assert [e for e in structlog_capture if e["log_level"] == "warning"] == exceeded

    # Case 2: default unconfigured multi-queue worker emits zero capacity warnings.
    structlog_capture.clear()
    unconfigured_settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,bulk",
            "TASKQ_MAX_CONCURRENCY": "6",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": "{}",
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": "{}",
        }
    )
    _emit_resolved_capacity_startup_lines(
        unconfigured_settings,
        registry,
        stored_rows=stored_rows,
        queue_rows=queue_rows,
        log=structlog.get_logger("test.boot.pg"),
        capacity_policy=None,
    )
    assert [e for e in structlog_capture if e["log_level"] == "warning"] == []

    # Case 3: healthy DRR-budgeted multi-queue worker (reserved <= fleet cap) emits zero warnings.
    structlog_capture.clear()
    healthy_budgeted_settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,bulk",
            "TASKQ_MAX_CONCURRENCY": "6",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 2}',
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"critical": 2, "bulk": 1}',
        }
    )
    _emit_resolved_capacity_startup_lines(
        healthy_budgeted_settings,
        registry,
        stored_rows=stored_rows,
        queue_rows=queue_rows,
        log=structlog.get_logger("test.boot.pg"),
        capacity_policy=QueueCapacityPolicy.from_settings(healthy_budgeted_settings),
    )
    assert [e for e in structlog_capture if e["log_level"] == "warning"] == []


# ── Idle follow-up termination, unprobed discovery & candidate filtering ──


@pytest.mark.asyncio
async def test_pg_idle_followup_terminates_and_discovers_unprobed_queue_before_parking(
    pg_dsn: str,
) -> None:
    """On real PostgreSQL with queues=[a,b,c,d], max_concurrency=2, reserved={a: 1}:
    1. A fully drained chain terminates needs_followup within <= len(policy.queues) rounds
       and clears idle_probed_queues so the producer can park on poll_interval.
    2. When a job sits on an unprobed queue ('c') while 'a' and 'b' are empty, round 1
       probes 'a' and 'b' and arms needs_followup=True; the follow-up round claims 'c'
       and clears idle_probed_queues."""
    schema = f"tbd_{new_base62()}".lower()
    stack, deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        pool = deps.dispatcher_pool
        worker_id = new_uuid()
        queues = ["a", "b", "c", "d"]

        async with pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            await sync_actor_config(
                conn,
                [ActorConfig(actor=f"act_{q}", max_concurrent=None, queue=q) for q in queues],
                schema=schema,
            )

        policy = QueueCapacityPolicy.from_values(
            queues=queues,
            max_concurrency=2,
            reserved={"a": 1},
            weights={"a": 1, "b": 1, "c": 1, "d": 1},
        )
        assert policy is not None

        # Part 1: all queues drained -> needs_followup clears within <= len(policy.queues) rounds.
        drained_state = BudgetedDispatchState()
        drained_rounds = 0
        saw_followup = False
        while True:
            drained_rounds += 1
            rows = await backend.dispatch_budgeted(
                worker_id,
                capacity=2,
                budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
                state=drained_state,
                candidate_queues=None,
                lock_lease=_LEASE,
            )
            assert rows == []
            if drained_state.needs_followup:
                saw_followup = True
            else:
                break
            assert drained_rounds <= len(policy.queues), (
                f"idle follow-up failed to terminate within {len(policy.queues)} rounds; "
                f"probed={drained_state.idle_probed_queues}"
            )
        assert saw_followup is True
        assert drained_rounds <= len(policy.queues)
        assert drained_state.needs_followup is False
        assert drained_state.idle_probed_queues == set()

        # Part 2: job on unprobed queue 'c' is discovered on the follow-up round before parking.
        job_c_id = new_job_id()
        await backend.enqueue(
            EnqueueArgs(
                id=job_c_id,
                actor="act_c",
                queue="c",
                payload={"from": "c"},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_PAST,
            )
        )
        discovery_state = BudgetedDispatchState()

        # Round 1: probes 'a' (Pass 1) and 'b' (Pass 2); arms immediate follow-up.
        round1 = await backend.dispatch_budgeted(
            worker_id,
            capacity=2,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=discovery_state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        assert round1 == []
        assert discovery_state.needs_followup is True
        assert discovery_state.idle_probed_queues == {"a", "b"}

        # Round 2 (follow-up): probes 'c', claims its job, and clears idle_probed_queues.
        round2 = await backend.dispatch_budgeted(
            worker_id,
            capacity=2,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=discovery_state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        assert [r.id for r in round2] == [job_c_id]
        assert round2[0].claimed_routing_queue == "c"
        assert discovery_state.idle_probed_queues == set()
        assert discovery_state.needs_followup is False
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_pg_candidate_queues_filters_claims_to_target_queue(
    pg_dsn: str,
) -> None:
    """With two backlogged queues, passing a single-element candidate_queues to
    PostgresBackend.dispatch_budgeted claims only from that queue and projects
    its claimed_routing_queue on every returned row."""
    schema = f"tbd_{new_base62()}".lower()
    stack, deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        pool = deps.dispatcher_pool
        worker_id = new_uuid()
        queues = ["q_alpha", "q_beta"]

        async with pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            await sync_actor_config(
                conn,
                [ActorConfig(actor=f"act_{q}", max_concurrent=None, queue=q) for q in queues],
                schema=schema,
            )

        for i in range(4):
            await backend.enqueue(
                make_enqueue_args(
                    actor="act_q_alpha", queue="q_alpha", payload={"i": i}, scheduled_at=_PAST
                )
            )
            await backend.enqueue(
                make_enqueue_args(
                    actor="act_q_beta", queue="q_beta", payload={"i": i}, scheduled_at=_PAST
                )
            )

        policy = QueueCapacityPolicy.from_values(
            queues=queues,
            max_concurrency=4,
            reserved={"q_alpha": 1},
            weights={"q_alpha": 1, "q_beta": 1},
        )
        assert policy is not None
        state = BudgetedDispatchState()

        # Narrow to 'q_beta' only: must claim only 'q_beta' (3 elastic slots; q_alpha's
        # reserved slot stays non-borrowable and q_alpha is never polled).
        claimed_beta = await backend.dispatch_budgeted(
            worker_id,
            capacity=4,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=state,
            candidate_queues=["q_beta"],
            lock_lease=_LEASE,
        )
        assert len(claimed_beta) == 3
        assert all(r.claimed_routing_queue == "q_beta" for r in claimed_beta)

        # Narrow to 'q_alpha' only on a fresh budget: must claim only 'q_alpha' (1 reserved + 3 elastic).
        claimed_alpha = await backend.dispatch_budgeted(
            worker_id,
            capacity=4,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=state,
            candidate_queues=["q_alpha"],
            lock_lease=_LEASE,
        )
        assert len(claimed_alpha) == 4
        assert all(r.claimed_routing_queue == "q_alpha" for r in claimed_alpha)
    finally:
        await stack.aclose()
