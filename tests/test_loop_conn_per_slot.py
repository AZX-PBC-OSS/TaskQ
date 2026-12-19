"""Concurrent consumer slots must not share one LOOP-scope connection or one
unkeyed SubJobEnqueuer.

The documented BYO-connection pattern registers an ``asyncpg.Connection`` at
``Scope.LOOP``. ``dispatch_one_job`` resolves that one object and hands it to
every slot, and ``SubJobEnqueuer`` (constructed once per loop) carries unkeyed
per-job buffer state shared by every slot. With ``max_concurrency > 1`` - the
default is 8 - two jobs are in flight on the same worker at once, and:

- the later job's ``conn.transaction()`` nests as a SAVEPOINT inside the
  earlier job's transaction, so the earlier job's ROLLBACK silently discards
  work the later job already reported as committed (its terminal write and
  its transactional sub-enqueues), while the job row briefly read
  ``succeeded`` - a failure that looks like a success;
- a failing job's ``discard_buffer()`` clears the shared enqueuer buffer
  wholesale, deleting a sibling slot's not-yet-flushed sub-jobs.

All tests drive the production dispatch path (``dispatch_one_job`` →
``consume_one_job`` → ``_consume_transactional``); the in-memory slots cover
the buffered lifecycle. The real-Postgres slots pin the asyncpg/Postgres
semantics the per-slot design exists for, and extend that design to in-actor
managed batches: two slots commit their own batch, members and finalizer
without crossing, and a snoozing slot replays only its own interleaved scalars
and managed batch.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel, ConfigDict

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import EnqueueArgs, JobFilter
from taskq.backend.clock import SystemClock
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.exceptions import Snooze
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.testing.actor import StubActorConfig
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.pg import seed_actors
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.dispatch import dispatch_one_job
from tests._di_scopes import BootstrappedScopes

pytestmark = pytest.mark.integration

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()

_SLOT_POOL_SIZE = 3
"""Two consumer slots plus the readiness reserve - the shape bootstrap
sizes (max_concurrency + 1) for a two-slot worker."""


async def _open_slot_pool(dsn: str) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn=dsn, min_size=_SLOT_POOL_SIZE, max_size=_SLOT_POOL_SIZE)


async def _rows_for_jobs(
    conn: asyncpg.Connection, schema: str, job_ids: list[UUID]
) -> list[asyncpg.Record]:
    """The row shape the batch pins read: ids, actor, transaction timestamp,
    owning parent, and the batch-membership projection of metadata."""
    return await conn.fetch(
        f"SELECT id, actor, created_at, parent_id, metadata->>'batch_id' AS batch_id, "  # noqa: S608 # Why: test-only; the schema is validated by WorkerSettings and every value is a bind.
        f"metadata ? 'batch_id' AS has_batch_id FROM \"{schema}\".jobs WHERE id = ANY($1::uuid[])",
        job_ids,
    )


async def _count_actor_rows(conn: asyncpg.Connection, schema: str, actor: str) -> int:
    count = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608 # Why: test-only; the schema is validated by WorkerSettings and the actor is a bind.
        actor,
    )
    assert count is not None
    return int(count)


async def _batch_row(dsn: str, schema: str, batch_id: UUID) -> asyncpg.Record | None:
    conn = await asyncpg.connect(dsn)
    try:
        return await conn.fetchrow(
            f'SELECT expected_size, finalizer_job_id FROM "{schema}".batches WHERE id = $1',  # noqa: S608 # Why: test-only; the schema is validated by WorkerSettings and the id is a bind.
            batch_id,
        )
    finally:
        await conn.close()


class _SlotPayload(BaseModel):
    role: str

    model_config = ConfigDict(extra="forbid")


class _SubPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")


async def _sub_actor(payload: _SubPayload) -> None: ...


def _make_actor_ref(
    fn: Any,
    *,
    name: str,
    payload_type: type[BaseModel],
    dependencies: dict[str, type[object]] | None = None,
) -> Any:
    return ActorRef(
        name=name,
        queue="default",
        fn=fn,
        wants_ctx=True,
        dependencies=dependencies if dependencies is not None else {},
        payload_type=payload_type,
        result_adapter=None,  # type: ignore[arg-type]  # Why: test-only; result_adapter not exercised by these tests
        retry=RetryPolicy(),
        result_ttl=None,
    )


async def test_sibling_failure_does_not_roll_back_a_committed_slot(
    clean_jobs_app: JobsApp,
    module_pg_schema: Any,
) -> None:
    """Two slots on one worker, one LOOP-scope connection: slot B finishes and
    reports success while slot A is still inside its transaction; A then fails.
    B's terminal write and its transactional sub-enqueue must be durable - A's
    rollback must not reach work B already committed."""
    backend = clean_jobs_app.backend
    deps = clean_jobs_app.deps

    # The dispatch capacity gate inner-joins actor_config - the actor needs a
    # stored row before its jobs can be claimed.
    seed_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await seed_actors(seed_conn, module_pg_schema.schema_name, actors=["slot_actor"])
    finally:
        await seed_conn.close()

    loop_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    slot_pool = await _open_slot_pool(module_pg_schema.pg_dsn)
    try:
        registry = ProviderRegistry()
        registry.register_value(asyncpg.Connection, Scope.LOOP, loop_conn)

        sub_ref = _make_actor_ref(_sub_actor, name="sub_actor", payload_type=_SubPayload)
        committed_sub_jobs: list[Any] = []

        async def slot_actor(
            payload: _SlotPayload, ctx: JobContext[_SlotPayload]
        ) -> dict[str, object]:
            if payload.role == "fail":
                # Signal that the actor body is running - i.e. this slot's
                # transaction is open - then hold the transaction open
                # until the test says the sibling slot has finished, and
                # fail inside it.
                a_in_transaction.set()
                await b_finished.wait()
                raise RuntimeError("slot A actor raised")
            handle = await ctx.jobs.enqueue(sub_ref, _SubPayload())
            committed_sub_jobs.append(handle.job_id)
            return {"ok": True}

        a_in_transaction = asyncio.Event()
        b_finished = asyncio.Event()
        actor_ref = _make_actor_ref(slot_actor, name="slot_actor", payload_type=_SlotPayload)

        # The per-slot path wiring: bootstrap opens the dedicated pool
        # when a loop-scope connection is registered and
        # max_concurrency > 1; this test drives two concurrent slots, so
        # the pool must be on deps for dispatch to acquire from.
        deps.slot_pool = slot_pool

        async with BootstrappedScopes(registry) as scopes:
            # Guard the wiring: without the loop-scope connection in the
            # resolved cache the dispatch drops to the autonomous path and
            # the test would pass without exercising the transactional seam.
            assert scopes.loop_scope.resolved_cache().get(asyncpg.Connection) is loop_conn
            # And without the slot pool, dispatch would resolve the one
            # registered connection for every slot - the defect itself.
            assert deps.slot_pool is slot_pool

            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=deps.worker_pool,
                backend=backend,
            )

            for role in ("fail", "ok"):
                await backend.enqueue(
                    EnqueueArgs(
                        id=new_uuid(),
                        actor="slot_actor",
                        queue="default",
                        payload={"role": role},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=None,
                    )
                )
            claimed = await backend.dispatch_batch(
                _WORKER_ID, ["default"], 2, timedelta(seconds=120)
            )
            assert len(claimed) == 2
            row_a = next(r for r in claimed if r.payload["role"] == "fail")
            row_b = next(r for r in claimed if r.payload["role"] == "ok")

            def _dispatch(row: Any) -> Any:
                return dispatch_one_job(
                    backend=backend,
                    deps=deps,
                    job=row,
                    worker_id=_WORKER_ID,
                    registry=registry,
                    process_scope=scopes.process_scope,
                    thread_scope=scopes.thread_scope,
                    loop_scope=scopes.loop_scope,
                    actor_ref=actor_ref,
                    actor_config=StubActorConfig(retry=RetryPolicy()),
                    clock=SystemClock(),
                    active_jobs=deps.active_jobs,
                    enqueuer=enqueuer,
                )

            task_a = asyncio.create_task(_dispatch(row_a))
            # Slot B starts only once A's transaction is open - the
            # interleaving max_concurrency > 1 produces - and A holds its
            # transaction open (event-driven, not a timed window) until
            # B has fully committed, then fails inside it.
            await asyncio.wait_for(a_in_transaction.wait(), timeout=10)
            outcome_b = await _dispatch(row_b)
            b_finished.set()
            outcome_a = await task_a

            assert outcome_b == "succeeded"
            assert outcome_a in ("scheduled", "failed")

            row_b_after = await backend.get(row_b.id)
            assert row_b_after is not None
            assert row_b_after.status == "succeeded", (
                "slot B reported success but its terminal write was rolled back "
                f"by slot A's failure (status is {row_b_after.status!r})"
            )

            assert len(committed_sub_jobs) == 1
            sub_row = await backend.get(committed_sub_jobs[0])
            assert sub_row is not None, (
                "slot B's transactional sub-enqueue was discarded by slot A's "
                "rollback even though B committed"
            )
    finally:
        await slot_pool.close()
        await loop_conn.close()


@pytest.mark.parametrize(
    "warn_on_autonomous_fallback",
    [True, False],
    ids=["default_warning", "warning_suppressed"],
)
async def test_sibling_failure_does_not_discard_pending_sub_jobs(
    pg_dsn: str,
    warn_on_autonomous_fallback: bool,
) -> None:
    """A failing slot calls ``discard_buffer()`` on the loop-shared
    ``SubJobEnqueuer``; a sibling slot's buffered-but-not-yet-flushed
    sub-jobs must survive. Uses InMemoryBackend (whose sub-enqueue path
    buffers for transactional simulation) with a real LOOP-scope connection
    so the transactional consume path is taken. The per-job enqueuer inherits
    the loop-level warning setting in both modes."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    # The dispatch parity gate: candidates are built from the actor_config
    # registry - zero registered actors means zero candidates (the sibling
    # PG test seeds its actors the same way; a dispatchable actor must be
    # registered on both backends alike).
    backend.register_actor_config(actor="slot_actor")

    loop_conn = await asyncpg.connect(pg_dsn)
    slot_pool = await _open_slot_pool(pg_dsn)
    try:
        registry = ProviderRegistry()
        registry.register_value(asyncpg.Connection, Scope.LOOP, loop_conn)

        sub_ref = _make_actor_ref(_sub_actor, name="sub_actor", payload_type=_SubPayload)
        buffered_sub_jobs: list[Any] = []
        observed_warn_settings: list[bool] = []

        async def slot_actor(
            payload: _SlotPayload, ctx: JobContext[_SlotPayload]
        ) -> dict[str, object]:
            if payload.role == "fail":
                raise RuntimeError("slot A actor raised")
            observed_warn_settings.append(ctx.jobs.warn_on_autonomous_fallback)
            handle = await ctx.jobs.enqueue(sub_ref, _SubPayload())
            buffered_sub_jobs.append(handle.job_id)
            sibling_buffered.set()
            # Stay inside the transaction until the sibling slot's failure
            # (and its discard_buffer) has fully played out.
            await asyncio.wait_for(sibling_failed.wait(), timeout=10)
            return {"ok": True}

        sibling_buffered = asyncio.Event()
        sibling_failed = asyncio.Event()
        actor_ref = _make_actor_ref(slot_actor, name="slot_actor", payload_type=_SlotPayload)

        class _Deps:
            def __init__(self) -> None:
                self.active_jobs = ActiveJobRegistry()
                self.worker_pool: asyncpg.Pool | None = None
                self.slot_pool: asyncpg.Pool | None = None
                # Mirrors WorkerDeps.slot_pool_connection_init: None = the
                # pool's connections are not known to carry the
                # registration's declared init hook.
                self.slot_pool_connection_init: (
                    Callable[[asyncpg.Connection], Awaitable[None]] | None
                ) = None
                self.settings = WorkerSettings.load_from_dict(
                    {"TASKQ_PG_DSN": "postgresql://taskq:taskq@127.0.0.1:1/taskq"}
                )
                self.settings.worker_group = "default"
                self.redis_client: Any | None = None
                self.progress_buffers: dict[Any, Any] = {}
                self.disowned_jobs: set[UUID] = set()

        deps = _Deps()
        deps.slot_pool = slot_pool

        async with BootstrappedScopes(registry) as scopes:
            assert scopes.loop_scope.resolved_cache().get(asyncpg.Connection) is loop_conn
            assert deps.slot_pool is slot_pool

            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=None,
                backend=backend,
                warn_on_autonomous_fallback=warn_on_autonomous_fallback,
            )

            for role in ("ok", "fail"):
                await backend.enqueue(
                    EnqueueArgs(
                        id=new_uuid(),
                        actor="slot_actor",
                        queue="default",
                        payload={"role": role},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=None,
                    )
                )
            claimed = await backend.dispatch_batch(
                _WORKER_ID, ["default"], 2, timedelta(seconds=120)
            )
            assert len(claimed) == 2
            row_a = next(r for r in claimed if r.payload["role"] == "fail")
            row_b = next(r for r in claimed if r.payload["role"] == "ok")

            def _dispatch(row: Any) -> Any:
                return dispatch_one_job(
                    backend=backend,
                    deps=deps,  # type: ignore[arg-type]  # Why: duck-typed WorkerDeps stub, mirrors tests/test_dispatch_one_job.py
                    job=row,
                    worker_id=_WORKER_ID,
                    registry=registry,
                    process_scope=scopes.process_scope,
                    thread_scope=scopes.thread_scope,
                    loop_scope=scopes.loop_scope,
                    actor_ref=actor_ref,
                    actor_config=StubActorConfig(retry=RetryPolicy()),
                    clock=FakeClock(_NOW),
                    active_jobs=deps.active_jobs,
                    enqueuer=enqueuer,
                )

            # Slot B runs first so its transaction is the top one: slot A's
            # nested rollback cannot touch it, isolating the enqueuer-buffer
            # defect from the connection-nesting one covered above.
            task_b = asyncio.create_task(_dispatch(row_b))
            await asyncio.wait_for(sibling_buffered.wait(), timeout=10)
            # Precondition: B's sub-job is observably still buffered -
            # the enqueue returned a handle but nothing is stored yet.
            # Without this, an implementation that never buffers (and
            # writes sub-jobs immediately instead) passes the final
            # assertion vacuously.
            assert await backend.get(buffered_sub_jobs[0]) is None, (
                "slot B's sub-job must be pending in the transactional "
                "buffer before slot A's failure lands, not already stored"
            )
            outcome_a = await _dispatch(row_a)
            sibling_failed.set()
            outcome_b = await task_b

            assert outcome_a in ("scheduled", "failed")
            assert outcome_b == "succeeded"

            assert len(buffered_sub_jobs) == 1
            assert observed_warn_settings == [warn_on_autonomous_fallback]
            sub_row = await backend.get(buffered_sub_jobs[0])
            assert sub_row is not None, (
                "slot A's discard_buffer() cleared the shared enqueuer buffer, "
                "silently dropping slot B's pending sub-job while B succeeded"
            )
    finally:
        await slot_pool.close()
        await loop_conn.close()


async def test_snoozing_slot_does_not_re_enqueue_a_siblings_committed_sub_jobs(
    clean_jobs_app: JobsApp,
    module_pg_schema: Any,
) -> None:
    """The production half of the per-job enqueuer binding, on real PG.

    ``_pending_buffer`` only ever populates on the in-memory backend; on
    Postgres the shared state that leaks across slots is the
    transactional sub-enqueue tracking (``_loop_enqueue_args``): a job
    that snoozes drains and re-enqueues every tracked sub-job - with a
    shared enqueuer that includes a SIBLING's already-committed ones,
    duplicate work (or an id-collision failure mislabelled as the
    snoozing job's own). With per-job binding, a snoozing slot drains
    only its own (empty) list.

    Deterministic by ordering, not timing: slot B runs to completion
    (its sub-job committed) before slot A snoozes.
    """
    backend = clean_jobs_app.backend
    deps = clean_jobs_app.deps

    seed_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await seed_actors(seed_conn, module_pg_schema.schema_name, actors=["slot_actor"])
    finally:
        await seed_conn.close()

    loop_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    slot_pool = await _open_slot_pool(module_pg_schema.pg_dsn)
    try:
        registry = ProviderRegistry()
        registry.register_value(asyncpg.Connection, Scope.LOOP, loop_conn)

        sub_ref = _make_actor_ref(_sub_actor, name="sub_actor", payload_type=_SubPayload)
        committed_sub_jobs: list[Any] = []

        async def slot_actor(
            payload: _SlotPayload, ctx: JobContext[_SlotPayload]
        ) -> dict[str, object]:
            if payload.role == "snooze":
                raise Snooze(timedelta(seconds=1))
            handle = await ctx.jobs.enqueue(sub_ref, _SubPayload())
            committed_sub_jobs.append(handle.job_id)
            return {"ok": True}

        actor_ref = _make_actor_ref(slot_actor, name="slot_actor", payload_type=_SlotPayload)
        deps.slot_pool = slot_pool

        async with BootstrappedScopes(registry) as scopes:
            assert scopes.loop_scope.resolved_cache().get(asyncpg.Connection) is loop_conn
            assert deps.slot_pool is slot_pool

            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=deps.worker_pool,
                backend=backend,
            )

            for role in ("snooze", "sub"):
                await backend.enqueue(
                    EnqueueArgs(
                        id=new_uuid(),
                        actor="slot_actor",
                        queue="default",
                        payload={"role": role},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=None,
                    )
                )
            claimed = await backend.dispatch_batch(
                _WORKER_ID, ["default"], 2, timedelta(seconds=120)
            )
            assert len(claimed) == 2
            row_a = next(r for r in claimed if r.payload["role"] == "snooze")
            row_b = next(r for r in claimed if r.payload["role"] == "sub")

            def _dispatch(row: Any) -> Any:
                return dispatch_one_job(
                    backend=backend,
                    deps=deps,
                    job=row,
                    worker_id=_WORKER_ID,
                    registry=registry,
                    process_scope=scopes.process_scope,
                    thread_scope=scopes.thread_scope,
                    loop_scope=scopes.loop_scope,
                    actor_ref=actor_ref,
                    actor_config=StubActorConfig(retry=RetryPolicy()),
                    clock=SystemClock(),
                    active_jobs=deps.active_jobs,
                    enqueuer=enqueuer,
                )

            # Slot B completes first - its transactional sub-job is
            # committed - then slot A snoozes and its drain must not
            # touch B's work.
            outcome_b = await _dispatch(row_b)
            outcome_a = await _dispatch(row_a)

            assert outcome_b == "succeeded"
            assert outcome_a == "scheduled", (
                "the snoozing slot's own outcome was hijacked by a "
                f"re-enqueue failure from a sibling's committed sub-jobs "
                f"(outcome is {outcome_a!r})"
            )

            assert len(committed_sub_jobs) == 1
            rows = await backend.list_jobs(
                JobFilter(actor="sub_actor", limit=10)  # type: ignore[arg-type]  # Why: status filter left open - the assertion counts every row for the actor, whatever its state.
            )
            assert len(rows) == 1, (
                "a sibling slot's snooze re-enqueued already-committed "
                f"transactional sub-jobs: found {len(rows)} sub_actor rows, "
                "expected exactly the one slot B committed"
            )
    finally:
        await slot_pool.close()
        await loop_conn.close()


async def test_cancelled_slot_never_leaks_a_live_transaction_connection(
    clean_jobs_app: JobsApp,
    module_pg_schema: Any,
) -> None:
    """External cancellation detaches the job's transaction task (the
    consumer shields an in-flight commit, so the task outlives the
    dispatch call). The dispatch unwind must not return that connection
    to the pool while the detached task still holds its transaction
    open: asyncpg's release-reset would roll back under the live
    transaction and hand the connection to a sibling mid-flight. A
    connection still inside its transaction at release time is
    terminated instead - the work is discarded, the row is never
    `succeeded`, and no sibling ever acquires a transaction-tainted
    connection.
    """
    backend = clean_jobs_app.backend
    deps = clean_jobs_app.deps

    seed_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await seed_actors(seed_conn, module_pg_schema.schema_name, actors=["slot_actor"])
    finally:
        await seed_conn.close()

    loop_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    slot_pool = await _open_slot_pool(module_pg_schema.pg_dsn)
    try:
        registry = ProviderRegistry()
        registry.register_value(asyncpg.Connection, Scope.LOOP, loop_conn)

        in_transaction = asyncio.Event()
        release_actor = asyncio.Event()

        async def slot_actor(
            payload: _SlotPayload, ctx: JobContext[_SlotPayload]
        ) -> dict[str, object]:
            in_transaction.set()
            await release_actor.wait()
            return {"ok": True}

        actor_ref = _make_actor_ref(slot_actor, name="slot_actor", payload_type=_SlotPayload)
        deps.slot_pool = slot_pool

        async with BootstrappedScopes(registry) as scopes:
            assert deps.slot_pool is slot_pool

            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=deps.worker_pool,
                backend=backend,
            )

            await backend.enqueue(
                EnqueueArgs(
                    id=new_uuid(),
                    actor="slot_actor",
                    queue="default",
                    payload={"role": "hang"},
                    max_attempts=3,
                    retry_kind="transient",
                    scheduled_at=None,
                )
            )
            claimed = await backend.dispatch_batch(
                _WORKER_ID, ["default"], 1, timedelta(seconds=120)
            )
            assert len(claimed) == 1

            def _dispatch(row: Any) -> Any:
                return dispatch_one_job(
                    backend=backend,
                    deps=deps,
                    job=row,
                    worker_id=_WORKER_ID,
                    registry=registry,
                    process_scope=scopes.process_scope,
                    thread_scope=scopes.thread_scope,
                    loop_scope=scopes.loop_scope,
                    actor_ref=actor_ref,
                    actor_config=StubActorConfig(retry=RetryPolicy()),
                    clock=SystemClock(),
                    active_jobs=deps.active_jobs,
                    enqueuer=enqueuer,
                )

            task = asyncio.create_task(_dispatch(claimed[0]))
            await asyncio.wait_for(in_transaction.wait(), timeout=10)

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            # No connection the pool can hand out may carry a live
            # transaction: the detached task's connection was terminated,
            # and every acquire here opens (or reuses) a clean one.
            reacquired = await asyncio.wait_for(
                asyncio.gather(*(slot_pool.acquire() for _ in range(_SLOT_POOL_SIZE))),
                timeout=10,
            )
            try:
                for conn in reacquired:
                    assert not conn.is_in_transaction(), (
                        "a sibling acquired a connection still carrying the "
                        "cancelled slot's live transaction"
                    )
            finally:
                for conn in reacquired:
                    await slot_pool.release(conn)

            row = await backend.get(claimed[0].id)
            assert row is not None
            assert row.status != "succeeded", (
                "the cancelled slot's detached transaction landed a "
                "terminal write after cancellation - a false success"
            )

            # Let the detached task unwind on its terminated connection
            # (its terminal write fails; the outcome is retrieved by the
            # consumer's done-callback) so no task outlives the test.
            release_actor.set()
            await asyncio.sleep(0.2)
    finally:
        await slot_pool.close()
        await loop_conn.close()


async def test_concurrent_transactional_slots_each_hold_their_own_di_connection(
    clean_jobs_app: JobsApp,
    module_pg_schema: Any,
) -> None:
    """Two concurrent transactional slots whose actors inject the LOOP-scope
    ``asyncpg.Connection`` must each receive the connection their own slot's
    transaction runs on - never the one registered connection.

    The per-slot pool already carries TaskQ's own transactional writes (the
    terminal write, transactional sub-enqueues - pinned above); this pin
    closes the actor-visible half. Unguarded, every concurrent slot's actor
    resolved the same registered LOOP-scope connection by DI injection, so:

    - two sibling actors with operations in flight on it raised
      ``InterfaceError: cannot perform operation: another operation is in
      progress`` inside healthy actors - the consumer's generic handler
      burned retry budget on the misattributed failure;
    - an actor's own writes ran OUTSIDE its slot's transaction - a failing
      slot's rollback left them committed, so "transactional consume" was
      not transactional for the actor's own database work.

    Both faces are pinned deterministically: slot A holds an in-flight
    statement on its injected connection (the exact contention a shared
    connection cannot survive) and writes a marker row through it before
    failing; slot B issues its own statement while A's is in flight.
    """
    backend = clean_jobs_app.backend
    deps = clean_jobs_app.deps

    seed_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await seed_actors(seed_conn, module_pg_schema.schema_name, actors=["slot_actor"])
        await seed_conn.execute("CREATE TABLE IF NOT EXISTS slot_actor_marker (role text)")
        await seed_conn.execute("TRUNCATE slot_actor_marker")
    finally:
        await seed_conn.close()

    loop_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    slot_pool = await _open_slot_pool(module_pg_schema.pg_dsn)
    try:
        registry = ProviderRegistry()
        registry.register_value(asyncpg.Connection, Scope.LOOP, loop_conn)

        conns_seen: dict[str, Any] = {}
        entered_in_transaction: dict[str, bool] = {}
        a_in_flight = asyncio.Event()

        async def slot_actor(
            payload: _SlotPayload,
            ctx: JobContext[_SlotPayload],
            conn: asyncpg.Connection,
        ) -> dict[str, object]:
            conns_seen[payload.role] = conn
            # Taken at actor entry, before any sibling can interleave: the
            # injected connection must already be inside this slot's open
            # transaction - the per-slot loop-scope semantics.
            entered_in_transaction[payload.role] = conn.is_in_transaction()  # type: ignore[union-attr]  # Why: asyncpg.Connection exposes is_in_transaction; pool proxies forward it (dispatch's release path already relies on the same forwarding).
            if payload.role == "fail":
                # A bare write through the injected connection - no explicit
                # transaction of the actor's own. Whichever connection this
                # is, the write must live inside this slot's transaction, so
                # this slot's failure rolls it back.
                await conn.execute("INSERT INTO slot_actor_marker VALUES ('fail')")
                # Hold one in-flight statement on the injected connection:
                # on a shared connection this is exactly the state a sibling
                # actor's first statement cannot start against (asyncpg
                # permits one operation per connection at a time).
                sleep_task = asyncio.create_task(conn.execute("SELECT pg_sleep(1.0)"))  # type: ignore[union-attr]  # Why: same proxy forwarding as is_in_transaction above.
                for _ in range(3):
                    await asyncio.sleep(0)
                # The sleep task has now run to its first await - the
                # statement is on the wire - so the sibling's statement below
                # contends with a genuinely in-flight operation.
                a_in_flight.set()
                await sleep_task
                raise RuntimeError("slot A actor raised")
            await a_in_flight.wait()
            await conn.fetchval("SELECT 1")  # type: ignore[union-attr]  # Why: same proxy forwarding as is_in_transaction above.
            return {"ok": True}

        actor_ref = _make_actor_ref(
            slot_actor,
            name="slot_actor",
            payload_type=_SlotPayload,
            dependencies={"conn": asyncpg.Connection},
        )

        # The per-slot path wiring, as in the sibling pins above: bootstrap
        # opens the dedicated pool on exactly this shape (loop-scope
        # connection registered, max_concurrency > 1).
        deps.slot_pool = slot_pool

        async with BootstrappedScopes(registry) as scopes:
            # Guard the wiring: the loop-scope cache still holds the one
            # registered connection (what every non-actor reader sees), and
            # the slot pool is what dispatch acquires from.
            assert scopes.loop_scope.resolved_cache().get(asyncpg.Connection) is loop_conn
            assert deps.slot_pool is slot_pool

            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=deps.worker_pool,
                backend=backend,
            )

            for role in ("fail", "healthy"):
                await backend.enqueue(
                    EnqueueArgs(
                        id=new_uuid(),
                        actor="slot_actor",
                        queue="default",
                        payload={"role": role},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=None,
                    )
                )
            claimed = await backend.dispatch_batch(
                _WORKER_ID, ["default"], 2, timedelta(seconds=120)
            )
            assert len(claimed) == 2
            row_a = next(r for r in claimed if r.payload["role"] == "fail")
            row_b = next(r for r in claimed if r.payload["role"] == "healthy")

            def _dispatch(row: Any) -> Any:
                return dispatch_one_job(
                    backend=backend,
                    deps=deps,
                    job=row,
                    worker_id=_WORKER_ID,
                    registry=registry,
                    process_scope=scopes.process_scope,
                    thread_scope=scopes.thread_scope,
                    loop_scope=scopes.loop_scope,
                    actor_ref=actor_ref,
                    actor_config=StubActorConfig(retry=RetryPolicy()),
                    clock=SystemClock(),
                    active_jobs=deps.active_jobs,
                    enqueuer=enqueuer,
                )

            task_a = asyncio.create_task(_dispatch(row_a))
            await asyncio.wait_for(a_in_flight.wait(), timeout=10)
            # Slot B's entire attempt runs while slot A's statement is in
            # flight on the (unguarded) shared connection - the natural
            # max_concurrency > 1 interleaving, event-driven on both ends.
            outcome_b = await _dispatch(row_b)
            outcome_a = await task_a

            # Per-slot identity: neither slot's actor received the one
            # registered connection, and the two slots did not receive each
            # other's.
            assert conns_seen["fail"] is not loop_conn, (
                "the failing slot's actor was handed the registered LOOP-scope "
                "connection - one object shared across every consumer slot"
            )
            assert conns_seen["healthy"] is not loop_conn, (
                "the healthy slot's actor was handed the registered LOOP-scope "
                "connection - one object shared across every consumer slot"
            )
            assert conns_seen["fail"] is not conns_seen["healthy"], (
                "two concurrent transactional slots resolved the same connection for their actors"
            )

            # The actor's connection is the slot's transaction connection:
            # the consumer opened the transaction before the actor ran, so
            # the injected connection must already be inside it.
            assert entered_in_transaction["fail"] is True, (
                "the actor's injected connection was not inside its slot's "
                "open transaction at actor entry"
            )
            assert entered_in_transaction["healthy"] is True, (
                "the actor's injected connection was not inside its slot's "
                "open transaction at actor entry"
            )

            # No InterfaceError misattribution: the healthy slot's actor must
            # succeed, not burn retry budget on the shared connection's
            # concurrent-operation error.
            assert outcome_b == "succeeded", (
                "the healthy slot's actor failed against its sibling's "
                f"in-flight statement (outcome {outcome_b!r}) - the shared "
                "connection's InterfaceError was misattributed to the actor"
            )
            assert outcome_a in ("scheduled", "failed")

            # The failing slot's own write rolled back with its transaction.
            marker_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
            try:
                marker_count = await marker_conn.fetchval("SELECT count(*) FROM slot_actor_marker")
            finally:
                await marker_conn.close()
            assert marker_count == 0, (
                "the failing slot's actor wrote through its injected connection "
                "outside the slot's transaction - the rollback left the write "
                f"committed ({marker_count} marker rows survive)"
            )

            row_b_after = await backend.get(row_b.id)
            assert row_b_after is not None
            assert row_b_after.status == "succeeded"
    finally:
        await slot_pool.close()
        await loop_conn.close()


async def test_concurrent_slots_commit_their_own_managed_batches(
    clean_jobs_app: JobsApp,
    module_pg_schema: Any,
) -> None:
    """Two concurrent slots each enqueue a managed batch from inside their actor
    body, with both slot transactions open at once. Each batch's row, members and
    finalizer must commit with the slot that enqueued it - once each, stamped
    with that batch's own id and attributed to that slot's job - so a fan-out
    can never be written twice or credited to the sibling slot."""
    backend = clean_jobs_app.backend
    deps = clean_jobs_app.deps
    schema = module_pg_schema.schema_name

    seed_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await seed_actors(seed_conn, schema, actors=["slot_actor"])
    finally:
        await seed_conn.close()

    loop_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    slot_pool = await _open_slot_pool(module_pg_schema.pg_dsn)
    try:
        registry = ProviderRegistry()
        registry.register_value(asyncpg.Connection, Scope.LOOP, loop_conn)

        sub_ref = _make_actor_ref(_sub_actor, name="sub_actor", payload_type=_SubPayload)
        finalizer_ref = _make_actor_ref(
            _sub_actor, name="batch_finalizer", payload_type=_SubPayload
        )
        batches: dict[str, Any] = {}
        slot_jobs: dict[str, UUID] = {}

        # Both slot transactions are open at once, with one batch written
        # inside each: the interleaving max_concurrency > 1 produces.
        first_in_transaction = asyncio.Event()
        second_batch_written = asyncio.Event()
        first_finished = asyncio.Event()

        async def slot_actor(
            payload: _SlotPayload, ctx: JobContext[_SlotPayload]
        ) -> dict[str, object]:
            slot_jobs[payload.role] = ctx.job_id
            if payload.role == "first":
                first_in_transaction.set()
                await asyncio.wait_for(second_batch_written.wait(), timeout=10)
            batches[payload.role] = await ctx.jobs.enqueue_batch(
                [EnqueueItem(actor_ref=sub_ref, payload=_SubPayload()) for _ in range(2)],
                failure_policy=AbortBatchAfter(1),
                finalizer=EnqueueItem(actor_ref=finalizer_ref, payload=_SubPayload()),
            )
            if payload.role == "second":
                second_batch_written.set()
                await asyncio.wait_for(first_finished.wait(), timeout=10)
            else:
                first_finished.set()
            return {"ok": True}

        actor_ref = _make_actor_ref(slot_actor, name="slot_actor", payload_type=_SlotPayload)
        deps.slot_pool = slot_pool

        async with BootstrappedScopes(registry) as scopes:
            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=deps.worker_pool,
                backend=backend,
            )

            for role in ("first", "second"):
                await backend.enqueue(
                    EnqueueArgs(
                        id=new_uuid(),
                        actor="slot_actor",
                        queue="default",
                        payload={"role": role},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=None,
                    )
                )
            claimed = await backend.dispatch_batch(
                _WORKER_ID, ["default"], 2, timedelta(seconds=120)
            )
            assert len(claimed) == 2
            row_first = next(r for r in claimed if r.payload["role"] == "first")
            row_second = next(r for r in claimed if r.payload["role"] == "second")

            def _dispatch(row: Any) -> Any:
                return dispatch_one_job(
                    backend=backend,
                    deps=deps,
                    job=row,
                    worker_id=_WORKER_ID,
                    registry=registry,
                    process_scope=scopes.process_scope,
                    thread_scope=scopes.thread_scope,
                    loop_scope=scopes.loop_scope,
                    actor_ref=actor_ref,
                    actor_config=StubActorConfig(retry=RetryPolicy()),
                    clock=SystemClock(),
                    active_jobs=deps.active_jobs,
                    enqueuer=enqueuer,
                )

            task_first = asyncio.create_task(_dispatch(row_first))
            await asyncio.wait_for(first_in_transaction.wait(), timeout=10)
            outcome_second = await _dispatch(row_second)
            outcome_first = await task_first

            assert outcome_first == "succeeded"
            assert outcome_second == "succeeded"

        count_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            sub_job_count = await _count_actor_rows(count_conn, schema, "sub_actor")
            finalizer_count = await _count_actor_rows(count_conn, schema, "batch_finalizer")
        finally:
            await count_conn.close()

    finally:
        await slot_pool.close()
        await loop_conn.close()

    assert batches["first"].batch_id != batches["second"].batch_id
    assert sub_job_count == 4, (
        "each slot's two members must be written exactly once; "
        f"found {sub_job_count} sub_actor rows for two 2-member batches"
    )
    assert finalizer_count == 2, (
        f"each slot's batch carries its own finalizer; found {finalizer_count}"
    )

    check_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        for role in ("first", "second"):
            batch = batches[role]
            finalizer_handle = batch.finalizer_handle
            assert finalizer_handle is not None
            batch_row = await _batch_row(module_pg_schema.pg_dsn, schema, batch.batch_id)
            assert batch_row is not None, f"slot {role}'s batch row did not commit"
            assert batch_row["expected_size"] == 2
            assert batch_row["finalizer_job_id"] == finalizer_handle.job_id, (
                f"slot {role}'s batch row must name its own finalizer"
            )

            member_ids = [handle.job_id for handle in batch.item_handles[:2]]
            rows = await _rows_for_jobs(check_conn, schema, [*member_ids, finalizer_handle.job_id])
            by_id = {row["id"]: row for row in rows}
            for job_id in [*member_ids, finalizer_handle.job_id]:
                assert job_id in by_id, f"slot {role}'s job {job_id} did not commit with its batch"
            for job_id in member_ids:
                row = by_id[job_id]
                assert row["batch_id"] == str(batch.batch_id), (
                    f"slot {role}'s member carries the wrong batch id: {row['batch_id']!r}"
                )
                assert row["parent_id"] == slot_jobs[role], (
                    "a member was attributed to the other slot's job"
                )
            finalizer_row = by_id[finalizer_handle.job_id]
            assert finalizer_row["has_batch_id"] is False, (
                "the finalizer must stay unstamped or wait_for_batch counts it as its own child"
            )
            assert finalizer_row["parent_id"] == slot_jobs[role]
    finally:
        await check_conn.close()


async def test_snoozing_slot_replays_its_interleaved_scalar_and_managed_batch(
    clean_jobs_app: JobsApp,
    module_pg_schema: Any,
) -> None:
    """A slot that enqueues a scalar, a managed batch and another scalar and
    then snoozes must have all three replayed after its savepoint rollback, in
    call order, and must leave a sibling slot's already-committed batch intact:
    a replay that reordered the batch, lost one of its jobs, or refused the
    sibling's batch row would reroute the snooze as a failure."""
    backend = clean_jobs_app.backend
    deps = clean_jobs_app.deps
    schema = module_pg_schema.schema_name

    seed_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await seed_actors(seed_conn, schema, actors=["slot_actor"])
    finally:
        await seed_conn.close()

    loop_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    slot_pool = await _open_slot_pool(module_pg_schema.pg_dsn)
    try:
        registry = ProviderRegistry()
        registry.register_value(asyncpg.Connection, Scope.LOOP, loop_conn)

        sub_ref = _make_actor_ref(_sub_actor, name="sub_actor", payload_type=_SubPayload)
        finalizer_ref = _make_actor_ref(
            _sub_actor, name="batch_finalizer", payload_type=_SubPayload
        )
        batches: dict[str, Any] = {}
        slot_jobs: dict[str, UUID] = {}
        before: list[UUID] = []
        after: list[UUID] = []
        replay_members: list[UUID] = []
        replay_finalizers: list[UUID] = []

        async def slot_actor(
            payload: _SlotPayload, ctx: JobContext[_SlotPayload]
        ) -> dict[str, object]:
            slot_jobs[payload.role] = ctx.job_id
            if payload.role == "batch":
                batches["batch"] = await ctx.jobs.enqueue_batch(
                    [EnqueueItem(actor_ref=sub_ref, payload=_SubPayload()) for _ in range(2)],
                    failure_policy=AbortBatchAfter(1),
                    finalizer=EnqueueItem(actor_ref=finalizer_ref, payload=_SubPayload()),
                )
                return {"ok": True}
            before.append((await ctx.jobs.enqueue(sub_ref, _SubPayload())).job_id)
            snoozed_batch = await ctx.jobs.enqueue_batch(
                [EnqueueItem(actor_ref=sub_ref, payload=_SubPayload()) for _ in range(2)],
                failure_policy=AbortBatchAfter(1),
                finalizer=EnqueueItem(actor_ref=finalizer_ref, payload=_SubPayload()),
            )
            batches["snooze"] = snoozed_batch
            replay_members.extend(handle.job_id for handle in snoozed_batch.item_handles[:2])
            assert snoozed_batch.finalizer_handle is not None
            replay_finalizers.append(snoozed_batch.finalizer_handle.job_id)
            after.append((await ctx.jobs.enqueue(sub_ref, _SubPayload())).job_id)
            raise Snooze(timedelta(seconds=1))

        actor_ref = _make_actor_ref(slot_actor, name="slot_actor", payload_type=_SlotPayload)
        deps.slot_pool = slot_pool

        async with BootstrappedScopes(registry) as scopes:
            enqueuer = SubJobEnqueuer(
                loop_scope_resolved=scopes.loop_scope.resolved_cache(),
                worker_pool=deps.worker_pool,
                backend=backend,
            )

            for role in ("batch", "snooze"):
                await backend.enqueue(
                    EnqueueArgs(
                        id=new_uuid(),
                        actor="slot_actor",
                        queue="default",
                        payload={"role": role},
                        max_attempts=3,
                        retry_kind="transient",
                        scheduled_at=None,
                    )
                )
            claimed = await backend.dispatch_batch(
                _WORKER_ID, ["default"], 2, timedelta(seconds=120)
            )
            assert len(claimed) == 2
            row_batch = next(r for r in claimed if r.payload["role"] == "batch")
            row_snooze = next(r for r in claimed if r.payload["role"] == "snooze")

            def _dispatch(row: Any) -> Any:
                return dispatch_one_job(
                    backend=backend,
                    deps=deps,
                    job=row,
                    worker_id=_WORKER_ID,
                    registry=registry,
                    process_scope=scopes.process_scope,
                    thread_scope=scopes.thread_scope,
                    loop_scope=scopes.loop_scope,
                    actor_ref=actor_ref,
                    actor_config=StubActorConfig(retry=RetryPolicy()),
                    clock=SystemClock(),
                    active_jobs=deps.active_jobs,
                    enqueuer=enqueuer,
                )

            # The sibling's batch is committed before the snooze lands.
            outcome_batch = await _dispatch(row_batch)
            outcome_snooze = await _dispatch(row_snooze)

            assert outcome_batch == "succeeded"
            assert outcome_snooze == "scheduled", (
                "the snoozing slot's outcome was hijacked - a replay failure "
                f"from a sibling's committed work (outcome {outcome_snooze!r})"
            )

        check_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            sub_job_count = await _count_actor_rows(check_conn, schema, "sub_actor")
            finalizer_count = await _count_actor_rows(check_conn, schema, "batch_finalizer")
            replayed = await _rows_for_jobs(
                check_conn,
                schema,
                [*before, *after, *replay_members, *replay_finalizers],
            )
        finally:
            await check_conn.close()
    finally:
        await slot_pool.close()
        await loop_conn.close()

    # The sibling's two members, the snoozing slot's two replayed members and
    # its two replayed scalars.
    assert sub_job_count == 6, (
        f"expected six sub_actor rows (two batches' members plus two scalars), found {sub_job_count}"
    )
    assert finalizer_count == 2, f"each batch's finalizer must exist once, found {finalizer_count}"

    by_id = {row["id"]: row for row in replayed}
    for job_id in (*before, *after, *replay_members, *replay_finalizers):
        assert job_id in by_id, f"snoozing slot's job {job_id} was not replayed"
        assert by_id[job_id]["parent_id"] == slot_jobs["snooze"], (
            "a replayed job was attributed to the sibling slot"
        )

    snoozed_batch_row = await _batch_row(
        module_pg_schema.pg_dsn, schema, batches["snooze"].batch_id
    )
    assert snoozed_batch_row is not None
    assert snoozed_batch_row["expected_size"] == 2
    assert snoozed_batch_row["finalizer_job_id"] == replay_finalizers[0]
    sibling_batch_row = await _batch_row(module_pg_schema.pg_dsn, schema, batches["batch"].batch_id)
    assert sibling_batch_row is not None
    assert sibling_batch_row["finalizer_job_id"] == batches["batch"].finalizer_handle.job_id

    # Call order, read off the rows' server-side transaction timestamps. Each
    # replayed operation commits separately, so the batch sits between the scalars.
    batch_writes = [by_id[job_id]["created_at"] for job_id in (*replay_members, *replay_finalizers)]
    assert by_id[before[0]]["created_at"] < min(batch_writes), (
        "the managed batch was replayed before the scalar the actor enqueued before it"
    )
    assert max(batch_writes) < by_id[after[0]]["created_at"], (
        "the managed batch was replayed after the scalar the actor enqueued after it"
    )
