"""Integration tests (real Postgres) for actor_config values producers read.

The stored row carries two families this tier proves end to end:

* **Operator-owned capacity** (``max_pending``). The unit tier
  (test_actor_capacity_cache.py) pins resolution and cache mechanics against
  InMemoryBackend; here ``sync_actor_config`` seeds the row,
  ``set_actor_config_capacity`` is the operator's out-of-band write (exactly
  what ``taskq actor-config set`` issues), and a ``JobsClient`` over a real
  ``PostgresBackend`` enforces the stored value - with no worker restart and
  no client recreation. Mirrors
  test_dispatch_pg.py::test_live_capacity_change_takes_effect_without_restart,
  which proves the same property for ``max_concurrent`` on the dispatch side.
* **Worker-synced actor defaults** (``default_priority``, ``actor_tags``).
  The assembled lifecycle: a real ``@actor(...)`` declaration syncs through
  ``sync_actor_config`` into the row, a producer ``TaskQ`` loaded through the
  real ``TASKQ_ACTOR_DEFAULTS`` settings path stamps the stored values on
  every enqueue arm (single, batch, streaming, managed-batch finalizer, fast,
  and a worker sub-job), and the declaration alone does so under ``literal``.
"""

import asyncio
import time
from dataclasses import replace
from datetime import UTC, datetime

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import TaskQ
from taskq.actor import ActorRef, actor
from taskq.actor_config import ActorConfig, actor_config_from_ref
from taskq.actor_config_ops import move_actor_queue, set_actor_config_capacity
from taskq.backend._protocol import JobFilter, JobRow
from taskq.batch import EnqueueItem
from taskq.client import JobsClient
from taskq.client._enqueuer import SubJobEnqueuer, parent_tags
from taskq.exceptions import MaxPendingExceededError
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker.startup import sync_actor_config

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


class _Payload(BaseModel):
    value: int


@actor(name="live_mp_capped", max_pending=100)
async def _live_mp_capped(payload: _Payload) -> None: ...


@actor(name="live_mp_uncapped")
async def _live_mp_uncapped(payload: _Payload) -> None: ...


@actor(name="live_mp_revert", max_pending=2)
async def _live_mp_revert(payload: _Payload) -> None: ...


@actor(name="boot_defaults_actor", queue="defaults_queue", priority=2, tags=["declared", "billing"])
async def _boot_defaults_actor(payload: _Payload) -> None: ...


@actor(name="producer_defaults_actor", queue="defaults_queue", priority=1, tags=["declared"])
async def _producer_defaults_actor(payload: _Payload) -> None: ...


@actor(
    name="producer_finalizer_actor",
    queue="defaults_queue",
    priority=3,
    tags=["declared-finalizer"],
)
async def _producer_finalizer_actor(payload: _Payload) -> None: ...


def _configs(*configs: ActorConfig) -> list[ActorConfig]:
    return list(configs)


def _taskq_settings(jobs_app: JobsApp, *, actor_defaults: str) -> dict[str, str]:
    """The producer's real settings path: ``TaskQ(settings={...})``."""
    settings = jobs_app.deps.settings
    return {
        "pg_dsn": str(settings.pg_dsn),
        "schema_name": settings.schema_name,
        "actor_defaults": actor_defaults,
    }


async def _actor_jobs(jobs_app: JobsApp, ref: ActorRef[_Payload, None]) -> list[JobRow]:
    return await jobs_app.backend.list_jobs(JobFilter(actor=ref.name))


async def _stored_producer_enqueue(
    jobs_app: JobsApp, ref: ActorRef[_Payload, None]
) -> tuple[int, tuple[str, ...]]:
    """One single enqueue through a cold, stored-mode producer; return the row's
    ``(priority, tags)``.

    A fresh ``TaskQ`` per call is the point: its capacity snapshot starts cold,
    so it reads the row this boot just wrote instead of a previous phase's
    still-cached values.
    """
    async with TaskQ(
        settings=_taskq_settings(jobs_app, actor_defaults="stored"), enable_redis=False
    ) as producer:
        handle = await producer.enqueue(ref, _Payload(value=1))
    row = await jobs_app.backend.get(handle.job_id)
    assert row is not None
    return row.priority, row.tags


async def _sync(jobs_app: JobsApp, configs: list[ActorConfig]) -> None:
    async with jobs_app.deps.dispatcher_pool.acquire() as conn:
        await sync_actor_config(
            conn,  # type: ignore[arg-type] # Why: PoolConnectionProxy is a transparent proxy delegating to the real Connection; asyncpg's public API accepts it interchangeably
            configs,
            force=False,
            schema=jobs_app.deps.settings.schema_name,
        )


async def _set_max_pending(jobs_app: JobsApp, actor_name: str, value: int | None) -> None:
    async with jobs_app.deps.dispatcher_pool.acquire() as conn:
        await set_actor_config_capacity(
            conn,  # type: ignore[arg-type] # Why: see _sync
            actor_name,
            max_pending=value,
            schema=jobs_app.deps.settings.schema_name,
        )


async def test_live_max_pending_change_takes_effect_without_restart(
    jobs_app: JobsApp,
) -> None:
    """Stored max_pending=2 beats the literal 100 on the very next enqueue
    after the operator's out-of-band UPDATE - no sync re-run, no restart,
    no client recreation (ttl=0 disables snapshot reuse)."""
    await _sync(
        jobs_app,
        _configs(
            ActorConfig(
                actor="live_mp_capped", max_concurrent=None, max_pending=100, queue="default"
            )
        ),
    )
    client = JobsClient(jobs_app.backend, capacity_cache_ttl=0.0)

    await client.enqueue(_live_mp_capped, _Payload(value=1))

    await _set_max_pending(jobs_app, "live_mp_capped", 2)

    await client.enqueue(_live_mp_capped, _Payload(value=2))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(_live_mp_capped, _Payload(value=3))


async def test_live_max_pending_change_visible_after_invalidation(
    jobs_app: JobsApp,
) -> None:
    """Default-TTL client: the operator's change is picked up after
    explicit invalidation - the mechanism standing in for TTL expiry."""
    await _sync(
        jobs_app,
        _configs(
            ActorConfig(
                actor="live_mp_capped", max_concurrent=None, max_pending=100, queue="default"
            )
        ),
    )
    client = JobsClient(jobs_app.backend)

    await client.enqueue(_live_mp_capped, _Payload(value=1))
    await _set_max_pending(jobs_app, "live_mp_capped", 2)
    client.invalidate_actor_capacity_cache()

    await client.enqueue(_live_mp_capped, _Payload(value=2))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(_live_mp_capped, _Payload(value=3))


async def test_operator_can_cap_actor_with_no_literal_pg(
    jobs_app: JobsApp,
) -> None:
    """An actor declared without max_pending is capped live: the stored
    row starts NULL (seeded from the None literal), the operator sets 1,
    and the next enqueue beyond the cap raises."""
    await _sync(
        jobs_app,
        _configs(ActorConfig(actor="live_mp_uncapped", max_concurrent=None, queue="default")),
    )
    client = JobsClient(jobs_app.backend, capacity_cache_ttl=0.0)

    # NULL stored value → no limit, matching the missing literal.
    await client.enqueue(_live_mp_uncapped, _Payload(value=1))
    await client.enqueue(_live_mp_uncapped, _Payload(value=2))

    await _set_max_pending(jobs_app, "live_mp_uncapped", 3)

    await client.enqueue(_live_mp_uncapped, _Payload(value=3))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(_live_mp_uncapped, _Payload(value=4))


async def test_cleared_override_reverts_to_literal_pg(
    jobs_app: JobsApp,
) -> None:
    """`set --clear-max-pending` (stored NULL) reverts enforcement to the
    @actor literal - it does not make the actor unlimited."""
    await _sync(
        jobs_app,
        _configs(
            ActorConfig(actor="live_mp_revert", max_concurrent=None, max_pending=2, queue="default")
        ),
    )
    client = JobsClient(jobs_app.backend, capacity_cache_ttl=0.0)

    # Operator raises the cap to 5: four enqueues fit.
    await _set_max_pending(jobs_app, "live_mp_revert", 5)
    for i in range(4):
        await client.enqueue(_live_mp_revert, _Payload(value=i))

    # Operator clears the override: literal 2 is authoritative again and
    # the queue (4 deep) is over it.
    await _set_max_pending(jobs_app, "live_mp_revert", None)
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(_live_mp_revert, _Payload(value=99))


async def test_two_clients_enforce_the_same_stored_limit_pg(
    jobs_app: JobsApp,
) -> None:
    """Multi-process agreement: two independent clients (two 'processes')
    read the same actor_config row - a job enqueued through one counts
    against the other's enforcement."""
    await _sync(
        jobs_app,
        _configs(
            ActorConfig(actor="live_mp_capped", max_concurrent=None, max_pending=2, queue="default")
        ),
    )
    client_a = JobsClient(jobs_app.backend, capacity_cache_ttl=0.0)
    client_b = JobsClient(jobs_app.backend, capacity_cache_ttl=0.0)

    await client_a.enqueue(_live_mp_capped, _Payload(value=1))
    await client_b.enqueue(_live_mp_capped, _Payload(value=2))
    with pytest.raises(MaxPendingExceededError):
        await client_b.enqueue(_live_mp_capped, _Payload(value=3))


async def test_concurrent_set_writers_on_disjoint_fields_both_land(
    jobs_app: JobsApp,
) -> None:
    """CASE-WHEN conditional update audit: two concurrent UPDATEs of the
    same row touching DISJOINT fields must not lose either write. Postgres
    serializes them on the row lock and the second CASE re-reads the
    first's committed values, so both changes compose."""
    await _sync(
        jobs_app,
        _configs(
            ActorConfig(
                actor="live_mp_capped",
                max_concurrent=1,
                max_pending=1,
                result_ttl=1.0,
                queue="default",
            )
        ),
    )
    schema = jobs_app.deps.settings.schema_name

    async def _set(field: str, value: object) -> None:
        async with jobs_app.deps.dispatcher_pool.acquire() as conn:
            kwargs: dict[str, object] = {field: value}
            await set_actor_config_capacity(
                conn,  # type: ignore[arg-type] # Why: see _sync
                "live_mp_capped",
                schema=schema,
                **kwargs,  # type: ignore[arg-type] # Why: kwargs narrowed by the caller pairs below
            )

    await asyncio.gather(
        _set("max_concurrent", 10),
        _set("max_pending", 20),
        _set("result_ttl", 30.0),
    )

    async with jobs_app.deps.dispatcher_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT max_concurrent, max_pending, result_ttl FROM "{schema}".actor_config '
            "WHERE actor = $1",
            "live_mp_capped",
        )
    assert row is not None
    assert (row["max_concurrent"], row["max_pending"], row["result_ttl"]) == (10, 20, 30.0), (
        f"concurrent disjoint-field updates lost a write: {dict(row)}"
    )


async def test_worker_boot_converges_actor_defaults_and_producers_follow(
    jobs_app: JobsApp,
    structlog_capture: list[dict[str, object]],
) -> None:
    """The lifecycle from declaration to enqueued row: boot sync, then a code
    change converging the stored defaults and reaching a producer, then a
    synthetic carrier leaving the converged values in place."""
    await _sync(jobs_app, _configs(actor_config_from_ref(_boot_defaults_actor)))
    assert await _stored_producer_enqueue(jobs_app, _boot_defaults_actor) == (
        2,
        ("declared", "billing"),
    ), "the first boot backfills the declaration into an unsynced row"

    structlog_capture.clear()
    converged = replace(
        actor_config_from_ref(_boot_defaults_actor),
        default_priority=7,
        actor_tags=("tenant:acme", "billing"),
    )
    await _sync(jobs_app, _configs(converged))

    changes = [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]
    assert {event["field"] for event in changes} == {"default_priority", "actor_tags"}, (
        f"a changed declaration must be visible on boot, got {changes!r}"
    )
    assert await _stored_producer_enqueue(jobs_app, _boot_defaults_actor) == (
        7,
        ("tenant:acme", "billing"),
    ), "a synced code change reaches the producer's next snapshot refresh"

    # A synthetic workflow sub-job carrier declares neither default; the
    # boot's COALESCE preserves what the declaration last wrote.
    await _sync(
        jobs_app,
        _configs(replace(converged, default_priority=None, actor_tags=None)),
    )
    snapshot = (await jobs_app.backend.get_actor_snapshots())[_boot_defaults_actor.name]
    assert (snapshot.default_priority, snapshot.actor_tags) == (7, ("tenant:acme", "billing"))
    assert await _stored_producer_enqueue(jobs_app, _boot_defaults_actor) == (
        7,
        ("tenant:acme", "billing"),
    ), "an undeclared carrier must not erase the stored defaults producers read"


async def test_stored_mode_reaches_every_producer_enqueue_path(jobs_app: JobsApp) -> None:
    """One synced row feeds all six producer arms: single, batch, streaming
    batch, managed-batch finalizer, fast batch, and a worker sub-job.

    The declarations here are deliberately stale (priority 1 and 3, their own
    tags): every assertion below can only pass if the stored values win.
    """
    await _sync(
        jobs_app,
        _configs(
            replace(
                actor_config_from_ref(_producer_defaults_actor),
                default_priority=5,
                actor_tags=("tenant:acme", "billing"),
            ),
            replace(
                actor_config_from_ref(_producer_finalizer_actor),
                default_priority=8,
                actor_tags=("finalize",),
            ),
        ),
    )

    async with TaskQ(
        settings=_taskq_settings(jobs_app, actor_defaults="stored"), enable_redis=False
    ) as producer:
        await producer.enqueue(_producer_defaults_actor, _Payload(value=1))
        await producer.enqueue_batch(
            [
                EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=2)),
                EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=3)),
            ]
        )
        await producer.enqueue_batch_streaming(
            [
                EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=4)),
                EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=5)),
            ]
        )
        await producer.enqueue_batch(
            [EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=6))],
            finalizer=EnqueueItem(actor_ref=_producer_finalizer_actor, payload=_Payload(value=7)),
        )
        assert (
            await producer.enqueue_batch_fast(
                [
                    EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=8)),
                    EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=9)),
                ]
            )
            == 2
        )
        await producer.enqueue_batch_streaming(
            [EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=10))],
            finalizer=EnqueueItem(actor_ref=_producer_finalizer_actor, payload=_Payload(value=11)),
        )

    sub_jobs = SubJobEnqueuer(
        None,
        jobs_app.deps.dispatcher_pool,
        jobs_app.backend,
        actor_defaults="stored",
    )
    with parent_tags(("parent-only", "billing")):
        await sub_jobs.enqueue(_producer_defaults_actor, _Payload(value=12), tags=["call-level"])
    await sub_jobs.enqueue_batch(
        [
            EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=13)),
            EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=14)),
        ]
    )

    producer_rows = await _actor_jobs(jobs_app, _producer_defaults_actor)
    assert len(producer_rows) == 12, (
        "1 single + 2 batch + 2 plain-streaming + 1 managed batch + 2 fast "
        "+ 1 atomic-streaming + 1 sub-job + 2 sub-job batch"
    )
    assert {(row.priority, row.tags) for row in producer_rows} == {
        (5, ("tenant:acme", "billing")),
        (5, ("tenant:acme", "billing", "parent-only", "call-level")),
    }, "every arm stamps the stored priority and tags; the sub-job adds its parent and call tags"

    finalizer_rows = await _actor_jobs(jobs_app, _producer_finalizer_actor)
    assert len(finalizer_rows) == 2, "the materialized and streaming managed batches each finalize"
    assert {(row.priority, row.tags) for row in finalizer_rows} == {(8, ("finalize",))}, (
        "both managed batches' finalizers carry their own stored defaults"
    )


async def test_literal_mode_producer_arms_keep_the_declaration(jobs_app: JobsApp) -> None:
    """The default mode end to end: with the same synced row, producers stamp
    the ``@actor(...)`` declaration rather than the stored values."""
    await _sync(
        jobs_app,
        _configs(
            replace(
                actor_config_from_ref(_producer_defaults_actor),
                default_priority=5,
                actor_tags=("tenant:acme", "billing"),
            )
        ),
    )

    async with TaskQ(
        settings=_taskq_settings(jobs_app, actor_defaults="literal"), enable_redis=False
    ) as producer:
        await producer.enqueue(_producer_defaults_actor, _Payload(value=1))
        await producer.enqueue_batch(
            [
                EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=2)),
                EnqueueItem(actor_ref=_producer_defaults_actor, payload=_Payload(value=3)),
            ]
        )

    rows = await _actor_jobs(jobs_app, _producer_defaults_actor)
    assert [(row.priority, row.tags) for row in rows] == [(1, ("declared",))] * 3


async def test_get_actor_snapshots_pg_matches_in_memory(
    jobs_app: JobsApp,
) -> None:
    """The folded snapshot read matches semantically across PostgreSQL and
    InMemoryBackend on synced, unsynced (NULL), zero-priority, empty-tags, and
    tagged actors, preserving tag order and turning SQL NULL into None."""
    configs = _configs(
        ActorConfig(
            actor="snap_synced",
            max_concurrent=None,
            max_pending=7,
            queue="default",
            default_priority=5,
            actor_tags=("tenant:acme", "ci"),
        ),
        ActorConfig(actor="snap_unsynced", max_concurrent=None, queue="default"),
        ActorConfig(
            actor="snap_zero",
            max_concurrent=None,
            max_pending=0,
            queue="priority",
            default_priority=0,
            actor_tags=(),
        ),
        ActorConfig(
            actor="snap_ordered",
            max_concurrent=None,
            queue="alpha",
            default_priority=2,
            actor_tags=("zeta", "alpha", "zeta"),
        ),
    )
    await _sync(jobs_app, configs)

    memory = InMemoryBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))
    memory.register_actor_configs(configs)

    expected_actors = {
        "snap_synced",
        "snap_unsynced",
        "snap_zero",
        "snap_ordered",
    }
    pg_snapshots = {
        actor: snapshot
        for actor, snapshot in (await jobs_app.backend.get_actor_snapshots()).items()
        if actor in expected_actors
    }
    memory_snapshots = await memory.get_actor_snapshots()

    assert pg_snapshots == memory_snapshots
    assert set(pg_snapshots) == expected_actors
    assert pg_snapshots["snap_zero"].default_priority == 0
    assert pg_snapshots["snap_zero"].actor_tags == ()
    assert pg_snapshots["snap_unsynced"].max_pending is None
    assert pg_snapshots["snap_unsynced"].default_priority is None
    assert pg_snapshots["snap_unsynced"].actor_tags is None
    assert pg_snapshots["snap_synced"].actor_tags == ("tenant:acme", "ci")
    assert pg_snapshots["snap_ordered"].actor_tags == ("zeta", "alpha")


async def test_resolve_actor_queue_uses_stored_assignment_and_follows_move_queue(
    jobs_app: JobsApp,
) -> None:
    """Real PostgreSQL: stored assignment wins, a move converges after the
    snapshot refreshes, and an unregistered actor keeps its declared queue."""
    await _sync(
        jobs_app,
        _configs(replace(actor_config_from_ref(_producer_defaults_actor), queue="queue_one")),
    )
    client = JobsClient(jobs_app.backend, capacity_cache_ttl=0.0)

    assert await client.resolve_actor_queue(_producer_defaults_actor) == "queue_one"

    async with jobs_app.deps.dispatcher_pool.acquire() as conn:
        await move_actor_queue(
            conn,  # type: ignore[arg-type] # Why: PoolConnectionProxy delegates to the real Connection; asyncpg accepts it interchangeably.
            _producer_defaults_actor.name,
            "queue_two",
            schema=jobs_app.deps.settings.schema_name,
        )
    assert await client.resolve_actor_queue(_producer_defaults_actor) == "queue_two"
    assert await client.resolve_actor_queue(_live_mp_uncapped) == _live_mp_uncapped.queue


async def test_taskq_enqueue_with_acquire_timeout_succeeds_on_one_connection_pool(
    jobs_app: JobsApp,
) -> None:
    """A one-connection pool with a stale capacity cache must not deadlock: the
    cache refresh and the enqueue run sequentially through pool checkouts."""
    settings = jobs_app.deps.settings
    await _sync(
        jobs_app,
        _configs(ActorConfig(actor=_live_mp_uncapped.name, max_concurrent=None, queue="default")),
    )
    small_pool = await asyncpg.create_pool(str(settings.pg_dsn), min_size=1, max_size=1)
    try:
        async with TaskQ(
            pool=small_pool, schema=settings.schema_name, enable_redis=False
        ) as producer:
            first = await producer.enqueue(
                _live_mp_uncapped, _Payload(value=1), acquire_timeout=2.0
            )
            producer._require_open().invalidate_actor_capacity_cache()  # pyright: ignore[reportPrivateUsage]  # Why: forces the stale-cache refresh on the next enqueue to exercise the one-connection pool path.
            second = await producer.enqueue(
                _live_mp_uncapped, _Payload(value=2), acquire_timeout=2.0
            )

        assert second.job_id != first.job_id
        rows = await _actor_jobs(jobs_app, _live_mp_uncapped)
        assert len(rows) == 2
    finally:
        await small_pool.close()


async def test_taskq_enqueue_times_out_before_sql_when_pool_is_saturated(
    jobs_app: JobsApp,
) -> None:
    """A saturated pool times out at the caller's acquire_timeout before SQL
    runs and writes no new jobs row."""
    settings = jobs_app.deps.settings
    await _sync(
        jobs_app,
        _configs(ActorConfig(actor=_live_mp_uncapped.name, max_concurrent=None, queue="default")),
    )
    small_pool = await asyncpg.create_pool(str(settings.pg_dsn), min_size=1, max_size=1)
    try:
        async with TaskQ(
            pool=small_pool, schema=settings.schema_name, enable_redis=False
        ) as producer:
            await producer.enqueue(_live_mp_uncapped, _Payload(value=1), acquire_timeout=2.0)
            before = len(await _actor_jobs(jobs_app, _live_mp_uncapped))

            async with small_pool.acquire():
                started = time.monotonic()
                with pytest.raises(TimeoutError):
                    await producer.enqueue(
                        _live_mp_uncapped, _Payload(value=2), acquire_timeout=0.05
                    )
                elapsed = time.monotonic() - started

            after = len(await _actor_jobs(jobs_app, _live_mp_uncapped))

        assert elapsed < 1.0
        assert before == 1
        assert after == before
    finally:
        await small_pool.close()


async def test_taskq_enqueue_timeout_bounds_cold_capacity_refresh_checkout(
    jobs_app: JobsApp,
) -> None:
    """A cold client's first enqueue honors its checkout bound before any SQL
    and writes nothing when the only pooled connection is already checked out."""
    settings = jobs_app.deps.settings
    await _sync(
        jobs_app,
        _configs(ActorConfig(actor=_live_mp_uncapped.name, max_concurrent=None, queue="default")),
    )
    small_pool = await asyncpg.create_pool(str(settings.pg_dsn), min_size=1, max_size=1)
    try:
        async with TaskQ(
            pool=small_pool, schema=settings.schema_name, enable_redis=False
        ) as producer:
            before = len(await _actor_jobs(jobs_app, _live_mp_uncapped))

            async with small_pool.acquire():
                started = time.monotonic()
                with pytest.raises(TimeoutError):
                    await producer.enqueue(
                        _live_mp_uncapped, _Payload(value=1), acquire_timeout=0.05
                    )
                elapsed = time.monotonic() - started

            after = len(await _actor_jobs(jobs_app, _live_mp_uncapped))

        assert elapsed < 1.0
        assert after == before
    finally:
        await small_pool.close()
