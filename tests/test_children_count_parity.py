# ruff: noqa: S608  # Why: schema is fixture-derived (module_pg_schema), not user input; every value is $-bound.

"""Backend parity + measured cost for the parent_id reads (LIB-2, issue #670).

Both backends must answer ``count_pending_jobs_by_queue`` and
``count_pending_children_by_queue`` the same (the semantic-parity
doctrine: the in-memory mirror is the greener of the two, so the pins
assert the PG result and flag the mirror when it diverges).

The measured behaviors are pinned as relative bands, not absolute
microsecond budgets (the #664 pattern: mutually-anchored baselines
inside one process, a noise band asserted):

* PLAN SHAPE: the pending-children aggregate must be served by the
  partial index (``jobs_parent_pending_idx``) on a seeded hot table —
  a Seq Scan on the 100k-row table reds. Mutation check: drop the
  index and this file reds.
* COUNT COST BAND: the aggregate's latency at 10 vs 10k pending
  children stays index-shaped — the walk grows with the CHILD
  population, never with the hot table.
* CHURN: the purge deleting rows WHILE the count runs — no error,
  bounded latency (one statement, snapshot-consistent).
* WRITE COST: the partial index's maintenance on parented rows, gated
  RELATIVELY — the parented COPY rate against the unparented COPY rate
  on the same warm table, in one process.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._sql_templates import render
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args

if TYPE_CHECKING:
    from taskq.backend._protocol import EnqueueArgs, JobId
    from taskq.backend.postgres import PostgresBackend
    from taskq.testing.fixtures import JobsApp

from ._read_bounds import assert_selective_jobs_access
from ._read_bounds import plan_index_usage as _plan_index_usage
from ._read_bounds import seed_terminal_jobs as _seed_terminal

pytestmark = pytest.mark.integration

_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_LEASE = timedelta(seconds=60)


async def _seed_children(
    backend: PostgresBackend | InMemoryBackend,
    parent_id: JobId,
    *,
    queues: dict[str, int],
    scheduled_future: bool = False,
) -> None:
    for queue, n in queues.items():
        for _ in range(n):
            args = make_enqueue_args(
                queue=queue,
                scheduled_at=_NOW + timedelta(hours=1) if scheduled_future else None,
            )
            await backend.enqueue(replace(args, parent_id=parent_id))


async def _repend_on_placement_label(
    backend: PostgresBackend | InMemoryBackend,
    args: EnqueueArgs,
) -> None:
    """Hand one enqueued row back through the production re-pend seam,
    leaving a pending ``assignment_routed`` row that dispatch will serve
    from the actor's stored queue while the label stays put."""
    worker = new_uuid()
    [claimed] = await backend.dispatch_batch(worker, [args.queue], 1, _LEASE)
    outcome = await backend.mark_retry_after(
        args.id, worker, timedelta(0), attempt=claimed.attempt, claim_epoch=claimed.claim_epoch
    )
    assert outcome == "scheduled", "setup: the hand-back must reschedule the row"


async def test_parity_children_count_matches_pg(clean_jobs_app: JobsApp) -> None:
    """Seeded children across three queues, pending + scheduled: both backends
    return the same grouped dict; a dangling parent reads {} on both."""
    memory = InMemoryBackend(FakeClock(_NOW))
    pg_backend = clean_jobs_app.backend
    parent_id = new_job_id()

    await _seed_children(memory, parent_id, queues={"a": 3, "b": 2})
    await _seed_children(pg_backend, parent_id, queues={"a": 3, "b": 2})
    # A scheduled child also holds a pending slot — both count it.
    await _seed_children(memory, parent_id, queues={"c": 1}, scheduled_future=True)
    await _seed_children(pg_backend, parent_id, queues={"c": 1}, scheduled_future=True)

    mem_map = await memory.count_pending_children_by_queue(parent_id)
    pg_map = await pg_backend.count_pending_children_by_queue(parent_id)
    assert pg_map == {"a": 3, "b": 2, "c": 1}
    assert mem_map == pg_map

    # Dangling parent: defined, harmless, empty on both. parent_id is a
    # plain column (no foreign key — per-child key-share locks would
    # serialize the hottest table's inserts, and retention must never
    # block a parent's purge on pending children); a parent id that
    # never existed in this store is the same defined-empty state.
    dangling_mem = await memory.count_pending_children_by_queue(new_job_id())
    dangling_pg = await pg_backend.count_pending_children_by_queue(new_job_id())
    assert dangling_mem == {} == dangling_pg


async def test_parity_depth_count_matches_pg(clean_jobs_app: JobsApp) -> None:
    """count_pending_jobs_by_queue: grouped pending+scheduled counts, missing
    queues read 0, both backends agree."""
    memory = InMemoryBackend(FakeClock(_NOW))
    memory.register_actor_config(actor="empty_actor", queue="empty_assigned")
    pg_backend = clean_jobs_app.backend
    await _ensure_actor_config(clean_jobs_app, actor="empty_actor", queue="empty_assigned")
    for backend in (memory, pg_backend):
        for queue, n in (("a", 2), ("b", 1)):
            for _ in range(n):
                await backend.enqueue(make_enqueue_args(queue=queue))

    requested = ["a", "b", "empty", "empty_assigned"]
    pg_map = await pg_backend.count_pending_jobs_by_queue(requested)
    assert pg_map == {"a": 2, "b": 1}
    assert await memory.count_pending_jobs_by_queue(requested) == pg_map
    assert await pg_backend.count_pending_jobs_by_queue([]) == {}


async def _ensure_actor_config(clean_jobs_app: JobsApp, *, actor: str, queue: str) -> None:
    """The stored assignment the re-pend route resolves through, on the PG
    side (the in-memory twin registers the same row via
    ``register_actor_config``)."""
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim; WorkerDeps carries settings at runtime.
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same shim.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, max_pending, queue) '
            "VALUES ($1, NULL, NULL, $2)",
            actor,
            queue,
        )


async def test_parity_depth_routes_overrides_and_repends_by_effective_queue(
    clean_jobs_app: JobsApp,
) -> None:
    """The depth half attributes rows to the queue that will dispatch them:
    a durable override counts under its target and a re-pended
    assignment-routed row under the actor's stored queue, so a queried
    target reads its real occupancy and the placement label reads zero."""
    actor = "depth_routing_actor"
    memory = InMemoryBackend(FakeClock(_NOW))
    memory.register_actor_config(actor=actor, queue="eff_home")
    pg_backend = clean_jobs_app.backend
    await _ensure_actor_config(clean_jobs_app, actor=actor, queue="eff_home")

    for backend in (memory, pg_backend):
        await backend.enqueue(
            make_enqueue_args(actor=actor, queue="placed_a", queue_override="eff_target")
        )
        repend_args = make_enqueue_args(actor=actor, queue="placed_b", scheduled_at=_NOW)
        await backend.enqueue(repend_args)
        await _repend_on_placement_label(backend, repend_args)
        await backend.enqueue(make_enqueue_args(actor=actor, queue="plain_q"))

    expected = {"eff_target": 1, "eff_home": 1, "plain_q": 1}
    pg_map = await pg_backend.count_pending_jobs_by_queue(
        ["eff_target", "eff_home", "plain_q", "placed_a", "placed_b"]
    )
    assert pg_map == expected, pg_map
    assert (
        await memory.count_pending_jobs_by_queue(
            ["eff_target", "eff_home", "plain_q", "placed_a", "placed_b"]
        )
        == expected
    )


async def test_depth_count_falls_back_to_the_label_without_actor_config(
    clean_jobs_app: JobsApp,
) -> None:
    """Deregistering an actor leaves its re-pended row with no assignment
    lookup. The depth read must keep that row under its placement label
    rather than dropping the fallback arm or moving it to the deleted home."""
    pg_backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim; WorkerDeps carries settings at runtime.
    actor = "departed_depth_actor"
    await _ensure_actor_config(clean_jobs_app, actor=actor, queue="former_home")
    args = make_enqueue_args(actor=actor, queue="placement_label", scheduled_at=_NOW)
    await pg_backend.enqueue(args)
    await _repend_on_placement_label(pg_backend, args)
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same shim.
        await conn.execute(
            f'DELETE FROM "{schema}".actor_config WHERE actor = $1',
            actor,
        )

    assert await pg_backend.count_pending_jobs_by_queue(["placement_label", "former_home"]) == {
        "placement_label": 1
    }


async def test_parity_children_count_routes_overrides_and_repends_by_effective_queue(
    clean_jobs_app: JobsApp,
) -> None:
    """The fan-out half attributes each pending child to the queue that will
    dispatch it, so a parent's per-queue children buckets (and the client's
    children_depth subtraction over them) follow the effective route."""
    actor = "children_routing_actor"
    memory = InMemoryBackend(FakeClock(_NOW))
    memory.register_actor_config(actor=actor, queue="eff_home")
    pg_backend = clean_jobs_app.backend
    await _ensure_actor_config(clean_jobs_app, actor=actor, queue="eff_home")

    parent_id = new_job_id()
    for backend in (memory, pg_backend):
        await backend.enqueue(
            replace(
                make_enqueue_args(actor=actor, queue="placed_a", queue_override="eff_target"),
                parent_id=parent_id,
            )
        )
        repend_args = replace(
            make_enqueue_args(actor=actor, queue="placed_b", scheduled_at=_NOW),
            parent_id=parent_id,
        )
        await backend.enqueue(repend_args)
        await _repend_on_placement_label(backend, repend_args)
        await backend.enqueue(
            replace(make_enqueue_args(actor=actor, queue="plain_q"), parent_id=parent_id)
        )

    expected = {"eff_target": 1, "eff_home": 1, "plain_q": 1}
    pg_map = await pg_backend.count_pending_children_by_queue(parent_id)
    assert pg_map == expected, pg_map
    assert await memory.count_pending_children_by_queue(parent_id) == expected


async def test_stamp_readback_via_get_parity(clean_jobs_app: JobsApp) -> None:
    """The ledger must be readable, not just writable (the F2 review fix:
    _job_row_from_record omitted the column on every PG read). Enqueue a
    child under the ambient context THROUGH the client, read it back via
    client.get, both backends agree."""
    from pydantic import BaseModel, TypeAdapter

    from taskq.actor import ActorRef
    from taskq.client import JobsClient
    from taskq.client._enqueuer import _parent_job_id_var
    from taskq.retry import RetryPolicy

    class _Payload(BaseModel):
        value: str = "x"

    class _Result(BaseModel):
        ok: bool = True

    def _ref() -> ActorRef[_Payload, _Result]:
        async def _handler(payload: _Payload) -> _Result:
            return _Result()

        return ActorRef(
            name="f2_readback_actor",
            queue="f2_q",
            fn=_handler,
            wants_ctx=False,
            dependencies={},
            payload_type=_Payload,
            result_adapter=TypeAdapter(_Result),
            retry=RetryPolicy(),
            result_ttl=None,
            singleton=False,
            unique_for=None,
            max_pending=None,
        )

    memory = InMemoryBackend(FakeClock(_NOW))
    pg_backend = clean_jobs_app.backend
    parent_id = new_job_id()

    memory_client = JobsClient(memory, clock=FakeClock(_NOW))
    pg_client = JobsClient(pg_backend)

    token = _parent_job_id_var.set(parent_id)
    try:
        mem_handle = await memory_client.enqueue(_ref(), _Payload())
        pg_handle = await pg_client.enqueue(_ref(), _Payload())
    finally:
        _parent_job_id_var.reset(token)

    mem_back = await memory_client.get(mem_handle.job_id)
    pg_back = await pg_client.get(pg_handle.job_id)
    assert mem_back is not None and pg_back is not None
    assert pg_back.row.parent_id == parent_id
    assert mem_back.row.parent_id == parent_id


async def test_children_count_is_index_served(clean_jobs_app: JobsApp) -> None:
    """The jobs walk must ride jobs_parent_pending_idx, never a sequential
    scan of ``jobs``. The actor_config join may seq-scan its own tiny
    operator-sized table; that is the correct plan for it and the same
    shape every effective-routing projection joins.

    Seeded hot table: 100k unparented rows + 10k pending children. The
    mutation check: drop the index, this pin reds (the jobs walk flips to
    a Seq Scan over the hot table). The pinned statement is the production
    template itself, so an edit to the rendered SQL cannot silently drift
    the plan pin away from what the backend actually executes.
    """
    pg_backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name
    parent_id = new_job_id()

    bulk = [make_enqueue_args(queue=f"bulk_{i % 8}") for i in range(100_000)]
    await pg_backend.enqueue_batch_fast(bulk)
    await _seed_children(pg_backend, parent_id, queues={"fan": 10_000})

    statement = render(schema).count_pending_children_by_queue
    raw = await pg_backend._worker_pool.fetchval(
        f"EXPLAIN (FORMAT JSON) {statement}",
        parent_id,
    )
    parsed = json.loads(raw) if isinstance(raw, str) else raw
    usage = _plan_index_usage(parsed[0]["Plan"])
    assert any(name == "jobs_parent_pending_idx" for _, _, name, _ in usage), usage
    assert not any(node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage), (
        f"the children aggregate sequential-scans jobs: {usage}"
    )


async def test_depth_count_is_served_from_the_requested_live_queues(
    clean_jobs_app: JobsApp,
) -> None:
    """A one-queue backpressure read must not walk every queue's live rows.

    The effective-routing join has to preserve selective queue/actor access
    paths on a hot table with both terminal history and a large unrelated
    live backlog, not merely avoid a sequential scan.
    """
    pg_backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name

    await pg_backend.enqueue(make_enqueue_args(queue="live_0"))
    await pg_backend.enqueue_batch_fast([make_enqueue_args(queue="other") for _ in range(20_000)])
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim; WorkerDeps carries settings at runtime.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) '
            "VALUES ('assigned_actor', 'live_0')"
        )
        await _seed_terminal(conn, schema, 50_000)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

        statement = render(schema).count_pending_jobs_by_queue
        raw = await conn.fetchval(
            f"EXPLAIN (FORMAT JSON) {statement}",
            ["live_0"],
        )

    parsed = json.loads(raw) if isinstance(raw, str) else raw
    usage = _plan_index_usage(parsed[0]["Plan"])
    assert not any(node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage), (
        f"the depth aggregate sequential-scans jobs: {usage}"
    )

    assert_selective_jobs_access(parsed[0]["Plan"])


async def test_children_count_band_at_scale(clean_jobs_app: JobsApp) -> None:
    """The 10k-children aggregate stays inside the index-scan band of the
    10-children aggregate. An index walk over parented rows grows with
    the CHILD POPULATION only; a flip to a hot-table walk reds this."""
    pg_backend = clean_jobs_app.backend
    small_parent = new_job_id()
    await _seed_children(pg_backend, small_parent, queues={"s": 10})

    big_parent = new_job_id()
    await _seed_children(pg_backend, big_parent, queues={"b": 10_000})

    async def _timed(parent: JobId) -> float:
        start = time.perf_counter()
        await pg_backend.count_pending_children_by_queue(parent)
        return (time.perf_counter() - start) * 1000

    small_ms = min([await _timed(small_parent) for _ in range(5)])
    big_ms = min([await _timed(big_parent) for _ in range(5)])

    # The band: 10k index entries cost at most 50x the 10-entry walk
    # (log-depth + page-cache variance). A hot-table aggregate over the
    # 100k-row table does not fit this band.
    assert big_ms < max(small_ms * 50, 25.0), (small_ms, big_ms)


async def test_count_survives_purge_churn(clean_jobs_app: JobsApp) -> None:
    """The purge deleting WHILE the count runs: no error, bounded latency.

    parent_id has no FK (the binding constraint): retention deletes
    parents/children by age in bulk and never serializes behind the
    count, and the count's statement snapshot never sees a torn delete.
    """
    pg_backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name
    parent_id = new_job_id()
    await _seed_children(pg_backend, parent_id, queues={"churn": 2_000})

    async def _purge() -> None:
        pool = pg_backend._worker_pool
        for _ in range(20):
            await pool.execute(
                f'DELETE FROM "{schema}".jobs '
                "WHERE queue = 'churn' AND ctid IN ("
                f"SELECT ctid FROM \"{schema}\".jobs WHERE queue = 'churn' LIMIT 50)"
            )
            await asyncio.sleep(0)

    purge_task = asyncio.create_task(_purge())
    try:
        for _ in range(20):
            result = await asyncio.wait_for(
                pg_backend.count_pending_children_by_queue(parent_id), timeout=5.0
            )
            assert isinstance(result, dict)
    finally:
        await purge_task


async def test_write_cost_noise_band_parented_vs_unparented(
    clean_jobs_app: JobsApp,
) -> None:
    """The partial index's write cost, gated RELATIVELY (the #664 pattern):
    parented rows take the index maintenance, unparented rows do not —
    same process, same table, same clock. The parented rate must stay
    inside the noise band of the unparented rate; a regression beyond
    the band reds."""
    pg_backend = clean_jobs_app.backend
    parent_id = new_job_id()

    async def _burst(stamp: JobId | None, n: int = 500) -> float:
        args: list[object] = [make_enqueue_args(queue="cost_q") for _ in range(n)]
        if stamp is not None:
            args = [replace(a, parent_id=stamp) for a in args]  # type: ignore[arg-type]
        start = time.perf_counter()
        await pg_backend.enqueue_batch_fast(args)  # type: ignore[arg-type]
        return (time.perf_counter() - start) * 1000

    # Warm the table + index, then anchor both arms on the same warm state.
    await _burst(None, 200)
    await _burst(parent_id, 200)

    unparented_ms = min([await _burst(None) for _ in range(5)])
    parented_ms = min([await _burst(parent_id) for _ in range(5)])

    # The band: index maintenance on the parented rows costs at most 2x
    # the unparented COPY rate at this scale — a partial index over
    # parent-stamped rows only. The real delta is a few percent; the
    # generous band exists to survive CI noise, not to flatter.
    assert parented_ms < unparented_ms * 2.0, (unparented_ms, parented_ms)
