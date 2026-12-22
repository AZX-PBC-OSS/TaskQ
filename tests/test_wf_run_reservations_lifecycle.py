"""The run-reservation lifecycle on real PostgreSQL: acquire, re-enter, steal,
and release across the root-terminalization doors, plus the reclaim sweep and
the leader's backlog gauges.

One durable contract under test: a ``run_reservations`` run owns its
``reservation_slots`` rows exactly as long as its graph is live, whichever way
it ends — completion, failure, operator cancel, loop exhaustion, or a reaped
orphan — and a run that died holding one cannot deny the bucket forever.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any, cast
from unittest.mock import Mock

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit.reservation import ConcurrencyReservation, sync_slots
from taskq.settings import WorkerSettings
from taskq.worker.run import register_worker
from taskq.workflows import (
    ExecutionPolicy,
    FlowRunner,
    Promise,
    Refine,
    RunTerminalEvent,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    loop,
    step,
)
from taskq.workflows._capability import RUN_TERMINAL_HOOK_SCHEMA
from taskq.workflows._effects import RUN_TERMINAL_EFFECT_STEP_KEY
from taskq.workflows._run_reservations import (
    _reclaim_dead_run_slots_on,  # pyright: ignore[reportPrivateUsage]  # Why: exercised directly under SET LOCAL enable_indexscan = off.
    acquire_run_reservations,
    blocking_ancestor_roots,
    read_run_reservation_backlog,
    reclaim_dead_run_slots,
    release_run_slots_if_drained,
)
from taskq.workflows._sweep import reap_nodeless_roots
from taskq.workflows.api._childflow import (
    _ANCESTOR_CHAIN_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: regression pin on malformed jsonb ancestor stamps.
)
from taskq.workflows.api._runner_exit import cancel_workflow_run
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration


class _LeafOut(BaseModel):
    ok: bool = True


def _suffix() -> str:
    return new_uuid().hex[:12]


def _wsql(schema: str) -> Any:
    return render_workflow_sql(schema)


def _bucket(schema: str, name: str, slots: int = 1) -> ConcurrencyReservation:
    """The registry instance for a bucket, as the boot's collection pass would
    carry it (schema-bound, row-materialising)."""
    return ConcurrencyReservation(
        name=name,
        slots=slots,
        lease=timedelta(seconds=30),
        schema=schema,
    )


async def _seed_root(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, *, status: str = "running"
) -> None:
    """A run root row, the way ``create_flow`` leaves it (``running``)."""
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: the schema is the fixture's own validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, step_key, max_attempts, retry_kind) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, $2, '__flow__', 1, 'transient')",
        flow_id,
        status,
    )


async def _finish_root(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, *, status: str = "cancelled"
) -> None:
    """End a run root directly — the shape of a run that died mid-teardown (a
    cancel whose drain never finished, a crash between the flip and the
    release). ``cancelled`` is the vocabulary that legitimately lags its rows."""
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $2, finished_at = clock_timestamp() '  # noqa: S608
        "WHERE id = $1",
        flow_id,
        status,
    )


async def _seed_running_node(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    *,
    step_key: str = "body",
    lease: timedelta = timedelta(minutes=5),
    extra_metadata: dict[str, object] | None = None,
) -> JobId:
    """A live ordinary node of *flow_id*, claimed under a lease."""
    node = JobId(new_uuid())
    metadata = {"flow_id": str(flow_id), **(extra_metadata or {})}
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608
        "(id, actor, queue, payload, status, step_key, metadata, lock_expires_at, "
        "max_attempts, retry_kind, fairness_key) "
        "VALUES ($1, 'default', 'default', '{}'::jsonb, 'running', $2, $3::jsonb, "
        "clock_timestamp() + $4, 1, 'transient', $5)",
        node,
        step_key,
        json.dumps(metadata),
        lease,
        str(flow_id),
    )
    return node


def _guarded_app(
    name: str,
    buckets: tuple[str, ...],
    *,
    nodes: tuple[str, ...] = ("leaf",),
    on_terminal: TerminalEffect | None = None,
) -> WorkflowApp:
    """A workflow whose whole run is strictly exclusive on *buckets*, wired as
    a linear chain over *nodes* (one or two plain leaves)."""
    app = WorkflowApp()

    @app.actor(queue="default", max_attempts=1)
    async def leaf(ctx: StepContext) -> _LeafOut:
        return _LeafOut()

    @app.actor(queue="default", max_attempts=1)
    async def follower(ctx: StepContext, previous: _LeafOut) -> _LeafOut:
        return _LeafOut()

    @app.workflow(name, run_reservations=buckets, on_terminal=on_terminal)  # pyright: ignore[reportArgumentType]  # Why: a tuple of bucket names is the declaration; the ignore only silences the object-typed helper.
    def flow() -> Promise[object]:
        head = step(leaf, key=nodes[0])
        if len(nodes) == 1:
            return build(head)
        return build(step(follower, head, key=nodes[1]))

    return app


async def _run_shape(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> list[str]:
    """Every ``reservation_slots`` row this run holds, as ``bucket:slot``."""
    rows = await conn.fetch(
        f'SELECT bucket_name, slot_index FROM "{schema}".reservation_slots '  # noqa: S608
        "WHERE job_id = $1 ORDER BY bucket_name, slot_index",
        flow_id,
    )
    return [f"{row['bucket_name']}:{row['slot_index']}" for row in rows]


async def _held_row(conn: asyncpg.Connection, schema: str, bucket: str) -> asyncpg.Record | None:
    return await conn.fetchrow(
        f'SELECT * FROM "{schema}".reservation_slots WHERE bucket_name = $1 '  # noqa: S608
        "ORDER BY slot_index LIMIT 1",
        bucket,
    )


async def _bucket_rows(conn: asyncpg.Connection, schema: str, bucket: str) -> list[asyncpg.Record]:
    """Every row of *bucket* in slot order — what a release left behind."""
    return list(
        await conn.fetch(
            f'SELECT slot_index, job_id, draining FROM "{schema}".reservation_slots '  # noqa: S608
            "WHERE bucket_name = $1 ORDER BY slot_index",
            bucket,
        )
    )


async def _cleared_row(conn: asyncpg.Connection, schema: str, bucket: str) -> bool:
    """Whether every hold column of the bucket's first row reads NULL."""
    row = await _held_row(conn, schema, bucket)
    assert row is not None, f"bucket {bucket} lost its slot row entirely"
    return (
        row["job_id"],
        row["held_by_worker_id"],
        row["acquired_at"],
        row["lease_expires_at"],
    ) == (None, None, None, None)


async def _seed_actor_config(conn: asyncpg.Connection, schema: str) -> None:
    """The workflow rows' own actor admission row (``wf`` — what the create's
    static nodes stamp), so the fleet's dispatch can route them."""
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # noqa: S608
        "ON CONFLICT (actor) DO NOTHING",
        "wf",
        "default",
    )


async def _register_capable_worker(pool: asyncpg.Pool, schema: str, pg_dsn: str) -> JobId:
    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": pg_dsn, "TASKQ_SCHEMA_NAME": schema, "HEARTBEAT_INTERVAL": 0.05}
    )
    return JobId(await register_worker(pool, settings, workflow_execution=True))


async def _run_node_as_fleet(
    pool: Any,
    schema: str,
    compiled: Any,
    flow_id: JobId,
    worker_id: JobId,
) -> str:
    """Claim one pending node through the production dispatch SQL and execute it
    through the fleet door — the door a guarded run must execute through."""
    rows = await dispatch_batch(
        pool,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=["default"],
        limit_n=1,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=30),
    )
    assert rows, "no workflow node was dispatchable — the seed shape is off"
    row = dict(rows[0])
    runner = FlowRunner(compiled, pool, schema, worker_id=worker_id)
    return await runner.run_fleet_claimed_step(
        flow_id,
        row,
        attempt=row["attempt"],
        claim_epoch=row["claim_epoch"],
        cancel_state=None,
    )


async def _root_status(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> str:
    return cast(
        "str",
        await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # noqa: S608
            flow_id,
        ),
    )


async def _drop_buckets(conn: asyncpg.Connection, schema: str, *buckets: str) -> None:
    await conn.execute(
        f'DELETE FROM "{schema}".reservation_slots WHERE bucket_name = ANY($1)',  # noqa: S608
        list(buckets),
    )


async def _hold_a_marked_surplus_seat(
    conn: asyncpg.Connection,
    pool: asyncpg.Pool,
    schema: str,
    *,
    bucket: str,
    keeper: JobId,
    occupant: JobId,
) -> ConcurrencyReservation:
    """Give *keeper* the covered seat and *occupant* the surplus one.

    A two-slot bucket, two run seats, then the operator's shrink to one: the cap
    stops counting *occupant*'s row and marks it ``draining`` while leaving it
    held. That is the shape every release owner and every acquire arm has to
    agree about, so the scenarios below build it once. *occupant*'s root must
    already exist (a real claim roots it; a seeded run needs ``_seed_root``
    first). Returns the caller's own registration, now stale (it still declares
    two slots).
    """
    stale_reservation = _bucket(schema, bucket, slots=2)
    await stale_reservation.ensure_slots(pool)
    await _seed_root(conn, schema, keeper)
    # A live body keeps the keeper's root from being finalized by a sweep in the
    # scenarios that run one, so the covered seat stays held.
    await _seed_running_node(conn, schema, keeper)
    wsql = _wsql(schema)
    await acquire_run_reservations(pool, wsql, flow_id=keeper, buckets=[stale_reservation])
    await acquire_run_reservations(pool, wsql, flow_id=occupant, buckets=[stale_reservation])
    await sync_slots([_bucket(schema, bucket, slots=1)], pool, schema=schema)
    return stale_reservation


# ── acquisition ────────────────────────────────────────────────────────


async def test_a_multi_bucket_acquire_commits_every_bucket_in_the_run_coupled_shape(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The seat a run takes is root-coupled: no worker, no lease, and its own
    ``acquired_at`` stamp. That shape is what makes it immune to the heartbeat
    and to lease expiry for the whole length of a run."""
    suffix = _suffix()
    bucket_a, bucket_b = f"run-a-{suffix}", f"run-b-{suffix}"
    flow_id = JobId(new_uuid())
    reservations = [_bucket(wf_schema, bucket_a), _bucket(wf_schema, bucket_b)]
    for reservation in reservations:
        await reservation.ensure_slots(wf_pool)
    await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=flow_id, buckets=reservations
        )
        assert await _run_shape(wf_conn, wf_schema, flow_id) == [
            f"{bucket_a}:0",
            f"{bucket_b}:0",
        ]
        row = await _held_row(wf_conn, wf_schema, bucket_a)
        assert row is not None
        assert row["job_id"] == flow_id, "the hold is the run's own root id"
        assert row["held_by_worker_id"] is None, "the hold is not a worker lease"
        assert row["lease_expires_at"] is None, "a run seat never expires by lease"
        assert row["acquired_at"] is not None, "the hold carries its own lifecycle stamp"
        assert row["last_used_at"] is not None, "the hold is stamped as used on arrival"
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket_a, bucket_b)


async def test_a_denied_bucket_rolls_the_whole_acquisition_back(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Zero partial holds: a run that cannot take every bucket takes none, so it
    can never hold ``[a]`` of a declared ``[a, b]`` set."""
    suffix = _suffix()
    bucket_a, bucket_b = f"atomic-a-{suffix}", f"atomic-b-{suffix}"
    occupant, contender = JobId(new_uuid()), JobId(new_uuid())
    reservations = [_bucket(wf_schema, bucket_a), _bucket(wf_schema, bucket_b)]
    for reservation in reservations:
        await reservation.ensure_slots(wf_pool)
    for flow_id in (occupant, contender):
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=occupant, buckets=[_bucket(wf_schema, bucket_b)]
        )
        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(
                wf_pool, _wsql(wf_schema), flow_id=contender, buckets=reservations
            )
        assert await _run_shape(wf_conn, wf_schema, contender) == [], (
            "the denied acquisition left a partial hold behind"
        )
        assert await _run_shape(wf_conn, wf_schema, occupant) == [f"{bucket_b}:0"]
        free = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE bucket_name = $1 AND job_id IS NULL",
            bucket_a,
        )
        assert free == 1, "the bucket the contender could have taken is still free"
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket_a, bucket_b)


async def test_a_released_draining_run_slot_stays_out_of_a_stale_callers_capacity(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A run-level consumer honours the same shrink as a job-level consumer.

    The stale registration still declares two slots after the bucket shrinks to
    one. The surplus run's release must delete its marked row, and the next run
    must neither acquire that row nor heal it back from the stale declaration.
    """
    suffix = _suffix()
    bucket = f"draining-{suffix}"
    stale_reservation = _bucket(wf_schema, bucket, slots=2)
    covered, surplus, contender = JobId(new_uuid()), JobId(new_uuid()), JobId(new_uuid())
    await stale_reservation.ensure_slots(wf_pool)
    for flow_id in (covered, surplus, contender):
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(wf_pool, wsql, flow_id=covered, buckets=[stale_reservation])
        await acquire_run_reservations(wf_pool, wsql, flow_id=surplus, buckets=[stale_reservation])
        await sync_slots([_bucket(wf_schema, bucket, slots=1)], wf_pool, schema=wf_schema)
        await _finish_root(wf_conn, wf_schema, surplus)
        assert await reclaim_dead_run_slots(wf_pool, wsql, batch_size=10) == 1

        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(
                wf_pool, wsql, flow_id=contender, buckets=[stale_reservation]
            )

        assert await _run_shape(wf_conn, wf_schema, contender) == []
        assert (
            await wf_conn.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608
                "WHERE bucket_name = $1 AND slot_index = 1",
                bucket,
            )
            == 0
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


@pytest.mark.parametrize("slots", [1, 2])
async def test_re_entrant_acquisition_keeps_one_seat_and_its_original_stamp(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, slots: int
) -> None:
    """A second admission of the same run re-enters its seat: one row, and the
    ``acquired_at`` still reads the instant the run first took it — the hold's
    age is the run's age, not the latest claim's."""
    suffix = _suffix()
    bucket = f"reentrant-{slots}-{suffix}"
    flow_id = JobId(new_uuid())
    reservation = _bucket(wf_schema, bucket, slots=slots)
    await reservation.ensure_slots(wf_pool)
    await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=flow_id, buckets=[reservation]
        )
        first = await _held_row(wf_conn, wf_schema, bucket)
        assert first is not None
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".reservation_slots SET last_used_at = '  # noqa: S608
            "clock_timestamp() - interval '1 hour' WHERE bucket_name = $1",
            bucket,
        )
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=flow_id, buckets=[reservation]
        )
        rows = await _run_shape(wf_conn, wf_schema, flow_id)
        assert rows == [f"{bucket}:0"], f"one run must hold one seat, held {rows}"
        second = await _held_row(wf_conn, wf_schema, bucket)
        assert second is not None
        assert second["acquired_at"] == first["acquired_at"], (
            "re-entry must preserve the hold's original acquisition instant"
        )
        assert second["last_used_at"] > first["last_used_at"], (
            "re-entry refreshes the staleness stamp"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_run_re_entering_its_own_draining_seat_keeps_it_marked(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Re-entry is not a new acquisition: a run whose seat the cap marked keeps
    using it, and the mark survives so its release retires the row.

    The re-entrant arm is deliberately unfiltered by ``draining`` — the run
    already owns the seat, and denying its own row would strand a live run above
    a cap it is legitimately still running under.
    """
    suffix = _suffix()
    bucket = f"reentry-draining-{suffix}"
    keeper, reenterer = JobId(new_uuid()), JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, reenterer)
    try:
        stale_reservation = await _hold_a_marked_surplus_seat(
            wf_conn, wf_pool, wf_schema, bucket=bucket, keeper=keeper, occupant=reenterer
        )
        assert await _run_shape(wf_conn, wf_schema, reenterer) == [f"{bucket}:1"]

        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=reenterer, buckets=[stale_reservation]
        )

        assert await _run_shape(wf_conn, wf_schema, reenterer) == [f"{bucket}:1"], (
            "re-entry consumed a second seat, or lost the one it already held"
        )
        row = (await _bucket_rows(wf_conn, wf_schema, bucket))[1]
        assert row["job_id"] == reenterer
        assert row["draining"] is True, (
            "re-entry cleared the mark, so the release would hand the shrunken cap a seat back"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_free_marked_row_is_not_capacity(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A row a pre-upgrade release freed without knowing the column stays out.

    A worker still running the older release clears ``job_id`` and leaves the
    ``draining`` mark in place — the row looks free to that statement and to any
    consumer that ignores the mark. The free arm honours it, so the surplus the
    operator removed cannot be handed out during a rollout window; the next
    boot's reconcile deletes the row.
    """
    suffix = _suffix()
    bucket = f"stale-free-{suffix}"
    flow_id = JobId(new_uuid())
    await _bucket(wf_schema, bucket).ensure_slots(wf_pool)
    await _seed_root(wf_conn, wf_schema, flow_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".reservation_slots SET draining = true '  # noqa: S608
        "WHERE bucket_name = $1",
        bucket,
    )
    try:
        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(
                wf_pool, _wsql(wf_schema), flow_id=flow_id, buckets=[_bucket(wf_schema, bucket)]
            )
        assert await _run_shape(wf_conn, wf_schema, flow_id) == []
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


@pytest.mark.parametrize("slots", [1, 2])
async def test_parallel_acquisitions_of_one_run_take_one_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, slots: int
) -> None:
    """Two parallel entry nodes of one run both pass the admission gate; the
    run's own root lock serializes them, so the second re-enters the seat the
    first took instead of consuming a second one."""
    suffix = _suffix()
    bucket = f"parallel-{suffix}"
    flow_id = JobId(new_uuid())
    reservation = _bucket(wf_schema, bucket, slots=slots)
    await reservation.ensure_slots(wf_pool)
    await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await asyncio.gather(
            acquire_run_reservations(wf_pool, wsql, flow_id=flow_id, buckets=[reservation]),
            acquire_run_reservations(wf_pool, wsql, flow_id=flow_id, buckets=[reservation]),
        )
        assert await _run_shape(wf_conn, wf_schema, flow_id) == [f"{bucket}:0"]
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_acquisition_bounds_the_root_lock_wait_not_only_pool_checkout(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A peer transaction holding the run root can outlive a pool checkout.
    The acquisition bound must cover that lock wait too, or one claimed row
    occupies its consumer indefinitely instead of parking as unavailable."""
    suffix = _suffix()
    bucket = f"lock-bound-{suffix}"
    flow_id = JobId(new_uuid())
    reservation = _bucket(wf_schema, bucket)
    await reservation.ensure_slots(wf_pool)
    await _seed_root(wf_conn, wf_schema, flow_id)
    wsql = _wsql(wf_schema)
    await wf_conn.execute("BEGIN")
    await wf_conn.fetchval(wsql.run_reservation_root_lock, flow_id)

    async def release_root_after_the_acquisition_deadline() -> None:
        # Keep the lock past the acquisition's own bound. An implementation
        # that times only pool checkout completes here and fails the assertion.
        await asyncio.sleep(0.25)
        await wf_conn.execute("ROLLBACK")

    release = asyncio.create_task(release_root_after_the_acquisition_deadline())
    try:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(
                acquire_run_reservations(
                    wf_pool,
                    wsql,
                    flow_id=flow_id,
                    buckets=[reservation],
                    acquire_timeout=0.05,
                ),
                timeout=1,
            )
        assert await _run_shape(wf_conn, wf_schema, flow_id) == []
    finally:
        await release
        if wf_conn.is_in_transaction():
            await wf_conn.execute("ROLLBACK")
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_bucket_whose_rows_were_reclaimed_is_materialised_before_the_denial(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The fleet's idle-row reclaim deletes a KEYED bucket's rows once every
    holder is gone, and a registered bucket is never re-materialised by the
    registry alone — the slow path heals the shortfall instead of denying a
    registration that is right there."""
    suffix = _suffix()
    bucket = f"heal-{suffix}"
    flow_id = JobId(new_uuid())
    reservation = ConcurrencyReservation(
        name=bucket, slots=2, lease=timedelta(seconds=30), schema=wf_schema, keyed=True
    )
    await reservation.ensure_slots(wf_pool)
    await _seed_root(wf_conn, wf_schema, flow_id)
    solo_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)
    try:
        await _drop_buckets(wf_conn, wf_schema, bucket)
        # One connection total: a second concurrent checkout is refused by the
        # proxy, so pool self-deadlock fails deterministically rather than when
        # an arbitrary short timeout happens to expire under host load.
        await acquire_run_reservations(
            cast("asyncpg.Pool", _SingleCheckoutPool(solo_pool)),
            _wsql(wf_schema),
            flow_id=flow_id,
            buckets=[reservation],
        )
        assert await _run_shape(wf_conn, wf_schema, flow_id) == [f"{bucket}:0"]
        healed = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE bucket_name = $1 AND keyed",
            bucket,
        )
        assert healed == 2, "the heal must materialise the bucket's configured set"
    finally:
        await solo_pool.close()
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_finished_runs_seat_is_stolen_by_the_next_run(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Layer 2: a run that ended without freeing its seat (a crash between the
    root's terminal and the release) cannot deny the bucket — the next run takes
    the orphan, stamping its own ``acquired_at``."""
    suffix = _suffix()
    bucket = f"steal-{suffix}"
    dead, live = JobId(new_uuid()), JobId(new_uuid())
    reservation = _bucket(wf_schema, bucket)
    await reservation.ensure_slots(wf_pool)
    for flow_id in (dead, live):
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(wf_pool, wsql, flow_id=dead, buckets=[reservation])
        orphan = await _held_row(wf_conn, wf_schema, bucket)
        assert orphan is not None
        await _finish_root(wf_conn, wf_schema, dead)
        await acquire_run_reservations(wf_pool, wsql, flow_id=live, buckets=[reservation])
        stolen = await _held_row(wf_conn, wf_schema, bucket)
        assert stolen is not None
        assert stolen["job_id"] == live
        assert stolen["acquired_at"] > orphan["acquired_at"], (
            "a steal stamps the new run's own acquisition instant"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_steal_never_takes_a_draining_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A dead run's surplus seat is not an orphan to steal: it is the cap's
    retired capacity, so stealing it would hand a new run a seat the operator
    removed and keep the row from the deletion its release owes.

    The denial is the right answer even though the dead run's row looks like a
    stealable orphan: the bucket still holds a row, so the empty-bucket heal must
    not resurrect the cap either.
    """
    suffix = _suffix()
    bucket = f"steal-draining-{suffix}"
    keeper, dead, contender = JobId(new_uuid()), JobId(new_uuid()), JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, dead)
    try:
        stale_reservation = await _hold_a_marked_surplus_seat(
            wf_conn, wf_pool, wf_schema, bucket=bucket, keeper=keeper, occupant=dead
        )
        # The dead run is now a genuine steal candidate — terminal root, drained
        # graph — whose only disqualifier is the drain mark.
        await _finish_root(wf_conn, wf_schema, dead)
        await _seed_root(wf_conn, wf_schema, contender)

        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(
                wf_pool, _wsql(wf_schema), flow_id=contender, buckets=[stale_reservation]
            )

        assert await _run_shape(wf_conn, wf_schema, contender) == []
        assert (await _bucket_rows(wf_conn, wf_schema, bucket))[1]["job_id"] == dead, (
            "the steal took a seat the shrunk cap had retired"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_seat_whose_root_row_is_gone_is_stolen_by_the_next_run(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Retention or crash debris can leave a root-coupled hold after the root
    row itself is gone. Absence is dead-root evidence, not a permanent leak."""
    suffix = _suffix()
    bucket = f"absent-root-{suffix}"
    dead, live = JobId(new_uuid()), JobId(new_uuid())
    reservation = _bucket(wf_schema, bucket)
    await reservation.ensure_slots(wf_pool)
    for flow_id in (dead, live):
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(wf_pool, wsql, flow_id=dead, buckets=[reservation])
        await wf_conn.execute(f'DELETE FROM "{wf_schema}".jobs WHERE id = $1', dead)  # noqa: S608

        await acquire_run_reservations(wf_pool, wsql, flow_id=live, buckets=[reservation])

        assert await _run_shape(wf_conn, wf_schema, live) == [f"{bucket}:0"]
        assert await _run_shape(wf_conn, wf_schema, dead) == []
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_steal_waits_for_the_dead_runs_still_running_bodies(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The cooperative-cancel barrier: a run whose root already flipped but whose
    node is still executing under its lease keeps its seat — freeing it would
    admit a second run while the first is still doing work. A post-terminal
    effect and a loop escalation run outside ``run_reservations`` and never hold
    the seat."""
    from taskq.constants import WF_LOOP_ESCALATION_STEP_KEY

    suffix = _suffix()
    bucket = f"barrier-{suffix}"
    dead, live = JobId(new_uuid()), JobId(new_uuid())
    reservation = _bucket(wf_schema, bucket)
    await reservation.ensure_slots(wf_pool)
    for flow_id in (dead, live):
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(wf_pool, wsql, flow_id=dead, buckets=[reservation])
        await _finish_root(wf_conn, wf_schema, dead)
        body = await _seed_running_node(wf_conn, wf_schema, dead)
        await _seed_running_node(
            wf_conn,
            wf_schema,
            dead,
            step_key="effect",
            extra_metadata={"wf_after_terminal_effect": True},
        )
        await _seed_running_node(wf_conn, wf_schema, dead, step_key=WF_LOOP_ESCALATION_STEP_KEY)
        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(wf_pool, wsql, flow_id=live, buckets=[reservation])
        # A claimed body with no lease expiry is live indefinitely: NULL must
        # never read as expired merely because the usual lease comparison does.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET lock_expires_at = NULL WHERE id = $1',  # noqa: S608
            body,
        )
        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(wf_pool, wsql, flow_id=live, buckets=[reservation])
        # The body's lease lapses: the barrier is clear and the seat is free.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET lock_expires_at = '  # noqa: S608
            "clock_timestamp() - interval '1 second' WHERE id = $1",
            body,
        )
        await acquire_run_reservations(wf_pool, wsql, flow_id=live, buckets=[reservation])
        assert await _run_shape(wf_conn, wf_schema, live) == [f"{bucket}:0"]
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


# ── the eager release, through the real fleet door ─────────────────────


async def test_finalising_the_last_node_frees_the_seat_and_terminalises_the_root(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """Layer 1 at the node that ends the run: that node's terminal leaves no live
    work, so the root is finalized and the run's seat freed — the next run can
    start immediately instead of waiting for a sweep tick."""
    suffix = _suffix()
    bucket = f"eager-{suffix}"
    name = f"run_reservation_eager_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _seed_actor_config(wf_conn, wf_schema)
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [f"{bucket}:0"]

        assert (
            await _run_node_as_fleet(wf_pool, wf_schema, app.get(name), claim.flow_id, worker_id)
            == "succeeded"
        )
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "the node that ended the run did not free its seat"
        )
        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "succeeded"
        assert await _cleared_row(wf_conn, wf_schema, bucket), (
            "every hold column reads NULL once the seat is free — a surviving "
            "acquired_at is the hold-age display's stale lie"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_hooked_run_frees_its_reservation_and_delivers_its_hook(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The shared eager finish preserves both run-scoped obligations.

    A hooked, reservation-guarded run must not trade one guarantee for the
    other: its last ordinary node releases the run seat and writes/drains the
    terminal intent through the same production claim tail.
    """
    suffix = _suffix()
    bucket = f"eager-hook-{suffix}"
    name = f"run_reservation_eager_hook_{suffix}"
    received: list[RunTerminalEvent] = []

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        received.append(event)

    app = _guarded_app(
        name,
        (bucket,),
        on_terminal=TerminalEffect(
            body=on_terminal,
            policy=ExecutionPolicy(actor="wf", queue="default"),
        ),
    )
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert claim.required_worker_schema == RUN_TERMINAL_HOOK_SCHEMA
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _seed_actor_config(wf_conn, wf_schema)
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )

        assert (
            await _run_node_as_fleet(wf_pool, wf_schema, app.get(name), claim.flow_id, worker_id)
            == "succeeded"
        )
        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "succeeded"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "the hooked run's last node did not release its reservation"
        )
        intents = await wf_conn.fetch(
            f'SELECT delivered FROM "{wf_schema}".wf_outbox '  # noqa: S608
            "WHERE flow_id = $1 AND consumer_step_key = $2",
            claim.flow_id,
            RUN_TERMINAL_EFFECT_STEP_KEY,
        )
        assert len(intents) == 1 and intents[0]["delivered"] is True

        assert (
            await _run_node_as_fleet(wf_pool, wf_schema, app.get(name), claim.flow_id, worker_id)
            == "succeeded"
        )
        assert len(received) == 1
        assert received[0].flow_id == claim.flow_id
        assert received[0].outcome == "succeeded"
        assert received[0].run_epoch == 1
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_mid_graph_node_terminal_keeps_the_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The O(1) short-circuit: while any reservation-scoped node can still work,
    the seat stays — this is not a per-node release."""
    suffix = _suffix()
    bucket = f"midgraph-{suffix}"
    name = f"run_reservation_midgraph_{suffix}"
    app = _guarded_app(name, (bucket,), nodes=("first", "second"))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _seed_actor_config(wf_conn, wf_schema)
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        assert (
            await _run_node_as_fleet(wf_pool, wf_schema, app.get(name), claim.flow_id, worker_id)
            == "succeeded"
        )
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [f"{bucket}:0"], (
            "the first node's terminal released the seat while the run was live"
        )
        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "running"
        assert (
            await _run_node_as_fleet(wf_pool, wf_schema, app.get(name), claim.flow_id, worker_id)
            == "succeeded"
        )
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == []
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


# ── the terminalization doors ──────────────────────────────────────────


async def test_cancelling_a_resting_run_releases_its_seat_in_the_cancel_transaction(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A run cancelled before any node executes holds no live work, so the
    cancel's own flip frees the seat — Run B starts the moment the cancel
    commits, not one lease later."""
    suffix = _suffix()
    bucket = f"cancel-{suffix}"
    name = f"run_reservation_cancel_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [f"{bucket}:0"]
        await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=claim.flow_id)
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "a cancelled resting run kept its run-reservation seat"
        )
        assert await _cleared_row(wf_conn, wf_schema, bucket), (
            "the standalone cancel release must clear the lifecycle stamp too"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_cancel_retires_a_draining_seat_instead_of_freeing_it(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The root-locked cancel door is a release owner too: cancelling a run
    whose seat is surplus to a shrunken cap deletes the row, so the seat cannot
    be reacquired afterwards."""
    suffix = _suffix()
    bucket = f"cancel-surplus-{suffix}"
    name = f"run_reservation_cancel_surplus_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    keeper = JobId(new_uuid())
    try:
        await _hold_a_marked_surplus_seat(
            wf_conn, wf_pool, wf_schema, bucket=bucket, keeper=keeper, occupant=claim.flow_id
        )
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [f"{bucket}:1"]

        await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=claim.flow_id)

        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == []
        assert [row["slot_index"] for row in await _bucket_rows(wf_conn, wf_schema, bucket)] == [
            0
        ], "the cancel freed the surplus row, so the next run can take the removed seat back"
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_cancel_leaves_the_seat_until_the_last_body_unwinds(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The barrier, end to end: an operator cancel flips the root but leaves the
    running body to unwind, so the seat survives the cancel and is freed by that
    body's own cancelled terminal — the post-cooperative-cancel drain."""
    from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim

    suffix = _suffix()
    bucket = f"cancel-drain-{suffix}"
    name = f"run_reservation_cancel_drain_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    # The claim trigger admits only a registered, capable worker.
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    try:
        node = await wf_conn.fetchrow(
            f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = 'leaf' "  # noqa: S608
            "AND (metadata->>'flow_id')::uuid = $1",
            claim.flow_id,
        )
        assert node is not None, "the guarded seed has no leaf node"
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'running', attempt = 1, "  # noqa: S608
            "claim_epoch = 1, locked_by_worker = $2, "
            "lock_expires_at = clock_timestamp() + interval '5 minutes' WHERE id = $1",
            node["id"],
            worker_id,
        )
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=claim.flow_id)
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [f"{bucket}:0"], (
            "the cancel freed the seat of a run whose body is still executing"
        )
        verdict = await terminalize_operator_cancelled_claim(
            wf_pool, schema=wf_schema, worker_id=worker_id, job_id=JobId(node["id"])
        )
        assert verdict == "applied"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "the unwound body's own terminal did not drain the run's seat"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_a_claim_committing_during_cancel_retains_the_seat_until_it_unwinds(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dispatch does not lock the run root. A claim can therefore commit after
    the cancel root statement's snapshot but before its node cascade. The
    release must run after that cascade's fresh snapshot, or the newly running
    body loses exclusion before its cooperative unwind."""
    from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim
    from taskq.workflows.api._sql_runner import cancel_run_nodes as original_cancel_nodes
    from taskq.workflows.ledger import claim_step_ledger_if_live

    suffix = _suffix()
    bucket = f"cancel-claim-race-{suffix}"
    name = f"run_reservation_cancel_claim_race_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _seed_actor_config(wf_conn, wf_schema)
    root_statement_done = asyncio.Event()
    finish_cancel = asyncio.Event()
    cancel_task: asyncio.Task[int] | None = None

    async def pause_before_node_cancel(*args: Any, **kwargs: Any) -> list[Any]:
        root_statement_done.set()
        await finish_cancel.wait()
        return await original_cancel_nodes(*args, **kwargs)

    monkeypatch.setattr(
        "taskq.workflows.api._runner_exit.cancel_run_nodes", pause_before_node_cancel
    )
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        cancel_task = asyncio.create_task(
            cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=claim.flow_id)
        )
        await asyncio.wait_for(root_statement_done.wait(), timeout=2)

        rows = await dispatch_batch(
            wf_pool,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
            queues=["default"],
            limit_n=1,
            worker_id=worker_id,
            lock_lease=timedelta(minutes=5),
        )
        assert len(rows) == 1, "the dispatch claim must commit inside the cancel window"
        row = rows[0]
        async with wf_pool.acquire() as conn:
            ledger_claim = await claim_step_ledger_if_live(
                conn,
                _wsql(wf_schema),
                flow_id=claim.flow_id,
                job_id=JobId(row["id"]),
                step_key=row["step_key"],
                map_index=row["map_index"],
                attempt=row["attempt"],
                claim_epoch=row["claim_epoch"],
                code_version=None,
            )
        assert ledger_claim is not None, "the claimed body reached its execution-entry grant"

        finish_cancel.set()
        await cancel_task

        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "cancelled"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [f"{bucket}:0"], (
            "cancel released exclusion even though the racing claim is still running "
            "under its cooperative unwind"
        )
        verdict = await terminalize_operator_cancelled_claim(
            wf_pool,
            schema=wf_schema,
            worker_id=worker_id,
            job_id=JobId(row["id"]),
            attempt=row["attempt"],
            claim_epoch=row["claim_epoch"],
        )
        assert verdict == "applied"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "the racing body's own cancelled terminal did not release the drained run"
        )
    finally:
        finish_cancel.set()
        if cancel_task is not None:
            await cancel_task
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_maintenance_derivation_frees_the_seat_of_a_crashed_window_run(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The batch maintenance door (the crash-window heal): a root left running
    over a finished graph is finalized by the sweep, which frees the seat in the
    same transaction."""
    from taskq.workflows._sweep import sweep_join_rederive

    suffix = _suffix()
    bucket = f"maintain-{suffix}"
    name = f"run_reservation_maintain_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    try:
        leaf = await wf_conn.fetchrow(
            f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = 'leaf' "  # noqa: S608
            "AND (metadata->>'flow_id')::uuid = $1",
            claim.flow_id,
        )
        assert leaf is not None
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "  # noqa: S608
            "finished_at = clock_timestamp() WHERE id = $1",
            leaf["id"],
        )
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        await sweep_join_rederive(wf_pool, _wsql(wf_schema))
        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "succeeded"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "the maintenance door terminalized the root without freeing its seat"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_maintenance_door_retires_a_draining_seat_instead_of_freeing_it(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The shared root-terminalization release rides every maintenance door, so
    it carries the same delete-vs-free split: a run the derivation ends while
    its seat is surplus leaves no reacquirable row behind."""
    from taskq.workflows._sweep import sweep_join_rederive

    suffix = _suffix()
    bucket = f"maintain-surplus-{suffix}"
    name = f"run_reservation_maintain_surplus_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    keeper = JobId(new_uuid())
    try:
        await _hold_a_marked_surplus_seat(
            wf_conn, wf_pool, wf_schema, bucket=bucket, keeper=keeper, occupant=claim.flow_id
        )
        leaf = await wf_conn.fetchrow(
            f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = 'leaf' "  # noqa: S608
            "AND (metadata->>'flow_id')::uuid = $1",
            claim.flow_id,
        )
        assert leaf is not None, "the guarded seed has no leaf node"
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "  # noqa: S608
            "finished_at = clock_timestamp() WHERE id = $1",
            leaf["id"],
        )

        await sweep_join_rederive(wf_pool, _wsql(wf_schema))

        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "succeeded"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == []
        assert [row["slot_index"] for row in await _bucket_rows(wf_conn, wf_schema, bucket)] == [
            0
        ], "the maintenance door freed the surplus row instead of retiring it"
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_gated_root_failure_door_releases_the_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The fail-closed cascade's root failure: when the exhausted child blocks
    the run's last live work, the root fails and the run's seat is freed in the
    same transaction."""
    from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE

    suffix = _suffix()
    bucket = f"gated-{suffix}"
    flow_id = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, flow_id)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608
        "(id, actor, queue, payload, status, step_key, metadata, fairness_key, "
        "error_class, finished_at, max_attempts, retry_kind) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 'failed', 'child', $2::jsonb, "
        "$3, 'ChildExploded', clock_timestamp(), 1, 'transient')",
        JobId(new_uuid()),
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        async with wf_conn.transaction():
            # The door's own entry lock, exactly as its caller takes it.
            await wf_conn.fetchval(wsql.emit_root_lock, flow_id)
            gated = await wf_conn.fetchrow(
                wsql.flow_failed_gated, flow_id, CANCEL_ORIGIN_PEER_FAILURE
            )
        assert gated is not None and int(gated["flow_failed"]) == 1
        assert await _root_status(wf_conn, wf_schema, flow_id) == "failed"
        assert await _run_shape(wf_conn, wf_schema, flow_id) == [], (
            "the gated root failure terminalized the run without freeing its seat"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


class _Counter(BaseModel):
    acc: int = 0


def _guarded_loop_app(name: str, bucket: str) -> WorkflowApp:
    """A guarded workflow whose whole graph is one loop step — the shape the two
    loop-exhaustion doors terminalize."""
    app = WorkflowApp()

    @app.workflow(name, run_reservations=(bucket,))  # pyright: ignore[reportArgumentType]  # Why: see _guarded_app.
    def flow() -> Promise[object]:
        return build(loop("counter", _refine, max_iterations=5, initial=_Counter()))

    return app


async def _refine(ctx: StepContext, carry: _Counter) -> Refine[_Counter]:
    return Refine(_Counter(acc=carry.acc + 1))


async def _claim_loop_node(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, worker_id: JobId
) -> JobId:
    """Put the run's loop node into the claimed-running shape the exhaustion
    doors read (a live claim identity held by a capable worker)."""
    node = await conn.fetchrow(
        f"SELECT id FROM \"{schema}\".jobs WHERE step_key = 'counter' "  # noqa: S608
        "AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None, "the guarded loop seed has no counter node"
    await conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'running', attempt = 1, "  # noqa: S608
        "claim_epoch = 0, locked_by_worker = $2, "
        "lock_expires_at = clock_timestamp() + interval '5 minutes' WHERE id = $1",
        node["id"],
        worker_id,
    )
    return JobId(node["id"])


async def test_the_loop_exhaustion_door_releases_the_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The loop driver's own exhaustion (the iteration cap wall): the named state
    lands, the run terminalizes, and its seat is freed in the same transaction."""
    from taskq.workflows.api._sql_loop import LOOP_ERROR_CAP

    suffix = _suffix()
    bucket = f"loop-{suffix}"
    name = f"run_reservation_loop_{suffix}"
    app = _guarded_loop_app(name, bucket)
    compiled = app.get(name)
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    claim = await runner.create_flow()
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    try:
        node = await _claim_loop_node(wf_conn, wf_schema, claim.flow_id, worker)
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        await runner._exhaust_loop(  # pyright: ignore[reportPrivateUsage]  # Why: the driver's own exhaust door is the root-terminalization seat under test.
            claim.flow_id,
            {"id": node, "step_key": "counter", "map_index": None},
            LOOP_ERROR_CAP,
            "the loop's iteration cap wall fired",
            worker_id=worker,
            attempt=1,
            claim_epoch=0,
            redact=None,
        )
        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "failed"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "the loop exhaustion door terminalized the run without freeing its seat"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_loop_budget_sweep_door_releases_the_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The batched loop-exhaustion door (the crash-dead-worker path): a loop at
    its cap is exhausted by the budget sweep, which also frees the run's seat."""
    from taskq.workflows._sweep import sweep_loop_budget

    suffix = _suffix()
    bucket = f"loop-batch-{suffix}"
    name = f"run_reservation_loop_batch_{suffix}"
    app = _guarded_loop_app(name, bucket)
    compiled = app.get(name)
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    claim = await runner.create_flow()
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    try:
        node = await _claim_loop_node(wf_conn, wf_schema, claim.flow_id, worker)
        # The worker died mid-iteration: its claim lapsed and the counter sits at
        # the cap, so only the sweep can end the loop.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '  # noqa: S608
            "lock_expires_at = clock_timestamp() - interval '1 hour' WHERE id = $1",
            node,
            json.dumps({"iteration": 5, "max_iterations": 5, "kind": "loop"}),
        )
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        assert await sweep_loop_budget(wf_pool, _wsql(wf_schema)) == 1
        assert await _root_status(wf_conn, wf_schema, claim.flow_id) == "failed"
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "the batched loop exhaustion door terminalized the run without freeing its seat"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_reaping_a_nodeless_root_frees_its_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The orphan-root door: a nodeless root past the grace is reaped failed, and
    its seat goes with it — otherwise the debris holds a bucket forever."""
    suffix = _suffix()
    bucket = f"reap-{suffix}"
    flow_id = JobId(new_uuid())
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608
        "(id, actor, queue, payload, status, step_key, created_at, max_attempts, "
        "retry_kind) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 'running', '__flow__', "
        "clock_timestamp() - interval '1 hour', 1, 'transient')",
        flow_id,
    )
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        assert await _run_shape(wf_conn, wf_schema, flow_id) == [f"{bucket}:0"]
        assert await reap_nodeless_roots(wf_pool, _wsql(wf_schema)) >= 1
        assert await _root_status(wf_conn, wf_schema, flow_id) == "failed"
        assert await _run_shape(wf_conn, wf_schema, flow_id) == [], (
            "the reaped orphan kept its run-reservation seat"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


# ── the reclaim sweep and the leader's backlog telemetry ───────────────


async def test_a_stale_release_never_clears_a_seat_a_newer_run_holds(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The hold is fenced on ``job_id``: a release that names a run which has
    already lost the seat (its own late drain, or the sweep reading a stale
    window) must never free the row a newer run has since acquired."""
    suffix = _suffix()
    bucket = f"fence-{suffix}"
    finished, successor = JobId(new_uuid()), JobId(new_uuid())
    for flow_id in (finished, successor):
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=finished, buckets=[_bucket(wf_schema, bucket)]
        )
        await _finish_root(wf_conn, wf_schema, finished)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=successor, buckets=[_bucket(wf_schema, bucket)]
        )
        assert await _run_shape(wf_conn, wf_schema, successor) == [f"{bucket}:0"]

        # The finished run's own late release and the sweep, both naming it.
        await release_run_slots_if_drained(wf_pool, wsql, finished)
        await reclaim_dead_run_slots(wf_pool, wsql, batch_size=10)

        assert await _run_shape(wf_conn, wf_schema, successor) == [f"{bucket}:0"], (
            "a stale release cleared the seat a newer run now holds"
        )
        held = await _held_row(wf_conn, wf_schema, bucket)
        assert held is not None and held["job_id"] == successor
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_reclaim_sweep_frees_dead_runs_seats_and_the_backlog_clears(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Layer 3 and the gauges it feeds: orphaned seats are reclaimed in bounded
    batches, and the live/reclaimable split plus the oldest-age gauge return to
    zero once they are gone."""
    suffix = _suffix()
    live_bucket, dead_bucket = f"bl-live-{suffix}", f"bl-dead-{suffix}"
    live, dead = JobId(new_uuid()), JobId(new_uuid())
    for flow_id in (live, dead):
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=live, buckets=[_bucket(wf_schema, live_bucket)]
        )
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=dead, buckets=[_bucket(wf_schema, dead_bucket)]
        )
        await _finish_root(wf_conn, wf_schema, dead)
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".reservation_slots SET acquired_at = '  # noqa: S608
            "clock_timestamp() - interval '90 seconds' WHERE bucket_name = $1",
            dead_bucket,
        )
        async with wf_pool.acquire() as conn:
            live_holds, reclaimable, oldest_age = await read_run_reservation_backlog(conn, wsql)
        assert (live_holds, reclaimable) == (1, 1), (
            "the backlog split hid an orphan or counted a live run as reclaimable: "
            f"live={live_holds} reclaimable={reclaimable}"
        )
        assert oldest_age >= 90.0, f"the oldest-age gauge read {oldest_age}s for a 90s hold"

        assert await reclaim_dead_run_slots(wf_pool, wsql, batch_size=10) == 1
        assert await _run_shape(wf_conn, wf_schema, dead) == [], (
            "the sweep left an orphaned run seat in place"
        )
        assert await _cleared_row(wf_conn, wf_schema, dead_bucket), (
            "the sweep must clear the lifecycle stamp along with the owner"
        )
        assert await _run_shape(wf_conn, wf_schema, live) == [f"{live_bucket}:0"], (
            "the sweep reclaimed a live run's seat"
        )
        async with wf_pool.acquire() as conn:
            live_holds, reclaimable, oldest_age = await read_run_reservation_backlog(conn, wsql)
        assert (live_holds, reclaimable, oldest_age) == (1, 0, 0.0)
    finally:
        await _drop_buckets(wf_conn, wf_schema, live_bucket, dead_bucket)


async def test_reclaim_honours_the_batch_window_across_calls(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A backlog larger than one window commits exactly that window per call.

    The leader drain's mocked registry pin proves the caller repeats the arm;
    this real-PostgreSQL pin proves the statement itself honors the bound.
    """
    suffix = _suffix()
    bucket = f"bounded-reclaim-{suffix}"
    reservation = _bucket(wf_schema, bucket, slots=3)
    dead_runs = [JobId(new_uuid()) for _ in range(3)]
    for flow_id in dead_runs:
        await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        for flow_id in dead_runs:
            await acquire_run_reservations(wf_pool, wsql, flow_id=flow_id, buckets=[reservation])
            await _finish_root(wf_conn, wf_schema, flow_id)

        assert await reclaim_dead_run_slots(wf_pool, wsql, batch_size=2) == 2
        remaining = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE bucket_name = $1 AND job_id IS NOT NULL",
            bucket,
        )
        assert remaining == 1, "the first call moved rows outside its LIMIT window"

        assert await reclaim_dead_run_slots(wf_pool, wsql, batch_size=2) == 1
        assert await reclaim_dead_run_slots(wf_pool, wsql, batch_size=2) == 0
        assert await _run_shape(wf_conn, wf_schema, dead_runs[0]) == []
        assert await _run_shape(wf_conn, wf_schema, dead_runs[1]) == []
        assert await _run_shape(wf_conn, wf_schema, dead_runs[2]) == []
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


@pytest.mark.parametrize("vanilla_status", ["pending", "running"])
async def test_reclaim_ignores_an_unrelated_vanilla_job_with_a_free_form_flow_link(
    vanilla_status: str, wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Ordinary job metadata is caller-controlled. A non-workflow row whose
    free-form ``flow_id`` is not a UUID must not abort the fleet-wide reclaim
    and backlog reads with a cast error."""
    suffix = _suffix()
    bucket = f"free-form-flow-link-{suffix}"
    dead = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, dead)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608
        "(id, actor, queue, payload, status, metadata, fairness_key, max_attempts, retry_kind) "
        "VALUES ($1, 'vanilla', 'default', '{}'::jsonb, $3, $2::jsonb, "
        "$2->>'flow_id', 1, 'transient')",
        JobId(new_uuid()),
        json.dumps({"flow_id": "caller-text-not-a-uuid"}),
        vanilla_status,
    )
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=dead, buckets=[_bucket(wf_schema, bucket)]
        )
        await _finish_root(wf_conn, wf_schema, dead)

        async with wf_pool.acquire() as conn, conn.transaction():
            # The cast must be value-safe under every legitimate plan, not just
            # the small-fixture index plan that happens to filter step_key first.
            await conn.execute("SET LOCAL enable_indexscan = off")
            await conn.execute("SET LOCAL enable_indexonlyscan = off")
            await conn.execute("SET LOCAL enable_bitmapscan = off")
            live, reclaimable, _age = await read_run_reservation_backlog(conn, wsql)
            assert (live, reclaimable) == (0, 1)
            assert await _reclaim_dead_run_slots_on(conn, wsql, 10) == 1
        async with wf_pool.acquire() as conn:
            assert await read_run_reservation_backlog(conn, wsql) == (0, 0, 0.0)
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_reclaim_sweep_leaves_a_seat_its_run_is_still_draining(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The sweep obeys the same cooperative-cancel barrier as the release and the
    steal — a cancelling run's seat is not free while its body unwinds."""
    suffix = _suffix()
    bucket = f"sweep-barrier-{suffix}"
    flow_id = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        await _finish_root(wf_conn, wf_schema, flow_id, status="cancelled")
        await _seed_running_node(wf_conn, wf_schema, flow_id)
        async with wf_pool.acquire() as conn:
            assert await read_run_reservation_backlog(conn, wsql) == (1, 0, 0.0), (
                "a cooperative unwind is live backlog, never a reclaimable orphan"
            )
        assert await reclaim_dead_run_slots(wf_pool, wsql, batch_size=10) == 0
        assert await _run_shape(wf_conn, wf_schema, flow_id) == [f"{bucket}:0"]
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_the_tick_runs_the_reclaim_sweep(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The in-process driver carries the same belt as the fleet leader: a
    ``tick()`` reclaims orphaned seats even when no leader is running."""
    suffix = _suffix()
    bucket = f"tick-{suffix}"
    name = f"run_reservation_tick_{suffix}"
    app = _guarded_app(name, (bucket,))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    try:
        await acquire_run_reservations(
            wf_pool, _wsql(wf_schema), flow_id=claim.flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        # The run died leaving nothing live behind: a terminal root and no nodes
        # at all, so nothing but the sweep can free the seat.
        await wf_conn.execute(
            f'DELETE FROM "{wf_schema}".jobs '  # noqa: S608
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
            claim.flow_id,
        )
        await _finish_root(wf_conn, wf_schema, claim.flow_id, status="crashed")
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [f"{bucket}:0"]
        await runner.tick(claim.flow_id, execute=False)
        assert await _run_shape(wf_conn, wf_schema, claim.flow_id) == [], (
            "FlowRunner.tick ran its sweep arms without reclaiming the orphaned seat"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_eager_release_swallows_transport_but_not_programming_failures() -> None:
    """The node terminal is already durable, so a transport timeout degrades
    to the reclaim backstop; broken code must still fail loudly instead of
    hiding behind that degradation."""
    flow_id = JobId(new_uuid())
    wsql = _wsql("tq_release_failure_policy")
    transport_pool = Mock(spec=asyncpg.Pool)
    transport_pool.acquire.side_effect = TimeoutError("pool checkout timed out")

    await release_run_slots_if_drained(
        cast("asyncpg.Pool", transport_pool), wsql, flow_id, acquire_timeout=0.1
    )

    programming_pool = Mock(spec=asyncpg.Pool)
    programming_pool.acquire.side_effect = RuntimeError("broken release wiring")
    with pytest.raises(RuntimeError, match="broken release wiring"):
        await release_run_slots_if_drained(
            cast("asyncpg.Pool", programming_pool), wsql, flow_id, acquire_timeout=0.1
        )


async def test_the_claim_tail_bounds_its_eager_release_pool_checkout(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A fleet runner's dispatcher bound reaches the eager release too: after
    the node terminal has committed, an exhausted pool must not leave the
    attempt stuck forever in an unbounded checkout."""
    suffix = _suffix()
    name = f"run_reservation_release_timeout_{suffix}"
    app = _guarded_app(name, (f"release-timeout-{suffix}",))
    claim = await FlowRunner(app.get(name), wf_pool, wf_schema).create_flow()
    counter = _RunSlotStatementCounter(wf_pool)
    runner = FlowRunner(app.get(name), counter.pool, wf_schema, acquire_timeout=0.125)

    await runner._release_run_slots_if_drained(claim.flow_id)  # pyright: ignore[reportPrivateUsage]  # Why: the claim tail's production wrapper is the seam that must forward its configured bound.

    assert counter.acquire_timeouts == [0.125]


@pytest.mark.parametrize("operation", ["release", "reclaim"], ids=lambda value: value)
async def test_lifecycle_calls_bound_a_query_that_never_answers(operation: str) -> None:
    """A post-terminal cleanup statement must not outlive its existing bound.

    Checkout can succeed while the statement itself black-holes. The eager
    release degrades to its logged reclaim backstop; the leader's reclaim raises
    the timeout its sweep instrumentation records. Neither may remain pending.
    """

    class _HangingQueryPool:
        def __init__(self) -> None:
            self.query_started = asyncio.Event()

        def acquire(self, *, timeout: float | None = None) -> Any:
            del timeout
            owner = self

            class _Acquire:
                async def __aenter__(self) -> Any:
                    return owner

                async def __aexit__(self, *_exc: object) -> None:
                    return None

            return _Acquire()

        def transaction(self) -> Any:
            class _Tx:
                async def __aenter__(self) -> None:
                    return None

                async def __aexit__(self, *_exc: object) -> None:
                    return None

            return _Tx()

        async def fetch(self, _sql: str, *_args: object) -> list[Any]:
            self.query_started.set()
            await asyncio.Event().wait()
            return []

        async def fetchval(self, _sql: str, *_args: object) -> None:
            self.query_started.set()
            await asyncio.Event().wait()

    pool = _HangingQueryPool()
    flow_id = JobId(new_uuid())
    wsql = _wsql("taskq")

    async def _call() -> object:
        if operation == "release":
            return await release_run_slots_if_drained(
                cast("asyncpg.Pool", pool), wsql, flow_id, acquire_timeout=0
            )
        return await reclaim_dead_run_slots(
            cast("asyncpg.Pool", pool), wsql, batch_size=1, acquire_timeout=0
        )

    task = asyncio.create_task(_call())
    await asyncio.wait_for(pool.query_started.wait(), timeout=1)
    for _ in range(20):
        if task.done():
            break
        await asyncio.sleep(0)
    if not task.done():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        pytest.fail(f"{operation} remained pending after its query deadline")
    if operation == "reclaim":
        with pytest.raises(TimeoutError):
            await task
    else:
        await task


async def test_an_ordinary_workflow_never_touches_the_run_reservation_surface(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """Zero cost for non-adopting workflows: a node terminal in a workflow with
    no ``run_reservations`` issues no run-slot statement at all (while a guarded
    run's does), which is what keeps the eager layer free for everyone else."""
    suffix = _suffix()
    plain_name = f"run_reservation_plain_{suffix}"
    bucket = f"guarded-cost-{suffix}"
    guarded_name = f"run_reservation_guarded_cost_{suffix}"
    plain_app = WorkflowApp()

    @plain_app.actor(queue="default", max_attempts=1)
    async def plain_actor(ctx: StepContext) -> _LeafOut:
        return _LeafOut()

    @plain_app.workflow(plain_name)
    def plain_flow() -> Promise[object]:
        return build(step(plain_actor, key="leaf"))

    guarded_app = _guarded_app(guarded_name, (bucket,))
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _seed_actor_config(wf_conn, wf_schema)

    counter = _RunSlotStatementCounter(wf_pool)
    try:
        plain_claim = await FlowRunner(plain_app.get(plain_name), wf_pool, wf_schema).create_flow()
        assert (
            await _run_node_as_fleet(
                counter.pool, wf_schema, plain_app.get(plain_name), plain_claim.flow_id, worker_id
            )
            == "succeeded"
        ), "the plain run's node must actually execute for the zero-cost claim to mean anything"
        assert counter.statements == 0, (
            f"an ordinary workflow's node terminal issued run-reservation SQL: {counter.samples}"
        )

        guarded_claim = await FlowRunner(
            guarded_app.get(guarded_name), wf_pool, wf_schema
        ).create_flow()
        await acquire_run_reservations(
            wf_pool,
            _wsql(wf_schema),
            flow_id=guarded_claim.flow_id,
            buckets=[_bucket(wf_schema, bucket)],
        )
        counter.reset()
        await _run_node_as_fleet(
            counter.pool,
            wf_schema,
            guarded_app.get(guarded_name),
            guarded_claim.flow_id,
            worker_id,
        )
        assert counter.statements > 0, (
            "the guarded run's node terminal never reached the eager release"
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


class _SingleCheckoutPool:
    """Refuse a second checkout while the real one-connection pool is occupied."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._occupied = False

    def acquire(self, **kwargs: object) -> Any:
        if self._occupied:
            raise RuntimeError("the acquisition attempted a second concurrent pool checkout")
        self._occupied = True
        inner = self._pool.acquire(**kwargs)
        owner = self

        class _Acquire:
            async def __aenter__(self) -> asyncpg.pool.PoolConnectionProxy[asyncpg.Record]:
                try:
                    return await inner.__aenter__()
                except BaseException:
                    owner._occupied = False
                    raise

            async def __aexit__(self, *exc: object) -> object:
                try:
                    return await inner.__aexit__(*exc)
                finally:
                    owner._occupied = False

        return _Acquire()


class _RunSlotStatementCounter:
    """A recording proxy over the real pool: counts the statements that name
    ``reservation_slots`` (the run-reservation statements' table)."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._real_pool = pool
        self.statements = 0
        self.samples: list[str] = []
        self.acquire_timeouts: list[object] = []
        self.pool = cast("asyncpg.Pool", _CountingPool(self))

    def observe(self, sql: str) -> None:
        if "reservation_slots" in sql:
            self.statements += 1
            self.samples.append(sql.splitlines()[0][:120])

    def reset(self) -> None:
        self.statements = 0
        self.samples.clear()


class _CountingPool:
    def __init__(self, owner: _RunSlotStatementCounter) -> None:
        self._owner = owner

    def acquire(self, **kwargs: object) -> object:
        self._owner.acquire_timeouts.append(kwargs.get("timeout"))
        return _CountingAcquire(self._owner, self._owner._real_pool.acquire(**kwargs))  # pyright: ignore[reportPrivateUsage]  # Why: closure over the proxy under test.

    def __getattr__(self, name: str) -> object:
        return getattr(self._owner._real_pool, name)


class _RecordingConn:
    def __init__(self, owner: _RunSlotStatementCounter, conn: asyncpg.Connection) -> None:
        self._owner = owner
        self._conn = conn

    async def execute(self, sql: str, *args: object) -> str:
        self._owner.observe(sql)
        return await self._conn.execute(sql, *args)

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        self._owner.observe(sql)
        return await self._conn.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: object) -> asyncpg.Record | None:
        self._owner.observe(sql)
        return await self._conn.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args: object) -> object:
        self._owner.observe(sql)
        return await self._conn.fetchval(sql, *args)

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class _CountingAcquire:
    def __init__(self, owner: _RunSlotStatementCounter, inner: Any) -> None:
        self._owner = owner
        self._inner = inner

    async def __aenter__(self) -> _RecordingConn:
        conn = await self._inner.__aenter__()
        return _RecordingConn(self._owner, conn)

    async def __aexit__(self, *exc: object) -> object:
        return await self._inner.__aexit__(*exc)


# ── EPQ concurrency fences & edge-case regressions ───────────────────────


async def test_reentry_epq_fence_rejects_slot_stolen_while_waiting(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """When Tx1 steals slot 0 from run_a while run_a's re-entry blocks on the
    slot row, EPQ must reject the stale match rather than admitting run_a
    alongside run_b on a slots=1 bucket."""
    suffix = _suffix()
    bucket = f"epq-reentry-{suffix}"
    run_a = JobId(new_uuid())
    run_b = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, run_a)
    await _seed_root(wf_conn, wf_schema, run_b)
    try:
        wsql = _wsql(wf_schema)
        res = _bucket(wf_schema, bucket, slots=1)
        await acquire_run_reservations(wf_pool, wsql, flow_id=run_a, buckets=[res])

        async with wf_pool.acquire() as tx1, wf_pool.acquire() as tx3:
            async with tx1.transaction():
                # Tx1 locks slot 0 and reassigns it to run_b (uncommitted).
                await tx1.execute(
                    f'UPDATE "{wf_schema}".reservation_slots '  # noqa: S608
                    "SET job_id = $2::uuid, acquired_at = clock_timestamp(), "
                    "    lease_expires_at = NULL, held_by_worker_id = NULL "
                    "WHERE bucket_name = $1 AND slot_index = 0",
                    bucket,
                    run_b,
                )
                # Tx3 runs run_a's re-entry concurrently; under its snapshot
                # slot 0 still reads job_id = run_a, so `held FOR UPDATE`
                # blocks until Tx1 commits.
                reentry_task = asyncio.create_task(
                    tx3.fetchrow(wsql.run_reservation_acquire_bucket, bucket, run_a)
                )
                # Wait until PostgreSQL actually registers Tx3 as waiting on Tx1.
                for _ in range(50):
                    waiting = await wf_conn.fetchval(
                        "SELECT EXISTS ("
                        "  SELECT 1 FROM pg_stat_activity "
                        "  WHERE datname = current_database() "
                        "    AND wait_event_type = 'Lock' "
                        "    AND query LIKE '%reservation_slots%'"
                        ")"
                    )
                    if waiting:
                        break
                    await asyncio.sleep(0.02)
            # Tx1 committed run_b's ownership; Tx3 wakes up and EPQ must reject.
            row = await asyncio.wait_for(reentry_task, timeout=5.0)
            assert row is None

        # Full acquire for run_a must deny and leave run_b as sole holder.
        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(wf_pool, wsql, flow_id=run_a, buckets=[res])
        holder = await wf_conn.fetchval(
            f'SELECT job_id FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE bucket_name = $1 AND slot_index = 0",
            bucket,
        )
        assert holder == run_b
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_post_lock_snapshot_preserves_retried_and_newly_created_live_runs(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Statement 2 of reclaim and steal runs under a post-lock snapshot, so a
    slot locked while stale-dead cannot be cleared or stolen if its holder was
    retried back to running or replaced by a newly created live run."""
    suffix = _suffix()
    bucket_retried = f"epq-retried-{suffix}"
    bucket_new = f"epq-new-{suffix}"
    run_retried = JobId(new_uuid())
    run_dead = JobId(new_uuid())
    run_new = JobId(new_uuid())
    run_rival = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, run_retried)
    await _seed_root(wf_conn, wf_schema, run_dead)
    await _seed_root(wf_conn, wf_schema, run_rival)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=run_retried, buckets=[_bucket(wf_schema, bucket_retried)]
        )
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=run_dead, buckets=[_bucket(wf_schema, bucket_new)]
        )
        await _finish_root(wf_conn, wf_schema, run_retried, status="failed")
        await _finish_root(wf_conn, wf_schema, run_dead, status="failed")

        # Case A: lock dead candidate in tx_reclaim, concurrently retry run_retried
        # back to running (and commit), then run Statement 2 in tx_reclaim.
        async with wf_pool.acquire() as tx_reclaim, tx_reclaim.transaction():
            candidates = await tx_reclaim.fetch(wsql.reclaim_dead_run_slots_lock, 10)
            locked_keys = {(str(r["bucket_name"]), int(r["slot_index"])) for r in candidates}
            assert (bucket_retried, 0) in locked_keys
            await wf_conn.execute(
                f"UPDATE \"{wf_schema}\".jobs SET status = 'running', finished_at = NULL "  # noqa: S608
                "WHERE id = $1::uuid",
                run_retried,
            )
            reclaimed = await tx_reclaim.fetchval(
                wsql.reclaim_locked_dead_run_slots,
                [bucket_retried],
                [0],
            )
            assert reclaimed == 0

        # Case B: newly created run_new steals bucket_new before a rival's
        # claim-locked-slot runs; Statement 2 sees run_new is live and refuses.
        await _seed_root(wf_conn, wf_schema, run_new)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=run_new, buckets=[_bucket(wf_schema, bucket_new)]
        )
        async with wf_pool.acquire() as tx_rival, tx_rival.transaction():
            claimed = await tx_rival.fetchrow(
                wsql.run_reservation_claim_locked_slot, bucket_new, run_rival, 0
            )
            assert claimed is None

        assert (
            await wf_conn.fetchval(
                f'SELECT job_id FROM "{wf_schema}".reservation_slots '  # noqa: S608
                "WHERE bucket_name = $1 AND slot_index = 0",
                bucket_retried,
            )
            == run_retried
        )
        assert (
            await wf_conn.fetchval(
                f'SELECT job_id FROM "{wf_schema}".reservation_slots '  # noqa: S608
                "WHERE bucket_name = $1 AND slot_index = 0",
                bucket_new,
            )
            == run_new
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket_retried, bucket_new)


async def test_eager_release_does_not_strand_seat_on_failed_parent_blocked_join(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A pending join stamped ``blocking_reason = 'failed_parent'`` after a
    parallel branch failure is resolved-blocked, not live work: eager release
    must terminalize the root and free the seat immediately."""
    suffix = _suffix()
    bucket = f"eager-blocked-{suffix}"
    flow_id = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, flow_id)
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=flow_id, buckets=[_bucket(wf_schema, bucket)]
        )
        branch_a = await _seed_running_node(wf_conn, wf_schema, flow_id, step_key="branch_a")
        branch_b = await _seed_running_node(wf_conn, wf_schema, flow_id, step_key="branch_b")
        join_id = await _seed_running_node(
            wf_conn,
            wf_schema,
            flow_id,
            step_key="join_c",
            extra_metadata={"blocking_reason": "failed_parent"},
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $2, finished_at = clock_timestamp() '  # noqa: S608
            "WHERE id = $1::uuid",
            branch_a,
            "failed",
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $2, finished_at = clock_timestamp() '  # noqa: S608
            "WHERE id = $1::uuid",
            branch_b,
            "succeeded",
        )
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'pending', lock_expires_at = NULL "  # noqa: S608
            "WHERE id = $1::uuid",
            join_id,
        )

        assert await wf_conn.fetchval(wsql.run_reservation_live_work, flow_id) is False
        await release_run_slots_if_drained(wf_pool, wsql, flow_id)

        root_status = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1::uuid',  # noqa: S608
            flow_id,
        )
        holder = await wf_conn.fetchval(
            f'SELECT job_id FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE bucket_name = $1 AND slot_index = 0",
            bucket,
        )
        assert root_status == "failed"
        assert holder is None
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_ancestor_chain_sql_handles_null_and_scalar_run_reservations(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """JSON null or scalar ``run_reservations`` stamps on ancestor roots must
    yield empty arrays instead of raising PostgreSQL 22023."""
    parent_id = JobId(new_uuid())
    child_id = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, parent_id)
    await _seed_root(wf_conn, wf_schema, child_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '  # noqa: S608
        "SET metadata = metadata || '{\"run_reservations\": null}'::jsonb "
        "WHERE id = $1::uuid",
        parent_id,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '  # noqa: S608
        "SET metadata = metadata || jsonb_build_object("
        "    'parent_flow_id', $2::text, 'run_reservations', 'not-an-array'::text"
        ") WHERE id = $1::uuid",
        child_id,
        str(parent_id),
    )

    rows = await wf_conn.fetch(_ANCESTOR_CHAIN_SQL.format(schema=wf_schema), child_id, 16)
    assert len(rows) == 2
    assert all(list(row["run_reservations"]) == [] for row in rows)


async def test_deadlock_detection_ignores_draining_slots_outside_the_ancestor_chain(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Surplus held by an unrelated run cannot resolve an ancestor deadlock.

    The parent holds the only seat still covered by the shrunken cap and waits
    for its child. Another run's draining seat will be deleted, not freed, so
    it must not make the child's denial look like ordinary capacity contention.
    """
    suffix = _suffix()
    bucket = f"deadlock-draining-{suffix}"
    parent, child, unrelated = (JobId(new_uuid()) for _ in range(3))
    reservation = _bucket(wf_schema, bucket, slots=2)
    await reservation.ensure_slots(wf_pool)
    for flow_id in (parent, child, unrelated):
        await _seed_root(wf_conn, wf_schema, flow_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '  # noqa: S608
        "SET metadata = metadata || jsonb_build_object('parent_flow_id', $2::text) "
        "WHERE id = $1::uuid",
        child,
        str(parent),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_signals '  # noqa: S608
        "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status, expires_at) "
        "VALUES ($1::uuid, $2::uuid, 'parent_step', $3, 1, $4, 'held', NULL)",
        JobId(new_uuid()),
        parent,
        f"__child__:{child}",
        str(new_uuid()),
    )
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(wf_pool, wsql, flow_id=parent, buckets=[reservation])
        await acquire_run_reservations(wf_pool, wsql, flow_id=unrelated, buckets=[reservation])
        await sync_slots([_bucket(wf_schema, bucket, slots=1)], wf_pool, schema=wf_schema)

        with pytest.raises(ReservationUnavailable):
            await acquire_run_reservations(wf_pool, wsql, flow_id=child, buckets=[reservation])

        assert await blocking_ancestor_roots(wf_pool, wsql, flow_id=child, bucket_name=bucket) == (
            parent,
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket)


async def test_deadlock_probe_excludes_child_self_and_requires_root_coupled_shape(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The ancestor deadlock probe must never report the child flow itself as a
    blocking ancestor, and must not treat a worker-leased slot as a root-coupled
    structural deadlock."""
    suffix = _suffix()
    bucket_self = f"probe-self-{suffix}"
    bucket_leased = f"probe-leased-{suffix}"
    parent_id = JobId(new_uuid())
    child_id = JobId(new_uuid())
    await _seed_root(wf_conn, wf_schema, parent_id)
    await _seed_root(wf_conn, wf_schema, child_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '  # noqa: S608
        "SET metadata = metadata || jsonb_build_object('parent_flow_id', $2::text) "
        "WHERE id = $1::uuid",
        child_id,
        str(parent_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_signals '  # noqa: S608
        "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status, expires_at) "
        "VALUES ($1::uuid, $2::uuid, 'parent_step', $3, 1, $4, 'held', NULL)",
        JobId(new_uuid()),
        parent_id,
        f"__child__:{child_id}",
        str(new_uuid()),
    )
    try:
        wsql = _wsql(wf_schema)
        await acquire_run_reservations(
            wf_pool, wsql, flow_id=child_id, buckets=[_bucket(wf_schema, bucket_self)]
        )
        assert (
            await blocking_ancestor_roots(wf_pool, wsql, flow_id=child_id, bucket_name=bucket_self)
            == ()
        )

        # Seed a worker-leased slot stamped with parent_id (not root-coupled).
        await _bucket(wf_schema, bucket_leased).ensure_slots_on(wf_conn)
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".reservation_slots '  # noqa: S608
            "SET job_id = $2::uuid, held_by_worker_id = $3::uuid, "
            "    lease_expires_at = clock_timestamp() + interval '60 seconds' "
            "WHERE bucket_name = $1 AND slot_index = 0",
            bucket_leased,
            parent_id,
            new_uuid(),
        )
        assert (
            await blocking_ancestor_roots(
                wf_pool, wsql, flow_id=child_id, bucket_name=bucket_leased
            )
            == ()
        )
    finally:
        await _drop_buckets(wf_conn, wf_schema, bucket_self, bucket_leased)
