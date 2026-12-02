"""The two features of this change meeting the run-reservation seat on one run.

The requester's rebase question: does a run that adopted ``run_reservations``
(the strict-exclusion seat, ``#816``) still behave when its graph also carries
this change's surfaces — a streaming ``chain_source`` that emits inside its OWN
caller-owned transaction (``conn=``), an all-emitted ``chain_barrier``, and a
downstream commit step? Nothing here is self-assembled: the run is created by
``FlowRunner.create_flow``, its seat is taken by the production
``acquire_run_reservations``, every node is claimed through the production
strict-FIFO dispatch statement and executed by ``run_fleet_claimed_step`` (the
fleet door, which is the only door a guarded run may execute through), and the
assertions read PostgreSQL rows.
"""

# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.

from __future__ import annotations

import enum
import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.settings import WorkerSettings
from taskq.worker.run import register_worker
from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    FlowRunner,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    step,
)
from taskq.workflows._run_reservations import acquire_run_reservations
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration

#: The claim lease the dispatch statement grants, threaded to the runner so a
#: caller-owned emit re-stamps the source row with the lease it was claimed
#: under.
_LEASE = timedelta(seconds=30)

#: The records the source emits, one per page.
_PAGES: tuple[tuple[int, ...], ...] = ((0,), (1,))

BUCKET_SUFFIX = new_uuid().hex[:10]
COMMIT_KEY = "commit_import"


class _Stage(enum.Enum):
    OK = "ok"


class _Importer:
    """The body's own application handle: a workflow body owns its connection;
    the runner hands it only the workflow context."""

    pool: asyncpg.Pool | None = None
    schema: str = ""


_IMPORTER = _Importer()


async def _normalize(ctx: StepContext, item: object) -> _Stage:
    return _Stage.OK


def _chain() -> Chain:
    return Chain(
        name="guarded-importer-chain",
        start="normalize",
        steps={
            "normalize": Step(body=_normalize, outcomes=_Stage, route=Route({_Stage.OK: DONE})),
        },
    )


async def _caller_tx_import(ctx: StepContext) -> None:
    """One caller-owned transaction per page: the application row and the
    page's chain start commit together."""
    assert _IMPORTER.pool is not None
    async with _IMPORTER.pool.acquire() as conn:
        for page, records in enumerate(_PAGES):
            async with conn.transaction():
                await conn.execute(
                    f'INSERT INTO "{_IMPORTER.schema}".guarded_staged (record_no) VALUES ($1)',
                    records[0],
                )
                await ctx.emit_batch(
                    [
                        chain_start(
                            _chain(),
                            {"record_no": record_no},
                            map_index=record_no,
                            trace_id=f"guarded-{record_no}",
                        )
                        for record_no in records
                    ],
                    cursor={"page": page},
                    conn=conn,
                )


async def _commit_import(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    return summary.model_dump()


def _app(name: str, bucket: str) -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(name, run_reservations=(bucket,), max_in_flight=4)  # pyright: ignore[reportArgumentType]  # Why: a tuple of bucket names is the declaration.
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain(), _caller_tx_import, key="import")
        return build(step(_commit_import, chain_barrier(src), key=COMMIT_KEY))

    return app


async def _seat(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> list[str]:
    """Every ``reservation_slots`` row this run holds, as ``bucket:slot``."""
    rows = await conn.fetch(
        f'SELECT bucket_name, slot_index FROM "{schema}".reservation_slots '
        "WHERE job_id = $1 ORDER BY bucket_name, slot_index",
        flow_id,
    )
    return [f"{row['bucket_name']}:{row['slot_index']}" for row in rows]


async def _register_capable_worker(pool: asyncpg.Pool, schema: str, pg_dsn: str) -> JobId:
    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": pg_dsn, "TASKQ_SCHEMA_NAME": schema, "HEARTBEAT_INTERVAL": 0.05}
    )
    return JobId(await register_worker(pool, settings, workflow_execution=True))


async def _run_one_node(
    pool: asyncpg.Pool,
    schema: str,
    compiled: Any,
    flow_id: JobId,
    worker_id: JobId,
) -> str:
    """Claim one pending node through the production dispatch statement and run
    it through the fleet door, with the worker's claim lease wired."""
    rows = await dispatch_batch(
        pool,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=["default"],
        limit_n=1,
        worker_id=worker_id,
        lock_lease=_LEASE,
    )
    assert rows, "no workflow node was dispatchable — the run is not making progress"
    row = dict(rows[0])
    runner = FlowRunner(compiled, pool, schema, worker_id=worker_id, lock_lease=_LEASE)
    try:
        return await runner.run_fleet_claimed_step(
            flow_id,
            row,
            attempt=row["attempt"],
            claim_epoch=row["claim_epoch"],
            cancel_state=None,
        )
    finally:
        await runner.aclose()


async def test_a_guarded_run_drains_its_caller_owned_chain_and_frees_its_seat(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """Both feature sets on one run: the strict-exclusion seat is taken at the
    production door, the streaming source emits each page inside its own
    caller-owned transaction, the all-emitted barrier releases once the chain
    drains and hands its account to the downstream commit, and the seat is
    freed by the node that ends the run."""
    bucket = f"guarded-barrier-{BUCKET_SUFFIX}"
    name = f"guarded_barrier_import_{BUCKET_SUFFIX}"
    await wf_conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{wf_schema}".guarded_staged (record_no bigint NOT NULL)'
    )
    await wf_conn.execute(f'TRUNCATE "{wf_schema}".guarded_staged')
    await ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    ).ensure_slots(wf_pool)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".actor_config (actor, queue) VALUES ($1, $2) '
        "ON CONFLICT (actor) DO NOTHING",
        "wf",
        "default",
    )

    app = _app(name, bucket)
    compiled = app.get(name)
    _IMPORTER.pool = wf_pool
    _IMPORTER.schema = wf_schema
    runner = FlowRunner(compiled, wf_pool, wf_schema, lock_lease=_LEASE)
    try:
        claim = await runner.create_flow()
        flow_id = claim.flow_id
        worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
        await acquire_run_reservations(
            wf_pool,
            render_workflow_sql(wf_schema),
            flow_id=flow_id,
            buckets=[
                ConcurrencyReservation(
                    name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
                )
            ],
        )
        assert await _seat(wf_conn, wf_schema, flow_id) == [f"{bucket}:0"], (
            "the guarded run does not hold its strict-exclusion seat"
        )

        for _ in range(12):
            status = await _root_status(wf_conn, wf_schema, flow_id)
            if status != "running":
                break
            await _run_one_node(wf_pool, wf_schema, compiled, flow_id, worker_id)

        assert await _root_status(wf_conn, wf_schema, flow_id) == "succeeded"

        # ── the barrier: released once, its account handed downstream ─────
        barrier = await wf_conn.fetchrow(
            f'SELECT id, status::text AS status, deps_pending, metadata FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'import.barrier'",
            flow_id,
        )
        assert barrier is not None, "the create wrote no barrier row"
        assert (barrier["status"], barrier["deps_pending"]) == ("succeeded", 0), dict(barrier)
        fires = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_join_fire WHERE join_job_id = $1',
            barrier["id"],
        )
        assert int(fires) == 1, "the barrier was not released exactly once"

        commit = await wf_conn.fetchrow(
            f'SELECT status::text AS status, result FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = $2",
            flow_id,
            COMMIT_KEY,
        )
        assert commit is not None and commit["status"] == "succeeded", dict(commit or {})
        result = commit["result"]
        document = json.loads(result) if isinstance(result, str) else result
        assert isinstance(document, dict), document
        assert document.get("value") == {
            "source_key": "import",
            "emitted_records": len(_PAGES),
            "succeeded_records": len(_PAGES),
            "failed_records": 0,
            "cancelled_records": 0,
            "cursor": {"page": len(_PAGES) - 1},
        }, dict(document)

        # ── the application side: one committed row per emitted record ────
        staged = await wf_conn.fetch(
            f'SELECT record_no FROM "{wf_schema}".guarded_staged ORDER BY record_no'
        )
        assert [int(row["record_no"]) for row in staged] == [0, 1], (
            "the caller-owned pages did not commit their application rows"
        )

        # ── the seat: freed by the node that ended the run ────────────────
        assert await _seat(wf_conn, wf_schema, flow_id) == [], (
            "the guarded run kept its strict-exclusion seat after terminalizing"
        )
        cleared = await wf_conn.fetchrow(
            f'SELECT job_id, acquired_at FROM "{wf_schema}".reservation_slots '
            "WHERE bucket_name = $1",
            bucket,
        )
        assert cleared is not None and cleared["job_id"] is None, dict(cleared or {})
        assert cleared is not None and cleared["acquired_at"] is None, dict(cleared or {})
    finally:
        await runner.aclose()
        _IMPORTER.pool = None
        _IMPORTER.schema = ""
        await wf_conn.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',
            bucket,
        )


async def _root_status(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> str:
    raw = await conn.fetchval(
        f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert isinstance(raw, str)
    return raw
