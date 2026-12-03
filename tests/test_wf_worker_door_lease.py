# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture; every value is $-bound.
"""The PRODUCTION worker door supplies the claim lease a caller-owned emit needs.

Every other test that exercises ``emit_batch(..., conn=...)`` hands the lease
to a ``FlowRunner`` the test constructed itself (``FlowRunner(...,
lock_lease=...)`` in ``test_wf_guarded_barrier_import.py``,
``test_wf_durable_importer_e2e.py``, ``test_wf_chain_barrier_runtime.py``). The
value production supplies is set in exactly one place — ``src/taskq/worker/run.py``'s
consumer chain: ``deps.settings.lock_lease`` → ``execute_flow_job(lock_lease=…)``
→ ``_runner_for(lock_lease=…)`` → ``FlowRunner`` → ``build_step_context`` →
``StepContext._claim_lease``.

This module drives the real ``_dispatch_flow_job`` — the worker's own execution
door — over a ``chain_source`` that emits inside a caller-owned transaction, and
asserts the body completed. Dropping the ``lock_lease=`` argument at the door
turns it red, where every self-built ``FlowRunner`` test would stay green while
every ``conn=`` body in production failed at page one with "no claim lease
reached this context".
"""

from __future__ import annotations

import enum
from datetime import timedelta

import asyncpg
import pytest

from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId, JobRow
from taskq.backend._records import _job_row_from_record
from taskq.settings import WorkerSettings
from taskq.worker.run import _dispatch_flow_job, register_worker
from taskq.workflows import (
    DONE,
    Chain,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
)
from tests.test_wf_run_reservations_fleet_gate import (
    _backend,
    _deps,
    _NoEnqueuer,
    _seam,
)

pytestmark = pytest.mark.integration


class _Outcome(enum.Enum):
    OK = "ok"


class _Handle:
    """The body's own application handle (a body owns its connections)."""

    pool: asyncpg.Pool | None = None
    schema: str = ""


_HANDLE = _Handle()


async def _leaf(ctx: StepContext, item: object) -> _Outcome:
    del ctx, item
    return _Outcome.OK


def _chain() -> Chain:
    return Chain(
        name="review-probe-worker-door-chain",
        start="leaf",
        steps={"leaf": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )


async def _caller_tx_source(ctx: StepContext) -> None:
    """The shipped importer shape: the application write and the page in one
    caller-owned transaction, per page."""
    assert _HANDLE.pool is not None
    async with _HANDLE.pool.acquire() as conn:
        for page in range(2):
            async with conn.transaction():
                await conn.execute(
                    f'INSERT INTO "{_HANDLE.schema}".review_probe_staged (page) VALUES ($1)',  # Why: fixture-owned identifier; the value is $-bound.
                    page,
                )
                await ctx.emit_batch(
                    [
                        chain_start(
                            _chain(),
                            {"page": page},
                            map_index=page,
                            trace_id=f"review-probe-record-{page}",
                        )
                    ],
                    cursor={"page": page},
                    conn=conn,
                )


def _app(name: str) -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[None]:
        return build(chain_source(_chain(), _caller_tx_source, key="src"))

    return app


async def _register_worker(pool: asyncpg.Pool, schema: str, dsn: str) -> JobId:
    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": dsn, "TASKQ_SCHEMA_NAME": schema, "HEARTBEAT_INTERVAL": 0.05}
    )
    return JobId(await register_worker(pool, settings, workflow_execution=True))


async def _seed_actor_config(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # Why: fixture-owned identifier; values are $-bound.
        "ON CONFLICT (actor) DO NOTHING",
        "wf",
        "default",
    )


async def _try_claim_next(pool: asyncpg.Pool, schema: str, worker_id: JobId) -> JobRow | None:
    """The production dispatch SQL's next workflow row, or None when the run
    has no node left to claim (this probe runs no leader sweep, so the root's
    own terminalization leg is out of its path)."""
    rows = await dispatch_batch(
        pool,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=["default"],
        limit_n=1,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=60),
    )
    if not rows:
        return None
    record = await pool.fetchrow(
        f'SELECT * FROM "{schema}".jobs WHERE id = $1',  # Why: fixture-owned identifier.
        dict(rows[0])["id"],
    )
    assert record is not None
    return _job_row_from_record(record)


async def test_the_worker_door_supplies_the_claim_lease_a_caller_owned_emit_needs(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """The settings' ``lock_lease`` reaches the body through the production
    door: the caller-owned pages commit, and the source succeeds."""
    await wf_conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{wf_schema}".review_probe_staged (page bigint NOT NULL)'
    )
    await wf_conn.execute(f'TRUNCATE "{wf_schema}".review_probe_staged')
    await _seed_actor_config(wf_conn, wf_schema)

    name = "review_probe_worker_door_lease_flow"
    compiled = _app(name).get(name)
    _HANDLE.pool = wf_pool
    _HANDLE.schema = wf_schema

    from taskq.workflows import FlowRunner

    runner = FlowRunner(compiled, wf_pool, wf_schema)
    try:
        flow_id = (await runner.create_flow()).flow_id
    finally:
        await runner.aclose()

    worker_id = await _register_worker(wf_pool, wf_schema, pg_dsn)
    deps = _deps(wf_pool, wf_schema)
    assert deps.settings.lock_lease > 0, deps.settings.lock_lease
    backend = _backend(deps)

    outcomes: list[str] = []
    try:
        for _ in range(6):
            job = await _try_claim_next(wf_pool, wf_schema, worker_id)
            if job is None:
                break
            outcomes.append(
                await _dispatch_flow_job(
                    deps=deps,
                    backend=backend,
                    job=job,
                    worker_id=worker_id,
                    enqueuer=_NoEnqueuer(),
                    flow_seam=_seam(),
                )
            )
    finally:
        _HANDLE.pool = None
        _HANDLE.schema = ""

    source = await wf_conn.fetchrow(
        f"SELECT status::text AS status, attempt, error_class, error_message "
        f"FROM \"{wf_schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1::uuid "
        "AND step_key = 'src'",
        flow_id,
    )
    assert source is not None, "the run created no source row"
    assert source["status"] == "succeeded", (
        "the production worker door did not hand the settings' claim lease to the "
        "runner, so the caller-owned page refused: "
        f"{dict(source)} (outcomes={outcomes})"
    )
    staged = await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".review_probe_staged')
    assert int(staged) == 2, f"the caller-owned pages did not commit: {staged}"
