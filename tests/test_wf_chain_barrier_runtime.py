# ruff: noqa: S608  # Why: test-only throwaway schema identifier; all values are $N-bound.
"""Runtime behavioral tests for ``chain_barrier`` against PostgreSQL."""

from __future__ import annotations

import asyncio
import enum
import json
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.retry import RetryPolicy
from taskq.testing.assertions import wait_for_condition
from taskq.workflows import (
    Chain,
    ChainBarrierSummary,
    Done,
    ExecutionPolicy,
    FlowRunner,
    Promise,
    Refine,
    RetrySpec,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    loop,
    retry_workflow_node,
    step,
)
from taskq.workflows import engine as engine_module
from taskq.workflows._barrier import (
    BarrierSettle,
    settle_chain_barriers,
    stamp_failed_chain_barrier,
    sweep_chain_barriers,
)
from taskq.workflows._emit import observe_emit_capacity
from taskq.workflows.chain import DONE
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration

_BARRIER = "src.barrier"
_COMMIT = "commit"
_ONE_SHOT = ExecutionPolicy(retry=RetrySpec(policy=RetryPolicy(max_attempts=1)))


class _Outcome(enum.Enum):
    OK = "ok"
    SPARSE = "sparse"


async def _ok_leaf(ctx: StepContext, item: object) -> _Outcome:
    return _Outcome.OK


async def _commit(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    return summary.model_dump()


async def _commit_pair(
    ctx: StepContext, left: ChainBarrierSummary, right: ChainBarrierSummary
) -> dict[str, object]:
    return {"left": left.emitted_records, "right": right.emitted_records}


def _chain(
    name: str,
    body: Callable[..., Awaitable[Any]] = _ok_leaf,
    policy: ExecutionPolicy | None = None,
    *,
    start: str = "leaf",
) -> Chain:
    return Chain(
        name=name,
        start=start,
        steps={
            start: Step(
                body=body,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE, _Outcome.SPARSE: DONE}),
                policy=policy,
            )
        },
    )


def _source(chain: Chain, records: Sequence[dict[str, object]], page: int = 0) -> Any:
    async def body(ctx: StepContext) -> None:
        items = [
            chain_start(chain, r, map_index=int(r["index"]), trace_id=f"r-{int(r['index'])}")
            for r in records
        ]
        await ctx.emit_batch(items, cursor={"page": page})

    return body


async def _crash_between_tx1_and_tx2(
    runner: FlowRunner,
    flow_id: JobId,
    monkeypatch: pytest.MonkeyPatch,
    *,
    step_key: str = "leaf",
) -> None:
    """Run one claimable row whose tx2 dies, leaving its barrier armed.

    The crash window the healer exists for: tx1 commits the chain row's terminal
    and the settling tx2 never does, so the barrier is still armed with a
    drained chain. monkeypatch restores the runner afterwards.
    """
    orig_tx2 = engine_module._run_tx2  # pyright: ignore[reportPrivateUsage]

    async def dead_tx2(*args: object, **kwargs: object) -> Any:
        raise RuntimeError("crash between tx1 and tx2")

    monkeypatch.setattr(engine_module, "_run_tx2", dead_tx2)
    try:
        row = next(
            claimable
            for claimable in await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]  # Why: the claimable read IS the driver's own entry point under test.
            if claimable["step_key"] == step_key
        )
        with pytest.raises(RuntimeError, match="crash between tx1 and tx2"):
            await runner._run_node(flow_id, row, run_priority=None)  # pyright: ignore[reportPrivateUsage]
    finally:
        monkeypatch.setattr(engine_module, "_run_tx2", orig_tx2)


def _runner(name: str, chain: Chain, src_body: Any, pool: asyncpg.Pool, schema: str) -> FlowRunner:
    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[dict[str, object]]:
        return build(
            step(_commit, chain_barrier(chain_source(chain, src_body, key="src")), key=_COMMIT)
        )

    return FlowRunner(app.get(name), pool, schema)


async def _rows(conn: asyncpg.Connection, schema: str, flow_id: Any) -> list[dict[str, Any]]:
    raw = await conn.fetch(
        f"SELECT id, step_key, map_index, status, actor, queue, deps_pending, metadata, result, error_class "
        f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
        flow_id,
    )
    return [
        {
            **dict(r),
            "metadata": json.loads(r["metadata"])
            if isinstance(r["metadata"], str)
            else r["metadata"],
            "result": json.loads(r["result"]) if isinstance(r["result"], str) else r["result"],
        }
        for r in raw
    ]


def _by(rows: Sequence[dict[str, Any]], key: str) -> list[dict[str, Any]]:
    return [r for r in rows if r["step_key"] == key]


async def _fires(conn: asyncpg.Connection, schema: str, barrier_id: Any) -> int:
    q = f'SELECT count(*) FROM "{schema}".wf_join_fire WHERE join_job_id = $1'
    return int(await conn.fetchval(q, barrier_id))


async def _runs(conn: asyncpg.Connection, schema: str, flow_id: Any) -> int:
    q = f'SELECT count(*) FROM "{schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2'
    return int(await conn.fetchval(q, flow_id, _BARRIER))


def _summary(row: dict[str, Any]) -> dict[str, Any]:
    assert isinstance(row["result"], dict) and isinstance(row["result"]["value"], dict)
    return row["result"]["value"]


async def _tick_nodes(
    runner: FlowRunner,
    flow_id: JobId,
    count: int,
    conn: asyncpg.Connection,
    schema: str,
    *,
    key: str = "leaf",
) -> None:
    for _ in range(100):
        if len(_by(await _rows(conn, schema, flow_id), key)) == count:
            return
        await runner.tick(flow_id)
    raise AssertionError(f"expected {count} {key} rows")


async def test_branching_chain_arms_and_settles_barrier_exactly_once(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    async def screen(ctx: StepContext, item: object) -> _Outcome:
        return _Outcome.SPARSE if isinstance(item, dict) and item.get("sparse") else _Outcome.OK

    chain = Chain(
        name="barrier-branching",
        start="screen",
        steps={
            "screen": Step(
                body=screen,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: "enrich", _Outcome.SPARSE: DONE}),
            ),
            "enrich": Step(
                body=_ok_leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE, _Outcome.SPARSE: DONE}),
            ),
        },
    )
    recs = [
        {"index": 40_000, "sparse": False},
        {"index": 40_001, "sparse": True},
        {"index": 40_002, "sparse": False},
    ]
    runner = _runner("barrier_branch", chain, _source(chain, recs), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    armed = _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]
    assert (armed["status"], armed["deps_pending"]) == ("pending", 1)
    assert armed["metadata"]["blocking_reason"] == "chain_barrier"

    # The armed barrier and its downstream consumer are exactly two blocked
    # nodes for THIS workflow; other fixture rows cannot inflate the gauge.
    from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL

    blocked = await wf_conn.fetchval(
        f"SELECT count FROM ({WORKFLOW_PROGRESS_SQL.format(schema=wf_schema)}) progress "
        "WHERE workflow = $1 AND state = 'blocked'",
        "barrier_branch",
    )
    assert blocked == 2, blocked

    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by(rows, _BARRIER)[0]
    assert (barrier["status"], barrier["deps_pending"]) == ("succeeded", 0)
    assert "blocking_reason" not in barrier["metadata"]
    assert await _fires(wf_conn, wf_schema, barrier["id"]) == 1
    assert await _runs(wf_conn, wf_schema, flow_id) == 1
    assert _summary(_by(rows, _COMMIT)[0]) == {
        "source_key": "src",
        "emitted_records": 3,
        "succeeded_records": 3,
        "failed_records": 0,
        "cancelled_records": 0,
        "cursor": {"page": 0},
    }
    assert _by(rows, "__flow__")[0]["status"] == "succeeded"

    # A second flow over the same branching chain loses record 40_000's screen
    # row while its enrich row survives: conservation must fail closed.
    conservation = _runner(
        "conservation_flow", chain, _source(chain, [recs[0], recs[2]]), wf_pool, wf_schema
    )
    lost_flow = (await conservation.create_flow()).flow_id
    await _tick_nodes(conservation, lost_flow, 2, wf_conn, wf_schema, key="enrich")
    deleted = await wf_conn.execute(
        f'DELETE FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'screen' AND map_index = 40000",
        lost_flow,
    )
    assert deleted == "DELETE 1"
    assert await conservation.drive(lost_flow, tick=0.0, max_ticks=200) == "terminal"
    lost_rows = await _rows(wf_conn, wf_schema, lost_flow)
    lost_barrier = _by(lost_rows, _BARRIER)[0]
    assert (lost_barrier["status"], lost_barrier["error_class"]) == (
        "failed",
        "ChainBarrierConservationError",
    ), lost_barrier
    assert _by(lost_rows, "__flow__")[0]["status"] == "failed"
    lost_commit = _by(lost_rows, _COMMIT)[0]
    assert (lost_commit["status"], lost_commit["result"]) == ("pending", None)


async def test_barrier_persists_and_executes_with_the_sources_nondefault_placement(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """The inherited actor/queue reach the durable barrier and its real execution."""
    chain = _chain("barrier-placement")
    app = WorkflowApp()

    @app.workflow("barrier_placement")
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(
            chain,
            _source(chain, [{"index": 0}]),
            key="src",
            actor="import-runner",
            queue="import-q",
        )
        return build(step(_commit, chain_barrier(src), key=_COMMIT))

    runner = FlowRunner(app.get("barrier_placement"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await runner.drive(flow_id, tick=0.0, max_ticks=100) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    for key in ("src", _BARRIER):
        row = _by(rows, key)[0]
        assert (row["actor"], row["queue"]) == ("import-runner", "import-q"), row
    barrier = _by(rows, _BARRIER)[0]
    assert barrier["status"] == "succeeded", barrier
    assert _summary(_by(rows, _COMMIT)[0])["emitted_records"] == 1


async def test_concurrent_leaves_and_epq_fence_race_settle_once(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    chain = _chain("barrier-race")
    runner = _runner(
        "barrier_race", chain, _source(chain, [{"index": 0}, {"index": 1}]), wf_pool, wf_schema
    )
    flow_id = (await runner.create_flow()).flow_id
    await _tick_nodes(runner, flow_id, 2, wf_conn, wf_schema)
    leaves = [r for r in await runner._claimable(flow_id) if r["step_key"] == "leaf"]  # pyright: ignore[reportPrivateUsage]
    assert len(leaves) == 2
    await asyncio.gather(*(runner._run_node(flow_id, r, run_priority=None) for r in leaves))  # pyright: ignore[reportPrivateUsage]

    barrier = _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]
    assert (barrier["status"], barrier["deps_pending"]) == ("pending", 0)
    assert await _fires(wf_conn, wf_schema, barrier["id"]) == 1
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    assert await _fires(wf_conn, wf_schema, barrier["id"]) == 1
    assert await _runs(wf_conn, wf_schema, flow_id) == 1

    # EPQ safety: a waiting release behind a committed flow_dead fence must not overwrite it.
    dead_id = (await runner.create_flow()).flow_id
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded' "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
        dead_id,
    )
    b_id = JobId(_by(await _rows(wf_conn, wf_schema, dead_id), _BARRIER)[0]["id"])
    wsql = render_workflow_sql(wf_schema)
    async with wf_pool.acquire() as fencer, wf_pool.acquire() as releaser, releaser.transaction():
        task: asyncio.Task[Any] | None = None
        try:
            async with fencer.transaction():
                await fencer.execute(
                    f"UPDATE \"{wf_schema}\".jobs SET status = 'failed' WHERE id = $1", dead_id
                )
                fenced = await settle_chain_barriers(fencer, wsql, [b_id], seat="reactive")
                assert fenced.fenced_flow_dead == 1
                fxid = await fencer.fetchval("SELECT pg_current_xact_id()::xid::text")
                rpid = await releaser.fetchval("SELECT pg_backend_pid()")
                task = asyncio.create_task(
                    settle_chain_barriers(releaser, wsql, [b_id], seat="reactive")
                )

                async def _blocked() -> bool:
                    return bool(
                        await wf_conn.fetchval(
                            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'transactionid' "
                            "AND NOT granted AND transactionid::text = $1 AND pid = $2)",
                            fxid,
                            rpid,
                        )
                    )

                await wait_for_condition(_blocked, description="releaser blocked", timeout=10.0)
            late = await asyncio.wait_for(task, timeout=10.0)
            assert (late.released, late.fenced) == (0, 0)
        finally:
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    b_row = _by(await _rows(wf_conn, wf_schema, dead_id), _BARRIER)[0]
    assert b_row["metadata"]["blocking_reason"] == "flow_dead"
    assert await _fires(wf_conn, wf_schema, b_id) == 0


async def test_zero_record_source_settles_barrier_with_empty_summary(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    async def empty(ctx: StepContext) -> None:
        assert await ctx.cursor() == {}

    runner = _runner("barrier_empty", _chain("barrier-empty"), empty, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(rows, _BARRIER)[0]["status"] == "succeeded"
    assert await _fires(wf_conn, wf_schema, _by(rows, _BARRIER)[0]["id"]) == 1
    assert _summary(_by(rows, _COMMIT)[0]) == {
        "source_key": "src",
        "emitted_records": 0,
        "succeeded_records": 0,
        "failed_records": 0,
        "cancelled_records": 0,
        "cursor": {},
    }


async def test_failed_chain_step_fences_then_operator_retry_reopens_barrier(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    poisoned = {"index": 1}

    async def boom(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and item == poisoned:
            raise RuntimeError("poison record")
        return _Outcome.OK

    chain = _chain("barrier-fail", body=boom, policy=_ONE_SHOT)
    runner = _runner(
        "barrier_fail", chain, _source(chain, [{"index": 0}, poisoned]), wf_pool, wf_schema
    )
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by(rows, _BARRIER)[0]
    failed = [r for r in _by(rows, "leaf") if r["status"] == "failed"]
    assert len(failed) == 1
    assert barrier["metadata"]["blocking_reason"] == "failed_parent"
    assert barrier["metadata"]["failed_step"] == "leaf"
    assert barrier["metadata"]["failed_parent"] == str(failed[0]["id"])
    assert sorted(r["status"] for r in _by(rows, "leaf")) == ["failed", "succeeded"]
    assert await _fires(wf_conn, wf_schema, barrier["id"]) == 0
    assert _by(rows, _COMMIT)[0]["status"] == "pending"
    root = _by(rows, "__flow__")[0]
    assert root["status"] == "failed"
    assert root["error_class"] == "UnabsorbedNodeFailure"

    poisoned.clear()
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="leaf") == 1
    )
    mid = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(mid, _BARRIER)[0]["metadata"]["blocking_reason"] == "chain_barrier"
    assert _by(mid, _COMMIT)[0]["metadata"]["blocking_reason"] == "join"

    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert await _fires(wf_conn, wf_schema, _by(rows, _BARRIER)[0]["id"]) == 1
    summary = _summary(_by(rows, _COMMIT)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (2, 2)
    assert _by(rows, "__flow__")[0]["status"] == "succeeded"


async def test_failed_source_drains_emitted_siblings_and_fences_barrier(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A source failure fences the barrier without cancelling emitted work."""
    chain = _chain("barrier-source-failure")

    async def fail_after_page(ctx: StepContext) -> None:
        items = [
            chain_start(chain, {"index": index}, map_index=index, trace_id=f"s-{index}")
            for index in range(2)
        ]
        await ctx.emit_batch(items, cursor={"page": 0})
        raise RuntimeError("source failed after its page committed")

    app = WorkflowApp()

    @app.workflow("barrier_source_failure")
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(chain, fail_after_page, key="src", policy=_ONE_SHOT)
        return build(step(_commit, chain_barrier(src), key=_COMMIT))

    runner = FlowRunner(app.get("barrier_source_failure"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(rows, "src")[0]["error_class"] == "RuntimeError"
    assert [row["status"] for row in _by(rows, "leaf")] == ["succeeded", "succeeded"]
    barrier = _by(rows, _BARRIER)[0]
    assert barrier["status"] == "pending"
    assert barrier["metadata"]["blocking_reason"] == "failed_parent"
    assert _by(rows, _COMMIT)[0]["status"] == "pending"
    root = _by(rows, "__flow__")[0]
    assert (root["status"], root["error_class"]) == ("failed", "UnabsorbedNodeFailure")


async def test_loop_composition_keeps_barrier_armed_across_iterations(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    chain = _chain("barrier-loop")

    async def prep(ctx: StepContext, carry: int) -> Done[int] | Refine[int]:
        return Done(carry) if carry >= 2 else Refine(carry + 1)

    async def emit_n(ctx: StepContext, count: int) -> None:
        items = [
            chain_start(chain, {"index": i}, map_index=i, trace_id=f"l-{i}") for i in range(count)
        ]
        await ctx.emit_batch(items, cursor={"count": count})

    app = WorkflowApp()

    @app.workflow("barrier_loop")
    def flow() -> Promise[dict[str, object]]:
        n = loop("prep", prep, initial=0, max_iterations=4)
        return build(
            step(_commit, chain_barrier(chain_source(chain, emit_n, n, key="src")), key=_COMMIT)
        )

    runner = FlowRunner(app.get("barrier_loop"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.tick(flow_id)
    mid = _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]
    assert (mid["status"], mid["deps_pending"]) == ("pending", 1)
    assert mid["metadata"]["blocking_reason"] == "chain_barrier"
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert await _fires(wf_conn, wf_schema, _by(rows, _BARRIER)[0]["id"]) == 1
    s = _summary(_by(rows, _COMMIT)[0])
    assert (s["emitted_records"], s["succeeded_records"], s["cursor"]) == (2, 2, {"count": 2})


async def test_healer_sweep_settles_eligible_barrier_after_missed_inline_settle(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    chain = _chain("barrier-healer")
    runner = _runner("barrier_healer", chain, _source(chain, [{"index": 0}]), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await _tick_nodes(runner, flow_id, 1, wf_conn, wf_schema)

    await _crash_between_tx1_and_tx2(runner, flow_id, monkeypatch)

    before = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(before, "leaf")[0]["status"] == "succeeded"
    assert _by(before, _BARRIER)[0]["metadata"]["blocking_reason"] == "chain_barrier"
    assert await _fires(wf_conn, wf_schema, _by(before, _BARRIER)[0]["id"]) == 0

    healed = await sweep_chain_barriers(wf_conn, render_workflow_sql(wf_schema), batch_size=10)
    assert healed.released == 1
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(rows, "__flow__")[0]["status"] == "succeeded"
    assert _summary(_by(rows, _COMMIT)[0])["succeeded_records"] == 1


async def test_end_to_end_durable_importer_with_caller_tx_and_barrier_commit(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    await wf_conn.execute(
        f'CREATE TABLE "{wf_schema}".import_stage '
        "(item_id int PRIMARY KEY, processed boolean NOT NULL DEFAULT false)"
    )
    await wf_conn.execute(f'CREATE TABLE "{wf_schema}".import_committed (item_id int PRIMARY KEY)')

    async def process_item(ctx: StepContext, item: object) -> _Outcome:
        assert isinstance(item, dict)
        async with wf_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{wf_schema}".import_stage SET processed = true WHERE item_id = $1',
                int(item["index"]),
            )
        return _Outcome.OK

    chain = _chain("importer-chain", body=process_item)

    async def staged_source(ctx: StepContext) -> None:
        for page_no, batch in enumerate(((0, 1), (2, 3))):
            async with wf_pool.acquire() as conn, conn.transaction():
                if int((await ctx.cursor(conn=conn)).get("page", -1)) >= page_no:
                    continue
                await conn.executemany(
                    f'INSERT INTO "{wf_schema}".import_stage (item_id) VALUES ($1) '
                    "ON CONFLICT (item_id) DO NOTHING",
                    [(idx,) for idx in batch],
                )
                items = [
                    chain_start(chain, {"index": i}, map_index=i, trace_id=f"i-{i}") for i in batch
                ]
                await ctx.emit_batch(items, cursor={"page": page_no}, conn=conn)

    async def atomic_commit(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, int]:
        assert (summary.emitted_records, summary.succeeded_records) == (4, 4)
        async with wf_pool.acquire() as conn, conn.transaction():
            inserted = await conn.fetch(
                f'INSERT INTO "{wf_schema}".import_committed (item_id) '
                f'SELECT item_id FROM "{wf_schema}".import_stage WHERE processed '
                "ON CONFLICT (item_id) DO NOTHING RETURNING item_id"
            )
        return {"committed": len(inserted), "cursor_page": int(summary.cursor["page"])}

    app = WorkflowApp()

    @app.workflow("durable_importer", max_in_flight=4)
    def flow() -> Promise[dict[str, int]]:
        src = chain_source(chain, staged_source, key="src")
        return build(step(atomic_commit, chain_barrier(src), key=_COMMIT))

    async with FlowRunner(
        app.get("durable_importer"), wf_pool, wf_schema, lock_lease=timedelta(seconds=60)
    ) as runner:
        flow_id = (await runner.create_flow()).flow_id
        assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(rows, "__flow__")[0]["status"] == "succeeded"
    assert await _fires(wf_conn, wf_schema, _by(rows, _BARRIER)[0]["id"]) == 1
    committed = await wf_conn.fetch(
        f'SELECT item_id FROM "{wf_schema}".import_committed ORDER BY item_id'
    )
    assert [int(r["item_id"]) for r in committed] == [0, 1, 2, 3]


async def test_armed_barrier_capacity_exemption_recharges_after_release_at_tight_bound(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """An armed wait does not consume the chain's only slot; release re-charges it.

    With ``max_in_flight=1``, counting the barrier and its consumer while armed
    would park the source behind rows that cannot run. Once the barrier releases,
    both are real pending work again and must return to the derived charge.
    """
    chain = _chain("barrier-tight-capacity")
    app = WorkflowApp()

    @app.workflow("barrier_tight_capacity", max_in_flight=1)
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(chain, _source(chain, [{"index": 0}]), key="src")
        return build(step(_commit, chain_barrier(src), key=_COMMIT))

    runner = FlowRunner(app.get("barrier_tight_capacity"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    async def live_rows() -> int:
        return (await observe_emit_capacity(wf_conn, runner.wsql, flow_id=flow_id)).live_rows

    assert await live_rows() == 1  # only the source; the barrier and consumer are exempt
    source = next(row for row in await runner._claimable(flow_id) if row["step_key"] == "src")  # pyright: ignore[reportPrivateUsage]
    await runner._run_node(flow_id, source, run_priority=None)  # pyright: ignore[reportPrivateUsage]
    assert await live_rows() == 1  # the emitted leaf; the still-armed waits stay exempt

    leaf = next(row for row in await runner._claimable(flow_id) if row["step_key"] == "leaf")  # pyright: ignore[reportPrivateUsage]
    await runner._run_node(flow_id, leaf, run_priority=None)  # pyright: ignore[reportPrivateUsage]
    barrier = _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]
    assert (barrier["status"], barrier["deps_pending"]) == ("pending", 0)
    assert await live_rows() == 2  # the released barrier and its consumer now charge

    assert await runner.drive(flow_id, tick=0.0, max_ticks=100) == "terminal"
    assert _by(await _rows(wf_conn, wf_schema, flow_id), "__flow__")[0]["status"] == "succeeded"


def test_the_conservation_refusal_is_public_and_lands_deterministically() -> None:
    """A non-reconciling chain's refusal is a public error and never spends the ladder."""
    from taskq.workflows import ChainBarrierConservationError
    from taskq.workflows.api._runner_ladder import _deterministic_classes  # pyright: ignore[reportPrivateUsage]  # Why: the registration IS the contract under test.

    assert ChainBarrierConservationError in _deterministic_classes()


async def test_barrier_episode_change_clears_stale_failed_attribution(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """Reopening a ``failed_parent`` barrier and later fencing it ``flow_dead``
    must not retain stale ``failed_parent`` / ``failed_step`` keys from the prior
    episode."""
    poisoned = {"index": 1}

    async def boom(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and item == poisoned:
            raise RuntimeError("poison record")
        return _Outcome.OK

    async def unrelated(ctx: StepContext) -> None:
        return None

    chain = _chain("barrier-episode-clear", body=boom, policy=_ONE_SHOT)
    app = WorkflowApp()

    @app.workflow("barrier_episode_clear")
    def flow() -> Promise[dict[str, object]]:
        return build(
            step(
                _commit,
                chain_barrier(
                    chain_source(chain, _source(chain, [{"index": 0}, poisoned]), key="src")
                ),
                key=_COMMIT,
            ),
            step(unrelated, key="unrelated", max_attempts=1),
        )

    runner = FlowRunner(app.get("barrier_episode_clear"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"

    ep1 = _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]
    assert ep1["metadata"]["blocking_reason"] == "failed_parent"
    assert ep1["metadata"]["failed_step"] == "leaf"
    assert ep1["metadata"].get("failed_parent") is not None

    poisoned.clear()
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="leaf") == 1
    )
    reopened = _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]
    assert reopened["metadata"]["blocking_reason"] == "chain_barrier"
    assert "failed_parent" not in reopened["metadata"], reopened["metadata"]
    assert "failed_step" not in reopened["metadata"], reopened["metadata"]

    # Episode 2: an unrelated branch kills the run while the chain has no failure.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1', flow_id, "failed"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'unrelated'",
        flow_id,
        "failed",
    )
    wsql = render_workflow_sql(wf_schema)
    async with wf_pool.acquire() as settle_conn, settle_conn.transaction():
        settled = await settle_chain_barriers(
            settle_conn, wsql, [JobId(reopened["id"])], seat="reactive"
        )
    assert (settled.released, settled.fenced_flow_dead) == (0, 1), settled

    ep2 = _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]
    assert ep2["metadata"]["blocking_reason"] == "flow_dead"
    assert "failed_parent" not in ep2["metadata"], ep2["metadata"]
    assert "failed_step" not in ep2["metadata"], ep2["metadata"]


async def test_cancelled_source_dead_fence_does_not_wedge_run_after_unrelated_retry(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """Retrying an unrelated failed branch when a ``flow_dead`` barrier's source
    is ``cancelled`` must never leave the root ``running`` with an unsettable
    armed barrier.

    The barrier takes the sweep's established cancelled-parent disposition
    instead: cancelled, attributed to the source that stopped it, with its
    consumers cancelled through the edge cascade and the run deriving a
    truthful verdict. The healer pass that does it must also report work, so
    the leader drains the cascade on the next pass instead of waiting out a
    sweep interval.
    """
    from taskq.backend.statemachine import TERMINAL_STATUSES
    from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED
    from taskq.workflows._sweep import sweep_join_rederive

    async def unrelated(ctx: StepContext) -> None:
        return None

    chain = _chain("barrier-cancelled-source")
    app = WorkflowApp()

    @app.workflow("barrier_cancelled_source")
    def flow() -> Promise[dict[str, object]]:
        return build(
            step(
                _commit,
                chain_barrier(
                    chain_source(chain, _source(chain, [{"index": 0}, {"index": 1}]), key="src")
                ),
                key=_COMMIT,
            ),
            step(unrelated, key="unrelated", max_attempts=1),
        )

    runner = FlowRunner(app.get("barrier_cancelled_source"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await _tick_nodes(runner, flow_id, 2, wf_conn, wf_schema)
    # The chain's own work finished before the source was stopped (the
    # peer-failure cascade's shape): no chain row is live when the barrier is
    # asked to settle, so the cancelled source is the only remaining fact.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        flow_id,
        "succeeded",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1', flow_id, "failed"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'unrelated'",
        flow_id,
        "failed",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src' AND map_index IS NULL",
        flow_id,
        "cancelled",
    )
    wsql = render_workflow_sql(wf_schema)
    await sweep_join_rederive(wf_pool, wsql)
    fenced_rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(fenced_rows, _BARRIER)[0]["metadata"]["blocking_reason"] == "flow_dead"
    assert _by(fenced_rows, _COMMIT)[0]["metadata"]["blocking_reason"] == "flow_dead"

    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="unrelated")
        == 1
    )
    reopened = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(reopened, _BARRIER)[0]["metadata"]["blocking_reason"] == "chain_barrier"
    assert _by(reopened, _COMMIT)[0]["metadata"]["blocking_reason"] == "join"
    # The retry re-arms the barrier into a wait only the settle can resolve.
    settle_pass = await sweep_join_rederive(wf_pool, wsql)
    assert settle_pass.barriers_cancelled_source == 1, settle_pass
    # That terminal is real work for the drain: the very next pass cancels the
    # consumer through the edge cascade instead of waiting out a sweep interval.
    cascade_pass = await sweep_join_rederive(wf_pool, wsql)
    assert cascade_pass.cancelled_parent == 1, cascade_pass

    outcome = await runner.drive(flow_id, tick=0.0, max_ticks=100)
    final = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by(final, _BARRIER)[0]
    consumer = _by(final, _COMMIT)[0]
    root = _by(final, "__flow__")[0]
    source = next(r for r in _by(final, "src") if r["map_index"] is None)
    assert outcome == "terminal", (outcome, root["status"], barrier)
    assert (barrier["status"], barrier["error_class"]) == (
        "cancelled",
        CANCEL_ORIGIN_PARENT_CANCELLED,
    ), barrier
    assert barrier["metadata"]["cancelled_parent"] == str(source["id"]), barrier["metadata"]
    assert barrier["metadata"]["cancelled_step"] == "src", barrier["metadata"]
    # No armed marker survives: the row is terminal, not a wait no seat owns.
    assert "blocking_reason" not in barrier["metadata"], barrier["metadata"]
    # The edge cascade reaches the consumer, and the run carries the same cause.
    assert (consumer["status"], consumer["error_class"]) == (
        "cancelled",
        CANCEL_ORIGIN_PARENT_CANCELLED,
    ), consumer
    assert consumer["metadata"]["cancelled_step"] == _BARRIER, consumer["metadata"]
    assert root["status"] in TERMINAL_STATUSES, root
    assert root["status"] == "cancelled", root
    assert root["error_class"] == CANCEL_ORIGIN_PARENT_CANCELLED, root


async def test_unrelated_retry_reopens_only_the_dead_flowed_barriers_closure(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """An unrelated retry must reopen one barrier's dead-flow closure only.

    Two independent chains: one drained under a dead root, so its barrier and
    consumer carry the dead-flow fence; one whose own chain record genuinely
    failed, so its barrier carries the ``failed_parent`` attribution. The
    retry that reopens the root settles the first back into its waits — the
    second's failure episode belongs to a retry the operator has not run, and
    reopening it would erase the attribution that names what actually failed.
    """
    from taskq.workflows._sweep import sweep_join_rederive

    async def poison(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and int(item["index"]) == 1:
            raise RuntimeError("poison record")
        return _Outcome.OK

    async def unrelated(ctx: StepContext) -> None:
        return None

    drained = _chain("scope-drained", start="a_leaf")
    failed_chain = _chain("scope-failed", body=poison, policy=_ONE_SHOT, start="b_leaf")
    app = WorkflowApp()

    @app.workflow("barrier_scope_control")
    def flow() -> Promise[dict[str, object]]:
        return build(
            step(
                _commit,
                chain_barrier(
                    chain_source(
                        drained, _source(drained, [{"index": 0}, {"index": 1}]), key="src_a"
                    )
                ),
                key="a_commit",
            ),
            step(
                _commit,
                chain_barrier(
                    chain_source(
                        failed_chain,
                        _source(failed_chain, [{"index": 0}, {"index": 1}]),
                        key="src_b",
                    )
                ),
                key="b_commit",
            ),
            step(unrelated, key="unrelated", max_attempts=1),
        )

    runner = FlowRunner(app.get("barrier_scope_control"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await _tick_nodes(runner, flow_id, 2, wf_conn, wf_schema, key="a_leaf")
    await _tick_nodes(runner, flow_id, 2, wf_conn, wf_schema, key="b_leaf")

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1', flow_id, "failed"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'unrelated'",
        flow_id,
        "failed",
    )
    # The failed chain's record terminalizes first and its barrier's own stamp
    # owns that episode (the engine's reactive write, called directly: no
    # claim/finalize cycle can run under an already-dead root).
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'b_leaf' AND map_index = 1",
        flow_id,
        "failed",
    )
    wsql = render_workflow_sql(wf_schema)
    failed_row = next(
        row
        for row in _by(await _rows(wf_conn, wf_schema, flow_id), "b_leaf")
        if row["map_index"] == 1
    )
    async with wf_pool.acquire() as stamp_conn, stamp_conn.transaction():
        stamped = await stamp_failed_chain_barrier(
            stamp_conn,
            wsql,
            flow_id=flow_id,
            step_key="b_leaf",
            failed_node_id=JobId(failed_row["id"]),
        )
    assert stamped.fenced_failed_parent == 1, stamped
    # The other chain's source succeeds under the dead root, so its own
    # barrier is fenced dead-flow rather than released.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src_a' AND map_index IS NULL",
        flow_id,
        "succeeded",
    )
    await sweep_join_rederive(wf_pool, wsql)

    before = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(before, "src_a.barrier")[0]["metadata"]["blocking_reason"] == "flow_dead"
    assert _by(before, "a_commit")[0]["metadata"]["blocking_reason"] == "flow_dead"
    failed_barrier = _by(before, "src_b.barrier")[0]["metadata"]
    assert failed_barrier["blocking_reason"] == "failed_parent", failed_barrier
    assert failed_barrier["failed_step"] == "b_leaf", failed_barrier

    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="unrelated")
        == 1
    )
    after = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(after, "src_a.barrier")[0]["metadata"]["blocking_reason"] == "chain_barrier"
    assert _by(after, "a_commit")[0]["metadata"]["blocking_reason"] == "join"
    # The failed chain's episode is untouched: same reason, same attribution,
    # and its consumer keeps the dead-flow fence the dead root stamped on it.
    assert _by(after, "src_b.barrier")[0]["metadata"] == failed_barrier
    assert _by(after, "b_commit")[0]["metadata"]["blocking_reason"] == "flow_dead"


async def test_healer_cursor_walks_every_armed_barrier_across_bounded_passes(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The healer's persisted ceiling/cursor reaches every armed barrier.

    One pass settles at most its batch, so a second barrier can only be healed
    by a LATER pass reading the persisted cursor. If the cursor were not
    advanced (or not reset at the ceiling), the walk would either re-settle the
    same row forever or skip every row past the first batch — the crash-window
    backstop would silently stop backing anything up.
    """
    runners: list[tuple[FlowRunner, JobId]] = []
    for tag in ("one", "two"):
        chain = _chain(f"barrier-healer-{tag}")
        runner = _runner(
            f"barrier_healer_{tag}", chain, _source(chain, [{"index": 0}]), wf_pool, wf_schema
        )
        flow_id = (await runner.create_flow()).flow_id
        await _tick_nodes(runner, flow_id, 1, wf_conn, wf_schema)
        runners.append((runner, flow_id))

    # Kill each flow's inline settle the way a crash between tx1 and tx2 would.
    for runner_, flow_id_ in runners:
        await _crash_between_tx1_and_tx2(runner_, flow_id_, monkeypatch)

    wsql = render_workflow_sql(wf_schema)
    cursor_row = f'SELECT arm, cursor_a, cursor_b FROM "{wf_schema}".wf_rootless_sweep_state'

    first = await sweep_chain_barriers(wf_conn, wsql, batch_size=1)
    assert first.released == 1, first
    mid_cycle = await wf_conn.fetchrow(f"{cursor_row} WHERE arm = 'wf_chain_barrier'")
    assert mid_cycle is not None and mid_cycle["cursor_a"] is not None, (
        "the healer did not persist its cursor, so the next pass restarts the cycle"
    )

    later = await sweep_chain_barriers(wf_conn, wsql, batch_size=1)
    assert later.released == 1, later
    assert await sweep_chain_barriers(wf_conn, wsql, batch_size=1) == BarrierSettle(
        released=0, fenced_failed_parent=0, fenced_flow_dead=0, seat="healer"
    )
    closed = await wf_conn.fetchrow(f"{cursor_row} WHERE arm = 'wf_chain_barrier'")
    assert closed is not None
    assert (closed["cursor_a"], closed["cursor_b"]) == (None, None), (
        "the cycle never closed, so the next walk would keep skipping the healed rows"
    )


async def test_settle_and_retry_serialize_on_the_failed_chain_row(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The settle's failed-row probe and a manual retry cannot interleave.

    The settle takes ``FOR SHARE`` on the first failed chain row and the retry
    takes ``FOR NO KEY UPDATE`` on it. Either order must yield one coherent
    verdict: a retry that commits first leaves the barrier armed with no fence,
    and a settle that commits first fences the barrier that the later retry then
    reopens.
    """
    chain = _chain("barrier-serialization")
    runner = _runner(
        "barrier_serialization", chain, _source(chain, [{"index": 0}]), wf_pool, wf_schema
    )
    flow_id = (await runner.create_flow()).flow_id
    await _tick_nodes(runner, flow_id, 1, wf_conn, wf_schema)

    # Kill the inline settle so the barrier stays armed: the failed chain row is
    # then the settle's own input, not an already-settled wait.
    await _crash_between_tx1_and_tx2(runner, flow_id, monkeypatch)
    barrier_id = JobId(_by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]["id"])
    wsql = render_workflow_sql(wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1', flow_id, "failed"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        flow_id,
        "failed",
    )

    # ORDER A: the settle commits first (holding the failed row's SHARE lock),
    # so the concurrent retry waits and then reopens what the settle fenced.
    async with wf_pool.acquire() as settle_conn, settle_conn.transaction():
        settled = await settle_chain_barriers(settle_conn, wsql, [barrier_id], seat="reactive")
        assert settled.fenced_failed_parent == 1, settled
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(
                retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="leaf"),
                timeout=0.3,
            )
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="leaf") == 1
    )
    assert (
        _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]["metadata"]["blocking_reason"]
        == "chain_barrier"
    )

    # ORDER B: a manual retry holds its canonical root FOR UPDATE lock plus
    # FOR NO KEY UPDATE on the failed row while a concurrent settle arrives;
    # the settle skips the locked root, blocks on the failed row's lock until
    # retry commits, then EvalPlanQual re-proves the row is no longer failed
    # and leaves the re-armed barrier armed (never fenced or prematurely released).
    from taskq.workflows.api._sql_runner import RETRY_NODE_CAS_SQL_TEMPLATE, render_sql

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        flow_id,
        "failed",
    )
    settle_task: asyncio.Task[BarrierSettle] | None = None

    async def _concurrent_settle() -> BarrierSettle:
        async with wf_pool.acquire() as settle_conn, settle_conn.transaction():
            return await settle_chain_barriers(settle_conn, wsql, [barrier_id], seat="healer")

    async with wf_pool.acquire() as retry_conn, retry_conn.transaction():
        await retry_conn.fetchval(
            f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
            flow_id,
        )
        cas_rows = await retry_conn.fetch(
            render_sql(RETRY_NODE_CAS_SQL_TEMPLATE, wf_schema), flow_id, "leaf"
        )
        assert len(cas_rows) == 1
        settle_task = asyncio.create_task(_concurrent_settle())
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(settle_task), timeout=0.3)
    assert settle_task is not None
    replayed = await settle_task
    assert (replayed.released, replayed.fenced) == (0, 0), replayed
    assert (
        _by(await _rows(wf_conn, wf_schema, flow_id), _BARRIER)[0]["metadata"]["blocking_reason"]
        == "chain_barrier"
    )


async def test_settlement_telemetry_publishes_only_after_the_commit(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settlement's metrics ride the commit that wrote it — never a rollback.

    The settle writes inside the terminal's transaction, which can still roll
    back (the deadlock retry is the common case). Publishing from inside it
    would count a release that rolled back, or double-count on retry.
    """
    import structlog

    from taskq.workflows import _barrier as barrier_mod

    published: list[tuple[int, str, str]] = []

    def _record(count: int, *, outcome: str, seat: str) -> None:
        published.append((count, outcome, seat))

    monkeypatch.setattr(barrier_mod, "record_chain_barrier_settled", _record)

    chain = _chain("barrier-telemetry")
    runner = _runner(
        "barrier_telemetry",
        chain,
        _source(chain, [{"index": 0}, {"index": 1}]),
        wf_pool,
        wf_schema,
    )
    flow_id = (await runner.create_flow()).flow_id
    await _tick_nodes(runner, flow_id, 2, wf_conn, wf_schema)

    leaves = sorted(
        (
            row
            for row in await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]
            if row["step_key"] == "leaf"
        ),
        key=lambda row: row["id"],
    )
    assert len(leaves) == 2, leaves
    # Finish the first leaf cleanly so the second leaf is the draining terminal
    # whose tx2 actually releases the barrier.
    await runner._run_node(flow_id, leaves[0], run_priority=None)  # pyright: ignore[reportPrivateUsage]
    assert published == [], published

    # Inject a one-shot deadlock inside tx2 AFTER settle_chain_barriers writes
    # released=1: tx2 genuinely rolls back in PostgreSQL and _deadlock_retry
    # runs a clean second attempt. If telemetry published pre-commit, attempt 1
    # would leak a count (or double-count across the retry).
    orig_settle_flow = barrier_mod.settle_flow_chain_barriers
    attempts = 0

    async def _deadlock_once_after_release(
        conn: Any, wsql: Any, *, flow_id: JobId
    ) -> BarrierSettle:
        nonlocal attempts
        attempts += 1
        settled = await orig_settle_flow(conn, wsql, flow_id=flow_id)
        assert settled.released == 1, settled
        if attempts == 1:
            assert published == [], "a settlement published before its tx committed"
            raise asyncpg.exceptions.DeadlockDetectedError("simulated tx2 deadlock after release")
        return settled

    monkeypatch.setattr(barrier_mod, "settle_flow_chain_barriers", _deadlock_once_after_release)
    try:
        with structlog.testing.capture_logs() as committed_logs:
            await runner._run_node(flow_id, leaves[1], run_priority=None)  # pyright: ignore[reportPrivateUsage]
    finally:
        monkeypatch.setattr(barrier_mod, "settle_flow_chain_barriers", orig_settle_flow)
    assert attempts == 2, "deadlock retry did not re-run the rolled-back tx2"
    assert published == [(1, "released", "reactive")], published
    settled_logs = [
        entry for entry in committed_logs if entry.get("event") == "wf.chain_barrier_settled"
    ]
    assert len(settled_logs) == 1, settled_logs
    assert (settled_logs[0]["outcome"], settled_logs[0]["seat"]) == ("released", "reactive")
    assert await runner.drive(flow_id, tick=0.0, max_ticks=100) == "terminal"


async def test_shared_fan_in_consumer_stays_exempt_while_one_barrier_is_armed(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A consumer behind two barriers charges only once neither is armed.

    The exemption is the still-armed barrier's own downstream wait: at a tight
    bound, charging a row whose wait no barrier owns any more (or dropping the
    exemption while a sibling barrier is still armed) either strands the source
    or over-charges the run.
    """
    from taskq.workflows._sql_finalize import WF_POST_BARRIER_KEY

    left = _chain("shared-fanin-left", start="left_leaf")
    right = _chain("shared-fanin-right", start="right_leaf")
    app = WorkflowApp()

    @app.workflow("barrier_shared_fanin", max_in_flight=2)
    def flow() -> Promise[dict[str, object]]:
        return build(
            step(
                _commit_pair,
                chain_barrier(chain_source(left, _source(left, [{"index": 0}]), key="left")),
                chain_barrier(chain_source(right, _source(right, [{"index": 0}]), key="right")),
                key="commit",
            )
        )

    runner = FlowRunner(app.get("barrier_shared_fanin"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    async def live_rows() -> int:
        return (await observe_emit_capacity(wf_conn, runner.wsql, flow_id=flow_id)).live_rows

    assert (
        await live_rows() == 2
    )  # the two sources; both barriers and the shared consumer are exempt

    # Drain the LEFT chain only: its source emits, then its record finishes, so
    # the left barrier settles while the right chain has not even emitted.
    for step_key in ("left", "left_leaf"):
        node = next(
            row
            for row in await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]
            if row["step_key"] == step_key
        )
        await runner._run_node(flow_id, node, run_priority=None)  # pyright: ignore[reportPrivateUsage]

    # One sibling released, the other still armed: the shared consumer is still
    # the armed sibling's downstream wait, so it must not charge yet.
    rows = await _rows(wf_conn, wf_schema, flow_id)
    still_armed = [
        key
        for key in ("left.barrier", "right.barrier")
        if _by(rows, key)[0]["metadata"].get("blocking_reason") == "chain_barrier"
    ]
    assert still_armed == ["right.barrier"], rows
    assert _by(rows, "left.barrier")[0]["deps_pending"] == 0
    assert _by(rows, "commit")[0]["metadata"][WF_POST_BARRIER_KEY] == [
        "left.barrier",
        "right.barrier",
    ]
    assert await live_rows() == 2, "the shared consumer charged while a sibling barrier was armed"

    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    assert _by(await _rows(wf_conn, wf_schema, flow_id), "__flow__")[0]["status"] == "succeeded"


async def test_reactive_barrier_settle_skips_barrier_lock_while_healthy_chain_drains(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A draining chain's terminals must not block on the armed barrier row.

    Reactive settlement locks the barrier only when it is decidable (root
    terminal, a failed row, or no live chain row), so a sibling holding
    ``FOR UPDATE`` on it cannot stall ``settle_flow_chain_barriers`` here.
    """
    from taskq.workflows._barrier import settle_flow_chain_barriers

    chain = _chain("reactive-drain-no-lock")
    app = WorkflowApp()

    @app.workflow("barrier_reactive_no_lock")
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(chain, _source(chain, [{"index": 0}, {"index": 1}]), key="src")
        return build(step(_commit, chain_barrier(src), key=_COMMIT))

    runner = FlowRunner(app.get("barrier_reactive_no_lock"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    wsql = render_workflow_sql(wf_schema)

    # Run only the source so it emits both records and reaches 'succeeded' while
    # both emitted 'leaf' rows remain live ('pending').
    src_row = next(
        row
        for row in await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]
        if row["step_key"] == "src"
    )
    await runner._run_node(flow_id, src_row, run_priority=None)  # pyright: ignore[reportPrivateUsage]

    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by(rows, "src")[0]["status"] == "succeeded"
    leaves = _by(rows, "leaf")
    assert len(leaves) == 2
    barrier_id = JobId(_by(rows, _BARRIER)[0]["id"])

    # Complete one leaf while the sibling leaf stays live ('pending').
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded' WHERE id = $1",
        leaves[0]["id"],
    )

    # Lock the barrier row on one connection; reactive settle on a second
    # connection must skip the undecided barrier without contending on that lock.
    async with wf_pool.acquire() as holder, holder.transaction():
        await holder.fetchval(
            f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
            barrier_id,
        )
        async with wf_pool.acquire() as settler, settler.transaction():
            await settler.execute("SET LOCAL lock_timeout = '250ms'")
            settled = await settle_flow_chain_barriers(settler, wsql, flow_id=flow_id)
        assert settled == BarrierSettle(
            released=0, fenced_failed_parent=0, fenced_flow_dead=0, seat="reactive"
        )

    # Once the final live leaf completes, the barrier becomes decidable and releases.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded' WHERE id = $1",
        leaves[1]["id"],
    )
    async with wf_pool.acquire() as settler, settler.transaction():
        released = await settle_flow_chain_barriers(settler, wsql, flow_id=flow_id)
    assert released.released == 1
    assert released.released_ids == (barrier_id,)
