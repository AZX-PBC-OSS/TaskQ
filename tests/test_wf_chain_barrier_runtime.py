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
from taskq.workflows._barrier import settle_chain_barriers, sweep_chain_barriers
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


def _chain(
    name: str, body: Callable[..., Awaitable[Any]] = _ok_leaf, policy: ExecutionPolicy | None = None
) -> Chain:
    return Chain(
        name=name,
        start="leaf",
        steps={
            "leaf": Step(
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
        f"SELECT id, step_key, map_index, status, deps_pending, metadata, result, error_class "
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


async def _tick_leaves(
    runner: FlowRunner, flow_id: JobId, count: int, conn: asyncpg.Connection, schema: str
) -> None:
    for _ in range(100):
        if len(_by(await _rows(conn, schema, flow_id), "leaf")) == count:
            return
        await runner.tick(flow_id)
    raise AssertionError(f"expected {count} leaf rows")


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


async def test_concurrent_leaves_and_epq_fence_race_settle_once(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    chain = _chain("barrier-race")
    runner = _runner(
        "barrier_race", chain, _source(chain, [{"index": 0}, {"index": 1}]), wf_pool, wf_schema
    )
    flow_id = (await runner.create_flow()).flow_id
    await _tick_leaves(runner, flow_id, 2, wf_conn, wf_schema)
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


async def test_failed_chain_step_fences_barrier_without_hanging_or_firing(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    async def boom(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and int(item["index"]) == 1:
            raise RuntimeError("poison record")
        return _Outcome.OK

    chain = _chain("barrier-fail", body=boom, policy=_ONE_SHOT)
    runner = _runner(
        "barrier_fail", chain, _source(chain, [{"index": 0}, {"index": 1}]), wf_pool, wf_schema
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
    assert _by(rows, "__flow__")[0]["status"] == "failed"


async def test_operator_retry_reopens_fenced_barrier_and_completes_run(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    poisoned = {"index": 1}

    async def flaky(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and item == poisoned:
            raise RuntimeError("transient error")
        return _Outcome.OK

    chain = _chain("barrier-retry", body=flaky, policy=_ONE_SHOT)
    runner = _runner(
        "barrier_retry", chain, _source(chain, [{"index": 0}, poisoned]), wf_pool, wf_schema
    )
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    assert _by(await _rows(wf_conn, wf_schema, flow_id), "__flow__")[0]["status"] == "failed"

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
    s = _summary(_by(rows, _COMMIT)[0])
    assert (s["emitted_records"], s["succeeded_records"]) == (2, 2)
    assert _by(rows, "__flow__")[0]["status"] == "succeeded"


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
    await _tick_leaves(runner, flow_id, 1, wf_conn, wf_schema)

    orig_tx2 = engine_module._run_tx2  # pyright: ignore[reportPrivateUsage]

    async def dead_tx2(*args: object, **kwargs: object) -> Any:
        raise RuntimeError("crash between tx1 and tx2")

    monkeypatch.setattr(engine_module, "_run_tx2", dead_tx2)
    leaf = next(r for r in await runner._claimable(flow_id) if r["step_key"] == "leaf")  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(RuntimeError, match="crash between tx1 and tx2"):
        await runner._run_node(flow_id, leaf, run_priority=None)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(engine_module, "_run_tx2", orig_tx2)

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


async def test_a_chain_whose_rows_do_not_reconcile_fails_the_barrier_closed(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A lost chain row fails the barrier closed instead of handing downstream a
    partial accounting it would commit."""
    chain = Chain(
        name="conservation-chain",
        start="screen",
        steps={
            "screen": Step(
                body=_ok_leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: "enrich", _Outcome.SPARSE: DONE}),
                policy=_ONE_SHOT,
            ),
            "enrich": Step(
                body=_ok_leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE, _Outcome.SPARSE: DONE}),
                policy=_ONE_SHOT,
            ),
        },
    )

    async def src(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [chain_start(chain, {"index": i}, map_index=i, trace_id=f"c-{i}") for i in (0, 1)],
            cursor={"page": 0},
        )

    app = WorkflowApp()

    @app.workflow("conservation_flow")
    def flow() -> Promise[dict[str, object]]:
        return build(step(_commit, chain_barrier(chain_source(chain, src, key="src")), key=_COMMIT))

    runner = FlowRunner(app.get("conservation_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    for _ in range(60):
        await runner.tick(flow_id)
        if len(_by(await _rows(wf_conn, wf_schema, flow_id), "enrich")) == 2:
            break
    else:
        raise AssertionError("the screen rows never forked their enrich rows")

    # Record 0's SCREEN row is gone while its enrich row survives: the source's
    # emitted total and the barrier's record groups now disagree.
    deleted = await wf_conn.execute(
        f'DELETE FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'screen' AND map_index = 0",
        flow_id,
    )
    assert deleted == "DELETE 1"

    assert await runner.drive(flow_id, tick=0.0, max_ticks=200) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by(rows, _BARRIER)[0]
    assert (barrier["status"], barrier["error_class"]) == (
        "failed",
        "ChainBarrierConservationError",
    ), barrier
    assert _by(rows, "__flow__")[0]["status"] == "failed"
    assert (_by(rows, _COMMIT)[0]["status"], _by(rows, _COMMIT)[0]["result"]) == ("pending", None)


async def test_a_draining_barrier_and_the_node_behind_it_are_counted_blocked(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """The alert's operand still sees a healthy draining barrier as blocked work.

    ``TaskQWorkflowBlockedStuck``'s progress gate only suppresses the PAGE, never
    the gauge: an armed barrier and the node waiting behind it must keep counting
    under ``state="blocked"`` so a barrier that genuinely stops moving is visible.
    """
    from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL

    chain = _chain("barrier-blocked-state")
    runner = _runner(
        "barrier_blocked_state", chain, _source(chain, [{"index": 0}]), wf_pool, wf_schema
    )
    flow_id = (await runner.create_flow()).flow_id

    armed = False
    rows = await _rows(wf_conn, wf_schema, flow_id)
    for _ in range(50):
        await runner.tick(flow_id)
        rows = await _rows(wf_conn, wf_schema, flow_id)
        barrier = _by(rows, _BARRIER)
        leaf = _by(rows, "leaf")
        if (
            barrier
            and barrier[0]["metadata"].get("blocking_reason") == "chain_barrier"
            and barrier[0]["deps_pending"] >= 1
            and leaf
            and leaf[0]["status"] == "pending"
        ):
            armed = True
            break
    assert armed, [(r["step_key"], r["status"], r["metadata"]) for r in rows]

    states = {
        str(row["state"]): int(row["count"])
        for row in await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    }
    assert states.get("blocked", 0) >= 2, states
