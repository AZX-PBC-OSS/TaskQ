# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture the migration runner validated; every value is $N-bound.
"""Post-barrier capacity exemption ends once the barrier releases.

``WF_EMIT_CAPACITY_OBSERVATION_SQL`` exempts pending ``wf_post_barrier`` rows
from the live charge only while the run still has an armed ``chain_barrier``.
Once the barrier has released, a downstream row waiting on a live parent is an
ordinary join-wait row and is charged in ``live_rows``.
"""

from __future__ import annotations

import enum

import asyncpg
import pytest
from pydantic import BaseModel

from taskq.backend._protocol import JobId
from taskq.workflows import (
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
from taskq.workflows._emit import observe_emit_capacity
from taskq.workflows.chain import DONE
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration


class _Outcome(enum.Enum):
    OK = "ok"


class _Approval(BaseModel):
    verdict: str


def _chain(name: str) -> Chain:
    async def leaf(ctx: StepContext, item: object) -> _Outcome:
        return _Outcome.OK

    return Chain(
        name=name,
        start="leaf",
        steps={"leaf": Step(body=leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )


def _app(name: str, chain: Chain) -> WorkflowApp:
    """``src`` (a chain source) → the barrier → a consumer that blocks on a
    human signal → its downstream row, which then waits on a live parent."""

    async def source(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [chain_start(chain, {"index": 0}, map_index=0, trace_id="record-0")],
            cursor={"page": 0},
        )

    async def hold(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
        await ctx.wait_signal(_Approval, timeout_s=None)
        return {"held": True}

    async def tail(ctx: StepContext, upstream: dict[str, object]) -> dict[str, object]:
        return {"tail": upstream}

    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(chain, source, key="src")
        barrier = chain_barrier(src)
        held = step(hold, barrier, key="commit")
        return build(step(tail, held, key="after"))

    return app


@pytest.mark.integration
async def test_a_released_barriers_waiting_downstream_row_is_still_charged(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """Driven to "barrier released, consumer holding, tail waiting": the tail is
    an ordinary join-wait row (its parent is live, the barrier fired long ago),
    so the charge must count it."""
    app = _app("barrier_capacity_probe_flow", _chain("capacity-probe-chain"))
    runner = FlowRunner(app.get("barrier_capacity_probe_flow"), wf_pool, wf_schema)
    flow_id: JobId = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, until="held", max_ticks=400) == "held"

    wsql = render_workflow_sql(wf_schema)
    rows = await wf_conn.fetch(
        f'SELECT step_key, status, deps_pending FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
        flow_id,
    )
    by_key = {row["step_key"]: row for row in rows}
    assert by_key["src.barrier"]["status"] == "succeeded"
    assert by_key["commit"]["status"] in ("pending", "scheduled")
    assert by_key["after"]["status"] == "pending"
    assert int(by_key["after"]["deps_pending"]) == 1

    live = int(
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 "
            "  AND metadata ? 'flow_id' AND step_key IS NOT NULL "
            "  AND step_key <> '__flow__' "
            "  AND status IN ('pending','scheduled','running')",
            flow_id,
        )
    )
    assert live == 2  # the holding consumer and the row waiting on it
    observation = await observe_emit_capacity(wf_conn, wsql, flow_id=flow_id)
    assert observation.live_rows == live, (
        "the charge under-counts the run's live work: "
        f"live_rows={observation.live_rows} but {live} live non-root rows exist "
        "(the released barrier's downstream row keeps the wf_post_barrier "
        "stamp, so its dependency wait is exempt long after the barrier fired)"
    )
