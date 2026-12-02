# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture the migration runner validated; every value is $N-bound.
"""Early-exit skip re-arm pins for ``retry_workflow_node``.

``RETRY_SKIP_REARM_SQL_TEMPLATE`` restores ``blocking_reason`` whenever an
exit-skipped row still owes a dependency (``deps_pending > 0``):
``'chain_barrier'`` for barrier rows (``metadata ? 'wf_barrier_source'``) and
``'join'`` for ordinary join waiters. Both a barrier run and a plain-join
control must reach a terminal state after resuming a failed sibling.
"""

from __future__ import annotations

import enum
import json
from typing import Any

import asyncpg
import pytest

from taskq.workflows import (
    Chain,
    ChainBarrierSummary,
    Exit,
    FlowRunner,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    retry_workflow_node,
    sink,
    step,
)
from taskq.workflows.chain import DONE

pytestmark = pytest.mark.integration

_BARRIER_KEY = "src.barrier"
_COMMIT_KEY = "commit"
_TAIL_KEY = "after"
_SIBLING_KEY = "other"


class _Outcome(enum.Enum):
    OK = "ok"


def _chain() -> Chain:
    async def leaf(ctx: StepContext, item: object) -> _Outcome:
        return _Outcome.OK

    return Chain(
        name="resume-skip-chain",
        start="leaf",
        steps={
            "leaf": Step(
                body=leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE}),
            )
        },
    )


async def _exiting_source(ctx: StepContext) -> Exit[None]:
    return Exit(None)


async def _commit(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    return summary.model_dump()


async def _tail(ctx: StepContext, committed: dict[str, object]) -> dict[str, object]:
    return {"committed": committed}


async def _boom(ctx: StepContext) -> dict[str, object]:
    raise RuntimeError("the sibling branch's own failure (the operator's retry target)")


def _app() -> WorkflowApp:
    """The barrier shape plus an INDEPENDENT branch that fails, so the run
    ends 'failed' with an exit-skipped barrier in it — the only state an
    operator resume can be issued from."""
    app = WorkflowApp()

    @app.workflow("barrier_resume_skip_flow")
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain(), _exiting_source, key="src", max_attempts=1)
        barrier = chain_barrier(src)
        committed = step(_commit, barrier, key=_COMMIT_KEY)
        sibling = step(_boom, key=_SIBLING_KEY, max_attempts=1)
        sink(sibling)
        return build(step(_tail, committed, key=_TAIL_KEY))

    return app


async def _read_rows(
    conn: asyncpg.Connection, schema: str, flow_id: Any
) -> dict[str, dict[str, Any]]:
    raw = await conn.fetch(
        f"SELECT id, step_key, status, deps_pending, metadata, result "
        f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    rows: dict[str, dict[str, Any]] = {}
    for row in raw:
        record = dict(row)
        meta = record["metadata"]
        record["metadata"] = json.loads(meta) if isinstance(meta, str) else meta
        result = record["result"]
        record["result"] = json.loads(result) if isinstance(result, str) else result
        rows[str(record["step_key"])] = record
    return rows


async def _drive(runner: FlowRunner, flow_id: Any) -> str:
    return await runner.drive(flow_id, tick=0.0, max_ticks=400)


@pytest.mark.integration
async def test_a_resume_of_an_early_exit_run_can_still_reach_a_terminal_state(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The resume contract: an operator who retries the run's failed node must
    leave a run that can still finish. The barrier the early exit skipped is
    the row under suspicion."""
    app = _app()
    runner = FlowRunner(app.get("barrier_resume_skip_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await _drive(runner, flow_id) == "terminal"

    rows = await _read_rows(wf_conn, wf_schema, flow_id)
    barrier = rows[_BARRIER_KEY]
    assert barrier["status"] == "succeeded", barrier
    assert isinstance(barrier["result"], dict) and barrier["result"].get("skipped") is True
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier", barrier["metadata"]
    assert rows[_SIBLING_KEY]["status"] == "failed", rows[_SIBLING_KEY]
    assert rows["__flow__"]["status"] == "failed"

    reopened = await retry_workflow_node(
        wf_pool, schema=wf_schema, flow_id=flow_id, node_key=_SIBLING_KEY
    )
    assert reopened == 1

    resumed = await _read_rows(wf_conn, wf_schema, flow_id)
    resumed_barrier = resumed[_BARRIER_KEY]
    # The resumed shape: pending again (the skip was cleared) with its reserved
    # counter still set — and, if the suspicion holds, no armed marker.
    assert resumed_barrier["status"] == "pending", resumed_barrier
    assert resumed_barrier["deps_pending"] == 1, resumed_barrier

    verdict = await _drive(runner, flow_id)
    final = await _read_rows(wf_conn, wf_schema, flow_id)
    assert verdict == "terminal", "the resumed run never terminalizes; rows: " + json.dumps(
        {
            key: (row["status"], row["deps_pending"], row["metadata"].get("blocking_reason"))
            for key, row in sorted(final.items())
        },
        default=str,
    )


def _plain_app() -> WorkflowApp:
    """The same resume shape WITHOUT a barrier: an early exit skipping an
    ordinary joined node, plus a failing sibling. This isolates whether the
    wedge is the barrier's or the skip re-arm's."""
    app = WorkflowApp()

    @app.workflow("plain_resume_skip_flow")
    def flow() -> Promise[dict[str, object]]:
        first = step(_exiting_step, key="first", max_attempts=1)
        second = step(_tail, first, key="second")
        sibling = step(_boom, key=_SIBLING_KEY, max_attempts=1)
        sink(sibling)
        return build(step(_tail, second, key=_TAIL_KEY))

    return app


async def _exiting_step(ctx: StepContext) -> Exit[None]:
    return Exit(None)


@pytest.mark.integration
async def test_a_resume_of_a_plain_early_exit_run_can_still_reach_a_terminal_state(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The control: the same resume, no barrier anywhere in the graph."""
    app = _plain_app()
    runner = FlowRunner(app.get("plain_resume_skip_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await _drive(runner, flow_id) == "terminal"

    rows = await _read_rows(wf_conn, wf_schema, flow_id)
    assert rows["second"]["result"].get("skipped") is True
    assert rows[_SIBLING_KEY]["status"] == "failed"

    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key=_SIBLING_KEY)
        == 1
    )
    resumed = await _read_rows(wf_conn, wf_schema, flow_id)
    verdict = await _drive(runner, flow_id)
    final = await _read_rows(wf_conn, wf_schema, flow_id)
    assert verdict == "terminal", (
        "the resumed plain run never terminalizes; after-resume rows: "
        + json.dumps(
            {
                key: (row["status"], row["deps_pending"], row["metadata"].get("blocking_reason"))
                for key, row in sorted(final.items())
            },
            default=str,
        )
        + " | resumed: "
        + json.dumps(
            {
                key: (row["status"], row["deps_pending"], row["metadata"].get("blocking_reason"))
                for key, row in sorted(resumed.items())
            },
            default=str,
        )
    )
