# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture; every value is $-bound.
"""The REACTIVE barrier fence seat: a failed terminal fences the armed barrier
in the transaction that recorded the failure.

``_run_tx2`` settles an armed barrier from two seats. The release seat is
pinned directly — ``test_wf_chain_barrier_runtime.py::
test_the_last_two_leaves_racing_fire_the_barrier_exactly_once`` executes two
``_run_node`` claims and then asserts the barrier's ``deps_pending`` and fire
row *before* any ``tick``/sweep pass, so a disconnected release arm goes red.

The fence seat (``outcome in ("failed", "crashed", "abandoned")`` →
``stamp_failed_chain_barrier``) needs its own pin: every drive-based fence test
runs through ``runner.tick``, which calls ``sweep_join_rederive`` →
``sweep_chain_barriers`` on every pass, and the healer produces the same
``failed_parent`` metadata. This module holds both halves of that claim:

* the fence seat IS wired today: one failing leaf executed through the
  runner's own claim-and-finalize seat fences the barrier with no sweep pass
  at all (so this file would go red if the arm were removed);
* the drive-based fence tests CANNOT see it: with
  ``stamp_failed_chain_barrier`` replaced by a no-op, the driven journey still
  reaches ``failed_parent`` on the next pass, because the healer produces the
  same end state.
"""

from __future__ import annotations

import enum
import json
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.retry import RetryPolicy
from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    ExecutionPolicy,
    FlowRunner,
    Promise,
    RetrySpec,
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

pytestmark = pytest.mark.integration

_BARRIER_KEY = "src.barrier"


class _Outcome(enum.Enum):
    OK = "ok"


async def _poison_leaf(ctx: StepContext, item: object) -> _Outcome:
    """The chain step that dies on its only attempt."""
    del ctx, item
    raise RuntimeError("poison record")


async def _record_source(ctx: StepContext) -> None:
    await ctx.emit_batch(
        [chain_start(_poison_chain(), {"record": 0}, map_index=0, trace_id="probe-record-0")],
        cursor={"page": 0},
    )


def _poison_chain() -> Chain:
    return Chain(
        name="probe-barrier-reactive-fence-chain",
        start="leaf",
        steps={
            "leaf": Step(
                body=_poison_leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE}),
                policy=ExecutionPolicy(
                    retry=RetrySpec(policy=RetryPolicy(max_attempts=1)),
                ),
            )
        },
    )


async def _commit(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    del ctx
    return dict(summary.model_dump())


def _app(name: str) -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(_poison_chain(), _record_source, key="src")
        return build(step(_commit, chain_barrier(src), key="commit"))

    return app


async def _rows(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> dict[str, list[dict[str, Any]]]:
    raw = await conn.fetch(
        f'SELECT id, step_key, status::text AS status, deps_pending, metadata FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1::uuid ORDER BY id",
        flow_id,
    )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in raw:
        record = dict(row)
        metadata = record["metadata"]
        record["metadata"] = json.loads(metadata) if isinstance(metadata, str) else metadata
        grouped.setdefault(str(record["step_key"]), []).append(record)
    return grouped


def _barrier(rows: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    matches = rows.get(_BARRIER_KEY, [])
    assert len(matches) == 1, (sorted(rows), matches)
    return matches[0]


async def _tick_until_leaf_exists(
    runner: FlowRunner, flow_id: JobId, conn: asyncpg.Connection, schema: str
) -> None:
    """One tick at a time until the chain's leaf row exists and is claimable —
    never a tick after it, so the leaf's terminal is produced by the next
    explicit ``_run_node`` rather than by a dispatch pass."""
    rows: dict[str, list[dict[str, Any]]] = {}
    for _ in range(200):
        rows = await _rows(conn, schema, flow_id)
        if rows.get("leaf"):
            return
        await runner.tick(flow_id)
    raise AssertionError(f"the chain's leaf row never appeared: {sorted(rows)}")


async def _claim_leaf(runner: FlowRunner, flow_id: JobId) -> dict[str, Any]:
    claimable = [
        row
        for row in await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]  # Why: the pin needs the runner's own claimable row shape for a single claim.
        if row["step_key"] == "leaf"
    ]
    assert len(claimable) == 1, claimable
    return claimable[0]


async def test_a_failing_leaf_fences_the_armed_barrier_in_its_own_finalize(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The reactive fence seat: the failing leaf's own ``_run_tx2`` stamps the
    barrier ``failed_parent`` — asserted with NO sweep pass in between, so
    only the reactive arm can have produced it."""
    compiled = _app("probe_reactive_fence_flow").get("probe_reactive_fence_flow")
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    try:
        flow_id = (await runner.create_flow()).flow_id
        await _tick_until_leaf_exists(runner, flow_id, wf_conn, wf_schema)

        # Precondition: the barrier is armed and untouched.
        barrier = _barrier(await _rows(wf_conn, wf_schema, flow_id))
        assert barrier["deps_pending"] == 1, barrier
        assert barrier["metadata"]["blocking_reason"] == "chain_barrier", barrier

        leaf = await _claim_leaf(runner, flow_id)
        await runner._run_node(flow_id, leaf, run_priority=None)  # pyright: ignore[reportPrivateUsage]  # Why: the reactive fence lives in this seat; no dispatch pass may intervene.

        # No tick, no sweep_join_rederive, no sweep_chain_barriers between the
        # failing terminal and this read.
        rows = await _rows(wf_conn, wf_schema, flow_id)
        barrier = _barrier(rows)
        failed_leaf = [row for row in rows["leaf"] if row["status"] == "failed"]
        assert len(failed_leaf) == 1, rows["leaf"]
        assert barrier["metadata"].get("blocking_reason") == "failed_parent", (
            "the failing leaf's own transaction did not fence the armed barrier; "
            f"barrier={barrier} (only a sweep pass could have produced this)"
        )
        assert barrier["metadata"]["failed_parent"] == str(failed_leaf[0]["id"]), barrier
        assert barrier["metadata"]["failed_step"] == "leaf", barrier
        assert barrier["status"] == "pending" and barrier["deps_pending"] == 1, barrier
        fires = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_join_fire WHERE join_job_id = $1',
            barrier["id"],
        )
        assert int(fires) == 0, "a fenced barrier fired"
    finally:
        await runner.aclose()


async def test_the_driven_fence_journey_reaches_the_same_state_without_the_reactive_arm(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The masking control for the pin above.

    With ``stamp_failed_chain_barrier`` neutralised, the journey every existing
    fence test performs (``runner.drive``) still ends with the barrier stamped
    ``failed_parent`` — the per-tick healer produces the identical state. So
    those tests cannot distinguish a present reactive fence arm from an absent
    one; only the direct-seat pin above can.
    """
    import taskq.workflows._barrier as barrier_module
    from taskq.workflows._barrier import BarrierSettle

    async def _no_reactive_fence(*args: object, **kwargs: object) -> BarrierSettle:
        del args, kwargs
        return BarrierSettle(
            released=0, fenced_failed_parent=0, fenced_flow_dead=0, seat="reactive"
        )

    monkeypatch.setattr(barrier_module, "stamp_failed_chain_barrier", _no_reactive_fence)

    compiled = _app("probe_healer_masked_fence_flow").get("probe_healer_masked_fence_flow")
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    try:
        flow_id = (await runner.create_flow()).flow_id
        assert await runner.drive(flow_id, tick=0.0, max_ticks=400) == "terminal"
    finally:
        await runner.aclose()

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _barrier(rows)
    assert barrier["metadata"].get("blocking_reason") == "failed_parent", (
        "the healer did not fence the barrier the reactive arm was prevented "
        f"from fencing; barrier={barrier} — then the existing fence tests DO "
        "depend on the reactive arm and are not masked"
    )
