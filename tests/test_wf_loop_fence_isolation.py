"""Which writer settles a cancelled loop iteration's claim? One at a time.

Three writers can settle the same ``wf_step_ledger`` row for a loop node whose
body unwinds on an operator cancel: the loop driver's local iteration fences
(``LoopOps._fence_cancelled_iteration`` and
``LoopOps._fence_live_iteration_claims``) and the operator door's nested-claim
fence (``_fence_operator_cancelled_nested_claims``). Every other shipped "no
live iteration claim" pin drives the scenario with all three live at once, so
each one is masked by the others and none of them is told apart — remove two
and the estate stays green.

These two cases neutralise one side at a time, so each has a pin whose deletion
turns it red:

* the door alone settles the iteration claim (the local fences are no-ops);
* the driver's local fence alone settles it (the door's nested fence is a
  no-op).

Together they pin the redundancy itself: the partition is safe because an
unwind the driver covers and an unwind the driver never learns about both end
with the claim terminal.
"""

from __future__ import annotations

import asyncio
from typing import Any

import asyncpg
import pytest

from taskq.workflows import _worker_execution as wf_exec
from taskq.workflows.api._runner_loop import LoopOps
from tests.test_wf_operator_cancel_channel import (
    _drive_operator_cancel,
    _loop_cooperative_topology,
)

# ruff: noqa: S608  # Why: the schema identifier is the fixture-validated test schema name; every value is $-bound.

pytestmark = pytest.mark.integration


async def _live_iteration_claims(
    conn: asyncpg.Connection, schema: str, flow_id: Any, node_id: Any
) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f"""SELECT step_key, status::text AS status FROM "{schema}".wf_step_ledger
            WHERE flow_id = $1 AND job_id = $2
              AND status IN ('running', 'awaited', 'crashed')""",
        flow_id,
        node_id,
    )
    return [dict(row) for row in rows]


async def _drive_the_cooperative_loop_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    *,
    key: str,
) -> tuple[Any, Any]:
    flow_id, node_id, _harness, task = await _drive_operator_cancel(
        key=key,
        make_topology=_loop_cooperative_topology,
        wf_conn=wf_conn,
        wf_schema=wf_schema,
        pool=wf_pool,
        forced=False,
    )
    with pytest.raises(asyncio.CancelledError):
        await task
    return flow_id, node_id


async def test_the_operator_door_alone_settles_the_cancelled_iteration_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The door's nested-claim fence covers every body unwind.

    With both of the driver's local fences neutralised, the iteration claim the
    body unwound holding must still be terminal — that universality is what
    makes the partition safe when the driver's own arms do not run.
    """

    async def _noop(self: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(LoopOps, "_fence_cancelled_iteration", _noop)
    monkeypatch.setattr(LoopOps, "_fence_live_iteration_claims", _noop)

    wf_exec.reset_app_registry_for_tests()
    try:
        flow_id, node_id = await _drive_the_cooperative_loop_cancel(
            wf_conn, wf_schema, wf_pool, key="loop_fence_door_alone"
        )
        live = await _live_iteration_claims(wf_conn, wf_schema, flow_id, node_id)
        assert live == [], f"the door left the iteration claim live: {live}"
    finally:
        wf_exec.reset_app_registry_for_tests()


async def test_the_drivers_local_fence_alone_settles_the_cancelled_iteration_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The driver's own fence is not redundant with the door's.

    With the door's nested-claim fence neutralised, the iteration claim must
    still be terminal when the driver's unwind arms run — those arms cover the
    windows in which the driver holds a claim the door never learns about.
    """

    async def _noop(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(wf_exec, "_fence_operator_cancelled_nested_claims", _noop)
    assert getattr(wf_exec._fence_operator_cancelled_nested_claims, "__name__", "") == "_noop"

    wf_exec.reset_app_registry_for_tests()
    try:
        flow_id, node_id = await _drive_the_cooperative_loop_cancel(
            wf_conn, wf_schema, wf_pool, key="loop_fence_local_alone"
        )
        live = await _live_iteration_claims(wf_conn, wf_schema, flow_id, node_id)
        assert live == [], f"the driver's local fence left the iteration claim live: {live}"
    finally:
        wf_exec.reset_app_registry_for_tests()
