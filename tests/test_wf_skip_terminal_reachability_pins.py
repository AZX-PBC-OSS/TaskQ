"""The ``skip=`` node's terminal on the FLEET execution door.

A ``skip=`` predicate is a dispatch-time decision: the node terminalises
``succeeded`` with the skip record and its absorbing joins receive the typed
skip item, with no body invocation and no ledger attempt for the downstream.
``_finalize_skipped`` is the one seat that writes that terminal, and both
drivers — the dev-loop door (``_run_node``) and the worker-hosted door
(``run_fleet_claimed_step`` → ``_execute_claimed``) — reach it through the
shared claim tail.

``_finalize_skipped`` keys the terminal on the CLAIM's own attempt, threaded
from the claim tail (``_execute_claimed_tail`` → ``attempt=attempt``). It is
never re-derived from the driver's row dict: the fleet door's row
(``execute_flow_job``'s hand-built read model) carries no ``attempt`` key at
all, and the dev-loop row (``CLAIMABLE_NODES_SQL_TEMPLATE``) carries the
PRE-claim attempt, so a re-derivation was a ``KeyError`` on one door and an
off-by-one on the other. The test below drives the fleet door end to end; the
dev-loop side of the same seat is pinned by
``tests/test_wf_runner_pins.py::test_skip_predicate_decided_at_dispatch``.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows import Promise, StepContext, WorkflowApp, build, step
from taskq.workflows import _worker_execution as seam
from tests.test_wf_operator_cancel_channel import (  # pyright: ignore[reportPrivateUsage]  # Why: the suite's one builder of a real claimed row; a second hand-built claim here would pin this seat against a drifting copy of the harness.
    _decode_meta,
    _dispatch_one,
    _DoorHarness,
)

pytestmark = pytest.mark.integration


def _skipping_topology(harness: _DoorHarness) -> Any:
    """One guarded step whose predicate fires immediately."""

    async def _never_runs(ctx: StepContext) -> dict[str, int]:
        harness.body_started.set()
        return {"ran": 1}

    return lambda: build(step(_never_runs, key="guarded", skip=lambda _state: True))


async def test_a_skipped_node_terminalises_through_the_fleet_door(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The fleet door's skip terminal lands: succeeded, with the skip record.

    The predicate fires, so the body must not run and the node must commit
    the skip envelope — the documented dispatch-time semantics, reached
    through the door every worker-hosted node takes.
    """
    seam.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness = _DoorHarness(app, "skip_reachability_fleet")
    topology = _skipping_topology(harness)

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return topology()

    try:
        _flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, wf_pool)
        execution = await seam.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(job.locked_by_worker),  # type: ignore[arg-type]
            job=job,
        )

        assert execution.outcome == "skipped", execution
        assert not harness.body_started.is_set(), "a skipped node ran its body"
        row = await wf_conn.fetchrow(
            f"SELECT status::text AS status, result, error_class "
            f'FROM "{wf_schema}".jobs WHERE id = $1',
            node_id,
        )
        assert row is not None
        assert row["status"] == "succeeded", dict(row)
        assert row["error_class"] is None, dict(row)
        assert _decode_meta(row["result"] or {}).get("skipped") is True, dict(row)
    finally:
        seam.reset_app_registry_for_tests()
