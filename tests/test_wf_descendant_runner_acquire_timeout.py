"""Descendant ``FlowRunner`` instances minted by ``_runner_for_flow`` inherit
their parent runner's ``acquire_timeout`` settlement bound.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from taskq.workflows import Promise, WorkflowApp, build, step
from taskq.workflows._worker_execution import get_compiled_workflow
from taskq.workflows.api._runner import FlowRunner
from tests._wf_fixtures import seed_flow

if TYPE_CHECKING:
    import asyncpg

pytestmark = pytest.mark.integration

_PARENT_BOUND = 42.0


async def test_descendant_runner_inherits_parent_acquire_timeout(
    wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
) -> None:
    """A child runner minted for a spawned sub-flow keeps the parent's pool
    checkout bound instead of falling back to the 5.0 s default."""
    child_name = "descendant-acquire-timeout-contract"

    app = WorkflowApp()

    @app.actor(queue="cpu", max_attempts=1)
    async def leaf(ctx: object) -> dict[str, object]:
        return {}

    @app.workflow(child_name)
    def child_wf() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    app.get(child_name)

    child_flow_id = await seed_flow(wf_conn, wf_schema, workflow=child_name)
    parent = FlowRunner(
        get_compiled_workflow(child_name),
        wf_pool,
        wf_schema,
        acquire_timeout=_PARENT_BOUND,
    )
    child = await parent._runner_for_flow(child_flow_id)  # pyright: ignore[reportPrivateUsage]  # Why: tests the child-runner factory seam directly.

    assert child is not None, "child runner must resolve from the stamped workflow name"
    assert child._acquire_timeout == _PARENT_BOUND, (  # pyright: ignore[reportPrivateUsage]  # Why: asserts the inherited checkout bound.
        f"descendant runner fell back to {child._acquire_timeout}, expected {_PARENT_BOUND}"
    )
