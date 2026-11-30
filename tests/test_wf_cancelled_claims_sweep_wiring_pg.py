"""The registered ``wf_cancelled_claims`` arm, driven by the real leader loop on
real rows.

Every other test of the cancel-marked-claim recovery calls
``workflows/_sweep.reclaim_cancelled_claims`` DIRECTLY with a hand-seeded row.
The spec registry's own pins (``tests/test_audit_sweep_registry_differential.py``)
run the real ``_leader_sweeps._sweep_loop`` but over a double whose ``fetch``
always answers ``[]``, so the arm is admitted, called and returns zero: no
candidate row ever travels from the registry, through the arm's own statement,
into the engine's operator-cancel terminal.

This test closes that gap: a real migrated schema, a real ``PostgresBackend``,
the real ``_sweep_loop``, and a cancel-marked running node whose lease lapsed
past the shared reclaim ladder. The observation is the row itself — "the loop
settled it" has to mean the node reached the workflow cancel's own terminal,
not that some other writer got there first (the generic reclaim excludes
workflow nodes, so a generic verdict here would be the ownership bug).
"""

# ruff: noqa: S608  # Why: the only interpolation is the fixture-validated schema identifier; every value is $-bound.

from __future__ import annotations

from datetime import timedelta

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import WorkerDeps
from tests._loop_control import managed_loop
from tests._wf_fixtures import seed_flow, seed_running_node

pytestmark = pytest.mark.integration

_SWEEP_INTERVAL = 0.05

#: The shared ladder is ``now - cancellation_grace - cleanup_grace - 60s``; the
#: lease is pulled far past it so no clock skew can hide the row.
_LAPSED = "now() - interval '10 minutes'"


def _deps(module_pg_schema: ModulePgSchema, pool: asyncpg.Pool) -> WorkerDeps:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": module_pg_schema.pg_dsn,
            "TASKQ_SCHEMA_NAME": module_pg_schema.schema_name,
            "TASKQ_SWEEP_INTERVAL": str(_SWEEP_INTERVAL),
            "TASKQ_HEARTBEAT_INTERVAL": "0.5",
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.1",
            "TASKQ_LOCK_LEASE": "3.0",
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "1.2",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.5",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",
            # The shipped graces, at zero: the ladder keeps its 60 s constant.
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
        },
        validate=False,
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )
    # The sweep table lives in the leader-gated section of the tick.
    deps.is_leader.set()
    return deps


def _ctx(module_pg_schema: ModulePgSchema, pool: asyncpg.Pool) -> SweepContext:
    deps = _deps(module_pg_schema, pool)
    backend = PostgresBackend(
        deps=deps,  # type: ignore[arg-type]  # Why: WorkerDeps is the BackendDeps the runtime uses.
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )
    return SweepContext(
        deps=deps,
        backend=backend,
        clock=SystemClock(),
        worker_id=new_uuid(),
    )


async def test_the_registered_arm_settles_a_cancel_marked_node_past_the_ladder(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """One leader tick must carry a cancel-marked, lease-lapsed node from the
    spec's own candidate statement into the engine's cancelled terminal — and
    leave a cancel-marked node whose lease still holds alone (the control: the
    arm's own deadline, not "every marked node")."""
    from taskq.worker import _leader_sweeps

    schema = module_pg_schema.schema_name
    flow_id = await seed_flow(module_pg_pool, schema)
    lapsed = await seed_running_node(module_pg_pool, schema, flow_id, step_key="lapsed")
    holding = await seed_running_node(module_pg_pool, schema, flow_id, step_key="holding")
    await module_pg_pool.execute(
        f'UPDATE "{schema}".jobs SET cancel_phase = 1, lock_expires_at = {_LAPSED} WHERE id = $1',
        lapsed,
    )
    await module_pg_pool.execute(
        f'UPDATE "{schema}".jobs SET cancel_phase = 1 WHERE id = $1',
        holding,
    )
    ctx = _ctx(module_pg_schema, module_pg_pool)

    async def _settled() -> bool:
        status = await module_pg_pool.fetchval(
            f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1', lapsed
        )
        return status == "cancelled"

    async with managed_loop(
        lambda shutdown: _leader_sweeps._sweep_loop(ctx, shutdown), name="sweep-loop"
    ):
        await wait_for_condition(
            _settled,
            description=(
                "the leader loop must settle a cancel-marked node whose lease lapsed past the "
                "reclaim ladder (the wf_cancelled_claims arm, reached through its registration)"
            ),
            timeout=60.0,
            poll_interval=0.02,
        )

    row = await module_pg_pool.fetchrow(
        f'SELECT status::text AS status, error_class, locked_by_worker FROM "{schema}".jobs '
        "WHERE id = $1",
        lapsed,
    )
    assert row is not None
    # The engine's terminal, not a generic job-row verdict: the ownership the
    # generic reclaim gave up for workflow nodes.
    assert row["error_class"] == "WorkflowCancelled", dict(row)
    assert row["locked_by_worker"] is None, dict(row)

    held = await module_pg_pool.fetchrow(
        f'SELECT status::text AS status, error_class, locked_by_worker FROM "{schema}".jobs '
        "WHERE id = $1",
        holding,
    )
    assert held is not None
    assert held["status"] == "running", (
        "the arm settled a cancel-marked node whose lease still holds - its candidate "
        f"deadline was never applied ({dict(held)})"
    )
    assert held["locked_by_worker"] is not None, dict(held)
