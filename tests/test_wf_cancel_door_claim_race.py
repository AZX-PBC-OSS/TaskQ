"""The operator-cancel door's claim-identity fence (review area
``cancel-fencing-races``), measured on the real engine.

The door's docstring claims the unheld fence is "sound because a re-claim bumps
the epoch, so a stale read can only lose the fence". ``terminalize_operator_
cancelled_claim``'s ``attempt=None``/``claim_epoch=None`` branch ("the ladder's
unheld class") makes the ROW's own current identity the fence. The
registered-identity arm is pinned
(``test_wf_operator_cancel_channel.py::test_a_stale_claim_cannot_fence_the_
reclaimed_attempts_ledger``); the unheld arm — the one the cancel ladder's
orphan walk and nothing else reaches — is pinned here: pause the door at its
nested-fence seam, perform a SAME-WORKER re-claim across the pause (the shape
the worker fence cannot catch), and check what the door wrote.

The shutdown budget's per-claim cost (the RELEASING phase's serial, unbounded
``_shielded_workflow_cancel`` walk) is pinned behaviourally in
``tests/test_wf_cancel_review_pins.py``: the phase is bounded by the remaining
budget, settles claims concurrently, and bounds the door's ``pool.acquire()``
by ``dispatcher_command_timeout``. Counting the door's round trips here would
re-pin the shape rather than the contract (the round-trip count is an
implementation detail that a legitimate engine change moves), so this file
keeps only the fence measurement.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

from typing import Any, cast

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.settings import WorkerSettings
from taskq.testing.settings import make_integration_settings
from taskq.worker._wf_seam import WorkflowCancelVerdict, terminalize_workflow_operator_cancel
from taskq.worker.deps import WorkerDeps
from taskq.workflows import _worker_execution as seam
from tests._wf_fixtures import seed_flow, seed_ledger_claim, seed_running_node

pytestmark = pytest.mark.integration


def _worker_deps(settings: WorkerSettings, pool: asyncpg.Pool) -> WorkerDeps:
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
        workflow_execution_capable=True,
    )


async def _seed_claimed_node(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId, JobId, int, JobId, Any]:
    """A run with one CLAIMED node and its current ledger claim.

    Returns (flow, node, holder, attempt, ledger_id, claimed_at) — the same
    shape ``test_wf_operator_cancel_channel._seed_claimed_node`` builds, plus
    the claim's own identity so the probe can assert on the exact row.
    """
    flow_id = await seed_flow(conn, schema)
    node_id = await seed_running_node(conn, schema, flow_id, step_key="run")
    row = await conn.fetchrow(
        f"SELECT attempt::int AS attempt, claim_epoch::int AS epoch, "
        f'locked_by_worker FROM "{schema}".jobs WHERE id = $1',
        node_id,
    )
    assert row is not None
    ledger_id, claimed_at = await seed_ledger_claim(
        conn,
        schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        attempt=int(row["attempt"]),
        epoch=int(row["epoch"]),
    )
    holder = row["locked_by_worker"]
    assert holder is not None
    return flow_id, node_id, JobId(holder), int(row["attempt"]), ledger_id, claimed_at


async def _ledger_status(conn: asyncpg.Connection, schema: str, ledger_id: JobId) -> str:
    status = await conn.fetchval(
        f'SELECT status::text FROM "{schema}".wf_step_ledger WHERE id = $1', ledger_id
    )
    assert status is not None, "the ledger row vanished"
    return cast(str, status)


@pytest.mark.integration
async def test_unheld_door_loses_its_fence_to_a_same_worker_reclaim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The unheld (``attempt=None``) door read an identity it may not own.

    The window: the door's own row read pins the identity it will PRESENT (the
    ``attempt = cast(int, rec["attempt"])`` branch), and the fence is applied
    several separate ``pool.acquire()`` round trips later. A same-worker
    re-claim landing in that window bumps attempt+epoch, which the row CAS
    refuses — the write must not land, and the door must not leave the dead
    generation's ledger row live beside it.
    """
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    flow_id, node_id, holder, attempt, ledger_id, _claimed_at = await _seed_claimed_node(
        wf_conn, wf_schema
    )
    deps = _worker_deps(settings, wf_pool)
    real_fence = seam._fence_operator_cancelled_nested_claims  # pyright: ignore[reportPrivateUsage]
    reclaimer: dict[str, object] = {}

    async def _reclaim_across_the_pause(*args: object, **kwargs: object) -> None:
        # THE INTERLEAVING: a same-worker re-claim (attempt 2, epoch 1) with
        # its own ledger claim, landing after the door's identity read and
        # before its terminal.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET attempt = 2, claim_epoch = 1 WHERE id = $1',
            node_id,
        )
        new_ledger, _new_at = await seed_ledger_claim(
            wf_conn,
            wf_schema,
            flow_id=flow_id,
            job_id=node_id,
            step_key="run",
            attempt=2,
            epoch=1,
        )
        reclaimer["ledger_id"] = new_ledger
        await real_fence(*args, **kwargs)

    monkeypatch.setattr(seam, "_fence_operator_cancelled_nested_claims", _reclaim_across_the_pause)

    verdict = await terminalize_workflow_operator_cancel(deps, holder, job_id=node_id)

    assert reclaimer, "the probe never landed its re-claim"
    assert verdict is WorkflowCancelVerdict.FENCED, (
        "the unheld door terminalised a row a re-claim now owns"
    )
    row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, attempt::int AS attempt, "
        f'claim_epoch::int AS epoch FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert row is not None
    assert (row["status"], int(row["attempt"]), int(row["epoch"])) == ("running", 2, 1), dict(row)
    # The reclaimed generation's claim is untouched: no verdict was written
    # around a live claim.
    new_ledger = cast(JobId, reclaimer["ledger_id"])
    assert await _ledger_status(wf_conn, wf_schema, new_ledger) == "running"
    # And the superseded generation's claim is not left 'running' with no
    # writer behind it (the door's fenced arm is that row's last writer).
    assert await _ledger_status(wf_conn, wf_schema, ledger_id) == "fenced", (
        "the dead generation's ledger row is still 'running' with no writer"
    )
    assert attempt == 1  # the seeded generation, for the record
