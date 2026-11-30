"""The two gates in front of the out-of-band workflow cancel terminal.

Every worker-side operator cancel (the cancel ladder's drain, the shutdown
orchestration's RELEASING arm, the dispatch doors) reaches the workflow engine
through exactly two gates, and each gate has a job that no other pin holds:

1. ``terminalize_workflow_operator_cancel`` decides *whether this worker may
   ask the engine at all*. A worker the dispatch fence never hands a workflow
   row to (``deps.workflow_execution_capable`` false), or a deployment without
   the flows extra (the lazy import resolves to ``None``), must answer
   ``NOT_WORKFLOW`` **without touching the estate** — the caller's generic
   ``mark_cancelled`` / ``mark_abandoned`` then owns the row exactly as before.
   Getting this wrong in either direction is silent: too permissive and a
   vanilla job is handed to a workflow terminal, too strict and a workflow node
   is settled by a generic writer around its step ledger.

2. ``terminalize_operator_cancelled_claim`` decides *whether this caller owns
   the claim*. Two shapes carry the difference between "a peer owns it" and
   "the pre-fence read said it was mine":

   * a caller with **no claim identity** (the ladder's unheld/orphan class —
     ``attempt=None, claim_epoch=None``) must be refused by the row's
     ``locked_by_worker`` alone, *before* the nested-claim fence runs. Otherwise
     the stale caller stamps the CURRENT owner's live nested claims on its way
     to a finalize that then declines — the nested claims are stranded with no
     writer, which is the phantom this fence exists to prevent;
   * a finalize that DECLINES after the pre-fence admitted the row must be
     reported as ``fenced``, never ``applied``: the caller treats ``applied`` as
     "this claim is settled" and stops re-reading the row.
"""

# ruff: noqa: S608  # Why: every schema interpolation is the fixture-validated test schema identifier, never user input; every value is $-bound.

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.worker import _wf_seam
from taskq.worker._wf_seam import WorkflowCancelVerdict, terminalize_workflow_operator_cancel
from taskq.workflows import _worker_execution as door
from taskq.workflows import engine
from taskq.workflows._types import FinalizeResult
from tests._wf_fixtures import seed_flow, seed_ledger_claim, seed_running_node

if TYPE_CHECKING:
    import asyncpg


# ── gate 1: the worker's capability / extra gate ──────────────────────────


async def test_a_worker_without_workflow_capability_answers_not_workflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker the dispatch fence never hands a workflow row to must not ask
    the engine: the answer is ``NOT_WORKFLOW`` and no pool, schema or settings
    handle is touched (the stub deps object carries none of them)."""
    monkeypatch.setattr(_wf_seam, "_seam_cache", {"module": door})

    verdict = await terminalize_workflow_operator_cancel(
        cast(Any, SimpleNamespace(workflow_execution_capable=False)),
        new_uuid(),
        job_id=JobId(new_uuid()),
    )

    assert verdict is WorkflowCancelVerdict.NOT_WORKFLOW, verdict


async def test_a_deployment_without_the_flows_extra_answers_not_workflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The extra-less deployment memoises an unresolvable seam; even a worker
    that believes itself capable must answer ``NOT_WORKFLOW`` there rather than
    reach into a module that was never imported."""
    monkeypatch.setattr(_wf_seam, "_seam_cache", {})

    verdict = await terminalize_workflow_operator_cancel(
        cast(Any, SimpleNamespace(workflow_execution_capable=True)),
        new_uuid(),
        job_id=JobId(new_uuid()),
    )

    assert verdict is WorkflowCancelVerdict.NOT_WORKFLOW, verdict


# ── gate 2: the claim-ownership fence ────────────────────────────────────


async def test_an_identity_less_caller_cannot_fence_a_foreign_workers_nested_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The ladder's unheld class presents no claim identity, so the row's
    ``locked_by_worker`` is its only ownership proof. A caller that lost the
    row to another worker must be refused BEFORE the nested-claim fence runs:
    the current owner's live substep claim stays this-side untouched."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")
    stale_worker = new_uuid()
    owner = new_uuid()
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET locked_by_worker = $2, attempt = 2, claim_epoch = 1 '
        "WHERE id = $1",
        node_id,
        owner,
    )
    await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        attempt=2,
        epoch=1,
    )
    nested_id, _nested_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key=f"{node_id}/stage",
        attempt=2,
        epoch=1,
    )

    verdict = await door.terminalize_operator_cancelled_claim(
        wf_pool,
        schema=wf_schema,
        worker_id=JobId(stale_worker),
        job_id=node_id,
    )

    assert verdict == "fenced", verdict
    node = await wf_conn.fetchrow(
        f'SELECT status::text AS status, locked_by_worker FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert node is not None
    assert node["status"] == "running", dict(node)
    assert node["locked_by_worker"] == owner, dict(node)
    nested = await wf_conn.fetchrow(
        f'SELECT status::text AS status FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        nested_id,
    )
    assert nested is not None
    assert nested["status"] == "running", (
        f"the foreign attempt's live nested claim was fenced by a caller that "
        f"no longer owned the row: {dict(nested)}"
    )


async def test_a_declined_finalize_is_reported_fenced_never_applied(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pre-fence read can admit a row that a peer settles before the
    terminal lands. The door must then report ``fenced``: ``applied`` tells the
    caller the claim is settled and it stops looking at the row."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")
    row = await wf_conn.fetchrow(
        f"SELECT locked_by_worker, attempt::int AS attempt, claim_epoch::int AS claim_epoch "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert row is not None and row["locked_by_worker"] is not None
    await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        attempt=int(row["attempt"]),
        epoch=int(row["claim_epoch"]),
    )

    async def _declined(*args: object, **kwargs: object) -> FinalizeResult:
        return FinalizeResult(applied=False, attempt=None, outcome="cancelled")

    monkeypatch.setattr(engine, "finalize_node", _declined)

    verdict = await door.terminalize_operator_cancelled_claim(
        wf_pool,
        schema=wf_schema,
        worker_id=JobId(row["locked_by_worker"]),
        job_id=node_id,
        attempt=int(row["attempt"]),
        claim_epoch=int(row["claim_epoch"]),
        acquire_timeout=30.0,
    )

    assert verdict == "fenced", verdict
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert status == "running", status
