"""Negative type probes for the workflows public API (checkers pinned in
``[dependency-groups].typeprobe``).

Run:  uv run --no-sync python tests/typeprobe/_gate.py
      (the CI `type-probes` job's single step; the corpus is checked under
      THIS directory's own pyrightconfig.json — not the root pyproject)

Each ``MUST_ERROR(rules)`` marker names a wrong-shape call that must fail on
both pinned checkers with one of the declared rule-ids (an unrelated error
cannot satisfy a marker).

The probes pass well-typed values everywhere except the asserted violation:
any unmarked error fails the gate.

The root pyproject's ``tests`` executionEnvironment sets
``reportArgumentType = false`` for duck-typed test seams, so this corpus
carries its own ``pyrightconfig.json`` with strict argument checking.
"""

from __future__ import annotations

import uuid

import asyncpg

from taskq.backend._protocol import JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.context import WorkflowSteps
from taskq.workflows.engine import finalize_node, render_workflow_sql
from taskq.workflows.ledger import insert_flow_run

#: A stand-in identity for the probes' id-shaped kwargs (JobId is a UUID
#: NewType — the probe binds the shape, it never runs).
_JID = JobId(uuid.UUID(int=0))


async def probe_entry_is_any(conn: asyncpg.Connection) -> None:
    wsql = render_workflow_sql("public")
    # MUST_ERROR(reportArgumentType, invalid-argument-type): *entry* is the
    # flow definition's registered shape — the core wants the FlowEntry
    # protocol (actor/queue/max_attempts/retry_kind/payload/trace_id); a
    # bare int (or any attribute-less object) must be a checker error.
    # shipped: ``entry: FlowEntry`` (ledger.py) — the typed door holds.
    await insert_flow_run(
        conn, wsql, entry=42, run_key="k"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type)


async def probe_workflow_steps_conn_is_any(conn: asyncpg.Connection) -> None:
    # MUST_ERROR(reportArgumentType, invalid-argument-type): the step
    # surface binds a connection pool (Pool — the acquisition seam; the
    # claim and the terminal each take their own connection) + statement
    # bundle (WorkflowSql); arbitrary objects must not type-check.
    steps = WorkflowSteps(
        42, "not-a-bundle", flow_id=conn, job_id=conn
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type)
    await steps.step("s", _body)


async def _body() -> str:
    return "ran"


async def probe_bad_outcome(pool: asyncpg.Pool, wsql: WorkflowSql) -> None:
    # MUST_ERROR(reportArgumentType, invalid-argument-type): outcome is
    # Literal['succeeded','failed','cancelled','crashed','abandoned'].
    await finalize_node(
        pool,
        wsql,
        flow_id=_JID,
        job_id=_JID,
        step_key="s",
        worker_id=_JID,
        attempt=1,
        claim_epoch=0,
        outcome="skipped",  # MUST_ERROR(reportArgumentType, invalid-argument-type)
    )


async def probe_envelope_payload_is_not_any(conn: asyncpg.Connection, wsql: WorkflowSql) -> None:
    # MUST_ERROR(reportAttributeAccessIssue, unresolved-attribute): the
    # LedgerClaim envelope's result payload is jsonvalue-typed — an
    # arbitrary member access on it must red on both checkers (the
    # envelope is the typed door; its payload is not an Any-shaped
    # anything-goes).
    from taskq.workflows.ledger import memoized_step_result

    memo = await memoized_step_result(
        conn=conn,
        wsql=wsql,
        flow_id=_JID,
        step_key="s",
        map_index=None,
    )
    if memo is not None:
        memo.result.anything_at_all()  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute) (arbitrary member on the typed payload)
