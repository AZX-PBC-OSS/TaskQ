# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The mixed-executor window's memo ranking (docs/guides/upgrading/breaking-changes.md's cutover claim).

A later attempt's scoped ``failed`` ledger row must hide an earlier attempt's
bare ``succeeded`` row for the same substep, or a mixed old/new executor window
re-runs a side effect the ledger recorded as done. The pin drives the real memo
read on real PostgreSQL.
"""

from __future__ import annotations

from typing import Any

import asyncpg

from taskq._ids import new_uuid
from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, step
from taskq.workflows.ledger import memoized_substep_result


async def test_a_later_attempts_scoped_failure_hides_an_earlier_bare_success(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    async def body(ctx: StepContext) -> str:
        return "unused"

    app = WorkflowApp()

    @app.workflow("cutover_docs_shadow")
    def wf() -> Promise[object]:
        return build(step(body, key="solo"))

    runner = FlowRunner(app.get("cutover_docs_shadow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    job_id: Any = await wf_conn.fetchval(
        f'SELECT id FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'solo'",
        flow_id,
    )
    insert = (
        f'INSERT INTO "{wf_schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status, result) "
        "VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, $8::jsonb)"
    )
    # the old executor's call: attempt 1, bare name, landed succeeded
    await wf_conn.execute(insert, new_uuid(), flow_id, job_id, "x", 1, 1, "succeeded", '"done"')
    # the new executor's later claim of the same substep, scoped, failed
    await wf_conn.execute(insert, new_uuid(), flow_id, job_id, f"{job_id}/x", 2, 2, "failed", None)

    memo = await memoized_substep_result(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_keys=[f"{job_id}/x", "x"],
        map_index=None,
    )

    assert memo is not None
    assert (memo.step_key, memo.status) == (f"{job_id}/x", "failed"), (
        "a later scoped failure must hide an earlier bare success; the read answered "
        f"{(memo.step_key, memo.status)!r}"
    )
