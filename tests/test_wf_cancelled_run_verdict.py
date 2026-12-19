"""One verdict per run: the cancelled-run outcome's two contract claims.

Two properties are executed here rather than read:

* ``engine._run_tx1``'s widened conversion commits ``cancelled`` for a body
  that returned a result on an already-cancelled run — with the result
  dropped, the fork dropped, the ledger and attempt records agreeing, and no
  second verdict available on a repeat finalize of the same claim.
* a cancelled terminal that loses its exact claim to a phantom fence raises
  inside tx1 (so the jobs terminal is really undone) and the retry through
  ``terminalize_operator_cancelled_claim`` converges on the fenced row
  instead of raising forever.

Both drive the shipped engine statements against a real Postgres; no
collaborator is doubled.
"""

# ruff: noqa: S608  # Why: the schema identifier is the fixture-validated schema name; every caller value is $-bound.

from __future__ import annotations

import json
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._types import ChildSpec, ForkSpec
from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim
from taskq.workflows.engine import finalize_node
from tests._wf_fixtures import (
    claim_view,
    node_state,
    seed_edge,
    seed_flow,
    seed_join,
    seed_ledger_claim,
    seed_running_node,
)

pytestmark = pytest.mark.integration


async def _ledger_row(conn: asyncpg.Connection, schema: str, ledger_id: JobId) -> dict[str, Any]:
    rec = await conn.fetchrow(
        f'SELECT status::text AS status, result FROM "{schema}".wf_step_ledger WHERE id = $1',
        ledger_id,
    )
    assert rec is not None
    return {"status": rec["status"], "result": rec["result"]}


async def _attempt_outcomes(conn: asyncpg.Connection, schema: str, job_id: JobId) -> list[str]:
    rows = await conn.fetch(
        f'SELECT outcome FROM "{schema}".job_attempts WHERE job_id = $1 ORDER BY attempt',
        job_id,
    )
    return [str(r["outcome"]) for r in rows]


async def test_a_late_success_on_a_cancelled_run_commits_one_cancelled_verdict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The conversion's four surfaces agree and the repeat finalize writes nothing."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="cancelled")
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    worker_id, attempt, epoch = await claim_view(wf_conn, wf_schema, node_id)
    ledger_id, claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        attempt=attempt,
        epoch=epoch,
    )
    fork = ForkSpec(
        children=(
            ChildSpec(step_key="a.item", actor="wf", queue="default", map_index=0),
            ChildSpec(step_key="a.item", actor="wf", queue="default", map_index=1),
        )
    )

    final = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="succeeded",
        result={"value": 42},
        fork=fork,
        metadata={
            "wf_route": {"chosen": [{"arm": "A", "target": "a.item"}], "skipped": ["B"]},
            "wf_exit": {"exit_from": "a", "tag": "Done", "summary": "42"},
            "wf_loop_outcome": {"outcome": "done", "iteration": 1},
        },
        ledger_id=ledger_id,
        ledger_claimed_at=claimed_at,
    )

    assert final.applied, "the terminal CAS admitted the write"
    assert final.outcome == "cancelled", (
        f"a body result on a cancelled run must commit the cancel's verdict, got {final.outcome!r}"
    )

    state = await node_state(wf_conn, wf_schema, node_id)
    assert state["status"] == "cancelled"
    # The engine's no-result document is the empty object, never SQL NULL
    # (the row-codec's convention); what must not be here is the body's value.
    published = state["result"]
    if isinstance(published, str):
        published = json.loads(published)
    assert not published, f"the cancelled run published the body's result: {state['result']!r}"

    raw_metadata = await wf_conn.fetchval(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    metadata_doc = json.loads(raw_metadata) if isinstance(raw_metadata, str) else raw_metadata
    assert isinstance(metadata_doc, dict)
    for suppressed_key in (
        "wf_route",
        "wf_skip",
        "wf_exit",
        "wf_loop_outcome",
        "wf_result_hash",
    ):
        assert suppressed_key not in metadata_doc, (
            f"cancelled conversion leaked {suppressed_key}: {metadata_doc!r}"
        )
    decision_events = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".job_events WHERE job_id = $1 AND kind = 'decision'",
        node_id,
    )
    assert decision_events == 0, f"cancelled conversion wrote {decision_events} decision events"

    ledger = await _ledger_row(wf_conn, wf_schema, ledger_id)
    assert ledger["status"] == "cancelled", (
        f"the claim's ledger row disagrees: {ledger['status']!r}"
    )

    assert await _attempt_outcomes(wf_conn, wf_schema, node_id) == ["cancelled"]

    children = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' AND id <> $2",
        flow_id,
        node_id,
    )
    assert children == 0, f"the cancelled run forked {children} children"
    edges = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_edge WHERE flow_id = $1', flow_id
    )
    assert edges == 0, f"the cancelled run wrote {edges} edges"

    repeat = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="succeeded",
        result={"value": 43},
        ledger_id=ledger_id,
        ledger_claimed_at=claimed_at,
    )
    assert not repeat.applied, "a terminated claim must not commit a second verdict"
    repeat_state = await node_state(wf_conn, wf_schema, node_id)
    assert repeat_state["status"] == "cancelled"


async def test_a_failure_converted_to_cancelled_never_runs_the_failed_parent_cascade(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """tx2 must key on the COMMITTED verdict: a body failure the cancel
    converted is not a failed parent (no fail_closed cascade, no peer cancel,
    no second causal story on the root)."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="cancelled")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=1)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    # wf_edge.failure_policy defaults to 'fail_closed': this edge declares the
    # cascade the requested `failed` outcome would have triggered.
    await seed_edge(wf_conn, wf_schema, join_id, node_id, flow_id)
    worker_id, attempt, epoch = await claim_view(wf_conn, wf_schema, node_id)
    ledger_id, claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        attempt=attempt,
        epoch=epoch,
    )

    final = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="failed",
        error_class="RuntimeError",
        error_message="the body failed as the operator cancel committed",
        redact=None,
        ledger_id=ledger_id,
        ledger_claimed_at=claimed_at,
    )
    assert final.applied and final.outcome == "cancelled", final

    join = await wf_conn.fetchrow(
        f'SELECT status::text AS status, deps_pending, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        join_id,
    )
    assert join is not None
    assert join["status"] == "pending", f"the cascade moved the join: {join['status']!r}"
    assert int(join["deps_pending"]) == 1, "the converted terminal resolved the join's counter"
    meta = join["metadata"] if isinstance(join["metadata"], dict) else json.loads(join["metadata"])
    assert meta.get("blocking_reason") == "join", (
        f"the failed-parent cascade stamped the join: {meta!r}"
    )

    root = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root is not None
    assert root["status"] == "cancelled", (
        f"the converted node wrote a second run verdict: root reads {root['status']!r}"
    )
    assert await _attempt_outcomes(wf_conn, wf_schema, node_id) == ["cancelled"]


async def test_the_cancelled_terminal_lost_to_a_phantom_fence_rolls_back_and_the_retry_converges(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """``_classify_own_ledger_no_match``'s raise undoes the jobs terminal, and
    the door's own recovery adopts the fenced row and settles it."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="cancelled")
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    worker_id, attempt, epoch = await claim_view(wf_conn, wf_schema, node_id)
    ledger_id, claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        attempt=attempt,
        epoch=epoch,
    )
    # The phantom fence: a fenced row whose instant is NEWER than the claim
    # the terminal presents, so LEDGER_TERMINAL_BY_ID_SQL's re-mint guard
    # refuses it.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".wf_step_ledger '
        "SET status = 'fenced', updated_at = clock_timestamp() + interval '1 second' WHERE id = $1",
        ledger_id,
    )

    with pytest.raises(RuntimeError, match="lost its exact claim"):
        await finalize_node(
            module_pg_pool,
            wf_sql,
            flow_id=flow_id,
            job_id=node_id,
            step_key="a",
            worker_id=worker_id,
            attempt=attempt,
            claim_epoch=epoch,
            outcome="cancelled",
            error_class="WorkflowCancelled",
            error_message="cancelled by an operator before the node completed",
            ledger_id=ledger_id,
            ledger_claimed_at=claimed_at,
        )

    # The raise is inside tx1's own transaction: the jobs terminal is undone.
    state = await node_state(wf_conn, wf_schema, node_id)
    assert state["status"] == "running", (
        f"the raise left the jobs terminal committed ({state['status']!r}) — recovery has "
        "nothing to retry"
    )

    # The recovery pass: the engine door re-adopts the fenced claim and settles it.
    verdict = await terminalize_operator_cancelled_claim(
        module_pg_pool,
        schema=wf_schema,
        worker_id=worker_id,
        job_id=node_id,
        attempt=attempt,
        claim_epoch=epoch,
    )
    assert verdict == "applied", f"the recovery retry answered {verdict!r}"
    assert (await node_state(wf_conn, wf_schema, node_id))["status"] == "cancelled"
    assert (await _ledger_row(wf_conn, wf_schema, ledger_id))["status"] == "cancelled", (
        "the recovered claim's ledger row must carry the same verdict as the jobs row"
    )

    # Exactly one verdict: a second recovery pass over the settled row writes nothing.
    again = await terminalize_operator_cancelled_claim(
        module_pg_pool,
        schema=wf_schema,
        worker_id=worker_id,
        job_id=node_id,
        attempt=attempt,
        claim_epoch=epoch,
    )
    assert again == "fenced", f"a settled cancelled claim answered {again!r}, not a fence"
    assert (await _ledger_row(wf_conn, wf_schema, ledger_id))["status"] == "cancelled"


async def test_a_cancelled_node_beside_live_work_never_flips_the_root_cancelled(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The mirror of the conversion: the ROOT only becomes ``cancelled`` when
    the operator flipped it or when nothing on the run is live. A per-node
    cancel (the deadline's / a ladder's ``cancelled`` terminal) beside live
    work must not flip the root — otherwise every later legitimate success on
    that run would be converted and lose its result."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    dead = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', finished_at = clock_timestamp() "
        "WHERE id = $1",
        dead,
    )
    await seed_running_node(wf_conn, wf_schema, flow_id, step_key="b")

    await wf_conn.fetch(wf_sql.workflow_root_maintain, 50)

    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert status == "running", (
        f"a per-node cancel beside a live node finalized the root {status!r}: "
        "every later success on this run would be converted to cancelled"
    )


async def test_a_terminal_effect_rows_success_stands_on_a_cancelled_run(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The conversion's one documented exemption: a materialized
    ``wf_after_terminal_effect`` row's committed intent is a durable
    obligation the cancel must not revoke, so its success is NOT converted."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="cancelled")
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        node_id,
        json.dumps({"wf_after_terminal_effect": True}),
    )
    worker_id, attempt, epoch = await claim_view(wf_conn, wf_schema, node_id)
    ledger_id, claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        attempt=attempt,
        epoch=epoch,
    )

    final = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="a",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="succeeded",
        result={"effect": "delivered"},
        ledger_id=ledger_id,
        ledger_claimed_at=claimed_at,
    )
    assert final.applied and final.outcome == "succeeded", (
        f"the terminal-effect exemption did not hold: {final.outcome!r}"
    )
    state = await node_state(wf_conn, wf_schema, node_id)
    assert state["status"] == "succeeded"
    published = state["result"]
    if isinstance(published, str):
        published = json.loads(published)
    assert published == {"effect": "delivered"}, published
