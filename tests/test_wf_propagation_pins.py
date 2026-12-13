"""The failed-parent propagation's pins — the FAIL-CLOSED peer-cascade and
the COLLECT fan-in (each pin's red is a real mutation of the shipped rule,
observed and recorded).


* **fail_closed (the default)** — a parent's TERMINAL failure (the ladder
  exhausted or a non-retryable class) fails the join CLOSED by a
  flow-scoped transition set: the joined node blocks with
  ``blocking_reason='failed_parent'`` naming the failed parent, and the
  run's other graph members are PEER-CANCELLED with the record
  ``by='peer_failure', cascade_from=<node>`` (the cancel-origin marker +
  ``metadata.peer_cancel``). A RESTING peer is cancelled outright; a RUNNING
  peer takes only its own cooperative phase-1 mark, so the root's failure is
  withheld until that body unwinds and is then committed by the maintenance
  leg — never a failed root over an executing peer. The record never shows a
  hanging join.
* **collect** — child failures do not cascade: at exhaustion the failure
  fans in as the typed ``FailureInfo`` item (the estate's ``ErrorInfo``
  envelope embedded — never re-spelled) and the join FIRES with the typed
  partial result; a SKIP fans in with ZERO ledger rows (a skip is not an
  attempt).

The composition invariant (P3 decision 7): ladder retries emit no
terminal — the fan-in/cascade happens only at exhaustion, strictly after
the last ladder attempt (the ts-ordered pin).

Driven against a live Postgres through the REAL engine; the seed helpers
live in ``tests/_wf_fixtures.py``; the red sink flushes to
``.measurements/t06-propagation-reds.json`` (a file that gets READ).
"""

from __future__ import annotations

import json
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._status import reconstruct_workflow_status
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows.engine import fan_in_skip, finalize_node, render_workflow_sql
from tests._wf_fixtures import (
    RedLog,
    claim_view,
    fire_count,
    node_state,
    seed_flow,
    seed_join,
    seed_ledger_claim,
    seed_running_node,
)


async def _seed_map(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    flow_id: JobId,
    *,
    n: int,
    policy: str,
    join_step: str = "join",
) -> tuple[JobId, list[JobId]]:
    """A map shape: N children + one join whose edges declare *policy*
    (the edge-ledger record the propagation rule reads)."""
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key=join_step, deps=n)
    children = [
        await seed_running_node(wf_conn, wf_schema, flow_id, step_key=f"c{i}") for i in range(n)
    ]
    for child in children:
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
            "VALUES ($1, $2, $3, $4)",
            join_id,
            child,
            flow_id,
            policy,
        )
    return join_id, children


async def _terminalize(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    node_id: JobId,
    *,
    outcome: str = "succeeded",
) -> None:
    """The parent's terminal write, tx1's shape (the fenced CAS)."""
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2, finished_at = now() '
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        node_id,
        outcome,
    )


async def _ledger_rows(
    wf_conn: asyncpg.Connection, wf_schema: str, flow_id: JobId, step_key: str
) -> list[asyncpg.Record]:
    return await wf_conn.fetch(
        f'SELECT attempt, status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = $2 ORDER BY attempt",
        flow_id,
        step_key,
    )


# ── Pin 1: the stranded JOIN (the fail-closed resolution) ───────────────


@pytest.mark.integration
async def test_pin1_fail_closed_join_resolves_never_hangs(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fail_closed join whose parent TERMINALLY fails must not hang: the
    joined node's side of the counter is resolved by the flow-scoped
    transition (blocked-with-reason naming the parent), the flow fails.
    The parent's failed
    finalize plain-decrements (or never resolves), the join stays
    join-wait / fires silently over a partial — the record shows a hanging
    join. The mutation scenario: the cascade statement's block arm dropped —
    the join never resolves, the pin reds."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id, children = await _seed_map(wf_conn, wf_schema, flow_id, n=2, policy="fail_closed")
    ledger_id, claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow_id, job_id=children[0], step_key="c0", attempt=1, epoch=0
    )

    result = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=children[0],
        step_key="c0",
        worker_id=(await claim_view(wf_conn, wf_schema, children[0]))[0],
        attempt=1,
        claim_epoch=0,
        outcome="failed",  # the ladder exhausted: a terminal failure
        error_class="ValueError",
        error_message="boom",
        redact=None,
        ledger_id=ledger_id,
        ledger_claimed_at=claimed_at,
    )
    assert result.applied

    # no fire row, ever.
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # the joined node is blocked-with-reason naming the failed parent — never a
    # hanging join-wait row.
    state = await node_state(wf_conn, wf_schema, join_id)
    propagation_redlog.red(
        "t06-pin1-stranded-join",
        "the cascade's block arm dropped (the block-arm-less shape: the "
        "join stays join-wait or fires over the failed parent)",
        {
            "status": state["status"],
            "deps_pending": state["deps_pending"],
            "blocking_reason": state["metadata"].get("blocking_reason"),
        },
    )
    assert state["metadata"].get("blocking_reason") == "failed_parent", (
        f"the join is unresolved: {state} — a failed parent must not strand "
        "the join (the record never shows a hanging join)"
    )
    assert state["metadata"].get("failed_step") == "c0"
    assert state["status"] == "pending", "blocked is a pending-row representation"

    # The fail-closed cascade's root verdict. The running peer is left running
    # under the cooperative phase-1 mark (its body is still executing), so the
    # root's failure is withheld until it unwinds; the run then terminalizes
    # through the maintenance leg — never a failed root under an executing peer.
    flow_state = await node_state(wf_conn, wf_schema, flow_id)
    assert flow_state["status"] == "running", (
        f"the root failed while a cooperatively marked peer was still running: {flow_state}"
    )
    await _terminalize(wf_conn, wf_schema, children[1], outcome="cancelled")
    await sweep_join_rederive(module_pg_pool, wf_sql)
    flow_state = await node_state(wf_conn, wf_schema, flow_id)
    assert flow_state["status"] == "failed", "the workflow fails closed"

    # the cascade's block arm dead (``and false``), rendered through the real
    # engine's own finalize on a fresh shape — the shipped tx2 runs the mutant,
    # the join never resolves (the rejected strand, observed in the row), and
    # the flow fails with no blocked join (the cascade's flow arm is gated on
    # the block arm — the mutant's other escape).
    import taskq.workflows._sql_finalize as finalize_sql_module

    mutated_cascade = finalize_sql_module.FAIL_CLOSED_CASCADE_SQL.replace(
        'AND NOT j.metadata @> \'{{"blocking_reason": "failed_parent"}}\'::jsonb',
        "AND false",
    )
    assert mutated_cascade != finalize_sql_module.FAIL_CLOSED_CASCADE_SQL, (
        "the mutation test did not arm"
    )
    import taskq.workflows._sql as sql_module

    mutated_cascade = finalize_sql_module.FAIL_CLOSED_CASCADE_SQL.replace(
        'AND NOT j.metadata @> \'{{"blocking_reason": "failed_parent"}}\'::jsonb',
        "AND false",
    )
    assert mutated_cascade != finalize_sql_module.FAIL_CLOSED_CASCADE_SQL, (
        "the mutation test did not arm"
    )
    # The bundle's build reads the constant from _sql.py's namespace (the
    # bundle re-exports the statement constants) — the patch goes there,
    # then the bundle re-renders (the finalize pins' own pattern).
    monkeypatch.setattr(sql_module, "FAIL_CLOSED_CASCADE_SQL", mutated_cascade)
    mutated_sql = render_workflow_sql(wf_schema)
    flow2 = await seed_flow(wf_conn, wf_schema)
    join2, children2 = await _seed_map(wf_conn, wf_schema, flow2, n=2, policy="fail_closed")
    ledger_id2, claimed_at2 = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow2, job_id=children2[0], step_key="c0", attempt=1, epoch=0
    )
    await finalize_node(
        module_pg_pool,
        mutated_sql,
        flow_id=flow2,
        job_id=children2[0],
        step_key="c0",
        worker_id=(await claim_view(wf_conn, wf_schema, children2[0]))[0],
        attempt=1,
        claim_epoch=0,
        outcome="failed",
        error_class="ValueError",
        redact=None,
        ledger_id=ledger_id2,
        ledger_claimed_at=claimed_at2,
    )
    monkeypatch.undo()
    state2 = await node_state(wf_conn, wf_schema, join2)
    propagation_redlog.red(
        "t06-pin1-block-arm-dropped",
        "the cascade's block arm dead in the REAL engine's tx2 — the join "
        "never resolves (the gate-less shape: the record shows a "
        "hanging join) and the flow's flip never lands (the flow arm is "
        "gated on the block arm)",
        {
            "blocking_reason": state2["metadata"].get("blocking_reason"),
            "deps_pending": state2["deps_pending"],
            "flow_status": (await node_state(wf_conn, wf_schema, flow2))["status"],
        },
    )
    assert state2["metadata"].get("blocking_reason") == "join", (
        f"the scenario's contract is broken: the mutant's cascade left the "
        f"join {state2} — the block arm must be load-bearing"
    )
    flow2_state = await node_state(wf_conn, wf_schema, flow2)
    assert flow2_state["status"] == "running", (
        f"the mutant's flow flip landed without a blocked join: {flow2_state} "
        "(the flow arm's gate is part of the contract)"
    )


@pytest.mark.integration
async def test_pin2_peer_cancel_record(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """The fail-closed trip names every cancelled peer: the record
    ``by='peer_failure', cascade_from=<node>`` — the error_class origin
    marker (the `by` leg, the estate's cancel-origin doctrine) + the
    structured record in metadata.peer_cancel. The mutation scenario: the
    peers arm's record stamp dropped — the peer rows cancel ANONYMOUSLY
    (the rejected shape: a cancel nobody can explain)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id, children = await _seed_map(wf_conn, wf_schema, flow_id, n=3, policy="fail_closed")
    # child 1 is mid-run (a running peer) when child 0's ladder exhausts.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET locked_by_worker = $2, '
        "lock_expires_at = now() + interval '90 seconds' WHERE id = $1",
        children[1],
        new_uuid(),
    )
    ledger_id, claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow_id, job_id=children[0], step_key="c0", attempt=1, epoch=0
    )
    await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=children[0],
        step_key="c0",
        worker_id=(await claim_view(wf_conn, wf_schema, children[0]))[0],
        attempt=1,
        claim_epoch=0,
        outcome="failed",
        error_class="ValueError",
        redact=None,
        ledger_id=ledger_id,
        ledger_claimed_at=claimed_at,
    )

    peer = await wf_conn.fetchrow(
        f'SELECT status, error_class, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        children[1],
    )
    assert peer is not None
    propagation_redlog.red(
        "t06-pin2-peer-cancel-record",
        "the peers arm's record stamp dropped — the peer cancels anonymously",
        {
            "status": peer["status"],
            "error_class": peer["error_class"],
            "metadata": peer["metadata"],
        },
    )
    # The running peer takes the cooperative phase-1 mark: it keeps its row
    # and its claim (its body is still executing) and carries the same
    # `by` leg as every other peer-cancel representation.
    assert peer["status"] == "running", "the running peer is cooperatively marked"
    meta = (
        peer["metadata"]
        if isinstance(peer["metadata"], dict)
        else json.loads(peer["metadata"] or "{}")
    )
    record = meta.get("peer_cancel") or {}
    assert record.get("by") == "peer_failure", record
    assert record.get("cascade_from") == str(children[0]), (
        f"the record must name the failed node: {record}"
    )
    assert meta.get("cancel_phase") == "cooperative", meta

    # The third child is a running peer too (this map seeds every child as a
    # running claim), so it takes the same cooperative phase-1 mark: the
    # winner set is the join's other parents, and a running peer keeps its row
    # for its own terminal writer.
    peer2 = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        children[2],
    )
    assert peer2 is not None
    assert peer2["status"] == "running"
    assert peer2["error_class"] is None, dict(peer2)
    meta2 = (
        peer2["metadata"]
        if isinstance(peer2["metadata"], dict)
        else json.loads(peer2["metadata"] or "{}")
    )
    assert (meta2.get("peer_cancel") or {}).get("cascade_from") == str(children[0]), meta2

    # The join itself never fired.
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


# ── Pin 3: the collect fan-in (exhaustion → the typed partial) ──────────


@pytest.mark.integration
async def test_pin3_collect_exhaustion_fans_in_fires_partial(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """A collect join whose 3rd of 3 children exhausts must FIRE with the
    two Ok results + the Failed(FailureInfo) at exhaustion: the failure
    fans in as the TYPED item (the estate's ErrorInfo envelope embedded,
    the FULL attempt history carried), the workflow SUCCEEDS with the
    failure report. The mutation scenario: the fan-in's append dropped — the
    join fires but the failure item never lands (the rejected silent
    partial)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id, children = await _seed_map(wf_conn, wf_schema, flow_id, n=3, policy="collect")

    # Children 0 and 1 succeed (the finalize's own tx1 does the fenced
    # terminal write from the seeded running row).
    for i in (0, 1):
        child_ledger, child_claimed_at = await seed_ledger_claim(
            wf_conn,
            wf_schema,
            flow_id=flow_id,
            job_id=children[i],
            step_key=f"c{i}",
            attempt=1,
            epoch=0,
        )
        await finalize_node(
            module_pg_pool,
            wf_sql,
            flow_id=flow_id,
            job_id=children[i],
            step_key=f"c{i}",
            worker_id=(await claim_view(wf_conn, wf_schema, children[i]))[0],
            attempt=1,
            claim_epoch=0,
            outcome="succeeded",
            result={"ok": i},
            ledger_id=child_ledger,
            ledger_claimed_at=child_claimed_at,
        )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, status, error_class, error_message) "
        "VALUES ($1, $2, $3, 'c2', NULL, 1, 'failed', 'ValueError', 'boom-1')",
        new_uuid(),
        flow_id,
        children[2],
    )
    # The child's second claim is the running row (attempt 2 — the ladder
    # burned once already); its finalize's fence reads this attempt, and
    # the exhausted finalize's own terminal converts it (boom-2).
    await wf_conn.execute(f'UPDATE "{wf_schema}".jobs SET attempt = 2 WHERE id = $1', children[2])
    c2_ledger, c2_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow_id, job_id=children[2], step_key="c2", attempt=2, epoch=0
    )

    result = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=children[2],
        step_key="c2",
        worker_id=(await claim_view(wf_conn, wf_schema, children[2]))[0],
        attempt=2,
        claim_epoch=0,
        outcome="failed",
        error_class="ValueError",
        error_message="boom-2",
        redact=None,
        ledger_id=c2_ledger,
        ledger_claimed_at=c2_claimed_at,
    )
    assert result.applied

    # the JOIN fired (the collect's counter resolved at exhaustion).
    assert await fire_count(wf_conn, wf_schema, join_id) == 1

    # the FailureInfo item is on the JOIN row, the full attempt history
    # embedded, the estate's envelope shape.
    state = await node_state(wf_conn, wf_schema, join_id)
    failures: list[dict[str, Any]] = state["metadata"].get("failures") or []
    propagation_redlog.red(
        "t06-pin3-collect-exhaustion-fan-in",
        "the fan-in's append dropped — the join fires with the failure "
        "item missing (the rejected silent partial)",
        {"failures_on_row": failures},
    )
    assert len(failures) == 1, f"the failure must fan in: {state['metadata']}"
    item = failures[0]
    assert item["node_key"] == "c2"
    assert item["error"]["error_class"] == "ValueError", (
        "the item embeds the estate's ErrorInfo envelope, never re-spells it"
    )
    assert item["error"]["error_message"] == "boom-2"
    attempts = item["attempts"]
    assert [a["attempt"] for a in attempts] == [1, 2], f"the FULL attempt history: {attempts}"
    assert [a["error_message"] for a in attempts] == ["boom-1", "boom-2"]

    # the workflow succeeds with the failure report: the collect is not a
    # failure.
    flow_state = await node_state(wf_conn, wf_schema, flow_id)
    assert flow_state["status"] == "running", (
        "a collect join's child failure does NOT cascade to the flow"
    )

    # the fire is strictly after the last ladder attempt (the fan-in + fire
    # ride the terminalizing tx; the ledger's last attempt row precedes the
    # fire row).
    fire_row = await wf_conn.fetchrow(
        f'SELECT f.fired_at, (SELECT max(updated_at) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'c2') AS last_attempt "
        f'FROM "{wf_schema}".wf_join_fire f WHERE f.join_job_id = $2',
        flow_id,
        join_id,
    )
    assert fire_row is not None
    fire_ts, last_attempt_ts = fire_row["fired_at"], fire_row["last_attempt"]
    assert fire_ts >= last_attempt_ts, (
        "the fan-in fires strictly after the last ladder attempt (the verified ordering)"
    )


@pytest.mark.integration
async def test_pin4_skip_fans_in_zero_ledger_rows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """A skipped child fans in with ZERO ledger rows — a skip is not an
    attempt (the measured invariant): the item lands on the join
    row with an empty attempt history, no attempt/terminal row anywhere.
    The mutation scenario: the skip helper made to write a ledger row (the
    rejected variant — a skip recorded as an attempt)."""
    from taskq.workflows._types import _failure_info_from_json

    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id, children = await _seed_map(wf_conn, wf_schema, flow_id, n=1, policy="collect")

    async with module_pg_pool.acquire() as conn:
        fanned = await fan_in_skip(
            conn,
            wf_sql,
            flow_id=flow_id,
            parent_id=children[0],
            step_key="c0",
            map_index=None,
        )
    assert fanned == 1

    state = await node_state(wf_conn, wf_schema, join_id)
    failures: list[dict[str, Any]] = state["metadata"].get("failures") or []
    propagation_redlog.red(
        "t06-pin4-skip-zero-ledger-rows",
        "the skip helper wrote a ledger row — a skip recorded as an attempt (the rejected variant)",
        {"failures_on_row": failures},
    )
    assert len(failures) == 1
    item = _failure_info_from_json(failures[0])
    assert item.attempts == (), "a skip's fan-in carries NO attempt history"
    assert item.error.error_class == "Skipped"

    rows = await _ledger_rows(wf_conn, wf_schema, flow_id, "c0")
    assert rows == [], f"a skip is not an attempt — zero ledger rows, got {rows}"
    job_rows = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = 'c0' AND parent_id = $1",
        children[0],
    )
    assert job_rows == 0, "a skip writes no attempt/terminal job row"


# ── Pin 5: the composition (retries emit no terminal → no cascade) ──────


@pytest.mark.integration
async def test_pin5_mid_ladder_emits_no_cascade_and_no_decrement(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """The composition invariant (P3 decision 7): a child MID-LADDER (an
    attempt failed, retries remain — the vanilla mark_retry shape, no
    workflow finalize) triggers NOTHING: no cascade, no decrement, no
    fan-in, no fire. The peers keep running; the join keeps waiting. The
    ladder's no-terminal-at-retry rule is what makes the exhaustion-only
    fan-in possible."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id, children = await _seed_map(wf_conn, wf_schema, flow_id, n=2, policy="fail_closed")

    # Child 0 fails attempt 1 with retries remaining: the vanilla ladder
    # marks it scheduled (pending) — no workflow terminal, no finalize.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'scheduled', scheduled_at = now() "
        "+ interval '1 second' WHERE id = $1",
        children[0],
    )

    state = await node_state(wf_conn, wf_schema, join_id)
    propagation_redlog.red(
        "t06-pin5-mid-ladder-no-cascade",
        "a mid-ladder attempt failure treated as a terminal (the "
        "over-eager parent-fail — the rejected variant)",
        {
            "deps_pending": state["deps_pending"],
            "blocking_reason": state["metadata"].get("blocking_reason"),
            "flow_status": (await node_state(wf_conn, wf_schema, flow_id))["status"],
        },
    )
    assert state["metadata"].get("blocking_reason") == "join", (
        "a mid-ladder child must not trip the fail-closed cascade"
    )
    assert state["deps_pending"] == 2, "no decrement mid-ladder"
    flow_state = await node_state(wf_conn, wf_schema, flow_id)
    assert flow_state["status"] == "running", "the flow does not fail mid-ladder"
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # The peer is untouched (the D6 sentence: a child mid-ladder does not
    # trigger the peer-cascade — a fail-closed map with a long-ladder
    # child keeps peers running until exhaustion, by design).
    peer_state = await node_state(wf_conn, wf_schema, children[1])
    assert peer_state["status"] == "running", "the peer keeps running"


# ── Pin 6: the sweep composes (the crash window with failures) ──────────


@pytest.mark.integration
async def test_pin6_sweep_heals_fail_closed_join_after_crash(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """The sweep composes with failures: the child's tx1 committed its
    TERMINAL FAILURE, tx2 never ran (the crash window) — the sweep's
    re-derive must resolve the fail_closed join the way the direct
    path's cascade would (blocked-with-reason, never a fire over the
    failed parent), and the collect join still fires (its counter
    resolved; the ledger carries the failed child's full history — the
    collector's truth)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    fc_join, fc_children = await _seed_map(
        wf_conn, wf_schema, flow_id, n=1, policy="fail_closed", join_step="fc_join"
    )
    col_join, col_children = await _seed_map(
        wf_conn, wf_schema, flow_id, n=1, policy="collect", join_step="col_join"
    )

    # both children terminalize tx1-only (the crash window: no tx2).
    await _terminalize(wf_conn, wf_schema, fc_children[0], outcome="failed")
    await _terminalize(wf_conn, wf_schema, col_children[0], outcome="succeeded")

    summary = await sweep_join_rederive(module_pg_pool, wf_sql)
    propagation_redlog.red(
        "t06-pin6-sweep-compose",
        "the sweep's failed_required arm dropped — the fail_closed join "
        "fires over the failed parent after the heal",
        {
            "blocked_required": summary.blocked_required,
            "fired": len(summary.fired),
        },
    )
    assert summary.blocked_required == 1, summary

    # blocked-with-reason, never fired.
    fc_state = await node_state(wf_conn, wf_schema, fc_join)
    assert fc_state["metadata"].get("blocking_reason") == "failed_parent", (
        f"the sweep must resolve the fail_closed join: {fc_state}"
    )
    assert await fire_count(wf_conn, wf_schema, fc_join) == 0

    # fired (the failed child's side resolved; the ledger carries its history
    # for the collector).
    assert await fire_count(wf_conn, wf_schema, col_join) == 1


# ── Pin 7: the validator refuses an unknown policy (build-time door) ────


def test_pin7_unknown_failure_policy_refused_at_build() -> None:
    """A fork declaring an unknown failure_policy is refused at build time
    (the runtime's split would silently take the default — the
    over-permission the asymmetry doctrine forbids). The mutation scenario:
    the check dropped → the call returns instead of raising."""
    from taskq.workflows._types import ChildSpec, ForkSpec, JoinSpec
    from taskq.workflows.definitions import validate_fork

    fork = ForkSpec(
        children=(ChildSpec(step_key="c", actor="a", queue="q"),),
        join=JoinSpec(step_key="j", actor="a", queue="q", failure_policy="yolo"),
    )
    with pytest.raises(ValueError, match="failure_policy"):
        validate_fork(fork)


# ── Pin 8: the mixed-policy node (the fence is not absorption) ──────────


@pytest.mark.integration
async def test_pin8_mixed_policy_node_the_fence_is_not_absorption(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """Node X feeds joinA (fail_closed) and joinB (collect); X
    terminal-fails. The cascade blocks A and fails the flow IN the same
    TX — the collect leg's decrement then reads the flow-alive guard and
    is REFUSED. A FENCED DECREMENT IS not ABSORPTION: the edge declared
    the collect POLICY, but the flow's death fenced the resolution — the
    fan-in never delivered. the TWO LIES THIS PIN FORBIDS (the phase-2
    attack's H2):
    * the hanging join: joinB must rest blocked-with-reason after one
      sweep pass — never a reconciled-to-0, never-fired, claimable join
      row on a failed flow;
    * the lying envelope: the derivation must say 'failed' for this
      failed-closed run — X's failure is not absorbed (the edge's POLICY
      declaration alone absorbs nothing; the record must show the
      absorption RAN). the fan-in bound's rule: the envelope must not lie about which
      policy ran.
    The absorbed predicate without the
    fence clause (EXISTS any absorbing edge) — the derivation flips to
    'blocked' and the envelope lie reproduces."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_a = await seed_join(wf_conn, wf_schema, flow_id, step_key="ja", deps=1)
    join_b = await seed_join(wf_conn, wf_schema, flow_id, step_key="jb", deps=1)
    x = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="x")
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'fail_closed')",
        join_a,
        x,
        flow_id,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'collect')",
        join_b,
        x,
        flow_id,
    )

    x_ledger, x_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow_id, job_id=x, step_key="x", attempt=1, epoch=0
    )
    await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=x,
        step_key="x",
        worker_id=(await claim_view(wf_conn, wf_schema, x))[0],
        attempt=1,
        claim_epoch=0,
        outcome="failed",
        error_class="ValueError",
        error_message="the mixed node",
        redact=None,
        ledger_id=x_ledger,
        ledger_claimed_at=x_claimed_at,
    )

    # the flow failed, joinA blocked-with-reason.
    root = await node_state(wf_conn, wf_schema, flow_id)
    assert root["status"] == "failed", "the fail_closed leg must fail the flow"
    a_state = await node_state(wf_conn, wf_schema, join_a)
    assert a_state["metadata"].get("blocking_reason") == "failed_parent"

    # one sweep pass: the flow-fenced join arm owns joinB's resolution.
    summary = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert summary.flow_fenced >= 1, f"the flow-fenced join must be stamped: {summary}"

    b_state = await node_state(wf_conn, wf_schema, join_b)
    fires_b = await fire_count(wf_conn, wf_schema, join_b)
    propagation_redlog.red(
        "t06-pin8-mixed-policy-fence",
        "the flow-fenced join arm dropped (or the absorbed predicate read "
        "the edge's POLICY declaration as a ran absorption) — the collect "
        "join hangs claimable-never-fired on a failed flow, and the "
        "derivation can never say 'failed' for the failed-closed run",
        {
            "join_b_blocking_reason": b_state["metadata"].get("blocking_reason"),
            "join_b_deps_pending": b_state["deps_pending"],
            "fires": fires_b,
        },
    )
    # no hanging claimable JOIN: joinB rests blocked-with-reason naming
    # the failed parent (the direct path's cascade stamp — the fence
    # resolves the way the cascade would have), never fired.
    assert b_state["metadata"].get("blocking_reason") == "failed_parent", (
        f"THE HANGING COLLECT JOIN: joinB rests {b_state} — the flow's own "
        "death fenced the collect leg's decrement, and nothing resolved "
        "the join: a claimable never-fired row on a failed flow"
    )
    assert b_state["metadata"].get("failed_parent") == str(x), "the stamp names the failed parent"
    assert fires_b == 0, "the join never fires over the fenced flow"

    # the derivation says 'failed' — X's failure is not absorbed (the fence
    # refused the resolution), never 'blocked'.
    reconstructed = await reconstruct_workflow_status(wf_conn, wf_sql, flow_id)
    assert reconstructed == "failed", (
        f"THE ENVELOPE LIES: the rows reconstruct {reconstructed!r} for a "
        "failed-closed run — the absorbed predicate read the edge's POLICY "
        "declaration as a ran absorption (the flow-fenced fan-in never "
        "delivered), so the derivation can never say 'failed' here"
    )

    # live. the absorbed predicate without the fence clause — the
    # EXISTS-any-absorbing-edge lie — derives 'blocked': the rejected envelope
    # lie reproduces against this very state.
    import dataclasses

    mutated_nodes = wf_sql.workflow_nodes.replace(
        "AND NOT (j2.status = 'pending' AND j2.metadata->>'blocking_reason' IN ('failed_parent', 'orphan_parent', 'flow_dead'))",
        "",
    )
    assert mutated_nodes != wf_sql.workflow_nodes, "the mutation test did not arm"
    mutated_sql = dataclasses.replace(wf_sql, workflow_nodes=mutated_nodes)
    lied = await reconstruct_workflow_status(wf_conn, mutated_sql, flow_id)
    assert lied == "blocked", (
        f"the scenario's contract is broken: the mutant derived {lied!r} — "
        "the fence clause must be load-bearing in the absorbed predicate"
    )
