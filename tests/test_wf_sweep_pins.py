"""The sweep-arm-family pins: pins 2+5 (the flow-status leg inside the fire statement — a post-cancel re-derive refuses), pin 8 (MISNAMED-CHILD — blocked-with-reason, never a silent fire), pin 4 (HELD-ROW EXCLUSIVITY), pin 15 (PHANTOM-RUNNING reaped), pin 17 (EMPTY-JOIN — the edge-ledger formula is load-bearing).

Driven against a live Postgres through the REAL engine; the shared seed
helpers + fixtures live in ``tests/_wf_fixtures.py`` (the composed-fixture
home), the red-output sink flushes to ``.measurements/pin-reds.json`` (a
file that gets READ — BUILD-PROTOCOL §2), the shipped invariants green,
the unfenced variants kept in this file forever as the rejected shapes.
"""

# Why: every f-string SQL below interpolates only the module fixture's own throwaway schema identifier (validated against _IDENT_RE) or renders the engine's own named constants with a named mutation; all values are $n-bound.
# Why: random module used for timing jitter in race tests, not crypto.

from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows._sql import TERMINAL_SQL_SET, WorkflowSql
from taskq.workflows._sweep import reap_phantom_ledger, sweep_join_rederive
from taskq.workflows.engine import finalize_node
from tests._wf_fixtures import (
    RedLog,
    claim_view,
    fire_count,
    node_state,
    outbox_count,
    seed_edge,
    seed_flow,
    seed_join,
    seed_ledger_claim,
    seed_running_node,
)

# ── Pins 2 + 5: unfenced cancel / sweep-fire-post-cancel ────────────────


def _drop_flow_leg_sql(wf_sql: WorkflowSql, statement: str) -> str:
    """The rejected shape: the fire without the flow-status EXISTS leg —
    the any-two-are-insufficient proof's missing leg. The mutation drops
    every ``and EXISTS (…)`` / ``where EXISTS (…)`` clause (balanced
    parens — the leg's body nests a subquery's own)."""
    mutated = statement
    legs_dropped = 0
    while True:
        for keyword in ("WHERE EXISTS", "AND EXISTS"):
            head = mutated.find(keyword)
            if head != -1:
                break
        else:
            break
        open_paren = mutated.index("(", head)
        depth = 0
        close = open_paren
        for i in range(open_paren, len(mutated)):
            if mutated[i] == "(":
                depth += 1
            elif mutated[i] == ")":
                depth -= 1
                if depth == 0:
                    close = i
                    break
        mutated = mutated[:head] + mutated[close + 1 :]
        legs_dropped += 1
    assert legs_dropped >= 1, "the flow-leg mutation scenario did not arm"
    return mutated


@pytest.mark.integration
async def test_pin_5_sweep_fire_refuses_post_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    engine_redlog: RedLog,
) -> None:
    """The tx1→tx2 crash window x cancel x sweep: the child's tx1 commits,
    the worker dies before tx2, the CANCEL lands (the flow flip — the
    join-wait row's own kill has not reached it), the sweep's re-derive
    finds count=0 and attempts the guarded fire — the fire must REFUSE via
    the flow-status leg inside the sweep's own fire statement."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=1)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)

    # tx1 commits (the parent terminalizes); tx2 never runs (the crash
    # window) — the decrement is still pending.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent,
    )
    # the cancel lands — the flow flip only (the join-wait row's own kill
    # has not landed; that race is exactly what the leg exists for).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled' WHERE id = $1", flow_id
    )

    # the flow-fenced join arm (the fix) resolves the join before the fire arm
    # even attempts it — a never-fired join row on a terminal flow is stamped
    # 'flow_dead' (never retried forever); the fire's own flow-status leg
    # remains the second fence (a fire racing the stamp still refuses). The
    # scenario's victim must be pristine (the stamp replaces the join marker,
    # correctly dropping the row out of every later sweep — the twin is the
    # unfenced fire's victim, the same pattern pin 8's comparator uses).
    rederive = wf_sql.rederive_sweep
    await wf_conn.fetch(rederive, 50, "orphan_parent", "failed_parent", "flow_dead")
    stamped = await node_state(wf_conn, wf_schema, join_id)
    stamped_meta = (
        stamped["metadata"]
        if isinstance(stamped["metadata"], dict)
        else json.loads(stamped["metadata"] or "{}")
    )
    assert stamped_meta["blocking_reason"] == "flow_dead", stamped
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    twin = await seed_join(wf_conn, wf_schema, flow_id, step_key="twin", deps=1)
    await seed_edge(wf_conn, wf_schema, twin, parent, flow_id)
    unfenced = _drop_flow_leg_sql(wf_sql, wf_sql.sweep_fire)
    winners = await wf_conn.fetch(unfenced, 50)
    engine_redlog.red(
        "pin2-pin5-unfenced-sweep-fire",
        "sweep fire without the flow-status EXISTS leg",
        {"fired_post_cancel": len(winners)},
    )
    assert len(winners) == 1, (
        "the unfenced variant did not fire post-cancel — the red comparator "
        "is broken (the leg must be load-bearing)"
    )

    # the shipped arms on an identical state: the flow-fenced arm (the fix)
    # resolves the join — a never-fired join row on a terminal flow can never
    # fire, so the sweep stamps it 'flow_dead' instead of reconciling it to a
    # claimable never-fired row and re-firing-refusing it every pass; the
    # fire's flow-status leg remains the second fence.
    join2 = await seed_join(wf_conn, wf_schema, flow_id, step_key="join2", deps=1)
    parent2 = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="b")
    await seed_edge(wf_conn, wf_schema, join2, parent2, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent2,
    )
    summary = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert summary.flow_fenced >= 1, summary  # the dead flow's join resolved...
    assert await fire_count(wf_conn, wf_schema, join2) == 0, "...and it never fires"
    join2_state = await node_state(wf_conn, wf_schema, join2)
    join2_meta = (
        join2_state["metadata"]
        if isinstance(join2_state["metadata"], dict)
        else json.loads(join2_state["metadata"] or "{}")
    )
    assert join2_meta["blocking_reason"] == "flow_dead", join2_state


# ── Pin 2: the dispatch fence (P3 rule 4's second leg, in the claim) ────


@pytest.mark.integration
async def test_pin_2_dispatch_fence_refuses_post_cancel_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    engine_redlog: RedLog,
) -> None:
    """Pin 2's green, the ticket's shape: a pending workflow child of a
    CANCELLED flow is not claimable — the claim's candidate WHERE carries
    the flow-status EXISTS (the fence's second leg; the fire guard's leg
    and the finalize fence are the other two). The leg refuses cleanly and
    the sweep re-derives (the asymmetry doctrine: a refused claim is
    re-derivable, a claimed one is not un-runnable). The RED scenario is the
    fence dropped (the shipped claim re-claims the dead flow's child).

    The plan stays serviceable: the fence short-circuits on the step_key
    probe (vanilla rows evaluate no subplan) — this pin records the
    claimed statement's EXPLAIN alongside the hot-statement corpus."""
    from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch

    # The cancelled flow + one of its pending children (a fork-child shape:
    # deps_pending 0 — claimable by the counter's verdict alone).
    flow_id = await seed_flow(wf_conn, wf_schema, status="cancelled")
    child = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, scheduled_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', 'c', "
        "$2::jsonb, $3, now() - interval '1 hour')",
        child,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".actor_config (actor, queue) '
        "VALUES ('wf', 'default') ON CONFLICT (actor) DO NOTHING"
    )

    worker_id = new_uuid()
    # the claim's execution leg reads the workers row's ``workflow_execution``
    # metadata — a flow row is claimable only by a worker whose boot ran the F3
    # projection (the definitions imported, the cohorts synced). The pin's
    # claiming worker is a registered, capable worker, the deployment shape the
    # projection's boot stamps.
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".workers (id, hostname, pid, queues, metadata) '
        "VALUES ($1, 'wf-pin', 1, '{default}', $2::jsonb)",
        worker_id,
        json.dumps({"workflow_execution": True}),
    )
    dispatched = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        limit_n=5,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=30),
    )
    claimed = {str(r["id"]) for r in dispatched}
    assert str(child) not in claimed, (
        f"the dispatch fence's flow-status leg is absent: the cancelled "
        f"flow's pending child {child} was claimed (claimed={sorted(claimed)})"
    )
    status = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', child)
    assert status == "pending", "the refusal leaves the row untouched (the sweep re-derives)"

    # A live flow's child still claims for the capable worker (the fence
    # must not over-reject).
    live_flow = await seed_flow(wf_conn, wf_schema, status="running")
    live_child = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, scheduled_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', 'live', "
        "$2::jsonb, $3, now() - interval '1 hour')",
        live_child,
        json.dumps({"flow_id": str(live_flow)}),
        str(live_flow),
    )
    dispatched = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        limit_n=5,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=30),
    )
    claimed = {str(r["id"]) for r in dispatched}
    assert str(live_child) in claimed, (
        f"the fence over-rejected: a LIVE flow's pending child {live_child} "
        f"was not claimed (claimed={sorted(claimed)})"
    )

    # the same live child is unclaimable by a worker that cannot execute it —
    # an unregistered worker id (the COALESCE-safe default) and a registered
    # non-capable worker both refuse. the vacuity law (the fresh reviewer's
    # mutation scenario): each leg asserts on a pending flow row inserted
    # within the leg — the row the dead fence leaks must be the row the pin
    # observes. The unregistered leg's row (``live2``) was once passed to the
    # INSERT inline and never re-observed: the earlier legs had already made
    # every asserted row unclaimable (running / flow-fenced), so flipping the
    # capability CTE's safe default to ``true`` let an unregistered worker
    # claim ``live2`` with the pin green — the data leg unpinned. The row's id
    # is now held and the refusal asserted on it.
    other_id = new_uuid()
    live2_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, scheduled_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', 'live2', "
        "$2::jsonb, $3, now() - interval '1 hour')",
        live2_id,
        json.dumps({"flow_id": str(live_flow)}),
        str(live_flow),
    )
    unregistered_worker = new_uuid()
    dispatched = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        limit_n=5,
        worker_id=unregistered_worker,
        lock_lease=timedelta(seconds=30),
    )
    claimed = {str(r["id"]) for r in dispatched}
    assert str(live2_id) not in claimed, (
        f"the execution fence's capability leg is absent: an UNREGISTERED "
        f"worker claimed the leg's own pending flow row {live2_id} "
        f"(claimed={sorted(claimed)})"
    )
    live2_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', live2_id
    )
    assert live2_status == "pending", "the refusal leaves the row untouched (the sweep re-derives)"
    plain = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, scheduled_at) VALUES ($1, 'plain', 'default', '{}', 3, "
        "'transient', 'pending', now() - interval '1 hour')",
        plain,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".actor_config (actor, queue) '
        "VALUES ('plain', 'default') ON CONFLICT (actor) DO NOTHING"
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".workers (id, hostname, pid, queues, metadata) '
        "VALUES ($1, 'wf-pin-plain', 2, '{default}', '{}')",
        other_id,
    )
    dispatched = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        limit_n=5,
        worker_id=other_id,
        lock_lease=timedelta(seconds=30),
    )
    claimed = {str(r["id"]) for r in dispatched}
    assert str(plain) in claimed, (
        f"the execution leg taxes the vanilla path: a NON-capable worker's "
        f"plain row {plain} was not claimed (claimed={sorted(claimed)})"
    )
    # The non-capable leg's own row (the vacuity law again): a pending
    # flow child inserted within this leg — the registered worker's
    # missing ``workflow_execution`` stamp must refuse it, not merely
    # fail to re-claim the earlier legs' rows (a row an earlier leg's
    # dispatch already consumed proves nothing about this leg).
    live3_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, scheduled_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', 'live3', "
        "$2::jsonb, $3, now() - interval '1 hour')",
        live3_id,
        json.dumps({"flow_id": str(live_flow)}),
        str(live_flow),
    )
    dispatched = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        limit_n=5,
        worker_id=other_id,
        lock_lease=timedelta(seconds=30),
    )
    claimed = {str(r["id"]) for r in dispatched}
    assert str(live3_id) not in claimed, (
        f"the execution fence's capability leg is absent: a registered "
        f"NON-capable worker claimed the leg's own pending flow row "
        f"{live3_id} (claimed={sorted(claimed)})"
    )
    flow_rows = {str(r["id"]) for r in dispatched if r["step_key"] is not None}
    assert not flow_rows, (
        f"the execution fence's capability leg is absent: a NON-capable "
        f"worker claimed flow rows (claimed flow rows={sorted(flow_rows)})"
    )

    # the capability CTE's SAFE DEFAULT flipped — ``COALESCE(…, false)`` →
    # ``true`` — the mutation, composed on the rendered statement (the same
    # shape the production dispatch runs). The unregistered worker then claims
    # the still-pending ``live2`` row: the leg is load-bearing, the damage
    # observed and recorded to the red sink. (The external source-level
    # scenario — the mutation in ``_WF_EXEC_CAPABLE_CTE`` itself, this pin red
    # at the refusal above — is captured in
    # ``.measurements/attack/R2-red-exec-capable-leg.txt``.)
    mutated_sql = DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema).replace(
        "           false\n         ) AS capable",
        "           true\n         ) AS capable",
    )
    assert mutated_sql != DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema), (
        "the capability-default mutation scenario did not arm"
    )
    dispatched = await dispatch_batch(
        wf_conn,
        sql=mutated_sql,
        queues=["default"],
        limit_n=5,
        worker_id=new_uuid(),  # unregistered again — the COALESCE edge
        lock_lease=timedelta(seconds=30),
    )
    claimed = {str(r["id"]) for r in dispatched}
    assert str(live2_id) in claimed, (
        f"the capability-default comparator did not red: the mutated claim "
        f"still refused the unregistered worker (claimed={sorted(claimed)})"
    )
    engine_redlog.red(
        "pin2-exec-capable-leg-dropped",
        "the capability CTE's safe default COALESCE(false)→true — an "
        "UNREGISTERED worker claims the pending flow row (the damage)",
        {"claimed": sorted(claimed), "leaked_flow_row": str(live2_id)},
    )

    # the fenced claim's shape (the fence's EXISTS rides as a per-row subplan
    # that vanilla rows never evaluate) — the full plan, every row of it,
    # recorded to the red sink (a file that gets read; the async-safe path — no
    # blocking file IO in the event loop). ``fetchval`` returns only the first
    # plan line — the bare top-level ``Update`` summary proves nothing about
    # plan shape; the subplan's shape lives in the deeper rows.
    plan_rows = await wf_conn.fetch(
        "EXPLAIN (BUFFERS) " + DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        ["default"],
        5,
        worker_id,
        timedelta(seconds=30),
        2,
    )
    assert plan_rows, "the EXPLAIN returned no plan rows"
    engine_redlog.red(
        "pin2-dispatch-fence-plan",
        "EXPLAIN (BUFFERS) of the fenced strict-FIFO claim (the plan-shape record)",
        {"plan": [r["QUERY PLAN"] for r in plan_rows]},
    )


# ── Pin 21: the sweep arms are wired (the registration is the fix) ──────


async def test_pin_21_sweep_arms_wired_into_the_maintenance_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The three healing arms (the lock-first re-derive + fire, the outbox
    drain, the phantom reaper) are REGISTERED in the leader's maintenance
    sweep loop — the registration was the gap: the arms existed in
    ``taskq.workflows._sweep`` and nothing outside the package called
    them, so the healing was unreachable in production.

    Registration is observed where the loop builds its table: the row type
    is replaced by a recorder that returns the real row with its capability
    gate closed, so the table is constructed and the loop runs no sweep. The
    ordering and per-row discipline assertions live in
    ``tests/test_leader_sweep_tick_table.py``.

    The second leg is the §16.1 import law: a fresh interpreter importing
    the worker module must leave ``taskq.workflows`` unimported (the arms
    ride per-call imports; a module-scope import of the package in the
    sweep loop is the rejected shape)."""
    import subprocess  # Why: fresh-interpreter check, fixed argv, the repo's own package.
    import sys

    from tests._leader_sweep_fixtures import _capture_sweep_specs, _make_deps

    registered = await _capture_sweep_specs(
        monkeypatch, _make_deps(is_leader=True, sweep_interval=60.0)
    )
    for arm in ("wf_join_rederive", "wf_outbox_drain", "wf_phantom_reap"):
        assert arm in registered, (
            f"the {arm} sweep arm is not registered in the leader's "
            "maintenance sweep loop — the healing is unreachable in production"
        )

    lazy_import = await asyncio.to_thread(
        subprocess.run,  # Why: fresh-interpreter check, fixed argv, the repo's own package.
        [
            sys.executable,
            "-c",
            "import taskq.worker._leader_sweeps, sys; print('taskq.workflows' in sys.modules)",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    assert lazy_import.stdout.strip() == "False", lazy_import.stdout


# ── Pin 8: misnamed-child (blocked-with-reason, never a silent fire) ────


def _drop_missing_parent_arm_sql(wf_sql: WorkflowSql) -> str:
    """The rejected shape (the spike's): the rederive has no missing-parent
    arm — the count of un-terminal parents reads a MISSING parent as
    counted-and-terminal, and the join whose parent is GONE fires silently
    (the 'record healthy, work wrong' class)."""
    mutated = wf_sql.rederive_sweep.replace(
        "count(*) FILTER (WHERE e.child_id IS NOT NULL AND p.id IS NULL) AS missing_parents,",
        "0::bigint AS missing_parents,",
    )
    assert mutated != wf_sql.rederive_sweep, "the mutation test did not arm"
    return mutated


def _drop_missing_parent_arm_fire_sql(wf_sql: WorkflowSql) -> str:
    """The FIRE arm's twin of the same contract: no missing-parent arm in
    its counts either."""
    mutated = wf_sql.sweep_fire.replace(
        "count(*) FILTER (WHERE e.child_id IS NOT NULL AND p.id IS NULL) AS missing_parents,",
        "0::bigint AS missing_parents,",
    )
    assert mutated != wf_sql.sweep_fire, "the fire's mutation scenario did not arm"
    return mutated


@pytest.mark.integration
async def test_pin_8_misnamed_child_blocked_with_reason(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    engine_redlog: RedLog,
) -> None:
    """A child edge pointing at a MISSING parent: the shipped arm stamps
    the blocked-with-reason state (metadata.blocking_reason='orphan_parent')
    and never fires; the rejected variant (a JOIN that drops the missing
    parent) fires the orphan silently."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=1)
    missing_parent = new_uuid()  # never inserted: the misnamed-child edge
    await seed_edge(wf_conn, wf_schema, join_id, missing_parent, flow_id)

    # blocked-with-reason, no fire.
    shipped = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert shipped.blocked == 1, shipped  # the missing-parent join stamped
    state = await node_state(wf_conn, wf_schema, join_id)
    state_meta = (
        state["metadata"] if isinstance(state["metadata"], dict) else json.loads(state["metadata"])
    )
    assert state_meta["blocking_reason"] == "orphan_parent", state
    assert await fire_count(wf_conn, wf_schema, join_id) == 0, "the orphan never fires"

    # on a throwaway twin join -- the shipped arm's stamp replaces the join
    # marker, which correctly drops the blocked row out of every later sweep;
    # the twin is the pristine victim. both statements lose the missing-parent
    # arm, the count reads a missing parent as counted-and-terminal, and the
    # sweep fires the orphan (the spike's silent-fire shape).
    twin = await seed_join(wf_conn, wf_schema, flow_id, step_key="twin", deps=1)
    await seed_edge(wf_conn, wf_schema, twin, missing_parent, flow_id)
    mutated_summary = await wf_conn.fetchrow(
        _drop_missing_parent_arm_sql(wf_sql), 50, "orphan_parent", "failed_parent", "flow_dead"
    )
    assert mutated_summary is not None and mutated_summary["firable"] >= 1, mutated_summary
    winners = await wf_conn.fetch(
        _drop_missing_parent_arm_fire_sql(wf_sql),
        50,
    )
    engine_redlog.red(
        "pin8-misnamed-child",
        "the rederive + fire without the missing-parent arm (a missing parent counts as counted-and-terminal)",
        {"orphan_fired": len(winners)},
    )
    assert len(winners) == 1, (
        "the rejected variant did not fire the orphan — the red comparator "
        "is broken (the missing-parent twin fires silently)"
    )


# ── Pin 4: held-row exclusivity (every sweep arm obeys) ─────────────────


@pytest.mark.integration
async def test_pin_4_held_row_invisible_to_the_rederive(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A HELD row (pending + scheduled_at in the future -- the signal
    deadline, the only live timer on it) is INVISIBLE to the re-derive
    arm: not locked, not reconciled, not fired -- even when the LEDGER
    already says every parent is terminal (the crash-window composition).
    On wake the arm reconciles + fires exactly once. The budget arm
    carries the same invariant as ``and not budget_paused``."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    held = await seed_join(wf_conn, wf_schema, flow_id, deps=2, scheduled_in=3600)
    parent1 = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="p1")
    parent2 = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="p2")
    await seed_edge(wf_conn, wf_schema, held, parent1, flow_id)
    await seed_edge(wf_conn, wf_schema, held, parent2, flow_id)

    # parent1 finalizes legitimately (tx2 decrements: 2 -> 1).
    p1_ledger, p1_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow_id, job_id=parent1, step_key="p1", attempt=1, epoch=0
    )
    result = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=parent1,
        step_key="p1",
        worker_id=(await claim_view(wf_conn, wf_schema, parent1))[0],
        attempt=1,
        claim_epoch=0,
        outcome="succeeded",
        ledger_id=p1_ledger,
        ledger_claimed_at=p1_claimed_at,
    )
    assert result.applied
    assert (await node_state(wf_conn, wf_schema, held))["deps_pending"] == 1

    # parent2's tx1 commits; tx2 never runs (the crash window) -- the
    # ledger says terminal, the cache says 1. The row is then held (the
    # operator's signal deadline lands in the future).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent2,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() + interval '3600 seconds' "
        "WHERE id = $1",
        held,
    )

    # while held: the arm skips the row entirely -- the stale cache is
    # untouched, nothing fires, whatever the ledger says.
    summary = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert summary.firable == 0, summary
    assert await fire_count(wf_conn, wf_schema, held) == 0, "a held row never fires"
    assert (await node_state(wf_conn, wf_schema, held))["deps_pending"] == 1, (
        "the held row is not even reconciled -- the signal deadline is the only live timer on it"
    )

    # on wake (the deadline arrives): the arm reconciles the cache from
    # the ledger (0 un-terminal) and fires exactly once.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() - interval '1 second' WHERE id = $1",
        held,
    )
    summary = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert summary.firable == 1, summary
    assert await fire_count(wf_conn, wf_schema, held) == 1
    assert (await node_state(wf_conn, wf_schema, held))["deps_pending"] == 0


@pytest.mark.integration
async def test_terminal_fence_recovery_does_not_strand_the_next_firable_join(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The maintenance statement's terminal-waiter fence is its own half of
    the flow-fenced fix, not a second general rederive batch. With a bounded
    batch, a second general rederive can reconcile the NEXT ready join to
    zero and discard its firable result; every later locked scan then
    excludes it and the join never fires."""
    dead_flow = await seed_flow(wf_conn, wf_schema)
    orphan = await seed_join(wf_conn, wf_schema, dead_flow, step_key="orphan", deps=1)
    failed = await seed_running_node(wf_conn, wf_schema, dead_flow, step_key="failed")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'failed', finished_at = now() WHERE id = $1",
        failed,
    )

    live_flow = await seed_flow(wf_conn, wf_schema)
    ready = await seed_join(wf_conn, wf_schema, live_flow, step_key="ready", deps=1)
    parent = await seed_running_node(wf_conn, wf_schema, live_flow, step_key="parent")
    await seed_edge(wf_conn, wf_schema, ready, parent, live_flow)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() WHERE id = $1",
        parent,
    )

    # Batch one stamps the dead flow's edge-less consumer and terminalizes its
    # root; the maintenance statement's `fenced_waiters` fences the stamped row
    # in the same pass. The ready join is outside that batch and must remain
    # available to the following general pass.
    first = await sweep_join_rederive(module_pg_pool, wf_sql, batch_size=1)
    assert first.blocked == 1, first
    # The reported fence count is the maintenance statement's
    # ``fenced_waiters`` half — statement 1's own ``flow_fenced`` arm is
    # zero here (the row it would fence is the one its ``blocked`` arm just
    # stamped, and that arm's exclusion holds it). Deleting or mis-coercing
    # the accumulation would silently under-report the fleet's heal count.
    assert first.flow_fenced == 1, first
    orphan_state = await node_state(wf_conn, wf_schema, orphan)
    orphan_meta = orphan_state["metadata"]
    if isinstance(orphan_meta, str):
        orphan_meta = json.loads(orphan_meta)
    assert orphan_meta["blocking_reason"] == "flow_dead", orphan_state
    assert await fire_count(wf_conn, wf_schema, ready) == 0

    second = await sweep_join_rederive(module_pg_pool, wf_sql, batch_size=1)
    assert second.firable == 1, second
    assert await fire_count(wf_conn, wf_schema, ready) == 1, (
        "the terminal-waiter fence consumed the ready join's counter without firing it"
    )


# ── The cross-pass terminal fence (the deferred-root heal) ─────────────


def _blocking_reason(state: dict[str, object]) -> str | None:
    meta = state.get("metadata")
    if isinstance(meta, str):
        meta = json.loads(meta)
    if not isinstance(meta, dict):
        return None
    reason = meta.get("blocking_reason")
    return reason if isinstance(reason, str) else None


async def _seed_deferred_root_pass(conn: asyncpg.Connection, schema: str) -> tuple[JobId, JobId]:
    """A refused-fan-out-source record whose stamp pass DEFERS its root.

    The consumer is stamped ``orphan_parent`` while the root stays
    ``running`` because the bounded root-maintenance batch served an older
    terminalizable root instead — the production shape (the leader passes
    ``event_writer_batch_size``, and a contended/over-batch root defers).
    Returns ``(flow_id, consumer_id)``.
    """
    # The older root that consumes the bounded maintenance batch's slot.
    decoy = await seed_flow(conn, schema)
    decoy_node = await seed_running_node(conn, schema, decoy, step_key="done")
    await conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'succeeded', finished_at = now() WHERE id = $1",
        decoy_node,
    )

    # The refused fan-out source's flow: the source terminal-FAILED with the
    # refusal class (what the runner's guard records), the reserved consumer
    # born pending on the join the fork never wrote.
    flow_id = await seed_flow(conn, schema)
    source = await seed_running_node(conn, schema, flow_id, step_key="items")
    await conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'failed', finished_at = now(), "
        "error_class = 'SkippedFanOutSourceError' WHERE id = $1",
        source,
    )
    consumer = await seed_join(conn, schema, flow_id, step_key="consume", deps=1)
    return flow_id, consumer


@pytest.mark.integration
async def test_a_dead_flow_never_leaves_its_consumer_with_the_wiring_fault_stamp(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A terminal-FAILED flow's reserved consumer must carry the fence's dead
    record, never ``orphan_parent`` — the misnamed-child diagnosis whose
    remedy ("fix the definition and re-run") sends the operator after a
    wiring bug that does not exist.

    The state is CROSS-PASS by construction: root maintenance is a bounded
    ``FOR UPDATE SKIP LOCKED`` batch, so the pass that stamps the orphan
    need not be the pass that terminalizes its root. The maintenance
    statement's ``fenced_waiters`` CTE heals the row in the terminalizing
    pass, before any driver observes the dead root.
    """
    flow_id, consumer = await _seed_deferred_root_pass(wf_conn, wf_schema)

    # Pass 1: the consumer is stamped `orphan_parent`, the root is NOT
    # maintained (the bounded roots batch served the older root instead).
    first = await sweep_join_rederive(module_pg_pool, wf_sql, batch_size=1)
    assert first.blocked == 1, first
    assert first.flow_fenced == 0, first
    root = await node_state(wf_conn, wf_schema, flow_id)
    assert root["status"] == "running", (
        "the maintenance batch was expected to defer this flow's root"
    )
    assert _blocking_reason(await node_state(wf_conn, wf_schema, consumer)) == "orphan_parent"

    # Pass 2: root maintenance terminalizes the root — and the same
    # statement's `fenced_waiters` replaces the live-flow stamp.
    second = await sweep_join_rederive(module_pg_pool, wf_sql, batch_size=10)
    assert second.blocked == 0, second
    assert second.flow_fenced == 1, second
    root = await node_state(wf_conn, wf_schema, flow_id)
    assert root["status"] == "failed", f"the run is terminal: {root['status']}"
    consumer_state = await node_state(wf_conn, wf_schema, consumer)
    assert _blocking_reason(consumer_state) in ("flow_dead", "failed_parent"), consumer_state


# ── The terminal fence's lock discipline (never waits on a contended row) ──

#: Long enough that a healthy pass finishes, short enough that a blocked one is
#: unambiguous (the shipped pass is single-digit milliseconds on this shape).
_FENCE_WAIT_S = 3.0


@pytest.mark.integration
async def test_the_flow_fenced_arm_never_waits_on_a_contended_row(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """THE LOCK-ORDER EXEMPTION at the rederive's own fence: with another
    transaction holding the row the arm wants to fence, the pass must
    complete (skip it, heal it next pass) — never queue behind the holder
    while it holds the rederive batch's row locks. Without
    ``FOR UPDATE OF jj SKIP LOCKED`` on the candidate selection the fence's
    plain UPDATE waits, and the seat's "it NEVER waits on a contended row"
    is false as published."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="failed")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="fenced", deps=1)

    tx = wf_conn.transaction()
    await tx.start()
    try:
        await wf_conn.execute(f'SELECT 1 FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE', join_id)
        summary = await asyncio.wait_for(
            sweep_join_rederive(module_pg_pool, wf_sql), timeout=_FENCE_WAIT_S
        )
    finally:
        await tx.rollback()

    assert summary.flow_fenced == 0, summary  # skipped, not queued
    skipped = await node_state(wf_conn, wf_schema, join_id)
    assert _blocking_reason(skipped) == "join", skipped

    # The next pass (holder gone) fences it — the skip is a deferral, never
    # a loss.
    healed = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert healed.flow_fenced == 1, healed
    fenced = await node_state(wf_conn, wf_schema, join_id)
    assert _blocking_reason(fenced) == "flow_dead", fenced


# ── The flow-fenced arm's plan: index-served, never a jobs walk ────────


def _plan_root(rows: list[dict[str, object]]) -> dict[str, object]:
    raw = rows[0]["QUERY PLAN"]
    if isinstance(raw, str):
        raw = json.loads(raw)
    if isinstance(raw, list):
        raw = raw[0]
    assert isinstance(raw, dict)
    return raw


def _flow_fenced_arm(plan: dict[str, object]) -> dict[str, object] | None:
    """The ModifyTable whose subtree reads wf_join_fire — the flow_fenced arm."""
    top = plan.get("Plan")
    assert isinstance(top, dict)
    for node in top.get("Plans", []):
        if not isinstance(node, dict):
            continue
        if node.get("Node Type") == "ModifyTable" and "wf_join_fire" in json.dumps(node):
            return node
    return None


def _seq_scans(node: object, out: list[str]) -> None:
    if isinstance(node, dict):
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name"):
            out.append(
                f"Seq Scan on {node['Relation Name']} "
                f"(est {node.get('Plan Rows')} rows, cost {node.get('Total Cost')})"
            )
        for value in node.values():
            _seq_scans(value, out)
    elif isinstance(node, list):
        for item in node:
            _seq_scans(item, out)


@pytest.mark.integration
async def test_the_flow_fenced_arm_is_index_served_on_a_fleet_shape(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The rederive's ``flow_fenced`` arm must stay INDEX-SERVED on a fleet
    shape where a TERMINAL flow root exists (its own entry condition).

    Its predicate must be exactly ``jobs_wf_join_fire_probe_idx``'s partial
    (``status='pending' AND metadata @> '{"blocking_reason": "join"}'``).
    An ``OR`` of a second reason cannot imply the partial, so the planner
    walks the pending population: measured 12 ms → 2.4 s on the arm at 100k
    pending jobs. This dedicated pin exercises ``flow_fenced`` directly under
    a vanilla pending queue without paying the 100k-edge scale-curve setup.
    """
    # The arm's population: a terminal flow root holding a pending,
    # never-fired join-wait row.
    for _ in range(200):
        dead = await seed_flow(wf_conn, wf_schema, status="failed")
        await seed_join(wf_conn, wf_schema, dead, step_key="j", deps=1)
    # The population a sweep pass shares with the fleet's ordinary queue:
    # pending vanilla jobs, the rows the join-wait partial exists to skip.
    pending_ids = [new_uuid() for _ in range(5_000)]
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, metadata) "
        "SELECT u.id, 'v', 'default', '{}', 3, 'transient', 'pending', '{}'::jsonb "
        "FROM unnest($1::uuid[]) AS u(id)",
        pending_ids,
    )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')

    plan = _plan_root(
        [
            dict(row)
            for row in await wf_conn.fetch(
                f"EXPLAIN (FORMAT JSON) {wf_sql.rederive_sweep}",
                200,
                "orphan_parent",
                "failed_parent",
                "flow_dead",
            )
        ]
    )
    arm = _flow_fenced_arm(plan)
    assert arm is not None, "the flow_fenced arm is not in the rederive plan — the pin is unarmed"
    scans: list[str] = []
    _seq_scans(arm, scans)
    assert not scans, (
        "REDERIVE_SWEEP_SQL's flow_fenced arm plans a sequential scan on a "
        "fleet shape (" + "; ".join(scans) + "). Its predicate must imply "
        "jobs_wf_join_fire_probe_idx's partial (status='pending' AND "
        'metadata @> \'{"blocking_reason": "join"}\'); the pass that '
        "terminalizes a root heals its other waiters in "
        "WORKFLOW_ROOT_MAINTAIN_SQL's fenced_waiters, not here."
    )


# ── Pin 15: phantom-running (the fenced-attempt sweep arm) ──────────────


@pytest.mark.integration
async def test_pin_15_phantom_running_reaped(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """A fenced/abandoned attempt's ledger row left 'running' forever on a
    terminal flow — the rows-alone reconstruction cannot reconcile it. The
    shipped arm reaps any phantom: status → 'fenced'."""
    flow_id = await seed_flow(
        wf_conn, wf_schema, status="cancelled"
    )  # terminal flow (a cancel's flip — the G7-lawful terminal)
    phantom = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_step_ledger (id, flow_id, job_id, step_key, '
        "map_index, attempt, status) VALUES ($1, $2, $3, 'a', NULL, 1, 'running')",
        phantom,
        flow_id,
        new_uuid(),
    )
    reaped = await reap_phantom_ledger(module_pg_pool, wf_sql)
    assert reaped == 1, reaped
    status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".wf_step_ledger WHERE id = $1', phantom
    )
    assert status == "fenced", status


# ── Pin 17: empty-join (the edge-ledger formula is load-bearing) ────────


@pytest.mark.integration
async def test_pin_17_empty_join_never_fires(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    engine_redlog: RedLog,
) -> None:
    """A NESTED join (a join-of-joins) whose children DO not EXIST YET must
    not fire — the child-row-recount variant reads 0 and fires early (the
    fanout proof's live hit at 1/6 decrements); the edge-ledger formula is
    the fix."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    # J1: the inner join, waiting on parent P (running).
    j1 = await seed_join(wf_conn, wf_schema, flow_id, step_key="j1", deps=1)
    p = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, j1, p, flow_id)
    # J2: the outer join, waiting on J1 — whose own children (the 200
    # per-property joins of the fanout scenario) do not exist yet.
    j2 = await seed_join(wf_conn, wf_schema, flow_id, step_key="j2", deps=1)
    await seed_edge(wf_conn, wf_schema, j2, j1, flow_id)

    # J2's children count = 0 (they don't exist yet) — it fires the empty join.
    j2_child_rows = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', j2
    )
    engine_redlog.red(
        "pin17-empty-join",
        "child-row recount (count children WHERE non-terminal)",
        {"j2_child_rows": int(j2_child_rows), "fires_early": int(j2_child_rows) == 0},
    )
    assert int(j2_child_rows) == 0, "the rejected variant's blind count"

    # J2's parent J1 is still pending (un-terminal) — unterminal = 1, no fire,
    # whatever J2's own children look like.
    summary = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert summary.firable == 0, summary
    assert await fire_count(wf_conn, wf_schema, j2) == 0, "the empty join must not fire"

    # P finalizes → J1's counter hits 0 → J1 fires (tx2) — J2's parent is
    # still pending (the fire made J1 claimable, not terminal): J2 waits.
    p_ledger, p_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow_id, job_id=p, step_key="a", attempt=1, epoch=0
    )
    result = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=p,
        step_key="a",
        worker_id=(await claim_view(wf_conn, wf_schema, p))[0],
        attempt=1,
        claim_epoch=0,
        outcome="succeeded",
        ledger_id=p_ledger,
        ledger_claimed_at=p_claimed_at,
    )
    assert result.applied
    assert await fire_count(wf_conn, wf_schema, j1) == 1
    assert await fire_count(wf_conn, wf_schema, j2) == 0, "J2 waits for J1's TERMINAL"

    # J1 is now claimable; claim it (running) and finalize it → tx2
    # decrements J2 → J2 fires exactly once.
    j1_worker, j1_attempt, j1_epoch = new_uuid(), 1, 0
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', attempt = 1, "
        "locked_by_worker = $2, claim_epoch = 0, lock_expires_at = "
        "now() + interval '90 seconds' WHERE id = $1",
        j1,
        j1_worker,
    )
    j1_ledger, j1_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow_id, job_id=j1, step_key="j1", attempt=1, epoch=0
    )
    result = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=j1,
        step_key="j1",
        worker_id=j1_worker,
        attempt=j1_attempt,
        claim_epoch=j1_epoch,
        outcome="succeeded",
        ledger_id=j1_ledger,
        ledger_claimed_at=j1_claimed_at,
    )
    assert result.applied
    assert await fire_count(wf_conn, wf_schema, j2) == 1, "the outer join fires once"
    assert (await node_state(wf_conn, wf_schema, j2))["deps_pending"] == 0


# ── Pin 23: the flow-status leg, pinned behaviorally (the stealth mutant) ─


def _gut_flow_leg_predicate_sql(wf_sql: WorkflowSql) -> str:
    """The stealth mutant (the rejected
    shape): the flow-status EXISTS leg is KEPT — every shape-scanning
    comparator still finds an ``and EXISTS (…)`` clause — but the
    PREDICATE inside it is gutted to a tautology (``status = status``).
    Unqualified, ``status`` resolves to the subquery's own row
    (``fl.status = fl.status``): TRUE wherever the flow row exists, DEAD
    or ALIVE. The fence's letter survives; its substance is gone. The
    drop-the-EXISTS mutant (pin 5's scenario) is LOUD; this one greens 71+
    tests — which is exactly why the leg's pin below is BEHAVIORAL."""
    gutted = "AND fl.status = status  -- STEALTH: the leg's letter, not its substance"
    mutated = wf_sql.sweep_fire.replace(f"AND fl.status NOT IN {TERMINAL_SQL_SET}", gutted)
    assert mutated != wf_sql.sweep_fire, "the stealth mutation scenario did not arm"
    assert "WHERE EXISTS" in mutated, (
        "the stealth mutation must KEEP the EXISTS clause — the rejected "
        "shape is a gutted predicate behind an intact fence, not a dropped leg"
    )
    return mutated


@pytest.mark.integration
async def test_pin_23_the_fire_refuses_a_dead_flow_behaviorally_even_stealthily_gutted(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    engine_redlog: RedLog,
) -> None:
    """The behavioral pin: 'never
    fire on a dead flow' is held by the OBSERVED OUTCOME — the fire's
    absence read back from the rows — never by the mutated SQL's shape.

    Why this pin exists: the fire's flow-status leg rode only pins that
    (a) assert the SHIPPED behavior through the flow-fenced arm's
    upstream stamp (pin 5 — the flow-fenced fence resolves the row before the
    fire arm ever sees it, so gutting the fire's own leg reds nothing
    there), or (b) drop the EXISTS leg wholesale (pin 5's scenario — a
    mutation the stealth variant survives: keep the EXISTS, gut the
    predicate, and every shape-comparing comparator still greens). The
    STEALTH mutant shipped would pass 71+ tests.

    The pin runs the fire arm DIRECTLY on a firable join of a CANCELLED
    flow — no upstream arm can stamp the row first, so the flow-status
    leg is the only fence in the statement:

    1. the SHIPPED BEHAVIOR: the fire does not happen — no
       ``wf_join_fire`` row, the join row still pending and join-blocked
       (the absence is OBSERVABLE in the rows, twice over).
    2. the STEALTH MUTANT on a pristine twin: the fire HAPPENS — the
       same rows that proved the refusal now prove the mutant reds this
       pin. The leg is load-bearing BEHAVIORALLY; a gutted predicate
       cannot hide behind its intact EXISTS.
    """
    flow_id = await seed_flow(wf_conn, wf_schema, status="cancelled")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=1)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)

    # The parent's tx1 commits; tx2 never runs (the crash window). The
    # join's ledger cache still says waiting, but the fire arm reads the
    # count — every leg but the flow-status one says firable.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent,
    )

    # 1. the shipped behavior — the fire's absence, observable in the rows:
    shipped_winners = await wf_conn.fetch(wf_sql.sweep_fire, 50)
    engine_redlog.red(
        "pin23-shipped-refusal",
        "the shipped fire's flow-status leg vs a dead flow's firable join",
        {"fired": len(shipped_winners)},
    )
    assert len(shipped_winners) == 0, (
        f"the shipped fire fired on a CANCELLED flow: {shipped_winners} — "
        "the flow-status leg is absent or inert on this tree"
    )
    assert await fire_count(wf_conn, wf_schema, join_id) == 0, (
        "the fire's absence must hold in the wf_join_fire rows, not just in the statement's return"
    )
    join_state = await node_state(wf_conn, wf_schema, join_id)
    assert join_state["status"] == "pending", join_state
    assert join_state["metadata"].get("blocking_reason") == "join", (
        "the refused join's row is UNTOUCHED — never fired, never claimed "
        "(the sweep re-derives it; the refusal is observable in the row)"
    )

    # 2. the stealth mutant, on the same state plus a pristine twin —
    #    the mutant reds the assertions above: the fire happens, in the
    #    same rows. (Both joins are firable on the dead flow; the
    #    statement fires the set's head — A fire
    #    row now exists where the shipped leg produced none.)
    twin = await seed_join(wf_conn, wf_schema, flow_id, step_key="twin", deps=1)
    await seed_edge(wf_conn, wf_schema, twin, parent, flow_id)
    stealth_winners = await wf_conn.fetch(_gut_flow_leg_predicate_sql(wf_sql), 50)
    flow_fires = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_join_fire WHERE flow_id = $1', flow_id
    )
    engine_redlog.red(
        "pin23-stealth-mutant",
        "the EXISTS kept, the predicate gutted to status = status (the leg's letter without its substance)",
        {"fired": len(stealth_winners), "flow_fire_rows": int(flow_fires)},
    )
    assert len(stealth_winners) == 2, (
        "the stealth mutant did not fire the dead flow's firable joins — the "
        "behavioral comparator is broken (the gutted predicate must pass the "
        "joins the shipped leg refuses, or this pin proves nothing)"
    )
    assert int(flow_fires) == 2, (
        f"the mutant's fires must be OBSERVABLE in the wf_join_fire rows "
        f"(flow_fires={flow_fires}) — the evidence is the row, never the "
        "mutated string"
    )


# ── the unregistered name is loud (the loudness asymmetry) ─────────────


@pytest.mark.integration
async def test_pin_body_unavailable_the_unregistered_name_is_loud(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    engine_redlog: RedLog,
) -> None:
    """A flow root stamped with a workflow
    name no process registers fires its join and delivers its consumers —
    and the silent record shows NOTHING (no exception, no warn, no stamp):
    'the record looked healthy while the work was wrong'. The asymmetry
    doctrine says LOUD: the delivery CONTINUES (the consumers' contract —
    never a crash, never a wedged join) but the join row is stamped
    ``blocking_reason='body_unavailable'`` and a WARNING names the join.
    The legacy silent shape is the rejected variant, kept failing here."""
    import structlog.testing

    flow_id = await seed_flow(wf_conn, wf_schema, workflow="ghost-flow-unregistered")
    join_id = await seed_join(
        wf_conn,
        wf_schema,
        flow_id,
        deps=1,
        consumers=[
            {
                "step_key": "downstream",
                "actor": "wf",
                "queue": "default",
                "payload": {"next": True},
                "map_index": None,
            }
        ],
    )
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)
    # The parent terminalizes outside the engine's finalize (the crash
    # window): the sweep's heal is the fire arm under test, and the stamped
    # name resolves nowhere in this process.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent,
    )

    with structlog.testing.capture_logs() as logs:
        summary = await sweep_join_rederive(module_pg_pool, wf_sql)

    # the join fired, the outbox row exists — the loudness fix must never
    # become a wedged join or a crashed arm.
    assert summary.firable == 1, summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 1
    outbox_rows = await wf_conn.fetch(
        f'SELECT count(*) AS n FROM "{wf_schema}".wf_outbox '
        "WHERE join_job_id = $1 AND consumer_step_key = 'downstream'",
        join_id,
    )
    assert outbox_rows[0]["n"] == 1, "the consumers' delivery must continue"

    # both, red until the fix. the stamp on the record + the warn on the
    # operator surface.
    state = await node_state(wf_conn, wf_schema, join_id)
    engine_redlog.red(
        "r2-2-body-unavailable",
        "the silent fire (no stamp, no warn) — the rejected shape",
        {
            "blocking_reason": state["metadata"].get("blocking_reason"),
            "warn_emitted": any(e.get("event") == "sweep-join-body-unavailable" for e in logs),
        },
    )
    assert state["metadata"].get("blocking_reason") == "body_unavailable", (
        "the fired join's record looks healthy while its body never ran — "
        "the operator must see the defect (R2-2)"
    )
    warn_events = [e for e in logs if e.get("event") == "sweep-join-body-unavailable"]
    assert warn_events, "the unresolvable body must warn LOUDLY, never silently"
    assert any(e.get("workflow_name") == "ghost-flow-unregistered" for e in warn_events), (
        "the warning must name the workflow whose definition failed to resolve"
    )

    # The recurring fire never re-warns (a re-fired join's PK refuses; the
    # stamp's not-exists predicate keeps the row write idempotent).
    with structlog.testing.capture_logs() as second_pass_logs:
        await sweep_join_rederive(module_pg_pool, wf_sql)
    assert not [e for e in second_pass_logs if e.get("event") == "sweep-join-body-unavailable"], (
        "an already-stamped fired join must not re-fire or re-warn"
    )


@pytest.mark.integration
@pytest.mark.parametrize("workflow_name", [None, ""], ids=["missing", "empty"])
async def test_missing_or_empty_workflow_name_is_loud_without_blocking_delivery(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    workflow_name: str | None,
) -> None:
    """A legacy root without a name stamp and an empty stamp are both loud.

    Neither deployment-defect shape may suppress the fired join's consumer
    delivery, and the warning preserves the missing or empty value for diagnosis.
    """
    import structlog.testing

    flow_id = await seed_flow(wf_conn, wf_schema)
    if workflow_name is not None:
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs '
            "SET metadata = metadata || jsonb_build_object('workflow', $2::text) WHERE id = $1",
            flow_id,
            workflow_name,
        )
    join_id = await seed_join(
        wf_conn,
        wf_schema,
        flow_id,
        deps=1,
        consumers=[
            {
                "step_key": "downstream",
                "actor": "wf",
                "queue": "default",
                "payload": {"next": True},
                "map_index": None,
            }
        ],
    )
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent,
    )

    with structlog.testing.capture_logs() as logs:
        summary = await sweep_join_rederive(module_pg_pool, wf_sql)

    assert summary.firable == 1, summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 1
    assert await outbox_count(wf_conn, wf_schema, join_id) == 1
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "body_unavailable", state
    warnings = [e for e in logs if e.get("event") == "sweep-join-body-unavailable"]
    assert len(warnings) == 1, logs
    assert warnings[0].get("workflow_name") == workflow_name, warnings[0]


#: The registered definition the healthy-face pin fires under.
_REGISTERED_FLOW = "sweep_join_healthy_flow"


async def _healthy_join_body(ctx: object) -> dict[str, object]:  # pragma: no cover - identity only
    return {}


@pytest.mark.integration
async def test_a_registered_name_is_the_healthy_fire_face(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    engine_redlog: RedLog,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The complement of the loudness pin: a stamped name this process's
    definition registry carries is the healthy face — the join fires, its
    consumers are delivered, and no ``body_unavailable`` stamp or warning is
    written. A fire arm that stamped a registered run's join would mark the
    whole fleet's healthy work as a deployment defect."""
    import structlog.testing

    from taskq.workflows import definitions

    registry = definitions.WorkflowRegistry()
    registry.register(
        definitions.WorkflowDef(name=_REGISTERED_FLOW, bodies={"downstream": _healthy_join_body})
    )
    monkeypatch.setattr(definitions, "_default_registry", registry)

    flow_id = await seed_flow(wf_conn, wf_schema, workflow=_REGISTERED_FLOW)
    join_id = await seed_join(
        wf_conn,
        wf_schema,
        flow_id,
        deps=1,
        consumers=[
            {
                "step_key": "downstream",
                "actor": "wf",
                "queue": "default",
                "payload": {"next": True},
                "map_index": None,
            }
        ],
    )
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent,
    )

    with structlog.testing.capture_logs() as logs:
        summary = await sweep_join_rederive(module_pg_pool, wf_sql)

    assert summary.firable == 1, summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 1
    assert await outbox_count(wf_conn, wf_schema, join_id) == 1
    state = await node_state(wf_conn, wf_schema, join_id)
    engine_redlog.red(
        "body-unavailable-on-a-registered-run",
        "a registered workflow's fired join carried the deployment-defect stamp",
        {"blocking_reason": state["metadata"].get("blocking_reason")},
    )
    assert state["metadata"].get("blocking_reason") != "body_unavailable", (
        "a registered workflow's fired join was stamped as a deployment defect"
    )
    assert not [e for e in logs if e.get("event") == "sweep-join-body-unavailable"], (
        "a registered workflow's fire warned the deployment-defect event"
    )
