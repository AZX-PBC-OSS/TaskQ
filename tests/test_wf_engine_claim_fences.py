# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier (the conftest's hashed per-module schema), never user input; every value is $-bound.
"""The engine's claim-fence pins — a terminal flow's rows are never
re-claimed (the in-process driver's claim path and the fleet's dispatch
claim both fence on the flow's terminal status), and a hold's wake is
addressed to the hold's own stamped identity (a stale epoch's wake
resolves nothing). Both pins stand as permanent green guards.

The findings (each rejected live):

* the IN-PROCESS POST-TERMINAL EXECUTION HOLE: the
  in-process driver's claim path (``CLAIMABLE_NODES_SQL_TEMPLATE`` /
  ``NODE_CLAIM_SQL_TEMPLATE``, ``workflows/api/_sql_runner.py``) carries
  no flow-status leg; only ``drive()``'s loop-top check covers it. A
  claimable child staged on a CANCELLED flow (the drain's documented
  exemption window: the join fire won, the drain landed after the
  cascade) is claimed and EXECUTED by a bare ``FlowRunner.tick()`` —
  observed: the body ran, the row finalized ``'succeeded'`` on the
  cancelled root. The fleet's dispatch SQL carries the fence
  (``backend/_dispatch_sql.py``'s ``_WF_DISPATCH_FENCE_TEMPLATE``: "a
  workflow row is claimable … never on a TERMINAL flow"); the in-process
  door doesn't. the PIN: the in-process claim carries the same
  terminal-flow fence — a body never executes on a terminal flow through
  any door.
* the STALE FLEET CLAIM (red team): a dispatch grant was treated as
  permission to run forever. A worker stalled before its ledger claim, the
  fail-closed cascade cancelled the peer, and the waking worker's late
  ``LEDGER_CLAIM_SQL`` inserted a fresh ``running`` claim and RAN THE BODY
  beside the cancelled job (``['stale-fleet-body-ran']``). the PIN: the entry
  claim is gated on the job still being the caller's own live claim
  (``ledger.claim_step_ledger_if_live``), both entry doors refuse to execute
  on that verdict, and the requisition claims (loop iterations,
  ``ctx.substep``) keep their unconditional insert — the asymmetry is
  deliberate and pinned beside it.
* the HOLD→NODE WAKE'S MISSING MAP-INDEX LEG (the resume-addressing
  hole this tree ships): the deliver path's wake
  (``workflows/api/_hitl.py``'s ``deliver_payload``) resolves the held
  node by ``step_key + flow + metadata ? 'hold'`` — no map_index leg, no
  ORDER BY — so with several map siblings held (one step_key, distinct
  signals), resolving the MIDDLE sibling's hold wakes the ARBITRARY
  first-matching row (observed: sibling 0's hold marker cleared while the
  ANSWERED sibling 1 stays held — the delivered payload's own node never
  resumes; a wrong sibling re-runs). the PIN: a middle-out resolve wakes
  the CORRECT sibling — the resume addresses the hold's own node (the
  hold id is already stamped in the node's ``metadata->>'hold'``; the
  map_index-addressed fix's semantic), never a sibling's.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, step
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api._hitl import deliver_payload
from taskq.workflows.engine import _resolve_failed_parent
from tests._wf_fixtures import (
    claim_view,
    seed_flow,
    seed_join,
    seed_running_claim,
    seed_running_node,
)

#: the staged body appends here when it runs. Module-level (the in-process
#: driver executes in this process); cleared at the pin's start — the defect is
#: "the body never ran".
_E1_SENTINEL: list[str] = []


# ── the pinned graph's bodies (module-level: the annotations must resolve —
#    the compile's hint resolution + the §22.1 stamper read the body's own
#    source, which a function-scope body does not reproducibly carry). ──


async def _e1_child_body(ctx: StepContext) -> str:
    """The born-on-cancelled child: if this EVER runs, the post-terminal
    execution hole is live (the sentinel is the witness)."""
    _E1_SENTINEL.append("e1-body-ran")
    return "done"


_STALE_FLEET_SENTINEL: list[str] = []


async def _stale_fleet_peer_body(ctx: StepContext) -> str:
    _STALE_FLEET_SENTINEL.append("stale-fleet-body-ran")
    return "done"


async def _mark_peer_cancelled(
    conn: asyncpg.Connection, wsql: WorkflowSql, flow_id: JobId, peer: JobId
) -> None:
    """The peer's cancelled terminal, through the engine's own tx1 write.

    The fail-closed cascade leaves a RUNNING peer under the cooperative
    phase-1 mark (its body is still executing), so the terminal is the peer's
    own writer's to record. These pins need that terminal to exist: it is what
    makes a stale dispatch grant stale.
    """
    from taskq.workflows.engine import _run_tx1

    row = await conn.fetchrow(
        f'SELECT locked_by_worker, attempt, claim_epoch FROM "{wsql.schema}".jobs WHERE id = $1',
        peer,
    )
    assert row is not None and row["locked_by_worker"] is not None
    await _run_tx1(
        conn,
        wsql,
        flow_id=flow_id,
        job_id=peer,
        worker_id=JobId(row["locked_by_worker"]),
        attempt=int(row["attempt"]),
        claim_epoch=int(row["claim_epoch"]),
        outcome="cancelled",
        result=None,
        error_class="CancelledByPeerFailure",
        error_message="the peer cancelled cooperatively and unwound",
        error_traceback=None,
        fork=None,
        capture=None,
        step_key="peer",
        ledger_id=None,
    )


async def _terminalize_cancelled_peer(
    pool: asyncpg.Pool, wsql: WorkflowSql, flow_id: JobId, peer: JobId
) -> None:
    """Commit the peer's cancelled terminal (its own writer's committed write,
    on its own connection)."""
    async with pool.acquire() as conn, conn.transaction():
        await _mark_peer_cancelled(conn, wsql, flow_id, peer)


# ── the in-process post-terminal execution hole ────────────────────


@pytest.mark.integration
async def test_e1_the_in_process_claim_never_executes_on_a_terminal_flow(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The fence is the claim's, not the loop's: a bare ``tick()`` (the
    driver's public dispatch pass — the sweep-cron and the embedders'
    seam, never gated by ``drive()``'s loop-top check) on a flow whose
    root is CANCELLED must claim NOTHING and execute NOTHING. The staged
    shape is the drain's documented exemption window: the child row born
    (or still claimable) when the cascade landed — ``pending``,
    ``deps_pending = 0``, no hold, on the cancelled root. The fix may
    sit in the claimable SELECT or the claim CAS (the fleet's fence
    carries both seats' semantics); the pin reads the OUTCOME — the body
    never ran, the row never finalized executed-succeeded."""
    _E1_SENTINEL.clear()
    app = WorkflowApp()

    @app.workflow("r6e1_flow")
    def e1_flow() -> Promise[object]:
        return build(step(_e1_child_body, key="only"))

    runner = FlowRunner(app.get("r6e1_flow"), wf_pool, wf_schema)
    flow_id = await seed_flow(wf_conn, wf_schema, status="cancelled")
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', 'only', 0, $2::jsonb, $3)",
        new_uuid(),
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await runner.tick(flow_id)
    assert _E1_SENTINEL == [], (
        "The body EXECUTED on the cancelled flow — the in-process claim "
        f"carries no terminal-flow fence (the fleet's dispatch SQL has it). "
        f"Sentinel: {_E1_SENTINEL!r}"
    )
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, attempt FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'only'",
        flow_id,
    )
    assert row is not None
    assert row["status"] != "succeeded" and row["attempt"] == 0, (
        f"The child on the cancelled flow finalized {row['status']!r} "
        f"(attempt {row['attempt']}) — a post-terminal execution through the "
        "in-process door. The fenced claim leaves the row pending (a refused "
        "claim is re-derivable; a claimed one is not un-runnable — the "
        "dispatch fence's own asymmetry doctrine)"
    )


@pytest.mark.integration
async def test_a_stale_fleet_claim_cannot_execute_after_its_peer_was_cancelled(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A dispatch grant is not permission to execute after a terminal cascade.

    The fleet worker claims the running peer and stalls before its ledger
    claim. A fail-closed parent then cancels that peer. When the worker wakes,
    its old attempt/epoch must not invoke the body or overwrite the terminal
    row; inserting a fresh running claim first would execute external work
    beside an already-terminal job.
    """
    _STALE_FLEET_SENTINEL.clear()
    app = WorkflowApp()

    @app.workflow("stale_fleet_peer_flow")
    def stale_fleet_peer_flow() -> Promise[object]:
        return build(step(_stale_fleet_peer_body, key="peer"))

    flow_id = await seed_flow(wf_conn, wf_schema, workflow="stale_fleet_peer_flow")
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parent")
    peer = await seed_running_claim(wf_conn, wf_schema, flow_id, step_key="peer")
    join = await seed_join(wf_conn, wf_schema, flow_id, deps=2)
    for parent in (failed_parent, peer):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
            "VALUES ($1, $2, $3, 'fail_closed')",
            join,
            parent,
            flow_id,
        )
    claimed = await wf_conn.fetchrow(
        f"SELECT id, step_key, map_index, payload, trace_id, start_to_close, "
        f'max_attempts, retry_kind, status FROM "{wf_schema}".jobs WHERE id = $1',
        peer,
    )
    assert claimed is not None
    worker_id, attempt, claim_epoch = await claim_view(wf_conn, wf_schema, peer)
    runner = FlowRunner(app.get("stale_fleet_peer_flow"), wf_pool, wf_schema, worker_id=worker_id)

    async with wf_conn.transaction():
        await _resolve_failed_parent(
            wf_conn,
            runner.wsql,
            flow_id=flow_id,
            parent_id=failed_parent,
            step_key="parent",
            map_index=None,
            error_class="Boom",
            error_message="boom",
            error_traceback=None,
        )
    # The cooperative mark is not a terminal: the peer's own writer records it
    # (a worker that observed the mark and unwound). Drive that write, so the
    # door under test faces a terminal row beside a stale dispatch grant.
    await _terminalize_cancelled_peer(wf_pool, runner.wsql, flow_id, peer)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', peer)
        == "cancelled"
    )

    await runner.run_fleet_claimed_step(
        flow_id,
        dict(claimed),
        attempt=attempt,
        claim_epoch=claim_epoch,
        cancel_state=None,
    )

    assert _STALE_FLEET_SENTINEL == [], (
        "the stale fleet worker executed its body after the peer was cancelled: "
        f"{_STALE_FLEET_SENTINEL!r}"
    )
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', peer)
        == "cancelled"
    )


@pytest.mark.integration
async def test_a_terminal_commit_during_the_entry_claim_cannot_admit_the_body(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The liveness check must order against a terminal write, not just re-read.

    A test-only BEFORE INSERT trigger holds the ordinary single entry claim
    at its real post-read/pre-insert boundary. A fail-closed cascade commits
    while that statement is in flight. Releasing the trigger must not let the
    stale snapshot admit the body after the terminal verdict; no duplicate
    dispatch or pre-existing ledger claim is fabricated.
    """
    _STALE_FLEET_SENTINEL.clear()
    app = WorkflowApp()

    @app.workflow("racing_terminal_peer_flow")
    def racing_terminal_peer_flow() -> Promise[object]:
        return build(step(_stale_fleet_peer_body, key="peer"))

    flow_id = await seed_flow(wf_conn, wf_schema, workflow="racing_terminal_peer_flow")
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parent")
    peer = await seed_running_claim(wf_conn, wf_schema, flow_id, step_key="peer")
    join = await seed_join(wf_conn, wf_schema, flow_id, deps=2)
    for parent in (failed_parent, peer):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
            "VALUES ($1, $2, $3, 'fail_closed')",
            join,
            parent,
            flow_id,
        )
    claimed = await wf_conn.fetchrow(
        f"SELECT id, step_key, map_index, payload, trace_id, start_to_close, "
        f'max_attempts, retry_kind, status FROM "{wf_schema}".jobs WHERE id = $1',
        peer,
    )
    assert claimed is not None
    worker_id, attempt, claim_epoch = await claim_view(wf_conn, wf_schema, peer)
    runner = FlowRunner(
        app.get("racing_terminal_peer_flow"), wf_pool, wf_schema, worker_id=worker_id
    )

    # The trigger is only a deterministic scheduler at the boundary under
    # test: the INSERT's source SELECT has already run, but its ledger write
    # has not. It changes no job/ledger input or production decision.
    await wf_conn.execute(
        f'CREATE FUNCTION "{wf_schema}".delay_entry_claim() RETURNS trigger '
        "LANGUAGE plpgsql AS $$ BEGIN "
        "PERFORM pg_advisory_lock(hashtext(NEW.flow_id::text)); "
        "RETURN NEW; END; $$"
    )
    await wf_conn.execute(
        f'CREATE TRIGGER delay_entry_claim BEFORE INSERT ON "{wf_schema}".wf_step_ledger '
        f'FOR EACH ROW EXECUTE FUNCTION "{wf_schema}".delay_entry_claim()'
    )

    async with module_pg_pool.acquire() as blocker, module_pg_pool.acquire() as cascade:
        cascade_tx = cascade.transaction()
        fleet: asyncio.Task[str] | None = None
        lock_held = False
        await cascade_tx.start()
        try:
            await blocker.fetchval("SELECT pg_advisory_lock(hashtext($1::text))", str(flow_id))
            lock_held = True
            await _resolve_failed_parent(
                cascade,
                runner.wsql,
                flow_id=flow_id,
                parent_id=failed_parent,
                step_key="parent",
                map_index=None,
                error_class="Boom",
                error_message="boom",
                error_traceback=None,
            )
            # The peer's own terminal, in the SAME uncommitted transaction: it
            # commits while the fleet's entry statement is in flight, which is
            # the race this pin opens.
            await _mark_peer_cancelled(cascade, runner.wsql, flow_id, peer)
            fleet = asyncio.create_task(
                runner.run_fleet_claimed_step(
                    flow_id,
                    dict(claimed),
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    cancel_state=None,
                )
            )
            async with asyncio.timeout(20):
                while not await wf_conn.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "AND wait_event_type = 'Lock' AND state = 'active' "
                    "AND pid <> pg_backend_pid() AND query LIKE $1",
                    f"%{wf_schema}%wf_step_ledger%",
                ):
                    if fleet.done():
                        await fleet
                        pytest.fail("the entry claim completed instead of waiting")
                    await asyncio.sleep(0.02)

            # The terminal verdict commits while the ordinary entry statement
            # is still in flight. Its post-win fence cannot see the uncommitted
            # claim; releasing the trigger then resolves the race.
            await cascade_tx.commit()
            await blocker.fetchval("SELECT pg_advisory_unlock(hashtext($1::text))", str(flow_id))
            lock_held = False
            outcome = await asyncio.wait_for(fleet, timeout=30)

            assert _STALE_FLEET_SENTINEL == [], (
                "a terminal commit during the entry statement still admitted the body: "
                f"{_STALE_FLEET_SENTINEL!r}"
            )
            assert outcome == "fenced"
            assert (
                await wf_conn.fetchval(
                    f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', peer
                )
                == "cancelled"
            )
        finally:
            if fleet is not None and not fleet.done():
                fleet.cancel()
                await asyncio.gather(fleet, return_exceptions=True)
            if cascade.is_in_transaction():
                await cascade_tx.rollback()
            if lock_held:
                await blocker.fetchval(
                    "SELECT pg_advisory_unlock(hashtext($1::text))", str(flow_id)
                )
            await wf_conn.execute(
                f'DROP TRIGGER IF EXISTS delay_entry_claim ON "{wf_schema}".wf_step_ledger'
            )
            await wf_conn.execute(f'DROP FUNCTION IF EXISTS "{wf_schema}".delay_entry_claim()')


# ── the attempt-entry claim's liveness guard (the seam both doors spend) ──


async def _entry_body(ctx: StepContext) -> str:
    _ENTRY_SENTINEL.append("entry-body-ran")
    return "done"


_ENTRY_SENTINEL: list[str] = []


@pytest.mark.integration
async def test_the_entry_claim_records_nothing_once_the_job_leaves_running(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """The right to run a step ends when the row leaves ``running``.

    The liveness verdict rides the INSERT's own row source, so the recorded
    claim and the check are one statement: a ``running`` row at the caller's
    attempt+epoch records its claim; the same call on the row after a terminal
    transition records NOTHING (``None``), leaving no live ledger row behind
    for a body that must not run. The reiteration claim is deliberately
    exempt — a loop iteration's row lands inside an attempt whose entry
    already proved the job live — so the two arms are pinned side by side.
    """
    from taskq.workflows.ledger import claim_step_ledger, claim_step_ledger_if_live

    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    node_id = await seed_running_claim(wf_conn, wf_schema, flow_id, step_key="peer")
    _, attempt, claim_epoch = await claim_view(wf_conn, wf_schema, node_id)

    live = await claim_step_ledger_if_live(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="peer",
        map_index=None,
        attempt=attempt,
        claim_epoch=claim_epoch,
        # this pin reads the claim's liveness verdict; the stamp is the
        # other arm's subject (tests/test_wf_versioning_pins.py).
        code_version=None,
    )
    assert live is not None and live.status == "running", live

    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled' WHERE id = $1", node_id
    )
    refused = await claim_step_ledger_if_live(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="peer",
        map_index=None,
        attempt=attempt + 1,
        claim_epoch=claim_epoch + 1,
        code_version=None,
    )
    assert refused is None, (
        "the entry claim recorded a running row for a job that is no longer "
        f"the caller's live claim: {refused!r}"
    )
    rows_at_next = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE job_id = $1 AND attempt = $2',
        node_id,
        attempt + 1,
    )
    assert int(rows_at_next) == 0, "a refused entry claim must insert nothing"

    # The reiteration arm stays unconditional: a loop iteration's ledger row
    # lands inside an attempt the entry claim already admitted.
    iteration = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="peer.iter.0",
        map_index=None,
        attempt=attempt,
        claim_epoch=claim_epoch,
    )
    assert iteration.status == "running"


@pytest.mark.integration
async def test_a_terminal_cascade_between_the_dev_cas_and_its_entry_claim_never_runs_the_body(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The in-process door's half: a TERMINAL transition that lands between
    the claim CAS and the ledger claim leaves nothing to execute.

    The window is real — the CAS and the claim are two autocommit statements —
    so the pin opens it deterministically: the claim seam is wrapped to run the
    REAL fail-closed cascade first, then delegate. The cascade is the terminal
    transition (it sets ``status = 'cancelled'`` on the co-parent); a
    cooperative cancel is deliberately NOT this case — it leaves the running
    row ``running`` and the executing body observes ``cancel_phase`` itself.
    Before the entry guard the claim still recorded a ``running`` row and the
    body ran beside the cancelled job; now the door returns on the refusal and
    the row keeps the cascade's verdict.
    """
    import taskq.workflows.ledger as ledger_mod

    _ENTRY_SENTINEL.clear()
    app = WorkflowApp()

    @app.workflow("entry_guard_flow")
    def entry_guard_flow() -> Promise[object]:
        return build(step(_entry_body, key="peer"))

    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parent")
    peer = await wf_conn.fetchval(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', 'peer', 0, $2::jsonb, $3) "
        "RETURNING id",
        new_uuid(),
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    join = await seed_join(wf_conn, wf_schema, flow_id, deps=2)
    for parent in (failed_parent, peer):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
            "VALUES ($1, $2, $3, 'fail_closed')",
            join,
            parent,
            flow_id,
        )
    runner = FlowRunner(app.get("entry_guard_flow"), wf_pool, wf_schema)

    real_claim = ledger_mod.claim_step_ledger_if_live

    async def _cascade_then_claim(conn: Any, wsql: Any, **kwargs: Any) -> Any:
        # The terminal transition that beats the claim: the real cascade, in
        # its own committed transaction (the door's CAS just made the peer
        # running, so it is a co-parent the fail-closed resolution cancels).
        async with module_pg_pool.acquire() as casc_conn, casc_conn.transaction():
            await _resolve_failed_parent(
                casc_conn,
                wsql,
                flow_id=flow_id,
                parent_id=failed_parent,
                step_key="parent",
                map_index=None,
                error_class="Boom",
                error_message="boom",
                error_traceback=None,
            )
            # The door's CAS made the peer running; the peer's own terminal (the
            # worker that observed the cooperative mark and unwound) lands in
            # this same committed transaction, before the entry claim runs.
            await _mark_peer_cancelled(casc_conn, wsql, flow_id, peer)
        return await real_claim(conn, wsql, **kwargs)

    monkeypatch.setattr(ledger_mod, "claim_step_ledger_if_live", _cascade_then_claim)
    await runner.tick(flow_id)

    assert _ENTRY_SENTINEL == [], (
        "the dev door executed its body after a terminal cascade landed between "
        f"the CAS and the ledger claim: {_ENTRY_SENTINEL!r}"
    )
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, attempt FROM "{wf_schema}".jobs WHERE id = $1',
        peer,
    )
    assert row is not None
    assert row["status"] == "cancelled", (
        f"the refused attempt overwrote the cascade's verdict: {row['status']!r}"
    )
    assert row["attempt"] == 1, "the CAS's attempt stands (the claim records nothing)"
    running_rows = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE job_id = $1', peer
    )
    assert int(running_rows) == 0, (
        "the refused attempt left a ledger row behind — a live claim beside a "
        "terminal job is the defect the entry guard exists to prevent"
    )


# ── the hold→node wake's missing map_index leg ─────────────────────

#: The staged hold's declared contract (the cold-process boundary's
#: structural fit — no wait site ran in this process, so
#: ``payload_schema`` is the boundary's read).
_E2_HOLD_SCHEMA = {
    "Approval": {
        "type": "object",
        "properties": {"verdict": {"type": "string"}},
        "required": ["verdict"],
    }
}


@pytest.mark.integration
async def test_e2_a_middle_out_resolve_wakes_the_holds_own_node(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """one HOLD, one NODE, one RESUME: three map siblings (one step_key
    ``work.item``, map_index 0/1/2, each held on its own signal — the
    node-keyed hold identity ``(workflow_id, node_key, signal_name,
    hold_epoch)`` admits the distinct names). Resolving the MIDDLE
    sibling's hold must resume the HOLD'S own NODE — the row whose
    ``metadata->>'hold'`` IS the resolved hold's id (the stamp
    register_hold writes; the map_index-addressed fix's semantic) — and
    must leave the other siblings' held representations intact. The
    siblings are inserted in order so the arbitrary first-match wake
    lands on sibling 0: the red is deterministic."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    hold_ids: list[JobId] = []
    node_by_hold: dict[str, str] = {}
    for i in range(3):
        hold_id = new_uuid()
        node_id = new_uuid()
        hold_ids.append(JobId(hold_id))
        node_by_hold[str(hold_id)] = str(node_id)
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, step_key, deps_pending, map_index, metadata, fairness_key) "
            "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', "
            "'work.item', 0, $2, $3::jsonb, $4)",
            node_id,
            i,
            json.dumps(
                {
                    "flow_id": str(flow_id),
                    "hold": str(hold_id),
                    "held_signal": f"sig-{i}",
                }
            ),
            str(flow_id),
        )
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_signals (id, workflow_id, node_key, '
            "signal_name, hold_epoch, call_id, payload_schema, status) "
            "VALUES ($1, $2, 'work.item', $3, 0, $4, $5::jsonb, 'held')",
            hold_id,
            flow_id,
            f"sig-{i}",
            f"call-{i}",
            json.dumps(_E2_HOLD_SCHEMA),
        )
    # sibling 1's hold answered first.
    result = await deliver_payload(
        wf_pool,
        schema=wf_schema,
        workflow_id=flow_id,
        hold_id=hold_ids[1],
        payload={"verdict": "approve"},
        payload_json=json.dumps({"verdict": "approve"}),
    )
    assert result.status == "delivered", (
        f"the staging must hold: the middle hold's delivery was {result.status!r} "
        f"({result.reason!r}) — the defect is the WAKE leg, not the CAS"
    )
    rows = await wf_conn.fetch(
        f"SELECT id, map_index, metadata ? 'hold' AS still_held FROM \"{wf_schema}\".jobs "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'work.item' ORDER BY map_index",
        flow_id,
    )
    resumed = {str(r["id"]) for r in rows if not r["still_held"]}
    own_node = node_by_hold[str(hold_ids[1])]
    assert resumed == {own_node}, (
        "The middle-out resolve woke the WRONG sibling — the wake matches "
        f"step_key + flow + hold-marker with no map_index/ORDER BY leg. The "
        f"resolved hold {str(hold_ids[1])[:12]}… owns node {own_node[:12]}… "
        f"(map_index=1); the resumed set is "
        f"{sorted(n[:12] for n in resumed)} — the answered sibling's node stays "
        "held (its delivered payload unconsumable by its own wait site) while "
        "a sibling that was never answered re-runs"
    )
    still_held_count = sum(1 for r in rows if r["still_held"])
    assert still_held_count == 2, (
        f"Exactly the two UNANSWERED siblings stay held; observed "
        f"{still_held_count} — the resolve's wake disturbed more than its own node"
    )
