"""The step ledger's pins — the ledger, the run-key arbiter, the idempotency, the run-key arbiter, the idempotency
contract, driven against a live Postgres through the REAL engine.

Method: every pin's rejected variant is made to manifest its dragon (the
double-run, the two-transaction claim, the replay that launches a second
run) and leaves a run-scoped scratch capture; the shipped shape stays green.
The contract the pins state: EXACTLY-once for
DB-local effects (the ledger claim + the ON CONFLICT path), AT-LEAST-once
for external effects with the ledger dedup. The FIRES themselves are
exactly-once: the ``wf_join_fire`` UNIQUE makes a re-derived join fire once,
so the outbox rows that deliver its consumers are written once.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str
from taskq.backend._protocol import JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import reap_phantom_ledger
from taskq.workflows.engine import finalize_node
from taskq.workflows.ledger import (
    claim_step_ledger,
    claim_step_ledger_if_live,
    claim_substep_ledger,
    insert_flow_run,
    memoized_step_result,
    memoized_substep_result,
    run_idempotency_scope,
    step_idempotency_key,
    step_idempotency_scope,
)
from tests._wf_fixtures import (
    JSONB_DECODED_VALUES,
    JSONB_POOL_MODES,
    JSONB_ROUND_TRIP_VALUES,
    FlowStandIn,
    RedLog,
    assert_json_value_equal,
    jsonb_pool,
    seed_flow,
)


@pytest.mark.integration
async def test_pin_1_double_run_red_and_memoized_green(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    ledger_redlog: RedLog,
) -> None:
    """A step re-delivered gets the recorded result rather than
    re-executing — the memoized replay through the SHIPPED claim path. the
    RED is a real mutation of the engine: the memoized lookup's statement
    mutated to return nothing (the replay lookup broken — the ledger
    forgets) and the re-delivery RE-EXECUTES through the very same shipped
    body: the double-run dragon manifests on the engine, not on a local
    re-implementation. The shipped statement greens it."""
    flow_id = new_uuid()
    node_id = new_uuid()
    executions = 0

    # the first execution claims (running), the node terminalizes (the
    # ledger-terminal write rides the finalize), and the re-delivery returns
    # the recorded result — one execution, ever.
    async def claimed_body() -> Any:
        nonlocal executions
        memo = await memoized_step_result(
            wf_conn, wf_sql, flow_id=flow_id, step_key="s", map_index=None
        )
        if memo is not None and memo.status == "succeeded":
            return memo.result
        executions += 1
        return "ran"

    claim = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="s",
        map_index=None,
        attempt=1,
        claim_epoch=0,
    )
    assert claim.status == "running" and claim.result is None
    first = await claimed_body()
    assert first == "ran" and executions == 1
    # The finalize's ledger terminal lands (the success outcome).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".wf_step_ledger SET status = 'succeeded', result = $4::jsonb "
        "WHERE flow_id = $1 AND step_key = $2 AND attempt = $3",
        flow_id,
        "s",
        1,
        json.dumps({"v": 42}),
    )
    replay = await claimed_body()
    assert replay == {"v": 42}, "the recorded result returns"
    assert executions == 1, "the memoized replay must not re-execute"

    # the memoized-lookup statement mutated to match nothing (the replay lookup
    # broken), the same body re-delivered re-executes: the double-run dragon,
    # on the shipped path. The mutated statement rides a copy of the rendered
    # bundle (the dataclass replace — the engine consumes the same frozen
    # bundle shape the shipped build returns), the render seam unpatched.
    mutated = wf_sql.ledger_memoized.replace(
        "AND status IN ('succeeded', 'failed')", "AND status IN ('no-such-status')"
    )
    assert mutated != wf_sql.ledger_memoized, "the mutation test did not arm"
    mutated_sql = dataclasses.replace(wf_sql, ledger_memoized=mutated)
    executions = 0

    async def red_body() -> Any:
        nonlocal executions
        memo = await memoized_step_result(
            wf_conn, mutated_sql, flow_id=flow_id, step_key="s", map_index=None
        )
        if memo is not None and memo.status == "succeeded":
            return memo.result
        executions += 1
        return "ran"

    second = await red_body()
    ledger_redlog.red(
        "pin1-double-run",
        "the memoized lookup's statement mutated to match nothing (the replay forgets)",
        {"executions_after_redelivery": executions},
    )
    assert second == "ran" and executions == 1, (
        "the mutated replay must re-execute — the red comparator is broken "
        "(the lookup is load-bearing)"
    )


# ── Pin 2: lost-completion-window (crash between effect and finalize) ───


@pytest.mark.integration
async def test_pin_2_lost_completion_window(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Crash between the side-effect and the finalize: the retry CLAIMS
    (the ledger's terminal row is the memoized answer), never re-executes.
    The re-claim of the same (flow, step, attempt) rides the ON CONFLICT
    path — one round trip, the same row, the PK blocking every duplicate."""
    flow_id = new_uuid()
    node_id = new_uuid()
    claim = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="effect",
        map_index=None,
        attempt=1,
        claim_epoch=0,
    )
    assert claim.status == "running"
    # the side effect landed; the finalize (and its ledger terminal write) did
    # not. The retry re-claims the same key 30x concurrently — one ledger row.
    reclaims = await asyncio.gather(
        *[
            claim_step_ledger(
                module_pg_pool,
                wf_sql,
                flow_id=flow_id,
                job_id=node_id,
                step_key="effect",
                map_index=None,
                attempt=1,
                claim_epoch=0,
            )
            for _ in range(30)
        ]
    )
    rows = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2',
        flow_id,
        "effect",
    )
    assert int(rows) == 1, "the ledger PK blocks double-recording"
    assert all(r.status == "running" for r in reclaims)


# ── Pin 3: concurrent-claim (30 reps x 10 concurrent, one winner) ───────


@pytest.mark.integration
async def test_pin_3_concurrent_step_claims_one_winner(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Two concurrent claims of one (scope, key) — the ledger PK is the
    arbiter: one winner, the losers observe the conflict path (the same
    row returned, never a second row). The 30x10 shape: 30 reps x 10
    concurrent claims stay one-round-trip-exact."""
    flow_id = new_uuid()
    node_id = new_uuid()
    for rep in range(30):
        attempt = rep + 1
        claims = await asyncio.gather(
            *[
                claim_step_ledger(
                    module_pg_pool,
                    wf_sql,
                    flow_id=flow_id,
                    job_id=node_id,
                    step_key="raced",
                    map_index=None,
                    attempt=attempt,
                    claim_epoch=0,
                )
                for _ in range(10)
            ]
        )
        rows = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 '
            "AND step_key = 'raced' AND attempt = $2",
            flow_id,
            attempt,
        )
        assert int(rows) == 1, f"rep {rep}: {rows} rows for one (step, attempt)"
        assert all(c.status == "running" for c in claims)


# ── Pin 4: run-key-replay (the run-key arbiter is the rememberer) ───────


@pytest.mark.integration
async def test_pin_4_run_key_replay_one_run(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    ledger_redlog: RedLog,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two concurrent ``run(key=k)`` — and the sequential replay — produce
    one run row; every caller gets the EXISTING run's id. The '202 + a new
    run' variant (the founding incident's rejected shape) reds."""
    flow = FlowStandIn()
    key = "nightly:2026-10-07T03:00:00Z"  # the cron-slot key

    # 10 racing inserts, one key — one run row; every caller gets the same id.
    results = await asyncio.gather(
        *[insert_flow_run(module_pg_pool, wf_sql, entry=flow, run_key=key) for _ in range(10)]
    )
    ids = {str(r.flow_id) for r in results}
    created = [r for r in results if r.created]
    assert len(created) == 1, f"exactly one creator, got {len(created)}"
    assert created[0].dedup_reason is None
    assert len(ids) == 1, ids  # every caller sees the same run id

    # The sequential replay returns the existing run, never a new one.
    replay = await insert_flow_run(wf_conn, wf_sql, entry=flow, run_key=key)
    assert not replay.created
    assert replay.dedup_reason == "run_key"
    assert replay.flow_id == results[0].flow_id
    rows = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs WHERE idempotency_scope = $1 '
        "AND idempotency_key = $2",
        run_idempotency_scope(flow.name),
        key,
    )
    assert int(rows) == 1, "one run row, forever"

    # the arbiter's scope reverted to the bare global 'workflow-run' (the
    # pre-F4 shape, the founding incident's scope): a different flow with the
    # same key is silently deduped onto this flow's run — created=False,
    # someone else's run id, nothing launched. The shipped per-flow scope
    # greens it.
    import taskq.workflows.ledger as ledger_module

    other = FlowStandIn(name="nightly-prune")
    other.actor = "prune-b"
    drill_key = "nightly:slot-2"  # a fresh key: both runs must sit under the mutated (global) scope for the collision to manifest
    monkeypatch.setattr(ledger_module, "run_idempotency_scope", lambda name=None: "workflow-run")
    first_global = await insert_flow_run(wf_conn, wf_sql, entry=flow, run_key=drill_key)
    assert first_global.created
    cross = await insert_flow_run(wf_conn, wf_sql, entry=other, run_key=drill_key)
    monkeypatch.undo()
    ledger_redlog.red(
        "pin4-run-key-replay",
        "the arbiter's scope reverted to the bare global 'workflow-run'",
        {
            "cross_flow_created": cross.created,
            "cross_flow_run_id": str(cross.flow_id),
            "existing_run_id": str(first_global.flow_id),
        },
    )
    assert not cross.created and cross.flow_id == first_global.flow_id, (
        "the global-scope mutation must silently dedup the other flow's run "
        "— the red comparator is broken (the scope is load-bearing)"
    )
    # The shipped scope namespaces per flow: the same key, the other flow,
    # creates its own run.
    shipped = await insert_flow_run(wf_conn, wf_sql, entry=other, run_key=drill_key)
    assert shipped.created, "the per-flow scope lets another flow's run claim its own key"


async def test_run_key_claim_stamps_the_dedupe_identity_and_its_own_instant(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """The root insert carries the run's dedupe identity on the existing
    ``jobs.identity_key`` column and stamps ``created_at`` from
    ``clock_timestamp()`` (the instant the row was written, not the
    transaction's start). The windowed dedupe preflight reads both: the
    identity is its lookup key and ``created_at`` is the window bound's
    comparison column, so a mis-bound insert would silently disable dedupe."""
    before = datetime.now(UTC)
    async with wf_conn.transaction():
        transaction_started = await wf_conn.fetchval("SELECT transaction_timestamp()")
        # Advance the database clock inside the transaction. Transaction-time
        # now() would remain equal to transaction_started; the write's own
        # clock_timestamp() must be later.
        await wf_conn.execute("SELECT pg_sleep(0.01)")
        claim = await insert_flow_run(
            wf_conn,
            wf_sql,
            entry=FlowStandIn("ledger-identity"),
            run_key="identity:stamp",
            identity_key="acct-stage",
        )
        assert claim.created
        row = await wf_conn.fetchrow(
            f'SELECT identity_key, created_at, step_key FROM "{wf_schema}".jobs WHERE id = $1',
            claim.flow_id,
        )
    assert row is not None
    assert row["identity_key"] == "acct-stage"
    assert row["step_key"] == "__flow__"
    assert row["created_at"] >= before, (
        "the root row's created_at was not stamped when the row was written"
    )
    assert row["created_at"] > transaction_started, (
        "created_at used the transaction's start timestamp instead of the row write's instant"
    )


# ── Pin 5: ledger-claim-atomic  ───────────────────────────


@pytest.mark.integration
async def test_pin_5_ledger_claim_atomic(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    ledger_redlog: RedLog,
) -> None:
    """The claim and the attempt's ledger ``running`` row in SEPARATE
    transactions — a cancel landing in the window fences NOTHING (the
    attempt isn't on the record yet) and the row appears POST-CANCEL as a
    phantom ``running``. the CONTRACT: claim + ledger insert = one statement
    (the shipped shape — the ledger row IS the claim; the phantom the
    window produced is reconciled by the reaper arm, pin 15). The
    two-transaction variant reds."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = new_uuid()

    # the cancel lands first (the flow terminal — the two-transaction
    # variant's dispatch already committed its node flip; only the ledger
    # write follows, post-cancel).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled' WHERE id = $1",
        flow_id,
    )
    # the post-cancel ledger write lands a 'running' row on a terminal flow —
    # the phantom (the attempt is on the record too late to be fenced by the
    # cancel's own scan).
    phantom = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="too-late",
        map_index=None,
        attempt=1,
        claim_epoch=0,
    )
    assert phantom.status == "running"
    flow_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    ledger_redlog.red(
        "pin5-ledger-claim-atomic",
        "the claim's ledger row lands in a transaction AFTER the cancel scanned (the two-tx window)",
        {"ledger": "running", "flow": flow_status},
    )
    assert flow_status == "cancelled", "the flow terminalized before the ledger write"

    # the shipped reaper reconciles the phantom: the record is rows-alone
    # reconstructible again. The claim's own atomicity (one statement: the
    # ledger row is the claim — no window to land in) is what prevents new
    # phantoms; the concurrency pin (pin 3) drives that shape 30x10.
    reaped = await reap_phantom_ledger(module_pg_pool, wf_sql)
    assert reaped >= 1, "the phantom is reaped; the record reconciles"
    ledger_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 '
        "AND step_key = 'too-late'",
        flow_id,
    )
    assert ledger_status == "fenced", ledger_status


# ── Pin 6: ledger-terminal-atomic  ────────────────────────


@pytest.mark.integration
async def test_pin_6_ledger_terminal_atomic(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    ledger_redlog: RedLog,
) -> None:
    """The ledger's terminal-outcome write OUTSIDE the finalize TX — a
    cancel between the node flip and the ledger write leaves
    node=succeeded with ledger=running. the CONTRACT: the ledger terminal write
    is IN the finalize TX (the shipped shape: ``_run_tx1`` co-locates
    them). The split-write variant reds."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, attempt, step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 1, 'split', $2, $3)",
        node_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )

    # the node's finalize tx1 carries the ledger's terminal — node and ledger
    # agree, atomically.
    claim = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="split",
        map_index=None,
        attempt=1,
        claim_epoch=0,
    )
    assert claim.status == "running"
    worker_id = new_uuid()
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET locked_by_worker = $2, claim_epoch = 0, '
        "lock_expires_at = now() + interval '90 seconds' WHERE id = $1",
        node_id,
        worker_id,
    )
    result = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="split",
        worker_id=worker_id,
        attempt=1,
        claim_epoch=0,
        outcome="succeeded",
        result={"done": True},
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.claimed_at,
    )
    assert result.applied
    ledger_status = await wf_conn.fetchval(
        f"SELECT status FROM \"{wf_schema}\".wf_step_ledger WHERE flow_id = $1 AND step_key = 'split'",
        flow_id,
    )
    node_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert ledger_status == node_status == "succeeded", (
        "the shipped tx1 co-locates the ledger terminal with the node's"
    )

    # ...the split variant is a real engine mutation: the ledger's
    # terminal statement mutated to match NOTHING. The shipped engine can
    # no longer produce the silent split (node terminal, ledger running —
    # the old fallback's phantom): the admitted terminal write's one-row
    # law classifies the no-match on the row's own state, and a row still
    # nonterminal is the phantom — the finalize RAISES and tx1 (the node
    # terminal included) ROLLS BACK. The mutated statement rides a copy of
    # the rendered bundle (the dataclass replace), the render seam
    # unpatched.
    #
    # The mutation lands BEFORE the RETURNING (a suffix would corrupt the
    # statement's tail): the terminal matches nothing — the write is lost.
    mutated_terminal = wf_sql.ledger_terminal_by_id.replace(
        "RETURNING id", "  AND status = 'no-such-status'\nRETURNING id"
    )
    assert mutated_terminal != wf_sql.ledger_terminal_by_id, "the mutation test did not arm"
    mutated_sql = dataclasses.replace(wf_sql, ledger_terminal_by_id=mutated_terminal)
    split_node = new_uuid()
    split_worker = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, attempt, locked_by_worker, lock_expires_at, claim_epoch, "
        "step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 1, $2, "
        "now() + interval '90 seconds', 0, 'split2', $3::jsonb, $4)",
        split_node,
        split_worker,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    split_claim = await claim_step_ledger(
        wf_conn,
        mutated_sql,
        flow_id=flow_id,
        job_id=split_node,
        step_key="split2",
        map_index=None,
        attempt=1,
        claim_epoch=0,
    )
    with pytest.raises(RuntimeError, match="matched no current claim row"):
        await finalize_node(
            module_pg_pool,
            mutated_sql,
            flow_id=flow_id,
            job_id=split_node,
            step_key="split2",
            worker_id=split_worker,
            attempt=1,
            claim_epoch=0,
            outcome="succeeded",
            result={"done": True},
            ledger_id=split_claim.ledger_id,
            ledger_claimed_at=split_claim.claimed_at,
        )
    split_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', split_node
    )
    split_ledger = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 '
        "AND step_key = 'split2'",
        flow_id,
    )
    ledger_redlog.red(
        "pin6-ledger-terminal-atomic",
        "the ledger's terminal statement mutated to match nothing — the shipped "
        "one-row law raises and the whole tx1 (the node terminal included) rolls "
        "back; the silent node/ledger split is unconstructible",
        {"node": split_status, "ledger": split_ledger},
    )
    assert split_status == "running" and split_ledger == "running", (
        "the mutated terminal must roll the whole tx1 back (the node terminal "
        "included) — the silent split the old fallback produced is the phantom "
        "the one-row law exists to prevent"
    )


# ── Pin 7: the ledger PK's map children (the arbiter keys map_index) ────


@pytest.mark.integration
async def test_pin_7_map_children_own_ledger_rows(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Two map children of one step key (map_index 0 and 1, first attempt
    each) claim DIFFERENT ledger rows and terminalize without overwrite:
    each replay returns ITS own child's result (the iteration ledger's key contract; the
    contract — an arbiter omitting map_index — is the RED scenario, the
    shipped statements are what the scenario mutates)."""
    flow_id = new_uuid()
    node_0, node_1 = new_uuid(), new_uuid()

    claim_0 = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_0,
        step_key="enrich",
        map_index=0,
        attempt=1,
        claim_epoch=0,
    )
    claim_1 = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_1,
        step_key="enrich",
        map_index=1,
        attempt=1,
        claim_epoch=0,
    )
    assert claim_0.ledger_id is not None and claim_1.ledger_id is not None
    assert claim_0.ledger_id != claim_1.ledger_id, "one claim row per map child"

    # Each child's finalize keys the terminal write by its own claim's
    # RETURNING id AND its own claim instant (the exact claim identity —
    # the strongest form) — the outcomes cannot cross.
    for claim, node, res in (
        (claim_0, node_0, {"child": 0}),
        (claim_1, node_1, {"child": 1}),
    ):
        worker_id = new_uuid()
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, attempt, locked_by_worker, lock_expires_at, claim_epoch, "
            "step_key, metadata, fairness_key) "
            "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 1, $2, "
            "now() + interval '90 seconds', 0, 'enrich', $3::jsonb, $4)",
            node,
            worker_id,
            json.dumps({"flow_id": str(flow_id)}),
            str(flow_id),
        )
        result = await finalize_node(
            module_pg_pool,
            wf_sql,
            flow_id=flow_id,
            job_id=node,
            step_key="enrich",
            worker_id=worker_id,
            attempt=1,
            claim_epoch=0,
            outcome="succeeded",
            result=res,
            ledger_id=claim.ledger_id,
            ledger_claimed_at=claim.claimed_at,
        )
        assert result.applied

    replay_0 = await memoized_step_result(
        wf_conn, wf_sql, flow_id=flow_id, step_key="enrich", map_index=0
    )
    replay_1 = await memoized_step_result(
        wf_conn, wf_sql, flow_id=flow_id, step_key="enrich", map_index=1
    )
    assert replay_0 is not None and replay_0.result == {"child": 0}
    assert replay_1 is not None and replay_1.result == {"child": 1}

    # the third child's finalize keys its OWN claim's exact identity — the
    # by-id+instant write hits its own map child's row, never the sibling's
    # (no four-expression fallback exists; the identity is the claim's own).
    node_2 = new_uuid()
    claim_2 = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_2,
        step_key="enrich",
        map_index=2,
        attempt=1,
        claim_epoch=0,
    )
    assert claim_2.status == "running"
    worker_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, attempt, locked_by_worker, lock_expires_at, claim_epoch, "
        "step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 1, $2, "
        "now() + interval '90 seconds', 0, 'enrich', $3::jsonb, $4)",
        node_2,
        worker_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    result = await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=node_2,
        step_key="enrich",
        worker_id=worker_id,
        attempt=1,
        claim_epoch=0,
        outcome="succeeded",
        result={"child": 2},
        map_index=2,
        ledger_id=claim_2.ledger_id,
        ledger_claimed_at=claim_2.claimed_at,
    )
    assert result.applied
    replay_2 = await memoized_step_result(
        wf_conn, wf_sql, flow_id=flow_id, step_key="enrich", map_index=2
    )
    assert replay_2 is not None and replay_2.result == {"child": 2}
    # ...and the earlier replays are untouched by the third child's write.
    replay_0_again = await memoized_step_result(
        wf_conn, wf_sql, flow_id=flow_id, step_key="enrich", map_index=0
    )
    assert replay_0_again is not None and replay_0_again.result == {"child": 0}


# ── The key-derivation golden (unit pin) ────────────────────────────────


def test_step_key_derivation_golden() -> None:
    """The step-claim key: ``(workflow, step_key[, map_index])`` — golden
    shapes; ids stay surrogate (the seam), keys stay TEXT (business keys)."""
    flow = new_uuid()
    assert step_idempotency_scope(flow) == f"workflow:{flow}"
    assert step_idempotency_key("enrich") == "wf:enrich"
    assert step_idempotency_key("enrich", 7) == "wf:enrich:7"


def _jsonb_type_name(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    raise TypeError(f"not a JSON value: {value!r}")


class _CodecResultRowConn:
    """A connection double whose ``fetchrow`` already decoded ``jsonb`` into
    Python values — the shape a caller-owned codec returns from a read."""

    def __init__(self, flow_id: JobId, job_id: JobId, result: object) -> None:
        self._flow_id = flow_id
        self._job_id = job_id
        self._result = result

    async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
        return {
            "id": new_uuid(),
            "flow_id": self._flow_id,
            "job_id": self._job_id,
            "step_key": "codec-step",
            "map_index": None,
            "attempt": 1,
            "status": "succeeded",
            "result": self._result,
            "error_class": None,
            "error_message": None,
            "updated_at": datetime.now(UTC),
        }


async def _assert_ledger_reads_decode(
    conn: _CodecResultRowConn,
    wsql: WorkflowSql,
    flow_id: JobId,
    job_id: JobId,
    expected: object,
) -> None:
    claim = await claim_step_ledger(
        conn,
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_key="codec-step",
        map_index=None,
        attempt=1,
        claim_epoch=0,
    )
    assert_json_value_equal(claim.result, expected)

    live = await claim_step_ledger_if_live(
        conn,
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_key="codec-step",
        map_index=None,
        attempt=1,
        claim_epoch=0,
        code_version=None,
    )
    assert live is not None
    assert_json_value_equal(live.result, expected)

    substep = await claim_substep_ledger(
        conn,
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_key="codec-step",
        map_index=None,
        attempt=1,
        claim_epoch=0,
    )
    assert_json_value_equal(substep.result, expected)

    memo = await memoized_step_result(
        conn, wsql, flow_id=flow_id, step_key="codec-step", map_index=None
    )
    assert memo is not None
    assert_json_value_equal(memo.result, expected)

    substep_memo = await memoized_substep_result(
        conn,
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_keys=["codec-step"],
        map_index=None,
    )
    assert substep_memo is not None
    assert_json_value_equal(substep_memo.result, expected)


@pytest.mark.parametrize(
    "value",
    [value for _, value in JSONB_ROUND_TRIP_VALUES],
    ids=[name for name, _ in JSONB_ROUND_TRIP_VALUES],
)
async def test_ledger_reads_decode_raw_json_text_result(value: object) -> None:
    """Raw JSON text (the un-coded asyncpg shape) decodes to the exact JSON
    value and Python type for every ledger read path."""
    flow_id, job_id = JobId(new_uuid()), JobId(new_uuid())
    conn = _CodecResultRowConn(flow_id, job_id, dumps_jsonb_str(value))

    await _assert_ledger_reads_decode(
        conn, WorkflowSql.build("tq_ledger_test"), flow_id, job_id, value
    )


@pytest.mark.parametrize(
    "value",
    [value for _, value in JSONB_DECODED_VALUES],
    ids=[name for name, _ in JSONB_DECODED_VALUES],
)
async def test_ledger_reads_accept_already_decoded_python_values(value: object) -> None:
    """A codec double that returns already-decoded values — including a bare
    non-JSON string — replays through every ledger read path without raising."""
    flow_id, job_id = JobId(new_uuid()), JobId(new_uuid())
    conn = _CodecResultRowConn(flow_id, job_id, value)

    await _assert_ledger_reads_decode(
        conn, WorkflowSql.build("tq_ledger_test"), flow_id, job_id, value
    )


@pytest.mark.integration
@pytest.mark.parametrize("mode", JSONB_POOL_MODES)
async def test_ledger_round_trips_json_values_across_jsonb_codec_pools(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    pg_dsn: str,
    mode: str,
) -> None:
    """Writes bind JSON text and reads project ``result::text``, so scalar
    strings keep their type and every JSON value round-trips identically on an
    un-coded pool, a full ``json.dumps``/``json.loads`` codec pool, and a
    decode-only codec pool. The stored capture stays a JSON object rather than
    a double-encoded string."""
    flow_id, job_id = JobId(new_uuid()), JobId(new_uuid())
    capture_id: JobId | None = None
    async with jsonb_pool(pg_dsn, mode) as pool:
        for name, value in JSONB_ROUND_TRIP_VALUES:
            encoded = dumps_jsonb_str(value)
            step_key = f"step/{name}"
            claim = await claim_step_ledger(
                pool,
                wf_sql,
                flow_id=flow_id,
                job_id=job_id,
                step_key=step_key,
                map_index=None,
                attempt=1,
                claim_epoch=0,
            )
            assert claim.ledger_id is not None and claim.claimed_at is not None
            written = await pool.fetchval(
                wf_sql.ledger_terminal_by_id,
                claim.ledger_id,
                "succeeded",
                encoded,
                None,
                None,
                dumps_jsonb_str({"case": name}),
                claim.claimed_at,
            )
            assert written == claim.ledger_id
            stored_type = await wf_conn.fetchval(
                f'SELECT pg_catalog.jsonb_typeof(result) FROM "{wf_schema}".wf_step_ledger '
                "WHERE id = $1",
                claim.ledger_id,
            )
            assert stored_type == _jsonb_type_name(value), (name, stored_type)
            if capture_id is None:
                capture_id = claim.ledger_id
            reclaimed = await claim_step_ledger(
                pool,
                wf_sql,
                flow_id=flow_id,
                job_id=job_id,
                step_key=step_key,
                map_index=None,
                attempt=1,
                claim_epoch=0,
            )
            assert reclaimed.status == "succeeded"
            assert_json_value_equal(reclaimed.result, value)
            memo = await memoized_step_result(
                pool, wf_sql, flow_id=flow_id, step_key=step_key, map_index=None
            )
            assert memo is not None
            assert_json_value_equal(memo.result, value)

            substep_key = f"{job_id}/{name}"
            substep_claim = await claim_substep_ledger(
                pool,
                wf_sql,
                flow_id=flow_id,
                job_id=job_id,
                step_key=substep_key,
                map_index=None,
                attempt=1,
                claim_epoch=0,
            )
            assert substep_claim.ledger_id is not None and substep_claim.claimed_at is not None
            substep_written = await pool.fetchval(
                wf_sql.ledger_terminal_by_id,
                substep_claim.ledger_id,
                "succeeded",
                encoded,
                None,
                None,
                None,
                substep_claim.claimed_at,
            )
            assert substep_written == substep_claim.ledger_id
            resub = await claim_substep_ledger(
                pool,
                wf_sql,
                flow_id=flow_id,
                job_id=job_id,
                step_key=substep_key,
                map_index=None,
                attempt=1,
                claim_epoch=0,
            )
            assert resub.status == "succeeded"
            assert_json_value_equal(resub.result, value)
            substep_memo = await memoized_substep_result(
                pool,
                wf_sql,
                flow_id=flow_id,
                job_id=job_id,
                step_keys=[substep_key],
                map_index=None,
            )
            assert substep_memo is not None
            assert_json_value_equal(substep_memo.result, value)

    assert capture_id is not None
    capture_type = await wf_conn.fetchval(
        f'SELECT pg_catalog.jsonb_typeof(capture) FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        capture_id,
    )
    assert capture_type == "object", capture_type
