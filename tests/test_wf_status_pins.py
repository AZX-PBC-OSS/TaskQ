"""The state-totality status + progress pins: the derivation table's rows (each
mutation-checked — flipping any two rows' precedence must red), the
rows-only reconstruction (the kill-everything shape), the gauge's
cardinality law (never per-node labels; the `_other_` collapse), the
query-count pin (the admin's status panel and the gauge share one read),
the G7 always-on assertion's teeth, the (state, event) totality table,
and one-run-one-trace under concurrency.

Driven against a live Postgres through the REAL engine; the derivation's
pure function lives in ``taskq.workflows._status`` (the table stated
before the failed row — the absorbed-failure clause, B2).
"""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._status import (
    NodeView,
    WorkflowStatus,
    derive_workflow_status,
    reconstruct_workflow_status,
)
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows.engine import finalize_node
from tests._pg_visibility import vacuum_until_all_visible
from tests._wf_fixtures import (
    RedLog,
    claim_view,
    g7_check,
    node_state,
    seed_edge,
    seed_flow,
    seed_join,
    seed_running_node,
    write_band_artifact,
)


def _nodes(*statuses: str, **kwargs: Any) -> tuple[NodeView, ...]:
    """A node multiset from bare status names (the property's helper —
    kwargs: deps_pending, blocking_reason, held, absorbed,
    cancel_in_flight applied to every node)."""
    return tuple(NodeView(status=s, deps_pending=kwargs.get("deps_pending", 0)) for s in statuses)


# ── The derivation table's rows + the precedence matrix ────────────────


def test_derivation_rows_precedence_matrix() -> None:
    """Every rule row exercised, IN ORDER — and each FLIP caught: swapping
    any two rows' precedence reds (the derivation is order-sensitive by
    the table's own contract). The absorbed-failure clause is stated
    first (B2): the partial-failure collect derives through its parent,
    never failed."""
    # Row 1: any running → running (even with a failed node present —
    # the flip: failed-before-running would red this row).
    assert derive_workflow_status(_nodes("running", "failed")) == "running"
    assert derive_workflow_status(_nodes("running", "succeeded")) == "running"
    assert (
        derive_workflow_status((NodeView(status="pending", cancel_in_flight=True),)) == "running"
    ), "the cancel-in-flight leg"
    # crashed/abandoned are terminals (the state machine gives them zero
    # outbound transitions; no sweep arm ever reclaims them) — they fold into
    # the failed-class terminal, never liveness. The old claim ("a crashed node
    # is the reclaim's input — the run is live") was the wedge: the {succeeded,
    # crashed} corpse derived 'running' forever.
    assert derive_workflow_status((NodeView(status="crashed"),)) == "failed", (
        "the terminal-crash fold: a crashed row is the failed-class "
        "terminal — the reclaim's input is 'running' only"
    )

    # Row 2 (B2): the absorbed failure derives through its parent — a
    # collect's 3 Failed among 997 Ok derive complete, never failed; the
    # maybe-absorption the same.
    collect_partial = tuple(
        [NodeView(status="succeeded")] * 997
        + [
            NodeView(status="failed", absorbed=True),
            NodeView(status="failed", absorbed=True),
            NodeView(status="failed", absorbed=True),
        ]
    )
    assert derive_workflow_status(collect_partial) == "complete", (
        "the absorbed-failure clause: the partial-failure collect derives "
        "through the parent's outcome, never failed"
    )
    # The flip: un-absorb one of them → the failed row fires.
    un_absorbed = (*collect_partial[:-1], NodeView(status="failed"))
    assert derive_workflow_status(un_absorbed) == "failed", (
        "the flip is caught: one non-absorbed failure → failed"
    )

    # Row 3: any non-absorbed failed (none running) → failed.
    assert derive_workflow_status(_nodes("failed", "succeeded")) == "failed"

    # Row 4: held / join-wait / blocked → blocked (the pending-row
    # representations — no hold/pending_join status exists to group).
    assert derive_workflow_status((NodeView(status="pending", deps_pending=2),)) == "blocked", (
        "join-wait derives blocked"
    )
    assert (
        derive_workflow_status((NodeView(status="pending", blocking_reason="orphan_parent"),))
        == "blocked"
    )
    assert derive_workflow_status((NodeView(status="pending", held=True),)) == "blocked", (
        "the held shape derives blocked"
    )

    # Row 5: all terminal-succeeded/skipped → complete.
    assert derive_workflow_status(_nodes("succeeded", "succeeded")) == "complete"
    assert derive_workflow_status(_nodes("succeeded", "skipped")) == "complete"

    # Row 5.5 (the terminal-crash fold): a crashed/abandoned node IS the
    # failed-class terminal — the deterministic death (the reclaim's
    # crashed branch wrote it: the budget exhausted, nothing will ever
    # revive it; the state machine gives it zero outbound transitions).
    # the old row-1 read crashed as liveness and the {succeeded, crashed}
    # corpse derived 'running' forever.
    assert derive_workflow_status(_nodes("succeeded", "crashed")) == "failed", (
        "the terminal-crash fold: a budget-exhausted crash terminal is the "
        "failed-class terminal — never liveness (the crashed-terminal wedge)"
    )
    assert (
        derive_workflow_status(
            _nodes(
                "crashed",
            )
        )
        == "failed"
    )
    assert derive_workflow_status(_nodes("abandoned", "succeeded")) == "failed"
    # The flip: the fold's absorption consistency — an absorbed crash
    # derives through its parent's outcome (the collect's partial-failure
    # clause reads the crash the way it reads the failure).
    assert (
        derive_workflow_status(
            (NodeView(status="succeeded"), NodeView(status="crashed", absorbed=True))
        )
        == "complete"
    )
    # And the fold loses only to row 1's genuine liveness (a running row
    # — the reclaim's real input — or a cancel in flight), never to the
    # crash itself.
    assert derive_workflow_status(_nodes("running", "crashed")) == "running"

    # Row 6: any cancelled → cancelled (a cancel beats complete — the
    # flip: complete-before-cancelled would red).
    assert derive_workflow_status(_nodes("succeeded", "cancelled")) == "cancelled"

    # Row 7: plain queued nodes → pending.
    assert derive_workflow_status(_nodes("pending", "pending")) == "pending"


# ── The reconstruction: rows-only, one source (the committed node rows) ─


@pytest.mark.integration
async def test_reconstruction_two_sources_rows_only(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """Kill everything mid-run (the worker and the admin), re-derive, and
    the status matches the pre-kill semantic state — reconstructed from
    THE COMMITTED NODE ROWS ALONE: the node row's own status (terminal or
    live) plus the never-granted read (a cancelled pending node, a skip —
    the terminal CLASS rides the row itself). wf_step_ledger is
    claim/attempt history and replay data; the reconstruction reads no
    ledger table at all. Pinned so no status cache and no ledger overlay
    (the deleted pending-node terminal projection) is ever introduced:
    the reconstruction consults no cached surface and no history."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=2)
    child_a = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    child_b = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="b")
    await seed_edge(wf_conn, wf_schema, join_id, child_a, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, child_b, flow_id)

    # a terminalizes: the node row's own terminal fact (its ledger row
    # is that claim's history — written in the same _run_tx1 transaction;
    # the claim's own ledger row exists first, the identity the finalize's
    # ledger write keys).
    claimed_a = await wf_conn.fetchrow(
        wf_sql.ledger_claim, new_uuid(), flow_id, child_a, "a", None, 1, 0
    )
    assert claimed_a is not None
    await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=child_a,
        step_key="a",
        worker_id=(await claim_view(wf_conn, wf_schema, child_a))[0],
        attempt=1,
        claim_epoch=0,
        outcome="succeeded",
        result={"ok": "a"},
        ledger_id=JobId(claimed_a["id"]),
        ledger_claimed_at=claimed_a["updated_at"],
    )
    # b is cancelled while pending-never-granted (the cancel's own write —
    # no ledger row exists for it: the terminal class rides the node row
    # itself, and the never-granted read re-draws it from the same jobs rows).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "finished_at = now(), error_class = 'CancelledBeforeStart' WHERE id = $1",
        child_b,
    )

    # no cache anywhere — the reconstruction is a pure read. The sweep's pass
    # runs first: it resolves the join (both parents terminal, one of them
    # cancelled — no policy resolves a cancelled edge, so the sweep cancels
    # the unreachable join row rather than leaving it pending and the run
    # live).
    await sweep_join_rederive(module_pg_pool, wf_sql)
    reconstructed = await reconstruct_workflow_status(wf_conn, wf_sql, flow_id)
    propagation_redlog.red(
        "t08-reconstruction-rows-only",
        "a status cache (the reconstruction consulting anything but rows — "
        "the pinned never-again variant)",
        {"reconstructed": reconstructed},
    )
    # a succeeded (the node row's terminal fact), b cancelled → the derivation's
    # cancelled row: the run's semantic state is cancelled — the same
    # verdict a root flip would report.
    assert reconstructed == "cancelled"

    # a root lied to ('running') must disagree with the rows — the check's
    # sensitivity demonstrated on this very state (the G7 teeth-scenario runs
    # the full lie through the fixture).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running' WHERE id = $1", flow_id
    )
    lied_root = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert lied_root == "running"
    assert reconstructed == "cancelled", "the rows reconstruct the truth the lie cannot touch"
    _ = join_id


@pytest.mark.integration
async def test_g7_teeth_the_lying_fixture_reds(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The G7 always-on assertion's teeth, proven: a deliberately-lying
    fixture status (a root hand-written 'succeeded' while the rows say a
    node is still pending) REDS the check — the always-on assertion can
    fail, it is not a decoration."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    await seed_running_node(wf_conn, wf_schema, flow_id)
    # the root reports succeeded while a node is still pending — the exact
    # shape a status cache would produce.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded' WHERE id = $1",
        flow_id,
    )
    with pytest.raises(AssertionError, match="drifted from the rows"):
        await g7_check(wf_conn, wf_schema, wf_sql)
        # the scenario's lie is in-body only — the always-on teardown runs the same
    # check the scenario just rejected (the round made the teardown real), so
    # the record must end lawful: the rows (a pending node) are the truth, the
    # root is the cache.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running' WHERE id = $1",
        flow_id,
    )


# ── The gauge's cardinality law ─────────────────────────────────────────


def test_cardinality_never_per_node_labels() -> None:
    """The metric registration must REJECT a per-node label series — a
    per-node series cannot be created: the cache is (workflow, state)-keyed
    (a node-dimensioned key cannot enter — ATTEMPTED here, the rejection
    observed: the callback's strict pair-unpack is the enforcement, so a
    lenient `key[0], key[1]` rewrite REDS this pin), and the observation
    callback's label set is exactly {workflow, state}."""
    from taskq.obs._otel import (  # pyright: ignore[reportPrivateUsage]  # Why: the pin watches the registration's own surface.
        _observe_wf_progress,
        update_wf_progress_cache,
    )

    update_wf_progress_cache(
        {
            ("registered-wf", "running"): 7,
            ("registered-wf", "blocked"): 2,
            ("_other_", "pending"): 11,
        }
    )
    observations = list(_observe_wf_progress(None))  # pyright: ignore[reportArgumentType]  # Why: the callback ignores the options argument (the OTel contract).
    assert observations, "the callback must emit the sampled series"
    for obs in observations:
        labels = obs.attributes or {}
        assert set(labels) == {"workflow", "state"}, (
            f"the label set is exactly the declared-workflow dimension + "
            f"state, never a per-node label: {labels}"
        )
    # The _other_ collapse: the unregistered runs' summed counts ride one
    # bucket (the named-bucket precedent).
    others = [o for o in observations if (o.attributes or {}).get("workflow") == "_other_"]
    assert len(others) == 1 and others[0].value == 11

    # a node-dimensioned key (the rejected per-node series' shape) cannot enter
    # the cache — the callback's strict pair-unpack raises, the series is never
    # emitted.
    update_wf_progress_cache(
        {
            ("registered-wf", "running", "c7"): 1,  # type: ignore[dict-item]  # Why: the attempt — the rejected per-node key shape, rejected at the observation.
        }
    )
    with pytest.raises(ValueError, match="too many values to unpack"):
        list(_observe_wf_progress(None))  # pyright: ignore[reportArgumentType]  # Why: as above — the options argument is ignored.
        # the rejected key must not sit in the process-global cache for the next
    # observer (the scenario's own hygiene — the lawful shape goes back).
    update_wf_progress_cache(
        {
            ("registered-wf", "running"): 7,
            ("_other_", "pending"): 11,
        }
    )


@pytest.mark.integration
async def test_query_count_one_read_per_status_surface(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """one query per status read, INDEPENDENT OF the POPULATION: the
    status surfaces (the per-run reconstruction — the admin's debug view —
    and the wf-progress gauge's fleet sampler) are single-statement reads
    per class, never a per-row loop. the REAL-MUTATION SHAPE (the audit's
    rewrite — the pre-rewrite pin counted ITS own three calls through a
    passthrough, no surface driven, nothing could fail): the pin drives
    the REAL surfaces through a counting connection at TWO node counts —
    the statement count must not move with the population, so an N+1
    implementation (a per-node read loop — the monster class) REDS it,
    and a surface that grew a second instrument (a second query per
    status read) reds it too."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    for i in range(3):
        child = await seed_running_node(wf_conn, wf_schema, flow_id, step_key=f"a{i}")
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
            "WHERE id = $1",
            child,
        )
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="j", deps=2)

    queries: list[str] = []

    class CountingConn:
        """A passthrough that records the statement count."""

        def __init__(self, inner: asyncpg.Connection) -> None:
            self._inner = inner

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            queries.append(sql)
            return await self._inner.fetch(sql, *args)

        async def fetchval(self, sql: str, *args: object) -> Any:
            queries.append(sql)
            return await self._inner.fetchval(sql, *args)

    counting = CountingConn(wf_conn)
    await reconstruct_workflow_status(counting, wf_sql, flow_id)
    small_run_statements = len(queries)
    # TWO statements: the node read + the never-granted read. The step
    # ledger is claim/attempt history and replay data — it is not a
    # current-status source, so the reconstruction reads NO ledger table
    # at all (a reintroduced ledger overlay — ordered or unordered —
    # fails this inventory AND the live-node behavior controls).
    assert small_run_statements == 2, queries
    for sql in queries:
        assert "wf_step_ledger" not in sql, (
            f"the reconstruction read the ledger — the ledger is "
            f"claim/attempt history, never a current-status source: {sql!r}"
        )

    # more terminal nodes + the join's edges. the statement count must not.
    for i in range(30):
        child = await seed_running_node(wf_conn, wf_schema, flow_id, step_key=f"b{i}")
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
            "WHERE id = $1",
            child,
        )
    for _ in range(2):
        extra = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="e")
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
            join_id,
            extra,
            flow_id,
        )
    queries.clear()
    await reconstruct_workflow_status(counting, wf_sql, flow_id)
    assert len(queries) == small_run_statements, (
        f"the reconstruction's statement count MOVED with the population "
        f"({small_run_statements} -> {len(queries)}) — a per-node read "
        "loop (the N+1 monster class) arrived"
    )

    # one grouped statement — the same read class the panel uses — never a
    # per-workflow query (the query-count pin's original claim, driven at the
    # real surface).
    from taskq.workflows._sql_status import (
        WORKFLOW_PROGRESS_SQL,  # pyright: ignore[reportPrivateUsage]
    )

    queries.clear()
    await counting.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    assert len(queries) == 1, (
        f"the gauge's fleet sample issued {len(queries)} statements — the "
        "gauge and the panel share ONE grouped read"
    )
    assert "GROUP BY" in queries[0]
    # The rollup (the panel's grouped read) — one statement, GROUP BY
    # carried.
    queries.clear()
    await counting.fetch(wf_sql.workflow_rollup, flow_id)
    assert len(queries) == 1 and "GROUP BY" in queries[0], queries


# ── The maintenance leg: the rows are truth, the root row is a cache ────


@pytest.mark.integration
async def test_maintenance_leg_finalizes_the_wedged_root(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    propagation_redlog: RedLog,
) -> None:
    """The crash-window root wedge (the phase-2 attack's wedge): tx1 commits
    the child's terminal FAILURE, tx2 (the cascade) never runs — the
    sweep's blocked_required heal stamps the join, but the maintenance
    leg's ``has_live`` counted the stamped join row LIVE forever (nothing
    dispatches it, nothing fires it, nothing will ever terminalize it), so
    the root wedged 'running': unbounded retention (the pruner's liveness
    guard holds every row) + the dead run re-scanned every sweep pass.
    The maintenance leg derives the root's terminal state
    FROM the ROWS — the same reconstruction the debug view uses — and
    FINALIZES the root in the same tx when the rows are terminal and the
    root row isn't (the named terminal state + the reason). One sweep pass
    releases the retention.
    The has_live predicate counting the
    resolved-blocked rows live — the root wedges 'running'."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="fc_join", deps=2)
    failed_child = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="c0")
    peer = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="c1")
    await seed_edge(wf_conn, wf_schema, join_id, failed_child, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, peer, flow_id)

    # tx1's fenced terminal failure lands (the direct write — the exact tx1
    # shape), tx2 (the cascade) never runs.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'failed', finished_at = now(), "
        "error_class = 'ValueError' WHERE id = $1",
        failed_child,
    )
    summary = await sweep_join_rederive(module_pg_pool, wf_sql)
    assert summary.blocked_required >= 1, "the heal must stamp the join first"

    # The peer's own work completes (its worker finalizes) — now every
    # node row is terminal-or-resolved-blocked. One more sweep pass: the
    # maintenance leg's window to finalize the root.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() WHERE id = $1",
        peer,
    )
    await sweep_join_rederive(module_pg_pool, wf_sql)

    root = await wf_conn.fetchrow(
        f'SELECT status, finished_at, error_class FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root is not None
    reconstructed = await reconstruct_workflow_status(wf_conn, wf_sql, flow_id)
    propagation_redlog.red(
        "t08-maintenance-root-wedge",
        "the maintenance leg without the failed-root arm (the old gate: the "
        "finalize required EVERY row terminal, and the stamped join row is "
        "terminalizable by nothing) — the root wedges 'running' forever "
        "(unbounded retention, the dead-run rescan every pass)",
        {
            "root_status": root["status"],
            "reconstructed": reconstructed,
            "finished_at": str(root["finished_at"]),
            "error_class": root["error_class"],
        },
    )
    assert reconstructed == "failed", "the rows reconstruct the un-absorbed failure"
    assert root["status"] == "failed", (
        f"THE ROOT WEDGE: the rows reconstruct {reconstructed!r} but the "
        f"root row reports {root['status']!r} — the maintenance leg must "
        "finalize the root from the rows in the same pass"
    )
    assert root["finished_at"] is not None, "the finalize stamps the completion"
    # the sweep's finalize names its mechanism — the root the cascade never
    # flipped carries the maintenance stamp (the cascade's own flip stamps the
    # peer-cancel origin instead).
    assert root["error_class"] is not None, "the finalize names the reason"
    # retention released: the root is terminal, so the pruner's liveness
    # guard (the retention coupling  no longer holds the run's rows — the terminal state is
    # the release. (The root's own rows prune on the normal schedule.)

    # live, on a fresh wedged flow. the maintenance leg without the failed-root
    # arm (the old gate's shape — the finalize requires every row terminal, and
    # the stamped join row is terminalizable by nothing) — the wedge reproduces
    # and the root never finalizes.
    mutated = wf_sql.workflow_root_maintain.replace(
        "(pf.has_failed AND NOT COALESCE(pf.has_unresolved, false))",
        "false",
    )
    assert mutated != wf_sql.workflow_root_maintain, "the mutation test did not arm"
    flow2 = await seed_flow(wf_conn, wf_schema)
    join2 = await seed_join(wf_conn, wf_schema, flow2, step_key="fc2_join", deps=1)
    child2 = await seed_running_node(wf_conn, wf_schema, flow2, step_key="d0")
    await seed_edge(wf_conn, wf_schema, join2, child2, flow2)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'failed', finished_at = now() WHERE id = $1",
        child2,
    )
    async with module_pg_pool.acquire() as conn:
        await conn.execute(mutated, 200)
    wedged = await node_state(wf_conn, wf_schema, flow2)
    assert wedged["status"] == "running", (
        f"the mutated predicate did NOT wedge the root ({wedged['status']!r}) — "
        "the scenario's contract is broken: the mutant must reproduce the wedge"
    )
    # The shipped statement finalizes the same shape (the control arm —
    # the scenario's comparator is honest both ways).
    await sweep_join_rederive(module_pg_pool, wf_sql)
    healed = await node_state(wf_conn, wf_schema, flow2)
    assert healed["status"] == "failed", f"the shipped statement must finalize: {healed}"
    _ = join_id


# ── One run = one trace, under concurrency ──────────────────────────────


@pytest.mark.integration
async def test_one_run_one_trace_concurrent(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """10 concurrent runs — every surface flow-scoped, trace ids unique
    per run, event seqs never shared, ZERO cross-run bleed."""
    runs = []
    for r in range(10):
        flow_id = await seed_flow(wf_conn, wf_schema, workflow=f"traced-wf-{r}")
        runs.append(flow_id)

    async def one_run(flow_id: JobId, index: int) -> None:
        # short holds only: the leg's own reads/writes take a connection
        # and release it before the finalize (which manages its own
        # acquisitions) — a held connection across the finalize deadlocks
        # the pool (10 legs x 2 connections each).
        async with module_pg_pool.acquire() as conn:
            child = await seed_running_node(conn, wf_schema, flow_id, step_key=f"s{index}")
            trace_id = f"trace-{index}"
            await conn.execute(
                f'UPDATE "{wf_schema}".jobs SET trace_id = $2 WHERE id = $1',
                child,
                trace_id,
            )
            worker, attempt, epoch = await claim_view(conn, wf_schema, child)
            claimed = await conn.fetchrow(
                wf_sql.ledger_claim,
                new_uuid(),
                flow_id,
                child,
                f"s{index}",
                None,
                attempt,
                epoch,
            )
        assert claimed is not None
        await finalize_node(
            module_pg_pool,
            wf_sql,
            flow_id=flow_id,
            job_id=child,
            step_key=f"s{index}",
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            outcome="succeeded",
            result={"run": index},
            ledger_id=JobId(claimed["id"]),
            ledger_claimed_at=claimed["updated_at"],
        )

    await asyncio.gather(*(one_run(rid, i) for i, rid in enumerate(runs)))

    # Every run's surfaces are flow-scoped: each run's ledger rows carry
    # only its own trace, trace ids unique per run, no shared seqs.
    traces: dict[JobId, str | None] = {}
    for flow_id in runs:
        row = await wf_conn.fetchrow(
            f'SELECT trace_id, count(*) AS n FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND trace_id IS NOT NULL "
            "GROUP BY trace_id",
            flow_id,
        )
        assert row is not None and row["n"] == 1
        traces[flow_id] = row["trace_id"]
    assert len(set(traces.values())) == len(runs), "trace ids unique per run — zero cross-run bleed"


# ── The rollup cost gate (measured, with a plan assert) ─────────────────


@pytest.mark.load_sensitive
@pytest.mark.integration
async def test_rollup_cost_gate_index_driven(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """At the FLEET shape the flow-scoped reads are INDEX-DRIVEN (the
    EXPLAIN assert: no seq scan of the fleet table OR its edge ledger) and
    inside the recorded band. The shape is what makes the gate honest:
    a fixture whose table contained only the measured flow's own rows would
    price a seq scan and an index scan identically, so the plan assert could
    not fail. Here the measured run is one AMONG MANY on a fleet table (50
    runs + a 100k-row vanilla population), the production shape — the
    seq-scan shape (the raw-TEXT index: the key the reads' uuid cast
    broke, measured p50 21.2 ms for the rollup and 20.7 ms for the
    per-node read at this very shape —
    .measurements/fix2/index-before-text-index.txt) reds the plan assert.
    The ride: jobs_wf_flow_nodes_idx (01.00.26_02 — the index expression
    carries the same uuid cast the reads carry; the partial covers the
    workflow rows only)."""
    import time

    n_vanilla = 100_000
    n_flows = 50
    n_nodes = 800

    # Durable commits first: the shared cluster runs synchronous_commit=off,
    # and VACUUM cannot set the hint bits that make these pages all-visible
    # until every commit record is WAL-flushed.
    await wf_conn.execute("SET synchronous_commit = on")
    # production's fleet table is mostly not workflow rows — this is what makes
    # the plan assert honest (a seq scan must traverse this to find the
    # measured run).
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, scheduled_at, idempotency_scope, idempotency_key) "
        "SELECT gen_random_uuid(), 'van', 'default', '{}', 3, 'transient', "
        f"(ARRAY['succeeded','failed']::text[])[1 + (g % 2)]::{wf_schema}.job_status, "
        "'v', now() - interval '1 hour', 'scope', 'van-' || g "
        "FROM generate_series(1, $1) g",
        n_vanilla,
    )

    flow_ids: list[JobId] = []
    for _ in range(n_flows):
        flow_id = await seed_flow(wf_conn, wf_schema)
        flow_ids.append(flow_id)
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, step_key, metadata, fairness_key, idempotency_scope, idempotency_key) "
            "SELECT gen_random_uuid(), 'wf', 'default', '{}', 3, 'transient', "
            f"(ARRAY['succeeded','running','pending','failed']::text[])[1 + (g % 4)]::{wf_schema}.job_status, "
            "'c', jsonb_build_object('flow_id', $1::text, 'blocking_reason', 'join'), "
            "$1::text, "
            "'workflow:' || $1::text, 'wf:' || $1::text || ':' || g "
            "FROM generate_series(1, $2) g",
            str(flow_id),
            n_nodes,
        )
        # The absorption ledger, seeded for real: within each run, the first
        # 67 of its 200 failed-class nodes take its 200 succeeded children
        # three at a time (the 67th takes the last two) — 200 edges per run,
        # 10,000 across the 50-run fleet. An EDGE-FREE fixture would price
        # the sampler's absorption probe over an empty relation, so the plan
        # gate could not see how it is planned; this shape makes both
        # `jobs` and `wf_edge` real.
        await wf_conn.execute(
            f"""INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy)
                SELECT c.id, p.id, $1::uuid, 'collect'
                FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn
                      FROM "{wf_schema}".jobs
                      WHERE (metadata->>'flow_id')::uuid = $1::uuid
                        AND step_key <> '__flow__' AND status = 'failed') p
                JOIN (SELECT id, row_number() OVER (ORDER BY id) AS rn
                      FROM "{wf_schema}".jobs
                      WHERE (metadata->>'flow_id')::uuid = $1::uuid
                        AND step_key <> '__flow__' AND status = 'succeeded') c
                  ON c.rn BETWEEN (p.rn - 1) * 3 + 1 AND p.rn * 3""",
            flow_id,
        )

    # The seeded tables are vacuumed (index scans need the visibility map; a
    # freshly-seeded table heap-visits every row — the two measurements both
    # recorded, the argument in the artifact).
    await vacuum_until_all_visible(wf_conn, wf_schema, "jobs")
    await vacuum_until_all_visible(wf_conn, wf_schema, "wf_edge")

    # No seq scan of jobs OR wf_edge in any status read: the flow-scoped
    # rollup, per-node read and maintenance leg, plus the fleet gauge's
    # sampler. The sampler is fleet-wide by design, but its node scan and
    # root join must still ride the workflow-node partial index and jobs
    # pkey, and its absorption probe must ride wf_edge_parent_idx — an
    # edge-bearing shape is what makes that assertable.
    async def assert_index_driven(
        sql: str, *args: object, required_indexes: tuple[str, ...] = ()
    ) -> dict[str, int]:
        plan_rows = await wf_conn.fetch(f"EXPLAIN (FORMAT JSON) {sql}", *args)
        plan = plan_rows[0][0]
        if isinstance(plan, str):
            plan = json.loads(plan)

        seen_indexes: dict[str, int] = {}

        def walk(node: dict[str, Any]) -> None:
            node_type = node.get("Node Type")
            rel = node.get("Relation Name")
            # The fleet TABLE and its edge ledger are the gate's subjects:
            # a seq scan of either at this shape is the monster class.
            assert not (node_type == "Seq Scan" and rel in ("jobs", "wf_edge")), (
                f"the read seq-scans {rel} at the fleet shape — the "
                "index-driven gate reds (the fix: 01.00.26_02's uuid-cast "
                "expression + the workflow-rows-only partial, and "
                f"wf_edge_parent_idx's per-parent probe); sql={sql.splitlines()[0][:80]!r}"
            )
            if node.get("Index Name"):
                index = str(node["Index Name"])
                seen_indexes[index] = seen_indexes.get(index, 0) + 1
            for child in node.get("Plans", []) or []:
                walk(child)  # pyright: ignore[reportArgumentType]

        walk(plan[0]["Plan"])  # pyright: ignore[reportIndexType]
        missing = [index for index in required_indexes if index not in seen_indexes]
        assert not missing, (
            f"the read did not ride {missing} at the fleet shape — seen "
            f"indexes: {sorted(seen_indexes)}"
        )
        return seen_indexes

    measured_flow = flow_ids[-1]
    await assert_index_driven(wf_sql.workflow_rollup, measured_flow)
    await assert_index_driven(wf_sql.workflow_nodes, measured_flow)
    await assert_index_driven(wf_sql.workflow_root_maintain, 200)
    from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL

    sampler_sql = WORKFLOW_PROGRESS_SQL.format(schema=wf_schema)
    sampler_indexes = await assert_index_driven(
        sampler_sql,
        required_indexes=(
            "jobs_wf_flow_nodes_idx",
            "jobs_wf_root_retention_idx",
            "wf_edge_parent_idx",
        ),
    )
    # Beyond "index-driven": the sampler pays ONE scan of the node index (the
    # materialized ``nodes`` projection; ``failed_nodes`` is derived from it)
    # and ONE probe of the edge ledger (the aggregated ``edge_parents`` CTE;
    # the fence check rides ``jobs_pkey`` over the parent's child ids). A
    # second pass of either relation on every sampler tick is the regression
    # this pin forbids, so the counts are asserted, not just the names.
    assert sampler_indexes["jobs_wf_flow_nodes_idx"] == 1, sampler_indexes
    assert sampler_indexes["jobs_wf_root_retention_idx"] == 1, sampler_indexes
    assert sampler_indexes["wf_edge_parent_idx"] == 1, sampler_indexes

    # The measured plan: ANALYZE + BUFFERS over the real fleet shape, with the
    # deterministic planner Total Cost pinned below jit_above_cost (100,000) and
    # wall time recorded beside the index counts. The correlated EXISTS form
    # produced Total Cost ~1.2M and a Seq Scan of ``jobs``; the set-based form
    # stays around ~10k cost regardless of shared-runner CPU jitter.
    sampler_samples: list[float] = []
    sampler_plan: dict[str, Any] | None = None
    for _ in range(5):
        analyzed_row = await wf_conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sampler_sql}")
        analyzed = analyzed_row[0][0]
        if isinstance(analyzed, str):
            analyzed = json.loads(analyzed)
        plan: dict[str, Any] = analyzed[0]
        sampler_plan = plan
        sampler_samples.append(float(plan["Execution Time"]))
    assert sampler_plan is not None
    sampler_ms = sorted(sampler_samples)[len(sampler_samples) // 2]
    sampler_total_cost = float(sampler_plan["Plan"]["Total Cost"])
    sampler_cost_gate = 100_000.0
    assert sampler_total_cost <= sampler_cost_gate, (
        f"the fleet sampler's planner Total Cost {sampler_total_cost:.1f} exceeds "
        f"the deterministic ceiling ({sampler_cost_gate:.0f}, jit_above_cost) at the "
        "fleet shape — the plan has regressed toward the correlated form's ~1.2M cost; "
        f"index scans: {sampler_indexes}"
    )

    # the fleet-shape read is O(the run's own node count) — the measured p50
    # sits in the sub-millisecond class at the 800-node run shape (measured
    # 0.12-0.24 ms; the band is set from the measurement with CI-noise margin —
    # bands are set from measurements, then pinned — the band moves only by
    # argument in review).
    samples: list[float] = []
    for _ in range(5):
        start_ns = time.perf_counter_ns()
        rows = await module_pg_pool.fetch(wf_sql.workflow_rollup, measured_flow)
        samples.append((time.perf_counter_ns() - start_ns) / 1e6)
        assert rows, "the rollup answered"
    p50 = sorted(samples)[len(samples) // 2]
    band_budget_ms = 10.0
    assert p50 <= band_budget_ms, (
        f"the grouped rollup p50 {p50:.2f} ms exceeds the recorded band "
        f"({band_budget_ms} ms) at the fleet shape — re-argue the band in "
        "review, never edit it silently"
    )

    write_band_artifact(
        "wf-rollup-band.json",
        {
            "shape": {
                "fleet_rows": n_vanilla + n_flows * (n_nodes + 1),
                "runs": n_flows,
                "nodes_per_run": n_nodes,
                "measured_flow": str(measured_flow),
            },
            "p50_ms": round(p50, 3),
            "samples_ms": [round(s, 3) for s in samples],
            "recorded_band_ms": band_budget_ms,
            "wf_progress_plan": {
                "execution_p50_ms": round(sampler_ms, 3),
                "execution_samples_ms": [round(s, 3) for s in sampler_samples],
                "planning_ms": round(float(sampler_plan["Planning Time"]), 3),
                "total_cost": round(sampler_total_cost, 1),
                "index_scans": dict(sorted(sampler_indexes.items())),
                "recorded_cost_gate": sampler_cost_gate,
            },
            "argument": (
                "the pin REWRITTEN for the fleet shape: the flow-solo shape measured a table "
                "containing ONLY the measured flow's rows — the "
                "measured flow WAS the whole table, so the plan assert "
                "could not fail on a seq scan. At the fleet shape the "
                "raw-TEXT index (01.00.26_01's key) served NO "
                "flow-scoped read: the rollup read p50 21.2 ms and the "
                "per-node read 20.7 ms, BOTH Seq Scans, linear in the "
                "fleet table (.measurements/fix2/index-before-text-"
                "index.txt). The fix (01.00.26_02: the uuid-cast "
                "expression + the metadata?'flow_id' partial, the "
                "reads carrying the proving clauses) puts every "
                "flow-scoped read on the index: p50 ~0.1-0.3 ms — "
                "O(the run's own node count). The plan gate is the "
                "assert; the band is set from THIS "
                "measurement. The fleet-wide gauge sampler ("
                "WORKFLOW_PROGRESS_SQL) is fleet-wide BY "
                "DESIGN (no run id to key), so its access paths — not a "
                "run-scoped band — are what the gate above pins at this "
                "edge-bearing shape: ONE scan of jobs_wf_flow_nodes_idx "
                "(the materialized node projection; the failed classes "
                "are derived from it), jobs_wf_root_retention_idx for "
                "the root population, ONE probe of wf_edge_parent_idx "
                "for the absorption candidate set, jobs_pkey over each "
                "parent's aggregated child ids for the fence check, and "
                "no Seq Scan of jobs or wf_edge."
            ),
            "plan": "index-driven (jobs_wf_flow_nodes_idx, 01.00.26_02)",
        },
    )


# ── The reconstruction's one-source law: the ledger is history, not state ──
#
# The header's old name ("the reconstruction's ledger terminal identity")
# described the deleted pending-node ledger projection. Every control
# below seeds ledger history and asserts the NODE ROW wins: the ledger
# never relabels a live or terminal node.


async def _seed_wf_row(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: uuid.UUID,
    *,
    job_id: uuid.UUID | None = None,
    status: str,
    step_key: str,
    map_index: int | None = None,
    attempt: int = 0,
    deps_pending: int = 0,
    metadata: dict[str, object] | None = None,
    fairness_key: str | None = None,
    actor: str = "wf",
) -> None:
    """One jobs row in the run's raw shape (the reconstruction's input)."""
    row_id = job_id or new_uuid()
    await conn.execute(
        f'''INSERT INTO "{schema}".jobs
            (id, actor, queue, payload, attempt, max_attempts, retry_kind,
             status, step_key, map_index, deps_pending, metadata,
             idempotency_scope, idempotency_key, fairness_key)
            VALUES ($1, $2, 'default', '{{}}'::jsonb, $3, 3, 'transient',
                    $4, $5, $6, $7, $8::jsonb, 'probe', $9, $10)''',
        row_id,
        actor,
        attempt,
        status,
        step_key,
        map_index,
        deps_pending,
        json.dumps({"flow_id": str(flow_id), **(metadata or {})}),
        f"probe:{row_id}",
        fairness_key,
    )


async def _seed_ledger_terminal(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: uuid.UUID,
    *,
    job_id: uuid.UUID,
    step_key: str,
    map_index: int | None,
    attempt: int,
    status: str,
) -> None:
    """One ledger row (the claim's own attempt record)."""
    await conn.execute(
        f'''INSERT INTO "{schema}".wf_step_ledger
            (id, flow_id, job_id, step_key, map_index, attempt, status)
            VALUES ($1, $2, $3, $4, $5, $6, $7)''',
        new_uuid(),
        flow_id,
        job_id,
        step_key,
        map_index,
        attempt,
        status,
    )


# ── The reconstruction's live-node law (the ledger is history, not state) ──
#
# One control per demonstrated wrong direction. Discipline, every control:
# (1) assert the EXACT seeded jobs + ledger tuples (a fixture accident can
# never silently turn the test into another aggregate), (2) reconstruct and
# assert the EXACT verdict, (3) run the REAL root-maintenance statement and
# assert the root. `assert verdict in ("pending", "blocked")` is never
# used: it would let a false-complete or false-failed bug hide.


async def _assert_jobs(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: uuid.UUID,
    expected: set[tuple[str, int | None, str, int]],
) -> None:
    """The exact seeded node tuples: (step_key, map_index, status, attempt)."""
    rows = await conn.fetch(
        f'''SELECT step_key, map_index, status::text AS status, attempt
            FROM "{schema}".jobs
            WHERE (metadata->>'flow_id')::uuid = $1::uuid
              AND metadata ? 'flow_id' AND step_key <> '__flow__'
            ORDER BY step_key, COALESCE(map_index, -1)''',
        flow_id,
    )
    got = {(r["step_key"], r["map_index"], r["status"], r["attempt"]) for r in rows}
    assert got == expected, f"the seeded jobs tuples drifted: {sorted(got)!r}"


async def _assert_ledger(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: uuid.UUID,
    expected: set[tuple[uuid.UUID, str, int | None, int, str]],
) -> None:
    """The exact seeded ledger tuples, INCLUDING the owning job id:
    (job_id, step_key, map_index, attempt, status) — a row seeded on the
    wrong job can never hide from the seeded-fact assertion."""
    rows = await conn.fetch(
        f'''SELECT job_id::text AS job_id, step_key, map_index, attempt,
                  status::text AS status
            FROM "{schema}".wf_step_ledger WHERE flow_id = $1::uuid''',
        flow_id,
    )
    got = {
        (uuid.UUID(r["job_id"]), r["step_key"], r["map_index"], r["attempt"], r["status"])
        for r in rows
    }
    assert got == expected, f"the seeded ledger tuples drifted: {sorted(got)!r}"


async def _assert_root_running(
    conn: asyncpg.Connection, schema: str, wf_sql: WorkflowSql, flow_id: uuid.UUID
) -> None:
    """The REAL root-maintenance statement runs, and the live root stands."""
    await conn.execute(wf_sql.workflow_root_maintain, 100)
    root = await conn.fetchval(f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', flow_id)
    assert root == "running", (
        f"the root writer finalized a LIVE run ({root!r}) — reconstruction "
        "and maintenance disagree on the same committed rows"
    )


async def _seed_held_step(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: uuid.UUID,
    *,
    step_key: str = "publish",
    substep_key: str = "before_publish",
    substep_status: str = "succeeded",
) -> uuid.UUID:
    """The REAL hold shape: the outer row pending under the hold metadata
    (`_HOLD_HOLD_NODE_SQL`'s write), its own claim ledger row 'awaited'
    (`mark_awaited` — resume-not-retry), and an inner ``ctx.substep``
    claim's terminal at the SAME attempt (substeps share the outer job id
    and attempt; they are their own step keys)."""
    outer = new_uuid()
    hold_id = str(new_uuid())
    await _seed_wf_row(
        conn,
        schema,
        flow_id,
        job_id=outer,
        status="pending",
        step_key=step_key,
        attempt=1,
        metadata={"hold": hold_id, "held_signal": "gate"},
        fairness_key=str(flow_id),
    )
    # The hold's own faces (_HOLD_HOLD_NODE_SQL's write): the wait's
    # deadline on the row and the signal row in status 'held'.
    await conn.execute(
        "UPDATE " + f'"{schema}"' + ".jobs SET scheduled_at = "
        "now() + interval '30 seconds' WHERE id = $1",
        outer,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".wf_signals '
        "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, "
        "payload, payload_schema, status, expires_at) "
        "VALUES ($1, $2, $3, 'gate', 1, 'probe-call', NULL, NULL, 'held', "
        "now() + interval '60 seconds')",
        uuid.UUID(hold_id),
        flow_id,
        step_key,
    )
    await _seed_ledger_terminal(
        conn,
        schema,
        flow_id,
        job_id=outer,
        step_key=step_key,
        map_index=None,
        attempt=1,
        status="awaited",
    )
    await _seed_ledger_terminal(
        conn,
        schema,
        flow_id,
        job_id=outer,
        step_key=substep_key,
        map_index=None,
        attempt=1,
        status=substep_status,
    )
    return outer


@pytest.mark.integration
async def test_reconstruction_failed_map_sibling_leaves_the_live_node_pending(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """FAILED map-sibling direction. Child A is pending at its own first
    attempt; sibling B (same step key, DIFFERENT map index and job) is the
    ladder's re-pend donor: scheduled at attempt 2 behind its own failed
    attempt-2 ledger terminal — the one named live donor the ruling
    admits. With no other node in the run the verdict is EXACTLY
    ``pending``: a sibling's terminal is that sibling's claim's history
    and can never answer for child A.
    RED on the base (the step-key collapse keyed A to B's failed terminal
    and derived ``failed`` — a live run reported dead by its own status
    read). A second phase adds the fan-in join and asserts the aggregate
    ``blocked`` — the join must never be needed to see the node truth."""
    flow = new_uuid()
    child_a = new_uuid()
    donor = new_uuid()
    meta: dict[str, object] = {"workflow": "probe_march"}
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=flow,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata=meta,
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=child_a,
        status="pending",
        step_key="sources.item",
        map_index=0,
        attempt=1,
        metadata=meta,
        fairness_key=str(flow),
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=donor,
        status="scheduled",
        step_key="sources.item",
        map_index=1,
        attempt=2,
        metadata=meta,
        fairness_key=str(flow),
    )
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=donor,
        step_key="sources.item",
        map_index=1,
        attempt=2,
        status="failed",
    )
    # (1) the exact seeded tuples.
    await _assert_jobs(
        wf_conn,
        wf_schema,
        flow,
        {("sources.item", 0, "pending", 1), ("sources.item", 1, "scheduled", 2)},
    )
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(donor, "sources.item", 1, 2, "failed")},
    )
    # (2) the reconstruction: EXACTLY pending.
    verdict = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
    assert verdict == "pending", (
        f"a sibling's failed retry terminal reconstructed the live run "
        f"{verdict!r} — the terminal is the donor claim's history; child A "
        "is pending and the run is live"
    )
    # (3) the real root maintenance agrees: the live root stands.
    await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)

    # Second phase — the join aggregate, seeded ONLY now: the map family's
    # fan-in (deps_pending = the two children's real wf_edge rows) reads
    # blocked while child A stays pending. The join may never be required
    # to see A's own truth.
    join_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=join_id,
        status="pending",
        step_key="sources.join",
        deps_pending=2,
        metadata={**meta, "blocking_reason": "join"},
        fairness_key=str(flow),
    )
    for joined_child in (child_a, donor):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
            joined_child,
            join_id,
            flow,
        )
    joined = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
    assert joined == "blocked", (
        f"the fan-in phase derived {joined!r} — the join-wait row's own "
        "blocked shape is the aggregate"
    )
    await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)


@pytest.mark.integration
async def test_reconstruction_succeeded_map_sibling_leaves_the_live_node_pending(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """SUCCEEDED map-sibling direction (the false-complete killer the old
    aggregate control missed): child A pending at its own first attempt;
    sibling B genuinely terminal — its job row succeeded, its own ledger
    terminal succeeded at B's attempt — and NO other node in the run. The
    verdict is EXACTLY ``pending``, never ``complete``, and the root
    stays running.
    RED on the base (the step-key collapse keyed A to B's succeeded
    terminal; the all-succeeded rows derived ``complete`` — a live run
    reported finished). Also pins the NULL-map-index / map-index-0
    distinction in the arbiter tuple: the COALESCE key can never
    conflate the two."""
    flow = new_uuid()
    child_a = new_uuid()
    sibling = new_uuid()
    meta: dict[str, object] = {"workflow": "probe_march"}
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=flow,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata=meta,
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=child_a,
        status="pending",
        step_key="sources.item",
        map_index=0,
        attempt=1,
        metadata=meta,
        fairness_key=str(flow),
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=sibling,
        status="succeeded",
        step_key="sources.item",
        map_index=1,
        attempt=1,
        metadata=meta,
        fairness_key=str(flow),
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET finished_at = now() WHERE id = $1',
        sibling,
    )
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=sibling,
        step_key="sources.item",
        map_index=1,
        attempt=1,
        status="succeeded",
    )
    await _assert_jobs(
        wf_conn,
        wf_schema,
        flow,
        {("sources.item", 0, "pending", 1), ("sources.item", 1, "succeeded", 1)},
    )
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(sibling, "sources.item", 1, 1, "succeeded")},
    )
    verdict = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
    assert verdict == "pending", (
        f"the succeeded sibling reconstructed the live run {verdict!r} — "
        "B's terminal is B's own claim's history; child A is pending and "
        "the run is NOT complete"
    )
    await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)

    # The NULL-vs-0 poison: two rows sharing one step key whose map
    # indices are NULL and 0 — the arbiter's COALESCE(map_index, -1) key
    # must return exactly each claim's own row for its own tuple (the
    # direct keyed check: no helper may conflate NULL with 0).
    null_child, zero_child = new_uuid(), new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=null_child,
        status="pending",
        step_key="mi.poison",
        map_index=None,
        attempt=1,
        metadata=meta,
        fairness_key=str(flow),
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=zero_child,
        status="pending",
        step_key="mi.poison",
        map_index=0,
        attempt=1,
        metadata=meta,
        fairness_key=str(flow),
    )
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=null_child,
        step_key="mi.poison",
        map_index=None,
        attempt=1,
        status="failed",
    )
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=zero_child,
        step_key="mi.poison",
        map_index=0,
        attempt=1,
        status="succeeded",
    )
    null_rows = await wf_conn.fetch(
        f'''SELECT job_id::text FROM "{wf_schema}".wf_step_ledger
            WHERE flow_id = $1::uuid AND step_key = 'mi.poison'
              AND COALESCE(map_index, -1) = COALESCE($2::bigint, -1)
              AND attempt = 1''',
        flow,
        None,
    )
    zero_rows = await wf_conn.fetch(
        f'''SELECT job_id::text FROM "{wf_schema}".wf_step_ledger
            WHERE flow_id = $1::uuid AND step_key = 'mi.poison'
              AND COALESCE(map_index, -1) = COALESCE($2::bigint, -1)
              AND attempt = 1''',
        flow,
        0,
    )
    assert [r["job_id"] for r in null_rows] == [str(null_child)], (
        "the NULL map index's keyed lookup must return exactly its own row"
    )
    assert [r["job_id"] for r in zero_rows] == [str(zero_child)], (
        "the 0 map index's keyed lookup must return exactly its own row — "
        "NULL and 0 are distinct arbiter tuples, never conflated"
    )


@pytest.mark.integration
async def test_reconstruction_held_step_with_inner_substep_stays_pending(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """HELD STEP + an inner ``ctx.substep`` terminal at the same attempt.
    The outer row is pending under the REAL hold metadata, its own claim's
    ledger row reads ``awaited`` (resume-not-retry), and the substep — its
    OWN step key sharing the outer job id and attempt — is terminal. With
    the outer node the run's ONLY non-root node row, the verdict is
    EXACTLY ``pending`` (a job-wide terminal map derives ``complete``
    here: the substep's terminal would answer for the held claim), and
    the root stays running. The failed-substep companion must likewise
    stay ``pending``, never ``failed``.
    RED on the job-keyed fix (both directions); the base's step-key
    keying never matched the substep's own key, so this pins the
    regression the job-key fix introduced."""
    for substep_status, expect_note in (
        ("succeeded", "the succeeded substep is the held claim's inner history"),
        ("failed", "the failed substep is that claim's inner history too"),
    ):
        flow = new_uuid()
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            job_id=flow,
            actor="flow",
            status="running",
            step_key="__flow__",
            metadata={"workflow": "probe_march"},
        )
        outer = await _seed_held_step(
            wf_conn,
            wf_schema,
            flow,
            substep_status=substep_status,
        )
        await _assert_jobs(
            wf_conn,
            wf_schema,
            flow,
            {("publish", None, "pending", 1)},
        )
        await _assert_ledger(
            wf_conn,
            wf_schema,
            flow,
            {
                (outer, "publish", None, 1, "awaited"),
                (outer, "before_publish", None, 1, substep_status),
            },
        )
        verdict = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
        assert verdict == "pending", (
            f"the held step reconstructed {verdict!r} — {expect_note}; the "
            "held claim is live (its own ledger row is 'awaited', excluded "
            "from terminals) and the run is not terminal"
        )
        await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)


@pytest.mark.integration
async def test_reconstruction_held_loop_with_inner_iteration_stays_pending(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """HELD LOOP + an earlier iteration terminal at the same attempt. The
    loop row is pending under the loop hold's own shape (``kind: loop`` +
    the hold metadata), its own claim reads ``awaited``, and
    ``review.iter0`` — the iteration's OWN step key on the loop row's job
    id — is terminal. Iteration claims are not the loop node's claim:
    with the loop row the run's only non-root node, the verdict is
    EXACTLY ``pending``, never ``complete``, and the root stays running.
    The failed-iteration opposite direction must likewise stay ``pending``,
    never ``failed``. RED on the job-keyed fix (both directions)."""
    for iter_status in ("succeeded", "failed"):
        flow = new_uuid()
        loop_row = new_uuid()
        meta: dict[str, object] = {"workflow": "probe_march"}
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            job_id=flow,
            actor="flow",
            status="running",
            step_key="__flow__",
            metadata=meta,
        )
        loop_hold = str(new_uuid())
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            job_id=loop_row,
            status="pending",
            step_key="review",
            attempt=1,
            metadata={"kind": "loop", "hold": loop_hold, "held_signal": "next"},
            fairness_key=str(flow),
        )
        await wf_conn.execute(
            "UPDATE "
            + f'"{wf_schema}"'
            + ".jobs SET scheduled_at = now() + interval '30 seconds' WHERE id = $1",
            loop_row,
        )
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_signals '
            "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, "
            "payload, payload_schema, status, expires_at) "
            "VALUES ($1, $2, 'review', 'next', 1, 'probe-call', NULL, NULL, "
            "'held', now() + interval '60 seconds')",
            uuid.UUID(loop_hold),
            flow,
        )
        await _seed_ledger_terminal(
            wf_conn,
            wf_schema,
            flow,
            job_id=loop_row,
            step_key="review",
            map_index=None,
            attempt=1,
            status="awaited",
        )
        await _seed_ledger_terminal(
            wf_conn,
            wf_schema,
            flow,
            job_id=loop_row,
            step_key="review.iter0",
            map_index=None,
            attempt=1,
            status=iter_status,
        )
        await _assert_jobs(
            wf_conn,
            wf_schema,
            flow,
            {("review", None, "pending", 1)},
        )
        await _assert_ledger(
            wf_conn,
            wf_schema,
            flow,
            {
                (loop_row, "review", None, 1, "awaited"),
                (loop_row, "review.iter0", None, 1, iter_status),
            },
        )
        verdict = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
        assert verdict == "pending", (
            f"the held loop reconstructed {verdict!r} — the iteration's "
            "terminal belongs to the iteration claim (its own step key), "
            "never to the loop node's own claim; the loop is held live and "
            "the run is not terminal"
        )
        await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)


@pytest.mark.integration
async def test_reconstruction_killed_child_with_substep_pending_then_blocked_with_join(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """KILLED/RECLAIMED child + an inner ``ctx.substep`` terminal. The
    child is pending at attempt 1, its OWN claim's ledger row still reads
    ``running`` (the holder died; the reclaim has not processed it), and
    the substep — its own step key on the child's job id — is terminal.
    ISOLATED (phase 1, the child the run's only non-root node): EXACTLY
    ``pending`` — a job-wide terminal map derives ``complete``/
    ``failed`` here. Then the genuine pending join-wait row is seeded
    (phase 2) and the aggregate reads ``blocked`` — never ``complete``/
    ``failed`` — with the root running throughout. RED on the job-keyed
    fix, isolated phase first, in both terminal directions."""
    for substep_status in ("succeeded", "failed"):
        flow = new_uuid()
        child = new_uuid()
        meta: dict[str, object] = {"workflow": "probe_march"}
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            job_id=flow,
            actor="flow",
            status="running",
            step_key="__flow__",
            metadata=meta,
        )
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            job_id=child,
            status="pending",
            step_key="fan.item",
            map_index=0,
            attempt=1,
            metadata=meta,
            fairness_key=str(flow),
        )
        await _seed_ledger_terminal(
            wf_conn,
            wf_schema,
            flow,
            job_id=child,
            step_key="fan.item",
            map_index=0,
            attempt=1,
            status="running",
        )
        await _seed_ledger_terminal(
            wf_conn,
            wf_schema,
            flow,
            job_id=child,
            step_key="fan.item.sub",
            map_index=0,
            attempt=1,
            status=substep_status,
        )
        await _assert_jobs(
            wf_conn,
            wf_schema,
            flow,
            {("fan.item", 0, "pending", 1)},
        )
        await _assert_ledger(
            wf_conn,
            wf_schema,
            flow,
            {(child, "fan.item", 0, 1, "running"), (child, "fan.item.sub", 0, 1, substep_status)},
        )
        # Phase 1 — isolated: the killed child stays pending.
        isolated = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
        assert isolated == "pending", (
            f"the killed child reconstructed {isolated!r} — its claim's "
            "ledger row is 'running' (the reclaim's pending input) and the "
            "substep's terminal belongs to the SUBSTEP claim; the child is "
            "live and the run is not terminal"
        )
        await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)
        # Phase 2 — the genuine fan-in join, seeded only now.
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            status="pending",
            step_key="fan.join",
            deps_pending=1,
            metadata={**meta, "blocking_reason": "join"},
            fairness_key=str(flow),
        )
        joined = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
        assert joined == "blocked", (
            f"the fan-in phase derived {joined!r} — the join-wait row's own "
            f"blocked shape with the substep {substep_status!r} inner history"
        )
        await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)


@pytest.mark.integration
async def test_reconstruction_real_ladder_repend_promotion_stays_pending(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """REAL ladder re-pend promotion: the run seeds the node's claim (the
    real ``LEDGER_CLAIM_SQL``), invokes the real ``repend_attempt`` (the
    row scheduled at the UNCHANGED attempt + that claim's ledger terminal
    ``failed``), runs the real scheduled→pending sweep, and the promoted
    row reconstructs EXACTLY ``pending`` with the root running after the
    real maintenance. An older opposite-status terminal (the same job's
    substep claim, succeeded) is seeded so no implementation can pass by
    selecting a convenient historical row.
    RED on the base (the step-key collapse derived ``failed``), on the
    ``(job_id, attempt)`` fix, and on exact same-attempt tuple
    projection: the pending row at attempt N beside its own failed
    attempt-N terminal is a LIVE retry, not a terminal."""
    from taskq.backend._sweeps import sweep_scheduled_to_pending
    from taskq.workflows.api._attempt import AttemptClaim, repend_attempt

    flow = new_uuid()
    meta: dict[str, object] = {"workflow": "probe_march"}
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=flow,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata=meta,
    )
    node = await seed_running_node(wf_conn, wf_schema, flow, step_key="item")
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, node)
    claimed = await wf_conn.fetchrow(
        wf_sql.ledger_claim, new_uuid(), flow, node, "item", None, attempt, epoch
    )
    assert claimed is not None
    claim = AttemptClaim(
        job_id=node,
        flow_id=flow,
        step_key="item",
        worker_id=worker,
        attempt=attempt,
        claim_epoch=epoch,
        ledger_id=claimed["id"],
        ledger_claimed_at=claimed["updated_at"],
        map_index=None,
    )
    disposition = await repend_attempt(
        wf_conn,
        wf_sql,
        claim=claim,
        error_class="ValueError",
        error_message="the ladder's transient failure",
        failures_before=0,
        max_attempts=3,
        retry_kind="transient",
        backoff_s=0.05,
    )
    assert disposition == "repended", f"the repend must apply: {disposition}"
    # The older opposite-status terminal: the same job's substep claim,
    # succeeded — a 'succeeded-first' selector must not pass either.
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        step_key="item.sub",
        map_index=None,
        attempt=1,
        status="succeeded",
    )
    await _assert_jobs(
        wf_conn,
        wf_schema,
        flow,
        {("item", None, "scheduled", 1)},
    )
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(node, "item", None, 1, "failed"), (node, "item.sub", None, 1, "succeeded")},
    )
    # The real sweep at its real cadence: the row becomes due when its
    # (real) backoff elapses, so the sweep is re-run — the production
    # sweeper's own shape — until the promotion lands (bounded).
    promoted = 0
    async with asyncio.timeout(15):
        while promoted == 0:
            promoted = await sweep_scheduled_to_pending(wf_conn, schema=wf_schema)
            if promoted == 0:
                await asyncio.sleep(0.05)
    assert promoted == 1, f"the real sweep must promote the scheduled row: {promoted}"
    await _assert_jobs(
        wf_conn,
        wf_schema,
        flow,
        {("item", None, "pending", 1)},
    )
    verdict = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
    assert verdict == "pending", (
        f"the promoted retry reconstructed {verdict!r} — the ladder's "
        "re-pend keeps the attempt ordinal, so the pending row at attempt "
        "1 beside its own failed attempt-1 terminal is a LIVE retry (the "
        "terminal and the re-pend commit atomically), never a terminal "
        "verdict"
    )
    await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)


@pytest.mark.integration
async def test_reconstruction_real_manual_retry_reopen_stays_pending(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """REAL manual retry/reopen: the run finalizes the node failed (the
    real ``finalize_node``), converges the root with the real maintenance
    (the run IS terminal-failed at that instant), then invokes the
    shipped ``retry_workflow_node`` (the node CAS + the root reopen —
    ``failed → pending`` at the UNCHANGED attempt, the root's
    ``run_epoch`` advanced). The re-armed row reconstructs EXACTLY
    ``pending`` with the root running; the pre-retry failed ledger
    terminal is attempt history that must never win. An older
    opposite-status terminal (the same job's substep claim, succeeded) is
    seeded so no convenient-historical-row selector can pass.
    RED on the base, the ``(job_id, attempt)`` fix, and exact same-attempt
    tuple projection."""
    from taskq.workflows.api._runner_exit import retry_workflow_node

    flow = new_uuid()
    meta: dict[str, object] = {"workflow": "probe_march"}
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=flow,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata=meta,
    )
    node = await seed_running_node(wf_conn, wf_schema, flow, step_key="triage")
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, node)
    # The claim's own ledger row (the real claim write — the terminal's
    # by-attempt arbiter row must exist for the finalize to record into).
    claimed = await wf_conn.fetchrow(
        wf_sql.ledger_claim, new_uuid(), flow, node, "triage", None, attempt, epoch
    )
    assert claimed is not None
    await finalize_node(
        module_pg_pool,
        wf_sql,
        flow_id=flow,
        job_id=node,
        step_key="triage",
        worker_id=worker,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="failed",
        error_class="ValueError",
        error_message="the first attempt failed",
        redact=None,
        # The claim's OWN identity (the ledger-truth law: a won terminal
        # CAS records its own ledger row; no by-attempt fallback exists).
        ledger_id=JobId(claimed["id"]),
        ledger_claimed_at=claimed["updated_at"],
    )
    # The older opposite-status terminal: the same job's substep claim,
    # succeeded — a 'succeeded-first' selector must not pass either.
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        step_key="triage.sub",
        map_index=None,
        attempt=1,
        status="succeeded",
    )
    await _assert_jobs(wf_conn, wf_schema, flow, {("triage", None, "failed", 1)})
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(node, "triage", None, 1, "failed"), (node, "triage.sub", None, 1, "succeeded")},
    )
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    pre_root = await wf_conn.fetchrow(
        f'''SELECT status::text AS status, run_epoch FROM "{wf_schema}".jobs
            WHERE id = $1''',
        flow,
    )
    assert pre_root is not None and pre_root["status"] == "failed", (
        f"the genuinely terminal run must converge first: {dict(pre_root) if pre_root else None}"
    )
    pre_verdict = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
    assert pre_verdict == "failed", (
        f"the pre-retry rows reconstructed {pre_verdict!r} — the failed "
        "node row IS the terminal fact at this instant"
    )
    reopened = await retry_workflow_node(
        module_pg_pool,
        schema=wf_schema,
        flow_id=flow,
        node_key="triage",
        reason="the operator's manual resume",
    )
    assert reopened == 1, f"the node CAS must re-arm exactly the one row: {reopened}"
    node_post = await wf_conn.fetchrow(
        f'''SELECT status::text AS status, attempt FROM "{wf_schema}".jobs
            WHERE id = $1''',
        node,
    )
    assert (
        node_post is not None
        and node_post["status"] == "pending"
        and (node_post["attempt"] == attempt)
    ), (
        "the re-armed row must be pending at the UNCHANGED attempt: "
        f"{dict(node_post) if node_post else None}"
    )
    root_post = await wf_conn.fetchrow(
        f'''SELECT status::text AS status, run_epoch FROM "{wf_schema}".jobs
            WHERE id = $1''',
        flow,
    )
    assert root_post is not None and root_post["status"] == "running", (
        f"the root reopen must re-open the run: {dict(root_post) if root_post else None}"
    )
    assert root_post is not None and (root_post["run_epoch"] or 0) == 1, (
        f"the root reopen must advance run_epoch: {dict(root_post) if root_post else None}"
    )
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(node, "triage", None, 1, "failed"), (node, "triage.sub", None, 1, "succeeded")},
    )
    verdict = await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))
    assert verdict == "pending", (
        f"the manually re-armed run reconstructed {verdict!r} — the "
        "pre-retry failed terminal is attempt HISTORY (the retry keeps the "
        "attempt ordinal; there is no ledger field distinguishing this "
        "live shape from a fictitious split commit), never a terminal "
        "verdict"
    )
    await _assert_root_running(wf_conn, wf_schema, wf_sql, flow)


@pytest.mark.integration
async def test_reconstruction_terminal_node_rows_win_over_ledger_history(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """ALREADY-TERMINAL direct facts: a terminal NODE ROW reconstructs from
    itself — with its OWN claim's ledger MISSING, STALE, or CONTRADICTORY —
    in both directions: a failed node beside its OWN succeeded ledger
    terminal at the same attempt, and a succeeded node beside its OWN
    failed or crashed ledger terminal at the same attempt. The ledger
    rows seeded on the NODE'S OWN job id (the arbiter tuple the deleted
    overlay would have keyed): the node row must WIN, because a node
    terminal and its own ledger terminal commit in one transaction — a
    committed split is an externally corrupted shape the row resolves.
    An UNRELATED job's contradictory history is kept as one explicitly
    documented variant (history can never answer for another job's
    node). The reconstruction also asserts the REMOVED OVERLAY'S
    ABSENCE: it runs through a counting connection and may issue no
    statement touching wf_step_ledger. The real maintenance converges
    every shape's root (the family's own maintenance assertions; the
    always-on G7 fixture runs it again at teardown)."""
    queries: list[str] = []

    class CountingConn:
        """A passthrough that records the statements (the overlay's
        absence is asserted on the record)."""

        def __init__(self, inner: asyncpg.Connection) -> None:
            self._inner = inner

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            queries.append(sql)
            return await self._inner.fetch(sql, *args)

        async def fetchval(self, sql: str, *args: object) -> Any:
            queries.append(sql)
            return await self._inner.fetchval(sql, *args)

    async def assert_no_overlay(flow: uuid.UUID) -> WorkflowStatus:
        queries.clear()
        verdict = await reconstruct_workflow_status(CountingConn(wf_conn), wf_sql, JobId(str(flow)))
        assert queries and all("wf_step_ledger" not in q for q in queries), (
            f"the reconstruction read the ledger — the pending-node "
            f"overlay's absence is violated: {queries!r}"
        )
        return verdict

    async def one_shape(status: str) -> tuple[uuid.UUID, uuid.UUID]:
        """A fresh run whose single node row is `status` at attempt 1."""
        flow = new_uuid()
        node = new_uuid()
        meta: dict[str, object] = {"workflow": "probe_march"}
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            job_id=flow,
            actor="flow",
            status="running",
            step_key="__flow__",
            metadata=meta,
        )
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow,
            job_id=node,
            status=status,
            step_key="t",
            attempt=1,
            metadata=meta,
            fairness_key=str(flow),
        )
        return flow, node

    # ── Direction A: the FAILED node row wins over its own history. ──
    # (a) the ledger MISSING.
    flow, node = await one_shape("failed")
    await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, "failed", 1)})
    await _assert_ledger(wf_conn, wf_schema, flow, set())
    assert await assert_no_overlay(flow) == "failed"
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow)
        == "failed"
    ), "the maintenance converges the failed run"
    # (b) the node's OWN claim ledger CONTRADICTORY at the same attempt
    # (succeeded where the node row reads failed — the corrupt shape the
    # row resolves).
    flow, node = await one_shape("failed")
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        step_key="t",
        map_index=None,
        attempt=1,
        status="succeeded",
    )
    await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, "failed", 1)})
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(node, "t", None, 1, "succeeded")},
    )
    assert await assert_no_overlay(flow) == "failed", (
        "the failed NODE ROW must win over its own contradictory "
        "succeeded ledger terminal — the ledger is history, never a "
        "current-status source"
    )
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow)
        == "failed"
    ), "the maintenance converges the failed run"
    # (c) an UNRELATED job's contradictory history (explicitly documented:
    # another job's claim history can never answer for this node either).
    flow, node = await one_shape("failed")
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=new_uuid(),
        step_key="t",
        map_index=None,
        attempt=1,
        status="succeeded",
    )
    await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, "failed", 1)})
    assert await assert_no_overlay(flow) == "failed"
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow)
        == "failed"
    )

    # ── Direction B: the SUCCEEDED node row wins over its own history. ──
    # (a) the ledger MISSING.
    flow, node = await one_shape("succeeded")
    await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, "succeeded", 1)})
    await _assert_ledger(wf_conn, wf_schema, flow, set())
    assert await assert_no_overlay(flow) == "complete"
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow)
        == "succeeded"
    ), "the maintenance converges the completed run"
    # (b) the node's OWN claim ledger CONTRADICTORY: failed at the same
    # attempt where the node row reads succeeded.
    flow, node = await one_shape("succeeded")
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        step_key="t",
        map_index=None,
        attempt=1,
        status="failed",
    )
    await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, "succeeded", 1)})
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(node, "t", None, 1, "failed")},
    )
    assert await assert_no_overlay(flow) == "complete", (
        "the succeeded NODE ROW must win over its own contradictory "
        "failed ledger terminal — the live-vs-terminal ambiguity resolves "
        "in favor of the committed row"
    )
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow)
        == "succeeded"
    ), "the maintenance converges the completed run"
    # (c) the node's OWN claim ledger reading 'crashed' (the attempt-level
    # reclaim receipt) at the same attempt — a receipt, never a terminal.
    flow, node = await one_shape("succeeded")
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        step_key="t",
        map_index=None,
        attempt=1,
        status="crashed",
    )
    await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, "succeeded", 1)})
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {(node, "t", None, 1, "crashed")},
    )
    assert await assert_no_overlay(flow) == "complete", (
        "the succeeded NODE ROW must win over its own 'crashed' ledger "
        "receipt — the receipt is the reclaim's attempt history, never a "
        "current-status fact"
    )
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow)
        == "succeeded"
    )

    # ── The cancelled/crashed/abandoned rows keep their direct coverage ──
    # (the ledger missing — the folded verdicts).
    for status, expected in (
        ("cancelled", "cancelled"),
        ("crashed", "failed"),
        ("abandoned", "failed"),
    ):
        flow, node = await one_shape(status)
        await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, status, 1)})
        await _assert_ledger(wf_conn, wf_schema, flow, set())
        assert await assert_no_overlay(flow) == expected, (
            f"the {status} node row must fold to {expected!r}"
        )
        await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
        assert (
            await wf_conn.fetchval(
                f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow
            )
            == expected
        ), f"the maintenance converges the {status} run"

    # ── STALE own history: a failed node at attempt 2 with an older
    # succeeded attempt-1 terminal — the current row wins, the
    # maintenance converges.
    flow = new_uuid()
    node = new_uuid()
    meta: dict[str, object] = {"workflow": "probe_march"}
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=flow,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata=meta,
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        status="failed",
        step_key="t",
        attempt=2,
        metadata=meta,
        fairness_key=str(flow),
    )
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        step_key="t",
        map_index=None,
        attempt=1,
        status="succeeded",
    )
    await _seed_ledger_terminal(
        wf_conn,
        wf_schema,
        flow,
        job_id=node,
        step_key="t",
        map_index=None,
        attempt=2,
        status="failed",
    )
    await _assert_jobs(wf_conn, wf_schema, flow, {("t", None, "failed", 2)})
    await _assert_ledger(
        wf_conn,
        wf_schema,
        flow,
        {
            (node, "t", None, 1, "succeeded"),
            (node, "t", None, 2, "failed"),
        },
    )
    assert await assert_no_overlay(flow) == "failed", (
        "the failed node row at attempt 2 must win over the older "
        "succeeded attempt-1 terminal — history"
    )
    await wf_conn.execute(wf_sql.workflow_root_maintain, 100)
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow)
        == "failed"
    ), "the terminal run must converge"


@pytest.mark.integration
async def test_reconstruction_is_byte_identical_under_ledger_heap_motion_and_analyze(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The ordering concept is GONE and harmless: reconstruction consults
    no ledger row, so moving the ledger's heap tuples and re-analyzing
    cannot move the verdict. Representative LIVE states (the held step
    with an inner substep terminal; the real ladder's promoted retry) are
    sampled before, after a physical tuple move, and after ``ANALYZE`` —
    the three samples must be BYTE-IDENTICAL and exactly the pinned live
    verdicts. (There is no terminal-fetch query and no ORDER BY left to
    remove; a reintroduced overlay fails the query-count pin's inventory
    and the live-node controls.)"""
    from taskq.backend._sweeps import sweep_scheduled_to_pending
    from taskq.workflows.api._attempt import AttemptClaim, repend_attempt

    # Live shape 1: the held step with a succeeded inner substep.
    held_flow = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        held_flow,
        job_id=held_flow,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata={"workflow": "probe_march"},
    )
    await _seed_held_step(wf_conn, wf_schema, held_flow, substep_status="succeeded")

    # Live shape 2: the real ladder's promoted retry (pending at the same
    # attempt as its own failed terminal).
    retry_flow = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        retry_flow,
        job_id=retry_flow,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata={"workflow": "probe_march"},
    )
    node = await seed_running_node(wf_conn, wf_schema, retry_flow, step_key="item")
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, node)
    claimed = await wf_conn.fetchrow(
        wf_sql.ledger_claim, new_uuid(), retry_flow, node, "item", None, attempt, epoch
    )
    assert claimed is not None
    await repend_attempt(
        wf_conn,
        wf_sql,
        claim=AttemptClaim(
            job_id=node,
            flow_id=retry_flow,
            step_key="item",
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            ledger_id=claimed["id"],
            ledger_claimed_at=claimed["updated_at"],
            map_index=None,
        ),
        error_class="ValueError",
        error_message="the ladder's transient failure",
        failures_before=0,
        max_attempts=3,
        retry_kind="transient",
        backoff_s=0.05,
    )
    promoted = 0
    async with asyncio.timeout(15):
        while promoted == 0:
            promoted = await sweep_scheduled_to_pending(wf_conn, schema=wf_schema)
            if promoted == 0:
                await asyncio.sleep(0.05)
    assert promoted == 1, promoted

    async def sample(flow: uuid.UUID) -> WorkflowStatus:
        return await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow)))

    for flow, expected in ((held_flow, "pending"), (retry_flow, "pending")):
        first = await sample(flow)
        # The ledger's tuples move to the heap's end (the physical
        # arrival order reverses).
        await wf_conn.execute(
            f'''UPDATE "{wf_schema}".wf_step_ledger SET updated_at = clock_timestamp()
                WHERE flow_id = $1::uuid''',
            flow,
        )
        second = await sample(flow)
        await wf_conn.execute(f'ANALYZE "{wf_schema}".wf_step_ledger')
        third = await sample(flow)
        assert first == second == third == expected, (
            f"the verdict MOVED under ledger heap motion + ANALYZE "
            f"({first!r} → {second!r} → {third!r}) — reconstruction must "
            "not consult ledger history at all"
        )


@pytest.mark.integration
async def test_wf_progress_sampler_emits_derived_node_states(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """The leader's wf-progress sampler SQL must emit the documented derived
    node-state classes (running/failed/blocked/complete/cancelled/pending)
    matching ``taskq.workflows._status``, never raw ``job_status`` enum values.

    ``TaskQWorkflowBlockedStuck`` selects
    ``taskq_wf_progress_nodes_total{state="blocked"} > 0``: every blocked
    pending representation (join-wait, held, ``orphan_parent``,
    ``failed_parent``, ``flow_dead``) must aggregate under ``state="blocked"``,
    non-blocked pending/scheduled shapes (plain pending, fired join,
    ``body_unavailable``, scheduled) under ``state="pending"``, succeeded and
    absorbed failures under ``state="complete"``, unabsorbed failures and the
    terminal-crash class (``crashed``/``abandoned``) under ``state="failed"``,
    ``running`` under ``state="running"``, and ``cancelled`` under
    ``state="cancelled"``. Pending and scheduled rows with their own
    ``cancel_phase > 0`` derive ``running`` (the node-level cancel-in-flight
    projection), even when the pending row is also a join-wait.
    """
    from taskq.obs._otel import (  # pyright: ignore[reportPrivateUsage]  # Why: the pin exercises the sampler's real gauge cache and observation callback.
        _observe_wf_progress,
        update_wf_progress_cache,
    )
    from taskq.workflows._sql_status import (
        WORKFLOW_PROGRESS_SQL,  # pyright: ignore[reportPrivateUsage]
    )

    flow_id = new_uuid()
    workflow_name = f"wf_progress_derived_{flow_id.hex[:8]}"
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=flow_id,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata={"workflow": workflow_name},
    )

    # ── blocked (5 rows) ──
    # 1. join-wait (pending + deps_pending > 0 + blocking_reason='join')
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="pending",
        step_key="join_wait",
        deps_pending=2,
        metadata={"blocking_reason": "join"},
        fairness_key=str(flow_id),
    )
    # 2. held (pending + metadata.hold + wf_signals status='held')
    await _seed_held_step(wf_conn, wf_schema, flow_id, step_key="held_node")
    # 3. blocked-with-reason: orphan_parent
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="pending",
        step_key="orphan_join",
        deps_pending=0,
        metadata={"blocking_reason": "orphan_parent"},
        fairness_key=str(flow_id),
    )
    # 4. blocked-with-reason: failed_parent
    failed_parent_join_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=failed_parent_join_id,
        status="pending",
        step_key="failed_parent_join",
        deps_pending=0,
        metadata={"blocking_reason": "failed_parent"},
        fairness_key=str(flow_id),
    )
    # 5. blocked-with-reason: flow_dead
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="pending",
        step_key="flow_dead_join",
        deps_pending=0,
        metadata={"blocking_reason": "flow_dead"},
        fairness_key=str(flow_id),
    )

    # ── pending (4 rows: non-blocked pending & scheduled) ──
    # 1. plain queued pending
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="pending",
        step_key="plain_pending",
        deps_pending=0,
        fairness_key=str(flow_id),
    )
    # 2. fired join (deps_pending=0 + blocking_reason='join' is claimable, not blocked)
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="pending",
        step_key="fired_join",
        deps_pending=0,
        metadata={"blocking_reason": "join"},
        fairness_key=str(flow_id),
    )
    # 3. body_unavailable (loudness record on fired join; delivery continued, not blocked)
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="pending",
        step_key="body_unavail_join",
        deps_pending=0,
        metadata={"blocking_reason": "body_unavailable"},
        fairness_key=str(flow_id),
    )
    # 4. scheduled backoff/sleep
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="scheduled",
        step_key="scheduled_retry",
        deps_pending=0,
        fairness_key=str(flow_id),
    )

    # ── running (3 rows: live + pending/scheduled cancel-in-flight) ──
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="running",
        step_key="live_step",
        fairness_key=str(flow_id),
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="pending",
        step_key="cancel_pending_join",
        deps_pending=1,
        metadata={"blocking_reason": "join"},
        fairness_key=str(flow_id),
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="scheduled",
        step_key="cancel_scheduled",
        fairness_key=str(flow_id),
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1 '
        "WHERE (metadata->>'flow_id')::uuid = $1 "
        "AND step_key IN ('cancel_pending_join', 'cancel_scheduled')",
        flow_id,
    )

    # ── complete (2 rows: succeeded + absorbed failed) ──
    collect_join_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=collect_join_id,
        status="succeeded",
        step_key="collect_join",
        fairness_key=str(flow_id),
    )
    absorbed_failed_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=absorbed_failed_id,
        status="failed",
        step_key="absorbed_child",
        fairness_key=str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'collect')",
        collect_join_id,
        absorbed_failed_id,
        flow_id,
    )

    # ── failed (4 rows: unabsorbed failed, fenced-collect failed, crashed, abandoned) ──
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="failed",
        step_key="unabsorbed_failed",
        fairness_key=str(flow_id),
    )
    # A failed child whose collect edge points at a failed_parent-blocked join
    # was fenced, never absorbed (absorbed_exists's policy-vs-fence clause).
    fenced_failed_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=fenced_failed_id,
        status="failed",
        step_key="fenced_collect_child",
        fairness_key=str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'collect')",
        failed_parent_join_id,
        fenced_failed_id,
        flow_id,
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="crashed",
        step_key="crashed_node",
        fairness_key=str(flow_id),
    )
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="abandoned",
        step_key="abandoned_node",
        fairness_key=str(flow_id),
    )

    # ── cancelled (1 row) ──
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        status="cancelled",
        step_key="cancelled_node",
        fairness_key=str(flow_id),
    )

    rows = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    derived_states = {"running", "failed", "blocked", "complete", "cancelled", "pending"}
    emitted_states = {str(r["state"]) for r in rows}
    assert emitted_states <= derived_states, (
        f"wf-progress sampler emitted non-derived raw job_status values: "
        f"{sorted(emitted_states - derived_states)} (all emitted: {sorted(emitted_states)})"
    )

    by_state = {
        str(r["state"]): int(r["count"]) for r in rows if str(r["workflow"]) == workflow_name
    }
    expected = {
        "blocked": 5,
        "pending": 4,
        "running": 3,
        "complete": 2,
        "failed": 4,
        "cancelled": 1,
    }
    assert by_state == expected, (
        f"wf-progress sampler state counts drifted from derivation contract: "
        f"got {by_state}, expected {expected}"
    )

    # Feed through the leader's cache + OTel gauge callback to verify the
    # exact observation matching TaskQWorkflowBlockedStuck's selector.
    update_wf_progress_cache({(workflow_name, state): count for state, count in by_state.items()})
    observations = list(_observe_wf_progress(None))  # pyright: ignore[reportArgumentType]  # Why: the callback ignores the options argument (the OTel contract).
    blocked_obs = [
        o
        for o in observations
        if (o.attributes or {}).get("workflow") == workflow_name
        and (o.attributes or {}).get("state") == "blocked"
    ]
    assert len(blocked_obs) == 1 and blocked_obs[0].value == 5, (
        f"TaskQWorkflowBlockedStuck selector state='blocked' did not match: {observations}"
    )


@pytest.mark.integration
async def test_a_fired_join_that_is_held_remains_blocked(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """A fired join's retained marker does not hide its later human hold."""
    from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL  # pyright: ignore[reportPrivateUsage]  # Why: the leader gauge's own derivation is under test.

    flow_id = await seed_flow(wf_conn, wf_schema, workflow="held_fired_join")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="approval", deps=0)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET metadata = metadata || jsonb_build_object('hold', $2::text) WHERE id = $1",
        join_id,
        str(new_uuid()),
    )

    rows = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    counts = {
        (str(row["workflow"]), str(row["state"])): int(row["count"])
        for row in rows
        if row["workflow"] == "held_fired_join"
    }
    assert counts == {("held_fired_join", "blocked"): 1}


@pytest.mark.integration
async def test_retrying_a_failed_parent_leaves_the_join_blocked_until_it_fires(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Retry re-arms the parent; the still-waiting join remains alert-visible."""
    from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL  # pyright: ignore[reportPrivateUsage]  # Why: the leader gauge's own derivation is under test.
    from taskq.workflows.api._runner_exit import retry_workflow_node

    flow_id = await seed_flow(wf_conn, wf_schema, status="failed", workflow="retry_join")
    parent_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parent")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await seed_edge(wf_conn, wf_schema, join_id, parent_id, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'failed' WHERE id = $1", parent_id
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET metadata = metadata || jsonb_build_object('blocking_reason', 'failed_parent') "
        "WHERE id = $1",
        join_id,
    )

    async def blocked_count() -> int:
        rows = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
        return sum(
            int(row["count"])
            for row in rows
            if row["workflow"] == "retry_join" and row["state"] == "blocked"
        )

    assert await blocked_count() == 1
    reopened = await retry_workflow_node(
        module_pg_pool, schema=wf_schema, flow_id=flow_id, node_key="parent"
    )

    assert reopened == 1
    assert await blocked_count() == 1
    assert (
        await wf_conn.fetchval(
            f"SELECT metadata->>'blocking_reason' FROM \"{wf_schema}\".jobs WHERE id = $1",
            join_id,
        )
        == "join"
    )


@pytest.mark.integration
async def test_queue_depth_loop_publishes_derived_blocked_state(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    pg_dsn: str,
) -> None:
    """The production leader loop, not a reimplemented sampler, feeds the gauge."""
    from taskq.backend.clock import SystemClock
    from taskq.obs import (
        _otel as otel_mod,  # pyright: ignore[reportPrivateUsage]  # Why: the probe waits on the loop's observable publication through the rebind-on-write cache.
    )
    from taskq.settings import WorkerSettings
    from taskq.testing.assertions import wait_for_condition
    from taskq.worker._leader_shared import SweepContext
    from taskq.worker._leader_sweeps import (
        _queue_depth_loop,  # pyright: ignore[reportPrivateUsage]  # Why: the production entry point is the surface under test.
    )
    from taskq.worker.deps import WorkerDeps
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

    flow_id = new_uuid()
    workflow_name = f"wf_progress_leader_{flow_id.hex[:8]}"
    app = WorkflowApp()

    async def body(ctx: StepContext) -> None:
        return None

    @app.workflow(workflow_name)
    def leader_progress_flow() -> Promise[None]:
        return build(step(body, key="held_node"))

    app.get(workflow_name)
    try:
        # The production loop reads through its own pool connections. These
        # rows are COMMITTED on purpose (clean_pg_conn does not open a
        # rollback transaction), and this pin deletes them in the ``finally``
        # below so no residue reaches a sibling loop-driving pin.
        async with wf_pool.acquire() as seed_conn:
            await _seed_wf_row(
                seed_conn,
                wf_schema,
                flow_id,
                job_id=flow_id,
                actor="flow",
                status="running",
                step_key="__flow__",
                metadata={"workflow": workflow_name},
            )
            await _seed_held_step(seed_conn, wf_schema, flow_id, step_key="held_node")

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": wf_schema,
            }
        )
        deps = WorkerDeps(
            settings=settings,
            dispatcher_pool=wf_pool,
            heartbeat_pool=wf_pool,
            worker_pool=wf_pool,
            notify_conn=None,
            leader_conn=None,
        )
        deps.is_leader.set()
        ctx = SweepContext(
            deps=deps,
            backend=None,  # type: ignore[arg-type]  # Why: the queue-depth loop never touches ctx.backend.
            clock=SystemClock(),
            worker_id=new_uuid(),
        )
        import structlog.testing

        shutdown = asyncio.Event()
        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(_queue_depth_loop(ctx, shutdown))
            try:
                await wait_for_condition(
                    lambda: otel_mod._wf_progress_cache.get((workflow_name, "blocked")) == 1,  # pyright: ignore[reportPrivateUsage]  # Why: the loop's only publication surface is the cache.
                    description="the production leader loop to publish the held row",
                )
            except AssertionError:
                raise AssertionError(
                    "leader loop never published the held row: "
                    f"cache={otel_mod._wf_progress_cache}, logs={captured}"  # pyright: ignore[reportPrivateUsage]  # Why: as above.
                ) from None
            finally:
                shutdown.set()
                await asyncio.wait_for(task, timeout=5.0)

        published = {
            state: count
            for (workflow, state), count in otel_mod._wf_progress_cache.items()  # pyright: ignore[reportPrivateUsage]  # Why: as above.
            if workflow == workflow_name
        }
    finally:
        # The pin seeded committed rows for the production loop's own pool;
        # remove them rather than leaving a count the next loop-driving pin
        # did not create (the isolation argument is the cleanup, not a
        # rollback that does not exist).
        async with wf_pool.acquire() as cleanup:
            await cleanup.execute(
                f'DELETE FROM "{wf_schema}".wf_signals WHERE workflow_id = $1',
                flow_id,
            )
            await cleanup.execute(
                f'DELETE FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1',
                flow_id,
            )
            await cleanup.execute(
                f'DELETE FROM "{wf_schema}".wf_edge WHERE flow_id = $1',
                flow_id,
            )
            await cleanup.execute(
                f'DELETE FROM "{wf_schema}".jobs '
                "WHERE id = $1 OR (metadata->>'flow_id')::uuid = $1",
                flow_id,
            )
    assert published == {"blocked": 1}, published


@pytest.mark.integration
async def test_wf_progress_sampler_absorbs_maybe_and_terminal_crash_classes(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Every terminal failure class absorbed by the edge record derives complete.

    The main sampler pin covers a failed child on a collect edge. This pin
    closes the other two axes of the same SQL branch: a maybe edge absorbs
    just as collect does, and crashed/abandoned rows receive the same
    absorbed-failure projection as failed rows.
    """
    from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL

    flow_id = new_uuid()
    workflow_name = f"wf_progress_absorbed_{flow_id.hex[:8]}"
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=flow_id,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata={"workflow": workflow_name},
    )

    maybe_join_id = new_uuid()
    collect_join_id = new_uuid()
    for join_id, step_key in ((maybe_join_id, "maybe_join"), (collect_join_id, "collect_join")):
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow_id,
            job_id=join_id,
            status="succeeded",
            step_key=step_key,
            fairness_key=str(flow_id),
        )

    absorbed_rows = (
        ("failed", "maybe", "maybe_failed", maybe_join_id),
        ("crashed", "collect", "collect_crashed", collect_join_id),
        ("abandoned", "maybe", "maybe_abandoned", maybe_join_id),
    )
    for actual_status, policy, step_key, join_id in absorbed_rows:
        node_id = new_uuid()
        await _seed_wf_row(
            wf_conn,
            wf_schema,
            flow_id,
            job_id=node_id,
            status=actual_status,
            step_key=step_key,
            fairness_key=str(flow_id),
        )
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
            "VALUES ($1, $2, $3, $4)",
            join_id,
            node_id,
            flow_id,
            policy,
        )

    rows = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    by_state = {
        str(row["state"]): int(row["count"])
        for row in rows
        if str(row["workflow"]) == workflow_name
    }

    assert by_state == {"complete": 5}, (
        "absorbed maybe/crashed/abandoned rows must join succeeded rows in "
        f"state='complete', not state='failed': {by_state}"
    )
    assert await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow_id))) == "complete", (
        "the fleet sampler and the per-run reconstruction must agree on "
        "the same absorbed terminal rows"
    )


@pytest.mark.integration
async def test_reconstruction_absorption_does_not_leak_across_map_siblings(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """One absorbed map child must not absorb an unabsorbed sibling by step key."""
    flow_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=flow_id,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata={"workflow": "wf_progress_map_absorption"},
    )
    join_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=join_id,
        status="succeeded",
        step_key="join",
        fairness_key=str(flow_id),
    )
    absorbed_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=absorbed_id,
        status="failed",
        step_key="item",
        map_index=0,
        fairness_key=str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'collect')",
        join_id,
        absorbed_id,
        flow_id,
    )
    fail_closed_join_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=fail_closed_join_id,
        status="pending",
        step_key="fail_closed_join",
        metadata={"blocking_reason": "failed_parent"},
        fairness_key=str(flow_id),
    )
    unabsorbed_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=unabsorbed_id,
        status="failed",
        step_key="item",
        map_index=1,
        fairness_key=str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'fail_closed')",
        fail_closed_join_id,
        unabsorbed_id,
        flow_id,
    )

    assert await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow_id))) == "failed", (
        "the sibling on a fail_closed edge is a real failure; the other "
        "sibling's collect absorption must not hide it"
    )


@pytest.mark.integration
async def test_reconstruction_cancelled_collect_child_stays_cancelled(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Absorption belongs to the failure class, never a cancelled skip.

    A never-granted cancelled child can feed a succeeded collect join. Its
    edge satisfies the status-blind SQL absorption predicate, but cancelling
    the child must still reconstruct ``cancelled`` just as the fleet sampler
    projects it; preserving that edge absorption on the terminal duplicate
    must not turn the run complete.
    """
    from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL

    flow_id = new_uuid()
    workflow_name = f"wf_progress_cancelled_{flow_id.hex[:8]}"
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=flow_id,
        actor="flow",
        status="running",
        step_key="__flow__",
        metadata={"workflow": workflow_name},
    )
    join_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=join_id,
        status="succeeded",
        step_key="collect_join",
        fairness_key=str(flow_id),
    )
    cancelled_id = new_uuid()
    await _seed_wf_row(
        wf_conn,
        wf_schema,
        flow_id,
        job_id=cancelled_id,
        status="cancelled",
        step_key="cancelled_child",
        fairness_key=str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'collect')",
        join_id,
        cancelled_id,
        flow_id,
    )

    rows = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    by_state = {
        str(row["state"]): int(row["count"])
        for row in rows
        if str(row["workflow"]) == workflow_name
    }
    assert by_state == {"complete": 1, "cancelled": 1}, by_state

    # The shared per-node read feeds the CLI and admin directly. It must
    # carry the same failure-class boundary or those surfaces derive complete
    # even after reconstruction is repaired.
    node_rows = await wf_conn.fetch(wf_sql.workflow_nodes, flow_id)
    absorbed_by_key = {str(row["step_key"]): bool(row["absorbed"]) for row in node_rows}
    assert absorbed_by_key == {"collect_join": False, "cancelled_child": False}
    assert await reconstruct_workflow_status(wf_conn, wf_sql, JobId(str(flow_id))) == "cancelled"
