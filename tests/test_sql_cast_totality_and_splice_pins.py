# ruff: noqa: S608  # Why: the schema interpolation is the fixture's hashed per-module test identifier; every value is $-bound.
"""The cast-totality and splice-integrity laws of the shared maintenance estate.

Three properties the cancellation work leans on, checked against the migrated
schema rather than against the statement text:

1. **A malformed run link on a NODE row is unrepresentable.** ``jobs_wf_flow_nodes_idx``
   is a partial expression index on ``((metadata->>'flow_id')::uuid)`` whose predicate
   is ``step_key IS NOT NULL AND metadata ? 'flow_id'``. Every insert or update that
   makes a row match that predicate must therefore cast its free-form link to ``uuid``,
   so a node-shaped row carrying a non-uuid link cannot be stored. That is what makes
   the *unguarded* casts the loop statements still spell by hand
   (``LOOP_EXHAUST_SQL`` / ``LOOP_EXHAUST_BATCH_SQL``'s ``root_state`` re-read of the
   candidate's link) total: the only rows that can reach them are node rows, and a node
   row's link is a uuid by construction. A vanilla row is *not* covered by the index —
   which is exactly why the arm that scans the whole table (``LOOP_BUDGET_SWEEP_SQL``)
   has to guard the cast by value shape and restate the index's conjuncts.

2. **The loop counters read as "no cap" at every shape a caller can store.** The
   sweep's ``iteration`` / ``max_iterations`` guards must make the int cast total for
   *every* value ``jobs.enqueue(metadata=...)`` can persist — including the widest
   string the ``length <= 11`` leg admits, the int32 boundary in both directions, and
   the long-digit strings the length leg exists to refuse. A single raising value
   aborts the only enforcer of every loop's budget, on every pass, while the offending
   row stays ``running``.

3. **Every statement that splices ``WORKFLOW_NODE_ROW_SQL`` still parses, binds and
   executes.** The predicate rides ten statements across five modules; the sweep-1
   arms, the two heartbeat templates and the leader gauge have plan pins, and the
   workflow-side statements have bind pins, but ``drain_local_queue_to_pending``'s
   statement is monkeypatched out by every test that reaches the shutdown orchestrator,
   so its splice would ship on the strength of nobody having run it.

The loop/cancel statements' own bind and projection integrity lives in
``tests/test_wf_cancel_sql_statement_integrity.py``; this module covers the shapes that
file leaves out.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._sql import CANCEL_ESCALATION_SQL, POLL_CANCEL_FLAGS_SQL, READ_CANCEL_RECORD_SQL
from taskq.backend._sql_templates import render as render_templates
from taskq.backend._sweeps import _SWEEP_1_DEFERRAL_SQL, _SWEEP_1_SQL
from taskq.worker._leader_sweeps import _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE
from taskq.worker.heartbeat import (
    _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE,
    _SELECT_RUNNING_JOBS_SQL_TEMPLATE,
)
from taskq.workflows.api._sql_loop import (
    LOOP_BUDGET_SWEEP_SQL,
    LOOP_EXHAUST_BATCH_SQL,
    LOOP_EXHAUST_SQL,
    render_loop_sql,
)

pytestmark = pytest.mark.integration


async def _insert_job(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    *,
    step_key: str | None,
    metadata: dict[str, Any],
    status: str = "running",
    worker_id: Any | None = None,
    started_at: bool = True,
) -> None:
    """One row in the estate's own vocabulary.

    ``fairness_key`` is the flow link when one exists: ``jobs_wf_fairness_cohort_check``
    (migration 01.00.37) ties a linked row's fairness key to its link, so every seeded
    node row is a shape the check accepts.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "scheduled_at, started_at, locked_by_worker, lock_expires_at, step_key, "
        "metadata, fairness_key, budget_deadline) "
        "VALUES ($1, 'probe', 'default', '{}'::jsonb, $2::text::\"" + schema + '".job_status, '
        "0, 3, 'transient', now(), "
        "CASE WHEN $7::bool THEN now() ELSE NULL END, $3, "
        "CASE WHEN $3::uuid IS NULL THEN NULL ELSE now() + interval '1 hour' END, "
        "$4, $5::jsonb, $6::text, clock_timestamp() - interval '1 hour')",
        job_id,
        status,
        worker_id,
        step_key,
        json.dumps(metadata),
        metadata.get("flow_id"),
        started_at,
    )


async def test_a_node_row_with_a_malformed_flow_link_is_unrepresentable(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The partial index, not a guard, is what makes a node's link castable.

    This is the invariant the two ``root_state`` CTEs rely on when they re-read a
    candidate's link and cast it with no value-shape test. If the index's predicate
    or its expression ever stops covering the node population, those statements start
    aborting on a stored row rather than on a caller's input — and an aborted batch
    takes every other candidate in the pass with it.
    """
    node_id = new_uuid()
    with pytest.raises(asyncpg.exceptions.InvalidTextRepresentationError):
        await _insert_job(
            wf_conn,
            wf_schema,
            node_id,
            step_key="counter",
            metadata={"kind": "loop", "flow_id": "cohort-a"},
        )

    # The control: the SAME malformed link is legal on a vanilla row, which the
    # index's predicate excludes. That is the row the sweep's value-shape guard
    # exists for, and the reason a node-shaped cast may stay unguarded.
    vanilla_id = new_uuid()
    await _insert_job(
        wf_conn,
        wf_schema,
        vanilla_id,
        step_key=None,
        metadata={"kind": "loop", "flow_id": "cohort-a"},
    )
    stored = await wf_conn.fetchval(
        f"SELECT metadata->>'flow_id' FROM \"{wf_schema}\".jobs WHERE id = $1", vanilla_id
    )
    assert stored == "cohort-a", "the vanilla row's free-form link was refused or rewritten"


_COUNTER_CASES: tuple[tuple[Any, int | None], ...] = (
    # The widest string the `length <= 11` leg admits, with the sign: 11 characters,
    # inside bigint, outside int32.
    ("-9999999999", None),
    ("99999999999", None),
    # The int32 boundary in both directions (11 and 10 characters).
    ("-2147483648", -2147483648),
    ("2147483647", 2147483647),
    ("2147483648", None),
    # Digit strings the length leg exists to keep away from the bigint cast.
    ("000000000000", None),
    ("9223372036854775808", None),
    # Shapes that are not decimal integers at all.
    ("1e5", None),
    (" 5", None),
    ("-", None),
    ("0x10", None),
    (True, None),
    (1.5, None),
    ([1, 2], None),
    ({"a": 1}, None),
    (10**20, None),
)


@pytest.mark.parametrize(("counter_value", "expected"), _COUNTER_CASES)
async def test_the_loop_counters_read_as_no_cap_at_every_storable_shape(
    wf_conn: asyncpg.Connection, wf_schema: str, counter_value: Any, expected: int | None
) -> None:
    """No storable counter value may abort the budget wall.

    The row is a genuine loop NODE (non-root ``step_key``, a real run link) whose time
    budget has expired, so the sweep must still select it on the time wall while both
    counter columns read as the shape an absent counter already has.
    """
    flow_id = new_uuid()
    loop_id = new_uuid()
    await _insert_job(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="__flow__",
        metadata={"flow_id": str(flow_id), "workflow": "probe"},
        started_at=False,
    )
    await _insert_job(
        wf_conn,
        wf_schema,
        loop_id,
        step_key="counter",
        metadata={
            "kind": "loop",
            "flow_id": str(flow_id),
            "iteration": counter_value,
            "max_iterations": counter_value,
        },
    )

    loops = await wf_conn.fetch(render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema), 100)

    assert [row["id"] for row in loops] == [loop_id], (
        "the expired-budget loop node was not selected exactly once: the counter guard "
        f"aborted the pass or dropped the row for iteration={counter_value!r}"
    )
    assert loops[0]["iteration"] == expected, (
        f"iteration {counter_value!r} read as {loops[0]['iteration']!r}, expected {expected!r}"
    )
    assert loops[0]["max_iterations"] == expected, (
        f"max_iterations {counter_value!r} read as {loops[0]['max_iterations']!r}, "
        f"expected {expected!r}"
    )


async def test_every_spliced_maintenance_statement_prepares(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """Each ``WORKFLOW_NODE_ROW_SQL`` splice must be a statement the engine accepts.

    ``conn.prepare`` parses, rewrites and plans the exact text production submits, so a
    splice that lands in the wrong clause, leaves its token in the string, or makes an
    unqualified column ambiguous fails here instead of on the maintenance tick it runs
    on. The unqualified ``metadata`` / ``step_key`` references the fragment carries are
    the substance: every one of these statements must resolve them against its own
    ``jobs`` alias without a name collision.
    """
    templates = render_templates(wf_schema)
    statements: dict[str, str] = {
        "sweep_1": _SWEEP_1_SQL.format(schema=wf_schema),
        "sweep_1_deferral": _SWEEP_1_DEFERRAL_SQL.format(schema=wf_schema),
        "reconcile_lost_claims": _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE.format(schema=wf_schema),
        "select_running_jobs": _SELECT_RUNNING_JOBS_SQL_TEMPLATE.format(schema=wf_schema),
        "running_lease_expired": _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE.format(schema=wf_schema),
        "mark_snoozed": templates.mark_snoozed,
        "mark_retry": templates.mark_retry,
        "mark_retry_after_consume_true": templates.mark_retry_after_consume_true,
        "mark_retry_after_consume_false": templates.mark_retry_after_consume_false,
        "mark_interrupted": templates.mark_interrupted,
        "mark_cancelled": templates.mark_cancelled,
        "mark_failed": templates.mark_failed,
        # The read half of the cancel record (both statements share one projection).
        "poll_cancel_flags": POLL_CANCEL_FLAGS_SQL.format(schema=wf_schema),
        "read_cancel_record": READ_CANCEL_RECORD_SQL.format(schema=wf_schema),
        "cancel_escalation": CANCEL_ESCALATION_SQL.format(schema=wf_schema),
        # The loop statements whose casts this module's other tests exercise.
        "loop_budget_sweep": render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema),
        "loop_exhaust": render_loop_sql(LOOP_EXHAUST_SQL, wf_schema),
        "loop_exhaust_batch": render_loop_sql(LOOP_EXHAUST_BATCH_SQL, wf_schema),
    }
    failures: list[str] = []
    for name, sql in statements.items():
        # The two spellings the estate splices (a comment may mention the
        # constant's name; the brace TOKEN is what must be gone).
        for token in ("{workflow_node}", "{WORKFLOW_NODE_ROW_SQL}"):
            assert token not in sql, f"{name} still carries its splice token {token}"
        try:
            await wf_conn.prepare(sql)
        except Exception as exc:  # Why: the report names every failing statement at once.
            failures.append(f"{name}: {type(exc).__name__}: {exc}")
    assert not failures, "statements production submits do not prepare: " + "; ".join(failures)


async def test_the_shutdown_drain_statement_re_pends_a_claim_and_spares_a_cancel_marked_node(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """``drain_local_queue_to_pending``'s spliced predicate, executed.

    Every test that reaches the shutdown orchestrator replaces this function with a
    double, so its statement — the one place the drain's new workflow-node exclusion
    lives — has never run against the engine. Two rows make the contract observable in
    one pass: a vanilla claim is handed back to the fleet, and a workflow NODE carrying
    the pre-column cancel mark stays ``running`` for the workflow estate's own recovery
    (a generic re-pend would route a cancelled node back through dispatch).
    """
    from taskq.worker import shutdown as shutdown_mod

    worker_id = new_uuid()
    flow_id = new_uuid()
    vanilla_id = new_uuid()
    node_id = new_uuid()
    await _insert_job(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="__flow__",
        metadata={"flow_id": str(flow_id), "workflow": "probe"},
        started_at=False,
    )
    await _insert_job(
        wf_conn, wf_schema, vanilla_id, step_key=None, metadata={}, worker_id=worker_id
    )
    await _insert_job(
        wf_conn,
        wf_schema,
        node_id,
        step_key="counter",
        metadata={"flow_id": str(flow_id), "cancel_phase": "cooperative"},
        worker_id=worker_id,
    )

    deps = SimpleNamespace(
        settings=SimpleNamespace(schema_name=wf_schema),
        active_jobs=SimpleNamespace(held_claims=list),
        disowned_jobs=set(),
        dispatcher_pool=wf_pool,
    )
    re_pended = await shutdown_mod.drain_local_queue_to_pending(
        deps, worker_id, call_site="draining_phase"
    )

    assert re_pended == 1, (
        "the drain's hand-back did not match exactly the vanilla claim "
        f"(rowcount {re_pended}): the workflow-node exclusion is wrong or the statement "
        "was refused"
    )
    rows = await wf_conn.fetch(
        f'SELECT id, status::text AS status, locked_by_worker FROM "{wf_schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        [vanilla_id, node_id],
    )
    by_id = {row["id"]: row for row in rows}
    assert by_id[vanilla_id]["status"] == "pending", "the vanilla claim was not handed back"
    assert by_id[vanilla_id]["locked_by_worker"] is None
    assert by_id[node_id]["status"] == "running", (
        "the drain re-pended a cancel-marked workflow node: the generic hand-back would "
        "route the cancelled node back through dispatch"
    )
    assert by_id[node_id]["locked_by_worker"] == worker_id


def _plan_nodes(plan: Any) -> list[dict[str, Any]]:
    """Every node of one ``EXPLAIN (FORMAT JSON)`` result, flattened."""
    entry = plan[0] if isinstance(plan, list) else json.loads(plan)[0]
    nodes: list[dict[str, Any]] = []

    def walk(node: dict[str, Any]) -> None:
        nodes.append(node)
        for child in node.get("Plans", []) or []:
            walk(child)

    walk(entry["Plan"])
    return nodes


async def test_the_cancelled_claim_recovery_read_is_index_bounded(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The recovery arm's candidate read must not walk the fleet table.

    ``CANCELLED_CLAIM_CANDIDATES_SQL`` is the ONLY owner of a cancel-marked workflow
    node past the grace ladder, and it runs on every leader maintenance tick. Its
    predicate is an ``OR`` of two row-dependent deadlines, so no range index can serve
    it; what must bound the scan is the live-step partial index
    (``jobs_wf_active_step_idx``, ``WHERE status IN ('pending', 'scheduled',
    'running') AND step_key IS NOT NULL AND metadata ? 'flow_id'``) whose
    conjuncts the statement restates. The seed is the estate's
    fleet ratio — a handful of eligible nodes among thousands of rows that must not
    match — because on a dense-fleet fixture a ``jobs_pkey`` walk with the whole
    predicate in ``Filter`` would look acceptable.
    """
    from datetime import timedelta

    from taskq.workflows.engine import render_workflow_sql

    history_rows = 20_000
    running_vanilla_rows = 20_000
    expired_nodes = 25

    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, queue, actor, payload, max_attempts, retry_kind, metadata, status) "
        "SELECT gen_random_uuid(), 'default', 'history_seed', '{}'::jsonb, 1, "
        "'non_retryable', '{}'::jsonb, 'succeeded' FROM generate_series(1, $1)",
        history_rows,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, queue, actor, payload, max_attempts, retry_kind, metadata, status, "
        "started_at, locked_by_worker, lock_expires_at) "
        "SELECT gen_random_uuid(), 'default', 'vanilla_seed', '{}'::jsonb, 1, "
        "'non_retryable', '{}'::jsonb, 'running', now(), gen_random_uuid(), "
        "clock_timestamp() + interval '1 hour' FROM generate_series(1, $1)",
        running_vanilla_rows,
    )
    flow_id = new_uuid()
    await _insert_job(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="__flow__",
        metadata={"flow_id": str(flow_id), "workflow": "probe"},
        started_at=False,
    )
    for _ in range(expired_nodes):
        node_id = new_uuid()
        await _insert_job(
            wf_conn,
            wf_schema,
            node_id,
            step_key="counter",
            metadata={
                "flow_id": str(flow_id),
                "kind": "loop",
                "cancel_phase": "cooperative",
            },
            worker_id=new_uuid(),
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1, '
            "lock_expires_at = clock_timestamp() - interval '1 hour' WHERE id = $1",
            node_id,
        )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')

    wsql = render_workflow_sql(wf_schema)
    grace = timedelta(seconds=1)
    candidates = await wf_conn.fetch(wsql.cancelled_claim_candidates, grace, grace, 200)
    assert len(candidates) == expired_nodes, (
        "the fixture's eligible population is not what the plan below describes: "
        f"{len(candidates)} candidates"
    )

    plan = await wf_conn.fetchval(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + wsql.cancelled_claim_candidates,
        grace,
        grace,
        200,
    )
    nodes = _plan_nodes(plan)
    type_counts = [node.get("Node Type") for node in nodes]
    seq_scans = [
        node
        for node in nodes
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs"
    ]
    assert not seq_scans, (
        "the cancelled-claim recovery read seq-scans the fleet table on every leader "
        f"tick (it must stay inside the node partial index): {type_counts}"
    )
    node_scans = [node for node in nodes if node.get("Index Name") == "jobs_wf_active_step_idx"]
    assert node_scans, (
        "the recovery read does not walk jobs_wf_active_step_idx — its node conjuncts no "
        f"longer bound the population (nodes: {type_counts})"
    )
    assert node_scans[0]["Actual Rows"] == expired_nodes, (
        "the index scan returned more rows than the eligible population: "
        f"{node_scans[0]['Actual Rows']}"
    )
