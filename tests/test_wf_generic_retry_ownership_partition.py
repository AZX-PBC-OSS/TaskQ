# ruff: noqa: S608  # Why: every schema interpolation is the fixture-validated per-module identifier; every caller value is $N-bound.
"""Generic retry ownership partition: a workflow graph node and a ``__flow__``
root are re-armed by the workflow retry door, never by the generic job retry,
while ``wf_after_terminal_effect`` leaves, ``loop.escalation`` rows, and vanilla
jobs carrying a coincidental ``metadata.flow_id`` stay generic.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
from typer.testing import CliRunner

from taskq import WorkflowRetryRequiredError
from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.backend._sql_fragments import (
    WORKFLOW_CANCEL_EXCLUDED_ROW_SQL,
    WORKFLOW_RETRY_EXCLUDED_ROW_SQL,
    workflow_cancel_excluded_row,
    workflow_retry_excluded_row,
)
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.cli import app
from taskq.testing.assertions import plain_cli_output
from taskq.testing.settings import make_integration_settings
from taskq.workflows import retry_workflow_node
from tests._wf_fixtures import (
    seed_edge,
    seed_flow,
    seed_join,
    seed_ledger_claim,
    seed_running_node,
)

pytestmark = pytest.mark.integration

runner = CliRunner()

_GRACE = timedelta(seconds=0)


class _BackendDeps:
    """Minimal pool/settings holder for PostgresBackend retry operations."""

    def __init__(self, settings: Any, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.dispatcher_pool = pool
        self.heartbeat_pool = pool


def _backend(pool: asyncpg.Pool, dsn: str, schema: str) -> PostgresBackend:
    return PostgresBackend(
        deps=_BackendDeps(make_integration_settings(dsn, SCHEMA_NAME=schema), pool),  # pyright: ignore[reportArgumentType]  # Why: satisfies the pool/settings surface PostgresBackend's retry statements read.
        clock=SystemClock(),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )


async def _seed_terminal_node(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    *,
    step_key: str,
    metadata: Mapping[str, object] | None = None,
) -> JobId:
    """A failed workflow node carrying a flow link and an episode's leftovers."""
    job_id = JobId(new_uuid())
    meta = {"flow_id": str(flow_id), **(metadata or {})}
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "step_key, metadata, fairness_key, finished_at, error_class, error_message) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 'failed', 1, 3, 'transient', $2, "
        "$3::jsonb, $4, clock_timestamp(), 'ValueError', 'boom')",
        job_id,
        step_key,
        json.dumps(meta),
        # `jobs_wf_fairness_cohort_check`: a linked row's cohort stamp IS its
        # flow link, whatever its step_key.
        str(flow_id),
    )
    return job_id


async def _seed_vanilla_job(conn: asyncpg.Connection, schema: str) -> JobId:
    """A vanilla terminal job whose free-form metadata carries a ``flow_id``."""
    job_id = JobId(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "step_key, metadata, fairness_key, finished_at) "
        "VALUES ($1, 'vanilla', 'default', '{}'::jsonb, 'failed', 1, 3, 'transient', "
        "NULL, $2::jsonb, 'user-cohort-1', clock_timestamp())",
        job_id,
        json.dumps({"flow_id": "user-cohort-1"}),
    )
    return job_id


def _decode_meta(raw: object) -> dict[str, Any]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


#: Every column a generic retry would write, captured before a refusal to prove
#: the refused statement applied to nothing.
_ROW_COLUMNS = (
    "status",
    "attempt",
    "max_attempts",
    "scheduled_at",
    "finished_at",
    "result",
    "result_size_bytes",
    "result_expires_at",
    "error_class",
    "error_message",
    "error_traceback",
    "schedule_to_close",
    "cancel_phase",
    "cancel_requested_at",
    "assignment_routed",
    "metadata",
)


async def _row_snapshot(conn: asyncpg.Connection, schema: str, job_id: JobId) -> dict[str, Any]:
    row = await conn.fetchrow(
        f'SELECT {", ".join(_ROW_COLUMNS)} FROM "{schema}".jobs WHERE id = $1', job_id
    )
    assert row is not None
    snapshot = dict(row)
    snapshot["status"] = str(snapshot["status"])
    snapshot["metadata"] = _decode_meta(snapshot["metadata"])
    return snapshot


async def test_generic_retry_refuses_a_terminal_workflow_node_and_its_root_without_mutating_them(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A terminal node and a terminal ``__flow__`` root are refused, un-mutated.

    The refusal carries the row shape the operator door needs to redirect on
    (the node's step key and its run), and neither row's retry-writable columns
    move: a re-pend that skipped the root lock, the closure reopen, and the
    run-epoch advance is the corruption the partition exists to stop.
    """
    flow_id = await seed_flow(wf_conn, wf_schema, status="failed")
    node = await _seed_terminal_node(wf_conn, wf_schema, flow_id, step_key="source")
    # Make every write the refused statement could attempt observable. In
    # particular, NULL-to-NULL snapshots cannot prove the result/error/deadline
    # clears did not run.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = $2::jsonb, result_size_bytes = 17, '
        "result_expires_at = clock_timestamp() + interval '1 hour', "
        "error_traceback = 'spent traceback', "
        "schedule_to_close = clock_timestamp() - interval '1 hour', "
        "cancel_phase = 2, cancel_requested_at = clock_timestamp(), "
        "attempt = 1, max_attempts = 1, "
        "finished_at = COALESCE(finished_at, clock_timestamp()), "
        "error_class = COALESCE(error_class, 'SpentError'), "
        "error_message = COALESCE(error_message, 'spent failure'), "
        "assignment_routed = false WHERE id = ANY($1::uuid[])",
        [node, flow_id],
        json.dumps({"spent": True}),
    )
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    node_before = await _row_snapshot(wf_conn, wf_schema, node)
    root_before = await _row_snapshot(wf_conn, wf_schema, flow_id)

    with pytest.raises(WorkflowRetryRequiredError) as node_exc:
        await backend.retry_job(node)
    assert node_exc.value.step_key == "source", node_exc.value.step_key
    assert node_exc.value.flow_id == str(flow_id), (
        f"the node's refusal must name its run {flow_id}, not the node: {node_exc.value}"
    )
    assert str(flow_id) in str(node_exc.value)
    assert "taskq flows retry" in str(node_exc.value), (
        f"the refusal must name the node retry verb: {node_exc.value}"
    )

    with pytest.raises(WorkflowRetryRequiredError) as root_exc:
        await backend.retry_job(flow_id)
    assert root_exc.value.step_key == "__flow__"
    assert root_exc.value.flow_id == str(flow_id), "the root refusal must name its own run"
    assert "start a new run" in str(root_exc.value), (
        f"the root refusal must say the root is not a node retry: {root_exc.value}"
    )
    assert "retry_workflow_node" in str(root_exc.value), (
        f"the root refusal must name the Python node-retry door too: {root_exc.value}"
    )

    assert await _row_snapshot(wf_conn, wf_schema, node) == node_before
    assert await _row_snapshot(wf_conn, wf_schema, flow_id) == root_before
    events = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".job_events WHERE job_id = ANY($1::uuid[])',
        [node, flow_id],
    )
    assert events == 0, "a refused generic retry must write no job_events row"


async def test_generic_retry_refuses_a_live_workflow_node_leaving_its_claim_and_dependents(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A non-terminal graph node is also refused, not silently a ``False``.

    The operator doors pre-check terminal status, so this shape arrives through a
    direct backend call or a race. The row is graph-owned either way: the refusal
    names the run, and the ledger claim and the dependent join it still owes stay
    exactly as the workflow engine left them.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parked")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await seed_edge(wf_conn, wf_schema, child_id=join_id, parent_id=node_id, flow_id=flow_id)
    ledger_id, _claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="parked",
        attempt=1,
        epoch=0,
    )
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    with pytest.raises(WorkflowRetryRequiredError) as exc:
        await backend.retry_job(node_id)

    assert exc.value.flow_id == str(flow_id)
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node_id
        )
        == "running"
    ), "a refused retry must not re-pend the live node"
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1', ledger_id
        )
        == "running"
    ), "a refused retry must not settle or fence the node's ledger claim"
    assert (
        await wf_conn.fetchval(
            f'SELECT deps_pending::int FROM "{wf_schema}".jobs WHERE id = $1', join_id
        )
        == 1
    ), "a refused retry must not touch the dependent join's wait"


async def test_generic_retry_refuses_but_the_node_retry_recovers_a_failed_parent_join_wedge(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The failed-parent wedge's regression: only the workflow retry reaches it.

    Re-pending a failed parent generically leaves the downstream fail_closed join
    stamped ``blocking_reason='failed_parent'`` forever. The generic verb now
    refuses the row outright, and the workflow retry door re-arms the parent AND
    clears the stamp in the same transaction.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    parent = await _seed_terminal_node(wf_conn, wf_schema, flow_id, step_key="src.parent")
    join = await seed_join(wf_conn, wf_schema, flow_id, step_key="src.join", deps=1)
    await seed_edge(wf_conn, wf_schema, child_id=join, parent_id=parent, flow_id=flow_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET deps_pending = 0, '
        "metadata = jsonb_set(metadata, '{blocking_reason}', '\"failed_parent\"') "
        "WHERE id = $1",
        join,
    )
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    with pytest.raises(WorkflowRetryRequiredError):
        await backend.retry_job(parent)
    stuck = _decode_meta(
        await wf_conn.fetchval(f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', join)
    )
    assert stuck.get("blocking_reason") == "failed_parent", (
        f"the generic refusal must leave the parent failed and the join wedged: {stuck}"
    )

    reopened = await retry_workflow_node(
        wf_pool, schema=wf_schema, flow_id=flow_id, node_key="src.parent"
    )
    assert reopened >= 1, "the node retry must re-arm the failed parent"
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', parent)
        == "pending"
    )
    cleared = _decode_meta(
        await wf_conn.fetchval(f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', join)
    )
    assert cleared.get("blocking_reason") == "join", (
        f"the node retry must clear the failed_parent stamp: {cleared}"
    )
    assert "failed_parent" not in cleared


async def test_generic_retry_re_arms_an_after_terminal_effect_leaf_and_strips_its_episode(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A post-terminal obligation leaf is outside the graph, so it stays generic.

    The retry re-pends it, clears the spent terminal columns and the prior
    episode's reservation/park keys, and keeps the ``wf_after_terminal_effect``
    marker that makes it the leaf it is.
    """
    flow_id = await seed_flow(wf_conn, wf_schema, status="failed")
    leaf = await _seed_terminal_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="after_term",
        metadata={
            "wf_after_terminal_effect": True,
            "wf_emit_reservation": {"version": 1, "width": 2},
            "blocking_reason": "join",
            "wf_deferral": {"signal": "EmitBackpressure", "consume_budget": False},
        },
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = $2::jsonb, '
        "result_expires_at = clock_timestamp() + interval '1 hour' WHERE id = $1",
        leaf,
        json.dumps({"ok": True}),
    )
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    assert await backend.retry_job(leaf) is True

    row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, result, result_expires_at, finished_at, error_class, "
        f'metadata FROM "{wf_schema}".jobs WHERE id = $1',
        leaf,
    )
    assert row is not None
    assert row["status"] == "pending"
    assert row["result"] is None and row["result_expires_at"] is None
    assert row["finished_at"] is None and row["error_class"] is None
    meta = _decode_meta(row["metadata"])
    assert meta["wf_after_terminal_effect"] is True, meta
    assert meta["flow_id"] == str(flow_id), meta
    for banned in ("wf_emit_reservation", "blocking_reason", "wf_deferral"):
        assert banned not in meta, (banned, meta)


async def test_generic_retry_re_arms_a_loop_escalation_row(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The loop escalation row is the one graph-linked shape generic retry keeps.

    Generic cancel still refuses this non-ordinary member, but the dispatch
    fence admits it under a terminal run, so re-pending it is not the
    pending-node-under-a-dead-root wedge. The workflow node retry can re-arm the
    row without reopening its run; generic retry remains supported too.
    """
    flow_id = await seed_flow(wf_conn, wf_schema, status="failed")
    escalation = await _seed_terminal_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="loop.escalation",
        metadata={"wf_emit_reservation": {"version": 1, "width": 1}},
    )
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    assert await backend.retry_job(escalation) is True

    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        escalation,
    )
    assert row is not None and row["status"] == "pending"
    assert "wf_emit_reservation" not in _decode_meta(row["metadata"])


async def test_generic_retry_re_arms_a_vanilla_job_with_a_coincidental_flow_id(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A vanilla job is never a workflow row, whatever its metadata says."""
    vanilla = await _seed_vanilla_job(wf_conn, wf_schema)
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    assert await backend.retry_job(vanilla) is True
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', vanilla
        )
        == "pending"
    )


#: Every graph-linked shape below carries a real uuid flow link: the
#: ``jobs_wf_flow_nodes_idx`` partial index casts ``metadata->>'flow_id'`` to
#: uuid, so a placeholder string is not a legal workflow row.
_PARITY_FLOW_ID = str(new_uuid())
_TENANT_COHORT = "user-cohort-1"

#: Every row shape either predicate can see, seeded once and classified by both
#: the PostgreSQL fragments and their Python projections.
_PARITY_SHAPES: list[tuple[str, str, str | None, dict[str, Any], bool, bool]] = [
    # name, status, step_key, metadata, retry_excluded, cancel_excluded
    ("vanilla_clean", "pending", None, {}, False, False),
    ("vanilla_coincidental_flow_id", "pending", None, {"flow_id": _TENANT_COHORT}, False, False),
    ("pending_graph_node", "pending", "source", {"flow_id": _PARITY_FLOW_ID}, True, True),
    ("scheduled_graph_node", "scheduled", "source", {"flow_id": _PARITY_FLOW_ID}, True, True),
    ("running_graph_node", "running", "source", {"flow_id": _PARITY_FLOW_ID}, True, True),
    ("pending_flow_root", "pending", "__flow__", {"flow_id": _PARITY_FLOW_ID}, True, True),
    ("running_flow_root", "running", "__flow__", {"flow_id": _PARITY_FLOW_ID}, True, True),
    (
        "after_terminal_effect_leaf",
        "pending",
        "after_term",
        {"flow_id": _PARITY_FLOW_ID, "wf_after_terminal_effect": True},
        False,
        False,
    ),
    ("loop_escalation", "pending", "loop.escalation", {"flow_id": _PARITY_FLOW_ID}, False, True),
    ("step_key_without_flow_id", "pending", "orphan", {}, False, False),
]


async def test_the_retry_predicate_matches_its_python_twin_and_stays_a_cancel_subset(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """Pin the retry fragment, its twin, and the deliberate cancel asymmetry.

    The admin job page decides whether to offer the generic retry form from the
    Python projection; the backend decides whether to refuse from the SQL
    fragment. The two must agree row for row, and the retry partition must be a
    strict subset of the cancel partition differing on exactly one shape: the
    ``loop.escalation`` row, cancelled only as a run and retryable generically.
    """
    seeded: dict[str, tuple[str | None, dict[str, Any], bool, bool]] = {}
    for name, status, step_key, metadata, retry_excluded, cancel_excluded in _PARITY_SHAPES:
        job_id = str(JobId(new_uuid()))
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs '
            "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
            "metadata, fairness_key) "
            "VALUES ($1, $2, 'default', '{}'::jsonb, $3, 3, 'transient', $4, "
            "$5::jsonb, $6)",
            job_id,
            f"parity-{name}",
            status,
            step_key,
            json.dumps(metadata),
            # `jobs_wf_fairness_cohort_check`: a linked row's cohort stamp IS
            # its flow link, whatever its step_key.
            str(metadata["flow_id"]) if "flow_id" in metadata else None,
        )
        seeded[job_id] = (step_key, metadata, retry_excluded, cancel_excluded)

    rows = await wf_conn.fetch(
        f"SELECT id::text AS id, step_key, metadata, "
        f"{WORKFLOW_RETRY_EXCLUDED_ROW_SQL} AS retry_excluded, "
        f"{WORKFLOW_CANCEL_EXCLUDED_ROW_SQL} AS cancel_excluded "
        f'FROM "{wf_schema}".jobs WHERE id = ANY($1::uuid[]) ORDER BY id',
        list(seeded),
    )
    assert {row["id"] for row in rows} == set(seeded)

    for row in rows:
        step_key, metadata, expected_retry, expected_cancel = seeded[str(row["id"])]
        # Do not coerce with bool(): SQL UNKNOWN would otherwise pass as the
        # expected False even though NOT UNKNOWN rejects the row in the write.
        sql_retry = row["retry_excluded"]
        sql_cancel = row["cancel_excluded"]
        assert sql_retry is expected_retry, (
            f"{row['id']}: the retry fragment says {sql_retry}, expected {expected_retry}"
        )
        assert sql_cancel is expected_cancel, (
            f"{row['id']}: the cancel fragment says {sql_cancel}, expected {expected_cancel}"
        )
        assert workflow_retry_excluded_row(step_key, metadata) is sql_retry, (
            f"{row['id']}: the Python retry projection disagrees with the SQL fragment; "
            "the page and the backend refusal would diverge"
        )
        assert workflow_cancel_excluded_row(step_key, metadata) is sql_cancel, (
            f"{row['id']}: the Python cancel projection disagrees with the SQL fragment"
        )
        assert not sql_retry or sql_cancel, (
            f"{row['id']}: the retry partition must be a subset of the cancel partition"
        )
        assert _decode_meta(row["metadata"]) == metadata


async def test_the_cli_retry_refusal_is_the_backends_own_refusal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_schema: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq job retry`` on a terminal workflow node refuses end to end.

    The CLI opens its real client against the real schema, so this pins the
    wiring the fake-client unit test cannot: the backend's refusal propagates
    through ``TaskQ.retry_job`` to a non-zero exit, and the row is left alone.
    """
    schema = module_pg_schema.schema_name
    flow_id = await seed_flow(wf_conn, wf_schema, status="failed")
    run_id = str(flow_id)
    node = await _seed_terminal_node(wf_conn, wf_schema, flow_id, step_key="source")

    monkeypatch.setenv("TASKQ_PG_DSN", module_pg_schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    result = await asyncio.to_thread(lambda: runner.invoke(app, ["job", "retry", str(node)]))

    assert result.exit_code == 1, (
        "a refused retry must exit non-zero, or a scripted retry reads it as done: "
        f"{result.stdout!r}"
    )
    stderr = plain_cli_output(result.stderr)
    assert run_id in stderr, f"the refusal must name the run that owns the node: {stderr!r}"
    assert "taskq flows retry" in stderr, (
        f"the refusal must name the verb that owns the row: {stderr!r}"
    )
    assert result.exception is None or isinstance(result.exception, SystemExit), (
        f"the refusal must not surface as a traceback: {result.exception!r}"
    )
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node)
        == "failed"
    ), "the refused generic retry mutated the node's row"
