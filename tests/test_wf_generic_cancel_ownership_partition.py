# ruff: noqa: S608  # Why: every schema interpolation is the fixture-validated per-module identifier; every caller value is $N-bound.
"""Generic cancel ownership partition: workflow nodes and flow roots belong to
the workflow cancel door, while ``wf_after_terminal_effect`` leaves and vanilla
jobs carrying a coincidental ``metadata.flow_id`` stay generic.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq import WorkflowCancellationRequiredError
from taskq._ids import new_uuid
from taskq.backend._protocol import JobFilter, JobId
from taskq.backend._sql_fragments import (
    WORKFLOW_CANCEL_EXCLUDED_ROW_SQL,
    workflow_cancel_excluded_row,
)
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.testing.settings import make_integration_settings
from tests._wf_fixtures import (
    seed_edge,
    seed_flow,
    seed_join,
    seed_ledger_claim,
    seed_running_node,
)

pytestmark = pytest.mark.integration

_GRACE = timedelta(seconds=0)


class _BackendDeps:
    """Minimal pool/settings holder for PostgresBackend cancel operations."""

    def __init__(self, settings: Any, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.dispatcher_pool = pool
        self.heartbeat_pool = pool


def _backend(pool: asyncpg.Pool, dsn: str, schema: str) -> PostgresBackend:
    return PostgresBackend(
        deps=_BackendDeps(make_integration_settings(dsn, SCHEMA_NAME=schema), pool),  # pyright: ignore[reportArgumentType]  # Why: satisfies the pool/settings surface PostgresBackend's cancel statements read.
        clock=SystemClock(),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )


async def _seed_parked_node_with_dependent(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId, JobId, JobId]:
    """Seed a running flow root, a parked scheduled node with an awaited ledger
    claim, and its join-wait dependent."""
    flow_id = await seed_flow(conn, schema)
    node_id = await seed_running_node(conn, schema, flow_id, step_key="parked")
    join_id = await seed_join(conn, schema, flow_id, step_key="join", deps=1)
    await seed_edge(conn, schema, child_id=join_id, parent_id=node_id, flow_id=flow_id)
    row = await conn.fetchrow(
        f"SELECT attempt::int AS attempt, claim_epoch::int AS claim_epoch "
        f'FROM "{schema}".jobs WHERE id = $1',
        node_id,
    )
    assert row is not None
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $$scheduled$$, '
        "locked_by_worker = NULL, lock_expires_at = NULL, last_heartbeat_at = NULL, "
        "cancel_phase = 0, cancel_requested_at = NULL, attempt = 0, "
        "scheduled_at = clock_timestamp(), metadata = (metadata - 'wf_emit_reservation') "
        "|| $2::jsonb WHERE id = $1",
        node_id,
        json.dumps(
            {
                "blocking_reason": "backpressure",
                "wf_deferral": {
                    "signal": "EmitBackpressure",
                    "consume_budget": False,
                    "attempt": 0,
                },
                "wf_emit_backpressure": {
                    "version": 1,
                    "page_width": 1,
                    "bound": 8,
                    "outstanding": 8,
                },
            }
        ),
    )
    ledger_id, _claimed_at = await seed_ledger_claim(
        conn,
        schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="parked",
        attempt=int(row["attempt"]),
        epoch=int(row["claim_epoch"]),
    )
    await conn.execute(
        f'UPDATE "{schema}".wf_step_ledger SET status = $$awaited$$ WHERE id = $1',
        ledger_id,
    )
    return flow_id, node_id, ledger_id, join_id


async def _seed_after_terminal_effect_leaf(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> JobId:
    """Seed an independent ``wf_after_terminal_effect`` pending row carrying a reservation."""
    job_id = JobId(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key) "
        "VALUES ($1, 'wf-effect', 'default', '{}'::jsonb, 'pending', 3, 'transient', "
        "'after_term', $2::jsonb, $3)",
        job_id,
        json.dumps(
            {
                "flow_id": str(flow_id),
                "wf_after_terminal_effect": True,
                "wf_emit_reservation": {"version": 1, "width": 2},
            }
        ),
        str(flow_id),
    )
    return job_id


async def _seed_vanilla_job_with_flow_id(conn: asyncpg.Connection, schema: str) -> JobId:
    """Seed a vanilla job carrying a coincidental ``metadata.flow_id`` with NULL ``step_key``."""
    job_id = JobId(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key) "
        "VALUES ($1, 'vanilla', 'default', '{}'::jsonb, 'pending', 3, 'transient', "
        "NULL, $2::jsonb, 'user-cohort-1')",
        job_id,
        json.dumps({"flow_id": "user-cohort-1"}),
    )
    return job_id


def _decode_meta(raw: object) -> dict[str, Any]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


async def test_bulk_cancel_excludes_workflow_graph_and_root_rows_while_cancelling_exempt_rows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """``cancel_where`` skips workflow graph nodes (pending/scheduled and running)
    and ``__flow__`` roots, while still cancelling ``wf_after_terminal_effect``
    leaves and vanilla jobs whose free-form metadata happens to contain ``flow_id``."""
    flow_id, parked_id, ledger_id, join_id = await _seed_parked_node_with_dependent(
        wf_conn, wf_schema
    )
    running_node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="worker_step")
    effect_id = await _seed_after_terminal_effect_leaf(wf_conn, wf_schema, flow_id)
    vanilla_id = await _seed_vanilla_job_with_flow_id(wf_conn, wf_schema)

    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)
    reviewed = await backend.list_cancel_candidates(JobFilter(queue="default"), limit=10)
    assert set(reviewed) == {effect_id, vanilla_id}, (
        "the review probe must exclude the same workflow roots and graph nodes as the write"
    )

    result = await backend.cancel_where(JobFilter(queue="default"), "bulk-cancel")

    assert set(result.cancelled_ids) == {effect_id, vanilla_id}, (
        f"bulk cancel must cancel only exempt/vanilla pending rows, got {result!r}"
    )
    assert result.cancel_requested == 0, (
        f"bulk cancel must not stamp cancel_phase on workflow roots or running nodes: {result!r}"
    )

    parked_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', parked_id
    )
    ledger_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1', ledger_id
    )
    deps_pending = await wf_conn.fetchval(
        f'SELECT deps_pending::int FROM "{wf_schema}".jobs WHERE id = $1', join_id
    )
    assert parked_status == "scheduled", f"parked node mutated to {parked_status!r}"
    assert ledger_status == "awaited", f"ledger mutated to {ledger_status!r}"
    assert deps_pending == 1, f"join deps_pending changed to {deps_pending}"

    for excluded_running in (flow_id, running_node_id):
        row = await wf_conn.fetchrow(
            "SELECT status::text AS status, cancel_phase, cancel_requested_at "
            f'FROM "{wf_schema}".jobs WHERE id = $1',
            excluded_running,
        )
        assert row is not None
        assert row["status"] == "running"
        assert row["cancel_phase"] == 0, f"excluded row {excluded_running} got cancel_phase!=0"
        assert row["cancel_requested_at"] is None

    effect_row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        effect_id,
    )
    assert effect_row is not None and effect_row["status"] == "cancelled"
    assert "wf_emit_reservation" not in _decode_meta(effect_row["metadata"])

    vanilla_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', vanilla_id
    )
    assert vanilla_status == "cancelled"


async def test_single_job_cancel_refuses_workflow_graph_and_root_rows_and_allows_exempt_rows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """``write_cancel_request`` rejects workflow graph nodes and ``__flow__``
    roots with ``WorkflowCancellationRequiredError`` without mutating them,
    while allowing ``wf_after_terminal_effect`` leaves and vanilla jobs."""
    flow_id, parked_id, ledger_id, _join_id = await _seed_parked_node_with_dependent(
        wf_conn, wf_schema
    )
    running_node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="worker_step")
    effect_id = await _seed_after_terminal_effect_leaf(wf_conn, wf_schema, flow_id)
    vanilla_id = await _seed_vanilla_job_with_flow_id(wf_conn, wf_schema)

    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    for target_id in (parked_id, running_node_id, flow_id):
        with pytest.raises(WorkflowCancellationRequiredError) as exc_info:
            await backend.write_cancel_request(target_id, "single-cancel")
        assert str(flow_id) in str(exc_info.value), (
            f"error message must guide operator with flow_id {flow_id}: {exc_info.value}"
        )

    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', parked_id
        )
        == "scheduled"
    )
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1', ledger_id
        )
        == "awaited"
    )
    for excluded_running in (flow_id, running_node_id):
        row = await wf_conn.fetchrow(
            "SELECT status::text AS status, cancel_phase, cancel_requested_at "
            f'FROM "{wf_schema}".jobs WHERE id = $1',
            excluded_running,
        )
        assert row is not None
        assert row["status"] == "running"
        assert row["cancel_phase"] == 0
        assert row["cancel_requested_at"] is None

    assert await backend.write_cancel_request(effect_id, "single-cancel") is True
    effect_row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        effect_id,
    )
    assert effect_row is not None and effect_row["status"] == "cancelled"
    assert "wf_emit_reservation" not in _decode_meta(effect_row["metadata"])

    assert await backend.write_cancel_request(vanilla_id, "single-cancel") is True
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', vanilla_id
        )
        == "cancelled"
    )


async def test_single_job_cancel_refuses_a_pending_flow_root(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A ``__flow__`` root that has not started is still the run's, not the
    generic verb's: refusing it keeps the run cancellable as a run."""
    pending_root = await seed_flow(wf_conn, wf_schema, status="pending")
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    with pytest.raises(WorkflowCancellationRequiredError) as exc_info:
        await backend.write_cancel_request(pending_root, "single-cancel")

    assert str(pending_root) in str(exc_info.value)
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', pending_root
        )
        == "pending"
    ), "the refused cancel must not have terminalised the pending root"


async def test_single_job_cancel_refuses_only_while_the_workflow_row_is_nonterminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """An in-flight generic cancel cannot downgrade a workflow refusal to a
    plausible no-op, while a late cancel of a terminal row keeps the ordinary
    idempotent ``False`` result.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="requested")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1, '
        "cancel_requested_at = clock_timestamp() WHERE id = $1",
        node_id,
    )
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    with pytest.raises(WorkflowCancellationRequiredError):
        await backend.write_cancel_request(node_id, "duplicate generic cancel")

    requested = await wf_conn.fetchrow(
        f'SELECT status::text AS status, cancel_phase FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert requested is not None
    assert requested["status"] == "running"
    assert requested["cancel_phase"] == 1

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $$cancelled$$, '
        "finished_at = clock_timestamp() WHERE id = $1",
        node_id,
    )

    assert await backend.write_cancel_request(node_id, "late generic cancel") is False
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".job_events '
            "WHERE job_id = $1 AND kind = 'cancel_request'",
            node_id,
        )
        == 0
    ), "neither the refused nor the terminal no-op call may write a cancel event"


#: Every graph-linked shape below carries a real uuid flow link: the
#: ``jobs_wf_flow_nodes_idx`` partial index casts ``metadata->>'flow_id'`` to
#: uuid, so a placeholder string is not a legal workflow row.
_PARITY_FLOW_ID = str(new_uuid())
_TENANT_COHORT = "user-cohort-1"

#: Every row shape either side of the predicate can see, seeded once and
#: classified by BOTH the PostgreSQL fragment and its Python projection.
_PARITY_SHAPES: list[tuple[str, str | None, dict[str, Any], bool]] = [
    ("vanilla_clean", None, {}, False),
    ("vanilla_coincidental_flow_id", None, {"flow_id": _TENANT_COHORT}, False),
    ("pending_graph_node", "source", {"flow_id": _PARITY_FLOW_ID}, True),
    ("scheduled_graph_node", "source", {"flow_id": _PARITY_FLOW_ID}, True),
    ("running_graph_node", "source", {"flow_id": _PARITY_FLOW_ID}, True),
    ("pending_flow_root", "__flow__", {"flow_id": _PARITY_FLOW_ID}, True),
    ("running_flow_root", "__flow__", {"flow_id": _PARITY_FLOW_ID}, True),
    (
        "after_terminal_effect_leaf",
        "after_term",
        {"flow_id": _PARITY_FLOW_ID, "wf_after_terminal_effect": True},
        False,
    ),
    ("step_key_without_flow_id", "orphan", {}, False),
]


async def test_the_python_predicate_matches_the_sql_fragment_on_every_row_shape(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """``WORKFLOW_CANCEL_EXCLUDED_ROW_SQL`` and its Python twin must agree.

    The admin job page decides whether to offer the generic cancel form from
    the Python projection; the backend decides whether to refuse from the SQL
    fragment. Two hand-written spellings of one predicate drift, and a drift is
    visible in both directions: a page that offers a cancel the backend refuses
    (a button whose POST returns 409), or one that withholds a cancel the
    backend would have applied.

    This is the pin, not an assertion: the fragment is evaluated in PostgreSQL
    against every shape either side can see, including the two that make the
    predicate non-obvious — a ``step_key`` with no flow link, and the
    ``wf_after_terminal_effect`` leaf that stays generic — and the Python
    answer must equal it row for row.
    """
    seeded: dict[str, tuple[str | None, dict[str, Any], bool]] = {}
    for name, step_key, metadata, excluded in _PARITY_SHAPES:
        job_id = str(JobId(new_uuid()))
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs '
            "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
            "metadata, fairness_key) "
            "VALUES ($1, $2, 'default', '{}'::jsonb, 'pending', 3, 'transient', $3, "
            "$4::jsonb, $5)",
            job_id,
            f"parity-{name}",
            step_key,
            json.dumps(metadata),
            # `jobs_wf_fairness_cohort_check`: a linked row's cohort stamp IS
            # its flow link, whatever its step_key.
            str(metadata["flow_id"]) if "flow_id" in metadata else None,
        )
        seeded[job_id] = (step_key, metadata, excluded)

    rows = await wf_conn.fetch(
        f"SELECT id::text AS id, step_key, metadata, {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL} AS excluded "
        f'FROM "{wf_schema}".jobs WHERE id = ANY($1::uuid[]) ORDER BY id',
        list(seeded),
    )
    assert {row["id"] for row in rows} == set(seeded)

    for row in rows:
        name = str(row["id"])
        step_key, metadata, expected = seeded[name]
        from_sql = bool(row["excluded"])
        from_python = workflow_cancel_excluded_row(step_key, metadata)
        assert from_sql is expected, (
            f"{name}: the SQL fragment says {from_sql}, expected {expected}"
        )
        assert from_python is from_sql, (
            f"{name}: the Python projection says {from_python} while the SQL fragment says "
            f"{from_sql}; the admin page and the backend refusal would disagree"
        )
        assert _decode_meta(row["metadata"]) == metadata
