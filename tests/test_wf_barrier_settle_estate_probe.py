# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture the migration runner validated; every value is $N-bound.
"""Access-path pin: ``CHAIN_BARRIER_SETTLE_SQL`` source lookup stays run-scoped.

``CHAIN_BARRIER_SETTLE_SQL`` resolves the run's static source row through
``jobs_wf_static_step_idx`` (``((metadata->>'flow_id')::uuid, step_key, id)``
partial on ``map_index IS NULL AND step_key IS NOT NULL AND metadata ? 'flow_id'``),
so newer estate rows outside the run are never scanned or discarded when settling
a barrier.
"""

from __future__ import annotations

import json
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration

_NEWER_ROWS = 200_000


def _plan_nodes(document: Any) -> list[dict[str, Any]]:
    nodes: list[dict[str, Any]] = []

    def walk(entry: Any) -> None:
        if isinstance(entry, dict):
            nodes.append(entry)
            for value in entry.values():
                walk(value)
        elif isinstance(entry, list):
            for value in entry:
                walk(value)

    walk(document)
    return nodes


async def _seed(conn: asyncpg.Connection, schema: str) -> Any:
    """The run is created FIRST, so its source row is the oldest row in the
    estate and every newer row stands between it and the PK's right edge —
    the shape an armed barrier on a busy fleet has."""
    flow = new_uuid()
    source_id = new_uuid()
    barrier_id = new_uuid()
    meta = json.dumps({"flow_id": str(flow)})
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, metadata, fairness_key) "
        "VALUES ($1,'wf','default','{}','running',3,'transient','__flow__',$2::jsonb,$3)",
        flow,
        meta,
        str(flow),
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, metadata, fairness_key) "
        "VALUES ($1,'wf','default','{}','succeeded',3,'transient','src',$2::jsonb,$3)",
        source_id,
        meta,
        str(flow),
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1,'wf','default','{}','pending',3,'transient','src.barrier',1,$2::jsonb,$3)",
        barrier_id,
        json.dumps(
            {
                "flow_id": str(flow),
                "blocking_reason": "chain_barrier",
                "wf_barrier_source": "src",
                "wf_barrier_steps": ["leaf"],
            }
        ),
        str(flow),
    )
    other = new_uuid()
    other_meta = json.dumps({"flow_id": str(other), "blocking_reason": "join"})
    await conn.executemany(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1,'wf','default','{}','pending',3,'transient','waiting',1,$2::jsonb,$3)",
        [(new_uuid(), other_meta, str(other)) for _ in range(_NEWER_ROWS)],
    )
    await conn.execute(f'ANALYZE "{schema}".jobs')
    return barrier_id


@pytest.mark.integration
async def test_the_settle_does_not_walk_the_estate_to_find_its_own_run(
    module_pg_schema: Any, clean_pg_conn: asyncpg.Connection
) -> None:
    """One settle of one armed barrier must examine its own run, not the rows
    the fleet wrote after it: the estate-wide walk is the source probe's
    backward ``jobs_pkey`` scan."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    wsql = render_workflow_sql(schema)
    barrier_id = await _seed(conn, schema)
    tx = conn.transaction()
    await tx.start()
    try:
        plan = await conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, VERBOSE) {wsql.chain_barrier_settle}",
            [barrier_id],
        )
    finally:
        await tx.rollback()
    nodes = _plan_nodes(json.loads(plan[0]["QUERY PLAN"]))
    removed = sum(int(node.get("Rows Removed by Filter") or 0) for node in nodes)
    assert removed < 10_000, (
        f"the settle discarded {removed} estate rows to find its own run's source "
        f"row (the run holds 3 rows; the estate's {_NEWER_ROWS} newer rows must be "
        f"invisible to it): "
        + json.dumps(
            [
                (
                    node.get("Node Type"),
                    node.get("Index Name"),
                    node.get("Relation Name"),
                    node.get("Rows Removed by Filter"),
                )
                for node in nodes
                if node.get("Rows Removed by Filter")
            ],
            default=str,
        )
    )
