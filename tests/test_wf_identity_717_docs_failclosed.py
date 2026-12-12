"""The five-carrier identity check's two legs on a real half-migrated schema.

The check is gated on a candidate above ``MAP_INDEX_CEILING`` (32767): an
ordinary UNBOUNDED page takes the no-catalog-read fast path by design, so it
does not detect a missing, mixed, ``NOT NULL`` or unsupported carrier shape.
Bounded emit is the shipped default (``max_in_flight`` is
``EMIT_MAX_IN_FLIGHT_DEFAULT`` unless a workflow declares ``None``) and its
capability preflight re-reads the five carriers on every call, so the low leg
drives the explicit unbounded declaration.

A HIGH candidate is refused with ``MapIndexSchemaError`` before any row is
written, and an ordinary unbounded page is written without paying the catalog
read. A door that stops refusing the high candidate, or a low unbounded page
that starts probing, reds this.
"""

from __future__ import annotations

import asyncpg
import pytest

from taskq._ids import new_base62
from taskq.migrate import apply_pending
from taskq.workflows._emit import emit_batch
from taskq.workflows._types import EmitChild, MapIndexSchemaError
from taskq.workflows.engine import render_workflow_sql
from tests._wf_fixtures import claim_view, seed_flow, seed_running_node

pytestmark = pytest.mark.integration


async def _emit_page(
    conn: asyncpg.Connection,
    pool: asyncpg.Pool,
    schema: str,
    indices: list[int],
    *,
    page: int,
) -> bool:
    """Drive the shipped emit door; True iff it raises the typed refusal."""
    wsql = render_workflow_sql(schema)
    flow = await seed_flow(conn, schema)
    source = await seed_running_node(conn, schema, flow, step_key="source")
    worker, attempt, epoch = await claim_view(conn, schema, source)
    children = [
        EmitChild(
            step_key="record",
            actor="wf",
            queue="default",
            payload={"record": index},
            trace_id=f"record-{page}-{index}",
            map_index=index,
        )
        for index in indices
    ]
    try:
        await emit_batch(
            pool,
            wsql,
            flow_id=flow,
            source_id=source,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=children,
            cursor={"page": page},
        )
    except MapIndexSchemaError:
        return True
    return False


async def test_a_high_candidate_is_refused_and_an_ordinary_page_skips_the_catalog_read(
    pg_dsn: str,
) -> None:
    schema = "map_index_carriers_" + new_base62(8, precision="random").lower()
    conn = await asyncpg.connect(pg_dsn)
    pool: asyncpg.Pool | None = None
    try:
        await apply_pending(conn, schema=schema, phase="pre")
        pool = await asyncpg.create_pool(pg_dsn)
        # A half-applied/unsupported carrier shape: one of the five is `integer`.
        await conn.execute(
            f'ALTER TABLE "{schema}".jobs_archive ALTER COLUMN map_index TYPE integer'
        )
        high_refused = await _emit_page(conn, pool, schema, [0, 32768], page=0)
        assert high_refused, (
            "a HIGH candidate on an unsupported carrier shape must raise the typed "
            "MapIndexSchemaError before any row is written"
        )

        low_refused = await _emit_page(conn, pool, schema, [0, 1, 2], page=0)
        assert not low_refused, (
            "an ordinary 0..32767 page took the five-carrier catalog read and "
            "refused — the shipped no-catalog-read fast path regressed"
        )
    finally:
        if pool is not None:
            await pool.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
