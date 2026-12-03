"""The mark's spend by the two renewal spellings, and the shape it refuses.

``wf_caller_emit_hold`` is spent by both renewals — "the same write, so the two
renewal spellings cannot disagree about the mark's lifetime" (``backend/_sql.py``)
— and is recognised *only* on the canonical workflow-node shape, so "a vanilla
job's coincidental ``wf_caller_emit_hold`` is neither stripped nor honoured"
(``CALLER_EMIT_HOLD_ROW_SQL``). Both halves are behavioural (a row's stored
metadata after a real renewal), against a real PostgreSQL, on the two template
spellings the production door renders: the loop's threshold-gated renewal and
the unconditional ``heartbeat_jobs`` twin.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq.backend._sql import build_heartbeat_sql
from taskq.migrate import apply_pending
from taskq.testing.pg import create_running_job, create_worker

pytestmark = pytest.mark.integration

_HOLD_KEY = "wf_caller_emit_hold"
_FLOW_ID = "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"
_LEASE = timedelta(seconds=60)
_THRESHOLD = timedelta(seconds=58)
#: The gated renewal's at-risk split gap (interval + the tick's command budget),
#: bound as the statement's ``$5``.
_AT_RISK_GAP_S = 10.5


@pytest.fixture
async def schema(pg_dsn: str) -> Any:
    """A migrated throwaway schema, dropped after the test."""
    name = f"thsp_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=name)
        yield conn, name
    finally:
        await conn.close()


async def _seed_due_row(
    conn: asyncpg.Connection,
    schema: str,
    worker_id: UUID,
    *,
    metadata: dict[str, object],
    step_key: str | None,
) -> UUID:
    """One of this worker's running rows whose lease is already at the gate."""
    job_id = await create_running_job(
        conn,
        schema,
        worker_id,
        lock_expires_at=datetime.now(UTC) + timedelta(seconds=30),
        with_events=False,
    )
    await conn.execute(
        f'UPDATE "{schema}".jobs SET step_key = $2, fairness_key = $3, metadata = $4::jsonb '  # noqa: S608  # Why: schema is the fixture identifier apply_pending created.
        "WHERE id = $1",
        job_id,
        step_key,
        _FLOW_ID if step_key is not None else None,
        json.dumps(metadata),
    )
    return job_id


async def _held(conn: asyncpg.Connection, schema: str, job_id: UUID) -> bool:
    metadata = await conn.fetchval(
        f'SELECT metadata FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: see _seed_due_row.
        job_id,
    )
    decoded = json.loads(metadata) if isinstance(metadata, str) else metadata
    return bool(decoded.get(_HOLD_KEY))


async def _renew(
    conn: asyncpg.Connection, sql: str, worker_id: UUID, *, gated: bool
) -> dict[str, Any]:
    """Drive one of the two renewal spellings through its own result contract.

    The loop's gated statement returns a facts row; the unconditional twin is a
    plain ``UPDATE`` reached through ``execute`` and ``parse_rowcount``.
    """
    from taskq.backend._sql import parse_rowcount

    if gated:
        facts = await conn.fetchrow(sql, worker_id, _LEASE, [], _THRESHOLD, _AT_RISK_GAP_S)
        assert facts is not None, "the gated statement always returns one facts row"
        return dict(facts)
    tag = await conn.execute(sql, worker_id, _LEASE, [])
    return {"renewed_count": parse_rowcount(tag), "skipped_count": 0}


@pytest.mark.parametrize("gated", [True, False], ids=["loop-gated", "unconditional-twin"])
async def test_a_workflow_node_row_loses_the_mark_and_a_vanilla_row_keeps_its(
    schema: Any, gated: bool
) -> None:
    """One renewal, two rows: the marked node is spent, the vanilla look-alike
    is untouched.

    ``gated`` selects the statement the tick loop renders (threshold-gated,
    four binds) or the unconditional ``heartbeat_jobs`` twin (no threshold).
    Both must spend a canonical node's mark — "the same write, so the two
    renewal spellings cannot disagree" — and neither may edit a vanilla row's
    metadata: ``CALLER_EMIT_HOLD_ROW_SQL`` puts the mark behind
    ``WORKFLOW_NODE_ROW_SQL`` exactly so a coincidental key on a generic job
    moves nothing.
    """
    conn, schema_name = schema
    worker_id = new_uuid()
    await create_worker(conn, schema_name, worker_id)

    node_id = await _seed_due_row(
        conn,
        schema_name,
        worker_id,
        metadata={"flow_id": _FLOW_ID, _HOLD_KEY: True},
        step_key="source",
    )
    vanilla_id = await _seed_due_row(
        conn,
        schema_name,
        worker_id,
        metadata={_HOLD_KEY: True},
        step_key=None,
    )

    _liveness, gated_sql, _slots = build_heartbeat_sql(
        schema_name, renewal_threshold=_THRESHOLD if gated else None
    )
    facts = await _renew(conn, gated_sql, worker_id, gated=gated)

    assert int(facts["renewed_count"]) == 2, facts
    assert await _held(conn, schema_name, node_id) is False, (
        "this renewal spelling did not spend the canonical node's mark, so a "
        "held page's deferral is bought by the holder's own next beat instead "
        f"- the two spellings disagree about the mark's lifetime: {facts}"
    )
    assert await _held(conn, schema_name, vanilla_id) is True, (
        "the renewal stripped a vanilla job's coincidental wf_caller_emit_hold: "
        "generic job metadata is caller-owned and must move nothing"
    )
