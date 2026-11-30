"""Integration tests for PG 18/19 get-or-create paths (idempotent enqueue, batch enqueue, workflow claim)."""

from __future__ import annotations

from dataclasses import replace

import asyncpg
import pytest

from taskq.backend._pg_capabilities import probe_pg_capabilities
from taskq.testing.fixtures import JobsApp
from taskq.testing.jobs import make_enqueue_args
from taskq.workflows._sql import WorkflowSql

pytestmark = pytest.mark.integration


async def test_live_server_capabilities_match_sql_version(pg_dsn: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        caps = await probe_pg_capabilities(conn)
        sql_ver = int(await conn.fetchval("SELECT current_setting('server_version_num')::int"))
        assert caps.server_version_num == sql_ver
        assert caps.supports_on_conflict_do_select is (sql_ver >= 190000)
    finally:
        await conn.close()


async def test_idempotent_enqueue_and_batch_dedup_round_trip(clean_jobs_app: JobsApp) -> None:
    """Single and batch idempotent enqueues return the existing job on duplicate keys across PG 18 and 19."""
    backend = clean_jobs_app.backend
    first = await backend.enqueue(
        replace(make_enqueue_args(actor="cap.actor"), idempotency_key="cap-single-key")
    )
    second = await backend.enqueue(
        replace(make_enqueue_args(actor="cap.actor"), idempotency_key="cap-single-key")
    )
    assert second.id == first.id

    batch_first = await backend.enqueue_batch(
        [
            replace(make_enqueue_args(actor="cap.actor"), idempotency_key="cap-batch-key-1"),
            replace(make_enqueue_args(actor="cap.actor"), idempotency_key="cap-batch-key-2"),
        ]
    )
    batch_second = await backend.enqueue_batch(
        [
            replace(make_enqueue_args(actor="cap.actor"), idempotency_key="cap-batch-key-1"),
            replace(make_enqueue_args(actor="cap.actor"), idempotency_key="cap-batch-key-2"),
        ]
    )
    assert [r.id for r in batch_second] == [r.id for r in batch_first]


async def test_workflow_sql_prefers_floor_when_pooled(pg_dsn: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        pooled_sql = WorkflowSql.build("taskq", prefer_sql=True)
        assert pooled_sql.uses_on_conflict_do_select(conn) is False

        direct_sql = WorkflowSql.build("taskq", prefer_sql=False)
        sql_ver = int(await conn.fetchval("SELECT current_setting('server_version_num')::int"))
        assert direct_sql.uses_on_conflict_do_select(conn) is (sql_ver >= 190000)
    finally:
        await conn.close()
