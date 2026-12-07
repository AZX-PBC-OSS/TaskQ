"""Integration tests for PostgresBackend.sweep_expired_results() static method.

Covers TTL-based result expiry (sweep 5): clears ``result``,
``result_size_bytes`` from terminated jobs whose ``result_expires_at`` has
passed, keeping the past ``result_expires_at`` stamp as the loss receipt
(``ResultUnavailable.reason='result_ttl_expired'`` reads it).
"""

# ruff: noqa: S608

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend.postgres import PostgresBackend
from taskq.testing.fixtures import ModulePgSchema

if TYPE_CHECKING:
    from asyncpg.pool import PoolConnectionProxy

    type _Conn = asyncpg.Connection | PoolConnectionProxy
else:
    type _Conn = object  # pyright: ignore[reportInvalidTypeForm] # Why: runtime fallback - asyncpg is TYPE_CHECKING-only to avoid transitive import

pytestmark = pytest.mark.integration


# ── Helpers ────────────────────────────────────────────────────────────


async def _insert_job(
    conn: _Conn,
    schema: str,
    *,
    job_id: UUID,
    status: str,
    result: str | None,
    result_expires_at: datetime | None,
) -> None:
    """Insert a minimal job row with the given result-related columns."""
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at, result, result_expires_at
        ) VALUES (
            $1, $2, $3, $4::jsonb, $5, $6,
            $7, 0, now(), $8::jsonb, $9
        )""",
        job_id,
        "test_actor",
        "default",
        '{"k":"v"}',
        3,
        "transient",
        status,
        result,
        result_expires_at,
    )


async def test_catalog_relation_lookup_preserves_schema_identifier_case(
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """The disabled-hold catalog lookup sees relations in a mixed-case schema.

    Schema validation deliberately permits uppercase identifiers; an
    unquoted ``to_regclass`` argument would fold them to lowercase and
    silently suppress the workflow-integrity warning for that deployment.
    """
    from taskq.backend._sweeps import _existing_wf_relations

    schema = f"WorkflowCase_{new_uuid().hex[:8]}"
    await clean_pg_conn.execute(f'CREATE SCHEMA "{schema}"')
    try:
        await clean_pg_conn.execute(f'CREATE TABLE "{schema}".wf_edge (id int)')
        await clean_pg_conn.execute(f'CREATE TABLE "{schema}".wf_outbox (id int)')

        existing = await _existing_wf_relations(
            clean_pg_conn,
            schema=schema,
            relations=("wf_edge", "wf_outbox"),
        )

        assert existing == ["wf_edge", "wf_outbox"]
    finally:
        await clean_pg_conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


# ── Expired result is cleared ──────────────────────────────────────────


class TestSweepExpiredResults:
    """sweep_expired_results (Sweep 5, result TTL)."""

    async def test_expired_result_is_cleared(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        """Succeeded job with result_expires_at in the past and non-null
        result → sweep clears result and result_size_bytes, keeps the past
        result_expires_at stamp (the loss receipt a late poller's
        ResultUnavailable.reason reads)."""
        schema = module_pg_schema.schema_name
        job_id = new_uuid()
        past_time = datetime.now(UTC) - timedelta(hours=1)

        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=job_id,
            status="succeeded",
            result='{"r":"v"}',
            result_expires_at=past_time,
        )

        count = await PostgresBackend.sweep_expired_results(
            clean_pg_conn,
            schema=schema,
        )

        assert count == 1

        row = await clean_pg_conn.fetchrow(
            f'SELECT result, result_size_bytes, result_expires_at FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        assert row is not None
        assert row["result"] is None
        assert row["result_size_bytes"] is None
        assert row["result_expires_at"] is not None, (
            "the past expiry stamp must survive the sweep: it is the loss "
            "receipt ResultUnavailable.reason='result_ttl_expired' reads, "
            "erasing it would make an expired result indistinguishable from "
            "an actor that returned None with no TTL configured"
        )
        assert row["result_expires_at"] <= datetime.now(UTC)

    async def test_non_expired_result_not_cleared(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        """Succeeded job with result_expires_at in the future → result
        is not cleared by sweep."""
        schema = module_pg_schema.schema_name
        job_id = new_uuid()
        future_time = datetime.now(UTC) + timedelta(hours=1)

        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=job_id,
            status="succeeded",
            result='{"r":"v"}',
            result_expires_at=future_time,
        )

        count = await PostgresBackend.sweep_expired_results(
            clean_pg_conn,
            schema=schema,
        )

        assert count == 0

        row = await clean_pg_conn.fetchrow(
            f'SELECT result FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        assert row is not None
        assert row["result"] is not None

    async def test_job_with_no_result_unaffected(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        """Succeeded job with result=NULL and result_expires_at in the
        past → WHERE ``result IS not NULL`` excludes it, count=0."""
        schema = module_pg_schema.schema_name
        job_id = new_uuid()
        past_time = datetime.now(UTC) - timedelta(hours=1)

        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=job_id,
            status="succeeded",
            result=None,
            result_expires_at=past_time,
        )

        count = await PostgresBackend.sweep_expired_results(
            clean_pg_conn,
            schema=schema,
        )

        assert count == 0

    async def test_non_terminal_job_unaffected(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        """Running job with result=NULL (no result_expires_at either) →
        WHERE ``result IS not NULL`` excludes it, sweep returns 0."""
        schema = module_pg_schema.schema_name
        job_id = new_uuid()

        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=job_id,
            status="running",
            result=None,
            result_expires_at=None,
        )

        count = await PostgresBackend.sweep_expired_results(
            clean_pg_conn,
            schema=schema,
        )

        assert count == 0

    async def test_multiple_mixed_jobs(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        """One expired, one non-expired, one with no result → only the
        expired one is cleared, count=1."""
        schema = module_pg_schema.schema_name
        expired_id = new_uuid()
        future_id = new_uuid()
        no_result_id = new_uuid()
        past_time = datetime.now(UTC) - timedelta(hours=1)
        future_time = datetime.now(UTC) + timedelta(hours=1)

        # Expired: should be cleared
        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=expired_id,
            status="succeeded",
            result='{"r":"v"}',
            result_expires_at=past_time,
        )

        # Non-expired: should not be cleared
        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=future_id,
            status="succeeded",
            result='{"r":"v"}',
            result_expires_at=future_time,
        )

        # No result: should not be affected
        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=no_result_id,
            status="succeeded",
            result=None,
            result_expires_at=past_time,
        )

        count = await PostgresBackend.sweep_expired_results(
            clean_pg_conn,
            schema=schema,
        )

        assert count == 1

        # Expired job: result cleared
        expired_row = await clean_pg_conn.fetchrow(
            f'SELECT result, result_size_bytes, result_expires_at FROM "{schema}".jobs WHERE id = $1',
            expired_id,
        )
        assert expired_row is not None
        assert expired_row["result"] is None
        assert expired_row["result_size_bytes"] is None
        assert expired_row["result_expires_at"] is not None, (
            "same loss-receipt contract as the single-job pin: the past "
            "stamp survives the sweep it stamps"
        )
        assert expired_row["result_expires_at"] <= datetime.now(UTC)

        # Future job: result still present
        future_row = await clean_pg_conn.fetchrow(
            f'SELECT result FROM "{schema}".jobs WHERE id = $1',
            future_id,
        )
        assert future_row is not None
        assert future_row["result"] is not None

        # No-result job: still NULL
        no_result_row = await clean_pg_conn.fetchrow(
            f'SELECT result FROM "{schema}".jobs WHERE id = $1',
            no_result_id,
        )
        assert no_result_row is not None
        assert no_result_row["result"] is None

    async def test_no_rows_affected_returns_zero(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        """Empty table → sweep returns 0."""
        schema = module_pg_schema.schema_name

        count = await PostgresBackend.sweep_expired_results(
            clean_pg_conn,
            schema=schema,
        )

        assert count == 0

    async def test_join_wait_consumer_holds_expired_result_until_workflows_disabled(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A data parent whose consumer is join-wait keeps its expired
        result while workflows are enabled (the workflow-liveness guard),
        and the same row expires once ``workflows_enabled=False`` runs the
        unguarded core statement - the concrete behavioural difference the
        disabled-hold warning names."""
        from taskq.backend import _sweeps as sweeps_mod

        # The warning itself is owned by the least-privilege test module;
        # latch it here so this test observes only the row behaviour.
        monkeypatch.setattr(sweeps_mod, "_expiry_workflow_hold_disabled_logged", True)

        schema = module_pg_schema.schema_name
        data_id = new_uuid()
        join_id = new_uuid()
        flow_id = new_uuid()
        past_time = datetime.now(UTC) - timedelta(hours=1)

        await _insert_job(
            clean_pg_conn,
            schema,
            job_id=data_id,
            status="succeeded",
            result='{"r":"v"}',
            result_expires_at=past_time,
        )
        # The join-wait consumer: pending + deps_pending > 0 + the join
        # blocking_reason stamp - exactly the representation the guard's
        # NOT EXISTS probes through wf_edge (jobs_wf_join_wait_idx).
        await clean_pg_conn.execute(
            f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind,
                status, priority, scheduled_at, step_key, deps_pending, metadata
            ) VALUES (
                $1, 'test_actor', 'default', $2::jsonb, 3, 'transient',
                'pending', 0, now(), 'join', 1, $3::jsonb
            )""",
            join_id,
            '{"k":"v"}',
            '{"blocking_reason": "join"}',
        )
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
            join_id,
            data_id,
            flow_id,
        )

        held = await PostgresBackend.sweep_expired_results(clean_pg_conn, schema=schema)

        assert held == 0
        held_row = await clean_pg_conn.fetchrow(
            f'SELECT result FROM "{schema}".jobs WHERE id = $1', data_id
        )
        assert held_row is not None
        assert held_row["result"] is not None, (
            "the guard must hold the row: its consumer is join-wait and the "
            "reduce's batch read still needs this result"
        )

        expired = await PostgresBackend.sweep_expired_results(
            clean_pg_conn,
            schema=schema,
            workflows_enabled=False,
        )

        assert expired == 1
        expired_row = await clean_pg_conn.fetchrow(
            f'SELECT result, result_expires_at FROM "{schema}".jobs WHERE id = $1', data_id
        )
        assert expired_row is not None
        assert expired_row["result"] is None
        assert expired_row["result_expires_at"] is not None
