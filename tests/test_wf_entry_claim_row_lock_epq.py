# ruff: noqa: S608  # Why: schema interpolation is a fixture-derived identifier; values are $-bound.
"""The attempt-entry claim's row-lock/EPQ admission ordering against real PostgreSQL."""

from __future__ import annotations

import asyncio

import asyncpg
import pytest

from taskq.workflows._sql import WorkflowSql
from taskq.workflows.ledger import claim_step_ledger_if_live
from tests._wf_fixtures import claim_view, seed_flow, seed_running_claim

pytestmark = pytest.mark.integration


async def test_the_entry_claim_yields_nothing_when_the_terminal_holds_the_row_lock(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A claim admitted only after a terminal commit must not record a live row.

    The terminal writer holds the job-row lock before the entry claim starts.
    The claim therefore has to wait for that lock, then evaluate its liveness
    predicate against the committed terminal row rather than its older snapshot.
    Removing the claim's jobs-row lock makes this probe fail at the wait checkpoint.
    """
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    node_id = await seed_running_claim(wf_conn, wf_schema, flow_id, step_key="peer")
    _, attempt, claim_epoch = await claim_view(wf_conn, wf_schema, node_id)

    async with wf_pool.acquire() as terminal, wf_pool.acquire() as claimant:
        terminal_tx = terminal.transaction()
        await terminal_tx.start()
        await terminal.fetchval(
            f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE', node_id
        )
        claim_task = asyncio.create_task(
            claim_step_ledger_if_live(
                claimant,
                wf_sql,
                flow_id=flow_id,
                job_id=node_id,
                step_key="peer",
                map_index=None,
                attempt=attempt,
                claim_epoch=claim_epoch,
                # the lock arbitration is this probe's subject, not the stamp.
                code_version=None,
            )
        )
        try:
            async with asyncio.timeout(10):
                while True:
                    if claim_task.done():
                        await claim_task
                        pytest.fail("the entry claim completed without waiting for the row lock")
                    waiting = await wf_conn.fetchval(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname = current_database() "
                        "AND pid <> pg_backend_pid() "
                        "AND state = 'active' AND wait_event_type = 'Lock' "
                        "AND query LIKE $1",
                        f"%{wf_schema}%wf_step_ledger%",
                    )
                    if waiting:
                        break
                    await asyncio.sleep(0.02)

            await terminal.execute(
                f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled' WHERE id = $1",
                node_id,
            )
            await terminal_tx.commit()

            claim = await asyncio.wait_for(claim_task, timeout=10)
            assert claim is None
            assert (
                await wf_conn.fetchval(
                    f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE job_id = $1',
                    node_id,
                )
                == 0
            )
            assert (
                await wf_conn.fetchval(
                    f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node_id
                )
                == "cancelled"
            )
        finally:
            if not claim_task.done():
                claim_task.cancel()
                await asyncio.gather(claim_task, return_exceptions=True)
            if terminal.is_in_transaction():
                await terminal_tx.rollback()
