# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.
"""Shared setup and sync helpers for the partition operations scenarios.

The two system modules spawn the same worker entry, wait on the same
registration rows, and reset the same scenario-owned support tables; keeping
those helpers here keeps the scenarios focused on the behaviour they prove.
"""

from __future__ import annotations

from collections.abc import Sequence

import asyncpg

from taskq.testing.pg import reset_schema
from tests.system_e2e._harness import WorkerProc, spawn_joined_worker_with_id, wait_until
from tests.system_e2e._partition_ops_app import reset_support_tables

WORKER_ENTRY = "tests.system_e2e._partition_ops_entry"


async def reset_scenario_schema(conn: asyncpg.Connection, schema: str) -> None:
    """Truncate the migrated schema and recreate the scenario support tables."""
    await reset_schema(conn, schema)
    await reset_support_tables(conn, schema)


async def spawn_ready_worker(
    conn: asyncpg.Connection,
    pg_dsn: str,
    schema: str,
    tag: str,
    extra_env: dict[str, str],
) -> tuple[WorkerProc, str]:
    """Spawn one real joined worker and return it with its workers row id."""
    return await spawn_joined_worker_with_id(
        conn,
        pg_dsn,
        schema,
        tag,
        extra_env=extra_env,
        entry=WORKER_ENTRY,
    )


async def wait_for_running_actor_starts(
    conn: asyncpg.Connection,
    schema: str,
    tag: str,
    *,
    want: int,
    description: str,
    cap_secs: float = 60.0,
    workers: Sequence[WorkerProc] | None = None,
) -> None:
    """Wait until *want* tagged jobs are past admission and inside their body."""

    async def _enough_started() -> bool:
        count = int(
            await conn.fetchval(
                f'SELECT count(DISTINCT e.job_id)::int FROM "{schema}".sys_effects e '
                f'JOIN "{schema}".jobs j ON j.id = e.job_id '
                "WHERE j.tags @> ARRAY[$1::text] AND e.kind = 'start' "
                "AND j.status = 'running'",
                tag,
            )
        )
        return count >= want

    await wait_until(
        f"{description} (want >= {want} running starts)",
        _enough_started,
        cap_secs=cap_secs,
        interval_secs=0.1,
        workers=workers,
    )
