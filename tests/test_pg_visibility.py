"""Behavioural contract of ``tests/_pg_visibility.py``.

``vacuum_until_all_visible`` exists so plan-pin fixtures reach a complete
visibility map deterministically. It must wait out a competing
same-database snapshot and re-``VACUUM`` once it clears, and it must fail
closed - naming the backend that pinned ``OldestXmin`` - rather than
return a part-covered map that would silently price every pin it feeds as
a heap-fetching scan.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any, cast

import asyncpg
import pytest
from asyncpg.transaction import Transaction

from taskq._ids import new_base62
from taskq.constants import _IDENT_RE  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining a second copy.
from taskq.testing.assertions import wait_for_condition
from tests._pg_visibility import vacuum_until_all_visible

pytestmark = pytest.mark.integration

# Enough rows to span many heap pages, so a pinned horizon leaves the map
# visibly part-covered rather than all-or-nothing on a single page.
_ROWS_PER_BATCH = 20_000
_TABLE = "events"


@pytest.fixture
async def visible_table(pg_dsn: str) -> AsyncIterator[tuple[asyncpg.Connection, str]]:
    """A throwaway schema with an empty ``events`` table, and a seeding
    connection whose commits are durable (the shared cluster runs
    ``synchronous_commit = off``)."""
    schema = f"visibility_map_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute("SET synchronous_commit = on")
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'CREATE TABLE "{schema}".{_TABLE} (id bigint)')
        yield conn, schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_batch(conn: asyncpg.Connection, schema: str, rows: int) -> None:
    await conn.execute(f'INSERT INTO "{schema}".{_TABLE} SELECT generate_series(1, $1)', rows)


async def _hold_snapshot(dsn: str) -> tuple[asyncpg.Connection, Transaction]:
    """A backend with an open ``REPEATABLE READ`` snapshot - the shape a
    concurrent ``autoanalyze`` worker pins ``OldestXmin`` with."""
    holder = await asyncpg.connect(dsn)
    try:
        transaction = holder.transaction(isolation="repeatable_read")
        await transaction.start()
        await holder.fetchval("SELECT 1")
    except BaseException:
        await holder.close()
        raise
    return holder, transaction


class _FirstVacuumFinishedConn:
    """Forward a real connection and signal when its first VACUUM returns."""

    def __init__(self, inner: asyncpg.Connection) -> None:
        self._inner = inner
        self.first_vacuum_finished = asyncio.Event()

    async def execute(self, query: str, *args: object, **kwargs: object) -> str:
        try:
            return await self._inner.execute(query, *args, **kwargs)
        finally:
            if query.lstrip().upper().startswith("VACUUM"):
                self.first_vacuum_finished.set()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_it_waits_out_a_pinning_snapshot_then_completes_the_map(
    visible_table: tuple[asyncpg.Connection, str], pg_dsn: str
) -> None:
    """A snapshot held across a later batch delays completion; the map
    still finishes once the pin clears, without the caller retrying."""
    conn, schema = visible_table
    await _seed_batch(conn, schema, _ROWS_PER_BATCH)
    holder, holder_tx = await _hold_snapshot(pg_dsn)
    vacuum_conn = _FirstVacuumFinishedConn(conn)
    try:
        await _seed_batch(conn, schema, _ROWS_PER_BATCH)
        async with asyncio.TaskGroup() as task_group:
            vacuuming = task_group.create_task(
                vacuum_until_all_visible(cast("asyncpg.Connection", vacuum_conn), schema, _TABLE)
            )
            # Keep the pin through the whole first attempt. Its map shortfall is
            # then a fact, not a timing hope; only the retry can complete it.
            await vacuum_conn.first_vacuum_finished.wait()
            await holder_tx.rollback()
        relpages, relallvisible = vacuuming.result()
    finally:
        await holder.close()

    assert relallvisible >= relpages > 0, (relallvisible, relpages)


async def test_it_fails_closed_naming_the_backend_that_pinned_the_horizon(
    visible_table: tuple[asyncpg.Connection, str], pg_dsn: str
) -> None:
    """Past the ceiling the helper raises with the shortfall and the
    culprit pid, never a part-covered map that reads as success."""
    conn, schema = visible_table
    await _seed_batch(conn, schema, _ROWS_PER_BATCH)
    holder, _holder_tx = await _hold_snapshot(pg_dsn)
    try:
        pid = int(await holder.fetchval("SELECT pg_backend_pid()"))
        await _seed_batch(conn, schema, _ROWS_PER_BATCH)
        with pytest.raises(
            AssertionError, match=r"never reached an all-visible heap: \d+/\d+ pages"
        ) as raised:
            await vacuum_until_all_visible(conn, schema, _TABLE, max_wait_s=0.3)
    finally:
        await holder.close()

    message = str(raised.value)
    assert f"pid {pid}" in message, message
    assert "backends pinning OldestXmin in this database" in message, message


async def test_it_retries_when_a_pin_clears_during_an_unrelated_vacuum(
    visible_table: tuple[asyncpg.Connection, str], pg_dsn: str
) -> None:
    """A concurrent VACUUM exposes ``backend_xmin`` without pinning
    ``OldestXmin``. Once the real snapshot clears, that unrelated maintenance
    must not hold the helper until its deadline instead of letting it retry.
    """
    conn, schema = visible_table
    await _seed_batch(conn, schema, _ROWS_PER_BATCH)
    await conn.execute(f'CREATE TABLE "{schema}".other_events (id bigint)')
    await conn.execute(
        f'INSERT INTO "{schema}".other_events SELECT generate_series(1, $1)',
        _ROWS_PER_BATCH,
    )
    holder, holder_tx = await _hold_snapshot(pg_dsn)
    other_conn = await asyncpg.connect(pg_dsn)
    other_vacuum: asyncio.Task[str] | None = None
    try:
        await _seed_batch(conn, schema, _ROWS_PER_BATCH)
        await other_conn.execute("SET vacuum_cost_delay = 50")
        await other_conn.execute("SET vacuum_cost_limit = 1")
        other_pid = int(await other_conn.fetchval("SELECT pg_backend_pid()"))
        other_vacuum = asyncio.create_task(other_conn.execute(f'VACUUM "{schema}".other_events'))

        async def unrelated_vacuum_is_visible() -> bool:
            return bool(
                await conn.fetchval(
                    "SELECT backend_xmin IS NOT NULL FROM pg_stat_activity "
                    "WHERE pid = $1 AND datname = current_database()",
                    other_pid,
                )
            )

        await wait_for_condition(
            unrelated_vacuum_is_visible,
            description="the unrelated VACUUM to expose its backend xmin",
        )
        vacuum_conn = _FirstVacuumFinishedConn(conn)
        async with asyncio.TaskGroup() as task_group:
            vacuuming = task_group.create_task(
                vacuum_until_all_visible(
                    cast("asyncpg.Connection", vacuum_conn), schema, _TABLE, max_wait_s=1.0
                )
            )
            await vacuum_conn.first_vacuum_finished.wait()
            await holder_tx.rollback()
        assert not other_vacuum.done(), (
            "the unrelated VACUUM finished before the pin cleared, so this did not "
            "exercise a persistent non-pinning backend"
        )
        relpages, relallvisible = vacuuming.result()
    finally:
        await holder.close()
        if other_vacuum is not None:
            other_vacuum.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await other_vacuum
        await other_conn.close()

    assert relallvisible >= relpages > 0, (relallvisible, relpages)
