"""Shared PostgreSQL lock-waiter barrier helpers for concurrency tests.

Replaces hand-rolled ``pg_stat_activity`` polling loops across integration
suites with one bounded, snapshot-clearing barrier that reports active
same-database sessions on timeout.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager

import asyncpg


async def wait_for_lock_waiter(
    conn: asyncpg.Connection,
    *,
    query_fragment: str | Sequence[str],
    schema: str | None = None,
    pid: int | None = None,
    timeout_s: float = 5.0,
    poll_interval_s: float = 0.01,
) -> None:
    """Wait until another session executing *query_fragment* is blocked on a lock.

    *query_fragment* may be a single substring or a sequence of substrings that
    must all appear in ``pg_stat_activity.query``. Pass *schema* whenever the
    awaited SQL targets a test-scoped schema so concurrent xdist workers
    sharing the same database cannot satisfy each other's lock barrier. Pass
    *pid* to pin the barrier to one exact session: parameterized queries whose
    SQL text cannot name the schema (advisory-lock binds, for instance) are
    indistinguishable across xdist workers by text alone. Clears the session's
    stats snapshot on every poll so updates inside an open transaction remain
    visible. Raises :class:`TimeoutError` with active-session diagnostics if
    no matching waiter appears before *timeout_s* expires.
    """
    fragments = (query_fragment,) if isinstance(query_fragment, str) else tuple(query_fragment)
    if not fragments or any(not frag for frag in fragments):
        raise ValueError("query_fragment must be a non-empty string or sequence of strings")
    patterns = [f"%{frag}%" for frag in fragments]
    if schema is not None:
        patterns.append(f'%"{schema}".%')

    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        # pg_stat_activity caches its snapshot per transaction unless cleared.
        await conn.execute("SELECT pg_stat_clear_snapshot()")
        waiting = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND wait_event_type = 'Lock'
                  AND state = 'active'
                  AND query LIKE ALL($1::text[])
                  AND ($2::int IS NULL OR pid = $2::int)
            )
            """,
            patterns,
            pid,
        )
        if waiting:
            return
        await asyncio.sleep(poll_interval_s)

    await conn.execute("SELECT pg_stat_clear_snapshot()")
    active = await conn.fetch(
        """
        SELECT pid, state, wait_event_type, wait_event, left(query, 160) AS query_head
        FROM pg_stat_activity
        WHERE datname = current_database()
          AND pid <> pg_backend_pid()
          AND state <> 'idle'
        ORDER BY pid
        """
    )
    snapshot = [dict(row) for row in active]
    raise TimeoutError(
        f"timed out after {timeout_s:g}s waiting for lock waiter matching "
        f"{fragments!r}; active sessions: {snapshot!r}"
    )


@asynccontextmanager
async def held_row_lock(dsn: str, sql: str, *args: object) -> AsyncGenerator[None]:
    """Hold one row's ``FOR UPDATE`` lock on its own connection for the block.

    The interlock every mid-drain abort needs: a statement that reaches the
    locked row blocks until its ``statement_timeout`` cancels it.
    """
    blocker = await asyncpg.connect(dsn)
    try:
        await blocker.execute("BEGIN")
        await blocker.execute(sql, *args)
        yield
    finally:
        try:
            await blocker.execute("ROLLBACK")
        finally:
            await blocker.close()
