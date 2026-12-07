"""Integration test for ``make_pg_pool_factory(init=...)``.

Against real Postgres: an ``init`` hook forwarded through the factory runs
once per physical connection - on the initial connection, on connections
opened by pool growth, and on replacements opened after
``max_inactive_connection_lifetime`` recycling. The hook registers a real
per-connection ``set_type_codec`` (the same mechanism
``pgvector.asyncpg.register_vector`` uses) on a custom enum type, so the
test exercises actual codec registration rather than mere invocation.
"""

from __future__ import annotations

import asyncpg
import pytest

from taskq.auth import PgCredential, make_pg_pool_factory
from taskq.testing.assertions import wait_for_condition

pytestmark = pytest.mark.integration


class _StaticPgProvider:
    """PgCredentialProvider returning the test container's static credential."""

    def __init__(self, password: str) -> None:
        self._password = password
        self.calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(password=self._password)


async def test_init_hook_registers_codec_on_every_physical_connection(pg_dsn: str) -> None:
    admin = await asyncpg.connect(pg_dsn)
    try:
        await admin.execute("DROP TYPE IF EXISTS init_hook_flavor CASCADE")
        await admin.execute("CREATE TYPE init_hook_flavor AS ENUM ('vanilla', 'chocolate')")
    finally:
        await admin.close()

    initialized_pids: list[int] = []

    async def init(conn: asyncpg.Connection) -> None:
        # The same mechanism pgvector.asyncpg.register_vector uses: a
        # text-format codec registered by type name, per connection.
        await conn.set_type_codec(
            "init_hook_flavor",
            encoder=lambda v: v,
            decoder=lambda v: f"flavor:{v}",
            format="text",
        )
        initialized_pids.append(await conn.fetchval("SELECT pg_backend_pid()"))

    provider = _StaticPgProvider(password="taskq")  # pg_container fixture's static credentials
    # sslmode=disable: the factory injects sslmode=require only when the DSN
    # carries no explicit sslmode, and the test container serves no TLS.
    factory = make_pg_pool_factory(
        f"{pg_dsn}?sslmode=disable",
        provider,
        init_size=1,
        max_size=2,
        max_inactive_connection_lifetime=0.5,
        init=init,
    )

    pool = await factory()
    try:
        # Pool growth: two concurrent acquires need two physical connections,
        # and each must have run init for the codec to resolve the enum.
        async with pool.acquire() as c1, pool.acquire() as c2:
            pid1 = await c1.fetchval("SELECT pg_backend_pid()")
            pid2 = await c2.fetchval("SELECT pg_backend_pid()")
            assert pid1 != pid2
            assert await c1.fetchval("SELECT 'vanilla'::init_hook_flavor") == "flavor:vanilla"
            assert await c2.fetchval("SELECT 'chocolate'::init_hook_flavor") == "flavor:chocolate"
        assert {pid1, pid2} <= set(initialized_pids)

        # Recycling: observe the old backends closing without repeatedly
        # acquiring the pool (an acquire would keep cancelling idle expiry).
        # The next acquire must then open and initialize their replacement.
        observer = await asyncpg.connect(pg_dsn)
        try:

            async def _old_backends_closed() -> bool:
                return await observer.fetchval(
                    "SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity "
                    "WHERE pid = ANY($1) AND datname = current_database())",
                    [pid1, pid2],
                )

            await wait_for_condition(
                _old_backends_closed,
                description="the idle-expired backend connections must close",
            )
        finally:
            await observer.close()

        async with pool.acquire() as c3:
            pid3 = await c3.fetchval("SELECT pg_backend_pid()")
            assert pid3 not in {pid1, pid2}
            assert await c3.fetchval("SELECT 'vanilla'::init_hook_flavor") == "flavor:vanilla"
        assert pid3 in initialized_pids

        # The credential is re-fetched per physical connection (the callable
        # `password=` contract), on the same lifecycle that drives `init`: one
        # fetch at construction to resolve `user=`, then one per physical
        # connection. At least three physical connections were opened above.
        assert provider.calls >= 4
    finally:
        await pool.close()


async def test_reset_hook_preserves_search_path_across_release_and_reacquire(
    pg_dsn: str,
) -> None:
    """Pairing init= with reset= preserves search_path across release/reacquire
    on the same backend PID while still resetting per-checkout session GUCs."""
    schema = "reset_hook_search_path_test"
    admin = await asyncpg.connect(pg_dsn)
    try:
        await admin.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await admin.execute(f"CREATE SCHEMA {schema}")
    finally:
        await admin.close()

    async def init(conn: asyncpg.Connection) -> None:
        await conn.execute(f"SET search_path TO {schema}, public")

    async def reset(conn: asyncpg.Connection) -> None:
        reset_sql = conn.get_reset_query()
        await conn.execute(f"{reset_sql}\nSET search_path TO {schema}, public")

    provider = _StaticPgProvider(password="taskq")
    factory = make_pg_pool_factory(
        f"{pg_dsn}?sslmode=disable",
        provider,
        init_size=1,
        max_size=1,
        init=init,
        reset=reset,
    )

    pool = await factory()
    try:
        async with pool.acquire() as conn1:
            pid1 = await conn1.fetchval("SELECT pg_backend_pid()")
            search_path_first = await conn1.fetchval("SHOW search_path")
            assert search_path_first == f"{schema}, public"

            baseline_work_mem = await conn1.fetchval("SHOW work_mem")
            mutated_work_mem = "12MB" if baseline_work_mem != "12MB" else "16MB"
            await conn1.execute(f"SET work_mem = '{mutated_work_mem}'")
            assert await conn1.fetchval("SHOW work_mem") == mutated_work_mem

        async with pool.acquire() as conn2:
            pid2 = await conn2.fetchval("SELECT pg_backend_pid()")
            assert pid2 == pid1
            assert await conn2.fetchval("SHOW search_path") == f"{schema}, public"
            assert await conn2.fetchval("SHOW work_mem") == baseline_work_mem
    finally:
        await pool.close()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            await cleanup.close()
