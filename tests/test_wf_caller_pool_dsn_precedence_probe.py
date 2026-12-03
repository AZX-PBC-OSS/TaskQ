# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The estate check's database leg when a pool DSN names its database twice.

``_pool_database`` reads the database out of the pool's constructor state so
``verify_caller_transaction`` can compare it with the caller connection's
``current_database()``. asyncpg resolves a DSN's database from the URI *path*
first and only falls back to the ``dbname``/``database`` query parameters when
the path names none (``connect_utils._parse_connect_dsn_and_args``). The door's
read-back must agree with the library it is reading for — a read-back that
preferred the query parameter would name a database the pool never dials, and
a caller connected to *that* database would pass the comparison and commit its
page into an estate the run does not belong to.

This pins both directions through the shipped door against a real cluster: the
path-named database is accepted, and the query-named one is refused.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

from taskq.workflows import EmitTransactionError
from taskq.workflows._emit import emit_batch
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)


def _dsn_for(dsn: str, database: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit((parts.scheme, parts.netloc, f"/{database}", "", ""))


def _both_spellings_dsn(dsn: str, *, query_database: str) -> str:
    """The same target with the database in the path AND in the query."""
    parts = urlsplit(dsn)
    path_database = parts.path.removeprefix("/")
    return urlunsplit(
        (parts.scheme, parts.netloc, f"/{path_database}", f"dbname={query_database}", "")
    )


async def test_the_database_leg_compares_against_the_database_the_pool_dials(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A pool DSN naming both a path database and a ``dbname`` query parameter
    dials the PATH database; the door must accept that database's caller and
    refuse the query-named one."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    source_id = await make_source(wf_conn, wf_schema, flow_id, wf_sql)
    worker, attempt, epoch = await claim_source(wf_conn, wf_schema, source_id, claim_lease=_LEASE)

    pool_dsn = _both_spellings_dsn(module_pg_schema.pg_dsn, query_database="postgres")
    pool = await asyncpg.create_pool(pool_dsn, min_size=1, max_size=2)
    try:
        async with pool.acquire() as pooled:
            dialled = await pooled.fetchval("SELECT current_database()")
        assert dialled == urlsplit(module_pg_schema.pg_dsn).path.removeprefix("/"), (
            "asyncpg no longer prefers the DSN path over the dbname query "
            f"parameter — the door's read-back is calibrated against {dialled!r}"
        )

        accepted = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            async with accepted.transaction():
                await emit_batch(
                    pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=page_children([0], flow_id),
                    cursor={"page": 0},
                    conn=accepted,
                    claim_lease=_LEASE,
                )
        finally:
            await accepted.close()

        other = await asyncpg.connect(_dsn_for(module_pg_schema.pg_dsn, "postgres"))
        refused = False
        try:
            async with other.transaction():
                try:
                    await emit_batch(
                        pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=page_children([1], flow_id),
                        cursor={"page": 1},
                        conn=other,
                        claim_lease=_LEASE,
                    )
                except EmitTransactionError:
                    refused = True
        finally:
            await other.close()
    finally:
        await pool.close()

    assert refused, (
        "a caller connected to the database named only in the DSN's query "
        "parameter was admitted, while the pool dials the path database"
    )
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
        == 1
    ), "the accepted page committed, and the refused page wrote nothing"
