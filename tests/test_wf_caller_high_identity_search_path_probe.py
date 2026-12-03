# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The caller-owned page's HIGH-identity and cold-cache arms under a caller-controlled ``search_path``.

The api-reference guarantees that a ``conn=`` page's own SQL resolves every
cast target, catalog relation, and operator from ``pg_catalog``, so the
caller's ``search_path`` cannot change what the page does
(``tests/test_wf_caller_path_type_name_qualification.py`` is the decoy-type
instrument for the warm-cache low-identity path).

A page carrying a record identity above ``MAP_INDEX_CEILING`` runs the
five-carrier schema read (``_emit_page`` → ``resolve_map_index_domain(conn,
schema)``) on the caller's own connection on every emit, and a fresh
connection's first bounded page runs the cold capability preflight
(``verify_emit_capacity_objects``) on the caller's connection. Both paths must
qualify their types, relations, and operators from ``pg_catalog`` so a caller
``search_path`` shadowing built-in type names cannot break or spoof them.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows._emit import emit_batch
from taskq.workflows._types import MAP_INDEX_CEILING, EmitChild
from tests._wf_fixtures import seed_flow
from tests.test_wf_caller_path_type_name_qualification import (
    _DECOY_SEARCH_PATH,
    _drop_decoy_schema,
    _install_decoy_schema,
)
from tests.test_wf_emit_tx_pins import claim_source, make_source

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)
#: One record past the smallint ceiling: the arm that probes the five carriers
#: on the caller's own connection (a supported identity on a bigint schema).
_HIGH_IDENTITY = MAP_INDEX_CEILING + 1


@asynccontextmanager
async def _jobs_triggers_quiet(conn: asyncpg.Connection, schema: str) -> AsyncGenerator[None, None]:
    """The estate's own ``jobs`` triggers carry unqualified cast targets in
    stored plpgsql, which is not what this probe measures (the same exclusion
    the qualification module makes, for the same reason)."""
    await conn.execute(f'ALTER TABLE "{schema}".jobs DISABLE TRIGGER USER')
    try:
        yield
    finally:
        await conn.execute(f'ALTER TABLE "{schema}".jobs ENABLE TRIGGER USER')


def _children(identities: list[int], flow_id: JobId) -> list[EmitChild]:
    return [
        EmitChild(
            step_key="screen",
            actor="wf",
            queue="default",
            payload={"application": {"app_id": index}},
            trace_id=f"app-{index}",
            map_index=index,
        )
        for index in identities
    ]


async def test_a_high_identity_caller_page_emits_under_a_decoy_search_path(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A page whose record identity is past the smallint ceiling must emit
    exactly like any other page on the caller's own connection — including
    while the session's ``search_path`` resolves the built-in type names to
    decoy composites."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    source_id = await make_source(wf_conn, wf_schema, flow_id, wf_sql)
    worker, attempt, epoch = await claim_source(wf_conn, wf_schema, source_id, claim_lease=_LEASE)

    await _install_decoy_schema(wf_conn)
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the caller owns its own connection on the pool's target; the pool is never acquired.
    try:
        # Warm what is not the page's own: the capability verdict for this
        # connection and asyncpg's per-connection codecs.
        async with caller.transaction():
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_children([0], flow_id),
                cursor={"page": 0},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
        async with _jobs_triggers_quiet(wf_conn, wf_schema), caller.transaction():
            await caller.execute(_DECOY_SEARCH_PATH)
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_children([_HIGH_IDENTITY], flow_id),
                cursor={"page": "high"},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
    finally:
        await caller.close()
        await _drop_decoy_schema(wf_conn)

    committed = int(
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
    )
    assert committed == 2, (
        "the high-identity caller page must commit its record beside the "
        f"low-identity page; {committed} child row(s) exist"
    )


async def test_a_bounded_caller_page_on_a_fresh_connection_emits_under_a_decoy_search_path(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The FIRST bounded page on a caller connection is the cold-cache case:
    the schema's capability verdict is not yet cached for that connection, so
    the page runs the five-carrier catalog read itself. The caller's
    ``search_path`` must not be able to break it."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    source_id = await make_source(wf_conn, wf_schema, flow_id, wf_sql)
    worker, attempt, epoch = await claim_source(wf_conn, wf_schema, source_id, claim_lease=_LEASE)

    await _install_decoy_schema(wf_conn)
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the caller owns its own connection on the pool's target; the pool is never acquired.
    try:
        # An UNBOUNDED page warms asyncpg's statement/codec state without
        # consulting the schema capability cache (which is what a bounded
        # page's first use would otherwise skip).
        async with caller.transaction():
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_children([0], flow_id),
                cursor={"page": 0},
                max_in_flight=None,
                conn=caller,
                claim_lease=_LEASE,
            )
        async with _jobs_triggers_quiet(wf_conn, wf_schema), caller.transaction():
            await caller.execute(_DECOY_SEARCH_PATH)
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_children([1], flow_id),
                cursor={"page": 1},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
    finally:
        await caller.close()
        await _drop_decoy_schema(wf_conn)

    committed = int(
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
    )
    assert committed == 2, (
        "the first bounded caller page on a connection must commit beside the "
        f"unbounded one; {committed} child row(s) exist"
    )
