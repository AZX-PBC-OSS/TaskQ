# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Behavioral proof that the caller-owned emit path resolves its types from ``pg_catalog``.

The api-reference's guarantee for a ``conn=`` page is that the caller's
``search_path`` cannot corrupt it. Operators are ``OPERATOR(pg_catalog.X)``
-qualified everywhere on that path, and every cast target type name is
``pg_catalog.``-qualified too — but an audit cannot prove that, and a
hand-maintained list of statements misses the next one added.

So the guard here is the mechanism itself. PostgreSQL resolves an unqualified
cast target through the session's ``search_path`` exactly as it resolves an
unqualified operator, so these tests install an **incompatible composite**
decoy type for every built-in the caller path casts to (``CREATE TYPE
decoy.text AS (poison pg_catalog.int4)``, and so on) and run the real entry
points under ``SET LOCAL search_path TO decoy, public, pg_catalog``.

Composite types are the load-bearing choice: a domain over the matching base
type would be silently defeated by PostgreSQL's implicit domain→base coercion
on a scalar cast, so ``pg_catalog.hashtext($1::text)`` would keep working and
the guard would prove nothing. A composite has no implicit cast to or from any
built-in, so every unqualified scalar, array and literal cast fails to
resolve — while every ``pg_catalog.``-qualified spelling passes.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows import EmitBackpressure
from taskq.workflows._emit import EmitStaleClaimError, emit_batch
from taskq.workflows.api._ctx import StepContext
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)

#: Every built-in type name the caller-owned path casts to, plus the ones its
#: comparisons rely on. Each becomes a composite decoy in a schema the caller
#: names FIRST in ``search_path``.
_DECOY_SCHEMA = "taskq_caller_path_decoy"
_DECOY_TYPE_NAMES = (
    "text",
    "uuid",
    "jsonb",
    "timestamptz",
    "int2",
    "int4",
    "int8",
    "float8",
    "bool",
    "regclass",
)

_DECOY_SEARCH_PATH = f'SET LOCAL search_path TO "{_DECOY_SCHEMA}", public, pg_catalog'


async def _install_decoy_schema(conn: asyncpg.Connection) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{_DECOY_SCHEMA}" CASCADE')
    await conn.execute(f'CREATE SCHEMA "{_DECOY_SCHEMA}"')
    for name in _DECOY_TYPE_NAMES:
        await conn.execute(f'CREATE TYPE "{_DECOY_SCHEMA}"."{name}" AS (poison pg_catalog.int4)')


async def _drop_decoy_schema(conn: asyncpg.Connection) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{_DECOY_SCHEMA}" CASCADE')


async def _claimed_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


async def _cursor_reader(pool: asyncpg.Pool, wsql: Any, source_id: JobId) -> StepContext:
    """The body's own context, bound to the real source row it reads."""
    return StepContext(
        flow_id=JobId(str(source_id)),
        job_id=source_id,
        node_key="src",
        attempt=1,
        claim_epoch=1,
        input={},
        _pool=pool,
        _wsql=wsql,
        _map_index=None,
    )


@asynccontextmanager
async def _jobs_triggers_quiet(conn: asyncpg.Connection, schema: str) -> AsyncGenerator[None, None]:
    """Take the estate's own ``jobs`` triggers out of the way for the probe.

    They are not the subject, and two of them carry their own unqualified cast
    targets in stored plpgsql (``notify_job_insert`` resolves
    ``TG_TABLE_SCHEMA::text`` through the session's ``search_path``), so a
    decoy path would red for the TRIGGER's reason rather than the page's. The
    emit's statements are what this guard measures; the trigger bodies are
    frozen migrated SQL, out of this change's reach.
    """
    await conn.execute(f'ALTER TABLE "{schema}".jobs DISABLE TRIGGER USER')
    try:
        yield
    finally:
        await conn.execute(f'ALTER TABLE "{schema}".jobs ENABLE TRIGGER USER')


async def _warm_caller_connection(
    pool: asyncpg.Pool,
    wsql: Any,
    *,
    flow_id: JobId,
    source_id: JobId,
    worker: JobId,
    attempt: int,
    epoch: int,
    caller: asyncpg.Connection,
) -> None:
    """Prove the page once on the caller's connection while its ``search_path``
    is still the caller's own.

    Two caches must be warm before the decoy path is installed, and neither is
    a fact about the emit: the schema's five-carrier capability verdict is
    cached per physical connection, and asyncpg introspects a cold parameter
    type through its own unqualified ``regtype::text`` cast. A cold cache under
    the decoy would red for the *instrument's* reason instead of the page's.
    """
    async with caller.transaction():
        await emit_batch(
            pool,
            wsql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=page_children([0], flow_id),
            cursor={"page": 0},
            max_in_flight=8,
            conn=caller,
            claim_lease=_LEASE,
        )
    # The lost-claim arm reads its own statement shape (the job_status enum
    # result), which asyncpg introspects through an unqualified
    # ``regtype::text`` cast of its own — one proved refusal warms it.
    with pytest.raises(EmitStaleClaimError):
        async with caller.transaction():
            await emit_batch(
                pool,
                wsql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=(epoch or 0) + 1000,
                children=page_children([1], flow_id),
                cursor={"page": 1},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )


async def test_an_unqualified_cast_target_resolves_to_the_callers_decoy_type(
    wf_conn: asyncpg.Connection,
) -> None:
    """The mechanism the end-to-end guards below rely on: under the decoy
    ``search_path`` every unqualified cast shape the caller path uses fails,
    and its ``pg_catalog.``-qualified counterpart succeeds.

    Each shape is checked because PostgreSQL fails them for different reasons
    (an unresolvable function for a scalar, a coercion refusal for an array, a
    malformed literal for one), so a single representative would understate
    what the guard actually covers."""
    stamp = datetime(2020, 1, 1, tzinfo=UTC)
    identifier = str(JobId("018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"))
    await _install_decoy_schema(wf_conn)
    # Codecs are resolved once per connection; warm them before the decoy path.
    await wf_conn.fetchval("SELECT $1::pg_catalog.uuid[]", [identifier])
    await wf_conn.fetchval("SELECT $1::pg_catalog.timestamptz", stamp)
    await wf_conn.fetchval("SELECT $1::pg_catalog.regclass", f'"{_DECOY_SCHEMA}".text')
    try:
        async with wf_conn.transaction():
            await wf_conn.execute(_DECOY_SEARCH_PATH)
            unqualified = (
                ("SELECT pg_catalog.hashtext($1::text)", ("x",)),
                ("SELECT $1::uuid = $2::uuid", (identifier, identifier)),
                ("SELECT '{}'::jsonb", ()),
                ("SELECT $1::uuid[]", ([identifier],)),
                ("SELECT $1::timestamptz", (stamp,)),
                ("SELECT $1::regclass", (f'"{_DECOY_SCHEMA}".text',)),
            )
            for statement, args in unqualified:
                with pytest.raises(asyncpg.PostgresError) as caught:
                    async with wf_conn.transaction():
                        await wf_conn.fetchval(statement, *args)
                assert "does not exist" in str(caught.value) or type(caught.value).__name__ in {
                    "CannotCoerceError",
                    "InvalidTextRepresentationError",
                    "UndefinedFunctionError",
                }, f"{statement} resolved a pg_catalog type name under the decoy: {caught.value}"

            qualified = (
                ("SELECT pg_catalog.hashtext($1::pg_catalog.text)", ("x",)),
                (
                    "SELECT $1::pg_catalog.uuid = $2::pg_catalog.uuid",
                    (identifier, identifier),
                ),
                ("SELECT '{}'::pg_catalog.jsonb", ()),
                ("SELECT $1::pg_catalog.uuid[]", ([identifier],)),
                ("SELECT $1::pg_catalog.timestamptz", (stamp,)),
                ("SELECT $1::pg_catalog.regclass", (f'"{_DECOY_SCHEMA}".text',)),
            )
            for statement, args in qualified:
                async with wf_conn.transaction():
                    assert await wf_conn.fetchval(statement, *args) is not None
    finally:
        await _drop_decoy_schema(wf_conn)


async def test_a_caller_owned_page_commits_and_reads_its_cursor_under_a_decoy_search_path(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A whole ``conn=`` page — children, edges, cursor checkpoint, admission
    lock, capacity observation — plus ``ctx.cursor(conn=...)`` run to success
    while every unqualified cast target in the session resolves to a decoy
    composite type."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    await _install_decoy_schema(wf_conn)
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the caller owns its own connection on the pool's target; the pool is never acquired.
    try:
        await _warm_caller_connection(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker=worker,
            attempt=attempt,
            epoch=epoch,
            caller=caller,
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
                children=page_children([1], flow_id),
                cursor={"page": 1},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
            reader = await _cursor_reader(wf_pool, wf_sql, source_id)
            assert (await reader.cursor(conn=caller)).get("page") == 1
    finally:
        await caller.close()
        await _drop_decoy_schema(wf_conn)

    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
        == 2
    ), "the pages' children must both be committed — under the decoy search_path"


async def test_a_capacity_refused_caller_page_and_a_stale_claim_refusal_hold_under_a_decoy_search_path(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The two caller-path refusal arms — the capacity observation that raises
    :class:`EmitBackpressure`, and the durable refused-claim read that names a
    lost claim — also resolve every type from ``pg_catalog``."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    await _install_decoy_schema(wf_conn)
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the caller owns its own connection on the pool's target; the pool is never acquired.
    try:
        await _warm_caller_connection(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker=worker,
            attempt=attempt,
            epoch=epoch,
            caller=caller,
        )
        async with _jobs_triggers_quiet(wf_conn, wf_schema), caller.transaction():
            await caller.execute(_DECOY_SEARCH_PATH)
            with pytest.raises(EmitBackpressure):
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=page_children([1], flow_id),
                    cursor={"page": 1},
                    max_in_flight=1,
                    conn=caller,
                    claim_lease=_LEASE,
                )
            with pytest.raises(EmitStaleClaimError):
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=(epoch or 0) + 1000,
                    children=page_children([2], flow_id),
                    cursor={"page": 2},
                    max_in_flight=8,
                    conn=caller,
                    claim_lease=_LEASE,
                )
            # The caller's transaction survived both refusals.
            assert await caller.fetchval("SELECT 1") == 1
    finally:
        await caller.close()
        await _drop_decoy_schema(wf_conn)

    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
        == 1
    ), "a refused page must write nothing"


async def test_verify_emit_capacity_objects_ignores_decoy_catalog_tables(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """``verify_emit_capacity_objects`` must resolve catalog relations from
    ``pg_catalog`` rather than trusting bare ``pg_attribute``/``pg_constraint``/
    ``pg_proc``/``pg_namespace``/``pg_trigger`` names on a caller-controlled
    ``search_path``."""
    from taskq.workflows._capability import (
        reset_emit_capability_cache,
        verify_emit_capacity_objects,
    )

    decoy = f"tq_cat_decoy_{wf_schema}"
    await wf_conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
    await wf_conn.execute(f'CREATE SCHEMA "{decoy}"')
    # Shadow catalog relations with empty decoy tables: bare FROM pg_attribute
    # resolves here before pg_catalog and falsely fails capability verification
    # (or lets a forged table spoof missing objects).
    await wf_conn.execute(
        f'CREATE TABLE "{decoy}".pg_attribute '
        "(attrelid oid, attname name, atttypid oid, atttypmod int, "
        "attnotnull bool, attisdropped bool, attnum smallint)"
    )
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the caller owns its own connection on the pool's target; the pool is never acquired.
    try:
        reset_emit_capability_cache(wf_schema)
        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path TO "{decoy}", pg_catalog')
            await verify_emit_capacity_objects(caller, wf_schema)
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
        reset_emit_capability_cache(wf_schema)


async def test_capability_catalog_sql_ignores_decoy_operators(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """Catalog predicates must pin their operators as well as their relations.

    A caller schema can shadow the ``sql_identifier = text`` operator used by
    the five-carrier read or the ``text || text`` operator used to name the
    capability objects. The first hides every real carrier; the second points
    the object probes at a missing name. Both must stay pinned to pg_catalog.
    """
    from taskq.workflows._capability import (
        reset_emit_capability_cache,
        verify_emit_capacity_objects,
    )

    decoy = f"tq_operator_decoy_{wf_schema}"
    await wf_conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
    await wf_conn.execute(f'CREATE SCHEMA "{decoy}"')
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".hide_schema('
        "information_schema.sql_identifier, pg_catalog.text) "
        "RETURNS pg_catalog.bool LANGUAGE sql IMMUTABLE AS 'SELECT false'"
    )
    await wf_conn.execute(
        f'CREATE OPERATOR "{decoy}".= ('
        "LEFTARG = information_schema.sql_identifier, "
        "RIGHTARG = pg_catalog.text, "
        f'FUNCTION = "{decoy}".hide_schema)'
    )
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".spoof_concat(pg_catalog.text, pg_catalog.text) '
        "RETURNS pg_catalog.text LANGUAGE sql IMMUTABLE AS "
        "'SELECT ''missing''::pg_catalog.text'"
    )
    await wf_conn.execute(
        f'CREATE OPERATOR "{decoy}".|| ('
        "LEFTARG = pg_catalog.text, RIGHTARG = pg_catalog.text, "
        f'FUNCTION = "{decoy}".spoof_concat)'
    )
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the caller owns its connection on the pool's target; no workflow-pool acquisition is involved.
    try:
        reset_emit_capability_cache(wf_schema)
        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path TO "{decoy}", pg_catalog')
            await verify_emit_capacity_objects(caller, wf_schema)
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
        reset_emit_capability_cache(wf_schema)
