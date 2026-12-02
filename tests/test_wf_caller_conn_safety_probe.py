# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Regression pins for the ``conn=`` door's caller-connection safety.

Three contracts the door must keep, each a deterministic refusal or a cheap
answer rather than a silent one:

1. a connection shared by two overlapping units of work is refused: asyncpg's
   inner "commit" is only a ``RELEASE SAVEPOINT``, so the outer unit's
   rollback would discard work the inner unit already reported as committed;
2. a transaction started outside asyncpg (a raw ``BEGIN``) is refused up
   front, instead of surfacing later as asyncpg's own ``InterfaceError`` —
   the class the ladder routes to RECLAIM as an infrastructure fault;
3. the cluster-identity proof is cached against a live connected pool holder,
   so a warmed pool dials once across caller pages rather than once per page.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows import EmitTransactionError
from taskq.workflows._emit import emit_batch
from taskq.workflows.api._runner_ladder import is_infra_fault
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)


def _page(page: list[int], flow_id: JobId) -> list[Any]:
    return page_children(page, flow_id)


async def _claimed_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


async def _children(conn: asyncpg.Connection, schema: str, source_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE parent_id = $1 AND step_key = 'screen'",
            source_id,
        )
    )


async def _cursor(conn: asyncpg.Connection, schema: str, source_id: JobId) -> Any:
    raw = await conn.fetchval(
        f"SELECT metadata->'emit_cursor' FROM \"{schema}\".jobs WHERE id = $1", source_id
    )
    return None if raw is None else (json.loads(raw) if isinstance(raw, str) else raw)


async def _stage_names(conn: asyncpg.Connection, schema: str) -> list[str]:
    rows = await conn.fetch(f'SELECT name FROM "{schema}".queues ORDER BY name')
    return [str(row["name"]) for row in rows]


# ── 1. two units sharing ONE caller connection ──────────────────────────


async def test_two_units_sharing_one_caller_connection_are_refused(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """Unit A opens the caller's transaction; unit B (a second coroutine on the
    SAME connection) opens ``async with caller.transaction()``, emits its own
    page and writes its own application row, and exits its block as a SUCCESS
    while unit A is suspended. Unit A then rolls back.

    The door promises the caller that a page "commits or rolls back as one
    unit" with its own work. B's block exits without error, so B's caller
    believes its unit committed — and B's page, edges, cursor and application
    row are all discarded by A's rollback, silently.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    stage = "stage-unit-b"
    a_emitted = asyncio.Event()
    b_exited = asyncio.Event()

    class _UnitARollbackError(Exception):
        pass

    caller = await wf_pool.acquire()
    try:

        async def unit_a() -> str:
            try:
                async with caller.transaction():
                    await emit_batch(
                        wf_pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=_page([0], flow_id),
                        cursor={"page": 0},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
                    a_emitted.set()
                    await b_exited.wait()
                    raise _UnitARollbackError
            except _UnitARollbackError:
                return "rolled_back"

        async def unit_b() -> str:
            await a_emitted.wait()
            try:
                async with caller.transaction():
                    await caller.execute(
                        f'INSERT INTO "{wf_schema}".queues (name) VALUES ($1)', stage
                    )
                    await emit_batch(
                        wf_pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=_page([1], flow_id),
                        cursor={"page": 1},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
                # A SUCCESSFUL exit here would be B's caller seeing a commit
                # whose rows unit A's rollback then discards.
                return "committed"
            finally:
                b_exited.set()

        outcomes = await asyncio.gather(unit_a(), unit_b(), return_exceptions=True)
    finally:
        await wf_pool.release(caller)

    refused = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
    observed = {
        "outcomes": [o if isinstance(o, str) else f"{type(o).__name__}: {o}" for o in outcomes],
        "children": await _children(wf_conn, wf_schema, source_id),
        "cursor": await _cursor(wf_conn, wf_schema, source_id),
        "stages": await _stage_names(wf_conn, wf_schema),
    }
    assert refused, (
        "unit B exited its `async with caller.transaction()` block as a SUCCESS "
        f"while unit A's rollback discarded every row it wrote: {observed}"
    )
    assert isinstance(refused[0], EmitTransactionError), (
        f"a shared caller connection must be a deterministic refusal; got {observed}"
    )


# ── 2. a transaction asyncpg does not own ───────────────────────────────


async def test_a_manually_started_caller_transaction_is_a_deterministic_refusal(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A caller that opened its transaction with raw SQL passes every preflight
    leg (`is_in_transaction()` is true), and the door then fails at the
    savepoint with asyncpg's own ``InterfaceError`` — which the ladder routes
    to RECLAIM as an infrastructure fault rather than the deterministic
    ``EmitTransactionError`` the door documents for every mismatch."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute("BEGIN")
    try:
        with pytest.raises(BaseException) as caught:
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0], flow_id),
                cursor={"page": 0},
                conn=wf_conn,
                claim_lease=_LEASE,
            )
    finally:
        await wf_conn.execute("ROLLBACK")

    raised = caught.value
    assert isinstance(raised, EmitTransactionError), (
        "a transaction started outside asyncpg reached the savepoint and "
        f"escaped as {type(raised).__name__}: {raised} "
        f"(routes to reclaim as an infra fault: {is_infra_fault(raised)})"
    )


# ── 3. the cluster-identity cache's holder ──────────────────────────────


async def test_cluster_identity_cache_keys_a_live_connected_pool_holder(
    module_pg_schema: Any,
    wf_schema: str,
    wf_sql: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_pool_cluster_identity`` caches on a LIVE connected pool holder.

    asyncpg fills ``_holders`` 0..max_size-1 and its ``_PoolConnectionHolderQueue``
    hands a holder out by scanning that list from the END, so ``_holders[0]`` is
    the holder it hands out LAST and is normally cold. The identity proof must
    therefore key on a live current-generation holder, so the pool dials once
    (page 0's cold proof — ``pool.acquire()`` is never used on this path) and
    serves every later page from the cache, instead of dialing a brand-new
    connection per page outside the pool's own ceiling.
    """
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=0, init_size=1, max_size=5)
    real_connect = asyncpg.connection.connect
    dials: list[tuple[Any, ...]] = []

    async def counting_connect(*args: Any, **kwargs: Any) -> Any:
        dials.append(args)
        return await real_connect(*args, **kwargs)

    try:
        # Warm the pool the way a worker does: one acquire, one release.
        async with pool.acquire() as warm:
            await warm.fetchval("SELECT 1")
        connected = [i for i, holder in enumerate(pool._holders) if holder._con is not None]
        assert connected, "the pool has no live connection at all"
        assert 0 not in connected, (
            f"holder 0 already holds a live connection (holders live: {connected})"
        )

        monkeypatch.setattr(asyncpg.connection, "connect", counting_connect)
        # Keep the custom-connector guard's identity check passing.
        pool._connect = counting_connect

        flow_id, source_id, worker, attempt, epoch = await _claimed_source(
            wf_conn := await asyncpg.connect(module_pg_schema.pg_dsn), wf_schema, wf_sql
        )
        try:
            async with pool.acquire() as caller:
                for page in (0, 1):
                    async with caller.transaction():
                        await emit_batch(
                            pool,
                            wf_sql,
                            flow_id=flow_id,
                            source_id=source_id,
                            worker_id=worker,
                            attempt=attempt,
                            claim_epoch=epoch,
                            children=_page([page], flow_id),
                            cursor={"page": page},
                            conn=caller,
                            claim_lease=_LEASE,
                        )
        finally:
            await wf_conn.close()
    finally:
        await pool.close()

    assert len(dials) == 1, (
        f"the identity proof dialed a fresh connection {len(dials)} time(s) for two "
        "caller-owned pages: page 0 must prove the identity once and page 1 must "
        "read it from the cache keyed on a live pool holder"
    )
