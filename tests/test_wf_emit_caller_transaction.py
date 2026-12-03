# ruff: noqa: S608  # Why: schema is a fixture-derived test identifier; every value is $-bound.
"""Behavioral tests for caller-owned transaction emits (``conn=``)."""

from __future__ import annotations

import asyncio
import enum
import json
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

import taskq.workflows as wf
import taskq.workflows._emit as emit_mod
from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.backend._sql import build_heartbeat_sql
from taskq.backend._sweeps import sweep_expired_locks
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import JobsApp
from taskq.testing.pg import create_running_job, create_worker
from taskq.worker.shutdown import drain_local_queue_to_pending
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._types import EmitChild
from taskq.workflows.api._ctx import build_step_context
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)
_AT_RISK_GAP_S = 10.5
_HOLD_JSON = json.dumps({"wf_caller_emit_hold": True})


@dataclass(frozen=True, slots=True)
class _Claim:
    pool: asyncpg.Pool
    wsql: WorkflowSql
    schema: str
    flow_id: JobId
    source_id: JobId
    worker_id: JobId
    attempt: int
    epoch: int

    async def stage(self, conn: Any, name: str) -> None:
        await conn.execute(f'INSERT INTO "{self.schema}".queues (name) VALUES ($1)', name)

    async def emit(
        self,
        items: list[int] | list[EmitChild],
        cursor: dict[str, object],
        *,
        conn: Any = None,
        attempt: int | None = None,
        max_in_flight: int | None = None,
        lease: timedelta | None = _LEASE,
    ) -> tuple[JobId, ...]:
        kids = (
            [i for i in items if isinstance(i, EmitChild)]
            if items and isinstance(items[0], EmitChild)
            else page_children([i for i in items if isinstance(i, int)], self.flow_id)
        )
        return await emit_mod.emit_batch(
            self.pool,
            self.wsql,
            flow_id=self.flow_id,
            source_id=self.source_id,
            worker_id=self.worker_id,
            attempt=self.attempt if attempt is None else attempt,
            claim_epoch=self.epoch,
            children=kids,
            cursor=cursor,
            max_in_flight=max_in_flight,
            conn=conn,
            claim_lease=lease,
        )

    def ctx(self) -> wf.StepContext:
        return build_step_context(
            flow_id=self.flow_id,
            job_id=self.source_id,
            node_key="source",
            attempt=self.attempt,
            claim_epoch=self.epoch,
            pool=self.pool,
            wsql=self.wsql,
            input=None,
            worker_id=self.worker_id,
            is_chain_source=True,
            lock_lease=_LEASE,
        )

    async def obs(self, conn: Any) -> dict[str, Any]:
        s = self.schema
        row = await conn.fetchrow(
            f"SELECT status::text AS status, metadata->'{emit_mod.EMIT_CURSOR_KEY}' AS cursor, "
            "metadata ? 'wf_caller_emit_hold' AS holds, "
            "EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) AS lease_s, "
            f"(SELECT count(*) FROM \"{s}\".jobs WHERE parent_id = $1 AND step_key = 'screen') "
            f'AS children, (SELECT count(*) FROM "{s}".wf_edge WHERE flow_id = $2) AS edges '
            f'FROM "{s}".jobs WHERE id = $1',
            self.source_id,
            self.flow_id,
        )
        assert row is not None
        out = dict(row)
        if isinstance(out["cursor"], str):
            out["cursor"] = json.loads(out["cursor"])
        out["stages"] = sorted(
            str(r["name"]) for r in await conn.fetch(f'SELECT name FROM "{s}".queues')
        )
        return out

    async def summary(self, conn: Any) -> tuple[list[str], int, int, Any, bool]:
        o = await self.obs(conn)
        return (o["stages"], int(o["children"]), int(o["edges"]), o["cursor"], bool(o["holds"]))


async def _locks(conn: Any) -> int:
    q = "SELECT count(*) FROM pg_catalog.pg_locks WHERE pid = pg_catalog.pg_backend_pid() AND locktype = 'advisory'"
    return int(await conn.fetchval(q))


async def _status_holds(conn: Any, schema: str, job_id: JobId) -> tuple[str, bool]:
    q = f"SELECT status::text AS s, metadata ? 'wf_caller_emit_hold' AS h FROM \"{schema}\".jobs WHERE id = $1"
    row = await conn.fetchrow(q, job_id)
    assert row is not None
    return str(row["s"]), bool(row["h"])


async def _claim(
    conn: Any, pool: asyncpg.Pool, schema: str, wsql: WorkflowSql, *, lease: timedelta = _LEASE
) -> _Claim:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    w, att, ep = await claim_source(conn, schema, source_id, claim_lease=lease)
    return _Claim(pool, wsql, schema, flow_id, source_id, w, att, ep)


class _Ok(enum.Enum):
    OK = "ok"


_RUNNER_TARGET: list[Any] = [None, ""]


async def _leaf(ctx: wf.StepContext, item: object) -> _Ok:
    del ctx, item
    return _Ok.OK


def _leaf_chain(tag: str) -> wf.Chain:
    step = wf.Step(body=_leaf, outcomes=_Ok, route=wf.Route({_Ok.OK: wf.DONE}))
    return wf.Chain(name=f"c-{tag}-{new_uuid().hex[:8]}", start="leaf", steps={"leaf": step})


async def _runner_source(ctx: wf.StepContext) -> None:
    pool, schema = _RUNNER_TARGET
    chain = _leaf_chain("body")
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(f'INSERT INTO "{schema}".queues (name) VALUES ($1)', f"s-{ctx.flow_id}")
        child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"t-{ctx.flow_id}-0")
        await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)


async def test_caller_commit_atomically_lands_app_write_children_and_cursor(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """Caller app writes, children, edges, cursor, and hold mark commit as one unit."""
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    ctx = c.ctx()
    async with wf_pool.acquire() as caller, caller.transaction():
        await c.stage(caller, "app-row")
        assert await ctx.cursor(conn=caller) == {}
        p0 = await ctx.emit_batch(page_children([0, 1], c.flow_id), cursor={"page": 0}, conn=caller)
        assert len(p0) == 2 and await ctx.cursor(conn=caller) == {"page": 0}
        await ctx.emit_batch(page_children([2], c.flow_id), cursor={"page": 1}, conn=caller)
        assert await ctx.cursor(conn=caller) == {"page": 1}
        assert await c.summary(wf_conn) == ([], 0, 0, None, False) and await ctx.cursor() == {}

    assert await c.summary(wf_conn) == (["app-row"], 3, 3, {"page": 1}, True)
    assert float((await c.obs(wf_conn))["lease_s"]) > 50.0


async def test_flow_runner_wires_caller_tx_and_requires_claim_lease(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """FlowRunner with lock_lease commits caller-tx emit; without lock_lease fails cleanly."""
    _RUNNER_TARGET[:] = [wf_pool, wf_schema]
    name, app = f"caller_tx_{new_uuid().hex[:8]}", wf.WorkflowApp()

    @app.workflow(name)
    def _wf() -> wf.Promise[object]:
        return wf.build(wf.chain_source(_leaf_chain("outer"), _runner_source, key="src"))

    compiled = app.get(name)
    flow_ids: list[JobId] = []
    try:
        for lease in (_LEASE, None):
            runner = wf.FlowRunner(compiled, wf_pool, wf_schema, lock_lease=lease)
            try:
                fid = (await runner.create_flow()).flow_id
                assert await runner.drive(fid, max_ticks=30) == "terminal"
                flow_ids.append(fid)
            finally:
                await runner.aclose()
    finally:
        _RUNNER_TARGET[:] = [None, ""]

    ok_id, bad_id = flow_ids
    stages = {str(r["name"]) for r in await wf_conn.fetch(f'SELECT name FROM "{wf_schema}".queues')}
    assert f"s-{ok_id}" in stages and f"s-{bad_id}" not in stages
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS s, attempt, error_class FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'src'",
        bad_id,
    )
    assert row is not None and (row["s"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "EmitTransactionError",
    )


async def test_caller_rollback_discards_app_write_children_and_cursor(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """Rolling back the outer caller tx discards app writes, children, edges, cursor, and hold."""
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    with pytest.raises(RuntimeError, match="abort"):
        async with wf_pool.acquire() as caller, caller.transaction():
            await c.stage(caller, "rb-row")
            await c.emit([0, 1], {"page": 0}, conn=caller)
            assert (await c.obs(caller))["children"] == 2
            raise RuntimeError("abort")

    assert await c.summary(wf_conn) == ([], 0, 0, None, False)


async def test_savepoint_rollback_keeps_outer_tx_usable_and_releases_lock(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """Poison, fenced, and diverged emits roll back their savepoint and release advisory locks."""
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    poison = EmitChild("screen", "probe", "default", {}, map_index=2**63, trace_id="p")
    async with wf_pool.acquire() as caller, caller.transaction():
        await c.stage(caller, "sp-a")
        with pytest.raises(emit_mod.MapIndexExhaustedError):
            await c.emit([*page_children([0], c.flow_id), poison], {"page": 0}, conn=caller)
        with pytest.raises(emit_mod.EmitFencedError):
            await c.emit([0], {"page": 0}, conn=caller, attempt=c.attempt + 9)
        assert await _locks(caller) == 0
    assert await c.summary(wf_conn) == (["sp-a"], 0, 0, None, False)

    await c.emit([0], {"page": 0}, lease=None)
    async with wf_pool.acquire() as caller, caller.transaction():
        await c.stage(caller, "sp-b")
        with pytest.raises(emit_mod.PageDivergedError):
            await c.emit([0], {"page": 99}, conn=caller)
        assert await _locks(caller) == 0
    assert await c.summary(wf_conn) == (["sp-a", "sp-b"], 1, 1, {"page": 0}, False)


async def test_caller_misuse_wrong_database_and_trigger_search_path_refused(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_schema: Any,
) -> None:
    """Non-tx, wrapper, raw BEGIN, isolation/RO, closed, wrong DB, and trigger errors refuse."""
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    async with wf_pool.acquire() as raw:
        with pytest.raises(wf.EmitTransactionError):
            await c.emit([0], {"page": 0}, conn=raw)
        async with raw.transaction():
            with pytest.raises(wf.EmitTransactionError):
                await c.emit([0], {"page": 0}, conn=object())
            async with emit_mod.caller_conn_guard(raw):
                with pytest.raises(wf.EmitTransactionError):
                    await c.emit([0], {"page": 0}, conn=raw)
        await raw.execute("BEGIN")
        try:
            with pytest.raises(wf.EmitTransactionError):
                await c.emit([0], {"page": 0}, conn=raw)
        finally:
            await raw.execute("ROLLBACK")
        for tx_kw in ({"isolation": "repeatable_read"}, {"readonly": True}):
            async with raw.transaction(**tx_kw):
                with pytest.raises(wf.EmitTransactionError):
                    await c.emit([0], {"page": 0}, conn=raw)
        async with raw.transaction():
            with pytest.raises(asyncpg.PostgresError):
                await raw.execute("SELECT 1 / 0")
            with pytest.raises(asyncpg.InFailedSQLTransactionError):
                await c.emit([0], {"page": 0}, conn=raw)

    closed = await asyncpg.connect(module_pg_schema.pg_dsn)
    await closed.close()
    released = await wf_pool.acquire()
    await wf_pool.release(released)
    for bad_conn in (closed, released):
        with pytest.raises(wf.EmitTransactionError):
            await c.emit([0], {"page": 0}, conn=bad_conn)

    # Wrong DB refused even when caller search_path shadows current_database().
    p = urlsplit(module_pg_schema.pg_dsn)
    other = await asyncpg.connect(
        urlunsplit((p.scheme, p.netloc, "/postgres", p.query, p.fragment))
    )
    decoy = f"decoy_{new_uuid().hex[:8]}"
    try:
        db = p.path.removeprefix("/")
        await other.execute(
            f'CREATE SCHEMA "{decoy}"; '
            f'CREATE FUNCTION "{decoy}".current_database() RETURNS text '
            f"LANGUAGE sql AS $$ SELECT '{db}' $$"
        )
        async with other.transaction():
            await other.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
            with pytest.raises(wf.EmitTransactionError, match="postgres"):
                await c.emit([0], {"page": 0}, conn=other)
            assert await _locks(other) == 0
    finally:
        await other.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
        await other.close()

    # Trigger search_path failure on INSERT raises EmitTransactionError cleanly.
    trig = f"trig_{new_uuid().hex[:8]}"
    await wf_conn.execute(
        f'CREATE SCHEMA "{trig}"; '
        f'CREATE FUNCTION "{trig}".convert_to(text, text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$'
    )
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path = "{trig}", pg_catalog')
            with pytest.raises(wf.EmitTransactionError, match="search_path"):
                await c.emit([0], {"page": 0}, conn=caller)
            assert await _locks(caller) == 0
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA IF EXISTS "{trig}" CASCADE')

    assert await c.summary(wf_conn) == ([], 0, 0, None, False)


async def test_caller_backpressure_and_reserved_arm_precheck_before_lock(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_schema: Any,
) -> None:
    """Multi-page backpressure keeps page 0; reserved precheck refuses before advisory lock."""
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    async with wf_pool.acquire() as caller, caller.transaction():
        await c.stage(caller, "bp-row")
        await c.emit([0, 1], {"page": 0}, conn=caller, max_in_flight=3)
        with pytest.raises(wf.EmitBackpressure) as exc:
            await c.emit([2, 3], {"page": 1}, conn=caller, max_in_flight=3)
        assert (exc.value.page_width, exc.value.bound, exc.value.outstanding) == (2, 3, 2)
    assert await c.summary(wf_conn) == (["bp-row"], 2, 2, {"page": 0}, True)

    # Reserved-arm precheck refuses over-wide and over-capacity pages BEFORE taking advisory lock.
    rc = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    await rc.emit([9], {"page": -1}, lease=None)  # 1 live child row charging capacity
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        rc.source_id,
        json.dumps({"wf_emit_reservation": {"version": 1, "width": 2}}),
    )
    holder = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with holder.transaction():
            await holder.execute(wf_sql.emit_admission_lock, str(rc.flow_id))
            async with wf_pool.acquire() as caller, caller.transaction():
                for err, items, mif in (
                    (emit_mod.EmitReservationExceededError, [0, 1, 2], 3),
                    (wf.EmitBackpressure, [0, 1], 2),
                ):
                    with pytest.raises(err):
                        await asyncio.wait_for(
                            rc.emit(items, {"page": 0}, conn=caller, max_in_flight=mif), timeout=2.0
                        )
    finally:
        await holder.close()


async def test_hold_mark_sweep1_deferral_and_lease_renewal_visibility(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """Sweep 1 defers a marked source by one lease; gated renewal clears the mark."""
    lease, grant, z = timedelta(seconds=1), timedelta(seconds=7), timedelta(0)
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql, lease=lease)
    vw = new_uuid()
    await create_worker(wf_conn, wf_schema, vw)
    vanilla = await create_running_job(wf_conn, wf_schema, vw, with_events=False)
    expired_q = (
        f"UPDATE \"{wf_schema}\".jobs SET lock_expires_at = clock_timestamp() - interval '1s'"
    )
    await wf_conn.execute(
        f"{expired_q}, metadata = $2::jsonb WHERE id = $1",
        vanilla,
        json.dumps({"wf_caller_emit_hold": True, "keep": "mine"}),
    )
    async with wf_pool.acquire() as caller, caller.transaction():
        await c.emit([0], {"page": 0}, conn=caller, lease=lease)
        q = f'SELECT lock_expires_at <= clock_timestamp() FROM "{wf_schema}".jobs WHERE id = $1'
        await wait_for_condition(
            lambda: caller.fetchval(q, c.source_id), description="lapse", timeout=5.0
        )

    assert (await c.obs(wf_conn))["holds"] is True
    assert (
        await sweep_expired_locks(
            wf_conn, z, z, schema=wf_schema, batch_size=100, claim_lease=grant
        )
        == 1
    )
    assert await _status_holds(wf_conn, wf_schema, vanilla) == ("pending", True)
    d = await c.obs(wf_conn)
    assert (d["status"], bool(d["holds"])) == ("running", False) and 5.0 < float(
        d["lease_s"]
    ) <= 7.5

    async with wf_pool.acquire() as caller, caller.transaction():
        await c.emit([1], {"page": 1}, conn=caller, lease=_LEASE)
    _, gated_sql, _ = build_heartbeat_sql(wf_schema, renewal_threshold=timedelta(seconds=300))
    ren = await wf_conn.fetchrow(
        gated_sql, c.worker_id, _LEASE, [], timedelta(seconds=300), _AT_RISK_GAP_S
    )
    assert ren is not None and int(ren["renewed_count"]) == 1
    assert (await c.obs(wf_conn))["holds"] is False

    await wf_conn.execute(f"{expired_q} WHERE id = $1", c.source_id)
    assert (
        await sweep_expired_locks(
            wf_conn, z, z, schema=wf_schema, batch_size=100, claim_lease=grant
        )
        == 1
    )
    assert (await c.obs(wf_conn))["status"] == "pending"


async def test_hold_mark_stripped_by_shutdown_drain_and_retry_rearm(
    clean_jobs_app: JobsApp,
) -> None:
    """Shutdown drain and retry CAS / skip-rearm strip wf_caller_emit_hold on workflow nodes."""
    deps = clean_jobs_app.deps
    schema, pool = deps.settings.schema_name, deps.dispatcher_pool
    wsql = WorkflowSql.build(schema)
    async with pool.acquire() as conn:
        c = await _claim(conn, pool, schema, wsql)
        vanilla = await create_running_job(conn, schema, c.worker_id, with_events=False)
        upd = f'UPDATE "{schema}".jobs SET started_at = clock_timestamp(),'
        await conn.execute(
            f"{upd} metadata = metadata || $2::jsonb WHERE id = $1", c.source_id, _HOLD_JSON
        )
        await conn.execute(
            f"{upd} metadata = $2::jsonb WHERE id = $1",
            vanilla,
            json.dumps({"wf_caller_emit_hold": True, "keep": "caller"}),
        )
        assert await drain_local_queue_to_pending(deps, c.worker_id) == 2
        assert await _status_holds(conn, schema, c.source_id) == ("pending", False)
        assert await _status_holds(conn, schema, vanilla) == ("pending", True)

        skip_id = await make_source(conn, schema, c.flow_id, wsql)
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'failed', metadata = metadata || $2::jsonb WHERE id = $1",
            c.source_id,
            _HOLD_JSON,
        )
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET step_key = 'peer', status = 'succeeded', "
            "result = '{\"skipped\": true}'::jsonb, metadata = metadata || $2::jsonb WHERE id = $1",
            skip_id,
            _HOLD_JSON,
        )
        assert (
            await wf.retry_workflow_node(pool, schema=schema, flow_id=c.flow_id, node_key="source")
            == 1
        )
        assert await _status_holds(conn, schema, c.source_id) == ("pending", False)
        assert await _status_holds(conn, schema, skip_id) == ("pending", False)


async def test_caller_owned_emit_does_not_deadlock_on_single_connection_pool(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_schema: Any,
) -> None:
    """Holding the sole connection of a max_size=1 pool must never hang in preflight."""
    tiny = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    try:
        c = await _claim(wf_conn, tiny, wf_schema, wf_sql)
        try:
            async with tiny.acquire() as caller, caller.transaction():
                ids = await asyncio.wait_for(
                    c.emit([0], {"page": 0}, conn=caller),
                    timeout=5.0,
                )
        except wf.EmitTransactionError:
            assert await c.summary(wf_conn) == ([], 0, 0, None, False)
            return
        assert len(ids) == 1
    finally:
        await tiny.close()
    assert await c.summary(wf_conn) == ([], 1, 1, {"page": 0}, True)


class _DuckTypedConnection:
    """Wrapper exposing asyncpg's transaction surface that returns no preflight row."""

    def __init__(self, inner: asyncpg.Connection) -> None:
        self._inner = inner

    def is_closed(self) -> bool:
        return bool(self._inner.is_closed())

    def is_in_transaction(self) -> bool:
        return bool(self._inner.is_in_transaction())

    def transaction(self) -> Any:
        return self._inner.transaction()

    async def fetchrow(self, query: str, *args: object) -> None:
        del query, args
        return None


async def test_foreign_cluster_with_the_same_database_name_is_refused(
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """Cluster identity, not merely the database name, fences a caller connection.

    The foreign cluster deliberately carries a database with the workflow's
    name: a database-only check would admit it. The matching-target control
    after the refusal also exercises the cache's refresh-on-mismatch path.
    """
    from testcontainers.community.postgres import PostgresContainer

    from taskq.testing._shared_containers import (  # pyright: ignore[reportPrivateUsage]  # Why: the second cluster must run the suite's pinned PostgreSQL image.
        _PG_IMAGE,
        with_ephemeral_data,
    )

    primary = urlsplit(module_pg_schema.pg_dsn)
    database = primary.path.removeprefix("/")
    container = with_ephemeral_data(
        PostgresContainer(image=_PG_IMAGE, username="taskq", password="taskq", dbname="taskq")
    )
    with container:
        foreign_base = urlsplit(container.get_connection_url())
        admin_dsn = urlunsplit(("postgresql", foreign_base.netloc, "/taskq", "", ""))
        admin = await asyncpg.connect(admin_dsn)
        foreign: asyncpg.Connection | None = None
        try:
            if database != "taskq":
                await admin.execute(f'CREATE DATABASE "{database}"')
            foreign_dsn = urlunsplit(("postgresql", foreign_base.netloc, f"/{database}", "", ""))
            foreign = await asyncpg.connect(foreign_dsn)
            async with foreign.transaction():
                with pytest.raises(wf.EmitTransactionError, match="cluster"):
                    await emit_mod.verify_caller_transaction(foreign, wf_pool)
        finally:
            if foreign is not None:
                await foreign.close()
            await admin.close()

    async with wf_pool.acquire() as matching, matching.transaction():
        await emit_mod.verify_caller_transaction(matching, wf_pool)


async def test_non_asyncpg_duck_typed_connection_is_refused(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
) -> None:
    """Preflight must refuse duck-typed non-asyncpg wrappers fail-closed."""
    async with wf_conn.transaction():
        with pytest.raises(wf.EmitTransactionError):
            await emit_mod.verify_caller_transaction(_DuckTypedConnection(wf_conn), wf_pool)


async def test_cold_single_connection_pool_runner_commits_its_caller_owned_page(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_schema: Any
) -> None:
    """A real FlowRunner on a cold ``max_size=1`` pool commits its ``conn=`` page.

    The body holds the pool's ONLY connection for the whole page, so the pool's
    cluster identity has to be cached before the body opens its transaction:
    resolving it there would need a connection the caller itself is holding.
    The runner-door prime is what makes a caller-owned page genuinely
    zero-acquire in steady state, and this is the case that proves it (without
    the prime the emit refuses instead of committing).
    """
    tiny = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    emit_mod._POOL_TARGETS.clear()
    name, app = f"cold_pool_prime_{new_uuid().hex[:8]}", wf.WorkflowApp()
    chain = _leaf_chain("cold")
    committed: list[int] = []

    async def _source(ctx: wf.StepContext) -> None:
        async with tiny.acquire() as conn, conn.transaction():
            child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"t-{ctx.flow_id}")
            committed.append(len(await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)))

    @app.workflow(name)
    def _wf() -> wf.Promise[object]:
        return wf.build(wf.chain_source(chain, _source, key="src"))

    try:
        runner = wf.FlowRunner(app.get(name), tiny, wf_schema, lock_lease=_LEASE)
        try:
            flow_id = (await runner.create_flow()).flow_id
            assert await runner.drive(flow_id, max_ticks=60) == "terminal"
        finally:
            await runner.aclose()

        assert committed == [1]
        source = await wf_conn.fetchrow(
            f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
            flow_id,
        )
        assert source is not None and source["status"] == "succeeded", source
        metadata = source["metadata"]
        decoded = json.loads(metadata) if isinstance(metadata, str) else metadata
        assert decoded.get(emit_mod.EMIT_CURSOR_KEY) == {"page": 0}
    finally:
        emit_mod._POOL_TARGETS.clear()
        await tiny.close()


async def test_prime_failure_only_refuses_the_conn_owned_page(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unprimable pool never fails body entry; only a ``conn=`` page refuses.

    A restricted ``pg_control_system()`` role or a saturated pool makes the
    prime fail. That must cost a streaming source nothing unless it actually
    hands TaskQ its own transaction: without ``conn=`` the body runs normally,
    and with ``conn=`` the preflight refuses deterministically rather than
    emitting against an unverifiable target.
    """
    from taskq.workflows.api._runner_errors import EmitTransactionError

    async def _refuse(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise EmitTransactionError("the workflow pool cannot verify its target")

    monkeypatch.setattr(emit_mod, "_pool_target", _refuse)

    ran: list[str] = []
    chain = _leaf_chain("prime")

    async def _plain(ctx: wf.StepContext) -> None:
        child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"p-{ctx.flow_id}")
        await ctx.emit_batch([child], cursor={"page": 0})
        ran.append("plain")

    async def _caller_owned(ctx: wf.StepContext) -> None:
        async with wf_pool.acquire() as conn, conn.transaction():
            child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"c-{ctx.flow_id}")
            await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)

    name, app = f"prime_{new_uuid().hex[:8]}", wf.WorkflowApp()

    @app.workflow(name)
    def _wf() -> wf.Promise[object]:
        return wf.build(wf.chain_source(chain, _plain, key="plain"))

    name_conn, app_conn = f"prime_conn_{new_uuid().hex[:8]}", wf.WorkflowApp()

    @app_conn.workflow(name_conn)
    def _wf_conn() -> wf.Promise[object]:
        return wf.build(wf.chain_source(chain, _caller_owned, key="caller"))

    flow_ids: list[JobId] = []
    for compiled in (app.get(name), app_conn.get(name_conn)):
        runner = wf.FlowRunner(compiled, wf_pool, wf_schema, lock_lease=_LEASE)
        try:
            flow_id = (await runner.create_flow()).flow_id
            assert await runner.drive(flow_id, max_ticks=60) == "terminal"
            flow_ids.append(flow_id)
        finally:
            await runner.aclose()

    plain_id, caller_id = flow_ids
    assert ran == ["plain"]
    plain = await wf_conn.fetchrow(
        f'SELECT status::text AS status FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'plain'",
        plain_id,
    )
    assert plain is not None and plain["status"] == "succeeded", plain
    refused = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'caller'",
        caller_id,
    )
    assert refused is not None and (
        refused["status"],
        refused["error_class"],
    ) == ("failed", "EmitTransactionError"), refused
