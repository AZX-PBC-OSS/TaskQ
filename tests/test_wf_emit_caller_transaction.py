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
from tests._wf_fixtures import StatementTimeoutPool, seed_flow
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

    def ctx(self, *, max_in_flight: int | None = None) -> wf.StepContext:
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
            max_in_flight=max_in_flight,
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


async def _locks(conn: Any, flow_id: JobId) -> int:
    q = (
        "SELECT count(*) FROM pg_catalog.pg_locks "
        "WHERE pid = pg_catalog.pg_backend_pid() AND locktype = 'advisory' "
        "AND objsubid = 1 "
        "AND ((classid::bigint << 32) | objid::bigint) = pg_catalog.hashtext($1::text)::bigint"
    )
    return int(await conn.fetchval(q, str(flow_id)))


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


async def _leaf(ctx: wf.StepContext, item: object) -> _Ok:
    del ctx, item
    return _Ok.OK


def _leaf_chain(tag: str) -> wf.Chain:
    step = wf.Step(body=_leaf, outcomes=_Ok, route=wf.Route({_Ok.OK: wf.DONE}))
    return wf.Chain(name=f"c-{tag}-{new_uuid().hex[:8]}", start="leaf", steps={"leaf": step})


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


async def test_caller_jsonb_codec_round_trips_payload_metadata_and_cursor_as_objects(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_schema: Any,
) -> None:
    """A caller pool's JSONB codec cannot turn page documents into JSON strings.

    The emit binds payload/metadata text-first precisely so a pool configured
    with ``json.dumps``/``json.loads`` sees the same stored shape as an
    uncustomized pool. Assert the decoded objects, not merely the row counts:
    a nested JSON string would preserve those counts while corrupting the page.
    """

    async def _register_jsonb_codec(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec(
            "jsonb", schema="pg_catalog", encoder=json.dumps, decoder=json.loads
        )

    codec_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, setup=_register_jsonb_codec)
    try:
        c = await _claim(wf_conn, codec_pool, wf_schema, wf_sql)
        async with codec_pool.acquire() as caller, caller.transaction():
            await c.emit(
                [0, 1],
                {"page": 0, "checkpoint": {"committed": True}},
                conn=caller,
                max_in_flight=3,
            )

        async with codec_pool.acquire() as reader:
            observed = await c.obs(reader)
            assert observed["cursor"] == {"page": 0, "checkpoint": {"committed": True}}
            rows = await reader.fetch(
                f'SELECT payload, metadata FROM "{wf_schema}".jobs '
                "WHERE parent_id = $1 AND step_key = 'screen' ORDER BY map_index",
                c.source_id,
            )
            assert len(rows) == 2
            for index, row in enumerate(rows):
                assert row["payload"] == {"application": {"app_id": index}}
                assert isinstance(row["metadata"], dict)
                assert row["metadata"]["flow_id"] == str(c.flow_id)
    finally:
        await codec_pool.close()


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
        assert await _locks(caller, c.flow_id) == 0
    assert await c.summary(wf_conn) == (["sp-a"], 0, 0, None, False)

    await c.emit([0], {"page": 0}, lease=None)
    async with wf_pool.acquire() as caller, caller.transaction():
        await c.stage(caller, "sp-b")
        with pytest.raises(emit_mod.PageDivergedError):
            await c.emit([0], {"page": 99}, conn=caller)
        assert await _locks(caller, c.flow_id) == 0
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
            for bad_conn in (object(), _DuckTypedConnection(raw)):
                with pytest.raises(wf.EmitTransactionError):
                    await c.emit([0], {"page": 0}, conn=bad_conn)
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
            assert await _locks(other, c.flow_id) == 0
    finally:
        await other.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
        await other.close()

    # Trigger search_path failure on INSERT (e.g. a caller-installed or legacy
    # invoker-rights trigger whose unqualified built-in is shadowed) raises
    # EmitTransactionError cleanly without leaking locks.
    trig = f"trig_{new_uuid().hex[:8]}"
    await wf_conn.execute(
        f'CREATE SCHEMA "{trig}"; '
        f'CREATE FUNCTION "{trig}".convert_to(text, text) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$; '
        f'CREATE FUNCTION "{trig}".unqualified_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ '
        "BEGIN PERFORM sha224(convert_to(TG_TABLE_SCHEMA::text, 'UTF8')); RETURN NEW; END $$; "
        f'CREATE TRIGGER "{trig}_insert" AFTER INSERT ON "{wf_schema}".jobs '
        f'FOR EACH ROW EXECUTE FUNCTION "{trig}".unqualified_trigger()'
    )
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path = "{trig}", pg_catalog')
            with pytest.raises(wf.EmitTransactionError, match="search_path"):
                await c.emit([0], {"page": 0}, conn=caller)
            assert await _locks(caller, c.flow_id) == 0
    finally:
        await caller.close()
        await wf_conn.execute(
            f'DROP TRIGGER IF EXISTS "{trig}_insert" ON "{wf_schema}".jobs; '
            f'DROP SCHEMA IF EXISTS "{trig}" CASCADE'
        )

    assert await c.summary(wf_conn) == ([], 0, 0, None, False)


async def test_caller_path_statements_resolve_catalog_operators_under_a_decoy_schema(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_schema: Any,
) -> None:
    """The caller-run emit path must resolve ``pg_catalog``'s operators.

    A caller's connection may carry any ``search_path``. A schema that defines
    its own ``@>``/``?`` operators wins name resolution over ``pg_catalog`` for
    an unqualified expression, so the decoy here raises: every caller-path
    statement is either catalog-qualified (the round trip below succeeds) or it
    fails loudly on the decoy instead of silently answering from a shadowed
    operator. The controls prove the decoy really is what an unqualified
    expression reaches.
    """
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    decoy = f"opdecoy_{new_uuid().hex[:8]}"
    await wf_conn.execute(
        f'CREATE SCHEMA "{decoy}"; '
        f'CREATE FUNCTION "{decoy}".boom(jsonb, jsonb) RETURNS boolean '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
        f'CREATE FUNCTION "{decoy}".boom(jsonb, text) RETURNS boolean '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
        f'CREATE OPERATOR "{decoy}".@> (LEFTARG = jsonb, RIGHTARG = jsonb, '
        f'FUNCTION = "{decoy}".boom); '
        f'CREATE OPERATOR "{decoy}".? (LEFTARG = jsonb, RIGHTARG = text, '
        f'FUNCTION = "{decoy}".boom); '
        f'CREATE FUNCTION "{decoy}".boom_text(jsonb, text) RETURNS text '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
        f'CREATE OPERATOR "{decoy}".->> (LEFTARG = jsonb, RIGHTARG = text, '
        f'FUNCTION = "{decoy}".boom_text); '
        f'CREATE FUNCTION "{decoy}".boom_text_text(text, text) RETURNS boolean '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
        f'CREATE OPERATOR "{decoy}".<> (LEFTARG = text, RIGHTARG = text, '
        f'FUNCTION = "{decoy}".boom_text_text); '
        f'CREATE OPERATOR "{decoy}".= (LEFTARG = text, RIGHTARG = text, '
        f'FUNCTION = "{decoy}".boom_text_text); '
        f'CREATE FUNCTION "{decoy}".boom_int4(integer, integer) RETURNS boolean '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
        f'CREATE FUNCTION "{decoy}".boom_int8(bigint, bigint) RETURNS boolean '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
        f'CREATE OPERATOR "{decoy}".> (LEFTARG = integer, RIGHTARG = integer, '
        f'FUNCTION = "{decoy}".boom_int4); '
        f'CREATE OPERATOR "{decoy}".> (LEFTARG = bigint, RIGHTARG = bigint, '
        f'FUNCTION = "{decoy}".boom_int8); '
        f'CREATE OPERATOR "{decoy}".>= (LEFTARG = bigint, RIGHTARG = bigint, '
        f'FUNCTION = "{decoy}".boom_int8)'
    )
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        for probe in (
            "SELECT '{}'::jsonb @> '{}'::jsonb",
            "SELECT '{}'::jsonb ? 'flow_id'",
            "SELECT '{}'::jsonb ->> 'flow_id'",
            "SELECT 'a' <> 'b'",
            "SELECT 'a' = 'b'",
            "SELECT 2 > 1",
            "SELECT 2::bigint > 1::bigint",
            "SELECT 2::bigint >= 1::bigint",
        ):
            async with caller.transaction():
                await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                with pytest.raises(asyncpg.RaiseError, match="decoy operator resolved"):
                    await caller.execute(probe)

        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
            ctx = c.ctx(max_in_flight=3)
            assert await ctx.cursor(conn=caller) == {}
            kids = await ctx.emit_batch(
                page_children([0, 1], c.flow_id), cursor={"page": 0}, conn=caller
            )
            assert len(kids) == 2
            assert await ctx.cursor(conn=caller) == {"page": 0}
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')

    assert await c.summary(wf_conn) == ([], 2, 2, {"page": 0}, True)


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


async def test_overlapping_caller_units_on_one_connection_are_refused(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """One connection carries ONE caller-owned unit at a time.

    asyncpg keeps one transaction per connection, so a second caller-owned unit
    that enters while the first is still in flight would silently become part
    of the first's transaction. The refusal is the contract; the sequential
    control proves the same connection is reusable once the unit finishes.
    """
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    ctx = c.ctx()
    async with wf_pool.acquire() as caller, caller.transaction():
        outcomes = await asyncio.gather(
            c.emit([0], {"page": 0}, conn=caller),
            c.emit([1], {"page": 0}, conn=caller),
            return_exceptions=True,
        )
        refused = [o for o in outcomes if isinstance(o, wf.EmitTransactionError)]
        landed = [o for o in outcomes if not isinstance(o, BaseException)]
        assert len(refused) == 1 and len(landed) == 1, outcomes
        assert "own connection" in str(refused[0])

    # Sequential reuse on the same connection is the supported shape.
    async with wf_pool.acquire() as caller, caller.transaction():
        await c.emit([2], {"page": 1}, conn=caller)
        assert await ctx.cursor(conn=caller) == {"page": 1}
    assert await c.summary(wf_conn) == ([], 2, 2, {"page": 1}, True)


async def test_admission_lock_outlives_the_page_savepoint_until_the_outer_commit(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """The run's admission lock is the OUTER transaction's, not the page's.

    A caller-owned page runs under a savepoint that it releases when it
    finishes; the run's admission arbitration lock is transaction-scoped, so it
    must still be held after that release and only drop at the outer
    commit/rollback. A savepoint-scoped lock would let a second page of the
    same run interleave between the first page's release and its commit.
    """
    c = await _claim(wf_conn, wf_pool, wf_schema, wf_sql)
    ctx = c.ctx()
    async with wf_pool.acquire() as caller:
        assert await _locks(caller, c.flow_id) == 0
        async with caller.transaction():
            await c.emit([0], {"page": 0}, conn=caller)
            assert await _locks(caller, c.flow_id) == 1, (
                "the page's savepoint released the run's lock"
            )
        assert await _locks(caller, c.flow_id) == 0
        async with caller.transaction():
            assert await ctx.cursor(conn=caller) == {"page": 0}
        assert await _locks(caller, c.flow_id) == 0

    with pytest.raises(RuntimeError, match="abort"):
        async with wf_pool.acquire() as caller, caller.transaction():
            await c.emit([1], {"page": 1}, conn=caller)
            assert await _locks(caller, c.flow_id) == 1
            raise RuntimeError("abort")
    assert await c.summary(wf_conn) == ([], 1, 1, {"page": 0}, True)


async def test_packaged_run_refuses_caller_emit_and_keeps_the_cursor_read(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """``workflows.run()`` carries no claim lease: conn= emit refuses, cursor reads.

    The packaged dev driver builds no lease, and the caller-owned cursor
    checkpoint re-stamps one — so the emit is refused before any write while
    the read-only cursor access on the same connection stays available.
    """
    name, app = f"packaged_run_lease_{new_uuid().hex[:8]}", wf.WorkflowApp()
    chain = _leaf_chain("packaged")
    observed: list[object] = []

    async def _source(ctx: wf.StepContext) -> None:
        async with wf_pool.acquire() as conn, conn.transaction():
            observed.append(await ctx.cursor(conn=conn))
            child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"t-{ctx.flow_id}")
            try:
                await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)
            except wf.EmitTransactionError as exc:
                observed.append(str(exc))

    @app.workflow(name)
    def _wf() -> wf.Promise[object]:
        return wf.build(wf.chain_source(chain, _source, key="src"))

    result = await wf.run(app.get(name), wf_pool, wf_schema)

    assert len(observed) == 2, observed
    assert observed[0] == {}
    assert "no claim lease" in str(observed[1])
    assert result.flow_id is not None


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


async def test_cold_single_connection_pool_refuses_direct_emit_and_primes_runner(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_schema: Any,
) -> None:
    """A cold direct page times out on the saturated pool; the runner primes the same tiny pool.

    The 1s bounded checkout keeps a ``max_size=1`` self-deadlock from hanging
    and reports it as a TRANSIENT machinery ``TimeoutError`` (a dispatched
    attempt reclaims it), never as the deterministic
    ``EmitTransactionError`` that contract refusals raise.
    """
    tiny = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    emit_mod._POOL_TARGETS.clear()
    try:
        c = await _claim(wf_conn, tiny, wf_schema, wf_sql)
        with pytest.raises(TimeoutError):
            async with tiny.acquire() as caller, caller.transaction():
                await asyncio.wait_for(c.emit([0], {"page": 0}, conn=caller), timeout=5.0)
        assert await c.summary(wf_conn) == ([], 0, 0, None, False)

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


@pytest.mark.parametrize("caller_owned", [False, True], ids=["plain", "caller-owned"])
async def test_prime_failure_only_refuses_the_conn_owned_page(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    caller_owned: bool,
) -> None:
    """An unprimable pool never fails body entry; only a ``conn=`` page refuses."""
    from taskq.workflows.api._runner_errors import EmitTransactionError

    async def _refuse(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise EmitTransactionError("the workflow pool cannot verify its target")

    monkeypatch.setattr(emit_mod, "_pool_target", _refuse)
    ran: list[str] = []
    chain = _leaf_chain("prime")

    async def _source(ctx: wf.StepContext) -> None:
        child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"p-{ctx.flow_id}")
        if caller_owned:
            async with wf_pool.acquire() as conn, conn.transaction():
                await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)
        else:
            await ctx.emit_batch([child], cursor={"page": 0})
        ran.append("source")

    name, app = f"prime_{caller_owned}_{new_uuid().hex[:8]}", wf.WorkflowApp()

    @app.workflow(name)
    def _wf() -> wf.Promise[object]:
        return wf.build(wf.chain_source(chain, _source, key="src"))

    runner = wf.FlowRunner(app.get(name), wf_pool, wf_schema, lock_lease=_LEASE)
    try:
        flow_id = (await runner.create_flow()).flow_id
        assert await runner.drive(flow_id, max_ticks=60) == "terminal"
    finally:
        await runner.aclose()

    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
        flow_id,
    )
    assert row is not None
    if caller_owned:
        assert ran == []
        assert (row["status"], row["error_class"]) == ("failed", "EmitTransactionError"), row
    else:
        assert ran == ["source"]
        assert row["status"] == "succeeded", row


class _FaultInjectingPoolProxy:
    """Minimal delegating pool proxy that faults the target probe's acquires.

    Only the probe's own bound (:data:`emit_mod.POOL_TARGET_ACQUIRE_TIMEOUT_S`)
    is faulted: the runner bounds every checkout it makes (its create, claim and
    settlement seats carry the run's settlement bound), so matching on "any
    bounded acquire" would spend the injected fault on the run's own create
    instead of the target verification these tests are about.
    """

    def __init__(self, inner: asyncpg.Pool, faults: list[Exception]) -> None:
        self._inner = inner
        self._faults = list(faults)

    def acquire(self, *, timeout: float | None = None) -> Any:
        if timeout == emit_mod.POOL_TARGET_ACQUIRE_TIMEOUT_S and self._faults:
            exc = self._faults.pop(0)

            class _FailingAcquire:
                async def __aenter__(self) -> Any:
                    raise exc

                async def __aexit__(self, *args: object) -> None:
                    return None

            return _FailingAcquire()
        return self._inner.acquire(timeout=timeout)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_transient_pool_target_timeout_reclaims_instead_of_burning_the_ladder(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """Transient pool saturation during target verification reclaims the attempt.

    If best-effort priming misses under pool saturation and the first
    caller-owned page also hits the bounded pool-acquisition timeout, the
    expiry is the machinery's, not the author's: attempt 1's ledger row
    records ``crashed`` with the authoring diagnosis on the record, the node
    re-pends with its logical attempt and retry budget unspent, and the
    re-run completes once pool pressure clears.
    """
    from taskq.retry import RetryPolicy

    emit_mod._POOL_TARGETS.clear()
    try:
        chain = _leaf_chain("reclaim_after_timeout")
        # Fault 1: prime_pool_target misses under saturation;
        # Fault 2: attempt 1's _pool_target hits the 1s acquisition timeout;
        # Subsequent acquires (re-claim prime + emit) succeed normally.
        proxy_pool = _FaultInjectingPoolProxy(wf_pool, [TimeoutError(), TimeoutError()])
        attempts_seen: list[int] = []

        async def _source(ctx: wf.StepContext) -> None:
            attempts_seen.append(ctx.attempt)
            child = wf.chain_start(
                chain, {"item": 0}, map_index=0, trace_id=f"reclaim-{ctx.flow_id}"
            )
            async with wf_pool.acquire() as conn, conn.transaction():
                await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)

        name, app = f"transient_target_timeout_{new_uuid().hex[:8]}", wf.WorkflowApp()
        retry_policy = wf.ExecutionPolicy(
            retry=wf.RetrySpec(
                policy=RetryPolicy(
                    max_attempts=3,
                    base=timedelta(milliseconds=10),
                    cap=timedelta(milliseconds=10),
                    jitter=0.0,
                )
            )
        )

        @app.workflow(name)
        def _wf() -> wf.Promise[object]:
            return wf.build(wf.chain_source(chain, _source, key="src", policy=retry_policy))

        runner = wf.FlowRunner(
            app.get(name),
            proxy_pool,  # type: ignore[arg-type]  # Why: test proxy delegates asyncpg.Pool surface while injecting bounded-acquire faults.
            wf_schema,
            lock_lease=_LEASE,
        )
        try:
            flow_id = (await runner.create_flow()).flow_id
            # The marked expiry surfaces to the driver after the reclaim.
            with pytest.raises(TimeoutError):
                await runner.drive(flow_id, tick=0.01, max_ticks=200)
            crashed = await wf_conn.fetch(
                "SELECT status::text AS status, attempt, error_class, error_message "
                f'FROM "{wf_schema}".wf_step_ledger '
                "WHERE flow_id = $1 AND step_key = 'src' ORDER BY attempt",
                flow_id,
            )
            assert len(crashed) == 1, [dict(row) for row in crashed]
            assert crashed[0]["status"] == "crashed", dict(crashed[0])
            assert crashed[0]["error_class"] == "TimeoutError", dict(crashed[0])
            assert "Prime it ahead of the transaction, or omit conn=" in (
                crashed[0]["error_message"] or ""
            ), dict(crashed[0])
            node = await wf_conn.fetchrow(
                "SELECT status::text AS status, attempt "
                f'FROM "{wf_schema}".jobs '
                "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
                flow_id,
            )
            assert node is not None
            assert node["status"] == "scheduled", dict(node)
            assert node["attempt"] == 1, dict(node)
            # Pool pressure cleared: the re-claim completes the work.
            assert await runner.drive(flow_id, tick=0.01, max_ticks=200) == "terminal"
        finally:
            await runner.aclose()

        # The re-run is the SAME logical attempt: the reclaim spent no retry
        # budget (the ladder-burn world would read [1, 2]).
        assert attempts_seen == [1, 1], attempts_seen
        ledger = await wf_conn.fetch(
            "SELECT status::text AS status, attempt, error_class "
            f'FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND step_key = 'src' ORDER BY attempt",
            flow_id,
        )
        assert [dict(row) for row in ledger] == [
            {"status": "crashed", "attempt": 1, "error_class": "TimeoutError"},
            {"status": "succeeded", "attempt": 2, "error_class": None},
        ], [dict(row) for row in ledger]
        row = await wf_conn.fetchrow(
            "SELECT status::text AS status, attempt, metadata "
            f'FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
            flow_id,
        )
        assert row is not None
        assert row["status"] == "succeeded", dict(row)
        metadata = row["metadata"]
        decoded = json.loads(metadata) if isinstance(metadata, str) else metadata
        assert decoded.get(emit_mod.EMIT_CURSOR_KEY) == {"page": 0}
    finally:
        emit_mod._POOL_TARGETS.clear()


@pytest.mark.parametrize(
    ("statement", "cursor_only"),
    [
        ("pg_control_system()", False),
        ("SELECT metadata FROM", False),
        ("pg_advisory_xact_lock", False),
        ("INSERT INTO", False),
        ("RELEASE SAVEPOINT", False),
        ("SELECT metadata OPERATOR", True),
    ],
    ids=[
        "preflight",
        "source_metadata",
        "admission_lock",
        "page_write",
        "savepoint_release",
        "cursor_read",
    ],
)
async def test_a_caller_owned_emit_statement_timeout_reclaims_the_attempt(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_schema: Any,
    statement: str,
    cursor_only: bool,
) -> None:
    """Every statement on the caller-owned emit path is machinery.

    The caller supplies the connection, but TaskQ still owns the preflight,
    admission, page, cursor, and savepoint statements. Their timeout reclaims
    rather than becoming an authoring failure on the source body.
    """
    chain = _leaf_chain("caller_statement_timeout")

    async def _source(ctx: wf.StepContext) -> None:
        child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"t-{ctx.flow_id}")
        async with pool.acquire() as conn, conn.transaction():
            if not pool.expired:
                pool.expire_matching(statement)
            if cursor_only:
                await ctx.cursor(conn=conn)
            else:
                await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)

    statement_key = statement.replace(" ", "_")
    name, app = f"caller_statement_timeout_{statement_key}_{new_uuid().hex[:8]}", wf.WorkflowApp()

    @app.workflow(name)
    def _wf() -> wf.Promise[object]:
        return wf.build(wf.chain_source(chain, _source, key="src", max_attempts=2))

    async with await StatementTimeoutPool.create(module_pg_schema.pg_dsn) as pool:
        runner = wf.FlowRunner(app.get(name), pool, wf_schema, lock_lease=_LEASE)
        try:
            flow_id = (await runner.create_flow()).flow_id
            with pytest.raises(TimeoutError):
                await runner.drive(flow_id, max_ticks=20)

            assert len(pool.expired) == 1
            ledger = await wf_conn.fetch(
                "SELECT status::text AS status, error_class "
                f'FROM "{wf_schema}".wf_step_ledger '
                "WHERE flow_id = $1 AND step_key = 'src' ORDER BY attempt",
                flow_id,
            )
            assert [dict(row) for row in ledger] == [
                {"status": "crashed", "error_class": "TimeoutError"}
            ], [dict(row) for row in ledger]
            node = await wf_conn.fetchrow(
                "SELECT status::text AS status, attempt "
                f'FROM "{wf_schema}".jobs '
                "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
                flow_id,
            )
            assert node is not None
            assert node["status"] == "scheduled", dict(node)
            assert node["attempt"] == 1, dict(node)

            assert await runner.drive(flow_id, max_ticks=30) == "terminal"
        finally:
            await runner.aclose()


async def test_prime_pool_target_swallows_closing_pool_interface_error_at_runner_seam(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: Any,
) -> None:
    """Pool teardown (``asyncpg.InterfaceError``) during best-effort priming must not escape.

    ``prime_pool_target`` runs ahead of the body boundary and promises never to
    turn a priming miss into a body-entry failure. A closing asyncpg pool raises
    ``asyncpg.InterfaceError('pool is closing')``, which must be contained both
    on a direct prime call and at the runner's ``chain_source`` entry seam.
    """
    emit_mod._POOL_TARGETS.clear()
    closing_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=0, max_size=1)
    try:
        await closing_pool.close()
        await emit_mod.prime_pool_target(closing_pool)

        chain = _leaf_chain("prime_closing_pool")
        proxy_pool = _FaultInjectingPoolProxy(wf_pool, [asyncpg.InterfaceError("pool is closing")])
        ran: list[str] = []

        async def _source(ctx: wf.StepContext) -> None:
            child = wf.chain_start(chain, {"item": 0}, map_index=0, trace_id=f"close-{ctx.flow_id}")
            await ctx.emit_batch([child], cursor={"page": 0})
            ran.append("source")

        name, app = f"prime_interface_err_{new_uuid().hex[:8]}", wf.WorkflowApp()

        @app.workflow(name)
        def _wf() -> wf.Promise[object]:
            return wf.build(wf.chain_source(chain, _source, key="src"))

        runner = wf.FlowRunner(
            app.get(name),
            proxy_pool,  # type: ignore[arg-type]  # Why: test proxy delegates asyncpg.Pool surface while injecting one-shot prime InterfaceError.
            wf_schema,
            lock_lease=_LEASE,
        )
        try:
            flow_id = (await runner.create_flow()).flow_id
            assert await runner.drive(flow_id, tick=0.0, max_ticks=60) == "terminal"
        finally:
            await runner.aclose()

        assert ran == ["source"]
        status = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
            flow_id,
        )
        assert status == "succeeded"
    finally:
        emit_mod._POOL_TARGETS.clear()
