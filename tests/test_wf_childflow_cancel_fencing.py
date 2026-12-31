# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Child-spawn cancellation and claim fencing.

The contract:

* ``ctx.spawn_flow`` from a cancelled or terminal spawning root is refused with
  the exported typed ``SpawnRootNotLiveError`` before any child, spawn cursor,
  or receipt is written, and an uncaught refusal spends no retry budget.
* Child creation serializes with cancellation through a ``FOR SHARE`` lock on
  the parent root: a spawn racing ``cancel_workflow_run`` either refuses typed
  with no child, or commits first and its child is cancelled by the cascade,
  never a live orphan under a cancelled parent.
* A stale claim (older ``claim_epoch``, missing row or non-running node) is
  fenced out on BOTH unkeyed and keyed spawns without advancing
  ``metadata.spawn_slot_*`` or minting a duplicate child, and both the step and
  loop execution paths unwind it as ``fenced`` without touching the live claim.
* A still-running claim that carries a cooperative cancel mark refuses the
  spawn and settles ``cancelled`` (with the peer cause preserved) on both the
  step and loop paths, without fencing the live claim as stale.
* The post-commit receipt append is fenced to the executing claim, so a lease
  reclaim between the child create and the receipt append never lets the old
  execution mutate the newer claim's row.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId
from taskq.backend._sweeps import sweep_expired_locks
from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE
from taskq.settings import WorkerSettings
from taskq.worker.run import register_worker
from taskq.workflows import (
    Chain,
    Done,
    ExecutionPolicy,
    FlowRunner,
    Promise,
    RetrySpec,
    SpawnRootNotLiveError,
    Step,
    StepContext,
    WorkflowApp,
    build,
    cancel_workflow_run,
    chain_source,
    loop,
    step,
)
from taskq.workflows.api import _runner as flow_runner_module
from taskq.workflows.api._childflow import (
    SpawnClaimCancelMarkedError,
    SpawnClaimFencedError,
)
from taskq.workflows.api._ctx import build_step_context
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration


class _Leaf(BaseModel):
    n: int = 1


def _decode_meta(raw: object) -> dict[str, Any]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded  # pyright: ignore[reportUnknownVariableType]


def _register_child(name: str) -> WorkflowApp:
    app = WorkflowApp()

    @app.actor(queue="cpu", max_attempts=1)
    async def leaf(ctx: StepContext) -> _Leaf:
        return _Leaf()

    @app.workflow(name)
    def child_flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    app.get(name)
    return app


def _compile_parent(name: str, body: Any) -> Any:
    app = WorkflowApp()

    @app.workflow(name)
    def parent_flow() -> Promise[object]:
        return build(step(body, key="wrap", max_attempts=3))

    return app.get(name)


def _compile_loop_parent(name: str, body: Any) -> Any:
    app = WorkflowApp()

    @app.workflow(name)
    def parent_flow() -> Promise[object]:
        return build(loop("wrap", body, max_iterations=2, budget_s=600.0))

    return app.get(name)


async def _node_row(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, step_key: str
) -> dict[str, Any]:
    row = await conn.fetchrow(
        f"SELECT id, status, attempt, claim_epoch, locked_by_worker, metadata, error_class "
        f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
        flow_id,
        step_key,
    )
    assert row is not None, f"no {step_key!r} row under {flow_id}"
    node = dict(row)
    node["metadata"] = _decode_meta(node["metadata"])
    return node


async def _child_rows(
    conn: asyncpg.Connection, schema: str, parent_flow_id: JobId
) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f"SELECT id, status FROM \"{schema}\".jobs WHERE step_key = '__flow__' "
        "AND metadata->>'parent_flow_id' = $1::text ORDER BY id",
        str(parent_flow_id),
    )
    return [dict(row) for row in rows]


async def _register_worker(
    conn: asyncpg.Connection, pool: asyncpg.Pool, schema: str, pg_dsn: str
) -> JobId:
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) '
        "VALUES ('wf', 'default') ON CONFLICT (actor) DO NOTHING"
    )
    worker_id = await register_worker(
        pool,
        WorkerSettings.load_from_dict({"TASKQ_PG_DSN": pg_dsn, "TASKQ_SCHEMA_NAME": schema}),
        workflow_execution=True,
    )
    return JobId(worker_id)


async def _claim(
    conn: asyncpg.Connection,
    schema: str,
    worker_id: JobId,
    *,
    lock_lease: timedelta,
) -> list[dict[str, Any]]:
    rows = await dispatch_batch(
        conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=["default"],
        limit_n=10,
        worker_id=worker_id,
        lock_lease=lock_lease,
    )
    return [dict(row) for row in rows]


async def _run_claimed(runner: FlowRunner, row: dict[str, Any]) -> str:
    meta = _decode_meta(row["metadata"])
    return await runner.run_fleet_claimed_step(
        JobId(str(meta["flow_id"])),
        row,
        attempt=int(row["attempt"]),
        claim_epoch=int(row["claim_epoch"]),
        cancel_state=None,
    )


def _gate(mapping: dict[int, asyncio.Event], epoch: int) -> asyncio.Event:
    return mapping.setdefault(epoch, asyncio.Event())


async def _wait_for_lock_waiter(
    conn: asyncpg.Connection, xid: str, *, timeout_s: float = 20.0
) -> list[int]:
    """Wait for an ungranted transactionid lock keyed to *xid* (the spawn
    transaction's own): the keyed handshake proves the cancel is blocked on the
    parent-root lock rather than racing past it."""
    sql = """
    SELECT DISTINCT l.pid
    FROM pg_locks l
    JOIN pg_stat_activity a ON a.pid = l.pid
    WHERE l.locktype = 'transactionid'
      AND NOT l.granted
      AND l.transactionid::text = $1
      AND l.pid <> pg_backend_pid()
      AND a.datname = current_database()
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        rows = await conn.fetch(sql, xid)
        waiter_pids = [int(r["pid"]) for r in rows]
        if waiter_pids:
            return waiter_pids
        await asyncio.sleep(0.02)
    return []


# ── the typed refusal on a cancelled / terminal / missing root ──────────


@pytest.mark.parametrize("status", ["cancelled", "failed", "succeeded"])
@pytest.mark.parametrize("key", [None, "site"], ids=["unkeyed", "keyed"])
async def test_spawn_from_a_terminal_root_is_refused_without_side_effects(
    status: str,
    key: str | None,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Both unkeyed and keyed spawns refuse a cancelled/terminal spawning root
    with the exported typed class, leaving zero child roots and the parent
    node's metadata (spawn cursor and receipts) untouched."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_root_child_{suffix}"
    parent_name = f"cff_root_parent_{suffix}"
    _register_child(child_name)

    async def wrap(ctx: StepContext) -> int:
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    flow_id = (await FlowRunner(parent_c, wf_pool, wf_schema).create_flow()).flow_id
    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    before = dict(node["metadata"])
    node_id = JobId(node["id"])
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status WHERE id = $1',
        flow_id,
        status,
    )
    if status == "succeeded":
        # Keep the always-on status-truth check consistent: a succeeded root
        # derives complete only when its node rows are terminal.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $$succeeded$$ WHERE id = $1',
            node_id,
        )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=node_id,
        node_key="wrap",
        attempt=1,
        claim_epoch=1,
        pool=wf_pool,
        wsql=render_workflow_sql(wf_schema),
        input=None,
    )

    with pytest.raises(SpawnRootNotLiveError, match=status) as refused:
        await ctx.spawn_flow(child_name, result=_Leaf, key=key)

    assert refused.value.status == status
    assert refused.value.flow_id == flow_id
    assert await _child_rows(wf_conn, wf_schema, flow_id) == []
    after = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    assert after["metadata"] == before
    assert not any(key_name.startswith("spawn_slot_") for key_name in after["metadata"])
    assert "child_flows" not in after["metadata"]


async def test_spawn_from_a_missing_root_is_refused(wf_schema: str, wf_pool: asyncpg.Pool) -> None:
    suffix = new_uuid().hex[:12]
    child_name = f"cff_missing_child_{suffix}"
    _register_child(child_name)
    ctx = build_step_context(
        flow_id=JobId(new_uuid()),
        job_id=JobId(new_uuid()),
        node_key="wrap",
        attempt=1,
        claim_epoch=1,
        pool=wf_pool,
        wsql=render_workflow_sql(wf_schema),
        input=None,
    )

    with pytest.raises(SpawnRootNotLiveError, match="missing") as refused:
        await ctx.spawn_flow(child_name, result=_Leaf)

    assert refused.value.status is None


async def test_an_uncaught_root_refusal_spends_no_retry_budget(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """An uncaught refusal is a deterministic failure: the node fails on
    attempt 1 with the typed class on the record and one ledger row, never
    burning the declared 3-attempt budget."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_uncaught_child_{suffix}"
    parent_name = f"cff_uncaught_parent_{suffix}"
    _register_child(child_name)

    async def wrap(ctx: StepContext) -> int:
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $$failed$$ WHERE id = $1', ctx.flow_id
        )
        await ctx.spawn_flow(child_name, result=_Leaf)
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    runner = FlowRunner(parent_c, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, until="terminal", max_ticks=100) == "terminal"

    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    assert (node["status"], node["attempt"], node["error_class"]) == (
        "failed",
        1,
        "SpawnRootNotLiveError",
    )
    ledger = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2',
        flow_id,
        "wrap",
    )
    assert ledger == 1
    assert await _child_rows(wf_conn, wf_schema, flow_id) == []


# ── the spawn-vs-cancel race ────────────────────────────────────────────


@pytest.mark.parametrize("order", ["cancel_first", "spawn_first"])
@pytest.mark.parametrize("key", [None, "site"], ids=["unkeyed", "keyed"])
async def test_spawn_and_cancel_serialize_without_orphan_children(
    order: str,
    key: str | None,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In both interleavings (cancel commits first, or spawn commits first
    while cancel waits on the parent-root lock) the outcome is either a typed
    refusal with no child, or a committed child the cascade cancels. Zero live
    orphan children survive under the cancelled parent."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_race_child_{suffix}"
    parent_name = f"cff_race_parent_{suffix}"
    _register_child(child_name)
    at_body = asyncio.Event()
    release_body = asyncio.Event()
    spawned: list[JobId] = []
    refusals: list[BaseException] = []

    async def wrap(ctx: StepContext) -> int:
        at_body.set()
        await release_body.wait()
        try:
            handle = await ctx.spawn_flow(child_name, result=_Leaf, key=key)
        except SpawnRootNotLiveError as exc:
            refusals.append(exc)
            raise
        spawned.append(handle.flow_id)
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    runner = FlowRunner(parent_c, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    rows = await runner._claimable(flow_id)
    assert len(rows) == 1
    run_task: asyncio.Task[Any] | None = None
    cancel_task: asyncio.Task[Any] | None = None
    spawn_locked = asyncio.Event()
    release_spawn = asyncio.Event()
    xids: list[str] = []
    paused = False

    if order == "spawn_first":
        original_insert = flow_runner_module.insert_flow_run

        async def gated_insert(conn: Any, wsql: Any, *, entry: Any, **kwargs: Any) -> Any:
            nonlocal paused
            if entry.name == child_name and not paused:
                paused = True
                xids.append(str(await conn.fetchval("SELECT pg_current_xact_id()::xid::text")))
                spawn_locked.set()
                await release_spawn.wait()
            return await original_insert(conn, wsql, entry=entry, **kwargs)

        monkeypatch.setattr(flow_runner_module, "insert_flow_run", gated_insert)
        release_body.set()

    try:
        if order == "cancel_first":
            run_task = asyncio.create_task(runner._run_node(flow_id, rows[0], run_priority=None))
            await asyncio.wait_for(at_body.wait(), timeout=10.0)
            await cancel_workflow_run(
                wf_pool, schema=wf_schema, flow_id=flow_id, reason="race cancel first"
            )
            release_body.set()
            await asyncio.wait_for(run_task, timeout=10.0)
            assert spawned == []
            assert len(refusals) == 1 and isinstance(refusals[0], SpawnRootNotLiveError)
            assert refusals[0].status == "cancelled"
            assert await _child_rows(wf_conn, wf_schema, flow_id) == []
            node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
            assert not any(name.startswith("spawn_slot_") for name in node["metadata"]), node[
                "metadata"
            ]
            assert "child_flows" not in node["metadata"]
        else:
            run_task = asyncio.create_task(runner._run_node(flow_id, rows[0], run_priority=None))
            await asyncio.wait_for(spawn_locked.wait(), timeout=10.0)
            cancel_task = asyncio.create_task(
                cancel_workflow_run(
                    wf_pool, schema=wf_schema, flow_id=flow_id, reason="race spawn first"
                )
            )
            waiters = await _wait_for_lock_waiter(wf_conn, xids[0])
            assert waiters, "the cancel never queued on the spawn transaction's own xid"
            release_spawn.set()
            await asyncio.wait_for(run_task, timeout=10.0)
            await asyncio.wait_for(cancel_task, timeout=10.0)
            assert refusals == []
            assert len(spawned) == 1
            children = await _child_rows(wf_conn, wf_schema, flow_id)
            assert len(children) == 1
            assert children[0]["id"] == spawned[0]
            assert children[0]["status"] == "cancelled"
            live_children = await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "
                "AND metadata->>'parent_flow_id' = $1::text "
                "AND status NOT IN ('succeeded', 'failed', 'cancelled', 'crashed', 'abandoned')",
                str(flow_id),
            )
            assert int(live_children or 0) == 0
            parent_root = await wf_conn.fetchval(
                f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
            )
            assert parent_root == "cancelled"
    finally:
        release_body.set()
        release_spawn.set()
        for task in (run_task, cancel_task):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (run_task, cancel_task) if task is not None),
            return_exceptions=True,
        )


async def test_a_cancel_committed_between_ancestor_read_and_guard_refuses_typed(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The preliminary ancestor-chain read passes on a live run; a cancel that
    commits before the child-create transaction's guard must still refuse typed
    through the transactional root check, leaving no child and no spawn writes."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_txn_root_child_{suffix}"
    parent_name = f"cff_txn_root_parent_{suffix}"
    _register_child(child_name)

    async def wrap(ctx: StepContext) -> int:
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    flow_id = (await FlowRunner(parent_c, wf_pool, wf_schema).create_flow()).flow_id
    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    node_id = JobId(node["id"])
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $$running$$, claim_epoch = 1 WHERE id = $1',
        node_id,
    )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=node_id,
        node_key="wrap",
        attempt=1,
        claim_epoch=1,
        pool=wf_pool,
        wsql=render_workflow_sql(wf_schema),
        input=None,
    )

    at_guard = asyncio.Event()
    release_guard = asyncio.Event()
    original_guard = flow_runner_module.enforce_spawn_parent_guard

    async def gated_guard(*args: Any, **kwargs: Any) -> None:
        at_guard.set()
        await release_guard.wait()
        await original_guard(*args, **kwargs)

    monkeypatch.setattr(flow_runner_module, "enforce_spawn_parent_guard", gated_guard)
    spawn_task = asyncio.create_task(ctx.spawn_flow(child_name, result=_Leaf))
    try:
        await asyncio.wait_for(at_guard.wait(), timeout=10.0)
        # The ancestor-chain read has passed; cancel commits on a separate
        # connection before the child-create transaction's transactional guard.
        await cancel_workflow_run(
            wf_pool,
            schema=wf_schema,
            flow_id=flow_id,
            reason="cancel between ancestor read and guard",
        )
        release_guard.set()
        with pytest.raises(SpawnRootNotLiveError, match="cancelled") as refused:
            await asyncio.wait_for(spawn_task, timeout=10.0)
        assert refused.value.status == "cancelled"
        assert await _child_rows(wf_conn, wf_schema, flow_id) == []
        after = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
        assert not any(
            name.startswith(("spawn_slot_", "spawn_cursor_")) for name in after["metadata"]
        ), after["metadata"]
        assert "child_flows" not in after["metadata"]
    finally:
        release_guard.set()
        await asyncio.gather(spawn_task, return_exceptions=True)


# ── non-live node claims fenced on both spawn paths ─────────────────────


@pytest.mark.parametrize("shape", ["not_running", "column_cancel", "metadata_cancel"])
@pytest.mark.parametrize("key", [None, "site"], ids=["unkeyed", "keyed"])
async def test_spawn_claim_refusal_distinguishes_stale_from_cancel_marked(
    shape: str,
    key: str | None,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A missing/non-running or older-epoch claim is a stale fence; a running
    claim at the same epoch that carries a cancel mark is classified separately
    so its execution can settle cancelled. Both refuse without side effects."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_fence_child_{suffix}"
    parent_name = f"cff_fence_parent_{suffix}"
    _register_child(child_name)

    async def wrap(ctx: StepContext) -> int:
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    flow_id = (await FlowRunner(parent_c, wf_pool, wf_schema).create_flow()).flow_id
    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    node_id = JobId(node["id"])
    if shape == "not_running":
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $$pending$$, claim_epoch = 2 WHERE id = $1',
            node_id,
        )
    elif shape == "column_cancel":
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $$running$$, claim_epoch = 2, '
            "cancel_phase = 1, cancel_requested_at = now() WHERE id = $1",
            node_id,
        )
    else:
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $$running$$, claim_epoch = 2, '
            f'metadata = metadata || \'{{"cancel_phase": "cooperative"}}\'::jsonb '
            "WHERE id = $1",
            node_id,
        )
    before = (await _node_row(wf_conn, wf_schema, flow_id, "wrap"))["metadata"]
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=node_id,
        node_key="wrap",
        attempt=1,
        claim_epoch=2,
        pool=wf_pool,
        wsql=render_workflow_sql(wf_schema),
        input=None,
    )

    with pytest.raises(SpawnClaimFencedError) as refused:
        await ctx.spawn_flow(child_name, result=_Leaf, key=key)

    if shape == "not_running":
        assert not isinstance(refused.value, SpawnClaimCancelMarkedError)
    else:
        assert isinstance(refused.value, SpawnClaimCancelMarkedError)
    assert await _child_rows(wf_conn, wf_schema, flow_id) == []
    after = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    assert after["metadata"] == before


@pytest.mark.parametrize("kind", ["step", "loop"])
async def test_a_cancel_marked_live_spawn_claim_settles_cancelled(
    kind: str,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    pg_dsn: str,
) -> None:
    """A spawn fence on a still-owned node that carries a cooperative cancel
    mark refuses the spawn and settles the live claim cancelled (preserving the
    peer cause) on both step and loop paths, never leaving it running as fenced."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_cancelmark_child_{suffix}"
    parent_name = f"cff_cancelmark_parent_{suffix}"
    _register_child(child_name)
    at_body = asyncio.Event()
    release = asyncio.Event()
    refusals: list[BaseException] = []

    async def spawn(ctx: StepContext) -> None:
        at_body.set()
        await release.wait()
        try:
            await ctx.spawn_flow(child_name, result=_Leaf)
        except BaseException as exc:
            refusals.append(exc)
            raise

    if kind == "loop":

        async def wrap_loop(ctx: StepContext, carry: object) -> object:
            await spawn(ctx)
            return Done({"ok": True})

        parent_c = _compile_loop_parent(parent_name, wrap_loop)
    else:

        async def wrap_step(ctx: StepContext) -> int:
            await spawn(ctx)
            return 0

        parent_c = _compile_parent(parent_name, wrap_step)

    flow_id = (await FlowRunner(parent_c, wf_pool, wf_schema).create_flow()).flow_id
    worker_id = await _register_worker(wf_conn, wf_pool, wf_schema, pg_dsn)
    runner = FlowRunner(parent_c, wf_pool, wf_schema, worker_id=worker_id)
    claims = [
        row
        for row in await _claim(wf_conn, wf_schema, worker_id, lock_lease=timedelta(seconds=30))
        if row["step_key"] == "wrap"
    ]
    assert len(claims) == 1
    claim = claims[0]
    task = asyncio.create_task(_run_claimed(runner, claim))
    try:
        await asyncio.wait_for(at_body.wait(), timeout=10.0)
        # The exact committed state a fail_closed peer cascade writes on a
        # still-running peer while the root failure is withheld: status and
        # claim stay live, the cooperative cancel mark is stamped.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1, '
            "cancel_requested_at = now(), metadata = metadata || "
            '\'{"cancel_phase": "cooperative", '
            '"peer_cancel": {"by": "peer_failure"}}\'::jsonb '
            "WHERE id = $1",
            claim["id"],
        )
        release.set()
        outcome = await asyncio.wait_for(task, timeout=10.0)
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)

    assert refusals and all(isinstance(exc, SpawnClaimCancelMarkedError) for exc in refusals), (
        refusals
    )
    row = await wf_conn.fetchrow(
        f'SELECT status, cancel_phase, error_class FROM "{wf_schema}".jobs WHERE id = $1',
        claim["id"],
    )
    assert row is not None
    assert (outcome, row["status"], row["error_class"]) == (
        "cancelled",
        "cancelled",
        CANCEL_ORIGIN_PEER_FAILURE,
    ), (
        "a live claim stopped by a cooperative cancel must settle cancelled with "
        f"the peer cause, not be abandoned running as fenced: outcome={outcome!r}, "
        f"row={dict(row)!r}"
    )
    assert int(row["cancel_phase"]) == 1
    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    assert not any(
        name.startswith(("spawn_slot_", "spawn_cursor_")) for name in node["metadata"]
    ), node["metadata"]
    assert "child_flows" not in node["metadata"]
    assert await _child_rows(wf_conn, wf_schema, flow_id) == []
    ledger_statuses = await wf_conn.fetch(
        f'SELECT status FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2',
        flow_id,
        "wrap",
    )
    assert [str(entry["status"]) for entry in ledger_statuses] == ["cancelled"]


# ── stale claim unwinds as fenced in step and loop paths ────────────────


async def test_a_claim_lapsing_before_the_child_guard_leaves_the_cursor_untouched(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The unkeyed slot claim runs inside the child-create transaction after
    the parent guard: a reclaim before that guard must fence with no cursor
    write and no child."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_mid_spawn_child_{suffix}"
    parent_name = f"cff_mid_spawn_parent_{suffix}"
    _register_child(child_name)

    async def wrap(ctx: StepContext) -> int:
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    flow_id = (await FlowRunner(parent_c, wf_pool, wf_schema).create_flow()).flow_id
    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    node_id = JobId(node["id"])
    before = dict(node["metadata"])
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $$running$$, claim_epoch = 1 WHERE id = $1',
        node_id,
    )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=node_id,
        node_key="wrap",
        attempt=1,
        claim_epoch=1,
        pool=wf_pool,
        wsql=render_workflow_sql(wf_schema),
        input=None,
    )

    at_guard = asyncio.Event()
    release_guard = asyncio.Event()
    original_guard = flow_runner_module.enforce_spawn_parent_guard

    async def gated_guard(*args: Any, **kwargs: Any) -> None:
        at_guard.set()
        await release_guard.wait()
        await original_guard(*args, **kwargs)

    monkeypatch.setattr(flow_runner_module, "enforce_spawn_parent_guard", gated_guard)
    spawn_task = asyncio.create_task(ctx.spawn_flow(child_name, result=_Leaf))
    try:
        await asyncio.wait_for(at_guard.wait(), timeout=10.0)
        # The lease is reclaimed after the spawn started but before the
        # child transaction's guard locks the parent node; the slot claim must
        # not have happened yet, so nothing lands on the live claim's row.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET claim_epoch = 2 WHERE id = $1', node_id
        )
        release_guard.set()
        with pytest.raises(SpawnClaimFencedError):
            await asyncio.wait_for(spawn_task, timeout=10.0)

        assert await _child_rows(wf_conn, wf_schema, flow_id) == []
        after = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
        assert after["metadata"] == before
    finally:
        release_guard.set()
        await asyncio.gather(spawn_task, return_exceptions=True)


async def test_a_late_receipt_does_not_touch_a_newer_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The child-create transaction commits before the receipt append; if a
    reclaim lands in that gap, the old execution's receipt must not write onto
    the newer claim's row (the child's parent link still carries lineage)."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_late_receipt_child_{suffix}"
    parent_name = f"cff_late_receipt_parent_{suffix}"
    _register_child(child_name)

    async def wrap(ctx: StepContext) -> int:
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    flow_id = (await FlowRunner(parent_c, wf_pool, wf_schema).create_flow()).flow_id
    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    node_id = JobId(node["id"])
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $$running$$, claim_epoch = 1 WHERE id = $1',
        node_id,
    )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=node_id,
        node_key="wrap",
        attempt=1,
        claim_epoch=1,
        pool=wf_pool,
        wsql=render_workflow_sql(wf_schema),
        input=None,
    )

    original_create = FlowRunner.create_flow

    async def create_then_reclaim(self: FlowRunner, *args: Any, **kwargs: Any) -> Any:
        claim = await original_create(self, *args, **kwargs)
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET claim_epoch = 2 WHERE id = $1', node_id
        )
        return claim

    monkeypatch.setattr(FlowRunner, "create_flow", create_then_reclaim)
    handle = await ctx.spawn_flow(child_name, result=_Leaf)

    after = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    assert after["metadata"].get("spawn_slot_1") == {"epoch": 1, "n": 0}
    assert "child_flows" not in after["metadata"]
    children = await _child_rows(wf_conn, wf_schema, flow_id)
    assert [row["id"] for row in children] == [handle.flow_id]


async def test_an_unreceipted_child_still_runs_through_the_dev_descendant_drive(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A receipt skipped after a reclaim must not hide the child from the
    development driver's descendant walk: the child root's parent link is the
    durable lineage when the parent's receipt cannot be written."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_unreceipted_drive_child_{suffix}"
    parent_name = f"cff_unreceipted_drive_parent_{suffix}"
    _register_child(child_name)

    async def wrap(ctx: StepContext) -> int:
        return 0

    parent_c = _compile_parent(parent_name, wrap)
    runner = FlowRunner(parent_c, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    node = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
    node_id = JobId(node["id"])
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $$running$$, claim_epoch = 1 WHERE id = $1',
        node_id,
    )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=node_id,
        node_key="wrap",
        attempt=1,
        claim_epoch=1,
        pool=wf_pool,
        wsql=render_workflow_sql(wf_schema),
        input=None,
    )

    original_create = FlowRunner.create_flow

    async def create_then_reclaim(self: FlowRunner, *args: Any, **kwargs: Any) -> Any:
        claim = await original_create(self, *args, **kwargs)
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET claim_epoch = 2 WHERE id = $1', node_id
        )
        return claim

    monkeypatch.setattr(FlowRunner, "create_flow", create_then_reclaim)
    handle = await ctx.spawn_flow(child_name, result=_Leaf)
    assert "child_flows" not in (await _node_row(wf_conn, wf_schema, flow_id, "wrap"))["metadata"]

    drove = await runner._drive_descendants(flow_id, execute=True)

    assert drove is True, "the descendant walk found no child without a parent receipt"
    children = await _child_rows(wf_conn, wf_schema, flow_id)
    assert [row["id"] for row in children] == [handle.flow_id]
    child_leaf = await _node_row(wf_conn, wf_schema, handle.flow_id, "leaf")
    assert child_leaf["status"] == "succeeded"


@pytest.mark.parametrize("kind", ["step", "loop"])
@pytest.mark.parametrize("key", [None, "site"], ids=["unkeyed", "keyed"])
@pytest.mark.parametrize("grouped", [False, True], ids=["direct", "task-group"])
async def test_a_stale_spawn_claim_unwinds_as_fenced_in_step_and_loop(
    kind: str,
    key: str | None,
    grouped: bool,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    pg_dsn: str,
) -> None:
    """A stale execution whose lease lapsed and whose row a newer claim owns
    unwinds as ``fenced`` through both step and loop runners, whether the spawn
    raises directly or through a TaskGroup: its own ledger rows are fenced, the
    live claim's row/cursor untouched, and no duplicate child is minted."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_stale_child_{suffix}"
    parent_name = f"cff_stale_parent_{suffix}"
    _register_child(child_name)
    at_gate: dict[int, asyncio.Event] = {}
    gates: dict[int, asyncio.Event] = {}
    attempts: dict[int, int] = {}
    classifier_calls: list[BaseException] = []

    async def spawn(ctx: StepContext) -> None:
        if grouped:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(ctx.spawn_flow(child_name, result=_Leaf, key=key))
        else:
            await ctx.spawn_flow(child_name, result=_Leaf, key=key)

    if kind == "loop":

        async def wrap(ctx: StepContext, carry: object) -> object:
            epoch = ctx.claim_epoch
            attempts[epoch] = ctx.attempt
            _gate(at_gate, epoch).set()
            await _gate(gates, epoch).wait()
            await spawn(ctx)
            return Done({"ok": True})

        parent_c = _compile_loop_parent(parent_name, wrap)
    else:

        async def wrap_step(ctx: StepContext) -> int:
            epoch = ctx.claim_epoch
            attempts[epoch] = ctx.attempt
            _gate(at_gate, epoch).set()
            await _gate(gates, epoch).wait()
            await spawn(ctx)
            return 0

        if grouped:

            def classifier(exc: BaseException, _attempt: int) -> None:
                classifier_calls.append(exc)
                return None

            async def wrap_source(ctx: StepContext) -> None:
                epoch = ctx.claim_epoch
                attempts[epoch] = ctx.attempt
                _gate(at_gate, epoch).set()
                await _gate(gates, epoch).wait()
                await spawn(ctx)

            async def chain_work(ctx: StepContext, item: object) -> _Leaf:
                return _Leaf()

            chain = Chain(
                name=f"cff_stale_chain_{suffix}",
                start="work",
                steps={"work": Step(body=chain_work, outcomes=_Leaf)},
            )
            app = WorkflowApp()

            @app.workflow(parent_name)
            def parent_flow() -> Promise[object]:
                return build(
                    chain_source(
                        chain,
                        wrap_source,
                        key="wrap",
                        max_attempts=3,
                        policy=ExecutionPolicy(
                            retry=RetrySpec(classifier=classifier, non_consuming_limit=1)
                        ),
                    )
                )

            parent_c = app.get(parent_name)
        else:
            parent_c = _compile_parent(parent_name, wrap_step)

    flow_id = (await FlowRunner(parent_c, wf_pool, wf_schema).create_flow()).flow_id
    worker_1 = await _register_worker(wf_conn, wf_pool, wf_schema, pg_dsn)
    worker_2 = await _register_worker(wf_conn, wf_pool, wf_schema, pg_dsn)
    runner_1 = FlowRunner(parent_c, wf_pool, wf_schema, worker_id=worker_1)
    runner_2 = FlowRunner(parent_c, wf_pool, wf_schema, worker_id=worker_2)
    t1: asyncio.Task[str] | None = None
    t2: asyncio.Task[str] | None = None
    try:
        claim_1 = [
            r
            for r in await _claim(wf_conn, wf_schema, worker_1, lock_lease=timedelta(seconds=1))
            if r["step_key"] == "wrap"
        ]
        assert len(claim_1) == 1 and int(claim_1[0]["attempt"]) == 1
        epoch_1 = int(claim_1[0]["claim_epoch"])
        t1 = asyncio.create_task(_run_claimed(runner_1, claim_1[0]))
        await asyncio.wait_for(_gate(at_gate, epoch_1).wait(), timeout=10.0)

        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET lock_expires_at = now() - interval '1 second' "
            "WHERE id = $1",
            claim_1[0]["id"],
        )
        assert await sweep_expired_locks(wf_conn, timedelta(0), timedelta(0), schema=wf_schema) >= 1
        lapsed = await wf_conn.fetchrow(
            f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', claim_1[0]["id"]
        )
        assert lapsed is not None and lapsed["status"] == "pending"
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET scheduled_at = now() WHERE id = $1',
            claim_1[0]["id"],
        )

        claim_2 = [
            r
            for r in await _claim(wf_conn, wf_schema, worker_2, lock_lease=timedelta(seconds=30))
            if r["step_key"] == "wrap"
        ]
        assert len(claim_2) == 1
        epoch_2 = int(claim_2[0]["claim_epoch"])
        assert epoch_2 > epoch_1
        t2 = asyncio.create_task(_run_claimed(runner_2, claim_2[0]))
        await asyncio.wait_for(_gate(at_gate, epoch_2).wait(), timeout=10.0)

        _gate(gates, epoch_1).set()
        assert await asyncio.wait_for(t1, timeout=10.0) == "fenced"
        assert classifier_calls == []

        ledger = await wf_conn.fetch(
            f'SELECT step_key, attempt, claim_epoch, status FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 ORDER BY step_key, attempt",
            flow_id,
        )
        stale_ledger = [dict(r) for r in ledger if int(r["claim_epoch"]) == epoch_1]
        assert stale_ledger and all(row["status"] == "fenced" for row in stale_ledger), (
            f"the stale spawn claim left its own ledger rows unfenced: {stale_ledger}"
        )
        live_ledger = [dict(r) for r in ledger if int(r["claim_epoch"]) == epoch_2]
        assert live_ledger and all(row["status"] != "fenced" for row in live_ledger), (
            f"the stale spawn claim touched the live claim's ledger rows: {live_ledger}"
        )

        during = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
        assert during["status"] == "running"
        assert int(during["claim_epoch"]) == epoch_2
        assert str(during["locked_by_worker"]) == str(worker_2)
        assert not any(
            name.startswith(("spawn_slot_", "spawn_cursor_")) for name in during["metadata"]
        ), during["metadata"]
        assert "child_flows" not in during["metadata"]
        assert await _child_rows(wf_conn, wf_schema, flow_id) == []

        _gate(gates, epoch_2).set()
        assert await asyncio.wait_for(t2, timeout=10.0) in ("succeeded", "loop")
        after = await _node_row(wf_conn, wf_schema, flow_id, "wrap")
        slots = {
            name: value
            for name, value in after["metadata"].items()
            if name.startswith("spawn_slot_")
        }
        if key is None:
            iteration_suffix = ".iter0" if kind == "loop" else ""
            live_cursor = f"spawn_slot_{attempts[epoch_2]}{iteration_suffix}"
            assert slots == {live_cursor: {"epoch": epoch_2, "n": 0}}
        else:
            assert slots == {}
        children = await _child_rows(wf_conn, wf_schema, flow_id)
        assert len(children) == 1
    finally:
        for gate in gates.values():
            gate.set()
        await asyncio.gather(
            *(task for task in (t1, t2) if task is not None), return_exceptions=True
        )


async def test_a_mixed_exception_group_still_reaches_the_retry_classifier(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A stale spawn fences only its own control-flow leaf. If another task in
    the same group fails, that ordinary body failure must still reach the
    declared classifier rather than being hidden by the spawn fence."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_mixed_child_{suffix}"
    parent_name = f"cff_mixed_parent_{suffix}"
    _register_child(child_name)
    classifier_calls: list[BaseException] = []

    def classifier(exc: BaseException, _attempt: int) -> None:
        classifier_calls.append(exc)
        return None

    async def wrap_source(ctx: StepContext) -> None:
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".jobs SET claim_epoch = claim_epoch + 1 WHERE id = $1',
            ctx.job_id,
        )

        try:
            await ctx.spawn_flow(child_name, result=_Leaf)
        except SpawnClaimFencedError as fenced:
            raise ExceptionGroup(
                "spawn and sibling failed",
                [fenced, RuntimeError("sibling body failure")],
            ) from None

    async def chain_work(ctx: StepContext, item: object) -> _Leaf:
        return _Leaf()

    chain = Chain(
        name=f"cff_mixed_chain_{suffix}",
        start="work",
        steps={"work": Step(body=chain_work, outcomes=_Leaf)},
    )
    app = WorkflowApp()

    @app.workflow(parent_name)
    def parent_flow() -> Promise[object]:
        return build(
            chain_source(
                chain,
                wrap_source,
                key="wrap",
                max_attempts=3,
                policy=ExecutionPolicy(
                    retry=RetrySpec(classifier=classifier, non_consuming_limit=1)
                ),
            )
        )

    runner = FlowRunner(app.get(parent_name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    rows = await runner._claimable(flow_id)
    assert len(rows) == 1

    await runner._run_node(flow_id, rows[0], run_priority=None)

    assert len(classifier_calls) == 1, (
        "the spawn fence hid an ordinary sibling body failure from the declared classifier"
    )
    grouped = classifier_calls[0]
    assert isinstance(grouped, ExceptionGroup)
    assert any(isinstance(leaf, RuntimeError) for leaf in grouped.exceptions)
    assert await _child_rows(wf_conn, wf_schema, flow_id) == []


async def test_a_loop_mixed_exception_group_preserves_the_sibling_failure(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The loop boundary must also route a mixed group as a body failure,
    rather than letting its spawn-fence leaf erase the sibling outcome."""
    suffix = new_uuid().hex[:12]
    child_name = f"cff_loop_mixed_child_{suffix}"
    parent_name = f"cff_loop_mixed_parent_{suffix}"
    _register_child(child_name)
    failure_messages: list[str] = []

    def record_failure(text: str) -> str:
        failure_messages.append(text)
        return text

    async def wrap(ctx: StepContext, carry: object) -> object:
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".jobs SET claim_epoch = claim_epoch + 1 WHERE id = $1',
            ctx.job_id,
        )
        try:
            await ctx.spawn_flow(child_name, result=_Leaf)
        except SpawnClaimFencedError as fenced:
            raise ExceptionGroup(
                "mixed loop body outcome",
                [fenced, RuntimeError("sibling body failure")],
            ) from None
        return Done({"unreachable": True})

    app = WorkflowApp()

    @app.workflow(parent_name, redact=record_failure)
    def parent_flow() -> Promise[object]:
        return build(loop("wrap", wrap, max_iterations=2, on_exhausted="fail"))

    runner = FlowRunner(app.get(parent_name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    rows = await runner._claimable(flow_id)
    assert len(rows) == 1

    await runner._run_node(flow_id, rows[0], run_priority=None)

    assert any("mixed loop body outcome" in message for message in failure_messages), (
        "the loop's spawn fence hid the mixed body-failure group from its failure pipeline"
    )
    assert await _child_rows(wf_conn, wf_schema, flow_id) == []
