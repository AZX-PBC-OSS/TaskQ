# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Race pins: the sweep's join accounting against a finalize caught between tx1 and tx2.

``REDERIVE_SWEEP_SQL`` / ``SWEEP_FIRE_SQL`` and ``_DECREMENT_ZERO_GUARD_SQL``
now share one parent-edge resolution predicate, and the sweep's counts CTEs
treat a ``cancelled`` parent as unresolved and a failure terminal on a
non-absorbing edge as failed-required. The serial truth table of those
predicates is pinned elsewhere; what these cases pin is the *interleaving* the
zero-guard exists for — the window in which a parent's tx1 has committed its
terminal status but its tx2 (the decrement / cascade) has not run yet, with a
sweep pass landing inside it.

Three properties, each of which a serial seed cannot establish:

* a ``crashed`` parent on a ``fail_closed`` edge must reach the
  ``blocked_required`` / ``failed_parent`` resolution even when the sibling's
  terminal is already committed and its decrement is still outstanding, and
  that resolution must not be re-derived by the following pass (the drain's
  work count);
* a ``cancelled`` parent must keep the join's counter above zero when the
  sibling's delayed tx2 arrives afterwards — the zero-guard and the sweep's
  count must agree, or the join fires over work that never happened;
* the join must never fire in either window.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, Literal

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import SweepResult, sweep_join_rederive
from taskq.workflows.engine import _run_tx1, _run_tx2
from tests._wf_fixtures import (
    StatementFaultPool,
    fire_count,
    node_state,
    outbox_count,
    seed_flow,
    seed_join,
    seed_running_node,
)

pytestmark = pytest.mark.integration

#: Long enough for the shipped pass to finish on this shape, short enough that
#: a pass which queued behind the holder is unambiguous.
_PASS_WAIT_S = 5.0


def _policy_edge_sql(schema: str) -> str:
    return (
        f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, $4)"
    )


async def _seed_policy_edge(
    conn: asyncpg.Connection,
    schema: str,
    child_id: JobId,
    parent_id: JobId,
    flow_id: JobId,
    *,
    policy: str,
) -> None:
    await conn.execute(_policy_edge_sql(schema), child_id, parent_id, flow_id, policy)


async def _commit_tx1(
    conn: asyncpg.Connection,
    schema: str,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    outcome: Literal["succeeded"] = "succeeded",
) -> None:
    """Commit the parent's tx1 (its terminal status) and leave tx2 un-run: the
    window the zero-guard exists for."""
    claim = await conn.fetchrow(
        f'SELECT locked_by_worker, attempt, claim_epoch FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert claim is not None and claim["locked_by_worker"] is not None
    tx1 = await _run_tx1(
        conn,
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        worker_id=JobId(claim["locked_by_worker"]),
        attempt=int(claim["attempt"]),
        claim_epoch=int(claim["claim_epoch"]),
        outcome=outcome,
        result={"ok": True},
        error_class=None,
        error_message=None,
        error_traceback=None,
        fork=None,
        capture=None,
        step_key=step_key,
    )
    assert tx1.applied


async def test_crash_window_sweep_blocks_before_sibling_tx2(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A ``crashed`` parent on a fail_closed edge is healed by the sweep even
    when the sibling's terminal is already committed and its decrement is still
    outstanding; the heal is not re-derived on a second pass, and never fires."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    bad = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="bad")
    good = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="good")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, bad, flow_id, policy="fail_closed")
    await _seed_policy_edge(wf_conn, wf_schema, join_id, good, flow_id, policy="fail_closed")

    # The out-of-band producer of the crashed class (the generic reclaim sweep).
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'crashed', "
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        bad,
    )
    # The sibling's tx1 has committed; its tx2 (the decrement) has not run yet.
    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=good, step_key="good")

    first = await sweep_join_rederive(wf_pool, wf_sql)
    assert first.blocked_required == 1, first
    assert first.reconciled == 0, first
    assert first.firable == 0, first
    assert first.fired == (), first
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "failed_parent", state
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # The delayed sibling decrement must not resurrect the join: no fire, and
    # the counter may only move within the blocked row's own accounting.
    hits, fired = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=good, outcome="succeeded"
    )
    assert fired == ()
    assert await fire_count(wf_conn, wf_schema, join_id) == 0
    state_after = await node_state(wf_conn, wf_schema, join_id)
    assert state_after["deps_pending"] != 0, (hits, state_after)
    assert state_after["metadata"].get("blocking_reason") == "failed_parent", state_after

    # The heal is stamped once: the next pass reports no work for the row (the
    # leader's drain gate must not spin on it).
    second = await sweep_join_rederive(wf_pool, wf_sql)
    assert second.blocked_required == 0, second
    assert second.reconciled == 0, second
    assert second.fired == (), second
    assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "failed"


@pytest.mark.parametrize("policy", ["fail_closed", "collect", "maybe"])
async def test_cancelled_parent_never_fires_across_sibling_tx2_window(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """A ``cancelled`` parent stays unresolved on every policy across the
    tx1/tx2 window: the sweep reconciles the sibling away, the delayed tx2 hits
    the zero-guard, and the join never fires."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_p = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled_p")
    good = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="good")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_p, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, good, flow_id, policy=policy)

    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        cancelled_p,
    )
    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=good, step_key="good")

    first = await sweep_join_rederive(wf_pool, wf_sql)
    # Resolution-agnostic: whichever arm ends up owning a cancelled parent's
    # edge, the join must not fire and the counter must not be reconciled past
    # the unresolved edge.
    assert first.firable == 0, first
    assert first.fired == (), first
    assert (await node_state(wf_conn, wf_schema, join_id))["deps_pending"] == 1

    # The sibling's delayed decrement must not take 1 -> 0 over a cancelled parent.
    hits, fired = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=good, outcome="succeeded"
    )
    assert (hits, fired) == ((), ())
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["deps_pending"] == 1, state
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # A repeat pass never makes the row firable and never fires it.
    second = await sweep_join_rederive(wf_pool, wf_sql)
    assert second.firable == 0, second
    assert second.fired == (), second
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


async def _run_overlapping_cancelled_parent_passes(
    pool: Any,
    conn: asyncpg.Connection,
    schema: str,
    wsql: WorkflowSql,
) -> tuple[SweepResult, SweepResult, SweepResult, SweepResult]:
    """Race two passes over one unreachable join, then settle with two more.

    Returns ``(first, second, settled, quiescent)``. The interleaving-
    agnostic contract is asserted here: the join resolves exactly once, the
    root terminalizes exactly once across the concurrent passes and the
    follow-up pass, and the last pass reports no work. The root deferral is
    legitimate (``WORKFLOW_ROOT_MAINTAIN_SQL`` takes ``FOR UPDATE SKIP
    LOCKED`` so a contended root is skipped rather than blocking), so the
    callers pin only the shape of the deferral they drive.
    """
    flow_id = await seed_flow(conn, schema)
    cancelled = await seed_running_node(conn, schema, flow_id, step_key="cancelled")
    join_id = await seed_join(conn, schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(conn, schema, join_id, cancelled, flow_id, policy="fail_closed")
    await conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'cancelled', "
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        cancelled,
    )

    first, second = await asyncio.gather(
        sweep_join_rederive(pool, wsql),
        sweep_join_rederive(pool, wsql),
    )

    assert first.cancelled_parent + second.cancelled_parent == 1, (first, second)
    state = await node_state(conn, schema, join_id)
    assert state["status"] == "cancelled", state
    assert state["metadata"].get("cancelled_parent") == str(cancelled), state
    transitions = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change' "
        "AND detail->>'from_state' = 'pending' "
        "AND detail->>'to_state' = 'cancelled'",
        join_id,
    )
    assert transitions == 1

    settled = await sweep_join_rederive(pool, wsql)
    assert settled.cancelled_parent == 0, settled
    assert first.roots_updated + second.roots_updated + settled.roots_updated == 1, (
        first,
        second,
        settled,
    )
    root = await conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root is not None
    assert root["status"] == "cancelled", dict(root)
    assert root["error_class"] == CANCEL_ORIGIN_PARENT_CANCELLED, dict(root)
    assert CANCEL_ORIGIN_PARENT_CANCELLED in (root["error_message"] or ""), dict(root)

    quiescent = await sweep_join_rederive(pool, wsql)
    assert quiescent.cancelled_parent == 0, quiescent
    assert quiescent.roots_updated == 0, quiescent
    return first, second, settled, quiescent


async def test_overlapping_cancelled_parent_passes_terminalize_once(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Two leaders racing the same unreachable join commit one terminal write.

    The row lock must make the loser defer or observe the committed terminal;
    the join's audit timeline and the root's graph-origin marker must agree
    with that single resolution; the settle pass finishes any deferred root
    maintenance and the quiet pass reports no more work. This pins the
    concurrent-call outcome without claiming the
    scheduler forced a particular interleaving: either loser path must be
    equivalent.
    """
    first, second, _settled, _quiescent = await _run_overlapping_cancelled_parent_passes(
        wf_pool, wf_conn, wf_schema, wf_sql
    )
    # Either concurrent pass may own the root terminalization; the helper
    # pins that exactly one of the three passes did.
    assert first.roots_updated + second.roots_updated in (0, 1), (first, second)


class _RootLockDeferralConn:
    """Thin proxy around a real asyncpg connection that deterministically
    interleaves two overlapping ``sweep_join_rederive`` passes at the
    ``WORKFLOW_ROOT_MAINTAIN_SQL`` boundary."""

    def __init__(
        self,
        conn: asyncpg.Connection,
        *,
        pass_index: int,
        wsql: WorkflowSql,
        first_rederived: asyncio.Event,
        second_holding_root: asyncio.Event,
        first_maintained: asyncio.Event,
    ) -> None:
        self._conn = conn
        self._pass_index = pass_index
        self._wsql = wsql
        self._first_rederived = first_rederived
        self._second_holding_root = second_holding_root
        self._first_maintained = first_maintained

    async def fetchrow(self, query: str, *args: object, **kwargs: Any) -> asyncpg.Record | None:
        if self._pass_index == 0:
            if query == self._wsql.rederive_sweep:
                try:
                    return await self._conn.fetchrow(query, *args, **kwargs)
                finally:
                    self._first_rederived.set()
            if query == self._wsql.workflow_root_maintain:
                await asyncio.wait_for(self._second_holding_root.wait(), timeout=_PASS_WAIT_S)
                try:
                    return await self._conn.fetchrow(query, *args, **kwargs)
                finally:
                    self._first_maintained.set()
        elif self._pass_index == 1:
            if query == self._wsql.rederive_sweep:
                await asyncio.wait_for(self._first_rederived.wait(), timeout=_PASS_WAIT_S)
                return await self._conn.fetchrow(query, *args, **kwargs)
            if query == self._wsql.workflow_root_maintain:
                try:
                    row = await self._conn.fetchrow(query, *args, **kwargs)
                finally:
                    self._second_holding_root.set()
                await asyncio.wait_for(self._first_maintained.wait(), timeout=_PASS_WAIT_S)
                return row
        return await self._conn.fetchrow(query, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


class _RootLockDeferralPool:
    """Pool wrapper forcing the documented ``FOR UPDATE SKIP LOCKED`` root
    deferral interleaving between the first two overlapping sweep passes."""

    def __init__(self, pool: asyncpg.Pool[asyncpg.Record], wsql: WorkflowSql) -> None:
        self._pool = pool
        self._wsql = wsql
        self._next_pass = 0
        self._first_rederived = asyncio.Event()
        self._second_holding_root = asyncio.Event()
        self._first_maintained = asyncio.Event()

    @asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire, whose keyword is the sweep arm's checkout bound.
    ) -> AsyncGenerator[Any, None]:
        pass_index = self._next_pass
        self._next_pass += 1
        async with self._pool.acquire(timeout=timeout) as conn:
            if pass_index < 2:
                yield _RootLockDeferralConn(
                    conn,
                    pass_index=pass_index,
                    wsql=self._wsql,
                    first_rederived=self._first_rederived,
                    second_holding_root=self._second_holding_root,
                    first_maintained=self._first_maintained,
                )
            else:
                yield conn


async def test_overlapping_cancelled_parent_passes_handle_deferred_root_maintenance(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Deterministic pin for the ``FOR UPDATE SKIP LOCKED`` root-deferral
    interleaving: when pass 2 skips the locked join and holds the root row
    lock while pass 1 runs ``WORKFLOW_ROOT_MAINTAIN_SQL``, both concurrent
    passes skip the root and the follow-up pass terminalizes it exactly once.

    Asserts the deferral explicitly so a gate that stops matching the SQL
    shows up as a failed deferral assertion instead of a green pass, and so
    deleting the ``SKIP LOCKED`` deferral (making pass 1 wait for the held
    root) deadlocks into the pass timeout and goes red.
    """
    gated_pool = _RootLockDeferralPool(wf_pool, wf_sql)
    first, second, settled, quiescent = await _run_overlapping_cancelled_parent_passes(
        gated_pool, wf_conn, wf_schema, wf_sql
    )
    assert first.roots_updated == 0, first
    assert second.roots_updated == 0, second
    assert settled.roots_updated == 1, settled
    assert quiescent.roots_updated == 0, quiescent


async def test_a_contended_join_defers_the_block_and_stamps_it_once(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The sweep never queues behind a join row another transaction holds: the
    ``blocked_required`` heal is skipped, not waited on, and lands exactly once
    on a later pass (a second leader must not duplicate it)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    bad = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="bad")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, bad, flow_id, policy="fail_closed")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'crashed', "
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        bad,
    )

    tx = wf_conn.transaction()
    await tx.start()
    try:
        await wf_conn.execute(f'SELECT 1 FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE', join_id)
        contended = await asyncio.wait_for(
            sweep_join_rederive(wf_pool, wf_sql), timeout=_PASS_WAIT_S
        )
    finally:
        await tx.rollback()

    assert contended.blocked_required == 0, contended  # skipped, never queued
    deferred = await node_state(wf_conn, wf_schema, join_id)
    assert deferred["metadata"].get("blocking_reason") == "join", deferred

    healed = await sweep_join_rederive(wf_pool, wf_sql)
    assert healed.blocked_required == 1, healed
    once = await node_state(wf_conn, wf_schema, join_id)
    assert once["metadata"].get("blocking_reason") == "failed_parent", once

    again = await sweep_join_rederive(wf_pool, wf_sql)
    assert again.blocked_required == 0, again


async def test_a_connection_fault_rolls_back_the_whole_pass_including_the_heal(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The pass is one transaction: a connection failure in its maintenance leg
    — after the fire and the outbox rows — must roll back the *same pass's*
    ``blocked_required`` heal stamp and the reconciled counter too, and the
    retry must heal and fire exactly once. A stamp committed outside the pass
    would leave a heal standing for a batch that never landed."""
    # The row this pass would heal.
    flow_heal = await seed_flow(wf_conn, wf_schema)
    bad = await seed_running_node(wf_conn, wf_schema, flow_heal, step_key="bad")
    heal_join = await seed_join(wf_conn, wf_schema, flow_heal, step_key="heal", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, heal_join, bad, flow_heal, policy="fail_closed")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'crashed', "
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        bad,
    )

    # The row the same pass fires and delivers.
    flow_fire = await seed_flow(wf_conn, wf_schema)
    ok = await seed_running_node(wf_conn, wf_schema, flow_fire, step_key="ok")
    fire_join = await seed_join(
        wf_conn,
        wf_schema,
        flow_fire,
        step_key="fired",
        deps=1,
        consumers=[
            {
                "step_key": "downstream",
                "actor": "wf",
                "queue": "default",
                "payload": {"next": True},
                "map_index": None,
            }
        ],
    )
    await _seed_policy_edge(wf_conn, wf_schema, fire_join, ok, flow_fire, policy="collect")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        ok,
    )

    faulting_pool = StatementFaultPool(wf_pool, fault_statement=wf_sql.workflow_root_maintain)
    with pytest.raises(asyncpg.InterfaceError, match="the connection dropped mid-pass"):
        await sweep_join_rederive(faulting_pool, wf_sql)
    assert faulting_pool.faulted, (
        "the fault never fired — the pass never reached its maintenance leg"
    )
    # The fault landed AFTER the writes whose rollback is under test: a pass
    # that faulted before the fire arm would make every assertion below pass
    # vacuously.
    assert wf_sql.sweep_fire in faulting_pool.observed
    assert wf_sql.outbox_insert in faulting_pool.observed

    # Nothing from that pass survived: not the fire, not the delivery, not
    # the counter reconciliation, not the heal.
    assert await fire_count(wf_conn, wf_schema, fire_join) == 0
    assert await outbox_count(wf_conn, wf_schema, fire_join) == 0
    assert (await node_state(wf_conn, wf_schema, fire_join))["deps_pending"] == 1
    rolled_back = await node_state(wf_conn, wf_schema, heal_join)
    assert rolled_back["metadata"].get("blocking_reason") == "join", rolled_back

    # The retry heals and fires, each exactly once.
    healed = await sweep_join_rederive(wf_pool, wf_sql)
    assert healed.blocked_required == 1, healed
    assert [f.join_job_id for f in healed.fired] == [fire_join], healed
    assert (await node_state(wf_conn, wf_schema, heal_join))["metadata"].get(
        "blocking_reason"
    ) == "failed_parent"
    assert await fire_count(wf_conn, wf_schema, fire_join) == 1
    assert await outbox_count(wf_conn, wf_schema, fire_join) == 1


async def test_a_crashed_parent_on_a_terminal_flow_is_stamped_by_one_arm_only(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """``blocked_required`` versus ``flow_fenced`` ownership for the newly
    widened class: with the root already terminal, exactly one arm counts and
    stamps the row, and the following pass counts nothing (no double-charge in
    the leader's drain gate)."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="failed")
    bad = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="bad")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, bad, flow_id, policy="fail_closed")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'abandoned', "
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        bad,
    )

    first = await sweep_join_rederive(wf_pool, wf_sql)
    # ``blocked_required`` has no flow-liveness leg and ``flow_fenced`` excludes
    # the rows it stamped: the heal owns this class on a dead flow, and the
    # fence does not also charge it.
    assert (first.blocked_required, first.flow_fenced) == (1, 0), first
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    second = await sweep_join_rederive(wf_pool, wf_sql)
    assert second.blocked_required + second.flow_fenced == 0, second
