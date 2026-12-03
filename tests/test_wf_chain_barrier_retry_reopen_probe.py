# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture the migration runner validated; every value is $N-bound.
"""Pins for the run-scoped recovery of a chain barrier fenced ``flow_dead``.

The fence records a *flow-wide* fact — the run died — so an operator retry that
reopens the run (``RETRY_FLOW_REOPEN_SQL_TEMPLATE``: ``failed`` → ``running``)
falsifies the fence's cause. ``RETRY_REOPEN_CLOSURE_SQL_TEMPLATE`` therefore
re-arms every ``flow_dead``-fenced barrier of the run, including one the retried
node's key-based closure never reaches: a ``flow_dead`` barrier outside that
closure carries a marker no settle seat recognises, so it would stay pending
forever and hold the reopened run open.

Reachable interleaving:

* the chain's last branch terminalizes in ``tx1`` (committed);
* an independent, fail-closed branch's failure finalizes the run root
  ``failed`` before that terminal's ``tx2`` runs — the gate ``has_failed AND
  NOT has_unresolved`` counts an armed barrier as RESOLVED (a pending row
  carrying a ``blocking_reason``), so the barrier does not hold the root;
* the settle then finds ``ready`` unsatisfied (``root_status`` must be
  ``'running'``), so the drained chain is FENCED ``flow_dead`` instead of
  released;
* the operator retries the independent failure — the ordinary repair — and the
  root returns to ``running``.

Without the re-arm the barrier would stay ``pending`` with ``deps_pending = 1``
and ``blocking_reason = 'flow_dead'``: it would carry neither the armed marker
(``chain_barrier``) nor a retained ``join`` marker, so the release probe, the
crash healer, the failed-terminal stamp, the rederive arm and root
maintenance's ``fenced_waiters`` would all skip it. ``has_live`` would see a
pending row forever, so the run would stay wedged ``running``.

The tests below pin the reachability step (an armed barrier does not withhold
the root's failure), the re-arm on retry, the release that follows it, and the
post-commit rule for settlement telemetry.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows import retry_workflow_node
from taskq.workflows._barrier import (
    release_ready_chain_barriers,
    settle_chain_barriers,
    stamp_failed_chain_barrier,
    sweep_chain_barriers,
)
from taskq.workflows._sql import WorkflowSql

pytestmark = pytest.mark.integration


async def _insert(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    step_key: str,
    status: str,
    *,
    deps_pending: int = 0,
    extra: dict[str, object] | None = None,
    node_id: JobId | None = None,
) -> JobId:
    node_id = node_id if node_id is not None else JobId(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', $2, 3, 'transient', $3, $4, $5::jsonb, $6)",
        node_id,
        status,
        step_key,
        deps_pending,
        json.dumps({**(extra or {}), "flow_id": str(flow_id)}),
        str(flow_id),
    )
    return node_id


async def _seed_dead_run_with_drained_chain(conn: asyncpg.Connection, schema: str) -> JobId:
    """A run root already ``failed`` under an armed chain barrier whose chain
    has drained, beside an independent failed branch ``other``."""
    flow_id = JobId(new_uuid())
    # The run root's own id IS the flow id: every flow-scoped statement links a
    # node row to its root through `(metadata->>'flow_id')::uuid`.
    await _insert(conn, schema, flow_id, "__flow__", "failed", node_id=flow_id)
    await _insert(conn, schema, flow_id, "src", "succeeded")
    await _insert(conn, schema, flow_id, "leaf", "succeeded")
    await _insert(
        conn,
        schema,
        flow_id,
        "src.barrier",
        "pending",
        deps_pending=1,
        extra={
            "blocking_reason": "chain_barrier",
            "wf_barrier_source": "src",
            "wf_barrier_steps": ["leaf"],
        },
    )
    await _insert(conn, schema, flow_id, "other", "failed")
    return flow_id


async def _barrier(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> dict[str, Any]:
    row = await conn.fetchrow(
        f'SELECT status, deps_pending, metadata FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src.barrier'",
        flow_id,
    )
    assert row is not None
    metadata = row["metadata"]
    return {
        "status": row["status"],
        "deps_pending": row["deps_pending"],
        "metadata": json.loads(metadata) if isinstance(metadata, str) else metadata,
    }


async def _root_status(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> str:
    status = await conn.fetchval(f'SELECT status FROM "{schema}".jobs WHERE id = $1', flow_id)
    assert isinstance(status, str)
    return status


async def test_an_armed_barrier_does_not_withhold_the_roots_failure(
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """How the state above arises without hand-seeding it: the derivation's
    ``has_unresolved`` gate counts a pending row that carries a
    ``blocking_reason`` as RESOLVED, so an armed barrier never holds a failing
    root."""
    flow_id = JobId(new_uuid())
    await _insert(wf_conn, wf_schema, flow_id, "__flow__", "running", node_id=flow_id)
    await _insert(wf_conn, wf_schema, flow_id, "src", "succeeded")
    await _insert(wf_conn, wf_schema, flow_id, "leaf", "succeeded")
    await _insert(
        wf_conn,
        wf_schema,
        flow_id,
        "src.barrier",
        "pending",
        deps_pending=1,
        extra={
            "blocking_reason": "chain_barrier",
            "wf_barrier_source": "src",
            "wf_barrier_steps": ["leaf"],
        },
    )
    await _insert(wf_conn, wf_schema, flow_id, "other", "failed")

    maintain = await wf_conn.fetchrow(wf_sql.workflow_root_maintain, 200)
    assert maintain is not None and int(maintain["roots_updated"]) == 1, maintain
    assert await _root_status(wf_conn, wf_schema, flow_id) == "failed"
    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier", barrier

    # The drained chain is then fenced instead of released: `ready` requires a
    # running root, and the root is dead.
    settled = await sweep_chain_barriers(wf_conn, wf_sql, batch_size=10)
    assert (settled.released, settled.fenced_flow_dead) == (0, 1), settled


async def test_an_operator_retry_rearms_the_flow_dead_barrier_it_fenced(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    flow_id = await _seed_dead_run_with_drained_chain(wf_conn, wf_schema)

    # The healer's seat first: the run is dead and the barrier is still armed,
    # so the fence is truthful — the barrier cannot run under a dead root.
    settled = await sweep_chain_barriers(wf_conn, wf_sql, batch_size=10)
    assert (settled.released, settled.fenced_flow_dead) == (0, 1), settled
    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    assert barrier["metadata"]["blocking_reason"] == "flow_dead", barrier

    # The operator's repair: retry the independent failure, which reopens the
    # run — and so removes the fence's cause.
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="other") == 1
    )
    assert await _root_status(wf_conn, wf_schema, flow_id) == "running"

    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier", (
        "the retry reopened the run but left its barrier fenced 'flow_dead': the "
        "armed marker is gone, so no settle seat can see it and the root can never "
        f"terminalize again. barrier={barrier}"
    )


async def test_a_retried_run_releases_the_barrier_the_dead_flow_fence_stranded(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """The durable consequence of the re-arm: the run is no longer wedged.

    The retry restores the barrier's armed marker, and the reactive seat then
    releases it because its chain has drained and the root is running again.
    The row ends with its reserved dependency satisfied and no stale marker, so
    the run's remaining work can progress."""
    flow_id = await _seed_dead_run_with_drained_chain(wf_conn, wf_schema)
    settled = await sweep_chain_barriers(wf_conn, wf_sql, batch_size=10)
    assert (settled.released, settled.fenced_flow_dead) == (0, 1), settled
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="other") == 1
    )

    reactive = await release_ready_chain_barriers(wf_conn, wf_sql, flow_id=flow_id)
    assert reactive.released == 1, (
        "the retry reopened the run but its drained barrier was never released: "
        "the reserved dependency stays owed on a row every settle seat skips, "
        f"so the run can never progress. reactive={reactive!r}"
    )
    healer = await sweep_chain_barriers(wf_conn, wf_sql, batch_size=10)
    assert (healer.released, healer.fenced) == (0, 0), healer

    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    assert (barrier["status"], barrier["deps_pending"]) == ("pending", 0), barrier
    assert "blocking_reason" not in barrier["metadata"], barrier
    assert await _root_status(wf_conn, wf_schema, flow_id) == "running"


async def test_a_retry_cannot_be_followed_by_a_stale_dead_flow_fence(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """A settle that read the dead root before a retry must not fence after it.

    The settle's barrier write waits while the independent branch's retry
    commits. EPQ re-proves the barrier marker, but the root fact came from the
    settle's old snapshot. The retry's own statement templates drive the
    reopening writes here so the lock queue, not task scheduling, fixes the
    interleaving. This statement-level probe complements the public-door retry
    journeys above; it does not replace their root-lock coverage.
    """
    from taskq.testing.assertions import wait_for_condition
    from taskq.workflows.api._sql_runner import (
        RETRY_FLOW_REOPEN_SQL_TEMPLATE,
        RETRY_NODE_CAS_SQL_TEMPLATE,
        RETRY_REOPEN_CLOSURE_SQL_TEMPLATE,
        render_sql,
    )

    flow_id = await _seed_dead_run_with_drained_chain(wf_conn, wf_schema)
    barrier_id = JobId(
        await wf_conn.fetchval(
            f'SELECT id FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src.barrier'",
            flow_id,
        )
    )

    async with (
        wf_pool.acquire() as blocker,
        wf_pool.acquire() as settler,
        wf_pool.acquire() as retry_conn,
    ):
        blocker_tx = blocker.transaction()
        settle_tx = settler.transaction()
        await blocker_tx.start()
        await settle_tx.start()
        settle_task: asyncio.Task[Any] | None = None
        blocker_committed = False
        settle_committed = False
        try:
            await blocker.fetchval(
                f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
                barrier_id,
            )
            blocker_xid = await blocker.fetchval("SELECT pg_current_xact_id()::xid::text")
            settler_pid = await settler.fetchval("SELECT pg_backend_pid()")
            settle_task = asyncio.create_task(
                settle_chain_barriers(settler, wf_sql, [barrier_id], seat="healer")
            )

            async def settle_is_waiting() -> bool:
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid = $2)",
                        blocker_xid,
                        settler_pid,
                    )
                )

            await wait_for_condition(
                settle_is_waiting,
                description="the dead-flow settle waiting on the barrier after reading the root",
                timeout=10.0,
            )

            # Commit the retry's real CAS/reopen writes while the settle is
            # blocked. The closure has no committed flow_dead row to re-arm yet.
            async with retry_conn.transaction():
                reopened = await retry_conn.fetch(
                    render_sql(RETRY_NODE_CAS_SQL_TEMPLATE, wf_schema), flow_id, "other"
                )
                assert len(reopened) == 1
                await retry_conn.execute(
                    render_sql(RETRY_REOPEN_CLOSURE_SQL_TEMPLATE, wf_schema),
                    flow_id,
                    ["other"],
                    "chain_barrier",
                )
                await retry_conn.execute(
                    render_sql(RETRY_FLOW_REOPEN_SQL_TEMPLATE, wf_schema), flow_id
                )
            assert await _root_status(wf_conn, wf_schema, flow_id) == "running"

            await blocker_tx.commit()
            blocker_committed = True
            settled = await asyncio.wait_for(settle_task, timeout=10.0)
            await settle_tx.commit()
            settle_committed = True
            assert settled.fenced_flow_dead == 0, (
                "the older settle wrote a dead-flow fence after the retry had "
                f"already reopened the root: {settled!r}"
            )
        finally:
            if settle_task is not None and not settle_task.done():
                settle_task.cancel()
                await asyncio.gather(settle_task, return_exceptions=True)
            if not blocker_committed:
                await blocker_tx.rollback()
            if not settle_committed:
                await settle_tx.rollback()

    assert await _root_status(wf_conn, wf_schema, flow_id) == "running"
    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    reason = barrier["metadata"].get("blocking_reason")
    assert reason != "flow_dead", (
        "the retry committed, then the older settle re-fenced its barrier from "
        f"the pre-retry root snapshot; no seat can release it now: {barrier}"
    )
    # Re-arming and releasing are both healthy outcomes. What matters is that
    # the stale fence cannot strand the reopened run.
    assert barrier["status"] == "pending", barrier
    assert (reason == "chain_barrier" and barrier["deps_pending"] == 1) or (
        reason is None and barrier["deps_pending"] == 0
    ), barrier


async def test_a_reopen_queues_behind_the_settles_root_read_and_rearms_after(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """The settle's live-root read is a lock the reopen must queue behind.

    The race above is won by ordering alone: the settle takes its snapshot
    after the barrier wait, so a reopen that committed earlier is already
    visible. The other half of the contract is the reverse order — a reopen
    that starts while the settle is still open must not slip in between the
    settle's root read and its fence write. It cannot: the settle's root read
    holds the row until its commit, so the retry's root lock queues, and once
    the settle commits the retry re-arms from its own closure. Both orders end
    with an armed barrier, never a fence over a live run.
    """
    from taskq.testing.assertions import wait_for_condition

    flow_id = await _seed_dead_run_with_drained_chain(wf_conn, wf_schema)
    barrier_id = JobId(
        await wf_conn.fetchval(
            f'SELECT id FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src.barrier'",
            flow_id,
        )
    )

    async with wf_pool.acquire() as settler:
        settle_tx = settler.transaction()
        await settle_tx.start()
        settle_committed = False
        retry_task: asyncio.Task[int] | None = None
        try:
            settled = await settle_chain_barriers(settler, wf_sql, [barrier_id], seat="reactive")
            assert (settled.released, settled.fenced_flow_dead) == (0, 1), settled
            settler_pid = await settler.fetchval("SELECT pg_backend_pid()")

            retry_task = asyncio.create_task(
                retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="other")
            )

            async def retry_is_queued() -> bool:
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted AND pid <> $1)",
                        settler_pid,
                    )
                )

            await wait_for_condition(
                retry_is_queued,
                description="the reopen queued behind the unsettled settle's root read",
                timeout=10.0,
            )
            await settle_tx.commit()
            settle_committed = True
            assert await asyncio.wait_for(retry_task, timeout=10.0) == 1
        finally:
            if not settle_committed:
                await settle_tx.rollback()
            if retry_task is not None and not retry_task.done():
                retry_task.cancel()
                await asyncio.gather(retry_task, return_exceptions=True)

    assert await _root_status(wf_conn, wf_schema, flow_id) == "running"
    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    assert barrier["metadata"].get("blocking_reason") == "chain_barrier", barrier
    assert (barrier["status"], barrier["deps_pending"]) == ("pending", 1), barrier


async def test_a_reactive_fence_cannot_use_a_failure_the_retry_already_reopened(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """The reactive stamp must serialize with the failed row's manual retry.

    A failed chain leaf is still the failed terminal's durable identity when
    its old finalize reaches the barrier. If an operator retry reopens that
    leaf while the stamp waits on the barrier, the old finalize must not then
    fence the retried chain from its stale arguments.
    """
    from taskq.testing.assertions import wait_for_condition

    flow_id = JobId(new_uuid())
    await _insert(wf_conn, wf_schema, flow_id, "__flow__", "running", node_id=flow_id)
    await _insert(wf_conn, wf_schema, flow_id, "src", "succeeded")
    failed_leaf = await _insert(wf_conn, wf_schema, flow_id, "leaf", "failed")
    barrier_id = await _insert(
        wf_conn,
        wf_schema,
        flow_id,
        "src.barrier",
        "pending",
        deps_pending=1,
        extra={
            "blocking_reason": "chain_barrier",
            "wf_barrier_source": "src",
            "wf_barrier_steps": ["leaf"],
        },
    )

    async with wf_pool.acquire() as blocker, wf_pool.acquire() as fencer:
        blocker_tx = blocker.transaction()
        fence_tx = fencer.transaction()
        await blocker_tx.start()
        await fence_tx.start()
        fence_task: asyncio.Task[Any] | None = None
        retry_task: asyncio.Task[int] | None = None
        blocker_committed = False
        fence_committed = False
        try:
            await blocker.fetchval(
                f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
                barrier_id,
            )
            blocker_xid = await blocker.fetchval("SELECT pg_current_xact_id()::xid::text")
            fencer_xid = await fencer.fetchval("SELECT pg_current_xact_id()::xid::text")
            fencer_pid = await fencer.fetchval("SELECT pg_backend_pid()")
            fence_task = asyncio.create_task(
                stamp_failed_chain_barrier(
                    fencer,
                    wf_sql,
                    flow_id=flow_id,
                    step_key="leaf",
                    failed_node_id=failed_leaf,
                )
            )

            async def fence_is_waiting() -> bool:
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid = $2)",
                        blocker_xid,
                        fencer_pid,
                    )
                )

            await wait_for_condition(
                fence_is_waiting,
                description="the reactive fence waiting on the held barrier",
                timeout=10.0,
            )
            retry_task = asyncio.create_task(
                retry_workflow_node(
                    wf_pool,
                    schema=wf_schema,
                    flow_id=flow_id,
                    node_key="leaf",
                )
            )

            async def retry_finished_or_serialized() -> bool:
                if retry_task.done():
                    return True
                # A correct fence holds the failed row before fencing. The
                # retry then waits for that fence instead of committing into
                # its stale snapshot; the reverse order is also valid.
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid <> $2)",
                        fencer_xid,
                        fencer_pid,
                    )
                )

            await wait_for_condition(
                retry_finished_or_serialized,
                description="the retry either finishing before the fence or serializing behind it",
                timeout=10.0,
            )

            await blocker_tx.commit()
            blocker_committed = True
            await asyncio.wait_for(fence_task, timeout=10.0)
            await fence_tx.commit()
            fence_committed = True
            assert await asyncio.wait_for(retry_task, timeout=10.0) == 1
        finally:
            for task in (fence_task, retry_task):
                if task is not None and not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            if not blocker_committed:
                await blocker_tx.rollback()
            if not fence_committed:
                await fence_tx.rollback()

    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier", barrier


# ── settlement telemetry belongs to the committed transaction ────────────


@pytest.fixture
def barrier_metric_reader(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Per-test OTel isolation for the barrier-settlement counter."""
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    reader = InMemoryMetricReader()
    new_meter = MeterProvider(metric_readers=[reader]).get_meter(
        obs_mod.INSTRUMENTATION_NAME,
        otel_mod._version(),  # pyright: ignore[reportPrivateUsage]  # Why: the test mirrors the production fixture in tests/test_wf_chain_barrier_runtime.py.
    )
    monkeypatch.setattr(
        otel_mod,
        "_chain_barrier_settled",
        new_meter.create_counter("taskq.workflows.chain_barrier.settled"),
    )
    return reader


async def test_a_rolled_back_settle_does_not_report_a_settlement(
    barrier_metric_reader: Any,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """``_run_tx2`` is wrapped in ``_deadlock_retry`` and the sweep's pass is one
    transaction, so a settle CAN roll back. Its counter and log line belong to
    the caller's post-commit boundary: a rolled-back release must produce no
    operator-visible settlement."""
    import structlog

    from taskq.testing.otel import counter_data_points

    flow_id = JobId(new_uuid())
    await _insert(wf_conn, wf_schema, flow_id, "__flow__", "running", node_id=flow_id)
    await _insert(wf_conn, wf_schema, flow_id, "src", "succeeded")
    await _insert(wf_conn, wf_schema, flow_id, "leaf", "succeeded")
    await _insert(
        wf_conn,
        wf_schema,
        flow_id,
        "src.barrier",
        "pending",
        deps_pending=1,
        extra={
            "blocking_reason": "chain_barrier",
            "wf_barrier_source": "src",
            "wf_barrier_steps": ["leaf"],
        },
    )

    with structlog.testing.capture_logs() as logs:
        async with wf_pool.acquire() as conn, conn.transaction():
            settled = await release_ready_chain_barriers(conn, wf_sql, flow_id=flow_id)
            assert settled.released == 1, settled
            with pytest.raises(asyncpg.PostgresError):
                await conn.execute("SELECT 1/0")  # the pass dies before its COMMIT

    barrier = await _barrier(wf_conn, wf_schema, flow_id)
    counted = {
        (attributes["outcome"], attributes["seat"]): point.value
        for point in counter_data_points(
            barrier_metric_reader, "taskq.workflows.chain_barrier.settled"
        )
        for attributes in (point.attributes or {},)
    }
    logged = [entry for entry in logs if entry["event"] == "wf.chain_barrier_settled"]
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier", barrier
    assert counted == {}, (
        "a rolled-back release is still reported as a settlement: "
        f"counter={counted}, barrier still {barrier['metadata']}"
    )
    assert logged == [], f"a rolled-back release is still logged as a settlement: logs={logged}"
