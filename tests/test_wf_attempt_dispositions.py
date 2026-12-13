"""Real-Postgres proof of the shared claim-owned attempt transition.

This is the primitive's contract, not a fleet/adoption certification: a
retried row and its ledger outcome commit together; cancellation and a stale
writer never re-pend; exhaustion waits for the engine terminal; machinery
crash remains separate from a body failure.
"""

from __future__ import annotations

# ruff: noqa: S608  # Why: schema is the controlled fixture identifier; all values are parameter-bound.
import asyncio
import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import asyncpg
import pytest
import structlog

from taskq._ids import new_uuid
from taskq.backend._protocol import ConnLike, ErrorInfo, JobId
from taskq.workflows._types import NodeSpec
from taskq.workflows.api._attempt import AttemptClaim, repend_attempt
from taskq.workflows.api._runner_defer import WORKFLOW_CANCELLED_CLASS
from taskq.workflows.api._sql_runner import NODE_CLAIM_SQL_TEMPLATE, render_sql
from taskq.workflows.engine import finalize_node, insert_node
from tests._wf_fixtures import seed_flow

if TYPE_CHECKING:
    from taskq.workflows._sql import WorkflowSql


async def _claimed(
    conn: asyncpg.Connection, schema: str, wsql: WorkflowSql
) -> tuple[JobId, JobId, AttemptClaim]:
    flow_id = await seed_flow(conn, schema)
    node_id = await insert_node(
        conn,
        wsql,
        NodeSpec(
            step_key="work",
            actor="wf-node",
            queue="default",
            payload={},
            flow_id=flow_id,
        ),
    )
    worker = JobId(new_uuid())
    claimed = await conn.fetchrow(render_sql(NODE_CLAIM_SQL_TEMPLATE, schema), node_id, worker)
    assert claimed is not None
    claimed_attempt = int(claimed["attempt"])
    claimed_epoch = int(claimed["claim_epoch"])
    ledger = await conn.fetchrow(
        wsql.ledger_claim,
        new_uuid(),
        flow_id,
        node_id,
        "work",
        None,
        claimed_attempt,
        claimed_epoch,
    )
    assert ledger is not None and ledger["updated_at"] is not None
    claim = AttemptClaim(
        job_id=node_id,
        flow_id=flow_id,
        step_key="work",
        worker_id=worker,
        attempt=claimed_attempt,
        claim_epoch=claimed_epoch,
        ledger_id=JobId(ledger["id"]),
        ledger_claimed_at=ledger["updated_at"],
        map_index=None,
    )
    return flow_id, node_id, claim


async def _row_and_ledger(
    conn: asyncpg.Connection, schema: str, claim: AttemptClaim
) -> tuple[dict[str, Any], dict[str, Any]]:
    row = await conn.fetchrow(
        f"SELECT status::text AS status, locked_by_worker, lock_expires_at, "
        f'attempt, claim_epoch, metadata, error_class FROM "{schema}".jobs WHERE id = $1',
        claim.job_id,
    )
    ledger = await conn.fetchrow(
        f"SELECT status::text AS status, result, error_class, error_message, "
        f'updated_at FROM "{schema}".wf_step_ledger WHERE id = $1',
        claim.ledger_id,
    )
    assert row is not None and ledger is not None
    return dict(row), dict(ledger)


def _metadata(row: dict[str, Any]) -> dict[str, object]:
    raw = row["metadata"]
    if isinstance(raw, str):
        raw = json.loads(raw)
    assert isinstance(raw, dict)
    return raw


class _DispositionInterposedConn:
    """Delegate to a real connection with one explicit race/fault hook."""

    def __init__(
        self,
        inner: asyncpg.Connection,
        *,
        remint: tuple[WorkflowSql, AttemptClaim] | None = None,
        refuse_fence_sql: str | None = None,
    ) -> None:
        self._inner = inner
        self._remint = remint
        self._refuse_fence_sql = refuse_fence_sql
        self.reminted_at: object = None
        self.fence_refused = False

    async def fetchrow(self, query: str, *args: object) -> asyncpg.Record | None:
        record = await self._inner.fetchrow(query, *args)
        if record is not None and "verdict" in record and record["verdict"] == "repended":
            if self._remint is None:
                raise AssertionError("unexpected repended verdict in this interposition")
            from taskq.workflows.ledger import claim_step_ledger

            wsql, claim = self._remint
            latest = await claim_step_ledger(
                self._inner,
                wsql,
                flow_id=claim.flow_id,
                job_id=claim.job_id,
                step_key=claim.step_key,
                map_index=claim.map_index,
                attempt=claim.attempt,
                claim_epoch=claim.claim_epoch,
            )
            self.reminted_at = latest.claimed_at
        return record

    async def fetchval(self, query: str, *args: object) -> object:
        if query == self._refuse_fence_sql:
            self.fence_refused = True
            return None
        return await self._inner.fetchval(query, *args)


async def _assert_cancel_terminal_records(
    conn: asyncpg.Connection, schema: str, claim: AttemptClaim
) -> None:
    attempt = await conn.fetchrow(
        f'SELECT outcome, error_class FROM "{schema}".job_attempts '
        "WHERE job_id = $1 AND attempt = $2",
        claim.job_id,
        claim.attempt,
    )
    assert attempt is not None
    assert (attempt["outcome"], attempt["error_class"]) == (
        "cancelled",
        WORKFLOW_CANCELLED_CLASS,
    )
    event = await conn.fetchrow(
        f"SELECT detail FROM \"{schema}\".job_events WHERE job_id = $1 AND kind = 'state_change'",
        claim.job_id,
    )
    assert event is not None
    detail = event["detail"]
    if isinstance(detail, str):
        detail = json.loads(detail)
    assert isinstance(detail, dict)
    assert detail["to_state"] == "cancelled"


async def _claim_second_attempt(
    conn: asyncpg.Connection, schema: str, claim: AttemptClaim
) -> tuple[int, int]:
    """Wait for the database due instant; never weaken the claim fence.

    The retry row is explicitly scheduled 50 ms ahead. Immediate re-claim
    is the wrong fixture assumption; report the persisted row if that
    deliberate delay cannot be observed within a bounded allowance.
    """
    deadline = asyncio.get_running_loop().time() + 2.0
    while True:
        result = await conn.fetchrow(
            render_sql(NODE_CLAIM_SQL_TEMPLATE, schema), claim.job_id, claim.worker_id
        )
        if result is not None:
            # The claim's own granted pair — the retry's real epoch, never a
            # hardcoded zero.
            assert type(result["attempt"]) is int
            assert type(result["claim_epoch"]) is int
            return (int(result["attempt"]), int(result["claim_epoch"]))
        if asyncio.get_running_loop().time() >= deadline:
            state = await conn.fetchrow(
                f"SELECT status::text AS status, scheduled_at, locked_by_worker, "
                f'attempt, claim_epoch FROM "{schema}".jobs WHERE id = $1',
                claim.job_id,
            )
            pytest.fail(f"the scheduled retry never became claimable: {state!r}")
        await asyncio.sleep(0.01)


@pytest.mark.integration
async def test_body_retry_atomically_updates_row_and_current_ledger(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    async with wf_conn.transaction():
        outcome = await repend_attempt(
            wf_conn,
            wf_sql,
            claim=claim,
            error_class="SimulatedBodyError",
            error_message="first body failure",
            failures_before=0,
            max_attempts=3,
            retry_kind="transient",
            backoff_s=0.05,
        )
    assert outcome == "repended"
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert (row["status"], ledger["status"]) == ("scheduled", "failed")
    assert row["locked_by_worker"] is None and row["lock_expires_at"] is None
    assert ledger["error_class"] == "SimulatedBodyError"
    proof = _metadata(row)["wf_repend"]
    assert isinstance(proof, dict)
    first = proof.get("1")
    assert isinstance(first, dict) and first["backoff"] == 0.05

    # An actual second claim re-mints this worker's attempt. A different
    # logical attempt cannot accidentally overwrite the first ledger row.
    next_attempt, next_epoch = await _claim_second_attempt(wf_conn, wf_schema, claim)
    assert next_attempt == 2
    new_ledger = await wf_conn.fetchrow(
        wf_sql.ledger_claim,
        new_uuid(),
        flow_id,
        claim.job_id,
        "work",
        None,
        next_attempt,
        next_epoch,
    )
    assert new_ledger is not None and new_ledger["id"] != claim.ledger_id
    assert new_ledger["status"] == "running"
    ledger_count = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1', flow_id
    )
    assert ledger_count == 2


@pytest.mark.integration
async def test_awaited_same_attempt_keeps_its_claim_for_retry_and_terminal(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A lawful hold stamp is not a ledger re-mint or a fresh attempt."""
    from taskq.workflows.api._hitl import mark_awaited

    for exhausted in (False, True):
        flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
        assert claim.ledger_id is not None and claim.ledger_claimed_at is not None
        await mark_awaited(wf_conn, wf_schema, claim.ledger_id)
        _row, awaited = await _row_and_ledger(wf_conn, wf_schema, claim)
        assert awaited["status"] == "awaited"
        ledger_count = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1',
            flow_id,
        )
        assert ledger_count == 1

        async with wf_conn.transaction():
            outcome = await repend_attempt(
                wf_conn,
                wf_sql,
                claim=claim,
                error_class="BodyFailedAfterAwait",
                error_message="the current awaited body retains its claim",
                failures_before=0,
                max_attempts=1 if exhausted else 3,
                retry_kind="transient",
                backoff_s=0.05,
            )

        if not exhausted:
            assert outcome == "repended"
            row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
            assert (row["status"], ledger["status"]) == ("scheduled", "failed")
        else:
            assert outcome == "exhausted"
            row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
            assert (row["status"], ledger["status"]) == ("running", "awaited")
            final = await finalize_node(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                job_id=claim.job_id,
                step_key=claim.step_key,
                worker_id=claim.worker_id,
                attempt=claim.attempt,
                claim_epoch=claim.claim_epoch,
                outcome="failed",
                error_class="BodyFailedAfterAwait",
                error_message="the current awaited body retains its claim",
                capture_policy="none",
                redact=None,
                ledger_id=claim.ledger_id,
                ledger_claimed_at=claim.ledger_claimed_at,
            )
            assert final.applied
            row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
            assert (row["status"], ledger["status"]) == ("failed", "failed")
            attempt = await wf_conn.fetchrow(
                f'SELECT outcome, error_class FROM "{wf_schema}".job_attempts '
                "WHERE job_id = $1 AND attempt = $2",
                claim.job_id,
                claim.attempt,
            )
            assert attempt is not None
            assert (attempt["outcome"], attempt["error_class"]) == (
                "failed",
                "BodyFailedAfterAwait",
            )
            event = await wf_conn.fetchrow(
                f"SELECT detail->>'to_state' AS to_state FROM \"{wf_schema}\".job_events "
                "WHERE job_id = $1 AND kind = 'state_change'",
                claim.job_id,
            )
            assert event is not None and event["to_state"] == "failed"

        assert awaited["updated_at"] == claim.ledger_claimed_at
        ledger_count = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1',
            flow_id,
        )
        assert ledger_count == 1


@pytest.mark.integration
async def test_operator_cancel_outranks_an_ordinary_body_failure(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1',
        flow_id,
        "cancelled",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        claim.job_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    async with wf_conn.transaction():
        outcome = await repend_attempt(
            wf_conn,
            wf_sql,
            claim=claim,
            error_class="BodyRaisedAfterCancel",
            error_message="must be cancelled, not a body failure ladder",
            failures_before=2,
            max_attempts=2,
            retry_kind="permanent",
            backoff_s=0.05,
        )
    assert outcome == "cancel_fenced"
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert (row["status"], ledger["status"]) == ("cancelled", "cancelled")
    assert row["attempt"] == 1, "operator cancel does not create a fresh claim attempt"
    assert row["error_class"] == WORKFLOW_CANCELLED_CLASS
    assert ledger["error_class"] == WORKFLOW_CANCELLED_CLASS
    assert "cancel_phase" in _metadata(row)
    await _assert_cancel_terminal_records(wf_conn, wf_schema, claim)


@pytest.mark.integration
async def test_vanilla_cancel_column_outranks_the_retry_ladder(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    changed = await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1 WHERE id = $1',
        claim.job_id,
    )
    assert changed == "UPDATE 1"
    async with wf_conn.transaction():
        outcome = await repend_attempt(
            wf_conn,
            wf_sql,
            claim=claim,
            error_class="BodyFailedAfterVanillaCancel",
            error_message="the column carrier must win the failure budget",
            failures_before=2,
            max_attempts=2,
            retry_kind="permanent",
            backoff_s=0.05,
        )
    assert outcome == "cancel_fenced"
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert (row["status"], ledger["status"]) == ("cancelled", "cancelled")
    assert row["attempt"] == claim.attempt
    assert row["error_class"] == WORKFLOW_CANCELLED_CLASS
    await _assert_cancel_terminal_records(wf_conn, wf_schema, claim)


@pytest.mark.integration
async def test_stale_claim_fences_its_ledger_without_touching_the_winner(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET claim_epoch = claim_epoch + 1 WHERE id = $1',
        claim.job_id,
    )
    async with wf_conn.transaction():
        outcome = await repend_attempt(
            wf_conn,
            wf_sql,
            claim=claim,
            error_class="StaleWriter",
            error_message="old owner must not overwrite the newer epoch",
            failures_before=0,
            max_attempts=3,
            retry_kind="transient",
            backoff_s=0.05,
        )
    assert outcome == "stale"
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert row["status"] == "running" and row["claim_epoch"] == claim.claim_epoch + 1
    assert row["locked_by_worker"] == claim.worker_id
    assert ledger["status"] == "fenced"
    assert ledger["error_class"] == "StaleWorkflowClaim"
    assert "wf_repend" not in _metadata(row)


@pytest.mark.integration
async def test_a_stale_claim_after_ledger_remint_is_a_safe_noop(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_pool: asyncpg.Pool,
) -> None:
    from taskq.workflows._emit import EmitBackpressure, wake_emit_backpressure
    from taskq.workflows.api._runner_defer import defer_row_law
    from taskq.workflows.api._sql_runner import NODE_CLAIM_SQL_TEMPLATE, render_sql
    from taskq.workflows.ledger import claim_step_ledger

    flow_id, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    # THE REAL REMINT (the capacity park's own cycle): the park (the row's
    # own claimant) refunds the physical ordinal, the wake promotes, the
    # re-claim CAS grants the NEXT epoch, and the winner's claim records its
    # OWN ledger row beside the parked attempt's history.
    park_verdict = await defer_row_law(
        module_pg_pool,
        wf_sql,
        job_id=node_id,
        worker_id=claim.worker_id,
        attempt=claim.attempt,
        claim_epoch=claim.claim_epoch,
        disposition="emit_backpressure",
        delay=timedelta(0),
        signal_name="EmitBackpressure",
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
        backpressure=EmitBackpressure(page_width=1, bound=2, outstanding=1),
        source_logical_attempt=1,
        flow_id=flow_id,
    )
    assert park_verdict.verdict == "deferred", park_verdict
    woken = await wake_emit_backpressure(module_pg_pool, wf_sql, flow_id=flow_id)
    assert woken.promoted == 1, "the parked source must promote for the re-claim"
    reclaimed = await wf_conn.fetchrow(
        render_sql(NODE_CLAIM_SQL_TEMPLATE, wf_schema), node_id, new_uuid()
    )
    assert reclaimed is not None, "the promoted row is due for the winner's re-claim"
    assert (
        int(reclaimed["attempt"]) == claim.attempt
        and int(reclaimed["claim_epoch"]) == claim.claim_epoch + 1
    ), dict(reclaimed)
    winner_epoch = int(reclaimed["claim_epoch"])
    latest = await claim_step_ledger(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        job_id=node_id,
        step_key=claim.step_key,
        map_index=claim.map_index,
        attempt=int(reclaimed["attempt"]),
        claim_epoch=winner_epoch,
    )
    assert latest.ledger_id != claim.ledger_id, (
        "the re-mint records its OWN ledger row (the epoch arbiter's "
        "per-claim history) — the parked attempt's 'awaited' record is "
        "never overwritten by the resumed claim"
    )
    assert latest.claimed_at is not None
    async with wf_conn.transaction():
        outcome = await repend_attempt(
            wf_conn,
            wf_sql,
            claim=claim,
            error_class="OldAttempt",
            error_message="the old claim cannot re-pend a re-minted ledger",
            failures_before=0,
            max_attempts=3,
            retry_kind="transient",
            backoff_s=0.05,
        )
    assert outcome == "stale"
    # THE PER-CLAIM HISTORY IS THE RECORD: the stale writer's own arm fenced
    # ITS OWN history row (the parked attempt's 'awaited' record becomes the
    # attempt's 'fenced' receipt — the fenced-out law), and the winner's row
    # is the live 'running' claim at its own epoch+instant, untouched.
    ledger_rows = await wf_conn.fetch(
        f'SELECT attempt, claim_epoch, status, updated_at FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = $2 "
        "ORDER BY attempt, claim_epoch, created_at, id",
        flow_id,
        claim.step_key,
    )
    assert [(r["claim_epoch"], r["status"]) for r in ledger_rows] == [
        (claim.claim_epoch, "fenced"),
        (winner_epoch, "running"),
    ], [dict(r) for r in ledger_rows]
    assert ledger_rows[-1]["updated_at"] == latest.claimed_at
    # THE STALE WRITER'S SAFETY (the retained poison/fence cases): the stale
    # repend wrote NOTHING on the live row — the winner's claim stands, and
    # no repend record was stamped on a verdict that wrote nothing.
    job_row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, attempt::int AS attempt, "
        f'claim_epoch::bigint AS claim_epoch, metadata FROM "{wf_schema}".jobs '
        "WHERE id = $1",
        node_id,
    )
    assert job_row is not None
    assert job_row["status"] == "running", (
        f"the stale repend must leave the live winner's row untouched, got {dict(job_row)}"
    )
    assert (job_row["attempt"], job_row["claim_epoch"]) == (claim.attempt, winner_epoch), dict(
        job_row
    )
    assert "wf_repend" not in _metadata(job_row), (
        "a stale verdict must never stamp a repend record on the live row"
    )


@pytest.mark.integration
async def test_repended_ledger_remint_raises_and_rolls_back_everything(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    proxied = _DispositionInterposedConn(wf_conn, remint=(wf_sql, claim))
    with pytest.raises(RuntimeError, match="lost its own ledger claim"):
        async with wf_conn.transaction():
            await repend_attempt(
                cast("ConnLike", proxied),
                wf_sql,
                claim=claim,
                error_class="RaceBetweenVerdictAndLedger",
                error_message="the protected write must fail and roll back",
                failures_before=0,
                max_attempts=3,
                retry_kind="transient",
                backoff_s=0.05,
            )
    assert proxied.reminted_at is not None
    assert proxied.reminted_at != claim.ledger_claimed_at
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert row["status"] == "running"
    assert "wf_repend" not in _metadata(row)
    # PostgreSQL rolls back both the attempted repend and the interposed
    # same-transaction re-mint; the original claim instant is restored.
    assert ledger["status"] == "running"
    assert ledger["updated_at"] == claim.ledger_claimed_at


@pytest.mark.integration
async def test_live_current_claim_fence_refusal_stays_loud(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET claim_epoch = claim_epoch + 1 WHERE id = $1',
        claim.job_id,
    )
    proxied = _DispositionInterposedConn(
        wf_conn,
        refuse_fence_sql=wf_sql.ledger_fence_by_id,
    )
    with pytest.raises(RuntimeError, match="live current ledger claim"):
        async with wf_conn.transaction():
            await repend_attempt(
                cast("ConnLike", proxied),
                wf_sql,
                claim=claim,
                error_class="CurrentClaimFenceRefused",
                error_message="an impossible same-instant refusal stays loud",
                failures_before=0,
                max_attempts=3,
                retry_kind="transient",
                backoff_s=0.05,
            )
    assert proxied.fence_refused
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert row["status"] == "running" and row["claim_epoch"] == claim.claim_epoch + 1
    assert ledger["status"] == "running"
    assert ledger["updated_at"] == claim.ledger_claimed_at
    assert "wf_repend" not in _metadata(row)


@pytest.mark.integration
async def test_retention_deleted_ledger_is_an_observable_stale_noop(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    deleted = await wf_conn.execute(
        f'DELETE FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        claim.ledger_id,
    )
    assert deleted == "DELETE 1"
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET claim_epoch = claim_epoch + 1 WHERE id = $1',
        claim.job_id,
    )
    with structlog.testing.capture_logs() as logs:
        async with wf_conn.transaction():
            outcome = await repend_attempt(
                wf_conn,
                wf_sql,
                claim=claim,
                error_class="RetainedClaimDisappeared",
                error_message="retention removes only an already-stale record",
                failures_before=0,
                max_attempts=3,
                retry_kind="transient",
                backoff_s=0.05,
            )
    assert outcome == "stale"
    assert any(log["event"] == "workflow-attempt-stale-missing-ledger" for log in logs)
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, claim_epoch, metadata FROM "{wf_schema}".jobs '
        "WHERE id = $1",
        claim.job_id,
    )
    assert row is not None
    assert row["status"] == "running" and row["claim_epoch"] == claim.claim_epoch + 1
    assert "wf_repend" not in _metadata(dict(row))
    remaining = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        claim.ledger_id,
    )
    assert remaining == 0


@pytest.mark.integration
async def test_permanent_and_exhausted_wait_for_the_engine_terminal(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    for retry_kind in ("permanent", "transient"):
        _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
        async with wf_conn.transaction():
            outcome = await repend_attempt(
                wf_conn,
                wf_sql,
                claim=claim,
                error_class="RejectedInput",
                error_message="terminal policy failure",
                failures_before=0,
                max_attempts=1,
                retry_kind=retry_kind,
                backoff_s=0.05,
            )
        assert outcome == "exhausted"
        row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
        assert row["status"] == "running"
        assert ledger["status"] == "running", "no ledger terminal before terminal tx1"

        final = await finalize_node(
            wf_pool,
            wf_sql,
            flow_id=claim.flow_id,
            job_id=claim.job_id,
            step_key=claim.step_key,
            worker_id=claim.worker_id,
            attempt=claim.attempt,
            claim_epoch=claim.claim_epoch,
            outcome="failed",
            error_class="RejectedInput",
            error_message="terminal policy failure",
            capture_policy="none",
            redact=None,
            ledger_id=claim.ledger_id,
            ledger_claimed_at=claim.ledger_claimed_at,
        )
        assert final.applied
        row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
        assert (row["status"], ledger["status"]) == ("failed", "failed")


@pytest.mark.integration
async def test_machinery_crash_never_spends_the_body_failure_ladder(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    async with wf_conn.transaction():
        outcome = await repend_attempt(
            wf_conn,
            wf_sql,
            claim=claim,
            error_class="SimulatedTransportLoss",
            error_message="the runner machinery lost its connection",
            failures_before=99,
            max_attempts=1,
            retry_kind="non_retryable",
            backoff_s=0.05,
            machinery_crashed=True,
        )
    assert outcome == "repended"
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert (row["status"], ledger["status"]) == ("scheduled", "crashed")
    failed = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND status = 'failed'",
        claim.flow_id,
    )
    assert failed == 0


@pytest.mark.integration
async def test_disposition_requires_a_real_claim_identity(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    missing = AttemptClaim(
        job_id=claim.job_id,
        flow_id=claim.flow_id,
        step_key=claim.step_key,
        worker_id=claim.worker_id,
        attempt=claim.attempt,
        claim_epoch=claim.claim_epoch,
        ledger_id=None,
        ledger_claimed_at=None,
        map_index=None,
    )
    with pytest.raises(RuntimeError, match="claim-owned ledger id"):
        await repend_attempt(
            wf_conn,
            wf_sql,
            claim=missing,
            error_class="NeverWrite",
            error_message="missing ownership must fail before any write",
            failures_before=0,
            max_attempts=1,
            retry_kind="transient",
            backoff_s=0.05,
        )
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert (row["status"], ledger["status"]) == ("running", "running")


@pytest.mark.integration
async def test_fenced_awaited_ledger_has_no_running_terminal_residue(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    _flow_id, _node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".wf_step_ledger SET status = $2 WHERE id = $1',
        claim.ledger_id,
        "awaited",
    )
    fenced = await wf_conn.fetchval(
        wf_sql.ledger_fence_by_id,
        claim.ledger_id,
        "OldParkedClaim",
        claim.ledger_claimed_at,
    )
    assert fenced == claim.ledger_id
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        claim.ledger_id,
    )
    assert status == "fenced"


# ── the caller-held-page mark's episode exits ─────────────────────────


async def _stamp_caller_page_mark(conn: asyncpg.Connection, schema: str, job_id: JobId) -> None:
    """Stamp ``wf_caller_emit_hold`` as the caller-owned checkpoint writes it."""
    await conn.execute(
        f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        job_id,
        json.dumps({"wf_caller_emit_hold": True}),
    )


@pytest.mark.integration
async def test_attempt_repend_spends_the_caller_page_mark(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_sql: WorkflowSql
) -> None:
    """The ladder's re-pend ends the mark's claim, so it spends it."""
    _, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    await _stamp_caller_page_mark(wf_conn, wf_schema, node_id)

    async with wf_conn.transaction():
        outcome = await repend_attempt(
            wf_conn,
            wf_sql,
            claim=claim,
            error_class="SimulatedBodyError",
            error_message="first body failure",
            failures_before=0,
            max_attempts=3,
            retry_kind="transient",
            backoff_s=0.05,
        )

    assert outcome == "repended"
    row, _ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert row["status"] == "scheduled", row
    assert "wf_caller_emit_hold" not in _metadata(row), _metadata(row)


@pytest.mark.integration
@pytest.mark.parametrize("disposition", ["snooze", "emit_backpressure"])
async def test_deferral_spends_the_caller_page_mark(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_pool: asyncpg.Pool,
    disposition: str,
) -> None:
    """Both deferral arms (the signal snooze and the emit-backpressure park)
    close the claim's episode, so each spends the caller-held-page mark."""
    from taskq.constants import MIN_DEFERRAL_INTERVAL
    from taskq.workflows._emit import EmitBackpressure
    from taskq.workflows.api._runner_defer import defer_row_law

    _, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    await _stamp_caller_page_mark(wf_conn, wf_schema, node_id)
    park = disposition == "emit_backpressure"

    outcome = await defer_row_law(
        module_pg_pool,
        wf_sql,
        job_id=node_id,
        worker_id=claim.worker_id,
        attempt=claim.attempt,
        claim_epoch=claim.claim_epoch,
        disposition=disposition,  # type: ignore[arg-type]  # Why: the parametrized table's literal members.
        delay=timedelta(0) if park else MIN_DEFERRAL_INTERVAL,
        signal_name="EmitBackpressure" if park else "Snooze",
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
        backpressure=EmitBackpressure(page_width=1, bound=2, outstanding=1) if park else None,
        source_logical_attempt=1 if park else None,
        flow_id=claim.flow_id,
    )

    assert outcome.verdict == "deferred", outcome
    row, ledger = await _row_and_ledger(wf_conn, wf_schema, claim)
    assert row["status"] == "scheduled", row
    assert ledger["status"] == "awaited", ledger
    assert "wf_caller_emit_hold" not in _metadata(row), _metadata(row)


# ── failure persistence: the workflow's redact hook on the engine write ──


def _mask_tenant_acme(text: str) -> str:
    """A per-value hook over a canary word no built-in mask family matches, so
    a write that lost the hook carries the word verbatim."""
    return text.replace("tenant-acme", "[tenant]")


def _decode_jsonb(raw: object) -> object:
    return json.loads(raw) if isinstance(raw, str) else raw


@pytest.mark.integration
async def test_a_raising_redact_hook_settles_the_failed_node_with_the_placeholder(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A broken authoring hook must not crash the terminal write.

    The failure settles in place with the constant placeholder in the job row,
    the ledger terminal and the capture, and one anomaly names only the hook
    exception's class: the hook's own message could embed the very text it was
    asked to mask."""
    flow_id, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)

    def broken(text: str) -> str:
        raise RuntimeError(f"the hook could not mask {text}")

    with structlog.testing.capture_logs() as logs:
        final = await finalize_node(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            job_id=claim.job_id,
            step_key="work",
            worker_id=claim.worker_id,
            attempt=claim.attempt,
            claim_epoch=claim.claim_epoch,
            outcome="failed",
            error_class="BodyFailed",
            error_message="boom tenant-acme",
            capture_policy="errors-only",
            redact=broken,
            ledger_id=claim.ledger_id,
            ledger_claimed_at=claim.ledger_claimed_at,
        )

    assert final.applied and final.outcome == "failed"
    job = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert job is not None and job["status"] == "failed", dict(job or {})
    assert job["error_message"] == "[redacted: redaction hook failed]", job["error_message"]
    ledger = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message, capture FROM "{wf_schema}".wf_step_ledger '
        "WHERE id = $1",
        claim.ledger_id,
    )
    assert ledger is not None and ledger["status"] == "failed", dict(ledger or {})
    assert ledger["error_message"] == "[redacted: redaction hook failed]", ledger["error_message"]
    capture = _decode_jsonb(ledger["capture"])
    assert capture == {"error": "[redacted: redaction hook failed]"}, capture

    events = [entry for entry in logs if entry.get("event") == "workflow-redact-hook-failed"]
    assert len(events) == 1, logs
    assert events[0]["hook_error_class"] == "RuntimeError"
    assert events[0]["flow_id"] == str(flow_id)
    assert events[0]["step_key"] == "work"
    emitted = json.dumps(logs)
    assert "tenant-acme" not in emitted, emitted
    assert "the hook could not mask" not in emitted, emitted


@pytest.mark.integration
@pytest.mark.parametrize("bad_kind", ["none", "int", "coroutine"])
async def test_a_non_string_returning_redact_hook_settles_failed_node_cleanly(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
    bad_kind: str,
) -> None:
    """A hook returning None, an int, or an unawaited coroutine must not crash
    terminal persistence or leave the node wedged in reclaim."""
    import gc
    import warnings

    from taskq.workflows._capture import REDACT_HOOK_FAILED_TEXT

    flow_id, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)

    async def _async_return(text: str) -> str:
        return f"coro-{text}"

    def bad_hook(text: str) -> Any:
        if bad_kind == "none":
            return None
        if bad_kind == "int":
            return 777
        return _async_return(text)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with structlog.testing.capture_logs() as logs:
            final = await finalize_node(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                job_id=claim.job_id,
                step_key="work",
                worker_id=claim.worker_id,
                attempt=claim.attempt,
                claim_epoch=claim.claim_epoch,
                outcome="failed",
                error_class="BodyFailed",
                error_message="boom tenant-acme",
                capture_policy="errors-only",
                redact=bad_hook,
                ledger_id=claim.ledger_id,
                ledger_claimed_at=claim.ledger_claimed_at,
            )
        gc.collect()

    assert final.applied and final.outcome == "failed"
    job = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert job is not None and job["status"] == "failed", dict(job or {})
    assert job["error_message"] == REDACT_HOOK_FAILED_TEXT, job["error_message"]
    ledger = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message, capture FROM "{wf_schema}".wf_step_ledger '
        "WHERE id = $1",
        claim.ledger_id,
    )
    assert ledger is not None and ledger["status"] == "failed", dict(ledger or {})
    assert ledger["error_message"] == REDACT_HOOK_FAILED_TEXT, ledger["error_message"]
    assert _decode_jsonb(ledger["capture"]) == {"error": REDACT_HOOK_FAILED_TEXT}

    events = [entry for entry in logs if entry.get("event") == "workflow-redact-hook-failed"]
    assert len(events) == 1, logs
    assert events[0]["hook_error_class"] == "TypeError"
    assert events[0]["flow_id"] == str(flow_id)
    assert events[0]["step_key"] == "work"
    emitted = json.dumps(logs)
    assert "tenant-acme" not in emitted, emitted
    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert not runtime_warnings, [str(w.message) for w in runtime_warnings]


@pytest.mark.integration
async def test_finalize_node_failed_outcome_refuses_omitted_redact(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Failed finalizes must make an explicit redactor decision (pass a hook
    or explicit redact=None); non-failed outcomes may omit redact."""
    flow_id, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)

    with pytest.raises(TypeError, match="requires an explicit redact="):
        await finalize_node(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            job_id=claim.job_id,
            step_key="work",
            worker_id=claim.worker_id,
            attempt=claim.attempt,
            claim_epoch=claim.claim_epoch,
            outcome="failed",
            error_class="BodyFailed",
            error_message="boom tenant-acme",
            ledger_id=claim.ledger_id,
            ledger_claimed_at=claim.ledger_claimed_at,
        )

    # The refused call did not alter the running row, and non-failed outcomes
    # remain ergonomic without passing redact=.
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert status == "running"
    final = await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=claim.job_id,
        step_key="work",
        worker_id=claim.worker_id,
        attempt=claim.attempt,
        claim_epoch=claim.claim_epoch,
        outcome="succeeded",
        result={"value": "ok"},
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )
    assert final.applied and final.outcome == "succeeded"


@pytest.mark.integration
async def test_capture_policy_none_suppresses_only_the_capture_not_the_error_redaction(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """``capture_policy="none"`` is a capture-policy decision only: the
    persisted error text still passes the chain and the workflow's hook."""
    _, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)
    credential = "AKIAIOSFODNN7EXAMPLE"

    final = await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=claim.flow_id,
        job_id=claim.job_id,
        step_key="work",
        worker_id=claim.worker_id,
        attempt=claim.attempt,
        claim_epoch=claim.claim_epoch,
        outcome="failed",
        error_class="BodyFailed",
        error_message=f"boom tenant-acme key={credential}",
        capture_policy="none",
        redact=_mask_tenant_acme,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )

    assert final.applied and final.outcome == "failed"
    job = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert job is not None and job["status"] == "failed", dict(job or {})
    assert job["error_message"] is not None
    assert "boom [tenant]" in job["error_message"], job["error_message"]
    assert credential not in job["error_message"], job["error_message"]
    ledger = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message, capture FROM "{wf_schema}".wf_step_ledger '
        "WHERE id = $1",
        claim.ledger_id,
    )
    assert ledger is not None and ledger["status"] == "failed", dict(ledger or {})
    assert ledger["error_message"] == job["error_message"], ledger["error_message"]
    assert credential not in ledger["error_message"], ledger["error_message"]
    assert ledger["capture"] is None, ledger["capture"]


@pytest.mark.integration
async def test_failure_finalize_redacts_and_bounds_the_traceback_on_terminal_rows(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The optional traceback receives the same chain-then-hook treatment as
    the message on both terminal records that persist it. Its existing bound
    applies after the hook, so an expanding hook cannot grow the stored rows."""
    _, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)

    def redact_and_expand_traceback(text: str) -> str:
        masked = _mask_tenant_acme(text)
        if text.startswith("traceback"):
            return masked + "x" * ErrorInfo.ERROR_TRACEBACK_MAX_CHARS
        return masked

    final = await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=claim.flow_id,
        job_id=claim.job_id,
        step_key="work",
        worker_id=claim.worker_id,
        attempt=claim.attempt,
        claim_epoch=claim.claim_epoch,
        outcome="failed",
        error_class="BodyFailed",
        error_message="boom tenant-acme",
        error_traceback="traceback contains tenant-acme",
        redact=redact_and_expand_traceback,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )

    assert final.applied and final.outcome == "failed"
    job = await wf_conn.fetchrow(
        f'SELECT error_message, error_traceback FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert job is not None
    assert job["error_message"] == "boom [tenant]"
    assert isinstance(job["error_traceback"], str)
    assert len(job["error_traceback"]) == ErrorInfo.ERROR_TRACEBACK_MAX_CHARS
    assert job["error_traceback"].startswith("traceback contains [tenant]")
    attempt = await wf_conn.fetchrow(
        f'SELECT error_message, error_traceback FROM "{wf_schema}".job_attempts '
        "WHERE job_id = $1 AND attempt = $2",
        node_id,
        claim.attempt,
    )
    assert attempt is not None
    assert attempt["error_message"] == "boom [tenant]"
    assert attempt["error_traceback"] == job["error_traceback"]


@pytest.mark.integration
@pytest.mark.parametrize(
    ("outcome", "error_class", "error_message"),
    [
        ("succeeded", None, None),
        ("cancelled", WORKFLOW_CANCELLED_CLASS, "cancelled by an operator"),
    ],
)
async def test_success_and_cancel_finalizers_never_invoke_the_redact_hook(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
    outcome: str,
    error_class: str | None,
    error_message: str | None,
) -> None:
    """Only the failure finalizer redacts: a succeeded or cancelled terminal
    invokes no authoring hook and writes no capture."""
    _, _, claim = await _claimed(wf_conn, wf_schema, wf_sql)

    def must_not_run(text: str) -> str:
        raise AssertionError(f"a {outcome} finalizer invoked the redact hook")

    final = await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=claim.flow_id,
        job_id=claim.job_id,
        step_key="work",
        worker_id=claim.worker_id,
        attempt=claim.attempt,
        claim_epoch=claim.claim_epoch,
        outcome=outcome,  # type: ignore[arg-type]  # Why: the parametrized non-failure terminal members.
        error_class=error_class,
        error_message=error_message,
        redact=must_not_run,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )

    assert final.applied and final.outcome == outcome
    ledger = await wf_conn.fetchrow(
        f'SELECT status::text AS status, capture FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        claim.ledger_id,
    )
    assert ledger is not None and ledger["capture"] is None, dict(ledger or {})


@pytest.mark.integration
async def test_the_ladder_reclaim_write_redacts_the_machinery_error(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The ladder's reclaim write (a machinery fault escaped a finalize
    statement) carries the workflow's chain-then-hook redaction, so the
    crashed attempt's record holds no canary."""
    from taskq.workflows import FlowRunner, Promise, WorkflowApp, build, step

    flow_id, node_id, claim = await _claimed(wf_conn, wf_schema, wf_sql)

    async def body(ctx: Any) -> str:
        return "ok"

    app = WorkflowApp()

    @app.workflow("attempt_reclaim_redaction_flow", redact=_mask_tenant_acme)
    def _flow() -> Promise[object]:
        return build(step(body, key="work"))

    runner = FlowRunner(
        app.get("attempt_reclaim_redaction_flow"),
        wf_pool,
        wf_schema,
        worker_id=claim.worker_id,
    )
    await runner._reclaim_step(  # pyright: ignore[reportPrivateUsage]  # Why: the reclaim write is the unit under test; the real fault is injected at its call site by the runner's machinery boundary.
        flow_id,
        {"id": node_id, "step_key": "work", "map_index": None},
        claim.attempt,
        RuntimeError("transport tenant-acme failure"),
        claim_epoch=claim.claim_epoch,
        ledger_id=claim.ledger_id,
        ledger_claimed_at=claim.ledger_claimed_at,
    )

    ledger = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE id = $1",
        claim.ledger_id,
    )
    assert ledger is not None and ledger["status"] == "crashed", dict(ledger or {})
    assert "tenant-acme" not in ledger["error_message"], ledger["error_message"]
    assert "[tenant]" in ledger["error_message"], ledger["error_message"]
