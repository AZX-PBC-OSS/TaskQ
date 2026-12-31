"""The cancelled-claim hand-off's boundary: the release fence and the carriers.

The partition is only total while a cancel-marked node stays ``running``: both
recovery owners read ``status = 'running'``. The pre-registration release
(``worker/run.py::_release_unstarted_claim_write``) is documented as a claimed
row's *only* writer (no registry entry exists, so the cancel ladder cannot see
it) and it relies on the release fences declining a cancel-marked row so its
``cancel_fallback`` can land the engine terminal.

The dual-carrier fence is what makes that hold for the rolling-deploy shape: a
row whose mark rides the metadata carrier alone — the shape the previous
writer produced (``f1c1544d4``'s "pre-column cancel record", pinned by
``test_wf_operator_cancel_channel.py::test_a_pre_column_cancel_record_reaches
_workflow_crash_recovery``) — must NO-OP the release exactly like the
column-carried shape, or the row leaves ``running`` for ``scheduled`` with
``cancel_phase`` reset, and neither recovery owner reads a non-running row.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import ErrorInfo, JobId
from taskq.backend._sweeps import sweep_expired_locks
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.exceptions import WorkerOwnershipMismatch
from taskq.testing.settings import make_integration_settings
from taskq.worker.deps import WorkerDeps
from taskq.worker.heartbeat import _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE
from taskq.worker.shutdown import drain_local_queue_to_pending
from taskq.workflows._sweep import reclaim_cancelled_claims
from taskq.workflows.engine import render_workflow_sql
from tests._wf_fixtures import seed_flow, seed_ledger_claim, seed_running_node

pytestmark = pytest.mark.integration

_GRACE = timedelta(seconds=0)


def _decode(raw: object) -> dict[str, Any]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict), raw
    return decoded


async def _row(conn: asyncpg.Connection, schema: str, node_id: JobId) -> asyncpg.Record:
    row = await conn.fetchrow(
        f"""SELECT status::text AS status, cancel_phase::int AS cancel_phase,
                   cancel_requested_at, locked_by_worker, attempt::int AS attempt,
                   claim_epoch::int AS claim_epoch, metadata
            FROM "{schema}".jobs WHERE id = $1""",
        node_id,
    )
    assert row is not None
    return row


async def _seed_claimed_node(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId, JobId, int, int]:
    """A run with one CLAIMED node (running, held, with its ledger claim).

    Returns ``(flow, node, holder, attempt, claim_epoch)``.
    """
    flow_id = await seed_flow(conn, schema)
    node_id = await seed_running_node(conn, schema, flow_id, step_key="run")
    row = await _row(conn, schema, node_id)
    holder = row["locked_by_worker"]
    assert holder is not None
    await seed_ledger_claim(
        conn,
        schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        attempt=int(row["attempt"]),
        epoch=int(row["claim_epoch"]),
    )
    return flow_id, node_id, JobId(holder), int(row["attempt"]), int(row["claim_epoch"])


async def _operator_cancel_legacy_shape(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, node_id: JobId
) -> None:
    """The previous writer's durable cancel: the root flip plus the METADATA
    page stamp only (the column carrier did not exist in that writer)."""
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $$cancelled$$, '
        "error_class = 'WorkflowCancelled', error_message = 'operator stop', "
        "finished_at = clock_timestamp() WHERE id = $1",
        flow_id,
    )
    await conn.execute(
        f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        node_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )


def _backend(pool: asyncpg.Pool, dsn: str, schema: str) -> PostgresBackend:
    """The production backend, over the module's pool — the release fence's
    real statement, not a re-spelled copy."""
    settings = make_integration_settings(dsn, SCHEMA_NAME=schema)
    deps = _BackendDeps(settings, pool)
    return PostgresBackend(
        deps=deps,  # pyright: ignore[reportArgumentType]  # Why: the double declares every field the release statement reads; mirrors test_admin_audit_trail.py's _TestBackendDeps.
        clock=SystemClock(),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )


class _BackendDeps:
    """The pool/settings fields ``PostgresBackend.mark_snoozed`` reads."""

    def __init__(self, settings: Any, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.dispatcher_pool = pool
        self.heartbeat_pool = pool


async def test_a_metadata_carried_cancel_survives_the_release_fence(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The legacy carrier must still NO-OP the release fence.

    ``mark_snoozed`` carrying the dual-carrier fence declines the row on
    EITHER cancel carrier, so a metadata-carried cancel is not laundered out
    of ``running`` — the only status either recovery owner reads. The row then
    stays inside the workflow arm's reach and that arm settles it through the
    engine's operator terminal; before the fence, the release succeeded and
    both owners answered zero forever.
    """
    flow_id, node_id, holder, attempt, claim_epoch = await _seed_claimed_node(wf_conn, wf_schema)
    await _operator_cancel_legacy_shape(wf_conn, wf_schema, flow_id, node_id)
    seeded = await _row(wf_conn, wf_schema, node_id)
    # The legacy shape: the metadata mark is present, the column never stamped.
    assert seeded["cancel_phase"] == 0 and seeded["cancel_requested_at"] is None
    assert _decode(seeded["metadata"])["cancel_phase"] == "cooperative"

    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)
    released = await backend.mark_snoozed(
        JobId(node_id),
        holder,
        timedelta(seconds=5),
        metadata_update={},
        attempt=attempt,
        claim_epoch=claim_epoch,
    )

    # The contract the release fence exists to keep: a cancel-marked row
    # NO-OPS the release, so ``cancel_callback`` / ``cancel_fallback`` — the
    # workflow engine's fenced terminal — is what settles it, and the row stays
    # ``running`` (the only status either owner reads) until the ladder elapses.
    assert released == "noop", released
    still_running = await _row(wf_conn, wf_schema, node_id)
    assert still_running["status"] == "running", dict(still_running)
    # The arm owns it from here: age the lease past the ladder (the same step
    # the column-carried control takes) and let it settle the row.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET lock_expires_at = clock_timestamp() - '
        "interval '2 days' WHERE id = $1",
        node_id,
    )

    # The two recovery owners, each given two passes (the leader's drain).
    generic_passes = [
        await sweep_expired_locks(wf_conn, _GRACE, _GRACE, schema=wf_schema),
        await sweep_expired_locks(wf_conn, _GRACE, _GRACE, schema=wf_schema),
    ]
    arm_passes = [
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=_GRACE,
            cleanup_grace=_GRACE,
        )
        for _ in range(2)
    ]
    final = await _row(wf_conn, wf_schema, node_id)

    assert final["status"] == "cancelled", (
        "a metadata-carried operator cancel was left unsettled: verdict "
        f"{released!r}, row {final['status']!r}, generic reclaim passes "
        f"{generic_passes}, cancelled-claim arm passes {arm_passes} — the "
        "operator's verdict is silently dropped and no owner will settle it"
    )


async def test_draining_a_metadata_carried_cancel_preserves_the_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """DRAINING must not re-pend a pre-column-cancelled, unstarted node.

    A queued claim has no active-registry entry, so the hand-back considers
    it. Moving its metadata-only cancel to ``pending`` would hide it from both
    recovery owners, which select only ``running`` claims.
    """
    _flow_id, node_id, holder, attempt, _claim_epoch = await _seed_claimed_node(wf_conn, wf_schema)
    await _operator_cancel_legacy_shape(wf_conn, wf_schema, _flow_id, node_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET started_at = clock_timestamp() WHERE id = $1',
        node_id,
    )
    deps = WorkerDeps(
        settings=make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema),
        dispatcher_pool=wf_pool,
        heartbeat_pool=wf_pool,
        worker_pool=wf_pool,
        notify_conn=None,
        leader_conn=None,
        workflow_execution_capable=True,
    )

    drained = await drain_local_queue_to_pending(deps, holder)

    after = await _row(wf_conn, wf_schema, node_id)
    assert drained == 0
    assert after["status"] == "running"
    assert int(after["attempt"]) == attempt


async def test_lost_claim_reconcile_disowns_without_refunding_a_metadata_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A lost legacy claim transfers ownership without losing its attempt identity.

    The heartbeat reconcile must return the row for its disowned set (stopping
    lease renewal) while preserving ``attempt`` and ``started_at`` for the
    engine's terminal and attempt ledger. Excluding it instead would renew the
    claim forever; refunding it would corrupt that terminal.
    """
    _flow_id, node_id, holder, attempt, _claim_epoch = await _seed_claimed_node(wf_conn, wf_schema)
    await _operator_cancel_legacy_shape(wf_conn, wf_schema, _flow_id, node_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET started_at = clock_timestamp() - interval '2 days', "
        "lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )

    disowned = await wf_conn.fetch(
        _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE.format(schema=wf_schema),
        holder,
        [],
        timedelta(seconds=1),
    )

    after = await _row(wf_conn, wf_schema, node_id)
    started_at = await wf_conn.fetchval(
        f'SELECT started_at FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert [row["id"] for row in disowned] == [node_id]
    assert int(after["attempt"]) == attempt
    assert started_at is not None
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=_GRACE,
            cleanup_grace=_GRACE,
        )
        == 1
    )


async def test_lost_claim_reconcile_keeps_vanilla_refund_semantics(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """A vanilla row with the same free-form metadata still gets the ordinary refund."""
    _flow_id, node_id, holder, attempt, _claim_epoch = await _seed_claimed_node(wf_conn, wf_schema)
    await _operator_cancel_legacy_shape(wf_conn, wf_schema, _flow_id, node_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET step_key = NULL, '
        "started_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )

    disowned = await wf_conn.fetch(
        _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE.format(schema=wf_schema),
        holder,
        [],
        timedelta(seconds=1),
    )

    after = await _row(wf_conn, wf_schema, node_id)
    started_at = await wf_conn.fetchval(
        f'SELECT started_at FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert [row["id"] for row in disowned] == [node_id]
    assert int(after["attempt"]) == attempt - 1
    assert started_at is None


async def test_the_column_carried_cancel_noops_the_release(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """Control: the shape this release was written for still works.

    A row marked on the column carrier (what ``cancel_workflow_run`` stamps
    today) no-ops the release, so ``cancel_fallback`` — the workflow engine's
    fenced terminal — is what settles it.
    """
    flow_id, node_id, holder, attempt, claim_epoch = await _seed_claimed_node(wf_conn, wf_schema)
    await _operator_cancel_legacy_shape(wf_conn, wf_schema, flow_id, node_id)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1, '
        "cancel_requested_at = clock_timestamp() WHERE id = $1",
        node_id,
    )

    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)
    released = await backend.mark_snoozed(
        JobId(node_id),
        holder,
        timedelta(seconds=5),
        metadata_update={},
        attempt=attempt,
        claim_epoch=claim_epoch,
    )
    assert released == "noop"
    still_running = await _row(wf_conn, wf_schema, node_id)
    assert still_running["status"] == "running"
    # And the workflow arm owns it from here (its lease is made reclaimable).
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET lock_expires_at = clock_timestamp() - '
        "interval '2 days' WHERE id = $1",
        node_id,
    )
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=_GRACE,
            cleanup_grace=_GRACE,
        )
        == 1
    )
    settled = await _row(wf_conn, wf_schema, node_id)
    assert settled["status"] == "cancelled"
    ledger = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND job_id = $2 AND step_key = 'run'",
        flow_id,
        node_id,
    )
    assert ledger == "cancelled"


async def test_a_metadata_carried_cancel_survives_the_shutdown_release(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The same fence on the shutdown seam (``mark_interrupted``).

    ``_release_flow_shutdown_claim`` relies on the same conjunct ("the
    operator's win"): a noop routes to the workflow-aware terminal, a success
    means the shutdown's release-and-resume is the disposition. A metadata
    carrier must decline it too, or the operator's verdict is released away
    instead of landed.
    """
    flow_id, node_id, holder, attempt, claim_epoch = await _seed_claimed_node(wf_conn, wf_schema)
    await _operator_cancel_legacy_shape(wf_conn, wf_schema, flow_id, node_id)

    backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)
    released = await backend.mark_interrupted(
        JobId(node_id),
        holder,
        attempt=attempt,
        claim_epoch=claim_epoch,
        hold=timedelta(0),
    )
    after = await _row(wf_conn, wf_schema, node_id)
    assert released == "noop", released
    assert after["status"] == "running", dict(after)
    # The arm owns it from here: age the lease past the ladder and let it land
    # the operator's terminal.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET lock_expires_at = clock_timestamp() - '
        "interval '2 days' WHERE id = $1",
        node_id,
    )
    generic_passes = [
        await sweep_expired_locks(wf_conn, _GRACE, _GRACE, schema=wf_schema) for _ in range(2)
    ]
    arm_passes = [
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=_GRACE,
            cleanup_grace=_GRACE,
        )
        for _ in range(2)
    ]
    final = await _row(wf_conn, wf_schema, node_id)

    assert final["status"] == "cancelled", (
        "a metadata-carried operator cancel was left unsettled by the shutdown "
        f"arm: verdict {released!r}, row {after['status']!r} -> "
        f"{final['status']!r}, generic reclaim passes {generic_passes}, "
        f"cancelled-claim arm passes {arm_passes} — the operator's verdict is "
        "silently dropped and no owner will settle the row"
    )


# ── The generic retry arms' dual-carrier fence ──────────────────────────
#
# The three generic retry writers (``mark_retry`` via
# ``mark_failed_or_retry``, ``mark_retry_after`` with either budget flag)
# reset ``cancel_phase``/``cancel_requested_at`` on their reschedule arms
# and stamp failure markers on their terminal arms, so a row carrying the
# pre-column metadata cancel carrier must be fenced out of every arm the
# same way ``mark_snoozed`` / ``mark_interrupted`` fence it: the carrier
# shape is the workflow engine's to terminalise, and laundering it strands
# the node outside both recovery owners.


_RETRY_ERROR_INFO = ErrorInfo(
    error_class="BoomError",
    error_message="boom",
    error_traceback=None,
)


async def _seed_metadata_cancelled_node(
    conn: asyncpg.Connection,
    schema: str,
    pool: asyncpg.Pool,
    pg_dsn: str,
) -> tuple[PostgresBackend, JobId, JobId, int, int]:
    """The claimed node carrying the previous writer's legacy cancel: the
    metadata page stamped, the column untouched. Returns ``(backend, node,
    holder, attempt, claim_epoch)``."""
    flow_id, node_id, holder, attempt, claim_epoch = await _seed_claimed_node(conn, schema)
    await _operator_cancel_legacy_shape(conn, schema, flow_id, node_id)
    # A real claim stamps started_at; the retry arms' attempt-row inserts read
    # it (the seed leaves it NULL, which would mask laundering behind a
    # NOT NULL violation instead of the observable reschedule).
    await conn.execute(
        f'UPDATE "{schema}".jobs SET started_at = clock_timestamp() WHERE id = $1',
        node_id,
    )
    seeded = await _row(conn, schema, node_id)
    assert seeded["cancel_phase"] == 0 and seeded["cancel_requested_at"] is None
    assert _decode(seeded["metadata"])["cancel_phase"] == "cooperative"
    return _backend(pool, pg_dsn, schema), node_id, holder, attempt, claim_epoch


async def _assert_carrier_left_running(
    conn: asyncpg.Connection, schema: str, node_id: JobId, context: str
) -> None:
    """The fenced outcome's row contract: still ``running`` (the only status
    either recovery owner reads), the column carrier untouched, the metadata
    carrier intact, and no attempt row recorded (a fenced-out write matches
    no arm, so it records nothing)."""
    row = await _row(conn, schema, node_id)
    assert row["status"] == "running", (
        f"{context}: the retry laundered the metadata carrier's cancel "
        f"instead of no-oping (row status {row['status']!r})"
    )
    assert row["cancel_phase"] == 0, f"{context}: the column carrier moved"
    assert _decode(row["metadata"])["cancel_phase"] == "cooperative", (
        f"{context}: the metadata carrier was rewritten"
    )
    attempts = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1', node_id
    )
    assert int(attempts) == 0, f"{context}: the fenced-out write recorded an attempt row"


class TestMarkRetryRefusesAMetadataCarriedCancel:
    """``mark_failed_or_retry``'s two arms (``mark_retry``'s ``retried`` and
    ``deadline_failed``) against the legacy carrier."""

    async def test_the_retried_arm_leaves_the_carrier_running(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
    ) -> None:
        backend, node_id, holder, attempt, claim_epoch = await _seed_metadata_cancelled_node(
            wf_conn, wf_schema, wf_pool, module_pg_schema.pg_dsn
        )

        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(
                node_id,
                holder,
                _RETRY_ERROR_INFO,
                timedelta(seconds=30),
                attempt=attempt,
                claim_epoch=claim_epoch,
            )

        await _assert_carrier_left_running(wf_conn, wf_schema, node_id, "the retried arm")

    async def test_the_deadline_arm_leaves_the_carrier_running(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
    ) -> None:
        backend, node_id, holder, attempt, claim_epoch = await _seed_metadata_cancelled_node(
            wf_conn, wf_schema, wf_pool, module_pg_schema.pg_dsn
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET schedule_to_close = clock_timestamp() - '
            "interval '1 hour' WHERE id = $1",
            node_id,
        )

        with pytest.raises(WorkerOwnershipMismatch):
            await backend.mark_failed_or_retry(
                node_id,
                holder,
                _RETRY_ERROR_INFO,
                timedelta(seconds=30),
                attempt=attempt,
                claim_epoch=claim_epoch,
            )

        await _assert_carrier_left_running(wf_conn, wf_schema, node_id, "the deadline arm")
        error_class = await wf_conn.fetchval(
            f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', node_id
        )
        assert error_class is None, (
            "the deadline arm stamped DeadlineExceeded on a metadata-carried "
            "cancel: the deadline hooks would fire on a cancel in flight"
        )


class TestMarkRetryAfterConsumeTrueRefusesAMetadataCarriedCancel:
    """``mark_retry_after(consume_budget=True)``'s three arms (``snoozed``,
    ``max_attempts_failed``, ``deadline_failed``) against the legacy carrier."""

    async def test_the_snoozed_arm_leaves_the_carrier_running(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
    ) -> None:
        backend, node_id, holder, attempt, claim_epoch = await _seed_metadata_cancelled_node(
            wf_conn, wf_schema, wf_pool, module_pg_schema.pg_dsn
        )

        verdict = await backend.mark_retry_after(
            node_id,
            holder,
            timedelta(seconds=10),
            consume_budget=True,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

        assert verdict == "noop", verdict
        await _assert_carrier_left_running(wf_conn, wf_schema, node_id, "the snoozed arm")

    async def test_the_max_attempts_arm_leaves_the_carrier_running(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
    ) -> None:
        backend, node_id, holder, _attempt, claim_epoch = await _seed_metadata_cancelled_node(
            wf_conn, wf_schema, wf_pool, module_pg_schema.pg_dsn
        )
        # Exhaust the budget: the max_attempts arm is the clean row's exit here.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET attempt = max_attempts WHERE id = $1', node_id
        )
        exhausted = await _row(wf_conn, wf_schema, node_id)

        verdict = await backend.mark_retry_after(
            node_id,
            holder,
            timedelta(seconds=10),
            consume_budget=True,
            attempt=int(exhausted["attempt"]),
            claim_epoch=claim_epoch,
        )

        assert verdict == "noop", verdict
        await _assert_carrier_left_running(wf_conn, wf_schema, node_id, "the max_attempts arm")

    async def test_the_deadline_arm_leaves_the_carrier_running(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
    ) -> None:
        backend, node_id, holder, attempt, claim_epoch = await _seed_metadata_cancelled_node(
            wf_conn, wf_schema, wf_pool, module_pg_schema.pg_dsn
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET schedule_to_close = clock_timestamp() - '
            "interval '1 hour' WHERE id = $1",
            node_id,
        )

        verdict = await backend.mark_retry_after(
            node_id,
            holder,
            timedelta(seconds=10),
            consume_budget=True,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

        assert verdict == "noop", verdict
        await _assert_carrier_left_running(wf_conn, wf_schema, node_id, "the deadline arm")
        error_class = await wf_conn.fetchval(
            f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', node_id
        )
        assert error_class is None, (
            "the deadline arm stamped DeadlineExceeded on a metadata-carried "
            "cancel: the deadline hooks would fire on a cancel in flight"
        )


class TestMarkRetryAfterConsumeFalseRefusesAMetadataCarriedCancel:
    """``mark_retry_after(consume_budget=False)``'s two arms (``snoozed``,
    ``deadline_failed``) against the legacy carrier."""

    async def test_the_snoozed_arm_leaves_the_carrier_running(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
    ) -> None:
        backend, node_id, holder, attempt, claim_epoch = await _seed_metadata_cancelled_node(
            wf_conn, wf_schema, wf_pool, module_pg_schema.pg_dsn
        )

        verdict = await backend.mark_retry_after(
            node_id,
            holder,
            timedelta(seconds=10),
            consume_budget=False,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

        assert verdict == "noop", verdict
        await _assert_carrier_left_running(wf_conn, wf_schema, node_id, "the snoozed arm")

    async def test_the_deadline_arm_leaves_the_carrier_running(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
    ) -> None:
        backend, node_id, holder, attempt, claim_epoch = await _seed_metadata_cancelled_node(
            wf_conn, wf_schema, wf_pool, module_pg_schema.pg_dsn
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET schedule_to_close = clock_timestamp() - '
            "interval '1 hour' WHERE id = $1",
            node_id,
        )

        verdict = await backend.mark_retry_after(
            node_id,
            holder,
            timedelta(seconds=10),
            consume_budget=False,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

        assert verdict == "noop", verdict
        await _assert_carrier_left_running(wf_conn, wf_schema, node_id, "the deadline arm")
        error_class = await wf_conn.fetchval(
            f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', node_id
        )
        assert error_class is None, (
            "the deadline arm stamped DeadlineExceeded on a metadata-carried "
            "cancel: the deadline hooks would fire on a cancel in flight"
        )


class TestTheRetryArmsStillRouteCleanRows:
    """The fence narrows nothing for the rows the templates always owned: a
    vanilla row with a coincidental flow link and cancel_phase metadata (no
    ``step_key``, so not a workflow NODE) and an uncancelled workflow node
    defer normally through all three writers."""

    @pytest.mark.parametrize(
        "write_name",
        ["mark_retry", "mark_retry_after_consume_true", "mark_retry_after_consume_false"],
    )
    async def test_vanilla_and_uncancelled_rows_defer_normally(
        self,
        wf_conn: asyncpg.Connection,
        wf_schema: str,
        wf_pool: asyncpg.Pool,
        module_pg_schema: Any,
        write_name: str,
    ) -> None:
        flow_id = await seed_flow(wf_conn, wf_schema)
        backend = _backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)
        for shape in ("vanilla", "live_node"):
            node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")
            if shape == "vanilla":
                # The coincidental public shape the fence must spare: a
                # free-form flow link and cancel_phase key on a row with no
                # step_key, so WORKFLOW_NODE_ROW_SQL does not claim it.
                await wf_conn.execute(
                    f'UPDATE "{wf_schema}".jobs SET step_key = NULL, '
                    "metadata = metadata || $2::jsonb WHERE id = $1",
                    node_id,
                    json.dumps({"cancel_phase": "cooperative"}),
                )
            row = await _row(wf_conn, wf_schema, node_id)
            holder, attempt, claim_epoch = (
                JobId(row["locked_by_worker"]),
                int(row["attempt"]),
                int(row["claim_epoch"]),
            )
            # A real claim stamps started_at; the retried arm's attempt-row
            # insert reads it, and the seed leaves it NULL.
            await wf_conn.execute(
                f'UPDATE "{wf_schema}".jobs SET started_at = clock_timestamp() WHERE id = $1',
                node_id,
            )

            if write_name == "mark_retry":
                landed = await backend.mark_failed_or_retry(
                    node_id,
                    holder,
                    _RETRY_ERROR_INFO,
                    timedelta(seconds=30),
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                )
                outcome = landed.status
            else:
                outcome = await backend.mark_retry_after(
                    node_id,
                    holder,
                    timedelta(seconds=10),
                    consume_budget=write_name == "mark_retry_after_consume_true",
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                )

            assert outcome == "scheduled", (
                f"{write_name} fenced a clean {shape} row (outcome {outcome!r}): "
                "the carrier guard must only refuse the metadata-cancelled node shape"
            )
