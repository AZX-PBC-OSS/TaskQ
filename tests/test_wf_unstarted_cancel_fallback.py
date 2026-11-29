"""The unstarted-claim cancel door's ``not_workflow`` fallback.

``worker/run.py::_cancel_fenced_unstarted_flow`` is the WORKFLOW dispatcher's
substitute for the generic unstarted-cancel writer
(``_consumer.py::_settle_unstarted_cancel``): ``_release_unstarted_row`` swaps
that writer out whenever its caller passes ``workflow_cancel=True``. The
pre-registration release arms are documented as the claimed row's *only*
writer — "No registry entry exists on this path, so the cancel ladder cannot
reach the row: the release write is its only writer."

The substitute asks the workflow seam, which answers one of three verdicts.
``fenced`` means the row IS a node but its terminal was not this call's to
write, so ``_release_unstarted_row`` answers ``"noop"`` (the row's own state is
the record). ``not_workflow`` means the row is not a workflow node at all, and
the release hands it back so its own generic ``mark_cancelled`` runs: a row
that looks like a workflow row to the dispatcher is exactly the row that must
not be left with no writer.

That distinction is load-bearing because a row CAN be both "released with
``workflow_cancel=True``" and "not a workflow node". The two predicates
disagree by construction:

* the dispatch intercept enters the flow door on ``metadata.flow_id`` alone
  (``run.py``'s ``if job.metadata.get("flow_id") is not None:``) — and every
  ``workflow_cancel=True`` caller sits inside that branch;
* the door's own node test is the stricter canonical predicate the recovery
  owners share, ``WORKFLOW_NODE_ROW_SQL``:
  ``metadata ? 'flow_id' AND step_key IS NOT NULL AND step_key <> '__flow__'``.

A vanilla job whose free-form ``metadata`` carries a ``flow_id`` key is
intercepted by the first and refused by the second, so its operator cancel
must fall through to the generic writer.

Both tests drive the REAL ``_release_unstarted_claim`` over the real
``PostgresBackend`` statements on a real PG schema, and differ only in the
``workflow_cancel=`` flag the caller passes — the flag the dispatch arms pass
for every row they enter on. The control proves the row shape is one the
generic writer settles; the other proves the workflow substitute restores that
writer instead of reporting a noop nothing wrote.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound.

from __future__ import annotations

from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.testing.settings import make_integration_settings
from taskq.worker.run import _release_unstarted_claim
from tests._stub_job_row import make_job
from tests._wf_fixtures import seed_flow, seed_running_node

pytestmark = pytest.mark.integration


class _BackendDeps:
    """Every field ``PostgresBackend``'s release statements read."""

    def __init__(self, settings: Any, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.dispatcher_pool = pool
        self.heartbeat_pool = pool


class _WorkerDeps:
    """The ``WorkerDeps`` surface ``_release_unstarted_claim`` reads."""

    def __init__(self, pool: asyncpg.Pool, schema: str) -> None:
        self.settings = make_integration_settings(_dsn_holder[0], SCHEMA_NAME=schema)
        self.dispatcher_pool = pool
        self.worker_pool = pool
        self.heartbeat_pool = pool
        self.redis_client = None
        self.progress_buffers: dict[Any, Any] = {}
        self.disowned_jobs: set[Any] = set()
        # The boot value a workflow-capable worker stamps: the state in which
        # the dispatch intercept hands rows to the flow door at all.
        self.workflow_execution_capable = True


#: The module pool's DSN, filled by the fixture (``asyncpg.Pool`` exposes no
#: public DSN accessor and the backend under test needs one to build settings).
_dsn_holder: list[str] = [""]


@pytest.fixture(autouse=True)
def _capture_dsn(module_pg_schema: Any) -> None:
    _dsn_holder[0] = module_pg_schema.pg_dsn


async def _row(conn: asyncpg.Connection, schema: str, row_id: JobId) -> asyncpg.Record:
    row = await conn.fetchrow(
        f"""SELECT status::text AS status, step_key, attempt::int AS attempt,
                   claim_epoch::int AS claim_epoch, locked_by_worker
            FROM "{schema}".jobs WHERE id = $1""",
        row_id,
    )
    assert row is not None
    return row


async def _seed_claimed_non_node(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId, int, int]:
    """A claimed, operator-cancelled, NON-NODE row with a ``flow_id`` stamp.

    The colliding shape: ``metadata.flow_id`` present (what the dispatch
    intercept enters on, and what the flow branch's release arms pass
    ``workflow_cancel=True`` for) with no workflow step identity (what the
    door's node test requires).
    """
    flow_id = await seed_flow(conn, schema)
    row_id = await seed_running_node(conn, schema, flow_id, step_key="run")
    await conn.execute(f'UPDATE "{schema}".jobs SET step_key = NULL WHERE id = $1', row_id)
    seeded = await _row(conn, schema, row_id)
    holder = seeded["locked_by_worker"]
    assert holder is not None
    # the attempt's own start instant: the terminal writes an job_attempts
    # row whose started_at is NOT NULL (seed_running_node leaves it unset).
    await conn.execute(
        f'UPDATE "{schema}".jobs SET cancel_phase = 1, started_at = clock_timestamp(), '
        "cancel_requested_at = clock_timestamp() WHERE id = $1",
        row_id,
    )
    return row_id, JobId(holder), int(seeded["attempt"]), int(seeded["claim_epoch"])


def _job(row_id: JobId, attempt: int, claim_epoch: int, flow_id: str) -> Any:
    job = make_job(job_id=row_id, actor="flow", attempt=attempt)
    # frozen dataclass: the claim identity the release's fence presents
    object.__setattr__(job, "claim_epoch", claim_epoch)
    object.__setattr__(job, "metadata", {"flow_id": flow_id})
    return job


def _backend(pool: asyncpg.Pool, schema: str) -> PostgresBackend:
    settings = make_integration_settings(_dsn_holder[0], SCHEMA_NAME=schema)
    return PostgresBackend(
        deps=_BackendDeps(settings, pool),  # pyright: ignore[reportArgumentType]  # Why: the double declares every field the release statements read; mirrors test_admin_audit_trail.py's _TestBackendDeps.
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )


async def _release(
    wf_pool: asyncpg.Pool, wf_schema: str, job: Any, holder: JobId, *, workflow_cancel: bool
) -> str | None:
    return await _release_unstarted_claim(
        _backend(wf_pool, wf_schema),
        job,
        holder,
        _WorkerDeps(wf_pool, wf_schema),
        event_prefix="dispatch-workflow-unresolvable",
        snooze_for=timedelta(seconds=10),
        metadata_update={"released_reason": "workflow-body-unresolvable"},
        workflow_cancel=workflow_cancel,
    )


async def test_the_generic_writer_terminalises_the_non_node_row(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """CONTROL: with the generic writer (``workflow_cancel=False``) the row
    terminalises ``cancelled``.

    Establishes that the row shape below is one the release arm's cancel
    fall-through settles, so the red test is about the substitute's verdict
    mapping — not about an impossible row.
    """
    row_id, holder, attempt, claim_epoch = await _seed_claimed_non_node(wf_conn, wf_schema)
    job = _job(row_id, attempt, claim_epoch, str(await _flow_of(wf_conn, wf_schema, row_id)))
    outcome = await _release(wf_pool, wf_schema, job, holder, workflow_cancel=False)
    after = await _row(wf_conn, wf_schema, row_id)
    assert (outcome, after["status"]) == ("cancelled", "cancelled"), (
        f"the control row was not terminalised: outcome {outcome!r}, row {after['status']!r}"
    )


async def test_the_workflow_substitute_restores_the_generic_writer(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The same row, the same call, ``workflow_cancel=True``: the seam's
    ``not_workflow`` verdict falls back to the generic writer, so the
    operator's cancel lands instead of vanishing."""
    row_id, holder, attempt, claim_epoch = await _seed_claimed_non_node(wf_conn, wf_schema)
    job = _job(row_id, attempt, claim_epoch, str(await _flow_of(wf_conn, wf_schema, row_id)))
    outcome = await _release(wf_pool, wf_schema, job, holder, workflow_cancel=True)
    after = await _row(wf_conn, wf_schema, row_id)
    assert (outcome, after["status"]) == ("cancelled", "cancelled"), (
        "the workflow-cancel substitute answered not_workflow (the door's node "
        "test) and wrote nothing, so the operator-cancelled row is left "
        f"{after['status']!r} under worker {after['locked_by_worker']} "
        f"(release outcome {outcome!r}); the generic unstarted-cancel writer it "
        "displaced is never restored, and this release arm is documented as the "
        "row's only writer"
    )


async def test_a_non_uuid_flow_id_still_restores_the_generic_writer(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Free-form metadata must not make the workflow probe cast before classification.

    Vanilla jobs may carry any JSON string under ``metadata.flow_id``. The
    dispatcher intercepts that key, but the row is not a workflow node without
    a step key, so its operator cancel still belongs to the generic writer.
    """
    row_id, holder, attempt, claim_epoch = await _seed_claimed_non_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
        "fairness_key = 'not-a-uuid' WHERE id = $1",
        row_id,
        '{"flow_id": "not-a-uuid"}',
    )
    job = _job(row_id, attempt, claim_epoch, "not-a-uuid")

    outcome = await _release(wf_pool, wf_schema, job, holder, workflow_cancel=True)

    after = await _row(wf_conn, wf_schema, row_id)
    assert (outcome, after["status"]) == ("cancelled", "cancelled")


async def _flow_of(conn: asyncpg.Connection, schema: str, row_id: JobId) -> Any:
    return await conn.fetchval(
        f"""SELECT metadata->>'flow_id' FROM "{schema}".jobs WHERE id = $1""", row_id
    )
