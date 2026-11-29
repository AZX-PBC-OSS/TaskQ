"""Hostile metadata must not abort unrelated workflow cancellation or loop recovery.

Vanilla jobs may legally carry a free-form ``metadata.flow_id`` fairness cohort
with NULL ``step_key``; workflow nodes carry a UUID run link and a non-root step
key. The real-PostgreSQL cases below keep that trust boundary on both owning
statements:

* ``CANCEL_NODES_SQL_TEMPLATE`` ignores unrelated vanilla rows and commits the
  requested run's root flip, operator record, audit row, and wake-up set;
* ``LOOP_BUDGET_SWEEP_SQL`` excludes vanilla loop lookalikes, tolerates malformed
  or out-of-domain counter values on genuine node rows, and keeps the time-budget
  wall independent of the iteration-cap read.

Clean-estate controls prove that the operator cancel and loop statement perform
their intended work without the hostile row.
"""

from __future__ import annotations

import json
from datetime import timedelta

# ruff: noqa: S608  # Why: the only interpolation is the fixture's schema identifier (validated upstream); every caller-controlled value is $N-bound.
import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId
from taskq.backend._records import _job_row_from_record
from taskq.workflows import _worker_execution as seam
from taskq.workflows.api._runner_exit import cancel_workflow_run
from taskq.workflows.api._sql_loop import LOOP_BUDGET_SWEEP_SQL, render_loop_sql
from taskq.workflows.api._sql_runner import (
    CLAIMABLE_NODES_SQL_TEMPLATE,
    TERMINAL_RESULT_SQL_TEMPLATE,
    render_sql,
)

pytestmark = pytest.mark.integration


async def _insert_row(
    conn: asyncpg.Connection,
    schema: str,
    job_id: object,
    *,
    step_key: str | None,
    metadata: dict[str, object],
    status: str = "running",
    worker_id: object | None = None,
) -> None:
    # `jobs_wf_fairness_cohort_check` (migration 01.00.37) demands a linked
    # row's fairness_key be its flow link, so every seeded row carries it.
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "scheduled_at, started_at, locked_by_worker, lock_expires_at, step_key, "
        "metadata, fairness_key"
        ") VALUES ("
        "$1, 'probe', 'default', '{}'::jsonb, $2::text::\"" + schema + '".job_status, '
        "0, 3, 'transient', now(), now(), $3, "
        "CASE WHEN $3::uuid IS NULL THEN NULL ELSE now() + interval '1 hour' END, "
        "$4, $5::jsonb, $6::text)",
        job_id,
        status,
        worker_id,
        step_key,
        json.dumps(metadata),
        metadata.get("flow_id"),
    )


async def _seed_run(
    conn: asyncpg.Connection, schema: str, *, poison_vanilla_row: bool
) -> tuple[object, object]:
    """One running run (root + one running node), plus — optionally — the
    unrelated vanilla row a caller can enqueue for itself."""
    root = new_uuid()
    node = new_uuid()
    worker_id = new_uuid()
    await _insert_row(
        conn, schema, root, step_key="__flow__", metadata={"workflow": "probe"}, worker_id=None
    )
    await _insert_row(
        conn,
        schema,
        node,
        step_key="n1",
        metadata={"flow_id": str(root), "workflow": "probe"},
        worker_id=worker_id,
    )
    if poison_vanilla_row:
        # A vanilla job: NULL step_key (so the partial expression index does
        # not cover it and the uncastable link inserts), a user flow_id that
        # is a fairness cohort rather than a run id.
        await _insert_row(
            conn,
            schema,
            new_uuid(),
            step_key=None,
            metadata={"flow_id": "cohort-a"},
            worker_id=new_uuid(),
        )
    return root, node


@pytest.mark.integration
async def test_dispatch_tolerates_a_vanilla_row_with_a_free_form_flow_id(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """A vanilla row must reach dispatch without its cohort reaching a UUID cast.

    ``step_key IS NULL`` is the ownership discriminator. The workflow root fence
    must not evaluate its run-link cast for that row, even when a capable
    worker's root-existence subquery is on the statement's workflow path.
    """
    await _insert_row(
        wf_conn,
        wf_schema,
        new_uuid(),
        step_key="__flow__",
        metadata={"workflow": "probe"},
    )
    vanilla_id = new_uuid()
    await _insert_row(
        wf_conn,
        wf_schema,
        vanilla_id,
        step_key=None,
        metadata={"flow_id": "cohort-a"},
        status="pending",
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".actor_config (actor, queue) VALUES ($1, $2)',
        "probe",
        "default",
    )
    worker_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".workers (id, hostname, pid, queues, metadata) '
        "VALUES ($1, 'hostile-cast-pin', 1, '{default}', $2::jsonb)",
        worker_id,
        json.dumps({"workflow_execution": True}),
    )

    claimed = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        limit_n=5,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=30),
    )

    assert [row["id"] for row in claimed] == [vanilla_id]
    assert claimed[0]["step_key"] is None


@pytest.mark.integration
async def test_the_direct_node_enumeration_ignores_a_vanilla_flow_id(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The direct driver's flow-scoped enumeration must not cast a cohort."""
    root, _node = await _seed_run(wf_conn, wf_schema, poison_vanilla_row=True)

    rows = await wf_conn.fetch(render_sql(CLAIMABLE_NODES_SQL_TEMPLATE, wf_schema), root)

    assert rows == []


@pytest.mark.integration
async def test_the_terminal_result_read_ignores_a_vanilla_flow_id(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The run result read must not cast an unrelated vanilla cohort."""
    root, _node = await _seed_run(wf_conn, wf_schema, poison_vanilla_row=True)

    row = await wf_conn.fetchrow(render_sql(TERMINAL_RESULT_SQL_TEMPLATE, wf_schema), "n1", root)

    assert row is not None
    assert row["run_status"] == "running"


@pytest.mark.integration
async def test_the_execution_door_classifies_a_vanilla_flow_id_before_casting(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The execution door must refuse a non-node, not fail on its free text.

    The dispatcher intercepts on the presence of ``metadata.flow_id``. A vanilla
    row with no step key therefore reaches this door, which must answer with its
    typed unresolvable-row refusal rather than a driver UUID-cast error.
    """
    await _insert_row(
        wf_conn,
        wf_schema,
        new_uuid(),
        step_key="__flow__",
        metadata={"workflow": "probe"},
    )
    vanilla_id = new_uuid()
    await _insert_row(
        wf_conn,
        wf_schema,
        vanilla_id,
        step_key=None,
        metadata={"flow_id": "cohort-a"},
        worker_id=new_uuid(),
    )
    record = await wf_conn.fetchrow(f'SELECT * FROM "{wf_schema}".jobs WHERE id = $1', vanilla_id)
    assert record is not None

    with pytest.raises(seam.WorkflowBodyUnresolvableError, match="carries no step_key"):
        await seam.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(new_uuid()),
            job=_job_row_from_record(record),
        )


@pytest.mark.integration
async def test_the_operator_cancel_lands_on_a_clean_estate(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The control: the same run cancels cleanly when no unrelated row carries
    a free-form flow link. Without this the probe below would pass against a
    cancel that never worked."""
    root, _node = await _seed_run(wf_conn, wf_schema, poison_vanilla_row=False)

    stopped = await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=JobId(root), reason="operator asked"
    )

    assert stopped >= 1
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', root)
        == "cancelled"
    )


@pytest.mark.integration
async def test_the_operator_cancel_survives_a_vanilla_row_with_a_free_form_flow_id(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """One unrelated vanilla row's ``metadata.flow_id`` must not abort the
    operator's cancel of a different run.

    The row is a legal enqueue (``jobs.enqueue(actor, fairness_key="cohort-a",
    metadata={"flow_id": "cohort-a"})`` — a fair-share cohort, not a run link; the
    fairness key is what the cohort check ties to the link, and it is a caller
    parameter). It is not this cancel's business, and the cancel must be
    strong enough to ignore it.
    """
    root, _node = await _seed_run(wf_conn, wf_schema, poison_vanilla_row=True)

    stopped = 0
    raised: BaseException | None = None
    try:
        stopped = await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=JobId(root), reason="operator asked"
        )
    except Exception as exc:  # Why: the probe's subject is that ANY failure here is the defect.
        raised = exc

    if raised is not None:
        # The failure mode, stated in full: the poisoned cast aborts the
        # transaction whose FIRST statement was the root flip, so the operator's
        # cancel leaves no trace at all — no flip, no record, no audit row.
        root_status = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', root
        )
        record = await wf_conn.fetchval(
            f"SELECT metadata->'wf_cancel' FROM \"{wf_schema}\".jobs WHERE id = $1", root
        )
        pytest.fail(
            "the operator's cancel of an unrelated run was aborted by a vanilla "
            "row carrying a free-form metadata.flow_id: "
            f"{type(raised).__name__}: {raised}; the root is still {root_status!r} "
            f"and its operator record is {record!r} (the whole transaction, "
            "including the root flip and the audit row, rolled back)"
        )

    assert stopped >= 1
    assert (
        await wf_conn.fetchval(f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', root)
        == "cancelled"
    ), "the root flip did not commit"


# ── The same hazard on the loop-budget wall's shared sweep path ────────


async def _insert_cap_poison(conn: asyncpg.Connection, schema: str, *, flow_link: str) -> None:
    """A running, lock-lapsed job whose own metadata claims to be a loop node.

    Every key here is caller-settable at ``jobs.enqueue(metadata=...)`` — the
    enqueue API validates *shape* (a ``str``-keyed JSON object), never which
    keys a caller may use. The wall ladder's iteration-cap leg is satisfied
    with ``iteration = max_iterations = 0`` and a lapsed lease, which a running
    job reaches on its own whenever its worker dies.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "scheduled_at, started_at, locked_by_worker, lock_expires_at, step_key, metadata, "
        "fairness_key"
        ") VALUES ("
        "$1, 'probe', 'default', '{}'::jsonb, 'running', 0, 3, 'transient', "
        "now(), now(), $2, now() - interval '1 hour', NULL, $3::jsonb, $4::text)",
        new_uuid(),
        new_uuid(),
        json.dumps(
            {
                "kind": "loop",
                "flow_id": flow_link,
                "iteration": 0,
                "max_iterations": 0,
            }
        ),
        # `jobs_wf_fairness_cohort_check` (migration 01.00.37) demands a linked
        # row's fairness_key be its flow link.
        flow_link,
    )


@pytest.mark.integration
async def test_the_loop_budget_wall_runs_on_a_clean_estate(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The control: the wall statement executes and finds nothing to fail."""
    assert await wf_conn.fetch(render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema), 100) == []


@pytest.mark.integration
async def test_the_loop_budget_wall_survives_a_caller_set_loop_marking(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """One enqueue's ``metadata`` must not wedge the whole loop-budget arm.

    The wall is the only enforcer of every loop's budget and iteration cap, so
    a statement that raises on one row stops enforcing them fleet-wide — on
    every pass, for as long as the row stays ``running`` (which is exactly the
    lock-lapsed state the reclaim sweep keeps re-dispatching).
    """
    await _insert_cap_poison(wf_conn, wf_schema, flow_link="cohort-a")

    try:
        loops = await wf_conn.fetch(render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema), 100)
    except asyncpg.PostgresError as exc:
        pytest.fail(
            "the loop-budget wall (the only enforcer of every loop's budget and "
            "iteration cap) is aborted by one caller's metadata: "
            f"{type(exc).__name__}: {exc}"
        )

    assert loops == [], f"a non-loop row was selected as a loop candidate: {loops!r}"


@pytest.mark.integration
async def test_the_loop_budget_wall_survives_a_caller_set_loop_counter(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The same wall's ``iteration``/``max_iterations`` casts.

    Both counters are caller-settable text the arm casts to ``int``. A
    non-numeric value must read as "no cap" (the shape an absent counter
    already has), never abort the pass that enforces every loop's budget.
    """
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "scheduled_at, started_at, locked_by_worker, lock_expires_at, step_key, metadata, "
        "fairness_key"
        ") VALUES ($1, 'probe', 'default', '{}'::jsonb, 'running', 0, 3, 'transient', "
        "now(), now(), $2, now() - interval '1 hour', NULL, $3::jsonb, $4::text)",
        new_uuid(),
        new_uuid(),
        json.dumps(
            {"kind": "loop", "flow_id": "cohort-b", "iteration": "nope", "max_iterations": 0}
        ),
        "cohort-b",
    )

    loops = await wf_conn.fetch(render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema), 100)

    assert loops == [], f"a non-loop row was selected as a loop candidate: {loops!r}"


@pytest.mark.integration
async def test_the_loop_budget_wall_survives_an_int32_overflowing_loop_cap(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """A syntactically numeric cap can still exceed PostgreSQL's ``int`` domain.

    ``loop(max_iterations=...)`` accepts a Python integer without an int32
    ceiling, and JSONB preserves the value. At iteration zero this loop is not
    cap-exhausted; the wall must ignore the out-of-domain cap rather than abort
    every loop's budget enforcement with ``NumericValueOutOfRange``.
    """
    await _insert_row(
        wf_conn,
        wf_schema,
        new_uuid(),
        step_key="counter",
        metadata={
            "kind": "loop",
            "flow_id": str(new_uuid()),
            "iteration": 0,
            "max_iterations": 2**31,
        },
    )

    loops = await wf_conn.fetch(render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema), 100)

    assert loops == [], f"iteration zero exhausted a cap of 2**31: {loops!r}"

    # The cap's domain refusal is not an exemption from the independent time
    # wall: once the budget expires, the row is still a budget candidate.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET budget_deadline = clock_timestamp() - interval '1 second' "
        "WHERE step_key = 'counter'"
    )
    loops = await wf_conn.fetch(render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema), 100)
    assert len(loops) == 1
    assert loops[0]["iteration"] == 0
    assert loops[0]["max_iterations"] is None
