# ruff: noqa: S608  # Why: the schema interpolation is the fixture's validated per-module identifier; every value is $N-bound.
"""The nodeless-root reap belt must keep working in an estate whose vanilla
jobs carry a free-form ``metadata.flow_id`` cohort link.

``NODELESS_ROOT_REAP_SQL``'s node-population subquery reads
``(n.metadata->>'flow_id')::uuid = f.id`` with no value-shape guard: a vanilla
job's caller-set ``metadata.flow_id`` is free-form text (a legal shape this
change's ``WORKFLOW_NODE_ROW_SQL`` docstring names), so the cast is only total
because PostgreSQL pushes the subquery's cheaper ``step_key <> '__flow__'``
restriction down to the inner scan and never evaluates the cast for a vanilla
row. The belt is the only thing that reaps a nodeless flow root (the
maintenance rollup's INNER JOIN against the node rows can never develop one),
so if that cast ever did raise, the ORPHAN SURVIVES FOREVER behind a
per-tick warn.

The pin: one genuine orphan root plus one vanilla cohort-linked job, one pass,
the orphan reaped and the vault-like row untouched.
"""

from __future__ import annotations

import json

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows._sweep import NODELESS_ROOT_REAP_GRACE_S, reap_nodeless_roots
from taskq.workflows.engine import render_workflow_sql
from tests._wf_fixtures import seed_flow, seed_running_node

pytestmark = pytest.mark.integration


async def test_the_reap_belt_tolerates_a_vanilla_free_form_flow_link(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool
) -> None:
    """A vanilla cohort-linked job neither aborts the belt nor is reaped.

    Two rows make the contract observable in one pass: a nodeless root past
    the grace (the shape the belt exists for) and a vanilla job whose
    ``metadata.flow_id`` is a free-form cohort string (the shape the workflow
    partition must tolerate).
    """
    # The orphan: a root with no node rows, past the grace.
    orphan = await seed_flow(wf_conn, wf_schema, status="running")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET created_at = '
        f"clock_timestamp() - interval '{NODELESS_ROOT_REAP_GRACE_S * 2} seconds' "
        "WHERE id = $1",
        orphan,
    )
    # The control: a run the belt must never touch (it has a node row), so the
    # ``NOT EXISTS`` subquery is genuinely evaluated per candidate.
    healthy = await seed_flow(wf_conn, wf_schema)
    await seed_running_node(wf_conn, wf_schema, healthy, step_key="a")

    # The vanilla estate: NULL step_key, a caller's free-form cohort link. Its
    # fairness key is the link, which is what ``jobs_wf_fairness_cohort_check``
    # admits for a linked row.
    vanilla_id = JobId(new_uuid())
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, metadata, fairness_key) "
        "VALUES ($1, 'vanilla', 'default', '{}'::jsonb, 'pending', 3, "
        "'transient', NULL, $2::jsonb, $3)",
        vanilla_id,
        json.dumps({"flow_id": "user-cohort-1"}),
        "user-cohort-1",
    )

    reaped = await reap_nodeless_roots(module_pg_pool, render_workflow_sql(wf_schema), grace_s=0)

    assert reaped == 1, (
        "the belt did not reap exactly the nodeless root: a vanilla row carrying a "
        "free-form ``metadata.flow_id`` aborted the rule-out subquery's uuid cast, so "
        "the orphan (undevelopable by the maintenance rollup) survives forever"
    )
    statuses = await wf_conn.fetch(
        f'SELECT id, status::text AS status FROM "{wf_schema}".jobs WHERE id = ANY($1::uuid[])',
        [orphan, healthy, vanilla_id],
    )
    by_id = {row["id"]: row["status"] for row in statuses}
    assert by_id[orphan] == "failed", "the past-grace nodeless root was not reaped"
    assert by_id[healthy] == "running", "the belt touched a run that has node rows"
    assert by_id[vanilla_id] == "pending", (
        "the belt terminalised a vanilla job: the vanilla cohort link was read as a run membership"
    )

    # THE HAZARD THIS PIN GUARDS: the vanilla row's link is genuinely not
    # castable, so the belt's safety is a property of the subquery's cheaper
    # ``step_key`` restriction being evaluated first — never of the data.
    with pytest.raises(asyncpg.exceptions.InvalidTextRepresentationError):
        await wf_conn.fetchval(
            f"SELECT (metadata->>'flow_id')::uuid FROM \"{wf_schema}\".jobs WHERE id = $1",
            vanilla_id,
        )
