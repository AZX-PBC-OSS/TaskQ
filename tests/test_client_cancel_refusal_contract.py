# ruff: noqa: S608  # Why: the only interpolation is the fixture-validated per-module schema identifier; every caller value is $N-bound.
"""The CLIENT door's half of the generic-cancel ownership partition.

``src/taskq/client/_jobs.py`` is the third door the generic cancel verbs are
reachable through, and this change documents its side of the partition on both
methods — ``JobsClient.cancel()`` ("A workflow graph node or ``__flow__`` root is
refused with ``WorkflowCancellationRequiredError`` … the refusal lands before any
write") and ``JobsClient.cancel_where()`` ("Workflow graph nodes and ``__flow__``
roots never match: they are skipped rather than cancelled … ``wf_after_terminal_effect``
leaf jobs, and vanilla jobs carrying a coincidental ``metadata.flow_id``, are
ordinary matches").

Until this file, both claims were prose only. The sibling doors each have their
own execution pin — the backend + CLI in
``tests/test_operator_generic_cancel_surfaces_pg.py``, the admin page and its
``POST`` in ``tests/web_admin/test_attack_cancel_refusal_truth.py`` — while the
client is exercised solely by ``tests/test_operator_cancel_contract_docs.py``,
which asserts the docstring text exists and never runs the door. A later edit
that wrapped ``write_cancel_request`` (a retry, a broader error translation) or
that dropped the exclusion from ``_cancel_where``'s two CTEs would downgrade a
documented refusal into a generic error or a silent bulk cancel with every gate
still green.

Both tests drive the shipped client over a real migrated schema, so the refusal
and the exclusion are the backend's own statements, not a double the test built.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID

import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobFilter
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.client._jobs import JobsClient
from taskq.exceptions import WorkflowCancellationRequiredError
from taskq.testing.settings import make_integration_settings

if TYPE_CHECKING:
    import asyncpg

    from taskq.testing.fixtures import ModulePgSchema
else:
    ModulePgSchema = object

pytestmark = pytest.mark.integration

_QUEUE = "client-cancel-partition"
"""A queue only these tests seed, so the bulk filter matches exactly these rows."""

_GRACE = timedelta(seconds=0)


class _BackendDeps:
    """Minimal pool/settings holder for ``PostgresBackend``'s cancel surface."""

    def __init__(self, settings: Any, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.dispatcher_pool = pool
        self.heartbeat_pool = pool


def _client(pool: asyncpg.Pool, dsn: str, schema: str) -> tuple[JobsClient, PostgresBackend]:
    settings = make_integration_settings(dsn, SCHEMA_NAME=schema)
    backend = PostgresBackend(
        deps=_BackendDeps(settings, pool),  # pyright: ignore[reportArgumentType]  # Why: satisfies the pool/settings surface the cancel statements read.
        clock=SystemClock(),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )
    return JobsClient(backend, settings=settings), backend


async def _insert(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    step_key: str | None,
    metadata: dict[str, Any],
    fairness_key: str | None,
) -> str:
    """One job row in the partition's queue.

    ``fairness_key`` is the cohort stamp ``jobs_wf_fairness_cohort_check``
    requires of a linked row: a row carrying ``metadata.flow_id`` must stamp the
    same value.
    """
    jid = str(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key) "
        "VALUES ($1, 'client-surface-actor', $2, '{}'::jsonb, $3, 3, 'transient', $4, $5::jsonb, $6)",
        UUID(jid),
        _QUEUE,
        status,
        step_key,
        json.dumps(metadata),
        fairness_key,
    )
    return jid


async def _row(conn: asyncpg.Connection, schema: str, job_id: str) -> asyncpg.Record:
    row = await conn.fetchrow(
        f"SELECT status::text AS status, cancel_phase, finished_at "
        f'FROM "{schema}".jobs WHERE id = $1',
        UUID(job_id),
    )
    assert row is not None, f"the seeded row {job_id} vanished from {schema}"
    return row


async def test_the_client_single_cancel_surfaces_the_backends_workflow_refusal(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``JobsClient.cancel()`` raises the typed refusal, names the run, and
    writes nothing.

    The documented contract is that a workflow graph node and a ``__flow__``
    root are refused *before* any write. A refusal that mutated the row, or one
    the client re-wrapped into a generic ``TaskQError``, would leave the
    operator's script reading either a half-cancelled node or a failure with no
    remedy named — and both shapes pass every other test in the estate.
    """
    schema = module_pg_schema.schema_name
    client, _backend = _client(wf_pool, module_pg_schema.pg_dsn, schema)
    run_id = str(new_uuid())
    node = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="source",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
    )
    bare_root = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="__flow__",
        metadata={},
        fairness_key=None,
    )

    with pytest.raises(WorkflowCancellationRequiredError) as node_exc:
        await client.cancel(UUID(node), "operator stop")
    assert node_exc.value.flow_id == run_id, (
        "the client's refusal must name the run the operator has to cancel, "
        f"got {node_exc.value.flow_id!r}"
    )
    assert "taskq flows cancel" in str(node_exc.value), str(node_exc.value)

    with pytest.raises(WorkflowCancellationRequiredError) as root_exc:
        await client.cancel(UUID(bare_root), "operator stop")
    assert bare_root in str(root_exc.value), (
        "a `__flow__` root owns itself: with no metadata link the refusal must "
        f"name the root's own id, produced {root_exc.value}"
    )

    for job_id, label in ((node, "node"), (bare_root, "root")):
        row = await _row(wf_conn, schema, job_id)
        assert row["status"] == "pending", f"the refused {label} row was mutated: {row}"
        assert row["cancel_phase"] == 0, row
        assert row["finished_at"] is None, row
        events = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
            UUID(job_id),
        )
        assert events == 0, f"a refused client cancel wrote {events} event row(s) for the {label}"


async def test_the_client_bulk_cancel_skips_workflow_rows_but_keeps_the_leaf_exemption(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``JobsClient.cancel_where()`` reports and touches only the generically
    cancellable rows.

    Four rows share the queue: a vanilla job, a workflow graph node, a
    ``__flow__`` root, and a ``wf_after_terminal_effect`` leaf that carries the
    flow link + step key the exclusion predicate looks for. The documented
    contract is that the node and the root are skipped while the vanilla row and
    the leaf are ordinary matches — the leaf's committed intent is a durable
    obligation a run cancel must not revoke, so excluding it would leak it out of
    the bulk verb with nothing naming it.
    """
    schema = module_pg_schema.schema_name
    client, _backend = _client(wf_pool, module_pg_schema.pg_dsn, schema)
    run_id = str(new_uuid())
    vanilla = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key=None,
        metadata={"flow_id": run_id},  # a coincidental link on a vanilla row
        fairness_key=run_id,
    )
    node = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="source",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
    )
    root = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="__flow__",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
    )
    leaf = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="after-effect",
        metadata={"flow_id": run_id, "wf_after_terminal_effect": True},
        fairness_key=run_id,
    )

    result = await client.cancel_where(JobFilter(queue=_QUEUE), "operator stop")

    touched = {str(job_id) for job_id in result.cancelled_ids}
    assert touched == {vanilla, leaf}, (
        "the bulk cancel must touch exactly the generically cancellable rows "
        f"(the vanilla job and the after-terminal-effect leaf); touched={sorted(touched)}"
    )
    assert result.cancelled_directly == 2, result
    assert result.cancel_requested == 0, result

    observed = {
        label: await _row(wf_conn, schema, job_id)
        for label, job_id in (("vanilla", vanilla), ("node", node), ("root", root), ("leaf", leaf))
    }
    assert observed["vanilla"]["status"] == "cancelled", observed["vanilla"]
    assert observed["leaf"]["status"] == "cancelled", observed["leaf"]
    assert observed["node"]["status"] == "pending", (
        "a workflow node must never match the bulk cancel — its terminal owns the "
        f"step ledger, the reservation and the completion wake-ups: {observed['node']}"
    )
    assert observed["root"]["status"] == "pending", observed["root"]
    for label in ("node", "root"):
        assert observed[label]["cancel_phase"] == 0, observed[label]
        events = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
            UUID(node if label == "node" else root),
        )
        assert events == 0, f"the skipped {label} row received {events} event row(s)"
