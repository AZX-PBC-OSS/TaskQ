"""The cancel-ownership partition: one recovery owner per row shape.

A cancel-marked row must have exactly one recovery owner. ``WORKFLOW_NODE_ROW_SQL``
hands cancel-marked workflow NODES to ``workflows/_sweep.reclaim_cancelled_claims``
and leaves every vanilla shape with its generic owner. This module executes each
owner's real statement/function against a real Postgres, one row per
(shape, owner) pair, and records whether that owner acted — so a shape admitted
by two owners (double-settled) or by none (stranded) fails here rather than in
production.
"""

# ruff: noqa: S608  # Why: the schema identifier is the fixture-validated schema name; every caller value is $-bound.

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Protocol

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.backend._sql import (
    CANCEL_ESCALATION_SQL,
    POLL_CANCEL_FLAGS_SQL,
)
from taskq.backend._sweeps import sweep_expired_locks
from taskq.testing.settings import make_integration_settings
from taskq.worker._leader_sweeps import (
    _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: the test executes the shipped statement.
)
from taskq.worker.deps import WorkerDeps
from taskq.worker.heartbeat import (
    _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: the test executes the shipped statement.
    _SELECT_RUNNING_JOBS_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: the test executes the shipped statement.
)
from taskq.worker.shutdown import drain_local_queue_to_pending
from taskq.workflows._sweep import reclaim_cancelled_claims
from taskq.workflows.engine import render_workflow_sql
from tests._wf_fixtures import seed_flow, seed_ledger_claim, seed_running_node

pytestmark = pytest.mark.integration

_GRACE = timedelta(seconds=0)
_PAST_LADDER = "past_ladder"
_WITHIN_LADDER = "within_ladder"
_VALID_LEASE = "valid"
_MARK: dict[str, object] = {"cancel_phase": "cooperative"}


@dataclass(frozen=True)
class Shape:
    """One ``jobs`` row shape and the owners expected to act on it."""

    name: str
    step_key: str | None
    cancel_phase: int
    lease: str
    metadata_mark: bool = False
    heartbeat_timeout: timedelta | None = None
    heartbeat_age: timedelta | None = None
    #: seed a wf_step_ledger claim for the row (node shapes only)
    ledger: bool = False
    #: the expected owner set — every owner not listed must decline
    owners: frozenset[str] = field(default_factory=frozenset)


def _shape(*, ledger: bool = False, **kwargs: Any) -> tuple[str, Shape]:
    shape = Shape(ledger=ledger, **kwargs)
    return shape.name, shape


#: step_key = None -> a VANILLA row (no enqueue path writes step_key on one).
#: step_key = '__flow__' -> the run root. 'n' / 'n.iter1' -> workflow nodes.
_SHAPES: dict[str, Shape] = dict(
    [
        _shape(
            name="vanilla_clean",
            step_key=None,
            cancel_phase=0,
            lease=_PAST_LADDER,
            owners=frozenset({"sweep1", "isolate", "reconcile", "drain", "gauge"}),
        ),
        _shape(
            name="vanilla_flowlike_meta_mark",
            step_key=None,
            cancel_phase=0,
            lease=_PAST_LADDER,
            metadata_mark=True,
            owners=frozenset({"sweep1", "isolate", "reconcile", "drain", "gauge"}),
        ),
        _shape(
            name="vanilla_column_mark",
            step_key=None,
            cancel_phase=1,
            lease=_PAST_LADDER,
            owners=frozenset({"sweep1", "isolate", "poll", "escalation", "gauge"}),
        ),
        _shape(
            name="vanilla_heartbeat_silent_column_mark",
            step_key=None,
            cancel_phase=1,
            lease=_VALID_LEASE,
            heartbeat_timeout=timedelta(seconds=10),
            heartbeat_age=timedelta(days=2),
            owners=frozenset({"sweep1", "isolate", "poll", "escalation"}),
        ),
        _shape(
            name="node_clean",
            step_key="n",
            cancel_phase=0,
            lease=_PAST_LADDER,
            ledger=True,
            owners=frozenset({"sweep1", "isolate", "reconcile", "drain", "gauge"}),
        ),
        _shape(
            name="node_meta_mark",
            step_key="n",
            cancel_phase=0,
            lease=_PAST_LADDER,
            metadata_mark=True,
            ledger=True,
            owners=frozenset({"reconcile", "arm", "poll", "escalation", "gauge"}),
        ),
        _shape(
            name="node_column_mark",
            step_key="n",
            cancel_phase=1,
            lease=_PAST_LADDER,
            ledger=True,
            owners=frozenset({"arm", "poll", "escalation", "gauge"}),
        ),
        _shape(
            name="node_both_marks",
            step_key="n",
            cancel_phase=2,
            lease=_PAST_LADDER,
            metadata_mark=True,
            ledger=True,
            # already forced: the poll still reports it, escalation has nothing to adopt
            owners=frozenset({"arm", "poll", "gauge"}),
        ),
        _shape(
            name="node_iter_meta_mark",
            step_key="n.iter1",
            cancel_phase=0,
            lease=_PAST_LADDER,
            metadata_mark=True,
            ledger=True,
            owners=frozenset({"reconcile", "arm", "poll", "escalation", "gauge"}),
        ),
        # The root marker is matched EXACTLY (``step_key <> '__flow__'``), so a
        # user step merely PREFIXED with it is an ordinary node.
        _shape(
            name="node_flow_prefixed_key",
            step_key="__flow__.setup",
            cancel_phase=0,
            lease=_PAST_LADDER,
            metadata_mark=True,
            ledger=True,
            owners=frozenset({"reconcile", "arm", "poll", "escalation", "gauge"}),
        ),
        _shape(
            name="node_meta_mark_heartbeat_silent",
            step_key="n",
            cancel_phase=0,
            lease=_VALID_LEASE,
            metadata_mark=True,
            heartbeat_timeout=timedelta(seconds=10),
            heartbeat_age=timedelta(days=2),
            ledger=True,
            # reconcile disowns it (the identity-preserving transfer), the arm settles it
            owners=frozenset({"reconcile", "arm", "poll", "escalation"}),
        ),
        _shape(
            name="root_meta_mark",
            step_key="__flow__",
            cancel_phase=0,
            lease=_PAST_LADDER,
            metadata_mark=True,
            owners=frozenset({"sweep1", "isolate", "reconcile", "drain", "gauge"}),
        ),
        # Inside the grace ladder: both recovery owners decline. The next test
        # proves the window is bounded (the arm takes it once the ladder elapses).
        _shape(
            name="node_meta_mark_within_ladder",
            step_key="n",
            cancel_phase=0,
            lease=_WITHIN_LADDER,
            metadata_mark=True,
            ledger=True,
            # inside the ladder: the reconcile still disowns (identity preserved);
            # no owner SETTLES it yet
            owners=frozenset({"reconcile", "poll", "escalation"}),
        ),
    ]
)


async def _seed(conn: asyncpg.Connection, schema: str, shape: Shape) -> tuple[JobId, JobId, JobId]:
    """Seed one running row of *shape*; returns ``(root, node, holder)``."""
    root = await seed_flow(conn, schema)
    node = await seed_running_node(conn, schema, root, step_key=str(shape.step_key or "n"))
    if shape.step_key is None or shape.step_key == "__flow__":
        await conn.execute(
            f'UPDATE "{schema}".jobs SET step_key = $2, metadata = $3::jsonb WHERE id = $1',
            node,
            shape.step_key,
            json.dumps(
                {
                    **({"flow_id": str(root)} if shape.step_key else {}),
                    **(_MARK if shape.metadata_mark else {}),
                }
            ),
        )
    metadata: dict[str, object] = {"flow_id": str(root)}
    if shape.metadata_mark:
        metadata.update(_MARK)
    lease_sql = {
        _PAST_LADDER: "clock_timestamp() - interval '1 day'",
        _WITHIN_LADDER: "clock_timestamp() - interval '1 second'",
        _VALID_LEASE: "clock_timestamp() + interval '90 seconds'",
    }[shape.lease]
    await conn.execute(
        (
            f'UPDATE "{schema}".jobs SET metadata = $2::jsonb, cancel_phase = $3, '
            f"lock_expires_at = {lease_sql}, started_at = clock_timestamp() - interval '2 days', "
            "heartbeat_timeout = $4, last_heartbeat_at = $5 WHERE id = $1"
        ),
        node,
        json.dumps(metadata),
        shape.cancel_phase,
        shape.heartbeat_timeout,
        (
            None
            if shape.heartbeat_age is None
            else await conn.fetchval("SELECT clock_timestamp() - $1::interval", shape.heartbeat_age)
        ),
    )
    holder = await conn.fetchval(
        f'SELECT locked_by_worker FROM "{schema}".jobs WHERE id = $1', node
    )
    if shape.cancel_phase:
        await conn.execute(
            f'UPDATE "{schema}".jobs SET cancel_requested_at = clock_timestamp() WHERE id = $1',
            node,
        )
    if shape.ledger:
        await seed_ledger_claim(
            conn,
            schema,
            flow_id=root,
            job_id=node,
            step_key=str(shape.step_key),
            attempt=1,
            epoch=0,
        )
    return root, JobId(node), JobId(holder)


class _Owner(Protocol):
    async def __call__(
        self,
        conn: asyncpg.Connection,
        schema: str,
        node: JobId,
        holder: JobId,
        dsn: str,
    ) -> bool: ...


async def _status(conn: asyncpg.Connection, schema: str, node: JobId) -> str:
    value = await conn.fetchval(f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', node)
    assert isinstance(value, str)
    return value


async def _acted_sweep1(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    await sweep_expired_locks(conn, _GRACE, _GRACE, schema=schema)
    return await _status(conn, schema, node) != "running"


async def _acted_isolate(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    rows = await conn.fetch(_SELECT_RUNNING_JOBS_SQL_TEMPLATE.format(schema=schema), holder, [], [])
    return node in {row["id"] for row in rows}


async def _acted_reconcile(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    rows = await conn.fetch(
        _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE.format(schema=schema),
        holder,
        [],
        timedelta(seconds=1),
    )
    return node in {row["id"] for row in rows}


async def _acted_drain(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    deps = WorkerDeps(
        settings=make_integration_settings(dsn, SCHEMA_NAME=schema),
        dispatcher_pool=None,
        heartbeat_pool=None,
        worker_pool=None,
        notify_conn=None,
        leader_conn=None,
        workflow_execution_capable=True,
    )
    # The drain needs a pool; borrow one over the same schema.
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    try:
        deps.dispatcher_pool = pool
        acted = await drain_local_queue_to_pending(deps, holder)
    finally:
        await pool.close()
    return acted > 0 or await _status(conn, schema, node) != "running"


async def _acted_arm(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    try:
        wsql = render_workflow_sql(schema)
        admitted = await conn.fetch(wsql.cancelled_claim_candidates, _GRACE, _GRACE, 200)
        settled = await reclaim_cancelled_claims(
            pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE
        )
    finally:
        await pool.close()
    return node in {row["id"] for row in admitted} or settled > 0


async def _acted_poll(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    """The worker's cancel poll: is this row returned with an effective request?"""
    rows = await conn.fetch(POLL_CANCEL_FLAGS_SQL.format(schema=schema), holder)
    return node in {row["id"] for row in rows}


async def _acted_escalation(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    """The forced escalation: does it adopt this row into the column carrier?"""
    tag = await conn.execute(CANCEL_ESCALATION_SQL.format(schema=schema), node, holder)
    return tag == "UPDATE 1"


async def _acted_gauge(
    conn: asyncpg.Connection, schema: str, node: JobId, holder: JobId, dsn: str
) -> bool:
    """The zombie gauge: is this row counted as an expired-lease zombie?

    Exactly one candidate row exists per case (the seeded root carries a NULL
    lease, so it is never counted), which is why the count is compared to 1
    rather than to `> 0`.
    """
    counted = await conn.fetchval(
        _QUERY_RUNNING_LEASE_EXPIRED_SQL_TEMPLATE.format(schema=schema), _GRACE, _GRACE
    )
    return counted == 1


_OWNERS: dict[str, _Owner] = {
    "sweep1": _acted_sweep1,
    "isolate": _acted_isolate,
    "reconcile": _acted_reconcile,
    "drain": _acted_drain,
    "arm": _acted_arm,
    "poll": _acted_poll,
    "escalation": _acted_escalation,
    "gauge": _acted_gauge,
}


@pytest.mark.parametrize(
    ("shape_name", "owner"),
    [(name, owner) for name in _SHAPES for owner in _OWNERS],
    ids=lambda value: value,
)
async def test_the_owner_partition(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_schema: Any,
    shape_name: str,
    owner: str,
) -> None:
    shape = _SHAPES[shape_name]
    _root, node, holder = await _seed(wf_conn, wf_schema, shape)
    acted = await _OWNERS[owner](wf_conn, wf_schema, node, holder, module_pg_schema.pg_dsn)
    assert acted is (owner in shape.owners), (
        f"{shape_name}: owner {owner!r} acted={acted} but expected "
        f"{owner in shape.owners} (owners {sorted(shape.owners)}); "
        f"final status {await _status(wf_conn, wf_schema, node)!r}"
    )


async def test_the_grace_window_is_bounded_not_a_strand(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_schema: Any,
) -> None:
    """Inside the ladder nobody owns the node — and the arm takes it afterward."""
    shape = _SHAPES["node_meta_mark_within_ladder"]
    _root, node, _holder = await _seed(wf_conn, wf_schema, shape)
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=4)
    try:
        wsql = render_workflow_sql(wf_schema)
        assert (
            await reclaim_cancelled_claims(
                pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE
            )
            == 0
        )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET lock_expires_at = clock_timestamp() - '
            "interval '1 day' WHERE id = $1",
            node,
        )
        settled = await reclaim_cancelled_claims(
            pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE
        )
    finally:
        await pool.close()
    assert settled == 1
    assert await _status(wf_conn, wf_schema, node) == "cancelled"


async def test_two_overlapping_passes_settle_the_row_exactly_once(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Two concurrent passes over one candidate must apply ONE terminal.

    ``reclaim_cancelled_claims`` reads its candidates with no lock, so a leader
    hand-off (or any second pass) can drive the same row through
    ``terminalize_operator_cancelled_claim`` at the same time. The fenced
    finalize is what makes that safe. This pins the exactly-once invariant under
    a concurrent drive (one applied terminal, one attempt row, one ledger row);
    it does not assert that the two passes actually interleaved inside the
    window — whichever loses the fence answers ``fenced`` either way.
    """
    import asyncio

    shape = _SHAPES["node_meta_mark"]
    _root, node, _holder = await _seed(wf_conn, wf_schema, shape)
    wsql = render_workflow_sql(wf_schema)
    settled = await asyncio.gather(
        reclaim_cancelled_claims(
            module_pg_pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE
        ),
        reclaim_cancelled_claims(
            module_pg_pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE
        ),
    )
    assert sum(settled) == 1, f"both passes claimed the terminal write: {settled}"
    assert await _status(wf_conn, wf_schema, node) == "cancelled"
    attempts = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".job_attempts WHERE job_id = $1', node
    )
    assert attempts == 1, f"the terminal double-applied its attempt row: {attempts}"
    ledger = await wf_conn.fetch(
        f'SELECT status::text AS status FROM "{wf_schema}".wf_step_ledger WHERE job_id = $1',
        node,
    )
    assert [row["status"] for row in ledger] == ["cancelled"]


async def test_a_batch_truncation_drains_across_passes(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """``batch_size`` bounds one pass; the leader's drain pulls the remainder."""
    shape = _SHAPES["node_meta_mark"]
    nodes = [await _seed(wf_conn, wf_schema, shape) for _ in range(3)]
    wsql = render_workflow_sql(wf_schema)
    first = await reclaim_cancelled_claims(
        module_pg_pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE, batch_size=1
    )
    assert first == 1
    rest = await reclaim_cancelled_claims(
        module_pg_pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE, batch_size=1
    )
    last = await reclaim_cancelled_claims(
        module_pg_pool, wsql, cancellation_grace=_GRACE, cleanup_grace=_GRACE, batch_size=1
    )
    assert first + rest + last == 3
    for _root, node, _holder in nodes:
        assert await _status(wf_conn, wf_schema, node) == "cancelled"
