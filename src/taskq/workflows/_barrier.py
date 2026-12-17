"""Chain barrier runtime: reactive/healer settlement and conservation summary body."""

from __future__ import annotations

import weakref
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import cast

from taskq._json import loads as _json_loads
from taskq.backend._protocol import ConnLike, JobId
from taskq.backend._sql import WAKE_NOTIFY_QUEUES_SQL
from taskq.constants import wake_channel
from taskq.obs import get_logger, record_chain_barrier_settled
from taskq.workflows._machinery import machinery_region
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api._ctx import StepContext
from taskq.workflows.api._runner_errors import ChainBarrierConservationError
from taskq.workflows.chain import ChainBarrierSummary

__all__ = [
    "BarrierSettle",
    "chain_barrier_body",
    "record_chain_barrier_settlements",
    "settle_chain_barriers",
    "settle_flow_chain_barriers",
    "stamp_failed_chain_barrier",
    "sweep_chain_barriers",
]

logger = get_logger(__name__)

_DEFAULT_SWEEP_BATCH: int = 200
_SETTLE_ID_SAMPLE: int = 10


@dataclass(frozen=True, slots=True)
class BarrierSettle:
    """Settlement counts and RETURNING identifiers for one barrier settle pass.

    ``failed_parent`` and ``flow_dead`` are tracked separately so telemetry can
    distinguish a failed chain from a terminated run; :attr:`fenced` is their sum.
    :attr:`cancelled_source` is a terminal, not a fence: the barrier the chain
    can never drain was cancelled under the sweepable cancelled-parent contract.
    """

    released: int
    fenced_failed_parent: int
    fenced_flow_dead: int
    seat: str
    cancelled_source: int = 0
    released_ids: tuple[JobId, ...] = ()
    released_flow_ids: tuple[JobId, ...] = ()
    failed_parent_ids: tuple[JobId, ...] = ()
    failed_parent_flow_ids: tuple[JobId, ...] = ()
    flow_dead_ids: tuple[JobId, ...] = ()
    flow_dead_flow_ids: tuple[JobId, ...] = ()
    cancelled_source_ids: tuple[JobId, ...] = ()
    cancelled_source_flow_ids: tuple[JobId, ...] = ()

    @property
    def fenced(self) -> int:
        return self.fenced_failed_parent + self.fenced_flow_dead


async def settle_chain_barriers(
    conn: ConnLike,
    wsql: WorkflowSql,
    barrier_ids: Sequence[JobId],
    *,
    seat: str,
) -> BarrierSettle:
    """Release drained barriers and fence failed or dead-flow barriers in *conn*'s tx.

    Candidate barrier rows are locked first so the settle snapshot observes any
    concurrent retry reopen before evaluating disposition. Emits transactional
    ``pg_notify`` wakes for released queues; callers publish telemetry post-commit
    via :func:`record_chain_barrier_settlements`.
    """
    if not barrier_ids:
        return BarrierSettle(released=0, fenced_failed_parent=0, fenced_flow_dead=0, seat=seat)
    locked = await conn.fetch(wsql.chain_barrier_lock_candidates, list(barrier_ids))
    ids = [JobId(row["id"]) for row in locked]
    if not ids:
        return BarrierSettle(released=0, fenced_failed_parent=0, fenced_flow_dead=0, seat=seat)
    row = await conn.fetchrow(wsql.chain_barrier_settle, ids)
    assert row is not None  # the statement always returns its summary row
    settled = BarrierSettle(
        released=int(row["released"]),
        fenced_failed_parent=int(row["fenced_failed_parent"]),
        fenced_flow_dead=int(row["fenced_flow_dead"]),
        seat=seat,
        cancelled_source=int(row["cancelled_source"]),
        released_ids=tuple(JobId(value) for value in row["released_ids"] or ()),
        released_flow_ids=tuple(JobId(value) for value in row["released_flow_ids"] or ()),
        failed_parent_ids=tuple(JobId(value) for value in row["failed_parent_ids"] or ()),
        failed_parent_flow_ids=tuple(JobId(value) for value in row["failed_parent_flow_ids"] or ()),
        flow_dead_ids=tuple(JobId(value) for value in row["flow_dead_ids"] or ()),
        flow_dead_flow_ids=tuple(JobId(value) for value in row["flow_dead_flow_ids"] or ()),
        cancelled_source_ids=tuple(JobId(value) for value in row["cancelled_source_ids"] or ()),
        cancelled_source_flow_ids=tuple(
            JobId(value) for value in row["cancelled_source_flow_ids"] or ()
        ),
    )
    queues = [str(queue) for queue in row["released_queues"] or ()]
    if queues:
        await conn.execute(WAKE_NOTIFY_QUEUES_SQL, wake_channel(wsql.schema), queues)
    return settled


def record_chain_barrier_settlements(settled: BarrierSettle, *, schema: str) -> None:
    """Publish metrics and structured logs for a committed :class:`BarrierSettle`."""
    for outcome, count, barrier_ids, flow_ids in (
        ("released", settled.released, settled.released_ids, settled.released_flow_ids),
        (
            "failed_parent",
            settled.fenced_failed_parent,
            settled.failed_parent_ids,
            settled.failed_parent_flow_ids,
        ),
        ("flow_dead", settled.fenced_flow_dead, settled.flow_dead_ids, settled.flow_dead_flow_ids),
        (
            "cancelled_source",
            settled.cancelled_source,
            settled.cancelled_source_ids,
            settled.cancelled_source_flow_ids,
        ),
    ):
        if not count:
            continue
        record_chain_barrier_settled(count, outcome=outcome, seat=settled.seat)
        logger.info(
            "wf.chain_barrier_settled",
            schema=schema,
            outcome=outcome,
            seat=settled.seat,
            count=count,
            barrier_ids=[str(value) for value in barrier_ids[:_SETTLE_ID_SAMPLE]],
            flow_ids=[str(value) for value in flow_ids[:_SETTLE_ID_SAMPLE]],
        )


async def settle_flow_chain_barriers(
    conn: ConnLike, wsql: WorkflowSql, *, flow_id: JobId
) -> BarrierSettle:
    """Reactive settle: settle armed barriers for *flow_id* whose source decided."""
    rows = await conn.fetch(wsql.chain_barrier_settle_probe, flow_id)
    return await settle_chain_barriers(
        conn, wsql, [JobId(row["id"]) for row in rows], seat="reactive"
    )


async def stamp_failed_chain_barrier(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    step_key: str,
    failed_node_id: JobId,
) -> BarrierSettle:
    """Fence armed barriers for *flow_id* that drain *step_key* as ``failed_parent``.

    Callers publish the returned report post-commit.
    """
    rows = await conn.fetch(wsql.chain_barrier_failed_stamp, flow_id, step_key, failed_node_id)
    return BarrierSettle(
        released=0,
        fenced_failed_parent=len(rows),
        fenced_flow_dead=0,
        seat="reactive",
        failed_parent_ids=tuple(JobId(row["id"]) for row in rows),
        failed_parent_flow_ids=(flow_id,) if rows else (),
    )


async def sweep_chain_barriers(
    conn: ConnLike, wsql: WorkflowSql, *, batch_size: int = _DEFAULT_SWEEP_BATCH
) -> BarrierSettle:
    """Healer settle: advance one bounded cycle batch of armed barriers (``SKIP LOCKED``)."""
    row = await conn.fetchrow(wsql.chain_barrier_sweep_candidates, batch_size)
    assert row is not None  # the statement always returns its one summary row
    ids = [JobId(value) for value in row["ids"] or ()]
    return await settle_chain_barriers(conn, wsql, ids, seat="healer")


_barrier_bodies: weakref.WeakValueDictionary[
    tuple[str, str | None, tuple[str, ...]],
    Callable[[StepContext], Awaitable[ChainBarrierSummary]],
] = weakref.WeakValueDictionary()


def chain_barrier_body(
    source_key: str, start_step_key: str | None, step_keys: Sequence[str]
) -> Callable[[StepContext], Awaitable[ChainBarrierSummary]]:
    """Return a cached barrier body that computes and verifies the conservation summary."""
    keys = tuple(step_keys)
    key = (source_key, start_step_key, keys)

    async def body(ctx: StepContext) -> ChainBarrierSummary:
        if start_step_key is None or not keys:
            raise ChainBarrierConservationError(
                f"chain barrier over {source_key!r} has no resolved chain to "
                "report — the barrier's source is not a chain_source in this "
                "workflow's graph, so no emitted record could ever be accounted"
            )
        async with machinery_region(
            ctx._pool,  # pyright: ignore[reportPrivateUsage]  # Why: engine-internal barrier read using the claim's pool.
            timeout=ctx._acquire_timeout,  # pyright: ignore[reportPrivateUsage]  # Why: the claim's own checkout bound rides the context.
            operation="chain barrier summary",
        ) as conn:
            row = await conn.fetchrow(
                ctx._wsql.chain_barrier_summary,  # pyright: ignore[reportPrivateUsage]  # Why: engine-internal SQL bundle carried on StepContext.
                ctx.flow_id,
                source_key,
                start_step_key,
                list(keys),
            )
        assert row is not None  # the statement always returns its summary row
        emitted = int(row["emitted_records"])
        groups = int(row["record_groups"])
        succeeded = int(row["succeeded_records"])
        failed = int(row["failed_records"])
        cancelled = int(row["cancelled_records"])
        still_live = int(row["still_live"])
        if still_live:
            raise ChainBarrierConservationError(
                f"chain barrier over {source_key!r}: {still_live} emitted "
                "record(s) still have a live chain row — the barrier reported a "
                "summary over an unfinished chain"
            )
        if groups != emitted:
            raise ChainBarrierConservationError(
                f"chain barrier over {source_key!r}: {emitted} record(s) were "
                f"emitted but {groups} record group(s) exist — a record's chain "
                "rows are missing or an unemitted record's rows exist"
            )
        if emitted != succeeded + failed + cancelled:
            raise ChainBarrierConservationError(
                f"chain barrier over {source_key!r}: {emitted} emitted record(s) "
                f"do not partition into {succeeded} succeeded + {failed} failed "
                f"+ {cancelled} cancelled"
            )
        cursor: object = row["cursor"]
        if isinstance(cursor, str):
            cursor = _json_loads(cursor)
        return ChainBarrierSummary(
            source_key=source_key,
            emitted_records=emitted,
            succeeded_records=succeeded,
            failed_records=failed,
            cancelled_records=cancelled,
            cursor=cast("dict[str, object]", cursor) if isinstance(cursor, dict) else {},
        )

    return _barrier_bodies.setdefault(key, body)
