"""The chain barrier's runtime: the settle that releases (or fences) an armed
barrier, and the body that reports the drained chain's conservation summary.

The settle is one mechanism at two seats:

* the REACTIVE seat runs inside the finalize's ``tx2`` for a run whose root
  carries the barrier declaration — a chain branch's terminal, the source's
  own terminal, and every other success terminal of that run — so the barrier
  releases in the same transaction that finished the last branch, and a failed
  terminal fences the barrier in the transaction that recorded the failure;
* the HEALER seat runs in ``sweep_join_rederive``'s own transaction over a
  bounded candidate window, for the crash window between the two finalize
  transactions (a branch terminalized in ``tx1``, the releasing ``tx2`` never
  ran) and for the dead-flow window (the root terminalized with the barrier
  still armed).

Both seats end in the same statement, so a released barrier is exactly one
release (``wf_join_fire``'s UNIQUE) and a fenced one is exactly one stamp,
whichever process got there first.

The barrier's BODY is the only place the per-record summary is computed: the
release probe must never pay it, and a summary is reported only over rows that
are all terminal.
"""

from __future__ import annotations

import weakref
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import cast

from taskq._json import loads as _json_loads
from taskq.backend._protocol import ConnLike, JobId
from taskq.backend._sql import WAKE_NOTIFY_QUEUES_SQL
from taskq.constants import wake_channel
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api._ctx import StepContext
from taskq.workflows.api._runner_errors import ChainBarrierConservationError
from taskq.workflows.chain import ChainBarrierSummary

__all__ = [
    "BarrierSettle",
    "chain_barrier_body",
    "release_ready_chain_barriers",
    "settle_chain_barriers",
    "stamp_failed_chain_barrier",
    "sweep_chain_barriers",
]

#: The batch bound the healer's candidate window takes when the caller names
#: none (the sweep threads its own ``DEFAULT_BATCH_SIZE``; this default keeps
#: the arm callable on its own).
_DEFAULT_SWEEP_BATCH: int = 200


@dataclass(frozen=True, slots=True)
class BarrierSettle:
    """One settle statement's report: the barriers it released and the ones it
    fenced, both counted from the statement's own RETURNING sets."""

    released: int
    fenced: int


async def settle_chain_barriers(
    conn: ConnLike, wsql: WorkflowSql, barrier_ids: Sequence[JobId]
) -> BarrierSettle:
    """Settle *barrier_ids* in the caller's transaction: release the ones whose
    chain has completely and cleanly drained, fence the ones whose chain failed
    or whose run died, and leave the rest armed.

    A release notifies the barrier row's queue — the row is unchanged except
    for its stripped marker and zeroed counter, so no insert trigger fires and
    the claim round needs the wake-up to see it. ``pg_notify`` rides the same
    transaction: nothing is delivered before the release commits.
    """
    if not barrier_ids:
        return BarrierSettle(released=0, fenced=0)
    row = await conn.fetchrow(wsql.chain_barrier_settle, list(barrier_ids))
    assert row is not None  # the statement always returns its summary row
    released = int(row["released"])
    queues = [str(queue) for queue in row["released_queues"] or ()]
    if queues:
        await conn.execute(WAKE_NOTIFY_QUEUES_SQL, wake_channel(wsql.schema), queues)
    return BarrierSettle(released=released, fenced=int(row["fenced"]))


async def release_ready_chain_barriers(
    conn: ConnLike, wsql: WorkflowSql, *, flow_id: JobId
) -> BarrierSettle:
    """The reactive seat: release this run's armed barriers whose source has
    finished emitting. While the source is still streaming the probe matches
    nothing and this returns without touching the barrier row."""
    rows = await conn.fetch(wsql.chain_barrier_release_probe, flow_id)
    return await settle_chain_barriers(conn, wsql, [JobId(row["id"]) for row in rows])


async def stamp_failed_chain_barrier(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    step_key: str,
    failed_node_id: JobId,
) -> None:
    """Fence the armed barriers that drain the failed row — a fail-closed run
    must never reach downstream work, and the record must say which row broke
    the chain."""
    await conn.execute(wsql.chain_barrier_failed_stamp, flow_id, step_key, failed_node_id)


async def sweep_chain_barriers(
    conn: ConnLike, wsql: WorkflowSql, *, batch_size: int = _DEFAULT_SWEEP_BATCH
) -> BarrierSettle:
    """The healer seat: one bounded batch of the estate's armed barriers,
    ``SKIP LOCKED`` so the pass never waits on a finalizer already settling a
    row.

    The batch is a walk, not a repeated window: it seeks strictly past the
    cursor it persisted last pass (``wf_rootless_sweep_state``'s
    ``wf_chain_barrier`` arm, advanced in this same transaction) and rewinds
    when it finds nothing above it. So each pass examines at most *batch_size*
    armed rows, and every armed barrier is reached within
    ``ceil(armed / batch_size)`` passes — a crash window behind a front of
    long-lived chains is healed without either a starving window or an
    unbounded read. A walk that came back empty found the end of the armed
    range and rewound itself, so it is walked once more in the same pass: the
    cycle never spends a pass doing nothing, and a single healer pass still
    heals a crash window behind an exhausted cursor. An estate with no armed
    barrier walks an empty partial index once and stops. A barrier whose chain
    is still draining is left armed for the reactive seat, which is the common
    path.
    """
    row = await conn.fetchrow(wsql.chain_barrier_sweep_candidates, batch_size)
    assert row is not None  # the statement always returns its one summary row
    ids = [JobId(value) for value in row["ids"] or ()]
    if not ids and row["resumed"]:
        # The walk found nothing above a non-empty cursor and rewound itself;
        # the next walk starts from the beginning of the armed range.
        row = await conn.fetchrow(wsql.chain_barrier_sweep_candidates, batch_size)
        assert row is not None
        ids = [JobId(value) for value in row["ids"] or ()]
    return await settle_chain_barriers(conn, wsql, ids)


_barrier_bodies: weakref.WeakValueDictionary[
    tuple[str, str | None, tuple[str, ...]],
    Callable[[StepContext], Awaitable[ChainBarrierSummary]],
] = weakref.WeakValueDictionary()


def chain_barrier_body(
    source_key: str, start_step_key: str | None, step_keys: Sequence[str]
) -> Callable[[StepContext], Awaitable[ChainBarrierSummary]]:
    """The barrier node's body: report the drained chain's per-record
    conservation summary.

    Identical declarations reuse one function object so the definition
    registry's idempotent recompile door sees the same body map. The weak cache
    does not keep an unused compiled graph's body alive.
    """
    keys = tuple(step_keys)
    key = (source_key, start_step_key, keys)

    async def body(ctx: StepContext) -> ChainBarrierSummary:
        if start_step_key is None or not keys:
            raise ChainBarrierConservationError(
                f"chain barrier over {source_key!r} has no resolved chain to "
                "report — the barrier's source is not a chain_source in this "
                "workflow's graph, so no emitted record could ever be accounted"
            )
        async with ctx._pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: the barrier body is engine code — the context's own connection source is the pool the claim already resolved, and no public ctx surface exposes a whole-row read.
            row = await conn.fetchrow(
                ctx._wsql.chain_barrier_summary,  # pyright: ignore[reportPrivateUsage]  # Why: the same engine-internal read (the statement bundle the claim's context carries).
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
