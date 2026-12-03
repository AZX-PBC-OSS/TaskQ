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
from taskq.obs import get_logger, record_chain_barrier_settled
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api._ctx import StepContext
from taskq.workflows.api._runner_errors import ChainBarrierConservationError
from taskq.workflows.chain import ChainBarrierSummary

__all__ = [
    "BarrierSettle",
    "chain_barrier_body",
    "record_chain_barrier_settlements",
    "release_ready_chain_barriers",
    "settle_chain_barriers",
    "stamp_failed_chain_barrier",
    "sweep_chain_barriers",
]

logger = get_logger(__name__)

#: The batch bound the healer's candidate window takes when the caller names
#: none (the sweep threads its own ``DEFAULT_BATCH_SIZE``; this default keeps
#: the arm callable on its own).
_DEFAULT_SWEEP_BATCH: int = 200

#: How many settled barrier/flow ids a settlement log line carries. The settle
#: itself is already bounded (one run's armed barriers, or the healer's batch),
#: but a log line samples rather than echoes a whole batch so its size stays
#: predictable under a large `batch_size`.
_SETTLE_ID_SAMPLE: int = 10


@dataclass(frozen=True, slots=True)
class BarrierSettle:
    """One settle statement's report: the barriers it released and the ones it
    fenced, both counted from the statement's own RETURNING sets.

    The two fence classes are kept apart because they mean different things to
    an operator: ``failed_parent`` is a chain that failed (the barrier's own
    record names the row), ``flow_dead`` is a run that terminalized with its
    barrier still armed. :attr:`fenced` stays the sum for callers that only
    want the count.

    The id tuples are the statement's own RETURNING rows, so the settlement
    telemetry can name *which* barrier and run it settled instead of only how
    many — an operator cannot chase a counter increment otherwise. Nothing
    here is written before the caller's transaction commits: the settle
    returns, the caller commits, and only then does
    :func:`record_chain_barrier_settlements` publish.
    """

    released: int
    fenced_failed_parent: int
    fenced_flow_dead: int
    seat: str
    released_ids: tuple[JobId, ...] = ()
    released_flow_ids: tuple[JobId, ...] = ()
    failed_parent_ids: tuple[JobId, ...] = ()
    failed_parent_flow_ids: tuple[JobId, ...] = ()
    flow_dead_ids: tuple[JobId, ...] = ()
    flow_dead_flow_ids: tuple[JobId, ...] = ()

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
    """Settle *barrier_ids* in the caller's transaction: release the ones whose
    chain has completely and cleanly drained, fence the ones whose chain failed
    or whose run died, and leave the rest armed.

    A release notifies the barrier row's queue — the row is unchanged except
    for its stripped marker and zeroed counter, so no insert trigger fires and
    the claim round needs the wake-up to see it. ``pg_notify`` rides the same
    transaction: nothing is delivered before the release commits.

    *seat* names which caller settled (``reactive`` inside a finalize's tx2,
    ``healer`` in the sweep arm) and rides the settlement counter and the log
    event, so an operator can tell a healthy reactive release from the healer
    catching a crash window.

    This function does NOT publish: the counters and log lines belong to the
    caller's post-commit boundary (:func:`record_chain_barrier_settlements`),
    because this statement runs inside the caller's transaction and that
    transaction can still roll back.

    The candidate barrier rows are locked FIRST, in this transaction
    (``CHAIN_BARRIER_LOCK_CANDIDATES_SQL``): without that ordering a settle
    that read the dead root and then waited on a barrier row lock would fence
    a run an operator retry had already reopened, and the retry — committed
    before the fence — could not re-arm it. A candidate another seat resolved
    while this waited drops out of the locked set and is not settled twice.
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
        released_ids=tuple(JobId(value) for value in row["released_ids"] or ()),
        released_flow_ids=tuple(JobId(value) for value in row["released_flow_ids"] or ()),
        failed_parent_ids=tuple(JobId(value) for value in row["failed_parent_ids"] or ()),
        failed_parent_flow_ids=tuple(JobId(value) for value in row["failed_parent_flow_ids"] or ()),
        flow_dead_ids=tuple(JobId(value) for value in row["flow_dead_ids"] or ()),
        flow_dead_flow_ids=tuple(JobId(value) for value in row["flow_dead_flow_ids"] or ()),
    )
    queues = [str(queue) for queue in row["released_queues"] or ()]
    if queues:
        await conn.execute(WAKE_NOTIFY_QUEUES_SQL, wake_channel(wsql.schema), queues)
    return settled


def record_chain_barrier_settlements(settled: BarrierSettle, *, schema: str) -> None:
    """Publish one settle's outcomes — STRICTLY after the settle's transaction
    has committed.

    A settle writes inside the caller's transaction (a finalize's tx2 or the
    sweep's pass) and that transaction can still roll back, so counting here
    before the commit would publish settlements that never happened. Both
    production seats call this immediately after their commit.

    Each outcome names the schema, the seat, the count and a bounded sample of
    the settled barrier/run ids: a bare counter increment leaves an operator
    unable to tell which barrier and which run the increment is about.
    """
    for outcome, count, barrier_ids, flow_ids in (
        ("released", settled.released, settled.released_ids, settled.released_flow_ids),
        (
            "failed_parent",
            settled.fenced_failed_parent,
            settled.failed_parent_ids,
            settled.failed_parent_flow_ids,
        ),
        ("flow_dead", settled.fenced_flow_dead, settled.flow_dead_ids, settled.flow_dead_flow_ids),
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


async def release_ready_chain_barriers(
    conn: ConnLike, wsql: WorkflowSql, *, flow_id: JobId
) -> BarrierSettle:
    """The reactive seat: release this run's armed barriers whose source has
    finished emitting. While the source is still streaming the probe matches
    nothing and this returns without touching the barrier row."""
    rows = await conn.fetch(wsql.chain_barrier_release_probe, flow_id)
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
    """Fence the armed barriers that drain the failed row — a fail-closed run
    must never reach downstream work, and the record must say which row broke
    the chain.

    Reads the statement's own RETURNING: a fence that stamped nothing is the
    common case (this run has no armed barrier draining *step_key*) and must
    not be counted as one.

    Like :func:`settle_chain_barriers`, this does not publish; the caller
    records the returned report after its transaction commits.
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
    """The healer seat: one bounded batch of the estate's armed barriers,
    ``SKIP LOCKED`` so the pass never waits on a finalizer already settling a
    row.

    The batch is a CYCLE, not a repeated window: the walk captures the newest
    armed barrier as a ceiling, seeks strictly past the persisted lower bound
    up to it, and advances the lower bound by one batch per pass — so each pass
    examines at most *batch_size* armed rows while a front of long-lived
    barriers is visited once. When a pass visits the ceiling (or finds nothing
    left below it) the cycle closes and the next pass starts again from the
    front, so every still-armed barrier is revisited within
    ``ceil(armed at cycle start / batch_size)`` passes however fast new runs
    arrive — a crash window behind a steady arrival stream is healed instead of
    being pushed forward forever. A barrier whose chain is still draining is
    left armed for the reactive seat, which is the common path.
    """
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
