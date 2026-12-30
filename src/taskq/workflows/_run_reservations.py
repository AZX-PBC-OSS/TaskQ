"""The run-reservation lifecycle: acquire a run's seats, release them when the
run drains, and reclaim the ones a dead run left behind.

Three layers defend one invariant — a live run holds its ``run_reservations``
buckets and a dead run does not:

1. **Transactional release.** Every door that terminalizes a run's root releases
   its seats in the same transaction, and :func:`release_run_slots_if_drained` is
   the eager seat: the node whose terminal leaves no live work behind
   terminalizes the root (and frees the seat) now, instead of at the next sweep
   tick. The same seat settles the run's run-level terminal hook in that same
   transaction. A run that already lost its root to an operator cancel reaches
   the same seat through the same helper once its last body unwinds.
2. **Acquire-time dead-root steal.** :func:`acquire_run_reservations` takes a
   dead run's seat when nothing is free, so a crashed run's orphan cannot deny
   its bucket until the leader notices.
3. **The reclaim sweep** (:func:`reclaim_dead_run_slots`), the durable backstop
   behind both, run by the maintenance leader and by ``FlowRunner.tick()``.

All three read the same victim predicate
(``_sql_status.run_coupled_dead_hold_predicate``): the owning root is terminal
or absent, and no reservation-scoped node of that run is still running under a
live lease. That second leg is the cooperative-cancel barrier — a cancel marks
running bodies cooperatively and they keep working through their unwind, so
their run's seat must not reach a second run before they finish.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import timedelta
from typing import Final
from uuid import UUID

import asyncpg
import structlog

from taskq.backend._protocol import ConnLike, JobId
from taskq.constants import DEFAULT_RESERVATION_BACKOFF
from taskq.exceptions import ReservationUnavailable
from taskq.obs import get_logger, safe_str
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.retry import apply_jitter
from taskq.workflows._sql import WorkflowSql

__all__ = [
    "acquire_run_reservations",
    "blocking_ancestor_roots",
    "read_run_reservation_backlog",
    "reclaim_dead_run_slots",
    "release_run_slots_if_drained",
    "run_reservation_backoff",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The wait ladder a denied run-reservation waiter climbs, keyed on the row's
#: ``rate_limit_blocked_count``.
#:
#: A run seat has no lease: its holder keeps it until its run terminalises, which
#: can be minutes, hours or a human's response time. The lease-priced
#: ``retry_after`` hint every other admission denial carries is therefore
#: meaningless here (it prices a crash, not a completion), so the waiter is paced
#: by its own patience instead — long enough that a saturated bucket costs one
#: claim/deny cycle per waiter per rung rather than a spin, short enough that the
#: first rungs still pick up a seat the moment its holder finishes.
_RUN_RESERVATION_BACKOFF_LADDER_S: Final[tuple[float, ...]] = (1.0, 2.0, 4.0, 8.0, 15.0, 30.0)

#: The ladder's multiplicative-symmetric jitter: waiters denied in one round
#: would otherwise re-attempt in lockstep on every rung.
_RUN_RESERVATION_BACKOFF_JITTER: Final[float] = 0.2


def run_reservation_backoff(blocked_count: int) -> timedelta:
    """The wait before a run-reservation waiter re-attempts its claim.

    *blocked_count* is the row's ``rate_limit_blocked_count`` as the denied
    attempt read it (the denial's own write increments it), so successive
    denials climb ``1s -> 2s -> 4s -> 8s -> 15s -> 30s`` and stay at the ceiling
    after that. The rung is spread by ``±20%`` — distinct waiters de-synchronise,
    and one rung's band never overlaps the next.
    """
    rung = min(max(blocked_count, 0), len(_RUN_RESERVATION_BACKOFF_LADDER_S) - 1)
    return apply_jitter(
        timedelta(seconds=_RUN_RESERVATION_BACKOFF_LADDER_S[rung]),
        _RUN_RESERVATION_BACKOFF_JITTER,
    )


async def blocking_ancestor_roots(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    bucket_name: str,
    acquire_timeout: float | None = None,
) -> tuple[UUID, ...]:
    """The ancestors that provably cannot ever free the bucket this flow was
    just denied — empty unless the denial is a structural self-deadlock.

    Walks this flow's ``parent_flow_id`` chain upward (see
    ``RUN_RESERVATION_ANCESTOR_DEADLOCK_SQL``): non-terminal ancestors, each
    waiting on the child below it through an active unbounded child-join hold,
    between them holding EVERY non-draining slot of *bucket_name*. Anything
    short of all three facts — a fire-and-forget spawn, a bounded or expired
    wait, a released ancestor, an unrelated covered holder, an acquirable free
    row — is capacity contention the waiter outlives, and returns empty.

    Read-only and lock-free: the probe runs inside a denial, and taking locks
    here would invert the canonical ``jobs -> reservation_slots`` order against
    the terminalization doors.
    """
    async with (
        asyncio.timeout(acquire_timeout),
        pool.acquire(timeout=acquire_timeout) as conn,
    ):
        ancestors = await conn.fetchval(
            wsql.run_reservation_ancestor_deadlock, flow_id, bucket_name
        )
    return tuple(UUID(str(ancestor)) for ancestor in (ancestors or ()))


class _CandidateBecameLiveError(Exception):
    """Sentinel rolled back through a savepoint to release a live slot lock."""


async def _steal_dead_run_slot(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    bucket_name: str,
    flow_id: JobId,
    max_attempts: int,
) -> bool:
    """Lock-then-verify dead-hold steal (or newly freed slot) under a fresh snapshot.

    Under ``READ COMMITTED``, PostgreSQL EPQ refreshes only the locked
    ``reservation_slots`` tuple; correlated subqueries against ``jobs`` keep
    reading the statement's original snapshot. Locking the candidate first and
    claiming it in a second statement inside a savepoint ensures liveness is
    checked against a post-lock snapshot and immediately drops the row lock if
    the candidate turned out live.
    """
    excluded: list[int] = []
    for _ in range(max_attempts):
        try:
            async with conn.transaction():
                slot_index = await conn.fetchval(
                    wsql.run_reservation_lock_steal_candidate,
                    bucket_name,
                    excluded,
                )
                if slot_index is None:
                    return False
                if await conn.fetchrow(
                    wsql.run_reservation_claim_locked_slot,
                    bucket_name,
                    flow_id,
                    slot_index,
                ):
                    return True
                excluded.append(int(slot_index))
                raise _CandidateBecameLiveError
        except _CandidateBecameLiveError:
            continue
    return False


async def _reclaim_dead_run_slots_on(
    conn: ConnLike,
    wsql: WorkflowSql,
    batch_size: int,
) -> int:
    """Lock up to *batch_size* dead run-slot candidates, then clear under a post-lock snapshot."""
    candidates = await conn.fetch(wsql.reclaim_dead_run_slots_lock, batch_size)
    if not candidates:
        return 0
    buckets = [str(row["bucket_name"]) for row in candidates]
    slots = [int(row["slot_index"]) for row in candidates]
    reclaimed = await conn.fetchval(wsql.reclaim_locked_dead_run_slots, buckets, slots)
    return int(reclaimed or 0)


async def acquire_run_reservations(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    buckets: Sequence[ConcurrencyReservation],
    acquire_timeout: float | None = None,
) -> None:
    """Take this run's seats in every bucket, or none of them.

    *buckets* are the reservation instances the shared registry carries for the
    run's declared buckets (one per concrete bucket name); each supplies the
    bucket's name, the keyed mark its rows were materialised with, and the
    ``slots`` count that prices the steal's attempt budget. The list is walked in
    bucket name order inside ONE transaction, so a denial in any bucket rolls the
    whole acquisition back and the run never holds a partial set.

    A ``draining`` row (surplus to a cap that shrank below its slot index, or was
    cleared) is not capacity: the free arm and the dead-root steal skip it, so a
    run whose registration still declares the old count cannot consume a seat the
    operator removed. A bucket holding no row at all is the fleet's idle-row
    reclaim shape and is materialised before the denial is pronounced; a bucket
    that merely holds fewer rows than the caller declares is a shrunken cap, and
    healing it would recreate the very indices the shrink deleted.

    The run's own ``__flow__`` root row is locked first. That is the canonical
    lock order's first seat and it is also what makes parallel entry nodes of
    one run safe: they take the root in turn, so the second sees the first's
    hold and re-enters it (refreshing staleness only — ``acquired_at`` keeps the
    instant the run took the seat) instead of consuming a second one.

    A run whose root is not live acquires nothing: its rows are terminalizing,
    the run owes no exclusion, and the node's own claim fence owns its fate.

    *acquire_timeout* bounds the whole acquisition, including pool checkout,
    the root-lock wait and every statement: the caller's admission window is a
    bound the acquire must not outlive. Every statement it issues (including the
    empty-bucket heal) runs on that one connection, so a saturated pool can never
    deadlock against a connection this call holds.

    Raises :class:`ReservationUnavailable` when a bucket denies after its own
    empty-bucket heal — the admitting caller owns the backoff it then applies.
    """
    ordered = sorted(buckets, key=lambda bucket: bucket.name)
    if not ordered:
        return
    async with (
        asyncio.timeout(acquire_timeout),
        pool.acquire(timeout=acquire_timeout) as conn,
        conn.transaction(),
    ):
        root_status = await conn.fetchval(wsql.run_reservation_root_lock, flow_id)
        if root_status != "running":
            logger.info(
                "run-reservation-acquire-skipped",
                flow_id=str(flow_id),
                root_status=root_status,
                buckets=[bucket.name for bucket in ordered],
            )
            return
        for bucket in ordered:
            if await conn.fetchrow(wsql.run_reservation_acquire_bucket, bucket.name, flow_id):
                continue
            if await _steal_dead_run_slot(
                conn,
                wsql,
                bucket_name=bucket.name,
                flow_id=flow_id,
                max_attempts=max(bucket.slots, 1) + 4,
            ):
                continue
            # The denial's own verdict: ordinary contention (the bucket is full)
            # denies as-is; only a bucket holding NO row at all is healed. Those
            # rows were reclaimed whole by the fleet's idle-row sweep once every
            # holder was gone, and the registry alone never materialises a
            # registered bucket again. A bucket that still holds rows while
            # holding FEWER than ``bucket.slots`` is a cap that shrank under this
            # caller's stale registration (or a concurrent sync mid-flight): its
            # deleted indices are the operator's decision, so healing them would
            # hand this run a seat the cap no longer has. The heal runs on THIS
            # connection, inside this transaction — a second checkout from the
            # same pool while holding one turns pool saturation into a
            # self-deadlock.
            slot_rows = int(await conn.fetchval(wsql.run_reservation_slot_count, bucket.name) or 0)
            if slot_rows:
                logger.info(
                    "run-reservation-denied",
                    flow_id=str(flow_id),
                    bucket_name=bucket.name,
                    slot_rows=slot_rows,
                )
                raise ReservationUnavailable(bucket.name, DEFAULT_RESERVATION_BACKOFF)
            await bucket.ensure_slots_on(conn)
            if await conn.fetchrow(wsql.run_reservation_acquire_bucket, bucket.name, flow_id):
                continue
            logger.info(
                "run-reservation-denied",
                flow_id=str(flow_id),
                bucket_name=bucket.name,
                slot_rows=slot_rows,
                healed=True,
            )
            raise ReservationUnavailable(bucket.name, DEFAULT_RESERVATION_BACKOFF)


async def release_run_slots_if_drained(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    flow_id: JobId,
    *,
    acquire_timeout: float | None = None,
) -> None:
    """The eager drain seat: finish this run once nothing is live.

    One O(1) existence probe short-circuits while any reservation-scoped node of
    the run can still do work, so a run mid-graph costs one indexed read per node
    terminal and nothing else. With no live work left:

    * the root is still ``running``: the single-run maintenance door terminalizes
      it and releases the seats in the same statement;
    * the root is already terminal (the post-cooperative-cancel drain): the
      two-statement lock-then-verify release frees the seats under a fresh
      post-lock snapshot without touching a concurrently retried run.

    Either way the run's run-level terminal hook settles in the same
    transaction (``_effects.settle_terminal_hook_for_flow``), and the intent it
    wrote is drained post-commit. A caller reaches this seat for a run that
    declared ``run_reservations``, for a node an admission gate refused, or for
    a run that declared ``on_terminal`` — the three declarations whose finishing
    must not wait for the leader's next tick.

    A store or transport failure here is reported and swallowed: the node's
    terminal has already committed, and any uncommitted root/seat/hook work rolls
    back atomically. The leader's maintenance, reclaim, and settlement arms are
    the durable backstops, so a transient fault must not turn a committed node
    terminal into a worker-level error. A programming error is NOT swallowed —
    it would otherwise hide behind a warning forever while the seat leaked.
    """
    from taskq.workflows._effects import (
        deliver_settled_terminal_intents,
        settle_terminal_hook_for_flow,
    )

    try:
        async with (
            asyncio.timeout(acquire_timeout),
            pool.acquire(timeout=acquire_timeout) as conn,
            conn.transaction(),
        ):
            if await conn.fetchval(wsql.run_reservation_live_work, flow_id):
                return
            maintained = await conn.fetchrow(wsql.workflow_root_maintain_one, flow_id)
            released_by_maintenance = maintained is not None and int(
                maintained["roots_updated"] or 0
            )
            if not released_by_maintenance:
                candidates = await conn.fetch(wsql.release_dead_run_slots_lock, [flow_id])
                if candidates:
                    buckets = [str(row["bucket_name"]) for row in candidates]
                    slots = [int(row["slot_index"]) for row in candidates]
                    await conn.fetchval(wsql.reclaim_locked_dead_run_slots, buckets, slots)
            settled = await settle_terminal_hook_for_flow(conn, wsql, flow_id)
        if settled:
            # Strictly post-commit: the drain acquires its own connection and
            # would wait on the root/intent locks this transaction held. The
            # seat's own checkout bound is the delivery's deadline too, so a
            # starved pool cannot park a finished node on an optional drain.
            await deliver_settled_terminal_intents(pool, wsql, timeout=acquire_timeout)
    except (
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
        TimeoutError,
        OSError,
    ) as exc:  # Why: the terminal that made this run drainable already committed and the reclaim sweep plus the settlement arm are the durable backstops; only store/transport shapes are tolerated, so a bug in this path still surfaces.
        logger.warning(
            "run-drain-eager-finish-failed",
            flow_id=str(flow_id),
            error_class=type(exc).__name__,
            error=safe_str(exc),
        )


async def reclaim_dead_run_slots(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int,
    acquire_timeout: float | None = None,
) -> int:
    """One bounded reclaim batch: free the seats of dead runs.

    Each call runs in its own committed transaction so the caller's drain loop
    bounds the whole tick and a stopped drain is a pause rather than a rollback.
    Locking up to *batch_size* candidates first and re-verifying liveness in a
    second statement ensures a fresh post-lock snapshot under ``READ COMMITTED``
    so a newly created or retried live run can never lose its seat to stale EPQ
    evaluation. Returns 0 in one round trip when idle.

    Returns the seats this batch freed.
    """
    async with (
        asyncio.timeout(acquire_timeout),
        pool.acquire(timeout=acquire_timeout) as conn,
        conn.transaction(),
    ):
        return await _reclaim_dead_run_slots_on(conn, wsql, batch_size)


async def read_run_reservation_backlog(conn: ConnLike, wsql: WorkflowSql) -> tuple[int, int, float]:
    """The leader's read-only backlog sample: ``(live, reclaimable, oldest_age)``.

    ``live`` counts holds whose run is still alive or still draining;
    ``reclaimable`` counts the holds the sweep should take; ``oldest_age`` is the
    age in seconds of the oldest reclaimable hold (``0.0`` when none is due).
    Together they separate a healthy fleet from one whose reclaim keeps failing —
    the distinction the per-bucket slots-used count cannot make.
    """
    row = await conn.fetchrow(wsql.run_reservation_backlog)
    if row is None:  # pragma: no cover - an aggregate always returns one row
        return (0, 0, 0.0)
    return (
        int(row["live_holds"] or 0),
        int(row["reclaimable_holds"] or 0),
        float(row["oldest_reclaimable_age_seconds"] or 0.0),
    )
