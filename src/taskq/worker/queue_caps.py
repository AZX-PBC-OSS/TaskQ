"""Queue ``max_concurrent`` ⇄ ``reservation_slots`` reconciliation.

A queue's leased-slot cap is stored once, in ``queues.max_concurrent``, and is
read in two places: each worker's registry holds a
:class:`~taskq.ratelimit.reservation.ConcurrencyReservation` under
``taskq:global:queue:<name>`` (what dispatch prepends, so a claim takes a
slot), and the bucket of the same name in ``reservation_slots`` holds the rows
the acquire statement hands out. The rows are the authority for admission —
a worker whose registry still carries an old slot count cannot serve the
surplus, because the reconcile and the acquire agree on ``draining``.

The same read carries each queue's ``mode`` and ``max_concurrent_per_key``
into a :class:`QueueAdmissionConfig`, the one shape admission uses to resolve
a partition's budget: one round trip answers both the cap reconcile and the
partition admission config, so a refresh wake never pays a second read for
the per-partition column. The refresh publishes that half onto the worker's
:class:`~taskq.ratelimit.registry.RateLimitRegistry` as a per-queue
:class:`~taskq.ratelimit.refs.QueuePartitionPolicy`, which is what the
dispatch and workflow admission paths read to decide whether a claimed row
owes a partition slot at all, with no query on the hot path.

Three writers keep the three in step:

* :func:`taskq.backend._dispatch.set_queue_max_concurrent` — the operator
  seam (CLI, Admin UI): the ``queues`` row and the bucket, one transaction,
  before the ``pg_notify`` at COMMIT.
* :func:`queue_config_refresh_loop` — every running worker re-reads the stored
  caps on each ``queue_control_channel`` wake (reusing the existing
  ``notify_conn`` subscription: no second listener connection) plus a bounded
  fallback poll, so a cap change reaches the fleet without a restart.
* ``leader.queue_caps`` in :mod:`taskq.worker._leader_sweeps` — the
  maintenance leader's bounded backstop, reconciling every stored ``queues``
  row's bucket in rotation. It is the writer that catches direct SQL edits
  whose slot rows no operator seam reconciled and queues no live worker
  consumes; a cap change made through the operator seam is already consistent,
  so the pass is a no-op.
"""

import asyncio
import contextlib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from time import monotonic
from typing import TYPE_CHECKING, Final, cast

import structlog

from taskq._reaper import reap_cancelled_child
from taskq.backend._protocol import DEFAULT_QUEUE_MODE, QueueMode
from taskq.backend._txn_gucs import bounded_batch_gucs
from taskq.connections import role_reaches_pooler
from taskq.constants import QUEUE_CONCURRENCY_PREFIX, require_schema
from taskq.obs import get_logger
from taskq.ratelimit.refs import QueuePartitionPolicy
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import (
    ConcurrencyReservation,
    SlotSyncTarget,
    sync_slots_with_conn,
)
from taskq.worker._transient import UnexpectedLoopErrorGuard, is_transient_pg_error

if TYPE_CHECKING:
    import asyncpg

    from taskq.backend._protocol import Backend, ConnLike
    from taskq.worker.deps import WorkerDeps

__all__ = [
    "QueueAdmissionConfig",
    "queue_config_refresh_loop",
    "read_queue_admission_configs",
    "reconcile_drifted_queue_caps",
    "reconcile_queue_cap_registry",
    "refresh_subscribed_queue_caps",
    "warn_queue_partition_footguns",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_QUEUE_PARTITION_FOOTGUN_LOG_WINDOW_S: Final[float] = 300.0
"""Minimum seconds between two footgun warnings for one queue and event.

A misconfigured sender emits the same shape on every job, so one line per
occurrence would be a flood rather than a signal. Keyed by (event, queue), so
the map is bounded by the worker's own configured queue set.
"""

_partition_footgun_warned: dict[tuple[str, str], float] = {}
"""Monotonic stamp of the last emitted footgun warning per (event, queue)."""


@dataclass(frozen=True, slots=True)
class QueueAdmissionConfig:
    """One queue's stored admission configuration, read in a single query.

    ``max_concurrent`` is the queue-wide leased-slot cap (``None`` uncapped);
    ``max_concurrent_per_key`` is the per-partition budget (``None`` no
    per-partition bound). It is only ever set on a ``round_robin`` queue, which
    is why ``mode`` travels with it: a partition budget is a unit of admission
    only under round-robin dispatch, so a reader acting on the cap needs the
    mode from the same row rather than from a second read that could describe a
    different moment.
    """

    name: str
    mode: QueueMode
    max_concurrent: int | None
    max_concurrent_per_key: int | None


#: The stored admission configuration of the queues a worker consumes. Absent
#: queues are absent from the result (they run on the defaults); a present row
#: is returned whether or not it is capped, because the caller needs its mode
#: and per-partition budget from the same read.
_QUEUE_ADMISSION_CONFIG_SQL_TEMPLATE = """\
SELECT name, mode, max_concurrent, max_concurrent_per_key
FROM "{schema}".queues
WHERE name = ANY($1)"""

#: One rotation slice of stored queue rows, each measured against its own
#: bucket. The measurement is structural — the bucket's index set against the
#: row set ``{0, ..., desired-1}`` — so it needs no notion of which rows are
#: held, and a bucket whose only surplus is a live holder's marked row
#: reports drift until that holder releases and its row leaves.
#:
#: A cleared cap (``NULL``) is measured as ``desired = 0``: any row left in
#: the bucket is drift. ``covered`` counts only active desired rows, so it
#: detects both a missing desired index and a surviving ``draining`` row that
#: a grow covers again (indices are persistent and never shift).
#:
#: The rotation: ``$2`` is the last queue examined by the previous batch, and
#: ``ORDER BY (q.name <= $2), q.name`` walks the names after it first, then
#: wraps to the beginning. A pass therefore covers every stored queue across
#: batches instead of re-examining the first ``LIMIT`` rows forever, and the
#: wrapped candidate list keeps the cursor position even when nothing drifted.
_QUEUE_CAP_DRIFT_SQL_TEMPLATE = """\
WITH candidate AS (
    SELECT q.name AS queue,
           coalesce(q.max_concurrent, 0) AS desired
    FROM "{schema}".queues q
    ORDER BY (q.name <= $2), q.name
    LIMIT $1
),
measured AS (
    SELECT c.queue,
           c.desired,
           (SELECT count(*)
            FROM "{schema}".reservation_slots rs
            WHERE rs.bucket_name = $3 || c.queue
              AND rs.slot_index < c.desired
              AND NOT rs.draining) AS covered,
           EXISTS (SELECT 1
                   FROM "{schema}".reservation_slots rs
                   WHERE rs.bucket_name = $3 || c.queue
                     AND rs.slot_index >= c.desired) AS excess
    FROM candidate c
)
SELECT queue, desired, covered <> desired OR excess AS drifted
FROM measured
ORDER BY (queue <= $2), queue"""


def _queue_partition_policies(
    queues: Iterable[str],
    configs: Mapping[str, QueueAdmissionConfig],
) -> dict[str, QueuePartitionPolicy]:
    """The partition half of one admission-config read for every requested queue.

    A requested queue with no stored row uses the defaults (``strict_fifo``, no
    per-partition budget). Publishing that known default lets the footgun warning
    distinguish it from a queue the worker does not consume or has not read yet.
    """
    policies = {
        queue: QueuePartitionPolicy(mode=DEFAULT_QUEUE_MODE, max_concurrent_per_key=None)
        for queue in queues
    }
    policies.update(
        {
            queue: QueuePartitionPolicy(
                mode=config.mode, max_concurrent_per_key=config.max_concurrent_per_key
            )
            for queue, config in configs.items()
        }
    )
    return policies


def warn_queue_partition_footguns(
    registry: RateLimitRegistry,
    queue: str,
    fairness_key: str | None,
) -> None:
    """Warn, at most once per queue per window, about the two silent footguns.

    Both are read from data the dispatch path already holds, the claimed row's
    ``fairness_key`` and the queue policy the last refresh published, so the
    check adds zero queries to the hot path and nothing to classify per job:

    - ``queue-fairness-key-ignored-on-strict-fifo``, a row carrying a fairness
      key on a ``strict_fifo`` queue. The key is silently inert there (claims
      are arrival-ordered), which is the senders' quiet assumption that tenants
      are isolated when they are not.
    - ``queue-round-robin-unkeyed-claims``, a row with no fairness key on a
      ``round_robin`` queue: every such row claims in the queue's single
      ``__null__`` partition, so the queue round-robins over one bucket and a
      per-partition budget would bind them all together.

    Neither line carries the fairness key (it can be a tenant identifier) and
    neither names the partition bucket; the queue is the operator's handle and
    the row's own dispatch log carries the job. The window is per queue and per
    footgun, bounded by the worker's configured queue set, so a fleet sending
    millions of misconfigured rows produces one line per queue every window.
    """
    policy = registry.queue_partition_policy(queue)
    if policy is None:
        return
    if fairness_key is None:
        if policy.mode != "round_robin":
            return
        event = "queue-round-robin-unkeyed-claims"
        detail = (
            "every unkeyed row on this round-robin queue claims in the single "
            "'__null__' partition, so fairness keys and any per-partition budget "
            "treat them as one tenant; set fairness_key at enqueue to partition "
            "the queue"
        )
    else:
        if policy.mode != "strict_fifo":
            return
        event = "queue-fairness-key-ignored-on-strict-fifo"
        detail = (
            "this queue claims in arrival order, so a row's fairness_key has no "
            "effect and no per-partition budget can bind; set the queue to "
            "round_robin (and max_concurrent_per_key) to partition it"
        )
    key = (event, queue)
    now = monotonic()
    last = _partition_footgun_warned.get(key)
    if last is not None and now - last < _QUEUE_PARTITION_FOOTGUN_LOG_WINDOW_S:
        return
    _partition_footgun_warned[key] = now
    logger.warning(event, kind="queue_partition_footgun", queue=queue, remedy=detail)


async def read_queue_admission_configs(
    conn: "ConnLike",
    queues: Sequence[str],
    *,
    schema: str,
) -> dict[str, QueueAdmissionConfig]:
    """The stored admission configuration of *queues*, ``queue -> config``.

    One query for the whole round: a worker re-reads this on every
    queue-control wake, and a per-queue read would multiply that by the fleet's
    queue count.

    Unknown queues are absent (they run on the defaults: ``strict_fifo``, no
    caps). Re-raises ``asyncpg.UndefinedColumnError`` when the ``queues``
    columns have not been migrated: that is a deployment mistake the caller
    reports, never a condition to paper over with an empty map (which would
    read as "every queue is uncapped" and silently drop the fleet's caps).
    """
    schema = require_schema(schema)
    if not queues:
        # A worker with no queues cannot have a cap; skip the round trip.
        return {}
    sql = _QUEUE_ADMISSION_CONFIG_SQL_TEMPLATE.format(schema=schema)
    rows = await conn.fetch(sql, list(queues))
    return {
        cast("str", row["name"]): QueueAdmissionConfig(
            name=cast("str", row["name"]),
            mode=cast("QueueMode", row["mode"]),
            max_concurrent=cast("int | None", row["max_concurrent"]),
            max_concurrent_per_key=cast("int | None", row["max_concurrent_per_key"]),
        )
        for row in rows
    }


def reconcile_queue_cap_registry(
    registry: RateLimitRegistry,
    queues: Iterable[str],
    configs: Mapping[str, QueueAdmissionConfig],
    *,
    lease: timedelta,
    schema: str,
) -> tuple[SlotSyncTarget, ...]:
    """Make *registry* hold exactly the queue-cap reservations *configs* declares.

    Every queue in *queues* ends the pass either capped (a reservation with
    the stored slot count) or uncapped (no reservation at all), which is what
    keeps dispatch — ``worker.dispatch._effective_reservations`` reads the
    registry — aligned with the table.

    A changed slot count REPLACES the entry rather than raising the way a
    duplicate ``register()`` does: the stored column is the single authority,
    and the change is the point. Jobs already in flight are unaffected — their
    ``ReservationHandle`` holds the reservation instance it acquired from, so
    their release runs against that instance's bucket.

    Returns one target per bucket the change requires: the cap's new slot set,
    or the drained (``slots=0``) state for a cleared cap. Empty means the
    registry already agreed with the table and no statement is owed.
    """
    targets: list[SlotSyncTarget] = []
    for queue in queues:
        bucket = queue_concurrency_reservation_name(queue)
        config = configs.get(queue)
        slots = None if config is None else config.max_concurrent
        if slots is None:
            if registry.unregister_queue_cap_reservation(bucket):
                targets.append(SlotSyncTarget.drained(bucket))
            continue
        reservation = ConcurrencyReservation(
            name=bucket,
            slots=slots,
            lease=lease,
            schema=schema,
        )
        if registry.upsert_queue_cap_reservation(reservation):
            targets.append(SlotSyncTarget.of(reservation))
    return tuple(targets)


async def refresh_subscribed_queue_caps(
    pool: "asyncpg.Pool",
    registry: RateLimitRegistry,
    queues: Sequence[str],
    *,
    lease: timedelta,
    schema: str,
    acquire_timeout: float | None,
) -> tuple[SlotSyncTarget, ...]:
    """One refresh pass on one checked-out connection: read, apply, reconcile.

    A successful pass returns with the registry and every changed bucket
    aligned. Each queue is reconciled and synced on its own — a bucket's
    slot write commits independently — so a failure mid-pass reverts only
    the queue whose write did not land: buckets already committed in
    PostgreSQL keep their new registry entries (reverting those would
    decouple the registry from committed truth, and the next pass would
    skip re-syncing them), while the failed and unattempted queues return
    to their pre-pass state for the next wake to retry. A pass that
    changed nothing issues the read alone: ``queue_control_channel`` also
    carries pauses and mode changes, and those owe the slot table no write.

    *acquire_timeout* bounds the checkout (``None`` waits unboundedly, which a
    saturated pool turns into a hang); every worker caller passes its
    dispatcher command timeout.

    The same read also publishes each requested queue's per-partition policy
    (mode + budget, with defaults for an absent row) onto the registry, which
    is what lets admission enforce the budget with no query of its own. That update lands first and stands even if
    a later slot write fails: the policy is a cache of committed table state,
    and every partition reconcile it feeds is authority-fenced, so a policy
    that is newer than a failed cap write can only make the next reconcile
    more accurate.
    """
    async with pool.acquire(timeout=acquire_timeout) as conn:
        configs = await read_queue_admission_configs(conn, queues, schema=schema)
        registry.set_queue_partition_policies(_queue_partition_policies(queues, configs))
        applied_targets: list[SlotSyncTarget] = []
        for queue in queues:
            bucket = queue_concurrency_reservation_name(queue)
            old = registry.get_reservation(bucket) if registry.has_reservation(bucket) else None
            try:
                targets = reconcile_queue_cap_registry(
                    registry, (queue,), configs, lease=lease, schema=schema
                )
                if targets:
                    await sync_slots_with_conn(conn, targets, schema=schema)
            except BaseException:
                # The registry is the next pass's change detector. Reverting
                # only THIS queue leaves committed buckets' entries in place
                # (their slot rows are already the new truth) and restores the
                # failed one so its write is retried rather than looking
                # applied merely because its registry moved.
                if old is None:
                    registry.unregister_queue_cap_reservation(bucket)
                else:
                    registry.upsert_queue_cap_reservation(old)
                raise
            applied_targets.extend(targets)
    return tuple(applied_targets)


async def reconcile_drifted_queue_caps(
    conn: "ConnLike",
    *,
    batch_size: int,
    after: str,
    schema: str,
    statement_timeout_ms: int,
) -> tuple[int, str]:
    """Reconcile one bounded rotation slice of stored queue caps on *conn*.

    Returns ``(buckets_reconciled, next_cursor)``. The write set is bounded by
    *batch_size* buckets whatever the backlog, and each drifted bucket is
    reconciled in its OWN short transaction under a server-side
    ``statement_timeout`` (:func:`~taskq.backend._txn_gucs.bounded_batch_gucs`),
    so a wide backlog can neither hold one long transaction open nor spend the
    whole batch's budget on its first bucket. The drift measurement is a read:
    it runs outside those transactions.

    *after* is the rotation cursor: the last queue examined by the previous
    batch (``""`` to start at the beginning). The cursor advances even when
    nothing drifted, so a bucket whose surplus is a live holder's marked row —
    drift the reconcile cannot retire until that holder releases — occupies a
    slice once per rotation instead of starving the queues behind it.
    """
    sql = _QUEUE_CAP_DRIFT_SQL_TEMPLATE.format(schema=require_schema(schema))
    candidates = await conn.fetch(sql, batch_size, after, QUEUE_CONCURRENCY_PREFIX)
    if not candidates:
        return 0, after
    targets: list[SlotSyncTarget] = []
    for row in candidates:
        if not row["drifted"]:
            continue
        bucket = queue_concurrency_reservation_name(cast("str", row["queue"]))
        desired = int(row["desired"])
        targets.append(
            SlotSyncTarget(name=bucket, slots=desired)
            if desired
            else SlotSyncTarget.drained(bucket)
        )
    for target in targets:
        async with bounded_batch_gucs(
            conn, statement_timeout_ms=statement_timeout_ms, statement_count=1
        ):
            await sync_slots_with_conn(conn, [target], schema=schema)
    return len(targets), cast("str", candidates[-1]["queue"])


async def _park_until_woken(
    wake: asyncio.Event,
    shutdown: asyncio.Event,
    timeout: float,  # noqa: ASYNC109  # Why: the bound is the loop's own poll interval, a per-call deadline like every tick wait in this package, not an enclosing asyncio.timeout scope.
) -> None:
    """Park until the queue-config wake, shutdown, or the fallback interval.

    Both signals matter and they are separate events: a loop waiting on the
    wake alone would ignore SIGTERM for up to a whole interval (the worker's
    TaskGroup then waits that park out), and one waiting on shutdown alone
    would sleep through every notification.
    """
    waiters = [asyncio.create_task(wake.wait()), asyncio.create_task(shutdown.wait())]
    try:
        await asyncio.wait(waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for waiter in waiters:
            if not waiter.done():
                waiter.cancel()
        for waiter in waiters:
            await reap_cancelled_child(waiter)


async def queue_config_refresh_loop(
    deps: "WorkerDeps",
    backend: "Backend",
    registry: RateLimitRegistry,
    shutdown: asyncio.Event,
) -> None:
    """Keep this worker's queue-cap reservations live.

    Wakes on every ``queue_control_channel`` notification (the subscription
    rides the listener the worker already runs, so it costs no extra
    PostgreSQL connection), on the listener's reconnect backfill, and on the
    ``queue_cap_refresh_interval`` fallback poll, then re-reads the stored
    caps and applies them. The table is the authority; the wake is only a
    "look now" hint, which is why a missed notification costs latency and
    never a wrong cap.

    A transient PostgreSQL failure is a warning and the next wake retries it;
    an error outside that set feeds :class:`UnexpectedLoopErrorGuard`, so a
    real defect ends the process instead of leaving a worker quietly serving
    caps that stopped matching the database.
    """
    settings = deps.settings
    queues = settings.queues
    lease = timedelta(seconds=settings.lock_lease)
    interval = float(settings.queue_cap_refresh_interval)
    guard = UnexpectedLoopErrorGuard("worker.queue_cap_refresh")
    # Read once per loop, not per exception: on a split-DSN deployment the
    # dispatcher pool has its own non-pooler endpoint, so the operator's
    # TASKQ_PG_IS_POOLED declaration must not be applied to it blindly.
    pooled = role_reaches_pooler(settings, direct_role=True)
    subscribe = getattr(backend, "subscribe_queue_control_wake", None)

    async with contextlib.AsyncExitStack() as stack:
        if callable(subscribe):
            wake = await stack.enter_async_context(
                cast(
                    "contextlib.AbstractAsyncContextManager[asyncio.Event]",
                    subscribe(),
                )
            )
        else:
            # A backend with no queue-configuration wake keeps the fallback
            # poll: the loop still converges, on its own cadence.
            wake = asyncio.Event()
        logger.info(
            "queue-cap-refresh-start",
            kind="queue_cap_refresh_start",
            queues=queues,
            poll_interval=interval,
        )
        try:
            while not shutdown.is_set():
                deps.liveness.tick("queue_config_refresh", period=interval)
                # Cleared BEFORE the pass: everything committed before the
                # clear is answered by the pass's own read (it runs after),
                # and a notification landing while the pass runs survives as
                # exactly one follow-up pass.
                wake.clear()
                try:
                    changed = await refresh_subscribed_queue_caps(
                        deps.dispatcher_pool,
                        registry,
                        queues,
                        lease=lease,
                        schema=settings.schema_name,
                        acquire_timeout=settings.dispatcher_command_timeout,
                    )
                except Exception as exc:
                    # Transient shapes (a pool checkout timeout, a failover, a
                    # server-side cancel) are the next wake's work; anything
                    # else is a defect that must not be retried forever.
                    if is_transient_pg_error(exc, pooled=pooled):
                        logger.warning(
                            "queue-cap-refresh-transient",
                            kind="queue_cap_refresh_transient",
                            error=repr(exc),
                            error_type=type(exc).__name__,
                        )
                    else:
                        guard.unexpected(exc)
                else:
                    guard.ok()
                    if changed:
                        logger.info(
                            "queue-cap-refresh-applied",
                            kind="queue_cap_refresh_applied",
                            # bucket name -> its new slot count; 0 is a cap
                            # cleared to unlimited, whose bucket now drains.
                            buckets={target.name: target.slots for target in changed},
                        )
                await _park_until_woken(wake, shutdown, interval)
        finally:
            deps.liveness.forget("queue_config_refresh")
            logger.info("queue-cap-refresh-stop", kind="queue_cap_refresh_stop")
