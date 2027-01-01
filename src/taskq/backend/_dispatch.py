"""Dispatch operations for PostgresBackend.

``dispatch_batch`` and its queue-config resolver live here as module-level
functions.  :class:`~taskq.backend.postgres.PostgresBackend` methods
are thin wrappers that delegate.

The worker-side :class:`QueueStateCache` also lives here, next to the
:func:`_resolve_queue_states_by_queue` resolver it caches, and the
queue-writing operator seams reach it through
:func:`invalidate_queue_state_caches` rather than holding a backend
reference, worker → backend is the correct layer direction.
"""

import asyncio
import sys
import time
import weakref
from collections.abc import Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, cast
from uuid import UUID

import asyncpg

from taskq._json import sanitize_nul_str
from taskq.backend._claim_cursor import ClaimCursor
from taskq.backend._dispatch_sql import (
    dispatch_batch as dispatch_batch_helper,
)
from taskq.backend._protocol import (
    QUEUE_MODES,
    ConnLike,
    JobId,
    JobRow,
    QueueMode,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule lives with QueueName; a second copy here would drift from the reservation-namespace ban it encodes.
)
from taskq.backend._records import (
    _job_row_from_record,
)
from taskq.backend._sql_fragments import claim_cursor_exempt_row
from taskq.backend._sql_templates import SqlTemplates
from taskq.connections import (
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the one bounded acquire/release helper; the all-paused resolve rides it so a paused-queue check cannot park on a dead pool connection.
    _bounded_release,  # pyright: ignore[reportPrivateUsage]  # Why: the one bounded pool release (bounded reset, never raises); the dispatch round acquires explicitly to time its wait, so it borrows only the release half.
)
from taskq.constants import (
    MAX_QUEUE_MAX_CONCURRENT,
    require_schema,
)
from taskq.exceptions import BudgetedDispatchError, CorruptJobDataError
from taskq.obs import (
    BudgetedDispatchStage,
    get_logger,
    record_budgeted_dispatch_duration,
    record_budgeted_dispatch_failure,
    record_corrupt_dispatch_row,
    record_dispatch_duration,
    record_dispatch_failure,
    record_pool_acquire_duration,
)
from taskq.obs._redact_exc import safe_exception_message
from taskq.queue_capacity import (
    BudgetedDispatchState,
    BudgetedPassStage,
    QueueCapacityBudgets,
    execute_budgeted_round,
)
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.ratelimit.reservation import SlotSyncTarget, sync_slots_with_conn

logger = get_logger(__name__)

__all__ = [
    "QUEUE_STATE_CACHE_TTL_SECONDS",
    "QueueState",
    "QueueStateCache",
    "_dispatch_batch",
    "_dispatch_budgeted",
    "_paused_queues",
    "_resolve_queue_modes",
    "_retiring_queues",
    "invalidate_queue_state_caches",
    "set_queue_max_concurrent",
    "set_queue_max_concurrent_per_key",
    "set_queue_mode",
    "set_queue_paused",
    "set_queue_retiring",
]


QUEUE_STATE_CACHE_TTL_SECONDS: Final[float] = 30.0
"""How long a worker-side queue-state resolution stays fresh.

Bounds the trade the cache makes: a queue-config change (a mode flip,
strict_fifo ↔ round_robin, or a pause/resume) reaches an out-of-band
worker within this many seconds, and in exchange the per-dispatch-round
resolve statement disappears, a notify-driven fleet dispatches many
times per second, so the round trip it removes is paid far more often
than the staleness it can cause. A stale state is never a correctness
hole: the dispatch statement itself reads ``queues.paused_at`` (see
``_dispatch_sql._QUEUE_PAUSED_GATE_SQL``) and a stale mode is a bounded
fairness degradation, the strict-FIFO variant being the round-robin CTE
with no-op fairness ranks, so a batch dispatched under a stale strict
mode still admits and orders by priority/scheduled_at, only cohort
interleaving waits out the TTL. Deliberately several times the notify
fallback poll cadence (notify_poll_interval, 5 s at the default): a TTL
equal to that cadence expires on the same jittered boundary the idle
poll arrives on, so about half of a fleet's idle polls missed the cache
and re-ran the ``queues`` read. 30 s keeps the resolve off the idle poll
path entirely while a change still lands inside one dispatch round of
the next refill.
"""

_live_queue_state_caches: "weakref.WeakSet[QueueStateCache]" = weakref.WeakSet()
"""Every cache a live backend instance owns, so the queue-ops seam can
clear them all without holding backend references. Weak: a backend's
cache must not outlive (or keep alive) the backend that owns it."""

_MAX_DISPATCH_WINDOW_EXPANSIONS: Final[int] = 3
"""How many times one dispatch round may widen its candidate window after
coming back empty.

Each expansion doubles the per-cohort candidate window
(``residual * oversample * 2**expansions``), so three expansions absorb a
transient lock-out by up to ``oversample * 8`` concurrent dispatchers on
one (actor, queue), 16 at the default oversample of 2, before the
round reports empty and defers to the next tick. The steady-state sizing
rule lives on ``WorkerSettings.dispatch_oversample``: an oversample at
or above the number of dispatchers polling the same (actor, queue) keeps
the common case expansion-free. The claim's own per-round bounds are
untouched, every re-run still admits at most ``limit_n`` rows, and each
candidate probe stays an ORDER BY + LIMIT index read whose cost is
independent of backlog depth, so expansion multiplies the round's
constant factor, never its depth coupling.
"""


@dataclass(frozen=True, slots=True)
class QueueState:
    """One queue's dispatch-relevant configuration.

    ``mode`` orders the round; ``paused`` gates it. One query against the
    same row resolves both, so the two can never describe different
    moments.
    """

    mode: QueueMode
    paused: bool


class QueueStateCache:
    """Per-backend-instance TTL cache of resolved queue configuration.

    Owned by one :class:`~taskq.backend.postgres.PostgresBackend`, the
    backend the worker's single dispatch loop dispatches through, so
    one worker's queue view never couples to another worker sharing the
    process (two workers, two schemas, two backends).

    It is an accelerator, never the authority: ``dispatch_batch`` encloses a
    round whose every queue is paused, and the dispatch statement's own
    ``NOT EXISTS ... paused_at`` gate stays the row's truth for any state
    this cache has not yet observed.

    Concurrency: the dispatch loop is single-per-worker, and no method
    here awaits, every mutation is one event-loop step, so entries are
    never observed torn and no lock is needed. Concurrent callers can
    race two misses into duplicate resolves; invalidation generations
    keep an older resolve from repopulating a cleared cache.

    Negative caching: a queue with no ``queues`` row is cached as
    ``strict_fifo``/running (the resolver's fallback) with the same TTL,
    an unconfigured queue must not re-pay the round trip every dispatch,
    or the commonest deployment (no rows at all, nothing in TaskQ seeds
    them) would get no benefit. A queue configured mid-flight is picked
    up within the TTL, or immediately via
    :func:`invalidate_queue_state_caches`.
    """

    def __init__(
        self,
        *,
        ttl_seconds: float = QUEUE_STATE_CACHE_TTL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ttl_seconds = ttl_seconds
        self._clock = clock
        self._entries: dict[str, tuple[QueueState, float]] = {}
        self._generation = 0
        _live_queue_state_caches.add(self)

    def resolved_states(self, queues: list[str]) -> dict[str, QueueState] | None:
        """Per-queue state for *queues* when every queue has a fresh
        entry, else ``None``, the caller resolves the whole list through
        the query (the fallback for unknown and expired queues alike) and
        stores the result.

        An empty *queues* list answers ``{}`` from the resolver's own
        empty-list contract, without a query.
        """
        if not queues:
            return {}
        now = self._clock()
        states: dict[str, QueueState] = {}
        for queue in queues:
            entry = self._entries.get(queue)
            if entry is None or now - entry[1] >= self._ttl_seconds:
                return None
            states[queue] = entry[0]
        return states

    @property
    def generation(self) -> int:
        """The invalidation generation a resolve must still match to store."""
        return self._generation

    def store(
        self,
        states_by_queue: dict[str, QueueState],
        *,
        expected_generation: int | None = None,
    ) -> None:
        """Record freshly resolved per-queue state, stamped now.

        Merges rather than replaces: a backend dispatching different
        queue lists keeps each list's entries without the others wiping
        them. A resolve that crossed invalidation is discarded instead of
        refilling the cleared cache with the older database snapshot.
        """
        if expected_generation is not None and expected_generation != self._generation:
            return
        now = self._clock()
        for queue, state in states_by_queue.items():
            self._entries[queue] = (state, now)

    def clear(self) -> None:
        """Drop every entry and invalidate any resolve already in flight."""
        self._generation += 1
        self._entries.clear()


def invalidate_queue_state_caches() -> int:
    """Clear every live queue-state cache in this process.

    Called wherever this process writes the ``queues`` table (queue ops,
    actor-queue moves, and actor deregistration's queue purge) and by the
    queue-control listener on every queue-config notification: the process
    that changed a queue must not keep serving it stale for a TTL.
    Returns the number of caches cleared, zero in a CLI-only process with
    no live backends, which is the common case (operators usually run
    queue ops out of process).
    """
    cleared = 0
    for cache in list(_live_queue_state_caches):
        cache.clear()
        cleared += 1
    return cleared


async def _paused_queues(
    dispatcher_pool: "asyncpg.Pool",
    queues: list[str],
    schema: str,
    *,
    acquire_timeout: float | None = None,
) -> set[str]:
    """The subset of *queues* whose ``queues`` row is paused, read
    authoritatively from the store on every call.

    Deliberately not served from :class:`QueueStateCache`: this is the
    operator-facing read half of the pause contract, and a caller asking
    "is this queue paused right now" must not be told the answer this
    process last observed up to a TTL ago (an out-of-band SQL pause, or a
    dropped queue-control LISTEN, leaves that cache arbitrarily stale).
    That is also the in-memory twin's exact-membership contract.

    A resolve failure propagates: a read that cannot answer must not
    silently report "nothing paused" (hiding a pause) or "everything
    paused" (withholding claims); either guess would change what a caller
    does.

    The dispatch round does not call this - it computes the claimable list
    from the queue-state resolve it already runs on its own connection (see
    :func:`_dispatch_batch`), so a round never pays a second pool checkout
    and keeps the cache on its hot path.
    """
    if not queues:
        return set()
    async with _bounded_checkout(
        dispatcher_pool, "paused_queues", acquire_timeout=acquire_timeout
    ) as conn:
        states_by_queue = await _resolve_queue_states_by_queue(conn, queues, schema)
    return {queue for queue, state in states_by_queue.items() if state.paused}


async def _claim_on_conn(
    conn: ConnLike,
    sql: SqlTemplates,
    dispatch_oversample: int,
    worker_id: UUID,
    claimable_queues: list[str],
    queue_modes: set[str],
    limit: int,
    lock_lease: timedelta,
    *,
    claim_cursor: ClaimCursor | None = None,
    queue_attr: str = "",
) -> list[JobRow]:
    """Execute one autocommit claim (with bounded window expansion) on *conn*."""
    effective_queue_attr = queue_attr or (claimable_queues[0] if claimable_queues else "")
    round_queues = set(claimable_queues)
    oversample = dispatch_oversample
    expansions = 0
    while True:
        round_bound: UUID | None = None
        if claim_cursor is not None and "round_robin" not in queue_modes:
            bounds = [b for q in claimable_queues if (b := claim_cursor.bound(q)) is not None]
            round_bound = min(bounds) if bounds else None
        if round_bound is not None:
            sql_stmt = sql.dispatch_strict_fifo_cursor
        else:
            sql_stmt = (
                sql.dispatch_round_robin
                if "round_robin" in queue_modes
                else sql.dispatch_strict_fifo
            )
        records = await dispatch_batch_helper(
            conn,
            sql=sql_stmt,
            queues=claimable_queues,
            limit_n=limit,
            worker_id=worker_id,
            lock_lease=lock_lease,
            oversample=oversample,
            claim_cursor=round_bound,
        )
        if records or expansions >= _MAX_DISPATCH_WINDOW_EXPANSIONS:
            break
        probe_started = time.monotonic()
        try:
            if round_bound is not None:
                probe_rows = await conn.fetch(
                    sql.dispatch_claimable_probe_cursor, claimable_queues, round_bound
                )
            else:
                probe_rows = await conn.fetch(sql.dispatch_claimable_probe, claimable_queues)
        except Exception:
            record_dispatch_duration(effective_queue_attr, time.monotonic() - probe_started)
            record_dispatch_failure(effective_queue_attr)
            raise
        if not probe_rows:
            break
        expansions += 1
        oversample = dispatch_oversample * (2**expansions)
        logger.debug(
            "dispatch-window-expansion",
            queues=claimable_queues,
            expansion=expansions,
            oversample=oversample,
        )
    if claim_cursor is not None and records:
        for rec in records:
            # Cursor-exempt rows never arm a cursor: unpinned re-pends
            # (assignment_routed, no override) keep their old ids, and
            # so do the pinned re-pends and retargeted/mismatched
            # overrides the cursor-exempt arm claims below the bound -             # advancing on their ids would misattribute the queue's
            # high-water mark to the retry/retarget stream instead of
            # the fresh producer stream the bound exists to bound. The
            # claimed row is running by now, so this is the status-free
            # claim_cursor_exempt_row provenance rule.
            if claim_cursor_exempt_row(
                queue=rec["queue"],
                queue_override=rec["queue_override"],
                assignment_routed=rec["assignment_routed"],
            ):
                continue
            rec_queue = rec["claimed_routing_queue"] or rec["queue"]
            if rec_queue in round_queues:
                claim_cursor.advance(rec_queue, rec["id"])
    return await _decode_claimed_rows(conn, sql, records, worker_id, effective_queue_attr)


async def _dispatch_batch(
    dispatcher_pool: "asyncpg.Pool",
    sql: SqlTemplates,
    dispatch_oversample: int,
    acquire_timeout: float,
    schema: str,
    worker_id: UUID,
    queues: list[str],
    limit: int,
    lock_lease: timedelta,
    *,
    queue_state_cache: QueueStateCache | None = None,
    claim_cursor: ClaimCursor | None = None,
) -> list[JobRow]:
    """Dispatch up to *limit* pending jobs from *queues*.

    When *queues* mixes ``strict_fifo`` and ``round_robin`` queues in a
    single call, the round-robin CTE variant is used for the whole batch
    (round-robin is a superset behaviour, strict_fifo queues still dispatch
    in priority/scheduled_at order, just with an extra no-op fairness_rank
    partition). This is silent by design elsewhere, so a debug log is
    emitted here to make the mode selection observable when queues are
    mixed unintentionally.

    *queue_state_cache* is the backend's worker-side queue-state cache: a hit
    removes the resolve statement from this round entirely, and an all-paused
    round ends before the pool checkout (nothing left to gate on a connection).
    The miss path re-resolves through the query and refills the cache.
    ``None`` keeps the pre-cache contract, resolve on every call, for
    standalone callers that want fresh resolution.

    A claim deliberately writes no ``job_events`` row. pending→running is
    the dispatcher's bookkeeping, not an outcome transition, and a claim
    is the one act every admission-denial cycle repeats, under the 429
    denial contract a denied job is claimed and rescheduled until capacity
    frees or its deadline expires, so a row per claim is precisely the
    unbounded-growth vector the aggregated denial counters on the job row
    (``snooze_count`` / ``rate_limit_blocked_count``) replaced. The
    transitions of record are the terminal writes and the sweep/cancel
    audit entries; the claim itself writes no row, so the jobs table cannot
    grow per claim. The claim's observability rides the ``kind='dispatch'``
    log line and OTEL span in ``_dispatch_sql.dispatch_batch``.

    One claimed row can still fail to DECODE (``_decode_claimed_rows``):
    a row whose jsonb columns hold garbage is terminally failed in the
    round with ``error_class='CorruptJobDataError'`` and the round's
    healthy rows still dispatch. That write is the exception to the
    no-job_events-rows rule on this path, and it is the row's terminal
    failure, not a claim record.
    """
    # Duplicate subscribed queue names must not fan out candidates in the
    # dispatch CTE: a repeated name multiplies the per-queue lateral rows and
    # spends the round's limit on duplicate identity-less candidates, while
    # the in-memory twin collapses the list via set(). Deduplicate once at the
    # round boundary, preserving first-seen order for queue_attr and cursors.
    queues = list(dict.fromkeys(queues))
    queue_attr = queues[0] if queues else ""
    # The round's claim-cursor bound: the oldest live per-queue cursor
    # among the round's queues (one scalar - the seek only materializes
    # from a plan-constant bound; a per-lateral variable bound was
    # measured to lose the Index Searches positioning and land at naive
    # cost). None when no round queue holds a live cursor, or the feature
    # is off: the plain renders run then. Per-queue isolation note: a
    # queue with no cursor never binds a round on its own; a queue with a
    # cursor binds the round at its own high-water mark, and any queue's
    # rows below the round's bound strand for at most one jitter reset
    # (the bounded trade backend/_claim_cursor.py documents).
    # The queues whose cursor this round may advance: the CLAIMABLE ones
    # (settled below, once the round's paused set is known). A paused queue
    # is not polled, so a re-pended row carrying its label must not move its
    # high-water mark - that would strand the queue's older rows after a
    # resume until the jitter reset.
    # Queue-state resolution (mode AND pause) rides the cache first, before
    # the pool checkout is even attempted: a warm all-paused round has
    # nothing left to say to the database, so it must not check a connection
    # out, pay a pool-acquire wait, or emit a pool-acquire observation. An
    # idle paused worker polls at the same cadence an idle running one does,
    # and a steady-state paused deployment polling forever with zero SQL is
    # exactly the shape that must stay free.
    states_by_queue = (
        queue_state_cache.resolved_states(queues) if queue_state_cache is not None else None
    )
    if (
        states_by_queue is not None
        and queues
        and not any(not state.paused for state in states_by_queue.values())
    ):
        logger.debug(
            "dispatch-skipped-all-paused",
            queues=queues,
            worker_id=str(worker_id),
        )
        return []
    # Autocommit, deliberately: the claim is one atomic UPDATE … RETURNING
    # whose row locks end with the statement, and nothing else in the round
    # needs a shared snapshot, the mode resolve and the claimable probe are
    # read-only, and an empty round holds no locks between iterations.
    # asyncpg sends begin and COMMIT as their own round trips, so a
    # transaction here only tripled the cost of every claim; the claim is
    # one statement, so autocommit already gives it all the atomicity it
    # needs.
    # The pool acquire is the round's first stage, and its wait (the part
    # that can raise) happens on the context manager's __aenter__, so it is
    # acquired explicitly and released in the finally below. The wait is a
    # different quantity from the SQL latency the sibling stages feed
    # taskq.dispatch.duration with, so it gets its own histogram; the
    # failure counter is round-scoped and records here as it does for the
    # resolve, the probe, and the claim.
    acquire_started = time.monotonic()
    pool_ctx = dispatcher_pool.acquire(timeout=acquire_timeout)
    # asyncpg's acquire() is both awaitable and an async context manager, and the
    # two release through different paths. Pick the release path from the shape
    # actually returned, matching _bounded_checkout.
    awaitable_acquire = isinstance(pool_ctx, Awaitable)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the stubs type acquire() as always-awaitable; the else arm exists for stand-in pools that model only the context-manager half.
    pool_cm: AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy] | None = (
        None
        if awaitable_acquire
        else cast("AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy]", pool_ctx)
    )
    try:
        conn: asyncpg.pool.PoolConnectionProxy = (
            await pool_ctx if pool_cm is None else await pool_cm.__aenter__()
        )
    except asyncio.CancelledError:
        record_pool_acquire_duration(queue_attr, time.monotonic() - acquire_started)
        raise
    except Exception:
        record_pool_acquire_duration(queue_attr, time.monotonic() - acquire_started)
        record_dispatch_failure(queue_attr)
        raise
    # The wait ended in a connection: record it here too. A completed
    # wait is still a wait: the pool-exhausted pod whose multi-second
    # waits eventually succeed (the case the histogram exists to make
    # visible) runs its SQL only after the wait, and only this record
    # separates the two quantities in the metric stream.
    record_pool_acquire_duration(queue_attr, time.monotonic() - acquire_started)
    try:
        try:
            if states_by_queue is None:
                resolve_generation = (
                    queue_state_cache.generation if queue_state_cache is not None else None
                )
                # Queue-state resolution (mode AND pause) runs before the
                # dispatch CTE is issued, so a failure here never reaches the
                # dispatch helper's own telemetry. Recording the round here
                # keeps the whole failure class visible: a producer whose
                # every round dies resolving queue state is otherwise silent
                # on every metric, and reads exactly like a pod polling an
                # idle queue.
                resolve_started = time.monotonic()
                try:
                    states_by_queue = await _resolve_queue_states_by_queue(conn, queues, schema)
                except Exception:
                    record_dispatch_duration(queue_attr, time.monotonic() - resolve_started)
                    record_dispatch_failure(queue_attr)
                    raise
                if queue_state_cache is not None:
                    queue_state_cache.store(
                        states_by_queue,
                        expected_generation=resolve_generation,
                    )
            # The round's CLAIMABLE queues: the same resolve that picks the SQL
            # variant also carries each queue's pause flag, so the round hands
            # the statement only the unpaused names (a paused queue's index
            # range is never entered at all) and ends an all-paused round
            # without issuing a claim. Both are accelerators over the
            # statement's own `queues.paused_at` gate, which stays the
            # authority for a queue this process has not observed yet.
            claimable_queues = (
                [queue for queue in queues if not states_by_queue[queue].paused] if queues else []
            )
            if queues and not claimable_queues:
                # Debug, not info: an idle all-paused worker polls at the same
                # cadence an idle unpaused one does, so info here would be the
                # same per-poll noise the empty-round dispatch log avoids.
                #
                # Only the cold-cache (or cacheless) round reaches this arm:
                # the warm all-paused round already returned before the
                # checkout. The connection was unavoidable here because the
                # pause state was not known until the resolve ran.
                logger.debug(
                    "dispatch-skipped-all-paused",
                    queues=queues,
                    worker_id=str(worker_id),
                )
                return []
            # Only queues actually polled participate in the mode decision.
            # A paused round-robin row must not change a running strict-FIFO
            # round or disable its claim cursor. The empty-list fallback is
            # the resolver's own strict-FIFO contract.
            queue_modes = {states_by_queue[queue].mode for queue in claimable_queues} or {
                "strict_fifo"
            }
            if len(queue_modes) > 1:
                logger.debug(
                    "dispatch-mixed-queue-modes",
                    queues=claimable_queues,
                    modes=sorted(queue_modes),
                    selected_sql="round_robin",
                )
            rows = await _claim_on_conn(
                conn,
                sql,
                dispatch_oversample,
                worker_id,
                claimable_queues,
                queue_modes,
                limit,
                lock_lease,
                claim_cursor=claim_cursor,
                queue_attr=queue_attr,
            )
            # Claims deliberately write no job_events rows (see this
            # function's docstring above): the dispatch log line and otel
            # span carry the observability.
        except asyncpg.exceptions.InternalClientError:
            # A server-side abort (a 1ms statement_timeout is the sharpest
            # case) can land in the driver's own protocol handling instead
            # of the statement's: the connection is then left mid-operation
            # (asyncpg reports it as a protocol desync, an
            # InternalClientError whose message numbers an internal state)
            # and every later acquire on it wedges the pool: the same
            # opaque error repeats every round until the worker stalls.
            # This round is autocommit, so asyncpg's release
            # taint logic never discards the connection on our exit:
            # terminate it explicitly; the pool's release drops a closed
            # connection and grows a replacement on the next acquire. The
            # error itself propagates: the producer's transient/loud
            # classification is unchanged.
            conn.terminate()
            raise
    finally:
        # Release the checked-out connection on every body exit, normal or
        # exceptional. The acquire is explicit because its wait is metered;
        # the release goes through the bounded release so a release that hangs
        # on a parked/dead connection cannot turn an already-committed claim
        # into a round error whose retry duplicates the claimed rows. A
        # context-manager-only stand-in pool has no release to bound; the
        # context's own exit is used verbatim (the same arm _bounded_checkout
        # documents - unreachable for a real asyncpg pool).
        if pool_cm is None:
            await _bounded_release(dispatcher_pool, conn, "dispatch")
        else:
            await pool_cm.__aexit__(*sys.exc_info())
    return rows


@dataclass(slots=True)
class _BudgetedRoundTrace:
    """Mutable stage/queue tracker shared with the per-queue claim callback."""

    stage: BudgetedDispatchStage = "acquire"
    failing_queue: str | None = None


async def _dispatch_budgeted(
    dispatcher_pool: "asyncpg.Pool",
    sql: SqlTemplates,
    dispatch_oversample: int,
    acquire_timeout: float,
    schema: str,
    worker_id: UUID,
    *,
    capacity: int,
    budgets: QueueCapacityBudgets,
    state: BudgetedDispatchState,
    candidate_queues: Sequence[str] | None,
    lock_lease: timedelta,
    queue_state_cache: QueueStateCache | None = None,
    claim_cursor: ClaimCursor | None = None,
) -> list[JobRow]:
    """Single-checkout, two-pass work-conserving budgeted dispatch.

    Acquires **one** dispatcher-pool connection per round and issues
    independent autocommit per-queue claims (never wrapping multiple queues in
    a single transaction). Idle reserved slots are strictly non-borrowable.

    * **Zero-checkout fast paths:** returns immediately with no pool checkout
      when ``capacity <= 0``, no candidate queue can claim any slot, or all
      candidate queues are cached-paused.
    * **Pass 1:** upfront pure-Python reserved + DRR elastic allocation
      followed by bounded per-queue autocommit claims via ``_claim_on_conn``
      (each queue executes its claim and up to three bounded window-expansion
      probes if contended).
    * **Pass 2:** at most one bounded shortfall redistribution pass on the
      same checkout when ``unused_elastic > 0`` and eligible queues remain.
    * **Partial-claim preservation:** if a later queue claim raises after
      earlier queues committed rows, raises :class:`BudgetedDispatchError`
      carrying the already-committed rows so the caller can register/enqueue
      them before error handling.
    """
    policy = budgets.policy
    requested_queues = state.begin_round(policy, candidate_queues)

    if (
        capacity <= 0
        or not requested_queues
        or budgets.max_claimable_for(requested_queues, capacity=capacity) <= 0
    ):
        state.idle_probed_queues.clear()
        return []

    # Check warm queue-state cache before paying for a pool checkout.
    # Paused queues are reset here ONLY on early returns before checkout;
    # rounds that proceed to checkout reset paused queues once in the main loop
    # below so DRR cursor advancement is identical for warm and cold caches.
    states_by_queue = (
        queue_state_cache.resolved_states(requested_queues)
        if queue_state_cache is not None
        else None
    )
    if states_by_queue is not None:
        unpaused_cached = [q for q in requested_queues if not states_by_queue[q].paused]
        if not unpaused_cached:
            for q in requested_queues:
                state.reset_queue(q, policy.queues)
            state.idle_probed_queues.clear()
            logger.debug(
                "dispatch-skipped-all-paused",
                queues=requested_queues,
                worker_id=str(worker_id),
            )
            return []
        if budgets.max_claimable_for(unpaused_cached, capacity=capacity) <= 0:
            for q in requested_queues:
                if states_by_queue[q].paused:
                    state.reset_queue(q, policy.queues)
            state.idle_probed_queues.clear()
            return []

    queue_attr = requested_queues[0]
    round_started = time.monotonic()
    trace = _BudgetedRoundTrace()

    acquire_started = time.monotonic()
    pool_ctx = dispatcher_pool.acquire(timeout=acquire_timeout)
    awaitable_acquire = isinstance(pool_ctx, Awaitable)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: stubs type acquire() as always-awaitable; else arm serves context-manager-only test pools.
    pool_cm: AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy] | None = (
        None
        if awaitable_acquire
        else cast("AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy]", pool_ctx)
    )
    try:
        conn: asyncpg.pool.PoolConnectionProxy = (
            await pool_ctx if pool_cm is None else await pool_cm.__aenter__()
        )
    except asyncio.CancelledError:
        record_pool_acquire_duration(queue_attr, time.monotonic() - acquire_started)
        record_budgeted_dispatch_duration(time.monotonic() - round_started)
        raise
    except Exception:
        record_pool_acquire_duration(queue_attr, time.monotonic() - acquire_started)
        record_dispatch_failure(queue_attr)
        record_budgeted_dispatch_failure(stage="acquire")
        record_budgeted_dispatch_duration(time.monotonic() - round_started)
        raise

    record_pool_acquire_duration(queue_attr, time.monotonic() - acquire_started)

    claimed_rows: list[JobRow] = []
    try:
        try:
            if states_by_queue is None:
                trace.stage = "resolve_state"
                resolve_generation = (
                    queue_state_cache.generation if queue_state_cache is not None else None
                )
                resolve_started = time.monotonic()
                try:
                    states_by_queue = await _resolve_queue_states_by_queue(
                        conn, list(policy.queues), schema
                    )
                except Exception:
                    record_dispatch_duration(queue_attr, time.monotonic() - resolve_started)
                    record_dispatch_failure(queue_attr)
                    raise
                if queue_state_cache is not None:
                    queue_state_cache.store(
                        states_by_queue,
                        expected_generation=resolve_generation,
                    )

            resolved_states = states_by_queue
            claimable_queues: list[str] = []
            for q in requested_queues:
                if resolved_states[q].paused:
                    state.reset_queue(q, policy.queues)
                else:
                    claimable_queues.append(q)

            if not claimable_queues:
                state.idle_probed_queues.clear()
                logger.debug(
                    "dispatch-skipped-all-paused",
                    queues=requested_queues,
                    worker_id=str(worker_id),
                )
                return []

            async def _claim_queue(
                queue: str,
                limit: int,
                pass_stage: BudgetedPassStage,
            ) -> list[JobRow]:
                trace.stage = pass_stage
                trace.failing_queue = queue
                rows = await _claim_on_conn(
                    conn,
                    sql,
                    dispatch_oversample,
                    worker_id,
                    [queue],
                    {resolved_states[queue].mode},
                    limit,
                    lock_lease,
                    claim_cursor=claim_cursor,
                    queue_attr=queue,
                )
                claimed_rows.extend(rows)
                return rows

            return await execute_budgeted_round(
                budgets=budgets,
                state=state,
                claimable_queues=claimable_queues,
                capacity=capacity,
                claim_queue=_claim_queue,
            )
        except Exception as exc:
            if isinstance(exc, asyncpg.exceptions.InternalClientError):
                conn.terminate()
            record_budgeted_dispatch_failure(stage=trace.stage)
            if (
                trace.stage in ("pass1", "pass2")
                and claimed_rows
                and trace.failing_queue is not None
            ):
                raise BudgetedDispatchError(claimed_rows, trace.failing_queue, exc) from exc
            raise
    finally:
        record_budgeted_dispatch_duration(time.monotonic() - round_started)
        if pool_cm is None:
            await _bounded_release(dispatcher_pool, conn, "dispatch")
        else:
            await pool_cm.__aexit__(*sys.exc_info())


async def _decode_claimed_rows(
    conn: ConnLike,
    sql: SqlTemplates,
    records: list[Any],
    worker_id: UUID,
    queue_attr: str,
) -> list[JobRow]:
    """Convert the claimed records, failing a poisoned row terminally.

    The decode boundary sits after the claim statement has committed (the
    claim is one autocommit UPDATE...RETURNING), so a row whose jsonb
    columns decode to garbage has ALREADY cost its claim. Letting the
    decode exception escape here makes the whole round the producer loop's
    problem: the round raises ``JSONDecodeError`` unclassified, the
    unexpected-failure backstop counts it (and at its consecutive cap
    kills the worker), and the poisoned row itself is stuck claimed until
    the lease sweep reclaims it into the identical failure, a poison loop
    with no terminal state.

    So each row is decoded alone. A row that refuses to decode is failed
    TERMINALLY on the same connection through the standard fused
    ``mark_failed`` statement, ``error_class='CorruptJobDataError'``, the
    same attempt/claim_epoch fence every other terminal write uses, a
    ``job_attempts`` row and a ``state_change`` event included, so the
    failure is an honest job outcome a `job_events` reader sees, not a
    worker crash. The fail-write failing (a dead connection) degrades to
    a logged warning: the row stays claimed, the lease sweep reclaims it,
    and the next round's decode retries the write. Either way the round's
    remaining healthy rows dispatch, and the loop ticks on.
    """
    rows: list[JobRow] = []
    for rec in records:
        try:
            rows.append(_job_row_from_record(rec))
        except CorruptJobDataError as exc:
            await _fail_corrupt_claimed_row(conn, sql, rec, exc, worker_id, queue_attr)
    return rows


async def _fail_corrupt_claimed_row(
    conn: ConnLike,
    sql: SqlTemplates,
    rec: Any,
    exc: CorruptJobDataError,
    worker_id: UUID,
    queue_attr: str,
) -> None:
    """Write one corrupt claimed row's terminal failure, best-effort fenced.

    ``mark_failed``'s fence binds the claimed row's own attempt and
    claim_epoch from the record, so the write can only land on the row
    this round actually claimed. A no-op fence (the row moved underneath
    us between claim and decode, a cancel or sweep won) is fine: the row
    has an owner and its owner owns the outcome.
    """
    record_corrupt_dispatch_row(queue_attr, exc.column or "unknown")
    job_id: JobId | None = None
    try:
        job_id = rec["id"]
        matched = await conn.fetchrow(
            sql.mark_failed,
            job_id,
            worker_id,
            "CorruptJobDataError",
            sanitize_nul_str(safe_exception_message(exc)),
            None,  # error_traceback: a decode defect has none
            rec["progress_seq"],
            None,  # progress_state: keep whatever the row already holds
            rec["attempt"],
            rec["claim_epoch"],
        )
    except Exception as fail_exc:
        # The fail-write could not land (dead connection is the realistic
        # case). The row stays claimed; the lease sweep reclaims it and
        # the next round's decode retries this write. Swallowed, not
        # silenced: the warning names the row and both errors.
        logger.warning(
            "dispatch-corrupt-row-fail-write-failed",
            kind="dispatch_corrupt_row_fail_write_failed",
            job_id=str(job_id),
            column=exc.column,
            error=str(exc),
            fail_error_class=type(fail_exc).__name__,
            fail_error=str(fail_exc),
            queue=queue_attr,
        )
        return
    logger.warning(
        "dispatch-corrupt-row-failed",
        kind="dispatch_corrupt_row_failed",
        job_id=str(job_id),
        column=exc.column,
        error=str(exc),
        error_class="CorruptJobDataError",
        fenced=matched is not None,
        queue=queue_attr,
    )


_QUEUE_ROW_RETURNING: Final[str] = (
    "name, mode, max_concurrent, paused_at, max_concurrent_per_key, retiring_at"
)
"""The column list every queue setter returns, the projection
``worker.queue_ops.QueueRow`` reads. One spelling so a column added to the row
view cannot be returned by some setters and missed by others."""


async def set_queue_mode(
    conn: ConnLike,
    name: str,
    mode: str,
    *,
    schema: str,
) -> asyncpg.Record:
    """Set *name*'s dispatch ordering mode, creating the row if absent.

    Returns the stored queue row. UPSERT, not UPDATE: nothing in TaskQ seeds
    the ``queues`` table, so a plain UPDATE is a silent no-op on a fresh
    deployment and configuring fairness would appear to succeed while changing
    nothing.

    Fails closed with :class:`ValueError` when switching a queue to
    ``strict_fifo`` while it still carries a ``max_concurrent_per_key`` cap.
    A partition budget is only a unit of admission under round-robin dispatch,
    so the combination is unrepresentable (the ``queues_partition_cap_requires_round_robin``
    check constraint enforces the same rule at the storage boundary). The
    caller must clear the cap first, and this seam never clears it silently: a
    dropped tenant budget is a concurrency change nobody asked for.

    The refusal is decided by the write itself, not by a read before it: the
    ``ON CONFLICT ... WHERE`` clause drops the update when the stored row still
    carries a cap, and an empty ``RETURNING`` is the conflict. A concurrent cap
    write therefore cannot slip between a check and the flip, and the caller
    pays one round trip either way.

    The operator-grade seam: it validates *name* and *mode*, re-validates
    *schema* (asyncpg cannot bind an identifier), and invalidates every live
    queue-state cache so the next dispatch round re-reads the row.
    """
    _validate_queue_name(name)
    require_schema(schema)
    if mode not in QUEUE_MODES:
        msg = f"invalid queue mode {mode!r}; must be one of {', '.join(QUEUE_MODES)}"
        raise ValueError(msg)
    row = await conn.fetchrow(
        f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '  # Why: schema re-validated against _IDENT_RE immediately above; values are $n-bound.
        "ON CONFLICT (name) DO UPDATE SET mode = EXCLUDED.mode, "
        "updated_at = clock_timestamp() "
        "WHERE EXCLUDED.mode <> 'strict_fifo' "
        "OR queues.max_concurrent_per_key IS NULL "
        f"RETURNING {_QUEUE_ROW_RETURNING}",
        name,
        mode,
    )
    if row is None:
        msg = (
            f"queue {name!r} has a max_concurrent_per_key cap set, so it cannot "
            "switch to mode 'strict_fifo' while the cap stands; clear the cap "
            "first (set_queue_max_concurrent_per_key(..., None)) and then set "
            "the mode"
        )
        raise ValueError(msg)
    invalidate_queue_state_caches()
    return row


async def set_queue_paused(
    conn: ConnLike,
    name: str,
    paused: bool,
    *,
    schema: str,
) -> asyncpg.Record:
    """Pause (or resume) *name*'s queue row, creating it if absent.

    Returns the stored queue row. UPSERT for the same reason every other
    queue setter is one: nothing in TaskQ seeds the ``queues`` table, so a
    plain UPDATE is a silent no-op on any queue an operator has never
    configured.

    A repeated pause preserves the original instant: an operator controller
    that re-asserts `paused` every minute must not keep the forgotten-pause
    age reset at one minute, because that age is the whole point of storing
    a timestamp instead of a flag. Resume clears it.

    The operator-grade seam: it validates *name* through the same rule the
    rest of TaskQ applies to a queue name, and it invalidates every live
    queue-state cache in this process so the next dispatch round re-reads
    the row. Both obligations belong HERE rather than to each caller: the
    admin UI, the CLI and the protocol seam all write this one row, and a
    caller that forgot to invalidate would keep its own dispatch loop on the
    pre-write state for a whole TTL.

    *schema* is re-validated here rather than trusted from the caller, the
    same per-site rule every schema-interpolating helper in this module
    follows (architecture.md §Key Invariants 4): asyncpg cannot bind an
    identifier, so the name reaching the SQL below must be checked at the
    site that interpolates it.
    """
    _validate_queue_name(name)
    require_schema(schema)
    row = await conn.fetchrow(
        f'INSERT INTO "{schema}".queues (name, paused_at) VALUES '  # Why: schema re-validated against _IDENT_RE immediately above; values are $n-bound.
        "($1, CASE WHEN $2::boolean THEN clock_timestamp() ELSE NULL END) "
        "ON CONFLICT (name) DO UPDATE SET "
        "paused_at = CASE "
        "WHEN $2::boolean AND queues.paused_at IS NOT NULL THEN queues.paused_at "
        "WHEN $2::boolean THEN clock_timestamp() "
        "ELSE NULL END, "
        "updated_at = clock_timestamp() "
        f"RETURNING {_QUEUE_ROW_RETURNING}",
        name,
        paused,
    )
    assert row is not None  # RETURNING on an upsert always yields a row
    invalidate_queue_state_caches()
    return row


async def set_queue_retiring(
    conn: ConnLike,
    name: str,
    retiring: bool,
    *,
    schema: str,
) -> asyncpg.Record:
    """Mark (or unmark) *name*'s queue retiring, creating its row if absent.

    Returns the stored queue row. UPSERT for the same reason every queue setter
    is one: nothing in TaskQ seeds the ``queues`` table. A repeated retirement
    preserves the original instant so the retirement age never resets under a
    controller that re-asserts the state; unretiring clears it. The queue sync
    trigger takes the lifecycle lock exclusively during the UPSERT, after the
    queue row lock, matching raw SQL writers. An already-accepted transactional
    placement therefore commits or rolls back before retirement can complete.
    Invalidates every live queue-state cache in this process.
    """
    _validate_queue_name(name)
    require_schema(schema)
    row = await conn.fetchrow(
        f'INSERT INTO "{schema}".queues (name, retiring_at) VALUES '  # Why: schema re-validated against _IDENT_RE immediately above; values are $n-bound.
        "($1, CASE WHEN $2::boolean THEN clock_timestamp() ELSE NULL END) "
        "ON CONFLICT (name) DO UPDATE SET "
        "retiring_at = CASE "
        "WHEN $2::boolean AND queues.retiring_at IS NOT NULL THEN queues.retiring_at "
        "WHEN $2::boolean THEN clock_timestamp() "
        "ELSE NULL END, "
        "updated_at = clock_timestamp() "
        f"RETURNING {_QUEUE_ROW_RETURNING}",
        name,
        retiring,
    )
    assert row is not None  # RETURNING on an upsert always yields a row
    invalidate_queue_state_caches()
    return row


async def set_queue_max_concurrent(
    conn: ConnLike,
    name: str,
    max_concurrent: int | None,
    *,
    schema: str,
    if_unset: bool = False,
) -> asyncpg.Record:
    """Set (or clear, with ``None``) *name*'s leased-slot concurrency cap.

    Returns the stored queue row (plus ``seeded`` when ``if_unset=True``).

    When ``if_unset=True`` (seed when absent or currently ``NULL``):

    * ``max_concurrent=None`` is rejected with :class:`ValueError`.
    * Uses a single-transaction PostgreSQL 18 ``INSERT ... ON CONFLICT (name)
      DO UPDATE SET max_concurrent = COALESCE(queues.max_concurrent,
      EXCLUDED.max_concurrent) ... RETURNING ..., (OLD.name IS NULL OR
      OLD.max_concurrent IS NULL) AS seeded``.
    * Preserves any existing **non-``NULL``** cap; an absent row or an existing
      row whose ``max_concurrent`` is currently ``NULL`` (including one
      explicitly cleared to unlimited) is seeded with *max_concurrent*.
    * Runs ``sync_slots_with_conn`` against the **actual stored cap** when
      ``seeded`` is ``True``; when ``not seeded`` and the stored non-``NULL``
      cap differs from the seeded default, emits structured WARNING
      ``queue-max-concurrent-drift`` without overwriting the operator's cap.
    """
    _validate_queue_name(name)
    if isinstance(max_concurrent, bool):
        raise ValueError(
            f"max_concurrent must be an integer between 1 and {MAX_QUEUE_MAX_CONCURRENT} "
            f"or None, got {max_concurrent!r} (bool)"
        )
    if if_unset and max_concurrent is None:
        raise ValueError(
            "set_queue_max_concurrent(..., if_unset=True) requires a numeric "
            "max_concurrent (>= 1); passing max_concurrent=None with if_unset=True "
            "cannot seed a default cap"
        )
    if max_concurrent is not None and not 1 <= max_concurrent <= MAX_QUEUE_MAX_CONCURRENT:
        msg = (
            f"max_concurrent must be between 1 and {MAX_QUEUE_MAX_CONCURRENT} (the "
            "practical leased-slot ceiling; a queue needing more concurrent "
            "work belongs on NULL/unlimited plus per-actor controls) or None "
            "(NULL = uncapped), "
            f"got {max_concurrent!r}; an emergency drain to 0 belongs to "
            "actor_config.max_concurrent"
        )
        raise ValueError(msg)
    require_schema(schema)
    async with conn.transaction():
        bucket = queue_concurrency_reservation_name(name)
        if if_unset:
            row = await conn.fetchrow(
                f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, $2) '  # Why: schema re-validated against _IDENT_RE immediately above; values are $n-bound.
                "ON CONFLICT (name) DO UPDATE SET "
                "max_concurrent = COALESCE(queues.max_concurrent, EXCLUDED.max_concurrent), "
                "updated_at = CASE "
                "WHEN queues.max_concurrent IS NULL THEN clock_timestamp() "
                "ELSE queues.updated_at END "
                f"RETURNING {_QUEUE_ROW_RETURNING}, "
                "(OLD.name IS NULL OR OLD.max_concurrent IS NULL) AS seeded",
                name,
                max_concurrent,
            )
            assert row is not None  # RETURNING on an upsert always yields a row
            seeded = bool(row["seeded"])
            stored_cap: int | None = row["max_concurrent"]
            if seeded:
                assert stored_cap is not None
                await sync_slots_with_conn(
                    conn,
                    [SlotSyncTarget(name=bucket, slots=stored_cap)],
                    schema=schema,
                )
            elif stored_cap != max_concurrent:
                logger.warning(
                    "queue-max-concurrent-drift",
                    queue=name,
                    stored=stored_cap,
                    default=max_concurrent,
                    note=(
                        "queues.max_concurrent was already set, so if_unset=True "
                        "preserved the stored cap instead of overwriting it with "
                        "the seeded default"
                    ),
                )
        else:
            row = await conn.fetchrow(
                f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, $2) '  # Why: schema re-validated against _IDENT_RE immediately above; values are $n-bound.
                "ON CONFLICT (name) DO UPDATE SET max_concurrent = EXCLUDED.max_concurrent, "
                "updated_at = clock_timestamp() "
                f"RETURNING {_QUEUE_ROW_RETURNING}",
                name,
                max_concurrent,
            )
            assert row is not None  # RETURNING on an upsert always yields a row
            await sync_slots_with_conn(
                conn,
                [
                    SlotSyncTarget.drained(bucket)
                    if max_concurrent is None
                    else SlotSyncTarget(name=bucket, slots=max_concurrent)
                ],
                schema=schema,
            )
    invalidate_queue_state_caches()
    return row


async def set_queue_max_concurrent_per_key(
    conn: ConnLike,
    name: str,
    max_concurrent_per_key: int | None,
    *,
    schema: str,
) -> asyncpg.Record | None:
    """Set (or clear, with ``None``) *name*'s per-partition concurrency cap.

    Returns the stored queue row, or ``None`` for the one case that stores
    nothing: clearing on a queue that has no row at all.
    An absent row means the queue runs on the defaults (``strict_fifo``, no
    caps), so clearing its cap is an idempotent no-op and this seam does not
    manufacture a ``queues`` row to record it. The caller renders that case as
    the default queue view (``worker.queue_ops``).

    A non-``None`` cap is admitted only for a queue that already has a row in
    ``round_robin`` mode. An absent row defaults to ``strict_fifo``, and a
    partition budget is a unit of admission only under round-robin dispatch,
    so both cases raise :class:`ValueError` naming the fix. The guard is the
    write's own ``WHERE``, not a read before it: a row that does not exist, or
    exists in the wrong mode, is simply not updated, and an empty ``RETURNING``
    is the refusal. A concurrent mode flip therefore cannot land between a
    check and the write. The statement is an UPDATE and never an upsert: there
    is no case in which this seam may create a ``queues`` row.

    Clearing an existing cap updates the row (which fires the queue-control
    notification trigger), so the fleet learns about it on its next wake; the
    process that made the change also invalidates its own queue-state caches.
    A per-partition cap owns no ``reservation_slots`` bucket: partition buckets
    are created lazily by admission and reconciled against this stored value,
    so setting or clearing the cap owes the slot table no write here.
    """
    _validate_queue_name(name)
    if isinstance(max_concurrent_per_key, bool):
        raise ValueError(
            f"max_concurrent_per_key must be an integer between 1 and "
            f"{MAX_QUEUE_MAX_CONCURRENT} or None, got {max_concurrent_per_key!r} (bool)"
        )
    if max_concurrent_per_key is not None and not (
        1 <= max_concurrent_per_key <= MAX_QUEUE_MAX_CONCURRENT
    ):
        msg = (
            f"max_concurrent_per_key must be between 1 and {MAX_QUEUE_MAX_CONCURRENT} "
            f"(the practical leased-slot ceiling) or None (no per-partition cap), "
            f"got {max_concurrent_per_key!r}"
        )
        raise ValueError(msg)
    require_schema(schema)
    row = await conn.fetchrow(
        f'UPDATE "{schema}".queues SET max_concurrent_per_key = $2::integer, '  # Why: schema re-validated against _IDENT_RE immediately above; values are $n-bound.
        "updated_at = clock_timestamp() "
        "WHERE name = $1 "
        "AND ($2::integer IS NULL OR mode = 'round_robin') "
        f"RETURNING {_QUEUE_ROW_RETURNING}",
        name,
        max_concurrent_per_key,
    )
    if row is None:
        if max_concurrent_per_key is None:
            # The queue has no row: its cap is already absent, so there is
            # nothing to store and no notification to send.
            return None
        msg = (
            f"queue {name!r} must already have a queues row in mode 'round_robin' "
            "before a per-partition cap can be set; an absent queue defaults to "
            "'strict_fifo', where a partition budget would never bind. Set the "
            f"mode first (set_queue_mode({name!r}, 'round_robin'))"
        )
        raise ValueError(msg)
    invalidate_queue_state_caches()
    return row


async def _retiring_queues(
    dispatcher_pool: "asyncpg.Pool",
    queues: list[str],
    schema: str,
    *,
    acquire_timeout: float | None = None,
) -> set[str]:
    """The subset of *queues* currently retiring, read authoritatively.

    Same contract as :func:`_paused_queues`: never served from a cache, and
    a resolve failure propagates rather than guessing an empty set.
    """
    if not queues:
        return set()
    async with _bounded_checkout(
        dispatcher_pool, "retiring_queues", acquire_timeout=acquire_timeout
    ) as conn:
        require_schema(schema)
        rows = await conn.fetch(
            f'SELECT name FROM "{schema}".queues '  # Why: schema re-validated against _IDENT_RE immediately above; asyncpg cannot bind identifiers as parameters.
            "WHERE name = ANY($1) AND retiring_at IS NOT NULL",
            queues,
        )
    return {str(row["name"]) for row in rows}


async def _resolve_queue_states_by_queue(
    conn: ConnLike,
    queues: list[str],
    schema: str,
) -> dict[str, QueueState]:
    """Per-queue state for exactly *queues*, unknown queues defaulting to
    ``strict_fifo``/running, the shared query core for the state cache and
    the all-paused check.

    *schema* is re-validated here rather than trusted from the caller:
    it is interpolated into SQL (asyncpg cannot bind identifiers), and
    the public ``PostgresBackend.resolve_queue_modes`` static method
    accepts an arbitrary schema and a caller-supplied connection, so
    construction-time validation on the backend instance does not cover
    every reach of this module (architecture.md §Key Invariants 4).
    """
    require_schema(schema)
    if not queues:
        return {}
    rows = await conn.fetch(
        f'SELECT name, mode, paused_at FROM "{schema}".queues WHERE name = ANY($1)',  # Why: schema re-validated against _IDENT_RE immediately above; asyncpg cannot bind identifiers as parameters.
        queues,
    )
    states_by_queue: dict[str, QueueState] = {
        r["name"]: QueueState(mode=r["mode"], paused=r["paused_at"] is not None) for r in rows
    }
    return {q: states_by_queue.get(q, QueueState(mode="strict_fifo", paused=False)) for q in queues}


async def _resolve_queue_modes_by_queue(
    conn: ConnLike,
    queues: list[str],
    schema: str,
) -> dict[str, str]:
    """Per-queue modes for exactly *queues*, unknown queues defaulting to
    ``strict_fifo``, the set-returning public resolver's query core.
    """
    states_by_queue = await _resolve_queue_states_by_queue(conn, queues, schema)
    return {queue: state.mode for queue, state in states_by_queue.items()}


async def _resolve_queue_modes(
    conn: ConnLike,
    queues: list[str],
    schema: str,
) -> set[str]:
    """Return the set of distinct modes for *queues* from the queues table.

    Queues not present in the table default to ``strict_fifo``. Returns
    ``{"strict_fifo"}`` when all queues are strict FIFO, ``{"round_robin"}``
    when all are round-robin, or a mixed set. The caller selects the
    round-robin SQL variant when ``"round_robin"`` appears in the set.

    *schema* is re-validated here rather than trusted from the caller:
    this is also reachable as the public ``PostgresBackend.resolve_queue_modes``
    static method, which takes an arbitrary schema and a caller-supplied
    connection, so construction-time validation on the backend instance
    does not cover it (architecture.md §Key Invariants 4).
    """
    require_schema(schema)
    if not queues:
        return {"strict_fifo"}
    modes_by_queue = await _resolve_queue_modes_by_queue(conn, queues, schema)
    return set(modes_by_queue.values())
