"""Coalesced progress flush to Postgres, parked until a buffer goes dirty."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final
from uuid import UUID

import asyncpg
import structlog

from taskq._json import dumps_jsonb_str, embed_encoded
from taskq._reaper import reap_cancelled_child
from taskq._sql_render import render as shared_render
from taskq.constants import (
    require_schema,
)
from taskq.obs import record_progress_flush_failure
from taskq.progress._buffer import _ProgressBuffer
from taskq.worker._transient import UnexpectedLoopErrorGuard
from taskq.worker._watchdog import LoopLiveness

__all__ = ["_flush_buffer", "_flush_buffer_immediate", "_flush_dirty_set", "progress_flush_loop"]

_log: structlog.stdlib.BoundLogger = structlog.get_logger("taskq.progress._flush")

# Columnar unnest binding order shared by both flush surfaces, the
# tick's batched multi-row statement and the single-row immediate/crash
# statement (which binds one-element arrays). Keeping one list keeps the
# template's parameter positions and the two call sites from drifting.
_FLUSH_UNNEST_BINDING_ORDER: Final[tuple[str, ...]] = (
    "job_ids: list[UUID]",
    "seq_deltas: list[int]",
    "state_docs: list[str]",  # one JSON document per row, dumps_jsonb_str output
    "attempts: list[int]",  # per-row attempt epochs
    "worker_id: UUID",  # the loop-wide owner, the gate's scalar conjunct
)

# The bounded-batch doctrine: no flush statement ever
# carries more than this many rows, so every statement is short-lived and
# independently bounded, an all-in-one statement over the whole dirty set
# is the long-running-statement trap (it times out as a whole and stalls
# the tick). 32 rows keeps each UPDATE's lock footprint and runtime tiny
# while still amortising the round trip across many jobs.
_FLUSH_BATCH_ROWS: Final[int] = 32

# The tick's drain cap, at most this many bounded batches per tick, so a
# huge dirty set cannot monopolise the tick; the remainder drains on the
# next tick (the leader sweeps' incremental-commit discipline). 8 x 32 =
# 256 rows per tick at the 0.5 s coalesce cadence.
_FLUSH_MAX_BATCHES_PER_TICK: Final[int] = 8

# The slack a whole-tick deadline keeps under Detector 2's staleness
# budget: a tick may spend its entire budget and the loop still has this
# much room for the next coalesce sleep before the tick ages out.
_TICK_DEADLINE_MARGIN: Final[float] = 0.5

# The smallest whole-tick deadline the clamp hands out. Below this a tick
# cannot do useful work anyway, and the coalesce interval's own 0.1 s
# minimum is the floor the operator already owns.
_MIN_TICK_BUDGET: Final[float] = 0.1


# The flush UPDATE's template (the single-source-of-truth statement, the
# two call sites render it per schema through the shared render — the
# validated schema identifier is the only interpolated value, so the
# S608 rule's rationale rides here, never an inline f-string at a call
# site).
_FLUSH_UPDATE_SQL: Final[str] = (
    # Why: the schema is the only interpolated value, validated against
    # _IDENT_RE by the shared render before the substitution.
    'UPDATE "{schema}".jobs AS j '
    "SET progress_state = COALESCE(j.progress_state, '{}'::jsonb) || f.state_delta, "
    "    progress_seq   = j.progress_seq + f.seq_delta "
    "FROM unnest($1::uuid[], $2::int[], $3::jsonb[], $4::int[]) "
    "    AS f(job_id, seq_delta, state_delta, attempt) "
    "WHERE j.id = f.job_id "
    "  AND j.status = 'running' "
    "  AND j.locked_by_worker = $5::uuid "
    "  AND j.attempt = f.attempt "
    "RETURNING j.id, j.progress_seq"
)


def _tick_budget(
    coalesce_interval: float,
    liveness: LoopLiveness | None,
    acquire_timeout: float | None,
) -> float | None:
    """The whole-tick deadline for one flush tick, or ``None`` when unbounded.

    ``acquire_timeout`` bounds one PostgreSQL checkout, but a tick performs
    up to :data:`_FLUSH_MAX_BATCHES_PER_TICK` of them plus the statement
    work between, so a hung pool or a hung statement could stall the loop
    past Detector 2's staleness budget and get a healthy worker force
    exited. When ``liveness`` is wired the budget is therefore clamped so a
    tick that spends all of it still leaves the next coalesce sleep room
    inside the detector's budget:

    ``tick_budget + coalesce_interval <= staleness_budget - 0.4``

    A worker configured with a staleness budget at or below
    ``coalesce_interval + 0.5`` has no window to clamp into. Those settings
    stay valid (the coalesce sleep alone already sits inside the budget, so
    the configuration, not the clamp, is what would trip the detector); the
    tick keeps the plain ``acquire_timeout`` bound rather than rejecting
    the worker.
    """
    if acquire_timeout is None:
        return None
    if liveness is None:
        return acquire_timeout
    staleness_budget = max(coalesce_interval * liveness.grace_factor, liveness.stale_floor)
    if staleness_budget <= coalesce_interval + _TICK_DEADLINE_MARGIN:
        return acquire_timeout
    return min(
        acquire_timeout,
        max(_MIN_TICK_BUDGET, staleness_budget - coalesce_interval - _TICK_DEADLINE_MARGIN),
    )


def _flush_update_sql(schema: str) -> str:
    """Render the single-source-of-truth progress flush UPDATE.

    One statement carries a bounded batch of rows columnar-style, the
    unnest-array bulk-writer shape reduces the number of parameters
    and makes merge operations efficient (array-side operations merge
    per-row without row-by-row iteration), sized by ``_FLUSH_BATCH_ROWS``
    so no statement ever runs long. Each unnest row is
    fenced PER ROW (running + this worker + this attempt epoch) and
    merges PER ROW (monotone base + delta on ``progress_seq``,
    last-writer-wins ``||`` merge on ``progress_state``); a row whose
    fence does not match does not update and does not RETURN, so
    it can neither clobber a row it no longer owns nor fail the
    statement. Parameters, in order (see ``_FLUSH_UNNEST_BINDING_ORDER``):

      ``$1::uuid[]``   job ids, unique per statement: the tick flushes
                       dict keys (one buffer per job), and the immediate
                       path binds one row
      ``$2::int[]``    per-row ``progress_seq`` deltas
      ``$3::jsonb[]``  per-row ``progress_state`` merge documents
      ``$4::int[]``    per-row attempt epochs (the fence's epoch conjunct)
      ``$5::uuid``     the flushing worker, the loop-wide owner
    """
    return shared_render(_FLUSH_UPDATE_SQL, schema)


def _drop_fenced_out_buffer(
    progress_buffers: dict[UUID, _ProgressBuffer],
    job_id: UUID,
    buffer: _ProgressBuffer,
) -> None:
    """Drop a buffer whose row the gate fenced out.

    Identity-checked: a re-dispatch of the same job on this worker seeds
    a NEW buffer (a later attempt epoch) at the same dict key, and the
    stale epoch's no-op must not take the live buffer with it. An
    absent key (the consumer's finally block already removed the
    buffer) is a plain no-op.
    """
    if progress_buffers.get(job_id) is buffer:
        del progress_buffers[job_id]


def _state_document(buffer: _ProgressBuffer, snapshot_state: dict[str, object]) -> str:
    """Render a snapshot's ``progress_state`` merge document for the jsonb bind.

    A ``data`` dict that ``ctx.progress`` already encoded for its size cap
    is embedded as those bytes rather than walked again; the document is
    byte-identical either way (see :func:`taskq._json.embed_encoded`), and
    the jsonb NUL guard scans the embedded bytes exactly as it scans
    freshly encoded ones. The bytes are used only while the snapshot's
    ``data`` is the very dict they encode.
    """
    encoded = buffer.encoded_data
    if encoded is None or snapshot_state.get("data") is not encoded.source:
        return dumps_jsonb_str(snapshot_state)
    return dumps_jsonb_str({**snapshot_state, "data": embed_encoded(encoded.json)})


def _retire_flushed_snapshot(
    buffer: _ProgressBuffer,
    returned_seq: int,
    snapshot_delta: int,
    snapshot_state: dict[str, object],
) -> None:
    """Adopt the authoritative seq and retire only the snapshotted portion.

    A ctx.progress() call landing while the statement was suspended
    mutates ``buffer.pending_seq_delta`` / ``buffer.pending_state`` in
    place; retiring only what was actually flushed preserves that late
    update on top of the new base (seq stays monotone). A key re-written
    during the await (same or different value) survives the drop so the
    next flush picks it up. The encoded ``data`` bytes are released with
    the ``data`` entry they stood in for.
    """
    buffer.base_seq = returned_seq
    buffer.pending_seq_delta -= snapshot_delta
    for key, snapshotted_value in snapshot_state.items():
        if key in buffer.pending_state and buffer.pending_state[key] == snapshotted_value:
            del buffer.pending_state[key]
    if "data" not in buffer.pending_state:
        buffer.encoded_data = None
    buffer.dirty = buffer.pending_seq_delta != 0 or bool(buffer.pending_state)
    buffer.last_flush_at = asyncio.get_running_loop().time()


async def _flush_buffer(
    worker_pool: asyncpg.Pool,
    schema: str,
    job_id: UUID,
    worker_id: UUID,
    buffer: _ProgressBuffer,
    progress_buffers: dict[UUID, _ProgressBuffer],
    *,
    acquire_timeout: float | None = None,
) -> None:
    """Execute the flush UPDATE for one dirty buffer.

    The single-row form of the tick's batched statement: the same
    unnest-columnar template with one-element arrays, so the immediate
    (pre-terminal) and crash-flush paths carry the identical per-row
    fencing gate, running + this worker + this attempt epoch, and the
    identical per-row merge semantics.

    ``acquire_timeout`` bounds both the pool checkout and the flush
    statement wait, so a saturated pool or stalled statement fails this
    flush at that budget instead of parking the caller (which for the
    pre-terminal and crash paths runs inside ``shield_with_retrieval``, a
    detached task nothing else can cancel). ``None`` keeps asyncpg's
    unbounded wait, for a standalone caller with no worker settings.
    """
    sql = _flush_update_sql(schema)

    # Snapshot the delta and state we are about to flush *before* awaiting
    # the DB write (see _retire_flushed_snapshot for the lost-update
    # contract this preserves).
    snapshot_delta = buffer.pending_seq_delta
    snapshot_state = dict(buffer.pending_state)

    try:
        # The acquire is a pool-stage operation: a failure or exhaustion
        # here loses every job's flush this tick, not just this one's, so
        # it is labeled with the pool event/kind, the same taxonomy the
        # loop-level pool_getter handler uses, and must not be folded
        # into the per-job handler below. The statement runs in its own
        # try so only its failures count as per-job.
        async with worker_pool.acquire(timeout=acquire_timeout) as conn:
            try:
                async with asyncio.timeout(acquire_timeout):
                    row = await conn.fetchrow(
                        sql,
                        [job_id],
                        [snapshot_delta],
                        [_state_document(buffer, snapshot_state)],
                        [buffer.attempt],
                        worker_id,
                    )
            except Exception as exc:
                # A failed flush UPDATE loses only this job's progress
                # delta; the pool stages above lose every job's, hence
                # the distinct kinds and stage labels.
                error_class = type(exc).__name__
                _log.error(
                    "progress-flush-error",
                    job_id=str(job_id),
                    error=str(exc) or error_class,
                    error_class=error_class,
                    kind="progress_flush_error",
                )
                record_progress_flush_failure(
                    stage="per_job",
                    error_type=error_class,
                )
                return
    except Exception as exc:
        # A pool-wide acquire failure/exhaustion loses every job's flush
        # this tick, exactly like the loop-level pool_getter failure,
        # hence the pool event/kind and stage, never the per-job ones.
        error_class = type(exc).__name__
        _log.error(
            "progress-flush-pool-error",
            job_id=str(job_id),
            error=str(exc) or error_class,
            error_class=error_class,
            kind="progress_flush_pool_error",
            stage="pool",
        )
        record_progress_flush_failure(
            stage="pool",
            error_type=error_class,
        )
        return

    if row is None:
        _log.debug("progress-flush-no-row", job_id=str(job_id))
        # Job no longer running on this worker at this attempt epoch ,
        # the idempotency gate fenced the row out.
        _drop_fenced_out_buffer(progress_buffers, job_id, buffer)
        return

    returned_seq: int = row["progress_seq"]
    _retire_flushed_snapshot(buffer, returned_seq, snapshot_delta, snapshot_state)


async def _flush_buffer_immediate(
    worker_pool: asyncpg.Pool,
    schema: str,
    job_id: UUID,
    worker_id: UUID,
    progress_buffers: dict[UUID, _ProgressBuffer],
    *,
    acquire_timeout: float | None = None,
) -> None:
    """Immediate flush for pre-terminal and crash-flush paths.

    No-op when the buffer does not exist or is not dirty.
    On success, ``buffer.base_seq`` holds the authoritative final seq and
    ``buffer.pending_seq_delta == 0``.

    The per-buffer gate (``_ProgressBuffer.flush_in_flight``): when the
    tick's batched flush already holds an unretired snapshot of this
    buffer, issuing the single-row statement here would apply the same
    delta a second time (the tick's later retire then drives
    ``pending_seq_delta`` negative, and the caller's absolute terminal
    SET regresses the row's ``progress_seq``). Skipping is correct by
    construction, not a loss: the buffer keeps its unflushed delta, the
    terminal write reads ``base_seq + pending_seq_delta`` from it (see
    :func:`taskq.progress._buffer._seq_and_state_after_flush_attempt`)
    and consumes one past it, so the
    write's absolute SET carries the full unflushed delta plus the
    terminal event's own consumed seq, and a
    tick flush that fails merely leaves the buffer dirty for the next
    tick.
    """
    buffer = progress_buffers.get(job_id)
    if buffer is None or not buffer.dirty:
        return
    # Check and set with no await between: on the single event loop both
    # flush surfaces run on, that atomicity is the whole gate (the same
    # latch shape the publish path's ``publish_in_flight`` uses).
    if buffer.flush_in_flight:
        return
    buffer.flush_in_flight = True
    try:
        await _flush_buffer(
            worker_pool,
            schema,
            job_id,
            worker_id,
            buffer,
            progress_buffers,
            acquire_timeout=acquire_timeout,
        )
    finally:
        # Reopened on every exit, statement failure included: a gate left
        # shut would make every later immediate flush skip this buffer
        # for the rest of its lifetime.
        buffer.flush_in_flight = False


@dataclass(slots=True)
class _TickProgress:
    """Count of dirty jobs already completed or accounted for in one flush tick."""

    handled_jobs: int = 0


async def _flush_dirty_set(
    pool: asyncpg.Pool,
    schema: str,
    worker_id: UUID,
    progress_buffers: dict[UUID, _ProgressBuffer],
    dirty: list[tuple[UUID, _ProgressBuffer]],
    *,
    acquire_timeout: float | None = None,
    deadline: float | None = None,
    tick_progress: _TickProgress | None = None,
) -> None:
    """Flush one tick's dirty set in bounded row-batches.

    The doctrine (deliberately re-applied here after a
    one-statement shape regressed it): an all-in-one statement over an
    unbounded dirty set is the long-running-statement trap, it times
    out as a whole, and the timeout kills the tick while the loop
    stalls. The tick therefore drains its dirty set in fixed-size
    row-batches (:data:`_FLUSH_BATCH_ROWS` per statement), each an
    independent short statement on its own connection checkout, with
    :data:`_FLUSH_MAX_BATCHES_PER_TICK` capping the tick so a huge
    dirty set cannot monopolise it, the remainder drains on the next
    tick, the same incremental-commit discipline the leader sweeps
    apply. A failing batch is that batch's failure alone: its buffers
    stay dirty with deltas and pending state intact, and the tick goes
    on flushing the later batches.

    Every batch rides the unnest-columnar template (see
    :func:`_flush_update_sql`) with the fencing gate (running + this
    worker + this attempt epoch) and the progress_seq / progress_state
    merge applied per-row over the unnest arrays. Rows whose gate does
    not match do not update and do not RETURN; the retire
    protocol below keys on which job ids came back, so a fenced-out
    row's buffer is dropped exactly as the per-buffer no-op path
    dropped it.

    Per-buffer flush serialization (the ``flush_in_flight`` gate): this
    tick latches each batched buffer's gate before its first await and
    reopens it once that batch no longer holds a snapshot (and every
    still-latched gate on the way out), while the immediate path skips a
    latched buffer instead of issuing a second statement, so the same
    unretired delta can never be applied twice and the terminal write's
    absolute SET never regresses the row.

    ``acquire_timeout`` bounds a batch's checkout, and ``deadline`` (the
    loop's whole-tick monotonic bound) caps it to what is left of the tick; a
    batch whose tick budget is already spent is not started at all, staying
    dirty and unlatched for the next tick.
    """
    sql = _flush_update_sql(schema)

    # Snapshot phase, before any await. A ctx.progress() call landing
    # while a batch's statement is suspended mutates the buffer in place;
    # the retire phase subtracts only the snapshotted portion, so the late
    # call survives on top of the new base (snapshot-and-subtract).
    snapshots: list[tuple[UUID, _ProgressBuffer, int, dict[str, object], str]] = []
    for job_id, buffer in dirty:
        # The gate in the other direction: a buffer an immediate
        # (pre-terminal) flush currently owns keeps its delta out of this
        # tick's statement. That flush retires (or leaves dirty on
        # failure) and reopens the gate; snapshotting the delta here
        # would apply it twice, once per surface.
        if buffer.flush_in_flight:
            if tick_progress is not None:
                tick_progress.handled_jobs += 1
            continue
        snapshot_delta = buffer.pending_seq_delta
        snapshot_state = dict(buffer.pending_state)
        try:
            state_doc = _state_document(buffer, snapshot_state)
        except ValueError as exc:
            # The jsonb NUL guard: a permanent data defect in this one
            # row. Skipped and left dirty so the next tick retries (and
            # re-logs) it, the same observable the single-row path has
            # for a poisoned buffer, without poisoning its batch.
            error_class = type(exc).__name__
            _log.error(
                "progress-flush-error",
                job_id=str(job_id),
                error=str(exc) or error_class,
                error_class=error_class,
                kind="progress_flush_error",
            )
            record_progress_flush_failure(
                stage="per_job",
                error_type=error_class,
            )
            if tick_progress is not None:
                tick_progress.handled_jobs += 1
            continue
        snapshots.append((job_id, buffer, snapshot_delta, snapshot_state, state_doc))

    if not snapshots:
        return

    batches = [
        snapshots[i : i + _FLUSH_BATCH_ROWS] for i in range(0, len(snapshots), _FLUSH_BATCH_ROWS)
    ][:_FLUSH_MAX_BATCHES_PER_TICK]

    # Latch every batched buffer's gate before the first await: the
    # snapshot phase above and this loop are one synchronous block, so no
    # immediate flush can start between seeing a buffer and latching it
    # (check-and-set with no await between, the same discipline the
    # immediate path applies). Buffers beyond the tick cap stay
    # unlatched: the tick holds no snapshot of them, and they drain on
    # the next tick.
    for batch in batches:
        for _snapshot in batch:
            _snapshot[1].flush_in_flight = True

    # The batches this tick has not started yet. A batch leaves this list
    # only once its own ``finally`` owns reopening its gates, so what is
    # left here at the end is exactly the set of gates the tick latched
    # and never reached.
    unstarted = list(batches)
    try:
        while unstarted:
            batch_timeout = acquire_timeout
            if deadline is not None:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0.0:
                    # The whole-tick budget is already spent while unstarted
                    # batches remain: signal tick expiry so the loop records
                    # the unreached jobs under stage="tick" and advances the
                    # drain cursor, while the outer finally reopens their gates.
                    raise TimeoutError("progress flush tick deadline reached")
                batch_timeout = (
                    remaining if acquire_timeout is None else min(acquire_timeout, remaining)
                )
            batch = unstarted.pop(0)
            batch_job_ids = [snapshot[0] for snapshot in batch]

            try:
                try:
                    async with pool.acquire(timeout=batch_timeout) as conn:
                        try:
                            rows = await conn.fetch(
                                sql,
                                batch_job_ids,
                                [snapshot[2] for snapshot in batch],
                                [snapshot[4] for snapshot in batch],
                                [snapshot[1].attempt for snapshot in batch],
                                worker_id,
                            )
                        except Exception as exc:
                            # This batch's statement failed: only its jobs lose
                            # their flush this tick, their buffers stay dirty,
                            # deltas intact, and the tick goes on to the later
                            # batches (per-batch isolation: no single unit may
                            # stall the tick). Per-job lines keep the
                            # getter-failure handler's per-job labeling shape;
                            # the stage names the batch as the unit that failed,
                            # distinct from the single-row statement's per_job
                            # stage.
                            error_class = type(exc).__name__
                            error_text = str(exc) or error_class
                            for job_id in batch_job_ids:
                                _log.error(
                                    "progress-flush-error",
                                    job_id=str(job_id),
                                    error=error_text,
                                    error_class=error_class,
                                    kind="progress_flush_error",
                                )
                                record_progress_flush_failure(
                                    stage="batch",
                                    error_type=error_class,
                                )
                            if tick_progress is not None:
                                tick_progress.handled_jobs += len(batch_job_ids)
                            continue
                except Exception as exc:
                    # A pool acquire failure/exhaustion loses this batch's jobs
                    # this tick, exactly like the loop-level pool_getter failure,
                    # hence the pool event/kind and stage, never the statement
                    # ones. The log counts incidents, one line per failed
                    # batch, so a saturated pool cannot flood the log every
                    # tick; the counter counts losses, one per job in the
                    # batch, the unit the getter-failure and batch-statement
                    # arms already use, so one pool-stage increment always
                    # means one job's lost flush. Later batches still get
                    # their own checkout.
                    error_class = type(exc).__name__
                    _log.error(
                        "progress-flush-pool-error",
                        job_count=len(batch_job_ids),
                        error=str(exc) or error_class,
                        error_class=error_class,
                        kind="progress_flush_pool_error",
                        stage="pool",
                    )
                    record_progress_flush_failure(
                        stage="pool",
                        error_type=error_class,
                        count=len(batch_job_ids),
                    )
                    if tick_progress is not None:
                        tick_progress.handled_jobs += len(batch_job_ids)
                    continue

                returned_seqs: dict[UUID, int] = {row["id"]: row["progress_seq"] for row in rows}
                for job_id, buffer, snapshot_delta, snapshot_state, _state_doc in batch:
                    # The gate opens the moment this tick's statement no longer
                    # holds a snapshot of the buffer, retired here or dropped
                    # as fenced out, so an immediate flush racing the tail of
                    # this tick never sees a stale latch.
                    buffer.flush_in_flight = False
                    returned_seq = returned_seqs.get(job_id)
                    if returned_seq is None:
                        _log.debug("progress-flush-no-row", job_id=str(job_id))
                        # The per-row idempotency gate fenced this row out
                        # (reclaimed, terminal, or a later attempt epoch owns it).
                        _drop_fenced_out_buffer(progress_buffers, job_id, buffer)
                        continue
                    _retire_flushed_snapshot(buffer, returned_seq, snapshot_delta, snapshot_state)
                if tick_progress is not None:
                    tick_progress.handled_jobs += len(batch)
            finally:
                # Every path that never reached the retire loop (statement
                # failure, pool failure, task cancellation mid-batch) reopens
                # the batch's gates here: a latch left shut would make the
                # tick's own snapshot phase skip the buffer on every future
                # tick and starve it of flushes. Retired buffers were already
                # reopened above; this is the safety net for the rest.
                for _snapshot in batch:
                    _snapshot[1].flush_in_flight = False
    finally:
        # The batches this tick never started hold no snapshot of ours, so
        # their gates are still ours to reopen: a whole-tick timeout or a
        # cancellation between batches must not leave them latched, or every
        # later immediate and background flush of those jobs is locked out
        # for the life of the buffer. Started batches were reopened by their
        # own ``finally`` and a later immediate flush may already hold one of
        # those gates again, so they are deliberately not touched here.
        for pending in unstarted:
            for _snapshot in pending:
                _snapshot[1].flush_in_flight = False


def _any_dirty(progress_buffers: dict[UUID, _ProgressBuffer]) -> bool:
    """Whether any buffer holds unflushed progress work."""
    return any(buffer.dirty for buffer in progress_buffers.values())


async def _park_until_dirty(dirty_event: asyncio.Event, shutdown: asyncio.Event) -> None:
    """Block until a buffer goes dirty or shutdown is signalled, reaping both waiters.

    The events are wake signals, never the decision: the caller re-scans
    the buffers after the return. Every exit path - including this loop's
    own cancellation by the worker's TaskGroup - cancels and reaps both
    waiters, because a parked ``Event.wait`` that outlives its loop keeps
    writing state a later generation owns (see
    :func:`taskq._reaper.reap_cancelled_child`).
    """
    waiters = [asyncio.create_task(dirty_event.wait()), asyncio.create_task(shutdown.wait())]
    try:
        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
    finally:
        pending = [waiter for waiter in waiters if not waiter.done()]
        for waiter in pending:
            waiter.cancel()
        own: asyncio.CancelledError | None = None
        for waiter in pending:
            try:
                await reap_cancelled_child(waiter)
            except asyncio.CancelledError as exc:
                # Our own cancellation, noted so the remaining waiter is
                # still reaped before it propagates.
                own = exc
        if own is not None:
            raise own


async def progress_flush_loop(
    pool_getter: Callable[[], asyncpg.Pool],
    schema: str,
    worker_id: UUID,
    progress_buffers: dict[UUID, _ProgressBuffer],
    coalesce_interval: float,
    shutdown: asyncio.Event,
    liveness: LoopLiveness | None = None,
    dirty_event: asyncio.Event | None = None,
    acquire_timeout: float | None = None,
) -> None:
    """Flush loop: drains dirty buffers at the coalesce cadence until shutdown.

    ``pool_getter`` is resolved once per tick rather than captured once,
    so a credential hot-reload (SIGHUP) that swaps the worker pool takes
    effect on the next tick (bounded by ``coalesce_interval``), a
    captured pool would be drained and closed seconds after the reload,
    breaking every subsequent flush.

    With ``dirty_event`` supplied (the worker's
    ``WorkerDeps.progress_dirty_event``, set by ``JobContext.progress``),
    the loop parks while no buffer holds unflushed progress instead of
    waking on a timer: an idle worker does no flush work at all, and its
    detector-2 registration is dropped for the duration of the park (a
    parked loop cannot tick, see
    :meth:`taskq.worker._watchdog.LoopLiveness.forget`). Once woken it
    waits one full ``coalesce_interval`` before the flush, so rapid
    progress calls inside a window still coalesce into one statement.
    ``dirty_event`` is optional: a standalone caller with no writer-side
    signal keeps the unconditional periodic tick.

    Each tick drains its dirty set in bounded row-batches (see
    :func:`_flush_dirty_set`): :data:`_FLUSH_BATCH_ROWS` rows per
    statement, at most :data:`_FLUSH_MAX_BATCHES_PER_TICK` statements per
    tick, the remainder dirty for the next tick - the tick's database
    cost is capped regardless of how many jobs are dirty. A tick that
    leaves dirty buffers behind (the batch cap, a failed statement, or a
    write landing mid-flush) is followed by another tick, never by a
    park: the loop only parks once its scan finds nothing left.

    ``acquire_timeout`` (the worker's
    ``WorkerSettings.dispatcher_command_timeout``) bounds every checkout
    the tick performs. The whole tick is additionally wrapped in a single
    deadline (:func:`_tick_budget`). When the configured staleness budget
    leaves room beyond the coalesce interval, this keeps a hung pool or
    statement from stalling the loop past Detector 2's budget: the tick is
    cancelled at that deadline, records ``progress-flush-tick-timeout``
    and the ``tick`` failure stage, and leaves its buffers dirty for the
    next tick rather than escalating the unexpected-error backstop.
    """
    require_schema(schema)

    # The unexpected-error backstop, the same one every other long-lived
    # loop carries (worker/_transient.py): the statement and pool failures
    # inside _flush_dirty_set are already handled per batch (buffers stay
    # dirty, the tick goes on), but the frames around them, the snapshot
    # phase's per-buffer state rendering and the retire loop, are not, and
    # before this guard a non-transient shape there (a partial-migration
    # AttributeError on a buffer field, a data defect that renders
    # TypeError past the ValueError guard) escaped the while body and
    # killed the flush loop for the life of the process: the worker's
    # progress telemetry went silently dark (every later ctx.progress call
    # still buffered in memory, never flushed) while every other sibling
    # kept ticking, a functional zombie the stale-loop detector cannot see
    # because this loop's own tick stops with its death. The guard
    # tolerates isolated surprises with a loud, alertable record each,
    # retries next tick (the dirty buffers are intact, so nothing is
    # lost), and re-raises deliberately at the cap rather than retrying a
    # real bug forever.
    guard = UnexpectedLoopErrorGuard("progress_flush")
    tick_budget = _tick_budget(coalesce_interval, liveness, acquire_timeout)
    drain_offset = 0

    while not shutdown.is_set():
        if dirty_event is not None and not _any_dirty(progress_buffers):
            # Clearing before the deciding scan makes the park lossless:
            # writers dirty the buffer before signaling, and there is no
            # await between clear and re-scan. A write in that gap is either
            # found here or has its thread-safe wake queued for the park.
            dirty_event.clear()
            if not _any_dirty(progress_buffers):
                drain_offset = 0
                if liveness is not None:
                    liveness.forget("progress_flush")
                await _park_until_dirty(dirty_event, shutdown)
                continue

        await asyncio.sleep(coalesce_interval)

        if liveness is not None:
            liveness.tick("progress_flush", period=coalesce_interval)

        # Snapshot the dirty set before any await: a ctx.progress() call
        # landing mid-tick mutates buffers and must be picked up by the
        # next tick, not raced into this one's in-flight statement.
        dirty = [(job_id, buffer) for job_id, buffer in progress_buffers.items() if buffer.dirty]
        if not dirty:
            drain_offset = 0
            continue

        if drain_offset:
            start = drain_offset % len(dirty)
            if start:
                dirty = dirty[start:] + dirty[:start]

        try:
            pool = pool_getter()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # The worker cannot obtain a pool at all, so every dirty
            # job's flush this tick is lost, hence the pool event/kind
            # per job, exactly as a getter failure was labeled when the
            # getter was resolved per buffer.
            error_class = type(exc).__name__
            error_text = str(exc) or error_class
            for job_id, _buffer in dirty:
                _log.error(
                    "progress-flush-pool-error",
                    job_id=str(job_id),
                    error=error_text,
                    error_class=error_class,
                    kind="progress_flush_pool_error",
                    stage="pool",
                )
                record_progress_flush_failure(
                    stage="pool",
                    error_type=error_class,
                )
            continue

        tick_timed_out = False
        try:
            if tick_budget is None:
                await _flush_dirty_set(pool, schema, worker_id, progress_buffers, dirty)
            else:
                deadline = asyncio.get_running_loop().time() + tick_budget
                tick_progress = _TickProgress()
                try:
                    async with asyncio.timeout_at(deadline):
                        await _flush_dirty_set(
                            pool,
                            schema,
                            worker_id,
                            progress_buffers,
                            dirty,
                            acquire_timeout=acquire_timeout,
                            deadline=deadline,
                            tick_progress=tick_progress,
                        )
                except TimeoutError:
                    # The whole-tick deadline, never a handled per-batch
                    # failure (those are caught inside _flush_dirty_set):
                    # one batch's checkout or statement outlived the tick.
                    # The buffers stay dirty and their gates reopened, so
                    # the next tick retries; the tick is a bounded,
                    # expected degradation, not an unexpected loop error.
                    tick_timed_out = True
                    unflushed_jobs = max(0, len(dirty) - tick_progress.handled_jobs)
                    _log.error(
                        "progress-flush-tick-timeout",
                        kind="progress_flush_tick_timeout",
                        error="the progress flush tick exceeded its deadline",
                        tick_budget=tick_budget,
                        dirty_jobs=len(dirty),
                        unflushed_jobs=unflushed_jobs,
                    )
                    if unflushed_jobs > 0:
                        record_progress_flush_failure(
                            stage="tick",
                            error_type="TimeoutError",
                            count=unflushed_jobs,
                        )
            if tick_timed_out or len(dirty) > _FLUSH_BATCH_ROWS * _FLUSH_MAX_BATCHES_PER_TICK:
                drain_offset += _FLUSH_BATCH_ROWS
            # A tick whose flush completed without error resets the
            # backstop's streak (the reset-on-success contract): a handled
            # per-batch failure inside _flush_dirty_set, or the tick's own
            # deadline, counts as the tick's work completing, those
            # failures carry their own records and must not reach the cap.
            guard.ok()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            guard.unexpected(exc)
