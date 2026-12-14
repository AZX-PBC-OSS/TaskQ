"""Bulk cancel SQL implementation for PostgresBackend.

Two-statement pattern, pending/scheduled first, then running, mirroring
the single-job ``write_cancel_request`` path:

1. ``cancel_pending_scheduled``, UPDATE pending/scheduled rows to
   terminal ``cancelled`` with EPQ-safe predicates on the target table;
   each row's pre-cancel status comes out of that UPDATE's own ``OLD``
   row, the version the row lock handed the write, so the event detail
   records the status the cancel actually replaced.
2. ``cancel_running``, UPDATE running rows with ``cancel_phase=0`` to
   ``cancel_phase=1`` (cooperative cancel), using a fresh snapshot that
   catches jobs dispatched between statements; the NOTIFY target is
   likewise read from the stamp's ``OLD.locked_by_worker``.

The two-statement approach eliminates the race where a job transitioning
``pending→running`` mid-statement escapes both CTEs in a single-shot
design: statement 1's EPQ guard rejects the now-running row, and
statement 2's fresh snapshot sees it as running and sets
``cancel_phase=1``.

The pair runs as bounded fixpoint ROUNDS (``_MAX_CANCEL_DRAIN_ROUNDS``):
round N's pending/scheduled arm walks a keyset window forward, and a
matching RUNNING row rescheduled mid-drain (a denial snooze, a shutdown
interrupt, a crash reclaim, a consumer retry) lands pending/scheduled at
an id the pending arm has already passed, where the running arm (strictly
after it, matching only ``running and cancel_phase=0``) can never see it
(the pre-rounds drain returned normally with such a row uncancelled,
contradicting the "cancels every matching job" contract below). The next
round's fresh cursor re-walks from the bottom of the key space and picks
the straggler up; the drain stops at the first round that matched nothing,
capped at the constant bound so sustained concurrent churn cannot turn
the fixpoint into an unbounded loop.

Completeness is scoped to those rounds, not absolute: each statement
cancels every matching job it windows, and one call returns the complete
:class:`BulkCancelResult` plus NOTIFY targets, but the work executes as
a sequence of bounded committed batches (``batch_size`` driving-CTE rows
per transaction), not one unbounded transaction, and the call's
completeness is bounded by the fixpoint. A match set still being re-fed
by concurrent churn when the round cap is reached returns normally with
a residual a re-run converges (the EPQ predicates skip everything
earlier rounds cancelled), and a row re-pended behind the keyset cursor
inside the final round's own passes is likewise left for that re-run:
the same deliberately non-atomic contract the drain has always documented
for a concurrent enqueue slipping a new matching row in between batches.
The drain terminates on the WINDOW count: the
``matched_count`` aggregate each driving statement returns from its own
MATERIALIZED ``matching`` CTE, never on the UPDATE's affected-row
count: under READ COMMITTED a row windowed by the CTE that a dispatcher
claims (``pending→running``) between the statement's snapshot and the
UPDATE's row lock fails the EPQ re-check on the target and drops out of
the affected count, so an affected-count termination would abandon the
tail of the match set while the window was still full. A batch whose
window was full means more matching rows may remain, so the drain keeps
going; the affected count drives only the result totals and the event
writes. A mid-operation failure therefore leaves partial progress
rather than rolling everything back: a re-run continues where it
stopped, for the same reason. Each batch's ``job_events`` rows are written
by the same bounded transaction as their driving UPDATE, and the batch
carries a server-side ``statement_timeout`` (``SET LOCAL`` semantics,
the same capture/restore discipline the maintenance sweeps use), so the
INSERT-to-COMMIT span is not merely kept inside the margin
:data:`taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY` documents, the
timeout is the enforcement, with one batched ``unnest`` INSERT per
event kind, never one round trip per row.

The optional ``max_affected`` cap bounds the WRITE, not the match set: once
that many rows have committed across the two arms the drain returns without
starting another window, so a review-and-confirm caller can never cancel
more than the number it showed the operator. The cap is enforced against
committed rows only (an EPQ-skipped row consumes none of it while the
keyset cursor still advances past it), and each window binds
``min(batch_size, remaining)`` so the final window asks for exactly the
allowance left instead of over-collecting and trimming.

:func:`_list_cancel_candidates` is the bounded read twin of that write: it
returns the ids of the jobs the same predicate would affect, capped at the
caller's probe limit, so a review page can refuse an over-limit target
without an unbounded ``COUNT(*)`` and without a second, drifting definition
of "which rows a bulk cancel writes". The ids (not a bare count) are the
contract: a review-and-confirm caller binds the exact eligible set it
showed the operator and re-verifies that set before writing, where a count
alone cannot tell "the jobs I reviewed" from "the same number of different
jobs".

NOTIFY is sent by the caller (``_PostgresMutationOps.cancel_where``) after the
drain completes; the ``taskq.cancel.notify_sent`` counter it bumps lives in
``backend/_cancel_notify.py`` (:func:`record_cancel_notify_sent`).

Both arms skip the ownership partition: workflow graph nodes and ``__flow__``
roots are never windowed, never updated, and never reported in the result.
Those rows are cancelled through the workflow door, which settles them against
their ``wf_step_ledger`` claim; a bulk drain that terminalised a node would
leave its run waiting on a dependents/ledger it no longer matches, and one
that stamped ``cancel_phase`` on a node or root would write a flag the workflow
engine does not read.
``wf_after_terminal_effect`` leaves and vanilla rows carrying a coincidental
``metadata.flow_id`` stay generic, exactly as
``WORKFLOW_CANCEL_EXCLUDED_ROW_SQL`` defines.
"""

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial
from typing import Final, NamedTuple
from uuid import UUID

import asyncpg

from taskq._json import sanitize_nul_str, sanitize_surrogates
from taskq.backend._filter_sql import build_filter_conditions
from taskq.backend._protocol import BulkCancelResult, ConnLike, JobFilter
from taskq.backend._records import jsonb_param
from taskq.backend._sql import INSERT_EVENTS_DETAIL_BATCH_SQL
from taskq.backend._sql_fragments import WORKFLOW_CANCEL_EXCLUDED_ROW_SQL
from taskq.backend._txn_gucs import bounded_batch_gucs, deadlock_backoff_seconds
from taskq.connections import (
    CheckoutPool,
    _RetryGuard,  # pyright: ignore[reportPrivateUsage]  # Why: the per-attempt pool discipline the dead-on-acquire retry hands to this drain's batch op: the annotation seam for _one_batch below; a local copy would drift from the discipline it documents.
    _with_fresh_connection_retry,  # pyright: ignore[reportPrivateUsage]  # Why: the one implementation of the dead-on-acquire retry, shared with the enqueue paths, a local copy would drift from the discipline it documents.
)
from taskq.constants import (
    CANCEL_ORIGIN_PENDING,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    require_schema,
    validate_positive,
)

__all__ = ["_cancel_where", "_list_cancel_candidates"]

#: The pending/scheduled arm's eligibility predicate. The combined
#: :data:`CANCEL_WRITE_ELIGIBILITY_SQL` and the preflight probe are built from
#: these two fragments, so the review count and the write cannot describe
#: different populations.
_PENDING_SCHEDULED_ELIGIBILITY_SQL: Final = "status IN ('pending', 'scheduled')"

#: The cooperative-cancel arm's eligibility predicate.
_RUNNING_ELIGIBILITY_SQL: Final = "status = 'running' AND cancel_phase = 0"

#: Every row a bulk cancel may write, as one predicate. The two arms are its
#: disjoint halves (a row is in exactly one arm's status population), so this
#: is the honest answer to "how many rows would this bulk cancel affect".
CANCEL_WRITE_ELIGIBILITY_SQL: Final = (
    f"({_PENDING_SCHEDULED_ELIGIBILITY_SQL} OR ({_RUNNING_ELIGIBILITY_SQL}))"
)

# Sorts below every UUID, so the first keyset pass in
# `_drain_cancel_batches` is unbounded on the low side. A sentinel rather
# than NULL so the cursor parameter has one type on every pass and the
# statement keeps a single cached plan.
_UUID_MIN = UUID(int=0)

#: The hard bound on the two-arm fixpoint rounds `_cancel_where` runs
#: (see the module docstring). Round 1 is the drain itself; every later
#: round exists to catch rows a concurrent re-pend moved BEHIND a
#: previous round's keyset cursor: a denial snooze, a shutdown
#: interrupt, a crash reclaim, a consumer retry. No single
#: forward-only pass can see them, because the pending arm has already
#: windowed past their ids and the running arm matches only
#: ``status='running' AND cancel_phase=0``.
#:
#: Why a hard cap rather than "loop while progress": each round can only
#: match rows a concurrent writer re-fed into the pending/scheduled (or
#: freshly claimable running) population DURING the previous round:
#: a claim/fail/retry cycle on matching rows under live dispatch is a
#: steady feed, so an uncapped fixpoint is an unbounded loop under
#: exactly the production churn bulk cancel exists for. The cap keeps
#: one call's total work a constant multiple of one two-arm drain
#: (at most 3 rounds) while every per-batch cost bound is unchanged:
#: the keyset window, the ``= ANY`` restriction clause, the per-batch
#: custom-plan pin, the statement_timeout. Rows still being re-fed when the
#: cap is reached are left for a re-run, the same non-atomic contract
#: the drain already documents for concurrent enqueues: EPQ predicates
#: skip everything earlier rounds cancelled, so a re-run is resumable,
#: never double-counted.
#:
#: draining a filtered set as repeated bounded predicate windows rather than
#: one unbounded statement. One ``LIMIT``-ed, ``FOR UPDATE SKIP LOCKED``
#: predicate window whose callers re-invoke until the predicate stops matching:
#: keep fetching batches, break when one comes back under the limit. The rounds
#: adopt that re-scan-until-satisfied instinct in place of a single
#: forward-only pass, which loses rows a concurrent re-pend moves behind the
#: cursor. Two deliberate divergences: every arm pages on a keyset cursor
#: inside its drain (no batch re-walks rows an earlier batch of the same arm
#: already handled, where a bare predicate window re-evaluates them), and the
#: loop is hard-capped: a maintenance daemon may legitimately run that loop as
#: long as the feed does, but for a single API call that shape is an unbounded
#: loop under sustained churn; the cap is what keeps one call a constant
#: multiple of one drain.
_MAX_CANCEL_DRAIN_ROUNDS: Final = 3


class NotifyTarget(NamedTuple):
    """A running job that needs a post-commit NOTIFY."""

    job_id: UUID
    worker_id: UUID


async def _drain_cancel_batches(
    pool: CheckoutPool,
    statement: str,
    params: list[object],
    batch_size: int,
    statement_timeout_ms: int,
    handle_batch: Callable[
        [ConnLike, asyncpg.Record],
        Awaitable[tuple[int, Callable[[], None]]],
    ],
    *,
    limit: int | None = None,
) -> bool:
    """Execute *statement* as bounded committed batches until the match set
    is drained or *limit* rows have committed.

    Return whether any batch windowed at least one row. That is deliberately
    distinct from whether any row committed: an EPQ skip can move a windowed
    row into the other arm, in which case the fixpoint still needs another
    round even though this arm committed nothing.

    Each iteration is one committed transaction: the driving CTE (limited
    to the window, at most *batch_size* rows) plus whatever event writes
    *handle_batch* issues on the same connection, so a batch's events can
    never commit without the state change they describe. The transaction carries a server-side
    ``statement_timeout`` and a cumulative ``transaction_timeout`` derived
    from it, through
    :func:`taskq.backend._txn_gucs.bounded_batch_gucs` -- the same
    ``SET LOCAL`` capture/apply discipline the maintenance sweeps use. A
    batch that owns its transaction restores nothing (the exit reverts the
    ``SET LOCAL``s); a nested one restores the caller's ``statement_timeout``
    and ``plan_cache_mode`` on the success path (in one fused statement), and
    on the error path discards them with the savepoint. The batch
    likewise pins ``plan_cache_mode=force_custom_plan`` (same
    ``SET LOCAL`` discipline, fused into the same statement): the
    drain issues one statement text per arm, so past asyncpg's prepare
    threshold the plancache would flip to a generic plan that can no longer
    see the keyset cursor's selectivity, and the re-walk the cursor exists to
    prevent returns mid-drain.

    Termination keys on the WINDOW count, the ``matched_count``
    aggregate the statement returns from its own MATERIALIZED
    ``matching`` CTE, never on the UPDATE's affected-row count: under
    READ COMMITTED a row windowed by the CTE that a dispatcher claims
    (``pending→running``) between the statement's snapshot and the
    UPDATE's row lock fails the EPQ re-check and drops out of the
    affected count, so an affected-count termination abandons the tail
    of the match set while the window was still full. A full window
    means more matching rows may remain, so the drain keeps going; the
    affected count drives only the result totals and the event writes.

    Deadlock is retried per batch (3 attempts, exponential backoff with
    jitter). *handle_batch* returns its committed count and a publication
    callback; the callback runs only after COMMIT is acknowledged, so a
    rolled-back or retried attempt contributes no phantom ids. The retry
    re-runs the CTE, which no longer matches rows an earlier committed
    batch cancelled (EPQ predicates) but does re-match this batch's
    rolled-back rows, progress is never lost and nothing is counted twice.

    *limit* is the caller's remaining write allowance (``None`` for an
    uncapped drain). Each window asks for ``min(batch_size, remaining)``
    rows, so the drain stops with the allowance exactly consumed instead of
    over-collecting and trimming after the fact, and each batch's committed
    count comes back from *handle_batch* rather than from the window size:
    a row the epq re-check dropped committed nothing and consumes none of
    the allowance, while the keyset cursor still advances past it, so a
    skip can never end the drain early with allowance left. The committed
    totals the caller acts on are the ids its handlers append, the same
    record the result reports.

    Each batch attempt runs under ``_with_fresh_connection_retry`` so the
    pool handing out a connection the server has already killed (its
    first statement fails locally with ``asyncpg.InternalClientError``
    before ``connection_lost`` lands) costs one transparent retry on a
    genuinely fresh connection instead of escaping ``cancel_where`` as a
    raw driver state error.
    """

    async def _one_batch(
        guard: _RetryGuard, batch_cursor: UUID, window: int
    ) -> tuple[asyncpg.Record | None, int]:
        """One committed batch of the drain on a pooled connection.

        Defined once, taking the keyset cursor and the window explicitly:
        binding them per-iteration inside the ``while`` body would capture
        variables the loop reassigns. The retry guard's flag is marked only
        after the transaction's COMMIT is acknowledged: a parked/dead
        connection failing any statement inside the transaction rolled
        the whole batch back server-side (the drain re-runs it: EPQ
        predicates skip whatever earlier batches committed, the cursor
        is unchanged, nothing is cancelled or counted twice), while past
        the COMMIT the flag refuses the wrapper's retry. The handler's
        committed count rides the same acknowledgement, so the caller's
        allowance only ever moves on durable rows.
        """
        async with guard.checkout() as conn:
            # statement_count=3 covers the driving statement and the handler's
            # at-most-two batched event writes. The derivation separately
            # charges the fused capture/bound (which also pins the plan cache);
            # a nested batch's fused restore is excluded by the same contract.
            async with bounded_batch_gucs(
                conn,
                statement_timeout_ms=statement_timeout_ms,
                statement_count=3,
                force_custom_plan=True,
            ):
                batch_row = await conn.fetchrow(statement, *params, batch_cursor, window)
                if batch_row is None:
                    committed, publish = 0, lambda: None
                else:
                    committed, publish = await handle_batch(conn, batch_row)
        guard.mark_wrote()
        publish()
        return batch_row, committed

    # The keyset cursor: the greatest id this drain has windowed so far.
    # Starts below every UUID so the first pass is unbounded on the low
    # side, then advances past each batch so the next pass resumes where
    # this one stopped instead of re-walking what it already handled.
    cursor = _UUID_MIN
    affected = 0
    matched_any = False
    while True:
        # The window is the allowance left, never more: a capped drain's
        # last batch must not collect rows it may not write.
        window = batch_size if limit is None else min(batch_size, limit - affected)
        if window <= 0:
            return matched_any
        row: asyncpg.Record | None = None
        committed = 0
        for attempt in range(3):
            try:
                row, committed = await _with_fresh_connection_retry(
                    pool,
                    partial(_one_batch, window=window, batch_cursor=cursor),
                    operation="cancel_where",
                )
                break
            except asyncpg.DeadlockDetectedError:
                if attempt == 2:
                    raise
                await asyncio.sleep(deadlock_backoff_seconds(attempt))
        # Counted only now, past the batch's COMMIT: the allowance describes
        # durable rows, the same ones the id lists gained.
        affected += committed
        matched_count = int(row["matched_count"]) if row is not None else 0
        matched_any = matched_any or matched_count > 0
        if matched_count < window:
            return matched_any
        # Advance past everything this batch windowed, not merely what it
        # cancelled: a row that failed the epq re-check was claimed by a
        # dispatcher between the snapshot and the row lock, so it is no
        # longer this statement's to cancel. Re-windowing it would make
        # the drain spin on it forever without matched_count ever falling
        # below the window; statement 2's fresh snapshot is what picks it
        # up, which is the hand-off the two-statement design exists for.
        # `last_id` is NULL only for an empty window, which cannot reach
        # here (matched_count == window implies a full one).
        if row is not None and row["last_id"] is not None:
            cursor = row["last_id"]


async def _cancel_where(
    pool: CheckoutPool,
    schema: str,
    filter: JobFilter,
    reason: str | None,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    *,
    max_affected: int | None = None,
) -> tuple[BulkCancelResult, list[NotifyTarget]]:
    # Defence-in-depth: re-validate the schema identifier at the call site
    # (docs/architecture.md §Identifier validation), construction-time
    # validation alone is single-point.
    require_schema(schema)
    # The reason's shape law, the same one every cancel surface applies: a lone
    # surrogate is escaped to its visible form before the jsonb bind (see
    # ``sanitize_surrogates``). ``backslashreplace`` is the identity for every
    # encodable string, so no ordinary reason's bytes move; without it the bind
    # refuses the whole bulk cancel.
    # LIMIT 0 is a legal rowless query that would otherwise stall the
    # drain forever (an empty window never falls below it); a zero
    # statement_timeout disables the batch's safety net outright.
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if max_affected is not None:
        # A cap is a write bound, so LIMIT-style arithmetic on it must be a
        # real positive count: 0 would cancel nothing while reporting a
        # reached cap, and a negative would make every window empty.
        validate_positive("max_affected", max_affected)

    filter_sql = build_filter_conditions(filter)
    conditions_str = " AND ".join(filter_sql.conditions) if filter_sql.conditions else "TRUE"
    params = list(filter_sql.params)
    # The filter params occupy $1..$n; the batch LIMIT binds as the next
    # positional parameter, appended after them at every execute site.
    cursor_ph = len(params) + 1
    limit_ph = len(params) + 2

    # Statement 1: cancel pending/scheduled → terminal 'cancelled'
    # epq-safe: predicates on the target table (j.status) are re-evaluated
    # for concurrently-modified rows.
    cancel_ps_sql = f"""
    -- MATERIALIZED is essential: without it the planner may inline the
    -- LIMIT-ed matching CTE into the UPDATE as a nested loop and update
    -- more rows than the LIMIT admits.
    -- The window is a keyset page, not a fresh scan: `id > cursor` starts
    -- each pass where the previous one stopped, and ORDER BY id is what
    -- gives the cursor its meaning and keeps the scan on an id-ordered
    -- index. Without the cursor, every pass re-walks from the bottom of
    -- the key space and discards the rows earlier batches already moved
    -- to 'cancelled' (measured: batch N discards (N-1) * batch_size ,
    -- the drain's quadratic term), and at fleet scale the later batches
    -- trip their own statement_timeout and strand the tail.
    WITH matching AS MATERIALIZED (
        SELECT id
        FROM "{schema}".jobs
        WHERE {conditions_str}
          AND {_PENDING_SCHEDULED_ELIGIBILITY_SQL}
          -- The ownership partition: workflow graph nodes and `__flow__` roots
          -- are not the bulk drain's to cancel. The predicate is in the window
          -- as well as on the UPDATE, so an excluded row is not counted as a
          -- match.
          AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}
          AND id > ${cursor_ph}::uuid
        ORDER BY id
        LIMIT ${limit_ph}
    ),
    -- This batch's ids collapsed to ONE array value, so the UPDATE below
    -- can restrict on `j.id = ANY (<array>)`. That spelling is the whole
    -- point, and it is a planner-structural choice rather than a hint:
    --
    --   `UPDATE jobs j FROM matching WHERE j.id = matching.id` makes the
    --   id correspondence a JOIN qualifier between two relations, and a
    --   join leaves the planner free to pick the scan method and join
    --   order for `jobs`. At these row counts it picks a Seq Scan of
    --   `jobs` hash-joined against the CTE, with the status predicate
    --   applied as a post-scan filter, so every batch re-visits and
    --   re-rejects every row earlier batches already moved to
    --   'cancelled', and the drain is quadratic in backlog depth.
    --   MATERIALIZED does NOT prevent this: it fixes what the join's
    --   inner side contains, not how the outer side is scanned.
    --
    --   `j.id = ANY (<array>)` is instead a RESTRICTION clause on `jobs`
    --   alone. There is no join to reorder, and the planner answers it
    --   with one primary-key probe per id (measured: `Index Cond: id =
    --   ANY (...)` on jobs_pkey), the Seq Scan is merely costed, not
    --   chosen, and the batch's plan pin keeps that choice being made
    --   with this batch's real cursor value rather than a generic one.
    batch_ids AS MATERIALIZED (
        -- The last id this batch windowed is the drain's next cursor, and
        -- the scalar tail read names it directly. NOT `max(id)`: PostgreSQL
        -- 18 and 19 ship no max(uuid) aggregate (pg_proc has no uuid
        -- min/max), and `max(id::text)` would walk and cast every windowed
        -- row to avoid reading the one it wants. NULL on an empty window,
        -- which ends the drain.
        SELECT array_agg(id ORDER BY id) AS ids,
               (SELECT id FROM matching ORDER BY id DESC LIMIT 1) AS last_id
        FROM matching
    ),
    cancelled AS (
        UPDATE "{schema}".jobs AS j
        -- Same cancel-origin marker the single-job cancel_pending_scheduled
        -- path stamps: the same outcome must read the same way whichever
        -- path produced it, or a cancelled-jobs dashboard splits into two
        -- populations that mean one thing and only one of them carries an
        -- explanation. Row-only, like the single-job path, the event
        -- detail shape stays {{from_state, to_state}}.
        SET status = 'cancelled', finished_at = clock_timestamp(),
            error_class = '{CANCEL_ORIGIN_PENDING}',
            -- Terminal transition clears wf_emit_reservation in the same
            -- statement so no reservation key survives on a terminal row.
            metadata = metadata - 'wf_emit_reservation'
        WHERE j.id = ANY ((SELECT ids FROM batch_ids)::uuid[])
          AND {_PENDING_SCHEDULED_ELIGIBILITY_SQL}
          AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}
        RETURNING j.id, OLD.status AS prev_status
    )
    SELECT
        (SELECT count(*)::int FROM matching) AS matched_count,
        (SELECT last_id FROM batch_ids) AS last_id,
        (SELECT count(*)::int FROM cancelled) AS cancelled_directly,
        (SELECT array_agg(id ORDER BY id) FROM cancelled) AS cancelled_ids,
        (SELECT array_agg(prev_status ORDER BY id) FROM cancelled) AS cancelled_prev_statuses
    """

    # Statement 2: cooperative cancel for running jobs with cancel_phase=0
    # Fresh snapshot, catches jobs dispatched between statements 1 and 2.
    cancel_running_sql = f"""
    -- MATERIALIZED is essential: without it the planner may inline the
    -- LIMIT-ed matching CTE into the UPDATE as a nested loop and update
    -- more rows than the LIMIT admits.
    -- Same keyset window as the pending/scheduled arm, against the same
    -- defect with one twist: a row this arm handles STAYS 'running' (the
    -- worker owns the terminal write), so without `id > cursor` every
    -- pass re-walks the rows it already moved to cancel_phase = 1.
    WITH matching AS MATERIALIZED (
        SELECT id
        FROM "{schema}".jobs
        WHERE {conditions_str}
          AND {_RUNNING_ELIGIBILITY_SQL}
          -- Same ownership partition as the pending/scheduled arm: a running
          -- node's cancel is acted on by the workflow engine, so a phase stamped
          -- here is never read.
          AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}
          AND id > ${cursor_ph}::uuid
        ORDER BY id
        LIMIT ${limit_ph}
    ),
    -- Same restriction-clause shape as the pending/scheduled arm above,
    -- for the same reason and against the same defect: a FROM-join on
    -- `matching` lets the planner Seq Scan `jobs` and apply the
    -- status/cancel_phase predicates as a post-scan filter, so each batch
    -- re-walks the rows earlier batches already moved to cancel_phase=1.
    -- See that arm's comment for why `= ANY (<array>)` turns the id list
    -- into per-row index probes instead.
    batch_ids AS MATERIALIZED (
        -- Same cursor contract as the pending/scheduled arm above.
        SELECT array_agg(id ORDER BY id) AS ids,
               (SELECT id FROM matching ORDER BY id DESC LIMIT 1) AS last_id
        FROM matching
    ),
    cancel_requested AS (
        UPDATE "{schema}".jobs AS j
        SET cancel_requested_at = clock_timestamp(), cancel_phase = 1
        WHERE j.id = ANY ((SELECT ids FROM batch_ids)::uuid[])
          AND {_RUNNING_ELIGIBILITY_SQL}
          AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}
        RETURNING j.id, OLD.locked_by_worker AS locked_by_worker
    )
    SELECT
        (SELECT count(*)::int FROM matching) AS matched_count,
        (SELECT last_id FROM batch_ids) AS last_id,
        (SELECT count(*)::int FROM cancel_requested) AS cancel_requested,
        (SELECT array_agg(id ORDER BY id) FROM cancel_requested) AS cancel_requested_ids,
        (SELECT array_agg(locked_by_worker ORDER BY id) FROM cancel_requested) AS cancel_requested_workers
    """

    event_batch_sql = INSERT_EVENTS_DETAIL_BATCH_SQL.format(schema=schema)
    cr_detail = jsonb_param(
        {"reason": sanitize_nul_str(sanitize_surrogates(reason))} if reason is not None else {}
    )

    cancelled_ids: list[UUID] = []
    cancel_requested_ids: list[UUID] = []
    notify_targets: list[NotifyTarget] = []

    async def _handle_ps_batch(
        conn: ConnLike, row: asyncpg.Record
    ) -> tuple[int, Callable[[], None]]:
        count = int(row["cancelled_directly"])
        if count == 0:
            return 0, lambda: None
        batch_ids: list[UUID] = list(row["cancelled_ids"] or [])
        prev_statuses: dict[UUID, str] = dict(
            zip(batch_ids, list(row["cancelled_prev_statuses"] or []), strict=True)
        )
        # Per-row detail: from_state is each job's own pre-cancel status ,
        # sharing one detail across the unnest would stamp a single
        # from_state on every event in a mixed pending/scheduled batch.
        await conn.execute(
            event_batch_sql,
            batch_ids,
            [
                jsonb_param({"from_state": prev_statuses[jid], "to_state": "cancelled"})
                for jid in batch_ids
            ],
            "state_change",
        )
        # The cancel_request detail is uniform across the batch; the same
        # two-column template keeps the write one statement per batch.
        await conn.execute(
            event_batch_sql,
            batch_ids,
            [cr_detail] * len(batch_ids),
            "cancel_request",
        )

        def _publish() -> None:
            cancelled_ids.extend(batch_ids)

        # The drain invokes this only after COMMIT is acknowledged: a batch
        # that rolls back or is retried contributes no phantom ids.
        return count, _publish

    async def _handle_running_batch(
        conn: ConnLike, row: asyncpg.Record
    ) -> tuple[int, Callable[[], None]]:
        count = int(row["cancel_requested"])
        if count == 0:
            return 0, lambda: None
        batch_ids: list[UUID] = list(row["cancel_requested_ids"] or [])
        workers: list[UUID | None] = list(row["cancel_requested_workers"] or [])
        await conn.execute(
            event_batch_sql,
            batch_ids,
            [cr_detail] * len(batch_ids),
            "cancel_request",
        )

        def _publish() -> None:
            cancel_requested_ids.extend(batch_ids)
            notify_targets.extend(
                NotifyTarget(job_id=jid, worker_id=wid)
                for jid, wid in zip(batch_ids, workers, strict=True)
                if wid is not None
            )

        # Same post-COMMIT publication rule as the pending/scheduled phase.
        return count, _publish

    # The two-arm drain as bounded fixpoint rounds. A single
    # pair of passes loses matching rows that a concurrent re-pend
    # moves behind the pending arm's keyset cursor mid-drain: the row
    # was 'running' (or phase!=0) when the pending arm windowed past
    # its id, so no window ever held it, and the running arm, strictly
    # after the pending arm, matching only running+phase-0, cannot
    # see the re-pended row either. Each subsequent round re-walks from the
    # bottom of the key space (`_UUID_MIN`), so a re-pended straggler
    # is matched by round N+1's pending arm whatever id it carries.
    #
    # Termination and cost: a round stops the loop only when neither arm
    # windowed a single row. A non-empty window whose rows all failed the
    # EPQ re-check still requires another round: such a row may have moved
    # into the other arm, so zero commits is not proof of an empty match set.
    # `_MAX_CANCEL_DRAIN_ROUNDS` bounds the loop outright, because a
    # live claim/fail/retry churn on matching rows re-feeds the match
    # set every round and an uncapped fixpoint would chase it forever.
    # Ids cannot repeat across rounds: arm 1's rows land terminal
    # 'cancelled' (epq re-check rejects them forever after) and arm 2's
    # rows leave the running arm's phase-0 predicate, so the result
    # totals stay exactly-once.
    #
    # A capped call carries its remaining allowance into each arm and stops
    # before starting an arm or a round that has none left: the cap bounds
    # the WRITE, so a review-and-confirm caller can never cancel more than the
    # number it showed the operator.
    def _remaining() -> int | None:
        if max_affected is None:
            return None
        return max_affected - (len(cancelled_ids) + len(cancel_requested_ids))

    for _round in range(_MAX_CANCEL_DRAIN_ROUNDS):
        remaining = _remaining()
        if remaining == 0:
            break
        pending_matched = await _drain_cancel_batches(
            pool,
            cancel_ps_sql,
            params,
            batch_size,
            statement_timeout_ms,
            _handle_ps_batch,
            limit=remaining,
        )
        remaining = _remaining()
        if remaining == 0:
            break
        running_matched = await _drain_cancel_batches(
            pool,
            cancel_running_sql,
            params,
            batch_size,
            statement_timeout_ms,
            _handle_running_batch,
            limit=remaining,
        )
        if not (pending_matched or running_matched):
            break

    total_affected = len(cancelled_ids) + len(cancel_requested_ids)
    result = BulkCancelResult(
        cancelled_directly=len(cancelled_ids),
        cancel_requested=len(cancel_requested_ids),
        cancelled_ids=tuple(cancelled_ids),
        cancel_requested_ids=tuple(cancel_requested_ids),
        cap_reached=max_affected is not None and total_affected == max_affected,
    )
    return result, notify_targets


async def _list_cancel_candidates(
    pool: CheckoutPool,
    schema: str,
    filter: JobFilter,
    *,
    limit: int,
) -> tuple[UUID, ...]:
    """The ids of the jobs a bulk cancel for *filter* would write, capped at *limit*.

    The read half of the same contract :func:`_cancel_where` writes: one
    predicate (:data:`CANCEL_WRITE_ELIGIBILITY_SQL` plus the filter's own
    conditions and the ownership partition), so a reviewer's "these jobs
    match" and the write it authorises can never describe different
    populations. The count is the length of the returned ids.

    Deliberately not the whole match set's ids: the caller passes the probe
    limit it cares about (a review page passes its cap plus one, to tell "at
    the cap" from "over it") and the statement stops there, so an enormous
    target materialises at most that many rows. A sparse target can still
    examine more rows while looking for them, so query-time enforcement
    remains the pool's command/statement timeout rather than this LIMIT.

    The returned order is unspecified; a caller binding the set (a digest,
    a set comparison) sorts. A bound below the match count selects an
    arbitrary subset, which is fine for the only decisions a probe drives:
    "over the cap" (length) and "the set changed" (full-set digest, compared
    only once the target is within the cap).
    """
    require_schema(schema)
    validate_positive("limit", limit)
    filter_sql = build_filter_conditions(filter)
    conditions_str = " AND ".join(filter_sql.conditions) if filter_sql.conditions else "TRUE"
    limit_ph = len(filter_sql.params) + 1
    sql = f"""
        SELECT id
        FROM "{schema}".jobs
        WHERE {conditions_str}
          AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}
          AND {CANCEL_WRITE_ELIGIBILITY_SQL}
        LIMIT ${limit_ph}
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(sql, *filter_sql.params, limit)
    return tuple(row["id"] for row in rows)
