"""The run-reservation lifecycle statements: the O(1) liveness probe the eager
release short-circuits on, the multi-bucket acquire, the standalone release, the
bounded reclaim sweep, and the leader backlog read.

A run-coupled hold is a ``reservation_slots`` row with ``job_id`` = the run's
``__flow__`` root id, ``held_by_worker_id IS NULL`` and ``lease_expires_at IS
NULL``: the seat is owed for exactly as long as the root row is live, so a
worker crash, a drain, a retry backoff or a multi-day human hold can never
false-expire it and no worker's heartbeat is involved. ``acquired_at`` is the
hold's own lifecycle stamp — a fresh acquisition and a dead-root steal stamp it,
a re-entrant acquisition by the same run preserves it, and every release clears
it.

The canonical lock order the whole module obeys is
``jobs(own live root) -> jobs(children) -> reservation_slots ORDER BY
(bucket_name, slot_index)``: the acquire takes the acquiring run's own root row
first and then walks its buckets in name order, every release locks the target
slot rows in ``(bucket_name, slot_index)`` order, and none of them ever locks
the root or the node rows of the run whose hold it reclaims (those liveness
checks are unlocked MVCC reads, so a reclaim seat cannot invert the order
against a terminalization door).

The schema identifier is the only interpolated value (validated at
WorkflowSql.build); every caller-controlled value uses ``$N`` positional
parameter binding (the JSONB-landmine rule, _sql.py's docstring).
"""

from __future__ import annotations

from taskq.workflows._sql_status import (
    TERMINAL_STATUS_SQL,
    ordinary_member_predicate,
    run_coupled_dead_hold_predicate,
    run_coupled_hold_shape_predicate,
)

# ruff: noqa: S608  # Why: every statement here is module-constant text whose only token is the validated schema; the fragments it concatenates are the same module-level vocabulary, and every caller-controlled value is $-bound.

#: The structural self-deadlock check a DENIED child flow runs before it
#: concedes to ordinary backoff: does the ancestor chain that is WAITING on this
#: flow hold every slot of the bucket it was just denied?
#:
#: Three conditions, one read-only snapshot, no locks:
#:
#: 1. an unbroken chain of NON-TERMINAL ancestors, each link proven by an
#:    active UNBOUNDED child-join hold (``wf_signals`` ``__child__:<id>``,
#:    ``held``, ``expires_at IS NULL``) — a fire-and-forget child, a
#:    ``wait(timeout_s=…)`` join, an expired wait or a terminal ancestor breaks
#:    the chain, and the denial is then ordinary capacity contention;
#: 2. at least one ancestor in that chain holds a root-coupled slot of the
#:    denied bucket;
#: 3. EVERY slot row of the bucket is held by a root in that chain — a bucket
#:    with an unrelated holder, or a free row, is contention the waiter can
#:    outlive.
#:
#: The walk is cycle-safe (a visited path stops a ``parent_flow_id`` loop) and
#: FULL DEPTH — it is never truncated at ``DEFAULT_SPAWN_MAX_DEPTH``, because an
#: unexamined link must never be silently classified as ordinary contention.
#: ``pg_input_is_valid`` keeps a hand-crafted non-UUID parent link from raising
#: mid-walk; it simply ends the chain, which is the conservative answer.
RUN_RESERVATION_ANCESTOR_DEADLOCK_SQL = (
    """\
WITH RECURSIVE waiting_ancestors AS (
    SELECT root.id,
           root.metadata->>'parent_flow_id' AS parent_text,
           ARRAY[root.id] AS path
    FROM {schema}.jobs root
    WHERE root.id = $1::uuid
      AND root.step_key = '__flow__'
      -- A terminal child has already released its parent's join obligation;
      -- any post-terminal work it still owes is ordinary contention.
      AND root.status NOT IN """
    + TERMINAL_STATUS_SQL
    + """
    UNION ALL
    SELECT parent.id,
           parent.metadata->>'parent_flow_id',
           w.path || parent.id
    FROM waiting_ancestors w
    JOIN {schema}.jobs child ON child.id = w.id
    JOIN {schema}.jobs parent
      ON parent.id = CASE WHEN pg_input_is_valid(w.parent_text, 'uuid')
                          THEN w.parent_text::uuid END
     AND parent.step_key = '__flow__'
    WHERE parent.status NOT IN """
    + TERMINAL_STATUS_SQL
    + """
      AND EXISTS (
          SELECT 1 FROM {schema}.wf_signals s
          WHERE s.workflow_id = parent.id
            AND s.signal_name = '__child__:' || child.id::text
            AND s.status = 'held'
            AND s.expires_at IS NULL
      )
      AND NOT (parent.id = ANY(w.path))
),
holding AS (
    SELECT DISTINCT w.id
    FROM waiting_ancestors w
    JOIN {schema}.reservation_slots rs
      ON rs.job_id = w.id
     AND rs.bucket_name = $2
     AND """
    + run_coupled_hold_shape_predicate("rs")
    + """
)
SELECT array_agg(h.id)::text[] AS ancestor_ids
FROM holding h
WHERE NOT EXISTS (
    SELECT 1 FROM {schema}.reservation_slots other
    WHERE other.bucket_name = $2
      AND (other.job_id IS NULL
           OR other.job_id NOT IN (SELECT id FROM waiting_ancestors))
)"""
)

#: The acquire's root seat: the run's own live ``__flow__`` row, locked FOR
#: UPDATE. This is the acquisition's serialization point — two parallel entry
#: nodes of one run take it in turn, so the second sees the first's hold and
#: re-enters it instead of consuming a second seat. It is also the canonical
#: lock DAG's first seat, so the order against every terminalization door is
#: the global one.
RUN_RESERVATION_ROOT_LOCK_SQL = """\
SELECT status FROM {schema}.jobs
WHERE id = $1::uuid AND step_key = '__flow__'
FOR UPDATE"""

#: One bucket's acquisition, both arms in one round trip: an EXISTING hold by
#: this run (the re-entrant arm — the row is only re-stamped, so the hold's
#: original ``acquired_at`` survives), else a free row, else a dead run's own
#: hold (the steal arm, the second leak-defense layer). The caller holds the
#: run's root lock, so the arms need no further serialization against the run's
#: own claimants.
#:
#: The steal arm locks ONLY ``reservation_slots`` (``FOR UPDATE OF rs SKIP
#: LOCKED``) and reads the dead holder's root and nodes through unlocked MVCC
#: checks: locking the dead holder's root here would invert the canonical order
#: against the very transaction trying to release it.
#:
#: A free row is preferred over a steal: the steal is the last resort, and a
#: dead run's own release door (or the sweep) frees its seat without help.
RUN_RESERVATION_ACQUIRE_BUCKET_SQL = """\
WITH held AS MATERIALIZED (
    -- This run's own seat in the bucket (the re-entrant arm's premise).
    SELECT rs.slot_index
    FROM {schema}.reservation_slots rs
    WHERE rs.bucket_name = $1
      AND rs.job_id = $2::uuid
      AND rs.held_by_worker_id IS NULL
    ORDER BY rs.slot_index
    LIMIT 1
),
reentered AS (
    -- Re-entry REFRESHES staleness only: ``acquired_at`` is the hold's own
    -- lifecycle stamp and must keep reading the instant this run took the seat.
    UPDATE {schema}.reservation_slots rs
    SET last_used_at = clock_timestamp()
    FROM held h
    WHERE rs.bucket_name = $1
      AND rs.slot_index = h.slot_index
    RETURNING rs.slot_index
),
free_slot AS MATERIALIZED (
    SELECT rs.slot_index
    FROM {schema}.reservation_slots rs
    WHERE rs.bucket_name = $1
      AND rs.job_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM held)
    ORDER BY rs.slot_index
    LIMIT 1
    FOR UPDATE SKIP LOCKED
),
stolen AS MATERIALIZED (
    -- The dead-root steal: a run that died holding its seat (its root is
    -- terminal or gone) frees it for the next run. The victim predicate is the
    -- release and sweep layers' own (the root is dead AND the cooperative-cancel
    -- barrier is clear), so a steal and a reclaim can never disagree about what
    -- a dead hold is.
    SELECT rs.slot_index
    FROM {schema}.reservation_slots rs
    WHERE rs.bucket_name = $1
      AND rs.job_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM held)
      AND NOT EXISTS (SELECT 1 FROM free_slot)
      AND __dead_hold__
    ORDER BY rs.slot_index
    LIMIT 1
    FOR UPDATE OF rs SKIP LOCKED
),
candidate AS MATERIALIZED (
    SELECT slot_index FROM free_slot
    UNION ALL
    SELECT slot_index FROM stolen
),
claimed AS (
    UPDATE {schema}.reservation_slots rs
    SET job_id = $2::uuid,
        held_by_worker_id = NULL,
        acquired_at = clock_timestamp(),
        lease_expires_at = NULL,
        last_used_at = clock_timestamp()
    FROM candidate c
    WHERE rs.bucket_name = $1
      AND rs.slot_index = c.slot_index
    RETURNING rs.slot_index
)
SELECT slot_index FROM reentered
UNION ALL
SELECT slot_index FROM claimed""".replace("__dead_hold__", run_coupled_dead_hold_predicate("rs"))

#: One bucket's materialised row count — the acquire's shortfall probe. Denial is
#: ordinary contention: the heal only runs when the bucket actually holds fewer
#: rows than its registration declares (the fleet's idle-row reclaim deletes a
#: keyed bucket's rows out from under it once every holder is gone, and a
#: registered bucket is never re-materialised by the registry alone).
RUN_RESERVATION_SLOT_COUNT_SQL = """\
SELECT count(*)::int AS slot_rows
FROM {schema}.reservation_slots
WHERE bucket_name = $1"""

#: The O(1) short-circuit of the eager release: any reservation-scoped node of
#: this run that can still do work (pending, scheduled or running) means the run
#: is live and its seat stays. The exclusions are the run-membership
#: predicate's — a post-terminal effect or a loop escalation acquires no run
#: seat, so its tail must not hold the run's seats.
RUN_RESERVATION_LIVE_WORK_SQL = (
    """\
SELECT EXISTS (
    SELECT 1 FROM {schema}.jobs n
    WHERE (n.metadata->>'flow_id')::uuid = $1::uuid
      AND n.metadata ? 'flow_id'
      AND n.step_key <> '__flow__'
      AND n.status IN ('pending', 'scheduled', 'running')
      AND """
    + ordinary_member_predicate("n")
    + """
)"""
)

#: The standalone release: every run-coupled hold of the named runs whose root
#: is terminal or absent and whose graph has drained. Callers hold the
#: terminalization transaction that just ended these runs; the slot locks are
#: ``SKIP LOCKED`` in ``(bucket_name, slot_index)`` order, so the statement never
#: queues behind a peer and never blocks the door that owns the root row.
#:
#: ``$1`` is the caller's bounded set of run ids — the batch is the caller's own
#: bound (a batch window, one eager drain, or one sweep pass), and each run
#: holds at most the buckets its own declaration named.
RELEASE_DEAD_RUN_SLOTS_FOR_FLOW_SQL = (
    """\
WITH victims AS MATERIALIZED (
    SELECT rs.bucket_name, rs.slot_index
    FROM {schema}.reservation_slots rs
    WHERE rs.job_id = ANY($1::uuid[])
      AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
    ORDER BY rs.bucket_name, rs.slot_index
    FOR UPDATE OF rs SKIP LOCKED
)
UPDATE {schema}.reservation_slots rs
SET job_id = NULL,
    held_by_worker_id = NULL,
    acquired_at = NULL,
    lease_expires_at = NULL,
    last_used_at = clock_timestamp()
FROM victims v
WHERE rs.bucket_name = v.bucket_name
  AND rs.slot_index = v.slot_index
RETURNING rs.bucket_name, rs.slot_index"""
)

#: The reclaim sweep (the third leak-defense layer): the same victims, ONE
#: bounded window per pass, committed between batches by the caller's drain.
#: The MATERIALIZED window is the bound — an unfenced LIMIT would let the
#: planner inline the CTE and move more rows than the LIMIT admits.
RECLAIM_DEAD_RUN_SLOTS_SWEEP_SQL = (
    """\
WITH due_slots AS MATERIALIZED (
    SELECT rs.bucket_name, rs.slot_index
    FROM {schema}.reservation_slots rs
    WHERE rs.job_id IS NOT NULL
      AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
    ORDER BY rs.bucket_name, rs.slot_index
    LIMIT $1
    FOR UPDATE OF rs SKIP LOCKED
),
reclaimed AS (
    UPDATE {schema}.reservation_slots rs
    SET job_id = NULL,
        held_by_worker_id = NULL,
        acquired_at = NULL,
        lease_expires_at = NULL,
        last_used_at = clock_timestamp()
    FROM due_slots w
    WHERE rs.bucket_name = w.bucket_name
      AND rs.slot_index = w.slot_index
    RETURNING rs.slot_index
)
SELECT count(*)::int AS reclaimed FROM reclaimed"""
)

#: One boolean over a ``reservation_slots`` row: is this run-coupled hold due
#: for reclaim? The backlog read below needs it as an expression it can FILTER
#: on and aggregate over, not as a WHERE leg.
_DEAD_HOLD_EXPRESSION = "(\n" + run_coupled_dead_hold_predicate("rs") + "\n)"

#: The leader's backlog read behind the two run-hold gauges. A run-coupled hold
#: whose root is terminal but whose graph is still unwinding is NOT reclaimable
#: yet (the barrier) and is counted live, so the two counts plus the oldest-age
#: gauge separate healthy holds from holds orphaned behind repeated reclaim
#: failures — the distinction an undifferentiated slots-used count cannot make.
RUN_RESERVATION_BACKLOG_SQL = (
    """\
SELECT count(*) FILTER (WHERE NOT """
    + _DEAD_HOLD_EXPRESSION
    + """)::int AS live_holds,
       count(*) FILTER (WHERE """
    + _DEAD_HOLD_EXPRESSION
    + """)::int AS reclaimable_holds,
       COALESCE(
           EXTRACT(EPOCH FROM (
               clock_timestamp()
               - min(rs.acquired_at) FILTER (WHERE """
    + _DEAD_HOLD_EXPRESSION
    + """)
           )),
           0.0
       )::float8 AS oldest_reclaimable_age_seconds
FROM {schema}.reservation_slots rs
WHERE rs.job_id IS NOT NULL
  AND rs.held_by_worker_id IS NULL
  AND rs.lease_expires_at IS NULL"""
)
