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

The bucket's ``draining`` mark (a cap that shrank below the row's slot index, or
was cleared) is honoured on this surface exactly as on the leased one: a
``draining`` row is never free capacity, so neither the free arm nor the steal
takes one, and a release DELETES it rather than freeing it. A run already
holding its own marked row keeps using it — re-entry is not a new acquisition —
and the mark survives re-entry, so its release still retires the row. One
bucket consumed by both surfaces therefore cannot resurrect a shrunken cap one
released seat at a time.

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
    unresolved_live_member_predicate,
)

# ruff: noqa: S608  # Why: every statement here is module-constant text whose only token is the validated schema; the fragments it concatenates are the same module-level vocabulary, and every caller-controlled value is $-bound.

#: The structural self-deadlock check a DENIED child flow runs before it
#: concedes to ordinary backoff: does the ancestor chain that is WAITING on this
#: flow hold every non-draining slot of the bucket it was just denied?
#:
#: Three conditions, one read-only snapshot, no locks:
#:
#: 1. an unbroken chain of NON-TERMINAL ancestors, each link proven by an
#:    active UNBOUNDED child-join hold (``wf_signals`` ``__child__:<id>``,
#:    ``held``, ``expires_at IS NULL``) — a fire-and-forget child, a
#:    ``wait(timeout_s=…)`` join, an expired wait or a terminal ancestor breaks
#:    the chain, and the denial is then ordinary capacity contention;
#: 2. at least one strict ancestor in that chain holds a root-coupled slot of
#:    the denied bucket;
#: 3. EVERY non-draining slot row is held as a root-coupled slot by a strict
#:    ancestor in that chain — an unrelated covered holder, a leased worker
#:    slot, or an acquirable free row is contention the waiter can outlive.
#:    Draining rows are ignored: their release deletes them, never capacity.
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
            AND s.signal_name = '__child__:' || w.id::text
            AND s.status = 'held'
            AND s.expires_at IS NULL
      )
      AND NOT (parent.id = ANY(w.path))
),
strict_ancestors AS (
    SELECT id FROM waiting_ancestors WHERE id <> $1::uuid
),
holding AS (
    SELECT DISTINCT a.id
    FROM strict_ancestors a
    JOIN {schema}.reservation_slots rs
      ON rs.job_id = a.id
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
      AND NOT other.draining
      AND (other.job_id IS NULL
           OR other.job_id NOT IN (SELECT id FROM strict_ancestors)
           OR other.held_by_worker_id IS NOT NULL
           OR other.lease_expires_at IS NOT NULL)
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

#: One bucket's fast-path acquisition, both local-table arms in one round trip:
#: an EXISTING hold by this run (the re-entrant arm — locked ``FOR UPDATE`` and
#: re-fenced so a concurrent reclaim or steal cannot leave ``reentered``
#: updating a cleared or foreign row under PostgreSQL EPQ; ``acquired_at``
#: survives), else a free row. The caller holds the run's root lock, so the
#: arms need no further serialization against the run's own claimants.
#:
#: ``draining`` rows are the surplus of a cap that shrank below their slot index:
#: they are not free capacity, so the free arm skips them exactly as the leased
#: statement's acquire does. The RE-ENTRANT arm deliberately does not skip them —
#: a run that already owns the row keeps using it, and the mark survives the
#: re-entry so its release deletes the row instead of freeing it.
#:
#: Dead-hold stealing is deliberately NOT inlined into this statement: under
#: PostgreSQL ``READ COMMITTED``, EvalPlanQual refreshes only the locked
#: ``reservation_slots`` tuple while correlated subqueries against ``jobs``
#: continue reading the statement's original snapshot. When neither an existing
#: hold nor a free slot matches here, the caller runs the two-statement
#: lock-then-verify steal below inside a savepoint so liveness is always
#: verified under a fresh post-lock snapshot.
RUN_RESERVATION_ACQUIRE_BUCKET_SQL = """\
WITH held AS MATERIALIZED (
    -- This run's own seat in the bucket (the re-entrant arm's premise).
    -- Locked FOR UPDATE so a concurrent reclaim/steal fails EPQ cleanly here
    -- rather than letting reentered stamp a cleared or rival-owned row.
    SELECT rs.slot_index
    FROM {schema}.reservation_slots rs
    WHERE rs.bucket_name = $1
      AND rs.job_id = $2::uuid
      AND rs.held_by_worker_id IS NULL
      AND rs.lease_expires_at IS NULL
    ORDER BY rs.slot_index
    LIMIT 1
    FOR UPDATE
),
reentered AS (
    -- Re-entry REFRESHES staleness only: ``acquired_at`` is the hold's own
    -- lifecycle stamp and must keep reading the instant this run took the seat.
    UPDATE {schema}.reservation_slots rs
    SET last_used_at = clock_timestamp()
    FROM held h
    WHERE rs.bucket_name = $1
      AND rs.slot_index = h.slot_index
      AND rs.job_id = $2::uuid
      AND rs.held_by_worker_id IS NULL
      AND rs.lease_expires_at IS NULL
    RETURNING rs.slot_index
),
free_slot AS MATERIALIZED (
    SELECT rs.slot_index
    FROM {schema}.reservation_slots rs
    WHERE rs.bucket_name = $1
      AND rs.job_id IS NULL
      AND NOT rs.draining
      AND NOT EXISTS (SELECT 1 FROM held)
    ORDER BY rs.slot_index
    LIMIT 1
    FOR UPDATE SKIP LOCKED
),
claimed AS (
    UPDATE {schema}.reservation_slots rs
    SET job_id = $2::uuid,
        held_by_worker_id = NULL,
        acquired_at = clock_timestamp(),
        lease_expires_at = NULL,
        last_used_at = clock_timestamp()
    FROM free_slot f
    WHERE rs.bucket_name = $1
      AND rs.slot_index = f.slot_index
    RETURNING rs.slot_index
)
SELECT slot_index FROM reentered
UNION ALL
SELECT slot_index FROM claimed"""

#: Statement 1 of the acquire-time steal fallback: lock one candidate row
#: (preferring a row freed between snapshots over a dead-run hold) using
#: ``FOR UPDATE OF rs SKIP LOCKED`` and skipping slot indexes already checked in
#: this acquire attempt. A ``draining`` row is never a candidate: it is the
#: surplus of a shrunk cap, so claiming it would hand a run a seat the operator
#: removed and keep the row from the deletion its release owes — and locking it
#: here would block that row's own release until this savepoint ends. Locks ONLY
#: ``reservation_slots`` — never a dead holder's root row — preserving the
#: canonical lock order.
RUN_RESERVATION_LOCK_STEAL_CANDIDATE_SQL = (
    """\
SELECT rs.slot_index
FROM {schema}.reservation_slots rs
WHERE rs.bucket_name = $1
  AND NOT rs.draining
  AND NOT (rs.slot_index = ANY($2::int[]))
  AND (
      rs.job_id IS NULL
      OR (
          rs.job_id IS NOT NULL
          AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
      )
  )
ORDER BY (rs.job_id IS NULL) DESC, rs.slot_index
LIMIT 1
FOR UPDATE OF rs SKIP LOCKED"""
)

#: Statement 2 of the acquire-time steal fallback: runs under a fresh post-lock
#: snapshot on the single ``(bucket_name, slot_index)`` row already locked by
#: :data:`RUN_RESERVATION_LOCK_STEAL_CANDIDATE_SQL`, claiming it only if it is
#: still free or still satisfies :func:`run_coupled_dead_hold_predicate`.
#: The ``draining`` exclusion belongs to Statement 1 and only there: this
#: statement runs on the row that statement already locked, so the mark cannot
#: change under it and re-testing it here would be an unreachable branch.
RUN_RESERVATION_CLAIM_LOCKED_SLOT_SQL = (
    """\
UPDATE {schema}.reservation_slots rs
SET job_id = $2::uuid,
    held_by_worker_id = NULL,
    acquired_at = clock_timestamp(),
    lease_expires_at = NULL,
    last_used_at = clock_timestamp()
WHERE rs.bucket_name = $1
  AND rs.slot_index = $3
  AND (
      rs.job_id IS NULL
      OR (
          rs.job_id IS NOT NULL
          AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
      )
  )
RETURNING rs.slot_index"""
)

#: One bucket's materialised row count — the acquire's empty-bucket probe. Denial is
#: ordinary contention: the heal only runs when the bucket holds NO row at all
#: (the fleet's idle-row reclaim deletes a keyed bucket's rows out from under it
#: once every holder is gone, and a registered bucket is never re-materialised by
#: the registry alone). A bucket that holds fewer rows than the caller's
#: registration declares is a cap that SHRANK, so healing it would recreate the
#: indices a ``draining`` reconcile deleted and hand the run a seat the operator
#: removed.
RUN_RESERVATION_SLOT_COUNT_SQL = """\
SELECT count(*)::int AS slot_rows
FROM {schema}.reservation_slots
WHERE bucket_name = $1"""

#: The O(1) short-circuit of the eager drain seat: any reservation-scoped node
#: of this run that can still do work (running, or pending/scheduled without a
#: resolved non-claimable ``blocking_reason`` such as ``failed_parent``) means
#: the run is live and its seat stays. Reads the maintenance derivation's own
#: liveness leg (:func:`unresolved_live_member_predicate`), so a fail-closed
#: cascade block does not strand a drained run's seat until the next leader
#: sweep tick.
RUN_RESERVATION_LIVE_WORK_SQL = (
    """\
SELECT EXISTS (
    SELECT 1 FROM {schema}.jobs n
    WHERE (n.metadata->>'flow_id')::uuid = $1::uuid
      AND n.metadata ? 'flow_id'
      AND n.step_key <> '__flow__'
      AND """
    + unresolved_live_member_predicate("n")
    + """
      AND """
    + ordinary_member_predicate("n")
    + """
)"""
)

#: The root-locked transactional release: every run-coupled hold of the named
#: runs whose root is terminal or absent and whose graph has drained. Callers
#: MUST hold ``FOR UPDATE`` on the named ``__flow__`` root rows in the same
#: transaction (e.g. ``cancel_workflow_run``), which pins the root state against
#: concurrent retry; standalone callers without a root lock use the
#: two-statement lock-then-verify pair below instead.
#:
#: A ``draining`` row is the surplus of a cap that shrank below its slot index, so
#: the release DELETES it instead of freeing it: a freed surplus row would be
#: reacquirable by the next run and let the cap creep back one released seat at a
#: time. ``victims`` locks every target (canonical ``(bucket_name, slot_index)``
#: order) and returns the locked ``draining`` value, so the two write arms are
#: classified under the lock and are disjoint.
RELEASE_DEAD_RUN_SLOTS_FOR_FLOW_SQL = (
    """\
WITH victims AS MATERIALIZED (
    SELECT rs.bucket_name, rs.slot_index, rs.draining
    FROM {schema}.reservation_slots rs
    WHERE rs.job_id = ANY($1::uuid[])
      AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
    ORDER BY rs.bucket_name, rs.slot_index
    FOR UPDATE OF rs SKIP LOCKED
),
purged AS (
    DELETE FROM {schema}.reservation_slots rs
    USING victims v
    WHERE rs.bucket_name = v.bucket_name
      AND rs.slot_index = v.slot_index
      AND v.draining
    RETURNING rs.bucket_name, rs.slot_index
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
  AND NOT v.draining
RETURNING rs.bucket_name, rs.slot_index"""
)

#: Statement 1 of standalone per-flow release (no root lock held): lock dead
#: run-coupled slots owned by the named flows in canonical
#: ``(bucket_name, slot_index)`` order, then hand the locked keys to
#: :data:`RECLAIM_LOCKED_DEAD_RUN_SLOTS_SQL` under a fresh post-lock snapshot.
RELEASE_DEAD_RUN_SLOTS_LOCK_SQL = (
    """\
SELECT rs.bucket_name, rs.slot_index
FROM {schema}.reservation_slots rs
WHERE rs.job_id = ANY($1::uuid[])
  AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
ORDER BY rs.bucket_name, rs.slot_index
FOR UPDATE OF rs SKIP LOCKED"""
)

#: Statement 1 of the bounded reclaim sweep (the third leak-defense layer):
#: lock ONE bounded window of candidate dead run-coupled holds in canonical
#: ``(bucket_name, slot_index)`` order without blocking peers. Returns 0 rows
#: when idle so the caller skips Statement 2 completely.
RECLAIM_DEAD_RUN_SLOTS_LOCK_SQL = (
    """\
SELECT rs.bucket_name, rs.slot_index
FROM {schema}.reservation_slots rs
WHERE rs.job_id IS NOT NULL
  AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
ORDER BY rs.bucket_name, rs.slot_index
LIMIT $1
FOR UPDATE OF rs SKIP LOCKED"""
)

#: Statement 2 shared by standalone release and the reclaim sweep: re-verifies
#: :func:`run_coupled_dead_hold_predicate` under a fresh post-lock snapshot on
#: the exact ``(bucket_name, slot_index)`` pairs already locked in the current
#: transaction, clearing only holds that are still dead and drained. Because
#: the rows are already locked, no newly created live run or retried live run
#: can be wiped out by a stale READ COMMITTED snapshot.
#:
#: The two write arms split on the allocated row's own ``draining`` mark and
#: are therefore disjoint: a surplus row is DELETED (freeing it would hand the
#: next run a seat the shrunken cap no longer has), every other row is freed.
#: ``victims`` evaluates the dead-hold predicate once per row and pins the mark
#: the two arms split on; the rows are already locked by the caller's first
#: statement, so its ``FOR UPDATE`` is a re-lock, not a wait. Both arms count
#: into ``reclaimed``, so the sweep's progress report keeps meaning "seats the
#: bucket got back plus surplus rows retired".
RECLAIM_LOCKED_DEAD_RUN_SLOTS_SQL = (
    """\
WITH locked(bucket_name, slot_index) AS (
    SELECT * FROM unnest($1::text[], $2::int[])
),
victims AS MATERIALIZED (
    SELECT rs.bucket_name, rs.slot_index, rs.draining
    FROM {schema}.reservation_slots rs
    JOIN locked l
      ON rs.bucket_name = l.bucket_name
     AND rs.slot_index = l.slot_index
    WHERE rs.job_id IS NOT NULL
      AND """
    + run_coupled_dead_hold_predicate("rs")
    + """
    FOR UPDATE OF rs
),
purged AS (
    DELETE FROM {schema}.reservation_slots rs
    USING victims v
    WHERE rs.bucket_name = v.bucket_name
      AND rs.slot_index = v.slot_index
      AND v.draining
    RETURNING rs.slot_index
),
freed AS (
    UPDATE {schema}.reservation_slots rs
    SET job_id = NULL,
        held_by_worker_id = NULL,
        acquired_at = NULL,
        lease_expires_at = NULL,
        last_used_at = clock_timestamp()
    FROM victims v
    WHERE rs.bucket_name = v.bucket_name
      AND rs.slot_index = v.slot_index
      AND NOT v.draining
    RETURNING rs.slot_index
)
SELECT ((SELECT count(*) FROM purged) + (SELECT count(*) FROM freed))::int AS reclaimed"""
)

#: One boolean over a ``reservation_slots`` row: is this run-coupled hold due
#: for reclaim? Computed once per held row in :data:`RUN_RESERVATION_BACKLOG_SQL`
#: so the correlated liveness subqueries do not run three times per row.
_DEAD_HOLD_EXPRESSION = "(\n" + run_coupled_dead_hold_predicate("rs") + "\n)"

#: The leader's backlog read behind the two run-hold gauges. A run-coupled hold
#: whose root is terminal but whose graph is still unwinding is NOT reclaimable
#: yet (the barrier) and is counted live, so the two counts plus the oldest-age
#: gauge separate healthy holds from holds orphaned behind repeated reclaim
#: failures — the distinction an undifferentiated slots-used count cannot make.
RUN_RESERVATION_BACKLOG_SQL = (
    """\
WITH holds AS (
    SELECT rs.acquired_at,
           """
    + _DEAD_HOLD_EXPRESSION
    + """ AS is_reclaimable
    FROM {schema}.reservation_slots rs
    WHERE rs.job_id IS NOT NULL
      AND rs.held_by_worker_id IS NULL
      AND rs.lease_expires_at IS NULL
)
SELECT count(*) FILTER (WHERE NOT is_reclaimable)::int AS live_holds,
       count(*) FILTER (WHERE is_reclaimable)::int AS reclaimable_holds,
       COALESCE(
           GREATEST(
               0.0,
               EXTRACT(EPOCH FROM (
                   clock_timestamp()
                   - min(acquired_at) FILTER (WHERE is_reclaimable)
               ))
           ),
           0.0
       )::float8 AS oldest_reclaimable_age_seconds
FROM holds"""
)
