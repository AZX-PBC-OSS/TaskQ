"""The chain barrier's statements: the armed row's release, its crash-window
healer, its fail-closed fence, and the conservation summary it reports.

A barrier is born armed — pending, ``deps_pending = 1``,
``blocking_reason = 'chain_barrier'`` — with no ``wf_edge`` from its source (the
wait is a RESERVED dependency, not a join). It resolves by exactly one of three
write paths, all under the barrier row's own lock and never the run root's:
RELEASE (the chain drained cleanly — counter zeroed, marker stripped, one
``wf_join_fire`` row whose UNIQUE makes the fire exactly-once, queue notified);
FAIL-CLOSED (the source or a chain step failed — stamped ``failed_parent``
naming the row); DEAD FLOW (the root terminalized with the barrier still armed —
stamped ``flow_dead``, because a dead run would otherwise report a live wait
forever).

Access paths: ``jobs_wf_chain_barrier_idx`` (flow uuid, id, partial to the armed
shape) serves the reactive probe; ``jobs_wf_chain_barrier_walk_idx`` (id, same
partial shape) serves the healer's bounded cycle; ``jobs_wf_active_step_idx``
serves the drain tail's backward seek so the newest rows are reached first;
``jobs_wf_static_step_idx`` serves the chain source and cursor lookups.

The metadata keys ``wf_barrier_source`` / ``wf_barrier_steps`` are the row's own
record of what it drains, written at create and read by the settle and healer (a
process that never compiled the graph), so release does not depend on the
finalizer's process.
"""

from __future__ import annotations

from typing import Final

__all__ = [
    "BLOCKING_REASON_CHAIN_BARRIER",
    "CHAIN_BARRIER_LOCK_CANDIDATES_SQL",
    "CHAIN_BARRIER_RELEASE_PROBE_SQL",
    "CHAIN_BARRIER_SETTLE_SQL",
    "CHAIN_BARRIER_SUMMARY_SQL",
    "CHAIN_BARRIER_SWEEP_CANDIDATES_SQL",
    "STAMP_FAILED_CHAIN_BARRIER_SQL",
    "WF_BARRIER_SOURCE_KEY",
    "WF_BARRIER_STEPS_KEY",
    "WF_CHAIN_BARRIER_KEY",
]

#: The armed barrier's ``metadata.blocking_reason`` value (the create stamps
#: it; every statement here keys on it, and the partial index's predicate is
#: the same containment test).
BLOCKING_REASON_CHAIN_BARRIER: Final[str] = "chain_barrier"

#: The barrier row's own record of the ``chain_source`` node key it drains.
WF_BARRIER_SOURCE_KEY: Final[str] = "wf_barrier_source"

#: The barrier row's own record of its chain's step keys (a jsonb array of
#: step-key strings — the drain tail's live probe iterates them).
WF_BARRIER_STEPS_KEY: Final[str] = "wf_barrier_steps"

#: The run root's declaration stamp: the workflow compiles a ``chain_barrier``,
#: so every terminal of this run settles its armed barrier. The root row is
#: this fact's durable carrier — the finalize already reads the root under its
#: entry lock, so a barrier-free run pays no extra round trip and an
#: out-of-band terminal seat needs no wiring to know about the barrier.
WF_CHAIN_BARRIER_KEY: Final[str] = "wf_chain_barrier"

#: The failed terminal class: a row here died without absorbing (``crashed``
#: and ``abandoned`` are terminal states, never retried) — the barrier's
#: fail-closed fence keys on the same set the status derivation folds into
#: the failed class.
_FAILED_TERMINAL_SQL: Final[str] = "('failed','crashed','abandoned')"

#: The live statuses — the same set ``jobs_wf_active_step_idx`` is partial to,
#: spelled on the query side so the planner can prove the partial predicate.
_LIVE_STATUSES_SQL: Final[str] = "('pending','scheduled','running')"

#: The terminal statuses (``TERMINAL_SQL_SET``'s twin for the root's own
#: liveness test; the flow root is live exactly while it is 'running').
_TERMINAL_SQL: Final[str] = "('succeeded','failed','cancelled','crashed','abandoned')"


def _armed(alias: str) -> str:
    """The armed-barrier predicate for *alias*, spelled exactly as
    ``jobs_wf_chain_barrier_idx``'s own partial predicate: the three
    conjuncts are what let the planner use the tiny partial index instead of
    walking the run's — or the estate's — pending rows."""
    return (
        alias
        + ".status = 'pending' AND "
        + alias
        + ".deps_pending > 0 AND "
        + alias
        + '.metadata @> \'{{"blocking_reason": "'
        + BLOCKING_REASON_CHAIN_BARRIER
        + "\"}}'::jsonb"
    )


def _flow_row(alias: str) -> str:
    """The flow-scoped row predicate (the expression index's own clauses, so
    the run's node reads prove ``jobs_wf_flow_nodes_idx``)."""
    return (
        "("
        + alias
        + ".metadata->>'flow_id')::uuid = $1::uuid AND "
        + alias
        + ".metadata ? 'flow_id' AND "
        + alias
        + ".step_key IS NOT NULL"
    )


def _flow_of(barrier: str) -> str:
    """The barrier row's flow link, cast (the expression
    ``jobs_wf_chain_barrier_idx``/``jobs_wf_active_step_idx`` are keyed on)."""
    return "(" + barrier + ".metadata->>'flow_id')::uuid"


def _source_key_of(barrier: str) -> str:
    """The barrier row's own record of the chain source node key it drains."""
    return barrier + ".metadata->>'" + WF_BARRIER_SOURCE_KEY + "'"


def _step_keys_of(barrier: str) -> str:
    """The barrier row's own record of its chain's step keys as a text array.

    A missing or non-array record reads as the empty array so the probe does not
    error on a row it is trying to classify. A valid create always writes the
    chain's non-empty step-key array; the compiled summary body does not read
    this persisted record."""
    return (
        "ARRAY(\n"  # noqa: S608  # Why: the schema token is validated at WorkflowSql construction and every value is $N-bound; the only interpolation is this module's fixed metadata-key vocabulary.
        "               SELECT steps.step_key\n"
        "               FROM jsonb_array_elements_text(\n"
        "                        CASE\n"
        "                            WHEN jsonb_typeof("
        + barrier
        + ".metadata->'"
        + WF_BARRIER_STEPS_KEY
        + "') = 'array'\n"
        "                            THEN "
        + barrier
        + ".metadata->'"
        + WF_BARRIER_STEPS_KEY
        + "'\n"
        "                            ELSE '[]'::jsonb\n"
        "                        END\n"
        "                    ) AS steps(step_key)\n"
        "           )"
    )


def _probe_joins(flow: str, source_key: str, step_keys: str) -> str:
    """The disposition probes for one candidate barrier: the run root, the
    source row, the first failed chain row, and the newest live chain row.

    *flow*, *source_key* and *step_keys* are expressions the caller resolves
    the barrier's own record by (from ``metadata`` on the base row). Every join
    is a keyed index probe. Only the settle composes this text: the healer's
    walk must not ask other tables anything, or its ``LIMIT`` would bound its
    returned rows while the whole armed front was still probed every pass.
    """
    return (
        "-- The run root: live exactly while it is 'running'. A PK probe per\n"  # noqa: S608  # Why: same composition from module constants; every value is $N-bound.
        "-- barrier, taken FOR SHARE SKIP LOCKED. The lock is what makes the\n"
        "-- fact non-stale: a reopen of this root serializes with it, so the\n"
        "-- settle below cannot fence a run an operator already resumed.\n"
        "-- SKIP LOCKED is what keeps a barrier's resolution off the run's\n"
        "-- canonical root-first order: a root another seat holds is that\n"
        "-- seat's to settle, so this one leaves the barrier armed instead of\n"
        "-- queueing behind it (and never deadlocks against it).\n"
        "LEFT JOIN LATERAL (\n"
        "    SELECT r.status\n"
        "    FROM {schema}.jobs r\n"
        "    WHERE r.id = " + flow + "\n"
        "    FOR SHARE SKIP LOCKED\n"
        ") root ON true\n"
        "-- The source row: its terminal verdict is the streaming gate. A\n"
        "-- ``chain_source`` is a STATIC graph node, so ``map_index IS NULL`` is\n"
        "-- what proves ``jobs_wf_static_step_idx`` — the partial index that\n"
        "-- answers this backward seek from the run's own step key instead of\n"
        "-- walking ``jobs_pkey`` past every newer estate row.\n"
        "LEFT JOIN LATERAL (\n"
        "    SELECT s.status\n"
        "    FROM {schema}.jobs s\n"
        "    WHERE (s.metadata->>'flow_id')::uuid = " + flow + "\n"
        "      AND s.metadata ? 'flow_id'\n"
        "      AND s.step_key IS NOT NULL\n"
        "      AND s.map_index IS NULL\n"
        "      AND s.step_key = " + source_key + "\n"
        "    ORDER BY s.id DESC\n"
        "    LIMIT 1\n"
        ") src ON true\n"
        "-- The first failed row of this chain: the source itself or any\n"
        "-- emitted chain step. Take FOR SHARE on that terminal row until the\n"
        "-- fence commits: a manual retry's UPDATE takes FOR NO KEY UPDATE and\n"
        "-- serializes with FOR SHARE (so the retry either wins first and EPQ\n"
        "-- re-proves the row is no longer failed, or reopens the fence next),\n"
        "-- while concurrent healer and reactive settles stay compatible on\n"
        "-- FOR SHARE instead of deadlocking across (barrier, failed row).\n"
        "LEFT JOIN LATERAL (\n"
        "    SELECT f.id AS failed_id, f.step_key AS failed_step\n"
        "    FROM {schema}.jobs f\n"
        "    WHERE (f.metadata->>'flow_id')::uuid = " + flow + "\n"
        "      AND f.metadata ? 'flow_id'\n"
        "      AND f.step_key IS NOT NULL\n"
        "      AND f.status IN " + _FAILED_TERMINAL_SQL + "\n"
        "      AND (f.step_key = " + source_key + " OR f.step_key = ANY(" + step_keys + "))\n"
        "    ORDER BY f.id\n"
        "    LIMIT 1\n"
        "    FOR SHARE\n"
        ") failed ON true\n"
        "-- The drain tail: is any row of any chain step key still live? One\n"
        "-- backward seek per step key on jobs_wf_active_step_idx — the newest\n"
        "-- row first, so the live rows a draining chain keeps writing are hit\n"
        "-- before a completed step key's dead entries are walked. The seek's\n"
        "-- row is PROJECTED, never an EXISTS: an existence test lets the\n"
        "-- planner drop the ordering, and a dropped ordering turns this probe\n"
        "-- into a forward walk over the run's dead history.\n"
        "LEFT JOIN LATERAL (\n"
        "    SELECT newest_live.id\n"
        "    FROM unnest(" + step_keys + ") AS k(step_key)\n"
        "    JOIN LATERAL (\n"
        "        SELECT l.id\n"
        "        FROM {schema}.jobs l\n"
        "        WHERE (l.metadata->>'flow_id')::uuid = " + flow + "\n"
        "          AND l.metadata ? 'flow_id'\n"
        "          AND l.step_key IS NOT NULL\n"
        "          AND l.step_key = k.step_key\n"
        "          AND l.status IN " + _LIVE_STATUSES_SQL + "\n"
        "        ORDER BY l.id DESC\n"
        "        LIMIT 1\n"
        "    ) AS newest_live ON true\n"
        "    LIMIT 1\n"
        ") live ON true"
    )


#: The reactive release gate: this run's armed barriers whose source has
#: SUCCEEDED. While the source is still streaming nothing here matches, so a
#: chain branch's finalize pays one indexed probe and stops — the barrier is
#: locked only once the materialization is complete and the drain tail is the
#: only thing left to check. ``$1`` is the run id.
CHAIN_BARRIER_RELEASE_PROBE_SQL = (
    """\
SELECT j.id
FROM {schema}.jobs j
JOIN {schema}.jobs src
  ON (src.metadata->>'flow_id')::uuid = $1::uuid
 AND src.metadata ? 'flow_id'
 AND src.step_key IS NOT NULL
 AND src.map_index IS NULL
 AND src.step_key = j.metadata->>'"""
    + WF_BARRIER_SOURCE_KEY
    + """'
WHERE """
    + _flow_row("j")
    + """
  AND """
    + _armed("j")
    + """
  AND src.status = 'succeeded'
"""
)


#: The crash healer's walk: one bounded batch of the estate's armed barriers,
#: ``SKIP LOCKED`` so the pass never waits on a finalizer already settling a
#: row. ``$1`` is the batch bound.
#:
#: The walk runs in CEILING-BOUNDED CYCLES persisted in this arm's own
#: ``wf_rootless_sweep_state`` row (``cursor_a`` = last visited, ``cursor_b`` =
#: the cycle's snapshot ceiling). Advancing ``cursor_a`` keeps a long-lived
#: front from being re-read every pass; closing the cycle once the ceiling is
#: reached is the liveliness guarantee — every still-armed barrier is revisited
#: within ``ceil(armed at cycle start / $1)`` passes however fast new runs
#: arrive, so a crash window behind a steady arrival stream is healed instead
#: of being pushed forward forever. Both the walk and its settles ride the
#: sweep's single transaction, so the cursor can never claim a rolled-back row.
CHAIN_BARRIER_SWEEP_CANDIDATES_SQL = (
    """\
WITH cur AS (
    -- The walk's persisted cycle. FOR UPDATE serializes a concurrent pass of
    -- the same arm (the loser reads the winner's advanced bounds); a missing
    -- row (fresh schema, truncated estate) is the sentinel = from the start,
    -- and the upsert below seeds it.
    SELECT s.cursor_a AS cursor_a, s.cursor_b AS cursor_b
    FROM {schema}.wf_rootless_sweep_state s
    WHERE s.arm = 'wf_chain_barrier'
    FOR UPDATE
),
ceiling AS (
    -- The cycle's snapshot bound: the high-water mark the open cycle already
    -- captured, or — on the pass that opens a cycle — the newest armed
    -- barrier, one backward seek on the id-ordered partial index. Arrivals
    -- above it belong to the NEXT cycle, which is what keeps this walk bounded
    -- no matter how fast runs are created.
    SELECT COALESCE(
        (SELECT cursor_b FROM cur)::uuid,
        (SELECT c.id FROM {schema}.jobs c
         WHERE """  # noqa: S608  # Why: the schema token is validated at WorkflowSql construction and the composed text is this module's own fixed armed-shape vocabulary; every value is $N-bound.
    + _armed("c")
    + """
         ORDER BY c.id DESC
         LIMIT 1)
    )::uuid AS id
),
visited AS (
    -- The bounded walk: the LIMIT bounds the SCAN (at most $1 armed rows
    -- examined per pass), and both bounds ride the id-ordered partial index —
    -- no sort, no filtered backlog. An absent ceiling ('0000…') visits
    -- nothing, which closes the cycle below.
    SELECT j.id
    FROM {schema}.jobs j
    WHERE """
    + _armed("j")
    + """
      AND j.id > COALESCE(
          (SELECT cursor_a FROM cur), '00000000-0000-0000-0000-000000000000'
      )::uuid
      AND j.id <= COALESCE(
          (SELECT id FROM ceiling), '00000000-0000-0000-0000-000000000000'
      )::uuid
    ORDER BY j.id
    LIMIT $1
    FOR UPDATE OF j SKIP LOCKED
),
last_visit AS (
    -- The advance's key: the last VISITED row — visited, not settled (an
    -- undecidable barrier IS the advance; it is the reactive seat's or a
    -- later cycle's work).
    SELECT v.id
    FROM visited v
    ORDER BY v.id DESC
    LIMIT 1
),
advanced AS (
    -- The cycle's next bounds: advance mid-cycle, or close (both NULL) once
    -- the ceiling has been visited or nothing below it is left armed.
    SELECT CASE
               WHEN NOT EXISTS (SELECT 1 FROM visited) THEN NULL
               WHEN (SELECT id FROM last_visit) >= (SELECT id FROM ceiling) THEN NULL
               ELSE (SELECT id::text FROM last_visit)
           END AS cursor_a,
           CASE
               WHEN NOT EXISTS (SELECT 1 FROM visited) THEN NULL
               WHEN (SELECT id FROM last_visit) >= (SELECT id FROM ceiling) THEN NULL
               ELSE (SELECT id::text FROM ceiling)
           END AS cursor_b
),
saved AS (
    INSERT INTO {schema}.wf_rootless_sweep_state (arm, cursor_a, cursor_b, updated_at)
    SELECT 'wf_chain_barrier',
           (SELECT cursor_a FROM advanced),
           (SELECT cursor_b FROM advanced),
           statement_timestamp()
    ON CONFLICT (arm) DO UPDATE
        SET cursor_a = EXCLUDED.cursor_a,
            cursor_b = EXCLUDED.cursor_b,
            updated_at = EXCLUDED.updated_at
    RETURNING 1
)
SELECT (SELECT COALESCE(array_agg(v.id ORDER BY v.id), '{}'::uuid[]) FROM visited v)
           AS ids
"""
)


#: The settle's FIRST statement, in the same transaction: lock the candidate
#: barrier rows before the settle reads the run root.
#:
#: A statement's snapshot is frozen when it starts, so a settle that read the
#: root FIRST and then queued on a barrier row would decide from a dead root a
#: manual retry had already reopened — and the retry, committed by then, gets
#: no second chance to re-arm the fence. Taking the barrier locks first makes
#: the settle's own statement start on a snapshot that already contains every
#: write which queued ahead of it: a retry committed meanwhile is visible as
#: the running root, so the fence is never written. ``$1`` is the caller's
#: candidate id array; a candidate released while this waited no longer
#: matches ``_armed`` and drops out of the returned set, so the settle below
#: never operates on a row another seat already resolved.
#:
#: This deliberately inverts the canonical root-first order, and cannot cycle:
#: the settle's own root read takes ``FOR SHARE SKIP LOCKED`` (``_probe_joins``),
#: so it never queues behind the root a finalizer or a retry holds — it leaves
#: that barrier armed to the seat holding it.
CHAIN_BARRIER_LOCK_CANDIDATES_SQL = (
    """\
SELECT j.id
FROM {schema}.jobs j
WHERE j.id = ANY($1::uuid[])
  AND """
    + _armed("j")
    + """
ORDER BY j.id
FOR UPDATE
"""
)

#: The settle: one statement decides each candidate barrier's resolution from
#: the rows as they stand and writes it — the release (with its fire row), the
#: fail-closed fence, or the dead-flow fence. Nothing is written for a barrier
#: whose chain is still draining.
#:
#: The release's ``UPDATE`` is the blocking single-row lock the barrier's
#: exactly-once boundary rides: a racing finalize waits here, and the guarded
#: predicate, re-evaluated against the row version the lock handed it
#: (``deps_pending > 0``), refuses the second writer. The fire row is inserted
#: from ``released``'s own RETURNING, so it exists exactly when this statement
#: actually released the row.
#:
#: ``$1`` is the candidate id array — the caller's own probe window (the
#: reactive probe's ids) or the healer's LIMIT-ed batch.
CHAIN_BARRIER_SETTLE_SQL = (
    """\
WITH armed AS (
    SELECT j.id, j.step_key, j.queue,
           """  # noqa: S608
    + _flow_of("j")
    + """ AS flow_id,
           """
    + _source_key_of("j")
    + """ AS source_key,
           """
    + _step_keys_of("j")
    + """ AS step_keys
    FROM {schema}.jobs j
    WHERE j.id = ANY($1::uuid[])
      AND """
    + _armed("j")
    + """
),
facts AS (
    SELECT a.id, a.step_key, a.queue, a.flow_id,
           root.status::text AS root_status,
           src.status::text AS source_status,
           failed.failed_id, failed.failed_step,
           live.id AS live_row_id
    FROM armed a
    """
    + _probe_joins("a.flow_id", "a.source_key", "a.step_keys")
    + """
),
ready AS (
    SELECT f.id, f.step_key, f.queue, f.flow_id
    FROM facts f
    WHERE f.failed_id IS NULL
      AND f.root_status = 'running'
      AND f.source_status = 'succeeded'
      AND f.live_row_id IS NULL
),
released AS (
    UPDATE {schema}.jobs j
    SET deps_pending = 0,
        metadata = j.metadata - 'blocking_reason'
    FROM ready r
    WHERE j.id = r.id
      -- EPQ must re-prove the ARMED marker after a row-lock wait, not just
      -- its status/counter: a dead-flow or failed-parent fence keeps both of
      -- those unchanged, and must not be overwritten by a waiting release.
      AND """
    + _armed("j")
    + """
    RETURNING j.id, j.step_key, j.queue, (j.metadata->>'flow_id')::uuid AS flow_id
),
fired AS (
    INSERT INTO {schema}.wf_join_fire (join_job_id, flow_id, step_key, fired_by)
    SELECT r.id, r.flow_id, r.step_key, 'chain_barrier'
    FROM released r
    ON CONFLICT (join_job_id) DO NOTHING
    RETURNING join_job_id
),
fenced AS (
    UPDATE {schema}.jobs j
    SET metadata = j.metadata || jsonb_strip_nulls(jsonb_build_object(
            'blocking_reason',
            CASE WHEN f.failed_id IS NOT NULL THEN 'failed_parent' ELSE 'flow_dead' END,
            'failed_parent', f.failed_id,
            'failed_step', f.failed_step
        ))
    FROM facts f
    WHERE j.id = f.id
      AND (
          f.failed_id IS NOT NULL
          OR f.root_status IN """
    + _TERMINAL_SQL
    + """
      )
      -- EPQ must re-prove the ARMED marker after a row-lock wait, just as
      -- ``released`` does: a committed fence keeps status='pending' and
      -- deps_pending > 0, so without this guard a waiting settle overwrites it
      -- and double-counts the settlement counter.
      AND """
    + _armed("j")
    + """
    -- The REASON rides the RETURNING so the two fence classes are counted
    -- apart: a chain that failed and a run that died are different operator
    -- stories, and folding them into one integer hid both. The row and flow
    -- ids ride it too, so the post-commit report can name which barrier of
    -- which run was fenced.
    RETURNING CASE WHEN f.failed_id IS NOT NULL THEN 'failed_parent' ELSE 'flow_dead' END AS outcome,
              j.id AS id,
              (j.metadata->>'flow_id')::uuid AS flow_id
),
settled AS (
    -- One row per settled barrier, tagged by outcome: both arms report through
    -- the same shape so the summary is a set of FILTER aggregates rather than
    -- one correlated subquery per column.
    SELECT 'released'::text AS outcome, r.id, r.flow_id, r.queue
    FROM released r
    UNION ALL
    SELECT f.outcome, f.id, f.flow_id, NULL::text
    FROM fenced f
)
SELECT count(*) FILTER (WHERE s.outcome = 'released')::int AS released,
       COALESCE(array_agg(DISTINCT s.queue) FILTER (WHERE s.outcome = 'released'),
                '{}'::text[]) AS released_queues,
       count(*) FILTER (WHERE s.outcome = 'failed_parent')::int AS fenced_failed_parent,
       count(*) FILTER (WHERE s.outcome = 'flow_dead')::int AS fenced_flow_dead,
       COALESCE(array_agg(s.id ORDER BY s.id)
                    FILTER (WHERE s.outcome = 'released'), '{}'::uuid[]) AS released_ids,
       COALESCE(array_agg(DISTINCT s.flow_id)
                    FILTER (WHERE s.outcome = 'released'), '{}'::uuid[]) AS released_flow_ids,
       COALESCE(array_agg(s.id ORDER BY s.id)
                    FILTER (WHERE s.outcome = 'failed_parent'), '{}'::uuid[]) AS failed_parent_ids,
       COALESCE(array_agg(DISTINCT s.flow_id)
                    FILTER (WHERE s.outcome = 'failed_parent'), '{}'::uuid[])
           AS failed_parent_flow_ids,
       COALESCE(array_agg(s.id ORDER BY s.id)
                    FILTER (WHERE s.outcome = 'flow_dead'), '{}'::uuid[]) AS flow_dead_ids,
       COALESCE(array_agg(DISTINCT s.flow_id)
                    FILTER (WHERE s.outcome = 'flow_dead'), '{}'::uuid[]) AS flow_dead_flow_ids
FROM settled s
"""
)


#: The fail-closed fence for the failed finalize's own transaction: this run's
#: armed barriers that drain the failed node — it is the barrier's source or
#: one of its chain steps — are stamped ``failed_parent`` naming the exact
#: failed row. Keyed to ONE run's armed barriers (a definition-time constant),
#: never a backlog. ``$1`` run id, ``$2`` the failed step key, ``$3`` the
#: failed row id.
STAMP_FAILED_CHAIN_BARRIER_SQL = (
    """\
WITH failed AS (
    -- Serialize with this terminal's manual retry. If the retry wins first,
    -- EPQ drops the now-pending row from this set and the old finalize fences
    -- nothing; if this read wins, the retry waits and then re-arms the fence.
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.id = $3::uuid
      AND (f.metadata->>'flow_id')::uuid = $1::uuid
      AND f.metadata ? 'flow_id'
      AND f.step_key = $2::text
      AND f.status IN """  # noqa: S608  # Why: the schema token is validated at render; the status set is fixed module vocabulary and every caller value is $N-bound.
    + _FAILED_TERMINAL_SQL
    + """
    FOR SHARE
)
UPDATE {schema}.jobs j
SET metadata = j.metadata || jsonb_build_object(
        'blocking_reason', 'failed_parent',
        'failed_parent', $3::uuid,
        'failed_step', $2::text
    )
WHERE """
    + _flow_row("j")
    + """
  AND """
    + _armed("j")
    + """
  AND (
      j.metadata->>'"""
    + WF_BARRIER_SOURCE_KEY
    + """' = $2::text
      OR (j.metadata->'"""
    + WF_BARRIER_STEPS_KEY
    + """') ? ($2::text)
  )
  AND EXISTS (SELECT 1 FROM failed)
RETURNING j.id
"""
)


#: The per-record conservation summary — computed INSIDE the barrier body,
#: never by the release probe. ``$1`` run id, ``$2`` the chain source's node
#: key (the row that carries the cursor checkpoint), ``$3`` the chain's START
#: step key (one row per emitted record), ``$4`` every chain step key.
#:
#: One group per emitted record (``map_index``), each with the precedence
#: ``failed > cancelled > succeeded`` over its rows; ``still_live`` counts the
#: groups with any live row. The body cross-checks the three conservation
#: facts: no live group, one group per emitted record, and
#: ``emitted = succeeded + failed + cancelled``.
CHAIN_BARRIER_SUMMARY_SQL = (
    """\
WITH records AS (
    SELECT j.map_index,
           bool_or(j.status IN """  # noqa: S608  # Why: same composition; every value is $N-bound.
    + _LIVE_STATUSES_SQL
    + """) AS any_live,
           bool_or(j.status IN """
    + _FAILED_TERMINAL_SQL
    + """) AS any_failed,
           bool_or(j.status = 'cancelled') AS any_cancelled
    FROM {schema}.jobs j
    WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
      AND j.metadata ? 'flow_id'
      AND j.step_key IS NOT NULL
      AND j.step_key = ANY($4::text[])
      AND j.map_index IS NOT NULL
    GROUP BY j.map_index
),
emitted AS (
    SELECT count(*)::int AS emitted_records
    FROM {schema}.jobs j
    WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
      AND j.metadata ? 'flow_id'
      AND j.step_key IS NOT NULL
      AND j.step_key = $3::text
      AND j.map_index IS NOT NULL
)
SELECT (SELECT emitted_records FROM emitted) AS emitted_records,
       (SELECT count(*)::int FROM records) AS record_groups,
       count(*) FILTER (WHERE any_live)::int AS still_live,
       count(*) FILTER (WHERE any_failed)::int AS failed_records,
       count(*) FILTER (
           WHERE NOT any_failed AND any_cancelled
       )::int AS cancelled_records,
       count(*) FILTER (
           WHERE NOT any_failed AND NOT any_cancelled
       )::int AS succeeded_records,
       (SELECT j.metadata -> 'emit_cursor'
        FROM {schema}.jobs j
        WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
          AND j.metadata ? 'flow_id'
          AND j.step_key IS NOT NULL
          AND j.map_index IS NULL
          AND j.step_key = $2::text
        ORDER BY j.id DESC
        LIMIT 1) AS cursor
FROM records
"""
)
