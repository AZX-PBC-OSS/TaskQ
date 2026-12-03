"""SQL statements for chain barrier release, healer sweep, fail-closed fencing, and summary.

An armed barrier row has ``status = 'pending'``, ``deps_pending > 0``, and
``metadata @> '{"blocking_reason": "chain_barrier"}'`` with no ``wf_edge`` from
its source. Every settlement transitions the row under its own row lock:
release (zero counter, strip marker, record ``wf_join_fire``), ``failed_parent``
fence, or ``flow_dead`` fence.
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

BLOCKING_REASON_CHAIN_BARRIER: Final[str] = "chain_barrier"
WF_BARRIER_SOURCE_KEY: Final[str] = "wf_barrier_source"
WF_BARRIER_STEPS_KEY: Final[str] = "wf_barrier_steps"
WF_CHAIN_BARRIER_KEY: Final[str] = "wf_chain_barrier"

_FAILED_TERMINAL_SQL: Final[str] = "('failed','crashed','abandoned')"
_LIVE_STATUSES_SQL: Final[str] = "('pending','scheduled','running')"
_TERMINAL_SQL: Final[str] = "('succeeded','failed','cancelled','crashed','abandoned')"


def _armed(alias: str) -> str:
    """Armed-barrier predicate matching ``jobs_wf_chain_barrier_idx``."""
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
    """Flow-scoped row predicate matching ``jobs_wf_flow_nodes_idx``."""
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
    return "(" + barrier + ".metadata->>'flow_id')::uuid"


def _source_key_of(barrier: str) -> str:
    return barrier + ".metadata->>'" + WF_BARRIER_SOURCE_KEY + "'"


def _step_keys_of(barrier: str) -> str:
    """Extract the barrier's ``wf_barrier_steps`` jsonb array as ``text[]``."""
    return (
        "ARRAY(\n"  # noqa: S608  # Why: fixed module metadata-key constants only; values are $N-bound.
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
    """Indexed LATERAL disposition probes for a candidate barrier."""
    return (
        "-- Lock root FOR SHARE SKIP LOCKED so reopens serialize without deadlocking.\n"  # noqa: S608  # Why: fixed module constants only; values are $N-bound.
        "LEFT JOIN LATERAL (\n"
        "    SELECT r.status\n"
        "    FROM {schema}.jobs r\n"
        "    WHERE r.id = " + flow + "\n"
        "    FOR SHARE SKIP LOCKED\n"
        ") root ON true\n"
        "-- Static source row (map_index IS NULL matches jobs_wf_static_step_idx).\n"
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
        "-- First failed row in source or chain steps; FOR SHARE serializes with retries.\n"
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
        "-- Backward seek per step key on jobs_wf_active_step_idx (projected, not EXISTS).\n"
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


#: Reactive probe ($1 = flow_id): armed barriers whose source succeeded.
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


#: Healer walk ($1 = batch_size): ceiling-bounded cursor cycle over armed barriers.
CHAIN_BARRIER_SWEEP_CANDIDATES_SQL = (
    """\
WITH cur AS (
    -- Serialize concurrent healer passes on the persisted cycle cursor.
    SELECT s.cursor_a AS cursor_a, s.cursor_b AS cursor_b
    FROM {schema}.wf_rootless_sweep_state s
    WHERE s.arm = 'wf_chain_barrier'
    FOR UPDATE
),
ceiling AS (
    -- Open cycle high-water mark: reuse existing ceiling or capture newest armed id.
    SELECT COALESCE(
        (SELECT cursor_b FROM cur)::uuid,
        (SELECT c.id FROM {schema}.jobs c
         WHERE """  # noqa: S608  # Why: validated schema token + fixed armed predicate; values are $N-bound.
    + _armed("c")
    + """
         ORDER BY c.id DESC
         LIMIT 1)
    )::uuid AS id
),
visited AS (
    -- Bounded scan over jobs_wf_chain_barrier_walk_idx up to the cycle ceiling.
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
    SELECT v.id
    FROM visited v
    ORDER BY v.id DESC
    LIMIT 1
),
advanced AS (
    -- Advance cursor mid-cycle, or reset to NULL once the ceiling is reached.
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


#: Lock candidate armed barrier rows ($1 = uuid[]) before settling so the settle
#: statement snapshot reflects any concurrent retry reopen or prior settlement.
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

#: Atomic settle ($1 = locked candidate uuid[]): releases drained barriers (recording
#: ``wf_join_fire``) or fences failed/dead-flow barriers, re-checking ``_armed`` for EPQ.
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
      -- Re-check armed marker under EPQ so a release never overwrites a committed fence.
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
      -- Re-check armed marker under EPQ so a second fence cannot overwrite or double-count.
      AND """
    + _armed("j")
    + """
    RETURNING CASE WHEN f.failed_id IS NOT NULL THEN 'failed_parent' ELSE 'flow_dead' END AS outcome,
              j.id AS id,
              (j.metadata->>'flow_id')::uuid AS flow_id
),
settled AS (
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


#: Reactive fail-closed fence ($1 = flow_id, $2 = failed step_key, $3 = failed job_id).
STAMP_FAILED_CHAIN_BARRIER_SQL = (
    """\
WITH failed AS (
    -- FOR SHARE serializes with a concurrent manual retry of the failed row.
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.id = $3::uuid
      AND (f.metadata->>'flow_id')::uuid = $1::uuid
      AND f.metadata ? 'flow_id'
      AND f.step_key = $2::text
      AND f.status IN """  # noqa: S608  # Why: validated schema token + fixed status set; values are $N-bound.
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


#: Per-record conservation summary computed inside the barrier body
#: ($1 = flow_id, $2 = source_key, $3 = start_step_key, $4 = all chain step keys).
CHAIN_BARRIER_SUMMARY_SQL = (
    """\
WITH records AS (
    SELECT j.map_index,
           bool_or(j.status IN """  # noqa: S608  # Why: fixed status constants only; values are $N-bound.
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
