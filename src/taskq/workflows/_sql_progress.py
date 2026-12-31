"""The workflow progress statement constants — the two-channel
persistence's named surface.

the BUNDLE DISCIPLINE (, ``_sql.py``'s docstring applies
verbatim): workflow SQL lives as named statement constants — never inline
f-strings at call sites. The schema identifier is the only interpolated
value (validated at :meth:`WorkflowSql.build`); every caller-controlled
value uses asyncpg ``$N`` positional parameter binding (the JSONB-landmine
rule).

the TEN STATEMENTS (the PoC's PROVEN enumeration — the progress engine needs,
ported verbatim from the proof's shape):

1.  ``PROGRESS_STATE_UPSERT_SQL`` — the STATE channel: latest-wins +
    the occurrence counter. one row per (node, channel) FOREVER.
2.  ``PROGRESS_STREAM_APPEND_TRIM_SQL`` — the STREAM channel: append +
    the drop-oldest trim in one statement (the drop count RETURNED).
3.  ``PROGRESS_RING_PRUNE_SQL`` — the retention sweep arm's backstop
    (the rank-based per-node trim, set-based over the over-bound owners,
    recording each node's pruned count on its stream counter row).
4.  ``PROGRESS_REPLAY_NODE_SQL`` — the SSE face's node-scoped replay.
5.  ``PROGRESS_REPLAY_RUN_SQL`` — the SSE face's run-scoped replay.
6.  ``PROGRESS_RING_OLDEST_NODE_SQL`` — the named-partial check (node).
7.  ``PROGRESS_RING_OLDEST_RUN_SQL`` — the named-partial check (run,
    including any rotated per-node ring).
8.  ``PROGRESS_STATE_READ_NODE_SQL`` — the state re-sync / backfill (node).
9.  ``PROGRESS_STATE_READ_RUN_SQL`` — the state re-sync / backfill (run).
10. ``PROGRESS_CHILD_RESULTS_SQL`` — the ``aggregate=`` fn's input (the
    children's RESULT rows — a READ; the fn runs at read time; no join).

The eleventh read — the map's progress line — is not new: it is the
CERTIFIED ``WORKFLOW_MAP_PROGRESS_SQL`` LEFT JOINed to the state
channel (the consolidation is the point; the grouped read and the
progress line are one read, never a second instrument).
"""

from __future__ import annotations

__all__ = [
    "PROGRESS_CHILD_RESULTS_SQL",
    "PROGRESS_REPLAY_NODE_SQL",
    "PROGRESS_REPLAY_RUN_SQL",
    "PROGRESS_RING_OLDEST_NODE_SQL",
    "PROGRESS_RING_OLDEST_RUN_SQL",
    "PROGRESS_RING_PRUNE_SQL",
    "PROGRESS_STATE_READ_NODE_SQL",
    "PROGRESS_STATE_READ_RUN_SQL",
    "PROGRESS_STATE_UPSERT_SQL",
    "PROGRESS_STREAM_APPEND_TRIM_SQL",
]

# 1. the state channel upsert — latest-wins + the occurrence counter + the
# stream's dropped counter. one row per (node, channel) forever, whatever
# the emission rate (the fence: the every-emission-a-row shape is
# structurally impossible — there is no insert path).
PROGRESS_STATE_UPSERT_SQL = """\
INSERT INTO {schema}.wf_node_progress AS p
    (node_id, channel, pct, message, data, occurrences, dropped, last_seq, updated_at)
VALUES ($1, $2, $3, $4, $5::jsonb, $6::bigint, $7::bigint, $8::bigint, clock_timestamp())
ON CONFLICT (node_id, channel) DO UPDATE SET
    pct         = EXCLUDED.pct,
    message     = EXCLUDED.message,
    data        = EXCLUDED.data,
    occurrences = p.occurrences + EXCLUDED.occurrences,
    dropped     = p.dropped + EXCLUDED.dropped,
    last_seq    = EXCLUDED.last_seq,
    updated_at  = clock_timestamp()
RETURNING p.occurrences, p.dropped
"""

# 2. the stream channel — append + the drop-oldest trim in one statement.
# The ring keeps the newest $6 rows for the node; every trimmed row is
# counted (the dropped counter lands on the record in the same flush —
# the honest emitted-vs-delivered pair, the coalesce fence). The trim is
# rank-based per node (a global seq-window trim under-retains under
# interleave).
PROGRESS_STREAM_APPEND_TRIM_SQL = """\
WITH ins AS (
    INSERT INTO {schema}.wf_node_stream (node_id, flow_id, class, kind, payload)
    VALUES ($1, $2, $3, $4, $5::jsonb)
    RETURNING seq
), trim AS (
    DELETE FROM {schema}.wf_node_stream v
    WHERE v.node_id = $1
      AND v.seq IN (
          SELECT seq FROM {schema}.wf_node_stream
          WHERE node_id = $1
          ORDER BY seq DESC
          OFFSET GREATEST($6::int - 1, 0)
      )
    RETURNING 1
)
SELECT (SELECT seq FROM ins) AS seq, (SELECT count(*) FROM trim)::int AS dropped
"""

# 3. the retention sweep arm (the ring's backstop, "prunes on schedule"):
# every over-bound node's ring trimmed to the bound in one set-based pass,
# rank-based per node. The owners set is LIMITed ($2), and for each
# selected owner every row past the bound is deleted in the same
# statement, so only the owner count is batch-limited, not the rows
# removed per owner. Each node's pruned count lands on its stream counter
# row in the same statement (creating the row when absent, accumulating
# when present, matching the append-trim's accounting), so a sweep-pruned
# ring is as visible to the run-scoped partial check as an append-trimmed
# one.
PROGRESS_RING_PRUNE_SQL = """\
WITH owners AS (
    SELECT node_id
    FROM {schema}.wf_node_stream
    GROUP BY node_id
    HAVING count(*) > $1::int
    LIMIT $2::int
), ranked AS (
    SELECT seq, node_id, row_number() OVER (PARTITION BY node_id ORDER BY seq DESC) AS rn
    FROM {schema}.wf_node_stream
    WHERE node_id IN (SELECT node_id FROM owners)
), victims AS (
    SELECT seq FROM ranked WHERE rn > $1::int
), gone AS (
    DELETE FROM {schema}.wf_node_stream v USING victims
    WHERE v.seq = victims.seq
    RETURNING v.node_id
), pruned AS (
    SELECT node_id, count(*)::bigint AS dropped
    FROM gone
    GROUP BY node_id
), counted AS (
    INSERT INTO {schema}.wf_node_progress AS p
        (node_id, channel, occurrences, dropped)
    SELECT node_id, '__stream__', 0, dropped FROM pruned
    ON CONFLICT (node_id, channel) DO UPDATE SET
        dropped    = p.dropped + EXCLUDED.dropped,
        updated_at = clock_timestamp()
    RETURNING 1
)
SELECT COALESCE(sum(dropped), 0)::int AS pruned FROM pruned
"""

# 4-5. the SSE face's replay reads (decision f) — the seq-cursor replay,
# node- or run-scoped. Exactly one of the scope filters binds; the cursor
# is the one seq space's position.
PROGRESS_REPLAY_NODE_SQL = """\
SELECT s.seq, s.node_id, s.flow_id, s.class, s.kind, s.payload, s.emitted_at
FROM {schema}.wf_node_stream s
WHERE s.seq > $1::bigint AND s.node_id = $2::uuid
ORDER BY s.seq
LIMIT $3::int
"""

PROGRESS_REPLAY_RUN_SQL = """\
SELECT s.seq, s.node_id, s.flow_id, s.class, s.kind, s.payload, s.emitted_at
FROM {schema}.wf_node_stream s
WHERE s.seq > $1::bigint AND s.flow_id = $2::uuid
ORDER BY s.seq
LIMIT $3::int
"""

# 6-7. the ring-oldest checks — the named-partial mode's predicate input:
# the oldest seq the node's / the run's rings still retain. When that
# oldest exceeds the cursor's next seq, the read reports conservative loss
# evidence: the rotated node's retained window starts past the cursor's
# successor over the shared schema-global seq space. Because seq is shared
# across all nodes and flows, a rotated ring that dropped only pre-cursor
# events can also trip this predicate, so a complete replay at a ring
# boundary may conservatively report partial and resync; the resync is
# safe and reconciling. While ring rows remain, the mode is never full
# over a pruned-past cursor. Exact per-node drop evidence requires a
# persisted watermark and schema migration, not part of this read. The
# run-scoped read also takes the newest per-node retained bound among
# nodes whose stream ring has dropped rows: a shared seq space lets one
# unrotated node's older event mask another node's rotated ring, while
# gating on the dropped counter keeps an unrotated late-starting node from
# falsely marking a complete run partial. Stream owners come from the
# flow's own stream rows (which carry flow_id), not the hot jobs table —
# terminal-job archival removes the jobs row while the node's progress
# counter and ring remain. Retention prevents an unrotated counter from
# retiring before its ring: both retention arms hold an unrotated stream
# counter while its ring exists, so a retained ring with a missing counter
# represents rotation (a rotated counter retires first) or legacy remnants,
# and must fail toward partial rather than lose the rotation evidence.
# The flow's stream rows are
# read through wf_node_stream_flow_seq_idx, the stream counter is probed by its
# (node_id, channel) primary key, and each distinct node is aggregated
# once, so the read stays bounded to one run rather than the fleet.
# GREATEST ignores NULLs, so a flow with no stream rows (or no rotated
# node) still yields the run-wide min (or NULL).
PROGRESS_RING_OLDEST_NODE_SQL = """\
SELECT min(seq)::bigint FROM {schema}.wf_node_stream WHERE node_id = $1::uuid
"""

PROGRESS_RING_OLDEST_RUN_SQL = """\
WITH per_node AS MATERIALIZED (
    SELECT s.node_id, min(s.seq)::bigint AS oldest
    FROM {schema}.wf_node_stream s
    WHERE s.flow_id = $1::uuid
    GROUP BY s.node_id
), rotated AS (
    SELECT pn.oldest
    FROM per_node pn
    LEFT JOIN {schema}.wf_node_progress p
      ON p.node_id = pn.node_id
     AND p.channel = '__stream__'
    WHERE p.dropped > 0 OR p.node_id IS NULL
)
SELECT GREATEST(
    (SELECT min(oldest)::bigint FROM per_node),
    (SELECT max(oldest)::bigint FROM rotated)
)::bigint
"""

# 8-9. The state channel reads (the re-sync payload + the display's
# backfill). Latest-wins needs no history: these rows alone reconstruct
# the display's progress half at every connect.
PROGRESS_STATE_READ_NODE_SQL = """\
SELECT p.node_id, p.channel, p.pct, p.message, p.data, p.occurrences,
       p.dropped, p.last_seq, p.updated_at
FROM {schema}.wf_node_progress p
WHERE p.node_id = $1::uuid
ORDER BY p.channel
"""

# The run-scoped read joins the jobs table on the flow link (the same
# flow-nodes shape the rollup reads — never a seq scan; the partial index
# 01.00.26_02 serves the bound).
PROGRESS_STATE_READ_RUN_SQL = """\
SELECT p.node_id, p.channel, p.pct, p.message, p.data, p.occurrences,
       p.dropped, p.last_seq, p.updated_at
FROM {schema}.wf_node_progress p
JOIN {schema}.jobs j ON j.id = p.node_id
WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
  AND j.metadata ? 'flow_id'
"""

# 10. the user's ``aggregate=`` fn input (decision c): the children's
# result rows — a read; the fn runs over these at read time. Ordered by
# ``id`` to match the join's ordered parent read and use the ``(parent_id, id)``
# index. A boolean seeded-join marker (not the full metadata blob) lets a
# seeded fork's auto-join supply the same full collect when the fork has no
# item rows. A join row (the reader's ``.join`` / non-``.item:``
# classification) whose result has since been swept to NULL is STILL
# returned — seeded or not — so the reader can fail closed instead of
# silently masquerading as an empty map: per-row result retention lets the
# item rows expire before a later-finishing join, and a resultless
# non-seeded join would otherwise vanish from this read entirely. The
# ``item_detail_incomplete`` flag says a succeeded item row has no result
# (swept, or not representable in the item-row read), so the returned item
# rows cannot cover the full collect even when some survive; the reader then
# uses one succeeded join's full collect or fails closed, never a partial
# aggregate. When no qualifying child row survives, the query still returns
# one evidence row carrying ``item_detail_incomplete`` so a zero-row read
# cannot hide incomplete item detail. Ordinary item rows (including route
# arms) never ship result-less and never ship their metadata across the wire.
PROGRESS_CHILD_RESULTS_SQL = """\
WITH detail AS (
    SELECT EXISTS (
        SELECT 1 FROM {schema}.jobs c
        WHERE c.parent_id = $1::uuid
          AND c.status = 'succeeded'
          AND c.result IS NULL
          AND (c.step_key LIKE '%.item:%' OR c.step_key NOT LIKE '%.join')
    ) AS incomplete
), children AS (
    SELECT j.id, j.step_key, j.status::text AS status, j.result,
           COALESCE(jsonb_typeof(j.metadata->'wf_fork_seed') = 'object', FALSE) AS fork_seeded,
           detail.incomplete AS item_detail_incomplete
    FROM {schema}.jobs j
    CROSS JOIN detail
    WHERE j.parent_id = $1::uuid AND j.status = 'succeeded'
      AND (j.result IS NOT NULL
           OR j.metadata ? 'wf_fork_seed'
           OR (j.step_key LIKE '%.join' AND j.step_key NOT LIKE '%.item:%'))
)
SELECT id, step_key, status, result, fork_seeded, item_detail_incomplete
FROM children
UNION ALL
SELECT $1::uuid AS id,
       COALESCE(
           (SELECT p.step_key FROM {schema}.jobs p WHERE p.id = $1::uuid),
           'map'
       ) || '.item' AS step_key,
       NULL::text AS status,
       NULL::jsonb AS result,
       FALSE AS fork_seeded,
       TRUE AS item_detail_incomplete
WHERE (SELECT incomplete FROM detail)
  AND NOT EXISTS (SELECT 1 FROM children)
ORDER BY id
"""
