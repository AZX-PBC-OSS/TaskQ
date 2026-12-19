"""Workflow fork-lineage and run-diff SQL statements.

Every statement renders once per validated schema and binds all caller values
positionally. Fork lineage queries use metadata containment so the planner can
serve them from ``jobs_metadata_gin_idx``; run-diff reads project no
``payload`` or ``result`` values (result presence arrives as a boolean null
check, which never detoasts) and use the workflow-node and flow-edge
indexes, while the optional value comparison runs ``result = result`` inside
PostgreSQL and returns only boolean outcomes. Legacy rows whose ``result_size_bytes`` is NULL get their exact size resolved
by the targeted size statement (splicing ``RESULT_SIZE_BYTES_SQL`` for the
explicit target IDs) so the comparison budget is charged honestly without
transferring result bytes.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from typing import Final

from taskq._sql_render import render as shared_render
from taskq.constants import require_schema
from taskq.workflows._sql_fork import RESULT_SIZE_BYTES_SQL
from taskq.workflows._sql_status import ordinary_member_predicate

__all__ = ["DiffSql", "diff_sql"]

_SQL_CACHE_SIZE: Final[int] = 32

_FORKS_PAGE_TEMPLATE: Final[str] = """\
SELECT j.id,
       j.status::text AS status,
       j.created_at,
       j.finished_at,
       j.metadata->>'workflow' AS workflow,
       j.metadata->'wf_fork' AS wf_fork
FROM {schema}.jobs j
WHERE j.step_key = '__flow__'
  AND j.metadata @> $1::jsonb
ORDER BY j.created_at DESC, j.id DESC
LIMIT $2
"""

_FORKS_PAGE_AFTER_TEMPLATE: Final[str] = """\
SELECT j.id,
       j.status::text AS status,
       j.created_at,
       j.finished_at,
       j.metadata->>'workflow' AS workflow,
       j.metadata->'wf_fork' AS wf_fork
FROM {schema}.jobs j
WHERE j.step_key = '__flow__'
  AND j.metadata @> $1::jsonb
  AND (j.created_at, j.id) < ($2::timestamptz, $3::uuid)
ORDER BY j.created_at DESC, j.id DESC
LIMIT $4
"""

# The bounded two-run step read: each side's CTE resolves only
# (id, step_key, map_index) per compared address, the FULL OUTER JOIN pairs
# them, ``count(*) OVER ()`` carries the exact total past the LIMIT, and only
# the outer query joins ``jobs`` for the <= max_steps selected pairs — so
# rows beyond the cap never touch metadata or TOAST, and error text crosses
# the wire only as an md5 receipt (never a multi-megabyte raw string).
_RUN_STEPS_TEMPLATE: Final[str] = """\
WITH a_steps AS (
    SELECT DISTINCT ON (j.step_key, j.map_index) j.id, j.step_key, j.map_index
    FROM {schema}.jobs j
    WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
      AND j.metadata ? 'flow_id'
      AND j.step_key IS NOT NULL
      AND j.step_key <> '__flow__'
      AND __ordinary__
    ORDER BY j.step_key ASC, j.map_index ASC NULLS FIRST, j.id DESC
), b_steps AS (
    SELECT DISTINCT ON (j.step_key, j.map_index) j.id, j.step_key, j.map_index
    FROM {schema}.jobs j
    WHERE (j.metadata->>'flow_id')::uuid = $2::uuid
      AND j.metadata ? 'flow_id'
      AND j.step_key IS NOT NULL
      AND j.step_key <> '__flow__'
      AND __ordinary__
    ORDER BY j.step_key ASC, j.map_index ASC NULLS FIRST, j.id DESC
), paired AS (
    SELECT coalesce(a.step_key, b.step_key) AS step_key,
           coalesce(a.map_index, b.map_index) AS map_index,
           a.id AS a_id, b.id AS b_id,
           count(*) OVER () AS total_steps
    FROM a_steps a
    FULL OUTER JOIN b_steps b
        ON a.step_key = b.step_key
       AND a.map_index IS NOT DISTINCT FROM b.map_index
    ORDER BY step_key ASC, map_index ASC NULLS FIRST
    LIMIT $3
)
SELECT p.step_key, p.map_index, p.total_steps,
       ja.id AS a_id, ja.status::text AS a_status,
       CASE WHEN ja.error_class IS NULL THEN NULL ELSE md5(ja.error_class) END
           AS a_error_class,
       CASE WHEN ja.error_message IS NULL THEN NULL ELSE md5(ja.error_message) END
           AS a_error_message,
       ja.code_version AS a_code_version,
       ja.result_size_bytes AS a_result_size_bytes,
       (ja.result IS NOT NULL) AS a_result_present,
       ja.metadata->'wf_result_hash' AS a_wf_result_hash,
       ja.metadata->'wf_fork_seed' AS a_wf_fork_seed,
       ja.metadata->'wf_route' AS a_wf_route,
       ja.metadata->'wf_skip' AS a_wf_skip,
       ja.metadata->'wf_exit' AS a_wf_exit,
       ja.metadata->'wf_loop_outcome' AS a_wf_loop_outcome,
       ja.metadata->'wf_collect_truncated' AS a_wf_collect_truncated,
       ja.metadata->>'blocking_reason' AS a_blocking_reason,
       jb.id AS b_id, jb.status::text AS b_status,
       CASE WHEN jb.error_class IS NULL THEN NULL ELSE md5(jb.error_class) END
           AS b_error_class,
       CASE WHEN jb.error_message IS NULL THEN NULL ELSE md5(jb.error_message) END
           AS b_error_message,
       jb.code_version AS b_code_version,
       jb.result_size_bytes AS b_result_size_bytes,
       (jb.result IS NOT NULL) AS b_result_present,
       jb.metadata->'wf_result_hash' AS b_wf_result_hash,
       jb.metadata->'wf_fork_seed' AS b_wf_fork_seed,
       jb.metadata->'wf_route' AS b_wf_route,
       jb.metadata->'wf_skip' AS b_wf_skip,
       jb.metadata->'wf_exit' AS b_wf_exit,
       jb.metadata->'wf_loop_outcome' AS b_wf_loop_outcome,
       jb.metadata->'wf_collect_truncated' AS b_wf_collect_truncated,
       jb.metadata->>'blocking_reason' AS b_blocking_reason
FROM paired p
LEFT JOIN {schema}.jobs ja ON ja.id = p.a_id
LEFT JOIN {schema}.jobs jb ON jb.id = p.b_id
ORDER BY p.step_key ASC, p.map_index ASC NULLS FIRST
"""

# Child-scoped parent-set aggregation: one row (an md5 receipt of the
# ordered parent addresses) per selected step, served by the
# (child_id, parent_id) primary key — a 32,768-parent join costs one hash
# row on the wire instead of 32,768 edge rows.
_RUN_EDGES_TEMPLATE: Final[str] = """\
SELECT e.child_id,
       md5(string_agg(
               COALESCE(p.step_key, '__flow__') || ':' || COALESCE(p.map_index::text, ''),
               E'\\n'
               ORDER BY COALESCE(p.step_key, '__flow__'), p.map_index NULLS FIRST
           )) AS parents_hash
FROM {schema}.wf_edge e
JOIN {schema}.jobs p ON p.id = e.parent_id
WHERE e.child_id = ANY($1::uuid[])
GROUP BY e.child_id
"""

_COMPARE_RESULTS_TEMPLATE: Final[str] = """\
SELECT t.ord,
       (a.result IS NOT NULL AND b.result IS NOT NULL) AS available,
       (a.result = b.result) AS equal
FROM unnest($1::int[], $2::uuid[], $3::uuid[]) AS t(ord, a_id, b_id)
LEFT JOIN {schema}.jobs a ON a.id = t.a_id
LEFT JOIN {schema}.jobs b ON b.id = t.b_id
"""

# The targeted legacy-size resolution: exact effective sizes for the rows a
# value comparison would charge, splicing the same fragment the fork
# preflight uses (modern sizes verbatim, legacy NULL sizes as the exact
# octet_length computed inside PostgreSQL) so the budget's byte semantics
# match the fork's row/byte plan. Only sizes cross the wire.
_RESULT_SIZES_TEMPLATE: Final[str] = """\
SELECT j.id,
       __result_size_bytes__
FROM {schema}.jobs j
WHERE j.id = ANY($1::uuid[])
"""


@dataclass(frozen=True, slots=True)
class DiffSql:
    """Rendered fork-lineage and run-diff statements for one validated schema."""

    forks_page: str
    forks_page_after: str
    run_steps: str
    run_edges: str
    compare_results: str
    result_sizes: str


def _render_diff_sql(schema: str) -> DiffSql:
    require_schema(schema)
    return DiffSql(
        forks_page=shared_render(_FORKS_PAGE_TEMPLATE, schema),
        forks_page_after=shared_render(_FORKS_PAGE_AFTER_TEMPLATE, schema),
        run_steps=shared_render(
            _RUN_STEPS_TEMPLATE,
            schema,
            subs=(("__ordinary__", ordinary_member_predicate("j")),),
        ),
        run_edges=shared_render(_RUN_EDGES_TEMPLATE, schema),
        compare_results=shared_render(_COMPARE_RESULTS_TEMPLATE, schema),
        result_sizes=shared_render(
            _RESULT_SIZES_TEMPLATE,
            schema,
            subs=(("__result_size_bytes__", RESULT_SIZE_BYTES_SQL),),
        ),
    )


@lru_cache(maxsize=_SQL_CACHE_SIZE)
def diff_sql(schema: str) -> DiffSql:
    """Return the rendered fork-lineage and run-diff statement bundle."""
    return _render_diff_sql(schema)
