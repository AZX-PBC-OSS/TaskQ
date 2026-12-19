"""Workflow fork-lineage and run-diff SQL statements.

Every statement renders once per validated schema and binds all caller values
positionally. Fork lineage queries use metadata containment so the planner can
serve them from ``jobs_metadata_gin_idx``; run-diff reads project no
``payload`` or ``result`` columns and use the workflow-node and flow-edge
indexes, while the optional value comparison runs ``result = result`` inside
PostgreSQL and returns only boolean outcomes.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from typing import Final

from taskq._sql_render import render as shared_render
from taskq.constants import require_schema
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

_RUN_STEPS_TEMPLATE: Final[str] = """\
SELECT j.id,
       (j.metadata->>'flow_id')::uuid AS flow_id,
       j.step_key,
       j.map_index,
       j.status::text AS status,
       j.error_class,
       j.error_message,
       j.code_version,
       j.result_size_bytes,
       j.metadata->'wf_result_hash' AS wf_result_hash,
       j.metadata->'wf_fork_seed' AS wf_fork_seed,
       j.metadata->'wf_route' AS wf_route,
       j.metadata->'wf_skip' AS wf_skip,
       j.metadata->'wf_exit' AS wf_exit,
       j.metadata->'wf_loop_outcome' AS wf_loop_outcome,
       j.metadata->'wf_collect_truncated' AS wf_collect_truncated,
       j.metadata->>'blocking_reason' AS blocking_reason
FROM {schema}.jobs j
WHERE (j.metadata->>'flow_id')::uuid = ANY($1::uuid[])
  AND j.metadata ? 'flow_id'
  AND j.step_key IS NOT NULL
  AND j.step_key <> '__flow__'
  AND __ordinary__
ORDER BY j.step_key ASC, j.map_index ASC NULLS FIRST, j.id ASC
"""

_RUN_EDGES_TEMPLATE: Final[str] = """\
SELECT e.flow_id, e.child_id, e.parent_id
FROM {schema}.wf_edge e
WHERE e.flow_id = ANY($1::uuid[])
"""

_COMPARE_RESULTS_TEMPLATE: Final[str] = """\
SELECT t.ord,
       (a.result IS NOT NULL AND b.result IS NOT NULL) AS available,
       (a.result = b.result) AS equal
FROM unnest($1::int[], $2::uuid[], $3::uuid[]) AS t(ord, a_id, b_id)
LEFT JOIN {schema}.jobs a ON a.id = t.a_id
LEFT JOIN {schema}.jobs b ON b.id = t.b_id
"""


@dataclass(frozen=True, slots=True)
class DiffSql:
    """Rendered fork-lineage and run-diff statements for one validated schema."""

    forks_page: str
    forks_page_after: str
    run_steps: str
    run_edges: str
    compare_results: str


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
    )


@lru_cache(maxsize=_SQL_CACHE_SIZE)
def diff_sql(schema: str) -> DiffSql:
    """Return the rendered fork-lineage and run-diff statement bundle."""
    return _render_diff_sql(schema)
