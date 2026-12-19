"""The workflow run-review SQL bundle.

Every statement is rendered once per validated schema and cached. Summary,
trace, and run reads never project ``jobs.payload`` or ``jobs.result`` except
where full step I/O is explicitly loaded; node lookups name the partial-index
predicates (``jobs_wf_flow_nodes_idx`` / ``jobs_wf_static_step_idx``) so the
planner can prove the workflow-rows-only indexes serve them.

The schema identifier is the only interpolated value (validated before any
render); every caller-controlled value is ``$N`` positional parameter bound.
"""

# ruff: noqa: S608  # Why: module-constant SQL whose only interpolation is the validated schema identifier and fixed predicate vocabulary; every caller value is $N-bound.
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from typing import Final

from taskq._sql_render import render as shared_render
from taskq.constants import require_schema
from taskq.workflows._childflow import CHILD_FLOWS_OF_RUN_SQL_TEMPLATE
from taskq.workflows._sql_status import (
    CLAIMABLE_MARKERS_SQL,
    COMPLETE_MEMBER_STATUSES_SQL,
    FAILURE_TERMINAL_STATUSES_SQL,
    absorbed_projection,
    ordinary_member_predicate,
)

__all__ = ["ReviewSql", "review_sql"]

_SQL_CACHE_SIZE: Final[int] = 32

#: Aggregate one run's node derivation facts and per-status counts without
#: streaming the node rows into Python. Held detection uses the canonical
#: in-row dispatch fence (``metadata ? 'hold'``), matching
#: ``WORKFLOW_PROGRESS_SQL``, so truncating hold summaries or leaving a dead
#: hold stamp never disagrees with dispatch.
_RUN_NODE_SUMMARY_TEMPLATE: Final[str] = (
    """\
WITH grouped AS (
    SELECT n.status,
           count(*)::bigint AS count,
           bool_or(n.status = 'running') AS has_running,
           bool_or(n.status IN __failure_terminal_statuses__ AND NOT n.absorbed)
               AS has_unabsorbed_failed,
           bool_or(
               n.status = 'pending'
               AND (
                   n.held
                   OR n.deps_pending > 0
                   OR (
                       n.blocking_reason IS NOT NULL
                       AND n.blocking_reason NOT IN (__claimable_markers__)
                   )
               )
           ) AS has_blocked,
           bool_or(n.status = 'cancelled') AS has_cancelled,
           bool_or(n.status IN __complete_member_statuses__ OR n.absorbed)
               AS all_complete
    FROM (
        SELECT j.status::text AS status,
               j.deps_pending,
               j.metadata->>'blocking_reason' AS blocking_reason,
               (j.metadata ? 'hold') AS held,
               """
    + absorbed_projection("j")
    + """ AS absorbed
        FROM "{schema}".jobs j
        WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
          AND j.metadata ? 'flow_id'
          AND j.step_key <> '__flow__'
          AND """
    + ordinary_member_predicate("j")
    + """
    ) n
    GROUP BY n.status
)
SELECT
    COALESCE(sum(g.count), 0)::bigint AS step_count,
    COALESCE(bool_or(g.has_running), false) AS has_running,
    COALESCE(bool_or(g.has_unabsorbed_failed), false) AS has_unabsorbed_failed,
    COALESCE(bool_or(g.has_blocked), false) AS has_blocked,
    COALESCE(bool_and(g.all_complete), false) AS all_complete,
    COALESCE(bool_or(g.has_cancelled), false) AS has_cancelled,
    COALESCE(
        jsonb_object_agg(g.status, g.count ORDER BY g.status),
        '{}'::jsonb
    ) AS steps_by_status
FROM grouped g
"""
)
_RUN_NODE_SUMMARY_SQL: Final[str] = (
    _RUN_NODE_SUMMARY_TEMPLATE.replace(
        "__failure_terminal_statuses__", FAILURE_TERMINAL_STATUSES_SQL
    )
    .replace("__claimable_markers__", CLAIMABLE_MARKERS_SQL)
    .replace("__complete_member_statuses__", COMPLETE_MEMBER_STATUSES_SQL)
)


@dataclass(frozen=True, slots=True)
class ReviewSql:
    """Rendered run-review statements for one validated schema."""

    runs_page: str
    runs_page_after: str
    runs_page_metadata: str
    runs_page_metadata_after: str
    run_root: str
    run_node_summary: str
    run_holds: str
    run_child_flows: str
    root_payload: str
    steps_page: str
    steps_page_after: str
    step_target_static: str
    step_target_map_by_key: str
    step_target_map_by_ledger: str
    step_target_map: str
    step_target_id_static: str
    step_target_id_map_by_key: str
    step_target_id_map_by_ledger: str
    step_target_id_map: str
    iteration_ledger: str
    ledger_after_terminal_capture_failed: str
    ledger_after_terminal_capture: str
    capture_pruned_context: str
    parent_manifest: str
    hydrate_parents: str
    decisions_page: str
    decisions_page_after: str
    decisions_context: str
    trace_page: str


def _step_columns(*, include_payload_result: bool = False) -> str:
    """The shared step projection (no payload/result unless explicitly asked)."""
    extra = ", j.payload, j.result" if include_payload_result else ""
    return (
        "j.id, j.step_key, j.map_index, j.status, j.attempt, j.max_attempts, "
        "j.parent_id, j.created_at, j.started_at, j.finished_at, "
        "j.error_class, j.error_message, "
        "j.metadata->>'blocking_reason' AS blocking_reason, "
        "j.metadata->'wf_route' AS wf_route, "
        "j.metadata->'wf_skip' AS wf_skip, "
        "j.metadata->'wf_exit' AS wf_exit, "
        "j.metadata->'wf_loop_outcome' AS wf_loop_outcome, "
        "j.metadata->'wf_cache_hit' AS wf_cache_hit, "
        "j.metadata->'wf_collect_truncated' AS wf_collect_truncated, "
        "j.metadata->'wf_result_hash' AS wf_result_hash, "
        "j.result_size_bytes, "
        "(j.result IS NOT NULL) AS has_result" + extra
    )


def _render_review_sql(schema: str) -> ReviewSql:
    require_schema(schema)

    run_columns = (
        "j.id, j.actor, j.queue, j.status, j.created_at, j.started_at, "
        "j.finished_at, j.cancel_requested_at, "
        "j.metadata->>'workflow' AS workflow, "
        "j.metadata->>'parent_flow_id' AS parent_flow_id_text, "
        "j.metadata->'wf_fork'->>'forked_from_run_id' AS forked_from_run_id_text"
    )
    # Materialize root ids through the root-only partial index
    # (jobs_wf_root_retention_idx, INCLUDE (id)) so unfiltered and
    # status-filtered listings never walk non-root jobs on jobs_pkey.
    runs_page = (
        "WITH root_ids AS MATERIALIZED (\n"
        "    SELECT r.id\n"
        f'    FROM "{schema}".jobs r\n'
        "    WHERE r.step_key = '__flow__'\n"
        f'      AND ($1::"{schema}".job_status IS NULL OR r.status = $1::"{schema}".job_status)\n'
        "),\n"
        "page_ids AS (\n"
        "    SELECT id\n"
        "    FROM root_ids\n"
        "    ORDER BY id DESC\n"
        "    LIMIT $2\n"
        ")\n"
        f"SELECT {run_columns}\n"
        "FROM page_ids p\n"
        f'JOIN "{schema}".jobs j ON j.id = p.id\n'
        "ORDER BY j.id DESC"
    )
    runs_page_after = (
        "WITH root_ids AS MATERIALIZED (\n"
        "    SELECT r.id\n"
        f'    FROM "{schema}".jobs r\n'
        "    WHERE r.step_key = '__flow__'\n"
        f'      AND ($1::"{schema}".job_status IS NULL OR r.status = $1::"{schema}".job_status)\n'
        "      AND r.id < $2::uuid\n"
        "),\n"
        "page_ids AS (\n"
        "    SELECT id\n"
        "    FROM root_ids\n"
        "    ORDER BY id DESC\n"
        "    LIMIT $3\n"
        ")\n"
        f"SELECT {run_columns}\n"
        "FROM page_ids p\n"
        f'JOIN "{schema}".jobs j ON j.id = p.id\n'
        "ORDER BY j.id DESC"
    )
    runs_workflow_select = (
        f"SELECT {run_columns}\n"
        f'FROM "{schema}".jobs j\n'
        "WHERE j.step_key = '__flow__'\n"
        "  AND j.metadata @> $1::jsonb\n"
        f'  AND ($2::"{schema}".job_status IS NULL OR j.status = $2::"{schema}".job_status)\n'
    )
    runs_page_metadata = runs_workflow_select + "ORDER BY j.id DESC\nLIMIT $3"
    runs_page_metadata_after = (
        runs_workflow_select + "  AND j.id < $3::uuid\nORDER BY j.id DESC\nLIMIT $4"
    )

    step_select = _step_columns()
    step_filter = (
        f'FROM "{schema}".jobs j\n'
        "WHERE (j.metadata->>'flow_id')::uuid = $1::uuid\n"
        "  AND j.metadata ? 'flow_id'\n"
        "  AND j.step_key IS NOT NULL\n"
        "  AND j.step_key <> '__flow__'\n"
        f"  AND {ordinary_member_predicate('j')}"
    )
    steps_page = f"SELECT {step_select}\n{step_filter}\nORDER BY j.id ASC\nLIMIT $2"
    steps_page_after = (
        f"SELECT {step_select}\n{step_filter}\n  AND j.id > $2::uuid\nORDER BY j.id ASC\nLIMIT $3"
    )

    static_predicate = (
        "  AND j.metadata ? 'flow_id'\n"
        "  AND j.map_index IS NULL\n"
        "  AND j.step_key IS NOT NULL\n"
        "  AND j.step_key <> '__flow__'\n"
    )
    map_predicate = (
        "  AND j.metadata ? 'flow_id'\n"
        "  AND j.step_key IS NOT NULL\n"
        "  AND j.step_key <> '__flow__'\n"
    )
    target_select = _step_columns(include_payload_result=True)
    workflow_subquery = (
        f"(SELECT r.metadata->>'workflow' FROM \"{schema}\".jobs r "
        "WHERE r.id = $1::uuid AND r.step_key = '__flow__') AS workflow"
    )
    step_target_static_from = (
        f'FROM "{schema}".jobs j\n'
        "WHERE (j.metadata->>'flow_id')::uuid = $1::uuid\n"
        f"{static_predicate}"
        "  AND j.step_key = $2::text\n"
        "ORDER BY j.id ASC\n"
        "LIMIT 1"
    )
    step_target_static = f"SELECT {target_select}, {workflow_subquery}\n{step_target_static_from}"
    step_target_id_static = f"SELECT j.id\n{step_target_static_from}"
    step_target_map_by_key_from = (
        f'FROM "{schema}".jobs j\n'
        "WHERE j.idempotency_scope = $4::text\n"
        "  AND j.idempotency_key = ANY($5::text[])\n"
        "  AND j.idempotency_key IS NOT NULL\n"
        "  AND (j.metadata->>'flow_id')::uuid = $1::uuid\n"
        f"{map_predicate}"
        "  AND j.step_key = $2::text\n"
        "  AND j.map_index = $3::bigint\n"
        "ORDER BY j.id ASC\n"
        "LIMIT 1"
    )
    step_target_map_by_key = (
        f"SELECT {target_select}, {workflow_subquery}\n{step_target_map_by_key_from}"
    )
    step_target_id_map_by_key = f"SELECT j.id\n{step_target_map_by_key_from}"
    step_target_map_by_ledger_from = (
        f'FROM "{schema}".wf_step_ledger l\n'
        f'JOIN "{schema}".jobs j ON j.id = l.job_id\n'
        "WHERE l.flow_id = $1::uuid\n"
        "  AND l.step_key = $2::text\n"
        "  AND COALESCE(l.map_index, -1) = $3::bigint\n"
        "  AND (j.metadata->>'flow_id')::uuid = $1::uuid\n"
        f"{map_predicate}"
        "  AND j.step_key = $2::text\n"
        "  AND j.map_index = $3::bigint\n"
        "ORDER BY l.attempt DESC, l.claim_epoch DESC\n"
        "LIMIT 1"
    )
    step_target_map_by_ledger = (
        f"SELECT {target_select}, {workflow_subquery}\n{step_target_map_by_ledger_from}"
    )
    step_target_id_map_by_ledger = f"SELECT j.id\n{step_target_map_by_ledger_from}"
    step_target_map_from = (
        f'FROM "{schema}".jobs j\n'
        "WHERE (j.metadata->>'flow_id')::uuid = $1::uuid\n"
        f"{map_predicate}"
        "  AND j.step_key = $2::text\n"
        "  AND j.map_index = $3::bigint\n"
        "ORDER BY j.id ASC\n"
        "LIMIT 1"
    )
    step_target_map = f"SELECT {target_select}, {workflow_subquery}\n{step_target_map_from}"
    step_target_id_map = f"SELECT j.id\n{step_target_map_from}"

    iteration_ledger = (
        "SELECT l.id, l.step_key, l.map_index, l.attempt, l.status, l.result, "
        "l.error_class, l.error_message, l.capture, l.created_at, l.updated_at\n"
        f'FROM "{schema}".wf_step_ledger l\n'
        "WHERE l.job_id = $1::uuid AND l.step_key = $2::text\n"
        "ORDER BY l.attempt DESC, l.updated_at DESC, l.id DESC\n"
        "LIMIT 1"
    )
    ledger_after_terminal_capture_failed = (
        "SELECT l.attempt, l.status, l.capture\n"
        f'FROM "{schema}".wf_step_ledger l\n'
        "WHERE l.job_id = $1::uuid AND l.status = 'failed' AND l.capture IS NOT NULL\n"
        "ORDER BY l.attempt DESC, l.updated_at DESC, l.id DESC\n"
        "LIMIT 1"
    )
    ledger_after_terminal_capture = (
        "SELECT l.attempt, l.status, l.capture\n"
        f'FROM "{schema}".wf_step_ledger l\n'
        "WHERE l.job_id = $1::uuid AND l.status IN ('succeeded', 'failed')\n"
        "ORDER BY l.attempt DESC, l.updated_at DESC, l.id DESC\n"
        "LIMIT 1"
    )
    capture_pruned_context = (
        "SELECT EXISTS ("
        f'SELECT 1 FROM "{schema}".wf_step_ledger l WHERE l.job_id = $1::uuid'
        ") AS has_ledger, "
        "(SELECT j.status FROM "
        f"\"{schema}\".jobs j WHERE j.id = $2::uuid AND j.step_key = '__flow__'"
        ") AS root_status"
    )

    parent_manifest = (
        "SELECT p.id, p.step_key, p.map_index, p.status, "
        # Legacy NULL-size rows get their exact uncompressed byte length
        # in-database (octet_length, never pg_column_size: compressed TOAST
        # under-reports and would defeat the byte caps); modern rows
        # short-circuit COALESCE without touching p.result.
        "COALESCE(p.result_size_bytes, "
        "CASE WHEN p.result IS NULL THEN NULL "
        "ELSE octet_length(p.result::text) END) AS result_size_bytes, "
        "(p.result IS NULL) AS result_missing\n"
        f'FROM "{schema}".wf_edge e\n'
        f'JOIN "{schema}".jobs p ON p.id = e.parent_id\n'
        "WHERE e.child_id = $1::uuid\n"
        "ORDER BY p.id ASC"
    )
    hydrate_parents = f'SELECT id, result\nFROM "{schema}".jobs\nWHERE id = ANY($1::uuid[])'

    decisions_select = (
        "SELECT e.id AS event_id, e.job_id, e.occurred_at, e.kind, e.detail\n"
        f'FROM "{schema}".job_events e\n'
        f'JOIN "{schema}".jobs j ON j.id = e.job_id\n'
        "WHERE (j.metadata->>'flow_id')::uuid = $1::uuid\n"
        "  AND j.metadata ? 'flow_id'\n"
        "  AND j.step_key IS NOT NULL\n"
        "  AND e.kind = $2::text\n"
        "  AND ($3::text IS NULL OR e.detail->>'step_key' = $3::text)\n"
        "  AND ($4::text IS NULL OR e.detail->>'map_index' = $4::text)\n"
        "  AND ($5::text IS NULL OR e.detail->>'iteration' = $5::text)\n"
    )
    decisions_page = decisions_select + "ORDER BY e.occurred_at ASC, e.id ASC\nLIMIT $6"
    decisions_page_after = (
        decisions_select + "  AND e.occurred_at >= $6::timestamptz\n"
        "  AND (e.occurred_at > $6::timestamptz OR e.id > $7::bigint)\n"
        "ORDER BY e.occurred_at ASC, e.id ASC\n"
        "LIMIT $8"
    )
    decisions_context = (
        "SELECT "
        "COALESCE(("
        f'SELECT pruned_through_id FROM "{schema}".job_events_prune_state '
        "WHERE singleton = true"
        "), 0) AS pruned_through_id, "
        f'(SELECT updated_at FROM "{schema}".job_events_prune_state WHERE singleton = true) '
        "AS pruned_updated_at, "
        "COALESCE(("
        f"SELECT created_at FROM \"{schema}\".jobs WHERE id = $1::uuid AND step_key = '__flow__'"
        "), ("
        f'SELECT created_at FROM "{schema}".jobs_archive WHERE id = $1::uuid'
        ")) AS job_created_at, "
        "EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') "
        "AS timescaledb_present"
    )

    trace_page = f"""
WITH step_events AS (
    SELECT e.occurred_at,
           e.kind,
           j.id AS job_id,
           j.step_key,
           j.map_index,
           e.status,
           NULL::bigint AS decision_event_id,
           NULL::jsonb AS detail,
           e.sort_key
    FROM "{schema}".jobs j
    CROSS JOIN LATERAL (
        VALUES
            (j.created_at, 'step.created', NULL::text, '0:' || j.id::text),
            (j.started_at, 'step.started', NULL::text, '1:' || j.id::text),
            (j.finished_at, 'step.finished', j.status::text, '2:' || j.id::text)
    ) AS e(occurred_at, kind, status, sort_key)
    WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
      AND j.metadata ? 'flow_id'
      AND j.step_key IS NOT NULL
      AND j.step_key <> '__flow__'
      AND e.occurred_at IS NOT NULL
      AND (
          $2::timestamptz IS NULL
          OR (e.occurred_at, e.sort_key) > ($2::timestamptz, $3::text)
      )
),
decision_events AS (
    SELECT e.occurred_at,
           'decision'::text AS kind,
           j.id AS job_id,
           j.step_key,
           j.map_index,
           j.status::text AS status,
           e.id AS decision_event_id,
           e.detail,
           '3:' || lpad(e.id::text, 20, '0') AS sort_key
    FROM "{schema}".job_events e
    JOIN "{schema}".jobs j ON j.id = e.job_id
    WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
      AND j.metadata ? 'flow_id'
      AND j.step_key IS NOT NULL
      AND e.kind = 'decision'
      AND (
          $2::timestamptz IS NULL
          OR (e.occurred_at, '3:' || lpad(e.id::text, 20, '0'))
             > ($2::timestamptz, $3::text)
      )
)
SELECT occurred_at, kind, job_id, step_key, map_index, status,
       decision_event_id, detail, sort_key
FROM (
    SELECT * FROM step_events
    UNION ALL
    SELECT * FROM decision_events
) all_events
ORDER BY occurred_at ASC, sort_key ASC
LIMIT $4
"""

    return ReviewSql(
        runs_page=runs_page,
        runs_page_after=runs_page_after,
        runs_page_metadata=runs_page_metadata,
        runs_page_metadata_after=runs_page_metadata_after,
        run_root=f"""
SELECT j.id, j.actor, j.queue, j.status, j.created_at, j.started_at,
       j.finished_at, j.cancel_requested_at, j.error_class, j.error_message,
       j.metadata->>'workflow' AS workflow,
       j.metadata->>'parent_flow_id' AS parent_flow_id_text,
       j.metadata->>'parent_node_id' AS parent_node_id_text,
       j.metadata->>'parent_step_key' AS parent_step_key,
       j.metadata->'wf_fork'->>'forked_from_run_id' AS forked_from_run_id_text
FROM "{schema}".jobs j
WHERE j.id = $1::uuid AND j.step_key = '__flow__'
""",
        run_node_summary=shared_render(_RUN_NODE_SUMMARY_SQL, schema),
        run_holds=f"""
SELECT id, node_key, signal_name, hold_epoch, map_index, status,
       created_at, expires_at, resolved_at
FROM (
    (
        SELECT s.id, s.node_key, s.signal_name, s.hold_epoch, s.map_index, s.status,
               s.created_at, s.expires_at, s.resolved_at
        FROM "{schema}".wf_signals s
        WHERE s.workflow_id = $1::uuid
          AND s.status = 'held'
        ORDER BY s.id ASC
        LIMIT $2
    )
    UNION ALL
    (
        SELECT s.id, s.node_key, s.signal_name, s.hold_epoch, s.map_index, s.status,
               s.created_at, s.expires_at, s.resolved_at
        FROM "{schema}".wf_signals s
        WHERE s.workflow_id = $1::uuid
          AND s.status <> 'held'
        ORDER BY s.id ASC
        LIMIT $2
    )
) holds
ORDER BY (status = 'held') DESC, id ASC
LIMIT $2
""",
        run_child_flows=shared_render(CHILD_FLOWS_OF_RUN_SQL_TEMPLATE, schema)
        + " ORDER BY cid ASC LIMIT $2",
        root_payload=f"""
SELECT j.payload, j.metadata->>'workflow' AS workflow
FROM "{schema}".jobs j
WHERE j.id = $1::uuid AND j.step_key = '__flow__'
""",
        steps_page=steps_page,
        steps_page_after=steps_page_after,
        step_target_static=step_target_static,
        step_target_map_by_key=step_target_map_by_key,
        step_target_map_by_ledger=step_target_map_by_ledger,
        step_target_map=step_target_map,
        step_target_id_static=step_target_id_static,
        step_target_id_map_by_key=step_target_id_map_by_key,
        step_target_id_map_by_ledger=step_target_id_map_by_ledger,
        step_target_id_map=step_target_id_map,
        iteration_ledger=iteration_ledger,
        ledger_after_terminal_capture_failed=ledger_after_terminal_capture_failed,
        ledger_after_terminal_capture=ledger_after_terminal_capture,
        capture_pruned_context=capture_pruned_context,
        parent_manifest=parent_manifest,
        hydrate_parents=hydrate_parents,
        decisions_page=decisions_page,
        decisions_page_after=decisions_page_after,
        decisions_context=decisions_context,
        trace_page=trace_page,
    )


@lru_cache(maxsize=_SQL_CACHE_SIZE)
def review_sql(schema: str) -> ReviewSql:
    """Return the rendered run-review statement bundle for *schema*."""
    return _render_review_sql(schema)
