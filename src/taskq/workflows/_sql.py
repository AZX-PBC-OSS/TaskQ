"""The workflows engine's named statement constants — the bundle
().

Workflow SQL lives as named statement constants — the
``backend/_sql_templates.py`` / ``_dispatch_sql.py`` pattern, never inline
f-strings at call sites. The constants live in their concern's module
(``_sql_finalize`` / ``_sql_sweep`` / ``_sql_ledger``); THIS module is the
bundle: :meth:`WorkflowSql.build` renders every constant for one validated
schema (the schema identifier is the only interpolated value — validated
via ``taskq.constants.require_schema``; every caller-controlled value uses
asyncpg ``$N`` positional parameter binding).

the JSONB LANDMINE (the fanout proof's, HIGH — the rule's test
lives in the engine pins): asyncpg parses ``$N`` as a parameter placeholder
even inside a quoted JSONB literal. An f-string that renders
``'{"peer":$3}'::jsonb`` fails with ``invalid input syntax for type json``
on every attempt. The rule: parameterize all JSON (``$3::jsonb`` with a
dict param), never interpolate into a JSONB literal. The literal jsonb
shapes here interpolate nothing.

Multi-row writes (fork fan-out, sweep fires, drain consumers) bind PARALLEL
ARRAYS through ``unnest`` — one statement per table per batch, never one
round trip per row (the 1000-child fan-out tx band's shape). Every ``id``
column is minted APP-SIDE through the ``taskq._ids`` seam (uuid7) and bound
as a parameter — DB-side and random-UUID generation are checker-banned
(TID251), and the seam-only generation pin greps this package.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from taskq._sql_render import render as shared_render
from taskq.backend._sql_fragments import MIN_DEFERRAL_INTERVAL_SQL
from taskq.constants import (
    PRIORITY_STAMP_INT_PATTERN,
    SMALLINT_MAX,
    SMALLINT_MIN,
    require_schema,
)
from taskq.workflows._sql_finalize import (
    COLLECT_FAN_IN_APPEND_SQL,
    COLLECT_FAN_IN_SQL,
    DECREMENT_ABSORBED_SQL,
    DECREMENT_SQL,
    EMIT_ADMISSION_LOCK_SQL,
    EMIT_BACKPRESSURE_WAKE_SQL,
    EMIT_CHILDREN_SQL,
    EMIT_CURSOR_SQL,
    EMIT_EDGES_SQL,
    EMIT_ROOT_LOCK_SQL,
    FAIL_CLOSED_CASCADE_SQL,
    FIRE_SQL,
    FLOW_STATUS_SQL,
    FORK_CHILDREN_SQL,
    FORK_CONSUMER_EDGES_SQL,
    FORK_EDGES_SQL,
    FORK_JOIN_CONSUMERS_SQL,
    FORK_JOIN_NODE_SQL,
    NODE_DEFER_SQL,
    NODE_EDGE_SQL,
    NODE_INSERT_SQL,
    OUTBOX_INSERT_SQL,
    TERMINAL_MARK_SQL,
    WF_EMIT_CANDIDATE_SQL,
    WF_EMIT_CAPACITY_OBSERVATION_SQL,
    WF_EMIT_INTENT_BOUND_SQL,
    WF_EMIT_INTENT_GENERATION_SQL,
    WF_EMIT_INTENT_HANDLED_SQL,
    WF_EMIT_INTENT_LOCK_SQL,
    WF_EMIT_INTENT_STAMP_SQL,
    WF_EMIT_MARKER_FLOW_BOUND_SQL,
    WF_EMIT_MARKER_SWEEP_SQL,
    WF_EMIT_PARK_EXISTS_SQL,
    WF_EMIT_PENDING_INTENTS_SQL,
    WF_EMIT_ROTATION_READ_SQL,
    WF_EMIT_ROTATION_WRITE_SQL,
    WF_FLOW_FAILED_GATED_SQL,
    WF_NOT_DRAINING_FENCE_SQL,
)
from taskq.workflows._sql_ledger import (
    FLOW_RUN_INSERT_SQL,
    FLOW_RUN_READ_SQL,
    LEDGER_CLAIM_SQL,
    LEDGER_FENCE_BY_ID_SQL,
    LEDGER_MEMOIZED_SQL,
    LEDGER_ROW_STATUS_BY_ID_SQL,
    LEDGER_SUBSTEP_CLAIM_SQL,
    LEDGER_SUBSTEP_MEMOIZED_SQL,
    LEDGER_TERMINAL_BY_ID_SQL,
)
from taskq.workflows._sql_progress import (
    PROGRESS_CHILD_RESULTS_SQL,
    PROGRESS_REPLAY_NODE_SQL,
    PROGRESS_REPLAY_RUN_SQL,
    PROGRESS_RING_OLDEST_NODE_SQL,
    PROGRESS_RING_OLDEST_RUN_SQL,
    PROGRESS_RING_PRUNE_SQL,
    PROGRESS_STATE_READ_NODE_SQL,
    PROGRESS_STATE_READ_RUN_SQL,
    PROGRESS_STATE_UPSERT_SQL,
    PROGRESS_STREAM_APPEND_TRIM_SQL,
)
from taskq.workflows._sql_status import (
    WORKFLOW_MAP_PROGRESS_SOURCES_SQL,
    WORKFLOW_MAP_PROGRESS_SQL,
    WORKFLOW_NODES_SQL,
    WORKFLOW_ROLLUP_SQL,
    WORKFLOW_ROOT_MAINTAIN_SQL,
)
from taskq.workflows._sql_sweep import (
    CANCELLED_CLAIM_CANDIDATES_SQL,
    EDGE_RETENTION_SQL,
    HOLD_STAMP_RECONCILE_SQL,
    JOIN_BODY_UNAVAILABLE_SQL,
    JOIN_FIRE_RETENTION_SQL,
    NODE_PROGRESS_RETENTION_SQL,
    NODELESS_ROOT_REAP_SQL,
    OUTBOX_DRAIN_CONSUMERS_SQL,
    OUTBOX_DRAIN_FLIP_SQL,
    OUTBOX_FETCH_ROOTLESS_SQL,
    OUTBOX_FETCH_UNDELIVERED_SQL,
    OUTBOX_RETENTION_SQL,
    PHANTOM_REAP_SQL,
    REDERIVE_SWEEP_SQL,
    SIGNALS_RETENTION_SQL,
    STEP_CACHE_RETENTION_SQL,
    STEP_LEDGER_RETENTION_SQL,
    SWEEP_FIRE_SQL,
)

__all__ = [
    "BLOCKING_REASON_JOIN",
    "BLOCKING_REASON_ORPHAN_PARENT",
    "TERMINAL_SQL_SET",
    "WorkflowSql",
]

#: The terminal-status SQL set — the statement-side twin of
#: :data:`taskq.backend.statemachine.TERMINAL_STATUSES`. A literal (not a
#: bind) because it is fixed vocabulary, never caller input; the equivalence
#: to the Python frozenset is pinned by test.
TERMINAL_SQL_SET: Final[str] = "('succeeded','failed','cancelled','crashed','abandoned')"

#: metadata.blocking_reason values (the blocked-row representation:
#: carried on the row's metadata jsonb, never a new ENUM).
BLOCKING_REASON_JOIN: Final[str] = "join"
BLOCKING_REASON_ORPHAN_PARENT: Final[str] = "orphan_parent"
#: The fail-closed block: a join whose parent terminal-failed — the
#: joined node's side of the counter is resolved by this stamp (the
#: rederive locks 'join' rows only); metadata.failed_parent names it.
BLOCKING_REASON_FAILED_PARENT: Final[str] = "failed_parent"
#: The loudness stamp: a fired join whose reducer body resolved
#: nowhere — the consumers' delivery continues (the delivery contract),
#: but the record names the defect instead of looking healthy.
BLOCKING_REASON_BODY_UNAVAILABLE: Final[str] = "body_unavailable"
#: The flow-fenced join: a never-fired join row
#: whose resolution the flow's own death fenced — the fire's flow-status
#: leg refuses a terminal flow, so the join can never fire again. The
#: sweep's flow-fenced arm stamps it (the blocked-with-reason terminal
#: state); a join with a failed parent is stamped 'failed_parent' (the
#: failure is the cause) — this name is for the join whose parents all
#: terminalized fine and whose fire the flow's death fenced anyway.
BLOCKING_REASON_FLOW_DEAD: Final[str] = "flow_dead"

#: The bundle's token substitutions beyond ``{schema}`` (the shared
#: render applies the validated schema itself, first): the terminal
#: status set, the deferral floor (the vanilla mark_snoozed's own
#: guard — a fixed fragment rendered from the shared constant, never
#: caller input; NODE_DEFER_SQL is its only consumer), the
#: run-priority stamp's SQL face (the grammar and the smallint domain
#: are the shared constants — resolve_priority_stamp's own parse reads
#: the same law) and the smallint bounds.
_CANONICAL_SUBS: Final[tuple[tuple[str, str], ...]] = (
    ("{terminal}", TERMINAL_SQL_SET),
    ("{min_deferral_interval}", MIN_DEFERRAL_INTERVAL_SQL),
    ("{priority_stamp_int_pattern}", PRIORITY_STAMP_INT_PATTERN),
    ("{smallint_min}", str(SMALLINT_MIN)),
    ("{smallint_max}", str(SMALLINT_MAX)),
)


@dataclass(frozen=True, slots=True)
class WorkflowSql:
    """The workflow statement bundle, rendered for one validated schema."""

    schema: str
    terminal_mark: str
    decrement: str
    decrement_absorbed: str
    fail_closed_cascade: str
    flow_failed_gated: str
    collect_fan_in: str
    collect_fan_in_append: str
    fire: str
    outbox_insert: str
    outbox_fetch_undelivered: str
    outbox_fetch_rootless: str
    outbox_drain_consumers: str
    outbox_drain_flip: str
    fork_children: str
    fork_edges: str
    emit_children: str
    emit_edges: str
    emit_cursor: str
    emit_admission_lock: str
    emit_root_lock: str
    emit_park_exists: str
    emit_capacity_observation: str
    emit_candidate: str
    emit_backpressure_wake: str
    emit_intent_lock: str
    emit_intent_stamp: str
    emit_intent_bound: str
    emit_intent_generation: str
    emit_intent_handled: str
    emit_pending_intents: str
    emit_rotation_read: str
    emit_rotation_write: str
    emit_marker_sweep: str
    emit_marker_flow_bound: str
    wf_not_draining_fence: str
    fork_join_node: str
    fork_join_consumers: str
    fork_consumer_edges: str
    rederive_sweep: str
    sweep_fire: str
    join_body_unavailable: str
    hold_stamp_reconcile: str
    outbox_retention: str
    step_cache_retention: str
    edge_retention: str
    join_fire_retention: str
    step_ledger_retention: str
    signals_retention: str
    node_progress_retention: str
    ledger_claim: str
    ledger_substep_claim: str
    ledger_memoized: str
    ledger_substep_memoized: str
    ledger_terminal_by_id: str
    ledger_fence_by_id: str
    ledger_row_status_by_id: str
    phantom_reap: str
    cancelled_claim_candidates: str
    nodeless_root_reap: str
    node_insert: str
    node_edge: str
    node_defer: str
    flow_status: str
    flow_run_insert: str
    flow_run_read: str
    workflow_rollup: str
    workflow_nodes: str
    workflow_map_progress: str
    workflow_map_progress_sources: str
    workflow_root_maintain: str
    # The progress surface (the two-channel persistence + the faces).
    progress_state_upsert: str
    progress_stream_append: str
    progress_ring_prune: str
    progress_replay_node: str
    progress_replay_run: str
    progress_ring_oldest_node: str
    progress_ring_oldest_run: str
    progress_state_read_node: str
    progress_state_read_run: str
    progress_child_results: str

    @staticmethod
    def build(schema: str) -> WorkflowSql:
        """Render every constant for *schema* (validated via
        ``taskq.constants.require_schema``).

        All user-supplied values use ``$N`` parameter binding — only the
        schema identifier is interpolated, and it is validated here before
        any statement renders (the S608 rationale, the same discipline as
        ``backend/_sql_templates.render``).
        """
        require_schema(schema)

        def render(template: str) -> str:
            """One statement's render (the shared helper's substitution:
            the token table above, then the doubled braces un-doubled)."""
            return shared_render(template, schema, subs=_CANONICAL_SUBS, collapse_braces=True)

        return WorkflowSql(
            schema=schema,
            terminal_mark=render(TERMINAL_MARK_SQL),
            decrement=render(DECREMENT_SQL),
            decrement_absorbed=render(DECREMENT_ABSORBED_SQL),
            fail_closed_cascade=render(FAIL_CLOSED_CASCADE_SQL),
            flow_failed_gated=render(WF_FLOW_FAILED_GATED_SQL),
            collect_fan_in=render(COLLECT_FAN_IN_SQL),
            collect_fan_in_append=render(COLLECT_FAN_IN_APPEND_SQL),
            fire=render(FIRE_SQL),
            outbox_insert=render(OUTBOX_INSERT_SQL),
            outbox_fetch_undelivered=render(OUTBOX_FETCH_UNDELIVERED_SQL),
            outbox_fetch_rootless=render(OUTBOX_FETCH_ROOTLESS_SQL),
            outbox_drain_consumers=render(OUTBOX_DRAIN_CONSUMERS_SQL),
            outbox_drain_flip=render(OUTBOX_DRAIN_FLIP_SQL),
            fork_children=render(FORK_CHILDREN_SQL),
            fork_edges=render(FORK_EDGES_SQL),
            emit_children=render(EMIT_CHILDREN_SQL),
            emit_edges=render(EMIT_EDGES_SQL),
            emit_cursor=render(EMIT_CURSOR_SQL),
            emit_admission_lock=render(EMIT_ADMISSION_LOCK_SQL),
            emit_root_lock=render(EMIT_ROOT_LOCK_SQL),
            emit_park_exists=render(WF_EMIT_PARK_EXISTS_SQL),
            emit_capacity_observation=render(WF_EMIT_CAPACITY_OBSERVATION_SQL),
            emit_candidate=render(WF_EMIT_CANDIDATE_SQL),
            emit_backpressure_wake=render(EMIT_BACKPRESSURE_WAKE_SQL),
            emit_intent_lock=render(WF_EMIT_INTENT_LOCK_SQL),
            emit_intent_stamp=render(WF_EMIT_INTENT_STAMP_SQL),
            emit_intent_bound=render(WF_EMIT_INTENT_BOUND_SQL),
            emit_intent_generation=render(WF_EMIT_INTENT_GENERATION_SQL),
            emit_intent_handled=render(WF_EMIT_INTENT_HANDLED_SQL),
            emit_pending_intents=render(WF_EMIT_PENDING_INTENTS_SQL),
            emit_rotation_read=render(WF_EMIT_ROTATION_READ_SQL),
            emit_rotation_write=render(WF_EMIT_ROTATION_WRITE_SQL),
            emit_marker_sweep=render(WF_EMIT_MARKER_SWEEP_SQL),
            emit_marker_flow_bound=render(WF_EMIT_MARKER_FLOW_BOUND_SQL),
            wf_not_draining_fence=render(WF_NOT_DRAINING_FENCE_SQL),
            fork_join_node=render(FORK_JOIN_NODE_SQL),
            fork_join_consumers=render(FORK_JOIN_CONSUMERS_SQL),
            fork_consumer_edges=render(FORK_CONSUMER_EDGES_SQL),
            rederive_sweep=render(REDERIVE_SWEEP_SQL),
            sweep_fire=render(SWEEP_FIRE_SQL),
            join_body_unavailable=render(JOIN_BODY_UNAVAILABLE_SQL),
            hold_stamp_reconcile=render(HOLD_STAMP_RECONCILE_SQL),
            outbox_retention=render(OUTBOX_RETENTION_SQL),
            step_cache_retention=render(STEP_CACHE_RETENTION_SQL),
            edge_retention=render(EDGE_RETENTION_SQL),
            join_fire_retention=render(JOIN_FIRE_RETENTION_SQL),
            step_ledger_retention=render(STEP_LEDGER_RETENTION_SQL),
            signals_retention=render(SIGNALS_RETENTION_SQL),
            node_progress_retention=render(NODE_PROGRESS_RETENTION_SQL),
            ledger_claim=render(LEDGER_CLAIM_SQL),
            ledger_substep_claim=render(LEDGER_SUBSTEP_CLAIM_SQL),
            ledger_memoized=render(LEDGER_MEMOIZED_SQL),
            ledger_substep_memoized=render(LEDGER_SUBSTEP_MEMOIZED_SQL),
            ledger_terminal_by_id=render(LEDGER_TERMINAL_BY_ID_SQL),
            ledger_fence_by_id=render(LEDGER_FENCE_BY_ID_SQL),
            ledger_row_status_by_id=render(LEDGER_ROW_STATUS_BY_ID_SQL),
            phantom_reap=render(PHANTOM_REAP_SQL),
            cancelled_claim_candidates=render(CANCELLED_CLAIM_CANDIDATES_SQL),
            nodeless_root_reap=render(NODELESS_ROOT_REAP_SQL),
            node_insert=render(NODE_INSERT_SQL),
            node_edge=render(NODE_EDGE_SQL),
            node_defer=render(NODE_DEFER_SQL),
            flow_status=render(FLOW_STATUS_SQL),
            flow_run_insert=render(FLOW_RUN_INSERT_SQL),
            flow_run_read=render(FLOW_RUN_READ_SQL),
            workflow_rollup=render(WORKFLOW_ROLLUP_SQL),
            workflow_nodes=render(WORKFLOW_NODES_SQL),
            workflow_map_progress=render(WORKFLOW_MAP_PROGRESS_SQL),
            workflow_map_progress_sources=render(WORKFLOW_MAP_PROGRESS_SOURCES_SQL),
            workflow_root_maintain=render(WORKFLOW_ROOT_MAINTAIN_SQL),
            progress_state_upsert=render(PROGRESS_STATE_UPSERT_SQL),
            progress_stream_append=render(PROGRESS_STREAM_APPEND_TRIM_SQL),
            progress_ring_prune=render(PROGRESS_RING_PRUNE_SQL),
            progress_replay_node=render(PROGRESS_REPLAY_NODE_SQL),
            progress_replay_run=render(PROGRESS_REPLAY_RUN_SQL),
            progress_ring_oldest_node=render(PROGRESS_RING_OLDEST_NODE_SQL),
            progress_ring_oldest_run=render(PROGRESS_RING_OLDEST_RUN_SQL),
            progress_state_read_node=render(PROGRESS_STATE_READ_NODE_SQL),
            progress_state_read_run=render(PROGRESS_STATE_READ_RUN_SQL),
            progress_child_results=render(PROGRESS_CHILD_RESULTS_SQL),
        )
