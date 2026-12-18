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
as a parameter — random-UUID generation is checker-banned (TID251), and the
seam-only generation pin greps this package — with one exception: the
sweep's ``wf_join_fire`` row omits the column and takes the server-side
``DEFAULT uuidv7()`` (01.00.44_03), because that id carries no meaning
before the row exists.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Final

from taskq._sql_render import render as shared_render
from taskq.backend._pg_capabilities import (
    VersionSource,
    conn_supports_on_conflict_do_select,
)
from taskq.backend._protocol import ConnLike
from taskq.backend._sql import INSERT_EVENTS_DETAIL_BATCH_SQL
from taskq.backend._sql_fragments import MIN_DEFERRAL_INTERVAL_SQL
from taskq.constants import (
    PRIORITY_STAMP_INT_PATTERN,
    SMALLINT_MAX,
    SMALLINT_MIN,
    require_schema,
)
from taskq.workflows._sql_barrier import (
    BLOCKING_REASON_CHAIN_BARRIER,
    CHAIN_BARRIER_LOCK_CANDIDATES_SQL,
    CHAIN_BARRIER_SETTLE_PROBE_SQL,
    CHAIN_BARRIER_SETTLE_SQL,
    CHAIN_BARRIER_SUMMARY_SQL,
    CHAIN_BARRIER_SWEEP_CANDIDATES_SQL,
    STAMP_FAILED_CHAIN_BARRIER_SQL,
)
from taskq.workflows._sql_claim import fence_current_claim_sql
from taskq.workflows._sql_finalize import (
    COLLECT_FAN_IN_APPEND_SQL,
    COLLECT_FAN_IN_SQL,
    DECISION_EVENT_INSERT_SQL,
    DECREMENT_ABSORBED_SQL,
    DECREMENT_SQL,
    EMIT_ADMISSION_LOCK_SQL,
    EMIT_BACKPRESSURE_WAKE_SQL,
    EMIT_CHILDREN_SQL,
    EMIT_CURSOR_CALLER_TX_SQL,
    EMIT_CURSOR_SQL,
    EMIT_EDGES_SQL,
    EMIT_ROOT_LOCK_SQL,
    EMIT_ROOT_LOCKS_SQL,
    EXIT_SKIP_SQL_TEMPLATE,
    FAIL_CLOSED_CASCADE_SQL,
    FIRE_SQL,
    FLOW_STATUS_SQL,
    FORK_CHILDREN_SQL,
    FORK_CONSUMER_EDGES_SQL,
    FORK_EDGES_SQL,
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
    WF_EMIT_INTENT_STAMP_DO_SELECT_SQL,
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
    FLOW_ACTIVE_RUN_COUNT_SQL,
    FLOW_RUN_INSERT_DO_SELECT_SQL,
    FLOW_RUN_INSERT_SQL,
    FLOW_RUN_READ_SQL,
    FLOW_UNIQUE_FOR_PREFLIGHT_SQL,
    LEDGER_CLAIM_IF_LIVE_SQL,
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
from taskq.workflows._sql_run_reservation import (
    RECLAIM_DEAD_RUN_SLOTS_LOCK_SQL,
    RECLAIM_LOCKED_DEAD_RUN_SLOTS_SQL,
    RELEASE_DEAD_RUN_SLOTS_LOCK_SQL,
    RUN_RESERVATION_ACQUIRE_BUCKET_SQL,
    RUN_RESERVATION_ANCESTOR_DEADLOCK_SQL,
    RUN_RESERVATION_BACKLOG_SQL,
    RUN_RESERVATION_CLAIM_LOCKED_SLOT_SQL,
    RUN_RESERVATION_LIVE_WORK_SQL,
    RUN_RESERVATION_LOCK_STEAL_CANDIDATE_SQL,
    RUN_RESERVATION_ROOT_LOCK_SQL,
    RUN_RESERVATION_SLOT_COUNT_SQL,
)
from taskq.workflows._sql_status import (
    WORKFLOW_MAP_PROGRESS_SOURCES_SQL,
    WORKFLOW_MAP_PROGRESS_SQL,
    WORKFLOW_NODES_SQL,
    WORKFLOW_ROLLUP_SQL,
    WORKFLOW_ROOT_MAINTAIN_ONE_SQL,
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
    "BLOCKING_REASON_CHAIN_BARRIER",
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
#: The failed-parent record: the fail-closed cascade/heal writes it for a
#: FAILURE terminal (``failed`` / ``crashed`` / ``abandoned``) on a
#: non-absorbing edge, and the terminal-flow fence also uses it to name a
#: failure-terminal parent on an absorbing edge. The rederive locks only
#: 'join' rows; metadata.failed_parent / metadata.failed_step name the parent.
#: A cancelled parent never stamps it: a cancel resolves nothing, it does not
#: fail the parent.
BLOCKING_REASON_FAILED_PARENT: Final[str] = "failed_parent"
#: The loudness stamp: a fired join whose workflow definition is missing
#: from the healing process's registry — the consumers' delivery continues (the
#: delivery contract), but the record names the defect instead of looking
#: healthy.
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
    """The workflow statement bundle, rendered for one validated schema.

    Statements whose shape depends on the server are carried twice — the floor
    render and the PostgreSQL 19 render — and chosen per checked-out connection
    (:meth:`uses_on_conflict_do_select`, and the execution methods that act on
    it: :meth:`claim_flow_run`, :meth:`stamp_emit_intent`). The bundle itself is
    schema-scoped and knows nothing about which server it will meet.
    """

    schema: str
    terminal_mark: str
    decrement: str
    decrement_absorbed: str
    fail_closed_cascade: str
    #: The post-win current-claim fence (`_sql_claim.fence_current_claim_sql`,
    #: each disposition's second statement): ``$1`` won ids, ``$2`` error
    #: class. A separate statement because its snapshot must follow the
    #: disposition's write — see the renderer's module docstring.
    fence_cancelled_claims: str
    fence_failed_claims: str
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
    #: The caller-owned transaction's checkpoint: the same fence with the
    #: claim lease re-stamped (see :data:`_sql_finalize.EMIT_CURSOR_CALLER_TX_SQL`).
    emit_cursor_caller_tx: str
    #: The early exit's downstream skip, written in the exited node's own tx1.
    exit_skip: str
    #: One engine decision event insert (``job_events``, ``kind='decision'``).
    decision_event_insert: str
    #: One batched engine decision event insert (per-row job ids and envelopes).
    decision_event_batch_insert: str
    emit_admission_lock: str
    emit_root_lock: str
    emit_root_locks: str
    emit_park_exists: str
    emit_capacity_observation: str
    emit_candidate: str
    emit_backpressure_wake: str
    emit_intent_lock: str
    emit_intent_stamp: str
    #: The PG 19 render of the stamp: the conflicting arm returns the existing
    #: record's own row instead of a second read (see
    #: :meth:`WorkflowSql.stamp_emit_intent`).
    emit_intent_stamp_do_select: str
    emit_intent_bound: str
    emit_intent_generation: str
    emit_intent_handled: str
    emit_pending_intents: str
    emit_rotation_read: str
    emit_rotation_write: str
    emit_marker_sweep: str
    emit_marker_flow_bound: str
    wf_not_draining_fence: str
    #: The chain barrier's six statements: the reactive settle gate, the
    #: crash healer's cursor walk, the candidate lock every settle takes
    #: first, the settle (release | fail-closed fence | cancelled-source
    #: terminal), the body's conservation summary, and the failed terminal's
    #: stamp.
    chain_barrier_settle_probe: str
    chain_barrier_sweep_candidates: str
    chain_barrier_lock_candidates: str
    chain_barrier_settle: str
    chain_barrier_summary: str
    chain_barrier_failed_stamp: str
    fork_join_node: str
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
    ledger_claim_if_live: str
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
    #: The run-key arbiter's two renders: PG 18 learns the existing run from a
    #: follow-up read, PG 19's unlocked ``DO SELECT`` returns it in the same
    #: round trip. Both project ``existed``; see
    #: :meth:`WorkflowSql.claim_flow_run`.
    flow_run_insert: str
    flow_run_insert_do_select: str
    flow_run_read: str
    #: Bound admission and windowed dedupe (the producer edges): the live-root
    #: count behind ``max_active_runs`` and the ``unique_for`` preflight. Both
    #: are served by their own partial indexes (01.00.46_01/_02).
    flow_active_run_count: str
    flow_unique_for_preflight: str
    workflow_rollup: str
    workflow_nodes: str
    workflow_map_progress: str
    workflow_map_progress_sources: str
    workflow_root_maintain: str
    #: The same derivation for ONE run the caller names (the eager release's
    #: own root) — one bound parameter, the run id, instead of a batch window.
    workflow_root_maintain_one: str
    # The run-reservation lifecycle (``_sql_run_reservation``): the O(1)
    # liveness probe the eager release short-circuits on, the multi-bucket
    # acquire (one bucket per round trip, all inside the caller's transaction so
    # a denial rolls the whole acquisition back), the transactional release the
    # terminalization doors defer to, the bounded reclaim sweep, and the leader
    # backlog read behind the two run-hold gauges.
    run_reservation_live_work: str
    run_reservation_root_lock: str
    run_reservation_acquire_bucket: str
    run_reservation_lock_steal_candidate: str
    run_reservation_claim_locked_slot: str
    run_reservation_slot_count: str
    #: The denied child flow's structural self-deadlock probe: does the waiting
    #: ancestor chain hold every slot of the bucket it was denied?
    run_reservation_ancestor_deadlock: str
    release_dead_run_slots_lock: str
    reclaim_dead_run_slots_lock: str
    reclaim_locked_dead_run_slots: str
    run_reservation_backlog: str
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

    #: Whether this deployment's pool reaches a transaction-mode pooler
    #: (``TASKQ_PG_IS_POOLED``). When ``True``, the floor ``ON CONFLICT DO NOTHING``
    #: render is used so a pooler routing across PG 18/19 backends never emits
    #: PG 19-only syntax onto an older server. When ``False`` (direct pool),
    #: PG 19 connections use ``ON CONFLICT DO SELECT``.
    prefer_sql: bool = False

    def uses_on_conflict_do_select(self, conn: VersionSource) -> bool:
        """Return True when *conn* is direct (not pooled) and on PostgreSQL 19+."""
        return not self.prefer_sql and conn_supports_on_conflict_do_select(conn)

    async def claim_flow_run(self, conn: ConnLike, params: Sequence[object]) -> Any:
        statement = (
            self.flow_run_insert_do_select
            if self.uses_on_conflict_do_select(conn)
            else self.flow_run_insert
        )
        return await conn.fetchrow(statement, *params)

    async def stamp_emit_intent(self, conn: ConnLike, params: Sequence[object]) -> Any:
        statement = (
            self.emit_intent_stamp_do_select
            if self.uses_on_conflict_do_select(conn)
            else self.emit_intent_stamp
        )
        return await conn.fetchrow(statement, *params)

    @staticmethod
    def build(schema: str, *, prefer_sql: bool = False) -> WorkflowSql:
        """Render every constant for *schema* (validated via
        ``taskq.constants.require_schema``).

        *prefer_sql* declares that this bundle's pool reaches a transaction-mode
        pooler: the startup packet is then answered by the pooler, so the
        statements that vary settle the server's version before a caller-owned
        transaction writes (see :attr:`prefer_sql`). The default describes a
        direct pool, where the metadata is the connection's own evidence and the
        statements cost no round trip to select.

        All user-supplied values use ``$N`` parameter binding — only the
        schema identifier is interpolated, and it is validated here before
        any statement renders (the S608 rationale, the same discipline as
        ``backend/_sql_templates.render``).

        Deliberately NOT memoised at the bundle level. The expensive half —
        each statement's substitution — is already memoised by the shared
        render (``taskq._sql_render``), so a rebuild is a few dozen dict
        lookups and one frozen-dataclass construction. A schema-keyed bundle
        cache WOULD change behaviour in-process: the suite's mutation pins
        patch a statement constant and rebuild the bundle to prove the
        mutated arm reds (``tests/test_wf_finalize_pins.py`` and its
        siblings), and a cache would silently hand them the pre-mutation
        bundle - a vacuous green where the pin exists to fail.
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
            fence_cancelled_claims=render(
                fence_current_claim_sql(("running", "awaited", "crashed"))
            ),
            fence_failed_claims=render(fence_current_claim_sql(("awaited",), won_status="failed")),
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
            emit_cursor_caller_tx=render(EMIT_CURSOR_CALLER_TX_SQL),
            exit_skip=render(EXIT_SKIP_SQL_TEMPLATE),
            decision_event_insert=render(DECISION_EVENT_INSERT_SQL),
            decision_event_batch_insert=render(INSERT_EVENTS_DETAIL_BATCH_SQL),
            emit_admission_lock=render(EMIT_ADMISSION_LOCK_SQL),
            emit_root_lock=render(EMIT_ROOT_LOCK_SQL),
            emit_root_locks=render(EMIT_ROOT_LOCKS_SQL),
            emit_park_exists=render(WF_EMIT_PARK_EXISTS_SQL),
            emit_capacity_observation=render(WF_EMIT_CAPACITY_OBSERVATION_SQL),
            emit_candidate=render(WF_EMIT_CANDIDATE_SQL),
            emit_backpressure_wake=render(EMIT_BACKPRESSURE_WAKE_SQL),
            emit_intent_lock=render(WF_EMIT_INTENT_LOCK_SQL),
            emit_intent_stamp=render(WF_EMIT_INTENT_STAMP_SQL),
            emit_intent_stamp_do_select=render(WF_EMIT_INTENT_STAMP_DO_SELECT_SQL),
            emit_intent_bound=render(WF_EMIT_INTENT_BOUND_SQL),
            emit_intent_generation=render(WF_EMIT_INTENT_GENERATION_SQL),
            emit_intent_handled=render(WF_EMIT_INTENT_HANDLED_SQL),
            emit_pending_intents=render(WF_EMIT_PENDING_INTENTS_SQL),
            emit_rotation_read=render(WF_EMIT_ROTATION_READ_SQL),
            emit_rotation_write=render(WF_EMIT_ROTATION_WRITE_SQL),
            emit_marker_sweep=render(WF_EMIT_MARKER_SWEEP_SQL),
            emit_marker_flow_bound=render(WF_EMIT_MARKER_FLOW_BOUND_SQL),
            wf_not_draining_fence=render(WF_NOT_DRAINING_FENCE_SQL),
            chain_barrier_settle_probe=render(CHAIN_BARRIER_SETTLE_PROBE_SQL),
            chain_barrier_sweep_candidates=render(CHAIN_BARRIER_SWEEP_CANDIDATES_SQL),
            chain_barrier_lock_candidates=render(CHAIN_BARRIER_LOCK_CANDIDATES_SQL),
            chain_barrier_settle=render(CHAIN_BARRIER_SETTLE_SQL),
            chain_barrier_summary=render(CHAIN_BARRIER_SUMMARY_SQL),
            chain_barrier_failed_stamp=render(STAMP_FAILED_CHAIN_BARRIER_SQL),
            fork_join_node=render(FORK_JOIN_NODE_SQL),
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
            ledger_claim_if_live=render(LEDGER_CLAIM_IF_LIVE_SQL),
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
            flow_run_insert_do_select=render(FLOW_RUN_INSERT_DO_SELECT_SQL),
            flow_run_read=render(FLOW_RUN_READ_SQL),
            flow_active_run_count=render(FLOW_ACTIVE_RUN_COUNT_SQL),
            flow_unique_for_preflight=render(FLOW_UNIQUE_FOR_PREFLIGHT_SQL),
            workflow_rollup=render(WORKFLOW_ROLLUP_SQL),
            workflow_nodes=render(WORKFLOW_NODES_SQL),
            workflow_map_progress=render(WORKFLOW_MAP_PROGRESS_SQL),
            workflow_map_progress_sources=render(WORKFLOW_MAP_PROGRESS_SOURCES_SQL),
            workflow_root_maintain=render(WORKFLOW_ROOT_MAINTAIN_SQL),
            workflow_root_maintain_one=render(WORKFLOW_ROOT_MAINTAIN_ONE_SQL),
            run_reservation_live_work=render(RUN_RESERVATION_LIVE_WORK_SQL),
            run_reservation_root_lock=render(RUN_RESERVATION_ROOT_LOCK_SQL),
            run_reservation_acquire_bucket=render(RUN_RESERVATION_ACQUIRE_BUCKET_SQL),
            run_reservation_lock_steal_candidate=render(RUN_RESERVATION_LOCK_STEAL_CANDIDATE_SQL),
            run_reservation_claim_locked_slot=render(RUN_RESERVATION_CLAIM_LOCKED_SLOT_SQL),
            run_reservation_slot_count=render(RUN_RESERVATION_SLOT_COUNT_SQL),
            run_reservation_ancestor_deadlock=render(RUN_RESERVATION_ANCESTOR_DEADLOCK_SQL),
            release_dead_run_slots_lock=render(RELEASE_DEAD_RUN_SLOTS_LOCK_SQL),
            reclaim_dead_run_slots_lock=render(RECLAIM_DEAD_RUN_SLOTS_LOCK_SQL),
            reclaim_locked_dead_run_slots=render(RECLAIM_LOCKED_DEAD_RUN_SLOTS_SQL),
            run_reservation_backlog=render(RUN_RESERVATION_BACKLOG_SQL),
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
            prefer_sql=prefer_sql,
        )
