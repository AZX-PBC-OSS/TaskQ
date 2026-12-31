"""Pre-rendered SQL template bundle for PostgresBackend.

Schema identifier is baked into pre-rendered SQL strings at render time.
All user-supplied values use asyncpg ``$N`` positional parameter binding ,
no f-string interpolation of user data.

The schema identifier is validated against ``_IDENT_RE`` before formatting
(asyncpg cannot bind identifiers, so the schema is interpolated as a
validated string constant).
"""

from dataclasses import dataclass, fields, replace
from typing import Final

from taskq.backend._dispatch_sql import (
    DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL,
    DISPATCH_CLAIMABLE_PROBE_SQL,
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_CURSOR_SQL,
    DISPATCH_STRICT_FIFO_SQL,
)
from taskq.backend._pg_capabilities import (
    VersionSource,
    conn_supports_on_conflict_do_select,
)
from taskq.backend._sql import (
    CANCEL_ESCALATION_WAIT_SQL,
    INSERT_EVENT_RETURNING_ID_SQL,
    INSERT_EVENT_SQL,
    POLL_CANCEL_FLAGS_SQL,
    WAKE_NOTIFY_SQL,
    strip_sql_comments,
)
from taskq.backend._sql_fragments import (
    ADMIN_SNOOZE_EVENT_REASON,
    ATTEMPT_REFUND_SQL,
    CALLER_EMIT_HOLD_ROW_SQL,
    DEADLINE_EXCEEDED_MESSAGE,
    DEADLINE_RETRY_EXCEEDED_MESSAGE,
    JOB_FENCE_BOUND_SQL,
    JOB_FENCE_SQL,
    LEASE_CLEAR_SQL,
    MIN_DEFERRAL_INTERVAL_SQL,
    PROGRESS_MERGE_SQL,
    WORKFLOW_CANCEL_EXCLUDED_ROW_SQL,
    WORKFLOW_NODE_ROW_SQL,
    WORKFLOW_RETRY_EXCLUDED_ROW_SQL,
    effective_routing_queue_sql,
    row_routed_queue_sql,
)
from taskq.backend.statemachine import ACTIVE_STATUSES
from taskq.constants import (
    ADMIN_SNOOZE_MAX_SECONDS,
    BUDGET_EXHAUSTED_MESSAGE,
    CANCEL_ORIGIN_ABANDONED,
    CANCEL_ORIGIN_COOPERATIVE,
    CANCEL_ORIGIN_FORCED,
    CANCEL_ORIGIN_PENDING,
    CANCEL_ORIGIN_UNREQUESTED,
    ERROR_CLASS_DEADLINE_EXCEEDED,
    ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED,
    ROOT_JOB_ID_METADATA_KEY,
    require_schema,
)

__all__ = ["SqlTemplates", "render"]

#: The operator snooze window's upper bound, pre-rendered for the one
#: statement that guards it. Derived from the Python constant so the SQL and
#: both backends bound the same window.
_ADMIN_SNOOZE_MAX_INTERVAL_SQL: Final[str] = f"interval '{ADMIN_SNOOZE_MAX_SECONDS} seconds'"

# COPY FROM column list, schema-independent, constant across all backends.
COPY_FROM_COLUMNS: Final[tuple[str, ...]] = (
    "id",
    "actor",
    "queue",
    "identity_key",
    "fairness_key",
    "payload",
    "payload_schema_ver",
    "status",
    "priority",
    "attempt",
    "max_attempts",
    "retry_kind",
    "schedule_to_close",
    "start_to_close",
    "heartbeat_timeout",
    "created_at",
    "scheduled_at",
    "started_at",
    "finished_at",
    "last_heartbeat_at",
    "locked_by_worker",
    "lock_expires_at",
    "cancel_requested_at",
    "cancel_phase",
    "error_class",
    "error_message",
    "error_traceback",
    "progress_state",
    "progress_seq",
    "result",
    "result_size_bytes",
    "result_expires_at",
    "idempotency_scope",
    "idempotency_key",
    "trace_id",
    "span_id",
    "metadata",
    "tags",
    "snooze_count",
    "rate_limit_blocked_count",
    "interrupt_count",
    "claim_epoch",
    "retry_base_seconds",
    "retry_cap_seconds",
    "retry_backoff",
    "retry_jitter",
    "assignment_routed",
    "deps_pending",
    "map_index",
    "step_key",
    "code_version",
    # 01.00.27 (the loop-budget round) / 01.00.31 (its archive mirror):
    # the loop node's budget state. The same mirror parity as the block
    # above — the archive sweep cannot archive a column it doesn't name.
    "budget_deadline",
    "budget_paused",
    "budget_remaining_ms",
    # 01.00.38: nullable worker-execution requirement, mirrored by archive.
    # Vanilla COPY never stamps it; workflow inserts name it explicitly.
    "required_worker_schema",
    # 01.00.41: nullable run incarnation, preserved by archive; legacy COPY NULL.
    "run_epoch",
    # the archive-mirror columns, THE MERGED LINES' ONE parent_id (the workflow
    # edge's wiring parent AND the fan-out ledger — the same nullable column,
    # two writers: the engine's node inserts stamp the wiring parent, the
    # enqueue contextvar stamps the fan-out parent; plain column, no FK — see
    # 01.00.23_01_pre_jobs_parent_id.sql). The archive sweep's INSERT names
    # every column explicitly (the positional `SELECT j.*` doctrine died with
    # 01.00.03), so the mirror parity the pin enforces
    # (test_copy_from_columns_match_jobs_table_exactly) needs them here; the
    # workflow-aware pruner defines their retention. THE TRAILING LAW
    # (93b255ff's restoration, carried): parent_id is the LIST'S LAST member —
    # the record builder writes it last (the ARITY pin's coherence), the pin
    # test_copy_from_columns_carries_parent_id holds the position.
    # queue_override (01.00.61_01) sits immediately before parent_id so the
    # archive mirror carries the durable routing target and parent_id stays
    # the trailing column.
    "queue_override",
    "parent_id",
)

# Column list for the enqueue COPY path only.  Every omitted column is
# either stamped/decided by the post-COPY fixup UPDATE
# (enqueue_batch_fast_fixup) from the server clock, never the caller's
# Python clock, or carries a DDL default the COPY lets apply
# (created_at/scheduled_at now(), NULL schedule_to_close /
# result_expires_at, the zero-defaulted denial counters, and
# claim_epoch, which only the dispatch claim ever assigns, an enqueued
# row is born at epoch 0).  ``status`` is not omitted: the
# COPY writes COPY_ENQUEUE_STATUS explicitly so the INSERT trigger never
# fires for a row whose runnability the fixup has not yet decided (see
# enqueue_batch_fast_fixup).  COPY_FROM_COLUMNS stays intact: it is
# shared by the archive CTE column lists in worker/_leader_shared.py.
_COPY_ENQUEUE_OMITTED: Final[frozenset[str]] = frozenset(
    {
        "created_at",
        "scheduled_at",
        "schedule_to_close",
        "result_expires_at",
        "snooze_count",
        "rate_limit_blocked_count",
        "interrupt_count",
        "claim_epoch",
        # The workflow columns (01.00.24): vanilla enqueues never set them
        # (the DDL defaults apply -- deps_pending default 0, the rest NULL);
        # the workflow-row INSERT path is the engine's own statements.
        # parent_id is not omitted: the fan-out ledger's trailing
        # member rides the COPY (the enqueue contextvar stamps it; the
        # merge's one parent_id — two writers, one column).
        "deps_pending",
        "map_index",
        "step_key",
        "code_version",
        # The loop-budget trio (01.00.27/01.00.31): vanilla enqueues never
        # set them either (the DDL defaults: NULL / False / NULL; only the
        # loop driver's init statement writes them).
        "budget_deadline",
        "budget_paused",
        "budget_remaining_ms",
        # 01.00.38: only guarded workflow producers stamp this; vanilla COPY
        # leaves the nullable column at NULL.
        "required_worker_schema",
    }
)
_ACTIVE_STATUS_SQL_LIST: Final[str] = ", ".join(f"'{status}'" for status in sorted(ACTIVE_STATUSES))
"""The state machine's non-terminal statuses as a SQL ``IN`` list.

Derived from :data:`taskq.backend.statemachine.ACTIVE_STATUSES` rather than
spelled out so a status added to the state machine cannot leave these
predicates behind: the in-memory twin of ``has_active_descendants`` reads the
same Python set, and a divergence would report a still-live tree as at rest.
The partial index ``jobs_active_root_descendants_idx`` necessarily spells the
set as a literal (a shipped migration is immutable); a new status would make
the planner stop proving that predicate, so it needs a follow-up migration.
"""

COPY_ENQUEUE_COLUMNS: Final[tuple[str, ...]] = tuple(
    c for c in COPY_FROM_COLUMNS if c not in _COPY_ENQUEUE_OMITTED
)

# The status every COPY row lands with. The fixup UPDATE decides each
# row's real status from the server clock afterwards, inside the same
# transaction; landing as 'scheduled' (never dispatchable, never woken)
# keeps tr_notify_job_insert, when (new.status = 'pending'), INSERT only
# , from waking the fleet for rows the fixup then defers, the invariant
# migration 01.00.14_01 documents. The wake for the rows the fixup makes
# runnable is the fixup's own: one pg_notify per distinct queue it
# flipped to pending, issued only when it made any row runnable.
COPY_ENQUEUE_STATUS: Final[str] = "scheduled"

# The fragments below (deadline messages, terminal-write fence, attempt
# refund, deferral floor) are single-sourced in taskq/backend/_sql_fragments.py,
# the driver-free module the in-memory twins read; this bundle interpolates
# them by name so the rendered statements and the twins cannot drift.


@dataclass(frozen=True, slots=True)
class SqlTemplates:
    """Pre-rendered SQL strings for PostgresBackend, schema baked in at render time."""

    # ── Terminal-write UPDATE statements ───────────────────────────
    mark_succeeded: str
    mark_failed: str
    mark_retry: str
    mark_cancelled: str
    mark_abandoned: str
    mark_snoozed: str
    mark_retry_after_consume_true: str
    mark_retry_after_consume_false: str
    mark_interrupted: str

    # ── Shared INSERT templates ────────────────────────────────────
    insert_attempt_explicit: str
    insert_event: str
    insert_event_returning_id: str

    # ── Owner check ────────────────────────────────────────────────
    select_owner: str

    # ── Cancel-path UPDATE statements ──────────────────────────────
    cancel_pending_scheduled: str
    cancel_running: str
    cancel_request: str
    cancel_escalation: str

    # ── Enqueue SQL templates ──────────────────────────────────────
    enqueue: str
    #: The PG 19 render of the same get-or-create INSERT (an unlocked
    #: ``ON CONFLICT ... DO SELECT``), which answers a fresh insert and a
    #: conflicting one in one round trip with no heap update. Never submitted
    #: to a server below PG 19 - see :meth:`SqlTemplates.uses_on_conflict_do_select`.
    enqueue_do_select: str
    enqueue_unique_for_preflight: str
    singleton_preflight: str
    enqueue_max_pending_count: str
    enqueue_select_by_key: str
    wake_notify: str
    enqueue_batch: str
    enqueue_batch_do_select: str
    enqueue_batch_fetch_existing: str
    enqueue_batch_fetch_singleton_blockers: str
    enqueue_batch_fast_fixup: str

    # ── Read SQL templates ─────────────────────────────────────────
    get_job: str
    get_archived_job: str
    get_attempts: str
    get_archived_attempts: str
    poll_cancel_flags: str

    # ── Dispatch SQL templates ─────────────────────────────────────
    dispatch_strict_fifo: str
    dispatch_round_robin: str
    dispatch_claimable_probe: str
    # The claim cursor's renders: the strict-FIFO claim and the
    # claimable probe with the id lower bound ($6 / $2 respectively) the
    # worker's per-queue high-water mark binds. See
    # backend/_claim_cursor.py; round-robin has no cursor render (the
    # documented exemption).
    dispatch_strict_fifo_cursor: str
    dispatch_claimable_probe_cursor: str

    # ── Static read SQL ────────────────────────────────────────────
    get_events: str
    poll_reclaim_events: str
    # The general lifecycle-event cursor: the page scan without the jobs
    # join (kinds/job_ids-only and unfiltered reads) and with it (the
    # actors/queues filters, joined on the bounded page only).
    poll_job_events: str
    poll_job_events_with_actor_queue_filter: str
    # The startup watermark: the newest id older than the visibility
    # margin ($1) and below the lowest still-held-back row, or the prune
    # horizon when retention emptied the table or the margin covers every
    # stored row. One statement is one snapshot, so a concurrent sweep
    # cannot land between the two reads.
    # GREATEST ignores NULLs, so a schema with events but (impossibly) no
    # prune-state row still answers its eligible max id; the outer
    # COALESCE answers 0 when both are absent.
    latest_event_id: str
    check_reclaim_visibility_risk: str
    event_prune_watermark: str
    count_pending_jobs: str
    count_active_jobs: str
    count_pending_jobs_by_queue: str
    count_pending_children_by_queue: str
    # The root-tree liveness read (Backend.has_active_descendants): one
    # existence row, so LIMIT 1 stops at the first live descendant the
    # root-lineage partial index yields. Terminal rows never satisfy the
    # status filter and jobs_archive is never read.
    has_active_descendants: str
    list_actor_max_pending: str
    list_actor_queues: str
    list_actor_snapshots: str
    # The bounded live-queue operational read (Backend.queue_summary).
    # Two statements inside one REPEATABLE READ READ ONLY transaction: the
    # snapshot-start clock and due-age/expired-lease scalars first, followed by
    # a single per-queue live-status aggregation that returns both the fleet
    # totals row and the paused-first bounded queue page. No statement can
    # reach a terminal jobs row.
    queue_summary_scalars: str
    queue_summary_queues: str
    # The bounded worker-fleet operational read (Backend.list_workers). Two
    # statements inside one REPEATABLE READ READ ONLY transaction: the fleet
    # scalars at one statement_timestamp(), and the freshest-first worker page
    # classified against that same instant ($1). No statement can reach a
    # terminal jobs row or a job_attempts row.
    list_workers_fleet: str
    list_workers_page: str

    # ── Admin operations ───────────────────────────────────────────
    retry_job: str
    # The cold diagnostic the retry's empty result runs: it classifies the row
    # the guarded UPDATE refused, so the backend can raise the workflow
    # refusal instead of the indistinguishable ``False``. Never on the happy
    # path (the retry stays one statement plus one wake notify).
    retry_refusal_diagnostic: str
    # The operator snooze: one statement classifies the locked row, updates it
    # when eligible, and appends the ``admin_snooze`` state_change event, so
    # the refusal, the reschedule and its event can never disagree.
    snooze_job: str

    # ── COPY FROM column lists ─────────────────────────────────────
    copy_enqueue_columns: tuple[str, ...]
    supports_on_conflict_do_select: bool = False

    def uses_on_conflict_do_select(self, conn: VersionSource | None = None) -> bool:
        """Return whether to issue the PG 19 ``ON CONFLICT DO SELECT`` render.

        The bundle's answer carries both the deployment topology and the worker
        pool's probed floor. A pooler-facing bundle therefore stays on the floor
        even when the pooler's startup metadata claims PG 19. On a direct PG 19
        pool, a caller-supplied connection still has to prove PG 19 itself: a
        cron or embedder connection may reach an older endpoint during a rolling
        upgrade, and the worker pool's answer does not describe that connection.
        """
        if not self.supports_on_conflict_do_select:
            return False
        return conn is None or conn_supports_on_conflict_do_select(conn)


def _strip_rendered_comments(templates: SqlTemplates) -> SqlTemplates:
    """Render-time comment strip: comments stay in source, not on the wire.

    Every rendered statement is sent to the server on each execution it is
    not served from the prepared-statement cache, and a statement's comment
    block is dead payload there. The strip runs after every placeholder is
    interpolated (so it also covers the dispatch and sweep constants the
    bundle embeds); literals are preserved by
    :func:`taskq.backend._sql.strip_sql_comments`.
    """
    stripped = {
        field.name: strip_sql_comments(getattr(templates, field.name))
        for field in fields(templates)
        if isinstance(getattr(templates, field.name), str)
    }
    return replace(templates, **stripped)


def _enqueue_insert_sql(s: str, on_conflict: str) -> str:
    """The single-row get-or-create INSERT core, with *on_conflict* appended.

    schedule_to_close is single-domain server-side on this arm: the interval
    form anchors to clock_timestamp() (matching the previous
    enqueue_with_interval behaviour), and a raw absolute datetime (the
    deprecated caller-domain form) only applies when the interval is NULL,
    clock_timestamp() + NULL::interval is NULL, so COALESCE falls through to
    $22.  $22 is a new trailing slot (bound after $21::text[]): $12 is
    start_to_close and must not be displaced.
    """
    return f"""\
INSERT INTO "{s}".jobs
(id, actor, queue, identity_key, fairness_key,
 payload, payload_schema_ver, status, priority,
 max_attempts, retry_kind,
 schedule_to_close, start_to_close, heartbeat_timeout,
 scheduled_at,
 idempotency_scope, idempotency_key, trace_id, span_id, metadata, result_expires_at, tags,
 retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter,
 queue_override, parent_id)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, CASE WHEN COALESCE($14, clock_timestamp()) > clock_timestamp() THEN 'scheduled'::"{s}".job_status ELSE 'pending'::"{s}".job_status END, $8, $9, $10, COALESCE(clock_timestamp() + $11::interval, $22), $12, $13, COALESCE($14, clock_timestamp()), $15, $16, $17, $18, $19::jsonb, clock_timestamp() + $20::interval, $21::text[], $23, $24, $25, $26, $27, $28)
{on_conflict}"""


def _enqueue_batch_insert_sql(s: str, on_conflict: str) -> str:
    """The multi-row get-or-create INSERT core, with *on_conflict* appended.

    One statement per batch (the parallel arrays ride ``unnest``), and the
    same server-side scheduling, clock and tag-decoding rules as the
    single-row core above.
    """
    return f"""\
INSERT INTO "{s}".jobs (
    id, actor, queue, identity_key, fairness_key,
    payload, payload_schema_ver,
    status, priority, attempt, max_attempts, retry_kind,
    schedule_to_close, start_to_close, heartbeat_timeout,
    scheduled_at, metadata, idempotency_scope, idempotency_key, trace_id, span_id,
    result_expires_at, tags,
    retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter,
    queue_override, parent_id
)
SELECT
    t.id,
    t.actor,
    t.queue,
    t.identity_key,
    t.fairness_key,
    t.payload,
    t.payload_schema_ver,
    CASE WHEN COALESCE(t.scheduled_at, clock_timestamp()) > clock_timestamp() THEN 'scheduled'::"{s}".job_status ELSE 'pending'::"{s}".job_status END,
    t.priority,
    0,
    t.max_attempts,
    t.retry_kind,
    -- Same single-domain shape as the single-row enqueue template: the
    -- interval form anchors to clock_timestamp(); a raw absolute datetime
    -- (deprecated caller-domain form) applies only when the interval is
    -- NULL (clock_timestamp() + NULL::interval is NULL).
    COALESCE(clock_timestamp() + t.stc_interval, t.stc_raw),
    t.start_to_close,
    t.heartbeat_timeout,
    -- Immediate rows are stamped with the STATEMENT-time clock, matching
    -- the single-row enqueue template and the COPY fixup, not now(),
    -- which on the caller-supplied-connection path is the caller's
    -- transaction start.
    COALESCE(t.scheduled_at, clock_timestamp()),
    t.metadata,
    t.idempotency_scope,
    t.idempotency_key,
    t.trace_id,
    t.span_id,
    -- result_expires_at is anchored to the server clock (the TTL sweep
    -- compares clock_timestamp() server-side); NULL ttl → NULL (PG:
    -- clock_timestamp() + NULL::interval is NULL).
    clock_timestamp() + t.result_ttl,
    -- Pg text[][] does not support jagged arrays (empty sub-array () has different
    -- dimensionality from ('a','b')).  We pass tags via jsonb[] transit ($21::jsonb[])
    -- and unpack each element into text[] with jsonb_array_elements_text(…)::text[].
    (SELECT COALESCE(array_agg(elem::text), '{{}}'::text[]) FROM jsonb_array_elements_text(t.tags_jsonb) AS elem),
    t.retry_base,
    t.retry_cap,
    t.retry_backoff,
    t.retry_jitter,
    t.queue_override,
    t.parent_id
FROM unnest(
    $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[],
    $6::jsonb[], $7::int[],
    $8::int[], $9::int[], $10::text[],
    $11::interval[], $12::interval[], $13::interval[],
    $14::timestamptz[], $15::jsonb[], $16::text[], $17::text[], $18::text[], $19::text[],
    $20::interval[], $21::jsonb[], $22::timestamptz[],
    $23::float[], $24::float[], $25::text[], $26::float[],
    $27::text[], $28::uuid[]
) AS t(id, actor, queue, identity_key, fairness_key,
    payload, payload_schema_ver,
    priority, max_attempts, retry_kind,
    stc_interval, start_to_close, heartbeat_timeout,
    scheduled_at, metadata, idempotency_scope, idempotency_key, trace_id, span_id,
    result_ttl, tags_jsonb, stc_raw,
    retry_base, retry_cap, retry_backoff, retry_jitter, queue_override, parent_id)
{on_conflict}"""


def _poll_job_events_sql(s: str, *, resolve_job_attributes: bool) -> str:
    """The forward ``job_events`` page scan, with or without the owning-job join.

    One builder rather than two literals: the ``event_page`` CTE carries the
    trailing watermark and the held-back ceiling (see
    ``poll_reclaim_events``' banner for the co-monotonic ``id``/
    ``occurred_at`` argument and the NTP step-back case they answer), and a
    copy per statement is a place for the two to drift apart.

    The ``raw_page`` CTE bounds the primary-key scan BEFORE the visibility
    ceiling or any caller filter runs. The ceiling then searches only that
    bounded page for its first held-back row: probing the whole remaining log
    for a fresh row would make every page of an old backlog quadratic work.
    ``next_cursor`` advances by the visible raw scan rather than by the
    matched rows, so a sparse filter drains instead of re-reading the same
    page forever, and ``has_more`` reports that this scan filled ``limit``.
    The ``scan`` CTE is the always-one-row carrier for those two values; the
    outer ``LEFT JOIN`` keeps that row when the filters match nothing.

    *resolve_job_attributes* adds the ``jobs`` join that ``actors``/
    ``queues`` filters need. It is confined to the bounded ``event_page``
    CTE, so an unfiltered page (or a ``kinds``/``job_ids``-only one) never
    reads ``jobs``: the join pays an index probe per admitted row, not a
    scan.
    """
    job_join = f'JOIN "{s}".jobs j ON j.id = w.job_id' if resolve_job_attributes else ""
    job_filters = (
        """
      AND ($6::text[] IS NULL OR j.actor = ANY($6::text[]))
      AND ($7::text[] IS NULL OR j.queue = ANY($7::text[]))"""
        if resolve_job_attributes
        else ""
    )
    return f"""\
WITH raw_page AS (
    SELECT id, job_id, occurred_at, kind, detail
    FROM "{s}".job_events
    WHERE id > $1
    ORDER BY id
    LIMIT $2
),
event_page AS (
    SELECT id, job_id, occurred_at, kind, detail
    FROM raw_page
    WHERE occurred_at < clock_timestamp() - $3::interval
      AND id < COALESCE((
            SELECT min(held.id)
            FROM raw_page held
            WHERE held.occurred_at >= clock_timestamp() - $3::interval
          ), 9223372036854775807::bigint)
),
matched AS (
    SELECT w.id, w.job_id, w.occurred_at, w.kind, w.detail
    FROM event_page w
    {job_join}
    WHERE ($4::text[] IS NULL OR w.kind = ANY($4::text[]))
      AND ($5::uuid[] IS NULL OR w.job_id = ANY($5::uuid[])){job_filters}
),
scan AS (
    SELECT COALESCE(max(id), $1) AS next_cursor,
           count(*) >= $2 AS has_more
    FROM event_page
)
SELECT m.id AS event_id, m.job_id, m.occurred_at, m.kind, m.detail,
       s.next_cursor, s.has_more
FROM scan s
LEFT JOIN matched m ON TRUE
ORDER BY m.id"""


def render(schema: str) -> SqlTemplates:
    """Render all SQL templates for *schema*.

    Validates *schema* against the canonical identifier regex before
    formatting.
    """
    require_schema(schema)

    s = schema
    live_queue = effective_routing_queue_sql("j", "ac")

    # ── The get-or-create conflict clauses ─────────────────────────────
    # One core INSERT per shape below, two conflict clauses. On PG 18 the
    # only way to learn that a conflict fired is to ask again (DO NOTHING
    # returns no row), so that clause projects the table's own columns and the
    # caller reads the holder back. On PG 19 an unlocked ``DO SELECT`` returns
    # the stored row itself and reports which arm served it, so one statement
    # and one decode cover both the fresh and the conflicting case.
    #
    # The arbiter is the exact partial unique index, predicate included: a
    # bare column list would not infer the partial index and the statement
    # would fail to plan.
    #
    # NO locking clause ever joins DO SELECT (no FOR UPDATE / FOR SHARE / FOR
    # KEY SHARE / FOR NO KEY UPDATE): in PostgreSQL 19 any of them raises
    # ``cardinality_violation`` on an in-batch duplicate, adds a tuple-lock
    # heap write to a statement whose point is writing nothing, requires
    # UPDATE privilege, and blocks on running workers' row locks.
    enqueue_conflict_floor = """\
ON CONFLICT (idempotency_scope, idempotency_key) WHERE idempotency_key IS NOT NULL
DO NOTHING
RETURNING *"""
    enqueue_conflict_do_select = """\
ON CONFLICT (idempotency_scope, idempotency_key) WHERE idempotency_key IS NOT NULL
DO SELECT
RETURNING (OLD.id IS NOT NULL) AS existed, NEW.*"""

    return _strip_rendered_comments(
        SqlTemplates(
            # ── Terminal-write statements ──────────────────────────────
            # Every mark_* statement below is one self-contained
            # data-modifying-CTE statement: the fenced jobs UPDATE, the
            # job_attempts INSERT, and the job_events INSERT are
            # fused into a single statement where three awaited round trips
            # inside one transaction would otherwise run
            # (see _terminal.py's module
            # docstring for the measured rationale and the preserved
            # invariants).  The fencing predicate, the clock_timestamp()
            # time base, the holder-CTE worker_id resolution, the per-arm
            # outcome_branch arbitration, and the $N parameter positions are
            # exactly the contracts the three-statement versions had, only
            # the round trips collapsed.
            #
            # All terminal writes use clock_timestamp(), not now(), for
            # every timestamp computed in the set clause. now() is frozen at
            # transaction start; clock_timestamp() is the wall-clock time the
            # statement executes. In the loop-scope transactional path
            # (mark_succeeded_with_conn, and any future _with_conn variant)
            # now() would be the actor's start, not completion, the same
            # bug class as queue-time expiry pinning. Even terminal writes
            # that currently only run through the pool's own short
            # transaction (where now() ≈ clock_timestamp()) use
            # clock_timestamp() for consistency: a future _with_conn variant
            # would inherit the correct time base without a migration.
            #
            # result_expires_at resolution, first non-NULL wins: the stored
            # (operator-owned) result_ttl applied at completion; then the
            # caller-supplied fallback ($7, the @actor literal the SQL cannot
            # see, also applied at completion, so a long-queued job does not
            # complete already expired); then the enqueue-time value.
            #
            # attempt-epoch fencing: every worker-fenced terminal template
            # carries one conjunct deeper than the worker fence ,
            # ``attempt = $k`` (here and in mark_failed / mark_cancelled;
            # ``j.attempt = (SELECT attempt FROM params)`` in the multi-arm
            # arbiters). The worker fence alone cannot distinguish attempt
            # N's stale handler from attempt N+1's live one on the same
            # worker after a stall → sweep reclaim → same-worker redispatch:
            # the stale handler's write matches (id, running, worker) and
            # falsely terminalises the redispatched attempt. Fence the
            # redispatched attempt with an attempt-identity epoch on every
            # terminal write so a stale attempt's terminal write cannot land
            # on the row it no longer owns. The epoch is the handler's
            # dispatch-time job-row attempt snapshot, threaded from every
            # call site; a mismatched epoch, a stale handler, or a caller
            # that cannot present one ($k is NULL never satisfies the
            # equality), makes the UPDATE match no row and the write no-ops
            # through the same machinery as the worker fence (rowcount 0 →
            # None / False / WorkerOwnershipMismatch / "noop", no publish).
            #
            # claim-epoch fencing: every fenced template carries one conjunct
            # deeper still, ``claim_epoch = $m``, the writer's own claim view
            # (JobRow.claim_epoch, threaded beside attempt from every call
            # site). Attempt saturates at the smallint ceiling (the claim's
            # least clamp, _dispatch_sql.py); the epoch does not, so a stale
            # handler and the live one can never share a fence. NULL never
            # satisfies the equality, the same cannot-prove-it doctrine the
            # attempt conjunct applies. See 01.00.18_02_pre_claim_epoch.sql
            # for the invariant.
            #
            # duration_ms is computed in the statement from the same
            # database-written timestamp pair Python would otherwise receive
            # and multiply back, but server-side, with exact numeric arithmetic
            # instead of Python's float path: values can differ from Python's
            # float computation by 1ms on exactly-whole-millisecond
            # boundaries (where the float product drifted just below the
            # integer), and the server-side values are the strictly more
            # accurate ones.  trunc() keeps the same
            # truncation-toward-zero Python's int() had (a bare ::int cast
            # rounds to nearest, a silent off-by-one against every
            # historically stored value), and NULL operands propagate to
            # NULL exactly like compute_duration_ms's None return.
            mark_succeeded=f"""\
WITH upd AS (
    UPDATE "{s}".jobs
    SET status = 'succeeded',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        result = $3::jsonb,
        result_size_bytes = $4,
        result_expires_at = COALESCE(
            (SELECT clock_timestamp() + result_ttl * interval '1 second' FROM "{s}".actor_config WHERE actor = "{s}".jobs.actor),
            clock_timestamp() + $7::interval,
            result_expires_at
        ),
        progress_seq = GREATEST(progress_seq, $5),
        progress_state = CASE WHEN $6::jsonb IS NOT NULL THEN COALESCE(progress_state, '{{}}'::jsonb) || $6::jsonb ELSE progress_state END
    WHERE {JOB_FENCE_BOUND_SQL.format(attempt_bind=8, epoch_bind=9)}
    RETURNING *
), holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
), att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT upd.id, upd.attempt, upd.started_at, clock_timestamp(), 'succeeded',
           NULL, NULL, NULL,
           trunc(EXTRACT(EPOCH FROM (upd.finished_at - upd.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time: this arm does not reschedule, so
           -- scheduled_at still carries the value the claim took the row
           -- against (see 01.00.20_04_pre_attempt_due_at.sql).
           upd.scheduled_at
    FROM upd
    -- A claim-clamped attempt number repeats at the smallint ceiling
    -- (dispatch saturates its increment there): keep the first record of
    -- the number, never roll the terminal transition back on a PK
    -- collision (the deadline sweep's insert carries the same doctrine).
    ON CONFLICT (job_id, attempt) DO NOTHING
), evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT upd.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'succeeded',
                              'worker_id', $2::text)
    FROM upd
)
-- The full row the write produced: the state-change log's attempt field and
-- the terminal row a lifecycle hook receives both come off this one result,
-- captured by the statement itself (a separate read-back could observe a row
-- an operator retry_job replay already replaced).
SELECT * FROM upd""",
            mark_failed=f"""\
WITH upd AS (
    UPDATE "{s}".jobs
    SET status = 'failed',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        error_class = $3,
        error_message = $4,
        error_traceback = $5,
        progress_seq = GREATEST(progress_seq, $6),
        progress_state = CASE WHEN $7::jsonb IS NOT NULL THEN COALESCE(progress_state, '{{}}'::jsonb) || $7::jsonb ELSE progress_state END
    WHERE {JOB_FENCE_BOUND_SQL.format(attempt_bind=8, epoch_bind=9)}
    RETURNING *
), holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
), att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT upd.id, upd.attempt, upd.started_at, clock_timestamp(), 'failed',
           $3, $4, $5,
           trunc(EXTRACT(EPOCH FROM (upd.finished_at - upd.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           upd.scheduled_at
    FROM upd
    -- A claim-clamped attempt number repeats at the smallint ceiling
    -- (dispatch saturates its increment there): keep the first record of
    -- the number, never roll the terminal transition back on a PK
    -- collision (the deadline sweep's insert carries the same doctrine).
    ON CONFLICT (job_id, attempt) DO NOTHING
), evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT upd.id, clock_timestamp(), 'state_change',
           jsonb_strip_nulls(jsonb_build_object('from_state', 'running', 'to_state', 'failed',
                                                'error_class', $3::text,
                                                'worker_id', $2::text))
    FROM upd
)
SELECT * FROM upd""",
            # mark_retry is a two-CTE single-arbiter statement, structurally
            # mirroring mark_snoozed / mark_retry_after: the delay ($3::interval,
            # floored at MIN_DEFERRAL_INTERVAL via the params CTE's GREATEST ,
            # see mark_snoozed's params comment for the monopolisation hazard
            # an unfloored requeue arm is: a failure-retry decision must never
            # requeue below the deferral floor, the same bound the deferral
            # arms and the in-memory twin's _mark_failed_or_retry apply) is
            # applied by the SERVER clock (scheduled_at = clock_timestamp() +
            # effective_delay; the status derives from the effective delay
            # alone), and the schedule_to_close deadline is arbitrated in the
            # same statement, clock_timestamp() + effective_delay <=
            # schedule_to_close retries; past it, the deadline_failed CTE
            # lands 'failed' with error_class='DeadlineExceeded'.  The caller
            # never passes a Python-domain timestamp (a skewed caller could
            # otherwise void the backoff or kill a live job).
            #
            # Every arm that hands the job back for another dispatch (this
            # template's `retried` CTE, and the `snoozed` CTEs of mark_snoozed /
            # mark_retry_after_consume_*) also RESETS cancel_phase and
            # cancel_requested_at, byte-for-byte as _sweeps.py's _SWEEP_1_SQL and
            # heartbeat.py's _ISOLATE_JOBS_SQL_TEMPLATE do on their retry arm.
            # Retries reuse the SAME job row, so a cancel that escalated to
            # phase 2 in the same instant the actor raised a retryable exception
            # would otherwise be inherited by the next attempt: the cancel
            # controller's PG-observation fast-advance sees db_phase=FORCED,
            # jumps the local phase straight to FORCED without ever calling
            # task.cancel(), and the attempt becomes uncancellable.  The
            # TERMINAL arms deliberately keep the cancel columns, they are the
            # audit trail of why the job ended, and mark_abandoned's
            # `cancel_phase = 2` guard reads them.
            #
            # stated once here; the arm comments below only point back. both arms
            # carry `cancel_phase = 0` because both reset or overwrite state a
            # cancel in flight owns - the retried arm resets the cancel columns,
            # the deadline_failed arm stamps the DeadlineExceeded marker whose
            # hooks must not fire on a cancel in flight (the three deferral
            # templates route this exact shape to a deadline_cancelled arm; a retry
            # has no cancelled row of its own to write). A phase-carrying row
            # therefore matches no arm: the write no-ops, the caller's
            # WorkerOwnershipMismatch reads back as the handler's no-op, and the
            # row stays 'running' carrying its phase for the cancel ladder to
            # terminalise - the same routing every fenced-out deferral takes.
            # Both arms also carry the workflow NODE's metadata cancel-carrier
            # conjunct (see the mark_snoozed carrier comment): the rolling
            # deploy's legacy shape stamps the mark on the metadata page alone
            # (the column still 0), and laundering it strands the node outside
            # both recovery owners exactly as a column-carried phase would. On
            # a clean row both conjuncts are trivially true and the retry
            # semantics are unchanged. Two consequences of that no-op routing, stated once: -
            # Evidence: the fenced-out retryable failure is recorded nowhere on the
            # row - no job_attempts insert, no error_class stamp - the same gap the
            # sibling deferral fences' noop carries. While fenced, the failure
            # evidence lives only in the worker's logs; the cancel ladder's
            # terminal write is the row's only record of why it ended. - Liveness:
            # a fenced-out row past its schedule_to_close survives 'running' past
            # its deadline. Correctness depends on the cancel ladder
            # (POLL_CANCEL_FLAGS_SQL selects status='running' rows by
            # locked_by_worker) firing while the worker renews the lease; if the
            # worker dies first, the crash-reclaim sweep's cancel branch
            # terminalises the row instead.
            mark_retry=f"""\
WITH params AS (
    SELECT $1::uuid AS job_id,
           $2::uuid AS worker_id,
           -- The failure-retry floor, the same bound the deferral arms
           -- pin (mark_snoozed's params comment): a sub-floor requeue
           -- delay parks the job at the head of the dispatch order and
           -- cycles a worker slot at claim/run/fail/retry round-trip
           -- rate. effective_delay is the arm's SINGLE delay, status,
           -- scheduled_at and every deadline comparison read it, so the
           -- retried and deadline arms partition exactly.
           GREATEST($3::interval, {MIN_DEFERRAL_INTERVAL_SQL}) AS effective_delay,
           $9::int AS attempt,
           $10::bigint AS claim_epoch
),
retried AS (
    UPDATE "{s}".jobs j
    SET status = CASE WHEN (SELECT effective_delay FROM params) > interval '0' THEN 'scheduled'::"{s}".job_status
                      ELSE 'pending'::"{s}".job_status END,
        scheduled_at = clock_timestamp() + (SELECT effective_delay FROM params),
        finished_at = NULL,
        {LEASE_CLEAR_SQL},
        cancel_phase = 0,
        cancel_requested_at = NULL,
        -- A failure retry returns a claimed row to the pending pool, so
        -- it routes by the actor's current assignment from here on (the
        -- routing contract in taskq/backend/_dispatch_sql.py).
        assignment_routed = true,
        error_class = $4,
        error_message = $5,
        error_traceback = $6,
        progress_seq = GREATEST(j.progress_seq, $7),
        progress_state = CASE WHEN $8::jsonb IS NOT NULL
                              THEN COALESCE(j.progress_state, '{{}}'::jsonb) || $8::jsonb
                              ELSE j.progress_state END
    WHERE j.id = (SELECT job_id FROM params)
{JOB_FENCE_SQL}
      -- The cancel fence (see the mark_retry header comment above):
      -- without it the cancel_phase / cancel_requested_at resets below
      -- launder an operator cancel in flight and the job runs again.
      AND j.cancel_phase = 0
      -- The workflow NODE's pre-column cancel carrier rides the same
      -- fence (see the mark_retry header comment above).
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND (j.schedule_to_close IS NULL
           OR clock_timestamp() + (SELECT effective_delay FROM params) <= j.schedule_to_close)
    -- OLD is the row as the locked UPDATE found it, so OLD.scheduled_at
    -- is the claim-time due time (the value the claim took the row
    -- against) while ``j.*`` above exposes the NEW reschedule. A pre-read
    -- CTE sees only the statement's snapshot, which a concurrent writer
    -- committing against the same row leaves stale under READ COMMITTED.
    RETURNING j.*, 'retried'::text AS outcome_branch, clock_timestamp() AS now_ts,
              OLD.scheduled_at AS due_at
),
deadline_failed AS (
    UPDATE "{s}".jobs j
    SET status = 'failed',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = '{ERROR_CLASS_DEADLINE_EXCEEDED}',
        error_message = '{DEADLINE_RETRY_EXCEEDED_MESSAGE}',
        error_traceback = NULL,
        {LEASE_CLEAR_SQL},
        progress_seq = GREATEST(j.progress_seq, $7),
        progress_state = CASE WHEN $8::jsonb IS NOT NULL
                              THEN COALESCE(j.progress_state, '{{}}'::jsonb) || $8::jsonb
                              ELSE j.progress_state END
    WHERE j.id = (SELECT job_id FROM params)
{JOB_FENCE_SQL}
      -- The cancel fence (see the mark_retry header comment above):
      -- without it the DeadlineExceeded stamp below fires on a cancel
      -- in flight.
      AND j.cancel_phase = 0
      -- The workflow NODE's pre-column cancel carrier rides the same
      -- fence (see the mark_retry header comment above).
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT effective_delay FROM params) > j.schedule_to_close
      AND NOT EXISTS (SELECT 1 FROM retried)
    -- This arm does not reschedule, so OLD.scheduled_at is also the NEW
    -- value; it is projected anyway to keep the two arms' column lists
    -- identical for the UNION at the tail.
    RETURNING j.*, 'deadline_failed'::text AS outcome_branch, clock_timestamp() AS now_ts,
              OLD.scheduled_at AS due_at
),
holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
),
retried_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT r.id, r.attempt, r.started_at, clock_timestamp(), 'failed',
           $4, $5, $6,
           -- The retried arm leaves finished_at NULL (the job lives on),
           -- so the attempt's end is the arm's own now_ts, mirroring the
           -- Python that read rec["now_ts"] off the same RETURNING.
           trunc(EXTRACT(EPOCH FROM (r.now_ts - r.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (the retried arm's OLD.scheduled_at):
           -- this arm reschedules, so r.scheduled_at is already the NEXT
           -- attempt's due time and must not be read. A fenced-out write
           -- matches no row in `retried`, so it writes no attempt row and
           -- no due_at either.
           r.due_at
    FROM retried r
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
retried_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT r.id, clock_timestamp(), 'state_change',
           jsonb_strip_nulls(jsonb_build_object('from_state', 'running', 'to_state', 'scheduled',
                                                'error_class', $4::text,
                                                'worker_id', $2::text))
    FROM retried r
),
deadline_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'failed',
           '{ERROR_CLASS_DEADLINE_EXCEEDED}', '{DEADLINE_RETRY_EXCEEDED_MESSAGE}', NULL,
           -- Terminal arm: duration reads the arm's finished_at, not now_ts.
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (the deadline arm does not
           -- reschedule; see mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_failed d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
deadline_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'failed',
                              'error_class', '{ERROR_CLASS_DEADLINE_EXCEEDED}',
                              'worker_id', $2::text)
    FROM deadline_failed d
)
SELECT * FROM retried UNION ALL SELECT * FROM deadline_failed""",
            # Every terminal cancel path records its origin the way every
            # terminal failure path records its reason: error_class on the
            # row, on the attempt, and in the state_change detail. Three
            # cancelled rows read side by side then say which actor yielded,
            # which had to be taken away, which never ran, and which the
            # worker's runtime cancelled on its own. mark_cancelled splits
            # its marker on the row's evidence: an actor that stopped while
            # still only asked (phase 1, a request on the row) stopped
            # cooperatively; one that had to be interrupted at phase 2 was
            # forced; and a row carrying neither evidence (phase 0, no
            # request) was cancelled by the worker's runtime itself, a
            # sibling crash or an actor self cancel: stamping it
            # cooperatively would forge an operator request that never
            # existed. mark_abandoned and cancel_pending_scheduled stamp
            # their own origins. The set clause owns the choice; the attempt
            # row and event detail read it back off upd so the three writes
            # can never disagree. The phase-0/no-request arm is reachable
            # from two writers, neither of which stamps a request: the
            # consumer's CancelledError handler for a cancellation no
            # controller stamped, and the stub consumer loop's terminal
            # write (worker/run.py's _stub_terminal_write, which cancels
            # without a request by construction). Every request-carrying
            # writer (cancel_running) stamps cancel_requested_at and phase 1
            # together, so ``cancel_requested_at is not NULL`` is exactly the
            # operator-request evidence.
            mark_cancelled=f"""\
WITH upd AS (
    UPDATE "{s}".jobs
    SET status = 'cancelled',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        error_class = CASE WHEN cancel_phase = 2 THEN '{CANCEL_ORIGIN_FORCED}'
                           WHEN cancel_requested_at IS NOT NULL THEN '{CANCEL_ORIGIN_COOPERATIVE}'
                           ELSE '{CANCEL_ORIGIN_UNREQUESTED}' END,
        progress_seq = GREATEST(progress_seq, $3),
        progress_state = CASE WHEN $4::jsonb IS NOT NULL THEN COALESCE(progress_state, '{{}}'::jsonb) || $4::jsonb ELSE progress_state END
    WHERE {JOB_FENCE_BOUND_SQL.format(attempt_bind=5, epoch_bind=6)}
    RETURNING *
), holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
), att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT upd.id, upd.attempt, upd.started_at, clock_timestamp(), 'cancelled',
           upd.error_class, NULL, NULL,
           trunc(EXTRACT(EPOCH FROM (upd.finished_at - upd.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           upd.scheduled_at
    FROM upd
    -- A claim-clamped attempt number repeats at the smallint ceiling
    -- (dispatch saturates its increment there): keep the first record of
    -- the number, never roll the terminal transition back on a PK
    -- collision (the deadline sweep's insert carries the same doctrine).
    ON CONFLICT (job_id, attempt) DO NOTHING
), evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT upd.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'cancelled',
                              'error_class', upd.error_class,
                              'worker_id', $2::text)
    FROM upd
)
-- The full row the write produced, same doctrine as mark_succeeded: the
-- state-change attempt and the terminal row the on_cancel hook receives both
-- come off the write's own result, never a read-back a retry_job replay can
-- race.
SELECT * FROM upd""",
            mark_abandoned=f"""\
WITH upd AS (
    UPDATE "{s}".jobs
    SET status = 'abandoned',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = '{CANCEL_ORIGIN_ABANDONED}',
        progress_seq = GREATEST(progress_seq, $2),
        progress_state = CASE WHEN $3::jsonb IS NOT NULL THEN COALESCE(progress_state, '{{}}'::jsonb) || $3::jsonb ELSE progress_state END
    -- The NULL-lease arm is defense-in-depth for the no-exit cell
    -- (running x lock_expires_at IS NULL x dead holder): Postgres has
    -- exactly one writer that moves a row to running -- the dispatch CTE
    -- (_dispatch_sql.py stamps lock_expires_at = clock_timestamp() +
    -- lock_lease unconditionally) -- and every other writer that clears
    -- the lease also leaves running (isolate_self, sweep 1, terminal
    -- writes), so a running row with a NULL lease is a direct-SQL-only
    -- corruption shape. Its holder cannot be live, so the escalation
    -- ladder's precondition (a live holder that must be given the chance
    -- to reach phase 2) can never be satisfied: the cancel protocol can
    -- land phase 1 and stall forever (mark_abandoned was phase-2-only,
    -- the reclaim sweep's lock_expires_at < bound is NULL-false at every
    -- age, and every other exit is owner-scoped). The abandon's
    -- precondition -- the holder had its chance -- holds vacuously, so
    -- the arm abandons directly and _mark_abandoned warns on the shape.
    -- The in-memory twin has no mirror arm: its store stamps a lease on
    -- every lease-less running write (testing/in_memory.py _JobStore),
    -- so the cell is unrepresentable there by construction.
    WHERE id = $1 AND status = 'running'
      AND (cancel_phase = 2 OR lock_expires_at IS NULL)
    RETURNING *
), holder AS (
    -- The abandoned job's worker id is the row's own (possibly already
    -- NULL) locked_by_worker, not a parameter: probe THAT id.
    SELECT id FROM "{s}".workers WHERE id = (SELECT locked_by_worker FROM upd) FOR KEY SHARE
), att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT upd.id, upd.attempt,
           -- A NULL started_at falls back to the per-row clock. Unlike
           -- the reclaim sweep's attempt INSERT (whose standing-claim
           -- fence leaves NULL-stamp rows out of the ledger entirely,
           -- see _SWEEP_1_ATTEMPTS_BATCH_SQL), the abandon here IS the
           -- record of a cancel-ladder outcome on a row the ladder owns,
           -- so the column's NOT NULL is satisfied with the fallback
           -- rather than the row being skipped: a statement that could
           -- raise on the stamp turns a data oddity into a
           -- heartbeat-wedging crash (the drain re-queues the abandon,
           -- the tick's failure budget burns on it, the isolate fails
           -- the same way). Dispatch always stamps the claim, so the
           -- fallback is for the un-stamped shapes only (a restored
           -- backup, a direct-SQL writer) - the duration reads the
           -- row's own stamps and is NULL when they are.
           COALESCE(upd.started_at, clock_timestamp()), clock_timestamp(), 'cancelled',
           '{CANCEL_ORIGIN_ABANDONED}', NULL, NULL,
           trunc(EXTRACT(EPOCH FROM (upd.finished_at - upd.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           upd.scheduled_at
    FROM upd
    -- A claim-clamped attempt number repeats at the smallint ceiling
    -- (dispatch saturates its increment there): keep the first record of
    -- the number, never roll the terminal transition back on a PK
    -- collision (the deadline sweep's insert carries the same doctrine).
    ON CONFLICT (job_id, attempt) DO NOTHING
), evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT upd.id, clock_timestamp(), 'state_change',
           jsonb_strip_nulls(jsonb_build_object('from_state', 'running', 'to_state', 'abandoned',
                                                'error_class', '{CANCEL_ORIGIN_ABANDONED}',
                                                'worker_id', upd.locked_by_worker::text))
    FROM upd
)
-- the caller reads the attempt, the holder, the lease and the actor
SELECT upd.attempt, upd.locked_by_worker, upd.lock_expires_at, upd.actor FROM upd""",
            # A non-consuming deferral never spends retry budget, and the
            # ceiling is never a counter, no arm here raises max_attempts.
            # Every deferral shape refunds the claim's attempt increment:
            # attempt - 1, floored at 0.  Dispatch stamped attempt = attempt
            # + 1 when it claimed the row; no actor ran, so the increment is
            # returned and the gap `max_attempts - attempt` is exactly what
            # it was before the claim.  A job can therefore defer
            # indefinitely: attempt oscillates between N and N+1 and never
            # walks toward the smallint ceiling.  The ceiling itself is
            # immutable here, a deferral restores the attempt it borrowed
            # rather than widening `max_attempts`, so the budget an operator
            # configured is the budget the job gets, and only an explicit
            # admin retry raises the ceiling.
            #
            # This covers the admission denials ($7 = 'reservation_denied' /
            # 'rate_limit_denied') exactly as it covers the actor-requested
            # deferral ($7 = 'snoozed').  A denial carries the semantics of
            # an HTTP 429 with Retry-After: it reports that the fleet had no
            # slot, which is a statement about capacity and never about the
            # work.  So it may neither spend the budget nor decide the
            # outcome.  Charging it would make how many real retries a job
            # gets depend on how saturated a bucket happened to be while the
            # job waited, a load-dependent, unreproducible retry policy ,
            # and would let a queue or rate-limit misconfiguration terminate
            # work that never ran.  A denied job reschedules until capacity
            # frees; its only terminal exit is its own schedule_to_close,
            # reached through the ordinary deadline arm below.  Unbounded
            # rescheduling stays affordable precisely because a deferral
            # mints no per-occurrence rows: contention is carried by the
            # aggregated counters on the row (snooze_count /
            # rate_limit_blocked_count, keyed by $7) and by otel, so
            # sustained saturation costs one counter bump per cycle instead
            # of a table's worth of history (measured under an earlier
            # per-denial shape: one job denied 1,014 times, 6.5M job_events
            # rows).
            #
            # Two arms, exhaustive and mutually exclusive over every fenced
            # row:
            #   snoozed        , the reschedule point still fits inside
            #                     schedule_to_close, or there is none;
            #   deadline_failed, the reschedule point passes
            #                     schedule_to_close.
            # denial_reason never branches this statement: 'capacity' (the
            # store answered "full") and 'unavailable' (the store could not
            # answer) are both admission backpressure about a job whose actor
            # never ran, and take the identical non-consuming shape. It rides
            # the $9 bind only so the deadline arm's terminal event can name
            # which starvation ended a perpetually-denied job (the params CTE
            # comment); a non-denial deferral's event detail is unchanged.
            #
            # The refund revisits attempt numbers, which is collision-safe:
            # a non-terminal snooze/denial writes no job_attempts/job_events
            # rows, it is admission control, not an execution, so no writer
            # ever lands on a revisited pk (job_id, attempt).  The deadline
            # arm writes its rows uniformly with every other terminal
            # transition, at the attempt number dispatch stamped and no
            # refund has returned.  There is deliberately no budget arm: the
            # retry ceiling has exactly one enforcement point, a real
            # execution's terminal write, because only an execution spends
            # budget; admission control never does.
            #
            # job_attempts pk hazard for the deadline arm: it inserts at
            # (job_id, attempt) without dispatch having advanced attempt, so
            # the insert is safe only if no row at that key can already
            # exist.  The fence (status='running' and locked_by_worker=$2 and
            # attempt=$8) guarantees the job has been running-owned by this
            # worker at this attempt epoch since dispatch stamped attempt=N.
            # Every writer at (job, N) ends that running window first: the
            # terminal mark_* writes transition the row out of 'running', and
            # sweep-1's reclaim, the only writer that acts on a running row
            # this worker no longer owns, either terminalises or hands the
            # job back, whose row at N is followed by a dispatch increment to
            # N+1 before any snooze caller can run again.  Two statements
            # racing on the same running row serialise on the row lock and
            # the loser's fence re-check finds status no longer 'running', so
            # exactly one writer per (job, N) can ever commit.  The one
            # cross-epoch revisitor is gone: retry_job keeps attempt
            # monotonic (it raises the max_attempts ceiling instead of
            # resetting the counter, see the retry_job template's comment).
            mark_snoozed=f"""\
WITH params AS (
    SELECT $1::uuid AS job_id,
           $2::uuid AS worker_id,
           -- A non-consuming deferral reschedules at least
           -- MIN_DEFERRAL_INTERVAL out (the GREATEST below): a zero/now
           -- delay would park the job 'pending' at clock_timestamp() at
           -- the head of the dispatch order (ORDER BY scheduled_at),
           -- instantly re-claimable, one claim/refund round trip per
           -- cycle monopolising a worker slot. A non-future snooze must
           -- be rejected: a zero delay would cause immediate re-claim and
           -- burn worker slots. The consuming arms keep the raw delay: an
           -- immediate consuming retry is a real execution, bounded by the
           -- budget it spends. effective_delay is the arm's SINGLE delay ,
           -- status, scheduled_at and every deadline comparison read it,
           -- so the snoozed and deadline arms partition exactly (a row can
           -- never match neither).
            GREATEST($3::interval, {MIN_DEFERRAL_INTERVAL_SQL}) AS effective_delay,
            $4::jsonb AS metadata_update,
            $5::bigint AS progress_seq,
            $6::jsonb AS progress_state,
            $8::int AS attempt,
            -- The denial class the caller reported for THIS deferral (the
            -- bounded DenialReason set). No arm branches on it, a denial
            -- takes the identical non-consuming path whatever the reason;
            -- the deadline arm's event below reads it so the terminal
            -- record of a starved-out job names WHICH starvation it was
            -- (saturation vs a store outage), the observability the row
            -- counters alone cannot carry.
            $9::text AS denial_reason,
            $10::bigint AS claim_epoch
),
snoozed AS (
    UPDATE "{s}".jobs j
    SET status = CASE WHEN (SELECT effective_delay FROM params) > interval '0' THEN 'scheduled'::"{s}".job_status ELSE 'pending'::"{s}".job_status END,
        scheduled_at = clock_timestamp() + (SELECT effective_delay FROM params),
        finished_at = NULL,
        {LEASE_CLEAR_SQL},
        cancel_phase = 0,
        cancel_requested_at = NULL,
        -- A deferral returns a claimed row to the pending pool, so it
        -- routes by the actor's current assignment from here on (the
        -- routing contract in taskq/backend/_dispatch_sql.py).
        assignment_routed = true,
        -- Every arm of this statement refunds the claim's attempt
        -- increment. An actor-requested deferral did not execute, and
        -- neither did an admission denial: no handler ran, so nothing
        -- may be charged to the budget the operator sized for real
        -- runs. Charging denials would make how many real retries a job
        -- gets depend on how saturated the bucket was while it waited.
        -- The refund expression is the shared ATTEMPT_REFUND_SQL
        -- fragment (module header).
        attempt = {ATTEMPT_REFUND_SQL},
        snooze_count = CASE WHEN $7::text = 'snoozed' THEN j.snooze_count + 1 ELSE j.snooze_count END,
        rate_limit_blocked_count = CASE WHEN $7::text IN ('reservation_denied', 'rate_limit_denied') THEN j.rate_limit_blocked_count + 1 ELSE j.rate_limit_blocked_count END,
        metadata = j.metadata || COALESCE((SELECT metadata_update FROM params), '{{}}'::jsonb),
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      -- The cancel fence (the mark_interrupted release arm's conjunct):
      -- an operator cancel in flight WINS over the deferral. A row
      -- carrying a cancel phase must never match this arm; the
      -- cancel_phase = 0 / cancel_requested_at = NULL resets above would
      -- launder the operator's request mid-flight (the re-pended row
      -- would read as never-cancel-requested, and the bulk-cancel drain
      -- would report the same id from two arms). The fenced-out row stays
      -- 'running' carrying its phase, the caller reads back "noop", and
      -- the worker's cancel ladder terminalises it. On a clean row the
      -- conjunct is trivially true and the deferral semantics are
      -- unchanged.
      AND j.cancel_phase = 0
      -- The workflow NODE's pre-column cancel carrier: a node cancelled by
      -- the rolling deploy's metadata shape (metadata.cancel_phase, column
      -- still 0) is the workflow engine's to terminalise. Matching this arm's
      -- resets would launder the operator's request and strand the node
      -- outside both recovery owners; the noop routes it to the
      -- workflow-aware terminal instead. Vanilla rows (no flow link / no
      -- step_key) and uncancelled nodes match exactly as before.
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      -- The reschedule point is the ONLY admission condition: a deferral
      -- that never ran spends nothing, so nothing but the job's own
      -- deadline can refuse it.
      AND (j.schedule_to_close IS NULL
           OR clock_timestamp() + (SELECT effective_delay FROM params) <= j.schedule_to_close)
    RETURNING j.*, 'snoozed'::text AS outcome_branch, clock_timestamp() AS now_ts
),
deadline_cancelled AS (
    -- Operator intent outranks the deadline, the same cancel-first
    -- arbitration _SWEEP_1_SQL's CASE carries (and the isolate template
    -- mirrors branch-for-branch): a row carrying a cancel phase whose
    -- schedule_to_close lapses at deferral time terminalises 'cancelled'
    -- here, never 'failed:DeadlineExceeded': a shape that left this row
    -- to the deadline arm below would fail a row the operator had already
    -- claimed, firing DeadlineExceeded hooks and error reports on a
    -- cancel in flight. This arm runs BEFORE the failure arm; the
    -- failure arm reads cancel_phase = 0 by construction (and re-guards
    -- with NOT EXISTS here, defence-in-depth against direct-SQL shapes).
    -- The SET mirrors mark_cancelled: the cancel-origin marker on the
    -- row and attempt (phase 2 was forced, phase 1 cooperative), no
    -- DeadlineExceeded stamp (the record of what happened to this row
    -- is the in-flight request it preserves), and the cancel columns
    -- survive untouched as the audit trail, the doctrine every
    -- terminal cancel path carries. The lease-clear trio matches the
    -- deadline arm below: the row's claim is released either way.
    -- A workflow NODE is excluded outright: its cancelled terminal owns the
    -- step ledger, the reservation release and the completion wake-ups, so a
    -- generic status='cancelled' here would settle the row around them. The
    -- noop hands it to the workflow-aware terminal instead; vanilla rows
    -- (no flow link / no step_key) are unaffected.
    UPDATE "{s}".jobs j
    SET status = 'cancelled',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = CASE WHEN j.cancel_phase = 2 THEN '{CANCEL_ORIGIN_FORCED}'
                           ELSE '{CANCEL_ORIGIN_COOPERATIVE}' END,
        {LEASE_CLEAR_SQL},
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      AND j.cancel_phase != 0
      -- The workflow-node cancellation above: see this arm's comment.
      AND NOT {WORKFLOW_NODE_ROW_SQL}
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT effective_delay FROM params) > j.schedule_to_close
      AND NOT EXISTS (SELECT 1 FROM snoozed)
    RETURNING j.*, 'cancelled'::text AS outcome_branch, clock_timestamp() AS now_ts
),
deadline_failed AS (
    UPDATE "{s}".jobs j
    SET status = 'failed',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = '{ERROR_CLASS_DEADLINE_EXCEEDED}',
        error_message = '{DEADLINE_EXCEEDED_MESSAGE}',
        error_traceback = NULL,
        {LEASE_CLEAR_SQL},
        -- The denial that ran the job out of road still happened to it,
        -- and with no per-occurrence rows the aggregate is its only
        -- record: counting it here makes the terminal row show that the
        -- deadline was reached WHILE the job was starving for admission,
        -- rather than making that last denial vanish.  An actor-requested
        -- deferral is NOT counted here, snooze_count tallies deferrals
        -- the job actually took, and this one was rejected outright.
        rate_limit_blocked_count = CASE WHEN $7::text IN ('reservation_denied', 'rate_limit_denied') THEN j.rate_limit_blocked_count + 1 ELSE j.rate_limit_blocked_count END,
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      -- The cancelled arm above excludes workflow NODES outright, and a
      -- metadata-carried cancel keeps the column at 0, so neither fence
      -- below is a no-op: the column check keeps a column-marked node
      -- out of the DeadlineExceeded stamp, and the carrier check (the
      -- snoozed arm's carrier comment) keeps a legacy metadata-marked
      -- node out. A fenced-out node stays 'running' for the workflow
      -- terminal.
      AND j.cancel_phase = 0
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND NOT EXISTS (SELECT 1 FROM deadline_cancelled)
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT effective_delay FROM params) > j.schedule_to_close
      AND NOT EXISTS (SELECT 1 FROM snoozed)
    RETURNING j.*, 'failed'::text AS outcome_branch, clock_timestamp() AS now_ts
),
holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
),
cancelled_att AS (
    -- The cancelled arm's attempt row: outcome 'cancelled' with the
    -- cancel-origin marker the UPDATE stamped, mirroring mark_cancelled's
    -- attempt shape, never a 'failed'/DeadlineExceeded record (the
    -- deadline did not fail this job, the operator's cancel decided it).
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'cancelled',
           d.error_class, NULL, NULL,
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_cancelled d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
cancelled_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'cancelled',
                              'error_class', d.error_class,
                              'worker_id', $2::text)
    FROM deadline_cancelled d
),
deadline_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'failed',
           '{ERROR_CLASS_DEADLINE_EXCEEDED}', '{DEADLINE_EXCEEDED_MESSAGE}', NULL,
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_failed d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
deadline_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           -- The conditional key is built explicitly, no
           -- jsonb_strip_nulls wrap: a wrap would silently drop any
           -- future legitimately-NULL key this object gains. The
           -- non-denial exit concatenates the empty object, so its
           -- detail shape is unchanged (no denial_reason key); a
           -- denial-keyed row's terminal event names the denial class
           -- the caller reported ($9), so an operator reading the event
           -- sees which starvation killed the job without joining the
           -- counter columns.
           jsonb_build_object('from_state', 'running', 'to_state', 'failed',
                              'error_class', '{ERROR_CLASS_DEADLINE_EXCEEDED}',
                              'worker_id', $2::text)
           || CASE WHEN $7::text IN ('reservation_denied', 'rate_limit_denied')
                   THEN jsonb_build_object('denial_reason',
                                           (SELECT denial_reason FROM params))
                   ELSE '{{}}'::jsonb END
    FROM deadline_failed d
)
SELECT * FROM snoozed
UNION ALL SELECT * FROM deadline_cancelled
 UNION ALL SELECT * FROM deadline_failed""",
            mark_retry_after_consume_true=f"""\
WITH params AS (
    SELECT $1::uuid AS job_id,
           $2::uuid AS worker_id,
           $3::interval AS delay,
           $4::bigint AS progress_seq,
           $5::jsonb AS progress_state,
           $6::int AS attempt,
           $7::bigint AS claim_epoch
),
        snoozed AS (
    UPDATE "{s}".jobs j
    SET status = CASE WHEN $3::interval > interval '0' THEN 'scheduled'::"{s}".job_status ELSE 'pending'::"{s}".job_status END,
        scheduled_at = clock_timestamp() + (SELECT delay FROM params),
        finished_at = NULL,
        {LEASE_CLEAR_SQL},
        cancel_phase = 0,
        cancel_requested_at = NULL,
        -- A deferral returns a claimed row to the pending pool, so it
        -- routes by the actor's current assignment from here on (the
        -- routing contract in taskq/backend/_dispatch_sql.py).
        assignment_routed = true,
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      -- The cancel fence (the mark_interrupted release arm's conjunct):
      -- an operator cancel in flight WINS over the deferral. A row
      -- carrying a cancel phase must never match this arm; the
      -- cancel_phase = 0 / cancel_requested_at = NULL resets above would
      -- launder the operator's request mid-flight. The fenced-out row
      -- stays 'running' carrying its phase, the caller reads back
      -- "noop", and the worker's cancel ladder terminalises it. On a
      -- clean row the conjunct is trivially true and the budget
      -- semantics below are unchanged.
      AND j.cancel_phase = 0
      -- The workflow NODE's pre-column cancel carrier rides the same
      -- fence (the mark_snoozed carrier comment): a legacy
      -- metadata-cancelled node is the workflow engine's to terminalise.
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND (j.schedule_to_close IS NULL
           OR clock_timestamp() + (SELECT delay FROM params) <= j.schedule_to_close)
      AND (j.retry_kind = 'indefinite'
           OR j.attempt < j.max_attempts)
    -- OLD is the row as the locked UPDATE found it, so OLD.scheduled_at
    -- is the claim-time due time (the value the claim took the row
    -- against) while ``j.*`` above exposes the NEW reschedule. A pre-read
    -- CTE sees only the statement's snapshot, which a concurrent writer
    -- committing against the same row leaves stale under READ COMMITTED.
    RETURNING j.*, j.attempt AS running_attempt, 'snoozed'::text AS outcome_branch, clock_timestamp() AS now_ts,
              OLD.scheduled_at AS due_at
),
deadline_cancelled AS (
    -- Operator intent outranks the deadline AND the budget, the same
    -- cancel-first arbitration _SWEEP_1_SQL's CASE carries (and the
    -- isolate template mirrors branch-for-branch): a row carrying a
    -- cancel phase whose schedule_to_close lapses at deferral time
    -- terminalises 'cancelled' here, never
    -- 'failed:DeadlineExceeded'/'failed:MaxAttemptsExceeded': a shape
    -- that left this row to the budget/deadline arms below would fail a
    -- row the operator had already claimed, firing DeadlineExceeded and
    -- retry-exhausted hooks on a cancel in flight. This arm runs BEFORE
    -- both; those arms read cancel_phase = 0 by construction (and
    -- re-guard with NOT EXISTS here, defence-in-depth against
    -- direct-SQL shapes). The SET mirrors mark_cancelled: the
    -- cancel-origin marker on the row and attempt, no deadline/budget
    -- stamp (the record of what happened to this row is the in-flight
    -- request it preserves), and the cancel columns survive untouched
    -- as the audit trail. The lease-clear trio matches the sibling
    -- terminal arms: the row's claim is released either way.
    UPDATE "{s}".jobs j
    SET status = 'cancelled',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = CASE WHEN j.cancel_phase = 2 THEN '{CANCEL_ORIGIN_FORCED}'
                           ELSE '{CANCEL_ORIGIN_COOPERATIVE}' END,
        {LEASE_CLEAR_SQL},
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      AND j.cancel_phase != 0
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT delay FROM params) > j.schedule_to_close
      AND NOT EXISTS (SELECT 1 FROM snoozed)
    -- This arm does not reschedule, so OLD.scheduled_at is also the NEW
    -- value; it is projected anyway to keep every arm's column list
    -- identical for the UNION at the tail.
    RETURNING j.*, j.attempt AS running_attempt, 'cancelled'::text AS outcome_branch, clock_timestamp() AS now_ts,
              OLD.scheduled_at AS due_at
),
max_attempts_failed AS (
    UPDATE "{s}".jobs j
    SET status = 'failed',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = '{ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED}',
        error_message = '{BUDGET_EXHAUSTED_MESSAGE}',
        error_traceback = NULL,
        {LEASE_CLEAR_SQL},
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      -- Every non-indefinite kind exhausts here: a non_retryable job at
      -- budget under RetryAfter(consume_budget=True) has no other exit ,
      -- a 'transient'-only predicate left it matching no arm at all and
      -- the statement fell through to a silent reschedule.
      AND j.retry_kind <> 'indefinite'
      AND j.attempt >= j.max_attempts
      -- The cancelled arm above owns only the column-carried phases
      -- whose deadline has LAPSED; a cancel in flight on an in-window
      -- (or deadline-less) exhausted row reaches this arm, so the
      -- cancel_phase = 0 fence below is load-bearing, not redundancy.
      -- The metadata carrier gets its own conjunct (the mark_retry
      -- header comment): a legacy metadata-cancelled node is the
      -- workflow engine's to terminalise.
      AND j.cancel_phase = 0
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND NOT EXISTS (SELECT 1 FROM deadline_cancelled)
      AND (j.schedule_to_close IS NULL
           OR clock_timestamp() + (SELECT delay FROM params) <= j.schedule_to_close)
      AND NOT EXISTS (SELECT 1 FROM snoozed)
    -- This arm does not reschedule; see the cancelled arm's projection note.
    RETURNING j.*, j.attempt AS running_attempt, 'max_attempts_failed'::text AS outcome_branch, clock_timestamp() AS now_ts,
              OLD.scheduled_at AS due_at
),
deadline_failed AS (
    UPDATE "{s}".jobs j
    SET status = 'failed',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = '{ERROR_CLASS_DEADLINE_EXCEEDED}',
        error_message = '{DEADLINE_EXCEEDED_MESSAGE}',
        error_traceback = NULL,
        {LEASE_CLEAR_SQL},
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT delay FROM params) > j.schedule_to_close
      -- The cancelled arm owns every column-carried phase this arm could
      -- see (the same lapsed-deadline predicate, cancel-first), so the
      -- column check is redundant given the arm order, kept as
      -- defence-in-depth against direct-SQL shapes. The metadata-carrier
      -- conjunct (the mark_retry header comment) is NOT redundant: that
      -- shape's column stays 0 and only this conjunct fences it.
      AND j.cancel_phase = 0
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND NOT EXISTS (SELECT 1 FROM deadline_cancelled)
      AND NOT EXISTS (SELECT 1 FROM snoozed)
      AND NOT EXISTS (SELECT 1 FROM max_attempts_failed)
    -- This arm does not reschedule; see the cancelled arm's projection note.
    RETURNING j.*, j.attempt AS running_attempt, 'deadline_failed'::text AS outcome_branch, clock_timestamp() AS now_ts,
              OLD.scheduled_at AS due_at
),
holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
),
cancelled_att AS (
    -- The cancelled arm's attempt row: outcome 'cancelled' with the
    -- cancel-origin marker the UPDATE stamped, mirroring mark_cancelled's
    -- attempt shape, never a 'failed' record (neither the deadline nor
    -- the budget failed this job, the operator's cancel decided it).
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'cancelled',
           d.error_class, NULL, NULL,
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_cancelled d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
cancelled_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'cancelled',
                              'error_class', d.error_class,
                              'worker_id', $2::text)
    FROM deadline_cancelled d
),
snoozed_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT sn.id, sn.attempt, sn.started_at, clock_timestamp(), 'snoozed',
           'RetryAfter', NULL, NULL,
           trunc(EXTRACT(EPOCH FROM (sn.now_ts - sn.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (the snoozed arm's OLD.scheduled_at):
           -- this arm reschedules, so sn.scheduled_at is already the NEXT
           -- attempt's due time. A fenced-out write matches no row in
           -- `snoozed`, so it writes no attempt row and no due_at either.
           sn.due_at
    FROM snoozed sn
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
snoozed_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT sn.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'scheduled',
                              'worker_id', $2::text)
    FROM snoozed sn
),
max_attempts_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT m.id, m.attempt, m.started_at, clock_timestamp(), 'failed',
           '{ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED}', '{BUDGET_EXHAUSTED_MESSAGE}', NULL,
           trunc(EXTRACT(EPOCH FROM (m.finished_at - m.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           m.scheduled_at
    FROM max_attempts_failed m
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
max_attempts_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT m.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'failed',
                              'error_class', '{ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED}',
                              'worker_id', $2::text)
    FROM max_attempts_failed m
),
deadline_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'failed',
           '{ERROR_CLASS_DEADLINE_EXCEEDED}', '{DEADLINE_EXCEEDED_MESSAGE}', NULL,
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_failed d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
deadline_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'failed',
                              'error_class', '{ERROR_CLASS_DEADLINE_EXCEEDED}',
                              'worker_id', $2::text)
    FROM deadline_failed d
)
SELECT * FROM snoozed
UNION ALL SELECT * FROM deadline_cancelled
 UNION ALL SELECT * FROM max_attempts_failed
 UNION ALL SELECT * FROM deadline_failed""",
            # The RetryAfter(consume_budget=False) arm is an actor-requested
            # deferral, a server Retry-After honoured without spending
            # budget, so it carries the mark_snoozed 'snoozed' contract in
            # full: the claim's attempt increment is refunded (attempt - 1,
            # floored at 0), the ceiling is never touched, the deferral is
            # unbounded (downstream may be unready for hours; attempt
            # oscillates and never walks the smallint column), and the only
            # terminal exit is the schedule_to_close deadline.  See the
            # mark_snoozed comment for the corpus convention.  The outcome
            # here is always a plain snooze, so only snooze_count increments.
            mark_retry_after_consume_false=f"""\
WITH params AS (
    SELECT $1::uuid AS job_id,
           $2::uuid AS worker_id,
           -- effective_delay carries mark_snoozed's deferral floor (see
           -- its params comment for the why): this arm is non-consuming
           -- by construction, and it must never park the job at the
           -- head of the dispatch order either.
            GREATEST($3::interval, {MIN_DEFERRAL_INTERVAL_SQL}) AS effective_delay,
            $4::bigint AS progress_seq,
            $5::jsonb AS progress_state,
            $6::int AS attempt,
            $7::bigint AS claim_epoch
),
snoozed AS (
    UPDATE "{s}".jobs j
    SET status = CASE WHEN (SELECT effective_delay FROM params) > interval '0' THEN 'scheduled'::"{s}".job_status ELSE 'pending'::"{s}".job_status END,
        scheduled_at = clock_timestamp() + (SELECT effective_delay FROM params),
        finished_at = NULL,
        {LEASE_CLEAR_SQL},
        cancel_phase = 0,
        cancel_requested_at = NULL,
        -- A deferral returns a claimed row to the pending pool, so it
        -- routes by the actor's current assignment from here on (the
        -- routing contract in taskq/backend/_dispatch_sql.py).
        assignment_routed = true,
        attempt = {ATTEMPT_REFUND_SQL},
        snooze_count = j.snooze_count + 1,
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      -- The cancel fence (the mark_interrupted release arm's conjunct):
      -- an operator cancel in flight WINS over the deferral. A row
      -- carrying a cancel phase must never match this arm; the
      -- cancel_phase = 0 / cancel_requested_at = NULL resets above would
      -- launder the operator's request mid-flight. The fenced-out row
      -- stays 'running' carrying its phase, the caller reads back
      -- "noop", and the worker's cancel ladder terminalises it. On a
      -- clean row the conjunct is trivially true and the deferral
      -- semantics are unchanged.
      AND j.cancel_phase = 0
      -- The workflow NODE's pre-column cancel carrier rides the same
      -- fence (the mark_snoozed carrier comment): a legacy
      -- metadata-cancelled node is the workflow engine's to terminalise.
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND (j.schedule_to_close IS NULL
           OR clock_timestamp() + (SELECT effective_delay FROM params) <= j.schedule_to_close)
    RETURNING j.*, 'snoozed'::text AS outcome_branch, clock_timestamp() AS now_ts
),
deadline_cancelled AS (
    -- Operator intent outranks the deadline, the same cancel-first
    -- arbitration _SWEEP_1_SQL's CASE carries (and the isolate template
    -- mirrors branch-for-branch): a row carrying a cancel phase whose
    -- schedule_to_close lapses at deferral time terminalises 'cancelled'
    -- here, never 'failed:DeadlineExceeded': a shape that left this row
    -- to the deadline arm below would fail a row the operator had already
    -- claimed, firing DeadlineExceeded hooks and error reports on a
    -- cancel in flight. This arm runs BEFORE the failure arm; the
    -- failure arm reads cancel_phase = 0 by construction (and re-guards
    -- with NOT EXISTS here, defence-in-depth against direct-SQL shapes).
    -- The SET mirrors mark_cancelled: the cancel-origin marker on the
    -- row and attempt, no DeadlineExceeded stamp (the record of what
    -- happened to this row is the in-flight request it preserves), and
    -- the cancel columns survive untouched as the audit trail. The
    -- lease-clear trio matches the deadline arm below: the row's claim
    -- is released either way.
    UPDATE "{s}".jobs j
    SET status = 'cancelled',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = CASE WHEN j.cancel_phase = 2 THEN '{CANCEL_ORIGIN_FORCED}'
                           ELSE '{CANCEL_ORIGIN_COOPERATIVE}' END,
        {LEASE_CLEAR_SQL},
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      AND j.cancel_phase != 0
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT effective_delay FROM params) > j.schedule_to_close
      AND NOT EXISTS (SELECT 1 FROM snoozed)
    RETURNING j.*, 'cancelled'::text AS outcome_branch, clock_timestamp() AS now_ts
),
deadline_failed AS (
    UPDATE "{s}".jobs j
    SET status = 'failed',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = '{ERROR_CLASS_DEADLINE_EXCEEDED}',
        error_message = '{DEADLINE_EXCEEDED_MESSAGE}',
        error_traceback = NULL,
        {LEASE_CLEAR_SQL},
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT effective_delay FROM params) > j.schedule_to_close
      -- The cancelled arm above owns every column-carried phase this arm
      -- could see (the same lapsed-deadline predicate, cancel-first), so
      -- the column check is redundant given the arm order, kept as
      -- defence-in-depth against direct-SQL shapes. The metadata-carrier
      -- conjunct (the mark_retry header comment) is NOT redundant: that
      -- shape's column stays 0 and only this conjunct fences it.
      AND j.cancel_phase = 0
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND NOT EXISTS (SELECT 1 FROM deadline_cancelled)
      AND NOT EXISTS (SELECT 1 FROM snoozed)
    RETURNING j.*, 'deadline_failed'::text AS outcome_branch, clock_timestamp() AS now_ts
),
holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
),
cancelled_att AS (
    -- The cancelled arm's attempt row: outcome 'cancelled' with the
    -- cancel-origin marker the UPDATE stamped, mirroring mark_cancelled's
    -- attempt shape, never a 'failed'/DeadlineExceeded record (the
    -- deadline did not fail this job, the operator's cancel decided it).
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'cancelled',
           d.error_class, NULL, NULL,
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_cancelled d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
cancelled_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'cancelled',
                              'error_class', d.error_class,
                              'worker_id', $2::text)
    FROM deadline_cancelled d
),
deadline_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'failed',
           '{ERROR_CLASS_DEADLINE_EXCEEDED}', '{DEADLINE_EXCEEDED_MESSAGE}', NULL,
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_failed d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
deadline_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'failed',
                              'error_class', '{ERROR_CLASS_DEADLINE_EXCEEDED}',
                              'worker_id', $2::text)
    FROM deadline_failed d
)
SELECT * FROM snoozed
UNION ALL SELECT * FROM deadline_cancelled
 UNION ALL SELECT * FROM deadline_failed""",
            # mark_interrupted releases a running attempt the worker cannot
            # finish because the process is going away (graceful shutdown past
            # its graces). It is the non-terminal release of a *started*
            # attempt: the claim's increment is not refunded (an interruption
            # charges the attempt it ran; refunding it would re-create the
            # exact epoch the interrupted handler still holds, and its later
            # terminal write would land on the re-dispatched attempt; see the
            # ATTEMPT_REFUND_SQL module header), no job_attempts row is
            # written (an interruption is not an execution outcome; the same
            # reasoning as the snooze/denial arms above), one job_events
            # state_change with reason 'interrupted' records the transition,
            # and interrupt_count bumps on the row (the same row-counter
            # doctrine as snooze_count / rate_limit_blocked_count, 01.00.08_01).
            # The release is a soft stop: the stop is recognised by the
            # context's cancellation cause rather than by the error type, and
            # the interrupted row lands back 'available' with reason
            # 'interrupted' at the attempt it already spent.
            #
            # Two arms, exhaustive over every fenced row:
            #   released       , the release itself. hold > 0 parks the row
            #                     'scheduled' until the releasing process is
            #                     provably gone (a row released while its
            #                     coroutine may still be alive in this process
            #                     must not be claimable elsewhere until then);
            #                     hold = 0 lands 'pending' at the head of the
            #                     order, the row is genuinely free and the
            #                     actor is gone, so the non-consuming deferral
            #                     floor applies only to a real hold, never to
            #                     the zero case (an interrupted job is
            #                     claimable immediately).
            #   deadline_failed, the hold would push the row past its
            #                     schedule_to_close: the job fails on the
            #                     deadline like every deferral arm's deadline
            #                     exit, never parked past it into a state
            #                     nothing terminalises.
            #
            # The fence carries `cancel_phase = 0` beside the ownership and
            # attempt-epoch conjuncts: an operator cancel in flight wins over
            # the infrastructure interruption (the call returns no row and the
            # caller routes to the cancel ladder). A row carrying
            # cancel_attempted_at terminalises as 'cancelled', never
            # 'available'; the fence is what keeps the infrastructure release
            # from laundering the operator's request. The cancel columns are reset on
            # release exactly as mark_retry's arm does (the next attempt must
            # not inherit a phase); the fence guarantees they were already 0,
            # so an operator's audit columns are never wiped.
            #
            # progress_seq is greatest-merged, not assigned: the release can
            # race the still-running actor's last flush, and a caller without
            # the coalesced buffer (the shutdown orchestrator passes 0) must
            # never regress the row's progress epoch.
            mark_interrupted=f"""\
WITH params AS (
    SELECT $1::uuid AS job_id,
           $2::uuid AS worker_id,
           $3::int AS attempt,
           -- A positive hold is floored at the non-consuming deferral
           -- floor (the mark_snoozed params comment names the
           -- slot-monopolisation hazard); a zero hold stays zero so the
           -- release lands pending immediately.
           CASE WHEN $4::interval > interval '0'
                THEN GREATEST($4::interval, {MIN_DEFERRAL_INTERVAL_SQL})
                ELSE interval '0' END AS effective_hold,
           $5::bigint AS progress_seq,
           $6::jsonb AS progress_state,
           $7::bigint AS claim_epoch
),
released AS (
    UPDATE "{s}".jobs j
    SET status = CASE WHEN (SELECT effective_hold FROM params) > interval '0'
                      THEN 'scheduled'::"{s}".job_status ELSE 'pending'::"{s}".job_status END,
        scheduled_at = clock_timestamp() + (SELECT effective_hold FROM params),
        finished_at = NULL,
        {LEASE_CLEAR_SQL},
        cancel_phase = 0,
        cancel_requested_at = NULL,
        -- An interruption hands the row back to the fleet, so it routes
        -- by the actor's current assignment from here on (the routing
        -- contract in taskq/backend/_dispatch_sql.py), the same
        -- re-pend class as the snooze/refund arms and the sweep.
        assignment_routed = true,
        -- The caller-held-page mark is an episode fact of the claim being
        -- released: the interrupted handler is going away, so its renewal
        -- never spends the mark and the reclaim must not defer one lease for
        -- a hold nothing owns. Gated on the canonical workflow node so a
        -- vanilla job's caller-owned metadata is never rewritten here.
        metadata = CASE WHEN {CALLER_EMIT_HOLD_ROW_SQL}
                        THEN j.metadata - 'wf_caller_emit_hold'
                        ELSE j.metadata END,
        -- Deliberately NO attempt refund (the snooze arms'
        -- ATTEMPT_REFUND_SQL): the attempt started executing, so its
        -- increment stands; a refund would re-create the epoch the
        -- interrupted handler still holds and let its zombie terminal
 -- write land on the re-dispatched attempt.
        interrupt_count = j.interrupt_count + 1,
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      AND j.cancel_phase = 0
      -- A workflow node's cancel channel is the workflow engine's: a node
      -- cancelled through the rolling deploy's metadata-only shape must not be
      -- released out from under its operator (the resets above would launder
      -- the request and the rescue is the engine's cancelled terminal, not a
      -- re-pend). Vanilla rows and uncancelled nodes match as before.
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND (j.schedule_to_close IS NULL
           OR clock_timestamp() + (SELECT effective_hold FROM params) <= j.schedule_to_close)
    RETURNING j.*, 'released'::text AS outcome_branch, clock_timestamp() AS now_ts
),
deadline_failed AS (
    UPDATE "{s}".jobs j
    SET status = 'failed',
        -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
        metadata = metadata - 'wf_emit_reservation',
        finished_at = clock_timestamp(),
        error_class = '{ERROR_CLASS_DEADLINE_EXCEEDED}',
        error_message = '{DEADLINE_EXCEEDED_MESSAGE}',
        error_traceback = NULL,
        {LEASE_CLEAR_SQL},
        {PROGRESS_MERGE_SQL}
    WHERE j.id = (SELECT job_id FROM params)
      {JOB_FENCE_SQL}
      AND j.cancel_phase = 0
      AND (NOT {WORKFLOW_NODE_ROW_SQL} OR NOT j.metadata ? 'cancel_phase')
      AND j.schedule_to_close IS NOT NULL
      AND clock_timestamp() + (SELECT effective_hold FROM params) > j.schedule_to_close
      AND NOT EXISTS (SELECT 1 FROM released)
    RETURNING j.*, 'deadline_failed'::text AS outcome_branch, clock_timestamp() AS now_ts
),
holder AS (
    SELECT id FROM "{s}".workers WHERE id = $2 FOR KEY SHARE
),
released_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT r.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', r.status::text,
                              'reason', 'interrupted',
                              'worker_id', $2::text,
                              'hold_seconds', EXTRACT(EPOCH FROM (SELECT effective_hold FROM params)))
    FROM released r
),
deadline_att AS (
    INSERT INTO "{s}".job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT d.id, d.attempt, d.started_at, clock_timestamp(), 'failed',
           '{ERROR_CLASS_DEADLINE_EXCEEDED}', '{DEADLINE_EXCEEDED_MESSAGE}', NULL,
           trunc(EXTRACT(EPOCH FROM (d.finished_at - d.started_at)) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           -- The claim-time due time (this arm does not reschedule; see
           -- mark_succeeded's insert).
           d.scheduled_at
    FROM deadline_failed d
    -- A claim-clamped attempt number repeats at the smallint ceiling:
    -- keep the first record, never roll the transition back (see the
    -- mark_succeeded insert's comment).
    ON CONFLICT (job_id, attempt) DO NOTHING
),
deadline_evt AS (
    INSERT INTO "{s}".job_events
    (job_id, occurred_at, kind, detail)
    SELECT d.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'running', 'to_state', 'failed',
                              'error_class', '{ERROR_CLASS_DEADLINE_EXCEEDED}',
                              'worker_id', $2::text)
    FROM deadline_failed d
)
SELECT * FROM released
UNION ALL SELECT * FROM deadline_failed""",
            # ── Shared INSERT templates ────────────────────────────────
            # Same holder-CTE idiom as the reclaim attempt batch (see _sql.py's
            # job_attempts holder-CTE comment for the rationale): resolve worker_id
            # against workers under for key share so a deleted worker records NULL
            # instead of FK-violating.
            insert_attempt_explicit=f"""\
WITH holder AS (
    SELECT id FROM "{s}".workers WHERE id = $10 FOR KEY SHARE
)
INSERT INTO "{s}".job_attempts
(job_id, attempt, started_at, finished_at, outcome,
 error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9,
        (SELECT id FROM holder), $11::jsonb, $12::timestamptz)
-- A claim-clamped attempt number repeats at the smallint ceiling: keep
-- the first record, never raise a PK collision (see the mark_succeeded
-- insert's comment).
ON CONFLICT (job_id, attempt) DO NOTHING""",
            insert_event=INSERT_EVENT_SQL.format(schema=s),
            insert_event_returning_id=INSERT_EVENT_RETURNING_ID_SQL.format(schema=s),
            # ── Owner check ────────────────────────────────────────────
            select_owner=f"""\
SELECT locked_by_worker FROM "{s}".jobs WHERE id = $1""",
            # ── Cancel-path UPDATE statements ──────────────────────────
            cancel_pending_scheduled=f"""\
UPDATE "{s}".jobs
-- The cancel-origin marker goes on the ROW only: the pending→cancelled
-- state_change event detail keeps its {{from_state, to_state}} shape ,
-- a from_state of pending/scheduled already says the job never ran, and
-- the differential suite pins that detail exactly.
-- The ownership partition rides the WHERE: a pending/scheduled workflow
-- graph node or `__flow__` root belongs to `cancel_workflow_run`, which
-- settles it against its ledger, so the generic verb matches nothing there.
SET status = 'cancelled', finished_at = clock_timestamp(),
    -- Terminal transition clears wf_emit_reservation so no reservation key survives for re-arm (rows without one are unchanged).
    metadata = metadata - 'wf_emit_reservation',
    error_class = '{CANCEL_ORIGIN_PENDING}'
WHERE "{s}".jobs.id = $1 AND "{s}".jobs.status IN ('pending', 'scheduled')
  AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}
RETURNING OLD.status AS prev_status""",
            cancel_running=f"""\
UPDATE "{s}".jobs
SET cancel_requested_at = clock_timestamp(), cancel_phase = 1
WHERE id = $1 AND status = 'running' AND cancel_phase = 0
  AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}
RETURNING locked_by_worker""",
            cancel_request=f"""\
WITH prev AS (
    SELECT status AS prev_status, cancel_phase,
           {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL} AS is_workflow_excluded,
           step_key,
           COALESCE(metadata->>'flow_id', id::text) AS flow_ref
    FROM "{s}".jobs WHERE id = $1 FOR UPDATE
),
upd AS (
    UPDATE "{s}".jobs j
    SET status = CASE WHEN p.prev_status IN ('pending', 'scheduled')
                      THEN 'cancelled'::"{s}".job_status ELSE j.status END,
        finished_at = CASE WHEN p.prev_status IN ('pending', 'scheduled')
                           THEN clock_timestamp() ELSE j.finished_at END,
        error_class = CASE WHEN p.prev_status IN ('pending', 'scheduled')
                           THEN '{CANCEL_ORIGIN_PENDING}' ELSE j.error_class END,
        metadata = CASE WHEN p.prev_status IN ('pending', 'scheduled')
                        THEN j.metadata - 'wf_emit_reservation' ELSE j.metadata END,
        cancel_requested_at = CASE WHEN p.prev_status = 'running' AND j.cancel_phase = 0
                                   THEN clock_timestamp() ELSE j.cancel_requested_at END,
        cancel_phase = CASE WHEN p.prev_status = 'running' AND j.cancel_phase = 0
                            THEN 1 ELSE j.cancel_phase END
    FROM prev p
    WHERE j.id = $1
      AND NOT p.is_workflow_excluded
      AND (p.prev_status IN ('pending', 'scheduled')
           OR (p.prev_status = 'running' AND p.cancel_phase = 0))
    RETURNING j.*, OLD.status AS prev_status
),
evt_ts AS (
    -- ONE clock_timestamp() evaluation for both event rows, so the
    -- (occurred_at, event_id) read order (get_events) never splits them.
    SELECT clock_timestamp() AS ts
),
events AS (
    INSERT INTO "{s}".job_events (job_id, occurred_at, kind, detail)
    -- ONE insert, not two data-modifying CTEs: the execution order of
    -- separate WITH DML statements is not specified, and the first board
    -- to run this fused statement watched real PostgreSQL emit the
    -- cancel_request row before the state_change row, a mirror divergence
    -- the two-statement form never produced (its two consecutive Python
    -- statements wrote state_change first, and the differential corpus
    -- pins that order). A single insert produces its rows in written
    -- order, so the bigserial event_id carries the stream order:
    -- state_change first, then cancel_request, the legacy observables
    -- exactly.
    SELECT u.id, ts, 'state_change',
           jsonb_build_object('from_state', u.prev_status, 'to_state', 'cancelled')
    FROM upd u CROSS JOIN evt_ts
    WHERE u.prev_status IN ('pending', 'scheduled')
    UNION ALL
    SELECT u.id, ts, 'cancel_request',
           -- jsonb_strip_nulls: a NULL reason omits the key, exactly the
           -- _insert_cancel_request_event shape the two-statement form
           -- wrote.
           jsonb_strip_nulls(jsonb_build_object('reason', $2::text))
    FROM upd u CROSS JOIN evt_ts
)
SELECT p.prev_status, p.is_workflow_excluded, p.step_key, p.flow_ref,
       u.prev_status AS applied_status, u.locked_by_worker
FROM prev p LEFT JOIN upd u ON TRUE""",
            cancel_escalation=CANCEL_ESCALATION_WAIT_SQL.format(schema=s),
            # The heartbeat's non-blocking render stays with
            # taskq.worker.cancel's CancelController (it shares the beat's
            # transaction and must never wait on a caller-held row lock).
            # ── Enqueue SQL templates ──────────────────────────────────
            enqueue=_enqueue_insert_sql(s, enqueue_conflict_floor),
            enqueue_do_select=_enqueue_insert_sql(s, enqueue_conflict_do_select),
            enqueue_unique_for_preflight=f"""\
SELECT * FROM "{s}".jobs
WHERE actor = $1
  AND identity_key = $2
  AND status = ANY($3::"{s}".job_status[])
  AND created_at > clock_timestamp() - $4::interval
ORDER BY created_at DESC
LIMIT 1""",
            singleton_preflight=f"""\
SELECT id, schedule_to_close FROM "{s}".jobs
WHERE actor = $1 AND status IN ('pending', 'scheduled', 'running')
AND metadata @> '{{"singleton": true}}'::jsonb
LIMIT 1""",
            enqueue_max_pending_count=f"""\
SELECT count(*) FROM "{s}".jobs
WHERE actor = $1 AND status IN ('pending', 'scheduled')""",
            enqueue_select_by_key=f"""\
SELECT * FROM "{s}".jobs WHERE idempotency_scope = $1 AND idempotency_key = $2""",
            # The wake for paths that re-pend a row by UPDATE (admin retry):
            # the jobs INSERT trigger covers every insert path, so no enqueue
            # path issues this.
            wake_notify=WAKE_NOTIFY_SQL,
            enqueue_batch=_enqueue_batch_insert_sql(s, enqueue_conflict_floor),
            enqueue_batch_do_select=_enqueue_batch_insert_sql(s, enqueue_conflict_do_select),
            enqueue_batch_fetch_existing=f"""\
SELECT j.* FROM "{s}".jobs j
JOIN unnest($1::text[], $2::text[]) AS pairs(scope, key)
  ON j.idempotency_scope = pairs.scope AND j.idempotency_key = pairs.key""",
            # The singleton_preflight predicate over an any-array: the post-abort
            # lookup the batch tiers' jobs_singleton_uniq conversion uses to name
            # the colliding actor (see _attribute_singleton_collision).
            enqueue_batch_fetch_singleton_blockers=f"""\
SELECT actor FROM "{s}".jobs
WHERE actor = ANY($1::text[])
  AND status IN ('pending', 'scheduled', 'running')
  AND metadata @> '{{"singleton": true}}'::jsonb""",
            # Post-COPY corrective UPDATE for enqueue_batch_fast.  COPY cannot
            # compute/decide anything, so it writes only domain-insensitive
            # columns (COPY_ENQUEUE_COLUMNS, status landing as
            # COPY_ENQUEUE_STATUS) and this UPDATE, executed inside the same
            # transaction, stamps status, scheduled_at, schedule_to_close and
            # result_expires_at from the server clock.  The status case is
            # byte-for-byte the INSERT arms' semantics (enqueue / enqueue_batch
            # above), which is what makes a NULL ("immediate") scheduled_at
            # safe on this path too.  An UPDATE never fires the INSERT trigger,
            # so the wake for the rows this statement makes runnable is its
            # own: one pg_notify per distinct EFFECTIVE route
            # (COALESCE(queue_override, queue)) that received a 'pending'
            # row, on $6 (the wake channel), matching
            # WAKE_NOTIFY_QUEUES_SQL's queue-named payload contract in
            # taskq.backend._sql - a backend caller may place a row on one
            # queue while its durable override routes it to another, and
            # the workers that must claim it listen on the override. A
            # batch spanning routes wakes each of them once and no worker
            # outside them; a batch with no pending row notifies nothing.
            enqueue_batch_fast_fixup=f"""\
WITH params AS (
    SELECT * FROM unnest(
        $1::uuid[], $2::timestamptz[], $3::interval[], $4::timestamptz[], $5::interval[]
    ) AS t(id, scheduled_at, stc_interval, stc_raw, result_ttl)
),
fixed AS (
    UPDATE "{s}".jobs j
    SET status            = CASE WHEN COALESCE(p.scheduled_at, clock_timestamp()) > clock_timestamp()
                                 THEN 'scheduled'::"{s}".job_status
                                 ELSE 'pending'::"{s}".job_status END,
        scheduled_at      = COALESCE(p.scheduled_at, clock_timestamp()),
        schedule_to_close = COALESCE(clock_timestamp() + p.stc_interval, p.stc_raw),
        result_expires_at = CASE WHEN p.result_ttl IS NULL THEN NULL
                                 ELSE clock_timestamp() + p.result_ttl END
    FROM params p
    WHERE j.id = p.id
    RETURNING j.status, {row_routed_queue_sql("j")} AS queue
)
SELECT pg_notify($6, q) FROM (SELECT DISTINCT queue AS q FROM fixed WHERE status = 'pending') AS queues""",
            # ── Read SQL templates ─────────────────────────────────────
            get_job=f"""\
SELECT * FROM "{s}".jobs WHERE id = $1""",
            # Same shape as get_job against the archive tier: the client
            # read's jobs-then-archive fallback probes this only
            # when the hot read misses, so an archived id answers instead of
            # reading as missing. jobs_archive mirrors every jobs column plus
            # the archive-only archived_at/expire_at stamps (see
            # _JOBS_COLUMNS_CSV in worker/_leader_shared.py), so the row ->
            # JobRow conversion is the hot table's.
            get_archived_job=f"""\
SELECT * FROM "{s}".jobs_archive WHERE id = $1""",
            get_attempts=f"""\
SELECT * FROM "{s}".job_attempts WHERE job_id = $1 ORDER BY attempt""",
            # Same shape as get_attempts against the archive tier: the client
            # read's hot-then-archive fallback probes this only
            # when the hot read comes back empty, so an archived job's moved
            # attempt history answers instead of reading as never-happened.
            # job_attempts_archive mirrors every job_attempts column (the
            # prune CTE's _JOB_ATTEMPTS_COLUMNS_CSV), so the row ->
            # AttemptRow conversion is the hot table's.
            get_archived_attempts=f"""\
SELECT * FROM "{s}".job_attempts_archive WHERE job_id = $1 ORDER BY attempt""",
            poll_cancel_flags=POLL_CANCEL_FLAGS_SQL.format(schema=s),
            # ── Dispatch SQL templates ─────────────────────────────────
            dispatch_strict_fifo=DISPATCH_STRICT_FIFO_SQL.format(schema=s),
            dispatch_round_robin=DISPATCH_ROUND_ROBIN_SQL.format(schema=s),
            dispatch_claimable_probe=DISPATCH_CLAIMABLE_PROBE_SQL.format(schema=s),
            dispatch_strict_fifo_cursor=DISPATCH_STRICT_FIFO_CURSOR_SQL.format(schema=s),
            dispatch_claimable_probe_cursor=DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL.format(schema=s),
            # ── Static read SQL ────────────────────────────────────────
            get_events=f"""\
SELECT id AS event_id, job_id, occurred_at, kind, detail
FROM "{s}".job_events
WHERE job_id = $1
ORDER BY occurred_at, event_id""",
            poll_reclaim_events=f"""\
-- Trailing-watermark filter, NOT a snapshot/xact-id predicate.
-- A per-row transaction-id check against pg_snapshot_xmin() is
-- insufficient: an uncommitted sibling row is invisible under MVCC to
-- this SELECT no matter what predicate is used, so no boundary computed
-- only over *visible* rows can ever detect (or bound) it, this was
-- verified to still lose events under an inverted allocation order
-- (a transaction that commits first can hold a lower transaction id but
-- a HIGHER event_id than one still open with a LOWER event_id).
--
-- id (bigserial nextval) and occurred_at (clock_timestamp()) are stamped
-- by the same INSERT statement, so they are co-monotonic: an earlier id
-- has an earlier-or-equal occurred_at, provided the two volatile calls
-- do not interleave across concurrent transactions within a single
-- INSERT (Postgres gives no such atomicity; the window is nanosecond-
-- scale, see taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY).  Only
-- rows older than
-- RECLAIM_EVENT_VISIBILITY_DELAY are returned: by the time a row clears
-- that margin, any transaction that could have inserted a still-lower
-- id has had at least as long to commit, so it must have either
-- committed (and is returned, correctly ordered, in this or an earlier
-- poll) or aborted (permanently gone).  See
-- taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY for the bound this
-- assumes on writer transaction duration.
--
-- The held-back ceiling (the `id < COALESCE(...)` arm) is what keeps the
-- margin's wall stamp from becoming a SKIP under clock skew.  The margin
-- measures "is this row old enough" from occurred_at, but occurred_at is
-- stamped by clock_timestamp(), which an NTP correction can step BACK
-- mid-transaction: two rows in one commit can then carry an INVERTED
-- (occurred_at, id) pair -- the earlier-id row stamped LATER (its true
-- time) than the higher-id row beside it (stamped before the
-- correction, so its stamp reads far older than it really is).  With
-- only the per-row age filter, the poll serves the higher-id row the
-- moment it is visible, the consumer's cursor advances past the
-- lower-id row's id, and that row is then unreachable to `id > $1`
-- forever: a silently missed reclaim, the exact failure mode the
-- watermark exists to prevent, now reachable without any slow writer.
-- The ceiling caps the returned ids strictly below the LOWEST
-- still-held-back matching row above the cursor, so a row whose
-- neighbour's stamp lies can only be delayed (until the margin clears
-- against its own stamp), never skipped; rows the ceiling withholds
-- come back in a later poll, id order preserved, the cursor never
-- advances past an unserved row.  Under co-monotone stamps (no step-
-- back) the held-back rows are the recent tail of the id space and the
-- ceiling is exactly the plain no-ceiling behavior.  The subquery repeats the
-- partial index's verbatim predicate (01.00.02_01) so the planner
-- confines the min() walk to job_events_reclaim_idx, an ascending scan
-- from the cursor that stops at the first held-back row.
SELECT id AS event_id, job_id, occurred_at, kind, detail
FROM "{s}".job_events
WHERE kind = 'state_change'
  AND (detail->>'reason') = 'lock_expired'
  AND id > $1
  AND occurred_at < clock_timestamp() - $3::interval
  AND id < COALESCE((
        SELECT min(held.id)
        FROM "{s}".job_events held
        WHERE held.kind = 'state_change'
          AND (held.detail->>'reason') = 'lock_expired'
          AND held.id > $1
          AND held.occurred_at >= clock_timestamp() - $3::interval
      ), 9223372036854775807::bigint)
ORDER BY id ASC
LIMIT $2""",
            # The general lifecycle-event cursor (see _poll_job_events_sql):
            # the same trailing watermark and held-back ceiling as the
            # reclaim outbox above, without its kind/reason slice, so every
            # event kind is readable forward by primary key. Two renders: the
            # jobs join exists only for the actor/queue filters, confined to
            # the bounded page.
            poll_job_events=_poll_job_events_sql(s, resolve_job_attributes=False),
            poll_job_events_with_actor_queue_filter=_poll_job_events_sql(
                s, resolve_job_attributes=True
            ),
            # Startup anchor: newest eligible id below the lowest held-back
            # id, raised to the prune horizon. The ceiling prevents a clock
            # step-back from leaving an inverted lower-id row behind forever.
            # Each union arm repeats its slice's partial-index predicate so
            # PostgreSQL/TimescaleDB scans only in-margin rows. The stable
            # statement_timestamp() cutoff is indexable and slightly earlier
            # than clock_timestamp(), making the held set conservatively larger.
            # Aggregating outside the union avoids a min() rewrite into an
            # id-ordered full-log walk; the anchor itself remains a bounded
            # backward primary-key scan. One statement gives one snapshot;
            # GREATEST/COALESCE handle a missing prune row or empty log.
            latest_event_id=f"""\
SELECT COALESCE(GREATEST(
           (SELECT id
            FROM "{s}".job_events
            WHERE occurred_at < clock_timestamp() - $1::interval
              AND id < COALESCE(
                    (SELECT min(held.id)
                     FROM (SELECT id FROM "{s}".job_events
                            WHERE occurred_at >= statement_timestamp() - $1::interval
                              AND NOT (kind = 'state_change'
                                       AND COALESCE(detail->>'reason', '') = 'lock_expired')
                           UNION ALL
                           SELECT id FROM "{s}".job_events
                            WHERE occurred_at >= statement_timestamp() - $1::interval
                              AND kind = 'state_change'
                              AND (detail->>'reason') = 'lock_expired') AS held),
                    9223372036854775807::bigint)
            ORDER BY id DESC
            LIMIT 1),
           (SELECT pruned_through_id FROM "{s}".job_events_prune_state WHERE singleton = true)
       ), 0) AS latest_event_id""",
            check_reclaim_visibility_risk=f"""\
-- Diagnostic only (see LongRunningJobEventsWriter): a proxy signal for
-- "poll_reclaim_events' visibility-delay assumption may currently be
-- violated", any transaction holding a lock on job_events for longer
-- than the margin is a candidate cause (lock contention, an overloaded
-- scan, a stalled/GC-paused worker, an oversized batch). Not proof of an
-- actual miss: this cannot see whether that transaction will insert a
-- job_events row at all, only that it has held the table open unusually
-- long. Excludes this query's own backend.
-- The ::float8 cast matters: EXTRACT returns numeric, which asyncpg
-- hands back as Decimal, but LongRunningJobEventsWriter.xact_age_seconds
-- is a float, and Decimal is not JSON-serializable for the monitoring
-- loop this diagnostic feeds.
SELECT DISTINCT ON (a.pid) a.pid, a.xact_start,
       EXTRACT(EPOCH FROM (statement_timestamp() - a.xact_start))::float8 AS xact_age_seconds
FROM pg_locks l
JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.database = a.datid
  AND a.datname = current_database()
  AND l.relation = '"{s}".job_events'::regclass
  AND l.locktype = 'relation'
  AND a.pid != pg_backend_pid()
  AND a.xact_start < statement_timestamp() - $1::interval
ORDER BY a.pid""",
            # The event-prune watermark (migration 01.00.20_02): the highest
            # job_events id any retention deleter has committed a delete below-or-at.
            # Both event streams' transports compare the consumer's persisted cursor
            # against this on every poll and fail visible (EventRetentionGapError)
            # when the cursor sits strictly behind it, instead of silently skipping
            # to live over events retention deleted before they were delivered. The
            # row ships at 0 from the migration, so a fleet that never pruned reads
            # 0 and no cursor can sit behind it: the signal arms itself with the
            # first delete, never before.
            event_prune_watermark=f"""\
SELECT pruned_through_id FROM "{s}".job_events_prune_state WHERE singleton = true""",
            count_pending_jobs=(
                f'SELECT actor, count(*)::int AS cnt FROM "{s}".jobs '
                f"WHERE actor = ANY($1::text[]) "
                f"AND status IN ('pending', 'scheduled') "
                f"GROUP BY actor"
            ),
            # The drain monitor's occupancy read: non-terminal rows whose
            # EFFECTIVE routing queue is one of the consumed queues, so a
            # worker polling --until-idle sees every row it will actually be
            # served and neither shuts down early nor waits on label ghosts.
            # Disjoint provenance arms preserve that exact routing law
            # without filtering a fleet-wide live-index walk: override and
            # producer rows seek their queue keys, configured assignments
            # drive per-actor seeks, and an assignment without actor_config
            # falls back to its placement label. Producer/fallback rows split
            # pending+scheduled from running so each side rides its partial
            # queue index. The arms are mutually exclusive, so UNION ALL
            # cannot double-count a row.
            count_active_jobs=(
                f"SELECT count(*)::int FROM ("
                f'SELECT 1 FROM "{s}".jobs j '
                f"WHERE j.queue_override = ANY($1::text[]) "
                f"AND j.status IN ('pending', 'scheduled', 'running') "
                f"UNION ALL "
                f'SELECT 1 FROM "{s}".jobs j '
                f"WHERE j.queue = ANY($1::text[]) "
                f"AND j.queue_override IS NULL AND NOT j.assignment_routed "
                f"AND j.status IN ('pending', 'scheduled') "
                f"UNION ALL "
                f'SELECT 1 FROM "{s}".jobs j '
                f"WHERE j.queue = ANY($1::text[]) "
                f"AND j.queue_override IS NULL AND NOT j.assignment_routed "
                f"AND j.status = 'running' "
                f"UNION ALL "
                f'SELECT 1 FROM "{s}".actor_config ac '
                f'CROSS JOIN LATERAL (SELECT 1 FROM "{s}".jobs j '
                f"WHERE j.actor = ac.actor "
                f"AND j.assignment_routed AND j.queue_override IS NULL "
                f"AND j.status IN ('pending', 'scheduled', 'running')) j "
                f"WHERE ac.queue = ANY($1::text[]) "
                f"UNION ALL "
                f'SELECT 1 FROM "{s}".jobs j '
                f'LEFT JOIN "{s}".actor_config ac ON ac.actor = j.actor '
                f"WHERE j.queue = ANY($1::text[]) "
                f"AND j.assignment_routed AND j.queue_override IS NULL "
                f"AND ac.actor IS NULL "
                f"AND j.status IN ('pending', 'scheduled') "
                f"UNION ALL "
                f'SELECT 1 FROM "{s}".jobs j '
                f'LEFT JOIN "{s}".actor_config ac ON ac.actor = j.actor '
                f"WHERE j.queue = ANY($1::text[]) "
                f"AND j.assignment_routed AND j.queue_override IS NULL "
                f"AND ac.actor IS NULL AND j.status = 'running'"
                f") active"
            ),
            # ── the backpressure read ───────────────────────────
            # The depth half: grouped by the queue that will dispatch each
            # row over exactly the statuses the admission cap counts
            # (enqueue_max_pending_count's pending+scheduled). Four disjoint
            # provenance arms implement the shared routing law while keeping
            # the requested queues as index-level queue/actor conditions;
            # filtering one effective-routing expression would instead walk
            # every queue's live backlog on each backpressure call. A missing
            # queue reads 0 client-side.
            count_pending_jobs_by_queue=(
                f"SELECT queue, sum(cnt)::int AS cnt FROM ("
                f'SELECT j.queue_override AS queue, count(*)::int AS cnt FROM "{s}".jobs j '
                f"WHERE j.queue_override = ANY($1::text[]) "
                f"AND j.status IN ('pending', 'scheduled') "
                f"GROUP BY j.queue_override "
                f"UNION ALL "
                f'SELECT j.queue, count(*)::int FROM "{s}".jobs j '
                f"WHERE j.queue = ANY($1::text[]) "
                f"AND j.queue_override IS NULL AND NOT j.assignment_routed "
                f"AND j.status IN ('pending', 'scheduled') "
                f"GROUP BY j.queue "
                f"UNION ALL "
                f'SELECT ac.queue, j.cnt FROM "{s}".actor_config ac '
                f'CROSS JOIN LATERAL (SELECT count(*)::int AS cnt FROM "{s}".jobs j '
                f"WHERE j.actor = ac.actor "
                f"AND j.assignment_routed AND j.queue_override IS NULL "
                f"AND j.status IN ('pending', 'scheduled')) j "
                f"WHERE ac.queue = ANY($1::text[]) AND j.cnt > 0 "
                f"UNION ALL "
                f'SELECT j.queue, count(*)::int FROM "{s}".jobs j '
                f'LEFT JOIN "{s}".actor_config ac ON ac.actor = j.actor '
                f"WHERE j.queue = ANY($1::text[]) "
                f"AND j.assignment_routed AND j.queue_override IS NULL "
                f"AND ac.actor IS NULL "
                f"AND j.status IN ('pending', 'scheduled') "
                f"GROUP BY j.queue"
                f") routed GROUP BY queue"
            ),
            # The fan-out half: the parent's pending children, exact (the
            # parent_id ledger, 01.00.23_01) - grouped by each child's
            # effective routing queue (the shared expression, so the
            # snapshot can attribute each queue's own children to its
            # depth and only the outside children to the fan-out inflow).
            # Served by the partial index jobs_parent_pending_idx (the
            # count's quals repeat its predicate verbatim, the
            # actor_config join a per-row primary-key lookup); the walk
            # grows with the child population only, never with the hot
            # table. no join to the parent row: a purged parent's pending
            # children are a defined, harmless state (plain column, no
            # FK).
            count_pending_children_by_queue=(
                f"SELECT {live_queue} AS queue, count(*)::int AS cnt "
                f'FROM "{s}".jobs j '
                f'LEFT JOIN "{s}".actor_config ac ON ac.actor = j.actor '
                f"WHERE j.parent_id = $1 "
                f"AND j.status IN ('pending', 'scheduled') "
                f"GROUP BY {live_queue}"
            ),
            # The root-tree liveness read: the expression equality, the marker
            # existence check, and the byte-length guard are exactly the
            # partial predicate jobs_active_root_descendants_idx declares
            # (01.00.54_01), so the planner serves this from that index and the
            # LIMIT 1 stops at the first live descendant. The byte length is
            # redundant for the result - a value equal to a 36-byte job id is
            # itself 36 bytes - and repeated so the planner can prove the
            # partial index applies; the read never matches a non-lineage
            # legacy string. The marker key is the library's reserved lineage
            # key and the status list is the state machine's own non-terminal
            # set, so the in-memory twin applies the same two data conjuncts.
            has_active_descendants=(
                f'SELECT 1 FROM "{s}".jobs '
                f"WHERE (metadata->>'{ROOT_JOB_ID_METADATA_KEY}') = $1 "
                f"AND metadata ? '{ROOT_JOB_ID_METADATA_KEY}' "
                f"AND octet_length(metadata->>'{ROOT_JOB_ID_METADATA_KEY}') = 36 "
                f"AND status IN ({_ACTIVE_STATUS_SQL_LIST}) "
                f"LIMIT 1"
            ),
            # One row per actor, the client-side capacity cache reads the
            # whole table at most once per TTL window per process.
            list_actor_max_pending=f'SELECT actor, max_pending FROM "{s}".actor_config',
            list_actor_queues=f'SELECT actor, queue FROM "{s}".actor_config',
            list_actor_snapshots=(
                f"SELECT actor, queue, max_pending, default_priority, actor_tags "
                f'FROM "{s}".actor_config'
            ),
            # ── the queue-summary operational read ─────────────────────
            # Per-queue live depth, merged with every configured queue row
            # (a paused or capped queue with no backlog must still appear)
            # Snapshot-start clock plus the two clock-sensitive scalars for
            # queue_summary, executed first inside the REPEATABLE READ READ
            # ONLY transaction so captured_at marks the instant the snapshot is
            # established (matching list_workers_fleet). The due age is an
            # index range over jobs_scheduled_wake_idx (scheduled_at <= now)
            # and the expired count is an index range over
            # jobs_running_lock_expires_idx (lock_expires_at < now), so neither
            # is a post-scan FILTER over the live statuses, and no terminal row
            # is touched. A missing scheduled row leaves the age NULL, which
            # the caller maps to None. expired_lease_jobs intentionally counts
            # every running row past lock_expires_at, including cancel-in-flight
            # rows — distinct from the taskq.jobs.running.lease_expired
            # actionable-zombie gauge, which excludes in-flight cancellations
            # within the cancel grace ladder.
            queue_summary_scalars=f"""\
WITH clock AS (
    SELECT statement_timestamp() AS ts
),
due AS (
    SELECT (SELECT ts FROM clock) - min(scheduled_at) AS oldest_due
    FROM "{s}".jobs
    WHERE status = 'scheduled'
      AND scheduled_at <= (SELECT ts FROM clock)
),
expired AS (
    SELECT count(*)::int AS expired_lease_jobs
    FROM "{s}".jobs
    WHERE status = 'running'
      AND lock_expires_at < (SELECT ts FROM clock)
)
SELECT (SELECT ts FROM clock) AS captured_at,
       extract(epoch FROM d.oldest_due)::float8 AS oldest_due_age_seconds,
       e.expired_lease_jobs
FROM due d
CROSS JOIN expired e""",
            # Fleet totals plus paused-first bounded per-queue page from one
            # materialized live-status aggregation pass, avoiding a duplicate
            # walk of the live backlog. Each UNION ALL leg repeats one live
            # status's predicate so it walks only that status's index range
            # (jobs_dispatch_idx serves the pending leg; the scheduled and
            # running legs take the cheapest index over their status range).
            # Every live leg resolves the shared effective routing
            # expression (override first, then the actor's assignment, then
            # the label) so one queue row's pending, scheduled, and running
            # counts describe the same routing population. Terminal rows are
            # never read. Row 0 (is_total = true) carries fleet-wide
            # pending/scheduled/running sums across every live queue; the
            # remaining rows (capped at $1 = limit + 1) carry the
            # paused-first page ordered with C collation so ties match Python's
            # codepoint ordering on every database, including numeric ICU
            # locales.
            queue_summary_queues=f"""\
WITH per_queue AS MATERIALIZED (
    SELECT queue,
           sum(pending)::int AS pending,
           sum(scheduled)::int AS scheduled,
           sum(running)::int AS running
    FROM (
        SELECT {live_queue} AS queue, count(*)::int AS pending,
               0::int AS scheduled, 0::int AS running
        FROM "{s}".jobs j
        LEFT JOIN "{s}".actor_config ac ON ac.actor = j.actor
        WHERE j.status = 'pending'
        GROUP BY {live_queue}
        UNION ALL
        SELECT {live_queue}, 0::int, count(*)::int, 0::int
        FROM "{s}".jobs j
        LEFT JOIN "{s}".actor_config ac ON ac.actor = j.actor
        WHERE j.status = 'scheduled'
        GROUP BY {live_queue}
        UNION ALL
        SELECT {live_queue}, 0::int, 0::int, count(*)::int
        FROM "{s}".jobs j
        LEFT JOIN "{s}".actor_config ac ON ac.actor = j.actor
        WHERE j.status = 'running'
        GROUP BY {live_queue}
    ) legs
    GROUP BY queue
),
totals AS (
    SELECT coalesce(sum(pending), 0)::int AS pending,
           coalesce(sum(scheduled), 0)::int AS scheduled,
           coalesce(sum(running), 0)::int AS running
    FROM per_queue
),
configured AS (
    SELECT name AS queue, (paused_at IS NOT NULL) AS paused, max_concurrent
    FROM "{s}".queues
),
paged AS (
    SELECT coalesce(p.queue, c.queue) AS queue,
           coalesce(p.pending, 0)::int AS pending,
           coalesce(p.scheduled, 0)::int AS scheduled,
           coalesce(p.running, 0)::int AS running,
           coalesce(c.paused, false) AS paused,
           c.max_concurrent
    FROM per_queue p
    FULL OUTER JOIN configured c ON c.queue = p.queue
    ORDER BY coalesce(c.paused, false) DESC, coalesce(p.queue, c.queue) COLLATE "C" ASC
    LIMIT $1
)
SELECT is_total, queue, pending, scheduled, running, paused, max_concurrent
FROM (
    SELECT true AS is_total,
           NULL::text AS queue,
           pending,
           scheduled,
           running,
           false AS paused,
           NULL::int AS max_concurrent
    FROM totals
    UNION ALL
    SELECT false AS is_total,
           queue,
           pending,
           scheduled,
           running,
           paused,
           max_concurrent
    FROM paged
) combined
ORDER BY is_total DESC, paused DESC, queue COLLATE "C" ASC""",
            # The fleet half of the worker-fleet read, and the one place the
            # snapshot's clock is read: statement_timestamp() is STABLE, so the
            # liveness comparison is constant-folded once per statement and the
            # page can be classified against this same instant instead of
            # drifting by its own statement start. count(*) FILTER reads the
            # whole workers table by design: the registered fleet is a small,
            # bounded population (one row per live process plus the stale
            # registrations a wedge leaves behind), never a backlog. The leader
            # verdict applies the admin worker pages' own rule, through the
            # singleton primary key: the holder's expiry when it wrote one (the
            # instant its peers act on), otherwise its ping inside the window
            # (the only signal a pre-lease pod leaves). Liveness compares the
            # timestamp age as numeric seconds rather than subtracting a
            # caller-sized interval, so large valid windows cannot overflow
            # PostgreSQL's interval representation.
            list_workers_fleet=f"""\
WITH clock AS (
    SELECT statement_timestamp() AS ts
),
leader AS (
    SELECT CASE
               WHEN ml.expires_at IS NOT NULL THEN ml.expires_at >= (SELECT ts FROM clock)
               ELSE extract(epoch FROM ((SELECT ts FROM clock) - ml.last_seen_at)) < $1
           END AS has_live_leader
    FROM "{s}".maintenance_leader ml
    WHERE ml.singleton = true
)
SELECT (SELECT ts FROM clock) AS captured_at,
       count(*) FILTER (
           WHERE extract(epoch FROM ((SELECT ts FROM clock) - w.last_seen_at)) < $1
       )::int AS active_count,
       count(*) FILTER (
           WHERE extract(epoch FROM ((SELECT ts FROM clock) - w.last_seen_at)) >= $1
       )::int AS stale_count,
       coalesce((SELECT has_live_leader FROM leader), false) AS has_live_leader
FROM "{s}".workers w""",
            # The page half: $1 is the instant the fleet statement captured,
            # so a worker sitting exactly on the window boundary classifies the
            # same way in the page and in the counts; $2 is the window; $3 is
            # limit + 1 so truncation is exact without materialising an
            # unbounded worker list. Freshest first is the cap's meaning: the
            # page keeps the live fleet and truncates the stale corpses a wedge
            # leaves behind. id breaks last_seen_at ties so truncation is
            # deterministic. The per-worker running count is one seek per
            # returned worker over jobs_locked_by_worker_running_idx (the
            # status predicate repeated so the partial index matches verbatim),
            # never a walk of terminal jobs. The leader join is a one-row
            # primary-key lookup: maintenance_leader has no index on worker_id,
            # so joining the table directly per worker would be a scan.
            list_workers_page=f"""\
WITH leader AS (
    SELECT worker_id FROM "{s}".maintenance_leader WHERE singleton = true
),
paged AS (
    SELECT w.id AS worker_id,
           w.hostname,
           w.pid,
           w.queues,
           w.started_at,
           w.last_seen_at,
           w.worker_label,
           extract(epoch FROM ($1::timestamptz - w.last_seen_at)) < $2 AS is_alive,
           extract(epoch FROM ($1::timestamptz - w.last_seen_at))::float8
               AS last_seen_age_seconds
    FROM "{s}".workers w
    ORDER BY w.last_seen_at DESC, w.id DESC
    LIMIT $3
)
SELECT p.worker_id,
       p.hostname,
       p.pid,
       p.queues,
       p.started_at,
       p.last_seen_at,
       p.worker_label,
       p.is_alive,
       (leader.worker_id IS NOT NULL) AS is_leader,
       p.last_seen_age_seconds,
       coalesce(r.running_jobs, 0) AS running_jobs
FROM paged p
LEFT JOIN leader ON leader.worker_id = p.worker_id
LEFT JOIN LATERAL (
    SELECT count(*)::int AS running_jobs
    FROM "{s}".jobs j
    WHERE j.locked_by_worker = p.worker_id AND j.status = 'running'
) r ON true
ORDER BY p.last_seen_at DESC, p.worker_id DESC""",
            # ── Admin operations ───────────────────────────────────────
            # Monotonic attempt: admin-retry must leave the attempt counter at
            # its spent value and raise the ceiling instead. Resetting to 0
            # made the re-dispatch revisit the spent epoch's numbers (dispatch
            # claims at attempt + 1, so a reset row climbs back through every
            # spent number), and the next attempt-row INSERT collided on
            # job_attempts_pkey (job_id, attempt), a data defect the
            # consumer's terminal-write infra family misclassified as transient,
            # stranding the row running with every reclaim cycle dying on the
            # same spent key. attempt is therefore not assigned here: the re-run
            # climbs to fresh numbers and every attempt-row write lands on a
            # fresh key. The ceiling raise
            # opens the budget gates (the reclaim sweep's re-pend branch,
            # the terminal arms) for at least one fresh execution, while a
            # mid-budget re-run keeps its remaining budget (greatest is a
            # no-op there); the least cap is the smallint max_attempts
            # discipline, and when the cap binds (attempt already at
            # 32767) the gate cannot open, so the retry is refused and the
            # row stays terminal instead of re-pending a row whose next
            # claim would overflow the smallint attempt column and poison
            # the whole claim batch.
            #
            # The reopened CTE is the batch-status reconciliation for the
            # completed-batch membership lie: retry_job re-pends a failed/
            # crashed/cancelled member with no batch awareness, and every
            # batch-status writer guards on status = 'active' (complete_batch,
            # abort_batch, the leader's complete_stale_batches), so a
            # terminal batch row sitting over re-pended membership was
            # unreconcilable by any of them -- the row claimed an outcome its
            # membership contradicted, and wait_for_batch snoozed on it
            # forever. The reopen runs in the retry's own transaction: the
            # moment a member becomes non-terminal again, a terminal
            # ('complete'/'aborted') batch row returns to 'active' with its
            # completed_at cleared, so the ordinary guards re-engage (a later
            # complete_batch or the stale-batch sweep re-arbitrates against
            # the live membership, and an operator abort can again be
            # recorded). metadata.batch_id marks membership only -- the
            # finalizer is deliberately not stamped (enqueue_batch_atomic's
            # deadlock-prevention doctrine) -- so a finalizer retry reopens
            # nothing. Guarded on the terminal statuses, the reopen is
            # idempotent: a second retry of an already-'active' batch's member
            # is a no-op here.
            retry_job=f"""\
WITH retried AS (
    UPDATE "{s}".jobs
    SET status = 'pending',
        max_attempts = LEAST(GREATEST(max_attempts, attempt + 1), 32767),
        -- An operator hand-back routes by the actor's current
        -- assignment, not by the label the row was first placed under
        -- (the routing contract in taskq/backend/_dispatch_sql.py).
        -- This holds for a row terminalized before it was ever claimed
        -- too: the retry is the deliberate re-pend, so a job cancelled
        -- while pending and retried after its actor moved reaches the
        -- target queue's consumers instead of stranding on the retired
        -- source queue.
        assignment_routed = true,
        cancel_phase = 0,
        cancel_requested_at = NULL,
        error_class = NULL,
        error_message = NULL,
        error_traceback = NULL,
        scheduled_at = clock_timestamp(),
        -- An already-elapsed schedule_to_close is a spent epoch's
        -- artifact, the same class as finished_at/result: dispatch's own
        -- claim predicate refuses any row whose deadline has passed
        -- (_dispatch_sql.py admits only schedule_to_close IS NULL OR
        -- schedule_to_close > now), so re-pending with the stale deadline
        -- intact hands back a row no worker can ever claim, the
        -- operator's Retry reports success and the next deadline-sweep
        -- tick silently re-fails the job. Clear the deadline only when it
        -- has already elapsed; a still-future one survives, preserving
        -- the operator's original budget intent for an in-window retry.
        -- (NULL <= clock_timestamp() is NULL, so an unset deadline falls
        -- through to the ELSE and stays unset.)
        schedule_to_close = CASE
            WHEN schedule_to_close <= clock_timestamp() THEN NULL
            ELSE schedule_to_close
        END,
        finished_at = NULL,
        result = NULL,
        result_size_bytes = NULL,
        result_expires_at = NULL,
        -- Manual re-arm defensive strip: clear stale episode keys (reservation,
        -- caller-held-page mark on workflow nodes only, park markers, terminal
        -- fences, and cooperative cancel marks) so the re-armed row starts cleanly.
        metadata = (CASE WHEN {CALLER_EMIT_HOLD_ROW_SQL}
                         THEN metadata - 'wf_caller_emit_hold'
                         ELSE metadata END)
            - 'wf_emit_reservation'
            - 'blocking_reason' - 'wf_deferral' - 'wf_emit_backpressure'
            - 'wf_not_draining'
            - 'cancel_phase' - 'peer_cancel'
    WHERE id = $1
      -- THE OWNERSHIP PARTITION: a workflow graph node or `__flow__` root is
      -- the workflow retry door's to re-arm. A generic re-pend here would skip
      -- the root FOR UPDATE serialization, the closure/barrier reopen, the
      -- failed_parent clear, the prior-epoch settlement, and the run_epoch
      -- advance -- so the node comes back pending while its run still counts
      -- it settled, or the dispatch root-existence fence refuses it forever.
      -- The loop escalation row stays generic (its dispatch exemption is
      -- inside the root-existence fence), as do wf_after_terminal_effect
      -- leaves and vanilla rows carrying a coincidental metadata.flow_id.
      AND NOT {WORKFLOW_RETRY_EXCLUDED_ROW_SQL}
      -- An operator re-run is "run this again", so every state a job can
      -- come to rest in is a valid source, including 'succeeded' (the
      -- replay path after a bad deploy: the status records that the actor
      -- returned without raising, never that the result was right) and
      -- 'abandoned' (a deploy interrupted the job; it did not fail, and
      -- it is the state most likely to need a manual re-run).
      --
      -- 'running' is the one exclusion, and it is a correctness
      -- constraint rather than a policy choice: re-pending a row while
      -- an attempt is live races that attempt's terminal write, and the
      -- job can execute twice concurrently. The pending/scheduled states
      -- are excluded because the job is already queued to run, there is
      -- nothing to put back, and re-pending would discard its place in
      -- the dispatch order and its remaining budget.
      AND status NOT IN ('running', 'pending', 'scheduled')
      -- The retry must leave the row budget-eligible: the raised ceiling
      -- has to exceed the spent attempt. It always does except at the
      -- smallint bound (attempt = 32767), where raising is impossible --
      -- refuse there rather than re-pend an unclaimable-without-overflow
      -- row.
      AND LEAST(GREATEST(max_attempts, attempt + 1), 32767) > attempt
    RETURNING id, metadata->>'batch_id' AS batch_id
),
reopened AS (
    UPDATE "{s}".batches
    SET status = 'active', completed_at = NULL
    WHERE id = (SELECT batch_id::uuid FROM retried WHERE batch_id IS NOT NULL)
      AND status IN ('complete', 'aborted')
    RETURNING id
)
SELECT id, batch_id, EXISTS (SELECT 1 FROM reopened) AS reopened_batch FROM retried""",
            # The retry's cold diagnostic: runs ONLY when the guarded UPDATE
            # matched no row, on the same connection and transaction, so the
            # classification stays beside the write arbiter without another
            # checkout. It projects the partition rather than re-deciding it in
            # Python, the same shape cancel_request's template takes; ``flow_ref``
            # falls back to the root's own id for a ``__flow__`` root carrying no
            # metadata link.
            retry_refusal_diagnostic=f"""\
SELECT step_key,
       COALESCE(metadata->>'flow_id', id::text) AS flow_ref,
       {WORKFLOW_RETRY_EXCLUDED_ROW_SQL} AS is_workflow_excluded
FROM "{s}".jobs WHERE id = $1""",
            # The operator snooze (Backend.snooze_job / snooze_job_with_conn).
            # One statement for the whole verb: it locks the row, classifies
            # every eligibility condition, reschedules when the verdict is
            # clear, and appends the state_change event that records why, who
            # and until when. Keeping the classification inside the same
            # statement as the write is what makes a refusal and a reschedule
            # mutually exclusive by construction (no read-then-write window a
            # concurrent claim or cancel can slip through), and keeping the
            # event in it is what guarantees no deferral lands unrecorded.
            #
            # The refusal precedence is the OperatorSnoozeRefusal docstring's
            # order, restated here as the CASE's arm order: terminal, running,
            # join-wait, workflow-owned, cancelling, deadline, already scheduled
            # later. A row failing several conditions always reports the same
            # one on both backends.
            #
            # candidate_at is computed ONCE in the bounds CTE from a single
            # clock_timestamp(), and every comparison below (the deadline guard,
            # the monotonic guard, the written scheduled_at) reads that one
            # instant. Evaluating clock_timestamp() per reference would let the
            # deadline guard pass while the written instant landed past it.
            snooze_job=f"""\
WITH params AS (
    SELECT $1::uuid AS job_id,
           $2::text AS operator_subject,
           $3::int AS requested_delay_seconds,
           $4::text AS operator_reason,
           -- The non-consuming deferral floor every TaskQ deferral obeys
           -- (mark_snoozed's params comment): a zero or negative delay would
           -- park the job at the head of the dispatch order, instantly
           -- re-claimable. The HTTP boundary already refuses out-of-window
           -- values; this keeps a direct backend caller on the same floor.
           GREATEST($3::int * interval '1 second', {MIN_DEFERRAL_INTERVAL_SQL}) AS effective_delay,
           clock_timestamp() AS now_ts
),
bounds AS (
    SELECT job_id,
           operator_subject,
           requested_delay_seconds,
           operator_reason,
           effective_delay,
           now_ts + effective_delay AS candidate_at,
           EXTRACT(EPOCH FROM effective_delay)::int AS effective_delay_seconds
    FROM params
),
locked AS (
    -- FOR UPDATE is the serialization gate: a concurrent claim, cancel or
    -- terminal write either commits before this snapshot (and the verdict
    -- below sees its result) or waits for this transaction, so the verdict
    -- and the update can never straddle a state change.
    SELECT j.id,
           j.status,
           j.scheduled_at,
           j.schedule_to_close,
           j.cancel_phase,
           j.cancel_requested_at,
           j.deps_pending,
           {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL} AS is_workflow_excluded
    FROM "{s}".jobs j
    WHERE j.id = (SELECT job_id FROM bounds)
    FOR UPDATE
),
verdict AS (
    SELECT l.*,
           b.candidate_at,
           b.effective_delay,
           b.effective_delay_seconds,
           b.requested_delay_seconds,
           CASE
               WHEN l.status NOT IN ('pending', 'scheduled', 'running') THEN 'terminal'
               WHEN l.status = 'running' THEN 'running'
               WHEN l.deps_pending > 0 THEN 'deps_pending'
               WHEN l.is_workflow_excluded THEN 'workflow'
               WHEN l.cancel_phase <> 0 OR l.cancel_requested_at IS NOT NULL THEN 'cancelling'
               WHEN l.schedule_to_close IS NOT NULL AND b.candidate_at > l.schedule_to_close THEN 'deadline'
               WHEN l.status = 'scheduled' AND l.scheduled_at >= b.candidate_at THEN 'already_deferred_later'
               ELSE NULL
           END AS refusal
    FROM locked l CROSS JOIN bounds b
),
updated AS (
    UPDATE "{s}".jobs j
    -- Only the schedule moves. The operator verb deliberately leaves
    -- snooze_count (the actor-visible record of an actor's own Snooze) and
    -- assignment_routed (a producer-placed pending row still routes by its
    -- queue label) untouched: neither is this verb's state to rewrite.
    SET status = 'scheduled',
        scheduled_at = v.candidate_at
    FROM verdict v
    WHERE j.id = v.id
      AND v.refusal IS NULL
      -- The deferral window, in SQL as well as at the Python boundary:
      -- the floor above cannot fall below MIN_DEFERRAL_INTERVAL, the ceiling
      -- is the shortest window a single admin request may ask for.
      AND v.effective_delay BETWEEN {MIN_DEFERRAL_INTERVAL_SQL} AND {_ADMIN_SNOOZE_MAX_INTERVAL_SQL}
    RETURNING j.id, OLD.status AS from_status, NEW.scheduled_at AS new_scheduled_at
),
evt AS (
    INSERT INTO "{s}".job_events (job_id, occurred_at, kind, detail)
    SELECT u.id,
           clock_timestamp(),
           'state_change',
           jsonb_build_object(
               'from_state', u.from_status,
               'to_state', 'scheduled',
               'reason', '{ADMIN_SNOOZE_EVENT_REASON}',
               'requested_delay_seconds', b.requested_delay_seconds,
               'effective_delay_seconds', b.effective_delay_seconds,
               'scheduled_at', u.new_scheduled_at,
               'operator_reason', b.operator_reason,
               'principal_subject', b.operator_subject
           )
    FROM updated u CROSS JOIN bounds b
)
-- The verdict row is the answer even when nothing was written, so a refusal
-- reaches the caller instead of an indistinguishable empty result. An empty
-- result means no live row carries the id. Only ``already_deferred_later``
-- carries an instant (where the job already sits); every other refusal has no
-- meaningful target, so it reports NULL rather than a spent epoch's stamp.
SELECT v.refusal,
       CASE WHEN v.refusal = 'already_deferred_later' THEN v.scheduled_at END
           AS current_scheduled_at,
       u.new_scheduled_at
FROM verdict v
LEFT JOIN updated u ON u.id = v.id""",
            # ── COPY FROM column lists ─────────────────────────────────
            copy_enqueue_columns=COPY_ENQUEUE_COLUMNS,
            supports_on_conflict_do_select=False,
        )
    )
