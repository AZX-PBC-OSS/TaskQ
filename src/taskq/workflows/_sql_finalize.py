"""The finalize-path statement constants: the terminal-mark fence, the guarded decrement, the guarded fire, the outbox insert, the node/fork writes.

The schema identifier is the only caller-controlled interpolated value
(validated at WorkflowSql.build); the one further token
(``{min_deferral_interval}`` — the deferral floor fragment, a constant
rendered from ``backend/_sql_fragments.MIN_DEFERRAL_INTERVAL_SQL`` so the
SQL and the in-memory twin cannot drift) is fixed vocabulary, never
caller input. Every caller-controlled value uses ``$N`` parameter
binding. See _sql.py for the bundle and the JSONB-landmine rule.
"""

from __future__ import annotations

from typing import Final

from taskq.backend._sql_fragments import (
    double_braces,
    effective_routing_queue_sql,
    emit_park_predicate,
    emit_park_predicate_qualified,
)
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.workflows._sql_claim import current_claim_join
from taskq.workflows._sql_status import (
    CLAIMABLE_MARKERS_SQL,
    join_parent_unresolved_predicate,
    ordinary_member_predicate,
    released_run_slots_cte,
)

#: the collect's ``failures`` jsonb truncates here — over the cap the join row
#: compacts to the bounded summary (the ``__truncated__`` marker + the ledger
#: pointer); the full detail stays on the ledger/attempts. Sized to keep a
#: 1000-child collect's row comfortably bounded while a normal collect's items
#: never compact.
FANIN_FAILURES_BYTE_CAP: Final[int] = 64 * 1024


def park_predicate(alias: str) -> str:
    """Shared ``P(a)`` exact-park predicate used by read surfaces (such as the
    admin runs list) so park exclusions always match the engine's predicate
    without drifting copies."""
    return _wf_emit_park_predicate(alias)


def validated_reservation_width(alias: str) -> str:
    """Shared validated old-width SQL expression for statement templates that
    capture a winner's released reservation width (``released_emit_reservation_width``
    event detail): NULL when absent, validated non-negative width otherwise,
    fail-closed on malformed metadata."""
    return _wf_emit_validated_reservation_width(alias)


def _wf_emit_park_predicate(alias: str) -> str:
    """The bundle renderers' own name for the shared exact-park predicate
    ``P(a)``: the neutral renderer's complete output (the one ordered
    seven-leg leaf owned by ``backend/_sql_fragments.py``), encoded in
    THIS module's doubled-brace render convention — the bundle's collapse
    pass un-doubles it. There is exactly one predicate definition; the
    released catalog SQL (the frozen migration) necessarily inlines its
    own forms, and the maintained literal parity control
    (``tests/test_wf_park_predicate_parity.py``) owns that boundary."""
    return double_braces(emit_park_predicate(alias))


def _wf_emit_park_predicate_qualified(alias: str) -> str:
    """The caller-path resolution of the shared exact-park predicate (see
    :func:`_wf_emit_park_predicate`): the same one leaf, every operator
    reference ``pg_catalog``-qualified — the caller-owned connection's
    ``search_path`` resolves unqualified operators too."""
    return double_braces(emit_park_predicate_qualified(alias))


#: The two resolutions of the inline operators the caller-run admission
#: statements' own expressions use (the validated width projections and
#: the intent CASes). The plain column is the long-standing spelling; the
#: caller-safe column pins every operator to ``pg_catalog`` — a caller
#: -controlled ``search_path`` resolves unqualified operators exactly as
#: it resolves unqualified functions, and a decoy ``?``/``@>``/``=`` could
#: turn a live row into a zero-width park (over-admission) or make a
#: generation CAS pass that the real rows refuse. Default rendering is
#: byte-identical to the pre-flag spellings (the parity and pin controls
#: keep their anchors); the caller-path callers opt into the qualified
#: column, and ``tests/test_wf_park_predicate_parity.py``'s caller-safe
#: class binds the two columns to one design.
_PLAIN_OPERATORS: Final[dict[str, str]] = {
    "arr": "->",
    "arrs": "->>",
    "eq": "=",
    "neq": "<>",
    "gt": ">",
    "lt": "<",
    "q": "?",
    "re": "~",
    "nre": "!~",
    "strip": "-",
    "add": "+",
    "bigint": "::bigint",
    "text": "::text",
    "integer": "::integer",
    "uuid": "::uuid",
    "jsonb": "::jsonb",
}
#: The caller-safe column: bare operator texts — the SITES own the spacing
#: (the plain arrow sites are unspaced, so the arrow tokens carry symmetric
#: spaces in this column only).
_CALLER_SAFE_OPERATORS: Final[dict[str, str]] = {
    "arr": " OPERATOR(pg_catalog.->) ",
    "arrs": " OPERATOR(pg_catalog.->>) ",
    "eq": "OPERATOR(pg_catalog.=)",
    "neq": "OPERATOR(pg_catalog.<>)",
    "gt": "OPERATOR(pg_catalog.>)",
    "lt": "OPERATOR(pg_catalog.<)",
    "q": "OPERATOR(pg_catalog.?)",
    "re": "OPERATOR(pg_catalog.~)",
    "nre": "OPERATOR(pg_catalog.!~)",
    "strip": "OPERATOR(pg_catalog.-)",
    "add": "OPERATOR(pg_catalog.+)",
    "bigint": "::pg_catalog.int8",
    "text": "::pg_catalog.text",
    "integer": "::pg_catalog.int4",
    "uuid": "::pg_catalog.uuid",
    "jsonb": "::pg_catalog.jsonb",
}


def _wf_emit_validated_park_width(alias: str, *, caller_safe: bool = False) -> str:
    """The shared inline scalar ``validated_park_width(a)``: NULL when the row
    is not an exact park; otherwise only the validated positive-or-zero
    ``wf_emit_backpressure.page_width``. Malformed values refuse (the
    row-dependent arm — a uuid-text cast cannot constant-fold) rather than
    coerce; constant raise arms such as ``1/0`` are forbidden because
    PostgreSQL folds them at plan time. ``caller_safe`` renders the same
    validator with every operator reference ``pg_catalog``-qualified and
    the predicate in its caller-path resolution (see
    ``_PLAIN_OPERATORS``/``_CALLER_SAFE_OPERATORS``) — the caller-owned
    admission observation resolves this expression on a connection whose
    ``search_path`` the caller controls."""
    a = alias
    o = _CALLER_SAFE_OPERATORS if caller_safe else _PLAIN_OPERATORS
    predicate = _wf_emit_park_predicate_qualified(a) if caller_safe else _wf_emit_park_predicate(a)
    width_text = f"{a}.metadata{o['arr']}'wf_emit_backpressure'{o['arrs']}'page_width'"
    return (
        "CASE WHEN NOT (" + predicate + ")\n"
        "     THEN NULL\n"
        f"     WHEN pg_catalog.jsonb_typeof({a}.metadata{o['arr']}'wf_emit_backpressure'"
        f"{o['arr']}'page_width') {o['eq']} 'number'\n"
        f"          AND {width_text} {o['re']} '^[0-9]+$'\n"
        f"     THEN ({width_text}){o['bigint']}\n"
        f"     ELSE ({a}.id{o['text']}){o['integer']}\n"
        "END"
    )


def _wf_emit_validated_marker_bound(alias: str) -> str:
    """The shared inline scalar validator for the exact-park marker's own
    ``bound`` (a positive integer). Row-dependent fail-closed arm."""
    a = alias
    bound_text = f"{a}.metadata->'wf_emit_backpressure'->>'bound'"
    return (
        "CASE WHEN NOT (" + _wf_emit_park_predicate(a) + ")\n"
        "     THEN NULL\n"
        f"     WHEN pg_catalog.jsonb_typeof({a}.metadata->'wf_emit_backpressure'->'bound') = 'number'\n"
        f"          AND {bound_text} ~ '^[1-9][0-9]*$'\n"
        f"     THEN ({bound_text})::bigint\n"
        f"     ELSE ({a}.id::text)::integer\n"
        "END"
    )


def _wf_emit_validated_reservation_width(alias: str, *, caller_safe: bool = False) -> str:
    """The shared inline scalar ``validated_reservation_width(a)``: NULL when
    the reservation key is absent; otherwise exactly the two-key object
    ``{"version":1,"width":W}`` with validated positive-or-zero integer
    width. Unknown keys, wrong types, null, bool, float, negative widths, and
    version drift fail closed; no reservation is valid on an exact park.
    ``caller_safe`` renders the same validator with every operator reference
    ``pg_catalog``-qualified and the predicate in its caller-path resolution
    (see ``_PLAIN_OPERATORS``/``_CALLER_SAFE_OPERATORS``)."""
    a = alias
    o = _CALLER_SAFE_OPERATORS if caller_safe else _PLAIN_OPERATORS
    predicate = _wf_emit_park_predicate_qualified(a) if caller_safe else _wf_emit_park_predicate(a)
    res = f"{a}.metadata{o['arr']}'wf_emit_reservation'"
    return (
        f"CASE WHEN NOT ({a}.metadata {o['q']} 'wf_emit_reservation')\n"
        "     THEN NULL\n"
        "     WHEN (" + predicate + ")\n"
        "          -- No reservation is valid on an exact park.\n"
        f"          OR pg_catalog.jsonb_typeof({res}) {o['neq']} 'object'\n"
        f"          OR ({res}) {o['strip']} '{{\"version\",\"width\"}}'{o['text']}[] {o['neq']} '{{}}'{o['jsonb']}\n"
        f"          OR pg_catalog.jsonb_typeof({res}{o['arr']}'version') {o['neq']} 'number'\n"
        f"          OR ({res}{o['arrs']}'version') {o['neq']} '1'\n"
        f"          OR pg_catalog.jsonb_typeof({res}{o['arr']}'width') {o['neq']} 'number'\n"
        f"          OR ({res}{o['arrs']}'width') {o['nre']} '^[0-9]+$'\n"
        f"     THEN ({a}.id{o['text']}){o['integer']}\n"
        f"     ELSE ({res}{o['arrs']}'width'){o['bigint']}\n"
        "END"
    )


#: The bounded collect's join row carries the ``__truncated__`` count in its
#: metadata (``wf_collect_truncated``) alongside the envelope's own markers —
#: the decode unwraps the envelope at the consumer's typed boundary (the
#: declared ``list[...]`` arrives), so the count must surface where the reads
#: decide, never be swallowed by the unwrap.
COLLECT_TRUNCATION_RECEIPT_SQL = """\
UPDATE {schema}.jobs
SET metadata = metadata || $2::text::jsonb
WHERE id = $1
"""

TERMINAL_MARK_SQL = (
    """\
-- THE RESERVATION CAPTURE: capture the winning row's validated OLD reservation
-- width from the terminal UPDATE's RETURNING (PG 18 ``RETURNING OLD`` is
-- post-EPQ, so concurrent reservation updates committed while waiting for
-- the row lock are observed accurately before the write strips the key).
WITH upd AS (
    UPDATE {schema}.jobs
    SET status = $2::"{schema}".job_status,
        finished_at = clock_timestamp(),
        result = $3::text::jsonb,
        result_size_bytes = $4,
        error_class = $5,
        error_message = $6,
        error_traceback = $7,
        -- THE TERMINAL RELEASES THE LEASE (the vanilla mark_succeeded /
        -- mark_failed / mark_cancelled doctrine, `_sql_fragments`): a
        -- finished row holds no lock, so the claim's lock columns clear
        -- while `last_heartbeat_at` stays as the finished attempt's audit
        -- trail. A terminal row left locked is a lease the reaper has to
        -- age out before the row is even readable as finished.
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        -- Terminal transition clears wf_emit_reservation so no reservation key
        -- survives for re-arm; rows without one are unchanged. $11 merges the
        -- transition's compact engine metadata (wf_route / wf_skip / wf_exit /
        -- wf_loop_outcome / wf_result_hash) in the same write.
        metadata = (metadata - 'wf_emit_reservation') || $11::text::jsonb,
        -- THE RESULT'S EXPIRY (the vanilla mark_succeeded's
        -- lateral equivalent): the SUCCEEDED terminal stamps
        -- result_expires_at from the ROW'S OWN COHORT's stored
        -- actor_config.result_ttl (the projection seeded it — the
        -- operator owns the row thereafter), priced from the completion
        -- instant (clock_timestamp()), so a long-queued step does not
        -- complete already expired. A FAILED terminal stamps NO expiry
        -- (the vanilla mark_failed's parity — there is no result to
        -- expire), and a cohort with no TTL writes NULL (the COALESCE's
        -- fallback keeps the row's own value).
        result_expires_at = CASE WHEN $2::text = 'succeeded' THEN COALESCE(
            (SELECT clock_timestamp() + ac.result_ttl * interval '1 second'
             FROM {schema}.actor_config ac WHERE ac.actor = {schema}.jobs.actor),
            result_expires_at
        ) ELSE result_expires_at END
    WHERE id = $1
      -- THE TERMINAL-MARK FENCE (the CAS IS the shape guard) —
      -- status + worker + ATTEMPT + claim_epoch. The attempt is the fencing
      -- token (the attempt-fencing law): a status-only CAS loses to the zombie on the
      -- next attempt's re-claim, corrupting the result AND the counter. A
      -- fenced-out write updates nothing, and tx2 never executes (the rowcount
      -- gate — 50 duplicate finalizes → 1 decrement).
      AND status = 'running'
      AND locked_by_worker = $8
      AND attempt = $9
      AND claim_epoch = $10
    RETURNING id, status, attempt, started_at, scheduled_at, payload, trace_id,
              """
    + _wf_emit_validated_reservation_width("OLD")
    + """ AS old_reservation
),
-- THE ATTEMPT LEDGER'S TERMINAL ROW (the deploy matrix's audit fix):
-- the workflow node's terminal write records the attempt row the SAME
-- way every vanilla terminal write does (mark_succeeded / mark_failed
-- shape): the shared tier invariant reads a terminal row's OWN attempt
-- here — a wf row terminal without it is "a mutation with no audit
-- row", the conservation's false alarm and the audit trail's real hole.
-- THE HOLDER CTE (the FK idiom every job_attempts insert shares): the
-- worker id rides the row ONLY when the worker row EXISTS (a reaped
-- worker's terminal write records a NULL worker_id — the FK's ON
-- DELETE SET NULL face; a raw $8 would violate the FK on a reaped
-- holder).
holder AS (
    SELECT id FROM {schema}.workers WHERE id = $8 FOR KEY SHARE
),
att AS (
    INSERT INTO {schema}.job_attempts
    (job_id, attempt, started_at, finished_at, outcome,
     error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
    SELECT upd.id, upd.attempt,
           -- A row claimed before started_at existed (a hand-built test
           -- row, a legacy shape) records the terminal instant as its
           -- start — the attempt LEDGER is the record of the attempt,
           -- and NOT NULL is the ledger's own law (the sweep's shape).
           COALESCE(upd.started_at, clock_timestamp()),
           clock_timestamp(), $2::text,
           $5, $6, $7,
           trunc(EXTRACT(EPOCH FROM (clock_timestamp() - COALESCE(upd.started_at, clock_timestamp()))) * 1000)::int,
           (SELECT id FROM holder), '{{}}'::jsonb,
           upd.scheduled_at
    FROM upd
    ON CONFLICT (job_id, attempt) DO NOTHING
),
-- THE STATE_CHANGE EVENT rides the same transaction (the audit trail's
-- law: a terminal transition an events reader cannot see never happened).
-- F10's PRODUCTION CONSUMER: the captured old reservation width rides the
-- terminal's own event as the optional bounded
-- `released_emit_reservation_width` detail (jsonb_strip_nulls omits it for
-- a key-absent winner while a valid ZERO width stays visible) — the
-- capture has a durable consumer, never a test-only echo.
evt AS (
    INSERT INTO {schema}.job_events
    (job_id, occurred_at, kind, detail)
    SELECT upd.id, clock_timestamp(), 'state_change',
           jsonb_strip_nulls(jsonb_build_object('from_state', 'running',
                                                'to_state', $2::text,
                                                'worker_id', $8::text,
                                                'error_class', $5::text,
                                                'released_emit_reservation_width',
                                                upd.old_reservation))
    FROM upd
)
SELECT upd.id, upd.status, upd.attempt, upd.payload, upd.trace_id
FROM upd
"""
)


# Guard the final 1 -> 0 transition against double-decrement races between
# a parent's tx1 commit and its tx2 decrement (for example when
# REDERIVE_SWEEP_SQL reconciles deps_pending from the edge ledger in that
# window). When deps_pending > 1 the decrement remains O(1) with no edge
# scan; only the final 1 -> 0 transition verifies that no parent edge is
# missing or UNRESOLVED (non-terminal, cancelled, or a failure terminal on
# a non-absorbing edge — _sql_status.join_parent_unresolved_predicate, the
# spelling both sweep statements share), and that no recorded fork-join
# reservation is still unwritten.
_DECREMENT_ZERO_GUARD_SQL = (
    """\
  AND (
      j.deps_pending > 1
      OR (
          NOT EXISTS (
              SELECT 1
              FROM {schema}.wf_edge e2
              LEFT JOIN {schema}.jobs p2 ON p2.id = e2.parent_id
              WHERE e2.child_id = j.id
                AND e2.parent_id <> $1
                AND (
                    p2.id IS NULL
                    -- The sibling-edge resolution contract, one spelling
                    -- shared with both sweep statements (_sql_status.py):
                    -- a cancelled sibling resolves nothing (engine._run_tx2's
                    -- cancelled arm skips the decrement), and a failure
                    -- terminal on a non-absorbing edge must never count
                    -- toward the final 1 -> 0 transition.
                    OR """
    + join_parent_unresolved_predicate("p2", "e2")
    + """
                )
          )
          AND NOT EXISTS (
              SELECT 1
              FROM jsonb_array_elements_text(
                  CASE
                      WHEN jsonb_typeof(j.metadata->'reserved_parents') = 'array'
                      THEN j.metadata->'reserved_parents'
                      ELSE '[]'::jsonb
                  END
              ) AS reserved(step_key)
              WHERE NOT EXISTS (
                  SELECT 1
                  FROM {schema}.wf_edge re
                  JOIN {schema}.jobs rp ON rp.id = re.parent_id
                  WHERE re.child_id = j.id
                    AND rp.step_key = reserved.step_key
              )
          )
      )
  )"""
)

# tx2's guarded decrement: one atomic statement, the decrement owned
# exclusively by this statement (derived values are written only by the
# statement that derives them). Guards:
#   * `j.deps_pending > 0` — the rowcount gate; flipping to `>= 0` produces
#     the deps = -1 fingerprint (the join strands).
#   * the flow-status EXISTS leg — the fire guard's leg; the dispatch fence,
#     finalize fence, and this leg together prevent post-cancel fires.
#   * the edge join — the edge ledger is the only decrement authority
#     (counter-as-cache / ledger-as-truth).
#   * `_DECREMENT_ZERO_GUARD_SQL` — prevents a concurrent rederive sweep from
#     causing tx2 to drop deps_pending to 0 while another parent or reserved
#     fork-join edge is still unresolved.
#
# A promoted nested map's reduce node finalizes through this same statement:
# its edges point at the grandparent's join, so the grandparent's join
# decrements in this same transaction — nested maps, hence a depth-N DAG,
# stay expressible.
DECREMENT_SQL = (
    """\
WITH flow_alive AS (
    SELECT 1 AS ok
    FROM {schema}.jobs f
    WHERE f.id = $2
      AND f.status NOT IN {terminal}
)
UPDATE {schema}.jobs j
SET deps_pending = j.deps_pending - 1
FROM {schema}.wf_edge e
WHERE e.parent_id = $1
  AND e.child_id = j.id
  AND j.deps_pending > 0
  AND j.status = 'pending'
  AND EXISTS (SELECT 1 FROM flow_alive)
"""
    + _DECREMENT_ZERO_GUARD_SQL
    + """
RETURNING j.id, j.deps_pending
"""
)


# The guarded fire: exactly-once via UNIQUE(join_job_id); premature fires
# refused by `j.deps_pending = 0` (the counter hit zero) + the join-wait
# status + the flow-status EXISTS leg inside the fire statement (pin 5: the
# sweep's fire carries the same leg — a post-cancel re-derive refuses, the
# unfenced variant stays red forever).
FIRE_SQL = """\
WITH wins AS (
    INSERT INTO {schema}.wf_join_fire (id, join_job_id, flow_id, step_key, fired_by)
    SELECT $3, j.id, $2, j.step_key, $4
    FROM {schema}.jobs j
    WHERE j.id = $1
      AND j.deps_pending = 0
      AND j.status = 'pending'
      AND EXISTS (
          SELECT 1 FROM {schema}.jobs f
          WHERE f.id = $2
            AND f.status NOT IN {terminal}
      )
    ON CONFLICT (join_job_id) DO NOTHING
    RETURNING join_job_id, step_key
)
SELECT w.join_job_id, w.step_key, j.trace_id, j.metadata->'consumers' AS consumers
FROM wins w
JOIN {schema}.jobs j ON j.id = w.join_job_id
"""


OUTBOX_INSERT_SQL = """\
INSERT INTO {schema}.wf_outbox
    (id, join_job_id, flow_id, consumer_step_key, map_index, bindings)
VALUES ($1, $2, $3, $4, $5::bigint, $6::text::jsonb)
"""


#: The early exit's terminal and every downstream skip share finalize tx1.
#: Terminal rows and unspawned rows are untouched; a skip writes no ledger row.
EXIT_SKIP_SQL_TEMPLATE = """\
UPDATE {schema}.jobs
SET status = 'succeeded',
    result = $2::text::jsonb,
    finished_at = clock_timestamp(),
    -- No held page-width reservation survives a terminal row for re-arm; $4
    -- merges the skip's compact metadata (wf_skip / wf_result_hash) here.
    metadata = (metadata - 'wf_emit_reservation') || $4::text::jsonb,
    -- THE OWED COUNTER IS CLEARED WITH THE SKIP. A skipped row is terminal, so
    -- tx2's DECREMENT_SQL (which requires status = 'pending') can never reach
    -- it: leaving the counter alone leaves every exit-skipped row owing a
    -- dependency that will never report again, and the retry re-arm then
    -- restores that stale debt as blocking_reason='join' on a row whose
    -- parents are all terminal, permanently unclaimable without a
    -- join-rederive sweep. Recompute from the live edge ledger rather than
    -- zeroing blindly: a multi-parent join must keep owing the sibling that is
    -- NOT being skipped, and a chain barrier keeps its reserved wait (it has
    -- no wf_edge from its source, so the count would wrongly read 0).
    deps_pending = CASE
        WHEN {schema}.jobs.metadata ? 'wf_barrier_source'
            THEN {schema}.jobs.deps_pending
        ELSE (
            SELECT count(*)::integer
            FROM {schema}.wf_edge e
            JOIN {schema}.jobs p ON p.id = e.parent_id
            WHERE e.child_id = {schema}.jobs.id
              -- A parent being skipped by this same statement still reads
              -- pre-update here, so its key excludes it explicitly.
              AND p.status NOT IN ('succeeded','failed','cancelled','crashed','abandoned')
              AND NOT (p.step_key = ANY($3))
        )
    END
WHERE (metadata->>'flow_id')::uuid = $1
  -- Index provability, never a narrower write set: jobs_wf_flow_nodes_idx is
  -- partial on the key's existence, so without this leg the exit's downstream
  -- mark scans the estate to reach one run's rows (RETRY_DESCENDANTS_SQL's
  -- note in api/_sql_runner.py).
  AND metadata ? 'flow_id'
  AND status NOT IN ('succeeded','failed','cancelled','crashed','abandoned')
  AND step_key = ANY($3)
RETURNING id, step_key, map_index
"""

#: One engine decision event row (``kind='decision'``) carrying the version-1
#: envelope. $1 job id, $2 JSON envelope.
DECISION_EVENT_INSERT_SQL = """\
INSERT INTO {schema}.job_events (job_id, occurred_at, kind, detail)
VALUES ($1, clock_timestamp(), 'decision', $2::text::jsonb)
RETURNING id
"""


# The single-node insert (the workflow-row enqueue path's core write; the
# API wraps it). A joined node is born with deps_pending = <declared parent
# count> and blocking_reason='join' in metadata; vanilla enqueues never set
# it (default 0 — a semantic no-op for them). trace_id is stamped on the
# same insert (the cheap survivor — one field, no extra write).
# priority is the resolved value the caller computed (per-call > the
# declaration > the column default 0) — the priority surface's enqueue
# face; the unset case binds the column default's own value, so the
# pre-fix rows are byte-identical.
# start_to_close is the row's declared deadline: the resolved value the
# caller computed, stamped into the
# column the vanilla rows always had (01.00.00_01:85 — nullable, no
# default); the unset case binds NULL — the pre-fix row byte-identical
# (the enforcement falls to the worker's default_start_to_close at claim
# time, the resolution chain's own tail).
# fairness_key is the row's dispatch cohort (the wf fairness stamp):
# every claimable wf row is born with its run's flow_id as the value, so
# the round-robin dispatch partitions the run's rows into one cohort per
# run — a deep run's backlog cannot occupy the whole round against a
# shallow run's. The flow root stays unstamped (it is never work — the
# dispatch fence's root-marker leg excludes it).
NODE_INSERT_SQL = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, attempt, max_attempts, retry_kind,
     parent_id, map_index, step_key, deps_pending, trace_id, metadata,
     idempotency_scope, idempotency_key, priority, start_to_close, fairness_key,
     required_worker_schema, retry_base_seconds, retry_cap_seconds,
     retry_backoff, retry_jitter)
VALUES ($1, $2, $3, $4::text::jsonb, 0, $5, $6, $7, $8::bigint, $9, $10, $11, $12::text::jsonb, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
"""

# The static create's set-based node insert: the same row shape as
# NODE_INSERT_SQL, one round trip for every non-fork-spawned node. The
# per-edge counter and metadata updates the old node-at-a-time pass ran are
# computed by the caller and ride these rows directly (deps_pending, the
# ``blocking_reason='join'`` stamp and ``reserved_parents``), so the create
# costs two statements on a graph of any width. parent_id / map_index /
# trace_id / attempt are omitted: every static node binds their column
# defaults, exactly as the single-row insert did.
STATIC_NODES_INSERT_SQL = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, max_attempts, retry_kind, step_key,
     deps_pending, metadata, idempotency_scope, idempotency_key, priority,
     start_to_close, fairness_key, required_worker_schema,
     retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter)
SELECT * FROM unnest(
    $1::uuid[], $2::text[], $3::text[], $4::text[]::jsonb[], $5::smallint[],
    $6::text[], $7::text[], $8::smallint[], $9::text[]::jsonb[], $10::text[],
    $11::text[], $12::smallint[], $13::interval[], $14::text[], $15::integer[],
    $16::double precision[], $17::double precision[], $18::text[],
    $19::double precision[]
)
"""


# The fork's child INSERT: parallel-array binds (one statement per chunk —
# never one round trip per child, the 1000-child fan-out tx band's shape).
# status is omitted — every child is born 'pending' (the column default);
# retry_kind rides the vanilla vocabulary. priority is the child's resolved
# value (the builder's precedence arithmetic — the priority surface); the
# unset case binds 0, the column default's own value (pre-fix identical).
# start_to_close is the child's declared deadline (the column the
# vanilla rows always had); the unset case binds
# NULL (pre-fix identical).
# fairness_key is the child's dispatch cohort (the wf fairness stamp):
# one cohort per run (the flow_id), so the round-robin dispatch
# interleaves runs instead of draining them as one FIFO stream.
FORK_CHILDREN_SQL = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, max_attempts, retry_kind,
     parent_id, map_index, step_key, trace_id, metadata,
     idempotency_scope, idempotency_key, priority, start_to_close, fairness_key,
     retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter,
     required_worker_schema)
SELECT fanout.*, parent.required_worker_schema
FROM unnest(
    $1::uuid[], $2::text[], $3::text[], $4::text[]::jsonb[], $5::smallint[],
    $6::text[], $7::uuid[], $8::bigint[], $9::text[], $10::text[],
    $11::text[]::jsonb[], $12::text[], $13::text[], $14::smallint[], $15::interval[],
    $16::text[], $17::double precision[], $18::double precision[],
    $19::text[], $20::double precision[]
) AS fanout(
    id, actor, queue, payload, max_attempts, retry_kind,
    parent_id, map_index, step_key, trace_id, metadata,
    idempotency_scope, idempotency_key, priority, start_to_close, fairness_key,
    retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter
)
JOIN {schema}.jobs AS parent ON parent.id = fanout.parent_id
"""


FORK_EDGES_SQL = """\
INSERT INTO {schema}.wf_edge (child_id, parent_id, flow_id, failure_policy)
SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::text[])
"""


# ── the emit tx — the streaming source's per-page statement group ──
# The certified fork shapes re-bound (the children INSERT + the edge rows
# are byte-shape FORK_CHILDREN_SQL / FORK_EDGES_SQL — named separately so
# the emit's call site and its pins grep this concern) + the one new leg:
# the cursor checkpoint on the source row's own metadata (no new table,
# no new column), guarded by the full dispatch fence. one transaction
# (the fork-atomicity law at page granularity): a kill at any statement
# window — including after the cursor write but before the commit — rolls
# the children, the edges and the cursor back together; the reclaim
# re-pends the source (it never finalized), the re-claim re-emits exactly
# the lost page.
#
# the refuted-claim discipline (the measured 198 UniqueViolations — the
# design's proof the discriminator is load-bearing): the children's
# idempotency keys are parent-scoped at the emit scope
# (``wf:{flow}:emit:{map_index}:{step}``) and carry the per-child
# ``map_index`` — the fork key's discipline (pin 18) at chain level, plus
# the per-child trace_id the recorded failure-down reads.
# fairness_key is the child's dispatch cohort (the wf fairness stamp) —
# one cohort per run, the fork's own law at the emit's page inserts.
EMIT_CHILDREN_SQL = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, max_attempts, retry_kind,
     parent_id, map_index, step_key, trace_id, metadata,
     idempotency_scope, idempotency_key, fairness_key, priority, start_to_close,
     retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter,
     required_worker_schema)
-- ``pg_catalog``-qualified unnest: this statement runs on the caller-owned
-- connection too, and an unqualified function resolves through the
-- caller-controlled ``search_path`` — a decoy ``unnest(anyarray)`` could
-- silently drop (or duplicate) a page's rows while the checkpoint commits.
-- (ROWS FROM is the explicit form of the multi-array unnest sugar; the
-- parser only expands bare multi-arg ``unnest(...)``.)
SELECT page.*, source.required_worker_schema
FROM ROWS FROM (
    pg_catalog.unnest($1::pg_catalog.uuid[]),
    pg_catalog.unnest($2::pg_catalog.text[]),
    pg_catalog.unnest($3::pg_catalog.text[]),
    pg_catalog.unnest($4::pg_catalog.text[]::pg_catalog.jsonb[]),
    pg_catalog.unnest($5::pg_catalog.int2[]),
    pg_catalog.unnest($6::pg_catalog.text[]),
    pg_catalog.unnest($7::pg_catalog.uuid[]),
    pg_catalog.unnest($8::pg_catalog.int8[]),
    pg_catalog.unnest($9::pg_catalog.text[]),
    pg_catalog.unnest($10::pg_catalog.text[]),
    pg_catalog.unnest($11::pg_catalog.text[]::pg_catalog.jsonb[]),
    pg_catalog.unnest($12::pg_catalog.text[]),
    pg_catalog.unnest($13::pg_catalog.text[]),
    pg_catalog.unnest($14::pg_catalog.text[]),
    pg_catalog.unnest($15::pg_catalog.int2[]),
    pg_catalog.unnest($16::pg_catalog.interval[]),
    pg_catalog.unnest($17::pg_catalog.float8[]),
    pg_catalog.unnest($18::pg_catalog.float8[]),
    pg_catalog.unnest($19::pg_catalog.text[]),
    pg_catalog.unnest($20::pg_catalog.float8[])
) AS page(
    id, actor, queue, payload, max_attempts, retry_kind,
    parent_id, map_index, step_key, trace_id, metadata,
    idempotency_scope, idempotency_key, fairness_key, priority, start_to_close,
    retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter
)
JOIN {schema}.jobs AS source ON source.id OPERATOR(pg_catalog.=) page.parent_id
"""


EMIT_EDGES_SQL = """\
INSERT INTO {schema}.wf_edge (child_id, parent_id, flow_id, failure_policy)
SELECT * FROM ROWS FROM (
    pg_catalog.unnest($1::pg_catalog.uuid[]),
    pg_catalog.unnest($2::pg_catalog.uuid[]),
    pg_catalog.unnest($3::pg_catalog.uuid[]),
    pg_catalog.unnest($4::pg_catalog.text[])
)
"""


# The two JSONB payload binds are TEXT-FIRST (``$4::text[]::jsonb[]``,
# ``$11::text[]::jsonb[]``, and ``$2::text::jsonb`` in the cursor
# statements below) so a caller-owned connection whose pool registered
# ``set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads)`` — or
# none at all — encodes the same bytes: the parameters ride as text and
# PostgreSQL parses them into jsonb. Bound as ``jsonb[]`` instead, a
# caller's encoder re-serialises the already-serialised document and the
# row stores a jsonb STRING where the payload object belongs.


def _emit_cursor_fence(*, caller_safe: bool = False) -> str:
    """THE zombie-claim fence both cursor checkpoints share (its ``WHERE``).

    ``caller_safe`` renders every operator ``pg_catalog``-qualified, because the
    caller's connection resolves them through its own ``search_path`` (so the
    terminal statuses become an ``OR``-disjunction, never ``IN``). The
    vocabulary comes from ``statemachine.TERMINAL_STATUSES`` so a new terminal
    reaches this fence instead of failing open.
    """
    statuses = tuple(sorted(TERMINAL_STATUSES))
    o = _CALLER_SAFE_OPERATORS if caller_safe else _PLAIN_OPERATORS
    eq = o["eq"]
    if caller_safe:
        first, *rest = statuses
        or_terms = "\n".join(f"             OR root.status {eq} '{status}'" for status in rest)
        root_status = f"(root.status {eq} '{first}'\n{or_terms}\n        )"
    else:
        root_status = "root.status IN (" + ",".join(f"'{status}'" for status in statuses) + ")"
    return (
        f"WHERE id {eq} $1\n"
        f"  AND status {eq} 'running'\n"
        f"  AND locked_by_worker {eq} $3\n"
        f"  AND attempt {eq} $4\n"
        f"  AND claim_epoch {eq} $5\n"
        f"  AND cancel_phase {eq} 0\n"
        f"  AND NOT metadata {o['q']} 'cancel_phase'\n"
        "  AND NOT EXISTS (\n"
        "      SELECT 1 FROM {schema}.jobs AS root\n"
        f"      WHERE root.id {eq} ({{schema}}.jobs.metadata{o['arrs']}'flow_id'){o['uuid']}\n"
        f"        AND {root_status}\n"
        "  )"
    )


# the cursor checkpoint — the fence carrier. A zombie source (its claim
# superseded by the reclaim + re-claim) updates NOTHING → the emit
# refuses (EmitFencedError) → the children above roll back with the tx.
# The commit also removes the page-width reservation key so a committed page
# converts the reservation into live child rows (derived charge changes by
# W' - W; unreserved emits carry no key and are unchanged).
#
# The root test is deliberately the NEGATIVE form (see ``_emit_cursor_fence``):
# root absent → NOT EXISTS holds → the checkpoint succeeds, so a vanished root
# cannot freeze an already-admitted source.
EMIT_CURSOR_SQL = (
    """\
UPDATE {schema}.jobs
SET metadata = (metadata - 'wf_emit_reservation') || $2::text::jsonb
"""
    + _emit_cursor_fence()
    + """
RETURNING id
"""
)

#: The same checkpoint for a CALLER-OWNED transaction (``conn=``). Two
#: differences, both from one fact: this row write is a WRITE LOCK held until
#: the caller commits, so the holder's heartbeat cannot renew this row while
#: the transaction is open (its renewal is ``SKIP LOCKED``, which is exactly
#: how a caller hold must not stall or isolate it).
#:
#: 1. The lease is re-stamped here (the caller's real claim lease, ``$6``,
#:    never a default), so a page from a caller that has already sat on the row
#:    for most of a lease still commits with a live one.
#: 2. The row is MARKED (``wf_caller_emit_hold``). Nothing inside the caller's
#:    transaction can move that stamp to the commit instant — no commit-time
#:    hook exists that the caller cannot force — so a caller that keeps working
#:    past the lease leaves a durable page beside a lapsed lease. The mark says
#:    so to the one owner that can act on it: the reclaim sweep, which grants
#:    the row one ordinary lease instead of re-pending it
#:    (:data:`taskq.backend._sweeps._SWEEP_1_DEFERRAL_SQL`). It rides this
#:    statement, so a refused page and a rolled-back transaction leave no mark behind.
#:
#: The fence is :func:`_emit_cursor_fence` with ``caller_safe=True``, and every
#: operator and cast type name in the ``SET`` is ``pg_catalog``-qualified too:
#: PostgreSQL resolves both through the caller-controlled ``search_path``, so a
#: decoy ``||(jsonb, jsonb)`` could rewrite the merged checkpoint and a decoy
#: ``?(jsonb, text)`` could hide a cooperative-cancel mark from the fence.
EMIT_CURSOR_CALLER_TX_SQL = (
    """\
UPDATE {schema}.jobs
SET metadata = (metadata OPERATOR(pg_catalog.-) 'wf_emit_reservation')
                   OPERATOR(pg_catalog.||) $2::pg_catalog.text::pg_catalog.jsonb
                   OPERATOR(pg_catalog.||) pg_catalog.jsonb_build_object('wf_caller_emit_hold', true),
    last_heartbeat_at = pg_catalog.clock_timestamp(),
    lock_expires_at = pg_catalog.clock_timestamp() OPERATOR(pg_catalog.+) $6::pg_catalog.interval
"""
    + _emit_cursor_fence(caller_safe=True)
    + """
RETURNING id
"""
)


#: The metadata key the create stamps on a chain barrier and every static node
#: reachable downstream of it. The emit-capacity observation is its only
#: reader: those rows' pending dependency waits are exempt from the live
#: charge, because a barrier behind a full-capacity page must not consume the
#: budget its own chain needs to drain.
WF_POST_BARRIER_KEY: Final[str] = "wf_post_barrier"


#: The derived observation — the sole capacity authority and the folded home
#: of the legacy in-flight count. The status leg is HOISTED outside the
#: aggregate so the scan stays on ``jobs_wf_active_step_idx`` (the flow uuid,
#: step key and id, partial to the full pending/scheduled/running domain); the
#: examined rows are the live non-root rows plus exact parks admitted by
#: those predicates — never terminal history, so the observation is
#: ``Theta(live + parked)``. ``$2`` is the running source's own id for
#: unreserved admission (the single authoritative own-row exclusion) and
#: NULL for terminal, park, and drain observations — in particular the park
#: observation includes its own newly written row. No persisted charge
#: exists to drift: every counted leg derives from these real rows.
#:
#: ``is_barrier_wait`` is the ONE exemption from the live charge: a pending
#: row behind an ARMED chain barrier, waiting on its reserved dependency, is
#: not consuming the chain's materialization capacity — it cannot run until
#: the barrier fires, and charging it would wedge the barrier when the page
#: width equals the bound. The create stamps ``wf_post_barrier`` with the step
#: keys of the barriers each downstream node waits behind, so the exemption is
#: BARRIER-scoped: releasing one barrier re-charges its own downstream family
#: even while an unrelated sibling barrier is still armed. A row behind two
#: barriers names both and stays exempt until the last of them releases. A
#: post-barrier row whose dependencies have resolved (``deps_pending = 0``) is
#: live work and is charged.
#:
#: This observation runs on the CALLER-OWNED connection too (the bounded
#: emit's admission), so every operator it resolves — the shared park
#: predicate's legs, the width validators' arrows/regexes, the barrier
#: -wait exemption, the row filters, and the aggregates — is
#: ``pg_catalog``-qualified: a caller-controlled ``search_path`` resolves
#: unqualified operators and functions exactly as the decoy probes prove
#: (a shadowed ``@>`` turned a live row into a zero-width park and
#: over-admitted past the bound on a warm capability cache). The engine
#: -pool renders of the same statements are unaffected: the qualified
#: operators resolve to the same catalog objects.
WF_EMIT_CAPACITY_OBSERVATION_SQL = (
    "WITH observed AS MATERIALIZED (\n"
    "    SELECT\n"
    "        j.step_key AS step_key,\n"
    "        j.metadata OPERATOR(pg_catalog.->) '" + WF_POST_BARRIER_KEY + "' AS post_barrier,\n"
    "        (" + _wf_emit_park_predicate_qualified("j") + ") AS is_park,\n"
    "        (j.status OPERATOR(pg_catalog.=) 'pending'\n"
    "         AND j.deps_pending OPERATOR(pg_catalog.>) 0\n"
    '         AND j.metadata OPERATOR(pg_catalog.@>) \'{"blocking_reason":"chain_barrier"}\'::pg_catalog.jsonb) AS is_armed_barrier,\n'
    "        (j.status OPERATOR(pg_catalog.=) 'pending'\n"
    "         AND j.deps_pending OPERATOR(pg_catalog.>) 0\n"
    "         AND j.metadata OPERATOR(pg_catalog.?) '"
    + WF_POST_BARRIER_KEY
    + "') AS is_barrier_wait,\n"
    "        " + _wf_emit_validated_park_width("j", caller_safe=True) + " AS park_width,\n"
    "        "
    + _wf_emit_validated_reservation_width("j", caller_safe=True)
    + " AS reservation_width\n"
    "    FROM {schema}.jobs AS j\n"
    "    WHERE (j.metadata OPERATOR(pg_catalog.->>) 'flow_id')::pg_catalog.uuid"
    " OPERATOR(pg_catalog.=) $1::pg_catalog.uuid\n"
    "      AND (j.status OPERATOR(pg_catalog.=) 'pending'\n"
    "           OR j.status OPERATOR(pg_catalog.=) 'scheduled'\n"
    "           OR j.status OPERATOR(pg_catalog.=) 'running')\n"
    "      AND j.metadata OPERATOR(pg_catalog.?) 'flow_id'\n"
    "      AND j.step_key IS NOT NULL\n"
    "      AND j.step_key OPERATOR(pg_catalog.<>) '__flow__'\n"
    "      AND ($2::pg_catalog.uuid IS NULL"
    " OR j.id OPERATOR(pg_catalog.<>) $2::pg_catalog.uuid)\n"
    ")\n"
    "SELECT pg_catalog.count(*) FILTER (WHERE NOT o.is_park AND NOT (\n"
    "           o.is_barrier_wait\n"
    "           AND pg_catalog.jsonb_typeof(o.post_barrier)"
    " OPERATOR(pg_catalog.=) 'array'\n"
    "           AND EXISTS (SELECT 1 FROM observed AS ob\n"
    "                       WHERE ob.is_armed_barrier\n"
    "                         AND o.post_barrier OPERATOR(pg_catalog.?) ob.step_key)\n"
    "       )) AS live_rows,\n"
    "       coalesce(pg_catalog.sum(o.reservation_width), 0)::pg_catalog.int8"
    " AS reservations,\n"
    "       pg_catalog.min(o.park_width) FILTER (WHERE o.is_park) AS min_waiting_width\n"
    "FROM observed AS o\n"
)

#: The per-terminal exact-marker existence probe (the event rule's step 1):
#: one indexed zero-row query through ``jobs_wf_emit_park_idx`` for a
#: non-crossing terminal; no count, no intent, no notify follows a zero-row
#: probe. Runs on the caller-owned connection too — the same caller-safe
#: operator qualification as the observation above.
WF_EMIT_PARK_EXISTS_SQL = (
    "SELECT 1\n"
    "FROM {schema}.jobs AS j\n"
    "WHERE (j.metadata OPERATOR(pg_catalog.->>) 'flow_id')::pg_catalog.uuid"
    " OPERATOR(pg_catalog.=) $1::pg_catalog.uuid\n"
    "  AND " + _wf_emit_park_predicate_qualified("j") + "\n"
    "LIMIT 1\n"
)

#: The single authoritative candidate comparison (the drain's own): the
#: oldest FITTING waiter on real rows — a non-fitting older row can never
#: block a smaller follower. The drain supplies the already-derived
#: ``$charge``; the fit comparison rides the ``jobs_wf_emit_park_idx``
#: (flow, created_at, id) partial index, so the scan is
#: ``Theta(parked) <= Theta(S)``.
WF_EMIT_CANDIDATE_SQL = (
    "SELECT j.id, " + _wf_emit_validated_park_width("j") + " AS width\n"
    "FROM {schema}.jobs AS j\n"
    "WHERE (j.metadata->>'flow_id')::uuid = $1::uuid\n"
    "  AND " + _wf_emit_park_predicate("j") + "\n"
    "  AND $2::bigint + " + _wf_emit_validated_park_width("j") + " <= $3::bigint\n"
    "ORDER BY j.created_at, j.id\n"
    "LIMIT 1\n"
)

#: The bounded run's capacity/intent record — bound and wake intents only.
#: There is no persisted live-row charge, waiter count, cached head, or
#: cached minimum width anywhere: capacity is derived from ``jobs`` rows.
WF_EMIT_INTENT_LOCK_SQL = """\
SELECT bound, wake_generation, handled_generation
FROM {schema}.wf_emit_capacity
WHERE flow_id OPERATOR(pg_catalog.=) $1
FOR UPDATE
"""

#: The stamp at create/adoption: ``bound`` is immutable from the run's
#: compiled declaration. A conflicting existing bound is corruption and is
#: refused by the caller's read-back check.
#:
#: The stamp returns the stored bound itself, so a fresh stamp needs no
#: read-back. On PostgreSQL 19 the conflicting arm does too: an unlocked
#: ``DO SELECT`` returns the existing row in the same round trip without a heap
#: write, while the PostgreSQL 18 render's ``DO NOTHING`` returns nothing and
#: the caller falls back to :data:`WF_EMIT_INTENT_BOUND_SQL`.
_WF_EMIT_INTENT_STAMP_VALUES = """\
INSERT INTO {schema}.wf_emit_capacity (flow_id, bound, wake_generation, handled_generation)
VALUES ($1, $2, 0, 0)
"""

WF_EMIT_INTENT_STAMP_SQL = (
    _WF_EMIT_INTENT_STAMP_VALUES + "ON CONFLICT (flow_id) DO NOTHING RETURNING bound\n"
)

#: The PostgreSQL 19 render (see :data:`WF_EMIT_INTENT_STAMP_SQL`).
WF_EMIT_INTENT_STAMP_DO_SELECT_SQL = (
    _WF_EMIT_INTENT_STAMP_VALUES + "ON CONFLICT (flow_id) DO SELECT "
    "RETURNING (OLD.flow_id IS NOT NULL) AS existed, NEW.bound AS bound\n"
)

#: The adopted record's bound read-back (the missing/mismatched fail-closed
#: check before feature use).
WF_EMIT_INTENT_BOUND_SQL = """\
SELECT bound FROM {schema}.wf_emit_capacity
WHERE flow_id OPERATOR(pg_catalog.=) $1
"""

#: The threshold crossing: one durable generation bump, only when no intent
#: is already pending. The near-overflow refusal is named and fail-closed —
#: the bigint domains never wrap or reset.
WF_EMIT_INTENT_GENERATION_SQL = """\
UPDATE {schema}.wf_emit_capacity
SET wake_generation = wake_generation OPERATOR(pg_catalog.+) 1
WHERE flow_id OPERATOR(pg_catalog.=) $1
  AND wake_generation OPERATOR(pg_catalog.=) handled_generation
  AND wake_generation OPERATOR(pg_catalog.<) 9223372036854775806::pg_catalog.int8
RETURNING wake_generation
"""

#: Completion: the drain transaction that observed no fitting candidate marks
#: the generation handled. CAS-gated so a concurrent terminal's newer
#: generation survives.
WF_EMIT_INTENT_HANDLED_SQL = """\
UPDATE {schema}.wf_emit_capacity
SET handled_generation = wake_generation
WHERE flow_id = $1
  AND wake_generation > handled_generation
RETURNING flow_id
"""

#: The shared rotation batch bound: the global
#: pending-intent selection's SQL ``LIMIT``, the marker sweep's per-call
#: flow batch, and both Python short-selection checks all read THIS value
#: — if the SQL LIMIT ever exceeded the Python literal, every selection
#: would look "short", the rotation cursor would reset, and flows past the
#: first batch would never be offered. The SQL constants render their
#: ``LIMIT`` from it and the controls compare against it.
WF_EMIT_ROTATION_BATCH: Final[int] = 100

#: The global pending-intent selection: at most 100 distinct flow ids in one
#: short indexed read (the pending-generation partial index), ordered,
#: rotated by the persistent ``after_flow_id`` cursor, and holding no row
#: lock past the read.
WF_EMIT_PENDING_INTENTS_SQL = (
    """\
SELECT flow_id, bound, wake_generation, handled_generation
FROM {schema}.wf_emit_capacity
WHERE wake_generation > handled_generation
  AND flow_id > $1::uuid
ORDER BY flow_id
LIMIT """
    + str(WF_EMIT_ROTATION_BATCH)
    + "\n"
)

#: The fairness rotation's singleton: one row, one ``after_flow_id``, never
#: growing with run cardinality.
WF_EMIT_ROTATION_READ_SQL = """\
SELECT after_flow_id FROM {schema}.wf_emit_intent_rotation WHERE id = true
"""

#: The rotation is committed independently of the per-flow work. The
#: write is an UPSERT: a schema whose singleton row was truncated (the
#: per-test reset's own law) re-seeds it on the first write, and the
#: read tolerates the missing row (NULL → the zero-UUID start).
WF_EMIT_ROTATION_WRITE_SQL = """\
INSERT INTO {schema}.wf_emit_intent_rotation (id, after_flow_id)
VALUES (true, $1::uuid)
ON CONFLICT (id) DO UPDATE
SET after_flow_id = $1::uuid
"""

#: The bounded exact-marker sweep's selection (D7): a KEYSET rotation over
#: the ``jobs_wf_emit_park_idx`` partial index — the distinct marked flow
#: ids whose intent record is ABSENT (the omitted seat) or NOT PENDING
#: (``wake = handled`` — a vanilla-writer release freed a live row and the
#: parked waiter may now fit); an intent that is already PENDING is the
#: drain arms' own to observe (never double-selected). Ordered by flow id,
#: at most 100 per call, continuing after ``$1`` (the caller's persisted
#: cursor). It is never a parked-estate seq scan or a due-time wake. The
#: per-flow width/bound validation lives in the caller's ISOLATED per-flow
#: repair transaction (a malformed marker poisons only its own flow's
#: repair, with a bounded diagnostic, and the rest repair on) — the
#: selection itself aggregates nothing and can never abort on one row's
#: malformed width.
WF_EMIT_MARKER_SWEEP_SQL = (
    "SELECT DISTINCT (j.metadata->>'flow_id')::uuid AS flow_id\n"
    "FROM {schema}.jobs AS j\n"
    "WHERE " + _wf_emit_park_predicate("j") + "\n"
    "  AND (j.metadata->>'flow_id')::uuid > $1::uuid\n"
    "  AND NOT EXISTS (\n"
    "      SELECT 1 FROM {schema}.wf_emit_capacity c\n"
    "      WHERE c.flow_id = (j.metadata->>'flow_id')::uuid\n"
    "        AND c.wake_generation > c.handled_generation\n"
    "  )\n"
    "ORDER BY flow_id\n"
    "LIMIT " + str(WF_EMIT_ROTATION_BATCH) + "\n"
)

#: The isolated per-flow repair's own bound read (D7): the flow's marker
#: bound through the validated scalar — a malformed marker bound raises
#: (row-dependent) inside the flow's own repair transaction, quarantining
#: the poison to that flow's bounded diagnostic.
WF_EMIT_MARKER_FLOW_BOUND_SQL = (
    "SELECT " + _wf_emit_validated_marker_bound("j") + " AS bound\n"
    "FROM {schema}.jobs AS j\n"
    "WHERE (j.metadata->>'flow_id')::uuid = $1::uuid\n"
    "  AND " + _wf_emit_park_predicate("j") + "\n"
    "LIMIT 1\n"
)

#: The loud non-drainage refusal: on the committed terminal-root proof (a
#: genuine child failure exhausted its declared retry policy and the root
#: terminal ``failed`` committed, while an exact parked source still holds
#: un-emitted work — INCLUDING a first-page park with no committed
#: ``emit_cursor``: the absent key means zero pages have committed and the
#: default/initial cursor identifies the first page; it does not make the
#: park empty or abandonable), the same failure-cascade transaction fences
#: every such parked source. No logical attempt is spent, no ladder retry
#: is created, and the causal child's genuine error is never overwritten.
#: The ledger fence is the EXACT current-claim association (the shared
#: renderer: job + current epoch + step_key + null-safe map_index, status
#: ``awaited``, and the strict single-row maximality — one winner can
#: never fence two rows) — older epochs, sibling ``ctx.substep`` rows,
#: map siblings, and terminal history are never rewritten.
WF_NOT_DRAINING_FENCE_SQL = (
    "WITH parks AS (\n"
    "    SELECT j.id\n"
    "    FROM {schema}.jobs AS j\n"
    "    WHERE (j.metadata->>'flow_id')::uuid = $1::uuid\n"
    "      AND "
    + _wf_emit_park_predicate("j")
    + "\n"  # Why: the shared predicate renderer is the module's own constant text; the schema token is the render's validated substitution.
    "), fenced AS (\n"
    "    UPDATE {schema}.jobs AS j\n"
    "    SET status = 'failed',\n"
    "        finished_at = clock_timestamp(),\n"
    "        error_class = $2,\n"
    "        error_message = $3,\n"
    "        metadata = (j.metadata - 'blocking_reason' - 'wf_emit_reservation')\n"
    "            || jsonb_build_object(\n"
    "                'wf_not_draining', jsonb_build_object(\n"
    "                    'reason', 'terminal_root_after_child_failure_exhaustion',\n"
    "                    'root_id', $1::uuid,\n"
    "                    'child_id', $4::uuid,\n"
    "                    'at', to_char(clock_timestamp() AT TIME ZONE 'UTC',\n"
    '                                  \'YYYY-MM-DD"T"HH24:MI:SS.US"Z"\')\n'
    "                )\n"
    "            )\n"
    "    FROM parks\n"
    "    WHERE j.id = parks.id\n"
    "    RETURNING j.id, j.claim_epoch, j.step_key, j.map_index\n"
    "), ledger AS (\n"
    "    UPDATE {schema}.wf_step_ledger AS l\n"
    "    SET status = 'fenced',\n"
    "        error_class = $2,\n"
    "        updated_at = clock_timestamp()\n"
    "    FROM fenced\n"
    "    WHERE " + current_claim_join("fenced", "l", ("awaited",)) + "\n"
    "    RETURNING l.id\n"
    "), evt AS (\n"
    "    INSERT INTO {schema}.job_events (job_id, occurred_at, kind, detail)\n"
    "    SELECT fenced.id, clock_timestamp(), 'state_change',\n"
    "           jsonb_build_object('from_state', 'scheduled',\n"
    "                              'to_state', 'failed',\n"
    "                              'error_class', $2::text,\n"
    "                              'reason',\n"
    "                              'terminal_root_after_child_failure_exhaustion')\n"
    "    FROM fenced\n"
    ")\n"
    "SELECT (SELECT count(*) FROM fenced)::int AS fenced_count,\n"
    # The won ids for the POST-WIN FENCE (the caller's next statement, the
    # same law as the cancel/cascade seats): a claim committed while this
    # statement waited for a park row's lock is invisible to its own
    # `ledger` CTE, so the fence of the current claim is decided by
    # `fence_current_claim_sql` after this write, never here.
    "       (SELECT coalesce(array_agg(id), '{}'::uuid[]) FROM fenced) AS fenced_ids\n"
)

#: The flow admission arbitration lock. Both functions are ``pg_catalog``
#: qualified: a caller-owned connection may run under a ``search_path`` whose
#: earlier schema shadows ``hashtext`` or ``pg_advisory_xact_lock``, and a
#: shadowed hash would serialise a different key (or none at all) mid-page.
EMIT_ADMISSION_LOCK_SQL = """\
SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext($1::pg_catalog.text))
"""

#: Canonical live root lock: every drain chunk locks the run's live root row
#: (``step_key='__flow__'``) before the intent row and any candidate CAS.
#: Root-failure and maintenance transactions take this same row lock, so drain
#: and non-drainage fencing cannot interleave: maintenance runs either before
#: the drain (fencing the still-parked source) or after it (where the promoted
#: source is unresolved live work and root finalization legitimately waits).
EMIT_ROOT_LOCK_SQL = """\
SELECT id FROM {schema}.jobs
WHERE id = $1::uuid AND step_key = '__flow__'
FOR UPDATE
"""

#: The multi-root form of the same arbitration lock (the loop budget sweep's
#: entry lock): one statement takes every candidate run's root in ascending id
#: order — the canonical order every other root-locking transaction uses — so
#: a batch of candidates can neither invert the lock order nor pay one round
#: trip per row inside its transaction.
EMIT_ROOT_LOCKS_SQL = """\
SELECT id FROM {schema}.jobs
WHERE id = ANY($1::uuid[]) AND step_key = '__flow__'
ORDER BY id
FOR UPDATE
"""

# A dedicated ordinary-capacity park, intentionally separate from
# NODE_DEFER_SQL's delay/GREATEST/snooze/provider-retry machinery. The job and
# current ledger update commit or roll back together. The caller validates the
# descriptor before entry and fails the transaction if the exact current
# ledger id+claim instant does not take the single awaited transition.
EMIT_BACKPRESSURE_PARK_SQL = """\
WITH params AS (
    SELECT $1::uuid AS job_id, $2::uuid AS worker_id,
           $3::int AS physical_attempt, $4::bigint AS claim_epoch,
           $5::int AS page_width, $6::int AS bound,
           $7::int AS logical_attempt, $8::int AS outstanding,
           $9::uuid AS ledger_id, $10::timestamptz AS ledger_claimed_at
), parked AS (
    UPDATE {schema}.jobs AS j
    SET status = 'scheduled',
        -- THE PARK INSTANT, not a due date: scheduled_at stays NOT NULL and
        -- is deliberately absent from park identity and claim eligibility —
        -- the marker, never the timestamp, is the discriminator.
        scheduled_at = clock_timestamp(),
        finished_at = NULL,
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        last_heartbeat_at = NULL,
        cancel_phase = 0,
        cancel_requested_at = NULL,
        attempt = 0,
        assignment_routed = true,
        -- A park strips any stale reservation key: no reservation is valid
        -- on an exact park (the derived observation's own invariant). The
        -- caller-held-page mark goes with it: the page it was frozen at is
        -- being handed back to the pool, and the mark's spenders (the holder's
        -- renewal, the reclaim's one-lease grant) must never see a hold whose
        -- emit already parked.
        metadata = (j.metadata - 'wf_emit_reservation' - 'wf_caller_emit_hold')
            || jsonb_build_object(
            'blocking_reason', 'backpressure',
            'wf_source_logical_attempt', (SELECT logical_attempt FROM params),
            'wf_deferral', jsonb_build_object(
                'signal', 'EmitBackpressure',
                'consume_budget', false,
                'attempt', 0
            ),
            'wf_emit_backpressure',
                COALESCE(j.metadata->'wf_emit_backpressure', '{}'::jsonb)
                || jsonb_build_object(
                    'version', 1,
                    'page_width', (SELECT page_width FROM params),
                    'bound', (SELECT bound FROM params),
                    'outstanding', (SELECT outstanding FROM params),
                    'deferrals', COALESCE(NULLIF(
                        j.metadata #>> '{wf_emit_backpressure,deferrals}', ''
                    )::int, 0) + 1,
                    'wakes', COALESCE(NULLIF(
                        j.metadata #>> '{wf_emit_backpressure,wakes}', ''
                    )::int, 0),
                    'deferred_at', to_char(
                        clock_timestamp() AT TIME ZONE 'UTC',
                        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
                    )
                )
        )
    WHERE j.id = (SELECT job_id FROM params)
      AND j.status = 'running'
      AND j.locked_by_worker = (SELECT worker_id FROM params)
      AND j.attempt = (SELECT physical_attempt FROM params)
      AND j.claim_epoch = (SELECT claim_epoch FROM params)
      AND j.cancel_phase = 0
      AND NOT j.metadata ? 'cancel_phase'
    RETURNING j.id
), current_ledger AS (
    UPDATE {schema}.wf_step_ledger AS l
    SET status = 'awaited'
    WHERE l.id = (SELECT ledger_id FROM params)
      AND l.job_id = (SELECT id FROM parked)
      AND l.updated_at = (SELECT ledger_claimed_at FROM params)
      AND l.status IN ('running', 'awaited', 'crashed')
    RETURNING l.id
)
SELECT 'parked'::text AS verdict, p.id,
       (SELECT count(*) FROM current_ledger)::int AS ledger_count
FROM parked AS p
UNION ALL
SELECT 'cancel_fenced'::text, j.id, 0
FROM {schema}.jobs AS j
WHERE j.id = (SELECT job_id FROM params)
  AND j.status = 'running'
  AND j.locked_by_worker = (SELECT worker_id FROM params)
  AND j.attempt = (SELECT physical_attempt FROM params)
  AND j.claim_epoch = (SELECT claim_epoch FROM params)
  AND (j.metadata ? 'cancel_phase' OR j.cancel_phase <> 0)
  AND NOT EXISTS (SELECT 1 FROM parked)
"""


#: The actor-assignment arm of the effective routing expression in the
#: promotion CAS's RETURNING clause: the statement cannot join
#: actor_config (it is an UPDATE ... RETURNING), so the arm's queue
#: arrives as the correlated subquery spelling the shared fragment's
#: *actor_queue_sql* hook accepts. Rendered through
#: :func:`effective_routing_queue_sql` so this wake reads the ONE routing
#: formula: a durable override would win if a workflow row ever carried
#: one (none does today, the workflow node queue surface is deliberately
#: non-override), and the UPDATE itself stamps ``assignment_routed =
#: true``, so RETURNING's new row always resolves through this arm to the
#: actor's current assignment falling back to the row's label.
_EMIT_WAKE_ACTOR_QUEUE_SQL: Final[str] = (
    "(SELECT ac.queue FROM {schema}.actor_config AS ac WHERE ac.actor = j.actor)"
)

#: The promotion CAS (the one commit-acknowledged, run-targeted promotion
#: primitive's row law): a fitted waiter's exact real row goes ``scheduled ->
#: pending`` and carries a durable page-width RESERVATION — a woken source
#: cannot be barged into another no-fit re-park. The CAS requires the
#: candidate id, ``P(j)``, absence of an existing reservation, and a
#: nonterminal root; it emits the effective queue wake only on a winning
#: row. ``$2`` is the candidate's validated page width (read from the same
#: row by the candidate comparison). ``attempt = 0`` and ``claim_epoch`` are
#: untouched. The reservation is not a dispatch slot, worker reservation,
#: lease, or execution permission: ordinary queue claim remains the sole
#: execution grant.
# Why S608-safe: the schema token is the render's validated substitution
# (require_schema); every caller value is $N-bound.
EMIT_BACKPRESSURE_WAKE_SQL = f"""\
UPDATE {{schema}}.jobs AS j
SET status = 'pending',
    scheduled_at = clock_timestamp(),
    assignment_routed = true,
    metadata = (
        (j.metadata - 'blocking_reason')
        || jsonb_build_object(
            'wf_emit_reservation',
            jsonb_build_object('version', 1, 'width', $2::int)
        )
    )
    || jsonb_build_object(
        'wf_emit_backpressure',
        (j.metadata->'wf_emit_backpressure')
        || jsonb_build_object(
            'wakes', COALESCE(NULLIF(
                j.metadata #>> '{{wf_emit_backpressure,wakes}}', ''
            )::int, 0) + 1,
            'last_wake_at', to_char(
                clock_timestamp() AT TIME ZONE 'UTC',
                'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
            )
        )
    )
WHERE j.id = $1
  AND NOT j.metadata ? 'wf_emit_reservation'
  AND {_wf_emit_park_predicate("j")}
  AND EXISTS (
      SELECT 1 FROM {{schema}}.jobs AS root
      WHERE root.id = (j.metadata->>'flow_id')::uuid
        AND root.step_key = '__flow__'
        AND root.status NOT IN ('succeeded','failed','cancelled','crashed','abandoned')
  )
RETURNING {effective_routing_queue_sql("j", actor_queue_sql=_EMIT_WAKE_ACTOR_QUEUE_SQL)} AS effective_queue
"""
FORK_JOIN_NODE_SQL = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, attempt, max_attempts, retry_kind,
     parent_id, step_key, deps_pending, trace_id, metadata,
     idempotency_scope, idempotency_key, priority, start_to_close, fairness_key,
     required_worker_schema)
VALUES ($1, $2, $3, $4::text::jsonb, 0, $5, $6, $7, $8, $9, $10, $11::text::jsonb, $12, $13, $14, $15, $16,
        (SELECT parent.required_worker_schema FROM {schema}.jobs AS parent WHERE parent.id = $7))
"""


#: the join's downstream consumers are wired like any node — the consumer's dep
#: was reserved at create (the runner's static insert counts the fork-spawned
#: join's edge before the join's id exists), so this edge row is the ledger's
#: truth that releases it: the consumer dispatches strictly after the JOIN'S
#: own terminal (the join row's claim + default packer writes the collected
#: result), and the consumer's arg resolution reads the join's result through
#: the same typed door as any node result (the parent-results query on the edge
#: ledger). The outbox's consumer insert stays as the belt (the arbiter's
#: idempotency key conflicts with the static row — no double dispatch).
FORK_CONSUMER_EDGES_SQL = """\
INSERT INTO {schema}.wf_edge (child_id, parent_id, flow_id, failure_policy)
SELECT c.id, $1, $2, p.policy
FROM unnest($3::text[], $4::text[]) AS p(key, policy)
JOIN {schema}.jobs c ON c.step_key = p.key
  AND (c.metadata->>'flow_id')::uuid = $2
"""


# The public edge writer (the fork's FORK_EDGES_SQL is the fork-internal
# one; this is the single-edge insert the public join path uses): a joined
# node's incoming edges are the join counter's truth — a join declared
# without them is a stranded invisible join (the rederive arm diagnoses it
# metadata.blocking_reason='orphan_parent'; the declarative API refuses it
# at build time, definitions.validate_fork / validate_join_spec).
NODE_EDGE_SQL = """\
INSERT INTO {schema}.wf_edge (child_id, parent_id, flow_id, failure_policy)
VALUES ($1, $2, $3, $4)
"""


FLOW_STATUS_SQL = """\
SELECT id, status FROM {schema}.jobs WHERE id = $1
"""


# ── The failed-parent propagation ──────────────────────────────────

# The fail-closed peer-cascade: a parent's terminal failure resolves every
# fail_closed join counting this parent by a flow-scoped transition set,
# one statement (one snapshot, one tx — the cascade is the linearization,
# the same shape cancel's flip is):
#
#   * the joined node → blocked: blocking_reason='failed_parent' + the
#     failed parent named on the record (metadata.failed_parent) — the
#     joined node's side of the counter is resolved by this stamp (the
#     rederive arm locks blocking_reason='join' rows only, so a stamped
#     row is never re-reconciled, never fired — it rests visible-blocked,
#     never a hanging join);
#   * the peers (the blocked joins' other parents, still non-terminal,
#     not join-wait themselves — a nested join's own counter is its
#     ledger's truth and resolves through the sweep's recount once its
#     parents terminal) carry the structured metadata.peer_cancel record
#     ({by: 'peer_failure', cascade_from: <the failed node>}). Resting
#     peers terminalize here with the cancel-origin error class; running
#     peers keep their status, claim, and reservation under cooperative
#     phase 1, and their own terminal writer records that class on unwind;
#   * THE COMPLETE RESTING-PEER TERMINAL TRANSITION: one
#     root-ordered atomic transition per resting peer winner — the job
#     terminal, the reservation removal, the winner's EXACT current-claim
#     ledger fence (the ONE shared association core, status domain
#     running/awaited/crashed, then the captured ledger id + pre-update
#     instant), and exactly one ordinary job_events state_change with the
#     winner's captured pre-update from_state, the peer-failure cause, and
#     the additive non-narrowing claim_attempt / released-width details. A
#     never-claimed pending peer still terminalises, removes its
#     reservation, and writes its event (the winner set owns the event
#     cardinality, never the ledger match); no ledger row is fabricated;
#     stale/already-terminal non-winners, older epochs, sibling ctx.substep
#     rows, map siblings, and terminal history are untouched. Running peers
#     are deliberately outside this terminal/event/fence set.
#   * the workflow -> failed: the separate gated statement
#     (`WF_FLOW_FAILED_GATED_SQL`) — this statement's blocked stamp and peer
#     cancellation are not conditional on the root flip, while the non-drainage
#     fence is.
#
# The caller holds the root row lock first so this statement's locks (blocked
# join rows, then peer rows) always follow the canonical lock order.
#
# Every write is guarded: the block only join-wait rows not already
# stamped; the cancel only pending/scheduled/running rows. A re-run of
# this statement after a rolled-back tx is idempotent — a fenced/terminal
# state updates nothing.
FAIL_CLOSED_CASCADE_SQL = """\
WITH edges AS (
    SELECT e.child_id
    FROM {schema}.wf_edge e
    WHERE e.parent_id = $1::uuid
      AND e.failure_policy = 'fail_closed'
),
blocked AS (
    UPDATE {schema}.jobs j
    SET metadata = j.metadata || $2::text::jsonb
    FROM edges
    WHERE j.id = edges.child_id
      AND j.status = 'pending'
      AND j.deps_pending > 0
      AND j.metadata @> '{{"blocking_reason": "join"}}'::jsonb
      AND NOT j.metadata @> '{{"blocking_reason": "failed_parent"}}'::jsonb
    RETURNING j.id
),
peer_targets AS (
    -- THE TWO-BRANCH PEER TRANSITION (the same law the operator cancel's
    -- templates obey): a RESTING peer (pending/scheduled) is cancelled
    -- outright — nothing is executing it, so the terminal is the complete
    -- transition (reservation released, current claim fenced below, one
    -- truthful event). A RUNNING peer still has a worker coroutine
    -- executing its body: flipping it to 'cancelled' here would fence the
    -- claim and fail the root under a body that is still doing work, so
    -- this statement only takes phase 1 (the cooperative mark) on it —
    -- status and claim untouched, `cancel_phase` raised, the request
    -- stamped, and the `peer_cancel` cause merged — and the peer's own
    -- terminal writer records the running-to-terminal event once the body
    -- unwinds. The `locked_by_worker` of a marked running peer is returned
    -- as the post-commit wake-up target (the heartbeat cancel poll is the
    -- durable backstop).
    --
    -- THE PRE-UPDATE CAPTURE (the same law the cancel templates obey): the
    -- UPDATE's own row lock is the race control, and its RETURNING reads the
    -- version that lock handed it — OLD for the winner's actual pre-update
    -- status and its validated old page-width reservation (so a wake that
    -- commits while this statement waits is what the event reports), the
    -- row's own NEW columns for the claim identity. The winner set is the
    -- joins' OTHER parents (EXISTS — a peer parented to two blocked joins
    -- appears exactly once, never duplicated into a second event), not
    -- join-wait themselves. A `FOR UPDATE` pre-read would pay a second lock
    -- acquisition and a second round of EPQ for the same rows.
    UPDATE {schema}.jobs p
    SET status = CASE WHEN p.status = 'running' THEN p.status ELSE 'cancelled' END,
        finished_at = CASE
            WHEN p.status = 'running' THEN p.finished_at
            ELSE clock_timestamp()
        END,
        error_class = CASE
            WHEN p.status = 'running' THEN p.error_class
            ELSE $3::text
        END,
        cancel_phase = CASE
            WHEN p.status = 'running' THEN GREATEST(p.cancel_phase, 1)
            ELSE p.cancel_phase
        END,
        cancel_requested_at = CASE
            WHEN p.status = 'running'
                THEN COALESCE(p.cancel_requested_at, clock_timestamp())
            ELSE p.cancel_requested_at
        END,
        -- THE TERMINAL REMOVES THE RESERVATION KEY: a resting
        -- peer's cancel removes any held page-width reservation in the
        -- same winning statement (the cancel-origin marker still rides
        -- the same metadata write). A running peer keeps its reservation
        -- — its own terminal write owns that release.
        metadata = CASE
            WHEN p.status = 'running'
                THEN p.metadata || '{{"cancel_phase": "cooperative"}}'::jsonb || $4::text::jsonb
            ELSE (p.metadata - 'wf_emit_reservation') || $4::text::jsonb
        END
    WHERE p.id <> $1::uuid
      AND p.status IN ('pending', 'scheduled', 'running')
      AND NOT (p.deps_pending > 0
               AND p.metadata @> '{{"blocking_reason": "join"}}'::jsonb)
      AND EXISTS (
          SELECT 1
          FROM {schema}.wf_edge sib
          WHERE sib.parent_id = p.id
            AND sib.child_id IN (SELECT child_id FROM edges)
      )
    RETURNING p.id, OLD.status::text AS from_state,
              (p.status = 'running') AS cooperative,
              p.locked_by_worker,
              -- THE CLAIM IDENTITY comes from the row version this write
              -- actually locked (post-EPQ), never from a re-read of the
              -- statement's snapshot: a claim that commits while this
              -- statement waits for the peer's row lock must move the
              -- association to the NEW epoch's ledger row, and a snapshot
              -- re-read would fence the old epoch's history. The claim
              -- row itself is read by the POST-WIN FENCE statement below
              -- (`fence_current_claim_sql`), whose snapshot follows this
              -- write — a claim committed mid-wait is invisible to THIS
              -- statement's ledger read, so the fence cannot be decided
              -- here.
              p.claim_epoch, p.step_key, p.map_index,
              {wf_emit_validated_reservation_width} AS released_emit_reservation_width
),
resting_peers AS MATERIALIZED (
    -- The winners whose transition is complete here: the fence, the event
    -- and the capacity arithmetic belong to THESE rows only.
    SELECT * FROM peer_targets WHERE NOT cooperative
),
current_claim AS (
    -- THE ONE SHARED ASSOCIATION CORE (`_sql_claim.current_claim_join`):
    -- job_id + the CURRENT claim_epoch + the exact step_key + the
    -- null-safe map_index — no attempt-equality leg (every non-consuming
    -- release refunds the displayed ordinal below the recorded claim's
    -- attempt while the current epoch stands) and no park-metadata test
    -- (the epoch identifies the current claim across every refund
    -- representation) — with this disposition's own nonterminal status
    -- domain AND the strict single-row maximality: the ledger's arbiter
    -- makes same-job/same-epoch/same-step/same-map rows with different
    -- attempts distinct, so the maximality probe (highest attempt, then
    -- the latest updated_at, then the highest id) is what makes ONE job
    -- winner unable to associate two rows — two fences and two events
    -- for one winner is the defect the probe closes. The captured ledger
    -- id + pre-update instant are the exact fence; the captured attempt
    -- is a NON-NARROWING recorded fact.
    SELECT f.id AS job_id, l.id AS ledger_id, l.updated_at AS claimed_at,
           l.attempt AS claim_attempt
    FROM resting_peers AS f
    JOIN {schema}.wf_step_ledger AS l
      ON {current_claim_join}
),
fenced_ledger AS (
    -- The exact writer fence: ONLY the captured current row (its own id +
    -- its pre-update instant) changes to `fenced`; older epochs, sibling
    -- substeps, map siblings, and terminal history are byte-for-byte
    -- untouched.
    UPDATE {schema}.wf_step_ledger AS l
    SET status = 'fenced', error_class = $3::text,
        updated_at = clock_timestamp()
    FROM current_claim AS c
    WHERE l.id = c.ledger_id
      AND l.updated_at = c.claimed_at
    RETURNING l.id
), evt AS (
    -- THE AUDIT LEG: exactly one state_change per ACTUAL peer winner,
    -- driven from the peers winner set (never through an inner join to
    -- current_claim — a never-claimed pending peer still records its
    -- event), with the captured pre-update from_state, the peer-failure
    -- cause, and the optional non-narrowing details under
    -- jsonb_strip_nulls (a valid zero width stays visible; an absent
    -- current claim omits its field).
    INSERT INTO {schema}.job_events (job_id, occurred_at, kind, detail)
    SELECT f.id, clock_timestamp(), 'state_change',
           jsonb_strip_nulls(jsonb_build_object(
               'from_state', f.from_state,
               'to_state', 'cancelled',
               'error_class', $3::text,
               'peer_cancel', jsonb_build_object(
                   'by', 'peer_failure', 'cascade_from', $1::uuid::text
               ),
               'claim_attempt', c.claim_attempt,
               'released_emit_reservation_width', f.released_emit_reservation_width
           ))
    FROM resting_peers AS f
    LEFT JOIN current_claim AS c ON c.job_id = f.id
)
SELECT (SELECT count(*) FROM blocked) AS blocked,
       (SELECT count(*) FROM resting_peers) AS peers_cancelled,
       (SELECT count(*) FROM peer_targets WHERE cooperative) AS peers_cooperating,
       -- THE WON PEER IDS for the post-win fence (`fence_current_claim_sql`,
       -- the engine's next statement): every peer this statement actually
       -- terminalised, so the fence keys on exactly these rows.
       (SELECT coalesce(array_agg(f.id), '{}'::uuid[]) FROM resting_peers AS f)
           AS cancelled_ids,
       -- THE POST-COMMIT WAKE-UP TARGETS: the workers holding a running peer
       -- this statement cooperatively marked. The caller NOTIFYs them after
       -- its own commit (the heartbeat cancel poll is the durable backstop),
       -- so the body observes the mark without waiting for the next poll.
       (SELECT coalesce(jsonb_agg(jsonb_build_object(
                   'id', f.id, 'locked_by_worker', f.locked_by_worker)), '[]'::jsonb)
        FROM peer_targets AS f
        WHERE f.cooperative AND f.locked_by_worker IS NOT NULL)
           AS notify_targets
""".replace(
    "{current_claim_join}", current_claim_join("f", "l", ("running", "awaited", "crashed"))
).replace("{wf_emit_validated_reservation_width}", validated_reservation_width("OLD"))

#: THE ROOT'S OWN GATED FAILURE (N1): its own statement — its own fresh
#: snapshot, taken after the root lock's grant — so the unresolved-live
#: gate decides from the ROWS AS THEY STAND NOW (a promotion the drain
#: committed while this transaction waited on the root is visible). The
#: maintenance seat's own law, applied at the cascade seat: a live
#: unresolved node (a promoted pending source, a running node) withholds
#: the root's failure; the maintenance's later pass owns the finalize once
#: the live work rests. The caller takes the root row lock first
#: (`_resolve_failed_parent` takes `emit_root_lock` before the cascade;
#: maintenance holds it per row), so this statement deliberately carries no
#: second lock-acquisition CTE — one root-lock owner per transaction.
WF_FLOW_FAILED_GATED_SQL = (
    (
        """\
WITH failed AS (
    UPDATE {schema}.jobs f
    SET status = 'failed',
        finished_at = clock_timestamp(),
        error_class = $2::text
    WHERE f.id = $1::uuid
      AND f.status NOT IN ('succeeded','failed','cancelled','crashed','abandoned')
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs n
          WHERE (n.metadata->>'flow_id')::uuid = f.id
            AND n.metadata ? 'flow_id'
            AND n.step_key <> '__flow__'
            AND n.id <> f.id
            -- THE MAINTENANCE SEAT'S OWN LIVENESS PREDICATE: a RUNNING
            -- ordinary graph member is unresolved live work regardless of
            -- any ``metadata.blocking_reason`` it still carries (a fired
            -- join row keeps ``blocking_reason='join'`` while its body
            -- executes). A pending/scheduled row is resolved only by a
            -- genuine blocked representation: a fired join's retained
            -- ``join`` marker and a ``body_unavailable`` loudness record at
            -- ``deps_pending = 0`` are still claimable work, not resolutions.
            AND (n.status = 'running'
                 OR (n.status IN ('pending', 'scheduled')
                     AND (NOT (n.metadata ? 'blocking_reason')
                          OR (n.deps_pending = 0
                              AND n.metadata->>'blocking_reason'
                                  IN (__CLAIMABLE_MARKERS__)))))
            AND """
        + ordinary_member_predicate("n")
        + """
      )
    RETURNING f.id
),
-- The run's own seat: a gated root failure ends the run right here, so its
-- run_reservations hold is released in the same transaction (the barrier
-- withholds the release while a cooperatively marked node still unwinds —
-- that node's own terminal is then the release's door).
__released_run_slots__SELECT (SELECT count(*) FROM failed)::int AS flow_failed
"""
    )
    .replace(
        "__released_run_slots__",
        # Why: the fragment is module-constant text holding only the validated
        # schema token; every value is $-bound.
        released_run_slots_cte("SELECT id FROM failed") + "\n",
    )
    .replace("__CLAIMABLE_MARKERS__", CLAIMABLE_MARKERS_SQL)
)


# The absorbed fan-in (the collect / maybe policies): a failed child whose
# edge declared an absorbing policy does not cascade — its failure fans in
# as the typed FailureInfo item appended to each absorbing join's
# ``metadata.failures`` array (the full attempt history rides the item —
# the ledger rows are read in this statement; the detail never leaves the
# ledger/attempts). The join row's counters still resolve through the
# decrement (the failed child is resolved): the join fires when the last
# child terminalizes, strictly after every ladder attempt (the fan-in
# lands in the same tx, before the fire's decrement reads 0). The
# statement returns the history + the edge's own policy (the item names
# the policy that absorbed it — the envelope must not lie about which
# policy ran); the engine builds the typed item through the
# FailureInfo door — one wire shape, never a re-spelled envelope.
COLLECT_FAN_IN_SQL = """\
WITH history AS (
    SELECT jsonb_agg(
               jsonb_build_object(
                   'attempt', l.attempt,
                   'error_class', l.error_class,
                   'error_message', l.error_message
               ) ORDER BY l.attempt, l.claim_epoch, l.created_at, l.id
           ) AS attempts
    FROM {schema}.wf_step_ledger l
    WHERE l.flow_id = $2::uuid
      AND l.step_key = $3::text
      AND COALESCE(l.map_index, -1) = COALESCE($4::bigint, -1)
      AND l.status IN ('succeeded', 'failed')
)
SELECT j.id AS join_job_id,
       e.failure_policy AS policy,
       COALESCE((SELECT history.attempts FROM history), '[]'::jsonb) AS attempts
FROM {schema}.jobs j
JOIN {schema}.wf_edge e ON e.child_id = j.id
WHERE e.parent_id = $1::uuid
  AND e.failure_policy IN ('collect', 'maybe')
  AND j.status = 'pending'
  AND j.deps_pending > 0
"""


# The fan-in's append (the absorbing join row's ``failures`` array grows
# by this child's item) — keyed per join row (the fan-in read above
# returns the joins; this write lands the item). Keyed single row; the
# append is jsonb concat on the array.
# The fan-in's append, bounded (the unbounded-jsonb policy): the collect's ``failures`` array truncates at the
# byte cap — over the cap, the row compacts: the array is replaced by the
# bounded summary (the ``"__truncated__": N`` marker counting the items no
# longer spelled on the row + the ledger pointer), and the full detail
# stays on the ledger/attempts (the record never loses it — the ledger is
# the collector's source of truth, the join row the bounded summary).
# Keyed per join row; the append is jsonb concat on the array. The three
# arms, in order: (1) the row already compacted (a non-array summary) →
# the marker increments, the row stays bounded forever; (2) the append
# fits → the array grows by the item; (3) the append would exceed the cap
# → the compaction (marker = every item the summary no longer spells).
COLLECT_FAN_IN_APPEND_SQL = """\
UPDATE {schema}.jobs j
SET metadata = jsonb_set(
        j.metadata,
        '{{failures}}',
        CASE
            WHEN jsonb_typeof(COALESCE(j.metadata->'failures', '[]'::jsonb)) <> 'array'
                THEN jsonb_set(
                        j.metadata->'failures',
                        '{{__truncated__}}',
                        to_jsonb(
                            COALESCE(
                                (j.metadata->'failures'->>'__truncated__')::int, 0
                            ) + 1
                        )
                    )
            WHEN octet_length(
                     (
                         COALESCE(j.metadata->'failures', '[]'::jsonb) || $2::text::jsonb
                     )::text
                 ) <= $3::int
                THEN COALESCE(j.metadata->'failures', '[]'::jsonb) || $2::text::jsonb
            ELSE jsonb_build_object(
                     '__truncated__',
                     jsonb_array_length(COALESCE(j.metadata->'failures', '[]'::jsonb))
                         + 1,
                     'detail_home',
                     'the FailureInfo details live in wf_step_ledger (the '
                     'ledger/attempts); this row carries the bounded summary',
                     'flow_id',
                     j.metadata->>'flow_id'
                 )
        END,
        true
    )
WHERE j.id = $1
RETURNING j.id
"""


# The failed child's absorbed-side decrement (the absorbing policies): DECREMENT_SQL's
# shape scoped to the absorbing policies (collect | maybe — the edges
# whose declared policy absorbs the failure) — a fail_closed edge's side
# is resolved by the cascade's block stamp (never by a decrement: the
# join must not become firable over a failed parent).
#
# The flow-alive guard is the fence, not the policy (flow-fenced arm):
# when the flow is already terminal (the fail_closed leg flipped it
# in this same tx), the refusing decrement is a fenced resolution — and a
# fenced decrement is not absorption. The edge's declared policy alone
# absorbs nothing: the sweep's flow-fenced arm (REDERIVE_SWEEP_SQL) gives
# the join the blocked-with-reason terminal state, and the absorption
# record (WORKFLOW_NODES_SQL / the maintenance leg's has_failed) reads
# the join row's terminal-block stamp — never the edge's declaration —
# so the derivation can say 'failed' for the failed-closed run (the
# envelope never lies).
DECREMENT_ABSORBED_SQL = (
    """\
WITH flow_alive AS (
    SELECT 1 AS ok
    FROM {schema}.jobs f
    WHERE f.id = $2
      AND f.status NOT IN {terminal}
)
UPDATE {schema}.jobs j
SET deps_pending = j.deps_pending - 1
FROM {schema}.wf_edge e
WHERE e.parent_id = $1
  AND e.child_id = j.id
  AND e.failure_policy IN ('collect', 'maybe')
  AND j.deps_pending > 0
  AND j.status = 'pending'
  AND EXISTS (SELECT 1 FROM flow_alive)
"""
    + _DECREMENT_ZERO_GUARD_SQL
    + """
RETURNING j.id, j.deps_pending
"""
)


# ── the deferral disposition's statement (the wf face of the vanilla
#    consumer's catch — the Snooze / RetryAfter row dispositions) ────────
#
# A workflow body raising the vanilla surface's typed control-flow signals
# (``taskq.exceptions.Snooze`` / ``RetryAfter``) resolves to one of the
# named dispositions (``api/_runner_defer.DeferralDisposition``), and this
# statement is the disposition's whole row law — the vanilla
# ``mark_snoozed`` / ``mark_retry_after_consume_{true,false}`` arms
# (``backend/_sql_templates.py``) mirrored onto the wf finalize's own
# fence vocabulary:
#
#   * the row re-schedules: ``scheduled_at = clock_timestamp() + delay``,
#     status 'scheduled' ('pending' for a zero effective delay) — the same
#     live-row shape the ladder's own NODE_REPEND_SQL_TEMPLATE writes, so
#     both doors re-claim it (the dev tick's claimable scan directly; the
#     fleet through the leader's scheduled→pending promotion sweep 3);
#   * the attempt arm (the vanilla dispositions' refund law,
#     ``ATTEMPT_REFUND_SQL``): a non-consuming deferral did not execute —
#     the claim's increment is refunded (floored at 0), so ``max_attempts``
#     is never exhausted by deferrals alone and the re-claim re-mints the
#     same attempt ordinal (the ledger's arbiter row is re-used — the
#     record never grows per snooze). A consuming ``RetryAfter`` keeps the
#     increment — the burn is the budget's own charge (the vanilla
#     mark_retry_after_consume_true's shape), bounded by the budget gate
#     below;
#   * the non-consuming delay carries the vanilla's deferral floor
#     (``MIN_DEFERRAL_INTERVAL`` — the monopolisation guard: a zero/now
#     snooze must not park the node at the head of the dispatch order,
#     one claim/refund round trip per cycle). The consuming arm keeps the
#     raw delay: an immediate consuming retry is a real execution, bounded
#     by the budget it spends;
#   * the counters: ``snooze_count`` moves for the refunding arms only (a
#     consuming retry is not a snooze — the vanilla's own accounting);
#   * the deferral stamp (the run page's visibility — the operator's
#     "why is this step sitting here" answer): the signal, the budget
#     face, and the disposition's own post-attempt ordinal, derived in
#     this statement (the eighth rule: derived values are written only by
#     the statement that derives them). The stamp's ``attempt`` is the
#     row-disposition discriminator the run page reads: the label renders
#     only while the row still sits at this deferral's own reschedule
#     (status 'scheduled' and attempt == the stamp's), so a later ladder
#     repend — the one other 'scheduled' writer, at a strictly greater
#     attempt — never reads as a live deferral;
#   * the lease-clear trio + ``assignment_routed = true`` (the vanilla
#     deferral arms' own set): the claim is released, and the row routes
#     by the actor's current assignment from here on (the routing
#     contract in ``backend/_dispatch_sql.py``);
#   * the cancel fence (the vanilla deferral arms' own law — "an operator
#     cancel in flight wins over the deferral" — on either carrier: the wf
#     cancel's own mark vocabulary, ``CANCEL_NODES_SQL_TEMPLATE``'s
#     ``metadata.cancel_phase``, and the vanilla cancel's own column mark
#     — ``PostgresBackend.write_cancel_request``'s ``cancel_request``
#     template, ``cancel_requested_at = now, cancel_phase = 1`` on the
#     running row —
#     a mark a wf node row can carry like any job): a row carrying either
#     mark must never match the deferral arm — the merge below would
#     otherwise read as never-cancelled and the operator's request would
#     be laundered mid-flight (and the vanilla arms' own
#     ``cancel_phase = 0 / cancel_requested_at = NULL`` resets, mirrored
#     into the set below, would wash the column mark off the record). The
#     marked row answers the CANCEL_FENCED verdict (the runner
#     terminalises it through the wf terminal door, the vanilla cancel
#     ladder's own face), never a deferral; the resets are therefore only
#     ever reachable on a clean row — never laundry;
#   * the claim fence (the finalize's own CAS vocabulary: status +
#     worker + attempt + claim_epoch): a zombie's deferral matches
#     NOTHING — no verdict row — and the runner records the attempt
#     'fenced' on the ledger (never a running row left forever);
#   * the budget gate (the consuming arm's only vanilla exit —
#     mark_retry_after_consume_true's max_attempts fence): a consuming
#     retry past the budget answers the exhausted verdict — the runner
#     routes it through the wf terminal door (the ledger's failed row +
#     the failed-parent cascade ride finalize_node; the vanilla's own class +
#     message). The refunding arms are unconditional here: a deferral
#     that never ran spends nothing.
#
# Every write is keyed to the one claimed node row (never a scan); the
# two read CTEs (exhausted / cancel_fenced) write nothing — the verdict
# is named, the wf terminal door owns every death.
NODE_DEFER_SQL = """\
WITH params AS (
    SELECT $1::uuid AS job_id,
           $2::uuid AS worker_id,
           $3::interval AS delay,
           $4::int AS attempt,
           $5::bigint AS claim_epoch,
           $6::text AS disposition,
           $7::text AS signal_name,
           -- THE NON-CONSUMING DEFERRAL FLOOR (the vanilla mark_snoozed's
           -- own guard): only the refunding arms carry it; the consuming
           -- arm keeps the raw delay.
           CASE WHEN $6::text = 'retry_after_consuming' THEN $3::interval
                ELSE GREATEST($3::interval, {min_deferral_interval}) END
               AS effective_delay,
           -- THE DISPOSITION'S OWN POST-ATTEMPT ORDINAL (the refund law
           -- above; the fence guarantees j.attempt = $4 at write time).
           CASE WHEN $6::text = 'retry_after_consuming' THEN $4::int
                ELSE GREATEST($4::int - 1, 0) END
               AS post_attempt
),
-- Only the policy-classified arm reads this metadata domain. Missing count is
-- zero; malformed count/budget deliberately refuses and rolls the whole row law
-- back instead of resetting a bound. The exact current count and increment are
-- evaluated under the same statement's claim fence as the job transition.
retry_input AS (
    SELECT j.id,
           CASE
             WHEN NOT (j.metadata->'wf_retry' ? 'non_consuming_count') THEN 0
             WHEN j.metadata #>> '{wf_retry,non_consuming_count}' ~
                  '^(0|[1-9][0-9]*)$'
                  AND (
                      length(j.metadata #>> '{wf_retry,non_consuming_count}') < 10
                      OR (
                          length(j.metadata #>> '{wf_retry,non_consuming_count}') = 10
                          AND (j.metadata #>> '{wf_retry,non_consuming_count}') <= '2147483647'
                      )
                  )
               THEN (j.metadata #>> '{wf_retry,non_consuming_count}')::int
             ELSE NULL::int
           END AS current_count,
           CASE
             WHEN j.metadata #>> '{wf_retry,non_consuming_limit}' ~
                  '^[1-9][0-9]*$'
                  AND (
                      length(j.metadata #>> '{wf_retry,non_consuming_limit}') < 10
                      OR (
                          length(j.metadata #>> '{wf_retry,non_consuming_limit}') = 10
                          AND (j.metadata #>> '{wf_retry,non_consuming_limit}') <= '2147483647'
                      )
                  )
               THEN (j.metadata #>> '{wf_retry,non_consuming_limit}')::int
             ELSE NULL::int
           END AS limit_count
    FROM {schema}.jobs AS j
    WHERE j.id = (SELECT job_id FROM params)
      AND (SELECT disposition FROM params) = 'retry_after_non_consuming'
),
deferred AS (
    UPDATE {schema}.jobs j
    SET status = CASE WHEN (SELECT effective_delay FROM params) > interval '0'
                      THEN 'scheduled'::"{schema}".job_status
                      ELSE 'pending'::"{schema}".job_status END,
        scheduled_at = clock_timestamp() + (SELECT effective_delay FROM params),
        finished_at = NULL,
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        last_heartbeat_at = NULL,
        -- THE CANCEL COLUMNS' RESET (the vanilla mark_snoozed's own SET,
        -- mirrored): the deferral returns the row to the dispatch pool
        -- carrying NO cancel request — the columns reset with the claim.
        -- SAFE BECAUSE THE FENCE REFUSES THE MARKED ROW (below): the
        -- resets can only ever land on a row that carried NO cancel
        -- mark — a marked row is fenced, never laundered.
        cancel_phase = 0,
        cancel_requested_at = NULL,
        attempt = (SELECT post_attempt FROM params),
        snooze_count = CASE WHEN $6::text IN (
                                    'retry_after_consuming',
                                    'retry_after_non_consuming'
                                ) THEN j.snooze_count
                            ELSE j.snooze_count + 1 END,
        -- THE DEFERRAL STAMP (the run page's visibility — see the block
        -- comment): the signal + the budget face + the disposition's own
        -- post-attempt ordinal, one derived write. The caller-held-page mark
        -- is an episode fact of the claim being closed, so it never rides
        -- into the deferred episode.
        metadata = (j.metadata - 'wf_caller_emit_hold') || jsonb_build_object(
            'wf_deferral',
            jsonb_build_object(
                'signal', (SELECT signal_name FROM params),
                'consume_budget', $6::text = 'retry_after_consuming',
                'attempt', (SELECT post_attempt FROM params)
            )
        ) || CASE
            WHEN $6::text <> 'retry_after_non_consuming' THEN '{}'::jsonb
            ELSE jsonb_build_object(
                'wf_retry',
                COALESCE(j.metadata->'wf_retry', '{}'::jsonb) || jsonb_build_object(
                    'non_consuming_count',
                        (SELECT current_count FROM retry_input) + 1,
                    'non_consuming_limit', (SELECT limit_count FROM retry_input)
                )
            )
        END,
        -- A deferral returns a claimed row to the pending pool, so it
        -- routes by the actor's current assignment from here on (the
        -- routing contract in taskq/backend/_dispatch_sql.py; the
        -- vanilla deferral arms' own SET).
        assignment_routed = true
    WHERE j.id = (SELECT job_id FROM params)
      -- THE CLAIM FENCE (the finalize's own CAS vocabulary).
      AND j.status = 'running'
      AND j.locked_by_worker = (SELECT worker_id FROM params)
      AND j.attempt = (SELECT attempt FROM params)
      AND j.claim_epoch = (SELECT claim_epoch FROM params)
      -- THE CANCEL FENCE (the wf cancel's own mark — the block
      -- comment), on EITHER carrier: the wf cancel's metadata stamp
      -- AND the vanilla cancel's own COLUMN mark (the
      -- write_cancel_request's cancel_request template —
      -- cancel_requested_at = now, cancel_phase = 1 on the running
      -- row). An operator cancel in
      -- flight WINS over the deferral on both faces; the resets above
      -- can therefore only ever land on a clean row (never laundry).
      AND j.cancel_phase = 0
      AND NOT j.metadata ? 'cancel_phase'
      -- THE BUDGET GATE (the consuming arm's only exit — the block
      -- comment); the refunding arms are unconditional.
      AND (
          (
              $6::text = 'retry_after_consuming'
              AND (
                  j.retry_kind = 'indefinite'
                  OR (j.retry_kind = 'transient' AND j.attempt < j.max_attempts)
              )
          )
          OR (
              $6::text = 'retry_after_non_consuming'
              AND EXISTS (
                  SELECT 1 FROM retry_input AS r
                  WHERE r.current_count + 1 < r.limit_count
              )
          )
          OR $6::text NOT IN (
              'retry_after_consuming', 'retry_after_non_consuming'
          )
      )
    RETURNING j.id
),
exhausted AS (
    -- THE BUDGET'S BOUND, read on the SAME fenced row the deferred arm
    -- keys (the vanilla mark_retry_after_consume_true's max_attempts
    -- arm, the arm order preserved: the cancel mark outranks it). This
    -- arm WRITES NOTHING — the wf terminal door owns every node death;
    -- the statement only names the verdict.
    SELECT j.id
    FROM {schema}.jobs j
    WHERE j.id = (SELECT job_id FROM params)
      AND j.status = 'running'
      AND j.locked_by_worker = (SELECT worker_id FROM params)
      AND j.attempt = (SELECT attempt FROM params)
      AND j.claim_epoch = (SELECT claim_epoch FROM params)
      AND j.cancel_phase = 0
      AND NOT j.metadata ? 'cancel_phase'
      AND $6::text = 'retry_after_consuming'
      AND j.retry_kind <> 'indefinite'
      AND (j.retry_kind = 'non_retryable' OR j.attempt >= j.max_attempts)
      AND NOT EXISTS (SELECT 1 FROM deferred)
),
non_consuming_exhausted AS (
    -- Persist the exact terminal counter (saturated replays keep the budget)
    -- while leaving the running claim for the caller's ordinary terminal CAS.
    UPDATE {schema}.jobs AS j
    SET metadata = j.metadata || jsonb_build_object(
        'wf_retry',
        COALESCE(j.metadata->'wf_retry', '{}'::jsonb) || jsonb_build_object(
            'non_consuming_count', LEAST(r.current_count + 1, r.limit_count),
            'non_consuming_limit', r.limit_count
        )
    )
    FROM retry_input AS r
    WHERE j.id = r.id
      AND j.status = 'running'
      AND j.locked_by_worker = (SELECT worker_id FROM params)
      AND j.attempt = (SELECT attempt FROM params)
      AND j.claim_epoch = (SELECT claim_epoch FROM params)
      AND j.cancel_phase = 0
      AND NOT j.metadata ? 'cancel_phase'
      AND r.current_count + 1 >= r.limit_count
      AND NOT EXISTS (SELECT 1 FROM deferred)
    RETURNING j.id
),
malformed_non_consuming AS (
    SELECT j.id
    FROM {schema}.jobs AS j
    JOIN retry_input AS r ON r.id = j.id
    WHERE j.status = 'running'
      AND j.locked_by_worker = (SELECT worker_id FROM params)
      AND j.attempt = (SELECT attempt FROM params)
      AND j.claim_epoch = (SELECT claim_epoch FROM params)
      AND j.cancel_phase = 0
      AND NOT j.metadata ? 'cancel_phase'
      AND (r.current_count IS NULL OR r.limit_count IS NULL)
      AND NOT EXISTS (SELECT 1 FROM deferred)
),
cancel_fenced AS (
    -- THE CANCEL WINS (the vanilla deferral's own law — the block
    -- comment): a clean claimed row carrying the cancel mark on EITHER
    -- carrier — the wf cancel's metadata stamp OR the vanilla cancel's
    -- own column mark (the admin job-page cancel's arm). Also writes
    -- nothing; the runner terminalises the node 'cancelled' through the
    -- wf terminal door (the vanilla cancel ladder's face).
    SELECT j.id
    FROM {schema}.jobs j
    WHERE j.id = (SELECT job_id FROM params)
      AND j.status = 'running'
      AND j.locked_by_worker = (SELECT worker_id FROM params)
      AND j.attempt = (SELECT attempt FROM params)
      AND j.claim_epoch = (SELECT claim_epoch FROM params)
      AND (j.metadata ? 'cancel_phase' OR j.cancel_phase <> 0)
      AND NOT EXISTS (SELECT 1 FROM deferred)
)
SELECT 'deferred'::text AS verdict, id AS job_id FROM deferred
UNION ALL
SELECT 'exhausted'::text AS verdict, id AS job_id FROM exhausted
UNION ALL
SELECT 'exhausted'::text AS verdict, id AS job_id FROM non_consuming_exhausted
UNION ALL
SELECT 'malformed_counter'::text AS verdict, id AS job_id FROM malformed_non_consuming
UNION ALL
SELECT 'cancel_fenced'::text AS verdict, id AS job_id FROM cancel_fenced
"""
