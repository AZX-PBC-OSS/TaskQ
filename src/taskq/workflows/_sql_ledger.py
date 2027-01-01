"""The ledger statement constants : the step-ledger claim (one round trip), the memoized-result read, the terminal + fence writes, the run-key arbiter's insert/read, and the two producer-edge run reads (the bounded-admission count and the windowed-dedupe preflight).

The schema identifier is the only interpolated value (validated at
WorkflowSql.build); every caller-controlled value uses ``$N`` parameter
binding. See _sql.py for the bundle and the JSONB-landmine rule.
"""

from __future__ import annotations

# The step-ledger claim: one round trip, the idempotent-claim shape —
# INSERT ... ON CONFLICT DO UPDATE ... RETURNING, never check-then-insert
# (verified 30 reps x 10 concurrent). A fresh claim inserts status='running'
# (the attempt increments at claim, the only grant of work); a conflicting
# claim returns the existing row — the claim arbiter
# (wf_step_ledger_claim_uniq, 01.00.24_03 + 01.00.42_01: (flow_id, step_key,
# COALESCE(map_index, -1), attempt, claim_epoch)) physically blocks
# double-recording, and the ledger terminal write rides the
# finalize's own transaction. claim_epoch joins the arbiter because the
# physical attempt ordinal is refunded and reminted by the capacity park's
# 1 -> 0 -> 1 cycle: every dispatch claim records its OWN ledger row, so the
# parked attempt's 'awaited' record survives beside the resumed attempt's
# terminal. The in-process driver's own claim binds the CAS-granted epoch
# (the same pair every context/finalize fence carries); a synthetic
# caller with no dispatch claim behind it stamps 0.
#
# map_index, -1. map children of one step key are different claims (the run-key
# contract) — a conflict target omitting map_index collapses them onto one row
# (child 1's claim returns child 0's row, the terminal write overwrites, the
# memoized replay returns the wrong child's result). The expression spells the
# index verbatim — an ON CONFLICT target infers only an arbiter carrying the
# identical expression.
#
# THE TWO ROW SOURCES. Both arms share the arbiter and the RETURNING shape
# (one spelling of the claim); they differ in the row they insert, and the
# difference is the ATTEMPT-ENTRY GUARD. ``_VALUES_ROW`` records the claim
# unconditionally — the reiteration claim (a loop iteration's own ledger row,
# ``ctx.substep``) runs INSIDE an attempt whose entry already proved the job
# live, and a cancel mid-body is answered by the terminal CAS, never by
# refusing the record. ``_LIVE_ROW`` inserts only if the job IS the
# claimant's own live claim — same row, ``running``, the attempt and epoch
# this claim was granted — and it inserts NOTHING otherwise, so a caller that
# lost the row gets no claim back and must not execute. That is the entry
# door's half of the fleet-claim law: a dispatch grant (or a dev CAS) is the
# RIGHT to run a step, and the right ends when the row leaves ``running``
# (cancel, cascade, lease lapse). Recording a fresh ``running`` claim after
# that point would put a live ledger row — and the body's external effects —
# beside an already-terminal job, which no later fence can retract.
#
# The live claim's jobs write carries the attempt's code-version stamp, and
# its row lock arbitrates admission against terminal writers: after a terminal
# commit, the re-checked status/attempt/epoch predicate matches nothing. The
# lock lasts only for this autocommit statement, and jobs → ledger preserves
# the runtime's canonical queue → child lock order.
_LEDGER_CLAIM_HEAD = """\
INSERT INTO {schema}.wf_step_ledger
    (id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status)
"""

_LEDGER_CLAIM_TAIL = """\

ON CONFLICT (flow_id, step_key, COALESCE(map_index, -1), attempt, claim_epoch) DO UPDATE
    SET updated_at = clock_timestamp()
RETURNING id, flow_id, job_id, step_key, map_index, attempt, status,
          result::text AS result, error_class, error_message, updated_at
"""

_VALUES_ROW = """\
VALUES ($1, $2, $3, $4, $5::bigint, $6, $7, 'running')"""

#: One statement stamps the body's ``code_version`` and claims the ledger row;
#: NULL keeps an existing stamp when the body's source is unreadable. Keep the
#: statement head short: capped pg_stat_activity text must still identify the
#: ledger waiter.
_LIVE_ROW = """\
WITH claimed AS (
    UPDATE {schema}.jobs AS j
    SET code_version = COALESCE($8::text, j.code_version)
    WHERE j.id = $3
      AND j.status = 'running'
      AND j.attempt = $6::smallint
      AND j.claim_epoch = $7::bigint
    RETURNING j.id
)
"""

#: The claimed-row source the entry claim inserts from (``$8`` — the stamp —
#: already rode the CTE's row write).
_LIVE_SELECT = """\
SELECT $1, $2, $3, $4, $5::bigint, $6::smallint, $7::bigint, 'running'
FROM claimed"""

LEDGER_CLAIM_SQL = _LEDGER_CLAIM_HEAD + _VALUES_ROW + _LEDGER_CLAIM_TAIL

#: The ATTEMPT-ENTRY claim: the claim gated on the job still being the caller's
#: live claim (see ``_LIVE_ROW``). Returns no row when the caller's claim is
#: gone — the caller's refusal contract is to execute nothing (the row's owner
#: already owns the disposition).
LEDGER_CLAIM_IF_LIVE_SQL = _LIVE_ROW + _LEDGER_CLAIM_HEAD + _LIVE_SELECT + _LEDGER_CLAIM_TAIL


# The ``ctx.substep`` claim: LEDGER_CLAIM_SQL's substep-scoped
# sibling — the same one round trip, the same arbiter, the same RETURNING
# columns, one difference the substep contract needs. A substep name is
# RE-CALLABLE inside one (attempt, claim_epoch): the body catches *fn*'s
# exception and calls the same name again. LEDGER_CLAIM_SQL's conflict arm
# only re-stamps updated_at, so that re-call would be handed back the
# 'failed' row the first call wrote, run *fn* anyway, and then find
# LEDGER_TERMINAL_BY_ID_SQL's status guard closed — the second call's
# outcome unrecorded, so every later call, retry and hold resume
# re-executes *fn*. Here a conflicting 'failed' row is re-opened to
# 'running' with its stale outcome cleared: the row is
# truthful while *fn* runs (visible to wf_step_ledger_running_idx and
# PHANTOM_REAP_SQL, which fences the live row provisionally) and the
# terminal write that follows lands on it.
#
# Only 'failed' re-opens. A 'succeeded' row keeps its status and result for
# the memo replay, and a 'fenced' row stays fenced. The re-stamp is
# UNCONDITIONAL — the same law
# LEDGER_CLAIM_SQL and LEDGER_FENCE_BY_ID_SQL's re-mint guard are built on:
# a conflicting claim never inherits a live claimant's instant, so a stale
# claimant's terminal write is refused rather than landed.
#
# The trade-off, stated rather than implied: the retired failure is NOT
# persisted as history. The row is re-opened IN PLACE, so the failed call's
# error_class/error_message survive only in the structured
# ``workflow-substep-failure-retired`` warning the re-open path logs
# (WorkflowSteps.step) — one row per arbitration tuple keeps recording its
# LATEST outcome, never a second row per call. Durable per-call failure
# history is a schema decision (a table plus its retention arm), deliberately
# left to the ledger's schema owner.
LEDGER_SUBSTEP_CLAIM_SQL = """\
INSERT INTO {schema}.wf_step_ledger
    (id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status)
VALUES ($1, $2, $3, $4, $5::bigint, $6, $7, 'running')
ON CONFLICT (flow_id, step_key, COALESCE(map_index, -1), attempt, claim_epoch) DO UPDATE
    SET status = CASE WHEN wf_step_ledger.status = 'failed'
                      THEN 'running' ELSE wf_step_ledger.status END,
        result = CASE WHEN wf_step_ledger.status = 'failed'
                      THEN NULL ELSE wf_step_ledger.result END,
        error_class = CASE WHEN wf_step_ledger.status = 'failed'
                           THEN NULL ELSE wf_step_ledger.error_class END,
        error_message = CASE WHEN wf_step_ledger.status = 'failed'
                             THEN NULL ELSE wf_step_ledger.error_message END,
        capture = CASE WHEN wf_step_ledger.status = 'failed'
                       THEN NULL ELSE wf_step_ledger.capture END,
        updated_at = clock_timestamp()
RETURNING id, flow_id, job_id, step_key, map_index, attempt, status,
          result::text AS result, error_class, error_message, updated_at
"""


# The memoized-result read (the loop driver's iteration memo; ctx.substep
# reads LEDGER_SUBSTEP_MEMOIZED_SQL below): the latest
# TERMINAL ledger row for (flow, step[, map_index]) — the ON CONFLICT path
# returns the recorded result rather than re-executing. attempt is not in
# this key: a retried map child claims a new attempt row, but the replay
# consults any prior terminal outcome first (the retry's side effect is the
# recorded result's, never a fresh execution).
#
# The ordering is the CLAIM HISTORY's own (attempt, claim_epoch, created_at,
# id): equivalent physical attempts resolve by their actual claim epoch, so
# the latest CURRENT claimant is deterministic — never buffer/UUID arrival
# order.
LEDGER_MEMOIZED_SQL = """\
SELECT attempt, status, result::text AS result, error_class, error_message, job_id
FROM {schema}.wf_step_ledger
WHERE flow_id = $1
  AND step_key = $2
  -- The arbiter's own null-safe spelling (wf_step_ledger_claim_uniq keys on
  -- COALESCE(map_index, -1)): an expression the planner can match to the
  -- index, where an OR-NULL pair is only a filter.
  AND COALESCE(map_index, -1) = COALESCE($3::bigint, -1)
  AND status IN ('succeeded', 'failed')
ORDER BY attempt DESC, claim_epoch DESC, created_at DESC, id DESC
LIMIT 1
"""


# The ctx.substep memo read: the latest TERMINAL row of THIS job under
# its scoped key ``<job id>[.iter<n>]/<name>`` ($2[1]) or, for a run in flight
# across the upgrade, the legacy bare name ($2[2], when present). The
# job_id leg keeps the bare leg from adopting another node's row (it is
# redundant for the scoped key, which embeds the job). $5 is the loop
# iteration's claim key ``<loop>.iter<n>`` inside a loop body (NULL
# elsewhere): the iteration's first claim row is inserted before its body
# runs, so a bare row is this iteration's only when it is no older than that.
# The latest CLAIM answers: claim_epoch first, because the job's epoch only
# rises (+1 per claim, never reset) while an emit park resets the physical
# attempt to 0, so attempt-first let a pre-park failure outrank every later
# success. step_key says which leg answered; id is the row's own identity,
# so a caller can tell whether the row it read is the exact row a later
# claim re-opens (the retired-failure signal's own condition) without a
# second query.
LEDGER_SUBSTEP_MEMOIZED_SQL = """\
SELECT id, attempt, status, result::text AS result, error_class, error_message, job_id, step_key
FROM {schema}.wf_step_ledger
WHERE flow_id = $1
  AND step_key = ANY($2::text[])
  AND job_id = $3
  AND COALESCE(map_index, -1) = COALESCE($4::bigint, -1)
  AND status IN ('succeeded', 'failed')
  AND (step_key = $2[1] OR $5::text IS NULL OR created_at >= (
        SELECT min(i.created_at) FROM {schema}.wf_step_ledger AS i
        WHERE i.flow_id = $1 AND i.job_id = $3 AND i.step_key = $5))
ORDER BY claim_epoch DESC, attempt DESC, created_at DESC, id DESC
LIMIT 1
"""


# The ledger's terminal-outcome write — rides the finalize's own transaction
# (the ledger-terminal-atomic rule, the terminal-atomicity rule): a split write leaves
# node=succeeded with ledger=running, the phantom the fence prevents.
#
# ONE keying — the write touches exactly the claimed row:
#   LEDGER_TERMINAL_BY_ID_SQL keys the claim's OWN RETURNING id AND its own
#   claim instant: the caller that holds the claim (claim_step_ledger /
#   claim_substep_ledger → LedgerClaim.ledger_id/claimed_at) pins the write
#   to that row and that stamp and nothing else. There is no four-expression
#   fallback and no instant-less bypass in current production claims: the
#   epoch arbiter (flow, step, COALESCE(map,-1), attempt, claim_epoch) can
#   carry several rows per (flow, step, attempt) — an update keyed only on
#   those four expressions would rewrite the parked attempt's 'awaited'
#   history beside the current row (the demonstrated UPDATE 2), and a
#   status-only by-id write could re-stamp a row a later re-mint owns.
#: The two JSONB binds are TEXT-FIRST (``$3::text::jsonb``, ``$6::text::jsonb``):
#: callers pass encoded JSON text and PostgreSQL parses it into jsonb, so a
#: caller-owned ``jsonb`` codec's encoder cannot re-serialize it into a JSON
#: string. Ledger reads project ``result::text`` for the same reason: a
#: registered jsonb decoder never sees a value before ``ledger._decode_jsonb``.
LEDGER_TERMINAL_BY_ID_SQL = """\
UPDATE {schema}.wf_step_ledger
SET status = $2,
    result = $3::text::jsonb,
    error_class = $4,
    error_message = $5,
    capture = $6::text::jsonb,
    updated_at = clock_timestamp()
WHERE id = $1
  AND (status IN ('running', 'awaited', 'crashed')
       -- Two exact-claim exceptions may convert a fence. The phantom reap's
       -- provisional fence on a ctx.substep row keeps that row's claim
       -- instant, so the call whose fn outlived its node still records its
       -- outcome. A cancelled terminal may also convert a phantom-fenced
       -- node/loop row: the leader's reap can run just before its cancelled-
       -- claim recovery, and the recovery's claim re-stamps the instant before
       -- presenting it here. Every other fence re-stamps updated_at, so the
       -- guard below still refuses a stale claimant.
       OR (status = 'fenced'
           AND (starts_with(step_key, job_id::text) OR $2 = 'cancelled')))
  -- The re-mint guard: the caller presents its OWN claim's RETURNING
  -- instant (the claim statement's updated_at — claim_step_ledger or
  -- claim_substep_ledger, whichever granted the claim — the claim's
  -- instance identity) and writes ONLY the row that claim actually wrote,
  -- at the stamp that claim left. The arbiter's re-use (the refund
  -- re-claims the SAME ordinal → the SAME arbiter row) re-stamps
  -- updated_at, and the stale instant REFUSES the write: a re-minted LIVE
  -- winner's ledger row can never inherit a stale claimant's stamp (the
  -- deadline's 'failed' burn included).
  AND updated_at = $7::timestamptz
RETURNING id
"""


# A fenced-out attempt is recorded outcome='fenced' — never a running ledger
# row left forever on a terminal flow ("neither landed nor
# refused" is the state the linearization doctrine forbids). The same exact
# claim identity as the terminal write (the claim's own id + instant);
# the guard covers the claim's nonterminal states; a terminal result is
# never re-fenced.
LEDGER_FENCE_BY_ID_SQL = """\
UPDATE {schema}.wf_step_ledger
SET status = 'fenced',
    error_class = $2,
    updated_at = clock_timestamp()
WHERE id = $1
  AND status IN ('running', 'awaited', 'crashed')
  -- The re-mint guard: a caller presenting its OWN claim's
  -- RETURNING instant (the claim statement's updated_at —
  -- claim_step_ledger or claim_substep_ledger — the claim's instance
  -- identity) fences ONLY the row that claim actually wrote.
  -- The refund re-mints the ordinal — the arbiter re-use hands a LIVE
  -- winner the SAME ledger row (the DO UPDATE re-stamps updated_at) —
  -- and the stale instant REFUSES the fence: the winner's own terminal
  -- writes the row, the record never marks a live attempt 'fenced'.
  AND updated_at = $3::timestamptz
RETURNING id
"""


# The refusal diagnose: after LEDGER_TERMINAL_BY_ID_SQL's guarded write
# matches no row, the caller reads the row back by its id to name the CAUSE
# (WorkflowSteps._record_terminal) — a missing row means retention deleted
# it; a 'fenced' row means a genuine fence took it; any other status means a
# newer claim superseded it (the re-stamp). One keyed single-row SELECT on
# an already-rare path; ``updated_at`` rides beside the status so a caller
# may date the winning writer's write.
LEDGER_ROW_STATUS_BY_ID_SQL = """\
SELECT status, updated_at
FROM {schema}.wf_step_ledger
WHERE id = $1
"""


# The run-key claim: the flow's root row inserted under the
# 'workflow-run' scope with the caller's key — the composite
# (idempotency_scope, idempotency_key) arbiter is the rememberer. The root
# row is the run: its status is the run's status (the linearization point
# every flow-status leg checks), step_key names the entry step.
#
# The arbiter's two renders share the insert; only the conflict clause differs.
# On PostgreSQL 18 the conflicting run's id and status come from the follow-up
# read (DO NOTHING returns no row), which is a second round trip and a second
# snapshot - the existing run can be pruned in between. On PostgreSQL 19 an
# unlocked ``DO SELECT`` returns the existing run itself in the same round trip
# with no heap write, which is why its ``RETURNING`` projects ``NEW``'s columns
# (the stored row) beside the arbiter's verdict.
_FLOW_RUN_INSERT_VALUES = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, attempt, max_attempts, retry_kind,
     step_key, trace_id, metadata, idempotency_scope, idempotency_key,
     required_worker_schema, identity_key, run_epoch, created_at)
VALUES ($1, $2, $3, $4::text::jsonb, 0, $5, $6, '__flow__', $7, $8::text::jsonb, $9, $10, $11, $12, 1,
        clock_timestamp())
"""

_FLOW_RUN_INSERT_ON_CONFLICT_FLOOR = """\
ON CONFLICT (idempotency_scope, idempotency_key)
    WHERE idempotency_key IS NOT NULL
DO NOTHING
RETURNING false AS existed, id, status::text, required_worker_schema
"""

_FLOW_RUN_INSERT_ON_CONFLICT_DO_SELECT = """\
ON CONFLICT (idempotency_scope, idempotency_key)
    WHERE idempotency_key IS NOT NULL
DO SELECT
RETURNING (OLD.id IS NOT NULL) AS existed, NEW.id AS id, NEW.status::text AS status,
          NEW.required_worker_schema AS required_worker_schema
"""

FLOW_RUN_INSERT_SQL = _FLOW_RUN_INSERT_VALUES + _FLOW_RUN_INSERT_ON_CONFLICT_FLOOR

#: The PostgreSQL 19 render: one round trip for a fresh run and for a
#: conflicting one, with the existing run's own row answering the conflict.
FLOW_RUN_INSERT_DO_SELECT_SQL = _FLOW_RUN_INSERT_VALUES + _FLOW_RUN_INSERT_ON_CONFLICT_DO_SELECT


FLOW_RUN_READ_SQL = """\
SELECT id, status::text, required_worker_schema
FROM {schema}.jobs
WHERE idempotency_scope = $1 AND idempotency_key = $2
"""


#: The windowed-dedupe preflight: the newest root of one identity in one
#: workflow's immutable scope, inside the caller's window. ``statement_timestamp()``
#: is STABLE inside a statement, so the window bound is a range condition pushed
#: into ``jobs_wf_root_identity_idx``'s ``created_at DESC`` key — never a
#: post-scan filter. The DESC key with the ``id`` tiebreak matches the index's
#: forward walk, so LIMIT 1 stops at the first entry. ``step_key = '__flow__'``
#: is the partial index's own predicate: the planner can only prove the index
#: applies when the query carries it. A committed ``pending`` root is excluded
#: outright: it is the interrupted-create signature (a create whose node pass
#: never committed), so window dedupe must never hand it back as a run, the
#: same rule ``adopt_committed_run`` applies to explicit run keys. ``status``
#: rides the index's INCLUDE list, so the exclusion is evaluated inside the
#: index-only scan with no extra heap access.
#: Hitting this statement means returning the existing run (``created=False``).
#: The statement itself writes nothing and takes no advisory lock; the producer
#: holds the identity's ``unique_for`` serialization lock around this preflight
#: and its subsequent create.
FLOW_UNIQUE_FOR_PREFLIGHT_SQL = """\
SELECT id, status::text, required_worker_schema
FROM {schema}.jobs
WHERE idempotency_scope = $1
  AND identity_key = $2
  AND step_key = '__flow__'
  AND status = ANY($3::"{schema}".job_status[])
  AND status <> 'pending'
  AND created_at > statement_timestamp() - $4::interval
ORDER BY created_at DESC, id
LIMIT 1
"""


#: The bounded-admission count: this workflow's live roots. The predicate
#: repeats ``jobs_wf_active_roots_scope_idx``'s partial clauses verbatim so the
#: count is an index-only walk of exactly the population the cap governs — the
#: held/parked/backpressured roots included, because all three keep the root
#: non-terminal (``pending``, ``scheduled``, ``running``).
FLOW_ACTIVE_RUN_COUNT_SQL = """\
SELECT count(*)::int
FROM {schema}.jobs
WHERE idempotency_scope = $1
  AND step_key = '__flow__'
  AND status IN ('pending', 'scheduled', 'running')
"""
