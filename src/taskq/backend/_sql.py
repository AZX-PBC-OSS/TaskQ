"""Shared SQL helpers for the taskq backend package.

Internal module, the leading underscore on the module name itself signals
"private to taskq.backend."  Module-level constants and functions here are
the explicit public surface of this module within the backend package.
"""

import re
from datetime import timedelta
from typing import Final

from taskq.backend._sql_fragments import CALLER_EMIT_HOLD_ROW_SQL, WORKFLOW_NODE_ROW_SQL
from taskq.constants import (
    WF_CANCEL_METADATA_KEY,
    WF_CANCEL_PRINCIPAL_KEY,
    WF_CANCEL_REASON_KEY,
    require_schema,
)

__all__ = [
    "CANCEL_ESCALATION_SQL",
    "CANCEL_ESCALATION_WAIT_SQL",
    "CANCEL_RECORD_ALIASES",
    "CANCEL_RECORD_FIELDS",
    "INSERT_EVENT_RETURNING_ID_SQL",
    "INSERT_EVENT_SQL",
    "POLL_CANCEL_FLAGS_SQL",
    "READ_CANCEL_RECORD_SQL",
    "UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE",
    "UPDATE_JOBS_LOCK_SQL_TEMPLATE",
    "UPDATE_RESERVATION_LEASES_SQL_TEMPLATE",
    "UPDATE_WORKER_LIVENESS_SQL_TEMPLATE",
    "WORKER_REGISTRATION_SQL_TEMPLATE",
    "WORKER_REREGISTRATION_SQL_TEMPLATE",
    "build_heartbeat_sql",
    "parse_rowcount",
    "strip_sql_comments",
]

# job_attempts.worker_id FK-references workers(id) on DELETE set NULL. That
# action only protects rows that already exist when the parent is deleted; an
# INSERT carrying the id of an already-deleted worker still violates the FK.
# A live worker's row can be gone before it writes a terminal attempt:
# cleanup_stale_workers (another worker's leader sweep) deletes rows whose
# heartbeat is stale heartbeat_interval * (max_heartbeat_failures + 3), a
# blocked-but-alive loop (watchdog off, or a lag budget above that threshold,
# or isolate_self after enough heartbeat failures) is exactly such a row.
# The holder CTE resolves the id at insert time under for key share, the
# same row lock the FK check itself takes, so one statement cannot be split
# by a concurrent delete: a present parent records the id, a deleted (or
# NULL) one records NULL, mirroring the column's on DELETE set NULL
# semantics. Constraint violations are deliberately non-transient (see
# taskq.worker._transient), so an unmitigated FK hit would tear down the
# writing loop; every job_attempts INSERT that can carry a worker id resolves
# it through this idiom: _sql_templates.insert_attempt_explicit (bound by
# _terminal.py's _write_attempt, which takes finished_at from its caller) and
# the reclaim batch in _sweeps.py's _RECLAIM_ATTEMPTS_BATCH_SQL, which both the
# crash sweep and isolate_self write. _SWEEP_2_ATTEMPTS_BATCH_SQL stays plain:
# its worker_id is NULL by construction (never dispatched).
#
# The mark_* terminal writes do not consume either template: they fuse the
# jobs UPDATE with their attempt/event INSERTs into one statement (see
# _terminal.py's module docstring), carrying the same holder-CTE idiom
# inline. finished_at is server-side clock_timestamp() throughout, evaluated
# on the caller's own transaction or dedicated connection, where it is the
# actual wall-clock instant of execution rather than transaction-start now().
# Each attempt's due time is the job row's claim-time scheduled_at, carried
# out of its writer's own pre-transition row (see
# 01.00.20_04_pre_attempt_due_at.sql).

INSERT_EVENT_SQL = """\
INSERT INTO "{schema}".job_events
(job_id, occurred_at, kind, detail)
VALUES ($1, clock_timestamp(), $2, $3::jsonb)"""

#: One appended event row returning the inserted id. Used by the decision sink
#: so a persisted decision receipt can name its ledger row.
INSERT_EVENT_RETURNING_ID_SQL = """\
INSERT INTO "{schema}".job_events
(job_id, occurred_at, kind, detail)
VALUES ($1, clock_timestamp(), $2, $3::jsonb)
RETURNING id"""

# Batched event INSERT for writers whose rows carry DISTINCT per-row detail.
#
# One statement per batch, not one per row: each round trip here is time the
# batch transaction stays open against RECLAIM_EVENT_VISIBILITY_DELAY (see
# taskq.constants), and only the (job_id, detail) pairs vary, kind is shared
# by every row a sweep or bulk write produces.
#
# occurred_at carries a microsecond ladder on the row ordinal rather than a
# bare clock_timestamp(). The watermark contract needs occurred_at
# non-decreasing in job_events.id order, and the audit contract pins it
# DISTINCT per row. A bare volatile clock_timestamp() is evaluated per row but
# cannot deliver the second property inside one statement: the OS clock that
# backs it resolves to microseconds while per-row evaluation is far cheaper ,
# measured on Postgres 18, ~26 rows evaluate within the same microsecond, so
# tens of rows collapse onto one stamp and the ordering information the
# watermark reads is destroyed. The ladder restores it by construction: each
# row's stamp is its own evaluation instant plus (ordinal - 1) microseconds,
# strictly increasing, at most (batch_size - 1) microseconds ahead of real
# time, four-plus orders of magnitude inside the 2 s visibility margin, far
# below the commit-order skew the margin already absorbs, so it cannot mask a
# real inversion. Statements remain separated by whole round trips, so
# different statements' stamps stay disjoint.
INSERT_EVENTS_DETAIL_BATCH_SQL = """\
INSERT INTO "{schema}".job_events
(job_id, occurred_at, kind, detail)
SELECT e.job_id,
       clock_timestamp() + (e.ord - 1) * interval '1 microsecond',
       $3, e.detail
FROM unnest($1::uuid[], $2::jsonb[]) WITH ORDINALITY AS e(job_id, detail, ord)"""

# The broadcast wake statement: $1 is the channel (taskq.constants.wake_channel)
# and the empty payload is the listener's "wake every subscriber" signal (see
# worker/notify.py). Paths that can name the queues they changed use
# WAKE_NOTIFY_QUEUES_SQL instead. Rendered templates expose it as
# SqlTemplates.wake_notify; the reclaim sweep and the leader, which carry no
# rendered templates, execute it directly.
WAKE_NOTIFY_SQL = "SELECT pg_notify($1, '')"

# The queue-scoped wake statement: $1 is the channel, $2 the distinct queues
# whose rows the caller changed — one notification per queue, the same payload
# contract the jobs insert trigger emits, so only workers serving one of those
# queues wake. One statement for any number of queues: a per-queue loop would
# multiply the round trips inside the caller's bounded transaction.
WAKE_NOTIFY_QUEUES_SQL = "SELECT pg_notify($1, q) FROM unnest($2::text[]) AS q"

#: The operator cancel RECORD's fields, ``(sql_alias, metadata_key)`` per
#: column, shared by the two statements that read it (the worker's poll and
#: the shutdown's single-row observation) — one place for the record's shape.
#: The request's own ``cancel_phase`` is the poll's column, not the record's.
#: The alias tuple rides beside it so a row fake can be generated from the same
#: declaration the statements project, never a hand-copied column list.
CANCEL_RECORD_FIELDS: Final[tuple[tuple[str, str], ...]] = (
    ("cancel_reason", WF_CANCEL_REASON_KEY),
    ("cancel_principal", WF_CANCEL_PRINCIPAL_KEY),
)

CANCEL_RECORD_ALIASES: Final[tuple[str, ...]] = tuple(alias for alias, _key in CANCEL_RECORD_FIELDS)

_CANCEL_RECORD_COLUMNS = ",\n".join(
    f"metadata->'{WF_CANCEL_METADATA_KEY}'->>'{key}' AS {alias}"
    for alias, key in CANCEL_RECORD_FIELDS
)

#: The pre-column workflow cancel carrier. A vanilla row's coincidental
#: metadata must not start the operator ladder, so the legacy leg always names
#: the canonical workflow-node predicate as well as the mark.
_LEGACY_WORKFLOW_CANCEL_SQL = (
    f"({WORKFLOW_NODE_ROW_SQL} AND metadata ? 'cancel_phase' AND cancel_phase = 0)"
)

POLL_CANCEL_FLAGS_SQL = """\
SELECT id,
       CASE WHEN __legacy_workflow_cancel__ THEN 1 ELSE cancel_phase END AS cancel_phase,
       __cancel_record_columns__
FROM "{schema}".jobs
WHERE locked_by_worker = $1
  AND (cancel_requested_at IS NOT NULL OR __legacy_workflow_cancel__)
  AND status = 'running'""".replace("__cancel_record_columns__", _CANCEL_RECORD_COLUMNS).replace(
    "__legacy_workflow_cancel__", _LEGACY_WORKFLOW_CANCEL_SQL
)
# The selected phase is the effective request phase: a genuine workflow node
# carrying only the pre-column metadata mark reads COOPERATIVE, and the forced
# escalation below adopts it into the first-class columns. Vanilla rows with
# coincidental metadata never match the legacy leg.
#
# The two metadata columns are the operator's workflow-run cancel record
# (taskq.constants.WF_CANCEL_METADATA_KEY): the workflow engine bounds and
# redacts the strings before it stores them, and this poll is how they reach
# the holding attempt's live context before its cancel_event is set.
# Registered vanilla attempts do not consume the
# record (their free-form metadata may use the same key; their reason and
# principal stay NULL by contract). The keys are the shared constants,
# substituted as tokens (never an f-string: the text is module-constant SQL,
# and the single-braced ``{schema}`` token must survive for the render pass).

READ_CANCEL_RECORD_SQL = """\
SELECT __cancel_record_columns__
FROM "{schema}".jobs
WHERE id = $1
  AND locked_by_worker = $2
  AND status = 'running'""".replace("__cancel_record_columns__", _CANCEL_RECORD_COLUMNS)
# ONE row's cancel record — the shutdown's forcing probe is the other observer
# of an operator request (its escalation can win before the cancel poll ever
# read the row): it asks the row the way :data:`POLL_CANCEL_FLAGS_SQL` asks it,
# through the same column expressions, so the record it stamps on the live
# context is the record the poll would have stamped.


# The two callers of the escalation write have OPPOSITE locking needs, so
# the statement is defined once and rendered with each caller's own row lock:
#
# * the heartbeat's CancelController runs inside the SHARED heartbeat
#   transaction, so it must not wait: a caller-owned emit transaction holds
#   this row's write lock from inside its own page, and blocking would spend
#   the beat past its command timeout and roll back every sibling lease
#   renewal written beside it. A skipped row is simply not escalated this
#   tick; the controller retries on the next beat (CANCEL_ESCALATION_SQL).
# * the shutdown's forcing probe owns its connection and transaction and runs
#   concurrently under the phase's force budget, so it WAITS for the transient
#   caller lock and then durably writes the phase-2 mark. Skipping there
#   dropped the mark while the probe reported "no live request": the operator's
#   forced escalation was lost, and the entry's terminal write then labelled
#   that cancel cooperative (CANCEL_ESCALATION_WAIT_SQL).
def _cancel_escalation_sql(row_lock: str) -> str:
    """One escalation statement, rendered with the caller's own row lock."""
    return """\
WITH target AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE id = $1 AND status = 'running' AND locked_by_worker = $2
      AND (cancel_phase = 1 OR __legacy_workflow_cancel__)
    __row_lock__
)
UPDATE "{schema}".jobs AS j
SET cancel_phase = 2,
    -- Adopt the pre-column carrier into the current request shape when the
    -- forced write lands, so later polls and recovery reads see one record.
    cancel_requested_at = COALESCE(j.cancel_requested_at, clock_timestamp())
FROM target
WHERE j.id = target.id""".replace(
        "__legacy_workflow_cancel__", _LEGACY_WORKFLOW_CANCEL_SQL
    ).replace("__row_lock__", row_lock)


#: The heartbeat caller's render: never waits (see above).
CANCEL_ESCALATION_SQL: Final[str] = _cancel_escalation_sql("FOR NO KEY UPDATE SKIP LOCKED")
#: The shutdown's own-transaction render: waits out a transient caller lock.
CANCEL_ESCALATION_WAIT_SQL: Final[str] = _cancel_escalation_sql("FOR NO KEY UPDATE")


# The one worker-registration column list, shared by the boot registration
# and the live re-registration repair: both writers stamp the same columns,
# so the lists cannot drift. One template, two products: the strict boot
# INSERT (register_worker in taskq.worker.run - a duplicate id there is a
# bug and must raise) and the idempotent re-registration derived below by
# appending the conflict clause. last_seen_at is stamped from the server
# clock here, not left to the column default: the repair path re-inserts a
# row the stale sweep judged old, and a restored row must not be born stale
# (a client-clock stamp was rejected for the skew case - clock_timestamp()
# is the same server clock the sweep's staleness predicate reads).
WORKER_REGISTRATION_SQL_TEMPLATE = (
    'INSERT INTO "{schema}".workers '
    "(id, hostname, pid, queues, worker_label, workgroup_instance, last_seen_at, metadata) "
    "VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), $7::jsonb)"
)
# The live re-registration: an existing row (a concurrent repair - the
# heartbeat tick and the leader election can both reach for the same
# missing row - or a beat that landed between the reap and this INSERT)
# is left untouched, so the second writer no-ops harmlessly against the
# first one's fresh row. DO NOTHING, not DO UPDATE: a repair must never
# clobber a live row's fresher last_seen_at or tick-merged metadata.
WORKER_REREGISTRATION_SQL_TEMPLATE = (
    WORKER_REGISTRATION_SQL_TEMPLATE + " ON CONFLICT (id) DO NOTHING"
)


#: A dollar-quote opener: ``$$`` or ``$tag$`` with an identifier tag. ``$1``
#: and friends are bind parameters, never delimiters, because a tag cannot
#: start with a digit.
_DOLLAR_TAG_RE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")


def strip_sql_comments(sql: str) -> str:
    """Remove ``--`` line comments from *sql*, leaving every literal intact.

    SQL comments are maintainability notes for the reader of the Python
    module, not payload: they inflate every wire round trip that sends a
    rendered statement, and a multi-kilobyte statement's comment block is
    what pushes it past ``max_cacheable_statement_size`` and leaves it
    re-parsed and re-planned on every execution. Templates therefore keep
    their comments in source and render them out here, at the one boundary
    where the text becomes wire payload.

    Literals are preserved byte for byte, which is what makes this safe to
    apply to arbitrary SQL: a ``--`` inside a single-quoted string, a
    double-quoted identifier, a dollar-quoted block (function bodies) or a
    ``/* */`` block comment is data, not a comment. Doubled quotes
    (``''`` and ``""``) are honoured, and a backslash escape is honoured only in an
    ``E'...'`` escape string (under the default ``standard_conforming_strings``
    a backslash is ordinary data in a plain literal). Block comments are
    copied verbatim, nesting included, so an operator hint comment survives.

    Line structure is kept: a stripped comment leaves its line break in
    place and the resulting whitespace-only lines are emptied (leading and
    trailing blank lines are dropped), so a server error's line position
    still points at the same clause.
    """
    out: list[str] = []
    literal_floor = 0
    i = 0
    n = len(sql)

    def _trim_non_literal_tail() -> None:
        while len(out) > literal_floor and out[-1] in (" ", "\t", "\r"):
            out.pop()

    while i < n:
        ch = sql[i]
        if ch == "'":
            escape = (
                i > 0
                and sql[i - 1] in "Ee"
                and (i < 2 or not (sql[i - 2].isalnum() or sql[i - 2] == "_"))
            )
            out.append(ch)
            i += 1
            while i < n:
                if escape and sql[i] == "\\" and i + 1 < n:
                    out.append(sql[i : i + 2])
                    i += 2
                    continue
                out.append(sql[i])
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        out.append(sql[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            literal_floor = len(out)
            continue
        if ch == '"':
            out.append(ch)
            i += 1
            while i < n:
                out.append(sql[i])
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        out.append(sql[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            literal_floor = len(out)
            continue
        if ch == "$":
            opener = _DOLLAR_TAG_RE.match(sql, i)
            if opener is not None:
                tag = opener.group(0)
                close = sql.find(tag, opener.end())
                if close == -1:
                    # An unterminated dollar quote cannot be closed, so the
                    # rest of the text is literal as far as the server is
                    # concerned: copy it verbatim rather than risk eating
                    # what looks like a comment inside it.
                    out.append(sql[i:])
                    literal_floor = len(out)
                    break
                out.append(sql[i : close + len(tag)])
                literal_floor = len(out)
                i = close + len(tag)
                continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            newline = sql.find("\n", i)
            if newline == -1:
                break
            i = newline
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            depth = 0
            start = i
            while i < n:
                if sql.startswith("/*", i):
                    depth += 1
                    i += 2
                    continue
                if sql.startswith("*/", i):
                    depth -= 1
                    i += 2
                    if depth == 0:
                        break
                    continue
                i += 1
            out.append(sql[start:i])
            literal_floor = len(out)
            continue
        if ch == "\n":
            _trim_non_literal_tail()
            out.append(ch)
            literal_floor = len(out)
            i += 1
            continue
        out.append(ch)
        i += 1
    _trim_non_literal_tail()
    return "".join(out).strip("\n")


def parse_rowcount(tag: str) -> int:
    """Parse asyncpg's ``Connection.execute()`` command tag and return the
    trailing integer.  asyncpg lacks a ``.rowcount`` attribute, so the
    command tag (e.g. ``'UPDATE 1'``, ``'INSERT 0 1'``) is the only way
    to determine affected rows from ``execute()``.
    """
    return int(tag.rsplit(" ", 1)[-1])


# ── Heartbeat SQL templates ──────────────────────────

UPDATE_WORKER_LIVENESS_SQL_TEMPLATE = (
    'UPDATE "{schema}".workers '
    "SET last_seen_at = clock_timestamp(), metadata = metadata || $2::jsonb "
    "WHERE id = $1"
)
# Both jobs-lock statements carry the holder, the running status, and the
# disowned exclusion inline; the exclusion must never drift between them. $3 is
# the worker's disowned set (WorkerDeps.disowned_jobs): rows this worker holds
# but could not record an outcome for, whose leases must lapse so the reclaim
# sweep can hand them back. The predicates stay in each statement's own
# module-level constant because those constants are the bounded-write audit's
# scoping anchors.
#
# The unconditional renewal (the public ``PostgresBackend.heartbeat_jobs``)
# takes the same lock-first winner set the threshold-gated renewal below does,
# so a row another transaction currently holds is stepped over instead of
# waited for; the statement's ``UPDATE <n>`` tag still reports exactly the
# renewed-row count.
UPDATE_JOBS_LOCK_SQL_TEMPLATE = """\
WITH locked AS MATERIALIZED (
    SELECT j.id FROM "{schema}".jobs AS j
    WHERE j.locked_by_worker = $1 AND j.status = 'running'
      AND NOT (j.id = ANY($3::uuid[]))
    FOR NO KEY UPDATE OF j SKIP LOCKED
)
UPDATE "{schema}".jobs AS j
SET last_heartbeat_at = clock_timestamp(), lock_expires_at = clock_timestamp() + $2,
    -- The caller-held-page mark is spent by this renewal (see
    -- UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE's comment): the same write, so
    -- the two renewal spellings cannot disagree about the mark's lifetime.
    metadata = CASE WHEN {caller_emit_hold}
         THEN metadata - 'wf_caller_emit_hold' ELSE metadata END
FROM locked
WHERE j.id = locked.id""".replace("{caller_emit_hold}", CALLER_EMIT_HOLD_ROW_SQL)
# The heartbeat loop's renewal: the same write, threshold-gated by the
# caller.
#
# lock_expires_at is the key of jobs_running_lock_expires_idx, so every
# renewal is a non-hot update that inserts new entries into every index
# a running row satisfies (PK, actor_running, locked_by_worker_running,
# identity_active, lock_expires, the heartbeat_deadline partial, gin
# tags/metadata), per running row, per beat, fleet-wide. The gate renews
# only rows whose lease is at or under the threshold ($4, computed by
# the caller: see _lease_renewal_threshold in taskq.worker.heartbeat for
# the sizing derivation). At the default settings the threshold (58s)
# sits under one beat's decay of the 60s lease, so a healthy worker
# rewrites its leases every beat, byte-identical to the unconditional
# renewal. The gate defers nothing at the default lease; it only starts
# spacing the rewrites out once lock_lease exceeds that floor, and the
# savings begin at leases of about 70s (every second beat, 2x fewer
# rewrites) and grow with the lease from there.
#
# The gate is a row-shortlist CTE (``due``) joined back by id, not an
# or'd WHERE predicate. The original spelling anded the three arms into
# the searched set as one or group beside ``locked_by_worker = $1``; an
# or group cannot be an index condition, and beside it the holder
# conjunct made ``jobs_locked_by_worker_running_idx`` the only viable
# plan - so the statement visited the worker's whole running fleet per
# beat to decide that most rows need nothing: O(held rows) even when
# O(1) rows renew. At 10k held rows the visit measured a Seq Scan over
# the whole jobs table, linear in the fleet (and it rides the tick
# path). The union arms instead give the planner one indexable shape
# per arm:
#
# * the expiry arm (the threshold itself) and the NULL-lease arm carry
#   no ``locked_by_worker`` conjunct on purpose: with none, the only
#   index either arm can use is ``jobs_running_lock_expires_idx``
#   (partial on status='running', keyed on lock_expires_at) - the range
#   bound and the is NULL cond are its Index Conds, so the scan visits
#   the due set fleet-wide (the due rows that exist, whichever worker
#   holds them), then the outer UPDATE's WHERE core re-applies the
#   holder and disowned predicates. In the deferred regime that set is
#   the handful the beat must actually renew, independent of how many
#   rows the worker holds; at the defaults it is the whole fleet, but
#   there every row renews anyway and the non-hot writes dominate - the
#   read is no longer the marginal cost.
# * the expiry bound is ``statement_timestamp()``, not
#   ``clock_timestamp()``: clock_timestamp() is volatile and cannot be
#   an index condition at all (measured, see backend/_sweeps.py's
#   module docstring - the reclaim sweep made the same
#   statement_timestamp() trade for the same reason), while
#   statement_timestamp() is stable within the statement. Both are the
#   server clock that stamped lock_expires_at, so worker-clock skew
#   still cannot move the gate; the bound reads earlier than a
#   clock_timestamp() one by the tick's in-transaction elapsed time
#   (bounded by the tick's command budget, milliseconds at the
#   defaults), which makes the gate renew slightly earlier - strictly
#   the safe direction of that error (see _lease_renewal_threshold: a
#   renewal that lands early only widens the margin the floor sizes).
# * the heartbeat arm keeps ``locked_by_worker = $1``: these rows renew
#   on every beat regardless of lease - the reclaim sweep's heartbeat
#   arm reclaims them on a stale last_heartbeat_at while the lease is
#   still valid, so their beats must stay per-tick fresh - and the
#   holder conjunct lets the planner take whichever of
#   jobs_locked_by_worker_running_idx (the worker's own set) or
#   jobs_running_heartbeat_deadline_idx (the heartbeat-configured set,
#   its predicate verbatim) is smaller, so the arm never amplifies
#   across workers: without the conjunct, every worker's beat would
#   visit every worker's heartbeat set. Visiting this set per beat is
#   required work, not waste - each row in it is written by this same
#   statement anyway.
# * the NULL-lease arm covers the direct-SQL-reachable shapes the
#   unconditional statement always renewed and the range bound never
#   selects (NULL <= x is NULL, and the partial index cannot serve a
#   range that includes NULLs for a bound that excludes them).
#
# The arms are unioned (deduplicated): a row matching two arms (a
# heartbeat_timeout row whose lease is also due) must appear once, so arm
# membership is a pure over-approximation of the or spelling — the renewed
# row set is provably identical. The shortlist is ``MATERIALIZED`` so the
# planner builds it once and then drives PK lookups into ``jobs`` from it;
# inlining it back into the join would let the union's arms collapse into
# one fleet-side scan, which is the O(held rows) visit the CTE exists to
# remove.
#
# THE LOCK-FIRST WINNER SET. The renewal takes ``FOR NO KEY UPDATE OF j
# SKIP LOCKED`` on the shortlist before it writes. A row another
# transaction currently holds - the case that matters: a caller-owned
# workflow transaction holding its ``chain_source`` row open while it
# writes application state - is stepped over instead of waited for. The
# waiting shape was a pod-wide hazard: one such row stalled the beat past
# ``heartbeat_command_timeout``, the tick failed, and
# ``max_heartbeat_failures`` beats later the worker isolated itself and
# handed back every other job it held. A skipped row's facts are reported
# by the statement itself (``skipped_count``, ``skipped_min_remaining_s``,
# ``skipped_at_risk_count``, ``skipped_safe_count``) so the loop can warn
# and count per row when a skipped row's earliest reclaim deadline is about
# to pass before the next beat can renew it; the row keeps its old stamps
# and the next beat - or the committed emit's own lease refresh - owns it.
UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE = """\
WITH due AS MATERIALIZED (
    SELECT id FROM "{schema}".jobs
    WHERE status = 'running' AND locked_by_worker = $1
      AND NOT (id = ANY($3::uuid[]))
      AND heartbeat_timeout IS NOT NULL
    UNION
    SELECT id FROM "{schema}".jobs
    WHERE status = 'running'
      AND NOT (id = ANY($3::uuid[]))
      AND lock_expires_at IS NULL
    UNION
    SELECT id FROM "{schema}".jobs
    WHERE status = 'running'
      AND NOT (id = ANY($3::uuid[]))
      AND lock_expires_at <= statement_timestamp() + $4::interval
), locked AS MATERIALIZED (
    SELECT j.id FROM "{schema}".jobs AS j
    JOIN due ON j.id = due.id
    WHERE j.locked_by_worker = $1 AND j.status = 'running'
      AND NOT (j.id = ANY($3::uuid[]))
    FOR NO KEY UPDATE OF j SKIP LOCKED
), renewed AS (
    UPDATE "{schema}".jobs AS j
    SET last_heartbeat_at = clock_timestamp(), lock_expires_at = clock_timestamp() + $2,
        -- The caller-held-page mark is spent by this renewal: the mark exists
        -- only while the claim's lease is frozen at a caller-emitted page's
        -- instant (that transaction holds the row's write lock, so this
        -- renewal could not reach it). A renewal that DID reach the row
        -- proves the hold ended and the holder is beating, so the reclaim
        -- must stop deferring to it.
        metadata = CASE WHEN {caller_emit_hold}
             THEN metadata - 'wf_caller_emit_hold' ELSE metadata END
    FROM locked
    WHERE j.id = locked.id
    RETURNING j.id
), skipped AS MATERIALIZED (
    -- The earliest instant the reclaim sweep may take the row: its lease, or
    -- (when the per-job heartbeat arm is active) its heartbeat deadline.
    -- PostgreSQL's LEAST ignores the NULL arm, so a row without an active
    -- heartbeat_timeout reads exactly its lease remaining.
    SELECT LEAST(
               COALESCE(
                   EXTRACT(epoch FROM (j.lock_expires_at - statement_timestamp())), -1.0
               ),
               CASE WHEN j.heartbeat_timeout > interval '0'
                         AND j.last_heartbeat_at IS NOT NULL
                    THEN EXTRACT(epoch FROM (
                        j.last_heartbeat_at + j.heartbeat_timeout - statement_timestamp()
                    ))
               END
           ) AS remaining_s
    FROM "{schema}".jobs AS j
    JOIN due ON j.id = due.id
    WHERE j.locked_by_worker = $1 AND j.status = 'running'
      AND NOT (j.id = ANY($3::uuid[]))
      AND NOT EXISTS (SELECT 1 FROM locked AS l WHERE l.id = j.id)
)
SELECT (SELECT count(*) FROM renewed) AS renewed_count,
       (SELECT count(*) FROM skipped) AS skipped_count,
       (SELECT min(remaining_s) FROM skipped) AS skipped_min_remaining_s,
       -- The skipped set split by the one fact that separates an operator's
       -- alarm from ordinary row contention: does the row's earliest reclaim
       -- deadline lapse before the next beat can renew it? ``$5`` is that gap
       -- (interval + the tick's command budget). Both sides are counted, so
       -- the metric's ``at_risk`` attribute is a per-ROW fact rather than one
       -- beat-level label applied to every skipped row.
       (SELECT count(*) FROM skipped WHERE remaining_s <= $5::double precision)
           AS skipped_at_risk_count,
       (SELECT count(*) FROM skipped WHERE remaining_s > $5::double precision)
           AS skipped_safe_count""".replace("{caller_emit_hold}", CALLER_EMIT_HOLD_ROW_SQL)
# Only worker-leased rows are renewed: a non-worker-leased hold (job_id set,
# held_by_worker_id and lease_expires_at alike NULL) carries no lease by
# design, and stamping one onto it would hand expiry - the abandonment signal
# the acquire path and every sweeper read - a live hold nobody renews again,
# exposing it to takeover the moment the stamp lapses.
UPDATE_RESERVATION_LEASES_SQL_TEMPLATE = (
    'UPDATE "{schema}".reservation_slots '
    "SET lease_expires_at = clock_timestamp() + $2 "
    "WHERE job_id IN ("
    "SELECT id FROM \"{schema}\".jobs WHERE locked_by_worker = $1 AND status = 'running'"
    ")"
    " AND held_by_worker_id IS NOT NULL"
    " AND NOT (job_id = ANY($3::uuid[]))"
)


def build_heartbeat_sql(
    schema: str,
    *,
    renewal_threshold: timedelta | None = None,
) -> tuple[str, str, str]:
    """Render the three heartbeat SQL templates for *schema*.

    Validates *schema* against the canonical identifier regex before
    formatting. The two renewal statements bind ``(worker_id, lease,
    disowned_ids)``, plus, when *renewal_threshold* is given, the
    threshold interval as their jobs-lock statement's ``$4``: the loop's
    lease-renewal then only renews rows whose remaining lease is at or
    under the threshold (or that carry a per-job ``heartbeat_timeout``,
    whose beats must stay fresh for the reclaim sweep's heartbeat arm ,
    see UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE). The same statement's
    ``$5`` is the worst gap to the next beat, which splits the skipped
    rows into the ones whose earliest reclaim deadline — the lock lease or
    an active ``heartbeat_timeout`` — may lapse first (``at_risk``) and the
    ones that will be renewed in time. ``None``, the default ,
    keeps the unconditional renewal every existing caller and test of
    this helper binds, renewing every currently lockable held row on every call.

    The liveness statement's ``$2`` merge is deliberately a jsonb
    concat (``metadata || $2``) rather than a metadata overwrite: the
    heartbeat writes only the keys it owns this tick (the loop-stall
    attribution tally), and the registration row's other keys
    (``max_concurrency``, ``notify_enabled``) must survive the merge
    untouched. An empty merge object is a no-op.

    ``maintenance_leader`` is deliberately absent: that row carries the
    maintenance lease and is written only by the election loop, under the
    fence of the term it holds. An unfenced refresh from this loop would
    keep a lapsed holder's row un-takeable.
    """
    require_schema(schema)
    jobs_template = (
        UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE
        if renewal_threshold is not None
        else UPDATE_JOBS_LOCK_SQL_TEMPLATE
    )
    return (
        UPDATE_WORKER_LIVENESS_SQL_TEMPLATE.format(schema=schema),
        jobs_template.format(schema=schema),
        UPDATE_RESERVATION_LEASES_SQL_TEMPLATE.format(schema=schema),
    )
