"""Leader/worker maintenance sweeps for PostgresBackend.

The five sweep operations are stateless (they take a connection and
schema, hold no instance state), so they live here as module-level
functions.  :class:`~taskq.backend.postgres.PostgresBackend` exposes
thin ``@staticmethod`` wrappers that delegate here, preserving the
existing ``PostgresBackend.sweep_*`` call surface.

Sweeps 1-3 are bounded batch writers: one call transitions at most
``batch_size`` rows, using a constant number of statements (a LIMIT-ed
driving UPDATE, one batched ``job_attempts`` INSERT where applicable,
one batched ``job_events`` INSERT, one ``pg_notify`` where applicable)
inside one short transaction that also applies a server-side
``statement_timeout`` and a cumulative ``transaction_timeout`` derived
from it (:func:`taskq.backend._txn_gucs.bounded_batch_gucs`, which owns
the ``SET LOCAL`` capture/apply/restore discipline, the dead-socket
teardown on a FATAL ``transaction_timeout``, and the derivation these
calls' ``statement_count`` values feed). Repeated calls drain the
remainder, one committed batch at a time. The ``statement_timeout``
bound exists because
:data:`~taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY` conditions the
``poll_reclaim_events`` trailing-watermark guarantee on no
``job_events`` writer holding its transaction open longer than the
margin between INSERT and COMMIT, an unbounded sweep is exactly the
"abnormally large batch inserted in one transaction" that docstring
names as a violation.

Every finished-at / terminal timestamp written in these sweeps uses
``clock_timestamp()``, not ``now()``: ``now()`` is fixed at transaction
*start*, so within a long-held sweep transaction it can disagree both
with other ``clock_timestamp()``-derived values in the same row and with
``job_events.occurred_at`` (also ``clock_timestamp()``, see
``taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY`` for why that column's
co-monotonicity with ``job_events.id`` matters). ``duration_ms`` is
likewise computed against a ``clock_timestamp()`` returned by the sweep
statement itself, never against this process's clock, which would
offset it by the app/database skew even though both ``started_at`` and
the attempt row's ``finished_at`` are database-written.

The RANGE predicates (the ``<``/``<=`` comparisons against "now" that
select which rows a snap considers eligible) use
``statement_timestamp()``, not ``clock_timestamp()``, a deliberate
two-clock split, and the difference is essential for index use:

* ``clock_timestamp()`` is VOLATILE. PostgreSQL's planner refuses to
  use a volatile expression as a btree index condition (it cannot
  promise the bound holds for every row the scan would visit), so every
  ``col < clock_timestamp()`` degrades to a post-scan Filter: the scan
  must visit every row of the table (or of the partial index's whole
  population) and evaluate the comparison per row. Measured on a
  93k-row ``jobs`` table (PostgreSQL 18, EXPLAIN ANALYZE, BUFFERS): the
  sweep-3 snap seq-scanned all 93,000 rows (7.3 ms, 3,264 buffers) on
  the every-second leader tick in the empty steady state; with a stable
  bound the same snap is an Index Scan with an ``Index Cond`` that
  terminates at the boundary (2 buffers, ~0.02 ms).
* ``statement_timestamp()`` is STABLE and is the wall clock at the
  start of the *statement*, for a snap predicate it is semantically
  ``clock_timestamp()`` evaluated once at statement start (they differ
  only by the statement's own execution time, microseconds here: the
  snaps are LIMIT-ed and statement_timeout-bounded). It is therefore
  eligible as an index bound, and as a bonus both references to it in
  one WHERE clause agree exactly, where two ``clock_timestamp()``
  evaluations could drift by microseconds.

Written values (``finished_at``, ``now_ts``, ``occurred_at``, the
retry-backoff ``scheduled_at``) stay ``clock_timestamp()`` per the
co-monotonicity rationale above; only the row-selection bounds moved to
``statement_timestamp()``.

Each snap also carries an ``ORDER BY`` on the column its partial index
is keyed on. This is essential for the same reason: with only a
LIMIT, the planner picks between partial-index population walks on
fractional-cost guesses (it assumes the first N entries of any
predicate-implied partial index pass the filter), and a stats skew can
make it walk the whole population of the WRONG partial index, measured:
the sweep-3 snap chose a 21,000-entry walk of
``jobs_schedule_to_close_idx`` (whose partial predicate
``status IN ('pending','scheduled')`` the snap implies, but whose key
column is a different timestamp) over the 2-buffer bounded scan of
``jobs_scheduled_wake_idx``. The ORDER BY pins the snap to the index
keyed on the predicate's own column, the same window-then-update
pattern the prune/archive sweep already uses with
``jobs_finished_at_idx`` (ORDER BY finished_at LIMIT), pinned by
``test_leader_prune.py``. The order is free at scan time (the index
provides it for the index-scan plans; where the planner prefers a
bitmap it pays only a top-N sort of the LIMIT-ed batch, never of the
backlog), makes the drain deterministic (oldest-eligible
first), and does not scan the whole backlog: the index-ordered scan
stops at the LIMIT in the backlog case and at the range boundary in the
empty case.

Batched timestamp columns (``job_events.occurred_at``, the attempt
rows' ``finished_at``/``started_at`` fallback) carry a microsecond
ladder on the row ordinal rather than a bare volatile
``clock_timestamp()``; see the long comment in
:mod:`taskq.backend._sql` above ``INSERT_EVENTS_DETAIL_BATCH_SQL`` for
why the ladder is essential.
"""

import time
from collections import Counter
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from datetime import datetime, timedelta
from functools import lru_cache
from typing import NamedTuple
from uuid import UUID

import structlog

from taskq import _advisory
from taskq.backend._protocol import ConnLike, JobId
from taskq.backend._records import compute_duration_ms, jsonb_param, parse_rowcount
from taskq.backend._retention_floor import retention_policy_floor
from taskq.backend._sql import (
    INSERT_EVENTS_DETAIL_BATCH_SQL,
    WAKE_NOTIFY_QUEUES_SQL,
    WAKE_NOTIFY_SQL,
    strip_sql_comments,
)
from taskq.backend._sql_fragments import (
    CALLER_EMIT_HOLD_ROW_SQL,
    DEADLINE_EXCEEDED_MESSAGE,
    RECLAIM_CANCEL_LADDER_SQL,
    WORKFLOW_NODE_ROW_SQL,
    double_braces,
    effective_routing_queue_sql,
    emit_park_marker_core,
)
from taskq.backend._txn_gucs import BatchIsolation, bounded_batch_gucs, is_transaction_timeout
from taskq.constants import (
    DEFAULT_CLAIM_LEASE,
    DEFAULT_EVENT_RETENTION_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE,
    DEFAULT_MAX_RETRY_BACKOFF,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    ERROR_CLASS_DEADLINE_EXCEEDED,
    ERROR_CLASS_WORKER_CRASHED,
    MIN_DEFERRAL_INTERVAL,
    RECLAIM_OUTBOX_RETENTION_MULTIPLIER,
    require_schema,
    validate_positive,
    wake_channel,
)
from taskq.obs import (
    get_logger,
    log_state_change,
    record_caller_page_deferrals,
    record_deadline_exceeded_swept,
    record_reclaimed_jobs,
    record_sweep_unexpected_error,
)

__all__ = [
    "RECLAIM_CANCEL_LADDER_SQL",
    "WORKFLOW_NODE_ROW_SQL",
    "_RECLAIM_DISPOSITIONS",
    "_RECLAIM_UNKNOWN_DISPOSITION",
    "_SWEEP_1_DEFERRAL_SQL",
    "_SWEEP_1_SQL",
    "_SWEEP_2_SQL",
    "_SWEEP_3_SQL",
    "_SWEEP_4_SQL",
    "_SWEEP_EVENT_TTL_SQL",
    "_SWEEP_IDLE_KEYED_BUCKETS_SQL",
    "_SWEEP_IDLE_KEYED_SLOTS_SQL",
    "_SWEEP_RESULT_TTL_SQL",
    "SweepBatchSizer",
    "_batch_failure_arms",
    "_reclaim_disposition",
    "_run_bounded_batch",
    "prune_job_events",
    "sweep_deadline_exceeded",
    "sweep_expired_events",
    "sweep_expired_locks",
    "sweep_expired_results",
    "sweep_idle_keyed_rows",
    "sweep_leaked_reservation_slots",
    "sweep_scheduled_to_pending",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The rolling-deploy fallback's log-once latch (the prune's own pattern):
#: the expiry arm's unguarded fallback is logged once per process, never
#: per tick.
_expiry_guard_fallback_logged = False

#: Log-once latch for the workflows-disabled expiry warning: the sweep
#: runs every sweep_interval tick (30s at the defaults) and wf_* tables
#: exist on every fully-migrated schema, so an unlatched warning would
#: fire per tick forever in the plain-actor deployment shape this arm
#: exists for. The probe itself stays per call: an unmigrated schema
#: keeps checking, so a workflow migration landing later re-arms the
#: warning rather than being muted by a latch set on absence.
_expiry_workflow_hold_disabled_logged = False


async def _existing_wf_relations(
    conn: ConnLike,
    *,
    schema: str,
    relations: tuple[str, ...],
) -> list[str]:
    """Which of *relations* exist in *schema*, via a privilege-blind probe.

    ``to_regclass`` resolves through ``pg_class``/``pg_namespace`` only, so
    it needs no grants on the named tables: a least-privilege role with no
    ``wf_*`` privileges still gets the true answer. That is the
    distinction the execution-time ``UndefinedTableError`` fallbacks
    cannot make - they cannot tell "relation absent" from "relation
    present, no grant" - and both disabled-holds warnings must fire only
    when the relations genuinely exist.
    """
    require_schema(schema)
    existing: list[str] = []
    for relation in relations:
        # Quote both identifiers: require_schema admits mixed-case names, and
        # an unquoted regclass string would fold them to lowercase and report
        # an existing workflow relation as absent.
        row = await conn.fetchrow("SELECT to_regclass($1) AS reg", f'"{schema}"."{relation}"')
        if row is not None and row["reg"] is not None:
            existing.append(relation)
    return existing


# Schema identifier is interpolated at call time after validation against
# _IDENT_RE.  Prepared-statement cache is not preserved across calls, but
# sweep frequency is low (every 5 s on the leader).


#: Render-validated-SQL cache.  The sweep statements are large constant
#: templates whose only caller-supplied interpolation is the (validated)
#: schema identifier, and several run on the leader's fixed cadences
#: (``sweep_scheduled_to_pending`` every ``scheduled_wake`` tick, ~1 s,
#: plus the sweep loop's ``sweep_interval`` cadence), so re-running
#: ``str.format`` over a ~20 KB template per tick is per-tick allocation
#: churn with a byte-identical result.  The render is memoised per
#: (template, schema): the schema still passes ``_IDENT_RE`` validation
#: before any interpolation (an invalid identifier raises here on every
#: call, the cache never masks it), and the returned string is
#: byte-identical to ``template.format(schema=schema)`` - the
#: byte-equality discipline the SQL constants are pinned to.
@lru_cache(maxsize=64)
def _render_sweep_sql(template: str, schema: str) -> str:
    require_schema(schema)
    return strip_sql_comments(template.format(schema=schema))


@lru_cache(maxsize=64)
def _render_event_ttl_base_sql(schema: str) -> str:
    """The event-TTL statement's render, cached per schema: its second
    interpolated value is the module constant
    ``RECLAIM_OUTBOX_RETENTION_MULTIPLIER``, so the (schema) key covers the
    whole parameter space and the rendered text stays byte-identical to
    ``_SWEEP_EVENT_TTL_SQL.format(schema=schema,
    outbox_multiplier=RECLAIM_OUTBOX_RETENTION_MULTIPLIER)``. The schema
    still passes ``_IDENT_RE`` validation before any interpolation, the
    same ValueError per call as the direct render raised."""
    require_schema(schema)
    return strip_sql_comments(
        _SWEEP_EVENT_TTL_SQL.format(
            schema=schema, outbox_multiplier=RECLAIM_OUTBOX_RETENTION_MULTIPLIER
        )
    )


# Recovery sweep transitions: running->scheduled when retries remain;
# running->crashed when exhausted.  The SQL serialises the read+write
# atomically via WHERE status='running', which is the single-source guard
# that the transition is valid.

_RECLAIM_HAS_BUDGET_SQL = "(j.retry_kind = 'indefinite' OR (j.attempt < j.max_attempts AND j.retry_kind != 'non_retryable'))"
"""Whether a reclaimed job still has an attempt to give.

The same budget dimensions every other retry arbiter reads (see the
``mark_snoozed`` / ``mark_failed_or_retry`` templates): ``indefinite`` has
no attempt ceiling, its ``schedule_to_close`` deadline is its budget, and
the deadline sweep is what ends it, while every other kind is bounded by
``max_attempts``, and ``non_retryable`` has no second attempt at all.

Held as one fragment because the reclaim statement asks the same question
three times (which status to write, whether to reschedule, whether to
stamp a finish), and three hand-maintained copies is how the
``indefinite`` kind came to match none of them."""

# ``RECLAIM_CANCEL_LADDER_SQL`` is re-exported from
# :mod:`taskq.backend._sql_fragments`, where it now lives: the workflow and
# worker packages splice this same text, and a fragment defined here would
# make this sweep implementation a template dependency for them.


# The exponent clamp mirrors taskq.retry's _MAX_BACKOFF_EXPONENT exactly
# (that module's comment carries the full derivation).  In short: 67 is
# the smallest bound that cannot change any timedelta-representable curve
# , the smallest positive base is 1e-6 s (timedelta resolution) and the
# largest representable cap is ~8.6e13 s (999999999 days), so every
# representable (base, cap) pair saturates by exponent 66 at the latest
# (1e-6 * 2**67 >= 1.4e14 >= 8.6e13), and the outer least against the
# effective cap decides identically with or without the clamp, and that
# cannot overflow: Postgres raises "value out of range: overflow"
# (SQLSTATE 22003) when the float8 multiply ``base * power(2.0, e)``
# exceeds ~1.8e308, it does not saturate to Infinity the way Python's
# float arithmetic does, so the historical clamp at power()'s own domain
# ceiling (1023) still let the multiply raise for any base > ~2 once the
# attempt passed ~1021: a non-transient data error escaping into the
# leader sweep's failure path, on a corner the Python twin answered with
# the cap.  base * 2**67 <= ~1.3e34 for any timedelta-representable base,
# ~274 orders of magnitude below the float8 ceiling.
_RECLAIM_BACKOFF_MAX_EXPONENT_SQL = "67"

# The effective ceiling every clamp in the curve reads: the lesser of the
# row's stamped cap and the operator's global ``max_retry_backoff``, the
# same ``min(policy.cap, max_retry_backoff)`` compute_backoff applies on
# the failure path. Held as one fragment so the three clamp sites (the
# exponential and linear arms' raw clamps, and the final post-jitter
# clamp) cannot drift on what "the cap" is. ``{max_backoff_seconds}`` is
# a named placeholder, not a ``$N``: the two statements embedding it (the
# reclaim sweep and the heartbeat isolate) carry different parameter
# layouts, so each binds the index its own layout assigns at the same
# place it binds the other shared fragments.
_RECLAIM_EFFECTIVE_CAP_SQL = "LEAST(j.retry_cap_seconds, {max_backoff_seconds}::float8)"

# raw_seconds: the unjittered curve value for this row's (base, cap,
# backoff, attempt), byte-for-byte the same three-way branch and
# least(effective-cap, ...) clamp compute_backoff applies for
# attempt=j.attempt (a reclaimed row's attempt is the current,
# not-yet-refunded claim dispatch stamped, 1-indexed the same as
# compute_backoff's parameter, see mark_failed_or_retry's call site).
# Only the exponential arm's exponent is attempt-1 (compute_backoff:
# ``2.0 ** min(attempt - 1, _MAX_BACKOFF_EXPONENT)``); the linear arm
# multiplies by attempt itself (``base_s * attempt``), not attempt-1 ,
# the greatest(j.attempt - 1, 0) clamp below applies only to the
# exponent, matching that asymmetry exactly.
_RECLAIM_RAW_BACKOFF_SQL = (
    "(CASE j.retry_backoff "
    f"WHEN 'exponential' THEN LEAST({_RECLAIM_EFFECTIVE_CAP_SQL}, "
    "j.retry_base_seconds * power(2.0, LEAST(GREATEST(j.attempt - 1, 0), "
    f"{_RECLAIM_BACKOFF_MAX_EXPONENT_SQL}))) "
    f"WHEN 'linear' THEN LEAST({_RECLAIM_EFFECTIVE_CAP_SQL}, "
    "j.retry_base_seconds * j.attempt) "
    "ELSE j.retry_base_seconds "
    "END)"
)
"""``compute_backoff``'s raw (pre-jitter) curve value, evaluated in SQL
from the row's own stamped policy columns rather than a live
``RetryPolicy`` object, see the migration's comment for why the columns
exist."""

# Why a hash, not random(): one row's reclaim delay is computed by more
# than one statement, the leader's sweep below and a partitioned worker's
# isolate_self (worker/heartbeat.py's _ISOLATE_JOBS_SQL_TEMPLATE embeds the
# same {reclaim_delay} fragment) can each transition the same row within
# one outage window, and by the in-memory twin a third time.  A
# per-statement random() makes those paths disagree about the same row's
# hand-back instant (the test_property_sweep_equivalence flake class: two
# draws, one fixed comparison window) and makes a replayed sweep stamp a
# different instant than the first pass.  Deriving the draw from the row's
# own (id, attempt) makes every path stamp the same delay, so a reclaim
# replay is idempotent per row, strictly more robust than a fresh draw.
# The fleet spread random() bought is preserved: distinct ids hash to
# distinct fractions, so a mass-expired cohort still arrives spread across
# the jitter band instead of at one synchronised point.  (A per-evaluation
# random draw needs exactly one process ever to compute a given row's
# retry delay; the per-row hash here is the
# dual-statement, dual-implementation parity requirement, not a different
# spreading goal.)
#
# The formula is byte-identical to taskq.retry._reclaim_jitter_fraction:
# md5 of '<job_id>:<attempt>' as ASCII text (j.id::text is the lowercase
# dashed uuid form Python's str() produces, j.attempt::text the plain
# decimal, both pure ASCII, so the database encoding cannot change the
# hashed bytes), the first 8 hex digits read as a uint32 (the 'x'-prefixed
# bit(32) cast keeps the value non-negative through ::bigint), divided by
# 2**32 in float8.  Both sides run the same correctly-rounded IEEE-754
# operations, so the fractions, and the delays built on them below ,
# agree bit for bit (pinned by tests/test_reclaim_backoff_policy_parity.py).
_RECLAIM_JITTER_FRACTION_SQL = (
    "(('x' || substr(md5(j.id::text || ':' || j.attempt::text), 1, 8))"
    "::bit(32)::bigint::float8 / 4294967296.0::float8)"
)
"""The reclaim jitter fraction in [0, 1): deterministic per (job, attempt),
identical in this database and in ``taskq.retry._reclaim_jitter_fraction``."""

# The jitter band fitted under the effective cap, the twin of
# taskq.retry._capped_jitter_band: the raw curve value clamped to the cap,
# the band's lower edge raw·(1-j), its upper edge raw·(1+j) clamped to the
# cap. The cap bounds the band, not the drawn value: clamping the drawn
# value collapsed the upper half of a saturated row's band onto the cap,
# so half of any cohort reclaimed at the ceiling came due at one instant.
_RECLAIM_CAPPED_RAW_SQL = f"LEAST({_RECLAIM_EFFECTIVE_CAP_SQL}, {_RECLAIM_RAW_BACKOFF_SQL})"
_RECLAIM_BAND_LOWER_SQL = f"({_RECLAIM_CAPPED_RAW_SQL} * (1.0 - j.retry_jitter))"
_RECLAIM_BAND_UPPER_SQL = (
    f"LEAST({_RECLAIM_CAPPED_RAW_SQL} * (1.0 + j.retry_jitter), {_RECLAIM_EFFECTIVE_CAP_SQL})"
)

# The monopolisation floor, in the seconds domain the band draws in
# (derived from taskq.constants.MIN_DEFERRAL_INTERVAL, the same constant
# the failure-retry decision's floor reads, so the SQL and the Python
# side cannot drift). The floor wraps the whole delay draw, after the
# band and the cap: a degenerate row (a zero or negative base stamped by
# an earlier release, or a direct-SQL writer) draws zero or a negative
# value from its own curve, and without this floor the re-pend would
# reschedule the job at or before now, a claim/lease-expiry/reclaim loop
# across the fleet with no period and, for an indefinite kind, no attempt
# ceiling. It is the same floor the deferral arms apply at their writes
# and the failure-retry decision applies at the classifier. The band's
# edges are left untouched, so any curve above the floor draws exactly as
# before and only sub-floor values are lifted.
_MIN_DEFERRAL_SECONDS_SQL = f"{MIN_DEFERRAL_INTERVAL.total_seconds()!r}::float8"

_RECLAIM_DELAY_SQL = (
    # lower + (upper - lower) · fraction, a closing least that only
    # absorbs float rounding at the top edge (the band already lies inside
    # [0, cap]), then the greatest monopolisation floor: operand for
    # operand taskq.retry._compute_reclaim_backoff including its floor.
    f"(GREATEST(LEAST({_RECLAIM_EFFECTIVE_CAP_SQL}, {_RECLAIM_BAND_LOWER_SQL} "
    f"+ ({_RECLAIM_BAND_UPPER_SQL} - {_RECLAIM_BAND_LOWER_SQL}) "
    f"* {_RECLAIM_JITTER_FRACTION_SQL}), {_MIN_DEFERRAL_SECONDS_SQL}))"
    f" * interval '1 second'"
)
"""How far out a reclaimed job is rescheduled, the job's own
``RetryPolicy`` curve (base, cap, backoff kind, jitter), stamped on the
row at enqueue time, evaluated exactly as the reclaim curve twin
:func:`taskq.retry._compute_reclaim_backoff` would for this attempt,
including its ceiling: the lesser of the row's stamped cap and the
operator's ``max_retry_backoff``, bound per statement through the
``{max_backoff_seconds}`` placeholder, and including the band fitted
under that ceiling so a cohort at the cap spreads over ``[cap·(1-j), cap]``.
The result is floored at ``MIN_DEFERRAL_INTERVAL`` (the same monopolisation
floor the failure-retry decision and the deferral arms apply), so a
degenerate row curve cannot re-pend at or before now. Both consumers of
this fragment (sweep 1's re-pend and the heartbeat isolate that embeds it)
inherit the floor.

A fleet-wide event, a node drain, a zone loss, an OOM sweep across a
deployment, expires many leases at once, and one sweep hands the whole
cohort back.  A flat delay would stamp every row with the same instant,
so the entire backlog would become due together and land on the
still-recovering fleet as one synchronised wave.  The multiplicative-
symmetric jitter here is the same spreading mechanism the failure
backoff applies, evaluated per row from the row's own deterministic
fraction (see ``_RECLAIM_JITTER_FRACTION_SQL``: same row, same delay on
every path, sweep, isolate, replay, mirror), so the cohort arrives
spread across a band instead of at a point."""


#: The per-arm attempt-row error messages, keyed by the sweep's own
#: reclaim_reason literals ('lock_expired' / 'heartbeat_timeout', the
#: same values the arms' reason columns and the events' cause key carry).
#: One map, imported by the PG caller (which feeds it to the batched
#: INSERT as the $6 text array), the in-memory twin (which builds its
#: AttemptRow from it), and _SWEEP_1_SQL's own crashed-arm row set (via
#: the {lock_expired_message} / {heartbeat_timeout_message} fragments), so
#: the row, the attempt, and the twin's copies cannot drift.
_ATTEMPT_MESSAGES: dict[str, str] = {
    "lock_expired": "lock expired before worker reported terminal state",
    "heartbeat_timeout": "heartbeat timeout passed before worker reported terminal state",
}

#: The disposition label the ``taskq.jobs.reclaimed`` counter carries for
#: each branch, keyed by the post-update ``j.status`` the sweep's RETURNING
#: already reports. One map, imported by the PG caller and the in-memory
#: twin, so the metric's label set cannot drift between backends. The
#: disposition is derived from the returned status rather than emitted as
#: a second CASE literal in the RETURNING on purpose: the status CASE is
#: the single source of truth for which branch fired, and a second
#: hand-maintained case beside it is exactly the drift surface the
#: ``{has_budget}`` fragment exists to remove: one edit to the branch
#: conditions must not leave a disposition literal silently disagreeing
#: with the status it labels.
#:
#: The map's key set is pinned to the case's reachable statuses by
#: ``tests/test_obs_reclaim_counters.py`` (both directions), and the
#: lookups are total through :func:`_reclaim_disposition`.  See that
#: function for why a bare ``[...]`` here is the reclaim loop's
#: kill-streak, not a crash to be tolerated.
_RECLAIM_DISPOSITIONS: dict[str, str] = {
    "pending": "repended",
    "crashed": "crashed",
    "cancelled": "cancelled",
}

#: The disposition an unmapped post-update status counts under. Counting
#: the unknowns, rather than dropping the rows or raising, preserves
#: the metric's totals and makes map/code drift visible on dashboards as
#: its own series, which is the property that turns a silent invariant
#: breach into an operator-visible one.
_RECLAIM_UNKNOWN_DISPOSITION: str = "unknown"


def _reclaim_disposition(status: str) -> str:
    """The disposition label for *status*; ``"unknown"`` when unmapped.

    Total by construction, and it must be: this lookup runs inside the
    reclaim sweep's transaction on the fleet's crash-recovery path, and a
    bare ``_RECLAIM_DISPOSITIONS[status]`` on an unmapped status (a
    future CASE branch, a later evolution, a migration-era change,
    without its map entry) raises KeyError mid-transaction: the whole
    reclaim batch rolls back (no job_attempts, no job_events, no wake
    NOTIFY, no metric), the exception escapes the sweep loop's
    NotImplementedError/TRANSIENT_PG_ERRORS guards into
    ``UnexpectedLoopErrorGuard``, and five consecutive ticks kill the
    leader worker, crash recovery dead fleet-wide. The in-memory twin
    dies the same way mid-loop, leaving a half-drained corpus. The
    exhaustiveness pin in ``tests/test_obs_reclaim_counters.py`` makes
    the drift fail CI loudly; this default keeps the sweep alive and
    counting on the day the pin is violated anyway.
    """
    return _RECLAIM_DISPOSITIONS.get(status, _RECLAIM_UNKNOWN_DISPOSITION)


_SWEEP_1_BODY = """\
-- Leader-only reclaim sweep (per architecture §Leader Election).  FOR
-- UPDATE SKIP LOCKED is kept so the SQL is safe if the sweep is ever run
-- concurrently; the production leader loop serializes it.
--
-- Two disjoint eligibility arms, one UPDATE:
--
-- * lease arm, the row's lock_expires_at has passed: the holder's
--   global lease (TASKQ_LOCK_LEASE) expired.
-- * heartbeat arm, the row carries a per-job heartbeat_timeout and its
--   holder has been silent past it (last_heartbeat_at + heartbeat_timeout
--   < now) while the lease is STILL valid. The lease is the per-worker
--   global; heartbeat_timeout is the per-job promise, and the shorter of
--   the two deadlines governs (the parameter was plumbed end to end
--   and read by nothing, a safety knob that silently no-ops). The
--   heartbeat loop refreshes last_heartbeat_at for every running job it
--   holds, so job-level heartbeat silence IS holder silence; a live
--   holder's fresh beats keep the arm quiet. NULL last_heartbeat_at
--   (direct-SQL-reachable only, dispatch always stamps it) is never
--   eligible: NULL + interval is NULL, so the row waits for its lease.
--   The knob test is `heartbeat_timeout > interval '0'`, not merely NOT
--   NULL: enqueue validation refuses a non-positive value but it is the
--   only gate, and the column carries no CHECK, so any direct write ,
--   a row stored before the knob was enforced, a manual UPDATE, can
--   leave a zero or negative interval behind. With one, `last_beat +
--   timeout < now` is true from the instant the row is written, and a
--   maximally healthy holder beating right now with an hour of lease
--   left is reclaimed as a false crash on the very first sweep. A
--   degenerate value is inert: the lease governs, as it does with no
--   knob at all. NULL > interval '0' is NULL, so the NOT-NULL case is
--   still excluded, and the comparison stays compatible with the
--   partial index's own IS NOT NULL predicate.
--
-- The arms are DISJOINT by construction, the heartbeat arm requires
-- lock_expires_at >= statement_timestamp(), so a row that is both
-- lease-expired and heartbeat-stale is owned by the lease arm alone.
-- That is what makes UNION ALL safe here: a row satisfying both arms
-- would reach the UPDATE twice, and the batched job_attempts INSERT
-- would then violate job_attempts' PRIMARY KEY (job_id, attempt), a
-- non-transient error that escapes the sweep loop and tears down the
-- leader worker, leaving the orphan unreclaimed with no live worker to
-- reclaim it.
--
-- The cancel_phase != 0 carve-out below adds a flat extra 60 seconds on
-- top of cancel_grace + cleanup_grace before a job with an in-flight
-- cancel request becomes eligible for crash-reclaim on EITHER arm.
-- This is a fixed safety margin, not derived from any other setting: it
-- gives the cooperative-cancel/escalation protocol (see the
-- cancellation-protocol section of docs/architecture.md) extra headroom
-- to complete on its own before the crash-recovery path pre-empts it,
-- so a merely-slow (not actually crashed) cancellation isn't mistaken
-- for a crash. The heartbeat arm's carve-out uses the same grace ladder
-- applied to its own deadline expression; the ladder text itself is the
-- RECLAIM_CANCEL_LADDER_SQL constant, shared with the workflow estate's
-- cancelled-claim arm so the two recovery owners cannot drift.
--
-- THE WORKFLOW HAND-OFF: WORKFLOW_NODE_ROW_SQL requires a flow link and
-- a non-root step key; a vanilla row's free-form flow_id stays generic.
-- A workflow node's terminal is the workflow engine's — the fenced finalize
-- that settles the step ledger, the reservation and the lease together,
-- under the vocabulary the cancel wrote. This statement cannot write
-- that (it is SQL over jobs; the engine's finalize is a pool-bound
-- per-node transaction), so a cancel-flagged workflow node is not
-- admitted by the cancel leg at all: it belongs to the workflow estate's
-- own cancelled-claim arm, which routes it through the same
-- operator-cancel terminal the worker's cancel ladder uses. The legacy
-- cancel leg keeps the vanilla cohort whole; it never lands a generic
-- 'cancelled' around a workflow node's ledger. Only the cancel leg moves:
-- a workflow node whose holder simply died carries no cancel mark (no
-- column phase, no metadata stamp) and is reclaimed here exactly as
-- before.
--
-- Cancel-state handling on reclaim (operator intent outranks retry
-- budget, the pinned ordering):
-- * Cancel branch (cancel_phase != 0, ANY budget, VANILLA rows only:
--   a cancel-flagged workflow NODE is the hand-off above): the
--   row is terminalised 'cancelled', NOT re-pended: the lock-holding
--   worker is the only writer that could honour the request
--   cooperatively, and the carve-out above already gave that
--   worker cancel_grace + cleanup_grace + 60s to finish; past it
--   the row is provably abandoned mid-protocol, and the caller's
--   explicit request is the honest terminal label: anyone
--   reconciling terminal states sees the cancel was honored. The
--   row KEEPS its cancel_phase/cancel_requested_at as the audit
--   trail of the honoured request, exactly as mark_cancelled does.
-- * Retry branch (cancel_phase = 0, budget remains): 'pending' on
--   the reclaim delay. The row's cancel columns were already
--   clean (the CASE fell through the cancel arm), so the re-pend
--   cannot hand a next claimant an inherited phase: no arm this
--   statement owns can produce a re-pended row carrying cancel
--   columns.
-- * Crashed branch (cancel_phase = 0, no budget): 'crashed' as
--   before, error fields self-describing on the row.
--   The job_attempts row records outcome='crashed' on every
--   branch: that IS what happened to the attempt.
--
-- The shape: operator intent outranking reclaim-driven retry. The
-- cooperative protocol belongs to the live holder: the holder stamps a
-- cancel-attempted marker that tells the rescuer the row is already
-- being cancelled, and the rescuer routes a stamped stuck job straight
-- to 'cancelled', never into the retry decision. Two divergences here:
-- the marker rides first-class columns (cancel_phase /
-- cancel_requested_at, readable as an audit trail and PRESERVED on
-- the terminal row) rather than a metadata JSONB stamp, and the
-- terminalisation happens in THIS statement, under the grace ladder
-- the carve-out above already waited out, rather than in a separate
-- rescuer on its own stuck horizon (an hour at the common default) during
-- which a cancel-addressed row whose holder is dead sits
-- running.
--
-- locked_by_worker is read raw off the pre-update row (the last-known
-- holder id, even when that worker's workers row was already removed by
-- cleanup_stale_workers on an earlier tick, possible whenever the
-- stale-worker window, heartbeat_interval * (max_heartbeat_failures + 3), is
-- shorter than the lease). The job_attempts INSERT resolves it through the
-- holder-CTE idiom (see _sql.py's job_attempts holder-CTE comment): a present
-- parent records the id, a deleted one records NULL (mirroring the column's
-- ON DELETE SET NULL), so
-- the INSERT cannot FK-violate on the dangling id, which would escape the
-- sweep loop (a constraint violation is non-transient) and
-- tear down the leader worker, leaving the orphan unreclaimed with no live
-- worker to reclaim it. Keeping the join OUT of this statement also keeps
-- the workers probe out of the hot jobs-table scan: it happens once per
-- RECLAIMED batch in the attempt INSERT, not per candidate row.
--
-- Bounded batch: each arm's snap carries its own LIMIT $3, so one call
-- transitions at most 2 x batch_size rows (a constant bound, the bounded-
-- writes rule: no statement is unbounded, not
-- that every bound be the same number) and the transaction (and the FOR
-- UPDATE row locks it holds) spans a constant number of statements for
-- a constant number of rows; the caller's loop drains the remainder one
-- committed batch at a time, and the disjoint arms mean no row is
-- transitioned twice across those batches.
--
-- MATERIALIZED is essential.  Without it the planner may inline the
-- LIMIT-ed CTE into the UPDATE as a nested loop over the target table
-- and update more rows than the LIMIT (the LIMIT then bounds only the
-- CTE's inlined appearances, not the joined result).  A CTE containing
-- FOR UPDATE is not inlinable today; the keyword pins that fence so a
-- future planner change cannot silently unbound the sweep.
--
-- ORDER BY + the statement_timestamp() bounds are essential TOGETHER
-- (see the module docstring for the full derivation): the planner will
-- not use a VOLATILE clock_timestamp() comparison as a btree index
-- condition, so the bound must be STABLE (statement_timestamp(), the
-- wall clock at this statement's start, semantically clock_timestamp()
-- evaluated once) to become an Index Cond, and each arm's ORDER BY pins
-- its scan to its own partial index (the ORDER-BY-pins-the-scan rule)
-- so the planner cannot instead fractional-walk some other
-- predicate-implied partial index. The lease arm seeks
-- jobs_running_lock_expires_idx (partial on status='running', keyed on
-- lock_expires_at), measured on a 93k-row jobs table (PG 18, EXPLAIN
-- ANALYZE, BUFFERS): clock_timestamp() bound + no ORDER BY seq-scanned
-- 93,000 rows (7.3 ms) / population-walked 10,000 index entries (5,143
-- buffers) per empty-state tick; the ordered STABLE-bound form is an
-- Index Scan with Index Cond that stops at the range boundary (2
-- buffers, ~0.02 ms empty; ~1 buffer per reclaimed row in backlog,
-- oldest-expired first). The heartbeat arm seeks
-- jobs_running_heartbeat_deadline_idx (partial on status='running' AND
-- heartbeat_timeout IS NOT NULL, keyed on last_heartbeat_at, migration
-- 01.00.10_01). Its row-exact deadline (last_heartbeat_at +
-- heartbeat_timeout < statement_timestamp()) CANNOT be an index
-- condition, the bound is row-dependent, and timestamptz + interval is
-- STABLE, so no expression index may even exist on it, so the arm
-- states the necessary condition (last_heartbeat_at <
-- statement_timestamp()) explicitly to give the partial index a
-- range bound, and the row-exact deadline rides as a filter over the
-- tiny partial index (only heartbeat-configured running rows ever
-- enter it). Both index scans stop at their LIMIT in a backlog and at
-- their age boundary in the empty steady state.
--
-- No keyset cursor either: every row the snap returns is transitioned by
-- this same statement, so the eligible set shrinks monotonically per
-- committed batch, there is no "later page" to resume into, the next
-- call sees the remainder.  SKIP LOCKED steps over contended rows
-- rather than blocking, so no front-of-order row can starve the rest.
--
-- Each arm carries a reason literal out through the RETURNING: the
-- crash-reclaim outbox channel is keyed on detail reason='lock_expired'
-- (the slice poll_reclaim_events tails under the trailing-watermark
-- protocol and the event-retention carve-out keeps, see
-- _SWEEP_EVENT_TTL_SQL), so BOTH arms ride that channel, and the
-- consumer-visible distinction (which deadline fired) is carried as the
-- batched event's separate detail cause key.
--
-- Shape note: the arms are locked CTEs unioned by a plain snap CTE
-- rather than one UNION statement, because Postgres forbids FOR UPDATE
-- in the arms of a set operation ("FOR UPDATE is not allowed with
-- UNION/INTERSECT/EXCEPT"), each CTE body is a plain SELECT, where the
-- locking clause is legal, and the disjoint arms make the lock
-- semantics uninteresting: no row can be visited by both arms.
WITH lease_arm AS MATERIALIZED (
    SELECT id, 'lock_expired'::text AS reason
    FROM "{schema}".jobs
    WHERE status = 'running'
      -- A caller-held page is the deferral statement's cohort, never this
      -- one's: its mark means the lease froze under an open caller
      -- transaction, which is a grant, not a reclaim (_SWEEP_1_DEFERRAL_SQL).
      AND NOT {caller_emit_hold}
      AND lock_expires_at < statement_timestamp()
      -- The mark rides EITHER carrier (the estate's fences read both:
      -- the column and the metadata stamp a cancel writes beside it),
      -- so a workflow node marked on either belongs to the workflow
      -- estate's cancelled-claim arm, never this statement's arms.
      -- Vanilla rows are untouched: metadata alone moves nothing
      -- generic.
      AND (NOT {workflow_node}
           OR NOT metadata ? 'cancel_phase')
      AND (cancel_phase = 0
           OR (NOT {workflow_node}
               AND lock_expires_at < {cancel_ladder}))
    ORDER BY lock_expires_at
    LIMIT $3
    FOR UPDATE SKIP LOCKED
),
heartbeat_arm AS MATERIALIZED (
    SELECT id, 'heartbeat_timeout'::text AS reason
    FROM "{schema}".jobs
    WHERE status = 'running'
      -- The lease arm's caller-held exclusion, same contract.
      AND NOT {caller_emit_hold}
      AND heartbeat_timeout > interval '0'
      AND lock_expires_at >= statement_timestamp()
      AND last_heartbeat_at < statement_timestamp()
      AND last_heartbeat_at + heartbeat_timeout < statement_timestamp()
      -- The lease arm's dual-carrier exclusion, same contract.
      AND (NOT {workflow_node}
           OR NOT metadata ? 'cancel_phase')
      AND (cancel_phase = 0
           OR (NOT {workflow_node}
               AND last_heartbeat_at + heartbeat_timeout < {cancel_ladder}))
    ORDER BY last_heartbeat_at
    LIMIT $3
    FOR UPDATE SKIP LOCKED
),
snap AS MATERIALIZED (
    SELECT * FROM lease_arm
    UNION ALL
    SELECT * FROM heartbeat_arm
),
-- THE CALLER-HELD PAGE IS NOT A CANDIDATE HERE. A caller-owned emit writes
-- its page inside a transaction the caller owns, and that same row write (the
-- fence + the reservation conversion + the claim's lease stamp) is a WRITE
-- LOCK held until the caller commits. The holder's heartbeat therefore cannot
-- renew that row while the transaction is open -- its renewal is SKIP LOCKED,
-- which is exactly what keeps a caller hold from stalling or isolating the
-- beat -- so the lease FREEZES at the emit instant. A caller that keeps
-- working past it and commits leaves a durable page beside a lapsed lease. No
-- commit-time hook can restamp it from inside that transaction (Postgres has
-- none a caller cannot force: a DEFERRABLE INITIALLY DEFERRED trigger fires
-- early on ``SET CONSTRAINTS ALL IMMEDIATE``), so the reclaim is the owner
-- that must not read this lapse as abandonment. The mark the emit rides
-- (``wf_caller_emit_hold``, committed and rolled back with the page) excludes
-- the row from both arms above; the deferral grant is its own statement
-- (_SWEEP_1_DEFERRAL_SQL), run in this same transaction, so a wave of marked
-- rows can never consume the window that reclaimable rows need.
reclaimed AS (
UPDATE "{schema}".jobs j
SET status = CASE
        -- Operator intent outranks retry budget. The cancel arm is
        -- evaluated FIRST: a row carrying cancel_phase != 0 is
        -- terminalised 'cancelled' whether or not retries remain.
        -- The pre-reorder shape (budget first) re-pended such a row
        -- and wiped its cancel columns: the operator's request
        -- silently lost against a dead worker that could never
        -- honour it. Ordering cancel first cannot resurrect the
        -- re-cancel loop the reset was introduced to prevent: that
        -- loop required a RE-PENDED row still carrying cancel
        -- columns (each new claimant's cancel-poll re-raises the
        -- phase, and a reclaim that leaves the columns set re-pends
        -- it again). The cancel arm never re-pends, it
        -- terminalises, so no row it touches can re-enter the
        -- claim/reclaim cycle, and the re-pend arm below now reads
        -- cancel_phase = 0 by construction (the CASE fell through
        -- the cancel arm), so the columns it resets were already
        -- clean. The exhausted-with-cancel shape this arm always
        -- owned keeps its exact old outcome.
        WHEN j.cancel_phase != 0
            THEN 'cancelled'::"{schema}".job_status
        WHEN {has_budget}
            THEN 'pending'::"{schema}".job_status
        ELSE 'crashed'::"{schema}".job_status
    END,
    locked_by_worker = NULL,
    lock_expires_at = NULL,
    -- The cancel columns survive exactly the arm that honoured
    -- them. A terminal 'cancelled' row keeps phase and
    -- cancel_requested_at as its audit trail: the same rule
    -- every other terminal cancel path carries (mark_cancelled
    -- deliberately sets neither column, and mark_abandoned's
    -- cancel_phase = 2 guard reads them back). The re-pend and
    -- crashed arms read 0/NULL by construction after the CASE
    -- reorder (the re-pend arm fell through `cancel_phase != 0`;
    -- no writer stamps cancel_requested_at without phase 1), so
    -- the CASE arms are no-ops there, kept as defence-in-depth
    -- against direct-SQL shapes.
    cancel_phase = CASE WHEN j.cancel_phase != 0 THEN j.cancel_phase ELSE 0 END,
    cancel_requested_at = CASE
        WHEN j.cancel_phase != 0 THEN j.cancel_requested_at
        ELSE NULL END,
    -- A reclaim hands the row back to the fleet, so it routes by the
    -- actor's current assignment from here on (the routing contract in
    -- taskq/backend/_dispatch_sql.py). Set on every arm: a row that
    -- terminalises instead is not dispatchable, and the flag is inert.
    assignment_routed = true,
    -- Reservation key fate on reclaim: the nonterminal re-pend arm retains
    -- the page-width reservation, while terminal cancelled/crashed arms
    -- remove it so no key survives on a terminal row.
    metadata = CASE
        WHEN j.cancel_phase = 0 AND ({has_budget})
            THEN j.metadata
            ELSE j.metadata - 'wf_emit_reservation'
    END,
    -- The re-pend arm alone reschedules: its membership after the
    -- reorder is exactly `cancel_phase = 0 AND {has_budget}`: the
    -- cancelled and crashed arms keep the row's own scheduled_at.
    scheduled_at = CASE
        WHEN j.cancel_phase = 0 AND {has_budget}
            THEN clock_timestamp() + {reclaim_delay}
        ELSE j.scheduled_at
    END,
    -- finished_at is stamped on every terminal arm: cancelled (any
    -- budget) and crashed alike. The pre-reorder spelling keyed on
    -- the budget alone, which after the reorder would leave a
    -- budget-carrying cancelled row with a NULL finished_at.
    finished_at = CASE
        WHEN j.cancel_phase != 0 OR NOT ({has_budget})
            THEN clock_timestamp()
        ELSE j.finished_at
    END,
    -- The crashed arm self-describes on the row: every other terminal
    -- failure path stamps error_class (DeadlineExceeded on the deadline
    -- sweep, the cancel-origin markers on the cancel paths), so a
    -- crashed row carrying NULL forced an operator to join job_attempts
    -- to learn why. The message names the deadline THAT fired, read off
    -- snap.reason, never the sibling arm's, the same honesty standard
    -- the attempt rows carry; row and attempt draw from the one
    -- _ATTEMPT_MESSAGES map so the two audit surfaces cannot drift.
    -- The re-pend and cancelled arms keep their error fields untouched:
    -- a re-pended row has no failure to describe yet, and a
    -- cancel-honouring row's record is the in-flight request, no
    -- cancel-origin marker describes a worker that died mid-protocol,
    -- so the arm stamps nothing and the attempt row's WorkerCrashed
    -- plus the event's cause carry the explanation.
    error_class = CASE
        WHEN NOT ({has_budget}) AND j.cancel_phase = 0
            THEN '{worker_crashed_class}'
        ELSE j.error_class
    END,
    error_message = CASE
        WHEN NOT ({has_budget}) AND j.cancel_phase = 0
            THEN CASE snap.reason
                     WHEN 'lock_expired' THEN '{lock_expired_message}'
                     ELSE '{heartbeat_timeout_message}'
                 END
        ELSE j.error_message
    END
FROM snap
WHERE j.id = snap.id
-- j.actor rides the RETURNING for the reclaimed-jobs counter: it is a
-- plain column of the row this statement already locked and updated, so
-- reading it in RETURNING adds no join and no second visit to jobs:
-- the snap CTEs' index-driven scans (the measured plans in the module
-- docstring) are untouched, and the cost class of the statement is
-- unchanged. The disposition half of the counter's label set is NOT a
-- second literal here: it derives from the returned j.status through
-- _RECLAIM_DISPOSITIONS (see that map's comment for why one CASE, not
-- two, is the invariant).
RETURNING j.id, j.status, j.attempt, j.started_at, j.actor,
          -- The pre-transition values come from the write's own OLD row: the
          -- row version the row lock handed this statement, post-EPQ by
          -- definition. The arm CTEs already lock their rows; leaving these
          -- projections here as well would only duplicate the same values.
          OLD.locked_by_worker,
          -- The claim-time due time the batched attempt INSERT stamps: the
          -- row's scheduled_at before this statement's re-pend arm rescheduled
          -- it (01.00.20_04_pre_attempt_due_at.sql).
          OLD.scheduled_at AS due_at,
          -- j.attempt / j.started_at / j.actor above and below stay as the NEW
          -- row on purpose: no SET arm of this statement touches them, so the
          -- two versions are the same value and an OLD read would only spell
          -- the same thing twice.
          snap.reason AS reclaim_reason, clock_timestamp() AS now_ts
)
SELECT * FROM reclaimed"""

#: The sweep with its shared fragments bound, still carrying ``{schema}``
#: for the caller. The fragments are substituted by name rather than
#: through ``format`` so this stays a one-placeholder template, callers
#: and tests render it with ``.format(schema=...)`` and nothing else.
#: ``$4`` is the effective-cap ceiling (max_retry_backoff, seconds), the
#: statement's fourth parameter after the two grace intervals and the
#: batch LIMIT. A caller-held page is not this statement's cohort at all —
#: it is granted its lease by :data:`_SWEEP_1_DEFERRAL_SQL`.
_SWEEP_1_SQL = (
    _SWEEP_1_BODY.replace("{has_budget}", _RECLAIM_HAS_BUDGET_SQL)
    .replace("{caller_emit_hold}", CALLER_EMIT_HOLD_ROW_SQL)
    .replace("{workflow_node}", WORKFLOW_NODE_ROW_SQL)
    .replace("{reclaim_delay}", _RECLAIM_DELAY_SQL)
    .replace("{max_backoff_seconds}", "$4")
    .replace("{cancel_ladder}", RECLAIM_CANCEL_LADDER_SQL)
    .replace("{lock_expired_message}", _ATTEMPT_MESSAGES["lock_expired"])
    .replace("{heartbeat_timeout_message}", _ATTEMPT_MESSAGES["heartbeat_timeout"])
    .replace("{worker_crashed_class}", ERROR_CLASS_WORKER_CRASHED)
)

#: The caller-held page's deferral grant — the reclaim's sibling statement,
#: run in the same batch transaction. A marked row's lease froze under a
#: caller-owned transaction that held its row lock (see the ``reclaimed``
#: note above), so it is not abandoned: it is handed exactly one ordinary
#: lease and loses the mark. The holder's next due renewal then keeps the row
#: alive on its own; a holder that never renews sees it reclaimed one lease
#: later, when the granted lease lapses with the mark already gone.
#:
#: Two disjoint arms mirror the reclaim's, restricted to marked rows, each
#: with its own ORDER BY + LIMIT so the candidate set is its own index-ordered
#: window (never displacing a reclaimable row from the reclaim's window):
#: ``$1`` is the batch LIMIT per arm and ``$2`` the granted lease in seconds.
#: One call grants at most ``2 x batch_size`` rows. Both arms exclude a
#: cancel-flagged row exactly as the reclaim arms do — a cancel-flagged
#: workflow row is the workflow estate's, and a grant would spend its mark on
#: a row already destined for the cancelled-claim arm. No attempt and no event
#: is written (a grant is not a terminal); the ``id`` + ``actor`` RETURNING is
#: what lets the caller count and log the deferral, which would otherwise be
#: invisible except as a lease that moved.
_SWEEP_1_DEFERRAL_SQL = """\
-- Caller-held pages granted one lease instead of being reclaimed. Rows
-- carrying the emit's hold mark are excluded from the reclaim arms; this
-- statement is the grant those rows get instead (bounded LIMIT per arm).
--
-- The hold predicate is wrapped in ``IS TRUE`` deliberately: it implies the
-- workflow-node partial indexes (it names ``metadata ? 'flow_id'`` and
-- ``step_key``), and left bare the planner fractional-walks
-- ``jobs_wf_flow_nodes_idx`` filtering for the rare marked row instead of
-- seeking this arm's own range (measured in the index audit). Wrapped, the
-- mark stays a filter over the range-served window, so each arm is bounded by
-- its ORDER BY key + LIMIT exactly like the reclaim's own arms.
WITH lease_deferral AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE status = 'running'
      AND ({caller_emit_hold}) IS TRUE
      AND lock_expires_at < statement_timestamp()
      AND NOT metadata ? 'cancel_phase'
      AND cancel_phase = 0
    ORDER BY lock_expires_at
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
heartbeat_deferral AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE status = 'running'
      AND ({caller_emit_hold}) IS TRUE
      AND heartbeat_timeout > interval '0'
      AND lock_expires_at >= statement_timestamp()
      AND last_heartbeat_at < statement_timestamp()
      AND last_heartbeat_at + heartbeat_timeout < statement_timestamp()
      AND NOT metadata ? 'cancel_phase'
      AND cancel_phase = 0
    ORDER BY last_heartbeat_at
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
deferral AS MATERIALIZED (
    SELECT * FROM lease_deferral
    UNION ALL
    SELECT * FROM heartbeat_deferral
)
UPDATE "{schema}".jobs AS j
SET last_heartbeat_at = clock_timestamp(),
    lock_expires_at = clock_timestamp() + make_interval(secs => $2::double precision),
    metadata = j.metadata - 'wf_caller_emit_hold'
FROM deferral
WHERE j.id = deferral.id
RETURNING j.id, j.actor""".replace("{caller_emit_hold}", CALLER_EMIT_HOLD_ROW_SQL)

# The failure message is substituted by name from the shared constant (the
# _SWEEP_1_BODY fragment mechanism): the row's text is the one message the
# terminal arms, the attempt insert below, and the in-memory twin all read,
# never a restated copy.
_SWEEP_2_SQL = """\
-- Bounded batch + MATERIALIZED + the STABLE-bound ORDER BY: the full
-- rationale is _SWEEP_1_SQL's comment block (LIMIT caps one call's
-- lock-hold and write set; MATERIALIZED fences the LIMIT; no keyset
-- cursor — every snapped row is transitioned by this same statement).
WITH snap AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE status IN ('pending', 'scheduled')
      AND schedule_to_close IS NOT NULL
      AND schedule_to_close < statement_timestamp()
    ORDER BY schedule_to_close
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE "{schema}".jobs j
SET status = 'failed'::"{schema}".job_status,
    finished_at = clock_timestamp(),
    error_class = '{deadline_exceeded_class}',
    error_message = '{deadline_message}',
    -- Terminal transition clears wf_emit_reservation so a deadline-failed
    -- reserved row does not keep charging capacity against the run.
    metadata = metadata - 'wf_emit_reservation'
FROM snap
WHERE j.id = snap.id
RETURNING j.id,
          -- The pre-transition values come from the write's own OLD row (see
          -- _SWEEP_1_SQL's RETURNING comment): prev_status is the status the
          -- event's from_state must report, and due_at the due time this
          -- never-dispatched attempt waited against
          -- (01.00.20_04_pre_attempt_due_at.sql).
          OLD.status AS prev_status, j.attempt, j.started_at, j.actor,
          OLD.scheduled_at AS due_at,
          clock_timestamp() AS now_ts""".replace(
    "{deadline_exceeded_class}", ERROR_CLASS_DEADLINE_EXCEEDED
).replace("{deadline_message}", DEADLINE_EXCEEDED_MESSAGE)

_SWEEP_3_EFFECTIVE_QUEUE_SQL: str = effective_routing_queue_sql(
    "j",
    actor_queue_sql=('(SELECT ac.queue FROM "{schema}".actor_config ac WHERE ac.actor = j.actor)'),
)

_SWEEP_3_BODY = """\
-- Bounded batch + MATERIALIZED + the STABLE-bound ORDER BY: the full
-- rationale is _SWEEP_1_SQL's comment block (LIMIT caps one call's
-- lock-hold and write set; MATERIALIZED fences the LIMIT; no keyset
-- cursor — every snapped row is transitioned by this same statement).
--
-- THE EXACT-PARK EXCLUSION: a scheduled row carrying the live
-- EmitBackpressure marker is never the scheduler's to promote — the
-- park-guard trigger (01.00.42_01) refuses the transition server-side for
-- old binaries, and this NOT-core leg keeps the new binary from ever
-- trying. A winning reserved promotion installs the versioned
-- reservation and removes the marker, so genuinely promoted rows pass.
-- The projection is the shared MARKER CORE (complete minus its status
-- leg): this statement's own WHERE already admits only `scheduled` rows,
-- and the core — never the complete predicate — is the exclusion spelling
-- the parity control pins (the migration's trigger WHEN covers only
-- scheduled -> pending, so no other projection is normalised here).
WITH snap AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE status = 'scheduled'
      AND scheduled_at <= statement_timestamp()
      AND NOT ({wf_park_core})
    ORDER BY scheduled_at
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE "{schema}".jobs j
SET status = 'pending'::"{schema}".job_status
FROM snap
WHERE j.id = snap.id
-- The promoted row's prior status, off the write's own OLD row (see
-- _SWEEP_1_SQL's RETURNING comment): this statement's WHERE already admits
-- only 'scheduled', but the log line reports what the locked row carried.
-- The wake names the queue dispatch will actually route through: a durable
-- override first, then the actor's current assignment for a re-pended row,
-- then the retained placement label.
RETURNING j.id, OLD.status AS prev_status,
       __EFFECTIVE_ROUTING_QUEUE__ AS queue"""

#: The shared renderer's marker core, encoded for this module's
#: `.format(schema=...)` convention (the collapse un-doubles it) — one
#: predicate definition, never a second spelling.
_SWEEP_3_SQL = _SWEEP_3_BODY.replace(
    "{wf_park_core}", double_braces(emit_park_marker_core(""))
).replace("__EFFECTIVE_ROUTING_QUEUE__", _SWEEP_3_EFFECTIVE_QUEUE_SQL)

_SWEEP_4_SQL = """\
-- Bounded batch + MATERIALIZED + the STABLE-bound ORDER BY on
-- reservation_slots_lease_expires_idx (partial on job_id IS NOT NULL,
-- keyed on lease_expires_at): same rationale as _SWEEP_1_SQL's comment
-- block; no keyset cursor — every windowed row is released or deleted by
-- this same statement, so the eligible set shrinks monotonically per
-- committed batch.
--
-- The window's rows split by `draining`: a non-draining expired row is
-- freed (its holder is gone, the slot goes back to the cap), while a
-- draining expired row is DELETED. Expiry must never make a draining row
-- acquirable — it is surplus to a cap that shrank below it, and reviving it
-- would hand the old, larger cap back after a single crash. The two arms are
-- disjoint on the row's current `draining` value, which EPQ re-checks when
-- a concurrent reconcile commits while the write waits for its row lock.
--
-- The main SELECT returns the batch's total, because a batch split across a
-- DELETE and an UPDATE has no single command tag that reports it (the
-- caller reads this row instead).
--
-- The outer re-checks of job_id and lease expiry keep concurrent writers
-- safe: a row another leader freed falls out, and a heartbeat that renewed
-- the lease while this statement waited is no longer eligible. The returned
-- count therefore stays the number of rows this call actually acted on.
WITH expired AS MATERIALIZED (
    SELECT bucket_name, slot_index
    FROM "{schema}".reservation_slots
    WHERE lease_expires_at < statement_timestamp()
      AND job_id IS NOT NULL
    ORDER BY lease_expires_at
    LIMIT $1
),
purged AS (
    DELETE FROM "{schema}".reservation_slots r
    USING expired
    WHERE (r.bucket_name, r.slot_index) = (expired.bucket_name, expired.slot_index)
      AND r.job_id IS NOT NULL
      AND r.lease_expires_at < statement_timestamp()
      AND r.draining
    RETURNING r.slot_index
),
freed AS (
    UPDATE "{schema}".reservation_slots r
    SET job_id            = NULL,
        held_by_worker_id = NULL,
        acquired_at       = NULL,
        lease_expires_at  = NULL
    FROM expired
    WHERE (r.bucket_name, r.slot_index) = (expired.bucket_name, expired.slot_index)
      AND r.job_id IS NOT NULL
      AND r.lease_expires_at < statement_timestamp()
      AND NOT r.draining
    RETURNING r.slot_index
)
SELECT (SELECT count(*) FROM purged) + (SELECT count(*) FROM freed) AS released"""

_SWEEP_RESULT_TTL_GUARD_SQL = """\
      -- Workflow join-wait retention guard: hold a parent row's result while
      -- any downstream join still waits on it (status='pending',
      -- deps_pending > 0, blocking_reason='join'). Once the join fires
      -- (deps_pending drops to 0), this guard no longer holds the parent
      -- rows; if a parent result expires before a later claim reads it,
      -- detail decoding fails loudly rather than returning partial results.
      -- Index-backed via wf_edge_parent_idx and jobs_wf_join_wait_idx.
      AND NOT EXISTS (
          SELECT 1
          FROM "{schema}".wf_edge e
          JOIN "{schema}".jobs c ON c.id = e.child_id
          WHERE e.parent_id = jobs.id
            AND c.status = 'pending'
            AND c.deps_pending > 0
            AND c.metadata @> '{{"blocking_reason": "join"}}'::jsonb
      )
"""

_SWEEP_RESULT_TTL_BASE_SQL = """\
-- Bounded batch + MATERIALIZED, same rationale as _SWEEP_1_SQL's comment
-- block (no keyset cursor, same reason); no ORDER BY because no other
-- predicate-implied partial index competes for this snap — the only
-- partial index on result IS NOT NULL is the keyed one, so the STABLE
-- statement_timestamp() bound alone reliably plans as an Index Cond,
-- measured: 2 buffers in the empty steady state.
--
-- statement_timestamp() (STABLE) instead of clock_timestamp() (VOLATILE)
-- is what lets the planner use jobs_result_expires_at_idx as a range
-- bound rather than a post-scan filter, same derivation as _SWEEP_1_SQL.
--
-- The outer re-check of the eligibility predicate keeps a concurrent
-- duplicate sweep (possible during a rolling deploy before the leader
-- lock names converge) a no-op rather than a count-inflating rewrite:
-- the window is a snapshot of ids, and a row another leader nulled
-- between window and UPDATE falls out here, so the returned count stays
-- the number of rows this call actually expired.
WITH expired AS MATERIALIZED (
    SELECT id
    FROM "{schema}".jobs
    WHERE result_expires_at < statement_timestamp()
      AND result IS NOT NULL
    LIMIT $1
)
UPDATE "{schema}".jobs j
SET result = NULL,
    result_size_bytes = NULL
    -- result_expires_at is KEPT, not nulled: it is the
    -- expiry signal. A late poller reading the post-sweep row sees
    -- result NULL + result_expires_at in the past, which the client
    -- (ResultUnavailable.reason='result_ttl_expired') reports as "the
    -- result's TTL elapsed at T", the expiry instant. The stamp proves
    -- the TTL elapsed, no more: the completion write stamps
    -- result_expires_at even when the result itself is NULL (an actor
    -- that returned None), so a past stamp cannot distinguish a swept
    -- result from a row that never stored one, and the client message
    -- claims only what the row proves. Nulling the stamp here would
    -- erase even the TTL-elapsed fact. The sweep's own eligibility
    -- guard (result IS NOT NULL) keeps the kept stamp from
    -- re-eligibility: a swept row never matches this statement again.
    -- A retried job cannot inherit a stale expiry stamp:
    -- retry_job re-pends with result_expires_at = NULL, and
    -- mark_succeeded recomputes from the actor's TTL at the new
    -- completion.
FROM expired
WHERE j.id = expired.id
  AND j.result IS NOT NULL"""

# the guarded statement (the shipped shape) = the base + the liveness
# workflow-liveness guard, spliced at the window's LIMIT (the
# _leader_shared composition pattern — one statement text, both
# constants from one home; the rolling-deploy tolerance's fallback
# runs the base).
_SWEEP_RESULT_TTL_SQL = _SWEEP_RESULT_TTL_BASE_SQL.replace(
    "    LIMIT $1\n",
    _SWEEP_RESULT_TTL_GUARD_SQL + "    LIMIT $1\n",
)

_SWEEP_EVENT_TTL_SQL = """\
-- Bounded batch + MATERIALIZED + the STABLE-bound ORDER BY on
-- (occurred_at, id) — the retention partial index keyed on exactly those
-- columns: same rationale as _SWEEP_1_SQL's comment block; the ordered
-- scan is deterministic (oldest-first, stable under tied occurred_at)
-- and stops at the LIMIT in the backlog case and at the age boundary in
-- the empty case; no keyset cursor — every windowed row is deleted by
-- this same statement.
--
-- statement_timestamp() (STABLE) instead of clock_timestamp() (VOLATILE)
-- is what lets the planner use job_events_occurred_at_idx as a range
-- bound rather than a post-scan filter, same derivation as _SWEEP_1_SQL
-- and the module docstring's two-clock split.
--
-- The carve-out is essential and sits INSIDE the windowing CTE: the
-- kind='state_change' AND COALESCE(detail->>'reason','')='lock_expired'
-- slice is the crash-reclaim outbox poll_reclaim_events tails under a
-- trailing-watermark protocol (see poll_reclaim_events in
-- _sql_templates.py), deleting an unconsumed outbox row too early
-- silently loses a crashed worker's reclaim, so the sweep keeps the slice
-- past the ordinary retention age (the expired_outbox arm below deletes
-- it only at RECLAIM_OUTBOX_RETENTION_MULTIPLIER x that age, the
-- derivation of the multiplier is in constants.py). Inside the CTE the
-- LIMIT applies to the already-filtered deletable-only set; hoisted into
-- the outer DELETE it would let an outbox-dominated prefix of the oldest
-- rows fill the window batch after batch while the DELETE matched
-- nothing, a drain that scans LIMIT rows every call yet never deletes,
-- i.e. under-deletion caused by the carve-out's own placement.
--
-- Why COALESCE and not a bare (detail->>'reason') = 'lock_expired':
-- detail->>'reason' is NULL for every event whose detail carries no
-- reason key, so the naive NOT (kind = 'state_change' AND
-- (detail->>'reason') = 'lock_expired') evaluates to NULL, not TRUE ,
-- for an ordinary state_change row, and WHERE drops it: state_change is
-- the most common event kind, so the naive form silently exempts nearly
-- the whole table from retention. COALESCE makes a missing reason
-- not-'lock_expired', which is the deletable set the sweep owes.
--
-- The carve-out predicate must stay VERBATIM-identical to the partial
-- index's WHERE clause in migration 01.00.07_01: partial-index predicate
-- matching requires the query to repeat the index's predicate, and the
-- verbatim repeat (same literals, same parentheses) is the proof the
-- planner matches.
--
-- Measured plan shape (PG 18, EXPLAIN (ANALYZE, BUFFERS), retention
-- literal '30 days', LIMIT 100): the windowing CTE is an Index Only Scan
-- on job_events_occurred_at_idx with the occurred_at bound as an Index
-- Cond, 5 buffers per 100-row batch at a 355k-row table, one index
-- search, stops at the LIMIT, oldest-first. The partial-index predicate
-- proof eliminates the carve-out from execution entirely: no Filter
-- line, the predicate never re-evaluated, outbox rows never visited. The
-- outer DELETE joins by PK probe per windowed row at volume (Nested
-- Loop, 100 job_events_pkey Index Scans, 400 buffers); a 6.5k-row table
-- plans that same join as an 88-buffer heap seq scan, a small-table
-- cost artifact on the DELETE side, not the windowing scan. After
-- draining every deletable row the same EXPLAIN still plans the Index
-- Only Scan (0 rows, 21 buffers): the empty steady-state tick stays
-- index-served. Heap Fetches on the index-only scan track visibility-map
-- freshness (freshly inserted rows are not yet all-visible); steady-state
-- autovacuum keeps them near zero.
WITH expired AS MATERIALIZED (
    SELECT id
    FROM "{schema}".job_events
    WHERE occurred_at < statement_timestamp() - $1::interval
      AND NOT (kind = 'state_change' AND COALESCE(detail->>'reason', '') = 'lock_expired')
    ORDER BY occurred_at, id
    LIMIT $2
),
expired_outbox AS MATERIALIZED (
    -- The outbox age-cap arm: the carve-out above keeps unconsumed
    -- lock_expired rows past the ordinary retention age so a lagging
    -- consumer's watermark can still reach them, but NOT at every age --
    -- a fleet with NO watch_reclaims consumer would retain every
    -- lock_expired event forever, and a row committed below a cursor
    -- that already passed it is unreachable to the poll (id > $1 cannot
    -- go back), so without this arm such a row is both undeliverable and
    -- undeletable. The cap is RECLAIM_OUTBOX_RETENTION_MULTIPLIER x the
    -- same retention argument (constants.py derives the value against
    -- both pinned ages).
    --
    -- Predicate form: the bare (detail->>'reason') = 'lock_expired'
    -- (no COALESCE) is the VERBATIM WHERE clause of the
    -- job_events_reclaim_idx partial index (01.00.02_01), so the planner
    -- proves the index predicate and the scan is confined to the outbox
    -- population instead of the whole table. The positive form needs no
    -- COALESCE anyway: it selects outbox rows, and a NULL reason
    -- makes the predicate NULL-false, an ordinary row this arm must not
    -- touch, correctly left to the main window above.
    --
    -- ORDER BY (occurred_at, id) pins the scan to job_events_reclaim_age_idx,
    -- which is keyed on exactly those columns under this arm's verbatim
    -- partial predicate: the age bound becomes an Index Cond that stops at
    -- the boundary instead of a post-scan Filter over the whole unconsumed
    -- outbox population, which is what makes a drained tick's cost flat in
    -- that population rather than proportional to it. id and occurred_at
    -- are co-monotonic by the visibility-delay rule (constants.py
    -- RECLAIM_EVENT_VISIBILITY_DELAY), so this is the same oldest-first
    -- drain order the id-keyed scan gave. The sibling
    -- job_events_reclaim_idx stays keyed on id alone for the poll's
    -- `id > cursor` tail. The scan cost is bounded by the outbox
    -- population itself, and this arm is what keeps that population
    -- bounded, a self-draining set.
    SELECT id
    FROM "{schema}".job_events
    WHERE kind = 'state_change' AND (detail->>'reason') = 'lock_expired'
      AND occurred_at < statement_timestamp() - $1::interval * {outbox_multiplier}
    ORDER BY occurred_at, id
    LIMIT $2
),
to_delete AS (
    SELECT id FROM expired
    UNION ALL
    SELECT id FROM expired_outbox
),
-- The prune watermark, advanced in the SAME statement that deletes: a
-- watch_reclaims consumer resuming a cursor strictly below the watermark has
-- lost undelivered events to this sweep, and the consumer-side poll turns
-- that state into a fail-visible EventRetentionGapError instead of a silent
-- skip to live (migration 01.00.20_02 derives the contract). GREATEST keeps a
-- concurrent duplicate sweep (rolling deploy, leader-lock name convergence)
-- from moving the bound backwards; the WHERE EXISTS keeps the drained
-- steady-state tick write-free, so the index-bounded plan pins
-- (tests/test_index_audit.py) measure the same statement they measured before
-- this arm existed.
watermark AS (
    INSERT INTO "{schema}".job_events_prune_state (singleton, pruned_through_id, updated_at)
    SELECT true, (SELECT max(id) FROM to_delete), statement_timestamp()
    WHERE EXISTS (SELECT 1 FROM to_delete)
    ON CONFLICT (singleton) DO UPDATE
    SET pruned_through_id = GREATEST(
            job_events_prune_state.pruned_through_id, EXCLUDED.pruned_through_id
        ),
        updated_at = EXCLUDED.updated_at
)
DELETE FROM "{schema}".job_events e
USING to_delete
WHERE e.id = to_delete.id
RETURNING e.id"""

# The retention-policy floor (taskq.backend._retention_floor.retention_policy_floor): on a
# policy-armed hypertable, rows older than the policy's own drop_after
# horizon are dropped by the policy's chunk runs anyway, and re-deleting
# them row by row here pays the chunk-fan-out tax (the scale sweep measures
# the row-level drain running 7.8x plain's drain-total at the 100k scale,
# benchmarks/results/timescale-tradeoffs-sweep.json) for deletions
# that are not ours to make.  The floor is composed by anchored .replace
# (the {name}-fragment mechanism _SWEEP_1_SQL uses, not str.format: the
# rendered statement must stay byte-identical when the floor is None, and
# tests/test_index_audit.py renders this constant with .format(schema=...)
# alone, so an un-substituted format field here would KeyError there).
# The bound is a parameter ($3, a timestamptz), so it is an eligible btree
# Index Cond by the same stable-bound rule the $1 bound follows.
_EVENT_TTL_FLOOR_PRED = " AND occurred_at >= $3::timestamptz"
_EVENT_TTL_MAIN_ARM_ANCHOR = "WHERE occurred_at < statement_timestamp() - $1::interval"
_EVENT_TTL_OUTBOX_ARM_ANCHOR = "AND occurred_at < statement_timestamp() - $1::interval * "
_EVENT_TTL_DELETE_ANCHOR = "WHERE e.id = to_delete.id"
# The write arm's own spelling of the floor conjunct: its DELETE names the
# hypertable "e", so the same bound rides as ``e.occurred_at``.
_EVENT_TTL_DELETE_FLOOR_PRED = " AND e.occurred_at >= $3::timestamptz"


def _render_event_ttl_sql(schema: str, floor: datetime | None) -> str:
    """Render ``_SWEEP_EVENT_TTL_SQL`` with the optional policy floor.

    *floor* is None on vanilla Postgres / policy-less hypertables: the
    rendered statement is byte-identical to the pre-floor constant.  With
    a floor, both read arms and the outer ``DELETE`` gain the
    ``occurred_at >= $3`` conjunct — the outbox arm included, because the
    floor's ownership claim is the policy's, and the policy's chunk drops
    defeat the carve-out below the floor regardless (pinned by
    ``tests/test_timescale_retention_interplay.py``).  The write arm
    repeats the same bound on the same ``$3``: TimescaleDB locks (and
    decompresses) only the chunks a statement's partition-column
    constraints admit, and the ``to_delete`` join constrains nothing, so a
    bare write arm takes ``RowExclusiveLock`` on every policy-owned chunk
    still on disk and collides with the retention worker's chunk drops
    even when no row there is eligible.

    Every anchor is an exact substring of the rendered statement and must
    appear exactly once, so a future edit to the template that silently
    invalidates this composition fails here instead of mis-conjuncting the
    executed SQL.

    Chunk exclusion for the parameterized ``$3`` floor holds only under a
    custom plan: past PostgreSQL's five prepared executions under
    ``plan_cache_mode = auto`` a generic plan can re-expand the DELETE
    across all chunks, so a caller running the floor-composed statement
    pins ``force_custom_plan`` for the batch (see
    :func:`sweep_expired_events`).
    """
    sql = _render_event_ttl_base_sql(schema)
    if floor is None:
        return sql
    outbox_anchor = _EVENT_TTL_OUTBOX_ARM_ANCHOR + str(RECLAIM_OUTBOX_RETENTION_MULTIPLIER)
    for anchor, pred in (
        (_EVENT_TTL_MAIN_ARM_ANCHOR, _EVENT_TTL_FLOOR_PRED),
        (outbox_anchor, _EVENT_TTL_FLOOR_PRED),
        (_EVENT_TTL_DELETE_ANCHOR, _EVENT_TTL_DELETE_FLOOR_PRED),
    ):
        assert sql.count(anchor) == 1, f"event-TTL floor anchor drifted: {anchor!r}"
        sql = sql.replace(anchor, anchor + pred, 1)
    return sql


# Per-sweep batched attempt INSERT templates (schema baked in via .format
# at call time after _IDENT_RE validation).  Kept as constants so the SQL
# surface stays grep-able and free of f-string S608 noise.
#
# Sweep 1's template resolves worker ids through the job_attempts holder-CTE
# idiom (see _sql.py's comment on it: probe workers under FOR KEY SHARE → NULL
# when the row is gone): the reclaim's crash victim can have its workers
# row already deleted by an earlier cleanup_stale_workers tick, and the
# raw last-known holder id would FK-violate here.  The holder CTE probes the
# batch's candidate ids with a single ``id = ANY($4)`` scan, NOT a join against
# ``unnest($4)``: the same worker holds every lock in a fleet-wide crash,
# so its id repeats across the batch, and a join against the repeated
# array element fans each unnested attempt row out into one row per
# occurrence (a PK-violating duplicate burst).  The ANY-scan matches each
# workers row at most once; the LEFT JOIN against it then records a
# present parent's id and a deleted one's NULL (mirroring the column's ON
# DELETE SET NULL).  Sweep 2's template stays plain: its worker_id is NULL
# by construction (the job was never dispatched, so there is no
# lock-holder to reference).
#
# finished_at carries the WITH ORDINALITY microsecond ladder for the same
# reason job_events.occurred_at does in INSERT_EVENTS_DETAIL_BATCH_SQL
# (see _sql.py's comment there): a bare volatile clock_timestamp()
# collapses tens of rows onto one microsecond inside a single statement,
# destroying the per-row distinctness the audit trail pins.  The jsonb
# metadata literal carries doubled braces because the template is
# rendered through str.format.
#
# error_message rides per-row ($6, mapped from the sweep's own
# reclaim_reason literals through _ATTEMPT_MESSAGES below) because the
# two arms fire on different deadlines and an attempt row asserting the
# OTHER arm's deadline is a lie an auditor reconciling job_attempts
# against jobs would trip over: the heartbeat arm selects rows precisely
# because lock_expires_at >= statement_timestamp(), so its attempt rows
# must name the heartbeat deadline, never a lock expiry, the same
# honesty standard the event's separate cause key already carries.  The
# lease arm's text is pinned verbatim by
# tests/test_sweep_expired_locks_bounded.py::test_job_attempts_row_shape.
#
# WHERE a.started_at IS NOT NULL. the batched INSERT records a crashed attempt
# only for a reclaimed row that still carries its claim's dispatch stamp.
# Dispatch stamps started_at at claim time (backend/_dispatch_sql.py) and the
# claim-loss reconcile's refund un-stamps it as it refunds the increment
# (worker/heartbeat.py's _RECONCILE_LOST_CLAIMS_SQL_TEMPLATE: ``started_at =
# NULL`` is the durable "no claim stands on this number" marker), so a NULL
# stamp on a running row is a PRODUCTION shape, not just a direct-SQL orphan:
# it is the row the reconcile just de-charged, left running and locked for this
# sweep to reclaim. Recording a crashed row at that refunded number would
# permanentise an attempt the counter no longer carries - the ledger then holds
# a phantom epoch the next claim re-mints, and the job's lineage closes with
# one more attempt row than the counter (measured: the soak's reconciliation
# red, ``attempt counter 1 vs 2 attempt rows`` - the refund moved the counter,
# the reclaim's INSERT moved the ledger, and the two writers never moved
# together). The event and the re-pend still fire: the reclaim happened and is
# audited; what never happened is the execution a crashed attempt row would
# assert - the exact fabrication the claim-refund path exists to keep out of the
# ledger. A row whose attempt never started owes the ledger nothing.
_RECLAIM_ATTEMPTS_BATCH_SQL = """\
WITH holder AS (
    SELECT id
    FROM "{schema}".workers
    WHERE id = ANY($4::uuid[])
    FOR KEY SHARE
)
INSERT INTO "{schema}".job_attempts
(job_id, attempt, started_at, finished_at, outcome,
 error_class, error_message, error_traceback, duration_ms, worker_id, metadata, due_at)
SELECT a.job_id, a.attempt,
       -- The standing-claim fence above keeps NULL started_at out of this
       -- statement entirely (a refunded row records no attempt row, the
       -- raw stamp can never violate the NOT NULL), so the value here is
       -- always the claim's own dispatch stamp.
       a.started_at,
       clock_timestamp() + (a.ord - 1) * interval '1 microsecond',
       'crashed', '{error_class}',
       a.error_message, NULL,
       a.duration_ms, holder.id, '{{}}'::jsonb,
       -- The claim-time due time, read off the reclaim statement's own
       -- pre-reclaim row (see 01.00.20_04_pre_attempt_due_at.sql): the
       -- re-pend arm has already rescheduled the live row, so the
       -- statement's RETURNING is the only place the value survives.
       a.due_at
FROM unnest($1::uuid[], $2::smallint[], $3::timestamptz[], $4::uuid[], $5::int[], $6::text[], $7::timestamptz[])
    WITH ORDINALITY AS a(job_id, attempt, started_at, worker_id, duration_ms, error_message, due_at, ord)
LEFT JOIN holder ON holder.id = a.worker_id
-- The standing-claim fence: a reclaimed row whose started_at the
-- reconcile's refund un-stamped carries NO standing claim, so it
-- records no crashed attempt row. See the comment block above.
WHERE a.started_at IS NOT NULL
-- Same rule as sweep 2's deadline insert below: an attempt number
-- can already have its row (a claim-clamped repeat at the smallint
-- ceiling; a spent attempt left behind by a re-pend), and the truthful
-- first record yields to nothing, the synthetic crash row must skip
-- rather than roll back every sibling swept in the same statement.
ON CONFLICT (job_id, attempt) DO NOTHING"""

# The two paths that reclaim a running row from a dead or partitioned
# holder - sweep 1's lease/heartbeat arms here and isolate_self in
# worker/heartbeat.py - write the same crashed attempt batch and differ only
# in the error_class naming who declared the holder gone. The class is the
# ``{error_class}`` fragment for that reason: each caller binds its own
# spelling, so the batch's shape (the holder probe, the standing-claim
# fence, the ON CONFLICT guard, the ordinal ladder) exists once.
_SWEEP_1_ATTEMPTS_BATCH_SQL = _RECLAIM_ATTEMPTS_BATCH_SQL.replace(
    "{error_class}", ERROR_CLASS_WORKER_CRASHED
)

# The attempt insert's message is the same shared constant substituted
# by name.
_SWEEP_2_ATTEMPTS_BATCH_SQL = """\
INSERT INTO "{schema}".job_attempts
(job_id, attempt, started_at, finished_at, outcome, error_class, error_message,
 error_traceback, duration_ms, worker_id, metadata, due_at)
SELECT a.job_id, a.attempt,
       COALESCE(a.started_at, clock_timestamp() + (a.ord - 1) * interval '1 microsecond'),
       clock_timestamp() + (a.ord - 1) * interval '1 microsecond',
       'failed', '{deadline_exceeded_class}', '{deadline_message}',
       NULL, a.duration_ms, NULL, '{{}}'::jsonb,
       -- The row's due time: a never-dispatched pending/scheduled row's
       -- own scheduled_at IS the due time this synthetic (deadline
       -- lapsed, never claimed) attempt record waited against. The sweep's
       -- RETURNING supplies it from OLD.scheduled_at
       -- (see 01.00.20_04_pre_attempt_due_at.sql).
       a.due_at
FROM unnest($1::uuid[], $2::smallint[], $3::timestamptz[], $4::int[], $5::timestamptz[])
    WITH ORDINALITY AS a(job_id, attempt, started_at, duration_ms, due_at, ord)
-- A pending/scheduled row can legitimately sit at an attempt number that
-- already ran: the transient-retry arm, a crash reclaim, and an operator
-- retry all leave the spent attempt's row behind and keep the counter
-- where it is. Dispatch excludes rows past schedule_to_close, so that
-- counter can never climb again and this sweep is the only thing that can
-- resolve the job. The existing row is the truthful record of what the
-- actor actually did; the deadline lapsing afterwards is not a second
-- execution, so the synthetic row yields to it rather than colliding and
-- rolling back every sibling swept in the same statement.
ON CONFLICT (job_id, attempt) DO NOTHING""".replace(
    "{deadline_exceeded_class}", ERROR_CLASS_DEADLINE_EXCEEDED
).replace("{deadline_message}", DEADLINE_EXCEEDED_MESSAGE)


class _ReclaimedRow(NamedTuple):
    """One row transitioned by sweep 1, carried out for post-commit logging."""

    job_id: JobId
    attempt: int
    new_status: str
    reclaim_reason: str
    """Which eligibility arm reclaimed the row ('lock_expired' or
    'heartbeat_timeout'), the deadline that fired, logged as the
    state-change cause."""


class _DeadlineRow(NamedTuple):
    """One row transitioned by sweep 2, carried out for post-commit logging."""

    job_id: JobId
    from_state: str
    actor: str


class _PromotedRow(NamedTuple):
    """One row transitioned by sweep 3, carried out for post-commit logging."""

    job_id: JobId
    from_state: str


class SweepBatchSizer:
    """Two-tier batch size for one sweep, latching to the reduced tier.

    ``effective_size()`` answers the default tier until the breaker
    latches, then ``max(1, default_size // divisor)`` for the rest of the
    object's lifetime.  ``on_timeout()`` counts a failure and latches once
    ``failure_threshold`` consecutive failures land inside a rolling
    ``window_secs``; ``on_success()`` resets the consecutive-failure count
    but never unlatches.

    Why the latch is one-way: a database that needed smaller bites once
    will need them again, and the control signal (a cancelled sweep
    batch) is contaminated by transient hiccups, a timeout caused by a
    brief lock pile-up or a checkpoint says nothing about whether the
    next full-size batch will fit.  Erring toward staying degraded
    trades a little throughput for stability: each oscillation back to
    the full tier is a trial that can roll back a transaction holding
    row locks, and flapping between tiers under sustained pressure would
    make batch duration bimodal and unpredictable.  The reduced tier is
    a ceiling, not a floor, the sweep still drains, in smaller
    committed batches.

    Deliberately not a dataclass: equality on a mutable breaker would
    compare two sizers with different latch states as equal, which is
    exactly the state that matters.

    ``now`` is injectable so tests can drive the rolling window
    deterministically; it defaults to ``time.monotonic`` because the
    window compares orderings on a single clock, never wall time.
    """

    def __init__(
        self,
        default_size: int,
        divisor: int,
        failure_threshold: int,
        window_secs: float,
        *,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        # Degenerate knobs are configuration bugs, not batch-time events:
        # default_size < 1 puts LIMIT 0 (a legal, rowless query) into every
        # unlatched call; divisor < 2 never reduces, 1 makes the latched
        # tier equal the normal tier, so the breaker engages silently
        # without ever degrading, and 0 or below divides by zero or
        # inflates; failure_threshold < 1 latches on accounting alone;
        # window_secs <= 0 expires every failure instantly, making the
        # latch unreachable.  All four fail here, at the constructor
        # boundary, instead of inside a sweep loop.
        if default_size < 1:
            raise ValueError(f"default_size must be >= 1, got {default_size}")
        if divisor < 2:
            raise ValueError(f"divisor must be >= 2, got {divisor}")
        if failure_threshold < 1:
            raise ValueError(f"failure_threshold must be >= 1, got {failure_threshold}")
        if window_secs <= 0:
            raise ValueError(f"window_secs must be > 0, got {window_secs}")
        self.default_size = default_size
        self.divisor = divisor
        self.failure_threshold = failure_threshold
        self.window_secs = window_secs
        self.now = now
        self._latched: bool = False
        self._recent_failures: list[float] = []

    def effective_size(self) -> int:
        """The batch size a sweep call uses right now."""
        if self._latched:
            return max(1, self.default_size // self.divisor)
        return self.default_size

    def on_success(self) -> None:
        """Reset the consecutive-failure count; never unlatch."""
        self._recent_failures.clear()

    def on_timeout(self) -> None:
        """Count one aborted batch, latching at the failure threshold."""
        now = self.now()
        self._recent_failures = [
            stamp for stamp in self._recent_failures if now - stamp <= self.window_secs
        ]
        self._recent_failures.append(now)
        if len(self._recent_failures) >= self.failure_threshold:
            self._latched = True


@contextmanager
def _batch_failure_arms(
    sweep_name: str,
    sizer: SweepBatchSizer | None,
    *,
    count_unexpected: bool,
    ignored_errors: tuple[type[Exception], ...] = (),
) -> Generator[None]:
    """The batch-failure accounting arms every bounded-batch runner shares.

    A deadline-family abort (the server-side ``statement_timeout``
    arriving as ``QueryCanceledError``, SQLSTATE 57014, a client-side
    ``command_timeout`` arriving as ``TimeoutError``, or the cumulative
    batch ``transaction_timeout`` arriving as the FATAL 25P04 socket
    death, see :func:`taskq.backend._txn_gucs.is_transaction_timeout`)
    counts against *sizer* and re-raises.

    The not-deadline arm is the one DELIBERATE divergence between the
    two runner shapes, carried by *count_unexpected*: the prune family
    counts every aborted batch - the reduced tier is the safety net for
    the next unknown failure mode, so an archive UniqueViolation-class
    error must latch the breaker too instead of leaving every retry at
    the full-size batch - and lands the failure on
    ``record_sweep_unexpected_error``, the metric plane the deadline
    family's ``sweep_timeouts`` counter leaves silent (the loops record
    the deadline family there; counting it here too would double-count
    one failure).  The backend sweeps propagate a non-deadline error
    uncounted: their breaker's control signal is a cancelled batch (the
    database refusing a full-size bite), and an ordinary error belongs
    to the caller's retry policy - latching on it would degrade batch
    sizes for reasons that have nothing to do with batch duration
    (pinned by
    ``tests/test_rt_sweeps_breaker.py::test_non_timeout_errors_do_not_count_toward_the_breaker``).

    CancelledError is not counted by either arm: it is a BaseException
    on this project's Python floor (>= 3.12), so it never enters the
    not-deadline arm at all, which is the correct accounting either way
    - a shutdown cancellation is not a sweep failure.  The same holds
    for KeyboardInterrupt and SystemExit: they bypass both arms and the
    callers' except Exception handlers alike, and propagate to the
    shutdown chain with the transaction rolled back.

    *ignored_errors* names exception types the caller handles as expected
    control flow (the archive compatibility retry path's missing relation
    or column errors).  Those propagate untouched without feeding the
    breaker or the unexpected-error counter; every other error keeps the
    policy above.
    """
    try:
        yield
    except Exception as exc:
        if ignored_errors and isinstance(exc, ignored_errors):
            raise
        deadline = isinstance(exc, _advisory.DEADLINE_ERRORS) or is_transaction_timeout(exc)
        if deadline or count_unexpected:
            if sizer is not None:
                sizer.on_timeout()
            if not deadline:
                record_sweep_unexpected_error(sweep_name)
        raise


async def _run_bounded_batch[T](
    conn: ConnLike,
    work: Callable[[], Awaitable[T]],
    *,
    statement_timeout_ms: int,
    statement_count: int,
    sweep_name: str,
    sizer: SweepBatchSizer | None,
    force_custom_plan: bool = False,
    ignored_errors: tuple[type[Exception], ...] = (),
    isolation: BatchIsolation | None = None,
) -> T:
    """Run one bounded batch's statements inside the shared batch
    machinery: one short transaction whose ``statement_timeout`` and
    cumulative ``transaction_timeout`` are armed for it
    (:func:`taskq.backend._txn_gucs.bounded_batch_gucs`, which also owns
    the capture/restore discipline), and the shared failure arms
    (:func:`_batch_failure_arms`, the prune family's count-everything
    policy).  *work* is the batch's inner fetch/write sequence - one
    statement or several, the batch commits or not as a unit either way;
    *statement_count* is how many statements that is, which is what sizes
    the cumulative bound.  *force_custom_plan* passes through to
    ``bounded_batch_gucs`` to pin ``SET LOCAL plan_cache_mode =
    'force_custom_plan'`` for the batch when parameterized partition
    pruning requires a custom plan past the fifth prepared execution.
    *isolation* passes through to ``bounded_batch_gucs`` and applies only
    when this batch owns its transaction; a nested savepoint keeps the
    caller transaction's isolation. Every aborted batch counts against
    *sizer* when given, and re-raises; the caller's failure path retries
    later at the latched reduced tier, and every batch this call already
    committed stays committed, a stopped drain is a pause, not a rollback.

    This is the one body of the epilogue the prune family and the
    backend sweeps used to state three times (the two
    ``worker/_leader_shared.py`` prune runners and the sizer-accounting
    half of ``PostgresBackend._run_bounded_sweep``); the timeout restore
    order, the error recording, and the savepoint shape cannot drift
    between them again.
    """
    # The failure arms cover the whole batch, not just its body: the
    # cumulative timer can fire during GUC restore or COMMIT, and those aborts
    # must reach the same breaker and deadline classification.
    with _batch_failure_arms(
        sweep_name, sizer, count_unexpected=True, ignored_errors=ignored_errors
    ):
        async with bounded_batch_gucs(
            conn,
            statement_timeout_ms=statement_timeout_ms,
            statement_count=statement_count,
            force_custom_plan=force_custom_plan,
            isolation=isolation,
        ):
            result = await work()
    if sizer is not None:
        sizer.on_success()
    return result


async def sweep_expired_locks(
    conn: ConnLike,
    cancel_grace: timedelta,
    cleanup_grace: timedelta,
    *,
    schema: str,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    max_retry_backoff: timedelta = DEFAULT_MAX_RETRY_BACKOFF,
    claim_lease: timedelta = DEFAULT_CLAIM_LEASE,
) -> int:
    """Sweep 1: reclaim running jobs whose holder broke its liveness
    promise, one bounded batch per eligibility arm per call.

    Two disjoint arms (see ``_SWEEP_1_SQL``'s comment block): a row whose
    ``lock_expires_at`` has passed (the per-worker global lease), and a
    row whose holder has been silent past its per-job
    ``heartbeat_timeout`` while the lease is still valid (the per-job
    promise, the shorter of the two deadlines governs). One call
    transitions at most ``2 x batch_size`` rows (each arm's snap carries
    its own LIMIT) and grants a further ``2 x batch_size`` caller-held
    pages their deferral lease in one short transaction (server-side
    ``statement_timeout`` included); repeated calls drain the eligible
    backlog a batch at a time.  For each reclaimed job:

    - If a cancel request was in-flight (``cancel_phase != 0``) on a
      vanilla row: transition to ``'cancelled``: the caller's explicit
      request is the honest terminal label, whatever the retry budget;
      the row keeps its cancel columns as the audit trail of the honoured
      request. A cancel-flagged WORKFLOW_NODE_ROW_SQL match is NOT this
      sweep's: it is a workflow node, whose terminal is the workflow
      engine's (see ``_SWEEP_1_SQL``'s hand-off note), and the workflow
      estate's cancelled-claim arm settles it.
    - Else, if attempts remain and retry is allowed: transition to
      ``'pending'`` with ``scheduled_at = clock_timestamp() + <delay>``,
      the delay derived from the row's own stamped retry curve (see
      ``_RECLAIM_DELAY_SQL``) and clamped at the lesser of the row's cap
      and *max_retry_backoff*, the operator's global ceiling, the same
      effective cap the failure path's ``compute_backoff`` applies.
    - Otherwise: transition to ``'crashed'``.

    One shape is NOT reclaimed by either deadline arm: a running row
    carrying the caller-owned emit's mark (``wf_caller_emit_hold``). A
    caller's transaction holds that row's write lock until it commits, so
    the holder's heartbeat cannot renew it and its lease freezes at the
    emit instant; a caller that keeps working past the lease therefore
    commits a durable page beside a lapsed lease. The row is granted one
    ordinary lease (``claim_lease``, the same two stamps a heartbeat
    makes) and loses the mark instead of being re-pended -- the holder's
    next renewal keeps it alive, and a holder that never renews sees it
    reclaimed one lease later. The grant is its own bounded statement
    (:data:`_SWEEP_1_DEFERRAL_SQL`), so marked rows never occupy the
    reclaim arms' window: a wave of them cannot report zero reclaimed
    while a reclaimable backlog waits behind it.

    Both terminal branches set ``finished_at = clock_timestamp()``; the
    re-pend branch leaves it NULL. The cancel columns are reset only on
    the branches whose rows read ``cancel_phase = 0`` by construction
    (re-pend and crashed), a no-op kept as defence-in-depth, and are
    preserved on the cancel branch; see the ``_SWEEP_1_SQL`` comment for
    the operator-intent-first ordering and why no re-pended row can
    carry cancel columns.

    All branches write a ``job_attempts`` row (outcome ``'crashed'``,
    error_class ``'WorkerCrashed'``, that IS what happened to the
    attempt, with an ``error_message`` naming the deadline that fired:
    the lease arm's rows say the lock expired, the heartbeat arm's say
    the heartbeat timeout passed, so an auditor reconciling
    ``job_attempts`` against ``jobs`` never reads a heartbeat reclaim
    asserting a lock expiry the sweep's own selection disproved) and a
    ``job_events`` row (kind ``'state_change'``, reason
    ``'lock_expired'``, the crash-reclaim outbox channel both arms
    ride, so ``poll_reclaim_events`` consumers and the retention
    carve-out see heartbeat reclaims exactly like lease reclaims, with
    a ``cause`` key naming which deadline fired); both writes are
    batched into one statement each
    over the batch's rows.

    The attempt row is fenced on the STANDING CLAIM: a reclaimed running
    row whose ``started_at`` is NULL carries no claim - the claim-loss
    reconcile's refund (worker/heartbeat.py) un-stamps started_at as it
    refunds the increment, leaving the row running and locked for this
    sweep to reclaim without its charge - and records no attempt row. A
    crashed row at that refunded number would permanentise an epoch the
    counter no longer carries; the next claim re-mints the number and
    the ledger closes the job's lineage with one more attempt row than
    the counter (measured: the soak's reconciliation red, ``attempt
    counter 1 vs 2 attempt rows``). The ``job_events`` reclaim record
    still lands either way: the reclaim happened and is audited; the
    execution a crashed row would assert never did. The fence also keeps
    the never-dispatched direct-SQL orphan (a running row no TaskQ path
    writes) from fabricating a started stamp it never had.

    PG uses server-side ``statement_timestamp()`` for the WHERE range
    bound (STABLE, so the partial index serves it as an Index Cond ,
    see the module docstring) and ``clock_timestamp()`` for finished-at
    timestamps (not ``now()``, which is transaction-start time, see
    the module docstring's note on why a long-held sweep transaction
    must not mix the two for timestamps that need to agree with each
    other or with ``job_events.occurred_at``); this function takes no
    ``now`` argument.

    The RETURNING reads ``locked_by_worker`` and the claim-time
    ``scheduled_at`` off the write's own ``OLD`` row, before the same
    statement clears the holder and (on the re-pend arm) reschedules, so
    the ``job_attempts`` row carries both correctly and post-EPQ. The
    reader keeps the raw last-known holder id; the attempt INSERT resolves
    it through a ``FOR KEY SHARE`` holder CTE (see ``_sql.py``'s job_attempts
    holder-CTE comment), so when the crashed worker's row was already
    removed by an earlier ``cleanup_stale_workers`` tick (possible
    whenever the stale-worker window, ``heartbeat_interval *
    (max_heartbeat_failures + 3)``, is shorter than the lease) the attempt
    records a ``NULL`` worker_id, mirroring the column's ``ON DELETE SET
    NULL`` semantics, instead of FK-violating on the dangling id, while
    the job_events detail still carries the last-known holder for audit.

    The RETURNING also carries ``j.actor`` and the post-update
    ``j.status``; from those this function aggregates the
    ``taskq.jobs.reclaimed{actor, disposition}`` counter (disposition via
    :func:`_reclaim_disposition` over :data:`_RECLAIM_DISPOSITIONS`:
    ``repended`` / ``crashed`` / ``cancelled``, and the explicit
    ``unknown`` for a status no current CASE branch writes: a total
    lookup, so map/code drift counts on the dashboard instead of rolling
    the batch back; see the helper's docstring) and records it once per
    (actor, disposition) pair after the transaction: the per-actor
    crash split the generic
    ``taskq.maintenance_leader.sweep_rows{sweep_name}`` total cannot
    express. The in-memory twin emits the identical counter so the two
    backends' label sets cannot drift.

    One ``pg_notify`` is fired per sweep call that reclaims at least one
    row (not one per row) so that fleet-wide consumers using
    ``watch_reclaims`` get a low-latency wakeup on both branches.

    .. note:: The wake channel is **not** exclusively a dispatch signal:
       it fires for "new dispatchable work"
       (enqueue, scheduled-to-pending promotion) *and* for
       "something changed on job_events."  Every crash-reclaim therefore
       wakes every subscriber, including pure-dispatch workers with no
       interest in reclaim events.  Crashes are rare so the cost is low.

    Returns the count of rows reclaimed by this call.
    """
    require_schema(schema)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if claim_lease <= timedelta(0):
        raise ValueError(
            f"claim_lease must be a positive duration; got {claim_lease!r}. "
            "A non-positive deferral would spend the caller-page hold mark "
            "while leaving the row immediately reclaimable."
        )

    sql = _render_sweep_sql(_SWEEP_1_SQL, schema)
    deferral_sql = _render_sweep_sql(_SWEEP_1_DEFERRAL_SQL, schema)
    attempt_sql = _render_sweep_sql(_SWEEP_1_ATTEMPTS_BATCH_SQL, schema)
    event_sql = _render_sweep_sql(INSERT_EVENTS_DETAIL_BATCH_SQL, schema)

    reclaimed: list[_ReclaimedRow] = []
    # (actor, disposition) -> rows this call reclaimed, for the
    # taskq.jobs.reclaimed counter. Aggregated on the row loop and emitted
    # after the transaction: the same shape sweep_deadline_exceeded uses
    # for its per-actor counter: per-row metric calls on the DB-hold path
    # are what the batching exists to remove.
    reclaim_counts: Counter[tuple[str, str]] = Counter()

    # The reclaim fetch + the deferral grant + the attempts INSERT + the
    # events INSERT + the wake notify: the batch's five statements size its
    # cumulative transaction_timeout.
    async with bounded_batch_gucs(
        conn, statement_timeout_ms=statement_timeout_ms, statement_count=5
    ):
        rows = await conn.fetch(
            sql,
            cancel_grace,
            cleanup_grace,
            batch_size,
            max_retry_backoff.total_seconds(),
        )

        # THE CALLER-HELD PAGE'S OWN WINDOW: a grant writes no attempt and no
        # event, and the wake notify belongs to a real reclaim. It is its own
        # bounded statement so a wave of marked rows can never fill the
        # reclaim's LIMIT window and report zero over a reclaimable backlog.
        deferred_rows = await conn.fetch(deferral_sql, batch_size, claim_lease.total_seconds())
        deferred_counts: Counter[str] = Counter(str(row["actor"]) for row in deferred_rows)

        if rows:
            job_ids: list[JobId] = []
            attempts: list[int] = []
            started_ats: list[datetime | None] = []
            worker_ids: list[UUID | None] = []
            duration_mss: list[int | None] = []
            error_messages: list[str] = []
            details: list[str | None] = []
            # The claim-time due time of each reclaimed row's attempt,
            # read from the reclaim UPDATE's OLD row (see _SWEEP_1_SQL).
            due_ats: list[datetime | None] = []

            for rec in rows:
                job_id: JobId = JobId(rec["id"])
                new_status: str = rec["status"]
                attempt: int = rec["attempt"]
                started_at: datetime | None = rec["started_at"]
                actor_name: str = rec["actor"]
                original_worker: UUID | None = rec["locked_by_worker"]
                reclaim_reason: str = rec["reclaim_reason"]
                # The disposition label derives from the one branch
                # arbiter, the status this statement just wrote, so the
                # counter's split can never disagree with the row's own
                # disposition (see _RECLAIM_DISPOSITIONS). Total lookup:
                # an unmapped status counts as the explicit "unknown"
                # disposition instead of raising mid-transaction: the
                # batch is the fleet's crash-recovery path (see
                # _reclaim_disposition for the kill-streak chain a bare
                # [] here would re-arm).
                reclaim_counts[(actor_name, _reclaim_disposition(new_status))] += 1

                # started_at is database-written and the attempt row's
                # finished_at is stamped clock_timestamp(); the elapsed span
                # between them must be measured in that same domain, so "now"
                # comes back on the sweep's own RETURNING rather than from this
                # process's clock, which would skew (or negate) the stored
                # duration_ms.
                duration_ms = compute_duration_ms(started_at, rec["now_ts"])

                # Both arms ride the crash-reclaim outbox channel
                # (reason='lock_expired', the slice poll_reclaim_events
                # tails and the retention carve-out keeps); cause names
                # which deadline fired. See _SWEEP_1_SQL's comment block.
                detail: dict[str, object] = {
                    "from_state": "running",
                    "to_state": new_status,
                    "reason": "lock_expired",
                    "cause": reclaim_reason,
                }
                if original_worker is not None:
                    detail["worker_id"] = str(original_worker)

                job_ids.append(job_id)
                attempts.append(attempt)
                started_ats.append(started_at)
                worker_ids.append(original_worker)
                duration_mss.append(duration_ms)
                # The attempt row names the deadline that fired, not the
                # sibling arm's, see _SWEEP_1_ATTEMPTS_BATCH_SQL's comment.
                error_messages.append(_ATTEMPT_MESSAGES[reclaim_reason])
                details.append(jsonb_param(detail))
                due_ats.append(rec["due_at"])
                reclaimed.append(_ReclaimedRow(job_id, attempt, new_status, reclaim_reason))

            await conn.execute(
                attempt_sql,
                job_ids,
                attempts,
                started_ats,
                worker_ids,
                duration_mss,
                error_messages,
                due_ats,
            )
            await conn.execute(event_sql, job_ids, details, "state_change")
            await conn.execute(
                WAKE_NOTIFY_SQL,
                wake_channel(schema),
            )

    for row in reclaimed:
        log_state_change(
            logger,
            from_state="running",
            to_state=row.new_status,
            job_id=str(row.job_id),
            attempt=row.attempt,
            reason="lock_expired",
            cause=row.reclaim_reason,
        )
    # Aggregated per (actor, disposition) after the transaction: the
    # same placement and rationale as sweep_deadline_exceeded's per-actor
    # emission. The generic taskq.maintenance_leader.sweep_rows counter
    # the leader loop records is deliberately left untouched: it stays
    # the total per sweep_name, and this counter carries the per-actor
    # crash split beside it, so dashboards keyed on the existing series
    # keep reading the same totals.
    for (actor_name, disposition), count in reclaim_counts.items():
        record_reclaimed_jobs(actor=actor_name, disposition=disposition, count=count)
    if reclaimed:
        logger.error(
            "recovery_reclaim",
            kind="recovery_reclaim",
            count=len(reclaimed),
            schema=schema,
        )
    # The deferral is its own signal: the row was NOT reclaimed, it was handed
    # one lease because the caller page that held it has since committed and
    # left an expired, unrenewed lease behind (a still-open caller transaction
    # is stepped over by the candidate lock, so its mark is invisible here).
    # Counting it beside the reclaims (or not at all) hid a fleet slowly
    # accumulating pages it cannot renew. It also writes no wake notify:
    # nothing became dispatchable.
    for actor_name, deferred in deferred_counts.items():
        record_caller_page_deferrals(actor=actor_name, count=deferred)
    if deferred_counts:
        logger.info(
            "recovery_reclaim_deferred",
            kind="recovery_reclaim_deferred",
            count=sum(deferred_counts.values()),
            schema=schema,
        )

    return len(reclaimed)


async def sweep_deadline_exceeded(
    conn: ConnLike,
    *,
    schema: str,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> int:
    """Sweep 2: fail overdue ``schedule_to_close`` jobs, one bounded batch per call.

    One call transitions at most ``batch_size`` rows in one short
    transaction (server-side ``statement_timeout`` included); repeated
    calls drain the eligible backlog a batch at a time.

    Transitions to ``'failed'`` with ``error_class = 'DeadlineExceeded'``.
    Writes one ``job_attempts`` row and one ``job_events`` row per swept
    job, batched into one statement each, in the same transaction as
    the parent UPDATE.

    ``started_at`` for never-dispatched jobs is NULL; the attempt INSERT
    uses ``COALESCE(started_at, clock_timestamp())`` to satisfy the
    ``job_attempts.started_at not NULL`` constraint.

    PG uses server-side ``statement_timestamp()`` for the deadline range
    bound (STABLE, so the partial index serves it as an Index Cond ,
    see the module docstring) and ``clock_timestamp()`` for the
    finished-at timestamp (not ``now()``, which is fixed at transaction
    start, see the module docstring); this function takes no ``now``
    argument.

    Returns the count of rows swept by this call.
    """
    require_schema(schema)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)

    sql = _render_sweep_sql(_SWEEP_2_SQL, schema)
    attempt_sql = _render_sweep_sql(_SWEEP_2_ATTEMPTS_BATCH_SQL, schema)
    event_sql = _render_sweep_sql(INSERT_EVENTS_DETAIL_BATCH_SQL, schema)

    swept: list[_DeadlineRow] = []
    actor_counts: Counter[str] = Counter()

    # Fetch + the attempts INSERT + the events INSERT size the batch's
    # cumulative transaction_timeout.
    async with bounded_batch_gucs(
        conn, statement_timeout_ms=statement_timeout_ms, statement_count=3
    ):
        rows = await conn.fetch(sql, batch_size)

        if rows:
            job_ids: list[JobId] = []
            attempts: list[int] = []
            started_ats: list[datetime | None] = []
            duration_mss: list[int | None] = []
            details: list[str | None] = []
            # The row's due time, read from the deadline UPDATE's OLD row
            # (see _SWEEP_2_SQL).
            due_ats: list[datetime | None] = []

            for rec in rows:
                job_id: JobId = JobId(rec["id"])
                prev_status: str = rec["prev_status"]
                attempt: int = rec["attempt"]
                started_at: datetime | None = rec["started_at"]
                actor: str = rec["actor"]

                # started_at is database-written and the attempt row's
                # finished_at is stamped clock_timestamp(); the elapsed span
                # between them must be measured in that same domain, so "now"
                # comes back on the sweep's own RETURNING rather than from this
                # process's clock, which would skew (or negate) the stored
                # duration_ms.
                duration_ms = compute_duration_ms(started_at, rec["now_ts"])

                detail: dict[str, object] = {
                    "from_state": prev_status,
                    "to_state": "failed",
                    "error_class": ERROR_CLASS_DEADLINE_EXCEEDED,
                }

                job_ids.append(job_id)
                attempts.append(attempt)
                started_ats.append(started_at)
                duration_mss.append(duration_ms)
                details.append(jsonb_param(detail))
                due_ats.append(rec["due_at"])
                swept.append(_DeadlineRow(job_id, prev_status, actor))
                actor_counts[actor] += 1

            await conn.execute(attempt_sql, job_ids, attempts, started_ats, duration_mss, due_ats)
            await conn.execute(event_sql, job_ids, details, "state_change")

    for row in swept:
        log_state_change(
            logger,
            from_state=row.from_state,
            to_state="failed",
            job_id=str(row.job_id),
            error_class=ERROR_CLASS_DEADLINE_EXCEEDED,
        )
    # Aggregated per actor after the transaction: the metric emission is
    # per-row work, and per-row work on the DB-hold path is what the
    # batching exists to remove.
    for actor, count in actor_counts.items():
        record_deadline_exceeded_swept(actor=actor, count=count)
    if swept:
        logger.debug(
            "sweep_deadline_exceeded",
            kind="sweep_deadline_exceeded",
            count=len(swept),
            schema=schema,
        )

    return len(rows)


async def sweep_scheduled_to_pending(
    conn: ConnLike,
    *,
    schema: str,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> int:
    """Sweep 3: promote due scheduled jobs, one bounded batch per call.

    One call transitions at most ``batch_size`` rows with
    ``status='scheduled'`` and ``scheduled_at <= statement_timestamp()``
    (the STABLE bound the partial index serves as an index condition) to
    ``status='pending'``, in one short transaction (server-side
    ``statement_timeout`` included); repeated calls drain the eligible
    backlog a batch at a time.

    A promotion writes no ``job_events`` row. scheduled→pending is the
    scheduler's bookkeeping, not an outcome transition, and it is one of
    the two acts every admission-denial cycle repeats (claim + promote):
    under the 429 denial contract a denied job cycles until capacity
    frees or its deadline expires, so a row per promotion is precisely
    the unbounded-growth vector the aggregated denial counters on the job
    row replaced. The transitions of record are the terminal writes and
    the sweep/cancel audit entries; the promotion itself writes no row,
    so the table cannot grow per promotion. The sweep's own observability is the
    per-call count log below and the per-row ``state_change`` log lines
    (logs, not durable rows).

    PG uses server-side ``statement_timestamp()`` for the due range bound
    (STABLE, so ``jobs_scheduled_wake_idx`` serves it as an Index Cond ,
    see the module docstring; this snap runs every second on the leader)
    and ``clock_timestamp()`` for written timestamps (not ``now()``,
    which is fixed at transaction start, see the module docstring);
    this function takes no ``now`` argument.

    The wake is queue-scoped: the promoted rows' distinct dispatch-routing
    queues are the notify payloads, so only workers serving one of them wake
    (the empty payload would wake the whole fleet for work it cannot claim).
    A durable override wins first, then a re-pended row follows its actor's
    current assignment, then the retained original queue label, exactly as
    the dispatch candidates do.

    Returns the count of rows promoted by this call.
    """
    require_schema(schema)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)

    sql = _render_sweep_sql(_SWEEP_3_SQL, schema)

    promoted: list[_PromotedRow] = []
    promoted_queues: set[str] = set()

    # The fetch and the wake notify size the batch's cumulative
    # transaction_timeout.
    async with bounded_batch_gucs(
        conn, statement_timeout_ms=statement_timeout_ms, statement_count=2
    ):
        rows = await conn.fetch(sql, batch_size)

        if rows:
            for rec in rows:
                promoted.append(_PromotedRow(JobId(rec["id"]), rec["prev_status"]))
                promoted_queues.add(rec["queue"])

            await conn.execute(
                WAKE_NOTIFY_QUEUES_SQL,
                wake_channel(schema),
                sorted(promoted_queues),
            )

    for row in promoted:
        log_state_change(
            logger,
            from_state=row.from_state,
            to_state="pending",
            job_id=str(row.job_id),
        )
    if promoted:
        logger.debug(
            "sweep_scheduled_to_pending",
            kind="sweep_scheduled_to_pending",
            count=len(promoted),
            schema=schema,
        )

    return len(rows)


async def _run_single_statement_sweep(
    conn: ConnLike,
    *,
    schema: str,
    sql_template: str,
    name: str,
    batch_size: int,
    count_from_result_row: bool = False,
) -> int:
    """Shared body of the single-statement sweeps: validate the schema
    identifier and the batch size, render the statement (the cached
    ``_render_sweep_sql`` path), run it bound to ``batch_size``, parse the
    rowcount, and emit the sweep's debug log when the statement did work.
    ``name`` is both the log event and its ``kind`` field, the convention
    both callers pin.

    ``count_from_result_row`` runs the statement through ``fetchval`` and
    reads the integer it returns instead of the command tag: a sweep whose
    batch is split across a DELETE and an UPDATE (the leaked-slot reclaim,
    which deletes drained rows and frees the rest) has no single tag that
    reports the whole batch.
    """
    require_schema(schema)
    validate_positive("batch_size", batch_size)

    sql = _render_sweep_sql(sql_template, schema)
    if count_from_result_row:
        count = int(await conn.fetchval(sql, batch_size) or 0)
    else:
        count = parse_rowcount(await conn.execute(sql, batch_size))
    if count > 0:
        logger.debug(
            name,
            kind=name,
            count=count,
            schema=schema,
        )
    return count


async def sweep_leaked_reservation_slots(
    conn: ConnLike,
    *,
    schema: str,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
) -> int:
    """Sweep 4: release reservation slots whose lease has expired, one
    bounded batch per call.

    One call frees at most ``batch_size`` slots whose holder died, deleting
    the ones a shrunken cap no longer covers and returning the rest to the
    cap; repeated calls drain the eligible backlog a committed batch at a
    time. No ``job_attempts`` or ``job_events`` writes ,
    reservation slots are not job-state transitions, so the
    trailing-watermark visibility margin does not bind the batch size;
    the bound exists because the write set scales with the expired-lease
    population, and one constant-size statement per call keeps each
    tick's cost independent of that backlog.

    A ``draining`` row is never made acquirable by expiry: its holder is
    gone and the cap has already dropped below it, so the row leaves the
    table instead of being freed (see ``_SWEEP_4_SQL``).

    PG uses server-side ``statement_timestamp()`` for the lease range
    bound (STABLE, so ``reservation_slots_lease_expires_idx`` serves it
    as an Index Cond, see the module docstring's two-clock split; a
    ``clock_timestamp()`` bound would degrade the window to a post-scan
    Filter over the whole held-slot population); this function takes no
    ``now`` argument.

    Returns the count of slots acted on (freed plus deleted).
    """
    return await _run_single_statement_sweep(
        conn,
        schema=schema,
        sql_template=_SWEEP_4_SQL,
        name="sweep_leaked_reservation_slots",
        batch_size=batch_size,
        count_from_result_row=True,
    )


async def sweep_expired_results(
    conn: ConnLike,
    *,
    schema: str,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    workflows_enabled: bool = True,
) -> int:
    """Expire result rows whose ``result_expires_at`` has passed, one
    bounded batch per call.

    One call nulls ``result``, ``result_size_bytes`` and
    ``result_expires_at`` on at most ``batch_size`` rows in one short
    transaction; repeated calls drain the eligible backlog a batch at a
    time. The statement writes no ``job_events`` rows, so the
    trailing-watermark visibility margin does not bind it, the bound
    exists because the write set scales with the stored result bytes: a
    backlog of expired results (every result in the fleet expiring at
    once after a retention change) is a single transaction whose
    duration, lock-hold, and WAL volume grow with that backlog, and the
    window caps each of them per call.

    When ``workflows_enabled=False`` the unguarded base statement runs
    directly (the ``wf_edge`` join-wait hold is skipped, which is exact
    only on a deployment that genuinely runs no workflows): the catalog
    probe first checks whether ``wf_edge`` actually exists in *schema* -
    it does on every fully-migrated schema - and warns once per process
    (:data:`_expiry_workflow_hold_disabled_logged`) naming the disabled
    hold, so an operator cannot mistake a plain-actor deployment whose
    schema still carries live workflow runs for a safe one. The probe
    reads the catalogs only, so it needs no ``wf_*`` grants: the
    least-privilege role this arm exists for still gets the warning.

    PG uses server-side ``statement_timestamp()`` for the comparison
    (STABLE, so ``jobs_result_expires_at_idx`` serves it as an Index
    Cond, see the module docstring); this function takes no ``now``
    argument.

    The sweep keeps ``result_expires_at`` on the rows it nulls: the past
    stamp is the expiry signal a late poller's
    ``ResultUnavailable.reason='result_ttl_expired'`` reads. It proves
    the TTL elapsed, no more (the completion write stamps it even when
    the actor stored no result), so the client message asserts only the
    elapsed TTL and the absent result. See ``_SWEEP_RESULT_TTL_SQL``'s
    comment.

    The
    workflow-liveness guard probes ``wf_edge`` — a schema the
    workflow round has not landed on has no such table, and the guarded
    statement's miss is ``UndefinedTableError``. The arm TOLERATES it
    per call, the way the prune's candidate predicate does: the fallback
    runs the UNGUARDED base statement — semantically EXACT there (no
    workflow tables = no join-wait rows to protect, the hold's subject
    does not exist) — logged once per process (a stuck fallback would
    otherwise mute the guard silently; a per-tick line would be noise
    during a deploy). The tolerance is PER CALL: the next call tries the
    guarded statement again, so a migration landing mid-stream resumes
    guarded.

    Returns the count of results expired by this call.
    """
    # Function-local, never module level: this module sits on taskq.actor's
    # import path through ratelimit.registry, and the testing/memory-jobs
    # surfaces' import law (import taskq.testing must not load the PG
    # driver) reds a module-level asyncpg import. The name is needed only
    # here, at the tolerance's except.
    import asyncpg

    if not workflows_enabled:
        global _expiry_workflow_hold_disabled_logged
        if not _expiry_workflow_hold_disabled_logged:
            existing = await _existing_wf_relations(conn, schema=schema, relations=("wf_edge",))
            if existing:
                logger.warning(
                    "expiry-workflow-hold-disabled",
                    kind="expiry_workflow_hold_disabled",
                    schema=schema,
                    workflow_tables=existing,
                    reason=(
                        "wf_edge exists in this schema but workflows_enabled=False "
                        "disabled the result-expiry join-wait hold - a child result a "
                        "pending join still needs can expire early. "
                        "TASKQ_WORKFLOWS_ENABLED=false is for plain-actor deployments "
                        "whose role has no wf_* grants; a schema with live workflow "
                        "runs must keep it enabled."
                    ),
                )
                _expiry_workflow_hold_disabled_logged = True
        return await _run_single_statement_sweep(
            conn,
            schema=schema,
            sql_template=_SWEEP_RESULT_TTL_BASE_SQL,
            name="sweep_expired_results",
            batch_size=batch_size,
        )

    try:
        return await _run_single_statement_sweep(
            conn,
            schema=schema,
            sql_template=_SWEEP_RESULT_TTL_SQL,
            name="sweep_expired_results",
            batch_size=batch_size,
        )
    except asyncpg.UndefinedTableError:
        global _expiry_guard_fallback_logged
        if not _expiry_guard_fallback_logged:
            logger.warning(
                "expiry-workflow-guard-fallback",
                kind="expiry_workflow_guard_fallback",
                reason="wf_edge does not exist (the workflow round has not "
                "applied) — the expiry arm runs unguarded, which is "
                "semantically exact there (no workflow tables, no "
                "join-wait rows to hold for)",
            )
            _expiry_guard_fallback_logged = True
        return await _run_single_statement_sweep(
            conn,
            schema=schema,
            sql_template=_SWEEP_RESULT_TTL_BASE_SQL,
            name="sweep_expired_results",
            batch_size=batch_size,
        )


async def sweep_expired_events(
    conn: ConnLike,
    *,
    schema: str,
    retention: timedelta,
    batch_size: int = DEFAULT_EVENT_RETENTION_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
) -> int:
    """Delete ``job_events`` rows older than *retention*, one bounded batch
    per call, regardless of parent-job status.

    One call deletes at most ``batch_size`` rows in one short statement;
    repeated calls drain the eligible backlog a committed batch at a time.
    Events are narration: the durable forensic record for a job is
    jobs/jobs_archive plus job_attempts/job_attempts_archive, kept for the
    full prune and archive windows, so this sweep bounds event volume
    independently of job retention, and reaches the rows the
    terminality-keyed prune never can (a job that never reaches a terminal
    status holds its events forever under the cascade-only regime).

    The statement also advances the event-prune watermark
    (``job_events_prune_state.pruned_through_id``, migration 01.00.20_02) to
    the highest id this batch deleted, in the same transaction: a
    trailing-watermark consumer (``TaskQ.watch_reclaims``) resuming a cursor
    strictly below that bound has lost undelivered events to this sweep, and
    the poll side turns that into a fail-visible
    :class:`~taskq.exceptions.EventRetentionGapError` rather than a silent
    skip to live. The watermark is the union bound across event kinds; the
    crash-reclaim carve-out above is what keeps the ordinary arm from
    advancing it over unconsumed outbox rows before the multiplier age.

    The crash-reclaim outbox slice (``kind='state_change'`` and
    ``detail->>'reason'='lock_expired'``) is kept past the ordinary
    retention age, deleting an unconsumed outbox row while a lagging
    consumer's watermark can still reach it silently loses a crashed
    worker's reclaim, but not at every age: the same statement's outbox
    arm deletes the slice at
    ``RECLAIM_OUTBOX_RETENTION_MULTIPLIER`` times *retention*, so a fleet
    with no ``watch_reclaims`` consumer cannot retain the slice forever
    and a row committed below a watermark cursor that already passed it
    (unreachable to the poll by construction) is still bounded. See
    ``_SWEEP_EVENT_TTL_SQL``'s comment and
    ``taskq.constants.RECLAIM_OUTBOX_RETENTION_MULTIPLIER`` for the
    derivations.

    The POLICY FLOOR (hypertable deployments only): when the connected
    server has a ``policy_retention`` job registered against
    ``job_events`` (:func:`taskq.backend._retention_floor.retention_policy_floor`,
    probed once per call — never per batch — and failing open to None on
    any probe error), the statement gains the ``occurred_at >= $floor``
    conjunct so this sweep restricts itself to rows at or newer than the
    policy's own ``drop_after`` horizon, leaving older rows to the
    policy, which drops them whole-chunk silently.  the BOUNDARY,
    stated honestly: OLDER than the floor, the POLICY owns deletion
    (silent, chunk-granular, watermark-blind — a chunk drop advances no
    ``pruned_through_id``, see the pinned boundary in
    ``tests/test_timescale_retention_interplay.py``); NEWER than it
    (inside the window), this sweep owns deletion (row-exact,
    watermark-visible, the carve-out honored).
    The floor is the policy's own horizon (parsed from the registered
    config, not re-derived), so where the settings and the registered
    policy disagree, the policy wins the aged end and this sweep keeps
    exactly the range nothing owns.  A row older than the floor inside a
    young chunk is dropped when the chunk itself ages past the boundary,
    at most one chunk interval late — chunk granularity is the trade.
    On vanilla Postgres the probe fails open to None and this sweep runs
    full-range, byte-identical to the no-floor behavior.

    *retention* must be positive: ``timedelta(0)`` is the SETTING's
    disable sentinel (``WorkerSettings.event_retention_period``), never a
    sweep argument, at the function boundary zero would read as "delete
    every event older than now", the dangerous misreading, so it is
    rejected here as a caller wiring bug.

    The DELETE runs as one bounded batch transaction
    (:func:`taskq.backend._txn_gucs.bounded_batch_gucs`): a server-side
    ``statement_timeout`` of *statement_timeout_ms* — the prune family's
    bound, since this sweep deletes up to ``batch_size`` rows on a
    dispatcher-pool connection and writes no ``job_events`` rows, so the
    event writer's 2 s visibility margin does not bind it — the derived
    cumulative ``transaction_timeout``, and, when a floor is present,
    ``plan_cache_mode = 'force_custom_plan'`` so the ``$3`` chunk-exclusion
    bound cannot degrade to a generic plan. The floor probe stays OUTSIDE
    that transaction: it fails open, and a probe error must never abort
    the delete.

    PG uses server-side ``statement_timestamp()`` for the age bound
    (STABLE, so the retention partial index serves it as an Index Cond ,
    see the module docstring); this function takes no ``now`` argument.

    Returns the count of events deleted by this call (both arms).
    """
    require_schema(schema)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if retention <= timedelta(0):
        raise ValueError(
            f"retention must be positive, got {retention!r}; timedelta(0) is the "
            "settings-level disable sentinel, not a sweep argument"
        )

    floor = await retention_policy_floor(conn, schema, "job_events", "occurred_at")
    sql = _render_event_ttl_sql(schema, floor)
    args: tuple[object, ...] = (retention, batch_size)
    if floor is not None:
        args = (retention, batch_size, floor)
    async with bounded_batch_gucs(
        conn,
        statement_timeout_ms=statement_timeout_ms,
        statement_count=1,
        force_custom_plan=floor is not None,
    ):
        tag = await conn.execute(sql, *args)
    count = parse_rowcount(tag)
    if count > 0:
        logger.debug(
            "sweep_expired_events",
            kind="sweep_expired_events",
            count=count,
            schema=schema,
        )
    return count


_SWEEP_IDLE_KEYED_BUCKETS_BODY = """\
-- Bounded batch + MATERIALIZED, same rationale as _SWEEP_1_SQL's comment
-- block; one row per bucket per call, the ordered scan stops at the
-- LIMIT in the backlog case and at the age boundary in the empty case.
-- ORDER BY (last_used_at, bucket_name) pins the window to the keyed
-- partial index on exactly (last_used_at), so the drain is deterministic
-- (oldest-first, stable under tied stamps).
--
-- statement_timestamp() (STABLE) instead of clock_timestamp() (VOLATILE)
-- is what lets the planner use rate_limit_buckets_keyed_last_used_idx
-- as a range bound rather than a post-scan filter, same derivation as
-- _SWEEP_1_SQL and the module docstring's two-clock split (the WRITE
-- stamps that refresh last_used_at are clock_timestamp() on the acquire
-- path; only this selection bound is STABLE).
--
-- The keyed flag is the whole eligibility story for this table: static
-- buckets are born false and never flip (nothing in the package passes
-- a keyed mark for them), and redis-backend keyed buckets are
-- deliberately published unmarked, their healthy acquire path never
-- touches PG, so this row's stamp cannot speak for Redis-side use. The
-- outer re-check of the eligibility predicate keeps a concurrent
-- duplicate sweep (or an acquire flipping the mark between window and
-- DELETE) a no-op rather than a count-inflating rewrite, same shape
-- as _SWEEP_EVENT_TTL_SQL.
-- The consumed-fixed-quota veto is this table's analogue of the
-- reservation_slots arm's whole-bucket vetoes: idleness alone is not
-- evidence that a row is safe to delete. A fixed quota (refill 0) is
-- drained forever by design, so a row that has spent part of one carries
-- live state no elapsed time recovers. Deleting it lets the next
-- acquire re-preseed at full capacity, over-admitting against a budget
-- that was already spent, and a fixed-quota bucket has no lease or hold
-- concept for any other guard to catch this. The bucket's own writes
-- carry capacity and refill into state for exactly this decision.
--
-- The veto is fail-CLOSED on missing keys. A row is deleted only when
-- the sweep can PROVE the delete is safe, and the proofs are exactly:
--   (state->>'tokens') IS NULL, the row carries no token count at all
--     (the keyed publish path writes an empty state document until the
--     first acquire), so deleting it loses nothing;
--   refill provably nonzero, a refilling bucket's state converges back
--     to full on its own, so eviction forfeits at most a refill window;
--   refill provably zero AND tokens provably at capacity, a fixed quota
--     nothing was ever spent from, so the re-preseed reproduces the
--     stored state instead of resetting it.
-- Every other shape is kept: a row written before the capacity/refill
-- keys existed carries a token count with nothing to evaluate it against
-- (a partly spent fixed quota and a refilling bucket look identical), and
-- a row the sweep cannot prove safe to delete is one it keeps. NULL
-- three-valued logic does the keeping, every probe on a missing key
-- reads NULL, and NULL satisfies no proof. The kept legacy population is
-- bounded: the first acquire after the keys existed rewrites the row
-- with the full document, so only rows nothing has touched since stay
-- unprovable. The predicate itself is shared verbatim with the
-- per-worker eviction drain via _no_consumed_quota_sql, so the two
-- delete paths cannot disagree about which rows are safe.
WITH expired AS MATERIALIZED (
    SELECT bucket_name
    FROM "{schema}".rate_limit_buckets
    WHERE keyed
      AND last_used_at < statement_timestamp() - $1::interval
      AND {no_consumed_quota_unqualified}
    ORDER BY last_used_at, bucket_name
    LIMIT $2
)
DELETE FROM "{schema}".rate_limit_buckets b
USING expired
WHERE b.bucket_name = expired.bucket_name
  AND b.keyed
  AND b.last_used_at < statement_timestamp() - $1::interval
  AND {no_consumed_quota_b}
RETURNING b.bucket_name"""


def _no_consumed_quota_sql(alias: str = "") -> str:
    """Fail-closed proof that a ``rate_limit_buckets`` row is safe to delete.

    The one place this question is asked, shared by the fleet sweep and
    the per-worker eviction drain so the two cannot disagree about which
    rows are safe to delete.  *alias* qualifies the ``state`` column for
    a statement that has one.

    Fail-CLOSED on missing keys (see the sweep body's comment for the
    full proof table): a delete fires only when the row provably carries
    no token count, or provably refills, or provably holds a fixed quota
    nothing was ever spent from.  Every probe on a missing key reads
    NULL, NULL satisfies no proof, and a row the predicate cannot prove
    safe is kept.
    """
    state = f"{alias}.state" if alias else "state"
    return (
        f"(({state}->>'tokens') IS NULL "
        f"OR ({state}->>'refill')::float8 <> 0 "
        f"OR (({state}->>'refill')::float8 = 0 "
        f"AND ({state}->>'tokens')::float8 >= ({state}->>'capacity')::float8))"
    )


#: The bucket sweep with its quota predicate bound, still carrying
#: ``{schema}`` for the caller, one placeholder, as before.
_SWEEP_IDLE_KEYED_BUCKETS_SQL = _SWEEP_IDLE_KEYED_BUCKETS_BODY.replace(
    "{no_consumed_quota_unqualified}", _no_consumed_quota_sql()
).replace("{no_consumed_quota_b}", _no_consumed_quota_sql("b"))


_SWEEP_IDLE_KEYED_SLOTS_SQL = """\
-- MATERIALIZED pins the bounded oldest-first bucket window before the write.
-- Pre-LIMIT anti-joins keep fresh, live-held, and mixed-static buckets from
-- permanently starving orphans; the outer age predicate retains the keyed
-- last_used_at index scan instead of aggregating the whole table.
--
-- Lock every candidate row in canonical order with blocking FOR UPDATE, then
-- reclaim WHOLE only when every latest row is stale, keyed, and free or
-- explicitly expired. Blocking locks let EPQ re-check concurrent writers;
-- canonical order avoids 40P01 against acquire/sync writers.
--
-- The explicit non-NULL expiry makes bool_and total: SQL NULL must not let a
-- durable NULL-leased hold disappear from the aggregate. The DELETE joins on
-- the primary key, not ctid, so a concurrent release cannot strand moved rows.
--
-- Production growers upsert and lock every desired row (sync/ensure_slots),
-- serialising growth with this statement: grower-first updates the marks and
-- stamps reclaim reads; reclaim-first makes the grower re-insert the full set.
WITH stale AS MATERIALIZED (
    -- Keep permanent vetoes out of LIMIT. Anti-joins use PK lookups per
    -- candidate; HAVING would aggregate every keyed row before filtering.
    SELECT bucket_name
    FROM "{schema}".reservation_slots s
    WHERE keyed
      AND last_used_at < statement_timestamp() - $1::interval
      AND NOT EXISTS (
        SELECT 1
        FROM "{schema}".reservation_slots f
        WHERE f.bucket_name = s.bucket_name
          AND f.last_used_at >= statement_timestamp() - $1::interval
      )
      AND NOT EXISTS (
        SELECT 1
        FROM "{schema}".reservation_slots h
        WHERE h.bucket_name = s.bucket_name
          AND h.job_id IS NOT NULL
          AND (h.lease_expires_at IS NULL OR h.lease_expires_at >= statement_timestamp())
      )
      -- A static sibling vetoes the bucket below on every evaluation. Keep
      -- that permanent veto out of the bounded window for the same reason as
      -- fresh siblings and live holds: otherwise mixed keyed/static names
      -- can fill every batch while genuinely reclaimable orphans wait.
      AND NOT EXISTS (
        SELECT 1
        FROM "{schema}".reservation_slots st
        WHERE st.bucket_name = s.bucket_name
          AND NOT st.keyed
      )
    GROUP BY bucket_name
    ORDER BY min(last_used_at), bucket_name
    LIMIT $2
),
locked AS MATERIALIZED (
    SELECT s.bucket_name, s.slot_index, s.job_id, s.lease_expires_at, s.keyed, s.last_used_at
    FROM "{schema}".reservation_slots s
    JOIN stale k ON s.bucket_name = k.bucket_name
    ORDER BY s.bucket_name, s.slot_index
    FOR UPDATE OF s
),
reclaimable AS MATERIALIZED (
    SELECT l.bucket_name
    FROM locked l
    GROUP BY l.bucket_name
    HAVING max(l.last_used_at) < statement_timestamp() - $1::interval
       AND bool_and(l.keyed)
       AND bool_and(
             l.job_id IS NULL
             OR (l.lease_expires_at IS NOT NULL AND l.lease_expires_at < statement_timestamp())
           )
)
DELETE FROM "{schema}".reservation_slots r
USING reclaimable c, locked l
WHERE r.bucket_name = l.bucket_name
  AND r.slot_index = l.slot_index
  AND l.bucket_name = c.bucket_name
RETURNING r.bucket_name"""


async def sweep_idle_keyed_rows(
    conn: ConnLike,
    *,
    schema: str,
    horizon: timedelta,
    batch_size: int = DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE,
) -> int:
    """Delete fleet-reclaimable keyed rows unused past *horizon*, one
     bounded, committed batch per table per call.

     Two independently committed statements: the ``rate_limit_buckets`` arm
     removes at most *batch_size* keyed rows, and the ``reservation_slots``
     arm removes at most *batch_size* keyed BUCKETS whole (see
     ``_SWEEP_IDLE_KEYED_SLOTS_SQL``). Repeated calls drain the eligible
     backlog a committed batch at a time
    , the maintenance leader drives one call per tick, the
     slow-and-constant discipline the event-retention block settled (a
     stopped drain is a pause, not a rollback).

     This is the fleet-wide half of keyed row reclamation: the in-process
     half (registry idle eviction + the pending-reclaim drain) can only
     name rows its own process materialised, so keyed rows orphan when
     the worker that created them dies. The rows carry their own
     staleness instead, the ``keyed`` mark (migration 01.00.10_02) plus
     ``last_used_at``, refreshed by the acquire/release/upsert statements
     that already touch them, and this sweep is the deletion path that
     needs no registry at all. Static buckets are never marked and never
     deleted; redis-backend keyed rows are never marked and never
     deleted (see the buckets template's comment).

     *horizon* must be positive: ``timedelta(0)`` is the SETTING's
     disable sentinel (``WorkerSettings.keyed_row_reclaim_period``),
     never a sweep argument, at the function boundary zero would read
     as "delete every keyed row older than now", the dangerous
     misreading, so it is rejected here as a caller wiring bug (the same
     contract ``sweep_expired_events`` enforces).

     PG uses server-side ``statement_timestamp()`` for the age bound
     (STABLE, so each table's keyed partial index serves it as an Index
     Cond, see the module docstring); this function takes no ``now``
     argument.

     Returns the count of rows deleted by this call (both arms).
    """
    require_schema(schema)
    validate_positive("batch_size", batch_size)
    if horizon <= timedelta(0):
        raise ValueError(
            f"horizon must be positive, got {horizon!r}; timedelta(0) is the "
            "settings-level disable sentinel, not a sweep argument"
        )

    buckets_tag = await conn.execute(
        _render_sweep_sql(_SWEEP_IDLE_KEYED_BUCKETS_SQL, schema), horizon, batch_size
    )
    slots_tag = await conn.execute(
        _render_sweep_sql(_SWEEP_IDLE_KEYED_SLOTS_SQL, schema), horizon, batch_size
    )
    count = parse_rowcount(buckets_tag) + parse_rowcount(slots_tag)
    if count > 0:
        logger.debug(
            "sweep_idle_keyed_rows",
            kind="sweep_idle_keyed_rows",
            count=count,
            schema=schema,
        )
    return count


# One sweep, two discovery names: the sweep-family naming
# (sweep_expired_events) and the leader-shared prune-family naming both
# reach this function, so the retention seam is discoverable under either.
prune_job_events = sweep_expired_events
