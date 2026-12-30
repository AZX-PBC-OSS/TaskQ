"""The operational-insights SQL layer: pure-read aggregate statements over
the job ledger, answering the operator questions the dispatch and sweep
paths never need to ask — how long work WAITED, whether the fleet is
IMBALANCED, whether it is OVERPROVISIONED, how long a queue needs to
DRAIN, whether a cron schedule is FANNING out faster than it clears,
which tenant partitions are holding a round-robin queue's budget, how
many rows sit in each live status per queue and how much of a queue's
cap the fleet is holding, how the terminal failure count moved against
the prior window and how it trends, and how deep the open dead-letter
queue is.

Import sensitivity first, the same contract
:mod:`taskq.backend._retention_floor` documents: this module is
asyncpg-free at module level.  Every statement is a SQL template the
caller executes on a connection the CALLER owns and hands in
(``ConnLike`` is typed through ``TYPE_CHECKING`` plus the
future-annotations string forms; the runtime imports are stdlib-only,
plus the schema-identifier regex).  Deploy-step code, scripts and
notebooks can import this module outside a PG context and never drag
``asyncpg`` (or FastAPI) into ``sys.modules``.

Redis adds nothing here, by design.  The live-only signals Redis
carries (wake pubs, rate-limit buckets, leader chatter) are ephemeral
state: nothing durable to aggregate, no history to window.  Every
metric in this module is answered by Postgres alone, on both a vanilla
Postgres and a TimescaleDB hypertable deployment — the statements name
no Timescale function, probe no extension catalog, and run the same
SQL on both (the planner's chunk pruning does the hypertable-side work
invisibly).  A redis-configured deployment gains no insight rows and
needs none: this is a PG-only module.

The statements' shared discipline (see :mod:`taskq.web.admin._actor_stats`
for the precedent each rule follows):

* **Every window bound is ``statement_timestamp()``** (STABLE), never
  ``clock_timestamp()`` (VOLATILE): these are aggregates with no LIMIT
  to hide a post-scan Filter behind, and a VOLATILE bound cannot be a
  btree index condition.  A STABLE bound is index-ELIGIBLE on every
  anchor index (``jobs_finished_at_idx`` and its archive twin,
  ``job_attempts``' ``started_at`` index, ``workers_last_seen_idx``).
* **Terminal history lives in ``jobs`` then ``jobs_archive``,
  therefore every wait / throughput / ledger aggregate is a two-sided
  UNION.**  A terminal row stays in ``jobs`` for its whole prune
  retention (default 30d) before the prune sweep moves it to the
  archive (default 1y), so any single-table read has a blind spot
  exactly as wide as the retention tier it skipped.  The live side
  counts only terminal rows — the same closed status set the prune
  sweep archives — so running/pending work never inflates an
  aggregate, and the live side's population is bounded by prune
  retention regardless of the archive's age.
* **The analytics window floor is the archive retention.**  On
  hypertables, ``jobs_archive`` is columnstore-chunked on
  ``finished_at``, ``job_events`` is rowstore with 7d retention, and
  ``job_attempts_archive`` is chunked on ``started_at``: a window
  older than the archive's retention floor silently answers over
  whatever chunks survive.  The statements do not re-derive the
  policy's horizon (that probe lives in
  :func:`taskq.backend._retention_floor.retention_policy_floor`);
  operators pairing a long window with a short archive retention get
  the retained population, not an error — the docs' interpretation
  section calls this out per metric.
* **The schema identifier is validated against** ``_IDENT_RE`` before
  interpolation (asyncpg cannot bind identifiers); every caller value
  is ``$N``-bound.  No user data is ever f-string interpolated.

The confounds every consumer must know (each function's docstring and
the docs guide restate its own):

* **Wait per attempt = ``started_at - scheduled_at``.**  The dispatch
  claim stamps ``started_at = clock_timestamp()`` and never touches
  ``scheduled_at``; ``scheduled_at`` is when the attempt became due.
* **Deferrals move ``scheduled_at`` forward** and leave only the
  coalesced ``snooze_count`` / ``rate_limit_blocked_count`` counters:
  for those rows ``started_at - scheduled_at`` measures only the FINAL
  due-to-claim leg.  The wait distribution segments rows carrying a
  counter as ``deferred``: the counters tally an actor's own ``Snooze``
  and rate-limit denials, and the two segments carry different SLOs.
  An OPERATOR snooze moves ``scheduled_at`` like any other deferral but
  deliberately leaves ``snooze_count`` untouched, so such a row stays in
  ``clean`` while its deferred time is still excluded by construction.
  ``started_at - created_at`` is not wait for any of them: it would
  fold the deferral into the queue's latency.
* **Retries leave no per-attempt due stamp**: the retry arm re-stamps
  ``scheduled_at`` and the pre-retry wait is unrecoverable from the
  jobs row; a retried job contributes its final attempt's wait to the
  clean subset when its deferral counters are zero.
* **Cron jobs enqueue pending-at-fire** (no pre-arm), so a cron
  schedule contributes no wait signal between fires — except
  future-armed fires (the DST ``allof`` second occurrence and any
  forward-stamped enqueue), which land as ``status = 'scheduled'``
  with a future ``scheduled_at`` and ARE wait-measurable once claimed.
  The DST ``allof`` double-enqueue is by-design fan-out, not a defect;
  the budget-deferred fire enqueues no row at all (its deferral is
  invisible to this layer — the ``taskq.cron.budget_deferrals``
  counter and the ``cron-fire-budget-deferred`` log event are its
  record).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final
from uuid import UUID

from taskq.backend._sql_fragments import (
    effective_routing_queue_sql,
    queue_cap_slot_counts_sql,
)
from taskq.backend.statemachine import (
    TERMINAL_STATUSES,
)  # Why: the state machine's own closed terminal set — the same encoding the prune sweep archives under — is the authoritative source for every terminal-side union arm; the admin constants' twin would be a second hand-maintained copy and drags FastAPI in.
from taskq.constants import (
    BIGINT_MAX,
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    QUEUE_CONCURRENCY_PREFIX,
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    queue_partition_queue_of,
    require_schema,
)
from taskq.dlq import (
    _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE as _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: the one open-episode sample statement the backend summary and the leader gauges also execute; it lives in the driver-free taskq.dlq so this module never imports asyncpg.
)
from taskq.dlq import DEAD_LETTER_SAMPLE_PLAN_CONTROLS_SQL

if TYPE_CHECKING:
    from taskq.backend._protocol import ConnLike

__all__ = [
    "INSIGHTS_CONTRACT_VERSION",
    "INSIGHTS_TREND_BUCKETS",
    "INSIGHTS_WINDOWS",
    "QUEUE_PARTITIONS_DEFAULT_LIMIT",
    "QUEUE_PARTITIONS_LIMIT_CEILING",
    "QUEUE_STATUS_COUNTS_LIMIT_CEILING",
    "QueuePartitionOccupancy",
    "QueuePartitionPage",
    "StrandedActorJobs",
    "fetch_actor_backlog",
    "fetch_cron_ledger",
    "fetch_drain_estimates",
    "fetch_failure_summary",
    "fetch_failure_trend",
    "fetch_open_dead_letter_summary",
    "fetch_overprovisioning",
    "fetch_queue_imbalance",
    "fetch_queue_partitions",
    "fetch_queue_status_counts",
    "fetch_stranded_jobs",
    "fetch_wait_distribution",
    "fetch_worker_busy_ratio",
]


INSIGHTS_CONTRACT_VERSION: int = 1
"""Version of this module's documented SQL contract.

Covers the ``fetch_*`` function set, each function's keyword-only parameter
names and defaults, and every statement's return-row column names and
Postgres types. A signature or row-shape change that breaks a caller reading
these queries directly must bump this version; additive changes do not.
"""

INSIGHTS_WINDOWS: dict[str, timedelta] = {
    "1h": timedelta(hours=1),
    "6h": timedelta(hours=6),
    "24h": timedelta(hours=24),
    "7d": timedelta(days=7),
}
"""The closed set of window selectors and the interval each resolves to.

The caller binds the timedelta as ``$n::interval``. There is no all-time
selector: on hypertables all-time is the archive retention floor, which the
insights guide documents rather than hides behind a shrinking aggregate.
"""

INSIGHTS_TREND_BUCKETS: dict[str, timedelta] = {
    "1h": timedelta(minutes=5),
    "6h": timedelta(minutes=30),
    "24h": timedelta(hours=2),
    "7d": timedelta(hours=12),
}
"""The failure-trend bucket size for each named window.

The trend spans the same twice-window range as the failure summary, so each
bucket size keeps the series between 24 and 28 points without thinning in SQL.
"""


def _require_ident(schema: str) -> str:
    """The schema identifier, validated before any interpolation.

    The same guard ``taskq.backend._sql_templates`` applies: asyncpg
    cannot bind identifiers, so the schema is interpolated as a
    validated string constant — never caller data.
    """
    require_schema(schema)
    return schema


# The terminal-status in list for the live side of every union, rendered
# from the state machine's closed set so a status added there follows
# without a second hand-maintained literal.  (The JobStatus values'
# str form is the SQL enum's label; sorted() gives the rendered list a
# deterministic order.)
_TERMINAL_IN = ", ".join(f"'{s}'" for s in sorted(TERMINAL_STATUSES))

# The window bound shared by every finished_at-anchored side of every
# union; each side composes it with its own keyword (the archive side's
# only predicate is WHERE, the live side already filters terminal
# statuses so it composes with and).  statement_timestamp() (stable)
# keeps the bound an Index Cond on both sides' finished_at indexes, and
# on hypertables prunes the archive side to the window's chunks.
_FINISHED_BOUND = "j.finished_at >= statement_timestamp() - $1::interval"

# The in-list of the two terminal statuses that make up the failure class.
# Literal labels, never a bound $N array: PostgreSQL proves the failure
# indexes' applicability (``jobs_finished_at_idx`` and
# ``jobs_archive_status_finished_at_idx``) under a generic plan only when the
# statuses are constants in the statement itself (the prune's bound-status
# arm lost that proof, see 01.00.17_01).
_FAILURE_IN = "'failed', 'crashed'"

# The due-now predicate for the dispatch population, composed with the
# dispatch partial index's own WHERE (status = 'pending'): the bound is
# stable, so the scheduled_at comparison is index-eligible inside
# jobs_dispatch_idx (queue, priority desc, scheduled_at).
_DUE_NOW = "j.scheduled_at <= statement_timestamp()"

# The single-source live routing target for the queue arms. Every live
# queue projection below resolves pending, scheduled, and running work
# through this expression; terminal-history arms stay keyed on the
# recorded ``jobs.queue`` placement label.
_LIVE_ROUTING_QUEUE_SQL = effective_routing_queue_sql("j", "ac")

# The per-queue CTE arms the three queue-shaped statements compose. The
# module's statements are designed as recombinations of the same inputs
# (the docstrings say so: "the imbalance statement's live arm", "the same
# live + archive union the wait distribution and the overprovisioning
# read"), so the arms travel as named fragments — a predicate tightened in
# one statement but not its siblings is exactly the drift the fragments
# make impossible. Each fragment is substituted by name into the statement
# templates below so the rendered SQL stays byte-identical to the
# hand-maintained shapes; the {bind} placeholder carries the statement's
# own positional bind for the arm's one parameter (the liveness seconds:
# $1 in the imbalance and drain statements, $2 in overprovisioning, whose
# $1 is the window).

# The live-workers arm: workers whose queues array subscribes the queue,
# off workers_last_seen_idx with a stable statement_timestamp() liveness
# bound.
_LIVE_CTE = """\
live AS (
    SELECT q AS queue, count(*) AS live_workers
    FROM "{schema}".workers w, unnest(w.queues) AS q
    WHERE w.last_seen_at > statement_timestamp() - make_interval(secs => {bind})
    GROUP BY q
)"""

# The future-armed arm: scheduled depth plus the incoming wave's min/max
# scheduled_at, off jobs_scheduled_wake_idx (scheduled_at) WHERE status =
# 'scheduled'.  The two FILTER aggregates split the same scan into the
# armed-but-not-yet-due population and the rows ALREADY due whose
# promotion the sweep has not run yet: a future-armed row is by design and
# must never read as a promotion stall, and the split costs no extra scan.
_ARMED_CTE = """\
armed AS (
    SELECT __EFFECTIVE_ROUTING_QUEUE__ AS queue,
           count(*) AS scheduled_depth,
           min(j.scheduled_at) AS wave_min_scheduled_at,
           max(j.scheduled_at) AS wave_max_scheduled_at,
           count(*) FILTER (WHERE {_DUE_NOW}) AS due_scheduled_count,
           min(j.scheduled_at) FILTER (WHERE {_DUE_NOW}) AS oldest_due_scheduled_at
    FROM "{schema}".jobs j
    LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor
    WHERE j.status = 'scheduled'
    GROUP BY __EFFECTIVE_ROUTING_QUEUE__
)""".replace("__EFFECTIVE_ROUTING_QUEUE__", _LIVE_ROUTING_QUEUE_SQL)


# The due-now arm, short form (depth only): pending-and-due depth off
# jobs_dispatch_idx.
_DUE_CTE = """\
due AS (
    SELECT __EFFECTIVE_ROUTING_QUEUE__ AS queue, count(*) AS depth
    FROM "{schema}".jobs j
    LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor
    WHERE j.status = 'pending'
      AND {_DUE_NOW}
    GROUP BY __EFFECTIVE_ROUTING_QUEUE__
)""".replace("__EFFECTIVE_ROUTING_QUEUE__", _LIVE_ROUTING_QUEUE_SQL)

# The terminalisations arm: the two-sided terminal union bounded by the
# finished_at anchor, grouped by queue.
_DONE_CTE = """\
done AS (
    SELECT u.queue, count(*) AS terminalisations
    FROM (
        SELECT j.queue
        FROM "{schema}".jobs j
        WHERE j.status IN ({_TERMINAL_IN})
          AND {_FINISHED_BOUND}
        UNION ALL
        SELECT j.queue
        FROM "{schema}".jobs_archive j
        WHERE j.status IN ({_TERMINAL_IN})
          AND {_FINISHED_BOUND}
    ) u
    GROUP BY u.queue
)"""

# The keys arm: the union of the queues any composed input mentions.
_QUEUES_CTE = """\
queues AS (
    SELECT queue FROM {arms}
)"""


# ── 1. Wait distributions ───────────────────────────────────────────────


# The inner union both outer shapes read: terminal rows only (the same
# closed status set the prune sweep archives — running/pending work has
# no wait observation yet), started rows only (a never-claimed row is
# not a wait observation), bounded by finished_at on both anchor
# indexes.  Both sides select the same four columns so the union's
# shape is one definition.  wait_s is seconds (double precision)
# extracted from the interval so percentile_cont orders numerically.
_WAIT_INNER = """\
SELECT j.queue, j.actor,
       CASE
           WHEN j.snooze_count = 0 AND j.rate_limit_blocked_count = 0
               THEN 'clean'
           ELSE 'deferred'
       END AS segment,
       EXTRACT(EPOCH FROM j.started_at - j.scheduled_at)::float8 AS wait_s
FROM "{schema}".{table} j
WHERE j.status IN ({_TERMINAL_IN})
  AND j.started_at IS NOT NULL
  AND {bound}"""

# The outer wait shape over the rendered inner union; the two groupings
# (per queue, per (actor, queue)) differ only in the select/group/order
# columns, so the template carries them as placeholders.
_WAIT_SQL_TEMPLATE = """\
SELECT {select_cols}
    count(*) AS count,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY u.wait_s)::float8 AS p50_wait_s,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY u.wait_s)::float8 AS p95_wait_s,
    max(u.wait_s)::float8 AS max_wait_s
FROM (
    {live}
    UNION ALL
    {archive}
) u
GROUP BY {group_cols}
ORDER BY {order_cols}"""


def _build_wait_sql(schema: str, *, per_actor: bool) -> str:
    """Return the wait-distribution SQL grouped per queue — and, with
    ``per_actor``, per (actor, queue) — segmented clean vs deferred.

    The outer shape is the only difference between the two groupings;
    the inner UNION (terminal rows, both retention tiers, the
    finished_at anchor) is one definition either way.

    The schema is validated before any interpolation — the same guard
    the fetcher applies, restated here because the builder is called
    directly (the EXPLAIN pins, scripts): asyncpg cannot bind
    identifiers, so ``schema`` is the one value that reaches the SQL
    text.
    """
    s = _require_ident(schema)
    select_cols = (
        "u.queue,\n    u.actor,\n    u.segment," if per_actor else "u.queue,\n    u.segment,"
    )
    group_cols = "u.queue, u.actor, u.segment" if per_actor else "u.queue, u.segment"
    order_cols = "u.queue, u.actor, u.segment" if per_actor else "u.queue, u.segment"
    rendered = _WAIT_SQL_TEMPLATE.format(
        schema=s,
        select_cols=select_cols,
        group_cols=group_cols,
        order_cols=order_cols,
        live=_WAIT_INNER.format(
            schema=s, table="jobs", _TERMINAL_IN=_TERMINAL_IN, bound=_FINISHED_BOUND
        ),
        archive=_WAIT_INNER.format(
            schema=s, table="jobs_archive", _TERMINAL_IN=_TERMINAL_IN, bound=_FINISHED_BOUND
        ),
    )
    return rendered


async def fetch_wait_distribution(
    conn: ConnLike,
    *,
    schema: str,
    window: timedelta,
    per_actor: bool = False,
) -> list[dict[str, Any]]:
    """Per queue (and, with ``per_actor``, per (actor, queue)) wait
    distribution over the trailing *window*, live + archive UNION.

    Wait per attempt is ``started_at - scheduled_at``: the dispatch
    claim stamps ``started_at`` and never touches ``scheduled_at``, so
    for a first-delivery attempt that difference IS the queue wait.
    Each grouping key returns one row PER populated segment:

    * ``clean`` — ``snooze_count = 0 and rate_limit_blocked_count = 0``:
      first-delivery attempts.  This is the subset a queue-latency SLO
      is written against.  (A job retried after a transient failure
      stays here when its counters are zero; its wait measures only
      the FINAL attempt's claim latency, because the retry arm
      re-stamped ``scheduled_at`` and the earlier legs left no
      per-attempt due stamp — the confound is in the module docstring.)
    * ``deferred`` marks rows carrying a deferral counter: ``snooze_count``
      (the actor's own ``Snooze``) or ``rate_limit_blocked_count`` (a
      rate-limit or reservation denial).  Both segments measure the
      final leg, ``started_at - scheduled_at``, so the deferred time is
      excluded BY CONSTRUCTION.  Read these under their own SLO (or
      exclude them from the clean percentile); ``started_at -
      created_at`` is not their wait.  An OPERATOR snooze moves
      ``scheduled_at`` the same way but leaves ``snooze_count``
      untouched, so such a row stays ``clean`` with its deferred time
      still excluded.

    The *window* bounds ``finished_at`` on both sides (terminal rows
    only — the index-eligible anchor) and must be positive.  On
    hypertables a window older than the archive retention answers over
    the surviving chunks — the retention floor is the analytics floor.
    """
    if window <= timedelta(0):
        raise ValueError(f"wait window must be positive, got {window!r}")
    s = _require_ident(schema)
    sql = _build_wait_sql(s, per_actor=per_actor)
    rows = await conn.fetch(sql, window)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [dict(r) for r in rows]


# ── 2. Imbalance ratios ─────────────────────────────────────────────────


# Per-queue fleet imbalance, one statement, one keys CTE plus four
# inputs, each shaped to its own live-status index so no arm touches a
# terminal population. Pending/scheduled arms resolve the actor assignment
# through actor_config's primary key; their routing columns may need heap
# tuples from the live status range:
#
# * ``due``    — pending-and-due depth plus the oldest due stamp, off
#   jobs_dispatch_idx (queue, priority desc, scheduled_at) WHERE status
#   = 'pending': the due-now predicate filters inside the index, and the
#   effective routing target resolves through actor_config's primary key.
# * ``armed``  — future-armed depth plus the incoming wave's min/max
#   scheduled_at, off jobs_scheduled_wake_idx (scheduled_at) WHERE
#   status = 'scheduled': exactly the armed population, with the same
#   bounded actor-assignment lookup.
# * ``live``   — workers serving each queue, from workers.queues
#   (text[]) unnested, bounded by workers_last_seen_idx with a stable
#   statement_timestamp() liveness bound (the admin's own liveness
#   window semantics; the seconds arrive as $1).
# * ``cap``    — per-actor max_concurrent sums routed to the queue from
#   actor_config (an operator-sized config table), plus the actor counts
#   the queue verdict needs: how many actors route here at all, and how
#   many of them are uncapped (``max_concurrent IS NULL``, the schema's
#   own convention for unbounded).  The queue's effective capacity
#   multiplies the capped sum by the live worker count: each worker can
#   run every actor's jobs, and the cap is enforced per worker.  The
#   uncapped count is why the arm no longer drops those rows: a queue
#   served only by uncapped actors has an UNDEFINED utilization, not a
#   zero one, and a row that appears for another reason must say so.  (The
#   keys union still admits a queue through a CAPPED actor only, so the row
#   population itself is unchanged; see the builder.)
# * ``qcfg``: the queue's stored configuration (``queues``), joined by
#   primary key.  Only the pause instant is read here; status counts and
#   the rest of the configuration live in :func:`fetch_queue_status_counts`.
#
# utilization is depth ÷ effective capacity (NULL when effective capacity
# is zero rather than a division by zero). That alone does not distinguish
# starvation from an uncapped fleet; the routed/uncapped actor counts do.
# oldest_due_age_s is
# statement_timestamp() - min(scheduled_at) over due rows: the age of
# the oldest dispatchable work, in seconds.  The five TRAILING columns
# (routed_actor_count onwards) are additive: the eleven columns before
# them keep their names, types and order, so a positional consumer is
# unaffected.
_QUEUE_IMBALANCE_SQL = """\
WITH due AS (
    SELECT __EFFECTIVE_ROUTING_QUEUE__ AS queue,
           count(*) AS depth,
           min(j.scheduled_at) AS oldest_due_at
    FROM "{schema}".jobs j
    LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor
    WHERE j.status = 'pending'
      AND {_DUE_NOW}
    GROUP BY __EFFECTIVE_ROUTING_QUEUE__
),
{_ARMED_CTE},
{_LIVE_CTE},
cap AS (
    SELECT ac.queue,
           sum(ac.max_concurrent)::int AS actor_capacity,
           count(*)::int AS routed_actor_count,
           count(*) FILTER (WHERE ac.max_concurrent IS NULL)::int AS uncapped_actor_count
    FROM "{schema}".actor_config ac
    GROUP BY ac.queue
),
{_QUEUES_CTE}
SELECT q.queue,
       coalesce(d.depth, 0)::int AS depth,
       d.oldest_due_at,
       EXTRACT(EPOCH FROM statement_timestamp() - d.oldest_due_at)::float8 AS oldest_due_age_s,
       coalesce(a.scheduled_depth, 0)::int AS scheduled_depth,
       a.wave_min_scheduled_at,
       a.wave_max_scheduled_at,
       coalesce(l.live_workers, 0)::int AS live_workers,
       c.actor_capacity,
       (coalesce(c.actor_capacity, 0) * coalesce(l.live_workers, 0))::int AS effective_capacity,
       CASE WHEN coalesce(c.actor_capacity, 0) * coalesce(l.live_workers, 0) > 0
            THEN coalesce(d.depth, 0)::float8
                 / (c.actor_capacity * l.live_workers)::float8
            END AS utilization,
       coalesce(c.routed_actor_count, 0)::int AS routed_actor_count,
       coalesce(c.uncapped_actor_count, 0)::int AS uncapped_actor_count,
       qcfg.paused_at,
       coalesce(a.due_scheduled_count, 0)::int AS due_scheduled_count,
       EXTRACT(EPOCH FROM statement_timestamp() - a.oldest_due_scheduled_at)::float8
           AS oldest_due_scheduled_age_s
FROM queues q
LEFT JOIN due d ON d.queue = q.queue
LEFT JOIN armed a ON a.queue = q.queue
LEFT JOIN live l ON l.queue = q.queue
LEFT JOIN cap c ON c.queue = q.queue
LEFT JOIN "{schema}".queues qcfg ON qcfg.name = q.queue
ORDER BY q.queue""".replace("__EFFECTIVE_ROUTING_QUEUE__", _LIVE_ROUTING_QUEUE_SQL)


def _build_queue_imbalance_sql(schema: str) -> str:
    """Return the per-queue imbalance SQL (schema baked in).

    Composes the statement's shared CTE arms (armed, live, queues) from
    the module's named fragments; the due arm is this statement's own
    long form (it carries the oldest-due stamp the short form lacks) and
    the cap arm is unique to it, so both stay inline. The live arm binds
    the liveness seconds as ``$1``; the armed arm carries the shared
    due-now split, and the queues table is joined for the pause instant.

    The keys union keeps the pre-existing population: a queue enters it only
    through a queue-shaped arm or through at least one CAPPED routed actor
    (``actor_capacity IS NOT NULL``), exactly as before the additive actor
    counts landed.  A queue routed only by uncapped actors has no defined
    capacity question to answer and appears as soon as it holds work.
    """
    s = _require_ident(schema)
    return _QUEUE_IMBALANCE_SQL.format(
        schema=s,
        _DUE_NOW=_DUE_NOW,
        _ARMED_CTE=_ARMED_CTE.format(schema=s, _DUE_NOW=_DUE_NOW),
        _LIVE_CTE=_LIVE_CTE.format(schema=s, bind="$1"),
        _QUEUES_CTE=_QUEUES_CTE.format(
            arms="due\n    UNION SELECT queue FROM armed\n"
            "    UNION SELECT queue FROM live\n"
            "    UNION SELECT queue FROM cap WHERE actor_capacity IS NOT NULL"
        ),
    )


async def fetch_queue_imbalance(
    conn: ConnLike,
    *,
    schema: str,
    worker_liveness_seconds: int = 30,
) -> list[dict[str, Any]]:
    """Per-queue fleet imbalance: depth, armed wave, live workers,
    effective capacity, utilization, oldest-due age.

    * ``depth`` — pending rows DUE now (``scheduled_at <= now``, the
      dispatch index's own population): the work a worker could claim
      this instant.
    * ``scheduled_depth`` — future-armed rows (status ``'scheduled'``)
      with the incoming wave's ``min``/``max`` ``scheduled_at``: how
      much work is armed and how wide the wave spreads.
    * ``live_workers`` — workers whose ``queues`` array subscribes the
      queue and whose ``last_seen_at`` is inside
      *worker_liveness_seconds* (the admin UI's liveness window
      default; measured against the DATABASE's clock, statement-side).
    * ``effective_capacity`` — ``sum(max_concurrent)`` over the actors
      routed to the queue (``actor_config.queue``) x live workers: the
      queue's in-flight ceiling under the current fleet.
    * ``utilization`` — depth ÷ effective capacity.  ``> 1`` is a
      starved queue (more due work than one wave of capacity); NULL means
      effective capacity is zero, whether because nothing can serve the
      queue or because its routed actors are uncapped.  The actor counts
      below distinguish those states.
    * ``oldest_due_age_s`` — seconds since the oldest due row became
      dispatchable: the fairness alarm (a large depth with a tiny
      oldest age is a burst; a small depth with a large age is a
      strand).
    * ``routed_actor_count`` / ``uncapped_actor_count``: how many
      ``actor_config`` rows route to the queue, and how many of them
      carry no ``max_concurrent`` at all.  A queue served only by
      uncapped actors reads ``utilization`` NULL while work runs:
      nothing bounds it, so a zero would lie.  These are the facts a
      verdict layer needs instead of guessing from a NULL capacity.
    * ``paused_at``: the queue's stored pause instant (NULL when it
      runs, or when it has no ``queues`` row at all and therefore runs on
      the schema defaults).
    * ``due_scheduled_count`` / ``oldest_due_scheduled_age_s``: the
      ``status = 'scheduled'`` rows whose ``scheduled_at`` has already
      PASSED but whose pending promotion the sweep has not run yet, and
      the age of the oldest of them.  ``scheduled_depth`` counts every
      armed row including future-armed ones, which is by design; only
      this pair can say promotion has stalled.

    Per (actor, queue) backlog-vs-capacity is :func:`fetch_actor_backlog`;
    this statement cannot serve it because the actor-level partial
    indexes key on ``actor``, not ``queue``.  The status census off the
    per-status partial indexes is :func:`fetch_queue_status_counts`.
    """
    s = _require_ident(schema)
    sql = _build_queue_imbalance_sql(s)
    rows = await conn.fetch(sql, worker_liveness_seconds)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [dict(r) for r in rows]


# Per (actor, queue) backlog vs running vs capacity. The backlog arm reads
# only pending/scheduled rows through an index; after 01.00.44_02 dropped the
# redundant (actor)-only key, the actor-leading partial indexes
# jobs_actor_active_id_idx (actor, id) and jobs_actor_queue_backlog_idx
# (actor, queue, id) both serve it. Which live-population index wins is a
# planner cost decision, not a fixed-name contract. The running arm has
# jobs_actor_running_idx (actor) WHERE status = 'running'; actor_config
# supplies the per-actor ceiling and routed queue. ``queue`` is the routed queue
# (actor_config.queue): a re-pended row can carry a stale queue label,
# and the routing discriminator — the same one the stranded-jobs
# detector reads — is what capacity is enforced against.
_ACTOR_BACKLOG_SQL = """\
SELECT ac.actor,
       ac.queue,
       coalesce(b.backlog, 0)::int AS backlog,
       coalesce(r.running, 0)::int AS running,
       ac.max_concurrent,
       CASE WHEN ac.max_concurrent > 0
            THEN coalesce(r.running, 0)::float8 / ac.max_concurrent::float8
            END AS saturation,
       coalesce(b.backlog, 0)::int
           - GREATEST(coalesce(ac.max_concurrent, 0) - coalesce(r.running, 0), 0)::int
           AS unservable_backlog
FROM "{schema}".actor_config ac
LEFT JOIN (
    SELECT j.actor, count(*) AS backlog
    FROM "{schema}".jobs j
    WHERE j.status IN ('pending', 'scheduled')
    GROUP BY j.actor
) b ON b.actor = ac.actor
LEFT JOIN (
    SELECT j.actor, count(*) AS running
    FROM "{schema}".jobs j
    WHERE j.status = 'running'
    GROUP BY j.actor
) r ON r.actor = ac.actor
ORDER BY ac.actor"""


async def fetch_actor_backlog(
    conn: ConnLike,
    *,
    schema: str,
) -> list[dict[str, Any]]:
    """Per (actor, queue) backlog vs running vs capacity.

    * ``backlog`` — the actor's pending + scheduled rows (the
      ``max_pending`` backpressure counter's own population).
    * ``running`` — the actor's in-flight rows. On ``wf`` this includes
      each live workflow run's root row, which the dispatch cap does not
      count, so ``wf`` can read saturated while its steps are admitted.
    * ``max_concurrent`` — the actor's cached ceiling.
    * ``saturation`` — running ÷ max_concurrent; NULL when the actor
      has no cap (unbounded).
    * ``unservable_backlog`` — backlog beyond the actor's free
      capacity right now: rows that will still be waiting after the
      next full wave of claims.  Zero or negative means one claim
      wave can absorb the backlog.  On ``wf`` this overstates what
      the next wave leaves, because ``running`` includes the live
      flow roots the dispatch cap does not count (the root rows are
      not units of the cap, so dispatch can still admit steps while
      this reads positive).

    The queue column is the actor's ROUTED queue
    (``actor_config.queue``), not the enqueued row's label: capacity
    and dispatch follow the routing table, so this read and the
    dispatcher agree on where the work will run.
    """
    s = _require_ident(schema)
    sql = _ACTOR_BACKLOG_SQL.format(schema=s)
    rows = await conn.fetch(sql)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [dict(r) for r in rows]


# ── 3. Overprovisioning ─────────────────────────────────────────────────


# Per-queue overprovisioning: live workers against the work the queue
# actually did over the trailing window.  Inputs:
#
# * live workers (the imbalance statement's live arm, $2 = liveness
#   seconds),
# * due-now depth (the dispatch partial index's own population),
# * terminalisations over the window — live + archive union bounded by
#   finished_at ($1) on both anchor indexes, grouped by queue.
#
# overprovisioned is true when the queue has live workers, zero due
# depth, and fewer terminalisations across the whole window than it
# has workers (fewer than one completion per worker in the entire
# window): the shape where the fleet's payroll outruns its work.  A
# single sample can lie (a queue between bursts); the operator
# sustains the verdict across windows — the statement returns the raw
# inputs so a dashboard can trend them instead of trusting one boolean.
_QUEUE_OVERPROVISIONING_SQL = """\
WITH {_DUE_CTE},
{_LIVE_CTE},
{_DONE_CTE},
{_QUEUES_CTE}
SELECT q.queue,
       coalesce(l.live_workers, 0)::int AS live_workers,
       coalesce(d.depth, 0)::int AS depth,
       coalesce(dn.terminalisations, 0)::int AS terminalisations,
       (coalesce(l.live_workers, 0) > 0
        AND coalesce(d.depth, 0) = 0
        AND coalesce(dn.terminalisations, 0) < coalesce(l.live_workers, 0))::boolean
           AS overprovisioned
FROM queues q
LEFT JOIN live l ON l.queue = q.queue
LEFT JOIN due d ON d.queue = q.queue
LEFT JOIN done dn ON dn.queue = q.queue
ORDER BY q.queue"""


def _build_overprovisioning_sql(schema: str) -> str:
    """Return the per-queue overprovisioning SQL (schema baked in).

    Wholly composed of the shared CTE arms (due, live, done, queues) at
    the overprovisioning statement's bind positions: the liveness floor
    is ``$2`` on the live arm and the window on the finished bounds.
    """
    s = _require_ident(schema)
    return _QUEUE_OVERPROVISIONING_SQL.format(
        schema=s,
        _DUE_CTE=_DUE_CTE.format(schema=s, _DUE_NOW=_DUE_NOW),
        _LIVE_CTE=_LIVE_CTE.format(schema=s, bind="$2"),
        _DONE_CTE=_DONE_CTE.format(
            schema=s, _TERMINAL_IN=_TERMINAL_IN, _FINISHED_BOUND=_FINISHED_BOUND
        ),
        _QUEUES_CTE=_QUEUES_CTE.format(
            arms="due\n    UNION SELECT queue FROM live\n    UNION SELECT queue FROM done"
        ),
    )


async def fetch_overprovisioning(
    conn: ConnLike,
    *,
    schema: str,
    window: timedelta,
    worker_liveness_seconds: int = 30,
) -> list[dict[str, Any]]:
    """Per-queue overprovisioning verdict over the trailing *window*.

    ``overprovisioned`` is TRUE when the queue holds live workers, zero
    due depth, and fewer terminalisations across the whole window than
    workers — fewer than one completion per worker in the entire
    window.  The three raw inputs ride beside the verdict so a
    dashboard can trend them (a single-window TRUE is a hypothesis;
    three consecutive windows is a fleet to shrink).  The window must
    be positive; on hypertables the archive side prunes to the
    window's chunks.
    """
    if window <= timedelta(0):
        raise ValueError(f"overprovisioning window must be positive, got {window!r}")
    sql = _build_overprovisioning_sql(_require_ident(schema))
    rows = await conn.fetch(sql, window, worker_liveness_seconds)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [dict(r) for r in rows]


# Per-worker busy ratio: the worker's summed attempt duration over the
# trailing window against its tenure.  One statement serves the fleet
# read and the per-worker drill-down: $2 is the worker_id (NULL = all
# workers, the fleet pass).  Both arms are bounded by started_at —
# job_attempts' own btree index on the live side; chunk pruning on the
# archive side, whose hypertable chunks by started_at.  Within the
# surviving chunks the worker filter rides as a post-scan Filter: the
# archive's widened PK (job_id, attempt, started_at) segments by
# job_id and cannot serve a worker_id seek — chunk pruning is what
# keeps the read bounded, and that is the honest cost of a per-worker
# drill-down into compressed history.
_WORKER_BUSY_SQL = """\
SELECT w.id AS worker_id,
       w.hostname,
       w.pid,
       w.queues,
       w.started_at,
       w.last_seen_at,
       coalesce(b.busy_ms, 0)::bigint AS busy_ms,
       (LEAST(
            EXTRACT(EPOCH FROM statement_timestamp() - w.started_at),
            EXTRACT(EPOCH FROM $1::interval)
        ) * 1000.0)::float8 AS observed_ms,
       CASE WHEN LEAST(
                    EXTRACT(EPOCH FROM statement_timestamp() - w.started_at),
                    EXTRACT(EPOCH FROM $1::interval)
                ) > 0
            THEN coalesce(b.busy_ms, 0)::float8 / (
                     LEAST(
                         EXTRACT(EPOCH FROM statement_timestamp() - w.started_at),
                         EXTRACT(EPOCH FROM $1::interval)
                     ) * 1000.0)
            END AS busy_ratio
FROM "{schema}".workers w
LEFT JOIN (
    SELECT u.worker_id, sum(u.duration_ms)::bigint AS busy_ms
    FROM (
        SELECT a.worker_id, a.duration_ms
        FROM "{schema}".job_attempts a
        WHERE a.started_at >= statement_timestamp() - $1::interval
          AND ($2::uuid IS NULL OR a.worker_id = $2::uuid)
        UNION ALL
        SELECT a.worker_id, a.duration_ms
        FROM "{schema}".job_attempts_archive a
        WHERE a.started_at >= statement_timestamp() - $1::interval
          AND ($2::uuid IS NULL OR a.worker_id = $2::uuid)
    ) u
    GROUP BY u.worker_id
) b ON b.worker_id = w.id
WHERE ($2::uuid IS NULL OR w.id = $2::uuid)
ORDER BY w.last_seen_at DESC"""


async def fetch_worker_busy_ratio(
    conn: ConnLike,
    *,
    schema: str,
    window: timedelta,
    worker_id: UUID | None = None,
) -> list[dict[str, Any]]:
    """Per-worker busy ratio over the trailing *window* — summed attempt
    ``duration_ms`` (live attempts + archive twin) against the
    worker's tenure, capped at the window.

    * ``busy_ratio`` — busy_ms ÷ observed_ms, where observed_ms is the
      window the worker actually existed for (tenure capped at the
      window).  Near zero across a sustained window on a worker still
      heartbeating is the idle-worker shape; near one is saturation.
    * ``worker_id`` filters one worker down (the idle-worker question is
      always asked about one worker); the default fleet read groups
      the whole window in one pass.  Both arms are bounded by
      ``started_at`` — the live side's btree Index Cond, the archive
      side's chunk pruning; within the surviving chunks the worker
      filter is a post-scan Filter (see the SQL's comment for why the
      archive's PK cannot serve a ``worker_id`` seek).

    The window must be positive.  ``busy_ms`` counts attempts the
    worker RAN (duration_ms is the attempt's own stamp); a worker that
    claimed but never ran contributes zero — the same shape a
    no-traffic window produces.
    """
    if window <= timedelta(0):
        raise ValueError(f"busy-ratio window must be positive, got {window!r}")
    s = _require_ident(schema)
    sql = _WORKER_BUSY_SQL.format(schema=s)
    rows = await conn.fetch(sql, window, worker_id)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [dict(r) for r in rows]


# ── 4. Drain estimation ─────────────────────────────────────────────────


# Per-queue drain estimate: due depth against the queue's own realised
# throughput over the trailing window.  Terminalisations are the same
# live + archive union the wait distribution and the overprovisioning
# read ($1 = window); completions_per_second normalizes them;
# eta_seconds divides due depth by that rate.  When the window carried
# no traffic the rate is zero and the estimate is honestly NULL —
# has_traffic = false says so explicitly rather than letting a
# division-by-zero masquerade as "already drained".  The armed wave's
# min/max scheduled_at rides along: the incoming future work the
# estimate does not include (the estimate counts the due population
# only; the wave lands after it).
_QUEUE_DRAIN_SQL = """\
WITH {_DUE_CTE},
{_ARMED_CTE},
{_DONE_CTE},
{_QUEUES_CTE}
SELECT q.queue,
       coalesce(d.depth, 0)::int AS depth,
       coalesce(dn.terminalisations, 0)::int AS terminalisations,
       (coalesce(dn.terminalisations, 0)::float8
            / EXTRACT(EPOCH FROM $1::interval)::float8)::float8 AS completions_per_second,
       (coalesce(dn.terminalisations, 0) > 0)::boolean AS has_traffic,
       CASE WHEN coalesce(dn.terminalisations, 0) > 0
            THEN coalesce(d.depth, 0)::float8
                 / (dn.terminalisations::float8
                    / EXTRACT(EPOCH FROM $1::interval)::float8)
            END AS eta_seconds,
       coalesce(a.scheduled_depth, 0)::int AS scheduled_depth,
       a.wave_min_scheduled_at,
       a.wave_max_scheduled_at
FROM queues q
LEFT JOIN due d ON d.queue = q.queue
LEFT JOIN armed a ON a.queue = q.queue
LEFT JOIN done dn ON dn.queue = q.queue
ORDER BY q.queue"""


def _build_drain_sql(schema: str) -> str:
    """Return the per-queue drain-estimate SQL (schema baked in).

    Wholly composed of the shared CTE arms (due, armed, done, queues) at
    the drain statement's bind positions: the window is ``$1`` on both
    the finished bounds and the rate normalization.
    """
    s = _require_ident(schema)
    return _QUEUE_DRAIN_SQL.format(
        schema=s,
        _DUE_CTE=_DUE_CTE.format(schema=s, _DUE_NOW=_DUE_NOW),
        _ARMED_CTE=_ARMED_CTE.format(schema=s, _DUE_NOW=_DUE_NOW),
        _DONE_CTE=_DONE_CTE.format(
            schema=s, _TERMINAL_IN=_TERMINAL_IN, _FINISHED_BOUND=_FINISHED_BOUND
        ),
        _QUEUES_CTE=_QUEUES_CTE.format(
            arms="due\n    UNION SELECT queue FROM armed\n    UNION SELECT queue FROM done"
        ),
    )


async def fetch_drain_estimates(
    conn: ConnLike,
    *,
    schema: str,
    window: timedelta,
) -> list[dict[str, Any]]:
    """Per-queue seconds-to-drain over the trailing *window*.

    * ``eta_seconds`` — due depth ÷ (terminalisations over the window,
      normalized to completions per second).  This is a THROUGHPUT
      extrapolation, not a promise: it assumes the next window looks
      like the last one, that the queue's workers stay up, and that
      nothing enqueues behind the current depth.
    * ``has_traffic`` — false when the window carried no
      terminalisations: ``eta_seconds`` is NULL and the honest
      confidence caveat is "no traffic in the window, estimate
      undefined" — never zero, which would read as "already drained".
      Widen the window (up to the archive retention floor) before
      trusting anything else.
    * ``scheduled_depth`` with ``wave_min_scheduled_at`` /
      ``wave_max_scheduled_at`` — the future-armed population the
      estimate does not include: the incoming wave's span.  A queue
      can drain its due depth into an immediately re-arming wave; the
      two numbers together are the real picture.

    The window must be positive; on hypertables the archive side
    prunes to the window's chunks, and a window older than the
    archive retention counts only what survived (the retention floor
    is the analytics floor).
    """
    if window <= timedelta(0):
        raise ValueError(f"drain window must be positive, got {window!r}")
    s = _require_ident(schema)
    sql = _build_drain_sql(s)
    rows = await conn.fetch(sql, window)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [dict(r) for r in rows]


# ── 5. Cron fan-out ledger ──────────────────────────────────────────────


# Per-schedule fan-out ledger.  Provenance is the jobs-row metadata
# stamp the cron tick writes (metadata->>'cron_schedule_id'); the
# per-schedule seeks go through the gin index jobs_metadata_gin_idx
# (jsonb_path_ops) with a bound containment
# metadata @> jsonb_build_object('cron_schedule_id', s.id::text) —
# jsonb_path_ops indexes only containment, so the existence operator
# (?) would be a full-scan filter while the bound @> is an Index Cond
# per schedule row of the (operator-sized) config table's nested-loop
# inner side.
#
# One lateral per side (live, archive), each counting four windows of
# the schedule's own fire history in one seek:
#
# * fires_window   — enqueued in the current window (created_at in
#   [now - $1, now)), live + archive union.
# * cleared_window — of those, terminalised (the same closed status
#   set the prune sweep archives).  Clearance lags fires by
#   construction at the window's right edge; the ratio is a trend,
#   not an instant.
# * fires_prior / cleared_prior — the prior equal window
#   (created_at in [now - $2, now - $1), $2 = 2 x window, bound in
#   Python).  Archive rows are terminal by definition, so the archive
#   side's cleared counts are its fires.
# * outstanding    — the schedule's non-terminal population right
#   now, windowless: the backlog the fleet still owes, including the
#   future-armed fires (dst allof's second occurrence and any
#   forward-stamped enqueue — both by design).
#
# Index discipline per arm.  The live arm seeks the gin index
# (jobs_metadata_gin_idx) per schedule — jsonb_path_ops indexes only
# containment, so the bound @> is an Index Cond per schedule row of
# the (operator-sized) config table's nested-loop inner side.  The
# archive arm cannot seek a gin (the archive carries a tags gin, not a
# metadata gin), so it takes the archive's finished_at anchor instead:
# a fire created inside the last two windows cannot have finished
# before the prior window's start (finishing is strictly after
# creating), so ``finished_at >= statement_timestamp() - $2`` is
# logically implied by the created_at arms and drops NOTHING — while
# making the bound an Index Cond on jobs_archive_finished_at_idx on
# vanilla Postgres and the chunk-pruning key on hypertables, instead
# of a full-archive scan per schedule.
#
# The archive arm's cleared filters carry the same created_at windows as
# the live arm's.  cleared_window may keep only its lower bound because
# ``created_at`` is the enqueue statement's transaction-start now() and
# so is always strictly before this read's statement_timestamp() — the
# upper bound would be vacuously true.  cleared_prior's upper bound is
# not vacuous: without it a current-window fire that finished and pruned
# fast (a short prune retention against a long window — a supported
# configuration) counts as a prior-window clearance, inflating
# cleared_prior and silently suppressing runaway_trending (pinned by
# tests/test_insights.py's attack wave).
#
# runaway_trending is true when fires > cleared in both the current
# and the prior window: two consecutive windows of fan-out outrunning
# clearance is the runaway shape (one window is a burst; two is a
# trend).  dst allof legitimately doubles a fire in the overlap hour —
# read the ledger against the schedule's dst_strategy before calling
# that a runaway.  A budget-deferred fire enqueues no row: its window
# reads zero here, and the deferral's record is the
# taskq.cron.budget_deferrals counter, not this ledger.
_CRON_LEDGER_SQL = """\
SELECT s.id AS schedule_id,
       s.actor,
       s.cron_expr,
       s.timezone,
       s.dst_strategy,
       s.enabled,
       (coalesce(f.fires_window, 0) + coalesce(a.fires_window, 0))::int AS fires_window,
       (coalesce(f.cleared_window, 0) + coalesce(a.cleared_window, 0))::int AS cleared_window,
       (coalesce(f.fires_prior, 0) + coalesce(a.fires_prior, 0))::int AS fires_prior,
       (coalesce(f.cleared_prior, 0) + coalesce(a.cleared_prior, 0))::int AS cleared_prior,
       coalesce(f.outstanding, 0)::int AS outstanding,
       (coalesce(f.fires_window, 0) + coalesce(a.fires_window, 0)
            > coalesce(f.cleared_window, 0) + coalesce(a.cleared_window, 0)
        AND coalesce(f.fires_prior, 0) + coalesce(a.fires_prior, 0)
            > coalesce(f.cleared_prior, 0) + coalesce(a.cleared_prior, 0))::boolean
           AS runaway_trending
FROM "{schema}".cron_schedules s
LEFT JOIN LATERAL (
    SELECT
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $1::interval
                          AND j.created_at < statement_timestamp()) AS fires_window,
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $1::interval
                          AND j.created_at < statement_timestamp()
                          AND j.status IN ({_TERMINAL_IN})) AS cleared_window,
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $2::interval
                          AND j.created_at < statement_timestamp() - $1::interval) AS fires_prior,
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $2::interval
                          AND j.created_at < statement_timestamp() - $1::interval
                          AND j.status IN ({_TERMINAL_IN})) AS cleared_prior,
        count(*) FILTER (WHERE j.status NOT IN ({_TERMINAL_IN})) AS outstanding
    FROM "{schema}".jobs j
    WHERE j.metadata @> jsonb_build_object('cron_schedule_id', s.id::text)
) f ON true
LEFT JOIN LATERAL (
    SELECT
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $1::interval
                          AND j.created_at < statement_timestamp()) AS fires_window,
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $1::interval) AS cleared_window,
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $2::interval
                          AND j.created_at < statement_timestamp() - $1::interval) AS fires_prior,
        count(*) FILTER (WHERE j.created_at >= statement_timestamp() - $2::interval
                          AND j.created_at < statement_timestamp() - $1::interval) AS cleared_prior,
        0::bigint AS outstanding
    FROM "{schema}".jobs_archive j
    WHERE j.metadata @> jsonb_build_object('cron_schedule_id', s.id::text)
      AND j.finished_at >= statement_timestamp() - $2::interval
) a ON true
ORDER BY s.actor"""


def _build_cron_ledger_sql(schema: str) -> str:
    """Return the per-schedule fan-out ledger SQL (schema baked in).

    Two LATERAL arms — live ``jobs`` and ``jobs_archive`` — join the
    config table so the GIN containment seek is bound per schedule id
    (jsonb_path_ops indexes only ``@>``; an existence filter would
    full-scan).  Each schedule row carries fires and clearance over
    the current window, the same pair over the PRIOR equal window
    (``$2`` = twice the window, the trend's second sample), the
    windowless outstanding backlog, and the runaway verdict.
    """
    s = _require_ident(schema)
    return _CRON_LEDGER_SQL.format(schema=s, _TERMINAL_IN=_TERMINAL_IN)


async def fetch_cron_ledger(
    conn: ConnLike,
    *,
    schema: str,
    window: timedelta,
) -> list[dict[str, Any]]:
    """Per-schedule cron fan-out ledger over the trailing *window*.

    * ``fires_window`` / ``cleared_window`` — jobs enqueued by the
      schedule in the window (provenance ``metadata cron_schedule_id``,
      live + archive UNION) and how many of those are terminalised.
    * ``fires_prior`` / ``cleared_prior`` — the PRIOR equal window
      (``$2`` = twice the window): the trend's second sample.
    * ``outstanding`` — the schedule's non-terminal population right
      now, windowless: the backlog the fleet still owes, future-armed
      fires included (by design).
    * ``runaway_trending`` — TRUE when fires > cleared in both the
      current and the prior window.  One window is a burst; two
      consecutive is the runaway shape.

    Confounds the verdict's reader must hold: DST ``allof``
    legitimately doubles a fire in the overlap hour (read against
    ``dst_strategy``); a budget-deferred fire enqueues no row, so a
    deferral reads as zero fires here, not as a growing backlog (its
    record is the ``taskq.cron.budget_deferrals`` counter).
    """
    if window <= timedelta(0):
        raise ValueError(f"cron ledger window must be positive, got {window!r}")
    s = _require_ident(schema)
    sql = _build_cron_ledger_sql(s)
    rows = await conn.fetch(sql, window, 2 * window)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [dict(r) for r in rows]


# ── 6. Queue status counts ──────────────────────────────────────────────


QUEUE_STATUS_COUNTS_LIMIT_CEILING: Final[int] = 200
"""The largest queue page :func:`fetch_queue_status_counts` will answer.

A module-level ceiling rather than a caller's choice: the read backs one
operator page per fleet-wide snapshot, so capping the returned page size
bounds the response payload (not the underlying grouped scan work).
``limit`` above this raises instead of being clamped, so a caller that
believes it read 500 queues never renders 200 as if that were all of them.
"""

# The queue-cap bucket name expression, composed from the reserved prefix the
# bootstrap path registers under (never a literal copy of it).  Admission and
# the acquire/release statements name a queue's fleet-wide cap bucket exactly
# this way, so the equality below is the bucket's own identity rather than a
# prefix parse.  It is ALSO what keeps the per-partition tenant namespace out
# of these counts: a partition bucket starts ``taskq:global:partition:``, so
# it can never equal a queue-cap bucket name.
_QUEUE_CAP_BUCKET_EXPR = f"'{QUEUE_CONCURRENCY_PREFIX}' || ql.name"

# Per-queue live census: one row per queue that has work or configuration,
# plus the stored configuration and the queue-cap occupancy, ranked paused
# first and active next so a bounded page never drops the one state an
# operator must be able to act on (the admin queues page's own ordering rule).
#
# Each status arm is a separate CTE over the partial index shaped for exactly
# that status, so the census never touches the terminal history:
#
# * ``pending``: all pending rows through jobs_dispatch_idx (queue,
#   priority desc, scheduled_at) WHERE status = 'pending': index-served,
#   with actor_config primary-key lookups for the effective routing target,
#   and the same population the per-actor backlog gauge counts.
# * ``scheduled``: all armed rows through jobs_scheduled_wake_idx
#   (scheduled_at) WHERE status = 'scheduled'.  ``due_scheduled_count`` is
#   the subset whose scheduled_at has PASSED: rows the sweep has not
#   promoted yet, distinct from future-armed work that is on time.
# * ``running``: in-flight rows through jobs_running_lock_expires_idx
#   (lock_expires_at) WHERE status = 'running'.
#
# ``oldest_due_pending_age_s`` measures the due pending subset off
# ``scheduled_at`` (``scheduled_at <= statement_timestamp()``), matching
# ``scheduled`` and :func:`fetch_queue_imbalance`: a queue holding only
# future-dated pending rows (for example after lease reclaim backoff)
# reports NULL rather than a negative age. Both ``due_pending_count`` and
# ``oldest_due_pending_age_s`` use statement_timestamp() (stable), the module's
# two-clock rule.
#
# The cap arm walks the ``queues`` table (one row per configured queue, an
# operator-sized set) and probes each cap bucket by the reservation_slots
# primary key's leading column; it reads only the configured population, so a
# deployment minting one partition bucket per fairness key pays nothing here.
# ``held_slots`` is the same count the admin queues page reports as capacity
# in use (``job_id IS NOT NULL``); ``draining_slots`` is the subset a
# shrunken or cleared cap has marked non-reacquirable, work running ABOVE the
# new cap that retires as it finishes.
#
# The keys union includes the configured names as well as the ones the status
# arms mention: a queue with no job rows still carries a pause state and caps
# an operator must be able to see, and a queue with jobs but no ``queues`` row
# runs on the schema defaults and must still be listed.  A missing config row
# therefore reads NULL in every config column, never a fabricated default.
_QUEUE_STATUS_COUNTS_SQL = """\
WITH pending AS (
    SELECT __EFFECTIVE_ROUTING_QUEUE__ AS queue,
           count(*) AS pending_count,
           count(*) FILTER (WHERE {due_now})
               AS due_pending_count,
           min(j.scheduled_at) FILTER (WHERE {due_now})
               AS oldest_due_pending_at
    FROM "{schema}".jobs j
    LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor
    WHERE j.status = 'pending'
    GROUP BY __EFFECTIVE_ROUTING_QUEUE__
),
scheduled AS (
    SELECT __EFFECTIVE_ROUTING_QUEUE__ AS queue,
           count(*) AS scheduled_count,
           count(*) FILTER (WHERE {due_now})
               AS due_scheduled_count,
           min(j.scheduled_at) FILTER (WHERE {due_now})
               AS oldest_due_scheduled_at
    FROM "{schema}".jobs j
    LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor
    WHERE j.status = 'scheduled'
    GROUP BY __EFFECTIVE_ROUTING_QUEUE__
),
running AS (
    SELECT __EFFECTIVE_ROUTING_QUEUE__ AS queue,
           count(*) AS running_count
    FROM "{schema}".jobs j
    LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor
    WHERE j.status = 'running'
    GROUP BY __EFFECTIVE_ROUTING_QUEUE__
),
cap AS (
    SELECT ql.name AS queue,
           {_QUEUE_CAP_SLOT_COUNTS_SQL}
    FROM "{schema}".queues ql
    LEFT JOIN "{schema}".reservation_slots rs
           ON rs.bucket_name = {_QUEUE_CAP_BUCKET_EXPR}
    GROUP BY ql.name
),
queues AS (
    SELECT queue FROM pending
    UNION SELECT queue FROM scheduled
    UNION SELECT queue FROM running
    UNION SELECT name AS queue FROM "{schema}".queues
)
SELECT u.queue,
       coalesce(p.pending_count, 0)::int AS pending_count,
       coalesce(p.due_pending_count, 0)::int AS due_pending_count,
       EXTRACT(EPOCH FROM statement_timestamp() - p.oldest_due_pending_at)::float8
           AS oldest_due_pending_age_s,
       coalesce(s.scheduled_count, 0)::int AS scheduled_count,
       coalesce(s.due_scheduled_count, 0)::int AS due_scheduled_count,
       EXTRACT(EPOCH FROM statement_timestamp() - s.oldest_due_scheduled_at)::float8
           AS oldest_due_scheduled_age_s,
       coalesce(r.running_count, 0)::int AS running_count,
       cfg.mode,
       cfg.paused_at,
       EXTRACT(EPOCH FROM statement_timestamp() - cfg.paused_at)::float8 AS paused_age_s,
       cfg.max_concurrent,
       cfg.max_concurrent_per_key,
       coalesce(c.held_slots, 0)::int AS held_slots,
       coalesce(c.draining_slots, 0)::int AS draining_slots
FROM queues u
LEFT JOIN pending p ON p.queue = u.queue
LEFT JOIN scheduled s ON s.queue = u.queue
LEFT JOIN running r ON r.queue = u.queue
LEFT JOIN "{schema}".queues cfg ON cfg.name = u.queue
LEFT JOIN cap c ON c.queue = u.queue
ORDER BY (cfg.paused_at IS NOT NULL) DESC,
         (coalesce(p.pending_count, 0) + coalesce(s.scheduled_count, 0)
          + coalesce(r.running_count, 0)) > 0 DESC,
         u.queue COLLATE "C"
LIMIT $1""".replace("__EFFECTIVE_ROUTING_QUEUE__", _LIVE_ROUTING_QUEUE_SQL)


def _build_queue_status_counts_sql(schema: str) -> str:
    """Return the per-queue status census SQL (schema baked in).

    The builders are called directly by the contract pin and the EXPLAIN
    checks, so each validates the schema rather than trusting the fetcher's
    call.
    """
    s = _require_ident(schema)
    return _QUEUE_STATUS_COUNTS_SQL.format(
        schema=s,
        due_now=_DUE_NOW,
        _QUEUE_CAP_BUCKET_EXPR=_QUEUE_CAP_BUCKET_EXPR,
        _QUEUE_CAP_SLOT_COUNTS_SQL=queue_cap_slot_counts_sql("rs"),
    )


async def fetch_queue_status_counts(
    conn: ConnLike,
    *,
    schema: str,
    limit: int = QUEUE_STATUS_COUNTS_LIMIT_CEILING,
) -> list[dict[str, Any]]:
    """Per-queue live status census, stored configuration and cap occupancy.

    One row per queue carrying work or a ``queues`` row, paused first, then
    active queues, then idle ones by name (the page boundary must never
    depend on the cluster's collation, so the tie-break is ``COLLATE "C"``).

    * ``pending_count`` / ``due_pending_count`` / ``oldest_due_pending_age_s``:
      every pending row, with the claimable (due) subset and the oldest due
      pending row's age off ``scheduled_at`` (NULL when no pending row is
      due yet, so future-dated pending rows never report a negative age).
    * ``scheduled_count`` / ``due_scheduled_count`` /
      ``oldest_due_scheduled_age_s``: armed rows, and the subset already
      past its ``scheduled_at`` whose promotion the sweep has not run.
    * ``running_count``: in-flight rows, attributed to their effective
      routing queue like every live status (a claimed override row counts
      under the target its worker serves, not its placement label).
    * ``mode`` / ``paused_at`` / ``paused_age_s`` / ``max_concurrent`` /
      ``max_concurrent_per_key``: the queue's stored configuration, NULL
      throughout when the queue has no ``queues`` row and runs on the
      schema defaults.
    * ``held_slots`` / ``draining_slots``: the queue-cap reservation
      bucket's occupancy: the slots a job currently holds (the same count
      the admin queues page reports as capacity in use, an expired lease
      awaiting reclaim included) and the subset a shrunken or cleared cap
      has marked non-reacquirable.

    *limit* is strictly bounded by :data:`QUEUE_STATUS_COUNTS_LIMIT_CEILING`
    and the statement asks one row BEYOND it, so the answer carries up to
    ``limit + 1`` rows and a caller detects truncation as
    ``len(rows) > limit``.  The fetcher does not slice: the overfetch row is
    the caller's evidence, not a row to render.

    Eligibility rules for a caller's look-ahead page live with the caller;
    this is one consistent snapshot of one fleet at one instant.
    """
    if not 1 <= limit <= QUEUE_STATUS_COUNTS_LIMIT_CEILING:
        msg = (
            f"queue status limit must be between 1 and "
            f"{QUEUE_STATUS_COUNTS_LIMIT_CEILING}, got {limit!r}"
        )
        raise ValueError(msg)
    s = _require_ident(schema)
    sql = _build_queue_status_counts_sql(s)
    rows = await conn.fetch(sql, limit + 1)
    return [dict(r) for r in rows]


# ── 7. Failure windows ──────────────────────────────────────────────────

# The two windowed failure reads share their population definition: the
# failure class (literal labels, see _FAILURE_IN) over the last 2 x window,
# live rows UNION the archive, both sides bounded on finished_at so each arm
# is an index-only two-branch seek on its failure index.  The summary splits
# that population into current/prior windows; the trend re-bins it into the
# trend buckets.
#
# The window bounds are statement_timestamp() (STABLE), which is what keeps
# them Index Conds on jobs_finished_at_idx (status, finished_at) and
# jobs_archive_status_finished_at_idx (status, finished_at), and what prunes
# the archive side to the window's chunks on hypertables.  Neither read
# counts a FUTURE finished_at: the windows end at the statement's own
# instant, so a clock-skewed row cannot be counted twice or early.
_FAILURE_RECENT_ARMS = """\
    SELECT j.status, j.finished_at
    FROM "{schema}".jobs j
    WHERE j.status IN ({failure_in})
      AND j.finished_at >= statement_timestamp() - $1::interval * 2
      AND j.finished_at <= statement_timestamp()
    UNION ALL
    SELECT j.status, j.finished_at
    FROM "{schema}".jobs_archive j
    WHERE j.status IN ({failure_in})
      AND j.finished_at >= statement_timestamp() - $1::interval * 2
      AND j.finished_at <= statement_timestamp()"""

# Always exactly one row: the current window is [as_of - window, as_of] and
# the prior one is [as_of - 2 x window, as_of - window), both halves of the
# same statement's clock, so a caller compares them without a second read and
# without app-clock skew between the two.
_FAILURE_SUMMARY_SQL = """\
WITH recent AS (
{failure_arms}
)
SELECT statement_timestamp() AS as_of,
       count(*) FILTER (WHERE j.status = 'failed'
                        AND j.finished_at >= statement_timestamp() - $1::interval)
           AS current_failed,
       count(*) FILTER (WHERE j.status = 'crashed'
                        AND j.finished_at >= statement_timestamp() - $1::interval)
           AS current_crashed,
       count(*) FILTER (WHERE j.status = 'failed'
                        AND j.finished_at < statement_timestamp() - $1::interval)
           AS prior_failed,
       count(*) FILTER (WHERE j.status = 'crashed'
                        AND j.finished_at < statement_timestamp() - $1::interval)
           AS prior_crashed
FROM recent j"""


def _build_failure_summary_sql(schema: str) -> str:
    """Return the current-versus-prior failure summary SQL (schema baked in)."""
    s = _require_ident(schema)
    return _FAILURE_SUMMARY_SQL.format(
        failure_arms=_FAILURE_RECENT_ARMS.format(schema=s, failure_in=_FAILURE_IN)
    )


async def fetch_failure_summary(
    conn: ConnLike,
    *,
    schema: str,
    window: timedelta,
) -> dict[str, Any]:
    """Terminal failure counts, current window against the prior one.

    One row, always, carrying the database clock the comparison was made on:

    * ``as_of``: ``statement_timestamp()`` at the read.
    * ``current_failed`` / ``current_crashed``: rows that terminalled
      ``failed`` / ``crashed`` in ``[as_of - window, as_of]``.
    * ``prior_failed`` / ``prior_crashed``: the immediately preceding equal
      window ``[as_of - 2 x window, as_of - window)``.

    Live ``jobs`` rows and already-pruned ``jobs_archive`` rows are UNIONed
    with literal failure statuses, so each arm is the failure index's own
    two-branch seek and archived successes are never visited.

    *window* must be positive.  On hypertables a window older than the
    archive retention answers over the surviving chunks: the retention
    floor is the analytics floor.
    """
    if window <= timedelta(0):
        raise ValueError(f"failure window must be positive, got {window!r}")
    s = _require_ident(schema)
    sql = _build_failure_summary_sql(s)
    row = await conn.fetchrow(sql, window)
    assert row is not None  # the four-aggregate SELECT always answers one row
    return dict(row)


# The dense failure trend.  The series is generated in the DATABASE clock
# domain so the buckets and the counts cannot drift apart between app and
# server clocks:
#
# * ``series``: ``$3`` bucket starts on the grid ``date_bin`` snaps each row
#   to (``as_of`` is the grid's origin, so a bin starts at ``as_of - j x
#   bucket`` for a whole ``j``).  Anchoring the grid on ``as_of`` (rather than
#   a calendar epoch) makes the NEWEST bucket the one closing at the read's
#   instant and makes the series dense by construction: gaps are zero rows
#   joined in, never missing rows in the answer.  The offsets run from 1 to
#   ``$3`` because a bin's start is always strictly before ``as_of``; starting
#   at 0 would add an always-empty bin at ``as_of`` and drop the bucket that
#   holds the population's oldest instant. A row stamped exactly at ``as_of``
#   is the one exception to bare ``date_bin`` labelling: it would land in an
#   unreturned bin at ``as_of``, so the counts arm assigns it to the newest
#   bucket, whose right edge is inclusive.
# * ``recent``: the summary's population, re-binned.
# * ``counts``: one row per populated bin; the LEFT JOIN zero-fills the
#   rest.
#
# The oldest bucket is partial only when ``2 x window`` is not a whole
# multiple of the bucket size; the value is "failures inside the window that
# fall in this bucket", which is still exact.
_FAILURE_TREND_SQL = """\
WITH bounds AS (
    SELECT statement_timestamp() AS as_of
),
series AS (
    SELECT b.as_of - (j * $2::interval) AS bucket_start
    FROM bounds b
    CROSS JOIN generate_series(1, $3::int) AS j
),
recent AS (
{failure_arms}
),
counts AS (
    SELECT CASE
               WHEN r.finished_at = statement_timestamp()
                   THEN statement_timestamp() - $2::interval
               ELSE date_bin($2::interval, r.finished_at, statement_timestamp())
           END AS bucket_start,
           count(*) FILTER (WHERE r.status = 'failed') AS failed_count,
           count(*) FILTER (WHERE r.status = 'crashed') AS crashed_count
    FROM recent r
    GROUP BY CASE
                 WHEN r.finished_at = statement_timestamp()
                     THEN statement_timestamp() - $2::interval
                 ELSE date_bin($2::interval, r.finished_at, statement_timestamp())
             END
)
SELECT s.bucket_start,
       coalesce(c.failed_count, 0) AS failed_count,
       coalesce(c.crashed_count, 0) AS crashed_count
FROM series s
LEFT JOIN counts c ON c.bucket_start = s.bucket_start
ORDER BY s.bucket_start"""

# The most points a trend answer may carry: a burn-rate sparkline is read at
# a glance, and every additional point is another GROUP BY group and another
# row in the JSON.  200 leaves headroom over the closed preset map (24 to 28
# points) without letting a caller mint an unbounded series.
_TREND_BUCKET_CEILING: Final[int] = 200


def _build_failure_trend_sql(schema: str) -> str:
    """Return the dense failure-trend SQL (schema baked in)."""
    s = _require_ident(schema)
    return _FAILURE_TREND_SQL.format(
        failure_arms=_FAILURE_RECENT_ARMS.format(schema=s, failure_in=_FAILURE_IN)
    )


def _trend_bucket_count(window: timedelta, bucket: timedelta) -> int:
    """The number of bucket origins covering ``2 x window``.

    Integer timedelta arithmetic, so a window that is not a whole multiple of
    the bucket rounds UP rather than truncating the oldest sliver out of the
    series.
    """
    return -(-(2 * window) // bucket)


async def fetch_failure_trend(
    conn: ConnLike,
    *,
    schema: str,
    window: timedelta,
    bucket: timedelta,
) -> list[dict[str, Any]]:
    """Dense zero-filled failure trend over ``2 x window``, newest bucket last.

    One row per bucket, ascending by ``bucket_start``:

    * ``bucket_start``: the bucket's opening instant, on a grid anchored at
      the read's own ``statement_timestamp()``, so the newest bucket ends at
      the instant of the read.
    * ``failed_count`` / ``crashed_count``: terminal failures that
      terminalled inside that bucket, live + archived, literal failure
      statuses.  Empty buckets are present with zero counts: a missing bucket
      would read as a gap in the data instead of a quiet period.

    The series spans the same ``[as_of - 2 x window, as_of]`` population the
    summary compares, bucketed.  ``bucket`` must be positive and the series
    may not exceed ``_TREND_BUCKET_CEILING`` points; the preset pairing is
    :data:`INSIGHTS_TREND_BUCKETS`.  When ``2 x window`` is not a whole
    multiple of ``bucket`` the oldest bucket is partial and the count rounds
    up, so no window sliver is dropped.
    """
    if window <= timedelta(0):
        raise ValueError(f"failure trend window must be positive, got {window!r}")
    if bucket <= timedelta(0):
        raise ValueError(f"failure trend bucket must be positive, got {bucket!r}")
    bucket_count = _trend_bucket_count(window, bucket)
    if bucket_count > _TREND_BUCKET_CEILING:
        msg = (
            f"failure trend over {window!r} in {bucket!r} buckets is {bucket_count} "
            f"points, over the {_TREND_BUCKET_CEILING}-point ceiling"
        )
        raise ValueError(msg)
    s = _require_ident(schema)
    sql = _build_failure_trend_sql(s)
    rows = await conn.fetch(sql, window, bucket, bucket_count)
    return [dict(r) for r in rows]


# ── 8. Open dead-letter summary ─────────────────────────────────────────


async def fetch_open_dead_letter_summary(
    conn: ConnLike,
    *,
    schema: str,
    sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
) -> dict[str, Any]:
    """The open dead-letter queue in one bounded row.

    * ``open_count``: exact below the cap; the sampled FLOOR (``sample_cap``)
      when the open population is larger, matching the backend's bounded
      summary rather than claiming an unbounded count. The leader gauge
      publishes its raw look-ahead depth instead, saturating at
      ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1``.
    * ``depth_capped``: whether the open population exceeded that cap;
      exactly at the cap the answer is complete and this is false.
    * ``oldest_open_at``: the oldest OPEN episode's entry instant, NULL when
      none is open (never a fabricated timestamp).
    * ``oldest_open_age_s``: that episode's age in seconds on the database
      clock; exact even when the depth is truncated, because it is a separate
      index read.

    Runs the one sample statement :mod:`taskq.dlq` owns, which the backend's
    ``dead_letter_summary`` and the leader's depth/age gauges also execute, so
    all three callers share the open-population and oldest-age semantics. The
    statement's ordered-index plan controls are transaction-local, which is
    why the read opens its own transaction; a caller already inside one gets
    a savepoint whose GUCs end with the enclosing transaction.

    A schema with no ``dead_letter_entries`` table (a pre-``01.00.48``
    installation) raises rather than reporting an empty queue: this read has
    no install ledger to classify it against, and a fleet snapshot must not
    present a missing table as a healthy one.
    """
    if sample_cap < 1:
        raise ValueError(f"sample_cap must be >= 1, got {sample_cap!r}")
    s = _require_ident(schema)
    sql = _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE.format(schema=s)
    # One row past the cap makes "at cap" distinguishable from "over cap".
    # Clamp that look-ahead to PostgreSQL's int8 LIMIT domain: sys.maxsize is
    # the backend summary's established spelling for no practical cap.
    fetch_limit = min(sample_cap + 1, BIGINT_MAX)
    async with conn.transaction(readonly=True):
        await conn.execute(DEAD_LETTER_SAMPLE_PLAN_CONTROLS_SQL)
        row = await conn.fetchrow(sql, fetch_limit)
    assert row is not None  # both arms are aggregates over one row apiece
    depth = int(row["depth"])
    truncated = depth > sample_cap
    oldest_open_at = row["oldest_open_at"]
    oldest_age = row["oldest_age_seconds"]
    return {
        "open_count": sample_cap if truncated else depth,
        "depth_capped": truncated,
        "oldest_open_at": oldest_open_at,
        "oldest_open_age_s": None if oldest_age is None else float(oldest_age),
    }


# ── Round-robin partition occupancy: one queue's tenant buckets ────────


QUEUE_PARTITIONS_DEFAULT_LIMIT: Final[int] = 50
"""Partitions per page when the caller names no ``limit``."""

QUEUE_PARTITIONS_LIMIT_CEILING: Final[int] = 200
"""The largest page the partition listing will ever answer.

A module-level ceiling rather than a caller's choice: the read is an
operator inspection of a live queue, and an unbounded page over a
high-cardinality tenant population would turn one page view into a
full-namespace scan. ``limit`` above this raises instead of being
clamped, so a caller that believes it read 500 partitions never
renders 200 as if that were all of them.
"""

#: The partial index predicate the statement below repeats verbatim, built
#: from the reserved-prefix constant so the SQL and the index cannot drift.
#: A predicate cannot be a bind parameter, so the prefix is interpolated as
#: this module's own constant, never caller data.
_PARTITION_BUCKET_PREDICATE = (
    f"left(rs.bucket_name, {len(QUEUE_PARTITION_CONCURRENCY_PREFIX)}) "
    f"= '{QUEUE_PARTITION_CONCURRENCY_PREFIX}'"
)

# One row per partition bucket of ONE queue that currently holds leased
# work: the answer to "which tenants are spending this queue's budget".
#
# The population, the ordering and the page boundary all come from
# ``reservation_slots_partition_held_idx``: its predicate is repeated
# verbatim below (a partial index serves a query only when the planner can
# prove the query implies it), its leading expression (the queue segment of
# the bucket name) is the equality seek, and the (bucket_name, slot_index)
# columns after it supply the index-ordered walk the keyset page advances
# along. The extra lease filter stays inside the same index: the included
# lease_expires_at column is the one it reads.
#
# The LIMIT sits on the GROUPED buckets, never on the underlying slot rows:
# a page of 20 partitions is 20 complete counts. A LIMIT over the slot rows
# would cut a bucket mid-way and report a tenant as holding less than it
# does - the one number an operator reads this page to get. The overfetch
# row that tells the caller another page exists is therefore one BUCKET
# over, which is why the fetcher asks for ``limit + 1``.
#
# ``held_slots`` counts every live worker-held lease. ``occupied_in_cap``
# counts only the rows below the queue's current budget, the units the
# claim-time damper charges. An expired lease is free capacity, and a live row
# above a shrunken budget is draining surplus: held work, but not occupancy
# that suppresses another claim.
#
# The bucket name carries the queue and a SHA-256 digest of the fairness
# key, never the key itself, so neither this row nor anything rendered from
# it exposes the raw fairness key.
_PARTITION_OCCUPANCY_SQL = """\
WITH partitions AS (
    SELECT rs.bucket_name,
           count(*)::int AS held_slots,
           count(*) FILTER (
               WHERE rs.slot_index < (
                   SELECT q.max_concurrent_per_key
                   FROM "{schema}".queues q
                   WHERE q.name = split_part(rs.bucket_name, ':', 4)
               )
           )::int AS occupied_in_cap
    FROM "{schema}".reservation_slots rs
    WHERE rs.keyed
      AND rs.job_id IS NOT NULL
      AND rs.held_by_worker_id IS NOT NULL
      AND {_PARTITION_BUCKET_PREDICATE}
      AND split_part(rs.bucket_name, ':', 4) = $1
      AND (rs.lease_expires_at IS NULL OR rs.lease_expires_at >= statement_timestamp())
      AND ($2::text IS NULL OR rs.bucket_name > $2::text)
    GROUP BY rs.bucket_name
    ORDER BY rs.bucket_name
    LIMIT $3
)
SELECT p.bucket_name,
       split_part(p.bucket_name, ':', 5) AS partition_digest,
       p.held_slots,
       p.occupied_in_cap,
       q.max_concurrent_per_key
FROM partitions p
LEFT JOIN "{schema}".queues q ON q.name = split_part(p.bucket_name, ':', 4)
ORDER BY p.bucket_name"""


def _build_partition_occupancy_sql(schema: str) -> str:
    """Return the partition-occupancy SQL (schema baked in).

    The single statement the fetcher runs; the builder is called directly
    by the contract pin and the EXPLAIN checks, which is why it validates
    the schema itself rather than trusting the fetcher's call.
    """
    s = _require_ident(schema)
    return _PARTITION_OCCUPANCY_SQL.format(
        schema=s, _PARTITION_BUCKET_PREDICATE=_PARTITION_BUCKET_PREDICATE
    )


@dataclass(frozen=True, slots=True)
class QueuePartitionOccupancy:
    """One tenant partition of a round-robin queue that holds work now.

    ``partition_digest`` is the full SHA-256 digest of the partition's
    fairness key. Operator surfaces and log lines carry its prefix, so an
    operator can correlate a page row with the denial or reconciliation event
    behind it. The raw key never appears in the partition bucket or this row.

    ``held_slots`` is the live worker-held slot count. ``occupied_in_cap`` is
    the live count below the queue's current budget, the occupancy the
    claim-time damper charges. ``max_concurrent_per_key`` is the queue's stored
    budget for one partition, ``NULL`` when the queue carries none: then this
    partition is bounded only by the queue's own ``max_concurrent``. A budget
    cleared or lowered after the bucket materialised reads as the value stored
    NOW, while the bucket's holders finish against the old one.
    """

    partition_digest: str
    held_slots: int
    occupied_in_cap: int
    max_concurrent_per_key: int | None


@dataclass(frozen=True, slots=True)
class QueuePartitionPage:
    """One page of a queue's active partitions, plus the next page's cursor.

    ``next_after`` is ``None`` when this page is the last one. Otherwise it
    is the opaque keyset cursor to pass back as ``after``; the fetcher
    derives it from the page's own last bucket, so a caller never builds a
    cursor itself.
    """

    partitions: tuple[QueuePartitionOccupancy, ...]
    next_after: str | None


async def fetch_queue_partitions(
    conn: ConnLike,
    *,
    schema: str,
    queue: str,
    limit: int = QUEUE_PARTITIONS_DEFAULT_LIMIT,
    after: str | None = None,
) -> QueuePartitionPage:
    """One bounded page of *queue*'s active tenant partitions.

    Answers "which fairness-key partitions are holding this round-robin
    queue's per-partition budget right now", live-lease slots only:

    * ``partition_digest`` - the partition's fairness-key digest (see
      :class:`QueuePartitionOccupancy`); the key is absent from the bucket and row.
    * ``held_slots`` - every live slot it currently holds, including surplus.
    * ``occupied_in_cap`` - the live slots below the current budget, the
      occupancy the claim-time damper charges.
    * ``max_concurrent_per_key`` - the queue's stored budget, so a row
      reads as "3 of 4" without a second lookup, and ``NULL`` says the
      budget was cleared after the bucket materialised.

    Keyset-paginated over complete partitions: a partition never straddles
    a page boundary and its count is always whole. The result carries at
    most *limit* partitions plus ``next_after`` for the following page.
    The walk is over a LIVE population, so a partition that starts holding
    between two page reads can land behind the cursor; the next walk from
    the first page sees it.

    *queue* is required: the whole read is an equality seek on the queue
    segment of the bucket name, which is the leading column of
    ``reservation_slots_partition_held_idx``, so a page costs the partitions
    that actually hold work - never the namespace. A fleet-wide listing is a
    different read with no such access path, and no operator surface asks
    for it.

    Raises :class:`ValueError` when *limit* is outside
    ``1..QUEUE_PARTITIONS_LIMIT_CEILING`` or *after* is not one of *queue*'s
    partition cursors: a page boundary the caller cannot have got from this
    function is a caller bug, and answering it with an empty or restarted
    page would hide the mistake behind a plausible result.
    """
    if not 1 <= limit <= QUEUE_PARTITIONS_LIMIT_CEILING:
        msg = (
            f"queue partition limit must be between 1 and "
            f"{QUEUE_PARTITIONS_LIMIT_CEILING}, got {limit!r}"
        )
        raise ValueError(msg)
    if after is not None:
        cursor_prefix = f"{QUEUE_PARTITION_CONCURRENCY_PREFIX}{queue}:"
        digest = after[len(cursor_prefix) :] if after.startswith(cursor_prefix) else ""
        if (
            queue_partition_queue_of(after) != queue
            or len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)
        ):
            msg = (
                f"after must be a partition cursor of queue {queue!r} (the next_after "
                f"value a previous page returned), got {after!r}"
            )
            raise ValueError(msg)
    sql = _build_partition_occupancy_sql(schema)
    rows = await conn.fetch(sql, queue, after, limit + 1)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    page = rows[:limit]
    return QueuePartitionPage(
        partitions=tuple(
            QueuePartitionOccupancy(
                partition_digest=str(r["partition_digest"]),
                held_slots=int(r["held_slots"]),
                occupied_in_cap=int(r["occupied_in_cap"]),
                max_concurrent_per_key=(
                    None
                    if r["max_concurrent_per_key"] is None
                    else int(r["max_concurrent_per_key"])
                ),
            )
            for r in page
        ),
        next_after=str(page[-1]["bucket_name"]) if len(rows) > limit else None,
    )


# ── Stranded work: pending/scheduled rows no live path can progress ─────
#
# The one statement both consumers of the strand answer run: the leader's
# ``_stranded_jobs_loop`` (every tick, feeding the gauge and the warning
# events) and ``taskq doctor`` (on demand, mid-incident).  It classifies
# each pending/scheduled row into exactly one strand shape, in the
# statement's own precedence order, so a row is never double-counted and
# the two surfaces cannot describe one fleet differently:
#
# * ``workflow_root_missing`` (claim-fenced) wins outright: a workflow node
#   whose run's own ``__flow__`` root row is gone cannot resolve its body,
#   so no fence admits it.  Repairing the routing would not help — this is
#   control-plane corruption (restore the root, or quarantine the run).
# * ``no_actor_config`` (dispatch-invisible): dispatch derives its
#   candidate set from ``actor_config``, so a row whose actor has no config
#   row is invisible to every dispatch round and no deadline sweep touches
#   it.  Runner-up to the root-missing leg because that leg cannot progress
#   even with a config row present.
# * ``unserved_queue`` (dispatch-invisible): dispatch probes only the queues
#   the dispatching worker subscribes, so a row routed to a queue no
#   registered worker serves is invisible fleet-wide.  The queue tested is
#   the one dispatch would route on: for a re-pended row (``pending`` with
#   ``started_at`` set) that is the actor's stored assignment, not the label
#   the row carries — the label survives only as an audit trail of where the
#   row was first placed, and testing it reports healthy for exactly the
#   strand a queue move leaves behind when the target queue's consumers were
#   never started.  "Serves" means a LIVE worker subscribes the queue: a
#   worker row whose heartbeat is past the liveness window is not
#   dispatching, and until the stale-worker sweep removes it, counting it as
#   serving would hide the strand behind a dead row.
# * ``stamp_unresolved`` (dispatch-invisible, residual): the row carries a
#   ``metadata.hold`` stamp whose ``wf_signals`` hold is no longer
#   ``'held'``, so the dispatch fence refuses it until the leader's
#   hold-stamp reconcile clears the stamp.  It is the residual shape — a row
#   that would otherwise be routable — because the routing legs keep
#   precedence: neither would dispatch after the heal either.
#
# ``statement_timestamp()`` (STABLE) is the two-clock rule every sampler
# follows, and the liveness window is the admin UI's own setting, so the
# sweep, doctor and the ``taskq.queue.live_workers`` gauge share one edge.
#
# Two shapes keep the statement cheap on a hot ``jobs`` population:
# ``live_queues`` is computed ONCE per query (the ``MATERIALIZED`` directive
# pins it, so the fleet's live subscription set is not re-derived under every
# row the strand census scans), and the actor-config presence test reads the
# ``LEFT JOIN`` the statement already carries instead of probing
# ``actor_config`` a second time. ``actor`` is that table's primary key, so
# the join yields at most one row per job and ``ac.actor IS NULL`` is exactly
# the no-config-row case the ``NOT EXISTS`` arm tested.
_STRANDED_JOBS_SQL_TEMPLATE = """\
WITH live_queues AS MATERIALIZED (
    SELECT DISTINCT served.queue
    FROM "{schema}".workers w
    CROSS JOIN LATERAL unnest(w.queues) AS served(queue)
    WHERE w.last_seen_at > statement_timestamp() - make_interval(secs => $1)
),
rows AS MATERIALIZED (
    SELECT j.actor,
           __EFFECTIVE_ROUTING_QUEUE__ AS routing_queue,
           ac.actor IS NULL AS no_actor_config_raw,
           wf.flow_id IS NOT NULL AND root.id IS NULL AS workflow_root_missing,
           __STAMP_UNRESOLVED_EXPR__ AS stamp_unresolved_raw,
           wf.flow_id
    FROM "{schema}".jobs j
    CROSS JOIN LATERAL (
        SELECT CASE
                 WHEN j.step_key IS NOT NULL
                  AND j.step_key <> '__flow__'
                  AND j.metadata ? 'flow_id'
                  AND j.metadata->>'flow_id' ~*
                      '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'
                 THEN j.metadata->>'flow_id'
               END AS flow_id
    ) wf
    LEFT JOIN "{schema}".actor_config ac ON ac.actor = j.actor
    LEFT JOIN "{schema}".jobs root
           ON root.step_key = '__flow__'
          AND root.id = wf.flow_id::uuid__WF_SIGNALS_JOIN__
    WHERE j.status IN ('pending', 'scheduled')
),
classified AS MATERIALIZED (
    SELECT r.actor,
           r.routing_queue,
           r.no_actor_config_raw AND NOT r.workflow_root_missing
             AS no_actor_config,
           NOT r.no_actor_config_raw
             AND NOT r.workflow_root_missing
             AND lq.queue IS NULL AS unserved_queue,
           r.stamp_unresolved_raw
             AND NOT r.workflow_root_missing
             AND NOT r.no_actor_config_raw
             AND lq.queue IS NOT NULL AS stamp_unresolved,
           r.workflow_root_missing,
           r.flow_id
    FROM rows r
    LEFT JOIN live_queues lq ON lq.queue = r.routing_queue
)
SELECT s.actor,
       count(*) AS cnt,
       count(*) FILTER (WHERE s.no_actor_config) AS no_actor_config_cnt,
       count(*) FILTER (WHERE s.unserved_queue) AS unserved_queue_cnt,
       coalesce(
         array_agg(DISTINCT s.routing_queue) FILTER (WHERE s.unserved_queue),
         ARRAY[]::text[]
       ) AS unserved_queues,
       count(*) FILTER (WHERE s.workflow_root_missing) AS workflow_root_missing_cnt,
       coalesce(
         (array_agg(DISTINCT s.flow_id ORDER BY s.flow_id)
            FILTER (WHERE s.workflow_root_missing AND s.flow_id IS NOT NULL))[1:10],
         ARRAY[]::text[]
       ) AS root_missing_flow_ids,
       count(*) FILTER (WHERE s.stamp_unresolved) AS stamp_unresolved_cnt,
       coalesce(
         (array_agg(DISTINCT s.flow_id ORDER BY s.flow_id)
            FILTER (WHERE s.stamp_unresolved AND s.flow_id IS NOT NULL))[1:10],
         ARRAY[]::text[]
       ) AS stamp_unresolved_flow_ids
FROM classified s
WHERE s.no_actor_config
   OR s.unserved_queue
   OR s.stamp_unresolved
   OR s.workflow_root_missing
GROUP BY s.actor""".replace("__EFFECTIVE_ROUTING_QUEUE__", _LIVE_ROUTING_QUEUE_SQL)

_STRANDED_STAMP_UNRESOLVED_WITH_WF = """\
j.step_key IS NOT NULL
             AND j.step_key <> '__flow__'
             AND j.metadata ? 'hold'
             AND live.id IS NULL"""

_STRANDED_WF_SIGNALS_JOIN = """
    LEFT JOIN "{schema}".wf_signals live
           ON live.status = 'held'
          AND live.id::text = j.metadata->>'hold'"""

# Full stranded-jobs SQL (including the ``wf_signals`` hold check when
# workflows are enabled) and core-only variant (no ``wf_*`` table access
# when ``workflows_enabled=False``).  Both retain ``{schema}`` and doubled
# regex braces so a single ``.format(schema=...)`` renders valid SQL.
_STRANDED_JOBS_SQL: str = _STRANDED_JOBS_SQL_TEMPLATE.replace(
    "__STAMP_UNRESOLVED_EXPR__", _STRANDED_STAMP_UNRESOLVED_WITH_WF
).replace("__WF_SIGNALS_JOIN__", _STRANDED_WF_SIGNALS_JOIN)

_STRANDED_JOBS_CORE_SQL: str = _STRANDED_JOBS_SQL_TEMPLATE.replace(
    "__STAMP_UNRESOLVED_EXPR__", "FALSE"
).replace("__WF_SIGNALS_JOIN__", "")


def _build_stranded_jobs_sql(schema: str, *, workflows_enabled: bool) -> str:
    validated = _require_ident(schema)
    template = _STRANDED_JOBS_SQL if workflows_enabled else _STRANDED_JOBS_CORE_SQL
    return template.format(schema=validated)


@dataclass(frozen=True, slots=True)
class StrandedActorJobs:
    """One actor's stranded pending/scheduled rows, by strand shape.

    ``total`` counts every stranded row the actor owns (the per-shape
    counts partition it: the statement's precedence gives each row one
    reason).  ``unserved_queues`` names the queues the unserved rows route
    to — the actionable payload of that shape — and the two flow-id tuples
    are the bounded (at most ten, lexicographic) ids of the runs behind the
    workflow shapes, log detail rather than metric labels.
    """

    actor: str
    total: int
    no_actor_config: int
    unserved_queue: int
    unserved_queues: tuple[str, ...]
    workflow_root_missing: int
    root_missing_flow_ids: tuple[str, ...]
    stamp_unresolved: int
    stamp_unresolved_flow_ids: tuple[str, ...]


async def fetch_stranded_jobs(
    conn: ConnLike,
    *,
    schema: str,
    worker_liveness_seconds: int,
    workflows_enabled: bool = True,
) -> list[StrandedActorJobs]:
    """Pending/scheduled jobs no live path can progress, per actor.

    The result is per ACTOR, bounded by the distinct-actor count, never by
    backlog depth: one row answers "how much of this actor's work is
    stranded, and which shape strands it".  The shapes and their
    precedence are the module comment above the statement; the liveness
    window is the caller's (``admin_worker_liveness_seconds`` in the
    worker and doctor).

    When *workflows_enabled* is ``False``, the ``wf_signals`` hold-stamp
    join is omitted so least-privilege roles without ``wf_*`` table grants
    can still run the stranded-jobs census.
    """
    sql = _build_stranded_jobs_sql(schema, workflows_enabled=workflows_enabled)
    rows = await conn.fetch(sql, worker_liveness_seconds)  # type: ignore[attr-defined]  # Why: ConnLike unions asyncpg.Connection with
    # PoolConnectionProxy, which forwards attributes dynamically to the wrapped
    # connection, so pyright cannot see fetch on the union.
    return [
        StrandedActorJobs(
            actor=str(r["actor"]),
            total=int(r["cnt"]),
            no_actor_config=int(r["no_actor_config_cnt"]),
            unserved_queue=int(r["unserved_queue_cnt"]),
            unserved_queues=tuple(str(q) for q in r["unserved_queues"]),
            workflow_root_missing=int(r["workflow_root_missing_cnt"]),
            root_missing_flow_ids=tuple(str(f) for f in r["root_missing_flow_ids"]),
            stamp_unresolved=int(r["stamp_unresolved_cnt"]),
            stamp_unresolved_flow_ids=tuple(str(f) for f in r["stamp_unresolved_flow_ids"]),
        )
        for r in rows
    ]
