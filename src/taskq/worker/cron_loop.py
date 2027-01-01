"""Cron tick loop: firing due schedules with advisory lock and miss-handling.

The leader's ``_cron_loop`` method delegates to :func:`tick_cron` each second;
one tick selects a bounded batch of due schedules, plans every fire in
memory (:func:`resolve_payload` resolves each schedule's payload) and
writes the enqueues plus the schedule advances as a handful of batched
statements inside the caller's transaction. A schedule with
``overlap_policy = 'skip'`` first checks, in one batched query, whether a job
stamped with its own ``cron_schedule_id`` is still active; a blocked fire is
suppressed before payload resolution and advances through the same
suppression UPDATE without touching failure accounting.
"""

import asyncio
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Final, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import asyncpg
import structlog
from asyncpg.exceptions import UniqueViolationError
from opentelemetry import trace
from opentelemetry.trace import Span, SpanKind, StatusCode

from taskq._fire_policy import (
    ActorFireConfig,
    ActorFirePolicyLike,
    build_fire_enqueue_args,
    resolve_max_pending,
)
from taskq._fire_policy import ActorFirePolicy as ActorFirePolicy
from taskq._ids import new_job_id, new_uuid
from taskq._json import loads, sanitize_nul_str
from taskq._sql_render import render as shared_render
from taskq.backend._protocol import Backend, ConnLike, DstStrategy, EnqueueArgs, IdentityKey
from taskq.connections import unwrap_physical_conn
from taskq.constants import (
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    cron_commit_gate_channel,
    require_schema,
    schema_lock_name,
    validate_positive,
)
from taskq.cron import (
    DST_STRATEGIES,
    CronFactoryPoolRefusedError,
    compute_next_fire_after,
    repeated_range_bounds,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical bounds of a repeated wall range; redefining them here would let the tick's delivery hop and compute_next_fire_after drift on what "the repeated range" is.
)
from taskq.cron import (
    resolve_payload as resolve_cron_payload,
)
from taskq.exceptions import unwrap_system_exit
from taskq.obs import (
    get_logger,
    otel_enabled,
    reconcile_cron_failures,
    record_backpressure_error,
    record_cron_budget_deferral,
    record_cron_failure,
    record_cron_fired_to_paused_queue,
    record_cron_lock_contention,
    record_cron_overlap_suppression,
    record_cron_skipped_slots,
    record_published_message,
    safe_start_span,
    update_cron_slots_behind,
    update_disabled_schedules_count,
    update_failure_disabled_schedules_count,
)
from taskq.obs._redact_exc import safe_exception_message
from taskq.settings import WorkerSettings
from taskq.worker._transient import TRANSIENT_PG_ERRORS

log: structlog.stdlib.BoundLogger = get_logger(__name__)


# ``ActorFirePolicy`` is re-exported for worker modules and callers that name
# it here. The shared fire-default resolution lives in neutral
# ``taskq._fire_policy``, which the Admin run-now path imports without
# importing the worker.


# One row per distinct actor in the tick's batch: the stored fire contract plus
# the queue-pause state the fire report needs (a primary-key join on the tiny
# queues table, so the plan knows whether a fire lands on a paused queue
# without a second round trip and without the tick's snapshot disagreeing with
# itself).
_ACTOR_CONFIG_SQL: Final = (
    "SELECT ac.actor, ac.queue, ac.max_attempts, ac.retry_kind, ac.max_pending, "
    "ac.retry_base, ac.retry_cap, ac.retry_backoff, ac.retry_jitter, ac.result_ttl, "
    "ac.default_priority, ac.actor_tags, "
    "(qs.paused_at IS NOT NULL) AS queue_paused "
    'FROM "{schema}".actor_config ac '
    'LEFT JOIN "{schema}".queues qs ON qs.name = ac.queue '
    "WHERE ac.actor = ANY($1::text[])"
)


@dataclass(frozen=True, slots=True)
class _ActorConfig(ActorFireConfig):
    """The stored ``actor_config`` values the tick reads for one actor, plus
    the queue-pause flag the fire report needs."""

    # Whether the actor's queue is paused at plan time. A paused queue still
    # receives cron fires (pause holds claims, not production); the flag only
    # decides whether the fire is reported as fired-to-paused-queue.
    queue_paused: bool = False


_TICK_WRITE_RESERVE_FRACTION: Final = 0.1
"""Share of the whole-tick budget the factory deadline must leave unspent.

The leader wraps the whole tick in one ``asyncio.timeout`` and the
factory call sits inside it.  Armed with the same duration, the two
deadlines race with no deterministic winner, and when the outer one
wins it delivers ``CancelledError``, a ``BaseException``, so the
per-schedule ``except Exception`` cannot catch it, aborting the tick
and rolling back every healthy peer planned beside the hung schedule.
``next_fire_at`` never advances, the identical batch is selected again,
and the hung schedule accrues no strike: a livelock with no telemetry.
Holding the factory deadline strictly inside the tick's remaining budget
makes the inner deadline the certain winner, so the hang becomes the
named per-schedule failure the strike accounting is built on, and the
reserve leaves room for the tick's own writes and its COMMIT.
"""


_MIN_FACTORY_GRANT_FRACTION: Final = 0.25
"""The smallest share of the tick's FUNDED factory budget a factory wait
may be granted; a smaller leftover funds no wait at all (the schedule
defers: see :class:`_TickBudgetExhaustedError`).

A REFUSAL threshold, never a guaranteed minimum: that distinction is
what the "no floor" invariant turns on.  A guaranteed minimum grant lets
simultaneously-due hung factories SUM past the whole-tick deadline (N
factories x floor > budget): the livelock the clamp closed.  This threshold
only refuses grants, never enlarges one: every granted wait still fits
the remaining budget, so the aggregate bound strictly strengthens (a
subset of the waits the clamp would have granted).

Why refuse at all: the leftover a near-monopolizing factory leaves is a
lottery ticket, not a budget.  Granted a 0.08s micro-grant, a factory
faster than that fires, and a factory slower than that is cut by
``wait_for`` into a plain ``TimeoutError``: a STRIKE with a
manufactured "timed out after 0.08s" reason, evidence against a
schedule whose only defect was planning behind a slow neighbour.  A
slow-SUCCESSFUL monopolizer (one that fits its own grant every tick)
never strikes, never auto-disables and never frees the budget, so its
peers marched to auto-disable on manufactured strikes three ticks at a
time.  Deferral is the deterministic, strike-free outcome for a leftover
too small to honour.

The threshold is also capped by ``cron_payload_factory_timeout``: a
tight factory budget means grants never reach a quarter of the funded
tick anyway, and requiring a quarter would starve a legitimately
tight-configured fleet of every grant.  Under the cap the rule reads
"call a factory only with its full declared budget", no partial grants
below what the operator declared adequate.
"""


class _TickBudgetExhaustedError(TimeoutError):
    """The tick's funded budget could not fund this schedule's payload
    factory, no fundable grant remains, so the schedule is DEFERRED,
    not struck.

    The planning loop awaits each schedule's factory in turn, so the
    batch's AGGREGATE factory wait, not any single factory's, is what
    races the leader's whole-tick ``asyncio.timeout``.  Any guaranteed
    minimum grant lets enough simultaneously-due hung factories sum past
    that deadline: the outer cancellation then rolls back every strike
    the tick recorded, and the identical batch is re-selected on the
    next tick.  Refusing the wait the moment no fundable grant remains
    keeps the tick inside its deadline however many hung factories share
    the batch, and the refusal only shrinks the set of granted
    waits, so that aggregate bound is untouched.

    No fundable grant means one of two leftovers, and both are the
    TICK's failure, not the schedule's: the budget is fully spent (a
    factory ahead consumed it), or the leftover is below the minimum
    fundable grant (:data:`_MIN_FACTORY_GRANT_FRACTION`): a micro-grant
    is a lottery ticket that would strike, via a plain ``TimeoutError``,
    any factory slower than itself, manufacturing evidence against a
    schedule whose only defect was planning behind a slow neighbour.
    Striking the never-funded schedules was the hung-actor fix: a HUNG monopolizer
    marches its peers to auto-disable in lockstep, and a
    slow-SUCCESSFUL one (which never strikes, never auto-disables and
    never frees the budget) marches them just as surely on manufactured
    micro-grant strikes.  The planning loop therefore routes this
    exception into the suppression bucket: ``next_fire_at`` advances a
    short retry, no strike, while the schedule whose factory RAN and
    timed out keeps its strike, so the genuinely-hung factory still
    reaches auto-disable on its own evidence.  A ``TimeoutError``
    subclass because the outcome is a deadline expiring, but the
    message names the budget, not a hang: the factory never ran, so a
    "timed out" claim against it would be a lie.

    ``skipped_slots`` rides along when the deferral happened after the
    catch-up skip branch already walked an overdue schedule: the
    suppression UPDATE advances ``next_fire_at`` to
    ``server_now + _TICK_BUDGET_RETRY_DELAY``, which moves the row out of
    the beyond-window overdue state so the retry fires as a normal slot.
    Those historical occurrences are therefore dropped on commit and must
    reach :func:`taskq.obs.record_cron_skipped_slots`, the depth gauge,
    and the warning/deferral logs.  Zero for a punctual schedule's deferral.
    """

    skipped_slots: int = 0
    skipped_slots_partial: bool = False
    deferral_reason: str | None = None

    def __init__(
        self,
        message: str,
        *,
        skipped_slots: int = 0,
        skipped_slots_partial: bool = False,
        deferral_reason: str | None = None,
    ) -> None:
        super().__init__(message)
        self.skipped_slots = skipped_slots
        self.skipped_slots_partial = skipped_slots_partial
        self.deferral_reason = deferral_reason


_SKIP_WALK_BUDGET_FRACTION: Final = 0.1
"""Share of the whole-tick deadline the catch-up skip-count walk may spend.

The beyond-window branch of :func:`_plan_fire` counts the dropped slots by
hopping the schedule forward one ``compute_next_fire_after`` call per
missed occurrence, from the owed slot to the recomputed fire.  The hop
count is the BACKLOG DEPTH, and nothing about it is under the operator's
control: a fleet down for a week leaves a ``* * * * * */5`` schedule
(17280 slots a day) owing ~121k hops, and at tens of microseconds a hop
the walk alone outlives the leader's whole-tick ``asyncio.timeout``.  The
tick then dies to cancellation every time, its transaction rolls back
with ``next_fire_at`` unadvanced, and the identical batch -- the overdue
schedule still first in ``next_fire_at`` order -- is re-selected one
second later: a permanent, fleet-wide cron livelock with a warning as the
only symptom.

The walk is TELEMETRY, the fire itself lands at the recomputed slot
regardless, so the bound costs nothing but counting precision.  The
budget is a tick-scoped WALK-TIME accumulator (:class:`_SkipWalkBudget`):
every walk of the tick spends from one slice
(``_SKIP_WALK_BUDGET_FRACTION`` of what is left of the tick's deadline,
0.5s at defaults), measured as the walk's OWN elapsed time, never the
tick's.
Two properties fall out.  Payload-factory time does not debit it -- a
factory's grant and a walk's count are different resources, and a
schedule planned behind a slow factory still counts its own shallow
backlog exactly when that walk fits before the funded deadline.  Each
walk also clamps its allowance to the funded time left at its own start,
preserving the write reserve and preventing a stale allowance.  And a batch of
simultaneously-overdue fine-grained schedules cannot sum past the slice
the way per-schedule grants would: the first walk spends the budget
counting its backlog in depth, the rest trip instantly.  A walk the
budget cuts off reports the count it reached, a FLOOR, and flags it
``skipped_slots_partial`` on the warning, the ``cron fired`` line and the
fire span: the counter and the depth gauge then read a lower bound, which
every consumer tolerates -- the runaway predicate compares the depth
against the cron period, and any backlog deeper than the cap is deeper
than any period.  What the bound buys is the fire: the tick commits, the
schedule advances past the backlog in one hop, and the fleet ticks on.
"""


class _SkipWalkBudget:
    """The tick's shared walk-time slice, spent only by skip-count walks.

    ``remaining`` is seconds of walk time left this tick; a walk charges
    its own elapsed time against it when it finishes (or trips).  It is a
    mutable cell threaded through :func:`_plan_fire` because the budget is
    the TICK's, not the schedule's: per-schedule slices would let a batch
    of overdue fine-grained schedules sum past the whole-tick deadline,
    the exact aggregate hazard the factory grants bound with the same
    one-pot discipline.
    """

    __slots__ = ("remaining",)

    def __init__(self, total: float) -> None:
        self.remaining = total


_TICK_BUDGET_RETRY_DELAY: Final = timedelta(seconds=1.0)
"""How far a budget-deferred schedule's ``next_fire_at`` advances: one
leader cadence, NOT the schedule's next cron slot.

The deferred slot is still owed, only its funding was missing, so
skipping to the next cron slot would silently drop a healthy schedule's
fire because a NEIGHBOUR hung (the same harm, one period later).  One
second matches the leader loop's tick cadence, and the due read's
``next_fire_at <= statement_timestamp()`` bound makes the schedule due
again on the very next tick, whose ``server_now`` sits at least one
cadence past this tick's.

How long a deferral lasts depends on the monopolizer's shape, and the
two shapes are NOT symmetric.  A FAILING monopolizer (its factory runs
and hangs, or raises) takes a strike every tick, stays un-advanced at
the front of the ``next_fire_at`` order, and is auto-disabled after
``cron_auto_disable_threshold`` ticks: the budget then frees and every
deferred schedule fires: bounded, self-rescuing.  A slow-SUCCESSFUL
monopolizer (its factory fits its grant every tick) never strikes and
never disables: at cadences at or below the tick, or for the duration
of a catch-up crawl, it re-appears at the front of every tick's order
and re-consumes the budget, and its peers defer indefinitely: delayed,
never struck, never disabled, their owed slots kept alive by the retry
advance and the catch-up window, but not self-rescuing.  That state is
what the ``cron-fire-budget-deferred`` log event and the
``taskq.cron.budget_deferrals`` counter exist to expose (a sustained
deferral rate names the starving schedule's actor), and the operator
knobs resolve it.  See the cron guide's tick-budget section.
"""


CRON_LOCK_SQL_TEMPLATE: Final = "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0)) AS got"
"""The tick's first statement: the cron try-lock ($1 = the lock name) and
nothing else.

The due read CANNOT share this statement, tempting as the one-round-trip
idle tick is. Under READ COMMITTED a statement's snapshot is taken when
the statement starts, before the MATERIALIZED CTE evaluates: with the
probe and the due read folded, a commit landing between the snapshot and
the probe handed the contender the lock together with a snapshot from
before the winner's ``next_fire_at`` advance was visible, and the loser
re-fired the batch the lock had just granted to the winner, seen once
in CI as two concurrent ticks firing 3 + 3 for a 3-schedule due set,
reproducibly only on a runner slow enough to deschedule the Postgres
backend inside that gap. Reading due in a later statement puts the read
strictly after the lock is held, where its fresh snapshot includes every
advance the previous leader committed.
"""

CRON_DUE_SQL_TEMPLATE: Final = (
    "SELECT statement_timestamp() AS server_now, s.id, s.actor, s.cron_expr, "
    "s.timezone, s.dst_strategy, s.overlap_policy, s.payload_factory, s.metadata, "
    "s.last_fired_at, s.consecutive_failures, s.next_fire_at, s.identity_key "
    'FROM "{schema}".cron_schedules s '
    "WHERE s.enabled = true AND s.next_fire_at <= statement_timestamp() "
    "ORDER BY s.next_fire_at, s.id "
    "LIMIT $1"
)
"""The tick's second statement: the planning clock and the due read
($1 = the batch limit), issued only after the lock is held.

``statement_timestamp()`` (STABLE), not ``clock_timestamp()`` (VOLATILE),
for the due bound: a volatile comparison cannot be a btree index condition,
so cron_schedules_next_fire_idx (partial on enabled, keyed on
next_fire_at) would degrade from an Index Cond that stops at the boundary
to a post-scan filter walk of every enabled entry, per tick, every second.
Measured at 10k enabled schedules (PG 18, EXPLAIN ANALYZE):
clock_timestamp() walks all 10,000 entries (1.04 ms); statement_timestamp()
is an Index Cond scan (2 buffers, 0.005 ms). The same instant is the
planning clock (server_now): every croniter seed and the due bound come
from one server-side reading, so a due row is never "in the future" of its
own seed.

The ``s.id`` tiebreaker exists because budget deferrals MINT ties: every
schedule the tick defers advances to the same ``server_now + 1s``, so a
tie cohort re-enters the next tick's due read with identical
``next_fire_at``, and which of them is funded first (the funded prefix
vs the deferred remainder) must not depend on heap order, which varies
with vacuum and page layout. ``id`` makes the planning order
deterministic and reproducible; cron_schedules_next_fire_idx still serves
the bound and the first ORDER BY key as an Index Cond, with PG's
Incremental Sort costing only the tie prefix actually read under the
LIMIT.  The index-audit test pins that shape.
"""

CRON_OVERLAP_PREFLIGHT_SQL_TEMPLATE: Final = (
    "SELECT a.idx AS idx, blocker.id AS blocking_job_id "
    "FROM unnest($1::int[], $2::text[]) AS a(idx, schedule_id) "
    "JOIN LATERAL ("
    'SELECT j.id FROM "{schema}".jobs j '
    "WHERE j.metadata->>'cron_schedule_id' = a.schedule_id "
    "AND j.status IN ('pending', 'scheduled', 'running') "
    "AND j.metadata ? 'cron_schedule_id' "
    "AND octet_length(j.metadata->>'cron_schedule_id') = 36 "
    "ORDER BY j.id "
    "LIMIT 1"
    ") blocker ON true"
)
"""One batched active-job preflight for every due schedule with
``overlap_policy = 'skip'`` (``$1`` = position indexes, ``$2`` = schedule
id text array).

Each schedule id probes once through a LATERAL ``ORDER BY id LIMIT 1``, so
the oldest active blocker for that schedule is selected deterministically
and an existing backlog cannot turn the probe into a full scan or sort.
The predicate spells the exact conjuncts of
``jobs_active_cron_schedule_idx`` (01.00.59_02) so the planner can prove
the partial index applies; ``tests/test_index_audit.py`` explains this
production statement. It is scoped strictly to the schedule's provenance
stamp ``metadata->>'cron_schedule_id'`` and the active statuses, never to
``identity_key`` or the actor.
"""

CRON_DISABLED_COUNTS_SQL_TEMPLATE: Final = (
    "SELECT "
    "COUNT(*) FILTER (WHERE NOT enabled)::int AS disabled_count, "
    "COUNT(*) FILTER ("
    "WHERE NOT enabled AND disabled_by = 'auto' AND last_fire_error IS NOT NULL"
    ")::int AS failure_disabled_count "
    'FROM "{schema}".cron_schedules'
)
"""Single shared query for total disabled and failure-disabled cron schedule counts.

Used by both the leader's periodic metrics sampler (``_queue_depth_loop``)
and immediate post-auto-disable refreshes inside :func:`tick_cron` so the
total-disabled and failure-disabled predicates can never drift apart.
"""


def cron_lock_sql(schema: str) -> str:
    """The tick's lock statement for *schema*, the shared render's token
    substitution, like every other schema interpolation, so a literal
    brace in the template can never turn a tick into a ``KeyError``."""
    return shared_render(CRON_LOCK_SQL_TEMPLATE, schema)


def cron_due_sql(schema: str) -> str:
    """The tick's due statement for *schema*, same token substitution
    discipline as :func:`cron_lock_sql`; the plan-shape audit
    (``tests/test_index_audit.py``) explains this statement, so the
    index-servable due bound cannot drift there unnoticed."""
    return shared_render(CRON_DUE_SQL_TEMPLATE, schema)


def cron_overlap_preflight_sql(schema: str) -> str:
    """The batched overlap-suppression preflight for *schema*, rendered
    through the shared renderer like every cron statement so the index-
    matching predicate has one definition."""
    return shared_render(CRON_OVERLAP_PREFLIGHT_SQL_TEMPLATE, schema)


def cron_disabled_counts_sql(schema: str) -> str:
    """The shared disabled-schedule counts statement for *schema*."""
    return shared_render(CRON_DISABLED_COUNTS_SQL_TEMPLATE, schema)


@dataclass(frozen=True, slots=True)
class CronDisabledCounts:
    """Aggregate disabled-schedule counts sampled from ``cron_schedules``."""

    disabled: int
    failure_disabled: int


async def fetch_cron_disabled_counts(conn: ConnLike, schema: str) -> CronDisabledCounts:
    """Return disabled-schedule counts from ``cron_schedules``.

    Uses ``conn.fetch`` and validates the single-row aggregate contract loudly
    so missing contracted columns or an unexpected empty result fail clearly
    instead of fabricating ``0``.
    """
    rows: list[asyncpg.Record] = await conn.fetch(cron_disabled_counts_sql(schema))
    if len(rows) != 1:
        raise RuntimeError(f"cron disabled counts query returned {len(rows)} rows, expected 1")
    row = rows[0]
    return CronDisabledCounts(
        disabled=int(row["disabled_count"]),
        failure_disabled=int(row["failure_disabled_count"]),
    )


# The commit-gate channel, ``cron_commit_gate_channel(schema)`` in
# ``taskq.constants``, is the self-addressed channel the tick uses to
# learn that its own transaction committed. Postgres delivers a ``NOTIFY``
# to its own session only if the emitting transaction commits, and never
# if it rolls back, the only commit signal available to a function that
# runs inside the caller's transaction and returns before the ``COMMIT``.
# The notification rides back on the same packet as the ``COMMIT``
# response, so the tick's telemetry lands while the caller is still inside
# its transaction block. Schema-scoped because channels share one
# database-wide namespace: a foreign schema's cron session on the same
# channel would not only hear this one's signals, its notification would
# mark this session confirmed-listening (the gate records the sender's
# pid) without this session's LISTEN ever having survived a commit.


_armed_commit_emits: dict[int, tuple[str, int | None, Callable[[], None]]] = {}
"""The emission waiting on each cron session's commit, keyed by that
session's backend pid, tagged with the arming tick's nonce and the
arming connection's hook identity (see :func:`_hook_target`).

One entry per live cron session, one in the shipped worker, because
each tick replaces its own session's entry.  The pid keys the map rather
than the connection object because a pooled connection is a proxy that
cannot be weak-referenced, and a strong key would pin it past its
checkout; the nonce distinguishes the current tick's notification from
one a rolled-back tick left unanswered. The hook identity rides in the
value because a pid does not identify a session (two Postgres servers in one
process, or a server restarted under a long-lived worker, can hand different
connections the same pid): the
connection-death retirement below must remove only the dead session's
own armed emission, never a live session's, so a retired session's exit
is scoped to the entry its own connection armed.
"""

_confirmed_listening: set[int] = set()
"""Backend pids known to hold a server-side ``LISTEN`` registration that
has actually survived a commit.

``LISTEN`` is itself transactional in Postgres: issued inside a
transaction that later rolls back, the server discards the registration
along with everything else the transaction did.  asyncpg's client-side
bookkeeping (``Connection._listeners``) does not know this happened -- it
records the channel as listened-to unconditionally when ``add_listener``
first issues the ``LISTEN``, and never revisits that record on rollback.
A tick whose COMMIT fails (the exact case the commit gate exists to
handle) therefore leaves asyncpg believing the session is still
listening while Postgres has already forgotten it: every later tick's
``add_listener`` on that channel becomes a silent no-op (the channel is
already in ``self._listeners``), its ``NOTIFY`` is never delivered to a
session the server does not consider a listener, ``_dispatch_commit_gate``
never runs, and the connection reports no cron telemetry ever again --
even for ticks that commit cleanly afterward.  A pid enters this set only
from :func:`_dispatch_commit_gate`, proof a ``NOTIFY`` was actually
received on it; :func:`_emit_on_commit` forces a fresh ``LISTEN`` for any
pid absent from it.
"""


_termination_hooked: set[int] = set()
"""Connection identities (``id`` of the connection the hook is attached
to) whose connection carries the termination listener that retires this
module's per-pid gate state (:func:`_forget_commit_gate_session`).

Keyed by connection identity, not by backend pid: the hook
guards one connection's lifetime, and a pid does not identify one -- two
Postgres servers in one process (testcontainers restart pids per
container) or a PG restart under a long-lived worker hand different
connections the same pid, and a pid-keyed suppression left the second
connection unhooked, so its close retired nothing and its
confirmed-listening entry outlived it.

The identity is :func:`_hook_target`'s, NOT the object the acquire hands
back: asyncpg's pool builds a FRESH ``PoolConnectionProxy`` on every
acquire (asyncpg/pool.py, ``PoolConnectionHolder.acquire``) and detaches
it on release, while ``add_termination_listener`` resolves through the
proxy's ``__getattr__`` onto the WRAPPED connection, the object that owns
the listener registry and dies with the session. Keying by the proxy's
id keys a throwaway: every acquire sees a new id, the suppression never
suppresses, and one tick per second stacks one listener per second on
the underlying connection for its whole life (observed: 25 ticks, 25
listeners). One hook per connection, marked here so a tick re-arms
rather than stacks a second listener on the same connection. The set is
swept by the same hook it gates (every connection-death path in asyncpg
fires termination listeners -- graceful ``close``, ``terminate``, and
the transport's connection-lost all run ``_cleanup``), so it stays
proportional to LIVE cron sessions; without the hook, a tick that armed
an emission and then lost its connection (a rollback the server will
never answer) would leave the entry behind, and every confirmed
``LISTEN`` would outlive its session: under cron connection churn both
maps grow without bound, and a recycled identity would inherit a dead
session's "confirmed listening" proof. Because the underlying
connection is held strongly by its pool holder until its death fires
the hook, no live object can share its ``id`` while the entry stands.
"""


def _hook_target(conn: object) -> object:
    """The connection a termination hook is actually attached to."""
    return unwrap_physical_conn(conn)


def _forget_commit_gate_session(hook_key: int, pid: int) -> None:
    """Drop the hook keyed by *hook_key* and every commit-gate entry
    keyed by *pid*.

    Runs as the connection's termination listener: a dead session's armed
    emission can never be answered (its ``NOTIFY`` rolled back with the
    connection) and its confirmed ``LISTEN`` died with it, so neither may
    stand as state for a later session that reuses the pid. The armed and
    confirmed maps stay pid-keyed (a pooled connection is a proxy that
    cannot be weak-referenced); only the hook suppression is per
    connection. The armed removal is hook-scoped (the entry carries the
    hook identity of the connection that armed it): a pid reused by a
    LIVE session on another connection must keep its own armed emission,
    the dead session's exit removes only the entry its connection armed.
    """
    armed = _armed_commit_emits.get(pid)
    if armed is not None and armed[1] == hook_key:
        del _armed_commit_emits[pid]
    _confirmed_listening.discard(pid)
    _termination_hooked.discard(hook_key)


def _commit_gate_termination_hook(hook_key: int, pid: int) -> Callable[[object], None]:
    """Build the termination listener retiring the connection *hook_key*
    and *pid*'s gate state.

    The callback takes ``object`` rather than ``asyncpg.Connection``:
    asyncpg invokes it with the connection (or the pool proxy standing in
    for one), neither of which the hook needs, the pid is captured here.

    Why *hook_key* is captured rather than derived inside the callback:
    asyncpg passes the connection back, but through types the hook must
    not touch (a pool proxy's ``id`` is the proxy's, not the underlying
    connection's), the attach site's ``id(conn)`` is the one identity
    that provably matches the key the suppression set stored.
    """

    def _drop(_conn: object) -> None:
        _forget_commit_gate_session(hook_key, pid)

    return _drop


def _dispatch_commit_gate(_conn: object, pid: int, _channel: str, payload: str) -> None:
    """Run and retire the emission armed for *pid* under the *payload* nonce.

    A self-notify carries the sending session's own pid, so a
    notification from any other session finds no entry.  A nonce that
    does not match the armed one belongs to a tick whose emission was
    already superseded, and is ignored.  Running at all is proof this
    pid's ``LISTEN`` is genuinely live server-side, so it is recorded in
    :data:`_confirmed_listening`.
    """
    _confirmed_listening.add(pid)
    armed = _armed_commit_emits.get(pid)
    if armed is None or armed[0] != payload:
        return
    del _armed_commit_emits[pid]
    armed[2]()


async def _emit_on_commit(
    conn: asyncpg.Connection, emit: Callable[[], None], *, schema: str
) -> None:
    """Arrange for *emit* to run only if the caller's transaction commits.

    Every claim the tick's telemetry makes, a strike, an auto-disable, a
    published message, a failure-count reset, describes a row the tick
    wrote and the caller has yet to commit.  Emitting before that commit
    lets a failed ``COMMIT`` leave operators reading an auto-disable for a
    schedule the database still has enabled, and a failure count for a
    strike the database says never happened.  Gating on the ``NOTIFY``
    (see the commit-gate channel note above) makes the telemetry say exactly
    what the database kept: a rollback delivers nothing, so nothing is
    reported. The channel is *schema*'s own commit-gate channel.

    A pid not yet in :data:`_confirmed_listening` -- either this is its
    first tick, or an earlier tick's ``LISTEN`` was silently undone by
    that tick's own rollback (see the set's docstring) -- gets its
    client-side registration dropped first, so ``add_listener`` re-issues
    a real ``LISTEN`` inside THIS tick's transaction instead of trusting
    stale bookkeeping.  A confirmed pid skips straight to the cheap path:
    asyncpg already holds the callback, so ``add_listener`` costs no
    round trip.

    A connection that cannot carry a session-scoped ``LISTEN``, a
    transaction-pooling proxy in front of Postgres, say, gets the
    emission inline instead.  Losing the gate costs the commit-time
    precision; losing the telemetry would cost the whole failure trail,
    and a tick that struck a schedule must always say so.
    """
    nonce = str(new_uuid())
    channel = cron_commit_gate_channel(schema)
    pid: int | None = None
    hook_key: int | None = None
    try:
        pid = conn.get_server_pid()
        if pid not in _confirmed_listening:
            await conn.remove_listener(channel, _dispatch_commit_gate)  # pyright: ignore[reportArgumentType]  # Why: stubs over-narrow the callback type; asyncpg accepts a sync callback at runtime.
        await conn.add_listener(channel, _dispatch_commit_gate)  # pyright: ignore[reportArgumentType]  # Why: stubs over-narrow the callback type; asyncpg accepts a sync callback at runtime.
        hook_key = id(_hook_target(conn))
        if hook_key not in _termination_hooked:
            # One hook per connection: retire this session's gate state when
            # the connection dies, so the maps track live sessions only and a
            # recycled pid never inherits a dead session's proof. Keyed by
            # the connection the listener attaches to, not pid:
            # two connections can report the same backend pid (different PG
            # servers in one process, a server restarted under a long-lived
            # worker), and each must carry its own hook -- and not by the
            # per-acquire proxy object either (see :func:`_hook_target`):
            # that key changes every acquire, the suppression never
            # suppresses, and the listeners stack per tick. Placed after
            # add_listener: a connection that cannot LISTEN (a
            # transaction-pooling proxy) takes the fallback below unchanged.
            conn.add_termination_listener(_commit_gate_termination_hook(hook_key, pid))
            _termination_hooked.add(hook_key)
        # Replaces this session's previous entry: a tick whose transaction
        # rolled back left an emission no notification can ever answer.
        # The hook identity rides in the entry so this session's death
        # (and this session's own arm-failure fallback below) can retire
        # exactly its own generation of the entry.
        _armed_commit_emits[pid] = (nonce, hook_key, emit)
        await conn.execute("SELECT pg_notify($1, $2)", channel, nonce)
    except (AttributeError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        if pid is not None:
            # Hook-scoped: remove this session's own armed entry, never a
            # live session's that a recycled pid parked at the same key.
            armed = _armed_commit_emits.get(pid)
            if armed is not None and armed[1] == hook_key:
                del _armed_commit_emits[pid]
            _confirmed_listening.discard(pid)
        # The fallback trades the commit gate away: the emission below can
        # describe a transaction still in flight. A degraded outcome must
        # not be silent, the warning names why the gate is absent.
        log.warning(
            "cron-commit-gate-unavailable",
            kind="cron_commit_gate_fallback",
            error=safe_exception_message(exc) or type(exc).__name__,
        )
        emit()


def _loop_clock() -> float:
    """The tick's single clock: the running loop's monotonic time.

    The leader arms its whole-tick ``asyncio.timeout_at`` on this clock and
    passes the resulting instant into the tick as ``tick_deadline_at``, so
    every elapsed measure a tick takes, the factory grant and the skip-walk
    slice alike, is derived from this one clock domain.  A
    tick that dated itself from ``time.monotonic`` instead would be measuring
    against a clock the leader's deadline is not armed on (uvloop does not
    share it), and a phase spent before the tick started, the leader's
    deferred ``conn.reset()`` repair, would be invisible to it.
    """
    return asyncio.get_running_loop().time()


def _funded_until(settings: WorkerSettings, *, tick_deadline_at: float) -> float:
    """The last instant factory or walk work may use before the write reserve."""
    return tick_deadline_at - settings.dispatcher_command_timeout * _TICK_WRITE_RESERVE_FRACTION


def _factory_deadline(
    settings: WorkerSettings, *, tick_deadline_at: float, now: float
) -> float | None:
    """The per-factory deadline for a factory planned at *now*: the
    configured budget, clamped to stay strictly inside what is left of the
    tick's absolute deadline *tick_deadline_at*, or ``None`` when that
    leftover cannot fund a grant.

    Both bounds are readings of :func:`_loop_clock`, and *tick_deadline_at*
    is the exact instant the leader's outer ``asyncio.timeout_at`` expires,
    so time the tick's iteration spent before reaching this plan (the deferred
    repair, the tick's own reads) shrinks the grant.  A grant measured from the
    tick's own entry instead would over-hold a budget the outer deadline is
    already counting down: the outer would cancel the tick mid-factory, a
    ``CancelledError`` no per-schedule ``except Exception`` can catch, rolling
    back every healthy peer planned beside the hung schedule.

    See :data:`_TICK_WRITE_RESERVE_FRACTION` for why the clamp is not
    merely advice to the operator, and
    :data:`_MIN_FACTORY_GRANT_FRACTION` for why the leftover must also
    clear the minimum fundable grant.  ``None``, never a guaranteed
    minimum, is the batch-safety half of the contract: per-factory
    waits sum across the batch (see :class:`_TickBudgetExhaustedError`),
    so a tick that cannot fund another wait must not grant one.  The
    minimum fundable grant is the fairness half: it refuses the
    micro-grants that would strike a peer for planning behind a slow
    neighbour, and because it refuses rather than enlarges, the
    aggregate bound is untouched: granted waits still never sum past
    the whole-tick deadline.
    """
    whole_tick = settings.dispatcher_command_timeout
    funded = whole_tick * (1.0 - _TICK_WRITE_RESERVE_FRACTION)
    remaining = _funded_until(settings, tick_deadline_at=tick_deadline_at) - now
    budget = min(settings.cron_payload_factory_timeout, remaining)
    # The threshold a leftover must clear to be a grant at all: a
    # quarter of the funded budget, capped by the operator's declared
    # factory scale (a tight cron_payload_factory_timeout means grants
    # never reach that quarter: requiring it would starve a
    # tight-configured fleet of every grant).
    min_fundable = min(funded * _MIN_FACTORY_GRANT_FRACTION, settings.cron_payload_factory_timeout)
    return budget if budget >= min_fundable else None


def _skip_walk_slice(*, tick_deadline_at: float, now: float) -> float:
    """The tick's skip-walk slice: ``_SKIP_WALK_BUDGET_FRACTION`` of what is
    left of *tick_deadline_at* at *now*.

    A share of the REMAINING deadline, not of the configured whole tick: a
    tick whose iteration entered late (the leader's deferred repair ahead of
    it) has less walk time to spend, and granting the full configured slice
    would let one walk outlive the leader's ``asyncio.timeout_at`` and cancel
    the tick it was counting for.  Never larger than the configured slice, so
    a healthy tick's budget is unchanged.
    """
    return max(0.0, tick_deadline_at - now) * _SKIP_WALK_BUDGET_FRACTION


@dataclass(frozen=True, slots=True)
class _FireSuccess:
    """One planned fire: its enqueue args (one, or two on the DST ``allof``
    overlap), the recomputed ``next_fire_at`` and the fields the post-write
    logs and metrics need.  Planning touches no database."""

    schedule_id: UUID
    row: asyncpg.Record
    enqueue_args: list[EnqueueArgs]
    next_fire_at: datetime
    actor: str
    queue: str
    prev_consecutive: int
    # Whether the fired jobs landed on a paused queue (the actor's queue at
    # plan time). Reported by the commit-gated emission; the fire itself is
    # identical either way.
    queue_paused: bool = False
    # How many schedule occurrences the catch-up skip branch dropped for
    # this fire, in fire units (see _plan_fire's skip branch): zero for a
    # fire that owed nothing. The counter and gauge ride the tick's
    # commit-gated emission; the plan merely carries the count here.
    skipped_slots: int = 0
    # True when the skip-count walk spent its slice of the tick budget
    # (:data:`_SKIP_WALK_BUDGET_FRACTION`) before reaching the recomputed
    # fire: the count is then a floor, not the depth, and every surface
    # that shows the count flags it. Absent-count semantics are unchanged:
    # the fire lands at the recomputed slot either way.
    skipped_slots_partial: bool = False


@dataclass(frozen=True, slots=True)
class _FireFailure:
    """One failed fire, whether it failed while planning or while writing.

    ``error_text`` is the exception message with NUL codepoints replaced
    by the visible ``\\x00`` escape, with a class-name fallback because
    ``str()`` of a bare ``TimeoutError`` (exactly what a hung payload
    factory produces via ``resolve_payload``'s ``wait_for``) is the empty
    string, and an empty error column records a failure with no reason
    at all.  Sanitized rather than rejected because the text is derived
    from an uncontrolled exception and feeds the batched failures
    UPDATE's ``unnest($2::text[])``: a raw NUL aborts that whole
    statement (SQLSTATE 22021), losing the ``consecutive_failures`` and
    auto-disable bookkeeping for every schedule in the tick, the same
    rationale as ``worker/_handlers.py``'s terminal-write sanitization.
    """

    schedule_id: UUID
    row: asyncpg.Record
    error_text: str


@dataclass(frozen=True, slots=True)
class _BufferedFailureTelemetry:
    """Deferred failure telemetry for one failed-or-struck schedule.

    Carries everything the post-commit emission needs to open the
    per-failure span (PRODUCER kind, the link captured at failure time,
    schedule/worker attributes), mark it ERROR, attach the
    ``cron.auto_disabled`` event, and emit the metric delta.  Nothing is
    exported at failure time: a strike persists only if the tick's
    failures UPDATE executes and the caller's transaction commits, so
    exporting at strike time claims schedule failures (and auto-disables)
    the database can still roll back, see the emission section in
    :func:`tick_cron`.
    """

    failure: _FireFailure
    # BaseException: a payload factory's SystemExit arrives as the
    # unwrapped original (see the per-schedule except branch), so the
    # buffered telemetry carries the factory's own BaseException.
    exc: BaseException
    links: list[trace.Link] | None
    worker_id: UUID


_SCHEDULE_PHASE_IDENTITY_PREDICATE: Final[str] = (
    "s.cron_expr = f.cron_expr "
    "AND s.timezone = f.timezone "
    "AND s.dst_strategy = f.dst_strategy "
    "AND s.next_fire_at IS NOT DISTINCT FROM f.original_next_fire_at"
)
_SCHEDULE_PHASE_IDENTITY_OLD_PREDICATE: Final[str] = (
    "OLD.cron_expr = f.cron_expr "
    "AND OLD.timezone = f.timezone "
    "AND OLD.dst_strategy = f.dst_strategy "
    "AND OLD.next_fire_at IS NOT DISTINCT FROM f.original_next_fire_at"
)
"""Guard shared by the post-fire success and suppression UPDATEs in :func:`tick_cron`.

Advances ``next_fire_at`` only when the row's timing definition and phase match
what the tick read, preserving any concurrent ``update_schedule``,
``converge_schedule``, explicit re-phase, or Admin UI skip.
"""


@dataclass(frozen=True, slots=True)
class _SuppressedFire:
    """One planned fire dropped before the enqueue, by a policy preflight
    (singleton / max_pending), by the schedule's own active job
    (overlap_active), or by the tick's budget running out before the payload
    factory could be called, with the ``next_fire_at`` the suppression
    UPDATE advances the schedule to, and the fields the post-write log
    events need.

    Two advance flavours share this bucket because both must leave the
    schedule's failure accounting untouched (a suppressed slot neither
    punishes nor amnestiates), but they advance differently:
    ``singleton_collision`` / ``max_pending`` / ``overlap_active`` advance
    to the computed next CRON SLOT: that slot is genuinely unlandable while
    the blocker holds, so re-trying it would hot-loop against the blocker,
    while ``tick_budget`` advances only :data:`_TICK_BUDGET_RETRY_DELAY`:
    the slot is still owed and perfectly landable, only its funding was
    missing, so the schedule retries on the very next tick instead of
    losing the slot.
    """

    schedule_id: UUID
    row: asyncpg.Record
    actor: str
    next_fire_at: datetime
    reason: Literal["singleton_collision", "max_pending", "overlap_active", "tick_budget"]
    blocking_job_id: UUID | None
    current_count: int | None
    max_pending: int | None
    # Skips the catch-up branch walked before this suppression or deferral
    # decided the fire: the suppression UPDATE durably advances next_fire_at
    # past the beyond-window overdue state (to the next cron slot for policy
    # suppression, or to server_now + _TICK_BUDGET_RETRY_DELAY for budget/pool
    # deferral), so the committed update must count these dropped slots.
    skipped_slots: int = 0
    skipped_slots_partial: bool = False
    deferral_reason: str | None = None


async def resolve_payload(
    row: asyncpg.Record, *, timeout_s: float | None = None
) -> dict[str, object]:
    """Resolve payload from ``payload_factory`` or ``static_payload``.

    Delegates to :func:`~taskq.cron.resolve_payload`, passing the
    caller's per-factory deadline through. :class:`CronFactoryPoolRefusedError`
    (pool refusal before user code ran) is converted by :func:`_plan_fire` into
    a no-strike deferral; all other exceptions (including ``TypeError`` from a
    factory returning an unexpected type) propagate to the caller so the
    per-schedule failure handling inside :func:`tick_cron` increments
    ``consecutive_failures`` and triggers auto-disable.
    """
    pf: str | None = row["payload_factory"]
    return await resolve_cron_payload(pf, row["metadata"], timeout_s=timeout_s)


def _compute_fire_failure(
    row: asyncpg.Record,
    # BaseException: the choke point unwraps the factory-SystemExit
    # carrier before this call, so the record is built from the factory's
    # own exception, whatever its class.
    exc: BaseException,
) -> _FireFailure:
    """The pure half of the per-failure except-branch: sanitize the error text.

    Strike count and auto-disable decisions are computed atomically by the
    batched failure UPDATE against the row's committed ``consecutive_failures``
    and returned via ``RETURNING``. No span, no export, the telemetry half
    (:func:`_mark_failure_span`) runs from the end-of-tick emission only, after
    every statement of the tick has executed; see
    :class:`_BufferedFailureTelemetry`.

    ``error_text`` is NUL-sanitized (see :class:`_FireFailure`) because it
    is bound as ``text`` by the batched failures UPDATE, and carries the
    exception's class name as a fallback when the message is empty:
    ``str(TimeoutError())`` is ``''``, exactly what ``resolve_payload``'s
    ``wait_for`` raises for a payload factory that never returns, and
    without the fallback a schedule can be failing (and auto-disabled)
    with an empty reason in the column, the log event and the exported
    span status.
    """
    class_name = type(exc).__name__
    return _FireFailure(
        schedule_id=row["id"],
        row=row,
        error_text=sanitize_nul_str(str(exc) or class_name),
    )


def _mark_failure_span(
    span: Span,
    failure: _FireFailure,
    # BaseException: the buffered telemetry's exc is the factory's own
    # exception (see _BufferedFailureTelemetry), not always an Exception.
    exc: BaseException,
    *,
    consecutive: int | None,
    auto_disable: bool,
) -> None:
    """The telemetry half of the per-failure handling: mark the
    (already-open) failure span ERROR and attach ``cron.auto_disabled``
    when the committed failure UPDATE auto-disabled the row.

    The span status description and the event carry
    :func:`safe_exception_message`, span text is exported to third-party
    telemetry backends, and ``str()`` of a constraint violation quotes row
    values.  Both fall back to the exception's class name when the message
    is empty, for the same reason as :func:`_compute_fire_failure`.
    """
    class_name = type(exc).__name__
    span_text = safe_exception_message(exc) or class_name
    span.set_status(StatusCode.ERROR, span_text)
    if auto_disable and consecutive is not None:
        span.add_event(
            "cron.auto_disabled",
            {
                "schedule_name": failure.row["actor"],
                "last_error": span_text,
                "failure_count": consecutive,
            },
        )


async def _suppress_policy_collisions(
    conn: asyncpg.Connection,
    schema: str,
    successes: list[_FireSuccess],
    actor_policies: Mapping[str, ActorFirePolicyLike],
    actor_configs: Mapping[str, _ActorConfig],
    overlap_advanced: set[UUID],
) -> tuple[list[_FireSuccess], list[_SuppressedFire]]:
    """Split the planned fires into those the batch may enqueue and those a
    singleton / max_pending preflight suppresses.

    The two queries mirror the enqueue path's own predicates
    (``_sql_templates.py``'s ``singleton_preflight`` and
    ``enqueue_max_pending_count``) so a cron fire and a client enqueue
    answer the same question against the same rows.  Both run before the
    batched enqueue because the enqueue path classifies these conditions
    as typed *errors*: a singleton fire reaching the batched INSERT while
    a blocker is active violates ``jobs_singleton_uniq`` and aborts the
    whole statement, landing every planned fire in the tick's generic
    failure path, striking schedules whose only defect is a busy actor
    (the auto-disable trap).

    The second singleton gate is in memory, not a query: two due
    schedules for one singleton actor both pass the blocker preflight
    (neither of this tick's jobs exists yet), and enqueueing both would
    violate the same index from inside the batch.  The earlier slot wins;
    the later one is suppressed against the winner's job id.

    The ``max_pending`` gate carries the same in-memory second half: a
    kept plan's enqueue args are pending or scheduled the moment the
    batch commits, so every later plan for the same capped actor is
    evaluated against the DB count PLUS the tick's own kept plans, the
    count a second, sequential client enqueue would see.  The DB count
    alone (still zero mid-tick) admits every plan in the batch and lands
    cap+N jobs from one tick.  A plan whose own args exceed the remaining
    capacity (the DST ``allof`` pair: one immediate occurrence plus one
    future-scheduled) is trimmed to what fits. ``next_fire_at`` stays on
    the plan's earlier next occurrence (or the value the delivered-twin
    walk already advanced it to), never overwritten with the dropped
    twin's later instant, and never rewound onto an instant that walk
    skipped as delivered; the schedule's own subsequent ticks deliver
    the remaining occurrences at capacity, never silently dropped and
    never past the cap. *overlap_advanced* names the plans whose
    ``next_fire_at`` the delivered-twin walk advanced.

    Each capped actor's effective cap is RESOLVED here, not taken from
    the policy map alone: a non-NULL operator-stored
    ``actor_config.max_pending`` (carried by *actor_configs*, from the
    ac-rows SELECT the tick already runs) is authoritative over the
    registry literal the policy map carries, it can tighten a declared
    literal or cap an actor declared without one, including the stored-0
    emergency drain, while a NULL stored value leaves the literal
    standing and neither means uncapped, exactly as today.  The singleton
    flag stays registry-only: it is not a stored actor_config field.
    """
    singleton_actors: list[str] = sorted(
        {
            plan.actor
            for plan in successes
            if (policy := actor_policies.get(plan.actor)) is not None and policy.singleton
        }
    )
    blocking: dict[str, UUID] = {}
    if singleton_actors:
        # ``min(id::text COLLATE "C")``, Postgres has no ``min(uuid)`` aggregate;
        # forcing the C collation guarantees byte-order comparison identical to
        # UUIDv7 timestamp order even in databases using an ICU numeric
        # collation (e.g. ``und-u-kn``, where ``'019a0000'`` sorts before
        # ``'01910000'`` because 19 < 1910000), so the blocker picked is always
        # the oldest active singleton job.
        blocker_rows: list[asyncpg.Record] = await conn.fetch(
            f"SELECT actor, count(*)::int AS active_count, "
            f'min(id::text COLLATE "C")::uuid AS blocking_job_id '
            f'FROM "{schema}".jobs '
            f"WHERE actor = ANY($1::text[]) "
            f"AND status IN ('pending', 'scheduled', 'running') "
            f"AND metadata @> '{{\"singleton\": true}}'::jsonb "
            f"GROUP BY actor",
            singleton_actors,
        )
        blocking = {str(rec["actor"]): rec["blocking_job_id"] for rec in blocker_rows}

    capped: dict[str, int] = {}
    for plan in successes:
        if plan.actor in blocking:
            continue
        policy = actor_policies.get(plan.actor)
        ac = actor_configs.get(plan.actor)
        resolved = resolve_max_pending(
            ac.max_pending if ac is not None else None,
            policy.max_pending if policy is not None else None,
        )
        if resolved is not None:
            capped[plan.actor] = resolved
    pending_counts: dict[str, int] = {}
    if capped:
        count_rows: list[asyncpg.Record] = await conn.fetch(
            f"SELECT actor, count(*)::int AS pending_count "
            f'FROM "{schema}".jobs '
            f"WHERE actor = ANY($1::text[]) "
            f"AND status IN ('pending', 'scheduled') "
            f"GROUP BY actor",
            sorted(capped),
        )
        pending_counts = {str(rec["actor"]): int(rec["pending_count"]) for rec in count_rows}

    kept: list[_FireSuccess] = []
    suppressed: list[_SuppressedFire] = []
    fired_singleton_job: dict[str, UUID] = {}
    # Pending/scheduled occupancy this tick itself is about to create for a
    # capped actor, the rows do not exist at preflight time, but a second
    # sequential client enqueue would see them (the first has committed).
    intra_pending: dict[str, int] = {}
    for plan in successes:
        policy = actor_policies.get(plan.actor)
        if plan.actor in blocking:
            suppressed.append(_singleton_suppressed(plan, blocking[plan.actor]))
            continue
        if policy is not None and policy.singleton and plan.actor in fired_singleton_job:
            suppressed.append(_singleton_suppressed(plan, fired_singleton_job[plan.actor]))
            continue
        if plan.actor in capped:
            occupied = pending_counts.get(plan.actor, 0) + intra_pending.get(plan.actor, 0)
            cap = capped[plan.actor]
            if occupied >= cap:
                suppressed.append(_max_pending_suppressed(plan, occupied, cap))
                continue
            capacity = cap - occupied
            if len(plan.enqueue_args) > capacity:
                deferred_at = plan.enqueue_args[capacity].scheduled_at
                if deferred_at is None:
                    # Unreachable today: only the dst ``allof`` pair produces
                    # more than one args and its extras are always
                    # future-scheduled. An extra occurrence due now cannot be
                    # deferred without exceeding the cap, so the plan
                    # suppresses whole rather than enqueue past the limit.
                    suppressed.append(_max_pending_suppressed(plan, occupied, cap))
                    continue
                log.info(
                    "max-pending-dst-overlap-deferred",
                    kind="cron_fire",
                    actor=plan.actor,
                    schedule_id=str(plan.schedule_id),
                    deferred_at=deferred_at.isoformat(),
                )
                next_fire_at = plan.next_fire_at
                deferred_utc = deferred_at.astimezone(UTC)
                next_fire_utc = next_fire_at.astimezone(UTC)
                if plan.schedule_id not in overlap_advanced and deferred_utc < next_fire_utc:
                    next_fire_at = deferred_at
                plan = replace(
                    plan,
                    enqueue_args=plan.enqueue_args[:capacity],
                    next_fire_at=next_fire_at,
                )
        kept.append(plan)
        if policy is not None and policy.singleton:
            fired_singleton_job[plan.actor] = plan.enqueue_args[0].id
        if plan.actor in capped:
            intra_pending[plan.actor] = intra_pending.get(plan.actor, 0) + len(plan.enqueue_args)
    return kept, suppressed


def _singleton_suppressed(plan: _FireSuccess, blocking_job_id: UUID) -> _SuppressedFire:
    return _SuppressedFire(
        schedule_id=plan.schedule_id,
        row=plan.row,
        actor=plan.actor,
        next_fire_at=plan.next_fire_at,
        reason="singleton_collision",
        blocking_job_id=blocking_job_id,
        current_count=None,
        max_pending=None,
        skipped_slots=plan.skipped_slots,
        skipped_slots_partial=plan.skipped_slots_partial,
    )


def _max_pending_suppressed(plan: _FireSuccess, current_count: int, cap: int) -> _SuppressedFire:
    return _SuppressedFire(
        schedule_id=plan.schedule_id,
        row=plan.row,
        actor=plan.actor,
        next_fire_at=plan.next_fire_at,
        reason="max_pending",
        blocking_job_id=None,
        current_count=current_count,
        max_pending=cap,
        skipped_slots=plan.skipped_slots,
        skipped_slots_partial=plan.skipped_slots_partial,
    )


_DETAIL_KEY_RE = re.compile(r"^Key \((?P<cols>[^)]*)\)=\((?P<vals>.*)\) already exists\.$")
"""Postgres' unique-violation detail line: the index's columns and the
colliding values.  ``jobs_singleton_uniq`` is keyed on ``(actor)`` and
``jobs_pkey`` on ``(id)`` (the initial migration), so the values name the
colliding actor or the collided job id, the one fact per-plan
attribution needs without re-inserting anything."""

_ATTRIBUTABLE_CONSTRAINTS: Final[frozenset[str]] = frozenset({"jobs_pkey", "jobs_singleton_uniq"})
"""The only constraints whose violations per-plan attribution may trust.

The detail regex accepts any ``(cols)=(vals) already exists.`` shape an
index can produce, but only these two are TaskQ's own.  An operator-added
non-partial unique index on ``(actor)`` raises the same ``Key
(actor)=(x)`` detail under a different constraint name; see
:func:`_attribute_violation`."""


def _attributable_violation(exc: Exception) -> UniqueViolationError | None:
    """The ``UniqueViolationError`` *exc* carries, raw or converted.

    The enqueue paths convert a server-side ``jobs_singleton_uniq``
    violation into a typed refusal (:class:`SingletonCollisionError`)
    raised ``from`` the driver's error, the caller-facing contract for
    client enqueues.  For the tick's per-plan attribution that wrapper is
    opaque: the constraint name and the ``Key (cols)=(vals)`` detail the
    attribution parses live on the wrapped violation, and the wrapper's
    own text (``BackpressureError: actor=…, pending=0, max_pending=None``)
    names neither, a strike recorded from it loses the committed
    outcome's identity.  Walking the explicit cause chain (``__cause__``
    only, the conversion's documented intent, never ``__context__``,
    which can name an unrelated exception merely being handled) lets
    attribution and the strike text follow the violation that COMMITTED,
    not the conversion.  Bounded: a pathological chain must not loop the
    tick, and an unconverted violation answers at depth zero.
    """
    current: BaseException | None = exc
    for _ in range(8):
        if isinstance(current, UniqueViolationError):
            return current
        if current is None:
            return None
        current = current.__cause__
    return None


def _attribute_violation(
    pending: list[_FireSuccess],
    exc: Exception,
) -> tuple[UniqueViolationError, list[_FireSuccess], list[_FireSuccess]] | None:
    """Map a batched-INSERT unique violation to the plan(s) that caused it.

    Returns ``(violation, offenders, survivors)``, the unwrapped
    violation the strike text and span status are recorded from, the
    plan(s) it indicts, and the plans cleared to retry, or ``None``
    when the error cannot be attributed SAFELY, any other exception
    type, a violation of a constraint TaskQ does not own, an unparsable
    or truncated detail line, or a value naming no pending plan.  The
    caller isolates per plan on ``None`` rather than guessing: striking
    the wrong schedule is the auto-disable trap this whole path exists
    to avoid.

    Every attribution is verified against the pending plans before it is
    trusted: an ``id`` value must be a job id some pending plan actually
    mints, and an ``actor`` value must name a plan whose args carry the
    ``singleton`` stamp, the partial index covers only stamped rows, so
    an unstamped plan for the same actor cannot be the violator.  A value
    that verifies against nothing pending means the detail is not telling
    us which of OUR rows collided (PG truncates long detail values;
    indexes can be added by an operator), unattributable, on purpose.
    """
    violation = _attributable_violation(exc)
    if violation is None:
        return None
    # Why: gate on the constraint name, not just the detail's column list.
    # Today only jobs_pkey (id) and jobs_singleton_uniq (actor, partial)
    # can produce the detail shapes parsed below, but an operator-added
    # non-partial unique index on (actor) raises the same "Key
    # (actor)=(x) already exists." detail under its own name, and
    # attributing from the detail alone would strike a singleton-stamped
    # plan of that actor when the violator was an unstamped row the
    # operator's index (not TaskQ's) rejected, a wrong strike toward
    # auto-disable.  A None/unknown constraint name falls back too: only
    # the two names TaskQ ships are attributable.
    if violation.constraint_name not in _ATTRIBUTABLE_CONSTRAINTS:
        return None
    match = _DETAIL_KEY_RE.match(violation.detail or "")
    if match is None:
        return None
    cols = match.group("cols")
    value = match.group("vals")
    if cols == "id":
        try:
            collided: UUID = UUID(value)
        except ValueError:
            return None
        offenders = [
            plan for plan in pending if any(args.id == collided for args in plan.enqueue_args)
        ]
    elif cols == "actor":
        offenders = [
            plan
            for plan in pending
            if plan.actor == value
            and any(args.metadata.get("singleton") is True for args in plan.enqueue_args)
        ]
    else:
        return None
    if not offenders:
        return None
    struck_ids = {plan.schedule_id for plan in offenders}
    return violation, offenders, [plan for plan in pending if plan.schedule_id not in struck_ids]


def _strike_plans(
    plans: list[_FireSuccess],
    exc: Exception,
    failures: list[_FireFailure],
    telemetry: list[_BufferedFailureTelemetry],
    worker_id: UUID,
) -> None:
    """Convert write-failed plans into per-schedule failures, appended to
    *failures*, and buffer their telemetry in *telemetry* for the
    end-of-tick emission.

    The failure RECORD must exist at strike time, the tick's failures
    UPDATE binds it, but the span, auto-disable event and metric delta
    must not be exported here: the strikes only persist if that UPDATE
    executes and the caller's transaction commits, and a TRANSIENT error
    from any later statement of the tick rolls them all back (the
    emission site in :func:`tick_cron` is the single exporter).
    """
    for plan in plans:
        current_span = trace.get_current_span()
        current_ctx = current_span.get_span_context()
        links = [trace.Link(current_ctx)] if current_ctx.is_valid else None
        failure = _compute_fire_failure(plan.row, exc)
        failures.append(failure)
        telemetry.append(
            _BufferedFailureTelemetry(
                failure=failure,
                exc=exc,
                links=links,
                worker_id=worker_id,
            )
        )


async def _enqueue_planned_fires(
    conn: asyncpg.Connection,
    backend: Backend,
    plans: list[_FireSuccess],
    failures: list[_FireFailure],
    telemetry: list[_BufferedFailureTelemetry],
    worker_id: UUID,
) -> list[_FireSuccess]:
    """Enqueue the planned fires and return the plans whose jobs landed.

    The whole batch is one ``INSERT ... SELECT`` statement, so Postgres
    aborts the entire statement when a single row violates a constraint,
    and a statement error poisons the surrounding transaction (every later
    statement fails with SQLSTATE 25P02 until rollback).  Both halves of
    that sentence are what the pre-batching per-row enqueue never had to
    face, and what this helper's shape contains:

    * The enqueue runs inside a SAVEPOINT (asyncpg's nested
      ``conn.transaction()`` on the caller's already-open transaction): a
      failed batch rolls back to the savepoint, leaving the caller's
      transaction alive and the tick's remaining bookkeeping, the
      survivors' advance, the suppression UPDATE, the strikes, committable.
      Without it, the failure UPDATE below would raise
      ``InFailedSQLTransactionError`` itself: no strike ever
      persisted, while the span/metric telemetry still claimed every
      schedule failed (and the leader's backstop guard counted the
      non-transient abort toward killing the worker).
    * A unique violation is attributed from the error itself
      (:func:`_attribute_violation`): the colliding plan(s) take one
      strike each and the SURVIVORS retry as a batch.  The preflight is
      advisory, a client enqueue committing between the preflight SELECT
      and this INSERT (READ COMMITTED: the INSERT takes a fresh snapshot)
      is a race the tick lost for that one actor, not a defect of every
      schedule in the batch.  Each retry strikes at least one plan, so
      the loop is bounded by the batch size.
    * Transient PG errors (:data:`TRANSIENT_PG_ERRORS`, statement
      timeout, connection drop, server shutdown) re-raise without
      recording a single failure: the caller's transaction rolls back and
      the leader's transient handling retries the tick.  A strike is a
      statement about the SCHEDULE's health; PG weather must not write
      one, however many schedules were in flight.
    * Any other failure is not attributable from the error alone, so each
      plan retries in its own savepoint: the plans that individually fail
      take their own strike with their own exception; the plans that
      individually succeed land.  This is the fallback for shapes like a
      check violation or a NUL that escaped to the server, per-plan cost
      is paid only on the failure path.
    """
    pending = list(plans)
    landed: list[_FireSuccess] = []
    while pending:
        batch_args = [args for plan in pending for args in plan.enqueue_args]
        try:
            async with conn.transaction():
                await backend.enqueue_batch(
                    batch_args,
                    connection=conn,
                    # Pre-admitted by _suppress_policy_collisions, which
                    # trims every plan to the remaining capacity: re-checking
                    # here would turn a concurrent client enqueue borrowing the
                    # last slot into a whole-tick abort, striking schedules
                    # whose only defect is a busy actor (the auto-disable trap
                    # the preflight exists to prevent). Accepted converse cost:
                    # a client commit landing between the preflight SELECT and
                    # this INSERT overshoots the cap by that commit, bounded by
                    # one tick's kept plans, liveness over strictness, stated.
                    # That same commit can violate jobs_singleton_uniq, the
                    # attribution + survivor-retry below is the backstop for
                    # exactly that window.
                    enforce_max_pending=False,
                )
            landed.extend(pending)
            pending = []
        except TRANSIENT_PG_ERRORS:
            raise
        except Exception as exc:
            attributed = _attribute_violation(pending, exc)
            if attributed is not None:
                # Strike with the unwrapped violation, not the raised
                # wrapper: a converted refusal's own text (the typed
                # SingletonCollisionError) names no constraint, so the
                # recorded strike would not identify the committed
                # outcome, the racer's row must carry
                # jobs_singleton_uniq itself, exactly as an unconverted
                # jobs_pkey collision does.
                violation, offenders, survivors = attributed
                _strike_plans(offenders, violation, failures, telemetry, worker_id)
                pending = survivors
            else:
                for plan in pending:
                    try:
                        async with conn.transaction():
                            await backend.enqueue_batch(
                                plan.enqueue_args,
                                connection=conn,
                                enforce_max_pending=False,
                            )
                        landed.append(plan)
                    except TRANSIENT_PG_ERRORS:
                        raise
                    except Exception as plan_exc:
                        _strike_plans([plan], plan_exc, failures, telemetry, worker_id)
                pending = []
    return landed


async def _find_overlap_blockers(
    conn: asyncpg.Connection,
    schema: str,
    rows: list[asyncpg.Record],
) -> dict[UUID, UUID]:
    """Find at most one active blocker per due ``overlap_policy='skip'`` schedule.

    One batched query for every due row that opts into overlap suppression,
    and zero statements when none does. The predicate repeats the
    ``jobs_active_cron_schedule_idx`` conjuncts so the preflight is an index
    seek per schedule rather than a scan of terminal history or the live
    backlog; ``ORDER BY id LIMIT 1`` picks the oldest blocker deterministically.
    """
    opted_in = [row for row in rows if row["overlap_policy"] == "skip"]
    if not opted_in:
        return {}
    blocker_rows: list[asyncpg.Record] = await conn.fetch(
        cron_overlap_preflight_sql(schema),
        list(range(len(opted_in))),
        [str(row["id"]) for row in opted_in],
    )
    return {opted_in[int(rec["idx"])]["id"]: rec["blocking_job_id"] for rec in blocker_rows}


def _resolve_catch_up_fire(
    row: asyncpg.Record,
    server_now: datetime,
    settings: WorkerSettings,
    *,
    tick_deadline_at: float,
    walk_budget: _SkipWalkBudget,
) -> tuple[datetime, DstStrategy, int, bool]:
    """Resolve one due row's fire instant and catch-up skip accounting.

    Shared by ordinary planning and overlap suppression so a blocked overdue
    schedule drops the same historical slots and spends the tick's single
    walk budget exactly like a firing one.
    """
    catch_up_cutoff = server_now - settings.cron_catch_up_window
    fire_at: datetime = row["next_fire_at"]
    # Subscript, not .get(default): the tick's SELECT is contracted to provide
    # this column, and a defaulting read is exactly what hid its absence,
    # every schedule silently fired with 'skip' semantics, whatever it stored,
    # and the dst-overlap branch was unreachable.
    dst_strategy_raw: str = row["dst_strategy"]
    dst_strategy: DstStrategy = dst_strategy_raw if dst_strategy_raw in DST_STRATEGIES else "skip"
    # The drop count, in fire units: every schedule occurrence between the
    # owed slot and the recomputed one is a fire this system will not even
    # attempt -- the catch-up window's skip is the tick admitting it lost
    # the race. Counted by hopping the schedule forward from the owed slot
    # (the same walk the dst overlap-twin probe makes, bounded by the
    # recomputed fire, with the same monotonicity belt), because the count
    # must be in the schedule's own period units -- "3" on a */5 schedule
    # means three dropped fires, the number the runaway predicate compares
    # against the cron period -- and no cheaper expression of that exists
    # for arbitrary cron expressions. The walk runs at most once per
    # beyond-window fire attempt: after this tick, next_fire_at is in the
    # future, so a sustained drop count means the schedule keeps losing
    # the race, exactly the signal.
    skipped_slots = 0
    catching_up = fire_at < catch_up_cutoff
    # The walk is bounded by the tick's shared walk-time slice (see
    # _SKIP_WALK_BUDGET_FRACTION): a deep backlog trips the budget, the
    # count stops at its floor, and the fire proceeds. The walk charges
    # its own elapsed time against the shared pot; the clamp below also
    # keeps earlier tick work from extending it past the absolute deadline.
    skipped_slots_partial = False
    if catching_up:
        recomputed_fire = compute_next_fire_after(
            row["cron_expr"], row["timezone"], server_now, dst_strategy=dst_strategy
        )[0]
        recomputed_fire_utc = recomputed_fire.astimezone(UTC)
        cursor = fire_at
        walk_started = _loop_clock()
        # Earlier plans may have spent tick time since the shared slice was
        # sized. The walk gets the smaller of its own pot and the funded time
        # remaining now, leaving the write reserve for the batch and COMMIT.
        walk_allowance = min(
            walk_budget.remaining,
            max(
                0.0,
                _funded_until(settings, tick_deadline_at=tick_deadline_at) - walk_started,
            ),
        )
        while cursor.astimezone(UTC) < recomputed_fire_utc:
            if _loop_clock() - walk_started >= walk_allowance:
                skipped_slots_partial = True
                break
            nxt = compute_next_fire_after(
                row["cron_expr"], row["timezone"], cursor, dst_strategy=dst_strategy
            )[0]
            if nxt.astimezone(UTC) <= cursor.astimezone(UTC):
                # Monotonicity belt, as in the overlap-twin walk: the
                # computation is pinned to answer strictly after its seed;
                # a regression there must not turn this count into a loop.
                break
            skipped_slots += 1
            cursor = nxt
        walk_budget.remaining -= _loop_clock() - walk_started
        fire_at = recomputed_fire
    return fire_at, dst_strategy, skipped_slots, skipped_slots_partial


def _overlap_suppressed_fire(
    row: asyncpg.Record,
    blocking_job_id: UUID,
    server_now: datetime,
    settings: WorkerSettings,
    *,
    tick_deadline_at: float,
    walk_budget: _SkipWalkBudget,
) -> _SuppressedFire:
    """Plan a due fire blocked by its own schedule's active job.

    Advances to the computed next cron slot without resolving the payload,
    touching failure accounting, or pre-scheduling a DST ``allof`` twin: each
    occurrence is evaluated on its own due tick.
    """
    fire_at, dst_strategy, skipped_slots, skipped_slots_partial = _resolve_catch_up_fire(
        row,
        server_now,
        settings,
        tick_deadline_at=tick_deadline_at,
        walk_budget=walk_budget,
    )
    next_fire = compute_next_fire_after(
        row["cron_expr"], row["timezone"], fire_at, dst_strategy=dst_strategy
    )[0]
    return _SuppressedFire(
        schedule_id=row["id"],
        row=row,
        actor=row["actor"],
        next_fire_at=next_fire,
        reason="overlap_active",
        blocking_job_id=blocking_job_id,
        current_count=None,
        max_pending=None,
        skipped_slots=skipped_slots,
        skipped_slots_partial=skipped_slots_partial,
    )


async def tick_cron(
    conn: asyncpg.Connection,
    settings: WorkerSettings,
    backend: Backend,
    schema: str,
    worker_id: UUID,
    *,
    limit: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    actor_policies: Mapping[str, ActorFirePolicyLike] | None = None,
    is_leader: Callable[[], bool] | None = None,
    tick_deadline_at: float | None = None,
) -> int:
    """Fire due cron schedules and return how many fired.  Holds
    ``pg_try_advisory_xact_lock`` on the schema-qualified cron lock name to
    prevent double-fire during leader handover.

    *conn* MUST already be in an open transaction, the advisory lock is
    transaction-scoped and releases on COMMIT/ROLLBACK.

    *tick_deadline_at* is the tick's absolute deadline on
    :func:`_loop_clock`'s clock.  The shipped caller, the leader's cron loop,
    passes the exact instant its own ``asyncio.timeout_at`` expires, and every
    deadline the tick derives from it (the per-factory grant, the skip-walk
    slice) is measured against that same instant, so time the iteration spent
    before this call is charged to the tick instead of over-granted past the
    leader's deadline.  ``None``, for a standalone caller that owns no such
    scope, means the full ``dispatcher_command_timeout`` budget starting now.

    The tick also registers a notification listener on *conn* (the telemetry
    commit gate, see :func:`_emit_on_commit`) and leaves it registered: the
    shipped caller owns a dedicated conn that keeps the listener for the
    conn's lifetime.  A caller checking *conn* out of a pool must retire the
    listener before release (``cron_commit_gate_channel`` /
    ``_dispatch_commit_gate``), or asyncpg flags the release with an
    InterfaceWarning and the pool hands the next waiter a session that
    still LISTENs.

    One tick is a bounded batch: at most *limit* due schedules (ordered by
    ``next_fire_at``) are selected, planned in memory, and written with one
    batched enqueue plus one UPDATE per outcome branch.  A catch-up burst
    larger than *limit* drains across successive one-second ticks instead of
    one oversized transaction the leader's command deadline would roll back
    in full; the remainder stays due and untouched until its tick.

    The catch-up cutoff and the beyond-window recompute seed are read from
    the PG server clock in the same statement as the due read: the
    due-check (``next_fire_at <= statement_timestamp()``) is server-side,
    so every croniter seed must come from the same domain, and from the
    same instant, so a due row's ``next_fire_at`` never exceeds the seed.
    Seeding from the leader's Python clock shifts every recomputed fire by
    the app↔DB skew and can recompute ``next_fire_at`` into the server's
    past (a fire loop).

    *actor_policies* carries the fire defaults per actor: by default the
    worker's ``actor_registry`` projection, optionally extended with supplied
    policies for actors this leader does not register locally. ``None`` (the
    default, and every pre-plumbing caller) stamps no declared defaults and
    enforces no policy, exactly the previous behavior. With a policy present,
    planned fires carry the same declared defaults a client enqueue would get,
    and a fire blocked by an active singleton
    job or a full pending cap is SUPPRESSED: dropped from the batch,
    ``next_fire_at`` advanced, neither a fire nor a failure (suppressed
    slots are absent from the return count).  A schedule whose stored
    ``overlap_policy`` is ``skip`` is suppressed the same way while a job
    stamped with its own ``cron_schedule_id`` is ``pending``, ``scheduled``
    or ``running``; the check runs before payload resolution, is scoped
    strictly to the schedule id (never ``identity_key`` or the actor), and
    never pre-schedules a DST ``allof`` twin.  A factory-backed schedule
    the tick's funded budget could not pay for is suppressed the same
    way: one leader cadence of retry, no strike, because its factory
    never ran.  The ``max_pending`` cap is
    resolved per actor against the operator-stored ``actor_config`` row
    the tick already reads, a non-NULL stored value is authoritative
    over the registry literal, the client path's own rule, so a stored
    cap (including the stored-0 emergency drain) bounds the tick exactly
    like the same literal cap.
    """
    require_schema(schema)
    validate_positive("limit", limit)

    # One clock domain dates the whole tick: the synthesized budget and every
    # deadline derived from it. A caller that owns the enclosing scope (the
    # leader's cron loop) hands in that scope's exact expiry instead, so the
    # time it already spent before this call shrinks the tick's budget.
    if tick_deadline_at is None:
        tick_deadline_at = _loop_clock() + settings.dispatcher_command_timeout
    lock_name = schema_lock_name("cron", schema)
    # Two statements: the try-lock, then the planning clock + due read. The
    # leader ticks once a second and is idle almost always, so the idle
    # tick's cost is the round-trip count, but the read cannot share the
    # probe's statement: under read committed the statement's snapshot is
    # taken before the probe evaluates, so a commit landing in that gap
    # handed the contender the lock with a pre-advance snapshot and the
    # winner's batch refired (the double-fire this lock exists to
    # prevent). The due statement's own snapshot postdates the lock, so it
    # sees every advance the previous leader committed. The planning
    # clock, the due bound and their measurement record all live on
    # CRON_DUE_SQL_TEMPLATE; the lock probe lives on CRON_LOCK_SQL_TEMPLATE.
    lock_rows: list[asyncpg.Record] = await conn.fetch(cron_lock_sql(schema), lock_name)
    if not lock_rows or not bool(lock_rows[0]["got"]):
        # Why observable: this branch is benign for the sub-second leader
        # handover it exists to cover, but it is indistinguishable from total
        # cron failure. The lock is transaction-scoped and releases on
        # COMMIT/ROLLBACK -- which never happens if the holding session was
        # partitioned without a fin (a vnet blip, as opposed to a process kill,
        # which sends a fin and releases cleanly). Every subsequent tick then
        # returns here, cron stops firing fleet-wide, and neither
        # `taskq.cron.disabled_schedules` nor `consecutive_failures` moves,
        # because the tick never reaches a fire. Silence made that state
        # invisible. The stall is bounded by the server reaping the dead
        # backend (tcp_keepalives_*), not unbounded -- minutes, not forever.
        record_cron_lock_contention(str(worker_id))
        log.debug(
            "cron-tick-lock-contended",
            kind="cron_tick_lock_contended",
            worker_id=str(worker_id),
            lock=lock_name,
        )
        return 0

    tick_rows: list[asyncpg.Record] = await conn.fetch(cron_due_sql(schema), limit)
    if not tick_rows:
        return 0

    server_now: datetime = tick_rows[0]["server_now"]
    rows = tick_rows

    # One round trip for every distinct actor in the batch.  A missing actor
    # is not an error here, the planning loop turns each affected schedule
    # into a per-schedule failure with the same message the per-row lookup
    # raised before batching.
    actors: list[str] = sorted({str(row["actor"]) for row in rows})
    ac_rows: list[asyncpg.Record] = await conn.fetch(
        _ACTOR_CONFIG_SQL.format(schema=schema), actors
    )
    actor_configs: dict[str, _ActorConfig] = {
        str(ac_row["actor"]): _ActorConfig(
            queue=ac_row["queue"],
            max_attempts=ac_row["max_attempts"],
            retry_kind=ac_row["retry_kind"],
            max_pending=ac_row["max_pending"],
            retry_base=ac_row["retry_base"],
            retry_cap=ac_row["retry_cap"],
            retry_backoff=ac_row["retry_backoff"],
            retry_jitter=ac_row["retry_jitter"],
            result_ttl_seconds=ac_row["result_ttl"],
            default_priority=ac_row["default_priority"],
            # asyncpg hands a text[] back as a list; the fire contract carries
            # an immutable tuple, and a NULL column stays NULL (unsynced).
            actor_tags=(tuple(ac_row["actor_tags"]) if ac_row["actor_tags"] is not None else None),
            queue_paused=bool(ac_row["queue_paused"]),
        )
        for ac_row in ac_rows
    }

    overlap_blockers = await _find_overlap_blockers(conn, schema, rows)

    successes: list[_FireSuccess] = []
    failures: list[_FireFailure] = []
    # Overlap suppression, budget deferrals and policy suppressions all
    # flow into the one suppression UPDATE, the branch that advances
    # next_fire_at without touching failure accounting.
    suppressed: list[_SuppressedFire] = []
    # Failure telemetry (spans, auto-disable events, metric deltas) is
    # buffered here and exported only after every statement of the tick
    # has executed, see the emission section at the end of this function.
    failure_telemetry: list[_BufferedFailureTelemetry] = []
    # The tick's shared walk-time slice for the skip-count walks (see
    # _SKIP_WALK_BUDGET_FRACTION): one pot for the whole batch, sized from
    # what is left of the tick's deadline once its reads are done.
    walk_budget = _SkipWalkBudget(
        _skip_walk_slice(tick_deadline_at=tick_deadline_at, now=_loop_clock())
    )

    for row in rows:
        current_span = trace.get_current_span()
        current_ctx = current_span.get_span_context()
        links = [trace.Link(current_ctx)] if current_ctx.is_valid else None

        with safe_start_span(
            "cron fire",
            kind=SpanKind.PRODUCER,
            attributes={
                "cron_schedule_name": row["actor"],
                "taskq.worker_id": str(worker_id),
                # Why: per-schedule attribution lives here and on the log
                # lines, not on the consecutive-failures metric's label --
                # span cardinality is free (see obs/_otel.py).
                "taskq.cron_schedule_id": str(row["id"]),
            },
            links=links,
            new_root=True,
        ) as fire_span:
            try:
                blocking_job_id = overlap_blockers.get(row["id"])
                if blocking_job_id is not None:
                    # Decided before payload resolution: a blocked fire never
                    # calls its factory, never takes a strike, and advances
                    # through the suppression UPDATE with the shared catch-up
                    # accounting. The span stays unset (no failure claim) and
                    # carries the blocker's id for per-schedule attribution.
                    suppressed_fire = _overlap_suppressed_fire(
                        row,
                        blocking_job_id,
                        server_now,
                        settings,
                        tick_deadline_at=tick_deadline_at,
                        walk_budget=walk_budget,
                    )
                    if suppressed_fire.skipped_slots:
                        fire_span.set_attribute(
                            "taskq.cron.skipped_slots", suppressed_fire.skipped_slots
                        )
                        if suppressed_fire.skipped_slots_partial:
                            fire_span.set_attribute("taskq.cron.skipped_slots_partial", True)
                    fire_span.set_attribute("taskq.cron.blocking_job_id", str(blocking_job_id))
                    suppressed.append(suppressed_fire)
                    continue
                plan = await _plan_fire(
                    row,
                    server_now,
                    settings,
                    actor_configs,
                    actor_policies,
                    tick_deadline_at=tick_deadline_at,
                    walk_budget=walk_budget,
                )
                successes.append(plan)
                if plan.skipped_slots:
                    # The lag signal on the span, where per-schedule
                    # attribution is free (see the cardinality notes in
                    # obs/_otel.py): how many fire units this schedule was
                    # behind when the catch-up branch skipped them. Zero is
                    # not set -- a clean fire's span says nothing, the
                    # attribute's absence is the clean reading.
                    fire_span.set_attribute("taskq.cron.skipped_slots", plan.skipped_slots)
                    if plan.skipped_slots_partial:
                        fire_span.set_attribute("taskq.cron.skipped_slots_partial", True)
            except _TickBudgetExhaustedError as budget_exc:
                # Budget deferral, not a failure: ordered before the
                # generic except because this exception subclasses
                # TimeoutError (and Exception).  The factory never ran:
                # the only schedule with evidence against it is the one
                # whose factory consumed the budget ahead of this one,
                # and that schedule took its own strike through the
                # generic branch.  Striking here too was the hung-actor fix: the
                # failure UPDATE never advances next_fire_at, so the
                # identical batch returned in the identical order every
                # tick and healthy factory-backed schedules rode a hung
                # neighbour's strikes to auto-disable.  The span closes
                # unset, exactly like every other suppressed plan's:
                # the deferral is a post-commit log event, not a
                # failure claim the database can still roll back.
                suppressed.append(
                    _SuppressedFire(
                        schedule_id=row["id"],
                        row=row,
                        actor=row["actor"],
                        next_fire_at=server_now + _TICK_BUDGET_RETRY_DELAY,
                        reason="tick_budget",
                        blocking_job_id=None,
                        current_count=None,
                        max_pending=None,
                        skipped_slots=budget_exc.skipped_slots,
                        skipped_slots_partial=budget_exc.skipped_slots_partial,
                        deferral_reason=budget_exc.deferral_reason,
                    )
                )
            except Exception as exc:
                # Why buffered, not marked on the span above: that span
                # records the planning attempt and closes unset; the failure
                # claim (error status, auto-disable event) belongs to the
                # emission span, which opens only once the transaction has
                # committed, a rollback takes this failure with it.
                #
                # The unwrap first: a payload factory's SystemExit arrives
                # as the SystemExitCarrierError carrier (resolve_payload
                # converts it, see there), and the strike must record the
                # factory's own exception, never the carrier's name (a
                # false audit trail).
                exc = unwrap_system_exit(exc)
                failure = _compute_fire_failure(row, exc)
                failures.append(failure)
                failure_telemetry.append(
                    _BufferedFailureTelemetry(
                        failure=failure,
                        exc=exc,
                        links=links,
                        worker_id=worker_id,
                    )
                )

    # Policy preflight (singleton / max_pending parity with the client
    # enqueue path), before the batched enqueue, and only when a planned
    # success carries a flag, so ticks without flagged actors spend zero
    # extra statements.  Suppressed plans leave the enqueue list here and
    # never reach the failure path below.
    # Overlap-twin delivery is settled before the policy preflight: a
    # suppressed plan leaves the success list here, and its next_fire
    # flows into the suppression UPDATE below, whether the fold-1 twin
    # was already delivered by an earlier tick is independent of any
    # policy, and both UPDATE paths must carry the same advance.
    successes, overlap_advanced = await _skip_already_delivered_overlap_twins(
        conn, schema, successes, actor_policies
    )
    if actor_policies and successes:
        successes, policy_suppressed = await _suppress_policy_collisions(
            conn,
            schema,
            successes,
            actor_policies,
            actor_configs,
            overlap_advanced,
        )
        suppressed.extend(policy_suppressed)

    if successes:
        successes = await _enqueue_planned_fires(
            conn, backend, successes, failures, failure_telemetry, worker_id
        )

    committed_success_fire: dict[UUID, tuple[datetime, bool]] = {}
    if successes:
        # One statement advances every fired schedule: server-clock
        # last_fired_at, error cleared, failure count reset, and next_fire_at
        # from the plan only while the timing identity and original phase still
        # match (_SCHEDULE_PHASE_IDENTITY_PREDICATE). RETURNING gives post-commit
        # logs the committed next_fire_at instead of an overwritten plan.
        success_rows: list[asyncpg.Record] = await conn.fetch(
            f'UPDATE "{schema}".cron_schedules s '
            f"SET last_fired_at = clock_timestamp(), last_fire_error = NULL, "
            f"consecutive_failures = 0, "
            f"next_fire_at = CASE "
            f"WHEN {_SCHEDULE_PHASE_IDENTITY_PREDICATE} "
            f"THEN f.next_fire ELSE s.next_fire_at END "
            f"FROM unnest("
            f"$1::uuid[], $2::timestamptz[], $3::text[], $4::text[], $5::text[], $6::timestamptz[]"
            f") "
            f"AS f(id, next_fire, cron_expr, timezone, dst_strategy, original_next_fire_at) "
            f"WHERE s.id = f.id "
            f"RETURNING s.id, s.next_fire_at, "
            f"({_SCHEDULE_PHASE_IDENTITY_OLD_PREDICATE}) AS next_fire_advanced",
            [plan.schedule_id for plan in successes],
            [plan.next_fire_at for plan in successes],
            [str(plan.row["cron_expr"]) for plan in successes],
            [str(plan.row["timezone"]) for plan in successes],
            [str(plan.row["dst_strategy"]) for plan in successes],
            [plan.row["next_fire_at"] for plan in successes],
        )
        for rec in success_rows:
            committed_success_fire[rec["id"]] = (
                rec["next_fire_at"],
                bool(rec["next_fire_advanced"]),
            )

    committed_suppressed_fire: dict[UUID, tuple[datetime | None, bool]] = {}
    if suppressed:
        # next_fire_at only: suppression says nothing about the actor's
        # health, so no last_fired_at stamp (nothing fired), no
        # last_fire_error write, no consecutive_failures increment and no
        # reset either, a suppressed slot must neither punish nor amnesty.
        # Uses the same CASE ... RETURNING shape as the success UPDATE above so
        # PostgreSQL EvalPlanQual re-reads the committed row when blocked behind
        # an uncommitted concurrent writer, guaranteeing RETURNING always
        # observes the true committed next_fire_at rather than a stale
        # statement-start snapshot.
        suppressed_rows: list[asyncpg.Record] = await conn.fetch(
            f'UPDATE "{schema}".cron_schedules s '
            f"SET next_fire_at = CASE "
            f"WHEN {_SCHEDULE_PHASE_IDENTITY_PREDICATE} "
            f"THEN f.next_fire ELSE s.next_fire_at END "
            f"FROM unnest("
            f"$1::uuid[], $2::timestamptz[], $3::text[], $4::text[], $5::text[], $6::timestamptz[]"
            f") "
            f"AS f(id, next_fire, cron_expr, timezone, dst_strategy, original_next_fire_at) "
            f"WHERE s.id = f.id "
            f"RETURNING s.id, s.next_fire_at, "
            f"({_SCHEDULE_PHASE_IDENTITY_OLD_PREDICATE}) AS next_fire_advanced",
            [entry.schedule_id for entry in suppressed],
            [entry.next_fire_at for entry in suppressed],
            [str(entry.row["cron_expr"]) for entry in suppressed],
            [str(entry.row["timezone"]) for entry in suppressed],
            [str(entry.row["dst_strategy"]) for entry in suppressed],
            [entry.row["next_fire_at"] for entry in suppressed],
        )
        for rec in suppressed_rows:
            committed_suppressed_fire[rec["id"]] = (
                rec["next_fire_at"],
                bool(rec["next_fire_advanced"]),
            )

    committed_failures: dict[UUID, tuple[int, bool]] = {}
    if failures:
        # Increment relative to the committed row's consecutive_failures so a
        # concurrent reset (update_schedule(enabled=True) or recovery) is never
        # overwritten with a stale pre-reset strike count, and derive the
        # auto-disable decision from that committed count against the threshold.
        # ``AND s.enabled = true`` skips rows already disabled or deleted
        # concurrently; RETURNING feeds truthful committed counts and decisions
        # into post-commit logs, spans, and any_auto_disable.
        failure_rows: list[asyncpg.Record] = await conn.fetch(
            f'UPDATE "{schema}".cron_schedules s '
            f"SET last_fire_error = f.err, "
            f"consecutive_failures = s.consecutive_failures + 1, "
            f"enabled = CASE WHEN s.consecutive_failures + 1 >= $3::int "
            f"THEN false ELSE s.enabled END, "
            f"disabled_by = CASE WHEN s.consecutive_failures + 1 >= $3::int "
            f"THEN 'auto' ELSE s.disabled_by END "
            f"FROM unnest($1::uuid[], $2::text[]) "
            f"AS f(id, err) "
            f"WHERE s.id = f.id AND s.enabled = true "
            f"RETURNING s.id, s.consecutive_failures, s.enabled, "
            f"(NOT s.enabled AND s.disabled_by = 'auto') AS auto_disabled",
            [failure.schedule_id for failure in failures],
            [failure.error_text for failure in failures],
            settings.cron_auto_disable_threshold,
        )
        for rec in failure_rows:
            committed_failures[rec["id"]] = (
                int(rec["consecutive_failures"]),
                bool(rec["auto_disabled"]),
            )
        updated = len(failure_rows)
        if updated < len(failures):
            # A schedule disabled or deleted mid-tick is skipped by the
            # ``s.enabled = true`` predicate above.
            log.warning(
                "cron error UPDATE skipped; schedule no longer enabled",
                kind="cron_fire",
                worker_id=str(worker_id),
                skipped=len(failures) - updated,
            )
    any_auto_disable = any(auto_disabled for _, auto_disabled in committed_failures.values())

    # Immediate disabled-schedule gauge refresh ONLY when this tick committed
    # an auto-disable AND OTel is enabled; steady-state reconciliation of
    # out-of-process disables/recoveries runs on the leader's periodic metrics
    # cadence (_queue_depth_loop) instead of scanning cron_schedules at 1 Hz.
    disabled_counts_after: CronDisabledCounts | None = (
        await fetch_cron_disabled_counts(conn, schema)
        if any_auto_disable and otel_enabled()
        else None
    )

    # Whole-table per-actor failure totals so out-of-process disables/deletes
    # self-correct on the next due tick; skipped when OTel is off.
    failure_totals: dict[str, int] = (
        await _actor_failure_totals(conn, schema) if otel_enabled() else {}
    )

    # ── Telemetry emission, gated on the caller's COMMIT ─────────────
    #
    # Why: every claim below describes a row this tick wrote, a strike,
    # an auto-disable, a published message, a failure-count reset, and
    # those rows persist only if the caller's transaction commits. Emitted
    # inline, a failed COMMIT would leave operators reading an
    # auto-disable for a schedule the database still has enabled, and a
    # failure count for a strike the database says never happened, with no
    # way to reconstruct the trail from the row. So the whole emission is
    # a closure armed on the transaction's commit (see _emit_on_commit);
    # a rollback delivers nothing and the tick reports nothing.

    def _emit() -> None:
        # The per-actor most recent observed skip depths, for the slots-behind
        # gauge. Max per actor -- the depth of the actor's worst schedule; a
        # clean fire contributes 0, so an actor that caught up decays on its
        # next observation. Published after the loop, below.
        slots_behind: dict[str, int] = {}
        for plan in successes:
            if plan.prev_consecutive > 0:
                # Why actor, not schedule_id: the metric's dimension is the
                # registered actor set (bounded by the shipped code); the
                # schedule id rides the log line below and the cron-fire span.
                # The delta is this schedule's own prior count, so the actor's
                # balance lands on the sum of its other schedules' counts.
                record_cron_failure(plan.actor, -plan.prev_consecutive)
            committed = committed_success_fire.get(plan.schedule_id)
            logged_next_fire_at = committed[0] if committed is not None else plan.next_fire_at
            preserved_fields: dict[str, object] = (
                {"next_fire_at_preserved": True}
                if committed is not None and not committed[1]
                else {}
            )
            success_advanced = committed is not None and committed[1]
            if success_advanced and (plan.skipped_slots or plan.skipped_slots_partial):
                # A preserved concurrent edit leaves the owed slots due; only
                # the committed advance makes their planned count a durable drop.
                log.warning(
                    "cron missed slots skipped",
                    kind="cron_fire",
                    actor=plan.actor,
                    schedule_id=str(plan.schedule_id),
                    skipped_slots=plan.skipped_slots,
                    skipped_slots_partial=plan.skipped_slots_partial,
                )
            log.info(
                "cron fired",
                kind="cron_fire",
                actor=plan.actor,
                worker_id=str(worker_id),
                schedule_id=str(plan.schedule_id),
                next_fire_at=logged_next_fire_at.isoformat(),
                # Fire units the catch-up branch dropped for this fire:
                # 0 for a fire that owed nothing, so the field's presence
                # never has to be guessed at on a log dashboard.
                skipped_slots=plan.skipped_slots,
                # False means the count above is exact; True means the
                # walk's tick-budget slice expired mid-backlog and the
                # count is a floor (see _SKIP_WALK_BUDGET_FRACTION).
                skipped_slots_partial=plan.skipped_slots_partial,
                **preserved_fields,
            )
            if success_advanced and plan.skipped_slots:
                record_cron_skipped_slots(plan.actor, plan.skipped_slots)
            if plan.queue_paused:
                # The fire was durable (this closure runs post-commit), so
                # the reached-paused-queue fact is real, not a plan. Both a
                # dedicated line and a counter: a dashboard filters the
                # counter, a log search names the schedule and the queue.
                log.info(
                    "cron fired to paused queue",
                    kind="cron_fired_to_paused_queue",
                    actor=plan.actor,
                    worker_id=str(worker_id),
                    schedule_id=str(plan.schedule_id),
                    queue=plan.queue,
                    next_fire_at=logged_next_fire_at.isoformat(),
                    **preserved_fields,
                )
                record_cron_fired_to_paused_queue(plan.actor)
            # A clean fire re-observes its actor at 0: the depth decays on
            # the next committed observation, never stranding a stale level.
            slots_behind[plan.actor] = max(slots_behind.get(plan.actor, 0), plan.skipped_slots)
            record_published_message(plan.actor, plan.queue)

        for entry in failure_telemetry:
            failure = entry.failure
            committed_fail = committed_failures.get(failure.schedule_id)
            span_attributes: dict[str, str | bool] = {
                "cron_schedule_name": failure.row["actor"],
                "taskq.worker_id": str(entry.worker_id),
                # Why: same per-schedule attribution as the planning-loop
                # span above -- the metric lost this label on purpose.
                "taskq.cron_schedule_id": str(failure.schedule_id),
            }
            if committed_fail is None:
                # Schedule was concurrently disabled or deleted before the
                # failure UPDATE ran: preserve per-schedule failure
                # observability without claiming a committed strike or
                # auto-disable.
                span_attributes["taskq.cron.strike_committed"] = False
                with safe_start_span(
                    "cron fire",
                    kind=SpanKind.PRODUCER,
                    attributes=span_attributes,
                    links=entry.links,
                    new_root=True,
                ) as span:
                    _mark_failure_span(
                        span,
                        failure,
                        entry.exc,
                        consecutive=None,
                        auto_disable=False,
                    )
                log.error(
                    "cron fire failed",
                    kind="cron_fire",
                    actor=failure.row["actor"],
                    worker_id=str(entry.worker_id),
                    schedule_id=str(failure.schedule_id),
                    strike_committed=False,
                    error=failure.error_text,
                )
                continue

            consecutive, auto_disable = committed_fail
            # Span shape matches the strike-time export (producer kind, the
            # link captured at failure time, the cron_schedule_name /
            # worker_id / cron_schedule_id attributes), only the emission
            # time moved.
            with safe_start_span(
                "cron fire",
                kind=SpanKind.PRODUCER,
                attributes=span_attributes,
                links=entry.links,
                new_root=True,
            ) as span:
                _mark_failure_span(
                    span,
                    failure,
                    entry.exc,
                    consecutive=consecutive,
                    auto_disable=auto_disable,
                )
            log.error(
                "cron schedule auto-disabled" if auto_disable else "cron fire failed",
                kind="cron_fire",
                actor=failure.row["actor"],
                worker_id=str(entry.worker_id),
                schedule_id=str(failure.schedule_id),
                consecutive_failures=consecutive,
                error=failure.error_text,
            )
            # Why actor: the schedule id stays on this log line and the
            # cron-fire span, not on the metric (see the cardinality note in
            # obs/_otel.py).
            record_cron_failure(failure.row["actor"], 1)

        # Last, so it settles the series on what the database holds
        # whatever the per-event deltas above added: the deltas describe
        # what this tick did, the reconciliation describes what every
        # process has left behind. Per-event deltas remain commit-truthful
        # after demotion, but a stale term must not publish its whole-table
        # sample over the new leader's current-state series.
        if is_leader is None or is_leader():
            reconcile_cron_failures(failure_totals)

        if disabled_counts_after is not None and (is_leader is None or is_leader()):
            update_disabled_schedules_count(disabled_counts_after.disabled)
            update_failure_disabled_schedules_count(disabled_counts_after.failure_disabled)

        for entry in suppressed:
            committed_sup = committed_suppressed_fire.get(entry.schedule_id)
            suppression_advanced = committed_sup is not None and committed_sup[1]
            if suppression_advanced and entry.skipped_slots:
                # Only an advance that survived the phase guard drops the owed
                # slots. A preserved concurrent edit leaves them due, so their
                # planned count must not become durable-drop telemetry.
                record_cron_skipped_slots(entry.actor, entry.skipped_slots)
            if entry.skipped_slots > slots_behind.get(entry.actor, 0):
                # Unlike the cumulative counter, the gauge reports the current
                # depth even when a preserved edit leaves that depth outstanding.
                slots_behind[entry.actor] = entry.skipped_slots
            if suppression_advanced and (entry.skipped_slots or entry.skipped_slots_partial):
                log.warning(
                    "cron missed slots skipped",
                    kind="cron_fire",
                    actor=entry.actor,
                    schedule_id=str(entry.schedule_id),
                    skipped_slots=entry.skipped_slots,
                    skipped_slots_partial=entry.skipped_slots_partial,
                )
            if entry.reason == "singleton_collision":
                # Mirrors the enqueue path's own event shape (log only, the
                # enqueue path does not count singleton collisions), with the
                # cron attribution fields.
                log.info(
                    "singleton-collision",
                    actor=entry.actor,
                    blocking_job_id=(
                        str(entry.blocking_job_id) if entry.blocking_job_id is not None else None
                    ),
                    detection_path="cron_tick_preflight",
                    schedule_id=str(entry.schedule_id),
                    worker_id=str(worker_id),
                )
            elif entry.reason == "tick_budget":
                # info, not warning: the deferred schedule did nothing
                # wrong and the condition is transient whenever the
                # monopolizer ahead of it is failing (its own strikes
                # drain it toward auto-disable).  The non-transient
                # shape, a slow-successful monopolizer that never
                # strikes and never frees the budget, is what the
                # counter below exists to expose: a sustained deferral
                # rate is the operator-visible starvation signal, and
                # the log line carries the per-schedule trail.
                if committed_sup is not None:
                    sup_next_dt, sup_advanced = committed_sup
                    sup_next_iso: str | None = (
                        sup_next_dt.isoformat() if sup_next_dt is not None else None
                    )
                    sup_preserved_fields: dict[str, object] = (
                        {"next_fire_at_preserved": True}
                        if sup_next_dt is not None and not sup_advanced
                        else {}
                    )
                else:
                    sup_next_iso = None
                    sup_preserved_fields = {}
                deferral_reason_fields: dict[str, object] = (
                    {"deferral_reason": entry.deferral_reason}
                    if entry.deferral_reason is not None
                    else {}
                )
                log.info(
                    "cron-fire-budget-deferred",
                    kind="cron_fire",
                    actor=entry.actor,
                    schedule_id=str(entry.schedule_id),
                    worker_id=str(worker_id),
                    next_fire_at=sup_next_iso,
                    skipped_slots=entry.skipped_slots,
                    skipped_slots_partial=entry.skipped_slots_partial,
                    **deferral_reason_fields,
                    **sup_preserved_fields,
                )
                record_cron_budget_deferral(entry.actor)
            elif entry.reason == "overlap_active":
                if committed_sup is not None:
                    sup_next_dt, sup_advanced = committed_sup
                    overlap_next_iso: str | None = (
                        sup_next_dt.isoformat() if sup_next_dt is not None else None
                    )
                    overlap_preserved_fields: dict[str, object] = (
                        {"next_fire_at_preserved": True}
                        if sup_next_dt is not None and not sup_advanced
                        else {}
                    )
                else:
                    overlap_next_iso = None
                    overlap_preserved_fields = {}
                log.info(
                    "cron-overlap-suppressed",
                    kind="cron_fire",
                    actor=entry.actor,
                    schedule_id=str(entry.schedule_id),
                    worker_id=str(worker_id),
                    blocking_job_id=(
                        str(entry.blocking_job_id) if entry.blocking_job_id is not None else None
                    ),
                    next_fire_at=overlap_next_iso,
                    skipped_slots=entry.skipped_slots,
                    skipped_slots_partial=entry.skipped_slots_partial,
                    **overlap_preserved_fields,
                )
                record_cron_overlap_suppression(entry.actor)
            else:
                log.warning(
                    "max-pending-exceeded",
                    actor=entry.actor,
                    current_count=entry.current_count,
                    max_pending=entry.max_pending,
                    schedule_id=str(entry.schedule_id),
                    worker_id=str(worker_id),
                )
                record_backpressure_error(entry.actor, kind="max_pending")

        # Last, so the gauge settles on what the COMMIT kept, alongside the
        # failure reconcile above: a rollback delivers nothing, an actor
        # with nothing committed this tick keeps its last known depth.
        # Empty when the tick had no fires or suppressions at all -- an
        # idle tick publishes nothing rather than clearing observations it
        # did not make.
        if slots_behind and (is_leader is None or is_leader()):
            update_cron_slots_behind(slots_behind)

    await _emit_on_commit(conn, _emit, schema=schema)
    return len(successes)


async def _actor_failure_totals(conn: asyncpg.Connection, schema: str) -> dict[str, int]:
    """The database's own summed ``consecutive_failures`` per actor, for
    every actor with at least one failing schedule.

    Whole-table, not scoped to the tick's batch: the batch covers only
    DUE schedules, so an actor whose failing schedule was disabled or
    deleted with nothing left due never appears in a batch again, and a
    batch-scoped read would leave its reported level stranded at its last
    value. The reconcile this feeds reads an actor's ABSENCE here as a true
    zero (no failing schedule anywhere), which is what lets a delete or a
    re-enable performed by any process self-correct.
    """
    row: asyncpg.Record | None = await conn.fetchrow(
        f"SELECT COALESCE(jsonb_object_agg(actor, total), '{{}}'::jsonb) AS totals FROM ("
        f"SELECT actor, SUM(consecutive_failures) AS total "
        f'FROM "{schema}".cron_schedules '
        f"WHERE consecutive_failures > 0 "
        f"GROUP BY actor"
        f") per_actor"
    )
    if row is None:
        return {}
    aggregated = loads(str(row["totals"]))
    if not isinstance(aggregated, dict):
        return {}
    return {str(actor): int(total) for actor, total in aggregated.items()}  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]  # Why: the JSON decoder is untyped; the aggregate's shape is fixed by the SELECT above.


async def _skip_already_delivered_overlap_twins(
    conn: asyncpg.Connection,
    schema: str,
    successes: list[_FireSuccess],
    actor_policies: Mapping[str, ActorFirePolicyLike] | None,
) -> tuple[list[_FireSuccess], set[UUID]]:
    """Advance past repeated-range occurrences an earlier tick already
    delivered, when the plan's next fire lands inside a repeated range.

    Under ``allof`` a fire's computed next can land inside the repeated
    range, the fired slot's own twin (a single-match range), or the
    fold-1 pass's first match (a multi-match range, once the fold-0
    pass is spent).  But the twin chain may already have delivered
    those instants: a tick that fires a fold-0 slot pre-schedules the
    next slot's fold-1 occurrence, so by the time the last fold-0 slot
    fires, every fold-1 slot can already hold a queued job, firing
    the schedule into that pass would double-deliver it.  The
    distinguishing fact is a query away and only on this rare shape
    (twice a year per schedule per timezone): the schedule's own jobs
    inside the range tell exactly which instants are already OWNED -
    in flight (pending/scheduled), in progress (running), delivered
    (succeeded), or deliberately suppressed by operator intent
    (cancelled/abandoned; a cancelled fold-1 twin must advance the walk,
    never re-fire) - scoped by the ``cron_schedule_id`` metadata stamp,
    because
    two schedules on one actor are independent (each owes its own
    delivery of every occurrence) and a neighbour's twin chain is not
    this schedule's coverage, and the plan advances past the delivered
    prefix to the first instant nothing holds: the uncovered remainder
    is then delivered by the schedule's own later ticks, each exactly
    once.  The terminal-not-delivered statuses (``failed``, ``crashed``)
    hold nothing - no retry will ever deliver them, so their instant
    stays uncovered and the schedule's own later fire re-delivers it.  ``identity_key`` cannot serve as the scope: it defaults to
    NULL and is a user-facing dedup handle shared with on-demand jobs,
    which are not the schedule's delivery either.

    Singleton-flagged actors are excluded: their delivery is sequential
    by design (nothing is ever pre-scheduled for them), and the singleton
    preflight on each occurrence's own tick already suppresses a fire
    against any active blocker, including one at that instant, while
    leaving the slot retryable, which a permanent skip here would not.
    Overlap-skip schedules stay in the walk: they do not pre-schedule twins
    themselves, but a twin queued while the schedule was still ``allow``
    must not be double-delivered after the policy flips.

    Returns the adjusted plans and the ids of the plans this walk advanced,
    so the policy preflight can tell an advanced next fire from one still
    ahead of a deferred twin and never rewind over a delivered instant.
    """
    adjusted: dict[UUID, _FireSuccess] = {}
    queries: list[tuple[_FireSuccess, datetime]] = []
    for plan in successes:
        policy = (actor_policies or {}).get(plan.actor)
        if policy is not None and policy.singleton:
            continue
        if plan.row["dst_strategy"] != "allof":
            continue
        tz = ZoneInfo(plan.row["timezone"])
        bounds = repeated_range_bounds(plan.next_fire_at.astimezone(tz), tz)
        if bounds is None:
            continue
        range_end_utc = bounds[1].replace(tzinfo=tz).astimezone(UTC)
        queries.append((plan, range_end_utc))
    if not queries:
        return successes, set()

    rows = await conn.fetch(
        f"SELECT a.idx AS idx, j.scheduled_at AS scheduled_at, "
        f"j.metadata->>'cron_occurrence_at' AS cron_occurrence_at "  # Why: schema is a test-fixture identifier validated at the tick's entry; the actors, schedule ids and instants are $-bound arrays.
        f"FROM unnest($1::int[], $2::text[], $3::timestamptz[], $4::timestamptz[], $5::text[]) "
        f"AS a(idx, actor, from_ts, to_ts, schedule_id) "
        f'JOIN "{schema}".jobs j ON j.actor = a.actor '
        f"AND j.metadata->>'cron_schedule_id' = a.schedule_id "
        f"AND j.scheduled_at >= a.from_ts "
        f"AND j.scheduled_at < a.to_ts "
        # Coverage = an existing job owns the instant's delivery: in flight
        # (pending/scheduled), in progress (running), delivered
        # (succeeded), or deliberately suppressed by operator intent
        # (cancelled/abandoned - the cancel paths terminalise exactly the
        # rows a bare pending/scheduled filter matches, so an
        # operator-refused twin drops out of the covered prefix and the
        # schedule would re-fire it).  Counting a claimed twin
        # is safe against over-coverage: a holder that dies with retry
        # budget is re-pended by the reclaim sweep with its delivery
        # obligation intact, and one that dies without it terminalises to
        # 'crashed' below.  The two terminal-not-delivered statuses
        # ('failed', 'crashed') own nothing - no retry will ever deliver
        # them, their scheduled_at stays at the fold instant, and the
        # schedule's own later fire is the only deliverer left - so they
        # must keep the walk off their instants: stalling there is the
        # at-least-once re-fire a genuinely-not-delivered twin is owed.
        f"AND j.status IN ('pending', 'scheduled', 'running', "
        f"'succeeded', 'cancelled', 'abandoned')",
        [idx for idx, _ in enumerate(queries)],
        [plan.actor for plan, _ in queries],
        [plan.next_fire_at for plan, _ in queries],
        [range_end for _, range_end in queries],
        [str(plan.row["id"]) for plan, _ in queries],
    )
    # Instants, not raw datetimes: the row comes back from the database in
    # UTC and the plans' next fires are schedule-timezone-local, and a
    # cross-zone aware equality is not reliable in this runtime,
    # normalize both sides.
    delivered: dict[int, set[datetime]] = {}
    for row in rows:
        # Sequential overlap-skip jobs carry their owed occurrence explicitly:
        # scheduled_at is the actual enqueue instant for an immediate catch-up,
        # not the occurrence it delivered. Legacy jobs have no marker and keep
        # the original scheduled_at-based twin coverage.
        occurrence_at = (
            datetime.fromisoformat(str(row["cron_occurrence_at"]))
            if row["cron_occurrence_at"] is not None
            else row["scheduled_at"]
        )
        delivered.setdefault(row["idx"], set()).add(occurrence_at.astimezone(UTC))
    for idx, (plan, range_end_utc) in enumerate(queries):
        covered = delivered.get(idx, set())
        current = plan.next_fire_at
        while current.astimezone(UTC) < range_end_utc and current.astimezone(UTC) in covered:
            nxt = compute_next_fire_after(
                plan.row["cron_expr"], plan.row["timezone"], current, dst_strategy="allof"
            )[0]
            if nxt.astimezone(UTC) <= current.astimezone(UTC):
                # Monotonicity belt: the computation is pinned to answer
                # strictly after its seed, so this cannot fire, but a
                # regression there must not turn this hop into a loop.
                break
            current = nxt
        if current.astimezone(UTC) != plan.next_fire_at.astimezone(UTC):
            adjusted[plan.schedule_id] = replace(plan, next_fire_at=current)
            log.info(
                "cron dst overlap occurrence already delivered",
                kind="cron_fire",
                actor=plan.actor,
                schedule_id=str(plan.schedule_id),
                advanced_from=plan.next_fire_at.isoformat(),
                advanced_to=current.isoformat(),
            )
    if not adjusted:
        return successes, set()
    return [adjusted.get(plan.schedule_id, plan) for plan in successes], set(adjusted)


async def _plan_fire(
    row: asyncpg.Record,
    server_now: datetime,
    settings: WorkerSettings,
    actor_configs: dict[str, _ActorConfig],
    actor_policies: Mapping[str, ActorFirePolicyLike] | None = None,
    *,
    tick_deadline_at: float,
    walk_budget: _SkipWalkBudget,
) -> _FireSuccess:
    """Plan one due schedule's fire: resolve the fire time (miss handling),
    payload and enqueue args, and the next ``next_fire_at``, all in memory,
    inside the caller's per-schedule span.

    *server_now* is the PG server clock read inside the caller's tick
    transaction (``statement_timestamp()`` of the due read, the same
    instant as the due bound, so a due row is never "in the future" of
    its own seed), the single domain for the catch-up cutoff and the
    beyond-window recompute, matching the server-side due-check that
    selected this row.

    *tick_deadline_at* is the tick's absolute deadline on
    :func:`_loop_clock`'s clock, the instant the leader's whole-tick
    ``asyncio.timeout_at`` expires; the payload factory's grant is clamped
    against what is left of it at plan time (see :func:`_factory_deadline`),
    so time spent before this plan shrinks the grant instead of pushing it
    past the leader's deadline.
    *walk_budget* is the tick's shared skip-count walk slice
    (:class:`_SkipWalkBudget`); a backlog that outlives it counts a
    flagged floor instead of outliving the tick.  When no
    fundable grant remains, the leftover is spent, or below the minimum
    fundable grant, a factory-backed schedule raises
    :class:`_TickBudgetExhaustedError`, the factory is never called, so
    a batch of hung factories cannot sum past the whole-tick deadline;
    the planning loop routes that exception into the suppression bucket
    (a one-cadence retry, no strike: the factory never ran, so there is
    no evidence against the schedule).  Static-payload schedules pay no
    factory wait and plan regardless.

    *actor_policies* supplies the actor's declared fire defaults (singleton,
    the ``max_pending`` literal, priority and tags while the stored columns
    are NULL, and the deadlines) that the shared
    :func:`taskq._fire_policy.build_fire_enqueue_args` stamps onto the planned
    args exactly the way the client enqueue path stamps its own
    (``client/_args.py``); ``None`` stamps none of them.  The ``max_pending``
    stamp is the stored-over-literal RESOLUTION against the actor's
    ``actor_config`` row (the client path passes its capacity-cache-resolved
    value, not the raw literal), so the args carry the same effective cap a
    client enqueue's would.

    Under ``overlap_policy = 'skip'`` a DST ``allof`` fire enqueues only the
    first occurrence and defers the repeated-hour twin to its own due tick,
    mirroring the singleton sequential branch so one schedule never has two
    active jobs from one tick.
    """
    fire_at, dst_strategy, skipped_slots, skipped_slots_partial = _resolve_catch_up_fire(
        row,
        server_now,
        settings,
        tick_deadline_at=tick_deadline_at,
        walk_budget=walk_budget,
    )

    actor: str = row["actor"]
    ac = actor_configs.get(actor)
    if ac is None:
        raise LookupError(f"Actor '{actor}' not found in actor_config")

    policy: ActorFirePolicyLike | None = (
        actor_policies.get(actor) if actor_policies is not None else None
    )

    identity_key_raw: object = row["identity_key"]
    schedule_identity_key: IdentityKey | None = (
        IdentityKey(str(identity_key_raw)) if identity_key_raw is not None else None
    )

    payload_budget = _factory_deadline(
        settings, tick_deadline_at=tick_deadline_at, now=_loop_clock()
    )
    if row["payload_factory"] is not None and payload_budget is None:
        raise _TickBudgetExhaustedError(
            "cron tick budget exhausted before payload factory "
            f"{row['payload_factory']!r} could run",
            skipped_slots=skipped_slots,
            skipped_slots_partial=skipped_slots_partial,
            deferral_reason="tick_budget",
        )
    try:
        payload = await resolve_payload(row, timeout_s=payload_budget)
    except CronFactoryPoolRefusedError as exc:
        # Shared pool saturation or queue-full refusal: this schedule's factory
        # never ran, so defer without a strike rather than marching healthy
        # schedules toward auto-disable on shared residue.
        raise _TickBudgetExhaustedError(
            str(exc),
            skipped_slots=skipped_slots,
            skipped_slots_partial=skipped_slots_partial,
            deferral_reason="factory_pool_refused",
        ) from exc

    # The tick's provenance stamp: the twin-coverage walk scopes delivered
    # instants to the schedule that enqueued them, identity_key cannot serve
    # that scope (it defaults to NULL and is a user-facing dedup handle shared
    # with on-demand jobs). The shared builder adds the actor's singleton flag.
    metadata = {"cron_schedule_id": str(row["id"])}
    if row["overlap_policy"] == "skip":
        # Immediate catch-up jobs get scheduled_at from the INSERT clock, which
        # is not the occurrence they delivered. Persist that occurrence for the
        # twin-coverage walk; existing allow jobs keep their original shape.
        metadata["cron_occurrence_at"] = fire_at.isoformat()
    enqueue_args = [
        build_fire_enqueue_args(
            actor=actor,
            payload=payload,
            config=ac,
            policy=policy,
            # None = immediate: the enqueue SQL stamps the server clock
            # (COALESCE($n, now())) and decides status in the same
            # statement. Passing a Python-clock stamp here would shift
            # the job's scheduled_at by the app↔DB skew, a leader
            # skewed ahead lands every cron fire 'scheduled' and
            # dispatch-ineligible for the skew duration.
            scheduled_at=None,
            metadata=metadata,
            identity_key=schedule_identity_key,
        )
    ]

    next_fires = compute_next_fire_after(
        row["cron_expr"], row["timezone"], fire_at, dst_strategy=dst_strategy
    )
    next_fire = next_fires[0]

    if len(next_fires) > 1 and dst_strategy == "allof":
        if policy is not None and policy.singleton:
            # Why no second args: both occurrences of the repeated hour
            # would sit active at once (the first pending, the second
            # scheduled) and both carry the singleton flag, so
            # jobs_singleton_uniq, the very guarantee the flag turns on,
            # aborts the whole batched INSERT from inside the batch.
            # Singleton semantics are served sequentially instead:
            # next_fire_at lands on the first occurrence, and the repeated
            # hour fires on its own later tick once the first goes
            # terminal.
            log.info(
                "singleton-dst-overlap-second-deferred",
                kind="cron_fire",
                actor=actor,
                schedule_id=str(row["id"]),
                deferred_at=next_fires[1].isoformat(),
            )
        elif row["overlap_policy"] == "skip":
            # overlap='skip' forbids two active jobs from one schedule in one
            # tick, so the repeated-hour twin is delivered by its own later
            # due tick instead of being pre-scheduled beside the first.
            log.info(
                "cron-dst-overlap-second-deferred",
                kind="cron_fire",
                reason="overlap_skip",
                actor=actor,
                schedule_id=str(row["id"]),
                deferred_at=next_fires[1].isoformat(),
            )
        else:
            # The twin's budget must span its lead wait: the enqueue SQL
            # anchors schedule_to_close_interval to the INSERT clock, so a
            # twin due 25h out with a 2h budget would be born already
            # expired and swept to DeadlineExceeded before its own due
            # instant. Extending the interval by the wait from the tick's
            # own server clock re-anchors the budget to the twin's due
            # instant (clock_timestamp() >= server_now inside this
            # transaction); the clamp keeps an overdue catch-up twin's full
            # budget anchored to the INSERT clock instead.
            twin_interval = enqueue_args[0].schedule_to_close_interval
            if twin_interval is not None:
                twin_interval += max(timedelta(0), next_fires[1] - server_now)
            enqueue_args.append(
                # The twin inherits the primary's complete fire contract
                # (retry curve, priority, tags, timeouts, result TTL, singleton
                # flag) from one builder instead of a second hand-written
                # constructor; only its identity, instant, metadata and
                # deadline wait differ. The dict copy keeps the two rows'
                # metadata unaliased.
                replace(
                    enqueue_args[0],
                    id=new_job_id(),
                    scheduled_at=next_fires[1],
                    schedule_to_close_interval=twin_interval,
                    metadata=dict(enqueue_args[0].metadata),
                )
            )
            log.info(
                "cron dst overlap second fire",
                kind="cron_fire",
                actor=actor,
                schedule_id=str(row["id"]),
            )
    # No singleton twin-override here: the computation itself owns the
    # fold handoff.  A fired fold-0 slot whose fold-0 pass is spent
    # makes ``compute_next_fire_after`` answer the fold-1 pass's first
    # match, for a single-match range that is the fired slot's own
    # twin (the sequential delivery the deferral promised), and for a
    # multi-match range it is the pass's first unspent occurrence.  An
    # override on the fired slot's own twin alone would send a minutely
    # singleton to the range's last occurrence and silently lose every
    # fold-1 occurrence in between.

    return _FireSuccess(
        schedule_id=row["id"],
        row=row,
        enqueue_args=enqueue_args,
        next_fire_at=next_fire,
        actor=actor,
        queue=ac.queue,
        prev_consecutive=row["consecutive_failures"] or 0,
        queue_paused=ac.queue_paused,
        skipped_slots=skipped_slots,
        skipped_slots_partial=skipped_slots_partial,
    )
