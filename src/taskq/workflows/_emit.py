"""The emit transaction — per-page child emission for streaming workflow sources.

The shipped fork inserts children only inside the parent's terminal-mark
tx1 (fork-at-finalize): a child's existence is INDEXED to its parent's
death. A STREAMING source must do the opposite — emit children while
ITSELF staying ``running`` — so its pages stream (children claim +
terminal while the source is mid-fetch; the spike measured 236 chain
claims while the source was still streaming).

EMIT TX, one transaction
  1. the children INSERT   (the certified FORK_CHILDREN shape re-bound)
  2. the edge rows         (the certified FORK_EDGES shape re-bound —
                           child→source, fail_closed: a mid-stream source
                           death is the honest fail-closed parent)
  3. the CURSOR CHECKPOINT (the source row's own metadata under the FULL
                           claim fence — no new table, no new column)

Atomicity is the resume invariant: a kill at any statement window —
including after the cursor write but before the commit — rolls the whole
tx back; the reclaim re-pends the source (it never finalized), the
re-claim re-emits exactly the lost page, never a partial one, never a
duplicate one. the FENCE IS the CLAIM: a zombie source (its attempt
superseded) updates nothing in step 3 → :class:`EmitFencedError` → the
children and edges roll back with the tx — a zombie cannot emit.

The five identity carriers determine the active upper bound: 32767 before
their atomic POST widening, BIGINT_MAX (9223372036854775807) when all five
are bigint. A high candidate pays for one all-five catalog statement; an
ordinary low page's catalog cost follows the declared bound — a BOUNDED LOW
page (reserved replay or unreserved admission) runs the five-carrier
capability preflight before any write and refuses a missing, mixed or botched
shape with :class:`WorkflowWorkerCapabilityError`, while an explicit unbounded
(``max_in_flight=None``) low page deliberately pays no catalog read (a high
candidate's authoring-door resolve refuses a missing or mixed shape as
:class:`MapIndexSchemaError` first). A page
whose record crosses the resolved
bound raises :class:`MapIndexExhaustedError` at the emit door; valid
page-mates commit first (the poison record kills itself, never its mates).
Missing, unknown and mixed carrier shapes instead refuse the whole batch as
:class:`MapIndexSchemaError`. The bound is per-map-index, not per-run and
not a fan-in counter bound.

``emit_batch`` accepts ``_window_hook``
(the crash-window fault-injection hook, called after each emit
statement with ``emit:{1|2|3}``); the pins terminate the
backend there (a real server-side kill) and prove zero re-emitted, zero
lost children.

The MAX-IN-FLIGHT bound is DECLARED at the workflow level (the runner
supplies the workflow's declaration; ``None`` = explicit unbounded). Every
whole page passes the same admission lock and derived observation immediately
before its write. Ordinary saturation raises :class:`EmitBackpressure`: it
writes no page and the runner parks the claimed source on the exact marker
with the park instant. Live rows remain the only current-status and capacity
authority — there is no persisted charge, waiter count, cached head, or
cached minimum width to drift.

Wake is a threshold-created durable intent plus an event-driven drain, never
a jobs trigger or a polling loop. Each terminal/park event runs one indexed
exact-marker probe (a park runs one shared observation instead), and only a
marker-positive event that newly fits derives capacity and creates the
durable promotion intent with its accelerator notification. The drain — the
runner's own commit-acknowledged call, the maintenance leader, or the
bounded recovery arms — selects the oldest fitting real waiter and attaches
a durable page-width reservation, so a woken source cannot be barged into
another no-fit re-park. A replay may consume less than its reservation; it
may not exceed it (:class:`EmitReservationExceededError`). Durable rows, not
NOTIFY, are authority.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Protocol, cast
from uuid import UUID

import structlog

from taskq._ids import new_uuid
from taskq._json import loads as _json_loads
from taskq.backend._protocol import JobId
from taskq.connections import _guard_caller_conn  # pyright: ignore[reportPrivateUsage]  # Why: the one in-flight caller-connection registry, shared with the client enqueue surfaces so cross-surface overlap is refused too.
from taskq.constants import wake_channel, wf_emit_capacity_channel
from taskq.obs import get_logger, get_meter, safe_str
from taskq.workflows._fork import FORK_CHUNK
from taskq.workflows._machinery import MachineryTimeoutError, machinery_region, machinery_statement
from taskq.workflows._policy import declared_retry_kind, row_retry_curve
from taskq.workflows._sql_finalize import WF_EMIT_ROTATION_BATCH
from taskq.workflows._types import (
    MAP_INDEX_CEILING,
    EmitChild,
    _jsonb,
    _row_metadata,
    resolve_map_index_domain,
)

if TYPE_CHECKING:
    from datetime import timedelta

    import asyncpg

    from taskq.backend._protocol import ConnLike
    from taskq.workflows._sql import WorkflowSql

    class EmitCapacityDeclaration(Protocol):
        """The compiled-graph face :func:`run_pays_emit_capacity` reads."""

        @property
        def max_in_flight(self) -> int | None: ...

        @property
        def nodes(self) -> Mapping[str, object]: ...


__all__ = [
    "EMIT_CURSOR_KEY",
    "EMIT_MAX_IN_FLIGHT_DEFAULT",
    "NOT_DRAINING_COUNTER",
    "EmitBackpressure",
    "EmitCancelledError",
    "EmitCapacityObservation",
    "EmitFencedError",
    "EmitReservationExceededError",
    "EmitStaleClaimError",
    "EmitWakeResult",
    "MapIndexExhaustedError",
    "PageDivergedError",
    "emit_batch",
    "prime_pool_target",
    "run_pays_emit_capacity",
    "wake_emit_backpressure",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


def run_pays_emit_capacity(compiled: EmitCapacityDeclaration) -> bool:
    """Whether a compiled workflow participates in emit-capacity tracking.

    The predicate is the run's own declaration: a whole-page bound
    (``max_in_flight``) plus a ``chain_source`` node — the only node kind
    that parks on capacity. Anything else is an unbounded run with neither
    a stamp nor an intent row, and pays no feature tax.

    Stated ONCE here because two seats ask the same question: the runner
    (its per-terminal finalize gating) and the worker seam that
    terminalises a cancelled claim out of band (it has the compiled graph,
    not the runner's cached flag). Two spellings would silently split the
    rule.
    """
    if getattr(compiled, "max_in_flight", None) is None:
        return False
    return any(getattr(node, "kind", None) == "chain_source" for node in compiled.nodes.values())


#: Counter for durable non-drainage refusals — single shared declaration
#: imported by the maintenance seat so both seats emit identical
#: ``error_class`` attributes (always ``WORKFLOW_NOT_DRAINING_CLASS``).
NOT_DRAINING_COUNTER = get_meter().create_counter(
    name="taskq.workflows.wf_not_draining",
    unit="{refusal}",
    description="The proven non-drainage refusals (the committed terminal-root "
    "proof behind an exhausted child failure, with an exact parked source "
    "still holding un-emitted work — including the first page when no "
    "cursor has committed).",
)


@dataclass(frozen=True, slots=True)
class EmitCapacityCounters:
    """Live operation-family counters for emit-capacity admission and draining.

    Each operation family is counted once per instance: ``admission_decisions``
    (whole-page admission checks), ``source_body_claims``, ``fitted_grants``,
    ``new_intents``, ``flow_drains`` (per entered drain transaction, including
    chunk transactions that subsequently fail; pool-acquisition or
    transaction-entry failure is not counted), ``global_drains``,
    ``probes``, ``observations``, and ``candidate_reads`` (actual SQL query
    executions: each drain read point runs one aggregate observation plus one
    fitting-candidate query, i.e. 2 per read point)."""

    admission_decisions: int = 0
    source_body_claims: int = 0
    fitted_grants: int = 0
    new_intents: int = 0
    flow_drains: int = 0
    global_drains: int = 0
    probes: int = 0
    observations: int = 0
    candidate_reads: int = 0
    parks: int = 0
    terminals: int = 0
    # Maintenance-interval recovery reads and repairs (tracked separately from
    # normal event/drain lane counters).
    maintenance_probes: int = 0
    maintenance_observations: int = 0
    maintenance_selections: int = 0
    maintenance_repairs: int = 0

    def snapshot(self) -> dict[str, int]:
        from dataclasses import asdict

        return {k: int(v) for k, v in asdict(self).items()}


#: The process census (the tests reset it between lanes; the product never
#: reads it for behavior).
COUNTERS = EmitCapacityCounters()


def bump_emit_census(name: str, by: int = 1) -> None:
    object.__setattr__(COUNTERS, name, getattr(COUNTERS, name) + by)


def reset_counters() -> dict[str, int]:
    """Zero the census and return the pre-reset snapshot (the lane's own
    seam; the product's behavior never reads it)."""
    before = COUNTERS.snapshot()
    for name in before:
        object.__setattr__(COUNTERS, name, 0)
    return before


#: The cursor checkpoint's metadata key on the source row itself (the
#: checkpoint rides the row's jsonb — no new table, no new column, no
#: migration). The value is the caller's cursor document, merged at the
#: top level of the row's metadata under this one key.
EMIT_CURSOR_KEY: Final[str] = "emit_cursor"

#: the bound a workflow gets when it does not declare one. The author opts out
#: loudly (``max_in_flight=None`` on the workflow declaration — the explicit
#: unbounded, never a silent default).
EMIT_MAX_IN_FLIGHT_DEFAULT: Final[int] = 1000

#: The window-hook type: fired after each in-tx statement with the
#: window's name (``emit:1`` children, ``emit:2`` edges, ``emit:3``
#: cursor) and the connection — the statement-window kill pins' seam.
#: (``ConnLike`` spelled as ``Any`` at runtime — the alias is a
#: TYPE_CHECKING-only import; the hook's contract is the statement
#: boundary it fires at, not the connection's type.)
WindowHook = Callable[[str, Any], Awaitable[None]]


class EmitFencedError(RuntimeError):
    """The emit lost its exact claim or the run's durable terminal fence."""


class EmitCancelledError(EmitFencedError):
    """Cancellation won before this page's cursor CAS; rollback is whole-page."""


class EmitStaleClaimError(EmitFencedError):
    """The attempt's claim identity no longer owns the source row."""


#: The active bound comes from all five carriers (32767 all-smallint;
#: BIGINT_MAX all-bigint), never from a widened subset. This is independent of
#: jobs.deps_pending's unchanged smallint child-count bound.


class PageDivergedError(RuntimeError):
    """The emit's children INSERT
    hit the idempotency arbiter — the
    page's rows ALREADY EXIST under the page's ``(flow, emit,
    map_index, step)`` keys — while the source's cursor checkpoint says
    the page never ran. The cursor and the row history have diverged:
    the atomic emit tx can produce this only from a cursor the row
    history outgrew (a hand-rewound checkpoint, a resumed source whose
    body re-pages an already-committed page). the RAW DEATH IT FIXES:
    the raw ``UniqueViolationError`` escaped the tx, the body boundary
    laddered it as transient, and the re-claim re-read the same cursor
    and collided again — the ladder burned to a raw-typed terminal,
    never named. the NAMED DEATH: this error terminalizes the source
    LOUDLY (the deterministic route — re-running cannot fix a diverged
    cursor), and the message carries the remedy: RE-SYNC the CURSOR (the
    checkpoint is the source row's metadata under
    :data:`EMIT_CURSOR_KEY` — point it at the last page the rows prove
    committed). the TX ROLLED BACK: the divergent page wrote NOTHING."""

    def __init__(self, flow_id: JobId, source_id: JobId, detail: str) -> None:
        super().__init__(
            f"the emit's page already exists (the idempotency arbiter "
            f"refused the re-insert): flow {flow_id}, source {source_id} — "
            f"the resume's cursor diverged from the row history. "
            f"THE REMEDY: re-sync the cursor (the source row's metadata "
            f"under '{EMIT_CURSOR_KEY}') to the last page the rows prove "
            f"committed; re-running without the re-sync collides again. "
            f"{detail}"
        )


class MapIndexExhaustedError(RuntimeError):
    """A page carried a record whose non-null identity is invalid.

    The identity must be an exact non-negative ``int`` within the
    schema-derived upper bound (32767 on the all-smallint schema;
    BIGINT_MAX = 2**63-1 = 9223372036854775807 after all five carriers widen;
    a high candidate checks the actual schema once). Bool, float and string
    are refused without coercion: coercing one would format a different
    idempotency key or reach the SQL codec mid-transaction. the BATCH
    SEMANTICS on a TaskQ-owned transaction: a poison record kills ITSELF
    loudly, never ITS MATES — the emit emits the VALID page-mates first
    (their tx commits; the valid work survives), then raises THIS naming the
    offending identity. A caller-owned page (``conn=``) is instead refused
    WHOLE before any write, because the caller owns the commit. An all-poison
    page writes nothing. The deterministic route terminalizes the source with
    the bound on the record."""


EMIT_REFUSAL_STATUS_SQL_TEMPLATE = """\
-- Qualify operators/casts with pg_catalog so caller search_path cannot shadow them.
SELECT j.status, j.metadata, j.cancel_phase, root.status AS root_status
FROM {schema}.jobs AS j
LEFT JOIN {schema}.jobs AS root
  ON root.id OPERATOR(pg_catalog.=)
        (j.metadata OPERATOR(pg_catalog.->>) 'flow_id')::pg_catalog.uuid
WHERE j.id OPERATOR(pg_catalog.=) $1
"""


class EmitBackpressure(Exception):  # noqa: N818  # Why: mandated typed control-signal vocabulary, not an error ladder.
    """Ordinary capacity control: this whole page did not fit.

    No child, edge, or cursor write has occurred when this escapes. Only the
    owning source runner may translate it into the dedicated park law; it is
    deliberately outside ``Snooze``/``RetryAfter`` and the failure ladder.
    ``backpressure_timeout_s`` at the public emit boundary is diagnostic-only
    compatibility input, never a failure deadline for this control.

    ``@app.workflow(name, ..., max_in_flight=N)`` declares the run's
    whole-page materialization bound. ``None`` is explicitly unbounded, and
    the unset default is 1000. Every ``ctx.emit_batch`` call admits its whole
    page against the run's real rows as they stand at the call: the other
    live rows plus their valid page-width reservations, with the running
    source's own row excluded. Every page is checked before the admission
    lock and again under the run's intent and admission lock, so concurrent
    emitters of one run cannot both admit past the bound. A TaskQ-owned page
    makes its first check before opening the write transaction; a ``conn=``
    page makes it on the caller's existing transaction before the savepoint.

    When the page does not fit, the source runner parks the claimed source:
    ``status='scheduled'`` with ``scheduled_at`` holding the park instant,
    which is not a due date (no lease, no worker slot, no heartbeat); the
    physical attempt is refunded so ``max_attempts`` is never consumed; the
    current ledger claim rests ``awaited``, never ``failed``; and an exact
    marker (``metadata.blocking_reason='backpressure'`` plus the typed
    deferral and the version-1 record) carries the page width, bound,
    outstanding count, and deferral and wake counters. The body's
    ``ctx.attempt`` does not move.

    Wake-up combines a threshold-created durable intent with an event-driven
    drain. Each terminal or park event checks the exact marker once, and only
    a marker-positive event whose oldest fitting waiter newly fits creates
    the durable promotion intent, plus its accelerator notification, in the
    same transaction. The drain is the producing route's own post-commit
    call, the maintenance leader's notification, leadership or reconnect
    branches, or the bounded maintenance-interval fallback. It promotes the
    oldest fitting waiter to ``pending`` under the run's advisory lock,
    attaches a durable page-width reservation, and removes the marker
    atomically.

    A reserved replay may present fewer records than its reservation and may
    not present more. The excess raises ``EmitReservationExceededError`` with
    nothing written.

    A parked source under a terminal root is never re-armed; an operator
    cancel terminalizes and fences it. Ordinary body errors still follow
    their declared retry policy. Diverged cursors and poisoned pages are
    deterministic failures instead: ``PageDivergedError`` and
    ``MapIndexExhaustedError`` terminalize on the first attempt without
    spending retry budget. A committed terminal-root failure after a genuine child
    failure exhausted its retry policy, while an exact parked source still
    holds un-emitted work (including the first page when no cursor has
    committed, since an absent key means zero pages committed), fences the
    parked source with the durable ``error_class='WorkflowNotDrainingError'``,
    a string value rather than an importable class.

    The admin surface renders a parked source as scheduled with the
    backpressure marker, shown as ``deferred (backpressure)`` with the park
    time and never a next fire, and never as a failure.
    """

    def __init__(self, *, page_width: int, bound: int, outstanding: int) -> None:
        self.page_width = page_width
        self.bound = bound
        self.outstanding = outstanding
        super().__init__(
            f"emit page width {page_width} plus {outstanding} outstanding rows "
            f"exceeds max_in_flight={bound}; the source parks without spending "
            "a retry until a committed terminal makes the whole page fit"
        )


@dataclass(frozen=True, slots=True)
class EmitWakeResult:
    """One flow-target drain invocation's committed outcome."""

    promoted: int
    intent_completed: bool
    missed: bool = False


class EmitReservationExceededError(Exception):
    """A reserved replay presented a wider page than its reservation granted.

    The excess was never granted: no child, edge, or cursor write has occurred,
    and the reserved source is terminalized through the named deterministic
    grant-violation route. A reserved replay may present fewer records than its
    reservation granted, never more. The source terminalizes on the first
    violation without spending retry budget, its reservation removed in the same
    winning terminal statement. This is not another backpressure park: the
    reservation's grant is spent fencing the source, not waiting on capacity. It
    is never a :class:`PageDivergedError`; the idempotency arbiter did not refuse,
    a width comparison is not an arbiter collision, and it never asks an operator
    to re-sync a cursor.
    """

    def __init__(self, *, flow_id: JobId, source_id: JobId, granted: int, presented: int) -> None:
        self.flow_id = flow_id
        self.source_id = source_id
        self.granted = granted
        self.presented = presented
        super().__init__(
            f"emit replay presented {presented} records past the reserved "
            f"page width {granted}: flow {flow_id}, source {source_id} — the "
            "excess was never granted; nothing was written and the reserved "
            "source is fenced (the deterministic grant-violation route)"
        )


class EmitCapacityCorruptionError(RuntimeError):
    """A bounded run's durable capacity facts are missing or malformed.

    Fail-closed: the observation/intent machinery refuses rather than
    silently treating the run as unbounded (a drifted bound record or a
    missing stamp is corruption, never an ordinary empty result)."""


@dataclass(frozen=True, slots=True)
class EmitCapacityObservation:
    """Derived emit-capacity observation returned by the aggregate query.

    ``charge = live_rows + reservations`` is computed from the returned
    values — never a persisted column. ``min_waiting_width`` is the minimum
    validated parked page width; zero is a valid width, so waiter presence
    is the NULL test, never a truthiness test."""

    live_rows: int
    reservations: int
    min_waiting_width: int | None

    @property
    def charge(self) -> int:
        return self.live_rows + self.reservations

    @property
    def waiter_present(self) -> bool:
        return self.min_waiting_width is not None

    def something_fits(self, bound: int) -> bool:
        """The single admission rule's threshold face:
        ``charge + min_waiting_width <= bound``."""
        return self.waiter_present and self.charge + int(self.min_waiting_width or 0) <= bound


async def observe_emit_capacity(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    source_id: JobId | None = None,
) -> EmitCapacityObservation:
    """Shared derived capacity observation: one hoisted status-leg scan of
    the flow's live non-root rows plus exact parks.

    ``source_id`` is the currently running source's own id for unreserved
    admission (the single authoritative own-row exclusion) and ``None`` for
    terminal, park, and drain observations — the park observation includes
    its own newly written row."""
    row = await conn.fetchrow(wsql.emit_capacity_observation, flow_id, source_id)
    if row is None:  # pragma: no cover - the aggregate always returns one row
        raise EmitCapacityCorruptionError(
            f"the derived capacity observation for flow {flow_id} returned no row"
        )
    live_rows = row["live_rows"]
    reservations = row["reservations"]
    min_waiting_width = row["min_waiting_width"]
    if (
        type(live_rows) is not int
        or type(reservations) is not int
        or live_rows < 0
        or reservations < 0
    ):
        raise EmitCapacityCorruptionError(
            f"the derived capacity observation for flow {flow_id} returned "
            f"non-integer or negative facts ({live_rows!r}, {reservations!r})"
        )
    if min_waiting_width is not None and (
        type(min_waiting_width) is not int or min_waiting_width < 0
    ):
        raise EmitCapacityCorruptionError(
            f"the derived capacity observation for flow {flow_id} returned a "
            f"malformed min_waiting_width ({min_waiting_width!r})"
        )
    return EmitCapacityObservation(
        live_rows=live_rows,
        reservations=reservations,
        min_waiting_width=min_waiting_width,
    )


def _intent_generation(row: asyncpg.Record) -> tuple[int, int, int]:
    """The locked intent row's validated facts (bound, wake, handled). Every
    value must be an exact in-domain integer; malformed facts fail closed."""
    if row is None:  # pyright: ignore[reportUnnecessaryComparison]  # Why: the runtime guard behind the typed door — the caller checked, but the census re-refuses here.
        raise EmitCapacityCorruptionError("the capacity intent row is missing")
    try:
        bound = row["bound"]
        wake = row["wake_generation"]
        handled = row["handled_generation"]
    except (KeyError, IndexError) as exc:
        raise EmitCapacityCorruptionError(
            f"the capacity intent row is missing a generation column: {exc}"
        ) from exc
    for name, value, minimum in (
        ("bound", bound, 1),
        ("wake_generation", wake, 0),
        ("handled_generation", handled, 0),
    ):
        if type(value) is not int or value < minimum:
            raise EmitCapacityCorruptionError(
                f"the capacity intent row's {name} is malformed: {value!r}"
            )
    if wake < handled:
        raise EmitCapacityCorruptionError(
            f"the capacity intent row's generations are contradictory "
            f"(wake {wake} < handled {handled})"
        )
    return int(bound), int(wake), int(handled)


async def ensure_emit_capacity(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    bound: int,
) -> int:
    """Stamp the bounded run's immutable capacity record once (create-time
    stamp or first new-binary bounded claim adoption) and return the
    authoritative stored bound. A record that already exists with a
    different bound fails closed — the bound is immutable, so a mismatch is
    corruption, never an update. The whole-object-set catalog preflight runs
    first (cached per connection scope and schema): a schema lacking any part
    of the ``01.00.42_01`` object set refuses before any write. This is the
    one preflight the park seat's adoption and the marker sweep's repair need,
    so the emit step that follows them in the same transaction does not repeat
    it (see :func:`emit_capacity_event`'s ``_preflight_checked``)."""
    if type(bound) is not int or bound < 1:
        raise ValueError(f"the emit bound must be a positive int; got {bound!r}")
    from taskq.workflows._capability import verify_emit_capacity_objects

    await verify_emit_capacity_objects(conn, wsql.schema)
    row = await wsql.stamp_emit_intent(conn, (flow_id, bound))
    if row is None:
        # Only the PostgreSQL 18 render returns nothing here: its DO NOTHING
        # cannot answer a conflicting stamp, so the stored record is read back.
        # (The PostgreSQL 19 render returns the existing record itself.)
        row = await conn.fetchrow(wsql.emit_intent_bound, flow_id)
    if row is None or row["bound"] is None:
        raise EmitCapacityCorruptionError(
            f"the bounded run {flow_id} has no capacity record after its stamp"
        )
    stored = row["bound"]
    if type(stored) is not int or stored != bound:
        raise EmitCapacityCorruptionError(
            f"the bounded run {flow_id}'s stored bound {stored!r} contradicts "
            f"the compiled declaration's {bound!r} — the bound is immutable, "
            "so this is corruption"
        )
    return int(stored)


async def emit_capacity_event(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    probe: bool,
    missing_ok: bool = False,
    census_family: str = "lane",
    _preflight_checked: bool = False,
) -> bool:
    """Emit-capacity terminal event rule, run in the caller's transaction
    under the canonical root -> intent -> winning-nodes lock order.

    ``probe=True`` (a terminal event) executes the one indexed exact-marker
    existence probe first: a zero-row probe performs no count, no width
    query, no candidate scan, no notification, and no promotion.
    ``probe=False`` is the park event's own shape — the park seat does not
    call THIS function (its phases are split: the park adopts and locks
    the intent BEFORE its write and observes after, see
    :func:`adopt_and_lock_emit_intent` + :func:`emit_capacity_event_locked`);
    this function retains the combined form for the terminal/sweep seats
    and keeps the exact same observation and generation authority.

    Returns the one-bit ``intent_created`` result: True only when this event
    crossed the threshold (a waiter newly fits, no intent was pending) and
    created the durable generation bump with its accelerator notification.

    ``_preflight_checked`` is the caller's assertion that it ran the
    whole-object-set preflight in THIS transaction (the marker sweep's adoption,
    immediately before this call), so a repair preflights once instead of twice.
    """
    if not _preflight_checked:
        from taskq.workflows._capability import verify_emit_capacity_objects

        await verify_emit_capacity_objects(conn, wsql.schema)
    if probe:
        if census_family == "maintenance":
            bump_emit_census("maintenance_probes")
        else:
            bump_emit_census("terminals")
            bump_emit_census("probes")
        if await conn.fetchval(wsql.emit_park_exists, flow_id) is None:
            return False
    intent = await conn.fetchrow(wsql.emit_intent_lock, flow_id)
    if intent is None:
        if missing_ok:
            # The sweep's estate-wide face: a flow with no capacity record
            # is an unbounded run (neither stamp nor intent row, no feature
            # tax) — nothing to observe and nothing to notify.
            return False
        raise EmitCapacityCorruptionError(
            f"the bounded run {flow_id} has no capacity record at its "
            "terminal/park event — the bound stamp is missing (fail-closed)"
        )
    return await emit_capacity_event_locked(
        conn,
        wsql,
        flow_id=flow_id,
        probe=probe,
        census_family=census_family,
        intent=_intent_generation(intent),
    )


async def adopt_and_lock_emit_intent(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    bound: int,
) -> tuple[int, int, int]:
    """Park-seat adopt/lock phase: runs the whole-object-set catalog preflight
    and one-time bound adoption (:func:`ensure_emit_capacity`), then acquires
    ``FOR UPDATE`` on the intent row before the park UPDATE. Returns the
    locked row's validated ``(bound, wake, handled)`` facts for the caller's
    observe/decide phase."""
    await ensure_emit_capacity(conn, wsql, flow_id=flow_id, bound=bound)
    intent = await conn.fetchrow(wsql.emit_intent_lock, flow_id)
    if intent is None:
        raise EmitCapacityCorruptionError(
            f"the bounded run {flow_id} has no capacity record at its park "
            "seat's adopt/lock phase — the bound stamp is missing (fail-closed)"
        )
    return _intent_generation(intent)


async def emit_capacity_event_locked(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    probe: bool,
    census_family: str,
    intent: tuple[int, int, int],
) -> bool:
    """Observe/decide phase against an already-locked intent row: bumps
    counters, runs the shared observation, and decides whether to advance the
    wake generation. The park seat runs this after its park write so the
    observation includes the newly parked row (excluded from live charge)."""
    bound, wake_generation, handled_generation = intent
    if not probe:
        # Park event counts as an admission decision and a park observation.
        bump_emit_census("parks")
        bump_emit_census("admission_decisions")
    if census_family == "maintenance":
        bump_emit_census("maintenance_observations")
    else:
        bump_emit_census("observations")
    observation = await observe_emit_capacity(conn, wsql, flow_id=flow_id)
    if not observation.something_fits(bound):
        return False
    if wake_generation != handled_generation:
        # An intent is already pending: no generation, no notification — the
        # durable fallback makes that suppression safe.
        return False
    created = await conn.fetchval(wsql.emit_intent_generation, flow_id)
    if census_family == "maintenance":
        bump_emit_census("maintenance_repairs")
    else:
        bump_emit_census("new_intents")
    if created is None:
        raise EmitCapacityCorruptionError(
            f"the bounded run {flow_id}'s wake generation refused to advance "
            "at its overflow bound (fail-closed corruption refusal)"
        )
    await conn.execute(
        "SELECT pg_catalog.pg_notify($1, $2)",
        wf_emit_capacity_channel(wsql.schema),
        str(flow_id),
    )
    return True


class _AdmissionLostError(Exception):
    """The locked recheck lost capacity; roll back before typed parking."""


#: Single-round-trip preflight for caller-owned connections. Functions are
#: pg_catalog-qualified so a caller-controlled search_path cannot shadow them.
CALLER_TRANSACTION_PREFLIGHT_SQL: Final[str] = """\
SELECT pg_catalog.current_setting('transaction_isolation') AS isolation,
       pg_catalog.current_setting('transaction_read_only') AS read_only,
       pg_catalog.current_database() AS database,
       system_identifier AS cluster_id
FROM pg_catalog.pg_control_system()
"""

POOL_TARGET_SQL: Final[str] = """\
SELECT pg_catalog.current_database() AS database,
       system_identifier AS cluster_id
FROM pg_catalog.pg_control_system()
"""

type _PoolTarget = tuple[str, int]

#: Bound on the pool checkout that resolves a pool's cluster identity: the
#: caller already holds a connection from the same pool, so an unbounded wait
#: deadlocks the page against its own transaction. Expiry is transient pool
#: saturation, so it reclaims (a machinery ``TimeoutError``) instead of the
#: deterministic ``EmitTransactionError`` (terminal).
POOL_TARGET_ACQUIRE_TIMEOUT_S: Final[float] = 1.0
_POOL_TARGET_MAX_ENTRIES: Final[int] = 128
_POOL_TARGETS: dict[int, tuple[object, _PoolTarget]] = {}


def _refuse_caller_transaction(message: str) -> Exception:
    """Build ``EmitTransactionError`` lazily to avoid import cycles with ``api``."""
    from taskq.workflows.api._runner_errors import EmitTransactionError

    return EmitTransactionError(message)


@asynccontextmanager
async def caller_conn_guard(conn: ConnLike) -> AsyncGenerator[None, None]:
    """Reject overlapping caller-owned emit/cursor calls on the same connection.

    The in-flight registry itself is shared with the transactional-enqueue
    surfaces (``taskq.connections._guard_caller_conn``) so an enqueue and
    an emit racing on one connection are refused the same way as two
    emits; this wrapper keeps the workflow surface's
    ``EmitTransactionError`` contract.
    """
    async with _guard_caller_conn(conn, refuse=_refuse_caller_transaction):
        yield


def _prune_closed_pool_targets() -> None:
    stale: list[int] = []
    for pool_id, (cached_pool, _) in _POOL_TARGETS.items():
        is_closing = getattr(cached_pool, "is_closing", None)
        if callable(is_closing) and bool(is_closing()):
            stale.append(pool_id)
    for pool_id in stale:
        _POOL_TARGETS.pop(pool_id, None)


async def _pool_target(pool: asyncpg.Pool, *, refresh: bool = False) -> _PoolTarget:
    """Return ``(current_database, system_identifier)`` for *pool*, cached per pool.

    The bounded checkout and the identity probe are the machinery's own work:
    expiring either reclaims the attempt (a ``MachineryTimeoutError``) rather
    than spending the retry ladder, with the authoring diagnosis riding the
    marker's cause so the reclaim record still names the likeliest cause (the
    caller holding the pool's own connections across ``conn=``). Every
    contract refusal below stays ``EmitTransactionError``.
    """
    import asyncpg

    _prune_closed_pool_targets()
    pool_id = id(pool)
    if not refresh:
        cached = _POOL_TARGETS.get(pool_id)
        if cached is not None and cached[0] is pool:
            return cached[1]
    try:
        async with machinery_region(
            pool, timeout=POOL_TARGET_ACQUIRE_TIMEOUT_S, operation="pool target verification"
        ) as pooled:
            if not isinstance(pooled, (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy)):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a duck-typed pool must be refused, not admitted, so the runtime shape check is the guard.
                raise _refuse_caller_transaction(
                    "the workflow pool handed out a connection that is not asyncpg's; "
                    "cluster identity cannot be verified, so conn= is refused."
                )
            row = await pooled.fetchrow(POOL_TARGET_SQL)
    except MachineryTimeoutError as marker:
        # The expiry is the machinery's and reclaims; the diagnosis is the
        # author's to act on, so it rides the marker's cause, which is what
        # the reclaim records (taskq.workflows._machinery.recorded_fault).
        # The raw expiry stays chained under the diagnosis.
        diagnosis = TimeoutError(
            "the workflow pool could not verify its target "
            f"(waited {POOL_TARGET_ACQUIRE_TIMEOUT_S:g}s); on a saturated pool the "
            "caller holds the pool's connections itself, so cold-cache conn= cannot "
            "be verified until one frees. Prime it ahead of the transaction, or omit conn=."
        )
        diagnosis.__cause__ = marker.__cause__
        raise marker from diagnosis
    except asyncpg.InsufficientPrivilegeError as exc:
        raise _refuse_caller_transaction(
            "workflow pool cannot read pg_control_system() to verify cluster identity; "
            "grant access or omit conn=."
        ) from exc
    if row is None:
        raise _refuse_caller_transaction("workflow pool returned no database/cluster identity row.")
    database = row["database"]
    cluster_id = row["cluster_id"]
    if database is None or cluster_id is None:
        raise _refuse_caller_transaction(
            "workflow pool returned incomplete database/cluster identity."
        )
    target: _PoolTarget = (str(database), int(cluster_id))
    if len(_POOL_TARGETS) >= _POOL_TARGET_MAX_ENTRIES:
        _POOL_TARGETS.pop(next(iter(_POOL_TARGETS)))
    _POOL_TARGETS[pool_id] = (pool, target)
    return target


async def verify_caller_transaction(conn: ConnLike, pool: asyncpg.Pool) -> None:
    """Verify *conn* is an open, writable, read-committed transaction on *pool*'s DB."""
    import asyncpg

    if not isinstance(conn, (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy)):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against wrappers (e.g. SQLAlchemy) passed behind ConnLike; a duck-typed stand-in cannot answer the pg_catalog preflight truthfully.
        raise _refuse_caller_transaction(
            f"conn= accepts an asyncpg connection or pool connection proxy; got "
            f"{type(conn).__name__}. Unwrap any wrapper (such as SQLAlchemy "
            "AsyncConnection) to its underlying asyncpg connection first."
        )

    try:
        closed = conn.is_closed()
        in_transaction = bool(conn.is_in_transaction())
    except asyncpg.InterfaceError as exc:
        raise _refuse_caller_transaction(
            "conn= was given a released pool connection proxy; reacquire the "
            "connection and open a transaction before emitting."
        ) from exc

    if closed:
        raise _refuse_caller_transaction(
            "conn= is closed; open a connection and transaction before emitting."
        )
    if not in_transaction:
        raise _refuse_caller_transaction(
            "conn= must be inside an explicit caller transaction "
            "(async with conn.transaction(): ...)."
        )

    try:
        row = await conn.fetchrow(CALLER_TRANSACTION_PREFLIGHT_SQL)
    except asyncpg.InsufficientPrivilegeError as exc:
        raise _refuse_caller_transaction(
            "conn= cannot read pg_control_system() to verify cluster identity; "
            "grant access or omit conn=."
        ) from exc

    if row is None:
        raise _refuse_caller_transaction("conn= returned no transaction preflight row.")

    isolation = row["isolation"]
    read_only = row["read_only"]
    database = row["database"]
    cluster_id = row["cluster_id"]

    if isolation != "read committed":
        raise _refuse_caller_transaction(
            f"conn= is in a {isolation} transaction; only read committed is supported."
        )
    if read_only != "off":
        raise _refuse_caller_transaction(
            "conn= is in a read-only transaction; emitting requires a writable transaction."
        )
    if database is None or cluster_id is None:
        raise _refuse_caller_transaction("conn= returned incomplete database/cluster identity.")

    caller_target: _PoolTarget = (str(database), int(cluster_id))
    pool_target = await _pool_target(pool)
    if caller_target != pool_target:
        # Refresh once in case the pool reconnected to a different target/cluster.
        pool_target = await _pool_target(pool, refresh=True)
    if caller_target != pool_target:
        pool_db, pool_cluster = pool_target
        if caller_target[0] != pool_db:
            raise _refuse_caller_transaction(
                f"conn= is connected to database {caller_target[0]!r}, "
                f"but this workflow's pool targets {pool_db!r}."
            )
        raise _refuse_caller_transaction(
            f"conn= is connected to database {caller_target[0]!r} on PostgreSQL "
            f"cluster {caller_target[1]}, but this workflow's pool targets cluster {pool_cluster}."
        )


async def prime_pool_target(pool: asyncpg.Pool) -> None:
    """Warm *pool*'s cached cluster identity ahead of a streaming source body.

    A caller-owned page performs zero pool acquires, so the pool's target must
    already be cached when the body opens its transaction. This runs on the
    runner's own time and is strictly best-effort — a restricted
    ``pg_control_system()`` role, a saturated pool, or a closing pool
    (``InterfaceError``, which is neither a ``PostgresError`` nor an
    ``OSError``) must never become a body-entry failure.
    """
    import asyncpg

    from taskq.workflows.api._runner_errors import EmitTransactionError

    try:
        await _pool_target(pool)
    except asyncio.CancelledError:
        raise
    except EmitTransactionError as exc:
        logger.debug("wf.emit.pool_target_unprimed", reason=str(exc))
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
        logger.warning("wf.emit.pool_target_prime_failed", error=str(exc))


def _metadata_document(raw: object) -> dict[str, object]:
    decoded: object = _json_loads(raw) if isinstance(raw, str) else raw
    if not isinstance(decoded, dict):
        raise ValueError("a live emit-backpressure row must have object metadata")
    return cast("dict[str, object]", decoded)


#: The source row's whole metadata document — the reservation stamp and the
#: cursor checkpoint both live at its top level. ``{schema}`` is the validated
#: identifier from :class:`WorkflowSql`; the id is bound.
_EMIT_SOURCE_METADATA_SQL: Final[str] = (
    "SELECT metadata FROM {schema}.jobs WHERE id OPERATOR(pg_catalog.=) $1"
)


async def _read_source_metadata(reader: ConnLike, wsql: WorkflowSql, source_id: JobId) -> object:
    """The claimed source row's metadata, read wherever the page will write."""
    return await reader.fetchval(
        _EMIT_SOURCE_METADATA_SQL.replace("{schema}", wsql.schema), source_id
    )


@asynccontextmanager
async def _page_reader(
    pool: asyncpg.Pool, conn: ConnLike | None, *, acquire_timeout: float | None = None
) -> AsyncGenerator[ConnLike, None]:
    """The page's read seat BEFORE its writes: a short pool checkout bounded by
    *acquire_timeout*, or the caller's own connection (a caller-owned page
    performs zero acquisitions)."""
    if conn is not None:
        yield conn
        return
    async with machinery_region(
        pool, timeout=acquire_timeout, operation="emit page read"
    ) as reader:
        yield reader


@asynccontextmanager
async def _emit_scope(
    pool: asyncpg.Pool, conn: ConnLike | None, *, acquire_timeout: float | None = None
) -> AsyncGenerator[ConnLike, None]:
    """Run the page write in a pool transaction, or a savepoint on the caller's *conn*."""
    if conn is not None:
        import asyncpg

        async with AsyncExitStack() as stack:
            try:
                await stack.enter_async_context(conn.transaction())
            except asyncpg.InterfaceError as exc:
                raise _refuse_caller_transaction(
                    f"conn= could not open a savepoint inside the caller transaction ({exc}); "
                    "open the transaction with `async with conn.transaction(): ...`."
                ) from exc
            yield conn
        return
    async with (
        machinery_region(pool, timeout=acquire_timeout, operation="emit page write") as pooled,
        pooled.transaction(),
    ):
        yield pooled


async def _reserved_width(metadata: object) -> int | None:
    """Return the claimed source row's validated page-width reservation, or
    None when the row carries no reservation key. Malformed facts fail
    closed — a reservation is exactly the two-key object
    ``{"version":1,"width":W}`` with a validated positive-or-zero integer
    width; None, bool, float, negative, a different version, and unknown
    keys never coerce."""
    document = _metadata_document(metadata)
    if "wf_emit_reservation" not in document:
        return None
    raw_reservation = document["wf_emit_reservation"]
    if not isinstance(raw_reservation, dict):
        raise EmitCapacityCorruptionError("metadata.wf_emit_reservation must be an object")
    reservation = cast("dict[str, object]", raw_reservation)
    if set(reservation) != {"version", "width"}:
        raise EmitCapacityCorruptionError(
            "metadata.wf_emit_reservation must carry exactly version and width"
        )
    if type(reservation["version"]) is not int or reservation["version"] != 1:
        raise EmitCapacityCorruptionError("unsupported wf_emit_reservation version")
    width = reservation["width"]
    if type(width) is not int or width < 0:
        raise EmitCapacityCorruptionError(
            f"wf_emit_reservation.width must be an integer >= 0; got {width!r}"
        )
    return width


async def _check_bounded_capacity(
    reader: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    source_id: JobId,
    max_in_flight: int,
    page_width: int,
) -> int:
    """Validate the stored bound and verify ``charge + page_width <= bound``.

    Passes *source_id* so the source row and its own reservation width are excluded.
    """
    bound_row = await reader.fetchrow(wsql.emit_intent_bound, flow_id)
    stored_bound = max_in_flight if bound_row is None else bound_row["bound"]
    if type(stored_bound) is not int or stored_bound < 1 or stored_bound != max_in_flight:
        raise EmitCapacityCorruptionError(
            f"the bounded run {flow_id}'s stored bound {stored_bound!r} "
            f"contradicts the compiled declaration's {max_in_flight!r} "
            "— the bound is immutable, so this is corruption"
        )
    observation = await observe_emit_capacity(reader, wsql, flow_id=flow_id, source_id=source_id)
    if observation.charge + page_width > stored_bound:
        raise EmitBackpressure(
            page_width=page_width, bound=stored_bound, outstanding=observation.charge
        )
    return observation.charge


async def _precheck_bounded_capacity(
    reader: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    source_id: JobId,
    max_in_flight: int,
    page_width: int,
) -> int:
    """Run capability preflight and read-only capacity check before taking the admission lock."""
    from taskq.workflows._capability import verify_emit_capacity_objects

    await verify_emit_capacity_objects(reader, wsql.schema)
    return await _check_bounded_capacity(
        reader,
        wsql,
        flow_id=flow_id,
        source_id=source_id,
        max_in_flight=max_in_flight,
        page_width=page_width,
    )


async def _emit_tx(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    source_id: JobId,
    worker_id: JobId,
    attempt: int,
    claim_epoch: int | None,
    children: Sequence[EmitChild],
    cursor: dict[str, object],
    child_ids: list[JobId],
    max_attempts: int,
    retry_kind: str,
    _window_hook: WindowHook | None,
    run_priority: int | None = None,
    caller_owned: bool = False,
    claim_lease: timedelta | None = None,
) -> None:
    """The emit tx's body (the caller owns the transaction): the children
    INSERT, the edge rows, the cursor checkpoint — the certified fork
    shapes re-bound, chunked parallel arrays, ids minted app-side.

    ``caller_owned`` selects the checkpoint statement: the plain fence when
    the emit owns its transaction, and the lease-refreshing one when the
    transaction belongs to the caller (see
    :data:`taskq.workflows._sql_finalize.EMIT_CURSOR_CALLER_TX_SQL`).

    The children INSERT is the page's
    only unique-violation surface (the
    idempotency arbiter — the composite ``(scope, key)`` index). The raw
    ``UniqueViolationError`` used to escape whole: the body boundary
    laddered it transient, the re-claim re-read the same cursor and
    collided again — the ladder burned to a raw-typed death. Here the
    arbiter's refusal is :class:`PageDivergedError` — the named, loud
    death carrying the remedy (re-sync the cursor) — and the tx rolls
    back WHOLE (the divergent page wrote nothing).

    The five-carrier capability preflight is the CALLER's, on the bounded
    paths only: the reserved replay calls ``verify_emit_capacity_objects``
    on its transaction connection, the unreserved admission runs it inside
    ``ensure_emit_capacity``, and the explicit unbounded
    (``max_in_flight=None``) path deliberately enters with no catalog
    read."""
    # Function-local, never module level (the module's own TYPE_CHECKING
    # import law — the runtime name is needed only at the except).
    import asyncpg

    retry_kind = declared_retry_kind(retry_kind, what="emit retry_kind")
    for start in range(0, len(children), FORK_CHUNK):
        chunk = children[start : start + FORK_CHUNK]
        ids = child_ids[start : start + FORK_CHUNK]
        try:
            await conn.execute(
                wsql.emit_children,
                ids,
                [c.actor for c in chunk],
                [c.queue for c in chunk],
                [_jsonb(c.payload) for c in chunk],
                [c.max_attempts or max_attempts for c in chunk],
                [c.retry_kind or retry_kind for c in chunk],
                [source_id] * len(chunk),
                [c.map_index for c in chunk],
                [c.step_key for c in chunk],
                [c.trace_id for c in chunk],
                [
                    _jsonb(
                        _row_metadata(
                            flow_id,
                            rate_limits=c.rate_limits,
                            reservations=c.reservations,
                            retry=c.retry,
                        )
                    )
                    for c in chunk
                ],
                # The scope is the fork's own (one scope per flow) — the
                # uniqueness pair is (scope, key), the key carries the
                # emit scope + the per-record index.
                [f"workflow:{flow_id}"] * len(chunk),
                [f"wf:{flow_id}:emit:{c.map_index}:{c.step_key}" for c in chunk],
                # one cohort per run (the flow_id), the fork's own law at the
                # page inserts.
                [str(flow_id)] * len(chunk),
                [run_priority if run_priority is not None else (c.priority or 0) for c in chunk],
                [c.start_to_close for c in chunk],
                *[[row_retry_curve(c.retry_policy)[column] for c in chunk] for column in range(4)],
            )
        except asyncpg.UniqueViolationError as exc:
            raise PageDivergedError(
                flow_id,
                source_id,
                f"the colliding chunk carried map_indexes "
                f"{[c.map_index for c in chunk]} (step keys "
                f"{sorted({c.step_key for c in chunk})}); the tx rolled "
                "back whole — nothing was written",
            ) from exc
        except (asyncpg.UndefinedFunctionError, asyncpg.InvalidTextRepresentationError) as exc:
            # Invoker-rights notify trigger runs under the caller's search_path;
            # classify shadowed built-in failures deterministically on caller-owned emits.
            if not caller_owned:
                raise
            raise _refuse_caller_transaction(
                f"caller-owned INSERT triggered a search_path error ({exc}); "
                "ensure pg_catalog built-ins are unshadowed on the caller's search_path."
            ) from exc
        if _window_hook is not None:
            await _window_hook("emit:1", conn)
        await conn.execute(
            wsql.emit_edges,
            ids,
            [source_id] * len(chunk),
            [flow_id] * len(chunk),
            # fail_closed: the edges reconcile emit debt (the fork's
            # own edges' role), and a mid-stream source death is the
            # honest fail-closed parent.
            ["fail_closed"] * len(chunk),
        )
        if _window_hook is not None:
            await _window_hook("emit:2", conn)

    # the cursor checkpoint — under the full claim fence. The metadata merge is
    # a top-level concat under one key: the caller's cursor document is never
    # diffed field-by-field, and the row's other metadata (flow_id, the hold
    # stamps) survives.
    if caller_owned:
        if claim_lease is None:  # pragma: no cover - the door refuses this before any write
            raise ValueError(
                "a caller-owned emit needs the claim lease its cursor "
                "checkpoint re-stamps; it was not wired through the context"
            )
        fenced = await conn.fetchval(
            wsql.emit_cursor_caller_tx,
            source_id,
            _jsonb({EMIT_CURSOR_KEY: cursor}),
            worker_id,
            attempt,
            claim_epoch,
            claim_lease,
        )
    else:
        fenced = await conn.fetchval(
            wsql.emit_cursor,
            source_id,
            _jsonb({EMIT_CURSOR_KEY: cursor}),
            worker_id,
            attempt,
            claim_epoch,
        )
    if _window_hook is not None:
        await _window_hook("emit:3", conn)
    if fenced is None:
        # Read the durable discriminator only after the atomic fence refused;
        # the reader performs no writes and cannot turn stale into cancelled.
        from taskq.workflows.api._sql_runner import render_sql

        observed = await conn.fetchrow(
            render_sql(EMIT_REFUSAL_STATUS_SQL_TEMPLATE, wsql.schema),
            source_id,
        )
        terminal = {"succeeded", "failed", "cancelled", "crashed", "abandoned"}
        raw_metadata: object = observed["metadata"] if observed is not None else {}
        metadata = _json_loads(raw_metadata) if isinstance(raw_metadata, str) else raw_metadata
        cancelled = observed is not None and (
            observed["root_status"] in terminal
            or observed["cancel_phase"] != 0
            or (isinstance(metadata, dict) and "cancel_phase" in metadata)
        )
        if cancelled:
            raise EmitCancelledError(
                f"workflow cancellation fenced source {source_id}'s page; "
                "the children, edges and cursor rolled back atomically"
            )
        raise EmitStaleClaimError(
            f"the emit's cursor checkpoint lost this exact source claim "
            f"({source_id}, worker, attempt, claim_epoch); rollback wrote nothing"
        )


def _poison_detail(poison: Sequence[EmitChild], bound: int) -> str:
    """Name each invalid-identity class once (the direct values, never
    dataclass/payload equality)."""
    bad_types = [c.map_index for c in poison if type(c.map_index) is not int]
    negative = [c.map_index for c in poison if type(c.map_index) is int and c.map_index < 0]
    over = [c.map_index for c in poison if type(c.map_index) is int and c.map_index > bound]
    parts: list[str] = []
    if bad_types:
        parts.append(
            f"non-integer identities {bad_types!r} (the door requires an "
            "exact int; bool, float and string are refused, never coerced)"
        )
    if negative:
        parts.append(f"negative identities {negative!r}")
    if over:
        parts.append(f"identities past the supported upper bound ({bound}) {over!r}")
    return "; ".join(parts)


def _raise_poison(flow_id: JobId, source_id: JobId, poison: list[EmitChild], *, bound: int) -> None:
    """Name the page's poison records and raise (the ceiling's loud
    terminal — after the valid page-mates' tx committed, so the valid
    work survives on the record; the batch semantics, the error's
    docstring)."""
    raise MapIndexExhaustedError(
        f"the page carries invalid map_index identity: flow {flow_id}, "
        f"source {source_id}, the offending records' step keys "
        f"{sorted({c.step_key for c in poison})}, "
        f"{_poison_detail(poison, bound)} — the VALID page-mates COMMITTED "
        "above (a poison record kills itself loudly, never its mates); the "
        f"page's effective identity upper bound is {bound} (a high candidate "
        "resolves it from the five live carriers). On an all-smallint schema "
        "an explicit retry is valid only after the operator-gated POST; above "
        "BIGINT_MAX the exhaustion remains deterministic"
    )


async def emit_batch(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    source_id: JobId,
    worker_id: JobId,
    attempt: int,
    claim_epoch: int | None,
    children: Sequence[EmitChild],
    cursor: dict[str, object],
    max_attempts: int = 3,
    retry_kind: str = "transient",
    max_in_flight: int | None = None,
    backpressure_timeout_s: float = 30.0,
    _window_hook: WindowHook | None = None,
    run_priority: int | None = None,
    conn: ConnLike | None = None,
    claim_lease: timedelta | None = None,
    acquire_timeout: float | None = None,
) -> tuple[JobId, ...]:
    """Emit one page of chain starts: the children + the edges + the
    cursor checkpoint, one transaction, while the source stays
    ``running``.

    The REFUTED-CLAIM DISCIPLINE is enforced at the door: every child
    carries its ``map_index`` (the discriminator the fork's idempotency
    key and the ledger's arbiter both ride — a ``None`` is refused before
    any row exists) and its ``trace_id`` (the per-record lineage).

    The idempotency keys are PARENT-SCOPED at the emit scope —
    ``wf:{flow}:emit:{map_index}:{step_key}`` — distinct from the
    fork-at-finalize keys (``wf:{flow}:{parent_step}:{step}:{idx}``): a
    source that also forks at its finalize can never key-collide with its
    own emitted chains.

    *max_in_flight* is the workflow's declared whole-page bound (``None`` is
    explicit unbounded). Saturation raises :class:`EmitBackpressure` before
    any write; the source runner then releases its physical claim and parks
    on the exact marker with the park instant. The locked second gate remains
    the actual bound defense against concurrent emitters. The legacy timeout
    argument is retained only as diagnostic-age input and never turns healthy
    capacity into failure.

    A reserved replay (the row was promoted with a page-width reservation)
    must fit both its grant and the shared bound: a smaller or equal page
    commits and converts the reservation; a wider page raises
    :class:`EmitReservationExceededError` — the excess was never granted.
    Both bounded paths — the reserved replay and the unreserved admission —
    run the five-carrier capability preflight before any write; the explicit
    unbounded (``max_in_flight=None``) path deliberately pays no catalog read
    for a low page.

    Returns the minted child ids (uuid7 via the seam). Raises
    :class:`EmitFencedError` when the claim was superseded (nothing
    written). Raises :class:`EmitBackpressure` when the whole page cannot fit
    (nothing written and no elapsed-time failure). Raises
    :class:`EmitReservationExceededError` when a reserved replay presented a
    wider page than its reservation (nothing written). Raises
    :class:`PageDivergedError` when the page's rows already exist (the
    cursor diverged from the row history — the tx rolled back, nothing
    written). Raises :class:`MapIndexExhaustedError` when a record's
    ``map_index`` is invalid or past the schema-resolved upper bound. A
    TaskQ-owned transaction commits the valid page-mates first; a caller-owned
    page is refused whole before any write.
    Raises :class:`taskq.workflows._types.MapIndexSchemaError` before writing
    anything when a high candidate meets a missing, mixed or unsupported
    carrier shape. Raises :class:`WorkflowWorkerCapabilityError` before any
    write on a bounded LOW page — reserved replay or unreserved admission —
    against a missing, mixed or botched carrier shape (a high candidate's
    authoring-door resolve refuses a missing or mixed shape as
    :class:`MapIndexSchemaError` first).

    When *conn* is provided, the page joins the caller's open transaction inside a
    savepoint so application writes, emitted children/edges, and the cursor
    checkpoint commit or roll back atomically. *conn* is verified by
    :func:`verify_caller_transaction` (raising :class:`EmitTransactionError` on
    mismatch), guarded against overlapping calls by :func:`caller_conn_guard`,
    refuses poison pages whole before any write, and refreshes *claim_lease* on
    the cursor checkpoint.
    """

    async def _run_page() -> tuple[JobId, ...]:
        return await _emit_page(
            pool,
            wsql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            children=children,
            cursor=cursor,
            max_attempts=max_attempts,
            retry_kind=retry_kind,
            max_in_flight=max_in_flight,
            backpressure_timeout_s=backpressure_timeout_s,
            _window_hook=_window_hook,
            run_priority=run_priority,
            conn=conn,
            claim_lease=claim_lease,
            acquire_timeout=acquire_timeout,
        )

    if conn is None:
        return await _run_page()
    # The caller-owned door's outermost leg: one unit of work per connection.
    # Every statement below is machinery, including the savepoint's control
    # statements. The page builds no author models and invokes no author
    # callables, so the whole pure operation can carry one marker.
    async with caller_conn_guard(conn):
        return await machinery_statement(_run_page(), operation="caller-owned emit page")


async def _emit_page(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    source_id: JobId,
    worker_id: JobId,
    attempt: int,
    claim_epoch: int | None,
    children: Sequence[EmitChild],
    cursor: dict[str, object],
    max_attempts: int = 3,
    retry_kind: str = "transient",
    max_in_flight: int | None = None,
    backpressure_timeout_s: float = 30.0,
    _window_hook: WindowHook | None = None,
    run_priority: int | None = None,
    conn: ConnLike | None = None,
    claim_lease: timedelta | None = None,
    acquire_timeout: float | None = None,
) -> tuple[JobId, ...]:
    """The page sequence behind :func:`emit_batch`; the door above owns the
    caller-connection guard that spans every leg here."""
    retry_kind = declared_retry_kind(retry_kind, what="emit retry_kind")
    for child in children:
        if child.map_index is None:  # pyright: ignore[reportUnnecessaryComparison]  # Why: the runtime guard behind the typed door — EmitChild.map_index's int type is the declaration; a hand-built child carrying None must be refused here (the refuted-claim discipline), never trusted to the checker.
            raise ValueError(
                f"emit child {child.step_key!r} has map_index=None — the "
                "emit stamps map_index per record (the discriminator the "
                "fork's idempotency key and the ledger's arbiter both "
                "ride); without it every record's children collide onto "
                "one row (the measured 198 UniqueViolations)"
            )
        if not child.trace_id:
            raise ValueError(
                f"emit child {child.step_key!r} (map_index="
                f"{child.map_index}) has no trace_id — the emit stamps "
                "the per-record trace (the one-query lineage)"
            )

    # The identity is an exact, non-negative int. A high candidate probes the
    # ACTUAL five-carrier schema once (not once per row, and never for an
    # ordinary in-range page). All-smallint preserves the poison/mate rule;
    # all-bigint activates immediately, with no restart or cached permission.
    # Missing, unknown or mixed carriers refuse the whole batch before writing.
    # The partition compares direct values — never dataclass/payload equality.
    if conn is not None:
        # THE CALLER-OWNED DOOR's first leg: prove the connection before it
        # answers a single statement (the schema probe below included).
        await verify_caller_transaction(conn, pool)
        if claim_lease is None:
            raise _refuse_caller_transaction(
                "ctx.emit_batch(conn=...) re-stamps the source's claim lease on "
                "the caller-owned cursor checkpoint, but no claim lease reached "
                "this context. A caller-owned emit runs under a fleet worker, "
                "or under an explicit FlowRunner(..., lock_lease=...) — the "
                "in-process workflows.run() helper is a dev driver and supplies "
                "no claim lease. Nothing was attempted."
            )

    needs_schema_probe = any(
        type(c.map_index) is int and c.map_index > MAP_INDEX_CEILING for c in children
    )
    bound = MAP_INDEX_CEILING
    if needs_schema_probe:
        if conn is not None:
            bound = await resolve_map_index_domain(conn, wsql.schema)
        else:
            async with machinery_region(
                pool, timeout=acquire_timeout, operation="emit map-index probe"
            ) as probe_conn:
                bound = await resolve_map_index_domain(probe_conn, wsql.schema)

    valid: list[EmitChild] = []
    poison: list[EmitChild] = []
    for child in children:
        value = child.map_index
        if type(value) is not int or value < 0 or value > bound:
            poison.append(child)
        else:
            valid.append(child)
    if not valid and poison:
        raise MapIndexExhaustedError(
            f"the emit's page carries invalid map_index identity: flow "
            f"{flow_id}, source {source_id}, the offending records' step keys "
            f"{sorted({c.step_key for c in poison})}, "
            f"{_poison_detail(poison, bound)} — nothing was written (the "
            f"record's identity cannot ride the ledger's arbiter; the page's "
            f"effective identity upper bound is {bound})"
        )

    child_ids = [JobId(new_uuid()) for _ in valid]
    # Compatibility only: wait age belongs to observability, not a provider or
    # source retry deadline. Deliberately no clock/poll loop survives here.
    _ = backpressure_timeout_s

    if conn is not None and poison:
        # THE CALLER-OWNED DOOR, second leg: the poison page is refused WHOLE
        # (the caller owns the commit, so there are no "valid mates that
        # already committed").
        raise MapIndexExhaustedError(
            f"the emit's page carries invalid map_index identity: flow "
            f"{flow_id}, source {source_id}, the offending records' step keys "
            f"{sorted({c.step_key for c in poison})}, "
            f"{_poison_detail(poison, bound)} — the WHOLE page was refused "
            "before any write (the caller owns the commit: emitting the "
            "valid page-mates would land a partial page under a cursor "
            f"checkpoint that never covered it). The page's effective "
            f"identity upper bound is {bound}"
        )

    caller_owned = conn is not None

    if max_in_flight is not None:
        # an admission that can never succeed is refused at the door.
        if len(valid) > max_in_flight:
            raise ValueError(
                f"the emit's page ({len(valid)} children) can never fit "
                f"under the declared max_in_flight={max_in_flight} — the "
                "admission is impossible (shrink the page or raise the "
                "bound; the loud config refusal, never a silent starve)"
            )

        # Reserved replay: a smaller or equal page is charge-neutral or freeing
        # while the grant survives the locked re-read; a wider page was never
        # granted. Once converted by an earlier page, ordinary admission applies.
        async with _page_reader(pool, conn, acquire_timeout=acquire_timeout) as reader:
            source_metadata = await _read_source_metadata(reader, wsql, source_id)
        granted = await _reserved_width(source_metadata)
        if granted is not None:
            if len(valid) > granted:
                raise EmitReservationExceededError(
                    flow_id=flow_id,
                    source_id=source_id,
                    granted=granted,
                    presented=len(valid),
                )
            async with _page_reader(pool, conn, acquire_timeout=acquire_timeout) as reader:
                await _precheck_bounded_capacity(
                    reader,
                    wsql,
                    flow_id=flow_id,
                    source_id=source_id,
                    max_in_flight=max_in_flight,
                    page_width=len(valid),
                )
            async with _emit_scope(pool, conn, acquire_timeout=acquire_timeout) as page_conn:
                from taskq.workflows._capability import verify_emit_capacity_objects

                await page_conn.execute(wsql.emit_admission_lock, str(flow_id))
                await verify_emit_capacity_objects(page_conn, wsql.schema)
                # Re-read reservation under the admission lock in case another page consumed it.
                locked_metadata = await _read_source_metadata(page_conn, wsql, source_id)
                locked_grant = await _reserved_width(locked_metadata)
                if locked_grant is not None and len(valid) > locked_grant:
                    raise EmitReservationExceededError(
                        flow_id=flow_id,
                        source_id=source_id,
                        granted=locked_grant,
                        presented=len(valid),
                    )
                # Enforce the flow's declared capacity bound under the admission lock.
                await _check_bounded_capacity(
                    page_conn,
                    wsql,
                    flow_id=flow_id,
                    source_id=source_id,
                    max_in_flight=max_in_flight,
                    page_width=len(valid),
                )
                await _emit_tx(
                    page_conn,
                    wsql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker_id,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    children=valid,
                    cursor=cursor,
                    child_ids=child_ids,
                    max_attempts=max_attempts,
                    retry_kind=retry_kind,
                    _window_hook=_window_hook,
                    run_priority=run_priority,
                    caller_owned=caller_owned,
                    claim_lease=claim_lease,
                )
            bump_emit_census("admission_decisions")
            if poison:
                _raise_poison(flow_id, source_id, poison, bound=bound)
            return tuple(child_ids)

        # The single authoritative unreserved admission: `$2 = source_id` plus
        # `charge + W <= bound` over the shared derived observation. There is
        # no own-row subtraction and no second comparison.
        async with _page_reader(pool, conn, acquire_timeout=acquire_timeout) as reader:
            inside_charge = await _precheck_bounded_capacity(
                reader,
                wsql,
                flow_id=flow_id,
                source_id=source_id,
                max_in_flight=max_in_flight,
                page_width=len(valid),
            )
        try:
            async with _emit_scope(pool, conn, acquire_timeout=acquire_timeout) as page_conn:
                await page_conn.execute(wsql.emit_admission_lock, str(flow_id))
                # The bounded run's one-time adoption: existing active runs
                # get their immutable bound record stamped at the first
                # new-binary bounded claim (a no-op probe once stamped).
                # The stored bound is the admission authority: ensure_emit_capacity
                # reads the stored bound back and fails closed on mismatch with the
                # compiled declaration so deploy skew never widens a live run's bound.
                stored_bound = await ensure_emit_capacity(
                    page_conn, wsql, flow_id=flow_id, bound=max_in_flight
                )
                inside = await observe_emit_capacity(
                    page_conn, wsql, flow_id=flow_id, source_id=source_id
                )
                inside_charge = inside.charge
                if inside_charge + len(valid) > stored_bound:
                    raise _AdmissionLostError
                await _emit_tx(
                    page_conn,
                    wsql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker_id,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    children=valid,
                    cursor=cursor,
                    child_ids=child_ids,
                    max_attempts=max_attempts,
                    retry_kind=retry_kind,
                    _window_hook=_window_hook,
                    run_priority=run_priority,
                    caller_owned=caller_owned,
                    claim_lease=claim_lease,
                )
            bump_emit_census("admission_decisions")
            if poison:
                _raise_poison(flow_id, source_id, poison, bound=bound)
            return tuple(child_ids)
        except _AdmissionLostError:
            raise EmitBackpressure(
                page_width=len(valid), bound=max_in_flight, outstanding=inside_charge
            ) from None

    async with _emit_scope(pool, conn, acquire_timeout=acquire_timeout) as page_conn:
        if caller_owned:
            await page_conn.execute(wsql.emit_admission_lock, str(flow_id))
        await _emit_tx(
            page_conn,
            wsql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            children=valid,
            cursor=cursor,
            child_ids=child_ids,
            max_attempts=max_attempts,
            retry_kind=retry_kind,
            _window_hook=_window_hook,
            run_priority=run_priority,
            caller_owned=caller_owned,
            claim_lease=claim_lease,
        )
    # the poison's loud death is outside the tx (the valid work committed).
    if poison:
        _raise_poison(flow_id, source_id, poison, bound=bound)
    return tuple(child_ids)


#: Per-transaction ceiling on winning source CAS promotions and queue
#: notifications in a single flow-targeted drain transaction.
FLOW_DRAIN_MAX_WINS: Final[int] = 200


async def wake_emit_backpressure(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    acquire_timeout: float | None = None,
) -> EmitWakeResult:
    """Commit-acknowledged, run-targeted drain of a flow's parked waiters.

    Canonical lock order per transaction: the run's intent/admission advisory
    lock, the live root row (``step_key='__flow__'``) ``FOR UPDATE``, the
    durable intent row, then the winning-nodes CAS. The root lock serializes
    the drain with root-failure and maintenance transactions: a root finalize
    either runs before the drain (fencing the still-parked source) or after
    it (where the promoted source is unresolved live work so root finalization
    legitimately waits until it finishes). A terminal root can never be raced
    by a promotion that strands a reserved pending source under it.
    Each iteration runs one fresh shared observation (the derived
    ``charge``) and the single authoritative candidate comparison —
    the oldest FITTING waiter on real rows, never a cached head. A
    winning CAS attaches the durable page-width reservation, removes the
    live marker atomically, and emits the effective queue wake. At most
    :data:`FLOW_DRAIN_MAX_WINS` winning CASes/notifications commit in one
    transaction; at that ceiling the SAME transaction performs one final
    shared observation and fitting-candidate comparison — if no candidate
    fits, that same transaction marks the intent handled, commits, and
    terminates the invocation (no empty fresh transaction, no second lock
    acquisition); if another candidate fits, it performs no 201st CAS and
    does not mark handled — it commits its 200 wins and immediately opens
    the next fresh chunk transaction under the still-pending generation
    (progress is the necessary condition for continuation).

    Completion is exactly a fresh observation returning no fitting
    candidate — only then does the same transaction set
    ``handled_generation = wake_generation``. A zero-row CAS never marks the
    intent handled and never retries in a loop: the invocation commits any
    earlier winning promotions, leaves the generation pending, and ends. A
    durable intent left pending is the terminal/park events' and the bounded
    recovery arms' to observe; notifications are accelerators, never
    authority.
    """
    total = 0
    completed = False
    missed = False
    while True:
        wins_tx = 0
        async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
            # Count each entered drain chunk transaction once (pool-acquisition
            # or transaction-entry failure is not counted).
            bump_emit_census("flow_drains")
            from taskq.workflows._capability import verify_emit_capacity_objects

            await verify_emit_capacity_objects(conn, wsql.schema)
            await conn.execute(wsql.emit_admission_lock, str(flow_id))
            # Canonical live root lock: serializes this drain chunk with
            # root-failure and maintenance seats so a root finalize cannot
            # interleave between observations and CAS promotions.
            root_row = await conn.fetchval(wsql.emit_root_lock, flow_id)
            if root_row is None:
                # The flow's root row is absent: not a live bounded run's
                # drainable shape — nothing to drain and no intent to
                # complete (the run's own records cannot exist without
                # it). Fail closed: the caller's error path owns the
                # already-committed state.
                raise EmitCapacityCorruptionError(
                    f"the bounded run {flow_id} has no live root row at its "
                    "drain — the __flow__ row is missing (fail-closed)"
                )
            intent = await conn.fetchrow(wsql.emit_intent_lock, flow_id)
            if intent is None:
                raise EmitCapacityCorruptionError(
                    f"the bounded run {flow_id} has no capacity record at its "
                    "drain — the bound stamp is missing (fail-closed)"
                )
            bound, _wake_generation, _handled_generation = _intent_generation(intent)
            while True:
                # Count both SQL queries executed at each drain read point
                # (shared aggregate observation + fitting-candidate query).
                observation = await observe_emit_capacity(conn, wsql, flow_id=flow_id)
                bump_emit_census("candidate_reads", 2)
                candidate = await conn.fetchrow(
                    wsql.emit_candidate, flow_id, observation.charge, bound
                )
                if candidate is None:
                    # Completion: the fresh observation returned no fitting
                    # candidate (including the case with no waiters) — THIS
                    # transaction marks the intent handled (the ceiling
                    # rule's final observation belongs to the current full
                    # transaction; no empty fresh transaction follows).
                    await conn.fetchval(wsql.emit_intent_handled, flow_id)
                    completed = True
                    break
                if wins_tx == FLOW_DRAIN_MAX_WINS:
                    # THE 200-WIN CEILING's final fresh observation returned
                    # ANOTHER fitting candidate: no 201st CAS and no handled
                    # mark — the intent stays pending, this transaction
                    # commits its 200 wins, and the next chunk transaction
                    # owns the grant (progress is the necessary condition
                    # for continuation).
                    break
                promoted = await conn.fetchrow(
                    wsql.emit_backpressure_wake, candidate["id"], int(candidate["width"])
                )
                if promoted is None:
                    # The exact real row changed between the candidate
                    # comparison and the CAS — an ordinary miss, not
                    # corruption: no handled mark, no immediate re-read.
                    missed = True
                    break
                wins_tx += 1
                total += 1
                bump_emit_census("fitted_grants")
                # NOTIFY accelerates an already durable pending transition.
                # The shared effective routing expression (a durable
                # override first, then the actor's current assignment, not
                # a stale original label) is named.
                await conn.execute(
                    "SELECT pg_notify($1, $2)",
                    wake_channel(wsql.schema),
                    str(promoted["effective_queue"]),
                )
        if missed or completed or wins_tx < FLOW_DRAIN_MAX_WINS:
            break
        # The chunk committed at its 200-win ceiling whose final in
        # -transaction observation returned another fitting candidate (the
        # final pair already ran in THIS transaction): the next chunk's
        # first fresh observation is an ordinary read point, never the
        # ceiling rule's final observation.
    return EmitWakeResult(promoted=total, intent_completed=completed, missed=missed)


#: The zero UUID — the rotation cursor's reset value (the wrap face).
_ZERO_UUID: Final[JobId] = JobId(UUID("00000000-0000-0000-0000-000000000000"))


async def drain_pending_emit_intents(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    trigger: str = "notification",
    acquire_timeout: float | None = None,
) -> int:
    """Leader's global pending-intent drain: selects at most 100 distinct
    flow ids in one short indexed read using the persistent rotating
    ``after_flow_id`` cursor, then runs each selected flow's bounded drain
    transaction independently (no row lock is held past the selection).

    A full selection persists its last ``flow_id`` as the rotation cursor
    even if a selected flow failed; a short selection resets the cursor to
    the zero UUID after its flows were offered, so the next selection wraps;
    an empty ordered read wraps immediately once. For a fixed set of N
    continuously pending flows every flow is offered at least once within
    ``ceil(N/100) + 1`` selections, independent of the failing prefix.

    *acquire_timeout* bounds every pool checkout this pass makes, the rotation
    reads and writes included, and is forwarded to each flow's wake.
    """
    if trigger == "notification":
        # The committed-notification/leadership/reconnect arm's own
        # invocation (the V family's U).
        bump_emit_census("global_drains")
    else:
        # The maintenance-interval selection (the M family).
        bump_emit_census("maintenance_selections")
    async with pool.acquire(timeout=acquire_timeout) as conn:
        row = await conn.fetchrow(wsql.emit_rotation_read)
        after: JobId = _ZERO_UUID
        if row is not None and row["after_flow_id"] is not None:
            after = JobId(row["after_flow_id"])
    offered = 0
    wrapped = False
    while True:
        async with pool.acquire(timeout=acquire_timeout) as conn:
            rows = await conn.fetch(wsql.emit_pending_intents, after)
        if not rows:
            if after != _ZERO_UUID and not wrapped:
                wrapped = True
                after = _ZERO_UUID
                continue
            break
        for intent_row in rows:
            flow = JobId(intent_row["flow_id"])
            try:
                await wake_emit_backpressure(
                    pool, wsql, flow_id=flow, acquire_timeout=acquire_timeout
                )
            except TimeoutError:
                # The leader records an expired checkout as this arm's timeout,
                # never as a healthy pass with an offered-row sample.
                raise
            except Exception as exc:
                # A flow's own failure does not suppress rotation advancement:
                # log a bounded diagnostic with error_class/error, continue
                # offering later flows, and retry the failed flow on a later
                # selection.
                logger.warning(
                    "wf.emit_intent_drain_flow_failed",
                    flow_id=str(flow),
                    offered_anyway=True,
                    error_class=type(exc).__name__,
                    error=safe_str(exc),
                )
            offered += 1
        if len(rows) < WF_EMIT_ROTATION_BATCH:
            async with pool.acquire(timeout=acquire_timeout) as conn:
                await conn.execute(wsql.emit_rotation_write, _ZERO_UUID)
            break
        after = JobId(rows[-1]["flow_id"])
        # The rotation is committed independently of the per-flow work.
        async with pool.acquire(timeout=acquire_timeout) as conn:
            await conn.execute(wsql.emit_rotation_write, after)
    return offered


#: Marker sweep's per-process rotation cursor: schema -> last visited flow id.
#: Persistent for the leader process lifetime; a restart re-walks from the
#: start (the walk completes within ceil(N/100) + 1 selections and repaired
#: flows drop out via their created intent rows). Unlike the durable global
#: intent rotation singleton, this cursor is process-local because the sweep
#: re-derives its work set from live park markers on every call.
_SWEEP_CURSORS: dict[str, str] = {}

#: Marker sweep per-call flow batch, sharing ``WF_EMIT_ROTATION_BATCH`` with
#: the SQL ``LIMIT`` so a full batch is never misclassified as short.
_SWEEP_BATCH: Final[int] = WF_EMIT_ROTATION_BATCH


async def sweep_emit_markers(
    pool: asyncpg.Pool, wsql: WorkflowSql, *, acquire_timeout: float | None = None
) -> int:
    """Bounded exact-marker recovery sweep: visits only the
    ``jobs_wf_emit_park_idx`` partial index, finds marked bounded flows that
    still lack their required intent record, and repairs each in its own
    transaction — adopting the bound from the marker's validated facts, then
    applying the threshold rule (bumping the generation only when a waiter
    newly fits and no intent is pending).

    Selection uses keyset rotation (``flow_id > $after`` in ``ORDER BY flow_id``
    order, at most 100 flows per call) with a process-local cursor; an empty
    read wraps to the start, a full batch advances the cursor, and a short
    batch resets it.

    A handled-but-not-fitting marked flow (intent exists with
    ``wake = handled``) is re-observed once per maintenance interval without
    re-bumping generations until live rows change.

    Each flow's repair runs in its own transaction so a malformed marker
    quarantines only that flow with a bounded warning. This seat deliberately
    takes no root lock: it reads the marker and bound without ``FOR UPDATE``
    and locks only the flow's single intent row, avoiding unnecessary
    serialization with drain and cascade transactions."""
    after = _SWEEP_CURSORS.get(wsql.schema, str(_ZERO_UUID))
    async with pool.acquire(timeout=acquire_timeout) as conn:
        rows = await conn.fetch(wsql.emit_marker_sweep, after)
    if not rows:
        # Empty ordered read wraps the cursor to the start for the next call.
        _SWEEP_CURSORS[wsql.schema] = str(_ZERO_UUID)
        return 0
    repaired = 0
    for row in rows:
        flow = JobId(row["flow_id"])
        try:
            async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
                # The flow's own validated marker bound: a malformed
                # marker raises HERE — inside this flow's own repair
                # transaction — quarantining the poison to this flow.
                raw_bound = await conn.fetchval(wsql.emit_marker_flow_bound, flow)
                if raw_bound is None or type(raw_bound) is not int or raw_bound < 1:
                    raise EmitCapacityCorruptionError(
                        f"the exact-marker sweep found flow {flow} with a malformed "
                        f"stored bound ({raw_bound!r})"
                    )
                await ensure_emit_capacity(conn, wsql, flow_id=flow, bound=int(raw_bound))
                # The threshold rule, exactly as the terminal/park events
                # run it: derive once; a non-fitting waiter never re-arms
                # the intent the drain handled. The adoption above already
                # ran the bounded-emit capability preflight in this transaction.
                if await emit_capacity_event(
                    conn,
                    wsql,
                    flow_id=flow,
                    probe=True,
                    census_family="maintenance",
                    _preflight_checked=True,
                ):
                    repaired += 1
        except TimeoutError:
            # The leader records an expired checkout as this arm's timeout,
            # never as a healthy zero-repair pass.
            raise
        except Exception as exc:
            # One flow's malformed marker never aborts other flows' repairs:
            # log a bounded diagnostic and retry on a later selection.
            logger.warning(
                "wf.emit_marker_sweep_flow_failed",
                flow_id=str(flow),
                offered_anyway=True,
                error_class=type(exc).__name__,
                error=safe_str(exc),
            )
    if len(rows) >= _SWEEP_BATCH:
        # A full selection persists its last flow id as the rotation
        # cursor even if a selected flow failed.
        _SWEEP_CURSORS[wsql.schema] = str(rows[-1]["flow_id"])
    else:
        # A short selection resets the cursor to the start after offering
        # its flows.
        _SWEEP_CURSORS[wsql.schema] = str(_ZERO_UUID)
    if repaired:
        logger.warning(
            "wf.emit_marker_sweep_repaired",
            kind="wf_emit_marker_sweep_repaired",
            repaired=repaired,
        )
    return repaired


async def fence_not_draining_parked_sources(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    child_id: JobId | None,
    child_step_key: str | None = None,
) -> int:
    """Durable non-drainage refusal, run in the caller's failure-cascade
    transaction.

    The proof condition is precise and durable: the root terminal
    ``failed`` has just been committed behind a genuine child failure that
    exhausted its declared retry policy (the caller owns that proof — the
    cascade seat is this function's own caller; the maintenance seat is
    the migration's SQL function), while an exact parked source of the
    flow still holds un-emitted work — INCLUDING a first-page park with
    no committed ``emit_cursor`` (the absent key means zero pages have
    committed and the default/initial cursor identifies the first page;
    it does not make the park empty or abandonable). The fence
    terminalizes every such parked source with
    ``WORKFLOW_NOT_DRAINING_CLASS``, the named reason, and the causal
    child/root ids; it spends no source logical attempt, creates no ladder
    retry, and never overwrites the child's genuine error. Returns the
    fenced count for the caller's log/metric."""
    from taskq.constants import WORKFLOW_NOT_DRAINING_CLASS

    row = await conn.fetchrow(
        wsql.wf_not_draining_fence,
        flow_id,
        WORKFLOW_NOT_DRAINING_CLASS,
        (
            "the run is provably not draining: the root terminal 'failed' "
            "committed after the causal child failure exhausted its retry "
            "policy, while this source still holds un-emitted work "
            "(including the first page when no cursor has committed; "
            "reason: terminal_root_after_child_failure_exhaustion)"
        ),
        child_id,
    )
    fenced = int(row["fenced_count"]) if row is not None else 0
    if fenced and row is not None:
        # THE POST-WIN FENCE (the same law as the cancel and cascade seats):
        # this statement's own ledger CTE decided from a snapshot taken
        # before it waited for the park rows' locks, so a claim committed
        # mid-wait is invisible to it. The next statement's snapshot follows
        # the write, so the parked source's current claim is fenced there —
        # one statement for the whole winner set, in the caller's tx.
        fenced_ids: list[JobId] = list(row["fenced_ids"] or ())
        if fenced_ids:
            await conn.execute(
                wsql.fence_failed_claims,
                fenced_ids,
                WORKFLOW_NOT_DRAINING_CLASS,
            )
        # Shared attribute contract: both seats (this
        # cascade seat and the maintenance seat) emit exactly
        # ``error_class`` — the same constant — so an error_class
        # -filtered alert sees every refusal.
        NOT_DRAINING_COUNTER.add(fenced, {"error_class": WORKFLOW_NOT_DRAINING_CLASS})
        logger.warning(
            "wf.not_draining_refusal",
            flow_id=str(flow_id),
            child_id=str(child_id) if child_id else None,
            child_step_key=child_step_key,
            error_class=WORKFLOW_NOT_DRAINING_CLASS,
            reason="terminal_root_after_child_failure_exhaustion",
            fenced=fenced,
        )
    return fenced
