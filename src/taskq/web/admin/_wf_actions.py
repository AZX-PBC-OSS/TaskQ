"""The workflow-run explorer's MACHINE routes: the node panel API,
the SSE node_state stream (the revisioned-snapshot replay), and the
typed actions (deliver / resolve / abandon / cancel — each guarded, each
audited).

The pages live in ``workflows``; the split is the read/write concern
boundary (the same shape the jobs page + backend routes keep).

The stream (the replay contract, pinned): every frame is a revisioned
full snapshot; the rows are the durable ring — a reconnect replays by
construction (the next snapshot carries the whole state), and the
seq-cursor drops stale frames client-side. A killed connection cannot
strand the page on a stale render, and a memory ring would be a second
copy of a ledger that already exists. The session law (the
same re-check ``/sse/{topic}`` carries): the stream re-invokes the
host's ``session_verifier`` before the first frame and once per poll
iteration — a session revoked mid-stream ends the stream at the next
tick, fail-closed on any verifier error or a check that outlives
``SESSION_RECHECK_TIMEOUT_SECS``. The subscribe law: an unknown run id is a 404 at subscribe — the
estate's own SSE convention (``/sse/{topic}`` refuses an unknown topic
at subscribe; the empty-snapshot-forever stream was an existence oracle
behind the auth gate and a wasted poll task per probe). A run that
exists but whose node rows are not inserted yet still streams (the
generator's not-started state).

The typed door: deliver + resolve validate the payload against the
``GateDecl`` payload models the mounted WorkflowApp's compiled nodes
declare (``create_router(
workflow_app=...)``). Without one the endpoints answer ``501`` with the
named reason — no untyped deliver surface ships. The audited refusal:
the gate's 422 is an operator action — the refusal writes
its own ``admin_audit`` row (``refused`` + the reason) before the
HTTPException propagates, so an attacker's shape-probing lands in the
trail the page claims covers every Resolve/deliver; the hold survives.

The audit: every resolve/deliver/cancel writes its ``admin_audit``
row (principal + reason + run/node) — "who approved this" is a row, not
a log line. The resolve/deliver rides HitlClient's own same-tx row; the
cancel rides the engine cascade's row; the audit entries carry the
operator principal the auth dependency captured.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import OrderedDict
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated, Any, Final, cast

import asyncpg
import structlog
from fastapi import APIRouter, Depends, Header, HTTPException, Request, params
from fastapi.responses import RedirectResponse, StreamingResponse
from tors import truncate_to_bounds

from taskq._json import dumps as _json_dumps
from taskq._json import dumps_jsonb_str as _dumps_jsonb_str
from taskq._json import dumps_str as _json_dumps_str
from taskq._json import loads as _json_loads
from taskq._query import InvalidQueryError
from taskq.backend._protocol import JobId
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.constants import BIGINT_MAX, SMALLINT_MAX
from taskq.obs import record_sse_connection_closed
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool, pool_acquire_timeout
from taskq.web._sse_limit import (
    ADMIN_SSE_BUDGET_KEY,
    ADMIN_SSE_RETRY_AFTER,
    ManagedStreamingResponse,
    SlotLease,
    acquire_sse_slot,
    session_gate,
)
from taskq.web.admin._constants import MAX_STREAM_CONSECUTIVE_FAILURES
from taskq.web.admin._error_handling import PG_UNAVAILABLE_FAMILY
from taskq.web.admin._factory import (
    get_admin_pool,
    get_base_path,
    get_principal,
    get_schema,
    get_session_verifier,
    get_settings,
    get_workflow_app,
    live_admin_pool_resolver,
    require_actions_enabled,
    validate_csrf,
)
from taskq.web.admin._state import AdminPoolUnavailableError
from taskq.web.admin._wf_rows import (
    NOT_INSTALLED,
    RunView,
    fetch_run_view,
    iso_timestamp,
    run_state_json,
)

logger = structlog.get_logger("taskq.web.admin.wf_actions")

#: The refusal banner keys the redirect-carrying action routes hand back
#: (the closed vocabulary the detail page's ``REFUSAL_BANNERS`` maps to a
#: copy — the refused-op contract: the operator lands on the defined
#: refused state, never a 400 wall). Defined here (the routes' home) so
#: a route and its banner copy cannot drift apart silently.
CANCEL_NOT_APPLIED_BANNER: Final[str] = "cancel-not-applied"
RERUN_NOT_APPLIED_BANNER: Final[str] = "rerun-not-applied"
RERUN_REFUSED_BANNER: Final[str] = "rerun-refused"
#: The deadlock's named banner: the retry faces catch the
#: same named pair the cancel/resolve CLI verbs carry and answer the
#: audited refusal + this banner (the race's loser and the remedy
#: named).
RERUN_RACED_BANNER: Final[str] = "rerun-raced"
#: The deadlock's refusal text (the named pair's shared copy): the audit
#: row records these words and the CLI's ``flows retry`` echoes the same
#: refusal.
DEADLOCK_REFUSAL: Final[str] = (
    "the run's writers raced and PG resolved the deadlock in another "
    "writer's favour — the retry is being applied OR the run cancelled "
    "by the winner; re-check the run's settled state"
)
#: The writer-race's honest-loser pair (the admin JSON routes' deadlock
#: arm): a ``DeadlockDetectedError``/``SerializationError`` out of the
#: client's own transaction is PG killing one writer of a raced pair —
#: the route answers the refused verdict (the CLI verbs' named refusal is
#: the wording model), never a 500.
RACED_WRITER_ERRORS: Final[tuple[type[Exception], ...]] = (
    asyncpg.DeadlockDetectedError,
    asyncpg.SerializationError,
)
#: The partial rerun's key: the run-rerun composition tracks the
#: applied/refused counts, and a refusal landing mid-composition carries
#: them — ``rerun-partial:<rows>:<keys>:<total>`` (the rows
#: count leads) — the detail page renders
#: the counts (the half-rerun's honest banner; a bare ``rerun-refused``
#: would imply nothing moved).
RERUN_PARTIAL_BANNER: Final[str] = "rerun-partial"


def rerun_partial_banner(rows: int, keys: int, total: int) -> str:
    """The partial rerun's redirect param value (the counts ride the
    key — the page's ``_refusal_banner`` parses the shape back). The
    ROWS count leads (a map key's grant re-arms
    several rows — the key count alone under-counted the moved rows)."""
    return f"{RERUN_PARTIAL_BANNER}:{rows}:{keys}:{total}"


#: The SSE frame cadence (seconds) - the poll is the transport's pace;
#: the snapshot-per-frame shape is the replay contract's body.
_STREAM_POLL_S = 1.0

_STREAM_KEEPALIVE_S = 30.0

#: How long one run's revision answer is shared between viewers (seconds).
#: The poll cadence is the ceiling on this page's freshness, so sharing an
#: answer for one poll interval cannot delay a frame longer than the next
#: poll would have, and N viewers of one run stop paying N aggregates a
#: second.
_REVISION_MEMO_TTL_S = _STREAM_POLL_S


@dataclass(slots=True)
class _RevisionLock:
    """One key's in-flight lock and the callers still using it."""

    lock: asyncio.Lock
    users: int = 0


#: One run's cached answer: when it was stored, the answer, and the pool it
#: describes (see :class:`_RevisionMemo`).
@dataclass(slots=True)
class _RevisionEntry:
    stored_at: float
    revision: str
    pool: object


#: ``(id(pool), schema, run_id)``: the three axes a revision answer is valid for,
#: plus the identity of the pool that produced it.
type _RevisionKey = tuple[int, str, uuid.UUID]


class _RevisionMemo:
    """Short-TTL sharing of one run's revision query across its viewers.

    Every connected viewer polls the four-leg revision aggregate at the stream
    cadence; without sharing, a run page watched by N operators runs N
    aggregates a second over the same rows for the same answer. One entry per
    ``(pool, schema, run_id)`` is reused for :data:`_REVISION_MEMO_TTL_S`, and
    callers that arrive while a query is in flight wait for that query instead
    of starting another - so a burst of reconnects costs one aggregate, not
    one each.

    The POOL is part of the key, not just the schema and run: one admin process
    can front more than one database, and a rotated pool (``reload_credentials``
    swaps ``app.state.taskq_pg_pool``) answers from a different server. An answer
    cached against one pool must never reach a viewer reading through another,
    whose stream would then hold a revision no row in its own database matches.
    Each entry keeps the pool it came from and is served only while that is
    still the exact object (``is``, not ``id()`` - a recycled ``id()`` names a
    different pool). asyncpg's ``Pool`` declares ``__slots__`` without
    ``__weakref__``, so the reference is strong; retention is bounded by the
    memo's own ``max_entries`` LRU, which is the same bound that keeps the
    answer cache small. A closed pool object is inert - its connections are
    already released - so a rotation leaves nothing to clean up beyond the
    entry's own eviction.

    Entries are bounded (a long-lived process serves many runs) and evicted
    oldest-first; an evicted run's next poll simply queries again. The clock is
    injectable because the TTL is the behaviour under test.

    One instance belongs to one router (see :func:`register_actions`): sharing
    answers between viewers is a per-UI concern, not process-global state.
    """

    __slots__ = ("_clock", "_entries", "_locks", "_max_entries", "_ttl")

    def __init__(
        self,
        *,
        ttl: float,
        clock: Callable[[], float],
        max_entries: int = 1024,
    ) -> None:
        self._ttl = ttl
        self._clock = clock
        self._max_entries = max_entries
        self._entries: OrderedDict[_RevisionKey, _RevisionEntry] = OrderedDict()
        self._locks: dict[_RevisionKey, _RevisionLock] = {}

    async def revision(self, pool: BoundedPool, schema: str, run_id: uuid.UUID) -> str:
        """The run's revision string, from the memo when it is fresh.

        The entry is keyed on ``pool.pool`` - the raw ``asyncpg.Pool`` behind
        the bounded wrapper - because the wrapper is constructed per request
        and its identity says nothing about which database it reads.
        """
        raw_pool = pool.pool
        key = (id(raw_pool), schema, run_id)
        cached = self._fresh(key, raw_pool)
        if cached is not None:
            return cached
        entry = self._locks.get(key)
        if entry is None:
            entry = _RevisionLock(asyncio.Lock())
            self._locks[key] = entry
        entry.users += 1
        try:
            async with entry.lock:
                cached = self._fresh(key, raw_pool)
                if cached is not None:
                    return cached
                async with pool.acquire() as conn:
                    row = await conn.fetchrow(_RUN_REVISION_SQL.format(schema=schema), run_id)
                revision = str(row["revision"]) if row is not None else "0"
                self._store(key, raw_pool, revision)
                return revision
        finally:
            entry.users -= 1
            if entry.users == 0 and self._locks.get(key) is entry:
                # Locks coordinate only active callers. Keeping one after the
                # last caller leaves a second, unbounded registry behind the
                # bounded answer cache (failed queries never reach eviction).
                del self._locks[key]

    def _fresh(self, key: _RevisionKey, raw_pool: object) -> str | None:
        entry = self._entries.get(key)
        if entry is None or self._clock() - entry.stored_at >= self._ttl:
            return None
        if entry.pool is not raw_pool:
            return None
        self._entries.move_to_end(key)
        return entry.revision

    def _store(self, key: _RevisionKey, raw_pool: object, revision: str) -> None:
        self._entries[key] = _RevisionEntry(
            stored_at=self._clock(), revision=revision, pool=raw_pool
        )
        self._entries.move_to_end(key)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)


#: The SSE revision's source: one composite string, one query, one leg per
#: row family the run page draws from. Each leg pairs that family's
#: last-change clock with exact status/derived-state totals, so an INSERT, an
#: in-place UPDATE, and a commit-order inversion all move the revision:
#:
#: * ``wf_step_ledger.updated_at`` is re-stamped by the claim and by the
#:   terminal write, so one leg covers the row entering and leaving 'running';
#:   its exact status census closes the same older-write/newer-claim commit
#:   inversion as the signal census below;
#: * a signal row's last change is its resolution (``resolved_at``, stamped
#:   when a hold is delivered / cancelled / abandoned) or, while unresolved,
#:   its creation — reading ``created_at`` alone missed the operator's own
#:   click, the one change this page exists to show. Its exact status census
#:   rides beside the clock because commit order is not timestamp order: an
#:   older resolution can commit after a newer hold, leaving the max clock
#:   unchanged even though the page's held marker must clear;
#: * a job row's last change is its creation, its claim (``started_at``) or
#:   its terminal stamp (``finished_at``); ``GREATEST`` ignores the NULLs, so
#:   one aggregate covers a node appearing, starting and finishing. An exact
#:   per-status census and derived join state ride in the SAME aggregate: the
#:   admin's manual retry re-pends a failed row without rewriting any of those
#:   clocks, and the healing sweep can release or fence a join while its row
#:   stays ``pending``. A ``max(scheduled_at)`` substitute would hide the retry
#:   behind any later-snoozed sibling; the status census, ``deps_pending``
#:   total, and blocking-marker counts see all three transitions directly.
#:   The ``step_key IS NOT NULL`` conjunct is deliberate: it proves the
#:   ``jobs_wf_flow_nodes_idx`` partial predicate while retaining the root row
#:   whose status the frame renders;
#: * ``wf_edge`` has no change clock and its rows are inserted and deleted,
#:   not updated. Its exact row count is therefore the revision fact: edge
#:   retention can remove an absorbing edge without touching a job, signal,
#:   or ledger row, changing the frame's derived ``complete`` / ``failed``
#:   status. The count rides one probe of ``wf_edge_flow_idx``.
#:
#: Why the legs are clocks and censuses, not row ids: PostgreSQL 18 and 19 ship no
#: max(uuid) aggregate (``pg_proc`` has no uuid min/max), and the read that
#: would replace it — the newest row's id, ``ORDER BY id DESC LIMIT 1`` —
#: walks back from the newest row in the table: measured on PG 18.7 over a
#: 200k-row ``jobs`` table whose watched run is the oldest, 52 ms against
#: 25 ms for the clock leg over the same rows. The job, signal, and ledger
#: censuses ride inside their existing aggregate scans; the edge census is
#: the one additional flow-indexed probe named above.
#:
#: The frame's own seq carries the ordering, so equality of this string is
#: the whole emit decision.
_JOB_STATUS_REVISION_CENSUS = ", ".join(
    f"'{status}', count(*) FILTER (WHERE n.status = '{status}')"
    for status in sorted(ACTIVE_STATUSES | TERMINAL_STATUSES)
)
_JOB_REVISION_STATE = (
    _JOB_STATUS_REVISION_CENSUS
    + ", 'deps_pending_total', sum(n.deps_pending)"
    + ", 'join_marker_rows', count(*) FILTER "
    + "(WHERE n.metadata->>'blocking_reason' = 'join')"
    + ", 'blocked_marker_rows', count(*) FILTER "
    + "(WHERE n.metadata->>'blocking_reason' IS NOT NULL "
    + "AND n.metadata->>'blocking_reason' NOT IN ('join', 'body_unavailable'))"
)
_LEDGER_REVISION_AGGREGATE = (
    "SELECT max(l.last_change)::text || ':' || jsonb_object_agg(l.status, l.status_rows)::text "
    "FROM (SELECT l.status, count(*) AS status_rows, max(l.updated_at) AS last_change "
    'FROM "{schema}".wf_step_ledger l WHERE l.flow_id = $1 GROUP BY l.status) l'
)
_SIGNAL_REVISION_AGGREGATE = (
    "SELECT max(s.last_change)::text || ':' || jsonb_object_agg(s.status, s.status_rows)::text "
    "FROM (SELECT s.status, count(*) AS status_rows, "
    "max(COALESCE(s.resolved_at, s.created_at)) AS last_change "
    'FROM "{schema}".wf_signals s WHERE s.workflow_id = $1 GROUP BY s.status) s'
)

_RUN_REVISION_SQL = (
    "SELECT COALESCE((" + _LEDGER_REVISION_AGGREGATE + "), 'none') || ':' || "
    "COALESCE((" + _SIGNAL_REVISION_AGGREGATE + "), 'none') || ':' || "
    "(SELECT count(*)::text FROM \"{schema}\".wf_edge e WHERE e.flow_id = $1) || ':' || "
    "COALESCE((SELECT max(GREATEST(n.created_at, n.started_at, n.finished_at))::text "
    "       || ':' || jsonb_build_object("
    + _JOB_REVISION_STATE
    + ")::text FROM \"{schema}\".jobs n WHERE (n.metadata->>'flow_id')::uuid = $1 "
    "  AND n.metadata ? 'flow_id' AND n.step_key IS NOT NULL), 'none') "
    "AS revision"
)

#: The subscribe probe: one indexed root-row read decides
#: the stream's 404-before-first-frame (the existence oracle's refusal).
_RUN_EXISTS_SQL = "SELECT 1 FROM \"{schema}\".jobs WHERE id = $1 AND step_key = '__flow__'"

#: The node detail panel's metadata reads (never payload or result: the I/O
#: faces come from RunReviewer.get_step_io_view). Map children share one step
#: key (``<src>.item``), so the bare read lands on the first child in map
#: order (deterministic), and the ``map_index=`` query param selects the row
#: itself.
_NODE_PANEL_META_SQL = (
    "SELECT id, retry_kind, map_index, trace_id, error_traceback, "
    "metadata->>'error' AS captured_error, "
    # The source root's status in the same statement (one PK lookup): the
    # fork affordance must match execute_fork's terminal-source gate, so a
    # succeeded step under a still-running root never advertises a fork the
    # engine would refuse with 409.
    '(SELECT status::text FROM "{schema}".jobs WHERE id = $2 '
    "AND step_key = '__flow__') AS root_status "
    'FROM "{schema}".jobs WHERE step_key = $1 '
    "AND (metadata->>'flow_id')::uuid = $2 AND step_key <> '__flow__' "
    "ORDER BY map_index LIMIT 1"
)

_NODE_PANEL_CHILD_META_SQL = (
    "SELECT id, retry_kind, map_index, trace_id, error_traceback, "
    "metadata->>'error' AS captured_error, "
    '(SELECT status::text FROM "{schema}".jobs WHERE id = $2 '
    "AND step_key = '__flow__') AS root_status "
    'FROM "{schema}".jobs WHERE step_key = $1 '
    "AND (metadata->>'flow_id')::uuid = $2 AND map_index = $3::bigint "
    "AND step_key <> '__flow__'"
)

#: The map's children census (the panel's addressing surface): one row
#: per child, in map order — the operator clicks through to a child.
#: (The statement lives below, beside the render cap it serves.)

_NODE_PARENT_SQL = (
    'SELECT id, step_key, status, error_class FROM "{schema}".jobs '
    'WHERE id = (SELECT parent_id FROM "{schema}".jobs WHERE id = $1)'
)

_NODE_LEDGER_SQL = (
    "SELECT step_key, attempt, status, error_class, error_message, created_at "
    'FROM "{schema}".wf_step_ledger WHERE job_id = $1 ORDER BY id'
)

#: The panel's children render cap (bounded render): a 10k
#: fan-out's census ships the first cap rows + the total — the "N more"
#: arm names the rest; the rows stay one indexed query away (the child
#: read is (step, map_index)-addressable).
_PANEL_CHILDREN_CAP: Final[int] = 200
_PANEL_UPSTREAM_CAP: Final[int] = 100
_PANEL_UPSTREAM_TOTAL_BYTES: Final[int] = 2 * 1024 * 1024

#: The children census read: the cap bounds the rows; ``count(*) over ()``
#: carries the total in the same statement (one read, no second count).
_NODE_CHILDREN_SQL = (
    "SELECT map_index, status, attempt, max_attempts, error_class, "
    "count(*) OVER () AS total "
    'FROM "{schema}".jobs WHERE step_key = $1 '
    "AND (metadata->>'flow_id')::uuid = $2 AND step_key <> '__flow__' "
    "ORDER BY map_index LIMIT $3"
)


#: The panel's display cap (chars): error_message / error_traceback /
#: metadata->>'error' render bounded — the full detail stays in the rows
#: (the recorded failure-down fetch reads the same rows; the cap is the display's:
#: engine-written rows carry the write-side caps,
#: but a row written by any other path — or a hostile DB write — served
#: unbounded through this endpoint, a 15MB response from a foreign row).
_PANEL_FIELD_CAP_CHARS: Final[int] = 10_000
_PANEL_SUFFIX_RESERVE: Final[int] = 80


def _bound_for_panel(text: str | None) -> str | None:
    """The read-side bound (the display-capped delivery): an over-cap
    field truncates WITH the dropped-character count named — the same
    honesty the capture's ``__truncated__`` marker and the CLI's event
    lines keep. ``truncate_to_bounds`` is grapheme-safe (tors, the house
    call); the row itself is never touched."""
    if text is None or len(text) <= _PANEL_FIELD_CAP_CHARS:
        return text
    bound = _PANEL_FIELD_CAP_CHARS - _PANEL_SUFFIX_RESERVE
    remaining = len(text) - bound
    suffix = f"… [truncated: +{remaining} characters stay in the row]"
    return truncate_to_bounds(text, bound) + suffix


def _panel_truncated(texts: list[str | None]) -> bool:
    """Whether any of the panel's bounded fields actually truncated (the
    'truncated' marker's boolean face — the JS can render the honesty
    without parsing the suffix)."""
    return any(t is not None and len(t) > _PANEL_FIELD_CAP_CHARS for t in texts)


def _panel_io_from_step_io(io: Any) -> dict[str, object]:
    """Adapt a RunReviewer StepIOView to the node panel's JSON I/O face."""
    panel_io: dict[str, object] = {
        "input": None,
        "result": None,
        "capture": None,
        "capture_suppressed": bool(io.capture_suppressed),
        "capture_pruned": bool(io.capture_pruned),
    }
    if io.input is not None:
        panel_io["input"] = io.input.value
    if io.result is not None and io.status == "succeeded":
        text = _json_dumps_str(io.result.value)
        display_truncated = len(text) > _PANEL_FIELD_CAP_CHARS
        collect_truncated = getattr(io, "wf_collect_truncated", None) is not None
        face: dict[str, object] = {
            "text": _bound_for_panel(text),
            # ``truncated`` measures whether the post-redaction served text
            # crossed the panel display cap. ``value_truncated`` and
            # ``redacted`` separately signal walk/persistence truncation and
            # masking so the fork form never pre-fills incomplete or masked JSON.
            "truncated": display_truncated,
            "value_truncated": bool(io.result.truncated or collect_truncated),
            "redacted": bool(io.result.redacted),
        }
        if io.result.note is not None:
            face["walk_note"] = io.result.note
        panel_io["result"] = face
    if io.capture is not None and isinstance(io.capture.value, dict):
        cap = cast("dict[str, object]", io.capture.value)
        view: dict[str, object] = {}
        for key in ("input", "error"):
            value = cap.get(key)
            if isinstance(value, str):
                view[key] = _bound_for_panel(value)
        marker = cap.get("__truncated__")
        if marker is not None:
            view["__truncated__"] = marker
        if view:
            panel_io["capture"] = view
            panel_io["capture_suppressed"] = False
            panel_io["capture_attempt"] = io.capture_attempt
            panel_io["capture_status"] = io.capture_status
    if io.capture_pruned:
        panel_io["capture_pruned"] = True
        panel_io["capture_suppressed"] = False
    return panel_io


def _panel_upstream(upstream: Any) -> list[dict[str, object]]:
    """Adapt the resolved upstream parent inputs (already redacted and bounded)."""
    items: list[dict[str, object]] = []
    for parent in upstream[:_PANEL_UPSTREAM_CAP]:
        parent_value = parent.value
        items.append(
            {
                "parent_id": str(parent.parent_id),
                "step_key": parent.step_key,
                "map_index": parent.map_index,
                "status": parent.status,
                "result_size_bytes": parent.result_size_bytes,
                "omitted_reason": parent.omitted_reason,
                "value": None if parent_value is None else parent_value.value,
                "truncated": bool(parent_value is not None and parent_value.truncated),
                "note": None if parent_value is None else parent_value.note,
            }
        )
    return items


def _panel_decision(decision: Any) -> dict[str, object]:
    """One recorded decision in the node panel's JSON shape."""
    return {
        "event_id": decision.event_id,
        "occurred_at": decision.occurred_at.isoformat(),
        "origin": decision.origin,
        "name": decision.name,
        "outcome": decision.outcome,
        "reason": decision.reason,
        "alternatives": list(decision.alternatives),
        "correlation_key": decision.correlation_key,
        "data": decision.data,
        "step_key": decision.step_key,
        "map_index": decision.map_index,
        "attempt": decision.attempt,
        "iteration": decision.iteration,
    }


async def _audit_rerun_refusal(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    action: str,
    target_type: str,
    target_id: str,
    run_id: str,
    reason: str | None,
    refusal: str,
    applied: int,
    total: int,
    rows: int = 0,
) -> None:
    """The audited rerun refusal (the audited-refusal law at the rerun
    door): a refused rerun — grantless, cancelled, mid-composition, or
    the raced loser — writes its own ``admin_audit`` row (``refused`` +
    the counts) before the redirect lands. The refusal moves no rows of
    its own, so the row stands alone (the same-tx discipline's
    degenerate case), written with the safe recorder: a bookkeeping row
    the trail missed is the exact invisible-probe failure mode, but the
    redirect's refusal state must not fake-fail on a bookkeeping blip.
    ``applied``/``total`` are the composition's key counts and ``rows``
    the rows the granted keys re-opened (the map-key retry's honest
    census — the half-rerun's state, on the record). The detail carries
    the ``run_id`` the run page's trail keys on — the refusal renders
    on the run's trail, not just the target lookup."""
    from taskq.audit import record_admin_action_safe

    await record_admin_action_safe(
        pool,
        schema=schema,
        principal=principal,
        action=action,
        target_type=target_type,
        target_id=target_id,
        reason=reason,
        detail={
            "refused": refusal,
            "applied": applied,
            "total": total,
            "rows": rows,
            "run_id": run_id,
        },
    )


async def _audit_gate_refusal(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    action: str,
    target_type: str = "hold",
    target_id: str,
    run_id: str,
    node_key: str,
    reason: Any,
    refusal: str,
) -> None:
    """The audited refusal: the typed door's 422 is an
    operator action — it writes its ``admin_audit`` row (``refused`` +
    the gate's reason) before the HTTPException propagates. The refusal
    moves no rows, so the row stands alone (nothing to share a tx with —
    the same-tx discipline's degenerate case); it is written with the
    unsafe recorder so a failure surfaces (a refusal the trail missed is
    the exact invisible-probe failure mode). The detail carries the run_id
    the trail's page query keys on — the refusal renders on the run's
    trail, not just the hold's target lookup. ``target_type``/``target_id``
    name what the refusal was about: a hold (the default) by its canonical
    id, a run-scoped refusal (the deliver door's wire-shape pre-check,
    before any hold is looked up) by the run's canonical spelling."""
    from taskq.web.admin._audit import record_admin_action

    async with pool.acquire() as conn:
        await record_admin_action(
            conn,
            schema=schema,
            principal=principal,
            action=action,
            target_type=target_type,
            target_id=target_id,
            reason=reason if isinstance(reason, str) else None,
            detail={
                "refused": str(refusal),
                "node": node_key,
                "stage": "admin-payload-gate",
                "run_id": run_id,
            },
        )


async def _validated_through_gates_audited(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    wf_app: Any,
    hold: Any,
    decision: dict[str, object],
    action: str,
    target_id: str,
    reason: Any,
) -> dict[str, object]:
    """The typed door + the audit-on-refusal: validate through the
    bound gates; a 422 refusal lands its audit row first, then
    propagates. The success path is exactly ``_validate_through_gates``."""
    try:
        return _validate_through_gates(wf_app, hold, decision)
    except HTTPException as exc:
        await _audit_gate_refusal(
            pool,
            schema=schema,
            principal=principal,
            action=action,
            target_id=target_id,
            run_id=hold.run_id,
            node_key=hold.node_key,
            reason=reason,
            refusal=str(exc.detail),
        )
        raise


def _validate_through_gates(
    wf_app: Any, hold: Any, decision: dict[str, object]
) -> dict[str, object]:
    """The typed door (the hitl-proof's send boundary): the payload
    re-validates against the bound gate's declared models before any row
    moves. A wrong payload raises the named 422 the operator sees;
    nothing is delivered. The validation core is the shared
    ``validate_gate_payload`` (the CLI's twin body) with THIS surface's
    candidate policy — ``fallback_all=True``: the admin loops every
    mounted workflow (it cannot know the run's) and falls back to ALL
    bound models when none names the signal."""
    from pydantic import BaseModel

    from taskq.workflows._cli import gate_models_for, validate_gate_payload

    models: list[type[BaseModel]] = []
    for workflow in getattr(wf_app, "_workflows", {}):
        try:
            models.extend(gate_models_for(wf_app, workflow, hold.node_key))
        except KeyError:
            continue
    if not models:
        raise HTTPException(
            status_code=422,
            detail=f"node {hold.node_key!r} declares no bound gate in the mounted "
            "definitions — the delivery refuses (no untyped door ships)",
        )
    dumped, refusal = validate_gate_payload(models, hold.signal_name, decision, fallback_all=True)
    if dumped is None:
        assert refusal is not None  # the shared core always states its reason
        raise HTTPException(status_code=422, detail=refusal)
    return dumped


async def _form_body(request: Request) -> dict[str, Any]:
    """The action body's read — the guarded-POST discipline: the fields
    arrive form-encoded (the admin's own convention; the CSRF token is a
    form field, so the body must be one). ``decision``/``payload`` are
    JSON text fields (the payload's shape is the typed door's business,
    parsed here — a malformed one is the named 400, never a traceback)."""
    form = await request.form()
    body: dict[str, Any] = {k: v for k, v in form.items() if isinstance(v, str)}
    for json_field in ("decision", "payload"):
        raw = body.get(json_field)
        if isinstance(raw, str):
            try:
                body[json_field] = _json_loads(raw)
            except ValueError:
                raise HTTPException(
                    status_code=400, detail=f"{json_field} is not valid JSON"
                ) from None
    return body


async def _stream_generator(
    pool: BoundedPool,
    schema: str,
    run_id: uuid.UUID,
    cursor: int,
    session_verifier: Callable[[], Awaitable[bool]] | None = None,
    *,
    memo: _RevisionMemo,
    resolve_pool: Callable[[], BoundedPool] | None = None,
) -> AsyncGenerator[str, None]:
    """The feed: snapshot-on-revision, full replacement each frame (the
    replay contract's body — see the module docstring).

    *memo* is the router's revision memo (:class:`_RevisionMemo`); it is
    keyed on the raw pool, so a rotated pool starts from its own answer.

    *resolve_pool* is re-resolved once per poll iteration: a credential
    rotation replaces the primary pool under a running stream, and a
    captured one would poll a closed pool for the rest of the stream's
    life. The raw pool's identity rides beside ``last_revision`` because a
    replacement pool may answer from another database (a failover target)
    whose identical revision string does not describe the rows this viewer
    holds: an identity change therefore forces the next
    :func:`fetch_run_view` rather than trusting the old baseline.

    The session law (the shared ``session_gate``, ``taskq.web._sse_limit``):
    ``session_verifier`` re-runs before the first frame and
    once per poll iteration — a session revoked mid-stream ends the
    stream at the next tick, before any further frame. A verifier error fails
    closed and logs ``sse-session-verifier-error``, and a check that outlives
    ``SESSION_RECHECK_TIMEOUT_SECS`` (a wedged IdP introspection) is
    unknown state, not a pass.

    State crosses as parameters — this generator shadows no name from the
    endpoint's scope."""
    seq = cursor
    last_revision: str | None = None
    last_pool: asyncpg.Pool | None = pool.pool
    since_keepalive = 0.0
    consecutive_errors = 0
    resolve = resolve_pool if resolve_pool is not None else lambda: pool
    _session_still_valid = session_gate(
        session_verifier,
        logger,
        revoked_warning="wf-run-sse-session-revoked",
        timeout_warning="wf-run-sse-session-recheck-timeout",
        log_fields={"run_id": str(run_id)},
    )

    while True:
        # The session re-check gates every iteration (before the poll and
        # every frame it would yield — the revoked session's stream
        # terminates at the next tick, never keeps receiving frames).
        if not await _session_still_valid():
            return
        try:
            current = resolve()
            if current.pool is not last_pool:
                last_pool = current.pool
                last_revision = None
            # The revision read is shared between this run's viewers (see
            # _RevisionMemo): a page watched by several operators runs one
            # aggregate per poll interval, not one per viewer.
            revision = await memo.revision(current, schema, run_id)
            view: RunView | None = None
            if revision != last_revision:
                async with current.acquire() as conn:
                    view = await fetch_run_view(conn, schema, run_id)
            consecutive_errors = 0
        except AdminPoolUnavailableError as exc:
            # No live pool: a closed client (or an unbound deferred wiring)
            # cannot serve this stream again, and the headers are already
            # sent. End it — the managed response's finalizer owns the permit
            # — instead of crashing the ASGI call.
            logger.warning(
                "wf-run-sse-no-pool",
                run_id=str(run_id),
                error_type=type(exc).__name__,
                error=str(exc),
            )
            return
        except asyncpg.exceptions.UndefinedTableError:
            yield _frame(seq, {"status": "uninstalled", "detail": NOT_INSTALLED})
            return
        except HTTPException as exc:
            if exc.status_code == 503:
                logger.warning("wf-stream-pool-exhausted", run_id=str(run_id))
                return
            raise
        except PG_UNAVAILABLE_FAMILY as exc:
            # The database is unreachable in any of the shapes asyncpg and the
            # socket layer raise (a lost session, a refused connect, the cap, a
            # timeout): degrade with keepalive/backoff, bounded — never spin
            # silently, and never mistake a SQL error for an outage (a query
            # error such as PostgresSyntaxError is a bug and still propagates).
            consecutive_errors += 1
            logger.warning(
                "wf-stream-poll-degraded",
                run_id=str(run_id),
                consecutive_errors=consecutive_errors,
                error_type=type(exc).__name__,
                error=str(exc),
            )
            if consecutive_errors >= MAX_STREAM_CONSECUTIVE_FAILURES:
                return
            yield ": keepalive\n\n"
            await asyncio.sleep(_STREAM_POLL_S * (2 ** (consecutive_errors - 1)))
            continue
        if view is not None:
            seq += 1
            last_revision = revision
            yield _frame(seq, run_state_json(view, seq=seq))
            since_keepalive = 0.0
        elif revision != last_revision:
            # The not-started run (the states matrix's defined state): the
            # revision moved but the run has no rows yet — the subscribe
            # 404s an unknown run id (the existence oracle's refusal), so
            # this branch is the mid-stream race only: the root row the
            # subscribe probe found is pruned between subscribe and this
            # poll. Still a defined state, never a silent hang.
            seq += 1
            last_revision = revision
            yield _frame(
                seq,
                {
                    "seq": seq,
                    "run_id": str(run_id),
                    "status": "unknown",
                    "root_status": "unknown",
                    "nodes": [],
                    "holds": [],
                },
            )
        else:
            since_keepalive += _STREAM_POLL_S
            if since_keepalive >= _STREAM_KEEPALIVE_S:
                yield ": keepalive\n\n"
                since_keepalive = 0.0
        await asyncio.sleep(_STREAM_POLL_S)


def _frame(seq: int, payload: dict[str, Any]) -> str:
    return f"id: {seq}\nevent: run_state\ndata: {_json_dumps(payload).decode('utf-8')}\n\n"


def _run_redirect(
    base_path: str, run_id: uuid.UUID, *, banner: str | None = None
) -> RedirectResponse:
    """The action routes' redirect back to the run page (the base_path
    law: the URL rides the mounted prefix — a relative redirect would
    land the operator on a raw 404). A refusal banner key rides
    the ``?error=`` param the detail page declares."""
    url = f"{base_path}/workflows/{run_id}" + (f"?error={banner}" if banner else "")
    return RedirectResponse(url=url, status_code=303)


async def _form_reason(request: Request) -> str | None:
    """The action form's optional ``reason`` field (the audit row's
    why — absent/blank reads None). The form is already parsed by the
    CSRF dependency; Starlette caches the read."""
    raw = (await request.form()).get("reason")
    return raw if isinstance(raw, str) and raw else None


def register_actions(router: APIRouter) -> None:
    """Attach the machine routes to *router*.

    The run-stream revision memo is created here, once per mounted router, so
    two admin apps in one process never share a cached revision for the same
    ``(schema, run_id)`` against different databases.
    """
    run_revision_memo = _RevisionMemo(ttl=_REVISION_MEMO_TTL_S, clock=time.monotonic)

    @router.get("/api/runs/{run_id}/nodes/{node_key}")
    async def node_panel(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        node_key: str,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        map_index: int | None = None,
        wf_app: Any = Depends(get_workflow_app),
        settings: TaskQSettings = Depends(get_settings),
        decisions_cursor: str | None = None,
        decisions_only: bool = False,
    ) -> dict[str, Any]:
        """The node detail panel's data (the click → panel surface).

        The map-index addressing: a map's children share one step key —
        the panel addresses a child by (step, ``map_index``); the bare
        read lands on the first child in map order and carries the
        ``children`` census, so the operator can click through to the
        child whose story they are watching (the demo README's
        observation: ``watch doc-doomed's attempt go 1 → 2``).

        When ``decisions_only`` is true, only the next keyset page of
        decisions for the target is loaded, avoiding repeated metadata,
        ledger, children, and parent I/O hydration reads.
        """
        if map_index is not None and (map_index < 0 or map_index > BIGINT_MAX):
            # The identity is a non-negative bigint. A value outside that range
            # can never name a real map sibling — refuse before the driver's
            # codec, never the int8 overflow 500.
            raise HTTPException(status_code=400, detail=f"map_index must be 0..{BIGINT_MAX}")
        if map_index is not None and map_index > SMALLINT_MAX:
            # The read binds the identity against the live column domain. A
            # pre-POST (all-smallint) schema can never name this child; a
            # missing/mixed carrier shape is a typed deployment refusal, never
            # an uncaught 500.
            from taskq.workflows._types import (
                MapIndexSchemaError,
                resolve_map_index_domain,
            )

            async with pool.acquire() as probe_conn:
                try:
                    ceiling = await resolve_map_index_domain(probe_conn, schema)
                except MapIndexSchemaError as exc:
                    raise HTTPException(status_code=503, detail=str(exc)) from exc
            if map_index > ceiling:
                raise HTTPException(
                    status_code=400,
                    detail=f"map_index must be 0..{ceiling}",
                )

        if "\x00" in node_key:
            # A NUL byte can never name a declared node (the keys are
            # identifiers); the read binds it raw — refuse before the
            # bind, never a 500 from the encoding.
            raise HTTPException(status_code=404, detail="no such node")

        # Lazy import: the admin package must not pull taskq.workflows in at
        # module import time.
        from taskq.workflows import FORK_TERMINAL_STATUSES, RunReviewer, StepTarget

        reviewer = RunReviewer(
            pool,
            schema,
            workflow_app=wf_app,
            acquire_timeout=pool_acquire_timeout(pool),
        )
        if decisions_only:
            narrow_target: str | tuple[str, int] = (
                node_key if map_index is None else (node_key, map_index)
            )
            try:
                parsed_narrow_target = StepTarget.parse(narrow_target)
            except (TypeError, ValueError):
                raise HTTPException(status_code=404, detail="Node not found") from None
            try:
                decisions_page = await reviewer.list_decisions(
                    run_id, target=parsed_narrow_target, cursor=decisions_cursor or None
                )
            except InvalidQueryError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            return {
                "decisions": [_panel_decision(decision) for decision in decisions_page.items],
                "decisions_possibly_pruned": decisions_page.decisions_possibly_pruned,
                "decisions_truncated": decisions_page.next_cursor is not None,
                "decisions_next_cursor": decisions_page.next_cursor,
            }

        async with pool.acquire() as conn:
            if map_index is None:
                node_meta = await conn.fetchrow(
                    _NODE_PANEL_META_SQL.format(schema=schema), node_key, run_id
                )
            else:
                node_meta = await conn.fetchrow(
                    _NODE_PANEL_CHILD_META_SQL.format(schema=schema),
                    node_key,
                    run_id,
                    map_index,
                )
            if node_meta is None:
                raise HTTPException(status_code=404, detail="Node not found")
            node_id = node_meta["id"]
            parent = await conn.fetchrow(_NODE_PARENT_SQL.format(schema=schema), node_id)
            ledger = await conn.fetch(_NODE_LEDGER_SQL.format(schema=schema), node_id)
            # The children's render cap (bounded read): the first
            # cap rows + the total (count(*) over ()) — a 10k fan-out
            # ships 200 rows, never 10k; the "N more" arm names the rest.
            siblings = await conn.fetch(
                _NODE_CHILDREN_SQL.format(schema=schema), node_key, run_id, _PANEL_CHILDREN_CAP
            )
        children_total = int(siblings[0]["total"]) if siblings else 0
        children = [
            {
                "map_index": r["map_index"],
                "status": r["status"],
                "attempt": r["attempt"],
                "max_attempts": r["max_attempts"],
                # The class field rides the same bound: a hostile row's 200KB
                # error_class once served whole
                # through the panel while the sibling fields were bound.
                "error_class": _bound_for_panel(r["error_class"]),
            }
            for r in siblings
        ]
        resolved_map_index = (
            int(node_meta["map_index"]) if node_meta["map_index"] is not None else None
        )
        target: str | tuple[str, int] = (
            node_key if resolved_map_index is None else (node_key, resolved_map_index)
        )
        try:
            parsed_target = StepTarget.parse(target)
        except (TypeError, ValueError):
            # The request target failed StepTarget validation (forbidden
            # characters or reserved marker), so no declared node can match.
            raise HTTPException(status_code=404, detail="Node not found") from None
        io = await reviewer.get_step_io_view(
            run_id, parsed_target, max_total_bytes=_PANEL_UPSTREAM_TOTAL_BYTES
        )
        if io is None:
            raise HTTPException(status_code=404, detail="Node not found")
        try:
            decisions_page = await reviewer.list_decisions(
                run_id, target=parsed_target, cursor=decisions_cursor or None
            )
        except InvalidQueryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        error_class = _bound_for_panel(io.error_class)
        error_message = _bound_for_panel(io.error_message)
        error_traceback = _bound_for_panel(node_meta["error_traceback"])
        captured_error = _bound_for_panel(node_meta["captured_error"])
        return {
            "key": io.step_key,
            "job_id": str(io.job_id),
            "map_index": io.map_index,
            "status": io.status,
            "attempt": io.attempt,
            "max_attempts": io.max_attempts,
            "retry_kind": node_meta["retry_kind"],
            "trace_id": str(node_meta["trace_id"]) if node_meta["trace_id"] else None,
            "error_class": error_class,
            # The read-side bound: the display-capped
            # delivery — a foreign/hostile row's 5MB error fields render
            # bounded with the dropped-count named; the full detail
            # stays in the rows (the CLI/SQL surface reads them
            # uncapped).
            "error_message": error_message,
            "error_traceback": error_traceback,
            "captured_error": captured_error,
            "error_truncated": _panel_truncated(
                [
                    io.error_class,
                    io.error_message,
                    node_meta["error_traceback"],
                    node_meta["captured_error"],
                ]
            ),
            "parent": dict(parent) | {"id": str(parent["id"])} if parent else None,
            "cache_hit": io.wf_cache_hit,
            # The manual override + fork affordance belongs to whole succeeded
            # steps of a TERMINAL run only, and only when actions and workflow
            # definitions are both mounted (the same gates the fork service
            # enforces: a still-running root would be refused 409 on submit).
            # Fail closed when a direct Python caller omits settings and leaves
            # FastAPI's default Depends descriptor in place.
            "can_fork": bool(
                not isinstance(settings, params.Depends)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: direct Python callers omit settings and receive FastAPI's default Depends marker.
                and settings.admin_actions_enabled
                and wf_app is not None
                and io.status == "succeeded"
                and io.map_index is None
                and node_meta["root_status"] in FORK_TERMINAL_STATUSES
            ),
            "blocking_reason": io.blocking_reason,
            "wf_route": io.wf_route,
            "wf_skip": io.wf_skip,
            "wf_exit": io.wf_exit,
            "wf_loop_outcome": io.wf_loop_outcome,
            "timeline": [
                dict(r)
                | {
                    "created_at": iso_timestamp(r["created_at"]),
                    # The panel's display cap covers the ledger's own
                    # error field (the attempt rows' error_message
                    # rides the same read-side bound as the job
                    # columns' — a 500k-char ledger message renders
                    # capped with the dropped count named, never raw).
                    "error_message": _bound_for_panel(r["error_message"]),
                }
                for r in ledger
            ],
            "children": children if len(children) > 1 else [],
            # The children's total (the "N more" arm): the
            # count beyond the render cap — the JS names the rest.
            "children_total": children_total,
            # Resolved upstream parent inputs, already redacted and bounded by
            # RunReviewer (honest omitted_reason stubs included) and capped for
            # the panel payload alongside the full parent count.
            "upstream": _panel_upstream(io.upstream),
            "upstream_total": len(io.upstream),
            "decisions": [_panel_decision(decision) for decision in decisions_page.items],
            "decisions_possibly_pruned": decisions_page.decisions_possibly_pruned,
            "decisions_truncated": decisions_page.next_cursor is not None,
            "decisions_next_cursor": decisions_page.next_cursor,
            # The node I/O (the panel's input/output faces): the wired
            # args, the decoded result, the failure capture — each
            # through RunReviewer's display discipline (never a raw dump
            # of a suppressed capture, and the pruned-history arm names
            # retention's prune).
            "io": _panel_io_from_step_io(io),
            "created_at": iso_timestamp(io.created_at),
            "started_at": iso_timestamp(io.started_at),
            "finished_at": iso_timestamp(io.finished_at),
        }

    @router.get("/api/runs/{run_id}/stream")
    async def run_stream(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        request: Request,
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        settings: TaskQSettings = Depends(get_settings),
        session_verifier: Callable[[Request], Awaitable[bool]] | None = Depends(
            get_session_verifier
        ),
        last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ) -> StreamingResponse:
        """The run's SSE state feed (the revisioned-snapshot replay —
        the module docstring states the contract).

        The subscribe law: an unknown run id is a 404 here —
        the estate's own SSE convention (``/sse/{topic}`` refuses an
        unknown topic at subscribe; this endpoint refuses an unknown run
        the same way). The empty-snapshot-forever stream was an
        existence oracle behind the auth gate and a poll task per probe,
        held until the client let go; the 404 is the defined refusal. A
        run that exists but has no node rows yet still streams (the
        generator's not-started state)."""
        # The existence probe (bounded, one indexed read, before the slot
        # acquire — a refused stream must not consume the SSE budget the
        # cap guards).
        async with pool.acquire() as conn:
            try:
                exists = await conn.fetchval(_RUN_EXISTS_SQL.format(schema=schema), run_id)
            except asyncpg.exceptions.UndefinedTableError:
                exists = True  # the generator's uninstalled degrade answers the stream
        if not exists:
            raise HTTPException(status_code=404, detail="Workflow run not found")
        cursor = 0
        if last_event_id is not None:
            try:
                cursor = max(0, int(last_event_id))
            except ValueError:
                cursor = 0
        # All admin SSE routes share one global concurrency budget so
        # concurrent streams across topics and endpoints stay bounded. The
        # permit is a SlotLease released exactly once: by this handler's
        # except-arm on the exits that never returned a response, or by the
        # managed response's finalizer once ASGI owns it (HEAD included).
        sse_lease: SlotLease | None = None
        try:
            sse_semaphore = await acquire_sse_slot(
                ADMIN_SSE_BUDGET_KEY,
                settings.admin_max_sse_connections,
                surface="admin",
                status_code=503,
                headers={"Retry-After": ADMIN_SSE_RETRY_AFTER},
                metric_topic="wf-run-stream",
            )
            sse_lease = SlotLease(
                sse_semaphore,
                on_release=lambda: record_sse_connection_closed("admin", "wf-run-stream"),
            )
            # The session law's binding (the sse.py re-check pattern): the
            # verifier reads the same session cookie the request arrived
            # with; a session revoked mid-stream fails the re-check at the
            # next tick even though those bytes are unchanged.
            _session_verifier: Callable[[], Awaitable[bool]] | None = (
                (lambda: session_verifier(request)) if session_verifier is not None else None
            )
            return ManagedStreamingResponse(
                _stream_generator(
                    pool,
                    schema,
                    run_id,
                    cursor,
                    _session_verifier,
                    memo=run_revision_memo,
                    resolve_pool=live_admin_pool_resolver(request),
                ),
                leases=(sse_lease,),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )
        except BaseException:
            if sse_lease is not None:
                sse_lease.release()
            raise

    @router.post("/api/runs/{run_id}/resolve")
    async def run_resolve(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        principal: Any = Depends(get_principal),
        wf_app: Any = Depends(get_workflow_app),
    ) -> dict[str, Any]:
        """Reply to a hold by id (the typed door; the audit row)."""
        if wf_app is None:
            raise HTTPException(
                status_code=501,
                detail="no workflow definitions mounted (mount the router with "
                "workflow_app=...) — the resolve refuses to deliver untyped",
            )
        body = await _form_body(request)
        hold_id = body.get("hold_id")
        decision = body.get("decision")
        reason = body.get("reason")
        if reason is not None and not isinstance(reason, str):
            raise HTTPException(status_code=400, detail="reason must be a string")
        if not isinstance(hold_id, str) or not isinstance(decision, dict):
            raise HTTPException(
                status_code=400,
                detail="the resolve needs {'hold_id': str, 'decision': object, 'reason'?: str}",
            )
        decision_doc = cast(dict[str, object], decision)
        from taskq.workflows.api._hitl import (
            HitlClient,
            _as_hold_id,  # pyright: ignore[reportPrivateUsage]  # Why: the id's canonical form is the hold module's own normalizer — the refusal's audit pointer carries the form the operator's queries match.
        )

        # The id's shape is the door's own check: a malformed hold id is
        # an audited 400 (the caller's typo), never a 500 from the
        # canonicalizer's parse escaping the action. The pointer's
        # sanitation is the audit leaf's own law (the NUL rendered as
        # its visible escape, bounded to the index's shape) — the door
        # binds what the caller sent.
        try:
            canonical_hold_id = str(_as_hold_id(hold_id))
        except ValueError:
            from taskq.web.admin._audit import record_admin_action

            async with pool.acquire() as conn:
                await record_admin_action(
                    conn,
                    schema=schema,
                    principal=principal,
                    action="hitl.resolve",
                    target_type="hold",
                    target_id=hold_id,
                    reason=reason if isinstance(reason, str) else None,
                    detail={
                        "refused": "the hold id is not a valid id",
                        "node": "unknown",
                        "stage": "admin-payload-gate",
                        "run_id": str(run_id),
                    },
                )
            raise HTTPException(status_code=400, detail="the hold id is not a valid id") from None

        client = HitlClient(pool, schema=schema)
        hold = await client.get(canonical_hold_id)
        if hold is None or hold.run_id != str(run_id):
            raise HTTPException(status_code=404, detail="Hold not found on this run")
        # The audited refusal: the gate's 422 writes its
        # admin_audit row (refused + the reason) before propagating —
        # the shape-probing operator lands in the trail.
        validated = await _validated_through_gates_audited(
            pool,
            schema=schema,
            principal=principal,
            wf_app=wf_app,
            hold=hold,
            decision=decision_doc,
            action="hitl.resolve",
            target_id=str(_as_hold_id(hold_id)),
            reason=reason,
        )
        # The payload's wire shape: a control character (a NUL above
        # all) cannot ride the jsonb bind — the door refuses it as the
        # typed gate's own refusal (audited, the hold survives), never
        # a 500 from the serializer.
        try:
            _dumps_jsonb_str(validated)
        except ValueError as exc:
            await _audit_gate_refusal(
                pool,
                schema=schema,
                principal=principal,
                action="hitl.resolve",
                target_id=canonical_hold_id,
                run_id=str(run_id),
                node_key=hold.node_key,
                reason=reason,
                refusal=str(exc),
            )
            raise HTTPException(status_code=422, detail=str(exc)) from None
        try:
            result = await client.resolve(
                canonical_hold_id,
                validated,
                reason=reason,
                principal=principal,
            )
        except RACED_WRITER_ERRORS:
            # the race's honest loser (the CLI resolve verb's own named
            # refusal — the wording model): PG killed this writer; the
            # route answers the refused verdict, never a 500.
            return {
                "status": "refused",
                "reason": f"the hold {canonical_hold_id}'s writers raced and PG resolved "
                "the deadlock in another writer's favour — the hold is being "
                "resolved OR the run cancelled by the winner; re-check the "
                "run's settled state",
            }
        return {"status": result.status, "reason": result.reason}

    @router.post("/api/runs/{run_id}/abandon")
    async def run_abandon(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        principal: Any = Depends(get_principal),
    ) -> dict[str, Any]:
        """Abandon a hold by id (the operator door; the audit row): the
        wait fails closed on its next drive — the body sees the
        ``Expired`` member carrying ``abandoned_by="operator"``.

        The resolve route's guards without the payload gate: an abandon
        is a stop-wait, never a verdict — there is no decision to
        validate, so no typed-gate pass and no mounted-definitions
        requirement. Timer holds are refused (the clock is their only
        resolver — the client's own refusal, audited there); the audit
        row rides the client's own winning tx under this route's
        principal — the route never double-audits."""
        body = await _form_body(request)
        hold_id = body.get("hold_id")
        reason = body.get("reason")
        if reason is not None and not isinstance(reason, str):
            raise HTTPException(status_code=400, detail="reason must be a string")
        if not isinstance(hold_id, str):
            raise HTTPException(
                status_code=400,
                detail="the abandon needs {'hold_id': str, 'reason'?: str}",
            )
        from taskq.workflows.api._hitl import (
            HitlClient,
            _as_hold_id,  # pyright: ignore[reportPrivateUsage]  # Why: the id's canonical form is the hold module's own normalizer — the refusal's audit pointer carries the form the operator's queries match.
        )

        # The id's shape is the door's own check (the resolve route's
        # arm): a malformed hold id is an audited 400 (the caller's
        # typo), never a 500 from the canonicalizer's parse escaping the
        # action.
        try:
            canonical_hold_id = str(_as_hold_id(hold_id))
        except ValueError:
            from taskq.web.admin._audit import record_admin_action

            async with pool.acquire() as conn:
                await record_admin_action(
                    conn,
                    schema=schema,
                    principal=principal,
                    action="hitl.abandon",
                    target_type="hold",
                    target_id=hold_id,
                    reason=reason,
                    detail={
                        "refused": "the hold id is not a valid id",
                        "node": "unknown",
                        # the abandon has no payload gate — this audit row
                        # names the gate that refused: the id's shape.
                        "stage": "admin-hold-id-gate",
                        "run_id": str(run_id),
                    },
                )
            raise HTTPException(status_code=400, detail="the hold id is not a valid id") from None

        client = HitlClient(pool, schema=schema)
        hold = await client.get(canonical_hold_id)
        if hold is None or hold.run_id != str(run_id):
            raise HTTPException(status_code=404, detail="Hold not found on this run")
        # the abandon (the audit row rides the client's own tx — the
        # principal is THIS route's, never a second row from here). The
        # race's honest loser: the same named pair the resolve route
        # wraps — the refused verdict, never a 500.
        try:
            result = await client.abandon(canonical_hold_id, reason=reason, principal=principal)
        except RACED_WRITER_ERRORS:
            return {
                "status": "refused",
                "reason": f"the hold {canonical_hold_id}'s writers raced and PG resolved "
                "the deadlock in another writer's favour — the hold is being "
                "abandoned OR resolved/cancelled by the winner; re-check the "
                "run's settled state",
            }
        return {"status": result.status, "reason": result.reason}

    @router.post("/api/runs/{run_id}/deliver")
    async def run_deliver(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        principal: Any = Depends(get_principal),
        wf_app: Any = Depends(get_workflow_app),
    ) -> dict[str, Any]:
        """Deliver to a run's held node by (run, node) — the wire form's
        address; the same typed door the resolve rides."""
        if wf_app is None:
            raise HTTPException(
                status_code=501,
                detail="no workflow definitions mounted (mount the router with "
                "workflow_app=...) — the deliver refuses to deliver untyped",
            )
        body = await _form_body(request)
        node_key = body.get("node")
        payload = body.get("payload")
        reason = body.get("reason")
        if reason is not None and not isinstance(reason, str):
            raise HTTPException(status_code=400, detail="reason must be a string")
        if not isinstance(node_key, str) or not isinstance(payload, dict):
            raise HTTPException(
                status_code=400,
                detail="the deliver needs {'node': str, 'payload': object, 'reason'?: str}",
            )
        payload_doc = cast(dict[str, object], payload)
        from taskq.workflows.api._hitl import HitlClient

        # The payload's wire shape: a control character (a NUL above
        # all) cannot ride the jsonb bind — the door refuses it as the
        # typed gate's own refusal (audited, the hold survives), never
        # a 500 from the serializer.
        try:
            _dumps_jsonb_str(payload_doc)
        except ValueError as exc:
            await _audit_gate_refusal(
                pool,
                schema=schema,
                principal=principal,
                action="hitl.deliver",
                # The refusal is about the run: no hold was looked up
                # (the wire shape preceded the lookup) — the row targets
                # the run by its canonical spelling, the form every
                # run-targeted row speaks.
                target_type="workflow_run",
                target_id=str(run_id),
                run_id=str(run_id),
                node_key=node_key,
                reason=reason,
                refusal=str(exc),
            )
            raise HTTPException(status_code=422, detail=str(exc)) from None

        client = HitlClient(pool, schema=schema)
        held = [h for h in await client.list(str(run_id)) if h.node_key == node_key]
        if not held:
            raise HTTPException(
                status_code=404, detail=f"node {node_key!r} holds nothing on this run"
            )
        if len(held) > 1:
            raise HTTPException(
                status_code=409,
                detail="ambiguous: the node holds "
                f"{len(held)} signals — address one BY ID (the resolve's door)",
            )
        # The audited refusal: the deliver door's 422 audits
        # exactly like the resolve's (the page's claim names deliver).
        validated = await _validated_through_gates_audited(
            pool,
            schema=schema,
            principal=principal,
            wf_app=wf_app,
            hold=held[0],
            decision=payload_doc,
            action="hitl.resolve",
            target_id=held[0].hold_id,
            reason=reason,
        )
        result = await client.resolve(
            held[0].hold_id,
            validated,
            reason=reason,
            principal=principal,
        )
        return {"status": result.status, "reason": result.reason}

    @router.post("/api/runs/{run_id}/cancel")
    async def run_cancel(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        principal: Any = Depends(get_principal),
        base_path: str = Depends(get_base_path),
    ) -> Any:
        """Stop the run (the engine's cancel cascade; the audit row)."""
        from taskq.workflows import cancel_workflow_run

        form = await request.form()
        raw_reason = form.get("reason")
        reason = raw_reason if isinstance(raw_reason, str) and raw_reason else None
        stopped = await cancel_workflow_run(
            pool,
            schema=schema,
            flow_id=JobId(run_id),
            reason=reason,
            principal=principal,
            acquire_timeout=pool_acquire_timeout(pool),
        )
        if stopped == 0:
            # Idempotent: an already-terminal run cancels nothing — the
            # operator hears the refusal where they land (the jobs page's
            # refused-op contract: the redirect carries the banner key).
            return _run_redirect(base_path, run_id, banner=CANCEL_NOT_APPLIED_BANNER)
        return _run_redirect(base_path, run_id)

    @router.post("/api/runs/{run_id}/nodes/{node_key}/retry")
    async def node_retry(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        node_key: str,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        principal: Any = Depends(get_principal),
        base_path: str = Depends(get_base_path),
    ) -> RedirectResponse:
        """Re-arm one terminal-failed node (the node rerun) — the
        engine's own manual-resume verb (``retry_workflow_node``):
        the failed→pending CAS + the blocked closure's re-open + the
        terminal-failed flow's re-open; the attempt ordinal continues
        (the next claim buys exactly one more attempt). No engine
        semantics are invented here — the route is the verb's audited
        HTTP face. The root key is not a node: the CAS's own
        guard refuses the run's root key — ``__flow__`` lands the
        not-applied banner like any other grantless key (the run's own
        re-run is the run-rerun's concern).

        The audit: the verb writes its own same-transaction
        ``admin_audit`` row (``workflow.retry_node``, principal + reason
        + run/node) — the same discipline the resolve/cancel routes
        carry. The refusals (the audited-refusal law): a live/unknown
        node (the CAS granted nothing) and a cancelled run (the verb's
        second-decision refusal) write their own ``admin_audit`` row
        (``refused`` + the reason) before the redirect, and land the
        named banner — the refused-op contract, never a 400 wall."""
        from taskq.workflows import WorkflowRunError, retry_workflow_node

        # The node key's shape is the door's own check: a NUL byte can
        # never ride the CAS's text bind (the encoding refusal) — an
        # audited refusal, never a 500. (Length is not the door's
        # business: a long declared key binds fine; the pointer's bound
        # is the audit leaf's own law.)
        if "\x00" in node_key:
            await _audit_rerun_refusal(
                pool,
                schema=schema,
                principal=principal,
                action="workflow.retry_node",
                target_type="workflow_node",
                target_id=f"{run_id}:{node_key}",
                run_id=str(run_id),
                reason=None,
                refusal="the node key is not a valid key",
                applied=0,
                total=1,
            )
            return _run_redirect(base_path, run_id, banner=RERUN_REFUSED_BANNER)

        async with pool.acquire() as conn:
            try:
                exists = await conn.fetchval(_RUN_EXISTS_SQL.format(schema=schema), run_id)
            except asyncpg.exceptions.UndefinedTableError:
                exists = True  # the verb's own failure is the defined answer
        if not exists:
            raise HTTPException(status_code=404, detail="Workflow run not found")
        reason = await _form_reason(request)
        try:
            reopened = await retry_workflow_node(
                pool,
                schema=schema,
                flow_id=JobId(run_id),
                node_key=node_key,
                reason=reason,
                principal=principal,
                acquire_timeout=pool_acquire_timeout(pool),
            )
        except WorkflowRunError as exc:
            await _audit_rerun_refusal(
                pool,
                schema=schema,
                principal=principal,
                action="workflow.retry_node",
                target_type="workflow_node",
                target_id=f"{run_id}:{node_key}",
                run_id=str(run_id),
                reason=reason,
                refusal=str(exc),
                applied=0,
                total=1,
            )
            return _run_redirect(base_path, run_id, banner=RERUN_REFUSED_BANNER)
        except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError):
            # The race's honest loser (the retry faces' named pair): a laggard writer's deadlock lands the
            # audited refusal row + the raced banner, never a 500 wall —
            # the same pair the cancel/resolve CLI verbs name.
            await _audit_rerun_refusal(
                pool,
                schema=schema,
                principal=principal,
                action="workflow.retry_node",
                target_type="workflow_node",
                target_id=f"{run_id}:{node_key}",
                run_id=str(run_id),
                reason=reason,
                refusal=DEADLOCK_REFUSAL,
                applied=0,
                total=1,
            )
            return _run_redirect(base_path, run_id, banner=RERUN_RACED_BANNER)
        if reopened == 0:
            await _audit_rerun_refusal(
                pool,
                schema=schema,
                principal=principal,
                action="workflow.retry_node",
                target_type="workflow_node",
                target_id=f"{run_id}:{node_key}",
                run_id=str(run_id),
                reason=reason,
                refusal="not-applied: the node is live, unknown, not terminal-failed, "
                "or the run's own root key",
                applied=0,
                total=1,
            )
            return _run_redirect(base_path, run_id, banner=RERUN_NOT_APPLIED_BANNER)
        return _run_redirect(base_path, run_id)

    @router.post("/api/runs/{run_id}/rerun")
    async def run_rerun(  # pyright: ignore[reportUnusedFunction]
        run_id: uuid.UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        principal: Any = Depends(get_principal),
        base_path: str = Depends(get_base_path),
    ) -> RedirectResponse:
        """Re-enqueue a failed run's work (the run rerun).

        The scope, stated honestly: the engine has no run-level
        re-enqueue verb — the run-key arbiter is terminal-forever (a
        fresh input, or a cancelled run, is a new run — the engine's own
        run-key-arbiter contract, and the CLI's remedy line says the same). What the
        engine does offer is the per-node manual resume
        (``retry_workflow_node``: the node's CAS re-arm + the blocked
        children's reset + the flow re-open + the exit-skipped branches'
        re-arm — each call audited in its own transaction). This route
        composes that verb over the run's terminal-failed step keys (the
        rows' census — a map's failed children share one step key, and
        the verb's CAS re-arms every failed row of the key at once). No
        engine semantics are invented: nothing here writes a row the
        verb does not.

        The partial state, named: the composition tracks the
        applied/refused counts — a refusal landing mid-composition (the
        run cancelled between calls, a verb raise) redirects with the
        partial banner ("N of M re-opened before the refusal") and the
        refusal's own audit row carries the counts, agreeing with the
        per-key rows the granted calls wrote.

        The closure walk's blindness, stated: the verb's blocked-
        closure read walks ``wf_edge`` — a run whose edge ledger the
        retention arms pruned re-opens no blocked rows (the stamps stand
        as the rows remain); the pruned-history run's rerun is
        best-effort by the rows that survive, and the page's capture
        block names the prune rather than a policy suppression.

        The refusals: nothing resumable → the not-applied banner; a
        cancelled run → the verb's second-decision refusal banner (the
        first call raises before any row moves). Both write their own
        audit row (the audited-refusal law)."""
        from taskq.workflows import WorkflowRunError, retry_workflow_node

        async with pool.acquire() as conn:
            try:
                view = await fetch_run_view(conn, schema, run_id)
            except asyncpg.exceptions.UndefinedTableError:
                view = None
        if view is None:
            raise HTTPException(status_code=404, detail="Workflow run not found")
        failed_keys = sorted({n.key for n in view.nodes if n.status == "failed"})
        reason = await _form_reason(request)
        # The two counts (the map-key retry's
        # honest census): the verb returns the rows it re-armed (a map's
        # failed children share one step key — one key's grant can move
        # several rows), so the composition tracks keys applied and rows
        # re-opened; the audit row carries both (the applied-count is no
        # longer a key count wearing a row count's clothes).
        keys_applied = 0
        rows_reopened = 0
        raced = False
        refusal: str | None = None
        try:
            for key in failed_keys:
                rows = await retry_workflow_node(
                    pool,
                    schema=schema,
                    flow_id=JobId(run_id),
                    node_key=key,
                    reason=reason,
                    principal=principal,
                    acquire_timeout=pool_acquire_timeout(pool),
                )
                if rows:
                    keys_applied += 1
                    rows_reopened += rows
        except WorkflowRunError as exc:
            refusal = str(exc)
        except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError):
            # The race's honest loser (the composition's own catch — the
            # same named pair the per-node door catches): the deadlock is
            # a refusal with the counts on the record (the half-rerun's
            # law holds for the raced loser too), never a 500 wall.
            refusal = DEADLOCK_REFUSAL
            raced = True
        if refusal is not None or keys_applied == 0:
            # The audited refusal (the audited-refusal law at the rerun door): the
            # refusal's own row — the counts on it, agreeing with the
            # per-key rows the granted calls wrote (the half-rerun is on
            # the record); the rows count rides beside the keys
            # (the map-key retry's honest census).
            await _audit_rerun_refusal(
                pool,
                schema=schema,
                principal=principal,
                action="workflow.rerun",
                target_type="workflow_run",
                target_id=str(run_id),
                run_id=str(run_id),
                reason=reason,
                refusal=refusal
                or "not-applied: no run row was resumable (no failed node, no "
                "skip-envelope row grants)",
                applied=keys_applied,
                total=len(failed_keys),
                rows=rows_reopened,
            )
        if refusal is not None:
            if keys_applied:
                # The half-rerun's honest banner: the run was
                # partly re-opened before the refusal — the operator
                # hears the counts, never a clean redirect (the audit
                # row names the refusal's kind — the race included).
                return _run_redirect(
                    base_path,
                    run_id,
                    banner=rerun_partial_banner(rows_reopened, keys_applied, len(failed_keys)),
                )
            if raced:
                # The raced loser's own banner: "the run is cancelled"
                # would lie for a deadlock — the race's loser answers the
                # raced banner (the remedy: reload, re-check, re-run).
                return _run_redirect(base_path, run_id, banner=RERUN_RACED_BANNER)
            return _run_redirect(base_path, run_id, banner=RERUN_REFUSED_BANNER)
        if keys_applied == 0:
            return _run_redirect(base_path, run_id, banner=RERUN_NOT_APPLIED_BANNER)
        return _run_redirect(base_path, run_id)
