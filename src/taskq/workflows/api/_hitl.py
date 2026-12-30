"""The HITL runtime: the hold rows, the deliver CAS, the expiry
arm, the client surface — HUMAN-IN-the-LOOP AS ROWS.

The hold's appearance is
NOTIFIABLE (the estate's pg_notify — the same channel discipline as the
cancel wake), but the notification carries the POINTER only (hold id +
run id + gate) — never the sole copy of anything: a lost notification
costs latency, never correctness (the consumer converges by polling
``client.hitl.list()`` — the SSE seq-cursor doctrine).

Validate → the row's
``'held' → 'delivered'`` CAS → the node's held-representation cleared →
the resume. Send twice = no-op: two concurrent delivers → exactly one
``delivered`` result, exactly one resume. A deliver that validates but
cannot resume (a cancelled flow, a stale epoch) = the TYPED
``DeliveryResult(status="refused", ...)`` the deliverer SEES — never a
silent drop (the smuggled
``Approval.model_construct(verdict=42)`` is refused at the boundary with
the named error, the hold SURVIVES, the worker never crashes).

RESUME-not-RETRY: a hold's resume consumes no
ladder attempts — the ledger distinguishes ``awaited`` from ``failed``;
the ladder counts ``failed`` only (the pinned matrix:
``awaited → failed → failed`` ENTERS the ladder; ``awaited →
succeeded`` never touches it). The shared-counter variant — the claim
incrementing the ladder on every claim, so 2 holds + max_attempts=3 =
terminal failure with ZERO retries — the exact pathology the
resume-not-retry law exists to prevent.

the REDACT LAW EXTENDS TO the CONTEXT (the composition's order —
chain then hook): the hold's context passes the same redact chain
before it reaches any enumeration/pubsub surface — a canary secret in
tool args must no more reach the client list than the capture row.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import UUID

import asyncpg
import structlog
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str
from taskq._json import loads as _json_loads
from taskq._sql_render import render as shared_render
from taskq.backend._protocol import ConnLike, JobId
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.exceptions import ReservedTimerNamespaceError
from taskq.obs import get_logger
from taskq.workflows._capture import redact_hold_context
from taskq.workflows._machinery import machinery_statement, machinery_transaction
from taskq.workflows._types import duration_seconds, validate_map_index_identity
from taskq.workflows.api._ctx_wait import HoldMintFencedError
from taskq.workflows.api._runner_errors import WorkflowRunError

if TYPE_CHECKING:
    from taskq.connections import CheckoutPool
    from taskq.workflows._sql import WorkflowSql

__all__ = [
    "HOLD_CHANNEL",
    "HOLD_CREATED_CHANNEL",
    "HOLD_EXPIRED_CHANNEL",
    "HOLD_RESOLVED_CHANNEL",
    "TIMER_SIGNAL_PREFIX",
    "TIMER_WAKE_SCHEMA_NAME",
    "DeliveryResult",
    "HitlClient",
    "delivery_refused",
    "refuse_reserved_timer_name",
    "register_hold",
    "register_signal_models",
    "register_timer_hold",
    "resolve_payload_fit",
    "resolve_signal_models",
    "starts_with_timer",
    "sweep_due_timers",
    "sweep_expired_signals",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The notify channel (the knock — the estate's pg_notify discipline;
#: the row is the truth, a missed message converges by polling).
HOLD_CHANNEL = "taskq_wf_holds"

#: global names, the SCHEMA rides the payload: pg_notify is per-database and
#: the schema-per-module estate shares one database across many schemas, so
#: per-schema channel names would buy nothing; the listener filters by the
#: payload's schema. . These are the typed legs ; the legacy:
#: data:`HOLD_CHANNEL` knob above keeps its pinned pointer shape. The create
#: leg's name is ``taskq_wf_hold_created`` (the hostile the first cut's
#: ``taskq_wf_hold`` sat one letter from the legacy ``taskq_wf_holds`` knob —
#: an ops typo's recipe; the rename is additive, the lane unreleased).
HOLD_CREATED_CHANNEL = "taskq_wf_hold_created"
HOLD_RESOLVED_CHANNEL = "taskq_wf_hold_resolved"
HOLD_EXPIRED_CHANNEL = "taskq_wf_hold_expired"

#: PostgreSQL refuses a ``pg_notify`` payload at 8000 bytes, and a knock
#: refused mid-tx rolls the caller's whole transaction back with it (the create
#: leg dies inside register_hold's tx). The pointer payloads are small by law;
#: this cap is the named seam where the creep dies loudly — before the wire,
#: with the law in the message — instead of PG's opaque server error after it.
NOTIFY_PAYLOAD_MAX_BYTES = 8000

#: a ``wait_until`` hold is an ordinary hold row whose ``signal_name`` carries
#: this prefix — the row is the truth (the same three-row held representation,
#: the same cancel cascade, the same answer queue), and the prefix is the only
#: thing that distinguishes the clock's hold from a human's. The faces that
#: read holds split on it by law: the expiry arm never abandons a timer hold
#: (the timer's deadline pass is the wake — the inverted face), the hitl
#: enumeration never lists one (a timer is not a human's decision), and the
#: display surfaces (the run explorer, the CLI's holds panel) show it as a
#: timer — the reserved prefix is the record's own voice.
TIMER_SIGNAL_PREFIX = "__timer__"

#: The timer hold's payload-schema key (the wake's declared contract —
#: the strict fit at the resolve boundary refuses any hand-delivered
#: payload, so the clock stays the only resolver).
TIMER_WAKE_SCHEMA_NAME = "TimerWake"


# ── the signal model catalog (the typed door's runtime registry) ────────
# The deliver path's boundary validates the payload against the wait
# site's declared models (the unknown-field refusal's fix) — but the wait site is
# body code: the classes exist only where the body ran. The catalog is
# process-local registration with a durable fallback: the process that ran the
# wait site registers the models (every process in the fleet carries the
# same definitions, so a resolve in this process validates); a cold
# process falls back to the hold row's own ``payload_schema`` (the
# models' JSON schemas — durable, read by :func:`_fits_by_schema`).

_SignalModels = tuple[
    tuple[type[BaseModel], ...], Callable[[dict[str, object]], type[BaseModel]] | None
]

_signal_models: dict[tuple[str, str, str], _SignalModels] = {}


def register_signal_models(
    workflow_name: str,
    node_key: str,
    signal_name: str,
    models: tuple[type[BaseModel], ...],
    discriminator: Callable[[dict[str, object]], type[BaseModel]] | None = None,
) -> None:
    """The wait site's declared models enter the catalog (keyed by the
    workflow + node + signal identity — the hold row's own coordinates).
    Idempotent: a re-run of the same wait site re-registers the same
    models (the re-execution doctrine)."""
    _signal_models[(workflow_name, node_key, signal_name)] = (models, discriminator)


def resolve_signal_models(
    workflow_name: str | None,
    node_key: str,
    signal_name: str,
) -> _SignalModels | None:
    """The declared models for one hold's coordinates — ``None`` when
    this process never ran the wait site (the caller falls back to the
    row's ``payload_schema``)."""
    if not workflow_name:
        return None
    return _signal_models.get((workflow_name, node_key, signal_name))


def _model_fits(model: type[BaseModel], payload: dict[str, object]) -> bool:
    """Does *payload* fit one declared model, STRICTLY (by SHAPE, never
    by declaration order — the unknown-field refusal's rule): no unknown-field
    coercion (a key the model does not declare fails the fit — the
    all-optional ``Lenient`` door cannot swallow a strict member's
    delivery), every required field present and validatable."""
    allowed: set[str] = set()
    for name, field_info in model.model_fields.items():
        allowed.add(name)
        if field_info.alias is not None:
            allowed.add(field_info.alias)
    if not set(payload) <= allowed:
        return False
    try:
        model.model_validate(payload)
    except Exception:
        return False
    return True


def _fits_by_schema(payload: object, schema: object) -> bool:
    """The COLD-PROCESS fallback fit: the payload against one model's
    JSON schema (the durable ``payload_schema``). A conservative
    structural check — required fields present, unknown fields refused,
    primitive types checked; a schema the check cannot read (nested
    ``$defs``, ``anyOf``) FITS (never a false refusal — the class-loaded
    path validates fully)."""
    if not isinstance(schema, dict) or not isinstance(payload, dict):
        return True  # cannot judge — refuse nothing on a guess
    if "$defs" in schema or "anyOf" in schema or "allOf" in schema:
        return True
    properties = schema.get("properties")  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]  # Why: the jsonb walk's boundary — the schema is the row's decoded jsonb; the isinstance guard below is the runtime shape check.
    if not isinstance(properties, dict):
        return True
    # The Any-contract walk (the estate's house shape): every branch
    # asserts the runtime shape it consumes; each use of an Unknown
    # member carries the targeted ignore with the Why.
    properties_doc = cast("dict[str, object]", properties)
    payload_doc = cast("dict[str, object]", payload)
    if any(key not in properties_doc for key in payload_doc):
        return False  # strict: no unknown-field coercion
    required = schema.get("required", [])  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]  # Why: the same jsonb walk.
    if isinstance(required, list):
        required_doc = cast("list[object]", required)
        if any(key not in payload_doc for key in required_doc):
            return False
    for key, value in payload_doc.items():
        spec = properties_doc.get(key)
        if not isinstance(spec, dict):
            continue
        declared = spec.get("type")  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]  # Why: the same jsonb walk.
        if declared == "string" and not isinstance(value, str):
            return False
        if declared == "integer" and (not isinstance(value, int) or isinstance(value, bool)):
            return False
        if declared == "number" and (isinstance(value, bool) or not isinstance(value, int | float)):
            return False
        if declared == "boolean" and not isinstance(value, bool):
            return False
        if declared == "array" and not isinstance(value, list):
            return False
        if declared == "object" and not isinstance(value, dict):
            return False
    return True


def resolve_payload_fit(
    models: tuple[type[BaseModel], ...],
    payload: object,
    discriminator: Callable[[dict[str, object]], type[BaseModel]] | None = None,
) -> type[BaseModel]:
    """The payload is
    validated against EACH declared model (strict —
    :func:`_model_fits`); the models that fit are the candidates.
    EXACTLY one must fit — it is returned. ZERO fits → the typed
    :class:`taskq.exceptions.SignalPayloadError`; MORE than one → the
    typed :class:`taskq.exceptions.SignalPayloadAmbiguousError` UNLESS
    the gate declared an explicit *discriminator* (its pick must be one
    of the fitting candidates — a discriminator naming a non-fitting
    model is the same refusal). Declaration ORDER decides nothing."""
    from taskq.exceptions import SignalPayloadAmbiguousError, SignalPayloadError

    if not isinstance(payload, dict):
        raise SignalPayloadError(
            f"the delivered payload is {type(payload).__name__!r}, not an "
            "object — the declared models "
            f"({[m.__name__ for m in models]}) validate objects"
        )
    payload_doc = cast("dict[str, object]", payload)  # pyright: ignore[reportUnknownVariableType]  # Why: the delivered payload is the row's jsonb — the isinstance guard above is the runtime shape check (the Any-contract walk's boundary).
    fitting = [m for m in models if _model_fits(m, payload_doc)]
    if len(fitting) == 1:
        return fitting[0]
    names = [m.__name__ for m in models]
    if not fitting:
        raise SignalPayloadError(
            f"the delivered payload validates against NONE of the wait's "
            f"declared models ({names}) — the delivery is refused, the "
            "hold SURVIVES (the typed door's runtime boundary)"
        )
    if discriminator is not None:
        chosen = discriminator(payload_doc)
        if chosen in fitting:
            return chosen
        raise SignalPayloadAmbiguousError(
            f"the payload fits {len(fitting)} declared models ({names}) "
            f"and the hold's discriminator picked {chosen.__name__!r}, "
            "which is not one of them — the delivery is refused"
        )
    raise SignalPayloadAmbiguousError(
        f"the delivered payload fits {len(fitting)} declared models "
        f"({names}) and the hold declared no discriminator — narrowing by "
        "declaration order is the rejected mis-narrowing; declare a "
        "discriminator on the wait site or deliver an unambiguous shape"
    )


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    """The typed delivery verdict the deliverer sees (deliver-no-drop):
    ``delivered`` means the resume fired; ``no-op`` means already resolved
    (the CAS lost to an earlier deliver, so the effect is exactly-once);
    ``refused`` means the payload validated but nothing resumable is there,
    and the hold survives on a refused delivery's stale-epoch arm."""

    status: Literal["delivered", "no-op", "refused"]
    reason: str | None = None


def delivery_refused(reason: str) -> DeliveryResult:
    """The refused verdict's constructor (the named shape)."""
    return DeliveryResult(status="refused", reason=reason)


async def _resume_refusal_reason(conn: ConnLike, schema: str, node_id: str | None) -> str:
    """The refused delivery's TRUE cause, read from the row the resume missed.

    The resume's gate is ``AND status = 'pending'``: a node the flow is
    CURRENTLY RUNNING matches nothing while the flow is alive, so naming "the
    flow died" for that shape sends the responder to abandon or re-run a live
    run. The held hold's answer is already committed and replays from the
    queue; the row simply is not claimable yet.

    The dead-flow wording survives only for a row that is GONE, or a node whose
    flow is actually terminal — the shape the original message was written for.
    A NULL flow status (a malformed/absent ``metadata.flow_id``, or a root row
    that is gone) is not proof of death, so it reports the node's own state
    instead: the cast is fail-isolated and never raises."""
    if node_id is None:
        return (
            "the held node is not resumable (the hold's node row was not found by "
            "its stamp — a cleared stamp, or a corrupted metadata.flow_id; the "
            "answer is recorded and stands)"
        )
    row = await conn.fetchrow(
        _render(
            # The flow link's cast is fail-isolated: a malformed/absent
            # ``flow_id`` must not turn a typed refusal into an exception.
            "SELECT j.status AS node_status, j.claim_epoch AS claim_epoch, "
            "f.status AS flow_status FROM {schema}.jobs j "
            "LEFT JOIN {schema}.jobs f ON f.id = CASE "
            "WHEN j.metadata->>'flow_id' ~* "
            "'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' "
            "THEN (j.metadata->>'flow_id')::uuid END "
            "WHERE j.id = $1",
            schema,
        ),
        node_id,
    )
    if row is None:
        return "the held node is not resumable (the flow died)"
    flow_status = row["flow_status"]
    if flow_status is not None and flow_status in TERMINAL_STATUSES:
        return "the held node is not resumable (the flow died)"
    node_status = str(row["node_status"])
    flow_part = (
        f"its flow is {flow_status!r}"
        if flow_status is not None
        else "its flow status is unreadable (metadata.flow_id)"
    )
    return (
        f"the held node is not resumable (the node row is {node_status!r} under "
        f"claim epoch {int(row['claim_epoch'])} while {flow_part}; the answer is "
        "recorded and the run resumes once the row is claimable)"
    )


# ── the statements (named constants — the schema is the only
#    interpolation, validated via require_schema; values all $N-bound) ──

_HOLD_INSERT_SQL = """\
INSERT INTO {schema}.wf_signals
    (id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id,
     payload, payload_schema, status, expires_at)
VALUES ($1, $2, $3, $4, $5, $6::bigint, $7, $8::jsonb, $9::jsonb, 'held', $10)
RETURNING created_at
"""

# the claim fence's park: the running row at THIS claim's epoch, and no
# cancel mark. A cooperative cancel leaves `status='running'` and stamps
# `metadata.cancel_phase` (and, normally, the `cancel_phase` column), so the
# mark legs are what refuse a cancelled run's mint — the same predicate the
# finalize/deferral doors carry (`_sql_finalize.py`). A miss is a fenced
# mint: nothing is written, nothing is announced.
_HOLD_HOLD_NODE_SQL = """\
UPDATE {schema}.jobs
SET status = 'pending',
    assignment_routed = true,
    locked_by_worker = NULL,
    lock_expires_at = NULL,
    -- The node is parking into a hold: the claim that carried the
    -- caller-held-page mark is ending, so the mark goes with it (its only
    -- spenders are the holder's next renewal and the reclaim's one-lease
    -- grant, neither of which can see this episode again).
    metadata = (metadata - 'wf_caller_emit_hold') || $2::jsonb,
    scheduled_at = COALESCE($3::timestamptz, scheduled_at),
    budget_paused = CASE WHEN metadata @> '{"kind": "loop"}'::jsonb THEN true ELSE budget_paused END
WHERE id = $1
  AND status = 'running'
  AND claim_epoch = $4::bigint
  AND cancel_phase = 0
  AND NOT metadata ? 'cancel_phase'
RETURNING id
"""

_DELIVER_CAS_SQL = """\
UPDATE {schema}.wf_signals
SET status = 'delivered',
    payload = $3::jsonb,
    resolved_at = clock_timestamp()
WHERE id = $2
  AND workflow_id = $1
  AND status = 'held'
RETURNING node_key, signal_name, call_id
"""

_DELIVER_RESUME_SQL = """\
UPDATE {schema}.jobs
SET metadata = metadata - 'hold' - 'held_signal',
    scheduled_at = now(),
    budget_paused = false
WHERE id = $1
  AND status = 'pending'
RETURNING id
"""

# the hold id the register stamped into the node's metadata — one hold, one
# node. The pre-fix lookup matched `metadata ? 'hold'` alone, which every
# holding sibling satisfied: a resolve woke an arbitrary one (the map siblings'
# shared step key made the match ambiguous). The flow link's cast is
# fail-isolated (the same CASE guard as `_resume_refusal_reason`): a corrupted
# `metadata.flow_id` makes this lookup find NO node — a typed refusal — instead
# of raising an asyncpg cast error on the deliver path.
_HELD_NODE_BY_HOLD_SQL = """\
SELECT id FROM {schema}.jobs WHERE step_key = $1 \
AND CASE WHEN (metadata->>'flow_id') ~*
  '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
  THEN (metadata->>'flow_id')::uuid END = $2::uuid \
AND metadata->>'hold' = $3 \
"""

_LIST_SQL = """\
SELECT id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id,
       payload, payload_schema, status, created_at, expires_at
FROM {schema}.wf_signals
WHERE workflow_id = $1
  AND status = 'held'
  -- THE TIMER'S EXCLUSION: the HITL enumeration lists the
  -- pending HUMAN decisions — a timer hold is the clock's, the
  -- reserved prefix is its mark (the wake fires itself).
  AND NOT starts_with(signal_name, '__timer__')
ORDER BY id
"""

_GET_SQL = """\
SELECT id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id,
       payload, payload_schema, status, created_at, expires_at, resolved_at
FROM {schema}.wf_signals
WHERE id = $1
"""

_HOLD_AWAITED_LEDGER_SQL = """\
UPDATE {schema}.wf_step_ledger
SET status = 'awaited'
WHERE id = $1
  AND status = 'running'
RETURNING id
"""

_CANCEL_RUN_SIGNALS_SQL = """\
UPDATE {schema}.wf_signals
SET status = 'cancelled', resolved_at = clock_timestamp()
WHERE workflow_id = $1
  AND status = 'held'
RETURNING id
"""

_EXPIRY_SWEEP_SQL = """\
WITH expired AS MATERIALIZED (
    SELECT id, workflow_id, node_key, signal_name, hold_epoch, call_id, expires_at
    FROM {schema}.wf_signals
    WHERE status = 'held'
      AND expires_at IS NOT NULL
      -- STABLE selection bound: statement_timestamp() is one instant for
      -- the whole statement, so the deadline is a constant the planner can
      -- use as a scan bound (a VOLATILE clock_timestamp() has to be
      -- re-checked per row instead - the timer arm's statement, whose
      -- partial-index scan is pinned in tests/test_index_audit.py, measures
      -- the difference). The write stamps below keep clock_timestamp(): the
      -- recorded instant is each row's own resolution time.
      AND expires_at <= statement_timestamp()
      -- THE TIMER'S EXCLUSION (the inverted face): a timer
      -- hold's deadline pass is THE WAKE, never the fail-close; the
      -- expiry arm (the 'abandoned' state, the Expired member) is the
      -- HUMAN hold's face and may never touch the reserved prefix —
      -- the timer arm (sweep_due_timers) owns the clock's holds.
      AND NOT starts_with(signal_name, '__timer__')
    ORDER BY id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE {schema}.wf_signals s
SET status = 'abandoned', resolved_at = clock_timestamp()
FROM expired e
WHERE s.id = e.id
RETURNING s.id, s.workflow_id, s.node_key, s.signal_name, s.expires_at
"""


def _render(template: str, schema: str) -> str:
    """One hold statement's render (the shared render's substitution:
    the validated schema identifier, ``{schema}`` the only token)."""
    return shared_render(template, schema)


async def _broadcast(conn: ConnLike, channel: str, payload: dict[str, object]) -> None:
    """One ``pg_notify`` executed on the
    CALLER'S connection, inside the caller's transaction — the leg is
    transactional by construction: PG delivers a NOTIFY only when its
    transaction COMMITS, so a rolled-back hold-create (or a losing
    resolve CAS) is SILENT (a rolled-back hold-create delivers nothing; a
    rolled-back RESOLVE the same). The payload carries the schema (the channels are
    global — the listener filters by it) and the POINTER only, never
    the sole copy of anything (the row is the truth). the SIZE CAP
    (P9): a payload at/over :data:`NOTIFY_PAYLOAD_MAX_BYTES` is refused
    here — loudly, before the wire: PG's own refusal would land
    mid-tx and roll the caller's transaction back with an opaque
    server error; the pointer law's creep dies at this seam instead."""
    text = dumps_jsonb_str(payload)
    if len(text.encode()) >= NOTIFY_PAYLOAD_MAX_BYTES:
        raise ValueError(
            f"the {channel} payload is {len(text.encode())} bytes — at or over the "
            f"{NOTIFY_PAYLOAD_MAX_BYTES}-byte pg_notify cap: the broadcast carries THE "
            "POINTER only (the row is the truth), and a knock refused by PG mid-tx "
            "would roll the caller's transaction back with it. The pointer law's "
            "creep dies here — shrink the payload, never grow the broadcast"
        )
    await conn.execute("SELECT pg_notify($1, $2)", channel, text)


def _as_hold_id(hold_id: JobId | str) -> JobId:
    """The id's canonical form (the uuid column → JobId; a str handle
    round-trips through the UUID parse)."""
    return hold_id if isinstance(hold_id, UUID) else JobId(UUID(str(hold_id)))


def starts_with_timer(signal_name: str) -> bool:
    """The reserved prefix's one comparison (the timer hold's mark): the
    boundary's refusal leg and the sweep arms' exclusions all
    read THIS predicate's law (the SQL arms inline the same prefix)."""
    return signal_name.startswith(TIMER_SIGNAL_PREFIX)


def refuse_reserved_timer_name(name: str, *, mint: str) -> None:
    """E27 — the RESERVED NAMESPACE AT the MINT (the timer hardening's
    fix 1): a HAND-facing mint may not name a hold inside the durable
    timer's reserved ``__timer__`` prefix. A payload model named
    ``__timer__Approval`` (or a ``wait_until`` key beginning with the
    prefix) would mint a hold every reader mis-identifies as the
    CLOCK's — invisible to ``HitlClient.list()``, unanswerable (the
    boundary refuses every hand delivery as a timer forgery), never
    fail-closing (the expiry arm never abandons the prefix), and fired
    at the deadline into a ``SignalPayloadError`` death (the wake cannot
    fit a human payload model). The refusal is at the MINT — no row is
    written — and NAMES the fix. The timer's own mint
    (:func:`register_timer_hold`) composes this prefix by construction
    and never passes through here."""
    if starts_with_timer(name):
        raise ReservedTimerNamespaceError(
            f"E27-reserved-timer-prefix: {mint} refuses to mint a hold named "
            f"{name!r} — the __timer__ prefix is the DURABLE TIMER's reserved "
            "namespace, and a hold named inside it is a hold every reader "
            "mis-identifies as the clock's: invisible to HitlClient.list(), "
            "unanswerable (the resolve boundary refuses every hand delivery as "
            "a timer forgery), never fail-closing (the expiry arm never "
            "abandons the prefix), and fired at the deadline into a "
            "SignalPayloadError death (the wake cannot fit a human payload "
            f"model). THE FIX: rename the payload model to drop the {TIMER_SIGNAL_PREFIX!r} "
            "prefix (and choose a wait_until key outside it) — the reserved "
            "namespace is the clock's alone"
        )


# ── the hold registration (the wait site's door) ────────────────────────


async def mark_awaited(conn: ConnLike, schema: str, ledger_id: JobId) -> None:
    """RESUME-not-RETRY's ledger face: the CURRENT attempt's ledger row
    records ``awaited`` — the hold's resume consumes no ladder attempts
    (the ladder counts ``failed`` only). The claim's own row is the
    record (an INSERT here would collide with the claim's arbiter key —
    the UniqueViolation the pins reject). The genuine running→awaited
    transition preserves ``updated_at``: that instant is the claim's
    ownership token, and only a real ledger re-claim may re-stamp it.
    Replaying the wait against an already-awaited row is consequently a
    no-op, not a new claim."""
    await conn.execute(_render(_HOLD_AWAITED_LEDGER_SQL, schema), ledger_id)


async def reassert_hold(
    conn: ConnLike,
    *,
    schema: str,
    node_id: JobId,
    hold_id: JobId,
    signal_name: str,
    expires_at: datetime | None,
    claim_epoch: int,
) -> bool:
    """A re-entered wait's half of the held representation: the body found
    its own standing hold, so the node is parked onto it exactly as the mint
    parked it (pending, unlocked, the stamp, the hold's deadline, a loop's
    budget paused). Claim-fenced: a row that already rests held, or that a
    newer claim now runs (a stale body whose lease lapsed), matches nothing.
    A delivery that lands between the caller's standing-hold read and this
    park leaves a dead stamp; the leader's hold-stamp reconcile (and the
    dev driver's own tick) clears it.

    Returns whether the park landed (``True``) or missed (``False``). A miss
    wrote nothing — the row belongs to a newer claim — so the caller must
    unwind as :class:`HoldMintFencedError`, never as ``NodeHeldError``: the
    same disposition the fresh mint takes for the identical miss.

    ``claim_epoch`` is required and must be positive: at 0 the fence
    (``claim_epoch = $4``) matches no executing row — both claim doors grant
    at least 1 — so the park would silently write nothing while the caller
    asserts the row is held. An unsupplied epoch is a loud defect."""
    if claim_epoch <= 0:
        raise WorkflowRunError(
            f"reassert_hold on node {node_id} (hold {hold_id}) was handed "
            f"claim_epoch={claim_epoch!r}: an executing claim's epoch is at least 1 "
            "(both claim doors increment it). The fence would match nothing and "
            "leave the row running with nothing executing it; pass the claim's "
            "granted epoch."
        )
    parked = await conn.fetchval(
        _render(_HOLD_HOLD_NODE_SQL, schema),
        node_id,
        dumps_jsonb_str({"hold": str(hold_id), "held_signal": signal_name}),
        expires_at,
        claim_epoch,
    )
    if parked is None:
        logger.debug(
            "wf-hold-reassert-fenced",
            node_id=str(node_id),
            hold_id=str(hold_id),
            claim_epoch=claim_epoch,
        )
        return False
    return True


async def register_hold(
    conn: ConnLike,
    *,
    schema: str,
    workflow_id: JobId,
    node_id: JobId,
    node_key: str,
    signal_name: str,
    hold_epoch: int,
    call_id: str,
    payload_schema: dict[str, object] | None,
    timeout_s: timedelta | float | None,
    context: dict[str, object] | None = None,
    redact: Callable[[str], str] | None = None,
    expires_at: datetime | None = None,
    map_index: int | None = None,
    claim_epoch: int,
    operation: str = "hold register",
) -> JobId:
    """Register one hold: a NEW epoch mints a NEW row (multi-hold — the
    same signal name can hold again; the stale-payload dragon dies
    here); the node takes the HELD REPRESENTATION (``pending`` +
    ``scheduled_at`` = deadline + the signal row as truth — the worker
    releases, no slot held); a LOOP node's budget PAUSES (the wall is
    blind while the loop waits on a human).

    The
    unresolved-uniqueness arbiter is
    ``(workflow_id, node_key, signal_name, COALESCE(map_index, -1),
    hold_epoch)`` — MAP SIBLINGS of one source hold CONCURRENTLY as
    DISTINCT rows (the per-item approval — the natural
    moderation/approval pipeline shape — is the machinery's own shape,
    never a workaround). A plain step's hold carries ``map_index=None``
    and keeps the pre-fix identity exactly. The resume addresses the
    hold's own node by the hold id stamped into that node's metadata —
    one hold, one node, one resume; a resolve can never wake a
    sibling. The identity's type/lower-bound half of the contract is
    enforced HERE (the authoring doors own the schema's upper bound): a
    bool, float, string or negative index is refused typed before the
    INSERT, so a caller-supplied ``-1`` can never alias the sentinel's
    own arbiter key.

    the CONTEXT RIDES the INSERT'S own TRANSACTION (the crash-window fix
    — the crash-window's closure): reason/tool/args pass the redact
    pipeline (chain → the token-head pass → the workflow's hook,
    :func:`redact_hold_context`) and land in the same tx as the hold's
    insert — no second statement after the commit and no context-less
    hold. The built-in masks run before the insert; the custom hook's
    returned values persist and must preserve them.

    the LOOP'S BUDGET PAUSE IS DERIVED, never ARGUED (the accept-and-
    ignore hunt's fix): register_hold once took ``is_loop_node=`` — the
    caller's belief — and the INSERT ignored it: the pause rode the SQL's
    own marker (``metadata @> '{"kind": "loop"}'``), the row's KIND
    deciding. The kwarg was the accepted-and-ignored class exactly (a
    param consumed by nothing, its promise kept by something else); the
    param is GONE — the row's own kind marker is the only voice, and the
    held-loop pause's pins exercise the behavior on the row's kind.

    the CONTRACT IS MANDATORY (the untyped-door class,
    the mint's half): ``payload_schema`` must carry at least one declared
    model — a contract-less hold is the audit hole (any payload delivers
    to it from a fresh process), so the mint REFUSES one. The boundary
    additionally refuses any legacy row that predates the law (the
    migration backfilled those to the explicit no-contract marker).

    ``claim_epoch`` is required and must be positive: the park's fence
    (``claim_epoch = $4``) admits only the claim that holds the running
    row, and both claim doors grant at least 1. A mint whose park matches
    nothing raises :class:`HoldMintFencedError` INSIDE the transaction —
    the park runs first, so the signal insert and the broadcast are
    skipped entirely (never executed, never emitted), and a stale
    execution can never park a successor's row or leave a hold no node
    stands on. The park runs BEFORE the insert so a concurrent mint's
    arbiter collision can never be mistaken for this claim's fence.

    *timeout_s* is the RELATIVE arm —
    the DB clock's now plus the seconds (the law: the wait site's
    value arms the sweep); *expires_at* is the ABSOLUTE arm — the
    instant rides through UNCHANGED, the DB clock never re-bases it
    (the durable timer's datetime face). Exactly one meaning survives:
    the absolute wins when both arrive (the timer mint is the only
    caller that pairs them, and it never does)."""
    if not payload_schema:
        raise TypeError(
            "register_hold requires a non-empty payload_schema — a hold "
            "without a declared contract is the audit hole (the typed "
            "door refuses to mint one)"
        )
    if claim_epoch <= 0:
        raise WorkflowRunError(
            f"register_hold on node {node_id} (hold {signal_name!r}) was handed "
            f"claim_epoch={claim_epoch!r}: an executing claim's epoch is at least 1 "
            "(both claim doors increment it). The fence would match nothing and "
            "the mint would report a stale claim as held; pass the claim's "
            "granted epoch."
        )
    if map_index is not None:
        validate_map_index_identity(map_index)
    hold_id = JobId(new_uuid())
    deadline = await machinery_statement(
        _deadline_expr(conn, timeout_s, expires_at=expires_at),
        operation=f"{operation} deadline",
    )
    # the masked dict is the insert's payload (a mask that broke the JSON shape
    # degrades to the masked text record — the operator still reads a scrubbed
    # row).
    payload_doc: dict[str, object] = {}
    if context is not None and any(value is not None for value in context.values()):
        masked = redact_hold_context(
            {k: v for k, v in context.items() if v is not None}, redact=redact
        )
        try:
            parsed = _json_loads(dumps_jsonb_str(masked))
        except Exception:  # pragma: no cover - dumps just produced the text
            parsed = None
        payload_doc: dict[str, object] = (
            cast("dict[str, object]", parsed)  # pyright: ignore[reportUnknownVariableType]  # Why: the masked context's own jsonb round-trip — the walk's boundary.
            if isinstance(parsed, dict)
            else {"context": dumps_jsonb_str(masked)}
        )
    async with machinery_transaction(conn, operation=operation):
        # the held representation + the held marker FIRST: the claimable
        # query's exclusion (the worker releases the slot) is the claim-fenced
        # conditional write, so a body whose lease lapsed — or whose node a
        # concurrent resume/cancel already moved — matches nothing and the
        # whole mint unwinds. Running it before the insert keeps a sibling's
        # arbiter collision from masquerading as this claim's fence, and
        # follows the jobs → wf_signals lock order the deliver, resolve,
        # abandon and cancel doors already hold.
        parked = await machinery_statement(
            conn.fetchval(
                _render(_HOLD_HOLD_NODE_SQL, schema),
                node_id,
                dumps_jsonb_str({"hold": str(hold_id), "held_signal": signal_name}),
                deadline,
                claim_epoch,
            ),
            operation=f"{operation} park",
        )
        if parked is None:
            # the fenced mint: the row this execution claimed now belongs to
            # someone else (or already rests held). Nothing may stand behind
            # it — the transaction rolls back the park and skips the insert
            # and the announce entirely.
            logger.info(
                "wf-hold-mint-park-missed",
                kind="wf_hold_mint_park_missed",
                flow_id=str(workflow_id),
                node_id=str(node_id),
                attempted_hold_id=str(hold_id),
                signal_name=signal_name,
                claim_epoch=claim_epoch,
            )
            raise HoldMintFencedError(node_id=node_id, claim_epoch=claim_epoch)
        created_at = await machinery_statement(
            conn.fetchval(
                _render(_HOLD_INSERT_SQL, schema),
                hold_id,
                workflow_id,
                node_key,
                signal_name,
                hold_epoch,
                map_index,
                call_id,
                dumps_jsonb_str(
                    payload_doc
                ),  # the payload arrives at deliver (deliver-no-drop); the context is redacted here
                dumps_jsonb_str(payload_schema) if payload_schema else None,
                deadline,
            ),
            operation=f"{operation} insert",
        )
        # transactional: the NOTIFY rides this tx, so a rolled-back hold-create
        # is silent; the payload carries the schema + the pointer, never the
        # payload. . the timer's exclusion: this leg is the approval broadcast
        # — a timer hold is not an approval, and announcing one here surfaced
        # the clock's hold as a pending human decision on every SSE/cowork-UI
        # consumer. The timer's faces that want the mint's news announce it
        # themselves (the wake's resolved leg fires at the deadline); the
        # pending surfaces (the listener's backfill, HitlClient.list) split on
        # the same prefix.
        if not starts_with_timer(signal_name):
            await machinery_statement(
                _broadcast(
                    conn,
                    HOLD_CREATED_CHANNEL,
                    {
                        "schema": schema,
                        "flow_id": str(workflow_id),
                        "run_id": str(workflow_id),
                        "hold_id": str(hold_id),
                        "signal": signal_name,
                        "node_key": node_key,
                        "created_at": created_at.isoformat(),
                    },
                ),
                operation=f"{operation} notify",
            )
    return hold_id


async def _deadline_expr(
    conn: ConnLike, timeout_s: timedelta | float | None, *, expires_at: datetime | None = None
) -> Any:
    """The deadline FROM PG'S CLOCK (the DB-clock doctrine): None → NULL
    (the explicit eternal wait — the W1 warning's subject). The TIMER'S
    ABSOLUTE FACE: *expires_at* given → the instant rides through
    UNCHANGED — the DB clock never re-bases it (the body asked for a
    datetime; the row stores that datetime; the float face keeps the
    relative arm whose base is the DB's own now)."""
    if expires_at is not None:
        return expires_at
    timeout_s = duration_seconds(timeout_s)
    if timeout_s is None:
        return None
    return await conn.fetchval(
        "SELECT now() + ($1::double precision * interval '1 second')", timeout_s
    )


# ── the durable timer (the hold whose resolver is the clock) ──────


async def register_timer_hold(
    conn: ConnLike,
    *,
    schema: str,
    workflow_id: JobId,
    node_id: JobId,
    node_key: str,
    signal_name: str,
    hold_epoch: int,
    absolute: datetime | None,
    relative: float | None,
    payload_schema: dict[str, object],
    map_index: int | None = None,
    claim_epoch: int,
) -> JobId:
    """The TIMER hold's mint: the same hold machinery as the human
    hold (``register_hold`` — the held representation, the create
    broadcast, the redact-free context), with exactly one deadline face
    given: *absolute* (the body's datetime — it rides through
    UNCHANGED, the DB clock never re-bases it) or *relative* (the
    float seconds — the DB clock's own now is the base). The row's
    ``expires_at`` IS the wake's ``scheduled`` stamp (the fire reads
    it back — the receipt and the row cannot disagree). The hold
    identity carries the MAP INDEX (the map-index fix, the
    merge-order ruling's timer leg): a timer inside a map item mints
    EACH sibling its own row — the clock never collides across
    siblings."""
    if (absolute is None) == (relative is None):
        raise TypeError(
            "register_timer_hold takes exactly one deadline — the absolute "
            "instant (the body's datetime) or the relative seconds (the DB "
            "clock's base), never both and never neither"
        )
    return await register_hold(
        conn,
        schema=schema,
        workflow_id=workflow_id,
        node_id=node_id,
        node_key=node_key,
        signal_name=signal_name,
        hold_epoch=hold_epoch,
        call_id=f"timer:{new_uuid()}",
        payload_schema=payload_schema,
        timeout_s=relative,
        expires_at=absolute,
        map_index=map_index,
        claim_epoch=claim_epoch,
    )


# ── the deliver CAS (the reply door) ────────────────────────────────────

_RESOLVE_CAS_SQL = """\
UPDATE {schema}.wf_signals
SET status = 'delivered',
    payload = $2::jsonb,
    resolved_at = clock_timestamp()
WHERE id = $1
  AND status = 'held'
RETURNING workflow_id, node_key, signal_name, call_id
"""

# the operator-abandon CAS: the same 'held' → 'abandoned' transition the
# expiry sweep writes, plus the door marker ('abandoned_by': 'operator')
# and the operator's reason, merged onto the row's existing payload jsonb
# (the migrations are frozen — no schema change; the marker is the only
# thing that tells the operator door from the timeout door: a
# marker-less abandoned row reads as the sweep's). the merge preserves
# the declared context keys: the operator's reason lands under
# 'abandon_reason', never over the wait's declared 'reason' (writing the
# 'reason' key directly would clobber the declared context — by the
# operator's text, or by JSON null when the operator gave none). the
# wait/door readers read only 'abandoned_by'; the audit row still
# carries the operator's reason.
_ABANDON_CAS_SQL = """\
UPDATE {schema}.wf_signals
SET status = 'abandoned',
    resolved_at = clock_timestamp(),
    payload = COALESCE(payload, '{}'::jsonb) || jsonb_build_object(
        'abandoned_by', 'operator',
        'abandon_reason', $2::text
    )
WHERE id = $1
  AND status = 'held'
RETURNING workflow_id, node_key, signal_name, call_id
"""

_HOLD_FOR_BOUNDARY_SQL = """\
SELECT workflow_id, node_key, signal_name, payload_schema, status
FROM {schema}.wf_signals
WHERE id = $1
"""

_WORKFLOW_NAME_SQL = """\
SELECT metadata->>'workflow' FROM {schema}.jobs WHERE id = $1
"""


async def _boundary_verdict(
    pool: CheckoutPool,
    *,
    schema: str,
    hold_id: JobId,
    payload: object,
) -> tuple[str | None, str | None]:
    """The hold's
    DECLARED models validate the payload — BY SHAPE, never by
    declaration order — before anything consumes the hold. Returns the
    pair (the refusal's REASON — a typed-face string naming WHY — when
    the payload must be refused, ``None`` when it may pass; and the
    FITTED MODEL'S NAME — the verdict's declared kind, the broadcast
    leg's ``verdict_kind``, ``None`` on a refusal or when nothing
    resolved). The models resolve from
    the signal-model catalog (this process ran the wait site); a cold
    process falls back to the row's own
    ``payload_schema`` (the durable JSON schemas). A hold that is not
    ``'held'`` validates NOTHING here — the CAS owns that refusal (the
    stale arm)."""
    from taskq.exceptions import SignalPayloadAmbiguousError, SignalPayloadError

    async with pool.acquire() as conn:
        row = await conn.fetchrow(_render(_HOLD_FOR_BOUNDARY_SQL, schema), hold_id)
        if row is None or row["status"] != "held":
            return None, None  # the CAS owns the stale/cancelled arm's refusal
            # a hold under the reserved prefix is the clock's — no hand delivers to
        # it, whatever the payload's shape (a well-formed forgery of the wake's
        # schema included). The hold survives the refusal; the sweep's timer
        # arm fires the real wake.
        if row["signal_name"] and starts_with_timer(row["signal_name"]):
            return (
                "this hold is a DURABLE TIMER (the reserved __timer__ "
                "prefix): the clock resolves it — no hand delivers the "
                "wake. The hold SURVIVES; the timer arm fires at the "
                "deadline (HitlClient: the wake is not a human's to "
                "deliver)",
                None,
            )
        workflow_name = await conn.fetchval(_render(_WORKFLOW_NAME_SQL, schema), row["workflow_id"])
    resolved = resolve_signal_models(workflow_name, row["node_key"], row["signal_name"])
    if resolved is not None:
        models, discriminator = resolved
        try:
            fitted = resolve_payload_fit(models, payload, discriminator)
        except (SignalPayloadError, SignalPayloadAmbiguousError) as exc:
            return str(exc), None
        return None, fitted.__name__
        # the durable payload_schema's structural fit (per declared model, by
    # shape; exactly one must fit).
    schema_ref = row["payload_schema"]
    schema_doc = _json_loads(schema_ref) if isinstance(schema_ref, str) else schema_ref
    if not isinstance(schema_doc, dict) or not schema_doc:
        # a hold with no declared contract is the audit hole — any payload
        # would deliver on the audit-sensitive action, and the door's teeth
        # would depend on which process asks. There is no honest delivery for
        # an undeclared hold: the loud typed refusal, the hold survives; the
        # operator re-runs the flow on the current code (the wait site mints a
        # declared hold — payload_schema is mandatory at hold time, the
        # migration backfilled the legacy rows to the explicit no-contract
        # marker this arm refuses).
        return (
            "the hold carries NO declared payload schema — the contract the "
            "typed door validates against does not exist on this row (a "
            "legacy/pre-declaration hold). The delivery is REFUSED: nothing "
            "delivers to an undeclared hold. Remedy: cancel the run and "
            "re-run the workflow on the current code, whose wait site "
            "declares the payload contract at hold time",
            None,
        )
    schema_map = cast("dict[str, object]", schema_doc)  # pyright: ignore[reportUnknownVariableType]  # Why: the jsonb walk's boundary — the isinstance guard above is the runtime shape check.
    fitting = [
        name
        for name, js in schema_map.items()  # pyright: ignore[reportUnknownVariableType]  # Why: the same walk.
        if _fits_by_schema(payload, js)
    ]
    if len(fitting) == 1:
        return None, fitting[0]
    if not fitting:
        return (
            f"the delivered payload validates against NONE of the hold's "
            f"declared models ({sorted(schema_map)}) — the delivery is "
            "refused, the hold SURVIVES (the typed door's runtime boundary)",
            None,
        )
    return (
        f"the delivered payload fits {len(fitting)} of the hold's declared "
        f"models ({sorted(schema_map)}) — ambiguous; the delivery is refused",
        None,
    )


async def deliver_payload(
    pool: CheckoutPool,
    *,
    schema: str,
    workflow_id: JobId,
    hold_id: JobId,
    payload: dict[str, object],
    payload_json: str,
) -> DeliveryResult:
    """Validate (the typed door's RUNTIME boundary —
    the payload validates against the hold's declared models BY SHAPE
    before anything consumes the hold; a bad payload is the TYPED
    ``refused`` and the hold SURVIVES) → the row's
    ``'held' → 'delivered'`` CAS → the node's resume. Exactly-once:
    two concurrent delivers → one ``delivered``, one resume. A deliver
    that cannot resume = the TYPED ``refused`` (the hold SURVIVES on the
    stale arm) — never a silent drop."""
    refusal, verdict_kind = await _boundary_verdict(
        pool, schema=schema, hold_id=hold_id, payload=payload
    )
    if refusal is not None:
        return delivery_refused(refusal)
    async with pool.acquire() as conn, conn.transaction():
        # the node pre-lock (the deadlock order — the resolve/abandon
        # doors' own): the held node's job row is locked FOR UPDATE
        # first, then the wf_signals CAS. every verb here takes
        # jobs → wf_signals in that order, so no opposite pair is left
        # for the deliver/abandon (or deliver/resolve) overlap to
        # deadlock on.
        held = await conn.fetchrow(
            _render(
                "SELECT workflow_id, node_key, status FROM {schema}.wf_signals WHERE id = $1",
                schema,
            ),
            hold_id,
        )
        node_id: str | None = None
        if held is not None and held["status"] == "held" and held["node_key"] is not None:
            node_id = await conn.fetchval(
                _render(_HELD_NODE_BY_HOLD_SQL + " FOR UPDATE", schema),
                held["node_key"],
                held["workflow_id"],
                str(hold_id),
            )
        cas = await conn.fetchrow(
            _render(_DELIVER_CAS_SQL, schema), workflow_id, hold_id, payload_json
        )
        if cas is None:
            already = await conn.fetchval(
                _render("SELECT status FROM {schema}.wf_signals WHERE id = $1", schema),
                hold_id,
            )
            if already == "delivered":
                return DeliveryResult(status="no-op", reason="already delivered")
            return DeliveryResult(
                status="refused",
                reason=f"hold {hold_id} is {already!r} — the deliver CAS refused",
            )
            # in the same tx. pg_notify — the pointer, never the sole copy (the row
        # is the truth; a missed knock costs latency).
        await conn.execute(
            "SELECT pg_notify($1, $2)",
            HOLD_CHANNEL,
            dumps_jsonb_str(
                {"hold_id": str(hold_id), "run_id": str(workflow_id), "event": "delivered"}
            ),
        )
        # the broadcast, resolved leg (the same tx, transactional;
        # verdict_kind is the payload model the typed door validated
        # against — the verdict's declared kind, never the payload).
        await _broadcast(
            conn,
            HOLD_RESOLVED_CHANNEL,
            {
                "schema": schema,
                "hold_id": str(hold_id),
                "flow_id": str(workflow_id),
                "verdict_kind": verdict_kind,
            },
        )
        resumed = None
        if cas["node_key"] and node_id is not None:
            # The held node's address (by the hold id — one hold, one
            # node, one resume — already locked above so the resume's
            # UPDATE rides the lock this tx holds).
            resumed = await conn.fetchval(_render(_DELIVER_RESUME_SQL, schema), node_id)
        if resumed is None:
            # The CAS won but the node did not take the resume: the row is
            # the truth — the delivered row stands, the resume is refused
            # with the row's actual state (a live running node is not a
            # dead flow).
            return delivery_refused(await _resume_refusal_reason(conn, schema, node_id))
        logger.info(
            "signal.delivered",
            run_id=str(workflow_id),
            hold_id=str(hold_id),
            signal=cas["signal_name"],
        )
        return DeliveryResult(status="delivered")


async def _child_join_refusal(conn: ConnLike, schema: str, hold_id: JobId) -> str | None:
    """The child-join hold's typed refusal: a hold whose
    signal names a CHILD JOIN (``__child__:<child flow id>``) cannot be
    resolved by an operator — its resolver is the child's own terminal
    (the wake arm's CAS). ``None`` = a human-resolvable hold, the
    caller proceeds."""
    row = await conn.fetchrow(
        _render("SELECT signal_name FROM {schema}.wf_signals WHERE id = $1", schema),
        hold_id,
    )
    if row is None or not str(row["signal_name"]).startswith(CHILD_JOIN_SIGNAL_PREFIX):
        return None
    child_flow_id = str(row["signal_name"])[len(CHILD_JOIN_SIGNAL_PREFIX) :]
    return (
        f"hold {hold_id} is a CHILD-JOIN (signal {row['signal_name']!r}) — it is not "
        "operator-resolvable: the hold resolves when the CHILD FLOW "
        f"{child_flow_id} terminalizes (the wake arm delivers it — the child's "
        "terminal is the join's resolver, and a human resolve cannot fake the "
        "child's verdict). To stop the wait: cancel the child flow "
        f"{child_flow_id} (the run explorer links it from the parent's page) "
        "or cancel the parent run."
    )


async def sweep_expired_signals(
    pool: asyncpg.Pool, *, schema: str, batch_size: int = 100, acquire_timeout: float | None = None
) -> int:
    """The SIGNAL SWEEP's expiry arm (the only live timer on a held row):
    the deadline is DB-CLOCK compared; the expired hold → the DEFINED
    ``abandoned`` state (never a silent orphan) and the node's resume
    re-runs the body, whose wait site RETURNS the union's ``Expired``
    member (the fail-close arm the checker forces — the machinery never
    raises; the body that wants the FAILURE raises
    ``SignalTimeoutError`` ITSELF off the member). The deadline is
    AT-LEAST precision: it fires at the first sweep pass at-or-after
    ``expires_at``, never at a precise wall time (the listener's
    landmine doc, landmine 4). The arm's deadline comes from the WAIT
    SITE's ``timeout_s`` (the precedence law — the gate declaration is
    the compile-visible face, never a second runtime clock)."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        rows = await conn.fetch(_render(_EXPIRY_SWEEP_SQL, schema), batch_size)
        for row in rows:
            # The held node's marker clears → the node re-pends; the
            # wait site's resume finds the row 'abandoned' → the typed
            # error (the re-execution doctrine: the body re-runs from
            # the top; pre-wait side effects are ctx.substep-ledgered).
            # the node's ``metadata->>'hold'`` is this hold's id, so the
            # resolve matches the expired hold's own node — a map sibling's
            # expiry can never wake a sibling that was never timed out (the
            # pre-fix read matched step_key + flow + hold-marker: the arbitrary
            # first-match won, a live sibling re-ran with the Expired verdict).
            node_id = await conn.fetchval(
                _render(_HELD_NODE_BY_HOLD_SQL, schema),
                row["node_key"],
                row["workflow_id"],
                str(row["id"]),
            )
            if node_id is not None:
                await conn.execute(_render(_DELIVER_RESUME_SQL, schema), node_id)
                # the sweep's CAS UPDATE committed the moment the autocommit
            # statement returned — the notify rides after it, never before (a
            # notify for a row that did not land is the rejected order). The
            # leg is blind to NOTHING: a loop-kind hold (budget-paused) expires
            # through this same arm and its event delivers.
            await _broadcast(
                conn,
                HOLD_EXPIRED_CHANNEL,
                {
                    "schema": schema,
                    "hold_id": str(row["id"]),
                    "flow_id": str(row["workflow_id"]),
                    "signal": row["signal_name"],
                    "node_key": row["node_key"],
                    # the door marker: the sweep's rows carry no payload
                    # marker, so the broadcast names the door — the typed
                    # consumer reads the timeout face without re-reading
                    # the row (the abandon door's broadcast carries
                    # 'operator').
                    "abandoned_by": "timeout",
                },
            )
    return len(rows)


# the deadline's pass → the hold resolved by the clock — 'delivered', never
# 'abandoned' (the inverted face). The fire is one CAS statement (the same
# fence shape the deliver CAS keeps: only 'held' rows resolve, so a cancelled
# flow's timer never wakes, and a twice-fired timer is unrepresentable). The
# wake's payload is the clock's own receipt, built statement-side:
# fired_by='timer', the timer's key (the reserved prefix stripped), the
# scheduled instant (the row's own expires_at) and the fired-at instant (one
# clock_timestamp() for the whole pass — the resolved_at column and the payload
# stamp are the same instant, the record cannot disagree with itself).
_TIMER_FIRE_SQL = """\
-- fired_ts is MATERIALIZED so the pass's write stamps are ONE instant: a
-- single-reference CTE would be inlined and clock_timestamp() re-evaluated
-- per row, letting a row's resolved_at disagree with its own payload.
WITH fired_ts AS MATERIALIZED (SELECT clock_timestamp() AS ts),
-- due is MATERIALIZED so the LIMIT is applied BEFORE the volatile write
-- stamps and the selection bound is the STABLE statement_timestamp() (an
-- index cond on wf_signals_timer_due_idx, where a VOLATILE bound could not
-- be one).
due AS MATERIALIZED (
    SELECT s.id, s.workflow_id, s.node_key, s.signal_name, s.expires_at
    FROM {schema}.wf_signals s
    WHERE s.status = 'held'
      AND starts_with(s.signal_name, '__timer__')
      AND s.expires_at IS NOT NULL
      AND s.expires_at <= statement_timestamp()
    ORDER BY s.expires_at, s.id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE {schema}.wf_signals s
SET status = 'delivered',
    payload = jsonb_build_object(
        'fired_by', 'timer',
        'key', substring(s.signal_name from char_length('__timer__') + 1),
        'scheduled', to_char(d.expires_at AT TIME ZONE 'UTC',
                             'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
        'fired_at', to_char(fired_ts.ts AT TIME ZONE 'UTC',
                            'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
    ),
    resolved_at = fired_ts.ts
FROM due d, fired_ts
WHERE s.id = d.id
RETURNING s.id, s.workflow_id, s.node_key, s.signal_name
"""


async def sweep_due_timers(
    pool: asyncpg.Pool,
    *,
    schema: str,
    batch_size: int = 100,
    drain: bool = False,
    max_batches: int = 1000,
    acquire_timeout: float | None = None,
) -> int:
    """SWEEP'S TIMER ARM — the expiry arm's inverted twin
    every DUE timer hold (the reserved ``__timer__`` prefix, the DB
    clock's comparison) resolves 'delivered' — never 'abandoned' —
    with the CLOCK'S own RECEIPT as the payload (``fired_by='timer'``,
    the scheduled vs the fired-at stamps; :class:`~taskq.workflows.
    api._ctx_timer.TimerWake` re-validates it at the wait site). The
    node's held representation clears and the row re-claims (the same
    resume the deliver CAS writes), the body re-executes from the top
    and the wait site RETURNS the wake — the continuation is the
    timer's point.

    The deadline fires at the first sweep pass
    at-or-after it — never early (the ``<=`` comparison is the whole
    gate), never at a precise wall time (the sweep interval + a
    leader failover's gap ride the wake's ``fired_at``; the delta is
    the receipt's own arithmetic). the DURABILITY: the arm reads ROWS,
    not processes — the worker that armed the timer may be dead (a
    SIGKILL mid-wait); the successor's sweep fires the wake exactly
    the same (the row's expiry arms the reclaim). the EXACTLY-once:
    the 'held' → 'delivered' CAS is the fence — a row resolved here
    can never resolve again, by the arm or by a hand.

    The
    pre-fix arm fired one bounded batch per pass, so a backlog of *N*
    due timers needed ``ceil(N / batch_size)`` passes — at the 30 s
    sweep cadence and batch 100, 10k due timers measured a ~50-minute
    worst-case tail (the measured tail). ``drain=True`` — the LEADER
    and the dev-loop ``tick`` pass it — sweeps due timers until the due
    set is EMPTY per tick: each iteration fires one ``batch_size``-
    bounded batch, and the loop ends at the SHORT batch (fewer rows
    than asked = the due set is exhausted for this pass; a concurrent
    sweeper's locked rows are the at-least face's next pass, never a
    correctness debt). ``max_batches`` bounds a pathological drain (a
    fire resuming a body that mints an ALREADY-due timer could feed
    itself): 1000 batches x batch 100 = 100k fires per tick, measured
    far past the recorded failure's 10k shape. The due-scan is INDEX-LED by the
    timer's own partial index (``wf_signals_timer_due_idx`` —
    ``(expires_at, id) WHERE status = 'held' and starts_with(signal_name,
    '__timer__')``): no seq scan, no sort.

    Returns the fired count (the drained total)."""
    total = 0
    first_node: str | None = None
    async with pool.acquire(timeout=acquire_timeout) as conn:
        batches = 0
        while True:
            rows = await conn.fetch(_render(_TIMER_FIRE_SQL, schema), batch_size)
            for row in rows:
                # The held node's marker clears → the node re-pends; the
                # wait site's resume finds the delivered wake → the typed
                # TimerWake (the re-execution doctrine: the body re-runs
                # from the top; pre-timer side effects are ctx.substep-
                # ledgered). The same shape the expiry arm keeps — the
                # faces differ only in the row's resolution state. The node
                # resolves by the exact hold id (one hold, one node): the
                # bare stamp matched any stamped sibling of a mapped timer,
                # so a wake could resume the wrong sibling.
                node_id = await conn.fetchval(
                    _render(_HELD_NODE_BY_HOLD_SQL, schema),
                    row["node_key"],
                    row["workflow_id"],
                    str(row["id"]),
                )
                if node_id is not None:
                    await conn.execute(_render(_DELIVER_RESUME_SQL, schema), node_id)
                # the broadcast, resolved leg (the channels — the timer's
                # wake is a resolution by the clock: the same transactional
                # discipline does not apply here — the fire statement
                # committed the moment it returned, autocommit — so the
                # notify rides after it, the expiry arm's own order).
                await _broadcast(
                    conn,
                    HOLD_RESOLVED_CHANNEL,
                    {
                        "schema": schema,
                        "hold_id": str(row["id"]),
                        "flow_id": str(row["workflow_id"]),
                        "verdict_kind": TIMER_WAKE_SCHEMA_NAME,
                    },
                )
            total += len(rows)
            if first_node is None and rows:
                first_node = str(rows[0]["node_key"])
            batches += 1
            if not drain or len(rows) < batch_size or batches >= max_batches:
                break
    if total:
        logger.info(
            "timer.wake-fired",
            fired=total,
            first_node=first_node or "unknown",
        )
    return total


# ── the child-join wake (the child's terminal is the hold's resolver) ─

#: The join hold's signal-name prefix (the arm's query keys on it; the
#: payload contract is the child's declared result model). one home: the
#: join site (``workflows/api/_childflow.py``) imports it.
CHILD_JOIN_SIGNAL_PREFIX = "__child__:"

#: the child's terminal wake — one knock per delivered join hold, the
#: pointer-only payload (the row is the truth).
CHILD_TERMINAL_CHANNEL = "taskq_wf_child_terminal"

_CHILD_WAKE_DELIVER_SQL = """
-- THE TERMINAL FILTER BEFORE THE LIMIT (the head-of-line fix): the batch
-- window admits only held joins whose child is ALREADY terminal (or whose
-- child root is gone), so a backlog of still-running children can never fill
-- the LIMIT and starve a completed child behind them. The window is
-- MATERIALIZED with a deterministic ORDER BY id, so the LIMIT picks the same
-- rows every pass and the eligible set shrinks monotonically as it is
-- consumed; `FOR UPDATE OF s` keeps the lock on the hold rows only (the
-- jobs side of the outer join is the nullable one).
WITH due AS MATERIALIZED (
    SELECT s.id, s.workflow_id, s.node_key, s.signal_name,
           substring(s.signal_name FROM $2::int)::uuid AS child_id,
           j.status AS child_status
    FROM {schema}.wf_signals s
    LEFT JOIN {schema}.jobs j
      ON j.id = substring(s.signal_name FROM $2::int)::uuid
     AND j.step_key = '__flow__'
    WHERE s.status = 'held'
      AND s.signal_name LIKE '__child__:%'
      AND (j.id IS NULL OR j.status IN
           ('succeeded', 'failed', 'cancelled', 'crashed', 'abandoned'))
    ORDER BY s.id
    LIMIT $1
    FOR UPDATE OF s SKIP LOCKED
)
UPDATE {schema}.wf_signals s
SET status = 'delivered',
    resolved_at = clock_timestamp(),
    payload = jsonb_build_object('child_flow_id', d.child_id::text,
                                 'child_status', coalesce(d.child_status::text, 'missing'))
FROM due d
WHERE s.id = d.id
  -- THE DELIVER CAS (the concurrent-cancel fix): only a still-held hold may
  -- be delivered. The window above read the row's snapshot version; this
  -- predicate is re-checked by EPQ against the row version the write actually
  -- locks, so a cancel that commits while this statement waits is never
  -- overwritten by a delivery.
  AND s.status = 'held'
RETURNING s.id, s.workflow_id, s.node_key, s.signal_name, d.child_id, d.child_status
"""


async def sweep_child_joins(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int = 100,
    acquire_timeout: float | None = None,
) -> int:
    """the CHILD-JOIN WAKE ARM (the sweep's resolver half + its
    reaper half): every held join whose child flow is TERMINAL (or whose
    child's root row is GONE — the fail-close face) is CAS-delivered,
    its parent node resumed, and the transport knocks
    :data:`CHILD_TERMINAL_CHANNEL`. The wait site's resume reads the
    child's row and returns the typed member (the union's arms —
    ``workflows/api/_childflow.py``).

    The arm is idempotent (the delivery's ``status='held'`` CAS) and
    bounded (LIMIT); the terminal filter rides INSIDE the window, so a
    still-running child can neither consume the batch nor starve a completed
    child behind it, and a concurrent cancel is never overwritten by a
    delivery (the outer CAS re-checks the held status under the row lock).
    A lost resume (the crash between the CAS and the resume statement) is the
    hold-stamp reconcile arm's own belt — the delivered hold's stamp is
    cleared and the row re-claims."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        rows = await conn.fetch(
            _render(_CHILD_WAKE_DELIVER_SQL, wsql.schema),
            batch_size,
            len(CHILD_JOIN_SIGNAL_PREFIX) + 1,
        )
        for row in rows:
            # the node resolves by the exact hold id (one hold, one node): the
            # bare stamp matched any stamped sibling of a mapped join, so a
            # wake could resume the wrong sibling.
            node_id = await conn.fetchval(
                _render(_HELD_NODE_BY_HOLD_SQL, wsql.schema),
                row["node_key"],
                row["workflow_id"],
                str(row["id"]),
            )
            if node_id is not None:
                await conn.execute(_render(_DELIVER_RESUME_SQL, wsql.schema), node_id)
                # the knock rides after the CAS committed (the rejected order's
            # fix).
            await _broadcast(
                conn,
                CHILD_TERMINAL_CHANNEL,
                {
                    "schema": wsql.schema,
                    "parent_flow_id": str(row["workflow_id"]),
                    "node_key": row["node_key"],
                    "hold_id": str(row["id"]),
                    "child_flow_id": str(row["child_id"]),
                    "child_status": row["child_status"],
                },
            )
    return len(rows)


# ── the client surface (the programmatic hitl consumer) ─────────────────


@dataclass(frozen=True, slots=True)
class HoldContext:
    """the HOLD CONTEXT CONTRACT (enough for a
    SEPARATE UI to render a useful request): the payload + the
    author-supplied reason/tool/args + the provenance (run id, node
    key, gate name, epoch, created_at, the deadline) + the
    payload-schema reference. the REDACT LAW EXTENDS: the context passes
    the redact chain before it reaches this surface (a canary in tool
    args reaches NEITHER the list NOR the knock)."""

    hold_id: str
    run_id: str
    node_key: str
    signal_name: str
    hold_epoch: int
    #: The map item's index (the map-index face): a map sibling's hold
    #: carries its item index — the operator's UI addresses the item it
    #: renders; a plain step's hold carries ``None``.
    map_index: int | None
    call_id: str
    payload: Any
    payload_schema: Any
    reason: str | None
    created_at: Any
    expires_at: Any
    status: str


class HitlClient:
    """``client.hitl``, the programmatic enumeration and resolution surface:
    ``list(run=...)`` (all pending holds, distinctly), ``get(hold_id)`` (the
    id is the reply handle), and ``resolve(hold_id, decision)`` (typed through
    the bound gate's door; idempotent per the state machine, where an
    already-resolved hold is the defined no-op).

    ``list(run=..., flow_id=...)`` lists every pending hold for one run,
    including map siblings. ``get(hold_id)`` returns one hold's full context
    or ``None`` when the id is unknown. ``resolve(hold_id, decision, reason=...,
    principal=...)`` validates the payload against the declared models before
    delivering it. ``abandon(hold_id, reason=..., principal=...)`` fails the
    wait closed as ``Expired`` without an answer. ``redact=`` is the read-side
    document hook: it receives the whole decoded hold payload after the
    built-in chain has masked it and returns the document to render.
    """

    def __init__(
        self,
        pool: CheckoutPool,
        schema: str,
        redact: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> None:
        """The read face's constructor uses one schema convention: the first
        two arguments are positional, matching the sibling doors
        (``FlowRunner(compiled, pool, schema)`` and ``run(flow, pool, schema)``).
        Keyword call sites such as ``HitlClient(pool, schema=...)`` also work.

        ``redact`` is the read-side document hook: it receives the whole
        decoded hold payload after the built-in chain has masked it, and
        returns the document to render. It is not the per-value string hook
        ``@app.workflow(redact=...)`` declares; that one runs on each string
        value in the hold context before the row persists."""
        self._pool = pool
        self._schema = schema
        self._redact = redact

    async def list(
        self, run: JobId | str | None = None, *, flow_id: JobId | str | None = None
    ) -> list[HoldContext]:
        """The pending holds for one run. A run with multiple concurrent holds
        lists all of them distinctly, and the filter is by run, so resolves
        never cross. Map siblings are included: two map items of one source
        holding on one signal name are two rows, the hold identity carries the
        map index, and each sibling's hold is addressable by its own
        ``hold_id`` and resolvable individually. ``run=`` and ``flow_id=`` name
        the same id; ``run=`` is the canonical spelling. A disagreement between
        the two spellings is refused naming both, and a spelling that does not
        parse as the id lands in that same named refusal, so every alias pair
        gets one refusal."""
        run_id = run if run is not None else flow_id
        if run_id is None:
            raise TypeError("list(): name the run — list(run=<run id>)")
        if run is not None and flow_id is not None:
            refusal = (
                f"list(): run= and flow_id= are both given and disagree "
                f"({run!r} vs {flow_id!r}) — pass run= only"
            )
            try:
                agrees = _as_hold_id(flow_id) == _as_hold_id(run)
            except (ValueError, TypeError) as exc:
                # A spelling that does not even parse as the id is a
                # disagreement with a malformed value: the operator's
                # refusal names both raw spellings either way.
                raise ValueError(refusal) from exc
            if not agrees:
                raise ValueError(refusal)
        bound_id = _as_hold_id(run_id)
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_render(_LIST_SQL, self._schema), bound_id)
        return [self._context(r) for r in rows]

    async def get(self, hold_id: JobId | str) -> HoldContext | None:
        """One hold's full context; the id is the reply handle. Its accepted
        spellings bind through the id's canonical form, the same rule the list
        door uses."""
        bound_id = _as_hold_id(hold_id)
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_render(_GET_SQL, self._schema), bound_id)
        return self._context(row) if row is not None else None

    async def resolve(
        self,
        hold_id: JobId | str,
        decision: dict[str, object],
        *,
        reason: str | None = None,
        principal: Any = None,
    ) -> DeliveryResult:
        """The reply by id, addressing one hold. The decision payload validates
        through the hold's declared models at the runtime boundary, by shape,
        before the CAS. A bad payload is the typed ``refused`` result, the hold
        survives, nothing is consumed, and the refusal is audited so the
        operator sees why. The transition, the audit, and the knock share one
        transaction whose linearization point is the deliver CAS itself (a
        guard transaction ordered before the CAS would write both under
        concurrency). The loser matches no rows and writes nothing: zero audit
        rows and zero knocks for a lost race. An already-resolved hold is the
        defined no-op, which is the idempotence guarantee.

        A child-join hold (signal ``__child__:...``) is not operator-
        resolvable: its resolver is the child's terminal, using the wake arm's
        own CAS. The typed refusal teaches where the resolution lives, and the
        hold survives."""
        from taskq.audit import record_admin_action

        # every leg speaks the canonical id (the held-row read, the
        # resume lookup, the CAS, the audit pointer, the broadcasts) —
        # a non-canonical spelling must resolve the hold, never
        # consume-then-refuse it.
        hold_id = _as_hold_id(hold_id)

        # the child-join refusal (before the boundary — nothing about a
        # child-join hold is operator-consumable).
        async with self._pool.acquire() as conn:
            join_refusal = await _child_join_refusal(conn, self._schema, _as_hold_id(hold_id))
        if join_refusal is not None:
            async with self._pool.acquire() as conn, conn.transaction():
                await record_admin_action(
                    conn,
                    schema=self._schema,
                    principal=principal,
                    action="hitl.resolve",
                    target_type="hold",
                    target_id=str(hold_id),
                    reason=reason,
                    detail={"refused": join_refusal},
                )
            return delivery_refused(join_refusal)

        # the boundary (before the CAS — nothing consumed on a refusal).
        refusal, verdict_kind = await _boundary_verdict(
            self._pool, schema=self._schema, hold_id=_as_hold_id(hold_id), payload=decision
        )
        if refusal is not None:
            async with self._pool.acquire() as conn, conn.transaction():
                await record_admin_action(
                    conn,
                    schema=self._schema,
                    principal=principal,
                    action="hitl.resolve",
                    target_type="hold",
                    target_id=str(hold_id),
                    reason=reason,
                    detail={"refused": refusal},
                )
            return delivery_refused(refusal)
            # the CAS is the transition's only grant; the audit + the knock ride
        # the WINNING tx (exactly-once). THE NODE PRE-LOCK (the deadlock fix —
        # the resolve/cancel race pin's finding at true concurrency): the
        # cancel tx takes jobs (the root flip, then the nodes) → wf_signals
        # (the held signals); this tx took wf_signals (the CAS) → jobs (the
        # resume) — the opposite order, and the two verbs' overlap deadlocked
        # (the pin landed in DeadlockDetectedError, an UNNAMED state — the
        # exact dragon it hunts). The node's job row is locked FIRST, FOR
        # UPDATE — a lock the loser holds without writing (the loser's law is
        # intact: it matches no rows and writes NOTHING) — and the CAS stays
        # the linearization point. Both verbs now take jobs → wf_signals; there
        # is no opposite pair left.
        async with self._pool.acquire() as conn, conn.transaction():
            held = await conn.fetchrow(
                _render(
                    "SELECT workflow_id, node_key, status FROM {schema}.wf_signals WHERE id = $1",
                    self._schema,
                ),
                _as_hold_id(hold_id),
            )
            if held is None or held["status"] != "held":
                return DeliveryResult(
                    status="no-op"
                    if held is not None and held["status"] == "delivered"
                    else "refused",
                    reason=f"hold {hold_id} is {None if held is None else held['status']!r}",
                )
            node_id: str | None = None
            if held["node_key"] is not None:
                node_id = await conn.fetchval(
                    _render(_HELD_NODE_BY_HOLD_SQL + " FOR UPDATE", self._schema),
                    held["node_key"],
                    held["workflow_id"],
                    str(hold_id),
                )
            cas = await conn.fetchrow(
                _render(_RESOLVE_CAS_SQL, self._schema),
                _as_hold_id(hold_id),
                dumps_jsonb_str(decision),
            )
            if cas is None:
                already = await conn.fetchval(
                    _render("SELECT status FROM {schema}.wf_signals WHERE id = $1", self._schema),
                    _as_hold_id(hold_id),
                )
                return DeliveryResult(
                    status="no-op" if already == "delivered" else "refused",
                    reason=f"hold {hold_id} is {already!r}",
                )
            # the audit row (the caller owns the tx — the same-tx
            # guarantee, now exactly-once with the transition).
            await record_admin_action(
                conn,
                schema=self._schema,
                principal=principal,
                action="hitl.resolve",
                target_type="hold",
                target_id=str(hold_id),
                reason=reason,
                detail={"run_id": str(cas["workflow_id"]), "signal": cas["signal_name"]},
            )
            # the knob (the same tx — the pointer, never the truth).
            await conn.execute(
                "SELECT pg_notify($1, $2)",
                HOLD_CHANNEL,
                dumps_jsonb_str(
                    {
                        "hold_id": str(hold_id),
                        "run_id": str(cas["workflow_id"]),
                        "event": "resolved",
                    }
                ),
            )
            # the broadcast, resolved leg (the CAS-WINNING tx;
            # the loser matched no rows and knocks NOTHING).
            await _broadcast(
                conn,
                HOLD_RESOLVED_CHANNEL,
                {
                    "schema": self._schema,
                    "hold_id": str(hold_id),
                    "flow_id": str(cas["workflow_id"]),
                    "verdict_kind": verdict_kind,
                },
            )
            resumed = None
            if cas["node_key"] and node_id is not None:
                # The held node's address (by the hold id —
                # one hold, one node, one resume — already locked above
                # so the resume's UPDATE
                # rides the lock this tx holds).
                resumed = await conn.fetchval(_render(_DELIVER_RESUME_SQL, self._schema), node_id)
            if resumed is None:
                # The CAS won but the node did not take the resume: the row
                # is the truth — the delivered row stands, the resume is
                # refused with the row's actual state (a live running node is
                # not a dead flow).
                return delivery_refused(await _resume_refusal_reason(conn, self._schema, node_id))
            logger.info(
                "signal.resolved",
                run_id=str(cas["workflow_id"]),
                hold_id=str(hold_id),
                signal=cas["signal_name"],
            )
            return DeliveryResult(status="delivered")

    async def abandon(
        self,
        hold_id: JobId | str,
        *,
        reason: str | None = None,
        principal: Any = None,
    ) -> DeliveryResult:
        """The operator door on a held signal by id, addressing one hold.

        The write is the row's ``'held'`` to ``'abandoned'`` CAS. The door
        marker (``abandoned_by='operator'``) and the operator's *reason* (under
        ``abandon_reason``) are merged onto the row's existing payload jsonb,
        so the declared context keys, including the wait's own
        ``reason``/``tool``/``args``, survive the merge. The state is the one
        defined ``abandoned`` state; the door is the difference.

        The verdict: the resumed wait returns the closed union's ``Expired``
        member carrying ``abandoned_by="operator"``. The body fail-closes, or
        raises :class:`taskq.exceptions.SignalAbandonedError` itself off the
        member (the machinery never raises it). The transition, the audit, and
        the knock share one transaction whose linearization point is the
        abandon CAS. The loser matches no rows and writes nothing. The lock
        order matches the resolve door: the held node's job row is locked FOR
        UPDATE first, then the wf_signals CAS, never the reverse, because the
        cancel transaction also takes jobs then wf_signals.

        A hold under the reserved ``__timer__`` prefix is refused: the clock is
        its only resolver, and the timer wait site has no abandoned arm because
        a deadline pass there is the wake, never the fail-close. The refused
        abandon moves no state and the hold survives. Child-join holds are
        allowed: an abandon is a stop-wait, not a verdict, so the parent
        fail-closes while the child keeps running (cancel the child flow
        separately if the child's work must stop too).

        Idempotence by verdict: a second abandon of an operator-abandoned hold
        is the defined ``no-op``. A delivered, cancelled, or sweep-abandoned
        hold refuses the abandon (the marker-less row reads as the timeout
        door), and a missing id refuses the same way. The ``delivered``
        result's resume consumes no ladder attempts; this is the
        resume-not-retry rule."""
        from taskq.audit import record_admin_action

        # every leg speaks the canonical id (the held-row read, the
        # resume lookup, the CAS, the audit pointer, the broadcasts) —
        # a non-canonical spelling must resolve the hold, never
        # consume-then-refuse it. A malformed spelling raises the same
        # ValueError the resolve door's callers expect.
        hold_id = _as_hold_id(hold_id)

        # the reason's wire shape (the NUL's own refusal — the discipline
        # the admin routes' jsonb-bind checks keep): a control character
        # cannot ride the CAS's jsonb_build_object bind. the typed
        # refusal is audited and the hold survives — never a 500 from
        # the serializer's bind.
        if reason is not None and "\x00" in reason:
            refusal = (
                "the abandon reason carries a NUL byte — it cannot ride the "
                "row's jsonb bind; drop the control character and re-run the "
                "abandon"
            )
            async with self._pool.acquire() as conn, conn.transaction():
                await record_admin_action(
                    conn,
                    schema=self._schema,
                    principal=principal,
                    action="hitl.abandon",
                    target_type="hold",
                    target_id=str(hold_id),
                    reason=None,
                    detail={"refused": refusal},
                )
            return delivery_refused(refusal)

        # the timer refusal (before the tx — nothing about a timer hold
        # is operator-abandonable: the reserved prefix is the clock's).
        async with self._pool.acquire() as conn:
            named = await conn.fetchrow(
                _render("SELECT signal_name FROM {schema}.wf_signals WHERE id = $1", self._schema),
                hold_id,
            )
        if named is not None and starts_with_timer(str(named["signal_name"])):
            refusal = (
                f"hold {hold_id} is a durable timer (signal {named['signal_name']!r}) — "
                "the clock is its only resolver and the timer wait site has no "
                "abandoned arm: a deadline pass there is the wake (the body "
                "continues), never the fail-close. the hold survives — to stop "
                "the wait, cancel the run."
            )
            async with self._pool.acquire() as conn, conn.transaction():
                await record_admin_action(
                    conn,
                    schema=self._schema,
                    principal=principal,
                    action="hitl.abandon",
                    target_type="hold",
                    target_id=str(hold_id),
                    reason=reason,
                    detail={"refused": refusal},
                )
            return delivery_refused(refusal)

        # the CAS is the transition's only grant; the audit + the knock ride
        # the winning tx (exactly-once). the node pre-lock (the deadlock
        # order — the resolve door's own): the held node's job row is
        # locked FOR UPDATE first, then the wf_signals CAS — both verbs
        # (abandon, cancel) take jobs → wf_signals; there is no opposite
        # pair left.
        async with self._pool.acquire() as conn, conn.transaction():
            held = await conn.fetchrow(
                _render(
                    "SELECT workflow_id, node_key, status, "
                    "COALESCE(payload->>'abandoned_by', 'timeout') AS abandoned_by "
                    "FROM {schema}.wf_signals WHERE id = $1",
                    self._schema,
                ),
                hold_id,
            )
            if held is None or held["status"] != "held":
                if held is None:
                    return DeliveryResult(status="refused", reason=f"hold {hold_id} is None")
                status = str(held["status"])
                if status == "abandoned":
                    if held["abandoned_by"] == "operator":
                        # the idempotence arm: the operator door already
                        # wrote this row — the second abandon is the
                        # defined no-op.
                        return DeliveryResult(
                            status="no-op",
                            reason=f"hold {hold_id} is already abandoned (by the operator)",
                        )
                    # the marker-less abandoned row is the sweep's — the
                    # timeout door already resolved it (the operator's
                    # abandon has nothing to add).
                    return delivery_refused(
                        f"hold {hold_id} is 'abandoned' (the expiry sweep's — "
                        "the timeout door already resolved it)"
                    )
                return DeliveryResult(
                    status="refused",
                    reason=f"hold {hold_id} is {status!r}",
                )
            node_id: str | None = None
            if held["node_key"] is not None:
                node_id = await conn.fetchval(
                    _render(_HELD_NODE_BY_HOLD_SQL + " FOR UPDATE", self._schema),
                    held["node_key"],
                    held["workflow_id"],
                    str(hold_id),
                )
            cas = await conn.fetchrow(_render(_ABANDON_CAS_SQL, self._schema), hold_id, reason)
            if cas is None:
                # the CAS-lost arm reads the door (the same map the
                # pre-CAS held-read keeps): the sweep can win the race
                # between this abandon's held-read and its CAS — a bare
                # status read would answer the sweep's win `no-op` (exit
                # 0 over the timeout door's work, zero audits). the row's
                # `abandoned_by` marker separates the doors: the
                # operator's own earlier abandon is the idempotence
                # no-op; the marker-less (sweep) row is the refused
                # loser's answer.
                already = await conn.fetchrow(
                    _render(
                        "SELECT status, "
                        "COALESCE(payload->>'abandoned_by', 'timeout') AS abandoned_by "
                        "FROM {schema}.wf_signals WHERE id = $1",
                        self._schema,
                    ),
                    hold_id,
                )
                if already is not None and already["status"] == "abandoned":
                    if already["abandoned_by"] == "operator":
                        # the idempotence arm: the operator door already
                        # wrote this row — the second abandon is the
                        # defined no-op.
                        return DeliveryResult(
                            status="no-op",
                            reason=f"hold {hold_id} is already abandoned (by the operator)",
                        )
                    # the marker-less abandoned row is the sweep's — the
                    # timeout door already resolved it (the operator's
                    # abandon has nothing to add).
                    return delivery_refused(
                        f"hold {hold_id} is 'abandoned' (the expiry sweep's — "
                        "the timeout door already resolved it)"
                    )
                return DeliveryResult(
                    status="refused",
                    reason=f"hold {hold_id} is {None if already is None else already['status']!r}",
                )
            # the audit row (the caller owns the tx — the same-tx
            # guarantee, now exactly-once with the transition).
            await record_admin_action(
                conn,
                schema=self._schema,
                principal=principal,
                action="hitl.abandon",
                target_type="hold",
                target_id=str(hold_id),
                reason=reason,
                detail={"run_id": str(cas["workflow_id"]), "signal": cas["signal_name"]},
            )
            # the knob (the same tx — the pointer, never the truth).
            await conn.execute(
                "SELECT pg_notify($1, $2)",
                HOLD_CHANNEL,
                dumps_jsonb_str(
                    {
                        "hold_id": str(hold_id),
                        "run_id": str(cas["workflow_id"]),
                        "event": "abandoned",
                    }
                ),
            )
            # the broadcast, expired leg carrying the DOOR (the
            # CAS-WINNING tx; the loser matched no rows and knocks
            # NOTHING).
            await _broadcast(
                conn,
                HOLD_EXPIRED_CHANNEL,
                {
                    "schema": self._schema,
                    "hold_id": str(hold_id),
                    "flow_id": str(cas["workflow_id"]),
                    "signal": cas["signal_name"],
                    "node_key": cas["node_key"],
                    "abandoned_by": "operator",
                },
            )
            resumed = None
            if cas["node_key"] and node_id is not None:
                # The held node's address (by the hold id —
                # one hold, one node, one resume — already locked above
                # so the resume's UPDATE rides the lock this tx holds).
                resumed = await conn.fetchval(_render(_DELIVER_RESUME_SQL, self._schema), node_id)
            if resumed is None:
                # The CAS won but the node did not take the resume: the row
                # is the truth — the abandoned row stands, the resume is
                # refused with the row's actual state (a live running node is
                # not a dead flow).
                return delivery_refused(await _resume_refusal_reason(conn, self._schema, node_id))
            logger.info(
                "signal.abandoned",
                run_id=str(cas["workflow_id"]),
                hold_id=str(hold_id),
                signal=cas["signal_name"],
            )
            return DeliveryResult(status="delivered")

    def _context(self, row: Any) -> HoldContext:
        """The row → the context (decoded once — law; the
        REDACT LAW: the payload passes the chain before anything
        leaves). the DEFAULT IS the CHAIN (the belt the attack probes check): a
        client constructed with no hook still runs the vetted chain +
        the hold-context token pass over the payload, including on a row
        written before persist-time redaction existed; a HOOKED client
        composes chain → hook, so the hook receives the chain's masked
        payload. Its returned document is what the client serves, so it
        must preserve the masks and must not introduce sensitive text
        from elsewhere."""
        payload = _json_loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]
        schema_ref = (
            _json_loads(row["payload_schema"])
            if isinstance(row["payload_schema"], str)
            else row["payload_schema"]
        )
        if payload is not None and isinstance(payload, dict):
            # the chain runs always (the vetted masks + the hold
            # surface's token pass); the client's hook POST-COMPOSES on
            # the chain's output, and its returned document is served.
            payload_doc = cast("dict[str, object]", payload)  # pyright: ignore[reportUnknownVariableType]  # Why: the row's jsonb — the isinstance guard above is the runtime shape check.
            chained = redact_hold_context(payload_doc)
            payload = chained if self._redact is None else self._redact(chained)
            # pre-delivery the payload is the redacted context doc
        # (reason/tool/args — register_hold wrote it); the contract's reason
        # field reads it instead of lying None (the web demo's row read renders
        # this). Post-delivery the payload is the decision; the reason is gone
        # with the held state it belonged to.
        reason: str | None = None
        if row["status"] == "held" and isinstance(payload, dict):
            raw_reason = payload.get("reason")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]  # Why: the row's jsonb walk — the isinstance guard below is the runtime shape check (the Any-contract walk's boundary).
            if isinstance(raw_reason, str):
                reason = raw_reason
        return HoldContext(
            hold_id=str(row["id"]),
            run_id=str(row["workflow_id"]),
            node_key=row["node_key"],
            signal_name=row["signal_name"],
            hold_epoch=row["hold_epoch"],
            map_index=row["map_index"],
            call_id=row["call_id"],
            payload=payload,
            payload_schema=schema_ref,
            reason=reason,
            created_at=row["created_at"],
            expires_at=row["expires_at"],
            status=row["status"],
        )


async def cancel_run_signals(conn: ConnLike, *, schema: str, workflow_id: JobId) -> int:
    """The CANCEL CASCADE's signal leg: the run's held signals →
    ``cancelled`` (the same one-tx cancel — THIS leg runs on the CALLER'S
    CONNECTION, inside the caller's transaction: the statement is one
    UPDATE, so composing with it costs nothing and the torn state is
    IMPOSSIBLE by construction — the torn-cancel defect (a leg riding a
    SECOND pool connection in autocommit, where an outer rollback left
    ``signal='cancelled'`` standing on a run that
    never cancelled: a held operator's decision destroyed by a cancel
    that never landed. The record cannot lie: the signal write, the root
    flip, and the audit row commit together or not at all)."""
    rows = await conn.fetch(_render(_CANCEL_RUN_SIGNALS_SQL, schema), workflow_id)
    return len(rows)
