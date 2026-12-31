"""The step ledger + the run-key arbiter + the idempotency contract.

Idempotency keys are assigned as ``scope = workflow run``,
``key = (step_key [, map_index])`` against the EXISTING composite
``(idempotency_scope, idempotency_key)`` arbiter
(``jobs_idempotency_scope_key_uniq``, ``backend/_enqueue.py``'s speculative
lock budgets and typed conflict path) — not the dropped single-column index
(``jobs_idempotency_key_uniq``, dropped by
``01.00.03_01_post_idempotency_scope_drop_old_index.sql``). Idempotency keys
stay TEXT — they are business keys ``(workflow, step_key[, map_index])``,
not surrogate ids; the ledger's surrogate ids ride the seam
(``taskq._ids.new_uuid()``, uuid7 — never DB-side or random-UUID generation (the TID251 ban)).

Per-step opt-out (``idempotent=False``) for steps whose redelivery is
harmless or whose payloads are too large to key. Default ON — silent
double-runs are the failure class this layer exists to prevent.

Map-child retries claim the same row: the retried child's step key is
``(workflow, map node, map_index)`` → the ON CONFLICT path returns the
recorded result rather than re-executing (the memoized lookup consults any
prior TERMINAL ledger row for the step; ``attempt`` is not in that key — a
retried child claims a NEW attempt row, but the replay returns the recorded
result).

RUN-LEVEL IDEMPOTENCY: ``workflows.run(flow, input, key=…)`` claims
against the same composite arbiter with ``scope = 'workflow-run'``: a
conflict RETURNS the EXISTING RUN (its id + status), never a second silent
run. The pin's origin is the founding incident (a stale fixed key silently
returned a PRIOR run's id with a 202 and launched nothing — "the dedup
lives in whoever remembers the key"): the run key makes the ARBITER the
rememberer.

CRON x WORKFLOW COMPOSITION: a cron entry fires
``wf.run`` with the CRON-SLOT KEY as the run key (the run-key arbiter's arbiter —
``scope='workflow-run', key='<flow>:<slot-timestamp>'``), so the two dedup
regimes COMPOSE instead of racing: same slot twice → one run.

Exactly-once
for DB-LOCAL effects (steps share the enqueue connection pattern; the ledger
PK physically blocks double-recording); AT-LEAST-once for external effects,
with the ledger dedup. The FIRES themselves are exactly-once: the
``wf_join_fire`` UNIQUE makes a re-derived join fire once, so the outbox rows
that deliver its consumers are written once.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol

from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str
from taskq._json import loads as _json_loads
from taskq.backend._protocol import ConnLike, JobId
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.workflows._capability import validate_required_worker_schema
from taskq.workflows._policy import declared_retry_kind
from taskq.workflows._sql import WorkflowSql

if TYPE_CHECKING:
    from datetime import datetime

    from tors import JSONValue

__all__ = [
    "FlowEntry",
    "LedgerClaim",
    "RunClaim",
    "RunClaimKind",
    "claim_step_ledger",
    "claim_step_ledger_if_live",
    "claim_substep_ledger",
    "insert_flow_run",
    "memoized_step_result",
    "memoized_substep_result",
    "run_idempotency_scope",
    "step_idempotency_key",
    "step_idempotency_scope",
]

#: The run-key arbiter's scope. The step-level scope is
#: ``workflow:{flow_id}`` (one flow run namespaces its own step keys).
#: :func:`run_idempotency_scope` composes ``workflow-run:<flow name>`` — the
#: bare constant is the pre-fix shape, a global scope in which two different
#: workflows sharing a naive key (a slot timestamp, ``"nightly"``) collide
#: silently (the second flow's run returned the first flow's run id + status,
#: launched nothing).
RUN_IDEMPOTENCY_SCOPE: Final[str] = "workflow-run"

#: The typed claim verdicts (the claim surface's honest vocabulary).
RunClaimKind = Literal["created", "existing-running", "existing-terminal"]

#: The terminal set the ``existing-terminal`` verdict reads (the
#: state machine's own vocabulary — never a re-spelled literal).
TERMINAL_JOB_STATUSES: Final[frozenset[str]] = frozenset(TERMINAL_STATUSES)


class FlowEntry(Protocol):
    """The flow definition's registered shape the run-key claim needs (the
    typed door — a bare ``int`` or attribute-less object is a checker
    error, the negative type probes pin it). ``name`` namespaces the
    arbiter's scope (``workflow-run:<name>``).

    ``actor`` is where the run's root row is written. Dispatch's root-cap
    subtraction scopes to the literal ``'wf'`` (``capped_running`` in
    ``backend/_dispatch_sql.py``), so a root written on any other actor is
    never subtracted and fills that actor's ``max_concurrent`` — starving
    that actor. The engine's own runner writes every root on
    ``wf`` (``FlowEntryShim``'s default); this protocol accepts any actor
    because it is an exported ledger API, not because a non-``wf`` root is
    supported."""

    name: str
    actor: str
    queue: str
    max_attempts: int
    retry_kind: str
    payload: dict[str, object] | str | None
    trace_id: str | None


def run_idempotency_scope(flow_name: str | None = None) -> str:
    """The run-key arbiter's scope: ``workflow-run:<flow name>`` when the
    flow definition is named (the shipped shape — one flow's keys never
    dedup another flow's run), the bare prefix when anonymous."""
    if not flow_name:
        return RUN_IDEMPOTENCY_SCOPE
    return f"{RUN_IDEMPOTENCY_SCOPE}:{flow_name}"


def step_idempotency_scope(flow_id: JobId) -> str:
    """The step-claim arbiter's scope: one flow run."""
    return f"workflow:{flow_id}"


def step_idempotency_key(step_key: str, map_index: int | None = None) -> str:
    """The step-claim arbiter's key: ``(step_key[, map_index])``."""
    return f"wf:{step_key}" if map_index is None else f"wf:{step_key}:{map_index}"


def _decode_jsonb(value: Any) -> Any:
    """The ledger's contract is the DECODED value; parse the JSON text a
    ``jsonb`` projection sends back (the estate's _json seam, never the
    stdlib import).

    Ledger reads project ``result::text``, so real pools deliver canonical
    JSON text regardless of any registered ``jsonb`` codec. A Python-level
    codec double may instead hand back an already-decoded Python string; a
    bare string that is not valid JSON is that decoded value and is returned
    unchanged. JSON-shaped bare strings are indistinguishable from raw JSON
    text at this boundary and are parsed as text."""
    if isinstance(value, str):
        try:
            return _json_loads(value)
        except ValueError:
            return value
    if isinstance(value, (bytes, bytearray)):
        return _json_loads(value)
    if isinstance(value, memoryview):
        return _json_loads(value.tobytes())
    return value


@dataclass(frozen=True, slots=True)
class LedgerClaim:
    """The claim's outcome (the ON CONFLICT path's one-round-trip RETURNING).

    ``fresh`` rows were inserted by THIS claim (the only grant of work — the
    attempt increments at claim); a conflicting claim returns the EXISTING
    row, whose terminal ``result`` is the memoized answer.
    ``result`` is the TYPED door: the memoized payload is a JSON value —
    never a bare ``Any`` (the type probe: any method call on it is a checker
    error).
    ``ledger_id`` is the claimed LEDGER ROW's own id (the RETURNING id) —
    the strongest terminal-write key: the finalize that holds it pins the
    outcome write to exactly this row (``LEDGER_TERMINAL_BY_ID_SQL``). The
    substep memo projection (``memoized_substep_result``) populates it too
    (the row that answered), so a caller can tell whether the row it read is
    the exact row a later claim re-opens.
    """

    flow_id: JobId
    job_id: JobId
    step_key: str
    map_index: int | None
    attempt: int
    status: str
    result: JSONValue | None
    error_class: str | None
    error_message: str | None
    ledger_id: JobId | None = None
    # the RETURNING updated_at — the arbiter's re-use re-stamps it, so a fence
    # keyed on THIS instant can never mark a row a LATER claimant re-minted
    # onto the same arbiter tuple (the refund's own law: the ledger re-claims
    # the SAME arbiter row — the winner and the zombie share the id, never the
    # instant).
    claimed_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class RunClaim:
    """The run-key arbiter's outcome: ``created`` rows are this caller's new
    run; a conflicting caller gets the existing run's id and status, never a
    second silent run.

    The claim surface is honest: the verdict carries ``status``, because a bare
    id would leave the caller unable to tell 'already running' from 'already
    failed' without a second query, and a failed run's key would replay as a
    silent 202. The typed verdict is :attr:`kind`: ``created`` (this caller's
    run), ``existing-running`` (the live run's id, meaning idempotent replay),
    or ``existing-terminal`` (the refused-to-reuse verdict, stated loudly). A
    terminal run's key is never silently re-fired: the re-run is the caller's
    documented choice with a new key, and the claim carries the prior run's id
    and status so the caller can act on it.
    """

    flow_id: JobId
    created: bool
    status: str
    #: The root's immutable internal guard, read back at the run-key arbiter so
    #: initial node creation inherits the stored value rather than a Python echo.
    required_worker_schema: int | None = None
    #: Why this caller received an existing run instead of a new one, when the
    #: create resolved that reason without re-deriving it: an explicit run key
    #: matched (``"run_key"``), or the windowed ``unique_for`` preflight did
    #: (``"unique_for"``). ``None`` on every created claim.
    dedup_reason: Literal["run_key", "unique_for"] | None = None

    @property
    def kind(self) -> RunClaimKind:
        """The typed verdict (the verdict door's law: a member access, never a
        bare value to decode at the call site)."""
        if self.created:
            return "created"
        if self.status in TERMINAL_JOB_STATUSES:
            return "existing-terminal"
        return "existing-running"


async def _claim_ledger_row(
    conn: ConnLike,
    sql: str,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
) -> LedgerClaim:
    """One claim statement's round trip and decode: every claim statement
    shares the parameter list and the RETURNING shape, so the row becomes a
    :class:`LedgerClaim` in ONE place. The unconditional claims always return
    a row (``ON CONFLICT DO UPDATE`` upgrades every conflicting insert); the
    live-gated one may not, and reads through
    :func:`_maybe_claim_ledger_row`."""
    claim = await _maybe_claim_ledger_row(
        conn,
        sql,
        flow_id=flow_id,
        job_id=job_id,
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
    )
    assert claim is not None  # ON CONFLICT DO UPDATE always returns the row
    return claim


#: The reiteration claim renders no stamp (its attempt's entry claim already
#: recorded ``code_version``), so the extra bind is absent — not NULL.
_NO_CODE_VERSION_STAMP: Final = object()


async def _maybe_claim_ledger_row(
    conn: ConnLike,
    sql: str,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
    code_version: object = _NO_CODE_VERSION_STAMP,
) -> LedgerClaim | None:
    """The claim's round trip, tolerating NO ROW: a live-gated claim inserts
    nothing once the job is no longer the caller's own claim, which is a
    verdict ("the right to run is gone"), not a missing write.

    *code_version* binds only on the live-gated render, where the attempt's
    code-version stamp rides the claim statement's own jobs write."""
    row_id = new_uuid()
    params: list[object] = [row_id, flow_id, job_id, step_key, map_index, attempt, claim_epoch]
    if code_version is not _NO_CODE_VERSION_STAMP:
        params.append(code_version)
    rec = await conn.fetchrow(sql, *params)
    if rec is None:
        return None
    return LedgerClaim(
        ledger_id=JobId(rec["id"]),
        flow_id=JobId(rec["flow_id"]),
        job_id=JobId(rec["job_id"]),
        step_key=rec["step_key"],
        map_index=rec["map_index"],
        attempt=rec["attempt"],
        status=rec["status"],
        result=_decode_jsonb(rec["result"]),
        error_class=rec["error_class"],
        error_message=rec["error_message"],
        claimed_at=rec["updated_at"],
    )


async def claim_step_ledger(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
) -> LedgerClaim:
    """The step-ledger claim: one round trip (the idempotent-claim
    shape — ``INSERT … ON CONFLICT DO UPDATE … RETURNING``, never
    check-then-insert; verified 30 reps x 10 concurrent).

    The claim and the attempt's
    ``running`` ledger row are one statement — a two-transaction variant
    leaves a cancel in the window fencing NOTHING (the attempt isn't on the
    record yet), the row appears POST-CANCEL as a phantom ``running``.

    ``claim_epoch`` is the executing claim's fence epoch: it joins the
    arbiter so a refunded-and-reminted physical attempt (the capacity
    park's 1 -> 0 -> 1 cycle) records its own ledger row instead of
    overwriting the parked attempt's 'awaited' record. The dispatch
    claim's granted epoch binds here; a synthetic caller with no
    dispatch claim behind it stamps 0.

    THIS is the REITERATION claim (a loop iteration's own ledger row, a
    `ctx.substep` record): it inserts unconditionally, because it runs inside
    an attempt whose entry already proved the job live, and a cancel mid-body
    is answered by the terminal CAS. An attempt's ENTRY uses
    :func:`claim_step_ledger_if_live`, which is gated on the job still being
    the caller's own live claim."""
    return await _claim_ledger_row(
        conn,
        wsql.ledger_claim,
        flow_id=flow_id,
        job_id=job_id,
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
    )


async def claim_step_ledger_if_live(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
    code_version: str | None,
) -> LedgerClaim | None:
    """The ATTEMPT-ENTRY claim: :func:`claim_step_ledger` gated on the job
    still being the caller's own live claim (same row, ``running``, this
    attempt, this ``claim_epoch``) — the guard rides the INSERT's own row
    source, so the liveness verdict and the recorded claim are ONE statement
    (a separate pre-read would race the terminal write it exists to notice).
    The attempt's ``code_version`` record (the executing body's
    canonical hash) rides the same statement's jobs write: every attempt
    rewrites it, so a redeploy that changes the body on a re-claim still lands
    the new hash, and ``None`` (an unreadable body) keeps the row's existing
    stamp rather than erasing the record.

    ``None`` is the refusal: the caller no longer holds the right to run this
    step — the row left ``running`` (cancel, fail-closed cascade, lease lapse)
    or a peer re-claimed it (a new attempt or epoch). The caller must execute
    NOTHING on that verdict: recording a fresh ``running`` claim would put a
    live ledger row, and the body's external effects, beside an
    already-terminal job, and no later fence can retract an effect.

    The entry doors use THIS claim (a dispatch grant or a dev CAS is the right
    to run, and the right is checked where it is spent); the reiteration
    claims — a loop iteration's own row, ``ctx.substep`` — keep
    :func:`claim_step_ledger`, whose insert is unconditional: they run inside
    an attempt whose entry already proved the job live, and a cancel mid-body
    is answered by the terminal CAS, never by refusing the record."""
    return await _maybe_claim_ledger_row(
        conn,
        wsql.ledger_claim_if_live,
        flow_id=flow_id,
        job_id=job_id,
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
        code_version=code_version,
    )


async def claim_substep_ledger(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
) -> LedgerClaim:
    """The ``ctx.substep`` claim: :func:`claim_step_ledger`'s substep-scoped
    sibling, differing only in the conflict arm. A ``ctx.substep`` name is
    re-callable inside one ``(attempt, claim_epoch)`` — the body catches
    *fn*'s exception and calls the same name again — so a conflict with the
    caller's OWN earlier ``failed`` row re-opens it to ``running`` and clears
    that run's outcome, letting the re-call's terminal write land. A conflict
    with any other status keeps it (a ``succeeded`` row's outcome stays
    available to the memo replay; a ``running`` or ``fenced`` row is only
    re-stamped), so the re-mint guard
    that refuses a stale claimant's terminal write is unchanged.

    Clearing the failed call's ``error_class``/``error_message`` is not
    silent: the re-open path (:meth:`WorkflowSteps.step`) logs the retired
    error (``workflow-substep-failure-retired``) before the row loses it.

    Node and loop claims stay on :func:`claim_step_ledger`: neither re-runs a
    failed unit under the same ``(attempt, claim_epoch)``."""
    return await _claim_ledger_row(
        conn,
        wsql.ledger_substep_claim,
        flow_id=flow_id,
        job_id=job_id,
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
    )


async def memoized_step_result(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    step_key: str,
    map_index: int | None,
) -> LedgerClaim | None:
    """The latest TERMINAL ledger row for ``(flow, step[, map_index])`` —
    the loop driver's iteration memo (``ctx.substep`` reads
    :func:`memoized_substep_result`): the recorded result returns rather
    than re-executing. ``None`` when no terminal row exists."""
    rec = await conn.fetchrow(wsql.ledger_memoized, flow_id, step_key, map_index)
    if rec is None:
        return None
    return LedgerClaim(
        flow_id=flow_id,
        job_id=JobId(rec["job_id"]),
        step_key=step_key,
        map_index=map_index,
        attempt=rec["attempt"],
        status=rec["status"],
        result=_decode_jsonb(rec["result"]),
        error_class=rec["error_class"],
        error_message=rec["error_message"],
    )


async def memoized_substep_result(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_keys: Sequence[str],
    map_index: int | None,
    legacy_iteration_key: str | None = None,
) -> LedgerClaim | None:
    """The ``ctx.substep`` memo: the latest TERMINAL row of *job_id* under
    ``step_keys[0]`` (the scoped key) or a legacy bare name after it.
    *legacy_iteration_key* (``<loop>.iter<n>``) attributes a bare row to
    the loop iteration that recorded it. The claim's ``step_key`` is the
    key of the row that answered; its ``ledger_id`` is that row's own id,
    so a caller can compare it with a fresh claim's id and know whether the
    claim re-opened the exact row this read saw. ``None`` when no terminal
    row exists."""
    rec = await conn.fetchrow(
        wsql.ledger_substep_memoized,
        flow_id,
        list(step_keys),
        job_id,
        map_index,
        legacy_iteration_key,
    )
    if rec is None:
        return None
    return LedgerClaim(
        flow_id=flow_id,
        job_id=JobId(rec["job_id"]),
        step_key=rec["step_key"],
        map_index=map_index,
        attempt=rec["attempt"],
        status=rec["status"],
        result=_decode_jsonb(rec["result"]),
        error_class=rec["error_class"],
        error_message=rec["error_message"],
        ledger_id=JobId(rec["id"]),
    )


async def insert_flow_run(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    entry: FlowEntry,
    run_key: str,
    extra_metadata: dict[str, object] | None = None,
    required_worker_schema: int | None = None,
    identity_key: str | None = None,
) -> RunClaim:
    """The RUN-KEY claim: the flow's root row inserted under the
    ``workflow-run:<flow name>`` scope with the caller's key — the composite
    arbiter is the rememberer. A conflict returns the EXISTING run's id +
    status with ``dedup_reason="run_key"``.

    *entry* is the flow definition's registered shape (the API; the
    TYPED door — :class:`FlowEntry`, the protocol the negative probes
    pin). The root is written on ``entry.actor``: dispatch's root-cap
    subtraction scopes to the literal ``'wf'``, so a caller passing any
    other actor writes a root that never gets subtracted and fills that
    actor's cap (see :class:`FlowEntry`). *extra_metadata* rides the same
    insert (the child flow's provenance
    stamps — the child root's parent pointers land in the create's one
    transaction; ``None`` = the shipped shape byte-identical).
    *identity_key* is the run's dedupe identity (the caller's
    ``identity_key=``), stored on the existing ``jobs.identity_key``
    column so the ``unique_for`` preflight can find this run; ``None`` =
    no identity declared (the shipped shape).

    This is the raw arbiter seam, not the producer's door: a workflow's
    ``max_active_runs`` admission is enforced by
    :meth:`FlowRunner.create_flow` (which serializes the count and this
    insert in one transaction), so a direct caller of this function bypasses
    the cap. Producers use ``create_flow`` / ``workflows.run`` /
    ``ctx.spawn_flow``.
    """
    if required_worker_schema is not None:
        validate_required_worker_schema(required_worker_schema)
    retry_kind = declared_retry_kind(entry.retry_kind, what="flow retry_kind")
    flow_id = new_uuid()
    # the root's metadata names the workflow whose registered definition
    # carries the run's step bodies — the sweep's fire arm checks a healed
    # join against that definition registry (body-from-definition), in
    # whatever process heals. Schema-level, not process-level.
    root_metadata: dict[str, object] = {"flow_id": str(flow_id)}
    if entry.name:
        root_metadata["workflow"] = entry.name
    if extra_metadata:
        root_metadata.update(extra_metadata)
    scope = run_idempotency_scope(entry.name)
    claim_params = (
        flow_id,
        entry.actor,
        entry.queue,
        entry.payload if isinstance(entry.payload, str) else dumps_jsonb_str(entry.payload or {}),
        entry.max_attempts,
        retry_kind,
        entry.trace_id,
        dumps_jsonb_str(root_metadata),
        scope,
        run_key,
        required_worker_schema,
        identity_key,
    )
    for _ in range(2):
        inserted = await wsql.claim_flow_run(conn, claim_params)
        if inserted is not None:
            # ``existed`` is the arbiter's own verdict in both renders: a
            # PostgreSQL 19 conflict returns the existing run's row in the same
            # round trip, so the read below runs only on the PostgreSQL 18 render,
            # whose DO NOTHING returns nothing for a conflict.
            return RunClaim(
                flow_id=JobId(inserted["id"]),
                created=not inserted["existed"],
                status=inserted["status"],
                required_worker_schema=inserted["required_worker_schema"],
                dedup_reason="run_key" if inserted["existed"] else None,
            )

        # Conflict path on PG 18 DO NOTHING: read back the conflicting row. If a
        # concurrent prune/archive removed the terminal root between the two
        # READ COMMITTED snapshots, retry the claim once.
        existing = await conn.fetchrow(wsql.flow_run_read, scope, run_key)
        if existing is not None:
            return RunClaim(
                flow_id=JobId(existing["id"]),
                created=False,
                status=existing["status"],
                required_worker_schema=existing["required_worker_schema"],
                dedup_reason="run_key",
            )
    raise RuntimeError(
        f"flow run claim conflicted on ({scope!r}, {run_key!r}) but the conflicting "
        "row vanished concurrently on read-back"
    )
