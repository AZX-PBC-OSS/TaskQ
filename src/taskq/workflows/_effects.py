"""Durable authored terminal-effect intents and their ordinary job bindings.

Two declaration sites share this module:

* a node's retry policy may declare ``on_exhaustion`` — a per-node hook
  delivered once the node's retry ladder burns out;
* a workflow may declare ``on_terminal`` — a run-level hook delivered once the
  whole run reaches a quiescent terminal state.

Both are ordinary bounded jobs materialized through ``wf_outbox``. Exactly one
intent and one queue row are physical-key/idempotency guarantees. The Python
body, external I/O, and provider effects are at-least-once. A domain write
completes once only when its dedupe marker and effects share one DB tx.

The run-level hook's binding is resolved at ``create_flow`` and stamped into
the run root's metadata, so settlement reads the run's own row and nothing
else: the leader needs no workflow registry to settle a run whose definition it
never compiled.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Final, Literal, cast

import asyncpg

from taskq._ids import new_uuid
from taskq._json import loads as _json_loads
from taskq._sql_render import render
from taskq.backend._protocol import ConnLike, ErrorInfo, JobId
from taskq.constants import DEFAULT_DISPATCHER_COMMAND_TIMEOUT, WF_ON_TERMINAL_PENDING_KEY
from taskq.obs import get_logger
from taskq.workflows._policy import (
    ExhaustionEvent,
    ResolvedExecutionPolicy,
    RunTerminalEvent,
    RunTerminalOutcome,
    TerminalEffect,
    TerminalEffectReason,
    resolve_execution_policy,
)
from taskq.workflows._sql_status import (
    FAILURE_TERMINAL_STATUSES_SQL,
    TERMINAL_STATUS_SQL,
    ordinary_member_predicate,
    unresolved_live_member_predicate,
)
from taskq.workflows._types import (  # pyright: ignore[reportPrivateUsage]
    ConsumerBinding,
    _consumer_binding_doc,  # pyright: ignore[reportPrivateUsage]  # the binding's canonical internal wire writer
    _jsonb,
)

if TYPE_CHECKING:
    from taskq.connections import CheckoutPool
    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows.api._app import CompiledWorkflow

logger = get_logger(__name__)

TERMINAL_EFFECT_SUFFIX = ".__on_exhaustion"
TERMINAL_EFFECT_METADATA = "wf_after_terminal_effect"

#: The run-level hook's declaration scope and name. The step key joins them
#: with ``.`` (the graph's namespace separator); the intent key joins the same
#: two words with ``:`` beside the incarnation's flow and epoch.
RUN_TERMINAL_EFFECT_SCOPE: Final[str] = "__flow__"
RUN_TERMINAL_EFFECT_NAME: Final[str] = "on_terminal"
RUN_TERMINAL_EFFECT_STEP_KEY: Final[str] = f"{RUN_TERMINAL_EFFECT_SCOPE}.{RUN_TERMINAL_EFFECT_NAME}"
_RUN_TERMINAL_EFFECT_KEY_SEP: Final[str] = ":"

WF_ON_TERMINAL_KEY: Final[str] = "wf_on_terminal"
type TerminalEffectKind = Literal["exhaustion", "run_terminal"]

#: Default root bound for one terminal-hook backstop batch.
DEFAULT_SETTLEMENT_BATCH_SIZE: Final[int] = 100


@dataclass(frozen=True, slots=True)
class RegisteredTerminalEffect:
    """One authored terminal-effect declaration, keyed by the step key its
    consumer row carries.

    ``source_key`` names the declaring step for ``on_exhaustion``; the run-level
    hook declares over the whole run, so its source key is the run scope
    itself.
    """

    source_key: str
    effect: TerminalEffect
    kind: TerminalEffectKind = "exhaustion"

    @property
    def step_key(self) -> str:
        if self.kind == "run_terminal":
            return RUN_TERMINAL_EFFECT_STEP_KEY
        return f"{self.source_key}{TERMINAL_EFFECT_SUFFIX}"

    @property
    def label(self) -> str:
        if self.kind == "run_terminal":
            return "the run's on_terminal effect"
        return f"terminal effect of node {self.source_key!r}"


def collect_terminal_effects(
    compiled: CompiledWorkflow,
) -> dict[str, RegisteredTerminalEffect]:
    """The validated handler cohort shared by registration, boot and dispatch.

    The compile reaches this walk before registration. Refusing cost-bearing
    keyed limits here keeps terminal-effect admission on the same declaration
    law as steps, maps, routes, and chain policies.
    """
    found: dict[str, RegisteredTerminalEffect] = {}
    candidates: list[tuple[str, TerminalEffect | None]] = []
    for key, node in compiled.nodes.items():
        resolved = getattr(node, "execution_policy", None)
        retry = resolved.retry if resolved is not None else None
        candidates.append((key, retry.on_exhaustion if retry is not None else None))
    for chain in compiled.chains:
        for key in chain.steps:
            retry = chain.resolved_policy(key, resolve_names=False).retry
            candidates.append((key, retry.on_exhaustion if retry is not None else None))
    for source_key, effect in candidates:
        if effect is None:
            continue
        registered = RegisteredTerminalEffect(source_key=source_key, effect=effect)
        if registered.step_key in found or registered.step_key in compiled.nodes:
            raise ValueError(
                f"terminal-effect handler key {registered.step_key!r} collides with another body"
            )
        found[registered.step_key] = registered
    run_terminal = getattr(compiled, "on_terminal", None)
    if run_terminal is not None:
        registered = RegisteredTerminalEffect(
            source_key=RUN_TERMINAL_EFFECT_SCOPE,
            effect=run_terminal,
            kind="run_terminal",
        )
        if registered.step_key in found or registered.step_key in compiled.nodes:
            raise ValueError(
                f"run-level terminal hook key {registered.step_key!r} collides with another body"
            )
        found[registered.step_key] = registered

    from taskq.workflows.api._graph import refuse_cost_bearing_keyed_rate_limit

    for registered in found.values():
        declared = registered.effect.policy.rate_limits
        if isinstance(declared, Sequence):
            refuse_cost_bearing_keyed_rate_limit(declared, what=registered.label)
    return found


def run_terminal_effect(
    effects: Mapping[str, RegisteredTerminalEffect],
) -> TerminalEffect | None:
    """The workflow's declared run-level hook, if any."""
    registered = effects.get(RUN_TERMINAL_EFFECT_STEP_KEY)
    return registered.effect if registered is not None else None


def effect_for_source(
    effects: dict[str, RegisteredTerminalEffect], source_key: str
) -> TerminalEffect | None:
    registered = effects.get(f"{source_key}{TERMINAL_EFFECT_SUFFIX}")
    return registered.effect if registered is not None else None


def terminal_effect_key(*, flow_id: JobId, run_epoch: int, node_id: JobId) -> str:
    """Stable identity for this run incarnation, node/record and one declaration."""
    if type(run_epoch) is not int or run_epoch < 1:
        raise ValueError("a guarded terminal effect requires a non-null positive run_epoch")
    # One on_exhaustion declaration per node makes the remaining effect identity
    # explicit without relying on Python module/qualname text as an SQL key.
    return f"{flow_id}:{run_epoch}:{node_id}:on_exhaustion"


def run_terminal_effect_key(*, flow_id: JobId, run_epoch: int) -> str:
    """Stable identity for one run incarnation's run-level hook.

    Strictly once per ``(flow_id, run_epoch)``: an epoch-2 reopen after a
    ``retry_workflow_node`` is a new incarnation and earns its own intent.
    """
    if type(run_epoch) is not int or run_epoch < 1:
        raise ValueError("a run-level terminal hook requires a non-null positive run_epoch")
    return _RUN_TERMINAL_EFFECT_KEY_SEP.join(
        (
            str(flow_id),
            str(run_epoch),
            RUN_TERMINAL_EFFECT_SCOPE,
            RUN_TERMINAL_EFFECT_NAME,
        )
    )


def run_terminal_binding_template(effect: TerminalEffect) -> dict[str, object]:
    """The static placement/policy half of one run's ``on_terminal`` binding.

    Stamped into the run root at ``create_flow``. The declaration is resolved
    against no payload — a payload-keyed rate limit or reservation could not be
    named here and is refused at declaration time — so every term is a constant
    of the declaration. Settlement adds the one per-run part (the event
    payload) and the one per-incarnation part (the effect key).
    """
    actor = effect.policy.actor
    queue = effect.policy.queue
    assert isinstance(actor, str) and isinstance(queue, str)  # declaration validated
    resolved: ResolvedExecutionPolicy = resolve_execution_policy(
        step_policy=effect.policy,
        compatibility_actor=actor,
        compatibility_queue=queue,
        payload_values=(),
    )
    binding = ConsumerBinding(
        step_key=RUN_TERMINAL_EFFECT_STEP_KEY,
        actor=resolved.actor,
        queue=resolved.queue,
        payload=None,
        start_to_close=resolved.start_to_close,
        rate_limits=resolved.rate_limits,
        reservations=resolved.reservations,
        priority=resolved.priority,
        retry=resolved.retry,
    )
    return _consumer_binding_doc(binding)


def terminal_effect_consumer(
    *,
    flow_id: JobId,
    flow_name: str,
    node_id: JobId,
    source_key: str,
    map_index: int | None,
    attempt: int,
    run_epoch: int,
    trace_id: str | None,
    error: ErrorInfo,
    record: object,
    reason: TerminalEffectReason,
    effect: TerminalEffect,
) -> tuple[str, ConsumerBinding, str]:
    effect_key = terminal_effect_key(flow_id=flow_id, run_epoch=run_epoch, node_id=node_id)
    event = ExhaustionEvent(
        flow_id=flow_id,
        flow_name=flow_name,
        node_id=node_id,
        node_key=source_key,
        map_index=map_index,
        attempt=attempt,
        run_epoch=run_epoch,
        trace_id=trace_id,
        error=error,
        record=record,
        reason=reason,
    )
    actor = effect.policy.actor
    queue = effect.policy.queue
    assert isinstance(actor, str) and isinstance(queue, str)  # declaration validated
    resolved: ResolvedExecutionPolicy = resolve_execution_policy(
        step_policy=effect.policy,
        compatibility_actor=actor,
        compatibility_queue=queue,
        payload_values=(record,),
    )
    binding = ConsumerBinding(
        step_key=f"{source_key}{TERMINAL_EFFECT_SUFFIX}",
        actor=resolved.actor,
        queue=resolved.queue,
        payload=event.model_dump(mode="json"),
        map_index=map_index,
        start_to_close=resolved.start_to_close,
        rate_limits=resolved.rate_limits,
        reservations=resolved.reservations,
        priority=resolved.priority,
        retry=resolved.retry,
        effect_key=effect_key,
    )
    return binding.step_key, binding, effect_key


TERMINAL_EFFECT_INTENT_SQL = """\
INSERT INTO {schema}.wf_outbox
    (id, join_job_id, flow_id, consumer_step_key, map_index, bindings)
SELECT $1, $2, $3, $4, $5::bigint, $6::jsonb
ON CONFLICT ((bindings->>'wf_effect_key'))
    WHERE bindings ? 'wf_effect_key'
DO NOTHING
RETURNING id, (bindings->>'wf_effect_key') AS effect_key
"""


async def insert_terminal_effect(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    flow_name: str,
    node_id: JobId,
    source_key: str,
    map_index: int | None,
    attempt: int,
    run_epoch: int,
    trace_id: str | None,
    error_class: str | None,
    error_message: str | None,
    error_traceback: str | None,
    record: object,
    reason: TerminalEffectReason,
    effect: TerminalEffect,
) -> bool:
    """Insert the stable intent inside the caller's terminal/outbox lock domain."""
    step_key, binding, _effect_key = terminal_effect_consumer(
        flow_id=flow_id,
        flow_name=flow_name,
        node_id=node_id,
        source_key=source_key,
        map_index=map_index,
        attempt=attempt,
        run_epoch=run_epoch,
        trace_id=trace_id,
        error=ErrorInfo(
            error_class=error_class or "WorkflowExhausted",
            error_message=(
                error_message if error_message is not None else "workflow retry policy exhausted"
            ),
            error_traceback=error_traceback,
        ),
        record=record,
        reason=reason,
        effect=effect,
    )
    # The typed binding owns the wire writer; no arbitrary metadata or text SQL
    # can author the effect marker or its physical intent key.
    written = await conn.fetchval(
        render(TERMINAL_EFFECT_INTENT_SQL, wsql.schema),
        new_uuid(),
        node_id,
        flow_id,
        step_key,
        map_index,
        _jsonb(_consumer_binding_doc(binding)),
    )
    return written is not None


UNFINISHED_TERMINAL_EFFECTS_SQL = """\
SELECT EXISTS (
    SELECT 1 FROM {schema}.wf_outbox AS o
    WHERE o.flow_id = $1 AND NOT o.delivered AND o.bindings ? 'wf_effect_key'
) OR EXISTS (
    SELECT 1 FROM {schema}.jobs AS j
    WHERE (j.metadata->>'flow_id')::uuid = $1
      AND j.metadata ? 'wf_after_terminal_effect'
      AND j.status NOT IN ('succeeded','failed','cancelled','crashed','abandoned')
)
"""


async def has_unfinished_terminal_effects(
    conn: ConnLike, wsql: WorkflowSql, flow_id: JobId
) -> bool:
    """The shared P8-ready leg: pending intent AND active/unfinished execution."""
    return bool(await conn.fetchval(render(UNFINISHED_TERMINAL_EFFECTS_SQL, wsql.schema), flow_id))


# ── run-level settlement ──────────────────────────────────────────────────
#
# A run's hook settles when, and only when, the root is terminal AND no
# ordinary member of the graph can still do work. The gate reads the same
# ordinary-member exclusion the rest of the engine reads
# (``ordinary_member_predicate``): a post-terminal effect leaf and a loop
# escalation row run AFTER the run finishes by construction, so waiting on them
# would deadlock the hook against the very effects the terminal released.
#
# The gate is the maintenance derivation's own liveness leg
# (``unresolved_live_member_predicate``), not a bare status test: a
# ``failed_parent``-blocked join row nothing will ever pick up is RESOLVED, so a
# run the derivation rightly terminal-failed must still settle its hook.
#
# The candidate window's predicates repeat ``jobs_wf_on_terminal_pending_idx``'s
# partial clauses verbatim (step key, terminal status, the pending flag) so the
# batch backstop is an index walk of exactly the unsettled population, and the
# root-lock is ``SKIP LOCKED`` so a concurrently settling peer defers to the
# next pass instead of queueing.
_RUN_TERMINAL_HOOK_ELIGIBLE_SQL = """\
FROM {schema}.jobs r
WHERE r.step_key = '__flow__'
  AND r.status IN {terminal}
  AND r.metadata @> '{pending_jsonb}'::jsonb
  -- The settleable row shape: the binding template, the owning workflow's name
  -- and the run key are stamped by the same create that stamps the pending
  -- flag, so a root missing one of them can never settle its hook.
  AND r.metadata ? 'wf_on_terminal'
  AND r.metadata ? 'workflow'
  AND r.idempotency_key IS NOT NULL
  AND r.finished_at IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM {schema}.jobs n
      WHERE (n.metadata->>'flow_id')::uuid = r.id
        AND n.metadata ? 'flow_id'
        AND n.step_key <> '__flow__'
        AND {unresolved_live}
        AND {ordinary_member}
  )
"""

#: The settlement statements' fixed-vocabulary tokens: terminal/failure status
#: sets and the shared liveness/member predicates. Every value is engine-owned,
#: never caller input — the same substitution contract every statement uses.
RUN_TERMINAL_HOOK_SUBS: Final[tuple[tuple[str, str], ...]] = (
    ("{terminal}", TERMINAL_STATUS_SQL),
    ("{failure_terminal}", FAILURE_TERMINAL_STATUSES_SQL),
    ("{unresolved_live}", unresolved_live_member_predicate("n")),
    ("{ordinary_member}", ordinary_member_predicate("n")),
    # The settlement marker, derived from the one key the worker's hold-back and
    # backlog readers share (``taskq.constants``), so no SQL spelling of it can
    # drift from the value ``create_flow`` stamps.
    ("{pending_jsonb}", '{"' + WF_ON_TERMINAL_PENDING_KEY + '": true}'),
    ("{pending_key}", "'" + WF_ON_TERMINAL_PENDING_KEY + "'"),
)

_RUN_TERMINAL_HOOK_COLUMNS_SQL = """\
SELECT r.id, r.status::text AS status, r.run_epoch,
       r.idempotency_key, r.identity_key, r.trace_id,
       r.created_at, r.finished_at, r.error_class, r.error_message,
       r.metadata->>'workflow' AS flow_name,
       r.metadata->'wf_on_terminal' AS binding_template,
       -- The newest ordinary member of each kind. The ordinary-member exclusion
       -- keeps a previous incarnation's post-terminal effect leaf out of both
       -- answers: it shares the run's flow link and can be the newest terminal
       -- row when a reopened run settles again.
       (SELECT n.step_key FROM {schema}.jobs n
        WHERE (n.metadata->>'flow_id')::uuid = r.id
          AND n.metadata ? 'flow_id'
          AND n.step_key <> '__flow__'
          AND n.status IN {failure_terminal}
          AND {ordinary_member}
        ORDER BY n.finished_at DESC NULLS LAST, n.id DESC
        LIMIT 1) AS failed_node_key,
       (SELECT n.step_key FROM {schema}.jobs n
        WHERE (n.metadata->>'flow_id')::uuid = r.id
          AND n.metadata ? 'flow_id'
          AND n.step_key <> '__flow__'
          AND n.status IN {terminal}
          AND {ordinary_member}
        ORDER BY n.finished_at DESC NULLS LAST, n.id DESC
        LIMIT 1) AS terminal_node_key
"""

#: The eager form: the named runs, locked by primary key inside the caller's
#: transaction. One statement settles a whole batch, so a door that ends
#: several runs at once (the nodeless-root reap) pays one read and one write
#: whatever the batch. No ``ORDER BY``: there is no ``LIMIT`` to feed, and
#: ``SKIP LOCKED`` — not a lock order — is what keeps two doors from cycling.
RUN_TERMINAL_HOOKS_FOR_SQL: Final[str] = (
    _RUN_TERMINAL_HOOK_COLUMNS_SQL
    + _RUN_TERMINAL_HOOK_ELIGIBLE_SQL
    + "  AND r.id = ANY($1::uuid[])\n"
    + "FOR UPDATE OF r SKIP LOCKED\n"
)

#: The backstop form: one bounded batch of unsettled roots in due order. The
#: order and the limit ride ``jobs_wf_on_terminal_pending_idx``'s key.
RUN_TERMINAL_HOOKS_BATCH_SQL: Final[str] = (
    _RUN_TERMINAL_HOOK_COLUMNS_SQL
    + _RUN_TERMINAL_HOOK_ELIGIBLE_SQL
    + "ORDER BY r.finished_at, r.id\n"
    + "LIMIT $1\n"
    + "FOR UPDATE OF r SKIP LOCKED\n"
)

#: The settlement write: strip the pending flag and write the intent in ONE
#: statement, so a run is never left settled-but-undelivered or
#: delivered-but-held. The unique arbiter on the effect key makes a repeat
#: settlement a no-op, and the strip's own flag guard keeps a peer's earlier
#: settlement authoritative. ``join_job_id`` is NOT NULL and a run-level hook
#: has no join, so it carries the run's own root id: the intent belongs to the
#: root that ended, never to a node.
RUN_TERMINAL_HOOK_SETTLE_SQL = """\
WITH target AS (
    SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::jsonb[])
        AS delivery(intent_id, flow_id, bindings)
),
settled AS (
    UPDATE {schema}.jobs r
    SET metadata = r.metadata - {pending_key}
    FROM target t
    WHERE r.id = t.flow_id
      AND r.step_key = '__flow__'
      AND r.metadata @> '{pending_jsonb}'::jsonb
    RETURNING r.id
),
intent AS (
    INSERT INTO {schema}.wf_outbox
        (id, join_job_id, flow_id, consumer_step_key, map_index, bindings)
    SELECT t.intent_id, t.flow_id, t.flow_id, $4, NULL, t.bindings
    FROM target t
    JOIN settled s ON s.id = t.flow_id
    ON CONFLICT ((bindings->>'wf_effect_key'))
        WHERE bindings ? 'wf_effect_key'
    DO NOTHING
    RETURNING id
)
SELECT count(*)::int FROM settled
"""

#: The root verdict → the hook's outcome vocabulary. A run that ended
#: ``crashed`` or ``abandoned`` did not succeed and was not cancelled by an
#: operator, so it reports ``failed``; the root's own ``error_class`` still
#: names the exact cause on the event's ``error``.
_RUN_TERMINAL_OUTCOMES: Final[Mapping[str, RunTerminalOutcome]] = {
    "succeeded": "succeeded",
    "failed": "failed",
    "crashed": "failed",
    "abandoned": "failed",
    "cancelled": "cancelled",
}


def _run_terminal_event(row: asyncpg.Record) -> RunTerminalEvent:
    """The frozen event one settled run hands its hook body."""
    status = str(row["status"])
    error_class = row["error_class"]
    return RunTerminalEvent(
        flow_id=JobId(row["id"]),
        flow_name=str(row["flow_name"]),
        run_key=str(row["idempotency_key"]),
        identity_key=row["identity_key"],
        outcome=_RUN_TERMINAL_OUTCOMES[status],
        run_epoch=int(row["run_epoch"]),
        trace_id=row["trace_id"],
        error=(
            None
            if error_class is None
            else ErrorInfo(
                error_class=str(error_class),
                error_message=str(row["error_message"] or ""),
                error_traceback=None,
            )
        ),
        failed_node_key=row["failed_node_key"],
        terminal_node_key=row["terminal_node_key"],
        started_at=cast("datetime", row["created_at"]),
        finished_at=cast("datetime", row["finished_at"]),
    )


def _run_terminal_binding(row: asyncpg.Record) -> dict[str, object]:
    """The outbox binding one settled run's intent carries.

    The root's stamped template supplies every static placement/policy term;
    settlement supplies the run's event payload and the incarnation's effect
    key, which the drain turns into ``metadata.wf_after_terminal_effect`` on the
    consumer row.
    """
    template = row["binding_template"]
    # A connection without the JSONB codec hands the column back as text.
    if isinstance(template, str):
        template = _json_loads(template)
    if not isinstance(template, dict):  # pragma: no cover - the candidate shape guarantees a stamp
        raise ValueError(
            f"run {row['id']} carries no on_terminal binding template; "
            "the create stamps the template and the pending flag together"
        )
    binding = dict(cast("dict[str, object]", template))
    binding["payload"] = _run_terminal_event(row).model_dump(mode="json")
    binding["wf_effect_key"] = run_terminal_effect_key(
        flow_id=JobId(row["id"]), run_epoch=int(row["run_epoch"])
    )
    binding["after_terminal"] = True
    return binding


async def _write_run_terminal_intents(
    conn: ConnLike, wsql: WorkflowSql, rows: Sequence[asyncpg.Record]
) -> int:
    """Write the intents for already-locked candidate roots, stripping each
    run's pending flag in the same statement."""
    if not rows:
        return 0
    settled = await conn.fetchval(
        render(RUN_TERMINAL_HOOK_SETTLE_SQL, wsql.schema, subs=RUN_TERMINAL_HOOK_SUBS),
        [new_uuid() for _ in rows],
        [row["id"] for row in rows],
        [_jsonb(_run_terminal_binding(row)) for row in rows],
        RUN_TERMINAL_EFFECT_STEP_KEY,
    )
    return int(settled or 0)


async def settle_terminal_hooks_of(
    conn: ConnLike, wsql: WorkflowSql, flow_ids: Sequence[JobId]
) -> int:
    """Settle the run-level hooks of the named runs inside the caller's
    transaction.

    The door every run-terminalizing statement calls with the roots it just
    ended: a run that is not terminal yet, is already settled, or still holds
    live ordinary work writes nothing, so a caller that ends a run whose graph
    has not drained is never left with a half-settled row. Returns the runs
    this call settled.
    """
    if not flow_ids:
        return 0
    rows = await conn.fetch(
        render(RUN_TERMINAL_HOOKS_FOR_SQL, wsql.schema, subs=RUN_TERMINAL_HOOK_SUBS),
        list(flow_ids),
    )
    return await _write_run_terminal_intents(conn, wsql, rows)


async def settle_terminal_hook_for_flow(conn: ConnLike, wsql: WorkflowSql, flow_id: JobId) -> bool:
    """Settle one run's run-level hook inside the caller's transaction.

    Returns whether this call settled the run. A run that is not terminal yet, is
    already settled, or still holds live ordinary work writes nothing — the
    caller's transaction continues untouched, and the maintenance backstop owns
    the run from there.
    """
    return await settle_terminal_hooks_of(conn, wsql, (flow_id,)) > 0


async def settle_terminal_hooks(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int = DEFAULT_SETTLEMENT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """One bounded backstop batch: settle the runs the eager doors missed.

    Runs in its own transaction so every batch commits and a stopped drain is a
    pause rather than a rollback; the caller's drain loop bounds the tick.
    Selection, locking and writing are one bounded pair of statements whatever
    the backlog, and the candidate window is served by
    ``jobs_wf_on_terminal_pending_idx``. Returns the runs this batch settled.
    """
    async with (
        asyncio.timeout(acquire_timeout),
        pool.acquire(timeout=acquire_timeout) as conn,
        conn.transaction(),
    ):
        rows = await conn.fetch(
            render(RUN_TERMINAL_HOOKS_BATCH_SQL, wsql.schema, subs=RUN_TERMINAL_HOOK_SUBS),
            batch_size,
        )
        return await _write_run_terminal_intents(conn, wsql, rows)


async def deliver_settled_terminal_intents(
    pool: CheckoutPool,
    wsql: WorkflowSql,
    *,
    timeout: float | None = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,  # noqa: ASYNC109  # Why: the deadline is the parameter — callers thread their own command bound here, and the value is armed as an asyncio.timeout scope inside (an enclosing scope at every call site is exactly what was missing).
) -> None:
    """Deliver the intents this transaction's settlement just wrote.

    Strictly post-commit (the drain takes its own connection and would wait on
    the root/intent locks the door still holds) and best-effort: the door that
    settled the hook already committed, and the leader's ``wf_outbox_drain`` arm
    is the durable backstop, so a failed delivery is reported rather than raised
    over a committed cancel or retry.

    *timeout* bounds the WHOLE delivery — pool checkout included — because this
    is an optimisation on an already-durable state: an installed-but-black-holed
    store, or a pool whose every connection is held, must not turn a committed
    cancel or a finished node into an indefinite wait. ``None`` means the caller
    holds no deadline of its own and takes the dispatcher's command timeout, the
    bound every sibling post-commit caller uses. When the deadline fires the
    intent stays in ``wf_outbox`` for the leader's drain to deliver.
    """
    from taskq.workflows._sweep import drain_outbox

    deadline = DEFAULT_DISPATCHER_COMMAND_TIMEOUT if timeout is None else timeout
    try:
        async with asyncio.timeout(deadline):
            await drain_outbox(pool, wsql)
    except Exception as exc:
        # BoundedPool translates checkout timeouts into HTTPException(503);
        # treat those alongside raw transport/checkout failures without
        # importing FastAPI from the core workflow package.
        if (
            not isinstance(
                exc, (asyncpg.PostgresError, asyncpg.InterfaceError, TimeoutError, OSError)
            )
            and getattr(exc, "status_code", None) != 503
        ):
            raise
        logger.warning(
            "wf-terminal-hook-delivery-failed",
            schema=wsql.schema,
            error_class=type(exc).__name__,
            error=str(exc)[:200],
        )
