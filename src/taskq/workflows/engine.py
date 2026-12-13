"""The workflow engine's finalize mechanics: the two-tx finalize,
the dispatch exclusion, the deadlock retry.

the JOIN-WAIT REPRESENTATION — defined EXACTLY once, here
reference this name and no other): a joined node waits as
``status='pending'`` + ``deps_pending > 0`` (+ ``metadata.blocking_reason
='join'``). no new ENUM value: ``pending`` is legal in the vanilla machine
(``VALID_TRANSITIONS`` unchanged), and the dispatch claim's
``and deps_pending = 0`` exclusion (benched) keeps join-wait rows
unclaimable. When the counter hits 0 the row becomes claimable by the
claim predicate — no status write.

FINALIZE = TWO TRANSACTIONS (P1 FINAL, verbatim):
* **tx1** — the result write, carrying the TERMINAL-MARK FENCE
  (``status='running' and locked_by_worker=… and attempt=… and
  claim_epoch=…`` — the attempt is the fencing token, the attempt-fencing law). A row
  the reclaim flipped, or a cancelled flow, updates nothing. The fork's
  child INSERTs + edge rows + join node share tx1 (FORK ATOMICITY —
  :mod:`taskq.workflows._fork`: a kill at any statement boundary rolls the
  whole tx back; the reclaim re-forks — exactly N children + 1 join, never
  partial, never double). The step ledger's terminal write rides tx1 (the
  ledger-terminal-atomic rule, the terminal-atomicity rule), and the failure IO-capture
  rides tx1 (a row already being updated; the success path writes NOTHING
  extra).
  **tx2 runs only when tx1's fenced UPDATE returned a row** — the ROWCOUNT
  GATE; a fenced tx1 updates nothing, so tx2 never executes (this is what
  makes 50 duplicate finalizes → 1 decrement).
* **tx2** — the guarded decrement: one atomic
  ``UPDATE jobs SET deps_pending = deps_pending - 1 WHERE deps_pending > 0
  … RETURNING`` over the edge ledger, with the flow-status EXISTS leg
  inside the statement; rows hitting 0 → the guarded fire
  (``INSERT into wf_join_fire … ON CONFLICT DO NOTHING RETURNING``) → only
  the guard winner (a row actually returned) runs the reducer body (inside
  tx2 — the exactly-once boundary is the body's boundary; a raising
  reducer rolls tx2 back and the body RE-RUNS on re-fire: at-least-once
  body execution) and writes the outbox rows (one per declared consumer).
  The ``wf_join_fire`` UNIQUE prevents double FIRES; the rowcount gate
  prevents PREMATURE ones.

Derived values are written only by the statement that
derives them. No carried snapshots; status transitions CAS-only; the
decrement owned exclusively by the decrement statement of tx2, guarded
``deps_pending > 0``.

COUNTER-AS-CACHE / LEDGER-AS-TRUTH: the join counter's truth is the EDGE
LEDGER — ``remaining = join_target - committed decrements`` — never
child-row presence. Nested joins are exactly where the children don't
exist yet (child-row counting reads 0 and fires early — the EMPTY-JOIN
dragon); the edge-ledger formula is load-bearing FOR the NESTED SHAPE.

A PROMOTED NESTED MAP decrements its grandparent's join in the same
transaction: the nested map's reduce node finalizes through the same tx2
decrement — its edges point at the grandparent's join. Nested maps, hence
sequencing, hence a depth-N DAG, stay expressible.

P3's rules this engine ships: rule 1's held-row inertness invariant (a
held row — ``scheduled_at`` in the future, the signal deadline — is
invisible to every arm; the budget arm itself is the loop's); rule 2's ledger
discipline (the attempt increments at claim, the only grant of work);
rule 4's THREE cancel legs (the fire guard's flow-status leg + the
dispatch fence in the claim + the finalize fence); rule 5 (decrement +
fire = one transaction, tx2); rule 6 (the finalize CAS IS the shape guard
— no read-based second guard); rule 7 (ladder retries emit no terminal —
the decrement happens only at exhaustion).

All ids this engine mints go through ``taskq._ids`` (uuid7, time-ordered)
— never DB-side or random-UUID generation (the TID251 ban; the seam-only
generation pin greps this package).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final, Literal, cast

import asyncpg
import structlog

from taskq._ids import new_uuid
from taskq._json import loads as _json_loads
from taskq.backend._protocol import ConnLike, ErrorInfo, JobId
from taskq.backend._txn_gucs import deadlock_backoff_seconds
from taskq.backend.statemachine import assert_valid_transition
from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE
from taskq.obs import get_logger
from taskq.workflows._capture import build_capture, redact_capture
from taskq.workflows._fork import insert_fork
from taskq.workflows._policy import (
    TerminalEffect,
    TerminalEffectReason,
    row_retry_curve,
)
from taskq.workflows._progress import MESSAGE_TERMINAL_MAX
from taskq.workflows._reducers import register_flow_reducers
from taskq.workflows._sql import (
    BLOCKING_REASON_FAILED_PARENT,
    WorkflowSql,
)
from taskq.workflows._sql_barrier import WF_CHAIN_BARRIER_KEY
from taskq.workflows._sql_finalize import FANIN_FAILURES_BYTE_CAP
from taskq.workflows._types import (
    MAP_INDEX_CEILING,
    DecrementHit,
    FailureInfo,
    FinalizeResult,
    FiredJoin,
    ForkSpec,
    NodeSpec,
    _consumer_bindings,
    _join_metadata,
    _jsonb,
    _metadata,
    resolve_map_index_domain,
    validate_map_index_identity,
)

if TYPE_CHECKING:
    from taskq.workflows._barrier import BarrierSettle

__all__ = [
    "DISPATCH_EXCLUSION_CLAUSE",
    "ConcurrentLedgerFenceError",
    "DeadlockRetriesExhaustedError",
    "FinalizeResult",
    "fan_in_skip",
    "finalize_node",
    "insert_node",
    "render_workflow_sql",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The dispatch exclusion clause — the claim statement's WHERE gains this
#: (the clause and its bench live with the join representation). Named once, here; the dispatch SQL
#: in ``backend/_dispatch_sql.py`` spells it, and this constant documents
#: the engine-side contract.
DISPATCH_EXCLUSION_CLAUSE: Final[str] = "deps_pending = 0"

#: Deadlock-retry budget: both operators (this finalize side
#: and the cancel side) retry — the aborted tx had no effect, so the
#: retry preserves linearization. Jittered backoff between attempts.
_DEADLOCK_RETRIES: Final[int] = 4
_DEADLOCK_BACKOFF_BASE_S: Final[float] = 0.05


class DeadlockRetriesExhaustedError(RuntimeError):
    """The deadlock-retry budget exhausted (the loud failure)."""


class ConcurrentLedgerFenceError(RuntimeError):
    """A cancelled terminal's exact-claim ledger write lost to a peer fence."""


def render_workflow_sql(schema: str, *, prefer_sql: bool = False) -> WorkflowSql:
    """Return the statement bundle for *schema* and pool topology."""
    return WorkflowSql.build(schema, prefer_sql=prefer_sql)


# ── Enqueue: the workflow-node insert ───────────────────────────────────


async def insert_node(conn: ConnLike, wsql: WorkflowSql, spec: NodeSpec) -> JobId:
    """Insert one workflow node row.

    A JOINED node (``deps_pending > 0``) is born in join-wait: metadata
    carries ``blocking_reason='join'`` (+ the declared consumers). Vanilla
    enqueues never set ``deps_pending`` (DEFAULT 0 — a semantic no-op for
    them). The parent column is the only parent truth (never derived from a
    node-id string); ``trace_id`` is stamped on the same insert.
    """
    if spec.deps_pending < 0:
        raise ValueError(f"deps_pending must be >= 0, got {spec.deps_pending}")
    if spec.parents and len(spec.parents) != spec.deps_pending:
        raise ValueError(
            f"deps_pending must equal the declared parent count "
            f"(deps_pending={spec.deps_pending}, parents={len(spec.parents)})"
        )
    if spec.map_index is not None:
        validate_map_index_identity(spec.map_index)
    if spec.map_index is not None and spec.map_index > MAP_INDEX_CEILING:
        # One all-five read on the caller's actual connection, never a nested
        # pool acquisition. All-bigint activates without restart; mixed widths
        # are a MapIndexSchemaError before this node or any declared edge writes.
        from taskq.workflows._emit import MapIndexExhaustedError

        bound = await resolve_map_index_domain(conn, wsql.schema)
        if spec.map_index > bound:
            raise MapIndexExhaustedError(
                f"the node {spec.step_key!r} carries map_index {spec.map_index} "
                f"past the schema's resolved five-carrier upper bound ({bound}) — "
                "the node insert refuses before writing the row"
            )
    node_id = JobId(new_uuid())
    await conn.execute(
        wsql.node_insert,
        node_id,
        spec.actor,
        spec.queue,
        _jsonb(spec.payload),
        spec.max_attempts,
        spec.retry_kind,
        spec.parent_id,
        spec.map_index,
        spec.step_key,
        spec.deps_pending,
        spec.trace_id,
        _jsonb(_join_metadata(spec.flow_id, spec.consumers, child_driven=spec.child_driven))
        if spec.deps_pending > 0
        else _jsonb(_metadata(spec.flow_id, blocking_reason=None)),
        spec.idempotency_scope,
        spec.idempotency_key,
        # the spec's own value — the column default 0 when the caller resolved
        # none (the pre-fix byte-identical row).
        spec.priority,
        # the spec's own value — the column NULL when the caller resolved none
        # (the pre-fix byte-identical row).
        spec.start_to_close,
        # the run's flow_id — one cohort per run on the round-robin queues.
        str(spec.flow_id),
        # NodeSpec validated the exact integer and complete SQL integer range;
        # NULL is the unchanged ordinary path.
        spec.required_worker_schema,
        *row_retry_curve(spec.retry_policy),
    )
    # The declared edges ride the same call (the exported edge writer): a
    # joined node's incoming edges are the join counter's only truth — the
    # join that never got them was a stranded invisible join (the rederive
    # arm's inner join on wf_edge enumerated it into nothing).
    if spec.parents:
        await conn.executemany(
            wsql.node_edge,
            [(node_id, parent, spec.flow_id, spec.failure_policy) for parent in spec.parents],
        )
    return node_id


# ── The deadlock retry  ───────────────────────────────────


async def _deadlock_retry[T](coro_factory: Callable[[], Awaitable[T]]) -> T:
    """Run *coro_factory* retrying on a real Postgres deadlock.

    Each attempt builds a fresh coroutine (the aborted TX had no effect;
    the retry is linearization-preserving). Backoff: jittered exponential —
    S311-scoped (timing jitter, not crypto). Generic in the awaited result
    (the TYPED door — the caller's result type survives the retry).
    """
    for attempt in range(_DEADLOCK_RETRIES + 1):
        try:
            return await coro_factory()
        except asyncpg.exceptions.DeadlockDetectedError:
            if attempt == _DEADLOCK_RETRIES:
                raise DeadlockRetriesExhaustedError(
                    f"deadlock retry budget exhausted after {_DEADLOCK_RETRIES + 1} attempts"
                ) from None
            await asyncio.sleep(
                deadlock_backoff_seconds(attempt, base=_DEADLOCK_BACKOFF_BASE_S, jitter=None)
            )
    raise AssertionError("unreachable: the retry loop returns or raises")  # pragma: no cover


# ── Finalize: tx1 + tx2 ─────────────────────────────────────────────────


def _jsonb_len(value: dict[str, object] | None) -> int | None:
    if value is None:
        return None
    return len(_jsonb(value).encode("utf-8"))


@dataclass(frozen=True, slots=True)
class _Tx1Outcome:
    applied: bool
    #: The verdict tx1 actually committed after any cancelled-run conversion.
    #: Tx2 and the caller must inherit this, never the body's requested outcome.
    outcome: Literal["succeeded", "failed", "cancelled", "crashed", "abandoned"] | None = None
    #: The error class tx1 actually committed — authoritative for every caller's
    #: projection, because the cancelled-run conversion may have replaced the
    #: body's class (a peer-cancelled node records ``CancelledByPeerFailure``,
    #: never the operator's ``WorkflowCancelled``).
    error_class: str | None = None
    intent_created: bool = False
    #: The run's own barrier declaration (the root's ``wf_chain_barrier`` stamp,
    #: read under tx1's entry lock): a barrier-declaring run's terminals settle
    #: their armed barrier in tx2, every other run pays nothing there.
    chain_barrier: bool = False


async def _classify_own_ledger_no_match(
    conn: ConnLike,
    wsql: WorkflowSql,
    ledger_id: JobId,
    flow_id: JobId,
    step_key: str,
    outcome: str,
) -> None:
    """The admitted terminal write matched nothing: classify the no-match
    on the row's OWN current state (one keyed read, only on this rare
    path). Already-terminal → the claim's own idempotent second arm (the
    deadline's exhausted route): logged, harmless. Missing → the
    retention-missing shape: logged, harmless (the recovery's read
    converges on the durable rows). Still-nonterminal → the running
    ledger phantom beside the terminal job row — the exact state the
    fence exists to prevent: raise, the tx rolls back, the machinery
    boundary owns the recovery."""
    row = await conn.fetchrow(
        f"SELECT status::text AS status, updated_at FROM {wsql.schema}.wf_step_ledger "
        "WHERE id = $1",
        ledger_id,
    )
    if row is not None and row["status"] == "fenced" and outcome == "cancelled":
        # A phantom fence can land after the recovery read re-stamped nothing
        # and before this terminal write. Its newer instant is not an
        # idempotent cancelled record. Roll the jobs terminal back with this
        # raise; the next recovery pass adopts the fenced row and settles it.
        raise ConcurrentLedgerFenceError(
            f"the workflow ledger's cancelled terminal lost its exact claim "
            f"(flow {flow_id}, step {step_key!r}, ledger {ledger_id}) to a "
            "concurrent fence; the transaction rolled back so recovery can retry"
        )
    if row is not None and row["status"] not in ("running", "awaited", "crashed"):
        logger.info(
            "wf.ledger-terminal-idempotent-nomatch",
            run_id=str(flow_id),
            node=step_key,
            ledger_status=row["status"],
        )
        return
    if row is None:
        logger.warning(
            "wf.ledger-terminal-retention-missing",
            kind="ledger_terminal_retention_missing",
            run_id=str(flow_id),
            node=step_key,
        )
        return
    raise RuntimeError(
        f"the workflow ledger's terminal write matched no current claim row "
        f"(flow {flow_id}, step {step_key!r}, the row is still {row['status']!r}) — "
        "the claim's exact id+instant identity refused it; the transaction "
        "rolled back and the machinery recovery owns the row"
    )


async def _run_tx1(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    worker_id: JobId,
    attempt: int,
    claim_epoch: int | None,
    outcome: Literal["succeeded", "failed", "cancelled", "crashed", "abandoned"],
    result: dict[str, object] | None,
    error_class: str | None,
    error_message: str | None,
    error_traceback: str | None,
    fork: ForkSpec | None,
    capture: dict[str, object] | None,
    step_key: str,
    map_index: int | None = None,
    ledger_id: JobId | None = None,
    ledger_claimed_at: datetime | None = None,
    emit_capacity: bool = False,
    terminal_effect: TerminalEffect | None = None,
    terminal_reason: TerminalEffectReason = "retry_exhausted",
    exit_descendants: Sequence[str] = (),
) -> _Tx1Outcome:
    """tx1 in one transaction: the fenced terminal mark; the ledger's
    terminal write; the fork's children + edges + join node. Returns
    whether the fence admitted the write (the rowcount gate tx2 keys on).
    A fenced write records the attempt 'fenced' on the ledger — never
    a running row left forever on a terminal flow.

    The claim's own RETURNING id when the caller
    holds it (*ledger_id* — ``LEDGER_TERMINAL_BY_ID_SQL``, the write pins
    exactly the claimed row): the epoch arbiter can carry several rows per
    (flow, step, attempt) — the parked attempt's 'awaited' history beside
    the resumed claim's terminal — so there is no by-attempt fallback and
    no caller may write history without its own claim identity."""
    async with conn.transaction():
        # Cancel takes the canonical root lock before its node cascade. Taking
        # the same root lock here arbitrates its commit against every fork and
        # terminal-effect decision without holding the lock across body code.
        # FOR UPDATE stays on the root only. The node's own facts need a
        # statement AFTER that lock is granted: scalar subqueries in this
        # locking SELECT keep the statement's pre-wait snapshot, so a peer
        # cascade committing while tx1 waits would otherwise be invisible and
        # the late body outcome would win over the already-committed cancel.
        root = await conn.fetchrow(
            f"SELECT status, run_epoch, metadata->>'workflow' AS workflow_name, "
            f"(metadata ? '{WF_CHAIN_BARRIER_KEY}') AS chain_barrier "
            f"FROM {wsql.schema}.jobs WHERE id = $1 FOR UPDATE",
            flow_id,
        )
        node = (
            await conn.fetchrow(
                f"SELECT (metadata ? 'wf_after_terminal_effect') AS durable_effect, "
                f"(cancel_phase <> 0 OR metadata ? 'cancel_phase') AS cancel_requested, "
                f"(metadata ? 'peer_cancel') AS peer_cancelled "
                f"FROM {wsql.schema}.jobs WHERE id = $1",
                job_id,
            )
            if root is not None
            else None
        )
        orig_outcome = outcome
        durable_effect = node["durable_effect"] if node is not None else None
        peer_cancelled = bool(node["peer_cancelled"]) if node is not None else False
        # THE CANCELLED VERDICT, from either carrier: the run's own cancel flip
        # (an operator cancel) or the NODE's cooperative mark (a fail-closed
        # peer cascade or a loop exhaustion that left this row running so its
        # own writer could record the terminal). Both mean the body's outcome
        # is not this run's story.
        cancelled_node = bool(node["cancel_requested"]) if node is not None else False
        if (
            root is not None
            and outcome in ("failed", "succeeded")
            and durable_effect is not True
            and (root["status"] == "cancelled" or cancelled_node)
        ):
            # Cancel before the winning terminal CAS owns the verdict: the
            # body's outcome cannot become a second causal story beside the
            # operator's. A FAILED body has no exhaustion effect — and a
            # body that IGNORED the cancellation flag and returned a result
            # must not land `succeeded` on a cancelled run (or fork its
            # children, or publish a result the cancelled run never
            # produced): the cancel is the run's final word, and the node
            # records it as `cancelled`. The materialized
            # `wf_after_terminal_effect` row stays exempt — its committed
            # intent is a durable obligation the cancel must not revoke.
            outcome = "cancelled"
            if root["status"] == "cancelled":
                error_class = "WorkflowCancelled"
                error_message = (
                    "workflow run was cancelled before terminal exhaustion"
                    if orig_outcome == "failed"
                    else "workflow run was cancelled before the node's result committed"
                )
            else:
                # The node was cooperatively cancelled by a peer's failure (or
                # a loop's exhaustion) while the root still runs: the durable
                # cause is the peer, not an operator.
                error_class = CANCEL_ORIGIN_PEER_FAILURE if peer_cancelled else "WorkflowCancelled"
                error_message = (
                    "the node was cancelled by a peer's failure before its result committed"
                    if peer_cancelled
                    else "the node was cancelled cooperatively before its result committed"
                )
            error_traceback = None
            capture = None
            result = None
            # The result was never the run's to publish, so nothing downstream
            # is forked on the strength of it.
            fork = None
        elif outcome == "cancelled" and root is not None:
            # Re-arbitrate an already-cancelled request under the root lock too.
            # The unwind door selects its provisional class before it reaches
            # this transaction; an operator cancel can commit in that window.
            # The root's committed verdict therefore outranks that earlier read.
            if root["status"] == "cancelled":
                error_class = "WorkflowCancelled"
            elif peer_cancelled:
                # A peer-cancelled row on a still-running root records the peer
                # cause, so the jobs row, ledger row and every projection agree.
                error_class = CANCEL_ORIGIN_PEER_FAILURE
        rec = await conn.fetchrow(
            wsql.terminal_mark,
            job_id,
            outcome,
            _jsonb(result),
            _jsonb_len(result),
            error_class,
            error_message,
            error_traceback,
            worker_id,
            attempt,
            claim_epoch,
        )
        if rec is None:
            # Fenced out (a reclaimed row, a cancelled flow, a wrong
            # worker): the ledger says 'fenced', tx2 never runs. The fence
            # targets the exact claim identity — the claim's own row id AND
            # its own RETURNING instant (the re-mint guard). There is no
            # four-expression no-id fallback in current production: the
            # epoch arbiter can carry several rows per (flow, step, attempt),
            # and an update keyed on those four alone rewrote the parked
            # attempt's 'awaited' history beside the current row. A stale
            # fence whose instant no longer matches is the DESIGNED stale
            # refusal (a re-minted row is the live winner's — its own
            # terminal writes it; the phantom arms own a lapsed row).
            if ledger_id is not None:
                await conn.execute(
                    wsql.ledger_fence_by_id, ledger_id, error_class, ledger_claimed_at
                )
            return _Tx1Outcome(applied=False)

        # THE LEDGER-TRUTH LAW: the won terminal CAS's ledger record keys the
        # claim's own identity (the ledger claim's RETURNING id + instant).
        # Every production claim threads it (the runner's step/loop/exit/
        # chain/ladder/defer routes; the loop's iteration terminal raises on
        # a missing claim) — the per-claim history has no by-attempt
        # fallback to recover a caller that lost its own identity, and none
        # may be manufactured here.
        if ledger_id is not None:
            written = await conn.execute(
                wsql.ledger_terminal_by_id,
                ledger_id,
                outcome,
                _jsonb(result),
                error_class,
                error_message,
                _jsonb(capture) if capture is not None else None,
                ledger_claimed_at,
            )
            # The one-row law (the admitted path): this claim WON the job
            # terminal CAS, so its own ledger row must take the terminal — a
            # write that matched nothing is either the already-terminal
            # idempotent no-op (this claim's own earlier arm wrote it — the
            # deadline's exhausted route's shape), a stale/retention loss
            # (the logged no-op behavior), or the running-ledger PHANTOM the
            # fence exists to prevent (raise; the tx rolls back).
            if written != "UPDATE 1":
                await _classify_own_ledger_no_match(
                    conn, wsql, ledger_id, flow_id, step_key, outcome
                )

        if exit_descendants and outcome == "succeeded":
            # The early exit's terminal and its downstream skips are ONE tx1.
            # A separate post-finalize write opened both a claimable race and
            # an unrecoverable terminal-to-skip crash window. The converted
            # outcome above is authoritative: a cancelled exit skips nothing.
            await conn.execute(
                wsql.exit_skip,
                flow_id,
                _jsonb({"skipped": True, "exit_from": step_key}),
                list(exit_descendants),
            )
        if fork is not None:
            await insert_fork(
                conn,
                wsql,
                flow_id=flow_id,
                parent_id=job_id,
                parent_step_key=step_key,
                fork=fork,
            )
        if (
            terminal_effect is not None
            and outcome == "failed"
            and root is not None
            and root["status"] != "cancelled"
        ):
            from taskq.workflows._effects import insert_terminal_effect

            run_epoch = root["run_epoch"]
            if type(run_epoch) is not int or run_epoch < 1:
                raise RuntimeError(
                    "a guarded terminal effect requires the root's durable positive run_epoch; "
                    "legacy NULL is not an effect identity"
                )
            flow_name = root["workflow_name"]
            if not isinstance(flow_name, str) or not flow_name:
                raise RuntimeError("terminal effect requires the durable registered workflow name")
            raw_record: object = rec["payload"]
            if isinstance(raw_record, str):
                raw_record = _json_loads(raw_record)
            record = cast(
                "object",
                raw_record.get("wf_item")
                if isinstance(raw_record, dict) and "wf_item" in raw_record
                else raw_record,
            )
            await insert_terminal_effect(
                conn,
                wsql,
                flow_id=flow_id,
                flow_name=flow_name,
                node_id=job_id,
                source_key=step_key,
                map_index=map_index,
                attempt=attempt,
                run_epoch=run_epoch,
                trace_id=rec["trace_id"],
                error_class=error_class,
                error_message=error_message,
                error_traceback=error_traceback,
                record=record,
                reason=terminal_reason,
                effect=terminal_effect,
            )
        # Emit-capacity terminal event rule in this same transaction, after
        # the winning terminal write under canonical root -> intent ->
        # winning-nodes lock order. Bounded flows run one indexed exact-marker
        # existence probe and derive capacity only when a marker is present;
        # unbounded flows skip it completely.
        intent_created = False
        if emit_capacity:
            from taskq.workflows._emit import emit_capacity_event

            intent_created = await emit_capacity_event(conn, wsql, flow_id=flow_id, probe=True)
        return _Tx1Outcome(
            applied=True,
            outcome=outcome,
            error_class=error_class,
            intent_created=intent_created,
            chain_barrier=bool(root["chain_barrier"]) if root is not None else False,
        )


async def _fire_and_deliver(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    join_id: JobId,
    fire_id: JobId,
    fired_by: str,
    reducers: dict[str, Callable[[], Awaitable[None]]] | None,
) -> FiredJoin | None:
    """One guarded fire + its delivery: the fire statement (the rowcount
    gate, the join-wait status, the flow-status EXISTS leg, the UNIQUE's
    exactly-once) → the winner → the reducer body inside the caller's tx2
    → one outbox row per declared consumer. ``None`` = the guard refused
    (another writer fired first, or the flow died): no outbox row, no body
    — the PK/legs did their job."""
    winner = await conn.fetchrow(wsql.fire, join_id, flow_id, fire_id, fired_by)
    if winner is None:
        return None
    fired = FiredJoin(
        join_job_id=JobId(winner["join_job_id"]),
        step_key=winner["step_key"],
        consumers=_consumer_bindings(winner["consumers"]),
    )
    if reducers is not None:
        body = reducers.get(winner["step_key"])
        if body is not None:
            # The exactly-once boundary is the fire's boundary, never the
            # body's: a raising reducer rolls tx2 back (the decrement, the
            # fire row and the outbox rows all roll back), the re-derivation
            # re-fires, and the body re-runs — at-least-once body execution,
            # stated.
            await body()
    if fired.consumers:
        # the consumer rows' trace_id is the join's own trace when it has one,
        # else the fire's id — every consumer of one fire shares one trace
        # chain, never a NULL trace on the drain's dispatch.
        trace_id = winner["trace_id"] or str(fire_id)
        await conn.executemany(
            wsql.outbox_insert,
            [
                (
                    new_uuid(),
                    fired.join_job_id,
                    flow_id,
                    c.step_key,
                    c.map_index,
                    _jsonb(
                        {
                            "actor": c.actor,
                            "queue": c.queue,
                            "payload": c.payload,
                            "trace_id": trace_id,
                            # The consumer's declared deadline: the binding's own
                            # resolution rides the fire's bindings (as
                            # seconds — the jsonb wire form the drain
                            # parses back); the undeclared consumer
                            # omits the key (the pre-fix bindings'
                            # shape byte-identical).
                            **(
                                {"start_to_close_s": c.start_to_close.total_seconds()}
                                if c.start_to_close is not None
                                else {}
                            ),
                        }
                    ),
                )
                for c in fired.consumers
            ],
        )
    return fired


async def _run_tx2(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    parent_id: JobId,
    reducers: dict[str, Callable[[], Awaitable[None]]] | None,
    outcome: Literal["succeeded", "failed", "cancelled", "crashed", "abandoned"] = "succeeded",
    step_key: str | None = None,
    map_index: int | None = None,
    error_class: str | None = None,
    error_message: str | None = None,
    error_traceback: str | None = None,
    notify_targets: list[dict[str, Any]] | None = None,
    barrier_settles: list[BarrierSettle] | None = None,
    settled_terminal_hooks: list[JobId] | None = None,
    skip_fan_in: bool = False,
    chain_barrier_probe: bool = False,
) -> tuple[tuple[DecrementHit, ...], tuple[FiredJoin, ...]]:
    """tx2 in one transaction: the guarded decrement (the edge ledger, the
    flow-status leg, ``deps_pending > 0``); rows hitting 0 → the guarded
    fire; the winner's reducer body runs inside tx2; the outbox rows ride
    the same tx.

    the FAILED-PARENT PROPAGATION, keyed on the OUTCOME (the
    composition invariant: ladder retries emit no terminal, so tx2 sees a
    failed child exactly once — at exhaustion):

    * ``succeeded`` (any non-failed terminal) — the decrement resolves
      every join counting this child (the shipped shape, unchanged).
    * ``failed`` — the edges' DECLARED POLICY splits the resolution:
      - fail_closed edges → the cascade (one statement: the joined node
        blocks with ``blocking_reason='failed_parent'`` naming this
        parent, the still-resting peers are peer-cancelled with the
        ``by='peer_failure', cascade_from=<node>`` record, a running peer is
        cooperatively marked, and the flow root fails once no runnable peer
        remains) — the join's side is resolved without a decrement (it must
        never become firable over a failed parent);
      - collect edges → the failure fans in (the typed FailureInfo item
        appended to the join row's ``failures``) + the decrement — the
        join fires when the last child terminalizes, strictly after every
        ladder attempt.
    * ``cancelled`` — the child resolves NOTHING: a cancelled node must not
      decrement its joins, because a cooperative cancel lands while the run's
      root is still 'running' and the decrement would fire a downstream join
      over a node whose work never happened. (An operator cancel's run is
      already terminal, so its decrement was always a no-op.)

    *chain_barrier_probe* rides a barrier-declaring run's terminal (the
    caller gates it on the node carrying no fork): a success or cancel terminal
    asks the armed barrier to settle (release on a drained chain, the
    cancelled-source terminal when the source was cancelled), and a failed
    terminal stamps the barrier fail-closed naming this row. A barrier-free run
    pays nothing.
    """
    async with conn.transaction():
        if outcome == "failed":
            targets = await _resolve_failed_parent(
                conn,
                wsql,
                flow_id=flow_id,
                parent_id=parent_id,
                step_key=step_key or "",
                map_index=map_index,
                error_class=error_class,
                error_message=error_message,
                error_traceback=error_traceback,
                settled_terminal_hooks=settled_terminal_hooks,
            )
            if notify_targets is not None:
                notify_targets.extend(targets)
            dec_rows = await conn.fetch(wsql.decrement_absorbed, parent_id, flow_id)
        elif outcome == "cancelled":
            dec_rows = []
        else:
            if skip_fan_in:
                assert step_key is not None  # finalize_node's skip route always names its node
                # The skip's fan-in belongs to the COMMITTED outcome. Doing it
                # before tx1 would publish a Skipped item even when a
                # cooperative cancel converted that success to cancelled.
                await fan_in_skip(
                    conn,
                    wsql,
                    flow_id=flow_id,
                    parent_id=parent_id,
                    step_key=step_key,
                    map_index=map_index,
                )
            dec_rows = await conn.fetch(wsql.decrement, parent_id, flow_id)
        hits = tuple(DecrementHit(JobId(r["id"]), r["deps_pending"]) for r in dec_rows)

        fired: list[FiredJoin] = []
        for hit in hits:
            if hit.deps_pending != 0:
                continue
            result = await _fire_and_deliver(
                conn,
                wsql,
                flow_id=flow_id,
                join_id=hit.join_job_id,
                fire_id=JobId(new_uuid()),
                fired_by="finalize",
                reducers=reducers,
            )
            if result is not None:
                fired.append(result)
        if chain_barrier_probe:
            # The armed barrier's own settle, in this terminal's transaction:
            # the release, the cancelled-source terminal (or the fail-closed
            # fence) commits with the terminal that made it decidable, so no
            # later reader sees a decided chain beside a still-armed barrier.
            # The report travels back to the caller, which publishes its
            # telemetry only after the commit — this transaction can still
            # roll back (the deadlock retry is the common case), and a
            # settlement that never committed must leave no counter behind.
            from taskq.workflows._barrier import (
                settle_flow_chain_barriers,
                stamp_failed_chain_barrier,
            )

            if outcome in ("failed", "crashed", "abandoned"):
                assert step_key is not None  # _run_tx2's rows always name their node
                settle = await stamp_failed_chain_barrier(
                    conn,
                    wsql,
                    flow_id=flow_id,
                    step_key=step_key,
                    failed_node_id=parent_id,
                )
            else:
                # ``succeeded`` or ``cancelled``: the chain source reached a
                # state the barrier settles from.
                settle = await settle_flow_chain_barriers(conn, wsql, flow_id=flow_id)
            if barrier_settles is not None:
                barrier_settles.append(settle)
        return hits, tuple(fired)


async def _resolve_failed_parent(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    parent_id: JobId,
    step_key: str,
    map_index: int | None,
    error_class: str | None,
    error_message: str | None,
    error_traceback: str | None,
    settled_terminal_hooks: list[JobId] | None = None,
) -> list[dict[str, Any]]:
    """The failed-parent resolution — both arms, one tx, set-based:

    * the fail_closed cascade (the flow-scoped transition set; the
      statement is a no-op when no fail_closed edge counts this parent);
    * the collect fan-in (the FailureInfo item per collect join; the
      statement is a no-op when no collect edge counts this parent).

    The fan-in's attempt HISTORY is read from the ledger inside the
    cascade's tx (the ledger is truth); the item embeds the estate's
    ErrorInfo envelope (the engine constructs it through the typed door —
    the bound constants apply here too, never re-spelled SQL-side).

    Returns the post-commit cancel-notification targets: the workers holding
    a peer this cascade cooperatively marked (its row stays `running`, so its
    own writer records the terminal — the wake-up only saves it a poll
    interval, and the heartbeat cancel poll is the durable backstop).
    """
    # Canonical root-first lock order: lock the flow root row before any
    # cascade block stamps, peer cancellations, or node/fan-in writes so
    # drain transactions (root -> intent -> candidate CAS) and failure
    # cascades never deadlock. Missing root aborts tx2 fail-closed before any
    # write (leaving the committed tx1 child terminal intact).
    root_id = await conn.fetchval(wsql.emit_root_lock, flow_id)
    if root_id is None:
        from taskq.workflows.api._runner_errors import WorkflowRootMissingError

        raise WorkflowRootMissingError(flow_id, parent_id)
    # the fail-closed CASCADE — the record names the failed parent: the block
    # stamp (metadata.failed_parent), the peer-cancel record (the cancel-origin
    # marker + metadata.peer_cancel.cascade_from), and the flow's own failure
    # ride this statement.
    cascade_stamp = {
        "blocking_reason": BLOCKING_REASON_FAILED_PARENT,
        "failed_parent": str(parent_id),
        "failed_step": step_key,
    }
    peer_record = {"peer_cancel": {"by": "peer_failure", "cascade_from": str(parent_id)}}
    cascade_row = await conn.fetchrow(
        wsql.fail_closed_cascade,
        parent_id,
        _jsonb(cascade_stamp),
        CANCEL_ORIGIN_PEER_FAILURE,
        _jsonb(peer_record),
    )
    # THE POST-WIN FENCE (its own statement, its own snapshot — the same law
    # the gated root failure below obeys): the cascade's RETURNING names the
    # epoch it locked, but a claim committed while it waited for that lock is
    # invisible to the cascade's own ledger read, so the cascade cannot fence
    # it. This statement's snapshot follows the cascade's write, so it sees
    # every claim that committed before the win and fences the peers' current
    # claims. ONE statement for the whole peer set (ids, never a loop).
    if cascade_row is not None:
        cancelled_ids = list(cascade_row.get("cancelled_ids") or ())
        if cancelled_ids:
            await conn.execute(
                wsql.fence_cancelled_claims,
                cancelled_ids,
                CANCEL_ORIGIN_PEER_FAILURE,
            )
    notify_targets: list[dict[str, Any]] = []
    if cascade_row is not None:
        from taskq.workflows.api._runner_exit import (
            _notify_targets_from,  # pyright: ignore[reportPrivateUsage]  # Why: one decoder for the shared cancel-notify transport, beside the transport helper it feeds.
        )

        notify_targets = _notify_targets_from(cascade_row.get("notify_targets"))
    # Unresolved-live gate: `flow_failed` fails the root only when no
    # unresolved live node remains (a promoted pending source counts as
    # unresolved live work). When the gate withholds root failure (because
    # a concurrent drain just promoted a source), do not run the non-drainage
    # fence — fencing a parked source under a live run would strand it.
    # Because the caller already holds the root lock, running `flow_failed_gated`
    # as its own statement takes a fresh READ COMMITTED snapshot that sees
    # any promotion committed while waiting on the root lock.
    flow_actually_failed = False
    if cascade_row is not None and int(cascade_row["blocked"]) >= 1:
        failed_row = await conn.fetchrow(
            wsql.flow_failed_gated,
            flow_id,
            CANCEL_ORIGIN_PEER_FAILURE,
        )
        flow_actually_failed = failed_row is not None and int(failed_row["flow_failed"]) == 1
    # Durable non-drainage refusal: run in this same failure-cascade
    # transaction only when the root terminal `failed` actually committed.
    # Any exact parked source still holding un-emitted work (including a
    # first-page park with no committed cursor) is fenced without spending a
    # logical attempt or overwriting the child's error.
    if flow_actually_failed:
        from taskq.workflows._emit import fence_not_draining_parked_sources

        await fence_not_draining_parked_sources(
            conn,
            wsql,
            flow_id=flow_id,
            child_id=parent_id,
            child_step_key=step_key,
        )
        # The gated failure withholds while any ordinary member can still work,
        # so a root this statement failed has a drained graph: settle its
        # run-level terminal hook in the same transaction.
        from taskq.workflows._effects import settle_terminal_hook_for_flow

        if (
            await settle_terminal_hook_for_flow(conn, wsql, flow_id)
            and settled_terminal_hooks is not None
        ):
            settled_terminal_hooks.append(flow_id)

    # the absorbed fan-in (collect | maybe) — the typed partial result's
    # failure items. The ledger's attempt rows for this child are the
    # history; the item is appended inside the same tx (a rolled-back tx
    # rolls the item back — the re-fire re-derives it). Each item names
    # the policy that absorbed it (the edge's own declared policy — the
    # envelope must not lie about which policy ran).
    fanin_rows = await conn.fetch(
        wsql.collect_fan_in,
        parent_id,
        flow_id,
        step_key,
        map_index,
    )
    for row in fanin_rows:
        # The ledger's attempt history arrives as the statement's jsonb agg
        # (str on un-coded connections — the seam parses; the wire shape is
        # [attempt, error_class, error_message] rows, the item's own).
        raw_attempts: Any = (
            _json_loads(row["attempts"]) if isinstance(row["attempts"], str) else row["attempts"]
        )
        assert isinstance(raw_attempts, list)
        attempts: list[tuple[int, str | None, str | None]] = [
            (
                int(a["attempt"]),  # pyright: ignore[reportUnknownArgumentType,reportIndexType]  # Why: the Any-contract walk (the parse hands back Unknown members); the assert above is the runtime guard, the ledger wrote ints.
                a.get("error_class"),  # pyright: ignore[reportUnknownArgumentType,reportIndexType]  # Why: same walk.
                a.get("error_message"),  # pyright: ignore[reportUnknownArgumentType,reportIndexType]  # Why: same walk.
            )
            for a in raw_attempts  # pyright: ignore[reportUnknownVariableType]  # Why: same walk.
        ]
        # The edge's own declared policy — the statement's WHERE already
        # constrains it to the absorbing vocabulary (collect | maybe);
        # the assert is the runtime guard behind the typed door.
        policy = row["policy"]
        assert policy in ("collect", "maybe"), policy
        item = FailureInfo(
            node_key=step_key,
            map_index=map_index,
            error=ErrorInfo(
                error_class=error_class or "",
                error_message=error_message or "",
                error_traceback=error_traceback,
            ),
            attempts=tuple(attempts),
            policy=policy,  # the edge's own declared policy (the assert above is the guard)
        )
        await conn.execute(
            wsql.collect_fan_in_append,
            row["join_job_id"],
            _jsonb(item.to_json()),
            FANIN_FAILURES_BYTE_CAP,
        )
    return notify_targets


async def fan_in_skip(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    parent_id: JobId,
    step_key: str,
    map_index: int | None,
) -> int:
    """The SKIP fan-in: a skipped child fans into its collect joins as a
    FailureInfo item with an EMPTY attempt history — **a skip is not an
    attempt** (the measured invariant): ZERO ledger rows are
    written, zero terminal rows, zero attempts — the child's only trace is
    the item on the join row (wf_step_ledger stays claim/attempt history
    and replay data; the status reconstruction reads the committed node
    rows — current jobs rows are the current-node record).

    Returns the number of absorbing joins the skip fanned into."""
    fanin_rows = await conn.fetch(
        wsql.collect_fan_in,
        parent_id,
        flow_id,
        step_key,
        map_index,
    )
    for row in fanin_rows:
        # The statement's WHERE constrains the policy to the absorbing
        # vocabulary (collect | maybe) — the assert is the typed door's
        # runtime guard.
        policy = row["policy"]
        assert policy in ("collect", "maybe"), policy
        item = FailureInfo(
            node_key=step_key,
            map_index=map_index,
            error=ErrorInfo(
                error_class="Skipped",
                error_message="the child was skipped (a skip is not an attempt)",
                error_traceback=None,
            ),
            attempts=(),
            policy=policy,
        )
        await conn.execute(
            wsql.collect_fan_in_append,
            row["join_job_id"],
            _jsonb(item.to_json()),
            FANIN_FAILURES_BYTE_CAP,
        )
    return len(fanin_rows)


class _Unset:
    """Private sentinel distinguishing an omitted ``redact=`` from explicit ``None``."""

    __slots__ = ()


_UNSET: Final[_Unset] = _Unset()


async def finalize_node(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    worker_id: JobId,
    attempt: int,
    claim_epoch: int | None,
    outcome: Literal["succeeded", "failed", "cancelled", "crashed", "abandoned"],
    result: dict[str, object] | None = None,
    error_class: str | None = None,
    error_message: str | None = None,
    error_traceback: str | None = None,
    fork: ForkSpec | None = None,
    reducers: dict[str, Callable[[], Awaitable[None]]] | None = None,
    capture_policy: str = "errors-only",
    capture_max_bytes: int = 8 * 1024,
    redact: Callable[[str], str] | _Unset | None = _UNSET,
    node_input: str | None = None,
    map_index: int | None = None,
    ledger_id: JobId | None = None,
    ledger_claimed_at: datetime | None = None,
    emit_capacity: bool = False,
    terminal_effect: TerminalEffect | None = None,
    terminal_reason: TerminalEffectReason = "retry_exhausted",
    skip_fan_in: bool = False,
    exit_descendants: Sequence[str] = (),
) -> FinalizeResult:
    """Finalize one workflow node: tx1 then (rowcount-gated) tx2.

    The attempt-fence: *attempt* is the fencing token — the terminal-mark
    CAS requires ``attempt = $n`` (and the worker + claim-epoch fences), so
    a zombie's write from an abandoned attempt loses to the reclaim +
    re-claim's fresh attempt (the attempt-fencing law). A fenced finalize records the
    attempt 'fenced' on the ledger and reports ``applied=False``.

    The LEDGER TERMINAL's key: *ledger_id* (the claim's own RETURNING id —
    ``LedgerClaim.ledger_id``). Every production caller threads the
    claimed row's own id, so the write touches exactly the claimed row
    — two map children of one step key never overwrite each other's
    outcome. The identity is not optional: a finalize asked to apply a
    terminal with no *ledger_id* is refused (``applied=False``, nothing
    written) — an applied terminal without its claim identity would
    leave the claim's history row 'running' beside the terminal node,
    the split state the ledger-terminal-atomic rule forbids. (The
    former arbiter-tuple fallback keyings keyed with *map_index* were
    deleted with the by-id keying's adoption.)

    *emit_capacity* gates the bounded run's emit-capacity terminal probe inside
    tx1 (one indexed exact-marker probe; only a marker-positive probe
    derives capacity and may create the durable promotion intent). It is a
    declaration fact of the run, never a wake seat: no promotion executes
    here.

    *exit_descendants* is the early exit's compiled skip closure. Its rows
    terminalize in the same tx1 as the exited node, so neither a barrier nor
    an ordinary consumer can run in a terminal-to-skip gap; a cancelled or
    fenced exit writes no skips."""
    if outcome == "failed" and isinstance(redact, _Unset):
        raise TypeError(
            "finalize_node(..., outcome='failed') requires an explicit redact= "
            "argument (pass redact=None when no custom hook is declared)"
        )
    effective_redact: Callable[[str], str] | None = None if isinstance(redact, _Unset) else redact

    # THE LEDGER-TRUTH LAW, fail closed at the door: an APPLIED terminal
    # must carry its claim's ledger identity. The history write keys the
    # claim's own RETURNING id (LEDGER_TERMINAL_BY_ID_SQL) — a finalize
    # with no id in hand can never pin that write, and applying its
    # terminal anyway would leave the claim's own history row 'running'
    # beside the terminal job row: the split state the
    # ledger-terminal-atomic rule forbids. No production caller reaches
    # this refusal (every route threads its claim's id; the loop's
    # iteration terminal and the disposition primitive raise on a missing
    # claim), so the door narrows to exactly the identity-less caller —
    # refused with the fenced shape, nothing written.
    if ledger_id is None:
        return FinalizeResult(applied=False, attempt=None)

    assert_valid_transition("running", outcome, job_id)

    # the finalize's reducers are resolvable outside this call's stack — the
    # sweep's healing pass runs the fired join's body from the registered
    # definition (the flow root's stamped workflow name resolves it in any
    # process — the durable leg), falling through to this process's cache (the
    # memo below) only for a flow the registry cannot resolve (see
    # workflows/_reducers.py). Registered before tx1: a fenced-out finalize
    # registers nothing harmful (the cache keys by join step key; a body that
    # never fires is never run).
    if reducers:
        register_flow_reducers(flow_id, reducers)

    # Failure IO-capture rides tx1 (a row already being updated); the success
    # path writes nothing extra ("all" is reserved and does not capture on
    # success). The failure's error text is redacted ONCE, here, before any
    # writer reads it: tx1's job + ledger rows, tx2's fan-in envelope and the
    # terminal-effect record all persist this same value. The message and
    # traceback bounds apply AFTER redaction, so an expanding hook cannot
    # exceed them and a secret spanning the cut is masked first.
    # The capture then re-runs only the built-in chain over that redacted
    # error and the hook over the still-raw input, so a non-idempotent hook
    # is never invoked twice on one string.
    capture: dict[str, object] | None = None
    if outcome == "failed":
        flow_id_str = str(flow_id)
        if error_message is not None:
            error_message = redact_capture(
                error_message,
                redact=effective_redact,
                fail_closed=True,
                flow_id=flow_id_str,
                step_key=step_key,
            )[:MESSAGE_TERMINAL_MAX]
        if error_traceback is not None:
            error_traceback = redact_capture(
                error_traceback,
                redact=effective_redact,
                fail_closed=True,
                flow_id=flow_id_str,
                step_key=step_key,
            )[: ErrorInfo.ERROR_TRACEBACK_MAX_CHARS]
        capture = build_capture(
            policy=capture_policy,
            node_input=node_input,
            error=error_message,
            max_bytes=capture_max_bytes,
            redact=effective_redact,
            fail_closed=True,
            error_already_redacted=True,
            flow_id=flow_id_str,
            step_key=step_key,
        )

    async def _tx1() -> _Tx1Outcome:
        async with pool.acquire() as conn:
            return await _run_tx1(
                conn,
                wsql,
                flow_id=flow_id,
                job_id=job_id,
                worker_id=worker_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
                outcome=outcome,
                result=result,
                error_class=error_class,
                error_message=error_message,
                error_traceback=error_traceback,
                fork=fork,
                capture=capture,
                step_key=step_key,
                map_index=map_index,
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
                emit_capacity=emit_capacity,
                terminal_effect=terminal_effect,
                terminal_reason=terminal_reason,
                exit_descendants=exit_descendants,
            )

    tx1 = await _deadlock_retry(_tx1)
    applied = tx1.applied
    if not applied:
        return FinalizeResult(applied=False, attempt=None)
    committed_outcome = tx1.outcome
    assert committed_outcome is not None  # every applied tx1 returns its committed verdict
    notify_targets: list[dict[str, Any]] = []
    settles: list[BarrierSettle] = []
    settled_terminal_hooks: list[JobId] = []

    async def _tx2() -> tuple[tuple[DecrementHit, ...], tuple[FiredJoin, ...]]:
        # The attempt's own notify list: a `_deadlock_retry` attempt that rolls
        # back must discard what its rolled-back cascade reported, so the list
        # is copied into the post-commit holder only on a clean return. The
        # barrier settlement report follows the same rule: a rolled-back tx2
        # settled nothing, so its telemetry must never be published.
        attempt_targets: list[dict[str, Any]] = []
        attempt_settles: list[BarrierSettle] = []
        attempt_terminal_hooks: list[JobId] = []
        async with pool.acquire() as conn:
            result = await _run_tx2(
                conn,
                wsql,
                flow_id=flow_id,
                parent_id=job_id,
                reducers=reducers,
                outcome=committed_outcome,
                step_key=step_key,
                map_index=map_index,
                error_class=error_class,
                error_message=error_message,
                error_traceback=error_traceback,
                notify_targets=attempt_targets,
                barrier_settles=attempt_settles,
                settled_terminal_hooks=attempt_terminal_hooks,
                skip_fan_in=skip_fan_in,
                # A run that declares a chain barrier settles it here — but
                # only a node that forked nothing: an intermediate hop of a
                # chain cannot have drained it, and the barrier's own terminal
                # re-probe is the one cheap no-op. The declaration rides the
                # root row tx1 read under its entry lock (zero extra reads for
                # a barrier-free run).
                chain_barrier_probe=tx1.chain_barrier and fork is None,
            )
        notify_targets[:] = attempt_targets
        settles[:] = attempt_settles
        settled_terminal_hooks[:] = attempt_terminal_hooks
        return result

    _, fired = await _deadlock_retry(_tx2)
    if settled_terminal_hooks:
        # The gated root failure committed its intent in tx2. Delivery is
        # strictly post-commit and best-effort; the leader remains its backstop.
        from taskq.workflows._effects import deliver_settled_terminal_intents

        await deliver_settled_terminal_intents(pool, wsql)
    if settles:
        # Publish settlement counters/logs strictly after tx2 commits.
        from taskq.workflows._barrier import record_chain_barrier_settlements

        for settle in settles:
            record_chain_barrier_settlements(settle, schema=wsql.schema)
    if notify_targets:
        # STRICTLY POST-COMMIT: the peers the cascade marked cooperatively are
        # still running, and this is the wake-up that tells their workers the
        # mark landed. Best-effort by design (the heartbeat cancel poll is the
        # durable backstop), and the lazy import keeps the module graph acyclic
        # (`api/_runner_exit.py` imports this module at module scope).
        from taskq.workflows.api._runner_exit import (
            _notify_cancel_targets,  # pyright: ignore[reportPrivateUsage]  # Why: one transport owner for every cancel seat — the helper stays in the module whose transport pins cover it.
        )

        await _notify_cancel_targets(schema=wsql.schema, pool=pool, targets=notify_targets)
    return FinalizeResult(
        applied=True,
        attempt=attempt,
        outcome=committed_outcome,
        error_class=tx1.error_class,
        fired=fired,
        intent_created=tx1.intent_created,
    )
