"""Workflow decision persistence: the pool-backed sink and engine decision events.

Workflow steps persist actor decisions through :class:`PoolDecisionSink`, the
``DecisionSink`` implementation backed by the runner's own asyncpg pool and
:class:`~taskq.workflows._sql.WorkflowSql` bundle. Engine transitions persist
their compact metadata on ``jobs.metadata`` inside the transition's existing
SQL write (zero extra round trips) and emit best-effort post-commit decision
events through the same sink. Every envelope, bound, and redaction rule is the
shared :mod:`taskq._decisions` contract.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Literal, cast

import structlog
from tors import truncate_to_bounds

from taskq._decisions import (
    DecisionAttemptState,
    DecisionCoordinates,
    DecisionReceipt,
)
from taskq._decisions import record_decision as _record_decision
from taskq._io_redact import WalkBudget, bounded_value_view
from taskq._json import dumps_jsonb_str, dumps_str
from taskq.backend._protocol import JobId
from taskq.obs import get_logger
from taskq.workflows._capture import redact_capture

if TYPE_CHECKING:
    import asyncpg

    from taskq.workflows._sql import WorkflowSql

__all__ = [
    "PoolDecisionSink",
    "SkipCause",
    "emit_cache_hit",
    "emit_exit_selected",
    "emit_loop_completed",
    "emit_route_decisions",
    "emit_step_skipped",
    "exit_metadata",
    "loop_outcome_metadata",
    "route_metadata",
    "skip_metadata",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The durable engine-decision event names.
ROUTE_SELECTED_DECISION = "route.selected"
ROUTE_REJECTED_DECISION = "route.rejected"
EXIT_SELECTED_DECISION = "exit.selected"
STEP_SKIPPED_DECISION = "step.skipped"
LOOP_COMPLETED_DECISION = "loop.completed"
CACHE_HIT_DECISION = "cache.hit"

#: Why a node row was marked skipped. ``"route"`` is reserved for a route that
#: materialises skipped arm rows; typed route forks only create chosen rows.
type SkipCause = Literal["predicate", "exit", "route"]
type LoopOutcome = Literal["refine", "done"]

#: The bounded preview the ``wf_exit`` metadata carries: small enough to keep a
#: job's metadata compact, bounded before redaction so a huge exit payload pays
#: no unbounded walk.
_EXIT_SUMMARY_BUDGET = WalkBudget(max_depth=6, max_nodes=64, max_chars=512)
_EXIT_SUMMARY_CHARS = 512
_EXIT_SUMMARY_SUFFIX = "… [truncated]"


class PoolDecisionSink:
    """``DecisionSink`` over the workflow runner's asyncpg pool.

    One short transaction; the checkout is bounded by the runner's
    ``acquire_timeout`` and the insert by the same server-side deadline, so
    best-effort persistence cannot park a step behind a database lock.
    Sink failures propagate to :func:`taskq._decisions.record_decision`, which
    logs the classified warning, bumps the metric, and returns an honest
    receipt.
    """

    __slots__ = ("_acquire_timeout", "_pool", "_wsql")

    def __init__(
        self,
        pool: asyncpg.Pool,
        wsql: WorkflowSql,
        *,
        acquire_timeout: float | None = None,
    ) -> None:
        self._pool = pool
        self._wsql = wsql
        self._acquire_timeout = acquire_timeout

    async def append_decision_event(self, job_id: JobId, envelope: dict[str, object]) -> int:
        async with (
            self._pool.acquire(timeout=self._acquire_timeout) as conn,
            conn.transaction(),
        ):
            if self._acquire_timeout is not None:
                timeout_ms = max(1, int(self._acquire_timeout * 1000))
                await conn.execute(
                    "SELECT set_config('statement_timeout', $1, true)", str(timeout_ms)
                )
            event_id = await conn.fetchval(
                self._wsql.decision_event_insert, job_id, dumps_jsonb_str(envelope)
            )
        return int(event_id)


def route_metadata(
    chosen: Sequence[tuple[str, str | None]],
    declared_arms: Sequence[str],
) -> dict[str, object]:
    """The compact ``wf_route`` metadata for one route decision.

    ``chosen`` holds one ``(arm_tag, target_step_key)`` pair per selected arm
    (``None`` target when the chain's route ends at ``DONE``), and ``skipped``
    lists the declared arms no selected element routed to.
    """
    chosen_arms = {arm for arm, _ in chosen}
    return {
        "chosen": [{"arm": arm, "target": target} for arm, target in chosen],
        "skipped": [arm for arm in declared_arms if arm not in chosen_arms],
    }


def skip_metadata(cause: SkipCause, source: str) -> dict[str, object]:
    """The compact ``wf_skip`` metadata for one skipped node row."""
    return {"cause": cause, "source": source}


def loop_outcome_metadata(outcome: LoopOutcome, iteration: int) -> dict[str, object]:
    """The compact ``wf_loop_outcome`` metadata for one loop iteration."""
    return {"outcome": outcome, "iteration": iteration}


def exit_metadata(
    step_key: str,
    value: object,
    tag: str,
    *,
    redact: Callable[[str], str] | None = None,
) -> dict[str, object]:
    """The compact ``wf_exit`` metadata for the node that returned ``Exit``.

    ``value`` is the already jsonable exit payload; ``tag`` names the payload
    type the body returned. The summary is a bounded, redacted JSON preview.
    """
    view = bounded_value_view(value, budget=_EXIT_SUMMARY_BUDGET)
    summary = dumps_str(view.value)
    if redact is not None:
        summary = redact_capture(summary, redact=redact, fail_closed=True, step_key=step_key)
    if len(summary) > _EXIT_SUMMARY_CHARS:
        head_chars = _EXIT_SUMMARY_CHARS - len(_EXIT_SUMMARY_SUFFIX)
        summary = truncate_to_bounds(summary, head_chars, boundary="grapheme") + (
            _EXIT_SUMMARY_SUFFIX
        )
    return {"exit_from": step_key, "tag": tag, "summary": summary}


async def _record_engine_decision(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    job_id: JobId,
    name: str,
    outcome: str,
    data: Mapping[str, object],
    step_key: str | None = None,
    map_index: int | None = None,
    attempt: int | None = None,
    claim_epoch: int | None = None,
    iteration: int | None = None,
    acquire_timeout: float | None = None,
) -> DecisionReceipt:
    return await _record_decision(
        sink=PoolDecisionSink(pool, wsql, acquire_timeout=acquire_timeout),
        # Engine decisions are outside the 64-per-attempt actor cap: a fresh
        # bookkeeping state keeps them off every actor context's counter.
        state=DecisionAttemptState(),
        log=logger.bind(job_id=str(job_id), step_key=step_key, origin="engine"),
        coordinates=DecisionCoordinates(
            job_id=job_id,
            origin="engine",
            step_key=step_key,
            map_index=map_index,
            attempt=attempt,
            claim_epoch=claim_epoch,
            iteration=iteration,
        ),
        name=name,
        outcome=outcome,
        data=data,
    )


async def emit_route_decisions(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
    route: Mapping[str, object],
    acquire_timeout: float | None = None,
) -> None:
    """Emit ``route.selected`` (and ``route.rejected`` when arms were skipped)."""
    chosen = cast("list[object]", route.get("chosen") or [])
    skipped = cast("list[object]", route.get("skipped") or [])
    await _record_engine_decision(
        pool,
        wsql,
        job_id=job_id,
        name=ROUTE_SELECTED_DECISION,
        outcome="selected",
        data={"source": step_key, "chosen": chosen, "skipped": skipped},
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
        acquire_timeout=acquire_timeout,
    )
    if skipped:
        await _record_engine_decision(
            pool,
            wsql,
            job_id=job_id,
            name=ROUTE_REJECTED_DECISION,
            outcome="rejected",
            data={"source": step_key, "arms": skipped},
            step_key=step_key,
            map_index=map_index,
            attempt=attempt,
            claim_epoch=claim_epoch,
            acquire_timeout=acquire_timeout,
        )


async def emit_exit_selected(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
    exit: Mapping[str, object],
    skipped_keys: Sequence[str],
    acquire_timeout: float | None = None,
) -> None:
    """Emit ``exit.selected`` for the node that returned ``Exit``."""
    await _record_engine_decision(
        pool,
        wsql,
        job_id=job_id,
        name=EXIT_SELECTED_DECISION,
        outcome="exit",
        data={
            "exit_from": step_key,
            "tag": exit.get("tag"),
            "skipped": list(skipped_keys),
        },
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
        acquire_timeout=acquire_timeout,
    )


async def emit_step_skipped(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    job_id: JobId,
    step_key: str,
    cause: SkipCause,
    source: str,
    map_index: int | None = None,
    attempt: int | None = None,
    claim_epoch: int | None = None,
    acquire_timeout: float | None = None,
) -> None:
    """Emit ``step.skipped`` for one node row skipped without running."""
    await _record_engine_decision(
        pool,
        wsql,
        job_id=job_id,
        name=STEP_SKIPPED_DECISION,
        outcome=cause,
        data={"source": source},
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
        acquire_timeout=acquire_timeout,
    )


async def emit_loop_completed(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
    iteration: int,
    outcome: LoopOutcome,
    acquire_timeout: float | None = None,
) -> None:
    """Emit ``loop.completed`` for one finished loop iteration."""
    await _record_engine_decision(
        pool,
        wsql,
        job_id=job_id,
        name=LOOP_COMPLETED_DECISION,
        outcome=outcome,
        data={"iteration": iteration},
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
        iteration=iteration,
        acquire_timeout=acquire_timeout,
    )


async def emit_cache_hit(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    attempt: int,
    claim_epoch: int,
    address: str,
    source_run_id: str,
    stored_at: datetime,
    acquire_timeout: float | None = None,
) -> None:
    """Emit ``cache.hit`` for a node whose result was served from the cache."""
    await _record_engine_decision(
        pool,
        wsql,
        job_id=job_id,
        name=CACHE_HIT_DECISION,
        outcome="hit",
        data={
            "step_key": step_key,
            "address": address,
            "source_run_id": source_run_id,
            "stored_at": stored_at.isoformat(),
        },
        step_key=step_key,
        map_index=map_index,
        attempt=attempt,
        claim_epoch=claim_epoch,
        acquire_timeout=acquire_timeout,
    )
