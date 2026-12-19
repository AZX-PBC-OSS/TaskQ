"""Chain-step router finalize: the body's typed outcome selects at most one
forked child, with no fan-in.

Module homes: the chain's declaration verbs live in
``taskq.workflows.chain`` (``chain_start``/``chain_source``/``Route``);
the routing machinery (the fork-at-finalize) in the engine; the runner's
routed-finalize face here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol

import asyncpg

from taskq.backend._protocol import JobId
from taskq.workflows._decision_events import emit_route_decisions, route_metadata
from taskq.workflows.api._runner_codec import encode_result
from taskq.workflows.chain import outcome_tag
from taskq.workflows.engine import finalize_node

if TYPE_CHECKING:
    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows._types import FinalizeResult

__all__ = ["ChainOps"]


class _ChainHost(Protocol):
    """The runner surface the chain finalize reads (the split's typed
    seam — the fields live on the runner, the machinery here)."""

    pool: asyncpg.Pool
    wsql: WorkflowSql
    _worker_id: JobId
    #: Host-side gate for bounded-run emit-capacity probes and post-COMMIT
    #: drain triggering.
    _emit_capacity: bool
    #: The runner's pool-checkout bound (its own settlement deadline).
    _acquire_timeout: float

    async def _drain_created_intent(self, flow_id: JobId, intent_created: bool) -> None: ...


class ChainOps(_ChainHost):
    """The runner's chain/router mixin (the machinery's home; the runner
    composes it)."""

    __slots__ = ()

    async def _finalize_chain_step(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        step_key: str,
        chain: Any,
        outcome: object,
        payload_doc: dict[str, object],
        *,
        claim_epoch: int = 0,
        run_priority: int | None = None,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
    ) -> FinalizeResult:
        """The body's typed
        outcome is the router's decision —

        * an arm to a step key → the certified fork-at-finalize carries
          AT MOST one child (no fan-in, no join): the record's payload
          rides the row's own (verbatim), its identity (``map_index``)
          and trace ride forward (the refuted-claim discipline);
        * DONE → no fork (the chain ends here);
        * an outcome with no arm → the LOUD refusal: the step
          terminal-FAILS with ``error_class='RouterNotTotal'`` — the
          record names the defect, the chain visibly dies, never
          silently drops (the declaration-time totality check makes this
          door unreachable for a truth-telling body; it exists for the
          body that lied about its type). The refusal is NOT handled
          here: it escapes to the caller's finalize boundary, which routes
          it through the same deterministic ladder (capture policy,
          terminal projection, ERROR step span) the graph route uses."""
        from taskq.workflows.chain import chain_fork

        child = chain.next_child(
            step_key,
            outcome,
            payload=payload_doc,
            map_index=row["map_index"],
            run_priority=run_priority,
        )
        step_decl = chain.steps.get(step_key)
        route_meta: dict[str, object] | None = None
        if step_decl is not None and step_decl.route is not None:
            route_meta = route_metadata(
                [(outcome_tag(outcome), None if child is None else child.step_key)],
                step_decl.route.arm_tags(),
            )
        fork = chain_fork(child, trace_id=row.get("trace_id"))
        chain_final = await finalize_node(
            self.pool,
            self.wsql,
            flow_id=flow_id,
            job_id=JobId(row["id"]),
            step_key=step_key,
            worker_id=self._worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            outcome="succeeded",
            result=encode_result(outcome),
            metadata={"wf_route": route_meta} if route_meta is not None else None,
            fork=fork,
            map_index=row["map_index"],
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            emit_capacity=self._emit_capacity,
            acquire_timeout=self._acquire_timeout,
        )
        await self._drain_created_intent(flow_id, chain_final.intent_created)
        if chain_final.applied and chain_final.outcome == "succeeded" and route_meta is not None:
            await emit_route_decisions(
                self.pool,
                self.wsql,
                job_id=JobId(row["id"]),
                step_key=step_key,
                map_index=row["map_index"],
                attempt=attempt,
                claim_epoch=claim_epoch,
                route=route_meta,
                acquire_timeout=self._acquire_timeout,
            )
        return chain_final
