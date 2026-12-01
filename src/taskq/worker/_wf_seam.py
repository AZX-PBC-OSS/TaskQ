"""The lazily-resolved workflow execution seam, and the worker's one route
into workflow-aware cancellation.

The import law: the worker core (``taskq.worker.*``) never imports
``taskq.workflows`` at module scope, so ``import taskq`` stays free of the
workflow package (``pyproject.toml``'s ``flows`` extra carries no
requirements — the engine is core-deps-only and loads only when a caller
imports it). The worker modules that need the workflow door therefore
resolve it through :func:`workflow_execution_seam`, once per process (the
import outcome is process-stable).

Three shapes use it:

* :func:`workflow_execution_seam` — the module itself, for the dispatch
  intercept that executes claimed workflow rows;
* :func:`terminalize_workflow_operator_cancel` — the operator-cancel route
  the worker's cancel ladder and shutdown orchestration consult before
  writing a generic verdict. A workflow node's terminal rides the workflow
  engine's own finalize (the step ledger, the reservation release, the
  dependent/completion wake-ups); a generic ``mark_abandoned`` /
  ``mark_cancelled`` would settle the job row around all of that.
* :func:`is_concurrent_ledger_fence_error` — the recognition test for the
  engine's ordinary, recoverable claim-race signal, needed at worker doors
  that must not carry the import either.
"""

from __future__ import annotations

import sys
from enum import Enum
from types import ModuleType
from typing import TYPE_CHECKING

from taskq.backend._protocol import JobId
from taskq.connections import role_reaches_pooler

if TYPE_CHECKING:
    from uuid import UUID

    from taskq.worker.deps import WorkerDeps

__all__ = [
    "WorkflowCancelVerdict",
    "is_concurrent_ledger_fence_error",
    "terminalize_workflow_operator_cancel",
    "workflow_execution_seam",
]

#: The resolved seam, memoised once: the import outcome is process-stable
#: (``None`` when ``taskq.workflows._worker_execution`` cannot be imported,
#: the module otherwise).
_seam_cache: dict[str, ModuleType] | None = None


def workflow_execution_seam() -> ModuleType | None:
    """The lazily-imported ``taskq.workflows._worker_execution`` module, or
    ``None`` when that module cannot be imported in this process."""
    global _seam_cache
    if _seam_cache is not None:
        return _seam_cache.get("module")
    try:
        from taskq.workflows import _worker_execution
    except ImportError:
        # The workflow engine module is unimportable here (a broken or
        # partial installation, or an import failure inside it): fail closed
        # to the vanilla shape, never half-load the workflow package.
        _seam_cache = {}
        return None
    _seam_cache = {"module": _worker_execution}
    return _worker_execution


class WorkflowCancelVerdict(Enum):
    """What the workflow seam answered for one claimed row's operator cancel.

    ``NOT_WORKFLOW`` — the row is not a workflow node: the caller's generic
    writer owns it, exactly as before.

    ``APPLIED`` — the row IS a workflow node and the workflow-aware
    ``cancelled`` terminal landed through the engine's fenced finalize.

    ``FENCED`` — the row IS a workflow node but its terminal was not this
    call's to write (a peer owns it now, it is already terminal, or it
    carries no current claim). No terminal verdict was written on the job row
    or its outer ledger, and the caller must not fall back to a generic
    verdict either; the row's own state is the record. The attempt's
    claim-to-ledger adoption and its nested-claim fencing may still have
    committed before the finalize fence declined.
    """

    NOT_WORKFLOW = "not_workflow"
    APPLIED = "applied"
    FENCED = "fenced"


async def terminalize_workflow_operator_cancel(
    deps: WorkerDeps,
    worker_id: UUID,
    *,
    job_id: JobId,
    attempt: int | None = None,
    claim_epoch: int | None = None,
) -> WorkflowCancelVerdict:
    """Try the workflow-aware cancelled terminal for one claimed row.

    *attempt* / *claim_epoch* are the caller's in-memory claim identity: the
    fence a registered attempt must present so a re-claimed row (a same-worker
    re-claim bumps the epoch) can never be terminalised by the stale attempt's
    call. ``None`` means "the caller holds no identity" — the ladder's unheld
    class, whose ownership proof is the poll's own read — and the seam then
    fences on the row's current claim identity.

    The workflow door's pool checkouts carry this worker's
    ``dispatcher_command_timeout``: the cancel ladder, the shutdown
    orchestration and the dispatch doors all call this inside budgets that an
    exhausted pool must not outlive.
    """
    seam = workflow_execution_seam()
    if seam is None or not deps.workflow_execution_capable:
        # This process cannot execute a workflow body, so the dispatch fence
        # never hands it a workflow row and the generic writers own every row
        # this worker holds: the estate is not queried at all.
        return WorkflowCancelVerdict.NOT_WORKFLOW
    result = await seam.terminalize_operator_cancelled_claim(
        deps.dispatcher_pool,
        schema=deps.settings.schema_name,
        worker_id=JobId(worker_id),
        job_id=job_id,
        attempt=attempt,
        claim_epoch=claim_epoch,
        acquire_timeout=deps.settings.dispatcher_command_timeout,
        prefer_sql=role_reaches_pooler(deps.settings, direct_role=True),
    )
    # The workflow module's answer is a closed three-value vocabulary; an
    # unknown value is a contract break, not a default to guess at.
    return WorkflowCancelVerdict(result)


def is_concurrent_ledger_fence_error(exc: BaseException) -> bool:
    """Whether *exc* is the workflow engine's ``ConcurrentLedgerFenceError``.

    A racing pass that loses its exact step-ledger claim is ordinary and
    recoverable — the transaction rolled back and the sweep is the durable
    owner — but a worker door that catches ``Exception`` broadly cannot name
    the class without importing ``taskq.workflows`` (the import law above).
    The class therefore resolves through :data:`sys.modules`: an instance can
    only exist when ``taskq.workflows.engine`` is already loaded, so the
    lookup never pulls the package into a vanilla worker.
    """
    engine = sys.modules.get("taskq.workflows.engine")
    fence_error = getattr(engine, "ConcurrentLedgerFenceError", None)
    return isinstance(fence_error, type) and isinstance(exc, fence_error)
