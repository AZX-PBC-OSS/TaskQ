"""The lazily-resolved workflow execution seam, and the worker's one route
into workflow-aware cancellation.

The import law: the worker core (``taskq.worker.*``) never imports
``taskq.workflows`` at module scope — a worker that never installed the
flows extra keeps paying nothing, and ``import taskq`` stays free of the
workflow package. The worker modules that need the workflow door therefore
resolve it through :func:`workflow_execution_seam`, once per process (the
import outcome is process-stable).

Two shapes use it:

* :func:`workflow_execution_seam` — the module itself, for the dispatch
  intercept that executes claimed workflow rows;
* :func:`terminalize_workflow_operator_cancel` — the operator-cancel route
  the worker's cancel ladder and shutdown orchestration consult before
  writing a generic verdict. A workflow node's terminal rides the workflow
  engine's own finalize (the step ledger, the reservation release, the
  dependent/completion wake-ups); a generic ``mark_abandoned`` /
  ``mark_cancelled`` would settle the job row around all of that.
"""

from __future__ import annotations

from enum import Enum
from types import ModuleType
from typing import TYPE_CHECKING

from taskq.backend._protocol import JobId

if TYPE_CHECKING:
    from uuid import UUID

    from taskq.worker.deps import WorkerDeps

__all__ = [
    "WorkflowCancelVerdict",
    "terminalize_workflow_operator_cancel",
    "workflow_execution_seam",
]

#: The resolved seam, memoised once: the import outcome is process-stable
#: (``None`` for an extra-less deployment, the module otherwise).
_seam_cache: dict[str, ModuleType] | None = None


def workflow_execution_seam() -> ModuleType | None:
    """The lazily-imported ``taskq.workflows._worker_execution`` module,
    or ``None`` when the workflows extra is absent."""
    global _seam_cache
    if _seam_cache is not None:
        return _seam_cache.get("module")
    try:
        from taskq.workflows import _worker_execution
    except ImportError:  # the extra-less deployment — the vanilla shape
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
    carries no current claim). Nothing was written; the caller must not fall
    back to a generic verdict either. The row's own state is the record.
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
        # No workflows extra, or a worker the dispatch fence never hands a
        # workflow row to: nothing this worker holds can be a workflow node,
        # so the generic writers own every row and the estate is not queried
        # at all.
        return WorkflowCancelVerdict.NOT_WORKFLOW
    result = await seam.terminalize_operator_cancelled_claim(
        deps.dispatcher_pool,
        schema=deps.settings.schema_name,
        worker_id=JobId(worker_id),
        job_id=job_id,
        attempt=attempt,
        claim_epoch=claim_epoch,
        acquire_timeout=deps.settings.dispatcher_command_timeout,
    )
    # The workflow module's answer is a closed three-value vocabulary; an
    # unknown value is a contract break, not a default to guess at.
    return WorkflowCancelVerdict(result)
