"""TaskQ Workflows — the DAG engine (``taskq[flows]``).

``import taskq`` never imports this package. The
only sanctioned entry is a direct ``import taskq.workflows`` (or a
submodule) by a caller that opted into the ``taskq[flows]`` extra. Nothing
under ``src/taskq/`` outside this package may import ``taskq.workflows`` at
module scope — the import-discipline pin rejects a violation.

The engine is core-deps-only (tors, asyncpg, uuid_utils — all base
dependencies); the ``flows`` extra carries no requirements of its own and
exists as the operator-facing opt-in marker.

PUBLIC SURFACE IS SMALL ON PURPOSE: the root re-exports
the authoring verbs, the runner, the packaged ``run`` helper, and the
user-facing types. Everything else (sweep internals, finalize mechanics,
SQL statements, wire specs, ledger claims, progress plumbing) is an
engine internal and stays in its submodule:

* ``api._graph`` owns the recorder and wiring verbs; ``api._app`` owns the
  app/decorators/compiled-workflow; ``api._validate`` owns
  ``validate()``; ``api._mermaid`` owns Mermaid emission; ``api._run`` owns
  the packaged one-call run; ``api._runner`` and its concern modules
  (``_sql_runner``/``_runner_codec``/``_runner_errors``/``_ctx``/
  ``_ctx_wait``/``_runner_loop``/``_runner_chain``/``_runner_ladder``/
  ``_runner_exit``) own create/drive/result; ``api._loop`` owns loop verbs;
  ``_childflow`` owns child flows (spawn face + join handle); the progress
  read surface (``run_display``/``keyed_display`` and the map aggregate's
  ``read_map_aggregate`` + ``AggregateRead``) is re-exported here from
  ``_progress_read``.
* ``chain`` owns the chain surface; ``context`` owns ``WorkflowSteps.step``
  (the substep ledger machinery ``StepContext.substep`` delegates to);
  ``definitions`` owns the registered-definition registry;
  ``ledger`` the step-ledger claim + the run-key arbiter; ``engine`` the
  finalize mechanics; ``_sweep`` the sweep arms; ``_types`` the wire
  specs; ``_progress``/``_progress_read``/``_emit`` the streaming +
  progress plumbing; ``_status`` the derivation.
"""

from taskq.context import CancelOrigin
from taskq.exceptions import MaxActiveRunsExceededError, MaxActiveRunsLockTimeoutError
from taskq.workflows._childflow import (
    DEFAULT_SPAWN_MAX_DEPTH,
    ChildCancelled,
    ChildFailed,
    ChildFlowLostError,
    ChildHandle,
    ChildOk,
    ChildOutcome,
    ChildResultContractError,
    ChildWorkflowNoTerminalError,
    ChildWorkflowUnknownError,
    SpawnDepthExceededError,
    SpawnKeyReservedError,
    SpawnResultModelError,
    SpawnTargetNotAWorkflowError,
)
from taskq.workflows._emit import EmitBackpressure, EmitReservationExceededError
from taskq.workflows._policy import (
    CLEAR_POLICY,
    ExecutionPolicy,
    ExhaustionEvent,
    FiniteReservationCohort,
    RetryDeferralBudgetExceeded,
    RetrySpec,
    RunTerminalEvent,
    RunTerminalOutcome,
    TerminalEffect,
    WorkflowPolicyError,
    WorkflowRetryOverride,
)
from taskq.workflows._progress_read import (
    AggregateRead,
    keyed_display,
    read_map_aggregate,
    run_display,
)
from taskq.workflows._types import MapIndexSchemaError
from taskq.workflows.api import (
    CompiledWorkflow,
    Exit,
    GateDecl,
    Promise,
    RouteArm,
    WorkflowApp,
    WorkflowBuildError,
    WorkflowSymbol,
    build,
    chain_barrier,
    chain_source,
    gather,
    map_source,
    route,
    sink,
    step,
)
from taskq.workflows.api._ctx_cancel import CancelState
from taskq.workflows.api._ctx_timer import TimerWake
from taskq.workflows.api._ctx_wait import Expired, LoopWaitShapeError
from taskq.workflows.api._deps_factory import DepsRotation
from taskq.workflows.api._hitl import DeliveryResult, HitlClient
from taskq.workflows.api._hitl_listen import (
    Backfilled,
    HitlListener,
    HoldCreated,
    HoldEvent,
    HoldExpired,
    HoldResolved,
)
from taskq.workflows.api._loop import Done, Refine, loop
from taskq.workflows.api._progress_listen import (
    ProgressBackfilled,
    ProgressEvent,
    ProgressListener,
    ProgressUpdated,
)
from taskq.workflows.api._run import WorkflowRunResult, run
from taskq.workflows.api._runner import (
    FlowRunner,
    StepContext,
    WorkflowRunCancelledError,
    WorkflowRunError,
)
from taskq.workflows.api._runner_errors import (
    ChainBarrierConservationError,
    DuplicateSubstepError,
    EmitOutsideChainSourceError,
    EmitTransactionError,
    RunReservationAncestorConflictError,
)
from taskq.workflows.api._runner_exit import cancel_workflow_run, retry_workflow_node
from taskq.workflows.chain import (
    DONE,
    Chain,
    ChainBarrierSummary,
    Route,
    RouterNotTotal,
    Step,
    chain_fork,
    chain_start,
)
from taskq.workflows.definitions import FanInBoundExceededError
from taskq.workflows.diff import (
    ForkLink,
    RunDiff,
    StepDiff,
    StepDiffOp,
    StepDiffOpKind,
    StepDiffView,
    StructuralStatus,
    ValueStatus,
    has_truncated_value,
)
from taskq.workflows.fork import (
    FORK_STATEMENT_TIMEOUT_MS,
    FORK_TERMINAL_STATUSES,
    FORK_WRITE_TIMEOUT_SECONDS,
    ForkOverrideValidationError,
    ForkPlanTooLargeError,
    ForkRequestConflictError,
    ForkRunResult,
    ForkSourceNotFoundError,
    ForkSourceNotTerminalError,
    ForkSourceStateError,
    ForkTimeoutError,
    ForkWorkflowMismatchError,
    UnsupportedForkTargetError,
    WorkflowForkError,
)
from taskq.workflows.ledger import RunClaim
from taskq.workflows.review import (
    HoldSummary,
    OmittedReason,
    ResolvedInput,
    ResolvedStepIO,
    RunReview,
    RunReviewer,
    RunSummary,
    StepIOView,
    StepSummary,
    TraceEvent,
    TraceKind,
    TracePage,
    UpstreamInput,
)
from taskq.workflows.targets import StepOverride, StepTarget, StepTargetLike

__all__ = [
    "CLEAR_POLICY",
    "DEFAULT_SPAWN_MAX_DEPTH",
    "DONE",
    "FORK_STATEMENT_TIMEOUT_MS",
    "FORK_TERMINAL_STATUSES",
    "FORK_WRITE_TIMEOUT_SECONDS",
    "AggregateRead",
    "Backfilled",
    "CancelOrigin",
    "CancelState",
    "Chain",
    "ChainBarrierConservationError",
    "ChainBarrierSummary",
    "ChildCancelled",
    "ChildFailed",
    "ChildFlowLostError",
    "ChildHandle",
    "ChildOk",
    "ChildOutcome",
    "ChildResultContractError",
    "ChildWorkflowNoTerminalError",
    "ChildWorkflowUnknownError",
    "CompiledWorkflow",
    "DeliveryResult",
    "DepsRotation",
    "Done",
    "DuplicateSubstepError",
    "EmitBackpressure",
    "EmitOutsideChainSourceError",
    "EmitReservationExceededError",
    "EmitTransactionError",
    "ExecutionPolicy",
    "ExhaustionEvent",
    "Exit",
    "Expired",
    "FanInBoundExceededError",
    "FiniteReservationCohort",
    "FlowRunner",
    "ForkLink",
    "ForkOverrideValidationError",
    "ForkPlanTooLargeError",
    "ForkRequestConflictError",
    "ForkRunResult",
    "ForkSourceNotFoundError",
    "ForkSourceNotTerminalError",
    "ForkSourceStateError",
    "ForkTimeoutError",
    "ForkWorkflowMismatchError",
    "GateDecl",
    "HitlClient",
    "HitlListener",
    "HoldCreated",
    "HoldEvent",
    "HoldExpired",
    "HoldResolved",
    "HoldSummary",
    "LoopWaitShapeError",
    "MapIndexSchemaError",
    "MaxActiveRunsExceededError",
    "MaxActiveRunsLockTimeoutError",
    "OmittedReason",
    "ProgressBackfilled",
    "ProgressEvent",
    "ProgressListener",
    "ProgressUpdated",
    "Promise",
    "Refine",
    "ResolvedInput",
    "ResolvedStepIO",
    "RetryDeferralBudgetExceeded",
    "RetrySpec",
    "Route",
    "RouteArm",
    "RouterNotTotal",
    "RunClaim",
    "RunDiff",
    "RunReservationAncestorConflictError",
    "RunReview",
    "RunReviewer",
    "RunSummary",
    "RunTerminalEvent",
    "RunTerminalOutcome",
    "SpawnDepthExceededError",
    "SpawnKeyReservedError",
    "SpawnResultModelError",
    "SpawnTargetNotAWorkflowError",
    "Step",
    "StepContext",
    "StepDiff",
    "StepDiffOp",
    "StepDiffOpKind",
    "StepDiffView",
    "StepIOView",
    "StepOverride",
    "StepSummary",
    "StepTarget",
    "StepTargetLike",
    "StructuralStatus",
    "TerminalEffect",
    "TimerWake",
    "TraceEvent",
    "TraceKind",
    "TracePage",
    "UnsupportedForkTargetError",
    "UpstreamInput",
    "ValueStatus",
    "WorkflowApp",
    "WorkflowBuildError",
    "WorkflowForkError",
    "WorkflowPolicyError",
    "WorkflowRetryOverride",
    "WorkflowRunCancelledError",
    "WorkflowRunError",
    "WorkflowRunResult",
    "WorkflowSymbol",
    "build",
    "cancel_workflow_run",
    "chain_barrier",
    "chain_fork",
    "chain_source",
    "chain_start",
    "gather",
    "has_truncated_value",
    "keyed_display",
    "loop",
    "map_source",
    "read_map_aggregate",
    "retry_workflow_node",
    "route",
    "run",
    "run_display",
    "sink",
    "step",
]
