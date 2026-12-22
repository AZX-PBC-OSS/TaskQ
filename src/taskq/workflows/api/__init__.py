"""The flow API — the authoring surface over the DAG engine.

The public surface, behind ``taskq-py[flows]`` (the import law: ``import
taskq`` never imports this package). The wiring:

    from taskq.workflows import Promise, StepContext, WorkflowApp, build, gather, step

    app = WorkflowApp()

    @app.actor(queue="cpu")
    async def fetch(ctx: StepContext, params: Ingest) -> Report: ...

    @app.actor(queue="cpu")
    async def consume(ctx: StepContext, reports: list[Report]) -> dict[str, int]: ...

    @app.workflow("doc_ingest")
    def doc_ingest() -> Promise[dict[str, int]]:
        fetched = step(fetch, Ingest(doc_id="d1"))   # Promise[Report]
        both = gather([fetched])                      # Promise[list[Report]], the ALL-upstream join
        return build(step(consume, both))             # Promise[dict[str, int]], the completeness point

``@app.actor`` bodies produce ``WorkflowActor[P, R]`` handles whose return
type flows through the wiring verbs; a strict external annotation that omits
the parameters spells the erased handle ``WorkflowActor[..., object]``.

Module homes: ``_graph`` owns the recorder + the wiring verbs; ``_app``
owns the app/decorators/compiled-workflow; ``_validate`` owns
``validate()``; ``_mermaid`` owns the emission; ``_runner`` owns
create/drive/result — split by concern into ``_sql_runner`` (the
named statements), ``_runner_codec`` (the row-codec seam),
``_runner_errors`` (the loud refusal), ``_ctx``/``_ctx_wait`` (the body's
context + the HITL wait/deliver machinery), ``_runner_loop`` (the
driver), ``_runner_chain`` (the routed finalize),
``_runner_ladder`` (the retry ladder + the failure-class classifier),
and ``_runner_exit`` (typed early-exit + manual resume).

The package import rule and layout: ``import taskq`` never imports this
package. The only sanctioned
entry is a direct ``import taskq.workflows`` (or a submodule) by a caller
that opted into the ``taskq-py[flows]`` extra. Nothing under ``src/taskq/``
outside this package may import ``taskq.workflows`` at module scope; the
import-discipline pin rejects a violation. The engine is core-deps-only
(tors, asyncpg, uuid_utils, all base dependencies); the ``flows`` extra
carries no requirements of its own and exists as the operator-facing opt-in
marker.

The root re-exports the authoring verbs, the runner, the packaged ``run``
helper, and the user-facing types. Everything else (sweep internals,
finalize mechanics, SQL statements, wire specs, ledger claims, progress
plumbing) is an engine internal and stays in its submodule:

* ``api._graph`` owns the recorder and wiring verbs; ``api._app`` owns the
  app, decorators, and compiled workflow; ``api._validate`` owns
  ``validate()``; ``api._mermaid`` owns Mermaid emission; ``api._run`` owns
  the packaged one-call run; ``api._runner`` and its concern modules
  (``_sql_runner``, ``_runner_codec``, ``_runner_errors``, ``_ctx``,
  ``_ctx_wait``, ``_runner_loop``, ``_runner_chain``, ``_runner_ladder``,
  ``_runner_exit``) own create, drive, and result; ``api._loop`` owns loop
  verbs; ``api._childflow`` owns child flows (spawn face and join handle); the
  progress read surface (``run_display``, ``keyed_display``, and the map
  aggregate's ``read_map_aggregate`` plus ``AggregateRead``) is re-exported
  from ``_progress_read``.
* ``chain`` owns the chain surface; ``context`` owns ``WorkflowSteps.step``
  (the substep ledger machinery ``StepContext.substep`` delegates to);
  ``definitions`` owns the registered-definition registry; ``ledger`` owns
  the step-ledger claim and the run-key arbiter; ``engine`` owns the
  finalize mechanics; ``_sweep`` owns the sweep arms; ``_types`` owns the
  wire specs; ``_progress``, ``_progress_read``, and ``_emit`` own the
  streaming and progress plumbing; ``_status`` owns the derivation.
"""

from taskq.workflows.api._app import (
    CompiledWorkflow,
    WorkflowActor,
    WorkflowApp,
    WorkflowSymbol,
)
from taskq.workflows.api._graph import (
    Exit,
    GateDecl,
    NodeDecl,
    Promise,
    RouteArm,
    WorkflowBuildError,
    build,
    chain_barrier,
    chain_source,
    gather,
    map_source,
    route,
    sink,
    step,
)
from taskq.workflows.api._loop import Done, Refine, loop

__all__ = [
    "CompiledWorkflow",
    "Done",
    "Exit",
    "GateDecl",
    "NodeDecl",
    "Promise",
    "Refine",
    "RouteArm",
    "WorkflowActor",
    "WorkflowApp",
    "WorkflowBuildError",
    "WorkflowSymbol",
    "build",
    "chain_barrier",
    "chain_source",
    "gather",
    "loop",
    "map_source",
    "route",
    "sink",
    "step",
]
