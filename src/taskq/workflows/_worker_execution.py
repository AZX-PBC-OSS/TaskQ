"""the WORKER-HOSTED EXECUTION SEAM (the execution verdict's gap-1 and
gap-2 fixes): the machinery that makes a claimed workflow row EXECUTE on
the worker that claimed it — the queue IS the runtime, in production.

Three faces, one seam:

* **the APP REGISTRY** — every constructed :class:`~taskq.workflows.api.
  _app.WorkflowApp` registers here (weakly; the authored apps are
  module-level singletons, the registry never keeps an app alive).
  ``workflow_execution_capable`` reads it: a worker whose process
  imported at least one app CAN execute workflow bodies (the
  definitions are importable and the projection can compile them); a
  worker that never imported any cannot — and the dispatch fence
  (``_dispatch_sql``'s execution leg) makes sure it is never HANDED a
  workflow row to fail on.

* **the BOOT PROJECTION (the visibility law's call site)** —
  :func:`project_workflow_actor_configs` compiles every imported app's
  workflows (which is also what populates the D1 definition registry in
  THIS process — the intercept's ``resolve_step_body`` answers from
  here) and projects the (actor, queue) cohorts the compiled graphs can
  stamp into ``ActorConfig`` rows, the same surface the vanilla
  ``@actor`` refs ride at boot (``sync_actor_config``). One actor name,
  one queue — the schema's own law. A flow whose declaration gives one
  actor name TWO queues is the refused defect: the split placement is
  expressed with DISTINCT actor names per queue (the chain's gpu step =
  a gpu-named actor) — the cohort conflict error names that fix. The
  override-warning path (one queue silently winning) is dead by
  construction: the conflict refuses, nothing silently drops.

* **the EXECUTION DOOR** — :func:`execute_flow_job`: a CLAIMED row
  (``dispatch_batch`` claimed it — running, attempt incremented, the
  epoch bumped, the lock held by this worker) resolves its body from
  the registered definition (D1 — the flow root's stamped
  ``metadata.workflow`` name, the same durable leg the leader's fire
  arm uses) and executes it through a worker-hosted :class:`FlowRunner`
  — the runner's own ledger-claim + finalize machinery, the same tx1/
  tx2 and the same fences, not a second execution semantics. The
  in-process driver and this door differ only in WHO CLAIMED: the
  runner's ``run_fleet_claimed_step`` is the door's one leg.

The worker's modules import THIS module lazily,
inside the hook seams that need it — ``import taskq`` never imports the
workflows package, and a worker that never opens this seam pays nothing.
"""

from __future__ import annotations

import asyncio
import weakref
from collections.abc import Callable, Coroutine, Generator, Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, NamedTuple, cast
from uuid import UUID

import asyncpg

from taskq._shield import shield_with_retrieval
from taskq.actor_config import UNSET, ActorConfig, Unset
from taskq.backend._protocol import JobId, JobRow
from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE, resolve_priority_stamp
from taskq.context import CancelOrigin
from taskq.exceptions import settlement_stage_of, tag_settlement_stage
from taskq.obs import get_logger
from taskq.ratelimit.refs import KeyedRateLimitRef, KeyedReservationRef
from taskq.ratelimit.registry import RateLimitRegistry, rate_limit_config_diff
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.workflows._policy import (
    FiniteReservationCohort,
    ResolvedExecutionPolicy,
    iter_reservation_declaration_sites,
)
from taskq.workflows._sql_claim import current_claim_join
from taskq.workflows._worker_deps import (
    prepare_worker_deps,
    reset_worker_deps_for_tests,
    rotate_worker_deps,
    teardown_worker_deps,
)
from taskq.workflows.api._app import CompiledWorkflow
from taskq.workflows.api._ctx_cancel import CancelCarrier
from taskq.workflows.api._deps_factory import DepsResolution
from taskq.workflows.api._runner_codec import decode_flow_input
from taskq.workflows.api._runner_errors import WorkflowRootMissingError, WorkflowRunError
from taskq.workflows.api._sql_runner import render_sql
from taskq.workflows.definitions import DuplicateWorkflowError

if TYPE_CHECKING:
    from taskq.workflows._emit import EmitCapacityDeclaration

    class WorkflowAppFace:
        """The projection's contract with a registered app (the two
        attribute reads — the same face ``WorkflowApp`` exposes; the
        runtime registry holds the real objects)."""

        def workflow_names(self) -> list[str]: ...

        def get(self, name: str) -> CompiledWorkflow: ...


__all__ = [
    "CancelVerdictResult",
    "ClaimedFlowHeader",
    "FlowExecution",
    "WorkflowActorCapacityConflictError",
    "WorkflowActorQueueConflictError",
    "WorkflowBodyUnresolvableError",
    "WorkflowQueueUnconsumedError",
    "any_app_declares_strict_queues",
    "collect_workflow_rate_limits",
    "collect_workflow_reservations",
    "execute_flow_job",
    "get_compiled_workflow",
    "iter_imported_apps",
    "project_workflow_actor_configs",
    "read_claimed_flow_header",
    "record_compiled",
    "register_app",
    "reload_worker_workflow_state",
    "reset_app_registry_for_tests",
    "teardown_worker_workflow_state",
    "terminalize_operator_cancelled_claim",
    "workflow_deps_factory_count",
    "workflow_execution_capable",
]

logger = get_logger(__name__)

#: The out-of-band operator-cancel write's answer (see
#: :func:`terminalize_operator_cancelled_claim`): whether the row was a
#: workflow node at all, and whether this call's fenced terminal landed.
CancelVerdictResult = Literal["not_workflow", "applied", "fenced"]

#: The node-row read the admission gate and the execution door SHARE — one
#: bounded primary-key round trip per claimed flow row, made once and carried
#: into the runner. It returns the claimed row's step identity (the dispatch
#: decode drops ``step_key``/``map_index`` — the vanilla JobRow has no fields for
#: them), the flow root's stamped workflow name, its status, its
#: ``run_reservations`` declaration (the run's strict-exclusion buckets), its
#: ``parent_flow_id`` lineage (the child-flow leg of the ancestor-deadlock
#: probe), its priority override (``create_flow(priority=…)`` — the door's fork
#: builds resolve it as the precedence law's first level), the root's own id
#: (the existence leg the door classifies a missing root row on — a NULL here is
#: absent durable state, never an unstamped name), and the root's payload (the
#: run's ``ctx.input``, folded in so the step's context costs no second query).
#:
#: ``run_reservations`` is unnested ONLY when it is an array, so a hand-crafted
#: non-array stamp yields NULL here (the caller's fail-closed arm reads the
#: ``run_reservations_malformed`` flag to tell that from "declared none")
#: instead of raising mid-read.
_CLAIMED_NODE_READ_SQL_TEMPLATE = """
-- Classify BEFORE casting: vanilla metadata.flow_id is free-form text, so a
-- non-node must be able to reach the step_key refusal without a UUID cast error.
SELECT j.step_key, j.map_index,
       root.id AS root_id,
       root.status::text AS root_status,
       root.metadata->>'workflow' AS workflow,
       root.metadata->>'wf_priority' AS wf_priority,
       root.metadata->>'parent_flow_id' AS parent_flow_id,
       CASE WHEN jsonb_typeof(root.metadata->'run_reservations') = 'array'
            THEN ARRAY(
                SELECT jsonb_array_elements_text(root.metadata->'run_reservations')
            )
       END AS run_reservations,
       (root.metadata ? 'run_reservations'
        AND CASE
            WHEN jsonb_typeof(root.metadata->'run_reservations') = 'array'
            THEN EXISTS (
                SELECT 1
                FROM jsonb_array_elements(root.metadata->'run_reservations') AS entry(value)
                WHERE jsonb_typeof(entry.value) <> 'string'
            )
            ELSE TRUE
        END) AS run_reservations_malformed,
       -- the run's declared input, read HERE so a step's ctx.input costs no
       -- second round trip (the root row is already joined).
       root.payload AS flow_payload
FROM {schema}.jobs j
LEFT JOIN {schema}.jobs root ON root.id = CASE
                              WHEN j.step_key IS NOT NULL AND j.step_key <> '__flow__'
                              THEN (j.metadata->>'flow_id')::uuid END
                          AND root.step_key = '__flow__'
WHERE j.id = $1
"""

#: The cancelled-claim resolution: one claimed row's workflow identity
#: (flow, step key, map index), its claim identity (attempt, claim epoch)
#: and its CURRENT ledger claim (the shared association core, the same one
#: the operator cancel's ledger fence uses — never a second spelling).
#: Read by the out-of-band operator-cancel writer, which reaches a row from
#: the cancel ladder / shutdown orchestration rather than from the executing
#: runner, so it must recover both identities from the row itself.
_CANCELLED_CLAIM_READ_SQL_TEMPLATE = """
-- Classify BEFORE casting: vanilla metadata.flow_id is free-form text, so a
-- non-node must be able to reach NOT_WORKFLOW without a UUID cast error.
SELECT CASE WHEN j.step_key IS NOT NULL AND j.step_key <> '__flow__'
            THEN (j.metadata->>'flow_id')::uuid END AS flow_id,
       j.step_key, j.map_index, j.status::text AS status,
       root.metadata->>'workflow' AS workflow,
       -- Whether this run owes the eager drain seat, read off the root in the
       -- same round trip: it adopted run_reservations (its seats) or declared
       -- a run-level terminal hook (its intent). The cancelled terminal is a
       -- node terminal, so it is one of the doors that can leave such a run
       -- with nothing live — and the gate must cost no extra query and must not
       -- depend on the workflow name resolving in this process.
       (root.metadata ? 'run_reservations' OR root.metadata ? 'wf_on_terminal')
           AS run_finishes_eagerly,
       j.attempt, j.claim_epoch, j.locked_by_worker,
       -- THE DURABLE CAUSE of a cooperative cancel: a node a peer's failure
       -- (or a loop's exhaustion) marked while the run's root still runs
       -- records the peer cause, never the operator's class. An operator
       -- cancel that flipped the root keeps its own vocabulary.
       (j.metadata ? 'peer_cancel'
        AND root.status IS DISTINCT FROM 'cancelled') AS peer_cancelled,
       l.id AS ledger_id, l.updated_at AS ledger_claimed_at
FROM {schema}.jobs AS j
LEFT JOIN {schema}.jobs AS root ON root.id = CASE
                              WHEN j.step_key IS NOT NULL AND j.step_key <> '__flow__'
                              THEN (j.metadata->>'flow_id')::uuid END
                              AND root.step_key = '__flow__'
LEFT JOIN {schema}.wf_step_ledger AS l
  ON __CURRENT_CLAIM_JOIN__
WHERE j.id = $1
""".replace(
    "__CURRENT_CLAIM_JOIN__", current_claim_join("j", "l", ("running", "awaited", "crashed"))
)

#: Live nested claims owned by one physical node attempt. Plain substeps key
#: as ``<job_id>/<name>``, loop substeps as ``<job_id>.iter<n>/<name>``, and
#: driver-owned loop iterations as ``<step_key>.iter<n>``; the outer node key
#: is excluded explicitly. Each returned id + instant feeds the ledger's
#: re-mint-guarded fence before the outer node's cancelled terminal lands, so
#: no nested claim is left with no writer after its ``CancelledError``
#: bypassed ``except Exception`` or the body absorbed that cancellation.
_CANCELLED_LIVE_NESTED_CLAIMS_SQL_TEMPLATE = """
SELECT id, updated_at
FROM {schema}.wf_step_ledger
WHERE flow_id = $1
  AND job_id = $2
  AND attempt = $3
  AND claim_epoch = $4
  AND (
    starts_with(step_key, $5)
    OR starts_with(step_key, $6)
    OR starts_with(step_key, $8)
  )
  AND step_key <> $7
  AND status IN ('running', 'awaited', 'crashed')
"""

#: The projection's metadata stamp on the projected ``actor_config``
#: rows — the estate's surfaces (the drift guards, the admin actors
#: page, ``TASKQ_QUEUES_STRICT``) see the workflow cohorts as the
#: projected population they are (one registry, no invisible
#: cohort).
_PROJECTION_METADATA: dict[str, object] = {"workflow_actor": True}


class WorkflowActorQueueConflictError(TypeError):
    """One workflow actor name declared over TWO queues — the estate's
    one-queue-per-actor law (``actor_config`` is keyed by actor), refused
    wherever the projection computes the cohorts. the FIX the error
    names: the split placement (a source on ``default``, a chain on
    ``gpu``) is expressed with DISTINCT actor names per queue — the
    chain's gpu step = a gpu-named actor."""


class WorkflowActorCapacityConflictError(TypeError):
    """One workflow actor name declared with TWO different capacity
    terms (``max_concurrent``/``max_pending``/``reservations``/
    ``result_ttl``) — the same one-row-per-actor law, on the capacity
    axes. The projection refuses wherever it computes the terms. the
    FIX the error names: a node carrying different terms is a
    DIFFERENT actor — give it its own name (the capacity is the
    actor's, not the node's)."""


class _CapacityTerms(NamedTuple):
    """One workflow actor's declared capacity terms (the node's
    admission declaration, gathered at the projection).

    The ROW-CARRIED fields only — the
    ``ActorConfig`` columns the projection seeds. The RESERVATIONS are
    deliberately not here: they have no ``__eq__`` (identity-comparing
    ``__slots__`` classes), so folding them into this tuple compared
    INSTANCE IDENTITY — equal configs on different instances were false
    conflicts (skip-loudly within a workflow, boot-refusals across
    apps). A reservation's identity is the collect's own name-keyed law
    (:func:`collect_workflow_reservations` — differing configs for one
    name are ITS ValueError). ``max_pending`` is deliberately not a
    field (the knob is off the wf surface).

    ``capacity_owner`` is the ``capacity_owner="code"`` opt-in (the handle's declaration, read
    at the wiring): "operator" (the default) seeds the row and leaves
    the stored capacity operator-owned; "code" projects into the
    ``ActorConfig`` the config sync consumes, whose upsert rewrites
    ``result_ttl`` on every boot and an explicitly declared cohort
    ``max_concurrent`` from the literal on every boot while projecting ``UNSET`` for an undeclared
    ``max_concurrent``, so an operator-tuned stored value is preserved untouched.
    The route arms declare their own owner (``RouteArm.capacity_owner``,
    default "operator"): an overriding arm's declaration threads
    per-arm onto the arm's effective cohort, and its owner participates
    in the one-cap law's comparison below."""

    max_concurrent: int | Unset | None
    result_ttl: float | None
    capacity_owner: str = "operator"


#: The projection's default for an actor whose nodes declare no capacity
#: terms. A 3-tuple is always truthy, so the ``.get() is None`` test, never
#: an ``or``, picks it.
_UNSET_CAPACITY_TERMS = _CapacityTerms(UNSET, None)


def _capacity_terms_from_resolved(resolved: ResolvedExecutionPolicy) -> _CapacityTerms:
    """Extract projected capacity terms from a single resolved execution policy."""
    return _CapacityTerms(
        resolved.declared_max_concurrent,
        resolved.result_ttl,
        resolved.capacity_owner,
    )


def _capacity_terms_of(node: object) -> _CapacityTerms:
    """One node or route arm's declared terms from a single authoritative source.

    When a node carries a resolved ``execution_policy``, all capacity fields
    are read from that policy rather than mixing policy and mirrored node
    attributes.
    """
    resolved = getattr(node, "execution_policy", None)
    if resolved is not None:
        return _capacity_terms_from_resolved(resolved)
    declared = getattr(node, "max_concurrent", None)
    return _CapacityTerms(
        UNSET if declared is None else declared,
        getattr(node, "result_ttl", None),
        getattr(node, "capacity_owner", "operator"),
    )


def _capacity_conflict_fields(existing: _CapacityTerms, declared: _CapacityTerms) -> list[str]:
    """The FIELD NAMES the two terms differ on (the conflict's
    error names the differing fields, never a values-only dump)."""
    field_names = _CapacityTerms._fields
    differing: list[str] = []
    for name, a, b in zip(field_names, existing, declared, strict=True):
        if a != b:
            differing.append(f"{name}: {a!r} vs {b!r}")
    return differing


def _record_capacity_terms(
    actor: str,
    terms: _CapacityTerms,
    caps: dict[str, _CapacityTerms],
    omitted_cap_actors: set[str],
    *,
    error_template: str,
) -> None:
    """Apply the one-capacity-per-actor law to one cohort declaration.

    All-default terms (no explicit cap, TTL, or code ownership) do not conflict
    with a numeric cap or owner opt-in declared on another node sharing the
    same actor (such as a map source and its derived join node). Omission
    (``UNSET``) and an explicit clear (``CLEAR_POLICY`` -> ``None``) always
    conflict on the same actor regardless of ``capacity_owner``: one preserves
    any stored cap while the other clears it to SQL ``NULL``.
    """
    existing = caps.get(actor)
    if terms == _UNSET_CAPACITY_TERMS:
        omitted_cap_actors.add(actor)
        if existing is not None and existing.max_concurrent is None:
            raise WorkflowActorCapacityConflictError(
                error_template.format(
                    actor=actor,
                    differing="max_concurrent: None vs UNSET",
                )
            )
        return

    if isinstance(terms.max_concurrent, Unset):
        omitted_cap_actors.add(actor)
    elif terms.max_concurrent is None and existing is None and actor in omitted_cap_actors:
        raise WorkflowActorCapacityConflictError(
            error_template.format(
                actor=actor,
                differing="max_concurrent: UNSET vs None",
            )
        )

    if existing is not None and existing != terms:
        differing = "; ".join(_capacity_conflict_fields(existing, terms))
        raise WorkflowActorCapacityConflictError(
            error_template.format(actor=actor, differing=differing)
        )
    caps.setdefault(actor, terms)


class WorkflowQueueUnconsumedError(RuntimeError):
    """A projected workflow cohort's queue is not in the booting worker's
    consumed set (``TASKQ_QUEUES``/``--queues``) — the queue-trap door:
    steps default to ``queue="default"``, and a worker whose consumed set
    excludes a cohort's queue would strand every row that workflow stamps
    there — enqueued fine, pending forever, no error, no log, anywhere
    (the dispatch claim matches only the worker's own queues). the BOOT
    REFUSES: :func:`taskq.worker._bootstrap.
    _fail_fast_on_unconsumed_workflow_queues` raises this naming the
    unconsumed queues, the consumed set, and the remedy — the same loud
    boot the vanilla queues get from the strict gate."""


class WorkflowBodyUnresolvableError(WorkflowRunError):
    """A claimed flow row whose body cannot resolve in this process: the
    stamped workflow name is not in the definition registry (D1), or the
    step key is not in the registered definition. The fence makes this
    unconstructible for a capable worker's own projection (it compiled
    every imported app); it names a deployment defect — the definitions
    module not imported anywhere — or a hand-crafted row. The defined
    behavior is the actor-not-found semantics: the row parks at the
    snooze cadence, budget-free, the stranded-jobs detector surfaces it
    — LOUD, never a silent wedge."""


class FlowExecution(NamedTuple):
    """The door's execution record: the tail's outcome label + the REAL
    identities the door resolved on the way (the row's step key, the
    stamped workflow name, the flow id). The caller's log line reads
    THESE — never the dispatch decode's metadata (the vanilla JobRow
    decode drops the workflow's step identity; the door's bounded read
    is where the truth is)."""

    outcome: str
    step_key: str
    workflow_name: str
    flow_id: str


class ClaimedFlowHeader(NamedTuple):
    """One claimed flow row's admission header, read once per attempt.

    The fleet admission gate and the execution door both need it — the gate to
    admit the row against its run's strict-exclusion buckets and carry them into
    the workflow's lineage, the door to resolve the body, the priority and the
    run's input — so it is read ONCE (:func:`read_claimed_flow_header`) and
    carried, never re-read per step.

    ``step_key is None``: the row is not a workflow node (a vanilla row carrying
    a free-form ``flow_id``). ``root_id is None``: the run's ``__flow__`` root
    row is gone. ``workflow_name is None`` on a node means the root carries no
    workflow stamp. ``run_reservations_malformed`` says the root's
    ``run_reservations`` stamp exists but is not an array of names — the
    admission gate's fail-closed arm, never a silent "declared none".
    """

    step_key: str | None
    map_index: int | None
    root_id: UUID | None
    root_status: str | None
    workflow_name: str | None
    run_priority: str | None
    parent_flow_id: UUID | None
    run_reservations: tuple[str, ...]
    run_reservations_malformed: bool
    flow_payload: object

    @property
    def is_node(self) -> bool:
        """Whether the claimed row is an ordinary workflow node (the only rows
        that acquire a run's seats)."""
        return self.step_key is not None and self.step_key != "__flow__"


async def read_claimed_flow_header(
    pool: asyncpg.Pool,
    schema: str,
    job_id: JobId,
    *,
    acquire_timeout: float | None = None,
) -> ClaimedFlowHeader | None:
    """The claimed row's admission header, in one primary-key round trip.

    ``None`` means the row itself is gone (a peer's retention purge between the
    claim and this read); every other shape is reported as the field it is, so
    the caller decides — the admission gate admits or parks, and the execution
    door raises its own typed refusals.
    """
    async with (
        asyncio.timeout(acquire_timeout),
        pool.acquire(timeout=acquire_timeout) as conn,
    ):
        read = await conn.fetchrow(render_sql(_CLAIMED_NODE_READ_SQL_TEMPLATE, schema), job_id)
    if read is None:
        return None
    reservations = cast("tuple[object, ...]", tuple(read["run_reservations"] or ()))
    names_are_valid = all(isinstance(name, str) for name in reservations)
    return ClaimedFlowHeader(
        step_key=read["step_key"],
        map_index=read["map_index"],
        root_id=read["root_id"],
        root_status=read["root_status"],
        workflow_name=read["workflow"],
        run_priority=read["wf_priority"],
        parent_flow_id=_optional_uuid(read["parent_flow_id"]),
        run_reservations=tuple(name for name in reservations if isinstance(name, str)),
        run_reservations_malformed=bool(read["run_reservations_malformed"]) or not names_are_valid,
        flow_payload=read["flow_payload"],
    )


def _optional_uuid(raw: object) -> UUID | None:
    """A stamped id column as a UUID, ``None`` when it is absent or unparseable.

    The lineage link is engine-written, so an unparseable value is a hand-crafted
    row: it ends the ancestor walk (the conservative answer — a chain the probe
    cannot read is never proved to be a deadlock).
    """
    if raw is None:
        return None
    try:
        return UUID(str(raw))
    except ValueError:
        return None


# ── the app registry + the compiled cache ───────────────────────────────

_apps: weakref.WeakSet[object] = weakref.WeakSet()
_compiled: dict[str, object] = {}
"""The compiled workflows, by their registered name — the SAME global
namespace the D1 definition registry keys (one name, one graph; the
compile is deterministic, a re-record of the same name is idempotent by
the registry's own law)."""


def register_app(app: object) -> None:
    """The app's boot registration (WorkflowApp.__init__ calls this).
    Weak: the registry observes the imported apps, never pins them."""
    global _projection_cache
    _projection_cache = None
    _apps.add(app)


def reset_app_registry_for_tests() -> None:
    """the TEST-ISOLATION SEAM for the app registry (the conftest's
    ``_isolate_workflow_app_registry`` autouse fixture drives it around
    every test).

    ``_apps`` is the boot projection's only input (``iter_imported_apps``),
    and the projection runs at every in-process worker boot — so a
    WorkflowApp any test module constructed (a module-scoped fixture's
    exec'd doc fence, an imported examples app) keeps projecting its
    actor cohorts into every LATER test's boot on the same xdist worker:
    the boot adds the strangers' ``actor_config`` rows to the test's own
    (the bootstrap pin's ``9 == 2``), and a stranger whose default-named
    actor (``step``'s ``actor="wf"`` default) lands on two queues trips
    the one-queue law at the boot's compile step
    (``WorkflowActorQueueConflictError`` in the health-lifecycle pins).
    Which stranger poisons which victim rotates with pytest-randomly's
    seed — the class is order-dependent by construction, every victim
    green solo.

    Clearing at both ends makes the law explicit: a test's projection
    sees exactly the apps ITS own setup registered (a within-test
    ``WorkflowApp()`` registration happens after the setup clear and
    survives until the teardown clear) — never another module's import
    residue. The WeakSet clear does not destroy any app object: an owner
    that still holds its app can re-derive everything from the object
    itself (``app.get`` recompiles idempotently; the D1 registry's
    absorption guard owns the name collision). The compiled cache clears
    with it: a compiled graph is the projection's input, so a test's
    compile residue must not answer the NEXT test's ``spawn_flow`` lookup
    either.
    """
    global _projection_cache
    _projection_cache = None
    _apps.clear()
    _compiled.clear()
    # the runner cache and the worker-and-loop deps resolutions are the same
    # kind of process-global: a test's compile, worker id and loop are its own,
    # and a resolution minted against a binding whose app is gone must not
    # answer (or release) in a later test.
    _reset_runner_cache_for_tests()
    _unbound_runners.clear()
    reset_worker_deps_for_tests()


def iter_imported_apps() -> list[object]:
    """Snapshot of the constructed (still-alive) WorkflowApps."""
    return list(_apps)


def _compiled_body_map(compiled: object) -> dict[str, object] | None:
    """The compiled graph's step bodies by node key, or ``None`` when the
    object is not a compiled graph (the compiled cache is typed ``object``).
    This is the map the D1 registry's ``register()`` compares; the terminal
    wiring is not on it."""
    nodes = getattr(compiled, "nodes", None)
    if not isinstance(nodes, dict):
        return None
    bodies: dict[str, object] = {}
    for key, node in cast("dict[str, object]", nodes).items():
        body = getattr(node, "body", None)
        if body is not None:
            bodies[key] = body
    return bodies


def record_compiled(name: str, compiled: object) -> None:
    """Record a compiled workflow under its registered name (the app's
    ``get`` calls this — the door's compiled lookup answers from here).

    Idempotent by the compile's own law: same module → same graph, and a
    differing body map is refused by the D1 registry's register(). That
    equality check cannot see terminal wiring or producer policy (a
    ``WorkflowDef`` has neither), so those variants are guarded HERE: a
    same-name re-record over an IDENTICAL body map whose terminal wiring or
    producer-policy declarations differ must fail closed, never silently flip
    the graph the deterministic spawn verdict reads ("one name, one graph; a
    second registration is a coding error, never a shadow").

    The same guard covers the compiled execution and producer-policy
    declarations that live outside ``WorkflowDef``: terminal wiring,
    ``run_reservations``, ``on_terminal``, ``max_active_runs``,
    ``unique_for``, ``unique_states``, ``capture``, and ``max_in_flight``.
    Equal bodies must not let a second app silently change those declarations
    for a spawn target or an already-registered run. A re-record whose body
    map differs is the registry's own case: a real redeploy is a new process
    with no prior entry, and a same-process graph swap is not a shadow of one
    graph.

    Raises :class:`DuplicateWorkflowError` — the projection's boot loop
    records a skipped projection for it rather than crashing, the
    registry's declared fail-closed face."""
    existing = _compiled.get(name)
    if existing is not None and existing is not compiled:
        existing_bodies = _compiled_body_map(existing)
        terminal_changed = getattr(existing, "terminal", None) != getattr(
            compiled, "terminal", None
        )
        run_reservations_changed = getattr(existing, "run_reservations", ()) != getattr(
            compiled, "run_reservations", ()
        )
        producer_policy_changed = any(
            getattr(existing, field, None) != getattr(compiled, field, None)
            for field in (
                "on_terminal",
                "max_active_runs",
                "unique_for",
                "unique_states",
                "capture",
                "max_in_flight",
            )
        )
        if (
            existing_bodies is not None
            and existing_bodies == _compiled_body_map(compiled)
            and (terminal_changed or run_reservations_changed or producer_policy_changed)
        ):
            changed = (
                "terminal wiring"
                if terminal_changed
                else "run_reservations"
                if run_reservations_changed
                else "producer policy"
            )
            raise DuplicateWorkflowError(
                f"workflow {name!r} is already compiled with different {changed} "
                "over the same body map in this process; one name, one graph "
                "— a second registration is a coding error, never a shadow"
            )
    _compiled[name] = compiled


def get_compiled_workflow(name: str) -> object:
    """The compiled workflow registered under *name* (the door's D1
    face). ``KeyError`` = not compiled in this process."""
    return _compiled[name]


def workflow_execution_capable() -> bool:
    """Whether THIS process can execute workflow bodies: at least one
    RUNNABLE workflow projected — the projection's actual output (an
    imported app is not capability: an empty app, or one whose every
    workflow failed its compile, projects no cohort and cannot resolve
    a workflow row). The same predicate the boot stamps into the workers
    row's metadata — the dispatch fence's capability is THIS capability,
    as data. Note the boot conjoins
    ``settings.workflows_enabled`` before stamping: a worker booted with
    ``TASKQ_WORKFLOWS_ENABLED=false`` stamps ``workflow_execution=False``
    (and skips this projection entirely) regardless of what this
    predicate would answer."""
    return len(project_with_failures()[0]) > 0


def any_app_declares_strict_queues() -> bool:
    """the APP-DECLARED STRICT FACE, read off the registry the projection
    itself walks: any still-alive imported app declaring
    ``queues_strict=True`` makes THIS process's queue-trap gate strict —
    the app's own definition carries the contract in code (the fleet
    that needs this face cannot coordinate a fleet-wide env var; the
    declaration rides the app every worker child already imports).
    An undeclared app (the default) changes nothing:
    ``getattr``'s False is today's behavior byte-identically. One strict
    app tightens the gate for the WHOLE projected cohort set — the same
    aggregated shape the warning arm reports in (the cohorts are one
    projection; the gate is its one door). The faces' or-law (strict if
    EITHER this face or the env is set) is the bootstrap gate's own
    docstring (``_fail_fast_on_unconsumed_workflow_queues``)."""
    return any(getattr(app, "queues_strict", False) for app in _apps)


# ── the boot projection (the visibility law's call site) ─────────────────────────


def _workflow_cohorts(
    compiled: Any,
) -> tuple[set[tuple[str, str]], dict[str, _CapacityTerms]]:
    """The (actor, queue) cohorts *compiled*'s rows can stamp: the wired
    nodes' decls, the map attachments' child placement (``map_queue`` —
    the fork's children ride it), the chains' step rows (every row of a
    chain — the emitted starts and the forked children alike — lands on
    the chain's own pair), and the ROUTE ARMS' FORKED COHORTS (the
    docshelf adoption's finding): the arms' children fork at RUNTIME —
    the source's finalize stamps each arm's effective placement
    (``actor=arm.actor or node.actor, queue=arm.queue or node.map_queue``,
    the runner's ``_route_fork``) — so the projection walks the same
    effective pairs here. The pre-fix walk read the decls only: an
    arm's rows stamped a cohort the boot never projected — the rows
    STRANDED SILENTLY (no actor_config → no dispatch capacity, the
    strict-queue worker never listened) until the app provisioned the
    cohorts itself. A boot that strands silently is the defect; the
    projection extends to every cohort the fork can stamp."""
    cohorts: set[tuple[str, str]] = set()
    # the capacity terms per actor: the one-cap-per-actor law's raw material.
    # The arms' overridden cohorts (a different actor name) carry no terms here
    # — an arm's capacity declaration is the RouteArm's own field, not the
    # source node's (the arm's actor is a different cohort; inheriting the
    # source's cap onto a different actor name would be a silent lie). An arm
    # declaring its own terms (the RouteArm passthrough) carries those onto the
    # arm's effective cohort.
    caps: dict[str, _CapacityTerms] = {}
    omitted_cap_actors: set[str] = set()
    node_conflict_template = (
        "workflow actor {actor!r} is declared with two "
        "different capacity terms ({differing}); "
        "actor_config is keyed by actor "
        "(one capacity per actor, the estate's own law); give "
        "the differing node its own actor name."
    )
    chain_conflict_template = (
        "workflow actor {actor!r} is declared with two "
        "different capacity terms ({differing}); "
        "actor_config is keyed by actor (one capacity per actor); "
        "give the differing chain step its own actor name."
    )
    terminal_conflict_template = (
        "terminal effect actor {actor!r} conflicts with an existing cohort: {differing}"
    )
    for node in compiled.nodes.values():
        cohorts.add((node.actor, node.queue))
        _record_capacity_terms(
            node.actor,
            _capacity_terms_of(node),
            caps,
            omitted_cap_actors,
            error_template=node_conflict_template,
        )
        if node.map_item is not None or node.map_arms is not None:
            cohorts.add((node.actor, node.map_queue))
        if node.map_arms is not None:
            for arm in node.map_arms.values():
                # the arm overrides down from the source, never up.
                arm_actor = arm.actor or node.actor
                cohorts.add((arm_actor, arm.queue or node.map_queue))
                # the arm's terms project onto the arm's effective cohort — the
                # same one-cap law, the same refusal shape.
                _record_capacity_terms(
                    arm_actor,
                    _capacity_terms_of(arm),
                    caps,
                    omitted_cap_actors,
                    error_template=node_conflict_template,
                )
    for chain in getattr(compiled, "chains", ()):
        for step_key in chain.steps:
            target = chain.resolved_policy(step_key, resolve_names=False)
            cohorts.add((target.actor, target.queue))
            _record_capacity_terms(
                target.actor,
                _capacity_terms_from_resolved(target),
                caps,
                omitted_cap_actors,
                error_template=chain_conflict_template,
            )
    from taskq.workflows._effects import collect_terminal_effects

    for registered in collect_terminal_effects(compiled).values():
        policy = registered.effect.policy
        actor = policy.actor
        queue = policy.queue
        assert isinstance(actor, str) and isinstance(queue, str)
        cohorts.add((actor, queue))
        from taskq.workflows._policy import resolve_execution_policy

        target = resolve_execution_policy(
            step_policy=policy,
            compatibility_actor=actor,
            compatibility_queue=queue,
            resolve_names=False,
        )
        _record_capacity_terms(
            actor,
            _capacity_terms_from_resolved(target),
            caps,
            omitted_cap_actors,
            error_template=terminal_conflict_template,
        )
        # an ``on_exhausted="escalate"`` loop enqueues its escalation through the
    # outbox, addressed to the registered definition's own (actor, queue) — the
    # WorkflowDef's placement fields ("workflow"/"default"). The projection
    # never walked that cohort: the escalation rows parked forever under the
    # default on_exhausted policy (no actor_config row → no dispatch capacity,
    # the strict-queue worker never listening). The escalation body's presence
    # is the registered definition's own law (the enqueue is skipped without
    # one — no body, no rows, no cohort).
    from taskq.workflows.api._loop import ESCALATION_STEP_KEY
    from taskq.workflows.definitions import get_registry

    try:
        definition = get_registry().get(compiled.name)
    except KeyError:
        definition = None
    if (
        definition is not None
        and ESCALATION_STEP_KEY in definition.bodies
        and any(
            node.loop_spec is not None and node.loop_spec.on_exhausted == "escalate"
            for node in compiled.nodes.values()
        )
    ):
        cohorts.add((definition.actor, definition.queue))
    return cohorts, caps


_projection_cache: tuple[list[ActorConfig], list[str]] | None = None
_projection_cache_key: tuple[tuple[int, int], ...] | None = None


def project_with_failures() -> tuple[list[ActorConfig], list[str]]:
    """BOOT PROJECTION with its failures' names: the same projection
    :func:`project_workflow_actor_configs` runs, returning also the
    compile failures (one string per skipped workflow — the app, the
    workflow, the defect) so the boot gate can name WHY nothing
    dispatchable projects. The compiles populate the D1 definition
    registry in this process (the intercept's body resolution answers
    from these very compiles), and the compiled graphs' (actor, queue)
    cohorts project into ``ActorConfig`` rows — the same carrier, the
    same ``sync_actor_config`` surface, the same drift guards the vanilla
    ``@actor`` refs ride at boot. the VISIBILITY LAW'S CALL SITE: the
    workflow actors are VISIBLE to the estate — the dispatch capacity
    LATERAL sees their cohorts, the drift machinery, the admin page,
    ``TASKQ_QUEUES_STRICT`` — no second, invisible actor population.

    An actor name carrying TWO queues is refused
    (``WorkflowActorQueueConflictError``). TWO granularities, two arms:
    a workflow whose own cohorts conflict — or whose build function
    raises, or whose graph fails validation — skips THAT WORKFLOW
    LOUDLY (``workflow-projection-skipped``: the app, the workflow, the
    defect named) and the healthy workflows still project — one broken
    build fn must not refuse the ENTIRE worker's boot (one broken
    build fn must not refuse the healthy apps' boot). The conflict across workflows/apps — two HEALTHY
    declarations projecting the same actor name onto different queues —
    is the remaining refusal: that is not a broken app to skip, it is
    the drift the estate's guards exist to refuse (skipping one side
    silently would make its rows unclaimable — the invisible cohort by
    another door). The split placement (a source on ``default``, a chain
    on ``gpu``) is expressed with DISTINCT actor names per queue; the
    override-warning path (one queue silently winning) is dead.

    An
    actor name carrying TWO different capacity terms is refused
    (``WorkflowActorCapacityConflictError``). Two granularities, the
    same two arms: within one workflow the declaration is broken — that
    workflow skips LOUDLY (the isolation arm above, its cohorts
    unprojected); ACROSS workflows/apps two HEALTHY declarations
    fighting over one actor's terms REFUSES the boot — skipping one
    side would project the OTHER's terms, and the actor would claim
    under a capacity nobody declared (the segfault guard failing open
    by another door). A node carrying different terms is a DIFFERENT
    actor — give it its own name.

    DETERMINISTIC ORDER (sorted): the sync's drift comparison and the
    event stream read the projection — a stable order is the readable
    one.
    """
    global _projection_cache, _projection_cache_key
    signature = tuple(
        sorted(
            (id(app), len(cast("WorkflowAppFace", app).workflow_names()))
            for app in iter_imported_apps()
        )
    )
    if _projection_cache is not None and _projection_cache_key == signature:
        # the callers own their lists: a fresh copy per call, the cache's
        # own lists never leave the module
        return list(_projection_cache[0]), list(_projection_cache[1])
    totals: dict[str, tuple[str, set[str]]] = {}
    capacity_totals: dict[str, _CapacityTerms] = {}
    omitted_cap_totals: set[str] = set()
    failures: list[str] = []
    for app in iter_imported_apps():
        workflow_app = cast("WorkflowAppFace", app)
        app_face = f"{type(app).__module__}.{type(app).__name__}"
        for name in sorted(workflow_app.workflow_names()):
            workflow_cohorts: dict[str, set[str]] = {}
            _cohorts: set[tuple[str, str]] = set()
            _caps: dict[str, _CapacityTerms] = {}
            try:
                compiled = workflow_app.get(name)
                record_compiled(name, compiled)
                _cohorts, _caps = _workflow_cohorts(compiled)
                for actor, queue in sorted(_cohorts):
                    seen = workflow_cohorts.setdefault(actor, set())
                    seen.add(queue)
                    if len(seen) > 1:
                        raise WorkflowActorQueueConflictError(
                            f"workflow actor {actor!r} is declared over queues "
                            f"{sorted(seen)} — actor_config is keyed by actor "
                            "(one queue per actor, the estate's own law). The "
                            "split placement is expressed with DISTINCT actor "
                            "names per queue: the chain's gpu step is a "
                            "gpu-named actor (e.g. actor='wf-gpu', queue='gpu')."
                        )
            except WorkflowActorCapacityConflictError:
                #  the capacity conflict is never skippable — the
                # isolation arm's skip stranded the conflicted workflow's
                # rows forever (no cohort projected, nothing claims them,
                # the queue-trap door never sees the cohort) and the
                # refusal is the across-apps arm's own semantics. The
                # other failure classes (a raising build fn, a validation
                # refusal, the queue conflict) keep the skip-loudly arm.
                raise
            except Exception as exc:  # Why: the isolation is the fix — one broken build fn (a raising builder, a validation refusal, the workflow's own queue conflict) must not refuse the worker's whole boot; the failure is the same skip-loudly arm for every shape.
                failures.append(f"{app_face}.{name}: {type(exc).__name__}: {str(exc)[:200]}")
                logger.error(
                    "workflow-projection-skipped",
                    app=app_face,
                    workflow=name,
                    error_class=type(exc).__name__,
                    error=str(exc)[:300],
                    remedy=(
                        "this workflow's cohorts are NOT projected and its "
                        "rows will not claim until the declaration is fixed; "
                        "the healthy workflows' cohorts project unchanged"
                    ),
                )
                continue
            if not workflow_cohorts:
                # the compile succeeded and produced nothing dispatchable (the
                # app declares no workflows, or this workflow's builder wired
                # nothing / returned None) — a runnable-cohort gate reads this
                # list, so the state is named, never collapsed into "nothing
                # imported".
                failures.append(
                    f"{app_face}.{name}: the workflow projects no cohorts — "
                    "the builder wired no nodes (or returned None)"
                )
                continue
            # the across-workflow capacity merge: deliberately outside the
            # isolation above, matching the across-workflow queue merge. Two
            # healthy declarations declaring one actor name with different
            # capacity terms is the drift the guards refuse; skipping one side
            # silently would project the other side's terms, and the actor
            # would claim under a capacity nobody declared (the segfault guard
            # failing open by another door). Raised, never skipped.
            across_conflict_template = (
                "workflow actor {actor!r} is declared with two "
                "different capacity terms across workflows/apps "
                "({differing}); "
                "actor_config is keyed by actor (one capacity "
                "per actor, the estate's own law)."
            )
            for actor in sorted(workflow_cohorts):
                _record_capacity_terms(
                    actor,
                    _caps.get(actor, _UNSET_CAPACITY_TERMS),
                    capacity_totals,
                    omitted_cap_totals,
                    error_template=across_conflict_template,
                )
            for actor, seen in workflow_cohorts.items():
                queues = totals.get(actor)
                if queues is None:
                    totals[actor] = (next(iter(seen)), seen)
                    continue
                merged = queues[1] | seen
                if len(merged) > 1:
                    raise WorkflowActorQueueConflictError(
                        f"workflow actor {actor!r} is projected over queues "
                        f"{sorted(merged)} across workflows/apps — "
                        "actor_config is keyed by actor (one queue per "
                        "actor, the estate's own law); two HEALTHY "
                        "declarations fighting over one cohort name is the "
                        "drift the guards refuse, never a silent skip"
                    )
                totals[actor] = (next(iter(merged)), merged)
    configured: list[ActorConfig] = []
    for actor, (queue, _seen) in sorted(totals.items()):
        # or their unset defaults: an actor whose nodes declare no capacity
        # terms projects both caps as UNSET and result_ttl as None.
        # reservations do not ride the row (ActorConfig has no field for them):
        # their slot rows materialize through the bootstrap's ensure-slots
        # pass, fed by :func:`collect_workflow_reservations`.
        terms = capacity_totals.get(actor)
        if terms is None:
            terms = _UNSET_CAPACITY_TERMS
        configured.append(
            ActorConfig(
                actor=actor,
                # Omission and CLEAR_POLICY stay distinct through policy
                # resolution: the former preserves a code-owned stored cap;
                # the latter explicitly converges it to SQL NULL.
                max_concurrent=terms.max_concurrent,
                max_pending=UNSET,
                result_ttl=terms.result_ttl,
                queue=queue,
                metadata=dict(_PROJECTION_METADATA),
                # the handle's declaration, carried through the decl's terms —
                # "operator" (the default) is the estate's seed-only law,
                # unchanged; "code" is the config sync's deploy-by-code opt-in.
                capacity_owner=terms.capacity_owner,
            )
        )
    _projection_cache = (configured, failures)
    _projection_cache_key = signature
    # the callers own their lists: the compute path returns a fresh
    # copy too — the cache's own lists never leave the module on
    # either path
    return list(configured), list(failures)


def project_workflow_actor_configs() -> list[ActorConfig]:
    """Every imported app's workflows compile here
    (populating the D1 definition registry in this process — the
    intercept's body resolution answers from these very compiles) and
    the compiled graphs' cohorts project into ``ActorConfig`` rows —
    the projection :func:`project_with_failures` runs, the failures'
    names dropped (the logs carry them)."""
    return project_with_failures()[0]


# ── the boot's rate-limit collection (the admission terms) ────────────────────────────


def _iter_live_recorded_workflows() -> Iterator[tuple[str, str, CompiledWorkflow | None]]:
    """Yield ``(app_face, name, compiled)`` for every workflow declared on
    live imported apps (:func:`iter_imported_apps`), resolving each through
    the recorded compile cache without re-invoking the build function.
    ``compiled`` is ``None`` when projection skipped the workflow.

    Never the process-global ``_compiled`` dict alone: that cache has no
    eviction, so a workflow deleted from its app in-process (the
    reload/redeploy story) leaves its graph strongly referenced FOREVER,
    and a collect walking the dict kept registering an ORPHAN's buckets
    beside the live estate's — a surviving workflow re-declaring the
    same bucket name with a different config then raised the registry's
    conflict refusal at the collect's register — the GHOST REFUSED the
    BOOT. The live-apps walk is the one base both siblings share: the
    orphaned graphs' terms stop registering (the ghosts die), and the
    two collects cannot drift apart again."""
    for app in iter_imported_apps():
        workflow_app = cast("WorkflowAppFace", app)
        app_face = f"{type(app).__module__}.{type(app).__name__}"
        for name in sorted(workflow_app.workflow_names()):
            try:
                compiled = get_compiled_workflow(name)
            except KeyError:
                compiled = None
            yield app_face, name, compiled if isinstance(compiled, CompiledWorkflow) else None


def workflow_deps_factory_count() -> int:
    """The distinct live app factory bindings the shutdown budget models.

    Called after the boot projection has recorded the live compiles. Several
    workflows of one app share its binding and therefore one potential
    sequential release; a second app's binding adds its own close timeout.
    """
    return len(
        {
            id(compiled.deps_factory)
            for _app, _name, compiled in _iter_live_recorded_workflows()
            if compiled is not None and compiled.deps_factory is not None
        }
    )


def collect_workflow_rate_limits(registry: RateLimitRegistry) -> tuple[list[str], list[str]]:
    """the BOOT'S COLLECT (the vanilla actors' collection pass's sibling
    — the admission-terms surface): every imported app's compiled
    graphs walk once (the LIVE apps' names — :func:
    `_iter_live_recorded_workflows`, the reservations sibling's one
    base; the orphan-inclusive ``_compiled`` walk registered the stale
    cache's ghosts — buckets for workflows no live app declares — and
    their refusals broke the boot); each
    workflow-declared rate-limit INSTANCE (``TokenBucket``/
    ``SlidingWindow`` — on a ``step``, a map_source, or a ``RouteArm``)
    registers into the worker's resolved ``RateLimitRegistry``
    (``register()``'s own idempotency + the ``_same_config`` conflict
    refusal — the bootstrap's law); every plain-``str`` name that no
    registry entry backs is REPORTED (the caller's WARNING — W2's own
    register: probably a typo, may be declared on another app the fleet
    serves, never a refusal). The keyed-ref shape cannot reach here
    (the wiring verbs refuse it).

    two LIVE workflows declaring one bucket name with different configs
    is the refused defect — the registry's own duplicate-name law — but
    the refusal names the RESOLVED BUCKET and the differing config
    fields, never the raw ``__slots__`` reprs the registry's message
    carries (an address is not a diagnosis).

    Returns ``(registered_names, unknown_names)`` — the registration
    log's and the warning's inputs. Call after
    :func:`project_workflow_actor_configs` (the compiles are recorded).
    A workflow the projection skipped (a raising build fn, a validation
    refusal, the workflow's own queue conflict) skips LOUDLY here too
    (``workflow-rate-limit-collect-skipped`` — the reservations sibling's
    own isolation arm; the build fn is never re-invoked to resurrect
    it)."""
    from taskq.ratelimit.sliding_window import SlidingWindow
    from taskq.ratelimit.token_bucket import TokenBucket

    registered: list[str] = []
    unknown: list[str] = []
    for app_face, name, compiled in _iter_live_recorded_workflows():
        if compiled is None:
            logger.error(
                "workflow-rate-limit-collect-skipped",
                app=app_face,
                workflow=name,
                error_class="KeyError",
                error=f"no recorded compile for {name!r}",
                remedy=(
                    "this workflow's rate limits are NOT collected and "
                    "its declared buckets will not register at boot; "
                    "the healthy workflows' buckets register unchanged"
                ),
            )
            continue
        decls: list[object] = []
        for node in compiled.nodes.values():
            decls.extend(node.rate_limits)
            decls.extend(node.map_rate_limits)
            if node.map_arms is not None:
                for arm in node.map_arms.values():
                    decls.extend(arm.rate_limits)
        for chain in compiled.chains:
            for step_key in chain.steps:
                decls.extend(chain.resolved_policy(step_key, resolve_names=False).rate_limit_decls)
        from taskq.workflows._effects import collect_terminal_effects
        from taskq.workflows._policy import resolve_execution_policy

        for effect_registration in collect_terminal_effects(compiled).values():
            actor = effect_registration.effect.policy.actor
            queue = effect_registration.effect.policy.queue
            assert isinstance(actor, str) and isinstance(queue, str)
            target = resolve_execution_policy(
                step_policy=effect_registration.effect.policy,
                compatibility_actor=actor,
                compatibility_queue=queue,
                resolve_names=False,
            )
            decls.extend(target.rate_limit_decls)
        for entry in decls:
            if isinstance(entry, TokenBucket | SlidingWindow):
                try:
                    registry.register(entry)
                except ValueError as exc:
                    # the raw-repr message with the bucket's own name + the
                    # config diff, the original chained (``from exc`` — the
                    # cause is kept).
                    try:
                        existing = registry.get_rate_limit(entry.name)
                    except KeyError:
                        existing = None
                    where = (
                        "; ".join(rate_limit_config_diff(existing, entry))
                        if existing is not None
                        else f"the registry refused it ({exc})"
                    )
                    raise ValueError(
                        f"workflow rate-limit bucket {entry.name!r} is declared "
                        f"with a config that conflicts with the bucket already "
                        f"registered under the same name ({where}) — one bucket "
                        "per name (the registry's own duplicate-name law); give "
                        "the differing node its own bucket."
                    ) from exc
                registered.append(entry.name)
            elif isinstance(entry, KeyedRateLimitRef):
                # the ref registers by base_name (the same-config idempotent,
                # the different-config ValueError) — the fork-stamped concrete
                # names resolve back through it at claim.
                registry.register_keyed_rate_limit_ref(entry)
            elif isinstance(entry, str) and not registry.has_rate_limit(entry):
                unknown.append(entry)
    return registered, sorted(set(unknown))


def collect_workflow_reservations(
    registry: RateLimitRegistry | None = None,
) -> tuple[list[ConcurrencyReservation], list[str]]:
    """the WORKFLOW-DECLARED RESERVATIONS' COLLECT (the vanilla actors'
    collection pass's sibling — ``_bootstrap``'s ``actor_ref.reservations``
    loop, over the projected graphs): every imported app's RECORDED
    compiled graphs walk once — the collect reads the projection's own
    ``record_compiled`` cache (matching
    :func:`collect_workflow_rate_limits`: never re-invokes the build
    function or repeats compile+validate);
    each node decl's ``ConcurrencyReservation`` INSTANCE is gathered —
    the ``@app.actor(reservations=[...])`` handle's terms flowing through
    the wiring into the decls, the step's own ``reservations=``
    beside it, the route arms' own declarations too, the workflow's
    run-level ``run_reservations=`` among them (one walk —
    :func:`taskq.workflows._policy.iter_reservation_declaration_sites` — so
    no acquiring site is invisible here) — and every plain
    ``str`` name is GATHERED BESIDE THEM (the rate-limits collect's
    own second slot): the bootstrap warns when no registry entry backs
    the name (probably a typo, may be registered by a vanilla actor —
    never a refusal; the row still stamps the name, the claim-time
    fail-closed arm remains the enforcer). Call after
    :func:`project_workflow_actor_configs` (the compiles are recorded).

    Returns ``(reservations, unknown_names)`` — the registration pass's
    and the warning's inputs.

    DEDUP BY NAME, DETERMINISTIC ORDER: the same instance (or an equal
    config) declared on several nodes is returned once; the return is
    name-sorted, so the collection is byte-stable regardless of the app
    registry's iteration order. A name declared with TWO DIFFERENT
    configs is the refused defect (the registry's own
    duplicate-name-different-config law, pre-empted at the collect):
    ``ValueError``, both configs named — one reservation per name.
    ``(name, slots, lease, keyed,
    lock_lease)`` — the identity that SURVIVES the rebind. The schema is
    EXCLUDED: the declaration's schema is the import-time default (the
    settings are unknowable there) and the boot's rebind owns the live
    binding — two same-name same-config differing-schema declarations
    are one reservation, not a conflict.

    The caller (the bootstrap) registers the returned instances into the
    resolved rate-limit registry (one registry, one acquire path) and
    feeds them to the same ensure-slots pass the vanilla reservations
    ride — their slot rows materialize at boot exactly like the vanilla
    ones'. Per-workflow build failures skip LOUDLY (the projection's own
    isolation arm — one broken builder must not refuse the boot; the
    projection has already named it). the WALK'S BASE is the sibling
    rate-limit collect's own (:func:`_iter_live_recorded_workflows` —
    the LIVE apps' names over the recorded cache, one base the two
    collects share: the orphaned graphs' terms stop registering, the
    ghosts die)."""
    by_name: dict[str, ConcurrencyReservation] = {}
    unknown: list[str] = []

    def _take(entry: object) -> None:
        """the DEDUP'S own TAKE (one home — the node decls and the route
        arms' own declarations (the passthrough) feed the same
        name-keyed law; a plain ``str`` name is GATHERED, never
        silently dropped)."""
        if isinstance(entry, FiniteReservationCohort):
            _take(entry.ref)
            for reservation in entry.reservations():
                _take(reservation)
        elif isinstance(entry, ConcurrencyReservation):
            existing = by_name.get(entry.name)
            if existing is None:
                by_name[entry.name] = entry
                # the fields that survive the rebind — the schema is the rebind's
            # own decision, never a discriminator. A differing keyed/lock_lease
            # is a materially different bucket (the fleet-reclaim mark, the
            # heartbeat's extension), refused like any other config drift.
            elif (existing.slots, existing.lease, existing.keyed, existing.lock_lease) != (
                entry.slots,
                entry.lease,
                entry.keyed,
                entry.lock_lease,
            ):
                raise ValueError(
                    f"reservation name {entry.name!r} is declared with "
                    f"two different configs across workflow nodes "
                    f"(slots={existing.slots}, lease={existing.lease}, "
                    f"keyed={existing.keyed}, lock_lease="
                    f"{existing.lock_lease} vs slots={entry.slots}, "
                    f"lease={entry.lease}, keyed={entry.keyed}, "
                    f"lock_lease={entry.lock_lease}) — one "
                    "reservation per name (the registry's own "
                    "duplicate-name law); give the differing node its "
                    "own reservation."
                )
        elif isinstance(entry, KeyedReservationRef):
            # the ref registers by base_name into the caller's registry (the
            # parameter is None on the collect-only callers — the
            # declaration-only walks), where the fork-stamped concrete names
            # resolve back through it at claim.
            if registry is not None:
                registry.register_keyed_reservation_ref(entry)
        elif isinstance(entry, str):
            unknown.append(entry)

    for app_face, name, compiled in _iter_live_recorded_workflows():
        if compiled is None:
            # Not recorded means projection skipped this workflow (build error,
            # validation failure, or queue conflict); skip loudly without
            # re-invoking the build function so healthy workflows still collect.
            logger.error(
                "workflow-reservation-collect-skipped",
                app=app_face,
                workflow=name,
                error_class="KeyError",
                error=f"no recorded compile for {name!r}",
                remedy=(
                    "this workflow's reservations are NOT collected and "
                    "its declared slots will not materialize at boot; "
                    "the healthy workflows' reservations collect "
                    "unchanged"
                ),
            )
            continue
        for entry in compiled.run_reservations:
            _take(entry)
        for site in iter_reservation_declaration_sites(compiled):
            for entry in site.declarations:
                _take(entry)
    return [by_name[res_name] for res_name in sorted(by_name)], sorted(set(unknown))


# ── the execution door ───────────────────────────────────────────────────

type _RunnerKey = tuple[str, str, str, str, str, bool, str]
"""``(schema, workflow name, worker id, worker default, checkout bound, prefer_sql,
claim lease)``."""

_RunnerEntry = tuple[Any, DepsResolution | None, Any]
type _RunnerBucket = dict[_RunnerKey, _RunnerEntry]
_RUNNER_BUCKET_ATTR: Final[str] = "_taskq_workflow_runners"
_runner_loops: weakref.WeakSet[asyncio.AbstractEventLoop] = weakref.WeakSet()


def _cached_runner_bucket(loop: asyncio.AbstractEventLoop) -> _RunnerBucket | None:
    bucket = getattr(loop, _RUNNER_BUCKET_ATTR, None)
    return cast("_RunnerBucket", bucket) if isinstance(bucket, dict) else None


def _reset_runner_cache_for_tests() -> None:
    for loop in list(_runner_loops):
        bucket = _cached_runner_bucket(loop)
        if bucket is not None:
            bucket.clear()
            delattr(loop, _RUNNER_BUCKET_ATTR)
    _runner_loops.clear()


_unbound_runners: dict[_RunnerKey, _RunnerEntry] = {}


def _runner_bucket() -> dict[_RunnerKey, _RunnerEntry]:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return _unbound_runners
    bucket = _cached_runner_bucket(loop)
    if bucket is None:
        bucket = {}
        setattr(loop, _RUNNER_BUCKET_ATTR, bucket)
        _runner_loops.add(loop)
    return bucket


def _runner_for(
    name: str,
    pool: asyncpg.Pool,
    schema: str,
    worker_id: JobId,
    default_start_to_close: timedelta | None = None,
    *,
    deps_resolution: DepsResolution | None = None,
    acquire_timeout: float | None = None,
    prefer_sql: bool = False,
    lock_lease: timedelta | None = None,
) -> Any:
    from taskq.workflows.api._runner import FlowRunner

    default_key = "" if default_start_to_close is None else repr(default_start_to_close)
    timeout_key = "" if acquire_timeout is None else repr(acquire_timeout)
    lease_key = "" if lock_lease is None else repr(lock_lease)
    key: _RunnerKey = (
        schema,
        name,
        str(worker_id),
        default_key,
        timeout_key,
        prefer_sql,
        lease_key,
    )
    bucket = _runner_bucket()
    cached = bucket.get(key)
    if cached is not None and cached[0] is pool and cached[1] is deps_resolution:
        return cached[2]
    compiled = get_compiled_workflow(name)
    # the compiled carries the app's deps binding — the static instance bound at
    # ``WorkflowApp(deps=…)``, or the factory declared at
    # ``WorkflowApp(deps_factory=…)``. A factory-bound app reaching this door
    # arrives with the WORKER-AND-LOOP-SCOPED resolution the door prepared
    # (``_worker_deps.prepare_worker_deps``): every runner of the app on this
    # worker and loop then drives that ONE resolution, so the factory runs once
    # and every body receives the same instance. The explicit ``deps=`` keeps
    # the static arm's long-standing call shape; ``None`` lets the runner fall
    # back to the compile's binding (the dev/test callers that own a runner's
    # lifetime themselves).
    runner = FlowRunner(
        compiled,
        pool,
        schema,
        worker_id=worker_id,
        deps=(
            compiled.deps
            if isinstance(compiled, CompiledWorkflow) and deps_resolution is None
            else None
        ),
        deps_resolution=deps_resolution,
        # the worker settings' value, threaded from the dispatch loop's deps.
        # Process-stable (the settings load once at boot), and part of the
        # cache key — a changed default builds its own runner, never inherits.
        default_start_to_close=default_start_to_close,
        acquire_timeout=acquire_timeout,
        prefer_sql=prefer_sql,
        # The worker settings' claim lease: a body's caller-owned emit
        # re-stamps the source's lease with it on commit (see
        # StepContext._claim_lease). Process-stable like the default
        # deadline, and part of the cache key for the same reason.
        lock_lease=lock_lease,
    )
    bucket[key] = (pool, deps_resolution, runner)
    return runner


async def teardown_worker_workflow_state(worker_id: UUID) -> None:
    """The worker's ONE workflow-runtime teardown — the exit-stack callback
    ``_bootstrap._main`` pushes after the TaskGroup drained and before
    ``open_worker_deps`` closes the role pools.

    Releases the worker's factory-created deps on the RUNNING loop (bounded,
    error-isolated: see ``_worker_deps.teardown_worker_deps``) and evicts the
    runners cached for it — a runner left behind would hold a resolution that
    was just released, and a later worker lifecycle in this process (a
    re-boot, a test) would reuse it and fail ``the deps owner is closed`` on
    its first deps-declaring body.

    Only this worker's entries and runners go: a co-resident worker's live
    state on the same loop is untouched.
    """
    await teardown_worker_deps(worker_id)
    _forget_worker_runners(worker_id)


def _forget_worker_runners(worker_id: UUID) -> None:
    """Evict this worker's runner cache entries on the RUNNING loop (the
    unbound bucket is the dev/test seam's own and dies with the registry's
    test reset)."""
    loop = asyncio.get_running_loop()
    bucket = _cached_runner_bucket(loop)
    if bucket is None:
        return
    identity = str(worker_id)
    for key in [key for key in bucket if key[2] == identity]:
        bucket.pop(key, None)
    if not bucket:
        delattr(loop, _RUNNER_BUCKET_ATTR)
        _runner_loops.discard(loop)


async def reload_worker_workflow_state(worker_id: UUID, *, drain_timeout: float) -> None:
    """The worker's workflow-deps RELOAD hand-off — the callback
    ``WorkerDeps.reload_drain`` carries into ``reload_credentials``.

    Awaited at the top of every credential reload, before any pool is swapped:
    each app factory's generation is re-read, the resolutions' live queues are
    drained (bounded by *drain_timeout*), the superseded instances released
    exactly once, and the worker's cached runners evicted so the next claim
    builds a runner whose binding is the current generation. Doing it before
    the swap is what keeps the ordering contract: a slow body that finishes
    inside the drain bound still completes against open pools, and a reload of
    unchanged generations still asks the live claims to settle.

    This drains the deps GENERATIONS; the pools a claim may still be admitted
    on are the reload gate's (`WorkerDeps.reload_gate`, held by the dispatch
    path for the claim's lifetime and awaited by each old pool's close).

    Never raises: the rotation reports its own failures (drained late, release
    timed out, release raised) through the workflow-deps telemetry, and a
    reload must not abort the credential rotation or the worker's TaskGroup
    because a factory-created resource misbehaved.
    """
    reports = await rotate_worker_deps(worker_id, drain_timeout=drain_timeout)
    if any(report.rotated for report in reports):
        _forget_worker_runners(worker_id)


async def terminalize_operator_cancelled_claim(
    pool: asyncpg.Pool,
    *,
    schema: str,
    worker_id: JobId,
    job_id: JobId,
    attempt: int | None = None,
    claim_epoch: int | None = None,
    acquire_timeout: float | None = None,
    prefer_sql: bool = False,
) -> CancelVerdictResult:
    """Write the workflow-aware ``cancelled`` terminal for one claimed row.

    A workflow node's terminal is the ENGINE's, never a generic job write:
    the same fenced finalize every body outcome takes (the step ledger's
    terminal row, the ``state_change`` event, the reservation release, the
    cleared lock columns, the attempt ledger, and the dependent/completion
    wake-ups). A cancelled claim cannot finalize through the runner — the
    body may never unwind (the ladder's whole reason for existing), or the
    worker's shutdown orchestration owns the exit — so this door reconstructs
    the claim from the row and takes the identical route.

    ``"not_workflow"``: the row is not a workflow node row (a vanilla job,
    the run's own root row, a missing row) — the caller's generic
    ``mark_cancelled`` / ``mark_abandoned`` still owns it, unchanged.
    ``"applied"``: the cancelled terminal landed.
    ``"fenced"``: the row IS a workflow node but the finalize fence declined
    — a peer owns it now or it is already terminal. No terminal verdict was
    written on the job row or its outer ledger, and the caller must not write
    a generic verdict either; the row's own state is the record. The attempt's
    claim-to-ledger adoption and its nested-claim fencing may still have
    committed before the finalize fence declined.

    *attempt* / *claim_epoch* are the caller's in-memory claim identity (the
    fence a registered attempt must present). ``None`` means the caller holds
    no identity (the ladder's unheld class), and the row's own current
    identity is the fence — sound because a re-claim bumps the epoch, so a
    stale read can only lose the fence.

    *acquire_timeout* bounds every pool checkout this write makes (the
    worker's ``dispatcher_command_timeout`` for the callers that hold it). A
    worker calling this from a shutdown window must pass it: an exhausted pool
    would otherwise hang the claim's write for the rest of the process's life,
    which is exactly the budget the orchestrator's own phases are racing.
    ``None`` keeps the unbounded contract for callers with no settings handle.
    *prefer_sql* declares whether *pool* reaches a transaction-mode pooler.
    """
    with _settlement_stage("read_claim", acquire_timeout):
        async with pool.acquire(timeout=acquire_timeout) as conn:
            rec = await conn.fetchrow(
                render_sql(_CANCELLED_CLAIM_READ_SQL_TEMPLATE, schema), job_id
            )
    if rec is None or rec["flow_id"] is None or rec["step_key"] is None:
        return "not_workflow"
    if rec["step_key"] == "__flow__":
        # The run's own root row is not a node: the cancel's root flip owns it.
        return "not_workflow"
    # The read resolves the CURRENT ledger claim, but a registered caller
    # presents its OWN claim fence. Refuse a stale/foreign claim before
    # finalize's fenced arm can touch that current ledger row: otherwise a
    # re-claimed row's new ledger is fenced by the old attempt's call even
    # though the jobs-row CAS correctly declines the terminal.
    if rec["status"] != "running" or rec["locked_by_worker"] != worker_id:
        return "fenced"
    if attempt is not None and rec["attempt"] != attempt:
        return "fenced"
    if claim_epoch is not None and rec["claim_epoch"] != claim_epoch:
        return "fenced"
    if attempt is None or claim_epoch is None:
        attempt = cast(int, rec["attempt"])
        claim_epoch = cast(int, rec["claim_epoch"])
    ledger_id = JobId(rec["ledger_id"]) if rec["ledger_id"] is not None else None
    ledger_claimed_at = rec["ledger_claimed_at"]
    # THE COMMITTED CAUSE: a peer-cancelled node records the peer cause on its
    # job row, its ledger row and its terminal projection; only an operator
    # cancel (or an unmarked cancellation) records ``WorkflowCancelled``.
    from taskq.workflows.api._runner_defer import WORKFLOW_CANCELLED_CLASS

    cancel_class = CANCEL_ORIGIN_PEER_FAILURE if rec["peer_cancelled"] else WORKFLOW_CANCELLED_CLASS
    if ledger_id is None:
        # THE CLAIM-TO-LEDGER WINDOW: the fleet's dispatch claims the jobs row
        # (running, the epoch bumped, the lock taken) BEFORE
        # ``run_fleet_claimed_step`` claims its step-ledger row, so a cancel
        # landing between the two finds a running node with no ledger claim.
        # This door is that claim's last writer, so it takes the claim the
        # runner would have taken next (the same idempotent statement: a
        # conflict with an existing row re-stamps it and hands the row back)
        # and settles it. Without it the row's only terminal writer would
        # refuse forever and the node would keep the lease the cancel exists
        # to release.
        from taskq.workflows.engine import render_workflow_sql
        from taskq.workflows.ledger import claim_step_ledger

        with _settlement_stage("adopt_ledger", acquire_timeout):
            async with pool.acquire(timeout=acquire_timeout) as conn:
                adopted = await claim_step_ledger(
                    conn,
                    render_workflow_sql(schema, prefer_sql=prefer_sql),
                    flow_id=JobId(cast(UUID, rec["flow_id"])),
                    job_id=job_id,
                    step_key=str(rec["step_key"]),
                    map_index=cast("int | None", rec["map_index"]),
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                )
        ledger_id = adopted.ledger_id
        ledger_claimed_at = adopted.claimed_at
    with _settlement_stage("fence_nested_claims", acquire_timeout):
        await _fence_operator_cancelled_nested_claims(
            pool,
            schema=schema,
            flow_id=JobId(cast(UUID, rec["flow_id"])),
            job_id=job_id,
            step_key=str(rec["step_key"]),
            attempt=attempt,
            claim_epoch=claim_epoch,
            error_class=cancel_class,
            acquire_timeout=acquire_timeout,
            prefer_sql=prefer_sql,
        )
    applied = await _write_cancelled_terminal(
        pool,
        schema=schema,
        flow_id=JobId(cast(UUID, rec["flow_id"])),
        job_id=job_id,
        step_key=str(rec["step_key"]),
        map_index=cast("int | None", rec["map_index"]),
        workflow_name=cast("str | None", rec["workflow"]),
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=claim_epoch,
        ledger_id=ledger_id,
        ledger_claimed_at=ledger_claimed_at,
        error_class=cancel_class,
        run_finishes_eagerly=bool(rec["run_finishes_eagerly"]),
        acquire_timeout=acquire_timeout,
        prefer_sql=prefer_sql,
    )
    return "applied" if applied else "fenced"


async def _fence_operator_cancelled_nested_claims(
    pool: asyncpg.Pool,
    *,
    schema: str,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    attempt: int,
    claim_epoch: int,
    error_class: str,
    acquire_timeout: float | None = None,
    prefer_sql: bool = False,
) -> None:
    """Fence every live nested claim before the outer terminal.

    A substep's ``except Exception`` outcome writer does not see cancellation,
    and a loop body can absorb it without running the driver's unwind arms.
    The shared operator terminal seam is therefore the one owner that covers
    body unwinds, phase 3 and shutdown alike. Failure propagates: committing
    the outer terminal after a failed cleanup would knowingly strand the very
    phantom this fence exists to settle, so the caller's normal retry owns it.
    """
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql(schema, prefer_sql=prefer_sql)
    async with pool.acquire(timeout=acquire_timeout) as conn:
        claims = await conn.fetch(
            render_sql(_CANCELLED_LIVE_NESTED_CLAIMS_SQL_TEMPLATE, schema),
            flow_id,
            job_id,
            attempt,
            claim_epoch,
            f"{job_id}/",
            f"{job_id}.iter",
            step_key,
            f"{step_key}.iter",
        )
        for claim in claims:
            await conn.execute(
                wsql.ledger_fence_by_id,
                claim["id"],
                error_class,
                claim["updated_at"],
            )


@contextmanager
def _settlement_stage(stage: str, acquire_timeout: float | None) -> Generator[None]:
    """Name the settlement step a bounded write escapes from.

    Every step below makes at least one bounded wait, and both shapes raise
    ``TimeoutError`` without a word of context: ``asyncio.timeout`` expiry and
    ``asyncpg.Pool.acquire(timeout=…)`` both produce a bare ``TimeoutError()``
    whose message is the empty string. A log record built from ``str(exc)``
    then renders an exhausted pool identically to a Postgres error with no
    message, and cannot say which of the six steps stalled. The exception
    class is preserved; only the stage tag and (when the message is empty) a
    message naming the stage and its bound (or the bound's absence) are added.
    """
    try:
        yield
    except asyncio.CancelledError:
        # A cancellation is a control signal, not a failed step: no stage tag.
        raise
    except Exception as exc:
        tag_settlement_stage(exc, stage)
        if isinstance(exc, TimeoutError) and not str(exc):
            message = (
                f"{stage} timed out with no explicit bound"
                if acquire_timeout is None
                else f"{stage} timed out after {acquire_timeout}s"
            )
            enriched = TimeoutError(message)
            tag_settlement_stage(enriched, stage)
            raise enriched from exc
        raise


async def _finalize_within[T](
    acquire_timeout: float | None, write: Coroutine[Any, Any, T], *, stage: str
) -> T:
    """Await one settlement step under the caller's pool/statement bound.

    ``asyncio.timeout(None)`` is the unbounded case, so every caller keeps one
    code path whether or not it holds a worker settings bound. *stage* names
    the step (see :func:`_settlement_stage`) so a timeout says which step
    expired instead of raising a bare ``TimeoutError()``.
    """
    with _settlement_stage(stage, acquire_timeout):
        async with asyncio.timeout(acquire_timeout):
            return await write


async def _write_cancelled_terminal(
    pool: asyncpg.Pool,
    *,
    schema: str,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    map_index: int | None,
    workflow_name: str | None,
    worker_id: JobId,
    attempt: int,
    claim_epoch: int,
    ledger_id: JobId | None,
    ledger_claimed_at: Any,
    error_class: str,
    run_finishes_eagerly: bool,
    acquire_timeout: float | None = None,
    prefer_sql: bool = False,
) -> bool:
    """The workflow cooperative-cancel terminal, once for every door that reaches it.

    Returns whether the fenced terminal landed. A refusal (an absent claim
    identity, a row a peer now owns, an already-terminal row) writes nothing
    and is not an error — the row's actual state is the record.

    *run_finishes_eagerly* is whether the run adopted ``run_reservations`` (it
    owes its seats) or declared a run-level terminal hook (it owes the hook's
    intent), read off its root by the caller's claim read. This terminal is a
    node terminal like any other, so such a run whose last body unwinds here
    owes the eager drain seat — the already-terminal post-cooperative-cancel
    drain — and an ordinary run pays nothing.

    *acquire_timeout* bounds the whole downstream settlement — the engine's
    fenced finalize, the wake write and the projection — when the caller holds
    a worker settings bound. The three engine helpers keep their own
    signatures (they are shared with the whole run path), so the bound is
    applied here, at the seam that owes it: the operator-cancel write is the
    one that must never outlive a shutdown budget. ``None`` keeps the
    unbounded contract.
    """
    from taskq.workflows._emit import run_pays_emit_capacity, wake_emit_backpressure
    from taskq.workflows._progress import KIND_NODE_TERMINAL, project_auto_event
    from taskq.workflows.engine import finalize_node, render_workflow_sql

    # An applied terminal without its claim's ledger record would leave the
    # ledger 'running' beside a terminal row: refused, never written. The
    # caller filters this case (it is the one that read the row's status), so
    # this is the door's own closed guard, not a reachable path.
    if ledger_id is None:  # pragma: no cover
        return False
    wsql = render_workflow_sql(schema, prefer_sql=prefer_sql)
    compiled = None
    if workflow_name is not None:
        try:
            compiled = get_compiled_workflow(workflow_name)
        except KeyError:
            # The stamp names a workflow this process did not compile (e.g., a
            # rolling deploy's superseded definition). The cancel terminal
            # still lands; only the emit-capacity probe is skipped, and the
            # durable exact-marker sweep covers recovery.
            logger.info(
                "workflow-cancel-terminal-uncompiled-run",
                flow_id=str(flow_id),
                workflow=workflow_name,
            )
    final = await _finalize_within(
        acquire_timeout,
        finalize_node(
            pool,
            wsql,
            flow_id=flow_id,
            job_id=job_id,
            step_key=step_key,
            worker_id=worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            outcome="cancelled",
            error_class=error_class,
            error_message=(
                "cancelled by a peer's failure before the node completed"
                if error_class == CANCEL_ORIGIN_PEER_FAILURE
                else "cancelled by an operator before the node completed"
            ),
            map_index=map_index,
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            # Only bounded runs with a capacity-parking source pay the
            # terminal emit-capacity probe; uncompiled workflows skip it and
            # rely on the durable exact-marker sweep.
            emit_capacity=compiled is not None
            and run_pays_emit_capacity(cast("EmitCapacityDeclaration", compiled)),
        ),
        stage="finalize_node",
    )
    if not final.applied:
        return False
    if run_finishes_eagerly:
        # The cancelled terminal may be the run's last live work (its root
        # already terminal after the cooperative unwind): the eager drain seat
        # frees the run's seats and settles its run-level hook now instead of at
        # the next sweep tick.
        from taskq.workflows._run_reservations import release_run_slots_if_drained

        await release_run_slots_if_drained(pool, wsql, flow_id, acquire_timeout=acquire_timeout)
    if final.intent_created:
        await _finalize_within(
            acquire_timeout,
            wake_emit_backpressure(pool, wsql, flow_id=flow_id),
            stage="wake_emit_backpressure",
        )
    try:
        await _finalize_within(
            acquire_timeout,
            project_auto_event(
                pool,
                wsql,
                flow_id=flow_id,
                node_id=job_id,
                kind=KIND_NODE_TERMINAL,
                payload={
                    "outcome": "cancelled",
                    "step_key": step_key,
                    # The committed class, read off the finalize result: a
                    # peer-cancelled node projects the peer cause, matching its
                    # job and ledger rows.
                    "error_class": final.error_class or error_class,
                },
            ),
            stage="project_auto_event",
        )
    except Exception as exc:  # Why: the asymmetry every projection keeps — a lost projection is a freshness loss, never a correctness one.
        logger.warning(
            "progress-projection-lost",
            kind="progress-projection-lost",
            run_id=str(flow_id),
            node=str(job_id),
            projection=KIND_NODE_TERMINAL,
            error=str(exc)[:200],
        )
    return True


async def execute_flow_job(
    *,
    pool: asyncpg.Pool,
    schema: str,
    worker_id: JobId,
    job: JobRow,
    default_start_to_close: timedelta | None = None,
    cancel_state: CancelCarrier | None = None,
    acquire_timeout: float | None = None,
    on_node_classification: Callable[[bool], None] | None = None,
    prefer_sql: bool = False,
    header: ClaimedFlowHeader | None = None,
    admission_refusal: Exception | None = None,
    lock_lease: timedelta | None = None,
) -> FlowExecution:
    """Execute one claimed workflow row on THIS worker.

    *job* is the row the fleet's dispatch claimed (running, the attempt
    incremented, the epoch bumped, the lock held by *worker_id*). The
    door resolves the body from the REGISTERED definition — the flow
    root's stamped ``metadata.workflow`` name (D1, the same durable leg
    the leader's fire arm uses), one bounded primary-key read for the
    step identity + the stamp — and runs it through the runner's own
    machinery (:meth:`FlowRunner.run_fleet_claimed_step`): the ledger
    claim, the emitter, the router, the ladder, the two-transaction
    finalize, the same fences. not a second execution semantics.

    ``default_start_to_close`` is the WORKER'S DEFAULT DEADLINE (the wf
    start_to_close fix — the resolution chain's own tail): the worker
    settings' value, threaded from the dispatch loop's deps; the row's
    own stamp (the declared bound) outranks it — the vanilla
    ``_effective_start_to_close`` chain's own order. ``None`` = no
    default — an undeclared row's body runs unbounded.

    ``cancel_state`` is the attempt's live cancel carrier. ``acquire_timeout``
    bounds out-of-band operator-cancel terminal checkouts. ``on_node_classification``
    reports whether the claimed row is a workflow node. ``prefer_sql`` declares
    whether *pool* sits behind a transaction-mode pooler. ``lock_lease`` is the
    worker's claim lease (``lock_lease`` in :class:`~taskq.settings.WorkerSettings`):
    it rides every :class:`~taskq.workflows.api._ctx.StepContext` the runner
    builds for a claimed tail, so a body's caller-owned emit can re-stamp the
    source's lease when the caller's own transaction commits a page. The
    emit-capable door is still the ``chain_source`` shape —
    ``StepContext.emit_batch`` refuses a non-``chain_source`` context before any
    lease stamp could be read — while a loop-iteration context
    (:mod:`taskq.workflows.api._runner_loop`) carries no lease at all.

    ``header`` is the attempt's :class:`ClaimedFlowHeader` when the caller
    already read it (the fleet admission gate does, on the same claimed row):
    the door then resolves the body from it instead of paying a second
    primary-key read. ``None`` = this caller did not (the direct/tool callers,
    the tests), and the door reads it itself.

    ``admission_refusal`` is a refusal the caller's admission gate PROVED before
    the body could run (a child flow whose live waiting ancestors hold the
    bucket it needs — a structural deadlock no retry can break). The door routes
    it through the runner's ladder, where a deterministic class terminal-fails
    the node on this attempt with the class on the record and the run's own
    terminal follows, so the child flow ends rather than snooze-looping. The
    claim's identity is spent by then, which is why the refusal is settled HERE
    and not by the caller.

    Returns the execution record (:class:`FlowExecution`) — the outcome
    label (``succeeded`` / ``laddered`` / ``held`` / ``deferred`` /
    ``fenced`` — the tail's outcome faces, including control-flow and
    claim-fence unwinds) beside the REAL identities the door resolved on the way.

    Raises :class:`WorkflowBodyUnresolvableError` when the stamped name
    or the step key resolves to nothing registered in this process —
    the caller's defined behavior is the actor-not-found parking (the
    loud, budget-free snooze), never a silent wedge — and
    :class:`WorkflowRootMissingError` when the run's ``__flow__`` root
    row itself is gone (durable run-root corruption: no body can resolve
    without the root's stamp, and the caller's bounded release arm owns
    that disposition).
    """
    flow_raw = job.metadata.get("flow_id")
    if flow_raw is None:
        raise WorkflowBodyUnresolvableError(
            f"job {job.id} carries no flow_id in its metadata — the "
            "execution door is for workflow rows only"
        )
    claimed = header
    if claimed is None:
        claimed = await read_claimed_flow_header(
            pool, schema, job.id, acquire_timeout=acquire_timeout
        )
    if on_node_classification is not None:
        on_node_classification(claimed is not None and claimed.is_node)
    if claimed is None or claimed.step_key is None:
        raise WorkflowBodyUnresolvableError(
            f"the claimed row {job.id} is gone or carries no step_key — "
            "the execution door resolves workflow rows only"
        )
    workflow_name = claimed.workflow_name
    if claimed.root_id is None:
        # The run's ``__flow__`` root row is GONE (retention archived it out
        # from under a surviving child, or the row was deleted outright). The
        # ``LEFT JOIN`` above collapses that to a NULL workflow name, which is
        # a different defect: a root that IS there without the stamp. Naming
        # the corruption as corruption keeps the consumer loop's bounded,
        # budget-free root-missing release in play instead of the
        # body-unresolvable snooze, which cannot ever resolve.
        raise WorkflowRootMissingError(flow_raw, job.id, seat="execution-door")
    if not workflow_name:
        raise WorkflowBodyUnresolvableError(
            f"the flow root of row {job.id} stamps no workflow name — "
            "the body resolves from the registered definition (D1), and "
            "the stamp is the resolution's durable leg"
        )
    try:
        compiled = get_compiled_workflow(workflow_name)
    except KeyError:
        raise WorkflowBodyUnresolvableError(
            f"workflow {workflow_name!r} is not compiled in this process "
            "— the definitions are imported by the projection's compile "
            "pass (D1); a row stamped with an unimported workflow names "
            "a deployment defect"
        ) from None
    # The app's factory binding (``WorkflowApp(deps_factory=…)``) resolves
    # through the WORKER-AND-LOOP scope: every workflow of this app on this
    # worker mints ONE instance on this loop's first deps-declaring body, and
    # the worker's shutdown teardown releases it before the role pools close
    # (``teardown_worker_workflow_state`` ← ``_bootstrap._main``'s exit stack).
    # A static ``deps=`` app has nothing to prepare: the instance rides the
    # compile into the runner.
    binding = compiled.deps_factory if isinstance(compiled, CompiledWorkflow) else None
    deps_resolution = (
        prepare_worker_deps(binding, workflow=workflow_name, worker_id=worker_id)
        if binding is not None
        else None
    )

    # the root's stamped override through the shared parse → domain-clamp →
    # degrade cascade (``resolve_priority_stamp`` — a stamp a hand-crafted row
    # rendered unparseable or out-of-domain degrades to no override, never a
    # door death).
    raw_priority: object | None = claimed.run_priority
    run_priority = resolve_priority_stamp(raw_priority)
    row = {
        "id": job.id,
        "step_key": claimed.step_key,
        "map_index": claimed.map_index,
        "payload": job.payload,
        "trace_id": job.trace_id,
        # the dispatch claim's own decode carries the column (the vanilla
        # JobRow's field — the row is the truth); the runner's enforcement
        # resolves it over the worker's default.
        "start_to_close": job.start_to_close,
        "max_attempts": job.max_attempts,
        "retry_kind": job.retry_kind,
        "retry_base_seconds": job.retry_base.total_seconds(),
        "retry_cap_seconds": job.retry_cap.total_seconds(),
        "retry_backoff": job.retry_backoff,
        "retry_jitter": job.retry_jitter,
        # the fork's builders read the source row's already-resolved
        # reservation names off it — the children ride the source row's cohort
        # (never a per-item re-derivation).
        "metadata": job.metadata,
    }
    from taskq.workflows.api._runner_errors import WorkflowRunError

    runner = _runner_for(
        workflow_name,
        pool,
        schema,
        worker_id,
        default_start_to_close=default_start_to_close,
        deps_resolution=deps_resolution,
        acquire_timeout=acquire_timeout,
        prefer_sql=prefer_sql,
        lock_lease=lock_lease,
    )
    try:
        outcome = await runner.run_fleet_claimed_step(
            JobId(cast(UUID, flow_raw)),
            row,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
            run_priority=run_priority,
            flow_input=decode_flow_input(claimed.flow_payload),
            cancel_state=cancel_state,
            admission_refusal=admission_refusal,
        )
    except WorkflowRootMissingError:
        # Pass through durable run-root corruption without wrapping it as a
        # body-resolution failure; tx2 already rolled back and the worker's
        # bounded release arm handles the disposition.
        raise
    except asyncio.CancelledError:
        # AN OPERATOR'S CANCELLED CLAIM TERMINALISES HERE, inside the attempt's
        # own task — the same place the vanilla consumer's CancelledError arm
        # writes its verdict. The cancellation may arrive as the body honouring
        # the flag (a cooperative raise), as the cancel ladder's phase-2
        # escalation delivering its cancel, or as a shutdown's forcing phase;
        # the LIVE carrier the dispatch registered says who asked. OPERATOR is
        # this door's verdict: the workflow node terminalises as `cancelled`
        # through the engine's own fenced finalize (step ledger, reservation
        # release, lock columns, completion wake-ups), never `abandoned` and
        # never stranded `running`. A SHUTDOWN signal is the DISPATCH's own
        # release disposition (the claim-epoch-scoped interruption back to the
        # fleet), never a terminal here.
        if cancel_state is not None and cancel_state.cancel_origin is CancelOrigin.OPERATOR:
            try:
                await shield_with_retrieval(
                    terminalize_operator_cancelled_claim(
                        pool,
                        schema=schema,
                        worker_id=worker_id,
                        job_id=job.id,
                        attempt=job.attempt,
                        claim_epoch=job.claim_epoch,
                        acquire_timeout=acquire_timeout,
                        prefer_sql=prefer_sql,
                    )
                )
            except Exception as exc:  # Why: the CancelledError below is the real signal and must survive; the terminal's failure is logged with its cause, and the cancel ladder's later workflow-aware write is the retry that owns it.
                logger.warning(
                    "workflow-cancel-terminal-failed",
                    job_id=str(job.id),
                    flow_id=str(flow_raw),
                    error_type=type(exc).__name__,
                    # The settlement step the write escaped from (the door tags
                    # its own stages) and the pool-checkout bound this attempt
                    # was dispatched under, so a stalled step and a failing
                    # statement are distinguishable at 3am.
                    stage=settlement_stage_of(exc) or "terminalize_operator_cancelled_claim",
                    acquire_timeout_s=acquire_timeout,
                    error=str(exc)[:200],
                )
        raise
    except WorkflowRunError as exc:
        # the deterministic WorkflowRunError refusals' own bounded route: a
        # step key this process's graph does not carry (a version-skewed
        # step, the root marker row), the loop drivers' iteration-bound and
        # ledger-identity refusals, the loop-carry contract — every one is
        # DETERMINISTIC (a retry re-refuses), so the defined disposition is
        # the budget-free body-unresolvable parking this translation feeds
        # (worker/run.py's sibling release arm), never the generic
        # dispatch-flow-failed owner (whose recovery is claim resolution +
        # reconcile/refund/reclaim — an unbounded claim→fail→refund cycle
        # for a deterministic refusal) and never an infra fault. The
        # runner's own ladder owns execution failures; only the resolution
        # failures escape. The root-missing corruption above is the ONE
        # exception: it passes through unwrapped to its own arm.
        raise WorkflowBodyUnresolvableError(
            f"row {job.id}'s step {claimed.step_key!r} is unresolvable in this process: {exc}"
        ) from exc
    return FlowExecution(
        outcome=outcome,
        step_key=claimed.step_key,
        workflow_name=workflow_name,
        flow_id=str(flow_raw),
    )
