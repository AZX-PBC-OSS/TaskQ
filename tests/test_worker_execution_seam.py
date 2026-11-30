"""The fleet executor's own tests (``taskq/workflows/_worker_execution.py``
is the scoped-coverage gate's least-tested seam and its most important one).

``taskq/workflows/_worker_execution.py`` is the queue-IS-the-runtime seam:
the app registry (the capability predicate's input), the boot projection
(F3 — the cohorts the fleet's dispatch LATERAL reads), and the execution
door (a claimed row EXECUTES on the claiming worker, exactly once). The
execution-fix's probes (``.measurements/execution-probe/*``) proved the
seam on a live deployment; these pins hold it on every battery run:

* **the REGISTRY** — weak membership, the reset seam, the capability
  predicate's exact law;
* **the PROJECTION** — the cohorts a compiled graph can stamp, the
  one-queue-per-actor refusal, the deterministic order, the
  ``workflow_actor`` metadata stamp (the estate sees the population);
* **the DOOR** — the claimed/intercepted/executed-once/queue-routed path
  against a live PG: the fleet's ``dispatch_batch`` claims the row
  (queue-routed through the projected cohort, capability-fenced),
  ``execute_flow_job`` resolves the body from the REGISTERED definition,
  runs the runner's own machinery, and the body lands EXACTLY once; and
  every unresolvable shape (no flow link, a vanished row, no step key,
  an unstamped root, an uncompiled name) refuses LOUD
  (``WorkflowBodyUnresolvableError``) — the parking semantics, never a
  silent wedge.
"""

from __future__ import annotations

import asyncio
import enum
import json
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId, JobRow
from taskq.backend._records import _job_row_from_record
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.context import CancelOrigin
from taskq.ratelimit.composition import AcquiredResource
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.deps import WorkerDeps
from taskq.worker.shutdown import ShutdownPhase
from taskq.workflows import FlowRunner, Promise, WorkflowApp, build, step
from taskq.workflows import _worker_execution as seam

if TYPE_CHECKING:
    from taskq.workflows.api._app import CompiledWorkflow


def _claimed_row(record: asyncpg.Record) -> JobRow:
    """The claimed record decoded through the backend's own read model
    (the same decode the fleet's dispatch loop performs)."""
    return _job_row_from_record(record)


class Ingest(BaseModel):
    doc_id: str


@dataclass(frozen=True, slots=True)
class EnrichDeps:
    """The deps seam's demo shape (the app's declared Deps)."""

    marker: str = "bound-once"


class Report(BaseModel):
    ref: str


# ── module-level bodies (the compile's hint resolution reads globals) ────

_EXECUTIONS: list[str] = []


async def _observed_body(ctx: Any, params: Ingest) -> Report:
    """The door's victim body: records ITS own execution (the
    executed-exactly-once observation is the body's append, read back
    after the door returns)."""
    _EXECUTIONS.append(str(params.doc_id))
    return Report(ref=params.doc_id)


# ── the registry + the capability predicate (pure) ───────────────────────


async def _seam_body(ctx: object) -> dict[str, str]:
    return {}


def test_the_app_registry_is_weak_and_resettable() -> None:
    """A registered app is observable (``iter_imported_apps`` /
    ``workflow_execution_capable``); the reset seam clears it — the
    conftest's autouse isolation drives exactly this."""
    seam.reset_app_registry_for_tests()
    try:
        app = WorkflowApp()
        seam.register_app(app)
        assert app in seam.iter_imported_apps()
        # an imported app is not capability — at least one runnable workflow
        # must project. An app that declares no workflow cannot resolve a body.
        assert seam.workflow_execution_capable() is False, (
            "an imported app with no runnable workflow is not capability"
        )

        @app.workflow("seam-capability-probe")
        def seam_capability_probe() -> Promise[object]:
            return build(step(_seam_body, key="probe"))

        assert seam.workflow_execution_capable() is True, (
            "the mounted app's runnable workflow projects the capability"
        )
        seam.reset_app_registry_for_tests()
        assert seam.iter_imported_apps() == []
        assert seam.workflow_execution_capable() is False, (
            "a process that never imported an app CANNOT execute flow bodies"
        )
    finally:
        seam.reset_app_registry_for_tests()


def test_the_compiled_cache_round_trips_and_misses_loud() -> None:
    """``record_compiled`` is the door's D1 face; a name that was never
    compiled misses with ``KeyError`` — the door converts it to the
    LOUD unresolvable error, never a silent wedge."""
    marker = object()
    seam.record_compiled("seam_probe_flow", marker)
    try:
        assert seam.get_compiled_workflow("seam_probe_flow") is marker
    finally:
        seam._compiled.pop("seam_probe_flow", None)
    with pytest.raises(KeyError):
        seam.get_compiled_workflow("seam_probe_never_compiled")


# ── the boot projection (F3's call site) ─────────────────────────────────


def test_the_runner_door_carries_the_apps_deps_binding(wf_pool: asyncpg.Pool) -> None:
    """The deps seam's worker door (the DI capability): the compile
    carries the app's bound instance (``WorkflowApp(deps=…)``) and
    ``_runner_for`` — the worker-hosted execution door's runner factory —
    hands the instance to its runner, the same binding the vanilla door
    and the packaged run read. No re-mint, no registry probe, no
    getattr-string: the instance rides the compiled object."""
    seam.reset_app_registry_for_tests()
    try:
        deps = EnrichDeps(marker="worker-door")
        app = WorkflowApp(deps=deps)

        @app.workflow("seam_deps_flow")
        def seam_deps_flow() -> Promise[object]:
            node = step(
                _observed_body, Ingest(doc_id="d"), key="solo", actor="wf-seam", queue="q-seam"
            )
            return build(node)

        app.get("seam_deps_flow")  # the door's compile + registration
        worker_id = JobId(new_uuid())
        runner = seam._runner_for("seam_deps_flow", wf_pool, "deps_probe_schema", worker_id)
        assert runner._deps is deps
    finally:
        seam.reset_app_registry_for_tests()


def test_the_runner_door_hands_each_worker_its_own_runner(wf_pool: asyncpg.Pool) -> None:
    """The runner cache's behavior, from the caller's side: the same
    (schema, workflow, worker) against the same pool hands back the same
    runner (one deps binding, one validation per worker process), a
    different worker_id hands back a DIFFERENT one (the worker-scoped
    identity — the runner's state never crosses workers), and a swapped
    pool re-mints (a stale pool's cached runner never serves a new
    pool). The cache dict stays internal — the pin asserts what callers
    receive."""
    seam.reset_app_registry_for_tests()
    try:
        app = WorkflowApp()

        @app.workflow("seam_runner_cache_flow")
        def seam_runner_cache_flow() -> Promise[object]:
            node = step(
                _observed_body, Ingest(doc_id="d"), key="solo", actor="wf-seam", queue="q-seam"
            )
            return build(node)

        app.get("seam_runner_cache_flow")  # the door's compile + registration
        worker_id = JobId(new_uuid())
        first = seam._runner_for("seam_runner_cache_flow", wf_pool, "cache_probe_schema", worker_id)
        second = seam._runner_for(
            "seam_runner_cache_flow", wf_pool, "cache_probe_schema", worker_id
        )
        assert second is first, "identical callers share one runner"
        other_worker = seam._runner_for(
            "seam_runner_cache_flow", wf_pool, "cache_probe_schema", JobId(new_uuid())
        )
        assert other_worker is not first, "a different worker's runner is distinct"
        swapped_pool = cast(
            Any, object()
        )  # a different pool object; the constructor only stores it
        re_minted = seam._runner_for(
            "seam_runner_cache_flow", swapped_pool, "cache_probe_schema", worker_id
        )
        assert re_minted is not first, "a swapped pool re-mints the runner"
    finally:
        seam.reset_app_registry_for_tests()


async def test_the_runner_cache_preserves_each_calls_settlement_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop's out-of-band cancel inherits its attempt's checkout bound.

    Two bounds on the same schema/workflow/worker/pool must not share a cached
    runner: the second attempt's settlement would otherwise use the first
    attempt's timeout.
    """
    seam.reset_app_registry_for_tests()
    observed: list[float | None] = []

    async def _terminal(*args: object, **kwargs: object) -> str:
        observed.append(cast("float | None", kwargs["acquire_timeout"]))
        return "applied"

    monkeypatch.setattr(seam, "terminalize_operator_cancelled_claim", _terminal)
    try:
        app = WorkflowApp()

        @app.workflow("seam_runner_timeout_flow")
        def seam_runner_timeout_flow() -> Promise[object]:
            return build(step(_observed_body, Ingest(doc_id="d"), key="solo"))

        app.get("seam_runner_timeout_flow")
        pool = cast(Any, object())
        worker_id = JobId(new_uuid())
        for bound in (0.125, 0.25, None):
            runner = seam._runner_for(
                "seam_runner_timeout_flow",
                pool,
                "timeout_probe_schema",
                worker_id,
                acquire_timeout=bound,
            )
            outcome = await runner._terminalize_cancelled_run(  # pyright: ignore[reportPrivateUsage]  # Why: the loop driver's outbound settlement call is the observable boundary.
                JobId(new_uuid()),
                {"id": new_uuid(), "step_key": "counter"},
                worker_id=worker_id,
                attempt=1,
                claim_epoch=0,
            )
            assert outcome == "cancelled"

        assert observed == [0.125, 0.25, 5.0]
    finally:
        seam.reset_app_registry_for_tests()


def test_the_projection_projects_the_declared_cohorts() -> None:
    """Every imported app's workflows compile here (the D1 registry
    populates as a side effect) and the graphs' (actor, queue) cohorts
    project as sorted ``ActorConfig`` rows stamped ``workflow_actor`` —
    the dispatch capacity LATERAL's visible population."""
    seam.reset_app_registry_for_tests()
    try:
        app = WorkflowApp()

        @app.workflow("seam_projection_flow")
        def seam_projection_flow() -> Promise[object]:
            node = step(
                _observed_body, Ingest(doc_id="d"), key="solo", actor="wf-seam", queue="q-seam"
            )
            return build(node)

        configs = seam.project_workflow_actor_configs()
        seam_cohorts = [(c.actor, c.queue) for c in configs if c.actor == "wf-seam"]
        assert seam_cohorts == [("wf-seam", "q-seam")], seam_cohorts
        for config in configs:
            if config.actor == "wf-seam":
                assert config.metadata.get("workflow_actor") is True, (
                    "the projection's rows carry the workflow_actor stamp — "
                    "the estate sees the population as PROJECTED (F3)"
                )
        # The projection's compile side effect: the D1 registry holds the
        # definition in this process (the door's body resolution). The
        # compile is deterministic, not memoized: a re-derive is equal,
        # not identical (the registry's own idempotency law).
        compiled = cast("CompiledWorkflow", seam.get_compiled_workflow("seam_projection_flow"))
        assert compiled.name == "seam_projection_flow"
        assert app.get("seam_projection_flow").nodes.keys() == compiled.nodes.keys()
    finally:
        seam.reset_app_registry_for_tests()


def test_the_projection_refuses_one_actor_over_two_queues() -> None:
    """The one-queue law: one actor name declared over TWO queues is the
    refused defect (``actor_config`` is keyed by actor) — the split
    placement is expressed with DISTINCT actor names per queue. TWO
    granularities (the F2-3 isolation's law): a workflow whose own
    cohorts conflict skips THAT WORKFLOW LOUDLY (the healthy apps boot);
    the conflict ACROSS workflows/apps is the raise (skipping one side
    silently would make its rows unclaimable — the invisible cohort by
    another door)."""
    seam.reset_app_registry_for_tests()
    try:
        app = WorkflowApp()

        @app.workflow("seam_conflict_flow")
        def seam_conflict_flow() -> Promise[object]:
            node = step(_observed_body, Ingest(doc_id="d"), key="solo", actor="wf-split")
            second = step(_observed_body, node, key="two", actor="wf-split", queue="gpu")
            return build(second)

            # the skip-loudly arm (F2-3) — the boot survives, the defect is named,

        # the broken workflow's cohorts project NOTHING (the isolation pin owns
        # the log's shape; here the seam's contract: the projection does not
        # raise on the workflow's own conflict).
        configs = seam.project_workflow_actor_configs()
        assert all(c.actor != "wf-split" for c in configs), (
            "the conflicting workflow's cohorts projected NOTHING"
        )

        # the raise — two healthy declarations fighting over one cohort name is
        # the drift the guards refuse, never a silent skip.
        healthy = WorkflowApp()

        @healthy.workflow("seam_conflict_other")
        def seam_conflict_other() -> Promise[object]:
            third = step(
                _observed_body, Ingest(doc_id="d"), key="one", actor="wf-split", queue="q1"
            )
            return build(third)

        second_app = WorkflowApp()

        @second_app.workflow("seam_conflict_rival")
        def seam_conflict_rival() -> Promise[object]:
            fourth = step(
                _observed_body, Ingest(doc_id="d"), key="one", actor="wf-split", queue="q2"
            )
            return build(fourth)

        with pytest.raises(seam.WorkflowActorQueueConflictError) as excinfo:
            seam.project_workflow_actor_configs()
        assert "wf-split" in str(excinfo.value)
        assert "across workflows/apps" in str(excinfo.value)
    finally:
        seam.reset_app_registry_for_tests()


def test_the_projection_is_deterministically_ordered() -> None:
    """Two cohorts project in SORTED order (the drift comparison and the
    event stream read the projection — the readable order is the law)."""
    seam.reset_app_registry_for_tests()
    try:
        app = WorkflowApp()

        @app.workflow("seam_order_flow_b")
        def seam_order_flow_b() -> Promise[object]:
            return build(
                step(_observed_body, Ingest(doc_id="d"), key="s", actor="wf-b", queue="qb")
            )

        @app.workflow("seam_order_flow_a")
        def seam_order_flow_a() -> Promise[object]:
            return build(
                step(_observed_body, Ingest(doc_id="d"), key="s", actor="wf-a", queue="qa")
            )

        cohorts = [(c.actor, c.queue) for c in seam.project_workflow_actor_configs()]
        assert cohorts == sorted(cohorts), cohorts
        assert ("wf-a", "qa") in cohorts and ("wf-b", "qb") in cohorts
    finally:
        seam.reset_app_registry_for_tests()


# ── the execution door (live PG — the fleet path) ────────────────────────


async def _capable_worker_row(conn: asyncpg.Connection, schema: str, worker_id: UUID) -> None:
    """The dispatch fence's data leg: a registered worker whose boot ran
    the F3 projection (``workflow_execution`` stamped)."""
    await conn.execute(
        f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, metadata) '
        "VALUES ($1, 'seam-pin', 1, '{default}', $2::jsonb)",
        worker_id,
        json.dumps({"workflow_execution": True}),
    )


async def _project_cohorts_into(conn: asyncpg.Connection, schema: str) -> None:
    """The boot's sync surface, as the worker's boot performs it: the
    projection's cohorts land in ``actor_config``."""
    for config in seam.project_workflow_actor_configs():
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '
            "ON CONFLICT (actor) DO NOTHING",
            config.actor,
            config.queue,
        )


@pytest.mark.integration
async def test_the_door_executes_a_claimed_row_exactly_once_queue_routed(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The fleet path, end to end: the app registered → the projection
    stamps the cohorts → ``create_flow`` writes the root + the node row →
    ``dispatch_batch`` CLAIMS the row (queue-routed through the projected
    cohort, capability-fenced) → ``execute_flow_job`` resolves the body
    from the REGISTERED definition and runs the runner's own machinery →
    the body executed EXACTLY once, the node terminalized."""
    seam.reset_app_registry_for_tests()
    _EXECUTIONS.clear()
    try:
        app = WorkflowApp()

        @app.workflow("seam_door_flow")
        def seam_door_flow() -> Promise[object]:
            return build(step(_observed_body, Ingest(doc_id="claimed"), key="solo"))

        await _project_cohorts_into(wf_conn, wf_schema)
        worker_id = new_uuid()
        await _capable_worker_row(wf_conn, wf_schema, worker_id)

        runner = FlowRunner(app.get("seam_door_flow"), module_pg_pool, wf_schema)
        flow_id = (await runner.create_flow(input={"doc_id": "claimed"})).flow_id

        # the node row sits on the projected cohort's queue and the fleet's
        # dispatch claims it for the capable worker.
        dispatched = await dispatch_batch(
            wf_conn,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
            queues=["default"],
            limit_n=5,
            worker_id=worker_id,
            lock_lease=timedelta(seconds=30),
        )
        assert len(dispatched) == 1, f"the flow row was not queue-routed/claimed: {dispatched}"
        record = dispatched[0]
        assert record["step_key"] == "solo"

        job = _claimed_row(record)
        assert job.metadata.get("flow_id") is not None
        outcome = await seam.execute_flow_job(
            pool=module_pg_pool,
            schema=wf_schema,
            worker_id=JobId(worker_id),
            job=job,
        )
        # the execution returns the FlowExecution record — the outcome label
        # and the real identities the door resolved on the way; the assert
        # reads the Record, never a bare string.
        assert outcome.outcome == "succeeded", outcome
        assert outcome.step_key == "solo" and outcome.workflow_name == "seam_door_flow"
        assert _EXECUTIONS == ["claimed"], (
            f"the body ran {len(_EXECUTIONS)}x — the door's exactly-once law broke"
        )
        node = await wf_conn.fetchrow(
            f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', record["id"]
        )
        assert node is not None and node["status"] == "succeeded", node
        # The runner's own ledger machinery ran (the same tx1/tx2, not a
        # second execution semantics): one claim row, the flow terminal.
        claims = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1', flow_id
        )
        assert claims == 1, claims
        # The ledger claim is terminal (the runner's own finalize ran —
        # tx1/tx2, not a second execution semantics). The root row is a
        # cache, never the decider: its terminal verdict belongs to the
        # maintenance derivation, not to this door.
        ledger_status = await wf_conn.fetchval(
            f'SELECT status FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1', flow_id
        )
        assert ledger_status == "succeeded", ledger_status
    finally:
        seam.reset_app_registry_for_tests()
        _EXECUTIONS.clear()


def _running_row(job_id: JobId, metadata: dict[str, object], *, actor: str = "wf") -> JobRow:
    """A claimed-row read model: running, attempt 1, epoch 0 — the shape
    the fleet's dispatch hands the intercept."""
    from datetime import UTC, datetime

    now = datetime.now(tz=UTC)
    return JobRow(
        id=job_id,
        actor=actor,
        queue="default",
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=now,
        scheduled_at=now,
        metadata=metadata,
    )


@pytest.mark.integration
async def test_the_door_refuses_a_row_without_a_flow_link(
    wf_schema: str, module_pg_pool: asyncpg.Pool
) -> None:
    """The door is for workflow rows only: a claimed row whose metadata
    carries no ``flow_id`` refuses LOUD (the intercept never routes one
    here; a hand-routed one names itself)."""
    with pytest.raises(seam.WorkflowBodyUnresolvableError, match="no flow_id"):
        await seam.execute_flow_job(
            pool=module_pg_pool,
            schema=wf_schema,
            worker_id=JobId(new_uuid()),
            job=_running_row(JobId(new_uuid()), metadata={}),
        )


@pytest.mark.integration
async def test_the_door_refuses_a_vanished_row(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool
) -> None:
    """A claimed row gone from the table (a crash-window delete) refuses
    LOUD — the bounded read answers nothing, the door never invents a
    body to run."""
    ghost_flow = await wf_conn.fetchval(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', 'running', '__flow__', "
        "$2::jsonb) RETURNING id",
        new_uuid(),
        json.dumps({"flow_id": str(new_uuid()), "workflow": "seam_ghost"}),
    )
    with pytest.raises(seam.WorkflowBodyUnresolvableError, match="gone or carries no step_key"):
        await seam.execute_flow_job(
            pool=module_pg_pool,
            schema=wf_schema,
            worker_id=JobId(new_uuid()),
            job=_running_row(JobId(new_uuid()), metadata={"flow_id": str(ghost_flow)}),
        )


@pytest.mark.integration
async def test_the_door_refuses_a_row_without_a_step_key(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool
) -> None:
    """The claimed-row read model needs the step identity; a row with no
    ``step_key`` (the flow root itself, routed by defect) refuses LOUD."""
    root_flow = str(new_uuid())
    root_id = await wf_conn.fetchval(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', 'running', NULL, "
        "$2::jsonb, $3) RETURNING id",
        new_uuid(),
        json.dumps({"flow_id": root_flow, "workflow": "seam_root"}),
        # the run's cohort (the shipped shape — the check's own law); the
        # pin's subject is the door's refusal of the missing step
        # identity, never the cohort's absence.
        root_flow,
    )
    with pytest.raises(seam.WorkflowBodyUnresolvableError, match="gone or carries no step_key"):
        await seam.execute_flow_job(
            pool=module_pg_pool,
            schema=wf_schema,
            worker_id=JobId(new_uuid()),
            job=_running_row(JobId(root_id), metadata={"flow_id": str(new_uuid())}, actor="flow"),
        )


@pytest.mark.integration
async def test_the_door_refuses_a_flow_root_without_a_workflow_stamp(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool
) -> None:
    """The stamp is the resolution's durable leg: a flow root predating
    the stamp (``metadata.workflow`` absent) leaves the body
    unresolvable — LOUD, budget-free parking (the actor-not-found
    semantics), never a silent wedge."""
    flow_id = new_uuid()
    node_id = await wf_conn.fetchval(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, deps_pending) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'solo', "
        "$2::jsonb, $3, 0) RETURNING id",
        new_uuid(),
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', 'running', '__flow__', "
        "$2::jsonb)",
        flow_id,
        json.dumps({"flow_id": str(flow_id)}),  # no 'workflow' stamp
    )
    with pytest.raises(seam.WorkflowBodyUnresolvableError, match="stamps no workflow name"):
        await seam.execute_flow_job(
            pool=module_pg_pool,
            schema=wf_schema,
            worker_id=JobId(new_uuid()),
            job=_running_row(JobId(node_id), metadata={"flow_id": str(flow_id)}),
        )


@pytest.mark.integration
async def test_the_door_refuses_an_uncompiled_workflow_name(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_pool: asyncpg.Pool
) -> None:
    """A row stamped with a workflow THIS process never compiled names a
    deployment defect (the definitions module imported nowhere) — the
    door refuses LOUD with the deployment-defect message."""
    flow_id = new_uuid()
    node_id = await wf_conn.fetchval(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, deps_pending) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'solo', "
        "$2::jsonb, $3, 0) RETURNING id",
        new_uuid(),
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', 'running', '__flow__', "
        "$2::jsonb)",
        flow_id,
        json.dumps({"flow_id": str(flow_id), "workflow": "seam_never_compiled"}),
    )
    with pytest.raises(seam.WorkflowBodyUnresolvableError, match="not compiled in this process"):
        await seam.execute_flow_job(
            pool=module_pg_pool,
            schema=wf_schema,
            worker_id=JobId(new_uuid()),
            job=_running_row(JobId(node_id), metadata={"flow_id": str(flow_id)}),
        )


# ── the intercept's seams (worker/run.py's lazy resolution) ──────────────


def test_the_intercepts_lazy_seam_resolves_and_maps_the_outcomes() -> None:
    """The worker's intercept resolves the seam LAZILY (the §16.1 law:
    ``import taskq`` never imports the package) and maps the execution
    tail's outcome labels onto the consumed-messages vocabulary."""
    from taskq.worker.run import _workflow_execution_seam

    resolved = _workflow_execution_seam()
    assert resolved is not None
    assert resolved.__name__ == "taskq.workflows._worker_execution"
    # Resolved once: the cache answers identically (process-stable).
    assert _workflow_execution_seam() is resolved

    from taskq.worker.run import _FLOW_OUTCOME_TO_CONSUMED

    # Every label the door can return maps, except the two that intentionally
    # record NO consumed outcome: "fenced" (a stale claim that wrote nothing)
    # and "deferred" (a rescheduled attempt).
    for label in ("succeeded", "laddered", "held"):
        assert label in _FLOW_OUTCOME_TO_CONSUMED, label
    assert "fenced" not in _FLOW_OUTCOME_TO_CONSUMED


def test_the_seams_first_resolution_supplies_the_module_and_memoises_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """COLD resolution: the first call in a process supplies the module.

    Every other pin here presets ``_seam_cache`` (one of them to ``{}``, another
    to a stub dict), so they all exercise the memo-HIT branch. Only the cold
    branch runs in a real worker process, and its answer is what every later
    call reads: if it returned ``None`` the first operator cancel of every
    process would answer NOT_WORKFLOW and a workflow node would be handed to
    the generic terminal writer — settled around its step ledger, the exact
    partition break ``WORKFLOW_NODE_ROW_SQL`` and the door exist to prevent —
    while later calls in the same process succeeded. Intermittent and silent.
    """
    from taskq.worker import _wf_seam
    from taskq.workflows import _worker_execution as door

    monkeypatch.setattr(_wf_seam, "_seam_cache", None)

    assert _wf_seam.workflow_execution_seam() is door, (
        "the seam's cold resolution did not supply the workflow execution module: "
        "the first operator cancel in every process would answer NOT_WORKFLOW"
    )
    assert _wf_seam._seam_cache == {"module": door}, (  # pyright: ignore[reportPrivateUsage]  # Why: the memo is the cold path's own output - the state the later memo-hit calls read.
        "the cold resolution did not memoise the module the resolver returned"
    )
    assert _wf_seam.workflow_execution_seam() is door


# ── the SHUTDOWN channel through the door (release, reclaim, operator win) ─


def _seam_settings(schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "PG_DSN": "postgres://u:p@localhost:5432/db",
            "schema_name": schema,
            "LOCK_LEASE": 60,
            "HEARTBEAT_INTERVAL": 10,
        }
    )


def _seam_deps(pool: asyncpg.Pool, schema: str) -> WorkerDeps:
    return WorkerDeps(
        settings=_seam_settings(schema),
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
        workflow_execution_capable=True,
    )


def _seam_backend(deps: WorkerDeps) -> PostgresBackend:
    """The door's non-terminal release writer over the fixture's own pool."""
    return PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )


async def _claim_one_flow_node(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    pool: asyncpg.Pool,
    name: str,
    topology: Any,
    *,
    seed_metadata: dict[str, object] | None = None,
) -> tuple[JobId, JobRow, UUID]:
    """Compile a one-node flow, project its cohorts, create the run and
    claim its node row through the production dispatch statement.

    *seed_metadata* merges onto the node row before its claim — the durable
    history a retried row carries into this attempt (a source's logical
    attempt, a committed cursor)."""
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[object]:
        return topology()

    await _project_cohorts_into(wf_conn, wf_schema)
    worker_id = new_uuid()
    await _capable_worker_row(wf_conn, wf_schema, worker_id)
    runner = FlowRunner(app.get(name), pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    if seed_metadata:
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
            flow_id,
            json.dumps(seed_metadata),
        )
    dispatched = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        limit_n=10,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=30),
    )
    claimed = [row for row in dispatched if _flow_of(row) == str(flow_id)]
    assert len(claimed) == 1, f"the run's node was not claimed exactly once: {dispatched}"
    return flow_id, _claimed_row(claimed[0]), worker_id


def _flow_of(record: asyncpg.Record) -> str | None:
    raw = cast("object", record["metadata"])
    metadata = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(metadata, dict)
    flow = cast("dict[str, object]", metadata).get("flow_id")
    return None if flow is None else str(flow)


async def _run_flow_door(
    *,
    deps: WorkerDeps,
    backend: PostgresBackend,
    job: JobRow,
    worker_id: UUID,
    flow_slot: tuple[list[AcquiredResource], RateLimitRegistry] | None = None,
) -> str:
    from taskq.worker.run import _dispatch_flow_job

    return await _dispatch_flow_job(
        deps=deps,
        backend=backend,
        job=job,
        worker_id=worker_id,
        enqueuer=cast("Any", object()),
        flow_seam=seam,
        flow_slot=flow_slot,
    )


async def _acquire_slot(
    wf_pool: asyncpg.Pool, wf_schema: str, name: str, *, job_id: JobId, worker_id: UUID
) -> tuple[list[AcquiredResource], RateLimitRegistry]:
    """One real queue-cap reservation slot, the shape the flow intercept
    acquires before the door runs."""
    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.ratelimit.reservation import ConcurrencyReservation, sync_slots

    reservation = ConcurrencyReservation(
        name, slots=1, lease=timedelta(seconds=30), clock=SystemClock(), schema=wf_schema
    )
    registry = RateLimitRegistry()
    registry.register(reservation.rebind_schema(wf_schema))
    await sync_slots([reservation], wf_pool, schema=wf_schema)
    acquired = await registry.acquire_for_actor(
        rate_limits=(), reservations=[name], job_id=job_id, worker_id=worker_id, pg_pool=wf_pool
    )
    assert acquired, f"the probe's {name!r} slot was not acquirable"
    return acquired, registry


async def _assert_slot_released(
    registry: RateLimitRegistry, wf_pool: asyncpg.Pool, name: str, *, worker_id: UUID
) -> None:
    """The door's slot is free again: the same reservation admits a fresh
    claim (a held slot would raise ``ReservationUnavailable``)."""
    probe = await registry.acquire_for_actor(
        rate_limits=(),
        reservations=[name],
        job_id=new_uuid(),
        worker_id=worker_id,
        pg_pool=wf_pool,
    )
    assert probe, f"the door leaked its {name!r} slot"
    await registry.release_for_actor(probe)


async def _wait_registered(deps: WorkerDeps, job_id: JobId) -> Any:
    for _ in range(2000):
        entry = deps.active_jobs.get(job_id)
        if entry is not None:
            return entry
        await asyncio.sleep(0.005)
    raise AssertionError(f"job {job_id} was never registered in deps.active_jobs")


async def _row_state(conn: asyncpg.Connection, schema: str, job_id: JobId) -> dict[str, Any]:
    row = await conn.fetchrow(
        f"SELECT status::text AS status, attempt::int AS attempt, "
        "interrupt_count::int AS interrupt_count, cancel_phase::int AS cancel_phase, "
        "locked_by_worker, lock_expires_at, error_class, metadata "
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert row is not None
    state = dict(row)
    raw = state["metadata"]
    state["metadata"] = json.loads(raw) if isinstance(raw, str) else raw
    return state


async def _assert_cancelled_workflow_node(
    conn: asyncpg.Connection, schema: str, job_id: JobId, flow_id: JobId
) -> None:
    """The operator verdict includes the workflow's own terminal estate."""
    state = await _row_state(conn, schema, job_id)
    assert state["status"] == "cancelled", state
    assert state["error_class"] == "WorkflowCancelled", state
    assert state["locked_by_worker"] is None and state["lock_expires_at"] is None, state
    assert "wf_emit_reservation" not in state["metadata"], state
    ledger = await conn.fetchrow(
        f'SELECT status::text AS status, error_class FROM "{schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND job_id = $2 AND step_key = 'solo'",
        flow_id,
        job_id,
    )
    assert ledger is not None, "the cancelled claim has no workflow ledger row"
    assert (ledger["status"], ledger["error_class"]) == ("cancelled", "WorkflowCancelled"), dict(
        ledger
    )
    events = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change' AND detail->>'to_state' = 'cancelled'",
        job_id,
    )
    assert events == 1, f"the terminal wrote {events} cancelled events"
    attempts = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1', job_id
    )
    assert attempts == 1, "the terminal must record its attempt row"


def _signal_shutdown(deps: WorkerDeps, entry: Any, *, escalate: bool) -> None:
    """What the shutdown orchestration does to one registered attempt: stamp
    the origin on the live carrier, raise the drain observables the door
    routes on, then deliver the signal — cooperatively (the CANCELLING phase's
    event) or as the forcing phase's cancel of the attempt's own task."""
    entry.cancel_origin = CancelOrigin.SHUTDOWN
    entry.ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)
    if deps.shutdown_started_at is None:
        deps.shutdown_started_at = asyncio.get_running_loop().time()
    deps.shutdown_phase = ShutdownPhase.DRAINING
    deps.producer_stop_event.set()
    if escalate:
        entry.task.cancel()
    else:
        entry.ctx.cancel_event.set()


@pytest.mark.integration
async def test_a_shutdown_interrupted_flow_node_releases_back_to_pending(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The SHUTDOWN disposition, end to end on a real claim: the body observes
    ``CancelOrigin.SHUTDOWN`` and raises, and the door releases the node back
    to the fleet with ``interrupt_count`` bumped, every lease column cleared,
    the retry budget untouched (zero ``failed`` ledger rows, no operator-cancel
    terminal) — and the attempt's progress emitter closed, never left to write
    after the claim is handed back."""
    from taskq.context import CancelOrigin
    from taskq.workflows import _progress

    seam.reset_app_registry_for_tests()
    parked = asyncio.Event()
    observed: list[CancelOrigin] = []
    emitter_closed = asyncio.Event()
    real_aclose = _progress.ProgressEmitter.aclose

    async def _spy_aclose(self: Any) -> None:
        emitter_closed.set()
        await real_aclose(self)

    monkeypatch.setattr(_progress.ProgressEmitter, "aclose", _spy_aclose)

    async def body(ctx: Any) -> dict[str, str]:
        await ctx.progress(25, "working")
        parked.set()
        observed.append(await ctx.wait_cancelled())
        raise asyncio.CancelledError

    try:
        flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_release",
            lambda: build(step(body, key="solo")),
        )
        before = await _row_state(wf_conn, wf_schema, job.id)
        deps = _seam_deps(wf_pool, wf_schema)
        backend = _seam_backend(deps)
        slot, slot_registry = await _acquire_slot(
            wf_pool, wf_schema, "seam-shutdown-slot", job_id=job.id, worker_id=worker_id
        )
        dispatch = asyncio.create_task(
            _run_flow_door(
                deps=deps,
                backend=backend,
                job=job,
                worker_id=worker_id,
                flow_slot=(slot, slot_registry),
            )
        )
        try:
            await asyncio.wait_for(parked.wait(), 20.0)
            entry = await _wait_registered(deps, job.id)
            _signal_shutdown(deps, entry, escalate=False)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(dispatch, 20.0)
        finally:
            dispatch.cancel()

        assert observed == [CancelOrigin.SHUTDOWN], observed
        assert emitter_closed.is_set(), "the attempt's progress emitter was never closed"
        assert deps.active_jobs.get(job.id) is None, "the registry entry leaked"
        await _assert_slot_released(
            slot_registry, wf_pool, "seam-shutdown-slot", worker_id=worker_id
        )

        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] == "pending", after
        assert after["interrupt_count"] == before["interrupt_count"] + 1, after
        assert after["locked_by_worker"] is None and after["lock_expires_at"] is None, after
        assert after["error_class"] is None, "an interruption is not a failure"
        assert after["metadata"].get("flow_id") == str(flow_id), after
        # NO operator-cancel terminal and no failure: the workflow retry
        # ladder's budget is the ledger's 'failed' rows.
        failed_ledger = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND status = 'failed'",
            flow_id,
        )
        assert failed_ledger == 0, failed_ledger
        cancelled_events = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".job_events '
            "WHERE job_id = $1 AND kind = 'state_change' "
            "AND detail->>'to_state' = 'cancelled'",
            job.id,
        )
        assert cancelled_events == 0, "a drain interruption must not record an operator cancel"
        root_status = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
        )
        assert root_status == "running", root_status
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_shutdown_release_waits_for_the_detached_workflow_body(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The release's exit-proof hold must read the StepContext's detached
    body handle, not the distinct worker JobContext's unset handle. A bounded
    hostile finally therefore finishes before mark_interrupted can re-pend.
    """
    seam.reset_app_registry_for_tests()
    body_started = asyncio.Event()
    body_unwound = asyncio.Event()
    events: list[str] = []

    async def body(ctx: Any) -> None:
        try:
            body_started.set()
            await asyncio.Event().wait()
        finally:
            # Model a real, bounded hostile unwind. The event order, not a
            # wall-clock assertion, is the contract under test.
            await asyncio.sleep(0.2)
            events.append("body-unwound")
            body_unwound.set()

    dispatch: asyncio.Task[str] | None = None
    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_body_hold",
            lambda: build(step(body, key="solo", start_to_close=timedelta(seconds=30))),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        backend = _seam_backend(deps)
        real_release = backend.mark_interrupted

        async def _release(*args: Any, **kwargs: Any) -> str:
            events.append("release")
            return await real_release(*args, **kwargs)

        monkeypatch.setattr(backend, "mark_interrupted", _release)
        dispatch = asyncio.create_task(
            _run_flow_door(deps=deps, backend=backend, job=job, worker_id=worker_id)
        )
        await asyncio.wait_for(body_started.wait(), 20.0)
        entry = await _wait_registered(deps, job.id)
        _signal_shutdown(deps, entry, escalate=True)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(dispatch, 20.0)
        await asyncio.wait_for(body_unwound.wait(), 5.0)

        assert events == ["body-unwound", "release"], events
    finally:
        if dispatch is not None and not dispatch.done():
            dispatch.cancel()
        if dispatch is not None:
            await asyncio.gather(dispatch, return_exceptions=True)
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_a_detached_body_cannot_rearm_progress_after_shutdown_close(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deadline-managed body unwinds detached from the runner. Its finally
    can emit after the runner's cancellation close; that late emission must
    not arm another unfenced flush against the released claim."""
    from taskq.workflows import _progress

    seam.reset_app_registry_for_tests()
    body_started = asyncio.Event()
    emitter_closed = asyncio.Event()
    late_emitted = asyncio.Event()
    emitter: Any = None
    real_aclose = _progress.ProgressEmitter.aclose

    async def _spy_aclose(self: Any) -> None:
        nonlocal emitter
        emitter = self
        await real_aclose(self)
        emitter_closed.set()

    monkeypatch.setattr(_progress.ProgressEmitter, "aclose", _spy_aclose)

    async def body(ctx: Any) -> None:
        try:
            await ctx.progress(10, "before-close")
            body_started.set()
            await asyncio.Event().wait()
        finally:
            # The enforcement forwards the cancel and detaches this body.
            # Wait until the runner has closed its emitter, then prove a
            # late finally cannot re-arm the cadence task.
            await emitter_closed.wait()
            await ctx.progress(90, "after-close")
            late_emitted.set()

    dispatch: asyncio.Task[str] | None = None
    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_detached_progress",
            lambda: build(step(body, key="solo", start_to_close=timedelta(seconds=30))),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        dispatch = asyncio.create_task(
            _run_flow_door(deps=deps, backend=_seam_backend(deps), job=job, worker_id=worker_id)
        )
        await asyncio.wait_for(body_started.wait(), 20.0)
        entry = await _wait_registered(deps, job.id)
        _signal_shutdown(deps, entry, escalate=True)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(dispatch, 20.0)
        await asyncio.wait_for(late_emitted.wait(), 5.0)

        assert emitter is not None
        # Settle whatever task the late emission left behind before making
        # the negative durable assertion. The fixed path has only the
        # already-closed cadence task; the broken path arms and runs a new one.
        flush_task = emitter._flush_task
        if flush_task is not None:
            await asyncio.gather(flush_task, return_exceptions=True)
        late_rows = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_node_stream '
            "WHERE node_id = $1 AND payload->>'message' = 'after-close'",
            job.id,
        )
        assert late_rows == 0, "a detached body re-armed progress after its claim was released"
    finally:
        if dispatch is not None and not dispatch.done():
            dispatch.cancel()
        if dispatch is not None:
            await asyncio.gather(dispatch, return_exceptions=True)
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_a_released_flow_node_resumes_from_its_durable_checkpoint(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A checkpoint written AFTER observing SHUTDOWN commits and replays.

    The peer's re-claim re-executes the node but not the completed
    ``ctx.substep`` work: the step ledger's record is the resume checkpoint,
    and the second attempt completes. This is the guide's checkpoint-and-raise
    ordering, not merely a checkpoint written before the signal.
    """
    seam.reset_app_registry_for_tests()
    parked = asyncio.Event()
    runs = {"bodies": 0, "substeps": 0}

    async def _count() -> int:
        runs["substeps"] += 1
        return 41

    async def body(ctx: Any) -> dict[str, int]:
        runs["bodies"] += 1
        if runs["bodies"] == 1:
            parked.set()
            await ctx.wait_cancelled()
            await ctx.substep("once", _count)
            raise asyncio.CancelledError
        value = await ctx.substep("once", _count)
        return {"value": value}

    try:
        flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_resume",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        backend = _seam_backend(deps)
        dispatch = asyncio.create_task(
            _run_flow_door(deps=deps, backend=backend, job=job, worker_id=worker_id)
        )
        try:
            await asyncio.wait_for(parked.wait(), 20.0)
            entry = await _wait_registered(deps, job.id)
            _signal_shutdown(deps, entry, escalate=False)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(dispatch, 20.0)
        finally:
            dispatch.cancel()
        assert runs == {"bodies": 1, "substeps": 1}, runs

        # The reclaim: the released row is claimable immediately (the body's
        # coroutine has unwound, so the release carries no hold).
        reclaimed = await dispatch_batch(
            wf_conn,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
            queues=["default"],
            limit_n=10,
            worker_id=worker_id,
            lock_lease=timedelta(seconds=30),
        )
        rows = [row for row in reclaimed if JobId(row["id"]) == job.id]
        assert len(rows) == 1, f"the released row was not re-claimable: {reclaimed}"
        second = asyncio.create_task(
            _run_flow_door(
                deps=_seam_deps(wf_pool, wf_schema),
                backend=_seam_backend(_seam_deps(wf_pool, wf_schema)),
                job=_claimed_row(rows[0]),
                worker_id=worker_id,
            )
        )
        assert await asyncio.wait_for(second, 20.0) == "succeeded"
        assert runs == {"bodies": 2, "substeps": 1}, (
            f"the completed substep must not re-run on the resume: {runs}"
        )
        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] == "succeeded", after
        assert after["metadata"]["flow_id"] == str(flow_id), after
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_a_released_chain_source_resumes_from_its_durable_cursor(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The chain_source half of the resume contract: the shutdown release
    keeps the committed emit cursor and the logical attempt, and the reclaim's
    re-execution continues from the next page instead of re-emitting the page
    already durable."""
    from taskq.workflows import Chain, Step, chain_source, chain_start

    seam.reset_app_registry_for_tests()
    parked = asyncio.Event()
    pages: list[int] = []

    class _Outcome(enum.Enum):
        OK = "ok"

    async def screen(ctx: Any, item: object) -> _Outcome:
        return _Outcome.OK  # the emitted children never run in this pin

    chain = Chain(
        name="seam_shutdown_cursor_chain",
        start="screen",
        steps={"screen": Step(body=screen, outcomes=_Outcome)},
    )

    async def source(ctx: Any) -> None:
        cursor = await ctx.cursor()
        page = int(cast("int", cursor.get("page", -1))) + 1
        pages.append(page)
        await ctx.emit_batch(
            [chain_start(chain, {"record_id": page}, map_index=page, trace_id=f"r{page}")],
            cursor={"page": page},
        )
        if page == 0:
            parked.set()
            await ctx.wait_cancelled()
            raise asyncio.CancelledError

    try:
        flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_cursor",
            lambda: build(chain_source(chain, source, key="source")),
            # The durable history a once-failed source carries into this attempt.
            seed_metadata={"wf_source_logical_attempt": 2},
        )
        deps = _seam_deps(wf_pool, wf_schema)
        dispatch = asyncio.create_task(
            _run_flow_door(
                deps=deps,
                backend=_seam_backend(deps),
                job=job,
                worker_id=worker_id,
            )
        )
        try:
            await asyncio.wait_for(parked.wait(), 20.0)
            entry = await _wait_registered(deps, job.id)
            _signal_shutdown(deps, entry, escalate=False)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(dispatch, 20.0)
        finally:
            dispatch.cancel()

        released = await _row_state(wf_conn, wf_schema, job.id)
        assert released["status"] == "pending", released
        assert released["metadata"]["wf_source_logical_attempt"] == 2, released
        assert released["metadata"]["emit_cursor"] == {"page": 0}, released

        reclaimed = await dispatch_batch(
            wf_conn,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
            queues=["default"],
            limit_n=10,
            worker_id=worker_id,
            lock_lease=timedelta(seconds=30),
        )
        rows = [row for row in reclaimed if JobId(row["id"]) == job.id]
        assert len(rows) == 1, f"the released source was not re-claimable: {reclaimed}"
        resume_deps = _seam_deps(wf_pool, wf_schema)
        resumed = asyncio.create_task(
            _run_flow_door(
                deps=resume_deps,
                backend=_seam_backend(resume_deps),
                job=_claimed_row(rows[0]),
                worker_id=worker_id,
            )
        )
        assert await asyncio.wait_for(resumed, 20.0) == "succeeded"
        assert pages == [0, 1], f"the resume must continue from the committed cursor: {pages}"
        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] == "succeeded", after
        assert after["metadata"]["wf_source_logical_attempt"] == 2, after
        children = await wf_conn.fetch(
            f'SELECT map_index::int AS map_index FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'screen'",
            flow_id,
        )
        assert sorted(row["map_index"] for row in children) == [0, 1], children
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_a_body_that_ignores_shutdown_commits_normally(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A body that never looks at the flag and returns before escalation
    cancels it commits through its own fenced finalize — the same contract
    vanilla actors keep."""
    from taskq.context import CancelOrigin

    seam.reset_app_registry_for_tests()
    started = asyncio.Event()
    release = asyncio.Event()

    async def body(ctx: Any) -> dict[str, bool]:
        started.set()
        await release.wait()
        return {"cancelled": ctx.cancellation_requested}

    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_ignoring",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        dispatch = asyncio.create_task(
            _run_flow_door(
                deps=deps,
                backend=_seam_backend(deps),
                job=job,
                worker_id=worker_id,
            )
        )
        try:
            await asyncio.wait_for(started.wait(), 20.0)
            entry = await _wait_registered(deps, job.id)
            entry.cancel_origin = CancelOrigin.SHUTDOWN
            entry.ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)
            entry.ctx.cancel_event.set()
            release.set()
            assert await asyncio.wait_for(dispatch, 20.0) == "succeeded"
        finally:
            dispatch.cancel()
        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] == "succeeded", after
        assert after["locked_by_worker"] is None and after["lock_expires_at"] is None, after
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_the_door_releases_an_unstarted_claim_when_shutdown_already_started(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The take-to-register seam: a row claimed before the door was entered
    while the shutdown is already under way never starts its body. The claim
    is handed back budget-free instead of stranding a running row the drain
    ladder cannot reach."""
    seam.reset_app_registry_for_tests()
    ran: list[int] = []

    async def body(ctx: Any) -> None:
        ran.append(1)

    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_unstarted",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        deps.shutdown_started_at = asyncio.get_running_loop().time()
        deps.shutdown_phase = ShutdownPhase.DRAINING
        deps.producer_stop_event.set()
        slot, slot_registry = await _acquire_slot(
            wf_pool, wf_schema, "seam-unstarted-slot", job_id=job.id, worker_id=worker_id
        )
        outcome = await _run_flow_door(
            deps=deps,
            backend=_seam_backend(deps),
            job=job,
            worker_id=worker_id,
            flow_slot=(slot, slot_registry),
        )
        assert outcome == "scheduled", outcome
        assert ran == [], "the body started under a shutdown in progress"
        assert deps.active_jobs.count() == 0, "the unstarted claim was registered"
        await _assert_slot_released(
            slot_registry, wf_pool, "seam-unstarted-slot", worker_id=worker_id
        )
        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] in ("pending", "scheduled"), after
        assert after["locked_by_worker"] is None and after["lock_expires_at"] is None, after
        assert after["error_class"] is None, after
        assert after["cancel_phase"] == 0, after
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_an_operator_cancel_racing_the_shutdown_release_wins(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The shutdown's release write is fenced on ``cancel_phase = 0``. When an
    operator cancel lands on the row first the release no-ops and the node
    terminalises through the workflow-aware cancelled finalize — the operator's
    verdict always wins, never a re-pend and never a stranded ``running`` row."""
    from taskq.workflows.api._runner_exit import cancel_workflow_run

    seam.reset_app_registry_for_tests()
    parked = asyncio.Event()
    release = asyncio.Event()

    async def body(ctx: Any) -> None:
        parked.set()
        await release.wait()

    try:
        flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_operator_wins",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        dispatch = asyncio.create_task(
            _run_flow_door(
                deps=deps,
                backend=_seam_backend(deps),
                job=job,
                worker_id=worker_id,
            )
        )
        try:
            await asyncio.wait_for(parked.wait(), 20.0)
            entry = await _wait_registered(deps, job.id)
            # The operator's request reaches the row while the drain runs, then
            # the orchestration's own delivery cancels the attempt.
            await cancel_workflow_run(
                wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
            )
            _signal_shutdown(deps, entry, escalate=True)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(dispatch, 20.0)
        finally:
            release.set()
            dispatch.cancel()
        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] == "cancelled", after
        assert after["locked_by_worker"] is None and after["lock_expires_at"] is None, after
        assert "wf_emit_reservation" not in after["metadata"], after
        ledger = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND step_key = 'solo'",
            flow_id,
        )
        assert ledger == "cancelled", ledger
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_a_shutdown_cancel_during_registration_releases_the_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation while ``active_jobs.register`` awaits has no registry
    entry for the ordinary cancellation arm to inspect. The door must still
    release the shutdown-interrupted claim rather than leaving it running."""
    seam.reset_app_registry_for_tests()
    registration_started = asyncio.Event()
    finish_registration = asyncio.Event()
    dispatch: asyncio.Task[str] | None = None

    async def body(ctx: Any) -> None:
        raise AssertionError("the body must not run during the registration race")

    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_registration_cancel",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        real_register = deps.active_jobs.register

        async def _blocked_register(*args: Any, **kwargs: Any) -> Any:
            registration_started.set()
            await finish_registration.wait()
            return await real_register(*args, **kwargs)

        monkeypatch.setattr(deps.active_jobs, "register", _blocked_register)
        dispatch = asyncio.create_task(
            _run_flow_door(deps=deps, backend=_seam_backend(deps), job=job, worker_id=worker_id)
        )
        await asyncio.wait_for(registration_started.wait(), 5.0)
        deps.shutdown_started_at = asyncio.get_running_loop().time()
        deps.shutdown_phase = ShutdownPhase.DRAINING
        deps.producer_stop_event.set()
        dispatch.cancel()
        finish_registration.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(dispatch, 20.0)

        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] == "pending", after
        assert after["interrupt_count"] == 1, after
        assert after["locked_by_worker"] is None and after["lock_expires_at"] is None, after
        assert deps.active_jobs.count() == 0
    finally:
        if dispatch is not None and not dispatch.done():
            dispatch.cancel()
        if dispatch is not None:
            await asyncio.gather(dispatch, return_exceptions=True)
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_shutdown_starting_while_registration_waits_cancels_the_child(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The child task is created before registration. If shutdown starts
    while registration is suspended, a successful late registration must not
    let that child run past the drain: the door re-checks the live shutdown
    stamp, cancels the child and releases its claim."""
    seam.reset_app_registry_for_tests()
    body_started = asyncio.Event()
    body_cancelled = asyncio.Event()
    finish_registration = asyncio.Event()

    async def body(ctx: Any) -> None:
        body_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            body_cancelled.set()
            raise

    dispatch: asyncio.Task[str] | None = None
    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_late_registration",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        real_register = deps.active_jobs.register

        async def _blocked_register(*args: Any, **kwargs: Any) -> Any:
            await finish_registration.wait()
            return await real_register(*args, **kwargs)

        monkeypatch.setattr(deps.active_jobs, "register", _blocked_register)
        dispatch = asyncio.create_task(
            _run_flow_door(deps=deps, backend=_seam_backend(deps), job=job, worker_id=worker_id)
        )
        await asyncio.wait_for(body_started.wait(), 5.0)
        deps.shutdown_started_at = asyncio.get_running_loop().time()
        deps.shutdown_phase = ShutdownPhase.DRAINING
        deps.producer_stop_event.set()
        finish_registration.set()

        await asyncio.wait_for(body_cancelled.wait(), 2.0)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(dispatch, 20.0)
        after = await _row_state(wf_conn, wf_schema, job.id)
        assert after["status"] == "pending", after
        assert after["interrupt_count"] == 1, after
        assert deps.active_jobs.count() == 0
    finally:
        if dispatch is not None and not dispatch.done():
            dispatch.cancel()
        if dispatch is not None:
            await asyncio.gather(dispatch, return_exceptions=True)
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_a_second_cancel_cannot_interrupt_registry_and_slot_cleanup(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shutdown forcing can race the consumer loop's own teardown cancel.
    That second cancel must not strand the active-job entry or the acquired
    queue reservation while the door is in its cleanup ``finally``."""
    seam.reset_app_registry_for_tests()
    body_started = asyncio.Event()
    deregister_started = asyncio.Event()
    finish_deregister = asyncio.Event()

    async def body(ctx: Any) -> None:
        body_started.set()
        await asyncio.Event().wait()

    dispatch: asyncio.Task[str] | None = None
    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_double_cancel_cleanup",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(wf_pool, wf_schema)
        real_deregister = deps.active_jobs.deregister

        async def _blocked_deregister(*args: Any) -> Any:
            deregister_started.set()
            await finish_deregister.wait()
            return await real_deregister(*args)

        monkeypatch.setattr(deps.active_jobs, "deregister", _blocked_deregister)
        slot, slot_registry = await _acquire_slot(
            wf_pool, wf_schema, "seam-double-cancel-slot", job_id=job.id, worker_id=worker_id
        )
        dispatch = asyncio.create_task(
            _run_flow_door(
                deps=deps,
                backend=_seam_backend(deps),
                job=job,
                worker_id=worker_id,
                flow_slot=(slot, slot_registry),
            )
        )
        await asyncio.wait_for(body_started.wait(), 5.0)
        entry = await _wait_registered(deps, job.id)
        _signal_shutdown(deps, entry, escalate=True)
        await asyncio.wait_for(deregister_started.wait(), 5.0)

        dispatch.cancel()
        await asyncio.sleep(0)
        finish_deregister.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(dispatch, 20.0)

        assert deps.active_jobs.get(job.id) is None, "the registry entry leaked"
        await _assert_slot_released(
            slot_registry, wf_pool, "seam-double-cancel-slot", worker_id=worker_id
        )
    finally:
        finish_deregister.set()
        if dispatch is not None and not dispatch.done():
            dispatch.cancel()
        if dispatch is not None:
            await asyncio.gather(dispatch, return_exceptions=True)
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_an_operator_cancelled_unstarted_flow_uses_the_workflow_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """An operator cancel winning the take-to-register shutdown race must not
    fall through the vanilla ``mark_cancelled`` writer: the never-started node
    still needs its ledger claim adopted and terminalised by the workflow."""
    from taskq.workflows.api._runner_exit import cancel_workflow_run

    seam.reset_app_registry_for_tests()
    ran: list[int] = []

    async def body(ctx: Any) -> None:
        ran.append(1)

    try:
        flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_shutdown_unstarted_operator",
            lambda: build(step(body, key="solo")),
        )
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
        )
        deps = _seam_deps(wf_pool, wf_schema)
        deps.shutdown_started_at = asyncio.get_running_loop().time()
        deps.shutdown_phase = ShutdownPhase.DRAINING
        deps.producer_stop_event.set()

        outcome = await _run_flow_door(
            deps=deps, backend=_seam_backend(deps), job=job, worker_id=worker_id
        )

        assert outcome == "cancelled", outcome
        assert ran == [], "the cancelled body started under shutdown"
        await _assert_cancelled_workflow_node(wf_conn, wf_schema, job.id, flow_id)
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_an_operator_cancel_before_the_execution_try_still_terminalises(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The execution door's initial pool acquisition is before its
    ``CancelledError`` handler. A forced operator cancel there must still
    produce the workflow terminal; the dispatch door cannot assume the child
    always survives far enough to write it."""
    from taskq.workflows.api._runner_exit import cancel_workflow_run

    seam.reset_app_registry_for_tests()
    ran: list[int] = []

    async def body(ctx: Any) -> None:
        ran.append(1)

    blocked_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    assert blocked_pool is not None
    held = await blocked_pool.acquire()
    acquire_started = asyncio.Event()
    real_acquire = asyncpg.Pool.acquire

    def _observed_acquire(self: asyncpg.Pool, *args: Any, **kwargs: Any) -> Any:
        if self is blocked_pool:
            acquire_started.set()
        return real_acquire(self, *args, **kwargs)

    monkeypatch.setattr(asyncpg.Pool, "acquire", _observed_acquire)
    dispatch: asyncio.Task[str] | None = None
    try:
        flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_operator_before_execution_try",
            lambda: build(step(body, key="solo")),
        )
        deps = _seam_deps(blocked_pool, wf_schema)
        dispatch = asyncio.create_task(
            _run_flow_door(deps=deps, backend=_seam_backend(deps), job=job, worker_id=worker_id)
        )
        entry = await _wait_registered(deps, job.id)
        await asyncio.wait_for(acquire_started.wait(), 5.0)
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
        )
        entry.cancel_origin = CancelOrigin.OPERATOR
        entry.ctx._set_cancel_origin(CancelOrigin.OPERATOR)
        entry.ctx.cancel_event.set()
        entry.task.cancel()
        await blocked_pool.release(held)
        held = None

        assert await asyncio.wait_for(dispatch, 20.0) == "cancelled"

        assert ran == [], "the body ran after its forced pre-execution cancel"
        await _assert_cancelled_workflow_node(wf_conn, wf_schema, job.id, flow_id)
    finally:
        if held is not None:
            await blocked_pool.release(held)
        if dispatch is not None and not dispatch.done():
            dispatch.cancel()
        if dispatch is not None:
            await asyncio.gather(dispatch, return_exceptions=True)
        await blocked_pool.close()
        seam.reset_app_registry_for_tests()
