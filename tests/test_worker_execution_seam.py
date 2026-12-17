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
import copy
import enum
import json
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast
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
from taskq.workflows import (
    Chain,
    Done,
    FlowRunner,
    Promise,
    Refine,
    Route,
    Step,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    step,
)
from taskq.workflows import _worker_execution as seam
from taskq.workflows.chain import DONE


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
    app = WorkflowApp()

    @app.workflow("seam_cached_flow")
    def seam_cached_flow() -> Promise[object]:
        return build(step(_seam_body, key="probe"))

    compiled = app.get("seam_cached_flow")
    # the door already recorded it; the explicit re-record is the idempotent
    # case (one name, one graph).
    seam.record_compiled("seam_cached_flow", compiled)
    try:
        assert seam.get_compiled_workflow("seam_cached_flow") is compiled
    finally:
        seam._compiled.pop("seam_cached_flow", None)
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


async def test_the_runner_cache_preserves_each_calls_settlement_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop's out-of-band cancel inherits its attempt's checkout bound
    and pool topology, never another cached runner's options."""
    seam.reset_app_registry_for_tests()
    observed: list[tuple[float | None, object]] = []

    async def _terminal(*args: object, **kwargs: object) -> str:
        observed.append((cast("float | None", kwargs["acquire_timeout"]), kwargs.get("prefer_sql")))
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
        for bound, pooled in ((0.125, False), (0.25, True), (None, False)):
            runner = seam._runner_for(
                "seam_runner_timeout_flow",
                pool,
                "timeout_probe_schema",
                worker_id,
                acquire_timeout=bound,
                prefer_sql=pooled,
            )
            outcome = await runner._terminalize_cancelled_run(  # pyright: ignore[reportPrivateUsage]  # Why: the loop driver's outbound settlement call is the observable boundary.
                JobId(new_uuid()),
                {"id": new_uuid(), "step_key": "counter"},
                worker_id=worker_id,
                attempt=1,
                claim_epoch=0,
            )
            assert outcome == "cancelled"

        assert observed == [(0.125, False), (0.25, True), (5.0, False)]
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
        compiled = seam.get_compiled_workflow("seam_projection_flow")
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


def _seam_deps(
    pool: asyncpg.Pool, schema: str, *, settings: WorkerSettings | None = None
) -> WorkerDeps:
    return WorkerDeps(
        settings=settings or _seam_settings(schema),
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
    claim_lease: timedelta = timedelta(seconds=30),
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
        lock_lease=claim_lease,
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


# ── the per-step hot path: the claim read's folds + the pool hand-off ────


class _StatementRecordingPool:
    """A recording proxy over a REAL pool (count, never answer).

    Every acquire delegates to the real pool and every statement the door's
    connections run is captured (the real connection runs it); the asserts
    read the captured statement shapes. The proxy is what a caller hands the
    execution door as its pool, so the counts are the door's own round
    trips."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[str] = []
        #: The checkout bound every acquisition asked for (``None`` = unbounded).
        self.timeouts: list[float | None] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        recorder = self
        self.timeouts.append(cast("float | None", kwargs.get("timeout")))
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]  # Why: asyncpg.Pool.acquire's kwargs forwarded verbatim.

            class _RecordingConn:
                async def fetchrow(self, sql: str, *args: object) -> Any:
                    recorder.statements.append(sql)
                    return await conn.fetchrow(sql, *args)

                async def fetch(self, sql: str, *args: object) -> Any:
                    recorder.statements.append(sql)
                    return await conn.fetch(sql, *args)

                async def fetchval(self, sql: str, *args: object) -> Any:
                    recorder.statements.append(sql)
                    return await conn.fetchval(sql, *args)

                async def execute(self, sql: str, *args: object) -> Any:
                    recorder.statements.append(sql)
                    return await conn.execute(sql, *args)

                def __getattr__(self, name: str) -> object:
                    return getattr(conn, name)

            yield _RecordingConn()

    def count(self, predicate: Callable[[str], bool]) -> int:
        return sum(1 for sql in self.statements if predicate(sql))


#: The statement shapes the per-step hot path is counted by.
def _is_root_payload_read(sql: str) -> bool:
    return "SELECT payload FROM" in sql


def _is_parent_results_read(sql: str) -> bool:
    return "FROM" in sql and ".wf_edge" in sql and "SELECT p.id" in sql


def _is_standalone_stamp(sql: str) -> bool:
    return sql.lstrip().startswith("UPDATE") and "SET code_version" in sql


async def _claimed_flow_node(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    flow_id: JobId,
    worker_id: UUID,
) -> tuple[str, JobRow]:
    """Claim the run's next dispatchable node through the production
    dispatch statement, answering its step key beside the claimed read
    model."""
    dispatched = await dispatch_batch(
        wf_conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
        queues=["default"],
        # One row at a time: the pins drive the claim sequence step by step.
        limit_n=1,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=30),
    )
    claimed = [row for row in dispatched if _flow_of(row) == str(flow_id)]
    assert len(claimed) == 1, f"expected one claimable node, got {dispatched}"
    return str(claimed[0]["step_key"]), _claimed_row(claimed[0])


async def _compile_and_create(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    pool: asyncpg.Pool,
    name: str,
    topology: Any,
    *,
    input_: object = None,
) -> tuple[JobId, UUID]:
    """Compile *name* from *topology*, project the cohorts, create the run,
    and register the worker the fleet claims it for."""
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[object]:
        return topology()

    await _project_cohorts_into(wf_conn, wf_schema)
    worker_id = new_uuid()
    await _capable_worker_row(wf_conn, wf_schema, worker_id)
    runner = FlowRunner(app.get(name), pool, wf_schema)
    flow_id = (await runner.create_flow(input=input_)).flow_id
    return flow_id, worker_id


async def _run_claim(
    *,
    pool: Any,
    wf_schema: str,
    worker_id: UUID,
    job: JobRow,
) -> Any:
    return await seam.execute_flow_job(
        pool=pool,
        schema=wf_schema,
        worker_id=JobId(worker_id),
        job=job,
    )


# ── the run input rides the claim read ──────────────────────────────────

_INPUT_SEEN: list[object] = []


async def _input_reading_body(ctx: Any) -> str:
    """The body that READS ``ctx.input`` (the value must arrive from the
    door's own claim read)."""
    _INPUT_SEEN.append(ctx.input)
    return "read"


async def _input_ignoring_body(ctx: Any) -> str:
    """The body that never touches ``ctx.input`` (it must cost nothing)."""
    return "ignored"


_LOOP_INPUT_SEEN: list[object] = []


async def _loop_input_reading_body(ctx: Any, _carry: object) -> Done[object]:
    _LOOP_INPUT_SEEN.append(ctx.input)
    return Done(ctx.input)


_LOOP_INPUT_SNAPSHOTS: list[object] = []


async def _loop_input_mutating_body(ctx: Any, _carry: object) -> Done[object] | Refine[object]:
    _LOOP_INPUT_SNAPSHOTS.append(copy.deepcopy(ctx.input))
    ctx.input["mutations"].append(len(_LOOP_INPUT_SNAPSHOTS) - 1)
    if len(_LOOP_INPUT_SNAPSHOTS) == 1:
        return Refine(None)
    return Done(None)


@pytest.mark.integration
@pytest.mark.parametrize(
    ("body", "reads_input", "input_"),
    [
        (_input_reading_body, True, {"doc_id": "folded"}),
        (_input_reading_body, True, None),
        (_input_ignoring_body, False, {"doc_id": "folded"}),
    ],
    ids=["read-mapping", "read-none", "ignore-mapping"],
)
async def test_a_fleet_step_reads_its_run_input_without_a_second_round_trip(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    body: Any,
    reads_input: bool,
    input_: object,
) -> None:
    """The root payload is folded into the door's claim read: a root step's
    ``ctx.input`` is the exact declared value, read or ignored, with zero
    ``FLOW_PAYLOAD`` round trips, zero ``wf_edge`` reads (the compiled node
    declares no parents) and zero standalone ``code_version`` checkouts (the
    stamp rides the ledger claim)."""
    seam.reset_app_registry_for_tests()
    _INPUT_SEEN.clear()
    name = f"seam_input_fold_{body.__name__.lstrip('_')}"
    try:
        flow_id, worker_id = await _compile_and_create(
            wf_conn,
            wf_schema,
            wf_pool,
            name,
            lambda: build(step(body, key="solo")),
            input_=input_,
        )
        step_key, job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
        recorder = _StatementRecordingPool(wf_pool)
        execution = await _run_claim(
            pool=recorder, wf_schema=wf_schema, worker_id=worker_id, job=job
        )
        assert execution.outcome == "succeeded", execution
        assert execution.step_key == step_key == "solo"

        if reads_input:
            assert [input_] == _INPUT_SEEN, (
                f"ctx.input did not carry the run's declared input: {_INPUT_SEEN}"
            )
        else:
            assert _INPUT_SEEN == [], "the ignoring body never touched ctx.input"
        assert recorder.count(_is_root_payload_read) == 0, (
            "the step re-read the root payload instead of using the claim's fold"
        )
        assert recorder.count(_is_parent_results_read) == 0, (
            "a compiled root node with no parents still asked wf_edge"
        )
        assert recorder.count(_is_standalone_stamp) == 0, (
            "the code_version stamp still pays its own statement/checkout"
        )
        folded_claims = [
            sql
            for sql in recorder.statements
            if "INSERT INTO" in sql and ".wf_step_ledger" in sql and "SET code_version" in sql
        ]
        assert folded_claims, (
            "the recording pool captured no claim that writes code_version — "
            f"the zero-count asserts above would be vacuous: {recorder.statements}"
        )
        # …and the stamp did land, in the ledger claim's own statement.
        stamped = await wf_conn.fetchval(
            f'SELECT code_version FROM "{wf_schema}".jobs WHERE id = $1', job.id
        )
        compiled = seam.get_compiled_workflow(name)
        expected = FlowRunner(compiled, wf_pool, wf_schema)._body_code_version(  # pyright: ignore[reportPrivateUsage]  # Why: the stamp's canonical computation — the row's record is compared to the hash the claim writes for the body that ran.
            "solo", compiled.nodes["solo"], body
        )
        assert stamped == expected, (stamped, expected)
    finally:
        seam.reset_app_registry_for_tests()
        _INPUT_SEEN.clear()


@pytest.mark.integration
async def test_a_fleet_loop_uses_the_folded_run_input(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A loop iteration receives the claim read's exact input without
    re-reading the root payload on the fleet path."""
    from taskq.workflows import loop

    seam.reset_app_registry_for_tests()
    _LOOP_INPUT_SEEN.clear()
    try:
        flow_id, worker_id = await _compile_and_create(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_loop_input_fold",
            lambda: build(loop("counter", _loop_input_reading_body, max_iterations=1)),
            input_={"doc_id": "loop-folded"},
        )
        step_key, job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
        recorder = _StatementRecordingPool(wf_pool)

        execution = await _run_claim(
            pool=recorder, wf_schema=wf_schema, worker_id=worker_id, job=job
        )

        assert execution.outcome == "loop", execution
        assert step_key == "counter"
        assert _LOOP_INPUT_SEEN == [{"doc_id": "loop-folded"}]
        assert recorder.count(_is_root_payload_read) == 0, (
            "the loop iteration re-read the root payload instead of using the claim's fold"
        )
    finally:
        seam.reset_app_registry_for_tests()
        _LOOP_INPUT_SEEN.clear()


@pytest.mark.integration
async def test_each_fleet_loop_iteration_gets_an_unmutated_run_input(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Folding must preserve the old read's fresh-value boundary: one
    iteration's in-place mutation cannot leak into the next iteration."""
    from taskq.workflows import loop

    seam.reset_app_registry_for_tests()
    _LOOP_INPUT_SNAPSHOTS.clear()
    try:
        flow_id, worker_id = await _compile_and_create(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_loop_input_mutation_isolation",
            lambda: build(loop("counter", _loop_input_mutating_body, max_iterations=2)),
            input_={"mutations": []},
        )
        _step_key, job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
        recorder = _StatementRecordingPool(wf_pool)

        execution = await _run_claim(
            pool=recorder, wf_schema=wf_schema, worker_id=worker_id, job=job
        )

        assert execution.outcome == "loop", execution
        assert _LOOP_INPUT_SNAPSHOTS == [{"mutations": []}, {"mutations": []}]
        assert recorder.count(_is_root_payload_read) == 0
    finally:
        seam.reset_app_registry_for_tests()
        _LOOP_INPUT_SNAPSHOTS.clear()


# ── parents: child nodes read, zero-parent body nodes skip ──────────────

_CHILD_SEEN: list[object] = []


async def _parent_value_body(ctx: Any) -> str:
    return "parent-value"


async def _parent_reading_body(ctx: Any, upstream: str) -> str:
    """A one-parent body: its argument comes from the ``wf_edge`` read."""
    _CHILD_SEEN.append(upstream)
    return f"child:{upstream}"


@pytest.mark.integration
async def test_a_child_fleet_step_still_reads_its_parent_results(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The zero-parent skip is narrowed to compiled body nodes WITHOUT
    parents: a child step reads ``wf_edge`` exactly once and receives the
    parent's exact decoded result (while still paying no root-payload
    round trip)."""
    seam.reset_app_registry_for_tests()
    _CHILD_SEEN.clear()
    try:

        def _topology() -> Promise[object]:
            upstream = step(_parent_value_body, key="upstream")
            return build(step(_parent_reading_body, upstream, key="child"))

        flow_id, worker_id = await _compile_and_create(
            wf_conn, wf_schema, wf_pool, "seam_parent_read_flow", _topology
        )
        _key, root_job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
        assert (
            await _run_claim(pool=wf_pool, wf_schema=wf_schema, worker_id=worker_id, job=root_job)
        ).outcome == "succeeded"

        child_key, child_job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
        assert child_key == "child"
        recorder = _StatementRecordingPool(wf_pool)
        execution = await _run_claim(
            pool=recorder, wf_schema=wf_schema, worker_id=worker_id, job=child_job
        )
        assert execution.outcome == "succeeded", execution
        assert _CHILD_SEEN == ["parent-value"], (
            f"the child received the wrong parent result: {_CHILD_SEEN}"
        )
        assert recorder.count(_is_parent_results_read) == 1, recorder.statements
        assert recorder.count(_is_root_payload_read) == 0
        assert recorder.count(_is_standalone_stamp) == 0
    finally:
        seam.reset_app_registry_for_tests()
        _CHILD_SEEN.clear()


_GATHER_SEEN: list[object] = []


async def _gather_left_body(ctx: Any) -> str:
    return "left"


async def _gather_right_body(ctx: Any) -> str:
    return "right"


async def _gather_reading_body(ctx: Any, joined: list[str]) -> str:
    _GATHER_SEEN.append(joined)
    return "after"


@pytest.mark.integration
async def test_a_gather_still_receives_its_exact_parent_results(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Bodyless joins keep their ``wf_edge`` read, and the gather's
    identity packer hands its consumer the exact ordered parent results."""
    from taskq.workflows import gather

    seam.reset_app_registry_for_tests()
    _GATHER_SEEN.clear()
    try:

        def _topology() -> Promise[object]:
            left = step(_gather_left_body, key="left")
            right = step(_gather_right_body, key="right")
            return build(step(_gather_reading_body, gather([left, right]), key="after"))

        flow_id, worker_id = await _compile_and_create(
            wf_conn, wf_schema, wf_pool, "seam_gather_read_flow", _topology
        )
        gather_key: str | None = None
        for _ in range(4):
            step_key, job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
            recorder = _StatementRecordingPool(wf_pool)
            execution = await _run_claim(
                pool=recorder, wf_schema=wf_schema, worker_id=worker_id, job=job
            )
            assert execution.outcome == "succeeded", (step_key, execution)
            if step_key.startswith("gather"):
                gather_key = step_key
                assert recorder.count(_is_parent_results_read) == 1, (
                    "the gather stopped reading its parents: " + step_key
                )
        assert gather_key is not None, "the gather node never ran"
        assert _GATHER_SEEN == [["left", "right"]], (
            f"the gather's consumer received {_GATHER_SEEN}, not the ordered parents"
        )
    finally:
        seam.reset_app_registry_for_tests()
        _GATHER_SEEN.clear()


# ── the per-attempt code-version stamp rides the claim ─────────────────


async def _restamp_body_v1(ctx: Any) -> str:
    """The first deploy's body: it fails, so the ladder re-pends the row and
    the redeploy can swap the body under the same step key."""
    raise RuntimeError("the first deploy's body fails")


async def _restamp_body_v2(ctx: Any) -> str:
    return "restamped"


def _install_registry_bodies(name: str, bodies: dict[str, Any]) -> None:
    """The redeploy seam (the versioning pins' own simulation): production
    installs the new code in a NEW PROCESS whose registry carries it; the
    test replaces the same map under the same workflow name."""
    from taskq.workflows.definitions import WorkflowDef, get_registry

    get_registry()._workflows[name] = WorkflowDef(name=name, bodies=bodies)  # pyright: ignore[reportPrivateUsage]  # Why: the redeploy simulation is the registry map's replacement — the new process's registry holds only the new code; the test reproduces exactly that.


@pytest.mark.integration
async def test_a_reclaimed_fleet_attempt_restamps_the_redeployed_bodys_code_version(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Through the fleet door, attempt 1's claim records the ORIGINAL
    body's canonical hash; the row is re-pended and the registry carries a
    NEW body; attempt 2's claim rewrites ``jobs.code_version`` to the new
    hash — the folded stamp never goes stale across a redeploy."""
    from taskq.backend._sweeps import sweep_scheduled_to_pending

    seam.reset_app_registry_for_tests()
    name = "seam_restamp_flow"
    try:
        flow_id, worker_id = await _compile_and_create(
            wf_conn, wf_schema, wf_pool, name, lambda: build(step(_restamp_body_v1, key="solo"))
        )
        _key, first_job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
        first = await _run_claim(
            pool=wf_pool, wf_schema=wf_schema, worker_id=worker_id, job=first_job
        )
        assert first.outcome == "laddered", first
        compiled = seam.get_compiled_workflow(name)
        expected_v1 = FlowRunner(compiled, wf_pool, wf_schema)._body_code_version(  # pyright: ignore[reportPrivateUsage]  # Why: the stamp's canonical computation — the row's record names the body that ran.
            "solo", compiled.nodes["solo"], _restamp_body_v1
        )
        stamped_v1 = await wf_conn.fetchval(
            f'SELECT code_version FROM "{wf_schema}".jobs WHERE id = $1', first_job.id
        )
        assert stamped_v1 == expected_v1, (stamped_v1, expected_v1)

        # the redeploy: the registry now carries the new body for the same
        # step key, and the retry ladder's row is due.
        _install_registry_bodies(name, {"solo": _restamp_body_v2})
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET scheduled_at = now() WHERE id = $1', first_job.id
        )
        assert await sweep_scheduled_to_pending(wf_conn, schema=wf_schema) == 1

        second_key, second_job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
        assert second_key == "solo" and second_job.attempt == 2, second_job
        second = await _run_claim(
            pool=wf_pool, wf_schema=wf_schema, worker_id=worker_id, job=second_job
        )
        assert second.outcome == "succeeded", second
        expected_v2 = FlowRunner(compiled, wf_pool, wf_schema)._body_code_version(  # pyright: ignore[reportPrivateUsage]  # Why: same canonical computation, the redeployed body.
            "solo", compiled.nodes["solo"], _restamp_body_v2
        )
        stamped_v2 = await wf_conn.fetchval(
            f'SELECT code_version FROM "{wf_schema}".jobs WHERE id = $1', second_job.id
        )
        assert stamped_v2 == expected_v2, (stamped_v2, expected_v2)
        assert stamped_v2 != stamped_v1, (
            "the second attempt left the first deploy's hash on the row"
        )
    finally:
        seam.reset_app_registry_for_tests()


@pytest.mark.integration
async def test_a_pooled_fleet_cancellation_uses_the_worker_pool_sql_render(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The execution door's cancelled-claim settlement keeps the worker
    pool's transaction-pooler SQL render and still lands the real terminal."""
    from taskq.workflows import engine as workflow_engine
    from taskq.workflows.api._ctx_cancel import CancelState
    from taskq.workflows.api._runner_exit import cancel_workflow_run

    seam.reset_app_registry_for_tests()
    started = asyncio.Event()
    observed: list[object] = []
    rendered: list[bool] = []
    real_terminal = seam.terminalize_operator_cancelled_claim
    real_render = workflow_engine.render_workflow_sql

    def _render(schema: str, *, prefer_sql: bool = False) -> Any:
        rendered.append(prefer_sql)
        return real_render(schema, prefer_sql=prefer_sql)

    async def _terminal(*args: Any, **kwargs: Any) -> Any:
        observed.append(kwargs.get("prefer_sql"))
        return await real_terminal(*args, **kwargs)

    async def body(ctx: Any) -> None:
        started.set()
        await ctx.wait_cancelled()
        raise asyncio.CancelledError

    monkeypatch.setattr(seam, "terminalize_operator_cancelled_claim", _terminal)
    execution: asyncio.Task[seam.FlowExecution] | None = None
    try:
        flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_pooled_cancel_render",
            lambda: build(step(body, key="solo")),
        )
        cancel = CancelState()
        execution = asyncio.create_task(
            seam.execute_flow_job(
                pool=wf_pool,
                schema=wf_schema,
                worker_id=JobId(worker_id),
                job=job,
                cancel_state=cancel,
                prefer_sql=True,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=10.0)
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
        )
        monkeypatch.setattr(workflow_engine, "render_workflow_sql", _render)
        cancel.request_cancel(CancelOrigin.OPERATOR, reason="operator stop", principal="ops")

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(execution, timeout=20.0)

        assert observed == [True], (
            "the worker-pool cancellation did not inherit the execution door's SQL topology"
        )
        assert rendered and all(rendered), (
            f"the cancellation built a direct-pool SQL bundle on a pooled runner: {rendered}"
        )
        assert (
            await wf_conn.fetchval(
                f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', job.id
            )
            == "cancelled"
        )
    finally:
        if execution is not None and not execution.done():
            execution.cancel()
        if execution is not None:
            await asyncio.gather(execution, return_exceptions=True)
        seam.reset_app_registry_for_tests()


# ── the pool hand-off: the worker pool + its topology's render flag ─────


@pytest.mark.parametrize(("pooled", "expected_prefer_sql"), [(True, True), (False, False)])
async def test_the_flow_door_hands_the_seam_the_worker_pool_and_its_render_flag(
    pooled: bool,
    expected_prefer_sql: bool,
) -> None:
    """The door's hand-off contract: a claimed workflow step executes on the
    concurrency-sized ``worker_pool`` (never the 4-connection dispatcher
    pool), and ``prefer_sql`` follows the WORKER pool's topology, so a
    pooler-facing worker gets transaction-mode-safe SQL renders."""
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from taskq.worker import run as worker_run
    from taskq.worker.cancel import ActiveJobRegistry
    from taskq.worker.deps import ReloadGate

    worker_pool, dispatcher_pool = object(), object()
    handed: dict[str, object] = {}
    flow_id = str(new_uuid())

    async def _door(**kwargs: Any) -> seam.FlowExecution:
        handed["pool"] = kwargs["pool"]
        handed["prefer_sql"] = kwargs["prefer_sql"]
        handed["lock_lease"] = kwargs["lock_lease"]
        handed["acquire_timeout"] = kwargs["acquire_timeout"]
        return seam.FlowExecution(
            outcome="succeeded", step_key="solo", workflow_name="w", flow_id=flow_id
        )

    job = JobRow(
        id=JobId(new_uuid()),
        actor="wf",
        queue="default",
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime.now(tz=UTC),
        scheduled_at=datetime.now(tz=UTC),
        metadata={"flow_id": flow_id},
    )
    deps = SimpleNamespace(
        active_jobs=ActiveJobRegistry(),
        worker_pool=worker_pool,
        dispatcher_pool=dispatcher_pool,
        reload_gate=ReloadGate(),
        settings=SimpleNamespace(
            schema_name="wf_schema",
            default_start_to_close=None,
            dispatcher_command_timeout=5.0,
            pg_is_pooled=pooled,
            # The flow door threads the worker's claim lease into the runner.
            # Deliberately non-default (``DEFAULT_CLAIM_LEASE`` is 60s), so a
            # silent fallback to the default cannot pass the hand-off below.
            lock_lease=90.0,
        ),
        producer_stop_event=asyncio.Event(),
        shutdown_phase=ShutdownPhase.NONE,
    )
    outcome = await worker_run._dispatch_flow_job(  # pyright: ignore[reportPrivateUsage]  # Why: the dispatch intercept is the producer under test.
        deps=deps,  # type: ignore[arg-type]
        backend=SimpleNamespace(),  # type: ignore[arg-type]  # Why: the success path reaches no release write.
        job=job,
        worker_id=new_uuid(),
        enqueuer=SimpleNamespace(),  # type: ignore[arg-type]
        flow_seam=SimpleNamespace(execute_flow_job=_door),  # type: ignore[arg-type]
    )

    assert outcome == "succeeded"
    assert handed["pool"] is worker_pool, (
        "the door handed the execution seam a pool other than the worker pool"
    )
    assert handed["prefer_sql"] is expected_prefer_sql, handed
    assert handed["lock_lease"] == timedelta(seconds=90), handed
    assert handed["acquire_timeout"] == 5.0, (
        "the door did not hand the execution seam the operator's command timeout"
    )


@pytest.mark.integration
async def test_the_dispatched_attempt_carries_the_operators_command_timeout(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The operator's ``dispatcher_command_timeout`` reaches the attempt's own
    machinery: every pool checkout the dispatched attempt makes (the door's
    reads, the step's substep claim and terminal) waits no longer than the
    operator configured. Deliberately not the shipped 5s default, so a fallback
    to the constant fails here."""
    ran = {"body": False}
    recording = _StatementRecordingPool(wf_pool)

    async def returns_one() -> int:
        return 1

    async def body(ctx: Any) -> str:
        ran["body"] = True
        await ctx.substep("wired.inner", returns_one)
        return "done"

    seam.reset_app_registry_for_tests()
    try:
        _flow_id, job, worker_id = await _claim_one_flow_node(
            wf_conn,
            wf_schema,
            wf_pool,
            "seam_command_timeout",
            lambda: build(step(body, key="solo")),
        )
        settings = WorkerSettings.load_from_dict(
            {
                "PG_DSN": "postgres://u:p@localhost:5432/db",
                "schema_name": wf_schema,
                "LOCK_LEASE": 60,
                "HEARTBEAT_INTERVAL": 10,
                "dispatcher_command_timeout": 2.75,
            }
        )
        deps = _seam_deps(cast("asyncpg.Pool", recording), wf_schema, settings=settings)
        outcome = await _run_flow_door(
            deps=deps, backend=_seam_backend(deps), job=job, worker_id=worker_id
        )
        assert outcome == "succeeded", outcome
        assert ran["body"], "the dispatched attempt never ran the step body"
        assert recording.timeouts, "the dispatched attempt made no pool checkout"
        assert set(recording.timeouts) == {2.75}, (
            "an attempt checkout left the operator's command timeout: "
            f"{sorted({str(value) for value in recording.timeouts})}"
        )
    finally:
        seam.reset_app_registry_for_tests()


# ── the starvation face: more concurrent steps than dispatcher connections ──


_STARVED_STARTED: list[int] = []
_STARVED_RELEASE = asyncio.Event()


async def _barrier_body(ctx: Any) -> str:
    """A step that holds one of its pool's connections until SCOPE-many
    siblings have started: the fleet proves its workflow steps do not
    serialize on a pool smaller than the slot count."""
    async with ctx._pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: the step's own pool is exactly the resource the door admits it on.
        assert await conn.fetchval("SELECT 1") == 1
        _STARVED_STARTED.append(1)
        await _STARVED_RELEASE.wait()
    return "released"


@pytest.mark.integration
async def test_concurrent_fleet_steps_do_not_starve_on_the_dispatcher_pool(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``max_concurrency`` above the dispatcher pool's size: five concurrent
    workflow steps on one worker all reach their bodies while their bodies
    wait for each other. On the 4-connection dispatcher pool the fifth could
    never start — the door now admits each step on the worker pool."""
    from taskq.testing.assertions import wait_for_condition

    seam.reset_app_registry_for_tests()
    _STARVED_STARTED.clear()
    _STARVED_RELEASE.clear()
    attempts: list[asyncio.Task[str]] = []
    starved_dispatcher = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=4)
    assert starved_dispatcher is not None
    try:
        app = WorkflowApp()

        @app.workflow("seam_starved_flow")
        def _flow() -> Promise[object]:
            return build(step(_barrier_body, key="solo"))

        await _project_cohorts_into(wf_conn, wf_schema)
        worker_id = new_uuid()
        await _capable_worker_row(wf_conn, wf_schema, worker_id)
        runner = FlowRunner(app.get("seam_starved_flow"), wf_pool, wf_schema)
        flow_ids = [(await runner.create_flow()).flow_id for _ in range(5)]

        deps = WorkerDeps(
            settings=_seam_settings(wf_schema),
            dispatcher_pool=starved_dispatcher,
            heartbeat_pool=starved_dispatcher,
            worker_pool=wf_pool,
            notify_conn=None,
            leader_conn=None,
            workflow_execution_capable=True,
        )
        backend = _seam_backend(deps)
        jobs: list[JobRow] = []
        for flow_id in flow_ids:
            _key, job = await _claimed_flow_node(wf_conn, wf_schema, flow_id, worker_id)
            jobs.append(job)
        attempts = [
            asyncio.create_task(
                _run_flow_door(deps=deps, backend=backend, job=job, worker_id=worker_id)
            )
            for job in jobs
        ]
        try:
            await wait_for_condition(
                lambda: len(_STARVED_STARTED) >= len(jobs),
                description=(
                    f"{len(jobs)} concurrent workflow steps reached their bodies "
                    "despite a 4-connection dispatcher pool"
                ),
                timeout=10.0,
            )
        finally:
            _STARVED_RELEASE.set()
        outcomes = await asyncio.wait_for(asyncio.gather(*attempts), timeout=60.0)
        assert outcomes == ["succeeded"] * len(jobs), outcomes
    finally:
        _STARVED_RELEASE.set()
        for attempt in attempts:
            if not attempt.done():
                attempt.cancel()
        await asyncio.gather(*attempts, return_exceptions=True)
        _STARVED_STARTED.clear()
        await starved_dispatcher.close()
        seam.reset_app_registry_for_tests()


# ── the worker-door claim lease (the whole wiring chain, end to end) ──────
#
# ``worker/run.py`` reads ``settings.lock_lease`` and hands it to
# ``execute_flow_job``, which hands it to the runner, which hands it to
# ``build_step_context``, which hands it to ``emit_batch(claim_lease=...)``,
# where the caller-owned checkpoint re-stamps ``lock_expires_at``. The claim
# this suite stages is deliberately ONE second: the ~90 s lease the body
# observes after its page commits can only come from the door's lease. The
# same flow driven through the same door with no lease is the discriminating
# control — the emit refuses, so a dropped link turns the positive test red.

_LEASE_DOOR_WORKER = timedelta(seconds=90)
_LEASE_DOOR_STAGED = timedelta(seconds=1)


class _LeaseDoorOk(enum.Enum):
    OK = "ok"


async def _lease_door_leaf(ctx: Any, item: object) -> _LeaseDoorOk:
    del ctx, item
    return _LeaseDoorOk.OK


def _lease_door_chain() -> Chain:
    leaf = Step(
        body=_lease_door_leaf,
        outcomes=_LeaseDoorOk,
        route=Route({_LeaseDoorOk.OK: DONE}),
    )
    return Chain(name=f"lease-door-{new_uuid().hex}", start="leaf", steps={"leaf": leaf})


def _lease_door_source(
    pool: asyncpg.Pool, schema: str, observed: dict[str, Any]
) -> Callable[[Any], Awaitable[None]]:
    """Build a chain source that pages through a caller-owned transaction."""

    async def source(ctx: Any) -> None:
        async with pool.acquire() as conn, conn.transaction():
            await conn.execute(
                f'INSERT INTO "{schema}".queues (name) VALUES ($1)', f"a-{ctx.flow_id}"
            )
            child = chain_start(
                _lease_door_chain(), {"item": 0}, map_index=0, trace_id=f"t-{ctx.flow_id}-0"
            )
            await ctx.emit_batch([child], cursor={"page": 0}, conn=conn)
            observed["lease_s"] = await conn.fetchval(
                "SELECT EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) "
                f'FROM "{schema}".jobs WHERE id = $1',
                ctx.job_id,
            )
            observed["held"] = bool(
                await conn.fetchval(
                    f"SELECT metadata ? 'wf_caller_emit_hold' FROM \"{schema}\".jobs WHERE id = $1",
                    ctx.job_id,
                )
            )

    return source


async def _run_lease_door(
    wf_conn: asyncpg.Connection, pool: asyncpg.Pool, schema: str, *, lease: timedelta | None
) -> tuple[JobId, JobId, seam.FlowExecution, dict[str, Any]]:
    """Claim a real source row through dispatch, then execute the worker door."""
    observed: dict[str, Any] = {}
    name = f"lease_door_{new_uuid().hex}"
    source = _lease_door_source(pool, schema, observed)

    def _build() -> Any:
        return build(chain_source(_lease_door_chain(), source, key="src"))

    flow_id, job, worker_id = await _claim_one_flow_node(
        wf_conn, schema, pool, name, _build, claim_lease=_LEASE_DOOR_STAGED
    )
    execution = await seam.execute_flow_job(
        pool=pool,
        schema=schema,
        worker_id=JobId(worker_id),
        job=job,
        lock_lease=lease,
    )
    return flow_id, job.id, execution, observed


@pytest.mark.parametrize("lease", [_LEASE_DOOR_WORKER, None], ids=["leased", "unleased"])
async def test_the_fleet_door_threads_its_lease_or_refuses_the_caller_owned_page(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    lease: timedelta | None,
) -> None:
    """The door's lease commits and re-stamps the page; no lease rolls it back."""
    flow_id, source_id, execution, observed = await _run_lease_door(
        wf_conn, wf_pool, wf_schema, lease=lease
    )
    expected_rows = 1
    if lease is None:
        row = await wf_conn.fetchrow(
            f'SELECT status::text AS status, attempt, error_class FROM "{wf_schema}".jobs '
            "WHERE id = $1",
            source_id,
        )
        assert row is not None
        assert (row["status"], row["attempt"], row["error_class"]) == (
            "failed",
            1,
            "EmitTransactionError",
        ), row
        expected_rows = 0
    else:
        assert execution.outcome == "succeeded", execution
        assert observed["held"] is True, "the caller-owned checkpoint did not mark its hold"
        assert (
            lease.total_seconds() - 5.0 < float(observed["lease_s"]) <= lease.total_seconds() + 5.0
        ), (
            f"the caller-owned checkpoint re-stamped {observed['lease_s']}s of lease; the "
            f"door's {lease.total_seconds()}s lease never reached the emit "
            f"(the staged claim was only {_LEASE_DOOR_STAGED.total_seconds()}s)"
        )

    children = int(
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
    )
    assert children == expected_rows, "the caller-owned page's child writes were not atomic"
    staged = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".queues WHERE name = $1', f"a-{flow_id}"
    )
    assert staged == expected_rows, "the caller's application write did not follow the page"
