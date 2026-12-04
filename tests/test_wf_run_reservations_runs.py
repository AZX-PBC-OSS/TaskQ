"""The ``run_reservations`` runtime contract, on real PostgreSQL.

Three faces of one claim:

* ``create_flow`` resolves the run's declared buckets once from the run's input
  and stamps them canonically on the root, with the worker capability floor that
  makes a pre-upgrade fleet refuse the run instead of silently ignoring its
  exclusion.
* A ``spawn_flow`` whose child could acquire a bucket a LIVE ancestor holds is
  refused before any child row exists — deterministically, so the retry ladder
  never burns on a structural self-deadlock.
* A child spawned under a live guarded ancestor inherits the capability floor
  without copying the ancestor's bucket list; an already-terminal ancestor never
  blocks a later grandchild spawn, while the depth bound still counts it.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any, cast

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId
from taskq.ratelimit.refs import KeyedReservationRef
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.worker.run import register_worker
from taskq.workflows import (
    Chain,
    ExecutionPolicy,
    ExhaustionEvent,
    FiniteReservationCohort,
    FlowRunner,
    Promise,
    RetrySpec,
    RouteArm,
    RunReservationAncestorConflictError,
    RunTerminalEvent,
    SpawnDepthExceededError,
    Step,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    chain_source,
    route,
    step,
)
from taskq.workflows._capability import (
    RUN_RESERVATIONS_SCHEMA,
    RUN_TERMINAL_HOOK_SCHEMA,
    WF_RUN_RESERVATION_LINEAGE_KEY,
    WorkflowWorkerCapabilityError,
)

pytestmark = pytest.mark.integration


class _RunIn(BaseModel):
    tenant: str


class _LeafOut(BaseModel):
    ok: bool = True


class _Outcome(BaseModel):
    ok: bool = True


def _suffix() -> str:
    return new_uuid().hex[:12]


def _tenant_ref(ref_base: str) -> KeyedReservationRef:
    return KeyedReservationRef.typed(
        _RunIn,
        base_name=ref_base,
        key_fn=lambda payload: payload.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )


def _meta(row: asyncpg.Record | dict[str, Any]) -> dict[str, Any]:
    """The row's jsonb metadata as a dict (asyncpg hands jsonb back as text on an
    un-coded connection)."""
    raw = row["metadata"]
    return cast("dict[str, Any]", json.loads(raw) if isinstance(raw, str) else dict(raw or {}))


def _worker_settings(schema: str, dsn: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": dsn, "TASKQ_SCHEMA_NAME": schema, "HEARTBEAT_INTERVAL": 0.05}
    )


async def _register_capable_worker(wf_pool: asyncpg.Pool, schema: str, dsn: str) -> JobId:
    return JobId(
        await register_worker(wf_pool, _worker_settings(schema, dsn), workflow_execution=True)
    )


async def _seed_actor_config(conn: asyncpg.Connection, schema: str, *actors: str) -> None:
    for actor in actors:
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # noqa: S608  # Why: the schema is the fixture's own validated identifier.
            "ON CONFLICT (actor) DO NOTHING",
            actor,
            "default",
        )


async def _register_schema_two_worker(conn: asyncpg.Connection, schema: str) -> JobId:
    """The pre-upgrade worker's boot metadata: workflow-capable at level 2."""
    worker_id = JobId(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, metadata) '  # noqa: S608  # Why: same fixture-owned identifier.
        "VALUES ($1, 'pre-upgrade', 1, '{default}', $2::jsonb)",
        worker_id,
        json.dumps({"workflow_execution": True, "workflow_execution_schema": 2}),
    )
    return worker_id


async def _claim_one(pool: asyncpg.Pool, schema: str, worker_id: JobId) -> dict[str, Any]:
    rows = await dispatch_batch(
        pool,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=["default"],
        limit_n=1,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=30),
    )
    assert rows, "no workflow node was dispatchable — the seed shape is off"
    return dict(rows[0])


async def _required_schemas(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> list[int | None]:
    rows = await conn.fetch(
        f'SELECT required_worker_schema FROM "{schema}".jobs '  # noqa: S608  # Why: fixture-owned identifier.
        "WHERE id = $1 OR (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    return [row[0] for row in rows]


async def _plain_leaf(ctx: StepContext) -> _LeafOut:
    return _LeafOut()


async def _tenant_leaf(ctx: StepContext, params: _RunIn) -> _LeafOut:
    return _LeafOut()


async def _work(ctx: StepContext, item: object) -> _Outcome:
    return _Outcome()


async def _route_source(ctx: StepContext) -> list[_LeafOut]:
    return []


async def _route_work(ctx: StepContext, item: _LeafOut) -> _Outcome:
    return _Outcome()


async def _empty_chain_source(ctx: StepContext) -> None:
    return None


async def _terminal_effect(ctx: StepContext, event: ExhaustionEvent) -> None:
    return None


def _leaf_app(name: str, *, run_reservations: tuple[object, ...] | None = None) -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(name, run_reservations=run_reservations)  # pyright: ignore[reportArgumentType]  # Why: the tuple is a real declaration here; the ignore only silences the object-typed test helper.
    def flow() -> Promise[object]:
        return build(step(_plain_leaf, key="leaf"))

    return app


def _child_app(
    name: str,
    *,
    node_reservations: tuple[object, ...] = (),
    run_reservations: tuple[object, ...] | None = None,
) -> WorkflowApp:
    app = WorkflowApp()

    @app.actor(queue="default", max_attempts=1)
    async def leaf(ctx: StepContext) -> _LeafOut:
        return _LeafOut()

    @app.workflow(name, run_reservations=run_reservations)  # pyright: ignore[reportArgumentType]  # Why: see _leaf_app.
    def flow() -> Promise[object]:
        return build(step(leaf, key="leaf", reservations=node_reservations))

    return app


def _static_reservation_site_app(name: str, bucket: str, site: str) -> WorkflowApp:
    """A child whose static bucket lives on the named non-run declaration site."""
    app = WorkflowApp()
    if site == "arm":

        @app.workflow(name)
        def arm_flow() -> Promise[object]:
            source = step(_route_source, key="source")
            return build(
                route(
                    source,
                    {_LeafOut: RouteArm(body=_route_work, reservations=(bucket,))},
                )
            )

        return app

    effect = (
        TerminalEffect(
            body=_terminal_effect,
            policy=ExecutionPolicy(actor="wf", queue="default", reservations=(bucket,)),
        )
        if site == "effect"
        else None
    )
    policy = (
        ExecutionPolicy(
            retry=RetrySpec(
                policy=RetryPolicy(max_attempts=1),
                on_exhaustion=effect,
            )
        )
        if effect is not None
        else ExecutionPolicy(reservations=(bucket,))
    )
    record_chain = Chain(
        name=f"{name}_chain",
        start="work",
        steps={"work": Step(body=_work, outcomes=_Outcome, policy=policy)},
    )

    @app.workflow(name)
    def chain_flow() -> Promise[object]:
        return build(chain_source(record_chain, _empty_chain_source, key="source"))

    return app


def _spawner_app(
    name: str,
    child_name: str,
    *,
    run_reservations: tuple[object, ...] | None = None,
    on_terminal: TerminalEffect | None = None,
    key: str | None = None,
    max_depth: int | None = None,
    spawn_twice: bool = False,
) -> WorkflowApp:
    """A workflow whose one step spawns *child_name* without waiting on the
    join — the spawn's own face under test. ``spawn_twice`` replays the same
    spawn (same ``key``) inside one execution, which adopts the first child."""

    app = WorkflowApp()

    @app.actor(queue="default", max_attempts=3)
    async def spawner(ctx: StepContext) -> _LeafOut:
        spawn_kwargs: dict[str, Any] = {"key": key} if key is not None else {}
        if max_depth is not None:
            spawn_kwargs["max_depth"] = max_depth
        await ctx.spawn_flow(
            child_name, input=_RunIn(tenant="acme"), result=_LeafOut, **spawn_kwargs
        )
        if spawn_twice:
            await ctx.spawn_flow(
                child_name, input=_RunIn(tenant="acme"), result=_LeafOut, **spawn_kwargs
            )
        return _LeafOut()

    @app.workflow(name, run_reservations=run_reservations, on_terminal=on_terminal)  # pyright: ignore[reportArgumentType]  # Why: see _leaf_app.
    def flow() -> Promise[object]:
        return build(step(spawner, key="spawn"))

    return app


async def _run_node_as_fleet(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    compiled: Any,
    flow_id: JobId,
    worker_id: JobId,
) -> str:
    """Claim one pending node through the production dispatch SQL and execute it
    through the fleet door — the path a guarded run must take, since the
    in-process driver refuses it."""
    runner = FlowRunner(compiled, wf_pool, wf_schema, worker_id=worker_id)
    row = await _claim_one(wf_pool, wf_schema, worker_id)
    return await runner.run_fleet_claimed_step(
        flow_id,
        row,
        attempt=row["attempt"],
        claim_epoch=row["claim_epoch"],
        cancel_state=None,
    )


# ── the create: resolution, canonical stamp, capability floor ───────────


async def test_create_resolves_run_reservations_once_and_stamps_them_canonically(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Static, keyed and finite-cohort declarations resolve against the run's
    input exactly once, deduplicated and sorted, and every row of the run carries
    the schema-3 floor that stops a pre-upgrade worker claiming any of them."""
    suffix = _suffix()
    name = f"run_reservations_create_{suffix}"
    static = f"run-static-{suffix}"
    base = f"run-keyed-{suffix}"
    cohort_base = f"run-cohort-{suffix}"
    app_decl = WorkflowApp()

    @app_decl.workflow(
        f"{name}_decl",
        run_reservations=(
            static,
            _tenant_ref(base),
            _tenant_ref(base),
            FiniteReservationCohort(ref=_tenant_ref(cohort_base), keys=("acme", "globex")),
        ),
    )
    def flow() -> Promise[object]:
        return build(step(_plain_leaf, key="leaf"))

    runner = FlowRunner(app_decl.get(f"{name}_decl"), wf_pool, wf_schema)
    claim = await runner.create_flow(input=_RunIn(tenant="acme"))

    root = await wf_conn.fetchrow(
        f'SELECT metadata, required_worker_schema FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608
        claim.flow_id,
    )
    assert root is not None
    assert _meta(root)["run_reservations"] == sorted(
        {static, f"{base}:acme", f"{cohort_base}:acme"}
    )
    assert claim.required_worker_schema == RUN_RESERVATIONS_SCHEMA
    assert root["required_worker_schema"] == RUN_RESERVATIONS_SCHEMA
    assert _meta(root)[WF_RUN_RESERVATION_LINEAGE_KEY] is True, (
        "the reservation lineage stamp is what a descendant's spawn reads after "
        "retention archives this run"
    )
    assert await _required_schemas(wf_conn, wf_schema, claim.flow_id) == [
        RUN_RESERVATIONS_SCHEMA,
        RUN_RESERVATIONS_SCHEMA,
    ]


async def test_a_node_finite_cohort_stamps_its_concrete_bucket_on_the_row(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A node-declared finite cohort acquires the bucket its payload resolves to.
    Stamping only the static and keyed names would leave the cohort's cap a
    declaration the boot materializes and the claim never takes."""
    suffix = _suffix()
    name = f"run_reservations_node_cohort_{suffix}"
    cohort_base = f"node-cohort-{suffix}"
    app = WorkflowApp()
    cohort = FiniteReservationCohort(ref=_tenant_ref(cohort_base), keys=("acme", "globex"))

    @app.workflow(name)
    def flow() -> Promise[object]:
        return build(step(_tenant_leaf, _RunIn(tenant="acme"), key="leaf", reservations=(cohort,)))

    claim = await FlowRunner(app.get(name), wf_pool, wf_schema).create_flow()
    node = await wf_conn.fetchrow(
        f"SELECT metadata FROM \"{wf_schema}\".jobs WHERE step_key = 'leaf' "  # noqa: S608
        "AND (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert node is not None
    assert _meta(node)["reservations"] == [f"{cohort_base}:acme"]


async def test_terminal_effect_workflows_keep_schema_two_and_unguarded_stay_none(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The floor is a per-run resolution, not a fleet-wide bump: a
    ``terminal_effects``-only workflow still requires 2, and an ordinary workflow
    still requires nothing at all."""
    suffix = _suffix()
    effect_name = f"run_reservations_effect_{suffix}"
    plain_name = f"run_reservations_plain_{suffix}"

    async def effect_body(ctx: StepContext, event: ExhaustionEvent) -> None:
        return None

    chain = Chain(
        name=f"run_reservations_effect_chain_{suffix}",
        start="work",
        steps={
            "work": Step(
                body=_work,
                outcomes=_Outcome,
                policy=ExecutionPolicy(
                    retry=RetrySpec(
                        policy=RetryPolicy(max_attempts=2, jitter=0),
                        on_exhaustion=TerminalEffect(
                            body=effect_body,
                            policy=ExecutionPolicy(actor="wf", queue="default"),
                        ),
                    )
                ),
            )
        },
    )

    async def source(ctx: StepContext) -> None:
        return None

    effect_app = WorkflowApp()

    @effect_app.workflow(effect_name)
    def effect_flow() -> Promise[object]:
        return build(chain_source(chain, source, key="source"))

    plain_app = _leaf_app(plain_name)
    effect_claim = await FlowRunner(effect_app.get(effect_name), wf_pool, wf_schema).create_flow()
    plain_claim = await FlowRunner(plain_app.get(plain_name), wf_pool, wf_schema).create_flow()

    assert effect_claim.required_worker_schema == 2
    assert plain_claim.required_worker_schema is None


async def test_a_caller_supplied_run_reservations_stamp_is_refused(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The stamp is the workflow's own declaration resolved from the run's input.
    A caller-written list would name buckets the compile never validated and
    split the run between this create's readers and every later one."""
    suffix = _suffix()
    name = f"run_reservations_guard_{suffix}"
    app = _leaf_app(name)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    with pytest.raises(ValueError, match="run_reservations"):
        await runner.create_flow(root_metadata_extra={"run_reservations": ["caller:bucket"]})

    roots = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "  # noqa: S608
        "AND metadata->>'workflow' = $1",
        name,
    )
    assert roots == 0, "the refused create must not have written a flow root"


# ── the capability fence ───────────────────────────────────────────────


async def test_a_schema_two_worker_cannot_claim_a_run_reservations_run(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """During a rolling deploy a pre-upgrade worker would ignore the run's
    exclusion while its upgraded siblings honoured it — the physical claim
    trigger refuses it instead."""
    suffix = _suffix()
    name = f"run_reservations_fleet_{suffix}"
    app = _leaf_app(name, run_reservations=(f"run-lock-{suffix}",))
    claim = await FlowRunner(app.get(name), wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")

    stale_worker = await _register_schema_two_worker(wf_conn, wf_schema)
    with pytest.raises(asyncpg.PostgresError) as refused:
        await _claim_one(wf_pool, wf_schema, stale_worker)
    assert refused.value.sqlstate == "WF001"
    still_pending = await wf_conn.fetchrow(
        f'SELECT status, attempt FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = 'leaf' AND (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert still_pending is not None
    assert (still_pending["status"], still_pending["attempt"]) == ("pending", 0)

    reservation_worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".workers SET metadata = jsonb_set('  # noqa: S608
        "metadata, '{workflow_execution_schema}', '3'::jsonb) WHERE id = $1",
        reservation_worker,
    )
    claimed = await _claim_one(wf_pool, wf_schema, reservation_worker)

    assert claimed["required_worker_schema"] == RUN_RESERVATIONS_SCHEMA


async def test_the_in_process_driver_refuses_a_run_reservations_run(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A guarded run is fleet-only: the in-process driver cannot enforce the
    worker capability the run requires, so it refuses rather than executing
    without the exclusion. Ordinary runs keep driving directly."""
    suffix = _suffix()
    guarded_name = f"run_reservations_driver_{suffix}"
    plain_name = f"run_reservations_driver_plain_{suffix}"
    guarded_app = _leaf_app(guarded_name, run_reservations=(f"run-lock-{suffix}",))
    plain_app = _leaf_app(plain_name)

    guarded_runner = FlowRunner(guarded_app.get(guarded_name), wf_pool, wf_schema)
    guarded_claim = await guarded_runner.create_flow()
    with pytest.raises(WorkflowWorkerCapabilityError):
        await guarded_runner.drive(guarded_claim.flow_id)

    plain_runner = FlowRunner(plain_app.get(plain_name), wf_pool, wf_schema)
    plain_claim = await plain_runner.create_flow()
    assert await plain_runner.drive(plain_claim.flow_id) == "terminal"


async def test_the_orchestration_only_driver_can_wait_for_a_guarded_fleet_run(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The capability fence refuses direct BODY execution, not orchestration.

    The upgrade guide's fleet remedy is ``drive(execute=False)``: the driver may
    maintain and wait on the run while real workers own every claimed body.
    """
    suffix = _suffix()
    name = f"run_reservations_orchestration_{suffix}"
    app = _leaf_app(name, run_reservations=(f"run-lock-{suffix}",))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()

    outcome = await runner.drive(claim.flow_id, execute=False, max_ticks=1)

    assert outcome == "max_ticks", "with no fleet worker the run remains live"
    node = await wf_conn.fetchrow(
        f'SELECT status::text AS status, attempt FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = 'leaf' AND (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert node is not None
    assert (node["status"], node["attempt"]) == ("pending", 0), (
        "the orchestration-only door claimed or executed the guarded body"
    )


# ── spawn: the ancestor conflict and the inherited floor ───────────────


async def test_spawn_refuses_a_bucket_a_live_ancestor_holds(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The child would acquire a bucket its own live parent holds, and the parent
    can only release it after the child it is waiting for. The spawn refuses
    before the child root exists — on attempt one, so the ladder never retries a
    structural self-deadlock."""
    suffix = _suffix()
    bucket = f"run-lock-{suffix}"
    child_name = f"run_reservations_conflict_child_{suffix}"
    parent_name = f"run_reservations_conflict_parent_{suffix}"
    _child_app(child_name, node_reservations=(bucket,)).get(child_name)
    parent_app = _spawner_app(parent_name, child_name, run_reservations=(bucket,))
    compiled = parent_app.get(parent_name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    await _run_node_as_fleet(wf_pool, wf_schema, compiled, claim.flow_id, worker)

    node = await wf_conn.fetchrow(
        f'SELECT status, attempt, error_class, error_message FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = 'spawn' AND (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert node is not None
    assert (node["status"], node["attempt"], node["error_class"]) == (
        "failed",
        1,
        RunReservationAncestorConflictError.__name__,
    )
    assert bucket in str(node["error_message"]), node["error_message"]
    children = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "  # noqa: S608
        "AND (metadata->>'parent_flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert children == 0, "the refusal must land before the child root is inserted"


@pytest.mark.parametrize("reservation_site", ["arm", "chain", "effect"])
async def test_spawn_refuses_a_static_reservation_on_every_child_declaration_site(
    reservation_site: str,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """The ancestor check covers route arms, chain steps and terminal effects,
    not only the child's run-level and ordinary-node declarations."""
    suffix = _suffix()
    bucket = f"run-lock-{reservation_site}-{suffix}"
    child_name = f"run_reservations_{reservation_site}_child_{suffix}"
    parent_name = f"run_reservations_{reservation_site}_parent_{suffix}"
    _static_reservation_site_app(child_name, bucket, reservation_site).get(child_name)
    parent_app = _spawner_app(parent_name, child_name, run_reservations=(bucket,))
    compiled = parent_app.get(parent_name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    await _run_node_as_fleet(wf_pool, wf_schema, compiled, claim.flow_id, worker)

    node = await wf_conn.fetchrow(
        f'SELECT status, attempt, error_class, error_message FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = 'spawn' AND (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert node is not None
    assert (node["status"], node["attempt"], node["error_class"]) == (
        "failed",
        1,
        RunReservationAncestorConflictError.__name__,
    )
    assert bucket in str(node["error_message"]), node["error_message"]
    children = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "  # noqa: S608
        "AND (metadata->>'parent_flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert children == 0, f"the {reservation_site} conflict minted a child run"


@pytest.mark.parametrize(
    "declaration_kind",
    ["run-keyed", "run-cohort", "node-keyed", "node-cohort"],
)
@pytest.mark.parametrize("ancestor_key", ["acme", "other"], ids=["conflicting", "disjoint"])
async def test_spawn_compares_input_resolved_child_buckets(
    declaration_kind: str,
    ancestor_key: str,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """The spawn guard compares concrete buckets, not just static spellings.
    Both the child's run-level declaration and its entry row resolve keyed and
    finite-cohort declarations from the spawn input before any child row lands.
    """
    suffix = _suffix()
    base = f"run-keyed-{suffix}"
    bucket = f"{base}:{ancestor_key}"
    declaration: object = _tenant_ref(base)
    if declaration_kind.endswith("cohort"):
        declaration = FiniteReservationCohort(ref=_tenant_ref(base), keys=("acme", "globex"))
    child_name = f"run_reservations_resolved_child_{suffix}"
    parent_name = f"run_reservations_resolved_parent_{suffix}"
    _child_app(
        child_name,
        run_reservations=(declaration,) if declaration_kind.startswith("run") else None,
        node_reservations=(declaration,) if declaration_kind.startswith("node") else (),
    ).get(child_name)
    parent_app = _spawner_app(parent_name, child_name, run_reservations=(bucket,))
    compiled = parent_app.get(parent_name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    outcome = await _run_node_as_fleet(wf_pool, wf_schema, compiled, claim.flow_id, worker)

    if ancestor_key == "other":
        assert outcome == "succeeded"
        child_root = await wf_conn.fetchrow(
            f'SELECT metadata, required_worker_schema FROM "{wf_schema}".jobs '  # noqa: S608
            "WHERE step_key = '__flow__' AND (metadata->>'parent_flow_id')::uuid = $1",
            claim.flow_id,
        )
        assert child_root is not None
        assert child_root["required_worker_schema"] == RUN_RESERVATIONS_SCHEMA
        expected = [f"{base}:acme"] if declaration_kind.startswith("run") else None
        assert _meta(child_root).get("run_reservations") == expected
        return

    node = await wf_conn.fetchrow(
        f'SELECT status, attempt, error_class, error_message FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = 'spawn' AND (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert node is not None
    assert (node["status"], node["attempt"], node["error_class"]) == (
        "failed",
        1,
        RunReservationAncestorConflictError.__name__,
    )
    assert bucket in str(node["error_message"]), node["error_message"]
    children = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "  # noqa: S608
        "AND (metadata->>'parent_flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert children == 0


async def test_a_child_under_a_guarded_ancestor_inherits_the_floor_without_bucket_copies(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A child declaring no ``run_reservations`` of its own is still fleet-only
    while it is spawned under a guarded run: it inherits the capability floor and
    never the ancestor's bucket list — the parent pointer is the lineage seam."""
    suffix = _suffix()
    bucket = f"run-lock-{suffix}"
    child_name = f"run_reservations_descend_child_{suffix}"
    parent_name = f"run_reservations_descend_parent_{suffix}"
    child_app = _child_app(child_name)
    child_app.get(child_name)
    parent_app = _spawner_app(parent_name, child_name, run_reservations=(bucket,))
    compiled = parent_app.get(parent_name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    assert (
        await _run_node_as_fleet(wf_pool, wf_schema, compiled, claim.flow_id, worker) == "succeeded"
    )

    child_root = await wf_conn.fetchrow(
        f'SELECT id, metadata, required_worker_schema FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = '__flow__' AND (metadata->>'parent_flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert child_root is not None
    assert child_root["required_worker_schema"] == RUN_RESERVATIONS_SCHEMA
    assert "run_reservations" not in _meta(child_root), (
        "the child must inherit the capability floor, never a copy of the ancestor's bucket list"
    )
    child_flow_id = JobId(child_root["id"])
    assert await _required_schemas(wf_conn, wf_schema, child_flow_id) == [
        RUN_RESERVATIONS_SCHEMA,
        RUN_RESERVATIONS_SCHEMA,
    ]

    stale_worker = await _register_schema_two_worker(wf_conn, wf_schema)
    with pytest.raises(asyncpg.PostgresError) as refused:
        await _claim_one(wf_pool, wf_schema, stale_worker)
    assert refused.value.sqlstate == "WF001"

    direct = FlowRunner(child_app.get(child_name), wf_pool, wf_schema)
    with pytest.raises(WorkflowWorkerCapabilityError):
        await direct.drive(child_flow_id)


async def test_a_terminal_hook_child_under_a_guarded_ancestor_raises_the_floor(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A schema-3 parent may spawn a schema-4 child.

    The child keeps the inherited reservation floor and raises it for its own
    run-level hook; rejecting the spawn would strand the parent even though the
    current schema-4 worker can execute both runs.
    """
    suffix = _suffix()
    child_name = f"terminal_hook_child_{suffix}"
    parent_name = f"terminal_hook_parent_{suffix}"

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None

    child_app = WorkflowApp()
    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(actor="wf", queue="default"),
    )

    @child_app.workflow(child_name, on_terminal=effect)
    def child_flow() -> Promise[object]:
        return build(step(_plain_leaf, key="leaf"))

    child_app.get(child_name)
    parent_app = _spawner_app(
        parent_name,
        child_name,
        run_reservations=(f"parent-lock-{suffix}",),
    )
    compiled = parent_app.get(parent_name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    assert (
        await _run_node_as_fleet(wf_pool, wf_schema, compiled, claim.flow_id, worker) == "succeeded"
    )

    child_root = await wf_conn.fetchrow(
        f'SELECT id, required_worker_schema FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = '__flow__' AND (metadata->>'parent_flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert child_root is not None
    assert child_root["required_worker_schema"] == RUN_TERMINAL_HOOK_SCHEMA
    assert await _required_schemas(wf_conn, wf_schema, JobId(child_root["id"])) == [
        RUN_TERMINAL_HOOK_SCHEMA,
        RUN_TERMINAL_HOOK_SCHEMA,
    ]


async def test_an_on_terminal_only_parent_leaves_an_ordinary_child_unguarded(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The run hook's schema-4 floor is not reservation lineage.

    A child with no guarded declaration of its own must remain claimable by an
    ordinary worker: only actual run-reservation lineage propagates schema 3.
    """
    suffix = _suffix()
    child_name = f"terminal_hook_ordinary_child_{suffix}"
    parent_name = f"terminal_hook_only_parent_{suffix}"
    _child_app(child_name).get(child_name)

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None

    parent_app = _spawner_app(
        parent_name,
        child_name,
        on_terminal=TerminalEffect(
            body=on_terminal,
            policy=ExecutionPolicy(actor="wf", queue="default"),
        ),
    )
    compiled = parent_app.get(parent_name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    assert claim.required_worker_schema == RUN_TERMINAL_HOOK_SCHEMA

    assert (
        await _run_node_as_fleet(wf_pool, wf_schema, compiled, claim.flow_id, worker) == "succeeded"
    )

    child_root = await wf_conn.fetchrow(
        f'SELECT id, required_worker_schema FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = '__flow__' AND (metadata->>'parent_flow_id')::uuid = $1",
        claim.flow_id,
    )
    assert child_root is not None
    assert child_root["required_worker_schema"] is None
    assert await _required_schemas(wf_conn, wf_schema, JobId(child_root["id"])) == [None, None]
    parent_root = await wf_conn.fetchrow(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the flow id is bound.
        claim.flow_id,
    )
    assert parent_root is not None
    assert WF_RUN_RESERVATION_LINEAGE_KEY not in _meta(parent_root), (
        "a schema-4 hook floor must not stamp reservation lineage: the child's "
        "freedom from the schema-3 fence is the discriminating half"
    )


async def test_an_ordinary_child_under_an_unguarded_parent_stays_unguarded(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The floor is inherited from GUARDED ancestors only: a plain parent's child
    stays claimable by any workflow worker, exactly as before."""
    suffix = _suffix()
    child_name = f"run_reservations_plain_child_{suffix}"
    parent_name = f"run_reservations_plain_parent_{suffix}"
    _child_app(child_name).get(child_name)
    parent_app = _spawner_app(parent_name, child_name)
    compiled = parent_app.get(parent_name)
    claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    assert (
        await _run_node_as_fleet(wf_pool, wf_schema, compiled, claim.flow_id, worker) == "succeeded"
    )

    inherited = await wf_conn.fetch(
        f'SELECT required_worker_schema FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = '__flow__' AND (metadata->>'parent_flow_id')::uuid = $1 "
        "AND required_worker_schema IS NOT NULL",
        claim.flow_id,
    )
    assert inherited == []


# ── the terminal ancestor: no false conflict, still counted ─────────────


async def _stage_grandparent(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    dsn: str,
    *,
    suffix: str,
    parent_app: WorkflowApp,
    parent_name: str,
    terminal: bool = True,
) -> tuple[JobId, JobId]:
    """Run a guarded grandparent's spawn step, optionally terminalise its root,
    and return ``(grandparent flow id, the still-running parent flow id)``."""
    grandparent_name = f"run_reservations_grandparent_{suffix}"
    grandparent_app = _spawner_app(
        grandparent_name, parent_name, run_reservations=(f"gp-{suffix}",)
    )
    compiled = grandparent_app.get(grandparent_name)
    grandparent_claim = await FlowRunner(compiled, wf_pool, wf_schema).create_flow()
    # A LIVE grandparent still has work to do: a scheduled follow-up node (not
    # yet due, so the fleet's dispatch never claims it) keeps the run live after
    # its spawn node finishes — which is the shape under test, since a guarded
    # run with no live work is finalized (and its root made terminal) by that
    # node's own terminal.
    follow_up = JobId(new_uuid())
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608
        "(id, actor, queue, payload, status, step_key, metadata, fairness_key, "
        "scheduled_at, max_attempts, retry_kind) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 'pending', 'follow_up', "
        "$2::jsonb, $3, clock_timestamp() + interval '1 hour', 1, 'transient')",
        follow_up,
        json.dumps({"flow_id": str(grandparent_claim.flow_id)}),
        str(grandparent_claim.flow_id),
    )
    parent_app.get(parent_name)  # the spawn's child must be compiled in this process
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker = await _register_capable_worker(wf_pool, wf_schema, dsn)

    assert (
        await _run_node_as_fleet(wf_pool, wf_schema, compiled, grandparent_claim.flow_id, worker)
        == "succeeded"
    )
    parent_root = await wf_conn.fetchrow(
        f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "  # noqa: S608
        "AND (metadata->>'parent_flow_id')::uuid = $1",
        grandparent_claim.flow_id,
    )
    assert parent_root is not None
    if terminal:
        # The run is over: the grandparent's remaining work closes with the root.
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "  # noqa: S608
            "finished_at = clock_timestamp() WHERE id = $1",
            follow_up,
        )
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded' WHERE id = $1",  # noqa: S608
            grandparent_claim.flow_id,
        )
    return grandparent_claim.flow_id, JobId(parent_root["id"])


async def test_a_live_grandparent_bucket_refuses_a_grandchild_spawn(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The conflict walk reaches past an unguarded immediate parent: the live
    grandparent's hold is enough to deadlock a grandchild that takes its bucket.
    """
    suffix = _suffix()
    grandchild_name = f"run_reservations_live_grandchild_{suffix}"
    parent_name = f"run_reservations_live_parent_{suffix}"
    bucket = f"gp-{suffix}"
    _child_app(grandchild_name, run_reservations=(bucket,)).get(grandchild_name)
    parent_app = _spawner_app(parent_name, grandchild_name)
    _grandparent_flow, parent_flow = await _stage_grandparent(
        wf_conn,
        wf_pool,
        wf_schema,
        pg_dsn,
        suffix=suffix,
        parent_app=parent_app,
        parent_name=parent_name,
        terminal=False,
    )
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    await _run_node_as_fleet(wf_pool, wf_schema, parent_app.get(parent_name), parent_flow, worker)

    node = await wf_conn.fetchrow(
        f'SELECT status, attempt, error_class, error_message FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = 'spawn' AND (metadata->>'flow_id')::uuid = $1",
        parent_flow,
    )
    assert node is not None
    assert (node["status"], node["attempt"], node["error_class"]) == (
        "failed",
        1,
        RunReservationAncestorConflictError.__name__,
    )
    assert bucket in str(node["error_message"]), node["error_message"]
    children = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "  # noqa: S608
        "AND (metadata->>'parent_flow_id')::uuid = $1",
        parent_flow,
    )
    assert children == 0


async def test_an_already_terminal_ancestor_does_not_block_a_grandchild_spawn(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The grandparent's run bucket is the bucket the grandchild declares, but the
    grandparent has finished: it holds nothing, so the spawn must succeed. The
    grandchild acquires the bucket on its entry node, not through a run-level
    declaration of its own, so its schema-3 stamp proves the parent's inherited
    floor. A second spawn with the same key adopts the same child instead of
    failing the capability consistency check."""
    suffix = _suffix()
    grandchild_name = f"run_reservations_grandchild_{suffix}"
    parent_name = f"run_reservations_parent_{suffix}"
    bucket = f"gp-{suffix}"
    _child_app(grandchild_name, node_reservations=(bucket,)).get(grandchild_name)
    parent_app = _spawner_app(
        parent_name, grandchild_name, key=f"grandchild-{suffix}", spawn_twice=True
    )
    _grandparent_flow, parent_flow = await _stage_grandparent(
        wf_conn,
        wf_pool,
        wf_schema,
        pg_dsn,
        suffix=suffix,
        parent_app=parent_app,
        parent_name=parent_name,
    )
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    assert (
        await _run_node_as_fleet(
            wf_pool, wf_schema, parent_app.get(parent_name), parent_flow, worker
        )
        == "succeeded"
    )

    grandchild_root = await wf_conn.fetchrow(
        f'SELECT metadata, required_worker_schema FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = '__flow__' AND (metadata->>'parent_flow_id')::uuid = $1",
        parent_flow,
    )
    assert grandchild_root is not None
    assert "run_reservations" not in _meta(grandchild_root)
    assert grandchild_root["required_worker_schema"] == RUN_RESERVATIONS_SCHEMA


async def test_an_on_terminal_parent_preserves_the_inherited_floor_after_ancestor_prune(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A schema-4 parent can also carry schema-3 reservation lineage.

    Retention may archive the terminal grandparent while its child flow is
    still running. The parent's own hook floor must not erase the inherited
    reservation floor when a later grandchild spawn can no longer walk that
    ancestor's row.
    """
    suffix = _suffix()
    grandchild_name = f"run_reservations_pruned_grandchild_{suffix}"
    parent_name = f"run_reservations_pruned_parent_{suffix}"
    _child_app(grandchild_name).get(grandchild_name)

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None

    parent_app = _spawner_app(
        parent_name,
        grandchild_name,
        on_terminal=TerminalEffect(
            body=on_terminal,
            policy=ExecutionPolicy(actor="wf", queue="default"),
        ),
    )
    grandparent_flow, parent_flow = await _stage_grandparent(
        wf_conn,
        wf_pool,
        wf_schema,
        pg_dsn,
        suffix=suffix,
        parent_app=parent_app,
        parent_name=parent_name,
    )
    parent_root = await wf_conn.fetchrow(
        f'SELECT metadata, required_worker_schema FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the flow id is bound.
        parent_flow,
    )
    assert parent_root is not None
    assert parent_root["required_worker_schema"] == RUN_TERMINAL_HOOK_SCHEMA
    assert "run_reservations" not in _meta(parent_root)
    assert _meta(parent_root)[WF_RUN_RESERVATION_LINEAGE_KEY] is True, (
        "the parent inherited schema 3 from the guarded grandparent, and only the "
        "stamp still says so once that ancestor is archived"
    )

    # The staging helper flips the root directly; give it the terminal stamp a
    # real terminalization door writes before asking retention to age it out.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET finished_at = clock_timestamp() WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the flow id is bound.
        grandparent_flow,
    )
    from taskq.worker._leader_shared import prune_terminal_jobs

    async with wf_pool.acquire() as conn:
        await prune_terminal_jobs(
            conn,
            retention_per_status={"succeeded": timedelta(0)},
            archive_retention=timedelta(days=365),
            schema=wf_schema,
        )
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the flow id is bound.
            grandparent_flow,
        )
        == 0
    ), "the production pruner did not archive the terminal ancestor"

    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    assert (
        await _run_node_as_fleet(
            wf_pool, wf_schema, parent_app.get(parent_name), parent_flow, worker
        )
        == "succeeded"
    )

    grandchild_root = await wf_conn.fetchrow(
        f'SELECT required_worker_schema FROM "{wf_schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; the flow id is bound.
        "WHERE step_key = '__flow__' AND (metadata->>'parent_flow_id')::uuid = $1",
        parent_flow,
    )
    assert grandchild_root is not None
    assert grandchild_root["required_worker_schema"] == RUN_RESERVATIONS_SCHEMA


async def test_the_depth_bound_still_counts_a_terminal_ancestor(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The conflict walk ignores terminal ancestors; the DEPTH walk must not. A
    spawn site one generation below a finished ancestor still sits one step down
    the chain, so ``max_depth=1`` refuses it."""
    suffix = _suffix()
    grandchild_name = f"run_reservations_depth_grandchild_{suffix}"
    parent_name = f"run_reservations_depth_parent_{suffix}"
    _child_app(grandchild_name).get(grandchild_name)
    parent_app = _spawner_app(parent_name, grandchild_name, max_depth=1)
    _grandparent_flow, parent_flow = await _stage_grandparent(
        wf_conn,
        wf_pool,
        wf_schema,
        pg_dsn,
        suffix=suffix,
        parent_app=parent_app,
        parent_name=parent_name,
    )
    worker = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)

    await _run_node_as_fleet(wf_pool, wf_schema, parent_app.get(parent_name), parent_flow, worker)

    node = await wf_conn.fetchrow(
        f'SELECT attempt, error_class FROM "{wf_schema}".jobs '  # noqa: S608
        "WHERE step_key = 'spawn' AND (metadata->>'flow_id')::uuid = $1",
        parent_flow,
    )
    assert node is not None
    assert (node["attempt"], node["error_class"]) == (1, SpawnDepthExceededError.__name__)
    children = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "  # noqa: S608
        "AND (metadata->>'parent_flow_id')::uuid = $1",
        parent_flow,
    )
    assert children == 0
