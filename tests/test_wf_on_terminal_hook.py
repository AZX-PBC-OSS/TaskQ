# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's fixture-derived schema identifier or a production statement constant; all values are $-bound.
"""The application-owned run-level terminal hook (``on_terminal``), on real
PostgreSQL.

The hook is an ordinary bounded job materialized once per ``(flow_id,
run_epoch)`` incarnation through ``wf_outbox``. This module pins the whole
declared path against the rows it runs on:

* the declaration is validated (a ``RunTerminalEvent`` body, a placement cohort
  the boot projection carries, and a refusal of payload-keyed terms a run-level
  hook can never resolve) and re-proved from the compiled graph;
* ``create_flow`` stamps the run's static binding and its settlement marker and
  puts the run's capability floor at schema 4 without disturbing the floors
  unrelated features keep;
* a schema-3 worker is physically refused a hooked run (``WF001``) while a
  schema-4 worker claims and runs it;
* settlement is pure row work: it withholds until nothing ordinary can still
  work, writes exactly one intent per incarnation, strips the marker in the
  same statement, and hands the body a validated event;
* a manual reopen settles the epoch it is about to leave and re-arms the next
  one, so epoch 1 and epoch 2 each earn their own delivery;
* the isolated leader arm — and ``FlowRunner.tick`` — settle a run with no
  workflow registry loaded, in one bounded index-served batch;
* retention holds an unsettled root and releases it once settled.

Every hook is declared on its own queue, so a test that deliberately leaves the
hook job undelivered cannot leak a claimable row into a sibling test.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import timedelta
from typing import Any, cast

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq._sql_render import render
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId
from taskq.ratelimit.refs import KeyedRateLimitRef, KeyedReservationRef
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.worker.run import register_worker
from taskq.workflows import (
    ExecutionPolicy,
    ExhaustionEvent,
    FiniteReservationCohort,
    FlowRunner,
    Promise,
    Refine,
    RetrySpec,
    RunTerminalEvent,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    WorkflowPolicyError,
    WorkflowRunError,
    build,
    loop,
    step,
)
from taskq.workflows._capability import (
    RUN_RESERVATIONS_SCHEMA,
    RUN_TERMINAL_HOOK_SCHEMA,
    TERMINAL_EFFECTS_SCHEMA,
    WORKER_CAPABILITY_SQLSTATE,
    WorkflowWorkerCapabilityError,
    postgres_capability_error,
)
from taskq.workflows._effects import (
    RUN_TERMINAL_EFFECT_STEP_KEY,
    RUN_TERMINAL_HOOK_SUBS,
    RUN_TERMINAL_HOOKS_BATCH_SQL,
    WF_ON_TERMINAL_KEY,
    WF_ON_TERMINAL_PENDING_KEY,
    collect_terminal_effects,
    run_terminal_effect_key,
    settle_terminal_hooks,
)
from taskq.workflows._policy import resolve_execution_policy
from taskq.workflows.api._runner_exit import cancel_workflow_run, retry_workflow_node
from taskq.workflows.api._validate import WorkflowValidationError
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration


class _Out(BaseModel):
    ok: bool = True


class _Payload(BaseModel):
    tenant: str


def _suffix() -> str:
    return new_uuid().hex[:12]


def _keyed_rate_limit() -> KeyedRateLimitRef:
    return KeyedRateLimitRef(
        base_name="tenant-budget",
        key_fn=lambda payload: cast("_Payload", payload).tenant,
        payload_type=_Payload,
        capacity=10,
        refill_per_second=1.0,
    )


def _keyed_reservation() -> KeyedReservationRef:
    return KeyedReservationRef(
        base_name="tenant-slot",
        key_fn=lambda payload: cast("_Payload", payload).tenant,
        payload_type=_Payload,
        slots=1,
        lease=timedelta(seconds=30),
    )


def _doc(raw: object) -> dict[str, Any]:
    """One JSONB column or value, decoded for a connection with no JSONB codec."""
    if isinstance(raw, asyncpg.Record | dict):
        decoded = dict(raw)
    elif isinstance(raw, str):
        decoded = json.loads(raw)
    else:
        decoded = raw
    assert isinstance(decoded, dict), decoded
    return cast("dict[str, Any]", decoded)


def _meta(row: asyncpg.Record | dict[str, Any]) -> dict[str, Any]:
    return _doc(row["metadata"])


# ── the workflow fixture ────────────────────────────────────────────────


class _HookWorkflow:
    """One ``on_terminal`` workflow under test, driven through its real doors."""

    def __init__(
        self,
        *,
        app: WorkflowApp,
        name: str,
        effect_actor: str,
        effect_queue: str,
        received: list[RunTerminalEvent],
    ) -> None:
        self.app = app
        self.name = name
        self.effect_actor = effect_actor
        self.effect_queue = effect_queue
        self.received = received
        self._compiled: Any = None

    def compiled(self) -> Any:
        if self._compiled is None:
            self._compiled = self.app.get(self.name)
        return self._compiled


def _hook_workflow(
    *, two_steps: bool = False, fail: bool = True, with_consumer: bool = False
) -> _HookWorkflow:
    """A workflow whose run reaches a terminal state on the ``default`` queue.

    ``fail=True`` raises from the leaf on its first (and only) attempt, so the
    run terminal-fails immediately; ``fail=False`` succeeds. ``two_steps`` adds
    an independent second leaf, so a run can be observed with an ordinary node
    still live. The hook itself is addressed at its own queue.
    """
    suffix = _suffix()
    name = f"hook_flow_{suffix}"
    effect_actor = f"hook-effect-{suffix}"
    effect_queue = f"hook-queue-{suffix}"
    received: list[RunTerminalEvent] = []

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        received.append(event)

    async def leaf(ctx: StepContext) -> _Out:
        if fail:
            raise RuntimeError("synthetic leaf failure")
        return _Out()

    async def other(ctx: StepContext) -> _Out:
        return _Out()

    async def consumer(ctx: StepContext, result: _Out) -> _Out:
        return result

    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(
            actor=effect_actor,
            queue=effect_queue,
            priority=7,
            start_to_close=timedelta(seconds=5),
            retry=RetrySpec(
                policy=RetryPolicy(
                    max_attempts=2,
                    base=timedelta(seconds=0.001),
                    cap=timedelta(seconds=0.001),
                    jitter=0,
                )
            ),
        ),
    )
    leaf_policy: dict[str, Any] = {"max_attempts": 1}
    app = WorkflowApp()

    @app.workflow(name, on_terminal=effect)
    def flow() -> Promise[object]:
        if two_steps:
            return build(
                step(leaf, key="leaf", **leaf_policy),
                step(other, key="other", **leaf_policy),
            )
        leaf_step = step(leaf, key="leaf", **leaf_policy)
        if with_consumer:
            return build(step(consumer, leaf_step, key="consumer", **leaf_policy))
        return build(leaf_step)

    return _HookWorkflow(
        app=app,
        name=name,
        effect_actor=effect_actor,
        effect_queue=effect_queue,
        received=received,
    )


def _loop_hook_workflow() -> _HookWorkflow:
    suffix = _suffix()
    name = f"hook_loop_{suffix}"
    effect_actor = f"hook-loop-effect-{suffix}"
    effect_queue = f"hook-loop-queue-{suffix}"
    received: list[RunTerminalEvent] = []

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        received.append(event)

    async def refine(ctx: StepContext, carry: object) -> Refine[dict[str, int]]:
        return Refine({"n": 1})

    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(actor=effect_actor, queue=effect_queue),
    )
    app = WorkflowApp()

    @app.workflow(name, on_terminal=effect)
    def flow() -> Promise[object]:
        return build(loop("counter", refine, max_iterations=1, on_exhausted="fail"))

    return _HookWorkflow(
        app=app,
        name=name,
        effect_actor=effect_actor,
        effect_queue=effect_queue,
        received=received,
    )


async def _prepare(
    pool: asyncpg.Pool,
    schema: str,
    dsn: str,
    hook: _HookWorkflow,
    *,
    worker_count: int = 1,
) -> tuple[FlowRunner, list[FlowRunner], list[JobId]]:
    """Register the run's cohorts and workers, and build one runner per worker."""
    for actor, queue in (("wf", "default"), (hook.effect_actor, hook.effect_queue)):
        await pool.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1,$2) '
            "ON CONFLICT (actor) DO NOTHING",
            actor,
            queue,
        )
    compiled = hook.compiled()
    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": dsn, "TASKQ_SCHEMA_NAME": schema, "HEARTBEAT_INTERVAL": 0.05}
    )
    workers = [
        JobId(await register_worker(pool, settings, workflow_execution=True))
        for _ in range(worker_count)
    ]
    runners = [FlowRunner(compiled, pool, schema, worker_id=worker) for worker in workers]
    return runners[0], runners, workers


async def _claim(
    pool: asyncpg.Pool,
    schema: str,
    worker: JobId,
    *,
    queues: list[str],
    expected_step: str,
    timeout_s: float = 14,
) -> dict[str, Any]:
    """The real pending claim for *expected_step*, retrying a not-yet-due row."""
    from taskq.backend._sweeps import sweep_scheduled_to_pending

    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        async with pool.acquire() as sweep_conn:
            await sweep_scheduled_to_pending(sweep_conn, schema=schema)
        rows = await dispatch_batch(
            pool,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
            queues=queues,
            limit_n=1,
            worker_id=worker,
            lock_lease=timedelta(seconds=30),
        )
        if rows:
            claimed = dict(rows[0])
            assert claimed["step_key"] == expected_step, (
                f"claimed {claimed['step_key']!r} while waiting for {expected_step!r}: "
                "a sibling test leaked a claimable row"
            )
            return claimed
        await asyncio.sleep(0.005)
    raise TimeoutError(f"worker {worker} found no due row for {expected_step!r}")


async def _run_one(
    pool: asyncpg.Pool,
    schema: str,
    worker: JobId,
    runner: FlowRunner,
    *,
    expected_step: str,
    queues: list[str] | None = None,
) -> str:
    claimed = await _claim(
        pool,
        schema,
        worker,
        queues=queues or ["default"],
        expected_step=expected_step,
    )
    flow_raw = _meta(claimed).get("flow_id")
    assert isinstance(flow_raw, str)
    return await runner.run_fleet_claimed_step(
        JobId(flow_raw),
        claimed,
        attempt=int(claimed["attempt"]),
        claim_epoch=int(claimed["claim_epoch"]),
        cancel_state=None,
    )


async def _run_hook(
    pool: asyncpg.Pool, schema: str, worker: JobId, runner: FlowRunner, hook: _HookWorkflow
) -> str:
    return await _run_one(
        pool,
        schema,
        worker,
        runner,
        expected_step=RUN_TERMINAL_EFFECT_STEP_KEY,
        queues=[hook.effect_queue],
    )


async def _intents(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> list[asyncpg.Record]:
    return await conn.fetch(
        f"SELECT id, join_job_id, consumer_step_key, bindings, delivered "
        f'FROM "{schema}".wf_outbox WHERE flow_id = $1 ORDER BY created_at',
        flow_id,
    )


async def _hook_pending(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> bool:
    return bool(
        await conn.fetchval(
            f'SELECT metadata ? $2 FROM "{schema}".jobs WHERE id = $1',
            flow_id,
            WF_ON_TERMINAL_PENDING_KEY,
        )
    )


async def _hook_jobs(conn: asyncpg.Connection, schema: str, flow_id: JobId, queue: str) -> int:
    """The run's materialized hook consumer rows on their own queue."""
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs '
            "WHERE queue = $2 AND step_key = $3 AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
            queue,
            RUN_TERMINAL_EFFECT_STEP_KEY,
        )
    )


async def _root(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> asyncpg.Record:
    row = await conn.fetchrow(f'SELECT * FROM "{schema}".jobs WHERE id = $1', flow_id)
    assert row is not None
    return row


async def _terminalise_run(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    status: str,
    *,
    finished_at: str = "clock_timestamp()",
) -> None:
    """Finish a run's rows without any engine door: the eager-seat-missed shape."""
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $2::"{schema}".job_status, '
        f"finished_at = {finished_at} WHERE id = $1",
        flow_id,
        status,
    )
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $2::"{schema}".job_status, '
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
        flow_id,
        status,
    )


# ── declaration, projection and refusals ────────────────────────────────


def test_the_run_level_hook_is_registered_with_its_own_kind_and_cohort() -> None:
    hook = _hook_workflow(fail=False)
    compiled = hook.compiled()

    effects = collect_terminal_effects(compiled)
    assert set(effects) == {RUN_TERMINAL_EFFECT_STEP_KEY}
    registered = effects[RUN_TERMINAL_EFFECT_STEP_KEY]
    assert registered.kind == "run_terminal"
    assert registered.effect is compiled.on_terminal

    from taskq.workflows._worker_execution import _workflow_cohorts

    cohorts, _caps = _workflow_cohorts(compiled)
    assert ("wf", "default") in cohorts
    assert (hook.effect_actor, hook.effect_queue) in cohorts, (
        "the boot projection must carry the hook's own cohort, or its job row "
        "stamps an actor no worker capacity backs"
    )


def test_static_hook_admission_terms_reach_boot_projection_and_run_binding() -> None:
    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.ratelimit.reservation import ConcurrencyReservation
    from taskq.ratelimit.token_bucket import TokenBucket
    from taskq.workflows._worker_execution import (
        collect_workflow_rate_limits,
        collect_workflow_reservations,
        project_workflow_actor_configs,
    )

    suffix = _suffix()
    bucket = TokenBucket(f"hook-rate-{suffix}", capacity=4, refill_per_second=1.0)
    reservation = ConcurrencyReservation(
        name=f"hook-reservation-{suffix}", slots=2, lease=timedelta(seconds=30)
    )

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None

    async def leaf(ctx: StepContext) -> _Out:
        return _Out()

    app = WorkflowApp()
    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(
            actor=f"hook-projected-{suffix}",
            queue=f"hook-projected-queue-{suffix}",
            rate_limits=(bucket,),
            reservations=(reservation,),
        ),
    )

    @app.workflow(f"hook_projected_flow_{suffix}", on_terminal=effect)
    def flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    project_workflow_actor_configs()
    registry = RateLimitRegistry()
    registered, unknown_rates = collect_workflow_rate_limits(registry)
    reservations, unknown_reservations = collect_workflow_reservations(registry)

    assert registered == [bucket.name]
    assert registry.get_rate_limit(bucket.name) is bucket
    assert unknown_rates == []
    assert [item.name for item in reservations] == [reservation.name]
    assert unknown_reservations == []

    from taskq.workflows._effects import run_terminal_binding_template

    binding = run_terminal_binding_template(effect)
    assert binding["rate_limits"] == [bucket.name]
    assert binding["reservations"] == [reservation.name]


@pytest.mark.parametrize(
    "declaration",
    [
        "on_terminal",
        "max_active_runs",
        "unique_for",
        "unique_states",
        "capture",
        "max_in_flight",
    ],
)
def test_a_second_compile_cannot_replace_producer_policy(declaration: str) -> None:
    """One registered name keeps one compiled execution and producer policy.

    A same-bodied second app must not silently add, remove, or rewrite the run's
    hook, admission cap, dedupe terms, capture policy, or max_in_flight bound
    for later spawns and executions.
    """
    from taskq.workflows._worker_execution import get_compiled_workflow, record_compiled
    from taskq.workflows.definitions import DuplicateWorkflowError

    hook = _hook_workflow(fail=False)
    compiled = hook.compiled()
    changed: dict[str, object] = {
        "on_terminal": None,
        "max_active_runs": 1,
        "unique_for": timedelta(minutes=5),
        "unique_states": ("failed",),
        "capture": "none",
        "max_in_flight": 7,
    }
    mutated = replace(compiled, **{declaration: changed[declaration]})

    with pytest.raises(DuplicateWorkflowError, match=hook.name):
        record_compiled(hook.name, mutated)

    assert get_compiled_workflow(hook.name) is compiled


def test_two_apps_cannot_shadow_capture_none_or_max_in_flight_via_get() -> None:
    """Recompiling the same workflow name and body map with a different
    capture policy or max_in_flight via a second WorkflowApp is refused loudly
    and preserves the first compiled graph."""
    from taskq.workflows._worker_execution import get_compiled_workflow
    from taskq.workflows.definitions import DuplicateWorkflowError

    wf_name = f"capture_shadow_{_suffix()}"

    async def work(ctx: StepContext) -> str:
        return "ok"

    app1 = WorkflowApp()

    @app1.workflow(wf_name, capture="none", max_in_flight=10)
    def flow1() -> Promise[str]:
        return build(step(work, key="work"))

    original = app1.get(wf_name)

    app2 = WorkflowApp()

    @app2.workflow(wf_name, capture="all", max_in_flight=10)
    def flow2() -> Promise[str]:
        return build(step(work, key="work"))

    with pytest.raises(DuplicateWorkflowError, match=wf_name):
        app2.get(wf_name)
    assert get_compiled_workflow(wf_name) is original

    app3 = WorkflowApp()

    @app3.workflow(wf_name, capture="none", max_in_flight=25)
    def flow3() -> Promise[str]:
        return build(step(work, key="work"))

    with pytest.raises(DuplicateWorkflowError, match=wf_name):
        app3.get(wf_name)
    assert get_compiled_workflow(wf_name) is original


def test_the_outcome_map_covers_the_state_machine_terminal_vocabulary() -> None:
    """The settlement's candidate window admits ``TERMINAL_STATUSES``; the event's
    outcome map must therefore be total over it, or a status added to the state
    machine crashes settlement mid-transaction instead of reporting a verdict."""
    from taskq.backend.statemachine import TERMINAL_STATUSES
    from taskq.workflows._effects import _RUN_TERMINAL_OUTCOMES

    assert set(_RUN_TERMINAL_OUTCOMES) == set(TERMINAL_STATUSES)
    assert set(_RUN_TERMINAL_OUTCOMES.values()) <= {"succeeded", "failed", "cancelled"}


def test_a_payload_keyed_rate_limit_is_refused_at_the_declaration_door() -> None:
    app = WorkflowApp()

    async def body(ctx: StepContext, event: RunTerminalEvent) -> None:  # pragma: no cover
        raise AssertionError("the declaration must be refused")

    effect = TerminalEffect(
        body=body,
        policy=ExecutionPolicy(
            actor="hook-keyed", queue="default", rate_limits=(_keyed_rate_limit(),)
        ),
    )
    with pytest.raises(WorkflowPolicyError, match="payload-keyed rate_limit"):

        @app.workflow(f"hook_keyed_rate_{_suffix()}", on_terminal=effect)
        def flow() -> Promise[object]:  # pragma: no cover
            raise AssertionError("the declaration must be refused")


def test_a_payload_keyed_reservation_is_refused_at_the_declaration_door() -> None:
    app = WorkflowApp()

    async def body(ctx: StepContext, event: RunTerminalEvent) -> None:  # pragma: no cover
        raise AssertionError("the declaration must be refused")

    effect = TerminalEffect(
        body=body,
        policy=ExecutionPolicy(
            actor="hook-keyed", queue="default", reservations=(_keyed_reservation(),)
        ),
    )
    with pytest.raises(WorkflowPolicyError, match="payload-keyed reservation"):

        @app.workflow(f"hook_keyed_reservation_{_suffix()}", on_terminal=effect)
        def flow() -> Promise[object]:  # pragma: no cover
            raise AssertionError("the declaration must be refused")


def test_a_finite_payload_keyed_reservation_is_refused_at_the_declaration_door() -> None:
    app = WorkflowApp()

    async def body(ctx: StepContext, event: RunTerminalEvent) -> None:  # pragma: no cover
        raise AssertionError("the declaration must be refused")

    effect = TerminalEffect(
        body=body,
        policy=ExecutionPolicy(
            actor="hook-keyed",
            queue="default",
            reservations=(
                FiniteReservationCohort(ref=_keyed_reservation(), keys=("acme", "globex")),
            ),
        ),
    )
    with pytest.raises(WorkflowPolicyError, match="payload-keyed reservation"):

        @app.workflow(f"hook_finite_keyed_{_suffix()}", on_terminal=effect)
        def flow() -> Promise[object]:  # pragma: no cover
            raise AssertionError("the declaration must be refused")


def test_the_compile_reproves_the_keyed_refusal_from_the_graph() -> None:
    """``CompiledWorkflow`` is publicly mutable, so the rule is re-proved."""
    hook = _hook_workflow(fail=False)
    compiled = hook.compiled()
    poisoned = TerminalEffect(
        body=compiled.on_terminal.body,
        policy=ExecutionPolicy(
            actor=hook.effect_actor,
            queue=hook.effect_queue,
            reservations=(_keyed_reservation(),),
        ),
    )
    mutated = replace(compiled, on_terminal=poisoned)
    with pytest.raises(WorkflowValidationError, match="E25-run-terminal-effect"):
        mutated.validate()


def test_the_hook_body_must_declare_a_run_terminal_event() -> None:
    app = WorkflowApp()
    name = f"hook_wrong_event_{_suffix()}"

    async def wrong_event(ctx: StepContext, event: ExhaustionEvent) -> None:  # pragma: no cover
        raise AssertionError("unreachable — the compile refuses the signature")

    effect = TerminalEffect(
        body=wrong_event,
        policy=ExecutionPolicy(actor="hook-wrong-event", queue="default"),
    )

    @app.workflow(name, on_terminal=effect)
    def flow() -> Promise[object]:
        async def leaf(ctx: StepContext) -> _Out:
            return _Out()

        return build(step(leaf, key="leaf"))

    with pytest.raises(WorkflowValidationError, match="RunTerminalEvent"):
        app.get(name)


# ── capability floors ───────────────────────────────────────────────────


async def test_create_flow_stamps_the_binding_and_the_schema_floor(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)

    claim = await runner.create_flow(identity_key="acct-7")
    root = await _root(wf_conn, wf_schema, claim.flow_id)
    metadata = _meta(root)
    assert metadata[WF_ON_TERMINAL_PENDING_KEY] is True
    template = cast("dict[str, Any]", metadata[WF_ON_TERMINAL_KEY])
    assert template["step_key"] == RUN_TERMINAL_EFFECT_STEP_KEY
    assert template["actor"] == hook.effect_actor
    assert template["queue"] == hook.effect_queue
    assert template["priority"] == 7
    assert template["start_to_close_s"] == 5.0
    assert template.get("payload") is None
    assert "wf_effect_key" not in template, (
        "the effect key names one incarnation, so it cannot be stamped before "
        "the run's epoch is settled"
    )
    assert root["required_worker_schema"] == RUN_TERMINAL_HOOK_SCHEMA == 4
    assert claim.required_worker_schema == RUN_TERMINAL_HOOK_SCHEMA
    node_schemas = await wf_conn.fetch(
        f'SELECT required_worker_schema FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
        claim.flow_id,
    )
    assert [row["required_worker_schema"] for row in node_schemas] == [RUN_TERMINAL_HOOK_SCHEMA]


async def test_unrelated_features_keep_their_own_schema_floors(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The floor is derived from what the run declares, not the crate maximum.

    The ``on_exhaustion``-only workflow is composed the way a chain step's
    ``RetrySpec.on_exhaustion`` composes it: the compile resolves the step's own
    retry spec from the declaration, so attaching one to a compiled node's
    resolved policy is the same fact the authoring surface produces.
    """
    suffix = _suffix()

    async def effect_body(ctx: StepContext, event: ExhaustionEvent) -> None:  # pragma: no cover
        raise AssertionError("unreachable")

    async def leaf(ctx: StepContext) -> _Out:
        return _Out()

    effect = TerminalEffect(
        body=effect_body, policy=ExecutionPolicy(actor=f"exhaust-{suffix}", queue="default")
    )
    exhaustion_app = WorkflowApp()

    @exhaustion_app.workflow(f"floor_exhaustion_{suffix}")
    def exhaustion_flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    exhaustion_compiled = exhaustion_app.get(f"floor_exhaustion_{suffix}")
    node = exhaustion_compiled.nodes["leaf"]
    patched = replace(
        exhaustion_compiled,
        nodes={
            **exhaustion_compiled.nodes,
            "leaf": replace(
                node,
                execution_policy=resolve_execution_policy(
                    step_policy=ExecutionPolicy(
                        actor="wf",
                        retry=RetrySpec(
                            policy=RetryPolicy(max_attempts=1, jitter=0), on_exhaustion=effect
                        ),
                    ),
                    compatibility_actor="wf",
                    compatibility_queue="default",
                ),
            ),
        },
    )

    reserved_app = WorkflowApp()

    @reserved_app.workflow(f"floor_reservations_{suffix}", run_reservations=("floor-bucket",))
    def reserved_flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    hook = _hook_workflow(fail=False)

    exhaustion = FlowRunner(patched, wf_pool, wf_schema)
    reserved = FlowRunner(reserved_app.get(f"floor_reservations_{suffix}"), wf_pool, wf_schema)
    hooked = FlowRunner(hook.compiled(), wf_pool, wf_schema)

    exhaustion_claim = await exhaustion.create_flow()
    reserved_claim = await reserved.create_flow()
    hooked_claim = await hooked.create_flow()

    assert exhaustion_claim.required_worker_schema == TERMINAL_EFFECTS_SCHEMA == 2
    assert reserved_claim.required_worker_schema == RUN_RESERVATIONS_SCHEMA == 3
    assert hooked_claim.required_worker_schema == RUN_TERMINAL_HOOK_SCHEMA

    # These runs are never driven; finishing their rows keeps the module's queue
    # free of claimable leftovers for the tests that drive real claims.
    for claim in (exhaustion_claim, reserved_claim, hooked_claim):
        await _terminalise_run(wf_conn, wf_schema, claim.flow_id, "succeeded")


async def test_a_schema_three_worker_cannot_claim_a_hooked_run(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """A pre-4 worker knows nothing of the hook, so the claim trigger refuses it."""
    hook = _hook_workflow(fail=False)
    runner, _runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    legacy_worker = await register_worker(
        wf_pool,
        WorkerSettings.load_from_dict({"TASKQ_PG_DSN": pg_dsn, "TASKQ_SCHEMA_NAME": wf_schema}),
        workflow_execution=True,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".workers SET metadata = jsonb_set('
        "metadata, '{workflow_execution_schema}', '3'::jsonb) WHERE id = $1",
        legacy_worker,
    )

    with pytest.raises(asyncpg.PostgresError) as refusal:
        await dispatch_batch(
            wf_conn,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
            queues=["default"],
            limit_n=1,
            worker_id=JobId(legacy_worker),
            lock_lease=timedelta(seconds=30),
        )
    assert refusal.value.sqlstate == WORKER_CAPABILITY_SQLSTATE
    assert ">= 4" in str(refusal.value)
    assert isinstance(postgres_capability_error(refusal.value), WorkflowWorkerCapabilityError)
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, attempt, locked_by_worker FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        claim.flow_id,
    )
    assert row is not None
    assert (row["status"], row["attempt"], row["locked_by_worker"]) == ("pending", 0, None)

    # A schema-4 worker claims and runs the very same run.
    assert await _run_one(wf_pool, wf_schema, workers[0], runner, expected_step="leaf")


# ── settlement ──────────────────────────────────────────────────────────


async def test_ordinary_success_settles_eagerly_and_delivers_a_validated_event(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(fail=False)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow(identity_key="acct-7")

    assert (
        await _run_one(wf_pool, wf_schema, workers[0], runners[0], expected_step="leaf")
        == "succeeded"
    )

    # The claim tail's eager drain seat settled the hook; no sweep tick ran.
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1, "exactly one intent per (flow_id, run_epoch)"
    intent = intents[0]
    assert intent["consumer_step_key"] == RUN_TERMINAL_EFFECT_STEP_KEY
    assert intent["delivered"] is True, (
        "the eager seat drains the intent it wrote, so the body runs without a leader tick"
    )
    bindings = _doc(intent["bindings"])
    assert bindings["wf_effect_key"] == run_terminal_effect_key(flow_id=claim.flow_id, run_epoch=1)
    assert bindings["actor"] == hook.effect_actor
    assert bindings["priority"] == 7 and bindings["start_to_close_s"] == 5.0
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)

    jobs = await wf_conn.fetch(
        f"SELECT id, actor, queue, priority, max_attempts, start_to_close, metadata, "
        "required_worker_schema "
        f'FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
        claim.flow_id,
        RUN_TERMINAL_EFFECT_STEP_KEY,
    )
    assert len(jobs) == 1
    job = jobs[0]
    assert job["actor"] == hook.effect_actor and job["queue"] == hook.effect_queue
    assert job["priority"] == 7
    assert job["max_attempts"] == 2
    assert job["start_to_close"] == timedelta(seconds=5)
    assert job["required_worker_schema"] == RUN_TERMINAL_HOOK_SCHEMA
    assert _meta(job)["wf_after_terminal_effect"] is True

    assert await _run_hook(wf_pool, wf_schema, workers[0], runners[0], hook) == "succeeded"
    assert len(hook.received) == 1
    event = hook.received[0]
    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert event.flow_id == claim.flow_id
    assert event.flow_name == hook.name
    assert event.run_key == str(root["idempotency_key"])
    assert event.identity_key == "acct-7"
    assert event.outcome == "succeeded"
    assert event.run_epoch == 1
    assert event.error is None
    assert event.failed_node_key is None
    assert event.terminal_node_key == "leaf"
    assert event.started_at.timestamp() == root["created_at"].timestamp()
    assert event.finished_at.timestamp() == root["finished_at"].timestamp()
    with pytest.raises(ValueError, match="frozen"):
        event.outcome = "failed"  # type: ignore[misc]  # Why: the runtime frozen-model guard is the contract under test.


def test_an_empty_workflow_name_is_refused_at_declaration() -> None:
    """A nameless workflow cannot resolve its body or settle its run hook.

    Refuse it at the declaration boundary instead of letting create stamp an
    anonymous root that body resolution and terminal settlement both skip.
    """
    app = WorkflowApp()

    async def on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
        return None

    effect = TerminalEffect(
        body=on_terminal,
        policy=ExecutionPolicy(actor="hook-empty-name", queue="default"),
    )
    with pytest.raises(ValueError, match="workflow name must be a non-empty string"):

        @app.workflow("", on_terminal=effect)
        def flow() -> Promise[object]:  # pragma: no cover
            raise AssertionError("the nameless declaration must be refused")

    assert not app.has("")


async def test_gated_failure_settles_and_drains_without_a_backstop_tick(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """The fail-closed cascade's root flip owns an eager delivery too."""
    hook = _hook_workflow(fail=True, with_consumer=True)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    assert (
        await _run_one(wf_pool, wf_schema, workers[0], runners[0], expected_step="leaf")
        == "laddered"
    )
    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "failed"
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1
    assert intents[0]["delivered"] is True
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
            claim.flow_id,
            RUN_TERMINAL_EFFECT_STEP_KEY,
        )
        == 1
    )


async def test_loop_exhaustion_settles_and_drains_without_a_backstop_tick(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """The single-loop exhaust door drains its hook, not only emit waiters."""
    hook = _loop_hook_workflow()
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    await _run_one(wf_pool, wf_schema, workers[0], runners[0], expected_step="counter")

    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "failed"
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1
    assert intents[0]["delivered"] is True


async def test_batch_loop_exhaustion_settles_and_drains_without_another_tick(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    from taskq.workflows._sweep import sweep_loop_budget

    hook = _loop_hook_workflow()
    runner, _runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    claimed = await _claim(
        wf_pool, wf_schema, workers[0], queues=["default"], expected_step="counter"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
        "lock_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
        claimed["id"],
        json.dumps({"kind": "loop", "iteration": 1, "max_iterations": 1}),
    )

    assert await sweep_loop_budget(wf_pool, runner.wsql) == 1

    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "failed"
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1
    assert intents[0]["delivered"] is True


async def test_nodeless_root_reap_settles_and_drains_without_another_tick(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    from taskq.workflows._sweep import reap_nodeless_roots

    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    await wf_conn.execute(
        f'DELETE FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
        claim.flow_id,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET created_at = clock_timestamp() - interval '1 hour' WHERE id = $1",
        claim.flow_id,
    )

    assert await reap_nodeless_roots(wf_pool, runner.wsql, grace_s=0) == 1

    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert (root["status"], root["error_class"]) == ("failed", "NodelessRunReaped")
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1
    assert intents[0]["delivered"] is True


async def test_settlement_waits_for_every_ordinary_node(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(two_steps=True, fail=False)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    first = await _claim(wf_pool, wf_schema, workers[0], queues=["default"], expected_step="leaf")
    await runners[0].run_fleet_claimed_step(
        claim.flow_id,
        first,
        attempt=int(first["attempt"]),
        claim_epoch=int(first["claim_epoch"]),
        cancel_state=None,
    )
    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "running"
    assert await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    assert await _intents(wf_conn, wf_schema, claim.flow_id) == []

    assert (
        await _run_one(wf_pool, wf_schema, workers[0], runners[0], expected_step="other")
        == "succeeded"
    )
    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "succeeded"
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    assert len(await _intents(wf_conn, wf_schema, claim.flow_id)) == 1


async def test_a_failed_run_settles_with_the_failure_on_its_event(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(fail=True)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    assert (
        await _run_one(wf_pool, wf_schema, workers[0], runners[0], expected_step="leaf")
        == "laddered"
    )
    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "failed"
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    assert len(await _intents(wf_conn, wf_schema, claim.flow_id)) == 1

    assert await _run_hook(wf_pool, wf_schema, workers[0], runners[0], hook) == "succeeded"
    assert len(hook.received) == 1
    event = hook.received[0]
    assert event.outcome == "failed"
    assert event.failed_node_key == "leaf"
    assert event.terminal_node_key == "leaf"
    assert event.error is not None
    # The event carries the ROOT's terminal cause, not the node's own class:
    # the derivation stamps the unabsorbed-failure verdict on the run, and the
    # failing node is named by ``failed_node_key``.
    assert event.error.error_class == "UnabsorbedNodeFailure"


async def test_a_crashed_node_is_named_on_the_failed_run_event(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """Crash/abandon terminals belong to the derivation's failure class."""
    hook = _hook_workflow(fail=False)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "error_class = 'WorkerCrashedError', error_message = 'worker lease exhausted', "
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        claim.flow_id,
        "crashed",
    )

    await runner.tick(claim.flow_id, execute=False)
    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "failed"
    assert await _run_hook(wf_pool, wf_schema, workers[0], runners[0], hook) == "succeeded"

    assert len(hook.received) == 1
    event = hook.received[0]
    assert event.outcome == "failed"
    assert event.failed_node_key == "leaf"
    assert event.terminal_node_key == "leaf"


async def test_a_cancelled_run_settles_when_its_last_body_unwinds(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """The final cooperative unwind is the cancel's own drain seat."""
    from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim

    hook = _hook_workflow(fail=False)
    runner, _runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    # Claim the leaf but leave it running: the run has a live body.
    claimed = await _claim(wf_pool, wf_schema, workers[0], queues=["default"], expected_step="leaf")
    await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=claim.flow_id, reason="test")
    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert root["status"] == "cancelled"
    assert await _hook_pending(wf_conn, wf_schema, claim.flow_id), (
        "a still-running body is live ordinary work: the hook must withhold"
    )
    assert await _intents(wf_conn, wf_schema, claim.flow_id) == []

    await terminalize_operator_cancelled_claim(
        wf_pool,
        schema=wf_schema,
        worker_id=workers[0],
        job_id=JobId(claimed["id"]),
        attempt=int(claimed["attempt"]),
        claim_epoch=int(claimed["claim_epoch"]),
    )
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1
    assert _doc(intents[0]["bindings"])["payload"]["outcome"] == "cancelled"


async def test_a_post_commit_delivery_fault_does_not_fail_a_committed_cancel(
    wf_pool: asyncpg.Pool,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import taskq.workflows._sweep as workflow_sweep

    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    async def failed_delivery(*_args: object, **_kwargs: object) -> int:
        raise asyncpg.InterfaceError("injected post-commit delivery fault")

    with monkeypatch.context() as isolated:
        isolated.setattr(workflow_sweep, "drain_outbox", failed_delivery)
        assert (
            await cancel_workflow_run(
                wf_pool, schema=wf_schema, flow_id=claim.flow_id, reason="test"
            )
            == 1
        )

    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert root["status"] == "cancelled"
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1 and intents[0]["delivered"] is False

    await runner.tick(claim.flow_id, execute=False)
    assert (await _intents(wf_conn, wf_schema, claim.flow_id))[0]["delivered"] is True


async def test_a_starved_pool_bounds_the_post_commit_delivery(
    wf_pool: asyncpg.Pool,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """A committed door never parks on delivery: the deadline fires, the intent survives.

    Pool exhaustion is the deterministic shape of the hazard: every connection
    is checked out, so the delivery's checkout can never complete. The door that
    settled already committed, so the only correct outcome is a bounded return
    with the intent still in ``wf_outbox`` for the leader's drain.
    """
    import structlog.testing

    from taskq.workflows._effects import deliver_settled_terminal_intents
    from taskq.workflows._sweep import drain_outbox

    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    wsql = render_workflow_sql(wf_schema)
    await _terminalise_run(wf_conn, wf_schema, claim.flow_id, "cancelled")
    # The batch backstop is the door that writes an intent WITHOUT delivering it.
    assert await settle_terminal_hooks(wf_pool, wsql) == 1
    assert (await _intents(wf_conn, wf_schema, claim.flow_id))[0]["delivered"] is False

    starved = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)
    try:
        # Hold the pool's only connection for the delivery's whole attempt, so
        # its checkout can never complete. The context manager releases it on
        # every path: a hang here would be a worse failure than the deadline
        # this test exists to prove.
        async with starved.acquire():
            started = asyncio.get_running_loop().time()
            with structlog.testing.capture_logs() as captured:
                # A regression must fail this test, not park it until the
                # repository-wide pytest timeout fires.
                async with asyncio.timeout(3.0):
                    await deliver_settled_terminal_intents(starved, wsql, timeout=0.2)
            elapsed = asyncio.get_running_loop().time() - started
    finally:
        await starved.close()

    assert elapsed < 3.0, f"the delivery deadline did not bound the wait ({elapsed:.2f}s)"
    assert any(entry.get("event") == "wf-terminal-hook-delivery-failed" for entry in captured), (
        captured
    )
    assert (await _intents(wf_conn, wf_schema, claim.flow_id))[0]["delivered"] is False, (
        "a timed-out delivery must leave the intent for the leader, not consume it"
    )

    # The durable backstop delivers the intent the bounded door left behind.
    assert await drain_outbox(wf_pool, wsql) >= 1
    assert (await _intents(wf_conn, wf_schema, claim.flow_id))[0]["delivered"] is True
    assert await _hook_jobs(wf_conn, wf_schema, claim.flow_id, hook.effect_queue) == 1


async def test_a_resolved_blocked_row_does_not_hold_the_hook(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """A ``failed_parent`` stamp is a RESOLVED row: nothing will ever pick it up.

    The settlement gate reads the derivation's own liveness leg, so a run the
    derivation rightly terminal-failed still settles its hook instead of being
    held forever (and, with the retention hold-back, kept forever).
    """
    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "error_class = 'UnabsorbedNodeFailure', finished_at = clock_timestamp() "
        "WHERE id = $1",
        claim.flow_id,
        "failed",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        claim.flow_id,
        "failed",
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, step_key, status, "
        "metadata, fairness_key, deps_pending) VALUES ($1, 'wf', $3, '{}', 3, 'transient', "
        "'blocked.join', 'pending', $2::jsonb, $4, 0)",
        new_uuid(),
        json.dumps({"flow_id": str(claim.flow_id), "blocking_reason": "failed_parent"}),
        f"held-{_suffix()}",
        str(claim.flow_id),
    )

    assert await settle_terminal_hooks(wf_pool, render_workflow_sql(wf_schema)) == 1
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)


async def test_post_terminal_obligation_rows_never_hold_the_hook(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """A running effect leaf or loop escalation row is not ordinary work.

    Both families run AFTER the run by construction, so the quiescence gate must
    exclude them from the ``running`` branch too — not only from the
    pending/scheduled one. A gate that let an in-flight post-terminal obligation
    hold the hook would delay the run's verdict behind unrelated work.
    """
    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "error_class = 'UnabsorbedNodeFailure', finished_at = clock_timestamp() "
        "WHERE id = $1",
        claim.flow_id,
        "failed",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        claim.flow_id,
        "failed",
    )
    # Two in-flight post-terminal obligations, parked off the dispatched queues:
    # a running on_exhaustion effect leaf and a running loop escalation row.
    parked_queue = f"held-{_suffix()}"
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, step_key, status, metadata, "
        "fairness_key) VALUES ($1, 'wf', $2, '{}', 3, 'transient', "
        "'leaf.__on_exhaustion', 'running', $3::jsonb, $4)",
        new_uuid(),
        parked_queue,
        json.dumps({"flow_id": str(claim.flow_id), "wf_after_terminal_effect": True}),
        str(claim.flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, step_key, status, metadata, "
        "fairness_key) VALUES ($1, 'wf', $2, '{}', 3, 'transient', "
        "'loop.escalation', 'running', $3::jsonb, $4)",
        new_uuid(),
        parked_queue,
        json.dumps({"flow_id": str(claim.flow_id)}),
        str(claim.flow_id),
    )

    assert await settle_terminal_hooks(wf_pool, render_workflow_sql(wf_schema)) == 1
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)


# ── reopen / epoch separation ───────────────────────────────────────────


async def test_a_reopen_settles_the_prior_epoch_and_re_arms_the_next(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(fail=True)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    # Epoch 1 fails and settles its own hook. Its delivery is then made to
    # FAIL, so the epoch-1 effect leaf is the run's newest terminal row when
    # epoch 2 settles — the trap the ordinary-member exclusion exists for.
    await _run_one(wf_pool, wf_schema, workers[0], runners[0], expected_step="leaf")
    assert (await _root(wf_conn, wf_schema, claim.flow_id))["status"] == "failed"
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    assert len(await _intents(wf_conn, wf_schema, claim.flow_id)) == 1
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "finished_at = clock_timestamp() + interval '1 hour' "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $3",
        claim.flow_id,
        "failed",
        RUN_TERMINAL_EFFECT_STEP_KEY,
    )

    granted = await retry_workflow_node(
        wf_pool, schema=wf_schema, flow_id=claim.flow_id, node_key="leaf"
    )
    assert granted == 1
    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert (root["status"], root["run_epoch"]) == ("running", 2)
    assert await _hook_pending(wf_conn, wf_schema, claim.flow_id), (
        "the reopened incarnation owes its own delivery"
    )

    # Epoch 2 settles a second, distinct intent.
    await _run_one(wf_pool, wf_schema, workers[0], runners[0], expected_step="leaf")
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 2
    epoch_two = _doc(intents[1]["bindings"])["payload"]
    assert epoch_two["run_epoch"] == 2
    assert epoch_two["failed_node_key"] == "leaf", (
        "the epoch-1 effect leaf shares the run's flow link; the event must name a graph node"
    )
    assert epoch_two["terminal_node_key"] == "leaf"
    epochs = [_doc(intent["bindings"])["payload"]["run_epoch"] for intent in intents]
    assert sorted(epochs) == [1, 2]
    keys = {_doc(intent["bindings"])["wf_effect_key"] for intent in intents}
    assert keys == {
        run_terminal_effect_key(flow_id=claim.flow_id, run_epoch=1),
        run_terminal_effect_key(flow_id=claim.flow_id, run_epoch=2),
    }


async def test_a_no_op_retry_still_delivers_the_prior_epoch_it_settles(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """Finding no resumable node does not defer the epoch the retry settled."""
    hook = _hook_workflow(fail=False)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    await _terminalise_run(wf_conn, wf_schema, claim.flow_id, "failed")

    granted = await retry_workflow_node(
        wf_pool, schema=wf_schema, flow_id=claim.flow_id, node_key="missing"
    )

    assert granted == 0
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1
    assert intents[0]["delivered"] is True
    assert await _run_hook(wf_pool, wf_schema, workers[0], runners[0], hook) == "succeeded"


async def test_an_effect_only_retry_never_reopens_the_run(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(fail=True)
    runner, _runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    await _run_one(wf_pool, wf_schema, workers[0], runner, expected_step="leaf")
    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert (root["status"], root["run_epoch"]) == ("failed", 1)

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $3",
        claim.flow_id,
        "failed",
        RUN_TERMINAL_EFFECT_STEP_KEY,
    )
    granted = await retry_workflow_node(
        wf_pool,
        schema=wf_schema,
        flow_id=claim.flow_id,
        node_key=RUN_TERMINAL_EFFECT_STEP_KEY,
    )
    assert granted == 1
    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert (root["status"], root["run_epoch"]) == ("failed", 1), (
        "an effect-only retry must not reopen the run or advance its epoch"
    )
    # The re-armed leaf is due again; park it off the dispatched queues.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $3",
        claim.flow_id,
        "succeeded",
        RUN_TERMINAL_EFFECT_STEP_KEY,
    )


async def test_a_reopen_refuses_while_the_prior_epoch_cannot_settle(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """An unsettleable prior epoch fails the reopen instead of being abandoned."""
    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()

    # A terminal root whose hook cannot settle because a live body remains.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "error_class = 'UnabsorbedNodeFailure', finished_at = clock_timestamp() "
        "WHERE id = $1",
        claim.flow_id,
        "failed",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
        claim.flow_id,
        "failed",
    )
    # A live ordinary body, parked on a queue this module never dispatches so it
    # cannot leak into a sibling test's claim.
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, step_key, status, "
        "metadata, fairness_key) VALUES ($1, 'wf', $3, '{}', 3, 'transient', "
        "'peer', 'running', $2::jsonb, $4)",
        new_uuid(),
        json.dumps({"flow_id": str(claim.flow_id)}),
        f"held-{_suffix()}",
        str(claim.flow_id),
    )

    with pytest.raises(WorkflowRunError, match="on_terminal hook"):
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=claim.flow_id, node_key="leaf")
    root = await _root(wf_conn, wf_schema, claim.flow_id)
    assert (root["status"], root["run_epoch"]) == ("failed", 1), (
        "the refused reopen rolls back with its CAS: the epoch is never abandoned"
    )
    assert await _hook_pending(wf_conn, wf_schema, claim.flow_id)


# ── the isolated backstop ───────────────────────────────────────────────


async def test_the_backstop_settles_a_run_with_no_workflow_registry(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    from taskq.workflows._worker_execution import reset_app_registry_for_tests

    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    wsql = render_workflow_sql(wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET trace_id = $2 WHERE id = $1',
        claim.flow_id,
        "hook-root-trace",
    )

    # The eager seat was missed: the graph finished, the root terminalised, and
    # the settlement marker is still set.
    await _terminalise_run(wf_conn, wf_schema, claim.flow_id, "succeeded")
    reset_app_registry_for_tests()

    assert await settle_terminal_hooks(wf_pool, wsql) == 1
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    intents = await _intents(wf_conn, wf_schema, claim.flow_id)
    assert len(intents) == 1
    payload = _doc(intents[0]["bindings"])["payload"]
    assert payload["outcome"] == "succeeded"
    assert payload["trace_id"] == "hook-root-trace"


async def test_concurrent_backstops_create_one_intent_for_the_epoch(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    """Competing settlement doors never duplicate an incarnation's hook."""
    from taskq.workflows._sweep import drain_outbox

    hook = _hook_workflow(fail=False)
    runner, runners, workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    await _terminalise_run(wf_conn, wf_schema, claim.flow_id, "succeeded")
    wsql = render_workflow_sql(wf_schema)

    settled = await asyncio.gather(
        *(settle_terminal_hooks(wf_pool, wsql, acquire_timeout=2.0) for _ in range(4))
    )

    assert sum(settled) == 1
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    assert len(await _intents(wf_conn, wf_schema, claim.flow_id)) == 1
    assert await drain_outbox(wf_pool, wsql) == 1
    assert await _hook_jobs(wf_conn, wf_schema, claim.flow_id, hook.effect_queue) == 1
    assert await _run_hook(wf_pool, wf_schema, workers[0], runners[0], hook) == "succeeded"


async def test_the_backstop_batch_is_bounded_and_index_served(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claims = [await runner.create_flow() for _ in range(3)]
    wsql = render_workflow_sql(wf_schema)
    for claim in claims:
        await _terminalise_run(wf_conn, wf_schema, claim.flow_id, "succeeded")

    # One bounded batch of two leaves the third for the next pass.
    assert await settle_terminal_hooks(wf_pool, wsql, batch_size=2) == 2
    assert await settle_terminal_hooks(wf_pool, wsql, batch_size=2) == 1
    assert await settle_terminal_hooks(wf_pool, wsql, batch_size=2) == 0

    plan = "\n".join(
        str(row["QUERY PLAN"])
        for row in await wf_conn.fetch(
            "EXPLAIN (ANALYZE, BUFFERS) "
            + render(RUN_TERMINAL_HOOKS_BATCH_SQL, wf_schema, subs=RUN_TERMINAL_HOOK_SUBS),
            10,
        )
    )
    assert "Index Scan using jobs_wf_on_terminal_pending_idx on jobs r" in plan, (
        "the backstop batch is not served by the unsettled-root partial index:\n" + plan
    )
    # The batch is bounded by the LIMIT, so nothing the anti-join probes runs
    # over the whole estate: every whole-table scan in the plan is unexecuted.
    whole_table_scans = [line for line in plan.splitlines() if "Seq Scan on" in line]
    assert all("never executed" in line for line in whole_table_scans), plan


async def test_flow_runner_tick_settles_an_unsettled_root(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    await _terminalise_run(wf_conn, wf_schema, claim.flow_id, "succeeded")

    await runner.tick(claim.flow_id, execute=False)
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)
    assert len(await _intents(wf_conn, wf_schema, claim.flow_id)) == 1


# ── retention hold-back ─────────────────────────────────────────────────


async def test_retention_holds_an_unsettled_root_and_releases_it_once_settled(
    wf_pool: asyncpg.Pool, wf_conn: asyncpg.Connection, wf_schema: str, pg_dsn: str
) -> None:
    from taskq.worker._leader_shared import _ARCHIVE_CANDIDATE_SQL

    hook = _hook_workflow(fail=False)
    runner, _runners, _workers = await _prepare(wf_pool, wf_schema, pg_dsn, hook)
    claim = await runner.create_flow()
    await _terminalise_run(
        wf_conn,
        wf_schema,
        claim.flow_id,
        "succeeded",
        finished_at="clock_timestamp() - interval '40 days'",
    )

    async def candidates() -> set[Any]:
        rows = await wf_conn.fetch(
            _ARCHIVE_CANDIDATE_SQL.format(schema=wf_schema),
            "succeeded",
            timedelta(days=30),
            100,
        )
        return {row["id"] for row in rows}

    assert claim.flow_id not in await candidates(), (
        "an unsettled terminal root carries live evidence: retention must hold it"
    )

    wsql = render_workflow_sql(wf_schema)
    assert await settle_terminal_hooks(wf_pool, wsql) == 1
    assert not await _hook_pending(wf_conn, wf_schema, claim.flow_id)

    # The delivery the settlement wrote is itself live work: the undelivered
    # intent holds the root, and so does the consumer row it materializes until
    # that row finishes. Drain it, then finish the hook, and the root's hold is
    # gone — settlement is what released the hook's own leg.
    from taskq.workflows._sweep import drain_outbox

    assert await drain_outbox(wf_pool, wsql) == 1
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2::"{wf_schema}".job_status, '
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $3",
        claim.flow_id,
        "succeeded",
        RUN_TERMINAL_EFFECT_STEP_KEY,
    )
    assert claim.flow_id in await candidates(), (
        "settlement strips the marker, which releases the root to retention"
    )
