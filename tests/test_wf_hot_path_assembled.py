# ruff: noqa: S608  # Why: every query's schema identifier comes from the settings boundary the fixtures validated; every value is $-bound.
"""The assembled workflow hot path, proved end to end against real PostgreSQL.

The four hot-path optimization slices are each pinned in isolation by their
own suite. This module exists for what only the ASSEMBLED system can prove:
one real worker composition — ``open_worker_deps`` boot (a 4-connection
``dispatcher_pool``, a ``max_concurrency``-sized ``worker_pool``, the real
heartbeat loop), the boot projection's cohort sync, a capability-stamped
worker row, the production claim round (``dispatch_batch``) and the
production execution door (``_dispatch_flow_job`` → ``execute_flow_job``) —
serving real workflows, with the leader belt's arms (the lease reclaim and
the workflow sweeps) running between claim rounds, and the observability
consumers attached:

* **concurrent fan-out without pool starvation** — eight map steps hold a
  worker-pool connection across a barrier: the last body cannot start until
  the seven before it hold theirs. On a 4-connection dispatcher pool the
  fifth could never start; the door's worker-pool admission is what lets
  all eight bodies run concurrently. The barrier releases the moment the
  eighth body arrives — the proof is the concurrency, never a clock.
* **deploy-drift stamps and the step cache** — every body row carries its
  body's ``code_version``, identical across two runs of the same app (the
  memoized hash is deterministic), and the second run's ``cache=True`` step
  is served from ``wf_step_cache`` (the ``wf_cache_hit`` receipt) with the
  consumer still decoding the cached value.
* **child-flow spawning** — the parent's body gets the child's typed result
  through the same fleet door, the child's own rows terminal.
* **bounded emit** — a paged ``chain_source`` source emits through
  ``ctx.emit_batch``; the records run the chain to ``DONE`` (concurrently —
  the fleet serves them as they land); the emit preflight's five-carrier
  catalog read is paid per connection scope, never per step (counted on the
  worker pool's own statements).
* **the progress push beside the run** — a ``ProgressListener`` on an
  unrelated flow hears nothing from the active run while the active run's
  own listener receives its updates.
* **the idle waiter** — a ``FlowRunner.drive(execute=False)`` waiter (the
  orchestration-only consumer) observes the run's terminal promptly when
  the fleet finishes the work. The backoff's own pass-rate contract is
  pinned by ``test_wf_runner_pins``; this module proves the waiter beside
  the real fleet.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import json
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
from pydantic import BaseModel

from taskq.backend._protocol import JobId
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.settings import make_integration_settings_dict
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.heartbeat import heartbeat_loop
from taskq.worker.run import _dispatch_flow_job, register_worker
from taskq.worker.startup import sync_actor_config
from taskq.workflows import (
    Chain,
    ChildCancelled,
    ChildFailed,
    ChildOk,
    Expired,
    FlowRunner,
    ProgressListener,
    ProgressUpdated,
    Promise,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    map_source,
    step,
)
from taskq.workflows import _worker_execution as wf_seam
from taskq.workflows._capability import reset_emit_capability_cache
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import drain_outbox, sweep_hold_stamps, sweep_join_rederive
from taskq.workflows._types import _MAP_INDEX_SCHEMA_SQL
from taskq.workflows.api._hitl import (
    sweep_child_joins,
    sweep_due_timers,
    sweep_expired_signals,
)
from taskq.workflows.chain import DONE, Route, chain_start
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration

#: The fleet dispatches one queue: every cohort the projection stamps this
#: app's steps onto (the default placement).
_QUEUE = "default"
_BATCH_LIMIT = 16
_DISPATCH_LEASE = timedelta(seconds=30)
_TERMINAL_STATUSES = ("succeeded", "failed", "cancelled")

#: The scenario's own knobs: a 4-connection dispatcher pool against
#: ``max_concurrency=8`` — the pre-relief starvation shape.
_DISPATCHER_POOL_SIZE = 4
_MAX_CONCURRENCY = 8
_WORKER_POOL_SIZE = int(_MAX_CONCURRENCY * 1.5)

_FAN_COUNT = 8

_HOT_FLOW = "assembled_hot_path_fan_flow"
_CHILD_FLOW = "assembled_hot_path_child_flow"
_BYSTANDER_FLOW = "assembled_hot_path_bystander_flow"
_EMIT_FLOW = "assembled_hot_path_emit_flow"
_STUCK_FLOW = "assembled_hot_path_stuck_flow"

# More records than _WORKER_POOL_SIZE so connection reuse across emit
# preflight sites is guaranteed by pigeonhole rather than timing.
_PAGES: tuple[tuple[int, ...], ...] = (
    (0, 1, 2, 3, 4, 5, 6, 7),
    (8, 9, 10, 11, 12, 13, 14, 15),
)


# ── the apps' bodies (module level: the compile's hint resolution reads
#    the defining globals) ──────────────────────────────────────────────


class FanParams(BaseModel):
    count: int


class FanItem(BaseModel):
    index: int


class AssembledReport(BaseModel):
    fan: list[int]
    child_findings: list[str]
    lookup: str


class ChildProbe(BaseModel):
    doc_id: str


class ChildReport(BaseModel):
    findings: list[str]


_FAN_STARTED: set[int] = set()
_FAN_RELEASE = asyncio.Event()
_FAN_RESULTS: list[int] = []
_RECORDS: list[int] = []
_STUCK_STARTED = asyncio.Event()
_STUCK_RELEASE = asyncio.Event()


def _reset_scenario_bodies() -> None:
    """A fresh barrier and fresh observation ledgers for the next run."""
    global _FAN_RELEASE
    _FAN_STARTED.clear()
    _FAN_RESULTS.clear()
    _RECORDS.clear()
    _FAN_RELEASE = asyncio.Event()  # pyright: ignore[reportConstantRedefinition]  # Why: the barrier is per-run state; the reset is the run's own seam.


async def _fan_source(ctx: StepContext, params: FanParams) -> list[FanItem]:
    return [FanItem(index=index) for index in range(params.count)]


async def _fan_item(ctx: StepContext, item: FanItem) -> int:
    """One fan step: emits progress, then parks holding one of its own
    pool's connections until every sibling has started. The held
    connection is the starvation probe: a pool smaller than the slot count
    can never admit the last sibling. The barrier releases the moment the
    last sibling arrives — the proof is the concurrency, never a clock."""
    await ctx.progress(25, f"fan {item.index} in flight")
    async with ctx._pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: the step's own pool is exactly the resource the door admits it on.
        assert await conn.fetchval("SELECT 1") == 1
        _FAN_STARTED.add(item.index)
        await _FAN_RELEASE.wait()
    _FAN_RESULTS.append(item.index)
    return item.index


async def _cached_lookup(ctx: StepContext, results: list[int]) -> str:
    return f"cached-verdict:{len(results)}"


async def _stuck_step(ctx: StepContext) -> str:
    _STUCK_STARTED.set()
    await _STUCK_RELEASE.wait()
    return "released"


async def _child_probe(ctx: StepContext) -> ChildReport:
    probe_input = ChildProbe.model_validate(ctx.input)
    return ChildReport(findings=[f"found:{probe_input.doc_id}"])


async def _assemble(ctx: StepContext, lookup: str, results: list[int]) -> AssembledReport:
    handle = await ctx.spawn_flow(
        _CHILD_FLOW,
        input=ChildProbe(doc_id="assembled"),
        result=ChildReport,
    )
    outcome = await handle.wait()
    match outcome:
        case ChildOk(result=report):
            child_findings = report.findings
        case ChildFailed() | ChildCancelled() | Expired():
            child_findings = []
    return AssembledReport(fan=sorted(results), child_findings=child_findings, lookup=lookup)


class _RecordOutcome(enum.Enum):
    OK = "ok"


async def _record_screen(ctx: StepContext, item: object) -> _RecordOutcome:
    _RECORDS.append(int(ctx.map_index))
    return _RecordOutcome.OK


_EMIT_CHAIN = Chain(
    name="assembled_hot_path_emit_chain",
    start="screen",
    steps={
        "screen": Step(
            body=_record_screen,
            outcomes=_RecordOutcome,
            route=Route({_RecordOutcome.OK: DONE}),
        )
    },
)


async def _emit_source(ctx: StepContext) -> None:
    """The paged bounded-emit source: two pages, the cursor checkpointing
    the resume point after each committed page."""
    cursor = await ctx.cursor()
    page = int(cast("int", cursor.get("page", -1))) + 1
    for page_number in range(page, len(_PAGES)):
        await ctx.emit_batch(
            [
                chain_start(
                    _EMIT_CHAIN,
                    {"record_id": record_id},
                    map_index=record_id,
                    trace_id=f"record-{record_id}",
                )
                for record_id in _PAGES[page_number]
            ],
            cursor={"page": page_number},
        )


async def _bystander_echo(value: dict[str, object]) -> dict[str, object]:
    return value


def _build_app() -> WorkflowApp:
    """The scenario's app: the fan flow (fan + cache + child spawn), the
    child, the never-executed bystander, and the emit flow."""
    app = WorkflowApp()

    @app.workflow(_HOT_FLOW)
    def assembled_hot_path_fan_flow() -> Promise[object]:
        source = step(_fan_source, FanParams(count=_FAN_COUNT), key="fan_source")
        items = map_source(source, _fan_item)
        lookup = step(_cached_lookup, items, key="lookup", cache=True)
        return build(step(_assemble, lookup, items, key="assemble"))

    @app.workflow(_CHILD_FLOW)
    def assembled_hot_path_child_flow() -> Promise[object]:
        return build(step(_child_probe, key="probe"))

    @app.workflow(_BYSTANDER_FLOW)
    def assembled_hot_path_bystander_flow() -> Promise[object]:
        return build(
            step(
                _bystander_echo,
                {"value": 1},
                key="only",
                actor="bystander",
                queue="bystander",
            )
        )

    @app.workflow(_EMIT_FLOW)
    def assembled_hot_path_emit_flow() -> Promise[object]:
        return build(chain_source(_EMIT_CHAIN, _emit_source, key="emit_source"))

    return app


# ── the recording pool (the worker pool's own statement counter) ────────


def _is_carrier_catalog_read(sql: str) -> bool:
    """The five-carrier ``map_index`` catalog read, exactly as shipped."""
    return sql.strip() == _MAP_INDEX_SCHEMA_SQL.strip()


class _RecordingPool:
    """A recording proxy over the REAL worker pool (count, never answer).

    Every ``acquire`` delegates to the real pool and every statement the
    connections run is captured (the real connection executes it). The
    door, the idle waiter and the progress emitters all run through this
    proxy, so the counted round trips are the assembled path's own.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.scoped_statements: list[tuple[int, str]] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        recorder = self
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]  # Why: asyncpg.Pool.acquire's kwargs forwarded verbatim.
            scope = id(getattr(conn, "_con", None) or conn)

            def _record(sql: str) -> None:
                recorder.scoped_statements.append((scope, sql))

            class _RecordingConn:
                async def fetch(self, sql: str, *args: object, **kwargs: object) -> Any:
                    _record(sql)
                    return await conn.fetch(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

                async def fetchval(self, sql: str, *args: object, **kwargs: object) -> Any:
                    _record(sql)
                    return await conn.fetchval(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

                async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
                    _record(sql)
                    return await conn.fetchrow(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

                async def execute(self, sql: str, *args: object, **kwargs: object) -> Any:
                    _record(sql)
                    return await conn.execute(sql, *args, **kwargs)  # type: ignore[arg-type]  # Why: the forwarded args are the caller's own verbatim.

                def __getattr__(self, name: str) -> object:
                    return getattr(conn, name)

            yield _RecordingConn()


# ── the worker composition (the production bootstrap, in-process) ───────


@dataclass
class _WorkerRig:
    """One real worker pod: ``open_worker_deps``'s pools, the production
    backend, the loop-level enqueuer, the capability-stamped worker row —
    and the recording proxy sitting where the worker pool is, so the door's
    own round trips are the counted ones."""

    deps: WorkerDeps
    backend: PostgresBackend
    settings: WorkerSettings
    worker_id: UUID
    enqueuer: SubJobEnqueuer
    recording_pool: _RecordingPool
    wf_sql: WorkflowSql

    @property
    def schema(self) -> str:
        return self.settings.schema_name

    @property
    def pool(self) -> asyncpg.Pool:
        return self.deps.dispatcher_pool


@pytest_asyncio.fixture
async def worker_rig(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> AsyncIterator[_WorkerRig]:
    # clean_pg_conn truncated the module's tables before this rig opens:
    # the rig's heartbeat loop ticks against live tables from here on, so
    # no later truncate may run under it (an AccessExclusive truncate
    # against an open heartbeat tick is the deadlock pair).
    settings = WorkerSettings.load_from_dict(
        make_integration_settings_dict(
            module_pg_schema.pg_dsn,
            schema_name=module_pg_schema.schema_name,
            dispatcher_pool_size=str(_DISPATCHER_POOL_SIZE),
            max_concurrency=str(_MAX_CONCURRENCY),
            # The heartbeat budget the scenario's own load needs: the pod
            # holds claims while four workers share the container, so the
            # tick's command budget cannot be the chaos tier's 0.1 s (a
            # loaded server blows it, four consecutive failures isolate
            # the pod, and its live claims' leases lapse mid-body). The
            # cascade floor prices the pair: heartbeat_interval +
            # (max_failures + 1) * (interval + budget) <= lock_lease —
            # 0.5 + 4 * 1.5 = 6.5 <= 7.0.
            heartbeat_command_timeout="1.0",
            lock_lease="7.0",
        )
    )
    assert settings.worker_pool_size == _WORKER_POOL_SIZE

    async with open_worker_deps(settings) as deps:
        backend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(0),
            cleanup_grace_period=timedelta(0),
        )
        enqueuer = SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=deps.worker_pool,
            backend=backend,
        )
        worker_id = await register_worker(deps.dispatcher_pool, settings, workflow_execution=True)

        # The pod's real heartbeat loop: this worker row's liveness and its
        # claims' lease renewals (a worker without a heartbeat is a dead pod
        # to the fleet's own maintenance — its row is reaped stale and the
        # dispatch fence refuses its claims).
        heartbeat_stop = asyncio.Event()
        heartbeat = asyncio.create_task(heartbeat_loop(deps, worker_id, heartbeat_stop))

        recording = _RecordingPool(deps.worker_pool)
        deps.worker_pool = recording  # type: ignore[assignment]  # Why: the door reads deps.worker_pool live; the proxy is the same pool with statement recording.

        # Clear this schema across every connection scope: a prior module's
        # verdict must not answer this run's preflights after its tables were
        # truncated.
        reset_emit_capability_cache(module_pg_schema.schema_name)
        try:
            yield _WorkerRig(
                deps=deps,
                backend=backend,
                settings=settings,
                worker_id=worker_id,
                enqueuer=enqueuer,
                recording_pool=recording,
                wf_sql=render_workflow_sql(module_pg_schema.schema_name),
            )
        finally:
            heartbeat_stop.set()
            await asyncio.gather(heartbeat, return_exceptions=True)
    reset_emit_capability_cache(module_pg_schema.schema_name)


async def _boot_projection(rig: _WorkerRig, cohort: tuple[str, str]) -> None:
    """The boot projection's write: every imported app's compiled cohorts
    synced into ``actor_config`` (the projection function the worker bootstrap
    itself calls) — the dispatch claim round's routing data. *cohort* is the
    (actor, queue) pair this scenario's fleet dispatches, so the projection is
    checked against what the claim round actually reads."""
    configs = wf_seam.project_workflow_actor_configs()
    projected = {(config.actor, config.queue) for config in configs}
    assert cohort in projected, (
        f"the dispatched cohort {cohort} did not project: {sorted(projected)}"
    )
    async with rig.pool.acquire() as conn:
        await sync_actor_config(conn, configs, schema=rig.schema)


async def _fleet_loop(rig: _WorkerRig, flow_ids: list[JobId], stop: asyncio.Event) -> int:
    """The production dispatch loop's shape: claim rounds
    (``backend.dispatch_batch``), each claimed row through the intercept's
    execution door, the leader belt's arms between rounds (sweep 1's lease
    reclaim — a claim whose lease lapsed is handed back to the fleet — and
    the workflow arms: the join rederive, the child-join wake, the signal
    expiry, the hold-stamp reconcile, the outbox drain, the durable
    timers), until every watched root is terminal."""
    claims = 0
    in_flight: set[asyncio.Task[str]] = set()
    try:
        while not stop.is_set():
            claimed = await rig.backend.dispatch_batch(
                rig.worker_id, [_QUEUE], _BATCH_LIMIT, _DISPATCH_LEASE
            )
            claims += len(claimed)
            for job in claimed:
                task = asyncio.create_task(
                    _dispatch_flow_job(
                        deps=rig.deps,
                        backend=rig.backend,
                        job=job,
                        worker_id=rig.worker_id,
                        enqueuer=rig.enqueuer,
                        flow_seam=wf_seam,
                    )
                )
                in_flight.add(task)
                task.add_done_callback(in_flight.discard)
            await rig.backend.reclaim_expired_locks(
                timedelta(seconds=rig.deps.settings.cancellation_grace_period),
                timedelta(seconds=rig.deps.settings.cleanup_grace_period),
            )
            await sweep_join_rederive(rig.recording_pool, rig.wf_sql)
            await sweep_child_joins(rig.recording_pool, rig.wf_sql)
            await sweep_expired_signals(rig.recording_pool, schema=rig.schema)
            await sweep_hold_stamps(rig.recording_pool, rig.wf_sql)
            await drain_outbox(rig.recording_pool, rig.wf_sql)
            await sweep_due_timers(rig.recording_pool, schema=rig.schema, drain=True)
            statuses = await rig.pool.fetch(
                f'SELECT id, status FROM "{rig.schema}".jobs WHERE id = ANY($1::uuid[])',
                flow_ids,
            )
            if (
                statuses
                and all(row["status"] in _TERMINAL_STATUSES for row in statuses)
                and not in_flight
            ):
                return claims
            await asyncio.sleep(0.005)
    finally:
        for task in in_flight:
            if not task.done():
                task.cancel()
        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)
    return claims


async def _drive_to_terminal(
    rig: _WorkerRig,
    flow_ids: list[JobId],
    *,
    through_fan_barrier: bool = False,
    bound_s: float = 120.0,
) -> int:
    """Drive the fleet loop to every watched root's terminal. A run whose
    fan bodies park at the barrier needs the test to release them: the
    barrier wait prices the fleet's own admission (a hang is a defect the
    bound turns into a failure)."""
    stop = asyncio.Event()
    fleet = asyncio.create_task(_fleet_loop(rig, flow_ids, stop))
    try:
        if through_fan_barrier:
            await wait_for_condition(
                lambda: len(_FAN_STARTED) >= _FAN_COUNT,
                description=(
                    f"{_FAN_COUNT} concurrent fan steps reached their bodies while "
                    f"each held a pool connection (dispatcher pool size "
                    f"{_DISPATCHER_POOL_SIZE})"
                ),
                timeout=30.0,
            )
            _FAN_RELEASE.set()
        return await asyncio.wait_for(fleet, timeout=bound_s)
    except BaseException:
        stop.set()
        # `stop` is read only at the loop top: a fleet blocked mid-pass on a
        # pool acquire the wedge itself starves never reaches it, so waiting
        # on the task waits on the wedge. The cancel is what reaps it —
        # _fleet_loop's finally cancels its in-flight bodies, and the barrier's
        # parked holders release the connections they were starving.
        fleet.cancel()
        await asyncio.gather(fleet, return_exceptions=True)
        raise


def _meta(raw: Any) -> dict[str, Any]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict), decoded
    return decoded


async def _flow_rows(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f'SELECT step_key, status, code_version, metadata FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND id <> $1 ORDER BY id",
        flow_id,
    )
    return [
        {
            "step_key": row["step_key"],
            "status": row["status"],
            "code_version": row["code_version"],
            "metadata": _meta(row["metadata"]),
        }
        for row in rows
    ]


def _step_row(rows: list[dict[str, Any]], step_key: str) -> dict[str, Any]:
    found = [row for row in rows if row["step_key"] == step_key]
    assert len(found) == 1, f"expected exactly one {step_key!r} row, got {found}"
    return found[0]


# ── the assembled scenario ──────────────────────────────────────────────


async def test_the_assembled_hot_path_serves_concurrent_cached_childflow_and_emit_work(
    worker_rig: _WorkerRig,
) -> None:
    rig = worker_rig
    schema = rig.schema
    pool = rig.pool
    app = _build_app()
    await _boot_projection(rig, ("wf", _QUEUE))

    bystander_runner = FlowRunner(app.get(_BYSTANDER_FLOW), pool, schema)
    bystander_flow_id = (await bystander_runner.create_flow()).flow_id

    fleet_runner = FlowRunner(app.get(_HOT_FLOW), pool, schema)
    run_one = await fleet_runner.create_flow()

    # The two progress listeners, subscribed before any work runs.
    bystander_events: list[Any] = []
    own_events: list[Any] = []
    bystander_listener = ProgressListener(pool, schema, flow_id=bystander_flow_id)
    own_listener = ProgressListener(pool, schema, flow_id=run_one.flow_id)

    async def _drain(listener: ProgressListener, events: list[Any]) -> None:
        await listener.start()
        try:
            async for event in listener.updates():
                events.append(event)
        finally:
            await listener.stop()

    bystander_task = asyncio.create_task(_drain(bystander_listener, bystander_events))
    own_task = asyncio.create_task(_drain(own_listener, own_events))
    # The bystander's own connect backfill settles before any work runs, so
    # everything it later receives would be a foreign run's wake.
    await wait_for_condition(
        lambda: len(bystander_events) >= 1,
        description="the bystander listener's connect backfill reconcile",
        timeout=10.0,
    )
    assert await bystander_listener.wait(5.0) is True
    # Consume the connect backfill's knock. Any later wake is observable here,
    # rather than being mistaken for the event stream's existing decode filter.

    # The idle waiter: an execute=False drive over the RECORDING pool (the
    # orchestration-only consumer beside the real fleet).
    waiter_runner = FlowRunner(app.get(_HOT_FLOW), cast("asyncpg.Pool", rig.recording_pool), schema)
    waiter = asyncio.create_task(
        waiter_runner.drive(run_one.flow_id, execute=False, tick=0.02, max_ticks=100_000)
    )
    try:
        # The fleet runs the whole flow while the waiter idles and the
        # listeners listen: the fan bodies park at the barrier (the
        # starvation probe — eight held pool connections at once), the
        # source emits progress, the barrier releases on the eighth
        # body's arrival, and the run converges through the child spawn.
        claims = await asyncio.wait_for(
            _drive_to_terminal(rig, [run_one.flow_id], through_fan_barrier=True),
            timeout=150.0,
        )
        assert claims > 0, "the dispatch round never claimed a row"

        # The backoff buys savings, never stalled completion: the waiter
        # observes the finished run on its next pass. The bound prices the
        # pass itself (the ceiling sleep + six sweep arms over a container
        # four loaded workers share), not a wall-clock ideal; a wedged
        # waiter would never return at all.
        assert await asyncio.wait_for(waiter, timeout=30.0) == "terminal"

        # The active run's progress pushed to ITS listener, while the
        # unrelated flow's listener heard nothing FROM IT (the cross-flow
        # wake storm): every event the bystander's stream carries names the
        # bystander's own run.
        assert any(isinstance(event, ProgressUpdated) for event in own_events), (
            f"the active run's own listener received no progress updates: {own_events!r}"
        )
        foreign = [
            event
            for event in bystander_events
            if isinstance(event, ProgressUpdated) and event.flow_id != str(bystander_flow_id)
        ]
        assert not foreign, (
            "a listener on an unrelated flow received another run's progress "
            f"events — the cross-flow wake is not filtered: {foreign!r}"
        )
        assert await bystander_listener.wait(0.6) is False, (
            "the active run's progress woke the unrelated flow's listener"
        )
    finally:
        for task in (bystander_task, own_task):
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    # The run's exact terminal output: the fan's results, the child's typed
    # findings joined through the spawn, and the cached lookup's value.
    report = AssembledReport.model_validate(await fleet_runner.result(run_one.flow_id))
    assert report.fan == list(range(_FAN_COUNT))
    assert report.child_findings == ["found:assembled"]
    assert report.lookup == f"cached-verdict:{_FAN_COUNT}"
    assert sorted(_FAN_RESULTS) == list(range(_FAN_COUNT))

    rows = await _flow_rows(pool, schema, run_one.flow_id)
    assert all(row["status"] == "succeeded" for row in rows), rows

    # The child is a real flow: its own rows exist and all terminal, and
    # the parent's join carried its typed result.
    child_flow_id = JobId(str(_step_row(rows, "assemble")["metadata"]["child_flows"][0]))
    child_rows = await _flow_rows(pool, schema, child_flow_id)
    assert child_rows, "the spawn left no child rows"
    assert all(row["status"] == "succeeded" for row in child_rows), child_rows

    # Deploy-drift stamping: every body row carries its body's
    # code_version, and distinct bodies stamp distinct hashes (the
    # bodyless gather join executes nothing and carries none).
    stamps = {row["step_key"]: row["code_version"] for row in rows}
    unstamped = [
        key for key, version in stamps.items() if version is None and key != "fan_source.join"
    ]
    assert not unstamped, f"body rows without a code_version stamp: {unstamped}"
    body_keys = set(stamps) - {"fan_source.join"}
    assert len({stamps[key] for key in body_keys}) == len(body_keys), (
        f"distinct bodies did not stamp distinct hashes: {stamps}"
    )

    # The step cache, cross-run: the second run's cache=True step is served
    # from wf_step_cache (the receipt on its row) while the consumer still
    # decodes the cached value, and the memoized hash stamps identically.
    _reset_scenario_bodies()
    run_two = await fleet_runner.create_flow()
    await _drive_to_terminal(rig, [run_two.flow_id], through_fan_barrier=True)
    second = AssembledReport.model_validate(await fleet_runner.result(run_two.flow_id))
    assert second == report, (report, second)

    second_rows = await _flow_rows(pool, schema, run_two.flow_id)
    assert all(row["status"] == "succeeded" for row in second_rows), second_rows
    first_lookup = _step_row(rows, "lookup")
    second_lookup = _step_row(second_rows, "lookup")
    assert first_lookup["metadata"].get("wf_cache_hit") is None
    receipt = second_lookup["metadata"].get("wf_cache_hit")
    assert receipt is not None, (
        "the second run's cache=True step executed the body again — the "
        f"cross-run dedup is dead: {second_lookup['metadata']}"
    )
    assert first_lookup["code_version"] == second_lookup["code_version"]

    # The bounded-emit flow through the same worker: the paged source's
    # records all ran the chain to DONE, exactly once each (their
    # completion order is the fleet's own concurrency, not the page's).
    statement_mark = len(rig.recording_pool.scoped_statements)
    emit_runner = FlowRunner(app.get(_EMIT_FLOW), pool, schema)
    emit_run = await emit_runner.create_flow()
    await _drive_to_terminal(rig, [emit_run.flow_id])
    assert sorted(_RECORDS) == [record for page in _PAGES for record in page], _RECORDS
    emit_rows = await _flow_rows(pool, schema, emit_run.flow_id)
    assert all(row["status"] == "succeeded" for row in emit_rows), emit_rows

    # The emit source's two pages plus every emit-row terminal offer repeated
    # preflight sites. Each physical connection pays the catalog read at most
    # once, and connection reuse makes that bound smaller than the site count.
    emit_statements = rig.recording_pool.scoped_statements[statement_mark:]
    carrier_reads = [entry for entry in emit_statements if _is_carrier_catalog_read(entry[1])]
    carrier_scopes = {scope for scope, _sql in carrier_reads}
    preflight_sites = len(emit_rows) + len(_PAGES)
    assert 0 < len(carrier_scopes) < preflight_sites, (
        f"{len(carrier_scopes)} connection scopes for {preflight_sites} preflight sites"
    )
    assert len(carrier_reads) == len(carrier_scopes), (
        "a physical connection repeated the five-carrier catalog read: "
        f"{len(carrier_reads)} reads across {len(carrier_scopes)} scopes"
    )


async def test_cancelling_the_fleet_loop_reaps_a_wedged_step(worker_rig: _WorkerRig) -> None:
    """Failure teardown must not wait forever for the wedge that caused it.

    The starvation proof relies on this boundary: when its barrier cannot be
    reached, cancelling the fleet must cancel and reap the bodies still parked
    inside it so the original assertion can fail instead of hanging the suite.
    """
    _STUCK_STARTED.clear()
    _STUCK_RELEASE.clear()
    app = WorkflowApp()

    @app.workflow(_STUCK_FLOW)
    def assembled_hot_path_stuck_flow() -> Promise[object]:
        return build(step(_stuck_step, key="stuck"))

    await _boot_projection(worker_rig, ("wf", _QUEUE))
    runner = FlowRunner(app.get(_STUCK_FLOW), worker_rig.pool, worker_rig.schema)
    flow_id = (await runner.create_flow()).flow_id
    fleet = asyncio.create_task(_fleet_loop(worker_rig, [flow_id], asyncio.Event()))
    try:
        await asyncio.wait_for(_STUCK_STARTED.wait(), timeout=10.0)
        fleet.cancel()
        done, _pending = await asyncio.wait({fleet}, timeout=1.0)
        assert done, "the cancelled fleet is still gathering its wedged body"
        assert fleet.cancelled()
    finally:
        _STUCK_RELEASE.set()
        if not fleet.done():
            fleet.cancel()
        await asyncio.gather(fleet, return_exceptions=True)
