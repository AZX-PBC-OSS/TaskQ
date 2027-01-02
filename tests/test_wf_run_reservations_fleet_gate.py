"""The fleet admission gate's run-scoped exclusion, on real PostgreSQL.

One claim under test: a claimed workflow node of a ``run_reservations`` run is
admitted by the WORKER'S GATE, and every way that admission can go is honest.

* The run's seats are taken by the gate (never by the step-level denial-retry
  helper, whose local re-probe prices a lease a run seat does not have), and the
  header the gate read is carried into the execution door — one primary-key read
  per claimed node, not two.
* A run that cannot get its seat parks as a CAPACITY DENIAL: the delay climbs the
  capped jittered ladder keyed on ``rate_limit_blocked_count`` and the row's
  ``snooze_count`` stays untouched, so a starved run never reads as one that
  asked to wait.
* Post-terminal effects and the loop escalation row run outside the run's
  exclusion; a malformed stamp or a bucket this worker cannot resolve parks
  fail-closed instead of admitting the node unprotected.
* A child flow denied a bucket its own WAITING ancestors hold fails
  deterministically instead of snooze-looping, while every shape that is merely
  contention — a fire-and-forget spawn, a bounded or expired wait, a released
  ancestor, a non-ancestor holder — backs off and runs once capacity frees. The
  chain is walked to FULL depth and is cycle-safe.
* The QUEUE cap binds the queue the claim was ROUTED through, not the historical
  label a re-pended node still carries: a saturated routing-queue cap denies and
  parks as a capacity denial, frees into admission, and a saturated cap on the
  retired label never blocks the node.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import patch

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId, JobRow
from taskq.backend._records import _job_row_from_record
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import normalize_fairness_key, queue_partition_bucket_name
from taskq.ratelimit.refs import KeyedReservationRef, QueuePartitionPolicy
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation, SlotLease, sync_slots
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.worker.deps import WorkerDeps
from taskq.worker.run import (
    _dispatch_flow_job,
    _flow_denial_terms,
    _flow_rate_limit_gate,
    _FlowAdmission,
    _snooze_flow_denial,
    _take_run_seats,
    register_worker,
)
from taskq.workflows import (
    Chain,
    ExecutionPolicy,
    ExhaustionEvent,
    FlowRunner,
    Promise,
    RetrySpec,
    Step,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    step,
)
from taskq.workflows._run_reservations import blocking_ancestor_roots, run_reservation_backoff
from taskq.workflows._sweep import drain_outbox, sweep_join_rederive
from taskq.workflows._worker_execution import read_claimed_flow_header
from taskq.workflows.api._hitl import sweep_child_joins
from taskq.workflows.api._runner_errors import RunReservationAncestorConflictError
from taskq.workflows.engine import render_workflow_sql
from tests._dispatch_admission import register_pg_queue_cap

pytestmark = pytest.mark.integration

LOG = structlog.get_logger("wf_run_reservation_fleet_gate")

# Wider than any single ladder rung's band, and far below the point where a
# missing cycle guard would be mistaken for slowness.
_PROBE_BOUND_S = 10.0


class _LeafOut(BaseModel):
    ok: bool = True


class _GateInput(BaseModel):
    tenant: str


async def _dynamic_reservation_work(ctx: StepContext, record: _GateInput) -> _LeafOut:
    return _LeafOut()


def _suffix() -> str:
    return new_uuid().hex[:12]


def _worker_settings(schema: str, dsn: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": dsn, "TASKQ_SCHEMA_NAME": schema, "HEARTBEAT_INTERVAL": 0.05}
    )


async def _register_capable_worker(pool: asyncpg.Pool, schema: str, dsn: str) -> JobId:
    return JobId(
        await register_worker(pool, _worker_settings(schema, dsn), workflow_execution=True)
    )


def _deps(pool: asyncpg.Pool, schema: str) -> WorkerDeps:
    return WorkerDeps(
        settings=_worker_settings(schema, "postgres://u:p@localhost:5432/db"),
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )


def _backend(deps: WorkerDeps) -> PostgresBackend:
    return PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )


async def _seed_actor_config(conn: asyncpg.Connection, schema: str, *actors: str) -> None:
    for actor in actors:
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '  # noqa: S608  # Why: the schema is the fixture's own validated identifier; every value is $-bound.
            "ON CONFLICT (actor) DO NOTHING",
            actor,
            "default",
        )


def _registry(schema: str, *buckets: tuple[str, int]) -> RateLimitRegistry:
    """The registry a boot's collection pass leaves behind: one instance per
    declared bucket (the gate resolves names through it)."""
    registry = RateLimitRegistry()
    for name, slots in buckets:
        registry.register(
            ConcurrencyReservation(
                name=name, slots=slots, lease=timedelta(seconds=30), schema=schema
            )
        )
    return registry


async def _materialise(pool: asyncpg.Pool, schema: str, instance: ConcurrencyReservation) -> None:
    """The boot's slot materialisation (``sync_slots``) for one bucket."""
    await sync_slots([instance], pool, schema=schema)


async def _claim_next(
    pool: asyncpg.Pool, schema: str, worker_id: JobId, *, queues: list[str] | None = None
) -> JobRow:
    """Claim the next dispatchable workflow row through the production dispatch
    SQL and hand back its decoded read model — decoded from the claim's own
    RETURNING row, so the claim-scoped ``claimed_routing_queue`` projection
    rides along exactly as the backend hands it to the consumer loop."""
    rows = await dispatch_batch(
        pool,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=queues or ["default"],
        limit_n=1,
        worker_id=worker_id,
        lock_lease=timedelta(seconds=60),
    )
    assert rows, "no workflow node was dispatchable — the seed shape is off"
    return _job_row_from_record(rows[0])


def _leaf_app(
    name: str,
    *,
    run_reservations: tuple[str, ...] | None = None,
    node_reservations: tuple[str, ...] = (),
) -> WorkflowApp:
    app = WorkflowApp()

    @app.actor(queue="default", max_attempts=3)
    async def leaf(ctx: StepContext) -> _LeafOut:
        return _LeafOut()

    @app.workflow(name, run_reservations=run_reservations)  # pyright: ignore[reportArgumentType]  # Why: the tuple is a real declaration here; the ignore only silences the object-typed test helper.
    def flow() -> Promise[object]:
        return build(step(leaf, key="leaf", reservations=node_reservations))

    return app


async def _create_run(
    pool: asyncpg.Pool,
    schema: str,
    app: WorkflowApp,
    name: str,
    *,
    parent: JobId | None = None,
) -> JobId:
    # The child's lineage rides the create's own transaction (the spawn path's
    # shape), never a post-create UPDATE.
    extra: dict[str, object] = (
        {"parent_flow_id": str(parent), "parent_step_key": "spawn"} if parent is not None else {}
    )
    claim = await FlowRunner(app.get(name), pool, schema).create_flow(
        root_metadata_extra=extra or None
    )
    return claim.flow_id


async def _gate(
    registry: RateLimitRegistry | None,
    job: JobRow,
    pool: asyncpg.Pool,
    schema: str,
    worker_id: JobId,
) -> Any:
    return await _flow_rate_limit_gate(
        registry, SystemClock(), job, worker_id, _deps(pool, schema), job_log=LOG
    )


async def _stage_live_root(conn: asyncpg.Connection, schema: str) -> JobId:
    """A live run root to own a seat (a seat held by a run whose root is absent
    is stolen at acquire time, so contention needs a real holder)."""
    root = JobId(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: the fixture's own validated schema.
        "(id, actor, queue, payload, status, step_key, metadata, max_attempts, retry_kind) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 'running', '__flow__', $2::jsonb, 1, "
        "'transient')",
        root,
        json.dumps({"workflow": "staged_holder"}),
    )
    return root


async def _hold_seat(
    conn: asyncpg.Connection, schema: str, bucket: str, holder: JobId, slot_index: int = 0
) -> None:
    """Stamp a root-coupled seat: what the run-reservation acquire leaves behind."""
    await conn.execute(
        f'UPDATE "{schema}".reservation_slots SET job_id = $1, '  # noqa: S608
        "acquired_at = clock_timestamp(), last_used_at = clock_timestamp() "
        "WHERE bucket_name = $2 AND slot_index = $3",
        holder,
        bucket,
        slot_index,
    )


async def _job_columns(pool: asyncpg.Pool, schema: str, job_id: JobId) -> asyncpg.Record:
    record = await pool.fetchrow(
        f"SELECT status::text AS status, attempt, snooze_count, rate_limit_blocked_count, "  # noqa: S608  # Why: fixture-owned identifier.
        "scheduled_at, metadata FROM "
        f'"{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert record is not None
    return record


def _meta(record: asyncpg.Record) -> dict[str, Any]:
    raw = record["metadata"]
    return cast("dict[str, Any]", json.loads(raw) if isinstance(raw, str) else dict(raw or {}))


# ── the admission: the run's seats, taken once, carried onward ──────────


async def test_the_gate_takes_the_runs_seat_and_carries_the_header_into_execution(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A guarded run's claimed node is admitted by the fleet gate, which takes the
    run's seat and hands the header on, so the execution door reads the claimed
    row ONCE and the node still executes to completion."""
    suffix = _suffix()
    bucket = f"gate-seat-{suffix}"
    name = f"run_reservation_gate_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    instance = ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, instance)
    try:
        flow_id = await _create_run(wf_pool, wf_schema, app, name)
        job = await _claim_next(wf_pool, wf_schema, worker_id)

        gate = await _gate(_registry(wf_schema, (bucket, 1)), job, wf_pool, wf_schema, worker_id)

        assert gate.denied is None and gate.dependency_failure is None and gate.conflict is None
        assert gate.header is not None
        assert gate.header.workflow_name == name
        assert gate.header.run_reservations == (bucket,)
        held = await wf_pool.fetch(
            f'SELECT bucket_name, slot_index FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE job_id = $1",
            flow_id,
        )
        assert [(r["bucket_name"], r["slot_index"]) for r in held] == [(bucket, 0)], (
            "the gate admitted the node without taking the run's seat"
        )

        deps = _deps(wf_pool, wf_schema)
        counter = _NodeReadCounter(wf_pool)
        outcome = await _dispatch_flow_job(
            deps=_replace_pool(deps, counter.pool),
            backend=_backend(deps),
            job=job,
            worker_id=worker_id,
            enqueuer=_NoEnqueuer(),
            flow_seam=_seam(),
            header=gate.header,
        )

        assert outcome == "succeeded"
        assert counter.node_reads == 0, (
            "the execution door re-read the claimed row the gate had already read: "
            f"{counter.samples}"
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_an_ordinary_workflow_costs_the_gate_no_run_slot_statement(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """Zero cost for the runs that never adopted the feature: an ordinary
    workflow's claimed node reaches the gate without a single run-reservation
    statement (the node's own execution still runs, so the count means
    something)."""
    suffix = _suffix()
    name = f"run_reservation_plain_gate_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _create_run(wf_pool, wf_schema, app, name)
    job = await _claim_next(wf_pool, wf_schema, worker_id)

    counter = _RunSlotStatementCounter(wf_pool)
    gate = await _flow_rate_limit_gate(
        _registry(wf_schema),
        SystemClock(),
        job,
        worker_id,
        _replace_pool(_deps(wf_pool, wf_schema), counter.pool),
        job_log=LOG,
    )

    assert gate.denied is None and gate.conflict is None
    assert counter.statements == 0, (
        f"an ordinary workflow's admission issued run-reservation SQL: {counter.samples}"
    )
    deps = _deps(wf_pool, wf_schema)
    assert (
        await _dispatch_flow_job(
            deps=deps,
            backend=_backend(deps),
            job=job,
            worker_id=worker_id,
            enqueuer=_NoEnqueuer(),
            flow_seam=_seam(),
            header=gate.header,
        )
        == "succeeded"
    )


# ── the denial: honest counters and the capped ladder ───────────────────


@pytest.mark.parametrize(
    ("blocked_count", "expected_seconds"),
    [(0, 1.0), (1, 2.0), (2, 4.0), (3, 8.0), (4, 15.0), (5, 30.0), (6, 30.0), (100, 30.0)],
)
def test_run_reservation_backoff_covers_every_rung_and_stays_capped(
    blocked_count: int, expected_seconds: float
) -> None:
    """The denial counter selects the specified rung, including both plateau
    cases beyond the ladder; every draw stays inside that rung's ±20% band."""
    delay = run_reservation_backoff(blocked_count).total_seconds()

    assert expected_seconds * 0.8 <= delay <= expected_seconds * 1.2


async def test_a_denied_run_is_snoozed_as_a_capacity_denial_on_the_ladder(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A run whose seat is taken parks as a CAPACITY DENIAL: `rate_limit_blocked_count`
    climbs, `snooze_count` does not move, and each successive wait is the next rung
    of the capped ladder inside its ±20% band."""
    suffix = _suffix()
    bucket = f"gate-ladder-{suffix}"
    name = f"run_reservation_ladder_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    instance = ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, instance)
    registry = _registry(wf_schema, (bucket, 1))
    try:
        # Another live run legitimately owns the only seat.
        await _hold_seat(wf_conn, wf_schema, bucket, await _stage_live_root(wf_conn, wf_schema))
        await _create_run(wf_pool, wf_schema, app, name)
        ladder = (1.0, 2.0, 4.0, 8.0)
        deps = _deps(wf_pool, wf_schema)
        backend = _backend(deps)
        job_id: JobId | None = None
        spin_free = patch(
            "taskq.worker.run._acquire_for_actor_with_denial_retry",
            side_effect=AssertionError(
                "the run-reservation denial entered the step-level local retry spin"
            ),
        )
        with spin_free as retried:
            for rung, expected_s in enumerate(ladder):
                if job_id is not None:
                    # Make the row due again: a snoozed claim lands 'scheduled' at
                    # a future instant, and dispatch only takes a PENDING row whose
                    # scheduled time has passed.
                    await wf_pool.execute(
                        f'UPDATE "{wf_schema}".jobs '  # noqa: S608
                        "SET status = 'pending', scheduled_at = clock_timestamp() "
                        "WHERE id = $1",
                        job_id,
                    )
                job = await _claim_next(wf_pool, wf_schema, worker_id)
                gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)
                assert gate.denied is not None, "the rival's seat did not deny the second run"
                assert gate.conflict is None
                delay, outcome, reason = _flow_denial_terms(gate, job)
                assert (outcome, reason) == ("reservation_denied", "capacity")
                assert expected_s * 0.8 <= delay.total_seconds() <= expected_s * 1.2, (
                    f"rung {rung} waited {delay.total_seconds()}s, outside the "
                    f"±20% band around {expected_s}s"
                )
                await _snooze_flow_denial(backend, job, worker_id, deps, gate)
                row = await _job_columns(wf_pool, wf_schema, job.id)
                assert row["rate_limit_blocked_count"] == rung + 1, (
                    "the capacity denial did not tally rate_limit_blocked_count"
                )
                assert row["snooze_count"] == 0, (
                    "the capacity denial was counted as an actor-requested snooze"
                )
                job_id = job.id
                check = await _job_columns(wf_pool, wf_schema, job_id)
                assert check["status"] == "scheduled"
                assert _meta(check)["released_reason"] == "flow-rate-limit-denied"
                assert _meta(check)["released_bucket"] == bucket
        assert retried.call_count == 0, (
            f"the run-reservation denial entered the step-level local retry spin {retried.call_count}x"
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_the_run_seat_outlives_a_step_level_rate_limit_denial(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """Ownership linearization: a downstream step-level denial parks the node but
    never releases the run's seats — they belong to the run until its root ends."""
    suffix = _suffix()
    run_bucket = f"gate-owned-{suffix}"
    step_bucket = f"gate-step-{suffix}"
    name = f"run_reservation_step_denial_{suffix}"
    app = _leaf_app(name, run_reservations=(run_bucket,), node_reservations=(step_bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    run_instance = ConcurrencyReservation(
        name=run_bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    step_instance = ConcurrencyReservation(
        name=step_bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, run_instance)
    await _materialise(wf_pool, wf_schema, step_instance)
    registry = _registry(wf_schema, (run_bucket, 1), (step_bucket, 1))
    try:
        flow_id = await _create_run(wf_pool, wf_schema, app, name)
        # A vanilla job holds the step's only slot (a worker lease, as a real
        # holder would carry).
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".reservation_slots SET job_id = $1, '  # noqa: S608
            "held_by_worker_id = $2, lease_expires_at = clock_timestamp() + interval '30s', "
            "acquired_at = clock_timestamp() WHERE bucket_name = $3 AND slot_index = 0",
            JobId(new_uuid()),
            uuid.UUID(int=11),
            step_bucket,
        )
        job = await _claim_next(wf_pool, wf_schema, worker_id)
        gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)

        assert gate.denied is not None and gate.denied.bucket_name == step_bucket
        assert gate.run_reservation_denied is False, (
            "a step-level denial was misreported as a run-level one (the "
            "lease-capped growing ladder is the right cadence there)"
        )
        seats = await wf_pool.fetch(
            f'SELECT bucket_name FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE job_id = $1",
            flow_id,
        )
        assert [r["bucket_name"] for r in seats] == [run_bucket], (
            "the step-level denial released the run's own seat"
        )
        deps = _deps(wf_pool, wf_schema)
        await _snooze_flow_denial(_backend(deps), job, worker_id, deps, gate)
        row = await _job_columns(wf_pool, wf_schema, job.id)
        assert row["rate_limit_blocked_count"] == 1 and row["snooze_count"] == 0
        seats = await wf_pool.fetch(
            f'SELECT bucket_name FROM "{wf_schema}".reservation_slots '  # noqa: S608
            "WHERE job_id = $1",
            flow_id,
        )
        assert [r["bucket_name"] for r in seats] == [run_bucket], (
            "parking the node released the run's seat"
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = ANY($1)',  # noqa: S608
            [run_bucket, step_bucket],
        )


async def test_keyed_run_materialisation_bounds_a_store_call_that_never_answers(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """First-time keyed materialisation is inside the admission bound too.

    The registry's ``ensure_slots`` runs on the worker pool, which has no client
    command timeout. A black-holed store must become an unavailable park rather
    than a consumer that never finishes its admission call.
    """
    suffix = _suffix()
    base = f"gate-materialise-timeout-{suffix}"
    bucket = f"{base}:acme"
    name = f"run_reservation_materialise_timeout_{suffix}"
    keyed = KeyedReservationRef.typed(
        _GateInput,
        base_name=base,
        key_fn=lambda value: value.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    app = _leaf_app(name, run_reservations=(keyed,))  # pyright: ignore[reportArgumentType]  # Why: the helper's declaration face accepts the keyed union, not only the strings its other callers use.
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    claim = await FlowRunner(app.get(name), wf_pool, wf_schema).create_flow(
        input=_GateInput(tenant="acme")
    )
    job = await _claim_next(wf_pool, wf_schema, worker_id)
    header = await read_claimed_flow_header(wf_pool, wf_schema, job.id)
    assert header is not None and header.run_reservations == (bucket,)
    deps = _deps(wf_pool, wf_schema)
    deps.settings.dispatcher_command_timeout = 0
    registry = RateLimitRegistry()
    registry.register_keyed_reservation_ref(keyed)
    ensure_started = asyncio.Event()

    async def _hang_ensure(_self: ConcurrencyReservation, _pool: object, **_kwargs: object) -> None:
        ensure_started.set()
        await asyncio.Event().wait()

    try:
        with (
            patch(
                "taskq.workflows._worker_execution.read_claimed_flow_header",
                return_value=header,
            ),
            patch(
                "taskq.ratelimit.reservation.ConcurrencyReservation.ensure_slots",
                new=_hang_ensure,
            ),
        ):
            task = asyncio.create_task(
                _flow_rate_limit_gate(registry, SystemClock(), job, worker_id, deps, job_log=LOG)
            )
            await asyncio.wait_for(ensure_started.wait(), timeout=1)
            for _ in range(20):
                if task.done():
                    break
                await asyncio.sleep(0)
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                pytest.fail("keyed materialisation remained pending after its deadline")
            gate = await task

        assert gate.dependency_failure is not None
        assert gate.parked_kind == "flow-run-reservation-dependency-failure"
        assert (
            await wf_pool.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots WHERE job_id = $1',  # noqa: S608
                claim.flow_id,
            )
            == 0
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_a_keyed_run_bucket_evicted_before_take_parks_instead_of_escaping(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A resolved plan can outlive its keyed registry entry.

    Step-level materialization between plan and take is an interleaving point for
    the registry's idle eviction. The take must fail closed so the next claim can
    re-materialize the key; a KeyError escaping here would kill the consumer and
    leave its claimed node to lease recovery.
    """
    suffix = _suffix()
    base = f"gate-evicted-{suffix}"
    bucket = f"{base}:acme"
    name = f"run_reservation_evicted_{suffix}"
    keyed = KeyedReservationRef.typed(
        _GateInput,
        base_name=base,
        key_fn=lambda value: value.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    app = _leaf_app(name, run_reservations=(keyed,))  # pyright: ignore[reportArgumentType]  # Why: the helper's declaration face accepts the keyed union, not only the strings its other callers use.
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    deps = _deps(wf_pool, wf_schema)
    registry = RateLimitRegistry()
    registry.register_keyed_reservation_ref(keyed)
    try:
        await registry.materialize_keyed_reservations(
            [bucket], settings=deps.settings, pg_pool=wf_pool
        )
        flow_id = (
            await FlowRunner(app.get(name), wf_pool, wf_schema).create_flow(
                input=_GateInput(tenant="acme")
            )
        ).flow_id
        job = await _claim_next(wf_pool, wf_schema, worker_id)
        header = await read_claimed_flow_header(wf_pool, wf_schema, job.id)
        assert header is not None and header.run_reservations == (bucket,)
        plan = _FlowAdmission(header=header, buckets=(bucket,))

        registry.evict_idle_keyed_reservations(idle_for=timedelta(0))
        verdict = await _take_run_seats(plan, registry, job, deps, job_log=LOG)

        assert verdict.failure is not None
        assert verdict.parked_kind == "flow-run-reservation-dependency-failure"
        assert (
            await wf_pool.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots WHERE job_id = $1',  # noqa: S608
                flow_id,
            )
            == 0
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_a_step_stamp_never_reacquires_its_runs_own_bucket(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The compiler refuses run/step overlap, and the gate also removes a
    hand-crafted row-shaped overlap. Without that deduplication the run's own
    root-coupled seat denies its node as though a competitor owned it."""
    suffix = _suffix()
    bucket = f"gate-dedup-{suffix}"
    name = f"run_reservation_dedup_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    instance = ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, instance)
    try:
        flow_id = await _create_run(wf_pool, wf_schema, app, name)
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb '  # noqa: S608
            "WHERE step_key = 'leaf' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
            json.dumps({"reservations": [bucket]}),
        )
        job = await _claim_next(wf_pool, wf_schema, worker_id)

        gate = await _gate(_registry(wf_schema, (bucket, 1)), job, wf_pool, wf_schema, worker_id)

        assert gate.denied is None and gate.dependency_failure is None
        assert gate.conflict is None
        assert (
            await wf_pool.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608
                "WHERE bucket_name = $1 AND job_id = $2",
                bucket,
                flow_id,
            )
            == 1
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


# ── the queue cap: the claim-time routing queue, not the historical label ─


async def test_a_repended_nodes_queue_cap_binds_its_claim_time_routing_queue(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A workflow node re-pended after its actor moved queues routes through the
    actor's CURRENT assignment while its row keeps the historical label. The
    gate's queue cap must bind the queue the claim was ROUTED through: a
    saturated routing-queue cap denies the node and snoozes it as a capacity
    denial, freeing the slot admits it (and the acquired slot is released on
    completion), and a saturated tight cap on the retired label never blocks
    it. The label itself is untouched everywhere."""
    suffix = _suffix()
    target_queue = f"routing-{suffix}"
    name = f"routing_queue_cap_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    deps = _deps(wf_pool, wf_schema)
    backend = _backend(deps)
    registry = RateLimitRegistry()
    await _create_run(wf_pool, wf_schema, app, name)
    claimed = await _claim_next(wf_pool, wf_schema, worker_id)

    # The production moved-actor tail: the node is RUNNING when the move
    # lands (so the move's drain leaves it alone), the re-pend keeps the
    # label, and the reclaim follows the actor's new assignment.
    await move_actor_queue(wf_conn, "wf", target_queue, schema=wf_schema)
    assert (
        await backend.mark_retry_after(
            claimed.id,
            worker_id,
            timedelta(0),
            attempt=claimed.attempt,
            claim_epoch=claimed.claim_epoch,
        )
        == "scheduled"
    )
    job = await _claim_next(wf_pool, wf_schema, worker_id, queues=[target_queue])
    assert job.id == claimed.id
    assert job.queue == "default", "the row's own label is the audit trail"
    assert job.claimed_routing_queue == target_queue, (
        "the claim must project the actor's current assignment as the claim-time routing queue"
    )
    assert (
        await wf_pool.fetchval(
            f'SELECT queue FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: validated fixture schema; values are $-bound.
            job.id,
        )
        == "default"
    ), "the claim must not rewrite the stored label"

    # Both caps ride the registry, as a worker subscribed to both queues
    # would carry them. Each bucket's only slot is held by a rival job of
    # another actor — the gate's denial is the post-claim verdict, not the
    # claim-time damper — so BOTH caps are saturated when the gate runs.
    retired_cap = await register_pg_queue_cap(
        wf_pool, wf_schema, "default", slots=1, lease=timedelta(seconds=30), registry=registry
    )
    routing_cap = await register_pg_queue_cap(
        wf_pool, wf_schema, target_queue, slots=1, lease=timedelta(seconds=30), registry=registry
    )
    holders: dict[str, tuple[JobId, SlotLease]] = {}
    for queue, cap in (("default", retired_cap), (target_queue, routing_cap)):
        rival = JobId(new_uuid())
        await wf_pool.execute(
            f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608  # Why: validated fixture schema; values are $-bound.
            "(id, actor, queue, payload, status, step_key, metadata, max_attempts, "
            "retry_kind) VALUES ($1, 'rival', $2, '{}'::jsonb, 'running', 'hold', "
            "'{}'::jsonb, 1, 'transient')",
            rival,
            queue,
        )
        holders[cap.name] = (rival, await cap.acquire(rival, worker_id, wf_pool))

    gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)
    assert gate.denied is not None
    assert gate.denied.bucket_name == queue_concurrency_reservation_name(target_queue), (
        "the denial must name the ROUTING queue's cap bucket; naming the "
        "retired label's bucket is the cap bypass this pins"
    )
    assert gate.conflict is None
    _delay, outcome, denial_reason = _flow_denial_terms(gate, job)
    assert (outcome, denial_reason) == ("reservation_denied", "capacity")
    await _snooze_flow_denial(backend, job, worker_id, deps, gate)
    row = await _job_columns(wf_pool, wf_schema, job.id)
    assert row["rate_limit_blocked_count"] == 1, (
        "the capacity denial did not tally rate_limit_blocked_count"
    )
    assert row["snooze_count"] == 0, "the capacity denial was counted as an actor-requested snooze"
    assert _meta(row)["released_bucket"] == queue_concurrency_reservation_name(target_queue)

    # Free the ROUTING queue's slot: the same node is admitted while the
    # retired label's cap stays saturated, runs to completion, and its
    # acquired slot is released on the way out.
    _rival, lease = holders[routing_cap.name]
    await routing_cap.release(lease, worker_id, wf_pool)
    await wf_pool.execute(
        f'UPDATE "{wf_schema}".jobs '  # noqa: S608  # Why: validated fixture schema; values are $-bound.
        "SET status = 'pending', scheduled_at = clock_timestamp() WHERE id = $1",
        job.id,
    )
    job = await _claim_next(wf_pool, wf_schema, worker_id, queues=[target_queue])
    assert job.id == claimed.id
    gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)
    assert gate.denied is None and gate.conflict is None and gate.header is not None
    held = await wf_pool.fetch(
        f'SELECT slot_index FROM "{wf_schema}".reservation_slots '  # noqa: S608  # Why: validated fixture schema; values are $-bound.
        "WHERE bucket_name = $1 AND job_id = $2",
        queue_concurrency_reservation_name(target_queue),
        job.id,
    )
    assert held, "the admitted node did not hold the routing queue's cap slot"
    outcome = await _dispatch_flow_job(
        deps=deps,
        backend=backend,
        job=job,
        worker_id=worker_id,
        enqueuer=_NoEnqueuer(),
        flow_seam=_seam(),
        flow_slot=(gate.acquired, gate.registry),
        header=gate.header,
    )
    assert outcome == "succeeded"
    assert not await wf_pool.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608  # Why: validated fixture schema; values are $-bound.
        "WHERE bucket_name = $1 AND job_id = $2",
        queue_concurrency_reservation_name(target_queue),
        job.id,
    ), "the acquired cap slot outlived the node's completion"
    assert [
        r["job_id"]
        for r in await wf_pool.fetch(
            f'SELECT job_id FROM "{wf_schema}".reservation_slots '  # noqa: S608  # Why: validated fixture schema; values are $-bound.
            "WHERE bucket_name = $1",
            retired_cap.name,
        )
    ] == [holders[retired_cap.name][0]], (
        "the retired label's saturated cap moved: the node must never have touched it"
    )
    assert (
        await wf_pool.fetchval(
            f'SELECT queue FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: validated fixture schema; values are $-bound.
            job.id,
        )
        == "default"
    ), "the completed node's stored label changed"


# ── the exemptions and the fail-closed arms ────────────────────────────


@pytest.mark.parametrize(
    "row_kind",
    [
        pytest.param("wf_after_terminal_effect", id="post-terminal-effect"),
        pytest.param("loop.escalation", id="loop-escalation"),
    ],
)
async def test_rows_outside_the_runs_graph_never_take_its_seats(
    row_kind: str,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """A run's post-terminal obligation leaf and its loop escalation row acquire
    nothing and are never blocked by the run's own seats: both run after the
    root terminalised, i.e. after the seats were released — taking one would
    deadlock the run against itself."""
    suffix = _suffix()
    bucket = f"gate-effect-{suffix}"
    name = f"run_reservation_effect_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    instance = ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, instance)
    try:
        flow_id = await _create_run(wf_pool, wf_schema, app, name)
        # The ordinary graph already ran: the effect is the only dispatchable row
        # left, which is exactly the state a post-terminal effect exists in.
        await wf_pool.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "  # noqa: S608
            "finished_at = clock_timestamp() WHERE step_key = 'leaf' "
            "AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        # The run's seat is held elsewhere (the run finished; a second run now
        # owns the bucket) — the effect must still run.
        await _hold_seat(wf_conn, wf_schema, bucket, await _stage_live_root(wf_conn, wf_schema))
        effect_id = JobId(new_uuid())
        await wf_pool.execute(
            f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608
            "(id, actor, queue, payload, status, step_key, metadata, max_attempts, retry_kind, "
            "fairness_key) VALUES ($1, 'wf', 'default', '{}'::jsonb, 'pending', $4, "
            "$2::jsonb, 1, 'transient', $3)",
            effect_id,
            json.dumps(
                {"flow_id": str(flow_id)}
                | (
                    {"wf_after_terminal_effect": "on_exhaustion"}
                    if row_kind == "wf_after_terminal_effect"
                    else {}
                )
            ),
            str(flow_id),
            row_kind,
        )
        job = await _claim_next(wf_pool, wf_schema, worker_id)
        assert job.id == effect_id
        gate = await _gate(_registry(wf_schema, (bucket, 1)), job, wf_pool, wf_schema, worker_id)
        assert gate.denied is None and gate.dependency_failure is None, (
            f"{row_kind} was blocked by its run's own seats"
        )
        seats = await wf_pool.fetch(
            f'SELECT job_id FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )
        assert [r["job_id"] for r in seats] != [flow_id], f"{row_kind} took the run's seat"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


@pytest.mark.parametrize(
    "stamp",
    [
        pytest.param(["not-registered-elsewhere"], id="unknown-bucket"),
        pytest.param("run-lock-malformed", id="not-a-list"),
        pytest.param([{"bucket": "nested"}], id="not-names"),
        pytest.param([None], id="null-name"),
    ],
)
async def test_a_run_level_stamp_this_worker_cannot_honour_parks_fail_closed(
    stamp: object,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """An unresolvable or malformed run-level stamp is never admitted
    unprotected: the node parks budget-free with the arm named on its record, so
    the operator sees which declaration is wrong."""
    suffix = _suffix()
    name = f"run_reservation_fail_closed_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    flow_id = await _create_run(wf_pool, wf_schema, app, name)
    await wf_pool.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb '  # noqa: S608
        "WHERE id = $1",
        flow_id,
        json.dumps({"run_reservations": stamp}),
    )
    job = await _claim_next(wf_pool, wf_schema, worker_id)

    gate = await _gate(_registry(wf_schema), job, wf_pool, wf_schema, worker_id)

    assert gate.dependency_failure is not None, "the gate admitted the node unprotected"
    assert gate.denied is None
    assert gate.parked_kind in (
        "flow-run-reservation-unknown-bucket",
        "flow-run-reservation-metadata-malformed",
    ), gate.parked_kind
    deps = _deps(wf_pool, wf_schema)
    await _snooze_flow_denial(_backend(deps), job, worker_id, deps, gate)
    row = await _job_columns(wf_pool, wf_schema, job.id)
    assert (row["rate_limit_blocked_count"], row["snooze_count"]) == (1, 0)
    assert _meta(row)["released_reason"] == "flow-rate-limit-parked"
    assert _meta(row)["parked"] == gate.parked_kind


async def test_a_non_string_run_bucket_is_malformed_even_when_its_text_is_registered(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """JSONB's text conversion must not launder a malformed numeric member into
    a valid reservation name when that text happens to be registered."""
    suffix = _suffix()
    name = f"run_reservation_non_string_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    flow_id = await _create_run(wf_pool, wf_schema, app, name)
    await wf_pool.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb '  # noqa: S608
        "WHERE id = $1",
        flow_id,
        json.dumps({"run_reservations": [1]}),
    )
    await _materialise(
        wf_pool,
        wf_schema,
        ConcurrencyReservation(name="1", slots=1, lease=timedelta(seconds=30), schema=wf_schema),
    )
    job = await _claim_next(wf_pool, wf_schema, worker_id)

    gate = await _gate(_registry(wf_schema, ("1", 1)), job, wf_pool, wf_schema, worker_id)

    assert gate.dependency_failure is not None
    assert gate.parked_kind == "flow-run-reservation-metadata-malformed"
    assert (
        await wf_pool.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".reservation_slots WHERE job_id = $1',  # noqa: S608
            flow_id,
        )
        == 0
    )


async def test_a_guarded_run_without_a_registry_parks_fail_closed(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A worker with no rate-limit registry cannot take the run's declared
    exclusion. It must park the node as unavailable rather than treating the
    no-CAPS configuration as permission to run unprotected."""
    suffix = _suffix()
    bucket = f"gate-no-registry-{suffix}"
    name = f"run_reservation_no_registry_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _create_run(wf_pool, wf_schema, app, name)
    job = await _claim_next(wf_pool, wf_schema, worker_id)

    gate = await _gate(None, job, wf_pool, wf_schema, worker_id)

    assert gate.denied is None
    assert gate.dependency_failure is not None
    assert gate.parked_kind == "flow-run-reservation-dependency-failure"
    deps = _deps(wf_pool, wf_schema)
    await _snooze_flow_denial(_backend(deps), job, worker_id, deps, gate)
    row = await _job_columns(wf_pool, wf_schema, job.id)
    assert row["status"] == "scheduled"
    assert (row["rate_limit_blocked_count"], row["snooze_count"]) == (1, 0)


# ── the structural deadlock: the waiting ancestors hold every slot ──────


class _Chain:
    """A staged ``parent_flow_id`` chain over hand-built roots: each ancestor
    waits on its child through a held ``__child__:<id>`` signal, and the topmost
    holds the bucket everybody below is denied."""

    def __init__(self, schema: str) -> None:
        self.schema = schema
        self.ids: list[JobId] = []

    async def stage(
        self,
        conn: asyncpg.Connection,
        depth: int,
        *,
        bucket: str,
        waiting: bool = True,
        expires_at: datetime | None = None,
        ancestors_terminal: bool = False,
    ) -> JobId:
        """Stage *depth* ancestors above the returned (deepest) child root."""
        parent: JobId | None = None
        for index in range(depth + 1):
            root = JobId(new_uuid())
            self.ids.append(root)
            await conn.execute(
                f'INSERT INTO "{self.schema}".jobs '  # noqa: S608  # Why: the fixture's own validated schema.
                "(id, actor, queue, payload, status, step_key, metadata, max_attempts, "
                "retry_kind) VALUES ($1, 'wf', 'default', '{}'::jsonb, $2, '__flow__', "
                "$3::jsonb, 1, 'transient')",
                root,
                # A terminal ancestor is a CANCELLED one: G7 tolerates a
                # cancelled root whose rows lag in any direction, while a
                # hand-built nodeless 'succeeded' root would (rightly) red it.
                "cancelled" if ancestors_terminal and index != depth else "running",
                json.dumps(
                    {"workflow": "staged"}
                    | ({"parent_flow_id": str(parent)} if parent is not None else {})
                ),
            )
            if parent is not None:
                # The ANCESTOR waits on the child below it: that direction is
                # what makes the chain a chain of joins rather than of spawns.
                await self.hold(conn, parent, root, waiting=waiting, expires_at=expires_at)
            parent = root
        # The last root is the denied (child) flow; its parent is `parent`.
        child = self.ids[-1]
        if depth:
            topmost = self.ids[0]
            await conn.execute(
                f'UPDATE "{self.schema}".reservation_slots SET job_id = $1, '  # noqa: S608
                "acquired_at = clock_timestamp(), last_used_at = clock_timestamp() "
                "WHERE bucket_name = $2 AND slot_index = 0",
                topmost,
                bucket,
            )
        return child

    async def hold(
        self,
        conn: asyncpg.Connection,
        parent: JobId,
        child: JobId,
        *,
        waiting: bool,
        expires_at: datetime | None,
    ) -> None:
        if not waiting:
            return
        await conn.execute(
            f'INSERT INTO "{self.schema}".wf_signals '  # noqa: S608
            "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status, "
            "expires_at) VALUES ($1, $2, 'spawn', $3, $4, $5, 'held', $6)",
            JobId(new_uuid()),
            parent,
            f"__child__:{child}",
            len(self.ids),
            str(new_uuid()),
            expires_at,
        )


async def _stage_bucket(pool: asyncpg.Pool, schema: str, bucket: str, slots: int = 1) -> None:
    await sync_slots(
        [
            ConcurrencyReservation(
                name=bucket, slots=slots, lease=timedelta(seconds=30), schema=schema
            )
        ],
        pool,
        schema=schema,
    )


async def test_a_chain_deeper_than_the_spawn_depth_bound_is_walked_to_its_top(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The probe never truncates at ``DEFAULT_SPAWN_MAX_DEPTH``: with the holder
    40 hops up a custom-depth chain, an unexamined link would be misread as
    ordinary contention and the child would snooze forever."""
    from taskq.workflows import DEFAULT_SPAWN_MAX_DEPTH

    suffix = _suffix()
    bucket = f"gate-deep-{suffix}"
    await _stage_bucket(wf_pool, wf_schema, bucket)
    chain = _Chain(wf_schema)
    try:
        child = await chain.stage(wf_conn, DEFAULT_SPAWN_MAX_DEPTH + 8, bucket=bucket, waiting=True)
        ancestors = await asyncio.wait_for(
            blocking_ancestor_roots(
                wf_pool,
                render_workflow_sql(wf_schema),
                flow_id=child,
                bucket_name=bucket,
            ),
            timeout=_PROBE_BOUND_S,
        )
        assert ancestors == (chain.ids[0],), (
            "the probe did not reach the holder beyond DEFAULT_SPAWN_MAX_DEPTH"
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_a_cyclic_parent_graph_terminates_and_still_proves_the_deadlock(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A ``parent_flow_id`` cycle must end the walk, not spin: the probe returns
    a determinate answer within its bound, and the holder it reaches is the same
    verdict an acyclic chain would give."""
    suffix = _suffix()
    bucket = f"gate-cycle-{suffix}"
    child = JobId(new_uuid())
    ancestor = JobId(new_uuid())
    await _stage_bucket(wf_pool, wf_schema, bucket)
    try:
        for root, parent in ((child, ancestor), (ancestor, child)):
            await wf_conn.execute(
                f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608
                "(id, actor, queue, payload, status, step_key, metadata, max_attempts, "
                "retry_kind) VALUES ($1, 'wf', 'default', '{}'::jsonb, 'running', "
                "'__flow__', $2::jsonb, 1, 'transient')",
                root,
                json.dumps({"workflow": "staged", "parent_flow_id": str(parent)}),
            )
        # Each side waits on the other through an unbounded child join.
        for parent, held_child in ((ancestor, child), (child, ancestor)):
            await wf_conn.execute(
                f'INSERT INTO "{wf_schema}".wf_signals '  # noqa: S608
                "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status) "
                "VALUES ($1, $2, 'spawn', $3, 1, $4, 'held')",
                JobId(new_uuid()),
                parent,
                f"__child__:{held_child}",
                str(new_uuid()),
            )
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".reservation_slots SET job_id = $1, '  # noqa: S608
            "acquired_at = clock_timestamp(), last_used_at = clock_timestamp() "
            "WHERE bucket_name = $2 AND slot_index = 0",
            ancestor,
            bucket,
        )

        ancestors = await asyncio.wait_for(
            blocking_ancestor_roots(
                wf_pool,
                render_workflow_sql(wf_schema),
                flow_id=child,
                bucket_name=bucket,
            ),
            timeout=_PROBE_BOUND_S,
        )
        assert ancestors == (ancestor,)
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


@pytest.mark.parametrize(
    "shape",
    [
        pytest.param("fire-and-forget", id="fire-and-forget"),
        pytest.param("bounded-wait", id="bounded-wait"),
        pytest.param("expired-wait", id="expired-wait"),
        pytest.param("terminal-ancestor", id="terminal-ancestor"),
        pytest.param("non-ancestor-holder", id="non-ancestor-holder"),
    ],
)
async def test_every_shape_that_is_merely_contention_backs_off_instead(
    shape: str, wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """Only a proven permanent deadlock fails the child. A fire-and-forget spawn,
    a join with a live or expired finite deadline, an already-terminal ancestor,
    and a bucket whose other slot is held by an unrelated run are all capacity
    contention the waiter outlives — the probe says so and the child keeps
    backing off."""
    suffix = _suffix()
    bucket = f"gate-contention-{suffix}"
    chain = _Chain(wf_schema)
    await _stage_bucket(
        wf_pool, wf_schema, bucket, slots=2 if shape == "non-ancestor-holder" else 1
    )
    try:
        child = await chain.stage(
            wf_conn,
            3,
            bucket=bucket,
            waiting=shape != "fire-and-forget",
            expires_at=(
                datetime.now(UTC) + timedelta(seconds=30)
                if shape == "bounded-wait"
                else datetime.now(UTC) - timedelta(seconds=1)
                if shape == "expired-wait"
                else None
            ),
            ancestors_terminal=shape == "terminal-ancestor",
        )
        if shape == "non-ancestor-holder":
            await _hold_seat(
                wf_conn,
                wf_schema,
                bucket,
                await _stage_live_root(wf_conn, wf_schema),
                slot_index=1,
            )
        ancestors = await asyncio.wait_for(
            blocking_ancestor_roots(
                wf_pool,
                render_workflow_sql(wf_schema),
                flow_id=child,
                bucket_name=bucket,
            ),
            timeout=_PROBE_BOUND_S,
        )
        assert ancestors == (), f"{shape} was misread as a structural deadlock: {ancestors}"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_keyed_registry_capacity_is_not_an_ancestor_bucket_deadlock(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The keyed registry's entry cap is not capacity of the base-named bucket.

    Materialization reports that cap with the ref's base name. An ancestor can
    independently hold a run bucket of that name; treating the materialization
    failure as proof that the ancestor occupies the child's denied bucket would
    terminal-fail a child that should back off until registry capacity frees.
    """
    suffix = _suffix()
    base = f"gate-registry-cap-{suffix}"
    concrete = f"{base}:acme"
    keyed = KeyedReservationRef.typed(
        _GateInput,
        base_name=base,
        key_fn=lambda value: value.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    name = f"run_reservation_registry_cap_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _stage_bucket(wf_pool, wf_schema, base)
    lineage = _Chain(wf_schema)
    try:
        await lineage.stage(wf_conn, 1, bucket=base, waiting=True)
        ancestor = lineage.ids[0]
        child = await _create_run(wf_pool, wf_schema, app, name, parent=ancestor)
        await lineage.hold(wf_conn, ancestor, child, waiting=True, expires_at=None)
        # The concrete step stamp is the shape a dynamically resolved keyed row
        # carries; the registry still has to materialize it at admission.
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb '  # noqa: S608
            "WHERE step_key = 'leaf' AND (metadata->>'flow_id')::uuid = $1",
            child,
            json.dumps({"reservations": [concrete]}),
        )
        registry = RateLimitRegistry()
        registry.register_keyed_reservation_ref(keyed)
        deps = _deps(wf_pool, wf_schema)
        deps.settings.max_keyed_reservations = 1
        await registry.materialize_keyed_reservations(
            [f"{base}:other"], settings=deps.settings, pg_pool=wf_pool
        )
        job = await _claim_next(wf_pool, wf_schema, worker_id)

        gate = await _flow_rate_limit_gate(
            registry, SystemClock(), job, worker_id, deps, job_log=LOG
        )

        assert gate.denied is not None and gate.denied.bucket_name == base
        assert gate.conflict is None, (
            "the registry's key cap was misread as the ancestor occupying the "
            "child's denied concrete bucket"
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = ANY($1)',  # noqa: S608
            [base, f"{base}:other"],
        )


async def test_a_run_level_keyed_materialisation_cap_parks_the_row_without_admitting_it(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A RUN-LEVEL keyed declaration the registry cannot materialise is a denial.

    The plan resolves the run's declared buckets before any seat is taken, and
    the take phase hands an unseatable attempt back untouched — so the plan's
    own entry-cap denial has to survive it and reach the gate's park. Dropping
    it there would run the body with NO seat held, the unprotected admission the
    whole gate exists to prevent, and it would be paced by a lease price the
    seat-less denial has no business carrying.
    """
    suffix = _suffix()
    base = f"gate-run-registry-cap-{suffix}"
    keyed = KeyedReservationRef.typed(
        _GateInput,
        base_name=base,
        key_fn=lambda value: value.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    name = f"run_reservation_run_registry_cap_{suffix}"
    app = _leaf_app(name, run_reservations=(keyed,))  # pyright: ignore[reportArgumentType]  # Why: the helper's declaration face accepts the keyed union, not only the strings its other callers use.
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    deps = _deps(wf_pool, wf_schema)
    deps.settings.max_keyed_reservations = 1
    registry = RateLimitRegistry()
    registry.register_keyed_reservation_ref(keyed)
    try:
        await registry.materialize_keyed_reservations(
            [f"{base}:other"], settings=deps.settings, pg_pool=wf_pool
        )
        claim = await FlowRunner(app.get(name), wf_pool, wf_schema).create_flow(
            input=_GateInput(tenant="acme")
        )
        job = await _claim_next(wf_pool, wf_schema, worker_id)

        gate = await _flow_rate_limit_gate(
            registry, SystemClock(), job, worker_id, deps, job_log=LOG
        )

        assert gate.denied is not None and gate.dependency_failure is None, (
            f"the gate admitted a guarded node it could not seat: {gate}"
        )
        assert gate.conflict is None
        assert (
            await wf_pool.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots WHERE job_id = $1',  # noqa: S608
                claim.flow_id,
            )
            == 0
        ), "the gate took a seat for the run it then denied"
        delay, outcome, denial_reason = _flow_denial_terms(gate, job)
        assert (outcome, denial_reason) == ("reservation_denied", "capacity")
        # The first ladder rung (1s ±20%), never the store's 5s lease-priced
        # default: a run seat has no lease, so its waiter is paced by its own
        # patience.
        assert timedelta(seconds=0.8) <= delay <= timedelta(seconds=1.2), delay
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = ANY($1)',  # noqa: S608
            [base, f"{base}:other", f"{base}:acme"],
        )


async def test_a_terminal_childs_post_terminal_effect_is_not_an_ancestor_deadlock(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A real dynamically keyed terminal effect outlives its child's root and
    cannot hold up the parent's join, so its capacity wait is not a deadlock."""
    suffix = _suffix()
    base = f"gate-terminal-child-effect-{suffix}"
    bucket = f"{base}:acme"
    name = f"run_reservation_terminal_effect_{suffix}"
    keyed = KeyedReservationRef.typed(
        _GateInput,
        base_name=base,
        key_fn=lambda value: value.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )

    async def fail_work(ctx: StepContext, record: _GateInput) -> _LeafOut:
        raise RuntimeError("exhaust the record so its terminal effect materialises")

    async def effect_body(ctx: StepContext, event: ExhaustionEvent) -> None:
        return None

    effect = TerminalEffect(
        body=effect_body,
        policy=ExecutionPolicy(actor="wf", queue="default", reservations=(keyed,)),
    )
    record_chain = Chain(
        name=f"run_reservation_terminal_effect_chain_{suffix}",
        start="work",
        steps={
            "work": Step(
                body=fail_work,
                outcomes=_LeafOut,
                policy=ExecutionPolicy(
                    retry=RetrySpec(
                        policy=RetryPolicy(max_attempts=1, jitter=0),
                        on_exhaustion=effect,
                    )
                ),
            )
        },
    )
    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[object]:
        async def source(ctx: StepContext) -> None:
            await ctx.emit_batch(
                [
                    chain_start(
                        record_chain,
                        {"tenant": "acme"},
                        map_index=0,
                        trace_id="record-0",
                    )
                ],
                cursor={"page": 0},
            )

        return build(chain_source(record_chain, source, key="source"))

    compiled = app.get(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    registry = RateLimitRegistry()
    registry.register_keyed_reservation_ref(keyed)
    deps = _deps(wf_pool, wf_schema)
    lineage = _Chain(wf_schema)
    try:
        parent = await lineage.stage(wf_conn, 0, bucket=bucket, waiting=True)
        await _stage_bucket(wf_pool, wf_schema, bucket)
        await _hold_seat(wf_conn, wf_schema, bucket, parent)
        child = (
            await FlowRunner(compiled, wf_pool, wf_schema).create_flow(
                root_metadata_extra={"parent_flow_id": str(parent), "parent_step_key": "spawn"}
            )
        ).flow_id
        await lineage.hold(wf_conn, parent, child, waiting=True, expires_at=None)

        async def execute_next() -> str:
            claimed = await _claim_next(wf_pool, wf_schema, worker_id)
            admission = await _gate(registry, claimed, wf_pool, wf_schema, worker_id)
            assert admission.conflict is None
            return await _dispatch_flow_job(
                deps=deps,
                backend=_backend(deps),
                job=claimed,
                worker_id=worker_id,
                enqueuer=_NoEnqueuer(),
                flow_seam=_seam(),
                header=admission.header,
            )

        assert await execute_next() == "succeeded"  # source emits the record
        assert await execute_next() == "laddered"  # work exhausts and writes the effect intent
        await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema), batch_size=10)
        assert (
            await wf_conn.fetchval(
                f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608
                child,
            )
            == "failed"
        )
        assert await drain_outbox(wf_pool, render_workflow_sql(wf_schema)) == 1

        job = await _claim_next(wf_pool, wf_schema, worker_id)
        assert job.metadata["wf_after_terminal_effect"] is True
        assert job.metadata["reservations"] == [bucket], (
            "the effect did not resolve its bucket from the emitted record"
        )
        gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)

        assert gate.denied is not None, "the live ancestor should occupy the effect's bucket"
        assert gate.conflict is None, (
            "a terminal child's post-terminal effect cannot block the parent's child join"
        )
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


@pytest.mark.parametrize("operation", ["header", "ancestor"], ids=lambda value: value)
async def test_admission_reads_bound_a_query_that_never_answers(operation: str) -> None:
    """The dispatcher bound covers the statement, not only pool checkout.

    The worker pool deliberately has no client command timeout. A black-holed
    header read or ancestor probe must therefore end inside its own scope so the
    gate can park the claim as unavailable instead of losing a consumer forever.
    """

    class _HangingQueryPool:
        def __init__(self) -> None:
            self.query_started = asyncio.Event()

        def acquire(self, *, timeout: float | None = None) -> Any:
            del timeout
            owner = self

            class _Acquire:
                async def __aenter__(self) -> Any:
                    return owner

                async def __aexit__(self, *_exc: object) -> None:
                    return None

            return _Acquire()

        async def _hang(self) -> None:
            self.query_started.set()
            await asyncio.Event().wait()

        async def fetchrow(self, _sql: str, *_args: object) -> None:
            await self._hang()

        async def fetchval(self, _sql: str, *_args: object) -> None:
            await self._hang()

    pool = _HangingQueryPool()

    async def _call() -> object:
        if operation == "header":
            return await read_claimed_flow_header(
                cast("asyncpg.Pool", pool),
                "taskq",
                JobId(new_uuid()),
                acquire_timeout=0,
            )
        return await blocking_ancestor_roots(
            cast("asyncpg.Pool", pool),
            render_workflow_sql("taskq"),
            flow_id=JobId(new_uuid()),
            bucket_name="tenant-lock",
            acquire_timeout=0,
        )

    task = asyncio.create_task(_call())
    await asyncio.wait_for(pool.query_started.wait(), timeout=1)
    for _ in range(20):
        if task.done():
            break
        await asyncio.sleep(0)
    if not task.done():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        pytest.fail(f"{operation} remained pending after its query deadline")
    with pytest.raises(TimeoutError):
        await task


async def test_a_top_level_flow_never_runs_the_probe(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A top-level run has no ancestors to wait on it: its denial costs no probe
    at all (the check is a child-flow question), so a saturated bucket parks it
    on the ordinary ladder with no extra round trip."""
    suffix = _suffix()
    bucket = f"gate-top-level-{suffix}"
    name = f"run_reservation_top_level_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    instance = ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, instance)
    try:
        await _hold_seat(wf_conn, wf_schema, bucket, await _stage_live_root(wf_conn, wf_schema))
        await _create_run(wf_pool, wf_schema, app, name)
        job = await _claim_next(wf_pool, wf_schema, worker_id)
        prober = _ProbeCounter(wf_pool)
        gate = await _flow_rate_limit_gate(
            _registry(wf_schema, (bucket, 1)),
            SystemClock(),
            job,
            worker_id,
            _replace_pool(_deps(wf_pool, wf_schema), prober.pool),
            job_log=LOG,
        )
        assert gate.denied is not None and gate.conflict is None
        assert prober.probes == 0, "a top-level flow paid for an ancestor probe"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


@pytest.mark.parametrize("denied_scope", ["run", "dynamic-step"])
async def test_a_child_flow_in_a_waiting_ancestor_deadlock_fails_and_wakes_the_parent(
    denied_scope: str,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    pg_dsn: str,
) -> None:
    """The end of the deadlock: the child's claimed node fails deterministically
    with the class on its record (attempt one — no budget spent, no snooze loop),
    the child run terminalises failed, its seat obligation is settled, and the
    waiting parent's join is delivered so the parent can move on."""
    suffix = _suffix()
    base = f"gate-deadlock-{suffix}"
    keyed = denied_scope == "dynamic-step"
    bucket = f"{base}:acme" if keyed else base
    name = f"run_reservation_deadlock_{suffix}"
    keyed_ref = KeyedReservationRef.typed(
        _GateInput,
        base_name=base,
        key_fn=lambda value: value.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    declaration: object = keyed_ref if keyed else bucket
    app = _leaf_app(
        name,
        run_reservations=(declaration,) if denied_scope == "run" else None,
    )
    if denied_scope == "dynamic-step":
        app = WorkflowApp()
        record_chain = Chain(
            name=f"run_reservation_deadlock_chain_{suffix}",
            start="work",
            steps={
                "work": Step(
                    body=_dynamic_reservation_work,
                    outcomes=_LeafOut,
                    policy=ExecutionPolicy(reservations=(keyed_ref,)),
                )
            },
        )

        @app.workflow(name)
        def dynamic_flow() -> Promise[object]:
            async def source(ctx: StepContext) -> None:
                await ctx.emit_batch(
                    [
                        chain_start(
                            record_chain,
                            {"tenant": "acme"},
                            map_index=0,
                            trace_id="record-0",
                        )
                    ],
                    cursor={"page": 0},
                )

            return build(chain_source(record_chain, source, key="source"))

    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    instance = ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, instance)
    registry = _registry(wf_schema, (bucket, 1))
    if keyed:
        # Production boot carries the declaration, not every concrete key. The
        # gate must materialize this denied child bucket from that ref.
        registry = RateLimitRegistry()
        registry.register_keyed_reservation_ref(keyed_ref)
    chain = _Chain(wf_schema)
    try:
        # Two staged ancestors above the real child: each waits on the one below
        # through an unbounded child join, and the topmost holds the bucket.
        spawner = await chain.stage(wf_conn, 2, bucket=bucket, waiting=True)
        child = await _create_run(wf_pool, wf_schema, app, name, parent=spawner)
        await chain.hold(wf_conn, spawner, child, waiting=True, expires_at=None)

        deps = _deps(wf_pool, wf_schema)
        if denied_scope == "dynamic-step":
            # The source is ordinary admitted work. Its emitted record is the
            # first point at which the chain step's conflicting key exists.
            source_job = await _claim_next(wf_pool, wf_schema, worker_id)
            source_gate = await _gate(registry, source_job, wf_pool, wf_schema, worker_id)
            assert source_gate.denied is None and source_gate.conflict is None
            assert (
                await _dispatch_flow_job(
                    deps=deps,
                    backend=_backend(deps),
                    job=source_job,
                    worker_id=worker_id,
                    enqueuer=_NoEnqueuer(),
                    flow_seam=_seam(),
                    header=source_gate.header,
                )
                == "succeeded"
            )

        job = await _claim_next(wf_pool, wf_schema, worker_id)
        gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)
        assert gate.conflict is not None, "the gate did not prove the structural deadlock"
        assert gate.conflict.ancestors == (chain.ids[0],)
        assert gate.conflict.buckets == (bucket,)

        outcome = await _dispatch_flow_job(
            deps=deps,
            backend=_backend(deps),
            job=job,
            worker_id=worker_id,
            enqueuer=_NoEnqueuer(),
            flow_seam=_seam(),
            header=gate.header,
            admission_refusal=gate.conflict,
        )

        # The tail's label is the ladder's (a terminal failure reports through it);
        # the ROW is the truth, and it is asserted below.
        assert outcome in ("laddered", "failed"), outcome
        node = await wf_conn.fetchrow(
            f'SELECT status, attempt, error_class, snooze_count FROM "{wf_schema}".jobs '  # noqa: S608
            "WHERE id = $1",
            job.id,
        )
        assert node is not None
        assert (node["status"], node["attempt"]) == ("failed", 1), (
            "the deterministic refusal spent retry budget"
        )
        assert node["error_class"] == RunReservationAncestorConflictError.__name__
        assert node["snooze_count"] == 0, "the deadlock was parked as a snooze"
        root = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608
            child,
        )
        assert root == "failed", f"the child run did not terminate failed: {root}"
        assert (
            await wf_pool.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608
                "WHERE job_id = $1",
                child,
            )
            == 0
        ), "the failed child left a seat behind"
        # The waiting parent's join resolves off the child's terminal.
        await sweep_child_joins(wf_pool, render_workflow_sql(wf_schema))
        delivered = await wf_conn.fetchval(
            f'SELECT status FROM "{wf_schema}".wf_signals '  # noqa: S608
            "WHERE workflow_id = $1 AND signal_name = $2",
            spawner,
            f"__child__:{child}",
        )
        assert delivered == "delivered", "the waiting parent was never woken"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_a_terminal_child_with_nothing_live_is_finalised_by_the_maintenance_leg(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The unguarded child's half of the same claim: a child that declares no run
    seats of its own still needs its root ended once its only node failed, and the
    maintenance leg is the door that does it."""
    suffix = _suffix()
    name = f"run_reservation_unguarded_child_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    flow_id = await _create_run(wf_pool, wf_schema, app, name)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2, finished_at = clock_timestamp() '  # noqa: S608
        "WHERE step_key = 'leaf' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
        "failed",
    )
    await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema), batch_size=10)
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608
        flow_id,
    )
    assert status == "failed", f"the maintenance leg did not end the child run: {status}"


# ── the test doubles ────────────────────────────────────────────────────


def _seam() -> Any:
    from taskq.workflows import _worker_execution

    return _worker_execution


def _replace_pool(deps: WorkerDeps, pool: Any) -> WorkerDeps:
    """The same deps over a recording proxy (one pool for every role)."""
    return WorkerDeps(
        settings=deps.settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )


class _NoEnqueuer:
    """The door's enqueuer knob: these flows write no sub-jobs."""


class _RecordingConn:
    def __init__(self, owner: _SqlObserver, conn: asyncpg.Connection) -> None:
        self._owner = owner
        self._conn = conn

    async def execute(self, sql: str, *args: object) -> str:
        self._owner.observe(sql)
        return await self._conn.execute(sql, *args)

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        self._owner.observe(sql)
        return await self._conn.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: object) -> asyncpg.Record | None:
        self._owner.observe(sql)
        return await self._conn.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args: object) -> object:
        self._owner.observe(sql)
        return await self._conn.fetchval(sql, *args)

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class _RecordingAcquire:
    def __init__(self, owner: _SqlObserver, inner: Any) -> None:
        self._owner = owner
        self._inner = inner

    async def __aenter__(self) -> _RecordingConn:
        return _RecordingConn(self._owner, await self._inner.__aenter__())

    async def __aexit__(self, *exc: object) -> object:
        return await self._inner.__aexit__(*exc)


class _RecordingPool:
    def __init__(self, owner: _SqlObserver) -> None:
        self._owner = owner

    def acquire(self, **kwargs: object) -> _RecordingAcquire:
        return _RecordingAcquire(self._owner, self._owner.real_pool.acquire(**kwargs))

    def __getattr__(self, name: str) -> object:
        return getattr(self._owner.real_pool, name)


class _SqlObserver:
    """A pool proxy that counts the statements matching one question.

    ``pool`` IS the proxy (what the caller hands the code under test);
    ``real_pool`` is the connection source behind it.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self.real_pool = pool
        self.statements = 0
        self.samples: list[str] = []
        self.pool = cast("asyncpg.Pool", _RecordingPool(self))

    def matches(self, sql: str) -> bool:  # pragma: no cover - overridden
        raise NotImplementedError

    def observe(self, sql: str) -> None:
        if self.matches(sql):
            self.statements += 1
            self.samples.append(sql.splitlines()[0][:120])


class _RunSlotStatementCounter(_SqlObserver):
    """Counts statements naming ``reservation_slots`` (the run-reservation
    surface)."""

    def matches(self, sql: str) -> bool:
        return "reservation_slots" in sql


class _NodeReadCounter(_SqlObserver):
    """Counts the claimed-node header reads (the one primary-key read the gate
    and the execution door share)."""

    def matches(self, sql: str) -> bool:
        return "root.metadata->>'workflow'" in sql

    @property
    def node_reads(self) -> int:
        return self.statements


class _ProbeCounter(_SqlObserver):
    """Counts the ancestor-deadlock probes."""

    def matches(self, sql: str) -> bool:
        return "waiting_ancestors" in sql

    @property
    def probes(self) -> int:
        return self.statements


async def test_a_step_level_rate_limit_denial_is_a_rate_limit_park_not_a_snooze(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The flow path's own vocabulary now matches the vanilla path's: a rate
    limit's denial parks the row as ``rate_limit_denied`` (its own counter), not
    as an actor-requested snooze."""
    from taskq.ratelimit.token_bucket import TokenBucket

    suffix = _suffix()
    limit = f"gate-rate-limit-{suffix}"
    name = f"run_reservation_rate_limit_{suffix}"
    app = WorkflowApp()

    @app.actor(queue="default", max_attempts=3)
    async def leaf(ctx: StepContext) -> _LeafOut:
        return _LeafOut()

    @app.workflow(name)
    def flow() -> Promise[object]:
        return build(
            step(
                leaf,
                key="leaf",
                rate_limits=(TokenBucket(limit, capacity=1, refill_per_second=0.0),),
            )
        )

    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    registry = RateLimitRegistry()
    bucket = TokenBucket(limit, capacity=1, refill_per_second=0.0, backend="memory")
    registry.register(bucket)
    await _create_run(wf_pool, wf_schema, app, name)
    job = await _claim_next(wf_pool, wf_schema, worker_id)
    # Spend the only token: the node's own acquire is then denied.
    await bucket.acquire(clock=SystemClock())

    gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)

    assert gate.denied is not None and gate.denied.source != "reservation"
    delay, outcome, reason = _flow_denial_terms(gate, job)
    assert (outcome, reason) == ("rate_limit_denied", "capacity")
    assert delay == gate.denied.retry_after, (
        "a rate limit's own retry hint is the cadence; the run-seat ladder is not"
    )
    deps = _deps(wf_pool, wf_schema)
    await _snooze_flow_denial(_backend(deps), job, worker_id, deps, gate)
    row = await _job_columns(wf_pool, wf_schema, job.id)
    assert (row["rate_limit_blocked_count"], row["snooze_count"]) == (1, 0)


async def test_a_store_outage_at_admission_parks_the_row_unavailable(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The admission read is the gate's own dependency boundary: if it fails, the
    gate cannot know whether the run is guarded, so it parks the row as an
    UNAVAILABLE denial (budget-free) rather than admit it unprotected or kill the
    consumer loop."""
    suffix = _suffix()
    name = f"run_reservation_outage_{suffix}"
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _create_run(wf_pool, wf_schema, _leaf_app(name), name)
    job = await _claim_next(wf_pool, wf_schema, worker_id)
    deps = _deps(wf_pool, wf_schema)

    with patch(
        "taskq.workflows._worker_execution.read_claimed_flow_header",
        side_effect=ConnectionError("the store is unreachable"),
    ):
        gate = await _gate(_registry(wf_schema), job, wf_pool, wf_schema, worker_id)

    assert gate.dependency_failure is not None
    assert gate.parked_kind == "flow-run-reservation-dependency-failure"
    delay, outcome, reason = _flow_denial_terms(gate, job)
    assert (outcome, reason) == ("reservation_denied", "unavailable")
    assert delay == timedelta(seconds=10), "the fail-closed park is budget-free backpressure"
    await _snooze_flow_denial(_backend(deps), job, worker_id, deps, gate)
    row = await _job_columns(wf_pool, wf_schema, job.id)
    assert (row["rate_limit_blocked_count"], row["snooze_count"]) == (1, 0)
    assert _meta(row)["parked"] == "flow-run-reservation-dependency-failure"


async def test_a_store_outage_taking_the_run_seat_parks_the_row_unavailable(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The acquire itself is a dependency boundary too: a store failure after
    the header read must park the claimed row as unavailable, not escape the
    gate and leave the row running until lease reclaim."""
    suffix = _suffix()
    bucket = f"gate-acquire-outage-{suffix}"
    name = f"run_reservation_acquire_outage_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    instance = ConcurrencyReservation(
        name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await _materialise(wf_pool, wf_schema, instance)
    try:
        await _create_run(wf_pool, wf_schema, app, name)
        job = await _claim_next(wf_pool, wf_schema, worker_id)
        deps = _deps(wf_pool, wf_schema)

        with patch(
            "taskq.workflows._run_reservations.acquire_run_reservations",
            side_effect=ConnectionError("the store failed during run-seat acquisition"),
        ):
            gate = await _gate(
                _registry(wf_schema, (bucket, 1)), job, wf_pool, wf_schema, worker_id
            )

        assert gate.denied is None
        assert gate.dependency_failure is not None
        assert gate.parked_kind == "flow-run-reservation-dependency-failure"
        delay, outcome, reason = _flow_denial_terms(gate, job)
        assert (outcome, reason) == ("reservation_denied", "unavailable")
        assert delay == timedelta(seconds=10)
        await _snooze_flow_denial(_backend(deps), job, worker_id, deps, gate)
        row = await _job_columns(wf_pool, wf_schema, job.id)
        assert row["status"] == "scheduled"
        assert (row["rate_limit_blocked_count"], row["snooze_count"]) == (1, 0)
        assert _meta(row)["parked"] == "flow-run-reservation-dependency-failure"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_a_node_of_an_already_ended_run_takes_no_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A run that ended between the dispatch claim and the gate owes no
    exclusion: its seats are being released, so the claimed node is admitted
    without taking one (the acquire's own root-lock check is the same verdict)."""
    suffix = _suffix()
    bucket = f"gate-ended-{suffix}"
    name = f"run_reservation_ended_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _materialise(
        wf_pool,
        wf_schema,
        ConcurrencyReservation(name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema),
    )
    try:
        flow_id = await _create_run(wf_pool, wf_schema, app, name)
        job = await _claim_next(wf_pool, wf_schema, worker_id)
        # The run's root terminalises after the node was claimed.
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "  # noqa: S608
            "finished_at = clock_timestamp() WHERE id = $1",
            flow_id,
        )

        gate = await _gate(_registry(wf_schema, (bucket, 1)), job, wf_pool, wf_schema, worker_id)

        assert gate.denied is None and gate.conflict is None
        assert gate.header is not None and gate.header.root_status == "cancelled"
        assert (
            await wf_pool.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots WHERE job_id = $1',  # noqa: S608
                flow_id,
            )
            == 0
        ), "a node of an ended run took a seat"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_contention_on_a_child_flow_backs_off_and_then_runs(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """The other half of the deadlock verdict, end to end: a child flow's denial
    that is NOT a proven deadlock (a fire-and-forget spawn — nobody is waiting on
    it) parks on the ordinary ladder, and the very same node runs to completion
    once the seat frees."""
    suffix = _suffix()
    bucket = f"gate-child-contention-{suffix}"
    name = f"run_reservation_child_contention_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _materialise(
        wf_pool,
        wf_schema,
        ConcurrencyReservation(name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema),
    )
    registry = _registry(wf_schema, (bucket, 1))
    try:
        ancestor = await _stage_live_root(wf_conn, wf_schema)
        await _hold_seat(wf_conn, wf_schema, bucket, ancestor)
        await _create_run(wf_pool, wf_schema, app, name, parent=ancestor)
        deps = _deps(wf_pool, wf_schema)
        job = await _claim_next(wf_pool, wf_schema, worker_id)

        denied = await _gate(registry, job, wf_pool, wf_schema, worker_id)
        assert denied.denied is not None and denied.conflict is None, (
            "a fire-and-forget child's denial must be ordinary contention"
        )
        await _snooze_flow_denial(_backend(deps), job, worker_id, deps, denied)
        row = await _job_columns(wf_pool, wf_schema, job.id)
        assert (row["status"], row["rate_limit_blocked_count"], row["snooze_count"]) == (
            "scheduled",
            1,
            0,
        )

        # The occupant frees the bucket (its own run ended).
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".reservation_slots SET job_id = NULL, acquired_at = NULL, '  # noqa: S608
            "last_used_at = clock_timestamp() WHERE bucket_name = $1",
            bucket,
        )
        await wf_pool.execute(
            f"UPDATE \"{wf_schema}\".jobs SET status = 'pending', "  # noqa: S608
            "scheduled_at = clock_timestamp() WHERE id = $1",
            job.id,
        )
        admitted = await _gate(
            registry,
            await _claim_next(wf_pool, wf_schema, worker_id),
            wf_pool,
            wf_schema,
            worker_id,
        )
        assert admitted.denied is None and admitted.conflict is None
        record = await wf_pool.fetchrow(
            f'SELECT * FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned identifier.
            job.id,
        )
        assert record is not None
        assert (
            await _dispatch_flow_job(
                deps=deps,
                backend=_backend(deps),
                job=_job_row_from_record(record),
                worker_id=worker_id,
                enqueuer=_NoEnqueuer(),
                flow_seam=_seam(),
                header=admitted.header,
            )
            == "succeeded"
        ), "the child never ran once capacity freed"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


async def test_a_node_that_can_never_run_never_holds_its_runs_seat(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A fail-closed park happens BEFORE the run's seats are taken: a node that
    can never be admitted (here, a hand-crafted step stamp) must not sit on its
    run's bucket forever, denying every competitor the feature exists to
    interleave. The operator's cancel is then the only cleanup a corrupted row
    needs."""
    suffix = _suffix()
    bucket = f"gate-corrupt-{suffix}"
    name = f"run_reservation_corrupt_{suffix}"
    app = _leaf_app(name, run_reservations=(bucket,))
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    await _materialise(
        wf_pool,
        wf_schema,
        ConcurrencyReservation(name=bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema),
    )
    try:
        flow_id = await _create_run(wf_pool, wf_schema, app, name)
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb '  # noqa: S608
            "WHERE step_key = 'leaf' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
            json.dumps({"reservations": "not-a-list"}),
        )
        job = await _claim_next(wf_pool, wf_schema, worker_id)

        gate = await _gate(_registry(wf_schema, (bucket, 1)), job, wf_pool, wf_schema, worker_id)

        assert gate.parked_kind == "flow-reservation-metadata-malformed"
        assert (
            await wf_pool.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".reservation_slots WHERE job_id = $1',  # noqa: S608
                flow_id,
            )
            == 0
        ), "a permanently-parked node took its run's seat"
    finally:
        await wf_pool.execute(
            f'DELETE FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            bucket,
        )


# ── the queue's per-partition budget on the workflow path ──────────────


async def _write_partition_budget(
    conn: asyncpg.Connection, schema: str, queue: str, budget: int
) -> None:
    """The stored per-partition budget of one round-robin queue, no queue cap."""
    await conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '  # noqa: S608  # Why: the fixture's own validated identifier; values are $-bound.
        "VALUES ($1, 'round_robin', $2) ON CONFLICT (name) DO UPDATE SET "
        "mode = EXCLUDED.mode, max_concurrent_per_key = EXCLUDED.max_concurrent_per_key",
        queue,
        budget,
    )


async def test_a_partition_only_capped_queue_admits_the_node_through_its_budget(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A queue whose ONLY cap is ``max_concurrent_per_key`` declares no bucket
    anywhere, so the gate's emptiness check must still run admission: the node
    takes the partition's slot, executes, and releases it. If the partition term
    were missing from that check the node would be admitted unprotected, which no
    assertion on the actor's own buckets could catch."""
    suffix = _suffix()
    name = f"partition_only_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    deps = _deps(wf_pool, wf_schema)
    backend = _backend(deps)
    registry = _registry(wf_schema)
    await _create_run(wf_pool, wf_schema, app, name)
    claimed = await _claim_next(wf_pool, wf_schema, worker_id)
    await _write_partition_budget(wf_conn, wf_schema, claimed.queue, 1)
    registry.set_queue_partition_policies(
        {claimed.queue: QueuePartitionPolicy(mode="round_robin", max_concurrent_per_key=1)}
    )
    partition_bucket = queue_partition_bucket_name(
        claimed.claimed_routing_queue or claimed.queue,
        normalize_fairness_key(claimed.fairness_key),
    )

    gate = await _gate(registry, claimed, wf_pool, wf_schema, worker_id)

    assert gate.denied is None and gate.conflict is None and gate.header is not None, (
        "a partition-only capped queue must be admitted by the gate, not skipped"
    )
    assert [handle.name for handle in gate.acquired] == [partition_bucket]
    assert await wf_pool.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608  # Why: the fixture's own validated identifier.
        "WHERE bucket_name = $1 AND job_id = $2",
        partition_bucket,
        claimed.id,
    ), "the admitted node does not hold its partition's slot"

    outcome = await _dispatch_flow_job(
        deps=deps,
        backend=backend,
        job=claimed,
        worker_id=worker_id,
        enqueuer=_NoEnqueuer(),
        flow_seam=_seam(),
        flow_slot=(gate.acquired, gate.registry),
        header=gate.header,
    )

    assert outcome == "succeeded"
    assert not await wf_pool.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".reservation_slots '  # noqa: S608
        "WHERE bucket_name = $1 AND job_id = $2",
        partition_bucket,
        claimed.id,
    ), "the partition slot outlived the node's completion"
    assert (
        await wf_pool.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".reservation_slots WHERE bucket_name = $1',  # noqa: S608
            partition_bucket,
        )
        == 1
    ), "the bucket must keep its row, free for the next node of the same tenant"


async def test_a_saturated_partition_parks_the_node_as_a_capacity_denial(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str, pg_dsn: str
) -> None:
    """A node whose partition is fully held is denied and snoozed as a capacity
    denial: the row parks for the retry hint with the partition bucket named on
    its stamp (never the fairness key), and the budget it could not take is the
    queue it was ROUTED through, not the label a re-pended row still carries."""
    suffix = _suffix()
    routing_queue = f"routing-part-{suffix}"
    name = f"partition_denied_{suffix}"
    app = _leaf_app(name)
    await _seed_actor_config(wf_conn, wf_schema, "wf")
    worker_id = await _register_capable_worker(wf_pool, wf_schema, pg_dsn)
    deps = _deps(wf_pool, wf_schema)
    backend = _backend(deps)
    registry = _registry(wf_schema)
    await _create_run(wf_pool, wf_schema, app, name)
    claimed = await _claim_next(wf_pool, wf_schema, worker_id)

    # The production moved-actor tail: the node is RUNNING when the move lands,
    # the re-pend keeps the historical label, and the reclaim routes through the
    # actor's new queue.
    await move_actor_queue(wf_conn, "wf", routing_queue, schema=wf_schema)
    assert (
        await backend.mark_retry_after(
            claimed.id,
            worker_id,
            timedelta(0),
            attempt=claimed.attempt,
            claim_epoch=claimed.claim_epoch,
        )
        == "scheduled"
    )
    job = await _claim_next(wf_pool, wf_schema, worker_id, queues=[routing_queue])
    assert job.claimed_routing_queue == routing_queue
    assert job.queue == "default", "the row's own label is the audit trail"

    await _write_partition_budget(wf_conn, wf_schema, routing_queue, 1)
    registry.set_queue_partition_policies(
        {routing_queue: QueuePartitionPolicy(mode="round_robin", max_concurrent_per_key=1)}
    )
    partition_bucket = queue_partition_bucket_name(
        routing_queue, normalize_fairness_key(job.fairness_key)
    )
    holder = ConcurrencyReservation(
        name=partition_bucket, slots=1, lease=timedelta(seconds=30), schema=wf_schema
    )
    await sync_slots([holder], wf_pool, schema=wf_schema)
    rival = JobId(new_uuid())
    await wf_pool.execute(
        f'INSERT INTO "{wf_schema}".jobs '  # noqa: S608  # Why: the fixture's own validated identifier; values are $-bound.
        "(id, actor, queue, payload, status, step_key, metadata, max_attempts, "
        "retry_kind) VALUES ($1, 'rival', $2, '{}'::jsonb, 'running', 'hold', "
        "'{}'::jsonb, 1, 'transient')",
        rival,
        routing_queue,
    )
    await holder.acquire(rival, worker_id, wf_pool)

    gate = await _gate(registry, job, wf_pool, wf_schema, worker_id)

    assert gate.denied is not None
    assert gate.denied.bucket_name == partition_bucket, (
        "the denial must name the ROUTING queue's partition bucket; naming the "
        "retired label's bucket is the budget bypass this pins"
    )
    assert gate.denied.reason == "concurrency"
    delay, outcome, denial_reason = _flow_denial_terms(gate, job)
    assert (outcome, denial_reason) == ("reservation_denied", "capacity")
    assert timedelta(seconds=0.8) <= delay <= timedelta(seconds=1.2), (
        "a step-level held-slot refusal waits on the short ladder's first rung, not the 30s lease hint"
    )
    await _snooze_flow_denial(backend, job, worker_id, deps, gate)
    row = await _job_columns(wf_pool, wf_schema, job.id)
    assert row["rate_limit_blocked_count"] == 1
    assert row["snooze_count"] == 0
    assert _meta(row)["released_bucket"] == partition_bucket
