"""Adversarial review pins for the tick's SUCCESS-write races (the failure-write
half is `test_rt_cron_failure_domains.py`'s C3 pin; this file attacks the
other two arms of the same race window).

The batched enqueue and the successes UPDATE are separate statements in
one transaction, and an operator's ``UPDATE cron_schedules SET enabled =
false`` (or ``DELETE``) can commit between them on a second connection.
The failure UPDATE guards itself with ``and s.enabled = true`` (pinned
there); neither the enqueue nor the successes UPDATE can or does:

* the enqueue is a plain batched INSERT with no schedule conjunct to
  filter on, and
* guarding the successes UPDATE without guarding the enqueue would
  strand the already-enqueued job behind an un-advanced
  ``next_fire_at``: on re-enable, the catch-up recompute would fire the
  already-delivered slot a SECOND time.  The two writes must therefore
  agree, and the semantics they implement are: **a disable (or delete)
  takes effect for every tick that starts after it; a fire an in-flight
  tick has already planned lands exactly once**, bounded by one fire per
  disable, never two.

These pins hold the tick inside its gated enqueue (the plan is built,
the advisory lock and transaction are open) while a second connection
commits the operator write - the same deterministic window the failure
domains file uses - then assert the observable end state.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
import structlog.testing

from taskq._fire_policy import ActorFirePolicy
from taskq._ids import new_uuid
from taskq.backend._protocol import ScheduleCreateArgs, ScheduleUpdateArgs
from taskq.cron import compute_next_fire_after
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.otel import setup_tracer
from taskq.worker import cron_loop
from taskq.worker.cron_loop import tick_cron

from ._ns_patch import patch_ns
from ._pg_locks import wait_for_lock_waiter
from .test_rt_cron_harness import (
    _HOURLY,
    GatedEnqueueBackend,
    count_jobs,
    cron_settings,
    make_backend,
    pool_backend,
    schedule_row,
    seed_actor_config,
    seed_schedule,
    server_hour_floor,
    server_now,
    wedge_events,
)

pytestmark = pytest.mark.integration

_ACTOR = "rt_disable_race"


async def _run_gated_tick(
    conn: asyncpg.Connection,
    schema: str,
    operator_conn: asyncpg.Connection,
    *,
    operator_sql: str,
    schedule_id: object,
) -> int:
    """Run one gated tick; commit *operator_sql* on the second connection
    strictly between planning and the batched INSERT."""
    gate = asyncio.Event()
    entered = asyncio.Event()
    settings = cron_settings(schema)
    backend = GatedEnqueueBackend(settings, gate=gate, entered=entered)

    async def _run() -> int:
        async with conn.transaction():
            return await tick_cron(conn, settings, backend, schema, new_uuid())

    task = asyncio.create_task(_run())
    try:
        await entered.wait()
        await operator_conn.execute(operator_sql, schedule_id)
        gate.set()
        return await task
    finally:
        gate.set()
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task


async def _invoke_admin_schedule_skip(
    pool: asyncpg.Pool,
    schema: str,
    schedule_id: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> datetime:
    """Drive the real Admin UI ``POST /schedules/{id}/skip`` route (FOR UPDATE,
    advance strictly past ``db_now``, and ``admin_audit_log`` write) and return
    the committed ``next_fire_at``."""
    pytest.importorskip("fastapi")
    pytest.importorskip("jinja2")
    import httpx
    from fastapi import FastAPI

    from taskq.audit import ACTION_SCHEDULE_SKIP
    from taskq.web.admin import create_router, setup_admin_state

    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    bundle = create_router(
        pool,
        schema=schema,
        base_path="",
        auth_dependency=lambda: "test-operator",
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        token = client.cookies.get("taskq_csrf_token", "")
        assert token, "admin UI did not mint a CSRF token"
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{schedule_id}/skip",
            data={"csrf_token": token},
            follow_redirects=False,
        )
    assert resp.status_code == 303
    async with pool.acquire() as conn:
        written_next = await conn.fetchval(
            f'SELECT next_fire_at FROM "{schema}".cron_schedules WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
            schedule_id,
        )
        audit_count = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".admin_audit '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
            "WHERE action = $1 AND target_id = $2",
            ACTION_SCHEDULE_SKIP,
            str(schedule_id),
        )
    assert isinstance(written_next, datetime)
    assert audit_count == 1
    return written_next


class TestMidTickDisable:
    """The operator's disable commits while a tick holds the planned fire."""

    async def test_fire_lands_once_disable_survives_reenable_never_refires(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Gated tick + mid-tick disable, then re-enable and re-tick.

        Pinned contract: the in-flight tick's planned fire lands (exactly
        one job), the disable survives the successes UPDATE (which touches
        no enabled column), the successes advance still applies (the row
        records the fire that happened and moves past the delivered slot),
        and re-enabling afterward does not re-deliver the fired slot: the
        guarded-enqueue-without-guarded-advance shape would double-deliver
        here, which is why the advance must stay unguarded.
        """
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _ACTOR)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_ACTOR,
            name="disable-race",
            cron_expr=_HOURLY,
            next_fire_at=due,
        )
        before = await schedule_row(clean_pg_conn, schema, schedule_id)

        operator = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            fired = await _run_gated_tick(
                clean_pg_conn,
                schema,
                operator,
                operator_sql=(
                    f'UPDATE "{schema}".cron_schedules SET enabled = false '  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
                    "WHERE id = $1"
                ),
                schedule_id=schedule_id,
            )
        finally:
            await operator.close()

        assert fired == 1, "the planned fire of the in-flight tick lands, once"
        jobs = await count_jobs(clean_pg_conn, schema, _ACTOR)
        assert jobs == 1, f"exactly one job for the fired slot, got {jobs}"

        after = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert after["enabled"] is False, "the successes UPDATE must not resurrect the disable"
        assert after["last_fired_at"] is not None, "the row records the fire that happened"
        assert after["next_fire_at"] > before["next_fire_at"], (
            "the advance moves past the delivered slot"
        )
        assert after["consecutive_failures"] == 0, "a fire resets the failure count"
        assert after["last_fire_error"] is None

        # Re-enable: the delivered slot must not re-deliver. next_fire_at
        # is a future hour boundary, so the next tick is idle for this
        # schedule - the double-delivery a naive guarded-advance fix
        # would introduce shows up here as a second job.
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".cron_schedules SET enabled = true WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
            schedule_id,
        )
        async with clean_pg_conn.transaction():
            refired = await tick_cron(
                clean_pg_conn,
                settings,
                make_backend(settings),
                schema,
                new_uuid(),
            )
        assert refired == 0, "the already-delivered slot must not re-fire on re-enable"
        jobs_after = await count_jobs(clean_pg_conn, schema, _ACTOR)
        assert jobs_after == 1, f"exactly one job total, got {jobs_after}"


class TestMidTickDelete:
    """The operator deletes the schedule while a tick holds the planned fire."""

    async def test_fire_lands_row_stays_gone_provenance_stamped(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Gated tick + mid-tick DELETE.

        Pinned contract: the in-flight fire lands (the job row is the
        fire), the deletion survives (no row is resurrected by the
        successes UPDATE - it matches nothing and no error escapes the
        tick), and the tick reports the fire it planned.  The deleted
        schedule's id lives on only in the delivered job's provenance
        metadata.
        """
        schema = module_pg_schema.schema_name
        await seed_actor_config(clean_pg_conn, schema, _ACTOR)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_ACTOR,
            name="delete-race",
            cron_expr=_HOURLY,
            next_fire_at=due,
        )

        operator = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            fired = await _run_gated_tick(
                clean_pg_conn,
                schema,
                operator,
                operator_sql=(
                    f'DELETE FROM "{schema}".cron_schedules WHERE id = $1'  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
                ),
                schedule_id=schedule_id,
            )
        finally:
            await operator.close()

        assert fired == 1, "the planned fire of the in-flight tick lands, once"
        jobs = await count_jobs(clean_pg_conn, schema, _ACTOR)
        assert jobs == 1, f"exactly one job for the fired slot, got {jobs}"
        rows = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".cron_schedules WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
            schedule_id,
        )
        assert rows == 0, "the deletion must stand: no success UPDATE may resurrect the row"
        provenance = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
            "WHERE metadata->>'cron_schedule_id' = $1",
            str(schedule_id),
        )
        assert provenance == 1, "the delivered job carries the schedule id as provenance"


class TestMidTickTimingUpdate:
    """A concurrent timing update or convergence commits while a tick is in flight."""

    async def test_mid_tick_update_schedule_preserves_new_next_fire_at_and_never_refires(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """Gated tick + concurrent ``update_schedule`` changing ``cron_expr``.

        The already-enqueued fire records ``last_fired_at`` and resets
        ``consecutive_failures = 0``, while the timing-identity guard preserves
        the concurrent update's recomputed ``next_fire_at`` and a subsequent
        tick does not double-deliver the fired slot.
        """
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "mid_tick_update_actor"
        new_expr = "37 9 * * *"  # :37 minute can never coincide with hourly :00 plan
        await seed_actor_config(clean_pg_conn, schema, actor)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="tick-vs-update",
            cron_expr=_HOURLY,
            next_fire_at=due,
            consecutive_failures=2,
        )

        gate = asyncio.Event()
        entered = asyncio.Event()
        tick_backend = GatedEnqueueBackend(settings, gate=gate, entered=entered)

        async def _tick() -> int:
            async with clean_pg_conn.transaction():
                return await tick_cron(clean_pg_conn, settings, tick_backend, schema, new_uuid())

        task = asyncio.create_task(_tick())
        try:
            await entered.wait()
            updater = pool_backend(settings, module_pg_pool)
            updated = await updater.update_schedule(
                schedule_id,
                ScheduleUpdateArgs(cron_expr=new_expr),
            )
            assert updated.next_fire_at.astimezone(UTC).strftime("%H:%M") == "09:37"

            gate.set()
            assert await task == 1
        finally:
            gate.set()
            if not task.done():
                task.cancel()
            with contextlib.suppress(BaseException):
                await task

        assert await count_jobs(clean_pg_conn, schema, actor) == 1
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["cron_expr"] == new_expr
        assert row["next_fire_at"] == updated.next_fire_at
        assert row["last_fired_at"] is not None
        assert row["consecutive_failures"] == 0
        assert row["last_fire_error"] is None

        # Subsequent tick must not double-deliver the already-fired slot.
        async with clean_pg_conn.transaction():
            refired = await tick_cron(
                clean_pg_conn,
                settings,
                make_backend(settings),
                schema,
                new_uuid(),
            )
        assert refired == 0
        assert await count_jobs(clean_pg_conn, schema, actor) == 1

    async def test_mid_tick_converge_schedule_preserves_new_next_fire_at(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """Gated tick + concurrent ``converge_schedule`` changing timing columns."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "mid_tick_converge_actor"
        new_expr = "41 11 * * *"
        await seed_actor_config(clean_pg_conn, schema, actor)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="tick-vs-converge",
            cron_expr=_HOURLY,
            next_fire_at=due,
        )

        gate = asyncio.Event()
        entered = asyncio.Event()
        tick_backend = GatedEnqueueBackend(settings, gate=gate, entered=entered)

        async def _tick() -> int:
            async with clean_pg_conn.transaction():
                return await tick_cron(clean_pg_conn, settings, tick_backend, schema, new_uuid())

        task = asyncio.create_task(_tick())
        try:
            await entered.wait()
            now = await server_now(clean_pg_conn)
            converged_fire = compute_next_fire_after(
                new_expr, "America/New_York", now, dst_strategy="allof"
            )[0]
            updater = pool_backend(settings, module_pg_pool)
            res = await updater.converge_schedule(
                ScheduleCreateArgs(
                    actor=actor,
                    name="tick-vs-converge",
                    cron_expr=new_expr,
                    timezone="America/New_York",
                    dst_strategy="allof",
                    next_fire_at=converged_fire,
                )
            )
            assert res.created is False
            assert res.schedule.next_fire_at == converged_fire

            gate.set()
            assert await task == 1
        finally:
            gate.set()
            if not task.done():
                task.cancel()
            with contextlib.suppress(BaseException):
                await task

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["cron_expr"] == new_expr
        assert row["timezone"] == "America/New_York"
        assert row["dst_strategy"] == "allof"
        assert row["next_fire_at"] == converged_fire
        assert row["last_fired_at"] is not None

        async with clean_pg_conn.transaction():
            refired = await tick_cron(
                clean_pg_conn,
                settings,
                make_backend(settings),
                schema,
                new_uuid(),
            )
        assert refired == 0
        assert await count_jobs(clean_pg_conn, schema, actor) == 1

    async def test_mid_tick_timing_update_survives_suppression_advance(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """A suppressed tick's ``next_fire_at`` advance does not overwrite a
        concurrent timing update committed after the due read."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "mid_tick_suppressed_actor"
        new_expr = "37 9 * * *"
        await seed_actor_config(clean_pg_conn, schema, actor)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="suppressed-vs-update",
            cron_expr=_HOURLY,
            next_fire_at=due,
            payload_factory="tests.test_rt_cron_harness.wedge_then_succeed",
        )
        # Active singleton job causes the tick to route this schedule into the
        # suppression UPDATE branch instead of enqueuing.
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
            "(id, actor, queue, payload, max_attempts, retry_kind, metadata) "
            "VALUES ($1, $2, 'rt_queue', '{}'::jsonb, 1, 'transient', $3::jsonb)",
            new_uuid(),
            actor,
            '{"singleton": true}',
        )

        policies = {actor: ActorFirePolicy(singleton=True)}
        with wedge_events() as (entered, gate):

            async def _tick() -> int:
                async with clean_pg_conn.transaction():
                    return await tick_cron(
                        clean_pg_conn,
                        settings,
                        make_backend(settings),
                        schema,
                        new_uuid(),
                        actor_policies=policies,
                    )

            task = asyncio.create_task(_tick())
            try:
                await entered.wait()
                updater = pool_backend(settings, module_pg_pool)
                updated = await updater.update_schedule(
                    schedule_id,
                    ScheduleUpdateArgs(cron_expr=new_expr),
                )
                assert updated.next_fire_at > due + timedelta(minutes=1)
                gate.set()
                assert await task == 0
            finally:
                gate.set()
                if not task.done():
                    task.cancel()
                with contextlib.suppress(BaseException):
                    await task

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["cron_expr"] == new_expr
        assert row["next_fire_at"] == updated.next_fire_at
        assert row["last_fired_at"] is None

    @pytest.mark.parametrize(
        "mode",
        ["explicit_rephase", "admin_skip"],
        ids=["explicit_rephase", "admin_skip"],
    )
    async def test_mid_tick_phase_only_update_preserves_next_fire_at_on_success(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        """Gated tick + concurrent phase-only write (explicit ``ScheduleUpdateArgs(next_fire_at=...)``
        or real Admin UI ``POST /schedules/{id}/skip``) that leaves ``(cron_expr, timezone,
        dst_strategy)`` unchanged.

        The delivered fire still stamps ``last_fired_at`` and resets failure
        counters, the phase guard preserves the concurrent ``next_fire_at``, the
        emitted ``cron fired`` log reports that committed ``next_fire_at`` (not
        the stale planned slot), and a subsequent tick does not double-deliver.
        """
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = f"mid_tick_phase_success_{mode}"
        await seed_actor_config(clean_pg_conn, schema, actor)
        if mode == "admin_skip":
            # 3 minutes overdue on a per-minute schedule (inside the 1h catch-up
            # window): tick_cron plans due + 1m (still in the past), whereas the
            # real Admin UI skip handler advances strictly past db_now.
            now = await server_now(clean_pg_conn)
            due = now.replace(second=0, microsecond=0) - timedelta(minutes=3)
            expr = "* * * * *"
        else:
            due = await server_hour_floor(clean_pg_conn)
            expr = _HOURLY
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name=f"tick-vs-{mode}",
            cron_expr=expr,
            next_fire_at=due,
            consecutive_failures=2,
        )

        gate = asyncio.Event()
        entered = asyncio.Event()
        tick_backend = GatedEnqueueBackend(settings, gate=gate, entered=entered)

        async def _tick() -> int:
            async with clean_pg_conn.transaction():
                return await tick_cron(clean_pg_conn, settings, tick_backend, schema, new_uuid())

        with structlog.testing.capture_logs() as logs:
            task = asyncio.create_task(_tick())
            try:
                await entered.wait()
                if mode == "explicit_rephase":
                    target_next_fire_at = due + timedelta(hours=5)
                    updater = pool_backend(settings, module_pg_pool)
                    updated = await updater.update_schedule(
                        schedule_id,
                        ScheduleUpdateArgs(next_fire_at=target_next_fire_at),
                    )
                    assert updated.next_fire_at == target_next_fire_at
                else:
                    target_next_fire_at = await _invoke_admin_schedule_skip(
                        module_pg_pool, schema, schedule_id, monkeypatch
                    )
                    assert target_next_fire_at > due + timedelta(minutes=2)

                gate.set()
                assert await task == 1
            finally:
                gate.set()
                if not task.done():
                    task.cancel()
                with contextlib.suppress(BaseException):
                    await task

        assert await count_jobs(clean_pg_conn, schema, actor) == 1
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["cron_expr"] == expr
        assert row["next_fire_at"] == target_next_fire_at
        assert row["last_fired_at"] is not None
        assert row["consecutive_failures"] == 0
        assert row["last_fire_error"] is None

        fired_events = [
            e
            for e in logs
            if e.get("event") == "cron fired" and e.get("schedule_id") == str(schedule_id)
        ]
        assert len(fired_events) == 1
        assert fired_events[0]["next_fire_at"] == target_next_fire_at.isoformat()
        assert fired_events[0].get("next_fire_at_preserved") is True

        async with clean_pg_conn.transaction():
            refired = await tick_cron(
                clean_pg_conn,
                settings,
                make_backend(settings),
                schema,
                new_uuid(),
            )
        assert refired == 0
        assert await count_jobs(clean_pg_conn, schema, actor) == 1

    @pytest.mark.parametrize(
        "mode",
        ["explicit_rephase", "admin_skip"],
        ids=["explicit_rephase", "admin_skip"],
    )
    async def test_mid_tick_phase_only_update_survives_suppression_advance(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        """A suppressed tick's ``next_fire_at`` advance does not overwrite a
        concurrent explicit re-phase or real Admin UI ``POST /schedules/{id}/skip``
        that changed only ``next_fire_at`` after the due read."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = f"mid_tick_phase_suppressed_{mode}"
        await seed_actor_config(clean_pg_conn, schema, actor)
        if mode == "admin_skip":
            now = await server_now(clean_pg_conn)
            due = now.replace(second=0, microsecond=0) - timedelta(minutes=3)
            expr = "* * * * *"
        else:
            due = await server_hour_floor(clean_pg_conn)
            expr = _HOURLY
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name=f"suppressed-vs-{mode}",
            cron_expr=expr,
            next_fire_at=due,
            payload_factory="tests.test_rt_cron_harness.wedge_then_succeed",
        )
        # Active singleton job routes this schedule into the suppression UPDATE branch.
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
            "(id, actor, queue, payload, max_attempts, retry_kind, metadata) "
            "VALUES ($1, $2, 'rt_queue', '{}'::jsonb, 1, 'transient', $3::jsonb)",
            new_uuid(),
            actor,
            '{"singleton": true}',
        )

        policies = {actor: ActorFirePolicy(singleton=True)}
        with wedge_events() as (entered, gate):

            async def _tick() -> int:
                async with clean_pg_conn.transaction():
                    return await tick_cron(
                        clean_pg_conn,
                        settings,
                        make_backend(settings),
                        schema,
                        new_uuid(),
                        actor_policies=policies,
                    )

            task = asyncio.create_task(_tick())
            try:
                await entered.wait()
                if mode == "explicit_rephase":
                    target_next_fire_at = due + timedelta(hours=5)
                    updater = pool_backend(settings, module_pg_pool)
                    updated = await updater.update_schedule(
                        schedule_id,
                        ScheduleUpdateArgs(next_fire_at=target_next_fire_at),
                    )
                    assert updated.next_fire_at == target_next_fire_at
                else:
                    target_next_fire_at = await _invoke_admin_schedule_skip(
                        module_pg_pool, schema, schedule_id, monkeypatch
                    )
                    assert target_next_fire_at > due + timedelta(minutes=2)
                gate.set()
                assert await task == 0
            finally:
                gate.set()
                if not task.done():
                    task.cancel()
                with contextlib.suppress(BaseException):
                    await task

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["cron_expr"] == expr
        assert row["next_fire_at"] == target_next_fire_at
        assert row["last_fired_at"] is None

    async def test_mid_tick_rephase_logs_committed_next_fire_at_on_budget_deferral(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """When a budget-deferred schedule is concurrently re-phased before the
        suppression UPDATE runs, the database keeps the concurrent ``next_fire_at``
        and ``cron-fire-budget-deferred`` logs that committed timestamp rather than
        the uncommitted 1-second retry plan."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        consumer_actor = "mid_tick_budget_consumer"
        deferred_actor = "mid_tick_budget_deferred"
        await seed_actor_config(clean_pg_conn, schema, consumer_actor)
        await seed_actor_config(clean_pg_conn, schema, deferred_actor)
        due = await server_hour_floor(clean_pg_conn)
        await seed_schedule(
            clean_pg_conn,
            schema,
            actor=consumer_actor,
            name="consumer",
            cron_expr=_HOURLY,
            next_fire_at=due - timedelta(minutes=2),
            payload_factory="tests.test_rt_cron_harness.wedge_then_succeed",
        )
        deferred_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=deferred_actor,
            name="deferred",
            cron_expr=_HOURLY,
            next_fire_at=due,
            payload_factory="tests.test_rt_cron_harness.wedge_then_succeed",
        )
        target_next_fire_at = due + timedelta(hours=6)

        clock = [1_000.0]
        patch_ns(monkeypatch, cron_loop, "time", monotonic=lambda: clock[0])

        with wedge_events() as (entered, gate), structlog.testing.capture_logs() as logs:

            async def _tick() -> int:
                async with clean_pg_conn.transaction():
                    return await tick_cron(
                        clean_pg_conn,
                        settings,
                        make_backend(settings),
                        schema,
                        new_uuid(),
                    )

            task = asyncio.create_task(_tick())
            try:
                await entered.wait()
                updater = pool_backend(settings, module_pg_pool)
                updated = await updater.update_schedule(
                    deferred_id,
                    ScheduleUpdateArgs(next_fire_at=target_next_fire_at),
                )
                assert updated.next_fire_at == target_next_fire_at
                # Exhaust the tick's funded budget so the second schedule takes the
                # tick_budget deferral branch without sleeping.
                clock[0] += settings.dispatcher_command_timeout + 1.0
                gate.set()
                assert await task == 1
            finally:
                gate.set()
                if not task.done():
                    task.cancel()
                with contextlib.suppress(BaseException):
                    await task

        row = await schedule_row(clean_pg_conn, schema, deferred_id)
        assert row["next_fire_at"] == target_next_fire_at
        assert row["last_fired_at"] is None

        deferred_events = [
            e
            for e in logs
            if e.get("event") == "cron-fire-budget-deferred"
            and e.get("schedule_id") == str(deferred_id)
        ]
        assert len(deferred_events) == 1
        assert deferred_events[0]["next_fire_at"] == target_next_fire_at.isoformat()
        assert deferred_events[0].get("next_fire_at_preserved") is True

    async def test_blocked_suppression_update_never_logs_stale_pre_writer_next_fire_at(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """When an uncommitted concurrent writer holds the row lock across
        ``tick_cron``'s suppression UPDATE and commits a new ``next_fire_at``,
        the tick waits for the writer, preserves the writer's ``next_fire_at``,
        and logs that committed timestamp — never the stale pre-writer value."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        consumer_actor = "blocked_sup_consumer"
        deferred_actor = "blocked_sup_deferred"
        await seed_actor_config(clean_pg_conn, schema, consumer_actor)
        await seed_actor_config(clean_pg_conn, schema, deferred_actor)
        due = await server_hour_floor(clean_pg_conn)
        await seed_schedule(
            clean_pg_conn,
            schema,
            actor=consumer_actor,
            name="consumer",
            cron_expr=_HOURLY,
            next_fire_at=due - timedelta(minutes=2),
            payload_factory="tests.test_rt_cron_harness.wedge_then_succeed",
        )
        deferred_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=deferred_actor,
            name="deferred",
            cron_expr=_HOURLY,
            next_fire_at=due,
            payload_factory="tests.test_rt_cron_harness.wedge_then_succeed",
        )
        target_next_fire_at = due + timedelta(hours=8)

        clock = [2_000.0]
        patch_ns(monkeypatch, cron_loop, "time", monotonic=lambda: clock[0])

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            with wedge_events() as (entered, gate), structlog.testing.capture_logs() as logs:

                async def _tick() -> int:
                    async with clean_pg_conn.transaction():
                        return await tick_cron(
                            clean_pg_conn,
                            settings,
                            make_backend(settings),
                            schema,
                            new_uuid(),
                        )

                task = asyncio.create_task(_tick())
                try:
                    await entered.wait()
                    async with holder.transaction():
                        # Lock and re-phase the deferred schedule without
                        # committing yet so tick_cron's suppression UPDATE
                        # starts with the pre-writer snapshot and blocks on
                        # this transaction's row lock.
                        await holder.execute(
                            f'UPDATE "{schema}".cron_schedules SET next_fire_at = $2 WHERE id = $1',  # noqa: S608  # Why: validated test-fixture schema identifier; values are $-bound.
                            deferred_id,
                            target_next_fire_at,
                        )
                        clock[0] += settings.dispatcher_command_timeout + 1.0
                        gate.set()
                        await wait_for_lock_waiter(
                            holder,
                            query_fragment=("cron_schedules", "SET next_fire_at = CASE"),
                            schema=schema,
                        )
                    # Leaving the transaction commits target_next_fire_at and
                    # unblocks tick_cron's suppression UPDATE.
                    assert await task == 1
                finally:
                    gate.set()
                    if not task.done():
                        task.cancel()
                    with contextlib.suppress(BaseException):
                        await task
        finally:
            await holder.close()

        row = await schedule_row(clean_pg_conn, schema, deferred_id)
        assert row["next_fire_at"] == target_next_fire_at
        assert row["last_fired_at"] is None

        deferred_events = [
            e
            for e in logs
            if e.get("event") == "cron-fire-budget-deferred"
            and e.get("schedule_id") == str(deferred_id)
        ]
        assert len(deferred_events) == 1
        assert deferred_events[0]["next_fire_at"] == target_next_fire_at.isoformat()
        assert deferred_events[0]["next_fire_at"] != due.isoformat()
        assert deferred_events[0].get("next_fire_at_preserved") is True


class TestMidTickFailureReset:
    """A concurrent reset (``update_schedule(enabled=True)``) commits while a
    failing tick is in flight."""

    async def test_tick_failure_write_does_not_resurrect_concurrent_reset(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A schedule at 2 strikes (threshold 3) fails mid-tick while an
        operator re-enables it on another connection (resetting
        ``consecutive_failures = 0``). The batched failure UPDATE increments
        relative to the committed row so the schedule lands at 1 strike and
        stays enabled, and post-commit logs and spans report the committed
        count without claiming auto-disable."""
        _, exporter = setup_tracer(monkeypatch)
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "mid_tick_failure_reset"
        await seed_actor_config(clean_pg_conn, schema, actor)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="stale-strikes",
            cron_expr=_HOURLY,
            next_fire_at=due,
            payload_factory="tests.test_rt_cron_harness.wedge_then_fail",
            consecutive_failures=2,
        )

        with wedge_events() as (entered, gate), structlog.testing.capture_logs() as logs:

            async def _tick() -> int:
                async with clean_pg_conn.transaction():
                    return await tick_cron(
                        clean_pg_conn,
                        settings,
                        make_backend(settings),
                        schema,
                        new_uuid(),
                    )

            task = asyncio.create_task(_tick())
            try:
                await asyncio.wait_for(entered.wait(), timeout=5.0)
                updater = pool_backend(settings, module_pg_pool)
                reset = await updater.update_schedule(
                    schedule_id,
                    ScheduleUpdateArgs(enabled=True),
                )
                assert reset.consecutive_failures == 0
                assert reset.enabled is True

                gate.set()
                fired = await task
                assert fired == 0
            finally:
                gate.set()
                if not task.done():
                    task.cancel()
                with contextlib.suppress(BaseException):
                    await task

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["consecutive_failures"] == 1
        assert row["enabled"] is True
        assert row["disabled_by"] is None
        assert row["last_fire_error"] is not None

        failed_events = [
            e
            for e in logs
            if e.get("event") == "cron fire failed" and e.get("schedule_id") == str(schedule_id)
        ]
        assert len(failed_events) == 1
        assert failed_events[0]["consecutive_failures"] == 1
        assert not any(
            e.get("event") == "cron schedule auto-disabled"
            and e.get("schedule_id") == str(schedule_id)
            for e in logs
        )
        auto_disable_events = [
            ev
            for span in exporter.spans_named("cron fire")
            for ev in span.events
            if ev.name == "cron.auto_disabled"
        ]
        assert auto_disable_events == []
