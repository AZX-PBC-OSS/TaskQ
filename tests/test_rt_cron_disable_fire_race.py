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
from datetime import UTC, timedelta

import asyncpg
import pytest

from taskq._fire_policy import ActorFirePolicy
from taskq._ids import new_uuid
from taskq.backend._protocol import ScheduleCreateArgs, ScheduleUpdateArgs
from taskq.cron import compute_next_fire_after
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.cron_loop import tick_cron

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
        mode: str,
    ) -> None:
        """Gated tick + concurrent phase-only write (explicit ``ScheduleUpdateArgs(next_fire_at=...)``
        or Admin UI schedule skip) that leaves ``(cron_expr, timezone, dst_strategy)`` unchanged.

        The delivered fire still stamps ``last_fired_at`` and resets failure
        counters, while the phase guard preserves the concurrent ``next_fire_at``
        and prevents double-delivery on the following tick.
        """
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = f"mid_tick_phase_success_{mode}"
        await seed_actor_config(clean_pg_conn, schema, actor)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name=f"tick-vs-{mode}",
            cron_expr=_HOURLY,
            next_fire_at=due,
            consecutive_failures=2,
        )
        # Distinct from the +1h cadence the tick computes from `due`.
        target_next_fire_at = due + timedelta(hours=5)

        gate = asyncio.Event()
        entered = asyncio.Event()
        tick_backend = GatedEnqueueBackend(settings, gate=gate, entered=entered)

        async def _tick() -> int:
            async with clean_pg_conn.transaction():
                return await tick_cron(clean_pg_conn, settings, tick_backend, schema, new_uuid())

        task = asyncio.create_task(_tick())
        try:
            await entered.wait()
            if mode == "explicit_rephase":
                updater = pool_backend(settings, module_pg_pool)
                updated = await updater.update_schedule(
                    schedule_id,
                    ScheduleUpdateArgs(next_fire_at=target_next_fire_at),
                )
                assert updated.next_fire_at == target_next_fire_at
            else:
                async with module_pg_pool.acquire() as admin_conn:
                    tag = await admin_conn.execute(
                        f'UPDATE "{schema}".cron_schedules SET next_fire_at = $2 WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
                        schedule_id,
                        target_next_fire_at,
                    )
                    assert tag == "UPDATE 1"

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
        assert row["cron_expr"] == _HOURLY
        assert row["next_fire_at"] == target_next_fire_at
        assert row["last_fired_at"] is not None
        assert row["consecutive_failures"] == 0
        assert row["last_fire_error"] is None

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
        mode: str,
    ) -> None:
        """A suppressed tick's ``next_fire_at`` advance does not overwrite a
        concurrent explicit re-phase or Admin UI skip that changed only
        ``next_fire_at`` after the due read."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = f"mid_tick_phase_suppressed_{mode}"
        await seed_actor_config(clean_pg_conn, schema, actor)
        due = await server_hour_floor(clean_pg_conn)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name=f"suppressed-vs-{mode}",
            cron_expr=_HOURLY,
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
        target_next_fire_at = due + timedelta(hours=5)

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
                    updater = pool_backend(settings, module_pg_pool)
                    updated = await updater.update_schedule(
                        schedule_id,
                        ScheduleUpdateArgs(next_fire_at=target_next_fire_at),
                    )
                    assert updated.next_fire_at == target_next_fire_at
                else:
                    async with module_pg_pool.acquire() as admin_conn:
                        tag = await admin_conn.execute(
                            f'UPDATE "{schema}".cron_schedules SET next_fire_at = $2 WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
                            schedule_id,
                            target_next_fire_at,
                        )
                        assert tag == "UPDATE 1"
                gate.set()
                assert await task == 0
            finally:
                gate.set()
                if not task.done():
                    task.cancel()
                with contextlib.suppress(BaseException):
                    await task

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["cron_expr"] == _HOURLY
        assert row["next_fire_at"] == target_next_fire_at
        assert row["last_fired_at"] is None
