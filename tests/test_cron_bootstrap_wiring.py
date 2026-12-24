"""Behavioural tests for TaskQ schedule public surface, worker cron bootstrap
ownership matrix, deterministic due-read ordering, and disabled-schedule gauges.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog.testing

import taskq.obs._otel as otel_mod
from taskq import CronScheduleSpec, TaskQ
from taskq._ids import new_uuid
from taskq.backend._protocol import (
    ScheduleCreateArgs,
    ScheduleUpdateArgs,
)
from taskq.backend.postgres import PostgresBackend
from taskq.obs import (
    disabled_schedules_count,
    failure_disabled_schedules_count,
)
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker._bootstrap import _register_cron_schedules
from taskq.worker._cron_recovery import revert_stale_auto_disables
from taskq.worker.cron_loop import cron_due_sql, tick_cron
from taskq.worker.deps import WorkerDeps

from ._cron_helpers import fetch_schedule, worker_deps_for
from .test_rt_cron_harness import (
    cron_settings,
    make_backend,
    pool_backend,
    server_hour_floor,
)
from .test_worker_bootstrap import _settings_for

# ── Real PostgreSQL: TaskQ Surface, Worker Bootstrap & Cron Telemetry ──────


@pytest.mark.integration
class TestCronBootstrapAndWiring:
    """Real-PG TaskQ schedule surface, worker bootstrap matrix, and gauge wiring."""

    async def test_taskq_public_surface_and_dynamic_lane_round_trip(
        self,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """TaskQ forwards create_schedule(owner=...), converge_schedule,
        update_schedule(timezone=..., dst_strategy=..., overlap=...),
        disable_schedules_for_actors,
        and recover_auto_disabled_schedules cleanly end-to-end."""
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
            # TaskQ.create_schedule owner= parity: default "operator" vs explicit "code".
            op_handle = await tq.create_schedule(
                "taskq_owner_actor",
                "0 3 * * *",
                name="op_disabled",
                enabled=False,
                overlap="skip",
            )
            code_handle = await tq.create_schedule(
                "taskq_owner_actor",
                "0 3 * * *",
                name="code_disabled",
                enabled=False,
                owner="code",
            )
            assert op_handle.overlap == "skip"
            owner_rows = {r.id: r for r in await tq.list_schedules(actor="taskq_owner_actor")}
            assert owner_rows[op_handle.schedule_id].overlap == "skip"
            assert owner_rows[op_handle.schedule_id].disabled_by == "operator"
            assert owner_rows[code_handle.schedule_id].disabled_by is None

            # Dynamic lane round trip.
            p1 = await tq.converge_schedule(
                "dynamic_lane_actor",
                "0 * * * *",
                name="prop-1",
                static_payload={"prop": 1},
            )
            p2 = await tq.converge_schedule(
                "dynamic_lane_actor",
                "0 * * * *",
                name="prop-2",
                static_payload={"prop": 2},
            )
            p_op = await tq.create_schedule(
                "dynamic_lane_actor",
                "0 * * * *",
                name="prop-op",
                enabled=False,
            )
            assert p1.created is True
            assert p2.created is True

            # Update timezone and dst_strategy through TaskQ.
            updated_p1 = await tq.update_schedule(
                p1.schedule.id,
                timezone="Europe/London",
                dst_strategy="firstof",
                overlap="skip",
            )
            assert updated_p1.timezone == "Europe/London"
            assert updated_p1.dst_strategy == "firstof"
            assert updated_p1.overlap == "skip"

            # Re-converge prop-1 definition cleanly.
            conv_p1 = await tq.converge_schedule(
                "dynamic_lane_actor",
                "*/15 * * * *",
                name="prop-1",
                timezone="Europe/London",
                dst_strategy="firstof",
                overlap="skip",
                static_payload={"prop": 1, "rev": 2},
            )
            assert conv_p1.created is False
            assert conv_p1.schedule.id == p1.schedule.id
            assert conv_p1.schedule.cron_expr == "*/15 * * * *"
            assert conv_p1.schedule.overlap == "skip"
            assert conv_p1.schedule.metadata == {"static_payload": {"prop": 1, "rev": 2}}

            # Turn off the dynamic lane with an explicit batch_size through TaskQ.
            assert await tq.disable_schedules_for_actors(["dynamic_lane_actor"], batch_size=1) == 2

            # Unrelated worker boot/takeover recovery must leave undeclared dynamic rows disabled.
            settings = _settings_for(module_pg_schema.pg_dsn, module_pg_schema.schema_name)
            pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=2)
            try:
                deps = worker_deps_for(settings, pool)
                unrelated_spec = CronScheduleSpec(
                    actor="unrelated_boot_actor",
                    cron_expr="0 1 * * *",
                    definition_owner="code",
                )
                await _register_cron_schedules(
                    pool_backend(settings, pool), deps, settings, [unrelated_spec]
                )
                assert await revert_stale_auto_disables(deps, settings, [unrelated_spec]) == 0
            finally:
                await pool.close()

            mid_rows = {r.name: r for r in await tq.list_schedules(actor="dynamic_lane_actor")}
            assert (mid_rows["prop-1"].enabled, mid_rows["prop-1"].disabled_by) == (False, "auto")
            assert (mid_rows["prop-2"].enabled, mid_rows["prop-2"].disabled_by) == (False, "auto")
            assert (mid_rows["prop-op"].enabled, mid_rows["prop-op"].disabled_by) == (
                False,
                "operator",
            )

            # Re-enable dynamic lane: recovers only 'auto' bindings, leaves prop-op disabled.
            assert (
                await tq.recover_auto_disabled_schedules(["dynamic_lane_actor"], batch_size=1) == 2
            )
            end_rows = {r.name: r for r in await tq.list_schedules(actor="dynamic_lane_actor")}
            assert (end_rows["prop-1"].enabled, end_rows["prop-1"].disabled_by) == (True, None)
            assert (end_rows["prop-2"].enabled, end_rows["prop-2"].disabled_by) == (True, None)
            assert (end_rows["prop-op"].enabled, end_rows["prop-op"].disabled_by) == (
                False,
                "operator",
            )
            assert p_op.schedule_id == end_rows["prop-op"].id

    async def test_worker_bootstrap_forwards_overlap_and_converges_without_timing_shift(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Bootstrap passes ``spec.overlap`` into create/converge and reports an
        operator-owned overlap mismatch as drift."""
        settings, backend, deps = self._bootstrap_context(clean_jobs_app, module_pg_schema)

        with structlog.testing.capture_logs():
            await _register_cron_schedules(
                backend,
                deps,
                settings,
                [
                    CronScheduleSpec(
                        actor="boot_overlap",
                        name="s1",
                        cron_expr="0 3 * * *",
                        overlap="skip",
                        owner="code",
                        definition_owner="operator",
                    )
                ],
            )
        row = await fetch_schedule(backend, "boot_overlap", "s1")
        assert row.overlap == "skip"

        custom_fire = row.next_fire_at + timedelta(minutes=7)
        seeded = await backend.update_schedule(row.id, ScheduleUpdateArgs(next_fire_at=custom_fire))
        assert seeded.overlap == "skip"

        with structlog.testing.capture_logs():
            await _register_cron_schedules(
                backend,
                deps,
                settings,
                [
                    CronScheduleSpec(
                        actor="boot_overlap",
                        name="s1",
                        cron_expr="0 3 * * *",
                        overlap="allow",
                        owner="code",
                        definition_owner="code",
                    )
                ],
            )
        converged = await fetch_schedule(backend, "boot_overlap", "s1")
        assert converged.overlap == "allow"
        assert converged.next_fire_at == custom_fire

        with structlog.testing.capture_logs() as logs:
            await _register_cron_schedules(
                backend,
                deps,
                settings,
                [
                    CronScheduleSpec(
                        actor="boot_overlap",
                        name="s1",
                        cron_expr="0 3 * * *",
                        overlap="skip",
                        owner="code",
                        definition_owner="operator",
                    )
                ],
            )
        entry = next(e for e in logs if e["event"] == "cron-schedule-drift")
        assert entry["drift"] == {"overlap": {"stored": "allow", "code": "skip"}}

    def _bootstrap_context(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> tuple[WorkerSettings, PostgresBackend, WorkerDeps]:
        settings = _settings_for(module_pg_schema.pg_dsn, module_pg_schema.schema_name)
        pool = clean_jobs_app.deps.worker_pool
        return settings, pool_backend(settings, pool), worker_deps_for(settings, pool)

    async def test_worker_bootstrap_code_def_code_owner_converges_and_reverts_auto_only(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """``definition_owner='code', owner='code'`` registers, converges, reverts
        stale auto-disable without drift warnings, and preserves operator disable."""
        settings, backend, deps = self._bootstrap_context(clean_jobs_app, module_pg_schema)

        spec_v1 = CronScheduleSpec(
            actor="boot_cc",
            name="s1",
            cron_expr="0 3 * * *",
            timezone="UTC",
            static_payload={"step": 1},
            owner="code",
            definition_owner="code",
        )
        with structlog.testing.capture_logs() as logs_v1:
            await _register_cron_schedules(backend, deps, settings, [spec_v1])
        assert any(
            e["event"] == "cron-schedule-registered" and e.get("actor") == "boot_cc"
            for e in logs_v1
        )
        assert not any(e["event"] == "cron-schedule-converged" for e in logs_v1)

        assert await backend.disable_schedules_for_actors(["boot_cc"]) == 1

        spec_v2 = CronScheduleSpec(
            actor="boot_cc",
            name="s1",
            cron_expr="0 5 * * *",
            timezone="America/New_York",
            dst_strategy="allof",
            static_payload={"step": 2},
            owner="code",
            definition_owner="code",
        )
        with structlog.testing.capture_logs() as logs_v2:
            await _register_cron_schedules(backend, deps, settings, [spec_v2])
        assert any(
            e["event"] == "cron-schedule-converged" and e.get("actor") == "boot_cc" for e in logs_v2
        )
        assert any(
            e["event"] == "cron-schedule-auto-disable-reverted" and e.get("actor") == "boot_cc"
            for e in logs_v2
        )
        assert not any(e["event"] == "cron-schedule-drift" for e in logs_v2)

        row_cc = await fetch_schedule(backend, "boot_cc", "s1")
        assert row_cc.cron_expr == "0 5 * * *"
        assert row_cc.timezone == "America/New_York"
        assert row_cc.dst_strategy == "allof"
        assert row_cc.metadata == {"static_payload": {"step": 2}}
        assert (row_cc.enabled, row_cc.disabled_by) == (True, None)

        # Operator disable is never reverted while definition still converges.
        await backend.update_schedule(row_cc.id, ScheduleUpdateArgs(enabled=False))
        spec_v3 = CronScheduleSpec(
            actor="boot_cc",
            name="s1",
            cron_expr="0 7 * * *",
            timezone="UTC",
            owner="code",
            definition_owner="code",
        )
        await _register_cron_schedules(backend, deps, settings, [spec_v3])
        row_after_op = await fetch_schedule(backend, "boot_cc", "s1")
        assert row_after_op.cron_expr == "0 7 * * *"
        assert (row_after_op.enabled, row_after_op.disabled_by) == (False, "operator")

    @pytest.mark.parametrize(
        (
            "actor",
            "definition_owner",
            "owner",
            "v2_enabled",
            "expected_cron",
            "expected_enabled",
            "expected_disabled_by",
            "expect_drift",
            "expect_reverted",
        ),
        [
            pytest.param(
                "boot_co",
                "code",
                "operator",
                True,
                "0 2 * * *",
                False,
                "auto",
                False,
                False,
                id="code_def-operator_owner-converges-without-revert",
            ),
            pytest.param(
                "boot_cc_off",
                "code",
                "code",
                False,
                "0 4 * * *",
                False,
                "auto",
                False,
                False,
                id="code_def-code_owner-enabled_false-converges-without-revert",
            ),
            pytest.param(
                "boot_oc",
                "operator",
                "code",
                True,
                "0 3 * * *",
                True,
                None,
                True,
                True,
                id="operator_def-code_owner-warns-drift-and-reverts-auto",
            ),
            pytest.param(
                "boot_oo",
                "operator",
                "operator",
                True,
                "0 2 * * *",
                False,
                "auto",
                True,
                False,
                id="operator_def-operator_owner-warns-drift-without-revert",
            ),
        ],
    )
    async def test_worker_bootstrap_ownership_matrix(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
        actor: str,
        definition_owner: Any,
        owner: Any,
        v2_enabled: bool,
        expected_cron: str,
        expected_enabled: bool,
        expected_disabled_by: str | None,
        expect_drift: bool,
        expect_reverted: bool,
    ) -> None:
        """Worker bootstrap keeps ``definition_owner`` and ``owner`` orthogonal
        across all remaining combinations after an auto-disable."""
        settings, backend, deps = self._bootstrap_context(clean_jobs_app, module_pg_schema)
        v1_cron = (
            "0 3 * * *"
            if actor == "boot_oc"
            else ("0 2 * * *" if actor == "boot_oo" else "0 1 * * *")
        )
        v2_cron = (
            "0 8 * * *"
            if actor == "boot_oc"
            else ("0 9 * * *" if actor == "boot_oo" else expected_cron)
        )
        await _register_cron_schedules(
            backend,
            deps,
            settings,
            [
                CronScheduleSpec(
                    actor=actor,
                    cron_expr=v1_cron,
                    owner=owner,
                    definition_owner=definition_owner,
                    enabled=True,
                )
            ],
        )
        assert await backend.disable_schedules_for_actors([actor]) == 1

        with structlog.testing.capture_logs() as logs:
            await _register_cron_schedules(
                backend,
                deps,
                settings,
                [
                    CronScheduleSpec(
                        actor=actor,
                        cron_expr=v2_cron,
                        owner=owner,
                        definition_owner=definition_owner,
                        enabled=v2_enabled,
                    )
                ],
            )
        has_drift = any(
            e["event"] == "cron-schedule-drift" and e.get("actor") == actor for e in logs
        )
        has_reverted = any(
            e["event"] == "cron-schedule-auto-disable-reverted" and e.get("actor") == actor
            for e in logs
        )
        assert has_drift is expect_drift
        assert has_reverted is expect_reverted

        row = await fetch_schedule(backend, actor)
        assert row.cron_expr == expected_cron
        assert (row.enabled, row.disabled_by) == (expected_enabled, expected_disabled_by)

    async def test_worker_bootstrap_warns_when_code_owned_disabled_spec_converges_enabled_row(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Converging an already-enabled row with ``definition_owner='code', enabled=False``
        preserves ``enabled=True`` and emits ``cron-schedule-converged-remains-enabled``."""
        settings, backend, deps = self._bootstrap_context(clean_jobs_app, module_pg_schema)

        await _register_cron_schedules(
            backend,
            deps,
            settings,
            [
                CronScheduleSpec(
                    actor="boot_stays_enabled",
                    name="main",
                    cron_expr="0 3 * * *",
                    owner="code",
                    definition_owner="code",
                    enabled=True,
                )
            ],
        )
        with structlog.testing.capture_logs() as logs:
            await _register_cron_schedules(
                backend,
                deps,
                settings,
                [
                    CronScheduleSpec(
                        actor="boot_stays_enabled",
                        name="main",
                        cron_expr="0 6 * * *",
                        owner="code",
                        definition_owner="code",
                        enabled=False,
                    )
                ],
            )

        row = await fetch_schedule(backend, "boot_stays_enabled", "main")
        assert row.cron_expr == "0 6 * * *"
        assert row.enabled is True
        assert row.disabled_by is None

        warnings = [e for e in logs if e.get("event") == "cron-schedule-converged-remains-enabled"]
        assert len(warnings) == 1, logs
        assert warnings[0]["actor"] == "boot_stays_enabled"
        assert warnings[0]["name"] == "main"
        assert warnings[0]["schedule_id"] == str(row.id)
        assert "enabled=False" in str(warnings[0]["remedy"])

    async def test_staged_disabled_at_birth_schedule_warns_unowned_when_flipped_enabled(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Flipping a staged CronScheduleSpec(enabled=False) to enabled=True
        leaves the unowned NULL-disabled row disabled and emits a loud
        cron-schedule-disabled-unowned warning with the update_schedule remedy,
        while staying silent for operator pauses and enabled schedules."""
        settings = _settings_for(module_pg_schema.pg_dsn, module_pg_schema.schema_name)
        pool = clean_jobs_app.deps.worker_pool
        backend = pool_backend(settings, pool)
        deps = worker_deps_for(settings, pool)

        for def_owner in ("operator", "code"):
            actor = f"staged_{def_owner}_actor"
            staged_off = CronScheduleSpec(
                actor=actor,
                name="primary",
                cron_expr="0 3 * * *",
                owner="code",
                definition_owner=def_owner,
                enabled=False,
            )
            # First boot creates an unowned disabled-at-birth row (enabled=False, disabled_by=None).
            await _register_cron_schedules(backend, deps, settings, [staged_off])
            created = await fetch_schedule(backend, actor, "primary")
            assert (created.enabled, created.disabled_by) == (False, None)

            # Re-booting while still declared enabled=False must NOT warn.
            with structlog.testing.capture_logs() as still_off_logs:
                await _register_cron_schedules(backend, deps, settings, [staged_off])
            assert not any(e["event"] == "cron-schedule-disabled-unowned" for e in still_off_logs)

            # Flipping the code declaration to enabled=True does NOT auto-enable the row,
            # and surfaces cron-schedule-disabled-unowned at WARNING with update_schedule remedy.
            flipped_on = CronScheduleSpec(
                actor=actor,
                name="primary",
                cron_expr="0 3 * * *",
                owner="code",
                definition_owner=def_owner,
                enabled=True,
            )
            with structlog.testing.capture_logs() as flip_logs:
                await _register_cron_schedules(backend, deps, settings, [flipped_on])
            warnings = [e for e in flip_logs if e["event"] == "cron-schedule-disabled-unowned"]
            assert len(warnings) == 1
            warn = warnings[0]
            assert warn["log_level"] == "warning"
            assert warn["actor"] == actor
            assert warn["name"] == "primary"
            assert warn["schedule_id"] == str(created.id)
            assert f"client.update_schedule(UUID('{created.id}'), enabled=True)" in str(
                warn["remedy"]
            )

            after_flip = await fetch_schedule(backend, actor, "primary")
            assert (after_flip.enabled, after_flip.disabled_by) == (False, None)

            # Explicit operator pause (disabled_by='operator') must NOT emit the unowned warning.
            await backend.update_schedule(created.id, ScheduleUpdateArgs(enabled=False))
            with structlog.testing.capture_logs() as op_logs:
                await _register_cron_schedules(backend, deps, settings, [flipped_on])
            assert not any(e["event"] == "cron-schedule-disabled-unowned" for e in op_logs)

            # Explicit update_schedule(enabled=True) clears the warning on subsequent boots.
            await backend.update_schedule(created.id, ScheduleUpdateArgs(enabled=True))
            with structlog.testing.capture_logs() as enabled_logs:
                await _register_cron_schedules(backend, deps, settings, [flipped_on])
            assert not any(e["event"] == "cron-schedule-disabled-unowned" for e in enabled_logs)

    async def test_bulk_disable_auto_recovery_contract_for_boot_and_leader_takeover(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Bulk disable marks rows disabled_by='auto' so a still-declared live
        code-owned lane recovers on worker boot and leader takeover, while
        undeclared off-lane rows and durable operator pauses remain disabled."""
        settings = _settings_for(module_pg_schema.pg_dsn, module_pg_schema.schema_name)
        pool = clean_jobs_app.deps.worker_pool
        backend = pool_backend(settings, pool)
        deps = worker_deps_for(settings, pool)

        # Default cron() declaration: owner="code", enabled=True, definition_owner="operator".
        live_spec = CronScheduleSpec(
            actor="lane_live_actor",
            name="primary",
            cron_expr="0 3 * * *",
            timezone="UTC",
            owner="code",
            definition_owner="operator",
        )
        off_lane_spec = CronScheduleSpec(
            actor="lane_off_actor",
            name="primary",
            cron_expr="0 4 * * *",
            timezone="UTC",
            owner="code",
            definition_owner="operator",
        )
        await _register_cron_schedules(backend, deps, settings, [live_spec, off_lane_spec])

        # Arm 1a — Same-actor worker boot recovers bulk-disabled live code-owned lane.
        assert await backend.disable_schedules_for_actors(["lane_live_actor"]) == 1
        paused_before_boot = await fetch_schedule(backend, "lane_live_actor", "primary")
        assert (paused_before_boot.enabled, paused_before_boot.disabled_by) == (False, "auto")

        with structlog.testing.capture_logs() as boot_logs:
            await _register_cron_schedules(backend, deps, settings, [live_spec])
        assert any(
            e["event"] == "cron-schedule-auto-disable-reverted"
            and e.get("actor") == "lane_live_actor"
            for e in boot_logs
        )
        after_boot = await fetch_schedule(backend, "lane_live_actor", "primary")
        assert (after_boot.enabled, after_boot.disabled_by) == (True, None)
        assert await backend.recover_auto_disabled_schedules(["lane_live_actor"]) == 0

        # Arm 1b — Same-actor leader takeover also recovers bulk-disabled live code-owned lane.
        assert await backend.disable_schedules_for_actors(["lane_live_actor"]) == 1
        paused_before_takeover = await fetch_schedule(backend, "lane_live_actor", "primary")
        assert (paused_before_takeover.enabled, paused_before_takeover.disabled_by) == (
            False,
            "auto",
        )

        with structlog.testing.capture_logs() as takeover_logs:
            reverted = await revert_stale_auto_disables(deps, settings, [live_spec])
        assert reverted == 1
        assert any(
            e["event"] == "cron-schedule-auto-disable-reverted-at-takeover"
            and e.get("actor") == "lane_live_actor"
            for e in takeover_logs
        )
        after_takeover = await fetch_schedule(backend, "lane_live_actor", "primary")
        assert (after_takeover.enabled, after_takeover.disabled_by) == (True, None)

        # Arm 2a — Off-lane teardown: when the actor is no longer declared on the
        # booting worker or taking-over leader, both leave the row disabled.
        assert await backend.disable_schedules_for_actors(["lane_off_actor"]) == 1
        await _register_cron_schedules(backend, deps, settings, [live_spec])
        assert await revert_stale_auto_disables(deps, settings, [live_spec]) == 0
        off_row = await fetch_schedule(backend, "lane_off_actor", "primary")
        assert (off_row.enabled, off_row.disabled_by) == (False, "auto")
        # Explicit recovery re-enables the undeclared off-lane row.
        assert await backend.recover_auto_disabled_schedules(["lane_off_actor"]) == 1
        off_row_recovered = await fetch_schedule(backend, "lane_off_actor", "primary")
        assert (off_row_recovered.enabled, off_row_recovered.disabled_by) == (True, None)

        # Arm 2b — Durable operator pause (update_schedule(..., enabled=False) ->
        # disabled_by='operator') survives BOTH worker boot and leader takeover
        # even while live_spec remains declared with owner="code", enabled=True.
        await backend.update_schedule(after_takeover.id, ScheduleUpdateArgs(enabled=False))
        op_paused = await fetch_schedule(backend, "lane_live_actor", "primary")
        assert (op_paused.enabled, op_paused.disabled_by) == (False, "operator")

        await _register_cron_schedules(backend, deps, settings, [live_spec])
        assert await revert_stale_auto_disables(deps, settings, [live_spec]) == 0
        after_op_boot_and_takeover = await fetch_schedule(backend, "lane_live_actor", "primary")
        assert (
            after_op_boot_and_takeover.enabled,
            after_op_boot_and_takeover.disabled_by,
        ) == (False, "operator")

    async def test_cron_due_read_orders_tied_next_fire_at_deterministically_by_id(
        self,
        clean_jobs_app: JobsApp,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The real PostgreSQL due read returns tied ``next_fire_at`` rows in
        strict ascending ``(next_fire_at, id)`` order regardless of insert order."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        tied_fire = await server_hour_floor(clean_pg_conn) - timedelta(minutes=5)

        created_ids: list[UUID] = []
        for idx in range(8):
            row = await backend.create_schedule(
                ScheduleCreateArgs(
                    actor="tied_order_actor",
                    name=f"s-{idx}",
                    cron_expr="0 * * * *",
                    timezone="UTC",
                    next_fire_at=tied_fire,
                )
            )
            created_ids.append(row.id)

        # Perturb heap order via an UPDATE on a subset of rows so physical tuple
        # order differs from primary-key order.
        for sid in reversed(created_ids[::2]):
            await clean_pg_conn.execute(
                f'UPDATE "{schema}".cron_schedules SET metadata = \'{{"touched": true}}\'::jsonb '  # noqa: S608  # Why: validated test-fixture schema identifier; id is $-bound.
                "WHERE id = $1",
                sid,
            )

        due_rows = await clean_pg_conn.fetch(cron_due_sql(schema), 5)
        returned_ids = [r["id"] for r in due_rows]
        assert returned_ids == sorted(created_ids)[:5]

    async def test_disabled_and_failure_disabled_gauges_refresh_periodically_and_on_auto_disable(
        self,
        clean_jobs_app: JobsApp,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """``taskq.cron.disabled_schedules`` tracks all disabled rows while
        ``taskq.cron.failure_disabled_schedules`` tracks only failure-count
        auto-disables (excluding intentional operator pauses and bulk teardowns).
        The leader's periodic sampler (``_queue_depth_loop``) reconciles both
        even when zero schedules are due, while an auto-disabling ``tick_cron``
        refreshes both immediately on commit."""
        from taskq.backend.clock import SystemClock
        from taskq.worker import _leader_sweeps
        from taskq.worker._leader_shared import SweepContext

        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        monkeypatch.setattr(otel_mod, "_otel_enabled", True)

        async def _sample_once() -> None:
            deps = worker_deps_for(settings, clean_jobs_app.deps.worker_pool)
            deps.is_leader.set()
            ctx = SweepContext(
                deps=deps,
                worker_id=new_uuid(),
                backend=backend,
                clock=SystemClock(),
            )
            shutdown = asyncio.Event()

            async def _stop_after_one_tick(ev: asyncio.Event, _secs: float) -> None:
                ev.set()

            monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _stop_after_one_tick)
            await _leader_sweeps._queue_depth_loop(ctx, shutdown)  # pyright: ignore[reportPrivateUsage]  # Why: driving the leader's real periodic metrics sampler directly.

        future = await server_hour_floor(clean_pg_conn) + timedelta(hours=4)
        bulk_row = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="gauge_lane_actor",
                name="bulk",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=future,
            )
        )
        op_row = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="gauge_op_actor",
                name="paused",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=future,
            )
        )

        # Baseline: zero disabled, zero failure-disabled.
        await _sample_once()
        assert disabled_schedules_count() == 0
        assert failure_disabled_schedules_count() == 0

        # Bulk lane teardown + operator pause raise total disabled inventory to 2,
        # but failure-disabled stays 0 (zero alert fatigue!).
        assert await backend.disable_schedules_for_actors([bulk_row.actor]) == 1
        await backend.update_schedule(op_row.id, ScheduleUpdateArgs(enabled=False))
        await _sample_once()
        assert disabled_schedules_count() == 2
        assert failure_disabled_schedules_count() == 0

        # A real failure-count auto-disable on tick_cron updates BOTH gauges
        # immediately on commit (total=3, failure-disabled=1).
        due = await server_hour_floor(clean_pg_conn)
        fail_row = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="gauge_missing_actor",
                name="failing",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=due,
            )
        )
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".cron_schedules SET consecutive_failures = 2 WHERE id = $1',  # noqa: S608  # Why: validated test-fixture schema identifier; id is $-bound.
            fail_row.id,
        )
        async with clean_pg_conn.transaction():
            fired = await tick_cron(
                clean_pg_conn, settings, make_backend(settings), schema, new_uuid()
            )
        assert fired == 0
        assert disabled_schedules_count() == 3
        assert failure_disabled_schedules_count() == 1

        # Recovering the failure-disabled row clears failure-disabled back to 0
        # on the next periodic sample while the operator pause keeps inventory=1.
        assert (
            await backend.recover_auto_disabled_schedules(
                ["gauge_lane_actor", "gauge_missing_actor"]
            )
            == 2
        )
        await _sample_once()
        assert disabled_schedules_count() == 1
        assert failure_disabled_schedules_count() == 0

        # Deleting the last disabled row settles inventory back to 0 even when empty.
        await backend.delete_schedule(op_row.id)
        await _sample_once()
        assert disabled_schedules_count() == 0
        assert failure_disabled_schedules_count() == 0
