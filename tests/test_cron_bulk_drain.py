"""Behavioural tests for bounded bulk schedule disable and auto-disable recovery.

Covers input validation, ``InMemoryBackend`` vs ``PostgresBackend`` parity,
multi-batch keyset draining, deadlock retry/exhaustion, stale-connection retry,
timeout/cancellation progress telemetry, pool-exhaustion bounds, and
``schedule_drain_statement_timeout_ms`` propagation through ``TaskQ``.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

import taskq.obs._otel as otel_mod
from taskq import TaskQ
from taskq._ids import new_uuid
from taskq.backend._protocol import (
    Backend,
    ScheduleCreateArgs,
    ScheduleUpdateArgs,
)
from taskq.backend._schedules import _drain_schedule_batch
from taskq.backend.postgres import PostgresBackend
from taskq.client import JobsClient
from taskq.obs import record_schedule_bulk_drain_timeout
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend

from ._cron_helpers import (
    PARITY_BACKEND_PARAMS,
    START_TIME,
    cleanup_tasks,
    counter_points,
    fetch_schedule,
    make_parity_backend,
    now_for_backend,
)
from ._ns_patch import patch_ns
from ._pg_locks import wait_for_lock_waiter
from .test_rt_cron_harness import pool_backend
from .test_worker_bootstrap import _settings_for


@pytest.fixture(params=PARITY_BACKEND_PARAMS)
def parity_backend(request: pytest.FixtureRequest) -> Backend:
    return make_parity_backend(request)


# ── Unit: Bulk Drain Validation, Retries & Telemetry Isolation ─────────────


class TestBulkDrainValidationAndUnitFaults:
    """Boundary validation, retry guards, and isolated metrics for bulk schedule drains."""

    @pytest.mark.parametrize(
        "bad_collection",
        ["actor_name", b"actor_name", bytearray(b"actor_name")],
        ids=["str", "bytes", "bytearray"],
    )
    async def test_bulk_ops_reject_bare_str_and_bytes(self, bad_collection: Any) -> None:
        backend = InMemoryBackend(clock=FakeClock(START_TIME))
        with pytest.raises(TypeError):
            await backend.disable_schedules_for_actors(bad_collection)
        with pytest.raises(TypeError):
            await backend.recover_auto_disabled_schedules(bad_collection)
        with pytest.raises(TypeError):
            await backend.recover_auto_disabled_schedules(["actor_a"], names=bad_collection)
        # Even when actors is empty, malformed names must still raise TypeError.
        with pytest.raises(TypeError):
            await backend.recover_auto_disabled_schedules([], names=bad_collection)

    async def test_bulk_ops_reject_nul_bytes(self) -> None:
        backend = InMemoryBackend(clock=FakeClock(START_TIME))
        with pytest.raises(ValueError, match="actors contains a NUL"):
            await backend.disable_schedules_for_actors(["good", "bad\x00actor"])
        with pytest.raises(ValueError, match="actors contains a NUL"):
            await backend.recover_auto_disabled_schedules(["bad\x00actor"])
        with pytest.raises(ValueError, match="names contains a NUL"):
            await backend.recover_auto_disabled_schedules(["good"], names=["bad\x00name"])

    @pytest.mark.parametrize(
        "bad_batch_size",
        [0, -1, -25, True, False],
        ids=["zero", "neg_one", "neg_25", "bool_true", "bool_false"],
    )
    async def test_bulk_ops_reject_invalid_batch_size_on_in_memory_and_jobs_client(
        self,
        bad_batch_size: Any,
    ) -> None:
        """``batch_size`` validation rejects non-positive ints and ``bool`` on
        both ``InMemoryBackend`` and ``JobsClient``, even when collections are empty."""
        backend = InMemoryBackend(clock=FakeClock(START_TIME))
        client = JobsClient(backend, clock=FakeClock(START_TIME))
        for target in (backend, client):
            with pytest.raises(ValueError, match="batch_size"):
                await target.disable_schedules_for_actors(["actor_a"], batch_size=bad_batch_size)
            with pytest.raises(ValueError, match="batch_size"):
                await target.disable_schedules_for_actors([], batch_size=bad_batch_size)
            with pytest.raises(ValueError, match="batch_size"):
                await target.recover_auto_disabled_schedules(["actor_a"], batch_size=bad_batch_size)
            with pytest.raises(ValueError, match="batch_size"):
                await target.recover_auto_disabled_schedules(
                    ["actor_a"], names=[], batch_size=bad_batch_size
                )

    async def test_bulk_drain_deadlock_exhaustion_preserves_committed_progress_and_aborts(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """After batch 1 commits 2 rows, exhausting all 3 deadlock retry attempts
        on batch 2 preserves ``committed_affected=2``, logs ``schedule-bulk-drain-aborted``
        with ``sqlstate='40P01'`` and ``timeout=False``, and re-raises
        ``DeadlockDetectedError`` without double-counting."""
        from taskq.backend import _schedules as schedules_mod

        first_last_id = new_uuid()
        attempts_seen: list[tuple[UUID, int]] = []
        sleep_calls: list[float] = []

        async def _no_sleep(delay: float) -> None:
            sleep_calls.append(delay)

        patch_ns(monkeypatch, schedules_mod, "asyncio", sleep=_no_sleep)

        @contextlib.asynccontextmanager
        async def _fake_gucs(*_args: Any, **_kwargs: Any) -> AsyncGenerator[None]:
            yield

        monkeypatch.setattr(schedules_mod, "bounded_batch_gucs", _fake_gucs)

        class _ScriptedConn:
            async def fetchrow(
                self,
                _sql: str,
                _actors: list[str],
                cursor: UUID,
                batch_size: int,
                *_extra: Any,
            ) -> dict[str, Any]:
                attempts_seen.append((cursor, batch_size))
                if len(attempts_seen) == 1:
                    return {
                        "matched_count": 2,
                        "last_id": first_last_id,
                        "affected_count": 2,
                    }
                raise asyncpg.DeadlockDetectedError("deadlock detected")

        class _ScriptedPool:
            def acquire(
                self, *, timeout: float | None = None
            ) -> contextlib.AbstractAsyncContextManager[_ScriptedConn]:
                assert timeout is not None and timeout > 0

                @contextlib.asynccontextmanager
                async def _checkout() -> AsyncGenerator[_ScriptedConn]:
                    yield _ScriptedConn()

                return _checkout()

        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(asyncpg.DeadlockDetectedError),
        ):
            await _drain_schedule_batch(
                _ScriptedPool(),  # type: ignore[arg-type]  # Why: narrow scripted pool driving deterministic deadlock exhaustion
                "SELECT 1",
                "recover_auto_disabled_schedules",
                [f"actor_{i}" for i in range(7)],
                names=[f"name_{i}" for i in range(6)],
                batch_size=2,
            )

        # Batch 1 committed (cursor=0), batch 2 retried 3 times at cursor=first_last_id.
        assert [c for c, _ in attempts_seen] == [
            UUID(int=0),
            first_last_id,
            first_last_id,
            first_last_id,
        ]
        assert len(sleep_calls) == 2
        retry_events = [e for e in logs if e.get("event") == "schedule-bulk-drain-deadlock-retry"]
        assert len(retry_events) == 2
        assert [e["attempt"] for e in retry_events] == [1, 2]
        assert all(e["committed_affected"] == 2 for e in retry_events)
        assert all(e["actor_count"] == 7 for e in retry_events)
        assert all(e["actors_sample"] == [f"actor_{i}" for i in range(5)] for e in retry_events)
        assert all(e["name_count"] == 6 for e in retry_events)
        assert all(e["names_sample"] == [f"name_{i}" for i in range(5)] for e in retry_events)
        abort_events = [e for e in logs if e.get("event") == "schedule-bulk-drain-aborted"]
        assert len(abort_events) == 1
        abort = abort_events[0]
        assert abort["batches_completed"] == 1
        assert abort["committed_affected"] == 2
        assert abort["actor_count"] == 7
        assert abort["actors_sample"] == [f"actor_{i}" for i in range(5)]
        assert abort["name_count"] == 6
        assert abort["names_sample"] == [f"name_{i}" for i in range(5)]
        assert abort["error_type"] == "DeadlockDetectedError"
        assert abort["sqlstate"] == "40P01"
        assert abort["timeout"] is False

    async def test_bulk_drain_retries_stale_connection_once_with_force_custom_plan(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A stale pooled connection raising ``InternalClientError`` on the
        first statement of a batch triggers a single fresh-connection retry via
        ``_with_fresh_connection_retry``, passes ``force_custom_plan=True`` to
        ``bounded_batch_gucs``, preserves committed progress from earlier
        batches, and propagates if the retry itself fails."""
        from taskq.backend import _schedules as schedules_mod

        first_last_id = new_uuid()
        second_last_id = new_uuid()
        force_custom_flags: list[bool] = []
        acquire_count = 0

        @contextlib.asynccontextmanager
        async def _recording_gucs(
            _conn: Any,
            *,
            statement_timeout_ms: int,
            statement_count: int,
            force_custom_plan: bool = False,
        ) -> AsyncGenerator[None]:
            assert statement_timeout_ms > 0
            assert statement_count == 1
            force_custom_flags.append(force_custom_plan)
            yield

        monkeypatch.setattr(schedules_mod, "bounded_batch_gucs", _recording_gucs)

        class _ScriptedConn:
            def __init__(self, call_no: int) -> None:
                self._call_no = call_no

            async def fetchrow(
                self,
                _sql: str,
                _actors: list[str],
                cursor: UUID,
                _batch_size: int,
                *_extra: Any,
            ) -> dict[str, Any]:
                if self._call_no == 1:
                    assert cursor == UUID(int=0)
                    return {"matched_count": 2, "last_id": first_last_id, "affected_count": 2}
                if self._call_no == 2:
                    assert cursor == first_last_id
                    raise asyncpg.exceptions.InternalClientError("protocol desync on stale conn")
                assert cursor == first_last_id
                return {"matched_count": 1, "last_id": second_last_id, "affected_count": 1}

        class _ScriptedPool:
            def acquire(
                self, *, timeout: float | None = None
            ) -> contextlib.AbstractAsyncContextManager[_ScriptedConn]:
                nonlocal acquire_count
                assert timeout is not None and timeout > 0
                acquire_count += 1
                call_no = acquire_count

                @contextlib.asynccontextmanager
                async def _checkout() -> AsyncGenerator[_ScriptedConn]:
                    yield _ScriptedConn(call_no)

                return _checkout()

        with structlog.testing.capture_logs() as logs:
            affected = await _drain_schedule_batch(
                _ScriptedPool(),  # type: ignore[arg-type]  # Why: narrow scripted pool exercising dead-on-acquire retry
                "SELECT 1",
                "disable_schedules_for_actors",
                ["actor_a"],
                batch_size=2,
            )

        assert affected == 3
        assert acquire_count == 3
        assert force_custom_flags == [True, True, True]
        assert any(e.get("event") == "pool-conn-dead-on-acquire" for e in logs)
        assert not any(e.get("event") == "schedule-bulk-drain-aborted" for e in logs)

        # A second consecutive InternalClientError on the retry propagates and aborts.
        class _AlwaysStaleConn:
            async def fetchrow(self, *_args: Any) -> dict[str, Any]:
                raise asyncpg.exceptions.InternalClientError("persistent driver state fault")

        class _AlwaysStalePool:
            def __init__(self) -> None:
                self.acquires = 0

            def acquire(
                self, *, timeout: float | None = None
            ) -> contextlib.AbstractAsyncContextManager[_AlwaysStaleConn]:
                self.acquires += 1

                @contextlib.asynccontextmanager
                async def _checkout() -> AsyncGenerator[_AlwaysStaleConn]:
                    yield _AlwaysStaleConn()

                return _checkout()

        failing_pool = _AlwaysStalePool()
        with (
            structlog.testing.capture_logs() as abort_logs,
            pytest.raises(asyncpg.exceptions.InternalClientError, match="persistent"),
        ):
            await _drain_schedule_batch(
                failing_pool,  # type: ignore[arg-type]  # Why: narrow scripted pool verifying bounded single retry
                "SELECT 1",
                "disable_schedules_for_actors",
                ["actor_a"],
                batch_size=2,
            )
        assert failing_pool.acquires == 2
        assert any(e.get("event") == "schedule-bulk-drain-aborted" for e in abort_logs)

    def test_bulk_drain_timeout_metric_is_isolated_from_leader_sweep_timeouts(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """record_schedule_bulk_drain_timeout emits taskq.schedule.bulk_drain_timeouts
        with operation, respects _otel_enabled, and never touches sweep_timeouts."""
        reader = InMemoryMetricReader()
        meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-bulk-drain-unit")
        monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
        monkeypatch.setattr(
            otel_mod,
            "_sweep_timeouts",
            meter.create_counter("taskq.maintenance_leader.sweep_timeouts", unit="1"),
        )
        monkeypatch.setattr(otel_mod, "_otel_enabled", True)

        record_schedule_bulk_drain_timeout("disable_schedules_for_actors")
        record_schedule_bulk_drain_timeout("recover_auto_disabled_schedules")
        monkeypatch.setattr(otel_mod, "_otel_enabled", False)
        record_schedule_bulk_drain_timeout("disable_schedules_for_actors")

        bulk_points = counter_points(reader, "taskq.schedule.bulk_drain_timeouts")
        assert bulk_points == [
            ({"operation": "disable_schedules_for_actors"}, 1),
            ({"operation": "recover_auto_disabled_schedules"}, 1),
        ]
        assert counter_points(reader, "taskq.maintenance_leader.sweep_timeouts") == []


# ── Differential Parity: InMemoryBackend vs PostgresBackend ────────────────


class TestBulkDisableAndRecoverParity:
    """disable_schedules_for_actors & recover_auto_disabled_schedules parity."""

    async def test_bulk_disable_and_recover_lifecycle(self, parity_backend: Backend) -> None:
        base_fire = now_for_backend(parity_backend) + timedelta(hours=3)

        # Empty collections short-circuit to 0.
        assert await parity_backend.disable_schedules_for_actors([]) == 0
        assert await parity_backend.recover_auto_disabled_schedules([]) == 0
        assert await parity_backend.recover_auto_disabled_schedules(["lane_a"], names=[]) == 0

        # Seed schedules across two actors:
        # lane_a: p1 (enabled), p2 (enabled), p_op (operator-disabled), p_code_off (code-disabled, NULL marker)
        # lane_b: other (enabled)
        s_p1 = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="lane_a",
                name="p1",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=base_fire,
            )
        )
        s_p2 = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="lane_a",
                name="p2",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=base_fire,
            )
        )
        s_op = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="lane_a",
                name="p_op",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=base_fire,
                enabled=False,
                owner="operator",
            )
        )
        s_null = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="lane_a",
                name="p_null",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=base_fire,
                enabled=False,
                owner="code",
            )
        )
        s_other = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="lane_b",
                name="other",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=base_fire,
            )
        )

        # Disable lane_a (with duplicate actor names and explicit batch_size): flips only p1 and p2.
        assert (
            await parity_backend.disable_schedules_for_actors(["lane_a", "lane_a"], batch_size=1)
            == 2
        )
        # Idempotent second call flips 0.
        assert await parity_backend.disable_schedules_for_actors(["lane_a"], batch_size=1) == 0

        r_p1 = await fetch_schedule(parity_backend, "lane_a", "p1")
        r_p2 = await fetch_schedule(parity_backend, "lane_a", "p2")
        r_op = await fetch_schedule(parity_backend, "lane_a", "p_op")
        r_null = await fetch_schedule(parity_backend, "lane_a", "p_null")
        r_other = await fetch_schedule(parity_backend, "lane_b", "other")

        assert (r_p1.enabled, r_p1.disabled_by) == (False, "auto")
        assert (r_p2.enabled, r_p2.disabled_by) == (False, "auto")
        assert (r_op.enabled, r_op.disabled_by) == (False, "operator")
        assert (r_null.enabled, r_null.disabled_by) == (False, None)
        assert r_other.enabled is True

        # Attach failure state on BOTH p1 (named arm) and p2 (broad arm) to verify
        # both recovery paths clear failure counters while preserving next_fire_at.
        await parity_backend.update_schedule(
            s_p1.id,
            ScheduleUpdateArgs(consecutive_failures=3, last_fire_error="blip-p1"),
        )
        await parity_backend.update_schedule(
            s_p2.id,
            ScheduleUpdateArgs(consecutive_failures=5, last_fire_error="blip-p2"),
        )

        # Targeted recovery by names recovers only p1.
        assert (
            await parity_backend.recover_auto_disabled_schedules(
                ["lane_a"], names=["p1"], batch_size=1
            )
            == 1
        )
        r_p1_after = await fetch_schedule(parity_backend, "lane_a", "p1")
        r_p2_after = await fetch_schedule(parity_backend, "lane_a", "p2")
        assert (r_p1_after.enabled, r_p1_after.disabled_by) == (True, None)
        assert r_p1_after.consecutive_failures == 0
        assert r_p1_after.last_fire_error is None
        assert r_p1_after.next_fire_at == base_fire
        assert (r_p2_after.enabled, r_p2_after.disabled_by) == (False, "auto")
        assert r_p2_after.consecutive_failures == 5
        assert r_p2_after.last_fire_error == "blip-p2"

        # Broad recovery on lane_a recovers p2 only, resets its failure state, and
        # preserves p_op ('operator') and p_null (NULL).
        assert await parity_backend.recover_auto_disabled_schedules(["lane_a"]) == 1
        assert await parity_backend.recover_auto_disabled_schedules(["lane_a"]) == 0

        r_p2_final = await fetch_schedule(parity_backend, "lane_a", "p2")
        r_op_final = await fetch_schedule(parity_backend, "lane_a", "p_op")
        r_null_final = await fetch_schedule(parity_backend, "lane_a", "p_null")
        assert (r_p2_final.enabled, r_p2_final.disabled_by) == (True, None)
        assert r_p2_final.consecutive_failures == 0
        assert r_p2_final.last_fire_error is None
        assert r_p2_final.next_fire_at == base_fire
        assert (r_op_final.enabled, r_op_final.disabled_by) == (False, "operator")
        assert (r_null_final.enabled, r_null_final.disabled_by) == (False, None)
        assert s_p2.id == r_p2_final.id
        assert s_op.id == r_op_final.id
        assert s_null.id == r_null_final.id
        assert s_other.id == r_other.id

    async def test_bulk_disable_clears_mid_streak_failure_state(
        self, parity_backend: Backend
    ) -> None:
        """Bulk-disabling a schedule mid-failure-streak clears
        ``consecutive_failures`` and ``last_fire_error`` so bulk lane teardowns
        never leave behind a hybrid row indistinguishable from a failure-count
        auto-disable."""
        base_fire = now_for_backend(parity_backend) + timedelta(hours=3)
        mid_streak = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="streak_lane",
                name="mid-streak",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=base_fire,
            )
        )
        await parity_backend.update_schedule(
            mid_streak.id,
            ScheduleUpdateArgs(
                consecutive_failures=2,
                last_fire_error="transient factory boom",
            ),
        )
        already_paused = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="streak_lane",
                name="already-paused",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=base_fire,
                enabled=False,
                owner="operator",
            )
        )
        await parity_backend.update_schedule(
            already_paused.id,
            ScheduleUpdateArgs(
                consecutive_failures=1,
                last_fire_error="prior error before operator pause",
            ),
        )

        assert await parity_backend.disable_schedules_for_actors(["streak_lane"]) == 1

        disabled_row = await fetch_schedule(parity_backend, "streak_lane", "mid-streak")
        assert disabled_row.enabled is False
        assert disabled_row.disabled_by == "auto"
        assert disabled_row.consecutive_failures == 0
        assert disabled_row.last_fire_error is None

        # Already-disabled row was not touched by the bulk disable.
        paused_row = await fetch_schedule(parity_backend, "streak_lane", "already-paused")
        assert paused_row.enabled is False
        assert paused_row.disabled_by == "operator"
        assert paused_row.consecutive_failures == 1
        assert paused_row.last_fire_error == "prior error before operator pause"


# ── Real PostgreSQL: Multi-Batch Drains, Cursor Safety & Timeout Bounds ────


@pytest.mark.integration
class TestBulkDrainPostgres:
    """Real-PG keyset draining, lock handling, deadlock recovery, and timeout bounds."""

    async def test_empty_bulk_ops_execute_zero_db_queries(
        self,
        clean_jobs_app: JobsApp,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        backend = clean_jobs_app.backend

        class _FailPool:
            def acquire(self, *_args: object, **_kwargs: object) -> object:
                raise AssertionError("pool must not be acquired for empty actors/names")

        monkeypatch.setattr(clean_jobs_app.deps, "worker_pool", _FailPool())
        assert await backend.disable_schedules_for_actors([]) == 0
        assert await backend.recover_auto_disabled_schedules([]) == 0
        assert await backend.recover_auto_disabled_schedules(["any_actor"], names=[]) == 0

    async def test_multi_batch_drain_disables_and_recovers_all_rows(
        self,
        clean_jobs_app: JobsApp,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Per-transaction write bound is enforced across disable, broad recover,
        and named recover drains: no single transaction mutates more than
        ``batch_size`` rows (verified via PostgreSQL ``xmin``), and nonpositive
        ``batch_size`` raises ``ValueError``."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        fire = datetime.now(UTC) + timedelta(hours=2)

        for bad_batch_size in (0, -1, -25, True, False):
            with pytest.raises(ValueError, match="batch_size"):
                await backend.disable_schedules_for_actors(
                    ["batch_actor"], batch_size=bad_batch_size
                )
            with pytest.raises(ValueError, match="batch_size"):
                await backend.disable_schedules_for_actors([], batch_size=bad_batch_size)
            with pytest.raises(ValueError, match="batch_size"):
                await backend.recover_auto_disabled_schedules(
                    ["batch_actor"], batch_size=bad_batch_size
                )
            with pytest.raises(ValueError, match="batch_size"):
                await backend.recover_auto_disabled_schedules(
                    ["batch_actor"], names=["s-0"], batch_size=bad_batch_size
                )

        for i in range(7):
            await backend.create_schedule(
                ScheduleCreateArgs(
                    actor="batch_actor",
                    name=f"s-{i}",
                    cron_expr="0 * * * *",
                    timezone="UTC",
                    next_fire_at=fire,
                )
            )

        async def _xmin_counts(names: list[str] | None = None) -> list[int]:
            if names is None:
                recs = await clean_pg_conn.fetch(
                    "SELECT xmin::text AS txid, count(*)::int AS cnt "  # noqa: S608  # Why: test-fixture schema identifier; actor is $-bound
                    f'FROM "{schema}".cron_schedules '
                    "WHERE actor = $1 GROUP BY xmin",
                    "batch_actor",
                )
            else:
                recs = await clean_pg_conn.fetch(
                    "SELECT xmin::text AS txid, count(*)::int AS cnt "  # noqa: S608  # Why: test-fixture schema identifier; actor/names are $-bound
                    f'FROM "{schema}".cron_schedules '
                    "WHERE actor = $1 AND name = ANY($2::text[]) GROUP BY xmin",
                    "batch_actor",
                    names,
                )
            return sorted(int(r["cnt"]) for r in recs)

        disabled = await backend.disable_schedules_for_actors(["batch_actor"], batch_size=2)
        assert disabled == 7
        disable_tx_counts = await _xmin_counts()
        assert disable_tx_counts == [1, 2, 2, 2], (
            f"expected 4 distinct transactions of <= 2 rows each, got {disable_tx_counts}"
        )
        rows = await backend.list_schedules(actor="batch_actor")
        assert all(not r.enabled and r.disabled_by == "auto" for r in rows)

        recovered = await backend.recover_auto_disabled_schedules(["batch_actor"], batch_size=2)
        assert recovered == 7
        recover_tx_counts = await _xmin_counts()
        assert recover_tx_counts == [1, 2, 2, 2], (
            f"expected 4 distinct transactions of <= 2 rows each, got {recover_tx_counts}"
        )
        rows_after = await backend.list_schedules(actor="batch_actor")
        assert all(r.enabled and r.disabled_by is None for r in rows_after)

        # Named recovery drain enforces the same per-transaction bound.
        assert await backend.disable_schedules_for_actors(["batch_actor"], batch_size=2) == 7
        target_names = [f"s-{i}" for i in range(5)]
        recovered_named = await backend.recover_auto_disabled_schedules(
            ["batch_actor"], names=target_names, batch_size=2
        )
        assert recovered_named == 5
        named_tx_counts = await _xmin_counts(names=target_names)
        assert named_tx_counts == [1, 2, 2], (
            f"expected 3 distinct transactions of <= 2 rows each, got {named_tx_counts}"
        )

    async def test_bulk_drain_mid_failure_emits_progress_telemetry_and_converges_on_rerun(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """When a later batch hits PostgreSQL statement_timeout on a locked row,
        earlier batches stay committed, ``schedule-bulk-drain-aborted`` logs the
        committed count, timeout telemetry names the operation, and re-running
        after the lock clears converges idempotently."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        fire = datetime.now(UTC) + timedelta(hours=2)

        created = [
            await backend.create_schedule(
                ScheduleCreateArgs(
                    actor="abort_drain_actor",
                    name=f"s-{i}",
                    cron_expr="0 * * * *",
                    timezone="UTC",
                    next_fire_at=fire,
                )
            )
            for i in range(5)
        ]
        ordered_ids = sorted(r.id for r in created)
        # Batch 1 updates ordered_ids[0:2] and commits; batch 2 blocks on ordered_ids[2].
        blocked_id = ordered_ids[2]

        reader = InMemoryMetricReader()
        meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-bulk-drain-pg")
        monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
        monkeypatch.setattr(
            otel_mod,
            "_sweep_timeouts",
            meter.create_counter("taskq.maintenance_leader.sweep_timeouts", unit="1"),
        )
        monkeypatch.setattr(otel_mod, "_otel_enabled", True)

        monkeypatch.setattr(
            clean_jobs_app.deps.settings, "schedule_drain_statement_timeout_ms", 500
        )

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            async with holder.transaction():
                await holder.fetchrow(
                    f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: test-fixture schema identifier; id is $-bound
                    blocked_id,
                )
                with (
                    structlog.testing.capture_logs() as logs,
                    pytest.raises(asyncpg.QueryCanceledError),
                ):
                    await backend.disable_schedules_for_actors(
                        ["abort_drain_actor"],
                        batch_size=2,
                    )
        finally:
            await holder.close()

        abort_events = [e for e in logs if e.get("event") == "schedule-bulk-drain-aborted"]
        assert len(abort_events) == 1
        abort = abort_events[0]
        assert abort["operation"] == "disable_schedules_for_actors"
        assert abort["batch_size"] == 2
        assert abort["statement_timeout_ms"] == 500
        assert abort["actor_count"] == 1
        assert abort["actors_sample"] == ["abort_drain_actor"]
        assert abort["batches_completed"] == 1
        assert abort["committed_affected"] == 2
        assert abort["error_type"] == "QueryCanceledError"
        assert isinstance(abort["error"], str) and "QueryCanceledError" in abort["error"]
        assert abort["sqlstate"] == "57014"
        assert abort["timeout"] is True
        assert isinstance(abort["batch_elapsed_ms"], int) and abort["batch_elapsed_ms"] >= 0
        assert (
            isinstance(abort["elapsed_ms"], int)
            and abort["elapsed_ms"] >= abort["batch_elapsed_ms"]
        )
        assert counter_points(reader, "taskq.schedule.bulk_drain_timeouts") == [
            ({"operation": "disable_schedules_for_actors"}, 1),
        ]
        assert counter_points(reader, "taskq.maintenance_leader.sweep_timeouts") == []

        # Earlier batch remained durably committed.
        mid_rows = {r.id: r for r in await backend.list_schedules(actor="abort_drain_actor")}
        assert all(not mid_rows[sid].enabled for sid in ordered_ids[:2])
        assert all(mid_rows[sid].enabled for sid in ordered_ids[2:])

        # Re-running after lock release converges idempotently over the remaining 3 rows.
        remaining = await backend.disable_schedules_for_actors(["abort_drain_actor"], batch_size=2)
        assert remaining == 3
        end_rows = await backend.list_schedules(actor="abort_drain_actor")
        assert all(not r.enabled and r.disabled_by == "auto" for r in end_rows)

    async def test_bulk_drain_caller_cancellation_logs_progress_without_timeout_metric(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Cancelling an in-flight ``disable_schedules_for_actors`` on batch 2
        propagates ``asyncio.CancelledError``, leaves batch 1 durably committed,
        emits ``schedule-bulk-drain-aborted`` with ``timeout=False`` and no
        ``sqlstate``, and increments neither bulk-drain nor leader timeout counters."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        fire = datetime.now(UTC) + timedelta(hours=2)

        created = [
            await backend.create_schedule(
                ScheduleCreateArgs(
                    actor="cancel_drain_actor",
                    name=f"s-{i}",
                    cron_expr="0 * * * *",
                    timezone="UTC",
                    next_fire_at=fire,
                )
            )
            for i in range(5)
        ]
        ordered_ids = sorted(r.id for r in created)
        # Batch 1 updates ordered_ids[0:2] and commits; batch 2 blocks on ordered_ids[2].
        blocked_id = ordered_ids[2]

        reader = InMemoryMetricReader()
        meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-bulk-drain-cancel-pg")
        monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
        monkeypatch.setattr(
            otel_mod,
            "_sweep_timeouts",
            meter.create_counter("taskq.maintenance_leader.sweep_timeouts", unit="1"),
        )
        monkeypatch.setattr(otel_mod, "_otel_enabled", True)

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        spawned: list[asyncio.Task[Any]] = []
        try:
            async with holder.transaction():
                await holder.fetchrow(
                    f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: test-fixture schema identifier; id is $-bound
                    blocked_id,
                )
                with structlog.testing.capture_logs() as logs:
                    drain_task = asyncio.create_task(
                        backend.disable_schedules_for_actors(["cancel_drain_actor"], batch_size=2)
                    )
                    spawned.append(drain_task)
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment="disabled_by = 'auto'",
                        schema=schema,
                    )
                    drain_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await drain_task
        finally:
            await cleanup_tasks(spawned)
            await holder.close()

        abort_events = [e for e in logs if e.get("event") == "schedule-bulk-drain-aborted"]
        assert len(abort_events) == 1
        abort = abort_events[0]
        assert abort["operation"] == "disable_schedules_for_actors"
        assert abort["batch_size"] == 2
        assert abort["statement_timeout_ms"] == int(
            clean_jobs_app.deps.settings.schedule_drain_statement_timeout_ms
        )
        assert abort["actor_count"] == 1
        assert abort["actors_sample"] == ["cancel_drain_actor"]
        assert abort["batches_completed"] == 1
        assert abort["committed_affected"] == 2
        assert abort["error_type"] == "CancelledError"
        assert abort["timeout"] is False
        assert "sqlstate" not in abort
        assert isinstance(abort["batch_elapsed_ms"], int) and abort["batch_elapsed_ms"] >= 0
        assert (
            isinstance(abort["elapsed_ms"], int)
            and abort["elapsed_ms"] >= abort["batch_elapsed_ms"]
        )
        assert counter_points(reader, "taskq.schedule.bulk_drain_timeouts") == []
        assert counter_points(reader, "taskq.maintenance_leader.sweep_timeouts") == []

        # Batch 1 stayed committed; remaining rows converge cleanly on re-run.
        mid_rows = {r.id: r for r in await backend.list_schedules(actor="cancel_drain_actor")}
        assert all(not mid_rows[sid].enabled for sid in ordered_ids[:2])
        assert all(mid_rows[sid].enabled for sid in ordered_ids[2:])
        assert await backend.disable_schedules_for_actors(["cancel_drain_actor"], batch_size=2) == 3

    async def test_locked_lowest_id_row_is_not_skipped_by_disable_or_recover_cursor(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Plain FOR UPDATE waits on a transiently locked lowest-ID row instead
        of skipping past it via the keyset cursor."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        fire = datetime.now(UTC) + timedelta(hours=2)

        r1 = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="lock_cursor_actor",
                name="first",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=fire,
            )
        )
        r2 = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="lock_cursor_actor",
                name="second",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=fire,
            )
        )
        low_id, high_id = sorted([r1.id, r2.id])

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        spawned: list[asyncio.Task[Any]] = []
        try:
            # 1. Disable drain: lock lowest-ID row, release without changing it -> both disabled.
            async with holder.transaction():
                await holder.fetchrow(
                    f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: test-fixture schema identifier
                    low_id,
                )
                disable_task = asyncio.create_task(
                    backend.disable_schedules_for_actors(["lock_cursor_actor"], batch_size=1)
                )
                spawned.append(disable_task)
                try:
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment="disabled_by = 'auto'",
                        schema=schema,
                    )
                except BaseException:
                    disable_task.cancel()
                    raise
            assert await disable_task == 2
            after_disable = {
                r.id: r for r in await backend.list_schedules(actor="lock_cursor_actor")
            }
            assert after_disable[low_id].enabled is False
            assert after_disable[low_id].disabled_by == "auto"
            assert after_disable[high_id].enabled is False
            assert after_disable[high_id].disabled_by == "auto"

            # 2. Recover drain: lock lowest-ID row, release without changing it -> both recovered.
            async with holder.transaction():
                await holder.fetchrow(
                    f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: test-fixture schema identifier
                    low_id,
                )
                recover_task = asyncio.create_task(
                    backend.recover_auto_disabled_schedules(["lock_cursor_actor"], batch_size=1)
                )
                spawned.append(recover_task)
                try:
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment="disabled_by = NULL",
                        schema=schema,
                    )
                except BaseException:
                    recover_task.cancel()
                    raise
            assert await recover_task == 2
            after_recover = {
                r.id: r for r in await backend.list_schedules(actor="lock_cursor_actor")
            }
            assert after_recover[low_id].enabled is True
            assert after_recover[low_id].disabled_by is None
            assert after_recover[high_id].enabled is True
            assert after_recover[high_id].disabled_by is None
        finally:
            await cleanup_tasks(spawned)
            await holder.close()

    async def test_concurrent_operator_disable_survives_waiting_disable_and_recover_drains(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """An operator disable committing while a batch waits is never overwritten
        or miscounted by either disable_schedules_for_actors or
        recover_auto_disabled_schedules."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        fire = datetime.now(UTC) + timedelta(hours=2)

        # Disable drain race: operator disables low_id while batch waits on it.
        d1 = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="op_race_disable",
                name="a",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=fire,
            )
        )
        d2 = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="op_race_disable",
                name="b",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=fire,
            )
        )
        d_low, d_high = sorted([d1.id, d2.id])

        # Recover drain race: two auto-disabled rows; operator claims low_id while recover waits.
        c1 = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="op_race_recover",
                name="a",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=fire,
            )
        )
        c2 = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="op_race_recover",
                name="b",
                cron_expr="0 * * * *",
                timezone="UTC",
                next_fire_at=fire,
            )
        )
        assert await backend.disable_schedules_for_actors(["op_race_recover"]) == 2
        c_low, c_high = sorted([c1.id, c2.id])

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        spawned: list[asyncio.Task[Any]] = []
        try:
            async with holder.transaction():
                await holder.execute(
                    f'UPDATE "{schema}".cron_schedules '  # noqa: S608  # Why: test-fixture schema identifier
                    "SET enabled = false, disabled_by = 'operator' WHERE id = $1",
                    d_low,
                )
                disable_task = asyncio.create_task(
                    backend.disable_schedules_for_actors(["op_race_disable"], batch_size=1)
                )
                spawned.append(disable_task)
                try:
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment="disabled_by = 'auto'",
                        schema=schema,
                    )
                except BaseException:
                    disable_task.cancel()
                    raise
            assert await disable_task == 1
            d_rows = {r.id: r for r in await backend.list_schedules(actor="op_race_disable")}
            assert (d_rows[d_low].enabled, d_rows[d_low].disabled_by) == (False, "operator")
            assert (d_rows[d_high].enabled, d_rows[d_high].disabled_by) == (False, "auto")

            async with holder.transaction():
                await holder.execute(
                    f'UPDATE "{schema}".cron_schedules '  # noqa: S608  # Why: test-fixture schema identifier
                    "SET enabled = false, disabled_by = 'operator' WHERE id = $1",
                    c_low,
                )
                recover_task = asyncio.create_task(
                    backend.recover_auto_disabled_schedules(["op_race_recover"], batch_size=1)
                )
                spawned.append(recover_task)
                try:
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment="disabled_by = NULL",
                        schema=schema,
                    )
                except BaseException:
                    recover_task.cancel()
                    raise
            assert await recover_task == 1
            c_rows = {r.id: r for r in await backend.list_schedules(actor="op_race_recover")}
            assert (c_rows[c_low].enabled, c_rows[c_low].disabled_by) == (False, "operator")
            assert (c_rows[c_high].enabled, c_rows[c_high].disabled_by) == (True, None)
        finally:
            await cleanup_tasks(spawned)
            await holder.close()

    async def test_bulk_drain_retries_and_recovers_from_batch_deadlock(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A cross-order row lock holder triggering PostgreSQL deadlock (40P01)
        during a bulk drain batch is retried with backoff; once the concurrent
        holder commits, the retry succeeds and disables every target row."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        fire = datetime.now(UTC) + timedelta(hours=2)

        created = [
            await backend.create_schedule(
                ScheduleCreateArgs(
                    actor="deadlock_recovery_actor",
                    name=f"s-{i}",
                    cron_expr="0 * * * *",
                    timezone="UTC",
                    next_fire_at=fire,
                )
            )
            for i in range(2)
        ]
        low_id, high_id = sorted(r.id for r in created)

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        spawned: list[asyncio.Task[Any]] = []
        try:
            with structlog.testing.capture_logs() as logs:
                async with holder.transaction():
                    await holder.fetchrow(
                        f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: test-fixture schema identifier; id is $-bound
                        high_id,
                    )
                    drain = asyncio.create_task(
                        backend.disable_schedules_for_actors(
                            ["deadlock_recovery_actor"], batch_size=2
                        )
                    )
                    spawned.append(drain)
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment="disabled_by = 'auto'",
                        schema=schema,
                    )
                    # Locking low_id while holding high_id inverts the drain's id-order
                    # lock acquisition; PG aborts the drain's attempt with 40P01 and lets
                    # holder commit, after which the drain's retry disables both rows.
                    await holder.execute(
                        f'UPDATE "{schema}".cron_schedules SET last_fired_at = now() WHERE id = $1',  # noqa: S608  # Why: test-fixture schema identifier; id is $-bound
                        low_id,
                    )
                disabled = await drain
        finally:
            await cleanup_tasks(spawned)
            await holder.close()

        assert disabled == 2
        retry_events = [e for e in logs if e.get("event") == "schedule-bulk-drain-deadlock-retry"]
        assert retry_events, f"expected a real 40P01 deadlock retry log, got {logs}"
        assert retry_events[0]["operation"] == "disable_schedules_for_actors"
        assert retry_events[0]["attempt"] == 1
        assert retry_events[0]["actor_count"] == 1
        assert retry_events[0]["actors_sample"] == ["deadlock_recovery_actor"]
        assert not any(e.get("event") == "schedule-bulk-drain-aborted" for e in logs)

        rows = {r.id: r for r in await backend.list_schedules(actor="deadlock_recovery_actor")}
        assert all(not r.enabled and r.disabled_by == "auto" for r in rows.values())
        assert rows[low_id].last_fired_at is not None

    async def test_update_schedule_and_bulk_drain_timeout_cleanly_on_exhausted_pool(
        self,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An exhausted worker pool fails loudly with ``TimeoutError`` on every
        ``update_schedule`` branch and on bulk schedule drains, incrementing
        ``taskq.schedule.bulk_drain_timeouts`` and logging ``schedule-bulk-drain-aborted``."""
        settings = _settings_for(
            module_pg_schema.pg_dsn,
            module_pg_schema.schema_name,
        )
        monkeypatch.setattr(settings, "dispatcher_command_timeout", 0.15)
        pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
        try:
            backend = pool_backend(settings, pool)
            fire = datetime.now(UTC) + timedelta(hours=2)
            created = await backend.create_schedule(
                ScheduleCreateArgs(
                    actor="pool_timeout_actor",
                    name="target",
                    cron_expr="0 * * * *",
                    timezone="UTC",
                    next_fire_at=fire,
                )
            )

            reader = InMemoryMetricReader()
            meter = MeterProvider(metric_readers=[reader]).get_meter("taskq-pool-timeout-pg")
            monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
            monkeypatch.setattr(otel_mod, "_otel_enabled", True)

            async with pool.acquire():
                # create_schedule and converge_schedule also bound pool acquire.
                with pytest.raises(TimeoutError):
                    await backend.create_schedule(
                        ScheduleCreateArgs(
                            actor="pool_timeout_actor",
                            name="new-create",
                            cron_expr="0 * * * *",
                            timezone="UTC",
                            next_fire_at=fire,
                        )
                    )
                with pytest.raises(TimeoutError):
                    await backend.converge_schedule(
                        ScheduleCreateArgs(
                            actor="pool_timeout_actor",
                            name="target",
                            cron_expr="*/10 * * * *",
                            timezone="UTC",
                            next_fire_at=fire,
                        )
                    )

                # All three update_schedule checkout branches (timing lock, direct write, no-op read).
                for update_args in (
                    ScheduleUpdateArgs(cron_expr="*/15 * * * *"),
                    ScheduleUpdateArgs(enabled=False),
                    ScheduleUpdateArgs(),
                ):
                    with pytest.raises(TimeoutError):
                        await backend.update_schedule(created.id, update_args)

                with (
                    structlog.testing.capture_logs() as disable_logs,
                    pytest.raises(TimeoutError),
                ):
                    await backend.disable_schedules_for_actors(["pool_timeout_actor"])

                with (
                    structlog.testing.capture_logs() as recover_logs,
                    pytest.raises(TimeoutError),
                ):
                    await backend.recover_auto_disabled_schedules(["pool_timeout_actor"])
        finally:
            await pool.close()

        for expected_op, captured in (
            ("disable_schedules_for_actors", disable_logs),
            ("recover_auto_disabled_schedules", recover_logs),
        ):
            aborts = [e for e in captured if e.get("event") == "schedule-bulk-drain-aborted"]
            assert len(aborts) == 1
            assert aborts[0]["operation"] == expected_op
            assert aborts[0]["error_type"] == "TimeoutError"
            assert aborts[0]["timeout"] is True
            assert aborts[0]["committed_affected"] == 0
            assert aborts[0]["actor_count"] == 1
            assert aborts[0]["actors_sample"] == ["pool_timeout_actor"]

        assert counter_points(reader, "taskq.schedule.bulk_drain_timeouts") == [
            ({"operation": "disable_schedules_for_actors"}, 1),
            ({"operation": "recover_auto_disabled_schedules"}, 1),
        ]

    async def test_schedule_drain_timeout_is_decoupled_from_event_writer_timeout(
        self,
        clean_jobs_app: JobsApp,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Tuning ``event_writer_statement_timeout_ms`` does not alter the
        statement timeout applied to foreground schedule bulk drains; only
        ``schedule_drain_statement_timeout_ms`` controls it."""
        from taskq.backend import _schedules as schedules_mod

        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        seen_timeouts: list[int] = []

        async def _capture_drain(*args: Any, **kwargs: Any) -> int:
            seen_timeouts.append(int(kwargs["statement_timeout_ms"]))
            return 0

        monkeypatch.setattr(schedules_mod, "_drain_schedule_batch", _capture_drain)
        monkeypatch.setattr(clean_jobs_app.deps.settings, "event_writer_statement_timeout_ms", 123)
        monkeypatch.setattr(
            clean_jobs_app.deps.settings, "schedule_drain_statement_timeout_ms", 3456
        )

        await backend.disable_schedules_for_actors(["decoupled_actor"])
        await backend.recover_auto_disabled_schedules(["decoupled_actor"])

        assert seen_timeouts == [3456, 3456]

    async def test_taskq_propagates_non_default_schedule_drain_statement_timeout_ms(
        self,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """``TaskQ`` propagates non-default ``TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS``
        into its ``PostgresBackend`` and enforces that tighter ``SET LOCAL
        statement_timeout`` against PostgreSQL; widening past 8 000 ms scales
        the TaskQ-built client pool's ``command_timeout`` above it."""
        from taskq.backend._schedules import _update_timeout_bounds_ms
        from taskq.client._taskq import _client_pool_command_timeout_secs

        schema = module_pg_schema.schema_name
        widened = TaskQSettings.load_from_dict(
            {"TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS": "12000"}
        )
        assert _client_pool_command_timeout_secs(widened) == pytest.approx(15.0)
        default_settings = TaskQSettings.load_from_dict({})
        default_pool_timeout = _client_pool_command_timeout_secs(default_settings)
        assert default_pool_timeout == pytest.approx(10.0)
        update_lock_ms, update_stmt_ms = _update_timeout_bounds_ms(5.0)
        assert update_lock_ms == 5000
        assert update_stmt_ms == 7500
        assert update_stmt_ms / 1000.0 < default_pool_timeout

        monkeypatch.setenv("TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS", "250")
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
            assert tq._deps is not None
            assert tq._deps.settings.schedule_drain_statement_timeout_ms == 250.0
            handle = await tq.create_schedule(
                "prop_timeout_actor",
                "0 4 * * *",
                name="locked-row",
            )
            holder = await asyncpg.connect(module_pg_schema.pg_dsn)
            try:
                async with holder.transaction():
                    await holder.fetchrow(
                        f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: validated test-fixture schema; id is $-bound
                        handle.schedule_id,
                    )
                    started = time.monotonic()
                    with pytest.raises(asyncpg.QueryCanceledError):
                        await tq.disable_schedules_for_actors(["prop_timeout_actor"])
                    elapsed = time.monotonic() - started
                    assert elapsed < 2.0, (
                        f"expected ~250ms statement_timeout from TaskQ, waited {elapsed:.2f}s"
                    )
            finally:
                await holder.close()
