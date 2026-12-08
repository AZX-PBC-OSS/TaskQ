"""Behavioural tests for code-owned cron convergence, atomic schedule updates,
and bounded bulk disable/recovery.

Exercises both ``InMemoryBackend`` and real PostgreSQL (via ``PostgresBackend``,
``JobsClient``, ``TaskQ``, and worker bootstrap ``_register_cron_schedules``) to
pin semantic parity, concurrency safety, boundary validation, and orthogonality
between definition ownership (``definition_owner``) and lifecycle ownership
(``owner``).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncGenerator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar
from uuid import UUID
from zoneinfo import ZoneInfo

import asyncpg
import pytest
import structlog.testing
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs._otel as otel_mod
from taskq import (
    CronScheduleSpec,
    ScheduleConvergenceResult,
    TaskQ,
    cron,
    register_cron,
)
from taskq import scheduler as scheduler_mod
from taskq._ids import new_uuid
from taskq.backend._protocol import (
    Backend,
    ScheduleCreateArgs,
    ScheduleRecord,
    ScheduleUpdateArgs,
    validate_timezone,
)
from taskq.backend._schedules import _drain_schedule_batch
from taskq.backend.postgres import PostgresBackend
from taskq.client import JobsClient
from taskq.cron import compute_next_fire_after
from taskq.obs import (
    disabled_schedules_count,
    failure_disabled_schedules_count,
    record_schedule_bulk_drain_timeout,
)
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker._bootstrap import _register_cron_schedules
from taskq.worker._cron_recovery import revert_stale_auto_disables
from taskq.worker.cron_loop import cron_due_sql, tick_cron
from taskq.worker.deps import WorkerDeps

from ._ns_patch import patch_ns
from .test_rt_cron_harness import (
    cron_settings,
    make_backend,
    pool_backend,
    server_hour_floor,
)
from .test_worker_bootstrap import _settings_for

_START = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


async def _wait_for_lock_waiter(
    conn: asyncpg.Connection,
    *,
    query_fragment: str,
    timeout_s: float = 5.0,
) -> None:
    """Wait until another session executing *query_fragment* is blocked on a lock."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        # pg_stat_activity caches its snapshot per transaction unless cleared.
        await conn.execute("SELECT pg_stat_clear_snapshot()")
        waiting = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND wait_event_type = 'Lock'
                  AND state = 'active'
                  AND query LIKE $1
            )
            """,
            f"%{query_fragment}%",
        )
        if waiting:
            return
        await asyncio.sleep(0.01)
    raise TimeoutError(f"timed out waiting for lock waiter matching {query_fragment!r}")


async def _cleanup_tasks(tasks: Sequence[asyncio.Task[Any]]) -> None:
    """Cancel and await spawned tasks so none are orphaned when a barrier raises."""
    for task in tasks:
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task


def _worker_deps_for(settings: WorkerSettings, pool: asyncpg.Pool) -> WorkerDeps:
    """Build the minimal ``WorkerDeps`` graph shared by cron bootstrap/recovery tests."""
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )


async def _fetch_schedule(
    backend: Backend,
    actor: str,
    name: str = "",
) -> ScheduleRecord:
    rows = [r for r in await backend.list_schedules(actor=actor) if r.name == name]
    assert len(rows) == 1, f"expected 1 schedule for ({actor!r}, {name!r}), got {len(rows)}"
    return rows[0]


def _counter_points(
    reader: InMemoryMetricReader,
    metric_name: str,
) -> list[tuple[dict[str, object], int]]:
    data = reader.get_metrics_data()
    if data is None:
        return []
    return [
        (dict(p.attributes or {}), int(p.value))
        for rm in data.resource_metrics
        for sm in rm.scope_metrics
        for m in sm.metrics
        if m.name == metric_name
        for p in m.data.data_points
        if isinstance(p, NumberDataPoint)
    ]


# ── Unit: Spec, decorator & boundary validation ────────────────────────────


class TestDefinitionOwnershipSpec:
    """Orthogonal definition_owner validation and defaults on CronScheduleSpec and cron()."""

    def test_defaults_preserve_operator_definition_ownership(self) -> None:
        spec = CronScheduleSpec(actor="daily_job", cron_expr="0 3 * * *")
        assert spec.owner == "code"
        assert spec.definition_owner == "operator"

    def test_cron_decorator_accepts_definition_owner_and_rejects_owner_kwarg(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler_mod, "_CRON_REGISTRY", [])
        spec_default = cron("0 3 * * *", "actor_default")
        spec_code = cron("0 4 * * *", "actor_code", definition_owner="code")

        assert spec_default.definition_owner == "operator"
        assert spec_default.owner == "code"
        assert spec_code.definition_owner == "code"
        assert spec_code.owner == "code"

        with pytest.raises(TypeError, match="owner"):
            cron("0 3 * * *", "actor_bad", owner="operator")  # type: ignore[call-arg]  # Why: verifying owner= is deliberately not accepted on cron()

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"owner": "invalid"}, "Invalid owner"),
            ({"definition_owner": "invalid"}, "Invalid definition_owner"),
        ],
        ids=["invalid_owner", "invalid_definition_owner"],
    )
    def test_spec_rejects_invalid_ownership_values(
        self, kwargs: dict[str, Any], match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            CronScheduleSpec(actor="a", cron_expr="0 3 * * *", **kwargs)

    @pytest.mark.parametrize(
        "bad_tz",
        ["", "Mars/Olympus_Mons", "UTC\x00"],
        ids=["empty", "unknown_iana", "nul_byte"],
    )
    def test_validate_timezone_and_cron_reject_invalid_zones_as_value_error(
        self, bad_tz: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler_mod, "_CRON_REGISTRY", [])
        with pytest.raises(ValueError):
            validate_timezone(bad_tz)

        with pytest.raises(ValueError):
            compute_next_fire_after("0 3 * * *", bad_tz, _START)

        with pytest.raises(ValueError):
            cron("0 3 * * *", "bad_tz_actor", timezone=bad_tz)
        assert scheduler_mod._CRON_REGISTRY == []

        with pytest.raises(ValueError):
            register_cron(
                CronScheduleSpec(actor="bad_tz_reg", cron_expr="0 3 * * *", timezone=bad_tz)
            )
        assert scheduler_mod._CRON_REGISTRY == []

    def test_register_cron_rejects_invalid_dst_strategy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(scheduler_mod, "_CRON_REGISTRY", [])
        spec = CronScheduleSpec(
            actor="bad_dst_actor",
            cron_expr="0 3 * * *",
            dst_strategy="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid dst_strategy for boundary check
        )
        with pytest.raises(ValueError, match="Invalid dst_strategy"):
            register_cron(spec)
        assert scheduler_mod._CRON_REGISTRY == []

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"cron_expr": "0\x00 * * * *"}, "cron_expr contains a NUL"),
            ({"timezone": "UTC\x00"}, "timezone contains a NUL"),
            ({"timezone": ""}, "Invalid timezone"),
            ({"timezone": "No/Such_Zone"}, "Invalid timezone"),
            ({"cron_expr": "not-valid"}, "Invalid cron expression"),
            ({"dst_strategy": "bogus"}, "Invalid dst_strategy"),
        ],
        ids=[
            "nul_cron_expr",
            "nul_timezone",
            "empty_timezone",
            "unknown_timezone",
            "invalid_cron_expr",
            "invalid_dst_strategy",
        ],
    )
    def test_schedule_update_args_validates_at_boundary(
        self, kwargs: dict[str, Any], match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            ScheduleUpdateArgs(**kwargs)


class TestClientBoundaryValidationNoDbWork:
    """Invalid schedule inputs fail before any backend or pool call."""

    async def test_create_converge_update_reject_invalid_inputs_before_backend(self) -> None:
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        client = JobsClient(backend, clock=clock)

        async def fail_call(*_args: object, **_kwargs: object) -> object:
            raise AssertionError("backend must not be called on invalid input")

        object.__setattr__(backend, "create_schedule", fail_call)
        object.__setattr__(backend, "converge_schedule", fail_call)
        object.__setattr__(backend, "update_schedule", fail_call)

        for method in (client.create_schedule, client.converge_schedule):
            with pytest.raises(ValueError, match="Invalid timezone"):
                await method("actor_a", "0 * * * *", timezone="Mars/Base")
            with pytest.raises(ValueError, match="timezone contains a NUL"):
                await method("actor_a", "0 * * * *", timezone="UTC\x00")
            with pytest.raises(ValueError, match="Invalid dst_strategy"):
                await method(
                    "actor_a",
                    "0 * * * *",
                    dst_strategy="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
                )
            with pytest.raises(ValueError, match="Invalid owner"):
                await method(
                    "actor_a",
                    "0 * * * *",
                    owner="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
                )
            with pytest.raises(ValueError, match="actor contains a NUL"):
                await method("bad\x00actor", "0 * * * *")

        with pytest.raises(ValueError, match="Invalid timezone"):
            await client.update_schedule(new_uuid(), timezone="Mars/Base")
        with pytest.raises(ValueError, match="Invalid dst_strategy"):
            await client.update_schedule(
                new_uuid(),
                dst_strategy="bogus",  # type: ignore[arg-type]  # Why: deliberately invalid
            )

    @pytest.mark.parametrize(
        "bad_collection",
        ["actor_name", b"actor_name", bytearray(b"actor_name")],
        ids=["str", "bytes", "bytearray"],
    )
    async def test_bulk_ops_reject_bare_str_and_bytes(self, bad_collection: Any) -> None:
        backend = InMemoryBackend(clock=FakeClock(_START))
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
        backend = InMemoryBackend(clock=FakeClock(_START))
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
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend, clock=FakeClock(_START))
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

    async def test_pool_backed_create_and_converge_validate_before_pool_acquire_or_clock_read(
        self,
    ) -> None:
        """On a pool-backed client, invalid create_schedule / converge_schedule
        inputs must fail BEFORE pool.acquire() or SELECT clock_timestamp()."""

        class _FailOnAcquirePool:
            def __init__(self) -> None:
                self.acquire_calls = 0

            def acquire(self) -> object:
                self.acquire_calls += 1
                raise AssertionError(
                    "pool.acquire() must not be called before schedule input validation"
                )

        class _PoolBackedBackend:
            supports_transactional_simulation: ClassVar[bool] = False

            def __init__(self) -> None:
                self.worker_pool = _FailOnAcquirePool()

            async def create_schedule(self, args: ScheduleCreateArgs) -> ScheduleRecord:
                raise AssertionError("create_schedule must not be reached on invalid input")

            async def converge_schedule(
                self, args: ScheduleCreateArgs
            ) -> ScheduleConvergenceResult:
                raise AssertionError("converge_schedule must not be reached on invalid input")

        backend = _PoolBackedBackend()
        client = JobsClient(backend)  # type: ignore[arg-type]  # Why: narrow pool-backed test double exercising only the pre-clock validation boundary

        invalid_calls: list[tuple[tuple[str, str], dict[str, Any], str]] = [
            (("actor_a", "not-a-cron"), {}, "Invalid cron expression"),
            (("actor_a", "0\x00 * * * *"), {}, "Invalid cron expression"),
            (("actor_a", "0 * * * *"), {"timezone": "Mars/Base"}, "Invalid timezone"),
            (("actor_a", "0 * * * *"), {"timezone": "UTC\x00"}, "timezone contains a NUL"),
            (("actor_a", "0 * * * *"), {"dst_strategy": "bogus"}, "Invalid dst_strategy"),
            (("actor_a", "0 * * * *"), {"owner": "bogus"}, "Invalid owner"),
            (
                ("actor_a", "0 * * * *"),
                {"payload_factory": "pkg.fn", "static_payload": {"k": 1}},
                "mutually exclusive",
            ),
            (("bad\x00actor", "0 * * * *"), {}, "actor contains a NUL"),
            (("actor_a", "0 * * * *"), {"name": "bad\x00name"}, "name contains a NUL"),
            (
                ("actor_a", "0 * * * *"),
                {"payload_factory": "pkg.\x00fn"},
                "payload_factory contains a NUL",
            ),
            (
                ("actor_a", "0 * * * *"),
                {"identity_key": "id\x00key"},
                "identity_key contains a NUL",
            ),
        ]

        for method in (client.create_schedule, client.converge_schedule):
            for (actor, expr), kwargs, match in invalid_calls:
                with pytest.raises(ValueError, match=match):
                    await method(actor, expr, **kwargs)

        assert backend.worker_pool.acquire_calls == 0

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

        bulk_points = _counter_points(reader, "taskq.schedule.bulk_drain_timeouts")
        assert bulk_points == [
            ({"operation": "disable_schedules_for_actors"}, 1),
            ({"operation": "recover_auto_disabled_schedules"}, 1),
        ]
        assert _counter_points(reader, "taskq.maintenance_leader.sweep_timeouts") == []


# ── Differential Parity: InMemoryBackend vs PostgresBackend ────────────────


@pytest.fixture(
    params=[
        "in_memory",
        pytest.param("postgres", marks=pytest.mark.integration),
    ]
)
def parity_backend(
    request: pytest.FixtureRequest,
) -> Backend:
    """Schedule parity fixture pairing fast ``InMemoryBackend`` with ``clean_jobs_app``.

    Deliberately distinct from ``taskq.testing.fixtures.backend_pair``:
    - Marks ONLY the ``postgres`` param with ``pytest.mark.integration`` so the
      ``in_memory`` leg always runs in the fast unit tier (``-m "not integration"``)
      without marking the whole test as integration or emitting skips.
    - Reuses the module-scoped truncated ``clean_jobs_app`` schema on PostgreSQL
      instead of provisioning a fresh migrated schema per test.
    """
    if request.param == "in_memory":
        return InMemoryBackend(clock=FakeClock(_START))
    clean_jobs_app: JobsApp = request.getfixturevalue("clean_jobs_app")
    return clean_jobs_app.backend


def _now_for_backend(backend: Backend) -> datetime:
    if isinstance(backend, InMemoryBackend):
        return backend._clock.now()
    return datetime.now(UTC)


async def _authoritative_now(backend: Backend) -> datetime:
    if isinstance(backend, InMemoryBackend):
        return backend._clock.now()
    assert isinstance(backend, PostgresBackend)
    async with backend._worker_pool.acquire() as conn:
        now = await conn.fetchval("SELECT clock_timestamp()")
    assert isinstance(now, datetime)
    return now


async def _seed_last_fired_at(backend: Backend, schedule_id: UUID, ts: datetime) -> None:
    if isinstance(backend, InMemoryBackend):
        backend._schedules[schedule_id] = backend._schedules[schedule_id].model_copy(
            update={"last_fired_at": ts}
        )
        return
    assert isinstance(backend, PostgresBackend)
    async with backend._worker_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{backend._schema_name}".cron_schedules SET last_fired_at = $2 WHERE id = $1',  # noqa: S608  # Why: schema is a validated test-fixture identifier; values are $-bound.
            schedule_id,
            ts,
        )


class TestScheduleUpdateParity:
    """Atomic update_schedule semantics across InMemoryBackend and PostgresBackend."""

    async def test_timezone_dst_cron_and_idempotent_updates(self, parity_backend: Backend) -> None:
        client = JobsClient(
            parity_backend,
            clock=parity_backend._clock if isinstance(parity_backend, InMemoryBackend) else None,
        )
        handle = await client.create_schedule(
            "upd_actor",
            "0 9 * * *",
            timezone="UTC",
            dst_strategy="allof",
        )

        # Same-value idempotent update preserves exact stored next_fire_at.
        custom_fire = _now_for_backend(parity_backend) + timedelta(days=3, minutes=17)
        seeded = await parity_backend.update_schedule(
            handle.schedule_id,
            ScheduleUpdateArgs(next_fire_at=custom_fire),
        )
        assert seeded.next_fire_at == custom_fire

        same_val = await client.update_schedule(
            handle.schedule_id,
            cron_expr="0 9 * * *",
            timezone="UTC",
            dst_strategy="allof",
        )
        assert same_val.next_fire_at == custom_fire

        # Timezone-only update recomputes next_fire_at in the new timezone while
        # preserving cron_expr and non-default dst_strategy.
        tz_updated = await client.update_schedule(
            handle.schedule_id,
            timezone="America/New_York",
        )
        assert tz_updated.timezone == "America/New_York"
        assert tz_updated.cron_expr == "0 9 * * *"
        assert tz_updated.dst_strategy == "allof"
        assert tz_updated.next_fire_at != custom_fire
        assert tz_updated.next_fire_at.astimezone(ZoneInfo("America/New_York")).hour == 9

        # Cron-only update preserves stored non-UTC timezone and non-default dst_strategy.
        cron_updated = await client.update_schedule(
            handle.schedule_id,
            cron_expr="30 14 * * *",
        )
        assert cron_updated.cron_expr == "30 14 * * *"
        assert cron_updated.timezone == "America/New_York"
        assert cron_updated.dst_strategy == "allof"
        ny_fire = cron_updated.next_fire_at.astimezone(ZoneInfo("America/New_York"))
        assert (ny_fire.hour, ny_fire.minute) == (14, 30)

        # DST-only update changes dst_strategy and recomputes next_fire_at from
        # the backend's authoritative clock (seed a deliberately stale next_fire_at
        # first so removing dst_strategy from the recompute trigger fails this test
        # on both InMemory and PostgreSQL).
        stale_dst_fire = _now_for_backend(parity_backend) + timedelta(days=10, minutes=19)
        seeded_stale = await parity_backend.update_schedule(
            handle.schedule_id,
            ScheduleUpdateArgs(next_fire_at=stale_dst_fire),
        )
        assert seeded_stale.next_fire_at == stale_dst_fire

        before_dst = await _authoritative_now(parity_backend)
        dst_updated = await client.update_schedule(
            handle.schedule_id,
            dst_strategy="firstof",
        )
        after_dst = await _authoritative_now(parity_backend)
        expected_lo = compute_next_fire_after(
            "30 14 * * *", "America/New_York", before_dst, dst_strategy="firstof"
        )[0]
        expected_hi = compute_next_fire_after(
            "30 14 * * *", "America/New_York", after_dst, dst_strategy="firstof"
        )[0]
        assert dst_updated.dst_strategy == "firstof"
        assert dst_updated.timezone == "America/New_York"
        assert dst_updated.cron_expr == "30 14 * * *"
        assert dst_updated.next_fire_at != stale_dst_fire
        assert expected_lo <= dst_updated.next_fire_at <= expected_hi

        # Combined update applies all three atomically.
        combined = await client.update_schedule(
            handle.schedule_id,
            cron_expr="15 6 * * *",
            timezone="Asia/Tokyo",
            dst_strategy="skip",
        )
        assert combined.cron_expr == "15 6 * * *"
        assert combined.timezone == "Asia/Tokyo"
        assert combined.dst_strategy == "skip"
        tokyo_fire = combined.next_fire_at.astimezone(ZoneInfo("Asia/Tokyo"))
        assert (tokyo_fire.hour, tokyo_fire.minute) == (6, 15)

        # Explicit ScheduleUpdateArgs.next_fire_at override still works for direct callers.
        explicit_fire = _now_for_backend(parity_backend) + timedelta(days=7)
        overridden = await parity_backend.update_schedule(
            handle.schedule_id,
            ScheduleUpdateArgs(
                cron_expr="0 1 * * *",
                timezone="Europe/London",
                dst_strategy="allof",
                next_fire_at=explicit_fire,
            ),
        )
        assert overridden.cron_expr == "0 1 * * *"
        assert overridden.timezone == "Europe/London"
        assert overridden.dst_strategy == "allof"
        assert overridden.next_fire_at == explicit_fire

        # Unlandable expression leaves every column unchanged.
        with pytest.raises(ValueError, match="never matches any calendar date"):
            await client.update_schedule(handle.schedule_id, cron_expr="0 0 30 2 *")
        after_err = await _fetch_schedule(parity_backend, "upd_actor")
        assert after_err == overridden

        # Missing ID raises KeyError.
        with pytest.raises(KeyError):
            await client.update_schedule(new_uuid(), timezone="UTC")

    async def test_re_enable_with_explicit_failure_fields_lets_explicit_values_win(
        self, parity_backend: Backend
    ) -> None:
        """Combining ``enabled=True`` with explicit ``consecutive_failures`` and/or
        ``last_fire_error`` applies the explicit values without duplicate SQL
        column assignments on PostgreSQL and matches ``InMemoryBackend``."""
        created = await parity_backend.create_schedule(
            ScheduleCreateArgs(
                actor="reenable_explicit_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                next_fire_at=_now_for_backend(parity_backend) + timedelta(hours=2),
                metadata={},
            )
        )
        await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=False, consecutive_failures=4, last_fire_error="boom"),
        )

        # Both explicit fields supplied together with enabled=True.
        both = await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=True, consecutive_failures=7, last_fire_error="still boom"),
        )
        assert both.enabled is True
        assert both.disabled_by is None
        assert both.consecutive_failures == 7
        assert both.last_fire_error == "still boom"

        # Only consecutive_failures supplied -> last_fire_error resets to None.
        cf_only = await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=True, consecutive_failures=2),
        )
        assert cf_only.enabled is True
        assert cf_only.disabled_by is None
        assert cf_only.consecutive_failures == 2
        assert cf_only.last_fire_error is None

        # Only last_fire_error supplied -> consecutive_failures resets to 0.
        err_only = await parity_backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(enabled=True, last_fire_error="retained note"),
        )
        assert err_only.enabled is True
        assert err_only.disabled_by is None
        assert err_only.consecutive_failures == 0
        assert err_only.last_fire_error == "retained note"


async def test_in_memory_dst_only_update_recomputes_across_overlap_seed() -> None:
    """Changing only dst_strategy recomputes next_fire_at under the new DST rule."""
    # 2025-11-02 01:30 America/New_York is repeated: fold-0 is 05:30Z, fold-1 is 06:30Z.
    # Seeding at 05:45Z (fold-0 inside the repeated hour, after 01:30 fold-0):
    #   - 'skip' advances past the repeated hour -> next day 01:30 EST (2025-11-03 06:30Z).
    #   - 'allof' owes the fold-1 replay -> same day 01:30 EST (2025-11-02 06:30Z).
    overlap_seed = datetime(2025, 11, 2, 5, 45, 0, tzinfo=UTC)
    clock = FakeClock(overlap_seed)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend, clock=clock)

    handle = await client.create_schedule(
        "dst_actor",
        "30 1 * * *",
        timezone="America/New_York",
        dst_strategy="skip",
    )
    assert handle.next_fire_at.astimezone(UTC) == datetime(2025, 11, 3, 6, 30, 0, tzinfo=UTC)

    updated = await client.update_schedule(handle.schedule_id, dst_strategy="allof")
    assert updated.dst_strategy == "allof"
    assert updated.next_fire_at.astimezone(UTC) == datetime(2025, 11, 2, 6, 30, 0, tzinfo=UTC)


class TestConvergenceParity:
    """converge_schedule semantics across InMemoryBackend and PostgresBackend."""

    async def test_converge_definition_only_and_metadata_scoping(
        self, parity_backend: Backend
    ) -> None:
        base_fire = _now_for_backend(parity_backend) + timedelta(hours=2)
        later_fire = base_fire + timedelta(hours=5)

        # Fresh insert with operator-disabled provenance and extra metadata key.
        first = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                dst_strategy="skip",
                next_fire_at=base_fire,
                enabled=False,
                owner="operator",
                metadata={"static_payload": {"v": 1}, "unrelated": {"keep": True}},
            )
        )
        assert isinstance(first, ScheduleConvergenceResult)
        assert first.created is True
        assert first.schedule.enabled is False
        assert first.schedule.disabled_by == "operator"
        assert first.schedule.next_fire_at == base_fire
        assert first.schedule.metadata == {"static_payload": {"v": 1}, "unrelated": {"keep": True}}

        # Seed failure counters and last_fired_at to verify convergence never clears them.
        seeded_last_fired_at = _now_for_backend(parity_backend) - timedelta(hours=1)
        await parity_backend.update_schedule(
            first.schedule.id,
            ScheduleUpdateArgs(consecutive_failures=4, last_fire_error="transient boom"),
        )
        await _seed_last_fired_at(parity_backend, first.schedule.id, seeded_last_fired_at)

        # Unchanged timing + updated static_payload + extra key in caller metadata:
        # preserves exact next_fire_at, last_fired_at, unrelated stored key, enabled,
        # disabled_by, and failure counters, and ignores extra keys from caller metadata.
        second = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                dst_strategy="skip",
                next_fire_at=later_fire,
                enabled=True,
                owner="code",
                identity_key="tenant-1",
                metadata={"static_payload": {"v": 2}, "ignored_extra": "nope"},
            )
        )
        assert second.created is False
        assert second.schedule.id == first.schedule.id
        assert second.schedule.next_fire_at == base_fire
        assert second.schedule.last_fired_at == seeded_last_fired_at
        assert second.schedule.identity_key == "tenant-1"
        assert second.schedule.metadata == {
            "static_payload": {"v": 2},
            "unrelated": {"keep": True},
        }
        assert second.schedule.enabled is False
        assert second.schedule.disabled_by == "operator"
        assert second.schedule.consecutive_failures == 4
        assert second.schedule.last_fire_error == "transient boom"

        # Switching static_payload -> payload_factory strips only 'static_payload',
        # preserves unrelated metadata, last_fired_at, and exact next_fire_at.
        third = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 3 * * *",
                timezone="UTC",
                dst_strategy="skip",
                payload_factory="pkg.mod.make_payload",
                next_fire_at=later_fire,
                enabled=True,
                owner="code",
                identity_key="tenant-1",
                metadata={},
            )
        )
        assert third.created is False
        assert third.schedule.id == first.schedule.id
        assert third.schedule.payload_factory == "pkg.mod.make_payload"
        assert third.schedule.metadata == {"unrelated": {"keep": True}}
        assert third.schedule.next_fire_at == base_fire
        assert third.schedule.last_fired_at == seeded_last_fired_at

        # Changing cron_expr, timezone, or dst_strategy updates next_fire_at while
        # preserving last_fired_at and lifecycle state.
        fourth = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_actor",
                name="main",
                cron_expr="0 6 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                payload_factory="pkg.mod.make_payload",
                next_fire_at=later_fire,
                enabled=True,
                owner="code",
                metadata={},
            )
        )
        assert fourth.created is False
        assert fourth.schedule.id == first.schedule.id
        assert fourth.schedule.cron_expr == "0 6 * * *"
        assert fourth.schedule.timezone == "America/New_York"
        assert fourth.schedule.dst_strategy == "allof"
        assert fourth.schedule.next_fire_at == later_fire
        assert fourth.schedule.last_fired_at == seeded_last_fired_at
        assert fourth.schedule.enabled is False
        assert fourth.schedule.disabled_by == "operator"
        assert fourth.schedule.consecutive_failures == 4

    async def test_converge_dst_only_change_updates_strategy_and_recomputes_next_fire_at(
        self, parity_backend: Backend
    ) -> None:
        """Changing only ``dst_strategy`` in ``converge_schedule`` (with
        identical ``cron_expr``, ``timezone``, and ``static_payload``) updates
        ``dst_strategy`` and applies the recomputed ``next_fire_at`` on both
        InMemory and PostgreSQL."""
        base_fire = _now_for_backend(parity_backend) + timedelta(hours=2)
        recomputed_fire = base_fire + timedelta(hours=6)
        third_fire = base_fire + timedelta(hours=12)

        first = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_dst_only_actor",
                name="dst-only",
                cron_expr="0 3 * * *",
                timezone="America/New_York",
                dst_strategy="skip",
                next_fire_at=base_fire,
                metadata={"static_payload": {"v": 1}},
            )
        )
        assert first.created is True
        assert first.schedule.dst_strategy == "skip"
        assert first.schedule.next_fire_at == base_fire

        second = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_dst_only_actor",
                name="dst-only",
                cron_expr="0 3 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                next_fire_at=recomputed_fire,
                metadata={"static_payload": {"v": 1}},
            )
        )
        assert second.created is False
        assert second.schedule.id == first.schedule.id
        assert second.schedule.cron_expr == "0 3 * * *"
        assert second.schedule.timezone == "America/New_York"
        assert second.schedule.dst_strategy == "allof"
        assert second.schedule.metadata == {"static_payload": {"v": 1}}
        assert second.schedule.next_fire_at == recomputed_fire

        # Subsequent converge with unchanged dst_strategy keeps recomputed_fire.
        third = await parity_backend.converge_schedule(
            ScheduleCreateArgs(
                actor="conv_dst_only_actor",
                name="dst-only",
                cron_expr="0 3 * * *",
                timezone="America/New_York",
                dst_strategy="allof",
                next_fire_at=third_fire,
                metadata={"static_payload": {"v": 1}},
            )
        )
        assert third.created is False
        assert third.schedule.next_fire_at == recomputed_fire


class TestBulkDisableAndRecoverParity:
    """disable_schedules_for_actors & recover_auto_disabled_schedules parity."""

    async def test_bulk_disable_and_recover_lifecycle(self, parity_backend: Backend) -> None:
        base_fire = _now_for_backend(parity_backend) + timedelta(hours=3)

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

        r_p1 = await _fetch_schedule(parity_backend, "lane_a", "p1")
        r_p2 = await _fetch_schedule(parity_backend, "lane_a", "p2")
        r_op = await _fetch_schedule(parity_backend, "lane_a", "p_op")
        r_null = await _fetch_schedule(parity_backend, "lane_a", "p_null")
        r_other = await _fetch_schedule(parity_backend, "lane_b", "other")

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
        r_p1_after = await _fetch_schedule(parity_backend, "lane_a", "p1")
        r_p2_after = await _fetch_schedule(parity_backend, "lane_a", "p2")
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

        r_p2_final = await _fetch_schedule(parity_backend, "lane_a", "p2")
        r_op_final = await _fetch_schedule(parity_backend, "lane_a", "p_op")
        r_null_final = await _fetch_schedule(parity_backend, "lane_a", "p_null")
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
        base_fire = _now_for_backend(parity_backend) + timedelta(hours=3)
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

        disabled_row = await _fetch_schedule(parity_backend, "streak_lane", "mid-streak")
        assert disabled_row.enabled is False
        assert disabled_row.disabled_by == "auto"
        assert disabled_row.consecutive_failures == 0
        assert disabled_row.last_fire_error is None

        # Already-disabled row was not touched by the bulk disable.
        paused_row = await _fetch_schedule(parity_backend, "streak_lane", "already-paused")
        assert paused_row.enabled is False
        assert paused_row.disabled_by == "operator"
        assert paused_row.consecutive_failures == 1
        assert paused_row.last_fire_error == "prior error before operator pause"


# ── Real PostgreSQL: Concurrency, Multi-Batch, Locking & TaskQ Wiring ──────


@pytest.mark.integration
class TestPostgresConcurrencyAndWiring:
    """Real-PG concurrency, multi-batch drain, cursor safety, TaskQ and bootstrap tests."""

    async def test_concurrent_update_schedule_eliminates_toctou(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Concurrent timezone update and cron update serialize on FOR UPDATE so
        the second recomputation observes the first committed definition."""
        backend = clean_jobs_app.backend
        schema = module_pg_schema.schema_name
        client = JobsClient(backend)

        handle = await client.create_schedule("toctou_actor", "0 3 * * *", timezone="UTC")

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        spawned: list[asyncio.Task[Any]] = []
        try:
            async with holder.transaction():
                await holder.execute(
                    f'UPDATE "{schema}".cron_schedules SET timezone = $2 WHERE id = $1',  # noqa: S608  # Why: test-fixture schema identifier; values are $-bound
                    handle.schedule_id,
                    "America/New_York",
                )
                # Launch cron-only update while holder holds the row lock with
                # uncommitted timezone='America/New_York'.
                update_task = asyncio.create_task(
                    client.update_schedule(handle.schedule_id, cron_expr="0 9 * * *")
                )
                spawned.append(update_task)
                try:
                    await _wait_for_lock_waiter(
                        holder,
                        query_fragment="cron_schedules",
                    )
                except BaseException:
                    update_task.cancel()
                    raise
            # Holder committed timezone='America/New_York'; update_task must now
            # compute 09:00 in America/New_York (not stale UTC).
            updated = await update_task
        finally:
            await _cleanup_tasks(spawned)
            await holder.close()

        assert updated.timezone == "America/New_York"
        assert updated.cron_expr == "0 9 * * *"
        assert updated.next_fire_at.astimezone(ZoneInfo("America/New_York")).hour == 9
        assert updated.next_fire_at.astimezone(UTC).hour in (13, 14)

    async def test_concurrent_converge_schedule_preserves_single_row_and_stable_id(
        self,
        clean_jobs_app: JobsApp,
    ) -> None:
        backend = clean_jobs_app.backend
        fire = datetime.now(UTC) + timedelta(hours=1)
        args = ScheduleCreateArgs(
            actor="race_conv_actor",
            name="shared",
            cron_expr="*/10 * * * *",
            timezone="UTC",
            next_fire_at=fire,
            metadata={"static_payload": {"k": "v"}},
        )

        results = await asyncio.gather(*(backend.converge_schedule(args) for _ in range(8)))
        ids = {r.schedule.id for r in results}
        created_count = sum(1 for r in results if r.created)

        assert len(ids) == 1
        assert created_count == 1
        assert len(await backend.list_schedules(actor="race_conv_actor")) == 1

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
        assert _counter_points(reader, "taskq.schedule.bulk_drain_timeouts") == [
            ({"operation": "disable_schedules_for_actors"}, 1),
        ]
        assert _counter_points(reader, "taskq.maintenance_leader.sweep_timeouts") == []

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
                    await _wait_for_lock_waiter(holder, query_fragment="disabled_by = 'auto'")
                    drain_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await drain_task
        finally:
            await _cleanup_tasks(spawned)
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
        assert _counter_points(reader, "taskq.schedule.bulk_drain_timeouts") == []
        assert _counter_points(reader, "taskq.maintenance_leader.sweep_timeouts") == []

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
                    await _wait_for_lock_waiter(holder, query_fragment="disabled_by = 'auto'")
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
                    await _wait_for_lock_waiter(holder, query_fragment="disabled_by = NULL")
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
            await _cleanup_tasks(spawned)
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
                    await _wait_for_lock_waiter(holder, query_fragment="disabled_by = 'auto'")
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
                    await _wait_for_lock_waiter(holder, query_fragment="disabled_by = NULL")
                except BaseException:
                    recover_task.cancel()
                    raise
            assert await recover_task == 1
            c_rows = {r.id: r for r in await backend.list_schedules(actor="op_race_recover")}
            assert (c_rows[c_low].enabled, c_rows[c_low].disabled_by) == (False, "operator")
            assert (c_rows[c_high].enabled, c_rows[c_high].disabled_by) == (True, None)
        finally:
            await _cleanup_tasks(spawned)
            await holder.close()

    async def test_taskq_public_surface_and_dynamic_lane_round_trip(
        self,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """TaskQ forwards create_schedule(owner=...), converge_schedule,
        update_schedule(timezone=..., dst_strategy=...), disable_schedules_for_actors,
        and recover_auto_disabled_schedules cleanly end-to-end."""
        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
            # TaskQ.create_schedule owner= parity: default "operator" vs explicit "code".
            op_handle = await tq.create_schedule(
                "taskq_owner_actor",
                "0 3 * * *",
                name="op_disabled",
                enabled=False,
            )
            code_handle = await tq.create_schedule(
                "taskq_owner_actor",
                "0 3 * * *",
                name="code_disabled",
                enabled=False,
                owner="code",
            )
            owner_rows = {r.id: r for r in await tq.list_schedules(actor="taskq_owner_actor")}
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
            )
            assert updated_p1.timezone == "Europe/London"
            assert updated_p1.dst_strategy == "firstof"

            # Re-converge prop-1 definition cleanly.
            conv_p1 = await tq.converge_schedule(
                "dynamic_lane_actor",
                "*/15 * * * *",
                name="prop-1",
                timezone="Europe/London",
                dst_strategy="firstof",
                static_payload={"prop": 1, "rev": 2},
            )
            assert conv_p1.created is False
            assert conv_p1.schedule.id == p1.schedule.id
            assert conv_p1.schedule.cron_expr == "*/15 * * * *"
            assert conv_p1.schedule.metadata == {"static_payload": {"prop": 1, "rev": 2}}

            # Turn off the dynamic lane with an explicit batch_size through TaskQ.
            assert await tq.disable_schedules_for_actors(["dynamic_lane_actor"], batch_size=1) == 2

            # Unrelated worker boot/takeover recovery must leave undeclared dynamic rows disabled.
            settings = _settings_for(module_pg_schema.pg_dsn, module_pg_schema.schema_name)
            pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=2)
            try:
                deps = _worker_deps_for(settings, pool)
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

    def _bootstrap_context(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> tuple[WorkerSettings, PostgresBackend, WorkerDeps]:
        settings = _settings_for(module_pg_schema.pg_dsn, module_pg_schema.schema_name)
        pool = clean_jobs_app.deps.worker_pool
        return settings, pool_backend(settings, pool), _worker_deps_for(settings, pool)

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

        row_cc = await _fetch_schedule(backend, "boot_cc", "s1")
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
        row_after_op = await _fetch_schedule(backend, "boot_cc", "s1")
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

        row = await _fetch_schedule(backend, actor)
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

        row = await _fetch_schedule(backend, "boot_stays_enabled", "main")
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
        deps = _worker_deps_for(settings, pool)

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
            created = await _fetch_schedule(backend, actor, "primary")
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

            after_flip = await _fetch_schedule(backend, actor, "primary")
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
        deps = _worker_deps_for(settings, pool)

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
        paused_before_boot = await _fetch_schedule(backend, "lane_live_actor", "primary")
        assert (paused_before_boot.enabled, paused_before_boot.disabled_by) == (False, "auto")

        with structlog.testing.capture_logs() as boot_logs:
            await _register_cron_schedules(backend, deps, settings, [live_spec])
        assert any(
            e["event"] == "cron-schedule-auto-disable-reverted"
            and e.get("actor") == "lane_live_actor"
            for e in boot_logs
        )
        after_boot = await _fetch_schedule(backend, "lane_live_actor", "primary")
        assert (after_boot.enabled, after_boot.disabled_by) == (True, None)
        assert await backend.recover_auto_disabled_schedules(["lane_live_actor"]) == 0

        # Arm 1b — Same-actor leader takeover also recovers bulk-disabled live code-owned lane.
        assert await backend.disable_schedules_for_actors(["lane_live_actor"]) == 1
        paused_before_takeover = await _fetch_schedule(backend, "lane_live_actor", "primary")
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
        after_takeover = await _fetch_schedule(backend, "lane_live_actor", "primary")
        assert (after_takeover.enabled, after_takeover.disabled_by) == (True, None)

        # Arm 2a — Off-lane teardown: when the actor is no longer declared on the
        # booting worker or taking-over leader, both leave the row disabled.
        assert await backend.disable_schedules_for_actors(["lane_off_actor"]) == 1
        await _register_cron_schedules(backend, deps, settings, [live_spec])
        assert await revert_stale_auto_disables(deps, settings, [live_spec]) == 0
        off_row = await _fetch_schedule(backend, "lane_off_actor", "primary")
        assert (off_row.enabled, off_row.disabled_by) == (False, "auto")
        # Explicit recovery re-enables the undeclared off-lane row.
        assert await backend.recover_auto_disabled_schedules(["lane_off_actor"]) == 1
        off_row_recovered = await _fetch_schedule(backend, "lane_off_actor", "primary")
        assert (off_row_recovered.enabled, off_row_recovered.disabled_by) == (True, None)

        # Arm 2b — Durable operator pause (update_schedule(..., enabled=False) ->
        # disabled_by='operator') survives BOTH worker boot and leader takeover
        # even while live_spec remains declared with owner="code", enabled=True.
        await backend.update_schedule(after_takeover.id, ScheduleUpdateArgs(enabled=False))
        op_paused = await _fetch_schedule(backend, "lane_live_actor", "primary")
        assert (op_paused.enabled, op_paused.disabled_by) == (False, "operator")

        await _register_cron_schedules(backend, deps, settings, [live_spec])
        assert await revert_stale_auto_disables(deps, settings, [live_spec]) == 0
        after_op_boot_and_takeover = await _fetch_schedule(backend, "lane_live_actor", "primary")
        assert (
            after_op_boot_and_takeover.enabled,
            after_op_boot_and_takeover.disabled_by,
        ) == (False, "operator")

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
                    await _wait_for_lock_waiter(holder, query_fragment="disabled_by = 'auto'")
                    # Locking low_id while holding high_id inverts the drain's id-order
                    # lock acquisition; PG aborts the drain's attempt with 40P01 and lets
                    # holder commit, after which the drain's retry disables both rows.
                    await holder.execute(
                        f'UPDATE "{schema}".cron_schedules SET last_fired_at = now() WHERE id = $1',  # noqa: S608  # Why: test-fixture schema identifier; id is $-bound
                        low_id,
                    )
                disabled = await drain
        finally:
            await _cleanup_tasks(spawned)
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

        assert _counter_points(reader, "taskq.schedule.bulk_drain_timeouts") == [
            ({"operation": "disable_schedules_for_actors"}, 1),
            ({"operation": "recover_auto_disabled_schedules"}, 1),
        ]

    async def test_update_schedule_fails_bounded_on_contended_row_lock(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Both mutating ``update_schedule`` branches (timing-lock ``FOR UPDATE``
        and plain ``UPDATE``) fail in bounded time with ``LockNotAvailableError``
        when another transaction holds a row lock on the target schedule."""
        backend = clean_jobs_app.backend
        assert isinstance(backend, PostgresBackend)
        schema = module_pg_schema.schema_name
        monkeypatch.setattr(clean_jobs_app.deps.settings, "dispatcher_command_timeout", 0.2)

        created = await backend.create_schedule(
            ScheduleCreateArgs(
                actor="lock_bound_actor",
                name="contended",
                cron_expr="0 3 * * *",
                timezone="UTC",
                next_fire_at=datetime.now(UTC) + timedelta(hours=2),
            )
        )

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            async with holder.transaction():
                await holder.fetchrow(
                    f'SELECT id FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: test-fixture schema identifier; id is $-bound
                    created.id,
                )
                for args in (
                    ScheduleUpdateArgs(timezone="America/New_York"),
                    ScheduleUpdateArgs(enabled=False),
                ):
                    started = time.monotonic()
                    with pytest.raises(asyncpg.LockNotAvailableError):
                        await backend.update_schedule(created.id, args)
                    elapsed = time.monotonic() - started
                    assert elapsed < 2.0, f"update_schedule waited too long on row lock: {elapsed}s"
        finally:
            await holder.close()

        # Once the lock is released, update_schedule succeeds cleanly.
        updated = await backend.update_schedule(
            created.id,
            ScheduleUpdateArgs(timezone="America/New_York"),
        )
        assert updated.timezone == "America/New_York"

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
            deps = _worker_deps_for(settings, clean_jobs_app.deps.worker_pool)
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
