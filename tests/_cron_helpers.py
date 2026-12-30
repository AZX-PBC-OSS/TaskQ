"""Shared test support helpers for cron convergence, bulk drain, bootstrap, and tick suites."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

from taskq._ids import new_uuid
from taskq.backend._protocol import Backend, ScheduleRecord
from taskq.backend.postgres import PostgresBackend
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker.cron_loop import ActorFirePolicy, tick_cron
from taskq.worker.deps import WorkerDeps
from tests.test_leader import FakeConn

START_TIME = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)

# The fake connection's server clock: every croniter seed in a tick comes
# from this single domain, so the tests seed schedule rows relative to it.
NOW = datetime(2025, 1, 1, 10, 5, 0, tzinfo=UTC)

PARITY_BACKEND_PARAMS: tuple[object, ...] = (
    "in_memory",
    pytest.param("postgres", marks=pytest.mark.integration),
)


def make_parity_backend(request: pytest.FixtureRequest) -> Backend:
    """Build either an in-memory backend or the module-scoped PostgreSQL backend.

    Used by schedule parity fixtures so the ``in_memory`` leg always runs in the
    fast unit tier while the ``postgres`` leg reuses ``clean_jobs_app`` without
    re-migrating per test.
    """
    if request.param == "in_memory":
        return InMemoryBackend(clock=FakeClock(START_TIME))
    clean_jobs_app: JobsApp = request.getfixturevalue("clean_jobs_app")
    return clean_jobs_app.backend


async def cleanup_tasks(tasks: Sequence[asyncio.Task[Any]]) -> None:
    """Cancel and await spawned tasks so none are orphaned when a barrier raises."""
    for task in tasks:
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task


def worker_deps_for(settings: WorkerSettings, pool: asyncpg.Pool) -> WorkerDeps:
    """Build the minimal ``WorkerDeps`` graph shared by cron bootstrap/recovery tests."""
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )


async def fetch_schedule(
    backend: Backend,
    actor: str,
    name: str = "",
) -> ScheduleRecord:
    """Return the unique schedule matching ``(actor, name)``."""
    rows = [r for r in await backend.list_schedules(actor=actor) if r.name == name]
    assert len(rows) == 1, f"expected 1 schedule for ({actor!r}, {name!r}), got {len(rows)}"
    return rows[0]


def counter_points(
    reader: InMemoryMetricReader,
    metric_name: str,
) -> list[tuple[dict[str, object], int]]:
    """Collect ``(attributes, int_value)`` points for a counter metric."""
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


def now_for_backend(backend: Backend) -> datetime:
    """Return a current timestamp in *backend*'s clock domain."""
    if isinstance(backend, InMemoryBackend):
        return backend._clock.now()
    return datetime.now(UTC)


async def authoritative_now(backend: Backend) -> datetime:
    """Return the backend's authoritative clock timestamp."""
    if isinstance(backend, InMemoryBackend):
        return backend._clock.now()
    assert isinstance(backend, PostgresBackend)
    async with backend._worker_pool.acquire() as conn:
        now = await conn.fetchval("SELECT clock_timestamp()")
    assert isinstance(now, datetime)
    return now


async def seed_last_fired_at(backend: Backend, schedule_id: UUID, ts: datetime) -> None:
    """Stamp ``last_fired_at`` directly on a stored schedule for parity checks."""
    if isinstance(backend, InMemoryBackend):
        backend._put_schedule(
            backend._schedules[schedule_id].model_copy(update={"last_fired_at": ts})
        )
        return
    assert isinstance(backend, PostgresBackend)
    async with backend._worker_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{backend._schema_name}".cron_schedules SET last_fired_at = $2 WHERE id = $1',  # noqa: S608  # Why: schema is a validated test-fixture identifier; values are $-bound.
            schedule_id,
            ts,
        )


class FakeCronRecord:
    """Mimics asyncpg.Record for cron schedule rows in unit tests."""

    def __init__(self, data: dict[str, object]) -> None:
        self._data = data

    @property
    def data(self) -> dict[str, object]:
        return self._data

    def __getitem__(self, key: str) -> object:
        return self._data[key]

    def __contains__(self, key: str) -> bool:
        return key in self._data

    def get(self, key: str, default: object = None) -> object:
        return self._data.get(key, default)


class FakeCronConn(FakeConn):
    """FakeConn extended to drive one ``tick_cron`` without PG.

    ``fetchval`` answers the disabled-schedule COUNT. ``fetch`` answers
    the advisory-lock probe (always acquired; contention is pinned in
    ``test_cron_lock_contention_obs.py``), the due-schedule SELECT from
    *schedule_rows* (recording that it was read and injecting the server
    clock), and the batched ``actor_config`` ``any($1)`` SELECT from
    *actor_config_rows*. ``execute`` records ``(sql, args)`` and rejects
    unexpected statements. ``transaction()`` is the
    passthrough the FakeConn base already provides, so tests can honor
    the contract that a tick runs inside a caller-owned open transaction.
    """

    def __init__(
        self,
        *,
        schedule_rows: list[FakeCronRecord] | None = None,
        actor_config_rows: list[FakeCronRecord] | None = None,
        disabled_count: int = 0,
        server_now: datetime | None = None,
        overlap_blockers: Mapping[UUID, UUID] | None = None,
    ) -> None:
        super().__init__()
        self.schedule_rows = schedule_rows if schedule_rows is not None else []
        self.actor_config_rows = actor_config_rows if actor_config_rows is not None else []
        self._disabled_count = disabled_count
        # None reads the module's ``NOW`` per tick, so a test that moves
        # the planning clock for a DST overlap case sees its override.
        self.server_now = server_now
        self.overlap_blockers = dict(overlap_blockers or {})
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []
        self.fetchrow_calls: list[tuple[str, tuple[object, ...]]] = []
        self.read_due_schedules = False

    async def fetchval(self, sql: str, *args: object) -> object:
        self.fetchval_calls.append((sql, args))
        if "COUNT" in sql:
            return self._disabled_count
        raise AssertionError(f"unexpected fetchval: {sql}")

    async def execute(self, sql: str, *args: object) -> str:
        """Any unexpected non-RETURNING statement fails loudly."""
        self.execute_calls.append((sql, args))
        raise AssertionError(
            f"unexpected execute: {sql!r} (args {args!r}) - add the statement "
            "shape explicitly to this double"
        )

    async def fetchrow(self, sql: str, *args: object) -> object:
        """Answer the tick's one single-row read: the per-actor failure
        totals aggregate (an empty totals object - this fake holds no
        failing rows). Any other ``fetchrow`` is a new read the fake does
        not model."""
        self.fetchrow_calls.append((sql, args))
        if "jsonb_object_agg" in sql:
            return FakeCronRecord({"totals": "{}"})
        raise AssertionError(f"unexpected fetchrow: {sql}")

    def _apply_next_fire_updates(self, updates: dict[object, object]) -> None:
        """Apply ``next_fire_at`` mutations to stored rows.

        Subclasses modelling a commit gate override this to stage updates until
        commit delivery so rolled-back ticks leave ``schedule_rows`` untouched.
        """
        for row in self.schedule_rows:
            sid = row["id"]
            if sid in updates:
                row.data["next_fire_at"] = updates[sid]

    async def fetch(self, sql: str, *args: object) -> list[FakeCronRecord]:
        self.fetch_calls.append((sql, args))
        if "actor_config" in sql:
            return self.actor_config_rows
        if "pg_try_advisory_xact_lock" in sql:
            # The tick's first statement: the lock probe, nothing else.
            return [FakeCronRecord({"got": True})]
        if "AS failure_disabled_count" in sql:
            return [
                FakeCronRecord(
                    {
                        "disabled_count": self._disabled_count,
                        "failure_disabled_count": self._disabled_count,
                    }
                )
            ]
        if "last_fired_at = clock_timestamp()" in sql or "SET next_fire_at = CASE" in sql:
            ids = args[0]
            next_fires = args[1]
            assert isinstance(ids, list) and isinstance(next_fires, list)
            applied = dict(zip(ids, next_fires, strict=True))
            self._apply_next_fire_updates(applied)
            return [
                FakeCronRecord({"id": sid, "next_fire_at": nfa, "next_fire_advanced": True})
                for sid, nfa in zip(ids, next_fires, strict=True)
            ]
        if "consecutive_failures = s.consecutive_failures + 1" in sql:
            ids = args[0]
            threshold = args[2]
            assert isinstance(ids, list) and isinstance(threshold, int)
            prior_by_id = {
                row["id"]: int(row["consecutive_failures"] or 0) for row in self.schedule_rows
            }
            returned: list[FakeCronRecord] = []
            for sid in ids:
                next_cf = prior_by_id.get(sid, 0) + 1
                auto_disabled = next_cf >= threshold
                returned.append(
                    FakeCronRecord(
                        {
                            "id": sid,
                            "consecutive_failures": next_cf,
                            "enabled": not auto_disabled,
                            "auto_disabled": auto_disabled,
                        }
                    )
                )
            return returned
        if "cron_schedules" in sql:
            # The tick's second statement: the due read. The planning clock
            # rides every row; an empty due set is no rows at all.
            self.read_due_schedules = True
            if not self.schedule_rows:
                return []
            planning_clock = self.server_now if self.server_now is not None else NOW
            return [
                FakeCronRecord({**row.data, "server_now": planning_clock})
                for row in self.schedule_rows
                if isinstance((next_fire := row["next_fire_at"]), datetime)
                and next_fire <= planning_clock
            ]
        if "JOIN LATERAL" in sql and "blocking_job_id" in sql:
            # The overlap preflight: one batched query for the due rows whose
            # overlap_policy is 'skip'; the fake answers from the blocker map.
            schedule_ids = args[1]
            assert isinstance(schedule_ids, list)
            return [
                FakeCronRecord(
                    {"idx": idx, "blocking_job_id": self.overlap_blockers[UUID(str(sid))]}
                )
                for idx, sid in enumerate(schedule_ids)
                if UUID(str(sid)) in self.overlap_blockers
            ]
        if '"taskq".jobs' in sql:
            # The policy preflights (singleton blockers, max_pending counts)
            # and the dst overlap-twin probe read the jobs table; this fake
            # holds no jobs, so the preflights see none.
            return []
        raise AssertionError(f"unexpected fetch: {sql}")


def make_schedule_row(
    *,
    actor: str = "test_actor",
    cron_expr: str = "*/5 * * * *",
    timezone: str = "UTC",
    payload_factory: str | None = None,
    metadata: dict[str, object] | None = None,
    consecutive_failures: int = 0,
    next_fire_at: datetime | None = None,
    last_fired_at: datetime | None = None,
    schedule_id: UUID | None = None,
    identity_key: str | None = None,
    dst_strategy: str = "skip",
    overlap_policy: str = "allow",
) -> FakeCronRecord:
    return FakeCronRecord(
        {
            "id": schedule_id or new_uuid(),
            "actor": actor,
            "cron_expr": cron_expr,
            "timezone": timezone,
            "payload_factory": payload_factory,
            "metadata": metadata or {},
            "last_fired_at": last_fired_at,
            "consecutive_failures": consecutive_failures,
            "next_fire_at": next_fire_at or NOW,
            "identity_key": identity_key,
            # Every column the tick's SELECT names: the planner subscripts
            # them, so a row double that omits one is not a row.
            "dst_strategy": dst_strategy,
            "overlap_policy": overlap_policy,
        }
    )


def make_actor_config_row(
    *,
    actor: str = "test_actor",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: str = "transient",
    max_pending: int | None = None,
    retry_base: timedelta | None = None,
    retry_cap: timedelta | None = None,
    retry_backoff: str | None = None,
    retry_jitter: float | None = None,
    result_ttl: float | None = None,
    default_priority: int | None = None,
    actor_tags: list[str] | None = None,
    queue_paused: bool = False,
) -> FakeCronRecord:
    """One row of the batched ``actor_config`` ``any($1)`` SELECT result.

    The curve scalars and the actor-declared defaults default to NULL: a row
    predating migrations 01.00.18 and 01.00.58, so the tick resolves them to
    the declaration's fire defaults.  A real asyncpg Record carries every
    column the SELECT names, curve columns, stored result TTL, actor defaults
    (a ``text[]`` arrives as a list) and the queue-pause join flag included, so
    the fake must too even when it stores NULL/false."""
    return FakeCronRecord(
        {
            "actor": actor,
            "queue": queue,
            "max_attempts": max_attempts,
            "retry_kind": retry_kind,
            "max_pending": max_pending,
            "retry_base": retry_base,
            "retry_cap": retry_cap,
            "retry_backoff": retry_backoff,
            "retry_jitter": retry_jitter,
            "result_ttl": result_ttl,
            "default_priority": default_priority,
            "actor_tags": actor_tags,
            "queue_paused": queue_paused,
        }
    )


def cron_settings(**overrides: str) -> WorkerSettings:
    values: dict[str, str] = {
        "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
        "TASKQ_CRON_CATCH_UP_WINDOW": "3600",
        "TASKQ_CRON_AUTO_DISABLE_THRESHOLD": "3",
    }
    values.update({f"TASKQ_{key}": value for key, value in overrides.items()})
    return WorkerSettings.load_from_dict(values, validate=False)


async def tick(
    conn: FakeCronConn,
    settings: WorkerSettings,
    backend: InMemoryBackend,
    worker_id: UUID | None = None,
    actor_policies: Mapping[str, ActorFirePolicy] | None = None,
    tick_deadline_at: float | None = None,
) -> int:
    """Drive one tick inside the caller-owned transaction the contract requires.

    *tick_deadline_at* is passed straight through, so a test can hand the tick
    the absolute deadline a leader iteration would (time already spent before
    the tick is visible to it) or leave it ``None`` for a standalone caller's
    own ``dispatcher_command_timeout`` budget.
    """
    async with conn.transaction():
        return await tick_cron(
            conn,
            settings,
            backend,
            "taskq",
            worker_id if worker_id is not None else new_uuid(),
            actor_policies=actor_policies,
            tick_deadline_at=tick_deadline_at,
        )


def failure_updates(
    conn: FakeCronConn,
) -> list[tuple[str, tuple[object, ...]]]:
    """The recorded failure-branch UPDATEs, identified by their SET spelling."""
    return [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "consecutive_failures = s.consecutive_failures + 1" in sql
    ]


def success_updates(
    conn: FakeCronConn,
) -> list[tuple[str, tuple[object, ...]]]:
    """The recorded success-branch UPDATEs, identified by their SET spelling."""
    return [
        (sql, args) for sql, args in conn.fetch_calls if "last_fired_at = clock_timestamp()" in sql
    ]


def suppression_updates(
    conn: FakeCronConn,
) -> list[tuple[str, tuple[object, ...]]]:
    """The recorded suppression-branch UPDATEs, identified by their SET
    spelling (the success UPDATE begins its SET with ``last_fired_at``)."""
    return [(sql, args) for sql, args in conn.fetch_calls if "SET next_fire_at = CASE" in sql]


class SteppableClock:
    """A clock double a test advances in steps, patched over
    ``cron_loop._loop_clock``.

    The tick derives every elapsed measure (the factory grant's remaining
    budget, the skip-walk slice and the walk's own spend) from that one clock,
    so stepping it reaches the funded-budget boundary deterministically without
    a real factory hang on every tick.
    """

    def __init__(self, t0: float) -> None:
        self._now = t0

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds
