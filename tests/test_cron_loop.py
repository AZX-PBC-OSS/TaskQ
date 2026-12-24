"""Unit tests for the cron tick - :mod:`taskq.worker.cron_loop`.

Drives ``tick_cron`` end-to-end against a recording fake connection:
lock probe, server clock, due-schedule select, batched actor_config
lookup, planning (miss-handling, payload resolution, identity keys),
batched enqueue through the in-memory backend, and the batched
success/failure UPDATE statements - plus consecutive_failures tracking,
auto-disable, and the producer-span link contract.

The commit-gate pins drive real Postgres sessions: the arm runs inside
a real transaction, the session's own NOTIFY rides back on commit, and
the death retirement fires the real listener path. The pid-recycle
wrapper lies about one attribute (the backend pid); everything else on
those sessions is the server's own.

Also covers regression: the producer span is linked (not parented)
to the ambient trace context.
"""

import asyncio
import re
import threading
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import suppress as contextlib_suppress
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
import structlog.testing
from asyncpg.exceptions import InterfaceError, UniqueViolationError
from opentelemetry import trace
from opentelemetry.trace import StatusCode
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.actor import actor as actor_decorator
from taskq.backend._protocol import EnqueueArgs, JobFilter, JobRow
from taskq.constants import cron_commit_gate_channel
from taskq.cron import CronFactoryPoolRefusedError, _factory_cache, cron
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.otel import counter_data_points, setup_meter, setup_tracer
from taskq.worker import cron_loop
from taskq.worker.cron_loop import ActorFirePolicy, tick_cron

from .test_leader import (
    FakeConn,
    _cron_loop_leader,
    _FakeTransaction,
    _worker_settings,
)

# The fake connection's server clock: every croniter seed in a tick comes
# from this single domain, so the tests seed schedule rows relative to it.
_NOW = datetime(2025, 1, 1, 10, 5, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _restore_factory_cache() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction] # Why: pytest autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Snapshot and restore _factory_cache.

    Tests that exercise ``_resolve_factory`` (via ``tick_cron`` with
    a ``payload_factory``) may populate the module-level cache; this
    fixture ensures every test starts clean. Function-scoped autouse across
    this module is justified because the majority of tests in this file drive
    ticks that may invoke ``_resolve_factory``.
    """
    original_cache = dict(_factory_cache)
    try:
        yield
    finally:
        _factory_cache.clear()
        _factory_cache.update(original_cache)


class _FakeCronRecord:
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


class _FakeCronConn(FakeConn):
    """FakeConn extended to drive one ``tick_cron`` without PG.

    ``fetchval`` answers the three scalar reads a tick makes - the
    advisory-lock probe (always acquired; contention is pinned in
    ``test_cron_lock_contention_obs.py``), the server clock, and the
    disabled-schedule COUNT. ``fetch`` answers the due-schedule SELECT
    from *schedule_rows* (recording that it was read) and the batched
    ``actor_config`` ``any($1)`` SELECT from *actor_config_rows*.
    ``execute`` records ``(sql, args)`` and returns an UPDATE tag whose
    rowcount satisfies every statement. ``transaction()`` is the
    passthrough the FakeConn base already provides, so tests can honor
    the contract that a tick runs inside a caller-owned open transaction.
    """

    def __init__(
        self,
        *,
        schedule_rows: list[_FakeCronRecord] | None = None,
        actor_config_rows: list[_FakeCronRecord] | None = None,
        disabled_count: int = 0,
        server_now: datetime | None = None,
        overlap_blockers: Mapping[UUID, UUID] | None = None,
    ) -> None:
        super().__init__()
        self.schedule_rows = schedule_rows if schedule_rows is not None else []
        self.actor_config_rows = actor_config_rows if actor_config_rows is not None else []
        self._disabled_count = disabled_count
        # None reads the module's ``_NOW`` per tick, so a test that moves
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
            return _FakeCronRecord({"totals": "{}"})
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

    async def fetch(self, sql: str, *args: object) -> list[_FakeCronRecord]:
        self.fetch_calls.append((sql, args))
        if "actor_config" in sql:
            return self.actor_config_rows
        if "pg_try_advisory_xact_lock" in sql:
            # The tick's first statement: the lock probe, nothing else.
            return [_FakeCronRecord({"got": True})]
        if "AS failure_disabled_count" in sql:
            return [
                _FakeCronRecord(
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
                _FakeCronRecord({"id": sid, "next_fire_at": nfa, "next_fire_advanced": True})
                for sid, nfa in zip(ids, next_fires, strict=True)
            ]
        if "consecutive_failures = s.consecutive_failures + 1" in sql:
            ids = args[0]
            threshold = args[2]
            assert isinstance(ids, list) and isinstance(threshold, int)
            prior_by_id = {
                row["id"]: int(row["consecutive_failures"] or 0) for row in self.schedule_rows
            }
            returned: list[_FakeCronRecord] = []
            for sid in ids:
                next_cf = prior_by_id.get(sid, 0) + 1
                auto_disabled = next_cf >= threshold
                returned.append(
                    _FakeCronRecord(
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
            planning_clock = self.server_now if self.server_now is not None else _NOW
            return [
                _FakeCronRecord({**row.data, "server_now": planning_clock})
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
                _FakeCronRecord(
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


def _make_schedule_row(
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
) -> _FakeCronRecord:
    return _FakeCronRecord(
        {
            "id": schedule_id or new_uuid(),
            "actor": actor,
            "cron_expr": cron_expr,
            "timezone": timezone,
            "payload_factory": payload_factory,
            "metadata": metadata or {},
            "last_fired_at": last_fired_at,
            "consecutive_failures": consecutive_failures,
            "next_fire_at": next_fire_at or _NOW,
            "identity_key": identity_key,
            # Every column the tick's SELECT names: the planner subscripts
            # them, so a row double that omits one is not a row.
            "dst_strategy": dst_strategy,
            "overlap_policy": overlap_policy,
        }
    )


def _make_actor_config_row(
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
) -> _FakeCronRecord:
    """One row of the batched ``actor_config`` ``any($1)`` SELECT result.

    The curve scalars and the actor-declared defaults default to NULL: a row
    predating migrations 01.00.18 and 01.00.58, so the tick resolves them to
    the declaration's fire defaults.  A real asyncpg Record carries every
    column the SELECT names, curve columns, stored result TTL, actor defaults
    (a ``text[]`` arrives as a list) and the queue-pause join flag included, so
    the fake must too even when it stores NULL/false."""
    return _FakeCronRecord(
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


def _cron_settings(**overrides: object) -> WorkerSettings:
    return _worker_settings(
        "postgresql://x:x@localhost/x",
        CRON_CATCH_UP_WINDOW="3600",
        CRON_AUTO_DISABLE_THRESHOLD="3",
        **overrides,  # type: ignore[arg-type] # Why: test helper forwards overrides to settings constructor.
    )


async def _tick(
    conn: _FakeCronConn,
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


def _failure_updates(
    conn: _FakeCronConn,
) -> list[tuple[str, tuple[object, ...]]]:
    """The recorded failure-branch UPDATEs, identified by their SET spelling."""
    return [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "consecutive_failures = s.consecutive_failures + 1" in sql
    ]


def _success_updates(
    conn: _FakeCronConn,
) -> list[tuple[str, tuple[object, ...]]]:
    """The recorded success-branch UPDATEs, identified by their SET spelling."""
    return [
        (sql, args) for sql, args in conn.fetch_calls if "last_fired_at = clock_timestamp()" in sql
    ]


# ── consecutive_failures increments on factory error ────────────────


# ── 3-strike auto-disable ──────────────────────────────────────────
#
# NOTE (the mock-subtraction cure): the fire-arm fake tests that re-derived
# the failure/success UPDATE semantics (the batched UPDATE's argument lists,
# the 3-strike ladder, the failure branch's last_fired_at abstention) are
# deleted — tests/test_cron_integration.py owns the behavior against real PG
# (test_ti2_auto_disable_after_3_failures: consecutive_failures == 3 with
# last_fire_error set and the auto_disabled span; test_ti5_import_error:
# last_fired_at still NULL after a fire-time failure; test_ti1: the success
# stamps). The success-tick's ladder reset has no real sibling, so it
# converted to the real fixture there
# (test_success_tick_resets_the_failure_ladder) instead of surviving as a
# fake arm asserting the UPDATE's set spelling.


# ── Miss within catch-up window - not skipped ─────────────────────


async def test_cron_fire_miss_within_catch_up_window_not_skipped() -> None:
    """next_fire_at = server_now - 30min, cron_catch_up_window = 1h -
    the tick fires the overdue slot instead of skipping it."""
    row = _make_schedule_row(
        actor="late_actor",
        next_fire_at=_NOW - timedelta(minutes=30),
    )
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="late_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    fired = await _tick(conn, _cron_settings(), backend)

    assert fired == 1
    assert len(_success_updates(conn)) >= 1


# ── Miss beyond catch-up window - skipped ─────────────────────────


async def test_cron_fire_miss_beyond_catch_up_window_skipped() -> None:
    """next_fire_at = server_now - 90min, cron_catch_up_window = 1h -
    the tick skips the missed slot: the next_fire_at it writes is
    recomputed from the server clock, so it lands strictly in the
    future."""
    row = _make_schedule_row(
        actor="very_late_actor",
        cron_expr="0 * * * *",
        next_fire_at=_NOW - timedelta(minutes=90),
    )
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="very_late_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    fired = await _tick(conn, _cron_settings(), backend)

    assert fired == 1
    success_updates = _success_updates(conn)
    assert len(success_updates) >= 1
    _, args = success_updates[0]
    next_fires: object = args[1]
    assert isinstance(next_fires, list)
    next_fire_arg: object = next_fires[0]
    assert isinstance(next_fire_arg, datetime)
    assert next_fire_arg > _NOW, "the recompute seed is the server clock, not the stale slot"


# ── producer span is linked, not parented ──────────────────────────


async def test_cron_fire_producer_span_linked_not_parented(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """regression. The "cron fire" PRODUCER span has no parent and
    carries a link to the ambient trace context when one exists."""
    import taskq.obs._otel as otel_mod

    _, exporter = setup_tracer(monkeypatch)
    tracer = otel_mod.get_tracer()

    row = _make_schedule_row(actor="linked_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="linked_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with tracer.start_as_current_span("ambient") as ambient:
        ambient_ctx = ambient.get_span_context()
        await _tick(conn, _cron_settings(), backend)

    cron_span = exporter.span_named("cron fire")
    assert cron_span is not None
    assert cron_span.kind == trace.SpanKind.PRODUCER
    assert cron_span.parent is None, "PRODUCER span must not be parented to ambient trace"
    assert cron_span.links is not None, "PRODUCER span must carry a link"
    assert len(cron_span.links) >= 1
    linked_ctx = cron_span.links[0].context
    assert linked_ctx.trace_id == ambient_ctx.trace_id
    assert linked_ctx.span_id == ambient_ctx.span_id


async def test_cron_auto_disable_producer_span_linked_not_parented(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """regression on the auto-disable error path. The "cron fire"
    PRODUCER span carrying cron.auto_disabled is linked (not parented)
    to the ambient trace context."""
    import taskq.obs._otel as otel_mod

    _, exporter = setup_tracer(monkeypatch)
    tracer = otel_mod.get_tracer()

    conn = _FakeCronConn(
        actor_config_rows=[_make_actor_config_row(actor="failing_linked_actor")],
        disabled_count=1,
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with tracer.start_as_current_span("ambient") as ambient:
        ambient_ctx = ambient.get_span_context()
        for i in range(3):
            conn.schedule_rows = [
                _make_schedule_row(
                    actor="failing_linked_actor",
                    payload_factory="nonexistent.module.fn",
                    consecutive_failures=i,
                    next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                )
            ]
            await _tick(conn, _cron_settings(), backend)

    cron_spans = exporter.spans_named("cron fire")
    auto_disable_span = None
    for s in cron_spans:
        if any(ev.name == "cron.auto_disabled" for ev in (s.events or [])):
            auto_disable_span = s
            break
    assert auto_disable_span is not None
    assert auto_disable_span.kind == trace.SpanKind.PRODUCER
    assert auto_disable_span.parent is None, (
        "auto-disable PRODUCER span must not be parented to ambient trace"
    )
    assert auto_disable_span.links is not None
    assert len(auto_disable_span.links) >= 1
    linked_ctx = auto_disable_span.links[0].context
    assert linked_ctx.trace_id == ambient_ctx.trace_id
    assert linked_ctx.span_id == ambient_ctx.span_id


# ── cron fire propagates schedule identity_key to the enqueued job ──


async def test_cron_fire_passes_identity_key_to_enqueued_job() -> None:
    """The tick puts the schedule row's identity_key on the EnqueueArgs
    so cron-fired jobs dedup against on-demand jobs for the same
    business key."""
    from taskq.backend._protocol import IdentityKey

    row = _make_schedule_row(
        actor="identity_actor",
        next_fire_at=_NOW,
        identity_key="sync:entity:123",
    )
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="identity_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    fired = await _tick(conn, _cron_settings(), backend)

    assert fired == 1
    enqueued = [j for j in backend._jobs.values() if j.actor == "identity_actor"]
    assert len(enqueued) == 1
    assert enqueued[0].identity_key == IdentityKey("sync:entity:123")


async def test_cron_fire_without_identity_key_leaves_it_none() -> None:
    """When the schedule row has no identity_key, the enqueued job's
    identity_key stays None (no dedup) - preserves pre-existing behaviour."""
    row = _make_schedule_row(actor="plain_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="plain_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    await _tick(conn, _cron_settings(), backend)

    enqueued = [j for j in backend._jobs.values() if j.actor == "plain_actor"]
    assert len(enqueued) == 1
    assert enqueued[0].identity_key is None


# ── a cron fire carries the actor's complete fire defaults ────────────
#
# The client enqueue path stamps an actor's declared fire defaults onto
# every EnqueueArgs from the ActorRef; a cron tick never sees the ref, so it
# rebuilds them from the registry policy and the stored actor_config row.
# Every field it fails to carry silently downgrades a scheduled job relative
# to the same actor's on-demand jobs.


class _CapturingEnqueueBackend(InMemoryBackend):
    """Keeps the exact ``EnqueueArgs`` the tick hands the backend, alongside
    the stored rows: values the row store normalises away (the effective
    ``max_pending``) and dict identity that JSONB serialization cannot
    observe stay visible here."""

    def __init__(self, *, clock: FakeClock) -> None:
        super().__init__(clock=clock)
        self.enqueued_args: list[EnqueueArgs] = []

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: object = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        self.enqueued_args.extend(args_list)
        return await super().enqueue_batch(
            args_list, connection=connection, enforce_max_pending=enforce_max_pending
        )


async def test_cron_fire_preserves_actor_fire_defaults() -> None:
    """A scheduled fire carries the same fire contract a client enqueue
    would: the declared singleton flag, priority, ``start_to_close`` and
    indefinite ``time_budget`` interval from the registry, plus the stored
    row's queue, attempts, retry kind and curve, ``result_ttl`` and the
    operator's stored ``max_pending`` cap (which wins over the registry
    literal)."""
    row = _make_schedule_row(actor="declared_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[
            _make_actor_config_row(
                actor="declared_actor",
                queue="declared_q",
                max_attempts=5,
                retry_kind="indefinite",
                max_pending=2,
                retry_base=timedelta(seconds=600),
                retry_cap=timedelta(seconds=7200),
                retry_backoff="fixed",
                retry_jitter=0.0,
                result_ttl=900.0,
            )
        ],
    )
    backend = _CapturingEnqueueBackend(clock=FakeClock(_NOW))

    fired = await _tick(
        conn,
        _cron_settings(),
        backend,
        actor_policies={
            "declared_actor": ActorFirePolicy(
                singleton=True,
                max_pending=9,
                priority=7,
                start_to_close=timedelta(minutes=3),
                schedule_to_close_interval=timedelta(hours=2),
            )
        },
    )

    assert fired == 1
    assert len(backend.enqueued_args) == 1, "one due schedule is one fire"
    args = backend.enqueued_args[0]
    assert args.queue == "declared_q"
    assert args.max_attempts == 5
    assert args.retry_kind == "indefinite"
    assert args.retry_base == timedelta(seconds=600)
    assert args.retry_cap == timedelta(seconds=7200)
    assert args.retry_backoff == "fixed"
    assert args.retry_jitter == 0.0
    assert args.priority == 7
    assert args.start_to_close == timedelta(minutes=3)
    assert args.schedule_to_close_interval == timedelta(hours=2)
    assert args.result_ttl == timedelta(seconds=900)
    assert args.max_pending == 2, "the operator-stored cap wins over the registry literal"
    assert args.metadata == {"cron_schedule_id": str(row["id"]), "singleton": True}

    job = await backend.get(args.id)
    assert job is not None
    assert job.result_expires_at == _NOW + timedelta(seconds=900), (
        "the stored result TTL must reach the row, not just the args"
    )


async def test_cron_fire_prefers_stored_actor_defaults_over_the_declaration() -> None:
    """A fire stamps the priority and tags the stored row holds -- a stored
    ``0`` or ``()`` included -- over a conflicting declaration, and the tick
    converts the ``text[]`` asyncpg hands back into the tuple the fire contract
    carries. A leader with no policy to consult for the actor has only this row,
    so dropping either field lands the job behind its peers and invisible to
    tag-scoped consumers."""
    row = _make_schedule_row(actor="stored_defaults_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[
            _make_actor_config_row(
                actor="stored_defaults_actor",
                default_priority=0,
                actor_tags=["nightly", "billing"],
            )
        ],
    )
    backend = _CapturingEnqueueBackend(clock=FakeClock(_NOW))

    fired = await _tick(
        conn,
        _cron_settings(),
        backend,
        actor_policies={"stored_defaults_actor": ActorFirePolicy(priority=7, tags=("declared",))},
    )

    assert fired == 1
    args = backend.enqueued_args[0]
    assert args.priority == 0, "a stored 0 is an answer, not an absence"
    assert args.tags == ("nightly", "billing"), "the stored text[] reaches the args as a tuple"


@pytest.mark.parametrize(
    ("stored_result_ttl", "expected_ttl"),
    [
        pytest.param(None, None, id="null-means-no-expiry"),
        pytest.param(0.0, timedelta(0), id="zero-expires-at-fire"),
    ],
)
async def test_cron_fire_distinguishes_missing_and_zero_result_ttl(
    stored_result_ttl: float | None, expected_ttl: timedelta | None
) -> None:
    """A legacy NULL TTL leaves the result unexpiring, while an operator's
    zero TTL remains an immediate-expiry instruction rather than being
    collapsed into NULL by fallback handling."""
    row = _make_schedule_row(actor="result_ttl_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[
            _make_actor_config_row(actor="result_ttl_actor", result_ttl=stored_result_ttl)
        ],
    )
    backend = _CapturingEnqueueBackend(clock=FakeClock(_NOW))

    fired = await _tick(conn, _cron_settings(), backend)

    assert fired == 1
    args = backend.enqueued_args[0]
    assert args.result_ttl == expected_ttl
    job = await backend.get(args.id)
    assert job is not None
    assert job.result_expires_at == (_NOW + expected_ttl if expected_ttl is not None else None)


async def test_allof_twin_inherits_complete_fire_defaults_with_unaliased_metadata() -> None:
    """The DST ``allof`` twin is derived from the primary's args, not built
    by a second hand-written constructor: both occurrences of a repeated
    hour share the inherited fire contract (retry curve, priority,
    timeouts, result TTL), with distinct ids, instants and metadata dicts.
    The twin's deadline interval additionally spans its lead wait. Shared
    metadata would let either row's later mutation rewrite the other before
    the batch binds them."""
    overlap_fire = datetime(2025, 11, 2, 5, 0, tzinfo=UTC)  # 01:00 EDT, before the repeat
    row = _make_schedule_row(
        actor="allof_actor",
        cron_expr="30 1 * * *",
        timezone="America/New_York",
        dst_strategy="allof",
        next_fire_at=overlap_fire,
        identity_key="allof-business-key",
    )
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[
            _make_actor_config_row(
                actor="allof_actor",
                max_pending=4,
                retry_base=timedelta(seconds=600),
                retry_cap=timedelta(seconds=7200),
                retry_backoff="fixed",
                retry_jitter=0.0,
                result_ttl=120.0,
            )
        ],
        server_now=overlap_fire,
    )
    backend = _CapturingEnqueueBackend(clock=FakeClock(_NOW))

    fired = await _tick(
        conn,
        _cron_settings(),
        backend,
        actor_policies={
            "allof_actor": ActorFirePolicy(
                max_pending=9,
                priority=4,
                start_to_close=timedelta(minutes=1),
                schedule_to_close_interval=timedelta(hours=2),
            )
        },
    )

    assert fired == 1
    assert len(backend.enqueued_args) == 2, "'allof' owes both occurrences of the repeated hour"
    primary, twin = backend.enqueued_args
    assert primary.id != twin.id, "two jobs, not one row enqueued twice"
    assert primary.scheduled_at is None, "the due occurrence is enqueued immediately"
    assert twin.scheduled_at is not None
    assert twin.scheduled_at.astimezone(UTC) == datetime(2025, 11, 2, 6, 30, tzinfo=UTC)
    assert primary.max_pending == 4, "the stored cap wins over the registry literal"
    assert primary.schedule_to_close_interval == timedelta(hours=2)
    assert str(primary.identity_key) == "allof-business-key"

    for field_name in (
        "queue",
        "max_attempts",
        "retry_kind",
        "retry_base",
        "retry_cap",
        "retry_backoff",
        "retry_jitter",
        "priority",
        "max_pending",
        "start_to_close",
        "result_ttl",
        "identity_key",
    ):
        assert getattr(primary, field_name) == getattr(twin, field_name), (
            f"the twin dropped the primary's {field_name}"
        )
    # The one field that legitimately differs: the twin's deadline budget is
    # extended by its lead wait from the tick's server clock, so it stays
    # viable until its own due instant plus the inherited budget.
    declared_interval = primary.schedule_to_close_interval
    assert declared_interval is not None
    assert twin.scheduled_at is not None
    twin_wait = max(timedelta(0), twin.scheduled_at - overlap_fire)
    assert twin.schedule_to_close_interval == declared_interval + twin_wait
    assert primary.metadata == twin.metadata
    assert primary.metadata is not twin.metadata, (
        "the twin must own its metadata dict, not alias the primary's"
    )
    assert primary.metadata["cron_schedule_id"] == str(row["id"])


async def test_allof_twin_deadline_anchors_to_its_due_instant_and_survives_lead_time_sweep() -> (
    None
):
    """A pre-scheduled DST ``allof`` twin whose actor declares a
    ``schedule_to_close_interval`` shorter than the lead time to its due
    instant must remain viable until its own due instant plus that budget.

    Anchoring the twin's deadline directly to the tick's enqueue clock lets
    ``deadline_sweep`` fail the twin with ``DeadlineExceeded`` before it is
    even due to run.
    """
    tick_instant = datetime(2025, 11, 1, 5, 30, tzinfo=UTC)  # 01:30 EDT, day before fall-back
    twin_instant = datetime(2025, 11, 2, 6, 30, tzinfo=UTC)  # next day's second 01:30 (EST)
    budget = timedelta(hours=2)

    row = _make_schedule_row(
        actor="allof_actor",
        cron_expr="30 1 * * *",
        timezone="America/New_York",
        dst_strategy="allof",
        next_fire_at=tick_instant,
    )
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="allof_actor", retry_kind="indefinite")],
        server_now=tick_instant,
    )
    clock = FakeClock(tick_instant)
    backend = _CapturingEnqueueBackend(clock=clock)

    fired = await _tick(
        conn,
        _cron_settings(),
        backend,
        actor_policies={
            "allof_actor": ActorFirePolicy(
                schedule_to_close_interval=budget,
            )
        },
    )

    assert fired == 1
    assert len(backend.enqueued_args) == 2, "'allof' owes both occurrences of the fall-back hour"
    primary_args, twin_args = backend.enqueued_args
    primary = await backend.get(primary_args.id)
    twin = await backend.get(twin_args.id)
    assert primary is not None
    assert twin is not None
    assert primary.schedule_to_close == tick_instant + budget
    assert twin.scheduled_at.astimezone(UTC) == twin_instant
    assert twin.status == "scheduled"
    assert twin.schedule_to_close == twin_instant + budget

    # Advancing past the primary's 2-hour budget up to just before the twin's
    # due instant must leave the pre-scheduled twin intact under the deadline
    # sweep (only the unclaimed primary expires).
    clock.move_to(twin_instant - timedelta(minutes=1))
    await backend.deadline_sweep(batch_size=10)

    twin_before_due = await backend.get(twin.id)
    assert twin_before_due is not None
    assert twin_before_due.status == "scheduled"
    assert twin_before_due.error_class is None

    # Once the twin's own budget after its due instant lapses, the sweep must
    # enforce the inherited deadline rather than leaving the twin unbounded.
    clock.move_to(twin_instant + budget + timedelta(seconds=1))
    await backend.deadline_sweep(batch_size=10)

    twin_after_budget = await backend.get(twin.id)
    assert twin_after_budget is not None
    assert twin_after_budget.status == "failed"
    assert twin_after_budget.error_class == "DeadlineExceeded"


# ── cron fire events carry the firing worker's id ──────────────────────
#
# The tick receives `worker_id` and dropped it from every event it
# logs, while the 13 sibling leader-loop events in `_leader_sweeps.py` all
# carry `worker_id=`. Cron runs only on the leader and leadership moves
# between workers across a rolling deploy, so "which worker fired (or
# failed) this schedule" is exactly the attribution needed to debug one.


async def test_cron_fired_event_carries_worker_id() -> None:
    """The success event identifies the worker that fired the schedule."""
    import structlog

    worker_id = new_uuid()
    row = _make_schedule_row(actor="attributed_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="attributed_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with structlog.testing.capture_logs() as captured:
        await _tick(conn, _cron_settings(), backend, worker_id=worker_id)

    fired = [e for e in captured if e["event"] == "cron fired"]
    assert len(fired) == 1
    assert fired[0]["worker_id"] == str(worker_id)


async def test_cron_fire_failed_event_carries_worker_id() -> None:
    """The failure event identifies the worker too - the case where the
    attribution actually matters."""
    import structlog

    worker_id = new_uuid()
    row = _make_schedule_row(
        actor="failing_actor",
        payload_factory="nonexistent.module.fn",
        consecutive_failures=0,
        next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
    )
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="failing_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with structlog.testing.capture_logs() as captured:
        await _tick(conn, _cron_settings(), backend, worker_id=worker_id)

    failed = [e for e in captured if e["event"] == "cron fire failed"]
    assert len(failed) == 1
    assert failed[0]["worker_id"] == str(worker_id)


# ── a failed batched enqueue fails every planned fire ──────────────────
#
# One enqueue statement covers the whole batch, so its failure converts
# every planned success into a per-schedule failure with the same
# consecutive-failure and auto-disable handling a planning error gets.
# Without this pin, a regression that lets the exception escape (or drops
# the failures UPDATE) would leave auto-disable dead on the enqueue-error
# path.


async def test_cron_enqueue_failure_counts_and_autodisables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """enqueue_batch raising → every planned fire becomes a failure record:
    consecutive increments, the third tick disables, and the tick returns 0."""
    from taskq.backend._protocol import EnqueueArgs, JobRow

    class _EnqueueFailsBackend(InMemoryBackend):
        """Real in-memory backend whose batched enqueue fails."""

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            raise RuntimeError("queue backend unavailable")

    _, exporter = setup_tracer(monkeypatch)

    schedule_id = new_uuid()
    conn = _FakeCronConn(
        actor_config_rows=[_make_actor_config_row(actor="enqueue_failure_actor")],
        disabled_count=1,
    )
    settings = _cron_settings()
    backend = _EnqueueFailsBackend(clock=FakeClock(_NOW))

    fired: int = -1
    for i in range(3):
        conn.schedule_rows = [
            _make_schedule_row(
                actor="enqueue_failure_actor",
                consecutive_failures=i,
                next_fire_at=_NOW,
                schedule_id=schedule_id,
            )
        ]
        fired = await _tick(conn, settings, backend)

    assert fired == 0, "a tick whose enqueue failed fires nothing"
    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 3
    thresholds = [args[2] for _sql, args in failure_updates]
    assert thresholds == [3, 3, 3]
    _, third_args = failure_updates[2]
    third_error_texts: object = third_args[1]
    assert isinstance(third_error_texts, list)
    assert "queue backend unavailable" in str(third_error_texts[0])

    auto_disabled = [
        ev
        for span in exporter.spans_named("cron fire")
        for ev in span.events
        if ev.name == "cron.auto_disabled"
    ]
    assert len(auto_disabled) == 1


# ── batched-enqueue failures are attributed per schedule, not per tick ─
#
# The policy preflights are advisory: a client enqueue can commit in the
# window between the preflight SELECT and the batched INSERT (the tick's
# transaction is read committed, so the INSERT's own statement snapshot
# sees the newly committed row).  The batched INSERT then violates
# ``jobs_singleton_uniq`` - and Postgres aborts the whole statement, not
# just the offending row.  The strike must land only on the schedule whose
# fire actually collided; unrelated schedules in the same tick must fire
# (or at worst keep their counters untouched), because their only defect
# was sharing a tick with a busy actor.  Three such ticks striking everyone
# is the auto-disable trap: every unrelated schedule in the fleet goes
# dark because one actor was busy.
#
# A transient infra failure of the batched INSERT (statement timeout,
# connection drop, server shutdown) is not a schedule defect at all and
# must not strike any schedule - the leader's transient handling retries
# the whole tick.


def _singleton_violation(actor: str) -> UniqueViolationError:
    """A faithful ``jobs_singleton_uniq`` violation as asyncpg surfaces it.

    The partial unique index is keyed on ``(actor)`` (see the initial
    migration), so Postgres' detail line names the colliding ACTOR - the
    one fact needed to attribute the violation to a plan without
    re-inserting anything.
    """
    exc = UniqueViolationError(
        'duplicate key value violates unique constraint "jobs_singleton_uniq"'
    )
    exc.constraint_name = "jobs_singleton_uniq"
    exc.detail = f"Key (actor)=({actor}) already exists."
    return exc


async def test_singleton_race_between_preflight_and_insert_strikes_only_the_racer() -> None:
    """One plan collides with a singleton blocker that commits between the
    preflight and the batched INSERT: the colliding schedule takes exactly
    one strike and the unrelated schedule in the same tick still fires -
    no tick-wide strike, no auto-disable of the healthy schedule, and the
    colliding fire is not enqueued."""
    racer_id = new_uuid()
    peer_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="busy_actor",
                next_fire_at=_NOW,
                schedule_id=racer_id,
            ),
            _make_schedule_row(
                actor="healthy_actor",
                next_fire_at=_NOW,
                schedule_id=peer_id,
            ),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="busy_actor"),
            _make_actor_config_row(actor="healthy_actor"),
        ],
    )
    settings = _cron_settings()

    from taskq.backend._protocol import EnqueueArgs, JobRow

    class _SingletonRacedBackend(InMemoryBackend):
        """First batched INSERT hits the newly-committed blocker; the retry
        (the survivors only) lands - the blocker persists for the tick."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._raced = False

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if not self._raced:
                self._raced = True
                raise _singleton_violation("busy_actor")
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    backend = _SingletonRacedBackend()

    fired = await _tick(
        conn,
        settings,
        backend,
        actor_policies={"busy_actor": ActorFirePolicy(singleton=True)},
    )

    assert fired == 1, (
        "the healthy schedule in the colliding tick must still fire - a busy "
        "singleton actor is not a defect of every schedule in the batch"
    )
    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1, "exactly one schedule takes a strike"
    _sql, args = failure_updates[0]
    assert args[0] == [racer_id], (
        f"the strike must land only on the colliding schedule, got {args[0]}"
    )
    error_texts: object = args[1]
    assert isinstance(error_texts, list)
    assert "jobs_singleton_uniq" in str(error_texts[0]), (
        "the strike must carry the real constraint name as the reason"
    )
    assert args[2] == settings.cron_auto_disable_threshold
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    _sql, success_args = success_updates[0]
    assert success_args[0] == [peer_id]
    assert not [j for j in backend._jobs.values() if j.actor == "busy_actor"], (
        "the colliding fire must not be enqueued - the client's job won the slot"
    )


async def test_transient_enqueue_failure_raises_without_striking_schedules() -> None:
    """A TimeoutError from the batched enqueue (statement timeout, conn
    blip) is PG weather, not a schedule defect: the tick re-raises for the
    leader's transient handling (retry next tick) and no schedule takes a
    strike - the caller's rollback discards the tick and no
    consecutive_failures bookkeeping may commit."""
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="timeout_actor", next_fire_at=_NOW),
        ],
        actor_config_rows=[_make_actor_config_row(actor="timeout_actor")],
    )
    settings = _cron_settings()

    from taskq.backend._protocol import EnqueueArgs, JobRow

    class _TimeoutBackend(InMemoryBackend):
        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            raise TimeoutError()

    with pytest.raises(TimeoutError):
        await _tick(conn, settings, _TimeoutBackend(clock=FakeClock(_NOW)))

    assert _failure_updates(conn) == [], (
        "a transient infra failure of the batched INSERT must not increment "
        "consecutive_failures - three seconds of PG weather would auto-disable "
        "every healthy schedule in the fleet"
    )
    assert _success_updates(conn) == []


async def test_unattributable_server_error_is_isolated_per_plan() -> None:
    """A non-transient error the tick cannot attribute from the error alone
    (no constraint violation, no detail) falls back to enqueuing each plan
    in its own savepoint, so the failure lands only on the plan that
    actually fails and the healthy plans in the same tick still fire."""
    racer_id = new_uuid()
    peer_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="defect_actor", next_fire_at=_NOW, schedule_id=racer_id),
            _make_schedule_row(actor="healthy_actor", next_fire_at=_NOW, schedule_id=peer_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="defect_actor"),
            _make_actor_config_row(actor="healthy_actor"),
        ],
    )
    settings = _cron_settings()

    from taskq.backend._protocol import EnqueueArgs, JobRow

    class _DefectBackend(InMemoryBackend):
        """Only the defect actor's rows fail (server-side, per plan)."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if any(a.actor == "defect_actor" for a in args_list):
                raise ValueError("payload defect: NUL in text")
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    backend = _DefectBackend()
    fired = await _tick(conn, settings, backend)

    assert fired == 1, "the plan without the defect must still fire"
    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1
    _sql, args = failure_updates[0]
    assert args[0] == [racer_id], f"only the actually-failing plan takes the strike, got {args[0]}"
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    _sql, success_args = success_updates[0]
    assert success_args[0] == [peer_id]


async def test_pkey_violation_strikes_only_the_colliding_row() -> None:
    """A ``jobs_pkey`` violation carries the collided id in its detail
    line: the plan minting that id is struck and the rest of the batch
    retries and fires."""
    racer_id = new_uuid()
    peer_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="collide_actor", next_fire_at=_NOW, schedule_id=racer_id),
            _make_schedule_row(actor="healthy_actor", next_fire_at=_NOW, schedule_id=peer_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="collide_actor"),
            _make_actor_config_row(actor="healthy_actor"),
        ],
    )
    settings = _cron_settings()

    from taskq.backend._protocol import EnqueueArgs, JobRow

    class _PkeyCollisionBackend(InMemoryBackend):
        """The first batched INSERT carries one already-committed id."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._collided: UUID | None = None

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if self._collided is None:
                self._collided = args_list[0].id
                exc = UniqueViolationError(
                    'duplicate key value violates unique constraint "jobs_pkey"'
                )
                exc.constraint_name = "jobs_pkey"
                exc.detail = f"Key (id)=({self._collided}) already exists."
                raise exc
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    backend = _PkeyCollisionBackend()
    fired = await _tick(conn, settings, backend)

    assert fired == 1, "only the colliding plan fails; its peer fires"
    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1
    _sql, args = failure_updates[0]
    assert args[0] == [racer_id]
    error_texts: object = args[1]
    assert isinstance(error_texts, list)
    assert "jobs_pkey" in str(error_texts[0])


# ── a transient error after strikes rolls back the strikes - and must
#    not have exported their telemetry ─────────────────────────────────
#
# A strike persists only if the tick's failures UPDATE executes and the
# caller's transaction commits.  A transient error from any later
# statement of the tick (the successes UPDATE here) re-raises correctly -
# zero strikes persist, the leader retries - and the strike spans are
# opened (and exported) at COMMIT time, not at strike time inside
# _strike_plans: a strike-time span claims schedule failures and
# auto-disables that the rollback erases.  Trace says schedule X auto-disabled; the DB row says
# enabled with count 0.  This pins the buffered emission: no failure
# span, no auto-disable event, no metric delta, unless all of the tick's
# SQL ran.


async def test_transient_after_strikes_emits_no_failure_telemetry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The batched enqueue strikes one plan (attributed singleton race),
    the survivors land, and then the successes UPDATE raises TimeoutError:
    the tick re-raises with zero persisted strikes and zero EXPORTED
    failure telemetry - no error span, no cron.auto_disabled event, no
    record_cron_failure delta."""
    from taskq.backend._protocol import EnqueueArgs, JobRow

    _, exporter = setup_tracer(monkeypatch)
    cron_failure_calls: list[tuple[str, int]] = []
    monkeypatch.setattr(
        cron_loop,
        "record_cron_failure",
        lambda sid, delta: cron_failure_calls.append((sid, delta)),
    )

    racer_id = new_uuid()
    peer_id = new_uuid()

    class _SuccessUpdateTransientConn(_FakeCronConn):
        """The successes UPDATE - the statement after the strikes were
        computed - dies with a transient error (server timeout)."""

        async def fetch(self, sql: str, *args: object) -> list[_FakeCronRecord]:
            if "last_fired_at = clock_timestamp()" in sql:
                raise TimeoutError("successes UPDATE timed out")
            return await super().fetch(sql, *args)

    class _RacedBackend(InMemoryBackend):
        """First batched INSERT hits the raced blocker; the survivors'
        retry lands."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._raced = False

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if not self._raced:
                self._raced = True
                raise _singleton_violation("telemetry_racer")
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    conn = _SuccessUpdateTransientConn(
        schedule_rows=[
            _make_schedule_row(actor="telemetry_racer", next_fire_at=_NOW, schedule_id=racer_id),
            _make_schedule_row(actor="telemetry_peer", next_fire_at=_NOW, schedule_id=peer_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="telemetry_racer"),
            _make_actor_config_row(actor="telemetry_peer"),
        ],
    )

    with pytest.raises(TimeoutError):
        await _tick(
            conn,
            _cron_settings(),
            _RacedBackend(),
            actor_policies={"telemetry_racer": ActorFirePolicy(singleton=True)},
        )

    assert _failure_updates(conn) == [], (
        "the failures UPDATE never ran - the transient re-raise must precede it"
    )
    assert cron_failure_calls == [], (
        "a strike the rollback erased must not move the cron failure counter"
    )
    error_spans = [
        s for s in exporter.spans_named("cron fire") if s.status.status_code == StatusCode.ERROR
    ]
    assert error_spans == [], (
        "failure spans were exported for strikes the transient rollback "
        "erased - telemetry must be emitted only after all of the tick's "
        "SQL has executed"
    )
    auto_disabled = [
        ev
        for s in exporter.spans_named("cron fire")
        for ev in (s.events or [])
        if ev.name == "cron.auto_disabled"
    ]
    assert auto_disabled == [], "no auto-disable event for a strike that never persisted"


async def test_operator_index_violation_is_not_attributed() -> None:
    """An operator-added non-partial unique index on (actor) raises the
    same ``Key (actor)=(x) already exists.`` detail shape as
    ``jobs_singleton_uniq`` - but a DIFFERENT constraint name.

    Attribution gated on the detail alone would strike the
    singleton-stamped plan of that actor (the only pending plan the
    stamp-verification finds) even though the violator was an unstamped
    row the operator's index - not TaskQ's - rejected: a wrong strike
    toward auto-disable for a schedule whose fire broke none of TaskQ's
    own constraints.  The gate on ``constraint_name`` sends anything but
    ``jobs_pkey`` / ``jobs_singleton_uniq`` down the per-plan fallback;
    here the raced collision clears before the per-plan retry (READ
    COMMITTED fresh snapshot), so both schedules fire and no strike is
    written."""
    from taskq.backend._protocol import EnqueueArgs, JobRow

    stamped_id = new_uuid()
    peer_id = new_uuid()

    class _OperatorIndexBackend(InMemoryBackend):
        """First batched INSERT violates an operator-added non-partial
        unique index on (actor): jobs_singleton_uniq's detail shape, a
        foreign constraint name."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._raised = False

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if not self._raised:
                self._raised = True
                exc = UniqueViolationError(
                    'duplicate key value violates unique constraint "jobs_actor_operator_uniq"'
                )
                exc.constraint_name = "jobs_actor_operator_uniq"
                exc.detail = "Key (actor)=(op_index_actor) already exists."
                raise exc
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="op_index_actor", next_fire_at=_NOW, schedule_id=stamped_id),
            _make_schedule_row(actor="op_index_peer", next_fire_at=_NOW, schedule_id=peer_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="op_index_actor"),
            _make_actor_config_row(actor="op_index_peer"),
        ],
    )

    fired = await _tick(
        conn,
        _cron_settings(),
        _OperatorIndexBackend(),
        actor_policies={"op_index_actor": ActorFirePolicy(singleton=True)},
    )

    assert fired == 2, (
        "an operator-index violation must not strike the singleton-stamped "
        "plan of the named actor - the per-plan fallback retried both and "
        "both landed"
    )
    assert _failure_updates(conn) == [], (
        "attribution from the detail line alone would have written a "
        "failure UPDATE striking the stamped schedule for a constraint "
        "TaskQ does not own"
    )
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    _sql, success_args = success_updates[0]
    assert success_args[0] == [stamped_id, peer_id]


# ── attribution failure modes: every unattributable shape falls back ──
#
# The unguarded bug class is the wrong-schedule strike: an error the parser
# cannot safely map to a plan is either attributed anyway (operator
# index, above) or never exercised with the shapes that actually reach
# the parser.  These close the remaining traps: an actor-named detail
# whose only pending plan is not singleton-stamped, and the three
# detail-line degenerate shapes (None, garbage, truncated).


async def test_actor_detail_without_singleton_stamp_falls_back() -> None:
    """``cols == "actor"`` naming a plan that is not singleton-stamped:
    the stamp-verification guard (the partial index only covers stamped
    rows) must find no offender, so the violation is unattributable -
    per-plan fallback, no wrong strike.

    Without actor_policies the plans carry no ``metadata["singleton"]``
    stamp at all, so a parser that trusted the detail line alone would
    strike the named actor's schedule for a violation its rows cannot
    have produced (jobs_singleton_uniq never covers unstamped rows)."""
    from taskq.backend._protocol import EnqueueArgs, JobRow

    named_id = new_uuid()
    peer_id = new_uuid()

    class _UnstampedActorBackend(InMemoryBackend):
        """Batched INSERT violates jobs_singleton_uniq (faithful
        constraint name) naming an actor whose pending plans are
        unstamped; the per-plan retries land."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._raised = False

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if not self._raised:
                self._raised = True
                raise _singleton_violation("unstamped_actor")
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="unstamped_actor", next_fire_at=_NOW, schedule_id=named_id),
            _make_schedule_row(actor="unstamped_peer", next_fire_at=_NOW, schedule_id=peer_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="unstamped_actor"),
            _make_actor_config_row(actor="unstamped_peer"),
        ],
    )

    fired = await _tick(conn, _cron_settings(), _UnstampedActorBackend())

    assert fired == 2, "the fallback retried both plans and both landed"
    assert _failure_updates(conn) == [], (
        "an actor-named detail whose only pending plan is unstamped must "
        "not strike it - jobs_singleton_uniq cannot have been violated by "
        "an unstamped row"
    )
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    _sql, success_args = success_updates[0]
    assert success_args[0] == [named_id, peer_id]


@pytest.mark.parametrize(
    "detail",
    [
        pytest.param(None, id="detail-none"),
        pytest.param("some garbage the server never sends", id="detail-garbage"),
        pytest.param(
            "Key (actor)=(aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            id="detail-truncated",
        ),
    ],
)
async def test_degenerate_detail_lines_fall_back(detail: str | None) -> None:
    """``UniqueViolationError`` with a detail that is None, garbage, or
    truncated (PG cuts long detail values - the tail `` already
    exists.`` is gone) is unparsable: per-plan fallback, no strike.

    The constraint name is faithful (``jobs_singleton_uniq``) so the
    constraint gate passes and only the detail parser stands between the
    violation and a wrong strike - every existing "unattributable" test
    used a ValueError that never reached the parser at all."""
    from taskq.backend._protocol import EnqueueArgs, JobRow

    stamped_id = new_uuid()
    peer_id = new_uuid()

    class _DegenerateDetailBackend(InMemoryBackend):
        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._raised = False

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if not self._raised:
                self._raised = True
                exc = UniqueViolationError(
                    'duplicate key value violates unique constraint "jobs_singleton_uniq"'
                )
                exc.constraint_name = "jobs_singleton_uniq"
                exc.detail = detail
                raise exc
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="degenerate_actor", next_fire_at=_NOW, schedule_id=stamped_id),
            _make_schedule_row(actor="degenerate_peer", next_fire_at=_NOW, schedule_id=peer_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="degenerate_actor"),
            _make_actor_config_row(actor="degenerate_peer"),
        ],
    )

    fired = await _tick(
        conn,
        _cron_settings(),
        _DegenerateDetailBackend(),
        actor_policies={"degenerate_actor": ActorFirePolicy(singleton=True)},
    )

    assert fired == 2, "an unparsable detail must not strike the stamped plan"
    assert _failure_updates(conn) == []


async def test_operator_index_column_detail_falls_back() -> None:
    """An operator-index-shaped detail naming a column TaskQ never keys
    on (``Key (tenant_id)=(x) already exists.``): neither the constraint
    gate nor the column parser can attribute it - per-plan fallback, no
    strike."""
    from taskq.backend._protocol import EnqueueArgs, JobRow

    tenant_id_: UUID = new_uuid()
    peer_id = new_uuid()

    class _TenantIndexBackend(InMemoryBackend):
        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._raised = False

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            if not self._raised:
                self._raised = True
                exc = UniqueViolationError(
                    'duplicate key value violates unique constraint "jobs_tenant_operator_uniq"'
                )
                exc.constraint_name = "jobs_tenant_operator_uniq"
                exc.detail = "Key (tenant_id)=(tenant-x) already exists."
                raise exc
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="tenant_actor", next_fire_at=_NOW, schedule_id=tenant_id_),
            _make_schedule_row(actor="tenant_peer", next_fire_at=_NOW, schedule_id=peer_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="tenant_actor"),
            _make_actor_config_row(actor="tenant_peer"),
        ],
    )

    fired = await _tick(conn, _cron_settings(), _TenantIndexBackend())

    assert fired == 2
    assert _failure_updates(conn) == []


# ── the retry loop terminates when the retry also violates ────────────
#
# Attribution strikes at least one plan per pass, so the loop is bounded
# by the batch size - but every existing fake succeeded on the retry.
# This pins the second-violation pass: two singleton actors raced
# externally, the first pass strikes actor A's plan, the survivors' retry
# violates for actor B, and the third pass lands the survivor.


async def test_second_violation_on_retry_strikes_both_and_exits() -> None:
    """Two externally-raced singleton actors in one batch: pass 1 strikes
    A, pass 2 (the survivors) strikes B, pass 3 lands the healthy peer -
    two strikes both persisted, survivors fire, loop exits."""
    from taskq.backend._protocol import EnqueueArgs, JobRow

    a_id = new_uuid()
    b_id = new_uuid()
    c_id = new_uuid()

    class _TwoRacedSingletonBackend(InMemoryBackend):
        """Each raced actor's rows violate exactly once, on whichever
        pass first carries them - A on pass 1, B on pass 2, C never."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))
            self._raised: set[str] = set()
            self.batch_calls = 0

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            self.batch_calls += 1
            actors = {a.actor for a in args_list}
            for actor in ("raced_a", "raced_b"):
                if actor in actors and actor not in self._raised:
                    self._raised.add(actor)
                    raise _singleton_violation(actor)
            return await super().enqueue_batch(
                args_list, connection=connection, enforce_max_pending=enforce_max_pending
            )

    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(actor="raced_a", next_fire_at=_NOW, schedule_id=a_id),
            _make_schedule_row(actor="raced_b", next_fire_at=_NOW, schedule_id=b_id),
            _make_schedule_row(actor="raced_healthy", next_fire_at=_NOW, schedule_id=c_id),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="raced_a"),
            _make_actor_config_row(actor="raced_b"),
            _make_actor_config_row(actor="raced_healthy"),
        ],
    )
    backend = _TwoRacedSingletonBackend()

    settings = _cron_settings()
    fired = await _tick(
        conn,
        settings,
        backend,
        actor_policies={
            "raced_a": ActorFirePolicy(singleton=True),
            "raced_b": ActorFirePolicy(singleton=True),
        },
    )

    assert fired == 1, "the never-raced survivor fires after both strikes"
    assert backend.batch_calls == 3, (
        f"the loop must take exactly three passes (violate A, violate B, "
        f"land C); took {backend.batch_calls} - an unbounded loop would hang "
        "the tick, and a single-pass fallback would strike all three"
    )
    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1, "one batched failures UPDATE carries both strikes"
    _sql, args = failure_updates[0]
    assert args[0] == [a_id, b_id], f"both raced schedules struck, in strike order; got {args[0]}"
    assert args[2] == settings.cron_auto_disable_threshold
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    _sql, success_args = success_updates[0]
    assert success_args[0] == [c_id]


# ── cancellation mid-savepoint ────────────────────────────────────────
#
# CancelledError is a BaseException: it passes through every ``except
# Exception`` in the enqueue path (neither TRANSIENT_PG_ERRORS retry
# semantics nor a per-schedule strike) - but it must still roll the
# batched enqueue back to its savepoint on the way out, leaving the
# caller's transaction (the thing the leader rolls back) intact, and
# with buffered emission it must export nothing.


async def test_cancelled_error_mid_savepoint_rolls_back_and_writes_no_strikes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation while the batched enqueue holds the savepoint open:
    the savepoint rolls back, the CancelledError propagates, zero
    strikes are written and zero failure telemetry exported."""
    import asyncio

    from taskq.backend._protocol import EnqueueArgs, JobRow

    _, exporter = setup_tracer(monkeypatch)
    cron_failure_calls: list[tuple[str, int]] = []
    monkeypatch.setattr(
        cron_loop,
        "record_cron_failure",
        lambda sid, delta: cron_failure_calls.append((sid, delta)),
    )

    entered = asyncio.Event()

    class _WedgeInsideSavepointBackend(InMemoryBackend):
        """The batched enqueue wedges after entering the savepoint -
        cancellation can only land inside it."""

        def __init__(self) -> None:
            super().__init__(clock=FakeClock(_NOW))

        async def enqueue_batch(
            self,
            args_list: list[EnqueueArgs],
            *,
            connection: object = None,
            enforce_max_pending: bool = True,
        ) -> list[JobRow]:
            entered.set()
            await asyncio.Event().wait()  # wedge until the test cancels
            raise AssertionError("unreachable: the wedge must be cancelled")

    class _RecordingTransaction(_FakeTransaction):
        """asyncpg-shaped nested-transaction double: records the
        savepoint begin/rollback order a real connection would issue
        (nested transaction on an in-transaction connection = SAVEPOINT;
        exception on exit = ROLLBACK TO SAVEPOINT, exception propagates)."""

        def __init__(self, log: list[str]) -> None:
            self._log = log

        async def __aenter__(self) -> None:
            self._log.append("savepoint-begin")
            return None

        async def __aexit__(self, *args: object) -> None:
            self._log.append("savepoint-rollback" if args[0] is not None else "savepoint-release")

    class _SavepointConn(_FakeCronConn):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(**kwargs)  # type: ignore[arg-type]  # Why: test-only double; kwargs are the _FakeCronConn constructor's.
            self.savepoint_log: list[str] = []

        def transaction(self) -> _RecordingTransaction:
            return _RecordingTransaction(self.savepoint_log)

    conn = _SavepointConn(
        schedule_rows=[
            _make_schedule_row(actor="cancel_actor", next_fire_at=_NOW),
        ],
        actor_config_rows=[_make_actor_config_row(actor="cancel_actor")],
    )

    task = asyncio.create_task(_tick(conn, _cron_settings(), _WedgeInsideSavepointBackend()))
    await entered.wait()  # the tick is wedged inside the savepoint
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert conn.savepoint_log == [
        "savepoint-begin",  # the caller-owned transaction (from _tick)
        "savepoint-begin",  # the batched enqueue's savepoint
        "savepoint-rollback",  # cancellation rolled back to the savepoint
        "savepoint-rollback",  # and the caller's transaction rolls back too
    ], (
        "cancellation must roll the savepoint back on its way out - the enqueue's partial write cannot survive in the caller's transaction"
    )
    assert _failure_updates(conn) == [], "a cancelled tick writes zero strikes"
    assert cron_failure_calls == [], "and exports no failure telemetry"
    error_spans = [
        s for s in exporter.spans_named("cron fire") if s.status.status_code == StatusCode.ERROR
    ]
    assert error_spans == []
    assert _success_updates(conn) == []


# ── the factory deadline's budget math ─────────────────────────────────
#
# The per-factory deadline is ``min(cron_payload_factory_timeout, what the
# tick has left of its whole-tick budget after the write reserve)``, measured
# against the tick's ABSOLUTE deadline on the loop clock rather than from the
# tick's own entry (see ``_grant_at``).  Any
# floor under that clamp lets each factory wait exceed the budget the tick
# actually has - and a batch of hung factories sums those floors past the
# leader's whole-tick ``asyncio.timeout``: the outer deadline wins, the
# tick's transaction rolls back every strike, and the identical batch is
# re-selected next tick.  A tick whose budget is spent must therefore
# fund no further factory wait (None), and the planning loop turns that
# into an immediate, named per-schedule failure.


def _grant_at(settings: WorkerSettings, elapsed_s: float) -> float | None:
    """The factory grant a tick that has spent *elapsed_s* of its budget gets.

    A standalone tick's deadline is its entry plus
    ``dispatcher_command_timeout``, so entry is time zero and the absolute
    deadline the tick hands the planner is the setting itself.
    """
    return cron_loop._factory_deadline(
        settings,
        tick_deadline_at=settings.dispatcher_command_timeout,
        now=elapsed_s,
    )


class TestFactoryDeadlineMath:
    """The clamp/reserve/exhaustion edges of the per-factory deadline."""

    def test_configured_budget_applies_when_the_tick_has_room(self) -> None:
        settings = _cron_settings(
            DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="2.0"
        )
        assert _grant_at(settings, 0.0) == 2.0

    def test_the_write_reserve_stays_unspent(self) -> None:
        settings = _cron_settings(
            DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="5.0"
        )
        # A fresh tick at the matching defaults: the clamp holds the 10%
        # write reserve back from the factory.
        assert _grant_at(settings, 0.0) == 4.5
        # Two seconds in, the clamp tracks what the tick actually has left.
        assert _grant_at(settings, 2.0) == 2.5

    def test_a_spent_tick_funds_no_factory_wait(self) -> None:
        settings = _cron_settings(
            DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="5.0"
        )
        assert _grant_at(settings, 4.5) is None, (
            "a tick at the edge of its funded budget must not grant even a "
            "minimal wait - per-factory floors are what sum a hung batch "
            "past the whole-tick deadline"
        )
        assert _grant_at(settings, 100.0) is None

    def test_a_leftover_below_the_minimum_fundable_grant_funds_no_wait(self) -> None:
        """A micro-grant is a lottery ticket, not a budget: factories faster
        than it fire, factories slower than it take a manufactured
        ``TimeoutError`` strike.  At the defaults the threshold is a
        quarter of the 4.5s funded budget (1.125s)."""
        settings = _cron_settings(
            DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="5.0"
        )
        # 0.5s left of the funded budget: below the 1.125s threshold.
        assert _grant_at(settings, 4.0) is None, (
            "a leftover too small to honour the declared factory scale must "
            "fund no call - granting it strikes, via a plain TimeoutError, "
            "any factory slower than itself: evidence manufactured against "
            "a schedule whose only defect was planning behind a monopolizer"
        )
        # Exactly at the threshold: fundable (>=, not >).
        assert _grant_at(settings, 3.375) == 1.125
        # Above it: the leftover is the grant, as before.
        assert _grant_at(settings, 3.0) == 1.5

    def test_a_tight_factory_budget_needs_only_its_full_declared_grant(self) -> None:
        """The threshold is capped by the configured timeout: a fleet whose
        factories are declared fast (timeout well under a quarter of the
        funded budget) must not be starved of every grant: its rule is
        "call a factory only with its FULL declared budget", never a
        partial one."""
        settings = _cron_settings(
            DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="0.5"
        )
        # 0.4s left: a partial grant below the declared 0.5s budget,
        # refused (a 0.45s factory would strike on it).
        assert _grant_at(settings, 4.1) is None
        # 0.5s left: the full declared budget fits, granted.
        assert _grant_at(settings, 4.0) == 0.5
        # Room to spare: the configured budget is the grant, floor or no
        # floor.
        assert _grant_at(settings, 0.0) == 0.5

    def test_a_tiny_tick_still_funds_its_first_factory(self) -> None:
        """At the smallest whole-tick deadline the funded budget is 0.9s and
        the threshold 0.225s (capped by a 1.0s configured timeout): a fresh
        tick always funds its first factory, and the monopolizer-scale
        leftover the review reproduced (0.077s) funds nothing."""
        settings = _cron_settings(
            DISPATCHER_COMMAND_TIMEOUT="1.0", CRON_PAYLOAD_FACTORY_TIMEOUT="1.0"
        )
        assert _grant_at(settings, 0.0) == pytest.approx(0.9)
        # 0.077s left, the review's micro-grant: refused.
        assert _grant_at(settings, 0.823) is None
        # 0.3s left: above the 0.225s threshold, granted.
        assert _grant_at(settings, 0.6) == pytest.approx(0.3)


class TestSkipWalkSlice:
    """The skip-walk slice is a share of what is LEFT of the tick deadline."""

    def test_the_slice_is_a_share_of_the_remaining_deadline(self) -> None:
        # A standalone tick owns its whole 5.0s configured budget: the slice is
        # unchanged from the pre-deadline behaviour (0.1 x 5.0).
        assert cron_loop._skip_walk_slice(tick_deadline_at=5.0, now=0.0) == pytest.approx(0.5)
        # A tick entered two seconds late walks with 0.1 x the 3.0s it has
        # left, not the configured slice: the walk must not outlive the
        # deadline it is counting for.
        assert cron_loop._skip_walk_slice(tick_deadline_at=5.0, now=2.0) == pytest.approx(0.3)

    def test_a_spent_deadline_leaves_no_walk_slice(self) -> None:
        assert cron_loop._skip_walk_slice(tick_deadline_at=5.0, now=5.0) == 0.0
        assert cron_loop._skip_walk_slice(tick_deadline_at=5.0, now=9.0) == 0.0


async def test_a_skip_walk_preserves_the_write_reserve_after_earlier_tick_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Earlier tick work must not leave a walk spending the write reserve."""
    fake_time = _SteppableClock(100.0)
    monkeypatch.setattr(cron_loop, "_loop_clock", fake_time)
    settings = _cron_settings()
    write_reserve = settings.dispatcher_command_timeout * cron_loop._TICK_WRITE_RESERVE_FRACTION
    tick_deadline_at = fake_time() + write_reserve + 0.125

    def _next_fire(
        cron_expr: str,
        timezone_name: str,
        after: datetime,
        dst_strategy: str = "skip",
    ) -> list[datetime]:
        if after < _NOW:
            fake_time.advance(0.0625)
        return [after + timedelta(hours=1)]

    monkeypatch.setattr(cron_loop, "compute_next_fire_after", _next_fire)
    row = _make_schedule_row(
        actor="deadline_bounded_walk_actor",
        cron_expr="0 * * * *",
        next_fire_at=_NOW - timedelta(days=1),
    )

    plan = await cron_loop._plan_fire(
        row,
        _NOW,
        settings,
        {
            "deadline_bounded_walk_actor": cron_loop._ActorConfig(
                queue="default", max_attempts=3, retry_kind="transient"
            )
        },
        tick_deadline_at=tick_deadline_at,
        walk_budget=cron_loop._SkipWalkBudget(0.5),
    )

    assert plan.skipped_slots_partial
    assert plan.skipped_slots > 0
    assert fake_time() <= tick_deadline_at - write_reserve, (
        "the walk reused the allowance sized before earlier tick work or spent "
        "the reserve required by the tick's writes and COMMIT"
    )


# ── the tick's budget is measured against the leader's deadline ──────
#
# The leader's iteration arms its tick scope AT an absolute instant on the
# loop clock and passes that instant in.  Time the iteration spent before the
# tick (the deferred conn.reset() repair) is therefore already charged to the
# factory grant: a tick that dated itself from its own entry would hand out a
# grant that outlives the leader's asyncio.timeout_at, and that cancellation
# rolls back every healthy peer and strike planned beside the factory.


async def test_a_tick_entering_late_grants_only_what_is_left_of_its_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A grant is sized from the tick's absolute deadline, not from its entry.

    Entry is the only moment a tick can read its own clock, so a tick whose
    iteration already spent time before it must see the remainder: 3.0s left of
    a 5.0s iteration funds 2.5s of factory after the write reserve, not 4.5s.
    """
    granted: list[float | None] = []

    async def _recording_resolver(
        row: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        granted.append(timeout_s)
        return {}

    monkeypatch.setattr(cron_loop, "resolve_payload", _recording_resolver)
    fake_time = _SteppableClock(100.0)
    monkeypatch.setattr(cron_loop, "_loop_clock", fake_time)

    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="late_entry_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
            )
        ],
        actor_config_rows=[_make_actor_config_row(actor="late_entry_actor")],
    )
    settings = _cron_settings(DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="5.0")
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    fired = await _tick(conn, settings, backend, tick_deadline_at=fake_time() + 3.0)

    assert fired == 1
    assert granted == [pytest.approx(2.5)], (
        "the factory was granted a wait sized from the tick's own entry (4.5s) "
        "instead of from the deadline the leader handed it: 1.5s of the "
        "iteration was already spent before the tick ran, and a grant that "
        "ignores it holds the cron advisory lock past the leader's "
        "asyncio.timeout_at, which cancels - and rolls back - the whole tick"
    )


async def test_a_tick_entering_below_the_fundable_minimum_defers_without_striking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A late entry that leaves too little for a fundable grant defers.

    The factory never ran, so there is no evidence against the schedule: it
    must take the one-cadence suppression (no strike, no failure UPDATE), the
    same outcome a tick whose budget a neighbour consumed gets.
    """
    called: list[str | None] = []

    async def _recording_resolver(
        row: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        called.append(timeout_s)
        return {}

    monkeypatch.setattr(cron_loop, "resolve_payload", _recording_resolver)
    fake_time = _SteppableClock(100.0)
    monkeypatch.setattr(cron_loop, "_loop_clock", fake_time)

    schedule_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="starved_entry_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                schedule_id=schedule_id,
            )
        ],
        actor_config_rows=[_make_actor_config_row(actor="starved_entry_actor")],
    )
    settings = _cron_settings(DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="5.0")
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    # 1.5s left of the iteration: 1.0s after the write reserve, below the
    # 1.125s minimum fundable grant of a 5.0s tick.
    fired = await _tick(conn, settings, backend, tick_deadline_at=fake_time() + 1.5)

    assert fired == 0
    assert called == [], "the factory must never run without a fundable grant"
    assert _failure_updates(conn) == [], (
        "a factory that never ran is no evidence against the schedule: the "
        "late entry must defer it, never strike it"
    )
    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    assert suppression_updates[0][1][0] == [schedule_id]


async def test_a_standalone_tick_grants_the_full_configured_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller that owns no enclosing scope gets the whole setting.

    ``tick_cron`` without ``tick_deadline_at`` (an admin script, a test, any
    pre-plumbing caller) synthesizes its own deadline one
    ``dispatcher_command_timeout`` out, so its factory grant is exactly the
    clamp a fresh tick always had.
    """
    granted: list[float | None] = []

    async def _recording_resolver(
        row: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        granted.append(timeout_s)
        return {}

    monkeypatch.setattr(cron_loop, "resolve_payload", _recording_resolver)
    fake_time = _SteppableClock(100.0)
    monkeypatch.setattr(cron_loop, "_loop_clock", fake_time)

    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="standalone_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
            )
        ],
        actor_config_rows=[_make_actor_config_row(actor="standalone_actor")],
    )
    settings = _cron_settings(DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="5.0")
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    fired = await _tick(conn, settings, backend, tick_deadline_at=None)

    assert fired == 1
    assert granted == [pytest.approx(4.5)], (
        "a standalone tick lost part of its configured budget: with no "
        "enclosing scope the deadline is entry + dispatcher_command_timeout, "
        "which funds min(cron_payload_factory_timeout, 0.9 x 5.0) = 4.5s"
    )


# ── tick-budget exhaustion defers the schedule instead of striking it ──
#
# The funded factory budget is first-come: a schedule whose factory
# consumed the whole grant (it ran, it timed out, it struck) leaves
# nothing for the factory-backed schedules after it in next_fire_at
# order.  Those schedules' factories never ran.  Striking them was the defect:
# the failure UPDATE never advances next_fire_at, so the identical batch
# returned in the identical order every tick and healthy schedules rode
# a hung neighbour's strikes to auto-disable.  The boundary is crisp:
# a factory that ran and raised strikes (its own evidence); a factory
# the tick could not fund is deferred: next_fire_at advances one leader
# cadence (not the next cron slot: the slot is still owed, only its
# funding was missing), consecutive_failures and last_fire_error are
# untouched, and the schedule retries on the very next tick.


def _suppression_updates(
    conn: _FakeCronConn,
) -> list[tuple[str, tuple[object, ...]]]:
    """The recorded suppression-branch UPDATEs, identified by their SET
    spelling (the success UPDATE begins its SET with ``last_fired_at``)."""
    return [(sql, args) for sql, args in conn.fetch_calls if "SET next_fire_at = CASE" in sql]


class _SteppableClock:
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


async def test_budget_exhausted_factory_schedule_is_deferred_not_struck(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A factory that consumes its whole grant legitimately, and fires,
    leaves nothing for the next factory-backed schedule in next_fire_at
    order; that schedule rides the suppression UPDATE (next_fire_at + one
    leader cadence, nothing else): no failure UPDATE carries it, no
    failure span is exported for it, its factory is never called."""
    _, exporter = setup_tracer(monkeypatch)

    fired_id = new_uuid()
    deferred_id = new_uuid()
    # The deferred schedule's owed slot is 10:00:30 on an hourly expr, so
    # a skip-to-next-slot regression would write 11:00.  The contract is
    # the one-cadence retry at _NOW + 1s.
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="full_grant_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._full_grant_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                schedule_id=fired_id,
            ),
            _make_schedule_row(
                actor="deferred_factory_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 30, tzinfo=UTC),
                schedule_id=deferred_id,
            ),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="full_grant_actor"),
            _make_actor_config_row(actor="deferred_factory_actor"),
        ],
    )
    settings = _cron_settings()  # 5.0s whole tick → 4.5s funded
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    fake_time = _SteppableClock(100.0)
    resolver_calls: list[str | None] = []

    async def _grant_consuming_resolver(
        row: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        """Stand-in for resolve_payload: the full-grant factory consumes
        exactly its granted deadline of the tick's elapsed budget and
        succeeds; no other factory is reached in this tick."""
        assert isinstance(row, _FakeCronRecord)
        resolver_calls.append(row["payload_factory"])
        fake_time.advance(timeout_s or 0.0)
        return {}

    monkeypatch.setattr(cron_loop, "resolve_payload", _grant_consuming_resolver)
    monkeypatch.setattr(cron_loop, "_loop_clock", fake_time)

    import structlog.testing

    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, settings, backend)

    assert fired == 1, "the full-grant schedule fires; the deferred slot is not a fire"
    assert resolver_calls == ["tests.test_cron_loop._full_grant_unit_factory"], (
        "the deferred schedule's factory must never be called - there was "
        "no funded wait left to grant it"
    )
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    assert success_updates[0][1][0] == [fired_id], (
        "only the full-grant schedule advanced as a success"
    )

    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1, (
        "the never-funded schedule must ride the suppression UPDATE - the "
        "one branch that advances next_fire_at without touching failure "
        "accounting"
    )
    _, args = suppression_updates[0]
    assert args[0] == [deferred_id]
    next_fires: object = args[1]
    assert isinstance(next_fires, list)
    assert next_fires[0] == _NOW + timedelta(seconds=1.0), (
        "the deferral advance is ONE leader cadence, not the schedule's "
        "next cron slot - the owed slot is still landable, only its "
        "funding was missing, so skipping to 11:00 would drop a healthy "
        f"schedule's fire because a neighbour hogged the budget; got {next_fires[0]}"
    )

    assert _failure_updates(conn) == [], (
        "a factory that never ran is no evidence against the schedule - "
        "the strike path must stay reserved for factories that ran"
    )
    error_spans = [
        s for s in exporter.spans_named("cron fire") if s.status.status_code == StatusCode.ERROR
    ]
    assert error_spans == [], "no failure claim may be exported for a deferral"

    deferred_events = [
        e
        for e in captured
        if e["event"] == "cron-fire-budget-deferred" and e.get("schedule_id") == str(deferred_id)
    ]
    assert len(deferred_events) == 1, (
        "the deferral must leave a named log trail - an operator seeing it "
        "every tick knows a neighbour is eating the tick's factory budget"
    )
    assert deferred_events[0]["log_level"] == "info"
    assert not [e for e in captured if e["event"] == "cron fire failed"], (
        "the deferred schedule must not be logged as a failure"
    )


async def test_one_hung_factory_strikes_itself_and_defers_its_healthy_factory_peer() -> None:
    """The shape against the REAL resolver at the smallest real
    budget: one due schedule whose factory hangs consumes the tick's
    whole funded budget, so the healthy factory-backed schedule after it
    in next_fire_at order is deferred, while the hung one takes its own
    named strike and stays un-advanced at the front of the order."""
    hung_id = new_uuid()
    peer_id = new_uuid()
    settings = _cron_settings(
        DISPATCHER_COMMAND_TIMEOUT="1.0", CRON_PAYLOAD_FACTORY_TIMEOUT="1.0"
    )  # funded budget: 0.9s
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="hung_unit_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._hung_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                schedule_id=hung_id,
            ),
            _make_schedule_row(
                actor="healthy_unit_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 30, tzinfo=UTC),
                schedule_id=peer_id,
            ),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="hung_unit_actor"),
            _make_actor_config_row(actor="healthy_unit_actor"),
        ],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    fired = await _tick(conn, settings, backend)

    assert fired == 0, "the hung schedule fails, the healthy one defers - nothing fires"

    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1
    _, failure_args = failure_updates[0]
    assert failure_args[0] == [hung_id], "only the schedule whose factory RAN is struck"
    assert failure_args[2] == settings.cron_auto_disable_threshold
    error_texts: object = failure_args[1]
    assert isinstance(error_texts, list)
    error_text = str(error_texts[0])
    assert "_hung_unit_factory" in error_text, (
        "the strike must name the factory that hung - the dotted path is "
        "the only thing that distinguishes it from every other schedule"
    )
    granted_match = re.search(r"timed out after (\d+(?:\.\d+)?)s", error_text)
    assert granted_match is not None, (
        f"the strike must name the effective deadline; got {error_text!r}"
    )
    assert float(granted_match.group(1)) == pytest.approx(0.9, abs=0.1), (
        "the strike must name the EFFECTIVE granted deadline - the funded "
        "clamp (whole-tick x 0.9 minus elapsed), not the configured 1.0s - "
        f"so an operator reads which budget fired; got {error_text!r}"
    )

    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    _, suppression_args = suppression_updates[0]
    assert suppression_args[0] == [peer_id], (
        "the healthy factory-backed schedule AFTER the hung one must be "
        "deferred, not struck - its factory was never called"
    )
    peer_next_fires: object = suppression_args[1]
    assert isinstance(peer_next_fires, list)
    assert peer_next_fires[0] == _NOW + timedelta(seconds=1.0)

    assert _success_updates(conn) == []


async def test_a_slow_successful_monopolizer_defers_its_peer_instead_of_striking_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The review shape against the REAL resolver at the smallest
    real budget: a monopolizing factory that consumes most of the funded
    budget and SUCCEEDS (0.70s of 0.9s) leaves only a micro-grant for the
    healthy factory-backed peer behind it.  The peer must be DEFERRED,
    its factory never called, not struck with a manufactured timeout: a
    slow-SUCCESSFUL monopolizer never strikes, never auto-disables and
    never frees the budget, so a strike here marched the peer to
    auto-disable in three ticks with nothing to stop the march."""
    monopolizer_id = new_uuid()
    peer_id = new_uuid()
    settings = _cron_settings(
        DISPATCHER_COMMAND_TIMEOUT="1.0", CRON_PAYLOAD_FACTORY_TIMEOUT="1.0"
    )  # funded 0.9s, minimum fundable grant 0.225s
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="slow_monopolizer_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._slow_monopolizer_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                schedule_id=monopolizer_id,
            ),
            _make_schedule_row(
                actor="marched_peer_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._marched_peer_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 30, tzinfo=UTC),
                schedule_id=peer_id,
            ),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="slow_monopolizer_actor"),
            _make_actor_config_row(actor="marched_peer_actor"),
        ],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    _MARCHED_PEER_FACTORY_CALLS.clear()
    deferral_actors: list[str] = []
    monkeypatch.setattr(cron_loop, "record_cron_budget_deferral", deferral_actors.append)

    fired = await _tick(conn, settings, backend)

    assert fired == 1, "the monopolizer SUCCEEDS - it fires; that is what makes it never drain"
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    assert success_updates[0][1][0] == [monopolizer_id], (
        "the monopolizer's fire is the tick's one success"
    )

    assert _failure_updates(conn) == [], (
        "a micro-grant is a lottery ticket, not a budget: granted the "
        "~0.2s leftover, the peer's 0.30s factory was cut by wait_for into "
        "a plain TimeoutError - a STRIKE with a manufactured 'timed out "
        "after 0.2s' reason, evidence against a schedule whose only defect "
        "was planning behind a slow neighbour.  The monopolizer never "
        "strikes and never frees the budget, so that strike marched the "
        "peer to auto-disable in three ticks"
    )
    assert _MARCHED_PEER_FACTORY_CALLS == [], (
        "the peer's factory must never be called on a leftover below the "
        "minimum fundable grant - there was no grant that could honour it"
    )

    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    _, suppression_args = suppression_updates[0]
    assert suppression_args[0] == [peer_id]
    peer_next_fires: object = suppression_args[1]
    assert isinstance(peer_next_fires, list)
    assert peer_next_fires[0] == _NOW + timedelta(seconds=1.0)
    assert deferral_actors == ["marched_peer_actor"], (
        "each deferral must record the taskq.cron.budget_deferrals counter "
        "under the starving schedule's actor - the sustained-rate signal "
        "that exposes a monopolizer no strike will ever name"
    )


async def test_the_march_arc_defers_the_peer_quietly_until_the_operator_knob_frees_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The full slow-monopolizer arc, and the operator lever that ends it.
    Through three ticks the monopolizer SUCCEEDS every time (its factory
    fits its grant) and the peer defers every tick, never struck, never
    auto-disabled, one budget_deferrals count per tick: the quiet-
    starvation shape the counter exists to expose.  Then the operator
    tightens TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT below the monopolizer's
    real duration: that same tick the monopolizer takes its first strike
    (the knob's intended consequence: its drain begins) while the peer
    is funded a 0.4s grant and fires."""
    monopolizer_id = new_uuid()
    peer_id = new_uuid()
    # 1.0s whole tick → 0.9s funded; monopolizer duration 0.70, peer 0.30.
    march_settings = _cron_settings(
        DISPATCHER_COMMAND_TIMEOUT="1.0", CRON_PAYLOAD_FACTORY_TIMEOUT="1.0"
    )
    # The fairness lever: declared budget 0.5s < the monopolizer's 0.70s.
    knob_settings = _cron_settings(
        DISPATCHER_COMMAND_TIMEOUT="1.0", CRON_PAYLOAD_FACTORY_TIMEOUT="0.5"
    )

    fake_time = _SteppableClock(100.0)
    granted: list[float | None] = []
    durations = {
        "tests.test_cron_loop._knob_monopolizer_factory": 0.70,
        "tests.test_cron_loop._knob_peer_factory": 0.30,
    }

    async def _duration_resolver(
        row: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        """Stand-in for resolve_payload with per-factory DURATIONS: a
        factory consumes exactly its duration and returns when the grant
        covers it; under a grant too small it consumes the grant and
        raises the resolver's own timeout shape (what wait_for does)."""
        assert isinstance(row, _FakeCronRecord)
        factory = row["payload_factory"]
        assert isinstance(factory, str)
        duration = durations[factory]
        granted.append(timeout_s)
        if timeout_s is not None and duration > timeout_s:
            fake_time.advance(timeout_s)
            raise TimeoutError(f"cron payload factory {factory!r} timed out after {timeout_s:g}s")
        fake_time.advance(duration)
        return {}

    monkeypatch.setattr(cron_loop, "resolve_payload", _duration_resolver)
    monkeypatch.setattr(cron_loop, "_loop_clock", fake_time)
    deferral_actors: list[str] = []
    monkeypatch.setattr(cron_loop, "record_cron_budget_deferral", deferral_actors.append)

    backend = InMemoryBackend(clock=FakeClock(_NOW))
    actor_rows = [
        _make_actor_config_row(actor="knob_monopolizer_actor"),
        _make_actor_config_row(actor="knob_peer_actor"),
    ]

    def _rows() -> list[_FakeCronRecord]:
        # The monopolizer stays due at the front of the order (an
        # at-cadence or catch-up-crawl shape): its next_fire_at is always
        # older than the peer's owed slot.
        return [
            _make_schedule_row(
                actor="knob_monopolizer_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._knob_monopolizer_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                schedule_id=monopolizer_id,
            ),
            _make_schedule_row(
                actor="knob_peer_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._knob_peer_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 30, tzinfo=UTC),
                schedule_id=peer_id,
            ),
        ]

    for tick_no in range(3):
        conn = _FakeCronConn(schedule_rows=_rows(), actor_config_rows=actor_rows)
        fired = await _tick(conn, settings=march_settings, backend=backend)

        assert fired == 1, (
            f"tick {tick_no + 1}: the slow monopolizer SUCCEEDS every tick - "
            "that is exactly what makes it never drain"
        )
        assert _failure_updates(conn) == [], (
            f"tick {tick_no + 1}: nobody may strike - the unguarded march put "
            "the peer in this UPDATE with a manufactured micro-grant timeout "
            "and auto-disabled it on tick 3"
        )
        suppression_updates = _suppression_updates(conn)
        assert len(suppression_updates) == 1
        assert suppression_updates[0][1][0] == [peer_id], (
            f"tick {tick_no + 1}: the peer defers, unstruck, unfired"
        )
        success_ids = _success_updates(conn)[0][1][0]
        assert success_ids == [monopolizer_id]

    assert deferral_actors == ["knob_peer_actor"] * 3, (
        "one budget_deferrals count per deferred tick, under the starving "
        "schedule's actor - three ticks of quiet starvation are three "
        "counts an operator can alert on"
    )

    # The operator lever: declared budget 0.5s, below the monopolizer's
    # 0.70s real duration.  Same rows, same durations: only the setting
    # changed.
    conn = _FakeCronConn(schedule_rows=_rows(), actor_config_rows=actor_rows)
    fired = await _tick(conn, settings=knob_settings, backend=backend)

    assert fired == 1, (
        "the PEER is the tick's one fire - the monopolizer's first strike begins its drain"
    )
    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1
    _, failure_args = failure_updates[0]
    assert failure_args[0] == [monopolizer_id], (
        "the knob's intended consequence: a factory slower than the "
        "declared budget takes the strike it has earned"
    )
    assert failure_args[2] == knob_settings.cron_auto_disable_threshold
    success_ids = _success_updates(conn)[0][1][0]
    assert success_ids == [peer_id], "the starved peer fires the very tick the knob tightens"
    assert granted[-1] == pytest.approx(0.4), (
        "the peer's grant under the knob is min(configured 0.5, remaining "
        "0.4) - above the 0.225s minimum fundable grant, so the 0.30s "
        "factory fits it"
    )
    assert _suppression_updates(conn) == []


async def test_healthy_factory_peer_survives_the_hung_neighbours_drain_and_fires_when_budget_frees(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The full arc, tick by tick: through three hang-ticks the
    monopolizer accumulates ITS own strikes (auto-disable flips on the
    third) while the healthy factory-backed peer behind it is deferred
    every tick and never struck; the tick the monopolizer is gone the
    peer's factory is funded at the full clamp and it fires."""
    hung_id = new_uuid()
    peer_id = new_uuid()
    settings = _cron_settings()  # 5.0s whole tick → 4.5s funded, 3-strike threshold

    fake_time = _SteppableClock(100.0)
    granted: list[float | None] = []

    async def _grant_consuming_resolver(
        row: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        """Stand-in for resolve_payload: a factory whose call outlives its
        granted deadline consumes exactly that grant of the tick's
        elapsed budget and raises the resolver's own timeout shape; a
        healthy factory returns instantly."""
        assert isinstance(row, _FakeCronRecord)
        factory = row["payload_factory"]
        granted.append(timeout_s)
        if factory == "tests.test_cron_loop._never_resolves_unit":
            assert timeout_s is not None
            fake_time.advance(timeout_s)
            raise TimeoutError(f"cron payload factory {factory!r} timed out after {timeout_s:g}s")
        return {}

    monkeypatch.setattr(cron_loop, "resolve_payload", _grant_consuming_resolver)
    monkeypatch.setattr(cron_loop, "_loop_clock", fake_time)

    backend = InMemoryBackend(clock=FakeClock(_NOW))

    def _rows_for_tick(hung_consecutive: int, include_hung: bool) -> list[_FakeCronRecord]:
        rows = []
        if include_hung:
            # Strikes never advance next_fire_at: the monopolizer stays
            # due at the front of the order every tick until disabled.
            rows.append(
                _make_schedule_row(
                    actor="drain_hung_actor",
                    cron_expr="0 * * * *",
                    payload_factory="tests.test_cron_loop._never_resolves_unit",
                    consecutive_failures=hung_consecutive,
                    next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                    schedule_id=hung_id,
                )
            )
        rows.append(
            _make_schedule_row(
                actor="drain_peer_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 30, tzinfo=UTC),
                schedule_id=peer_id,
            )
        )
        return rows

    actor_rows = [
        _make_actor_config_row(actor="drain_hung_actor"),
        _make_actor_config_row(actor="drain_peer_actor"),
    ]

    for tick_no in range(3):
        conn = _FakeCronConn(
            schedule_rows=_rows_for_tick(tick_no, include_hung=True),
            actor_config_rows=actor_rows,
        )
        with structlog.testing.capture_logs() as tick_logs:
            await _tick(conn, settings, backend)

        failure_updates = _failure_updates(conn)
        assert len(failure_updates) == 1, (
            f"tick {tick_no + 1}: exactly the monopolizer may be struck"
        )
        _, failure_args = failure_updates[0]
        assert failure_args[0] == [hung_id]
        assert failure_args[2] == settings.cron_auto_disable_threshold
        expected_event = "cron schedule auto-disabled" if tick_no + 1 == 3 else "cron fire failed"
        strike_logs = [e for e in tick_logs if e.get("event") == expected_event]
        assert len(strike_logs) == 1, (
            f"tick {tick_no + 1}: expected {expected_event!r}; saw {tick_logs}"
        )
        assert strike_logs[0]["consecutive_failures"] == tick_no + 1

        suppression_updates = _suppression_updates(conn)
        assert len(suppression_updates) == 1
        _, suppression_args = suppression_updates[0]
        assert suppression_args[0] == [peer_id], (
            f"tick {tick_no + 1}: the healthy peer is deferred every "
            "hang-tick - suppressed, never struck"
        )
        assert _success_updates(conn) == []

    # The monopolizer is disabled: the next tick's batch holds only the
    # peer, whose factory is funded at the full clamp and fires.
    conn = _FakeCronConn(
        schedule_rows=_rows_for_tick(3, include_hung=False),
        actor_config_rows=actor_rows,
    )
    fired = await _tick(conn, settings, backend)

    assert fired == 1, "the deferred schedule fires the very tick the budget frees"
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    assert success_updates[0][1][0] == [peer_id]
    assert _failure_updates(conn) == []
    assert _suppression_updates(conn) == []
    assert granted[-1] == pytest.approx(4.5), (
        "with the monopolizer gone the peer's factory is granted the full "
        "clamp - min(cron_payload_factory_timeout, remaining funded "
        "budget); a fairness cap below the configured deadline would have "
        "shrunk this grant and struck a factory that fits comfortably"
    )


async def _hung_unit_factory() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Payload factory (dotted-path resolvable) that never returns in
    time: the resolver's per-factory wait_for is what cuts it."""
    await asyncio.sleep(30)
    return {}


def _fast_unit_factory() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Payload factory that returns instantly: the healthy peer shape."""
    return {}


_MARCHED_PEER_FACTORY_CALLS: list[float] = []
"""Call log of _marched_peer_unit_factory: module scope because the
factory is reached only via its dotted path; the test that consumes it
clears and reads it around one awaited tick (the _HANG_STATE convention
in the integration tier)."""


async def _slow_monopolizer_unit_factory() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Payload factory that consumes most of the smallest funded budget
    (0.70s of 0.9s) and SUCCEEDS: the slow-successful monopolizer that
    never strikes, never auto-disables and never frees the budget."""
    await asyncio.sleep(0.70)
    return {}


async def _marched_peer_unit_factory() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]  # Why: resolved at runtime via its dotted path (payload_factory), never imported; pyright cannot see the string reference.
    """Payload factory needing 0.30s: fits any fundable grant at the
    smallest budget, but never the micro-grant a monopolizer leaves."""
    _MARCHED_PEER_FACTORY_CALLS.append(asyncio.get_running_loop().time())
    await asyncio.sleep(0.30)
    return {}


# ── the commit-gate fallback is loud ───────────────────────────────────
#
# A connection that cannot carry the gate's session-scoped LISTEN (a
# transaction-pooling proxy shape) gets its telemetry emitted inline -
# pre-commit precision lost.  That degradation must be a named warning:
# emitted silently, telemetry that can describe an uncommitted
# transaction is indistinguishable from the commit-gated kind, and a
# failure has come to look exactly like a success.


class _GatelessCronConn(_FakeCronConn):
    """A connection that cannot carry the commit gate's LISTEN: the server
    pid reads fine but listener registration fails, the shape a
    transaction-pooling proxy in front of Postgres presents."""

    def get_server_pid(self) -> int:
        # Implausible backend pid: the armed-emission map is keyed by pid
        # and shares this process with real-PG tests, so the fake must not
        # collide with a real session's entry.
        return 2**30

    async def remove_listener(self, *_args: object) -> None:
        return None

    async def add_listener(self, *_args: object) -> None:
        raise InterfaceError("cannot LISTEN through a transaction-pooling proxy")


async def test_commit_gate_fallback_warns_and_still_emits_inline() -> None:
    """add_listener raising InterfaceError: the tick still fires, the
    fallback logs one warning naming the cause, and the tick's own
    telemetry is still emitted (inline) rather than lost."""
    import structlog.testing

    row = _make_schedule_row(actor="gateless_actor", next_fire_at=_NOW)
    conn = _GatelessCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="gateless_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, _cron_settings(), backend)

    assert fired == 1
    fallback_warnings = [e for e in captured if e["event"] == "cron-commit-gate-unavailable"]
    assert len(fallback_warnings) == 1, (
        "the commit gate's failure must be a loud, named warning - a silent "
        "fallback makes telemetry that can describe an uncommitted "
        "transaction indistinguishable from the gated kind"
    )
    assert fallback_warnings[0]["log_level"] == "warning"
    assert "transaction-pooling proxy" in str(fallback_warnings[0].get("error", "")), (
        "the warning must name the cause"
    )
    assert len([e for e in captured if e["event"] == "cron fired"]) == 1, (
        "the tick's telemetry must still be emitted inline - losing the "
        "whole failure trail costs more than the commit-time precision the "
        "gate buys"
    )


# ── the failure-totals round trip is gated on telemetry being on ───────
#
# The per-tick per-actor failure aggregate has exactly one consumer: the
# failure-gauge reconcile in the emission.  With telemetry disabled that
# reconcile is a no-op, so the aggregate is one wasted round trip on every
# non-empty tick.


async def test_failure_totals_round_trip_only_when_telemetry_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-empty tick with telemetry disabled must not issue the totals
    query at all; re-enabled, exactly one totals read runs per tick."""
    import taskq.obs._otel as otel_mod

    row = _make_schedule_row(
        actor="quiet_actor",
        payload_factory="nonexistent.module.fn",
        next_fire_at=_NOW,
    )
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="quiet_actor")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    monkeypatch.setattr(otel_mod, "_otel_enabled", False)
    await _tick(conn, _cron_settings(), backend)
    assert conn.fetchrow_calls == [], (
        "the failure-totals aggregate ran with telemetry disabled - one "
        "wasted round trip on every non-empty tick"
    )

    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    await _tick(conn, _cron_settings(), backend)
    totals_reads = [sql for sql, _args in conn.fetchrow_calls if "jsonb_object_agg" in sql]
    assert len(totals_reads) == 1, (
        "with telemetry enabled the reconcile's source query runs exactly once per non-empty tick"
    )


# ── commit-gate session state retires with its connection ────────────
#
# ``_armed_commit_emits`` and ``_confirmed_listening`` are keyed by backend
# pid. A tick that arms an emission and then loses its connection leaves
# the entry unanswered forever (the server rolled the NOTIFY back with the
# session), and a confirmed LISTEN outlives its session - under cron
# connection churn both maps would grow without bound, and a pid the
# server recycles would inherit a dead session's "confirmed listening"
# proof. The gate hooks the connection's termination signal to retire all
# of it.
#
# These pins drive the REAL gate session: a real Postgres connection whose
# LISTEN/NOTIFY/pg_notify are the server's own. The arm-commit-deliver
# cycle is the production shape (arm inside the tick's transaction, the
# session's own NOTIFY rides back on commit); a rollback answers nothing.
# The two shapes no honest test can arrange deterministically - a backend
# pid the server recycles onto a fresh session, and two servers handing
# out the same pid - ride the pid-recycle wrapper below: a real connection
# lying about ONE attribute (the pid), every other member delegated.


class _RecycledPidConn:
    """A real connection reporting a dead session's backend pid.

    fail-closed-exempt: the pid-recycle fault injection - the server-side
    fact that a backend pid can be handed to a fresh session (a PG
    restart, or two servers in one process handing out pids
    independently) is not arrangeable against one live server
    deterministically: live sessions never share a pid, and a recycle
    needs a restart's timing. The wrapper lies about exactly that one
    attribute (``get_server_pid``); every other member - LISTEN,
    pg_notify, termination hooks - delegates to the real connection, and
    it answers no SQL itself. The gate's bookkeeping decisions under a
    recycled pid (the defensive re-LISTEN, one hook per connection
    sharing a pid) are driven against the real session machinery."""

    def __init__(self, conn: asyncpg.Connection, pid: int) -> None:
        self._conn = conn
        self._pid = pid
        self.termination_listeners: list[Callable[[object], None]] = []
        self.listener_calls: list[str] = []

    def get_server_pid(self) -> int:
        return self._pid

    def add_termination_listener(self, callback: Callable[[object], None]) -> None:
        self.termination_listeners.append(callback)

    async def add_listener(self, channel: str, callback: Callable[..., None]) -> None:
        self.listener_calls.append(f"add:{channel}")
        await self._conn.add_listener(channel, callback)

    async def remove_listener(self, channel: str, callback: object) -> None:
        self.listener_calls.append(f"remove:{channel}")
        await self._conn.remove_listener(channel, callback)  # type: ignore[arg-type]  # Why: asyncpg accepts the sync callback at runtime; the gate passes the same callable shape here.

    def die(self) -> None:
        """What asyncpg does from ``_cleanup`` on close/terminate/loss for
        the listeners the wrapper intercepted."""
        for callback in self.termination_listeners:
            callback(self)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


@pytest_asyncio.fixture
async def _gate_conn(pg_dsn: str) -> AsyncIterator[asyncpg.Connection]:
    """One real cron session: a real Postgres connection to dial."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        yield conn
    finally:
        with contextlib_suppress(asyncpg.InterfaceError):
            await conn.close()


@pytest.fixture
def _commit_gate_maps() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction] # Why: pytest fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Give each commit-gate test a clean slate.

    The maps are process-global (keyed by backend pid); the real-conn
    tests here fill them with their own sessions' real pids, and a closed
    session's hook retires its own entries. Under xdist, a module that
    ran earlier in the same worker can leave a real backend pid behind
    (an entry whose connection closed without retiring it); the fixture
    clears at setup and at teardown so these tests assert only on state
    their own sessions wrote.
    """
    cron_loop._armed_commit_emits.clear()
    cron_loop._confirmed_listening.clear()
    cron_loop._termination_hooked.clear()
    try:
        yield
    finally:
        cron_loop._armed_commit_emits.clear()
        cron_loop._confirmed_listening.clear()
        cron_loop._termination_hooked.clear()


async def test_commit_gate_retires_session_state_on_close(
    _commit_gate_maps: None,
    _gate_conn: asyncpg.Connection,
) -> None:
    """Full gated cycle: arm inside the transaction, COMMIT delivers the
    NOTIFY (the emission runs), then the connection dies - every per-pid
    entry is retired."""
    conn = _gate_conn
    pid = conn.get_server_pid()
    emitted: list[bool] = []

    async with conn.transaction():
        await cron_loop._emit_on_commit(conn, lambda: emitted.append(True), schema="taskq")
        assert pid in cron_loop._armed_commit_emits, (
            "the arm must record the pending emission for the committing transaction"
        )

    await wait_for_condition(
        lambda: emitted == [True],
        description="the commit must deliver the session's own NOTIFY and run the emission",
    )
    assert pid in cron_loop._confirmed_listening

    await conn.close()

    # asyncpg fires termination listeners via call_soon: the retirement
    # lands on the loop tick after close returns.
    await wait_for_condition(
        lambda: (
            cron_loop._armed_commit_emits == {}
            and cron_loop._confirmed_listening == set()
            and cron_loop._termination_hooked == set()
        ),
        description="the session's death must retire its gate state",
    )


async def test_commit_gate_retires_unanswered_emission_on_close(
    _commit_gate_maps: None,
    _gate_conn: asyncpg.Connection,
) -> None:
    """The churn leak: a tick armed an emission, then its transaction
    rolled back (no NOTIFY can ever answer) and the connection died. The
    armed entry must not outlive the session - and the emission must
    never run for a commit that did not happen."""
    conn = _gate_conn
    pid = conn.get_server_pid()
    emitted: list[bool] = []

    with pytest.raises(RuntimeError, match="rollback the arm"):
        async with conn.transaction():
            await cron_loop._emit_on_commit(conn, lambda: emitted.append(True), schema="taskq")
            assert pid in cron_loop._armed_commit_emits
            raise RuntimeError("rollback the arm")

    # Give the server every chance to answer a rollback with nothing: the
    # entry stays armed (unanswered), the emission never ran.
    await asyncio.sleep(0)
    assert emitted == [], "no commit, no emission - the gate's core contract"
    assert pid in cron_loop._armed_commit_emits

    await conn.close()

    # asyncpg fires termination listeners via call_soon: the retirement
    # lands on the loop tick after close returns.
    await wait_for_condition(
        lambda: pid not in cron_loop._armed_commit_emits,
        description="the armed entry must not outlive the session whose rollback it can never be answered by",
    )
    assert cron_loop._confirmed_listening == set()


async def test_commit_gate_state_stays_bounded_under_connection_churn(
    _commit_gate_maps: None,
    pg_dsn: str,
) -> None:
    """Fifty rotate-and-tick cycles (a leader losing and rebuilding its
    cron connection) must leave the gate maps empty, not holding one entry
    per dead session. The cycles are real sessions."""
    for _ in range(50):
        conn = await asyncpg.connect(pg_dsn)
        emitted: list[bool] = []
        async with conn.transaction():
            await cron_loop._emit_on_commit(
                conn, lambda emitted=emitted: emitted.append(True), schema="taskq"
            )
        await wait_for_condition(
            lambda emitted=emitted: emitted == [True],
            description="each cycle's commit must deliver its NOTIFY",
        )
        await conn.close()

    # asyncpg fires termination listeners via call_soon: the last cycle's
    # retirement lands on the loop tick after its close returns.
    await wait_for_condition(
        lambda: (
            cron_loop._armed_commit_emits == {}
            and cron_loop._confirmed_listening == set()
            and cron_loop._termination_hooked == set()
        ),
        description="fifty rotate-and-close cycles must retire every entry",
    )

    assert cron_loop._armed_commit_emits == {}, (
        "armed emissions for dead sessions never got an answer and never retired"
    )
    assert cron_loop._confirmed_listening == set(), (
        "confirmed LISTEN entries outlived their sessions"
    )
    assert cron_loop._termination_hooked == set()


async def test_commit_gate_channel_is_scoped_to_the_schema(
    _commit_gate_maps: None,
    _gate_conn: asyncpg.Connection,
) -> None:
    """NOTIFY channels share one database-wide namespace: two schemas'
    cron sessions in one database would otherwise deliver each other's
    commit signals - and, since the gate records the SENDER's pid as
    confirmed-listening, a foreign schema's notification would mark this
    session confirmed without its own LISTEN ever having survived a
    commit. The channel carries the schema's tag like every other
    channel, so the two schemas never share it: the armed session fires
    on its own commit, and a foreign schema's NOTIFY on the same
    connection does not."""

    conn = _gate_conn
    emitted: list[bool] = []

    async with conn.transaction():
        await cron_loop._emit_on_commit(conn, lambda: emitted.append(True), schema="tenant_a")
    await wait_for_condition(
        lambda: emitted == [True],
        description="the tenant_a commit must deliver the tenant_a channel's NOTIFY",
    )
    assert channel_scoped(conn, "tenant_a"), (
        "the session's listener must be registered on the schema-tagged channel"
    )
    assert cron_commit_gate_channel("tenant_a") != cron_commit_gate_channel("tenant_b")

    # A foreign schema's NOTIFY (same connection, another session's
    # channel) must not fire this session's emission nor mark it confirmed
    # on the foreign channel's account.
    foreign = cron_commit_gate_channel("tenant_b")
    armed_before = dict(cron_loop._armed_commit_emits)
    await conn.execute("SELECT pg_notify($1, $2)", foreign, "foreign-nonce")
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert emitted == [True], "only the arm's own emission is counted"
    assert cron_loop._armed_commit_emits == armed_before, (
        "a foreign schema's notification must not retire or answer this session's armed emission"
    )


def channel_scoped(conn: asyncpg.Connection, schema: str) -> bool:
    """Whether the session's listener registry carries the schema's
    commit-gate channel (asyncpg's private registry - the shape the
    session-side LISTEN bookkeeping keeps)."""

    listeners = getattr(conn, "_listeners", {})
    return cron_commit_gate_channel(schema) in listeners


async def test_commit_gate_relistens_for_a_recycled_pid(
    _commit_gate_maps: None,
    pg_dsn: str,
) -> None:
    """A pid the server hands to a fresh session must not inherit the dead
    session's confirmed LISTEN: the arm must force the defensive
    re-LISTEN (remove then add) on the new session, exactly as for a
    never-seen pid. The recycled pid is the wrapper's one injected fact -
    a dead session's real pid recorded below - everything else is the
    real session machinery."""
    dead = await asyncpg.connect(pg_dsn)
    dead_pid = dead.get_server_pid()
    # The dead session armed and died OBSERVED: its hook retires its
    # proof (the same retirement a real death's _cleanup runs).
    dead_wrapper = _RecycledPidConn(dead, dead_pid)
    await cron_loop._emit_on_commit(dead_wrapper, lambda: None, schema="taskq")
    dead_wrapper.die()
    await dead.close()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    # the dead session's proof died with it - nothing a fresh session on
    # the recycled pid could inherit.
    assert dead_pid not in cron_loop._confirmed_listening, (
        "the dead session's confirmed-listening proof outlived its death hook"
    )
    assert dead_pid not in cron_loop._armed_commit_emits, (
        "the dead session's armed emission outlived its death hook"
    )

    second_conn = await asyncpg.connect(pg_dsn)
    # The recycle: the fresh session reports the DEAD session's pid (the
    # one fact no live server hands out twice).
    second = _RecycledPidConn(second_conn, dead_pid)
    await cron_loop._emit_on_commit(second, lambda: None, schema="taskq")

    channel = cron_commit_gate_channel("taskq")
    # exactly one arm on the fresh session: the defensive re-LISTEN is
    # the remove-then-add pair, in that order - the recycled pid ran as
    # never-seen, inheriting no proof.
    assert second.listener_calls == [f"remove:{channel}", f"add:{channel}"], (
        f"a recycled pid must force exactly one remove+add re-LISTEN, got {second.listener_calls!r}"
    )
    await second_conn.close()


async def test_commit_gate_hooks_termination_once_per_connection(
    _commit_gate_maps: None,
    _gate_conn: asyncpg.Connection,
) -> None:
    """Re-arming every tick must not stack termination listeners on a
    long-lived connection - the bound is one hook per session."""
    conn = _gate_conn

    async with conn.transaction():
        await cron_loop._emit_on_commit(conn, lambda: None, schema="taskq")
    async with conn.transaction():
        await cron_loop._emit_on_commit(conn, lambda: None, schema="taskq")
    async with conn.transaction():
        await cron_loop._emit_on_commit(conn, lambda: None, schema="taskq")

    assert len(cron_loop._termination_hooked) == 1, (
        "re-arming stacked termination hooks on one long-lived session"
    )


async def test_commit_gate_suppression_survives_a_fresh_proxy_per_acquire(
    _commit_gate_maps: None,
    pg_dsn: str,
) -> None:
    """One underlying connection acquired N times must carry exactly one
    termination hook and leave exactly one suppression entry.

    The suppression is keyed by the connection the hook is attached to:
    the pool hands each acquire a fresh proxy object, so keying by the
    object an acquire hands back (``id`` of a per-acquire proxy) never
    suppresses - every tick stacks another termination listener on the
    underlying connection and another entry in ``_termination_hooked``
    until the session dies, one per second in the shipped leader, and a
    recycled proxy id can suppress a hook a NEW connection never got.
    The proxies here are a real pool's (one session, held for the test's
    own lifetime)."""
    ticks = 25
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)
    try:
        for _ in range(ticks):
            async with pool.acquire() as conn:  # a fresh proxy per acquire
                await cron_loop._emit_on_commit(conn, lambda: None, schema="taskq")

        assert len(cron_loop._termination_hooked) == 1, (
            f"{len(cron_loop._termination_hooked)} suppression entries after {ticks} "
            "acquires of one pooled session: the suppression keyed the per-acquire "
            "proxy object, not the connection the hook attaches to - unbounded "
            "growth on a long-lived pool (one entry per tick, forever)"
        )
    finally:
        await pool.close()

    # The one hook retires the session state at the session's death, and
    # the suppression entry goes with it.
    assert cron_loop._armed_commit_emits == {}
    assert cron_loop._confirmed_listening == set()
    assert cron_loop._termination_hooked == set()


async def test_commit_gate_hooks_each_connection_sharing_a_pid(
    _commit_gate_maps: None,
    pg_dsn: str,
) -> None:
    """Two sessions reporting the same backend pid each get their own
    termination hook.

    The hook guards a connection's lifetime, and the pid does not
    identify one: two Postgres servers in one process hand out the same
    pid independently (testcontainers restarts pids per container; a PG
    restart under a long-lived worker does the same to a live session).
    Keying the suppression by pid alone left the second connection
    unhooked, so its close retired nothing: its confirmed-listening
    entry outlived it and a later session on the recycled pid would
    inherit the dead session's proof. The shared pid is the wrappers'
    one injected fact - the first session's own pid, which the second
    reports as its own (a recycled pid is exactly that lie); the
    LISTEN/NOTIFY sessions are real connections. The first session's
    committed arm confirms the pid; the second's arm rolls back (its
    emission can never be answered, so no delivery can consume it);
    the deaths retire their own state and the shared pid's confirmed
    proof.
    """
    first_conn = await asyncpg.connect(pg_dsn)
    second_conn = await asyncpg.connect(pg_dsn)
    pid = first_conn.get_server_pid()
    first = _RecycledPidConn(first_conn, pid)
    second = _RecycledPidConn(second_conn, pid)

    # the first session's arm, inside a transaction that commits: the
    # session's own NOTIFY rides back and its emission runs - the
    # confirmed-listening proof for the shared pid.
    emitted: list[str] = []
    async with first_conn.transaction():
        await cron_loop._emit_on_commit(first, lambda: emitted.append("first"), schema="taskq")
    await wait_for_condition(
        lambda: emitted == ["first"],
        description="the first session's commit must deliver its own NOTIFY and run the emission",
    )
    assert pid in cron_loop._confirmed_listening, (
        "the committed arm's LISTEN must be the confirmed-listening proof"
    )

    # the second session's arm: the pid is confirmed, so the cheap path
    # (no defensive re-LISTEN); the transaction ROLLS BACK - the armed
    # emission can never be answered, and no delivery can consume it.
    with pytest.raises(RuntimeError, match="rollback the arm"):
        async with second_conn.transaction():
            await cron_loop._emit_on_commit(
                second, lambda: emitted.append("second"), schema="taskq"
            )
            raise RuntimeError("rollback the arm")
    assert second.listener_calls == [f"add:{cron_commit_gate_channel('taskq')}"], (
        "a confirmed pid's arm must skip the defensive re-LISTEN"
    )
    assert len(first.termination_listeners) == 1
    assert len(second.termination_listeners) == 1, (
        "the second connection sharing the pid got no termination hook - "
        "its close can never retire its own gate state (issue #292)"
    )
    assert emitted == ["first"], "no commit, no emission - the rolled-back arm never fires"

    first.die()
    # The armed entry is the SECOND session's own (its arm replaced the
    # shared pid's) - the design keeps a live session's armed emission:
    # the hook-scoped removal retires only the entry its connection armed.
    assert cron_loop._armed_commit_emits != {}
    assert len(cron_loop._termination_hooked) == 1, (
        "the first session's death must not retire the second connection's "
        "own hook - the suppression is per connection, not per pid"
    )
    # the first close retires the shared pid's confirmed-listening proof.
    assert pid not in cron_loop._confirmed_listening, (
        "the first session's death left the shared pid's confirmed-listening proof standing"
    )

    second.die()
    assert cron_loop._armed_commit_emits == {}, (
        "the second connection's close leaked its armed emission"
    )
    assert cron_loop._termination_hooked == set(), (
        "the second connection's close leaked its suppression entry"
    )

    await first_conn.close()
    await second_conn.close()


# ── firing onto a paused queue ─────────────────────────────────────────
#
# Pause holds CLAIMS, not production: the schedule keeps firing and its job
# is enqueued onto the paused queue, so the backlog behind a pause grows by
# design. That is deliberate, and it is also the shape that reads like a
# runaway producer on a fire-volume panel - hence the dedicated log event and
# counter, emitted only after the tick's writes commit.


async def test_cron_fire_onto_a_paused_queue_is_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fire whose actor's queue is paused still enqueues, and reports it."""
    import structlog

    reader = setup_meter(monkeypatch)
    row = _make_schedule_row(actor="paused_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[
            _make_actor_config_row(actor="paused_actor", queue="paused_q", queue_paused=True)
        ],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, _cron_settings(), backend)

    assert fired == 1, "a paused queue must not stop the schedule from firing"
    reports = [e for e in captured if e["event"] == "cron fired to paused queue"]
    assert len(reports) == 1, (
        "a fire onto a paused queue is invisible without this event; a paused "
        "queue's cron-fed backlog growing is otherwise indistinguishable from a "
        "runaway producer"
    )
    assert reports[0]["kind"] == "cron_fired_to_paused_queue"
    assert reports[0]["queue"] == "paused_q"
    assert reports[0]["actor"] == "paused_actor"
    counter = counter_data_points(reader, "taskq.cron.fired_to_paused_queue")
    assert [(point.attributes["actor"], point.value) for point in counter if point.attributes] == [
        ("paused_actor", 1)
    ]


async def test_cron_fire_onto_a_running_queue_is_not_reported() -> None:
    """The report is specific to pause: an ordinary fire logs the plain
    ``cron fired`` event and nothing else."""
    import structlog

    row = _make_schedule_row(actor="running_actor", next_fire_at=_NOW)
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="running_actor", queue="running_q")],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with structlog.testing.capture_logs() as captured:
        await _tick(conn, _cron_settings(), backend)

    assert [e for e in captured if e["event"] == "cron fired to paused queue"] == []
    assert [e for e in captured if e["event"] == "cron fired"]


# ── overlap suppression (overlap_policy='skip') ──────────────────────


async def test_overlap_skip_suppresses_before_payload_and_emits_observability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A due overlap='skip' schedule with an active stamped job suppresses
    before payload resolution: no factory call, no strike, no backpressure
    error, one suppression UPDATE, the post-commit info event carrying the
    blocker and committed next fire, and the per-actor counter."""
    reader = setup_meter(monkeypatch)
    _, exporter = setup_tracer(monkeypatch)
    row = _make_schedule_row(
        actor="overlap_actor",
        next_fire_at=_NOW,
        payload_factory="tests.test_cron_loop._fast_unit_factory",
        overlap_policy="skip",
    )
    blocker_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="overlap_actor")],
        overlap_blockers={row["id"]: blocker_id},
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    worker_id = new_uuid()

    resolver_calls: list[float | None] = []

    async def _forbid_payload(
        row_arg: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        resolver_calls.append(timeout_s)
        raise AssertionError("overlap-suppressed fire must not resolve its payload")

    backpressure_calls: list[tuple[object, ...]] = []
    monkeypatch.setattr(cron_loop, "resolve_payload", _forbid_payload)
    monkeypatch.setattr(
        cron_loop,
        "record_backpressure_error",
        lambda *args, **kwargs: backpressure_calls.append((args, kwargs)),
    )

    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, _cron_settings(), backend, worker_id=worker_id)

    assert fired == 0, "a suppressed slot is not a fire"
    assert resolver_calls == [], "the payload factory must never be called for a blocked fire"
    assert _failure_updates(conn) == [], "an overlap skip is not a strike"
    assert _success_updates(conn) == []
    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    _, sup_args = suppression_updates[0]
    assert sup_args[0] == [row["id"]]
    assert sup_args[1] == [datetime(2025, 1, 1, 10, 10, tzinfo=UTC)]
    assert backpressure_calls == [], "an overlap skip is not a backpressure error"

    events = [e for e in captured if e["event"] == "cron-overlap-suppressed"]
    assert len(events) == 1, f"expected one overlap suppression event; saw {captured}"
    event = events[0]
    assert event["log_level"] == "info"
    assert event["kind"] == "cron_fire"
    assert event["actor"] == "overlap_actor"
    assert event["schedule_id"] == str(row["id"])
    assert event["worker_id"] == str(worker_id)
    assert event["blocking_job_id"] == str(blocker_id)
    assert datetime.fromisoformat(str(event["next_fire_at"])) == datetime(
        2025, 1, 1, 10, 10, tzinfo=UTC
    )
    assert event["skipped_slots"] == 0
    assert event["skipped_slots_partial"] is False
    assert "next_fire_at_preserved" not in event
    assert not [e for e in captured if e["event"] in ("cron fire failed", "cron fired")]

    counter = counter_data_points(reader, "taskq.cron.overlap_suppressions")
    assert [(p.attributes["actor"], p.value) for p in counter if p.attributes] == [
        ("overlap_actor", 1)
    ]
    spans = exporter.spans_named("cron fire")
    assert len(spans) == 1
    assert spans[0].status.status_code != StatusCode.ERROR
    assert dict(spans[0].attributes or {})["taskq.cron.blocking_job_id"] == str(blocker_id)


async def test_overlap_preflight_is_one_batched_query_and_absent_for_allow_schedules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When due rows opt into overlap suppression the tick issues exactly one
    batched LATERAL query for those ids; when no row opts in it issues none."""
    skip_a = _make_schedule_row(actor="overlap_actor", next_fire_at=_NOW, overlap_policy="skip")
    skip_b = _make_schedule_row(actor="overlap_actor", next_fire_at=_NOW, overlap_policy="skip")
    allowed = _make_schedule_row(actor="overlap_actor", next_fire_at=_NOW)
    blocker_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[skip_a, skip_b, allowed],
        actor_config_rows=[_make_actor_config_row(actor="overlap_actor")],
        overlap_blockers={skip_a["id"]: blocker_id},
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    async def _static_payload(row: object, *, timeout_s: float | None = None) -> dict[str, object]:
        return {"ok": True}

    monkeypatch.setattr(cron_loop, "resolve_payload", _static_payload)

    fired = await _tick(conn, _cron_settings(), backend)

    assert fired == 2, "the unblocked skip schedule and the allow schedule both fire"
    preflights = [
        (sql, args)
        for sql, args in conn.fetch_calls
        if "JOIN LATERAL" in sql and "blocking_job_id" in sql
    ]
    assert len(preflights) == 1, f"expected one batched preflight; saw {len(preflights)}"
    _, preflight_args = preflights[0]
    assert preflight_args[0] == [0, 1]
    assert preflight_args[1] == [str(skip_a["id"]), str(skip_b["id"])]

    allow_conn = _FakeCronConn(
        schedule_rows=[_make_schedule_row(actor="allow_actor", next_fire_at=_NOW)],
        actor_config_rows=[_make_actor_config_row(actor="allow_actor")],
    )
    assert await _tick(allow_conn, _cron_settings(), backend) == 1
    assert not [
        sql
        for sql, _ in allow_conn.fetch_calls
        if "JOIN LATERAL" in sql and "blocking_job_id" in sql
    ], "a tick with only overlap='allow' rows must issue zero overlap queries"


async def test_overlap_suppressed_overdue_schedule_counts_skipped_slots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blocked overdue schedule still walks its dropped slots through the
    tick's shared skip accounting, and the suppression advance lands beyond
    the backlog."""
    reader = setup_meter(monkeypatch)
    row = _make_schedule_row(
        actor="overdue_overlap_actor",
        cron_expr="*/5 * * * *",
        next_fire_at=_NOW - timedelta(minutes=10),
        overlap_policy="skip",
    )
    blocker_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[row],
        actor_config_rows=[_make_actor_config_row(actor="overdue_overlap_actor")],
        overlap_blockers={row["id"]: blocker_id},
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    settings = _worker_settings(
        "postgresql://x:x@localhost/x",
        CRON_CATCH_UP_WINDOW="300",
        CRON_AUTO_DISABLE_THRESHOLD="3",
    )
    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, settings, backend)

    assert fired == 0
    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    assert suppression_updates[0][1][1] == [datetime(2025, 1, 1, 10, 15, tzinfo=UTC)]
    event = next(e for e in captured if e["event"] == "cron-overlap-suppressed")
    assert event["skipped_slots"] == 3
    assert event["skipped_slots_partial"] is False
    skipped = counter_data_points(reader, "taskq.cron.skipped_slots")
    assert [(p.attributes["actor"], p.value) for p in skipped if p.attributes] == [
        ("overdue_overlap_actor", 3)
    ]


async def test_overlap_skip_allof_defers_the_second_occurrence_without_a_twin() -> None:
    """Under overlap='skip', a DST allof fire enqueues only the first
    occurrence (no pre-scheduled twin); the repeated hour evaluates on its
    own later due tick."""
    overlap_fire = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    row = _make_schedule_row(
        actor="allof_overlap_actor",
        cron_expr="30 1 1 11 *",
        timezone="America/New_York",
        dst_strategy="allof",
        overlap_policy="skip",
        next_fire_at=overlap_fire,
    )
    plan = await cron_loop._plan_fire(
        row,
        overlap_fire,
        _cron_settings(),
        {
            "allof_overlap_actor": cron_loop._ActorConfig(
                queue="default", max_attempts=3, retry_kind="transient"
            )
        },
        tick_deadline_at=asyncio.get_running_loop().time() + 5.0,
        walk_budget=cron_loop._SkipWalkBudget(0.5),
    )
    assert len(plan.enqueue_args) == 1, "no second twin may be pre-scheduled under overlap='skip'"
    assert plan.enqueue_args[0].metadata["cron_occurrence_at"] == overlap_fire.isoformat()
    assert plan.next_fire_at.astimezone(UTC) == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)


# ── the assembled typed cron pipeline ────────────────────────────────
#
# The three cron slices meet only here: a schedule DECLARED from a typed
# actor symbol with a callable payload factory, fired by the real leader
# loop, planned by the real tick against the leader's own absolute deadline,
# and resolved by the real payload resolver on its daemon worker executor.
# Each slice is pinned on its own elsewhere; this is the pin that the
# declaration's stored dotted path is what the tick imports, that the
# factory's BaseModel reaches the job payload in JSON mode, and that the
# whole chain runs inside one leader iteration.


class _PipelineTone(StrEnum):
    WARM = "warm"


class _PipelinePayload(BaseModel):
    amount: Decimal
    tone: _PipelineTone


@actor_decorator(name="typed_pipeline_actor")
async def _typed_pipeline_actor(payload: _PipelinePayload) -> None:
    """The typed actor a cron schedule is declared for."""


_PIPELINE_FACTORY_THREADS: list[str] = []
"""Thread names the typed pipeline's factory was called on: module scope
because the factory is reached only through its dotted path."""


def _typed_pipeline_factory() -> _PipelinePayload:  # pyright: ignore[reportUnusedFunction]  # Why: reached only through the schedule's stored dotted path; nothing imports it by name.
    """A sync payload factory: runs on the factory pool's daemon thread and
    returns a model whose ``Decimal`` and enum need JSON-mode serialization."""
    _PIPELINE_FACTORY_THREADS.append(threading.current_thread().name)
    return _PipelinePayload(amount=Decimal("12.50"), tone=_PipelineTone.WARM)


async def _jobs_landed(backend: InMemoryBackend, actor_name: str) -> bool:
    """Whether the backend already holds a job for *actor_name*."""
    return bool(await backend.list_jobs(JobFilter(actor=actor_name)))


async def test_the_assembled_typed_pipeline_fires_through_the_leader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One declared schedule fires end to end through the real leader loop.

    ``MaintenanceLeader._cron_loop`` opens the transaction and hands
    ``tick_cron`` the instant its own deadline expires; the tick plans the
    schedule and the shared resolver calls the declared factory on its daemon
    executor.  The job that lands carries the factory's model dumped in JSON
    mode, exactly as a direct client enqueue would store it.
    """
    from taskq import scheduler

    # The declaration registers its spec process-wide; keep this test's
    # schedule out of every other suite's registry scan.
    monkeypatch.setattr(scheduler, "_CRON_REGISTRY", [])
    spec = cron("0 * * * *", _typed_pipeline_actor, payload_factory=_typed_pipeline_factory)
    assert spec.payload_factory == f"{_typed_pipeline_factory.__module__}._typed_pipeline_factory"

    schedule_id = new_uuid()
    # The stored row the tick reads: exactly what registration/convergence
    # writes for a declared spec (actor name, expression, stored dotted path).
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor=spec.actor,
                cron_expr=spec.cron_expr,
                payload_factory=spec.payload_factory,
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                schedule_id=schedule_id,
            )
        ],
        actor_config_rows=[_make_actor_config_row(actor=spec.actor)],
    )
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    leader, _deps = _cron_loop_leader(
        conn,
        monkeypatch,
        settings=_cron_settings(),
        backend=backend,
        tick_failures=None,
    )

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._cron_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    try:
        await wait_for_condition(
            lambda: _jobs_landed(backend, spec.actor),
            description="the leader's cron tick to enqueue the declared schedule's job",
            timeout=10.0,
        )
    finally:
        shutdown.set()
        task.cancel()
        with contextlib_suppress(asyncio.CancelledError):
            await task

    jobs = await backend.list_jobs(JobFilter(actor=spec.actor))
    assert len(jobs) == 1, (
        f"the declared schedule enqueued {len(jobs)} jobs, not one: the tick "
        "planned the fire but the resolved payload never reached the enqueue"
    )
    job = jobs[0]
    assert job.payload == {"amount": "12.50", "tone": "warm"}, (
        "the factory's BaseModel reached the job payload un-dumped or in python "
        "mode: a Decimal or an enum member in jsonb is what a direct client "
        f"enqueue never stores; got {job.payload!r}"
    )
    assert job.metadata.get("cron_schedule_id") == str(schedule_id), (
        "the fire must stamp its schedule's provenance so the tick can tell "
        "its own already-delivered DST twins apart"
    )
    assert job.queue == "default"
    assert _PIPELINE_FACTORY_THREADS and _PIPELINE_FACTORY_THREADS[-1].startswith(
        "taskq-cron-factory-"
    ), (
        "the factory did not run on its daemon worker pool (thread names start "
        f"'taskq-cron-factory-'): it ran on {_PIPELINE_FACTORY_THREADS} - "
        "inline on the loop, a blocking factory would freeze every timer on "
        "it, the tick's own deadline included"
    )

    success_updates = _success_updates(conn)
    assert len(success_updates) == 1, "the fired schedule advanced inside the leader's transaction"
    assert success_updates[0][1][0] == [schedule_id]


# ── a repair before the tick is charged to the factory's grant ────────
#
# The composed shape of the deadline contract: a leader iteration that fails
# once leaves the connection to repair, the next iteration's repair eats most
# of that iteration's deadline, and the REAL tick then plans the factory-backed
# schedule with what is left.  A grant sized from the tick's own entry would
# hold the cron lock past the leader's asyncio.timeout_at; the outer deadline
# would then cancel the tick, rolling back the batch instead of recording the
# named, strike-free deferral.

_REPAIR_DELAY_S = 4.2
"""Most of the 5.0s tick deadline below: what a stalled `conn.reset()` costs."""


class _SlowRepairCronConn(_FakeCronConn):
    """A tick connection whose first statement is cut, and whose repair is slow.

    The cut leaves the leader's transaction state unknown (its deadline-family
    branch), so the next iteration runs the deferred ``reset()``, which here
    consumes most of that iteration's deadline exactly as a stalled transport
    does.
    """

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.cut_next_fetch = True
        self.reset_calls = 0
        self.transaction_depth = 0
        self.committed_ticks = 0

    def transaction(self) -> _FakeTransaction:
        """Record only the leader's outer commit, not enqueue savepoints."""
        conn = self

        class _RecordingTransaction(_FakeTransaction):
            async def __aenter__(self) -> None:
                conn.transaction_depth += 1
                await super().__aenter__()

            async def __aexit__(self, exc_type: object, *args: object) -> None:
                try:
                    await super().__aexit__(exc_type, *args)
                finally:
                    conn.transaction_depth -= 1

            async def commit(self) -> None:
                await super().commit()
                if conn.transaction_depth == 1:
                    conn.committed_ticks += 1

        return _RecordingTransaction()

    async def fetch(self, sql: str, *args: object) -> list[_FakeCronRecord]:
        if self.cut_next_fetch:
            self.cut_next_fetch = False
            raise asyncpg.QueryCanceledError("canceling statement due to statement timeout")
        return await super().fetch(sql, *args)

    async def reset(self) -> None:
        await asyncio.sleep(_REPAIR_DELAY_S)
        self.reset_calls += 1


@pytest.mark.slow
async def test_a_slow_repair_before_the_tick_commits_peer_outcomes_and_defers_without_striking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A late-entry tick commits its healthy peer and failure outcomes.

    The factory-backed schedule's remaining grant falls below the fundable
    minimum, so it retries without a strike. Its healthy static-payload peer
    still fires, and an independent planning error still strikes. Waiting for
    the outer transaction commit proves the whole batch survived transaction
    exit rather than merely issuing writes before cancellation.
    """
    schedule_id = new_uuid()
    healthy_id = new_uuid()
    failing_id = new_uuid()
    conn = _SlowRepairCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="repaired_late_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
                schedule_id=schedule_id,
            ),
            _make_schedule_row(
                actor="repaired_healthy_actor",
                cron_expr="0 * * * *",
                metadata={"static_payload": {"outcome": "fired"}},
                next_fire_at=datetime(2025, 1, 1, 10, 0, 30, tzinfo=UTC),
                schedule_id=healthy_id,
            ),
            _make_schedule_row(
                actor="repaired_missing_actor",
                cron_expr="0 * * * *",
                next_fire_at=datetime(2025, 1, 1, 10, 1, 0, tzinfo=UTC),
                schedule_id=failing_id,
            ),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="repaired_late_actor"),
            _make_actor_config_row(actor="repaired_healthy_actor"),
        ],
    )
    settings = _cron_settings(DISPATCHER_COMMAND_TIMEOUT="5.0", CRON_PAYLOAD_FACTORY_TIMEOUT="5.0")
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    leader, _deps = _cron_loop_leader(
        conn, monkeypatch, settings=settings, backend=backend, tick_failures=None
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._cron_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    try:
        await wait_for_condition(
            lambda: conn.committed_ticks == 1,
            description="the repaired leader iteration to commit every schedule outcome",
            timeout=15.0,
        )
    finally:
        shutdown.set()
        task.cancel()
        with contextlib_suppress(asyncio.CancelledError):
            await task

    assert conn.committed_ticks == 1
    assert conn.reset_calls == 1, (
        f"the deferred repair ran {conn.reset_calls} times, not once: the pin "
        "did not reach a committed late-entry tick"
    )
    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    _, args = suppression_updates[0]
    assert args[0] == [schedule_id], "the starved schedule advanced one leader cadence"
    next_fires: object = args[1]
    assert isinstance(next_fires, list)
    assert next_fires[0] == _NOW + timedelta(seconds=1.0), (
        "the deferral must retry one cadence out, not skip the schedule's next "
        "cron slot: the slot is still owed, only its funding was missing"
    )

    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1
    assert failure_updates[0][1][0] == [failing_id], (
        "the independent planning failure must survive the same commit"
    )
    success_updates = _success_updates(conn)
    assert len(success_updates) == 1
    assert success_updates[0][1][0] == [healthy_id], "the healthy peer must survive the same commit"
    healthy_jobs = await backend.list_jobs(JobFilter(actor="repaired_healthy_actor"))
    assert len(healthy_jobs) == 1
    assert healthy_jobs[0].payload == {"outcome": "fired"}
    assert await backend.list_jobs(JobFilter(actor="repaired_late_actor")) == [], (
        "a deferred schedule must not enqueue a job"
    )


async def test_factory_pool_refusal_defers_without_striking_while_factory_runtime_error_strikes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pool admission refusals defer without striking; factory RuntimeErrors still strike.

    A saturated factory pool refuses calls without running user code, so the
    victim schedule must defer one cadence without incrementing
    ``consecutive_failures``. A plain ``RuntimeError`` raised inside a factory
    body is a real defect and must still take a strike.
    """
    refused_id = new_uuid()
    buggy_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="pool_refused_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=_NOW - timedelta(seconds=10),
                schedule_id=refused_id,
            ),
            _make_schedule_row(
                actor="factory_bug_actor",
                cron_expr="0 * * * *",
                payload_factory="tests.test_cron_loop._fast_unit_factory",
                next_fire_at=_NOW - timedelta(seconds=5),
                schedule_id=buggy_id,
            ),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="pool_refused_actor"),
            _make_actor_config_row(actor="factory_bug_actor"),
        ],
    )
    settings = _cron_settings()
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    reader = setup_meter(monkeypatch)

    async def _mixed_resolver(row: Any, *, timeout_s: float | None = None) -> dict[str, object]:
        if row["actor"] == "pool_refused_actor":
            raise CronFactoryPoolRefusedError(
                "cron payload factory was not started: pool residue ceiling refused the call"
            )
        raise RuntimeError("factory body raised RuntimeError")

    monkeypatch.setattr(cron_loop, "resolve_payload", _mixed_resolver)

    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, settings, backend)

    assert fired == 0
    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    assert suppression_updates[0][1][0] == [refused_id]
    assert suppression_updates[0][1][1] == [_NOW + timedelta(seconds=1.0)]

    failure_updates = _failure_updates(conn)
    assert len(failure_updates) == 1
    assert failure_updates[0][1][0] == [buggy_id]
    assert "factory body raised RuntimeError" in str(failure_updates[0][1][1])

    deferred_logs = [
        e
        for e in captured
        if e["event"] == "cron-fire-budget-deferred" and e.get("schedule_id") == str(refused_id)
    ]
    assert len(deferred_logs) == 1
    assert deferred_logs[0]["deferral_reason"] == "factory_pool_refused"
    deferral_points = counter_data_points(reader, "taskq.cron.budget_deferrals")
    assert [(p.value, dict(p.attributes or {})) for p in deferral_points] == [
        (1, {"actor": "pool_refused_actor"})
    ]


async def test_worker_start_failure_defers_without_strike_in_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker-thread start failure during ``tick_cron`` defers without striking.

    ``Thread.start()`` can raise plain ``RuntimeError`` or ``OSError`` under
    process-wide resource pressure. The executor wraps that failure into
    ``CronFactoryPoolRefusedError`` so the tick defers the healthy schedule
    with ``deferral_reason="factory_pool_refused"`` instead of striking it.
    """
    import importlib
    import threading

    cron_mod = importlib.import_module("taskq.cron")

    schedule_id = new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="worker_start_actor",
                cron_expr="0 * * * *",
                payload_factory=f"{__name__}._fast_unit_factory",
                next_fire_at=_NOW - timedelta(seconds=5),
                schedule_id=schedule_id,
            )
        ],
        actor_config_rows=[_make_actor_config_row(actor="worker_start_actor")],
    )
    settings = _cron_settings()
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    reader = setup_meter(monkeypatch)

    # Clear the process-global pool so the tick must start a fresh worker
    # thread inside the real resolve_payload -> _DaemonFactoryExecutor path.
    monkeypatch.setattr(cron_mod, "_factory_pool", None)

    def _fail_thread_start(self: threading.Thread) -> None:
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", _fail_thread_start)

    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, settings, backend)

    assert fired == 0
    assert _failure_updates(conn) == [], (
        "a worker-start failure never ran user code and must not strike the schedule"
    )
    suppression_updates = _suppression_updates(conn)
    assert len(suppression_updates) == 1
    assert suppression_updates[0][1][0] == [schedule_id]
    assert suppression_updates[0][1][1] == [_NOW + timedelta(seconds=1.0)]

    deferred_logs = [
        e
        for e in captured
        if e["event"] == "cron-fire-budget-deferred" and e.get("schedule_id") == str(schedule_id)
    ]
    assert len(deferred_logs) == 1
    assert deferred_logs[0]["deferral_reason"] == "factory_pool_refused"
    deferral_points = counter_data_points(reader, "taskq.cron.budget_deferrals")
    assert [(p.value, dict(p.attributes or {})) for p in deferral_points] == [
        (1, {"actor": "worker_start_actor"})
    ]


async def test_tick_budget_exhaustion_sets_tick_budget_deferral_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ordinary tick-budget exhaustion populates ``deferral_reason="tick_budget"``."""
    consumer_id, deferred_id = new_uuid(), new_uuid()
    conn = _FakeCronConn(
        schedule_rows=[
            _make_schedule_row(
                actor="budget_consumer_actor",
                cron_expr="0 * * * *",
                payload_factory=f"{__name__}._fast_unit_factory",
                next_fire_at=_NOW - timedelta(seconds=10),
                schedule_id=consumer_id,
            ),
            _make_schedule_row(
                actor="budget_deferred_actor",
                cron_expr="0 * * * *",
                payload_factory=f"{__name__}._fast_unit_factory",
                next_fire_at=_NOW - timedelta(seconds=5),
                schedule_id=deferred_id,
            ),
        ],
        actor_config_rows=[
            _make_actor_config_row(actor="budget_consumer_actor"),
            _make_actor_config_row(actor="budget_deferred_actor"),
        ],
    )
    settings = _cron_settings()
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    clock = _SteppableClock(100.0)

    async def _consuming_resolver(row: Any, *, timeout_s: float | None = None) -> dict[str, object]:
        clock.advance(timeout_s or 0.0)
        return {}

    monkeypatch.setattr(cron_loop, "resolve_payload", _consuming_resolver)
    monkeypatch.setattr(cron_loop, "_loop_clock", clock)

    with structlog.testing.capture_logs() as captured:
        fired = await _tick(conn, settings, backend)

    assert fired == 1
    deferred_logs = [
        e
        for e in captured
        if e["event"] == "cron-fire-budget-deferred" and e.get("schedule_id") == str(deferred_id)
    ]
    assert len(deferred_logs) == 1
    assert deferred_logs[0]["deferral_reason"] == "tick_budget"
