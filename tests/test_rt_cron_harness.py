"""Shared real-PG attack harness for the bounded cron tick adversarial review files.

No tests live here.  The ``tests/test_rt_cron_*.py`` files drive
:func:`taskq.worker.cron_loop.tick_cron` against a real Postgres schema
(the ``module_pg_schema`` / ``clean_pg_conn`` fixtures) and share this
module's seeding helpers, connection wrappers and backend subclasses so
each attack file stays focused on its assertions.

Two pieces here are critical beyond convenience:

* the wedge - :func:`wedge_then_fail` / :func:`wedge_then_succeed` are
  importable async ``payload_factory`` dotted paths that hold one
  schedule's PLANNING open on an :class:`asyncio.Event` while the tick's
  transaction (and its advisory lock) stays open.  That is the only
  deterministic way to act on the database from a second connection
  strictly between the tick's due SELECT and its UPDATEs.
* :class:`_JobIdCollisionBackend` - makes the tick's batched enqueue fail
  with a genuine server-side ``UniqueViolationError`` (``jobs_pkey``) on
  the caller's connection, without mocking asyncpg: the first planned
  row's id is swapped for one already committed, and the real
  ``enqueue_batch`` INSERT runs and fails for real.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cache
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import asyncpg

from taskq._ids import new_uuid
from taskq.backend._protocol import ConnLike, EnqueueArgs, JobRow
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.cron import repeated_range_bounds
from taskq.settings import WorkerSettings

_HOURLY = "0 * * * *"
"""Hourly cadence: a schedule seeded at the current hour boundary is due
and advances to a strictly future boundary on its next fire."""

_TEN_MINUTELY = "*/10 * * * *"
"""Ten-minute cadence for catch-up and alignment pins (grid-exact)."""


class _StubBackendDeps:
    """Minimal duck-typed ``BackendDeps`` for :class:`PostgresBackend`.

    ``PostgresBackend.__init__`` reads only ``deps.settings.schema_name``
    (plus the identifier check on it); pools are resolved lazily through
    properties and the only backend method the cron tick calls is
    ``enqueue_batch(connection=...)``, which runs entirely on the
    caller-supplied connection and never touches a pool.
    """

    def __init__(self, settings: WorkerSettings) -> None:
        self.settings = settings
        self.worker_pool: object | None = None
        self.heartbeat_pool: object | None = None
        self.dispatcher_pool: object | None = None


def cron_settings(schema: str, **overrides: str) -> WorkerSettings:
    """Settings for one attack: 1h catch-up window, 3-strike auto-disable."""
    values: dict[str, str] = {
        "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
        "TASKQ_SCHEMA_NAME": schema,
        "TASKQ_CRON_CATCH_UP_WINDOW": "3600",
        "TASKQ_CRON_AUTO_DISABLE_THRESHOLD": "3",
    }
    values.update(overrides)
    return WorkerSettings.load_from_dict(values, validate=False)


def make_backend(settings: WorkerSettings) -> PostgresBackend:
    """A ``PostgresBackend`` bound to the settings' schema, pool-free."""
    return PostgresBackend(
        _StubBackendDeps(settings),  # type: ignore[arg-type]  # Why: duck-typed BackendDeps; __init__ reads only settings.schema_name and no pool is acquired on the tick path.
        clock=SystemClock(),
        cancellation_grace_period=_ZERO,
        cleanup_grace_period=_ZERO,
    )


def pool_backend(
    settings: WorkerSettings, pool: asyncpg.Connection | asyncpg.Pool
) -> PostgresBackend:
    """A real pool-backed ``PostgresBackend`` for paths that acquire.

    ``make_backend`` suffices where the caller supplies the connection
    (the cron tick, single enqueues, caller-conn batches), but pool-touching
    paths - ``enqueue_batch_atomic`` acquiring its own transaction, pool-level
    ``enqueue`` - need real pools. Same duck-typed deps shape, wired to the
    module pool fixture instead of ``None``.
    """
    deps = _StubBackendDeps(settings)
    deps.worker_pool = pool
    deps.heartbeat_pool = pool
    deps.dispatcher_pool = pool
    return PostgresBackend(
        deps,  # type: ignore[arg-type]  # Why: duck-typed BackendDeps; __init__ reads only settings.schema_name plus the pools set above.
        clock=SystemClock(),
        cancellation_grace_period=_ZERO,
        cleanup_grace_period=_ZERO,
    )


_ZERO = timedelta(seconds=0)


class GatedEnqueueBackend(PostgresBackend):
    """Backend whose batched enqueue pauses on a gate before writing.

    The pause lands after the tick took the advisory lock, read the due
    set and planned every fire - the exact state a second leader ticks
    through during handover.  ``entered`` is set the moment the enqueue
    is reached, so the test can start the competing tick while this one
    is provably mid-transaction.
    """

    def __init__(
        self,
        settings: WorkerSettings,
        *,
        gate: asyncio.Event,
        entered: asyncio.Event,
    ) -> None:
        super().__init__(
            _StubBackendDeps(settings),  # type: ignore[arg-type]  # Why: duck-typed BackendDeps; see make_backend.
            clock=SystemClock(),
            cancellation_grace_period=_ZERO,
            cleanup_grace_period=_ZERO,
        )
        self._gate = gate
        self.entered = entered

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: ConnLike | None = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        self.entered.set()
        await self._gate.wait()
        return await super().enqueue_batch(
            args_list, connection=connection, enforce_max_pending=enforce_max_pending
        )


class JobIdCollisionBackend(PostgresBackend):
    """Backend whose batched enqueue genuinely fails with a server-side
    ``UniqueViolationError`` (``jobs_pkey``) on the caller's connection.

    Before the first batched INSERT, the first planned arg's job id is
    committed by a SECOND connection - the client write that won the race
    to that id in production - then the real ``enqueue_batch`` INSERT runs
    and genuinely violates ``jobs_pkey`` for real, with no asyncpg
    mocking.  The violation's detail line therefore names an id the tick's
    own plan carries (``Key (id)=(…)``), which is exactly what per-plan
    attribution must match.  Only the first attempt collides: the
    colliding row exists from then on, but the survivors' own fresh ids
    never do - a retry of THEIR args lands.
    """

    def __init__(
        self,
        settings: WorkerSettings,
        *,
        collider_conn: asyncpg.Connection,
        schema: str,
    ) -> None:
        super().__init__(
            _StubBackendDeps(settings),  # type: ignore[arg-type]  # Why: duck-typed BackendDeps; __init__ reads only settings.schema_name and no pool is acquired on the tick path.
            clock=SystemClock(),
            cancellation_grace_period=_ZERO,
            cleanup_grace_period=_ZERO,
        )
        self._collider_conn = collider_conn
        self._schema = schema
        self._committed = False

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: ConnLike | None = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        if not self._committed:
            self._committed = True
            collide_id = args_list[0].id
            collide_actor = args_list[0].actor
            await self._collider_conn.execute(
                f'INSERT INTO "{self._schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
                "(id, actor, queue, payload, max_attempts, retry_kind) "
                "VALUES ($1, $2, 'rt_queue', '{}'::jsonb, 1, 'transient')",
                collide_id,
                collide_actor,
            )
        return await super().enqueue_batch(
            args_list, connection=connection, enforce_max_pending=enforce_max_pending
        )


class SingletonRaceBackend(PostgresBackend):
    """Commits a singleton blocker on a SECOND connection just before the
    tick's batched INSERT runs.

    The tick's singleton preflight ran earlier in the tick's own
    transaction and saw no blocker; this commit lands in the preflight→
    INSERT window - the client enqueue that wins that race in production -
    and the batched INSERT, whose statement snapshot under READ COMMITTED
    DOES see the committed blocker, then genuinely violates
    ``jobs_singleton_uniq``.  Deterministic: no sleeps, no polling - the
    injection point IS the window.
    """

    def __init__(
        self,
        settings: WorkerSettings,
        *,
        blocker_conn: asyncpg.Connection,
        schema: str,
        actor: str,
    ) -> None:
        super().__init__(
            _StubBackendDeps(settings),  # type: ignore[arg-type]  # Why: duck-typed BackendDeps; see make_backend.
            clock=SystemClock(),
            cancellation_grace_period=_ZERO,
            cleanup_grace_period=_ZERO,
        )
        self._blocker_conn = blocker_conn
        self._schema = schema
        self._actor = actor
        self._committed = False

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: ConnLike | None = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        if not self._committed:
            self._committed = True
            await self._blocker_conn.execute(
                f'INSERT INTO "{self._schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
                "(id, actor, queue, payload, max_attempts, retry_kind, metadata) "
                "VALUES ($1, $2, 'rt_queue', '{}'::jsonb, 1, 'transient', $3::jsonb)",
                new_uuid(),
                self._actor,
                '{"singleton": true}',
            )
        return await super().enqueue_batch(
            args_list, connection=connection, enforce_max_pending=enforce_max_pending
        )


class CountingConn:
    """Delegates to a real connection, recording every awaited statement.

    The statement SEQUENCE is the property under test in the lock-ordering
    and empty-tick attacks; ``execute``/``executemany``/``fetch``/
    ``fetchrow``/``fetchval`` are recorded because they are the only
    awaited protocol methods the tick (and the batched enqueue running on
    the same connection) issues.  No ``**kwargs`` passthrough: none of
    those call sites passes keyword arguments, and a typed ``object``
    mapping cannot satisfy asyncpg's typed ``timeout``/``record_class``
    parameters.
    """

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn
        self.statements: list[str] = []

    def _record(self, sql: str) -> None:
        self.statements.append(" ".join(sql.split())[:200])

    @property
    def count(self) -> int:
        return len(self.statements)

    def matching(self, needle: str) -> int:
        """How many recorded statements contain *needle* (case-sensitive)."""
        return sum(1 for s in self.statements if needle in s)

    async def execute(self, sql: str, *args: object) -> object:
        self._record(sql)
        return await self._conn.execute(sql, *args)

    async def executemany(self, sql: str, args: object) -> object:
        self._record(sql)
        return await self._conn.executemany(sql, args)

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        self._record(sql)
        return await self._conn.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: object) -> asyncpg.Record | None:
        self._record(sql)
        return await self._conn.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args: object) -> object | None:
        self._record(sql)
        return await self._conn.fetchval(sql, *args)

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class FrozenClockConn:
    """Delegates to a real connection except the tick's planning clock.

    The tick's folded lock + clock + due statement reads its planning clock
    as ``statement_timestamp() AS server_now``; that one expression is
    rewritten to a pinned instant so the catch-up boundary comparison
    (``fire_at < frozen_now - window``) is EXACT - the only quantity in the
    tick that cannot be made deterministic with a live server clock,
    because equality requires hitting a microsecond that is only known
    once the tick itself reads it.  Everything else in that statement -
    the advisory-lock probe and the due bound (evaluated server-side
    against the live clock) - and every later statement (the enqueue and
    the UPDATEs) runs against real PG.
    """

    _PLANNING_CLOCK = "statement_timestamp() AS server_now"

    def __init__(self, conn: asyncpg.Connection, frozen: datetime) -> None:
        self._conn = conn
        self._frozen = frozen

    async def fetchval(self, sql: str, *args: object) -> object | None:
        return await self._conn.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        if self._PLANNING_CLOCK in sql:
            sql = sql.replace(
                self._PLANNING_CLOCK,
                f"'{self._frozen.isoformat()}'::timestamptz AS server_now",
            )
        return await self._conn.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: object) -> asyncpg.Record | None:
        return await self._conn.fetchrow(sql, *args)

    async def execute(self, sql: str, *args: object) -> object:
        return await self._conn.execute(sql, *args)

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class InjectedClockConn:
    """Delegates to a real connection with the tick's every clock read injected.

    A scenario whose instants are FIXED calendar values - the DST overlap
    family's 2026-11-01 fold - is wall-calendar-immune only when every clock
    the tick reads sees the same injected instant. The tick reads the clock
    in two statements, three load-bearing positions, and leaving any of them
    live re-arms the exact bomb the pins exist to defuse (each position armed
    one measured red when the box's wall clock crossed the 2026 fall-back):

    * the due bound - ``next_fire_at <= statement_timestamp()`` in the due
      read's WHERE: with a live bound, a schedule whose pinned
      ``next_fire_at`` lies before the real clock is simply not due, and the
      scenario's due shape evaporates;
    * the planning clock - ``statement_timestamp() AS server_now`` in the due
      read's projection: the catch-up cutoff (``fire_at < server_now -
      cron_catch_up_window``) and every croniter seed derive from it, so a
      live clock more than a window past the pinned slot flips a
      within-window catch-up into a beyond-window recompute mid-drive, and
      the walk from a live-clock seed answers the POST-overlap shape;
    * the batched enqueue's status decision -
      ``COALESCE(t.scheduled_at, clock_timestamp()) > clock_timestamp()``
      in the batch INSERT: a pre-scheduled occurrence lands 'scheduled' only
      while the clock the INSERT reads sits before the occurrence's own
      instant, so a live clock past the pinned fold silently demotes the
      future twin to 'pending'.

    FrozenClockConn is the narrower sibling: it pins only the planning clock
    and leaves the due bound live - the right shape for scenarios whose
    instants are derived from the live server clock each run (relative
    boundary pins). This class is the right shape for scenarios whose
    instants are explicit calendar constants. The due read and the batch
    INSERT are both issued through ``fetch``; the rewrites are literal-
    substring pins on those statements, the same injection discipline the
    due-bound-only wrappers used. A template drift that renames any pinned
    expression turns the pin into a silent no-op - and the pinned scenarios
    red again at the next wall-calendar crossing, the failure that says the
    pin stopped saying anything.
    """

    _PLANNING_CLOCK = "statement_timestamp() AS server_now"
    _DUE_BOUND = "next_fire_at <= statement_timestamp()"
    _ENQUEUE_STATUS = "COALESCE(t.scheduled_at, clock_timestamp()) > clock_timestamp()"

    def __init__(self, conn: asyncpg.Connection, now: datetime) -> None:
        self._conn = conn
        self._now = now

    def _pinned(self, sql: str) -> str:
        iso = f"'{self._now.isoformat()}'::timestamptz"
        sql = sql.replace(self._PLANNING_CLOCK, f"{iso} AS server_now")
        sql = sql.replace(self._DUE_BOUND, f"next_fire_at <= {iso}")
        sql = sql.replace(self._ENQUEUE_STATUS, f"COALESCE(t.scheduled_at, {iso}) > {iso}")
        return sql

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        return await self._conn.fetch(self._pinned(sql), *args)

    async def fetchrow(self, sql: str, *args: object) -> asyncpg.Record | None:
        return await self._conn.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args: object) -> object | None:
        return await self._conn.fetchval(sql, *args)

    async def execute(self, sql: str, *args: object) -> object:
        return await self._conn.execute(sql, *args)

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


# ── Seeding helpers ────────────────────────────────────────────────────


async def seed_actor_config(
    conn: asyncpg.Connection,
    schema: str,
    actor: str,
    *,
    queue: str = "rt_queue",
    max_attempts: int = 5,
    retry_kind: str = "transient",
    max_pending: int | None = None,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "(actor, queue, max_attempts, retry_kind, max_pending) "
        "VALUES ($1, $2, $3, $4, $5) "
        "ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue, "
        "max_attempts = EXCLUDED.max_attempts, retry_kind = EXCLUDED.retry_kind, "
        "max_pending = COALESCE(EXCLUDED.max_pending, actor_config.max_pending)",
        actor,
        queue,
        max_attempts,
        retry_kind,
        max_pending,
    )


async def seed_schedule(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    name: str,
    cron_expr: str,
    next_fire_at: datetime,
    timezone: str = "UTC",
    dst_strategy: str = "skip",
    payload_factory: str | None = None,
    identity_key: str | None = None,
    consecutive_failures: int = 0,
    enabled: bool = True,
    disabled_by: str | None = None,
    overlap_policy: str = "allow",
) -> UUID:
    """Insert one cron_schedules row and return its id."""
    schedule_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".cron_schedules '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "(id, actor, name, cron_expr, timezone, dst_strategy, overlap_policy, "
        "payload_factory, enabled, next_fire_at, metadata, identity_key, "
        "consecutive_failures, disabled_by) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, '{}'::jsonb, $11, $12, $13)",
        schedule_id,
        actor,
        name,
        cron_expr,
        timezone,
        dst_strategy,
        overlap_policy,
        payload_factory,
        enabled,
        next_fire_at,
        identity_key,
        consecutive_failures,
        disabled_by,
    )
    return schedule_id


async def seed_cron_job(
    conn: asyncpg.Connection,
    schema: str,
    actor: str,
    *,
    schedule_id: UUID,
    status: str = "pending",
    job_id: UUID | None = None,
    identity_key: str | None = None,
    queue: str = "rt_queue",
) -> UUID:
    """Insert one job stamped with *schedule_id* as its cron provenance."""
    job_id = job_id if job_id is not None else new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "(id, actor, queue, payload, max_attempts, retry_kind, status, metadata, identity_key) "
        f"VALUES ($1, $2, $3, '{{}}'::jsonb, 1, 'transient', "
        f'$4::"{schema}".job_status, $5::jsonb, $6)',
        job_id,
        actor,
        queue,
        status,
        json.dumps({"cron_schedule_id": str(schedule_id)}),
        identity_key,
    )
    return job_id


async def schedule_row(conn: asyncpg.Connection, schema: str, schedule_id: UUID) -> dict[str, Any]:
    """The full schedule row as a dict, for bit-for-bit before/after compares."""
    row = await conn.fetchrow(
        f'SELECT * FROM "{schema}".cron_schedules WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
        schedule_id,
    )
    assert row is not None
    return dict(row)


async def jobs_for_identity(
    conn: asyncpg.Connection,
    schema: str,
    identity_key: str,
) -> list[dict[str, Any]]:
    return [
        dict(r)
        for r in await conn.fetch(
            f"SELECT id, actor, queue, status::text AS status, identity_key, payload, "  # noqa: S608  # Why: schema is a test-fixture identifier; identity is $-bound.
            f"scheduled_at, max_attempts, retry_kind::text AS retry_kind "
            f'FROM "{schema}".jobs WHERE identity_key = $1 ORDER BY scheduled_at, id',
            identity_key,
        )
    ]


async def count_jobs(conn: asyncpg.Connection, schema: str, actor: str) -> int:
    total: int | None = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
        actor,
    )
    assert total is not None
    return total


async def server_now(conn: asyncpg.Connection) -> datetime:
    now: datetime | None = await conn.fetchval("SELECT clock_timestamp()")
    assert now is not None
    return now


def hour_floor(now: datetime) -> datetime:
    """The current hour boundary (on-grid for ``0 * * * *``)."""
    return now.replace(minute=0, second=0, microsecond=0)


async def server_hour_floor(conn: asyncpg.Connection) -> datetime:
    """The current hour boundary on the SERVER's clock.

    Cron seeds and due bounds must live in one clock domain: the tick's
    due bound is server-side ``statement_timestamp()``, so a seed taken
    from the test process's clock carries the app↔DB skew into every tick
    decision - a host behind the server seeds the future (nothing due,
    the round fires nothing), a host ahead seeds the past. Same kernel on
    CI today; a different machine tomorrow. Every ``next_fire_at`` a test
    seeds goes through this, never ``datetime.now``.
    """
    return hour_floor(await server_now(conn))


def ten_min_floor(now: datetime) -> datetime:
    """The current 10-minute boundary (on-grid for ``*/10`` and ``*/5``)."""
    return now.replace(minute=now.minute - now.minute % 10, second=0, microsecond=0)


async def server_ten_min_floor(conn: asyncpg.Connection) -> datetime:
    """The current 10-minute boundary on the SERVER's clock.

    Same clock domain as :func:`server_hour_floor`: the tick's due bound is
    server-side ``statement_timestamp()``, so a seed computed from the test
    process's own clock carries the runner↔DB skew into every tick decision.
    At a 10-minute boundary crossing the skew is decisive: a runner clock a
    dozen milliseconds behind the server floors to the PREVIOUS slot, the
    suppressed tick's on-grid advance lands exactly on the boundary the
    server has already crossed, and the strict-future assertion on
    ``next_fire_at`` reds across the crossing (CI, 2026-09-21). Every
    10-minutely seed goes through this, never ``datetime.now``.
    """
    return ten_min_floor(await server_now(conn))


def next_ten_min_boundary(after: datetime) -> datetime:
    """The first 10-minute grid point strictly after *after*."""
    floored = ten_min_floor(after)
    return floored if floored > after else floored + timedelta(minutes=10)


# ── dst fall-back discovery: the drives' dates from the zone's own rules ──


@dataclass(frozen=True, slots=True)
class FallbackTransition:
    """One fall-back transition of a zone, with the repeated wall range the
    scheduler's own :func:`taskq.cron.repeated_range_bounds` answers for it.

    The walls are naive and dated (``range_end`` may sit on the date after
    ``range_start`` - a repeated range that crosses local midnight), the
    instants are UTC.  The stored walls carry ``fold=0`` - a wall's two
    passes are named by the fields, not the fold - so the obvious
    ``wall.replace(tzinfo=zone)`` resolves to the pre-transition occurrence;
    the passes are read through the ``*_utc`` fields or :meth:`fold_instant`,
    which apply the fold explicitly.  A repeated range plays twice: every
    wall inside ``[range_start, range_end)`` occurs once at the
    pre-transition offset (fold 0) and once at the post-transition offset
    (fold 1).
    """

    zone: str
    transition_utc: datetime
    range_start: datetime
    range_end: datetime
    width_minutes: int

    def fold_instant(self, wall: datetime, fold: int) -> datetime:
        """The UTC instant a naive wall inside the repeated range resolves to
        at *fold* (0 = pre-transition offset, 1 = post-transition offset)."""
        return wall.replace(tzinfo=ZoneInfo(self.zone), fold=fold).astimezone(UTC)

    @property
    def range_start_fold0_utc(self) -> datetime:
        """The repeated range's first wall at the pre-transition offset."""
        return self.fold_instant(self.range_start, fold=0)

    @property
    def range_start_fold1_utc(self) -> datetime:
        """The repeated range's first wall at the post-transition offset -
        the fold-1 pass's first slot."""
        return self.fold_instant(self.range_start, fold=1)

    @property
    def last_fold0_slot_utc(self) -> datetime:
        """The repeated range's last wall at the pre-transition offset."""
        return self.fold_instant(self.range_end - timedelta(minutes=1), fold=0)

    @property
    def range_end_utc(self) -> datetime:
        """The first wall past the repeated range - unambiguous, so it
        resolves at the post-transition offset."""
        return self.fold_instant(self.range_end, fold=0)


def _offset_at(instant: datetime, tz: ZoneInfo) -> timedelta:
    """The zone's UTC offset at *instant* - the offset of an aware datetime
    is never None, narrowed here once for the scan's comparisons."""
    offset = instant.astimezone(tz).utcoffset()
    assert offset is not None, "an aware datetime's utcoffset is never None"
    return offset


@cache
def _scan_fallback_transitions(
    zone: str, first_year: int, last_year: int
) -> tuple[FallbackTransition, ...]:
    """The scan behind :func:`fallback_transitions`, memoized per zone and
    window.  The cached value is a tuple - an immutable shape cannot be
    re-dated through a caller's reference."""
    tz = ZoneInfo(zone)
    found: list[FallbackTransition] = []
    step = timedelta(days=1)
    minute = timedelta(minutes=1)
    window_end = datetime(last_year, 1, 1, tzinfo=UTC)
    cursor = datetime(first_year, 1, 1, tzinfo=UTC)
    offset_before = _offset_at(cursor, tz)
    while cursor < window_end:
        probe = cursor + step
        offset_after = _offset_at(probe, tz)
        if offset_after != offset_before:
            # A day-granularity scan cannot miss a transition (real
            # transitions are months apart); this binary search pins it to
            # the minute.
            lo, hi = cursor, probe
            while hi - lo > minute:
                mid = lo + (hi - lo) / 2
                if _offset_at(mid, tz) == offset_before:
                    lo = mid
                else:
                    hi = mid
            transition_utc = hi.replace(second=0, microsecond=0)
            if offset_after < offset_before:
                bounds = repeated_range_bounds(transition_utc.astimezone(tz), tz)
                if bounds is not None:
                    range_start, range_end = bounds
                    # The scheduler's bounds carry the seed wall's fold (the
                    # transition instant resolves as a fold-1 wall), which
                    # would smuggle the later pass into every naive reading
                    # of the stored wall - the stored walls are fold-0.
                    range_start = range_start.replace(fold=0)
                    range_end = range_end.replace(fold=0)
                    width = int((range_end - range_start).total_seconds() // 60)
                    found.append(
                        FallbackTransition(
                            zone=zone,
                            transition_utc=transition_utc,
                            range_start=range_start,
                            range_end=range_end,
                            width_minutes=width,
                        )
                    )
            offset_before = offset_after
        cursor = probe
    return tuple(found)


def fallback_transitions(zone: str, first_year: int, last_year: int) -> list[FallbackTransition]:
    """The zone's fall-back transitions whose repeated wall range starts
    inside the fixed window ``[first_year, last_year)``, discovered from the
    installed zoneinfo.

    The DST drives date their instants from a zone's own rules rather than
    hardcoded calendar dates: a zone's rule is a fact of the installed zone
    database, and that database moves between vintages - a rule change can
    remove a transition a hardcoded date was built on, leaving the drive's
    premise false and the pin red on every vintage that no longer contains
    it.  Discovery over a fixed window keeps the premise true on any vintage
    carrying the zone's history, reads nothing but the named zone, and never
    consults the runner's clock or ``TZ`` environment.  The ranges are
    characterized by the scheduler's own ``repeated_range_bounds`` so a
    drive's walls are the same bounds the tick's delivery hop walks.

    Returns a fresh list per call: the result is the caller's to order or
    trim, and a shared cached list would let one caller's reordering re-date
    every later caller's discovery.
    """
    return list(_scan_fallback_transitions(zone, first_year, last_year))


# ── The wedge: planning-time pause inside the tick's transaction ───────


_WEDGE_STATE: dict[str, object] = {}
"""Set by :func:`wedge_events` before the tick starts; the factories below
read it.  Module-scope mutable state is safe here: tests run sequentially
on the module-scoped event loop and always consume the wedge inside the
awaited tick that set it."""


async def wedge_then_fail() -> dict[str, object]:
    """Payload factory: hold planning open, then fail the schedule.

    Dotted path: ``tests.test_rt_cron_harness.wedge_then_fail``.
    """
    entered = _WEDGE_STATE["entered"]
    gate = _WEDGE_STATE["gate"]
    assert isinstance(entered, asyncio.Event)
    assert isinstance(gate, asyncio.Event)
    entered.set()
    await gate.wait()
    raise RuntimeError("wedge: planned failure after the gate opened")


async def wedge_then_succeed() -> dict[str, object]:
    """Payload factory: hold planning open, then return a payload.

    Dotted path: ``tests.test_rt_cron_harness.wedge_then_succeed``.
    """
    entered = _WEDGE_STATE["entered"]
    gate = _WEDGE_STATE["gate"]
    assert isinstance(entered, asyncio.Event)
    assert isinstance(gate, asyncio.Event)
    entered.set()
    await gate.wait()
    return {"wedged": True}


async def hang_past_factory_timeout() -> dict[str, object]:
    """Payload factory that never returns in time.

    Dotted path: ``tests.test_rt_cron_harness.hang_past_factory_timeout``.
    ``resolve_payload`` wraps async factories in ``asyncio.wait_for(…,
    timeout=5.0)``; this sleeps past it so the tick must cut the planning
    off or hold its transaction (and the cron advisory lock) open forever.
    """
    await asyncio.sleep(30)
    return {}


@contextlib.contextmanager
def wedge_events() -> Generator[tuple[asyncio.Event, asyncio.Event], None, None]:
    """Install the wedge state; yields ``(entered, gate)``.

    ``entered`` fires when the tick reaches the wedged schedule's payload
    resolution (its transaction and advisory lock are open, the due set
    is read); open ``gate`` to let the tick continue.
    """
    entered = asyncio.Event()
    gate = asyncio.Event()
    _WEDGE_STATE["entered"] = entered
    _WEDGE_STATE["gate"] = gate
    try:
        yield entered, gate
    finally:
        _WEDGE_STATE.clear()
