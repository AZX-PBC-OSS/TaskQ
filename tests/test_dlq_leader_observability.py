"""The leader's dead-letter prune sweep and its capped O(open) gauges.

Two behaviours live here, both against real PostgreSQL:

* ``dlq_prune`` — the maintenance leader's only deleter of CLOSED
  dead-letter episodes. It must drain aged closed episodes in bounded
  committed batches, never touch an open episode however old, stay inert
  when ``TASKQ_DLQ_CLOSED_RETENTION_PERIOD`` is ``timedelta(0)``, and obey
  the shared sweep runner's telemetry contract (duration always; row counts
  and the success stamp only when the call returned; a deadline-family
  abort counts on ``record_sweep_timeout``; a tolerated non-deadline error
  warns, counts nothing, and never stops its sibling sweeps).
* the queue-depth loop's dead-letter sampler — depth bounded by
  ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1`` through the open partial index, the
  oldest-episode age exact and ABSENT when no episode is open, a failed
  read isolated from the queue gauges it is sampled beside, and the plan
  served by ``dead_letter_entries_open_entered_idx`` with no sequential
  scan.

The sweep is driven through the production ``_sweep_loop`` (its real tick
table, gates and runner); only the backend's own prune call is faulted
where a test needs a failure, so the tolerance fields and the isolation
under test are the shipped ones. The gauges are observed through a real
OTel reader over the production observation callbacks, never by reading
the module globals.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.otel import collect_metrics
from taskq.worker import _leader_sweeps
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import WorkerDeps
from taskq.worker.leader import MaintenanceLeader

pytestmark = pytest.mark.integration

_SWEEP_INTERVAL = 0.05

#: A queue the sampler test seeds one pending job into, so the queue-depth
#: gauge has a data point whose survival proves the sampler isolation.
_SAMPLED_QUEUE = "dlq_sampled_queue"

#: The row marker the sweep runner emits once every row has had its turn:
#: the ring-prune arm is ungated and steals zero rows on a clean schema, so
#: its duration sample is the pass marker for a "nothing else should run"
#: tick (the tick-table tests' own marker).
_PASS_MARKER = ("duration", "wf_progress_ring_prune")


# ── Job and episode seeding ────────────────────────────────────────────────


async def _pending_job(backend: PostgresBackend, *, queue: str = _SAMPLED_QUEUE) -> None:
    """One pending job, so the queue-depth gauge has a real data point."""
    await backend.enqueue(
        EnqueueArgs(
            id=new_job_id(),
            actor="test_actor",
            queue=queue,
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=None,
            metadata={},
            schedule_to_close=None,
            identity_key=None,
            fairness_key=None,
            idempotency_key=None,
            idempotency_scope="",
            priority=0,
            tags=(),
        )
    )


async def _seed_episode(
    conn: asyncpg.Connection,
    schema: str,
    *,
    state: str = "open",
    entered_age: timedelta = timedelta(seconds=10),
    closed_age: timedelta | None = None,
) -> UUID:
    """One dead-letter episode with a controlled age (open or closed)."""
    return await conn.fetchval(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; every value is a $N bind.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at, closed_at) "
        "VALUES (pg_catalog.uuidv7(), 1, 'test_actor', 'default', 'failed', 'failed', "
        "$1, clock_timestamp() - $2::interval, "
        "CASE WHEN $3::interval IS NULL THEN NULL "
        "ELSE clock_timestamp() - $3::interval END) "
        "RETURNING dead_letter_id",
        state,
        entered_age,
        closed_age,
    )


async def _episode_states(conn: asyncpg.Connection, schema: str) -> list[str]:
    rows = await conn.fetch(
        f'SELECT state FROM "{schema}".dead_letter_entries ORDER BY dead_letter_id'  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
    )
    return [str(row["state"]) for row in rows]


async def _connect(module_pg_schema: ModulePgSchema) -> asyncpg.Connection:
    return await asyncpg.connect(module_pg_schema.pg_dsn)


# ── The sweep loop driver ──────────────────────────────────────────────────


class _PruneFaultBackend:
    """Delegate every backend attribute; fault ONLY the dead-letter prune.

    The delegate's other attributes are the real ``PostgresBackend``'s, so
    the sibling sweeps run their shipped statements and the isolation
    assertions observe the production loop, not a stubbed one. The fault
    is injected at the single call the ``dlq_prune`` row owns.
    """

    def __init__(self, backend: Any, exc: BaseException | None = None) -> None:
        self._backend = backend
        self._exc = exc
        self.calls: list[tuple[timedelta, int]] = []

    async def prune_closed_dead_letters(
        self, retention: timedelta, *, batch_size: int = 1000
    ) -> int:
        self.calls.append((retention, batch_size))
        if self._exc is not None:
            raise self._exc
        return int(await self._backend.prune_closed_dead_letters(retention, batch_size=batch_size))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._backend, name)


def _record_sweep_events(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, ...]]:
    """Record the sweep runner's observable telemetry (metric samples and
    the success/timeout stamps), the tick-table tests' stream shape."""
    events: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_duration",
        lambda name, _start: events.append(("duration", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_rows",
        lambda name, count: events.append(("rows", name, count)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_success",
        lambda name, **_kwargs: events.append(("success", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_timeout",
        lambda name: events.append(("timeout", name)),
    )
    return events


def _deps(app: JobsApp) -> WorkerDeps:
    """The fixture's real deps, leading, with a fast sweep cadence."""
    deps: WorkerDeps = app.deps  # pyright: ignore[reportAssignmentType]  # Why: JobsApp is a NamedTuple of the runtime deps/backend; the testing module types its fields as object under TYPE_CHECKING.
    deps.is_leader.set()
    deps.settings.sweep_interval = _SWEEP_INTERVAL
    return deps


async def _run_sweep_loop_until(
    app: JobsApp,
    *,
    until: Callable[[list[tuple[Any, ...]]], bool],
    events: list[tuple[Any, ...]],
    backend: Any | None = None,
    settings: dict[str, object] | None = None,
) -> None:
    """Run the production ``_sweep_loop`` until *until* observes *events*.

    The wait is on the loop's own observable telemetry, never a wall-clock
    sleep, and the stop is the loop's shutdown event (its documented exit).
    """
    deps = _deps(app)
    if settings:
        for name, value in settings.items():
            setattr(deps.settings, name, value)
    ctx = SweepContext(
        deps=deps,
        backend=backend if backend is not None else app.backend,
        clock=SystemClock(),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: until(events),
            description="the leader sweep loop must reach the state under test",
            timeout=30.0,
        )
    finally:
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def _rows(events: list[tuple[Any, ...]], name: str) -> list[int]:
    return [int(event[2]) for event in events if event[:2] == ("rows", name)]


def _has(events: list[tuple[Any, ...]], event: tuple[Any, ...]) -> bool:
    return any(candidate == event for candidate in events)


# ── The prune sweep ────────────────────────────────────────────────────────


async def test_prune_drains_aged_closed_episodes_in_bounded_batches(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Closed episodes past the retention delete in ``prune_batch_size``
    batches within one tick, and an AGED OPEN episode survives untouched.

    The row-count stream is the bounded-batch evidence: 2, then 1, then the
    empty batch that ends the drain — never one delete of all three, and
    never a count the backend's batch argument did not bound.
    """
    conn = await _connect(module_pg_schema)
    try:
        for _ in range(3):
            await _seed_episode(
                conn,
                module_pg_schema.schema_name,
                state="discarded",
                closed_age=timedelta(days=10),
            )
        await _seed_episode(
            conn,
            module_pg_schema.schema_name,
            state="open",
            entered_age=timedelta(days=10),
        )
    finally:
        await conn.close()

    events = _record_sweep_events(monkeypatch)
    backend = _PruneFaultBackend(clean_jobs_app.backend)
    await _run_sweep_loop_until(
        clean_jobs_app,
        events=events,
        backend=backend,
        settings={
            "dlq_closed_retention_period": timedelta(days=1),
            "prune_batch_size": 2,
        },
        until=lambda seen: _has(seen, _PASS_MARKER),
    )

    assert backend.calls[0] == (timedelta(days=1), 2), (
        "the sweep must hand the backend the configured retention and batch size"
    )
    # The bounded-batch evidence: 2, then 1, then the empty batch that ends
    # the drain — all WITHIN the first tick (before the pass marker), so the
    # drain re-invocation is what produced them, not successive ticks.
    assert _rows(events[: events.index(_PASS_MARKER)], "dlq_prune") == [2, 1, 0]
    # Duration is sampled for every call, including the batches; rows and
    # the success stamp are sampled per returned call (the sample discipline).
    assert events.count(("duration", "dlq_prune")) >= 3
    assert _has(events, ("success", "dlq_prune"))

    conn = await _connect(module_pg_schema)
    try:
        assert await _episode_states(conn, module_pg_schema.schema_name) == ["open"], (
            "the prune must delete every aged CLOSED episode and no open one"
        )
    finally:
        await conn.close()


async def test_zero_retention_disables_the_prune_sweep(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TASKQ_DLQ_CLOSED_RETENTION_PERIOD=0`` is the deletion family's
    zero-means-off sentinel: the row is period-gated out, so it issues no
    call, samples no duration, and nothing is deleted."""
    conn = await _connect(module_pg_schema)
    try:
        await _seed_episode(
            conn,
            module_pg_schema.schema_name,
            state="discarded",
            closed_age=timedelta(days=10),
        )
    finally:
        await conn.close()

    events = _record_sweep_events(monkeypatch)
    backend = _PruneFaultBackend(clean_jobs_app.backend)
    await _run_sweep_loop_until(
        clean_jobs_app,
        events=events,
        backend=backend,
        settings={"dlq_closed_retention_period": timedelta(0)},
        until=lambda seen: _has(seen, _PASS_MARKER),
    )

    assert backend.calls == []
    assert not _has(events, ("duration", "dlq_prune"))
    assert _rows(events, "dlq_prune") == []

    conn = await _connect(module_pg_schema)
    try:
        assert await _episode_states(conn, module_pg_schema.schema_name) == ["discarded"]
    finally:
        await conn.close()


@pytest.mark.parametrize(
    "fault",
    [
        asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
        TimeoutError("client command deadline exceeded"),
    ],
    ids=["server_statement_timeout", "client_command_timeout"],
)
async def test_prune_deadline_family_abort_counts_a_sweep_timeout(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    fault: BaseException,
) -> None:
    """A server- or client-deadline abort of the prune batch records
    ``record_sweep_timeout("dlq_prune")``, still samples duration in
    ``finally``, and never stamps a row count or a success for the aborted
    call. Sibling sweeps in the same tick keep running."""
    events = _record_sweep_events(monkeypatch)
    backend = _PruneFaultBackend(clean_jobs_app.backend, fault)

    with structlog.testing.capture_logs() as captured:
        await _run_sweep_loop_until(
            clean_jobs_app,
            events=events,
            backend=backend,
            until=lambda seen: _has(seen, ("success", "wf_progress_ring_prune")),
        )

    assert backend.calls, "the fault injection point must have been reached"
    assert _has(events, ("timeout", "dlq_prune"))
    assert _has(events, ("duration", "dlq_prune")), (
        "duration must be sampled in finally, including on the failure path"
    )
    assert _rows(events, "dlq_prune") == [], (
        "an aborted call returns no count: a row sample would be indistinguishable "
        "from a healthy empty sweep"
    )
    assert not _has(events, ("success", "dlq_prune")), (
        "the success stamp only moves when the call returned"
    )
    warnings = [
        event
        for event in captured
        if event.get("event") == "sweep-dlq-prune-failed"
        and event.get("kind") == "sweep_dlq_prune_failed"
    ]
    assert warnings, f"the tolerated abort must warn beside the counter: {captured}"
    assert type(fault).__name__ in str(warnings[0].get("error")), (
        "the warning must carry the underlying cause so an operator can debug it"
    )
    # The sibling that runs after the dead-letter row still succeeded, in the
    # same tick: a tolerated abort never stops the sweep loop.
    assert _has(events, ("success", "wf_progress_ring_prune"))


@pytest.mark.parametrize(
    "fault",
    [
        asyncpg.exceptions.UndefinedTableError("relation does not exist"),
        asyncpg.PostgresConnectionError("connection lost"),
    ],
    ids=["undefined_table", "connection_error"],
)
async def test_prune_tolerated_error_warns_without_counting_a_timeout(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    fault: BaseException,
) -> None:
    """A non-deadline tolerated error (the pre-migration ``UndefinedTableError``
    arm, or a transient connection loss) warns, counts NO sweep timeout and
    NO success, and leaves the sibling sweeps running."""
    events = _record_sweep_events(monkeypatch)
    backend = _PruneFaultBackend(clean_jobs_app.backend, fault)

    with structlog.testing.capture_logs() as captured:
        await _run_sweep_loop_until(
            clean_jobs_app,
            events=events,
            backend=backend,
            until=lambda seen: _has(seen, ("success", "wf_progress_ring_prune")),
        )

    assert _has(events, ("duration", "dlq_prune"))
    assert not _has(events, ("timeout", "dlq_prune")), (
        "only the deadline family increments the sweep-timeout counter"
    )
    assert not _has(events, ("success", "dlq_prune"))
    assert _rows(events, "dlq_prune") == []
    warnings = [
        event
        for event in captured
        if event.get("event") == "sweep-dlq-prune-failed"
        and event.get("kind") == "sweep_dlq_prune_failed"
    ]
    assert warnings, f"the tolerated error must warn per tick: {captured}"
    assert type(fault).__name__ in str(warnings[0].get("error"))
    assert _has(events, ("success", "wf_progress_ring_prune"))


# ── The dead-letter sampler ────────────────────────────────────────────────


@pytest.fixture
def gauge_reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemoryMetricReader]:
    """The two dead-letter gauges on a private reader, over the production
    observation callbacks (the demotion suite's pattern)."""
    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter(
        obs_mod.INSTRUMENTATION_NAME,
        otel_mod._version(),  # pyright: ignore[reportPrivateUsage]  # Why: mirrors the gauge registration's instrumentation identity.
    )
    monkeypatch.setattr(otel_mod, "get_meter", lambda: meter)
    otel_mod.set_otel_enabled(True)
    for name, attr, unit, callback in (
        (
            "taskq.jobs.dead_letter_depth",
            "_dead_letter_depth_gauge",
            "1",
            "_observe_dead_letter_depth",
        ),
        (
            "taskq.jobs.dead_letter_oldest_age_seconds",
            "_dead_letter_oldest_age_gauge",
            "s",
            "_observe_dead_letter_oldest_age",
        ),
        ("taskq.queue.depth", "_queue_depth_gauge", "1", "_observe_queue_depth"),
    ):
        monkeypatch.setattr(
            otel_mod,
            attr,
            meter.create_observable_gauge(
                name=name, unit=unit, callbacks=[getattr(otel_mod, callback)]
            ),
        )
    yield reader


def _points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    for metric in collect_metrics(reader):
        if metric.name == name:
            return [p for p in metric.data.data_points if isinstance(p, NumberDataPoint)]
    return []


#: The statement shape that identifies the dead-letter sample, whichever
#: read method the sampler uses (a connection double must model the method
#: surface, not one call site's choice of it).
_DEAD_LETTER_SQL_MARKER = "dead_letter_entries"


class _QueryFaultPool:
    """Delegate the real pool; fault only reads whose SQL carries a marker."""

    def __init__(
        self, pool: Any, exc: BaseException, *, marker: str = _DEAD_LETTER_SQL_MARKER
    ) -> None:
        self._pool = pool
        self._exc = exc
        self._marker = marker

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]
            outer = self

            class _Conn:
                def _check(self, sql: str) -> None:
                    if outer._marker in sql:
                        raise outer._exc

                async def fetch(self, sql: str, *args: object) -> Any:
                    self._check(sql)
                    return await conn.fetch(sql, *args)

                async def fetchrow(self, sql: str, *args: object) -> Any:
                    self._check(sql)
                    return await conn.fetchrow(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(conn, name)

            yield _Conn()


class _BlockingDeadLetterPool:
    """Delegate the real pool and hold the dead-letter read at a barrier."""

    def __init__(self, pool: Any) -> None:
        self._pool = pool
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.scope_exited = asyncio.Event()

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]
            outer = self

            class _Conn:
                async def fetch(self, sql: str, *args: object) -> Any:
                    if _DEAD_LETTER_SQL_MARKER not in sql:
                        return await conn.fetch(sql, *args)
                    outer.started.set()
                    await outer.release.wait()
                    return await conn.fetch(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(conn, name)

            try:
                yield _Conn()
            finally:
                outer.scope_exited.set()


class _RecordingPool:
    """Delegate the real pool and record the dead-letter sample's SQL."""

    def __init__(self, pool: Any) -> None:
        self._pool = pool
        self.queries: list[tuple[str, tuple[object, ...]]] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]
            outer = self

            class _Conn:
                def _record(self, sql: str, args: tuple[object, ...]) -> None:
                    if _DEAD_LETTER_SQL_MARKER in sql:
                        outer.queries.append((sql, args))

                async def fetch(self, sql: str, *args: object) -> Any:
                    self._record(sql, args)
                    return await conn.fetch(sql, *args)

                async def fetchrow(self, sql: str, *args: object) -> Any:
                    self._record(sql, args)
                    return await conn.fetchrow(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(conn, name)

            yield _Conn()


async def _run_queue_depth_tick(
    app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    *,
    pool: Any | None = None,
    wait_for_queue_write: bool = True,
) -> list[tuple[int | None, float | None]]:
    """Run one real queue-depth tick; return the dead-letter writes made."""
    writes: list[tuple[int | None, float | None]] = []
    queue_writes: list[dict[str, int]] = []
    real_update = _leader_sweeps.update_dead_letter_cache
    real_queue_update = _leader_sweeps.update_queue_depth_cache

    def _spy(depth: int | None, oldest_age_seconds: float | None) -> None:
        writes.append((depth, oldest_age_seconds))
        real_update(depth, oldest_age_seconds)

    def _queue_spy(cache: dict[str, int]) -> None:
        queue_writes.append(dict(cache))
        real_queue_update(cache)

    monkeypatch.setattr(_leader_sweeps, "update_dead_letter_cache", _spy)
    monkeypatch.setattr(_leader_sweeps, "update_queue_depth_cache", _queue_spy)
    deps = _deps(app)
    if pool is not None:
        deps.dispatcher_pool = pool  # type: ignore[assignment]  # Why: the structural pool proxy is the only surface the loop touches (acquire(timeout=)).
    ctx = SweepContext(deps=deps, backend=app.backend, clock=SystemClock(), worker_id=new_uuid())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._queue_depth_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            # Successful ticks write the dead-letter sample inside the
            # connection scope and the queue gauges after it; waiting for the
            # last one makes "the tick completed" true. A failure-path test
            # can instead stop at the dead-letter clear it is asserting.
            lambda: len(writes) >= 1 and (len(queue_writes) >= 1 or not wait_for_queue_write),
            description="the queue-depth loop must finish a sampling tick",
            timeout=30.0,
        )
    finally:
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    return writes


async def test_sampler_publishes_open_depth_and_oldest_episode_age(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """Depth counts OPEN episodes only; the age is the OLDEST open episode's,
    measured against the database clock. Closed episodes never contribute."""
    conn = await _connect(module_pg_schema)
    try:
        for seconds in (1_000, 10, 100):
            await _seed_episode(
                conn,
                module_pg_schema.schema_name,
                entered_age=timedelta(seconds=seconds),
            )
        await _seed_episode(
            conn,
            module_pg_schema.schema_name,
            state="discarded",
            closed_age=timedelta(days=1),
        )
    finally:
        await conn.close()

    writes = await _run_queue_depth_tick(clean_jobs_app, monkeypatch)

    depth, oldest_age = writes[0]
    assert depth == 3, "closed episodes are not part of the open-queue depth"
    assert oldest_age is not None and 1_000 <= oldest_age < 1_100, (
        f"the age must be the oldest open episode's, in seconds: {oldest_age}"
    )
    assert [p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_depth")] == [3]
    ages = [p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds")]
    assert len(ages) == 1 and 1_000 <= ages[0] < 1_100


async def test_sampler_publishes_no_age_when_no_episode_is_open(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """An empty open queue is depth 0 and NO age series at all: there is no
    age to report, so a fabricated 0 would read as "an episode just arrived"."""
    conn = await _connect(module_pg_schema)
    try:
        await _seed_episode(
            conn,
            module_pg_schema.schema_name,
            state="discarded",
            closed_age=timedelta(days=1),
        )
    finally:
        await conn.close()

    writes = await _run_queue_depth_tick(clean_jobs_app, monkeypatch)

    assert writes[0] == (0, None)
    assert [p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_depth")] == [0]
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []


async def test_sampler_detects_saturation_one_row_past_the_cap(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A backlog deeper than the cap reads exactly ``cap + 1``: the sample
    stays O(cap) and the alert's threshold is reachable even when saturated."""
    conn = await _connect(module_pg_schema)
    try:
        await conn.execute(
            f'INSERT INTO "{module_pg_schema.schema_name}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "entered_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'test_actor', 'default', 'failed', 'failed', "
            "clock_timestamp() "
            f"FROM generate_series(1, {DEAD_LETTER_DEPTH_SAMPLE_CAP + 500})"
        )
    finally:
        await conn.close()

    await _run_queue_depth_tick(clean_jobs_app, monkeypatch)

    points = _points(gauge_reader, "taskq.jobs.dead_letter_depth")
    assert [p.value for p in points] == [DEAD_LETTER_DEPTH_SAMPLE_CAP + 1]
    for point in points:
        assert dict(point.attributes or {}) == {}, (
            "the depth gauge is label-less: a per-episode dimension would be unbounded cardinality"
        )


async def test_sampler_failure_is_isolated_from_the_queue_gauges(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A failed dead-letter read counts on the sampler's own sweep timeout,
    clears both dead-letter gauges, and costs the tick none of the queue
    gauges sampled beside it."""
    obs_mod.update_dead_letter_cache(7, 120.0)
    await _pending_job(clean_jobs_app.backend)
    failures: list[tuple[str, str, BaseException]] = []
    monkeypatch.setattr(
        _leader_sweeps,
        "_sampler_read_failed",
        lambda _ctx, name, event, exc: failures.append((name, event, exc)),
    )
    fault = RuntimeError("dead-letter read failed")
    writes = await _run_queue_depth_tick(
        clean_jobs_app,
        monkeypatch,
        pool=_QueryFaultPool(clean_jobs_app.deps.dispatcher_pool, fault),  # pyright: ignore[reportPrivateUsage,reportAttributeAccessIssue]  # Why: the fixture's real dispatcher pool is the proxy's delegate.
    )

    assert writes == [(None, None)], "a failed read clears both gauges, never freezes them"
    assert failures == [("dead_letter", "dead-letter-sampling-failed", fault)]
    assert _points(gauge_reader, "taskq.jobs.dead_letter_depth") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []
    depths = [p.value for p in _points(gauge_reader, "taskq.queue.depth")]
    assert depths == [1], (
        "the queue-depth gauges must still publish on a tick whose dead-letter read failed"
    )


async def test_queue_tick_failure_clears_a_previous_dead_letter_sample(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A failure before the DLQ read must not freeze its previous sample."""
    obs_mod.update_dead_letter_cache(7, 120.0)
    assert [p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_depth")] == [7]

    writes = await _run_queue_depth_tick(
        clean_jobs_app,
        monkeypatch,
        pool=_QueryFaultPool(
            clean_jobs_app.deps.dispatcher_pool,  # pyright: ignore[reportPrivateUsage,reportAttributeAccessIssue]  # Why: the fixture's real dispatcher pool is the proxy's delegate.
            RuntimeError("queue-depth read failed"),
            marker="SELECT queue, count(*) FROM",
        ),
        wait_for_queue_write=False,
    )

    assert writes == [(None, None)]
    assert _points(gauge_reader, "taskq.jobs.dead_letter_depth") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []


async def test_demotion_during_sampler_read_does_not_republish_dead_letter_gauges(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A read that started before demotion must not publish after it.

    The demotion clear is synchronous, but the database read is not. Without
    a leadership check at the publication boundary, releasing this read
    repopulates both caches after `_demote()` cleared them and the follower
    exports that stale sample indefinitely.
    """
    conn = await _connect(module_pg_schema)
    try:
        await _seed_episode(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()

    deps = _deps(clean_jobs_app)
    pool = _BlockingDeadLetterPool(deps.dispatcher_pool)  # pyright: ignore[reportPrivateUsage,reportAttributeAccessIssue]  # Why: the fixture's real dispatcher pool is the proxy's delegate.
    deps.dispatcher_pool = pool  # type: ignore[assignment]  # Why: the structural pool proxy is the only surface the loop touches (acquire(timeout=)).
    worker_id = new_uuid()
    leader = MaintenanceLeader(
        deps,
        worker_id,
        clean_jobs_app.backend,
        clock=SystemClock(),
    )
    writes: list[tuple[int | None, float | None]] = []
    real_update = _leader_sweeps.update_dead_letter_cache

    def _record_write(depth: int | None, oldest_age_seconds: float | None) -> None:
        writes.append((depth, oldest_age_seconds))
        real_update(depth, oldest_age_seconds)

    monkeypatch.setattr(_leader_sweeps, "update_dead_letter_cache", _record_write)
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_depth_loop(shutdown))  # pyright: ignore[reportPrivateUsage]  # Why: the production sampler is the surface under test.
    try:
        await asyncio.wait_for(pool.started.wait(), timeout=5.0)
        leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: the production demotion boundary is the surface under test.
        assert _points(gauge_reader, "taskq.jobs.dead_letter_depth") == []
        assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []

        pool.release.set()
        await asyncio.wait_for(pool.scope_exited.wait(), timeout=5.0)

        assert writes == [], "a sample completed after demotion must not be published"
        assert _points(gauge_reader, "taskq.jobs.dead_letter_depth") == []
        assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []
    finally:
        pool.release.set()
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_sampler_plan_is_served_by_the_open_index_with_no_sequential_scan(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``EXPLAIN (ANALYZE, BUFFERS)`` on the sampler's own statement: both the
    capped depth arm and the oldest-age arm ride
    ``dead_letter_entries_open_entered_idx`` and nothing sequentially scans
    the episode table, with a closed-dominated population present."""
    conn = await _connect(module_pg_schema)
    try:
        schema = module_pg_schema.schema_name
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "state, entered_at, closed_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
            "'discarded', clock_timestamp() - interval '1 hour', "
            "clock_timestamp() - interval '1 day' FROM generate_series(1, 3000)"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "entered_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'test_actor', 'default', 'failed', 'failed', "
            "clock_timestamp() FROM generate_series(1, 30000)"
        )
        await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')

        pool = _RecordingPool(clean_jobs_app.deps.dispatcher_pool)  # pyright: ignore[reportPrivateUsage,reportAttributeAccessIssue]  # Why: the fixture's real dispatcher pool is the proxy's delegate.
        await _run_queue_depth_tick(clean_jobs_app, monkeypatch, pool=pool)
        assert pool.queries, "the sampler issued no statement"
        sql, args = pool.queries[0]
        assert args == (DEAD_LETTER_DEPTH_SAMPLE_CAP + 1,), (
            "the depth arm must be bounded at cap + 1 rows"
        )

        plan_rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", *args)
    finally:
        await conn.close()

    plan = "\n".join(str(row["QUERY PLAN"]) for row in plan_rows)
    assert "dead_letter_entries_open_entered_idx" in plan, plan
    assert not re.search(r"Seq Scan on dead_letter_entries\b", plan), plan
    assert plan.count("Index Only Scan") >= 2, (
        "both the capped depth arm and the oldest-age arm must be index reads: " + plan
    )
    assert "Limit" in plan, "the depth arm's LIMIT is what bounds the read: " + plan
