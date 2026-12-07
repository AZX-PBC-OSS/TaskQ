"""The leader's dead-letter prune sweep and its capped O(open) gauges.

Three behaviours live here, all against real PostgreSQL:

* ``dlq_prune`` — the maintenance leader's only deleter of CLOSED
  dead-letter episodes. It must drain aged closed episodes in bounded
  committed batches, never touch an open episode however old, stay inert
  when ``TASKQ_DLQ_CLOSED_RETENTION_PERIOD`` is ``timedelta(0)``, report the
  legacy verdicts it resolves only after the batch commits (counter per
  verdict, one structured log, silent steady state), and obey the shared
  sweep runner's telemetry contract (duration always; row counts and the
  success stamp only when the call returned; a deadline-family abort counts
  on ``record_sweep_timeout``; a tolerated non-deadline error warns, counts
  nothing, and never stops its sibling sweeps; a schema mismatch reaches the
  unexpected-error backstop, since boot refuses to start on pending pre-phase
  migrations).
* the queue-depth loop's dead-letter sampler — depth bounded by
  ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1`` through the open partial index, the
  oldest-episode age exact and ABSENT when no episode is open, a failed
  read isolated from the queue gauges it is sampled beside, and the plan
  served by ``dead_letter_entries_open_entered_idx`` with no sequential
  scan.
* the same tick's prune-backlog sampler — the closed episodes the prune
  owes (aged ready rows, and legacy rows whose verdict is still unset),
  capped per state through the 01.00.52_04 candidate indexes, with its own
  absent-when-nothing-is-owed age, isolated from the open pair so its failure
  (or a disabled retention) costs the triage gauges nothing.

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
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs as obs_mod
from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker import _leader_sweeps, _transient
from taskq.worker._leader_shared import SweepContext
from taskq.worker.leader import MaintenanceLeader
from tests._dlq_leader_drivers import (
    PASS_MARKER as _PASS_MARKER,
)
from tests._dlq_leader_drivers import (
    bind_counter as _bind_counter,
)
from tests._dlq_leader_drivers import (
    bind_gauges as _bind_gauges,
)
from tests._dlq_leader_drivers import (
    has_event as _has,
)
from tests._dlq_leader_drivers import (
    leading_deps as _deps,
)
from tests._dlq_leader_drivers import (
    metric_points as _points,
)
from tests._dlq_leader_drivers import (
    record_sweep_events as _record_sweep_events,
)
from tests._dlq_leader_drivers import (
    run_queue_depth_tick as _run_queue_depth_tick,
)
from tests._dlq_leader_drivers import (
    run_sweep_loop_until as _run_sweep_loop_until,
)

pytestmark = pytest.mark.integration

#: A queue the sampler test seeds one pending job into, so the queue-depth
#: gauge has a data point whose survival proves the sampler isolation.
_SAMPLED_QUEUE = "dlq_sampled_queue"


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


async def _seed_unverified_redriven_episode(
    conn: asyncpg.Connection,
    schema: str,
    *,
    source_job_id: UUID,
    closed_age: timedelta,
) -> UUID:
    """One aged ``'redriven'`` episode whose verdict is NULL: the
    pre-01.00.52 shape the prune's legacy arm resolves.

    The installed stamp trigger would verify the row on insert, so the
    verdict is cleared afterwards with the one UPDATE that does not fire it
    (the trigger is ``UPDATE OF state``; this touches only the verdict).
    """
    dead_letter_id: UUID = await conn.fetchval(
        f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; every value is a $N bind.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at, closed_at) "
        "VALUES ($1, 1, 'test_actor', 'default', 'failed', 'failed', 'redriven', "
        "clock_timestamp() - $2::interval - $2::interval, clock_timestamp() - $2::interval) "
        "RETURNING dead_letter_id",
        source_job_id,
        closed_age,
    )
    await conn.execute(
        f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
        "SET source_in_hot_jobs = NULL WHERE dead_letter_id = $1",
        dead_letter_id,
    )
    return dead_letter_id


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


def _rows(events: list[tuple[Any, ...]], name: str) -> list[int]:
    return [int(event[2]) for event in events if event[:2] == ("rows", name)]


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
        asyncpg.PostgresConnectionError("connection lost"),
    ],
    ids=["connection_error"],
)
async def test_prune_tolerated_error_warns_without_counting_a_timeout(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    fault: BaseException,
) -> None:
    """A non-deadline tolerated error warns, counts NO sweep timeout and
    NO success, and leaves the sibling sweeps running.

    The tolerance set is the shared transient family only: a connection
    loss mid-prune is a recoverable transport fault, so the next tick
    retries it. Schema mismatch is deliberately absent — boot refuses to
    start while any pre-phase migration is pending, so a missing table or
    column during the prune is never a rolling-deploy steady state (see
    the backstop tests below).
    """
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


async def _drive_prune_fault_to_the_backstop(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    fault: BaseException,
) -> None:
    """Run the production sweep loop against a dlq_prune that raises *fault*.

    The loop must abort with the fault raised (advancing
    ``UnexpectedLoopErrorGuard`` with the streak cap at 1) instead of
    warning per tick and letting the tick continue.
    """
    monkeypatch.setattr(_transient, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 1)
    events = _record_sweep_events(monkeypatch)
    backend = _PruneFaultBackend(clean_jobs_app.backend, fault)
    ctx = SweepContext(
        deps=_deps(clean_jobs_app),
        backend=backend,  # type: ignore[arg-type]  # Why: _PruneFaultBackend delegates the real PostgresBackend surface and faults only prune_closed_dead_letters.
        clock=SystemClock(),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))  # pyright: ignore[reportPrivateUsage]  # Why: the production sweep loop is the surface under test.
    try:
        await wait_for_condition(
            lambda: task.done() or _has(events, _PASS_MARKER),
            description="dlq_prune must either abort the loop or finish a tick",
            timeout=10.0,
        )
        assert task.done(), (
            f"{type(fault).__name__} on dlq_prune was swallowed as a tolerated error "
            "and let the sweep tick continue instead of advancing UnexpectedLoopErrorGuard"
        )
        with pytest.raises(type(fault)):
            await task
    finally:
        shutdown.set()
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError, asyncpg.exceptions.PostgresError):
            await task

    assert _has(events, ("duration", "dlq_prune"))
    assert not _has(events, ("success", "dlq_prune"))
    assert _rows(events, "dlq_prune") == []


async def test_prune_undefined_column_error_reaches_unexpected_error_backstop(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``UndefinedColumnError`` on ``dlq_prune`` is never a tolerated steady state.

    Worker boot refuses to start whenever any pre-phase migration is pending,
    so a missing column during ``dlq_prune`` indicates schema drift or a SQL
    defect and must advance the unexpected-error guard rather than warning
    indefinitely with pruning silently disabled.
    """
    await _drive_prune_fault_to_the_backstop(
        clean_jobs_app,
        monkeypatch,
        asyncpg.exceptions.UndefinedColumnError('column "source_in_hot_jobs" does not exist'),
    )


async def test_prune_undefined_table_error_reaches_unexpected_error_backstop(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``UndefinedTableError`` on ``dlq_prune`` reaches the same backstop.

    The prune's table arrives with the 01.00.48 round — itself a pre-phase
    migration the boot guard refuses to start without — so a missing
    ``dead_letter_entries`` after boot is the same schema-drift class as the
    missing column: it must stop the loop loudly, not warn per tick with
    pruning silently disabled.
    """
    await _drive_prune_fault_to_the_backstop(
        clean_jobs_app,
        monkeypatch,
        asyncpg.exceptions.UndefinedTableError('relation "dead_letter_entries" does not exist'),
    )


async def test_prune_classifies_legacy_rows_with_committed_counts_and_a_structured_log(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One prune batch that resolves legacy rows counts each verdict and
    logs the batch once — after the transaction commits — and a batch that
    resolves nothing stays silent: steady state is zero log noise, and a
    rolled-back batch can never report progress it did not keep.

    Before this counter the classify arm's work was invisible: a batch that
    parked every candidate legacy row returned 0 deleted, byte-identical to
    an idle tick, so a legacy estate draining at the batch bound read as a
    prune doing nothing at all.
    """
    schema = module_pg_schema.schema_name
    conn = await _connect(module_pg_schema)
    try:
        hot_source: UUID = await conn.fetchval(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, finished_at) "
            "VALUES (pg_catalog.uuidv7(), 'test_actor', 'default', '{}'::jsonb, "
            "'failed', 1, 3, 'transient', clock_timestamp()) RETURNING id"
        )
        retained_id = await _seed_unverified_redriven_episode(
            conn, schema, source_job_id=hot_source, closed_age=timedelta(days=10)
        )
        deleted_id = await _seed_unverified_redriven_episode(
            conn, schema, source_job_id=new_uuid(), closed_age=timedelta(days=9)
        )
    finally:
        await conn.close()

    reader = _bind_counter(
        monkeypatch, "_dead_letter_classified", "taskq.jobs.dead_letter_classified"
    )

    with structlog.testing.capture_logs() as captured:
        deleted = await clean_jobs_app.backend.prune_closed_dead_letters(
            timedelta(days=1), batch_size=10
        )

    assert deleted == 1, "the absent-source row deletes; the hot-source row parks TRUE"
    classified = {
        (dict(p.attributes or {}).get("verdict"), p.value)
        for p in _points(reader, "taskq.jobs.dead_letter_classified")
    }
    assert classified == {("prune_ready", 1.0), ("retained", 1.0)}, classified
    logs = [event for event in captured if event.get("event") == "dlq-legacy-classified"]
    assert len(logs) == 1, captured
    assert logs[0]["kind"] == "dlq_legacy_classified"
    assert (logs[0]["classified"], logs[0]["retained"], logs[0]["prune_ready"]) == (2, 1, 1)

    conn = await _connect(module_pg_schema)
    try:
        parked = await conn.fetchval(
            f'SELECT source_in_hot_jobs FROM "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            "WHERE dead_letter_id = $1",
            retained_id,
        )
        assert parked is True, "the hot-source row is parked out of both candidate indexes"
    finally:
        await conn.close()
    assert await clean_jobs_app.backend.get_dead_letter(deleted_id) is None

    # A batch that resolves nothing is silent: no counter movement, no log.
    with structlog.testing.capture_logs() as steady:
        again = await clean_jobs_app.backend.prune_closed_dead_letters(
            timedelta(days=1), batch_size=10
        )
    assert again == 0
    assert not [event for event in steady if event.get("event") == "dlq-legacy-classified"]
    still = {
        (dict(p.attributes or {}).get("verdict"), p.value)
        for p in _points(reader, "taskq.jobs.dead_letter_classified")
    }
    assert still == {("prune_ready", 1.0), ("retained", 1.0)}, still


async def test_prune_classification_rollback_emits_no_progress_telemetry(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure after classification rolls back its verdict and stays silent.

    The legacy delete is after the classification write in the same transaction.
    Faulting that real statement proves the counter and log cannot report the
    tentative verdict before the transaction commits.
    """
    schema = module_pg_schema.schema_name
    conn = await _connect(module_pg_schema)
    try:
        episode_id = await _seed_unverified_redriven_episode(
            conn, schema, source_job_id=new_uuid(), closed_age=timedelta(days=10)
        )
        # Reject the delete only after classification has stamped FALSE. This
        # faults the real post-classification write without coupling the test
        # to the prune statement's text.
        await conn.execute(
            f'CREATE FUNCTION "{schema}".reject_prune_ready_episode_delete() '
            "RETURNS pg_catalog.trigger LANGUAGE plpgsql AS $$ "
            "BEGIN RAISE EXCEPTION 'legacy delete rejected'; END $$"
        )
        await conn.execute(
            f"CREATE TRIGGER reject_prune_ready_episode_delete "
            f'BEFORE DELETE ON "{schema}".dead_letter_entries '
            "FOR EACH ROW WHEN (OLD.source_in_hot_jobs IS FALSE) "
            f'EXECUTE FUNCTION "{schema}".reject_prune_ready_episode_delete()'
        )
        reader = _bind_counter(
            monkeypatch, "_dead_letter_classified", "taskq.jobs.dead_letter_classified"
        )

        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(asyncpg.RaiseError, match="legacy delete rejected"),
        ):
            await clean_jobs_app.backend.prune_closed_dead_letters(timedelta(days=1), batch_size=10)

        assert _points(reader, "taskq.jobs.dead_letter_classified") == []
        assert not [event for event in captured if event.get("event") == "dlq-legacy-classified"]
        episode = await conn.fetchrow(
            f'SELECT source_in_hot_jobs FROM "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            "WHERE dead_letter_id = $1",
            episode_id,
        )
        assert episode is not None, "the rolled-back episode must still exist"
        assert episode["source_in_hot_jobs"] is None, (
            "the failed delete must roll the tentative FALSE verdict back too"
        )
    finally:
        await conn.execute(
            f"DROP TRIGGER IF EXISTS reject_prune_ready_episode_delete "
            f'ON "{schema}".dead_letter_entries'
        )
        await conn.execute(
            f'DROP FUNCTION IF EXISTS "{schema}".reject_prune_ready_episode_delete()'
        )
        await conn.close()


# ── The dead-letter sampler ────────────────────────────────────────────────


@pytest.fixture
def gauge_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    """The dead-letter gauges (open pair and prune-backlog pair) and the
    queue depth on a private reader, over the production observation
    callbacks."""
    return _bind_gauges(
        monkeypatch,
        "taskq.jobs.dead_letter_depth",
        "taskq.jobs.dead_letter_oldest_age_seconds",
        "taskq.jobs.dead_letter_prune_backlog",
        "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds",
        "taskq.queue.depth",
    )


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


def _state_point(points: list[NumberDataPoint], state: str) -> int:
    """The value of one ``state``-labelled point in a labelled gauge sample."""
    matches = [p for p in points if dict(p.attributes or {}) == {"state": state}]
    assert len(matches) == 1, (state, [(p.attributes, p.value) for p in points])
    return int(matches[0].value)


async def test_prune_backlog_sampler_publishes_both_states_and_the_oldest_eligible_age(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """The prune backlog publishes its two states from one statement, and
    the oldest eligible age is the oldest aged row's, measured on the
    database clock: ``ready`` counts aged discarded/source_reopened rows and
    redriven rows whose source is gone, while a retained hot-source row is
    excluded; ``unverified`` is the aged legacy work still owed a verdict."""
    schema = module_pg_schema.schema_name
    conn = await _connect(module_pg_schema)
    try:
        await _seed_episode(conn, schema, state="discarded", closed_age=timedelta(days=10))
        await _seed_episode(conn, schema, state="source_reopened", closed_age=timedelta(days=8))
        # With no source row in hot jobs, the stamp trigger marks this redriven
        # episode FALSE: it belongs to ready, and its age is the oldest owed.
        await _seed_episode(conn, schema, state="redriven", closed_age=timedelta(days=12))
        await _seed_unverified_redriven_episode(
            conn, schema, source_job_id=new_uuid(), closed_age=timedelta(days=5)
        )
        hot_source: UUID = await conn.fetchval(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, finished_at) "
            "VALUES (pg_catalog.uuidv7(), 'test_actor', 'default', '{}'::jsonb, "
            "'failed', 1, 3, 'transient', clock_timestamp()) RETURNING id"
        )
        retained_id = await _seed_unverified_redriven_episode(
            conn, schema, source_job_id=hot_source, closed_age=timedelta(days=20)
        )
        await conn.execute(
            f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the id is $1-bound.
            "SET source_in_hot_jobs = TRUE WHERE dead_letter_id = $1",
            retained_id,
        )
        # A closed row inside the retention window is not owed a prune: it
        # must appear in no count and contribute no age.
        await _seed_episode(conn, schema, state="discarded", closed_age=timedelta(hours=1))
    finally:
        await conn.close()
    clean_jobs_app.deps.settings.dlq_closed_retention_period = timedelta(days=1)

    await _run_queue_depth_tick(clean_jobs_app, monkeypatch)

    backlog = _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog")
    assert _state_point(backlog, "ready") == 3
    assert _state_point(backlog, "unverified") == 1
    ages = [
        p.value
        for p in _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds")
    ]
    assert len(ages) == 1 and 12 * 86_400 <= ages[0] < 12 * 86_400 + 600, (
        f"the age must be the oldest eligible episode's, in seconds: {ages}"
    )


async def test_prune_backlog_sampler_saturates_one_row_past_the_cap_per_state(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """Each state's count is capped at ``cap + 1``: the read stays O(cap)
    per state and a saturated value is distinguishable from an
    exactly-at-cap backlog — the same discipline the open depth follows."""
    schema = module_pg_schema.schema_name
    conn = await _connect(module_pg_schema)
    try:
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "state, entered_at, closed_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'test_actor', 'default', 'failed', 'failed', "
            "'discarded', clock_timestamp() - interval '2 days', "
            "clock_timestamp() - interval '10 days' "
            f"FROM generate_series(1, {DEAD_LETTER_DEPTH_SAMPLE_CAP + 500})"
        )
        for _ in range(3):
            await _seed_unverified_redriven_episode(
                conn, schema, source_job_id=new_uuid(), closed_age=timedelta(days=9)
            )
    finally:
        await conn.close()
    clean_jobs_app.deps.settings.dlq_closed_retention_period = timedelta(days=1)

    await _run_queue_depth_tick(clean_jobs_app, monkeypatch)

    backlog = _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog")
    assert _state_point(backlog, "ready") == DEAD_LETTER_DEPTH_SAMPLE_CAP + 1
    assert _state_point(backlog, "unverified") == 3


async def test_prune_backlog_age_is_absent_when_nothing_is_prune_eligible(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """Nothing owed a prune: both states publish 0 — an active claim, the
    read happened — while the age series is ABSENT, the empty-not-zero
    convention (a fabricated 0 would read as an episode that just became
    eligible)."""
    schema = module_pg_schema.schema_name
    conn = await _connect(module_pg_schema)
    try:
        await _seed_episode(conn, schema, state="discarded", closed_age=timedelta(hours=1))
    finally:
        await conn.close()
    clean_jobs_app.deps.settings.dlq_closed_retention_period = timedelta(days=1)

    await _run_queue_depth_tick(clean_jobs_app, monkeypatch)

    backlog = _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog")
    assert _state_point(backlog, "ready") == 0
    assert _state_point(backlog, "unverified") == 0
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds") == []


async def test_zero_retention_clears_the_prune_backlog_gauges(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """``TASKQ_DLQ_CLOSED_RETENTION_PERIOD=0`` disables the prune and its
    backlog claim together: a previous sample goes ABSENT, not frozen — a
    frozen backlog would read as work still owed under a sweep that no
    longer runs."""
    obs_mod.update_dead_letter_prune_backlog_cache({"ready": 3, "unverified": 2}, 2_400.0)
    clean_jobs_app.deps.settings.dlq_closed_retention_period = timedelta(0)

    await _run_queue_depth_tick(clean_jobs_app, monkeypatch)

    assert _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds") == []


async def test_sampler_failure_is_isolated_from_the_queue_gauges(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A failed dead-letter read counts on the sampler's own sweep timeout,
    clears all four dead-letter gauges, and costs the tick none of the queue
    gauges sampled beside it.

    The blanket fault trips both dead-letter reads in the tick (the open
    sample and the prune-backlog sample), so each clears its own pair and
    each counts its own loss under the shared ``dead_letter`` sampler name
    — the log events name which read failed.
    """
    obs_mod.update_dead_letter_cache(7, 120.0)
    obs_mod.update_dead_letter_prune_backlog_cache({"ready": 3, "unverified": 2}, 2_400.0)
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

    assert writes == [(None, None)], "a failed read clears both open gauges, never freezes them"
    assert failures == [
        ("dead_letter", "dead-letter-sampling-failed", fault),
        ("dead_letter", "dead-letter-prune-backlog-sampling-failed", fault),
    ]
    assert _points(gauge_reader, "taskq.jobs.dead_letter_depth") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds") == []
    depths = [p.value for p in _points(gauge_reader, "taskq.queue.depth")]
    assert depths == [1], (
        "the queue-depth gauges must still publish on a tick whose dead-letter read failed"
    )


async def test_prune_backlog_failure_is_isolated_from_the_open_dead_letter_gauges(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A failed prune-backlog read clears only its own pair: the open
    triage gauges sampled beside it in the same tick still publish, and
    the loss counts under the shared ``dead_letter`` sampler name with its
    own log event.

    A prune-backlog failure that also blanked the open pair would mute
    ``TaskQDeadLetterDepthHigh`` / ``TaskQDeadLetterAgeHigh`` — the coupling
    the statement split exists to prevent.
    """
    conn = await _connect(module_pg_schema)
    try:
        await _seed_episode(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    obs_mod.update_dead_letter_prune_backlog_cache({"ready": 3, "unverified": 2}, 2_400.0)
    failures: list[tuple[str, str, BaseException]] = []
    monkeypatch.setattr(
        _leader_sweeps,
        "_sampler_read_failed",
        lambda _ctx, name, event, exc: failures.append((name, event, exc)),
    )
    fault = RuntimeError("prune-backlog read failed")

    writes = await _run_queue_depth_tick(
        clean_jobs_app,
        monkeypatch,
        # The open sample's statement reads ``state = 'open'`` before any
        # verdict column; the prune-backlog statement is the one reading
        # ``source_in_hot_jobs``, so the marker faults only it.
        pool=_QueryFaultPool(
            clean_jobs_app.deps.dispatcher_pool,  # pyright: ignore[reportPrivateUsage,reportAttributeAccessIssue]  # Why: the fixture's real dispatcher pool is the proxy's delegate.
            fault,
            marker="source_in_hot_jobs",
        ),
    )

    assert failures == [("dead_letter", "dead-letter-prune-backlog-sampling-failed", fault)], (
        failures
    )
    assert len(writes) == 1 and writes[0][0] == 1, (
        f"the open sample must still publish beside the failed backlog read: {writes}"
    )
    assert [p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_depth")] == [1]
    ages = [p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds")]
    assert ages and ages[0] > 0
    assert _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds") == []


async def test_queue_tick_failure_clears_a_previous_dead_letter_sample(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A failure before the dead-letter reads must not freeze their previous
    samples — the outer clear covers the prune-backlog pair as well."""
    obs_mod.update_dead_letter_cache(7, 120.0)
    obs_mod.update_dead_letter_prune_backlog_cache({"ready": 3, "unverified": 2}, 2_400.0)
    assert [p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_depth")] == [7]
    assert sorted(
        p.value for p in _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog")
    ) == [
        2,
        3,
    ]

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
    assert _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog") == []
    assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds") == []


async def test_demotion_during_sampler_read_does_not_republish_dead_letter_gauges(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    gauge_reader: InMemoryMetricReader,
) -> None:
    """A read that started before demotion must not publish after it.

    The demotion clear is synchronous, but the database reads are not. Without
    a leadership check at each publication boundary, releasing the held reads
    repopulates the caches after `_demote()` cleared them — both the open
    pair and the prune-backlog pair — and the follower exports that stale
    sample indefinitely.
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
    backlog_writes: list[tuple[dict[str, int] | None, float | None]] = []
    real_update = obs_mod.update_dead_letter_cache
    real_update_backlog = obs_mod.update_dead_letter_prune_backlog_cache

    def _record_write(depth: int | None, oldest_age_seconds: float | None) -> None:
        writes.append((depth, oldest_age_seconds))
        real_update(depth, oldest_age_seconds)

    def _record_backlog_write(
        counts: dict[str, int] | None, oldest_age_seconds: float | None
    ) -> None:
        backlog_writes.append((counts, oldest_age_seconds))
        real_update_backlog(counts, oldest_age_seconds)

    monkeypatch.setattr(_leader_sweeps, "update_dead_letter_cache", _record_write)
    monkeypatch.setattr(
        _leader_sweeps, "update_dead_letter_prune_backlog_cache", _record_backlog_write
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_depth_loop(shutdown))  # pyright: ignore[reportPrivateUsage]  # Why: the production sampler is the surface under test.
    try:
        await asyncio.wait_for(pool.started.wait(), timeout=5.0)
        leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: the production demotion boundary is the surface under test.
        assert _points(gauge_reader, "taskq.jobs.dead_letter_depth") == []
        assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []
        assert _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog") == []
        assert (
            _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds") == []
        )

        pool.release.set()
        await asyncio.wait_for(pool.scope_exited.wait(), timeout=5.0)

        assert writes == [], "a sample completed after demotion must not be published"
        assert backlog_writes == [], (
            "a prune-backlog sample completed after demotion must not be published"
        )
        assert _points(gauge_reader, "taskq.jobs.dead_letter_depth") == []
        assert _points(gauge_reader, "taskq.jobs.dead_letter_oldest_age_seconds") == []
        assert _points(gauge_reader, "taskq.jobs.dead_letter_prune_backlog") == []
        assert (
            _points(gauge_reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds") == []
        )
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


async def test_prune_backlog_plan_is_served_by_the_two_candidate_indexes_with_no_sequential_scan(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``EXPLAIN (ANALYZE, BUFFERS)`` on the prune-backlog sampler's own
    statement: both capped count arms and both oldest-age arms ride the
    01.00.52_04 candidate indexes, and nothing sequentially scans the
    episode table, with a closed-dominated population present.

    A count that degraded to a sequential walk would re-read the whole
    closed history every ``queue_depth_interval`` tick — the exact cost the
    two partial indexes exist to bound."""
    conn = await _connect(module_pg_schema)
    try:
        schema = module_pg_schema.schema_name
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "state, entered_at, closed_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'bulk_actor', 'bulk_queue', 'failed', 'failed', "
            "'discarded', clock_timestamp() - interval '2 hours', "
            "clock_timestamp() - interval '10 days' FROM generate_series(1, 3000)"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "state, entered_at, closed_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'legacy_actor', 'legacy_queue', 'failed', 'failed', "
            "'redriven', clock_timestamp() - interval '2 hours', "
            "clock_timestamp() - interval '9 days' FROM generate_series(1, 3000)"
        )
        await conn.execute(
            f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "SET source_in_hot_jobs = NULL WHERE state = 'redriven'"
        )
        await conn.execute(
            f'INSERT INTO "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; no caller values.
            "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
            "entered_at) "
            "SELECT pg_catalog.uuidv7(), 1, 'test_actor', 'default', 'failed', 'failed', "
            "clock_timestamp() FROM generate_series(1, 30000)"
        )
        await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')

        pool = _RecordingPool(clean_jobs_app.deps.dispatcher_pool)  # pyright: ignore[reportPrivateUsage,reportAttributeAccessIssue]  # Why: the fixture's real dispatcher pool is the proxy's delegate.
        clean_jobs_app.deps.settings.dlq_closed_retention_period = timedelta(days=1)
        await _run_queue_depth_tick(clean_jobs_app, monkeypatch, pool=pool)
        assert len(pool.queries) >= 2, "the sampler issued no prune-backlog statement"
        sql, args = pool.queries[1]
        assert args == (DEAD_LETTER_DEPTH_SAMPLE_CAP + 1, timedelta(days=1)), (
            "the backlog arms must be bounded at cap + 1 rows per state, on the "
            f"configured retention: {args}"
        )

        plan_rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", *args)
    finally:
        await conn.close()

    plan = "\n".join(str(row["QUERY PLAN"]) for row in plan_rows)
    assert "dead_letter_entries_closed_ready_prune_idx" in plan, plan
    assert "dead_letter_entries_redriven_unverified_prune_idx" in plan, plan
    assert not re.search(r"Seq Scan on dead_letter_entries\b", plan), plan
    assert plan.count("Index Only Scan") >= 4, (
        "both capped count arms and both oldest-age arms must be index reads: " + plan
    )
    assert plan.count("Limit") >= 2, "the LIMITs are what bound the read per state: " + plan
