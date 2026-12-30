# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the fixture's own schema identifier; all values are $n-bound.

"""Real-PostgreSQL behaviour for ``Backend.queue_summary``.

Covers what the in-memory mirror in ``tests/test_queue_summary.py`` cannot:
the production plan and its terminal-history independence, and semantic
parity between the two backends on identical live states.

The plan oracle seeds a hot table whose terminal population dwarfs the live
one and asserts no sequential scan of ``jobs``, that the pending leg walks
``jobs_dispatch_idx``, and that the due-age / expired-lease predicates are
index ranges over ``jobs_scheduled_wake_idx`` / ``jobs_running_lock_expires_idx``
rather than post-scan filters. ``RowVisitCounter`` then proves the stronger
property: the number of ``jobs`` rows the engine visits is identical when the
terminal population grows by an order of magnitude.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import asyncpg
import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._reads import _queue_summary
from taskq.backend._sql_templates import render
from taskq.client import JobsClient, TaskQ
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args
from taskq.testing.pg import RowVisitCounter, install_row_visit_counter

from ._read_bounds import plan_index_usage as _plan_index_usage
from ._read_bounds import queue_summary_projection as _projection
from ._read_bounds import seed_terminal_jobs as _seed_terminal

if TYPE_CHECKING:
    from taskq.backend._protocol import EnqueueArgs
    from taskq.testing.fixtures import JobsApp, ModulePgSchema

pytestmark = pytest.mark.integration

_PLAN_TERMINAL_ROWS = 50_000
_HISTORY_TERMINAL_ROWS = 10_000
_HISTORY_GROWTH_ROWS = 90_000
#: The read may pick a different live index as stats change, so a handful of
#: visited rows can differ between the two measurements. Anything proportional
#: to the 90k terminal rows added between them is the defect this oracle hunts.
_HISTORY_VISIT_HEADROOM = 64


def _enqueue_args(queue: str, scheduled_at: datetime) -> EnqueueArgs:
    return make_enqueue_args(actor="test_actor", queue=queue, scheduled_at=scheduled_at)


def _memory_backend(now: datetime) -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(now))
    backend.register_actor_config(actor="test_actor")
    return backend


async def _set_queue(
    conn: asyncpg.Connection,
    schema: str,
    name: str,
    *,
    paused: bool = False,
    max_concurrent: int | None = None,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".queues (name, paused_at, max_concurrent) '
        "VALUES ($1, CASE WHEN $2 THEN clock_timestamp() END, $3) "
        "ON CONFLICT (name) DO UPDATE SET "
        "paused_at = EXCLUDED.paused_at, max_concurrent = EXCLUDED.max_concurrent",
        name,
        paused,
        max_concurrent,
    )


async def _seed_live(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    count: int,
    queue: str = "default",
    scheduled_seconds_from_now: int = -300,
    lock_expires_seconds_from_now: int | None = None,
) -> None:
    """Seed *count* live rows in one statement (no per-row round trips)."""
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, "
        "locked_by_worker, lock_expires_at, started_at, attempt, claim_epoch) "
        "SELECT uuidv7(), 'test_actor', $1, '{}'::jsonb, "
        f"$2::\"{schema}\".job_status, 3, 'transient', "
        "clock_timestamp() + make_interval(secs => $3), "
        "CASE WHEN $2 = 'running' THEN uuidv7() END, "
        "CASE WHEN $2 = 'running' THEN clock_timestamp() + make_interval(secs => $4) END, "
        "CASE WHEN $2 = 'running' THEN clock_timestamp() END, "
        "CASE WHEN $2 = 'running' THEN 1 ELSE 0 END, "
        "CASE WHEN $2 = 'running' THEN 1 ELSE 0 END "
        "FROM generate_series(1, $5)",
        queue,
        status,
        scheduled_seconds_from_now,
        lock_expires_seconds_from_now,
        count,
    )


async def test_queue_summary_matches_in_memory_across_counts_ordering_and_limit(
    clean_jobs_app: JobsApp,
) -> None:
    """Identical live states answer identically: totals, due age, the
    paused-first page, configured caps, and the limit/truncated boundary."""
    pg_backend = clean_jobs_app.backend
    now = datetime.now(UTC)

    memory = _memory_backend(now)
    for queue in ("alpha_q", "alpha_q", "beta_q", "paused_q"):
        await memory.enqueue(_enqueue_args(queue, now))
    # A scheduled row must start in the future in memory, then be passed by
    # the clock to become due by 30 seconds.
    await memory.enqueue(_enqueue_args("alpha_q", now + timedelta(seconds=10)))
    await memory.enqueue(_enqueue_args("alpha_q", now + timedelta(hours=1)))
    memory.advance_clock_to(now + timedelta(seconds=40))
    await memory.set_queue_paused("paused_q", True)
    memory.set_queue_max_concurrent("capped_q", 7)
    # Mode, pause, and cap writes create a `queues` row; a resume and a
    # cleared cap leave it in place, so both queues stay visible.
    await memory.set_queue_paused("resumed_q", True)
    await memory.set_queue_paused("resumed_q", False)
    memory.set_queue_max_concurrent("cleared_q", 5)
    memory.set_queue_max_concurrent("cleared_q", None)

    for queue in ("alpha_q", "alpha_q", "beta_q", "paused_q"):
        await pg_backend.enqueue(_enqueue_args(queue, now - timedelta(minutes=5)))
    await pg_backend.enqueue(_enqueue_args("alpha_q", now + timedelta(hours=1)))
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim; WorkerDeps has worker_pool at runtime.
        # A due 'scheduled' row is the post-sweep state, so it is seeded at
        # the status (enqueueing a past instant would make it 'pending').
        await _seed_live(
            conn,
            clean_jobs_app.deps.settings.schema_name,  # type: ignore[union-attr]  # Why: same shim.
            status="scheduled",
            count=1,
            queue="alpha_q",
            scheduled_seconds_from_now=-30,
        )
        await _set_queue(conn, clean_jobs_app.deps.settings.schema_name, "paused_q", paused=True)  # type: ignore[union-attr]  # Why: same shim.
        await _set_queue(
            conn,
            clean_jobs_app.deps.settings.schema_name,  # type: ignore[union-attr]  # Why: same shim.
            "capped_q",
            max_concurrent=7,
        )
        await _set_queue(conn, clean_jobs_app.deps.settings.schema_name, "resumed_q", paused=True)  # type: ignore[union-attr]  # Why: same shim.
        await _set_queue(conn, clean_jobs_app.deps.settings.schema_name, "resumed_q", paused=False)  # type: ignore[union-attr]  # Why: same shim.
        await _set_queue(
            conn, clean_jobs_app.deps.settings.schema_name, "cleared_q", max_concurrent=5
        )  # type: ignore[union-attr]  # Why: same shim.
        await _set_queue(
            conn, clean_jobs_app.deps.settings.schema_name, "cleared_q", max_concurrent=None
        )  # type: ignore[union-attr]  # Why: same shim.

    memory_two = await memory.queue_summary(limit=2)
    pg_two = await pg_backend.queue_summary(limit=2)
    assert _projection(memory_two) == _projection(pg_two)
    assert memory_two.captured_at.tzinfo is not None
    assert pg_two.captured_at.tzinfo is not None
    assert pg_two.truncated is True
    assert [row.queue for row in pg_two.queues] == ["paused_q", "alpha_q"]

    memory_full = await memory.queue_summary(limit=6)
    pg_full = await pg_backend.queue_summary(limit=6)
    assert _projection(memory_full) == _projection(pg_full)
    assert pg_full.truncated is False
    assert [row.queue for row in pg_full.queues] == [
        "paused_q",
        "alpha_q",
        "beta_q",
        "capped_q",
        "cleared_q",
        "resumed_q",
    ]
    capped = next(row for row in pg_full.queues if row.queue == "capped_q")
    assert capped.max_concurrent == 7
    cleared = next(row for row in pg_full.queues if row.queue == "cleared_q")
    assert (cleared.paused, cleared.max_concurrent) == (False, None)
    resumed = next(row for row in pg_full.queues if row.queue == "resumed_q")
    assert (resumed.paused, resumed.max_concurrent) == (False, None)

    memory_age = memory_two.oldest_due_age_seconds
    pg_age = pg_two.oldest_due_age_seconds
    assert memory_age is not None and pg_age is not None
    assert memory_age == pytest.approx(30.0)
    assert abs(pg_age - memory_age) < 5


async def test_queue_summary_routes_live_statuses_by_effective_queue(
    clean_jobs_app: JobsApp,
) -> None:
    """Every live status counts under its effective routing queue: a durable
    override wins (pending, scheduled, and running alike), an
    assignment-routed row follows the actor's stored queue, and the raw
    placement label gets no phantom queue row."""
    pg_backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.
    now = datetime.now(UTC)

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, max_pending, queue) '
            "VALUES ('home_actor', NULL, NULL, 'home_q')"
        )

        async def _insert(
            *,
            override: str | None,
            assignment_routed: bool,
            status: str,
            scheduled_at: datetime,
        ) -> None:
            await conn.execute(
                f"""INSERT INTO "{schema}".jobs (
                        id, actor, queue, queue_override, assignment_routed,
                        payload, max_attempts, retry_kind, status, scheduled_at
                    ) VALUES (
                        $1, $2, $3, $4, $5, '{{"v": 1}}'::jsonb, 3, 'transient',
                        $6::"{schema}".job_status, $7
                    )""",
                new_job_id(),
                "home_actor",
                "placed_q",
                override,
                assignment_routed,
                status,
                scheduled_at,
            )

        await _insert(
            override="override_q",
            assignment_routed=False,
            status="pending",
            scheduled_at=now - timedelta(minutes=1),
        )
        await _insert(
            override="override_q",
            assignment_routed=False,
            status="scheduled",
            scheduled_at=now + timedelta(hours=1),
        )
        await _insert(
            override="override_q",
            assignment_routed=False,
            status="running",
            scheduled_at=now - timedelta(minutes=1),
        )
        await _insert(
            override=None,
            assignment_routed=True,
            status="pending",
            scheduled_at=now - timedelta(minutes=1),
        )
        await _insert(
            override=None,
            assignment_routed=True,
            status="scheduled",
            scheduled_at=now + timedelta(hours=1),
        )
        await _insert(
            override=None,
            assignment_routed=True,
            status="running",
            scheduled_at=now - timedelta(minutes=1),
        )

    summary = await pg_backend.queue_summary()
    counts = {row.queue: (row.pending, row.scheduled, row.running) for row in summary.queues}
    assert counts == {
        "home_q": (1, 1, 1),
        "override_q": (1, 1, 1),
    }
    assert summary.pending_jobs == 2
    assert summary.scheduled_jobs == 2
    assert summary.running_jobs == 2


async def test_queue_summary_accepts_sys_maxsize_as_the_page_limit(
    clean_jobs_app: JobsApp,
) -> None:
    """A caller using ``sys.maxsize`` for no practical page cap gets the
    queues, not an overflow from the internal truncation look-ahead."""
    backend = clean_jobs_app.backend
    await backend.enqueue(_enqueue_args("default", datetime.now(UTC) - timedelta(minutes=1)))

    summary = await backend.queue_summary(limit=sys.maxsize)

    assert summary.pending_jobs == 1
    assert [row.queue for row in summary.queues] == ["default"]
    assert summary.truncated is False


async def test_queue_summary_matches_in_memory_for_expired_running_leases(
    clean_jobs_app: JobsApp,
) -> None:
    """A running job's elapsed lease is counted on both backends, a live one
    is not, and with no scheduled rows the due age is ``None``."""
    pg_backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.
    now = datetime.now(UTC)

    memory = _memory_backend(now)
    worker_id = new_uuid()
    await memory.enqueue(_enqueue_args("default", now))
    await memory.enqueue(_enqueue_args("default", now))
    await memory.dispatch_batch(worker_id, ["default"], 2, timedelta(seconds=1))
    memory.advance_clock_to(now + timedelta(seconds=2))
    await memory.enqueue(_enqueue_args("default", now + timedelta(seconds=2)))
    await memory.dispatch_batch(worker_id, ["default"], 1, timedelta(seconds=60))

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.
        await _seed_live(
            conn,
            schema,
            status="running",
            count=2,
            lock_expires_seconds_from_now=-60,
        )
        await _seed_live(
            conn,
            schema,
            status="running",
            count=1,
            lock_expires_seconds_from_now=60,
        )

    memory_summary = await memory.queue_summary()
    pg_summary = await pg_backend.queue_summary()

    assert _projection(memory_summary) == _projection(pg_summary)
    assert pg_summary.running_jobs == 3
    assert pg_summary.expired_lease_jobs == 2
    assert pg_summary.pending_jobs == 0
    assert pg_summary.scheduled_jobs == 0
    assert pg_summary.oldest_due_age_seconds is None


async def test_queue_summary_reports_no_due_age_when_all_scheduled_are_future(
    clean_jobs_app: JobsApp,
) -> None:
    pg_backend = clean_jobs_app.backend
    now = datetime.now(UTC)
    memory = _memory_backend(now)

    await memory.enqueue(_enqueue_args("future_q", now + timedelta(hours=1)))
    await pg_backend.enqueue(_enqueue_args("future_q", now + timedelta(hours=1)))

    memory_summary = await memory.queue_summary()
    pg_summary = await pg_backend.queue_summary()

    assert _projection(memory_summary) == _projection(pg_summary)
    assert pg_summary.scheduled_jobs == 1
    assert memory_summary.oldest_due_age_seconds is None
    assert pg_summary.oldest_due_age_seconds is None


async def test_queue_summary_is_wired_through_jobs_client_and_taskq(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both production client entry points reach the same backend read."""
    pg_backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    await pg_backend.enqueue(_enqueue_args("wire_q", datetime.now(UTC) - timedelta(minutes=1)))

    client_summary = await JobsClient(pg_backend).queue_summary(limit=10)
    assert client_summary.pending_jobs == 1
    assert [row.queue for row in client_summary.queues] == ["wire_q"]

    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as taskq:
        taskq_summary = await taskq.queue_summary(limit=10)
    assert _projection(taskq_summary) == _projection(client_summary)

    with pytest.raises(ValueError):
        await JobsClient(pg_backend).queue_summary(limit=0)


async def test_queue_summary_queue_order_is_codepoint_stable_under_icu_collation(
    pg_dsn: str,
) -> None:
    """Queue ordering matches Python's codepoint order on every database.

    Numeric ICU collation orders ``q2`` before ``q10``; Python and bytewise
    PostgreSQL collation do the reverse. The one-row page makes the ordering
    divergence visible in both the returned queue and the truncated flag.
    """
    from urllib.parse import urlsplit, urlunsplit

    from taskq.migrate import apply_pending

    db_name = f"taskq_queue_summary_icu_{new_uuid().hex[:12]}"
    schema = "taskq"
    parts = urlsplit(pg_dsn)
    icu_dsn = urlunsplit(parts._replace(path=f"/{db_name}"))

    admin_conn = await asyncpg.connect(pg_dsn)
    try:
        await admin_conn.execute(
            f'CREATE DATABASE "{db_name}" '
            "TEMPLATE template0 ENCODING 'UTF8' "
            "LOCALE_PROVIDER icu ICU_LOCALE 'und-u-kn'"
        )
        icu_conn = await asyncpg.connect(icu_dsn)
        try:
            await apply_pending(icu_conn, schema=schema)
            await _set_queue(icu_conn, schema, "q2")
            await _set_queue(icu_conn, schema, "q10")
            pool = await asyncpg.create_pool(icu_dsn)
            try:
                summary = await _queue_summary(pool, render(schema), limit=1, timeout=5.0)
            finally:
                await pool.close()
        finally:
            await icu_conn.close()
    finally:
        await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')
        await admin_conn.close()

    assert [row.queue for row in summary.queues] == ["q10"]
    assert summary.truncated is True


async def test_queue_summary_timeout_bounds_a_saturated_pool(
    module_pg_schema: ModulePgSchema,
) -> None:
    """The read's timeout expires when its one available connection is held."""
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    try:
        async with pool.acquire():
            with pytest.raises(TimeoutError):
                await _queue_summary(
                    pool,
                    render(module_pg_schema.schema_name),
                    limit=1,
                    timeout=0.1,
                )
    finally:
        await pool.close()


async def test_queue_summary_statement_timeout_bounds_a_blocked_read(
    clean_jobs_app: JobsApp,
) -> None:
    """``timeout`` is armed as the server-side statement bound: a read
    blocked behind a table lock is cancelled, and the pooled connection is
    returned usable for the next call."""
    pg_backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.

    async with clean_jobs_app.deps.worker_pool.acquire() as holder:  # noqa: SIM117  # Why: the transaction context needs the connection this acquire binds.  # type: ignore[union-attr]  # Why: same shim.
        async with holder.transaction():
            await holder.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(asyncpg.QueryCanceledError):
                await pg_backend.queue_summary(timeout=0.1)

    recovered = await pg_backend.queue_summary(timeout=5.0)
    assert recovered.pending_jobs == 0


async def test_queue_summary_runs_inside_a_read_only_transaction(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The read executes in a ``READ ONLY`` transaction, asserted through a
    real Postgres visibility rule rather than by inspecting kwargs.

    The visit-counter installer owns the shared, race-safe role/grant setup;
    its sequence policy is replaced here (the sequence write is itself illegal
    in the read-only transaction this test proves) with a policy that only
    exposes ``jobs`` rows while ``transaction_read_only`` is on. A read that
    forgot the flag would see zero jobs and fail this pin.
    """
    schema = module_pg_schema.schema_name
    bundle = render(schema)
    pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema)
        await conn.execute(f'DROP POLICY taskq_count_row_visits ON "{schema}".jobs')
        await conn.execute(
            f'CREATE POLICY queue_summary_read_only_visibility ON "{schema}".jobs '
            "USING (current_setting('transaction_read_only') = 'on')"
        )
        await _seed_live(conn, schema, status="pending", count=2)
        await _seed_live(
            conn,
            schema,
            status="scheduled",
            count=1,
            scheduled_seconds_from_now=3_600,
        )

        counter = RowVisitCounter(pool, schema, method="not_measured")
        summary = await _queue_summary(counter, bundle, limit=10, timeout=5.0)  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
    finally:
        await conn.execute(
            f'DROP POLICY IF EXISTS queue_summary_read_only_visibility ON "{schema}".jobs'
        )
        await conn.close()

    assert summary.pending_jobs == 2
    assert summary.scheduled_jobs == 1
    assert [(row.queue, row.pending, row.scheduled) for row in summary.queues] == [
        ("default", 2, 1)
    ]


class _ConcurrentInsertPool:
    """Pool that commits one extra pending job after the first statement.

    The read's two statements must share one ``REPEATABLE READ`` snapshot: the
    insert commits between the scalar snapshot-start statement and the
    per-queue/totals statement (on its own connection), and the second
    statement must still describe the pre-insert state. A ``READ COMMITTED``
    regression sees the new row in both the fleet totals and the queue page
    and fails the assertion.
    """

    def __init__(self, pool: asyncpg.Pool, *, insert_conn: asyncpg.Connection, schema: str) -> None:
        self._pool = pool
        self._insert_conn = insert_conn
        self._schema = schema
        self.inserted = False

    async def insert_pending(self) -> None:
        await self._insert_conn.execute(
            f'INSERT INTO "{self._schema}".jobs (id, actor, queue, payload, status, '
            "max_attempts, retry_kind, scheduled_at) "
            "VALUES (uuidv7(), 'test_actor', 'default', '{}'::jsonb, "
            "'pending', 3, 'transient', clock_timestamp() - interval '1 minute')"
        )

    def acquire(self, **kwargs: object) -> Any:
        outer = self
        inner_acquire = self._pool.acquire(**kwargs)

        class _Acquire:
            async def __aenter__(self) -> Any:
                return _InsertAfterFirstStatement(await inner_acquire.__aenter__(), outer)

            async def __aexit__(self, *exc: object) -> Any:
                return await inner_acquire.__aexit__(*exc)

        return _Acquire()


class _InsertAfterFirstStatement:
    def __init__(self, inner: Any, owner: _ConcurrentInsertPool) -> None:
        self._inner = inner
        self._owner = owner

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        row = await self._inner.fetchrow(sql, *args, **kwargs)
        if not self._owner.inserted:
            self._owner.inserted = True
            await self._owner.insert_pending()
        return row

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_queue_summary_reads_one_snapshot_across_both_statements(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A job committed between the scalar snapshot-start statement and the
    queue/totals statement stays invisible: both statements share the
    transaction's ``REPEATABLE READ`` snapshot."""
    schema = module_pg_schema.schema_name
    bundle = render(schema)
    await clean_jobs_app.backend.enqueue(
        _enqueue_args("default", datetime.now(UTC) - timedelta(minutes=1))
    )

    insert_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        pool = _ConcurrentInsertPool(
            clean_jobs_app.deps.worker_pool,  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.
            insert_conn=insert_conn,
            schema=schema,
        )
        summary = await _queue_summary(pool, bundle, limit=10, timeout=5.0)  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
    finally:
        await insert_conn.close()

    assert pool.inserted is True
    assert summary.pending_jobs == 1
    assert summary.queues[0].pending == 1


async def test_queue_summary_plans_are_index_served_without_scanning_jobs(
    clean_jobs_app: JobsApp,
) -> None:
    """On a hot table dominated by terminal history, no statement touches a
    sequential scan of ``jobs``; the pending leg walks ``jobs_dispatch_idx``
    and the due/expiry predicates are index ranges over their partial
    indexes."""
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.
    bundle = render(schema)

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same shim.
        await _seed_live(conn, schema, status="pending", count=5_000)
        await _seed_live(
            conn,
            schema,
            status="scheduled",
            count=50,
            scheduled_seconds_from_now=-30,
        )
        await _seed_live(
            conn,
            schema,
            status="scheduled",
            count=10,
            scheduled_seconds_from_now=3_600,
        )
        await _seed_live(
            conn,
            schema,
            status="running",
            count=20,
            lock_expires_seconds_from_now=-5,
        )
        await _seed_terminal(conn, schema, _PLAN_TERMINAL_ROWS)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

        queue_page_plan = await conn.fetchval(
            f"EXPLAIN (FORMAT JSON) {bundle.queue_summary_queues}", 201
        )
        scalars_plan = await conn.fetchval(f"EXPLAIN (FORMAT JSON) {bundle.queue_summary_scalars}")

    def _document(raw: object) -> dict[str, Any]:
        parsed: Any = json.loads(raw) if isinstance(raw, str) else raw
        return parsed[0]["Plan"]  # type: ignore[no-any-return]  # Why: EXPLAIN FORMAT JSON is a list with one plan document.

    for raw, label in ((queue_page_plan, "queue page"), (scalars_plan, "scalars")):
        usage = _plan_index_usage(_document(raw))
        assert not any(
            node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage
        ), f"{label} sequential-scans jobs: {usage}"

    queue_usage = _plan_index_usage(_document(queue_page_plan))
    queue_indexes = {name for _, _, name, _ in queue_usage}
    assert "jobs_dispatch_idx" in queue_indexes

    scalars_usage = _plan_index_usage(_document(scalars_plan))
    # Scalars must not re-scan the pending backlog: fleet pending/scheduled/running
    # totals come from queue_summary_queues' single per-queue aggregation pass.
    assert not any(name == "jobs_dispatch_idx" for _, _, name, _ in scalars_usage), scalars_usage
    scheduled = [entry for entry in scalars_usage if entry[2] == "jobs_scheduled_wake_idx"]
    expired = [entry for entry in scalars_usage if entry[2] == "jobs_running_lock_expires_idx"]
    assert scheduled, scalars_usage
    assert expired, scalars_usage
    assert any("scheduled_at" in entry[3] for entry in scheduled), scheduled
    assert any("lock_expires_at" in entry[3] for entry in expired), expired


async def _count_queue_summary_row_visits(
    pool: asyncpg.Pool, schema: str, bundle: Any
) -> tuple[int, int]:
    """Rows the engine visits for one summary, per driver method: the queue
    page runs under ``fetch`` and the totals under ``fetchrow``."""
    page_visits = totals_visits = 0
    for method in ("fetch", "fetchrow"):
        # force_read_write: the counting policy's nextval() is refused inside
        # the READ ONLY transaction the summary opens; read-only cannot change
        # which rows a SELECT visits, and the read-only contract is pinned by
        # its own visibility test.
        counter = RowVisitCounter(pool, schema, method=method, force_read_write=True)
        await _queue_summary(counter, bundle, limit=50, timeout=5.0)  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
        if method == "fetch":
            page_visits = sum(counter.per_statement)
        else:
            totals_visits = sum(counter.per_statement)
    return page_visits, totals_visits


async def test_queue_summary_row_visits_are_independent_of_terminal_history(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Growing the terminal population 10x leaves the summary's visited
    ``jobs`` rows bounded by the live backlog (a small constant plan-choice
    variance allowed), never proportional to terminal history."""
    schema = module_pg_schema.schema_name
    bundle = render(schema)
    pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim.

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema)
        await _seed_live(conn, schema, status="pending", count=3)
        await _seed_live(
            conn,
            schema,
            status="scheduled",
            count=2,
            scheduled_seconds_from_now=-30,
        )
        await _seed_live(
            conn,
            schema,
            status="scheduled",
            count=1,
            scheduled_seconds_from_now=3_600,
        )
        await _seed_live(
            conn,
            schema,
            status="running",
            count=1,
            lock_expires_seconds_from_now=-60,
        )
        await _seed_terminal(conn, schema, _HISTORY_TERMINAL_ROWS)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
        # Warm the visit sequence: a freshly created sequence reads last_value
        # 1 before its first nextval, so the first measurement would miss one
        # visit and compare 6 against 7 rather than a real regression.
        await _count_queue_summary_row_visits(pool, schema, bundle)
        small = await _count_queue_summary_row_visits(pool, schema, bundle)

        await _seed_terminal(conn, schema, _HISTORY_GROWTH_ROWS)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
        large = await _count_queue_summary_row_visits(pool, schema, bundle)
    finally:
        await conn.close()

    # Positive non-vacuous floors: both statements must actually visit the
    # live rows, so a drifted driver method or disabled counter cannot pass at 0.
    assert small[0] > 0, small
    assert small[1] > 0, small
    for measurement in (small, large):
        assert measurement[0] <= _HISTORY_TERMINAL_ROWS // 10, measurement
        assert measurement[1] <= _HISTORY_TERMINAL_ROWS // 10, measurement
    assert small[0] + _HISTORY_VISIT_HEADROOM >= large[0], (
        "queue_summary's queue-page statement visited far more jobs rows after "
        f"the terminal population grew to {_HISTORY_TERMINAL_ROWS + _HISTORY_GROWTH_ROWS} "
        f"rows ({small[0]} -> {large[0]}); the walk is no longer bounded by the "
        "live backlog"
    )
    assert small[1] + _HISTORY_VISIT_HEADROOM >= large[1], (
        "queue_summary's totals statement visited far more jobs rows after "
        f"the terminal population grew to {_HISTORY_TERMINAL_ROWS + _HISTORY_GROWTH_ROWS} "
        f"rows ({small[1]} -> {large[1]}); the walk is no longer bounded by the "
        "live backlog"
    )
