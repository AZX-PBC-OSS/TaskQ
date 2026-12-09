# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the fixture's own schema identifier; all values are $n-bound.

"""Real-PostgreSQL behaviour for ``Backend.list_workers``.

Covers what the registry-free backends in ``tests/test_list_workers.py`` cannot:
the production read against a migrated schema. The oracles are the observable
contract, not the SQL: live vs stale classification against the server clock,
leader-lease liveness, per-worker running counts that ignore terminal jobs,
registration field passthrough, the freshest-first ``limit``/``truncated``
boundary, both client faces, and the cost bound (index-served plans, zero
``job_attempts`` visits, row visits independent of terminal history).
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._reads import _list_workers
from taskq.backend._sql_templates import render
from taskq.client import JobsClient, TaskQ
from taskq.testing.pg import RowVisitCounter, install_row_visit_counter

if TYPE_CHECKING:
    from taskq.backend._protocol import WorkerFleetSummary
    from taskq.backend._sql_templates import SqlTemplates
    from taskq.testing.fixtures import JobsApp, ModulePgSchema

pytestmark = pytest.mark.integration

#: The window every test classifies liveness with, so the seeded ages below
#: read as "well inside" or "far past" rather than sitting near the boundary.
_LIVENESS_SECONDS = 30
_LIVE_AGE_SECONDS = 2
_STALE_AGE_SECONDS = 600
_HISTORY_TERMINAL_ROWS = 10_000
_HISTORY_GROWTH_ROWS = 90_000
#: The page may choose a different live index as stats change, so a handful of
#: visited rows can differ between measurements. Anything proportional to the
#: terminal rows added between them is the defect the oracle hunts.
_HISTORY_VISIT_HEADROOM = 64


def _schema(app: JobsApp) -> str:
    return app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


def _pool(app: JobsApp) -> asyncpg.Pool:
    return app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


async def _seed_worker(
    conn: asyncpg.Connection,
    schema: str,
    *,
    last_seen_age_seconds: int,
    worker_id: UUID | None = None,
    hostname: str = "worker-host",
    pid: int = 4242,
    queues: tuple[str, ...] = ("default",),
    worker_label: str | None = None,
    started_age_seconds: int = 3_600,
) -> UUID:
    """Register one worker whose last ping is *last_seen_age_seconds* old."""
    worker_id = new_uuid() if worker_id is None else worker_id
    await conn.execute(
        f'INSERT INTO "{schema}".workers '
        "(id, hostname, pid, queues, started_at, last_seen_at, worker_label) "
        "VALUES ($1, $2, $3, $4, "
        "clock_timestamp() - make_interval(secs => $5), "
        "clock_timestamp() - make_interval(secs => $6), $7)",
        worker_id,
        hostname,
        pid,
        list(queues),
        started_age_seconds,
        last_seen_age_seconds,
        worker_label,
    )
    return worker_id


async def _seed_jobs(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    worker_id: UUID,
    count: int,
) -> None:
    """Seed *count* rows in one status, all locked by *worker_id*."""
    running = status == "running"
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, "
        "locked_by_worker, lock_expires_at, started_at, finished_at, attempt, claim_epoch) "
        "SELECT gen_random_uuid(), 'test_actor', 'default', '{}'::jsonb, "
        f"$1::\"{schema}\".job_status, 3, 'transient', "
        "clock_timestamp() - interval '1 minute', $2, "
        "CASE WHEN $4 THEN clock_timestamp() + interval '1 minute' END, "
        "CASE WHEN $4 THEN clock_timestamp() END, "
        "CASE WHEN $4 THEN NULL ELSE clock_timestamp() END, "
        "CASE WHEN $4 THEN 1 ELSE 0 END, "
        "CASE WHEN $4 THEN 1 ELSE 0 END "
        "FROM generate_series(1, $3)",
        status,
        worker_id,
        count,
        running,
    )


async def _seed_terminal_jobs(conn: asyncpg.Connection, schema: str, count: int) -> None:
    """Seed unattached terminal history in one statement (no round trips)."""
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, finished_at) "
        "SELECT gen_random_uuid(), 'terminal_actor', 'terminal_queue', '{}'::jsonb, "
        f"'succeeded'::\"{schema}\".job_status, 3, 'transient', "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '1 day' "
        "FROM generate_series(1, $1)",
        count,
    )


async def _seed_leader(
    conn: asyncpg.Connection,
    schema: str,
    *,
    worker_id: UUID,
    expires_in_seconds: int | None,
    last_seen_age_seconds: int = 0,
) -> None:
    """Write the singleton leader row, replacing any previous holder."""
    await conn.execute(
        f'INSERT INTO "{schema}".maintenance_leader '
        "(singleton, worker_id, elected_at, last_seen_at, expires_at) "
        "VALUES (true, $1, clock_timestamp() - make_interval(secs => $2), "
        "clock_timestamp() - make_interval(secs => $2), "
        "CASE WHEN $3::int IS NULL THEN NULL "
        "ELSE clock_timestamp() + make_interval(secs => $3) END) "
        "ON CONFLICT (singleton) DO UPDATE SET worker_id = EXCLUDED.worker_id, "
        "last_seen_at = EXCLUDED.last_seen_at, expires_at = EXCLUDED.expires_at",
        worker_id,
        last_seen_age_seconds,
        expires_in_seconds,
    )


async def _seed_attempts_for_worker(conn: asyncpg.Connection, schema: str, worker_id: UUID) -> None:
    """One attempt row per job that worker locked (a realistic attempt log)."""
    await conn.execute(
        f'INSERT INTO "{schema}".job_attempts '
        "(job_id, attempt, started_at, finished_at, outcome, worker_id) "
        "SELECT id, 1, clock_timestamp() - interval '1 minute', clock_timestamp(), "
        "'succeeded', $1 "
        f"FROM \"{schema}\".jobs WHERE locked_by_worker = $1 AND status = 'succeeded'",
        worker_id,
    )


async def _count_seeded_attempts(pool: asyncpg.Pool, schema: str) -> tuple[int, int]:
    """(rows the count returned, rows the engine visited) for the attempt log."""
    counter = RowVisitCounter(pool, schema, method="fetchval")
    async with counter.acquire() as conn:
        rows = await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_attempts')
    return int(rows), sum(counter.per_statement)


async def _remove_row_visit_policy(conn: asyncpg.Connection, schema: str, table: str) -> None:
    """Restore *table* to RLS-disabled with no visibility policy.

    A counter or read-only policy left behind would deny (or fail) the next
    test's own role-scoped read of the same table, making this module's tests
    order-dependent under randomised execution.
    """
    for policy in ("taskq_count_row_visits", "list_workers_read_only_visibility"):
        await conn.execute(f'DROP POLICY IF EXISTS {policy} ON "{schema}".{table}')
    await conn.execute(f'ALTER TABLE "{schema}".{table} DISABLE ROW LEVEL SECURITY')


def _worker_projection(summary: WorkerFleetSummary) -> tuple[object, ...]:
    """Every observable worker field except the two clock-derived ones."""
    return tuple(
        (
            worker.worker_id,
            worker.hostname,
            worker.pid,
            worker.queues,
            worker.started_at,
            worker.last_seen_at,
            worker.is_alive,
            worker.is_leader,
            worker.running_jobs,
            worker.worker_label,
        )
        for worker in summary.workers
    )


async def test_list_workers_reports_live_and_stale_workers_freshest_first(
    clean_jobs_app: JobsApp,
) -> None:
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        fresh = await _seed_worker(
            conn,
            schema,
            last_seen_age_seconds=_LIVE_AGE_SECONDS,
            hostname="worker-fresh",
            pid=101,
        )
        older = await _seed_worker(
            conn,
            schema,
            last_seen_age_seconds=_LIVE_AGE_SECONDS + 8,
            hostname="worker-older",
            pid=102,
            queues=("default", "reports"),
            worker_label="blue",
        )
        stale = await _seed_worker(
            conn,
            schema,
            last_seen_age_seconds=_STALE_AGE_SECONDS,
            hostname="worker-stale",
            pid=103,
        )

    summary = await clean_jobs_app.backend.list_workers(liveness_seconds=_LIVENESS_SECONDS)

    assert summary.liveness_window_seconds == _LIVENESS_SECONDS
    assert summary.captured_at.tzinfo is not None
    assert [worker.worker_id for worker in summary.workers] == [fresh, older, stale]
    assert [worker.is_alive for worker in summary.workers] == [True, True, False]
    assert (summary.active_count, summary.stale_count) == (2, 1)
    assert summary.truncated is False
    assert summary.has_live_leader is False

    fresh_row, older_row, stale_row = summary.workers
    assert (fresh_row.hostname, fresh_row.pid, fresh_row.queues) == (
        "worker-fresh",
        101,
        ("default",),
    )
    assert fresh_row.worker_label is None
    assert (older_row.queues, older_row.worker_label) == (("default", "reports"), "blue")
    assert fresh_row.started_at < fresh_row.last_seen_at
    assert _LIVE_AGE_SECONDS - 1 <= fresh_row.last_seen_age_seconds <= _LIVE_AGE_SECONDS + 5
    assert _STALE_AGE_SECONDS - 1 <= stale_row.last_seen_age_seconds <= _STALE_AGE_SECONDS + 5
    assert fresh_row.last_seen_age_seconds < older_row.last_seen_age_seconds
    assert fresh_row.is_leader is False
    for worker in summary.workers:
        assert worker.last_seen_age_seconds == pytest.approx(
            (summary.captured_at - worker.last_seen_at).total_seconds(), abs=1e-6
        )


async def test_list_workers_counts_only_running_jobs_per_worker(
    clean_jobs_app: JobsApp,
) -> None:
    """A worker's ``running_jobs`` is the live work it holds now; the terminal
    jobs it once held are history, not load."""
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        busy = await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS)
        idle = await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS)
        await _seed_jobs(conn, schema, status="running", worker_id=busy, count=3)
        await _seed_jobs(conn, schema, status="succeeded", worker_id=busy, count=5)

    summary = await clean_jobs_app.backend.list_workers()
    running_by_worker = {worker.worker_id: worker.running_jobs for worker in summary.workers}

    assert running_by_worker == {busy: 3, idle: 0}


async def test_list_workers_reports_leader_lease_liveness(clean_jobs_app: JobsApp) -> None:
    """``has_live_leader`` follows the admin worker pages' lease rule: the
    holder's own expiry when it wrote one, otherwise its ping inside the
    window. ``is_leader`` reports row membership, so a lapsed holder stays
    visible as the (stale) leader rather than disappearing."""
    schema = _schema(clean_jobs_app)
    backend = clean_jobs_app.backend
    async with _pool(clean_jobs_app).acquire() as conn:
        holder = await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS)
        await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS + 10)

    no_leader = await backend.list_workers(liveness_seconds=_LIVENESS_SECONDS)
    assert no_leader.has_live_leader is False
    assert [worker.is_leader for worker in no_leader.workers] == [False, False]

    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_leader(conn, schema, worker_id=holder, expires_in_seconds=60)
    live_lease = await backend.list_workers(liveness_seconds=_LIVENESS_SECONDS)
    assert live_lease.has_live_leader is True
    assert [worker.is_leader for worker in live_lease.workers] == [True, False]

    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_leader(
            conn,
            schema,
            worker_id=holder,
            expires_in_seconds=-60,
            last_seen_age_seconds=_STALE_AGE_SECONDS,
        )
    lapsed_lease = await backend.list_workers(liveness_seconds=_LIVENESS_SECONDS)
    assert lapsed_lease.has_live_leader is False
    assert lapsed_lease.workers[0].is_leader is True

    # A pre-lease holder (no expiry written) is judged on its ping alone.
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_leader(
            conn,
            schema,
            worker_id=holder,
            expires_in_seconds=None,
            last_seen_age_seconds=_LIVE_AGE_SECONDS,
        )
    pinging_holder = await backend.list_workers(liveness_seconds=_LIVENESS_SECONDS)
    assert pinging_holder.has_live_leader is True

    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_leader(
            conn,
            schema,
            worker_id=holder,
            expires_in_seconds=None,
            last_seen_age_seconds=_STALE_AGE_SECONDS,
        )
    silent_holder = await backend.list_workers(liveness_seconds=_LIVENESS_SECONDS)
    assert silent_holder.has_live_leader is False


async def test_list_workers_bounds_the_page_and_keeps_fleet_counts_exact(
    clean_jobs_app: JobsApp,
) -> None:
    """``limit`` bounds the returned workers without shrinking the fleet
    counts, and the freshest-first cap keeps the live fleet over stale rows."""
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        live = [
            await _seed_worker(
                conn,
                schema,
                last_seen_age_seconds=_LIVE_AGE_SECONDS + offset,
                hostname=f"live-{offset}",
            )
            for offset in range(3)
        ]
        stale = [
            await _seed_worker(
                conn,
                schema,
                last_seen_age_seconds=_STALE_AGE_SECONDS + offset,
                hostname=f"stale-{offset}",
            )
            for offset in range(2)
        ]
        # The live leader is outside the capped page; its fleet-wide verdict
        # must not disappear with the row.
        await _seed_leader(conn, schema, worker_id=stale[-1], expires_in_seconds=60)

    page = await clean_jobs_app.backend.list_workers(limit=2)

    assert page.truncated is True
    assert [worker.worker_id for worker in page.workers] == live[:2]
    assert (page.active_count, page.stale_count) == (3, 2)
    assert page.has_live_leader is True
    assert all(worker.is_leader is False for worker in page.workers)
    assert page.captured_at.tzinfo is not None

    full = await clean_jobs_app.backend.list_workers(limit=5)

    assert full.truncated is False
    assert [worker.worker_id for worker in full.workers] == [*live, *stale]
    assert (full.active_count, full.stale_count) == (3, 2)
    assert full.workers[-1].is_leader is True


async def test_list_workers_accepts_sys_maxsize_as_the_page_limit(
    clean_jobs_app: JobsApp,
) -> None:
    """A caller using ``sys.maxsize`` for no practical page cap gets the
    fleet, not an overflow from the internal one-row truncation look-ahead."""
    async with _pool(clean_jobs_app).acquire() as conn:
        worker_id = await _seed_worker(conn, _schema(clean_jobs_app), last_seen_age_seconds=2)

    summary = await clean_jobs_app.backend.list_workers(limit=sys.maxsize)

    assert [worker.worker_id for worker in summary.workers] == [worker_id]
    assert summary.truncated is False


async def test_list_workers_accepts_sys_maxsize_as_the_liveness_window(
    clean_jobs_app: JobsApp,
) -> None:
    """An effectively unbounded liveness window revives a stale registration."""
    async with _pool(clean_jobs_app).acquire() as conn:
        worker_id = await _seed_worker(
            conn,
            _schema(clean_jobs_app),
            last_seen_age_seconds=_STALE_AGE_SECONDS,
        )
        await _seed_leader(
            conn,
            _schema(clean_jobs_app),
            worker_id=worker_id,
            expires_in_seconds=None,
            last_seen_age_seconds=_STALE_AGE_SECONDS,
        )

    summary = await clean_jobs_app.backend.list_workers(liveness_seconds=sys.maxsize)

    assert summary.liveness_window_seconds == sys.maxsize
    assert (summary.active_count, summary.stale_count) == (1, 0)
    assert summary.has_live_leader is True
    assert [
        (worker.worker_id, worker.is_alive, worker.is_leader) for worker in summary.workers
    ] == [(worker_id, True, True)]


async def test_list_workers_statement_timeout_bounds_a_blocked_read(
    clean_jobs_app: JobsApp,
) -> None:
    """The server cancels a read blocked by database maintenance, and the
    pooled connection is reusable after the aborted transaction."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)

    async with _pool(clean_jobs_app).acquire() as holder, holder.transaction():
        await holder.execute(f'LOCK TABLE "{schema}".workers IN ACCESS EXCLUSIVE MODE')
        with pytest.raises(asyncpg.QueryCanceledError):
            await backend.list_workers(timeout=0.1)

    recovered = await backend.list_workers(timeout=5.0)
    assert (recovered.active_count, recovered.stale_count) == (0, 0)


class _ConcurrentWorkerInsertPool:
    """Commit a worker after the fleet statement, before the page statement."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        insert_conn: asyncpg.Connection,
        schema: str,
    ) -> None:
        self._pool = pool
        self._insert_conn = insert_conn
        self._schema = schema
        self.inserted = False

    def acquire(self, **kwargs: object) -> Any:
        outer = self
        inner_acquire = self._pool.acquire(**kwargs)

        class _Acquire:
            async def __aenter__(self) -> Any:
                return _InsertWorkerAfterFleetRead(await inner_acquire.__aenter__(), outer)

            async def __aexit__(self, *exc: object) -> Any:
                return await inner_acquire.__aexit__(*exc)

        return _Acquire()


class _InsertWorkerAfterFleetRead:
    def __init__(self, inner: Any, owner: _ConcurrentWorkerInsertPool) -> None:
        self._inner = inner
        self._owner = owner

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        row = await self._inner.fetchrow(sql, *args, **kwargs)
        if not self._owner.inserted:
            self._owner.inserted = True
            await _seed_worker(
                self._owner._insert_conn,
                self._owner._schema,
                last_seen_age_seconds=_LIVE_AGE_SECONDS,
            )
        return row

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_list_workers_reads_one_snapshot_across_both_statements(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A worker committed between the fleet and page statements stays
    invisible to both, rather than appearing only in the returned page."""
    schema = module_pg_schema.schema_name
    async with _pool(clean_jobs_app).acquire() as conn:
        original = await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS)

    insert_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        pool = _ConcurrentWorkerInsertPool(
            _pool(clean_jobs_app), insert_conn=insert_conn, schema=schema
        )
        summary = await _list_workers(
            pool,  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
            render(schema),
            liveness_seconds=_LIVENESS_SECONDS,
            limit=10,
            timeout=5.0,
        )
    finally:
        await insert_conn.close()

    assert pool.inserted is True
    assert (summary.active_count, summary.stale_count) == (1, 0)
    assert [worker.worker_id for worker in summary.workers] == [original]


async def test_list_workers_is_wired_through_jobs_client_and_taskq(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both production client entry points reach the same backend read, and each
    forwards the caller's bounds through to it."""
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS, pid=77)
        await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS + 5, pid=78)

    client_summary = await JobsClient(clean_jobs_app.backend).list_workers(liveness_seconds=60)
    assert [(worker.pid, worker.is_alive) for worker in client_summary.workers] == [
        (77, True),
        (78, True),
    ]
    assert client_summary.liveness_window_seconds == 60

    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as taskq:
        taskq_summary = await taskq.list_workers(liveness_seconds=60)
        page = await taskq.list_workers(liveness_seconds=60, limit=1)
    assert _worker_projection(taskq_summary) == _worker_projection(client_summary)
    assert (taskq_summary.active_count, taskq_summary.stale_count) == (2, 0)
    # ``limit`` reached the backend through both client faces.
    assert page.truncated is True
    assert [worker.pid for worker in page.workers] == [77]

    # ``timeout`` reached the backend's eager validator through the client.
    with pytest.raises(ValueError):
        await JobsClient(clean_jobs_app.backend).list_workers(timeout=0)


def _plan_index_usage(plan: dict[str, Any]) -> list[tuple[str, str | None, str | None, str]]:
    """(node type, relation, index name, index condition) per node."""
    out: list[tuple[str, str | None, str | None, str]] = []
    stack: list[dict[str, Any]] = [plan]
    while stack:
        node = stack.pop()
        out.append(
            (
                str(node.get("Node Type")),
                node.get("Relation Name"),
                node.get("Index Name"),
                str(node.get("Index Cond") or ""),
            )
        )
        stack.extend(node.get("Plans") or [])
    return out


def _plan_document(raw: object) -> dict[str, Any]:
    parsed: Any = json.loads(raw) if isinstance(raw, str) else raw
    return parsed[0]["Plan"]  # type: ignore[no-any-return]  # Why: EXPLAIN FORMAT JSON is a list with one plan document.


async def test_list_workers_plans_are_index_served_without_scanning_jobs(
    clean_jobs_app: JobsApp,
) -> None:
    """On a hot table dominated by terminal history, neither statement
    sequential-scans ``jobs``, and each worker's running count rides
    ``jobs_locked_by_worker_running_idx`` rather than a scan of the hot table."""
    schema = _schema(clean_jobs_app)
    bundle = render(schema)

    async with _pool(clean_jobs_app).acquire() as conn:
        worker_id = await _seed_worker(conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS)
        await _seed_jobs(conn, schema, status="running", worker_id=worker_id, count=50)
        await _seed_terminal_jobs(conn, schema, 50_000)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
        # EXPLAIN inside the read's own transaction-local planner pin, so the
        # measured plan is the one production gets, not the planner's default.
        async with conn.transaction():
            await conn.execute(
                "SELECT set_config('plan_cache_mode', 'force_custom_plan', true), "
                "set_config('enable_seqscan', 'off', true)"
            )
            fleet_plan = await conn.fetchval(
                f"EXPLAIN (FORMAT JSON) {bundle.list_workers_fleet}", _LIVENESS_SECONDS
            )
            page_plan = await conn.fetchval(
                f"EXPLAIN (FORMAT JSON) {bundle.list_workers_page}",
                datetime.now(UTC),
                _LIVENESS_SECONDS,
                201,
            )

    for raw, label in ((fleet_plan, "fleet"), (page_plan, "page")):
        usage = _plan_index_usage(_plan_document(raw))
        assert not any(
            node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage
        ), f"list_workers {label} statement sequential-scans jobs: {usage}"

    # The per-worker count must ride the partial index whose predicate the SQL
    # repeats verbatim; an unindexed count would scan the hot table once per
    # returned worker.
    page_indexes = {name for _, _, name, _ in _plan_index_usage(_plan_document(page_plan))}
    assert "jobs_locked_by_worker_running_idx" in page_indexes


async def test_list_workers_never_visits_job_attempts(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The fleet read answers from ``workers``, ``maintenance_leader`` and the
    live-running index; an attempt-history log of any size contributes zero
    visited rows. Measured as rows the engine actually read, through a real
    row-level-security counter rather than by inspecting the SQL."""
    schema = _schema(clean_jobs_app)
    bundle = render(schema)
    pool = _pool(clean_jobs_app)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema, table="job_attempts")
        async with pool.acquire() as seed_conn:
            worker_id = await _seed_worker(
                seed_conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS
            )
            await _seed_jobs(seed_conn, schema, status="running", worker_id=worker_id, count=2)
            await _seed_jobs(seed_conn, schema, status="succeeded", worker_id=worker_id, count=40)
            await _seed_attempts_for_worker(seed_conn, schema, worker_id)

        fleet_counter = RowVisitCounter(pool, schema, method="fetchrow")
        fleet = await _list_workers(
            fleet_counter, bundle, liveness_seconds=_LIVENESS_SECONDS, limit=50, timeout=5.0
        )
        page_counter = RowVisitCounter(pool, schema, method="fetch")
        page = await _list_workers(
            page_counter, bundle, liveness_seconds=_LIVENESS_SECONDS, limit=50, timeout=5.0
        )

        # Positive control: the same role and counter see every seeded attempt,
        # so the zeros below are the read never visiting the table, not a
        # counter that silently stopped firing. Measured twice because the first
        # ``nextval`` on a fresh sequence leaves ``last_value`` at 1, so a first
        # before/after delta under-counts by one.
        await _count_seeded_attempts(pool, schema)
        attempts, visits = await _count_seeded_attempts(pool, schema)
    finally:
        await _remove_row_visit_policy(conn, schema, "job_attempts")
        await conn.close()

    assert [worker.running_jobs for worker in page.workers] == [2]
    assert (fleet.active_count, fleet.stale_count) == (1, 0)
    assert fleet_counter.per_statement == [0], fleet_counter.by_statement
    assert page_counter.per_statement == [0], page_counter.by_statement
    assert attempts == 40
    assert visits == 40


async def _count_list_workers_row_visits(
    pool: asyncpg.Pool, schema: str, bundle: SqlTemplates
) -> tuple[int, int]:
    """Rows the engine visits for one fleet read, as ``(page, fleet)``.

    The fleet aggregate runs under ``fetchrow`` and the page under ``fetch``.
    ``force_read_write`` because the counting policy's ``nextval()`` is refused
    inside the ``READ ONLY`` transaction the read opens; the flag cannot change
    which rows a SELECT visits, and the read-only contract is pinned by its own
    visibility test.
    """
    fleet_visits = page_visits = 0
    for method in ("fetchrow", "fetch"):
        counter = RowVisitCounter(pool, schema, method=method, force_read_write=True)
        await _list_workers(
            counter,  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
            bundle,
            liveness_seconds=_LIVENESS_SECONDS,
            limit=50,
            timeout=5.0,
        )
        visits = sum(counter.per_statement)
        if method == "fetchrow":
            fleet_visits = visits
        else:
            page_visits = visits
    return page_visits, fleet_visits


async def test_list_workers_row_visits_are_independent_of_terminal_history(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Growing the terminal population 10x leaves the read's visited ``jobs``
    rows bounded by the live running work (a small plan-choice variance
    allowed), never proportional to terminal history."""
    schema = _schema(clean_jobs_app)
    bundle = render(schema)
    pool = _pool(clean_jobs_app)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema, table="jobs")
        async with pool.acquire() as seed_conn:
            for _ in range(2):
                worker_id = await _seed_worker(
                    seed_conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS
                )
                await _seed_jobs(seed_conn, schema, status="running", worker_id=worker_id, count=2)
        await _seed_terminal_jobs(conn, schema, _HISTORY_TERMINAL_ROWS)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
        # Warm the visit sequence: a freshly created sequence reads last_value
        # 1 before its first nextval, so the first measurement would miss a
        # visit and compare a real measurement against an off-by-one.
        await _count_list_workers_row_visits(pool, schema, bundle)
        small = await _count_list_workers_row_visits(pool, schema, bundle)

        await _seed_terminal_jobs(conn, schema, _HISTORY_GROWTH_ROWS)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
        large = await _count_list_workers_row_visits(pool, schema, bundle)
    finally:
        await _remove_row_visit_policy(conn, schema, "jobs")
        await conn.close()

    assert small[0] > 0  # the live running work is visited, so the counter is armed
    assert small[0] <= _HISTORY_TERMINAL_ROWS // 10, small
    assert small[0] + _HISTORY_VISIT_HEADROOM >= large[0], (
        "list_workers' page statement visited far more jobs rows after the "
        f"terminal population grew to {_HISTORY_TERMINAL_ROWS + _HISTORY_GROWTH_ROWS} "
        f"rows ({small[0]} -> {large[0]}); the walk is no longer bounded by the "
        "live running work"
    )
    assert small[1] == 0 and large[1] == 0, (
        "list_workers' fleet statement visited jobs rows "
        f"({small[1]} -> {large[1]}); it must answer from workers and "
        "maintenance_leader alone"
    )


async def test_list_workers_runs_inside_a_read_only_transaction(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The read executes in a ``READ ONLY`` transaction, asserted through a real
    PostgreSQL visibility rule rather than by inspecting kwargs.

    An RLS policy exposes the fleet only while ``transaction_read_only`` is on,
    so a read that forgot the flag sees no workers and fails. The installed
    counter role is the only role RLS applies to (the owner bypasses it). The
    two tables the read touches are restored to ``ROW LEVEL SECURITY`` disabled
    afterwards, so this check leaves no policy for a later test to inherit.
    """
    schema = _schema(clean_jobs_app)
    bundle = render(schema)
    pool = _pool(clean_jobs_app)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema, table="workers")
        for table in ("workers", "jobs"):
            # The jobs counter's policy bumps a sequence, which a READ ONLY
            # transaction refuses; the read-only visibility policy replaces it for the run.
            await conn.execute(
                f'DROP POLICY IF EXISTS taskq_count_row_visits ON "{schema}".{table}'
            )
            await conn.execute(f'ALTER TABLE "{schema}".{table} ENABLE ROW LEVEL SECURITY')
            await conn.execute(
                f'CREATE POLICY list_workers_read_only_visibility ON "{schema}".{table} '
                "USING (current_setting('transaction_read_only') = 'on')"
            )
        async with pool.acquire() as seed_conn:
            worker_id = await _seed_worker(
                seed_conn, schema, last_seen_age_seconds=_LIVE_AGE_SECONDS
            )
            await _seed_jobs(seed_conn, schema, status="running", worker_id=worker_id, count=2)

        counter = RowVisitCounter(pool, schema, method="not_measured")
        summary = await _list_workers(
            counter,  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
            bundle,
            liveness_seconds=_LIVENESS_SECONDS,
            limit=10,
            timeout=5.0,
        )
        # Negative control: the same role sees no workers outside a read-only
        # transaction, so the assertion below measures the flag rather than a
        # policy that never fires.
        control = RowVisitCounter(pool, schema, method="not_measured")
        async with control.acquire() as control_conn:
            hidden = await control_conn.fetchval(f'SELECT count(*) FROM "{schema}".workers')
    finally:
        for table in ("workers", "jobs"):
            await _remove_row_visit_policy(conn, schema, table)
        await conn.close()

    assert [worker.worker_id for worker in summary.workers] == [worker_id]
    assert summary.workers[0].running_jobs == 2
    assert (summary.active_count, summary.stale_count) == (1, 0)
    assert hidden == 0
