# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the fixture's own schema identifier; all values are $n-bound.

"""Real-PostgreSQL behaviour for ``Backend.dead_letter_summary``.

Covers what the in-memory mirror in ``tests/test_dead_letter_summary.py``
cannot: the production read against a migrated schema and against a genuine
pre-``01.00.48`` checkpoint. The oracles are the observable contract, not the
SQL: open depth ignoring closed episodes, truncation at the cap boundary, the
oldest open age measured on the database clock, both client faces, the
missing-table classification across all three ledgers (supported pre-DLQ
installation, unmigrated/wrong schema, post-``01.00.48`` drift), the read-only
and statement-timeout bounds, and the cost bound (the shared sample statement
is the one executed, its plan is index-served, and its visited rows are
independent of closed-episode history).
"""

from __future__ import annotations

import json
import sys
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import asyncpg
import pytest

from taskq.backend._dlq_read import (
    _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE,
    _dead_letter_summary,
)
from taskq.client import JobsClient, TaskQ
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.dlq import DeadLetterFilter, DeadLetterSummary
from taskq.exceptions import SchemaNotMigratedError
from taskq.testing.fixtures import JobsApp, pg_backend_on_throwaway_schema
from taskq.testing.pg import RowVisitCounter, install_row_visit_counter

from ._dlq_fixtures import (
    backdate_open_episode,
    ensure_worker,
    fresh_worker_id,
)
from ._dlq_fixtures import (
    failed_job as _pg_failed_job,
)
from ._dlq_memory import (
    START as _MEMORY_START,
)
from ._dlq_memory import (
    failed_job as _memory_failed_job,
)
from ._dlq_memory import (
    make_backend as _make_memory_backend,
)
from ._read_bounds import plan_index_usage as _plan_index_usage

if TYPE_CHECKING:
    from taskq.testing.fixtures import ModulePgSchema

pytestmark = pytest.mark.integration

#: The migration that creates ``dead_letter_entries``; its absence from the
#: ledger is what makes a missing table a supported pre-DLQ installation.
_DEAD_LETTER_MIGRATION_KEY = "01.00.48_01:pre"
#: The last checkpoint before that migration: the schema a deployment that
#: predates the DLQ actually ran.
_PRE_DEAD_LETTER_CHECKPOINT = "01.00.47_01"

#: Closed-episode populations for the cost oracles: the read must not care
#: how much closed history sits behind the open queue.
_CLOSED_ROWS = 10_000
_CLOSED_GROWTH_ROWS = 90_000
#: A handful of rows may differ between two measurements as plans and RLS
#: policy evaluation vary; anything proportional to the 90k rows added between
#: them is the defect this oracle hunts.
_HISTORY_VISIT_HEADROOM = 64

#: The open episodes the cost oracles read: small enough that a bounded read
#: visits a constant handful of rows.
_OPEN_ROWS = 3


def _schema(app: JobsApp) -> str:
    return app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


def _pool(app: JobsApp) -> asyncpg.Pool:
    return app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


async def _seed_episodes(
    conn: asyncpg.Connection,
    schema: str,
    *,
    count: int,
    state: str = "open",
    age_seconds: int = 0,
) -> None:
    """Seed *count* episodes in one statement (no per-row round trips)."""
    closed = state != "open"
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # Why: fixture-owned schema identifier; every value is a $N bind.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at, closed_at) "
        "SELECT uuidv7(), 1, 'test_actor', 'default', "
        f"'failed'::\"{schema}\".job_status, 'failed', $1, "
        "clock_timestamp() - make_interval(secs => $2), "
        "CASE WHEN $3 THEN clock_timestamp() ELSE NULL END "
        "FROM generate_series(1, $4)",
        state,
        age_seconds,
        closed,
        count,
    )


async def _applied_migration_keys(app: JobsApp) -> set[str]:
    async with _pool(app).acquire() as conn:
        rows = await conn.fetch(f'SELECT version FROM "{_schema(app)}".schema_migrations')
    return {str(row["version"]) for row in rows}


async def test_dead_letter_summary_counts_only_open_episodes(clean_jobs_app: JobsApp) -> None:
    """The depth is the queue an operator still owes and the age is its oldest
    arrival: redriven and discarded episodes are history."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)

    oldest_job = await _pg_failed_job(backend, worker_id)
    await _pg_failed_job(backend, worker_id)
    await _pg_failed_job(backend, worker_id)
    open_entries = (await backend.list_dead_letters(DeadLetterFilter(), limit=10)).entries
    oldest = next(entry for entry in open_entries if entry.source_job_id == oldest_job)
    async with _pool(clean_jobs_app).acquire() as conn:
        await backdate_open_episode(conn, schema, oldest.dead_letter_id, age=timedelta(hours=2))

    summary = await backend.dead_letter_summary()

    assert summary.installed is True
    assert (summary.open_count, summary.truncated) == (3, False)
    assert summary.sample_cap == DEAD_LETTER_DEPTH_SAMPLE_CAP
    assert summary.oldest_open_age_seconds == pytest.approx(7_200, abs=5)

    # Closing two episodes through the real operator writers leaves the third
    # open; closed episodes contribute neither depth nor age.
    others = [entry for entry in open_entries if entry.dead_letter_id != oldest.dead_letter_id]
    assert (await backend.redrive_dead_letter(others[0].dead_letter_id)).status == "redriven"
    assert (
        await backend.discard_dead_letters([others[1].dead_letter_id], reason="handled")
    ).dead_letter_ids == (others[1].dead_letter_id,)

    remaining = await backend.dead_letter_summary()

    assert (remaining.open_count, remaining.truncated) == (1, False)
    assert remaining.oldest_open_age_seconds == pytest.approx(7_200, abs=5)


async def test_dead_letter_summary_reports_no_age_for_an_empty_queue(
    clean_jobs_app: JobsApp,
) -> None:
    """An installed queue with nothing open reports no age, never ``0.0``."""
    summary = await clean_jobs_app.backend.dead_letter_summary()

    assert summary == DeadLetterSummary(
        installed=True,
        open_count=0,
        truncated=False,
        sample_cap=DEAD_LETTER_DEPTH_SAMPLE_CAP,
        oldest_open_age_seconds=None,
    )


async def test_dead_letter_summary_truncates_at_the_cap_boundary(
    clean_jobs_app: JobsApp,
) -> None:
    """At the cap the depth is exact; one row past it the report saturates at
    the cap with ``truncated`` set, and the age stays exact either way."""
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_episodes(conn, schema, count=3, age_seconds=90)
        await _seed_episodes(conn, schema, count=5, state="discarded")

    backend = clean_jobs_app.backend
    at_cap = await backend.dead_letter_summary(sample_cap=3)

    assert (at_cap.open_count, at_cap.truncated, at_cap.sample_cap) == (3, False, 3)
    assert at_cap.oldest_open_age_seconds == pytest.approx(90, abs=5)

    over_cap = await backend.dead_letter_summary(sample_cap=2)

    assert (over_cap.open_count, over_cap.truncated, over_cap.sample_cap) == (2, True, 2)
    # The age is a live clock reading on each call and is NOT truncated with
    # the depth: both reads report the same oldest episode.
    assert over_cap.oldest_open_age_seconds == pytest.approx(
        at_cap.oldest_open_age_seconds or 0.0, abs=5
    )


async def test_dead_letter_summary_accepts_sys_maxsize_as_the_cap(
    clean_jobs_app: JobsApp,
) -> None:
    """A caller using ``sys.maxsize`` for no practical cap gets the depth, not
    an overflow from the internal one-row truncation look-ahead."""
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_episodes(conn, schema, count=4)

    summary = await clean_jobs_app.backend.dead_letter_summary(sample_cap=sys.maxsize)

    assert (summary.open_count, summary.truncated) == (4, False)


def _assert_same_summary(actual: DeadLetterSummary, expected: DeadLetterSummary) -> None:
    """Same queue verdict and cap; the age is a live clock reading, so it is
    compared within a second rather than for identity."""
    assert (
        actual.installed,
        actual.open_count,
        actual.truncated,
        actual.sample_cap,
    ) == (
        expected.installed,
        expected.open_count,
        expected.truncated,
        expected.sample_cap,
    )
    assert actual.oldest_open_age_seconds == pytest.approx(
        expected.oldest_open_age_seconds or 0.0, abs=1
    )


async def test_clients_read_the_same_summary_over_postgres(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``JobsClient`` and ``TaskQ`` carry the backend's summary unchanged, so
    the public surfaces are wired rather than re-derived."""
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_episodes(conn, schema, count=2, age_seconds=60)

    expected = await clean_jobs_app.backend.dead_letter_summary(sample_cap=5)
    _assert_same_summary(
        await JobsClient(clean_jobs_app.backend).dead_letter_summary(sample_cap=5), expected
    )

    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as taskq:
        _assert_same_summary(await taskq.dead_letter_summary(sample_cap=5), expected)


async def test_dead_letter_summary_matches_the_in_memory_summary(
    clean_jobs_app: JobsApp,
) -> None:
    """Identical open and closed populations answer the same depth, truncation
    and absent-age verdict on both backends; a divergence here would let a
    test pass over code that misreports the real queue."""
    pg_backend = clean_jobs_app.backend
    memory_backend = _make_memory_backend()
    schema = _schema(clean_jobs_app)
    worker_id = fresh_worker_id()
    await ensure_worker(pg_backend, worker_id)

    for _ in range(3):
        await _pg_failed_job(pg_backend, worker_id)
        await _memory_failed_job(memory_backend)

    # One episode becomes two hours old on both sides of the twin, and both
    # sides gain a fourth (fresh) episode after that point.
    backdated = (await pg_backend.list_dead_letters(DeadLetterFilter(), limit=10)).entries[0]
    async with _pool(clean_jobs_app).acquire() as conn:
        await backdate_open_episode(conn, schema, backdated.dead_letter_id, age=timedelta(hours=2))
    memory_backend.advance_clock_to(_MEMORY_START + timedelta(hours=2))
    await _pg_failed_job(pg_backend, worker_id)
    await _memory_failed_job(memory_backend)

    for sample_cap in (1, 2, 4):
        pg_summary = await pg_backend.dead_letter_summary(sample_cap=sample_cap)
        memory_summary = await memory_backend.dead_letter_summary(sample_cap=sample_cap)
        assert (
            pg_summary.installed,
            pg_summary.open_count,
            pg_summary.truncated,
            pg_summary.sample_cap,
            pg_summary.oldest_open_age_seconds is None,
        ) == (
            memory_summary.installed,
            memory_summary.open_count,
            memory_summary.truncated,
            memory_summary.sample_cap,
            memory_summary.oldest_open_age_seconds is None,
        )
        assert pg_summary.oldest_open_age_seconds == pytest.approx(
            memory_summary.oldest_open_age_seconds or 0.0, abs=5
        )

    # The oldest open episode on both sides is the two-hour-old one.
    assert (await pg_backend.dead_letter_summary()).oldest_open_age_seconds == pytest.approx(
        7_200, abs=5
    )

    pg_open = (await pg_backend.list_dead_letters(DeadLetterFilter(), limit=10)).entries
    pg_discarded = await pg_backend.discard_dead_letters(
        [entry.dead_letter_id for entry in pg_open], reason="done"
    )
    memory_open = (await memory_backend.list_dead_letters(DeadLetterFilter(), limit=10)).entries
    memory_discarded = await memory_backend.discard_dead_letters(
        [entry.dead_letter_id for entry in memory_open], reason="done"
    )

    assert len(pg_discarded.dead_letter_ids) == len(memory_discarded.dead_letter_ids) == 4
    drained_pg = await pg_backend.dead_letter_summary()
    drained_memory = await memory_backend.dead_letter_summary()

    assert (drained_pg.open_count, drained_pg.truncated) == (0, False)
    assert (drained_memory.open_count, drained_memory.truncated) == (0, False)
    assert drained_pg.oldest_open_age_seconds is None
    assert drained_memory.oldest_open_age_seconds is None


async def test_dead_letter_summary_reports_not_installed_before_the_dlq_migration(
    pg_dsn: str,
) -> None:
    """A genuine pre-``01.00.48`` checkpoint (initial migration recorded, DLQ
    migration not, no episode table) answers ``installed=False`` on both
    faces instead of surfacing a missing-table error."""
    async with pg_backend_on_throwaway_schema(
        pg_dsn, prefix="dls_pre", migration_target=_PRE_DEAD_LETTER_CHECKPOINT
    ) as app:
        applied = await _applied_migration_keys(app)
        assert "01.00.00_01:pre" in applied, "the checkpoint must record the initial migration"
        assert _DEAD_LETTER_MIGRATION_KEY not in applied

        backend_summary = await app.backend.dead_letter_summary(sample_cap=9)
        client_summary = await JobsClient(app.backend).dead_letter_summary(sample_cap=9)

    assert backend_summary == DeadLetterSummary(
        installed=False,
        open_count=0,
        truncated=False,
        sample_cap=9,
        oldest_open_age_seconds=None,
    )
    assert client_summary == backend_summary


async def _missing_table_schema(
    app: JobsApp,
    *,
    drop_ledger: bool,
    unrelated_ledger: bool,
) -> None:
    """Remove the episode table and reshape the ledger to one wrong regime."""
    schema = _schema(app)
    async with _pool(app).acquire() as conn:
        await conn.execute(f'DROP TABLE "{schema}".dead_letter_entries CASCADE')
        if drop_ledger:
            await conn.execute(f'DROP TABLE "{schema}".schema_migrations')
            return
        await conn.execute(f'DELETE FROM "{schema}".schema_migrations')
        if unrelated_ledger:
            await conn.execute(
                f'INSERT INTO "{schema}".schema_migrations (version, checksum) VALUES ($1, $2)',
                "99.99.99_01:pre",
                "0" * 64,
            )


#: The three wrong-schema ledgers that must NOT degrade to ``installed=False``:
#: no ledger at all, an empty ledger, and a non-empty ledger unrelated to TaskQ.
_WRONG_LEDGER_REGIMES = {
    "missing_ledger": {"drop_ledger": True, "unrelated_ledger": False},
    "empty_ledger": {"drop_ledger": False, "unrelated_ledger": False},
    "unrelated_ledger": {"drop_ledger": False, "unrelated_ledger": True},
}


@pytest.fixture(
    params=sorted(_WRONG_LEDGER_REGIMES),
    ids=sorted(_WRONG_LEDGER_REGIMES),
)
async def wrong_schema_without_dead_letter_table(
    pg_dsn: str, request: pytest.FixtureRequest
) -> AsyncIterator[JobsApp]:
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="dls_wrong") as app:
        await _missing_table_schema(app, **_WRONG_LEDGER_REGIMES[request.param])
        yield app


async def test_missing_table_on_a_wrong_schema_surfaces_the_error(
    wrong_schema_without_dead_letter_table: JobsApp,
) -> None:
    """An unmigrated, empty, or unrelated schema is not a supported pre-DLQ
    installation: the missing table surfaces as the driver's error, and the
    client translates it to the actionable setup error with the cause kept."""
    app = wrong_schema_without_dead_letter_table

    with pytest.raises(asyncpg.UndefinedTableError):
        await app.backend.dead_letter_summary()

    with pytest.raises(SchemaNotMigratedError) as exc_info:
        await JobsClient(app.backend).dead_letter_summary()

    assert isinstance(exc_info.value.__cause__, asyncpg.UndefinedTableError)


async def test_missing_table_after_the_dlq_migration_surfaces_the_error(
    pg_dsn: str,
) -> None:
    """A schema whose ledger records the DLQ migration but whose table is
    missing is drift: it must surface, never masquerade as ``installed=False``
    (which would read as a healthy, empty queue)."""
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="dls_drift") as app:
        schema = _schema(app)
        async with _pool(app).acquire() as conn:
            await conn.execute(f'DROP TABLE "{schema}".dead_letter_entries CASCADE')
        applied = await _applied_migration_keys(app)
        assert _DEAD_LETTER_MIGRATION_KEY in applied

        with pytest.raises(asyncpg.UndefinedTableError):
            await app.backend.dead_letter_summary()

        with pytest.raises(SchemaNotMigratedError) as exc_info:
            await JobsClient(app.backend).dead_letter_summary()

    assert isinstance(exc_info.value.__cause__, asyncpg.UndefinedTableError)


class _RecordingPool:
    """Delegate the real pool and record each ``fetchrow`` the read issues."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[tuple[str, tuple[object, ...]]] = []
        self.plans: list[dict[str, Any]] = []

    def acquire(self, **kwargs: object) -> Any:
        outer = self
        inner_acquire = self._pool.acquire(**kwargs)

        class _Acquire:
            async def __aenter__(self) -> Any:
                return _RecordingConnection(await inner_acquire.__aenter__(), outer)

            async def __aexit__(self, *exc: object) -> Any:
                return await inner_acquire.__aexit__(*exc)

        return _Acquire()


class _RecordingConnection:
    def __init__(self, inner: Any, owner: _RecordingPool) -> None:
        self._inner = inner
        self._owner = owner

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._owner.statements.append((sql, args))
        plan_raw = await self._inner.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args)
        parsed: Any = json.loads(plan_raw) if isinstance(plan_raw, str) else plan_raw
        self._owner.plans.append(parsed[0]["Plan"])
        return await self._inner.fetchrow(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


@pytest.mark.parametrize(
    ("sample_cap", "fetch_limit", "open_rows", "closed_rows"),
    [
        (50, 51, _OPEN_ROWS, 3_000),
        (sys.maxsize, sys.maxsize, _OPEN_ROWS, 3_000),
        (sys.maxsize, sys.maxsize, 3_000, 100_000),
    ],
    ids=["bounded_sample", "maximum_cap_sparse_open", "maximum_cap_dense_open"],
)
async def test_dead_letter_summary_executes_the_shared_statement_with_an_index_served_plan(
    clean_jobs_app: JobsApp,
    sample_cap: int,
    fetch_limit: int,
    open_rows: int,
    closed_rows: int,
) -> None:
    """The read sends the one shared sample statement, binds its clamped
    ``cap + 1`` look-ahead, and uses the open-episode partial index with no
    sequential scan, on a table dominated by closed history. The maximum
    valid cap must not replace the ordered depth walk with a bitmap plus sort."""
    schema = _schema(clean_jobs_app)
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_episodes(conn, schema, count=open_rows, age_seconds=30)
        await _seed_episodes(conn, schema, count=closed_rows, state="discarded")
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".dead_letter_entries')

    pool = _RecordingPool(_pool(clean_jobs_app))
    summary = await _dead_letter_summary(pool, schema, sample_cap=sample_cap, timeout=5.0)  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.

    assert summary.open_count == open_rows
    assert pool.statements, "the read issued no sample statement"
    sql, args = pool.statements[0]
    assert sql == _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE.format(schema=schema)
    assert args == (fetch_limit,)

    assert len(pool.plans) == 1
    usage = _plan_index_usage(pool.plans[0])
    assert not any(
        node == "Seq Scan" and relation == "dead_letter_entries" for node, relation, _, _ in usage
    ), f"dead_letter_summary sequential-scans dead_letter_entries: {usage}"
    index_scans = [
        entry
        for entry in usage
        if entry[0] in {"Index Scan", "Index Only Scan"}
        and entry[1] == "dead_letter_entries"
        and entry[2] == "dead_letter_entries_open_entered_idx"
    ]
    assert len(index_scans) >= 2, (
        f"both the capped depth arm and the oldest-age arm must ride "
        f"dead_letter_entries_open_entered_idx: {usage}"
    )
    assert any(node == "Limit" for node, _, _, _ in usage), (
        f"the depth arm's LIMIT is what bounds the read: {usage}"
    )


async def _count_summary_row_visits(pool: asyncpg.Pool, schema: str) -> int:
    # force_read_write: the counting policy's nextval() is refused inside the
    # READ ONLY transaction the summary opens; read-only cannot change which
    # rows a SELECT visits, and the read-only contract is pinned by its own
    # visibility test below.
    counter = RowVisitCounter(pool, schema, method="fetchrow", force_read_write=True)
    await _dead_letter_summary(counter, schema, sample_cap=50, timeout=5.0)  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
    return sum(counter.per_statement)


async def test_dead_letter_summary_row_visits_are_independent_of_closed_history(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Growing the closed population 10x leaves the visited episode rows
    bounded by the open queue, never proportional to closed history."""
    schema = module_pg_schema.schema_name
    pool = _pool(clean_jobs_app)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema, table="dead_letter_entries")
        await _seed_episodes(conn, schema, count=_OPEN_ROWS)
        await _seed_episodes(conn, schema, count=_CLOSED_ROWS, state="discarded")
        await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')

        baseline = await _count_summary_row_visits(pool, schema)

        await _seed_episodes(conn, schema, count=_CLOSED_GROWTH_ROWS, state="redriven")
        await conn.execute(f'ANALYZE "{schema}".dead_letter_entries')

        grown = await _count_summary_row_visits(pool, schema)
    finally:
        await conn.close()

    # A non-vacuous oracle: the measured read must actually visit the open
    # rows (a broken counter path would otherwise pass at zero visits).
    assert _OPEN_ROWS <= baseline <= _OPEN_ROWS * 2 + _HISTORY_VISIT_HEADROOM, baseline
    assert grown >= _OPEN_ROWS, grown
    assert grown <= baseline + _HISTORY_VISIT_HEADROOM, (
        f"row visits grew from {baseline} to {grown}: the read scales with closed history"
    )


async def test_dead_letter_summary_runs_inside_a_read_only_transaction(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The read executes in a ``READ ONLY`` transaction, asserted through a
    real Postgres visibility rule rather than by inspecting kwargs.

    The visit-counter installer owns the shared, race-safe role/grant setup;
    its sequence policy is replaced here (the sequence write is itself illegal
    in the read-only transaction this test proves) with a policy that only
    exposes episodes while ``transaction_read_only`` is on. A read that forgot
    the flag would see zero open episodes and fail this pin.
    """
    schema = module_pg_schema.schema_name
    pool = _pool(clean_jobs_app)

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema, table="dead_letter_entries")
        await conn.execute(f'DROP POLICY taskq_count_row_visits ON "{schema}".dead_letter_entries')
        await conn.execute(
            f'CREATE POLICY dead_letter_summary_read_only_visibility ON "{schema}".dead_letter_entries '
            "USING (current_setting('transaction_read_only') = 'on')"
        )
        await _seed_episodes(conn, schema, count=2)

        counter = RowVisitCounter(pool, schema, method="not_measured")
        summary = await _dead_letter_summary(counter, schema, sample_cap=10, timeout=5.0)  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
    finally:
        await conn.execute(
            f"DROP POLICY IF EXISTS dead_letter_summary_read_only_visibility "
            f'ON "{schema}".dead_letter_entries'
        )
        await conn.close()

    assert (summary.open_count, summary.truncated) == (2, False)


async def test_dead_letter_summary_statement_timeout_bounds_a_blocked_read(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The backend and both public clients apply the caller's deadline to a
    sample blocked by database maintenance, and every aborted transaction
    releases a reusable pooled connection."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)

    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as taskq:
        reads = (
            backend.dead_letter_summary,
            JobsClient(backend).dead_letter_summary,
            taskq.dead_letter_summary,
        )
        for read in reads:
            async with _pool(clean_jobs_app).acquire() as holder, holder.transaction():
                await holder.execute(
                    f'LOCK TABLE "{schema}".dead_letter_entries IN ACCESS EXCLUSIVE MODE'
                )
                with pytest.raises(asyncpg.QueryCanceledError):
                    await read(timeout=0.1)

            recovered = await read(timeout=5.0)
            assert (
                recovered.installed,
                recovered.open_count,
                recovered.oldest_open_age_seconds,
            ) == (True, 0, None)
