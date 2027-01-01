# ruff: noqa: S608  # Why: schema is a fixed test identifier, not user input; every value is $-bound.
"""Hypertable DDL locking, deadlock recovery, sequence anchoring, and crash
absorption concurrency invariants.

Every test here drives real PostgreSQL / TimescaleDB catalog locks, savepoints,
deadlock detection, and sequence anchoring through ``enable_hypertables`` and
``disable_hypertables`` with deterministic statement-boundary hooks and
``pg_locks`` barriers.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import asyncpg
import pytest
import structlog.testing

from taskq import timescale as timescale_mod
from taskq._advisory import (
    ADVISORY_UNLOCK_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the session-scope release for the copy-window hold this regression places on the holder session; restating the statement here would drift from the lock machinery that owns the convention.
)
from taskq._ids import new_uuid
from taskq.constants import ARCHIVE_COPY_WINDOW_LOCK_PURPOSE, schema_lock_name
from taskq.migrate import apply_pending
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.timescale import (
    HypertableReport,
    TimescaleDBUnavailableError,
    disable_hypertables,
    enable_hypertables,
)
from taskq.worker.leader import archive_expiry_sweep
from tests._pg_locks import wait_for_lock_waiter
from tests.test_timescaledb_hypertables import (
    _TIMESCALE_IMAGE,
    _archive_attempts_fk_validated,
    _assert_no_disable_debris,
    _assert_no_staging_schema,
    _crash_copy,
    _CrashAtSwapStageConn,
    _hypertable_names,
    _migrate,
    _registered_policies,
    _relation_exists,
    _schedule_policies,
    _seed_archived_parent_with_attempt,
    _seed_history,
    _seed_parent_job,
    _seed_parent_with_event,
    _shape_of,
    _ts_settings,
    _vanilla_settings,
)

pytestmark = [pytest.mark.integration, pytest.mark.timescale]


@pytest.fixture(scope="module")
def timescale_container() -> Iterator[Any]:
    """One timescaledb container for this module; skips without Docker."""
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_TIMESCALE_IMAGE,
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def timescale_dsn(timescale_container: Any) -> str:
    """The module container's DSN in asyncpg form."""
    return timescale_container.get_connection_url().replace(
        "postgresql+psycopg2://", "postgresql://"
    )


# ── Composable connection proxy and helpers ───────────────────────────────


class _HookConn:
    """Composable forwarding connection proxy for deterministic statement hooks.

    Forwards ``execute``, ``fetchval``, ``fetch``, ``fetchrow``, ``transaction``,
    and attribute lookups to *inner* while optionally recording statements and
    invoking ``before`` / ``after`` hooks keyed by ``(method, stripped_sql)``.
    """

    def __init__(
        self,
        inner: Any,
        *,
        before: Callable[[str, str], Awaitable[None] | None] | None = None,
        after: Callable[[str, str], Awaitable[None] | None] | None = None,
        record: bool = False,
    ) -> None:
        self._inner = inner
        self._before = before
        self._after = after
        self._record = record
        self.statements: list[str] = []

    async def _run(self, method: str, sql: str, *args: Any) -> Any:
        statement = sql.strip()
        if self._record:
            self.statements.append(statement)
        if self._before is not None:
            outcome = self._before(method, statement)
            if outcome is not None:
                await outcome
        result = await getattr(self._inner, method)(sql, *args)
        if self._after is not None:
            outcome = self._after(method, statement)
            if outcome is not None:
                await outcome
        return result

    async def execute(self, sql: str, *args: Any) -> str:
        return await self._run("execute", sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._run("fetchval", sql, *args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return await self._run("fetch", sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return await self._run("fetchrow", sql, *args)

    def transaction(self, *args: Any, **kwargs: Any) -> Any:
        return self._inner.transaction(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


@dataclass
class _FaultHandle:
    matched: int = 0
    raised: list[BaseException] = field(default_factory=list)


@dataclass
class _HoldHandle:
    reached: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    fired: bool = False
    statements: list[str] = field(default_factory=list)


def _deadlock_error(detail: str | None = None) -> asyncpg.DeadlockDetectedError:
    exc = asyncpg.DeadlockDetectedError("deadlock detected")
    if detail is not None:
        exc.detail = detail
    return exc


def _is_swap_rename(sql: str, schema: str, table: str) -> bool:
    return sql.startswith("ALTER TABLE") and "RENAME TO" in sql and f'"{schema}"."{table}"' in sql


def _is_lock_statement(sql: str, schema: str, table: str) -> bool:
    return sql.startswith("LOCK TABLE") and f'"{schema}"."{table}"' in sql


def _is_row_return(sql: str, schema: str, table: str) -> bool:
    return (
        sql.startswith(f'INSERT INTO "{schema}"."{table}"')
        and f'FROM "{schema}"."{table}__hypertable_trash"' in sql
    )


def _fault_conn(
    inner: Any,
    *,
    predicate: Callable[[str], bool],
    failures: int,
    exception_factory: Callable[[], BaseException] | None = None,
) -> tuple[_HookConn, _FaultHandle]:
    """Return a hook proxy that injects *failures* exceptions before matching executes."""
    handle = _FaultHandle()
    factory = exception_factory or _deadlock_error
    remaining = failures

    def before(method: str, statement: str) -> None:
        nonlocal remaining
        if method == "execute" and predicate(statement):
            handle.matched += 1
            if remaining > 0:
                remaining -= 1
                exc = factory()
                handle.raised.append(exc)
                raise exc

    return _HookConn(inner, before=before), handle


def _hold_conn(
    inner: Any,
    *,
    predicate: Callable[[str], bool],
    when: Literal["before", "after"] = "before",
    methods: tuple[str, ...] = ("execute", "fetchval", "fetch", "fetchrow"),
    once: bool = True,
    record: bool = False,
    arm_predicate: Callable[[str, str], bool] | None = None,
) -> tuple[_HookConn, _HoldHandle]:
    """Return a hook proxy that parks when *predicate* matches a statement."""
    handle = _HoldHandle()
    armed = arm_predicate is None

    async def pause(method: str, statement: str) -> None:
        nonlocal armed
        if not armed:
            if arm_predicate is not None and arm_predicate(method, statement):
                armed = True
            return
        if method not in methods:
            return
        if once and handle.fired:
            return
        if predicate(statement):
            handle.fired = True
            handle.reached.set()
            await handle.release.wait()

    proxy = _HookConn(
        inner,
        before=pause if when == "before" else None,
        after=pause if when == "after" else None,
        record=record,
    )
    handle.statements = proxy.statements
    return proxy, handle


async def _enable_for_disable_test(
    conn: asyncpg.Connection,
    dsn: str,
    schema: str,
    *,
    n_events: int = 20,
    n_archive: int = 5,
    n_attempts: int = 5,
) -> dict[str, int]:
    await _migrate(conn, schema)
    await enable_hypertables(conn, schema=schema, settings=_ts_settings(dsn, schema))
    await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
    return await _seed_history(
        conn, schema, n_events=n_events, n_archive=n_archive, n_attempts=n_attempts
    )


async def _chunk_relations(
    conn: asyncpg.Connection, schema: str, table: str
) -> list[tuple[str, str]]:
    rows = await conn.fetch(
        "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = $1 AND hypertable_name = $2 ORDER BY chunk_name",
        schema,
        table,
    )
    return [(str(row["chunk_schema"]), str(row["chunk_name"])) for row in rows]


async def _assert_matches_fresh_vanilla(conn: asyncpg.Connection, schema: str) -> None:
    fresh = "tsfresh_" + new_uuid().hex[:12]
    try:
        await _migrate(conn, fresh)
        for table in ("job_events", "jobs_archive", "job_attempts_archive"):
            restored = await _shape_of(conn, schema, table)
            vanilla = await _shape_of(conn, fresh, table)
            assert restored == vanilla, (
                f"the restored {table} must be byte-equal to a fresh vanilla migration's shape:\n"
                f"restored={restored}\nfresh={vanilla}"
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{fresh}" CASCADE')


async def _event_lock_held_by_another_session(conn: asyncpg.Connection, schema: str) -> bool:
    """Whether another session holds a granted ACCESS EXCLUSIVE lock on ``job_events``."""
    return bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_locks
                JOIN pg_class c ON c.oid = pg_locks.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE pg_locks.granted
                  AND pg_locks.mode = 'AccessExclusiveLock'
                  AND pg_locks.pid <> pg_backend_pid()
                  AND n.nspname = $1
                  AND c.relname = 'job_events'
            )
            """,
            schema,
        )
    )


async def _event_writer_waiting_on_lock(conn: asyncpg.Connection, schema: str) -> bool:
    """Whether another session's insert into ``job_events`` is blocked on a lock."""
    return bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND wait_event_type = 'Lock'
                  AND state = 'active'
                  AND query LIKE '%INSERT INTO%'
                  AND query LIKE $1
            )
            """,
            f'%"{schema}"."job_events"%',
        )
    )


async def _insert_event_once_visible(conn: asyncpg.Connection, schema: str, parent_id: Any) -> int:
    """Insert one event as soon as the live table is public."""
    insert_sql = (
        f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
        "VALUES ($1, clock_timestamp(), 'state_change', "
        "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id"
    )
    deadline = asyncio.get_running_loop().time() + 60
    while True:
        try:
            return int(await conn.fetchval(insert_sql, parent_id))
        except asyncpg.UndefinedTableError:
            if asyncio.get_running_loop().time() >= deadline:
                raise
            await asyncio.sleep(0.01)


async def _wait_until_blocked_by(
    observer: asyncpg.Connection,
    *,
    waiter_pid: int,
    blocker_pid: int,
    timeout_s: float = 30.0,
) -> None:
    """Wait until PostgreSQL reports *blocker_pid* directly blocking *waiter_pid*."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        blocked = await observer.fetchval(
            "SELECT $2::int = ANY(pg_blocking_pids($1::int))",
            waiter_pid,
            blocker_pid,
        )
        if blocked:
            return
        await asyncio.sleep(0.01)
    raise TimeoutError(
        f"timed out after {timeout_s:g}s waiting for pid {waiter_pid} to block on {blocker_pid}"
    )


# ── Row-return, orphan absorption, and cascade safety ─────────────────────


async def test_disable_preserves_archive_rows_expiring_during_row_return(
    timescale_dsn: str,
) -> None:
    """An expiry delete after the trash insert must not fail the restore."""
    schema = "tsreturnexpiry_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    proxy, hold = _hold_conn(
        disable_conn,
        predicate=lambda sql: _is_row_return(sql, schema, "jobs_archive"),
        when="after",
        methods=("execute",),
    )
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        now = datetime.now(UTC)
        expired = await _seed_archived_parent_with_attempt(
            setup_conn,
            schema,
            finished_at=now,
            expire_at=now - timedelta(hours=1),
        )
        disable_task = asyncio.create_task(
            disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            swept = await archive_expiry_sweep(setup_conn, schema=schema, batch_size=100)
            assert swept.total_deleted == 1
            hold.release.set()
            await asyncio.wait_for(disable_task, 60)
        finally:
            hold.release.set()
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', expired
            )
            == 1
        ), "the restore heap must preserve the expiry-swept parent"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                expired,
            )
            == 0
        ), "the no-FK sweep's parent-linked attempt deleter removes the attempt too"
        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == (
            seeded["jobs_archive"] + 1
        )
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_attempts_archive')
            == seeded["job_attempts_archive"]
        )
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_disable_survives_concurrent_inserts_and_deletes_in_copy_window(
    timescale_dsn: str,
) -> None:
    """Concurrent inserts and deletes across the pre-swap copy window must not
    abort the disable, lose committed inserts, or resurrect deleted rows."""
    schema = "tscopywin_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(
            setup_conn, timescale_dsn, schema, n_events=5, n_archive=3, n_attempts=3
        )
        now = datetime.now(UTC)
        pre_copy_deleted_archive = await _seed_archived_parent_with_attempt(
            setup_conn,
            schema,
            finished_at=now,
            expire_at=now + timedelta(days=7),
        )
        surviving_parent = new_uuid()
        await _seed_parent_job(setup_conn, schema, surviving_parent)
        pre_copy_deleted_event_id = int(
            await setup_conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                "VALUES ($1, clock_timestamp(), 'state_change', "
                "jsonb_build_object('origin', 'pre-copy-deleted')) RETURNING id",
                surviving_parent,
            )
        )
        post_copy_cascade_parent = new_uuid()
        await _seed_parent_job(setup_conn, schema, post_copy_cascade_parent)
        post_copy_cascade_event_id = int(
            await setup_conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                "VALUES ($1, clock_timestamp(), 'state_change', "
                "jsonb_build_object('origin', 'post-copy-cascaded')) RETURNING id",
                post_copy_cascade_parent,
            )
        )

        hooks_fired: set[str] = set()
        post_copy_inserted_archive: Any = None
        pre_copy_inserted_event_ids: list[int] = []
        post_copy_inserted_event_id: int | None = None

        async def before_statement(method: str, statement: str) -> None:
            if method != "execute":
                return
            if statement.startswith(f'CREATE TABLE "{schema}"."jobs_archive__restore"'):
                hooks_fired.add("jobs_archive_before")
                await writer_conn.execute(
                    f'DELETE FROM "{schema}".job_attempts_archive WHERE job_id = $1',
                    pre_copy_deleted_archive,
                )
                await writer_conn.execute(
                    f'DELETE FROM "{schema}".jobs_archive WHERE id = $1',
                    pre_copy_deleted_archive,
                )
            elif statement.startswith(f'CREATE TABLE "{schema}"."job_events__restore"'):
                hooks_fired.add("job_events_before")
                await writer_conn.execute(
                    f'DELETE FROM "{schema}".job_events WHERE id = $1',
                    pre_copy_deleted_event_id,
                )
                for idx in range(2):
                    inserted_id = int(
                        await writer_conn.fetchval(
                            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                            "VALUES ($1, clock_timestamp(), 'state_change', "
                            "jsonb_build_object('origin', $2::text)) RETURNING id",
                            surviving_parent,
                            f"pre-copy-inserted-{idx}",
                        )
                    )
                    pre_copy_inserted_event_ids.append(inserted_id)

        async def after_statement(method: str, statement: str) -> None:
            nonlocal post_copy_inserted_archive, post_copy_inserted_event_id
            if method != "execute":
                return
            if statement.startswith(f'CREATE TABLE "{schema}"."jobs_archive__restore"'):
                hooks_fired.add("jobs_archive_after")
                post_copy_inserted_archive = await _seed_archived_parent_with_attempt(
                    writer_conn,
                    schema,
                    finished_at=datetime.now(UTC),
                    expire_at=datetime.now(UTC) + timedelta(days=7),
                )
            elif statement.startswith(f'CREATE TABLE "{schema}"."job_events__restore"'):
                hooks_fired.add("job_events_after")
                post_copy_inserted_event_id = int(
                    await writer_conn.fetchval(
                        f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                        "VALUES ($1, clock_timestamp(), 'state_change', "
                        "jsonb_build_object('origin', 'post-copy-inserted')) RETURNING id",
                        surviving_parent,
                    )
                )
                await writer_conn.execute(
                    f'DELETE FROM "{schema}".jobs WHERE id = $1',
                    post_copy_cascade_parent,
                )

        proxy = _HookConn(disable_conn, before=before_statement, after=after_statement)
        report = await disable_hypertables(
            proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )

        assert set(report.converted) == {"jobs_archive", "job_attempts_archive", "job_events"}
        assert hooks_fired == {
            "jobs_archive_before",
            "jobs_archive_after",
            "job_events_before",
            "job_events_after",
        }
        assert post_copy_inserted_archive is not None
        assert post_copy_inserted_event_id is not None

        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1',
                pre_copy_deleted_archive,
            )
            == 0
        ), "pre-copy deleted archive row must not be resurrected"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1',
                post_copy_inserted_archive,
            )
            == 1
        ), "post-copy inserted archive row must not be lost"
        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == (
            seeded["jobs_archive"] + 1
        )
        assert await setup_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_attempts_archive'
        ) == (seeded["job_attempts_archive"] + 1)

        for deleted_id in (pre_copy_deleted_event_id, post_copy_cascade_event_id):
            assert (
                await setup_conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".job_events WHERE id = $1',
                    deleted_id,
                )
                == 0
            ), "deleted or cascade-deleted event must not be resurrected"
        for inserted_id in (*pre_copy_inserted_event_ids, post_copy_inserted_event_id):
            assert (
                await setup_conn.fetchval(
                    f'SELECT count(*) FROM "{schema}".job_events WHERE id = $1',
                    inserted_id,
                )
                == 1
            ), "concurrently inserted event must not be lost"
        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == (
            seeded["job_events"] + len(pre_copy_inserted_event_ids) + 1
        )

        next_event_id = int(
            await setup_conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb) RETURNING id",
                surviving_parent,
            )
        )
        assert next_event_id > post_copy_inserted_event_id
        assert await _hypertable_names(setup_conn, schema) == set()
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_disable_stages_recovery_copy_under_the_copy_window_lock(
    timescale_dsn: str,
) -> None:
    """The disable's restore-heap staging cannot overlap a cleanup slice.

    The maintenance orphan cleanup holds the schema's archive copy-window
    advisory lock across each slice's parent-population discovery and its
    guarded DELETE, so the disable's staging - the transaction that makes a
    new parent-holding ``__restore`` copy visible - must wait behind an
    in-flight slice instead of staging inside its window. A parent deleted
    right after an uncoordinated staging captured it would survive only in
    the copy, invisible to the slice's already-rendered parent-existence
    guard, and its attempt would be deleted while still recoverable.
    """
    schema = "tscopylock_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    holder_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(
            setup_conn, timescale_dsn, schema, n_events=5, n_archive=3, n_attempts=3
        )
        # The state an in-flight orphan-cleanup slice presents to the
        # disable: the schema's copy-window lock held on another session.
        # Session-scoped on purpose - a session hold of the same key blocks
        # the staging transaction's xact acquire exactly like a slice's
        # hold does, while an OPEN TRANSACTION holder would additionally
        # stall the disable's pre-staging CONCURRENTLY index work on its
        # snapshot and never reach the window under test.
        await holder_conn.execute(
            "SELECT pg_advisory_lock(hashtextextended($1, 0))",
            schema_lock_name(ARCHIVE_COPY_WINDOW_LOCK_PURPOSE, schema),
        )
        try:
            disable_pid = await disable_conn.fetchval("SELECT pg_backend_pid()")
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            # The disable reaches the staging acquire and blocks behind the
            # holder. The advisory bind is parameterized, so pin the lock
            # barrier to the disable's backend pid; the prelude (census,
            # policy removal, crash convergence, staging-schema rebuild)
            # runs first, so the bound must cover it.
            await wait_for_lock_waiter(
                setup_conn,
                query_fragment="pg_advisory_xact_lock",
                pid=disable_pid,
                timeout_s=60.0,
            )
            assert not await _relation_exists(setup_conn, schema, "jobs_archive__restore"), (
                "the disable must not stage a recovery copy while a cleanup "
                "slice holds the copy-window lock"
            )
        finally:
            await holder_conn.execute(
                ADVISORY_UNLOCK_SQL,
                schema_lock_name(ARCHIVE_COPY_WINDOW_LOCK_PURPOSE, schema),
            )
        report = await asyncio.wait_for(disable_task, timeout=120.0)
        assert set(report.converted) == {"jobs_archive", "job_attempts_archive", "job_events"}
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive')
            == seeded["jobs_archive"]
        )
        assert await _hypertable_names(setup_conn, schema) == set()
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await holder_conn.close()
        await disable_conn.close()


async def test_disable_converges_crash_debris_holding_cascade_deleted_events(
    timescale_dsn: str,
) -> None:
    """A leftover restore heap holding cascade-deleted events drops them cleanly."""
    schema = "tscascadedebris_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        seeded = await _seed_history(conn, schema, n_events=20, n_archive=5, n_attempts=5)
        contender_job = new_uuid()
        await _seed_parent_job(conn, schema, contender_job)
        await conn.executemany(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            [(contender_job,), (contender_job,)],
        )
        await _crash_copy(conn, schema, source="job_events", copy="job_events__restore")
        await conn.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', contender_job)
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events RENAME TO "job_events__hypertable_trash"'
        )

        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )

        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        assert await _archive_attempts_fk_validated(conn, schema)
        event_fk_validated = await conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert event_fk_validated is True
        assert (
            await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            == seeded["job_events"]
        )
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
                contender_job,
            )
            == 0
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_absorb_orphan_rows_allows_concurrent_live_delete_without_error_or_resurrection(
    timescale_dsn: str,
) -> None:
    """A concurrent live delete after the absorb's atomic insert must stand.

    If a retention sweep deletes a live row between the absorb's twin-guarded
    ``INSERT`` and its ``DROP TABLE``, recovery must not raise a false short-copy
    error or resurrect the authoritatively deleted row, while still rescuing
    genuinely missing rows from the crash copy."""
    schema = "tsabsorblivedel_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    proxy, hold = _hold_conn(
        disable_conn,
        predicate=lambda sql: (
            sql.startswith(f'INSERT INTO "{schema}"."job_events"')
            and f'FROM "{schema}"."job_events__restore"' in sql
        ),
        when="after",
        methods=("execute",),
    )
    try:
        await _migrate(setup_conn, schema)
        await _seed_history(setup_conn, schema, n_events=4, n_archive=1, n_attempts=1)
        event_ids = [
            int(row["id"])
            for row in await setup_conn.fetch(
                f'SELECT id FROM "{schema}".job_events ORDER BY id ASC'
            )
        ]
        live_deleted_id, missing_rescued_id = event_ids[0], event_ids[1]
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
        )
        # Drop one live row so absorb must rescue it while keeping the other live
        # until the concurrent delete lands right after the absorb insert.
        await setup_conn.execute(
            f'DELETE FROM "{schema}".job_events WHERE id = $1', missing_rescued_id
        )

        disable_task = asyncio.create_task(
            disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            await setup_conn.execute(
                f'DELETE FROM "{schema}".job_events WHERE id = $1', live_deleted_id
            )
            hold.release.set()
            await asyncio.wait_for(disable_task, 60)
            disable_task = None
        finally:
            hold.release.set()
            if disable_task is not None and not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        surviving_ids = {
            int(row["id"])
            for row in await setup_conn.fetch(f'SELECT id FROM "{schema}".job_events')
        }
        assert missing_rescued_id in surviving_ids, (
            "the genuinely missing row from the crash copy must be rescued"
        )
        assert live_deleted_id not in surviving_ids, (
            "the concurrent authoritative live delete must not be resurrected"
        )
        assert not await _relation_exists(setup_conn, schema, "job_events__restore")
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_absorb_with_live_fk_survives_an_inflight_parent_delete(
    timescale_dsn: str,
) -> None:
    """An in-flight ``DELETE FROM jobs`` committing during ``job_events``
    absorption must retry cleanly and drop the cascade artifact instead of
    escaping as a raw ``ForeignKeyViolationError``."""
    schema = "tsabsorbfkrace_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    killer = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    killer_tx: Any = None
    try:
        await _migrate(setup_conn, schema)
        surviving_job = new_uuid()
        deleted_job = new_uuid()
        await _seed_parent_job(setup_conn, schema, surviving_job)
        await _seed_parent_job(setup_conn, schema, deleted_job)
        await setup_conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            surviving_job,
        )
        await setup_conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            deleted_job,
        )
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
        )
        # Remove both live events so absorb must re-insert from the crash copy
        # while the validated live job_events -> jobs foreign key is enforced.
        await setup_conn.execute(f'DELETE FROM "{schema}".job_events')

        disable_pid = int(await disable_conn.fetchval("SELECT pg_backend_pid()"))
        killer_pid = int(await killer.fetchval("SELECT pg_backend_pid()"))

        killer_tx = killer.transaction()
        await killer_tx.start()
        await killer.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', deleted_job)

        disable_task = asyncio.create_task(
            disable_hypertables(
                disable_conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            # Wait deterministically until absorb's INSERT has passed EXISTS and
            # parked in PostgreSQL's FK KEY SHARE check behind killer's DELETE.
            await _wait_until_blocked_by(
                setup_conn,
                waiter_pid=disable_pid,
                blocker_pid=killer_pid,
                timeout_s=30,
            )
            await killer_tx.commit()
            killer_tx = None
            await asyncio.wait_for(disable_task, 60)
            disable_task = None
        finally:
            if killer_tx is not None:
                with contextlib.suppress(Exception):
                    await killer_tx.rollback()
            if disable_task is not None and not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1', deleted_job
            )
            == 0
        ), "the cascade artifact must not be resurrected"
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1', surviving_job
            )
            == 1
        ), "the surviving job's event must still be rescued on the retry"
        assert not await _relation_exists(setup_conn, schema, "job_events__restore")
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await killer.close()


# ── Parent-first lock ordering and real PostgreSQL deadlock recovery ──────


async def test_disable_lock_order_waits_on_parent_jobs_before_job_events(
    timescale_dsn: str,
) -> None:
    """Canonical parent-first lock order under a live jobs writer/delete."""
    schema = "tslockorder_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    contender = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        contender_job = new_uuid()
        await _seed_parent_job(setup_conn, schema, contender_job)
        await setup_conn.execute(
            f"""INSERT INTO "{schema}".job_attempts (job_id, attempt, started_at,
                finished_at, outcome, metadata)
            VALUES ($1, 1, now(), now() + interval '1 minute', 'succeeded', '{{}}'::jsonb)""",
            contender_job,
        )
        await setup_conn.executemany(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            [(contender_job,), (contender_job,)],
        )
        event_chunks = await _chunk_relations(setup_conn, schema, "job_events")
        assert event_chunks, "the fixture must have a real job_events chunk"
        chunk_oids = {
            await setup_conn.fetchval(
                "SELECT to_regclass($1)::oid", f'"{chunk_schema}"."{chunk_name}"'
            )
            for chunk_schema, chunk_name in event_chunks
        }
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")

        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                async with contender.transaction():
                    await contender.execute(
                        f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE', contender_job
                    )
                    await contender.execute(
                        f'DELETE FROM "{schema}".jobs WHERE id = $1', contender_job
                    )
                    await wait_for_lock_waiter(
                        setup_conn,
                        query_fragment="LOCK TABLE",
                        schema=schema,
                        timeout_s=30,
                    )
                    locks = await setup_conn.fetch(
                        """
                        SELECT l.relation, l.mode, l.granted, c.relname, n.nspname
                        FROM pg_locks l
                        LEFT JOIN pg_class c ON c.oid = l.relation
                        LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE l.pid = $1 AND l.relation IS NOT NULL
                        """,
                        pid_disable,
                    )
                    assert any(
                        row["nspname"] == schema
                        and row["relname"] == "jobs"
                        and row["mode"] == "AccessExclusiveLock"
                        and not row["granted"]
                        for row in locks
                    ), f"the disable must wait for AccessExclusiveLock on jobs: {locks}"
                    held_on_events = [
                        row
                        for row in locks
                        if row["granted"]
                        and row["mode"] == "AccessExclusiveLock"
                        and (
                            (row["nspname"] == schema and row["relname"] == "job_events")
                            or row["relation"] in chunk_oids
                        )
                    ]
                    assert held_on_events == [], (
                        "while waiting on jobs the disable must hold no AccessExclusiveLock "
                        f"on job_events or its chunks: {held_on_events}"
                    )
                report = await asyncio.wait_for(disable_task, 60)
            finally:
                if not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task

        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ], "the ordered flow must complete with zero deadlock retries"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs') == 10
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1',
                contender_job,
            )
            == 0
        )
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
                contender_job,
            )
            == 0
        )
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            == seeded["job_events"]
        )
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive')
            == seeded["jobs_archive"]
        )
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_attempts_archive')
            == seeded["job_attempts_archive"]
        )
        await _assert_matches_fresh_vanilla(setup_conn, schema)
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await contender.close()


async def test_disable_lock_order_waits_on_archive_chunk_before_indexes(
    timescale_dsn: str,
) -> None:
    """Archive chunk heap-before-index lock order under a concurrent
    ``SHARE UPDATE EXCLUSIVE`` (ANALYZE-shaped) holder."""
    schema = "tschunkorder_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    holder = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        chunks = await _chunk_relations(setup_conn, schema, "jobs_archive")
        assert chunks, "the fixture must have a real archive chunk"
        chunk_schema, chunk_name = chunks[0]
        chunk_oid = await setup_conn.fetchval(
            "SELECT to_regclass($1)::oid", f'"{chunk_schema}"."{chunk_name}"'
        )
        index_oids = {
            int(row["indexrelid"])
            for row in await setup_conn.fetch(
                "SELECT indexrelid FROM pg_index WHERE indrelid = $1", chunk_oid
            )
        }
        assert index_oids, "the archive chunk must carry its migrated indexes"
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")

        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                async with holder.transaction():
                    await holder.execute(
                        f'LOCK TABLE "{chunk_schema}"."{chunk_name}" IN SHARE UPDATE EXCLUSIVE MODE'
                    )
                    await wait_for_lock_waiter(
                        setup_conn,
                        query_fragment=["LOCK TABLE", f'"{schema}"."jobs_archive"'],
                        schema=schema,
                        timeout_s=30,
                    )
                    locks = await setup_conn.fetch(
                        """
                        SELECT l.relation, l.mode, l.granted
                        FROM pg_locks l
                        WHERE l.pid = $1 AND l.relation IS NOT NULL
                        """,
                        pid_disable,
                    )
                    assert any(
                        row["relation"] == chunk_oid
                        and row["mode"] == "AccessExclusiveLock"
                        and not row["granted"]
                        for row in locks
                    ), f"the disable must wait on the archive chunk heap: {locks}"
                    touched_indexes = [row for row in locks if row["relation"] in index_oids]
                    assert touched_indexes == [], (
                        "the chunk heap must be the first contention point, before any chunk "
                        f"index lock: {touched_indexes}"
                    )
                report = await asyncio.wait_for(disable_task, 60)
            finally:
                if not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task

        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        for table, count in seeded.items():
            assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await holder.close()


async def test_disable_recovers_from_real_postgresql_deadlock(
    timescale_dsn: str,
) -> None:
    """A real PostgreSQL ``40P01`` on the swap transaction is retried cleanly."""
    schema = "tsdeadlock_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    holder = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        chunks = await _chunk_relations(setup_conn, schema, "job_events")
        assert chunks, "the fixture must have a real job_events chunk"
        chunk_schema, chunk_name = chunks[0]
        await disable_conn.execute("SET deadlock_timeout = '50ms'")
        await holder.execute("SET deadlock_timeout = '5s'")
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")

        holder_tx = holder.transaction()
        await holder_tx.start()
        holder_rolled_back = False
        holder_request: asyncio.Task[str] | None = None
        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                await holder.execute(
                    f'LOCK TABLE "{chunk_schema}"."{chunk_name}" IN SHARE UPDATE EXCLUSIVE MODE'
                )
                await wait_for_lock_waiter(
                    setup_conn,
                    query_fragment="LOCK TABLE",
                    schema=schema,
                    timeout_s=30,
                )
                held = await setup_conn.fetch(
                    """
                    SELECT l.mode, l.granted, c.relname, n.nspname
                    FROM pg_locks l
                    JOIN pg_class c ON c.oid = l.relation
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE l.pid = $1
                    """,
                    pid_disable,
                )
                assert any(
                    row["nspname"] == schema
                    and row["relname"] == "jobs"
                    and row["mode"] == "AccessExclusiveLock"
                    and row["granted"]
                    for row in held
                ), f"the disable must hold jobs before waiting on the chunk: {held}"
                assert any(
                    row["nspname"] == chunk_schema
                    and row["relname"] == chunk_name
                    and row["mode"] == "AccessExclusiveLock"
                    and not row["granted"]
                    for row in held
                ), f"the disable must wait on the real job_events chunk: {held}"
                holder_request = asyncio.create_task(
                    holder.execute(f'LOCK TABLE "{schema}"."jobs" IN ACCESS SHARE MODE')
                )
                await asyncio.wait_for(holder_request, 30)
                await holder_tx.rollback()
                holder_rolled_back = True
                report = await asyncio.wait_for(disable_task, 60)
            finally:
                if holder_request is not None and not holder_request.done():
                    holder_request.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await holder_request
                if not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task
                if not holder_rolled_back:
                    with contextlib.suppress(Exception):
                        await holder_tx.rollback()

        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1, f"one deadlock victim should produce one retry: {retries}"
        retry = retries[0]
        assert retry.get("log_level") == "warning"
        assert retry["operation"] == "swap_table_metadata"
        assert retry["schema"] == schema
        assert retry["table"] == "job_events"
        assert retry["attempt"] == 1
        assert retry["max_attempts"] == 3
        assert isinstance(retry["backoff_seconds"], float)
        assert retry.get("detail"), "the real server deadlock detail must be carried"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        for table, count in seeded.items():
            assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await holder.close()


# ── Event sequence anchoring and crash recovery ───────────────────────────


async def test_disable_blocks_job_events_insert_until_anchored_swap_commits(
    timescale_dsn: str,
) -> None:
    """The sequence-anchor publication race is closed by the atomic swap."""
    schema = "tsanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        historical_ids = [
            int(row["id"])
            for row in await setup_conn.fetch(f'SELECT id FROM "{schema}".job_events ORDER BY id')
        ]
        assert historical_ids and max(historical_ids) >= 1
        max_before = max(historical_ids)
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        staging = f"{schema}__vanilla"
        proxy, hold = _hold_conn(
            disable_conn,
            predicate=lambda sql: (
                sql.startswith("ALTER TABLE")
                and "SET SCHEMA" in sql
                and f'"{staging}"."job_events"' in sql
            ),
            when="after",
            methods=("execute",),
        )
        disable_task = asyncio.create_task(
            disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        writer_task: asyncio.Task[Any] | None = None
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )
            await wait_for_lock_waiter(
                setup_conn,
                query_fragment="INSERT INTO",
                schema=schema,
                timeout_s=30,
            )
            assert not writer_task.done(), (
                "the concurrent insert must block until the anchored swap commits"
            )
            hold.release.set()
            report = await asyncio.wait_for(disable_task, 60)
            new_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            hold.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert new_id > max_before, (
            f"the concurrent insert must get an id past the trash maximum {max_before}, got {new_id}"
        )
        assert new_id != 1, "the moved-in staging sequence must never publish id = 1"
        rows = await setup_conn.fetch(f'SELECT id FROM "{schema}".job_events ORDER BY id')
        ids = [int(row["id"]) for row in rows]
        assert len(ids) == len(set(ids)) == seeded["job_events"] + 1
        assert set(historical_ids) < set(ids)
        assert new_id in ids
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(setup_conn, schema) == set()
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_disable_sequence_anchor_covers_events_only_in_restore_heap(
    timescale_dsn: str,
) -> None:
    """The swap sequence anchor must cover heap-only rows as well as trash."""
    schema = "tsheapanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    copy_proxy, copy_hold = _hold_conn(
        disable_conn,
        predicate=lambda sql: _is_lock_statement(sql, schema, "job_events"),
        when="before",
        methods=("execute",),
        once=False,
    )
    return_proxy, return_hold = _hold_conn(
        copy_proxy,
        predicate=lambda sql: _is_row_return(sql, schema, "job_events"),
        when="before",
        methods=("execute",),
    )
    disable_task: asyncio.Task[HypertableReport] | None = None
    writer_task: asyncio.Task[Any] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        disable_task = asyncio.create_task(
            disable_hypertables(
                return_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(copy_hold.reached.wait(), 60)
            await setup_conn.execute(
                f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id
            )
            copy_hold.release.set()
            await asyncio.wait_for(return_hold.reached.wait(), 60)
            trash_max = int(
                await setup_conn.fetchval(
                    f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
                )
            )
            assert trash_max < heap_only_id
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            writer_id = int(await asyncio.wait_for(writer_task, 30))
            assert writer_id > trash_max
            return_hold.release.set()
            await asyncio.wait_for(disable_task, 60)
        finally:
            copy_hold.release.set()
            return_hold.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert writer_id != heap_only_id, (
            "the concurrent insert must not reuse the heap-only historical event's id"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        copy_hold.release.set()
        return_hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


@pytest.mark.parametrize("remaining_events", [1, 0], ids=["rows-remain", "empty-after-retention"])
async def test_disable_sequence_covers_ids_deleted_before_the_copy(
    timescale_dsn: str, remaining_events: int
) -> None:
    """Retention before a disable must not let the restored sequence go backward."""
    schema = "tsallocatedanchor_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=5)
        highest_allocated_id = int(
            await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
        )
        await conn.execute(f'DELETE FROM "{schema}".job_events WHERE id > $1', remaining_events)
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        new_id = int(
            await conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )

        assert new_id > highest_allocated_id, (
            "the restored sequence must cover IDs allocated before retention deleted their rows"
        )
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == (
            remaining_events + 1
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.parametrize(
    ("source_is_plain", "in_caller_transaction"),
    [(False, False), (True, False), (True, True)],
    ids=["hypertable", "plain", "plain-caller-transaction"],
)
async def test_disable_sequence_covers_a_legacy_uncalled_position_on_an_empty_source(
    timescale_dsn: str,
    source_is_plain: bool,
    in_caller_transaction: bool,
) -> None:
    """An empty source's uncalled legacy anchor above 1 is not a fresh sequence."""
    schema = "tslegacyuncalled_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=0)
        if source_is_plain:
            await disable_hypertables(
                conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        legacy_anchor = 17
        await conn.execute(
            "SELECT setval($1::regclass, $2, false)",
            f'"{schema}".job_events_id_seq',
            legacy_anchor,
        )
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        async def disable_and_insert() -> int:
            await disable_hypertables(
                conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
            return int(
                await conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )

        if in_caller_transaction:
            async with conn.transaction():
                new_id = await disable_and_insert()
        else:
            new_id = await disable_and_insert()

        assert new_id > legacy_anchor, (
            "an uncalled legacy position above one must remain a forward-only ceiling"
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_recovery_sequence_covers_a_legacy_uncalled_position_on_a_trash_copy(
    timescale_dsn: str,
) -> None:
    """Crash convergence must advance past an uncalled legacy trash anchor."""
    schema = "tslegacytrash_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=0)
        await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        await conn.execute(
            f'CREATE TABLE "{schema}".job_events__hypertable_trash '
            f'AS SELECT * FROM "{schema}".job_events WHERE false'
        )
        await conn.execute(f'CREATE SEQUENCE "{schema}".job_events_id_seq__hypertable_trash')
        await conn.execute(
            f'ALTER SEQUENCE "{schema}".job_events_id_seq__hypertable_trash '
            f'OWNED BY "{schema}".job_events__hypertable_trash.id'
        )
        legacy_anchor = 17
        await conn.execute(
            "SELECT setval($1::regclass, $2, false)",
            f'"{schema}".job_events_id_seq__hypertable_trash',
            legacy_anchor,
        )
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        new_id = int(
            await conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )

        assert new_id > legacy_anchor, (
            "an uncalled legacy trash position above one must remain a forward-only ceiling"
        )
        assert not await _relation_exists(conn, schema, "job_events_id_seq__hypertable_trash"), (
            "convergence must drop the retired sequence with its trash"
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_recovers_renamed_back_trash_with_freed_event_sequence(
    timescale_dsn: str,
) -> None:
    """Legacy rename-back recovery must discover the owned sequence after name freeing."""
    schema = "tsrenamebackseq_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema, n_events=5)
        highest_allocated_id = int(
            await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
        )
        await conn.execute(f'DELETE FROM "{schema}".job_events WHERE id = $1', highest_allocated_id)
        expected_rows = [
            (int(row["id"]), row["job_id"], row["kind"], row["detail"])
            for row in await conn.fetch(
                f'SELECT id, job_id, kind, detail FROM "{schema}".job_events ORDER BY id ASC'
            )
        ]
        assert len(expected_rows) == 4
        assert expected_rows[-1][0] < highest_allocated_id
        parent_id = await conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        await conn.execute(
            f'ALTER TABLE "{schema}".job_events RENAME TO job_events__hypertable_trash'
        )
        await timescale_mod._free_vanilla_names(  # pyright: ignore[reportPrivateUsage]  # Why: reproduces the exact legacy crash state after name freeing.
            conn, schema, "job_events__hypertable_trash"
        )
        assert not await _relation_exists(conn, schema, "job_events_id_seq")
        assert await _relation_exists(conn, schema, "job_events_id_seq__hypertable_trash")

        report = await disable_hypertables(
            conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        assert "job_events" in report.converted
        assert "job_events" not in await _hypertable_names(conn, schema)

        restored_rows = [
            (int(row["id"]), row["job_id"], row["kind"], row["detail"])
            for row in await conn.fetch(
                f'SELECT id, job_id, kind, detail FROM "{schema}".job_events ORDER BY id ASC'
            )
        ]
        assert restored_rows == expected_rows

        new_id = int(
            await conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )
        assert new_id > highest_allocated_id, (
            "post-disable inserts must continue past allocations recorded on the "
            "freed trash sequence"
        )

        leftover_debris = await conn.fetch(
            """
            SELECT c.relname, c.relkind
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
              AND (c.relname LIKE '%__hypertable_trash%' OR c.relname LIKE '%__restore%')
            """,
            schema,
        )
        assert leftover_debris == []
        assert await _relation_exists(conn, schema, "job_events_id_seq")
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_crash_convergence_anchors_sequence_before_absorbing_heap(
    timescale_dsn: str,
) -> None:
    """Legacy crash debris must not publish a heap-only id during recovery."""
    schema = "tscrashedanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    first_task: asyncio.Task[HypertableReport] | None = None
    second_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        copy_proxy, copy_hold = _hold_conn(
            disable_conn,
            predicate=lambda sql: _is_lock_statement(sql, schema, "job_events"),
            when="before",
            methods=("execute",),
            once=False,
        )
        crash = _CrashAtSwapStageConn(
            copy_proxy,  # pyright: ignore[reportArgumentType]  # Why: composed test proxies.
            stage="after-insert",
            victim_table="job_events",
        )
        first_task = asyncio.create_task(
            disable_hypertables(
                crash,  # pyright: ignore[reportArgumentType]  # Why: composed test proxies.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(copy_hold.reached.wait(), 60)
            await setup_conn.execute(
                f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id
            )
            copy_hold.release.set()
            with pytest.raises(RuntimeError, match="injected crash"):
                await asyncio.wait_for(first_task, 60)
        finally:
            copy_hold.release.set()
            if not first_task.done():
                first_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await first_task

        trash_max = int(
            await setup_conn.fetchval(
                f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
            )
        )
        assert trash_max < heap_only_id
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq',
            trash_max,
        )
        absorb_proxy, absorb_hold = _hold_conn(
            disable_conn,
            predicate=lambda sql: _is_lock_statement(sql, schema, "job_events__restore"),
            when="before",
            methods=("execute",),
        )
        second_task = asyncio.create_task(
            disable_hypertables(
                absorb_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(absorb_hold.reached.wait(), 60)
            writer_id = int(
                await writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            absorb_hold.release.set()
            await asyncio.wait_for(second_task, 60)
        finally:
            absorb_hold.release.set()
            if not second_task.done():
                second_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await second_task

        assert writer_id != heap_only_id, (
            "recovery must anchor past the heap before a writer can reuse its historical id"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        for task in (first_task, second_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_recovery_anchor_is_atomic_across_scan_and_setval(
    timescale_dsn: str,
) -> None:
    """A writer landing between the recovery anchor's ceiling read and setval
    must block on ACCESS EXCLUSIVE and never draw a heap-only id."""
    schema = "tsanchoratomic_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    first_task: asyncio.Task[HypertableReport] | None = None
    second_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        copy_proxy, copy_hold = _hold_conn(
            disable_conn,
            predicate=lambda sql: _is_lock_statement(sql, schema, "job_events"),
            when="before",
            methods=("execute",),
            once=False,
        )
        crash = _CrashAtSwapStageConn(
            copy_proxy,  # pyright: ignore[reportArgumentType]  # Why: composed test proxies.
            stage="after-insert",
            victim_table="job_events",
        )
        first_task = asyncio.create_task(
            disable_hypertables(
                crash,  # pyright: ignore[reportArgumentType]  # Why: composed test proxies.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(copy_hold.reached.wait(), 60)
            await setup_conn.execute(
                f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id
            )
            copy_hold.release.set()
            with pytest.raises(RuntimeError, match="injected crash"):
                await asyncio.wait_for(first_task, 60)
        finally:
            copy_hold.release.set()
            if not first_task.done():
                first_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await first_task

        trash_max = int(
            await setup_conn.fetchval(
                f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
            )
        )
        assert trash_max < heap_only_id
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq',
            trash_max,
        )

        retired_sequence = f'"{schema}"."job_events_id_seq__hypertable_trash"'
        race_proxy, race = _hold_conn(
            disable_conn,
            predicate=lambda sql: (
                retired_sequence in sql
                or ("max(id)" in sql and f'"{schema}"."job_events__hypertable_trash"' in sql)
            ),
            when="before",
            record=True,
        )
        second_task = asyncio.create_task(
            disable_hypertables(
                race_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        writer_task: asyncio.Task[int] | None = None
        try:
            await asyncio.wait_for(race.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            deadline = asyncio.get_running_loop().time() + 30
            while not writer_task.done():
                if await _event_lock_held_by_another_session(setup_conn, schema):
                    break
                assert asyncio.get_running_loop().time() < deadline, (
                    "neither the writer's commit nor the anchor's lock appeared"
                )
                await asyncio.sleep(0.01)
            race.release.set()
            await asyncio.wait_for(second_task, 60)
            assert writer_task is not None
            writer_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            race.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not second_task.done():
                second_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await second_task

        assert writer_id != heap_only_id, (
            "the anchored sequence must hand the writer a fresh id, not the heap-only one"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"

        setval_positions = [i for i, s in enumerate(race.statements) if "SELECT setval(" in s]
        census_positions = [
            i for i, s in enumerate(race.statements) if "jobs_archive" in s and "NOT EXISTS" in s
        ]
        assert setval_positions, "expected recovery anchor to issue setval"
        assert census_positions, "expected archive orphan census statement to run"
        assert setval_positions[0] < census_positions[0], (
            "the recovery anchor must precede the archive census"
        )
        assert any(retired_sequence in s for s in race.statements), (
            "the recovery anchor must read the trash's retired sequence metadata"
        )
        assert not any(
            "max(id)" in s and f'"{schema}"."job_events__hypertable_trash"' in s
            for s in race.statements
        ), "the recovery anchor must never scan the trash under its lock"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        for task in (first_task, second_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_caller_transaction_recovery_anchor_covers_concurrent_insert(
    timescale_dsn: str,
) -> None:
    """Caller-owned recovery must not reopen the read-to-setval ID race."""
    schema = "tscallanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[None] | None = None
    writer_task: asyncio.Task[int] | None = None
    race: _HoldHandle | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        await disable_hypertables(
            setup_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        heap_only_id = int(await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            heap_only_id,
        )
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
        )
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__hypertable_trash '
            f'AS SELECT * FROM "{schema}".job_events WHERE id <> $1',
            heap_only_id,
        )
        await setup_conn.execute(f'DELETE FROM "{schema}".job_events WHERE id = $1', heap_only_id)
        trash_max = int(
            await setup_conn.fetchval(
                f'SELECT max(id) FROM "{schema}".job_events__hypertable_trash'
            )
        )
        assert trash_max < heap_only_id
        await setup_conn.execute(f'CREATE SEQUENCE "{schema}".job_events_id_seq__hypertable_trash')
        await setup_conn.execute(
            f'ALTER SEQUENCE "{schema}".job_events_id_seq__hypertable_trash '
            f'OWNED BY "{schema}".job_events__hypertable_trash.id'
        )
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq__hypertable_trash',
            trash_max,
        )
        await setup_conn.execute(
            "SELECT setval($1::regclass, $2, true)",
            f'"{schema}".job_events_id_seq',
            trash_max,
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None

        race_proxy, race = _hold_conn(
            disable_conn,
            predicate=lambda sql: "SELECT setval(" in sql,
            when="before",
        )

        async def _disable_in_caller_transaction() -> None:
            async with disable_conn.transaction(isolation="read_committed"):
                await disable_hypertables(
                    race_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )

        disable_task = asyncio.create_task(_disable_in_caller_transaction())
        try:
            await asyncio.wait_for(race.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'concurrent-writer')) RETURNING id",
                    parent_id,
                )
            )
            deadline = asyncio.get_running_loop().time() + 30
            while not writer_task.done():
                if await _event_lock_held_by_another_session(setup_conn, schema):
                    break
                assert asyncio.get_running_loop().time() < deadline, (
                    "neither the writer's commit nor the anchor's lock appeared"
                )
                await asyncio.sleep(0.01)
            race.release.set()
            await asyncio.wait_for(disable_task, 60)
            writer_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            race.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert writer_id != heap_only_id, (
            "caller-owned recovery must not hand the writer a heap-only historical id"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[heap_only_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        if race is not None:
            race.release.set()
        for task in (disable_task, writer_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_legacy_staging_move_anchors_before_the_table_becomes_public(
    timescale_dsn: str,
) -> None:
    """Legacy staging-move recovery must publish the table and its anchor atomically."""
    schema = "tsanchorlegacy_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        historical_id = int(await setup_conn.fetchval(f'SELECT min(id) FROM "{schema}".job_events'))
        await setup_conn.execute(
            f'UPDATE "{schema}".job_events '
            "SET detail = jsonb_build_object('origin', 'restore-heap') WHERE id = $1",
            historical_id,
        )
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
        )
        await setup_conn.execute(f'DROP TABLE "{schema}".job_events')
        await apply_pending(setup_conn, schema=f"{schema}__vanilla")
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        max_id_before = int(
            await setup_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events__restore')
        )
        assert historical_id < max_id_before

        race_proxy, race = _hold_conn(
            disable_conn,
            predicate=lambda sql: "max(id)" in sql and f'"{schema}"."job_events__restore"' in sql,
            when="before",
        )
        disable_task = asyncio.create_task(
            disable_hypertables(
                race_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        writer_task: asyncio.Task[int] | None = None
        try:
            await asyncio.wait_for(race.reached.wait(), 60)
            writer_task = asyncio.create_task(
                _insert_event_once_visible(writer_conn, schema, parent_id)
            )
            if not await setup_conn.fetchval(
                "SELECT to_regclass($1) IS NULL", f'"{schema}".job_events'
            ):
                await asyncio.wait_for(writer_task, 30)
            race.release.set()
            await asyncio.wait_for(disable_task, 60)
            assert writer_task is not None
            writer_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            race.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert writer_id > max_id_before
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}".job_events')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == seeded["job_events"] + 1
        assert json.loads(by_id[historical_id])["origin"] == "restore-heap"
        assert json.loads(by_id[writer_id])["origin"] == "concurrent-writer"
        assert await _hypertable_names(setup_conn, schema) == set()
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_empty_crash_copy_does_not_reset_event_sequence(
    timescale_dsn: str,
) -> None:
    """An empty restore heap contributes no ceiling and no empty-table flag."""
    schema = "tsemptyanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    proxy, hold = _hold_conn(
        disable_conn,
        predicate=lambda sql: _is_lock_statement(sql, schema, "job_events__restore"),
        when="before",
        methods=("execute",),
    )
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        await _migrate(setup_conn, schema)
        seeded = await _seed_history(setup_conn, schema, n_events=5, n_archive=2, n_attempts=2)
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__restore '
            f'AS SELECT * FROM "{schema}".job_events WHERE false'
        )
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        disable_task = asyncio.create_task(
            disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            new_id = int(
                await writer_conn.fetchval(
                    f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                    "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                    parent_id,
                )
            )
            hold.release.set()
            await asyncio.wait_for(disable_task, 60)
        finally:
            hold.release.set()
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert new_id > seeded["job_events"]
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_final_anchor_on_an_empty_restored_table_is_atomic_across_read_and_setval(
    timescale_dsn: str,
) -> None:
    """Two writers around the behavior restore's final anchor both land on distinct ids."""
    schema = "tsfinalanchor_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    writer_task: asyncio.Task[int] | None = None
    proxy, hold = _hold_conn(
        disable_conn,
        arm_predicate=lambda method, sql: (
            method == "execute" and _is_row_return(sql, schema, "job_events")
        ),
        predicate=lambda sql: (
            "last_value" in sql and "is_called" in sql and "job_events_id_seq" in sql
        ),
        when="after",
        methods=("fetchrow",),
    )
    try:
        await _enable_for_disable_test(setup_conn, timescale_dsn, schema, n_events=0)
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        disable_task = asyncio.create_task(
            disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        try:
            await asyncio.wait_for(hold.reached.wait(), 60)
            writer_task = asyncio.create_task(
                writer_conn.fetchval(
                    f'INSERT INTO "{schema}"."job_events" (job_id, occurred_at, kind, detail) '
                    "VALUES ($1, clock_timestamp(), 'state_change', "
                    "jsonb_build_object('origin', 'first-writer')) RETURNING id",
                    parent_id,
                )
            )
            deadline = asyncio.get_running_loop().time() + 30
            while not writer_task.done():
                if await _event_writer_waiting_on_lock(setup_conn, schema):
                    break
                assert asyncio.get_running_loop().time() < deadline, (
                    "neither the writer's commit nor the anchor's lock appeared"
                )
                await asyncio.sleep(0.01)
            hold.release.set()
            await asyncio.wait_for(disable_task, 60)
            first_id = int(await asyncio.wait_for(writer_task, 60))
        finally:
            hold.release.set()
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        second_id = int(
            await setup_conn.fetchval(
                f'INSERT INTO "{schema}"."job_events" (job_id, occurred_at, kind, detail) '
                "VALUES ($1, clock_timestamp(), 'state_change', "
                "jsonb_build_object('origin', 'second-writer')) RETURNING id",
                parent_id,
            )
        )
        assert second_id != first_id, (
            "the empty-table anchor must not reissue the id the first writer committed "
            "between the read and the setval"
        )
        rows = await setup_conn.fetch(f'SELECT id, detail FROM "{schema}"."job_events"')
        by_id = {int(row["id"]): row["detail"] for row in rows}
        assert len(rows) == 2
        assert json.loads(by_id[first_id])["origin"] == "first-writer"
        assert json.loads(by_id[second_id])["origin"] == "second-writer"
        validated = await setup_conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert validated is True
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        hold.release.set()
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


async def test_recovery_refuses_a_trash_copy_without_its_id_sequence(
    timescale_dsn: str,
) -> None:
    """A crash-copy trash that owns no id sequence is refused, never scanned."""
    schema = "tsnoseqtrash_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        await disable_hypertables(
            setup_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_events__hypertable_trash '
            f'AS SELECT * FROM "{schema}".job_events WHERE false'
        )
        live_events = await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
        assert live_events is not None

        disable_task = asyncio.create_task(
            disable_hypertables(
                disable_conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await asyncio.wait_for(disable_task, 60)
        disable_task = None

        message = str(refusal.value)
        assert "owns no id sequence to read its ceiling from" in message
        assert f'"{schema}"."job_events__hypertable_trash"' in message
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == live_events
        )
        assert await _relation_exists(setup_conn, schema, "job_events__hypertable_trash")
        assert not await _relation_exists(setup_conn, schema, "job_events__restore")
        assert not await _relation_exists(setup_conn, schema, "jobs_archive__hypertable_trash")
        assert not await _relation_exists(
            setup_conn, schema, "job_attempts_archive__hypertable_trash"
        )
        await _assert_no_staging_schema(setup_conn, schema)
    finally:
        if disable_task is not None and not disable_task.done():
            disable_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await disable_task
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


# ── Deterministic deadlock retry and caller-transaction semantics ─────────


async def test_disable_swap_rolls_back_partial_metadata_before_retry(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deadlock after the schema move rolls back every earlier metadata change before retry."""
    schema = "tspartialswap_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: (
                "ALTER COLUMN status TYPE" in sql and f'"{schema}".jobs_archive' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected post-move deadlock"),
        )

        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        assert fault.matched == 2
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        assert retries[0]["operation"] == "swap_table_metadata"
        assert retries[0]["table"] == "jobs_archive"
        assert retries[0]["detail"] == "injected post-move deadlock"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_matches_fresh_vanilla(conn, schema)
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_swap_recovers_from_transient_deadlock(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two injected deadlocks on the swap metadata transaction succeed on attempt 3."""
    schema = "tsretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: _is_swap_rename(sql, schema, "job_events"),
            failures=2,
            exception_factory=lambda: _deadlock_error(detail="injected swap deadlock"),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert fault.matched == 3
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 2
        assert [event["attempt"] for event in retries] == [1, 2]
        for event in retries:
            assert event.get("log_level") == "warning"
            assert event["operation"] == "swap_table_metadata"
            assert event["schema"] == schema
            assert event["table"] == "job_events"
            assert event["max_attempts"] == 3
            assert event["backoff_seconds"] == 0.0
            assert event["detail"] == "injected swap deadlock"
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_swap_deadlock_exhaustion_leaves_live_source_and_converges(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three injected deadlocks exhaust the bounded retry and a clean re-run converges."""
    schema = "tsexhaust_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: _is_swap_rename(sql, schema, "jobs_archive"),
            failures=3,
            exception_factory=lambda: _deadlock_error(detail="injected exhaustion deadlock"),
        )
        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(asyncpg.DeadlockDetectedError) as exc_info,
        ):
            await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert fault.matched == 3
        assert exc_info.value is fault.raised[-1]
        assert exc_info.value.detail == "injected exhaustion deadlock"
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert [event["attempt"] for event in retries] == [1, 2]
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        for trash in (
            "jobs_archive__hypertable_trash",
            "job_attempts_archive__hypertable_trash",
            "job_events__hypertable_trash",
        ):
            assert not await _relation_exists(conn, schema, trash)
        assert await _relation_exists(conn, schema, "jobs_archive__restore")
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count

        report = await disable_hypertables(
            conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
        )
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_swap_deadlock_recovers_inside_caller_transaction(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deadlock inside a caller-owned transaction rolls back only the swap
    savepoint, retries cleanly, preserves caller markers, and commits all three
    plain tables with 100% of seeded rows and zero debris."""
    schema = "tssavepoint_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        await conn.execute(f'CREATE TABLE "{schema}".txn_markers (seq integer PRIMARY KEY)')
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: "SELECT setval(" in sql,
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected savepoint deadlock"),
        )
        with structlog.testing.capture_logs() as captured:
            async with conn.transaction():
                await conn.execute(f'INSERT INTO "{schema}".txn_markers VALUES (1)')
                report = await disable_hypertables(
                    proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
                await conn.execute(f'INSERT INTO "{schema}".txn_markers VALUES (2)')
        assert len(fault.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        assert retries[0]["attempt"] == 1
        assert retries[0]["detail"] == "injected savepoint deadlock"
        markers = [
            row["seq"]
            for row in await conn.fetch(f'SELECT seq FROM "{schema}".txn_markers ORDER BY seq')
        ]
        assert markers == [1, 2]
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        await _assert_matches_fresh_vanilla(conn, schema)
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_rolls_back_with_caller_transaction(
    timescale_dsn: str,
) -> None:
    """Rolling back the caller restores every hypertable, row, shape, and policy."""
    schema = "tscallerrollback_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        tables = ("jobs_archive", "job_attempts_archive", "job_events")
        original_shapes = {table: await _shape_of(conn, schema, table) for table in tables}
        original_policies = await _registered_policies(conn, schema)
        assert original_policies

        transaction = conn.transaction()
        await transaction.start()
        try:
            await disable_hypertables(
                conn, schema=schema, settings=_vanilla_settings(timescale_dsn, schema)
            )
        finally:
            await transaction.rollback()

        assert await _hypertable_names(conn, schema) == set(tables)
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
            assert await _shape_of(conn, schema, table) == original_shapes[table]
        assert await _registered_policies(conn, schema) == original_policies
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_crash_convergence_reports_a_parent_deleted_between_archive_tables(
    timescale_dsn: str,
) -> None:
    """A late archive cascade during crash convergence must produce the typed refusal.

    When plain archive tables carry a validated FK and a crash-recovery copy
    ``job_attempts_archive__restore`` survives, deleting a parent right before
    absorbing the copy cascades live attempts but cannot cascade the copy.
    Absorbing must turn the resulting FK violation into the copy-aware refusal."""
    schema = "tsconvarchivecascade_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        await disable_hypertables(
            setup_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        await setup_conn.execute(
            f'CREATE TABLE "{schema}".job_attempts_archive__restore '
            f'AS SELECT * FROM "{schema}".job_attempts_archive'
        )
        parent_id = await setup_conn.fetchval(
            f'SELECT id FROM "{schema}".jobs_archive ORDER BY id LIMIT 1'
        )
        assert parent_id is not None

        fired = False

        async def delete_parent_before_absorb(method: str, statement: str) -> None:
            nonlocal fired
            if (
                not fired
                and method == "execute"
                and _is_lock_statement(statement, schema, "job_attempts_archive__restore")
            ):
                fired = True
                await setup_conn.execute(
                    f'DELETE FROM "{schema}".jobs_archive WHERE id = $1', parent_id
                )

        proxy = _HookConn(disable_conn, before=delete_parent_before_absorb)

        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        assert fired, "the parent delete must land right before absorbing the attempt copy"
        message = str(refusal.value)
        assert "job_attempts_archive__restore" in message
        assert f'DELETE FROM "{schema}"."job_attempts_archive__restore"' in message
        assert await _relation_exists(setup_conn, schema, "job_attempts_archive__restore")

        await setup_conn.execute(
            f'DELETE FROM "{schema}".job_attempts_archive__restore t '
            f'WHERE NOT EXISTS (SELECT 1 FROM "{schema}".jobs_archive p WHERE p.id = t.job_id)'
        )
        await disable_hypertables(
            disable_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )

        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == (
            seeded["jobs_archive"] - 1
        )
        assert await setup_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_attempts_archive'
        ) == (seeded["job_attempts_archive"] - 1)
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            == seeded["job_events"]
        )
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_autocommit_disable_anchor_sees_writer_commit_under_stable_session(
    timescale_dsn: str,
) -> None:
    """A top-level swap transaction reads ``max(id)`` with a fresh READ COMMITTED
    snapshot even when the session default isolation is REPEATABLE READ.

    The concurrent writer inserts an event with an explicit ``id`` strictly
    above the source sequence's ``last_value`` while the swap transaction is
    already open and parked before ``LOCK TABLE``. Only a fresh READ COMMITTED
    ``max(id)`` read inside the swap transaction can observe ``explicit_id``
    and anchor the moved-in sequence before commit; a REPEATABLE READ snapshot
    misses it and anchors only to the lower sequence ceiling."""
    schema = "tsstableautocommit_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    writer_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        parent_id = await setup_conn.fetchval(f'SELECT id FROM "{schema}".jobs LIMIT 1')
        assert parent_id is not None
        seq_val = int(
            await setup_conn.fetchval(f'SELECT last_value FROM "{schema}".job_events_id_seq')
        )
        explicit_id = seq_val + 1000

        await disable_conn.execute(
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"
        )
        lock_proxy, lock_hold = _hold_conn(
            disable_conn,
            predicate=lambda sql: _is_lock_statement(sql, schema, "job_events"),
            when="before",
            methods=("execute",),
        )
        return_proxy, return_hold = _hold_conn(
            lock_proxy,
            predicate=lambda sql: _is_row_return(sql, schema, "job_events"),
            when="before",
            methods=("execute",),
        )

        disable_task = asyncio.create_task(
            disable_hypertables(
                return_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        )
        swap_anchored_last_value: int | None = None
        try:
            await asyncio.wait_for(lock_hold.reached.wait(), 60)
            # Bypass nextval with an explicit ID strictly above seq_val so only
            # a fresh max(id) snapshot inside the swap can observe it.
            await writer_conn.execute(
                f'INSERT INTO "{schema}".job_events (id, job_id, occurred_at, kind) '
                "VALUES ($1, $2, clock_timestamp(), 'state_change')",
                explicit_id,
                parent_id,
            )
            assert (
                int(
                    await setup_conn.fetchval(
                        f'SELECT last_value FROM "{schema}".job_events_id_seq'
                    )
                )
                == seq_val
            ), "precondition: explicit id insert must leave source sequence below explicit_id"
            lock_hold.release.set()

            await asyncio.wait_for(return_hold.reached.wait(), 60)
            # Inspect the moved-in sequence immediately after swap commit, before
            # row return or the final behavior-restore anchor runs.
            swap_anchored_last_value = int(
                await setup_conn.fetchval(f'SELECT last_value FROM "{schema}".job_events_id_seq')
            )
            return_hold.release.set()
            await asyncio.wait_for(disable_task, 60)
        finally:
            lock_hold.release.set()
            return_hold.release.set()
            if not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        assert swap_anchored_last_value is not None and swap_anchored_last_value >= explicit_id, (
            f"swap commit must anchor sequence past explicit_id={explicit_id} via READ COMMITTED "
            f"max(id), got last_value={swap_anchored_last_value}"
        )
        assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == (
            seeded["job_events"] + 1
        )
        next_id = int(
            await setup_conn.fetchval(
                f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind) '
                "VALUES ($1, clock_timestamp(), 'state_change') RETURNING id",
                parent_id,
            )
        )
        assert next_id > explicit_id
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await writer_conn.close()


@pytest.mark.parametrize("transaction_isolation", ["repeatable_read", "serializable"])
async def test_caller_transaction_refuses_stable_snapshot_before_writes(
    timescale_dsn: str,
    transaction_isolation: Literal["repeatable_read", "serializable"],
) -> None:
    """A stable-snapshot caller transaction is refused before any mutation."""
    schema = "tsstablesnapshot_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        tables = ("jobs_archive", "job_attempts_archive", "job_events")
        shapes_before = {table: await _shape_of(setup_conn, schema, table) for table in tables}
        policies_before = await _registered_policies(setup_conn, schema)
        assert policies_before
        async with disable_conn.transaction(isolation=transaction_isolation):
            await disable_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events')
            with pytest.raises(TimescaleDBUnavailableError, match="read committed"):
                await disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            assert await disable_conn.fetchval("SELECT 1") == 1
        assert await _hypertable_names(setup_conn, schema) == set(tables)
        for table, count in seeded.items():
            assert await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
            assert await _shape_of(setup_conn, schema, table) == shapes_before[table]
        assert await _registered_policies(setup_conn, schema) == policies_before
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


@pytest.mark.parametrize("failure_kind", ["runtime", "cancelled"])
async def test_disable_swap_propagates_non_deadlock_failures_without_retry(
    timescale_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
) -> None:
    """Non-40P01 errors and cancellation propagate immediately on attempt 1."""
    schema = "tsnondeadlock_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _enable_for_disable_test(conn, timescale_dsn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        if failure_kind == "runtime":
            expected: type[BaseException] = RuntimeError

            def factory() -> BaseException:
                return RuntimeError("injected non-deadlock failure")
        else:
            expected = asyncio.CancelledError

            def factory() -> BaseException:
                return asyncio.CancelledError()

        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: _is_swap_rename(sql, schema, "jobs_archive"),
            failures=1,
            exception_factory=factory,
        )
        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(expected) as exc_info,
        ):
            await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert fault.matched == 1
        assert exc_info.value is fault.raised[0]
        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert await conn.fetchval("SELECT 1") == 1
        assert await _hypertable_names(conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert not await _relation_exists(conn, schema, "jobs_archive__hypertable_trash")
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── Sibling DDL lock ordering, late-cascade refusals, and fault retries ───


async def test_enable_archive_foreign_key_drop_locks_parent_before_child(
    timescale_dsn: str,
) -> None:
    """The archive FK drop on enable pre-locks the parent archive before its child."""
    schema = "tsenableorder_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    enable_conn = await asyncpg.connect(timescale_dsn)
    contender = await asyncpg.connect(timescale_dsn)
    enable_task: asyncio.Task[HypertableReport] | None = None
    competitor_tx: Any = None
    try:
        await _migrate(setup_conn, schema)
        pid_enable = await enable_conn.fetchval("SELECT pg_backend_pid()")
        competitor_tx = contender.transaction()
        await competitor_tx.start()
        await contender.execute(f'LOCK TABLE "{schema}"."jobs_archive" IN ROW EXCLUSIVE MODE')
        with structlog.testing.capture_logs() as captured:
            enable_task = asyncio.create_task(
                enable_hypertables(
                    enable_conn,
                    schema=schema,
                    settings=_ts_settings(timescale_dsn, schema),
                )
            )
            try:
                await wait_for_lock_waiter(
                    setup_conn,
                    query_fragment="LOCK TABLE",
                    schema=schema,
                    timeout_s=30,
                )
                locks = await setup_conn.fetch(
                    """
                    SELECT l.mode, l.granted, c.relname, n.nspname
                    FROM pg_locks l
                    LEFT JOIN pg_class c ON c.oid = l.relation
                    LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE l.pid = $1 AND l.relation IS NOT NULL
                    """,
                    pid_enable,
                )
                assert any(
                    row["nspname"] == schema
                    and row["relname"] == "jobs_archive"
                    and row["mode"] == "AccessExclusiveLock"
                    and not row["granted"]
                    for row in locks
                ), f"the enable must wait on the parent archive: {locks}"
                held_on_child = [
                    row
                    for row in locks
                    if row["nspname"] == schema
                    and row["relname"] == "job_attempts_archive"
                    and row["mode"] == "AccessExclusiveLock"
                ]
                assert held_on_child == [], (
                    "while waiting on jobs_archive the enable must hold no "
                    f"AccessExclusiveLock on job_attempts_archive: {held_on_child}"
                )
                await competitor_tx.rollback()
                competitor_tx = None
                report = await asyncio.wait_for(enable_task, 60)
                enable_task = None
            finally:
                if enable_task is not None and not enable_task.done():
                    enable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await enable_task
                if competitor_tx is not None:
                    with contextlib.suppress(Exception):
                        await competitor_tx.rollback()
        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(setup_conn, schema) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        archive_fks = await setup_conn.fetchval(
            "SELECT count(*) FROM pg_constraint con "
            "JOIN pg_class cl ON cl.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = cl.relnamespace "
            "WHERE n.nspname = $1 AND cl.relname = 'job_attempts_archive' "
            "AND con.contype = 'f'",
            schema,
        )
        assert archive_fks == 0
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await enable_conn.close()
        await contender.close()


async def test_restore_job_events_foreign_key_locks_parent_before_child(
    timescale_dsn: str,
) -> None:
    """The ``job_events -> jobs`` FK restore locks ``jobs`` before ``job_events``."""
    schema = "tseventfklock_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    contender = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    competitor_tx: Any = None
    try:
        await _migrate(setup_conn, schema)
        await setup_conn.execute(
            f'ALTER TABLE "{schema}".job_events DROP CONSTRAINT job_events_job_id_fkey'
        )
        pid_disable = await disable_conn.fetchval("SELECT pg_backend_pid()")
        competitor_tx = contender.transaction()
        await competitor_tx.start()
        await contender.execute(f'LOCK TABLE "{schema}"."jobs" IN ROW EXCLUSIVE MODE')
        with structlog.testing.capture_logs() as captured:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    disable_conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            try:
                await wait_for_lock_waiter(
                    setup_conn,
                    query_fragment=["LOCK TABLE", f'"{schema}"."jobs"'],
                    schema=schema,
                    timeout_s=60,
                )
                locks = await setup_conn.fetch(
                    """
                    SELECT l.mode, l.granted, c.relname, n.nspname
                    FROM pg_locks l
                    LEFT JOIN pg_class c ON c.oid = l.relation
                    LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE l.pid = $1 AND l.relation IS NOT NULL
                    """,
                    pid_disable,
                )
                assert any(
                    row["nspname"] == schema
                    and row["relname"] == "jobs"
                    and row["mode"] == "ShareRowExclusiveLock"
                    and not row["granted"]
                    for row in locks
                ), f"the restoration must wait on the parent jobs: {locks}"
                held_on_child = [
                    row
                    for row in locks
                    if row["nspname"] == schema
                    and row["relname"] == "job_events"
                    and row["mode"] == "ShareRowExclusiveLock"
                ]
                assert held_on_child == [], (
                    "while waiting on jobs the restoration must hold no "
                    f"ShareRowExclusiveLock on job_events: {held_on_child}"
                )
                await competitor_tx.rollback()
                competitor_tx = None
                report = await asyncio.wait_for(disable_task, 120)
                disable_task = None
            finally:
                if disable_task is not None and not disable_task.done():
                    disable_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await disable_task
                if competitor_tx is not None:
                    with contextlib.suppress(Exception):
                        await competitor_tx.rollback()
        assert not [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert report.converted == ()
        validated = await setup_conn.fetchval(
            "SELECT c.convalidated FROM pg_constraint c "
            "JOIN pg_class t ON t.oid = c.conrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f' "
            "AND n.nspname = $1 AND t.relname = 'job_events'",
            schema,
        )
        assert validated is True
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()
        await contender.close()


async def _assert_late_cascade_refuses_loudly_and_converges(
    timescale_dsn: str,
    *,
    make_park: Callable[[asyncpg.Connection, str], tuple[_HookConn, _HoldHandle]],
) -> None:
    """Drive one late-cascade lifecycle from refusal through operator cleanup to convergence."""
    schema = "tslatecascade_" + new_uuid().hex[:12]
    setup_conn = await asyncpg.connect(timescale_dsn)
    disable_conn = await asyncpg.connect(timescale_dsn)
    disable_task: asyncio.Task[HypertableReport] | None = None
    try:
        seeded = await _enable_for_disable_test(setup_conn, timescale_dsn, schema)
        contender_job = new_uuid()
        await _seed_parent_job(setup_conn, schema, contender_job)
        await setup_conn.executemany(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            [(contender_job,), (contender_job,)],
        )
        proxy, hold = make_park(disable_conn, schema)
        try:
            disable_task = asyncio.create_task(
                disable_hypertables(
                    proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )
            )
            await asyncio.wait_for(hold.reached.wait(), 60)
            await setup_conn.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', contender_job)
            hold.release.set()
            with pytest.raises(TimescaleDBUnavailableError) as refusal:
                await asyncio.wait_for(disable_task, 120)
            disable_task = None
        finally:
            hold.release.set()
            if disable_task is not None and not disable_task.done():
                disable_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await disable_task

        message = str(refusal.value)
        assert "job_events -> jobs foreign key" in message
        assert "already in place as NOT VALID" in message
        assert f'DELETE FROM "{schema}"."job_events" e WHERE NOT EXISTS' in message
        constraint_state = await setup_conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert constraint_state is False

        await setup_conn.execute(
            f'DELETE FROM "{schema}"."job_events" e WHERE NOT EXISTS '
            f'(SELECT 1 FROM "{schema}"."jobs" j WHERE j.id = e.job_id)'
        )
        report = await disable_hypertables(
            setup_conn,
            schema=schema,
            settings=_vanilla_settings(timescale_dsn, schema),
        )
        assert report.converted == ()
        validated = await setup_conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert validated is True
        assert await _archive_attempts_fk_validated(setup_conn, schema)
        assert (
            await setup_conn.fetchval(f'SELECT count(*) FROM "{schema}"."job_events"')
            == seeded["job_events"]
        )
        assert (
            await setup_conn.fetchval(
                f'SELECT count(*) FROM "{schema}"."job_events" WHERE job_id = $1',
                contender_job,
            )
            == 0
        )
        await _assert_no_disable_debris(setup_conn, schema)
    finally:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await setup_conn.close()
        await disable_conn.close()


async def test_disable_refuses_loudly_when_a_cascade_lands_after_the_row_return(
    timescale_dsn: str,
) -> None:
    """A cascade landing after row return refuses with NOT VALID in place and converges."""
    await _assert_late_cascade_refuses_loudly_and_converges(
        timescale_dsn,
        make_park=lambda conn, schema: _hold_conn(
            conn,
            predicate=lambda sql: _is_row_return(sql, schema, "job_events"),
            when="after",
            methods=("execute",),
        ),
    )


async def test_disable_refuses_loudly_when_a_cascade_lands_after_absorption(
    timescale_dsn: str,
) -> None:
    """A cascade landing after absorption refuses identically and converges."""
    await _assert_late_cascade_refuses_loudly_and_converges(
        timescale_dsn,
        make_park=lambda conn, schema: _hold_conn(
            conn,
            predicate=lambda sql: (
                sql.startswith("LOCK TABLE")
                and "SHARE ROW EXCLUSIVE MODE" in sql
                and f'"{schema}"."job_events"' in sql
            ),
            when="before",
        ),
    )


async def test_caller_transaction_event_orphan_refusal_reports_rollback_semantics(
    timescale_dsn: str,
) -> None:
    """Inside a caller transaction, the event-orphan refusal states that rolling
    back the outer transaction rolls back the NOT VALID constraint as well."""
    schema = "tscallerfkrefusal_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events DROP CONSTRAINT job_events_job_id_fkey'
        )
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            new_uuid(),
        )
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            async with conn.transaction():
                await disable_hypertables(
                    conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )

        message = str(refusal.value)
        assert "rolling back that transaction rolls back the constraint as well" in message
        assert "already in place as NOT VALID" not in message
        persisted = await conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert persisted is None, "rolling back the caller transaction must roll back NOT VALID"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_caller_transaction_event_orphan_refusal_keeps_preexisting_not_valid(
    timescale_dsn: str,
) -> None:
    """When NOT VALID already existed before a caller transaction, the refusal
    must state that the pre-existing constraint survives rollback."""
    schema = "tscallerfkpre_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events DROP CONSTRAINT job_events_job_id_fkey'
        )
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp(), 'state_change', '{}'::jsonb)",
            new_uuid(),
        )
        # First autocommit run leaves NOT VALID committed in place.
        with pytest.raises(TimescaleDBUnavailableError):
            await disable_hypertables(
                conn,
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        # Rerun inside a caller-owned transaction without cleaning up yet.
        with pytest.raises(TimescaleDBUnavailableError) as refusal:
            async with conn.transaction():
                await disable_hypertables(
                    conn,
                    schema=schema,
                    settings=_vanilla_settings(timescale_dsn, schema),
                )

        message = str(refusal.value)
        assert "pre-existing NOT VALID constraint remains in place" in message
        assert "rolling back that transaction rolls back the constraint" not in message
        persisted = await conn.fetchval(
            """
            SELECT c.convalidated
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE c.conname = 'job_events_job_id_fkey' AND c.contype = 'f'
              AND n.nspname = $1 AND t.relname = 'job_events'
            """,
            schema,
        )
        assert persisted is False, "pre-existing NOT VALID constraint must survive caller rollback"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_orphan_job_events_with_foreign_key(
    conn: asyncpg.Connection, schema: str, *, drop_one_live_event: bool = False
) -> Any | None:
    """Create a crashed orphan copy that still carries the event FK."""
    await conn.execute(
        f'CREATE TABLE "{schema}".job_events__restore AS SELECT * FROM "{schema}".job_events'
    )
    await conn.execute(
        f'ALTER TABLE "{schema}".job_events__restore '
        f"ADD CONSTRAINT job_events_job_id_fkey FOREIGN KEY (job_id) "
        f'REFERENCES "{schema}".jobs (id) ON DELETE CASCADE'
    )
    if not drop_one_live_event:
        return None
    missing_id = await conn.fetchval(f'SELECT id FROM "{schema}".job_events ORDER BY id LIMIT 1')
    assert missing_id is not None
    await conn.execute(f'DELETE FROM "{schema}".job_events WHERE id = $1', missing_id)
    return missing_id


async def test_absorb_severs_legacy_orphan_foreign_keys_under_deadlock_retry(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A legacy orphan carrying an outbound FK is severed first under deadlock retry."""
    schema = "tslegacyfk_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        await _seed_orphan_job_events_with_foreign_key(conn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: (
                sql.startswith("ALTER TABLE")
                and "DROP CONSTRAINT" in sql
                and f'"{schema}"."job_events__restore"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(
                detail="injected legacy foreign key deadlock"
            ),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert len(fault.raised) == 1
        assert fault.matched == 2
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        retry = retries[0]
        assert retry["operation"] == "sever_orphan_foreign_keys"
        assert retry["schema"] == schema
        assert retry["table"] == "job_events__restore"
        assert retry["attempt"] == 1
        assert retry["max_attempts"] == 3
        assert retry["detail"] == "injected legacy foreign key deadlock"
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        assert not await _relation_exists(conn, schema, "job_events__restore")
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_absorb_orphan_rows_retries_deadlock_without_row_loss(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An injected 40P01 on the absorb's drop rolls back, retries, and preserves rows."""
    schema = "tsabsorbretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        seeded = await _enable_for_disable_test(conn, timescale_dsn, schema)
        missing_id = await _seed_orphan_job_events_with_foreign_key(
            conn, schema, drop_one_live_event=True
        )
        assert missing_id is not None
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: (
                sql.startswith("DROP TABLE") and f'"{schema}"."job_events__restore"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected orphan drop deadlock"),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert len(fault.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        retry = retries[0]
        assert retry["operation"] == "absorb_orphan_rows"
        assert retry["schema"] == schema
        assert retry["table"] == "job_events"
        assert retry["detail"] == "injected orphan drop deadlock"
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        for table, count in seeded.items():
            assert await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"') == count
        assert (
            await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE id = $1', missing_id
            )
            == 1
        )
        assert not await _relation_exists(conn, schema, "job_events__restore")
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_compressed_archive_chunk_recovers_from_trash_drop_deadlock(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A compressed archive chunk survives a trash-drop 40P01 retry cleanly."""
    schema = "tscompressedretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await enable_hypertables(conn, schema=schema, settings=_ts_settings(timescale_dsn, schema))
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        now = datetime.now(UTC)
        job_id = await _seed_archived_parent_with_attempt(
            conn,
            schema,
            finished_at=now - timedelta(days=3),
            expire_at=now + timedelta(days=365),
        )
        await conn.execute(
            "SELECT compress_chunk(c, if_not_compressed => true) "
            f"FROM show_chunks('\"{schema}\".jobs_archive') c"
        )
        compressed = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "AND is_compressed",
            schema,
        )
        assert compressed >= 1
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        proxy, fault = _fault_conn(
            conn,
            predicate=lambda sql: (
                sql.startswith("DROP TABLE")
                and f'"{schema}"."jobs_archive__hypertable_trash"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(
                detail="injected compressed trash drop deadlock"
            ),
        )
        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )
        assert len(fault.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 1
        retry = retries[0]
        assert retry["operation"] == "absorb_orphan_rows"
        assert retry["schema"] == schema
        assert retry["table"] == "jobs_archive"
        assert retry["detail"] == "injected compressed trash drop deadlock"
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set()
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".jobs_archive') == 1
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".job_attempts_archive') == 1
        assert await conn.fetchval(f'SELECT id FROM "{schema}".jobs_archive') == job_id
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = $1",
                schema,
            )
            == 0
        )
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_enable_retries_deadlocks_at_conversion_statement_boundaries(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Enable retries both the pre-locked FK drop and hypertable creation."""
    schema = "tsenableretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        create_proxy, create_fault = _fault_conn(
            conn,
            predicate=lambda sql: sql.startswith("SELECT create_hypertable("),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected conversion deadlock"),
        )
        archive_proxy, archive_fault = _fault_conn(
            create_proxy,
            predicate=lambda sql: (
                "DROP CONSTRAINT IF EXISTS job_attempts_archive_job_id_fkey" in sql
                and f'"{schema}".job_attempts_archive' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected archive drop deadlock"),
        )

        with structlog.testing.capture_logs() as captured:
            report = await enable_hypertables(
                archive_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_ts_settings(timescale_dsn, schema),
            )

        assert len(create_fault.raised) == 1
        assert len(archive_fault.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 2
        assert {event["operation"] for event in retries} == {
            "create_hypertable",
            "drop_archive_attempts_foreign_key",
        }
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        assert await _hypertable_names(conn, schema) == set(report.converted)
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM pg_constraint con "
                "JOIN pg_class t ON t.oid = con.conrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace "
                "WHERE n.nspname = $1 AND t.relname = 'job_attempts_archive' "
                "AND con.contype = 'f'",
                schema,
            )
            == 0
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_disable_retries_deadlocks_while_restoring_vanilla_foreign_keys(
    timescale_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both event NOT VALID validation and absent archive FK add retry cleanly."""
    schema = "tsfkretry_" + new_uuid().hex[:12]
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate(conn, schema)
        await _seed_parent_with_event(conn, schema, occurred_at=datetime.now(UTC))
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events DROP CONSTRAINT job_events_job_id_fkey'
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".job_events ADD CONSTRAINT job_events_job_id_fkey '
            f'FOREIGN KEY (job_id) REFERENCES "{schema}".jobs (id) '
            "ON DELETE CASCADE NOT VALID"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".job_attempts_archive '
            "DROP CONSTRAINT job_attempts_archive_job_id_fkey"
        )
        monkeypatch.setattr(timescale_mod, "deadlock_backoff_seconds", lambda *a, **kw: 0.0)
        archive_proxy, archive_fault = _fault_conn(
            conn,
            predicate=lambda sql: (
                "ADD CONSTRAINT job_attempts_archive_job_id_fkey" in sql
                and f'"{schema}"."job_attempts_archive"' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected archive restore deadlock"),
        )
        event_proxy, event_fault = _fault_conn(
            archive_proxy,
            predicate=lambda sql: (
                sql.startswith("ALTER TABLE")
                and "VALIDATE CONSTRAINT job_events_job_id_fkey" in sql
                and f'"{schema}".job_events' in sql
            ),
            failures=1,
            exception_factory=lambda: _deadlock_error(detail="injected event restore deadlock"),
        )

        with structlog.testing.capture_logs() as captured:
            report = await disable_hypertables(
                event_proxy,  # pyright: ignore[reportArgumentType]  # Why: the hook proxy is the seam under test.
                schema=schema,
                settings=_vanilla_settings(timescale_dsn, schema),
            )

        assert len(event_fault.raised) == 1
        assert len(archive_fault.raised) == 1
        retries = [
            event for event in captured if event.get("event") == "timescale-ddl-deadlock-retry"
        ]
        assert len(retries) == 2
        assert {event["operation"] for event in retries} == {
            "restore_job_events_foreign_key",
            "restore_archive_attempts_foreign_key",
        }
        assert report.converted == ()
        assert report.archive_foreign_key_restored is True
        validated = await conn.fetch(
            "SELECT c.conname, c.convalidated FROM pg_constraint c "
            "JOIN pg_class t ON t.oid = c.conrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = $1 AND c.conname IN "
            "('job_events_job_id_fkey', 'job_attempts_archive_job_id_fkey')",
            schema,
        )
        assert {row["conname"]: row["convalidated"] for row in validated} == {
            "job_events_job_id_fkey": True,
            "job_attempts_archive_job_id_fkey": True,
        }
        await _assert_no_disable_debris(conn, schema)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
