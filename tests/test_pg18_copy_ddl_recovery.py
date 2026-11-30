"""Live-PostgreSQL regression tests: ``enqueue_batch_fast`` across a migration.

``copy_records_to_table`` learns the binary codec of every copied column from
a cached ``SELECT <cols> FROM <table> LIMIT 1`` introspection statement
(asyncpg 0.32 caches it with the rest of the per-connection statement cache).
Long-lived pooled connections therefore keep a descriptor taken before a
migration ran. These tests drive the two shapes a deploy can produce against
the real ``jobs`` table:

* an **additive** migration (``ADD COLUMN``) leaves the COPY column list
  valid and the cached descriptor intact - no recovery is needed; and
* a migration that changes a copied column's **binary layout**
  (``ALTER COLUMN ... TYPE bigint``) leaves the cached descriptor encoding the
  old width, so the next COPY is rejected with
  :class:`asyncpg.exceptions.ProtocolViolationError` until the driver's cache
  is dropped. ``_enqueue_batch_fast`` reloads the schema state through
  asyncpg's native ``Connection.reload_schema_state()`` and retries the whole
  copy transaction once.
"""

from __future__ import annotations

import asyncpg
import pytest
import structlog.testing

from taskq.backend._enqueue import _recovering_from_stale_copy_schema, _StaleCopySchemaError
from taskq.testing.fixtures import JobsApp, pg_backend_on_throwaway_schema
from taskq.testing.jobs import make_enqueue_args

pytestmark = pytest.mark.integration

#: The event the recovery boundary emits when it reloads a connection's schema
#: cache and re-drives the COPY. Asserting it is what keeps these tests from
#: passing on a batch that simply never needed recovering.
_RECOVERY_EVENT = "enqueue-batch-fast-stale-copy-schema"


def _dsn(app: JobsApp) -> str:
    return str(app.deps.settings.pg_dsn)


def _schema(app: JobsApp) -> str:
    return app.deps.settings.schema_name


def _recoveries(logs: list[structlog.types.EventDict]) -> list[structlog.types.EventDict]:
    return [entry for entry in logs if entry["event"] == _RECOVERY_EVENT]


async def _enqueue(app: JobsApp, payload_value: int) -> int:
    return await app.backend.enqueue_batch_fast(
        [make_enqueue_args(actor="copy_ddl_actor", payload={"i": payload_value})]
    )


async def _execute(app: JobsApp, sql: str) -> None:
    conn = await asyncpg.connect(_dsn(app))
    try:
        await conn.execute(sql)
    finally:
        await conn.close()


async def _stored_values(app: JobsApp) -> list[tuple[int, str]]:
    conn = await asyncpg.connect(_dsn(app))
    try:
        records = await conn.fetch(
            f"SELECT payload_schema_ver, payload->>'i' AS i FROM \"{_schema(app)}\".jobs "  # noqa: S608  # Why: the schema is the fixture's validated identifier; the selected column names are literals.
            "ORDER BY created_at, id"
        )
    finally:
        await conn.close()
    return [(int(rec["payload_schema_ver"]), str(rec["i"])) for rec in records]


async def test_enqueue_batch_fast_survives_an_added_column(pg_dsn: str) -> None:
    """An additive migration between two batches changes nothing for COPY.

    The COPY names its columns explicitly, so a column appended by a
    migration is simply not part of the statement; the cached introspection
    still describes the copied columns exactly - so the recovery boundary must
    NOT fire here. Both halves matter: a batch that always recovered would hide
    a cache that is not working at all.

    The DDL runs on a schema of this test's own, dropped when it exits: on a
    module-scoped schema the added column (and the type change in the next
    test) would outlive the test that made it.
    """
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="copyddl_add") as app:
        assert await _enqueue(app, 1) == 1
        await _execute(
            app,
            f'ALTER TABLE "{_schema(app)}".jobs ADD COLUMN post_migration_marker text',
        )
        with structlog.testing.capture_logs() as logs:
            assert await _enqueue(app, 2) == 1

        assert _recoveries(logs) == [], (
            "an additive migration needs no recovery: the COPY's column list is unchanged, "
            f"so a reload here masks a cache that is not being used at all: {logs!r}"
        )
        assert await _stored_values(app) == [(1, "1"), (1, "2")]


async def test_enqueue_batch_fast_recovers_from_a_copied_column_type_change(
    pg_dsn: str,
) -> None:
    """A widened copied column breaks the cached COPY descriptor; the retry heals it.

    ``payload_schema_ver`` is ``integer`` and is one of the COPY columns.
    Widening it to ``bigint`` keeps the statement legal but leaves the cached
    descriptor encoding four-byte values, so the next binary COPY is rejected
    ("insufficient data left in message"). Without the reload the failure
    would persist for the life of the pooled connection - across every later
    batch on every connection of the pool.

    The recovery event is asserted, not just the row count: on a schema whose
    column was already widened the retry never runs, and a green test would
    prove nothing.
    """
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="copyddl_pool") as app:
        assert await _enqueue(app, 1) == 1
        await _execute(
            app,
            f'ALTER TABLE "{_schema(app)}".jobs ALTER COLUMN payload_schema_ver TYPE bigint',
        )

        with structlog.testing.capture_logs() as logs:
            assert await _enqueue(app, 2) == 1

        [recovery] = _recoveries(logs)
        assert "ProtocolViolationError" in str(recovery["error"]), (
            f"the recovery must name the driver fault it healed: {recovery['error']!r}"
        )
        assert await _stored_values(app) == [(1, "1"), (1, "2")]


async def test_enqueue_batch_fast_recovers_on_a_caller_owned_bare_connection(
    pg_dsn: str,
) -> None:
    """The caller-supplied-connection arm gets the same one-shot schema recovery.

    The pool regression alone cannot pin this branch: a bare caller connection
    owns no surrounding transaction, so the recovery must re-drive the COPY
    after reloading that connection's cache rather than mistaking it for the
    deliberately unsupported caller-owned-open-transaction case. The recovery
    event is asserted here too - the branch is only exercised when the stale
    descriptor really rejects the COPY, which is why this test needs a schema
    whose copied column it widened itself.
    """
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="copyddl_bare") as app:
        conn = await asyncpg.connect(_dsn(app))
        try:
            args = make_enqueue_args(actor="copy_ddl_actor", payload={"i": 1})
            assert await app.backend.enqueue_batch_fast([args], connection=conn) == 1
            await _execute(
                app,
                f'ALTER TABLE "{_schema(app)}".jobs ALTER COLUMN payload_schema_ver TYPE bigint',
            )

            retry_args = make_enqueue_args(actor="copy_ddl_actor", payload={"i": 2})
            with structlog.testing.capture_logs() as logs:
                assert await app.backend.enqueue_batch_fast([retry_args], connection=conn) == 1
        finally:
            await conn.close()

        [recovery] = _recoveries(logs)
        assert "ProtocolViolationError" in str(recovery["error"]), (
            "the bare-connection arm must take the same reload-and-retry path: "
            f"{recovery['error']!r}"
        )
        assert await _stored_values(app) == [(1, "1"), (1, "2")]


async def test_throwaway_schema_is_dropped_when_the_test_body_raises(pg_dsn: str) -> None:
    """The helper's isolation includes teardown after a failing test body.

    A schema left by the exception path can carry mutated DDL into a later run;
    observe pg_namespace after the block rather than trusting the ``finally``.
    """
    schema = ""
    with pytest.raises(RuntimeError, match="body failed"):
        async with pg_backend_on_throwaway_schema(pg_dsn, prefix="copyddl_cleanup") as app:
            schema = _schema(app)
            raise RuntimeError("body failed")

    conn = await asyncpg.connect(pg_dsn)
    try:
        remaining = await conn.fetchval(
            "SELECT count(*) FROM pg_namespace WHERE nspname = $1", schema
        )
    finally:
        await conn.close()
    assert schema
    assert remaining == 0


async def test_throwaway_schema_is_dropped_when_backend_setup_fails(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A migrated schema is still throwaway when opening its pools fails.

    Setup failure happens after migrations have created the schema but before
    the context can yield. Cleanup cannot depend on reaching the test body.
    """
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager

    from taskq.settings import WorkerSettings
    from taskq.worker import deps as worker_deps

    captured: dict[str, str] = {}

    @asynccontextmanager
    async def fail_open(
        settings: WorkerSettings, connections: object = None
    ) -> AsyncGenerator[object]:
        captured["schema"] = settings.schema_name
        raise RuntimeError("setup failed")
        yield None  # pragma: no cover - the enter failure is the path under test

    monkeypatch.setattr(worker_deps, "open_worker_deps", fail_open)

    with pytest.raises(RuntimeError, match="setup failed"):
        async with pg_backend_on_throwaway_schema(pg_dsn, prefix="copyddl_setup"):
            pytest.fail("a failed backend setup must not yield")

    schema = captured["schema"]
    conn = await asyncpg.connect(pg_dsn)
    try:
        remaining = await conn.fetchval(
            "SELECT count(*) FROM pg_namespace WHERE nspname = $1", schema
        )
    finally:
        await conn.close()
    assert remaining == 0, "backend setup failed after migration and stranded its schema"


async def test_stale_copy_schema_is_not_retried_in_a_caller_owned_transaction() -> None:
    """A caller-owned open transaction is never re-driven after PostgreSQL aborts it.

    Only the transaction owner may roll that scope back. The recovery boundary
    must preserve the original protocol error without reloading or re-entering
    the operation, which would otherwise fail again inside the aborted scope.
    """

    class _OpenTransactionConn:
        reloaded = False

        def is_in_transaction(self) -> bool:
            return True

        def is_closed(self) -> bool:
            return False

        async def reload_schema_state(self) -> None:
            self.reloaded = True

    conn = _OpenTransactionConn()
    error = asyncpg.exceptions.ProtocolViolationError("stale COPY descriptor")
    calls = 0

    async def run() -> None:
        nonlocal calls
        calls += 1
        raise _StaleCopySchemaError(error) from error

    with pytest.raises(asyncpg.exceptions.ProtocolViolationError) as raised:
        await _recovering_from_stale_copy_schema(conn, run)

    assert raised.value is error
    assert calls == 1
    assert conn.reloaded is False


async def test_stale_copy_retry_preserves_the_second_protocol_error() -> None:
    """A failed retry exposes the driver's error, never the internal unwind marker."""

    class _Conn:
        reloads = 0

        def is_in_transaction(self) -> bool:
            return False

        def is_closed(self) -> bool:
            return False

        async def reload_schema_state(self) -> None:
            self.reloads += 1

    conn = _Conn()
    first = asyncpg.exceptions.ProtocolViolationError("first stale COPY")
    second = asyncpg.exceptions.ProtocolViolationError("second stale COPY")
    errors = iter((first, second))
    calls = 0

    async def run() -> None:
        nonlocal calls
        calls += 1
        error = next(errors)
        raise _StaleCopySchemaError(error) from error

    with pytest.raises(asyncpg.exceptions.ProtocolViolationError) as raised:
        await _recovering_from_stale_copy_schema(conn, run)

    assert raised.value is second
    assert calls == 2
    assert conn.reloads == 1
