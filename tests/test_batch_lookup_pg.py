# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the fixture's own schema identifier; all values are $n-bound.

"""Real-PostgreSQL behaviour for ``Backend.lookup_batch``.

The fast in-memory semantics and eager timeout validation live in
``tests/test_batch_lookup.py``. This module owns the production read: parity
with ``InMemoryBackend`` across retention states, strict short-circuit probe
order inside one snapshot, the archive and hot index plans, timeout and
cancellation propagation, tolerance for malformed legacy batch metadata, and
assembled ``TaskQ`` and ``JobsClient`` lifecycles including missing-schema
translation.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import EnqueueItem, TaskQ, actor
from taskq._ids import new_uuid
from taskq.backend import BatchFound, BatchLookup, BatchMembersRetained, BatchNotRetained
from taskq.backend._batch_sql import lookup_batch as _lookup_batch
from taskq.backend._batch_sql import render_batch_sql
from taskq.backend.postgres import PostgresBackend
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.batch import wait_for_batch
from taskq.batch_policy import AbortBatchAfter
from taskq.client import JobsClient
from taskq.exceptions import EmptyBatchError, SchemaNotMigratedError
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args
from taskq.testing.fixtures import pg_backend_on_throwaway_schema
from taskq.worker._leader_shared import archive_expiry_sweep, prune_terminal_jobs

from ._read_bounds import plan_index_usage as _plan_index_usage

if TYPE_CHECKING:
    from taskq.testing.fixtures import JobsApp, ModulePgSchema

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=60)
_PLAN_POPULATION = 20_000


def _schema(app: JobsApp) -> str:
    return app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


def _pool(app: JobsApp) -> asyncpg.Pool:
    return app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


def _memory_backend(now: datetime) -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(now))
    backend.register_actor_config(actor="test_actor")
    return backend


async def _create_batch(
    backend: PostgresBackend | InMemoryBackend,
    batch_id: UUID,
    *,
    failure_threshold: int | None,
) -> None:
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=1,
        failure_threshold=failure_threshold,
        finalizer_job_id=None,
        originating_actor="test_actor",
    )


async def _enqueue_member(
    backend: PostgresBackend | InMemoryBackend,
    batch_id: UUID,
    *,
    now: datetime,
) -> UUID:
    args = make_enqueue_args(
        actor="test_actor",
        queue="default",
        scheduled_at=now - timedelta(seconds=1),
        metadata={"batch_id": str(batch_id)},
    )
    await backend.enqueue(args)
    return args.id


async def _finish_member(
    backend: PostgresBackend | InMemoryBackend,
    job_id: UUID,
) -> None:
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, _LEASE)
    row = next(claimed_row for claimed_row in claimed if claimed_row.id == job_id)
    assert await backend.mark_succeeded(
        job_id,
        worker_id,
        {"ok": True},
        attempt=row.attempt,
        claim_epoch=row.claim_epoch,
    )


async def _archive_pg(conn: asyncpg.Connection, schema: str) -> int:
    result = await prune_terminal_jobs(
        conn,
        retention_per_status={status: timedelta(0) for status in TERMINAL_STATUSES},
        archive_retention=timedelta(days=7),
        schema=schema,
    )
    assert result.archived >= 1
    return result.archived


def _archive_memory(backend: InMemoryBackend, *, now: datetime) -> None:
    backend.advance_clock_to(now + timedelta(days=2))
    result = backend.archive_terminal_jobs(
        retention=timedelta(days=1),
        archive_retention=timedelta(days=7),
    )
    assert result.archived >= 1


async def _seed_pg_scenario(
    backend: PostgresBackend,
    conn: asyncpg.Connection,
    schema: str,
    scenario: str,
    batch_id: UUID,
    *,
    now: datetime,
) -> None:
    if scenario == "managed_active":
        await _create_batch(backend, batch_id, failure_threshold=2)
    elif scenario == "managed_completed":
        await _create_batch(backend, batch_id, failure_threshold=2)
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        await backend.complete_batch(batch_id)
    elif scenario == "plain_live":
        await _enqueue_member(backend, batch_id, now=now)
    elif scenario == "archived_plain":
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        await _archive_pg(conn, schema)
    elif scenario == "pruned_managed_archive":
        await _create_batch(backend, batch_id, failure_threshold=None)
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        await backend.complete_batch(batch_id)
        await _archive_pg(conn, schema)
        assert await backend.prune_old_batches(cutoff=now + timedelta(days=1)) == 1
    elif scenario == "archive_expired":
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        await _archive_pg(conn, schema)
        await conn.execute(
            f'UPDATE "{schema}".jobs_archive '
            "SET expire_at = statement_timestamp() - interval '1 day' WHERE id = $1",
            member_id,
        )
        expired = await archive_expiry_sweep(conn, schema=schema)
        assert expired.total_deleted == 1
    elif scenario == "unknown":
        pass
    else:  # pragma: no cover - the parametrization owns the full scenario set
        raise AssertionError(f"unhandled scenario {scenario!r}")


async def _seed_memory_scenario(
    backend: InMemoryBackend,
    scenario: str,
    batch_id: UUID,
    *,
    now: datetime,
) -> None:
    if scenario == "managed_active":
        await _create_batch(backend, batch_id, failure_threshold=2)
    elif scenario == "managed_completed":
        await _create_batch(backend, batch_id, failure_threshold=2)
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        await backend.complete_batch(batch_id)
    elif scenario == "plain_live":
        await _enqueue_member(backend, batch_id, now=now)
    elif scenario == "archived_plain":
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        _archive_memory(backend, now=now)
    elif scenario == "pruned_managed_archive":
        await _create_batch(backend, batch_id, failure_threshold=None)
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        await backend.complete_batch(batch_id)
        _archive_memory(backend, now=now)
        pruned = await backend.prune_old_batches(cutoff=now + timedelta(days=3))
        assert pruned == 1
    elif scenario == "archive_expired":
        member_id = await _enqueue_member(backend, batch_id, now=now)
        await _finish_member(backend, member_id)
        _archive_memory(backend, now=now)
        backend.advance_clock_to(now + timedelta(days=12))
        assert backend.expire_archived_jobs().total_deleted == 1
    elif scenario == "unknown":
        pass
    else:  # pragma: no cover - the parametrization owns the full scenario set
        raise AssertionError(f"unhandled scenario {scenario!r}")


def _lookup_projection(result: BatchLookup) -> tuple[object, ...]:
    if isinstance(result, BatchFound):
        row = result.row
        return (
            "found",
            row.id,
            row.queue,
            row.status,
            row.expected_size,
            row.consecutive_failures,
            row.failure_threshold,
            row.finalizer_job_id,
            row.originating_actor,
            row.completed_at is not None,
            row.metadata,
        )
    if isinstance(result, BatchMembersRetained):
        return ("members", result.batch_id, result.tier)
    assert isinstance(result, BatchNotRetained)
    return ("not_retained", result.batch_id)


_SCENARIO_EXPECTATIONS: dict[str, tuple[str, str | None]] = {
    "managed_active": ("found", "active"),
    "managed_completed": ("found", "complete"),
    "plain_live": ("members", "live"),
    "archived_plain": ("members", "archive"),
    "pruned_managed_archive": ("members", "archive"),
    "archive_expired": ("not_retained", None),
    "unknown": ("not_retained", None),
}


@pytest.mark.parametrize("scenario", list(_SCENARIO_EXPECTATIONS))
async def test_postgres_and_in_memory_agree_across_retention_states(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    scenario: str,
) -> None:
    """Both backends answer identically for every retained-evidence state,
    driven through their own write, archive, prune, and expiry paths."""
    now = datetime.now(UTC)
    batch_id = new_uuid()
    schema = _schema(clean_jobs_app)
    pg_backend = clean_jobs_app.backend
    memory = _memory_backend(now)

    await _seed_pg_scenario(pg_backend, clean_pg_conn, schema, scenario, batch_id, now=now)
    await _seed_memory_scenario(memory, scenario, batch_id, now=now)

    pg_result = await pg_backend.lookup_batch(batch_id)
    memory_result = await memory.lookup_batch(batch_id)

    assert _lookup_projection(pg_result) == _lookup_projection(memory_result)
    kind, detail = _SCENARIO_EXPECTATIONS[scenario]
    if kind == "found":
        assert isinstance(pg_result, BatchFound)
        assert pg_result.row.status == detail
    elif kind == "members":
        assert isinstance(pg_result, BatchMembersRetained)
        assert pg_result.tier == detail
    else:
        assert isinstance(pg_result, BatchNotRetained)
        assert pg_result.batch_id == batch_id


@dataclass
class _RecordingPool:
    """Proxy over the real pool recording checkouts, transactions, and probes."""

    _pool: asyncpg.Pool
    capture_plans: bool = False

    def __post_init__(self) -> None:
        self.acquire_timeouts: list[float | None] = []
        self.transactions: list[tuple[tuple[object, ...], dict[str, object]]] = []
        self.executions: list[tuple[str, tuple[object, ...]]] = []
        self.statements: list[tuple[str, tuple[object, ...]]] = []
        self.plans: list[tuple[str, dict[str, Any]]] = []

    def acquire(self, **kwargs: object) -> Any:
        outer = self
        pool = self._pool
        timeout = kwargs.get("timeout")
        assert timeout is None or isinstance(timeout, float)
        self.acquire_timeouts.append(timeout)

        class _Acquire:
            async def __aenter__(self) -> Any:
                self._cm = pool.acquire(**kwargs)
                inner = await self._cm.__aenter__()
                return _RecordingConnection(inner, outer)

            async def __aexit__(self, *exc: object) -> Any:
                return await self._cm.__aexit__(*exc)

        return _Acquire()


class _RecordingConnection:
    def __init__(self, inner: Any, owner: _RecordingPool) -> None:
        self._inner = inner
        self._owner = owner

    def transaction(self, *args: object, **kwargs: object) -> Any:
        self._owner.transactions.append((args, kwargs))
        return self._inner.transaction(*args, **kwargs)

    async def execute(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._owner.executions.append((sql, args))
        return await self._record_and_run("execute", sql, *args, **kwargs)

    async def executemany(self, sql: str, args: Any, **kwargs: object) -> Any:
        batch = tuple(args)
        self._owner.statements.append((sql, batch))
        return await self._inner.executemany(sql, batch, **kwargs)

    async def _record_and_run(
        self,
        method_name: str,
        sql: str,
        *args: object,
        **kwargs: object,
    ) -> Any:
        self._owner.statements.append((sql, args))
        if self._owner.capture_plans:
            plan_raw = await self._inner.fetchval(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *args
            )
            parsed: Any = json.loads(plan_raw) if isinstance(plan_raw, str) else plan_raw
            self._owner.plans.append((sql, parsed[0]["Plan"]))
        return await getattr(self._inner, method_name)(sql, *args, **kwargs)

    async def fetch(self, sql: str, *args: object, **kwargs: object) -> Any:
        return await self._record_and_run("fetch", sql, *args, **kwargs)

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        return await self._record_and_run("fetchrow", sql, *args, **kwargs)

    async def fetchval(self, sql: str, *args: object, **kwargs: object) -> Any:
        return await self._record_and_run("fetchval", sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _lookup_probe_sql(recorder: _RecordingPool) -> list[str]:
    """Probe SQL after the transaction-local GUC setup statement."""
    guc_statement = recorder.executions[0]
    assert recorder.statements[0] == guc_statement
    return [sql for sql, _ in recorder.statements[1:]]


async def test_lookup_batch_short_circuits_strictly_on_one_snapshot(
    clean_jobs_app: JobsApp,
) -> None:
    """The read issues one probe for a batch-row hit, two for a live-member
    hit, and three only after both live checks miss, all inside one checkout
    and one repeatable-read read-only transaction with the deadline armed."""
    schema = _schema(clean_jobs_app)
    backend = clean_jobs_app.backend
    batch_sql = render_batch_sql(schema)
    now = datetime.now(UTC)

    managed_id = new_uuid()
    await _create_batch(backend, managed_id, failure_threshold=2)
    managed_recorder = _RecordingPool(_pool(clean_jobs_app))
    managed_result = await _lookup_batch(managed_recorder, batch_sql, managed_id, timeout=5.0)  # type: ignore[arg-type]  # Why: the recording proxy satisfies the acquire surface the read uses.
    assert isinstance(managed_result, BatchFound)
    managed_probes = _lookup_probe_sql(managed_recorder)
    assert len(managed_probes) == 1
    assert f'"{schema}".batches' in managed_probes[0]
    assert f'"{schema}".jobs' not in managed_probes[0]
    assert managed_recorder.acquire_timeouts == [5.0]
    assert managed_recorder.transactions == [
        ((), {"isolation": "repeatable_read", "readonly": True})
    ]
    assert len(managed_recorder.executions) == 1
    guc_sql, guc_args = managed_recorder.executions[0]
    assert "set_config('statement_timeout', $1, true)" in guc_sql
    assert "set_config('plan_cache_mode', 'force_custom_plan', true)" in guc_sql
    assert guc_args == ("5000ms",)

    live_id = new_uuid()
    await _enqueue_member(backend, live_id, now=now)
    live_recorder = _RecordingPool(_pool(clean_jobs_app))
    live_result = await _lookup_batch(live_recorder, batch_sql, live_id, timeout=5.0)  # type: ignore[arg-type]  # Why: the recording proxy satisfies the acquire surface the read uses.
    assert live_result == BatchMembersRetained(live_id, tier="live")
    live_probes = _lookup_probe_sql(live_recorder)
    assert len(live_probes) == 2
    assert f'"{schema}".batches' in live_probes[0]
    assert f'"{schema}".jobs' in live_probes[1]
    assert all(f'"{schema}".jobs_archive' not in sql for sql in live_probes)
    assert live_recorder.acquire_timeouts == [5.0]
    assert live_recorder.transactions == [((), {"isolation": "repeatable_read", "readonly": True})]

    missing_id = new_uuid()
    missing_recorder = _RecordingPool(_pool(clean_jobs_app))
    missing_result = await _lookup_batch(missing_recorder, batch_sql, missing_id, timeout=5.0)  # type: ignore[arg-type]  # Why: the recording proxy satisfies the acquire surface the read uses.
    assert missing_result == BatchNotRetained(missing_id)
    missing_probes = _lookup_probe_sql(missing_recorder)
    assert len(missing_probes) == 3
    assert f'"{schema}".batches' in missing_probes[0]
    assert f'"{schema}".jobs' in missing_probes[1]
    assert f'"{schema}".jobs_archive' in missing_probes[2]
    assert f'"{schema}".jobs_archive' not in missing_probes[0]
    assert f'"{schema}".jobs_archive' not in missing_probes[1]
    assert missing_recorder.acquire_timeouts == [5.0]
    assert missing_recorder.transactions == [
        ((), {"isolation": "repeatable_read", "readonly": True})
    ]


async def _seed_hot_population(
    conn: asyncpg.Connection,
    schema: str,
    *,
    count: int,
    target_batch_id: UUID,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, max_attempts, retry_kind, "
        "scheduled_at, finished_at, metadata) "
        "SELECT uuidv7(), 'plan_actor', 'default', '{}'::jsonb, "
        f"'succeeded'::\"{schema}\".job_status, 3, 'transient', "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '1 day', "
        "jsonb_build_object('batch_id', "
        "'00000000-0000-0000-0000-' || lpad(g::text, 12, '0')) "
        "FROM generate_series(1, $1) AS g",
        count,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, max_attempts, retry_kind, "
        "scheduled_at, metadata) "
        "VALUES (uuidv7(), 'plan_actor', 'default', '{}'::jsonb, 'pending', 3, "
        "'transient', clock_timestamp(), jsonb_build_object('batch_id', $1::text))",
        str(target_batch_id),
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')


async def _seed_archive_population(
    conn: asyncpg.Connection,
    schema: str,
    *,
    count: int,
    target_batch_id: UUID,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".jobs_archive ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "created_at, scheduled_at, finished_at, archived_at, expire_at, metadata) "
        "SELECT uuidv7(), 'plan_actor', 'default', '{}'::jsonb, "
        f"'succeeded'::\"{schema}\".job_status, 1, 3, 'transient', "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '2 days', "
        "clock_timestamp() - interval '1 day', clock_timestamp(), "
        "clock_timestamp() + interval '30 days', "
        "jsonb_build_object('batch_id', "
        "'00000000-0000-0000-0000-' || lpad(g::text, 12, '0')) "
        "FROM generate_series(1, $1) AS g",
        count,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs_archive ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "created_at, scheduled_at, finished_at, archived_at, expire_at, metadata) "
        "VALUES (uuidv7(), 'plan_actor', 'default', '{}'::jsonb, "
        f"'succeeded'::\"{schema}\".job_status, 1, 3, 'transient', "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '2 days', "
        "clock_timestamp() - interval '1 day', clock_timestamp(), "
        "clock_timestamp() + interval '30 days', "
        "jsonb_build_object('batch_id', $1::text))",
        str(target_batch_id),
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs_archive')


async def test_hot_containment_plan_uses_metadata_gin_index(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    schema = _schema(clean_jobs_app)
    batch_id = new_uuid()
    await _seed_hot_population(
        clean_pg_conn, schema, count=_PLAN_POPULATION, target_batch_id=batch_id
    )

    recorder = _RecordingPool(_pool(clean_jobs_app), capture_plans=True)
    result = await _lookup_batch(  # type: ignore[arg-type]  # Why: the recording proxy satisfies the acquire surface the read uses.
        recorder, render_batch_sql(schema), batch_id, timeout=5.0
    )

    assert result == BatchMembersRetained(batch_id, tier="live")
    hot_probes = [
        (sql, plan) for sql, plan in recorder.plans if f'"{schema}".jobs' in sql and "@>" in sql
    ]
    assert len(hot_probes) == 1, [sql for sql, _ in recorder.plans]
    usage = _plan_index_usage(hot_probes[0][1])
    assert not any(node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage), (
        f"hot containment probe sequential-scans jobs: {usage}"
    )
    assert any(index == "jobs_metadata_gin_idx" for _, _, index, _ in usage), (
        f"hot containment probe must use jobs_metadata_gin_idx: {usage}"
    )


async def test_archive_plan_uses_archive_batch_id_index(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    schema = _schema(clean_jobs_app)
    batch_id = new_uuid()
    await _seed_archive_population(
        clean_pg_conn, schema, count=_PLAN_POPULATION, target_batch_id=batch_id
    )

    recorder = _RecordingPool(_pool(clean_jobs_app), capture_plans=True)
    result = await _lookup_batch(  # type: ignore[arg-type]  # Why: the recording proxy satisfies the acquire surface the read uses.
        recorder, render_batch_sql(schema), batch_id, timeout=5.0
    )

    assert result == BatchMembersRetained(batch_id, tier="archive")
    archive_probes = [
        (sql, plan) for sql, plan in recorder.plans if f'"{schema}".jobs_archive' in sql
    ]
    assert len(archive_probes) == 1, [sql for sql, _ in recorder.plans]
    usage = _plan_index_usage(archive_probes[0][1])
    assert not any(
        node == "Seq Scan" and relation == "jobs_archive" for node, relation, _, _ in usage
    ), f"archive probe sequential-scans jobs_archive: {usage}"
    assert any(
        node in ("Index Scan", "Index Only Scan")
        and relation == "jobs_archive"
        and index == "jobs_archive_batch_id_idx"
        for node, relation, index, _ in usage
    ), f"archive probe must use jobs_archive_batch_id_idx: {usage}"


async def test_archive_read_tolerates_malformed_legacy_batch_ids(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    schema = _schema(clean_jobs_app)
    backend = clean_jobs_app.backend
    now = datetime.now(UTC)

    for bad_value in ("not-a-uuid", "z" * 4096):
        args = make_enqueue_args(
            actor="test_actor",
            queue="default",
            scheduled_at=now - timedelta(seconds=1),
            metadata={"batch_id": bad_value},
        )
        await backend.enqueue(args)
        await _finish_member(backend, args.id)

    assert await _archive_pg(clean_pg_conn, schema) == 2
    missing = new_uuid()

    assert await backend.lookup_batch(missing) == BatchNotRetained(missing)


async def test_statement_timeout_propagates_instead_of_not_retained(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)
    pool = _pool(clean_jobs_app)
    missing = new_uuid()

    async with pool.acquire() as holder:
        async with pool.acquire():
            pass
        async with holder.transaction():
            await holder.execute(f'LOCK TABLE "{schema}".batches IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(asyncpg.QueryCanceledError):
                await backend.lookup_batch(missing, timeout=0.1)

    assert await backend.lookup_batch(missing, timeout=5.0) == BatchNotRetained(missing)


async def test_external_cancellation_propagates_instead_of_not_retained(
    clean_jobs_app: JobsApp,
) -> None:
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)
    pool = _pool(clean_jobs_app)
    missing = new_uuid()

    async with pool.acquire() as holder:
        async with pool.acquire():
            pass
        async with holder.transaction():
            await holder.execute(f'LOCK TABLE "{schema}".batches IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.1):
                    await backend.lookup_batch(missing, timeout=30.0)

    assert await backend.lookup_batch(missing, timeout=5.0) == BatchNotRetained(missing)


class _Payload(BaseModel):
    marker: str = ""


@actor(name="test_actor", queue="default")
async def _lookup_actor(payload: _Payload) -> None:
    pass


def _item(marker: str) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_lookup_actor, payload=_Payload(marker=marker))


async def test_assembled_managed_batch_lifecycle_through_client_and_taskq(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A managed batch read through real JobsClient and TaskQ across its life."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)
    client = JobsClient(backend)
    batch_id = new_uuid()

    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as taskq:
        handle = await taskq.enqueue_batch(
            [_item("managed")],
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(1),
        )
        member_id = handle.item_handles[0].job_id

        live = await client.lookup_batch(batch_id, timeout=2.0)
        assert isinstance(live, BatchFound)
        assert live.row.status == "active"
        assert await taskq.lookup_batch(batch_id, timeout=2.0) == live
        assert await client.get_batch(batch_id) == live.row
        hot_row = await client.get_row(member_id)
        assert hot_row is not None and hot_row.archived is False

        await _finish_member(backend, member_id)
        await backend.complete_batch(batch_id)
        completed = await taskq.lookup_batch(batch_id)
        assert isinstance(completed, BatchFound)
        assert completed.row.status == "complete"
        assert await client.lookup_batch(batch_id) == completed
        assert await client.get_batch(batch_id) == completed.row
        completion = await wait_for_batch(
            clean_pg_conn,
            batch_id,
            schema=schema,
            snooze_via_exception=False,
        )
        assert (completion.total, completion.succeeded, completion.is_complete) == (1, 1, True)

        assert await _archive_pg(clean_pg_conn, schema) == 1
        archived_row = await client.get_batch(batch_id)
        assert archived_row is not None and archived_row.status == "complete"
        assert await taskq.lookup_batch(batch_id) == BatchFound(archived_row)
        archived_member = await taskq.get_row(member_id)
        assert archived_member is not None and archived_member.archived is True

        assert await backend.prune_old_batches(cutoff=datetime.now(UTC) + timedelta(days=1)) == 1
        retained = await taskq.lookup_batch(batch_id)
        assert retained == BatchMembersRetained(batch_id, tier="archive")
        assert await client.lookup_batch(batch_id) == retained
        assert await client.get_batch(batch_id) is None

        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs_archive '
            "SET expire_at = statement_timestamp() - interval '1 day' WHERE id = $1",
            member_id,
        )
        expired = await archive_expiry_sweep(clean_pg_conn, schema=schema)
        assert expired.total_deleted == 1
        assert await client.get_row(member_id) is None
        assert await client.lookup_batch(batch_id) == BatchNotRetained(batch_id)
        assert await taskq.lookup_batch(batch_id) == BatchNotRetained(batch_id)
        assert await client.get_batch(batch_id) is None

        missing = new_uuid()
        assert await taskq.lookup_batch(missing) == BatchNotRetained(missing)
        assert await client.lookup_batch(missing) == BatchNotRetained(missing)
        assert await client.get_batch(missing) is None
        assert await client.get_row(missing) is None

        with pytest.raises(ValueError):
            await client.lookup_batch(batch_id, timeout=0)
        with pytest.raises(ValueError):
            await taskq.lookup_batch(batch_id, timeout=0)


async def test_assembled_plain_batch_lifecycle_through_client_and_taskq(
    clean_jobs_app: JobsApp,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A plain batch never writes a row, so lookup distinguishes its tiers."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)
    client = JobsClient(backend)
    batch_id = new_uuid()

    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as taskq:
        handle = await taskq.enqueue_batch([_item("plain")], batch_id=batch_id)
        member_id = handle.item_handles[0].job_id

        assert await client.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")
        assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")
        assert await client.get_batch(batch_id) is None
        hot_row = await client.get_row(member_id)
        assert hot_row is not None and hot_row.archived is False

        await _finish_member(backend, member_id)
        completion = await wait_for_batch(
            clean_pg_conn,
            batch_id,
            schema=schema,
            snooze_via_exception=False,
        )
        assert (completion.total, completion.succeeded, completion.is_complete) == (1, 1, True)
        assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")
        assert await client.get_batch(batch_id) is None

        assert await _archive_pg(clean_pg_conn, schema) == 1
        assert await client.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")
        assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")
        assert await client.get_batch(batch_id) is None
        archived_member = await taskq.get_row(member_id)
        assert archived_member is not None and archived_member.archived is True

        assert await backend.prune_old_batches(cutoff=datetime.now(UTC) + timedelta(days=1)) == 0
        assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")

        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs_archive '
            "SET expire_at = statement_timestamp() - interval '1 day' WHERE id = $1",
            member_id,
        )
        expired = await archive_expiry_sweep(clean_pg_conn, schema=schema)
        assert expired.total_deleted == 1
        assert await client.lookup_batch(batch_id) == BatchNotRetained(batch_id)
        assert await taskq.get_row(member_id) is None

        missing = new_uuid()
        assert await client.lookup_batch(missing) == BatchNotRetained(missing)
        assert await taskq.lookup_batch(missing) == BatchNotRetained(missing)
        with pytest.raises(EmptyBatchError):
            await wait_for_batch(clean_pg_conn, missing, schema=schema)


async def test_jobs_client_lookup_batch_translates_a_missing_schema(pg_dsn: str) -> None:
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="bl_lookup") as app:
        schema = _schema(app)
        async with _pool(app).acquire() as conn:
            await conn.execute(f'DROP TABLE "{schema}".batches CASCADE')

        with pytest.raises(asyncpg.UndefinedTableError):
            await app.backend.lookup_batch(new_uuid())

        with pytest.raises(SchemaNotMigratedError) as exc_info:
            await JobsClient(app.backend).lookup_batch(new_uuid())

    assert isinstance(exc_info.value.__cause__, asyncpg.UndefinedTableError)
