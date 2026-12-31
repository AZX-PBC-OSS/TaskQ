"""Moving an actor between queues is one coordinated operator action,
and worker boot stays consistent at every intermediate state of the rolling
deploy that ships the matching ``@actor(queue=...)`` literal.

The failure mode these pins replace: a move of four coordinated writes -
the ``@actor`` literal, the stored ``actor_config.queue`` row, the worker's
consumed-queue set, and the ``queues`` row for the target - and the first pair
was fail-closed: whichever order the operator picked, one side of a rolling
deploy could not boot (``ActorConfigDriftList`` from ``sync_actor_config``)
until the other write landed, while the stranding half (a queue nobody
consumes, a missing ``queues`` row degrading round_robin to strict_fifo) was
silent. The move therefore is:

* one operator action in three steps - the source queue's ``queues`` row
  (mode + max_concurrent + paused_at) is carried to the target when the target
  has none, then the actor's pending/scheduled backlog is rewritten onto the
  target queue as bounded committed batches (the deregister force-drain
  doctrine: windowed CTE, per-batch statement_timeout, termination on the
  window count), then one final transaction locks the assignment row and flips
  the stored assignment. The carry lands before the batches so no moved row is
  claimable under a configuration the target has not inherited, pause
  included, and the move holds the target queue's move slot from the carry to
  the flip so a concurrent queue purge cannot delete that inherited
  configuration mid-move. Running jobs are untouched: their queue is inert once claimed. The
  flip lands last so a crash mid-drain re-runs cleanly (the drain's queue
  predicate skips rows earlier batches moved);
* boot semantics that hold across the window - the stored queue is the
  operator-owned assignment once a row exists (a differing literal logs
  ``actor-config-queue-override`` and boots; the startup UPSERT never
  rewrites the stored queue), so old-literal and new-literal workers both boot
  at every intermediate state. Metadata stays fail-closed: no operator surface
  moves it, so a mismatch there is always a bug.

Unit tier uses a fake connection; integration tier runs against a real
migrated schema (``module_pg_schema``) through the production enqueue and
dispatch paths.
"""

# ruff: noqa: S608  # Why: schema is fixture-derived (module_pg_schema), not user input; values are $-bound.

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import asyncpg
import pytest
import structlog
import structlog.types
import typer
from typer.testing import CliRunner

from taskq._advisory import (
    AdvisoryUnlockResult,
    _compensate_abandoned_session_acquire,  # pyright: ignore[reportPrivateUsage]  # Why: the terminal fail-safe is exercised directly.
)
from taskq._close import CLOSE_TIMEOUT_SECS
from taskq._ids import new_job_id, new_uuid
from taskq.actor_config import ActorConfig
from taskq.actor_config_ops import (
    _MOVE_BACKLOG_BATCH_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the drain's own statement is the oracle for per-batch cost; a copy here would drift from the shipped one.
    _MOVE_VERIFY_SESSION_LOCK_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the flip's own proof is the oracle for held-key ownership; a copy here would drift from the shipped one.
    ActorQueueMoveResult,
    deregister_actor,
    move_actor_queue,
)
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL
from taskq.backend._dispatch_sql import dispatch_batch as dispatch_batch_sql
from taskq.backend._protocol import EnqueueArgs
from taskq.backend._sql_templates import render
from taskq.cli import app
from taskq.exceptions import ActorConfigDriftList, ActorNotFoundError, QueueRetiringError
from taskq.queue_retirement import actor_queue_move_lock_key, actor_queue_move_target_lock_key
from taskq.testing.assertions import plain_cli_output, wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.queue_ops import (
    set_queue_max_concurrent,
    set_queue_max_concurrent_per_key,
    set_queue_mode,
    set_queue_paused,
    set_queue_retiring,
)
from taskq.worker.startup import sync_actor_config
from taskq.workflows import retry_workflow_node

from ._pg_locks import wait_for_lock_waiter
from ._wf_fixtures import seed_flow
from .test_rt_cron_harness import cron_settings, make_backend

runner = CliRunner()


@contextlib.asynccontextmanager
async def _direct_conn(dsn: str) -> AsyncGenerator[asyncpg.Connection, None]:
    """Open a dedicated direct connection for an out-of-transaction move."""
    conn = await asyncpg.connect(dsn)
    try:
        yield conn
    finally:
        if not conn.is_closed():
            await conn.close()


_LEASE = timedelta(seconds=30)
_OLD_QUEUE = "tqm_old"
_NEW_QUEUE = "tqm_new"
_ACTOR = "tqm_actor"
_OTHER_ACTOR = "tqm_other"
# A fixed past instant for due rows, and a genuinely future one for the
# scheduled row - enqueue stamps 'scheduled' only when the delay from the
# server clock is positive, so a "future" date in the past would silently
# produce another pending row.
_DUE = datetime(2020, 1, 1, tzinfo=UTC)
_FUTURE = datetime.now(UTC) + timedelta(hours=1)


# ═══════════════════════════════════════════════════════════════════════════════
# Unit tier (fake connection): boot consistency across the move window
# ═══════════════════════════════════════════════════════════════════════════════


@dataclass
class _FakeRecord:
    """Record-like double supporting dict-style access, as ``ConnLike`` reads it."""

    _fields: dict[str, object] = field(default_factory=dict[str, object])

    def __getitem__(self, key: str) -> object:
        return self._fields[key]


class _FakeConn:
    """Test double for ``asyncpg.Connection`` recording SELECT/UPSERT calls."""

    def __init__(
        self,
        *,
        batch_error: BaseException | None = None,
        batch_error_after: int = 0,
    ) -> None:
        self._select_rows: list[_FakeRecord] = []
        self.execute_calls: list[tuple[str, list[Any]]] = []
        self.batch_error = batch_error
        self.batch_error_after = batch_error_after
        self.batch_attempts = 0
        # Session advisory holds per lock key, the real server's reentrant
        # count: each acquire (try, exclusive or shared) adds one hold, each
        # unlock pops one, so the teardown of a move holding two locks
        # releases both with clean verdicts instead of fabricating not_held.
        self._session_lock_holds: dict[str, int] = {}

    def set_select_rows(self, rows: list[_FakeRecord]) -> None:
        self._select_rows = list(rows)

    async def fetch(self, query: str, *params: Any) -> list[_FakeRecord]:
        if "current_setting('statement_timeout')" in query:
            return [
                _FakeRecord(
                    {
                        "prev_statement_timeout": "0",
                        "prev_transaction_timeout": "0",
                        "prev_transaction_timeout_ms": 0,
                        "applied_statement_timeout_ms": 1750,
                    }
                )
            ]
        if query.lstrip().startswith("INSERT"):
            # The upsert, whose RETURNING reports one row per registered
            # actor. Recorded in ``execute_calls`` - "the upsert statements
            # this boot ran" - and classified against the rows this double
            # was told already exist, as the real ``OLD.actor IS NULL`` is.
            self.execute_calls.append((query, list(params)))
            known = {row["actor"] for row in self._select_rows}
            return [
                _FakeRecord({"created": actor not in known, "actor": actor}) for actor in params[0]
            ]
        if "SELECT name, retiring_at FROM" in query:
            # The retirement check reads queues, not the actor_config rows
            # this double was seeded with. No stored queue is retiring in
            # these boot-consistency cases.
            return []
        if "SELECT DISTINCT queue" in query:
            return [_FakeRecord({"queue": _OLD_QUEUE})]
        return list(self._select_rows)

    async def fetchval(self, query: str, *params: Any) -> object:
        if "transaction_isolation" in query:
            # Every unit-tier boot here runs READ COMMITTED, the level the
            # fresh-read half of the retirement check decides by.
            return "read committed"
        if "retiring_at" in query:
            return None
        if "SELECT queue FROM" in query and "actor_config" in query:
            return _OLD_QUEUE
        if "pg_try_advisory_lock" in query:
            # Matches both the exclusive and shared try variants.
            key = str(params[0])
            self._session_lock_holds[key] = self._session_lock_holds.get(key, 0) + 1
            return True
        if "pg_advisory_unlock" in query:
            key = str(params[0])
            held = self._session_lock_holds.get(key, 0)
            if held > 0:
                self._session_lock_holds[key] = held - 1
                return True
            return False
        if "SELECT count(*)" in query:
            return 0
        raise AssertionError(f"unexpected fetchval: {query}")

    async def fetchrow(self, query: str, *params: Any) -> _FakeRecord:
        assert "WITH matching AS MATERIALIZED" in query
        self.batch_attempts += 1
        if self.batch_error is not None and self.batch_attempts > self.batch_error_after:
            raise self.batch_error
        return _FakeRecord({"matched_count": 1, "moved_count": 1})

    async def execute(self, query: str, *params: Any) -> str:
        self.execute_calls.append((query, list(params)))
        if "INSERT INTO" in query and ".queues" in query:
            return "INSERT 0"
        return "OK"

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False


class _FakeTransaction:
    def __init__(self) -> None:
        self._entered = False

    async def start(self) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...

    async def __aenter__(self) -> _FakeTransaction:
        self._entered = True
        return self

    async def __aexit__(self, *args: object) -> None:
        if not self._entered:
            raise RuntimeError("transaction exited without entering")


def _stored_row(
    actor: str, *, queue: str, metadata: dict[str, object] | None = None
) -> _FakeRecord:
    # The columns sync_actor_config's SELECT reads: the pre-retry-contract
    # shape plus the code-owned max_attempts/retry_kind and
    # default_priority/actor_tags families. These match the registered
    # defaults (3/'transient', undeclared) so these boots stay quiet and each
    # pin keeps its focus on the queue-assignment semantics.
    return _FakeRecord(
        {
            "actor": actor,
            "max_concurrent": None,
            "max_pending": None,
            "queue": queue,
            "result_ttl": None,
            "metadata": json.dumps(metadata if metadata is not None else {}),
            "max_attempts": 3,
            "retry_kind": "transient",
            "default_priority": None,
            "actor_tags": None,
        }
    )


def _config(actor: str, *, queue: str, metadata: dict[str, object] | None = None) -> ActorConfig:
    return ActorConfig(
        actor=actor,
        max_concurrent=None,
        max_pending=None,
        queue=queue,
        result_ttl=None,
        metadata=metadata if metadata is not None else {},
    )


async def test_mid_transition_boot_succeeds_and_preserves_assignment() -> None:
    """The mid-transition state - stored row already moved to the new queue,
    worker still carrying the OLD code literal - must boot, and its startup
    UPSERT must not flip the stored assignment back. This exact state
    must not raise ``ActorConfigDriftList`` and refuse boot."""
    fake_conn = _FakeConn()
    fake_conn.set_select_rows([_stored_row(_ACTOR, queue=_NEW_QUEUE)])

    with structlog.testing.capture_logs() as logs:
        await sync_actor_config(
            fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double; real asyncpg.Connection subtyping would need protocol-level mocking
            [_config(_ACTOR, queue=_OLD_QUEUE)],
            force=False,
        )

    # Booted: the upsert ran (no refusal, no force flag needed). The
    # retirement preflight's advisory lock is a separate expected call.
    upsert_calls = [
        call for call in fake_conn.execute_calls if call[0].lstrip().startswith("INSERT")
    ]
    assert len(upsert_calls) == 1
    # The assignment is preserved: the conflict clause never rewrites the
    # stored queue, so a stale-literal worker cannot undo the move. (The
    # RETURNING projection's NEW.queue read-back is not a write.)
    sql, _params = upsert_calls[0]
    on_conflict = sql.split("DO UPDATE SET", 1)[1].split("RETURNING", 1)[0]
    assert "queue" not in on_conflict
    # Relocated detection: the mismatch is a named, warn-level event.
    override = [e for e in logs if e["event"] == "actor-config-queue-override"]
    assert override, "queue mismatch must be surfaced as actor-config-queue-override"
    assert override[0]["registered"] == _OLD_QUEUE
    assert override[0]["stored"] == _NEW_QUEUE


async def test_queue_only_mismatch_never_refuses_but_metadata_drift_still_does() -> None:
    """A queue mismatch alone never blocks boot (it is the move window, or a
    literal that has not followed the assignment yet). Metadata drift stays
    fail-closed - no operator surface moves metadata, so a mismatch there is
    always a bug and raises exactly as before."""
    fake_conn = _FakeConn()
    fake_conn.set_select_rows([_stored_row(_ACTOR, queue=_NEW_QUEUE)])
    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double; see above
        [_config(_ACTOR, queue=_OLD_QUEUE)],
        force=False,
    )
    upsert_calls = [
        call for call in fake_conn.execute_calls if call[0].lstrip().startswith("INSERT")
    ]
    assert len(upsert_calls) == 1

    fake_conn = _FakeConn()
    fake_conn.set_select_rows([_stored_row(_ACTOR, queue=_NEW_QUEUE, metadata={"team": "ops"})])
    with pytest.raises(ActorConfigDriftList) as exc_info:
        await sync_actor_config(
            fake_conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double; see above
            [_config(_ACTOR, queue=_OLD_QUEUE, metadata={"team": "platform"})],
            force=False,
        )
    assert {d.field for d in exc_info.value.drifts} == {"metadata"}


# ═══════════════════════════════════════════════════════════════════════════════
# Integration tier (real migrated schema): the one-step move
# ═══════════════════════════════════════════════════════════════════════════════


async def _enqueue(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    count: int = 1,
    scheduled_at: datetime = _DUE,
    queue_override: str | None = None,
) -> None:
    """Enqueue due (or scheduled) jobs through the production path, pool-free."""
    settings = cron_settings(schema)
    backend = make_backend(settings)
    args = [
        EnqueueArgs(
            id=new_job_id(),
            actor=actor,
            queue=queue,
            queue_override=queue_override,
            payload={"probe": actor},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=scheduled_at,
        )
        for _ in range(count)
    ]
    await backend.enqueue_batch(args, connection=conn)


async def _enqueue_one(conn: asyncpg.Connection, schema: str, *, actor: str, queue: str) -> object:
    """Enqueue a single due job through the production path, returning its id."""
    settings = cron_settings(schema)
    backend = make_backend(settings)
    job_id = new_job_id()
    await backend.enqueue_batch(
        [
            EnqueueArgs(
                id=job_id,
                actor=actor,
                queue=queue,
                payload={"probe": actor},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_DUE,
            )
        ],
        connection=conn,
    )
    return job_id


async def _dispatch(
    conn: asyncpg.Connection, schema: str, queues: list[str], limit_n: int
) -> list[asyncpg.Record]:
    """One dispatch batch via the narrowest entry point: the SQL helper."""
    return await dispatch_batch_sql(
        conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=queues,
        limit_n=limit_n,
        worker_id=new_uuid(),
        lock_lease=_LEASE,
    )


async def _count_jobs(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    status: str,
) -> int:
    total: object = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1 AND queue = $2 AND status::text = $3',
        actor,
        queue,
        status,
    )
    return int(total or 0)


def _plan_buffers(node: dict[str, Any]) -> int:
    """Total shared buffers hit+read across a JSON EXPLAIN plan tree.

    Buffers track the rows a statement actually visited, so they expose a
    batch re-walking already-moved rows without depending on machine speed.
    """
    total = int(node.get("Shared Hit Blocks", 0)) + int(node.get("Shared Read Blocks", 0))
    for child in node.get("Plans", []):
        total += _plan_buffers(child)
    return total


class TestMoveActorQueue:
    """The coordinated move and the boot window it must survive."""

    pytestmark = pytest.mark.integration

    async def test_rewrites_assignment_backlog_and_queue_row_in_one_step(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn

        # Steady state: the actor (and a neighbor) live on the old queue, whose
        # mode, caps, and pause are the dispatch config a naive move loses.
        await sync_actor_config(
            conn,
            [
                ActorConfig(actor=_ACTOR, max_concurrent=3, queue=_OLD_QUEUE),
                ActorConfig(actor=_OTHER_ACTOR, max_concurrent=None, queue=_OLD_QUEUE),
            ],
            schema=schema,
        )
        await set_queue_mode(conn, _OLD_QUEUE, "round_robin", schema=schema)
        await set_queue_max_concurrent(conn, _OLD_QUEUE, 4, schema=schema)
        await set_queue_max_concurrent_per_key(conn, _OLD_QUEUE, 2, schema=schema)

        # 3 due + 1 scheduled for the actor; one due job is claimed (running)
        # before the neighbor's job exists, so the claim is deterministic.
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=3)
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1, scheduled_at=_FUTURE)
        claimed = await _dispatch(conn, schema, [_OLD_QUEUE], 1)
        assert len(claimed) == 1 and claimed[0]["actor"] == _ACTOR
        await _enqueue(conn, schema, actor=_OTHER_ACTOR, queue=_OLD_QUEUE, count=1)
        paused = await set_queue_paused(conn, _OLD_QUEUE, True, schema=schema)
        assert paused.paused_at is not None

        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)

        assert result.actor == _ACTOR
        assert result.from_queue == _OLD_QUEUE
        assert result.to_queue == _NEW_QUEUE
        assert result.jobs_moved == 3  # 2 pending + 1 scheduled
        assert result.running_jobs_left == 1
        assert result.queues_row_carried is True

        # The assignment moved; capacity survives untouched.
        row = await conn.fetchrow(
            f'SELECT queue, max_concurrent FROM "{schema}".actor_config WHERE actor = $1',
            _ACTOR,
        )
        assert row is not None
        assert row["queue"] == _NEW_QUEUE
        assert row["max_concurrent"] == 3

        # The backlog followed: pending and scheduled rows now sit on the new
        # queue; the claimed (running) job did not; the neighbor's job did not.
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 2
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="scheduled") == 1
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="running") == 1
        )
        assert (
            await _count_jobs(conn, schema, actor=_OTHER_ACTOR, queue=_OLD_QUEUE, status="pending")
            == 1
        )
        assert (
            await _count_jobs(conn, schema, actor=_OTHER_ACTOR, queue=_NEW_QUEUE, status="pending")
            == 0
        )

        # The target queue inherited the source queue's whole dispatch config,
        # the per-partition budget included; the source row itself is untouched
        # (the neighbor still lives there). In particular, moving a paused actor
        # must not silently resume its work, and losing the per-partition cap
        # would silently uncap every tenant of the destination.
        new_q = await conn.fetchrow(
            f"SELECT mode, max_concurrent, paused_at, max_concurrent_per_key "
            f'FROM "{schema}".queues WHERE name = $1',
            _NEW_QUEUE,
        )
        assert new_q is not None
        assert new_q["mode"] == "round_robin"
        assert new_q["max_concurrent"] == 4
        assert new_q["max_concurrent_per_key"] == 2
        assert new_q["paused_at"] == paused.paused_at
        old_q = await conn.fetchrow(
            f"SELECT mode, max_concurrent, paused_at, max_concurrent_per_key "
            f'FROM "{schema}".queues WHERE name = $1',
            _OLD_QUEUE,
        )
        assert old_q is not None
        assert old_q["mode"] == "round_robin"
        assert old_q["max_concurrent"] == 4
        assert old_q["max_concurrent_per_key"] == 2
        assert old_q["paused_at"] == paused.paused_at
        assert await _dispatch(conn, schema, [_NEW_QUEUE], 10) == []

    async def test_paused_source_gates_target_before_the_first_move_batch_commits(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A committed drain batch must not become claimable before the pause carry.

        The drain commits before the final assignment flip, so a target-queue
        worker polling in between sees moved rows on a queue whose
        configuration has not been decided yet. Holding the assignment row's
        lock on another connection parks the move exactly there: the drain has
        committed and the flip is waiting.
        """
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=3)
        paused = await set_queue_paused(clean_pg_conn, _OLD_QUEUE, True, schema=schema)

        async def backlog_reached_target() -> bool:
            """The drain commits before the flip, so its rows appearing is that boundary."""
            return (
                await _count_jobs(
                    clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
                )
                >= 3
            )

        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await blocker.execute("BEGIN")
            await blocker.execute(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1 FOR UPDATE',
                _ACTOR,
            )
            async with _direct_conn(module_pg_schema.pg_dsn) as move_conn:
                move_task = asyncio.create_task(
                    move_actor_queue(move_conn, _ACTOR, _NEW_QUEUE, schema=schema)
                )
                try:
                    await wait_for_condition(
                        backlog_reached_target,
                        description="the drain to publish the actor's backlog on the target",
                    )
                    claimed = await _dispatch(clean_pg_conn, schema, [_NEW_QUEUE], 10)
                    assert claimed == [], (
                        "a committed move batch claimed through the target before "
                        "that queue inherited the source's pause"
                    )
                finally:
                    await blocker.execute("ROLLBACK")
                    async with asyncio.timeout(10):
                        result = await move_task

            assert result.jobs_moved == 3
            assert result.queues_row_carried is True
            target = await clean_pg_conn.fetchrow(
                f'SELECT paused_at FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
            )
            assert target is not None
            assert target["paused_at"] == paused.paused_at
        finally:
            await blocker.close()

    async def test_concurrent_target_owner_deregistration_cannot_purge_the_carried_pause(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A carried target row must survive until the assignment flip protects it.

        Before the flip, the moving actor still names the source queue. The
        target's previous owner can deregister with queue purging enabled, so
        the move and deregistration must serialize in a way that preserves the
        configuration the already-published drain batches rely on: the move
        holds the target queue's move slot from its carry to its flip, and the
        purge piece refuses while it does, reporting queue_purged=False while
        the deregistration itself completes.
        """
        schema = module_pg_schema.schema_name
        target_owner = "tqm_target_owner"
        await sync_actor_config(
            clean_pg_conn,
            [
                ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE),
                ActorConfig(actor=target_owner, max_concurrent=None, queue=_NEW_QUEUE),
            ],
            schema=schema,
        )
        paused = await set_queue_paused(clean_pg_conn, _OLD_QUEUE, True, schema=schema)
        assert paused.paused_at is not None
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)
        job_id = await clean_pg_conn.fetchval(
            f'SELECT id FROM "{schema}".jobs WHERE actor = $1', _ACTOR
        )

        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        move_task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            await blocker.execute("BEGIN")
            await blocker.execute(
                f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE', job_id
            )
            async with _direct_conn(module_pg_schema.pg_dsn) as move_conn:
                move_task = asyncio.create_task(
                    move_actor_queue(
                        move_conn,
                        _ACTOR,
                        _NEW_QUEUE,
                        schema=schema,
                        statement_timeout_ms=10_000,
                    )
                )
                await wait_for_lock_waiter(
                    blocker,
                    query_fragment=["WITH matching AS MATERIALIZED", "SET queue = $3"],
                    schema=schema,
                    timeout_s=10.0,
                )
                carried = await clean_pg_conn.fetchrow(
                    f'SELECT paused_at FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
                )
                assert carried is not None and carried["paused_at"] == paused.paused_at, (
                    "setup: the carry must commit before the drain blocks"
                )

                deregistered = await deregister_actor(
                    clean_pg_conn, target_owner, purge_queue=True, schema=schema
                )
                assert deregistered.actor_config_deleted is True, (
                    "setup: the deregistration itself completes while the move runs"
                )
                assert deregistered.queue_purged is False, (
                    "setup: the concurrent purge must refuse the carried target row"
                )
                assert (
                    await clean_pg_conn.fetchrow(
                        f'SELECT paused_at FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
                    )
                    is not None
                ), "setup: the carried target row must still stand mid-move"

                await blocker.execute("ROLLBACK")
                result = await asyncio.wait_for(move_task, timeout=15.0)
        finally:
            if move_task is not None and not move_task.done():
                move_task.cancel()
                with contextlib.suppress(BaseException):
                    await move_task
            if blocker.is_in_transaction():
                await blocker.execute("ROLLBACK")
            await blocker.close()

        assert result.queues_row_carried is True
        target = await clean_pg_conn.fetchrow(
            f'SELECT paused_at FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
        )
        assert target is not None, "the concurrent purge deleted the carried target row"
        assert target["paused_at"] == paused.paused_at
        assert await _dispatch(clean_pg_conn, schema, [_NEW_QUEUE], 1) == []

    async def test_mid_transition_boots_both_sides_and_strays_drain(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """The rolling-deploy window end to end: after the move, a worker with
        the OLD literal boots without refusing (and without undoing the
        assignment), a worker with the NEW literal boots, and the moved
        backlog drains through the NEW queue's consumers."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn

        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=3)

        await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)

        # Old-literal worker boots mid-window - unguarded: ActorConfigDriftList.
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        # New-literal worker boots.
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_NEW_QUEUE)],
            schema=schema,
        )
        # Neither boot undid the assignment.
        stored: object = await conn.fetchval(
            f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
        )
        assert stored == _NEW_QUEUE

        # Old-queue strays drain: a consumer of only the new queue claims the
        # whole moved backlog.
        claimed = await _dispatch(conn, schema, [_NEW_QUEUE], 10)
        assert len(claimed) == 3
        assert all(r["actor"] == _ACTOR for r in claimed)
        assert all(r["queue"] == _NEW_QUEUE for r in claimed)

    async def test_refusals(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn

        with pytest.raises(ActorNotFoundError):
            await move_actor_queue(conn, "tqm_ghost", _NEW_QUEUE, schema=schema)

        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        # A move onto the queue the actor already occupies is a no-op the
        # operator must be told about, not silently executed.
        with pytest.raises(ValueError, match="already"):
            await move_actor_queue(conn, _ACTOR, _OLD_QUEUE, schema=schema)
        # Queue names follow the same rule every producer follows.
        with pytest.raises(ValueError):
            await move_actor_queue(conn, _ACTOR, "bad:name", schema=schema)

    async def test_never_clobbers_an_existing_target_queue_row(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A configured target queue stands: the carry is fill-in for an
        unconfigured target, never an overwrite of the operator's own setup."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn

        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await set_queue_mode(conn, _OLD_QUEUE, "round_robin", schema=schema)
        await set_queue_max_concurrent(conn, _OLD_QUEUE, 4, schema=schema)
        # The target is deliberately configured differently.
        await set_queue_mode(conn, _NEW_QUEUE, "strict_fifo", schema=schema)
        await set_queue_max_concurrent(conn, _NEW_QUEUE, 9, schema=schema)

        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)

        assert result.queues_row_carried is False
        new_q = await conn.fetchrow(
            f"SELECT mode, max_concurrent, max_concurrent_per_key "
            f'FROM "{schema}".queues WHERE name = $1',
            _NEW_QUEUE,
        )
        assert new_q is not None
        assert new_q["mode"] == "strict_fifo"
        assert new_q["max_concurrent"] == 9
        # The source's per-partition budget is not carried over a configured
        # target either: strict FIFO cannot hold one at all.
        assert new_q["max_concurrent_per_key"] is None

    async def test_retry_of_never_claimed_job_is_claimable_on_the_actors_current_queue(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A job terminalized before it was ever claimed, then retried by an
        operator after the actor moved, must still reach a consumer of the
        actor's CURRENT queue.

        An operator retry is a re-pended tail, not a producer placement: the
        row keeps its original queue label as an audit trail, but dispatch
        routes it by the actor's stored assignment. Operators are told to stop
        consuming the source queue once every producer ships the new literal,
        so a tail that routed by its stale label instead would be stranded
        permanently - pending, due, and invisible to every running consumer.
        """
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        sql = render(schema)

        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )

        # A job enqueued (and never claimed) before the move, then cancelled
        # while still pending, so started_at stays NULL.
        job_id = await _enqueue_one(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE)
        cancel_rec = await conn.fetchrow(sql.cancel_pending_scheduled, job_id)
        assert cancel_rec is not None, "setup: job must cancel while still pending"

        started_at = await conn.fetchval(
            f'SELECT started_at FROM "{schema}".jobs WHERE id = $1', job_id
        )
        assert started_at is None, "setup: job must never have been claimed"

        # The actor moves. There is no backlog to drain (the job is terminal),
        # so this only flips the assignment.
        await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)

        # The operator now runs a consumer of the new queue only, and an admin
        # retries the pre-move cancellation.
        retry_rec = await conn.fetchrow(sql.retry_job, job_id)
        assert retry_rec is not None, "retry_job must accept the terminal row"

        row = await conn.fetchrow(
            f'SELECT status, queue, started_at FROM "{schema}".jobs WHERE id = $1', job_id
        )
        assert row is not None
        assert row["status"] == "pending"

        claimed = await _dispatch(conn, schema, [_NEW_QUEUE], 10)
        claimed_ids = {r["id"] for r in claimed}
        assert job_id in claimed_ids, (
            "admin-retried never-claimed job is stranded on the retired "
            f"source queue {row['queue']!r} instead of being routed to the "
            f"actor's current assignment {_NEW_QUEUE!r}; a consumer of only "
            "the target queue never sees it"
        )

    async def test_workflow_retry_after_move_is_claimable_on_the_actors_current_queue(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_pool: asyncpg.Pool,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A workflow node retried after its actor moves must follow the new assignment."""
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor="wf", max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        flow_id = await seed_flow(conn, schema, status="failed")
        node_id = new_job_id()
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
            "step_key, metadata, fairness_key, finished_at, error_class, error_message) "
            "VALUES ($1, 'wf', $2, '{}'::jsonb, 'failed', 1, 3, 'transient', "
            "'node', $3::jsonb, $4, clock_timestamp(), 'ValueError', 'boom')",
            node_id,
            _OLD_QUEUE,
            json.dumps({"flow_id": str(flow_id)}),
            str(flow_id),
        )
        await move_actor_queue(conn, "wf", _NEW_QUEUE, schema=schema)

        assert (
            await retry_workflow_node(
                module_pg_pool,
                schema=schema,
                flow_id=flow_id,
                node_key="node",
            )
            == 1
        )
        worker_id = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, metadata) '
            "VALUES ($1, 'move-test', 1, $2, $3::jsonb)",
            worker_id,
            [_NEW_QUEUE],
            json.dumps({"workflow_execution": True}),
        )
        claimed = await dispatch_batch_sql(
            conn,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
            queues=[_NEW_QUEUE],
            limit_n=10,
            worker_id=worker_id,
            lock_lease=_LEASE,
        )
        assert {row["id"] for row in claimed} == {node_id}

    async def test_move_reports_pending_jobs_still_carrying_the_old_queue(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """The move must report how many pending jobs still carry the source
        queue label, so the operator knows what residual the retired queue's
        consumers still have to serve.

        The move deliberately does not chase every row: a stale producer keeps
        enqueueing to the source queue, and those strays stay served by the
        source queue's consumers. That trade-off is only safe if it is
        *visible* - the operator's decision of when to stop consuming the
        source queue depends on a count, not a guess. The move onto the queue
        the actor already occupies stays a refusal: it is a no-op the operator
        must be told about, and the drain is not the recovery surface for
        producer-placed strays.
        """
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn

        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)

        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)
        assert result.jobs_moved == 2

        # A stale producer, still running the old literal, places one more job
        # on the retired source queue after the flip.
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)

        rerun_refused = False
        try:
            await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)
        except ValueError:
            rerun_refused = True
        assert rerun_refused, (
            "a move onto the queue the actor already occupies must stay a "
            "refusal; the drain is not the recovery path for producer-placed "
            "strays"
        )

        # The residual the operator must plan for is reported, not inferred.
        residual = getattr(result, "pending_jobs_on_old_queue", None)
        assert residual is not None, (
            "ActorQueueMoveResult must report how many pending jobs still "
            "carry the source queue label; without it the operator has no "
            "supported way to know when the retired queue can stop being "
            "consumed"
        )

    async def test_drain_batch_cost_does_not_grow_as_the_backlog_moves(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """Each drain batch costs the same whether it is the first batch of the
        backlog or the last, so total drain time is linear in the backlog and
        not quadratic.

        The drain re-selects "the next ``batch_size`` of this actor's rows
        still carrying the source queue" on every pass. If the plan fixes only
        one of ``actor``/``queue`` in an index condition and leaves the other
        as a post-scan filter, every later batch re-walks the population that
        earlier batches already rewrote onto the target: batch N pays for the
        (N-1) * batch_size rows already moved. Operationally that is the
        difference between a routine queue move and a drain that keeps blowing
        its own per-batch statement timeout the deeper the backlog gets - and
        it only shows up on the backlogs large enough that an operator most
        needs the command to work.

        Measured as buffers touched, which tracks rows actually visited rather
        than wall clock, so the pin does not turn into a timing flake.
        """
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        batch_size = 20
        total = batch_size * 10

        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=total)
        await conn.execute(f'ANALYZE "{schema}".jobs')

        drain_sql = _MOVE_BACKLOG_BATCH_SQL.format(schema=schema)
        per_batch_buffers: list[int] = []
        while True:
            plan_rows = await conn.fetch(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {drain_sql}",
                _ACTOR,
                _OLD_QUEUE,
                _NEW_QUEUE,
                batch_size,
            )
            plan = json.loads(plan_rows[0][0])[0]["Plan"]
            per_batch_buffers.append(_plan_buffers(plan))
            remaining = await _count_jobs(
                conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending"
            )
            if remaining == 0:
                break

        assert len(per_batch_buffers) >= 5, (
            f"expected the backlog to drain over several batches; got "
            f"{len(per_batch_buffers)} batches for {total} rows at "
            f"batch_size={batch_size}"
        )
        first, last = per_batch_buffers[0], per_batch_buffers[-1]
        assert last <= first * 3, (
            "the last drain batch touched far more buffers than the first, so "
            "each batch is re-walking the part of the backlog earlier batches "
            "already moved onto the target queue - the quadratic-drain "
            f"mechanism. Buffers per batch: {per_batch_buffers!r}"
        )

    async def test_large_backlog_drains_completely_under_the_per_batch_deadline(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A backlog far larger than one batch drains to completion without any
        batch hitting its own statement timeout, and every pending and
        scheduled row ends up on the target queue.

        The per-batch deadline is a safety net against a single pathological
        statement, not a ceiling on how much backlog the command can handle:
        the bound belongs to the batch, and the loop keeps going. An operator
        moving a deep queue must get one completed move, not a cancelled
        statement that strands half the backlog on a queue they were told to
        stop consuming.
        """
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        total = 400
        scheduled = 25

        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=total)
        await _enqueue(
            conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=scheduled, scheduled_at=_FUTURE
        )
        # A neighbour on the same source queue: the drain predicate is scoped
        # to the moving actor, so these must be left exactly where they are.
        await _enqueue(conn, schema, actor=_OTHER_ACTOR, queue=_OLD_QUEUE, count=10)

        result = await move_actor_queue(
            conn, _ACTOR, _NEW_QUEUE, schema=schema, batch_size=25, statement_timeout_ms=5_000
        )

        assert result.jobs_moved == total + scheduled
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 0
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="scheduled") == 0
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending")
            == total
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="scheduled")
            == scheduled
        )
        assert (
            await _count_jobs(conn, schema, actor=_OTHER_ACTOR, queue=_OLD_QUEUE, status="pending")
            == 10
        )
        assert (
            await conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == _NEW_QUEUE
        )


async def test_cancellation_logs_committed_progress_and_reraises() -> None:
    conn = _FakeConn(batch_error=asyncio.CancelledError(), batch_error_after=1)

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(asyncio.CancelledError),
    ):
        await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, batch_size=1)

    aborts = [e for e in logs if e["event"] == "actor-queue-move-aborted"]
    assert len(aborts) == 1
    assert aborts[0]["jobs_moved"] == 1
    assert aborts[0]["error_class"] == "CancelledError"


# ═══════════════════════════════════════════════════════════════════════════════
# CLI tier: `taskq actor-config move-queue ACTOR NEW_QUEUE`
# ═══════════════════════════════════════════════════════════════════════════════


def _patch_move(
    monkeypatch: pytest.MonkeyPatch, result: Any = None, exc: BaseException | None = None
) -> None:
    """Fake the move at the taskq.cli boundary, the diff tests' pattern."""

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        class _FakeConn:
            async def close(self) -> None: ...

        return _FakeConn()

    async def fake_move(conn: Any, actor: str, new_queue: str, **kwargs: Any) -> Any:
        if exc is not None:
            raise exc
        return result

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.move_actor_queue", fake_move, raising=False)


def test_cli_move_queue_reports_result(monkeypatch: pytest.MonkeyPatch) -> None:
    moved = ActorQueueMoveResult(
        actor=_ACTOR,
        from_queue=_OLD_QUEUE,
        to_queue=_NEW_QUEUE,
        jobs_moved=3,
        running_jobs_left=1,
        queues_row_carried=True,
    )
    _patch_move(monkeypatch, result=moved)

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _NEW_QUEUE])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "tqm_old" in plain_cli_output(result.output)
    assert "tqm_new" in plain_cli_output(result.output)
    assert "jobs_moved=3" in plain_cli_output(result.output)
    # The irreducible producer-side residual the operator must plan for.
    assert "tqm_old" in plain_cli_output(result.stderr)


def test_cli_move_queue_reports_override_residual_and_next_steps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    moved = ActorQueueMoveResult(
        actor=_ACTOR,
        from_queue=_OLD_QUEUE,
        to_queue=_NEW_QUEUE,
        jobs_moved=2,
        running_jobs_left=1,
        queues_row_carried=True,
        override_jobs_on_old_queue=3,
    )
    _patch_move(monkeypatch, result=moved)

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _NEW_QUEUE])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "override_jobs_on_old_queue=3" in plain_cli_output(result.stdout)
    stderr = plain_cli_output(result.stderr)
    assert "3 job(s) carry a durable queue override pinned to 'tqm_old'" in stderr
    assert "taskq queues retarget-overrides --from tqm_old --to NEW" in stderr
    assert "taskq queues retirement-status tqm_old" in stderr


def test_cli_move_queue_unknown_actor_exit_3(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_move(monkeypatch, exc=ActorNotFoundError("tqm_ghost"))

    result = runner.invoke(app, ["actor-config", "move-queue", "tqm_ghost", _NEW_QUEUE])

    assert result.exit_code == 3


def test_cli_move_queue_retiring_target_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_move(monkeypatch, exc=QueueRetiringError(_NEW_QUEUE))

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _NEW_QUEUE])

    assert result.exit_code == 2
    assert "retiring" in plain_cli_output(result.stderr)
    assert "Traceback" not in plain_cli_output(result.output)


def test_cli_move_queue_mid_run_refusal_reports_partial_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mid-run refusal's committed progress is the operator's evidence:
    exit 2 plus the not-flipped guidance naming the re-run contract."""
    _patch_move(
        monkeypatch,
        exc=QueueRetiringError(
            _NEW_QUEUE,
            committed_rows=2,
            committed_batches=2,
            queues_row_carried=True,
        ),
    )

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _NEW_QUEUE])

    assert result.exit_code == 2
    stderr = plain_cli_output(result.stderr)
    assert "The actor's assignment was NOT flipped" in stderr
    assert "continue from the committed progress" in stderr
    assert "Traceback" not in plain_cli_output(result.output)


def test_cli_move_queue_refusal_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_move(monkeypatch, exc=ValueError("already assigned"))

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _OLD_QUEUE])

    assert result.exit_code == 2


def test_cli_move_queue_statement_timeout_uses_documented_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drain-batch statement timeout must surface as one of the command's
    own documented exit codes, never as an unhandled traceback.

    The move's backlog drain runs as bounded batches under a per-batch
    server-side ``statement_timeout``, so a large backlog can abort a batch
    with a Postgres query cancellation. The command documents 0 moved, 1
    direct DSN unavailable, 2 refusal, and 3 no stored row. A raw driver
    error escaping past them turns a bounded, re-runnable drain into an
    unreadable failure for the operator scripting the move.
    """
    _patch_move(
        monkeypatch,
        exc=asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
    )

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _NEW_QUEUE])

    assert result.exit_code in (0, 2, 3), (
        f"move-queue must exit with one of its documented codes (0, 2, 3) on a "
        f"drain-batch statement timeout, not escape uncaught; got exit_code="
        f"{result.exit_code!r} exception={result.exception!r}"
    )
    assert not isinstance(result.exception, asyncpg.exceptions.QueryCanceledError), (
        "QueryCanceledError from a drain-batch statement timeout escaped the CLI "
        "uncaught instead of being translated to a documented exit code"
    )
    # The drain commits per batch, so an aborted run leaves real partial
    # progress: the operator must be told the move is incomplete and
    # re-runnable, not left to infer it from an exit code alone.
    assert "move-queue" in plain_cli_output(result.stderr) or "re-run" in plain_cli_output(
        result.stderr
    ), (
        "an aborted drain must tell the operator the move is incomplete and "
        f"safe to re-run; stderr={result.stderr!r}"
    )


def test_cli_move_queue_transaction_timeout_uses_documented_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The batch transaction deadline is the same re-runnable abort as a statement deadline."""
    _patch_move(
        monkeypatch,
        exc=asyncpg.exceptions.TransactionTimeoutError(
            "canceling statement due to transaction timeout"
        ),
    )

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _NEW_QUEUE])

    assert result.exit_code == 2
    assert isinstance(result.exception, SystemExit)
    stderr = plain_cli_output(result.stderr)
    assert "re-run" in stderr
    # The deadline branch also names the carry's durable footprint: the
    # target queue's configuration row, if the carry committed it, is real
    # state the re-run lands on.
    assert "configuration row" in stderr


def test_cli_move_queue_client_side_timeout_uses_documented_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A CLIENT-side ``TimeoutError`` from a drain batch must also surface as
    one of the command's documented exit codes, never as an unhandled
    traceback.

    The server-side ``QueryCanceledError`` sibling of this abort is caught
    at the CLI boundary and translated to exit 2. ``TimeoutError`` is the
    other half of the same "deadline family": the batch helper's own
    sibling loops (``worker/_leader_shared.py``'s bounded sweep batches)
    catch ``(asyncpg.QueryCanceledError, TimeoutError)`` together as one
    abort class, because a client-side deadline (a dropped connection, an
    event-loop-level cancellation) is exactly as reachable mid-drain as a
    server-side statement cancellation. If the CLI only catches the
    server-side half, an operator hitting the client-side half still gets
    an unreadable raw traceback and exit code 1 on the exact same bounded,
    re-runnable drain the server-side catch was added to make safe.
    """
    _patch_move(monkeypatch, exc=TimeoutError("client-side deadline exceeded"))

    result = runner.invoke(app, ["actor-config", "move-queue", _ACTOR, _NEW_QUEUE])

    assert result.exit_code in (0, 2, 3), (
        f"move-queue must exit with one of its documented codes (0, 2, 3) on a "
        f"client-side TimeoutError, not escape uncaught; got exit_code="
        f"{result.exit_code!r} exception={result.exception!r}"
    )
    assert not isinstance(result.exception, TimeoutError), (
        "TimeoutError from a drain-batch client-side deadline escaped the CLI "
        "uncaught instead of being translated to a documented exit code"
    )


# ═══════════════════════════════════════════════════════════════════════════════
# CLI tier: `taskq queue migrate ACTOR --to QUEUE`
# ═══════════════════════════════════════════════════════════════════════════════
#
# The queue move is a queue-lifecycle operation, and an operator reaching for
# it is thinking about queues, not about the actor_config table it happens to
# be stored in. It is reachable under the `queue` noun with the target named
# by an explicit `--to` option rather than positionally: the two arguments of
# a move are an actor and a queue, and two bare positionals are exactly the
# shape an operator gets backwards under pressure - with the consequence that
# the backlog drains onto the wrong queue.


def test_queue_migrate_moves_the_actor_and_reports_the_move(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The command exists under the queue noun, takes the target as ``--to``,
    and reports the move it performed."""
    moved = ActorQueueMoveResult(
        actor=_ACTOR,
        from_queue=_OLD_QUEUE,
        to_queue=_NEW_QUEUE,
        jobs_moved=3,
        running_jobs_left=1,
        queues_row_carried=True,
    )
    _patch_move(monkeypatch, result=moved)

    result = runner.invoke(app, ["queue", "migrate", _ACTOR, "--to", _NEW_QUEUE])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert _OLD_QUEUE in plain_cli_output(result.output)
    assert _NEW_QUEUE in plain_cli_output(result.output)


def test_queue_migrate_reports_pending_jobs_still_on_the_old_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The operator's next decision after a move is when to stop consuming the
    retired queue, and the only safe answer is a count.

    The move deliberately leaves producer-placed strays on the source queue -
    a stale producer keeps enqueueing there until its deploy lands - so the
    source queue's consumers must stay up for an interval the command is the
    only thing that can measure. Printing the move without the residual makes
    the retirement a guess, and guessing wrong strands work on a queue nobody
    consumes any more.
    """
    moved = ActorQueueMoveResult(
        actor=_ACTOR,
        from_queue=_OLD_QUEUE,
        to_queue=_NEW_QUEUE,
        jobs_moved=3,
        running_jobs_left=1,
        queues_row_carried=True,
    )
    # The residual field is the move result's own reporting surface; the CLI
    # must surface it rather than leave it to the caller to query by hand.
    object.__setattr__(moved, "pending_jobs_on_old_queue", 2)
    _patch_move(monkeypatch, result=moved)

    result = runner.invoke(app, ["queue", "migrate", _ACTOR, "--to", _NEW_QUEUE])

    combined = plain_cli_output(result.output + result.stderr)
    assert "2" in combined and _OLD_QUEUE in combined, (
        "the command must report how many pending jobs still carry the old "
        f"queue; output={combined!r}"
    )
    assert "reaches zero" in combined, (
        "with a residual outstanding, the command must tell the operator to keep "
        f"the retired queue's consumers running until it drains; output={combined!r}"
    )


def test_queue_migrate_with_zero_residual_omits_the_keep_consuming_advice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A move whose residual is already zero must not advise keeping the
    retired queue's consumers running until the count reaches zero.

    The advice is the operator's next action; emitting it when the count is
    already 0 tells the operator to wait on a condition that already holds -
    and an operator who follows it keeps a retired queue's consumers running
    forever, which is the cost the move exists to retire. The residual count
    itself is still reported: the count is the contract, the advice is
    conditional on there being one.
    """
    moved = ActorQueueMoveResult(
        actor=_ACTOR,
        from_queue=_OLD_QUEUE,
        to_queue=_NEW_QUEUE,
        jobs_moved=3,
        running_jobs_left=0,
        queues_row_carried=True,
    )
    assert moved.pending_jobs_on_old_queue == 0
    _patch_move(monkeypatch, result=moved)

    result = runner.invoke(app, ["queue", "migrate", _ACTOR, "--to", _NEW_QUEUE])

    combined = plain_cli_output(result.output + result.stderr)
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "0" in combined and _OLD_QUEUE in combined, (
        f"the zero residual must still be reported; output={combined!r}"
    )
    assert "reaches zero" not in combined, (
        "advising the operator to keep consumers up until a count that is "
        f"already zero reaches zero is noise that reads as an outstanding "
        f"action; output={combined!r}"
    )


def test_queue_migrate_reports_concurrent_assignment_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A concurrent-assignment refusal exits 2 with its reason intact.

    The real-PG move tests own durable partial progress; this CLI double
    checks only that the refusal reaches the operator without a traceback.
    """
    _patch_move(monkeypatch, exc=ValueError("assignment changed concurrently"))

    result = runner.invoke(app, ["queue", "migrate", _ACTOR, "--to", _NEW_QUEUE])

    assert not isinstance(result.exception, ValueError), (
        "a refusal must surface as an exit code, not an escaped traceback"
    )
    # Exit 2 is the move surface's documented refusal code. Pinning the exact
    # code (rather than "non-zero") keeps this from passing vacuously on the
    # exit 2 typer returns for a command it does not recognise.
    assert result.exit_code == 2, (
        f"a concurrent-assignment refusal must exit 2; got {result.exit_code}: {result.output!r}"
    )
    assert "assignment changed concurrently" in plain_cli_output(result.output + result.stderr), (
        "the refusal's reason must reach the operator, not just its exit code"
    )


def test_queue_migrate_unknown_actor_uses_the_documented_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An actor with no stored row has nothing to move, and the operator
    scripting a migration needs to tell that apart from a refusal - the
    exit codes are shared with the move surface they wrap."""
    _patch_move(monkeypatch, exc=ActorNotFoundError("tqm_ghost"))

    result = runner.invoke(app, ["queue", "migrate", "tqm_ghost", "--to", _NEW_QUEUE])

    assert result.exit_code == 3


def test_queue_migrate_requires_the_target_queue_to_be_named_explicitly() -> None:
    """Without ``--to``, the command must refuse rather than guess.

    Two bare positionals - an actor and a queue, both plain strings - are
    the shape an operator inverts under pressure, and an inverted move
    drains the backlog onto a queue that was never the target. The explicit
    option is what makes the argument order unmistakable.
    """
    missing_target = runner.invoke(app, ["queue", "migrate", _ACTOR])
    assert missing_target.exit_code != 0, "a migrate with no target queue must not be accepted"

    # The command itself must exist, or the refusal above is just typer
    # rejecting an unknown subcommand and this pin means nothing. The option
    # surface is asserted against the declared parameters rather than the
    # rendered --help text: Rich wraps help output to the terminal width, so
    # a substring check on the rendering fails on narrow terminals (e.g. CI)
    # even though the option is present.
    root = cast(Any, typer.main.get_command(app))
    migrate_cmd = root.commands["queue"].commands["migrate"]
    declared = {opt for param in migrate_cmd.params for opt in param.opts}
    assert "--to" in declared, (
        "the target queue must be named by an explicit --to option, so the "
        "actor and the queue can never be transposed"
    )


class TestMoveActorQueueOverrides:
    """Durable override rows are never rewritten by an actor move, and a
    retiring target refuses the move before any write."""

    pytestmark = pytest.mark.integration

    async def test_move_leaves_override_rows_reports_them_and_excludes_them_from_residual(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(
            conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1, queue_override=_OLD_QUEUE
        )
        claimed = await _dispatch(conn, schema, [_OLD_QUEUE], 1)
        assert len(claimed) == 1 and claimed[0]["queue_override"] == _OLD_QUEUE
        await _enqueue(
            conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1, queue_override=_OLD_QUEUE
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)

        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)

        assert result.jobs_moved == 2
        assert result.pending_jobs_on_old_queue == 0
        assert result.override_jobs_on_old_queue == 2
        override_rows = await conn.fetch(
            f'SELECT status::text AS status, queue, queue_override FROM "{schema}".jobs '  # Why: schema is fixture-derived and values are $1-bound.
            "WHERE actor = $1 AND queue_override = $2",
            _ACTOR,
            _OLD_QUEUE,
        )
        assert {row["status"] for row in override_rows} == {"pending", "running"}
        assert all(row["queue"] == _OLD_QUEUE for row in override_rows)
        assert all(row["queue_override"] == _OLD_QUEUE for row in override_rows)
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 1
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 2
        )

    async def test_move_refuses_a_retiring_target_before_any_write(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        await set_queue_retiring(conn, _NEW_QUEUE, True, schema=schema)

        with pytest.raises(QueueRetiringError) as excinfo:
            await move_actor_queue(conn, _ACTOR, _NEW_QUEUE, schema=schema)
        assert excinfo.value.queue == _NEW_QUEUE
        assert (
            await conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # Why: schema is fixture-derived and values are $1-bound.
                _ACTOR,
            )
            == _OLD_QUEUE
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending") == 2
        )
        assert (
            await _count_jobs(conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending") == 0
        )

    async def test_mid_run_refusal_reports_committed_progress(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        structlog_capture: list[structlog.types.EventDict],
    ) -> None:
        """A retirement committing mid-drain refuses the move with its
        committed progress attached and logged.

        The carry's queue row and batch 1's moved job are already durable,
        so the typed refusal and the abort event must both name them: that
        is the evidence a re-run continues rather than restarts. The stored
        assignment stays on the source queue (the flip never ran).
        """
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        # The source queues row the Step 1 carry copies to the target: a
        # source with no row leaves the carry a no-op, and this pin is about
        # the carried row's committed footprint.
        await set_queue_mode(clean_pg_conn, _OLD_QUEUE, "round_robin", schema=schema)
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        job_ids = await clean_pg_conn.fetch(
            f'SELECT id FROM "{schema}".jobs WHERE actor = $1 AND queue = $2 '
            "AND status = 'pending' ORDER BY id",
            _ACTOR,
            _OLD_QUEUE,
        )
        assert len(job_ids) == 2
        # The drain walks ids ascending with batch_size=1, so locking the
        # second row parks batch 2 only after batch 1 committed.
        parked_id = job_ids[1]["id"]

        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        move_task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            await blocker.execute("BEGIN")
            await blocker.execute(
                f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE',
                parked_id,
            )
            async with _direct_conn(module_pg_schema.pg_dsn) as move_conn:
                move_task = asyncio.create_task(
                    move_actor_queue(move_conn, _ACTOR, _NEW_QUEUE, schema=schema, batch_size=1)
                )
                # Batch 2 is parked on the held row lock, which names the
                # drain statement itself in pg_stat_activity.
                await wait_for_lock_waiter(
                    blocker,
                    query_fragment=["WITH matching AS MATERIALIZED", "SET queue = $3"],
                    schema=schema,
                    timeout_s=10.0,
                )
                # The retiring marker commits with the row lock's release,
                # so batch 2 unblocks onto a retiring target and the jobs
                # placement fence refuses it mid-drain.
                await set_queue_retiring(blocker, _NEW_QUEUE, True, schema=schema)
                await blocker.execute("COMMIT")
                with pytest.raises(QueueRetiringError) as excinfo:
                    await asyncio.wait_for(move_task, timeout=10.0)
        finally:
            if move_task is not None and not move_task.done():
                move_task.cancel()
                with contextlib.suppress(BaseException):
                    await move_task
            await blocker.close()

        refusal = excinfo.value
        assert refusal.queue == _NEW_QUEUE
        assert refusal.committed_rows == 1
        assert refusal.committed_batches == 1
        assert refusal.queues_row_carried is True
        assert refusal.has_committed_progress is True
        aborts = [e for e in structlog_capture if e["event"] == "actor-queue-move-aborted"]
        assert len(aborts) == 1
        assert aborts[0]["jobs_moved"] == 1
        assert aborts[0]["drain_batches"] == 1
        assert aborts[0]["queues_row_carried"] is True
        assert aborts[0]["error_class"] == "QueueRetiringError"
        # The durable partial progress the fields name.
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
            )
            == 1
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending"
            )
            == 1
        )
        carried = await clean_pg_conn.fetchrow(
            f'SELECT name FROM "{schema}".queues WHERE name = $1', _NEW_QUEUE
        )
        assert carried is not None
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',
                _ACTOR,
            )
            == _OLD_QUEUE
        ), "the refused flip must leave the stored assignment on the source queue"

    async def test_move_off_a_retiring_source_queue_is_allowed(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        conn = clean_pg_conn
        target = "tqm_retire_target"
        await sync_actor_config(
            conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        await set_queue_retiring(conn, _OLD_QUEUE, True, schema=schema)

        result = await move_actor_queue(conn, _ACTOR, target, schema=schema)
        assert result.jobs_moved == 2
        assert (
            await conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # Why: schema is fixture-derived and values are $1-bound.
                _ACTOR,
            )
            == target
        )


# ═══════════════════════════════════════════════════════════════════════════════
# Unit tier: lock validation and session-unlock teardown outcomes.
# ═══════════════════════════════════════════════════════════════════════════════


@pytest.mark.parametrize("value", [0, -1, True, 1.5])
async def test_move_rejects_invalid_lock_timeout_before_any_sql(value: object) -> None:
    conn = _FakeConn()
    with pytest.raises(ValueError, match="lock_timeout_ms"):
        await move_actor_queue(
            conn,  # pyright: ignore[reportArgumentType]  # Why: unit-test double; validation runs before any driver call.
            _ACTOR,
            _NEW_QUEUE,
            lock_timeout_ms=cast(Any, value),
        )
    assert conn.execute_calls == []
    assert conn.batch_attempts == 0


@pytest.mark.parametrize(
    ("outcome", "error", "expect_warnings", "expect_close"),
    [
        ("released", None, 0, False),
        ("session_closed", RuntimeError("session already gone"), 0, False),
        ("not_held", None, 2, False),
        ("timeout", TimeoutError("unlock timed out"), 1, True),
        ("unconfirmed", None, 1, True),
        ("error", RuntimeError("unlock failed"), 1, True),
    ],
    ids=["released", "session_closed", "not_held", "timeout", "unconfirmed", "error"],
)
async def test_session_unlock_outcomes_are_handled_exhaustively(
    monkeypatch: pytest.MonkeyPatch,
    outcome: Any,
    error: BaseException | None,
    expect_warnings: int,
    expect_close: bool,
) -> None:
    """Teardown releases both session locks a direct-path move holds, the
    target-queue slot first and the per-actor lock last, and handles every
    release verdict. The doubles are stateful like the real connection: once
    a close-worthy verdict has closed the connection, the second release
    sees a closed session and stays quiet, while a verdict that closes
    nothing (not_held) repeats for the second lock."""
    conn = _FakeConn()
    closed: list[tuple[object, str, float]] = []
    connection_open: list[bool] = [True]

    async def _fake_release(
        _conn: object, _lock_key: str, *, timeout_s: float | None = None, **_kwargs: object
    ) -> AdvisoryUnlockResult:
        assert timeout_s == CLOSE_TIMEOUT_SECS
        if not connection_open[0]:
            return AdvisoryUnlockResult(outcome="session_closed")
        return AdvisoryUnlockResult(outcome=outcome, error=error)

    async def _fake_close(c: object, label: str, close_timeout: float) -> None:
        connection_open[0] = False
        closed.append((c, label, close_timeout))

    monkeypatch.setattr(
        "taskq.actor_config_ops.release_session_advisory_lock_bounded", _fake_release
    )
    monkeypatch.setattr("taskq.actor_config_ops.close_conn_bounded", _fake_close)

    with structlog.testing.capture_logs() as logs:
        result = await move_actor_queue(conn, _ACTOR, _NEW_QUEUE)  # pyright: ignore[reportArgumentType]  # Why: unit-test double.

    assert result.to_queue == _NEW_QUEUE
    warnings = [e for e in logs if e["event"] == "actor-queue-move-advisory-unlock-failed"]
    assert len(warnings) == expect_warnings
    if warnings:
        for warning in warnings:
            assert warning["actor"] == _ACTOR
            assert warning["outcome"] == outcome
            assert warning["lock_name"] in (
                actor_queue_move_lock_key("taskq", _ACTOR),
                actor_queue_move_target_lock_key("taskq", _NEW_QUEUE),
            )
            assert warning["reason"] == "teardown"
            assert "conn" not in warning
            if outcome == "not_held":
                assert warning["conn_closed"] is False
                assert warning["error_type"] == "AdvisoryLockNotHeld"
            else:
                assert warning["conn_closed"] is True
                assert isinstance(warning["error"], str) and warning["error"]
        if expect_warnings == 2:
            # not_held on both locks: the connection stayed open, so each
            # release probed and warned on its own key.
            assert {w["lock_name"] for w in warnings} == {
                actor_queue_move_lock_key("taskq", _ACTOR),
                actor_queue_move_target_lock_key("taskq", _NEW_QUEUE),
            }
    assert len(closed) == (1 if expect_close else 0)
    if expect_close:
        assert closed[0][0] is conn
        assert closed[0][1] == "actor-queue-move-unlock-failed"
        assert closed[0][2] == CLOSE_TIMEOUT_SECS


async def test_failed_unlock_does_not_mask_an_in_flight_move_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConn(batch_error=RuntimeError("drain exploded"), batch_error_after=0)
    closed: list[object] = []
    connection_open: list[bool] = [True]

    async def _fake_release(
        _conn: object, _lock_key: str, *, timeout_s: float | None = None, **_kwargs: object
    ) -> AdvisoryUnlockResult:
        if not connection_open[0]:
            return AdvisoryUnlockResult(outcome="session_closed")
        return AdvisoryUnlockResult(outcome="timeout", error=TimeoutError("unlock timed out"))

    async def _fake_close(c: object, _label: str, _timeout: float) -> None:
        connection_open[0] = False
        closed.append(c)

    monkeypatch.setattr(
        "taskq.actor_config_ops.release_session_advisory_lock_bounded", _fake_release
    )
    monkeypatch.setattr("taskq.actor_config_ops.close_conn_bounded", _fake_close)

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(RuntimeError, match="drain exploded"),
    ):
        await move_actor_queue(conn, _ACTOR, _NEW_QUEUE)  # pyright: ignore[reportArgumentType]  # Why: unit-test double.

    assert closed == [conn]
    assert any(
        e["event"] == "actor-queue-move-advisory-unlock-failed" and e["conn_closed"] is True
        for e in logs
    )


@pytest.mark.parametrize(
    ("outcome", "error"),
    [
        ("timeout", TimeoutError("unlock timed out")),
        ("unconfirmed", None),
        ("error", RuntimeError("unlock failed")),
    ],
    ids=["timeout", "unconfirmed", "error"],
)
async def test_abandoned_session_acquire_compensation_fails_closed_when_release_unconfirmed(
    monkeypatch: pytest.MonkeyPatch,
    outcome: Any,
    error: BaseException | None,
) -> None:
    """A failed compensating release must warn and close the same connection.

    The compensation is the last line of defence against a leaked session
    advisory lock; when its verdict-reading release cannot confirm zero holds,
    the connection itself must be closed under the compensation close label so
    the backend session drops any surviving lock.
    """
    conn = _FakeConn()
    closed: list[tuple[object, str, float]] = []
    release_calls: list[tuple[object, str, float | None, bool]] = []
    lock_key = "taskq:test:compensation"

    async def _fake_release(
        c: object,
        key: str,
        *,
        timeout_s: float | None = None,
        shared: bool = False,
    ) -> AdvisoryUnlockResult:
        release_calls.append((c, key, timeout_s, shared))
        return AdvisoryUnlockResult(outcome=outcome, error=error)

    async def _fake_close(c: object, label: str, close_timeout: float) -> None:
        closed.append((c, label, close_timeout))

    monkeypatch.setattr("taskq._advisory.release_session_advisory_lock_bounded", _fake_release)
    monkeypatch.setattr("taskq._advisory.close_conn_bounded", _fake_close)

    with structlog.testing.capture_logs() as logs:
        await _compensate_abandoned_session_acquire(conn, lock_key, shared=True)

    assert release_calls == [(conn, lock_key, CLOSE_TIMEOUT_SECS, True)]
    warnings = [
        e for e in logs if e["event"] == "session-advisory-lock-compensation-release-failed"
    ]
    assert len(warnings) == 1
    warning = warnings[0]
    assert warning["lock_name"] == lock_key
    assert warning["outcome"] == outcome
    assert warning["conn_closed"] is True
    assert isinstance(warning["error"], str) and warning["error"]
    if error is not None:
        assert warning["error_type"] == type(error).__name__
    else:
        assert warning["error_type"] == "AdvisoryUnlockFailed"
    assert closed == [(conn, "session-advisory-lock-compensation", CLOSE_TIMEOUT_SECS)]


# ═══════════════════════════════════════════════════════════════════════════════
# Direct-session contract outside a caller transaction.
# ═══════════════════════════════════════════════════════════════════════════════


class _DelegatingConn:
    """Delegating connection double for wrappers that alter one driver call."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    def is_in_transaction(self) -> bool:
        return self._conn.is_in_transaction()

    def is_closed(self) -> bool:
        return self._conn.is_closed()

    def get_server_pid(self) -> int:
        return self._conn.get_server_pid()

    def transaction(self, **kwargs: object) -> Any:
        return self._conn.transaction(**kwargs)

    async def fetchval(self, query: str, *args: object) -> object:
        return await self._conn.fetchval(query, *args)

    async def fetchrow(self, query: str, *args: object) -> object:
        return await self._conn.fetchrow(query, *args)

    async def fetch(self, query: str, *args: object) -> object:
        return await self._conn.fetch(query, *args)

    async def execute(self, query: str, *args: object) -> str:
        return await self._conn.execute(query, *args)

    async def close(self) -> None:
        await self._conn.close()

    def terminate(self) -> None:
        self._conn.terminate()


class _WrongServerPidConn(_DelegatingConn):
    """Delegating wrapper that reports a synthetic backend pid like a pooler."""

    def get_server_pid(self) -> int:
        return self._conn.get_server_pid() + 1


class _TamperedLockProofConn(_DelegatingConn):
    """Reports the flip ownership proof as unheld while the lock is held."""

    async def fetchrow(self, query: str, *args: object) -> object:
        if "AS lock_held" in query:
            backend_pid = await self._conn.fetchval("SELECT pg_backend_pid()")
            return _FakeRecord({"backend_pid": backend_pid, "lock_held": False})
        return await super().fetchrow(query, *args)


class _DelayedBackendPidProbeConn(_DelegatingConn):
    """Delays the backend-affinity pid probe by a fixed latency."""

    def __init__(self, conn: asyncpg.Connection, delay_s: float) -> None:
        super().__init__(conn)
        self._delay_s = delay_s

    async def fetchval(self, query: str, *args: object) -> object:
        if "SELECT pg_backend_pid()" in query:
            await asyncio.sleep(self._delay_s)
        return await super().fetchval(query, *args)


class TestDirectSessionContract:
    pytestmark = pytest.mark.integration

    async def test_out_of_transaction_held_pool_connection_succeeds(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_pool: asyncpg.Pool,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)

        async with module_pg_pool.acquire() as pooled:
            result = await move_actor_queue(pooled, _ACTOR, _NEW_QUEUE, schema=schema)

        assert result.jobs_moved == 2
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == _NEW_QUEUE
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending"
            )
            == 0
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
            )
            == 2
        )
        for key in (
            actor_queue_move_lock_key(schema, _ACTOR),
            actor_queue_move_target_lock_key(schema, _NEW_QUEUE),
        ):
            acquired = await clean_pg_conn.fetchval(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key
            )
            assert acquired is True, f"teardown leaked advisory lock {key}"
            await clean_pg_conn.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)

    async def test_out_of_transaction_pooler_pid_mismatch_is_refused_before_lock_or_write(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=2)
        wrong = cast(Any, _WrongServerPidConn(clean_pg_conn))

        with pytest.raises(ValueError, match="disagrees"):
            await move_actor_queue(wrong, _ACTOR, _NEW_QUEUE, schema=schema)

        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == _OLD_QUEUE
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
            )
            == 0
        )
        key = actor_queue_move_lock_key(schema, _ACTOR)
        acquired = await clean_pg_conn.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key
        )
        await clean_pg_conn.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)
        assert acquired is True

    async def test_flip_proof_refusal_keeps_assignment_and_jobs_unchanged(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """A false flip-time ownership proof refuses before the assignment flip.

        The only job is an override row, which the drain deliberately never
        rewrites, so the refused flip is the first write attempt and both the
        stored assignment and the job stay where they were.
        """
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(
            clean_pg_conn,
            schema,
            actor=_ACTOR,
            queue=_OLD_QUEUE,
            count=1,
            queue_override=_OLD_QUEUE,
        )
        tampered = cast(Any, _TamperedLockProofConn(clean_pg_conn))

        with pytest.raises(RuntimeError, match="lock ownership was lost"):
            await move_actor_queue(tampered, _ACTOR, _NEW_QUEUE, schema=schema)

        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == _OLD_QUEUE
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, status="pending"
            )
            == 1
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
            )
            == 0
        )
        for key in (
            actor_queue_move_lock_key(schema, _ACTOR),
            actor_queue_move_target_lock_key(schema, _NEW_QUEUE),
        ):
            acquired = await clean_pg_conn.fetchval(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", key
            )
            assert acquired is True, f"teardown leaked advisory lock {key}"
            await clean_pg_conn.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", key)

    async def test_flip_proof_reports_only_the_held_key(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        """The flip proof is true for the held key and false for another or released key."""
        schema = module_pg_schema.schema_name
        held_key = actor_queue_move_lock_key(schema, _ACTOR)
        other_key = actor_queue_move_lock_key(schema, _OTHER_ACTOR)
        await clean_pg_conn.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", held_key)
        try:
            proof = await clean_pg_conn.fetchrow(_MOVE_VERIFY_SESSION_LOCK_SQL, held_key)
            assert proof is not None
            assert int(proof["backend_pid"]) == clean_pg_conn.get_server_pid()
            assert bool(proof["lock_held"]) is True

            other_proof = await clean_pg_conn.fetchrow(_MOVE_VERIFY_SESSION_LOCK_SQL, other_key)
            assert other_proof is not None
            assert bool(other_proof["lock_held"]) is False

            assert (
                await clean_pg_conn.fetchval(
                    "SELECT pg_advisory_unlock(hashtextextended($1, 0))", held_key
                )
                is True
            )
            released_proof = await clean_pg_conn.fetchrow(_MOVE_VERIFY_SESSION_LOCK_SQL, held_key)
            assert released_proof is not None
            assert bool(released_proof["lock_held"]) is False
        finally:
            await clean_pg_conn.fetchval(
                "SELECT pg_advisory_unlock(hashtextextended($1, 0))", held_key
            )

    async def test_small_lock_timeout_does_not_cut_off_the_affinity_probe(
        self, clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
    ) -> None:
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)
        delayed = cast(Any, _DelayedBackendPidProbeConn(clean_pg_conn, 0.05))

        result = await move_actor_queue(
            delayed, _ACTOR, _NEW_QUEUE, schema=schema, lock_timeout_ms=10
        )

        assert result.jobs_moved == 1
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == _NEW_QUEUE
        )

    async def test_affinity_probe_uses_its_fixed_bound_not_the_lock_budget(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=1)
        delayed = cast(Any, _DelayedBackendPidProbeConn(clean_pg_conn, 0.05))
        monkeypatch.setattr("taskq.actor_config_ops._AFFINITY_PROBE_TIMEOUT_S", 0.01)

        with pytest.raises(ValueError, match="could not verify backend affinity"):
            await move_actor_queue(
                delayed, _ACTOR, _NEW_QUEUE, schema=schema, lock_timeout_ms=30_000
            )

        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == _OLD_QUEUE
        )

    async def test_caller_transaction_pool_connection_still_succeeds(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_pool: asyncpg.Pool,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=_ACTOR, max_concurrent=None, queue=_OLD_QUEUE)],
            schema=schema,
        )
        await _enqueue(clean_pg_conn, schema, actor=_ACTOR, queue=_OLD_QUEUE, count=3)

        async with module_pg_pool.acquire() as pooled, pooled.transaction():
            result = await move_actor_queue(pooled, _ACTOR, _NEW_QUEUE, schema=schema)

        assert result.jobs_moved == 3
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1', _ACTOR
            )
            == _NEW_QUEUE
        )
        assert (
            await _count_jobs(
                clean_pg_conn, schema, actor=_ACTOR, queue=_NEW_QUEUE, status="pending"
            )
            == 3
        )
