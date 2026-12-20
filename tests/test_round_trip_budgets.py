"""Round-trip budgets of the hot paths, pinned on a statement-recording fake.

asyncpg sends ``BEGIN`` and ``COMMIT`` (and, nested, ``SAVEPOINT`` /
``RELEASE``) as their own round trips, so ``conn.transaction()`` around a
single atomic statement triples its cost. The fake below records every
statement and every transaction boundary in order, so each pin below is
the exact wire conversation a path spends. A single-statement claim needs no transaction, so the equivalent fetch
runs on the pool in autocommit and pays no BEGIN/COMMIT round trips.
"""

import asyncio
import re
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_job_id, new_uuid
from taskq.backend._dispatch import QueueState, QueueStateCache, _dispatch_batch
from taskq.backend._dlq import _redrive_dead_letter
from taskq.backend._dlq_read import _dead_letter_summary, _list_dead_letters
from taskq.backend._enqueue import _enqueue, _enqueue_batch, _enqueue_with_conn
from taskq.backend._protocol import EnqueueArgs, JobId, JobRow
from taskq.backend._schedules import (
    ScheduleSql,
    delete_schedule_by_name,
    get_schedule_by_name,
)
from taskq.backend._sql_templates import render as render_sql
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.client._capacity import ActorCapacityCache
from taskq.dlq import DeadLetterFilter
from taskq.exceptions import MaxActiveRunsExceededError
from taskq.testing.clock import FakeClock
from taskq.workflows import (
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)
from taskq.workflows._barrier import settle_flow_chain_barriers
from taskq.workflows._effects import settle_terminal_hooks
from taskq.workflows._emit import emit_batch
from taskq.workflows._progress_read import read_map_aggregate
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._types import EmitChild
from taskq.workflows.api._ctx import build_step_context
from taskq.workflows.api._ctx_wait import NodeHeldError
from taskq.workflows.api._runner import FlowRunner
from taskq.workflows.engine import finalize_node
from taskq.workflows.ledger import claim_step_ledger, claim_step_ledger_if_live
from taskq.workflows.review import RunReviewer

_SCHEMA_LABEL = "taskq"
_SQL = render_sql(_SCHEMA_LABEL)
_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_QUEUE = "default"
_LEASE = timedelta(seconds=30)

_CLAIM_MARKER = "WITH RECURSIVE params AS ("
_PROBE_MARKER = "ac.queue = ANY($1::text[])"


class _Record:
    """Duck-typed asyncpg.Record."""

    def __init__(self, data: dict[str, object]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> object:
        return self._data[key]

    def __contains__(self, key: str) -> bool:
        return key in self._data

    def get(self, key: str, default: object = None) -> object:
        return self._data.get(key, default)

    def keys(self) -> list[str]:
        return list(self._data)


def _job_record(*, job_id: UUID | None = None, actor: str = "test_actor") -> _Record:
    """Every column ``_job_row_from_record`` reads."""
    return _Record(
        {
            "id": job_id or new_job_id(),
            "actor": actor,
            "queue": _QUEUE,
            "identity_key": None,
            "fairness_key": None,
            "payload": "{}",
            "payload_schema_ver": 1,
            "status": "pending",
            "priority": 0,
            "attempt": 0,
            "max_attempts": 3,
            "retry_kind": "transient",
            "schedule_to_close": None,
            "start_to_close": None,
            "heartbeat_timeout": None,
            "created_at": _NOW,
            "scheduled_at": _NOW,
            "started_at": None,
            "finished_at": None,
            "last_heartbeat_at": None,
            "locked_by_worker": None,
            "lock_expires_at": None,
            "cancel_requested_at": None,
            "cancel_phase": 0,
            "error_class": None,
            "error_message": None,
            "error_traceback": None,
            "progress_state": "{}",
            "progress_seq": 0,
            "result": None,
            "result_size_bytes": None,
            "result_expires_at": None,
            "idempotency_key": None,
            "idempotency_scope": "",
            "trace_id": None,
            "span_id": None,
            "metadata": "{}",
            "tags": [],
            "snooze_count": 0,
            "rate_limit_blocked_count": 0,
            "interrupt_count": 0,
            "retry_base_seconds": 5.0,
            "retry_cap_seconds": 3600.0,
            "retry_backoff": "exponential",
            "retry_jitter": 0.2,
            "assignment_routed": False,
            "claim_epoch": 0,
            "parent_id": None,
        }
    )


type _Responder = Sequence[_Record] | Callable[..., Sequence[_Record]]


class _Tx:
    """Records the wire statements asyncpg's Transaction issues: BEGIN /
    COMMIT at depth 0, SAVEPOINT / RELEASE when nested."""

    def __init__(self, conn: "_RecordingConn") -> None:
        self._conn = conn
        self._active = False

    async def start(self) -> None:
        self._conn.wire.append("BEGIN" if self._conn.depth == 0 else "SAVEPOINT")
        self._conn.depth += 1
        self._active = True

    async def commit(self) -> None:
        if not self._active:
            return
        self._conn.depth -= 1
        self._active = False
        self._conn.wire.append("COMMIT" if self._conn.depth == 0 else "RELEASE")

    async def rollback(self) -> None:
        if not self._active:
            return
        self._conn.depth -= 1
        self._active = False
        self._conn.wire.append("ROLLBACK" if self._conn.depth == 0 else "ROLLBACK TO SAVEPOINT")

    async def __aenter__(self) -> None:
        await self.start()

    async def __aexit__(self, exc_type: object, *args: object) -> None:
        if exc_type is not None:
            await self.rollback()
        else:
            await self.commit()


class _RecordingConn:
    """Every statement and transaction boundary, in wire order.

    *responders* maps a SQL substring to the rows a ``fetch`` of that
    statement returns (``fetchrow`` returns the first, ``fetchval`` its
    first column); a callable receives the bind arguments and returns the
    rows. Unmatched statements return nothing.
    """

    def __init__(
        self,
        responders: dict[str, _Responder] | None = None,
        *,
        execute_results: dict[str, str] | None = None,
    ) -> None:
        self.wire: list[str] = []
        self.depth = 0
        self._responders = responders or {}
        self._execute_results = execute_results or {}

    def _rows(self, sql: str, args: tuple[object, ...]) -> list[_Record]:
        for marker, responder in self._responders.items():
            if marker in sql:
                if callable(responder):
                    return list(responder(*args))
                return list(responder)
        return []

    async def fetch(self, sql: str, *args: object) -> list[_Record]:
        self.wire.append(sql)
        return self._rows(sql, args)

    async def fetchrow(self, sql: str, *args: object) -> _Record | None:
        self.wire.append(sql)
        rows = self._rows(sql, args)
        return rows[0] if rows else None

    async def fetchval(self, sql: str, *args: object) -> object:
        self.wire.append(sql)
        rows = self._rows(sql, args)
        return rows[0][rows[0].keys()[0]] if rows else None

    async def execute(self, sql: str, *args: object) -> str:
        self.wire.append(sql)
        for marker, result in self._execute_results.items():
            if marker in sql:
                return result
        return "OK"

    def transaction(self, *args: object, **kwargs: object) -> _Tx:
        return _Tx(self)

    def is_in_transaction(self) -> bool:
        return self.depth > 0

    def is_closed(self) -> bool:
        return False

    def terminate(self) -> None:
        return None


class _AsyncpgRecordingConn(_RecordingConn, asyncpg.Connection):  # pyright: ignore[reportIncompatibleMethodOverride]  # Why: the recording methods deliberately replace asyncpg's driver surface for the caller-owned emit contract.
    """A recording connection that satisfies asyncpg's runtime isinstance checks."""

    def __init__(
        self,
        responders: dict[str, _Responder] | None = None,
        *,
        execute_results: dict[str, str] | None = None,
    ) -> None:
        _RecordingConn.__init__(self, responders, execute_results=execute_results)

    def __del__(self) -> None:
        # This stand-in has no asyncpg protocol for the base finalizer to close.
        return None


class _RecordingPool:
    def __init__(self, conn: _RecordingConn) -> None:
        self.conn = conn
        self.acquires = 0

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[_RecordingConn]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature.
        self.acquires += 1
        yield self.conn


_SQL_LABELS: tuple[tuple[str, str], ...] = (
    ("WHERE dead_letter_id = $1 FOR UPDATE", "dlq_entry_lock"),
    ("dead_letter_id, source_job_id, source_attempt", "dlq_list"),
    ("SELECT depth_arm.depth", "dlq_summary_sample"),
    ("SELECT set_config('statement_timeout', $1, true)", "statement_timeout_bound"),
    ("set_config('enable_bitmapscan', 'off', true)", "dlq_plan_controls"),
    ("WITH p AS MATERIALIZED", "batch_guc_bound"),
    ("AS source_flow_id", "dlq_read_source"),
    ("redriven_from_job_id", "dlq_clone_insert"),
    ("SET state = 'redriven'", "dlq_close_redriven"),
    ("SELECT pg_catalog.pg_notify($1, ac.queue)", "dlq_wake_moved"),
    ("SELECT actor, queue, max_pending, default_priority, actor_tags", "actor_snapshots"),
    ("WITH raw_page AS (", "watch_events_page"),
    ("run_epoch, created_at)", "claim_flow_run"),
    ("WHERE idempotency_scope = $1 AND idempotency_key = $2", "flow_run_read"),
    ("AND identity_key = $2", "unique_for_preflight"),
    ("SELECT count(*)::int\nFROM taskq.jobs", "active_run_count"),
    ("deps_pending, metadata, idempotency_scope, idempotency_key", "static_nodes_insert"),
    (
        "INSERT INTO taskq.wf_edge (child_id, parent_id, flow_id, failure_policy)\n"
        "SELECT * FROM ROWS FROM",
        "emit_edges",
    ),
    ("INSERT INTO taskq.wf_edge (child_id, parent_id, flow_id, failure_policy)", "edge_insert"),
    ("SET status = 'running' WHERE id = $1 AND status = 'pending'", "root_start"),
    ("WITH claimed AS (", "ledger_claim_if_live"),
    ("INSERT INTO taskq.wf_step_ledger", "ledger_claim"),
    ("UPDATE taskq.wf_step_ledger\nSET status = $2", "ledger_terminal_by_id"),
    ("UPDATE taskq.wf_step_ledger\nSET status = 'fenced'", "ledger_fence"),
    ("UPDATE taskq.wf_step_ledger\nSET status = 'awaited'", "ledger_await"),
    ("AS workflow_name, (metadata ? 'wf_chain_barrier')", "finalize_root_lock"),
    ("SELECT (metadata ? 'wf_after_terminal_effect') AS durable_effect", "finalize_node_flags"),
    ("-- THE RESERVATION CAPTURE: capture the winning row", "terminal_mark"),
    ("SET deps_pending = j.deps_pending - 1", "decrement"),
    ("SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext", "emit_admission_lock"),
    (
        "SELECT pg_catalog.current_setting('transaction_isolation') AS isolation",
        "caller_transaction_preflight",
    ),
    (
        "SELECT pg_catalog.current_database() AS database,\n       system_identifier",
        "pool_target",
    ),
    (
        "INSERT INTO taskq.jobs\n    (id, actor, queue, payload, max_attempts, retry_kind,\n"
        "     parent_id, map_index, step_key, trace_id, metadata,\n     idempotency_scope",
        "emit_children",
    ),
    (
        "pg_catalog.jsonb_build_object('wf_caller_emit_hold', true)",
        "emit_cursor_caller_tx",
    ),
    (
        "SET metadata = (metadata - 'wf_emit_reservation') || $2::text::jsonb",
        "emit_cursor",
    ),
    ("SELECT metadata->>'kind' AS kind", "wait_job_shape"),
    ("SELECT metadata->$2::text AS marker", "wait_marker_read"),
    ("AND status = 'delivered' ORDER BY hold_epoch", "wait_answer_queue"),
    ("SET metadata = metadata || $3::jsonb", "wait_marker_write"),
    ("SELECT id, signal_name, expires_at FROM taskq.wf_signals", "wait_held_read"),
    ("status = 'abandoned' ORDER BY hold_epoch DESC", "wait_abandoned_read"),
    ("SELECT COALESCE(MAX(hold_epoch), 0) + 1", "wait_epoch_read"),
    ("SELECT now() + ($1::double precision * interval '1 second')", "hold_deadline"),
    ("budget_paused = CASE WHEN metadata @>", "hold_park_node"),
    ("INSERT INTO taskq.wf_signals\n    (id, workflow_id, node_key", "hold_insert"),
    ("SELECT pg_notify($1, $2)", "hold_notify"),
    ("SELECT pg_notify($1, q) FROM unnest($2::text[]) AS q", "wake_queues"),
    ("SELECT j.id\nFROM taskq.jobs j\nLEFT JOIN LATERAL", "barrier_settle_candidate_read"),
    ("WITH armed AS (", "barrier_settle"),
    ("WHERE j.id = ANY($1::uuid[])\n  AND j.status = 'pending'", "barrier_lock_candidates"),
    ("WITH records AS (\n    SELECT j.map_index", "barrier_summary"),
    ("FOR UPDATE OF r SKIP LOCKED", "terminal_hooks_batch"),
    ("WITH target AS (\n    SELECT * FROM unnest", "terminal_hook_settle"),
    ("FROM taskq.jobs\nWHERE parent_id = $1::uuid AND status = 'succeeded'", "map_child_results"),
    ("j.metadata->>'parent_step_key'", "review_run_root"),
    ("WITH grouped AS (", "review_run_node_summary"),
    ("ORDER BY (status = 'held') DESC", "review_run_holds"),
    ("WITH receipt_children AS (", "review_child_flows"),
    ("SELECT j.id, j.step_key, j.map_index, j.status, j.attempt", "review_step_target"),
    ("WHERE l.job_id = $1::uuid AND l.status = 'failed'", "review_capture_failed_read"),
    (
        "WHERE l.job_id = $1::uuid AND l.status IN ('succeeded', 'failed')",
        "review_capture_read",
    ),
    (
        "SELECT p.id, p.step_key, p.map_index, p.status, p.result_size_bytes",
        "review_parent_manifest",
    ),
    (
        'SELECT id, result\nFROM "taskq".jobs\nWHERE id = ANY($1::uuid[])',
        "review_hydrate_parents",
    ),
    ("WITH a_steps AS (", "review_diff_steps"),
    ("SELECT e.child_id,", "review_diff_edges"),
    ("SELECT t.ord,\n       (a.result IS NOT NULL", "review_compare_results"),
)


def _shape(wire: list[str]) -> list[str]:
    """The conversation as recognisable tokens."""
    out: list[str] = []
    for sql in wire:
        if sql in {"BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "ROLLBACK TO SAVEPOINT"}:
            out.append(sql)
        elif _CLAIM_MARKER in sql:
            out.append("claim")
        elif _PROBE_MARKER in sql:
            out.append("probe")
        else:
            for marker, label in _SQL_LABELS:
                if marker in sql:
                    out.append(label)
                    break
            else:
                out.append(sql.split("\n", 1)[0][:40])
    return out


# ── dispatch ──────────────────────────────────────────────────────────────


async def _dispatch(conn: _RecordingConn) -> Any:
    cache = QueueStateCache()
    cache.store({_QUEUE: QueueState(mode="strict_fifo", paused=False)})
    return await _dispatch_batch(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SQL,
        2,
        5.0,
        _SCHEMA_LABEL,
        new_uuid(),
        [_QUEUE],
        10,
        _LEASE,
        queue_state_cache=cache,
    )


async def test_a_dispatch_round_that_claims_is_one_statement() -> None:
    """The claim is one atomic UPDATE … RETURNING whose row locks end with
    the statement; wrapping it in a transaction only adds BEGIN and
    COMMIT round trips around it."""
    conn = _RecordingConn({_CLAIM_MARKER: [_job_record()]})
    rows = await _dispatch(conn)
    assert len(rows) == 1
    assert _shape(conn.wire) == ["claim"]


async def test_an_empty_dispatch_round_is_claim_then_probe() -> None:
    """Nothing claimable: the round spends the claim and one LIMIT-1
    probe, holds no locks between them, and opens no transaction."""
    conn = _RecordingConn()
    rows = await _dispatch(conn)
    assert rows == []
    assert _shape(conn.wire) == ["claim", "probe"]


async def test_a_warm_all_paused_round_spends_no_round_trip() -> None:
    """Every polled queue paused, cache warm: the round ends before the pool
    checkout, so the budget is zero statements - the cheap end of the same
    scale the claim/probe pins above measure."""
    conn = _RecordingConn()
    cache = QueueStateCache()
    cache.store({_QUEUE: QueueState(mode="strict_fifo", paused=True)})
    rows = await _dispatch_batch(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SQL,
        2,
        5.0,
        _SCHEMA_LABEL,
        new_uuid(),
        [_QUEUE],
        10,
        _LEASE,
        queue_state_cache=cache,
    )
    assert rows == []
    assert conn.wire == [], f"an all-paused round sent {_shape(conn.wire)}"


# ── enqueue ───────────────────────────────────────────────────────────────


def _enqueue_args(**overrides: Any) -> EnqueueArgs:
    base: dict[str, Any] = {
        "id": new_job_id(),
        "actor": "test_actor",
        "queue": _QUEUE,
        "payload": {},
        "max_attempts": 3,
        "retry_kind": "transient",
        "scheduled_at": None,
    }
    base.update(overrides)
    return EnqueueArgs(**base)


async def _enqueue_on_pool(conn: _RecordingConn, args: EnqueueArgs) -> JobRow:
    return await _enqueue(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SQL,
        _SCHEMA_LABEL,
        FakeClock(_NOW),
        args,
    )


async def test_a_plain_enqueue_is_one_statement() -> None:
    """INSERT … RETURNING, nothing else: no transaction (the INSERT is
    atomic on its own and the arm takes no lock) and no app-side notify
    (the row trigger is the wake source)."""
    args = _enqueue_args()
    conn = _RecordingConn({"INSERT INTO": [_job_record(job_id=args.id)]})
    row = await _enqueue_on_pool(conn, args)
    assert row.id == args.id
    assert _shape(conn.wire) == ['INSERT INTO "taskq".jobs']


async def test_a_keyed_pool_enqueue_bounds_its_wait_without_a_savepoint_or_restore() -> None:
    """The bounded idempotency wait needs a transaction for SET LOCAL to
    span the INSERT - and nothing more when the transaction is the
    enqueue's own: a refusal aborts it outright, and the transaction-local
    bound dies with it, so the savepoint and the read-then-restore of the
    caller's lock_timeout that a caller-owned transaction needs are pure
    cost here."""
    args = _enqueue_args(idempotency_key="k-1")
    conn = _RecordingConn({"INSERT INTO": [_job_record(job_id=args.id)]})
    await _enqueue_on_pool(conn, args)
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT set_config('lock_timeout', $1, tr",
        'INSERT INTO "taskq".jobs',
        "COMMIT",
    ]


async def test_a_keyed_enqueue_in_a_callers_transaction_keeps_the_restore_discipline() -> None:
    """A caller-owned transaction outlives the enqueue: the bound is set
    inside a savepoint and the caller's prior lock_timeout is read and
    restored before RELEASE, so nothing leaks onto the caller's later
    statements."""
    args = _enqueue_args(idempotency_key="k-1")
    conn = _RecordingConn(
        {
            "INSERT INTO": [_job_record(job_id=args.id)],
            "current_setting": [_Record({"current_setting": "0"})],
        }
    )
    async with conn.transaction():
        await _enqueue_with_conn(conn, _SQL, _SCHEMA_LABEL, FakeClock(_NOW), args)  # type: ignore[arg-type]  # Why: duck-typed recording connection.
    assert _shape(conn.wire) == [
        "BEGIN",
        "SAVEPOINT",
        "SELECT current_setting('lock_timeout')",
        "SELECT set_config('lock_timeout', $1, tr",
        'INSERT INTO "taskq".jobs',
        "SELECT set_config('lock_timeout', $1, tr",
        "RELEASE",
        "COMMIT",
    ]


async def test_a_batch_enqueue_is_one_insert_inside_its_transaction() -> None:
    """The batch INSERT returns the full rows (RETURNING *), so the result
    is assembled from the INSERT's own records without re-reading them by
    id; the transaction is the batch's atomicity, not a wrapper around a
    single statement."""
    items = [_enqueue_args() for _ in range(3)]
    conn = _RecordingConn({"INSERT INTO": [_job_record(job_id=a.id) for a in items]})
    rows = await _enqueue_batch(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SQL,
        _SCHEMA_LABEL,
        items,
    )
    assert [r.id for r in rows] == [a.id for a in items]
    assert _shape(conn.wire) == ["BEGIN", 'INSERT INTO "taskq".jobs (', "COMMIT"]


# ── cron tick ─────────────────────────────────────────────────────────────


async def test_an_idle_cron_tick_is_two_statements(monkeypatch: Any) -> None:
    """The tick's advisory try-lock and its pure index-bounded due read are
    ALWAYS two statements (whether telemetry is on or off), with no whole-table
    disabled-schedule scan on the 1 Hz tick.

    The fold these two statements replace was the bug: under READ
    COMMITTED a folded statement's snapshot predates its own lock probe,
    so a leader commit landing inside that gap handed the contender the
    lock with a pre-advance snapshot and re-fired the batch (seen in CI
    as 3 + 3 for a 3-schedule due set). One extra round trip on the
    once-a-second idle tick buys the due read a snapshot that postdates
    the lock."""
    import taskq.obs._otel as otel_mod
    from taskq.testing.actor import FakeBackend, as_backend
    from taskq.testing.settings import make_integration_settings
    from taskq.worker.cron_loop import tick_cron

    settings = make_integration_settings("postgresql://taskq:taskq@127.0.0.1:1/taskq")
    for enabled in (False, True):
        monkeypatch.setattr(otel_mod, "_otel_enabled", enabled)
        conn = _RecordingConn(
            {
                "pg_try_advisory_xact_lock": [_Record({"got": True})],
                "cron_schedules": [],
            }
        )
        fired = await tick_cron(
            conn,  # type: ignore[arg-type]  # Why: duck-typed recording connection.
            settings,
            as_backend(FakeBackend()),
            _SCHEMA_LABEL,
            new_uuid(),
        )
        assert fired == 0
        assert len(conn.wire) == 2, _shape(conn.wire)
        assert "pg_try_advisory_xact_lock" in conn.wire[0]
        assert "cron_schedules" not in conn.wire[0], (
            "the probe's statement must read no schedules: a due read that shares "
            "the probe's statement runs on that statement's pre-lock snapshot"
        )
        assert "cron_schedules" in conn.wire[1]
        assert "enabled = false" not in conn.wire[1]
        assert "LEFT JOIN" not in conn.wire[1]


async def test_a_contended_cron_tick_issues_no_due_read() -> None:
    """``got = false`` ends the tick after the probe: the due statement is
    never issued and nothing fires."""
    from taskq.testing.actor import FakeBackend, as_backend
    from taskq.testing.settings import make_integration_settings
    from taskq.worker.cron_loop import tick_cron

    conn = _RecordingConn({"pg_try_advisory_xact_lock": [_Record({"got": False})]})
    fired = await tick_cron(
        conn,  # type: ignore[arg-type]  # Why: duck-typed recording connection.
        make_integration_settings("postgresql://taskq:taskq@127.0.0.1:1/taskq"),
        as_backend(FakeBackend()),
        _SCHEMA_LABEL,
        new_uuid(),
    )
    assert fired == 0
    assert len(conn.wire) == 1
    assert "cron_schedules" not in conn.wire[0]


# ── PG rate-limit acquires (the fusion) ─────────────────────────────
#
# The pre-fused token-bucket acquire spent begin + set_config + savepoint
# + preseed + SELECT FOR UPDATE + RELEASE + upsert + COMMIT (8 round
# trips, bounded mode); the log-style sliding window spent begin +
# try-lock + DELETE + INSERT + COUNT (+ a retry SELECT on denial) +
# COMMIT. The fused shapes:

# * token bucket / GCRA: ONE ``INSERT … ON CONFLICT DO UPDATE …
#   RETURNING`` doing the arithmetic in the conflict arm; the bounded
#   mode wraps it in the enqueue path's pinned begin + set_config +
#   statement + COMMIT shape (no savepoint: a refusal aborts the
#   transaction and the SET LOCAL dies with it), and the indefinite
#   mode is the bare statement on autocommit.
# * log-style window: the whole locked critical section (prune +
#   admission insert + count + retry-hint inputs) is one CTE statement
#   under the unchanged two-tier advisory lock.


def _rl_settings(**overrides: Any) -> Any:
    from taskq.settings import WorkerSettings

    base: dict[str, Any] = {"pg_dsn": "postgresql://u:p@h/d", "schema_name": "taskq_fake"}
    base.update(overrides)
    return WorkerSettings.load_from_dict(base)


async def test_bounded_token_bucket_acquire_is_four_round_trips() -> None:
    """BEGIN + set_config + the fused upsert + COMMIT, the bounded lock
    wait needs the transaction for the SET LOCAL to span the statement,
    and nothing more (the savepoint the savepoint-wrapped read needed is
    pure cost here, exactly as the keyed-enqueue pin above documents for
    its own bounded wait)."""
    from taskq.ratelimit.token_bucket import TokenBucket

    tb = TokenBucket(name="rt_tb", capacity=5, refill_per_second=1.0, backend="postgres")
    conn = _RecordingConn(
        {"tokens_after": [_Record({"tokens_after": 4.0, "granted": True, "last_used_at": None})]}
    )
    decision = await tb._acquire_pg(  # pyright: ignore[reportPrivateUsage]  # Why: the acquire is the unit under test; the public surface wraps it in Redis-fallback machinery a fake pool cannot satisfy.
        1.0,
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _rl_settings(),
    )
    assert decision.allowed is True
    assert decision.remaining == 4.0
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT set_config('lock_timeout', $1, tr",
        'INSERT INTO "taskq_fake".rate_limit_buck',
        "COMMIT",
    ], _shape(conn.wire)


async def test_indefinite_token_bucket_acquire_is_one_statement() -> None:
    """``lock_timeout_ms <= 0``: the fused acquire is one autocommit
    statement, no transaction to span (the pre-fused shape needed one
    for preseed + read + upsert), no GUC."""
    from taskq.ratelimit.token_bucket import TokenBucket

    tb = TokenBucket(name="rt_tb2", capacity=5, refill_per_second=1.0, backend="postgres")
    conn = _RecordingConn(
        {"tokens_after": [_Record({"tokens_after": 4.0, "granted": True, "last_used_at": None})]}
    )
    decision = await tb._acquire_pg(  # pyright: ignore[reportPrivateUsage]  # Why: as above.
        1.0,
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _rl_settings(),
        lock_timeout_ms=0.0,
    )
    assert decision.allowed is True
    assert _shape(conn.wire) == ['INSERT INTO "taskq_fake".rate_limit_buck'], _shape(conn.wire)


async def test_log_window_acquire_is_lock_plus_one_statement() -> None:
    """BEGIN + try-lock + the fused window statement + COMMIT: the whole
    locked critical section (prune + admission insert + count + retry
    inputs) is one statement under the advisory lock, the pre-fused
    shape spent DELETE + INSERT + COUNT as three more round trips inside
    the lock (plus a retry SELECT on denial), so lock hold time, the
    contention tail the two-tier lock exists to bound, is now one
    statement's execution."""
    from datetime import timedelta
    from uuid import UUID

    from taskq.ratelimit._sliding_window_pg import _acquire_pg_log
    from taskq.ratelimit.sliding_window import SlidingWindow

    sw = SlidingWindow(
        name="rt_sw", limit=4, window=timedelta(seconds=60), backend="postgres", style="log"
    )
    conn = _RecordingConn(
        {
            "pg_try_advisory_xact_lock": [_Record({"got": True})],
            "WITH pruned AS": [
                _Record(
                    {"inserted": True, "count_in_window": 0, "oldest_ts": None, "server_now": None}
                )
            ],
        }
    )
    decision = await _acquire_pg_log(
        sw,
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _rl_settings(),
        UUID("11111111-1111-1111-1111-111111111111"),
    )
    assert decision.allowed is True
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT pg_try_advisory_xact_lock(hashtex",
        'WITH pruned AS ( DELETE FROM "taskq_fake',
        "COMMIT",
    ], _shape(conn.wire)


async def test_bounded_gcra_acquire_is_four_round_trips() -> None:
    """The GCRA fused upsert rides the same bounded shape as the token
    bucket's: BEGIN + set_config + statement + COMMIT, no savepoint."""
    from datetime import timedelta

    from taskq.ratelimit._sliding_window_pg import _acquire_pg_gcra
    from taskq.ratelimit.sliding_window import SlidingWindow

    sw = SlidingWindow(
        name="rt_gcra", limit=4, window=timedelta(seconds=60), backend="postgres", style="gcra"
    )
    conn = _RecordingConn({"new_tat": [_Record({"new_tat": 15.25, "now_s": 15.0})]})
    decision = await _acquire_pg_gcra(
        sw,
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _rl_settings(),
    )
    assert decision.allowed is True
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT set_config('lock_timeout', $1, tr",
        'INSERT INTO "taskq_fake".rate_limit_buck',
        "COMMIT",
    ], _shape(conn.wire)


async def test_gcra_denial_adds_exactly_one_retry_hint_read() -> None:
    """A GCRA denial pays the fused statement plus one follow-up read
    (the retry hint's inputs and the kind-guard discriminator), the
    pre-fused denial already carried its hint from the locked SELECT;
    the fused denial's WHERE-gated upsert returns no row, so the hint
    comes from the read."""
    from datetime import timedelta

    from taskq.ratelimit._sliding_window_pg import _acquire_pg_gcra
    from taskq.ratelimit.sliding_window import SlidingWindow

    sw = SlidingWindow(
        name="rt_gcra_deny", limit=4, window=timedelta(seconds=60), backend="postgres", style="gcra"
    )
    conn = _RecordingConn(
        {
            "new_tat": [],  # the fused upsert: no row (denied)
            "deny_read": [_Record({"kind": "gcra", "tat": 100.0, "now_s": 50.0})],
        }
    )
    conn._responders["SELECT kind, state->>'tat'"] = [  # pyright: ignore[reportPrivateUsage]  # Why: seeding the denial follow-up read's responder on the recording double.
        _Record({"kind": "gcra", "tat": 100.0, "now_s": 50.0})
    ]
    decision = await _acquire_pg_gcra(
        sw,
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _rl_settings(),
    )
    assert decision.allowed is False
    assert decision.retry_after is not None and decision.retry_after > timedelta(0)
    shapes = _shape(conn.wire)
    assert shapes == [
        "BEGIN",
        "SELECT set_config('lock_timeout', $1, tr",
        'INSERT INTO "taskq_fake".rate_limit_buck',
        "COMMIT",
        # The deny read carries the standing tat as text: the guarded
        # Python conversion family (the PG state boundary) converts it, a
        # server-side ::float8 cast would crash the read with
        # NumericValueOutOfRangeError on a poisoned value.
        "SELECT kind, state->>'tat' AS tat, EXTRA",
    ], shapes


# ── Schedules by (actor, name) ────────────────────────────────────────────

_SCHEDULE_SQL = ScheduleSql.build(_SCHEMA_LABEL)
_BY_NAME_MARKER = "WHERE actor = $1 AND name = $2"


def _schedule_record() -> _Record:
    """Every column ``schedule_record_from_record`` reads."""
    return _Record(
        {
            "id": new_uuid(),
            "actor": "cron_actor",
            "name": "nightly",
            "cron_expr": "0 3 * * *",
            "timezone": "UTC",
            "dst_strategy": "skip",
            "payload_factory": None,
            "identity_key": None,
            "enabled": True,
            "disabled_by": None,
            "last_fired_at": None,
            "last_fire_error": None,
            "consecutive_failures": 0,
            "next_fire_at": _NOW,
            "metadata": {},
        }
    )


async def test_get_schedule_by_name_is_one_statement() -> None:
    """The by-key read spends exactly one indexed SELECT: no transaction
    around a single read, and no follow-up statement to materialise it."""
    conn = _RecordingConn({_BY_NAME_MARKER: [_schedule_record()]})
    record = await get_schedule_by_name(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEDULE_SQL,
        "cron_actor",
        "nightly",
    )

    assert record is not None
    assert (record.actor, record.name) == ("cron_actor", "nightly")
    assert len(conn.wire) == 1, _shape(conn.wire)
    assert _BY_NAME_MARKER in conn.wire[0]


async def test_delete_schedule_by_name_is_one_statement() -> None:
    """The by-key delete establishes existence from its own RETURNING row,
    so it costs one statement rather than a read plus a delete."""
    conn = _RecordingConn({_BY_NAME_MARKER: [_Record({"id": new_uuid()})]})
    deleted = await delete_schedule_by_name(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEDULE_SQL,
        "cron_actor",
        "nightly",
    )

    assert deleted is True
    assert len(conn.wire) == 1, _shape(conn.wire)
    assert conn.wire[0] == _SCHEDULE_SQL.delete_by_actor_name


# ── partitioned round-robin dispatch ─────────────────────────────────────


async def test_a_partitioned_round_robin_claim_is_one_statement() -> None:
    """The round-robin partition arm is still one atomic claim statement:
    partition headroom and max_concurrent_per_key admission are evaluated
    inside the claim, with no per-partition query and no wrapping
    transaction."""
    conn = _RecordingConn({_CLAIM_MARKER: [_job_record()]})
    cache = QueueStateCache()
    cache.store({_QUEUE: QueueState(mode="round_robin", paused=False)})

    rows = await _dispatch_batch(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SQL,
        2,
        5.0,
        _SCHEMA_LABEL,
        new_uuid(),
        [_QUEUE],
        10,
        _LEASE,
        queue_state_cache=cache,
    )

    assert len(rows) == 1
    assert conn.wire == [_SQL.dispatch_round_robin]
    assert "max_concurrent_per_key" in conn.wire[0]


# ── actor capacity cache ────────────────────────────────────────────────


class _BackendDeps:
    """Minimal deps surface for a PostgresBackend over the recording pool."""

    def __init__(self, pool: object) -> None:
        self.settings = SimpleNamespace(schema_name=_SCHEMA_LABEL)
        self.worker_pool = pool
        self.heartbeat_pool = pool
        self.dispatcher_pool = None


def _recording_backend(conn: _RecordingConn) -> PostgresBackend:
    return PostgresBackend(
        cast("Any", _BackendDeps(_RecordingPool(conn))),
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )


def _actor_snapshot_record() -> _Record:
    return _Record(
        {
            "actor": "approved",
            "queue": "review",
            "max_pending": 2,
            "default_priority": 3,
            "actor_tags": ["ci", "prod"],
        }
    )


async def test_stored_actor_defaults_single_flight_ttl_cache_reads_once_within_ttl() -> None:
    """Concurrent callers share one folded actor_config read, and every
    warm read or refresh inside the TTL issues no statement at all."""
    started = asyncio.Event()
    release = asyncio.Event()

    class _GatedConn(_RecordingConn):
        async def fetch(self, sql: str, *args: object) -> list[_Record]:
            self.wire.append(sql)
            started.set()
            await release.wait()
            return self._rows(sql, args)

    conn = _GatedConn(
        {
            "SELECT actor, queue, max_pending, default_priority, actor_tags": [
                _actor_snapshot_record()
            ]
        }
    )
    cache = ActorCapacityCache(_recording_backend(conn), actor_defaults="stored")

    first = asyncio.create_task(cache.effective_max_pending("approved", None))
    await started.wait()
    followers = [
        asyncio.create_task(cache.effective_max_pending("approved", None)) for _ in range(4)
    ]
    release.set()

    assert await asyncio.gather(first, *followers) == [2, 2, 2, 2, 2]
    assert cache.peek_actor_defaults("approved", literal_priority=9, literal_tags=("ref",)) == (
        3,
        ("ci", "prod"),
    )
    await cache.refresh()
    assert conn.wire == [_SQL.list_actor_snapshots]


async def test_resolve_actor_queue_warm_cache_hit_spends_no_query() -> None:
    """A warm snapshot answers stored and missing queue assignments with zero
    statements; the one folded read happens on the first resolve only."""
    conn = _RecordingConn(
        {
            "SELECT actor, queue, max_pending, default_priority, actor_tags": [
                _actor_snapshot_record()
            ]
        }
    )
    cache = ActorCapacityCache(_recording_backend(conn))

    assert await cache.resolve_actor_queue("approved", "declared") == "review"
    assert await cache.resolve_actor_queue("approved", "declared") == "review"
    assert await cache.resolve_actor_queue("unregistered", "declared") == "declared"
    assert conn.wire == [_SQL.list_actor_snapshots]


# ── dead-letter queue reads and redrive ─────────────────────────────────


def _dead_letter_record(*, state: str = "open") -> _Record:
    return _Record(
        {
            "dead_letter_id": new_uuid(),
            "source_job_id": new_job_id(),
            "source_attempt": 1,
            "source_finished_at": _NOW,
            "actor": "test_actor",
            "queue": _QUEUE,
            "error_class": "ValueError",
            "original_status": "failed",
            "dlq_reason": "failed",
            "owner_kind": "vanilla",
            "flow_id": None,
            "step_key": None,
            "has_batch_id": False,
            "entered_at": _NOW,
            "state": state,
            "request_id": None,
            "redriven_job_id": None,
            "closed_at": None,
            "closed_by": None,
            "close_reason": None,
        }
    )


async def test_a_dead_letter_page_is_one_keyset_statement() -> None:
    """The open-page read is one newest-first keyset SELECT on autocommit:
    no transaction around the read and no per-row follow-up."""
    entries = [_dead_letter_record(), _dead_letter_record()]
    conn = _RecordingConn({"dead_letter_id, source_job_id, source_attempt": entries})

    page = await _list_dead_letters(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
        DeadLetterFilter(),
        limit=25,
        cursor=None,
    )

    assert [item.dead_letter_id for item in page.entries] == [
        entry["dead_letter_id"] for entry in entries
    ]
    assert _shape(conn.wire) == ["dlq_list"]
    sql = conn.wire[0]
    assert "WHERE state = 'open'" in sql
    assert "ORDER BY entered_at DESC, dead_letter_id DESC" in sql
    assert sql.endswith("LIMIT $1")


async def test_a_dead_letter_summary_is_one_bounded_sample_in_one_transaction() -> None:
    """The depth and oldest-age snapshot is one planner-controlled sample
    statement inside one read-only transaction, with no separate count or
    age query."""
    sample = _Record({"depth": 3, "oldest_open_at": _NOW, "oldest_age_seconds": 12.5})
    conn = _RecordingConn({"SELECT depth_arm.depth": [sample]})

    summary = await _dead_letter_summary(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
        sample_cap=2,
        timeout=1.0,
    )

    assert (summary.installed, summary.open_count, summary.truncated) == (True, 2, True)
    assert summary.oldest_open_age_seconds == 12.5
    assert _shape(conn.wire) == [
        "BEGIN",
        "statement_timeout_bound",
        "dlq_plan_controls",
        "SAVEPOINT",
        "dlq_summary_sample",
        "RELEASE",
        "COMMIT",
    ]


async def test_redrive_is_clone_close_and_wake_in_one_bounded_transaction() -> None:
    """One redrive spends one GUC capture, one locked entry read, one source
    read, and one clone/close/wake unit inside its nested savepoint, with no
    re-read of the entry or extra wake statement."""
    entry = _dead_letter_record()
    source = _Record(
        {
            "attempt": 1,
            "finished_at": _NOW,
            "step_key": None,
            "retry_kind": "transient",
            "deadline_elapsed": False,
            "source_has_batch_id": False,
            "source_flow_id": None,
        }
    )
    bounds = _Record(
        {
            "prev_statement_timeout": "0",
            "prev_transaction_timeout": "0",
            "prev_transaction_timeout_ms": 0,
            "applied_statement_timeout_ms": 120_000,
        }
    )
    clone_id = new_uuid()
    conn = _RecordingConn(
        {
            "WHERE dead_letter_id = $1 FOR UPDATE": [entry],
            "WITH p AS MATERIALIZED": [bounds],
            "AS source_flow_id": [source],
            "redriven_from_job_id": [_Record({"id": clone_id})],
        },
        execute_results={"SET state = 'redriven'": "UPDATE 1"},
    )

    outcome = await _redrive_dead_letter(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
        entry["dead_letter_id"],  # type: ignore[arg-type]  # Why: the record fixture's UUID value.
        actor_by="ops",
    )

    assert (outcome.status, outcome.redriven_job_id) == ("redriven", clone_id)
    assert _shape(conn.wire) == [
        "BEGIN",
        "batch_guc_bound",
        "dlq_entry_lock",
        "dlq_read_source",
        "SAVEPOINT",
        "dlq_clone_insert",
        "dlq_close_redriven",
        "dlq_wake_moved",
        "RELEASE",
        "COMMIT",
    ]


# ── lifecycle event pages ───────────────────────────────────────────────


async def test_a_watch_events_page_is_one_autocommit_statement() -> None:
    """Each watch_events page read is one autocommit statement carrying both
    the keyset page and its cursor metadata; no transaction wraps the page
    and no follow-up query materialises the rows."""
    job_id = new_job_id()
    conn = _RecordingConn(
        {
            "WITH raw_page AS (": [
                _Record(
                    {
                        "event_id": 7,
                        "job_id": job_id,
                        "occurred_at": _NOW,
                        "kind": "state_change",
                        "detail": "{}",
                        "next_cursor": 8,
                        "has_more": False,
                    }
                ),
                _Record(
                    {
                        "event_id": 8,
                        "job_id": job_id,
                        "occurred_at": _NOW,
                        "kind": "state_change",
                        "detail": "{}",
                        "next_cursor": 8,
                        "has_more": False,
                    }
                ),
            ]
        }
    )

    batch = await _recording_backend(conn).poll_job_events(5, limit=10)

    assert [event.event_id for event in batch.events] == [7, 8]
    assert (batch.next_cursor, batch.has_more) == (8, False)
    assert conn.wire == [_SQL.poll_job_events]


# ── workflow create, claim and finalize ──────────────────────────────────


async def _simple_step(ctx: StepContext) -> int:
    del ctx
    return 1


async def _chain_step(ctx: StepContext, value: int) -> int:
    del ctx
    return value + 1


def _simple_workflow(name: str) -> tuple[WorkflowApp, Any]:
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[int]:
        first = step(_simple_step, key="first")
        second = step(_chain_step, first, key="second")
        return build(step(_chain_step, second, key="third"))

    return app, app.get(name)


def _flow_claim_record(flow_id: UUID | None = None) -> _Record:
    return _Record(
        {
            "existed": False,
            "id": flow_id or new_uuid(),
            "status": "pending",
            "required_worker_schema": None,
        }
    )


async def test_create_flow_spends_one_transaction_and_two_set_based_writes() -> None:
    """A static create is one transaction with a single root claim and the
    two set-based node/edge writes: no per-node insert and no extra read."""
    _, compiled = _simple_workflow("rt_budget_create")
    conn = _RecordingConn({"run_epoch, created_at)": [_flow_claim_record()]})
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow()

    assert (claim.created, claim.status) == (True, "running")
    assert _shape(conn.wire) == [
        "BEGIN",
        "claim_flow_run",
        "static_nodes_insert",
        "edge_insert",
        "root_start",
        "COMMIT",
    ]


async def test_create_flow_unique_for_admission_is_one_lock_and_preflight_before_create() -> None:
    """The windowed-dedupe admission path takes its identity lock and
    preflight once before the graph writes in the same single transaction; a
    clear window adds no second lock or count read."""
    _, compiled = _simple_workflow("rt_budget_unique_for")
    conn = _RecordingConn(
        {
            "pg_try_advisory_xact_lock": [_Record({"pg_try_advisory_xact_lock": True})],
            "AND identity_key = $2": [],
            "run_epoch, created_at)": [_flow_claim_record()],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow(identity_key="tenant-1", unique_for=timedelta(seconds=30))

    assert claim.created is True
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT pg_try_advisory_xact_lock(hashtex",
        "unique_for_preflight",
        "claim_flow_run",
        "static_nodes_insert",
        "edge_insert",
        "root_start",
        "COMMIT",
    ]


async def test_create_flow_unique_for_hit_skips_capacity_and_create_writes() -> None:
    """A committed window match returns after its identity lock and one
    preflight. Even with a run cap declared, it takes no capacity lock and
    spends no count, root, node, or edge statement."""
    _, compiled = _simple_workflow("rt_budget_unique_for_hit")
    existing_id = new_uuid()
    lock_keys: list[str] = []

    def _grant_lock(*args: object) -> list[_Record]:
        lock_keys.append(str(args[0]))
        return [_Record({"pg_try_advisory_xact_lock": True})]

    conn = _RecordingConn(
        {
            "pg_try_advisory_xact_lock": _grant_lock,
            "AND identity_key = $2": [
                _Record(
                    {
                        "id": existing_id,
                        "status": "running",
                        "required_worker_schema": None,
                    }
                )
            ],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow(
        identity_key="tenant-1",
        unique_for=timedelta(seconds=30),
        max_active_runs=1,
    )

    assert (claim.created, claim.flow_id, claim.dedup_reason) == (
        False,
        existing_id,
        "unique_for",
    )
    assert lock_keys == [f"taskq:wf:unique_for:{_SCHEMA_LABEL}:rt_budget_unique_for_hit:tenant-1"]
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT pg_try_advisory_xact_lock(hashtex",
        "unique_for_preflight",
        "COMMIT",
    ]


async def test_create_flow_max_active_runs_admission_is_one_lock_and_count_before_create() -> None:
    """The active-run admission path takes its workflow lock and one live
    root count before the graph writes in the same single transaction; no
    per-node or extra admission query is added."""
    _, compiled = _simple_workflow("rt_budget_max_active")
    conn = _RecordingConn(
        {
            "pg_try_advisory_xact_lock": [_Record({"pg_try_advisory_xact_lock": True})],
            "SELECT count(*)::int\nFROM taskq.jobs": [_Record({"count": 0})],
            "run_epoch, created_at)": [_flow_claim_record()],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow(max_active_runs=2)

    assert claim.created is True
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT pg_try_advisory_xact_lock(hashtex",
        "active_run_count",
        "claim_flow_run",
        "static_nodes_insert",
        "edge_insert",
        "root_start",
        "COMMIT",
    ]


async def test_create_flow_max_active_runs_refusal_stops_before_graph_writes() -> None:
    """An at-cap count refuses the create after its lock and count, rolling
    back without a root, node, or edge write."""
    _, compiled = _simple_workflow("rt_budget_max_active_refusal")
    conn = _RecordingConn(
        {
            "pg_try_advisory_xact_lock": [_Record({"pg_try_advisory_xact_lock": True})],
            "SELECT count(*)::int\nFROM taskq.jobs": [_Record({"count": 2})],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    with pytest.raises(MaxActiveRunsExceededError) as exc_info:
        await runner.create_flow(max_active_runs=2)

    assert (exc_info.value.active_runs, exc_info.value.max_active_runs) == (2, 2)
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT pg_try_advisory_xact_lock(hashtex",
        "active_run_count",
        "ROLLBACK",
    ]


async def test_create_flow_combined_admission_orders_identity_then_capacity_locks() -> None:
    """A window miss proceeds through capacity admission in the same
    transaction: identity lock and preflight, capacity lock and count, then
    the unchanged set-based create. The separate admission pins cannot catch
    a regression in this composed path."""
    _, compiled = _simple_workflow("rt_budget_combined_admission")
    lock_keys: list[str] = []

    def _grant_lock(*args: object) -> list[_Record]:
        lock_keys.append(str(args[0]))
        return [_Record({"pg_try_advisory_xact_lock": True})]

    conn = _RecordingConn(
        {
            "pg_try_advisory_xact_lock": _grant_lock,
            "AND identity_key = $2": [],
            "SELECT count(*)::int\nFROM taskq.jobs": [_Record({"count": 0})],
            "run_epoch, created_at)": [_flow_claim_record()],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow(
        identity_key="tenant-1",
        unique_for=timedelta(seconds=30),
        max_active_runs=2,
    )

    assert claim.created is True
    assert lock_keys == [
        f"taskq:wf:unique_for:{_SCHEMA_LABEL}:rt_budget_combined_admission:tenant-1",
        f"taskq:wf:max_active_runs:{_SCHEMA_LABEL}:rt_budget_combined_admission",
    ]
    assert _shape(conn.wire) == [
        "BEGIN",
        "SELECT pg_try_advisory_xact_lock(hashtex",
        "unique_for_preflight",
        "SELECT pg_try_advisory_xact_lock(hashtex",
        "active_run_count",
        "claim_flow_run",
        "static_nodes_insert",
        "edge_insert",
        "root_start",
        "COMMIT",
    ]


def _ledger_claim_record(flow_id: UUID, job_id: UUID, step_key: str) -> _Record:
    return _Record(
        {
            "id": new_uuid(),
            "flow_id": flow_id,
            "job_id": job_id,
            "step_key": step_key,
            "map_index": None,
            "attempt": 1,
            "status": "running",
            "result": None,
            "error_class": None,
            "error_message": None,
            "updated_at": _NOW,
        }
    )


async def test_claim_step_ledger_is_one_autocommit_statement() -> None:
    """The iteration/step ledger claim is one idempotent INSERT ... ON
    CONFLICT ... RETURNING statement on autocommit."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_id = JobId(new_uuid())
    job_id = JobId(new_uuid())
    record = _ledger_claim_record(flow_id, job_id, "only")
    conn = _RecordingConn({"INSERT INTO taskq.wf_step_ledger": [record]})

    claim = await claim_step_ledger(
        conn,  # type: ignore[arg-type]  # Why: duck-typed recording connection.
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_key="only",
        map_index=None,
        attempt=1,
        claim_epoch=1,
    )

    assert (claim.ledger_id, claim.claimed_at) == (record["id"], _NOW)
    assert conn.wire == [wsql.ledger_claim]


async def test_claim_step_ledger_if_live_is_one_autocommit_statement() -> None:
    """The attempt-entry ledger claim adds its liveness guard inside the
    same single autocommit INSERT ... ON CONFLICT ... RETURNING statement."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_id = JobId(new_uuid())
    job_id = JobId(new_uuid())
    record = _ledger_claim_record(flow_id, job_id, "only")
    conn = _RecordingConn({"INSERT INTO taskq.wf_step_ledger": [record]})

    claim = await claim_step_ledger_if_live(
        conn,  # type: ignore[arg-type]  # Why: duck-typed recording connection.
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_key="only",
        map_index=None,
        attempt=1,
        claim_epoch=1,
        code_version="code-v1",
    )

    assert claim is not None
    assert (claim.ledger_id, claim.claimed_at) == (record["id"], _NOW)
    assert conn.wire == [wsql.ledger_claim_if_live]


async def test_finalize_node_spends_two_fenced_transactions_with_no_extra_reads() -> None:
    """A node finalize spends tx1 (root lock, node flags, terminal CAS,
    ledger terminal) and tx2 (one guarded decrement), with no follow-up read
    when nothing fires."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_id = JobId(new_uuid())
    job_id = JobId(new_uuid())
    ledger_id = JobId(new_uuid())
    conn = _RecordingConn(
        {
            "AS workflow_name, (metadata ? 'wf_chain_barrier')": [
                _Record(
                    {
                        "status": "running",
                        "run_epoch": 1,
                        "workflow_name": "rt_budget_finalize",
                        "chain_barrier": False,
                    }
                )
            ],
            "SELECT (metadata ? 'wf_after_terminal_effect') AS durable_effect": [
                _Record(
                    {
                        "durable_effect": False,
                        "cancel_requested": False,
                        "peer_cancelled": False,
                    }
                )
            ],
            "-- THE RESERVATION CAPTURE": [_Record({"id": job_id})],
            "SET deps_pending = j.deps_pending - 1": [],
        },
        execute_results={"UPDATE taskq.wf_step_ledger\nSET status = $2": "UPDATE 1"},
    )

    result = await finalize_node(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        step_key="only",
        worker_id=JobId(new_uuid()),
        attempt=1,
        claim_epoch=1,
        outcome="succeeded",
        result={"ok": True},
        ledger_id=ledger_id,
        ledger_claimed_at=_NOW,
    )

    assert result.applied is True
    assert result.outcome == "succeeded"
    assert _shape(conn.wire) == [
        "BEGIN",
        "finalize_root_lock",
        "finalize_node_flags",
        "terminal_mark",
        "ledger_terminal_by_id",
        "COMMIT",
        "BEGIN",
        "decrement",
        "COMMIT",
    ]


# ── caller-owned emit, waits, barriers and terminal hooks ────────────────


def _emit_child(index: int) -> EmitChild:
    return EmitChild(
        step_key="leaf",
        actor="wf",
        queue=_QUEUE,
        payload={"index": index},
        trace_id=f"trace-{index}",
        map_index=index,
    )


async def test_emit_batch_with_caller_conn_spends_no_pool_checkout_and_constant_tx_shape(
    monkeypatch: Any,
) -> None:
    """A caller-owned page joins the caller's transaction with one savepoint,
    one admission lock, and the fixed children/edges/cursor statement trio per
    chunk. Ordinary pages repeat that shape with no pool checkout once the
    target is primed and no transaction of their own."""
    import taskq.workflows._emit as emit_mod

    monkeypatch.setattr(
        emit_mod,
        "_POOL_TARGETS",
        {},
    )  # pyright: ignore[reportPrivateUsage]  # Why: isolate the per-pool target cache for this recording pool.
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_id = JobId(new_uuid())
    source_id = JobId(new_uuid())
    worker_id = JobId(new_uuid())
    conn = _AsyncpgRecordingConn(
        {
            "SELECT pg_catalog.current_database() AS database": [
                _Record({"database": "taskq", "cluster_id": 1})
            ],
            "SELECT pg_catalog.current_setting('transaction_isolation') AS isolation": [
                _Record(
                    {
                        "isolation": "read committed",
                        "read_only": "off",
                        "database": "taskq",
                        "cluster_id": 1,
                    }
                )
            ],
            "wf_caller_emit_hold": [_Record({"id": source_id})],
        }
    )
    pool = _RecordingPool(conn)
    await emit_mod.prime_pool_target(cast("Any", pool))
    pool.acquires = 0
    conn.wire.clear()

    async with conn.transaction():
        await emit_batch(
            cast("Any", pool),
            wsql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker_id,
            attempt=1,
            claim_epoch=1,
            children=[_emit_child(0)],
            cursor={"page": 0},
            conn=conn,
            claim_lease=timedelta(seconds=30),
        )
        first_page_shape = _shape(conn.wire)[1:]
        await emit_batch(
            cast("Any", pool),
            wsql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker_id,
            attempt=1,
            claim_epoch=1,
            children=[_emit_child(1), _emit_child(2)],
            cursor={"page": 1},
            conn=conn,
            claim_lease=timedelta(seconds=30),
        )

    assert first_page_shape == [
        "caller_transaction_preflight",
        "SAVEPOINT",
        "emit_admission_lock",
        "emit_children",
        "emit_edges",
        "emit_cursor_caller_tx",
        "RELEASE",
    ]
    assert _shape(conn.wire) == [
        "BEGIN",
        *first_page_shape,
        *first_page_shape,
        "COMMIT",
    ]
    assert pool.acquires == 0


class Approval(BaseModel):
    verdict: str


async def test_wait_signal_delivered_answer_replay_is_five_autocommit_statements() -> None:
    """The replayed-answer path marks the ledger, reads the shape/marker and
    answer queue, and advances the claim marker with exactly five autocommit
    statements and no wrapping transaction."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_id = JobId(new_uuid())
    job_id = JobId(new_uuid())
    ledger_id = JobId(new_uuid())
    conn = _RecordingConn(
        {
            "SELECT metadata->>'kind' AS kind": [_Record({"kind": "step", "iteration": None})],
            "SELECT metadata->$2::text AS marker": [_Record({"marker": None})],
            "AND status = 'delivered' ORDER BY hold_epoch": [
                _Record({"id": new_uuid(), "payload": '{"verdict":"ok"}', "hold_epoch": 2})
            ],
            "SET metadata = metadata || $3::jsonb": [_Record({"id": job_id})],
        }
    )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=job_id,
        node_key="gate",
        attempt=1,
        claim_epoch=1,
        pool=_RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        wsql=wsql,
        input=None,
        ledger_id=ledger_id,
        workflow_name="rt_budget_wait",
    )

    outcome = await ctx.wait_signal(Approval)

    assert outcome == Approval(verdict="ok")
    assert _shape(conn.wire) == [
        "ledger_await",
        "wait_job_shape",
        "wait_marker_read",
        "wait_answer_queue",
        "wait_marker_write",
    ]


async def test_wait_signal_hold_mint_spends_bounded_reads_and_one_mint_transaction() -> None:
    """A fresh wait reads the shape, cursor, answer, standing-hold, abandoned
    face and epoch exactly once each, then parks and inserts the hold in one
    transaction with one create notification."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_id = JobId(new_uuid())
    job_id = JobId(new_uuid())
    ledger_id = JobId(new_uuid())
    conn = _RecordingConn(
        {
            "SELECT metadata->>'kind' AS kind": [_Record({"kind": "step", "iteration": None})],
            "SELECT metadata->$2::text AS marker": [_Record({"marker": None})],
            "AND status = 'delivered' ORDER BY hold_epoch": [],
            "SELECT id, signal_name, expires_at FROM taskq.wf_signals": [],
            "status = 'abandoned' ORDER BY hold_epoch DESC": [],
            "SELECT COALESCE(MAX(hold_epoch), 0) + 1": [_Record({"epoch": 1})],
            "SELECT now() + ($1::double precision * interval '1 second')": [
                _Record({"deadline": _NOW})
            ],
            "budget_paused = CASE WHEN metadata @>": [_Record({"id": job_id})],
            "INSERT INTO taskq.wf_signals\n    (id, workflow_id, node_key": [
                _Record({"created_at": _NOW})
            ],
        }
    )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=job_id,
        node_key="gate",
        attempt=1,
        claim_epoch=1,
        pool=_RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        wsql=wsql,
        input=None,
        ledger_id=ledger_id,
        workflow_name="rt_budget_wait_mint",
    )

    try:
        await ctx.wait_signal(Approval, timeout_s=timedelta(seconds=30))
    except NodeHeldError as held:
        assert held.signal_names == ("Approval",)
    else:
        raise AssertionError("a fresh wait must mint a hold and unwind as NodeHeldError")

    assert _shape(conn.wire) == [
        "ledger_await",
        "wait_job_shape",
        "wait_marker_read",
        "wait_answer_queue",
        "wait_held_read",
        "wait_abandoned_read",
        "wait_epoch_read",
        "hold_deadline",
        "BEGIN",
        "hold_park_node",
        "hold_insert",
        "hold_notify",
        "COMMIT",
    ]


async def test_chain_barrier_settle_is_candidate_read_lock_settle_and_wake() -> None:
    """The reactive barrier settle spends one candidate read, one candidate
    lock, one atomic settle, and one batched queue wake, in that order."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_id = JobId(new_uuid())
    barrier_ids = [JobId(new_uuid()), JobId(new_uuid())]
    conn = _RecordingConn(
        {
            "SELECT j.id\nFROM taskq.jobs j\nLEFT JOIN LATERAL": [
                _Record({"id": barrier_id}) for barrier_id in barrier_ids
            ],
            "WITH armed AS (": [
                _Record(
                    {
                        "released": 2,
                        "fenced_failed_parent": 0,
                        "fenced_flow_dead": 0,
                        "cancelled_source": 0,
                        "released_ids": barrier_ids,
                        "released_flow_ids": [flow_id, flow_id],
                        "failed_parent_ids": [],
                        "failed_parent_flow_ids": [],
                        "flow_dead_ids": [],
                        "flow_dead_flow_ids": [],
                        "cancelled_source_ids": [],
                        "cancelled_source_flow_ids": [],
                        "released_queues": [_QUEUE],
                    }
                )
            ],
            "WHERE j.id = ANY($1::uuid[])\n  AND j.status = 'pending'": [
                _Record({"id": barrier_id}) for barrier_id in barrier_ids
            ],
        }
    )

    settled = await settle_flow_chain_barriers(
        conn,  # type: ignore[arg-type]  # Why: duck-typed recording connection.
        wsql,
        flow_id=flow_id,
    )

    assert (settled.released, settled.released_ids) == (2, tuple(barrier_ids))
    assert _shape(conn.wire) == [
        "barrier_settle_candidate_read",
        "barrier_lock_candidates",
        "barrier_settle",
        "wake_queues",
    ]


async def test_on_terminal_settlement_is_one_bounded_batch_read_and_write() -> None:
    """The backstop settles a bounded batch with one candidate read and one
    batched intent write in a single transaction, not one write per run."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_ids = [JobId(new_uuid()), JobId(new_uuid())]
    conn = _RecordingConn(
        {
            "FOR UPDATE OF r SKIP LOCKED": [
                _Record(
                    {
                        "id": flow_id,
                        "status": "succeeded",
                        "run_epoch": 1,
                        "idempotency_key": f"flow:{flow_id}",
                        "identity_key": None,
                        "trace_id": None,
                        "created_at": _NOW,
                        "finished_at": _NOW,
                        "error_class": None,
                        "error_message": None,
                        "flow_name": "rt_budget_terminal",
                        "binding_template": {
                            "step_key": "__flow__.on_terminal",
                            "actor": "hook",
                            "queue": "hooks",
                            "payload": None,
                            "map_index": None,
                        },
                        "failed_node_key": None,
                        "terminal_node_key": "only",
                    }
                )
                for flow_id in flow_ids
            ],
            "WITH target AS (\n    SELECT * FROM unnest": [_Record({"count": 2})],
        }
    )

    settled = await settle_terminal_hooks(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        wsql,
        batch_size=10,
    )

    assert settled == 2
    assert _shape(conn.wire) == [
        "BEGIN",
        "terminal_hooks_batch",
        "terminal_hook_settle",
        "COMMIT",
    ]


async def test_read_map_aggregate_is_one_ordered_child_read() -> None:
    """The map aggregate read fetches the succeeded child results in one
    ordered query and runs the aggregate in Python without a second read."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    conn = _RecordingConn(
        {
            "FROM taskq.jobs\nWHERE parent_id = $1::uuid AND status = 'succeeded'": [
                _Record(
                    {
                        "id": new_job_id(),
                        "step_key": "media.item:a.Item",
                        "status": "succeeded",
                        "result": '{"value": 1}',
                        "fork_seeded": False,
                    }
                ),
                _Record(
                    {
                        "id": new_job_id(),
                        "step_key": "media.item:a.Item",
                        "status": "succeeded",
                        "result": '{"value": 2}',
                        "fork_seeded": False,
                    }
                ),
            ]
        }
    )

    read = await read_map_aggregate(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        wsql,
        JobId(new_uuid()),
        JobId(new_uuid()),
        fn=sum,
    )

    assert (read.value, read.children) == (3, 2)
    assert conn.wire == [wsql.progress_child_results]
    assert _shape(conn.wire) == ["map_child_results"]
    assert conn.wire[0].rstrip().endswith("ORDER BY id")


# ── RunReviewer round trips ──────────────────────────────────────────────

_BODY_COLUMN_READ = re.compile(r"\b(?:j|ja|jb|p|a|b)\.(?:payload|result)\b(?!\s+IS\s+NOT\s+NULL)")
_TX_TOKENS = frozenset(
    {"BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "ROLLBACK TO SAVEPOINT"}
)


def _review_statements(wire: list[str]) -> list[str]:
    return [sql for sql in wire if sql not in _TX_TOKENS and "set_config(" not in sql]


def _assert_no_body_columns(statements: list[str]) -> None:
    for sql in statements:
        assert _BODY_COLUMN_READ.search(sql) is None, sql
        assert "payload" not in sql, sql


def _review_root_record(run_id: UUID) -> _Record:
    return _Record(
        {
            "id": run_id,
            "actor": "wf",
            "queue": _QUEUE,
            "status": "running",
            "created_at": _NOW,
            "started_at": None,
            "finished_at": None,
            "cancel_requested_at": None,
            "error_class": None,
            "error_message": None,
            "workflow": "rt_budget_review",
            "parent_flow_id_text": None,
            "parent_node_id_text": None,
            "parent_step_key": None,
            "forked_from_run_id_text": None,
        }
    )


async def test_run_reviewer_summary_is_four_metadata_queries_without_bodies() -> None:
    """The run summary is one read-only transaction with the four metadata
    queries in order, projecting neither payload nor result."""
    run_id = new_uuid()
    conn = _RecordingConn(
        {
            "j.metadata->>'parent_step_key'": [_review_root_record(run_id)],
            "WITH grouped AS (": [
                _Record(
                    {
                        "step_count": 1,
                        "has_running": False,
                        "has_unabsorbed_failed": False,
                        "has_blocked": False,
                        "all_complete": True,
                        "has_cancelled": False,
                        "steps_by_status": {"succeeded": 1},
                    }
                )
            ],
            "ORDER BY (status = 'held') DESC": [],
            "WITH receipt_children AS (": [],
        }
    )

    review = await RunReviewer(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
    ).get_run(run_id)

    assert review is not None
    assert (review.step_count, review.steps_by_status) == (1, {"succeeded": 1})
    assert _shape(conn.wire) == [
        "BEGIN",
        "statement_timeout_bound",
        "review_run_root",
        "review_run_node_summary",
        "review_run_holds",
        "review_child_flows",
        "COMMIT",
    ]
    statements = _review_statements(conn.wire)
    _assert_no_body_columns(statements)
    assert not any("result" in sql for sql in statements)


def _review_step_target_record(job_id: UUID) -> _Record:
    return _Record(
        {
            "id": job_id,
            "step_key": "join",
            "map_index": None,
            "status": "succeeded",
            "attempt": 1,
            "max_attempts": 3,
            "parent_id": None,
            "created_at": _NOW,
            "started_at": None,
            "finished_at": None,
            "error_class": None,
            "error_message": None,
            "blocking_reason": None,
            "wf_route": None,
            "wf_skip": None,
            "wf_exit": None,
            "wf_loop_outcome": None,
            "wf_cache_hit": None,
            "wf_collect_truncated": None,
            "wf_result_hash": None,
            "result_size_bytes": 10,
            "has_result": True,
            "payload": '{"wf_args": []}',
            "result": '{"value": 1}',
            "workflow": "rt_budget_review",
        }
    )


async def test_run_reviewer_step_io_hydrates_parents_in_bounded_batches() -> None:
    """The step I/O view reads one manifest and hydrates its selected parents
    in 16-row batches inside the read session: 17 parents are two hydration
    queries, never one query per parent and never an unbounded batch."""
    run_id = new_uuid()
    job_id = new_uuid()
    parents = [new_job_id() for _ in range(17)]
    manifest = [
        _Record(
            {
                "id": parent_id,
                "step_key": f"parent-{index}",
                "map_index": None,
                "status": "succeeded",
                "result_size_bytes": 10,
                "result_missing": False,
            }
        )
        for index, parent_id in enumerate(parents)
    ]
    hydrate_sizes: list[int] = []

    def _hydrate(*args: object) -> list[_Record]:
        ids = cast("list[UUID]", args[0])
        hydrate_sizes.append(len(ids))
        return [_Record({"id": parent_id, "result": '{"value": 1}'}) for parent_id in ids]

    conn = _RecordingConn(
        {
            "j.finished_at, j.error_class, j.error_message, j.metadata->>'blocking_reason'": [
                _review_step_target_record(job_id)
            ],
            "WHERE l.job_id = $1::uuid AND l.status = 'failed'": [],
            "WHERE l.job_id = $1::uuid AND l.status IN ('succeeded', 'failed')": [
                _Record({"attempt": 1, "status": "succeeded", "capture": None})
            ],
            'FROM "taskq".wf_edge e': manifest,
            'SELECT id, result\nFROM "taskq".jobs\nWHERE id = ANY($1::uuid[])': _hydrate,
        }
    )

    view = await RunReviewer(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
    ).get_step_io_view(run_id, "join")

    assert view is not None
    assert len(view.upstream) == 17
    assert hydrate_sizes == [16, 1]
    assert _shape(conn.wire) == [
        "BEGIN",
        "statement_timeout_bound",
        "review_step_target",
        "review_capture_failed_read",
        "review_capture_read",
        "review_parent_manifest",
        "review_hydrate_parents",
        "review_hydrate_parents",
        "COMMIT",
    ]


def _diff_pair_record(
    step_key: str,
    a_id: UUID,
    b_id: UUID,
    *,
    total_steps: int = 1,
) -> _Record:
    return _Record(
        {
            "step_key": step_key,
            "map_index": None,
            "total_steps": total_steps,
            "a_id": a_id,
            "a_status": "succeeded",
            "a_error_class": None,
            "a_error_message": None,
            "a_code_version": "v1",
            "a_result_size_bytes": 10,
            "a_result_present": True,
            "a_wf_result_hash": None,
            "a_wf_fork_seed": None,
            "a_wf_route": None,
            "a_wf_skip": None,
            "a_wf_exit": None,
            "a_wf_loop_outcome": None,
            "a_wf_collect_truncated": None,
            "a_blocking_reason": None,
            "b_id": b_id,
            "b_status": "succeeded",
            "b_error_class": None,
            "b_error_message": None,
            "b_code_version": "v1",
            "b_result_size_bytes": 10,
            "b_result_present": True,
            "b_wf_result_hash": None,
            "b_wf_fork_seed": None,
            "b_wf_route": None,
            "b_wf_skip": None,
            "b_wf_exit": None,
            "b_wf_loop_outcome": None,
            "b_wf_collect_truncated": None,
            "b_blocking_reason": None,
        }
    )


def _diff_edge_records(ids: list[UUID], *, parents_hash: str = "h") -> list[_Record]:
    return [_Record({"child_id": job_id, "parents_hash": parents_hash}) for job_id in ids]


async def test_run_reviewer_default_diff_uses_no_body_columns_and_one_edge_read() -> None:
    """The default run diff reads the paired step metadata and one parent
    edge aggregate, projecting no payload and no raw result column and
    running no value comparison."""
    run_a = JobId(new_uuid())
    run_b = JobId(new_uuid())
    a_id = new_job_id()
    b_id = new_job_id()
    conn = _RecordingConn(
        {
            "FROM paired p": [_diff_pair_record("only", a_id, b_id)],
            "SELECT e.child_id,": _diff_edge_records([a_id, b_id]),
        }
    )

    diff = await RunReviewer(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
    ).diff_runs(run_a, run_b)

    assert [step.value_status for step in diff.steps] == ["unknown"]
    assert _shape(conn.wire) == [
        "BEGIN",
        "statement_timeout_bound",
        "review_diff_steps",
        "review_diff_edges",
        "COMMIT",
    ]
    statements = _review_statements(conn.wire)
    _assert_no_body_columns(statements)
    assert not any("a.result = b.result" in sql for sql in statements)


async def test_run_reviewer_value_targets_run_one_batched_equality_query() -> None:
    """Two unknown value targets resolve through one batched SQL equality
    query over parallel arrays, with the structural reads unchanged and no
    per-target round trip."""
    run_a = JobId(new_uuid())
    run_b = JobId(new_uuid())
    a_branch, b_branch = new_job_id(), new_job_id()
    a_tail, b_tail = new_job_id(), new_job_id()
    conn = _RecordingConn(
        {
            "FROM paired p": [
                _diff_pair_record("branch", a_branch, b_branch, total_steps=2),
                _diff_pair_record("tail", a_tail, b_tail, total_steps=2),
            ],
            "SELECT e.child_id,": [
                *_diff_edge_records([a_branch, b_branch], parents_hash="h1"),
                *_diff_edge_records([a_tail, b_tail], parents_hash="h2"),
            ],
            "SELECT t.ord,\n       (a.result IS NOT NULL": [
                _Record({"ord": 0, "available": True, "equal": True}),
                _Record({"ord": 1, "available": True, "equal": False}),
            ],
        }
    )

    diff = await RunReviewer(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
    ).diff_runs(run_a, run_b, value_targets=["branch", "tail"])

    assert {step.step_key: step.value_status for step in diff.steps} == {
        "branch": "equal",
        "tail": "different",
    }
    assert _shape(conn.wire) == [
        "BEGIN",
        "statement_timeout_bound",
        "review_diff_steps",
        "review_diff_edges",
        "review_compare_results",
        "COMMIT",
    ]
    comparisons = [sql for sql in conn.wire if "a.result = b.result" in sql]
    assert len(comparisons) == 1
    assert "unnest($1::int[], $2::uuid[], $3::uuid[])" in comparisons[0]
