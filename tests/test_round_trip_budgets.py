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
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_job_id, new_uuid
from taskq._sql_render import render as render_wf_sql
from taskq.backend._dispatch import QueueState, QueueStateCache, _dispatch_batch
from taskq.backend._dlq import (
    _clone_sql,
    _close_redriven_sql,
    _redrive_dead_letter,
    _source_sql,
    _wake_moved_clone_sql,
)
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
from taskq.dlq import (
    _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE,
    DEAD_LETTER_SAMPLE_PLAN_CONTROLS_SQL,
    DeadLetterFilter,
)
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
from taskq.workflows._effects import (
    RUN_TERMINAL_HOOK_SETTLE_SQL,
    RUN_TERMINAL_HOOK_SUBS,
    RUN_TERMINAL_HOOKS_BATCH_SQL,
    RUN_TERMINAL_HOOKS_FOR_SQL,
    settle_terminal_hooks,
)
from taskq.workflows._emit import (
    CALLER_TRANSACTION_PREFLIGHT_SQL,
    POOL_TARGET_SQL,
    emit_batch,
)
from taskq.workflows._progress_read import read_map_aggregate
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sql_diff import diff_sql
from taskq.workflows._sql_finalize import STATIC_NODES_INSERT_SQL
from taskq.workflows._sql_fork import fork_sql
from taskq.workflows._sql_review import review_sql
from taskq.workflows._types import EmitChild
from taskq.workflows.api._ctx import build_step_context
from taskq.workflows.api._ctx_wait import (
    _CLAIM_MARKER_READ_SQL,
    _CLAIM_MARKER_WRITE_SQL,
    NodeHeldError,
)
from taskq.workflows.api._hitl import (
    _HOLD_AWAITED_LEDGER_SQL,
    _HOLD_HOLD_NODE_SQL,
    _HOLD_INSERT_SQL,
)
from taskq.workflows.api._runner import FlowRunner
from taskq.workflows.api._sql_runner import ROOT_START_SQL_TEMPLATE
from taskq.workflows.engine import finalize_node
from taskq.workflows.ledger import claim_step_ledger, claim_step_ledger_if_live
from taskq.workflows.review import RunReviewer

_SCHEMA_LABEL = "taskq"
_SQL = render_sql(_SCHEMA_LABEL)
_SCHEDULE_SQL = ScheduleSql.build(_SCHEMA_LABEL)
_WF_SQL = WorkflowSql.build(_SCHEMA_LABEL)
_REVIEW_SQL = review_sql(_SCHEMA_LABEL)
_DIFF_SQL = diff_sql(_SCHEMA_LABEL)
_FORK_SQL = fork_sql(_SCHEMA_LABEL)
_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_QUEUE = "default"
_LEASE = timedelta(seconds=30)

_DLQ_SUMMARY_SAMPLE_SQL = _QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE.format(schema=_SCHEMA_LABEL)
_DLQ_SOURCE_JOBS_SQL = _source_sql(_SCHEMA_LABEL, "jobs")
_DLQ_SOURCE_ARCHIVE_SQL = _source_sql(_SCHEMA_LABEL, "jobs_archive")
_DLQ_CLONE_JOBS_SQL = _clone_sql(_SCHEMA_LABEL, "jobs")
_DLQ_CLONE_ARCHIVE_SQL = _clone_sql(_SCHEMA_LABEL, "jobs_archive")
_DLQ_CLOSE_REDRIVEN_SQL = _close_redriven_sql(_SCHEMA_LABEL)
_DLQ_WAKE_MOVED_CLONE_SQL = _wake_moved_clone_sql(_SCHEMA_LABEL)
_STATIC_NODES_INSERT_SQL = render_wf_sql(STATIC_NODES_INSERT_SQL, _SCHEMA_LABEL)
_RUNNER_ROOT_START_SQL = render_wf_sql(ROOT_START_SQL_TEMPLATE, _SCHEMA_LABEL)
_TERMINAL_HOOKS_BATCH_SQL = render_wf_sql(
    RUN_TERMINAL_HOOKS_BATCH_SQL, _SCHEMA_LABEL, subs=RUN_TERMINAL_HOOK_SUBS
)
_TERMINAL_HOOKS_FOR_SQL = render_wf_sql(
    RUN_TERMINAL_HOOKS_FOR_SQL, _SCHEMA_LABEL, subs=RUN_TERMINAL_HOOK_SUBS
)
_TERMINAL_HOOK_SETTLE_SQL = render_wf_sql(
    RUN_TERMINAL_HOOK_SETTLE_SQL, _SCHEMA_LABEL, subs=RUN_TERMINAL_HOOK_SUBS
)
_HITL_LEDGER_AWAIT_SQL = render_wf_sql(_HOLD_AWAITED_LEDGER_SQL, _SCHEMA_LABEL)
_HITL_HOLD_PARK_NODE_SQL = render_wf_sql(_HOLD_HOLD_NODE_SQL, _SCHEMA_LABEL)
_HITL_HOLD_INSERT_SQL = render_wf_sql(_HOLD_INSERT_SQL, _SCHEMA_LABEL)
_WAIT_MARKER_READ_SQL = render_wf_sql(_CLAIM_MARKER_READ_SQL, _SCHEMA_LABEL)
_WAIT_MARKER_WRITE_SQL = render_wf_sql(_CLAIM_MARKER_WRITE_SQL, _SCHEMA_LABEL)

_GET_LOCK_TIMEOUT_SQL = "SELECT current_setting('lock_timeout')"
_SET_LOCK_TIMEOUT_SQL = "SELECT set_config('lock_timeout', $1, true)"
_SET_STATEMENT_TIMEOUT_SQL = "SELECT set_config('statement_timeout', $1, true)"
_SET_STATEMENT_TIMEOUT_CUSTOM_PLAN_SQL = (
    "SELECT set_config('statement_timeout', $1, true), "
    "set_config('plan_cache_mode', 'force_custom_plan', true)"
)
_ADVISORY_XACT_LOCK_SQL = "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))"
_HOLD_DEADLINE_SQL = "SELECT now() + ($1::double precision * interval '1 second')"
_NOTIFY_SINGLE_SQL = "SELECT pg_notify($1, $2)"
_NOTIFY_BATCH_SQL = "SELECT pg_notify($1, q) FROM unnest($2::text[]) AS q"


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
            "queue_override": None,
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

    *responders* maps an exact SQL statement (preferred) or a narrow SQL
    substring for dynamic queries to the rows a ``fetch`` of that statement
    returns (``fetchrow`` returns the first, ``fetchval`` its first column); a
    callable receives the bind arguments and returns the rows. Unmatched
    statements return nothing.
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
        exact = self._responders.get(sql)
        if exact is not None:
            return list(exact(*args)) if callable(exact) else list(exact)
        for marker, responder in self._responders.items():
            if marker in _EXACT_SQL_LABELS:
                continue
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
        exact = self._execute_results.get(sql)
        if exact is not None:
            return exact
        for marker, result in self._execute_results.items():
            if marker in _EXACT_SQL_LABELS:
                continue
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


_TX_TOKENS = frozenset(
    {"BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "ROLLBACK TO SAVEPOINT"}
)

# Exact production SQL identities for every rendered dataclass bundle and named
# statement template. Sibling queries with shared prefixes or projections stay
# distinct because lookup matches the full rendered statement verbatim.
_SHARED_SQL_ALIASES: Mapping[str, str] = {
    "fork.edges_insert": "wf.fork_edges",
    "fork.pending_nodes_insert": "runner.static_nodes_insert",
}

_EXTRA_EXACT_SQL: tuple[tuple[str, str], ...] = (
    ("dlq.sample_plan_controls", DEAD_LETTER_SAMPLE_PLAN_CONTROLS_SQL),
    ("dlq.summary_sample", _DLQ_SUMMARY_SAMPLE_SQL),
    ("dlq.read_source_jobs", _DLQ_SOURCE_JOBS_SQL),
    ("dlq.read_source_archive", _DLQ_SOURCE_ARCHIVE_SQL),
    ("dlq.clone_insert_jobs", _DLQ_CLONE_JOBS_SQL),
    ("dlq.clone_insert_archive", _DLQ_CLONE_ARCHIVE_SQL),
    ("dlq.close_redriven", _DLQ_CLOSE_REDRIVEN_SQL),
    ("dlq.wake_moved_clone", _DLQ_WAKE_MOVED_CLONE_SQL),
    ("emit.caller_transaction_preflight", CALLER_TRANSACTION_PREFLIGHT_SQL),
    ("emit.pool_target", POOL_TARGET_SQL),
    ("runner.static_nodes_insert", _STATIC_NODES_INSERT_SQL),
    ("runner.root_start", _RUNNER_ROOT_START_SQL),
    ("effects.terminal_hooks_batch", _TERMINAL_HOOKS_BATCH_SQL),
    ("effects.terminal_hooks_for", _TERMINAL_HOOKS_FOR_SQL),
    ("effects.terminal_hook_settle", _TERMINAL_HOOK_SETTLE_SQL),
    ("hitl.ledger_await", _HITL_LEDGER_AWAIT_SQL),
    ("hitl.hold_park_node", _HITL_HOLD_PARK_NODE_SQL),
    ("hitl.hold_insert", _HITL_HOLD_INSERT_SQL),
    ("wait.marker_read", _WAIT_MARKER_READ_SQL),
    ("wait.marker_write", _WAIT_MARKER_WRITE_SQL),
    ("guc.get_lock_timeout", _GET_LOCK_TIMEOUT_SQL),
    ("guc.set_lock_timeout", _SET_LOCK_TIMEOUT_SQL),
    ("guc.set_statement_timeout", _SET_STATEMENT_TIMEOUT_SQL),
    ("guc.set_statement_timeout_custom_plan", _SET_STATEMENT_TIMEOUT_CUSTOM_PLAN_SQL),
    ("lock.advisory_xact", _ADVISORY_XACT_LOCK_SQL),
    ("hitl.hold_deadline", _HOLD_DEADLINE_SQL),
    ("notify.single", _NOTIFY_SINGLE_SQL),
    ("notify.batch", _NOTIFY_BATCH_SQL),
)

# Narrow structural rules only for statements built dynamically or inline at
# call sites. Every rule requires all listed fragments and must never collide
# with another dynamic rule or reuse any exact statement label.
_DYNAMIC_SQL_RULES: tuple[tuple[tuple[str, ...], str], ...] = (
    (
        ("WITH p AS MATERIALIZED (", "current_setting('statement_timeout')"),
        "guc.batch_bound",
    ),
    (
        ("pg_advisory_xact_lock_shared", "hashtextextended"),
        "fence.shared_lock",
    ),
    (("SELECT current_setting('transaction_isolation')",), "fence.isolation"),
    (
        ("actor_config AS ac WHERE ac.actor = $1",),
        "fence.actor_queue_read",
    ),
    (
        ("SELECT retiring_at FROM", "queues WHERE name = $1"),
        "fence.retiring_at_read",
    ),
    (
        (
            'FROM "taskq".dead_letter_entries',
            "WHERE state = 'open'",
            "ORDER BY entered_at DESC, dead_letter_id DESC LIMIT",
        ),
        "dlq.list_open",
    ),
    (
        ('FROM "taskq".dead_letter_entries', "WHERE dead_letter_id = $1 FOR UPDATE"),
        "dlq.entry_lock",
    ),
    (
        ("FROM taskq.jobs WHERE id = $1 FOR UPDATE", "AS workflow_name", "AS chain_barrier"),
        "finalize.root_lock",
    ),
    (
        (
            "FROM taskq.jobs WHERE id = $1",
            "AS durable_effect",
            "AS cancel_requested",
            "AS peer_cancelled",
        ),
        "finalize.node_flags",
    ),
    (
        ("FROM taskq.jobs WHERE id = $1", "AS kind", "AS iteration"),
        "wait.job_shape",
    ),
    (
        ("FROM taskq.wf_signals WHERE", "AND status = 'delivered'", "ORDER BY hold_epoch"),
        "wait.answer_queue",
    ),
    (
        ("SELECT id, signal_name, expires_at FROM taskq.wf_signals WHERE", "AND status = 'held'"),
        "wait.held_read",
    ),
    (
        ("FROM taskq.wf_signals WHERE", "AND status = 'abandoned'", "ORDER BY hold_epoch DESC"),
        "wait.abandoned_read",
    ),
    (
        ("SELECT COALESCE(MAX(hold_epoch), 0) + 1 FROM taskq.wf_signals WHERE",),
        "wait.epoch_read",
    ),
    (
        ('INSERT INTO "taskq_fake".rate_limit_buckets', "'token_bucket'"),
        "ratelimit.token_bucket_acquire",
    ),
    (
        ('INSERT INTO "taskq_fake".rate_limit_buckets', "'gcra'"),
        "ratelimit.gcra_acquire",
    ),
    (
        ('FROM "taskq_fake".rate_limit_buckets', "SELECT kind, state->>'tat' AS tat"),
        "ratelimit.gcra_deny_read",
    ),
    (
        ('WITH pruned AS ( DELETE FROM "taskq_fake".rate_limit_window_entries',),
        "ratelimit.log_window_acquire",
    ),
)


def _register_exact_sql(
    table: dict[str, str],
    labels_seen: set[str],
    label: str,
    sql: str,
) -> None:
    assert label not in labels_seen, f"duplicate statement label: {label!r}"
    existing = table.get(sql)
    if existing is not None:
        assert _SHARED_SQL_ALIASES.get(label) == existing, (
            f"unexpected SQL collision between {existing!r} and {label!r}"
        )
        return
    labels_seen.add(label)
    table[sql] = label


def _build_exact_sql_labels() -> dict[str, str]:
    """Map every rendered production SQL statement to a unique label."""
    table: dict[str, str] = {}
    labels_seen: set[str] = set()
    for prefix, bundle in (
        ("core", _SQL),
        ("schedule", _SCHEDULE_SQL),
        ("wf", _WF_SQL),
        ("review", _REVIEW_SQL),
        ("diff", _DIFF_SQL),
    ):
        for field in fields(bundle):
            if field.name == "schema":
                continue
            value = getattr(bundle, field.name)
            if isinstance(value, str):
                _register_exact_sql(table, labels_seen, f"{prefix}.{field.name}", value)

    for label, sql in _EXTRA_EXACT_SQL:
        _register_exact_sql(table, labels_seen, label, sql)

    for field in fields(_FORK_SQL):
        value = getattr(_FORK_SQL, field.name)
        if isinstance(value, str):
            _register_exact_sql(table, labels_seen, f"fork.{field.name}", value)

    for _parts, label in _DYNAMIC_SQL_RULES:
        assert label not in labels_seen, f"duplicate dynamic statement label: {label!r}"
        labels_seen.add(label)

    return table


_EXACT_SQL_LABELS: dict[str, str] = _build_exact_sql_labels()


def _shape(wire: list[str]) -> list[str]:
    """The conversation as distinct statement and transaction tokens."""
    out: list[str] = []
    for sql in wire:
        if sql in _TX_TOKENS:
            out.append(sql)
            continue
        exact_label = _EXACT_SQL_LABELS.get(sql)
        if exact_label is not None:
            out.append(exact_label)
            continue
        matches = [
            label for parts, label in _DYNAMIC_SQL_RULES if all(part in sql for part in parts)
        ]
        assert len(matches) <= 1, f"ambiguous dynamic SQL labels {matches} for: {sql[:160]!r}"
        if matches:
            out.append(matches[0])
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
    conn = _RecordingConn({_SQL.dispatch_strict_fifo: [_job_record()]})
    rows = await _dispatch(conn)
    assert len(rows) == 1
    assert _shape(conn.wire) == ["core.dispatch_strict_fifo"]


async def test_an_empty_dispatch_round_is_claim_then_probe() -> None:
    """Nothing claimable: the round spends the claim and one LIMIT-1
    probe, holds no locks between them, and opens no transaction."""
    conn = _RecordingConn()
    rows = await _dispatch(conn)
    assert rows == []
    assert _shape(conn.wire) == ["core.dispatch_strict_fifo", "core.dispatch_claimable_probe"]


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
    conn = _RecordingConn({_SQL.enqueue: [_job_record(job_id=args.id)]})
    row = await _enqueue_on_pool(conn, args)
    assert row.id == args.id
    assert _shape(conn.wire) == ["core.enqueue"]


async def test_a_keyed_pool_enqueue_bounds_its_wait_without_a_savepoint_or_restore() -> None:
    """The bounded idempotency wait needs a transaction for SET LOCAL to
    span the INSERT - and nothing more when the transaction is the
    enqueue's own: a refusal aborts it outright, and the transaction-local
    bound dies with it, so the savepoint and the read-then-restore of the
    caller's lock_timeout that a caller-owned transaction needs are pure
    cost here."""
    args = _enqueue_args(idempotency_key="k-1")
    conn = _RecordingConn({_SQL.enqueue: [_job_record(job_id=args.id)]})
    await _enqueue_on_pool(conn, args)
    assert _shape(conn.wire) == [
        "BEGIN",
        "guc.set_lock_timeout",
        "core.enqueue",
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
            _SQL.enqueue: [_job_record(job_id=args.id)],
            _GET_LOCK_TIMEOUT_SQL: [_Record({"current_setting": "0"})],
        }
    )
    async with conn.transaction():
        await _enqueue_with_conn(conn, _SQL, _SCHEMA_LABEL, FakeClock(_NOW), args)  # type: ignore[arg-type]  # Why: duck-typed recording connection.
    assert _shape(conn.wire) == [
        "BEGIN",
        "SAVEPOINT",
        "guc.get_lock_timeout",
        "guc.set_lock_timeout",
        "core.enqueue",
        "guc.set_lock_timeout",
        "RELEASE",
        "COMMIT",
    ]


async def test_a_batch_enqueue_is_one_insert_inside_its_transaction() -> None:
    """The batch INSERT returns the full rows (RETURNING *), so the result
    is assembled from the INSERT's own records without re-reading them by
    id; the transaction is the batch's atomicity, not a wrapper around a
    single statement."""
    items = [_enqueue_args() for _ in range(3)]
    conn = _RecordingConn({_SQL.enqueue_batch: [_job_record(job_id=a.id) for a in items]})
    rows = await _enqueue_batch(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SQL,
        _SCHEMA_LABEL,
        items,
    )
    assert [r.id for r in rows] == [a.id for a in items]
    assert _shape(conn.wire) == ["BEGIN", "core.enqueue_batch", "COMMIT"]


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
        "guc.set_lock_timeout",
        "ratelimit.token_bucket_acquire",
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
    assert _shape(conn.wire) == ["ratelimit.token_bucket_acquire"], _shape(conn.wire)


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
            _ADVISORY_XACT_LOCK_SQL: [_Record({"got": True})],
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
        "lock.advisory_xact",
        "ratelimit.log_window_acquire",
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
        "guc.set_lock_timeout",
        "ratelimit.gcra_acquire",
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
            "SELECT kind, state->>'tat'": [_Record({"kind": "gcra", "tat": 100.0, "now_s": 50.0})],
        }
    )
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
        "guc.set_lock_timeout",
        "ratelimit.gcra_acquire",
        "COMMIT",
        # The deny read carries the standing tat as text: the guarded
        # Python conversion family (the PG state boundary) converts it, a
        # server-side ::float8 cast would crash the read with
        # NumericValueOutOfRangeError on a poisoned value.
        "ratelimit.gcra_deny_read",
    ], shapes


# ── Schedules by (actor, name) ────────────────────────────────────────────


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
            "overlap_policy": "allow",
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
    conn = _RecordingConn({_SCHEDULE_SQL.select_by_actor_name: [_schedule_record()]})
    record = await get_schedule_by_name(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEDULE_SQL,
        "cron_actor",
        "nightly",
    )

    assert record is not None
    assert (record.actor, record.name) == ("cron_actor", "nightly")
    assert len(conn.wire) == 1, _shape(conn.wire)
    assert conn.wire[0] == _SCHEDULE_SQL.select_by_actor_name


async def test_delete_schedule_by_name_is_one_statement() -> None:
    """The by-key delete establishes existence from its own RETURNING row,
    so it costs one statement rather than a read plus a delete."""
    conn = _RecordingConn({_SCHEDULE_SQL.delete_by_actor_name: [_Record({"id": new_uuid()})]})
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
    conn = _RecordingConn({_SQL.dispatch_round_robin: [_job_record()]})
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

    conn = _GatedConn({_SQL.list_actor_snapshots: [_actor_snapshot_record()]})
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
    conn = _RecordingConn({_SQL.list_actor_snapshots: [_actor_snapshot_record()]})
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
    assert _shape(conn.wire) == ["dlq.list_open"]
    sql = conn.wire[0]
    assert "WHERE state = 'open'" in sql
    assert "ORDER BY entered_at DESC, dead_letter_id DESC" in sql
    assert sql.endswith("LIMIT $1")


async def test_a_dead_letter_summary_is_one_bounded_sample_in_one_transaction() -> None:
    """The depth and oldest-age snapshot is one planner-controlled sample
    statement inside one read-only transaction, with no separate count or
    age query."""
    sample = _Record({"depth": 3, "oldest_open_at": _NOW, "oldest_age_seconds": 12.5})
    conn = _RecordingConn({_DLQ_SUMMARY_SAMPLE_SQL: [sample]})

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
        "guc.set_statement_timeout",
        "dlq.sample_plan_controls",
        "SAVEPOINT",
        "dlq.summary_sample",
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
            # The unpinned shape: no override, so the clone follows the
            # actor's assignment and the resolver's statements run.
            "actor": "test_actor",
            "queue": _QUEUE,
            "queue_override": None,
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
            _DLQ_SOURCE_JOBS_SQL: [source],
            _DLQ_CLONE_JOBS_SQL: [_Record({"id": clone_id})],
            # The resolver's isolation reads answer READ COMMITTED (the
            # fresh-read arm); the actor has no stored row (the label
            # fallback) and the queue is not retiring.
            "current_setting('transaction_isolation')": [
                _Record({"current_setting": "read committed"})
            ],
        },
        execute_results={_DLQ_CLOSE_REDRIVEN_SQL: "UPDATE 1"},
    )

    outcome = await _redrive_dead_letter(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
        entry["dead_letter_id"],  # type: ignore[arg-type]  # Why: the record fixture's UUID value.
        actor_by="ops",
    )

    assert (outcome.status, outcome.redriven_job_id) == ("redriven", clone_id)
    # The resolver's statements sit between the entry/source reads and the
    # clone: the actor-scoped shared lock (fence.shared_lock), the isolation
    # check (READ COMMITTED), the actor's stored-queue read (absent: the
    # label fallback), the target's shared lifecycle lock (the second
    # fence.shared_lock - the single-key lock statements are textually
    # identical, position distinguishes them), and the retiring_at read
    # inside its own nested savepoint.
    assert _shape(conn.wire) == [
        "BEGIN",
        "guc.batch_bound",
        "dlq.entry_lock",
        "dlq.read_source_jobs",
        "SAVEPOINT",
        "fence.shared_lock",
        "fence.isolation",
        "fence.actor_queue_read",
        "fence.shared_lock",
        "SAVEPOINT",
        "fence.retiring_at_read",
        "RELEASE",
        "fence.isolation",
        "dlq.clone_insert_jobs",
        "dlq.close_redriven",
        "dlq.wake_moved_clone",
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
            _SQL.poll_job_events: [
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
    conn = _RecordingConn({_WF_SQL.flow_run_insert: [_flow_claim_record()]})
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow()

    assert (claim.created, claim.status) == (True, "running")
    assert _shape(conn.wire) == [
        "BEGIN",
        "wf.flow_run_insert",
        "runner.static_nodes_insert",
        "wf.fork_edges",
        "runner.root_start",
        "COMMIT",
    ]


async def test_create_flow_unique_for_admission_is_one_lock_and_preflight_before_create() -> None:
    """The windowed-dedupe admission path takes its identity lock and
    preflight once before the graph writes in the same single transaction; a
    clear window adds no second lock or count read."""
    _, compiled = _simple_workflow("rt_budget_unique_for")
    conn = _RecordingConn(
        {
            _ADVISORY_XACT_LOCK_SQL: [_Record({"pg_try_advisory_xact_lock": True})],
            _WF_SQL.flow_unique_for_preflight: [],
            _WF_SQL.flow_run_insert: [_flow_claim_record()],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow(identity_key="tenant-1", unique_for=timedelta(seconds=30))

    assert claim.created is True
    assert _shape(conn.wire) == [
        "BEGIN",
        "lock.advisory_xact",
        "wf.flow_unique_for_preflight",
        "wf.flow_run_insert",
        "runner.static_nodes_insert",
        "wf.fork_edges",
        "runner.root_start",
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
            _ADVISORY_XACT_LOCK_SQL: _grant_lock,
            _WF_SQL.flow_unique_for_preflight: [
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
        "lock.advisory_xact",
        "wf.flow_unique_for_preflight",
        "COMMIT",
    ]


async def test_create_flow_max_active_runs_admission_is_one_lock_and_count_before_create() -> None:
    """The active-run admission path takes its workflow lock and one live
    root count before the graph writes in the same single transaction; no
    per-node or extra admission query is added."""
    _, compiled = _simple_workflow("rt_budget_max_active")
    conn = _RecordingConn(
        {
            _ADVISORY_XACT_LOCK_SQL: [_Record({"pg_try_advisory_xact_lock": True})],
            _WF_SQL.flow_active_run_count: [_Record({"count": 0})],
            _WF_SQL.flow_run_insert: [_flow_claim_record()],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    claim = await runner.create_flow(max_active_runs=2)

    assert claim.created is True
    assert _shape(conn.wire) == [
        "BEGIN",
        "lock.advisory_xact",
        "wf.flow_active_run_count",
        "wf.flow_run_insert",
        "runner.static_nodes_insert",
        "wf.fork_edges",
        "runner.root_start",
        "COMMIT",
    ]


async def test_create_flow_max_active_runs_refusal_stops_before_graph_writes() -> None:
    """An at-cap count refuses the create after its lock and count, rolling
    back without a root, node, or edge write."""
    _, compiled = _simple_workflow("rt_budget_max_active_refusal")
    conn = _RecordingConn(
        {
            _ADVISORY_XACT_LOCK_SQL: [_Record({"pg_try_advisory_xact_lock": True})],
            _WF_SQL.flow_active_run_count: [_Record({"count": 2})],
        }
    )
    runner = FlowRunner(compiled, _RecordingPool(conn), _SCHEMA_LABEL)  # type: ignore[arg-type]  # Why: duck-typed recording pool.

    with pytest.raises(MaxActiveRunsExceededError) as exc_info:
        await runner.create_flow(max_active_runs=2)

    assert (exc_info.value.active_runs, exc_info.value.max_active_runs) == (2, 2)
    assert _shape(conn.wire) == [
        "BEGIN",
        "lock.advisory_xact",
        "wf.flow_active_run_count",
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
            _ADVISORY_XACT_LOCK_SQL: _grant_lock,
            _WF_SQL.flow_unique_for_preflight: [],
            _WF_SQL.flow_active_run_count: [_Record({"count": 0})],
            _WF_SQL.flow_run_insert: [_flow_claim_record()],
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
        "lock.advisory_xact",
        "wf.flow_unique_for_preflight",
        "lock.advisory_xact",
        "wf.flow_active_run_count",
        "wf.flow_run_insert",
        "runner.static_nodes_insert",
        "wf.fork_edges",
        "runner.root_start",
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
    conn = _RecordingConn({wsql.ledger_claim: [record]})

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
    conn = _RecordingConn({wsql.ledger_claim_if_live: [record]})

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
            wsql.terminal_mark: [_Record({"id": job_id})],
            wsql.decrement: [],
        },
        execute_results={wsql.ledger_terminal_by_id: "UPDATE 1"},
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
        "finalize.root_lock",
        "finalize.node_flags",
        "wf.terminal_mark",
        "wf.ledger_terminal_by_id",
        "COMMIT",
        "BEGIN",
        "wf.decrement",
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
            POOL_TARGET_SQL: [_Record({"database": "taskq", "cluster_id": 1})],
            CALLER_TRANSACTION_PREFLIGHT_SQL: [
                _Record(
                    {
                        "isolation": "read committed",
                        "read_only": "off",
                        "database": "taskq",
                        "cluster_id": 1,
                    }
                )
            ],
            wsql.emit_cursor_caller_tx: [_Record({"id": source_id})],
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
        "emit.caller_transaction_preflight",
        "SAVEPOINT",
        "wf.emit_admission_lock",
        "wf.emit_children",
        "wf.emit_edges",
        "wf.emit_cursor_caller_tx",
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
            _WAIT_MARKER_READ_SQL: [_Record({"marker": None})],
            "AND status = 'delivered' ORDER BY hold_epoch": [
                _Record({"id": new_uuid(), "payload": '{"verdict":"ok"}', "hold_epoch": 2})
            ],
            _WAIT_MARKER_WRITE_SQL: [_Record({"id": job_id})],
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
        "hitl.ledger_await",
        "wait.job_shape",
        "wait.marker_read",
        "wait.answer_queue",
        "wait.marker_write",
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
            _WAIT_MARKER_READ_SQL: [_Record({"marker": None})],
            "AND status = 'delivered' ORDER BY hold_epoch": [],
            "SELECT id, signal_name, expires_at FROM taskq.wf_signals": [],
            "status = 'abandoned' ORDER BY hold_epoch DESC": [],
            "SELECT COALESCE(MAX(hold_epoch), 0) + 1": [_Record({"epoch": 1})],
            _HOLD_DEADLINE_SQL: [_Record({"deadline": _NOW})],
            _HITL_HOLD_PARK_NODE_SQL: [_Record({"id": job_id})],
            _HITL_HOLD_INSERT_SQL: [_Record({"created_at": _NOW})],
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
        "hitl.ledger_await",
        "wait.job_shape",
        "wait.marker_read",
        "wait.answer_queue",
        "wait.held_read",
        "wait.abandoned_read",
        "wait.epoch_read",
        "hitl.hold_deadline",
        "BEGIN",
        "hitl.hold_park_node",
        "hitl.hold_insert",
        "notify.single",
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
            wsql.chain_barrier_settle_probe: [
                _Record({"id": barrier_id}) for barrier_id in barrier_ids
            ],
            wsql.chain_barrier_settle: [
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
            wsql.chain_barrier_lock_candidates: [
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
        "wf.chain_barrier_settle_probe",
        "wf.chain_barrier_lock_candidates",
        "wf.chain_barrier_settle",
        "notify.batch",
    ]


async def test_on_terminal_settlement_is_one_bounded_batch_read_and_write() -> None:
    """The backstop settles a bounded batch with one candidate read and one
    batched intent write in a single transaction, not one write per run."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    flow_ids = [JobId(new_uuid()), JobId(new_uuid())]
    conn = _RecordingConn(
        {
            _TERMINAL_HOOKS_BATCH_SQL: [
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
            _TERMINAL_HOOK_SETTLE_SQL: [_Record({"count": 2})],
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
        "effects.terminal_hooks_batch",
        "effects.terminal_hook_settle",
        "COMMIT",
    ]


async def test_read_map_aggregate_is_one_ordered_child_read() -> None:
    """The map aggregate read fetches the succeeded child results in one
    ordered query and runs the aggregate in Python without a second read."""
    wsql = WorkflowSql.build(_SCHEMA_LABEL)
    conn = _RecordingConn(
        {
            wsql.progress_child_results: [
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
    assert _shape(conn.wire) == ["wf.progress_child_results"]
    assert conn.wire[0].rstrip().endswith("ORDER BY id")


# ── RunReviewer round trips ──────────────────────────────────────────────

_BODY_COLUMN_READ = re.compile(r"\b(?:j|ja|jb|p|a|b)\.(?:payload|result)\b(?!\s+IS\s+NOT\s+NULL)")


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
            _REVIEW_SQL.run_root: [_review_root_record(run_id)],
            _REVIEW_SQL.run_node_summary: [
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
            _REVIEW_SQL.run_holds: [],
            _REVIEW_SQL.run_child_flows: [],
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
        "guc.set_statement_timeout_custom_plan",
        "review.run_root",
        "review.run_node_summary",
        "review.run_holds",
        "review.run_child_flows",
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
            _REVIEW_SQL.step_target_static: [_review_step_target_record(job_id)],
            _REVIEW_SQL.ledger_after_terminal_capture_failed: [],
            _REVIEW_SQL.ledger_after_terminal_capture: [
                _Record({"attempt": 1, "status": "succeeded", "capture": None})
            ],
            _REVIEW_SQL.parent_manifest: manifest,
            _REVIEW_SQL.hydrate_parents: _hydrate,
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
        "guc.set_statement_timeout_custom_plan",
        "review.step_target_static",
        "review.ledger_after_terminal_capture_failed",
        "review.ledger_after_terminal_capture",
        "review.parent_manifest",
        "review.hydrate_parents",
        "review.hydrate_parents",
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
            _DIFF_SQL.run_steps: [_diff_pair_record("only", a_id, b_id)],
            _DIFF_SQL.run_edges: _diff_edge_records([a_id, b_id]),
        }
    )

    diff = await RunReviewer(
        _RecordingPool(conn),  # type: ignore[arg-type]  # Why: duck-typed recording pool.
        _SCHEMA_LABEL,
    ).diff_runs(run_a, run_b)

    assert [step.value_status for step in diff.steps] == ["unknown"]
    assert _shape(conn.wire) == [
        "BEGIN",
        "guc.set_statement_timeout_custom_plan",
        "diff.run_steps",
        "diff.run_edges",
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
            _DIFF_SQL.run_steps: [
                _diff_pair_record("branch", a_branch, b_branch, total_steps=2),
                _diff_pair_record("tail", a_tail, b_tail, total_steps=2),
            ],
            _DIFF_SQL.run_edges: [
                *_diff_edge_records([a_branch, b_branch], parents_hash="h1"),
                *_diff_edge_records([a_tail, b_tail], parents_hash="h2"),
            ],
            _DIFF_SQL.compare_results: [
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
        "guc.set_statement_timeout_custom_plan",
        "diff.run_steps",
        "diff.run_edges",
        "diff.compare_results",
        "COMMIT",
    ]
    comparisons = [sql for sql in conn.wire if sql == _DIFF_SQL.compare_results]
    assert len(comparisons) == 1
    assert "unnest($1::int[], $2::uuid[], $3::uuid[])" in comparisons[0]


def test_statement_label_registry_keeps_sibling_statements_distinct() -> None:
    """Every registered production statement maps to a unique label so sibling
    queries with shared prefixes or projections cannot silently substitute."""
    assert len(set(_EXACT_SQL_LABELS.values())) == len(_EXACT_SQL_LABELS)

    sibling_groups = (
        [
            _REVIEW_SQL.steps_page,
            _REVIEW_SQL.steps_page_after,
            _REVIEW_SQL.step_target_static,
            _REVIEW_SQL.step_target_map_by_key,
            _REVIEW_SQL.step_target_map_by_ledger,
            _REVIEW_SQL.step_target_map,
        ],
        [
            _WF_SQL.fork_edges,
            _WF_SQL.fork_consumer_edges,
            _WF_SQL.node_edge,
            _WF_SQL.emit_edges,
        ],
        [
            _WF_SQL.outbox_drain_consumers,
            _WF_SQL.fork_children,
            _WF_SQL.emit_children,
        ],
        [
            _WF_SQL.ledger_claim,
            _WF_SQL.ledger_substep_claim,
            _WF_SQL.ledger_claim_if_live,
        ],
        [
            _SQL.enqueue_select_by_key,
            _WF_SQL.flow_run_read,
        ],
    )
    for group in sibling_groups:
        labels = _shape(group)
        assert len(set(labels)) == len(group), f"colliding labels in sibling group: {labels}"
