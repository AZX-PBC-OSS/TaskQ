"""Round-trip budgets of the hot paths, pinned on a statement-recording fake.

asyncpg sends ``BEGIN`` and ``COMMIT`` (and, nested, ``SAVEPOINT`` /
``RELEASE``) as their own round trips, so ``conn.transaction()`` around a
single atomic statement triples its cost. The fake below records every
statement and every transaction boundary in order, so each pin below is
the exact wire conversation a path spends. A single-statement claim needs no transaction, so the equivalent fetch
runs on the pool in autocommit and pays no BEGIN/COMMIT round trips.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from taskq._ids import new_job_id, new_uuid
from taskq.backend._dispatch import QueueState, QueueStateCache, _dispatch_batch
from taskq.backend._enqueue import _enqueue, _enqueue_batch, _enqueue_with_conn
from taskq.backend._protocol import EnqueueArgs, JobRow
from taskq.backend._schedules import (
    ScheduleSql,
    delete_schedule_by_name,
    get_schedule_by_name,
)
from taskq.backend._sql_templates import render as render_sql
from taskq.testing.clock import FakeClock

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


class _Tx:
    """Records the wire statements asyncpg's Transaction issues: BEGIN /
    COMMIT at depth 0, SAVEPOINT / RELEASE when nested."""

    def __init__(self, conn: "_RecordingConn") -> None:
        self._conn = conn

    async def __aenter__(self) -> None:
        self._conn.wire.append("BEGIN" if self._conn.depth == 0 else "SAVEPOINT")
        self._conn.depth += 1

    async def __aexit__(self, exc_type: object, *args: object) -> None:
        self._conn.depth -= 1
        if exc_type is not None:
            self._conn.wire.append("ROLLBACK" if self._conn.depth == 0 else "ROLLBACK TO SAVEPOINT")
        else:
            self._conn.wire.append("COMMIT" if self._conn.depth == 0 else "RELEASE")


class _RecordingConn:
    """Every statement and transaction boundary, in wire order.

    *responders* maps a SQL substring to the rows a ``fetch`` of that
    statement returns (``fetchrow`` returns the first, ``fetchval`` its
    first column); unmatched statements return nothing.
    """

    def __init__(self, responders: dict[str, list[_Record]] | None = None) -> None:
        self.wire: list[str] = []
        self.depth = 0
        self._responders = responders or {}

    def _rows(self, sql: str) -> list[_Record]:
        for marker, rows in self._responders.items():
            if marker in sql:
                return rows
        return []

    async def fetch(self, sql: str, *args: object) -> list[_Record]:
        self.wire.append(sql)
        return self._rows(sql)

    async def fetchrow(self, sql: str, *args: object) -> _Record | None:
        self.wire.append(sql)
        rows = self._rows(sql)
        return rows[0] if rows else None

    async def fetchval(self, sql: str, *args: object) -> object:
        self.wire.append(sql)
        rows = self._rows(sql)
        return rows[0][rows[0].keys()[0]] if rows else None

    async def execute(self, sql: str, *args: object) -> str:
        self.wire.append(sql)
        return "OK"

    def transaction(self, *args: object, **kwargs: object) -> _Tx:
        return _Tx(self)

    def is_in_transaction(self) -> bool:
        return self.depth > 0


class _RecordingPool:
    def __init__(self, conn: _RecordingConn) -> None:
        self.conn = conn

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[_RecordingConn]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature.
        yield self.conn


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
