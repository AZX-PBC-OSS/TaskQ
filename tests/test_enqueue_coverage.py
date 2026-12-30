"""Coverage for ``taskq.backend._enqueue`` error and edge-case paths.

Exercises branches not covered by the PG integration tests, using a fake
asyncpg connection so no database is required:

- ``_enqueue_on_conn``: ``unique_for`` preflight dedup, singleton
  preflight collision, ``max_pending`` exceeded, singleton
  ``UniqueViolationError`` catch, and ``result_ttl`` → ``result_expires_at``.
- ``_enqueue`` / ``_enqueue_batch``: legacy-index violation retry logic
  (rolling-deploy overlap window).
- ``_enqueue_batch``: empty ``args_list`` raises ``ValueError``.
- ``_enqueue_batch_fast``: empty ``args_list`` raises ``ValueError`` and
  ``schedule_to_close_interval`` resolution.
"""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
from asyncpg.exceptions import InternalClientError, ProtocolViolationError

import taskq.backend._records as _records
from taskq._ids import new_job_id
from taskq.backend._enqueue import (
    _enqueue,
    _enqueue_batch,
    _enqueue_batch_fast,
    _enqueue_on_conn,
    _enqueue_with_conn,
)
from taskq.backend._protocol import EnqueueArgs, IdentityKey, JobRow
from taskq.backend._sql_templates import render as render_sql
from taskq.exceptions import (
    PayloadValidationError,
    ScopedIdempotencyMigrationPendingError,
    SingletonCollisionError,
)
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_SCHEMA_LABEL = "taskq"
_SQL = render_sql(_SCHEMA_LABEL)
_NOW = datetime(2025, 1, 1, tzinfo=UTC)


# ── Fake asyncpg Record / Connection ─────────────────────────────────────


def _full_record(*, job_id: UUID | None = None) -> dict[str, object]:
    """A dict with every field ``_job_row_from_record`` reads."""
    jid = job_id or new_job_id()
    return {
        "id": jid,
        "actor": "test_actor",
        "queue": "default",
        "identity_key": None,
        "fairness_key": None,
        "payload": "{}",
        "payload_schema_ver": 1,
        "status": "pending",
        "priority": 0,
        "attempt": 0,
        "claim_epoch": 0,
        "parent_id": None,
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
        "queue_override": None,
    }


class _Record:
    """Duck-typed asyncpg.Record - supports ``rec[key]`` and ``key in rec``."""

    def __init__(self, data: dict[str, object]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> object:
        return self._data[key]

    def __contains__(self, key: str) -> bool:
        return key in self._data


class _FakeTx:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None


class _FakeEnqueueConn:
    """asyncpg.Connection stand-in that routes calls by SQL substring.

    fail-closed-exempt: FAULT-INJECTION harness for the enqueue error
    arms this pack owns (the legacy-index violation retry ladder, the
    poisoned-insert retry points, the injected UniqueViolationError/
    InternalClientError raises) - branches a real PG cannot reach
    deterministically. Its statement routing is not the assertion
    surface: the SQL-semantics arms converted to the real-PG packs
    (tests/test_postgres_unique_for.py, tests/test_singleton.py,
    tests/test_postgres_enqueue.py, tests/test_postgres_enqueue_max_pending_lock.py)."""

    def __init__(
        self,
        *,
        fetchrow_map: dict[str, object | _Record | None] | None = None,
        fetchval_map: dict[str, object] | None = None,
        fetch_map: dict[str, list[_Record]] | None = None,
        insert_exc: BaseException | None = None,
        copy_result: str = "COPY 1",
    ) -> None:
        self._fetchrow_map = fetchrow_map or {}
        self._fetchval_map = fetchval_map or {}
        self._fetch_map = fetch_map or {}
        self._insert_exc = insert_exc
        self._copy_result = copy_result
        self.execute_calls: list[str] = []

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        for pattern, result in self._fetchrow_map.items():
            if pattern in sql:
                return result
        return None

    async def fetchval(self, sql: str, *args: object) -> object:
        # The max_pending try-lock succeeds by default: these tests model an
        # uncontended enqueue; contention behavior is covered by
        # test_postgres_enqueue_max_pending_lock.py. Without this, the
        # bounded-wait budget (5 s default) would expire inside every
        # capped-path test before the count is ever reached.
        if "pg_try_advisory_xact_lock" in sql:
            return True
        for pattern, result in self._fetchval_map.items():
            if pattern in sql:
                return result
        return 0

    async def fetch(self, sql: str, *args: object) -> list[_Record]:
        for pattern, result in self._fetch_map.items():
            if pattern in sql:
                return result
        return []

    async def execute(self, sql: str, *args: object) -> str:
        self.execute_calls.append(sql)
        return "OK"

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    def is_in_transaction(self) -> bool:
        """Model a caller-owned connection with an open transaction.

        ``_enqueue_on_conn`` wraps capped actors in its own transaction
        only when the caller supplied none; True here exercises the
        lock-then-count path directly.
        """
        return True

    async def copy_records_to_table(
        self, table: str, *, records: list[object], columns: list[str], schema_name: str
    ) -> str:
        return self._copy_result


def _make_args(
    *,
    unique_for: timedelta | None = None,
    identity_key: str | None = None,
    singleton: bool = False,
    max_pending: int | None = None,
    result_ttl: timedelta | None = None,
    schedule_to_close_interval: timedelta | None = None,
    idempotency_key: str | None = None,
    idempotency_scope: str = "",
    scheduled_at: datetime | None = None,
) -> EnqueueArgs:
    metadata: dict[str, object] = {}
    if singleton:
        metadata["singleton"] = True
    return EnqueueArgs(
        id=new_job_id(),
        actor="test_actor",
        queue="default",
        payload={"value": 1},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=scheduled_at or _NOW,
        priority=0,
        schedule_to_close=None,
        idempotency_key=idempotency_key,
        idempotency_scope=idempotency_scope,
        identity_key=IdentityKey(identity_key) if identity_key is not None else None,
        unique_for=unique_for,
        unique_states=("pending", "scheduled", "running"),
        max_pending=max_pending,
        result_ttl=result_ttl,
        schedule_to_close_interval=schedule_to_close_interval,
        metadata=metadata,
        tags=(),
    )


# ── _enqueue_on_conn: unique_for preflight dedup ─────────────────────────


# ── _enqueue_on_conn: singleton preflight collision ──────────────────────


# ── _enqueue_on_conn: max_pending exceeded ───────────────────────────────


# NOTE (the mock-subtraction cure): the singleton preflight arms converted —
# the layer-1 collision and the layer-2 UniqueViolation race are owned by
# tests/test_singleton.py (test_singleton_enqueue_collision_layer1,
# test_singleton_concurrent_race_layer2) on real PG; the retry_after arms
# (deadline and no-deadline) converted to real PG there too. The max-pending
# typed fields, the result_ttl stamp, and the idempotency dedup moved the
# same way (tests/test_postgres_enqueue_max_pending_lock.py,
# tests/test_postgres_enqueue.py).


async def test_singleton_unique_violation_raises_collision() -> None:
    """A ``UniqueViolationError`` on the singleton constraint is caught and
    re-raised as ``SingletonCollisionError``."""
    exc = asyncpg.UniqueViolationError()
    exc.constraint_name = "jobs_singleton_uniq"  # type: ignore[attr-defined]  # Why: asyncpg sets constraint_name at runtime; assigning for test setup.

    class _InsertFailsConn(_FakeEnqueueConn):
        async def fetchrow(self, sql: str, *args: object) -> object | None:
            if "INSERT" in sql.upper():
                raise exc
            return await super().fetchrow(sql, *args)

    conn = _InsertFailsConn()
    args = _make_args()
    clock = FakeClock(_NOW)

    with pytest.raises(SingletonCollisionError):
        await _enqueue_on_conn(conn, _SQL, _SCHEMA_LABEL, clock, args)


# ── _enqueue_on_conn: result_ttl sets result_expires_at ──────────────────
#
# NOTE (the mock-subtraction cure): the fake arm died; the result_ttl →
# result_expires_at stamp converted to the real fixture
# (tests/test_postgres_enqueue.py::test_result_ttl_stamps_result_expires_at).
# The idempotency dedup arm died with it (owned by
# test_postgres_enqueue.py::test_duplicate_enqueue_returns_same_job_id and
# ::test_no_notify_on_conflict on real PG).


# ── _enqueue_batch: empty args_list ──────────────────────────────────────


async def test_enqueue_batch_empty_raises_value_error() -> None:
    """An empty ``args_list`` raises ``ValueError`` before any SQL runs."""
    pool = _FakePool(_FakeEnqueueConn())
    with pytest.raises(ValueError, match="must not be empty"):
        await _enqueue_batch(pool, _SQL, _SCHEMA_LABEL, [])


# ── _enqueue_batch_fast: empty args_list ─────────────────────────────────


async def test_enqueue_batch_fast_empty_raises_value_error() -> None:
    """An empty ``args_list`` raises ``ValueError`` before any COPY runs."""
    pool = _FakePool(_FakeEnqueueConn())
    with pytest.raises(ValueError, match="must not be empty"):
        await _enqueue_batch_fast(pool, _SQL, _SCHEMA_LABEL, [])


# ── NUL rejection is enforced at the EnqueueArgs chokepoint ─────────────
#
# Every enqueue path -- single, batch, the COPY-based fast batch, the atomic
# batch, and the InMemory mirror -- builds an ``EnqueueArgs`` first, so the
# guard lives in ``__post_init__`` rather than being repeated per path.
# That is deliberate: this class of bug recurred four times precisely
# because each fix stopped at the paths in its own diff.  PostgreSQL
# rejects a NUL in ``text`` with ``CharacterNotInRepertoireError``
# (SQLSTATE 22021), a ``PostgresError`` subclass that
# ``_TERMINAL_WRITE_INFRA_EXCEPTIONS`` misreads as transient infra failure,
# so an unguarded NUL retries forever instead of failing.


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("actor", "bad\x00actor"),
        ("queue", "bad\x00queue"),
        ("idempotency_scope", "bad\x00scope"),
        ("identity_key", "bad\x00identity"),
        ("fairness_key", "bad\x00fairness"),
        ("idempotency_key", "bad\x00idem"),
        ("trace_id", "bad\x00trace"),
        ("span_id", "bad\x00span"),
    ],
)
def test_enqueue_args_rejects_nul_in_any_text_field(field_name: str, value: str) -> None:
    """Every caller-supplied field bound as ``text`` is guarded, not just
    ``tags`` -- they all reach the same 22021 misclassification trap.

    The ``idempotency_scope`` override rides a key so the pairing refusal
    (a scope without a key is refused first, naming the pair) does not
    shadow the NUL guard under test.
    """
    overrides: dict[str, object] = {field_name: value}
    if field_name == "idempotency_scope":
        overrides["idempotency_key"] = "k"
    with pytest.raises(ValueError, match="NUL"):
        replace(_make_args(), **overrides)


def test_enqueue_args_rejects_nul_in_tags() -> None:
    """``tags`` binds as ``$N::text[]`` on the single-job path and as
    ``$N::jsonb[]`` on the batch path; both are rejected at construction."""
    with pytest.raises(ValueError, match="NUL"):
        replace(_make_args(), tags=("bad\x00tag",))


def test_enqueue_paths_are_unreachable_with_a_nul() -> None:
    """Construction is the only gate the enqueue paths need: an args value
    carrying a NUL cannot be built, so no path can bind one.  Bypassing
    ``__post_init__`` (as only a deliberate ``object.__setattr__`` can)
    is what it takes to get a NUL past the chokepoint -- proof the guard
    is on the struct, not on any one caller."""
    args = _make_args()
    object.__setattr__(args, "tags", ("bad\x00tag",))
    with pytest.raises(ValueError, match="NUL"):
        args._check_no_nul_text()  # pyright: ignore[reportPrivateUsage]  # Why: asserting the chokepoint itself, not a public surface.


async def test_enqueue_accepts_clean_tags() -> None:
    """A tag list with no NUL is unaffected -- the guard is a pure prefilter
    and the INSERT proceeds normally."""
    rec = _Record(_full_record())
    conn = _FakeEnqueueConn(fetchrow_map={"RETURNING": rec, "INSERT": rec})
    args = replace(_make_args(), tags=("clean", "tags"))
    clock = FakeClock(_NOW)

    row = await _enqueue_on_conn(conn, _SQL, _SCHEMA_LABEL, clock, args)

    assert isinstance(row, JobRow)


# ── Batch serialization: per-item NUL attribution ────────────────────────
#
# The batch build loops serialize every item before any SQL runs, so a NUL
# in any item raised a bare ValueError(NUL_JSONB_ERROR) that named neither
# the item nor the field. Pydantic validation failures get per-item
# annotation via validate_actor_payload(..., item_index=...) in the shared
# args builder; the NUL ValueError bypassed that contract. The
# batch still refuses atomically (attribution, not partial admission):
# these tests prove the rejection fires before any connection is acquired.


class _ForbiddenPool:
    """Pool stand-in that fails if touched.

    The NUL build-loop rejection must fire before any connection is
    acquired: nothing ran, so nothing was written -- the same
    all-or-nothing admission PG gives by aborting before the INSERT.
    """

    def acquire(self) -> object:
        raise AssertionError("pool must not be acquired when a NUL item rejects the batch")


async def test_enqueue_batch_nul_payload_names_item_and_field() -> None:
    """A NUL in item 2's payload rejects the whole batch with a
    PayloadValidationError naming item 2, the actor, and the payload
    field -- the shared per-item annotation contract."""
    args_list = [_make_args() for _ in range(5)]
    args_list[2] = replace(args_list[2], payload={"value": "bad\x00value"})

    with pytest.raises(PayloadValidationError) as exc_info:
        await _enqueue_batch(_ForbiddenPool(), _SQL, _SCHEMA_LABEL, args_list)  # type: ignore[arg-type]  # Why: pool is never reached; the stand-in proves it

    msg = str(exc_info.value)
    assert "item 2" in msg
    assert "payload" in msg
    assert "test_actor" in msg
    assert "NUL" in msg
    assert exc_info.value.validation_errors[0]["loc"] == ("payload",)


async def test_enqueue_batch_nul_metadata_names_item_and_field() -> None:
    """Same attribution for a NUL riding in item 3's metadata."""
    args_list = [_make_args() for _ in range(5)]
    args_list[3] = replace(args_list[3], metadata={"note": "bad\x00note"})

    with pytest.raises(PayloadValidationError) as exc_info:
        await _enqueue_batch(_ForbiddenPool(), _SQL, _SCHEMA_LABEL, args_list)  # type: ignore[arg-type]  # Why: pool is never reached; the stand-in proves it

    msg = str(exc_info.value)
    assert "item 3" in msg
    assert "metadata" in msg
    assert exc_info.value.validation_errors[0]["loc"] == ("metadata",)


async def test_enqueue_batch_nul_tags_names_item_and_field() -> None:
    """Same attribution for a NUL in item 4's tags, reachable only by
    bypassing the EnqueueArgs chokepoint (as only object.__setattr__
    can) -- the batch path still binds tags through jsonb, so the
    serialization layer keeps its own annotated guard."""
    args_list = [_make_args() for _ in range(5)]
    object.__setattr__(args_list[4], "tags", ("bad\x00tag",))

    with pytest.raises(PayloadValidationError) as exc_info:
        await _enqueue_batch(_ForbiddenPool(), _SQL, _SCHEMA_LABEL, args_list)  # type: ignore[arg-type]  # Why: pool is never reached; the stand-in proves it

    msg = str(exc_info.value)
    assert "item 4" in msg
    assert "tags" in msg
    assert exc_info.value.validation_errors[0]["loc"] == ("tags",)


async def test_enqueue_batch_fast_nul_payload_names_item_and_field() -> None:
    """The COPY build loop has the same gap: a NUL in item 1's payload
    rejects the whole batch with the per-item annotation, before any
    COPY is issued."""
    args_list = [_make_args() for _ in range(3)]
    args_list[1] = replace(args_list[1], payload={"value": "bad\x00value"})

    with pytest.raises(PayloadValidationError) as exc_info:
        await _enqueue_batch_fast(_ForbiddenPool(), _SQL, _SCHEMA_LABEL, args_list)  # type: ignore[arg-type]  # Why: pool is never reached; the stand-in proves it

    msg = str(exc_info.value)
    assert "item 1" in msg
    assert "payload" in msg
    assert exc_info.value.validation_errors[0]["loc"] == ("payload",)


async def test_memory_enqueue_batch_nul_payload_annotated_and_atomic() -> None:
    """InMemoryBackend parity: the batch mirror rejects a NUL-bearing item
    with the same per-item annotation and the same all-or-nothing
    admission as PG. A per-item loop admits items 0..k-1
    before item k raised a bare, unattributed ValueError."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    args_list = [_make_args() for _ in range(4)]
    args_list[2] = replace(args_list[2], payload={"value": "bad\x00value"})

    with pytest.raises(PayloadValidationError) as exc_info:
        await backend.enqueue_batch(args_list)

    assert "item 2" in str(exc_info.value)
    assert "payload" in str(exc_info.value)
    # Atomic like PG: items 0..1 were not admitted before the rejection.
    assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only admission check


async def test_memory_enqueue_batch_nul_metadata_annotated_and_atomic() -> None:
    """InMemoryBackend parity for the metadata field."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    args_list = [_make_args() for _ in range(3)]
    args_list[1] = replace(args_list[1], metadata={"note": "bad\x00note"})

    with pytest.raises(PayloadValidationError) as exc_info:
        await backend.enqueue_batch(args_list)

    assert "item 1" in str(exc_info.value)
    assert "metadata" in str(exc_info.value)
    assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only admission check


async def test_memory_enqueue_with_memoized_args_still_stores_dict_payload() -> None:
    """The jsonb memos are a PG-binding cache, the args' payload/metadata
    fields stay the dict form: an InMemoryBackend enqueue of args whose
    encodings were already memoized (as a PG enqueue would have) still
    stores and dispatches the dicts, the memo never becomes the stored
    value."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    args = _make_args()
    args_jsonb = _records.payload_jsonb_param(args)
    meta_jsonb = _records.metadata_jsonb_param(args)
    assert args_jsonb is not None and meta_jsonb is not None

    row = await backend.enqueue(args)

    stored = backend._jobs[row.id]  # type: ignore[reportPrivateUsage]  # Why: the pin reads the stored row directly, the dict form is the storage contract.
    assert stored.payload == {"value": 1}
    assert isinstance(stored.payload, dict)


# ── _enqueue_batch_fast: schedule_to_close_interval + result_ttl ────────


async def test_enqueue_batch_fast_schedule_interval_and_result_ttl() -> None:
    """``schedule_to_close_interval`` and ``result_ttl`` are carried into the
    post-COPY fixup arrays (server-side computation); the COPY returns a row
    count."""
    conn = _FakeEnqueueConn(copy_result="COPY 2")
    pool = _FakePool(conn)
    args = _make_args(
        schedule_to_close_interval=timedelta(hours=1),
        result_ttl=timedelta(hours=2),
        scheduled_at=_NOW + timedelta(minutes=5),
    )

    count = await _enqueue_batch_fast(pool, _SQL, _SCHEMA_LABEL, [args])

    assert count == 2
    # The wake is the fixup's own: COPY lands every row 'scheduled' so the
    # INSERT trigger stays silent, and the fixup statement carries one
    # pg_notify gated server-side on a row it actually made runnable. These
    # rows are future-dated, so the gate selects none of them; the statement
    # text still binds the gate and the channel.
    fixup_calls = [sql for sql in conn.execute_calls if "pg_notify" in sql]
    assert len(fixup_calls) == 1
    assert "status = 'pending'" in fixup_calls[0]


# ── _enqueue_batch_fast: scheduled vs pending status ─────────────────────


async def test_enqueue_batch_fast_immediate_job_is_pending() -> None:
    """A job with ``scheduled_at <= now`` lands ``pending`` (not
    ``scheduled``) - decided by the post-COPY fixup UPDATE's server CASE,
    never in Python."""
    conn = _FakeEnqueueConn(copy_result="COPY 1")
    pool = _FakePool(conn)
    args = _make_args(scheduled_at=_NOW)  # immediate

    count = await _enqueue_batch_fast(pool, _SQL, _SCHEMA_LABEL, [args])
    assert count == 1


async def test_enqueue_batch_fast_does_not_retry_a_post_copy_protocol_error() -> None:
    """Only the COPY's stale-descriptor failure is recoverable.

    On a bare caller connection the COPY has already committed when the
    fixup runs. A protocol error from that later statement must propagate
    without reloading the schema cache or re-driving the durable COPY.
    """
    error = ProtocolViolationError("post-COPY fixup failed")

    class _FixupFailsConn(_FakeEnqueueConn):
        def __init__(self) -> None:
            super().__init__()
            self.copy_calls = 0
            self.reload_calls = 0

        def is_in_transaction(self) -> bool:
            return False

        def is_closed(self) -> bool:
            return False

        async def reload_schema_state(self) -> None:
            self.reload_calls += 1

        async def copy_records_to_table(
            self,
            table: str,
            *,
            records: list[object],
            columns: list[str],
            schema_name: str,
        ) -> str:
            self.copy_calls += 1
            return await super().copy_records_to_table(
                table, records=records, columns=columns, schema_name=schema_name
            )

        async def execute(self, sql: str, *args: object) -> str:
            raise error

    conn = _FixupFailsConn()

    with pytest.raises(ProtocolViolationError) as raised:
        await _enqueue_batch_fast(
            _FakePool(conn),
            _SQL,
            _SCHEMA_LABEL,
            [_make_args()],
            connection=conn,
            enforce_max_pending=False,
        )

    assert raised.value is error
    assert conn.copy_calls == 1
    assert conn.reload_calls == 0


# ── Fake pool ────────────────────────────────────────────────────────────


class _FakePool:
    """Minimal asyncpg.Pool stand-in yielding a fixed connection."""

    def __init__(self, conn: _FakeEnqueueConn) -> None:
        self._conn = conn
        self.acquire_count = 0
        # (conn, timeout) per release: pins that the enqueue paths route
        # their releases through the retry guard's bounded channel.
        self.releases: list[tuple[_FakeEnqueueConn, float | None]] = []

    def acquire(self) -> "_PoolCtx":
        self.acquire_count += 1
        return _PoolCtx(self._conn)

    async def release(
        self,
        conn: _FakeEnqueueConn,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: models asyncpg's Pool.release(timeout=...) signature: the guard's bounded-release channel, not a cancel scope.
    ) -> None:
        self.releases.append((conn, timeout))


class _FakePoolSequence:
    """Pool stand-in handing out a different fake connection per acquire,
    so retry logic can be driven deterministically."""

    def __init__(self, conns: list[_FakeEnqueueConn]) -> None:
        self._conns = conns
        self.acquire_count = 0
        self.releases: list[tuple[_FakeEnqueueConn, float | None]] = []

    def acquire(self) -> "_PoolCtx":
        conn = self._conns[self.acquire_count]
        self.acquire_count += 1
        return _PoolCtx(conn)

    async def release(
        self,
        conn: _FakeEnqueueConn,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: models asyncpg's Pool.release(timeout=...) signature: the guard's bounded-release channel, not a cancel scope.
    ) -> None:
        self.releases.append((conn, timeout))


class _TimeoutRecordingPoolSequence:
    """Awaitable-acquire pool stand-in recording the checkout bound per attempt."""

    def __init__(self, conns: list[_FakeEnqueueConn]) -> None:
        self._conns = conns
        self.acquire_count = 0
        self.acquire_timeouts: list[float | None] = []
        self.releases: list[tuple[_FakeEnqueueConn, float | None]] = []

    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: models asyncpg's Pool.acquire(timeout=...) signature: the guard's bounded checkout channel, not a cancel scope.
    ) -> _FakeEnqueueConn:
        self.acquire_timeouts.append(timeout)
        conn = self._conns[self.acquire_count]
        self.acquire_count += 1
        return conn

    async def release(
        self,
        conn: _FakeEnqueueConn,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: models asyncpg's Pool.release(timeout=...) signature: the guard's bounded-release channel, not a cancel scope.
    ) -> None:
        self.releases.append((conn, timeout))


def _legacy_violation() -> asyncpg.UniqueViolationError:
    exc = asyncpg.UniqueViolationError("duplicate key")
    exc.constraint_name = "jobs_idempotency_key_uniq"  # type: ignore[attr-defined]  # Why: asyncpg sets constraint_name at runtime; assigning for test setup.
    return exc


class _LegacyFailConn(_FakeEnqueueConn):
    """Connection whose INSERT raises a legacy-index UniqueViolationError."""

    def __init__(self, exc: asyncpg.UniqueViolationError, **kwargs: object) -> None:
        super().__init__(**kwargs)  # type: ignore[arg-type]
        self._exc = exc

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        if "INSERT" in sql.upper():
            raise self._exc
        return await super().fetchrow(sql, *args)

    async def fetch(self, sql: str, *args: object) -> list[_Record]:
        if "INSERT" in sql.upper():
            raise self._exc
        return await super().fetch(sql, *args)


# ── _enqueue: legacy-index violation retry (rolling-deploy window) ───────
#
# During the pre/post overlap window the legacy single-column idempotency
# index is a non-arbiter index for this release's INSERTs. A violation
# against it means either genuine cross-scope reuse (must raise the typed
# migration-pending error) or a same-pair race against a concurrent
# old-shape INSERT (must dedupe cleanly after one retry, because a
# unique-violation report implies the conflicting transaction committed).


async def test_legacy_violation_same_pair_race_retries_and_dedupes() -> None:
    """First attempt violates the legacy index (same-pair race); the retry
    on a fresh transaction finds the raced row via the composite arbiter
    and returns it -- no error surfaces to the caller."""
    existing_id = new_job_id()
    existing_rec = _Record(_full_record(job_id=existing_id))
    first = _LegacyFailConn(_legacy_violation())
    # Retry: INSERT ON CONFLICT DO NOTHING returns nothing (the row the
    # racing transaction committed now conflicts via the composite
    # arbiter); the follow-up SELECT by (scope, key) returns it.
    second = _FakeEnqueueConn(fetchrow_map={"idempotency_key = $2": existing_rec})
    pool = _FakePoolSequence([first, second])
    clock = FakeClock(_NOW)

    row = await _enqueue(pool, _SQL, _SCHEMA_LABEL, clock, _make_args(idempotency_key="k"))  # type: ignore[arg-type]

    assert isinstance(row, JobRow)
    assert row.id == existing_id
    assert pool.acquire_count == 2


async def test_legacy_violation_twice_raises_typed_migration_error() -> None:
    """Genuine cross-scope reuse violates the legacy index on both
    attempts; the caller gets ScopedIdempotencyMigrationPendingError with
    the raw driver error as __cause__."""
    first = _LegacyFailConn(_legacy_violation())
    second = _LegacyFailConn(_legacy_violation())
    pool = _FakePoolSequence([first, second])
    clock = FakeClock(_NOW)
    args = _make_args(idempotency_key="k", idempotency_scope="run-B")

    with pytest.raises(ScopedIdempotencyMigrationPendingError) as exc_info:
        await _enqueue(pool, _SQL, _SCHEMA_LABEL, clock, args)  # type: ignore[arg-type]

    err = exc_info.value
    assert err.idempotency_key == "k"
    assert err.idempotency_scope == "run-B"
    assert isinstance(err.__cause__, asyncpg.UniqueViolationError)
    assert pool.acquire_count == 2


async def test_enqueue_with_conn_legacy_violation_converts_without_retry() -> None:
    """On a caller-owned connection the transaction is already aborted, so
    the typed error is raised immediately -- no retry is possible."""
    conn = _LegacyFailConn(_legacy_violation())
    clock = FakeClock(_NOW)

    with pytest.raises(ScopedIdempotencyMigrationPendingError) as exc_info:
        await _enqueue_with_conn(conn, _SQL, _SCHEMA_LABEL, clock, _make_args(idempotency_key="k"))

    assert isinstance(exc_info.value.__cause__, asyncpg.UniqueViolationError)


# ── _enqueue under the dead-connection retry guard ────────────────
#
# The retry wrapper must absorb the dead-on-acquire race without ever
# re-running a write that was already acknowledged. Three orderings:
#
# 1. The connection is poisoned before the INSERT is sent: the statement
#    fails locally (nothing reached the server), no write is durable, the
#    retry runs and succeeds. The wrapper's original purpose.
# 2. The INSERT is acknowledged (committed, autocommit) and the release's
#    reset then fails (the parked-error-consume connection): the guard's
#    checkout swallows the release failure, the caller gets the row, and
#    no second INSERT is issued.
# 3. The INSERT is acknowledged and a later statement of the same attempt
#    (the keyed arm's follow-up SELECT) fails with InternalClientError:
#    the guard's mark refuses the retry; the error propagates and the
#    INSERT count stays one.
#
# What a refused-path regression would actually do (jobs.id is
# ``uuid PRIMARY KEY`` and the op re-runs with the SAME args): the re-issued
# INSERT raises UniqueViolationError for an enqueue that already committed,
# an error returned for work that succeeded, whose caller-side retry (a
# fresh enqueue call, a fresh id) is the route that runs the job twice. The
# unit pins below hold the deterministic refusal; the fleet interruption pin
# (test_fleet_pg_transient_failure.py) holds the live no-UniqueViolation /
# durability side.


class _CountingInsertConn(_FakeEnqueueConn):
    """Counts INSERT statements issued (the re-issue observable)."""

    def __init__(self, **kwargs: object) -> None:
        super().__init__(**kwargs)  # type: ignore[arg-type]
        self.insert_calls = 0

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        if "INSERT" in sql.upper():
            self.insert_calls += 1
        return await super().fetchrow(sql, *args)


class _ParkedBeforeInsertConn(_CountingInsertConn):
    """The dead-on-acquire case: the pooled connection was poisoned before
    handout, so the first statement (the plain arm's INSERT) fails locally
    with the driver's state error -- nothing was sent, nothing committed."""

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        if "INSERT" in sql.upper():
            self.insert_calls += 1
            raise InternalClientError(
                "cannot switch to state 15; another operation (2) is in progress"
            )
        return await super().fetchrow(sql, *args)


class _ParkedAfterInsertConn(_CountingInsertConn):
    """The server's FATAL lands between the INSERT's acknowledgement and
    the next statement: the write is durable and every later statement of
    the attempt fails locally with the driver's state error."""

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        if "INSERT" in sql.upper():
            # _CountingInsertConn.fetchrow does the counting; this override
            # only arms the parked state after the acknowledged INSERT.
            rec = await super().fetchrow(sql, *args)
            self._parked = True  # type: ignore[attr-defined]  # Why: test-local state on the fake; _FakeEnqueueConn is not slotted.
            return rec
        if getattr(self, "_parked", False):
            raise InternalClientError(
                "cannot switch to state 15; another operation (2) is in progress"
            )
        return await super().fetchrow(sql, *args)


class _ReleaseFailPool(_FakePool):
    """Pool whose release fails the way asyncpg's does on a parked
    connection: the reset raises, the holder terminates the connection and
    re-raises (the release path)."""

    def __init__(self, conn: _FakeEnqueueConn, exc: BaseException) -> None:
        super().__init__(conn)
        self._exc = exc

    async def release(
        self,
        conn: _FakeEnqueueConn,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: models asyncpg's Pool.release(timeout=...) signature: the guard's bounded-release channel, not a cancel scope.
    ) -> None:
        await super().release(conn, timeout=timeout)
        raise self._exc


async def test_enqueue_poisoned_before_the_insert_retries_and_succeeds() -> None:
    """Ordering 1: a locally-poisoned first statement (nothing sent) costs
    one transparent retry on a fresh connection. Marking-before-the-write
    would have refused this retry -- the reason the guard marks at the
    acknowledgement, not at issuance."""
    first = _ParkedBeforeInsertConn()
    second = _CountingInsertConn(fetchrow_map={"INSERT": _Record(_full_record())})  # type: ignore[arg-type]
    pool = _FakePoolSequence([first, second])
    clock = FakeClock(_NOW)

    row = await _enqueue(pool, _SQL, _SCHEMA_LABEL, clock, _make_args())  # type: ignore[arg-type]

    assert isinstance(row, JobRow)
    assert pool.acquire_count == 2, "the dead-on-acquire failure must retry once"
    assert first.insert_calls == 1 and second.insert_calls == 1
    # The retry's release went through the guard's bounded channel.
    assert all(timeout is not None for _conn, timeout in pool.releases)


async def test_enqueue_preserves_acquire_timeout_across_the_retry() -> None:
    """The caller's checkout bound reaches both the initial attempt and the
    one dead-on-acquire retry."""
    first = _ParkedBeforeInsertConn()
    second = _CountingInsertConn(fetchrow_map={"INSERT": _Record(_full_record())})  # type: ignore[arg-type]
    pool = _TimeoutRecordingPoolSequence([first, second])

    row = await _enqueue(
        pool,  # type: ignore[arg-type]  # Why: narrow awaitable-acquire pool stand-in exercises the retry guard's timeout channel.
        _SQL,
        _SCHEMA_LABEL,
        FakeClock(_NOW),
        _make_args(),
        acquire_timeout=1.25,
    )

    assert isinstance(row, JobRow)
    assert pool.acquire_timeouts == [1.25, 1.25]
    assert pool.acquire_count == 2
    assert all(timeout is not None for _conn, timeout in pool.releases)


async def test_enqueue_rejects_invalid_acquire_timeout_before_pool_checkout() -> None:
    """An invalid checkout bound refuses before the pool is touched."""
    with pytest.raises(ValueError, match="acquire_timeout"):
        await _enqueue(
            _ForbiddenPool(),  # type: ignore[arg-type]  # Why: the pool must not be reached; its acquire raises AssertionError.
            _SQL,
            _SCHEMA_LABEL,
            FakeClock(_NOW),
            _make_args(),
            acquire_timeout=0,
        )


async def test_enqueue_committed_insert_survives_a_failed_release() -> None:
    """Ordering 2 (the duplication half): the INSERT is acknowledged and
    committed (autocommit), then the release's reset fails on the parked
    connection. The caller must get the committed row -- an error here is
    exactly what invited the caller-side re-enqueue that duplicated the
    job -- and the INSERT must have run exactly once."""
    conn = _CountingInsertConn(fetchrow_map={"INSERT": _Record(_full_record())})  # type: ignore[arg-type]
    pool = _ReleaseFailPool(
        conn,
        InternalClientError("cannot switch to state 15; another operation (2) is in progress"),
    )
    clock = FakeClock(_NOW)

    row = await _enqueue(pool, _SQL, _SCHEMA_LABEL, clock, _make_args())  # type: ignore[arg-type]

    assert isinstance(row, JobRow)
    assert pool.acquire_count == 1, "a release failure is not an op failure; no retry may run"
    assert conn.insert_calls == 1, "no second INSERT: the first was acknowledged and committed"


async def test_enqueue_post_insert_statement_error_never_re_runs_the_write() -> None:
    """Ordering 3 (the wrote-then-read case): the INSERT is acknowledged
    (dedup arm: no RETURNING row) and the follow-up SELECT then fails
    locally on the parked connection. The guard's mark refuses the retry:
    the error propagates and the INSERT count stays one. A wrapper that
    reads every InternalClientError as dead-on-acquire and re-runs
    the enqueue with the same args -- against the jobs primary key that
    re-run raises UniqueViolationError for an enqueue that already
    committed, the error-for-succeeded-work whose caller-side retry (a
    fresh id) runs the job twice."""
    conn = _ParkedAfterInsertConn()  # INSERT returns None (ON CONFLICT); follow-up SELECT parks
    pool = _FakePool(conn)
    clock = FakeClock(_NOW)

    with pytest.raises(InternalClientError, match="cannot switch to state 15"):
        await _enqueue(pool, _SQL, _SCHEMA_LABEL, clock, _make_args(idempotency_key="k"))  # type: ignore[arg-type]

    assert pool.acquire_count == 1, (
        "a retry after an acknowledged write re-issues the INSERT with the "
        "same id: a UniqueViolationError for work that succeeded, and the "
        "invitation for the caller's fresh-id re-enqueue that runs the job "
        "twice"
    )
    assert conn.insert_calls == 1


async def test_enqueue_batch_committed_transaction_survives_a_failed_release() -> None:
    """The batch arm's ordering-2: the batch transaction's COMMIT is
    acknowledged, then the release fails. The committed rows are returned,
    the batch INSERT ran once, no retry."""
    args = _make_args()
    conn = _FakeEnqueueConn(fetch_map={"FROM unnest(": [_Record(_full_record(job_id=args.id))]})
    pool = _ReleaseFailPool(
        conn,
        InternalClientError("cannot switch to state 15; another operation (2) is in progress"),
    )

    rows = await _enqueue_batch(pool, _SQL, _SCHEMA_LABEL, [args])  # type: ignore[arg-type]

    assert len(rows) == 1
    assert rows[0].id == args.id
    assert pool.acquire_count == 1


async def test_enqueue_batch_mid_transaction_error_allows_the_safe_retry() -> None:
    """The batch arm's mid-transaction shape: the batch's driving statement
    fails locally on a parked/dead connection while the transaction is
    still OPEN: pre-COMMIT, so the mark has not been set (the flag goes
    up only at the transaction's COMMIT acknowledgement) and the whole
    batch rolled back server-side when the server died. The retry is
    therefore provably safe, and it MUST run: re-executing the batch
    atomically on a fresh connection is how the drain survives the
    interruption. (Contrast the refused path: a failure after the COMMIT
    acknowledgement would propagate: that arm is pinned by the
    release-failure and post-INSERT tests above.)"""

    # Model the simplest in-transaction failure: the driving fetch fails
    # parked, before any row was acknowledged.
    class _ParkedMidTxConn(_FakeEnqueueConn):
        async def fetch(self, sql: str, *args: object) -> list[_Record]:
            raise InternalClientError(
                "cannot switch to state 15; another operation (2) is in progress"
            )

    first = _ParkedMidTxConn()
    args = _make_args()
    second = _FakeEnqueueConn(fetch_map={"FROM unnest(": [_Record(_full_record(job_id=args.id))]})
    pool = _FakePoolSequence([first, second])

    rows = await _enqueue_batch(pool, _SQL, _SCHEMA_LABEL, [args])  # type: ignore[arg-type]

    assert len(rows) == 1
    assert pool.acquire_count == 2, (
        "a mid-transaction failure rolled the batch back server-side; "
        "the retry re-runs it atomically and must run"
    )


async def test_enqueue_batch_legacy_violation_retries_and_dedupes() -> None:
    """Batch path: same-pair race on the first attempt aborts the whole
    batch statement; the retry dedupes the raced item via the composite
    arbiter and the follow-up fetch."""
    existing_id = new_job_id()
    existing_rec = _Record({**_full_record(job_id=existing_id), "idempotency_key": "k"})
    first = _LegacyFailConn(_legacy_violation())
    # Retry: the multi-row INSERT dedupes (RETURNING empty); the existing
    # row is fetched via the (scope, key) pairs join.
    second = _FakeEnqueueConn(fetch_map={"JOIN unnest": [existing_rec]})
    pool = _FakePoolSequence([first, second])
    args = _make_args(idempotency_key="k")

    rows = await _enqueue_batch(pool, _SQL, _SCHEMA_LABEL, [args])  # type: ignore[arg-type]

    assert len(rows) == 1
    assert rows[0].id == existing_id
    assert pool.acquire_count == 2


async def test_enqueue_batch_legacy_violation_twice_raises_typed_error() -> None:
    first = _LegacyFailConn(_legacy_violation())
    second = _LegacyFailConn(_legacy_violation())
    pool = _FakePoolSequence([first, second])

    with pytest.raises(ScopedIdempotencyMigrationPendingError) as exc_info:
        await _enqueue_batch(pool, _SQL, _SCHEMA_LABEL, [_make_args(idempotency_key="k")])  # type: ignore[arg-type]

    assert isinstance(exc_info.value.__cause__, asyncpg.UniqueViolationError)
    assert pool.acquire_count == 2


async def test_enqueue_batch_with_conn_legacy_violation_converts_without_retry() -> None:
    conn = _LegacyFailConn(_legacy_violation())

    with pytest.raises(ScopedIdempotencyMigrationPendingError) as exc_info:
        await _enqueue_batch(
            None,
            _SQL,
            _SCHEMA_LABEL,
            [_make_args(idempotency_key="k")],
            connection=conn,  # type: ignore[arg-type]
        )

    assert isinstance(exc_info.value.__cause__, asyncpg.UniqueViolationError)


class _PoolCtx:
    """asyncpg.PoolAcquireContext stand-in: both awaitable and async-CM,
    the real surface's documented dual shape (``await pool.acquire()`` /
    ``async with pool.acquire()``). The retry guard's checkout uses the
    await form plus an explicit ``pool.release(conn, timeout=...)``."""

    def __init__(self, conn: _FakeEnqueueConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeEnqueueConn:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass

    def __await__(self):
        return self.__aenter__().__await__()
