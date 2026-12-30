"""Tests for ``sync_actor_config``: drift detection, forced overwrite, and UPSERT.

Unit-tier tests use a fake ``asyncpg.Connection``; integration-tier tests
use a real Postgres container via ``pg_conn``.
"""

import asyncio
from dataclasses import dataclass, field
from typing import Any

import asyncpg
import pytest
import structlog.types
from pydantic import BaseModel

from taskq._ids import new_base62
from taskq._json import dumps_str, loads
from taskq.actor import actor
from taskq.actor_config import CAPACITY_FIELDS, ActorConfig, actor_config_from_ref
from taskq.exceptions import ActorConfigDriftList
from taskq.testing.assertions import wait_for_condition
from taskq.worker.startup import sync_actor_config


@dataclass
class FakeRecord:
    """A record-like object that supports dict-style key access."""

    _fields: dict[str, object] = field(default_factory=dict[str, object])

    def __getitem__(self, key: str) -> object:
        return self._fields[key]


class FakeAsyncpgConnection:
    """A test-double for ``asyncpg.Connection`` that records SELECT/UPSERT calls."""

    def __init__(self) -> None:
        self._select_rows: list[FakeRecord] = []
        self._transaction_count: int = 0
        self._transaction_depth: int = 0
        self._fetch_calls: list[tuple[str, list[Any]]] = []
        self._execute_calls: list[tuple[str, list[Any]]] = []

    def set_select_rows(self, rows: list[FakeRecord]) -> None:
        self._select_rows = list(rows)

    @property
    def transaction_count(self) -> int:
        return self._transaction_count

    async def fetch(self, query: str, *params: Any) -> list[FakeRecord]:
        self._fetch_calls.append((query, list(params)))
        if "SELECT name, retiring_at FROM" in query:
            # The retirement check reads queues, not the actor_config rows
            # this double was seeded with; no stored queue is retiring in
            # these boot cases.
            return []
        if query.lstrip().startswith("INSERT"):
            # The upsert, whose RETURNING reports one row per registered
            # actor. Recorded in ``_execute_calls`` — that list is "the
            # upsert statements this boot ran", which is what the arms
            # below count and inspect. The created verdict comes from the
            # rows this fake was told already exist, the same answer the
            # real statement's ``OLD.actor IS NULL`` gives.
            self._execute_calls.append((query, list(params)))
            known = {row["actor"]: row for row in self._select_rows}
            returned: list[FakeRecord] = []
            for index, actor_name in enumerate(params[0]):
                existing = known.get(actor_name)
                stored_priority = None if existing is None else existing["default_priority"]
                stored_tags = None if existing is None else existing["actor_tags"]
                declared_priority = params[12][index]
                declared_tags = params[13][index]
                returned.append(
                    FakeRecord(
                        {
                            "created": existing is None,
                            "actor": actor_name,
                            # NEW.queue: the stored queue for an existing row
                            # (the conflict arm never writes queue), the
                            # declared queue for a created one - the field
                            # the boot's post-upsert retirement check reads
                            # for its created assignments.
                            "queue": (
                                existing["queue"] if existing is not None else str(params[3][index])
                            ),
                            "stored_default_priority": stored_priority,
                            "registered_default_priority": (
                                stored_priority if declared_priority is None else declared_priority
                            ),
                            "stored_actor_tags": stored_tags,
                            "registered_actor_tags": (
                                stored_tags if declared_tags is None else loads(declared_tags)
                            ),
                        }
                    )
                )
            return returned
        return list(self._select_rows)

    async def execute(self, query: str, *params: Any) -> str:
        if "pg_advisory_xact_lock" not in query:
            # The retirement preflight's advisory lock is a lifecycle
            # statement, not one of "the upsert statements this boot ran".
            self._execute_calls.append((query, list(params)))
        return "OK"

    async def fetchval(self, query: str, *params: Any) -> object:
        if "transaction_isolation" in query:
            # Every unit-tier boot here runs READ COMMITTED, the level the
            # fresh-read half of the retirement check decides by.
            return "read committed"
        raise AssertionError(f"unexpected fetchval: {query}")

    def transaction(self) -> "FakeTransaction":
        return FakeTransaction(self)


class FakeTransaction:
    """Async context manager that records enter/exit and can fail.

    ``transaction_count`` counts top-level transactions only: a context
    entered while another is open is a savepoint inside it, exactly as
    asyncpg models nesting, so the retirement check's own savepoint does
    not read as a second boot transaction.
    """

    def __init__(self, fake_conn: FakeAsyncpgConnection) -> None:
        self._conn = fake_conn
        self._entered = False

    async def __aenter__(self) -> "FakeTransaction":
        self._conn._transaction_depth += 1
        if self._conn._transaction_depth == 1:
            self._conn._transaction_count += 1
        self._entered = True
        return self

    async def __aexit__(self, *args: object) -> None:
        if not self._entered:
            raise RuntimeError("transaction exited without entering")
        self._conn._transaction_depth -= 1


def _make_record(
    actor: str,
    max_concurrent: int | None = None,
    max_pending: int | None = None,
    queue: str = "default",
    result_ttl: float | None = None,
    metadata: dict[str, object] | None = None,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    default_priority: int | None = None,
    actor_tags: list[str] | None = None,
) -> FakeRecord:
    md = metadata if metadata is not None else {}
    return FakeRecord(
        {
            "actor": actor,
            "max_concurrent": max_concurrent,
            "max_pending": max_pending,
            "queue": queue,
            "result_ttl": result_ttl,
            "metadata": dumps_str(md),
            "max_attempts": max_attempts,
            "retry_kind": retry_kind,
            "default_priority": default_priority,
            "actor_tags": actor_tags,
        }
    )


def _make_config(
    actor: str,
    max_concurrent: int | None = None,
    max_pending: int | None = None,
    queue: str = "default",
    result_ttl: float | None = None,
    metadata: dict[str, object] | None = None,
    default_priority: int | None = None,
    actor_tags: tuple[str, ...] | None = None,
) -> ActorConfig:
    return ActorConfig(
        actor=actor,
        max_concurrent=max_concurrent,
        max_pending=max_pending,
        queue=queue,
        result_ttl=result_ttl,
        metadata=metadata if metadata is not None else {},
        default_priority=default_priority,
        actor_tags=actor_tags,
    )


# ── Helpers for integration tests ────────────────────────────────────────────


class _Payload(BaseModel):
    key: str = "value"


@actor(name="declared_actor", priority=5, tags=["tenant:acme", "billing"])
async def _declared_actor(payload: _Payload) -> None:
    del payload


async def _ensure_schema(conn: asyncpg.Connection, schema: str) -> None:
    from taskq.migrate import apply_pending

    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)


async def _select_configs(conn: asyncpg.Connection, schema: str) -> list[dict[str, object]]:
    rows = await conn.fetch(
        f'SELECT actor, max_concurrent, max_pending, queue, result_ttl, metadata, max_attempts, retry_kind, default_priority, actor_tags FROM "{schema}".actor_config ORDER BY actor'
    )
    return [dict(row) for row in rows]


def _synced_events(
    capture: list[structlog.types.EventDict],
) -> list[structlog.types.EventDict]:
    return [event for event in capture if event["event"] == "actor-config-synced"]


async def _another_backend_waits_on_a_lock(conn: asyncpg.Connection) -> bool:
    """Whether a backend in THIS database is parked on a lock right now.

    The server-side fact a race harness waits for, never a sleep. Scoped to
    ``current_database()``: the shared test cluster hosts every module's own
    database, and another module's parked statement is not this test's
    contention.
    """
    waiting = await conn.fetchval(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() AND wait_event_type = 'Lock'"
    )
    return bool(waiting)


# ═══════════════════════════════════════════════════════════════════════════════
# Unit-tier tests (fake connection)
# ═══════════════════════════════════════════════════════════════════════════════


# ── Drift detection with force=False ──────────────────────────────────


@pytest.mark.asyncio
async def test_capacity_divergence_max_concurrent_does_not_raise() -> None:
    """max_concurrent divergence is an expected operator override, not an error.

    Pre-populate SELECT with max_concurrent=5 for actor "X"; register
    max_concurrent=3. sync_actor_config must not raise - the stored
    value is authoritative and capacity divergence is never fatal,
    regardless of ``force``.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", max_concurrent=5, queue="default")])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=3)],
        force=False,
    )

    # upsert still executed; capacity divergence never blocks startup.
    assert len(fake_conn._execute_calls) == 1


@pytest.mark.asyncio
async def test_capacity_comparison_follows_capacity_fields_extension(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Every field added to CAPACITY_FIELDS joins the stored-row comparison.

    ``max_attempts`` is an existing carrier and record attribute used here as
    the added field, so extending the table needs no production schema change.
    """
    monkeypatch.setattr(
        "taskq.worker.startup.CAPACITY_FIELDS",
        (*CAPACITY_FIELDS, "max_attempts"),
    )
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", max_attempts=3)])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [ActorConfig(actor="X", max_concurrent=None, queue="default", max_attempts=5)],
    )

    assert len(fake_conn._execute_calls) == 1
    override_events = [
        event
        for event in structlog_capture
        if event["event"] == "actor-config-capacity-override" and event["field"] == "max_attempts"
    ]
    assert len(override_events) == 1
    assert override_events[0]["registered"] == 5
    assert override_events[0]["stored"] == 3


# ── Multi-field drift ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_multi_field_drift_only_metadata_raises() -> None:
    """Mixed drift: max_concurrent (capacity) + queue (assignment) + metadata
    (structural) differ.

    Only metadata raises; the queue assignment is operator-owned once a row
    exists (moved by `taskq actor-config move-queue`) and a differing
    literal is the rolling-deploy window of a move, not a bug - while
    max_concurrent divergence is silently accepted as an operator override.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [
            _make_record(
                "X",
                max_concurrent=5,
                queue="default",
                metadata={"x": 1},
            )
        ]
    )

    with pytest.raises(ActorConfigDriftList) as exc_info:
        await sync_actor_config(
            fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
            [
                _make_config(
                    "X",
                    max_concurrent=3,
                    queue="critical",
                    metadata={"x": 2},
                )
            ],
            force=False,
        )

    drift_list = exc_info.value
    assert len(drift_list.drifts) == 1

    fields = {d.field for d in drift_list.drifts}
    assert fields == {"metadata"}


# ── force=True path ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_force_true_drift_proceeds_with_upsert() -> None:
    """force=True path: drift detected, UPSERT proceeds, returns None."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", max_concurrent=5, queue="default")])

    result = await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=3)],
        force=True,
    )

    assert result is None
    # upsert executed despite drift
    assert len(fake_conn._execute_calls) == 1


# ── Empty actor_configs list ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_empty_actor_configs_noop() -> None:
    """Empty actor_configs list: no SELECT, no UPSERT, returns None."""
    fake_conn = FakeAsyncpgConnection()

    result = await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [],
    )

    assert result is None
    assert len(fake_conn._fetch_calls) == 0
    assert len(fake_conn._execute_calls) == 0


# ── Metadata structural equality ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_metadata_structural_equality_no_drift() -> None:
    """Metadata structural equality: stored {"a": 1, "b": 2} vs
    registered {"b": 2, "a": 1} - no drift raised, UPSERT proceeds.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [
            _make_record(
                "X",
                max_concurrent=3,
                queue="default",
                metadata={"a": 1, "b": 2},
            )
        ]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=3, metadata={"b": 2, "a": 1})],
        force=False,
    )

    # No ActorConfigDriftList raised; upsert executed
    assert len(fake_conn._execute_calls) == 1


@pytest.mark.asyncio
async def test_metadata_jsonb_boolean_and_number_are_drift() -> None:
    """JSONB keeps a boolean distinct from the numerically equal number."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", metadata={"enabled": 1})])

    with pytest.raises(ActorConfigDriftList):
        await sync_actor_config(
            fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
            [_make_config("X", metadata={"enabled": True})],
            force=False,
        )

    assert fake_conn._execute_calls == []


@pytest.mark.asyncio
async def test_metadata_jsonb_large_integer_and_equal_float_have_no_drift() -> None:
    """JSONB compares the encoded decimal, not the float's binary integer value."""
    integer = 1_000_000_000_000_000_100
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", metadata={"value": integer})])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", metadata={"value": float(integer)})],
        force=False,
    )

    assert len(fake_conn._execute_calls) == 1


# ── Single transaction ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_single_transaction_wraps_both_phases() -> None:
    """Single transaction: assert conn.transaction() is entered exactly once
    across the SELECT and UPSERT.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=3)],
    )

    assert fake_conn.transaction_count == 1


# ── Invalid schema ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_invalid_schema_raises_value_error() -> None:
    """Invalid schema identifier raises ValueError before any I/O."""
    fake_conn = FakeAsyncpgConnection()

    with pytest.raises(ValueError, match="invalid schema"):
        await sync_actor_config(
            fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
            [_make_config("X")],
            schema="bad; DROP TABLE",
        )

    assert fake_conn._fetch_calls == []
    assert fake_conn._execute_calls == []


# ── New actor (no stored row) - no drift ─────────────────────────────────────


@pytest.mark.asyncio
async def test_new_actor_no_stored_row_no_drift() -> None:
    """A new actor with no stored row produces no drift error and UPSERT proceeds."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=3)],
        force=False,
    )

    # No ActorConfigDriftList raised; upsert executed
    assert len(fake_conn._execute_calls) == 1


@pytest.mark.asyncio
async def test_metadata_nul_byte_rejected_before_upsert() -> None:
    """``@actor(metadata={...})`` is user-supplied. A NUL (U+0000) anywhere
    in it must be rejected by the jsonb NUL guard *before* the UPSERT is
    executed - a NUL reaching Postgres' jsonb parser raises
    ``UntranslatableCharacterError`` (a ``PostgresError``), which is exactly
    the exception class treated as retryable infra failure elsewhere in the
    worker; the guard must fire first so this surfaces as an immediate,
    unambiguous ``ValueError`` instead."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    with pytest.raises(ValueError, match="NUL"):
        await sync_actor_config(
            fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
            [_make_config("X", metadata={"note": "bad\x00value"})],
            force=False,
        )

    assert fake_conn._execute_calls == []


# ── max_pending upsert array ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_max_pending_int_in_upsert_array() -> None:
    """sync_actor_config with max_pending=100 passes 100 in the upsert mp_array."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=None, max_pending=100)],
        force=True,
    )

    assert len(fake_conn._execute_calls) == 1
    _sql, params = fake_conn._execute_calls[0]
    # params order: actor_names, mc_array, mp_array, queue_array, result_ttl_array, metadata_array
    assert params[2] == [100]


@pytest.mark.asyncio
async def test_max_pending_none_in_upsert_array() -> None:
    """sync_actor_config with max_pending=None passes None in the upsert mp_array."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=None, max_pending=None)],
        force=True,
    )

    assert len(fake_conn._execute_calls) == 1
    _sql, params = fake_conn._execute_calls[0]
    assert params[2] == [None]


# ── max_pending drift ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_capacity_divergence_max_pending_does_not_raise() -> None:
    """max_pending divergence with force=False does not raise.

    Pre-populate SELECT with max_pending=50 for actor "X"; register
    max_pending=100. sync_actor_config must not raise, and the UPSERT
    still runs (the stored 50 is preserved by the UPSERT's SQL, not by
    control flow - see test_upsert_sql_preserves_capacity_on_conflict).
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [_make_record("X", max_concurrent=None, max_pending=50, queue="default")]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=None, max_pending=100)],
        force=False,
    )

    assert len(fake_conn._execute_calls) == 1


@pytest.mark.asyncio
async def test_capacity_divergence_result_ttl_does_not_raise() -> None:
    """result_ttl divergence is an expected operator override, not an error.

    Pre-populate SELECT with result_ttl=60.0 for actor "X"; register
    result_ttl=120.0. sync_actor_config must not raise - the stored
    value is authoritative and capacity divergence is never fatal,
    regardless of ``force``.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", result_ttl=60.0, queue="default")])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", result_ttl=120.0)],
        force=False,
    )

    assert len(fake_conn._execute_calls) == 1


# ── upsert SQL shape ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_upsert_sql_preserves_operator_owned_columns_on_conflict() -> None:
    """The rendered UPSERT's conflict arm rewrites a capacity column only
    for a code-owned actor that declared it, and never the queue
    assignment.

    This is what actually preserves a stored capacity value - and, across
    the rolling-deploy window of `taskq actor-config move-queue`, the moved
    queue assignment - across startups: a worker still carrying the old
    literal boots, and its UPSERT cannot flip the row back. The stored
    values the guards preserve are pinned against real PG below and in
    test_actor_config_capacity_owner_sync.py.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", max_concurrent=3, max_pending=100, result_ttl=60.0)],
    )

    sql, params = fake_conn._execute_calls[0]
    on_conflict = sql.split("DO UPDATE SET", 1)[1].split("RETURNING", 1)[0]
    # The capacity assignments are CASE-guarded on three bound owner sets
    # ($15..$17): an operator-owned actor is in none of them, so its
    # stored capacity survives every boot.
    assert "max_concurrent = CASE WHEN EXCLUDED.actor = ANY($15::text[])" in on_conflict
    assert "max_pending    = CASE WHEN EXCLUDED.actor = ANY($16::text[])" in on_conflict
    assert "result_ttl     = CASE WHEN EXCLUDED.actor = ANY($17::text[])" in on_conflict
    assert "queue" not in on_conflict
    assert "metadata" in on_conflict
    # The retry curve stays seed-only: present in the INSERT list so a first
    # registration seeds it, absent from the conflict arm so a re-boot never
    # overwrites what the seed (or a NULL left by a pre-curve row) holds.
    assert "retry_base" not in on_conflict
    assert "retry_cap" not in on_conflict
    assert "retry_backoff" not in on_conflict
    assert "retry_jitter" not in on_conflict
    # The default operator-owned fleet binds three empty owner sets.
    assert params[14] == []
    assert params[15] == []
    assert params[16] == []


@pytest.mark.asyncio
async def test_upsert_sql_updates_retry_contract_on_conflict() -> None:
    """The rendered UPSERT's ON CONFLICT clause assigns max_attempts and
    retry_kind from EXCLUDED, the code-owned family.

    These two columns decide how many attempts a server-side fire gets
    and which retry family it belongs to: cron fires and the admin
    run-now build their EnqueueArgs from the stored actor_config row
    (cron_loop's fire reads max_attempts/retry_kind straight off the
    row). If the conflict arm left them at the first-registration value,
    an actor re-registering with a changed RetryPolicy would silently
    serve every later server-side fire a stale retry contract, which is
    exactly the bug this pin exists to keep dead.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X")],
    )

    sql, _params = fake_conn._execute_calls[0]
    on_conflict = sql.split("DO UPDATE SET", 1)[1]
    assert "max_attempts   = EXCLUDED.max_attempts" in on_conflict
    assert "retry_kind     = EXCLUDED.retry_kind" in on_conflict


@pytest.mark.asyncio
async def test_retry_contract_arrays_in_upsert_params() -> None:
    """The declared max_attempts/retry_kind reach the UPSERT as the last
    two parameter arrays ($11 smallint[], $12 text[]).

    Appended after the curve arrays so the long-standing positional
    assertions (params[0]..params[9]) keep their meaning.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [
            ActorConfig(
                actor="X",
                max_concurrent=None,
                queue="default",
                max_attempts=50,
                retry_kind="indefinite",
            )
        ],
    )

    assert len(fake_conn._execute_calls) == 1
    _sql, params = fake_conn._execute_calls[0]
    assert params[10] == [50]
    assert params[11] == ["indefinite"]


@pytest.mark.asyncio
async def test_retry_contract_divergence_warns_and_does_not_raise(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A stored/registered retry-contract mismatch is a warning, never an
    error, and the UPSERT still rewrites the stored pair.

    Code owns these columns: the boot overwrites the stored value with
    the registered literal on every sync. The warning is what makes the
    overwrite visible (parity with the capacity/queue override events),
    since server-side fires read the row this statement is about to
    change.
    """
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows(
        [_make_record("X", queue="default", max_attempts=3, retry_kind="transient")]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [
            ActorConfig(
                actor="X",
                max_concurrent=None,
                queue="default",
                max_attempts=50,
                retry_kind="indefinite",
            )
        ],
        force=False,
    )

    assert len(fake_conn._execute_calls) == 1

    # The warning must actually fire: deleting the logger.warning call below
    # must turn this pin red, the overwrite it announces would otherwise be
    # silent. The event carries the pre-write stored pair - it announces the
    # mismatch the upsert is about to erase, not the converged values it
    # just wrote (a warning describing a mismatch it already erased would be
    # noise about nothing).
    change_events = [
        e for e in structlog_capture if e["event"] == "actor-config-retry-contract-change"
    ]
    assert len(change_events) == 1, (
        "a stored/registered retry-contract mismatch must emit exactly one "
        f"actor-config-retry-contract-change warning per changed actor per "
        f"boot; got {len(change_events)}: {change_events!r}"
    )
    event = change_events[0]
    assert event["actor"] == "X"
    assert event["registered"] == {"max_attempts": 50, "retry_kind": "indefinite"}
    assert event["stored"] == {"max_attempts": 3, "retry_kind": "transient"}, (
        "the warning must describe the STORED pair it is about to overwrite "
        "(the pre-write state server-side fires were reading), not the "
        f"converged pair the upsert just wrote: {event['stored']!r}"
    )


@pytest.mark.asyncio
async def test_retry_contract_convergence_is_quiet_on_the_next_boot(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A boot whose stored pair already matches the declared literal emits no
    retry-contract warning.

    The columns are code-owned and rewritten on every boot, so after the
    boot that observed a mismatch the stored values CONVERGE to the
    declared ones: a warning that kept firing on every subsequent boot
    would be noise about a change that already landed, and would bury the
    one boot where the change is real. The cardinality is exactly once per
    change."
    """
    fake_conn = FakeAsyncpgConnection()
    # The stored row as boot 1's upsert left it: converged to the declared
    # literal. Boot 2 reads exactly this row.
    fake_conn.set_select_rows(
        [_make_record("X", queue="default", max_attempts=50, retry_kind="indefinite")]
    )

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [
            ActorConfig(
                actor="X",
                max_concurrent=None,
                queue="default",
                max_attempts=50,
                retry_kind="indefinite",
            )
        ],
        force=False,
    )

    assert len(fake_conn._execute_calls) == 1
    change_events = [
        e for e in structlog_capture if e["event"] == "actor-config-retry-contract-change"
    ]
    assert not change_events, (
        "a converged stored pair must not warn: the change was announced by "
        f"the boot that observed the mismatch, later boots are quiet. "
        f"Got {change_events!r}"
    )


# ── The declared enqueue defaults (priority, tags) ─────────────────────


@pytest.mark.asyncio
async def test_defaults_change_warns_only_when_overwriting_a_stored_declaration(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Overwriting a stored non-NULL default logs one warning per changed
    field, carrying the pre-write values it is about to erase."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", default_priority=1, actor_tags=["old"])])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", default_priority=2, actor_tags=("new",))],
    )

    changes = {
        event["field"]: event
        for event in structlog_capture
        if event["event"] == "actor-config-defaults-change"
    }
    assert set(changes) == {"default_priority", "actor_tags"}
    assert changes["default_priority"]["registered"] == 2
    assert changes["default_priority"]["stored"] == 1
    assert tuple(changes["actor_tags"]["registered"]) == ("new",)
    assert tuple(changes["actor_tags"]["stored"]) == ("old",), (
        "the warning must describe the stored value it is about to overwrite"
    )


@pytest.mark.asyncio
async def test_defaults_backfill_on_a_first_upgrade_boot_is_silent(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A stored NULL is the unsynced state, not a declaration to change:
    the boot that backfills it must not warn."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X")])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", default_priority=4, actor_tags=("backfilled",))],
    )

    assert not [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]


@pytest.mark.asyncio
async def test_a_converged_boot_does_not_warn_about_the_defaults(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The boot after a change reads the values it wrote and stays quiet."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", default_priority=4, actor_tags=["converged"])])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X", default_priority=4, actor_tags=("converged",))],
    )

    assert not [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]


@pytest.mark.asyncio
async def test_an_undeclared_carrier_is_silent_about_stored_defaults(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A synthetic carrier (workflow sub-jobs, harness seeds) declares no
    defaults; the boot neither warns nor (via the COALESCE) writes them."""
    fake_conn = FakeAsyncpgConnection()
    fake_conn.set_select_rows([_make_record("X", default_priority=4, actor_tags=["stored"])])

    await sync_actor_config(
        fake_conn,  # pyright: ignore[reportArgumentType] Why: FakeAsyncpgConnection is a unit-test double; real asyncpg.Connection subtyping would require protocol-level mocking
        [_make_config("X")],
    )

    assert len(fake_conn._execute_calls) == 1
    assert not [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]


# ═══════════════════════════════════════════════════════════════════════════════
# Integration-tier tests (real PG via pg_conn fixture)
# ═══════════════════════════════════════════════════════════════════════════════


# ── sync three actors on empty table ──────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_sync_three_actors_empty_table(
    pg_conn: asyncpg.Connection,
) -> None:
    """start with empty actor_config; sync three actors;
    assert all three rows present with expected values.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    configs = [
        _make_config("a", max_concurrent=5, queue="default"),
        _make_config("b", max_concurrent=10, queue="critical"),
        _make_config("c", max_concurrent=None, queue="low"),
    ]

    await sync_actor_config(pg_conn, configs, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 3

    by_actor = {row["actor"]: row for row in rows}
    assert by_actor["a"]["max_concurrent"] == 5
    assert by_actor["a"]["queue"] == "default"
    assert by_actor["b"]["max_concurrent"] == 10
    assert by_actor["b"]["queue"] == "critical"
    assert by_actor["c"]["max_concurrent"] is None
    assert by_actor["c"]["queue"] == "low"


# ── Re-sync with no changes ─────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_resync_no_changes_no_error(
    pg_conn: asyncpg.Connection,
) -> None:
    """Re-sync with no changes: no error, row count unchanged, data unchanged."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    configs = [_make_config("a", max_concurrent=5, queue="default")]
    await sync_actor_config(pg_conn, configs, schema=schema)

    # Re-sync same configs - no drift exception
    await sync_actor_config(pg_conn, configs, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["max_concurrent"] == 5
    assert rows[0]["queue"] == "default"


# ── Re-sync with drift and force=False ───────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_queue_drift_force_false_boots_and_row_unchanged(
    pg_conn: asyncpg.Connection,
) -> None:
    """Re-sync with a differing queue (assignment drift) and force=False:
    no exception - this is the rolling-deploy window of a move - and the
    stored assignment survives the boot (the UPSERT never rewrites it).
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=5, queue="default")
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=5, queue="critical")]

    await sync_actor_config(pg_conn, changed, force=False, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["max_concurrent"] == 5
    assert rows[0]["queue"] == "default", "a differing literal must not flip the stored assignment"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_metadata_drift_force_false_raises_table_unchanged(
    pg_conn: asyncpg.Connection,
) -> None:
    """Re-sync with differing metadata (structural) and force=False:
    ActorConfigDriftList raised; table is unchanged.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=5, queue="default", metadata={"x": 1})
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=5, queue="default", metadata={"x": 2})]

    with pytest.raises(ActorConfigDriftList) as exc_info:
        await sync_actor_config(pg_conn, changed, force=False, schema=schema)

    assert {d.field for d in exc_info.value.drifts} == {"metadata"}

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["max_concurrent"] == 5
    assert rows[0]["queue"] == "default"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_capacity_drift_force_false_does_not_raise(
    pg_conn: asyncpg.Connection,
) -> None:
    """Re-sync with a differing max_concurrent (capacity) and force=False:
    no exception, and the stored value is unchanged (operator-owned).
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=5, queue="default")
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=3, queue="default")]
    await sync_actor_config(pg_conn, changed, force=False, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["max_concurrent"] == 5, "stored capacity must survive a differing literal"
    assert rows[0]["queue"] == "default"


# ── Re-sync with force=True ──────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_queue_drift_force_true_preserves_stored_queue(
    pg_conn: asyncpg.Connection,
) -> None:
    """Re-sync with a differing queue and force=True: the stored queue is
    preserved - force governs metadata only, and a force-boot rewriting the
    assignment from a stale literal is exactly the move-undo hazard the
    conflict clause forecloses.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=5, queue="default")
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=5, queue="critical")]

    await sync_actor_config(pg_conn, changed, force=True, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["queue"] == "default"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_metadata_drift_force_true_overwrites(
    pg_conn: asyncpg.Connection,
) -> None:
    """Re-sync with differing metadata and force=True: the stored metadata
    is updated (the flag's remaining purpose).
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=5, queue="default", metadata={"x": 1})
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=5, queue="default", metadata={"x": 2})]

    await sync_actor_config(pg_conn, changed, force=True, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["queue"] == "default"
    assert loads(rows[0]["metadata"]) == {"x": 2}


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_force_true_never_overwrites_capacity_or_queue(
    pg_conn: asyncpg.Connection,
) -> None:
    """force=True overwrites metadata drift but never touches the capacity
    fields or the queue assignment.

    Registers a differing max_concurrent and queue simultaneously with
    force=True: neither is overwritten - both are operator-owned once the
    row exists.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=5, queue="default")
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=3, queue="critical")]
    await sync_actor_config(pg_conn, changed, force=True, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["queue"] == "default", "force=True must not overwrite the queue assignment"
    assert rows[0]["max_concurrent"] == 5, "force=True must not overwrite capacity fields"


# ── max_pending persistence ───────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_max_pending_persisted(
    pg_conn: asyncpg.Connection,
) -> None:
    """After sync_actor_config, query returns the persisted max_pending."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    configs = [_make_config("a", max_concurrent=None, max_pending=100)]
    await sync_actor_config(pg_conn, configs, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["max_pending"] == 100


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_max_pending_divergence_survives_resync(
    pg_conn: asyncpg.Connection,
) -> None:
    """Pre-seed actor_config with max_pending=50, register with max_pending=100,
    sync_actor_config: no exception, and the stored 50 is preserved (operator-owned).
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=None, max_pending=50)
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=None, max_pending=100)]
    await sync_actor_config(pg_conn, changed, force=False, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["max_pending"] == 50


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_result_ttl_divergence_survives_resync(
    pg_conn: asyncpg.Connection,
) -> None:
    """Pre-seed actor_config with result_ttl=60.0, register with result_ttl=120.0,
    sync_actor_config: no exception, and the stored 60.0 is preserved (operator-owned).
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    original = _make_config("a", max_concurrent=5, queue="default", result_ttl=60.0)
    await sync_actor_config(pg_conn, [original], schema=schema)

    changed = [_make_config("a", max_concurrent=5, queue="default", result_ttl=120.0)]
    await sync_actor_config(pg_conn, changed, force=False, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["result_ttl"] == 60.0, "stored capacity must survive a differing literal"
    assert rows[0]["queue"] == "default"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_max_pending_none_round_trip(
    pg_conn: asyncpg.Connection,
) -> None:
    """Register an actor with no max_pending, sync, query - column is SQL NULL."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    configs = [_make_config("a", max_concurrent=None, max_pending=None)]
    await sync_actor_config(pg_conn, configs, schema=schema)

    rows = await _select_configs(pg_conn, schema)
    assert len(rows) == 1
    assert rows[0]["max_pending"] is None


# ── Created-vs-updated telemetry from the statement's own RETURNING ────


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_boot_line_reports_the_single_statement_mixed_owner_split(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The boot line aggregates the one upsert statement's own verdict.

    One operator-owned and one code-owned actor ride the SAME statement.
    Both rows must count as created on the first boot and updated on
    re-sync; dropping the statement's RETURNING rows would undercount
    silently.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)
    configs = [
        _make_config("a"),
        ActorConfig(
            actor="b",
            max_concurrent=None,
            queue="default",
            capacity_owner="code",
        ),
    ]

    await sync_actor_config(pg_conn, configs, schema=schema)
    first = _synced_events(structlog_capture)
    assert len(first) == 1
    assert first[0]["total_count"] == 2
    assert first[0]["created_count"] == 2
    assert first[0]["updated_count"] == 0
    assert first[0]["created_actors"] == ["a", "b"]

    structlog_capture.clear()
    await sync_actor_config(pg_conn, configs, schema=schema)
    second = _synced_events(structlog_capture)
    assert len(second) == 1
    assert second[0]["created_count"] == 0, (
        f"a re-sync of existing rows must not report them as created; got {second[0]!r}"
    )
    assert second[0]["updated_count"] == 2
    assert second[0]["created_actors"] == []


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_boot_line_stays_exact_when_a_peer_registers_under_it(
    pg_dsn: str,
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A peer's registration landing between this boot's SELECT and its
    UPSERT does not fool the split: the row the SELECT did not see but the
    UPSERT updated is reported as updated, not created.

    This is the window a pre-read cannot close - the peer's row is
    uncommitted when this boot reads, and the upsert waits on its lock
    before updating it - and it is exactly why the split comes from
    ``RETURNING OLD.actor IS NULL`` rather than from the pre-read.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)
    configs = [_make_config("a"), _make_config("b")]

    peer = await asyncpg.connect(pg_dsn)
    try:
        tx = peer.transaction()
        await tx.start()
        await peer.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            "b",
            "default",
        )
        sync_task = asyncio.create_task(sync_actor_config(pg_conn, configs, schema=schema))
        try:
            # Polled over the peer, not ``pg_conn``: that one is inside the
            # upsert this wait is about.
            await wait_for_condition(
                lambda: _another_backend_waits_on_a_lock(peer),
                description=(
                    "the boot's upsert to park on the peer's uncommitted actor_config row"
                ),
                timeout=10.0,
            )
        except BaseException:
            sync_task.cancel()
            raise
        await tx.commit()
        await asyncio.wait_for(sync_task, timeout=10.0)
    finally:
        await peer.close()

    synced = _synced_events(structlog_capture)
    assert len(synced) == 1
    assert synced[0]["created_actors"] == ["a"], (
        "the row the peer inserted under this boot must not be reported as "
        f"created here; got {synced[0]!r}"
    )
    assert synced[0]["created_count"] == 1
    assert synced[0]["updated_count"] == 1

    rows = await _select_configs(pg_conn, schema)
    assert sorted(row["actor"] for row in rows) == ["a", "b"]


# ── Declared defaults persist, converge, and backfill ──────────────────


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_a_real_declaration_reaches_its_stored_row(
    pg_conn: asyncpg.Connection,
) -> None:
    """The real producer-to-row path: an ``@actor(priority=..., tags=...)``
    declaration projects through ``actor_config_from_ref`` — the exact carrier
    the worker bootstrap syncs — and lands on the row."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    await sync_actor_config(pg_conn, [actor_config_from_ref(_declared_actor)], schema=schema)

    row = (await _select_configs(pg_conn, schema))[0]
    assert row["default_priority"] == 5
    assert row["actor_tags"] == ["tenant:acme", "billing"]


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_boot_writes_declared_defaults_including_zero_and_empty(
    pg_conn: asyncpg.Connection,
) -> None:
    """The row carries the declared priority and tags verbatim: an authoritative
    ``0`` and an authoritative empty tag list are values, not absences, and a
    multi-element list keeps its declaration order."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    await sync_actor_config(
        pg_conn,
        [
            _make_config("plain", default_priority=0, actor_tags=()),
            _make_config(
                "tagged",
                default_priority=-2,
                actor_tags=("tenant:acme", "billing", "tier:gold"),
            ),
        ],
        schema=schema,
    )

    rows = {row["actor"]: row for row in await _select_configs(pg_conn, schema)}
    assert rows["plain"]["default_priority"] == 0
    assert rows["plain"]["actor_tags"] == []
    assert rows["tagged"]["default_priority"] == -2
    assert rows["tagged"]["actor_tags"] == ["tenant:acme", "billing", "tier:gold"], (
        "the JSONB transit must preserve the declaration order of the tag list"
    )


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_a_jagged_tag_batch_round_trips_per_actor(
    pg_conn: asyncpg.Connection,
) -> None:
    """One statement carries actors with zero, one, and three tags: each row
    gets its own array, which a ``text[][]`` bind could not express."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    await sync_actor_config(
        pg_conn,
        [
            _make_config("none", actor_tags=None),
            _make_config("empty", actor_tags=()),
            _make_config("one", actor_tags=("solo",)),
            _make_config("three", actor_tags=("a", "b", "c")),
        ],
        schema=schema,
    )

    rows = {row["actor"]: row for row in await _select_configs(pg_conn, schema)}
    assert rows["none"]["actor_tags"] is None
    assert rows["empty"]["actor_tags"] == []
    assert rows["one"]["actor_tags"] == ["solo"]
    assert rows["three"]["actor_tags"] == ["a", "b", "c"]


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_a_backfill_boot_is_silent_and_converges(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A row written before the columns existed reads NULL; the first boot that
    declares defaults backfills it without a change warning, and the next boot
    reads its own values."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)
    await pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
        "X",
        "default",
    )

    configs = [_make_config("X", default_priority=3, actor_tags=("alpha",))]
    await sync_actor_config(pg_conn, configs, schema=schema)

    assert not [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ], "the first upgrade boot backfills NULL rows; it must not report a change"
    row = (await _select_configs(pg_conn, schema))[0]
    assert row["default_priority"] == 3
    assert row["actor_tags"] == ["alpha"]

    structlog_capture.clear()
    await sync_actor_config(pg_conn, configs, schema=schema)
    assert not [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_changed_defaults_converge_and_warn_once_per_field(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A later boot carrying changed declarations overwrites the stored row —
    including a cleared tag list — and announces each changed field once."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    await sync_actor_config(
        pg_conn,
        [_make_config("X", default_priority=1, actor_tags=("old",))],
        schema=schema,
    )
    structlog_capture.clear()

    await sync_actor_config(
        pg_conn,
        [_make_config("X", default_priority=0, actor_tags=())],
        schema=schema,
    )

    row = (await _select_configs(pg_conn, schema))[0]
    assert row["default_priority"] == 0, "an explicit 0 converges the stored priority"
    assert row["actor_tags"] == [], "an explicit empty list converges the stored tags"

    changes = [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]
    assert len(changes) == 2, f"one warning per changed field per boot; got {changes!r}"
    by_field = {event["field"]: event for event in changes}
    assert set(by_field) == {"default_priority", "actor_tags"}
    assert by_field["default_priority"]["actor"] == "X"
    assert by_field["default_priority"]["stored"] == 1
    assert by_field["default_priority"]["registered"] == 0
    assert by_field["default_priority"]["log_level"] == "warning"
    assert by_field["actor_tags"]["actor"] == "X"
    assert by_field["actor_tags"]["stored"] == ("old",)
    assert by_field["actor_tags"]["registered"] == ()
    assert by_field["actor_tags"]["log_level"] == "warning"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_each_default_converges_and_warns_independently(
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Changing one default neither rewrites nor announces the other."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)
    await sync_actor_config(
        pg_conn,
        [
            _make_config("priority", default_priority=1, actor_tags=("same",)),
            _make_config("tags", default_priority=1, actor_tags=("old",)),
        ],
        schema=schema,
    )
    structlog_capture.clear()

    await sync_actor_config(
        pg_conn,
        [
            _make_config("priority", default_priority=0, actor_tags=("same",)),
            _make_config("tags", default_priority=1, actor_tags=()),
        ],
        schema=schema,
    )

    rows = {row["actor"]: row for row in await _select_configs(pg_conn, schema)}
    assert (rows["priority"]["default_priority"], rows["priority"]["actor_tags"]) == (
        0,
        ["same"],
    )
    assert (rows["tags"]["default_priority"], rows["tags"]["actor_tags"]) == (1, [])
    changes = [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]
    assert len(changes) == 2
    by_key = {(event["actor"], event["field"]): event for event in changes}
    assert set(by_key) == {
        ("priority", "default_priority"),
        ("tags", "actor_tags"),
    }
    priority_event = by_key[("priority", "default_priority")]
    assert priority_event["stored"] == 1
    assert priority_event["registered"] == 0
    assert priority_event["log_level"] == "warning"
    tags_event = by_key[("tags", "actor_tags")]
    assert tags_event["stored"] == ("old",)
    assert tags_event["registered"] == ()
    assert tags_event["log_level"] == "warning"


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_an_undeclared_carrier_never_erases_stored_defaults(
    pg_conn: asyncpg.Connection,
) -> None:
    """A synthetic carrier (``default_priority=None``, ``actor_tags=None``)
    that boots after a real worker leaves the stored declarations intact."""
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)

    await sync_actor_config(
        pg_conn,
        [_make_config("X", default_priority=6, actor_tags=("keep", "these"))],
        schema=schema,
    )
    await sync_actor_config(pg_conn, [_make_config("X")], schema=schema)

    row = (await _select_configs(pg_conn, schema))[0]
    assert row["default_priority"] == 6
    assert row["actor_tags"] == ["keep", "these"]


@pytest.mark.asyncio
@pytest.mark.integration
async def test_integration_concurrent_backfill_warns_for_the_later_non_null_change(
    pg_dsn: str,
    pg_conn: asyncpg.Connection,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Two boots can both read NULL before either upsert commits.

    The first write is a silent backfill, but the second then changes a
    non-NULL stored declaration and must emit the usual per-field warnings.
    """
    schema = f"tacs_{new_base62()}".lower()
    await _ensure_schema(pg_conn, schema)
    await pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
        "X",
        "default",
    )

    locker = await asyncpg.connect(pg_dsn)
    peer = await asyncpg.connect(pg_dsn)
    try:
        tx = locker.transaction()
        await tx.start()
        await locker.execute(
            f'UPDATE "{schema}".actor_config SET queue = queue WHERE actor = $1',
            "X",
        )
        tasks = [
            asyncio.create_task(
                sync_actor_config(
                    pg_conn,
                    [_make_config("X", default_priority=2, actor_tags=("first",))],
                    schema=schema,
                )
            ),
            asyncio.create_task(
                sync_actor_config(
                    peer,
                    [_make_config("X", default_priority=3, actor_tags=("second",))],
                    schema=schema,
                )
            ),
        ]
        try:

            async def both_upserts_are_waiting() -> bool:
                waiting = await locker.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "AND pid <> pg_backend_pid() AND wait_event_type = 'Lock'"
                )
                return waiting == 2

            await wait_for_condition(
                both_upserts_are_waiting,
                description="both boots to read NULL and park on the row lock",
                timeout=10.0,
            )
            await tx.commit()
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=10.0)
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
    finally:
        await peer.close()
        await locker.close()

    row = (await _select_configs(pg_conn, schema))[0]
    winning_priority = row["default_priority"]
    assert winning_priority in (2, 3)
    if winning_priority == 3:
        expected_stored_priority, expected_registered_priority = 2, 3
        expected_stored_tags, expected_registered_tags = ("first",), ("second",)
    else:
        expected_stored_priority, expected_registered_priority = 3, 2
        expected_stored_tags, expected_registered_tags = ("second",), ("first",)
    assert row["actor_tags"] == list(expected_registered_tags)

    changes = [
        event for event in structlog_capture if event["event"] == "actor-config-defaults-change"
    ]
    assert len(changes) == 2
    by_field = {event["field"]: event for event in changes}
    assert set(by_field) == {"default_priority", "actor_tags"}
    assert by_field["default_priority"]["actor"] == "X"
    assert by_field["default_priority"]["stored"] == expected_stored_priority
    assert by_field["default_priority"]["registered"] == expected_registered_priority
    assert by_field["default_priority"]["log_level"] == "warning"
    assert by_field["actor_tags"]["actor"] == "X"
    assert by_field["actor_tags"]["stored"] == expected_stored_tags
    assert by_field["actor_tags"]["registered"] == expected_registered_tags
    assert by_field["actor_tags"]["log_level"] == "warning"
