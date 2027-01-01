"""Unit and CLI tier for the ``queues`` operator surface input validation.

The integration tier (test_queue_ops_integration.py) covers the SQL path
on real Postgres; these tests pin the guards that must reject a bad value
*before anything is written*.

The headline case is ``max_concurrent=0``: it parses, passes a naive
``< 0`` guard, and only dies on the table's CHECK constraint
(``max_concurrent IS NULL or max_concurrent >= 1`` -
01.00.04_01_pre_queue_concurrency.sql) after the round trip, surfacing a
raw asyncpg ``CheckViolationError`` traceback to the operator. NULL is
the uncapped state; an emergency drain to 0 belongs to
``actor_config.max_concurrent`` (per-actor), which legitimately allows
it.
"""

import asyncio
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest
import structlog
from typer.testing import CliRunner

from taskq.cli import app
from taskq.constants import MAX_QUEUE_MAX_CONCURRENT
from taskq.exceptions import (
    QueueRetirementBlockedError,
    QueueRetirementSchemaError,
    QueueRetiringError,
)
from taskq.queue_retirement import (
    QUEUE_RETIREMENT_BLOCKER_CAP,
    OverrideRetargetResult,
    QueueRetirementStatus,
)
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.testing.assertions import plain_cli_output
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.worker.queue_ops import (
    queue_retirement_status,
    queue_retirement_statuses,
    retarget_queue_overrides,
    retire_queue,
    set_queue_max_concurrent,
    set_queue_max_concurrent_per_key,
    set_queue_mode,
    set_queue_retiring,
    unretire_queue,
)

runner = CliRunner()


class _RecordingConn:
    """Stub connection: records every statement a call issues and answers it
    plausibly, so a guard that fails to fire shows up as a write here rather
    than as a downstream error.

    The ``queues`` upsert (``fetchrow``) and the slot reconcile
    (``fetch``) are the two shapes the operator setters reach.
    """

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.calls: list[tuple[str, tuple[object, ...]]] = []
        # An UPDATE of a row that does not exist returns nothing; a test can
        # ask the stub to answer that shape.
        self.return_no_row = False

    def transaction(self) -> Any:
        """The real setters open one; a stub transaction is a no-op scope."""
        return nullcontext()

    async def fetchrow(self, query: str, *args: object) -> dict[str, object] | None:
        self.statements.append(query)
        self.calls.append((query, args))
        if self.return_no_row:
            return None
        # A plausible stored row, so a call that misses the guard fails on
        # "did not raise" rather than on a downstream assert.
        return {
            "name": "q",
            "mode": "strict_fifo",
            "max_concurrent": 0,
            "paused_at": None,
            "max_concurrent_per_key": None,
            "retiring_at": None,
        }

    async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
        self.statements.append(query)
        self.calls.append((query, args))
        # The slot reconcile: one row, nothing inserted, deleted or held-back,
        # and the queue-cap authority fence's verdict.
        return [{"inserted": [], "deleted": [], "skipped_held": [], "authorized": True}]


# ── ops tier ─────────────────────────────────────────────────────────────


async def test_rejects_zero_max_concurrent_without_writing() -> None:
    """0 is not a queue cap - NULL is. The guard must fire before the
    statement, or the DB CHECK answers with a raw CheckViolationError."""
    conn = _RecordingConn()
    with pytest.raises(ValueError, match="max_concurrent"):
        await set_queue_max_concurrent(conn, "q", 0)
    assert conn.statements == []


async def test_rejects_negative_max_concurrent_without_writing() -> None:
    conn = _RecordingConn()
    with pytest.raises(ValueError, match="max_concurrent"):
        await set_queue_max_concurrent(conn, "q", -1)
    assert conn.statements == []


async def test_zero_via_bool_is_rejected_too() -> None:
    """``False`` is an ``int`` and would be written as 0 - the same DB
    CHECK violation, so the ``>= 1`` guard must see it."""
    conn = _RecordingConn()
    with pytest.raises(ValueError, match="max_concurrent"):
        await set_queue_max_concurrent(conn, "q", False)  # type: ignore[arg-type]  # Why: the guard exists precisely because bool slips past isinstance(x, int).
    assert conn.statements == []


async def test_one_and_none_pass_validation() -> None:
    """Boundary values are not validation errors (their write semantics
    are covered by the integration tier)."""
    conn = _RecordingConn()
    await set_queue_max_concurrent(conn, "q", 1)
    await set_queue_max_concurrent(conn, "q", None)
    assert len(conn.statements) == 4, conn.statements


async def test_set_max_concurrent_reconciles_the_slot_bucket_in_the_same_call() -> None:
    """The cap IS its slot bucket, so one call must write the ``queues`` row
    and reconcile ``reservation_slots``: a committed cap whose bucket says
    something else is a queue whose cap lies. Clearing drains the bucket
    (``slots=0``) rather than registering a cap that can never admit."""
    conn = _RecordingConn()
    await set_queue_max_concurrent(conn, "q", 4)

    assert len(conn.calls) == 2, conn.calls
    upsert, reconcile = conn.calls
    assert "INSERT INTO" in upsert[0] and "max_concurrent" in upsert[0], upsert[0]
    assert upsert[1] == ("q", 4)
    bucket = queue_concurrency_reservation_name("q")
    assert reconcile[1][:2] == (bucket, 4), (
        "the bucket must be reconciled to the new cap in the same call"
    )
    assert "generate_series" in reconcile[0], (
        "the reconcile must stay set-based (one statement, generate_series), "
        "never a per-slot Python loop"
    )

    conn = _RecordingConn()
    await set_queue_max_concurrent(conn, "q", None)
    upsert, reconcile = conn.calls
    assert upsert[1] == ("q", None)
    assert reconcile[1][:2] == (bucket, 0), (
        "clearing a cap must drain the bucket, not register a zero-slot cap"
    )


# ── per-partition cap: the guard fires before any write ─────────────────
#
# ``max_concurrent_per_key`` is a different budget from ``max_concurrent``:
# it bounds one tenant of a round-robin queue and owns no slot bucket of its
# own, so the write is one guarded row update and nothing else.


async def test_partition_cap_domain_is_rejected_before_writing() -> None:
    """0, negatives, and above the practical ceiling never reach the row.

    A cap of zero is not a drain state (clearing the cap is), and the table's
    own CHECK would answer a bad value with a raw ``CheckViolationError``
    traceback after the round trip; the seam answers first, with nothing
    issued.
    """
    for bad in (0, -1, MAX_QUEUE_MAX_CONCURRENT + 1, False):
        conn = _RecordingConn()
        with pytest.raises(ValueError, match="max_concurrent_per_key"):
            await set_queue_max_concurrent_per_key(
                conn,
                "q",
                bad,  # type: ignore[arg-type]  # Why: the guard exists precisely because a bool or an out-of-domain int slips past the annotation.
            )
        assert conn.statements == [], bad


async def test_partition_cap_write_is_one_statement() -> None:
    """A cap write owes no slot-bucket reconcile or other follow-up query.

    Real PostgreSQL tests own the absent/wrong-mode refusal and concurrent
    mode interleavings; this unit seam pins only the round-trip bound.
    """
    conn = _RecordingConn()
    await set_queue_max_concurrent_per_key(conn, "q", 4)

    assert len(conn.calls) == 1, conn.calls
    _, args = conn.calls[0]
    assert args == ("q", 4)


async def test_clearing_a_partition_cap_on_an_absent_queue_returns_the_default_view() -> None:
    """An absent row has no cap, so clearing it writes nothing; the caller
    still gets the queue's effective configuration (the defaults) rather
    than an error or a ``None`` row it would have to special-case."""
    conn = _RecordingConn()
    conn.return_no_row = True

    row = await set_queue_max_concurrent_per_key(conn, "never-seen", None)

    assert row.name == "never-seen"
    assert (row.mode, row.max_concurrent, row.paused_at, row.max_concurrent_per_key) == (
        "strict_fifo",
        None,
        None,
        None,
    )


async def test_clearing_a_partition_cap_on_an_absent_queue_still_refuses_a_cap() -> None:
    """The same empty RETURNING means a refusal when a cap was requested."""
    conn = _RecordingConn()
    conn.return_no_row = True

    with pytest.raises(ValueError, match="round_robin"):
        await set_queue_max_concurrent_per_key(conn, "never-seen", 4)


# ── queue name charset ───────────────────────────────────────────────────
#
# ``set_queue_mode``/``set_queue_max_concurrent`` upsert an operator-supplied
# name. They validated ``schema`` and ``mode`` but never the name, making them
# the only write path in TaskQ able to create a queue name the rest of the
# system rejects. ":" is the critical case: queue names are concatenated
# into the flat ``taskq:global:queue:`` reservation namespace, where "foo:eu"
# is indistinguishable from queue "foo" in an "eu" sub-namespace, so two
# queues could share or steal one cap's slots. The row is inert today (the
# cap bootstrap matches against validated ``settings.queues``) -- a row that
# can never match anything, waiting for whoever finds it later.


async def test_set_queue_mode_rejects_a_colon_name_without_writing() -> None:
    conn = _RecordingConn()
    with pytest.raises(ValueError, match="invalid queue name"):
        await set_queue_mode(conn, "foo:eu", "round_robin")
    assert conn.statements == []


async def test_set_queue_max_concurrent_rejects_a_colon_name_without_writing() -> None:
    conn = _RecordingConn()
    with pytest.raises(ValueError, match="invalid queue name"):
        await set_queue_max_concurrent(conn, "foo:eu", 4)
    assert conn.statements == []


async def test_queue_name_rejection_names_the_character_and_the_allowed_set() -> None:
    """ "invalid" alone leaves the operator guessing which character lost."""
    conn = _RecordingConn()
    with pytest.raises(ValueError) as excinfo:
        await set_queue_mode(conn, "foo:eu", "round_robin")
    message = str(excinfo.value)
    assert "':'" in message, message
    assert "A-Za-z0-9_.-" in message, message


async def test_set_queue_retiring_rejects_a_colon_name_without_writing() -> None:
    conn = _RecordingConn()
    with pytest.raises(ValueError, match="invalid queue name"):
        await set_queue_retiring(conn, "foo:eu", True)
    assert conn.statements == []


async def test_relaxed_charset_still_passes() -> None:
    """The charset was just relaxed to allow a leading digit, dots and
    hyphens -- the guard must not re-tighten it."""
    conn = _RecordingConn()
    await set_queue_mode(conn, "2024-backfill.eu", "round_robin")
    await set_queue_max_concurrent(conn, "_default", 4)
    assert len(conn.statements) == 3


# ── CLI tier ─────────────────────────────────────────────────────────────


def _patch_db(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Fake asyncpg.connect + the ops function; return captured calls."""

    class _FakeConn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _FakeConn()

    captured: dict[str, Any] = {}

    async def fake_set(
        conn: Any, name: str, max_concurrent: int | None, *, schema: str = "taskq"
    ) -> None:
        captured["set"] = {"name": name, "max_concurrent": max_concurrent, "schema": schema}

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.set_queue_max_concurrent", fake_set)
    return captured


def test_cli_zero_max_concurrent_rejected_before_any_db_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`--max-concurrent 0` must die at argument parsing, before the
    connection is even opened - not surface a DB traceback."""
    captured = _patch_db(monkeypatch)
    result = runner.invoke(app, ["queues", "set-max-concurrent", "q", "--max-concurrent", "0"])
    assert result.exit_code != 0, f"stdout: {result.output}"
    assert "set" not in captured, "0 must be rejected before any DB write"


def test_cli_ops_value_error_exits_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    """A ValueError from the ops layer (e.g. an invalid schema identifier)
    must print the reason and exit 1 - mirroring `_queues_set_mode`'s
    handler - not propagate as a traceback."""

    class _FakeConn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _FakeConn()

    async def fake_set(
        conn: Any, name: str, max_concurrent: int | None, *, schema: str = "taskq"
    ) -> None:
        raise ValueError("max_concurrent must be >= 1 or None, got 0")

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.set_queue_max_concurrent", fake_set)

    result = runner.invoke(app, ["queues", "set-max-concurrent", "q", "--max-concurrent", "5"])
    assert result.exit_code == 1
    assert "max_concurrent must be >= 1" in plain_cli_output(result.stderr)
    # The clean path: click/typer convert the handled exit to SystemExit. If
    # the ops ValueError escaped instead, result.exception would be that
    # ValueError - the traceback-to-operator failure mode.
    assert isinstance(result.exception, SystemExit)
    assert "Traceback" not in plain_cli_output(result.output)


class _ClosableRecordingConn(_RecordingConn):
    """``_RecordingConn`` plus the ``close`` the CLI's bounded teardown calls."""

    async def close(self) -> None: ...


def test_cli_set_mode_rejects_a_colon_queue_name_actionably(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`taskq queues set-mode foo:eu ...` must fail with a message naming
    the offending character and the allowed set -- and write nothing.

    The real ``set_queue_mode`` runs here (only the connection is faked),
    so this pins the whole CLI path, not a stubbed error.
    """
    conn = _ClosableRecordingConn()

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return conn

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)

    result = runner.invoke(app, ["queues", "set-mode", "foo:eu", "round_robin"])

    assert result.exit_code == 1, f"output: {result.output}"
    assert conn.statements == [], "an invalid queue name must not reach the UPSERT"
    assert "invalid queue name" in plain_cli_output(result.stderr)
    assert "':'" in plain_cli_output(result.stderr), result.stderr
    assert "A-Za-z0-9_.-" in plain_cli_output(result.stderr), result.stderr
    assert isinstance(result.exception, SystemExit)
    assert "Traceback" not in plain_cli_output(result.output)


async def test_rejects_a_cap_above_the_practical_ceiling_without_writing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Caps above the practical 10,000-slot ceiling are refused at both the
    backend seam and the CLI parser before touching PostgreSQL, while the
    ceiling itself remains inside the domain (the boundary is inclusive)."""
    conn = _RecordingConn()
    with pytest.raises(ValueError, match="max_concurrent"):
        await set_queue_max_concurrent(conn, "q", MAX_QUEUE_MAX_CONCURRENT + 1)
    assert conn.statements == []

    conn = _RecordingConn()
    await set_queue_max_concurrent(conn, "q", MAX_QUEUE_MAX_CONCURRENT)
    assert len(conn.statements) == 2, conn.statements

    captured = _patch_db(monkeypatch)
    cli_result = runner.invoke(
        app,
        [
            "queues",
            "set-max-concurrent",
            "q",
            "--max-concurrent",
            str(MAX_QUEUE_MAX_CONCURRENT + 1),
        ],
    )
    assert cli_result.exit_code == 2, f"output: {cli_result.output}"
    assert "set" not in captured, (
        "a cap above the practical ceiling must be rejected before any DB write"
    )


# ── in-memory mirror ─────────────────────────────────────────────────────
#
# The twin must reject exactly what PostgreSQL rejects. A mirror that accepts
# a configuration production refuses lets a test drive a queue state the fleet
# can never reach, and the suite reads greener than the deployment.

_CLOCK_START = datetime(2025, 1, 1, tzinfo=UTC)


def _memory() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(_CLOCK_START))


def test_in_memory_partition_cap_domain_guard_matches_postgres() -> None:
    backend = _memory()
    backend.set_queue_mode("tenants", "round_robin")

    for bad in (0, -1, MAX_QUEUE_MAX_CONCURRENT + 1, True):
        with pytest.raises(ValueError, match="max_concurrent_per_key"):
            backend.set_queue_max_concurrent_per_key("tenants", bad)  # type: ignore[arg-type]  # Why: the guard exists precisely because a bool or an out-of-domain int slips past the annotation.

    # A rejected value stores nothing, so the queue can still be flipped and
    # is still uncapped afterwards.
    backend.set_queue_mode("tenants", "strict_fifo")


async def test_in_memory_partition_cap_requires_a_round_robin_queue() -> None:
    """An absent queue and a strict-FIFO queue both refuse a cap, and the
    refusal never flips the mode or creates a row on the caller's behalf."""
    backend = _memory()

    with pytest.raises(ValueError, match="round_robin"):
        backend.set_queue_max_concurrent_per_key("absent", 4)
    assert (await backend.queue_summary()).queues == (), "a rejected cap write stored a queues row"
    # Nothing was stored, so the absent queue is still flippable.
    backend.set_queue_mode("absent", "strict_fifo")

    backend.set_queue_mode("fifo", "strict_fifo")
    with pytest.raises(ValueError, match="round_robin"):
        backend.set_queue_max_concurrent_per_key("fifo", 4)


async def test_in_memory_strict_fifo_is_refused_while_a_partition_cap_stands() -> None:
    """The twin enforces the same pair rule PostgreSQL's CHECK does: a cap
    exists only on a round-robin queue, and the mode switch never wipes it."""
    backend = _memory()
    backend.set_queue_mode("tenants", "round_robin")
    backend.set_queue_max_concurrent_per_key("tenants", 3)

    with pytest.raises(ValueError, match="max_concurrent_per_key"):
        backend.set_queue_mode("tenants", "strict_fifo")

    # The refusal did not clear the cap: the same flip is still refused.
    with pytest.raises(ValueError, match="max_concurrent_per_key"):
        backend.set_queue_mode("tenants", "strict_fifo")

    # Clearing it is what unlocks the flip, exactly as on PostgreSQL.
    backend.set_queue_max_concurrent_per_key("tenants", None)
    backend.set_queue_mode("tenants", "strict_fifo")


async def test_in_memory_clearing_an_absent_partition_cap_creates_no_queue_row() -> None:
    """The mirror's queue universe is the `queues` rows it holds; a clear on
    a queue it never configured must not add one."""
    backend = _memory()
    before = await backend.queue_summary()
    assert before.queues == ()

    backend.set_queue_max_concurrent_per_key("never-seen", None)

    assert (await backend.queue_summary()).queues == (), (
        "clearing a cap on an unconfigured queue stored a queues row"
    )


async def test_in_memory_partition_cap_survives_an_actor_assignment_update() -> None:
    """Re-pointing an actor at a queue (the mirror of an actor queue move's
    assignment write) leaves that queue's partition cap in place."""
    backend = _memory()
    backend.register_actor_config(actor="tenant_a", queue="source")
    backend.set_queue_mode("target", "round_robin")
    backend.set_queue_max_concurrent_per_key("target", 5)

    backend.register_actor_config(actor="tenant_a", queue="target")

    with pytest.raises(ValueError, match="max_concurrent_per_key"):
        backend.set_queue_mode("target", "strict_fifo")


# ── retirement lifecycle and override retargeting: operator seam ────────


class _OpsTxn:
    async def start(self) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...

    async def __aenter__(self) -> "_OpsTxn":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


class _RetireConn:
    """Records the small retire/unretire transaction and answers its reads."""

    def __init__(self, *, assigned: int = 0, stored_row: dict[str, object] | None = None) -> None:
        self.assigned = assigned
        self.stored_row = stored_row
        self.fence_present: bool = True
        self.calls: list[tuple[str, str, tuple[object, ...]]] = []

    def transaction(self) -> _OpsTxn:
        return _OpsTxn()

    async def execute(self, query: str, *args: object) -> str:
        self.calls.append(("execute", query, args))
        return "OK"

    async def fetchval(self, query: str, *args: object) -> object:
        self.calls.append(("fetchval", query, args))
        if "transaction_isolation" in query:
            return "read committed"
        if "to_regclass" in query:
            # The assignment-fence gate: whether the marker table exists.
            return self.fence_present
        return self.assigned

    async def fetchrow(self, query: str, *args: object) -> dict[str, object] | None:
        self.calls.append(("fetchrow", query, args))
        return self.stored_row


def _queue_row_dict(name: str, *, retiring_at: datetime | None = None) -> dict[str, object]:
    return {
        "name": name,
        "mode": "strict_fifo",
        "max_concurrent": None,
        "paused_at": None,
        "max_concurrent_per_key": None,
        "retiring_at": retiring_at,
    }


async def test_retire_queue_rejects_invalid_name_without_writing() -> None:
    conn = _RetireConn(stored_row=_queue_row_dict("q"))
    with pytest.raises(ValueError, match="invalid queue name"):
        await retire_queue(conn, "foo:eu")
    assert conn.calls == []


async def test_retire_queue_refuses_before_the_fence_gate_reads_assignments() -> None:
    """On a schema without the assignment fence the gate refusal is the
    first and only database work: the assigned-count guidance must not
    answer on a schema where moving actors still cannot make retirement
    provable."""
    conn = _RetireConn(assigned=2, stored_row=_queue_row_dict("q"))
    conn.fence_present = False
    with pytest.raises(QueueRetirementSchemaError) as excinfo:
        await retire_queue(conn, "q")
    assert excinfo.value.queue == "q"
    assert [kind for kind, _q, _a in conn.calls] == ["fetchval"]
    assert "to_regclass" in conn.calls[0][1]


async def test_retire_queue_refuses_while_actors_are_assigned() -> None:
    """The refusal is typed and carries the count, and no retiring write lands."""
    conn = _RetireConn(assigned=2, stored_row=_queue_row_dict("q"))
    with pytest.raises(QueueRetirementBlockedError) as excinfo:
        await retire_queue(conn, "q")
    assert excinfo.value.queue == "q"
    assert excinfo.value.actor_assignments == 2
    assert [kind for kind, _q, _a in conn.calls] == [
        "fetchval",
        "fetchval",
        "fetchval",
    ]
    assert "to_regclass" in conn.calls[0][1], "the assignment-fence gate runs first"
    assert "actor_config" in conn.calls[1][1]
    assert "transaction_isolation" in conn.calls[2][1]


async def test_retire_queue_marks_retiring_after_the_guard_passes() -> None:
    retiring_at = datetime(2026, 1, 1, tzinfo=UTC)
    conn = _RetireConn(assigned=0, stored_row=_queue_row_dict("q", retiring_at=retiring_at))
    row = await retire_queue(conn, "q")
    assert row.retiring_at == retiring_at
    upserts = [q for kind, q, _a in conn.calls if kind == "fetchrow"]
    assert len(upserts) == 1 and "retiring_at" in upserts[0]


async def test_unretire_queue_clears_retiring_at() -> None:
    conn = _RetireConn(stored_row=_queue_row_dict("q", retiring_at=None))
    row = await unretire_queue(conn, "q")
    assert row.retiring_at is None
    assert [kind for kind, _q, _a in conn.calls] == ["fetchrow"]


class _StatusConn:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.rows = rows
        self.statements: list[str] = []

    def transaction(self) -> _OpsTxn:
        return _OpsTxn()

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False

    async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
        self.statements.append(query)
        if "current_setting('statement_timeout')" in query:
            return [
                {
                    "prev_statement_timeout": "0",
                    "prev_transaction_timeout": "0",
                    "prev_transaction_timeout_ms": 0,
                    "applied_statement_timeout_ms": 1750,
                }
            ]
        return self.rows

    async def execute(self, query: str, *args: object) -> str:
        self.statements.append(query)
        return "OK"


def _status_row(queue: str = "q", **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "queue": queue,
        "retiring_at": None,
        "actor_assignments": 0,
        "override_pending_scheduled": 0,
        "override_running": 0,
        "override_terminal_retryable": 0,
        "producer_pending_scheduled": 0,
        "assignment_pending_scheduled": 0,
        "assignment_running": 0,
        "active_routed_rows": 0,
    }
    row.update(overrides)
    return row


async def test_status_validation_rejects_bad_inputs_before_sql() -> None:
    conn = _StatusConn([])
    for bad in (0, -1, True):
        with pytest.raises(ValueError, match="cap"):
            await queue_retirement_statuses(conn, ["q"], cap=bad)  # type: ignore[arg-type]  # Why: the guard exists for a bool or non-positive cap slipping past the annotation.
    with pytest.raises(ValueError, match="statement_timeout_ms"):
        await queue_retirement_statuses(conn, ["q"], statement_timeout_ms=0)
    with pytest.raises(ValueError, match="invalid queue name"):
        await queue_retirement_statuses(conn, ["bad:name"])
    with pytest.raises(ValueError, match="sequence of queue names"):
        await queue_retirement_statuses(conn, "q")
    assert conn.statements == []
    assert await queue_retirement_statuses(conn, []) == {}
    assert conn.statements == []


async def test_status_caps_counts_and_keeps_zero_proof_exact() -> None:
    dt = datetime(2026, 1, 1, tzinfo=UTC)
    capped_conn = _StatusConn(
        [
            _status_row(
                "q",
                retiring_at=dt,
                actor_assignments=3,
                override_pending_scheduled=3,
                override_terminal_retryable=3,
                active_routed_rows=3,
            )
        ]
    )
    status = await queue_retirement_status(capped_conn, "q", cap=2)
    assert status.capped is True
    assert status.retiring_at == dt
    assert status.actor_assignments == 2
    assert status.override_pending_scheduled == 2
    assert status.override_terminal_retryable == 2
    assert status.active_routed_rows == 2
    assert status.blocking == 6
    assert status.safe_to_stop_consumers is False

    clear_conn = _StatusConn([_status_row("q", retiring_at=dt)])
    clear = await queue_retirement_statuses(clear_conn, ["q"], cap=QUEUE_RETIREMENT_BLOCKER_CAP)
    assert clear["q"].capped is False
    assert clear["q"].blocking == 0
    assert clear["q"].safe_to_stop_consumers is True


async def test_safe_to_stop_consumers_is_false_for_open_queue_with_zero_blockers() -> None:
    """An open queue still accepts new placements and must never report
    safe_to_stop_consumers as True even with zero blockers."""
    open_conn = _StatusConn([_status_row("open_q", retiring_at=None)])
    status = await queue_retirement_status(open_conn, "open_q")
    assert status.retiring_at is None
    assert status.blocking == 0
    assert status.safe_to_stop_consumers is False


async def test_grouped_status_read_uses_a_constant_query_count() -> None:
    one = _StatusConn([_status_row("a")])
    many = _StatusConn([_status_row("a"), _status_row("b"), _status_row("c"), _status_row("d")])
    await queue_retirement_statuses(one, ["a"])
    await queue_retirement_statuses(many, ["a", "b", "c", "d"])
    assert len(one.statements) == len(many.statements)
    assert sum("actor_assignments" in sql for sql in many.statements) == 1
    assert sum("actor_assignments" in sql for sql in one.statements) == 1
    core = next(sql for sql in many.statements if "actor_assignments" in sql)
    assert "queue_override" in core and "actor_config" in core
    assert "jobs_archive" not in core


class _RetargetConn:
    def __init__(
        self,
        *,
        retiring_at: datetime | None = None,
        batches: list[dict[str, object]] | None = None,
        remaining: int = 0,
        batch_error: BaseException | None = None,
        batch_error_after: int = 0,
    ) -> None:
        self.retiring_at = retiring_at
        self.batches: list[dict[str, object]] = list(
            batches or [{"matched_count": 0, "updated_count": 0}]
        )
        self.remaining = remaining
        self.batch_error = batch_error
        self.batch_error_after = batch_error_after
        self.batch_attempts = 0
        self.statements: list[tuple[str, tuple[object, ...]]] = []
        self.wakes: list[tuple[str, tuple[object, ...]]] = []

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False

    def transaction(self) -> _OpsTxn:
        return _OpsTxn()

    async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
        self.statements.append((query, args))
        if "current_setting('statement_timeout')" in query:
            return [
                {
                    "prev_statement_timeout": "0",
                    "prev_transaction_timeout": "0",
                    "prev_transaction_timeout_ms": 0,
                    "applied_statement_timeout_ms": 1750,
                    "prev_plan_cache_mode": "auto",
                }
            ]
        if "ORDER BY id" in query and "actor, queue" in query and "LIMIT $2" in query:
            # The staged --clear batch's keyset window: one row per matched
            # count of the next queued batch, keyed by the synthetic ids the
            # cursor progression below reuses.
            if not self.batches:
                return []
            self.batch_attempts += 1
            batch = self.batches[0]
            matched = int(batch.get("matched_count", 0))
            window: list[dict[str, object]] = [
                {
                    "id": UUID(int=self.batch_attempts * 100 + n),
                    "actor": f"actor_{n}",
                    "queue": "old",
                }
                for n in range(matched)
            ]
            return window
        if "actor = ANY($1::text[])" in query and "actor_config" in query:
            # The staged --clear batch's bulk actor-queue resolution: no
            # actor_config rows in this double, so every window actor
            # resolves to its label fallback (the READ COMMITTED arm).
            return []
        return []

    async def fetchval(self, query: str, *args: object) -> object:
        self.statements.append((query, args))
        if "retiring_at" in query and "queues" in query:
            return self.retiring_at
        if "transaction_isolation" in query:
            return "read committed"
        if "queue_override" in query:
            return self.remaining
        return None

    async def fetchrow(self, query: str, *args: object) -> dict[str, object] | None:
        self.statements.append((query, args))
        self.batch_attempts += 1
        if self.batch_error is not None and self.batch_attempts > self.batch_error_after:
            raise self.batch_error
        if not self.batches:
            return {"matched_count": 0, "updated_count": 0, "last_id": None}
        result = self.batches.pop(0)
        if result["matched_count"]:
            result.setdefault("last_id", UUID(int=self.batch_attempts))
        return result

    async def execute(self, query: str, *args: object) -> str:
        self.statements.append((query, args))
        if "SET queue_override = NULL" in query:
            # The staged --clear batch write: the affected-row count comes
            # from the queued batch (an EPQ drop leaves rows unmatched).
            if self.batch_error is not None and self.batch_attempts >= self.batch_error_after:
                raise self.batch_error
            batch = self.batches.pop(0) if self.batches else {"updated_count": 0}
            return f"UPDATE {int(batch.get('updated_count', 0))}"
        if "pg_notify" in query:
            self.wakes.append((query, args))
        return "OK"


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"to_queue": None, "clear": False}, "pass to_queue or clear=True"),
        ({"to_queue": "new", "clear": True}, "not both"),
        ({"to_queue": "old", "clear": False}, "both 'old'"),
        ({"to_queue": "bad:name", "clear": False}, "invalid queue name"),
        ({"to_queue": "new", "clear": False, "batch_size": 0}, "batch_size"),
        ({"to_queue": "new", "clear": False, "statement_timeout_ms": 0}, "statement_timeout_ms"),
        ({"to_queue": None, "clear": 1}, "clear must be a boolean"),
    ],
)
async def test_retarget_validates_before_any_database_work(
    kwargs: dict[str, object], match: str
) -> None:
    conn = _RetargetConn()
    with pytest.raises(ValueError, match=match):
        await retarget_queue_overrides(conn, "old", **kwargs)  # type: ignore[arg-type]  # Why: parametrized invalid input matrix over the validation surface.
    assert conn.statements == []


async def test_retarget_invalid_source_name_writes_nothing() -> None:
    conn = _RetargetConn()
    with pytest.raises(ValueError, match="invalid queue name"):
        await retarget_queue_overrides(conn, "bad:name", clear=True)
    assert conn.statements == []


async def test_retarget_refuses_a_retiring_target_before_updating() -> None:
    conn = _RetargetConn(retiring_at=datetime(2026, 1, 1, tzinfo=UTC))
    with pytest.raises(QueueRetiringError) as excinfo:
        await retarget_queue_overrides(conn, "old", to_queue="new")
    assert excinfo.value.queue == "new"
    assert len(conn.statements) == 2, "only the target read and isolation check may run"
    assert "transaction_isolation" in conn.statements[1][0]


async def test_retarget_batches_reports_counts_and_wakes_the_target() -> None:
    first_cursor = UUID(int=1)
    conn = _RetargetConn(
        batches=[
            {"matched_count": 2, "updated_count": 2, "last_id": first_cursor},
            {"matched_count": 1, "updated_count": 1, "last_id": UUID(int=2)},
        ]
    )
    result = await retarget_queue_overrides(conn, "old", to_queue="new", batch_size=2)
    assert result == OverrideRetargetResult(
        from_queue="old",
        to_queue="new",
        cleared=False,
        taken=3,
        retargeted=3,
        remaining=0,
        batches=2,
    )
    batch_calls = [(q, a) for q, a in conn.statements if "WITH matching AS MATERIALIZED" in q]
    batch_sql = [q for q, _a in batch_calls]
    assert len(batch_sql) == 2
    assert batch_calls[0][1][3] is None
    assert batch_calls[1][1][3] == first_cursor
    assert "SET queue_override = $2" in batch_sql[0]
    assert "SET queue = " not in batch_sql[0], "retargeting must preserve the placement label"
    guc_captures = [
        query for query, _args in conn.statements if "current_setting('statement_timeout')" in query
    ]
    assert len(guc_captures) == 2, "each retarget batch must capture and bound its batch GUCs"
    assert all(
        "set_config('plan_cache_mode', 'force_custom_plan', true)" in query
        for query in guc_captures
    ), f"retarget batches must pin force_custom_plan; captured={guc_captures!r}"
    assert len(conn.wakes) == 1
    wake_sql, wake_args = conn.wakes[0]
    assert "pg_notify" in wake_sql
    assert wake_args[1] == ["new"]


class _FenceViolationError(Exception):
    constraint_name = QueueRetiringError.constraint_name
    message = "queue 'new' is retiring and refuses new job placements"


async def test_retarget_translates_a_midrun_fence_violation_and_logs_abort() -> None:
    conn = _RetargetConn(batch_error=_FenceViolationError())
    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(QueueRetiringError) as excinfo,
    ):
        await retarget_queue_overrides(conn, "old", to_queue="new")
    assert excinfo.value.queue == "new"
    assert isinstance(excinfo.value.__cause__, _FenceViolationError)
    aborts = [e for e in logs if e["event"] == "queue-overrides-retarget-aborted"]
    assert aborts and aborts[0]["error_class"] == "QueueRetiringError"


async def test_retarget_clear_midrun_refusal_reports_committed_progress() -> None:
    conn = _RetargetConn(
        batches=[
            {"matched_count": 1, "updated_count": 1},
            {"matched_count": 1, "updated_count": 1},
        ],
        batch_error=_FenceViolationError(),
        batch_error_after=2,
    )

    with pytest.raises(QueueRetiringError) as excinfo:
        await retarget_queue_overrides(conn, "old", clear=True, batch_size=1)

    error = excinfo.value
    assert error.queue is None
    assert (error.committed_rows, error.committed_batches) == (1, 1)
    assert "1 row(s) across 1 committed batch(es)" in str(error)
    assert "safe to re-run" in str(error)


async def test_retarget_cancellation_logs_committed_progress_and_reraises() -> None:
    conn = _RetargetConn(
        batches=[{"matched_count": 1, "updated_count": 1}],
        batch_error=asyncio.CancelledError(),
        batch_error_after=1,
    )

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(asyncio.CancelledError),
    ):
        await retarget_queue_overrides(conn, "old", to_queue="new", batch_size=1)

    aborts = [e for e in logs if e["event"] == "queue-overrides-retarget-aborted"]
    assert len(aborts) == 1
    assert aborts[0]["retargeted"] == 1
    assert aborts[0]["error_class"] == "CancelledError"


async def test_retarget_clear_sets_null_and_broadcasts_wake() -> None:
    conn = _RetargetConn(batches=[{"matched_count": 2, "updated_count": 2}])
    result = await retarget_queue_overrides(conn, "old", clear=True, batch_size=10)
    assert result.cleared is True and result.to_queue is None
    assert (result.taken, result.retargeted, result.batches) == (2, 2, 1)
    # The staged clear: keyset window, actor-scoped shared locks (sorted,
    # COLLATE "C" order over the window's distinct actors), the bulk
    # actor-queue resolution, the hash-ordered queue-lifecycle shared
    # locks, and only then the NULL-clearing UPDATE over the window ids.
    window_calls = [a for q, a in conn.statements if "ORDER BY id" in q and "LIMIT $2" in q]
    assert window_calls and window_calls[0] == ("old", 10, None)
    actor_lock_calls = [a for q, a in conn.statements if "actor_assignment" in q]
    assert actor_lock_calls and actor_lock_calls[0][1] == ["actor_0", "actor_1"]
    queue_lock_calls = [
        a for q, a in conn.statements if "queue_retirement" in q and "ORDER BY" in q
    ]
    assert queue_lock_calls and queue_lock_calls[0][2] == ["old"]
    update_calls = [(q, a) for q, a in conn.statements if "SET queue_override = NULL" in q]
    assert len(update_calls) == 1
    update_sql, update_args = update_calls[0]
    assert "queue_override = $2" in update_sql, "the epq-safe re-check keeps the source pin"
    assert update_args[1] == "old"
    assert len(update_args[0]) == 2, "the update addresses exactly the window's ids"
    guc_captures = [
        query for query, _args in conn.statements if "current_setting('statement_timeout')" in query
    ]
    assert len(guc_captures) == 1, "the clear batch must capture and bound its batch GUCs"
    assert all(
        "set_config('plan_cache_mode', 'force_custom_plan', true)" in query
        for query in guc_captures
    ), f"clear batches must pin force_custom_plan; captured={guc_captures!r}"
    assert len(conn.wakes) == 1
    wake_sql, wake_args = conn.wakes[0]
    assert "pg_notify" in wake_sql and "pg_notify($1, '')" in wake_sql
    assert len(wake_args) == 1
    assert "unnest($2::text[])" not in wake_sql, "clear uses the broadcast wake, not a queue wake"


# ── in-memory parity for retirement status and override retargeting ─────


def _mem_args(
    *,
    actor: str,
    queue: str,
    queue_override: str | None = None,
    scheduled_at: datetime | None = None,
) -> Any:
    return make_enqueue_args(
        actor=actor,
        queue=queue,
        queue_override=queue_override,
        scheduled_at=scheduled_at or _CLOCK_START,
    )


async def _mem_terminal_row(backend: InMemoryBackend, args: Any) -> None:
    await backend.enqueue(args)
    dispatched = await backend.dispatch_batch(
        backend.worker_id, [args.queue], limit=10, lock_lease=timedelta(seconds=60)
    )
    row = next(r for r in dispatched if r.id == args.id)
    succeeded = await backend.mark_succeeded(
        row.id, backend.worker_id, None, attempt=row.attempt, claim_epoch=row.claim_epoch
    )
    assert succeeded


async def test_in_memory_status_reports_every_blocker_class_and_cap() -> None:
    backend = _memory()
    backend.register_actor_config(actor="home_actor", queue="home")
    backend.register_actor_config(actor="retiring_actor", queue="Q")
    future = _CLOCK_START + timedelta(hours=1)

    running_override = _mem_args(actor="home_actor", queue="Q", queue_override="Q")
    await backend.enqueue(running_override)
    dispatched = await backend.dispatch_batch(
        backend.worker_id, ["Q"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert [r.id for r in dispatched] == [running_override.id]

    terminal_override = _mem_args(actor="home_actor", queue="Q", queue_override="Q")
    await _mem_terminal_row(backend, terminal_override)

    assignment_running = _mem_args(actor="retiring_actor", queue="Q")
    await backend.enqueue(assignment_running)
    assert await backend.write_cancel_request(assignment_running.id, None)
    assert await backend.retry_job(assignment_running.id)
    dispatched = await backend.dispatch_batch(
        backend.worker_id, ["Q"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert [r.id for r in dispatched] == [assignment_running.id]

    await backend.enqueue(_mem_args(actor="home_actor", queue="Q", queue_override="Q"))
    await backend.enqueue(
        _mem_args(actor="home_actor", queue="Q", queue_override="Q", scheduled_at=future)
    )
    await backend.enqueue(_mem_args(actor="home_actor", queue="Q"))
    assignment_pending = _mem_args(actor="retiring_actor", queue="Q")
    await backend.enqueue(assignment_pending)
    assert await backend.write_cancel_request(assignment_pending.id, None)
    assert await backend.retry_job(assignment_pending.id)

    await backend.set_queue_retiring("Q", True)
    status = await backend.queue_retirement_status("Q")
    assert isinstance(status, QueueRetirementStatus)
    assert status.retiring_at == _CLOCK_START
    assert status.actor_assignments == 1
    assert status.override_pending_scheduled == 2
    assert status.override_running == 1
    assert status.override_terminal_retryable == 1
    assert status.producer_pending_scheduled == 1
    assert status.assignment_pending_scheduled == 1
    assert status.assignment_running == 1
    assert status.active_routed_rows == 6
    assert status.blocking == 7
    assert status.safe_to_stop_consumers is False

    capped = await backend.queue_retirement_status("Q", cap=1)
    assert capped.capped is True
    assert capped.override_pending_scheduled == 1
    assert capped.blocking == 6
    statuses = await backend.queue_retirement_statuses(["Q", "missing"])
    assert set(statuses) == {"Q", "missing"}
    assert (await backend.queue_retirement_statuses())["Q"].queue == "Q"


async def test_in_memory_status_excludes_archived_override_rows() -> None:
    backend = _memory()
    backend.register_actor_config(actor="home_actor", queue="home")
    args = _mem_args(actor="home_actor", queue="Q", queue_override="Q")
    await _mem_terminal_row(backend, args)
    backend.advance_clock_to(_CLOCK_START + timedelta(days=1))
    result = backend.archive_terminal_jobs(
        retention=timedelta(0), archive_retention=timedelta(days=30)
    )
    assert result.archived == 1
    await backend.set_queue_retiring("Q", True)
    status = await backend.queue_retirement_status("Q")
    assert status.override_terminal_retryable == 0
    assert status.blocking == 0
    assert status.safe_to_stop_consumers is True


async def test_in_memory_retarget_updates_only_override_wakes_and_clears() -> None:
    backend = _memory()
    backend.register_actor_config(actor="home_actor", queue="home")
    args = [_mem_args(actor="home_actor", queue="origin", queue_override="old") for _ in range(3)]
    for item in args:
        await backend.enqueue(item)

    async with backend.subscribe_wake({"new"}) as event:
        result = await backend.retarget_queue_overrides("old", to_queue="new", batch_size=2)
        assert event.is_set()

    assert result == OverrideRetargetResult(
        from_queue="old",
        to_queue="new",
        cleared=False,
        taken=3,
        retargeted=3,
        remaining=0,
        batches=2,
    )
    for item in args:
        row = await backend.get(item.id)
        assert row is not None
        assert row.queue == "origin", "retargeting must preserve the placement label"
        assert row.queue_override == "new"

    async with backend.subscribe_wake() as event:
        cleared = await backend.retarget_queue_overrides("new", clear=True)
        assert event.is_set()
    assert cleared.cleared is True and cleared.to_queue is None
    for item in args:
        row = await backend.get(item.id)
        assert row is not None
        assert row.queue == "origin"
        assert row.queue_override is None

    await backend.set_queue_retiring("retiring_target", True)
    await backend.enqueue(_mem_args(actor="home_actor", queue="origin", queue_override="old"))
    with pytest.raises(QueueRetiringError):
        await backend.retarget_queue_overrides("old", to_queue="retiring_target")


@pytest.mark.parametrize("routing", ["producer-label", "actor-assignment"])
async def test_in_memory_retarget_clear_fences_the_ordinary_routing_target(
    routing: str,
) -> None:
    backend = _memory()
    backend.register_actor_config(actor="home_actor", queue="home")
    args = _mem_args(actor="home_actor", queue="origin", queue_override="old")
    await backend.enqueue(args)
    if routing == "actor-assignment":
        assert await backend.write_cancel_request(args.id, None)
        assert await backend.retry_job(args.id)
        target = "home"
    else:
        target = "origin"
    await backend.set_queue_retiring(target, True)

    with pytest.raises(QueueRetiringError) as excinfo:
        await backend.retarget_queue_overrides("old", clear=True)

    assert excinfo.value.queue == target
    row = await backend.get(args.id)
    assert row is not None
    assert row.queue_override == "old"


async def test_in_memory_retarget_abort_reports_committed_batches() -> None:
    backend = _memory()
    backend.register_actor_config(actor="home_actor", queue="home")
    first = _mem_args(actor="home_actor", queue="open", queue_override="old")
    second = _mem_args(actor="home_actor", queue="retiring", queue_override="old")
    await backend.enqueue(first)
    await backend.enqueue(second)
    await backend.set_queue_retiring("retiring", True)

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(QueueRetiringError) as excinfo,
    ):
        await backend.retarget_queue_overrides("old", clear=True, batch_size=1)

    error = excinfo.value
    assert (error.committed_rows, error.committed_batches) == (1, 1)
    assert error.has_committed_progress is True

    aborts = [event for event in logs if event["event"] == "queue-overrides-retarget-aborted"]
    assert len(aborts) == 1
    assert aborts[0]["taken"] == 1
    assert aborts[0]["retargeted"] == 1
    assert aborts[0]["batches"] == 1
    assert aborts[0]["error_class"] == "QueueRetiringError"
    first_row = await backend.get(first.id)
    assert first_row is not None
    assert first_row.queue_override is None, "the first committed batch remains durable"
    second_row = await backend.get(second.id)
    assert second_row is not None
    assert second_row.queue_override == "old", "the refused batch did not mutate its row"
