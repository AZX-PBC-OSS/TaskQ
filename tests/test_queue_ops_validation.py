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

from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any

import pytest
from typer.testing import CliRunner

from taskq.cli import app
from taskq.constants import MAX_QUEUE_MAX_CONCURRENT
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.testing.assertions import plain_cli_output
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker.queue_ops import (
    set_queue_max_concurrent,
    set_queue_max_concurrent_per_key,
    set_queue_mode,
    set_queue_retiring,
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
