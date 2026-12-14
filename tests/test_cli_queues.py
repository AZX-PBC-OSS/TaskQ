"""Tests for the ``taskq queues`` operator CLI surface.

The queue-ops SQL layer has its own unit (test_queue_ops_validation.py) and
integration (test_queue_ops_integration.py) tiers; nothing exercises the CLI
commands that wrap it. These tests pin the operator-visible contract of
``queues list`` / ``get`` / ``set-mode`` / ``set-max-concurrent`` / ``pause`` /
``resume``:

* an unconfigured deployment is reported as running on defaults, never as an
  error or an empty table with no explanation;
* a stored row renders its mode, its cap (or ``unlimited`` for NULL), and its
  pause state;
* ``set-max-concurrent`` refuses to guess between ``--max-concurrent`` and
  ``--clear`` before any connection is opened;
* a queue-ops ``ValueError`` (bad mode, bad name) surfaces as exit code 1
  with the guard's message, not a traceback.

The asyncpg connection is monkeypatched at the ``taskq.cli`` import boundary
(the established seam, tests/test_cli_job.py): the real queue-ops functions
run against the fake connection, so the commands' rendering and error paths
are pinned end-to-end while Postgres behavior stays out of scope.
"""

from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any

import pytest
from typer.testing import CliRunner

from taskq.cli import app
from taskq.testing.assertions import plain_cli_output

runner = CliRunner()


class _FakeConn:
    """asyncpg.Connection stand-in answering the queues-table statements."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        stored_row: dict[str, Any] | None = None,
    ) -> None:
        self.executed: list[str] = []
        self._rows = rows or []
        self._stored_row = stored_row

    def transaction(self) -> Any:
        """The cap setter opens one to keep the row and its slot bucket
        together; the stand-in's scope has nothing to commit."""
        return nullcontext()

    async def fetch(self, query: str, *args: object) -> list[dict[str, Any]]:
        self.executed.append(query)
        if "generate_series" in query:
            # The queue-cap slot reconcile's report row.
            return [{"inserted": [], "deleted": [], "skipped_held": []}]
        return list(self._rows)

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        self.executed.append(query)
        return self._stored_row

    async def close(self) -> None: ...


def _patch_conn(monkeypatch: pytest.MonkeyPatch, conn: _FakeConn) -> None:
    async def fake_connect(dsn: str, *args: object, **kwargs: object) -> Any:
        return conn

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)


def _stored(
    name: str = "tenants",
    mode: str = "round_robin",
    cap: int | None = None,
    paused_at: datetime | None = None,
    cap_per_key: int | None = None,
) -> dict[str, Any]:
    return {
        "name": name,
        "mode": mode,
        "max_concurrent": cap,
        "paused_at": paused_at,
        "max_concurrent_per_key": cap_per_key,
    }


# ── queues list ──────────────────────────────────────────────────────────


def test_list_on_a_fresh_deployment_reports_defaults_not_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No stored rows is the normal state of a fresh deployment: queues are
    implicit and created by enqueueing. The command must say so (and that
    the defaults are strict_fifo / uncapped / not paused), not print
    nothing."""
    _patch_conn(monkeypatch, _FakeConn(rows=[]))

    result = runner.invoke(app, ["queues", "list"])

    assert result.exit_code == 0
    assert "no configured queues" in plain_cli_output(result.output)
    assert "strict_fifo" in plain_cli_output(result.output)
    assert "unlimited" in plain_cli_output(result.output)
    assert "not paused" in plain_cli_output(result.output)


def test_list_renders_each_stored_row_with_its_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_conn(
        monkeypatch,
        _FakeConn(rows=[_stored("alpha", "round_robin", 4), _stored("beta", "strict_fifo")]),
    )

    result = runner.invoke(app, ["queues", "list"])

    assert result.exit_code == 0
    assert "alpha" in plain_cli_output(result.output)
    assert "round_robin" in plain_cli_output(result.output)
    assert "max_concurrent=4" in plain_cli_output(result.output)
    assert "beta" in plain_cli_output(result.output)
    assert "max_concurrent=unlimited" in plain_cli_output(result.output), (
        "a NULL cap is the uncapped state; the row must render 'unlimited', "
        "not 'None' (which reads like a misconfigured cap of zero)"
    )


# ── queues get ───────────────────────────────────────────────────────────


def test_get_absent_row_says_the_queue_runs_on_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An absent row is not a missing queue: it runs on the defaults, and
    fairness has no effect there. The command must say exactly that."""
    _patch_conn(monkeypatch, _FakeConn())

    result = runner.invoke(app, ["queues", "get", "never-configured"])

    assert result.exit_code == 0
    assert "no stored row" in plain_cli_output(result.output)
    assert "strict_fifo" in plain_cli_output(result.output)
    assert "not paused" in plain_cli_output(result.output)
    assert "fairness_key has NO effect" in plain_cli_output(result.output)


def test_get_renders_the_stored_row(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_conn(monkeypatch, _FakeConn(stored_row=_stored("tenants", "round_robin", 9)))

    result = runner.invoke(app, ["queues", "get", "tenants"])

    assert result.exit_code == 0
    assert "tenants" in plain_cli_output(result.output)
    assert "mode=round_robin" in plain_cli_output(result.output)
    assert "max_concurrent=9" in plain_cli_output(result.output)


# ── queues set-mode ──────────────────────────────────────────────────────


def test_set_mode_upserts_and_renders_the_stored_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConn(stored_row=_stored("tenants", "round_robin"))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "set-mode", "tenants", "round_robin"])

    assert result.exit_code == 0
    assert "mode=round_robin" in plain_cli_output(result.output)
    assert any("INSERT INTO" in q for q in conn.executed), (
        "set-mode is an UPSERT (a plain UPDATE is a silent no-op on a fresh "
        "deployment): the statement must stay an INSERT ... ON CONFLICT"
    )


def test_set_mode_invalid_mode_exits_nonzero_with_the_guard_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConn()
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "set-mode", "tenants", "lifo"])

    assert result.exit_code == 1
    assert "invalid queue mode" in plain_cli_output(result.output)
    assert conn.executed == [], "the guard must fire before any statement is written"


# ── queues set-max-concurrent ────────────────────────────────────────────


def test_set_max_concurrent_refuses_to_guess_between_the_two_flags() -> None:
    """``--max-concurrent`` and ``--clear`` are mutually exclusive shapes of
    the same write; the command must refuse before opening a connection."""
    result = runner.invoke(
        app, ["queues", "set-max-concurrent", "q", "--max-concurrent", "4", "--clear"]
    )

    assert result.exit_code == 1
    assert "not both" in plain_cli_output(result.output)


def test_set_max_concurrent_requires_one_of_the_two_flags() -> None:
    result = runner.invoke(app, ["queues", "set-max-concurrent", "q"])

    assert result.exit_code == 1
    assert "--max-concurrent N or --clear" in plain_cli_output(result.output)


def test_set_max_concurrent_writes_and_renders_the_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConn(stored_row=_stored("q", "strict_fifo", 4))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "set-max-concurrent", "q", "--max-concurrent", "4"])

    assert result.exit_code == 0
    assert "max_concurrent=4" in plain_cli_output(result.output)


@pytest.mark.parametrize(
    "argv",
    [
        ["queues", "set-max-concurrent", "q", "--max-concurrent", "4"],
        ["queues", "set-max-concurrent", "q", "--clear"],
    ],
)
def test_set_and_clear_reach_the_transactional_setter_that_reconciles_the_bucket(
    argv: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A queue's cap IS its slot bucket, so the CLI must go through the setter
    that writes the ``queues`` row and reconciles ``reservation_slots``
    together: a bare ``queues`` UPDATE would leave the bucket enforcing the old
    cap (or nothing at all for a fresh ``None -> N``)."""
    conn = _FakeConn(stored_row=_stored("q", "strict_fifo", 4))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, argv)

    assert result.exit_code == 0, result.output
    assert any("INSERT INTO" in q for q in conn.executed), "the queues row is an UPSERT"
    assert any("generate_series" in q for q in conn.executed), (
        "the CLI must reach the slot reconcile, not just write the queues row"
    )


def test_clear_max_concurrent_renders_the_uncapped_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``--clear`` writes NULL (the uncapped state); the rendered row must
    say 'unlimited', not bind 0 (which no worker would treat as a cap)."""
    conn = _FakeConn(stored_row=_stored("q", "strict_fifo", None))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "set-max-concurrent", "q", "--clear"])

    assert result.exit_code == 0
    assert "max_concurrent=unlimited" in plain_cli_output(result.output)


def test_set_max_concurrent_invalid_name_exits_nonzero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A queue name the rest of TaskQ would reject must be refused before
    the UPSERT stores an unusable row."""
    conn = _FakeConn()
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(
        app, ["queues", "set-max-concurrent", "bad:name", "--max-concurrent", "4"]
    )

    assert result.exit_code == 1
    assert conn.executed == [], "the name guard must fire before any statement is written"


# ── queues pause / resume ────────────────────────────────────────────────


def test_pause_renders_the_paused_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """``queues pause`` writes the row and renders the new state, so the
    operator sees the pause instant the row now carries (the age whose
    staleness the gauge alerts on)."""
    paused_at = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    conn = _FakeConn(stored_row=_stored("tenants", "strict_fifo", None, paused_at))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "pause", "tenants"])

    assert result.exit_code == 0
    output = plain_cli_output(result.output)
    assert f"paused_since={paused_at.isoformat()}" in output
    assert any("INSERT INTO" in q for q in conn.executed), (
        "pause must be an UPSERT: a plain UPDATE is a silent no-op on a queue "
        "that has no row yet, which is every queue by default"
    )
    assert any("paused_at" in q for q in conn.executed)


def test_resume_renders_the_running_state(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _FakeConn(stored_row=_stored("tenants", "strict_fifo", None, None))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "resume", "tenants"])

    assert result.exit_code == 0
    assert "state=running" in plain_cli_output(result.output)


def test_pause_invalid_name_exits_nonzero(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _FakeConn()
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "pause", "bad:name"])

    assert result.exit_code == 1
    assert conn.executed == [], "the name guard must fire before any statement is written"


def test_get_renders_a_paused_row_with_the_pause_instant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paused_at = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    _patch_conn(
        monkeypatch, _FakeConn(stored_row=_stored("tenants", "strict_fifo", None, paused_at))
    )

    result = runner.invoke(app, ["queues", "get", "tenants"])

    assert result.exit_code == 0
    assert f"paused_since={paused_at.isoformat()}" in plain_cli_output(result.output)


@pytest.mark.parametrize(
    "argv",
    [
        ["queues", "list"],
        ["queues", "get", "tenants"],
        ["queues", "set-mode", "tenants", "strict_fifo"],
        ["queues", "set-max-concurrent", "tenants", "--max-concurrent", "4"],
        ["queues", "pause", "tenants"],
        ["queues", "resume", "tenants"],
        ["queues", "depth"],
    ],
    ids=[
        "queues_list",
        "queues_get",
        "queues_set_mode",
        "queues_set_max_concurrent",
        "queues_pause",
        "queues_resume",
        "queues_depth",
    ],
)
def test_queues_verbs_dial_pooled_dsn_in_pooled_only_pod(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
) -> None:
    """Every ``queues`` verb falls back to TASKQ_PG_DSN_POOLED with pooler-safe
    statement cache kwargs when direct/base DSNs are unset."""
    calls: list[dict[str, Any]] = []
    conn = _FakeConn(rows=[], stored_row=_stored("tenants", "strict_fifo", 4, None))

    async def _fake_connect(dsn: str, **kwargs: Any) -> _FakeConn:
        calls.append({"dsn": dsn, **kwargs})
        return conn

    monkeypatch.setattr("taskq.cli.asyncpg.connect", _fake_connect)
    pooled_dsn = "postgresql://u:p@pooler:6432/taskq"
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", pooled_dsn)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_PG_POOLER_PREPARED_STATEMENTS", "false")

    result = runner.invoke(app, argv)

    assert result.exit_code == 0, f"{argv}: stderr={result.stderr!r}"
    assert len(calls) == 1
    assert calls[0]["dsn"] == pooled_dsn
    assert calls[0]["statement_cache_size"] == 0
    assert calls[0]["max_cached_statement_lifetime"] == 0
