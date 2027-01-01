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

The same surface also covers per-partition cap writes and bounded partition
inspection. The asyncpg connection is monkeypatched at the ``taskq.cli``
import boundary (the established seam, tests/test_cli_job.py): the real
queue-ops and insights functions run against the fake connection, so the
commands' rendering and error paths are pinned end-to-end while Postgres
behavior stays out of scope.
"""

import asyncio
import json
import os
import shlex
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
from typer.testing import CliRunner

from taskq._ids import new_job_id
from taskq.backend._protocol import EnqueueArgs
from taskq.cli import app
from taskq.exceptions import (
    QueueRetirementBlockedError,
    QueueRetirementSchemaError,
    QueueRetiringError,
)
from taskq.queue_retirement import QUEUE_RETIREMENT_BLOCKER_CAP, OverrideRetargetResult
from taskq.testing.assertions import plain_cli_output
from taskq.testing.fixtures import ModulePgSchema
from tests.test_rt_cron_harness import cron_settings, make_backend

runner = CliRunner()


def _status_row(
    queue: str = "tenants",
    *,
    retiring_at: datetime | None = None,
    **counts: int,
) -> dict[str, Any]:
    return {
        "queue": queue,
        "retiring_at": retiring_at,
        "actor_assignments": counts.get("actor_assignments", 0),
        "override_pending_scheduled": counts.get("override_pending_scheduled", 0),
        "override_running": counts.get("override_running", 0),
        "override_terminal_retryable": counts.get("override_terminal_retryable", 0),
        "producer_pending_scheduled": counts.get("producer_pending_scheduled", 0),
        "assignment_pending_scheduled": counts.get("assignment_pending_scheduled", 0),
        "assignment_running": counts.get("assignment_running", 0),
        "active_routed_rows": counts.get("active_routed_rows", 0),
    }


class _FakeTransaction:
    async def start(self) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...

    async def __aenter__(self) -> "_FakeTransaction":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


class _FakeConn:
    """asyncpg.Connection stand-in answering the queues-table statements."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        stored_row: dict[str, Any] | None = None,
        status_rows: list[dict[str, Any]] | None = None,
        actor_assignments: int = 0,
    ) -> None:
        self.executed: list[str] = []
        self._rows = rows or []
        self._stored_row = stored_row
        self._status_rows = status_rows
        self._actor_assignments = actor_assignments

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False

    async def execute(self, query: str, *args: object) -> str:
        self.executed.append(query)
        return "OK"

    async def fetchval(self, query: str, *args: object) -> object:
        self.executed.append(query)
        if "retiring_at FROM" in query and "queues" in query:
            return None
        if "to_regclass" in query:
            # The retire guard's assignment-fence gate: the marker table exists.
            return True
        if "actor_config" in query and "count(*)" in query:
            return self._actor_assignments
        return 0

    async def fetch(self, query: str, *args: object) -> list[dict[str, Any]]:
        self.executed.append(query)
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
        if "generate_series" in query:
            # The queue-cap slot reconcile's report row. ``authorized`` is the
            # per-partition authority fence's verdict; a plain queue-cap bucket
            # carries no partition authority, so its sync is always authorized.
            return [{"inserted": [], "deleted": [], "skipped_held": [], "authorized": True}]
        if "actor_assignments" in query:
            if self._status_rows is not None:
                return list(self._status_rows)
            names = args[0] if args and isinstance(args[0], list) else ["tenants"]
            # The synthesized default is a RETIRING queue with zero
            # blockers: retirement-status exits 0 only for that state now
            # (an open queue refuses), and the pooled-DSN dialing test
            # below wants the verb to complete cleanly.
            return [
                _status_row(str(name), retiring_at=datetime(2026, 12, 30, 12, 0, 0, tzinfo=UTC))
                for name in names
            ]
        return list(self._rows)

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        self.executed.append(query)
        if "matched_count" in query:
            return {"matched_count": 0, "updated_count": 0, "last_id": None}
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
    retiring_at: datetime | None = None,
) -> dict[str, Any]:
    return {
        "name": name,
        "mode": mode,
        "max_concurrent": cap,
        "paused_at": paused_at,
        "max_concurrent_per_key": cap_per_key,
        "retiring_at": retiring_at,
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


def test_list_renders_each_stored_row_with_its_caps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_conn(
        monkeypatch,
        _FakeConn(
            rows=[
                _stored("alpha", "strict_fifo"),
                _stored("beta", "round_robin", cap_per_key=3),
            ]
        ),
    )

    result = runner.invoke(app, ["queues", "list"])

    assert result.exit_code == 0
    output = plain_cli_output(result.output)
    assert "max_concurrent_per_key=unlimited" in output, (
        "a queue with no per-partition budget must say so: silence reads as an undisplayed cap"
    )
    assert "max_concurrent_per_key=3" in output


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


# ── queues set-max-concurrent-per-key ──────────────────────────────────────


def test_set_max_concurrent_per_key_refuses_to_guess_between_the_two_flags() -> None:
    result = runner.invoke(
        app,
        [
            "queues",
            "set-max-concurrent-per-key",
            "q",
            "--max-concurrent-per-key",
            "2",
            "--clear",
        ],
    )

    assert result.exit_code == 1
    assert "not both" in plain_cli_output(result.output)


def test_set_max_concurrent_per_key_requires_one_of_the_two_flags() -> None:
    result = runner.invoke(app, ["queues", "set-max-concurrent-per-key", "q"])

    assert result.exit_code == 1
    assert "--max-concurrent-per-key N or --clear" in plain_cli_output(result.output)


def test_set_max_concurrent_per_key_writes_the_cap_and_renders_the_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The budget is one ``queues`` row update: the partition buckets are
    materialised lazily by admission, so the command must not touch
    ``reservation_slots`` at all."""
    conn = _FakeConn(stored_row=_stored("tenants", "round_robin", cap_per_key=2))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(
        app, ["queues", "set-max-concurrent-per-key", "tenants", "--max-concurrent-per-key", "2"]
    )

    assert result.exit_code == 0, result.output
    assert "max_concurrent_per_key=2" in plain_cli_output(result.output)
    assert any("UPDATE" in q and "max_concurrent_per_key" in q for q in conn.executed)
    assert not any("generate_series" in q for q in conn.executed), (
        "a per-partition budget owns no slot bucket: materialising one here would "
        "write rows for tenants that have never sent a job"
    )


def test_set_max_concurrent_per_key_clear_renders_the_unbudgeted_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConn(stored_row=_stored("tenants", "round_robin", cap_per_key=None))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "set-max-concurrent-per-key", "tenants", "--clear"])

    assert result.exit_code == 0, result.output
    assert "max_concurrent_per_key=unlimited" in plain_cli_output(result.output)


def test_clear_max_concurrent_per_key_on_an_absent_queue_is_an_idempotent_no_op(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An absent queue already runs with no budget: clearing is a no-op that
    creates nothing, so the command succeeds and renders the default view."""
    conn = _FakeConn(stored_row=None)
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "set-max-concurrent-per-key", "newq", "--clear"])

    assert result.exit_code == 0, result.output
    output = plain_cli_output(result.output)
    assert "mode=strict_fifo" in output
    assert "max_concurrent_per_key=unlimited" in output
    assert not any("INSERT INTO" in q for q in conn.executed), (
        "clearing on an absent queue must not fabricate a queues row"
    )


def test_set_max_concurrent_per_key_on_a_strict_fifo_queue_exits_nonzero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The seam refuses a budget on an absent or strict-FIFO queue; the CLI
    surfaces that refusal as exit 1 with the fix in the message, not a
    traceback and not a silent success."""
    conn = _FakeConn(stored_row=None)
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(
        app, ["queues", "set-max-concurrent-per-key", "tenants", "--max-concurrent-per-key", "2"]
    )

    assert result.exit_code == 1
    output = plain_cli_output(result.output)
    assert "round_robin" in output
    assert "set_queue_mode" in output, "the message must name the fix, not just the refusal"


def test_set_max_concurrent_per_key_rejects_a_value_outside_the_ceiling() -> None:
    """Typer's own bound is the first gate: a 0 or an over-ceiling budget is
    refused before a connection is opened."""
    result = runner.invoke(
        app, ["queues", "set-max-concurrent-per-key", "q", "--max-concurrent-per-key", "0"]
    )

    assert result.exit_code == 2
    assert "Invalid value" in plain_cli_output(result.output)


# ── queues partitions ────────────────────────────────────────────────────


def _partition_row(
    queue: str = "tenants",
    *,
    digest: str = "a" * 64,
    held: int = 2,
    occupied: int | None = None,
    cap_per_key: int | None = 4,
) -> dict[str, Any]:
    return {
        "bucket_name": f"taskq:global:partition:{queue}:{digest}",
        "partition_digest": digest,
        "held_slots": held,
        "occupied_in_cap": held if occupied is None else occupied,
        "max_concurrent_per_key": cap_per_key,
    }


def test_partitions_renders_the_active_partitions_and_the_next_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An over-full page prints its rows and the cursor for the next one,
    which is the only way an operator can walk the listing."""
    rows = [
        _partition_row(digest=("a" + str(n)).ljust(64, "a"), held=n + 1, cap_per_key=4)
        for n in range(3)
    ]
    _patch_conn(monkeypatch, _FakeConn(rows=rows))

    result = runner.invoke(app, ["queues", "partitions", "tenants", "--limit", "2"])

    assert result.exit_code == 0, result.output
    output = plain_cli_output(result.output)
    assert rows[0]["partition_digest"][:12] in output, "the first row of the page must render"
    assert "in_cap" in output, "the listing must separate total holds from in-cap occupancy"
    assert "next page: taskq queues partitions tenants" in output
    assert rows[1]["bucket_name"] in output, "the next cursor is the second row's own cursor"
    assert rows[2]["partition_digest"][:12] not in output, (
        "the page must stop at the requested bound"
    )
    assert rows[2]["bucket_name"] not in output


@pytest.mark.parametrize(
    ("via_flag", "provider_ref"),
    [
        pytest.param(True, "myapp.auth:provider", id="explicit-flag"),
        pytest.param(False, "myapp.auth:env_provider", id="environment-setting"),
        pytest.param(True, "myapp.auth:provider$1", id="shell-quoted-flag"),
    ],
)
def test_partitions_next_page_hint_preserves_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch, via_flag: bool, provider_ref: str
) -> None:
    """The suggested continuation re-selects this page's authentication."""
    rows = [_partition_row(digest=str(n) * 64) for n in range(3)]
    _patch_conn(monkeypatch, _FakeConn(rows=rows))
    # Authentication is an external boundary; the command's rendering still
    # resolves the selected ref from the flag or settings.
    monkeypatch.setattr("taskq._cli_common.cli_pg_provider", lambda *_args, **_kwargs: None)
    args = ["queues", "partitions", "tenants", "--limit", "2"]
    if via_flag:
        args.extend(("--pg-credential-provider", provider_ref))
        monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    else:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", provider_ref)

    result = runner.invoke(app, args)

    assert result.exit_code == 0, result.output
    expected = (
        f"next page: taskq queues partitions tenants --limit 2 --after {rows[1]['bucket_name']} "
        f"--pg-credential-provider {shlex.quote(provider_ref)}"
    )
    assert expected in plain_cli_output(result.output)


def test_partitions_renders_the_budget_and_dashes_when_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_conn(
        monkeypatch,
        _FakeConn(
            rows=[
                _partition_row(digest="b" * 64, held=3, occupied=1, cap_per_key=1),
                _partition_row(digest="c" * 64, held=1, cap_per_key=None),
            ]
        ),
    )

    result = runner.invoke(app, ["queues", "partitions", "tenants"])

    assert result.exit_code == 0, result.output
    rendered = [line for line in result.output.splitlines() if line.strip()]
    assert [line.split()[-3:] for line in rendered[1:]] == [
        ["3", "1", "1"],
        ["1", "1", "-"],
    ], (
        "total holds, in-cap occupancy, and the budget must render separately; "
        f"a cleared budget must render '-': got {rendered}"
    )
    assert "next page" not in plain_cli_output(result.output)


def test_partitions_on_a_queue_with_nothing_holding_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_conn(monkeypatch, _FakeConn(rows=[]))

    result = runner.invoke(app, ["queues", "partitions", "tenants"])

    assert result.exit_code == 0
    assert "no partition of queue 'tenants' is holding slots" in plain_cli_output(result.output)


def test_partitions_on_an_empty_later_page_does_not_claim_the_queue_is_idle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The last partition can finish after the previous page printed its
    cursor. An empty continuation must describe that cursor, not falsely
    report that the partitions on earlier pages have also finished."""
    _patch_conn(monkeypatch, _FakeConn(rows=[]))
    after = _partition_row()["bucket_name"]

    result = runner.invoke(app, ["queues", "partitions", "tenants", "--after", after])

    assert result.exit_code == 0, result.output
    output = plain_cli_output(result.output)
    assert "no partitions holding slots remain after this cursor" in output
    assert "no partition of queue 'tenants' is holding slots" not in output


def test_partitions_refuses_a_cursor_from_another_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hand-edited cursor is refused rather than answered with an empty
    page that reads as "nothing is holding"."""
    conn = _FakeConn(rows=[])
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(
        app,
        [
            "queues",
            "partitions",
            "tenants",
            "--after",
            "taskq:global:partition:other:deadbeef",
        ],
    )

    assert result.exit_code == 1
    assert "partition cursor" in plain_cli_output(result.output)
    assert conn.executed == [], "the refusal must precede the statement"


@pytest.mark.parametrize("limit", ["0", "201"])
def test_partitions_rejects_a_limit_outside_the_bound(
    limit: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = _FakeConn(rows=[])
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "partitions", "tenants", "--limit", limit])

    assert result.exit_code == 2
    assert conn.executed == [], "the bound must be enforced before a connection is opened"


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
        ["queues", "set-max-concurrent-per-key", "tenants", "--clear"],
        ["queues", "partitions", "tenants"],
        ["queues", "pause", "tenants"],
        ["queues", "resume", "tenants"],
        ["queues", "retire", "tenants"],
        ["queues", "unretire", "tenants"],
        ["queues", "retirement-status", "tenants"],
        ["queues", "retarget-overrides", "--from", "tenants", "--to", "other"],
        ["queues", "depth"],
    ],
    ids=[
        "queues_list",
        "queues_get",
        "queues_set_mode",
        "queues_set_max_concurrent",
        "queues_set_max_concurrent_per_key",
        "queues_partitions",
        "queues_pause",
        "queues_resume",
        "queues_retire",
        "queues_unretire",
        "queues_retirement_status",
        "queues_retarget_overrides",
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


# ── retirement lifecycle and override retargeting verbs ─────────────────


def test_list_and_get_render_the_retiring_instant(monkeypatch: pytest.MonkeyPatch) -> None:
    retiring_at = datetime(2026, 2, 3, 4, 5, 6, tzinfo=UTC)
    _patch_conn(monkeypatch, _FakeConn(rows=[_stored("tenants", retiring_at=retiring_at)]))

    listed = runner.invoke(app, ["queues", "list"])
    assert listed.exit_code == 0
    assert f"retiring_at={retiring_at.isoformat()}" in plain_cli_output(listed.output)

    _patch_conn(monkeypatch, _FakeConn(stored_row=_stored("tenants", retiring_at=retiring_at)))
    fetched = runner.invoke(app, ["queues", "get", "tenants"])
    assert fetched.exit_code == 0
    assert f"retiring_at={retiring_at.isoformat()}" in plain_cli_output(fetched.output)

    _patch_conn(monkeypatch, _FakeConn(stored_row=_stored("tenants", retiring_at=None)))
    clear = runner.invoke(app, ["queues", "get", "tenants"])
    assert clear.exit_code == 0
    assert "retiring_at=-" in plain_cli_output(clear.output)


def test_retire_renders_retiring_state_and_points_to_the_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    retiring_at = datetime(2026, 2, 3, 4, 5, 6, tzinfo=UTC)
    conn = _FakeConn(stored_row=_stored("tenants", retiring_at=retiring_at))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "retire", "tenants"])

    assert result.exit_code == 0, result.stderr
    assert f"retiring_at={retiring_at.isoformat()}" in plain_cli_output(result.output)
    assert "retirement-status tenants" in plain_cli_output(result.stderr)
    assert any("INSERT INTO" in q and "retiring_at" in q for q in conn.executed)


def test_retire_blocked_by_actor_assignments_exits_two_cleanly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _FakeConn(actor_assignments=2, stored_row=_stored("tenants"))
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "retire", "tenants"])

    assert result.exit_code == 2
    output = plain_cli_output(result.stderr)
    assert "2 actor assignment" in output
    assert "move-queue" in output
    assert "Traceback" not in plain_cli_output(result.output)
    assert not any("INSERT INTO" in q for q in conn.executed)


def test_retire_blocked_error_message_is_surfaced_verbatim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        class _Conn:
            async def close(self) -> None: ...

        return _Conn()

    async def fake_retire(conn: Any, name: str, *, schema: str = "taskq") -> Any:
        raise QueueRetirementBlockedError(name, 4)

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retire_queue", fake_retire)

    result = runner.invoke(app, ["queues", "retire", "tenants"])

    assert result.exit_code == 2
    assert "4 actor assignment" in plain_cli_output(result.stderr)
    assert isinstance(result.exception, SystemExit)


def test_retire_schema_refusal_message_is_surfaced_verbatim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pre-fence schema refusal exits 2 with its remedy, never a traceback."""

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        class _Conn:
            async def close(self) -> None: ...

        return _Conn()

    async def fake_retire(conn: Any, name: str, *, schema: str = "taskq") -> Any:
        raise QueueRetirementSchemaError(name, schema=schema)

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retire_queue", fake_retire)

    result = runner.invoke(app, ["queues", "retire", "tenants"])

    assert result.exit_code == 2
    output = plain_cli_output(result.stderr)
    assert "assignment fence" in output
    assert "migrate up --phase post" in output
    assert "Traceback" not in plain_cli_output(result.output)


def test_unretire_clears_the_retiring_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_conn(monkeypatch, _FakeConn(stored_row=_stored("tenants", retiring_at=None)))

    result = runner.invoke(app, ["queues", "unretire", "tenants"])

    assert result.exit_code == 0, result.stderr
    assert "retiring_at=-" in plain_cli_output(result.output)


def test_retirement_status_safe_exits_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    retiring_at = datetime(2026, 12, 30, 12, 0, 0, tzinfo=UTC)
    conn = _FakeConn(status_rows=[_status_row("tenants", retiring_at=retiring_at)])
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "retirement-status", "tenants"])

    assert result.exit_code == 0, result.stderr
    output = plain_cli_output(result.output)
    assert "blocking=0" in output
    assert "SAFE TO STOP CONSUMING" in output
    assert any("actor_assignments" in q for q in conn.executed)


def test_retirement_status_open_queue_does_not_claim_safe_to_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An open (non-retiring) queue with zero blockers is still accepting
    placements and must not be reported as safe to stop consuming."""
    conn = _FakeConn(status_rows=[_status_row("tenants", retiring_at=None)])
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "retirement-status", "tenants"])

    output = plain_cli_output(result.output)
    assert "retiring_at=not retiring" in output
    assert result.exit_code == 1
    assert "SAFE TO STOP CONSUMING" not in output


def test_retirement_status_open_queue_json_reports_not_safe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The --json verdict for an open queue never claims safe-to-stop, while
    the raw retiring_at and blocking fields stay un-gated so a script can
    tell the two zero-blocker states apart."""
    conn = _FakeConn(status_rows=[_status_row("tenants", retiring_at=None)])
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "retirement-status", "tenants", "--json"])

    assert result.exit_code == 1
    document = json.loads(plain_cli_output(result.output))
    assert document["retiring_at"] is None
    assert document["blocking"] == 0
    assert document["safe_to_stop_consumers"] is False


def test_retirement_status_blockers_exit_nonzero_with_breakdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    retiring_at = datetime(2026, 2, 3, 4, 5, 6, tzinfo=UTC)
    _patch_conn(
        monkeypatch,
        _FakeConn(
            status_rows=[
                _status_row(
                    "tenants",
                    retiring_at=retiring_at,
                    actor_assignments=1,
                    override_pending_scheduled=2,
                    override_running=1,
                    override_terminal_retryable=3,
                    producer_pending_scheduled=4,
                    assignment_pending_scheduled=5,
                    assignment_running=6,
                    active_routed_rows=9,
                )
            ]
        ),
    )

    result = runner.invoke(app, ["queues", "retirement-status", "tenants"])

    assert result.exit_code == 1
    output = plain_cli_output(result.output)
    assert "blocking=16" in output
    assert "override_pending_scheduled=2" in output
    assert "override_terminal_retryable=3" in output
    assert "producer_pending_scheduled=4" in output
    assert "assignment_pending_scheduled=5" in output
    assert "active_routed_rows=9" in output
    assert "BLOCKED" in plain_cli_output(result.stderr)
    assert "retarget-overrides --from tenants" in plain_cli_output(result.stderr)


def test_retirement_status_json_prints_derived_verdict_and_still_exits_nonzero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    retiring_at = datetime(2026, 2, 3, 4, 5, 6, tzinfo=UTC)
    _patch_conn(
        monkeypatch,
        _FakeConn(
            status_rows=[
                _status_row(
                    "tenants",
                    retiring_at=retiring_at,
                    override_pending_scheduled=2,
                    active_routed_rows=2,
                )
            ]
        ),
    )

    result = runner.invoke(app, ["queues", "retirement-status", "tenants", "--json"])

    assert result.exit_code == 1
    document = json.loads(plain_cli_output(result.output))
    assert document["queue"] == "tenants"
    assert document["retiring_at"].startswith("2026-02-03T04:05:06")
    assert document["override_pending_scheduled"] == 2
    assert document["override_rows"] == 2
    assert document["blocking"] == 2
    assert document["safe_to_stop_consumers"] is False


def test_retirement_status_timeout_exits_two_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _Conn()

    async def fake_status(conn: Any, name: str, **kwargs: Any) -> Any:
        raise asyncpg.exceptions.TransactionTimeoutError(
            "canceling statement due to transaction timeout"
        )

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.queue_retirement_status", fake_status)

    result = runner.invoke(app, ["queues", "retirement-status", "tenants"])

    assert result.exit_code == 2
    assert isinstance(result.exception, SystemExit)
    assert "safe to re-run" in plain_cli_output(result.stderr)
    assert "Traceback" not in plain_cli_output(result.output)


def test_retirement_status_invalid_name_exits_two(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _FakeConn()
    _patch_conn(monkeypatch, conn)

    result = runner.invoke(app, ["queues", "retirement-status", "bad:name"])

    assert result.exit_code == 2
    assert "invalid queue name" in plain_cli_output(result.stderr)


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--from", "old"], "pass --to NEW or --clear"),
        (["--from", "old", "--to", "new", "--clear"], "not both"),
    ],
)
def test_retarget_overrides_refuses_ambiguous_flags_before_connecting(
    monkeypatch: pytest.MonkeyPatch, argv: list[str], message: str
) -> None:
    called = False

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        nonlocal called
        called = True
        raise AssertionError("no connection may open")

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)

    result = runner.invoke(app, ["queues", "retarget-overrides", *argv])

    assert result.exit_code == 1
    assert message in plain_cli_output(result.stderr)
    assert called is False


def test_retarget_overrides_reports_result(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _Conn()

    async def fake_retarget(conn: Any, from_queue: str, **kwargs: Any) -> Any:
        captured["from_queue"] = from_queue
        captured["kwargs"] = kwargs
        return OverrideRetargetResult(
            from_queue=from_queue,
            to_queue="new",
            cleared=False,
            taken=4,
            retargeted=4,
            remaining=0,
            batches=2,
        )

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retarget_queue_overrides", fake_retarget)

    result = runner.invoke(
        app,
        ["queues", "retarget-overrides", "--from", "old", "--to", "new", "--batch-size", "2"],
    )

    assert result.exit_code == 0, result.stderr
    assert captured == {
        "from_queue": "old",
        "kwargs": {
            "to_queue": "new",
            "clear": False,
            "schema": "taskq",
            "batch_size": 2,
        },
    }
    output = plain_cli_output(result.output)
    assert "old" in output and "new" in output
    assert "taken=4 retargeted=4 remaining=0 batches=2" in output


def test_retarget_overrides_mid_run_refusal_reports_partial_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mid-run refusal with committed rows is incomplete, not failed:
    exit 2 plus the guidance that a re-run continues from the committed
    batches."""

    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _Conn()

    async def fake_retarget(conn: Any, from_queue: str, **kwargs: Any) -> Any:
        del conn, from_queue, kwargs
        raise QueueRetiringError(
            "new",
            committed_rows=3,
            committed_batches=2,
        )

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retarget_queue_overrides", fake_retarget)

    result = runner.invoke(app, ["queues", "retarget-overrides", "--from", "old", "--to", "new"])

    assert result.exit_code == 2
    stderr = plain_cli_output(result.stderr)
    assert "The retarget is incomplete" in stderr
    assert "continues from where it stopped" in stderr


def test_retarget_overrides_marks_capped_remaining_as_a_lower_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _Conn()

    async def fake_retarget(conn: Any, from_queue: str, **kwargs: Any) -> Any:
        return OverrideRetargetResult(
            from_queue=from_queue,
            to_queue="new",
            cleared=False,
            taken=2,
            retargeted=2,
            remaining=QUEUE_RETIREMENT_BLOCKER_CAP,
            batches=1,
        )

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retarget_queue_overrides", fake_retarget)

    result = runner.invoke(app, ["queues", "retarget-overrides", "--from", "old", "--to", "new"])

    assert result.exit_code == 0, result.stderr
    output = plain_cli_output(result.output)
    assert f"at least {QUEUE_RETIREMENT_BLOCKER_CAP} row(s) still carry" in output


def test_retarget_overrides_reports_clear_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _Conn()

    async def fake_retarget(conn: Any, from_queue: str, **kwargs: Any) -> Any:
        assert kwargs["clear"] is True and kwargs["to_queue"] is None
        return OverrideRetargetResult(
            from_queue=from_queue,
            to_queue=None,
            cleared=True,
            taken=1,
            retargeted=1,
            remaining=0,
            batches=1,
        )

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retarget_queue_overrides", fake_retarget)

    result = runner.invoke(app, ["queues", "retarget-overrides", "--from", "old", "--clear"])

    assert result.exit_code == 0, result.stderr
    assert "cleared durable overrides pinned to 'old'" in plain_cli_output(result.output)


def test_retarget_overrides_refusal_exits_two(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _Conn()

    async def fake_retarget(conn: Any, from_queue: str, **kwargs: Any) -> Any:
        raise QueueRetiringError("new")

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retarget_queue_overrides", fake_retarget)

    result = runner.invoke(app, ["queues", "retarget-overrides", "--from", "old", "--to", "new"])

    assert result.exit_code == 2
    assert "retiring" in plain_cli_output(result.stderr)
    assert "Traceback" not in plain_cli_output(result.output)


@pytest.mark.parametrize(
    "exception",
    [
        asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
        asyncpg.exceptions.TransactionTimeoutError(
            "canceling statement due to transaction timeout"
        ),
    ],
    ids=["statement-timeout", "transaction-timeout"],
)
def test_retarget_overrides_timeout_exits_two_and_is_rerunnable(
    monkeypatch: pytest.MonkeyPatch, exception: asyncpg.exceptions.PostgresError
) -> None:
    class _Conn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _Conn()

    async def fake_retarget(conn: Any, from_queue: str, **kwargs: Any) -> Any:
        raise exception

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.retarget_queue_overrides", fake_retarget)

    result = runner.invoke(app, ["queues", "retarget-overrides", "--from", "old", "--to", "new"])

    assert result.exit_code == 2
    assert isinstance(result.exception, SystemExit)
    stderr = plain_cli_output(result.stderr)
    assert "aborted" in stderr and "re-run" in stderr


# ── real PostgreSQL: depth uses effective routing ───────────────────────


async def _run_cli_against_pg(
    monkeypatch: pytest.MonkeyPatch, pg_dsn: str, schema: str, argv: list[str]
) -> tuple[int, str]:
    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    result = await asyncio.to_thread(runner.invoke, app, argv)
    return result.exit_code, plain_cli_output(result.output) + plain_cli_output(result.stderr)


@pytest.mark.integration
async def test_queues_depth_groups_live_rows_by_effective_routing_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: schema from module fixture; values are $1-bound.
        "depth_actor",
        "home",
    )
    future = datetime.now(UTC) + timedelta(hours=1)

    backend = make_backend(cron_settings(schema))
    await backend.enqueue_batch(
        [
            EnqueueArgs(
                id=new_job_id(),
                actor="depth_actor",
                queue="origin",
                queue_override="pinned",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=datetime(2020, 1, 1, tzinfo=UTC),
            ),
            EnqueueArgs(
                id=new_job_id(),
                actor="depth_actor",
                queue="pinned",
                queue_override=None,
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=future,
            ),
        ],
        connection=conn,
    )

    code, output = await _run_cli_against_pg(
        monkeypatch, module_pg_schema.pg_dsn, schema, ["queues", "depth"]
    )
    assert code == 0, output
    tokens = output.split()
    assert "pinned" in tokens, output
    pinned_index = tokens.index("pinned")
    assert tokens[pinned_index + 1 : pinned_index + 4] == ["1", "1", "0"], output
    assert "origin" not in tokens, output


@pytest.mark.integration
async def test_cli_retirement_and_retarget_lifecycle_pg(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: schema from module fixture; values are $1-bound.
        "lifecycle_actor",
        "retire_q",
    )
    backend = make_backend(cron_settings(schema))
    await backend.enqueue_batch(
        [
            EnqueueArgs(
                id=new_job_id(),
                actor="lifecycle_actor",
                queue="origin",
                queue_override="retire_q",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=datetime(2020, 1, 1, tzinfo=UTC),
            )
        ],
        connection=conn,
    )

    blocked_code, blocked_out = await _run_cli_against_pg(
        monkeypatch, module_pg_schema.pg_dsn, schema, ["queues", "retire", "retire_q"]
    )
    assert blocked_code == 2, blocked_out
    assert "actor assignment" in blocked_out

    move_code, move_out = await _run_cli_against_pg(
        monkeypatch,
        module_pg_schema.pg_dsn,
        schema,
        ["actor-config", "move-queue", "lifecycle_actor", "home_q"],
    )
    assert move_code == 0, move_out
    assert "override_jobs_on_old_queue=1" in move_out

    code, output = await _run_cli_against_pg(
        monkeypatch, module_pg_schema.pg_dsn, schema, ["queues", "retire", "retire_q"]
    )
    assert code == 0, output
    assert "retiring_at=-" not in output

    status_code, status_out = await _run_cli_against_pg(
        monkeypatch, module_pg_schema.pg_dsn, schema, ["queues", "retirement-status", "retire_q"]
    )
    assert status_code == 1, status_out
    assert "override_pending_scheduled=1" in status_out

    retarget_code, retarget_out = await _run_cli_against_pg(
        monkeypatch,
        module_pg_schema.pg_dsn,
        schema,
        ["queues", "retarget-overrides", "--from", "retire_q", "--to", "billing"],
    )
    assert retarget_code == 0, retarget_out
    assert "retargeted=1 remaining=0" in retarget_out

    clear_code, clear_out = await _run_cli_against_pg(
        monkeypatch, module_pg_schema.pg_dsn, schema, ["queues", "retirement-status", "retire_q"]
    )
    assert clear_code == 0, clear_out
    assert "SAFE TO STOP CONSUMING" in clear_out

    unretire_code, unretire_out = await _run_cli_against_pg(
        monkeypatch, module_pg_schema.pg_dsn, schema, ["queues", "unretire", "retire_q"]
    )
    assert unretire_code == 0, unretire_out
    assert "retiring_at=-" in unretire_out
