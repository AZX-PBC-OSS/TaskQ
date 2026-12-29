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

import shlex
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
            # The queue-cap slot reconcile's report row. ``authorized`` is the
            # per-partition authority fence's verdict; a plain queue-cap bucket
            # carries no partition authority, so its sync is always authorized.
            return [{"inserted": [], "deleted": [], "skipped_held": [], "authorized": True}]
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
