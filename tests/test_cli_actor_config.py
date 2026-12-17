"""Tests for the `taskq actor-config` CLI surface.

The asyncpg connection and the ops functions are monkeypatched at the
``taskq.cli`` import boundary - these tests pin the CLI's argument
parsing, validation, error messages, output shape, and exit-code
contract, not Postgres behavior (covered by the integration tier in
test_actor_config_ops.py).
"""

from collections.abc import Mapping
from dataclasses import replace
from typing import Any, cast

import pytest
import typer.main
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq.actor import ActorRef, actor
from taskq.actor_config_ops import ActorConfigRow, ActorQueueMoveResult
from taskq.cli import app
from taskq.exceptions import ActorNotFoundError
from taskq.testing.assertions import plain_cli_output

runner = CliRunner()

_ROW = ActorConfigRow(
    actor="diff_actor",
    max_concurrent=5,
    max_pending=10,
    queue="default",
    result_ttl=60.0,
    metadata={},
    updated_at="2026-01-01 00:00:00+00",
)


class _DiffPayload(BaseModel):
    value: int


@actor(name="diff_actor", max_concurrent=4, max_pending=100, queue="critical")
async def _diff_actor(payload: _DiffPayload) -> None: ...


@actor(name="omitted_cap_actor")
async def _omitted_cap_actor(payload: _DiffPayload) -> None: ...


@actor(name="cleared_cap_actor", max_concurrent=None)
async def _cleared_cap_actor(payload: _DiffPayload) -> None: ...


@actor(name="defaults_actor", priority=5, tags=["billing", "critical"])
async def _defaults_actor(payload: _DiffPayload) -> None: ...


_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {"diff_actor": _diff_actor}
_REGISTRY_PATH = "tests.test_cli_actor_config:_REGISTRY"

_UNDECLARED_CAP_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {
    "omitted_cap_actor": _omitted_cap_actor,
    "cleared_cap_actor": _cleared_cap_actor,
}
_UNDECLARED_CAP_REGISTRY_PATH = "tests.test_cli_actor_config:_UNDECLARED_CAP_REGISTRY"

_DEFAULTS_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {"defaults_actor": _defaults_actor}
_DEFAULTS_REGISTRY_PATH = "tests.test_cli_actor_config:_DEFAULTS_REGISTRY"


def _patch_db(
    monkeypatch: pytest.MonkeyPatch,
    *,
    set_result: ActorConfigRow | None = _ROW,
    get_result: ActorConfigRow | None = _ROW,
    list_result: list[ActorConfigRow] | None = None,
) -> dict[str, Any]:
    """Fake asyncpg.connect + the ops functions; return captured call kwargs."""
    captured: dict[str, Any] = {}

    class _FakeConn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _FakeConn()

    async def fake_set(conn: Any, actor: str, **kwargs: Any) -> ActorConfigRow | None:
        captured["set"] = {"actor": actor, **kwargs}
        return set_result

    async def fake_get(conn: Any, actor: str, **kwargs: Any) -> ActorConfigRow | None:
        captured["get"] = {"actor": actor, **kwargs}
        return get_result

    async def fake_list(conn: Any, **kwargs: Any) -> list[ActorConfigRow]:
        return list_result if list_result is not None else [_ROW]

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.set_actor_config_capacity", fake_set)
    monkeypatch.setattr("taskq.cli.get_actor_config", fake_get)
    monkeypatch.setattr("taskq.cli.list_actor_configs", fake_list)
    return captured


# ── set ──────────────────────────────────────────────────────────────────


def test_set_max_pending_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    """--max-pending reaches set_actor_config_capacity - the flag exists and
    drives the stored value the enqueue path now enforces."""
    captured = _patch_db(monkeypatch)
    result = runner.invoke(app, ["actor-config", "set", "diff_actor", "--max-pending", "7"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["set"]["actor"] == "diff_actor"
    assert captured["set"]["max_pending"] == 7


def test_set_max_pending_clear_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    """--clear-max-pending writes NULL (revert to the code literal)."""
    captured = _patch_db(monkeypatch)
    result = runner.invoke(app, ["actor-config", "set", "diff_actor", "--clear-max-pending"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["set"]["max_pending"] is None


def test_set_max_pending_and_clear_are_mutually_exclusive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_db(monkeypatch)
    result = runner.invoke(
        app, ["actor-config", "set", "diff_actor", "--max-pending", "7", "--clear-max-pending"]
    )
    assert result.exit_code == 1
    assert "mutually exclusive" in plain_cli_output(result.stderr)


def test_set_negative_max_pending_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """typer's min=0 guard rejects negative values before any DB call."""
    captured = _patch_db(monkeypatch)
    result = runner.invoke(app, ["actor-config", "set", "diff_actor", "--max-pending", "-1"])
    assert result.exit_code != 0
    assert "set" not in captured


def test_set_without_flags_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_db(monkeypatch)
    result = runner.invoke(app, ["actor-config", "set", "diff_actor"])
    assert result.exit_code == 1
    assert "nothing to change" in plain_cli_output(result.stderr)


def test_set_unknown_actor_exit_one(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_db(monkeypatch, set_result=None)
    result = runner.invoke(app, ["actor-config", "set", "ghost", "--max-concurrent", "5"])
    assert result.exit_code == 1
    assert "no stored actor_config row" in plain_cli_output(result.stderr)


def _patch_connect_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fake only asyncpg.connect; let the REAL ops function run.

    Validation in set_actor_config_capacity happens before any I/O, so a
    bare fake connection is enough to exercise it end-to-end through the
    CLI - this is how NaN/±inf (which typer's min=0 cannot see) must be
    rejected with a clean operator-facing message instead of a traceback.
    """

    class _FakeConn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _FakeConn()

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)


def test_set_result_ttl_nan_rejected_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    """--result-ttl nan must never reach Postgres: writing NaN would break
    every completion for the actor (clock_timestamp() + NaN * interval
    raises 'interval out of range'). Typer 0.29+ rejects NaN at option
    parsing (exit code 2); older Typer lets float('nan') through min=0 and
    the ops-layer finite guard rejects it (exit code 1). Either way the CLI
    prints a clean error, never a traceback."""
    _patch_connect_only(monkeypatch)
    result = runner.invoke(app, ["actor-config", "set", "diff_actor", "--result-ttl", "nan"])
    assert result.exit_code in (1, 2)
    stderr = plain_cli_output(result.stderr)
    assert "finite" in stderr or "Invalid value" in stderr
    assert "Traceback" not in plain_cli_output(result.output)


def test_set_result_ttl_inf_rejected_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_connect_only(monkeypatch)
    result = runner.invoke(app, ["actor-config", "set", "diff_actor", "--result-ttl", "inf"])
    assert result.exit_code == 1
    assert "finite" in plain_cli_output(result.stderr)
    assert "Traceback" not in plain_cli_output(result.output)


def test_set_help_lists_all_capacity_fields() -> None:
    """`actor-config set` exposes a flag for every capacity field.

    Asserted against the declared parameters rather than rendered ``--help``
    text: Rich wraps help output to the terminal width, so a substring check
    on the rendering fails on narrow terminals (e.g. CI) even though the flag
    is present.
    """
    root = cast(Any, typer.main.get_command(app))
    set_cmd = root.commands["actor-config"].commands["set"]
    declared = {opt for param in set_cmd.params for opt in param.opts}
    for flag in ("--max-concurrent", "--max-pending", "--result-ttl", "--clear-max-pending"):
        assert flag in declared, f"{flag} missing from `actor-config set`"


# ── get / list ───────────────────────────────────────────────────────────


def test_get_unknown_actor_exit_one(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_db(monkeypatch, get_result=None)
    result = runner.invoke(app, ["actor-config", "get", "ghost"])
    assert result.exit_code == 1
    assert "no stored actor_config row" in plain_cli_output(result.stderr)


def test_list_prints_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_db(monkeypatch)
    result = runner.invoke(app, ["actor-config", "list"])
    assert result.exit_code == 0
    assert "diff_actor" in plain_cli_output(result.output)
    assert "max_pending=10" in plain_cli_output(result.output)


@pytest.mark.parametrize(
    ("default_priority", "actor_tags", "expected"),
    [
        (None, None, "default_priority=<unsynced> actor_tags=<unsynced>"),
        (0, (), "default_priority=0 actor_tags=()"),
        (3, ("billing", "critical"), "default_priority=3 actor_tags=('billing', 'critical')"),
    ],
    ids=["unsynced", "authoritative_zero_and_empty", "tagged"],
)
@pytest.mark.parametrize("verb", ["list", "get"])
def test_read_verbs_render_stored_actor_defaults(
    monkeypatch: pytest.MonkeyPatch,
    verb: str,
    default_priority: int | None,
    actor_tags: tuple[str, ...] | None,
    expected: str,
) -> None:
    """An unsynced SQL ``NULL`` must not render like an authoritative ``0`` or
    ``()``: under ``TASKQ_ACTOR_DEFAULTS=stored`` the two states resolve to
    different enqueue defaults, so an operator reading the row must be able to
    tell which one the boot actually synced."""
    row = replace(_ROW, default_priority=default_priority, actor_tags=actor_tags)
    if verb == "list":
        _patch_db(monkeypatch, list_result=[row])
        argv = ["actor-config", "list"]
    else:
        _patch_db(monkeypatch, get_result=row)
        argv = ["actor-config", "get", "diff_actor"]

    result = runner.invoke(app, argv)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert expected in plain_cli_output(result.output)


# ── diff ─────────────────────────────────────────────────────────────────

# Same capacity values as _ROW but with queue/metadata matching the
# registry literals: only the capacity fields drift, which is operator-
# owned and never blocks dispatch or boot.
_CAPACITY_DRIFT_ROW = ActorConfigRow(
    actor="diff_actor",
    max_concurrent=5,
    max_pending=10,
    queue="critical",
    result_ttl=60.0,
    metadata={},
    updated_at="2026-01-01 00:00:00+00",
)


_DEFAULTS_ROW = ActorConfigRow(
    actor="defaults_actor",
    max_concurrent=None,
    max_pending=None,
    queue="default",
    result_ttl=None,
    metadata={},
    updated_at="2026-01-01 00:00:00+00",
    default_priority=0,
    actor_tags=(),
)


def test_diff_reports_the_declaration_as_effective_under_literal_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stored ``0`` / ``()`` against declared ``5`` / two tags: ``literal`` mode
    (the default) applies the declaration, so the stored values are reported
    as drift from the row but not as the enforced default."""
    _patch_db(monkeypatch, list_result=[_DEFAULTS_ROW])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _DEFAULTS_REGISTRY_PATH])

    out = plain_cli_output(result.output)
    assert result.exit_code == 0, f"stderr: {result.stderr}\n{out}"
    assert "default_priority literal=5 stored=0 effective=5 (literal)" in out
    assert "literal=('billing', 'critical') stored=() effective=('billing', 'critical')" in out


def test_diff_reports_the_stored_defaults_as_effective_under_stored_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TASKQ_ACTOR_DEFAULTS=stored`` makes the stored ``0`` / ``()`` the
    enforced default, so the diff must say so: an operator debugging a priority
    or tag that took effect needs the source, not just the literal."""
    monkeypatch.setenv("TASKQ_ACTOR_DEFAULTS", "stored")
    _patch_db(monkeypatch, list_result=[_DEFAULTS_ROW])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _DEFAULTS_REGISTRY_PATH])

    out = plain_cli_output(result.output)
    assert result.exit_code == 0, f"stderr: {result.stderr}\n{out}"
    assert "default_priority literal=5 stored=0 effective=0 (stored)" in out
    assert "literal=('billing', 'critical') stored=() effective=() (stored)" in out


def test_diff_falls_back_to_the_declaration_for_an_unsynced_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row synced before the actor-default columns existed reads SQL ``NULL``:
    under ``stored`` mode enqueue paths still apply the declaration."""
    monkeypatch.setenv("TASKQ_ACTOR_DEFAULTS", "stored")
    unsynced_row = replace(_DEFAULTS_ROW, default_priority=None, actor_tags=None)
    _patch_db(monkeypatch, list_result=[unsynced_row])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _DEFAULTS_REGISTRY_PATH])

    out = plain_cli_output(result.output)
    assert result.exit_code == 0, f"stderr: {result.stderr}\n{out}"
    assert "stored=<unsynced> effective=5 (literal)" in out
    assert "stored=<unsynced> effective=('billing', 'critical') (literal)" in out


def test_diff_shows_literal_stored_and_effective(monkeypatch: pytest.MonkeyPatch) -> None:
    """The operator's debugging view: why is my change (not) taking effect.

    Registry literal max_pending=100 vs stored 10 → effective is the
    stored 10, and the output says so. Only capacity drifts here - stored
    capacity is operator-owned - so the exit code stays 0.
    """
    _patch_db(monkeypatch, list_result=[_CAPACITY_DRIFT_ROW])
    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "diff_actor" in plain_cli_output(result.output)
    assert "literal=100" in plain_cli_output(result.output)
    assert "stored=10" in plain_cli_output(result.output)
    assert "effective=10" in plain_cli_output(result.output)


def test_diff_flags_queue_mismatch_as_assignment_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registry queue=critical vs stored queue=default → the output names
    the assignment drift and its remedy (`actor-config move-queue`), and
    the exit code fails the run: boot adopts the stored queue, but the
    cron leader's fires follow it while producers enqueue by their own
    literal, so the two routing halves disagree until the move or the
    deploy completes - drift the command itself calls gate-failing must
    not report success."""
    _patch_db(monkeypatch)
    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])
    assert result.exit_code != 0
    assert "queue" in plain_cli_output(result.output)
    assert "MISMATCH" in plain_cli_output(result.output)
    assert "move-queue" in plain_cli_output(result.output)


def test_diff_renders_an_omitted_cap_as_unset_and_an_explicit_none_as_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``literal=<unset>`` is the operator's answer to "did this actor declare
    the cap?": an omitted ``max_concurrent`` preserves a stored cap on every
    boot while an explicit ``None`` clears it, so the two must not render
    alike."""
    tuned = ActorConfigRow(
        actor="omitted_cap_actor",
        max_concurrent=5,
        max_pending=None,
        queue="default",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, list_result=[tuned, replace(tuned, actor="cleared_cap_actor")])
    result = runner.invoke(app, ["actor-config", "diff", "--actors", _UNDECLARED_CAP_REGISTRY_PATH])

    output = plain_cli_output(result.output)
    assert result.exit_code == 0, f"stderr: {result.stderr}\n{output}"
    assert "omitted_cap_actor" in output
    assert "max_concurrent literal=<unset>" in output
    assert "cleared_cap_actor" in output
    assert "max_concurrent literal=None" in output


def test_diff_remedy_preserves_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The move-queue remedy repeats the auth selected for the diff."""
    _patch_db(monkeypatch)

    result = runner.invoke(
        app,
        [
            "actor-config",
            "diff",
            "--actors",
            _REGISTRY_PATH,
            "--pg-credential-provider",
            "taskq.auth:USE_STATIC_CREDENTIALS",
        ],
    )

    assert result.exit_code == 1
    assert (
        "taskq actor-config move-queue ACTOR NEW_QUEUE "
        "--pg-credential-provider taskq.auth:USE_STATIC_CREDENTIALS"
    ) in plain_cli_output(result.output)


@pytest.mark.parametrize("mode", ["literal", "stored"])
def test_diff_marks_actor_without_stored_row(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """An actor the registry declares but no worker has synced yet.

    max_concurrent must not show the literal as effective: the dispatch
    capacity gate builds FROM actor_config (inner join), so with no row
    the actor is never dispatched - effective is 0. max_pending /
    result_ttl enforcement can see the code literal, so those do fall
    back to it. Blocking dispatch blocks the run, so the exit is
    non-zero even though the next worker startup would seed the row.
    """
    monkeypatch.setenv("TASKQ_ACTOR_DEFAULTS", mode)
    _patch_db(monkeypatch, list_result=[])
    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])
    assert result.exit_code != 0
    assert "no stored row" in plain_cli_output(result.output)
    assert "DOES NOT DISPATCH" in plain_cli_output(result.output)
    assert "max_concurrent literal=4 effective=0 (no stored row" in plain_cli_output(result.output)
    assert "max_pending literal=100 effective=100 (literal)" in plain_cli_output(result.output)
    # No row is unsynced too: both columns resolve to the declaration in
    # either mode, and the report still carries all three values.
    output = plain_cli_output(result.output)
    assert "default_priority literal=0 stored=<unsynced> effective=0 (literal)" in output
    assert "actor_tags literal=() stored=<unsynced> effective=() (literal)" in output


def test_diff_marks_leftover_row_not_in_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stored row whose actor is no longer registered is shown as leftover.

    The registered actor keeps a structurally matching row so the leftover
    is the only state in play: a leftover row is inert (it only serves
    already-queued jobs), so the exit code stays 0.
    """
    ghost = ActorConfigRow(
        actor="ghost",
        max_concurrent=1,
        max_pending=None,
        queue="default",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, list_result=[ghost, _CAPACITY_DRIFT_ROW])
    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "ghost" in plain_cli_output(result.output)
    assert "not in the registry" in plain_cli_output(result.output)


# ── move-queue ───────────────────────────────────────────────────────────


def _patch_move_db(
    monkeypatch: pytest.MonkeyPatch,
    *,
    result: Any = None,
    error: Exception | None = None,
) -> dict[str, Any]:
    """Fake asyncpg.connect + move_actor_queue; return captured call kwargs."""
    captured: dict[str, Any] = {}

    class _MoveConn:
        closed = False

        async def close(self) -> None:
            self.closed = True

    conn_holder: dict[str, Any] = {}

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        conn_holder["dsn"] = dsn
        return _MoveConn()

    async def fake_move(conn: Any, actor: str, new_queue: str, **kwargs: Any) -> Any:
        captured["move"] = {"actor": actor, "new_queue": new_queue, **kwargs}
        captured["conn"] = conn
        if error is not None:
            raise error
        return result

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.move_actor_queue", fake_move)
    return captured


_MOVE_RESULT = ActorQueueMoveResult(
    actor="diff_actor",
    from_queue="critical",
    to_queue="q2",
    jobs_moved=3,
    running_jobs_left=1,
    queues_row_carried=True,
    pending_jobs_on_old_queue=2,
)


def test_move_queue_reports_the_move_and_closes_the_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`actor-config move-queue ACTOR NEW_QUEUE` reaches move_actor_queue
    with the actor, target and schema, prints the move report, and closes
    the connection.

    Regression caught: this is the one CLI command whose only prior
    execution was by hand — a typo in the dispatcher (a swapped argument
    pair, a dropped schema kwarg) or a conn leak on the success path had
    no red test anywhere; the residual-on-stderr split is what drives
    the operator's "when can the old queue's consumers stop" decision.
    """
    captured = _patch_move_db(monkeypatch, result=_MOVE_RESULT)

    result = runner.invoke(app, ["actor-config", "move-queue", "diff_actor", "q2"])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    # The schema literal the test drives: TaskQSettings.load()'s default
    # (no env override in this test), asserted exactly so a dropped or
    # renamed schema kwarg fails the compare instead of self-satisfying it.
    assert captured["move"] == {
        "actor": "diff_actor",
        "new_queue": "q2",
        "schema": "taskq",
    }
    assert captured["move"]["schema"] and "taskq" in captured["move"]["schema"]
    assert "Moved actor 'diff_actor': 'critical' -> 'q2'" in plain_cli_output(result.stdout)
    assert "jobs_moved=3" in plain_cli_output(result.stdout)
    assert "running_jobs_left=1" in plain_cli_output(result.stdout)
    assert "queues_row_carried=True" in plain_cli_output(result.stdout)
    # The residual is an operator action driver: stderr, not stdout.
    assert "2 pending/scheduled job(s) still carry queue 'critical'" in plain_cli_output(
        result.stderr
    )
    assert captured["conn"].closed, "the move connection must be closed"


def test_move_queue_ghost_actor_exits_three_with_a_clean_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ghost actor (no stored row) exits 3 with the error text on
    stderr — never a traceback, and never the refusal exit 2 (the two
    codes drive different operator responses: fix the name vs fix the
    state)."""
    _patch_move_db(
        monkeypatch,
        error=ActorNotFoundError("no actor_config row for actor 'ghost'"),
    )

    result = runner.invoke(app, ["actor-config", "move-queue", "ghost", "q2"])

    assert result.exit_code == 3
    assert "no actor_config row for actor 'ghost'" in plain_cli_output(result.stderr)
    assert "Traceback" not in plain_cli_output(result.stderr)


def test_move_queue_transposed_arguments_are_a_usage_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The transpose defense: `actor-config move-queue` takes two bare
    positionals, so an operator carrying `queue migrate`'s `--to` shape
    gets a usage error before any dispatcher call — the two-arguments-
    both-strings shape is what an operator transposes under pressure.

    Regression caught: giving move-queue an `--to` option would let the
    transposed invocation parse (silently dropping one queue name) and
    run the move against a half-named target.
    """
    captured = _patch_move_db(monkeypatch, result=_MOVE_RESULT)

    result = runner.invoke(app, ["actor-config", "move-queue", "diff_actor", "--to", "q2"])

    assert result.exit_code != 0
    assert "Usage: taskq actor-config move-queue" in plain_cli_output(result.stderr)
    assert captured == {}, "the transposed shape must be refused before any dispatcher call"


def test_queue_migrate_is_the_same_move_named_by_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`queue migrate ACTOR --to q2` is the same one-step move with the
    target REQUIRED as an option — the command pair shares one
    dispatcher, so a contract change (exit codes, the report line) must
    land on both.

    Regression caught: the `--to` option is never defaulted; a refactor
    that gave it a default (or unlinked the shared dispatcher) would
    split the two commands' exit-code contracts apart.
    """
    captured = _patch_move_db(monkeypatch, result=_MOVE_RESULT)

    result = runner.invoke(app, ["queue", "migrate", "diff_actor", "--to", "q2"])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["move"]["actor"] == "diff_actor"
    assert captured["move"]["new_queue"] == "q2"
    assert "Moved actor 'diff_actor': 'critical' -> 'q2'" in plain_cli_output(result.stdout)


@pytest.mark.parametrize(
    "argv",
    [
        ["actor-config", "list"],
        ["actor-config", "get", "diff_actor"],
        ["actor-config", "set", "diff_actor", "--max-concurrent", "4"],
        ["actor-config", "deregister", "diff_actor"],
        ["actor-config", "move-queue", "diff_actor", "billing"],
        ["actor-config", "diff", "--actors", _REGISTRY_PATH],
    ],
    ids=[
        "actor_config_list",
        "actor_config_get",
        "actor_config_set",
        "actor_config_deregister",
        "actor_config_move_queue",
        "actor_config_diff",
    ],
)
def test_actor_config_verbs_dial_pooled_dsn_in_pooled_only_pod(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
) -> None:
    """Every ``actor-config`` verb falls back to TASKQ_PG_DSN_POOLED with
    pooler-safe statement cache kwargs when direct/base DSNs are unset."""
    from types import SimpleNamespace

    calls: list[dict[str, Any]] = []
    matching_row = ActorConfigRow(
        actor="diff_actor",
        max_concurrent=4,
        max_pending=100,
        queue="critical",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )

    class _Conn:
        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_connect(dsn: str, **kwargs: Any) -> _Conn:
        calls.append({"dsn": dsn, **kwargs})
        return _Conn()

    async def _fake_list(*_args: Any, **_kwargs: Any) -> list[ActorConfigRow]:
        return [matching_row]

    async def _fake_get(*_args: Any, **_kwargs: Any) -> ActorConfigRow:
        return matching_row

    async def _fake_set(*_args: Any, **_kwargs: Any) -> ActorConfigRow:
        return matching_row

    async def _fake_deregister(*_args: Any, **_kwargs: Any) -> Any:
        return SimpleNamespace(
            actor="diff_actor",
            actor_config_deleted=True,
            queue="critical",
            jobs_cancelled=0,
            schedules_disabled=0,
            terminal_jobs_remaining=0,
            queue_purged=False,
        )

    async def _fake_move(*_args: Any, **_kwargs: Any) -> ActorQueueMoveResult:
        return _MOVE_RESULT

    monkeypatch.setattr("taskq.cli.asyncpg.connect", _fake_connect)
    monkeypatch.setattr("taskq.cli.list_actor_configs", _fake_list)
    monkeypatch.setattr("taskq.cli.get_actor_config", _fake_get)
    monkeypatch.setattr("taskq.cli.set_actor_config_capacity", _fake_set)
    monkeypatch.setattr("taskq.cli.deregister_actor", _fake_deregister)
    monkeypatch.setattr("taskq.cli.move_actor_queue", _fake_move)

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
