"""`taskq actor-config diff` must exit non-zero when gate-failing drift is present.

The command's own output names queue mismatches as "assignment drift" (the
two routing halves disagree: boot adopts the stored queue and cron fires
follow it while producers enqueue by their own literal) and metadata
mismatches as startup-blocking (the next worker boot raises
ActorConfigDriftList) - exactly the states a CI gate exists to catch. A
diff that detects drift, prints that it fails the gate, and then exits 0
reports failure as success to the shell; the exit code is the contract a
CI pipeline can gate on.
"""

from collections.abc import Mapping
from typing import Any

import pytest
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq.actor import ActorRef, actor
from taskq.actor_config_ops import ActorConfigRow
from taskq.cli import app
from taskq.testing.assertions import plain_cli_output

runner = CliRunner()


class _Payload(BaseModel):
    value: int


@actor(name="drift_actor", queue="new_tier")
async def _drift_actor(payload: _Payload) -> None: ...


@actor(name="code_omitted_actor", queue="default", capacity_owner="code")
async def _code_omitted_actor(payload: _Payload) -> None: ...


@actor(name="code_explicit_none_actor", queue="default", max_pending=None, capacity_owner="code")
async def _code_explicit_none_actor(payload: _Payload) -> None: ...


@actor(name="numeric_flag_actor", queue="default", metadata={"enabled": 1})
async def _numeric_flag_actor(payload: _Payload) -> None: ...


@actor(name="tuple_tags_actor", queue="default", metadata={"tags": ("critical", "billing")})
async def _tuple_tags_actor(payload: _Payload) -> None: ...


_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {"drift_actor": _drift_actor}
_REGISTRY_PATH = "tests.test_cli_actor_config_diff_exit_code:_REGISTRY"
_OWNERSHIP_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {
    "code_omitted_actor": _code_omitted_actor,
    "code_explicit_none_actor": _code_explicit_none_actor,
}
_OWNERSHIP_REGISTRY_PATH = "tests.test_cli_actor_config_diff_exit_code:_OWNERSHIP_REGISTRY"
_NUMERIC_FLAG_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {
    "numeric_flag_actor": _numeric_flag_actor,
}
_NUMERIC_FLAG_REGISTRY_PATH = "tests.test_cli_actor_config_diff_exit_code:_NUMERIC_FLAG_REGISTRY"
_TUPLE_TAGS_REGISTRY: Mapping[str, ActorRef[Any, Any]] = {
    "tuple_tags_actor": _tuple_tags_actor,
}
_TUPLE_TAGS_REGISTRY_PATH = "tests.test_cli_actor_config_diff_exit_code:_TUPLE_TAGS_REGISTRY"


def _patch_db(monkeypatch: pytest.MonkeyPatch, rows: list[ActorConfigRow]) -> None:
    """Fake asyncpg.connect + list_actor_configs at the taskq.cli boundary."""

    class _FakeConn:
        async def close(self) -> None: ...

    async def fake_connect(dsn: str, **_kwargs: object) -> Any:
        return _FakeConn()

    async def fake_list(conn: Any, **kwargs: Any) -> list[ActorConfigRow]:
        return rows

    monkeypatch.setattr("taskq.cli.asyncpg.connect", fake_connect)
    monkeypatch.setattr("taskq.cli.list_actor_configs", fake_list)


def test_diff_exits_nonzero_on_queue_assignment_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stored row whose queue disagrees with the code literal leaves the
    fleet's two routing halves in disagreement - cron fires follow the
    stored queue, producers follow their literal - so the diff must not
    report success even though boot itself adopts the stored assignment."""
    drifted = ActorConfigRow(
        actor="drift_actor",
        max_concurrent=None,
        max_pending=None,
        queue="old_tier",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, [drifted])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])

    assert "MISMATCH" in plain_cli_output(result.output)
    assert result.exit_code != 0


def test_diff_exits_zero_when_stored_rows_match_code(monkeypatch: pytest.MonkeyPatch) -> None:
    """No drift - the command genuinely has nothing to report - exits 0."""
    matching = ActorConfigRow(
        actor="drift_actor",
        max_concurrent=None,
        max_pending=None,
        queue="new_tier",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, [matching])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])

    assert "MISMATCH" not in plain_cli_output(result.output)
    assert result.exit_code == 0


@pytest.mark.parametrize("mode", ["literal", "stored"])
def test_diff_exits_zero_on_actor_defaults_only_drift(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """A stored ``default_priority`` / ``actor_tags`` that differs from the
    declaration is code-owned: worker startup converges both columns on every
    boot (logging ``actor-config-defaults-change``), so it is reportable drift,
    never gate-failing. A gate that fired on it would fail a rollout that
    starts cleanly, and would keep failing until the next boot.
    """
    monkeypatch.setenv("TASKQ_ACTOR_DEFAULTS", mode)
    defaults_drifted = ActorConfigRow(
        actor="drift_actor",
        max_concurrent=None,
        max_pending=None,
        queue="new_tier",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
        default_priority=3,
        actor_tags=("billing",),
    )
    _patch_db(monkeypatch, [defaults_drifted])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])

    out = plain_cli_output(result.output)
    # The drift must be visibly reported with both client and fire effective
    # scopes, and the mode header must match TASKQ_ACTOR_DEFAULTS.
    assert (
        f"actor_defaults={mode} (from TASKQ_ACTOR_DEFAULTS; client enqueues only; "
        "server-side fires always prefer non-NULL stored)"
    ) in out
    assert "stored=3" in out
    assert "stored=('billing',)" in out
    expected_client = "client=3 (stored)" if mode == "stored" else "client=0 (literal)"
    assert f"{expected_client} fire=3 (stored)" in out
    expected_tags_client = (
        "client=('billing',) (stored)" if mode == "stored" else "client=() (literal)"
    )
    assert f"{expected_tags_client} fire=('billing',) (stored)" in out
    assert "MISMATCH" not in out
    assert result.exit_code == 0


def test_diff_exits_nonzero_when_registry_actor_has_no_stored_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A registry actor with no stored row is blocked at dispatch, not boot:
    the next worker startup seeds the row and boots fine, but until then the
    dispatch capacity gate never selects the actor. Blocking dispatch is
    blocking - the diff must fail the run."""
    _patch_db(monkeypatch, [])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])

    assert "DOES NOT DISPATCH" in plain_cli_output(result.output)
    assert result.exit_code != 0


def test_diff_exits_nonzero_on_metadata_only_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Metadata drift alone is startup-blocking: the next worker startup
    raises ActorConfigDriftList on it (metadata has no operator move
    surface, so any mismatch is a bug), so the gate must not pass a run
    whose only divergence is metadata."""
    metadata_drifted = ActorConfigRow(
        actor="drift_actor",
        max_concurrent=None,
        max_pending=None,
        queue="new_tier",
        result_ttl=None,
        metadata={"team": "ops"},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, [metadata_drifted])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])

    assert "MISMATCH" in plain_cli_output(result.output)
    assert result.exit_code != 0


def test_diff_exits_zero_on_capacity_only_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stored capacity override is operator-owned by design - stored wins,
    startup logs it at info and boots. Reportable drift, not blocking drift:
    a CI gate that fired on every legitimate operator override would be a
    failure-that-looks-like-a-failure until it got ignored."""
    capacity_overridden = ActorConfigRow(
        actor="drift_actor",
        max_concurrent=1,
        max_pending=500,
        queue="new_tier",
        result_ttl=3600.0,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, [capacity_overridden])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])

    # The drift must be visibly reported - exit 0 is only meaningful if
    # the command actually compared the stored row (otherwise the pass
    # is vacuous).
    assert "max_concurrent" in plain_cli_output(result.output)
    assert "stored=1" in plain_cli_output(result.output)
    assert "MISMATCH" not in plain_cli_output(result.output)
    assert result.exit_code == 0


def test_diff_exits_zero_for_leftover_stored_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stored row whose actor is no longer registered is stale but inert -
    it only serves already-queued jobs and blocks neither dispatch nor
    boot, so it must not fail the gate."""
    matching = ActorConfigRow(
        actor="drift_actor",
        max_concurrent=None,
        max_pending=None,
        queue="new_tier",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    leftover = ActorConfigRow(
        actor="ghost_actor",
        max_concurrent=None,
        max_pending=None,
        queue="old_tier",
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, [matching, leftover])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _REGISTRY_PATH])

    assert "leftover row" in plain_cli_output(result.output)
    assert result.exit_code == 0


def test_diff_distinguishes_omitted_max_pending_from_explicit_none_and_shows_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under capacity_owner='code', omitted max_pending preserves a stored cap
    while explicit max_pending=None clears it to SQL NULL. Diff output must
    render those two declarations distinctly and report capacity_owner."""
    stored_rows = [
        ActorConfigRow(
            actor="code_omitted_actor",
            max_concurrent=4,
            max_pending=250,
            queue="default",
            result_ttl=None,
            metadata={},
            updated_at="2026-01-01 00:00:00+00",
        ),
        ActorConfigRow(
            actor="code_explicit_none_actor",
            max_concurrent=4,
            max_pending=250,
            queue="default",
            result_ttl=None,
            metadata={},
            updated_at="2026-01-01 00:00:00+00",
        ),
    ]
    _patch_db(monkeypatch, stored_rows)

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _OWNERSHIP_REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    out = plain_cli_output(result.output)

    explicit_section, omitted_section = out.split("code_omitted_actor:")
    assert "code_explicit_none_actor:" in explicit_section
    assert "capacity_owner code" in explicit_section
    assert "max_pending literal=None stored=250 effective=250 (stored)" in explicit_section
    assert "capacity_owner code" in omitted_section
    assert "max_pending literal=<unset> stored=250 effective=250 (stored)" in omitted_section

    # Unseeded registry actors also distinguish omitted (<unset>) vs explicit None
    # while keeping runtime fallback effective=None (literal).
    _patch_db(monkeypatch, [])
    unseeded = runner.invoke(app, ["actor-config", "diff", "--actors", _OWNERSHIP_REGISTRY_PATH])
    assert unseeded.exit_code != 0
    unseeded_out = plain_cli_output(unseeded.output)
    unseeded_explicit, unseeded_omitted = unseeded_out.split("code_omitted_actor:")
    assert "capacity_owner code" in unseeded_explicit
    assert "max_pending literal=None effective=None (literal)" in unseeded_explicit
    assert "capacity_owner code" in unseeded_omitted
    assert "max_pending literal=<unset> effective=None (literal)" in unseeded_omitted


def test_diff_exits_nonzero_when_metadata_differs_between_int_and_bool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """JSONB distinguishes numbers from booleans even though Python has 1 == True.

    Boot refuses this mismatch with ActorConfigDriftList, so the CLI gate must
    exit non-zero rather than approving a rollout that will fail to start.
    """
    stored = ActorConfigRow(
        actor="numeric_flag_actor",
        max_concurrent=None,
        max_pending=None,
        queue="default",
        result_ttl=None,
        metadata={"enabled": True},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, [stored])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _NUMERIC_FLAG_REGISTRY_PATH])

    assert "MISMATCH" in plain_cli_output(result.output)
    assert result.exit_code == 1


def test_diff_exits_zero_when_metadata_tuple_matches_stored_json_array(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Declared tuples serialize to JSON arrays in jsonb and boot cleanly.

    The CLI gate must normalize declared metadata the same way worker startup
    does so it does not block a valid rollout with a false mismatch.
    """
    stored = ActorConfigRow(
        actor="tuple_tags_actor",
        max_concurrent=None,
        max_pending=None,
        queue="default",
        result_ttl=None,
        metadata={"tags": ["critical", "billing"]},
        updated_at="2026-01-01 00:00:00+00",
    )
    _patch_db(monkeypatch, [stored])

    result = runner.invoke(app, ["actor-config", "diff", "--actors", _TUPLE_TAGS_REGISTRY_PATH])

    assert "MISMATCH" not in plain_cli_output(result.output)
    assert result.exit_code == 0
