"""Shared guard for state-asserting heartbeat tests: keep them off the blitz budget.

A state-asserting call on ``deps.heartbeat_pool`` (``heartbeat_jobs``,
``extend_reservation_leases``, a one-shot sweep) runs unguarded, so asyncpg
charges its cold statement preparation against ``command_timeout``. The
integration factory's 0.1s blitz default is for timing and chaos loops that
tolerate failed beats; a test that asserts final state on that pool must run
on the production budget instead (see the ``2.0``/``12.0`` override pattern).
"""

from taskq.worker.deps import WorkerDeps

#: Floor a state-asserting heartbeat test's command timeout must meet.
MIN_STATE_HEARTBEAT_COMMAND_TIMEOUT_S = 1.0


def assert_state_heartbeat_budget(deps: WorkerDeps) -> None:
    """Fail a state-asserting heartbeat test whose fixture inherited the blitz budget."""
    timeout_s = deps.settings.heartbeat_command_timeout
    assert timeout_s >= MIN_STATE_HEARTBEAT_COMMAND_TIMEOUT_S, (
        "state-asserting heartbeat tests must not inherit the blitz "
        f"heartbeat_command_timeout ({timeout_s!r}s < "
        f"{MIN_STATE_HEARTBEAT_COMMAND_TIMEOUT_S}s)"
    )
