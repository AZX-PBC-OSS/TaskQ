"""Shared production budget and guard for state-asserting heartbeat tests.

A state-asserting call on ``deps.heartbeat_pool`` (``heartbeat_jobs``,
``extend_reservation_leases``, a one-shot sweep) runs unguarded, so asyncpg
charges its cold statement preparation against ``command_timeout``. The
integration factory's 0.1s blitz default is for timing and chaos loops that
tolerate failed beats; a test that asserts final state on that pool must run
on the production budget defined here instead.
"""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

from taskq.worker.deps import WorkerDeps

#: Production heartbeat command timeout for state-asserting integration tests.
STATE_HEARTBEAT_COMMAND_TIMEOUT_S: Final[float] = 2.0

#: Lock lease paired with ``STATE_HEARTBEAT_COMMAND_TIMEOUT_S`` at the
#: integration factory's 0.5s heartbeat interval and default 3-failure isolate
#: threshold: meets the settings cascade floor
#: ``max(0.5, 2.0) + 4 * (0.5 + 2.0) = 12.0``.
STATE_HEARTBEAT_LOCK_LEASE_S: Final[float] = 12.0

#: Immutable override mapping accepted by ``make_integration_settings``,
#: ``pg_backend_on_throwaway_schema``, and ``_open_pg_backend_on_schema``.
STATE_HEARTBEAT_SETTINGS_OVERRIDES: Final[Mapping[str, str]] = MappingProxyType(
    {
        "HEARTBEAT_COMMAND_TIMEOUT": str(STATE_HEARTBEAT_COMMAND_TIMEOUT_S),
        "LOCK_LEASE": str(STATE_HEARTBEAT_LOCK_LEASE_S),
    }
)

#: Floor a state-asserting heartbeat test's command timeout must meet.
MIN_STATE_HEARTBEAT_COMMAND_TIMEOUT_S: Final[float] = 1.0


def assert_state_heartbeat_budget(deps: WorkerDeps) -> None:
    """Fail a state-asserting heartbeat test whose fixture inherited the blitz budget."""
    timeout_s = deps.settings.heartbeat_command_timeout
    assert timeout_s >= MIN_STATE_HEARTBEAT_COMMAND_TIMEOUT_S, (
        "state-asserting heartbeat tests must not inherit the blitz "
        f"heartbeat_command_timeout ({timeout_s!r}s < "
        f"{MIN_STATE_HEARTBEAT_COMMAND_TIMEOUT_S}s)"
    )
