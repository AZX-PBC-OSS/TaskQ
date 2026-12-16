"""The shutdown budget must model the bounded-close tail, not just the phases.

Regression cover for the sizing trap: the settings validator enforces only
``cancellation_grace + cleanup_grace < termination_grace - 5.0``, but the
exit-stack unwind that runs *after* those phases is additive and was invisible.
Against a dead Postgres/Redis the worker can therefore need materially longer
than ``termination_grace_period``, get SIGKILLed mid-unwind, and leave terminal
writes unlanded. The shipped default (90/30/10) covers the modelled worst case,
including the rate-limit cancellation-cleanup tail; custom grace combinations
can still fall short, which is why the shortfall is
surfaced as a startup warning rather than a validation error (an operator may
deliberately run a tighter budget than the dead-backend worst case). This is
the base model; the bootstrap adds declared workflow deps bindings separately.
"""

from __future__ import annotations

import structlog.testing

from taskq._close import (
    CLOSE_TIMEOUT_SECS,
    PUBLISH_DRAIN_TIMEOUT_SECS,
    RATE_LIMIT_CLEANUP_TIMEOUT_SECS,
    isolated_pool_close_timeout,
    worst_case_teardown_tail,
)
from taskq.settings import WorkerSettings


def _settings(**overrides: object) -> WorkerSettings:
    return WorkerSettings.load_from_dict(dict(overrides), validate=False)  # type: ignore[arg-type]  # Why: load_from_dict takes a str-keyed mapping of raw values; overrides are typed loosely for test brevity.


def test_teardown_tail_counts_eight_sequential_closes_plus_publish_drain() -> None:
    """8 sequential bounded closes + the publish drain (base), plus concurrent isolated-pool close
    when ``has_isolated_actors=True``.

    Eight: the three role pools plus the conditional per-slot transaction
    pool (the worst case a worker can present), plus notify_conn,
    redis_client, and the two credential providers a provider-backed
    deployment resolves (pg and redis - each closed once, after every
    resource built through it). Not nine sequential closes: the leader
    connection is closed and nulled by orchestrate_shutdown concurrently
    with the unwind, so the exit stack's own leader guard skips it.
    """
    assert worst_case_teardown_tail() == 8 * CLOSE_TIMEOUT_SECS + PUBLISH_DRAIN_TIMEOUT_SECS
    assert worst_case_teardown_tail() == 42.0
    # Scales with the per-resource bound rather than hard-coding it.
    assert worst_case_teardown_tail(close_timeout=1.0) == 8 * 1.0 + PUBLISH_DRAIN_TIMEOUT_SECS

    # Isolated sync actors add the single concurrent close envelope
    # (max(0, kill_grace) + ISOLATE_CLOSE_HEADROOM_SECS), never truncated to CLOSE_TIMEOUT_SECS.
    assert isolated_pool_close_timeout() == 4.0
    assert isolated_pool_close_timeout(10.0) == 12.0
    assert worst_case_teardown_tail(has_isolated_actors=True) == 46.0
    assert worst_case_teardown_tail(has_isolated_actors=True, isolate_kill_grace=10.0) == 54.0


def test_worst_case_shutdown_is_phases_plus_tail() -> None:
    s = _settings(TASKQ_CANCELLATION_GRACE_PERIOD="30", TASKQ_CLEANUP_GRACE_PERIOD="10")
    assert s.worst_case_shutdown_seconds == (
        30.0 + 10.0 + worst_case_teardown_tail() + RATE_LIMIT_CLEANUP_TIMEOUT_SECS
    )
    assert s.worst_case_shutdown_seconds_for(has_isolated_actors=True) == (
        30.0
        + 10.0
        + worst_case_teardown_tail(
            has_isolated_actors=True, isolate_kill_grace=s.isolate_kill_grace
        )
        + RATE_LIMIT_CLEANUP_TIMEOUT_SECS
    )


def test_taskq_defaults_cover_the_base_modelled_worst_case() -> None:
    """The shipped default must cover the base modelled worst case with headroom.

    The base tail counts the conditional per-slot pool's close, the two
    credential-provider closes, and the 2s publish drain (42s) plus the
    rate-limit cancellation-cleanup tail (5s), putting the base modelled
    worst case at 87s; the 90s default covers it with 3s to spare. Workers
    declaring ``@actor(isolate=True)`` add the isolated-pool close envelope
    (4s at the default 2s kill grace -> 91s) and receive a startup warning
    under the 90s default.
    """
    s = _settings()
    assert (s.termination_grace_period, s.cancellation_grace_period, s.cleanup_grace_period) == (
        90.0,
        30.0,
        10.0,
    )
    # Still passes the documented validator invariant...
    assert s.cancellation_grace_period + s.cleanup_grace_period < s.termination_grace_period - 5.0
    # ...and covers the base worst case (30 + 10 + 42 + 5 = 87.0) with 3s margin.
    assert s.worst_case_shutdown_seconds == 87.0
    assert s.shutdown_budget_is_sufficient is True
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=False) is True
    # Declaration-aware isolated worker budget at default 2s kill grace: 87 + 4 = 91.0.
    assert s.worst_case_shutdown_seconds_for(has_isolated_actors=True) == 91.0
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=True) is False
    raised = _settings(TASKQ_TERMINATION_GRACE_PERIOD="91")
    assert raised.shutdown_budget_is_sufficient is True
    assert raised.shutdown_budget_is_sufficient_for(has_isolated_actors=True) is True


def test_workflow_deps_close_tail_warning_includes_each_declared_app_binding() -> None:
    """Workflow deps releases unwind sequentially before the role pools.
    One hung binding adds a full close timeout to the base model, exceeding
    the 90s default termination grace."""
    from taskq.worker._bootstrap import _emit_workflow_deps_shutdown_budget_warning

    with structlog.testing.capture_logs() as logs:
        _emit_workflow_deps_shutdown_budget_warning(_settings(), 1)
    entry = next(
        log
        for log in logs
        if log["event"] == "workflow-deps-shutdown-budget-exceeds-termination-grace"
    )
    assert entry["workflow_deps_bindings"] == 1
    assert entry["workflow_deps_close_tail_seconds"] == CLOSE_TIMEOUT_SECS
    assert entry["has_isolated_actors"] is False
    assert entry["isolated_pool_close_seconds"] == 0.0
    assert entry["worst_case_seconds"] == 87.0 + CLOSE_TIMEOUT_SECS
    assert entry["termination_grace_period"] == 90.0
    assert "92" in entry["remedy"]

    with structlog.testing.capture_logs() as iso_logs:
        _emit_workflow_deps_shutdown_budget_warning(_settings(), 1, has_isolated_actors=True)
    iso_entry = next(
        log
        for log in iso_logs
        if log["event"] == "workflow-deps-shutdown-budget-exceeds-termination-grace"
    )
    assert iso_entry["has_isolated_actors"] is True
    assert iso_entry["isolated_pool_close_seconds"] == 4.0
    assert iso_entry["worst_case_seconds"] == 91.0 + CLOSE_TIMEOUT_SECS

    with structlog.testing.capture_logs() as no_bindings:
        _emit_workflow_deps_shutdown_budget_warning(_settings(), 0)
    assert no_bindings == []

    with structlog.testing.capture_logs() as sufficient:
        _emit_workflow_deps_shutdown_budget_warning(
            _settings(TASKQ_TERMINATION_GRACE_PERIOD="92"), 1
        )
    assert sufficient == []


def test_sufficient_budget_is_recognised() -> None:
    s = _settings(
        TASKQ_TERMINATION_GRACE_PERIOD="60",
        TASKQ_CANCELLATION_GRACE_PERIOD="30",
        TASKQ_CLEANUP_GRACE_PERIOD="10",
    )
    # The unguarded default: valid, and short of the 87s modelled worst case.
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=False) is False
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=True) is False

    lowered = _settings(TASKQ_CANCELLATION_GRACE_PERIOD="20", TASKQ_CLEANUP_GRACE_PERIOD="5")
    assert lowered.worst_case_shutdown_seconds == 72.0
    assert lowered.shutdown_budget_is_sufficient_for(has_isolated_actors=False) is True
    assert lowered.shutdown_budget_is_sufficient_for(has_isolated_actors=True) is True


# The claim "deps.py bounds the publish drain with this same constant, so the
# model cannot drift from the real teardown" is executed, not grepped, in
# tests/test_worker_deps_teardown.py::test_teardown_bounds_the_publish_drain_by_the_shared_constant:
# that test shrinks the constant to 50ms, hands the real open_worker_deps a
# publish that never lands, and fails if teardown outlives the bound.
# Re-hardcoding `timeout=2.0` fails it with "teardown took 2.01s with the drain
# bound at 0.05s" - the drift this file cares about, measured rather than
# spelled.


def test_no_base_budget_warning_at_default_settings() -> None:
    """The base-model control: shipped defaults are silent unless app-scoped
    deps releases add to the total (the dynamic warning above owns that arm).
    A warning on every default deployment would be noise operators learn to
    ignore."""
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings()
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=False) is True
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    assert [e for e in logs if e["event"] == "shutdown-budget-exceeds-termination-grace"] == []


def test_startup_warning_names_the_numbers_and_the_remedy() -> None:
    """The warning has to be actionable: the shortfall is fixed in the
    orchestrator's pod spec, not in TaskQ, so it must carry the numbers."""
    from taskq.worker._bootstrap import _emit_startup_warnings

    # The unguarded default shape (60s grace, 30/10 phases): valid, and
    # short of the modelled worst case - the exact configuration the
    # warning exists for.
    s = _settings(
        TASKQ_TERMINATION_GRACE_PERIOD="60",
        TASKQ_CANCELLATION_GRACE_PERIOD="30",
        TASKQ_CLEANUP_GRACE_PERIOD="10",
    )
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=False) is False
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    entry = next(log for log in logs if log["event"] == "shutdown-budget-exceeds-termination-grace")
    assert entry["worst_case_seconds"] == 87.0
    assert entry["close_tail_seconds"] == 42.0
    assert entry["has_isolated_actors"] is False
    assert entry["isolated_pool_close_seconds"] == 0.0
    assert entry["rate_limit_cleanup_tail_seconds"] == RATE_LIMIT_CLEANUP_TIMEOUT_SECS
    assert entry["log_level"] == "warning"


def test_startup_warning_fires_for_isolated_actors_at_default_grace() -> None:
    """Registering ``@actor(isolate=True)`` adds the concurrent pool close envelope
    (4s at default 2s kill grace -> 91s) and warns immediately under the 90s default,
    staying quiet once the operator raises ``TASKQ_TERMINATION_GRACE_PERIOD``."""
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings()
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s, has_isolated_actors=True)
    entry = next(log for log in logs if log["event"] == "shutdown-budget-exceeds-termination-grace")
    assert entry["has_isolated_actors"] is True
    assert entry["isolated_pool_close_seconds"] == 4.0
    assert entry["close_tail_seconds"] == 46.0
    assert entry["worst_case_seconds"] == 91.0
    assert "100" in entry["remedy"]

    raised = _settings(TASKQ_TERMINATION_GRACE_PERIOD="100")
    with structlog.testing.capture_logs() as quiet_logs:
        _emit_startup_warnings(raised, has_isolated_actors=True)
    assert [
        e for e in quiet_logs if e["event"] == "shutdown-budget-exceeds-termination-grace"
    ] == []

    # Higher kill grace (10s) is honoured in full (12s close envelope -> 99s total),
    # never truncated to 5s.
    high_grace = _settings(TASKQ_ISOLATE_KILL_GRACE="10.0")
    with structlog.testing.capture_logs() as high_logs:
        _emit_startup_warnings(high_grace, has_isolated_actors=True)
    high_entry = next(
        log for log in high_logs if log["event"] == "shutdown-budget-exceeds-termination-grace"
    )
    assert high_entry["isolated_pool_close_seconds"] == 12.0
    assert high_entry["close_tail_seconds"] == 54.0
    assert high_entry["worst_case_seconds"] == 99.0


def test_startup_warning_remedy_cross_references_the_upgrading_entry() -> None:
    """The warning's remedy points at the upgrading entry for the default change.

    The warning compares settings to settings: the platform's stop grace is
    invisible to the worker, so a deployment that pinned
    ``terminationGracePeriodSeconds`` (or a sibling platform grace) against
    the old 75s default gets no warning of its own. The remedy is the one
    surface that reaches the operator mid-incident, so it must hand them
    the doc entry that names the raise-it-before-upgrading action.
    """
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings(
        TASKQ_TERMINATION_GRACE_PERIOD="60",
        TASKQ_CANCELLATION_GRACE_PERIOD="30",
        TASKQ_CLEANUP_GRACE_PERIOD="10",
    )
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=False) is False
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    entry = next(log for log in logs if log["event"] == "shutdown-budget-exceeds-termination-grace")
    assert "docs/guides/upgrading/behavior-changes.md" in entry["remedy"]
    assert "75s" in entry["remedy"]


# ── The release hold's exit tail and the lease-vs-park arithmetic ──────


def test_release_exit_tail_composes_the_three_canonical_terms() -> None:
    """deadline check margin (dump interval) + bounded flush (2s) + slack (1s).

    The exit tail is what a release hold pads its remaining share with, so
    its terms are pinned against the canonical constants: a drift here
    either under-covers a released row (tail shrinks below the real trip
    lag) or silently inflates every held release's latency.
    """
    from taskq.constants import (
        RELEASE_EXIT_TAIL_SLACK_SECS,
        WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS,
    )

    s = _settings()
    assert s.release_exit_tail_seconds == (
        s.watchdog_dump_interval
        + WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS
        + RELEASE_EXIT_TAIL_SLACK_SECS
    )
    assert s.release_exit_tail_seconds == 8.0  # 5.0 dump + 2.0 flush + 1.0 slack


def test_release_park_lease_cap_arithmetic_at_the_defaults() -> None:
    """cap = lock_lease - heartbeat - terminal-write budget; bound = the rest.

    At the shipped defaults the two bounds meet (60s lease covers the
    90/30/10 budget with the 45s cap level with the 45s bound), so the
    park runs its full remaining budget and the lease-cap warning stays
    silent.
    """
    from taskq.constants import TERMINAL_WRITE_BUDGET_SECS

    s = _settings()
    assert (
        s.release_park_lease_cap == s.lock_lease - s.heartbeat_interval - TERMINAL_WRITE_BUDGET_SECS
    )
    assert s.release_park_lease_cap == 45.0  # 60 - 10 - 5
    assert s.release_park_budget_bound == (
        s.termination_grace_period
        - s.cancellation_grace_period
        - s.cleanup_grace_period
        - TERMINAL_WRITE_BUDGET_SECS
    )
    assert s.release_park_budget_bound == 45.0  # 90 - 30 - 10 - 5
    assert s.release_park_lease_cap >= s.release_park_budget_bound


def test_release_park_lease_capped_warning_names_the_arithmetic() -> None:
    """The lease-cap warning fires exactly when the cap binds before the
    budget bound, with both numbers and the raise-the-lease remedy.

    The 120/30/10/60 shape is the one the review constructed: under an
    uncapped park its lease expires mid-park (a single failed RELEASING
    write away from a double-run). The cap makes it safe by construction,
    and the warning says the trade being made instead of staying quiet
    about a 45s park where the budget promised 75s.
    """
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings(
        TASKQ_TERMINATION_GRACE_PERIOD="120",
        TASKQ_CANCELLATION_GRACE_PERIOD="30",
        TASKQ_CLEANUP_GRACE_PERIOD="10",
        TASKQ_LOCK_LEASE="60",
    )
    assert s.release_park_lease_cap == 45.0
    assert s.release_park_budget_bound == 75.0
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    entry = next(log for log in logs if log["event"] == "release-park-lease-capped")
    assert entry["log_level"] == "warning"
    assert entry["park_lease_cap_seconds"] == 45.0
    assert entry["park_budget_bound_seconds"] == 75.0
    assert "TASKQ_LOCK_LEASE" in entry["remedy"]


def test_release_park_lease_capped_warning_is_silent_at_the_defaults() -> None:
    """The control: the shipped defaults run the full-budget park."""
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings()
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    assert [e for e in logs if e["event"] == "release-park-lease-capped"] == []


def test_disown_floor_warning_fires_at_the_defaults_with_the_arithmetic() -> None:
    """The disown residue: 68 needed, 60 shipped: surfaced, not enforced.

    The double-write-failure shape (the RELEASING write and the consumer's
    both failing) leaves the row to lease expiry, and the earliest reclaim
    (last heartbeat + lease) must stay behind the deadline trip + exit
    tail where an outlived actor dies. At the defaults that demands 68
    against the shipped 60: a ~8s residue surfaced rather than
    hard-failed (the default would not load) or closed by changing the
    arithmetic (a sizing judgment call).
    """
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings()
    assert s.release_disown_lease_floor == (
        s.termination_grace_period
        - s.cancellation_grace_period
        - s.cleanup_grace_period
        + s.heartbeat_interval
        + s.release_exit_tail_seconds
    )
    assert s.release_disown_lease_floor == 68.0  # 90 - 30 - 10 + 10 + 8
    assert s.lock_lease < s.release_disown_lease_floor  # 60 < 68: the residue is real

    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    entry = next(log for log in logs if log["event"] == "lock-lease-below-disown-exit-floor")
    assert entry["log_level"] == "warning"
    assert entry["disown_floor"] == 68.0
    assert entry["residue_seconds"] == 8.0
    assert entry["exit_tail_seconds"] == 8.0
    assert "TASKQ_LOCK_LEASE" in entry["remedy"]


def test_disown_floor_warning_is_quiet_once_the_lease_covers_it() -> None:
    """Raise the lease to the floor and the residue warning goes away."""
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings(TASKQ_LOCK_LEASE="70")
    assert s.lock_lease >= s.release_disown_lease_floor
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    assert [e for e in logs if e["event"] == "lock-lease-below-disown-exit-floor"] == []


def test_disown_floor_warning_fires_without_the_watchdog() -> None:
    """The pin (#313's aggravator): the warning must not be gated on the
    watchdog.

    The double-failure residue exists whether or not the watchdog is
    armed - the lease arithmetic does not read the flag - and an operator
    running without it is exactly the config where the residue matters
    most: there is no deadline trip to bound an outlived actor at all,
    so the leader's reclaim sweep is the only exit and the floor is the
    only thing keeping the reclaim behind the process's true exit.
    Gating the warning on ``watchdog_enabled`` alone boots this
    config silent.
    """
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings(TASKQ_WATCHDOG_ENABLED="false")
    assert s.watchdog_enabled is False
    assert s.lock_lease < s.release_disown_lease_floor  # 60 < 68: the residue is real

    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    entry = next(log for log in logs if log["event"] == "lock-lease-below-disown-exit-floor")
    assert entry["log_level"] == "warning"
    assert entry["disown_floor"] == 68.0
    assert entry["residue_seconds"] == 8.0
    assert "TASKQ_LOCK_LEASE" in entry["remedy"]
    # The watchdog clause of the remedy is the conditional half: without
    # the watchdog there is no deadline trip, so the remedy must not
    # promise one.
    assert "deadline trip" not in entry["remedy"], (
        "a watchdog-disabled deployment must not be told the reclaim is "
        "safe because the watchdog's deadline trip kills the actor - there "
        "is no watchdog to kill it"
    )


def test_disown_floor_warning_is_quiet_without_the_watchdog_once_the_lease_covers_it() -> None:
    """The floor-respected control on the other side of the gate: raising
    the lease silences the warning with the watchdog off too."""
    from taskq.worker._bootstrap import _emit_startup_warnings

    s = _settings(TASKQ_WATCHDOG_ENABLED="false", TASKQ_LOCK_LEASE="70")
    assert s.lock_lease >= s.release_disown_lease_floor
    with structlog.testing.capture_logs() as logs:
        _emit_startup_warnings(s)
    assert [e for e in logs if e["event"] == "lock-lease-below-disown-exit-floor"] == []


def test_worst_case_shutdown_models_cancellation_cleanup_tail() -> None:
    """Worst-case shutdown accounts for additive rate-limit cancellation cleanup.

    An in-flight rate-limit admission or release can be cancelled during
    shutdown outside the registered-job grace phases; the modelled worst-case
    shutdown must cover that bounded cleanup budget beyond the 8 resource
    closes and publish drain, and shipped defaults must cover the total.
    """
    from importlib import import_module

    registry_module = import_module("taskq.ratelimit.registry")
    cleanup_budget: float = registry_module._CANCELLATION_CLEANUP_TIMEOUT_SECS
    s = _settings()
    base_without_cancellation_cleanup = (
        s.cancellation_grace_period
        + s.cleanup_grace_period
        + 8 * CLOSE_TIMEOUT_SECS
        + PUBLISH_DRAIN_TIMEOUT_SECS
    )
    assert s.worst_case_shutdown_seconds >= base_without_cancellation_cleanup + cleanup_budget
    assert s.shutdown_budget_is_sufficient is True
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=False) is True
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=True) is False
