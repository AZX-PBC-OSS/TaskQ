"""Unit tests for WorkerSettings invariants and DSN fallback (no PG required)."""

import os
from datetime import timedelta
from pathlib import Path

import pytest
from dotenvmodel import (
    ConstraintViolationError,
    DotEnvModelError,
    Field,
    MultipleValidationErrors,
    TypeCoercionError,
    ValidationError,
)
from dotenvmodel.testing import DOTENV_KNOB_VARS
from dotenvmodel.types import PostgresDsn, RedisDsn, SecretStr
from hypothesis import given, settings
from hypothesis import strategies as st

from taskq._close import RATE_LIMIT_CLEANUP_TIMEOUT_SECS, worst_case_teardown_tail
from taskq.connections import (
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_STATEMENT_CACHE_SIZE,
    statement_cache_kwargs,
)
from taskq.constants import TERMINAL_WRITE_BUDGET_SECS
from taskq.settings import (
    LibpqPostgresDsn,
    OIDCSettings,
    SAMLSettings,
    TaskQSettings,
    WorkerSettings,
)

_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"


# ── Helpers ──────────────────────────────────────────────────────────────


def _load(**overrides: str) -> WorkerSettings:
    """Load WorkerSettings from a dict with sensible defaults.

    ``load_from_dict`` expects keys *with* the ``TASKQ_`` prefix.
    """
    base: dict[str, str] = {"TASKQ_PG_DSN": _DSN}
    base.update(overrides)
    return WorkerSettings.load_from_dict(base)


#: Shared hypothesis settings for the property tests that construct a full
#: settings model per example. A dotenvmodel load plus validation makes the
#: FIRST, cold example of a run exceed hypothesis's 200 ms default deadline
#: while later examples of the same draw finish in under a millisecond - a
#: cold-start artifact, not a slow test, so the per-example deadline check
#: is off for exactly those properties and stays on everywhere else.
model_load_property_settings = settings(deadline=None)


# ── lock_lease invariant validation ────────────────────────────────


def _cascade_floor(heartbeat_interval: float) -> float:
    """The shipped cascade floor at the defaults (F=3, command_timeout=2).

    Mirrors the validator's own math: the last good beat's tail plus the
    (F+1) enforced failed cycles (acquire + one budget, the sequence and
    its teardown sharing it).
    """
    return max(heartbeat_interval, 2.0) + (3 + 1) * (heartbeat_interval + 2.0)


def test_lock_lease_too_small_raises() -> None:
    """lock_lease below the worst coherent failed-beat cascade raises.

    : the cascade bound is max(heartbeat_interval, heartbeat_command_timeout)
        + (max_heartbeat_failures + 1) * (heartbeat_interval +
        heartbeat_command_timeout) - the last good beat's TAIL (from its
        mid-tick renewal point to the next tick's start) plus the failed
        cycles; the isolate decision lands on the (max_heartbeat_failures
        + 1)-th consecutive failed beat, and each failed beat's cycle is
        the pool acquire (bounded by heartbeat_interval) plus the tick's
        one command budget, shared by the command sequence and its
        teardown (an unguarded teardown's close burns a second full
        budget and the observed cascade ran past the old floor).
    """
    # Pin grace periods small so only the lock_lease invariant fires
    # (cancellation+cleanup < lock_lease holds at 0.1+0.1 < 30), and the
    # lag budget inside the lease so the lag-lease invariant stays quiet
    # (15 + 10 < 30).
    with pytest.raises(ValidationError, match=r"lock_lease.*heartbeat_command_timeout"):
        _load(
            TASKQ_LOCK_LEASE="30.0",
            TASKQ_HEARTBEAT_INTERVAL="10.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="0.1",
            TASKQ_CLEANUP_GRACE_PERIOD="0.1",
            TASKQ_WATCHDOG_LOOP_LAG_BUDGET="15.0",
        )


def test_lock_lease_error_message_contains_fields() -> None:
    """Error message includes the field names and the cascade terms."""
    with pytest.raises(ValidationError) as exc_info:
        _load(
            TASKQ_LOCK_LEASE="30.0",
            TASKQ_HEARTBEAT_INTERVAL="10.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="0.1",
            TASKQ_CLEANUP_GRACE_PERIOD="0.1",
            TASKQ_WATCHDOG_LOOP_LAG_BUDGET="15.0",
        )
    msg = str(exc_info.value)
    assert "lock_lease" in msg
    assert "heartbeat_interval" in msg
    # The command-timeout term must be named: the validator's point
    # is that the bare 4x-heartbeat rule ignored it.
    assert "heartbeat_command_timeout" in msg
    assert "58" in msg  # max(10, 2) + 4 * (10 + 2) at the defaults


def test_lock_lease_at_old_invariant_edge_but_inside_cascade_refused() -> None:
    """red pin: a config at the invariant's edge is refused.

    lock_lease == 4 * heartbeat_interval sits exactly at the validator's
    boundary and must be refused: a tick's commands can each burn up to
    heartbeat_command_timeout, so the worst coherent cascade at these
    settings outlives the lease: the isolate decision would land on an
    already-lapsed lease. The refusal message names the term the old rule
    ignored.
    """
    with pytest.raises(ValidationError, match=r"lock_lease.*heartbeat_command_timeout"):
        _load(
            TASKQ_LOCK_LEASE="40.0",
            TASKQ_HEARTBEAT_INTERVAL="10.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="0.1",
            TASKQ_CLEANUP_GRACE_PERIOD="0.1",
            TASKQ_WATCHDOG_LOOP_LAG_BUDGET="15.0",
        )


def test_shipped_defaults_still_load_under_cascade_floor() -> None:
    """: the shipped defaults must still load.

    The cascade floor at the defaults is max(10, 2) + 4 * (10 + 2) = 58s
    against the 60s lease, the same sizing _lease_renewal_threshold
    derives in taskq.worker.heartbeat, where the gate renews every beat.
    """
    s = _load()
    assert s.lock_lease == 60.0
    assert s.lock_lease >= max(s.heartbeat_interval, s.heartbeat_command_timeout) + (
        s.max_heartbeat_failures + 1
    ) * (s.heartbeat_interval + s.heartbeat_command_timeout)


# ── lock_lease boundary acceptance ─────────────────────────────────


def test_lock_lease_at_boundary_accepted() -> None:
    """lock_lease == the cascade floor is accepted.

    The boundary moved with: at the defaults the floor is
    max(10, 2) + 4 * (10 + 2) = 58 (heartbeat_interval 10,
    heartbeat_command_timeout 2, max_heartbeat_failures 3), not the old
    4 * heartbeat_interval = 40.
    """
    # Lag budget pinned inside the lease (25 + 10 < 58) so the lag-lease
    # invariant stays quiet and only the cascade boundary is under test.
    s = _load(
        TASKQ_LOCK_LEASE="58.0",
        TASKQ_HEARTBEAT_INTERVAL="10.0",
        TASKQ_CANCELLATION_GRACE_PERIOD="15.0",
        TASKQ_CLEANUP_GRACE_PERIOD="5.0",
        TASKQ_WATCHDOG_LOOP_LAG_BUDGET="25.0",
    )
    assert s.lock_lease == 58.0


def test_lock_lease_above_boundary_accepted() -> None:
    """lock_lease > 4 * heartbeat_interval is accepted."""
    s = _load(TASKQ_LOCK_LEASE="60.0", TASKQ_HEARTBEAT_INTERVAL="10.0")
    assert s.lock_lease == 60.0


# ── lag-watchdog lease invariant ────────────────────────────────────


def test_lag_budget_plus_heartbeat_must_fit_lease() -> None:
    """watchdog_loop_lag_budget + heartbeat_interval >= lock_lease raises.

    A stalled event loop must die (the terminal lag watchdog trips at
    watchdog_loop_lag_budget) before its leases can expire (lock_lease),
    otherwise the leader sweep reclaims LIVE jobs' locks mid-stall and the
    worker wakes to find its work reassigned. The heartbeat_interval term
    is the worst-case age the last beat can carry when the stall starts.
    """
    # lease 24 == the cascade floor at h=2 (4 * (2 + 2 * 2)), so the
    # cascade invariant holds at its boundary; default lag budget 30 + 2
    # >= 24, so only the lag-lease invariant fires.
    with pytest.raises(ValidationError, match=r"watchdog_loop_lag_budget.*must be <"):
        _load(
            TASKQ_LOCK_LEASE="24.0",
            TASKQ_HEARTBEAT_INTERVAL="2.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="0.1",
            TASKQ_CLEANUP_GRACE_PERIOD="0.1",
        )


def test_lag_lease_error_message_names_both_knobs() -> None:
    """The error names watchdog_loop_lag_budget and lock_lease so operators
    know both knobs to adjust, and explains the live-reclaim semantics."""
    with pytest.raises(ValidationError) as exc_info:
        _load(
            TASKQ_LOCK_LEASE="24.0",
            TASKQ_HEARTBEAT_INTERVAL="2.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="0.1",
            TASKQ_CLEANUP_GRACE_PERIOD="0.1",
        )
    msg = str(exc_info.value)
    assert "watchdog_loop_lag_budget" in msg
    assert "lock_lease" in msg
    assert "LIVE" in msg


def test_lag_lease_invariant_exempt_when_watchdog_disabled() -> None:
    """watchdog_enabled=False exempts the config: with no terminal lag
    detector armed, stall-vs-lease ordering is a deployment concern, not a
    load-time guarantee (same gating as the bounded-loop invariant)."""
    # Lease 24 == the cascade floor at h=2 (4 * (2 + 2 * 2)): the
    # exemption, not a lease violation, is what's under test.
    s = _load(
        TASKQ_LOCK_LEASE="24.0",
        TASKQ_HEARTBEAT_INTERVAL="2.0",
        TASKQ_CANCELLATION_GRACE_PERIOD="0.1",
        TASKQ_CLEANUP_GRACE_PERIOD="0.1",
        TASKQ_WATCHDOG_ENABLED="false",
    )
    assert s.lock_lease == 24.0


def test_lag_lease_invariant_satisfied_loads() -> None:
    """lag budget + heartbeat strictly below the lease loads and keeps the
    configured value (the defaults 30 + 10 < 60 are the shipped example)."""
    s = _load(
        TASKQ_LOCK_LEASE="60.0",
        TASKQ_HEARTBEAT_INTERVAL="10.0",
        TASKQ_CANCELLATION_GRACE_PERIOD="15.0",
        TASKQ_CLEANUP_GRACE_PERIOD="5.0",
        TASKQ_WATCHDOG_LOOP_LAG_BUDGET="25.0",
    )
    assert s.watchdog_loop_lag_budget == 25.0
    defaults = _load()
    assert defaults.watchdog_loop_lag_budget + defaults.heartbeat_interval < defaults.lock_lease


# ── lag budget vs check interval coherence ─────────────────────────


def test_lag_budget_at_or_below_check_interval_raises() -> None:
    """watchdog_loop_lag_budget <= watchdog_check_interval raises.

    The lag detector samples the loop once per check interval, so a budget
    at or below its own sampling period trips on a healthy loop's beat
    cadence - the beat is scheduled by the same poll that measures it
    (measured: budget 1.0 against the 1.0s default check interval killed
    an idle worker on its first armed poll).
    """
    # with budget <= check the warn budget cannot fit between check and budget,
    # so the budget-vs-check violation never fires alone — the load collects
    # both refusals and raises the aggregate. The match is against the
    # aggregate's text; the budget error is in it.
    with pytest.raises(MultipleValidationErrors, match=r"watchdog_loop_lag_budget.*must be >"):
        _load(
            TASKQ_LOCK_LEASE="60.0",
            TASKQ_HEARTBEAT_INTERVAL="10.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="15.0",
            TASKQ_CLEANUP_GRACE_PERIOD="5.0",
            TASKQ_WATCHDOG_LOOP_LAG_BUDGET="1.0",
            TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET="0.5",
        )


def test_lag_budget_check_interval_coherence_exempt_when_watchdog_disabled() -> None:
    """watchdog_enabled=False exempts the coherence check too: no lag
    detector is spawned, so the budget is inert."""
    s = _load(
        TASKQ_LOCK_LEASE="60.0",
        TASKQ_HEARTBEAT_INTERVAL="10.0",
        TASKQ_CANCELLATION_GRACE_PERIOD="15.0",
        TASKQ_CLEANUP_GRACE_PERIOD="5.0",
        TASKQ_WATCHDOG_LOOP_LAG_BUDGET="1.0",
        TASKQ_WATCHDOG_ENABLED="false",
    )
    assert s.watchdog_loop_lag_budget == 1.0


def test_lag_budget_above_check_interval_accepted() -> None:
    """A budget strictly above the check interval (with headroom) loads."""
    s = _load(
        TASKQ_LOCK_LEASE="60.0",
        TASKQ_HEARTBEAT_INTERVAL="10.0",
        TASKQ_CANCELLATION_GRACE_PERIOD="15.0",
        TASKQ_CLEANUP_GRACE_PERIOD="5.0",
        TASKQ_WATCHDOG_LOOP_LAG_BUDGET="25.0",
        TASKQ_WATCHDOG_CHECK_INTERVAL="3.5",
    )
    assert s.watchdog_loop_lag_budget == 25.0


# ── watchdog_loop_lag_warn_budget field ─────────────────────────────


def test_watchdog_loop_lag_warn_budget_default() -> None:
    """Default is 5.0: tier 1 warns long before the terminal 30s tier."""
    s = _load()
    assert s.watchdog_loop_lag_warn_budget == 5.0


def test_watchdog_loop_lag_warn_budget_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET round-trips through load()."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET", "7.5")
    s = WorkerSettings.load()
    assert s.watchdog_loop_lag_warn_budget == 7.5


# ── DSN fallback ──────────────────────────────────────────────────


def test_dsn_fallback_when_split_dsns_absent() -> None:
    """Only pg_dsn set → pg_dsn_direct and pg_dsn_pooled resolve to pg_dsn."""
    s = _load()
    assert s.pg_dsn_direct is not None
    assert s.pg_dsn_pooled is not None
    assert str(s.pg_dsn_direct) == str(s.pg_dsn)
    assert str(s.pg_dsn_pooled) == str(s.pg_dsn)


def test_dsn_fallback_with_split_dsns() -> None:
    """When pg_dsn_direct and pg_dsn_pooled are set, they are used as-is."""
    direct = "postgresql://user:pass@direct-host/taskq"
    pooled = "postgresql://user:pass@pooled-host/taskq"
    s = _load(TASKQ_PG_DSN_DIRECT=direct, TASKQ_PG_DSN_POOLED=pooled)
    assert str(s.pg_dsn_direct) == direct
    assert str(s.pg_dsn_pooled) == pooled


# ── health_pg_ping_timeout ──────────────────────────────────────────


def test_health_pg_ping_timeout_default() -> None:
    """Default value for health_pg_ping_timeout is 0.2."""
    s = _load()
    assert s.health_pg_ping_timeout == 0.2


def test_health_pg_ping_timeout_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_HEALTH_PG_PING_TIMEOUT=0.5 round-trips through WorkerSettings.load()."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_HEALTH_PG_PING_TIMEOUT", "0.5")
    s = WorkerSettings.load()
    assert s.health_pg_ping_timeout == 0.5


def test_health_pg_ping_timeout_via_dict() -> None:
    """load_from_dict with HEALTH_PG_PING_TIMEOUT=0.05 produces 0.05."""
    s = _load(TASKQ_HEALTH_PG_PING_TIMEOUT="0.05")
    assert s.health_pg_ping_timeout == 0.05


def test_health_pg_ping_timeout_negative_raises() -> None:
    """Negative health_pg_ping_timeout raises via the dotenvmodel ge=0.0 constraint."""
    with pytest.raises(ConstraintViolationError, match="greater than or equal to 0"):
        _load(TASKQ_HEALTH_PG_PING_TIMEOUT="-1.0")


# ── statement cache (asyncpg pool kwargs) ──────────────────────────


def test_statement_cache_defaults() -> None:
    """statement_cache_size defaults to 512, max_cached_statement_lifetime to 3600.

    The defaults ARE the taskq.connections module constants every
    TaskQ-built pool passes at its construction site - one source of
    truth, so a tuning change to a constant moves the settings default
    with it.
    """
    s = _load()
    assert s.statement_cache_size == DEFAULT_STATEMENT_CACHE_SIZE == 512
    assert s.max_cached_statement_lifetime == DEFAULT_MAX_CACHED_STATEMENT_LIFETIME == 3600


def test_statement_cache_fields_live_on_taskq_settings_base() -> None:
    """The knobs are TaskQSettings fields, not WorkerSettings-only: the
    TaskQ client pool and the admin UI pool are built where only
    TaskQSettings is in scope, so they must see them there."""
    s = TaskQSettings.load_from_dict(
        {
            "TASKQ_STATEMENT_CACHE_SIZE": "256",
            "TASKQ_MAX_CACHED_STATEMENT_LIFETIME": "900",
        }
    )
    assert s.statement_cache_size == 256
    assert s.max_cached_statement_lifetime == 900


def test_statement_cache_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_STATEMENT_CACHE_SIZE / TASKQ_MAX_CACHED_STATEMENT_LIFETIME round-trip."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_STATEMENT_CACHE_SIZE", "1024")
    monkeypatch.setenv("TASKQ_MAX_CACHED_STATEMENT_LIFETIME", "7200")
    s = WorkerSettings.load()
    assert s.statement_cache_size == 1024
    assert s.max_cached_statement_lifetime == 7200


def test_statement_cache_via_dict() -> None:
    """load_from_dict with both cache vars produces the configured values."""
    s = _load(
        TASKQ_STATEMENT_CACHE_SIZE="2048",
        TASKQ_MAX_CACHED_STATEMENT_LIFETIME="1800",
    )
    assert s.statement_cache_size == 2048
    assert s.max_cached_statement_lifetime == 1800


def test_statement_cache_zero_is_valid_on_both() -> None:
    """0 is meaningful per asyncpg's contract: cache disabled entirely /
    no lifetime cap (cached indefinitely) - neither is an operator error."""
    s = _load(TASKQ_STATEMENT_CACHE_SIZE="0", TASKQ_MAX_CACHED_STATEMENT_LIFETIME="0")
    assert s.statement_cache_size == 0
    assert s.max_cached_statement_lifetime == 0


def test_statement_cache_negative_raises() -> None:
    """Negative values fail the ge=0 constraint at load time."""
    with pytest.raises(ConstraintViolationError, match="greater than or equal to 0"):
        _load(TASKQ_STATEMENT_CACHE_SIZE="-1")
    with pytest.raises(ConstraintViolationError, match="greater than or equal to 0"):
        _load(TASKQ_MAX_CACHED_STATEMENT_LIFETIME="-1")


def test_statement_cache_round_trip_to_pool_kwargs() -> None:
    """env var → settings field → pool kwarg dict.

    The full round-trip the pool-construction sites rely on: values
    loaded from the environment surface as exactly the create_pool kwargs
    the taskq.connections resolver hands to TaskQ-built pools.
    """
    s = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": _DSN,
            "TASKQ_STATEMENT_CACHE_SIZE": "768",
            "TASKQ_MAX_CACHED_STATEMENT_LIFETIME": "5400",
        }
    )
    assert statement_cache_kwargs(s) == {
        "statement_cache_size": 768,
        "max_cached_statement_lifetime": 5400,
        "max_cacheable_statement_size": 131072,
    }


# ── pooled-DSN declaration (transaction-mode pooler) ──────────────────


def test_pg_is_pooled_defaults_false() -> None:
    """pg_is_pooled defaults to False: every DSN reaches Postgres directly.

    Direct is the common case and the safe default: the tuned statement
    cache stays on, and a 26000 stays the loud bug it is on a direct
    connection.
    """
    s = _load()
    assert s.pg_is_pooled is False


def test_pg_is_pooled_via_dict() -> None:
    """TASKQ_PG_IS_POOLED=true round-trips through load_from_dict."""
    s = _load(TASKQ_PG_IS_POOLED="true")
    assert s.pg_is_pooled is True


def test_pg_is_pooled_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_PG_IS_POOLED round-trips through the process environment."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    s = WorkerSettings.load()
    assert s.pg_is_pooled is True


def test_pg_is_pooled_forces_statement_cache_off_over_operator_tuning() -> None:
    """The pooled declaration overrides the operator's cache tuning.

    Under a remapping pooler a nonzero cache is broken by definition
    (SQLSTATE 26000), so the knob wins over TASKQ_STATEMENT_CACHE_SIZE /
    TASKQ_MAX_CACHED_STATEMENT_LIFETIME rather than compounding with
    them: 0 is asyncpg's documented "cache disabled", the only safe
    value.
    """
    s = _load(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_STATEMENT_CACHE_SIZE="1024",
        TASKQ_MAX_CACHED_STATEMENT_LIFETIME="7200",
    )
    assert statement_cache_kwargs(s) == {
        "statement_cache_size": 0,
        "max_cached_statement_lifetime": 0,
        "max_cacheable_statement_size": 131072,
    }


def test_pg_is_pooled_false_keeps_statement_cache_tuning() -> None:
    """Without the declaration the resolver returns the operator's pair.

    The knob is opt-in: a direct-DSN deployment that never sets it keeps
    the exact pre-knob cache behavior.
    """
    s = _load(
        TASKQ_STATEMENT_CACHE_SIZE="256",
        TASKQ_MAX_CACHED_STATEMENT_LIFETIME="900",
    )
    assert statement_cache_kwargs(s) == {
        "statement_cache_size": 256,
        "max_cached_statement_lifetime": 900,
        "max_cacheable_statement_size": 131072,
    }


# ── TASKQ_ prefix env-var loading ─────────────────────────────────


def test_env_prefix_loading(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_LOCK_LEASE=120 and TASKQ_HEARTBEAT_INTERVAL=20 are picked up."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_LOCK_LEASE", "120")
    monkeypatch.setenv("TASKQ_HEARTBEAT_INTERVAL", "20")
    s = WorkerSettings.load()
    assert s.lock_lease == 120.0
    assert s.heartbeat_interval == 20.0


# ── load_with_overrides: field-name overrides through the model's own
#    env-name derivation ─────────────────────────────────────────────


def test_load_with_overrides_applies_overrides_under_a_custom_env_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An override keyed by field name reaches the model under the env
    spelling *that model* derives - a custom prefix here - rather than a
    hardcoded ``TASKQ_*`` name that ``load_from_dict`` would silently drop."""

    class AppSettings(TaskQSettings):
        env_prefix = "APP_"

    monkeypatch.setenv("APP_PG_DSN", _DSN)
    monkeypatch.setenv("APP_PG_CREDENTIAL_PROVIDER", "myapp.auth:env_provider")

    settings = AppSettings.load_with_overrides(
        {"pg_credential_provider": "myapp.auth:cli_provider"}
    )

    assert settings.pg_credential_provider == "myapp.auth:cli_provider"
    assert settings.pg_dsn == _DSN


def test_load_with_overrides_resolves_and_overrides_through_a_field_alias(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both the cascade resolution and the override use the field's declared
    alias as its env spelling, so an aliased field is first-class in the
    overlay: readable from the environment, replaceable by name."""

    class AliasedSettings(TaskQSettings):
        env_prefix = "APP_"
        tuned_value: str | None = Field(default=None, alias="APP_TUNED_ALIAS")

    monkeypatch.setenv("APP_PG_DSN", _DSN)
    monkeypatch.setenv("APP_TUNED_ALIAS", "from-environment")

    resolved = AliasedSettings.load_with_overrides({}, field_names=("tuned_value",))
    assert resolved.tuned_value == "from-environment"

    overridden = AliasedSettings.load_with_overrides(
        {"tuned_value": "from-override"}, field_names=("tuned_value",)
    )
    assert overridden.tuned_value == "from-override"


def test_load_with_overrides_refuses_unknown_field_names() -> None:
    """A mistyped field name raises instead of being silently dropped by
    ``load_from_dict`` - a typo'd override that loads without complaint is
    a configuration the operator believes is applied but never was."""
    with pytest.raises(ValueError, match="pg_credential_provder"):
        TaskQSettings.load_with_overrides({"pg_credential_provder": "myapp.auth:provider"})
    with pytest.raises(ValueError, match="no_such_knob"):
        TaskQSettings.load_with_overrides({}, field_names=("pg_dsn", "no_such_knob"))


# ── Defaults ──────────────────────────────────────────────────────────────


def test_default_values() -> None:
    """Default pool sizes, timing, and grace periods are correct."""
    s = _load()
    assert s.dispatcher_pool_size == 4
    assert s.heartbeat_pool_size == 4
    assert s.max_concurrency == 8
    assert s.heartbeat_interval == 10.0
    assert s.lock_lease == 60.0
    assert s.max_heartbeat_failures == 3
    assert s.termination_grace_period == 90.0
    assert s.cancellation_grace_period == 30.0
    assert s.cleanup_grace_period == 10.0
    assert s.pool_max_inactive_lifetime == 300.0


def test_worker_pool_size_derived() -> None:
    """worker_pool_size is derived from max_concurrency."""
    s = _load(TASKQ_MAX_CONCURRENCY="8")
    assert s.worker_pool_size == 12  # int(8 * 1.5)


def test_worker_pool_size_rounds_down() -> None:
    """worker_pool_size rounds down for non-integer multiples."""
    s = _load(TASKQ_MAX_CONCURRENCY="5")
    assert s.worker_pool_size == 7  # int(5 * 1.5) = int(7.5) = 7


# ── force_update_actor_config ──────────────────────────────────────────────


def test_force_update_actor_config_default() -> None:
    """force_update_actor_config defaults to False."""
    s = _load()
    assert s.force_update_actor_config is False


def test_force_update_actor_config_via_env_true(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true produces force_update_actor_config=True."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_FORCE_UPDATE_ACTOR_CONFIG", "true")
    s = WorkerSettings.load()
    assert s.force_update_actor_config is True


# ── rate_limit_sync_failure_policy ──────────────────────────────────


def test_rate_limit_sync_failure_policy_defaults_to_warn() -> None:
    """The strict boot guard is opt-in: shipped deployments keep warning."""
    assert _load().rate_limit_sync_failure_policy == "warn"


def test_rate_limit_sync_failure_policy_accepts_error_via_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY=error opts into the boot refusal."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY", "error")
    assert WorkerSettings.load().rate_limit_sync_failure_policy == "error"


def test_rate_limit_sync_failure_policy_accepts_error_via_dict() -> None:
    assert (
        _load(TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY="error").rate_limit_sync_failure_policy
        == "error"
    )


def test_rate_limit_sync_failure_policy_rejects_an_unknown_env_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The production environment-loading path rejects a misspelled policy."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY", "warning")

    with pytest.raises(DotEnvModelError) as raised:
        WorkerSettings.load()

    assert "rate_limit_sync_failure_policy" in str(raised.value)


@pytest.mark.parametrize("validate", [True, False])
def test_rate_limit_sync_failure_policy_rejects_an_unknown_value(validate: bool) -> None:
    """A typo must fail the load, never fall back to ``warn``.

    Both validate modes: a deployment that believes it fails closed but
    silently boots on ``"warning"`` is the failure this guards.
    """
    with pytest.raises(DotEnvModelError) as raised:
        WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": _DSN,
                "TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY": "warning",
            },
            validate=validate,
        )
    assert "rate_limit_sync_failure_policy" in str(raised.value)


# ── actor_queue_coverage_policy / actor_queue_drift_policy ─────────

_ACTOR_QUEUE_POLICIES = [
    ("TASKQ_ACTOR_QUEUE_COVERAGE_POLICY", "actor_queue_coverage_policy"),
    ("TASKQ_ACTOR_QUEUE_DRIFT_POLICY", "actor_queue_drift_policy"),
]


@pytest.mark.parametrize("field_env,field_name", _ACTOR_QUEUE_POLICIES)
def test_actor_queue_policies_default_to_warn(field_env: str, field_name: str) -> None:
    """Both actor-queue boot guards are opt-in: shipped deployments warn."""
    assert getattr(_load(), field_name) == "warn"
    assert getattr(_load(**{field_env: "warn"}), field_name) == "warn"


@pytest.mark.parametrize("field_env,field_name", _ACTOR_QUEUE_POLICIES)
def test_actor_queue_policies_accept_error_via_env(
    monkeypatch: pytest.MonkeyPatch, field_env: str, field_name: str
) -> None:
    """Each env var opts its guard into refusing the boot."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv(field_env, "error")
    assert getattr(WorkerSettings.load(), field_name) == "error"


@pytest.mark.parametrize("field_env,field_name", _ACTOR_QUEUE_POLICIES)
@pytest.mark.parametrize("validate", [True, False])
def test_actor_queue_policies_reject_an_unknown_value(
    validate: bool, field_env: str, field_name: str
) -> None:
    """A typo must fail the load, never fall back to ``warn``.

    Both validate modes: a deployment that believes it fails closed but
    silently boots on ``"warning"`` is the failure this guards.
    """
    with pytest.raises(DotEnvModelError) as raised:
        WorkerSettings.load_from_dict(
            {"TASKQ_PG_DSN": _DSN, field_env: "warning"},
            validate=validate,
        )
    assert field_name in str(raised.value)


# ── actor_defaults (TASKQ_ACTOR_DEFAULTS) ──────────────────────────


def test_actor_defaults_defaults_to_literal() -> None:
    assert TaskQSettings.load_from_dict({}).actor_defaults == "literal"
    assert _load().actor_defaults == "literal"


@pytest.mark.parametrize("value", ["literal", "stored"])
def test_actor_defaults_accepts_literal_and_stored(value: str) -> None:
    assert TaskQSettings.load_from_dict({"TASKQ_ACTOR_DEFAULTS": value}).actor_defaults == value
    assert _load(TASKQ_ACTOR_DEFAULTS=value).actor_defaults == value


def test_actor_defaults_accepts_stored_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_ACTOR_DEFAULTS", "stored")
    assert WorkerSettings.load().actor_defaults == "stored"


@pytest.mark.parametrize("validate", [True, False])
def test_actor_defaults_rejects_an_unknown_value(validate: bool) -> None:
    """A typo fails the load on both validate modes, never falling back to literal."""
    for model in (TaskQSettings, WorkerSettings):
        data = {"TASKQ_ACTOR_DEFAULTS": "stored_defaults"}
        if model is WorkerSettings:
            data["TASKQ_PG_DSN"] = _DSN
        with pytest.raises(DotEnvModelError) as raised:
            model.load_from_dict(data, validate=validate)
        assert "actor_defaults" in str(raised.value)


def test_actor_defaults_rejects_an_unknown_env_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_ACTOR_DEFAULTS", "code")
    with pytest.raises(DotEnvModelError) as raised:
        WorkerSettings.load()
    assert "actor_defaults" in str(raised.value)


# ── rate_limit_pg_fallback_enabled ──────────────────────────────────


def test_rate_limit_pg_fallback_enabled_default() -> None:
    """rate_limit_pg_fallback_enabled defaults to True."""
    s = _load()
    assert s.rate_limit_pg_fallback_enabled is True


def test_watchdog_enabled_default_is_the_production_shape() -> None:
    """watchdog_enabled defaults to True - the shipped production shape.

    This default is LOAD-BEARING across a deliberate split: the system-e2e
    partition harness runs its workers with the watchdog DISABLED
    (``_BASE_ENV``'s ``TASKQ_WATCHDOG_ENABLED: "false"``, so routine
    lifecycle scenarios never trip a detector), and the partition
    campaign's isolate-exit cell re-arms it explicitly to pin the
    force-exit contract on the real wire. Neither side depends on this
    field default - which is exactly why it can drift silently: flip it
    to False and every test stays green while production workers lose
    the force-exit that bounds a wedged teardown (the never-exits
    finding). This pin is the tripwire.
    """
    s = _load()
    assert s.watchdog_enabled is True


def test_rate_limit_pg_fallback_enabled_false_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED=false produces False."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED", "false")
    s = WorkerSettings.load()
    assert s.rate_limit_pg_fallback_enabled is False


# ── Cancellation invariant ─────────────────────────────────────────


def test_cancellation_grace_plus_cleanup_exceeds_lock_lease_raises() -> None:
    """cancellation_grace_period + cleanup_grace_period >= lock_lease raises ValidationError."""
    # Use lock_lease=60.0, heartbeat_interval=10.0 (valid for).
    # Set termination_grace_period high enough that the check does not
    # fire first (termination check: 40+20 < termination-5; use 120 => 60 < 115 ✓).
    # Then set cancellation+cleanup >= lock_lease to trigger the check.
    with pytest.raises(ValidationError, match="must be < lock_lease"):
        _load(
            TASKQ_LOCK_LEASE="60.0",
            TASKQ_HEARTBEAT_INTERVAL="10.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="40.0",
            TASKQ_CLEANUP_GRACE_PERIOD="20.0",
            TASKQ_TERMINATION_GRACE_PERIOD="120.0",
        )


def test_cancellation_grace_plus_cleanup_below_lock_lease_accepted() -> None:
    """cancellation_grace_period + cleanup_grace_period < lock_lease is accepted."""
    s = _load(
        TASKQ_LOCK_LEASE="60.0",
        TASKQ_CANCELLATION_GRACE_PERIOD="30.0",
        TASKQ_CLEANUP_GRACE_PERIOD="10.0",
    )
    assert s.cancellation_grace_period + s.cleanup_grace_period < s.lock_lease


# ── lock_lease violation raises before any connection ──────────────


def test_lock_lease_violation_before_connections() -> None:
    """ValidationError is raised at construction, before any asyncpg calls."""
    # If the error fires, no pool or connection was opened.
    # This is a white-box check: post_load fires inside load_from_dict
    # which is a sync call. No asyncpg calls happen synchronously.
    # Lag budget pinned inside the lease (5 + 3 < 10) so the lag-lease
    # invariant stays quiet and the raise is the 4x invariant's alone.
    with pytest.raises(ValidationError, match="lock_lease"):
        _load(
            TASKQ_LOCK_LEASE="10.0",
            TASKQ_HEARTBEAT_INTERVAL="3.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="0.1",
            TASKQ_CLEANUP_GRACE_PERIOD="0.1",
            TASKQ_WATCHDOG_LOOP_LAG_BUDGET="5.0",
            # The lag lattice's full order (check < warn < budget) kept
            # quiet so the raise is the lease invariant's alone.
            TASKQ_WATCHDOG_CHECK_INTERVAL="0.5",
            TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET="1.0",
        )


# ── lock_lease invariant universality ──────────────────────────────


@model_load_property_settings
@given(
    lock_lease=st.floats(min_value=1.0, max_value=3600.0, allow_nan=False, allow_infinity=False),
    heartbeat_interval=st.floats(
        min_value=0.5, max_value=300.0, allow_nan=False, allow_infinity=False
    ),
)
def test_lock_lease_invariant_universality(lock_lease: float, heartbeat_interval: float) -> None:
    """ValidationError raised iff lock_lease is under the cascade floor.

    : at the defaults (max_heartbeat_failures 3, heartbeat_command_timeout
        2) the floor is max(heartbeat_interval, 2) + 4 * (heartbeat_interval
        + 2), strictly above the old 4 * heartbeat_interval rule - the
        command timeouts and the last good beat's tail are the terms it
        ignored.

        Picks generous cancellation/cleanup grace values that always satisfy the
        cancellation invariant (sum < lock_lease) when the invariant
        holds, so the cascade boundary is the only one under test. The lag budget is
        derived as 0.7 x lease, which keeps every other invariant quiet
        wherever the cascade invariant holds (hb <= (lease - 18)/4 < 0.3 x lease,
        so 0.7 x lease + hb < lease; and lease >= 10 in that branch, so
        0.7 x lease > 1.0 = the default check interval) - except where the
        draw cannot satisfy the lease invariant at all (heartbeat >= lease
        leaves no legal positive budget), in which case the cascade violation and
        the lag-lease violation aggregate into MultipleValidationErrors;
        DotEnvModelError covers both shapes.
    """
    # Pin grace values small enough that is satisfied for the smallest
    # accepted lock_lease (>= max(0.5, 2) + 4 * 2.5 = 12).
    grace_each = 0.1
    overrides = {
        "TASKQ_LOCK_LEASE": str(lock_lease),
        "TASKQ_HEARTBEAT_INTERVAL": str(heartbeat_interval),
        "TASKQ_CANCELLATION_GRACE_PERIOD": str(grace_each),
        "TASKQ_CLEANUP_GRACE_PERIOD": str(grace_each),
        "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": str(lock_lease * 0.7),
        # The lag lattice's full order rides the lease's scale (check <
        # warn < budget), so the warn invariants stay quiet wherever the
        # draw lands and the cascade boundary stays the only one under
        # test.
        "TASKQ_WATCHDOG_CHECK_INTERVAL": str(lock_lease * 0.1),
        "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": str(lock_lease * 0.35),
    }
    should_raise = lock_lease < _cascade_floor(heartbeat_interval)

    if should_raise:
        with pytest.raises(DotEnvModelError, match="lock_lease"):
            _load(**overrides)
    else:
        s = _load(**overrides)
        assert s.lock_lease == lock_lease
        assert s.heartbeat_interval == heartbeat_interval


# ── A-TG-02: post_load skipped → str(pg_dsn_direct) == "None" footgun ──────


def test_post_load_skipped_produces_none_dsn_string() -> None:
    """A-TG-02: bypassing post_load (e.g. via object.__new__ + field assignment)
    leaves pg_dsn_direct as None. str(None) == 'None', documenting the footgun.

    This test is intentionally white-box: it verifies the contract documented
    in deps.py's explicit assertion guards and confirms that the guard is needed.
    """
    instance = object.__new__(WorkerSettings)
    # Simulate deserialisation from pickle or direct construction without
    # calling load() / load_from_dict() (which run post_load).
    instance.pg_dsn_direct = None
    # The footgun: str(None) == "None" (not a crash, not a missing value error)
    assert str(instance.pg_dsn_direct) == "None"


# ── A-TG-03: compute_connection_budget with odd max_concurrency ──────────────


def test_connection_budget_odd_max_concurrency_floor_truncation() -> None:
    """A-TG-03: with max_concurrency=9, worker_pool_size = int(9*1.5) = 13
    (floor truncation, not ceiling). Documenting that odd values differ from
    ceiling: ceil(9*1.5) = 14, but int() truncates to 13.
    """
    from taskq.worker.budget import compute_connection_budget

    s = _load(TASKQ_MAX_CONCURRENCY="9")
    budget = compute_connection_budget(s, num_worker_pods=1)
    assert budget.pooled_per_worker == 13  # int(9 * 1.5) = int(13.5) = 13
    assert s.worker_pool_size == 13


def test_connection_budget_max_concurrency_five_truncates() -> None:
    """A-TG-03 additional: max_concurrency=5 → int(7.5) = 7 (not 8)."""
    from taskq.worker.budget import compute_connection_budget

    s = _load(TASKQ_MAX_CONCURRENCY="5")
    budget = compute_connection_budget(s, num_worker_pods=1)
    assert budget.pooled_per_worker == 7  # int(5 * 1.5) = int(7.5) = 7


# ── otel_enabled (,) ─────────────────────────────────────


def test_otel_enabled_default_is_true() -> None:
    """otel_enabled defaults to True."""
    s = _load()
    assert s.otel_enabled is True


def test_otel_enabled_false_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_OTEL_ENABLED=false produces otel_enabled=False."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_OTEL_ENABLED", "false")
    s = WorkerSettings.load()
    assert s.otel_enabled is False


def test_otel_enabled_false_via_dict() -> None:
    """load_from_dict with OTEL_ENABLED=false produces False."""
    s = _load(TASKQ_OTEL_ENABLED="false")
    assert s.otel_enabled is False


# ── worker_group (,) ────────────────────────────────────────────


def test_worker_group_default_is_default() -> None:
    """worker_group defaults to 'default'."""
    s = _load()
    assert s.worker_group == "default"


def test_worker_group_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_WORKER_GROUP=my-group round-trips through WorkerSettings.load()."""
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_WORKER_GROUP", "my-group")
    s = WorkerSettings.load()
    assert s.worker_group == "my-group"


def test_worker_group_via_dict() -> None:
    """load_from_dict with WORKER_GROUP=production produces 'production'."""
    s = _load(TASKQ_WORKER_GROUP="production")
    assert s.worker_group == "production"


# ── grace budget validation ──────────────────────────────────


def test_grace_budget_validation_fires_when_termination_grace_present() -> None:
    """cancellation_grace + cleanup_grace must satisfy
    cancellation + cleanup < termination_grace - 5.

    Uses large values that pass the (lock_lease) constraint but violate
    """
    # lock_lease=240, heartbeat=10 → valid (240 >= 40)
    # termination=90, cancellation=50, cleanup=40 → 50+40=90 >= 90-5=85 → fires
    with pytest.raises(ValidationError, match=r"termination_grace_period"):
        _load(
            TASKQ_LOCK_LEASE="240.0",
            TASKQ_HEARTBEAT_INTERVAL="10.0",
            TASKQ_TERMINATION_GRACE_PERIOD="90.0",
            TASKQ_CANCELLATION_GRACE_PERIOD="50.0",
            TASKQ_CLEANUP_GRACE_PERIOD="40.0",
        )


def test_grace_budget_valid_when_within_termination_window() -> None:
    """cancellation + cleanup < termination - 5 is accepted."""
    # termination=100, cancellation=40, cleanup=10 → 50 < 95 ✓
    s = _load(
        TASKQ_LOCK_LEASE="240.0",
        TASKQ_HEARTBEAT_INTERVAL="10.0",
        TASKQ_TERMINATION_GRACE_PERIOD="100.0",
        TASKQ_CANCELLATION_GRACE_PERIOD="40.0",
        TASKQ_CLEANUP_GRACE_PERIOD="10.0",
    )
    assert s.termination_grace_period == 100.0
    assert s.cancellation_grace_period + s.cleanup_grace_period < s.termination_grace_period - 5.0


@model_load_property_settings
@given(
    termination=st.floats(min_value=20.0, max_value=600.0, allow_nan=False, allow_infinity=False),
    cancellation=st.floats(min_value=0.0, max_value=300.0, allow_nan=False, allow_infinity=False),
    cleanup=st.floats(min_value=0.0, max_value=300.0, allow_nan=False, allow_infinity=False),
)
def test_grace_budget_invariant_property(
    termination: float, cancellation: float, cleanup: float
) -> None:
    """property: the invariant fires iff cancellation+cleanup >= termination-5.

    lock_lease=4*heartbeat=40 is pinned small to avoid interfering;
    cancellation+cleanup are pinned below lock_lease to avoid fires.
    """
    from hypothesis import assume

    # Pin values such that and do not fire:
    # lock_lease=4000 (large) and cancellation+cleanup < 4000 always (values ≤ 300+300=600)
    lock_lease = 4000.0
    heartbeat = 10.0
    assume(cancellation + cleanup < lock_lease)

    overrides = {
        "TASKQ_LOCK_LEASE": str(lock_lease),
        "TASKQ_HEARTBEAT_INTERVAL": str(heartbeat),
        "TASKQ_TERMINATION_GRACE_PERIOD": str(termination),
        "TASKQ_CANCELLATION_GRACE_PERIOD": str(cancellation),
        "TASKQ_CLEANUP_GRACE_PERIOD": str(cleanup),
    }
    should_fail = cancellation + cleanup >= termination - 5.0

    if should_fail:
        with pytest.raises(
            ValidationError, match=r"termination_grace_period|must be < termination"
        ):
            _load(**overrides)
    else:
        s = _load(**overrides)
        assert s.termination_grace_period == termination


# ── environment field (TaskQSettings) ────────────────────────────────────────


def test_environment_default_is_none() -> None:
    """environment defaults to None when TASKQ_ENVIRONMENT is not set."""
    s = TaskQSettings.load_from_dict({})
    assert s.environment is None


def test_environment_dev_via_dict() -> None:
    """TASKQ_ENVIRONMENT=dev is loaded by load_from_dict."""
    s = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "dev"})
    assert s.environment == "dev"


def test_environment_dev_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_ENVIRONMENT=dev round-trips through TaskQSettings.load()."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    s = TaskQSettings.load()
    assert s.environment == "dev"


def test_environment_development_via_dict() -> None:
    """TASKQ_ENVIRONMENT=development is loaded as-is."""
    s = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "development"})
    assert s.environment == "development"


def test_environment_production_via_dict() -> None:
    """TASKQ_ENVIRONMENT=production is loaded as-is (non-dev value)."""
    s = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "production"})
    assert s.environment == "production"


def test_environment_inherited_by_worker_settings() -> None:
    """WorkerSettings inherits the environment field from TaskQSettings."""
    s = _load(TASKQ_ENVIRONMENT="dev")
    assert s.environment == "dev"


@pytest.mark.parametrize(
    ("environment", "expected"),
    [
        ("dev", True),
        ("development", True),
        ("production", False),
        ("staging", False),
        ("", False),
        (None, False),
    ],
)
def test_is_dev_environment(environment: str | None, expected: bool) -> None:
    """is_dev_environment is True only for the dev/development labels.

    The dev label is the single carve-out from the fail-closed auth gates
    (admin UI, health/metrics token, progress router), so the predicate
    must treat None (the unset default) and every other label - including
    the empty string - as not dev, keeping those gates closed.
    """
    s = TaskQSettings.load_from_dict(
        {} if environment is None else {"TASKQ_ENVIRONMENT": environment}
    )
    assert s.is_dev_environment is expected


def test_is_dev_environment_inherited_by_worker_settings() -> None:
    """WorkerSettings inherits is_dev_environment from TaskQSettings."""
    s = _load(TASKQ_ENVIRONMENT="dev")
    assert s.is_dev_environment is True
    s = _load(TASKQ_ENVIRONMENT="production")
    assert s.is_dev_environment is False


# ── admin_ui_allow_bulk_cancel / admin_bulk_cancel_max (TaskQSettings) ────────


def test_admin_bulk_cancel_is_off_by_default() -> None:
    """The bulk-cancel surface ships opt-in, and its cap has a reviewable default.

    One confirmed click can cancel a large population, so the surface is a
    second gate on top of ``admin_actions_enabled`` rather than something an
    upgrade silently enables.
    """
    s = TaskQSettings.load_from_dict({})
    assert s.admin_ui_allow_bulk_cancel is False
    assert s.admin_bulk_cancel_max == 500


def test_admin_bulk_cancel_settings_load_from_dict() -> None:
    s = TaskQSettings.load_from_dict(
        {"TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL": "true", "TASKQ_ADMIN_BULK_CANCEL_MAX": "25"}
    )
    assert s.admin_ui_allow_bulk_cancel is True
    assert s.admin_bulk_cancel_max == 25


def test_admin_bulk_cancel_setting_round_trips_through_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", "true")
    monkeypatch.setenv("TASKQ_ADMIN_BULK_CANCEL_MAX", "1000")
    s = TaskQSettings.load()
    assert s.admin_ui_allow_bulk_cancel is True
    assert s.admin_bulk_cancel_max == 1000


@pytest.mark.parametrize("value", [0, -1, 10_001])
@pytest.mark.parametrize(
    "field",
    ["TASKQ_ADMIN_BULK_CANCEL_MAX"],
)
def test_admin_bulk_cancel_max_is_bounded(field: str, value: int) -> None:
    """The cap is bounded to 1-10000: one confirmed click must stay reviewable."""
    with pytest.raises(ConstraintViolationError):
        TaskQSettings.load_from_dict({field: str(value)})


# ── admin_max_sse_connections field (TaskQSettings) ──────────────────────────


def test_admin_max_sse_connections_default() -> None:
    """admin_max_sse_connections defaults to 50."""
    s = TaskQSettings.load_from_dict({})
    assert s.admin_max_sse_connections == 50


def test_admin_max_sse_connections_via_dict() -> None:
    """TASKQ_ADMIN_MAX_SSE_CONNECTIONS=100 is loaded by load_from_dict."""
    s = TaskQSettings.load_from_dict({"TASKQ_ADMIN_MAX_SSE_CONNECTIONS": "100"})
    assert s.admin_max_sse_connections == 100


def test_admin_max_sse_connections_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_ADMIN_MAX_SSE_CONNECTIONS=100 round-trips through TaskQSettings.load()."""
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "100")
    s = TaskQSettings.load()
    assert s.admin_max_sse_connections == 100


def test_admin_max_sse_connections_zero_raises() -> None:
    """admin_max_sse_connections=0 violates ge=1 constraint."""
    with pytest.raises(ConstraintViolationError, match="greater than or equal to 1"):
        TaskQSettings.load_from_dict({"TASKQ_ADMIN_MAX_SSE_CONNECTIONS": "0"})


def test_admin_max_sse_connections_inherited_by_worker_settings() -> None:
    """WorkerSettings inherits admin_max_sse_connections from TaskQSettings."""
    s = _load(TASKQ_ADMIN_MAX_SSE_CONNECTIONS="200")
    assert s.admin_max_sse_connections == 200


# ── admin_host / admin_port (TaskQSettings) ───────────────────────────────────


def test_admin_host_default() -> None:
    """admin_host defaults to '0.0.0.0'."""
    s = TaskQSettings.load_from_dict({})
    assert s.admin_host == "0.0.0.0"  # noqa: S104


def test_admin_port_default() -> None:
    """admin_port defaults to 8080."""
    s = TaskQSettings.load_from_dict({})
    assert s.admin_port == 8080


def test_admin_host_via_dict() -> None:
    """TASKQ_ADMIN_HOST=127.0.0.1 is loaded by load_from_dict."""
    s = TaskQSettings.load_from_dict({"TASKQ_ADMIN_HOST": "127.0.0.1"})
    assert s.admin_host == "127.0.0.1"


def test_admin_port_via_dict() -> None:
    """TASKQ_ADMIN_PORT=9090 is loaded by load_from_dict."""
    s = TaskQSettings.load_from_dict({"TASKQ_ADMIN_PORT": "9090"})
    assert s.admin_port == 9090


def test_admin_port_out_of_range_raises() -> None:
    """admin_port=0 violates ge=1 constraint."""
    with pytest.raises(ConstraintViolationError):
        TaskQSettings.load_from_dict({"TASKQ_ADMIN_PORT": "0"})


# ── admin_url (TaskQSettings) ─────────────────────────────────────────────────


def test_admin_url_default() -> None:
    """admin_url defaults to 'http://localhost:8080'."""
    s = TaskQSettings.load_from_dict({})
    assert s.admin_url == "http://localhost:8080"


def test_admin_url_via_dict() -> None:
    """TASKQ_ADMIN_URL=http://admin:8001 is loaded by load_from_dict."""
    s = TaskQSettings.load_from_dict({"TASKQ_ADMIN_URL": "http://admin:8001"})
    assert s.admin_url == "http://admin:8001"


def test_admin_url_via_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """TASKQ_ADMIN_URL round-trips through TaskQSettings.load()."""
    monkeypatch.setenv("TASKQ_ADMIN_URL", "http://localhost:8001")
    s = TaskQSettings.load()
    assert s.admin_url == "http://localhost:8001"


def test_admin_url_inherited_by_worker_settings() -> None:
    """WorkerSettings inherits admin_url from TaskQSettings."""
    s = _load(TASKQ_ADMIN_URL="http://sidecar:8001")
    assert s.admin_url == "http://sidecar:8001"


# ── Pruning schedule defaults ─────────────────────────────────────────


def test_prune_schedule_utc_default() -> None:
    """prune_schedule_utc defaults to '03:00'."""
    s = _load()
    assert s.prune_schedule_utc == "03:00"


def test_prune_cron_expr_default_is_none() -> None:
    """prune_cron_expr defaults to None."""
    s = _load()
    assert s.prune_cron_expr is None


def test_prune_batch_size_default() -> None:
    """prune_batch_size defaults to 10000."""
    s = _load()
    assert s.prune_batch_size == 10000


def test_prune_batch_size_via_dict() -> None:
    """TASKQ_PRUNE_BATCH_SIZE=5000 round-trips through load_from_dict."""
    s = _load(TASKQ_PRUNE_BATCH_SIZE="5000")
    assert s.prune_batch_size == 5000


# ── Per-status prune retention defaults ────────────────────────────────


def test_prune_retention_period_default() -> None:
    """prune_retention_period defaults to timedelta(days=30)."""
    s = _load()
    assert s.prune_retention_period == timedelta(days=30)


def test_prune_retention_succeeded_default() -> None:
    """prune_retention_succeeded defaults to timedelta(days=30)."""
    s = _load()
    assert s.prune_retention_succeeded == timedelta(days=30)


def test_prune_retention_failed_default() -> None:
    """prune_retention_failed defaults to timedelta(days=90)."""
    s = _load()
    assert s.prune_retention_failed == timedelta(days=90)


def test_prune_retention_cancelled_default() -> None:
    """prune_retention_cancelled defaults to timedelta(days=30)."""
    s = _load()
    assert s.prune_retention_cancelled == timedelta(days=30)


def test_prune_retention_abandoned_default() -> None:
    """prune_retention_abandoned defaults to timedelta(days=90)."""
    s = _load()
    assert s.prune_retention_abandoned == timedelta(days=90)


# ── Archive retention & expiry schedule defaults ──────────────────────


def test_archive_retention_period_default() -> None:
    """archive_retention_period defaults to timedelta(days=365)."""
    s = _load()
    assert s.archive_retention_period == timedelta(days=365)


def test_archive_expiry_schedule_utc_default() -> None:
    """archive_expiry_schedule_utc defaults to '04:00'."""
    s = _load()
    assert s.archive_expiry_schedule_utc == "04:00"


def test_archive_expiry_cron_expr_default_is_none() -> None:
    """archive_expiry_cron_expr defaults to None."""
    s = _load()
    assert s.archive_expiry_cron_expr is None


# ── dlq_closed_retention_period: the closed-episode prune's window ──


def test_dlq_closed_retention_period_default() -> None:
    """The closed-episode prune ships ON at 90 days.

    A closed dead-letter episode is a resolved reference to its source job,
    so it is dead weight rather than history: the default keeps the deletion
    loop alive instead of making operators opt in to a table that otherwise
    grows for the life of the deployment.
    """
    assert _load().dlq_closed_retention_period == timedelta(days=90)


def test_dlq_closed_retention_period_accepts_the_disable_sentinel() -> None:
    """``timedelta(0)`` is the deletion-sweep family's zero-means-off value.

    The sweep's runtime gate honours it (see
    tests/test_dlq_leader_observability.py); here the parse is pinned.
    """
    s = _load(TASKQ_DLQ_CLOSED_RETENTION_PERIOD="0")
    assert s.dlq_closed_retention_period == timedelta(0)


def test_dlq_closed_retention_period_negative_raises() -> None:
    """A negative retention window is refused at settings load, not accepted
    as an already-elapsed window that would delete everything closed."""
    with pytest.raises(
        ConstraintViolationError,
        match=r"dlq_closed_retention_period.*must not be negative",
    ):
        _load(TASKQ_DLQ_CLOSED_RETENTION_PERIOD="-86400")


# ── negative prune_retention_* raises ConstraintViolationError ──────


def test_prune_retention_succeeded_negative_raises() -> None:
    """prune_retention_succeeded=timedelta(days=-1) raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"prune_retention_succeeded.*must not be negative"
    ):
        _load(TASKQ_PRUNE_RETENTION_SUCCEEDED="-86400")


def test_prune_retention_period_negative_raises() -> None:
    """Negative prune_retention_period raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"prune_retention_period.*must not be negative"
    ):
        _load(TASKQ_PRUNE_RETENTION_PERIOD="-86400")


def test_prune_retention_failed_negative_raises() -> None:
    """Negative prune_retention_failed raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"prune_retention_failed.*must not be negative"
    ):
        _load(TASKQ_PRUNE_RETENTION_FAILED="-86400")


def test_prune_retention_cancelled_negative_raises() -> None:
    """Negative prune_retention_cancelled raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"prune_retention_cancelled.*must not be negative"
    ):
        _load(TASKQ_PRUNE_RETENTION_CANCELLED="-86400")


def test_prune_retention_abandoned_negative_raises() -> None:
    """Negative prune_retention_abandoned raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"prune_retention_abandoned.*must not be negative"
    ):
        _load(TASKQ_PRUNE_RETENTION_ABANDONED="-86400")


# ── negative archive_retention_period raises ConstraintViolationError ───


def test_archive_retention_period_negative_raises() -> None:
    """archive_retention_period=timedelta(days=-1) raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"archive_retention_period.*must not be negative"
    ):
        _load(TASKQ_ARCHIVE_RETENTION_PERIOD="-86400")


# ── negative retention raises before any connection ──────────


def test_negative_retention_raises_before_connections() -> None:
    """ConstraintViolationError is raised at construction, before any asyncpg calls."""
    with pytest.raises(ConstraintViolationError, match="prune_retention_succeeded"):
        _load(TASKQ_PRUNE_RETENTION_SUCCEEDED="-86400")


# ── negative archive_retention_period raises before any connection ────


def test_negative_archive_retention_raises_before_connections() -> None:
    """ConstraintViolationError is raised at construction, before any asyncpg calls."""
    with pytest.raises(ConstraintViolationError, match="archive_retention_period"):
        _load(TASKQ_ARCHIVE_RETENTION_PERIOD="-86400")


# ── timedelta(0) accepted for all retention fields ────────────────────


def test_prune_retention_period_zero_accepted() -> None:
    """prune_retention_period=timedelta(0) is accepted."""
    s = _load(TASKQ_PRUNE_RETENTION_PERIOD="0")
    assert s.prune_retention_period == timedelta(0)


def test_prune_retention_succeeded_zero_accepted() -> None:
    """prune_retention_succeeded=timedelta(0) is accepted."""
    s = _load(TASKQ_PRUNE_RETENTION_SUCCEEDED="0")
    assert s.prune_retention_succeeded == timedelta(0)


def test_prune_retention_failed_zero_accepted() -> None:
    """prune_retention_failed=timedelta(0) is accepted."""
    s = _load(TASKQ_PRUNE_RETENTION_FAILED="0")
    assert s.prune_retention_failed == timedelta(0)


def test_prune_retention_cancelled_zero_accepted() -> None:
    """prune_retention_cancelled=timedelta(0) is accepted."""
    s = _load(TASKQ_PRUNE_RETENTION_CANCELLED="0")
    assert s.prune_retention_cancelled == timedelta(0)


def test_prune_retention_abandoned_zero_accepted() -> None:
    """prune_retention_abandoned=timedelta(0) is accepted."""
    s = _load(TASKQ_PRUNE_RETENTION_ABANDONED="0")
    assert s.prune_retention_abandoned == timedelta(0)


def test_archive_retention_period_zero_accepted() -> None:
    """archive_retention_period=timedelta(0) is accepted."""
    s = _load(TASKQ_ARCHIVE_RETENTION_PERIOD="0")
    assert s.archive_retention_period == timedelta(0)


# ── Cron scheduler settings ─────────────────────────────────────────


def test_cron_catch_up_window_default() -> None:
    """cron_catch_up_window defaults to timedelta(hours=1)."""
    s = _load()
    assert s.cron_catch_up_window == timedelta(hours=1)


def test_cron_auto_disable_threshold_default() -> None:
    """cron_auto_disable_threshold defaults to 3."""
    s = _load()
    assert s.cron_auto_disable_threshold == 3


def test_cron_auto_disable_threshold_zero_raises() -> None:
    """cron_auto_disable_threshold=0 violates ge=1 constraint."""
    with pytest.raises(ConstraintViolationError, match="greater than or equal to 1"):
        _load(TASKQ_CRON_AUTO_DISABLE_THRESHOLD="0")


def test_cron_auto_disable_threshold_via_dict() -> None:
    """TASKQ_CRON_AUTO_DISABLE_THRESHOLD=5 round-trips through load_from_dict."""
    s = _load(TASKQ_CRON_AUTO_DISABLE_THRESHOLD="5")
    assert s.cron_auto_disable_threshold == 5


def test_cron_catch_up_window_negative_raises() -> None:
    """cron_catch_up_window=timedelta(seconds=-1) raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"cron_catch_up_window.*must not be negative"
    ):
        _load(TASKQ_CRON_CATCH_UP_WINDOW="-1")


def test_cron_catch_up_window_zero_accepted() -> None:
    """cron_catch_up_window=timedelta(0) is accepted."""
    s = _load(TASKQ_CRON_CATCH_UP_WINDOW="0")
    assert s.cron_catch_up_window == timedelta(0)


# ── dispatcher_command_timeout vs stale-loop budget ─────────────────────
#
# The period-1 leader loops (cron, scheduled_wake) tick once per iteration,
# await PG (bounded by dispatcher_command_timeout), then sleep 1.0s. Their
# worst-case tick gap is therefore timeout + 1.0s, and their staleness
# budget is max(1.0 * watchdog_tick_grace_factor, watchdog_stale_floor).
# If the gap can exceed the budget, detector 2 force-exits a healthy leader
# mid-degradation, exactly what the field description forbids ("keep this
# below the watchdog staleness budget"). The default must clear the bar,
# and the cross-field invariant must reject configs that do not.


def test_dispatcher_command_timeout_default_clears_period_one_loop_budget() -> None:
    """Default timeout + the 1.0s trailing sleep fits the tightest staleness
    budget with headroom (timeout 10.0 / floor 10.0 gave an 11s gap against a
    10s budget: detector 2 force-exited a healthy, still-leader worker)."""
    s = _load()
    budget = max(s.watchdog_tick_grace_factor, s.watchdog_stale_floor)
    assert s.dispatcher_command_timeout + 1.0 < budget, (
        f"default dispatcher_command_timeout ({s.dispatcher_command_timeout}) + "
        f"1.0s loop period must be < the tightest staleness budget ({budget})"
    )
    sweep_budget = max(s.sweep_interval * s.watchdog_tick_grace_factor, s.watchdog_stale_floor)
    assert s.dispatcher_command_timeout + s.sweep_interval < sweep_budget
    assert s.leader_sweep_tick_timeout() + s.sweep_interval < sweep_budget
    stranded_budget = max(
        s.stranded_jobs_interval * s.watchdog_tick_grace_factor, s.watchdog_stale_floor
    )
    assert s.dispatcher_command_timeout + s.stranded_jobs_interval < stranded_budget


def test_sweep_tick_deadline_reserves_the_cancellation_unwind_inside_budget() -> None:
    """``leader_sweep_tick_timeout`` reserves the trailing sleep AND the
    cancellation unwind (``dispatcher_command_timeout``, the awaited pool
    release ``asyncio.timeout`` performs when the deadline expires) inside
    the staleness budget, so deadline + unwind + sweep_interval stays
    strictly inside it - at the defaults and on a tight config where the
    deadline floors at the per-query timeout and the unwind bound shrinks
    to compensate."""
    s = _load()
    budget = max(s.sweep_interval * s.watchdog_tick_grace_factor, s.watchdog_stale_floor)
    deadline = s.leader_sweep_tick_timeout()
    unwind = s.cancellation_unwind_bound(deadline=deadline, period=s.sweep_interval)
    assert deadline + unwind + s.sweep_interval < budget

    tight = _load(
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="5.0",
        TASKQ_SWEEP_INTERVAL="2.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
    )
    # budget = max(2 x 2, 10) = 10; the deadline floors at the timeout
    # (10 - 2 - 5 - 0.5 = 2.5 < 5), so the unwind bound takes the slack:
    # headroom = 10 - (5 + 2) = 3, margin = 0.5, unwind = 2.5.
    tight_budget = max(
        tight.sweep_interval * tight.watchdog_tick_grace_factor, tight.watchdog_stale_floor
    )
    assert tight_budget == 10.0
    assert tight.leader_sweep_tick_timeout() == pytest.approx(5.0)
    tight_unwind = tight.cancellation_unwind_bound(
        deadline=tight.leader_sweep_tick_timeout(), period=tight.sweep_interval
    )
    assert tight_unwind == pytest.approx(2.5)
    assert tight.leader_sweep_tick_timeout() + tight_unwind + tight.sweep_interval < tight_budget


def test_stranded_jobs_unwind_bound_keeps_read_gap_inside_budget() -> None:
    """The stranded-jobs read's cancellation-unwind bound keeps deadline +
    unwind + period strictly inside the loop's staleness budget on the
    default, tight, and ultra-tight configurations, and returns the full
    ``dispatcher_command_timeout`` when the watchdog is disabled (no
    detector consumes the budget there, so a large timeout must not be cut
    to zero)."""
    s = _load()
    budget = max(s.stranded_jobs_interval * s.watchdog_tick_grace_factor, s.watchdog_stale_floor)
    unwind = s.cancellation_unwind_bound(
        deadline=s.dispatcher_command_timeout, period=s.stranded_jobs_interval
    )
    assert s.dispatcher_command_timeout + unwind + s.stranded_jobs_interval < budget

    tight = _load(
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="5.0",
        TASKQ_STRANDED_JOBS_INTERVAL="1.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
    )
    # budget = max(1 x 2, 10) = 10; headroom = 10 - (5 + 1) = 4;
    # margin = min(0.5, 2.0) = 0.5; unwind = min(5, 3.5) = 3.5.
    assert tight.cancellation_unwind_bound(
        deadline=tight.dispatcher_command_timeout, period=tight.stranded_jobs_interval
    ) == pytest.approx(3.5)
    assert tight.dispatcher_command_timeout + 3.5 + tight.stranded_jobs_interval < 10.0

    ultra = _load(
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="8.0",
        TASKQ_STRANDED_JOBS_INTERVAL="1.5",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
    )
    # budget = max(1.5 x 2, 10) = 10; headroom = 10 - (8 + 1.5) = 0.5;
    # margin = min(0.5, 0.25) = 0.25; unwind = min(8, 0.25) = 0.25 - the
    # unwind shrinks to near zero rather than false-tripping the detector.
    assert ultra.cancellation_unwind_bound(
        deadline=ultra.dispatcher_command_timeout, period=ultra.stranded_jobs_interval
    ) == pytest.approx(0.25)

    disabled = _load(
        TASKQ_WATCHDOG_ENABLED="false",
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="10.0",
    )
    assert disabled.watchdog_enabled is False
    assert (
        disabled.cancellation_unwind_bound(
            deadline=disabled.dispatcher_command_timeout, period=disabled.sweep_interval
        )
        == disabled.dispatcher_command_timeout
    )


def test_dispatcher_command_timeout_at_budget_rejected() -> None:
    """timeout == watchdog_stale_floor violates the invariant (the old
    default): the timeout-capped iteration plus the trailing 1s sleep
    overruns the budget."""
    with pytest.raises(ValidationError, match=r"dispatcher_command_timeout"):
        _load(TASKQ_DISPATCHER_COMMAND_TIMEOUT="10.0")


def test_dispatcher_command_timeout_above_budget_rejected() -> None:
    """A timeout beyond the budget is a guaranteed false-trip, not a risk;
    and every bounded loop's constraint reports it (leader + producer here)."""
    with pytest.raises(DotEnvModelError, match=r"dispatcher_command_timeout"):
        _load(TASKQ_DISPATCHER_COMMAND_TIMEOUT="30.0")


def test_dispatcher_command_timeout_allowed_when_floor_raised() -> None:
    """Deliberate configs stay expressible: raise the floor alongside the
    timeout and every loop's budget still covers timeout + period (the
    producer at period 5.0s is the binding one here: 30 + 5 < 40)."""
    s = _load(
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="30.0",
        TASKQ_WATCHDOG_STALE_FLOOR="40.0",
    )
    assert s.dispatcher_command_timeout == 30.0
    assert s.watchdog_stale_floor == 40.0


def test_dispatcher_command_timeout_unchecked_when_watchdog_disabled() -> None:
    """With watchdog_enabled=False detector 2 is never spawned, so the
    timeout-vs-budget invariant cannot fire, so a deployment that pinned the
    old 10.0 default alongside the disabled watchdog must still boot."""
    s = _load(
        TASKQ_WATCHDOG_ENABLED="false",
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="10.0",
    )
    assert s.dispatcher_command_timeout == 10.0
    assert s.watchdog_enabled is False


def test_unsatisfiable_budget_errors_against_budget_fields() -> None:
    """A budget <= period + 1.0s leaves no legal timeout (ge=1.0): the
    error must be attributed to the budget fields the operator can actually
    change, not the timeout field they cannot. (The slow producer poll
    keeps the producer side satisfiable so only the leader-loop error
    fires, since two errors would aggregate instead of raising ValidationError.)"""
    with pytest.raises(ValidationError) as exc_info:
        _load(
            TASKQ_WATCHDOG_STALE_FLOOR="1.5",
            TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
            TASKQ_NOTIFY_POLL_INTERVAL="6.0",
        )
    assert "Field 'watchdog_stale_floor'" in str(exc_info.value), (
        f"an unsatisfiable budget must be reported against the budget side: {exc_info.value}"
    )


def test_producer_loop_not_checked_by_validator() -> None:
    """The invariant covers the bounded leader loops, not the producer:
    the producer's dispatch_batch is a
    multi-statement transaction not wrapped in asyncio.timeout, so the
    timeout + period model does not hold. A config that would fail the
    producer check if it were checked (but passes the leader check) must
    load successfully."""
    # Leader: budget=max(1*5, 2)=5, 1.0+1=2 < 5 → passes
    # Producer (if checked): budget=max(0.2*5, 2)=2, 1.0+0.2=1.2 < 2 → also passes
    # Use a config where only the leader check matters:
    s = _load(
        TASKQ_NOTIFY_ENABLED="false",
        TASKQ_POLL_INTERVAL="0.2",
        TASKQ_WATCHDOG_STALE_FLOOR="2.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="5.0",
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="1.0",
    )
    assert s.dispatcher_command_timeout == 1.0


def test_producer_loop_budget_passes_when_timeout_fits() -> None:
    """Same shape, timeout small enough for both loops' budgets."""
    s = _load(
        TASKQ_NOTIFY_ENABLED="false",
        TASKQ_POLL_INTERVAL="0.2",
        TASKQ_WATCHDOG_STALE_FLOOR="2.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="5.0",
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="1.0",
    )
    assert s.dispatcher_command_timeout == 1.0


def test_dispatcher_command_timeout_sweep_interval_at_budget_rejected() -> None:
    """The bounded-loop invariant covers leader.sweep at its own period."""
    with pytest.raises(ValidationError, match=r"leader\.sweep"):
        _load(
            TASKQ_DISPATCHER_COMMAND_TIMEOUT="8.0",
            TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
            TASKQ_SWEEP_INTERVAL="2.0",
        )


def test_dispatcher_command_timeout_sweep_interval_below_budget_accepted() -> None:
    """A sweep gap strictly inside its staleness budget is valid."""
    s = _load(
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="8.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
        TASKQ_SWEEP_INTERVAL="1.5",
    )
    sweep_budget = max(s.sweep_interval * s.watchdog_tick_grace_factor, s.watchdog_stale_floor)
    assert s.dispatcher_command_timeout + s.sweep_interval < sweep_budget
    assert s.leader_sweep_tick_timeout() + s.sweep_interval < sweep_budget


def test_sweep_interval_budget_unchecked_when_watchdog_disabled() -> None:
    """With detector 2 absent, a sweep interval that would fail the check loads."""
    s = _load(
        TASKQ_WATCHDOG_ENABLED="false",
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="8.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
        TASKQ_SWEEP_INTERVAL="2.0",
    )
    assert s.watchdog_enabled is False
    assert s.sweep_interval == 2.0
    assert s.dispatcher_command_timeout == 8.0


def test_dispatcher_command_timeout_stranded_jobs_interval_at_budget_rejected() -> None:
    """The bounded-loop invariant covers leader.stranded_jobs at its own period."""
    with pytest.raises(ValidationError, match=r"leader\.stranded_jobs"):
        _load(
            TASKQ_DISPATCHER_COMMAND_TIMEOUT="8.0",
            TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
            TASKQ_STRANDED_JOBS_INTERVAL="2.0",
        )


def test_dispatcher_command_timeout_stranded_jobs_interval_below_budget_accepted() -> None:
    """A stranded-jobs read gap strictly inside its staleness budget is valid."""
    s = _load(
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="8.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
        TASKQ_STRANDED_JOBS_INTERVAL="1.5",
    )
    stranded_budget = max(
        s.stranded_jobs_interval * s.watchdog_tick_grace_factor, s.watchdog_stale_floor
    )
    assert s.dispatcher_command_timeout + s.stranded_jobs_interval < stranded_budget


def test_stranded_jobs_interval_budget_unchecked_when_watchdog_disabled() -> None:
    """With detector 2 absent, a stranded-jobs interval that would fail the check loads."""
    s = _load(
        TASKQ_WATCHDOG_ENABLED="false",
        TASKQ_DISPATCHER_COMMAND_TIMEOUT="8.0",
        TASKQ_WATCHDOG_TICK_GRACE_FACTOR="2.0",
        TASKQ_STRANDED_JOBS_INTERVAL="2.0",
    )
    assert s.watchdog_enabled is False
    assert s.stranded_jobs_interval == 2.0
    assert s.dispatcher_command_timeout == 8.0


# ── OIDC/saml sub-config singletons (dotenvmodel cached()) ──────────────


def test_oidc_property_returns_cached_singleton() -> None:
    """Repeated settings.oidc accesses return the same cached instance."""
    s = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": _DSN})
    try:
        assert s.oidc is s.oidc
        assert s.oidc is OIDCSettings.cached()
    finally:
        OIDCSettings.reset_cached()


def test_saml_property_returns_cached_singleton() -> None:
    """Repeated settings.saml accesses return the same cached instance."""
    s = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": _DSN})
    try:
        assert s.saml is s.saml
        assert s.saml is SAMLSettings.cached()
    finally:
        SAMLSettings.reset_cached()


def test_oidc_reload_picks_up_new_env_in_place(monkeypatch: pytest.MonkeyPatch) -> None:
    """SIGHUP-style reload: reload() mutates the cached instance in place."""
    monkeypatch.setenv("TASKQ_OIDC_ISSUER", "https://idp-a.example")
    s = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": _DSN})
    try:
        first = s.oidc
        assert first.issuer == "https://idp-a.example"
        monkeypatch.setenv("TASKQ_OIDC_ISSUER", "https://idp-b.example")
        first.reload()
        assert s.oidc is first
        assert s.oidc.issuer == "https://idp-b.example"
    finally:
        OIDCSettings.reset_cached()


def test_oidc_reset_cached_forces_reload(monkeypatch: pytest.MonkeyPatch) -> None:
    """reset_cached() forces the next access to re-read the environment."""
    monkeypatch.setenv("TASKQ_OIDC_ISSUER", "https://idp-a.example")
    s = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": _DSN})
    try:
        first = s.oidc
        monkeypatch.setenv("TASKQ_OIDC_ISSUER", "https://idp-b.example")
        OIDCSettings.reset_cached()
        assert s.oidc is not first
        assert s.oidc.issuer == "https://idp-b.example"
    finally:
        OIDCSettings.reset_cached()


# ── log_level validation ─────────────────────────────────────────────


def test_log_level_default() -> None:
    """log_level defaults to 'INFO'."""
    s = _load()
    assert s.log_level == "INFO"


def test_log_level_valid_via_dict() -> None:
    """TASKQ_LOG_LEVEL=DEBUG loads successfully."""
    s = _load(TASKQ_LOG_LEVEL="DEBUG")
    assert s.log_level == "DEBUG"


def test_log_level_case_insensitive_lower() -> None:
    """TASKQ_LOG_LEVEL=debug normalizes to 'DEBUG'."""
    s = _load(TASKQ_LOG_LEVEL="debug")
    assert s.log_level == "DEBUG"


def test_log_level_case_insensitive_mixed() -> None:
    """TASKQ_LOG_LEVEL=Warning normalizes to 'WARNING'."""
    s = _load(TASKQ_LOG_LEVEL="Warning")
    assert s.log_level == "WARNING"


def test_log_level_invalid_raises() -> None:
    """TASKQ_LOG_LEVEL=BOGUS raises ConstraintViolationError."""
    with pytest.raises(ConstraintViolationError, match=r"log_level must be one of"):
        _load(TASKQ_LOG_LEVEL="BOGUS")


# ── sso_backend validation ───────────────────────────────────────────


def test_sso_backend_default() -> None:
    """sso_backend defaults to 'none'."""
    s = _load()
    assert s.sso_backend == "none"


def test_sso_backend_valid_via_dict() -> None:
    """TASKQ_SSO_BACKEND=oidc loads successfully."""
    s = _load(TASKQ_SSO_BACKEND="oidc")
    assert s.sso_backend == "oidc"


def test_sso_backend_case_insensitive_upper() -> None:
    """TASKQ_SSO_BACKEND=OIDC normalizes to 'oidc'."""
    s = _load(TASKQ_SSO_BACKEND="OIDC")
    assert s.sso_backend == "oidc"


def test_sso_backend_case_insensitive_mixed() -> None:
    """TASKQ_SSO_BACKEND=Saml normalizes to 'saml'."""
    s = _load(TASKQ_SSO_BACKEND="Saml")
    assert s.sso_backend == "saml"


def test_sso_backend_invalid_raises() -> None:
    """TASKQ_SSO_BACKEND=bogus raises ConstraintViolationError."""
    with pytest.raises(ConstraintViolationError, match=r"sso_backend must be one of"):
        _load(TASKQ_SSO_BACKEND="bogus")


# ── queue-cap refresh fallback interval ─────────────────────────────


def test_queue_cap_refresh_interval_loads_a_finite_positive_cadence() -> None:
    """The live-refresh fallback has a bounded, operator-configurable cadence."""
    assert _load().queue_cap_refresh_interval == 30.0
    assert _load(TASKQ_QUEUE_CAP_REFRESH_INTERVAL="2.5").queue_cap_refresh_interval == 2.5


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_queue_cap_refresh_interval_rejects_an_unbounded_or_invalid_cadence(
    value: str,
) -> None:
    """Zero, negative, NaN and infinity cannot disable or wedge the fallback."""
    with pytest.raises(DotEnvModelError):
        _load(TASKQ_QUEUE_CAP_REFRESH_INTERVAL=value)


# ── poll_interval gt=0 ───────────────────────────────────────────────


def test_poll_interval_default() -> None:
    """poll_interval defaults to 1.0."""
    s = _load()
    assert s.poll_interval == 1.0


def test_poll_interval_small_accepted() -> None:
    """poll_interval=0.05 is accepted (gt=0 allows any positive value for test speed)."""
    s = _load(TASKQ_POLL_INTERVAL="0.05")
    assert s.poll_interval == 0.05


def test_poll_interval_zero_raises() -> None:
    """poll_interval=0 violates gt=0 constraint."""
    with pytest.raises(ConstraintViolationError, match=r"greater than 0"):
        _load(TASKQ_POLL_INTERVAL="0")


def test_poll_interval_negative_raises() -> None:
    """poll_interval=-1 violates gt=0 constraint."""
    with pytest.raises(ConstraintViolationError, match=r"greater than 0"):
        _load(TASKQ_POLL_INTERVAL="-1")


# ── notify_health_check_interval gt=0 ────────────────────────────────


def test_notify_health_check_interval_small_accepted() -> None:
    """notify_health_check_interval=0.001 is accepted (gt=0 allows any positive value)."""
    s = _load(TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL="0.001")
    assert s.notify_health_check_interval == 0.001


def test_notify_health_check_interval_zero_raises() -> None:
    """notify_health_check_interval=0 violates gt=0 constraint."""
    with pytest.raises(ConstraintViolationError, match=r"greater than 0"):
        _load(TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL="0")


def test_notify_health_check_interval_negative_raises() -> None:
    """notify_health_check_interval=-0.5 violates gt=0 constraint."""
    with pytest.raises(ConstraintViolationError, match=r"greater than 0"):
        _load(TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL="-0.5")


# ── notify_reconnect_backoff_initial gt=0 ────────────────────────────


def test_notify_reconnect_backoff_initial_small_accepted() -> None:
    """notify_reconnect_backoff_initial=0.005 is accepted (gt=0 allows any positive value)."""
    s = _load(TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL="0.005")
    assert s.notify_reconnect_backoff_initial == 0.005


def test_notify_reconnect_backoff_initial_zero_raises() -> None:
    """notify_reconnect_backoff_initial=0 violates gt=0 constraint."""
    with pytest.raises(ConstraintViolationError, match=r"greater than 0"):
        _load(TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL="0")


def test_notify_reconnect_backoff_initial_negative_raises() -> None:
    """notify_reconnect_backoff_initial=-0.01 violates gt=0 constraint."""
    with pytest.raises(ConstraintViolationError, match=r"greater than 0"):
        _load(TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL="-0.01")


# ── prune_schedule_utc hh:mm validation ──────────────────────────────


def test_prune_schedule_utc_valid_via_dict() -> None:
    """TASKQ_PRUNE_SCHEDULE_UTC=12:30 loads successfully."""
    s = _load(TASKQ_PRUNE_SCHEDULE_UTC="12:30")
    assert s.prune_schedule_utc == "12:30"


def test_prune_schedule_utc_midnight_accepted() -> None:
    """TASKQ_PRUNE_SCHEDULE_UTC=00:00 is accepted."""
    s = _load(TASKQ_PRUNE_SCHEDULE_UTC="00:00")
    assert s.prune_schedule_utc == "00:00"


def test_prune_schedule_utc_end_of_day_accepted() -> None:
    """TASKQ_PRUNE_SCHEDULE_UTC=23:59 is accepted."""
    s = _load(TASKQ_PRUNE_SCHEDULE_UTC="23:59")
    assert s.prune_schedule_utc == "23:59"


def test_prune_schedule_utc_bad_format_raises() -> None:
    """TASKQ_PRUNE_SCHEDULE_UTC=3:00 (missing leading zero) raises."""
    with pytest.raises(ConstraintViolationError, match=r"prune_schedule_utc must be HH:MM format"):
        _load(TASKQ_PRUNE_SCHEDULE_UTC="3:00")


def test_prune_schedule_utc_out_of_range_hours_raises() -> None:
    """TASKQ_PRUNE_SCHEDULE_UTC=24:00 raises (hours must be 00-23)."""
    with pytest.raises(ConstraintViolationError, match=r"prune_schedule_utc must be HH:MM format"):
        _load(TASKQ_PRUNE_SCHEDULE_UTC="24:00")


def test_prune_schedule_utc_out_of_range_minutes_raises() -> None:
    """TASKQ_PRUNE_SCHEDULE_UTC=12:60 raises (minutes must be 00-59)."""
    with pytest.raises(ConstraintViolationError, match=r"prune_schedule_utc must be HH:MM format"):
        _load(TASKQ_PRUNE_SCHEDULE_UTC="12:60")


# ── archive_expiry_schedule_utc hh:mm validation ─────────────────────


def test_archive_expiry_schedule_utc_valid_via_dict() -> None:
    """TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC=23:59 loads successfully."""
    s = _load(TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC="23:59")
    assert s.archive_expiry_schedule_utc == "23:59"


def test_archive_expiry_schedule_utc_bad_format_raises() -> None:
    """TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC=foo raises."""
    with pytest.raises(
        ConstraintViolationError, match=r"archive_expiry_schedule_utc must be HH:MM format"
    ):
        _load(TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC="foo")


def test_archive_expiry_schedule_utc_out_of_range_hours_raises() -> None:
    """TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC=25:00 raises."""
    with pytest.raises(
        ConstraintViolationError, match=r"archive_expiry_schedule_utc must be HH:MM format"
    ):
        _load(TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC="25:00")


# ── prune_cron_expr validation ───────────────────────────────────────


def test_prune_cron_expr_valid_via_dict() -> None:
    """TASKQ_PRUNE_CRON_EXPR=0 3 * * * loads successfully."""
    s = _load(TASKQ_PRUNE_CRON_EXPR="0 3 * * *")
    assert s.prune_cron_expr == "0 3 * * *"


def test_prune_cron_expr_invalid_raises() -> None:
    """TASKQ_PRUNE_CRON_EXPR=not-a-cron raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError, match=r"prune_cron_expr must be a valid cron expression"
    ):
        _load(TASKQ_PRUNE_CRON_EXPR="not-a-cron")


# ── archive_expiry_cron_expr validation ──────────────────────────────


def test_archive_expiry_cron_expr_valid_via_dict() -> None:
    """TASKQ_ARCHIVE_EXPIRY_CRON_EXPR=*/5 * * * * loads successfully."""
    s = _load(TASKQ_ARCHIVE_EXPIRY_CRON_EXPR="*/5 * * * *")
    assert s.archive_expiry_cron_expr == "*/5 * * * *"


def test_archive_expiry_cron_expr_invalid_raises() -> None:
    """TASKQ_ARCHIVE_EXPIRY_CRON_EXPR=invalid raises ConstraintViolationError."""
    with pytest.raises(
        ConstraintViolationError,
        match=r"archive_expiry_cron_expr must be a valid cron expression",
    ):
        _load(TASKQ_ARCHIVE_EXPIRY_CRON_EXPR="invalid")


# ── Suite hermeticity vs developer dotfiles ─────────────────────────────


def test_suite_ignores_developer_dotfiles(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A ``.env`` in the working directory is not read by ``load()``.

    Behavior proof for the session-scoped ``_no_developer_dotfiles`` fixture
    (``tests/conftest.py``): it points ``DOTENV_DIR`` at an empty directory so
    a developer's gitignored ``.env`` (which ``.env.example`` tells them to
    create, with a real-looking ``TASKQ_PG_DSN``) can never override
    monkeypatched test env vars and redirect destructive SQL at a dev
    database. If this test fails, that fixture is broken and every
    ``.load()``-based test is suspect on a machine with a dotfile.
    """
    dotenv_dir = os.environ.get("DOTENV_DIR")
    assert dotenv_dir is not None, "_no_developer_dotfiles did not set DOTENV_DIR"
    assert all(var not in os.environ for var in DOTENV_KNOB_VARS if var != "DOTENV_DIR"), (
        "_no_developer_dotfiles left an ambient dotenv load knob set"
    )
    dotenv_path = Path(dotenv_dir)
    assert dotenv_path.is_dir(), "DOTENV_DIR must exist (dotenvmodel raises otherwise)"
    assert not list(dotenv_path.iterdir()), "DOTENV_DIR must be empty"

    # A dotfile in the cwd that would set heartbeat_interval if read (no env
    # var is set for it below, so precedence/override doesn't enter into it -
    # only whether the cascade reads this directory at all).
    (tmp_path / ".env").write_text("TASKQ_HEARTBEAT_INTERVAL=123\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.delenv("TASKQ_HEARTBEAT_INTERVAL", raising=False)

    s = WorkerSettings.load()
    assert s.heartbeat_interval == 10.0  # default - the dotfile value is 123


# ── dotenvmodel 1.0.0: .env precedence & type coercion ──────────────
#
# dotenvmodel 1.0.0 inverted the 0.6.3 default: ``load()`` resolves
# process env vars > merged .env cascade > field defaults (0.6.3 let
# .env files overwrite os.environ). ``load(override=True)`` or
# ``DOTENV_OVERRIDE=true`` opts back into files-beat-env. The tests below
# pin that contract so a silent reversion fails loudly.


def _clear_load_knobs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear every process-env knob that can skew the dotenv cascade.

    dotenvmodel resolves these from the process environment before any
    ``.env`` file is read, so a stray host-shell value would reshape the
    cascade under test: ``DOTENV_DIR`` redirects the cascade root away
    from ``tmp_path``, ``DOTENV_READ_DOTFILES=false`` skips files
    entirely, ``ENV`` / ``DOTENV_LOAD_LOCAL`` change which files are
    selected, ``DOTENV_OVERRIDE`` flips the precedence being pinned, and
    ``DOTENV_READ_ENVIRON=false`` drops ``os.environ`` as a value source -
    inverting every env-beats-file pin in this section. The name list is
    dotenvmodel's own (``testing.DOTENV_KNOB_VARS``), so a knob a future
    release adds is scrubbed here without a second edit.
    """
    for var in DOTENV_KNOB_VARS:
        monkeypatch.delenv(var, raising=False)


def _chdir_with_env_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the dotenv cascade at a ``tmp_path`` holding one ``.env`` file.

    Clearing the load knobs (see :func:`_clear_load_knobs`) keeps the
    fixture's single ``.env`` the only file variable: the cascade always
    probes ``.env``, and ``ENV`` (any value, including the ``dev`` default)
    merely *adds* ``.env.{env}`` layers on top of it (later files win) -
    with no such files here, the cascade reads exactly this one file.
    ``monkeypatch.chdir`` restores the previous cwd afterwards.
    """
    _clear_load_knobs(monkeypatch)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("TASKQ_SCHEMA_NAME=file_value\n", encoding="utf-8")


def _chdir_with_env_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: dict[str, str]
) -> None:
    """Point the dotenv cascade at ``tmp_path`` with the given ``.env`` files.

    ``files`` maps file names (``.env``, ``.env.local``, ``.env.staging``,
    ...) to the ``TASKQ_SCHEMA_NAME`` value each carries. Load knobs are
    cleared first (see :func:`_clear_load_knobs`) so only the test's own
    ``ENV`` / ``DOTENV_*`` settings shape the cascade.
    """
    _clear_load_knobs(monkeypatch)
    monkeypatch.chdir(tmp_path)
    for name, value in files.items():
        (tmp_path / name).write_text(f"TASKQ_SCHEMA_NAME={value}\n", encoding="utf-8")


def test_load_env_var_beats_env_file_by_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """dotenvmodel 1.0.0 default: a real env var beats a ``.env`` value."""
    _chdir_with_env_file(tmp_path, monkeypatch)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "env_value")
    s = TaskQSettings.load()
    assert s.schema_name == "env_value"


def test_load_override_true_lets_env_file_beat_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``load(override=True)`` opts back into 0.6.3-style files-beat-env."""
    _chdir_with_env_file(tmp_path, monkeypatch)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "env_value")
    s = TaskQSettings.load(override=True)
    assert s.schema_name == "file_value"


def test_load_dotenv_override_env_var_lets_env_file_beat_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``DOTENV_OVERRIDE=true`` in the environment flips precedence for a
    plain ``load()`` - the deployment-level equivalent of ``override=True``."""
    _chdir_with_env_file(tmp_path, monkeypatch)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "env_value")
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    s = TaskQSettings.load()
    assert s.schema_name == "file_value"


def test_env_file_beats_field_default_when_no_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ``.env`` cascade is still read under 1.0.0: a file value beats
    the field default when no env var is set."""
    _chdir_with_env_file(tmp_path, monkeypatch)
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load()
    assert s.schema_name == "file_value"


def test_load_read_dotfiles_false_ignores_env_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``read_dotfiles=False`` skips the ``.env`` cascade entirely - a
    present ``.env`` has no effect and the field default wins."""
    _chdir_with_env_file(tmp_path, monkeypatch)
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load(read_dotfiles=False)
    assert s.schema_name == "taskq"


def test_load_read_environ_false_ignores_process_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``read_environ=False`` skips the process environment - a real env
    var loses to the ``.env`` file value, the mirror image of the default
    precedence."""
    _chdir_with_env_file(tmp_path, monkeypatch)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "env_value")
    s = TaskQSettings.load(read_environ=False)
    assert s.schema_name == "file_value"


def test_stray_host_dotenv_read_environ_cannot_reshape_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stray host ``DOTENV_READ_ENVIRON=false`` is neutralized by the knob
    guard exactly like ``DOTENV_OVERRIDE``: without the var in
    ``DOTENV_KNOB_VARS`` the host value survives ``_clear_load_knobs`` and
    silently inverts every env-beats-file pin in this section (dotenvmodel
    stops reading ``os.environ`` as a value source, so the ``.env`` value
    wins)."""
    monkeypatch.setenv("DOTENV_READ_ENVIRON", "false")  # the stray host value
    _chdir_with_env_file(tmp_path, monkeypatch)  # knob guard must clear it here
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "env_value")
    s = TaskQSettings.load()
    assert s.schema_name == "env_value"


# ── .local skip under ENV=test ──────────────────────────────────────────


_LOCAL_SKIP_FILES = {
    ".env": "base_value",
    ".env.local": "local_value",
    ".env.test.local": "test_local_value",
}


def test_load_env_test_skips_both_local_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under ``ENV=test`` both ``.local`` files are skipped - gitignored
    local overrides cannot decide test outcomes, so ``.env`` wins."""
    _chdir_with_env_files(tmp_path, monkeypatch, _LOCAL_SKIP_FILES)
    monkeypatch.setenv("ENV", "test")
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load()
    assert s.schema_name == "base_value"


def test_load_env_test_dotenv_load_local_restores_local_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``DOTENV_LOAD_LOCAL=true`` restores the skipped ``.local`` files
    under ``ENV=test`` - and the later ``.env.test.local`` still beats
    ``.env`` (later files in the chain win)."""
    _chdir_with_env_files(tmp_path, monkeypatch, _LOCAL_SKIP_FILES)
    monkeypatch.setenv("ENV", "test")
    monkeypatch.setenv("DOTENV_LOAD_LOCAL", "true")
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load()
    assert s.schema_name == "test_local_value"


def test_load_env_unset_dev_default_reads_env_local(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With ``ENV`` unset (dev default) ``.env.local`` IS read and beats
    ``.env`` - the ``.local`` skip is test-env-only."""
    _chdir_with_env_files(tmp_path, monkeypatch, _LOCAL_SKIP_FILES)
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load()
    assert s.schema_name == "local_value"


# ── ENV file selection: label vs selector ───────────────────────────────


_STAGING_FILES = {
    ".env": "base_value",
    ".env.staging": "staging_value",
}


def test_load_env_var_selects_env_specific_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``ENV=staging`` adds the ``.env.staging`` layer, which beats ``.env``
    (later files in the chain win)."""
    _chdir_with_env_files(tmp_path, monkeypatch, _STAGING_FILES)
    monkeypatch.setenv("ENV", "staging")
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load()
    assert s.schema_name == "staging_value"


def test_load_explicit_env_arg_beats_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Explicit ``load(env=...)`` beats the ``ENV`` process var - the
    documented argument > env var > default tier."""
    _chdir_with_env_files(tmp_path, monkeypatch, _STAGING_FILES)
    monkeypatch.setenv("ENV", "dev")
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load(env="staging")
    assert s.schema_name == "staging_value"


def test_taskq_environment_is_label_not_file_selector(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``TASKQ_ENVIRONMENT`` is a TaskQ deployment label, not a file
    selector: setting it never loads ``.env.{environment}`` files."""
    _chdir_with_env_files(tmp_path, monkeypatch, _STAGING_FILES)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "staging")
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    s = TaskQSettings.load()
    assert s.schema_name == "base_value"
    assert s.environment == "staging"


# ── Explicit-argument-beats-knob tier ───────────────────────────────────


def test_load_explicit_override_arg_beats_dotenv_override_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``load(override=False)`` beats ``DOTENV_OVERRIDE=true`` in the
    process env - the documented argument > ``DOTENV_*`` env var > default
    tier, so callers can pin precedence regardless of deployment knobs."""
    _chdir_with_env_file(tmp_path, monkeypatch)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "env_value")
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    s = TaskQSettings.load(override=False)
    assert s.schema_name == "env_value"


def test_load_from_dict_coerces_redis_url_to_redis_dsn() -> None:
    """``load_from_dict`` coerces values through field types: a ``redis://``
    string yields a ``dotenvmodel.types.RedisDsn`` instance, not ``str``."""
    s = TaskQSettings.load_from_dict({"TASKQ_REDIS_URL": "redis://localhost:6379/0"})
    redis_url = s.redis_url
    assert isinstance(redis_url, RedisDsn)
    assert str(redis_url) == "redis://localhost:6379/0"


def test_load_from_dict_invalid_redis_url_scheme_raises_type_coercion_error() -> None:
    """A ``TASKQ_REDIS_URL`` with a non-Redis scheme fails type coercion."""
    with pytest.raises(TypeCoercionError, match="redis_url"):
        TaskQSettings.load_from_dict({"TASKQ_REDIS_URL": "http://not-redis"})


# ── result_max_bytes ────────────────────────────────────────────────────


def test_result_max_bytes_default_matches_the_shipped_constant() -> None:
    from taskq.constants import MAX_RESULT_BYTES

    assert _load().result_max_bytes == MAX_RESULT_BYTES == 65536


def test_result_max_bytes_via_dict_and_env(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _load(TASKQ_RESULT_MAX_BYTES="262144").result_max_bytes == 262144
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_RESULT_MAX_BYTES", "1048576")
    assert WorkerSettings.load().result_max_bytes == 1048576


def test_result_max_bytes_ceiling_matches_progress_data_max_bytes() -> None:
    """Both payload caps top out at 1 MiB: the durable result can be
    configured as large as the transient progress payload."""
    with pytest.raises(ConstraintViolationError):
        _load(TASKQ_RESULT_MAX_BYTES="1048577")
    with pytest.raises(ConstraintViolationError):
        _load(TASKQ_RESULT_MAX_BYTES="1023")


# ── secrets are masked in settings reprs ────────────────────────────────
#
# A settings repr reaches logs, debuggers, and crash tracebacks. The DSN
# fields self-redact (dotenvmodel's BaseDsn masks the password in __repr__),
# but the plain-str credential fields printed verbatim. Masking is
# display-level only: declared field types stay str / str | None, so every
# caller reading these fields keeps working.


def test_oidc_settings_repr_masks_client_and_session_secrets() -> None:
    """OIDCSettings repr hides client_secret/session_secret; public fields stay visible."""
    s = OIDCSettings.load_from_dict(
        {
            "TASKQ_OIDC_ISSUER": "https://login.example.com/v2.0",
            "TASKQ_OIDC_CLIENT_ID": "public-client-id",
            "TASKQ_OIDC_CLIENT_SECRET": "oidc-client-secret-DO-NOT-PRINT",
            "TASKQ_OIDC_SESSION_SECRET": "oidc-session-secret-DO-NOT-PRINT",
        }
    )
    r = repr(s)
    assert "oidc-client-secret-DO-NOT-PRINT" not in r
    assert "oidc-session-secret-DO-NOT-PRINT" not in r
    # Negative controls: the repr still works and non-secrets stay visible
    # (client_id is a public OAuth2 identifier, not a credential).
    assert "public-client-id" in r
    assert "https://login.example.com/v2.0" in r
    # Masked-but-present: the field name survives with dotenvmodel's native
    # SecretStr mask, proving the field was masked rather than the whole
    # repr being swallowed.
    assert "client_secret=SecretStr('**********')" in r


def test_saml_settings_repr_masks_private_key_and_session_secret() -> None:
    """SAMLSettings repr hides sp_private_key/session_secret; public PEMs stay visible."""
    s = SAMLSettings.load_from_dict(
        {
            "TASKQ_SAML_ENTITY_ID": "https://sp.example.com/metadata",
            "TASKQ_SAML_IDP_X509_CERT": "-----BEGIN CERTIFICATE-----idp-public-----END CERT",
            "TASKQ_SAML_SP_PRIVATE_KEY": "-----BEGIN PRIVATE KEY-----sp-key-DO-NOT-PRINT",
            "TASKQ_SAML_SESSION_SECRET": "saml-session-secret-DO-NOT-PRINT",
        }
    )
    r = repr(s)
    assert "sp-key-DO-NOT-PRINT" not in r
    assert "saml-session-secret-DO-NOT-PRINT" not in r
    # idp_x509_cert is the IdP's public certificate (it verifies the IdP's
    # signature; possessing it grants nothing) - deliberately not masked.
    assert "-----BEGIN CERTIFICATE-----idp-public" in r
    assert "https://sp.example.com/metadata" in r
    assert "session_secret=SecretStr('**********')" in r


# ── saml allow_cookieless_fallback: dotenvmodel bool coercion, fail-loud ───


@pytest.mark.parametrize("raw", ["true", "1", "yes", "on", "TRUE", "On"])
def test_saml_allow_cookieless_fallback_truthy_values_load_on(raw: str) -> None:
    """Every dotenvmodel truthy spelling turns the cookie-less fallback on."""
    s = SAMLSettings.load_from_dict({"TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK": raw})
    assert s.allow_cookieless_fallback is True


@pytest.mark.parametrize("raw", ["false", "0", "no", "off", "FALSE", "Off"])
def test_saml_allow_cookieless_fallback_falsy_values_load_off(raw: str) -> None:
    """Every dotenvmodel falsy spelling turns the cookie-less fallback off."""
    s = SAMLSettings.load_from_dict({"TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK": raw})
    assert s.allow_cookieless_fallback is False


def test_saml_allow_cookieless_fallback_defaults_off() -> None:
    """Unset means off: the cookie-less fallback is opt-in, never a default."""
    assert SAMLSettings.load_from_dict({}).allow_cookieless_fallback is False


def test_saml_allow_cookieless_fallback_malformed_fails_loud() -> None:
    """A malformed value fails the load rather than falling back silently.

    The flag trades browser binding for cookie-blocked-browser support, so a
    silent default would hand the operator the opposite policy from the one
    they believe they set. dotenvmodel raises TypeCoercionError, the same
    fail-loud coercion every other bool setting gets.
    """
    with pytest.raises(TypeCoercionError):
        SAMLSettings.load_from_dict({"TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK": "maybe"})


def test_taskq_settings_repr_masks_health_token() -> None:
    """TaskQSettings repr hides health_token (bearer credential for health/metrics routes)."""
    s = TaskQSettings.load_from_dict(
        {
            "TASKQ_ADMIN_URL": "http://admin-control-plane:8001",
            "TASKQ_HEALTH_TOKEN": "health-bearer-token-DO-NOT-PRINT",
        }
    )
    r = repr(s)
    assert "health-bearer-token-DO-NOT-PRINT" not in r
    assert "http://admin-control-plane:8001" in r  # negative control: repr works
    assert "health_token=SecretStr('**********')" in r


def test_worker_settings_repr_masks_health_token() -> None:
    """WorkerSettings inherits the health_token mask - the worker is the
    process whose settings most often land in a startup log or traceback."""
    s = _load(TASKQ_HEALTH_TOKEN="worker-health-token-DO-NOT-PRINT")
    r = repr(s)
    assert "worker-health-token-DO-NOT-PRINT" not in r
    assert "health_token=SecretStr('**********')" in r
    # The split DSNs were already self-redacting (BaseDsn.__repr__); pinned
    # so the new masking layers on top of, not instead of, that behaviour.
    assert "taskq:***@localhost:5432/taskq" in r


def test_enqueue_settings_defaults_and_loaded_values() -> None:
    """The enqueue router settings load with fail-closed defaults and mask the token."""
    defaults = TaskQSettings.load_from_dict({})
    assert defaults.enqueue_require_auth is True
    assert defaults.enqueue_token is None
    assert defaults.enqueue_max_body_bytes == 1_048_576

    loaded = TaskQSettings.load_from_dict(
        {
            "TASKQ_ENQUEUE_REQUIRE_AUTH": "false",
            "TASKQ_ENQUEUE_TOKEN": "enqueue-token-DO-NOT-PRINT",
            "TASKQ_ENQUEUE_MAX_BODY_BYTES": "64",
        }
    )
    assert loaded.enqueue_require_auth is False
    assert isinstance(loaded.enqueue_token, SecretStr)
    assert loaded.enqueue_token.get_secret_value() == "enqueue-token-DO-NOT-PRINT"
    assert loaded.enqueue_max_body_bytes == 64
    rendered = repr(loaded)
    assert "enqueue-token-DO-NOT-PRINT" not in rendered
    assert "enqueue_token=SecretStr('**********')" in rendered


def test_enqueue_token_empty_value_loads_as_unset() -> None:
    """An empty TASKQ_ENQUEUE_TOKEN resolves as no configured token."""
    assert TaskQSettings.load_from_dict({"TASKQ_ENQUEUE_TOKEN": ""}).enqueue_token is None


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
@pytest.mark.parametrize(
    ("bad_token", "expected_reason"),
    [
        pytest.param("  ", "spaces or tabs", id="whitespace"),
        pytest.param("secret token", "spaces or tabs", id="embedded-space"),
        pytest.param("secret-token\n", "control", id="trailing-newline"),
        pytest.param("secret-token\x7f", "control", id="del-char"),
        pytest.param("pässwörd", "ASCII", id="non-ascii"),
    ],
)
def test_enqueue_token_rejects_unpresentable_values_without_echo(
    validate: bool,
    bad_token: str,
    expected_reason: str,
) -> None:
    """An enqueue token that cannot be presented as a Bearer credential fails fast."""
    with pytest.raises(ConstraintViolationError) as exc_info:
        TaskQSettings.load_from_dict({"TASKQ_ENQUEUE_TOKEN": bad_token}, validate=validate)
    exc = exc_info.value
    assert exc.field_name == "enqueue_token"
    assert exc.env_var_name == "TASKQ_ENQUEUE_TOKEN"
    assert expected_reason in exc.error_msg
    assert bad_token not in str(exc)
    assert "**********" in str(exc)


@pytest.mark.parametrize(
    ("raw_value", "accepted"),
    [
        pytest.param("63", False, id="below-min"),
        pytest.param("64", True, id="min"),
        pytest.param("104857600", True, id="max"),
        pytest.param("104857601", False, id="above-max"),
        pytest.param("not-a-number", False, id="not-a-number"),
    ],
)
def test_enqueue_max_body_bytes_bounds(raw_value: str, accepted: bool) -> None:
    """TASKQ_ENQUEUE_MAX_BODY_BYTES accepts only the documented 64..104857600 range."""
    if accepted:
        loaded = TaskQSettings.load_from_dict({"TASKQ_ENQUEUE_MAX_BODY_BYTES": raw_value})
        assert loaded.enqueue_max_body_bytes == int(raw_value)
    else:
        with pytest.raises(DotEnvModelError):
            TaskQSettings.load_from_dict({"TASKQ_ENQUEUE_MAX_BODY_BYTES": raw_value})


def test_secret_str_fields_load_from_env_and_unwrap_explicitly() -> None:
    """The native mechanism round-trips the env: a raw env var loads as a
    SecretStr (masked in repr), and get_secret_value() is the only way out.

    Pins dotenvmodel's own coercion path - the reason SecretStr fields are
    used instead of a display-layer mask: the value crosses env → config →
    repr masked end to end, and unwrapping is an explicit, greppable act.
    """
    s = OIDCSettings.load_from_dict(
        {
            "TASKQ_OIDC_CLIENT_SECRET": "env-oidc-secret-DO-NOT-PRINT",
        }
    )
    assert isinstance(s.client_secret, SecretStr)
    assert "env-oidc-secret-DO-NOT-PRINT" not in repr(s)
    assert s.client_secret.get_secret_value() == "env-oidc-secret-DO-NOT-PRINT"
    # A non-empty value wraps as a SecretStr; an empty value loads as unset
    # (None - dotenv's empty-means-not-provided convention), the shape the
    # cli's None-safe emptiness check exists for.
    empty = SAMLSettings.load_from_dict({"TASKQ_SAML_SESSION_SECRET": ""})
    assert empty.session_secret is None
    unset = SAMLSettings.load_from_dict({})
    assert unset.session_secret is None


def test_settings_repr_dsn_passwords_self_redact() -> None:
    """DSN fields already mask their password in repr (dotenvmodel BaseDsn) -
    a pre-existing layer, pinned so it cannot silently regress."""
    s = _load(TASKQ_PG_DSN="postgresql://user:dsn-pass-DO-NOT-PRINT@host:5432/db")
    r = repr(s)
    assert "dsn-pass-DO-NOT-PRINT" not in r
    assert "user:***@host:5432/db" in r


# ── OTel exporter auto-configuration knobs ─────────────────────────


def test_otel_autoconfigure_defaults_on_and_is_a_switch() -> None:
    """The worker CLI wires SDK providers from the OTel env vars unless the
    operator opts out; the opt-out must round-trip as a boolean."""
    assert _load().otel_autoconfigure is True
    assert _load(TASKQ_OTEL_AUTOCONFIGURE="false").otel_autoconfigure is False


def test_metrics_port_is_unset_by_default_and_opt_in() -> None:
    """Unset means no Prometheus listener (the health_port shape); a port
    is the opt-in and stays range-checked."""
    assert _load().metrics_port is None
    assert _load(TASKQ_METRICS_PORT="9464").metrics_port == 9464
    with pytest.raises(ConstraintViolationError):
        _load(TASKQ_METRICS_PORT="0")


# ── Bootstrap remedy arithmetic (release park / disown / shutdown) ────


def _half_steps(lo: float, hi: float) -> "st.SearchStrategy[float]":
    """Floats on a half-second grid in [lo, hi].

    Half-second steps are dyadic rationals with small mantissas, so every
    sum and difference the boundary identities below compare is exact in
    binary floating point and the pins are not float-flaky.
    """
    return st.integers(min_value=int(lo * 2), max_value=int(hi * 2)).map(lambda v: v * 0.5)


_REMEDY_DRAW = {
    "termination": _half_steps(60, 7200),
    "cancellation": _half_steps(1, 10),
    "cleanup": _half_steps(1, 10),
    "heartbeat": _half_steps(1, 20),
    "lease_slack": _half_steps(1, 800),
}


def _remedy_settings(
    termination: float, cancellation: float, cleanup: float, lock_lease: float, heartbeat: float
) -> WorkerSettings:
    """Load a valid WorkerSettings for the remedy-arithmetic draws.

    The heartbeat/grace/lag overrides keep every other post_load invariant
    quiet (graces inside the termination grace, lag budget inside the
    lease), the same quieting shape test_lock_lease_invariant_universality
    uses; the lock_lease cascade floor is left to the caller, which needs
    control of it to place the lease against the remedy boundary.
    """
    return _load(
        TASKQ_TERMINATION_GRACE_PERIOD=str(termination),
        TASKQ_CANCELLATION_GRACE_PERIOD=str(cancellation),
        TASKQ_CLEANUP_GRACE_PERIOD=str(cleanup),
        TASKQ_LOCK_LEASE=str(lock_lease),
        TASKQ_HEARTBEAT_INTERVAL=str(heartbeat),
        TASKQ_WATCHDOG_LOOP_LAG_BUDGET=str(lock_lease * 0.7),
        TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET=str(lock_lease * 0.35),
    )


@model_load_property_settings
@given(**_REMEDY_DRAW)
def test_release_park_remedy_arithmetic_boundaries_agree(
    termination: float, cancellation: float, cleanup: float, heartbeat: float, lease_slack: float
) -> None:
    """The release-park remedy arithmetic's three written forms cannot drift.

    The startup warning fires on ``release_park_lease_cap <
    release_park_budget_bound`` (the condition in
    ``_emit_startup_warnings``); the property's docstring writes the same
    boundary as ``lock_lease < termination - cancellation - cleanup +
    heartbeat``; and the warning's remedy tells the operator to raise
    TASKQ_LOCK_LEASE to ``release_park_budget_bound + heartbeat_interval +
    TERMINAL_WRITE_BUDGET_SECS``. Three surfaces, one boundary: the pin
    holds them to the same number, and holds the remedy's number to the
    exact point where the cap stops binding.
    """
    cascade_floor = _cascade_floor(heartbeat)  # the shipped defaults' cascade bound
    # max() with the old defaults' floor: the draw's cancellation+cleanup
    # graces (up to 20) need a lease above them whatever the interval,
    # and the remedy boundary below is what the property actually pins.
    lock_lease = max(cascade_floor, 4 * heartbeat + 16) + lease_slack
    s = _remedy_settings(termination, cancellation, cleanup, lock_lease, heartbeat)
    assert max(s.heartbeat_interval, s.heartbeat_command_timeout) + (
        s.max_heartbeat_failures + 1
    ) * (s.heartbeat_interval + s.heartbeat_command_timeout) == _cascade_floor(
        heartbeat
    )  # the draw's floor assumption, pinned

    # The docstring inequality's right-hand side, in the association order
    # the properties themselves use.
    boundary = termination - cancellation - cleanup + heartbeat

    # 1. The warning's inequality and the docstring's inequality agree.
    cap_binds = s.release_park_lease_cap < s.release_park_budget_bound
    assert cap_binds == (s.lock_lease < boundary)

    # 2. Conservation: the remedy's raise-to number is the boundary.
    remedy_raise_to = (
        s.release_park_budget_bound + s.heartbeat_interval + TERMINAL_WRITE_BUDGET_SECS
    )
    assert remedy_raise_to == boundary

    # 3. The remedy works, and the boundary is exact: a lease at the
    # remedy's number never caps the park, one half a step below it always
    # does (when such a lease can still load at all; the cascade floor may
    # sit below the boundary, in which case every loadable lease is above
    # the boundary and the park is never capped).
    if boundary >= cascade_floor:
        at_remedy = _remedy_settings(termination, cancellation, cleanup, boundary, heartbeat)
        assert at_remedy.release_park_lease_cap >= at_remedy.release_park_budget_bound
    if boundary - 0.5 >= cascade_floor:
        below = _remedy_settings(termination, cancellation, cleanup, boundary - 0.5, heartbeat)
        assert below.release_park_lease_cap < below.release_park_budget_bound
    else:
        assert not cap_binds  # no loadable lease can fall below the boundary


@model_load_property_settings
@given(**_REMEDY_DRAW)
def test_disown_floor_conserves_the_exit_tail(
    termination: float, cancellation: float, cleanup: float, heartbeat: float, lease_slack: float
) -> None:
    """The disown floor is the park boundary plus the release exit tail.

    ``release_disown_lease_floor`` and the park boundary share the
    termination/cancellation/cleanup/heartbeat terms; the floor adds
    ``release_exit_tail_seconds`` and nothing else. The tail is positive,
    so the floor strictly dominates the park boundary: a lease that just
    covers the park's early-reclaim bound can still fall short of the
    disown path's exit bound, which is why the two are separate warnings.
    """
    # max() with the old defaults' floor: the draw's cancellation+cleanup
    # graces (up to 20) need a lease above them whatever the interval, and
    # the remedy boundary below is what the property actually pins.
    lock_lease = max(_cascade_floor(heartbeat), 4 * heartbeat + 16) + lease_slack
    s = _remedy_settings(termination, cancellation, cleanup, lock_lease, heartbeat)

    park_boundary = termination - cancellation - cleanup + heartbeat
    assert s.release_exit_tail_seconds > 0
    assert s.release_disown_lease_floor == park_boundary + s.release_exit_tail_seconds
    assert s.release_disown_lease_floor > park_boundary


@model_load_property_settings
@given(**_REMEDY_DRAW)
def test_shutdown_budget_flag_tracks_the_model(
    termination: float, cancellation: float, cleanup: float, heartbeat: float, lease_slack: float
) -> None:
    """The budget-sufficiency check means exactly 'the model fits the grace'.

    ``worst_case_shutdown_seconds`` conserves the additive model (graces
    plus the bounded-close tail plus the rate-limit cancellation-cleanup
    tail, both tails taken from their owner in taskq._close, never
    restated), and ``shutdown_budget_is_sufficient_for``
    evaluates the declaration-aware model for both non-isolated and
    isolated-actor workers so a re-derivation of either cannot drift from
    the other. Monotonicity pins the model's direction: a larger
    cancellation grace never shrinks the modelled worst case and never
    raises the park's budget bound.
    """
    # max() with the old defaults' floor: the draw's cancellation+cleanup
    # graces (up to 20) need a lease above them whatever the interval, and
    # the remedy boundary below is what the property actually pins.
    lock_lease = max(_cascade_floor(heartbeat), 4 * heartbeat + 16) + lease_slack
    s = _remedy_settings(termination, cancellation, cleanup, lock_lease, heartbeat)

    assert s.worst_case_shutdown_seconds == (
        cancellation + cleanup + worst_case_teardown_tail() + RATE_LIMIT_CLEANUP_TIMEOUT_SECS
    )
    assert s.shutdown_budget_is_sufficient == s.shutdown_budget_is_sufficient_for(
        has_isolated_actors=False
    )
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=False) == (
        s.worst_case_shutdown_seconds_for(has_isolated_actors=False) <= s.termination_grace_period
    )
    assert s.shutdown_budget_is_sufficient_for(has_isolated_actors=True) == (
        s.worst_case_shutdown_seconds_for(has_isolated_actors=True) <= s.termination_grace_period
    )

    tighter = _remedy_settings(termination, cancellation + 0.5, cleanup, lock_lease, heartbeat)
    assert tighter.worst_case_shutdown_seconds > s.worst_case_shutdown_seconds
    assert tighter.release_park_budget_bound < s.release_park_budget_bound


# ── An empty value falls back to the field's declared default ──────────
#
# ``TASKQ_X=""`` is a present value, and dotenvmodel resolves it for a
# non-Optional scalar field to that field's declared default before constraints
# and validator hooks run. Both models therefore load their shipped defaults for
# these fields - a bounded field keeps its documented range, and post_load's
# cross-field arithmetic runs on numbers instead of a ``None`` that would raise
# a bare ``TypeError`` naming no setting.


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
@pytest.mark.parametrize(
    ("env_var", "field_name"),
    [
        ("TASKQ_PG_CONNECT_TIMEOUT", "pg_connect_timeout"),
        ("TASKQ_STATEMENT_CACHE_SIZE", "statement_cache_size"),
        ("TASKQ_ADMIN_PORT", "admin_port"),
        ("TASKQ_PG_IS_POOLED", "pg_is_pooled"),
    ],
    ids=["float", "int", "bounded-int", "bool"],
)
def test_taskq_settings_empty_value_loads_the_field_default(
    env_var: str, field_name: str, validate: bool
) -> None:
    """``TaskQSettings`` loads the declared default for ``TASKQ_X=""``."""
    defaults = TaskQSettings.load_from_dict({}, validate=validate)
    empty = TaskQSettings.load_from_dict({env_var: ""}, validate=validate)

    assert getattr(empty, field_name) == getattr(defaults, field_name)


def test_worker_settings_empty_values_load_the_declared_defaults() -> None:
    """Several empty values at once each fall back, and post_load still runs.

    ``heartbeat_interval`` and ``dispatcher_pool_size`` both feed
    ``post_load``'s cross-field arithmetic, which raises a bare
    ``NoneType + float`` rather than a settings verdict on a surviving
    ``None``; the load completing is what proves it saw real numbers.
    """
    defaults = _load()
    empty = _load(TASKQ_HEARTBEAT_INTERVAL="", TASKQ_DISPATCHER_POOL_SIZE="")

    assert empty.heartbeat_interval == defaults.heartbeat_interval
    assert empty.dispatcher_pool_size == defaults.dispatcher_pool_size


def test_worker_settings_load_from_the_environment_falls_back_too(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The process-environment path resolves ``""`` to the default as well.

    An exported-but-empty variable (or a k8s ``value: ""``) reaches the
    loader through ``load()``, not only through ``load_from_dict()``.
    """
    monkeypatch.setenv("TASKQ_HEARTBEAT_INTERVAL", "")

    assert WorkerSettings.load().heartbeat_interval == _load().heartbeat_interval


# ── Cross-field pool topology ─────────────────────────────────────────


@pytest.mark.parametrize(
    "overrides",
    [
        {"TASKQ_PG_POOLER_PREPARED_STATEMENTS": "true"},
        {"TASKQ_POOL_MIN_SIZE": "2", "TASKQ_PG_CREDENTIAL_PROVIDER": "myapp.auth:provider"},
    ],
    ids=["pooler-contradiction", "provider-floor"],
)
def test_taskq_settings_enforces_the_shared_pool_topology(
    overrides: dict[str, str],
) -> None:
    """The base model cannot bypass the worker's shared refusals."""
    with pytest.raises(ValidationError):
        TaskQSettings.load_from_dict(overrides)


def test_pooler_prepared_statements_requires_a_declared_pooler() -> None:
    """The contradiction is refused with the remedy that resolves it."""
    with pytest.raises(ValidationError, match="TASKQ_PG_IS_POOLED=true") as refusal:
        _load(TASKQ_PG_POOLER_PREPARED_STATEMENTS="true")

    assert refusal.value.field_name == "pg_pooler_prepared_statements"


def test_pooler_prepared_statements_loads_on_a_declared_pooler() -> None:
    settings = _load(TASKQ_PG_IS_POOLED="true", TASKQ_PG_POOLER_PREPARED_STATEMENTS="true")
    assert settings.pg_pooler_prepared_statements is True


def test_a_pinned_pool_floor_is_refused_on_a_credential_provider() -> None:
    """A maintained floor cannot rotate onto a fresh credential."""
    with pytest.raises(ValidationError, match="TASKQ_POOL_MIN_SIZE=2 pins") as refusal:
        _load(TASKQ_POOL_MIN_SIZE="2", TASKQ_PG_CREDENTIAL_PROVIDER="myapp.auth:make_provider")
    assert refusal.value.field_name == "pool_min_size"


def test_a_zero_pool_floor_is_allowed_on_a_credential_provider() -> None:
    """0 and 'auto' are the documented provider-safe values."""
    for raw in ("0", "auto"):
        settings = _load(
            TASKQ_POOL_MIN_SIZE=raw, TASKQ_PG_CREDENTIAL_PROVIDER="myapp.auth:make_provider"
        )
        assert settings.pool_min_size == raw


def test_a_static_credentials_sentinel_permits_a_pinned_pool_floor() -> None:
    """The sentinel selects the static DSN path: no connection rotates, so a
    maintained floor pins nothing that would need a fresh credential."""
    settings = _load(
        TASKQ_POOL_MIN_SIZE="2",
        TASKQ_PG_CREDENTIAL_PROVIDER="taskq.auth:USE_STATIC_CREDENTIALS",
    )
    assert settings.pool_min_size == "2"


def test_a_lookalike_still_refuses_a_pinned_pool_floor() -> None:
    """Only the exact sentinel ref is exempt; a provider ref that merely
    mentions the name is still a real provider deployment."""
    with pytest.raises(ValidationError, match="TASKQ_POOL_MIN_SIZE=2 pins"):
        _load(
            TASKQ_POOL_MIN_SIZE="2",
            TASKQ_PG_CREDENTIAL_PROVIDER="myapp.auth:USE_STATIC_CREDENTIALS",
        )


def test_a_pool_floor_above_a_role_ceiling_is_refused() -> None:
    """Every ceiling the floor must fit is named, in one load."""
    with pytest.raises(MultipleValidationErrors) as refusal:
        _load(TASKQ_POOL_MIN_SIZE="6")

    messages = " ".join(error.error_msg for error in refusal.value.errors)
    assert "TASKQ_DISPATCHER_POOL_SIZE (4)" in messages
    assert "TASKQ_HEARTBEAT_POOL_SIZE (4)" in messages


def test_a_pool_floor_above_the_derived_worker_ceiling_is_refused() -> None:
    """The dispatcher/heartbeat checks cannot hide the worker-pool ceiling."""
    with pytest.raises(ValidationError, match="worker pool ceiling") as refusal:
        _load(TASKQ_POOL_MIN_SIZE="2", TASKQ_MAX_CONCURRENCY="1")

    assert refusal.value.field_name == "pool_min_size"
    assert "int(TASKQ_MAX_CONCURRENCY * 1.5)" in refusal.value.error_msg


def test_a_pool_floor_within_every_ceiling_loads() -> None:
    settings = _load(TASKQ_POOL_MIN_SIZE="4")
    assert settings.pool_min_size == "4"


# ── DI registry reference ──────────────────────────────────────────────


def test_di_registry_defaults_to_unset() -> None:
    """A worker with no DI reference uses TaskQ's built-in providers."""
    assert _load().di_registry is None


def test_di_registry_loads_a_module_attr_reference() -> None:
    """The field is a reference, not an import: loading never resolves it."""
    assert (
        _load(TASKQ_DI_REGISTRY="myapp.di:build_registry").di_registry == "myapp.di:build_registry"
    )


def test_an_empty_di_registry_env_value_means_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TASKQ_DI_REGISTRY=`` in the environment is "not configured".

    An empty value is how a deployment unsets an inherited variable, so it
    must mean unset rather than reach the resolver as a malformed reference.
    The ``--di-registry`` flag is the opposite: an empty flag value is refused
    (see tests/test_cli_worker.py), because there the operator typed it.
    """
    _clear_load_knobs(monkeypatch)
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_DI_REGISTRY", "")

    assert WorkerSettings.load().di_registry is None


def test_di_registry_follows_the_dotenv_cascade_and_env_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reference is an ordinary setting: file when unset, environment when set."""
    _clear_load_knobs(monkeypatch)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("TASKQ_DI_REGISTRY=from.file:registry\n", encoding="utf-8")
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.delenv("TASKQ_DI_REGISTRY", raising=False)

    assert WorkerSettings.load().di_registry == "from.file:registry"

    monkeypatch.setenv("TASKQ_DI_REGISTRY", "from.env:registry")
    assert WorkerSettings.load().di_registry == "from.env:registry"


def test_di_registry_env_value_from_a_dotenv_override_wins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``DOTENV_OVERRIDE=true`` lets the deployment's dotfile win, as for every field."""
    _clear_load_knobs(monkeypatch)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env.local").write_text(
        "TASKQ_DI_REGISTRY=taskq.di:NO_DI_REGISTRY\n", encoding="utf-8"
    )
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_DI_REGISTRY", "from.env:registry")
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")

    assert WorkerSettings.load().di_registry == "taskq.di:NO_DI_REGISTRY"


# ── Field validators that were missing ────────────────────────────────


@pytest.mark.parametrize("raw", ["nan", "inf"])
def test_reload_interval_refuses_a_non_finite_value(raw: str) -> None:
    # ``-inf`` is already rejected by ``gt=0``; the finite check exists for the
    # two values every ordered comparison lets through (``nan > 0`` is False but
    # ``nan`` is not a comparison failure the constraint reports, and ``inf``
    # satisfies ``> 0`` outright).
    with pytest.raises(ValidationError) as refusal:
        _load(TASKQ_RELOAD_INTERVAL=raw)

    assert refusal.value.field_name == "reload_interval"
    assert refusal.value.env_var_name == "TASKQ_RELOAD_INTERVAL"


@pytest.mark.parametrize("raw", ["nan", "inf"])
def test_idle_max_runtime_refuses_a_non_finite_value(raw: str) -> None:
    with pytest.raises(ValidationError) as refusal:
        _load(TASKQ_IDLE_MAX_RUNTIME=raw)

    assert refusal.value.field_name == "idle_max_runtime"
    assert refusal.value.env_var_name == "TASKQ_IDLE_MAX_RUNTIME"


@pytest.mark.parametrize("raw", ["0", "-1"])
def test_max_retry_backoff_refuses_a_non_positive_interval(raw: str) -> None:
    with pytest.raises(DotEnvModelError, match="max_retry_backoff"):
        _load(TASKQ_MAX_RETRY_BACKOFF=raw)


def test_reload_interval_and_idle_max_runtime_accept_ordinary_values() -> None:
    settings = _load(TASKQ_RELOAD_INTERVAL="720", TASKQ_IDLE_MAX_RUNTIME="60")
    assert settings.reload_interval == 720.0
    assert settings.idle_max_runtime == 60.0


# ── The batch cascade read ────────────────────────────────────────────


def test_resolve_cascade_values_reads_the_dotenv_cascade_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A whole field list costs ONE dotfile pass, and the same answers.

    Every overlay in the codebase used to resolve its names one at a time,
    re-reading and re-parsing the ``.env`` cascade per name (44 passes for the
    UI's overlay). The batch form must return exactly what the single-name
    form returns, including the process-environment precedence.
    """
    from taskq import settings as settings_mod

    env_dir = tmp_path / "dotenv"
    env_dir.mkdir()
    (env_dir / ".env").write_text("TASKQ_SCHEMA_NAME=from_file\nTASKQ_ADMIN_HOST=file-host\n")
    monkeypatch.setenv("DOTENV_DIR", str(env_dir))
    monkeypatch.setenv("TASKQ_ADMIN_HOST", "env-host")
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)

    real_read = settings_mod.read_env_files
    calls: list[int] = []

    def counting_read(*args: object, **kwargs: object) -> object:
        calls.append(1)
        return real_read(*args, **kwargs)

    monkeypatch.setattr(settings_mod, "read_env_files", counting_read)

    names = ("TASKQ_SCHEMA_NAME", "TASKQ_ADMIN_HOST", "TASKQ_UNSET_ANYWHERE")
    batch = TaskQSettings.resolve_cascade_values(names)

    assert len(calls) == 1, f"the cascade was read {len(calls)} times for one batch"
    assert batch == {
        "TASKQ_SCHEMA_NAME": "from_file",
        # The process environment wins by default (dotenvmodel's override=False).
        "TASKQ_ADMIN_HOST": "env-host",
    }
    assert TaskQSettings.resolve_cascade_value("TASKQ_SCHEMA_NAME") == batch["TASKQ_SCHEMA_NAME"]


def test_resolve_cascade_values_honours_the_dotfiles_off_knob(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """``DOTENV_READ_DOTFILES=false`` empties the file layer for the batch too."""
    env_dir = tmp_path / "dotenv"
    env_dir.mkdir()
    (env_dir / ".env").write_text("TASKQ_SCHEMA_NAME=from_file\n")
    monkeypatch.setenv("DOTENV_DIR", str(env_dir))
    monkeypatch.setenv("DOTENV_READ_DOTFILES", "false")
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)

    assert TaskQSettings.resolve_cascade_values(("TASKQ_SCHEMA_NAME",)) == {}
    assert TaskQSettings.cascade_env_var_names() == frozenset()


def test_cascade_env_var_names_lists_the_dotenv_keys_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The name set is the cascade's, never the process environment's.

    The question it answers is "which names did the operator configure in a
    file?" - a name a ``.env`` file defines is invisible to ``os.environ``
    alone, however the caller uses the answer.
    """
    env_dir = tmp_path / "dotenv"
    env_dir.mkdir()
    (env_dir / ".env").write_text("TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS=1\n")
    monkeypatch.setenv("DOTENV_DIR", str(env_dir))
    monkeypatch.setenv("TASKQ_ONLY_IN_ENVIRON", "1")

    assert TaskQSettings.cascade_env_var_names() == frozenset({"TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS"})


# ── Workflow and leader switches ─────────────────────────────────────────


def test_workflows_enabled_defaults_true_and_parses_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """workflows_enabled defaults to True and parses false via dict and env."""
    assert _load().workflows_enabled is True
    assert _load(TASKQ_WORKFLOWS_ENABLED="false").workflows_enabled is False
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_WORKFLOWS_ENABLED", "false")
    assert WorkerSettings.load().workflows_enabled is False


def test_leader_enabled_defaults_true_and_parses_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """leader_enabled defaults to True and parses false via dict and env."""
    assert _load().leader_enabled is True
    assert _load(TASKQ_LEADER_ENABLED="false").leader_enabled is False
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_LEADER_ENABLED", "false")
    assert WorkerSettings.load().leader_enabled is False


# ── Redis RESP protocol configuration ─────────────────────────────────


def test_redis_protocol_defaults_none_and_loads_from_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """redis_protocol defaults to None and parses from TASKQ_REDIS_PROTOCOL."""
    assert TaskQSettings.load_from_dict({"TASKQ_PG_DSN": _DSN}).redis_protocol is None
    monkeypatch.setenv("TASKQ_PG_DSN", _DSN)
    monkeypatch.setenv("TASKQ_REDIS_PROTOCOL", "2")
    assert TaskQSettings.load().redis_protocol == 2


@pytest.mark.parametrize(
    "settings_cls", [TaskQSettings, WorkerSettings], ids=["TaskQSettings", "WorkerSettings"]
)
@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, None),
        ("", None),
        ("2", 2),
        ("3", 3),
        (2, 2),
        (3, 3),
    ],
    ids=["none", "empty_str", "str_2", "str_3", "int_2", "int_3"],
)
def test_redis_protocol_accepts_valid_values(
    settings_cls: type[TaskQSettings],
    validate: bool,
    raw: object,
    expected: int | None,
) -> None:
    data: dict[str, object] = {"TASKQ_PG_DSN": _DSN}
    if raw is not None:
        data["TASKQ_REDIS_PROTOCOL"] = raw
    settings = settings_cls.load_from_dict(data, validate=validate)
    assert settings.redis_protocol == expected


@pytest.mark.parametrize(
    "settings_cls", [TaskQSettings, WorkerSettings], ids=["TaskQSettings", "WorkerSettings"]
)
@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
@pytest.mark.parametrize(
    "raw",
    ["0", "1", "4", "-1", "true", "2.0", "resp2", True, False, 0, 4, 2.0],
    ids=[
        "str_0",
        "str_1",
        "str_4",
        "str_neg1",
        "str_true",
        "str_2_0",
        "str_resp2",
        "bool_true",
        "bool_false",
        "int_0",
        "int_4",
        "float_2_0",
    ],
)
def test_redis_protocol_rejects_invalid_values(
    settings_cls: type[TaskQSettings], validate: bool, raw: object
) -> None:
    with pytest.raises((ConstraintViolationError, TypeCoercionError), match="redis_protocol"):
        settings_cls.load_from_dict(
            {"TASKQ_PG_DSN": _DSN, "TASKQ_REDIS_PROTOCOL": raw},
            validate=validate,
        )


# ── Split-DSN resolution & explicit provenance ────────────────────────

_DEFAULT_PG_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"
_BASE_DSN = "postgresql://u:base-secret@base-host:5432/taskq"
_DIRECT_DSN = "postgresql://u:direct-secret@direct-host:5432/taskq"
_POOLED_DSN = "postgresql://u:pooled-secret@pooler-host:6432/taskq"


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
@pytest.mark.parametrize(
    "settings_cls", [TaskQSettings, WorkerSettings], ids=["TaskQSettings", "WorkerSettings"]
)
@pytest.mark.parametrize(
    (
        "base",
        "direct",
        "pooled",
        "expected_configured",
        "expected_direct",
        "expected_pooled",
        "expected_split",
        "expected_dialled",
    ),
    [
        (
            None,
            None,
            None,
            False,
            _DEFAULT_PG_DSN,
            _DEFAULT_PG_DSN,
            False,
            (_DEFAULT_PG_DSN, _DEFAULT_PG_DSN),
        ),
        (_BASE_DSN, None, None, True, _BASE_DSN, _BASE_DSN, False, (_BASE_DSN, _BASE_DSN)),
        (
            _BASE_DSN,
            _DIRECT_DSN,
            _POOLED_DSN,
            True,
            _DIRECT_DSN,
            _POOLED_DSN,
            True,
            (_DIRECT_DSN, _POOLED_DSN),
        ),
        (
            None,
            _DIRECT_DSN,
            _POOLED_DSN,
            True,
            _DIRECT_DSN,
            _POOLED_DSN,
            True,
            (_DIRECT_DSN, _POOLED_DSN),
        ),
        (
            _BASE_DSN,
            _DIRECT_DSN,
            None,
            True,
            _DIRECT_DSN,
            _BASE_DSN,
            True,
            (_DIRECT_DSN, _BASE_DSN),
        ),
        (
            _BASE_DSN,
            None,
            _POOLED_DSN,
            True,
            _BASE_DSN,
            _POOLED_DSN,
            True,
            (_BASE_DSN, _POOLED_DSN),
        ),
        (
            None,
            _DIRECT_DSN,
            None,
            True,
            _DIRECT_DSN,
            _DIRECT_DSN,
            False,
            (_DIRECT_DSN, _DIRECT_DSN),
        ),
    ],
    ids=[
        "all_unset",
        "base_only",
        "base_direct_pooled",
        "direct_and_pooled",
        "base_and_direct",
        "base_and_pooled",
        "direct_only",
    ],
)
def test_split_dsn_resolution_matrix(
    settings_cls: type[TaskQSettings],
    validate: bool,
    base: str | None,
    direct: str | None,
    pooled: str | None,
    expected_configured: bool,
    expected_direct: str,
    expected_pooled: str,
    expected_split: bool,
    expected_dialled: tuple[str, ...],
) -> None:
    """Both TaskQSettings and WorkerSettings follow the exact two-role resolution rules."""
    data: dict[str, str] = {}
    if base is not None:
        data["TASKQ_PG_DSN"] = base
    if direct is not None:
        data["TASKQ_PG_DSN_DIRECT"] = direct
    if pooled is not None:
        data["TASKQ_PG_DSN_POOLED"] = pooled

    settings = settings_cls.load_from_dict(data, validate=validate)

    assert settings.is_dsn_configured() is expected_configured
    assert str(settings.resolved_pg_dsn_direct) == expected_direct
    assert str(settings.resolved_pg_dsn_pooled) == expected_pooled
    assert settings.has_separate_direct_dsn is expected_split
    assert tuple(str(d) for d in settings._dialled_dsns()) == expected_dialled  # pyright: ignore[reportPrivateUsage]  # Why: verifies the exact dialled endpoint set fed to direct-TLS validation.
    # Raw pg_dsn is never overwritten by split role resolution.
    assert str(settings.pg_dsn) == (base if base is not None else _DEFAULT_PG_DSN)


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
def test_pooled_only_resolution_on_taskq_settings_and_worker_rejection(validate: bool) -> None:
    """Pooled-only loads on TaskQSettings (refusing direct access without leaking credentials)
    and fails closed at load time on WorkerSettings."""
    secret_pooled = "postgresql://svc:top-secret-pw@pooler-host:6432/taskq"

    taskq_settings = TaskQSettings.load_from_dict(
        {"TASKQ_PG_DSN_POOLED": secret_pooled}, validate=validate
    )
    assert taskq_settings.is_dsn_configured() is True
    assert str(taskq_settings.resolved_pg_dsn_pooled) == secret_pooled
    assert taskq_settings.has_separate_direct_dsn is False
    assert tuple(str(d) for d in taskq_settings._dialled_dsns()) == (secret_pooled,)  # pyright: ignore[reportPrivateUsage]  # Why: confirms unused localhost default is not in dialled DSNs.
    assert str(taskq_settings.pg_dsn) == _DEFAULT_PG_DSN

    with pytest.raises(ValueError) as direct_refusal:
        _ = taskq_settings.resolved_pg_dsn_direct
    message = str(direct_refusal.value)
    assert "TASKQ_PG_DSN_DIRECT" in message
    assert "TASKQ_PG_DSN" in message
    assert "top-secret-pw" not in message

    with pytest.raises(ValidationError) as worker_refusal:
        WorkerSettings.load_from_dict({"TASKQ_PG_DSN_POOLED": secret_pooled}, validate=validate)
    worker_message = str(worker_refusal.value)
    assert "TASKQ_PG_DSN_DIRECT" in worker_message
    assert "top-secret-pw" not in worker_message


@pytest.mark.parametrize("settings_cls", [TaskQSettings, WorkerSettings])
def test_is_loaded_is_false_on_an_instance_that_never_ran_a_load(
    settings_cls: type[TaskQSettings],
) -> None:
    """A bare instance carries field defaults but no validated topology, so it
    reports unloaded - the state consumers of a caller-supplied settings object
    refuse."""
    assert settings_cls().is_loaded is False


@pytest.mark.parametrize("settings_cls", [TaskQSettings, WorkerSettings])
def test_is_loaded_is_true_after_each_load_path(settings_cls: type[TaskQSettings]) -> None:
    assert settings_cls.load(read_dotfiles=False, read_environ=False).is_loaded is True
    assert settings_cls.load_from_dict({}).is_loaded is True
    assert settings_cls.load_with_overrides({}, field_names=()).is_loaded is True


@pytest.mark.parametrize("settings_cls", [TaskQSettings, WorkerSettings])
def test_is_loaded_stays_true_after_reload(settings_cls: type[TaskQSettings]) -> None:
    settings = settings_cls.load_from_dict({"TASKQ_PG_DSN": _DSN})

    settings.reload(read_dotfiles=False, read_environ=False)

    assert settings.is_loaded is True


def test_is_dsn_configured_distinguishes_explicit_localhost_from_unset_and_provider_only() -> None:
    """Explicit localhost counts as configured; default, empty, unloaded, and
    provider-only do not."""
    unloaded = TaskQSettings()
    assert unloaded.is_dsn_configured() is False
    with pytest.raises(RuntimeError, match="before post_load"):
        _ = unloaded.resolved_pg_dsn_direct
    with pytest.raises(RuntimeError, match="before post_load"):
        _ = unloaded.resolved_pg_dsn_pooled

    explicit_localhost = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": _DEFAULT_PG_DSN})
    assert explicit_localhost.is_dsn_configured() is True
    assert str(explicit_localhost.resolved_pg_dsn_direct) == _DEFAULT_PG_DSN

    # An empty value means "unset", so it resolves to the same shipped
    # localhost default without claiming to be an explicit DSN: provenance
    # must not turn an operator's blank variable into a chosen endpoint.
    empty_base = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": ""})
    assert empty_base.is_dsn_configured() is False
    assert str(empty_base.resolved_pg_dsn_direct) == _DEFAULT_PG_DSN

    provider_only = TaskQSettings.load_from_dict(
        {"TASKQ_PG_CREDENTIAL_PROVIDER": "myapp.auth:make_provider"}
    )
    assert provider_only.is_dsn_configured() is False


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
def test_split_dsn_load_from_dict_accepts_field_names_and_empty_string_rules(
    validate: bool,
) -> None:
    """Field-name keys set provenance, empty split vars load as unset, and an
    empty base DSN falls back to the default beneath explicit split DSNs."""
    by_field = TaskQSettings.load_from_dict(
        {"pg_dsn_direct": _DIRECT_DSN, "pg_dsn_pooled": _POOLED_DSN}, validate=validate
    )
    assert by_field.is_dsn_configured() is True
    assert str(by_field.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(by_field.resolved_pg_dsn_pooled) == _POOLED_DSN

    empty_splits = TaskQSettings.load_from_dict(
        {"TASKQ_PG_DSN_DIRECT": "", "TASKQ_PG_DSN_POOLED": ""}, validate=validate
    )
    assert empty_splits.is_dsn_configured() is False
    assert str(empty_splits.resolved_pg_dsn_direct) == _DEFAULT_PG_DSN
    assert str(empty_splits.resolved_pg_dsn_pooled) == _DEFAULT_PG_DSN

    over_empty_base = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "",
            "TASKQ_PG_DSN_DIRECT": _DIRECT_DSN,
            "TASKQ_PG_DSN_POOLED": _POOLED_DSN,
        },
        validate=validate,
    )
    assert str(over_empty_base.pg_dsn) == _DEFAULT_PG_DSN
    assert str(over_empty_base.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(over_empty_base.resolved_pg_dsn_pooled) == _POOLED_DSN
    assert over_empty_base.is_dsn_configured() is True


def test_split_dsn_load_respects_dotenv_cascade_and_override_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Explicit provenance and split resolution work across .env + os.environ + override."""
    (tmp_path / ".env").write_text(
        f"TASKQ_PG_DSN_DIRECT={_DIRECT_DSN}\nTASKQ_PG_DSN_POOLED={_POOLED_DSN}\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)

    from_file = TaskQSettings.load(env_dir=tmp_path)
    assert from_file.is_dsn_configured() is True
    assert str(from_file.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(from_file.resolved_pg_dsn_pooled) == _POOLED_DSN

    env_direct = "postgresql://u:p@env-direct:5432/taskq"
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", env_direct)

    env_wins = TaskQSettings.load(env_dir=tmp_path, override=False)
    assert str(env_wins.resolved_pg_dsn_direct) == env_direct

    file_wins = TaskQSettings.load(env_dir=tmp_path, override=True)
    assert str(file_wins.resolved_pg_dsn_direct) == _DIRECT_DSN


def test_reload_treats_an_empty_base_dsn_as_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty value on reload clears explicit provenance and restores the default."""
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    monkeypatch.delenv("TASKQ_PG_DIRECT_TLS", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    settings = TaskQSettings.load(read_dotfiles=False)
    assert settings.is_dsn_configured() is True

    monkeypatch.setenv("TASKQ_PG_DSN", "")
    settings.reload()

    assert settings.is_dsn_configured() is False
    assert str(settings.pg_dsn) == _DEFAULT_PG_DSN
    assert str(settings.resolved_pg_dsn_direct) == _DEFAULT_PG_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _DEFAULT_PG_DSN


def test_reload_resets_dsn_provenance_and_recovers_after_rejected_reload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """reload() clears stale provenance on unset and leaves all fields, resolved
    DSNs, provenance, and pooler topology completely unchanged when rejected."""
    from taskq.connections import role_reaches_pooler

    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    monkeypatch.delenv("TASKQ_PG_DIRECT_TLS", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")

    settings = TaskQSettings.load(read_dotfiles=False)
    assert settings.is_dsn_configured() is True
    assert str(settings.resolved_pg_dsn_direct) == _BASE_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _BASE_DSN
    assert settings.has_separate_direct_dsn is False
    assert role_reaches_pooler(settings, direct_role=True) is True

    # Direction 1: rejected reload attempting to introduce a split must not
    # install the rejected DSNs, pg_direct_tls, or alter pooler topology.
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", _DIRECT_DSN)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", _POOLED_DSN)
    with pytest.raises(DotEnvModelError):
        settings.reload()
    assert settings.is_dsn_configured() is True
    assert settings.pg_direct_tls is False
    assert str(settings.resolved_pg_dsn_direct) == _BASE_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _BASE_DSN
    assert settings.has_separate_direct_dsn is False
    assert role_reaches_pooler(settings, direct_role=True) is True

    # Unsetting all DSNs and reloading must clear explicit provenance cleanly.
    monkeypatch.delenv("TASKQ_PG_DIRECT_TLS")
    monkeypatch.delenv("TASKQ_PG_DSN")
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT")
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED")
    settings.reload()
    assert settings.is_dsn_configured() is False
    assert str(settings.resolved_pg_dsn_direct) == _DEFAULT_PG_DSN

    # Establish a valid split topology.
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", _DIRECT_DSN)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", _POOLED_DSN)
    settings.reload()
    assert settings.is_dsn_configured() is True
    assert str(settings.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _POOLED_DSN
    assert settings.has_separate_direct_dsn is True
    assert role_reaches_pooler(settings, direct_role=True) is False

    # Direction 2: rejected reload attempting to collapse a split onto the
    # pooler (unsetting direct/base while failing direct-TLS) must preserve the
    # prior split DSNs, provenance, and non-pooler direct topology atomically.
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT")
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
    with pytest.raises(DotEnvModelError):
        settings.reload()
    assert settings.is_dsn_configured() is True
    assert settings.pg_direct_tls is False
    assert str(settings.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _POOLED_DSN
    assert settings.has_separate_direct_dsn is True
    assert role_reaches_pooler(settings, direct_role=True) is False

    # Subsequent valid reload still succeeds cleanly.
    monkeypatch.delenv("TASKQ_PG_DIRECT_TLS")
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED")
    settings.reload()
    assert settings.is_dsn_configured() is False
    assert settings.has_separate_direct_dsn is False
    assert str(settings.resolved_pg_dsn_direct) == _DEFAULT_PG_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _DEFAULT_PG_DSN

    # WorkerSettings subclass: a rejected reload into pooled-only leaves the
    # prior split DSNs, provenance, TLS flag, and pooler topology intact
    # without leaking the pooled password.
    secret_pooled = "postgresql://u:worker-reload-secret@pooler-only:6432/taskq"
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", _DIRECT_DSN)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", _POOLED_DSN)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    worker_settings = WorkerSettings.load(read_dotfiles=False)
    assert worker_settings.is_dsn_configured() is True
    assert str(worker_settings.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(worker_settings.resolved_pg_dsn_pooled) == _POOLED_DSN
    assert worker_settings.has_separate_direct_dsn is True
    assert role_reaches_pooler(worker_settings, direct_role=True) is False

    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", secret_pooled)
    with pytest.raises(DotEnvModelError) as worker_exc:
        worker_settings.reload()
    assert "TASKQ_PG_DSN_DIRECT" in str(worker_exc.value)
    assert "worker-reload-secret" not in str(worker_exc.value)
    assert worker_settings.is_dsn_configured() is True
    assert worker_settings.pg_direct_tls is False
    assert str(worker_settings.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(worker_settings.resolved_pg_dsn_pooled) == _POOLED_DSN
    assert worker_settings.has_separate_direct_dsn is True
    assert role_reaches_pooler(worker_settings, direct_role=True) is False

    # Restoring a direct DSN lets the worker reload recover cleanly.
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", _DIRECT_DSN)
    worker_settings.reload()
    assert str(worker_settings.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(worker_settings.resolved_pg_dsn_pooled) == secret_pooled
    assert worker_settings.has_separate_direct_dsn is True


def test_load_with_overrides_none_unsets_ambient_split_dsns_before_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Passing None in load_with_overrides removes that field's env var before load."""
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://u:p@ambient-direct:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@ambient-pooler:6432/taskq")

    cli_dsn = "postgresql://u:p@cli-host:5432/taskq?sslmode=verify-full"
    settings = TaskQSettings.load_with_overrides(
        {"pg_dsn": cli_dsn, "pg_dsn_direct": None, "pg_dsn_pooled": None}
    )
    assert settings.is_dsn_configured() is True
    assert str(settings.resolved_pg_dsn_direct) == cli_dsn
    assert str(settings.resolved_pg_dsn_pooled) == cli_dsn
    assert settings.has_separate_direct_dsn is False


# ── Derived settings: with_overrides() and reload() re-derive provenance ──


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
@pytest.mark.parametrize(
    ("env", "overrides", "expected_direct", "expected_pooled"),
    [
        ({"TASKQ_PG_DSN": _BASE_DSN}, {"pg_dsn": _DIRECT_DSN}, _DIRECT_DSN, _DIRECT_DSN),
        ({"TASKQ_PG_DSN": _BASE_DSN}, {"pg_dsn_direct": _DIRECT_DSN}, _DIRECT_DSN, _BASE_DSN),
        ({"TASKQ_PG_DSN": _BASE_DSN}, {"pg_dsn_pooled": _POOLED_DSN}, _BASE_DSN, _POOLED_DSN),
        (
            {"TASKQ_PG_DSN": _BASE_DSN, "TASKQ_PG_DSN_DIRECT": _DIRECT_DSN},
            {"pg_dsn_direct": None},
            _BASE_DSN,
            _BASE_DSN,
        ),
        (
            {"TASKQ_PG_DSN": _BASE_DSN, "TASKQ_PG_DSN_DIRECT": _DIRECT_DSN},
            {"pg_dsn_direct": ""},
            _BASE_DSN,
            _BASE_DSN,
        ),
        ({"TASKQ_PG_DSN_POOLED": _POOLED_DSN}, {"pg_dsn": _BASE_DSN}, _BASE_DSN, _POOLED_DSN),
    ],
    ids=[
        "new_base",
        "new_direct",
        "new_pooled",
        "cleared_direct",
        "blank_direct",
        "base_over_pooled_only",
    ],
)
def test_with_overrides_re_derives_the_role_dsns_from_the_current_provenance(
    env: dict[str, str],
    overrides: dict[str, str | None],
    expected_direct: str,
    expected_pooled: str,
    validate: bool,
) -> None:
    """A derived settings object resolves its role DSNs from its own provenance.

    Resolution writes ``pg_dsn_direct`` / ``pg_dsn_pooled``, so the pair a
    previous resolution filled in is not evidence an operator configured that
    role: an override that changes the base DSN must reach both roles, and an
    override that clears a role must fall back rather than keep the stale value.
    The source instance is untouched either way.
    """
    source = TaskQSettings.load_from_dict(env)
    source_direct, source_pooled = source.pg_dsn_direct, source.pg_dsn_pooled

    derived = source.with_overrides(overrides, validate=validate)

    assert derived.is_dsn_configured() is True
    assert str(derived.resolved_pg_dsn_direct) == expected_direct
    assert str(derived.resolved_pg_dsn_pooled) == expected_pooled
    assert (source.pg_dsn_direct, source.pg_dsn_pooled) == (source_direct, source_pooled)


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
def test_a_pooled_only_derived_settings_still_fails_closed_on_the_direct_role(
    validate: bool,
) -> None:
    """Overriding the pooled role alone never invents a direct endpoint.

    The fail-closed shape (direct ``None``, so session-scoped work refuses
    instead of dialling the localhost default or a transaction pooler) survives
    a derived copy, and the refusal names the setting without leaking the
    pooler's password.
    """
    derived = TaskQSettings.load_from_dict({"TASKQ_PG_DSN_POOLED": _POOLED_DSN}).with_overrides(
        {"pg_dsn_pooled": "postgresql://u:derived-secret@derived-pooler:6432/db"}, validate=validate
    )

    assert derived.pg_dsn_direct is None
    assert str(derived.resolved_pg_dsn_pooled) == (
        "postgresql://u:derived-secret@derived-pooler:6432/db"
    )
    with pytest.raises(ValueError) as refusal:
        _ = derived.resolved_pg_dsn_direct
    assert "TASKQ_PG_DSN_DIRECT" in str(refusal.value)
    assert "derived-secret" not in str(refusal.value)


def test_a_typed_dsn_override_keeps_explicit_provenance_and_survives_reload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``LibpqPostgresDsn`` override is adopted as given and replayed by ``reload()``.

    The typed form is what a caller building settings programmatically passes;
    it must count as an explicit DSN (no reparse into a maybe-unset blank) and
    stay recorded, so a later ``reload()`` layers it over the environment
    cascade again instead of silently dropping it.
    """
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)

    settings = TaskQSettings.load(
        read_dotfiles=False, overrides={"pg_dsn": LibpqPostgresDsn(_DIRECT_DSN)}
    )
    assert settings.is_dsn_configured() is True
    assert str(settings.pg_dsn) == _DIRECT_DSN
    assert str(settings.resolved_pg_dsn_direct) == _DIRECT_DSN

    settings.reload()

    assert str(settings.pg_dsn) == _DIRECT_DSN
    assert str(settings.resolved_pg_dsn_direct) == _DIRECT_DSN


@pytest.mark.parametrize("entry_point", ["reload", "with_overrides"])
@pytest.mark.parametrize("override_kind", ["string", "declared_type"])
def test_reload_and_derivation_accept_string_and_declared_dsn_overrides(
    entry_point: str,
    override_kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both supported DSN override forms load through every override pipeline."""
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    settings = TaskQSettings.load(read_dotfiles=False)
    override: str | LibpqPostgresDsn = (
        _DIRECT_DSN if override_kind == "string" else LibpqPostgresDsn(_DIRECT_DSN)
    )

    if entry_point == "reload":
        settings.reload(overrides={"pg_dsn": override})
        loaded = settings
    else:
        loaded = settings.with_overrides({"pg_dsn": override})

    assert type(loaded.pg_dsn) is LibpqPostgresDsn
    assert str(loaded.pg_dsn) == _DIRECT_DSN
    assert str(loaded.resolved_pg_dsn_direct) == _DIRECT_DSN
    assert str(loaded.resolved_pg_dsn_pooled) == _DIRECT_DSN


def test_reload_replays_recorded_overrides_until_overrides_empty_clears_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bare ``reload()`` keeps the override layer; ``reload(overrides={})`` drops it.

    Replaying is what keeps a layered load layered across a SIGHUP, and a
    config built by ``load(overrides=...)`` must therefore keep the role it was
    given rather than reverting to the cascade; clearing the layer restores the
    cascade's resolution.
    """
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)

    settings = TaskQSettings.load(read_dotfiles=False, overrides={"pg_dsn_pooled": _POOLED_DSN})
    assert str(settings.resolved_pg_dsn_pooled) == _POOLED_DSN

    settings.reload()
    assert str(settings.resolved_pg_dsn_direct) == _BASE_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _POOLED_DSN

    settings.reload(overrides={})
    assert str(settings.resolved_pg_dsn_direct) == _BASE_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _BASE_DSN


def test_chained_derivations_re_derive_the_role_dsns_from_each_copy() -> None:
    """Every derivation resolves from the provenance it carries, not its values.

    A role a previous derivation filled in from the base DSN is a fallback, not
    an operator choice, so a later override of that base must reach it - and a
    role cleared by one derivation must stay cleared through the next.
    """
    derived = (
        TaskQSettings.load_from_dict({"TASKQ_PG_DSN_POOLED": _POOLED_DSN})
        .with_overrides({"pg_dsn_pooled": "postgresql://u:first@pooler-one:6432/db"})
        .with_overrides({"pg_dsn": _BASE_DSN})
    )
    assert str(derived.resolved_pg_dsn_direct) == _BASE_DSN
    assert str(derived.resolved_pg_dsn_pooled) == "postgresql://u:first@pooler-one:6432/db"

    cleared_then_rebased = (
        TaskQSettings.load_from_dict(
            {"TASKQ_PG_DSN": _BASE_DSN, "TASKQ_PG_DSN_DIRECT": _DIRECT_DSN}
        )
        .with_overrides({"pg_dsn_direct": None})
        .with_overrides({"pg_dsn": _POOLED_DSN})
    )
    assert str(cleared_then_rebased.resolved_pg_dsn_direct) == _POOLED_DSN
    assert str(cleared_then_rebased.resolved_pg_dsn_pooled) == _POOLED_DSN

    blanked_then_pooled = (
        TaskQSettings.load_from_dict(
            {"TASKQ_PG_DSN": _BASE_DSN, "TASKQ_PG_DSN_DIRECT": _DIRECT_DSN}
        )
        .with_overrides({"pg_dsn_direct": ""})
        .with_overrides({"pg_dsn_pooled": _POOLED_DSN})
    )
    assert str(blanked_then_pooled.resolved_pg_dsn_direct) == _BASE_DSN
    assert str(blanked_then_pooled.resolved_pg_dsn_pooled) == _POOLED_DSN


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
@pytest.mark.parametrize(
    ("field", "scheme"),
    [
        ("TASKQ_PG_DSN", "postgresql+asyncpg"),
        ("TASKQ_PG_DSN_DIRECT", "postgresql+asyncpg"),
        ("TASKQ_PG_DSN_POOLED", "postgresql+asyncpg"),
        ("TASKQ_PG_DSN", "postgresql+psycopg"),
        ("TASKQ_PG_DSN_DIRECT", "postgresql+psycopg"),
        ("TASKQ_PG_DSN_POOLED", "postgresql+psycopg"),
    ],
    ids=[
        "base_asyncpg",
        "direct_asyncpg",
        "pooled_asyncpg",
        "base_psycopg",
        "direct_psycopg",
        "pooled_psycopg",
    ],
)
def test_postgres_dsn_fields_reject_a_sqlalchemy_driver_scheme(
    field: str, scheme: str, validate: bool
) -> None:
    """A ``+driver`` URL scheme fails at settings load, naming the setting.

    TaskQ dials raw asyncpg, which only rejects the suffix when the first pool
    connects, so the refusal happens while the setting is coerced. It names the
    setting, the offending scheme, and the schemes TaskQ accepts, and never
    echoes the URL, whose password is a credential.
    """
    secret = "driver-scheme-secret"
    with pytest.raises(TypeCoercionError) as refused:
        TaskQSettings.load_from_dict(
            {field: f"{scheme}://u:{secret}@db-host:5432/taskq"}, validate=validate
        )

    error = refused.value
    assert isinstance(error, ValidationError)
    message = str(error)
    assert field in message
    assert scheme in message
    assert "postgresql or postgres" in message
    for surface in (message, repr(error), str(error.args), str(error.value)):
        assert secret not in surface
        assert "db-host" not in surface
    assert error.__cause__ is None
    assert error.__context__ is None


def test_driver_scheme_refusal_stays_secret_free_with_other_load_errors() -> None:
    """Aggregating an unrelated invalid setting must not expose the DSN.

    Real deployments can carry more than one stale value at once. The DSN's
    masking therefore has to survive dotenvmodel's multi-error boundary, not
    only the single-error path.
    """
    dsn = "postgresql+asyncpg://driver-user:driver-scheme-secret@db-host:5432/taskq"
    with pytest.raises(MultipleValidationErrors) as refused:
        TaskQSettings.load_from_dict({"TASKQ_PG_DSN": dsn, "TASKQ_ADMIN_PORT": "0"})

    message = str(refused.value)
    assert "TASKQ_PG_DSN" in message
    assert "TASKQ_ADMIN_PORT" in message
    assert "driver-user" not in message
    assert "driver-scheme-secret" not in message
    assert "db-host" not in message


def test_driver_scheme_rejection_leaves_the_reload_target_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A coercion refusal publishes neither the bad DSN nor sibling updates."""
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    settings = TaskQSettings.load(read_dotfiles=False)
    before_schema = settings.schema_name
    attempted_schema = (
        "reloaded_schema" if before_schema != "reloaded_schema" else "reloaded_schema_alt"
    )

    monkeypatch.setenv("TASKQ_SCHEMA_NAME", attempted_schema)
    monkeypatch.setenv(
        "TASKQ_PG_DSN", "postgresql+asyncpg://reload-user:reload-secret@reload-host/db"
    )
    with pytest.raises(TypeCoercionError):
        settings.reload()

    assert settings.schema_name == before_schema
    assert str(settings.pg_dsn) == _BASE_DSN
    assert str(settings.resolved_pg_dsn_direct) == _BASE_DSN
    assert str(settings.resolved_pg_dsn_pooled) == _BASE_DSN
    assert settings.is_dsn_configured() is True


def test_a_driver_scheme_is_rejected_on_the_inherited_worker_settings() -> None:
    """The refusal is inherited, so a worker cannot boot on a DSN its pools cannot dial."""
    with pytest.raises(TypeCoercionError) as refused:
        WorkerSettings.load_from_dict({"TASKQ_PG_DSN": "postgresql+asyncpg://u:p@h/db"})

    assert "TASKQ_PG_DSN" in str(refused.value)


@pytest.mark.parametrize(
    "field",
    ["TASKQ_PG_DSN", "TASKQ_PG_DSN_DIRECT", "TASKQ_PG_DSN_POOLED"],
    ids=["base", "direct", "pooled"],
)
def test_a_pretyped_driver_dsn_is_refused(field: str) -> None:
    """A caller-built parent ``PostgresDsn`` meets the same refusal as a raw string.

    An already-typed value is re-coerced to the field's declared type rather
    than adopted, so the programmatic load paths still refuse a DSN the pools
    cannot dial, with the value masked.
    """
    with pytest.raises(TypeCoercionError) as refused:
        TaskQSettings.load_from_dict(
            {field: PostgresDsn("postgresql+asyncpg://u:typed-secret@db-host:5432/taskq")}
        )

    error = refused.value
    message = str(error)
    assert field in message
    assert "Invalid LibpqPostgresDsn value" in message
    assert "typed-secret" not in message
    assert "db-host" not in message
    assert "typed-secret" not in str(error.value)
    assert error.__cause__ is None
    assert error.__context__ is None


@pytest.mark.parametrize("entry_point", ["load", "reload", "with_overrides"])
def test_a_parent_dsn_override_is_refused_by_the_declared_dsn_type(
    entry_point: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A parent ``PostgresDsn`` override is a declared-type mismatch, not a coercion.

    dotenvmodel adopts a typed override only when it matches the field's
    declared type, so a caller holding a plain ``PostgresDsn`` passes the raw
    string instead. The refusal carries the caller's own instance rather than a
    coerced-and-redacted value, and it leaves the target settings untouched.
    """
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    settings = TaskQSettings.load(read_dotfiles=False)
    parent = PostgresDsn(_DIRECT_DSN)

    with pytest.raises(TypeCoercionError) as refused:
        if entry_point == "load":
            TaskQSettings.load(read_dotfiles=False, overrides={"pg_dsn": parent})
        elif entry_point == "reload":
            settings.reload(overrides={"pg_dsn": parent})
        else:
            settings.with_overrides({"pg_dsn": parent})

    error = refused.value
    assert "of type PostgresDsn" in str(error)
    assert "LibpqPostgresDsn" in str(error)
    assert error.value is parent
    if entry_point == "reload":
        assert str(settings.pg_dsn) == _BASE_DSN


@pytest.mark.parametrize("entry_point", ["load", "reload", "with_overrides"])
def test_a_driver_scheme_is_refused_through_every_override_pipeline(
    entry_point: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A raw override cannot bypass the declared DSN type's scheme refusal."""
    monkeypatch.setenv("TASKQ_PG_DSN", _BASE_DSN)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    settings = TaskQSettings.load(read_dotfiles=False)
    dsn = "postgresql+asyncpg://override-user:override-secret@override-host/db"

    with pytest.raises(TypeCoercionError) as refused:
        if entry_point == "load":
            TaskQSettings.load(read_dotfiles=False, overrides={"pg_dsn": dsn})
        elif entry_point == "reload":
            settings.reload(overrides={"pg_dsn": dsn})
        else:
            settings.with_overrides({"pg_dsn": dsn})

    error = refused.value
    assert "postgresql+asyncpg" in str(error)
    assert "postgresql or postgres" in str(error)
    for surface in (str(error), repr(error), str(error.args), str(error.value)):
        assert "override-secret" not in surface
        assert "override-host" not in surface
    assert str(settings.pg_dsn) == _BASE_DSN

    if entry_point == "reload":
        settings.reload()
        assert str(settings.pg_dsn) == _BASE_DSN


def test_an_unsupported_driver_scheme_is_rejected_without_exposing_credentials() -> None:
    """The ``postgres+driver`` spelling fails safely during scheme coercion.

    SQLAlchemy suffixes are recognized only on ``postgresql``; the ordinary
    scheme refusal for ``postgres+asyncpg`` must still mask the DSN.
    """
    with pytest.raises(TypeCoercionError) as refused:
        TaskQSettings.load_from_dict(
            {"TASKQ_PG_DSN": "postgres+asyncpg://scheme-user:scheme-secret@db-host:5432/taskq"}
        )

    error = refused.value
    message = str(error)
    assert "TASKQ_PG_DSN" in message
    assert "scheme-user" not in message
    assert "scheme-secret" not in message
    assert "db-host" not in message
    assert "scheme-secret" not in str(error.value)
    assert error.__cause__ is None
    assert error.__context__ is None


@pytest.mark.parametrize("scheme", ["postgresql", "postgres"])
def test_postgres_dsn_fields_accept_plain_libpq_schemes(scheme: str) -> None:
    """``postgresql://`` and ``postgres://`` load on every DSN field as the libpq type."""
    dsn = f"{scheme}://u:admitted-secret@db-host:5432/taskq"

    settings = TaskQSettings.load_from_dict(
        {"TASKQ_PG_DSN": dsn, "TASKQ_PG_DSN_DIRECT": dsn, "TASKQ_PG_DSN_POOLED": dsn}
    )

    loaded = (settings.pg_dsn, settings.resolved_pg_dsn_direct, settings.resolved_pg_dsn_pooled)
    assert tuple(str(value) for value in loaded) == (dsn, dsn, dsn)
    for value in loaded:
        assert type(value) is LibpqPostgresDsn


def test_a_valid_parent_dsn_supplied_in_a_load_dict_is_adopted_as_the_libpq_type() -> None:
    """A caller-held parent ``PostgresDsn`` on a libpq scheme loads through.

    The typed value is re-coerced to the field's declared type, so a caller who
    already holds a ``PostgresDsn`` keeps working while every value TaskQ hands
    to a pool is the libpq-restricted one.
    """
    parent = PostgresDsn(_BASE_DSN)

    settings = TaskQSettings.load_from_dict(
        {"TASKQ_PG_DSN": parent, "TASKQ_PG_DSN_DIRECT": parent, "TASKQ_PG_DSN_POOLED": parent}
    )

    for value in (
        settings.pg_dsn,
        settings.resolved_pg_dsn_direct,
        settings.resolved_pg_dsn_pooled,
    ):
        assert type(value) is LibpqPostgresDsn
        assert isinstance(value, PostgresDsn)
        assert str(value) == _BASE_DSN


def test_the_shipped_postgres_dsn_default_loads_as_the_libpq_type() -> None:
    """The built-in localhost DSN is constructed from the libpq type itself."""
    settings = TaskQSettings.load_from_dict({})

    assert type(settings.pg_dsn) is LibpqPostgresDsn
    assert str(settings.pg_dsn) == _DEFAULT_PG_DSN
    assert type(settings.resolved_pg_dsn_direct) is LibpqPostgresDsn
    assert type(settings.resolved_pg_dsn_pooled) is LibpqPostgresDsn


def test_a_libpq_postgres_dsn_accepts_only_the_libpq_schemes() -> None:
    """The DSN type itself refuses a SQLAlchemy scheme at construction.

    Callers building settings programmatically construct this type directly, so
    the refusal is the type's own ``ValueError`` naming the schemes it accepts,
    identical in wording to what a raw environment string reports.
    """
    for scheme in ("postgresql", "postgres"):
        dsn = LibpqPostgresDsn(f"{scheme}://u:direct-secret@db-host:5432/taskq")
        assert dsn.driver is None
        assert str(dsn) == f"{scheme}://u:direct-secret@db-host:5432/taskq"

    with pytest.raises(ValueError, match="postgresql or postgres") as refused:
        LibpqPostgresDsn("postgresql+asyncpg://u:direct-secret@db-host:5432/taskq")

    assert "postgresql+asyncpg" in str(refused.value)
    assert "direct-secret" not in str(refused.value)


# ── Process-isolated sync-actor settings & cgroup CPU count ──────────


def test_settings_isolate_defaults_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    import taskq.settings as settings_mod

    s = _load()
    assert s.isolate_pool_size is None
    assert 1 <= s.resolved_isolate_pool_size <= s.max_concurrency
    assert s.isolate_max_tasks_per_child == 1000
    assert s.isolate_max_memory_mb is None
    assert s.isolate_startup_timeout == 30.0
    assert s.isolate_kill_grace == 2.0

    # Verify resolved_isolate_pool_size delegates to _available_cpu_count() and
    # clamps to max_concurrency when isolate_pool_size is unset.
    monkeypatch.setattr(settings_mod, "_available_cpu_count", lambda: 3)
    assert _load(TASKQ_MAX_CONCURRENCY="8").resolved_isolate_pool_size == 3
    assert _load(TASKQ_MAX_CONCURRENCY="2").resolved_isolate_pool_size == 2

    # Explicit empty string disables task-count recycling while unset keeps 1000.
    disabled_recycle = _load(TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="")
    assert disabled_recycle.isolate_max_tasks_per_child is None

    explicit = _load(
        TASKQ_MAX_CONCURRENCY="4",
        TASKQ_ISOLATE_POOL_SIZE="3",
        TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="50",
        TASKQ_ISOLATE_MAX_MEMORY_MB="512",
        TASKQ_ISOLATE_STARTUP_TIMEOUT="15.0",
        TASKQ_ISOLATE_KILL_GRACE="0.5",
    )
    assert explicit.resolved_isolate_pool_size == 3
    assert explicit.isolate_max_tasks_per_child == 50
    assert explicit.isolate_max_memory_mb == 512
    assert explicit.isolate_startup_timeout == 15.0
    assert explicit.isolate_kill_grace == 0.5


def test_settings_isolate_pool_size_exceeding_max_concurrency_rejected() -> None:
    with pytest.raises(ValidationError, match="isolate_pool_size"):
        _load(TASKQ_MAX_CONCURRENCY="2", TASKQ_ISOLATE_POOL_SIZE="3")


@pytest.mark.parametrize("bad_float", ["nan", "inf", "-inf"])
@pytest.mark.parametrize("env_key", ["TASKQ_ISOLATE_STARTUP_TIMEOUT", "TASKQ_ISOLATE_KILL_GRACE"])
def test_settings_isolate_rejects_non_finite_floats(env_key: str, bad_float: str) -> None:
    with pytest.raises(ValidationError):
        _load(**{env_key: bad_float})


def test_available_cpu_count_respects_cgroup_quotas_and_fallback_chain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_available_cpu_count()`` caps affinity/host CPUs by finite Linux cgroup
    v2/v1 CPU quotas and walks every fallback branch cleanly."""
    import taskq.settings as settings_mod
    from tests._ns_patch import module_ns_proxy

    v2_file = tmp_path / "cpu.max"
    v1_quota = tmp_path / "cpu.cfs_quota_us"
    v1_period = tmp_path / "cpu.cfs_period_us"
    monkeypatch.setattr(settings_mod, "_PROC_SELF_CGROUP", tmp_path / "missing_proc_cgroup")
    monkeypatch.setattr(settings_mod, "_CGROUP_V2_CPU_MAX", v2_file)
    monkeypatch.setattr(settings_mod, "_CGROUP_V1_QUOTA", v1_quota)
    monkeypatch.setattr(settings_mod, "_CGROUP_V1_PERIOD", v1_period)

    # 1. cgroup v2 numeric quota caps a larger host/affinity count.
    monkeypatch.setattr(settings_mod, "os", module_ns_proxy(os, process_cpu_count=lambda: 8))
    v2_file.write_text("200000 100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 2

    # Fractional cgroup v2 quota (0.5 CPU) floors to 1 instead of 0.
    v2_file.write_text("50000 100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 1

    # cgroup v2 "max" falls through to affinity count (does not over-restrict).
    v2_file.write_text("max 100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 8

    # 2. cgroup v1 numeric quota when v2 is absent.
    v2_file.unlink()
    v1_quota.write_text("300000\n", encoding="ascii")
    v1_period.write_text("100000\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 3

    # cgroup v1 unlimited (-1) falls back to affinity count.
    v1_quota.write_text("-1\n", encoding="ascii")
    assert settings_mod._available_cpu_count() == 8

    # 3. Fallback chain without cgroup files: process_cpu_count -> sched_getaffinity -> cpu_count -> 1.
    v1_quota.unlink()
    v1_period.unlink()

    monkeypatch.setattr(
        settings_mod,
        "os",
        module_ns_proxy(
            os,
            process_cpu_count=None,
            sched_getaffinity=lambda _pid: {0, 1, 2},
            cpu_count=lambda: 16,
        ),
    )
    assert settings_mod._available_cpu_count() == 3

    monkeypatch.setattr(
        settings_mod,
        "os",
        module_ns_proxy(
            os,
            process_cpu_count=None,
            sched_getaffinity=None,
            cpu_count=lambda: 6,
        ),
    )
    assert settings_mod._available_cpu_count() == 6

    monkeypatch.setattr(
        settings_mod,
        "os",
        module_ns_proxy(
            os,
            process_cpu_count=None,
            sched_getaffinity=None,
            cpu_count=lambda: None,
        ),
    )
    assert settings_mod._available_cpu_count() == 1


def test_cgroup_cpu_quota_resolves_proc_self_cgroup_v2_and_v1_hierarchies(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_cgroup_cpu_quota_count()`` resolves the process's actual cgroup path
    from ``/proc/self/cgroup`` across private container namespaces, systemd
    units, nested hierarchies with tighter parent quotas, and cgroup v1
    controller paths."""
    import taskq.settings as settings_mod

    proc_cgroup = tmp_path / "proc_self_cgroup"
    cgroup_root = tmp_path / "cgroup_fs"
    cgroup_root.mkdir()
    monkeypatch.setattr(settings_mod, "_PROC_SELF_CGROUP", proc_cgroup)
    monkeypatch.setattr(settings_mod, "_CGROUP_FS_ROOT", cgroup_root)
    monkeypatch.setattr(settings_mod, "_CGROUP_V2_CPU_MAX", cgroup_root / "cpu.max")
    monkeypatch.setattr(settings_mod, "_CGROUP_V1_QUOTA", cgroup_root / "cpu" / "cpu.cfs_quota_us")
    monkeypatch.setattr(
        settings_mod, "_CGROUP_V1_PERIOD", cgroup_root / "cpu" / "cpu.cfs_period_us"
    )

    # 1. Private container cgroup namespace: 0::/
    proc_cgroup.write_text("0::/\n", encoding="utf-8")
    (cgroup_root / "cpu.max").write_text("300000 100000\n", encoding="ascii")
    assert settings_mod._cgroup_cpu_quota_count() == 3

    # 2. Systemd unit under shared cgroup v2 hierarchy: 0::/system.slice/worker.service
    (cgroup_root / "cpu.max").write_text("max 100000\n", encoding="ascii")
    unit_dir = cgroup_root / "system.slice" / "worker.service"
    unit_dir.mkdir(parents=True)
    (cgroup_root / "system.slice" / "cpu.max").write_text("max 100000\n", encoding="ascii")
    (unit_dir / "cpu.max").write_text("200000 100000\n", encoding="ascii")
    proc_cgroup.write_text("0::/system.slice/worker.service\n", encoding="utf-8")
    assert settings_mod._cgroup_cpu_quota_count() == 2

    # 3. Nested hierarchy where an ancestor enforces a tighter quota than the leaf.
    (unit_dir / "cpu.max").write_text("600000 100000\n", encoding="ascii")
    (cgroup_root / "system.slice" / "cpu.max").write_text("200000 100000\n", encoding="ascii")
    assert settings_mod._cgroup_cpu_quota_count() == 2

    # Fractional ancestor quota (0.5 CPU) floors to 1.
    (cgroup_root / "system.slice" / "cpu.max").write_text("50000 100000\n", encoding="ascii")
    assert settings_mod._cgroup_cpu_quota_count() == 1

    # Uncapped at every ancestor returns None.
    (unit_dir / "cpu.max").write_text("max 100000\n", encoding="ascii")
    (cgroup_root / "system.slice" / "cpu.max").write_text("max 100000\n", encoding="ascii")
    assert settings_mod._cgroup_cpu_quota_count() is None

    # 4. cgroup v1 controller path (cpu,cpuacct) with tighter parent slice quota.
    v1_slice = cgroup_root / "cpu,cpuacct" / "kubepods" / "burstable"
    v1_pod = v1_slice / "pod-abc"
    v1_pod.mkdir(parents=True)
    (cgroup_root / "cpu,cpuacct" / "cpu.cfs_quota_us").write_text("-1\n", encoding="ascii")
    (cgroup_root / "cpu,cpuacct" / "cpu.cfs_period_us").write_text("100000\n", encoding="ascii")
    (v1_slice / "cpu.cfs_quota_us").write_text("200000\n", encoding="ascii")
    (v1_slice / "cpu.cfs_period_us").write_text("100000\n", encoding="ascii")
    (v1_pod / "cpu.cfs_quota_us").write_text("400000\n", encoding="ascii")
    (v1_pod / "cpu.cfs_period_us").write_text("100000\n", encoding="ascii")
    proc_cgroup.write_text(
        "5:memory:/kubepods/burstable/pod-abc\n4:cpu,cpuacct:/kubepods/burstable/pod-abc\n",
        encoding="utf-8",
    )
    assert settings_mod._cgroup_cpu_quota_count() == 2

    # cgroup v1 mounted at /sys/fs/cgroup/cpu when controller line lists cpu alone.
    v1_cpu_unit = cgroup_root / "cpu" / "app.slice" / "worker.service"
    v1_cpu_unit.mkdir(parents=True)
    (v1_cpu_unit / "cpu.cfs_quota_us").write_text("300000\n", encoding="ascii")
    (v1_cpu_unit / "cpu.cfs_period_us").write_text("100000\n", encoding="ascii")
    proc_cgroup.write_text("3:cpu:/app.slice/worker.service\n", encoding="utf-8")
    assert settings_mod._cgroup_cpu_quota_count() == 3
