"""Settings load-boundary contracts for operator-controlled environment input.

* An empty value for a non-``Optional`` scalar or DSN field (and a
  whitespace-only value for a non-string scalar field) resolves to the field's
  declared default before any constraint or validator runs. Bounded fields
  keep their documented ranges, and ``post_load`` arithmetic receives real
  values rather than raising a raw ``TypeError``.

* Non-finite floats defeat comparison-built constraints and downstream range
  guards. Every declared float field rejects them with the typed
  ``DotEnvModelError`` family, naming the offending field under both
  ``validate=True`` and ``validate=False``.

* Libpq multi-host and Unix domain socket PostgreSQL DSNs (including IPv6
  literals) and ISO-8601 ``timedelta`` durations load through the settings
  models without losing endpoint validation or split-DSN provenance.
"""

from datetime import timedelta
from typing import Literal, get_args, get_origin

import pytest
from dotenvmodel import (
    DotEnvModelError,
    TypeCoercionError,
    ValidationError,
    generate_env_example,
    get_env_var_name,
)

from taskq.settings import TaskQSettings, WorkerSettings

_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"


def _load(overrides: dict[str, str], *, validate: bool = True) -> WorkerSettings:
    """Load WorkerSettings from a dict with the DSN defaulted.

    ``load_from_dict`` expects keys *with* the ``TASKQ_`` prefix and runs
    the same coercion, constraint, validator, and ``post_load`` pipeline
    as ``load()``.
    """
    base: dict[str, str] = {"TASKQ_PG_DSN": _DSN}
    base.update(overrides)
    return WorkerSettings.load_from_dict(base, validate=validate)


def _env_var(config_cls: type[TaskQSettings], name: str) -> str:
    """The environment variable a field resolves from (alias or prefix + upper)."""
    _, field_info = config_cls.get_fields()[name]
    return get_env_var_name(name, field_info.alias, config_cls.env_prefix)


# ── An empty env value never leaves a non-Optional field None ──────────


@pytest.mark.parametrize(
    "config_cls", [TaskQSettings, WorkerSettings], ids=["TaskQSettings", "WorkerSettings"]
)
@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
def test_every_non_optional_field_handles_empty_env_value(
    config_cls: type[TaskQSettings],
    validate: bool,
) -> None:
    """Every non-Optional field across ``TaskQSettings`` and ``WorkerSettings``
    keeps a non-``None`` contract when set to ``""`` under both validation
    modes: scalar/DSN fields fall back to their declared default, and string,
    ``Literal``, or collection fields either keep a non-``None`` empty value
    or fail with a typed ``ValidationError`` / ``TypeCoercionError`` naming
    the field."""
    defaults = config_cls.load_from_dict({}, validate=validate)
    for name, (field_type, _field_info) in config_cls.get_fields().items():
        if type(None) in get_args(field_type):
            continue
        env_var = _env_var(config_cls, name)
        if field_type is str or get_origin(field_type) in {Literal, list, dict, set, tuple}:
            try:
                loaded = config_cls.load_from_dict({env_var: ""}, validate=validate)
            except (ValidationError, TypeCoercionError) as refusal:
                assert refusal.field_name == name
                assert refusal.env_var_name == env_var
            else:
                assert getattr(loaded, name) is not None, name
            continue

        loaded = config_cls.load_from_dict({env_var: ""}, validate=validate)
        value = getattr(loaded, name)
        expected = getattr(defaults, name)
        assert value is not None, name
        assert type(value) is type(expected), name
        assert value == expected, name
        if name == "pg_dsn":
            assert loaded.is_dsn_configured() is False


@pytest.mark.parametrize("blank", ["   ", "\t", " \n\t "], ids=["spaces", "tab", "mixed"])
@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
def test_whitespace_only_non_string_scalars_resolve_as_unset(
    blank: str,
    validate: bool,
) -> None:
    """Whitespace-only env values on non-string scalars act as unset.

    Non-Optional scalars (including ``default=True`` safety/auth flags, ints,
    floats, and timedeltas) fall back to their declared defaults rather than
    failing coercion or silently inverting ``True`` defaults to ``False``;
    Optional non-string scalars resolve to ``None``. A ``Literal`` choice field
    is not a non-string scalar: it keeps member validation (see
    ``test_choice_fields_keep_member_validation_for_whitespace_only_values``).
    """
    defaults = _load({}, validate=validate)
    loaded = _load(
        {
            "TASKQ_ADMIN_UI_REQUIRE_AUTH": blank,
            "TASKQ_HEALTH_REQUIRE_TOKEN": blank,
            "TASKQ_WATCHDOG_ENABLED": blank,
            "TASKQ_QUEUES_STRICT": blank,
            "TASKQ_ADMIN_PORT": blank,
            "TASKQ_HEARTBEAT_INTERVAL": blank,
            "TASKQ_PRUNE_RETENTION_PERIOD": blank,
            "TASKQ_HEALTH_PORT": blank,
            "TASKQ_IDLE_MAX_RUNTIME": blank,
        },
        validate=validate,
    )

    assert loaded.admin_ui_require_auth is True
    assert loaded.health_require_token is True
    assert loaded.watchdog_enabled is True
    assert loaded.queues_strict is False
    assert loaded.admin_port == defaults.admin_port
    assert loaded.heartbeat_interval == defaults.heartbeat_interval
    assert loaded.prune_retention_period == defaults.prune_retention_period
    assert loaded.health_port is None
    assert loaded.idle_max_runtime is None


@pytest.mark.parametrize("blank", ["   ", "\t", " \n\t "], ids=["spaces", "tab", "mixed"])
@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
def test_choice_fields_keep_member_validation_for_whitespace_only_values(
    blank: str,
    validate: bool,
) -> None:
    """A whitespace-only value for a ``Literal`` choice field keeps its member check.

    ``Literal`` is not one of the scalar types whose blank value means unset:
    a defaulted non-Optional choice falls back to its default, while an
    ``Optional`` one (``redis_protocol``) has no default to resolve and refuses
    the value, naming the field and the allowed members instead of quietly
    reading as unset. An empty value still means unset for both.
    """
    defaults = _load({}, validate=validate)
    assert defaults.rate_limit_sync_failure_policy == "warn"
    assert (
        _load(
            {"TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY": blank}, validate=validate
        ).rate_limit_sync_failure_policy
        == "warn"
    )
    assert _load({"TASKQ_REDIS_PROTOCOL": ""}, validate=validate).redis_protocol is None

    with pytest.raises(TypeCoercionError) as refusal:
        _load({"TASKQ_REDIS_PROTOCOL": blank}, validate=validate)

    assert refusal.value.field_name == "redis_protocol"
    assert refusal.value.env_var_name == "TASKQ_REDIS_PROTOCOL"
    assert "2, 3" in str(refusal.value)


def test_actor_defaults_blank_values_fall_back_to_literal() -> None:
    """Empty and whitespace-only TASKQ_ACTOR_DEFAULTS values resolve to the
    default rollout mode, and the generated env example documents the field."""
    for blank in ("", "   ", "\t"):
        assert _load({"TASKQ_ACTOR_DEFAULTS": blank}).actor_defaults == "literal"
    assert "TASKQ_ACTOR_DEFAULTS" in generate_env_example(WorkerSettings)


def test_allow_autonomous_sub_enqueues_is_worker_only_and_defaults_false() -> None:
    """The opt-in is a ``WorkerSettings`` knob only: clients never see it,
    and its unset/blank value keeps the default ``False``."""
    assert "allow_autonomous_sub_enqueues" not in TaskQSettings.get_fields()
    assert (
        _env_var(WorkerSettings, "allow_autonomous_sub_enqueues")
        == "TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES"
    )
    assert _load({}).allow_autonomous_sub_enqueues is False
    for blank in ("", "   ", "\t"):
        assert (
            _load({"TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES": blank}).allow_autonomous_sub_enqueues
            is False
        )


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("true", True), ("false", False), ("1", True), ("0", False)],
    ids=["true", "false", "one", "zero"],
)
def test_allow_autonomous_sub_enqueues_env_coercion(raw: str, expected: bool) -> None:
    loaded = _load({"TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES": raw})
    assert loaded.allow_autonomous_sub_enqueues is expected


def test_allow_autonomous_sub_enqueues_rejects_malformed_value_naming_field() -> None:
    with pytest.raises(TypeCoercionError) as refusal:
        _load({"TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES": "not-a-bool"})
    assert refusal.value.field_name == "allow_autonomous_sub_enqueues"
    assert refusal.value.env_var_name == "TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES"


def test_defaults_load_with_every_non_optional_field_populated() -> None:
    """The default load leaves no non-Optional field None.

    The generic form of the boundary: whatever an individual field's stack
    trace, the invariant is "a loaded settings object honours its own
    declarations" -- a non-Optional field is a value, not the None sentinel
    validation uses for 'was not supplied'.
    """
    settings = _load({})
    offenders = [
        name
        for name, (field_type, _) in WorkerSettings.get_fields().items()
        if getattr(settings, name) is None and type(None) not in get_args(field_type)
    ]
    assert offenders == []


# ── Libpq multi-host PostgresDsn & ISO-8601 timedelta durations ────────


@pytest.mark.parametrize(
    ("dsn", "expected_hosts"),
    [
        (
            "postgresql://taskq:secret@primary.db.internal:5432,standby.db.internal:5433/taskq",
            (("primary.db.internal", 5432), ("standby.db.internal", 5433)),
        ),
        (
            "postgres://taskq:secret@pg-a,pg-b:6432/taskq?target_session_attrs=read-write",
            (("pg-a", 5432), ("pg-b", 6432)),
        ),
        (
            "postgresql://taskq:secret@[::1]:5432,[2001:db8::1]:5433/taskq",
            (("::1", 5432), ("2001:db8::1", 5433)),
        ),
    ],
    ids=["host-ports", "default-port-plus-query", "ipv6-literals"],
)
def test_multi_host_libpq_postgres_dsn_loads_and_preserves_endpoints(
    dsn: str,
    expected_hosts: tuple[tuple[str, int], ...],
) -> None:
    """Multi-host libpq PostgreSQL URLs load cleanly through TaskQSettings."""
    settings = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": dsn})

    assert settings.is_dsn_configured() is True
    assert str(settings.pg_dsn) == dsn
    assert str(settings.resolved_pg_dsn_direct) == dsn
    assert str(settings.resolved_pg_dsn_pooled) == dsn
    assert settings.pg_dsn.hosts == expected_hosts
    assert settings.pg_dsn.host == expected_hosts[0][0]
    assert settings.pg_dsn.port == expected_hosts[0][1]
    assert settings.pg_dsn.database == "taskq"


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://taskq:taskq@/taskq?host=/var/run/postgresql",
        "postgresql:///taskq?host=/var/run/postgresql",
    ],
    ids=["with-credentials", "without-credentials"],
)
def test_unix_socket_libpq_postgres_dsn_loads_and_preserves_socket_host(dsn: str) -> None:
    """Libpq Unix domain socket PostgreSQL URLs load cleanly through TaskQSettings and WorkerSettings."""
    settings = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": dsn})
    worker = WorkerSettings.load_from_dict({"TASKQ_PG_DSN": dsn})

    for loaded in (settings, worker):
        assert loaded.is_dsn_configured() is True
        assert str(loaded.pg_dsn) == dsn
        assert str(loaded.resolved_pg_dsn_direct) == dsn
        assert str(loaded.resolved_pg_dsn_pooled) == dsn
        assert loaded.pg_dsn.host == "/var/run/postgresql"
        assert loaded.pg_dsn.hosts == (("/var/run/postgresql", 5432),)
        assert loaded.pg_dsn.database == "taskq"


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://taskq:taskq@/",
        "postgresql:///taskq?host=",
    ],
    ids=["missing-host-and-query", "empty-host-query-param"],
)
def test_hostless_postgres_dsn_without_socket_param_is_rejected(dsn: str) -> None:
    """Truly hostless PostgreSQL URLs without a non-empty host query parameter fail typed."""
    with pytest.raises(TypeCoercionError) as refusal:
        TaskQSettings.load_from_dict({"TASKQ_PG_DSN": dsn})

    assert refusal.value.field_name == "pg_dsn"
    assert refusal.value.env_var_name == "TASKQ_PG_DSN"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("PT5S", timedelta(seconds=5)),
        ("PT24H", timedelta(hours=24)),
        ("P120D", timedelta(days=120)),
        ("P2W", timedelta(weeks=2)),
        ("P1DT2H30M", timedelta(days=1, hours=2, minutes=30)),
        ("PT1.5S", timedelta(seconds=1.5)),
        ("7d", timedelta(days=7)),
        ("3600", timedelta(seconds=3600)),
    ],
    ids=["PT5S", "PT24H", "P120D", "P2W", "P1DT2H30M", "PT1.5S", "7d", "seconds"],
)
def test_timedelta_settings_accept_iso8601_and_human_durations(
    raw: str,
    expected: timedelta,
) -> None:
    """ISO-8601 and human-readable duration forms parse cleanly for timedelta settings."""
    settings = _load({"TASKQ_PRUNE_RETENTION_PERIOD": raw})

    assert settings.prune_retention_period == expected


@pytest.mark.parametrize(
    "raw", ["P1Y", "P1M", "PT", "1hour"], ids=["years", "months", "empty-T", "trailing"]
)
def test_timedelta_settings_reject_unrepresentable_or_malformed_durations(raw: str) -> None:
    """Unrepresentable ISO-8601 calendar units and malformed durations fail typed."""
    with pytest.raises(TypeCoercionError) as refusal:
        _load({"TASKQ_PRUNE_RETENTION_PERIOD": raw})

    assert refusal.value.field_name == "prune_retention_period"
    assert refusal.value.env_var_name == "TASKQ_PRUNE_RETENTION_PERIOD"


# ── nan/inf must not defeat the comparison-built bounds ────────────────


@pytest.mark.parametrize(
    ("field_name", "junk"),
    [
        # nan passes ge=0.5 (nan < 0.5 is False); the heartbeat loop would
        # then schedule on nan.
        ("heartbeat_interval", "nan"),
        # nan passes ge=1024 and len(data) > nan is always False, so the
        # documented result-size cap could never fire.
        ("result_max_bytes", "nan"),
        # post_load's cascade arithmetic accepts nan (every comparison is
        # False) -- the lease invariant check is equally nan-transparent.
        ("heartbeat_interval", "-nan"),
        ("result_max_bytes", "inf"),
        ("heartbeat_interval", "inf"),
        # The unconstrained lock budgets: no ge/gt/le at all, so nan would
        # reach the set_config bind and crash there; the GUC convention
        # makes a negative count legal, so only non-finite input is junk.
        ("max_pending_lock_timeout_ms", "nan"),
        ("unique_for_lock_timeout_ms", "nan"),
        ("idempotency_lock_timeout_ms", "nan"),
        ("token_bucket_lock_timeout_ms", "nan"),
        ("sliding_window_lock_timeout_ms", "nan"),
    ],
)
def test_non_finite_float_setting_is_a_typed_rejection(field_name: str, junk: str) -> None:
    """A non-finite float in a duration or budget field fails the load."""
    with pytest.raises(DotEnvModelError):
        _load({_env_var(WorkerSettings, field_name): junk})


def test_non_finite_rejection_names_the_field() -> None:
    """The rejection names the mistyped field, not a bystander.

    ``inf`` for heartbeat_interval would otherwise be rejected only by
    post_load's lease-cascade check -- a typed error that blames
    ``lock_lease`` for an operator typo in ``TASKQ_HEARTBEAT_INTERVAL``.
    """
    with pytest.raises(ValidationError) as refusal:
        _load({_env_var(WorkerSettings, "heartbeat_interval"): "inf"})

    assert refusal.value.field_name == "heartbeat_interval"
    assert refusal.value.env_var_name == "TASKQ_HEARTBEAT_INTERVAL"


def test_finite_validator_holds_under_validate_false() -> None:
    """The finite check holds on the unvalidated load path too.

    Built-in constraints are skipped under ``validate=False``; the hook form
    (the same choice ``_log_format_validator`` documents) is what keeps the
    nan hole closed for every load-and-inspect caller.
    """
    with pytest.raises(DotEnvModelError):
        _load({"TASKQ_HEARTBEAT_INTERVAL": "nan"}, validate=False)


@pytest.mark.parametrize("junk", ["nan", "inf"])
def test_taskq_settings_floats_are_finite_too(junk: str) -> None:
    """The base TaskQSettings carries the same boundary, not just the
    worker subclass."""
    with pytest.raises(DotEnvModelError):
        TaskQSettings.load_from_dict(
            {"TASKQ_PG_DSN": _DSN, "TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS": junk}
        )


def test_zero_stays_legal_where_the_docs_say_zero() -> None:
    """The finite check must not narrow a documented-zero field.

    ``cancellation_grace_period`` and friends document ``ge=0``: zero is
    a legal value (the fast-test fixtures rely on it), so only
    non-finite junk and negatives are refused there.
    """
    settings = _load(
        {
            _env_var(WorkerSettings, "cancellation_grace_period"): "0",
            _env_var(WorkerSettings, "cleanup_grace_period"): "0",
            _env_var(WorkerSettings, "reclaim_event_visibility_delay"): "0",
        }
    )
    assert settings.cancellation_grace_period == 0.0
    assert settings.cleanup_grace_period == 0.0
    assert settings.reclaim_event_visibility_delay == 0.0


def test_negative_stays_legal_for_the_lock_budget_guc_convention() -> None:
    """The lock budgets document '0 (or less) waits indefinitely' -- the
    finite check must not take the documented negative form away."""
    settings = _load({_env_var(WorkerSettings, "max_pending_lock_timeout_ms"): "-1"})
    assert settings.max_pending_lock_timeout_ms == -1.0


@pytest.mark.parametrize("validate", [True, False], ids=["validate_true", "validate_false"])
def test_every_float_field_rejects_a_non_finite_value(validate: bool) -> None:
    """Every float field the settings declare is finite-checked.

    The per-field parametrized pins above cover a sample and can drift
    behind a newly added field; this one enumerates the registry and fails
    if any float field loads a non-finite value, so the class stays closed
    as the file grows. Both validation modes must name the offending field
    and the environment variable the operator can correct.
    """
    for name, (field_type, _field_info) in WorkerSettings.get_fields().items():
        if field_type is not float and float not in get_args(field_type):
            continue
        env_var = _env_var(WorkerSettings, name)
        with pytest.raises(ValidationError) as refusal:
            WorkerSettings.load_from_dict({"TASKQ_PG_DSN": _DSN, env_var: "nan"}, validate=validate)
        assert refusal.value.field_name == name
        assert refusal.value.env_var_name == env_var


def test_generate_env_example_masks_dsn_and_round_trips_timedelta_defaults() -> None:
    """Generated ``.env.example`` masks DSN passwords, renders the libpq DSN type,
    and renders ``timedelta`` defaults in round-trip parseable ISO-8601 form."""
    rendered = generate_env_example(WorkerSettings)
    defaults = WorkerSettings.load_from_dict({})

    assert '# TASKQ_PG_DSN="postgresql://taskq:***@localhost:5432/taskq"' in rendered
    assert "taskq:taskq@" not in rendered

    # The reference operators read names each DSN field's declared type, so a
    # refusal a ``+driver`` scheme earns is attributable to the type they see.
    assert "# Type: LibpqPostgresDsn\n" in rendered
    assert "# Type: LibpqPostgresDsn | None" in rendered
    assert "# Type: PostgresDsn" not in rendered

    parsed_durations: dict[str, str] = {}
    for line in rendered.splitlines():
        if line.startswith("# TASKQ_PRUNE_RETENTION_"):
            assignment = line.removeprefix("# ")
            if "=" in assignment:
                key, value = assignment.split("=", 1)
                parsed_durations[key] = value

    assert parsed_durations["TASKQ_PRUNE_RETENTION_SUCCEEDED"] == "P30D"
    assert parsed_durations["TASKQ_PRUNE_RETENTION_FAILED"] == "P90D"

    reloaded = _load(parsed_durations)
    assert reloaded.prune_retention_succeeded == defaults.prune_retention_succeeded
    assert reloaded.prune_retention_failed == defaults.prune_retention_failed
    assert reloaded.prune_retention_cancelled == defaults.prune_retention_cancelled
    assert reloaded.prune_retention_abandoned == defaults.prune_retention_abandoned


def test_admin_ui_workflows_enabled_reads_its_documented_env_var() -> None:
    """The workflow surface switch is an operator-facing boolean: false turns it
    off, an unset or blank value keeps the shipped default (the surface on),
    and a non-boolean value is refused rather than silently coerced."""
    assert TaskQSettings.load_from_dict({}).admin_ui_workflows_enabled is True
    assert (
        TaskQSettings.load_from_dict(
            {"TASKQ_ADMIN_UI_WORKFLOWS_ENABLED": "true"}
        ).admin_ui_workflows_enabled
        is True
    )
    assert (
        TaskQSettings.load_from_dict(
            {"TASKQ_ADMIN_UI_WORKFLOWS_ENABLED": "false"}
        ).admin_ui_workflows_enabled
        is False
    )
    assert (
        TaskQSettings.load_from_dict(
            {"TASKQ_ADMIN_UI_WORKFLOWS_ENABLED": ""}
        ).admin_ui_workflows_enabled
        is True
    )
    with pytest.raises(TypeCoercionError) as refusal:
        TaskQSettings.load_from_dict({"TASKQ_ADMIN_UI_WORKFLOWS_ENABLED": "maybe"})
    assert refusal.value.field_name == "admin_ui_workflows_enabled"
