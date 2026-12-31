"""Unit tests for the packaged least-privilege database role baseline.

The live PostgreSQL behaviour lives in ``test_roles_baseline_pg.py``. This
module pins the boundary contract that needs no database: identifier
validation, role-overlap refusal, managed-identity quoting in rendered SQL,
and the fail-closed shape of the rendered verification script.
"""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from taskq.roles import (
    RoleBaselineConfig,
    RoleFinding,
    RoleVerificationReport,
    render_role_baseline_sql,
    render_verify_baseline_sql,
)

_SCHEMA = "taskq"
_OWNER = "taskq_owner"
_MIGRATION = "taskq_migrate"
_RUNTIME = "taskq_runtime"


def _config(
    *,
    schema: str = _SCHEMA,
    owner_role: str = _OWNER,
    migration_roles: Sequence[str] = (_MIGRATION,),
    runtime_roles: Sequence[str] = (_RUNTIME,),
    exclude_workflows: bool = False,
    exclude_leader: bool = False,
) -> RoleBaselineConfig:
    return RoleBaselineConfig(
        schema=schema,
        owner_role=owner_role,
        migration_roles=tuple(migration_roles),
        runtime_roles=tuple(runtime_roles),
        exclude_workflows=exclude_workflows,
        exclude_leader=exclude_leader,
    )


@pytest.mark.parametrize(
    "role",
    [
        "lowercase",
        "MixedCase",
        "svc-taskq.migrate@corp.example",
        "TaskQ-Owner@Entra.ID",
        'role"with-quote',
        "role'with-apostrophe",
        "a" * 63,
    ],
    ids=[
        "lowercase",
        "mixed-case",
        "hyphen-dot-at",
        "managed-identity",
        "embedded-double-quote",
        "embedded-single-quote",
        "max-63-bytes",
    ],
)
def test_role_baseline_config_accepts_legal_quoted_identifiers(role: str) -> None:
    config = _config(
        owner_role=role,
        migration_roles=("other-migrate",),
        runtime_roles=("other-runtime",),
    )

    assert config.owner_role == role


def test_role_baseline_config_normalizes_role_lists() -> None:
    config = _config(
        migration_roles=["svc-a.migrate@corp", "svc-a.migrate@corp", "svc-b"],
        runtime_roles=["Runtime@corp", "Runtime@corp"],
    )

    assert config.migration_roles == ("svc-a.migrate@corp", "svc-b")
    assert config.runtime_roles == ("Runtime@corp",)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("owner_role", ""),
        ("owner_role", "bad\x00role"),
        ("owner_role", "a" * 64),
        ("owner_role", "\u00e9" * 32),
        ("migration_roles", ("",)),
        ("runtime_roles", ("a" * 64,)),
    ],
    ids=[
        "empty",
        "nul-byte",
        "over-63-bytes",
        "over-63-utf8-bytes",
        "empty-migration",
        "overlong-runtime",
    ],
)
def test_role_baseline_config_rejects_invalid_role_identifiers(
    field: str, value: str | tuple[str, ...]
) -> None:
    with pytest.raises(ValueError):
        if field == "owner_role":
            assert isinstance(value, str)
            _config(owner_role=value)
        elif field == "migration_roles":
            assert isinstance(value, tuple)
            _config(migration_roles=value)
        else:
            assert isinstance(value, tuple)
            _config(runtime_roles=value)


@pytest.mark.parametrize("schema", ["", "taskq;drop", "1taskq", "task-q"])
def test_role_baseline_config_rejects_invalid_schema(schema: str) -> None:
    with pytest.raises(ValueError):
        _config(schema=schema)


def test_role_baseline_config_rejects_schema_beyond_postgresql_identifier_limit() -> None:
    # PostgreSQL truncates identifiers past NAMEDATALEN - 1; the config layer
    # refuses the name instead of letting a truncated catalog entry answer.
    with pytest.raises(ValueError, match="at most 63"):
        _config(schema="t" + "x" * 63)


def test_role_baseline_config_accepts_schema_at_postgresql_identifier_limit() -> None:
    config = _config(schema="t" + "x" * 62)

    assert config.schema == "t" + "x" * 62


def test_role_baseline_config_rejects_string_instead_of_role_sequence() -> None:
    with pytest.raises(ValueError, match="iterable of role names"):
        RoleBaselineConfig(
            schema=_SCHEMA,
            owner_role=_OWNER,
            migration_roles=_MIGRATION,
            runtime_roles=(_RUNTIME,),
        )


@pytest.mark.parametrize(
    ("owner_role", "migration_roles", "runtime_roles"),
    [
        (_OWNER, (_OWNER,), (_RUNTIME,)),
        (_OWNER, (_MIGRATION,), (_OWNER,)),
        (_OWNER, (_MIGRATION,), ("shared-role", _MIGRATION)),
    ],
    ids=["owner-in-migrations", "owner-in-runtimes", "runtime-in-migrations"],
)
def test_role_baseline_config_rejects_overlapping_roles(
    owner_role: str,
    migration_roles: tuple[str, ...],
    runtime_roles: tuple[str, ...],
) -> None:
    with pytest.raises(ValueError):
        _config(
            owner_role=owner_role,
            migration_roles=migration_roles,
            runtime_roles=runtime_roles,
        )


def test_render_apply_sql_quotes_managed_identity_values_safely() -> None:
    config = _config(
        schema="taskq_app",
        owner_role="Owner-O'Role@corp.example",
        migration_roles=('Svc.Migrate@corp"example',),
        runtime_roles=("Mixed-Runtime@corp.example",),
    )

    rendered = render_role_baseline_sql(config)

    assert "SELECT pg_catalog.set_config('taskq_roles.schema', 'taskq_app', false);" in rendered
    assert "'Owner-O''Role@corp.example'" in rendered
    assert 'E\'["Svc.Migrate@corp\\\\"example"]\'' in rendered
    assert "'[\"Mixed-Runtime@corp.example\"]'" in rendered
    assert "DO $taskq_roles$" in rendered
    assert "ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I" in rendered


def test_render_apply_sql_escapes_backslashes_for_any_string_mode() -> None:
    config = _config(runtime_roles=("Runtime\\Backslash'Quote",))

    rendered = render_role_baseline_sql(config)

    assert "E'[\"Runtime\\\\\\\\Backslash''Quote\"]'" in rendered


def test_render_apply_sql_reflects_exclusion_flags() -> None:
    rendered = render_role_baseline_sql(_config(exclude_workflows=True, exclude_leader=True))

    assert (
        "SELECT pg_catalog.set_config('taskq_roles.exclude_workflows', 'true', false);" in rendered
    )
    assert "SELECT pg_catalog.set_config('taskq_roles.exclude_leader', 'true', false);" in rendered


def test_render_verify_sql_fails_closed_on_findings() -> None:
    rendered = render_verify_baseline_sql(_config())

    assert "DO $taskq_roles_verify$" in rendered
    assert "RAISE EXCEPTION" in rendered
    assert "TaskQ role baseline verification failed" in rendered
    assert "WITH verification_findings AS (" in rendered
    assert "missing_privilege" in rendered
    assert "forbidden_default_privilege" in rendered


def test_render_verify_sql_embeds_configured_values() -> None:
    rendered = render_verify_baseline_sql(
        _config(
            schema="taskq_verify",
            owner_role="Owner@corp.example",
            migration_roles=("Mig-One@corp.example", "Mig-Two@corp.example"),
            runtime_roles=("Runtime@corp.example",),
            exclude_workflows=True,
        )
    )

    assert "SELECT pg_catalog.set_config('taskq_roles.schema', 'taskq_verify', false);" in rendered
    assert (
        "SELECT pg_catalog.set_config('taskq_roles.migration_roles', "
        '\'["Mig-One@corp.example","Mig-Two@corp.example"]\', false);'
    ) in rendered
    assert (
        "SELECT pg_catalog.set_config('taskq_roles.exclude_workflows', 'true', false);" in rendered
    )


def test_role_verification_report_exposes_fail_closed_state_and_messages() -> None:
    finding = RoleFinding(
        code="missing_privilege",
        message="runtime role rt is missing SELECT on table taskq.jobs",
        role="rt",
        object_name="taskq.jobs",
        privilege="SELECT",
    )
    report = RoleVerificationReport(findings=(finding,))

    assert report.ok is False
    assert not report
    assert list(report) == [finding]
    assert str(finding) == finding.message
    assert "runtime role rt" in str(report)

    passing = RoleVerificationReport(findings=())
    assert passing.ok is True
    assert passing
    assert str(passing) == "TaskQ role baseline verification passed"
