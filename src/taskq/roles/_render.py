"""Load and render the packaged TaskQ role baseline SQL templates."""

from __future__ import annotations

from functools import lru_cache
from importlib import resources

from taskq._json import dumps_str
from taskq.roles._config import RoleBaselineConfig

__all__ = ["render_role_baseline_sql", "render_verify_baseline_sql"]

_SETTING_SCHEMA = "taskq_roles.schema"
_SETTING_OWNER = "taskq_roles.owner_role"
_SETTING_MIGRATION_ROLES = "taskq_roles.migration_roles"
_SETTING_RUNTIME_ROLES = "taskq_roles.runtime_roles"
_SETTING_EXCLUDE_WORKFLOWS = "taskq_roles.exclude_workflows"
_SETTING_EXCLUDE_LEADER = "taskq_roles.exclude_leader"


@lru_cache(maxsize=4)
def packaged_sql(filename: str) -> str:
    return resources.files("taskq.roles").joinpath(filename).read_text(encoding="utf-8")


def _sql_literal(value: str) -> str:
    """Render *value* as a PostgreSQL string literal safe in any session mode.

    Doubling quotes is safe under both ``standard_conforming_strings`` modes;
    a value containing a backslash uses an escape string with backslashes
    escaped too, so an off-mode session cannot terminate the literal early.
    """
    quoted = value.replace("'", "''")
    if "\\" in value:
        return "E'" + quoted.replace("\\", "\\\\") + "'"
    return "'" + quoted + "'"


def _roles_json(roles: tuple[str, ...]) -> str:
    return dumps_str(list(roles))


def settings_pairs(config: RoleBaselineConfig) -> tuple[tuple[str, str], ...]:
    return (
        (_SETTING_SCHEMA, config.schema),
        (_SETTING_OWNER, config.owner_role),
        (_SETTING_MIGRATION_ROLES, _roles_json(tuple(config.migration_roles))),
        (_SETTING_RUNTIME_ROLES, _roles_json(tuple(config.runtime_roles))),
        (
            _SETTING_EXCLUDE_WORKFLOWS,
            "true" if config.exclude_workflows else "false",
        ),
        (_SETTING_EXCLUDE_LEADER, "true" if config.exclude_leader else "false"),
    )


def _prelude_lines(pairs: tuple[tuple[str, str], ...]) -> list[str]:
    return [
        f"SELECT pg_catalog.set_config({_sql_literal(name)}, {_sql_literal(value)}, false);"
        for name, value in pairs
    ]


def _reset_lines(pairs: tuple[tuple[str, str], ...]) -> list[str]:
    return [f"SELECT pg_catalog.set_config({_sql_literal(name)}, '', false);" for name, _ in pairs]


def _indent(text: str, spaces: int) -> str:
    prefix = " " * spaces
    return "\n".join(prefix + line if line else line for line in text.splitlines())


def render_role_baseline_sql(config: RoleBaselineConfig) -> str:
    """Render a self-contained, idempotent apply script for *config*.

    The script sets the ``taskq_roles.*`` session settings from safely
    quoted literals, runs the packaged ``apply_baseline.sql`` template, and
    clears those settings again. The DO block is atomic on its own, so the
    script works when piped directly to ``psql -v ON_ERROR_STOP=1``.
    """
    pairs = settings_pairs(config)
    template = packaged_sql("apply_baseline.sql").rstrip("\n")
    lines = [
        "-- TaskQ database role baseline (apply).",
        *_prelude_lines(pairs),
        template,
        *_reset_lines(pairs),
    ]
    return "\n".join(lines) + "\n"


def render_verify_baseline_sql(config: RoleBaselineConfig) -> str:
    """Render a self-contained, fail-closed verification script for *config*.

    The script wraps the packaged ``verify_baseline.sql`` query in a DO block
    that raises when any finding is returned, so a pipeline exits non-zero
    with every offending object, role, and privilege named in the message.
    """
    pairs = settings_pairs(config)
    query = packaged_sql("verify_baseline.sql").strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()
    wrapped_query = _indent(query, 8)
    wrapper = "\n".join(
        [
            "DO $taskq_roles_verify$",
            "DECLARE",
            "    v_finding_count integer;",
            "    v_findings text;",
            "BEGIN",
            "    WITH verification_findings AS (",
            wrapped_query,
            "    )",
            "    SELECT",
            "        count(*),",
            "        string_agg(",
            "            message,",
            "            E'\\n'",
            "            ORDER BY code, role_name, object_name, privilege, message",
            "        )",
            "      INTO v_finding_count, v_findings",
            "      FROM verification_findings;",
            "",
            "    IF v_finding_count > 0 THEN",
            "        RAISE EXCEPTION '%',",
            "            pg_catalog.format(",
            "                'TaskQ role baseline verification failed with %s finding(s) for schema %s:%s%s',",
            "                v_finding_count,",
            "                pg_catalog.current_setting('taskq_roles.schema'),",
            "                E'\\n',",
            "                v_findings",
            "            );",
            "    END IF;",
            "",
            "    RAISE NOTICE '%',",
            "        pg_catalog.format(",
            "            'TaskQ role baseline verification passed for schema %s',",
            "            pg_catalog.current_setting('taskq_roles.schema')",
            "        );",
            "END",
            "$taskq_roles_verify$;",
        ]
    )
    lines = [
        "-- TaskQ database role baseline (verify).",
        *_prelude_lines(pairs),
        wrapper,
        *_reset_lines(pairs),
    ]
    return "\n".join(lines) + "\n"
