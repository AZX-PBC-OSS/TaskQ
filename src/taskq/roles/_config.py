"""Validated configuration for the TaskQ database role baseline."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from taskq.constants import PG_MAX_IDENTIFIER_BYTES, require_schema

__all__ = ["RoleBaselineConfig"]


def _validate_role_name(name: object, what: str) -> str:
    """Validate one role identifier without restricting legal quoted names.

    PostgreSQL accepts quoted role names containing hyphens, dots, ``@``,
    mixed case, and embedded double quotes, and rejects NULs and identifiers
    longer than ``NAMEDATALEN - 1`` UTF-8 bytes. Managed identities such as
    Entra ID, RDS IAM, and Vault role names use exactly those characters, so
    validation enforces PostgreSQL's limits rather than an ASCII-only subset.
    """
    if not isinstance(name, str):
        raise ValueError(f"{what} must be a string, got {type(name).__name__}")
    if not name:
        raise ValueError(f"{what} must not be empty")
    if "\x00" in name:
        raise ValueError(f"{what} must not contain NUL characters")
    byte_length = len(name.encode("utf-8"))
    if byte_length > PG_MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"{what} must be at most {PG_MAX_IDENTIFIER_BYTES} UTF-8 bytes, got {byte_length}"
        )
    return name


def _validate_schema(schema: object) -> str:
    if not isinstance(schema, str):
        raise ValueError(f"schema must be a string, got {type(schema).__name__}")
    validated = require_schema(schema)
    # Chars == bytes: require_schema admits ASCII only. PostgreSQL truncates
    # identifiers longer than NAMEDATALEN - 1, so a longer schema would
    # silently address a truncated catalog entry instead of failing here.
    if len(validated) > PG_MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"schema must be at most {PG_MAX_IDENTIFIER_BYTES} bytes "
            f"(PostgreSQL NAMEDATALEN truncates longer identifiers), got {len(validated)}"
        )
    return validated


def _validate_bool(value: object, what: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{what} must be a boolean")
    return value


def _normalize_roles(roles: Iterable[str], what: str) -> tuple[str, ...]:
    if isinstance(roles, str):
        raise ValueError(f"{what} must be an iterable of role names, not a string")
    validated = tuple(_validate_role_name(role, what) for role in roles)
    # Preserve declaration order while keeping the rendered settings stable.
    return tuple(dict.fromkeys(validated))


@dataclass(frozen=True, slots=True)
class RoleBaselineConfig:
    """Role baseline inputs for one TaskQ schema.

    ``owner_role`` is the NOLOGIN shared owner, ``migration_roles`` are the
    identities that run migrations (each receives shared-owner membership),
    and ``runtime_roles`` are the least-privilege consumer identities.
    """

    schema: str
    owner_role: str
    migration_roles: Iterable[str]
    runtime_roles: Iterable[str]
    exclude_workflows: bool = False
    exclude_leader: bool = False

    def __post_init__(self) -> None:
        _validate_schema(self.schema)
        owner = _validate_role_name(self.owner_role, "owner_role")
        migrations = _normalize_roles(self.migration_roles, "migration_roles")
        runtimes = _normalize_roles(self.runtime_roles, "runtime_roles")

        if owner in migrations:
            raise ValueError("owner_role must differ from every migration role")
        if owner in runtimes:
            raise ValueError("owner_role must not also be a runtime role")
        overlap = sorted(set(migrations) & set(runtimes))
        if overlap:
            raise ValueError(
                "runtime roles must not also be migration roles: " + ", ".join(overlap)
            )
        _validate_bool(self.exclude_workflows, "exclude_workflows")
        _validate_bool(self.exclude_leader, "exclude_leader")

        object.__setattr__(self, "migration_roles", migrations)
        object.__setattr__(self, "runtime_roles", runtimes)
