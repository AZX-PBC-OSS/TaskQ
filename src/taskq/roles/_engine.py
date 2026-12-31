"""Execute the packaged TaskQ role baseline and verification queries."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from taskq.roles._config import RoleBaselineConfig
from taskq.roles._render import packaged_sql, settings_pairs

if TYPE_CHECKING:
    from collections.abc import Iterator

    import asyncpg

__all__ = [
    "RoleFinding",
    "RoleVerificationReport",
    "apply_role_baseline",
    "verify_role_baseline",
]


@dataclass(frozen=True, slots=True)
class RoleFinding:
    """One actionable verification finding."""

    code: str
    message: str
    role: str | None = None
    object_name: str | None = None
    privilege: str | None = None

    def __str__(self) -> str:
        return self.message


@dataclass(frozen=True, slots=True)
class RoleVerificationReport:
    """Result of a role baseline verification; empty findings means valid."""

    findings: tuple[RoleFinding, ...]

    @property
    def ok(self) -> bool:
        return not self.findings

    def __bool__(self) -> bool:
        return self.ok

    def __iter__(self) -> Iterator[RoleFinding]:
        return iter(self.findings)

    def __str__(self) -> str:
        if not self.findings:
            return "TaskQ role baseline verification passed"
        return "\n".join(finding.message for finding in self.findings)


async def _set_local_settings(conn: asyncpg.Connection, pairs: tuple[tuple[str, str], ...]) -> None:
    for name, value in pairs:
        await conn.fetchval(
            "SELECT pg_catalog.set_config($1, $2, true)",
            name,
            value,
        )


async def _read_local_settings(
    conn: asyncpg.Connection, pairs: tuple[tuple[str, str], ...]
) -> tuple[str | None, ...]:
    values: list[str | None] = []
    for name, _ in pairs:
        value = await conn.fetchval(
            "SELECT pg_catalog.current_setting($1, true)",
            name,
        )
        values.append(None if value is None else str(value))
    return tuple(values)


async def _restore_local_settings(
    conn: asyncpg.Connection,
    pairs: tuple[tuple[str, str], ...],
    values: tuple[str | None, ...],
) -> None:
    for (name, _), value in zip(pairs, values, strict=True):
        await conn.fetchval(
            "SELECT pg_catalog.set_config($1, $2, true)",
            name,
            value,
        )


async def apply_role_baseline(conn: asyncpg.Connection, config: RoleBaselineConfig) -> None:
    """Apply the packaged role baseline to *conn* atomically.

    The connection is caller-owned and stays open. Any pre-existing
    ``taskq_roles.*`` values are restored before return, including inside an
    enclosing transaction.
    """
    pairs = settings_pairs(config)
    sql = packaged_sql("apply_baseline.sql")
    async with conn.transaction():
        previous = await _read_local_settings(conn, pairs)
        await _set_local_settings(conn, pairs)
        await conn.execute(sql)
        await _restore_local_settings(conn, pairs, previous)


async def verify_role_baseline(
    conn: asyncpg.Connection, config: RoleBaselineConfig
) -> RoleVerificationReport:
    """Run the read-only packaged verification query against *conn*."""
    pairs = settings_pairs(config)
    query = packaged_sql("verify_baseline.sql").strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()
    async with conn.transaction():
        previous = await _read_local_settings(conn, pairs)
        await _set_local_settings(conn, pairs)
        rows = await conn.fetch(query)
        await _restore_local_settings(conn, pairs, previous)
        findings = tuple(
            sorted(
                (
                    RoleFinding(
                        code=str(row["code"]),
                        message=str(row["message"]),
                        role=None if row["role_name"] is None else str(row["role_name"]),
                        object_name=None if row["object_name"] is None else str(row["object_name"]),
                        privilege=None if row["privilege"] is None else str(row["privilege"]),
                    )
                    for row in rows
                ),
                key=lambda finding: (
                    finding.code,
                    finding.role or "",
                    finding.object_name or "",
                    finding.privilege or "",
                    finding.message,
                ),
            )
        )
    return RoleVerificationReport(findings=findings)
