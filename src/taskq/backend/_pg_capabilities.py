"""PostgreSQL server version detection and minimum-version enforcement."""

from dataclasses import dataclass
from typing import Final, Protocol

import structlog

from taskq.exceptions import PgCapabilityProbeError, UnsupportedPostgresVersionError

__all__ = [
    "FLOOR_CAPABILITIES",
    "MIN_PG_VERSION_NUM",
    "PgCapabilities",
    "VersionSource",
    "conn_supports_on_conflict_do_select",
    "probe_pg_capabilities",
    "require_supported_pg",
]

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

MIN_PG_VERSION_NUM = 180006
_PG19_VERSION_NUM = 190000
_SERVER_VERSION_NUM_SQL = "SELECT current_setting('server_version_num')::int"


class VersionSource(Protocol):
    def get_server_version(self) -> object: ...
    async def fetchval(self, query: str) -> object: ...


@dataclass(frozen=True, slots=True, kw_only=True)
class PgCapabilities:
    """Server version and version-gated capability flags derived from ``server_version_num``."""

    server_version_num: int
    major: int
    minor: int
    supports_on_conflict_do_select: bool

    @classmethod
    def from_server_version_num(cls, server_version_num: int) -> "PgCapabilities":
        major, rest = divmod(server_version_num, 10000)
        minor = rest // 100 if major < 10 else rest
        return cls(
            server_version_num=server_version_num,
            major=major,
            minor=minor,
            supports_on_conflict_do_select=server_version_num >= _PG19_VERSION_NUM,
        )

    @property
    def version_text(self) -> str:
        major, rest = divmod(self.server_version_num, 10000)
        if major < 10:
            return f"{major}.{rest // 100}.{rest % 100}"
        return f"{major}.{rest}"


FLOOR_CAPABILITIES: Final[PgCapabilities] = PgCapabilities.from_server_version_num(
    MIN_PG_VERSION_NUM
)


def _version_num_from_metadata(conn: VersionSource) -> int | None:
    try:
        version = conn.get_server_version()
    except (AttributeError, TypeError):
        return None

    major = getattr(version, "major", None)
    minor = getattr(version, "minor", None)
    micro = getattr(version, "micro", None)
    if (
        not isinstance(major, int)
        or isinstance(major, bool)
        or major <= 0
        or not isinstance(minor, int)
        or isinstance(minor, bool)
        or minor < 0
        or not isinstance(micro, int)
        or isinstance(micro, bool)
        or micro < 0
    ):
        return None
    if major < 10:
        return None if minor > 99 or micro > 99 else major * 10000 + minor * 100 + micro
    # asyncpg maps PG 10+ major.minor onto ServerVersion(major=N, minor=0, micro=minor).
    if minor != 0 or micro > 99:
        return None
    return major * 10000 + micro


async def _version_num_from_sql(conn: VersionSource) -> int:
    value = await conn.fetchval(_SERVER_VERSION_NUM_SQL)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise PgCapabilityProbeError(query=_SERVER_VERSION_NUM_SQL, answer=value)


async def probe_pg_capabilities(
    conn: VersionSource,
    *,
    version_override: int | None = None,
    prefer_sql: bool = False,
) -> PgCapabilities:
    """Detect server capabilities from startup metadata or (when pooled/unusable) via SQL."""
    if version_override is not None:
        return PgCapabilities.from_server_version_num(version_override)

    source = "metadata"
    version_num = None if prefer_sql else _version_num_from_metadata(conn)
    if version_num is None:
        source = "sql"
        version_num = await _version_num_from_sql(conn)

    capabilities = PgCapabilities.from_server_version_num(version_num)
    logger.info(
        "pg-capabilities-detected",
        server_version_num=capabilities.server_version_num,
        version=capabilities.version_text,
        source=source,
    )
    return capabilities


def conn_supports_on_conflict_do_select(conn: VersionSource) -> bool:
    """Return True when *conn*'s startup metadata indicates PostgreSQL 19+."""
    version_num = _version_num_from_metadata(conn)
    return version_num is not None and version_num >= _PG19_VERSION_NUM


def require_supported_pg(capabilities: PgCapabilities) -> PgCapabilities:
    """Raise ``UnsupportedPostgresVersionError`` if below ``MIN_PG_VERSION_NUM``."""
    if capabilities.server_version_num < MIN_PG_VERSION_NUM:
        raise UnsupportedPostgresVersionError(
            detected_version=capabilities.server_version_num,
            minimum_version=MIN_PG_VERSION_NUM,
            detected_text=capabilities.version_text,
        )
    return capabilities
