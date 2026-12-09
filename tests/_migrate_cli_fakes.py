"""Typed asyncpg test doubles and hermetic subprocess env helpers for CLI logging tests."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Final

from asyncpg.serverversion import split_server_version_string

from tests._advisory_fake import AdvisoryLockState

_AMBIENT_LOG_ENV_VARS: Final[tuple[str, ...]] = (
    "TASKQ_LOG_LEVEL",
    "TASKQ_LOG_FORMAT",
    "TASKQ_LOG_EVENTS_LEVEL",
)


def clean_cli_subprocess_env(repo_root: Path) -> dict[str, str]:
    """Return a subprocess environment pinned to *repo_root*'s ``src`` with
    ambient ``TASKQ_LOG_*`` overrides scrubbed so clean-process CLI logging
    tests stay hermetic."""
    src_dir = str(repo_root / "src")
    root_dir = str(repo_root)
    env = dict(os.environ)
    for var in _AMBIENT_LOG_ENV_VARS:
        env.pop(var, None)
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (src_dir, root_dir, env.get("PYTHONPATH")) if part
    )
    return env


class NoopTx:
    """Minimal async context manager standing in for ``asyncpg.Connection.transaction()``."""

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_args: object) -> None:
        return None


class ConcurrentProgressConn:
    """Typed asyncpg connection double for ``migrate up`` clean-process CLI
    logging tests.

    Fails the first advisory-lock poll attempt so ``migration-advisory-lock-waiting``
    fires before acquiring and running a single concurrent-index migration.
    """

    def __init__(self) -> None:
        self._advisory = AdvisoryLockState(fail_first_attempts=1)
        self.closed = False

    def get_server_version(self) -> object:
        return split_server_version_string("18.6")

    def get_server_pid(self) -> int:
        return 4242

    def is_closed(self) -> bool:
        return self.closed

    def is_in_transaction(self) -> bool:
        return False

    def transaction(self) -> NoopTx:
        return NoopTx()

    async def execute(self, sql: str, *args: object) -> str:
        del sql, args
        return "OK"

    async def fetchval(self, sql: str, *args: object) -> object:
        del args
        verdict = self._advisory.handle_fetchval(sql)
        if verdict is not None:
            return verdict
        if "information_schema.tables" in sql:
            return True
        if "pg_catalog.pg_extension" in sql:
            return False
        if "pg_catalog.pg_class" in sql and "relkind" in sql:
            return "r"
        if "current_setting('lock_timeout')" in sql:
            return "0"
        raise AssertionError(f"unexpected SQL in fetchval: {sql!r}")

    async def fetchrow(self, sql: str, *args: object) -> dict[str, bool] | None:
        del args
        if "LEFT JOIN pg_catalog.pg_index" in sql:
            return None
        if "ix.indisvalid" in sql:
            return {"indisvalid": True, "indisready": True, "indislive": True}
        raise AssertionError(f"unexpected SQL in fetchrow: {sql!r}")

    async def fetch(self, sql: str, *args: object) -> list[dict[str, str]]:
        del sql, args
        return []

    async def close(self) -> None:
        self.closed = True


class ContendedDisableConn:
    """Typed asyncpg connection double for ``migrate disable-hypertables``
    clean-process CLI logging tests."""

    def __init__(self) -> None:
        self._advisory = AdvisoryLockState(fail_first_attempts=1)
        self.closed = False

    def get_server_version(self) -> object:
        return split_server_version_string("18.6")

    def get_server_pid(self) -> int:
        return 4242

    def is_closed(self) -> bool:
        return self.closed

    def is_in_transaction(self) -> bool:
        return False

    async def execute(self, sql: str, *args: object) -> str:
        del sql, args
        return "OK"

    async def fetchval(self, sql: str, *args: object) -> object:
        del args
        verdict = self._advisory.handle_fetchval(sql)
        if verdict is not None:
            return verdict
        raise AssertionError(f"unexpected SQL in fetchval: {sql!r}")

    async def close(self) -> None:
        self.closed = True


class StatusInvalidIndexFailConn:
    """Typed asyncpg connection double for ``migrate status`` clean-process
    CLI logging tests whose ``list_invalid_indexes`` catalog read fails."""

    def __init__(self) -> None:
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    async def fetchval(self, sql: str, *args: object) -> object:
        del args
        if "information_schema.tables" in sql:
            return False
        raise AssertionError(f"unexpected SQL in fetchval: {sql!r}")

    async def fetch(self, sql: str, *args: object) -> list[dict[str, str]]:
        del args
        if "pg_stat_progress_create_index" in sql:
            raise RuntimeError("permission denied on pg_stat_progress_create_index")
        return []

    async def close(self) -> None:
        self.closed = True
