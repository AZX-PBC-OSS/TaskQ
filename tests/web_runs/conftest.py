"""Shared fixtures and helpers for the ``taskq.web.runs`` test suite.

The autouse environment fixture mirrors the progress/admin suites so router
factory tests run in a dev environment unless they explicitly exercise the
production gate. The module-scoped PostgreSQL pool is opened once per test
module against ``module_pg_schema``; per-test isolation comes from the root
conftest's ``clean_pg_conn`` fixture.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import TYPE_CHECKING

import asyncpg
import pytest
import pytest_asyncio

from taskq.connections import (
    DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_STATEMENT_CACHE_SIZE,
    pool_size_kwargs,
)

if TYPE_CHECKING:
    from taskq.testing.fixtures import ModulePgSchema

_WEB_RUNS_DIR = Path(__file__).resolve().parent


@pytest.fixture(autouse=True)
def _runs_dev_env(  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed by pytest via parameter injection.
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Set ``TASKQ_ENVIRONMENT=dev`` for router tests in this directory."""
    path = getattr(request, "path", None)
    if path is None or not Path(path).is_relative_to(_WEB_RUNS_DIR):
        return
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")


@pytest_asyncio.fixture(scope="module")
async def runs_pool(module_pg_schema: ModulePgSchema) -> AsyncIterator[asyncpg.Pool]:
    """Module-scoped asyncpg pool for real-PostgreSQL router tests."""
    pool = await asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        statement_cache_size=DEFAULT_STATEMENT_CACHE_SIZE,
        max_cached_statement_lifetime=DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        max_cacheable_statement_size=DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
        **pool_size_kwargs(1, 10),
    )
    try:
        yield pool
    finally:
        try:
            await asyncio.wait_for(pool.close(), timeout=5.0)
        except TimeoutError:
            pool.terminate()
