"""Behavioral tests for PostgreSQL version detection, floor enforcement, and startup capability checks."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest

from taskq.backend._pg_capabilities import (
    FLOOR_CAPABILITIES,
    MIN_PG_VERSION_NUM,
    PgCapabilities,
    conn_supports_on_conflict_do_select,
    probe_pg_capabilities,
    require_supported_pg,
)
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.client import TaskQ
from taskq.exceptions import PgCapabilityProbeError, UnsupportedPostgresVersionError
from tests._pg_capability_stub import server_version_metadata


class _FakeConn:
    def __init__(self, version_num: int | None, *, sql_answer: object = None) -> None:
        self._version_num = version_num
        self._sql_answer = sql_answer
        self.sql_calls = 0

    def get_server_version(self) -> object:
        if self._version_num is None:
            raise AttributeError("no startup metadata")
        return server_version_metadata(self._version_num)

    async def fetchval(self, query: str) -> object:
        assert "server_version_num" in query
        self.sql_calls += 1
        return self._sql_answer


class _FakePool:
    def __init__(self, version_num: int) -> None:
        self._version_num = version_num
        self.close_calls = 0

    @asynccontextmanager
    async def acquire(
        self,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
    ) -> AsyncGenerator[_FakeConn, None]:
        yield _FakeConn(self._version_num, sql_answer=self._version_num)

    async def close(self) -> None:
        self.close_calls += 1


@pytest.mark.parametrize(
    ("version_num", "expected_text", "expected_do_select"),
    [
        (180006, "18.6", False),
        (180007, "18.7", False),
        (190000, "19.0", True),
        (190002, "19.2", True),
    ],
)
def test_capabilities_from_server_version_num(
    version_num: int, expected_text: str, expected_do_select: bool
) -> None:
    caps = PgCapabilities.from_server_version_num(version_num)
    assert caps.version_text == expected_text
    assert caps.supports_on_conflict_do_select is expected_do_select
    assert require_supported_pg(caps) is caps


@pytest.mark.parametrize("unsupported", [170005, 180000, 180005])
def test_require_supported_pg_refuses_below_floor(unsupported: int) -> None:
    caps = PgCapabilities.from_server_version_num(unsupported)
    with pytest.raises(UnsupportedPostgresVersionError):
        require_supported_pg(caps)


async def test_probe_uses_metadata_for_direct_and_sql_for_pooled() -> None:
    direct = _FakeConn(180007, sql_answer=190000)
    caps = await probe_pg_capabilities(direct, prefer_sql=False)
    assert caps.server_version_num == 180007
    assert direct.sql_calls == 0

    pooled = _FakeConn(180007, sql_answer=190000)
    caps_pooled = await probe_pg_capabilities(pooled, prefer_sql=True)
    assert caps_pooled.server_version_num == 190000
    assert pooled.sql_calls == 1


async def test_probe_falls_back_to_sql_when_metadata_is_missing_or_malformed() -> None:
    missing = _FakeConn(None, sql_answer=180006)
    caps = await probe_pg_capabilities(missing)
    assert caps.server_version_num == 180006
    assert missing.sql_calls == 1

    bad_sql = _FakeConn(None, sql_answer="not-an-int")
    with pytest.raises(PgCapabilityProbeError) as exc_info:
        await probe_pg_capabilities(bad_sql)
    message = str(exc_info.value)
    assert "TASKQ_PG_DSN" in message
    assert "TASKQ_PG_DSN_DIRECT" in message
    assert "TASKQ_PG_DSN_POOLED" in message


def test_conn_supports_on_conflict_do_select_reads_metadata_safely() -> None:
    assert conn_supports_on_conflict_do_select(_FakeConn(180007)) is False
    assert conn_supports_on_conflict_do_select(_FakeConn(190000)) is True
    assert conn_supports_on_conflict_do_select(_FakeConn(None)) is False
    assert FLOOR_CAPABILITIES.server_version_num == MIN_PG_VERSION_NUM


async def test_taskq_open_enforces_floor_and_closes_owned_pool_on_refusal() -> None:
    pool = _FakePool(170005)

    async def pool_factory() -> Any:
        return pool

    tq = TaskQ(pool_factory=pool_factory)
    with pytest.raises(UnsupportedPostgresVersionError):
        await tq.open()
    assert pool.close_calls == 1


async def test_taskq_with_a_caller_owned_pool_opens_under_global_direct_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")

    direct_pool = _FakePool(180007)
    tq = TaskQ(pool=cast("Any", direct_pool))
    try:
        await tq.open()
    finally:
        await tq.close()

    factory_pool = _FakePool(180007)

    async def _factory() -> Any:
        return factory_pool

    tq2 = TaskQ(pool_factory=_factory)
    try:
        await tq2.open()
    finally:
        await tq2.close()


def _backend_for_version(version_num: int, *, pg_is_pooled: bool) -> PostgresBackend:
    deps = SimpleNamespace(
        settings=SimpleNamespace(schema_name="taskq", pg_is_pooled=pg_is_pooled),
        pg_capabilities=PgCapabilities.from_server_version_num(version_num),
    )
    return PostgresBackend(
        cast("Any", deps),
        SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=10),
    )


def test_backend_pooler_never_uses_pg19_render_from_startup_metadata() -> None:
    backend = _backend_for_version(190000, pg_is_pooled=True)
    pooler_conn = _FakeConn(190000, sql_answer=180006)

    assert backend._sql.uses_on_conflict_do_select(pooler_conn) is False


def test_backend_pg19_pool_does_not_send_pg19_render_to_pg18_caller_conn() -> None:
    backend = _backend_for_version(190000, pg_is_pooled=False)
    caller_conn = _FakeConn(180006, sql_answer=180006)

    assert backend._sql.uses_on_conflict_do_select(caller_conn) is False


def test_backend_direct_pg19_pool_uses_pg19_render_on_pg19_conn() -> None:
    backend = _backend_for_version(190000, pg_is_pooled=False)
    direct_conn = _FakeConn(190000, sql_answer=190000)

    assert backend._sql.uses_on_conflict_do_select(direct_conn) is True


async def test_workflows_run_defaults_prefer_sql_true_and_honors_explicit_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.workflows.api import _run as run_mod

    seen: list[bool] = []

    class _FakeRunner:
        def __init__(self, flow: object, _pool: object, _schema: str, **kwargs: Any) -> None:
            self.compiled = flow
            seen.append(bool(kwargs["prefer_sql"]))

        async def __aenter__(self) -> _FakeRunner:
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

        async def create_flow(self, **_kwargs: Any) -> Any:
            return SimpleNamespace(flow_id="f1", kind="created")

        async def drive(self, *_args: Any, **_kwargs: Any) -> str:
            return "terminal"

    monkeypatch.setattr(run_mod, "FlowRunner", _FakeRunner)
    flow = SimpleNamespace(name="demo", terminal=None, deps=None, result_type=None)

    await run_mod.run(cast("Any", flow), cast("Any", object()), "taskq")
    await run_mod.run(cast("Any", flow), cast("Any", object()), "taskq", prefer_sql=False)
    assert seen == [True, False]
