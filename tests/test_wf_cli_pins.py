"""The CLI pins: ``taskq flows`` — one question, one surface.

The evidence: the taxonomy-drift pin is collected with its REJECTED VARIANT —
it scenarios the mutated vocabulary and captures the observed red to
``.measurements/t12-pin-reds.json``. The surface-walk + output-contract
pins ride the REAL engine (a live run on the migrated schema): every
command's exit code + output shape is pinned against a run the FlowRunner
drove, not a canned fixture. The read verbs' read-only contract is proven
against a PostgreSQL session that refuses every write.
"""
# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier, not user input; every value is $-bound.

from __future__ import annotations

import enum
import json
import shlex
import sys
import types
from asyncio import to_thread
from collections.abc import Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq._ids import new_uuid
from taskq.auth import PgCredential
from taskq.backend._protocol import JobId
from taskq.cli import app
from taskq.retry import RetryPolicy
from taskq.testing.assertions import plain_cli_output
from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    ExecutionPolicy,
    FlowRunner,
    Promise,
    RetrySpec,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    retry_workflow_node,
    step,
)
from taskq.workflows._cli import (
    FlowNodeRow,
    FlowRunHoldRow,
    barrier_recovery_steps,
    derive_flow_status,
    format_flow_list,
    format_flow_status,
    format_holds,
    parse_decision,
    run_reservation_lines,
    stuck_lines,
)
from taskq.workflows.api import GateDecl
from taskq.workflows.api._hitl import HoldContext
from tests._wf_fixtures import RedLog

runner = CliRunner()

MODULE_NAME = "p4_cli_demo_flows"


class Approval(BaseModel):
    verdict: str
    note: str = ""


class Ingest(BaseModel):
    doc_id: str


@pytest.fixture
def cli_settings(module_pg_schema: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    """The CLI's settings read THIS module's migrated schema (the tests'
    own env — never a hardcoded DSN; the #668 smoke law): the env is the
    settings model's own front door."""
    monkeypatch.setenv("TASKQ_PG_DSN", module_pg_schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", module_pg_schema.schema_name)
    return module_pg_schema


@pytest.fixture
def demo_app_module() -> Iterator[types.ModuleType]:
    """The typed door's source module (``--app``'s target): a real
    WorkflowApp with the demo workflows registered, importable under the
    ``module:attr`` form."""
    module = types.ModuleType(MODULE_NAME)
    app_obj = WorkflowApp()

    @app_obj.workflow("cli_hold_flow")
    def hold_flow() -> Promise[object]:
        gate = GateDecl(name="Approval", payload_models=(Approval,), timeout_s=120.0)
        return build(step(_wait, Ingest(doc_id="d1"), key="review", gates=(gate,)))

    @app_obj.workflow("cli_fail_flow")
    def fail_flow() -> Promise[object]:
        return build(step(_explode_once, Ingest(doc_id="d1"), key="doomed", max_attempts=1))

    module.app = app_obj  # type: ignore[attr-defined]  # Why: the module:attr contract's dynamic half.
    sys.modules[MODULE_NAME] = module
    yield module
    del sys.modules[MODULE_NAME]


async def _wait(ctx: Any, params: Ingest) -> str:
    await ctx.wait_signal((Approval,), reason="editorial approval", timeout_s=120.0)
    return "published"


async def _explode_once(ctx: Any, params: Ingest) -> str:
    # the first attempt fails, the retry (the manual resume) succeeds — the
    # world changed between them.
    if ctx.attempt < 2:
        raise RuntimeError("the enricher is down")
    return "ok"


async def _held_run(wf_pool: Any, wf_schema: str, *, name: str = "cli_hold_flow") -> str:
    """A real run driven to its hold; the run id (str) is the CLI's address."""
    compiled = sys.modules[MODULE_NAME].app.get(name)  # type: ignore[attr-defined]
    flow_runner = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await flow_runner.create_flow()).flow_id
    await flow_runner.drive(flow_id, until="held")
    return str(flow_id)


def _hold_id_of(holds_output: str) -> str:
    """The reply handle from the holds listing (the id IS the handle —
    the parse mirrors the operator's copy-paste)."""
    assert holds_output, f"the holds listing rendered nothing: {holds_output!r}"
    return holds_output.split("hold ")[1].split(" ")[0]


# ── the surface walk (one question, one command) ────────────────────────


def test_surface_walk_one_question_one_command() -> None:
    """Every contract question has EXACTLY one command: the walk asserts
    the verb inventory (a second command answering the same question — or
    a missing one — reds)."""
    from taskq.cli import flows_app

    verbs = {cmd.name for cmd in flows_app.registered_commands}
    assert verbs == {
        "list",
        "status",
        "holds",
        "signal",
        "resolve",
        "abandon",
        "cancel",
        "retry",
    }, verbs


async def test_flows_pool_is_a_taskq_pool_without_a_maintained_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flows commands' pool carries the fork guard and no maintained floor.

    A flows command is short-lived and often the first thing run against a
    freshly cloned database, so it carries the same ``connection_class`` every
    other TaskQ pool installs (the guard that turns a forked child's use of an
    inherited pool socket into a typed refusal) and no maintained floor -
    ``TASKQ_POOL_MIN_SIZE`` exists to keep a long-lived fleet warm, and a
    floor here would only delay the close.
    """
    import asyncpg

    import taskq.cli as cli_mod
    from taskq._forkguard import guarded_connection_class
    from taskq.settings import TaskQSettings
    from tests._pg_capability_stub import pg_capability_checkout

    captured: dict[str, Any] = {}

    class _FakePool:
        closed = False

        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout()

        async def close(self) -> None:
            self.closed = True

        def terminate(self) -> None:
            self.closed = True

    pool = _FakePool()

    async def _fake_create_pool(dsn: str, **kwargs: Any) -> _FakePool:
        captured.update(kwargs)
        return pool

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq"})

    async with cli_mod._flows_pool(settings):  # pyright: ignore[reportPrivateUsage]  # Why: the pool's own kwargs are the unit under test; every flows command goes through this one construction site.
        pass

    connection_class = captured["connection_class"]
    assert isinstance(connection_class, type) and issubclass(connection_class, asyncpg.Connection)
    assert connection_class is guarded_connection_class()
    assert captured["min_size"] == 0, "a one-shot CLI pool must not maintain a floor"
    assert pool.closed, "the pool is closed on the way out"


async def test_flows_pool_floor_probe_respects_a_split_direct_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pooled declaration must not force SQL probing on a direct role.

    ``WorkerSettings`` is a valid settings subtype for this pool helper. In
    a split topology the direct role bypasses the pooler, so its capability
    answer can come from connection metadata; using the raw deployment flag
    would needlessly put a statement on the direct connection instead.
    """
    import taskq.cli as cli_mod
    from taskq.backend._pg_capabilities import PgCapabilities
    from taskq.settings import WorkerSettings
    from tests._pg_capability_stub import pg_capability_checkout

    seen: dict[str, object] = {}

    class _FakePool:
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout()

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_create_pool(dsn: str, **kwargs: Any) -> _FakePool:
        seen["dsn"] = dsn
        return _FakePool()

    async def _fake_probe(
        conn: object,
        *,
        version_override: int | None = None,
        prefer_sql: bool = False,
    ) -> PgCapabilities:
        seen["prefer_sql"] = prefer_sql
        return PgCapabilities.from_server_version_num(180006)

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    monkeypatch.setattr(cli_mod, "probe_pg_capabilities", _fake_probe)
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN": "postgresql://u:p@pooler/taskq",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler/taskq",
        }
    )

    async with cli_mod._flows_pool(settings):  # pyright: ignore[reportPrivateUsage]  # Why: the pool's real construction/probe path is under test.
        pass

    assert seen["dsn"] == "postgresql://u:p@direct/taskq"
    assert seen["prefer_sql"] is False


class _TokenProvider:
    """A credential provider issuing a static token (the ``module:attr`` target)."""

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="pg-token")


TOKEN_PROVIDER = _TokenProvider()
TOKEN_PROVIDER_REF = f"{__name__}:TOKEN_PROVIDER"


async def test_flows_pool_provider_backed_pool_dials_the_split_direct_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Switching to a credential provider must not move a flows command onto
    the pooler: the provider-backed pool dials the same split direct DSN the
    static pool does, requires TLS, and carries the provider's token as the
    password callable rather than in the DSN string."""
    import taskq.cli as cli_mod
    from taskq.settings import WorkerSettings
    from tests._pg_capability_stub import pg_capability_checkout

    seen: dict[str, Any] = {}

    class _FakePool:
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout()

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_create_pool(**kwargs: Any) -> _FakePool:
        seen.update(kwargs)
        return _FakePool()

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN": "postgresql://u:p@pooler/taskq",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler/taskq",
        }
    )

    async with cli_mod._flows_pool(  # pyright: ignore[reportPrivateUsage]  # Why: the provider-backed arm of the pool's one construction site is under test.
        settings, pg_provider_ref=TOKEN_PROVIDER_REF
    ):
        pass

    dsn = str(seen["dsn"])
    assert dsn.startswith("postgresql://u:p@direct/taskq"), dsn
    assert dsn != "postgresql://u:p@pooler/taskq", "the provider path left the direct role"
    assert "sslmode=require" in dsn, "a token-bearing connection left TLS optional"
    password = cast("Callable[[], Awaitable[str]]", seen["password"])
    assert await password() == "pg-token", "the provider's credential never reached asyncpg"


async def test_flows_list_provider_connection_prefers_direct_dsn_over_base(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The read verbs follow unified direct-over-base DSN precedence on the provider path.

    When both ``TASKQ_PG_DSN`` and ``TASKQ_PG_DSN_DIRECT`` are set, the direct
    role wins over the base DSN (and never routes through the pooled endpoint).
    """
    import taskq.cli as cli_mod

    seen: dict[str, Any] = {}

    class _FakeConn:
        async def fetch(self, _sql: str, *_args: object) -> list[object]:
            return []

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_connect(**kwargs: Any) -> _FakeConn:
        seen.update(kwargs)
        return _FakeConn()

    monkeypatch.setattr(cli_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://u:p@read-role/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://u:p@direct/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@pooler/taskq")

    result = await to_thread(
        runner.invoke,
        app,
        ["flows", "list", "--pg-credential-provider", TOKEN_PROVIDER_REF],
    )

    assert result.exit_code == 0, result.stderr
    dsn = str(seen["dsn"])
    assert dsn.startswith("postgresql://u:p@direct/taskq"), dsn
    assert "read-role" not in dsn and "pooler" not in dsn
    assert "sslmode=require" in dsn
    password = cast("Callable[[], Awaitable[str]]", seen["password"])
    assert await password() == "pg-token"


async def test_flows_list_uses_split_direct_dsn_without_base_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With only split DSNs set (no TASKQ_PG_DSN), flows list dials the direct endpoint."""
    import taskq.cli as cli_mod

    seen: list[str] = []

    class _FakeConn:
        async def fetch(self, _sql: str, *_args: object) -> list[object]:
            return []

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_connect(dsn: str, **_kwargs: Any) -> _FakeConn:
        seen.append(dsn)
        return _FakeConn()

    monkeypatch.setattr(cli_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://u:p@direct/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@pooler/taskq")

    result = await to_thread(runner.invoke, app, ["flows", "list"])

    assert result.exit_code == 0, result.stderr
    assert seen == ["postgresql://u:p@direct/taskq"]


async def test_flows_list_falls_back_to_pooled_dsn_when_only_pooled_is_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In a pooled-only pod, read-only flows list falls back to TASKQ_PG_DSN_POOLED."""
    import taskq.cli as cli_mod

    seen: list[str] = []

    class _FakeConn:
        async def fetch(self, _sql: str, *_args: object) -> list[object]:
            return []

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_connect(dsn: str, **_kwargs: Any) -> _FakeConn:
        seen.append(dsn)
        return _FakeConn()

    monkeypatch.setattr(cli_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@pooler/taskq")

    result = await to_thread(runner.invoke, app, ["flows", "list"])

    assert result.exit_code == 0, result.stderr
    assert seen == ["postgresql://u:p@pooler/taskq"]


async def test_flows_holds_falls_back_to_pooled_dsn_with_pooler_safe_statement_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In a pooled-only pod, ``flows holds`` dials TASKQ_PG_DSN_POOLED with
    pooler-safe statement cache kwargs."""
    import contextlib
    from collections.abc import AsyncGenerator
    from unittest.mock import AsyncMock

    import taskq.cli as cli_mod

    calls: list[dict[str, Any]] = []
    probe_queries: list[str] = []

    class _PooledProbeConn:
        async def fetchval(self, sql: str, *_args: object) -> int:
            probe_queries.append(sql)
            return 180006

    class _FakePool:
        def acquire(self, timeout: float | None = None) -> Any:
            @contextlib.asynccontextmanager
            async def _checkout() -> AsyncGenerator[_PooledProbeConn]:
                yield _PooledProbeConn()

            return _checkout()

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_create_pool(dsn: str, **kwargs: Any) -> _FakePool:
        calls.append({"dsn": dsn, **kwargs})
        return _FakePool()

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    monkeypatch.setattr(
        "taskq.workflows.api._hitl.HitlClient.list",
        AsyncMock(return_value=[]),
    )
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@pooler:6432/taskq")
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_PG_POOLER_PREPARED_STATEMENTS", "false")

    run_id = str(new_uuid())
    result = await to_thread(runner.invoke, app, ["flows", "holds", run_id])

    assert result.exit_code == 0, result.stderr
    assert len(calls) == 1
    assert calls[0]["dsn"] == "postgresql://u:p@pooler:6432/taskq"
    assert calls[0]["statement_cache_size"] == 0
    assert calls[0]["max_cached_statement_lifetime"] == 0
    assert any("server_version_num" in sql for sql in probe_queries)


@pytest.mark.parametrize(
    "argv",
    [
        ["wf", "cache", "list"],
        ["wf", "cache", "evict", "--all"],
    ],
    ids=["wf_cache_list", "wf_cache_evict"],
)
async def test_wf_cache_verbs_dial_pooled_dsn_in_pooled_only_pod(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
) -> None:
    """Both ``wf cache`` commands dial TASKQ_PG_DSN_POOLED with pooler-safe
    statement cache kwargs when only the pooled DSN is configured."""
    import taskq.cli as cli_mod

    calls: list[dict[str, Any]] = []

    class _FakeConn:
        async def fetch(self, _sql: str, *_args: object) -> list[object]:
            return []

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_connect(dsn: str, **kwargs: Any) -> _FakeConn:
        calls.append({"dsn": dsn, **kwargs})
        return _FakeConn()

    monkeypatch.setattr(cli_mod.asyncpg, "connect", _fake_connect)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@pooler:6432/taskq")
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_PG_POOLER_PREPARED_STATEMENTS", "false")

    result = await to_thread(runner.invoke, app, argv)

    assert result.exit_code == 0, f"{argv}: stderr={result.stderr!r}"
    assert len(calls) == 1
    assert calls[0]["dsn"] == "postgresql://u:p@pooler:6432/taskq"
    assert calls[0]["statement_cache_size"] == 0
    assert calls[0]["max_cached_statement_lifetime"] == 0


async def test_flows_pool_dials_split_direct_dsn_on_taskq_settings_and_refuses_pooled_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_flows_pool`` dials direct on TaskQSettings and fails closed on pooled-only."""
    import typer

    import taskq.cli as cli_mod
    from taskq.settings import TaskQSettings
    from tests._pg_capability_stub import pg_capability_checkout

    seen: list[str] = []

    class _FakePool:
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout()

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_create_pool(dsn: str, **_kwargs: Any) -> _FakePool:
        seen.append(dsn)
        return _FakePool()

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    split = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler/taskq",
        }
    )
    async with cli_mod._flows_pool(split):  # pyright: ignore[reportPrivateUsage]  # Why: exercises the real flows pool helper directly with TaskQSettings.
        pass
    assert seen == ["postgresql://u:p@direct/taskq"]

    pooled_only = TaskQSettings.load_from_dict(
        {"TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler/taskq"}
    )
    with pytest.raises(typer.Exit) as exc_info:
        async with cli_mod._flows_pool(pooled_only):  # pyright: ignore[reportPrivateUsage]  # Why: verifies fail-closed refusal before pool creation.
            pass
    assert exc_info.value.exit_code == 1
    assert len(seen) == 1


@pytest.mark.parametrize(
    "pg_provider_ref",
    [None, TOKEN_PROVIDER_REF],
    ids=["static_dsn", "provider_backed"],
)
async def test_flows_pool_split_direct_preserves_statement_cache_and_metadata_init_probe(
    monkeypatch: pytest.MonkeyPatch,
    pg_provider_ref: str | None,
) -> None:
    """On a split deployment under ``TASKQ_PG_IS_POOLED=true``, ``_flows_pool``
    preserves the tuned statement cache on the direct leg and configures its
    per-connection ``init`` hook with ``pooler=False`` so physical connections
    use zero-RTT metadata instead of a ``server_version_num`` SQL probe."""
    import taskq.cli as cli_mod
    from taskq.connections import (
        DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
        DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        DEFAULT_STATEMENT_CACHE_SIZE,
    )
    from taskq.settings import TaskQSettings
    from tests._pg_capability_stub import (
        PgCapabilityConnStub,
        StubServerVersion,
        pg_capability_checkout,
    )

    captured: list[dict[str, Any]] = []

    class _FakePool:
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout()

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_create_pool(*args: Any, **kwargs: Any) -> _FakePool:
        dsn = str(args[0] if args else kwargs["dsn"])
        captured.append({"dsn": dsn, **kwargs})
        return _FakePool()

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    split = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct:5432/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@pooler:6432/taskq",
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_POOLER_PREPARED_STATEMENTS": "false",
        }
    )

    async with cli_mod._flows_pool(split, pg_provider_ref=pg_provider_ref):  # pyright: ignore[reportPrivateUsage]  # Why: exercises both static and provider arms of the real flows pool helper.
        pass

    assert len(captured) == 1
    pool_call = captured[0]
    assert pool_call["dsn"].startswith("postgresql://u:p@direct:5432/taskq")
    assert pool_call["statement_cache_size"] == DEFAULT_STATEMENT_CACHE_SIZE
    assert pool_call["max_cached_statement_lifetime"] == DEFAULT_MAX_CACHED_STATEMENT_LIFETIME
    assert pool_call["max_cacheable_statement_size"] == DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE

    init_hook = cast("Callable[[Any], Awaitable[None]]", pool_call["init"])
    assert callable(init_hook)

    class _MetadataProbeConn(PgCapabilityConnStub):
        def __init__(self) -> None:
            super().__init__()
            self.metadata_reads = 0

        def get_server_version(self) -> StubServerVersion:
            self.metadata_reads += 1
            return super().get_server_version()

    conn = _MetadataProbeConn()
    await init_hook(conn)
    assert conn.metadata_reads == 1


async def test_flows_pool_refuses_a_below_floor_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A PG 17 server is refused with the named error, not the first syntax
    error from an engine statement."""
    import taskq.cli as cli_mod
    from taskq.exceptions import UnsupportedPostgresVersionError
    from taskq.settings import TaskQSettings
    from tests._pg_capability_stub import pg_capability_checkout

    class _FakePool:
        closed = False

        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout(170004)

        async def close(self) -> None:
            self.closed = True

        def terminate(self) -> None:
            self.closed = True

    pool = _FakePool()

    async def _fake_create_pool(dsn: str, **kwargs: Any) -> _FakePool:
        return pool

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq"})

    with pytest.raises(UnsupportedPostgresVersionError, match="17"):
        async with cli_mod._flows_pool(settings):  # pyright: ignore[reportPrivateUsage]  # Why: the refusal happens inside the pool's own context manager, before a command body can run.
            pytest.fail("a below-floor server must not yield a usable pool")
    assert pool.closed, "the refused pool is closed rather than leaked"


async def test_status_of_an_unknown_run_is_the_honest_error(cli_settings: Any) -> None:
    """An unknown run id is 'no run', named + remedied — exit 1, never a
    blank report that reads as a healthy zero."""
    result = await to_thread(
        runner.invoke, app, ["flows", "status", "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f"]
    )
    assert result.exit_code == 1
    out = plain_cli_output(result.output)
    assert "no run" in out
    assert "taskq flows list" in out


async def test_list_renders_with_a_vanilla_root_row_in_the_listing(
    cli_settings: Any, wf_schema: str, wf_conn: Any
) -> None:
    """A vanilla root row (a job whose step_key is the flow root key and
    whose metadata carries no workflow stamp) renders like any other
    run: the listing names it by its actor instead of crashing."""
    await wf_conn.execute(
        f"""INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, step_key, max_attempts, attempt, retry_kind)
        VALUES (gen_random_uuid(), 'plain_actor', 'default', '{{}}'::jsonb, 'pending', '__flow__', 1, 0, 'transient')"""
    )
    result = await to_thread(runner.invoke, app, ["flows", "list"])
    assert result.exit_code == 0, result.output
    out = plain_cli_output(result.output)
    assert "plain_actor" in out


async def test_list_on_an_empty_schema_is_the_honest_zero(cli_settings: Any) -> None:
    result = await to_thread(runner.invoke, app, ["flows", "list"])
    assert result.exit_code == 0
    out = plain_cli_output(result.output)
    assert "runs: none yet" in out
    assert "not an error" in out


async def test_holds_on_a_terminal_run_is_the_healthy_zero(
    cli_settings: Any, wf_pool: Any, wf_schema: str, demo_app_module: Any
) -> None:
    """The empty-snapshot pin: a run with no pending holds renders the
    defined healthy-zero state — the line SAYS the zero is state (a blank
    section that reads as zero-holds reds)."""
    compiled = sys.modules[MODULE_NAME].app.get("cli_fail_flow")  # type: ignore[attr-defined]
    flow_runner = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await flow_runner.create_flow()).flow_id
    await flow_runner.drive(flow_id)
    result = await to_thread(runner.invoke, app, ["flows", "holds", str(flow_id)])
    assert result.exit_code == 0, result.output
    out = plain_cli_output(result.output)
    assert "holds: none pending" in out
    assert "healthy zero" in out


# ── the live-run integration: status / holds / resolve / retry ──────────


async def test_status_reports_the_blocked_run_and_the_remedy(
    cli_settings: Any, wf_pool: Any, wf_schema: str, demo_app_module: Any
) -> None:
    run_id = await _held_run(wf_pool, wf_schema)
    result = await to_thread(runner.invoke, app, ["flows", "status", run_id])
    assert result.exit_code == 0, result.output
    out = plain_cli_output(result.output)
    assert "status: blocked" in out
    assert "HELD" in out
    assert "signal 'Approval'" in out
    assert "remedy: taskq flows resolve" in out
    # every number names its source.
    assert "(source:" in out


async def test_resolve_replies_by_id_and_the_flow_completes(
    cli_settings: Any, wf_pool: Any, wf_schema: str, wf_conn: Any, demo_app_module: Any
) -> None:
    run_id = await _held_run(wf_pool, wf_schema)
    holds = await to_thread(runner.invoke, app, ["flows", "holds", run_id])
    hold_id = _hold_id_of(holds.output)
    result = await to_thread(
        runner.invoke,
        app,
        [
            "flows",
            "resolve",
            hold_id,
            '{"verdict":"approve","note":"ship it"}',
            "--app",
            f"{MODULE_NAME}:app",
            "--reason",
            "editor approved",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "delivered" in result.output

    # "who approved this" is a row — principal + reason.
    audit = await wf_conn.fetchrow(
        f'SELECT principal_subject, action, reason FROM "{wf_schema}".admin_audit '
        "WHERE action = 'hitl.resolve'",
    )
    assert audit is not None, "a resolve without an audit row reds"
    assert audit["principal_subject"].startswith("cli:")
    assert audit["reason"] == "editor approved"

    # The flow resumes and completes (the rows are the verdict).
    compiled = sys.modules[MODULE_NAME].app.get("cli_hold_flow")  # type: ignore[attr-defined]
    flow_runner = FlowRunner(compiled, wf_pool, wf_schema)
    outcome = await flow_runner.drive(JobId(run_id))
    assert outcome == "terminal"


async def test_resolve_refuses_a_wrong_payload_with_the_named_error(
    cli_settings: Any, wf_pool: Any, wf_schema: str, demo_app_module: Any
) -> None:
    """The typed door: a wrong payload answers the named pydantic error,
    exit 1, and the hold SURVIVES (nothing delivered)."""
    run_id = await _held_run(wf_pool, wf_schema)
    holds = await to_thread(runner.invoke, app, ["flows", "holds", run_id])
    hold_id = _hold_id_of(holds.output)
    result = await to_thread(
        runner.invoke,
        app,
        ["flows", "resolve", hold_id, '{"verdict": 42}', "--app", f"{MODULE_NAME}:app"],
    )
    assert result.exit_code == 1
    assert "pydantic refused the payload" in plain_cli_output(result.output)
    # the refused delivery moved nothing.
    after = await to_thread(runner.invoke, app, ["flows", "holds", run_id])
    assert "holds: 1 pending" in plain_cli_output(after.output)


async def test_abandon_the_operator_door_exit_codes_and_rendering(
    cli_settings: Any, wf_pool: Any, wf_schema: str, wf_conn: Any, demo_app_module: Any
) -> None:
    """The abandon verb's contract (the operator door's shell face): a
    held hold's abandon → exit 0 with the fail-close rendering; the
    second abandon → exit 0 no-op; a DELIVERED hold's abandon → exit 1
    refused. The delivered abandon is audited (the same row the resolve
    verb writes — action ``hitl.abandon``)."""
    run_id = await _held_run(wf_pool, wf_schema)
    holds = await to_thread(runner.invoke, app, ["flows", "holds", run_id])
    hold_id = _hold_id_of(holds.output)
    first = await to_thread(
        runner.invoke,
        app,
        ["flows", "abandon", hold_id, "--reason", "the operator's stop"],
    )
    assert first.exit_code == 0, first.output
    assert f"abandoned: hold {hold_id}" in plain_cli_output(first.output), first.output
    assert "the wait fails closed on its next drive" in plain_cli_output(first.output)
    assert "the body sees Expired" in plain_cli_output(first.output)
    # the audit row (the CLI's own principal — the same-tx row).
    audit = await wf_conn.fetchrow(
        f'SELECT principal_subject, action, reason FROM "{wf_schema}".admin_audit '
        "WHERE action = 'hitl.abandon'",
    )
    assert audit is not None, "an abandon without an audit row reds"
    assert audit["principal_subject"].startswith("cli:")
    assert audit["reason"] == "the operator's stop"
    # the second abandon: the DEFINED no-op (exit 0).
    second = await to_thread(runner.invoke, app, ["flows", "abandon", hold_id])
    assert second.exit_code == 0, second.output
    assert "no-op" in plain_cli_output(second.output), second.output
    # a DELIVERED hold refuses the abandon (exit 1, the typed reason).
    run2 = await _held_run(wf_pool, wf_schema)
    holds2 = await to_thread(runner.invoke, app, ["flows", "holds", run2])
    hold2 = _hold_id_of(holds2.output)
    resolved = await to_thread(
        runner.invoke,
        app,
        ["flows", "resolve", hold2, '{"verdict":"approve"}', "--app", f"{MODULE_NAME}:app"],
    )
    assert resolved.exit_code == 0, resolved.output
    refused = await to_thread(runner.invoke, app, ["flows", "abandon", hold2])
    assert refused.exit_code == 1, refused.output
    assert "refused" in plain_cli_output(refused.output), refused.output


async def test_retry_reopens_the_failed_closure_and_the_run_completes(
    cli_settings: Any, wf_pool: Any, wf_schema: str, wf_conn: Any, demo_app_module: Any
) -> None:
    """The manual resume: the ladder-exhausted node re-pends, the run
    completes after the operator's retry (§22.6's manual leg)."""
    compiled = sys.modules[MODULE_NAME].app.get("cli_fail_flow")  # type: ignore[attr-defined]
    flow_runner = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await flow_runner.create_flow()).flow_id
    await flow_runner.drive(flow_id)

    status = await to_thread(runner.invoke, app, ["flows", "status", str(flow_id)])
    assert "FAILED" in plain_cli_output(status.output)
    assert "remedy: taskq flows retry" in plain_cli_output(status.output)

    retried = await to_thread(
        runner.invoke,
        app,
        ["flows", "retry", str(flow_id), "doomed", "--reason", "the enricher is back"],
    )
    assert retried.exit_code == 0, retried.output
    assert "re-opened" in retried.output

    # the manual resume is a row.
    audit = await wf_conn.fetchrow(
        f'SELECT principal_subject, action, reason FROM "{wf_schema}".admin_audit '
        "WHERE action = 'workflow.retry_node'",
    )
    assert audit is not None
    assert audit["principal_subject"].startswith("cli:")

    # The run resumes: the drive reaches terminal (the second attempt passes).
    outcome = await flow_runner.drive(flow_id)
    assert outcome == "terminal"


async def test_flows_cancel_and_retry_bound_their_pool_checkouts(
    cli_settings: Any,
    wf_pool: Any,
    wf_schema: str,
    demo_app_module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both operator verbs bound pool checkouts by ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``
    (including cancel's run-existence preflight via ``pool.acquire(timeout=...)``
    without overriding the statement timeout), and a saturated pool fails both
    commands cleanly instead of hanging."""
    from collections.abc import AsyncGenerator

    import taskq.cli as cli_mod
    import taskq.workflows as workflows_mod

    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "1.75")
    seen: list[tuple[str, float | None]] = []
    preflight_acquire_timeouts: list[float | None] = []
    preflight_statement_timeouts: list[float | None] = []
    original_flows_pool = cli_mod._flows_pool

    class _PreflightRecordingConn:
        def __init__(self, conn: Any) -> None:
            self._conn = conn

        async def fetchval(
            self,
            query: str,
            *args: object,
            column: int = 0,
            # Why: mirrors asyncpg.Connection.fetchval to detect any per-call statement override.
            timeout: float | None = None,  # noqa: ASYNC109
        ) -> Any:
            preflight_statement_timeouts.append(timeout)
            return await self._conn.fetchval(query, *args, column=column, timeout=timeout)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._conn, name)

    class _PreflightRecordingPool:
        def __init__(self, pool: Any) -> None:
            self._pool = pool

        @asynccontextmanager
        async def acquire(
            self,
            *,
            # Why: mirrors asyncpg.Pool.acquire, whose keyword bounds the pool checkout wait.
            timeout: float | None = None,  # noqa: ASYNC109
        ) -> AsyncGenerator[Any, None]:
            preflight_acquire_timeouts.append(timeout)
            async with self._pool.acquire(timeout=timeout) as conn:
                yield _PreflightRecordingConn(conn)

        async def fetchval(self, *_args: object, **_kwargs: object) -> Any:
            raise AssertionError(
                "flows cancel preflight must use pool.acquire(timeout=...) instead of "
                "pool.fetchval(timeout=...), which bounds only the statement"
            )

        def __getattr__(self, name: str) -> Any:
            return getattr(self._pool, name)

    @asynccontextmanager
    async def _recording_flows_pool(settings: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
        async with original_flows_pool(settings, **kwargs) as pool:
            yield _PreflightRecordingPool(pool)

    monkeypatch.setattr(cli_mod, "_flows_pool", _recording_flows_pool)

    async def _cancel(pool: Any, **kwargs: Any) -> int:
        seen.append(("cancel", kwargs.get("acquire_timeout")))
        return 1

    async def _retry(pool: Any, **kwargs: Any) -> int:
        seen.append(("retry", kwargs.get("acquire_timeout")))
        return 1

    monkeypatch.setattr(workflows_mod, "cancel_workflow_run", _cancel)
    monkeypatch.setattr(workflows_mod, "retry_workflow_node", _retry)

    run_id = await _held_run(wf_pool, wf_schema)
    cancelled = await to_thread(runner.invoke, app, ["flows", "cancel", run_id])
    assert cancelled.exit_code == 0, cancelled.output
    retried = await to_thread(runner.invoke, app, ["flows", "retry", run_id, "review"])
    assert retried.exit_code == 0, retried.output

    assert seen == [("cancel", 1.75), ("retry", 1.75)], (
        f"an operator verb reached the engine without the CLI's checkout bound: {seen}"
    )
    assert preflight_acquire_timeouts == [1.75], (
        f"cancel's run-existence preflight did not bound pool.acquire: {preflight_acquire_timeouts}"
    )
    assert preflight_statement_timeouts == [None], (
        "cancel's run-existence preflight must not override statement timeout with "
        f"admin_acquire_timeout: {preflight_statement_timeouts}"
    )

    # Saturation control: drive both commands against a pool that refuses
    # unbounded checkouts and expires bounded checkouts with a bare TimeoutError().
    monkeypatch.undo()
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "1.75")
    saturated_timeouts: list[float | None] = []

    class _SaturatedPool:
        @asynccontextmanager
        async def acquire(
            self,
            *,
            # Why: mirrors asyncpg.Pool.acquire, raising on entry when the pool is saturated.
            timeout: float | None = None,  # noqa: ASYNC109
        ) -> AsyncGenerator[Any, None]:
            saturated_timeouts.append(timeout)
            if timeout is None:
                raise AssertionError("CLI checkout carried no acquire timeout")
            raise TimeoutError()
            yield  # pragma: no cover

    @asynccontextmanager
    async def _saturated_flows_pool(settings: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
        yield _SaturatedPool()

    monkeypatch.setattr(cli_mod, "_flows_pool", _saturated_flows_pool)

    saturated_cancel = await to_thread(runner.invoke, app, ["flows", "cancel", run_id])
    assert saturated_cancel.exit_code == 1, saturated_cancel.output
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in plain_cli_output(saturated_cancel.output)

    saturated_retry = await to_thread(runner.invoke, app, ["flows", "retry", run_id, "review"])
    assert saturated_retry.exit_code == 1, saturated_retry.output
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in plain_cli_output(saturated_retry.output)

    assert saturated_timeouts == [1.75, 1.75], saturated_timeouts


async def test_retry_not_applied_copy_drops_the_impossible_cause_and_names_the_root_law(
    cli_settings: Any, wf_pool: Any, wf_schema: str, wf_conn: Any, demo_app_module: Any
) -> None:
    """H-C9's copy honesty, the CLI's face: the not-applied remedy names
    only causes the CAS can actually hit — the attempt ceiling is not
    one (the ordinal continues; no ceiling is consulted) — and the
    ROOT-KEY law is on the record (the run's root is not a node; H-C1's
    verb-level guard)."""
    compiled = sys.modules[MODULE_NAME].app.get("cli_fail_flow")  # type: ignore[attr-defined]
    flow_runner = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await flow_runner.create_flow()).flow_id
    await flow_runner.drive(flow_id)  # the run is terminal-failed at 'doomed'

    # An unknown node key: the CAS matches nothing → the not-applied arm.
    unknown = await to_thread(runner.invoke, app, ["flows", "retry", str(flow_id), "no-such-node"])
    assert unknown.exit_code == 1, unknown.output
    copy = plain_cli_output(unknown.output)
    assert "nothing re-opened" in copy
    assert "attempt ceiling" not in copy, (
        f"CONTRACT: the impossible cause is off the record, got: {copy}"
    )
    assert "live" in copy and "unknown" in copy, copy

    # The run's own root key: refused by the verb-level guard's CAS leg —
    # the copy names the root-key law and the fix.
    root = await to_thread(runner.invoke, app, ["flows", "retry", str(flow_id), "__flow__"])
    assert root.exit_code == 1, root.output
    root_copy = plain_cli_output(root.output)
    assert "root" in root_copy and "'__flow__'" in root_copy, root_copy
    assert "attempt ceiling" not in root_copy

    # Nothing moved: the failed node is still failed, no audit row.
    node_row = await wf_conn.fetchrow(
        f'SELECT status FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'doomed'",
        flow_id,
    )
    assert node_row is not None and node_row["status"] == "failed"
    audit = await wf_conn.fetchval(
        f"SELECT count(*) FROM \"{wf_schema}\".admin_audit WHERE action = 'workflow.retry_node'",
    )
    assert audit == 0


# ── the analysis unit tier (the pure module, no DB) ─────────────────────


def _held_row(**overrides: Any) -> FlowNodeRow:
    hold = HoldContext(
        hold_id="h-1",
        run_id="r-1",
        node_key="review",
        signal_name="Approval",
        hold_epoch=1,
        map_index=None,
        call_id="c",
        payload=None,
        payload_schema=None,
        reason="editorial approval",
        created_at=None,
        expires_at=None,
        status="held",
    )
    return FlowNodeRow(step_key="review", status="pending", hold=hold, **overrides)


def test_stuck_lines_name_the_remedy_and_the_source() -> None:
    held = stuck_lines(_held_row(), "r-1")
    assert any("HELD" in line and "signal 'Approval'" in line for line in held)
    assert any("remedy: taskq flows resolve" in line for line in held)

    join_wait = stuck_lines(FlowNodeRow(step_key="j", status="pending", deps_pending=2), "r-1")
    assert any("JOIN-WAIT" in line and "deps_pending" in line for line in join_wait)

    failed = stuck_lines(
        FlowNodeRow(
            step_key="f",
            status="failed",
            error_class="ValueError",
            error_message="boom",
            max_attempts=3,
            attempt=3,
        ),
        "r-1",
    )
    assert any("EXHAUSTED" in line for line in failed)
    assert any("taskq flows retry r-1 f" in line for line in failed)

    blocked = stuck_lines(
        FlowNodeRow(step_key="b", status="pending", blocking_reason="failed_parent"), "r-1"
    )
    assert any("failed_parent" in line for line in blocked)

    # A live row is not a finding.
    assert stuck_lines(FlowNodeRow(step_key="ok", status="running"), "r-1") == []


def test_status_remedies_repeat_the_commands_credential_provider() -> None:
    """A pasted remedy re-selects the provider the status command used.

    The held row's resolve, the failed row's retry, the running face's lease
    check, and the stranded-run cancel all carry the active
    ``--pg-credential-provider`` (shell-quoted), as does ``flows holds``; with
    no selection they stay the bare commands, so the static-DSN path is
    unchanged.
    """
    provider_ref = "myapp.auth:provider$1"
    quoted = shlex.quote(provider_ref)

    held = "\n".join(stuck_lines(_held_row(), "r-1", pg_provider_ref=provider_ref))
    assert (
        f"remedy: taskq flows resolve h-1 '<decision json>' --pg-credential-provider {quoted}"
    ) in held

    report = "\n".join(
        format_flow_status(
            run_id="r-1",
            workflow="wf",
            root_status="running",
            nodes=[
                FlowNodeRow(
                    step_key="ship",
                    status="failed",
                    error_class="ValueError",
                    error_message="boom",
                    max_attempts=3,
                    attempt=1,
                )
            ],
            pg_provider_ref=provider_ref,
        )
    )
    assert f"remedy: taskq flows retry r-1 ship --pg-credential-provider {quoted}" in report

    running = "\n".join(
        format_flow_status(
            run_id="r-1",
            workflow="wf",
            root_status="running",
            nodes=[
                FlowNodeRow(
                    step_key="hang",
                    status="running",
                    started_at=datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC),
                    job_id="job-1",
                )
            ],
            now=datetime(2026, 1, 1, 12, 5, 0, tzinfo=UTC),
            pg_provider_ref=provider_ref,
        )
    )
    assert f"taskq job show job-1 --pg-credential-provider {quoted}" in running
    assert f"taskq job events job-1 --pg-credential-provider {quoted}" in running

    stranded = "\n".join(
        format_flow_status(
            run_id="r-1",
            workflow="wf",
            root_status="running",
            nodes=[FlowNodeRow(step_key="orphan", status="pending")],
            registry_node_keys=[],
            pg_provider_ref=provider_ref,
        )
    )
    assert f"taskq flows cancel <run_id> --pg-credential-provider {quoted}" in stranded

    hold = _held_row().hold
    assert hold is not None
    holds = "\n".join(format_holds([hold], run_id="r-1", pg_provider_ref=provider_ref))
    assert (
        f"remedy: taskq flows resolve h-1 '<decision json>' --pg-credential-provider {quoted}"
    ) in holds

    plain = "\n".join(stuck_lines(_held_row(), "r-1"))
    assert "--pg-credential-provider" not in plain
    assert "--pg-credential-provider" not in "\n".join(format_holds([hold]))


def test_post_barrier_flow_dead_advice_matches_whether_retry_can_apply() -> None:
    """A post-barrier fence names retry only when the root permits a resume.

    Retrying a failed chain step re-arms the barrier and restores this row's
    join wait on a failed root (or when the caller cannot see the root). A
    cancelled root refuses the verb outright, and the other terminal root
    states do not re-open, so prescribing it there sends the operator to a
    command that cannot apply.
    """
    row = FlowNodeRow(
        step_key="commit", status="pending", blocking_reason="flow_dead", post_barrier=True
    )
    for root_status in (None, "failed"):
        text = "\n".join(
            stuck_lines(
                row,
                "r-9",
                root_status=root_status,
                retryable_steps=["leaf"],
            )
        )
        assert "taskq flows retry r-9" in text, text
        assert "hand UPDATE" not in text, text

    for root_status in ("cancelled", "abandoned"):
        text = "\n".join(
            stuck_lines(
                row,
                "r-9",
                root_status=root_status,
                retryable_steps=["leaf"],
            )
        )
        assert "taskq flows retry" not in text, text
        assert "new run_key" in text, text

    # A failed root whose upstream crashed/abandoned has zero status='failed'
    # steps: when format_flow_status passes an explicit empty retryable list,
    # prescribing `taskq flows retry` sends the operator to a command that
    # matches no row.
    no_failed = "\n".join(stuck_lines(row, "r-9", root_status="failed", retryable_steps=()))
    assert "taskq flows retry" not in no_failed, no_failed
    assert "new run_key" in no_failed, no_failed

    # The discriminating control: an ordinary join (no barrier) on a terminal
    # root still carries the honest "no shipped verb" wording.
    plain = "\n".join(
        stuck_lines(
            FlowNodeRow(step_key="join", status="pending", blocking_reason="flow_dead"), "r-9"
        )
    )
    assert "taskq flows retry" not in plain, plain

    # Failed map rows share a key; the remedy deduplicates that key and names
    # only the failed step stamped on this downstream row's fenced barrier.
    barrier = FlowNodeRow(
        step_key="src.barrier",
        status="pending",
        blocking_reason="failed_parent",
        failed_step="leaf",
        post_barrier=True,
    )
    commit = replace(row, post_barrier_keys=("src.barrier",))
    nodes = [
        FlowNodeRow(step_key="leaf", status="failed"),
        FlowNodeRow(step_key="leaf", status="failed"),
        FlowNodeRow(step_key="unrelated", status="failed"),
        barrier,
        commit,
    ]
    lines = format_flow_status(run_id="r-9", workflow="import", root_status="failed", nodes=nodes)
    remedy = next(
        line for line in lines if "remedy: taskq flows retry" in line and "<step>" in line
    )
    assert "run: leaf (" in remedy, remedy
    assert "leaf, leaf" not in remedy and "unrelated" not in remedy, remedy

    # Without a failed owner, no run-wide failed sibling makes retry applicable.
    orphan = replace(barrier, blocking_reason="flow_dead", failed_step=None)
    lines = format_flow_status(
        run_id="r-9", workflow="import", root_status="failed", nodes=[nodes[2], orphan, commit]
    )
    commit_idx = next(i for i, line in enumerate(lines) if "commit: BLOCKED" in line)
    commit_section = "\n".join(lines[commit_idx:])
    assert "taskq flows retry" not in commit_section, commit_section
    assert "new run_key" in commit_section, commit_section


def test_live_root_post_barrier_flow_dead_prescribes_retry_not_hand_update() -> None:
    """A live-root post-barrier ``flow_dead`` row is recoverable by retry.

    A ``failed_parent`` barrier and its consumer stay fenced after an unrelated
    retry reopens the root, and ``retry_workflow_node`` accepts a live root and
    re-arms them — so the CLI must say retry, never a hand UPDATE.
    """
    recoverable_nodes = [
        FlowNodeRow(step_key="src", status="succeeded"),
        FlowNodeRow(step_key="leaf", status="failed", map_index=1),
        FlowNodeRow(step_key="unrelated", status="running"),
        FlowNodeRow(
            step_key="src.barrier",
            status="pending",
            blocking_reason="failed_parent",
            failed_step="leaf",
            post_barrier=True,
            post_barrier_keys=("src.barrier",),
            barrier_source="src",
            barrier_step_keys=("leaf",),
        ),
        FlowNodeRow(
            step_key="commit",
            status="pending",
            blocking_reason="flow_dead",
            post_barrier=True,
            post_barrier_keys=("src.barrier",),
        ),
    ]

    lines = format_flow_status(
        run_id="r-live",
        workflow="import_flow",
        root_status="running",
        nodes=recoverable_nodes,
    )
    commit_idx = next(i for i, line in enumerate(lines) if "commit: BLOCKED" in line)
    commit_section = "\n".join(lines[commit_idx : commit_idx + 3])

    assert "taskq flows retry r-live" in commit_section, commit_section
    assert "leaf" in commit_section, commit_section
    assert "hand UPDATE" not in commit_section, commit_section
    assert "STALE dead-flow fence" not in commit_section, commit_section

    armed_nodes = [
        FlowNodeRow(step_key="src", status="running"),
        FlowNodeRow(
            step_key="src.barrier",
            status="pending",
            blocking_reason="chain_barrier",
            post_barrier=True,
            post_barrier_keys=("src.barrier",),
            barrier_source="src",
            barrier_step_keys=("leaf",),
        ),
        FlowNodeRow(
            step_key="commit",
            status="pending",
            blocking_reason="flow_dead",
            post_barrier=True,
            post_barrier_keys=("src.barrier",),
        ),
    ]

    armed_lines = format_flow_status(
        run_id="r-live-armed",
        workflow="import_flow",
        root_status="running",
        nodes=armed_nodes,
    )
    armed_commit_idx = next(i for i, line in enumerate(armed_lines) if "commit: BLOCKED" in line)
    armed_commit_section = "\n".join(armed_lines[armed_commit_idx : armed_commit_idx + 3])

    assert "STALE dead-flow fence" in armed_commit_section, armed_commit_section
    assert "taskq flows retry" not in armed_commit_section, armed_commit_section


def test_barrier_recovery_steps_name_only_a_retry_that_can_rearm_the_barrier() -> None:
    """A ``flow_dead`` barrier's remedy is its own source/chain retry set.

    Retrying a run-wide failed sibling only reopens the root and settles a
    barrier whose source can still complete; a cancelled, crashed, abandoned
    or missing source (or a chain row retry cannot re-open) leaves no shipped
    remedy, and offering one would send the operator to a command that cannot
    restore the run.
    """

    def consumer(**overrides: Any) -> FlowNodeRow:
        defaults: dict[str, Any] = {
            "step_key": "commit",
            "status": "pending",
            "blocking_reason": "flow_dead",
            "post_barrier": True,
            "post_barrier_keys": ("src.barrier",),
        }
        defaults.update(overrides)
        return FlowNodeRow(**defaults)

    def barrier(**overrides: Any) -> FlowNodeRow:
        defaults: dict[str, Any] = {
            "step_key": "src.barrier",
            "status": "pending",
            "blocking_reason": "flow_dead",
            "post_barrier": True,
            "barrier_source": "src",
            "barrier_step_keys": ("leaf",),
        }
        defaults.update(overrides)
        return FlowNodeRow(**defaults)

    unrelated = FlowNodeRow(step_key="unrelated", status="failed")
    source_ok = FlowNodeRow(step_key="src", status="succeeded")
    chain_ok = FlowNodeRow(step_key="leaf", status="succeeded", map_index=0)
    cases: list[tuple[str, list[FlowNodeRow], tuple[str, ...]]] = [
        (
            "a drained chain's source already succeeded: an unrelated failed branch reopens it",
            [source_ok, chain_ok, unrelated, barrier(), consumer()],
            ("unrelated",),
        ),
        (
            "a still-live source can complete, so the unrelated retry stands",
            [FlowNodeRow(step_key="src", status="running"), chain_ok, unrelated, barrier()],
            ("unrelated",),
        ),
        (
            "a failed source is the owner to retry, never the unrelated sibling",
            [FlowNodeRow(step_key="src", status="failed"), chain_ok, unrelated, barrier()],
            ("src",),
        ),
        (
            "a failed chain row is the owner to retry",
            [
                source_ok,
                FlowNodeRow(step_key="leaf", status="failed", map_index=1),
                unrelated,
                barrier(),
            ],
            ("leaf",),
        ),
        (
            "every failed owner of the same barrier is named, so one retry is never sold as enough",
            [
                FlowNodeRow(step_key="src", status="failed"),
                FlowNodeRow(step_key="leaf", status="failed", map_index=0),
                unrelated,
                barrier(),
            ],
            ("leaf", "src"),
        ),
        (
            "a cancelled source can never be re-armed",
            [FlowNodeRow(step_key="src", status="cancelled"), chain_ok, unrelated, barrier()],
            (),
        ),
        (
            "a crashed source can never be re-armed",
            [FlowNodeRow(step_key="src", status="crashed"), chain_ok, unrelated, barrier()],
            (),
        ),
        (
            "an unrecoverable source vetoes a failed chain owner's retry",
            [
                FlowNodeRow(step_key="src", status="cancelled"),
                FlowNodeRow(step_key="leaf", status="failed", map_index=0),
                unrelated,
                barrier(),
            ],
            (),
        ),
        (
            "a crashed chain row can never be re-armed",
            [
                source_ok,
                FlowNodeRow(step_key="leaf", status="crashed", map_index=0),
                unrelated,
                barrier(),
            ],
            (),
        ),
        (
            "a missing source row leaves nothing to retry",
            [chain_ok, unrelated, barrier()],
            (),
        ),
        (
            "a cancelled chain row is a terminal input, not a failure",
            [
                source_ok,
                FlowNodeRow(step_key="leaf", status="cancelled", map_index=0),
                unrelated,
                barrier(),
            ],
            ("unrelated",),
        ),
        (
            "a failed_parent fence reopens only through its stamped owner",
            [
                chain_ok,
                FlowNodeRow(step_key="leaf", status="failed", map_index=0),
                unrelated,
                barrier(blocking_reason="failed_parent", failed_step="leaf"),
            ],
            ("leaf",),
        ),
        (
            "a failed_parent fence whose source was cancelled cannot release",
            [
                FlowNodeRow(step_key="src", status="cancelled"),
                FlowNodeRow(step_key="leaf", status="failed", map_index=0),
                unrelated,
                barrier(blocking_reason="failed_parent", failed_step="leaf"),
            ],
            (),
        ),
        (
            "a failed_parent fence whose chain holds a crashed row cannot release",
            [
                source_ok,
                FlowNodeRow(step_key="leaf", status="failed", map_index=0),
                FlowNodeRow(step_key="leaf", status="crashed", map_index=1),
                unrelated,
                barrier(blocking_reason="failed_parent", failed_step="leaf"),
            ],
            (),
        ),
        (
            "a failed_parent fence whose owner is not failed has no remedy",
            [chain_ok, unrelated, barrier(blocking_reason="failed_parent", failed_step="leaf")],
            (),
        ),
        (
            "a failed barrier is re-armed by retrying itself",
            [chain_ok, unrelated, barrier(status="failed", blocking_reason=None)],
            ("src.barrier",),
        ),
        (
            "an armed barrier waits on real work, not on a retry",
            [source_ok, chain_ok, unrelated, barrier(blocking_reason="chain_barrier")],
            (),
        ),
    ]
    for label, rows, expected in cases:
        assert barrier_recovery_steps(rows) == {"src.barrier": expected}, label


@pytest.mark.parametrize(
    ("sibling_reason", "src_b_status", "extra_nodes"),
    [
        pytest.param("flow_dead", "cancelled", (), id="flow-dead-cancelled-source"),
        pytest.param("chain_barrier", "cancelled", (), id="armed-cancelled-source"),
        pytest.param(
            "chain_barrier",
            "succeeded",
            (FlowNodeRow(step_key="leaf_b", status="crashed", map_index=0),),
            id="armed-crashed-chain-row",
        ),
    ],
)
def test_shared_consumer_has_no_remedy_when_any_required_barrier_cannot_recover(
    sibling_reason: str,
    src_b_status: str,
    extra_nodes: tuple[FlowNodeRow, ...],
) -> None:
    """A fan-in consumer is recoverable only when every required barrier is.

    One drained barrier can be re-armed by an unrelated retry, but its sibling's
    cancelled source or crashed chain row can never release. Offering that retry
    for their shared consumer would promise a route to execution that the
    unrecoverable sibling still forecloses.
    """
    unrelated = FlowNodeRow(step_key="unrelated", status="failed")
    nodes = [
        unrelated,
        FlowNodeRow(step_key="src_a", status="succeeded"),
        FlowNodeRow(step_key="src_b", status=src_b_status),
        *extra_nodes,
        FlowNodeRow(
            step_key="src_a.barrier",
            status="pending",
            blocking_reason="flow_dead",
            post_barrier=True,
            barrier_source="src_a",
        ),
        FlowNodeRow(
            step_key="src_b.barrier",
            status="pending",
            blocking_reason=sibling_reason,
            post_barrier=True,
            barrier_source="src_b",
            barrier_step_keys=("leaf_b",),
        ),
        FlowNodeRow(
            step_key="commit",
            status="pending",
            blocking_reason="flow_dead",
            post_barrier=True,
            post_barrier_keys=("src_a.barrier", "src_b.barrier"),
        ),
    ]

    lines = format_flow_status(
        run_id="run-shared", workflow="shared_import", root_status="failed", nodes=nodes
    )
    commit_idx = next(i for i, line in enumerate(lines) if "commit: BLOCKED" in line)
    commit_section = "\n".join(lines[commit_idx:])

    assert "taskq flows retry" not in commit_section, commit_section
    assert "new run_key" in commit_section, commit_section


def test_shared_consumer_combines_remedies_when_all_required_barriers_can_recover() -> None:
    """The all-barriers rule preserves a real shared-fan-in remedy."""
    nodes = [
        FlowNodeRow(step_key="unrelated", status="failed"),
        FlowNodeRow(step_key="src_a", status="succeeded"),
        FlowNodeRow(step_key="src_b", status="failed"),
        FlowNodeRow(
            step_key="src_a.barrier",
            status="pending",
            blocking_reason="flow_dead",
            post_barrier=True,
            barrier_source="src_a",
        ),
        FlowNodeRow(
            step_key="src_b.barrier",
            status="pending",
            blocking_reason="flow_dead",
            post_barrier=True,
            barrier_source="src_b",
        ),
        FlowNodeRow(
            step_key="commit",
            status="pending",
            blocking_reason="flow_dead",
            post_barrier=True,
            post_barrier_keys=("src_a.barrier", "src_b.barrier"),
        ),
    ]

    lines = format_flow_status(
        run_id="run-shared", workflow="shared_import", root_status="failed", nodes=nodes
    )
    commit_idx = next(i for i, line in enumerate(lines) if "commit: BLOCKED" in line)
    remedy = next(line for line in lines[commit_idx:] if "remedy: taskq flows retry" in line)

    assert "src_b" in remedy, remedy
    assert "unrelated" in remedy, remedy


def test_stuck_lines_name_the_undeadlined_hold() -> None:
    """The W1 subject: a hold with no deadline says so (a workflow that
    waits forever on a human is a support ticket — the operator SEES it)."""
    row = FlowNodeRow(
        step_key="review",
        status="pending",
        hold=HoldContext(
            hold_id="h",
            run_id="r",
            node_key="review",
            signal_name="Approval",
            hold_epoch=1,
            map_index=None,
            call_id="c",
            payload=None,
            payload_schema=None,
            reason=None,
            created_at=None,
            expires_at=None,
            status="held",
        ),
    )
    lines = stuck_lines(row, "r")
    assert any("NO deadline" in line for line in lines)


# ── the run's strict-exclusion section ─────────────────────────────────


def test_run_reservation_lines_render_the_declared_buckets_and_the_hold_age() -> None:
    """A run that adopted ``run_reservations`` names what it declared and what it
    currently holds, with the hold's own age — the operator's answer to "is a
    competitor run what is blocking me, and since when"."""
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    lines = run_reservation_lines(
        ["tenant-lock", "tenant-lock:b"],
        [
            FlowRunHoldRow(
                bucket_name="tenant-lock",
                slot_index=0,
                acquired_at=datetime(2026, 1, 1, 11, 58, 29, tzinfo=UTC),
            )
        ],
        now=now,
    )
    body = "\n".join(lines)
    assert "run_reservations: tenant-lock, tenant-lock:b" in body
    assert "source: the root row's stamp" in body
    assert "holds tenant-lock slot 0" in body
    assert "age 00:01:31" in body


def test_run_reservation_lines_say_so_when_the_run_holds_nothing_yet() -> None:
    """A declared run with no live hold is STATE, not a blank line: the section
    says the run has not been admitted yet (or already released)."""
    lines = run_reservation_lines(["tenant-lock"], [])
    assert any("run_reservations: tenant-lock" in line for line in lines)
    assert any("holds: none" in line for line in lines)


def test_an_ordinary_runs_status_report_carries_no_reservation_section() -> None:
    """The section is an addition, never a change: a run that declared no
    run-level buckets renders exactly the report it always did."""
    node = FlowNodeRow(step_key="leaf", status="succeeded")
    plain = format_flow_status(
        run_id="r-1", workflow="plain_flow", root_status="running", nodes=[node]
    )
    declared = format_flow_status(
        run_id="r-1",
        workflow="plain_flow",
        root_status="running",
        nodes=[node],
        run_reservations=(),
        run_holds=(),
    )
    assert plain == declared
    assert not any("run_reservations" in line for line in plain)


async def test_flows_status_tells_a_live_roots_dead_flow_fence_from_an_armed_barrier(
    cli_settings: Any, wf_pool: Any, wf_schema: str, wf_conn: Any
) -> None:
    """The rendered verdict reads the RUN's root and the row's own wait shape.

    A ``flow_dead`` stamp on a live root is a stale fence (a retry reopened the
    root but left this row outside its write set), and an armed barrier is a
    wait on real work. Both are read from the production rows by the production
    reader, so a breakdown in the ``root_status`` pass-through shows up here as
    the terminal-root remedy for a run that is still live.
    """
    import json

    from tests._wf_fixtures import seed_flow

    flow_id = await seed_flow(wf_conn, wf_schema, status="running")
    rows = (
        (
            "commit",
            "pending",
            1,
            {
                "flow_id": str(flow_id),
                "blocking_reason": "flow_dead",
                "wf_post_barrier": ["src.barrier"],
            },
        ),
        (
            "src.barrier",
            "pending",
            1,
            {
                "flow_id": str(flow_id),
                "blocking_reason": "chain_barrier",
                "wf_barrier_source": "src",
                "wf_barrier_steps": ["leaf"],
            },
        ),
    )
    for step_key, status, deps, metadata in rows:
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, step_key, deps_pending, metadata, fairness_key) "
            "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', $2, $3, $4, $5::jsonb, $6)",
            new_uuid(),
            status,
            step_key,
            deps,
            json.dumps(metadata),
            str(flow_id),
        )

    result = await to_thread(runner.invoke, app, ["flows", "status", str(flow_id)])
    assert result.exit_code == 0, result.output
    out = plain_cli_output(result.output)

    stale_idx = out.find("commit: BLOCKED — flow_dead")
    assert stale_idx != -1, out
    stale_section = out[stale_idx : out.find("src.barrier:", stale_idx)]
    assert "STALE dead-flow fence" in stale_section, stale_section
    assert "root is 'running'" in stale_section, stale_section
    assert "ALREADY TERMINAL" not in stale_section, stale_section

    armed_idx = out.find("src.barrier: BLOCKED — chain_barrier")
    assert armed_idx != -1, out
    armed_section = out[armed_idx:]
    assert "remedy: none" in armed_section, armed_section
    assert "taskq flows retry" not in armed_section, armed_section


async def test_status_shows_a_guarded_runs_seats_and_leaves_ordinary_runs_alone(
    cli_settings: Any, wf_pool: Any, wf_schema: str, wf_conn: Any
) -> None:
    """The real read: ``flows status`` shows the run's declared buckets and its
    live seat, and a run without ``run_reservations`` renders no section at all."""
    suffix = JobId(new_uuid()).hex[:12]
    bucket = f"cli-run-lock-{suffix}"
    guarded_name = f"cli_run_reservations_{suffix}"
    app_obj = WorkflowApp()

    @app_obj.actor(queue="default", max_attempts=1)
    async def leaf(ctx: Any) -> dict[str, object]:
        return {}

    ordinary_name = f"cli_plain_{suffix}"

    @app_obj.workflow(guarded_name, run_reservations=(bucket,))  # pyright: ignore[reportArgumentType]  # Why: the tuple is a real declaration here.
    def guarded_flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    @app_obj.workflow(ordinary_name)
    def ordinary_flow() -> Promise[object]:
        return build(step(leaf, key="leaf"))

    run_id = (await FlowRunner(app_obj.get(guarded_name), wf_pool, wf_schema).create_flow()).flow_id
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".reservation_slots '
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, lease_expires_at) "
        "VALUES ($1, 0, $2, NULL, clock_timestamp() - interval '90 seconds', NULL)",
        bucket,
        run_id,
    )
    result = await to_thread(runner.invoke, app, ["flows", "status", str(run_id)])
    assert result.exit_code == 0, result.output
    out = plain_cli_output(result.output)
    assert f"run_reservations: {bucket}" in out
    assert f"holds {bucket} slot 0" in out
    assert "age 00:01:3" in out, out

    ordinary = (
        await FlowRunner(app_obj.get(ordinary_name), wf_pool, wf_schema).create_flow()
    ).flow_id
    plain = await to_thread(runner.invoke, app, ["flows", "status", str(ordinary)])
    assert plain.exit_code == 0, plain.output
    assert "run_reservations" not in plain_cli_output(plain.output)


def test_format_flow_list_is_the_honest_zero() -> None:
    lines = format_flow_list([])
    assert any("runs: none yet" in line for line in lines)
    assert any("not an error" in line for line in lines)


def test_format_holds_is_the_healthy_zero() -> None:
    lines = format_holds([], run_id="r-1")
    assert any("holds: none pending for run r-1" in line for line in lines)
    assert any("healthy zero" in line for line in lines)


def test_parse_decision_contract() -> None:
    assert parse_decision('{"verdict": "approve"}') == {"verdict": "approve"}
    with pytest.raises(ValueError, match="not valid JSON"):
        parse_decision("{nope")
    with pytest.raises(ValueError, match="JSON object"):
        parse_decision("[1,2]")


def test_derive_flow_status_is_the_shared_derivation() -> None:
    """The CLI's derivation IS the §17.5 derivation (one engine): the
    same input the engine's NodeViews take yields the same status."""
    assert derive_flow_status([_held_row()]) == "blocked"
    assert derive_flow_status([FlowNodeRow(step_key="a", status="running")]) == "running"
    assert derive_flow_status([FlowNodeRow(step_key="a", status="succeeded")]) == "complete"
    assert derive_flow_status([FlowNodeRow(step_key="a", status="failed")]) == "failed"


# ── the taxonomy pin (1) ───────────────────────────────────────


def test_taxonomy_drift_pin(engine_redlog: RedLog) -> None:
    """The CLI's reported vocabulary is the derivation's — adding a
    status in the derivation without the G7 root mapping (or the
    statemachine's vocabulary drifting from the node statuses the CLI
    counts) reds: the pin enumerates the sets against each other."""
    import typing

    from taskq.backend.statemachine import TERMINAL_STATUSES, VALID_TRANSITIONS
    from taskq.workflows._status import WorkflowStatus
    from tests._wf_fixtures import G7_DERIVED_TO_ROOT

    derived = set(typing.get_args(WorkflowStatus))
    # a new derived status without a root-row mapping row = the drift. . The
    # rejected variant: drop one mapping row → this assert reds.
    if derived != set(G7_DERIVED_TO_ROOT):
        engine_redlog.red(
            "taxonomy-drift",
            "a derived status without its G7 root mapping",
            sorted(derived ^ set(G7_DERIVED_TO_ROOT)),
        )
        engine_redlog.flush()
        pytest.fail(f"taxonomy drift: {sorted(derived ^ set(G7_DERIVED_TO_ROOT))}")
    # The node statuses the CLI counts are the statemachine's own
    # vocabulary (the CLI never invents a status name; 'skipped' is the
    # workflow-side representation the derivation reads).
    node_vocab = {
        "pending",
        "scheduled",
        "running",
        "succeeded",
        "failed",
        "cancelled",
        "crashed",
        "abandoned",
        "skipped",
    }
    assert node_vocab - {"skipped"} <= set(VALID_TRANSITIONS), (
        "a node status outside the statemachine"
    )
    assert node_vocab >= TERMINAL_STATUSES
    engine_redlog.flush()


# ── the read-only pin (3) ─────────────────────────────────────


@pytest.mark.integration
async def test_the_read_verbs_complete_under_a_read_only_transaction(
    cli_settings: Any,
    wf_conn: Any,
    wf_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``flows status``/``flows list`` are safe mid-incident: both complete
    against a session that refuses every write.

    A reporting command that writes is one an operator has to reason about
    before running it, and it can destroy the evidence of what went wrong. The
    session's ``default_transaction_read_only`` makes any write statement a
    server-side refusal, so the render succeeding IS the read-only contract.
    """
    import asyncpg

    import taskq.cli as cli_mod
    from tests._wf_fixtures import seed_flow

    flow_id = await seed_flow(wf_conn, wf_schema, status="running", workflow="read_only_probe")
    real_connect = asyncpg.connect
    sessions: list[Any] = []

    async def _read_only_connect(dsn: str, **kwargs: Any) -> Any:
        kwargs["server_settings"] = {"default_transaction_read_only": "on"}
        conn = await real_connect(dsn, **kwargs)
        sessions.append(conn)
        return conn

    monkeypatch.setattr(cli_mod.asyncpg, "connect", _read_only_connect)

    # The harness's teeth: the session really refuses writes, so a green below
    # means "the verbs issued no write", not "the server ignored the setting".
    # A TEMP table leaves nothing behind if the setting is ever dropped.
    probe = await _read_only_connect(str(cli_settings.pg_dsn))
    try:
        with pytest.raises(asyncpg.exceptions.ReadOnlySQLTransactionError):
            await probe.execute("CREATE TEMP TABLE read_only_probe_teeth (id int)")
    finally:
        await probe.close()

    status = await to_thread(runner.invoke, app, ["flows", "status", str(flow_id)])
    assert status.exit_code == 0, (status.output, status.exception)
    assert str(flow_id) in plain_cli_output(status.output), status.output

    listing = await to_thread(runner.invoke, app, ["flows", "list"])
    assert listing.exit_code == 0, (listing.output, listing.exception)
    assert str(flow_id) in plain_cli_output(listing.output), listing.output
    assert len(sessions) >= 3, (
        "the read verbs (and the teeth probe) must each dial through the "
        f"read-only session; only {len(sessions)} connections opened"
    )


def test_the_public_reexport_hitlclient() -> None:
    """The public re-export: the HITL surface is reachable from the PUBLIC
    namespace — the ``from taskq.workflows import HitlClient`` door plus the
    ``__all__`` membership, so a stranger never needs the private module
    path."""
    import taskq.workflows as wf_public

    assert wf_public.HitlClient is not None
    assert "HitlClient" in wf_public.__all__
    assert "DeliveryResult" in wf_public.__all__


# ── the barrier-remedy integration fixtures ───────────────────────────


class _ChainOutcome(enum.Enum):
    OK = "ok"


async def _chain_record_ok(ctx: StepContext, item: object) -> _ChainOutcome:
    return _ChainOutcome.OK


async def _chain_record_second_poison(ctx: StepContext, item: object) -> _ChainOutcome:
    if isinstance(item, dict) and int(item["index"]) == 1:
        raise RuntimeError("poison record")
    return _ChainOutcome.OK


async def _commit_barrier_summary(
    ctx: StepContext, summary: ChainBarrierSummary
) -> dict[str, object]:
    return summary.model_dump()


async def _branch_noop(ctx: StepContext) -> None:
    return None


async def _branch_fails(ctx: StepContext) -> None:
    raise RuntimeError("an independent branch failed too")


async def _rows_by_step_key(conn: Any, schema: str, flow_id: Any) -> dict[str, dict[str, Any]]:
    """One run's rows keyed by step key, with ``metadata`` decoded."""
    raw = await conn.fetch(
        f'SELECT id, step_key, status, deps_pending, metadata FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
        flow_id,
    )
    return {
        str(row["step_key"]): {
            **dict(row),
            "metadata": json.loads(row["metadata"])
            if isinstance(row["metadata"], str)
            else row["metadata"],
        }
        for row in raw
    }


async def _tick_until_chain_rows(
    flow_runner: FlowRunner, conn: Any, schema: str, flow_id: Any, count: int
) -> None:
    """Tick until the chain has emitted *count* record rows."""
    for _ in range(200):
        rows = await conn.fetch(
            f'SELECT step_key FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
            flow_id,
        )
        if len(rows) == count:
            return
        await flow_runner.tick(flow_id)
    raise AssertionError(f"the source never emitted {count} chain rows")


async def _two_record_barrier_flow(
    pool: Any,
    schema: str,
    *,
    name: str,
    leaf: Any,
    branch: Any,
    leaf_attempts: int | None = None,
) -> tuple[WorkflowApp, FlowRunner, Any]:
    """A two-record chain behind one chain barrier, plus one independent branch.

    Both barrier-remedy scenarios start from this wiring; they differ only in
    whether the chain itself fails (the barrier's ``failed_parent`` fence) or an
    unrelated branch kills the run while the chain drains (its ``flow_dead``
    fence).
    """
    policy = (
        None
        if leaf_attempts is None
        else ExecutionPolicy(retry=RetrySpec(policy=RetryPolicy(max_attempts=leaf_attempts)))
    )
    chain = Chain(
        name=name,
        start="leaf",
        steps={
            "leaf": Step(
                body=leaf,
                outcomes=_ChainOutcome,
                route=Route({_ChainOutcome.OK: DONE}),
                policy=policy,
            )
        },
    )

    async def _source(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [chain_start(chain, {"index": i}, map_index=i, trace_id=f"r-{i}") for i in (0, 1)],
            cursor={"page": 0},
        )

    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[dict[str, object]]:
        return build(
            step(
                _commit_barrier_summary,
                chain_barrier(chain_source(chain, _source, key="src")),
                key="commit",
            ),
            step(branch, key="unrelated", max_attempts=1),
        )

    flow_runner = FlowRunner(app.get(name), pool, schema)
    flow_id = (await flow_runner.create_flow()).flow_id
    return app, flow_runner, flow_id


@pytest.mark.integration
async def test_flows_status_prescribes_retry_for_recoverable_post_barrier_flow_dead_row(
    cli_settings: Any,
    wf_pool: Any,
    wf_schema: str,
    wf_conn: Any,
) -> None:
    """`flows status` must prescribe `taskq flows retry`, not a hand UPDATE, for a
    post-barrier `flow_dead` row that retry recovers."""
    _, flow_runner, flow_id = await _two_record_barrier_flow(
        wf_pool,
        wf_schema,
        name="cli_post_barrier_flow_dead",
        leaf=_chain_record_second_poison,
        branch=_branch_fails,
        leaf_attempts=1,
    )
    assert await flow_runner.drive(flow_id, tick=0.0, max_ticks=300) == "terminal"

    before = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert before["src.barrier"]["metadata"]["blocking_reason"] == "failed_parent"
    assert before["src.barrier"]["metadata"]["failed_step"] == "leaf"
    assert before["unrelated"]["status"] == "failed"

    cli_result = await to_thread(runner.invoke, app, ["flows", "status", str(flow_id)])
    assert cli_result.exit_code == 0, cli_result.output
    output = plain_cli_output(cli_result.output)

    # Establish the premise by running the shipped retry verb on the failed chain step.
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="leaf") == 1
    )
    after = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert after["unrelated"]["status"] == "failed"

    commit_idx = output.find("commit: BLOCKED — flow_dead")
    assert commit_idx != -1, output
    barrier_idx = output.find("src.barrier:", commit_idx)
    commit_section = output[commit_idx:barrier_idx] if barrier_idx != -1 else output[commit_idx:]
    assert "taskq flows retry" in commit_section, commit_section
    assert "status='failed' step(s) on this run: leaf" in commit_section, commit_section
    assert "unrelated" not in commit_section, commit_section
    assert "hand UPDATE" not in commit_section, commit_section


@pytest.mark.integration
async def test_flows_status_prescribes_retry_for_succeeded_source_flow_dead_barrier(
    cli_settings: Any,
    wf_pool: Any,
    wf_schema: str,
    wf_conn: Any,
) -> None:
    """``flows status`` must name the working unrelated-branch retry when a
    ``flow_dead`` barrier's source already succeeded, and retrying must reopen
    both the barrier and its post-barrier consumer cleanly."""
    from taskq.workflows._sweep import sweep_join_rederive
    from taskq.workflows.engine import render_workflow_sql

    _, flow_runner, flow_id = await _two_record_barrier_flow(
        wf_pool,
        wf_schema,
        name="cli_succeeded_source_flow_dead",
        leaf=_chain_record_ok,
        branch=_branch_noop,
    )
    await _tick_until_chain_rows(flow_runner, wf_conn, wf_schema, flow_id, 2)

    # An unrelated branch fails and terminalizes the root while the barrier's
    # source already succeeded; the sweep fences both barrier and commit flow_dead.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1', flow_id, "failed"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'unrelated'",
        flow_id,
        "failed",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src' AND map_index IS NULL",
        flow_id,
        "succeeded",
    )
    await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema))

    before = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert before["src.barrier"]["metadata"]["blocking_reason"] == "flow_dead"
    assert before["src.barrier"]["metadata"].get("failed_step") is None
    assert before["commit"]["metadata"]["blocking_reason"] == "flow_dead"

    cli_result = await to_thread(runner.invoke, app, ["flows", "status", str(flow_id)])
    assert cli_result.exit_code == 0, cli_result.output
    output = plain_cli_output(cli_result.output)

    for step_name in ("src.barrier", "commit"):
        start_idx = output.find(f"{step_name}: BLOCKED — flow_dead")
        assert start_idx != -1, output
        # Bound to this node's own stuck section so sibling failed-node lines
        # cannot satisfy the assertion.
        next_candidates = [
            pos
            for marker in ("src.barrier:", "commit:", "unrelated:")
            if marker != f"{step_name}:"
            for pos in (output.find(marker, start_idx + 1),)
            if pos != -1
        ]
        end_idx = min(next_candidates) if next_candidates else len(output)
        section = output[start_idx:end_idx]
        assert f"taskq flows retry {flow_id}" in section, section
        assert "unrelated" in section, section
        assert "no node on this run has status='failed'" not in section, section
        assert "new run_key" not in section, section

    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="unrelated")
        == 1
    )
    reopened = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert reopened["src.barrier"]["metadata"]["blocking_reason"] == "chain_barrier"
    assert reopened["commit"]["metadata"]["blocking_reason"] == "join"

    assert await flow_runner.drive(flow_id, tick=0.0, max_ticks=300) == "terminal"
    final = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert final["src.barrier"]["status"] == "succeeded", json.dumps(
        final["src.barrier"], default=str
    )
    assert final["commit"]["status"] == "succeeded", json.dumps(final["commit"], default=str)
    assert final["__flow__"]["status"] == "succeeded", json.dumps(final["__flow__"], default=str)


@pytest.mark.integration
async def test_flows_status_prescribes_retry_for_a_live_roots_post_barrier_flow_dead_row(
    cli_settings: Any,
    wf_pool: Any,
    wf_schema: str,
    wf_conn: Any,
) -> None:
    """The same shape on a real flow row: status prescribes the retry."""
    _, flow_runner, flow_id = await _two_record_barrier_flow(
        wf_pool,
        wf_schema,
        name="cli_live_root_post_barrier_flow_dead",
        leaf=_chain_record_second_poison,
        branch=_branch_fails,
        leaf_attempts=1,
    )
    assert await flow_runner.drive(flow_id, tick=0.0, max_ticks=300) == "terminal"

    before = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert before["src.barrier"]["metadata"]["blocking_reason"] == "failed_parent"
    assert before["unrelated"]["status"] == "failed"
    assert before["commit"]["metadata"]["blocking_reason"] == "flow_dead"

    # The operator's natural first move: retry the branch that carries the
    # plain remedy. The root reopens; the barrier and its consumer stay fenced.
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="unrelated")
        == 1
    )
    live = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert live["__flow__"]["status"] == "running"
    assert live["commit"]["metadata"]["blocking_reason"] == "flow_dead"

    cli_result = await to_thread(runner.invoke, app, ["flows", "status", str(flow_id)])
    assert cli_result.exit_code == 0, cli_result.output
    output = plain_cli_output(cli_result.output)
    commit_idx = output.find("commit: BLOCKED — flow_dead")
    assert commit_idx != -1, output
    barrier_idx = output.find("src.barrier:", commit_idx)
    commit_section = output[commit_idx:barrier_idx] if barrier_idx != -1 else output[commit_idx:]
    assert f"taskq flows retry {flow_id}" in commit_section, commit_section
    assert "leaf" in commit_section, commit_section
    assert "hand UPDATE" not in commit_section, commit_section
    assert "STALE dead-flow fence" not in commit_section, commit_section

    # ... and the prescribed retry does clear it on the live root.
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="leaf") == 1
    )
    healed = await _rows_by_step_key(wf_conn, wf_schema, flow_id)
    assert healed["src.barrier"]["metadata"]["blocking_reason"] == "chain_barrier"
    assert healed["commit"]["metadata"]["blocking_reason"] == "join"
