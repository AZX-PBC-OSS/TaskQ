"""Unit tests for connection hook points (taskq.connections, worker deps).

These tests do not require a running Postgres/Redis - they use fakes and
mocks to verify the ownership, teardown, and fallback semantics of the
WorkerConnections hook points. Integration tests against real PG live in
test_worker_deps.py (marked ``integration``).
"""

from __future__ import annotations

import asyncio
import socket
import time
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import asyncpg
import pytest
import structlog.testing
from asyncpg.exceptions import InternalClientError, InvalidCachedStatementError
from dotenvmodel import ValidationError

from taskq.connections import (
    _POOL_RELEASE_RESET_TIMEOUT_SECS,  # pyright: ignore[reportPrivateUsage]  # Why: the checkout's release bound is the unit under test; the constant is the seam the assertion reads.
    DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_STATEMENT_CACHE_SIZE,
    POOL_MIN_SIZE_AUTO,
    WorkerConnections,
    _RetryGuard,  # pyright: ignore[reportPrivateUsage]  # Why: the guard handed to the op is the unit under test: pinning it directly keeps this contract off the intermittent full-stack race test.
    _with_fresh_connection_retry,  # pyright: ignore[reportPrivateUsage]  # Why: the shared dead-on-acquire guard is the unit under test - pinning it directly keeps this contract off the intermittent full-stack race test.
    bounded_lock_budget_ms,
    clamp_pool_min_size,
    connection_init_hook,
    direct_tls_kwargs,
    keepalive_conn,
    lock_budget_command_timeout_secs,
    pool_connection_init,
    pool_lifecycle_kwargs,
    pool_size_kwargs,
    resolve_pool_min_size,
    role_reaches_pooler,
    same_pg_endpoint,
    statement_cache_kwargs,
    with_connection_init,
)
from taskq.exceptions import UnsupportedPostgresVersionError
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.testing.settings import make_integration_settings
from taskq.worker._bootstrap import (
    _slot_pool_factory,  # pyright: ignore[reportPrivateUsage]  # Why: the DSN-built slot-pool factory is the directly-callable representative of TaskQ's pool-construction sites.
)
from taskq.worker.deps import open_dedicated_conn

# ── WorkerConnections validation ───────────────────────────────────────


async def _fake_pool_factory() -> asyncpg.Pool:
    return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]


async def _fake_conn_factory() -> asyncpg.Connection:
    return MagicMock(spec=asyncpg.Connection)  # type: ignore[return-value]


async def _fake_redis_factory() -> Any:
    return MagicMock()


def test_worker_connections_empty_has_any_false() -> None:
    """An empty WorkerConnections reports has_any() == False."""
    assert not WorkerConnections().has_any()


def test_worker_connections_has_any_true_with_concrete() -> None:
    """A concrete pool sets has_any() == True."""
    pool = MagicMock(spec=asyncpg.Pool)
    assert WorkerConnections(worker_pool=pool).has_any()


def test_worker_connections_has_any_true_with_factory() -> None:
    """A factory sets has_any() == True."""
    assert WorkerConnections(worker_pool_factory=_fake_pool_factory).has_any()


def test_worker_connections_rejects_concrete_and_factory_same_role() -> None:
    """Providing both concrete and factory for the same role is a config error."""
    pool = MagicMock(spec=asyncpg.Pool)
    with pytest.raises(ValueError, match="worker_pool"):
        WorkerConnections(worker_pool=pool, worker_pool_factory=_fake_pool_factory)


def test_worker_connections_allows_concrete_one_role_factory_another() -> None:
    """Concrete for one role and factory for a different role is fine."""
    pool = MagicMock(spec=asyncpg.Pool)
    conns = WorkerConnections(
        worker_pool=pool,
        heartbeat_pool_factory=_fake_pool_factory,
    )
    assert conns.has_any()


def test_worker_connections_rejects_all_role_conflicts() -> None:
    """Every role pair is validated, not just the first."""
    pool = MagicMock(spec=asyncpg.Pool)
    conn = MagicMock(spec=asyncpg.Connection)
    for concrete, factory in [
        ("dispatcher_pool", "dispatcher_pool_factory"),
        ("heartbeat_pool", "heartbeat_pool_factory"),
        ("worker_pool", "worker_pool_factory"),
        ("notify_conn", "notify_conn_factory"),
        ("leader_conn", "leader_conn_factory"),
        ("redis_client", "redis_client_factory"),
    ]:
        with pytest.raises(ValueError, match=concrete):
            WorkerConnections(
                **{concrete: pool if "pool" in concrete or "redis" in concrete else conn},  # type: ignore[arg-type]
                **{
                    factory: _fake_pool_factory
                    if "pool" in factory
                    else _fake_redis_factory
                    if "redis" in factory
                    else _fake_conn_factory
                },  # type: ignore[arg-type]
            )


# ── asyncpg statement-cache defaults ───────────────────────────────────


def test_statement_cache_defaults_hold_their_documented_values() -> None:
    """TaskQ's statement-cache defaults: 512 entries, 1 h lifetime.

    512 covers the rendered list_jobs filter-combination space (384+
    distinct texts) that thrashed asyncpg's 100-entry default (measured
    90-96% steady-state miss rate, benchmarks/ab_stmt_cache.py); 3600 s
    stops needless re-prepares on long-running workers.
    """
    assert DEFAULT_STATEMENT_CACHE_SIZE == 512
    assert DEFAULT_MAX_CACHED_STATEMENT_LIFETIME == 3600


async def test_dsn_built_pool_passes_statement_cache_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TaskQ-built pools forward the statement-cache kwargs to create_pool.

    Drives the per-slot pool factory - a representative TaskQ
    pool-construction site - against a fake create_pool and asserts all three
    cache kwargs arrive, so a call site cannot silently drop them.
    """
    captured: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> asyncpg.Pool:
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    settings = make_integration_settings("postgresql://taskq:taskq@localhost:5432/taskq")

    pool = await _slot_pool_factory(settings, None)()

    assert pool is not None
    assert captured["statement_cache_size"] == 32
    assert captured["max_cached_statement_lifetime"] == DEFAULT_MAX_CACHED_STATEMENT_LIFETIME
    assert captured["max_cacheable_statement_size"] == DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE


async def test_dsn_built_pool_resolves_statement_cache_from_settings_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """env override → WorkerSettings.load() → the slot pool's create_pool kwargs.

    The settings-aware half of the wiring: ``_slot_pool_factory`` resolves
    the pair through ``statement_cache_kwargs(settings)``, so an operator's
    ``TASKQ_STATEMENT_CACHE_SIZE`` / ``TASKQ_MAX_CACHED_STATEMENT_LIFETIME``
    reach the real ``create_pool`` call without a code change.
    (read_dotfiles=False keeps the test hermetic against a developer's .env.)
    """
    monkeypatch.setenv("TASKQ_STATEMENT_CACHE_SIZE", "1024")
    monkeypatch.setenv("TASKQ_MAX_CACHED_STATEMENT_LIFETIME", "7200")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://taskq:taskq@localhost:5432/taskq")
    settings = WorkerSettings.load(read_dotfiles=False)

    captured: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> asyncpg.Pool:
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)

    pool = await _slot_pool_factory(settings, None)()

    assert pool is not None
    assert captured["statement_cache_size"] == 32
    assert captured["max_cached_statement_lifetime"] == 7200
    assert captured["max_cacheable_statement_size"] == DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE


async def test_pooled_knob_disables_the_cache_on_a_shared_dsn_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_PG_IS_POOLED with ONE DSN → the TaskQ-built pool's kwargs are 0/0.

    Layer 2 of the pooler hygiene: a transaction-mode pooler remaps server
    connections between statements, so a cached prepared statement's Parse
    and Bind can land on different server connections (SQLSTATE 26000).
    With no separate direct DSN every role dials the declared-pooled DSN,
    so the only safe cache size is 0 - pinned at a representative
    construction site so a call site cannot bypass the override by
    forwarding its own stale pair.
    """
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_STATEMENT_CACHE_SIZE", "1024")
    monkeypatch.setenv("TASKQ_MAX_CACHED_STATEMENT_LIFETIME", "7200")
    settings = WorkerSettings.load(read_dotfiles=False)

    captured: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> asyncpg.Pool:
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)

    pool = await _slot_pool_factory(settings, None)()

    assert pool is not None
    assert captured["statement_cache_size"] == 0
    assert captured["max_cached_statement_lifetime"] == 0


async def test_pooled_knob_keeps_the_direct_roles_cache_on_a_split_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A split DSN keeps the statement cache on the direct-DSN roles.

    ``TASKQ_PG_DSN_DIRECT`` names an endpoint that bypasses the pooler, so
    the per-slot pool (and the dispatcher/heartbeat pools) sit on a
    connection where a prepared statement cannot be remapped away. Stripping
    their cache would re-pay Parse/Describe on every statement of the write
    hot loop for no safety gain; the pooled role is the one the declaration
    protects.
    """
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_STATEMENT_CACHE_SIZE", "1024")
    monkeypatch.setenv("TASKQ_MAX_CACHED_STATEMENT_LIFETIME", "7200")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://taskq:taskq@localhost:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://taskq:taskq@bouncer:6432/taskq")
    settings = WorkerSettings.load(read_dotfiles=False)

    captured: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> asyncpg.Pool:
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)

    pool = await _slot_pool_factory(settings, None)()

    assert pool is not None
    assert captured["statement_cache_size"] == 32
    assert captured["max_cached_statement_lifetime"] == 7200
    # The pooled role is where the declaration bites.
    pooled_stmt = statement_cache_kwargs(settings, direct_role=False)
    assert pooled_stmt["statement_cache_size"] == 0
    assert pooled_stmt["max_cached_statement_lifetime"] == 0


# ── pooler topology (§TASKQ_PG_IS_POOLED per role) ─────────────────────


def _settings(**overrides: str) -> WorkerSettings:
    data = {"TASKQ_PG_DSN": "postgresql://u:p@h:5432/db"}
    data.update(overrides)
    return WorkerSettings.load_from_dict(data)


def test_a_direct_deployment_reaches_no_pooler() -> None:
    """Without the declaration every role is a direct connection."""
    settings = _settings()
    assert role_reaches_pooler(settings, direct_role=True) is False
    assert role_reaches_pooler(settings, direct_role=False) is False


def test_a_shared_pooled_dsn_puts_every_role_behind_the_pooler() -> None:
    """One DSN declared pooled: there is no direct endpoint, so every role
    reaches the pooler and every cache is off."""
    settings = _settings(TASKQ_PG_IS_POOLED="true")
    assert role_reaches_pooler(settings, direct_role=True) is True
    assert role_reaches_pooler(settings, direct_role=False) is True
    assert statement_cache_kwargs(settings, direct_role=True)["statement_cache_size"] == 0


def test_a_split_dsn_keeps_the_direct_roles_cache() -> None:
    """``TASKQ_PG_DSN_DIRECT`` names an endpoint that bypasses the pooler.

    Stripping the cache there would re-pay Parse/Describe on every statement
    of the write hot loop for no safety gain - a prepared statement cannot be
    remapped away on a connection that terminates at Postgres.
    """
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_DIRECT="postgresql://u:p@direct:5432/db",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer:6432/db",
    )
    assert role_reaches_pooler(settings, direct_role=True) is False
    assert role_reaches_pooler(settings, direct_role=False) is True
    assert statement_cache_kwargs(settings, direct_role=True)["statement_cache_size"] == 512
    assert statement_cache_kwargs(settings, direct_role=False)["statement_cache_size"] == 0


def test_identical_role_endpoints_are_not_a_split() -> None:
    """Two role variables naming one endpoint keep the pooler classification.

    An operator templating the same PgBouncer URL into both variables has
    declared a pooled deployment, not a split. Reading the fields' presence as
    a split handed the direct roles a 512-entry statement cache and a session
    ``plan_cache_mode`` pin across a pooler that remaps server connections -
    the exact breakage ``TASKQ_PG_IS_POOLED`` exists to prevent. Host case and
    a defaulted port are not a difference.
    """
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_DIRECT="postgresql://u:p@bouncer:6432/db",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@BOUNCER:6432/db",
    )
    assert settings.has_separate_direct_dsn is False
    assert role_reaches_pooler(settings, direct_role=True) is True
    assert role_reaches_pooler(settings, direct_role=False) is True
    assert statement_cache_kwargs(settings, direct_role=True)["statement_cache_size"] == 0


@pytest.mark.parametrize(
    "direct_dsn",
    [
        "postgresql://u:p@bouncer:6432?dbname=db",
        "postgresql://u:p@bouncer:6432?database=db",
    ],
    ids=["query-dbname", "query-database"],
)
def test_equivalent_query_parameter_endpoints_are_not_a_split(direct_dsn: str) -> None:
    """Authority and query spellings of one endpoint keep pooler safeguards.

    asyncpg accepts ``dbname``/``database`` as DSN query parameters. Treating
    those valid spellings as a direct split enables a prepared-statement cache
    and the dispatcher's session plan pin on the very PgBouncer endpoint the
    pooled role uses. A ``?port=`` parameter is deliberately NOT in this list:
    asyncpg ignores it when the authority carries a host, so it does not name
    the dialled endpoint (see tests/test_trust_boundary_dsn_and_sweep.py).
    """
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_DIRECT=direct_dsn,
        TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer:6432/db",
    )

    assert settings.has_separate_direct_dsn is False
    assert role_reaches_pooler(settings, direct_role=True) is True
    assert statement_cache_kwargs(settings, direct_role=True)["statement_cache_size"] == 0


def test_an_unparseable_role_dsn_fails_closed_toward_the_pooler() -> None:
    """Ambiguity is resolved as "same endpoint", never as a split.

    A DSN the endpoint parser cannot read cannot prove it bypasses the
    pooler, and the cost of guessing wrong in that direction is a cache and a
    session GUC on a remapping connection.
    """
    assert same_pg_endpoint("not-a-dsn", "postgresql://u:p@bouncer:6432/db") is True
    assert same_pg_endpoint("postgresql://u:p@direct/db", "postgresql://u:p@direct/db") is True
    assert (
        same_pg_endpoint(
            "postgresql://u:p@%62ouncer:6432/%64b",
            "postgresql://u:p@bouncer:6432/db",
        )
        is True
    ), "asyncpg unquotes the host/database before dialing; equality must match it"
    assert (
        same_pg_endpoint("postgresql://u:p@direct:5433/db", "postgresql://u:p@direct/db") is False
    )
    assert (
        same_pg_endpoint(
            "postgresql://u:p@bouncer-a,bouncer-b/db",
            "postgresql://u:p@bouncer-b,bouncer-a/db",
        )
        is True
    ), "multi-host DSNs are ambiguous and must not prove a direct split"


def test_loopback_aliases_are_not_a_split() -> None:
    """``localhost`` and ``127.0.0.1`` are the same endpoint, not a direct split."""
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_DIRECT="postgresql://u:p@localhost:6432/db",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@127.0.0.1:6432/db",
    )

    assert settings.has_separate_direct_dsn is False
    assert role_reaches_pooler(settings, direct_role=True) is True
    assert statement_cache_kwargs(settings, direct_role=True)["statement_cache_size"] == 0


def test_database_case_is_a_real_endpoint_difference() -> None:
    """Only the host folds case; a database name is case-sensitive.

    The published split rule (``docs/guides/configuration.md``,
    ``TASKQ_PG_DSN_DIRECT``) states both halves, and the host half is pinned
    above by ``test_identical_role_endpoints_are_not_a_split``. Folding the
    database too would report two different databases as one endpoint, which
    is the direction that hands the direct roles a statement cache and a
    session GUC across a pooler that remaps server connections.
    """
    assert (
        same_pg_endpoint(
            "postgresql://u:p@bouncer:6432/db",
            "postgresql://u:p@bouncer:6432/DB",
        )
        is False
    ), "database names are case-sensitive in PostgreSQL; the host comparison is not"
    assert (
        same_pg_endpoint(
            "postgresql://u:p@bouncer:6432/%64b",
            "postgresql://u:p@bouncer:6432/DB",
        )
        is False
    ), "percent-decoding the database must not fold its case either"


async def test_explicit_identical_endpoints_disable_the_dispatcher_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``build_worker_connections`` classifies explicit endpoints by identity.

    The explicit-argument path must ask the same question the settings path
    does: equal endpoints mean the "direct" role still rides the pooler, so
    the dispatcher pool gets no cache and no ``DispatchConnection``.
    """
    from taskq.auth import PgCredential, build_worker_connections

    class _Provider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="taskq")

    captured: dict[str, object] = {}

    async def _fake_create_pool(**kwargs: object) -> object:
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    settings = _settings(TASKQ_PG_IS_POOLED="true")
    connections = build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: the structural provider protocol is the seam under test.
        pg_dsn_direct="postgresql://u:p@bouncer:6432/db",
        pg_dsn_pooled="postgresql://u:p@bouncer:6432/db",
    )
    assert connections.dispatcher_pool_factory is not None
    await connections.dispatcher_pool_factory()

    assert captured["statement_cache_size"] == 0, (
        "the dispatcher pool kept a prepared-statement cache on an endpoint "
        "that does not differ from the pooled one"
    )
    connection_class = captured.get("connection_class")
    assert connection_class is not None
    assert getattr(connection_class, "__name__", "") != "DispatchConnection", (
        "the direct dispatcher's session plan pin was installed on a pooler"
    )


async def test_explicit_identical_endpoints_disable_the_heartbeat_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every direct-role factory honors the explicit endpoint classification.

    The dispatcher is not the only pool whose prepared statements can be
    remapped onto a different server connection: heartbeat statements are cached too.
    An explicit endpoint pair that names one pooler must therefore disable the
    heartbeat cache even when the settings object itself records a split.
    """
    from taskq.auth import PgCredential, build_worker_connections

    class _Provider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="taskq")

    captured: dict[str, object] = {}

    async def _fake_create_pool(**kwargs: object) -> object:
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_DIRECT="postgresql://u:p@direct:5432/db",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer:6432/db",
    )
    connections = build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: the structural provider protocol is the seam under test.
        pg_dsn_direct="postgresql://u:p@bouncer:6432/db",
        pg_dsn_pooled="postgresql://u:p@bouncer:6432/db",
    )
    assert connections.heartbeat_pool_factory is not None
    await connections.heartbeat_pool_factory()

    assert captured["statement_cache_size"] == 0
    assert captured["max_cached_statement_lifetime"] == 0


async def test_explicit_pooled_only_identical_endpoint_disables_direct_caches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pooled-only override is classified against the direct DSN actually built.

    The settings pair may describe a split, but the override can collapse the
    two roles onto one pooler. Comparing only the settings pair would install
    the direct dispatcher's cache and session plan pin on that pooler.
    """
    from taskq.auth import PgCredential, build_worker_connections

    class _Provider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="taskq")

    captured: dict[str, object] = {}

    async def _fake_create_pool(**kwargs: object) -> object:
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_DIRECT="postgresql://u:p@bouncer:6432/db",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@direct:5432/db",
    )
    connections = build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: the structural provider protocol is the seam under test.
        pg_dsn_pooled="postgresql://u:p@bouncer:6432/db",
    )
    assert connections.dispatcher_pool_factory is not None
    await connections.dispatcher_pool_factory()

    assert captured["statement_cache_size"] == 0
    connection_class = captured.get("connection_class")
    assert connection_class is not None
    assert getattr(connection_class, "__name__", "") != "DispatchConnection"


async def test_provider_pool_rebuild_starts_a_new_first_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A replacement pool's warm/growth opens are not reconnect telemetry.

    Provider factories are re-invoked for credential reloads. Each build needs
    its own init-hook generation counter; reusing the boot hook would report
    the replacement pool's very first physical connection as a reconnect.
    """
    from taskq.auth import PgCredential, build_worker_connections

    class _Provider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="taskq")

    init_hooks: list[object] = []

    async def _fake_create_pool(**kwargs: object) -> object:
        init_hooks.append(kwargs["init"])
        return MagicMock()

    counted: list[str] = []
    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    monkeypatch.setattr("taskq.obs.record_pool_reconnect", counted.append)
    settings = _settings(TASKQ_DISPATCHER_POOL_SIZE="1")
    connections = build_worker_connections(settings, pg_provider=_Provider())  # type: ignore[arg-type]
    factory = connections.dispatcher_pool_factory
    assert factory is not None

    await factory()
    await factory()

    async def _execute(*_args: object) -> str:
        return "OK"

    assert len(init_hooks) == 2
    for hook in init_hooks:
        await hook(_supported_conn(execute=_execute))  # type: ignore[operator]
    assert counted == []


def test_a_pooled_only_override_still_leaves_the_base_dsn_direct() -> None:
    """A split can name only the pooler; the base DSN remains the direct role."""
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer:6432/db",
    )

    assert role_reaches_pooler(settings, direct_role=True) is False
    assert role_reaches_pooler(settings, direct_role=False) is True
    assert statement_cache_kwargs(settings, direct_role=True)["statement_cache_size"] == 512
    assert statement_cache_kwargs(settings, direct_role=False)["statement_cache_size"] == 0


def test_pooler_prepared_statements_keep_the_tuned_cache() -> None:
    """PgBouncer >= 1.21 with ``max_prepared_statements`` keeps the cache.

    The operator has declared that a prepared statement survives the pooler's
    server-connection remap, so the pooler-facing roles keep the tuned pair
    instead of the forced 0/0.
    """
    settings = _settings(TASKQ_PG_IS_POOLED="true", TASKQ_PG_POOLER_PREPARED_STATEMENTS="true")
    kwargs = statement_cache_kwargs(settings, direct_role=False)
    assert kwargs["statement_cache_size"] == 512
    assert kwargs["max_cached_statement_lifetime"] == 3600


def test_max_cacheable_statement_size_follows_the_operator() -> None:
    """The cacheable cap is a knob, not a constant baked into the resolver."""
    settings = _settings(TASKQ_MAX_CACHEABLE_STATEMENT_SIZE="65536")
    assert (
        statement_cache_kwargs(settings, direct_role=True)["max_cacheable_statement_size"] == 65536
    )


# ── pool floor resolution (TASKQ_POOL_MIN_SIZE) ────────────────────────


def test_auto_floor_pins_nothing_for_a_provider_backed_pool() -> None:
    """'auto' + a credential provider → 0 (#1323).

    asyncpg 0.32 exempts the floor from ``max_inactive_connection_lifetime``,
    so a pinned connection never expires and never re-authenticates with a
    freshly fetched credential.
    """
    assert resolve_pool_min_size(POOL_MIN_SIZE_AUTO, provider_backed=True) == 0


def test_auto_floor_keeps_one_connection_warm_for_a_static_pool() -> None:
    """'auto' + a static DSN → 1, so a quiet pool does not drain to zero."""
    assert resolve_pool_min_size(POOL_MIN_SIZE_AUTO, provider_backed=False) == 1


def test_a_configured_floor_is_honoured_for_a_static_pool() -> None:
    assert resolve_pool_min_size("3", provider_backed=False) == 3
    assert resolve_pool_min_size(0, provider_backed=False) == 0


def test_a_provider_backed_pool_refuses_a_pinned_floor() -> None:
    """A maintained provider connection cannot rotate onto a fresh credential."""
    with pytest.raises(ValueError, match="credential provider"):
        resolve_pool_min_size("1", provider_backed=True)


def test_a_malformed_floor_is_refused() -> None:
    """A junk value names the setting rather than reaching asyncpg."""
    for raw in ("-1", "two", "1.5", ""):
        with pytest.raises(ValueError, match="TASKQ_POOL_MIN_SIZE"):
            resolve_pool_min_size(raw, provider_backed=False)


def test_the_settings_loader_refuses_a_malformed_floor() -> None:
    """The same value is refused at settings load, where the operator is."""
    from dotenvmodel import ConstraintViolationError

    with pytest.raises(ConstraintViolationError, match="non-negative integer"):
        _settings(TASKQ_POOL_MIN_SIZE="-2")


# ── pool lifecycle kwargs ──────────────────────────────────────────────


def test_pool_lifecycle_kwargs_carry_the_configured_limits() -> None:
    settings = _settings(
        TASKQ_POOL_MAX_QUERIES="1234",
        TASKQ_PG_CONNECT_TIMEOUT="3.5",
        TASKQ_POOL_MAX_INACTIVE_LIFETIME="100.0",
    )
    kwargs = pool_lifecycle_kwargs(settings)
    assert kwargs["max_queries"] == 1234
    assert kwargs["timeout"] == 3.5
    lifetime = kwargs["max_inactive_connection_lifetime"]
    assert 75.0 <= lifetime <= 125.0


def test_pool_lifecycle_kwargs_jitter_each_build() -> None:
    """Two pools built from one settings instance do not share a draw.

    That is the point of the jitter: a fleet booted together must not recycle
    every warmed connection on the same tick.
    """
    settings = _settings(TASKQ_POOL_MAX_INACTIVE_LIFETIME="1000.0")
    lifetimes = {
        pool_lifecycle_kwargs(settings)["max_inactive_connection_lifetime"] for _ in range(8)
    }
    assert len(lifetimes) > 1
    assert all(750.0 <= value <= 1250.0 for value in lifetimes)


def test_pool_lifecycle_kwargs_leave_a_disabled_lifetime_alone() -> None:
    """``0`` disables recycling; there is no instant to spread."""
    settings = _settings(TASKQ_POOL_MAX_INACTIVE_LIFETIME="0")
    assert pool_lifecycle_kwargs(settings)["max_inactive_connection_lifetime"] == 0


# ── per-connection pool init hook ──────────────────────────────────────


def _supported_conn(**extra: object) -> SimpleNamespace:
    """A duck-typed connection the pool init hook's PG floor probe accepts.

    The hook now enforces TaskQ's PG floor on every physical connection
    (``get_server_version`` is the zero-RTT metadata read); the stand-ins here
    answer it with a current server so the socket/inner-hook behaviour under
    test is isolated from the version question.
    """
    return SimpleNamespace(
        get_server_version=lambda: SimpleNamespace(major=18, minor=0, micro=6),
        **extra,
    )


async def test_pool_connection_init_applies_keepalive_and_the_inner_hook() -> None:
    """Both halves run, keepalive first: the socket policy, then the
    application's own per-connection setup."""
    order: list[str] = []

    async def inner(conn: object) -> None:
        order.append("inner")

    socket_mock = MagicMock()
    transport = MagicMock()
    transport.get_extra_info.return_value = socket_mock
    hook = pool_connection_init(label="test", keepalive=True, inner=inner)
    await hook(_supported_conn(_transport=transport))  # type: ignore[arg-type]  # Why: the hook's contract is the duck-typed connection surface.
    assert order == ["inner"]
    assert socket_mock.setsockopt.called


async def test_pool_connection_init_skips_keepalive_when_disabled() -> None:
    hook = pool_connection_init(label="test", keepalive=False)
    socket_mock = MagicMock()
    transport = MagicMock()
    transport.get_extra_info.return_value = socket_mock
    await hook(_supported_conn(_transport=transport))  # type: ignore[arg-type]  # Why: see above.
    assert not socket_mock.setsockopt.called


async def test_keepalive_uses_milliseconds_on_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Windows TCP_KEEPIDLE/TCP_KEEPINTVL are milliseconds, not seconds."""
    monkeypatch.setattr("taskq.connections.sys.platform", "win32")
    # Patch TaskQ's socket API binding, not the process-global stdlib module:
    # the suite's hygiene gate forbids leaking these constants into other tests.
    monkeypatch.setattr(
        "taskq.connections.socket",
        SimpleNamespace(
            SOL_SOCKET=socket.SOL_SOCKET,
            SO_KEEPALIVE=socket.SO_KEEPALIVE,
            IPPROTO_TCP=socket.IPPROTO_TCP,
            TCP_KEEPIDLE=1,
            TCP_KEEPINTVL=2,
            TCP_KEEPCNT=3,
        ),
    )
    socket_mock = MagicMock()
    transport = MagicMock()
    transport.get_extra_info.return_value = socket_mock

    applied = keepalive_conn(SimpleNamespace(_transport=transport), label="windows")  # type: ignore[arg-type]

    assert applied
    socket_mock.setsockopt.assert_any_call(socket.IPPROTO_TCP, 1, 30_000)
    socket_mock.setsockopt.assert_any_call(socket.IPPROTO_TCP, 2, 5_000)


async def test_pool_connection_init_counts_only_reconnects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first generation is not a reconnect; every later open is."""
    counted: list[str] = []
    monkeypatch.setattr("taskq.obs.record_pool_reconnect", counted.append)

    hook = pool_connection_init(
        label="dispatcher",
        keepalive=False,
        reconnect_role="dispatcher",
        first_generation_connections=2,
    )
    conn = _supported_conn(_transport=None)
    for _ in range(5):
        await hook(conn)  # type: ignore[arg-type]  # Why: see above.

    assert counted == ["dispatcher", "dispatcher", "dispatcher"]


async def test_pool_connection_init_accepts_the_deprecated_warm_connections_spelling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An embedder-built pool's old keyword keeps working (with a warning).

    ``pool_connection_init`` is a published hook for caller-built pools; the
    parameter was renamed to say what the count now means, so the old spelling
    must resolve rather than raise.
    """
    counted: list[str] = []
    monkeypatch.setattr("taskq.obs.record_pool_reconnect", counted.append)

    with pytest.warns(DeprecationWarning, match="first_generation_connections"):
        hook = pool_connection_init(
            label="dispatcher",
            keepalive=False,
            reconnect_role="dispatcher",
            warm_connections=2,
        )
    conn = _supported_conn(_transport=None)
    for _ in range(3):
        await hook(conn)  # type: ignore[arg-type]  # Why: duck-typed connection surface.

    assert counted == ["dispatcher"]


async def test_pool_connection_init_trusts_metadata_on_a_direct_pool() -> None:
    """A direct pool's floor check is the zero-RTT startup read."""
    calls: list[str] = []

    def _get_server_version() -> SimpleNamespace:
        calls.append("metadata")
        return SimpleNamespace(major=18, minor=0, micro=6)

    async def _fetchval(
        sql: str, *args: object
    ) -> int:  # pragma: no cover - a direct pool must not ask
        calls.append("sql")
        return 180006

    hook = pool_connection_init(label="direct", keepalive=False)
    await hook(  # type: ignore[arg-type]  # Why: duck-typed connection surface.
        SimpleNamespace(get_server_version=_get_server_version, fetchval=_fetchval)
    )
    assert calls == ["metadata"]


async def test_pool_connection_init_asks_the_server_behind_a_pooler() -> None:
    """A pooler answers the startup packet, so the floor check costs one SQL RTT."""
    calls: list[str] = []

    def _get_server_version() -> SimpleNamespace:  # pragma: no cover - must not be trusted
        calls.append("metadata")
        return SimpleNamespace(major=15, minor=0, micro=0)

    async def _fetchval(sql: str, *args: object) -> int:
        calls.append("sql")
        return 180006

    hook = pool_connection_init(label="pooled", keepalive=False, pooler=True)
    await hook(  # type: ignore[arg-type]  # Why: duck-typed connection surface.
        SimpleNamespace(get_server_version=_get_server_version, fetchval=_fetchval)
    )
    assert calls == ["sql"]


async def test_pool_connection_init_bounds_a_black_holed_pooler_probe() -> None:
    """The per-connection SQL probe must not outlive its own deadline.

    asyncpg invokes pool ``init`` after its connect-timeout scope. A pooler
    that accepts the handshake and then never answers the version query must
    not wedge startup or a replacement connection forever.
    """
    probe_started = asyncio.Event()

    async def _fetchval(sql: str, *args: object) -> int:
        probe_started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    conn = SimpleNamespace(
        get_server_version=lambda: None,
        fetchval=_fetchval,
        terminate=MagicMock(),
    )
    hook = pool_connection_init(label="pooled", keepalive=False, pooler=True, probe_timeout=0.05)
    with pytest.raises(TimeoutError):
        await hook(conn)  # type: ignore[arg-type]
    conn.terminate.assert_called_once_with()


async def test_pool_connection_init_refuses_a_below_floor_physical_connection() -> None:
    """Every physical connection is checked, not just the pool's first probe."""

    async def _fetchval(sql: str, *args: object) -> int:
        return 170000

    hook = pool_connection_init(label="pooled", keepalive=False, pooler=True)
    with pytest.raises(UnsupportedPostgresVersionError):
        await hook(  # type: ignore[arg-type]  # Why: duck-typed connection surface.
            SimpleNamespace(get_server_version=lambda: None, fetchval=_fetchval)
        )


# ── pool sizing (asyncpg 0.32 init_size / maintained min_size) ────────


def test_pool_size_kwargs_warm_the_pool_without_a_floor() -> None:
    """The sizing seam: ``init_size`` warms, ``min_size`` defaults to 0.

    asyncpg 0.32 turned ``min_size`` into a floor it maintains: those
    connections are replaced in the background and are exempt from
    ``max_inactive_connection_lifetime``. A non-zero floor would pin
    connections forever and stop credential refresh, so the default is 0
    and a caller raises it only through the resolved TASKQ_POOL_MIN_SIZE.
    """
    assert pool_size_kwargs(3, 9) == {"init_size": 3, "min_size": 0, "max_size": 9}
    assert pool_size_kwargs(3, 9, min_size=1) == {"init_size": 3, "min_size": 1, "max_size": 9}
    # A configured floor above the warm-up count raises the warm-up to meet
    # it: asyncpg requires init_size >= min_size, and "never below N" is what
    # the operator asked for.
    assert pool_size_kwargs(1, 9, min_size=3) == {"init_size": 3, "min_size": 3, "max_size": 9}


def test_a_floor_above_the_pool_ceiling_is_refused_by_name() -> None:
    """A mis-sized TASKQ_POOL_MIN_SIZE names the setting, not asyncpg's bare
    "min_size is greater than max_size" (which names neither knob nor pool)."""
    with pytest.raises(ValueError, match="TASKQ_POOL_MIN_SIZE"):
        pool_size_kwargs(1, 2, min_size=3)


async def test_dsn_built_pool_passes_the_pool_sizing_kwargs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The slot pool (a representative TaskQ-built pool) forwards the sizing seam."""
    captured: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> asyncpg.Pool:
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    settings = make_integration_settings(
        "postgresql://taskq:taskq@localhost:5432/taskq", MAX_CONCURRENCY="4"
    )

    await _slot_pool_factory(settings, None)()

    assert captured["init_size"] == 5
    # 'auto' on a static-DSN pool: one warm connection kept as a floor, so a
    # quiet worker does not drain the pool to zero between bursts.
    assert captured["min_size"] == 1
    assert captured["max_size"] == 5


# ── direct TLS vs the DSN, at load time ────────────────────────────────


def test_settings_loading_refuses_direct_tls_on_a_bare_dsn() -> None:
    """``TASKQ_PG_DIRECT_TLS`` + a DSN with no sslmode fails at load.

    Every connection builder validates the flag against the DSN it is
    handed, and the settings load now does the same for the DSNs the
    process will dial - so a worker refuses to boot instead of splitting
    between a pool that silently negotiated STARTTLS and an
    ``isolate_self`` that raised. The verdict arrives as a
    ``ValidationError`` (dotenvmodel's uniform error type, so
    ``DotEnvModelError`` callers and multi-invariant aggregation both work),
    not as the builder's bare ``ValueError``.
    """
    with pytest.raises(ValidationError, match="TASKQ_PG_DIRECT_TLS"):
        _settings(TASKQ_PG_DIRECT_TLS="true")
    with pytest.raises(ValidationError, match="TASKQ_PG_DIRECT_TLS"):
        _settings(
            TASKQ_PG_DIRECT_TLS="true", TASKQ_PG_DSN="postgresql://u:p@h:5432/db?sslmode=disable"
        )


def test_settings_loading_accepts_direct_tls_on_a_verifying_dsn() -> None:
    settings = _settings(
        TASKQ_PG_DIRECT_TLS="true", TASKQ_PG_DSN="postgresql://u:p@h:5432/db?sslmode=verify-full"
    )
    assert settings.pg_direct_tls is True


def test_settings_loading_accepts_a_complete_role_pair_without_a_base_dsn() -> None:
    """Explicit role endpoints must not be validated against the unused default DSN."""
    settings = _settings(
        TASKQ_PG_DIRECT_TLS="true",
        # Deliberately unusable for direct TLS: the explicit role pair is
        # complete, so this unused base endpoint must not be validated.
        TASKQ_PG_DSN="postgresql://u:p@unused:5432/db",
        TASKQ_PG_DSN_DIRECT="postgresql://u:p@direct:5432/db?sslmode=require",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer:6432/db?sslmode=verify-full",
    )

    assert str(settings.resolved_pg_dsn_direct).endswith("sslmode=require")
    assert str(settings.resolved_pg_dsn_pooled).endswith("sslmode=verify-full")


def test_settings_loading_validates_each_role_dsn() -> None:
    """A split topology is checked on both endpoints, not only ``pg_dsn``."""
    with pytest.raises(ValidationError, match="TASKQ_PG_DIRECT_TLS"):
        _settings(
            TASKQ_PG_DIRECT_TLS="true",
            TASKQ_PG_DSN="postgresql://u:p@h:5432/db?sslmode=require",
            TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer:6432/db",
        )


def test_settings_loading_aggregates_direct_tls_conflicts() -> None:
    """Two invalid role endpoints use dotenvmodel's aggregate error type."""
    from dotenvmodel import MultipleValidationErrors

    with pytest.raises(MultipleValidationErrors) as refusal:
        _settings(
            TASKQ_PG_DIRECT_TLS="true",
            TASKQ_PG_DSN_DIRECT="postgresql://u:p@direct:5432/db",
            TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer:6432/db",
        )

    assert len(refusal.value.errors) == 2
    assert {error.field_name for error in refusal.value.errors} == {"pg_direct_tls"}
    assert all(error.env_var_name == "TASKQ_PG_DIRECT_TLS" for error in refusal.value.errors)


# ── PostgreSQL direct TLS ──────────────────────────────────────────────


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://u:p@h/db?sslmode=disable",
        "postgresql://u:p@h/db?sslmode=prefer",
        "postgresql://u:p@h/db?sslmode=allow",
        "postgresql://u:p@h/db",
    ],
)
def test_direct_tls_rejects_a_starttls_dsn(dsn: str) -> None:
    """Enabled direct TLS on a DSN that negotiates STARTTLS (or none) fails
    fast, naming the variable and the remedy - never a silent downgrade."""
    with pytest.raises(ValueError, match="TASKQ_PG_DIRECT_TLS"):
        direct_tls_kwargs(True, dsn=dsn)


@pytest.mark.parametrize("sslmode", ["require", "verify-ca", "verify-full"])
def test_direct_tls_accepts_a_tls_dsn(sslmode: str) -> None:
    assert direct_tls_kwargs(True, dsn=f"postgresql://u:p@h/db?sslmode={sslmode}") == {
        "direct_tls": True
    }


def test_direct_tls_disabled_adds_no_kwarg() -> None:
    """Disabled adds no keyword at all, so duck-typed create_pool/connect
    doubles never have to accept the parameter."""
    assert direct_tls_kwargs(False, dsn="postgresql://u:p@h/db?sslmode=disable") == {}


@pytest.mark.parametrize(
    ("sslmodes", "accepted"),
    [(("disable", "require"), True), (("require", "disable"), False)],
    ids=["last-mode-enables-tls", "last-mode-disables-tls"],
)
def test_direct_tls_matches_asyncpg_last_sslmode_precedence(
    sslmodes: tuple[str, ...], accepted: bool
) -> None:
    """asyncpg resolves repeated DSN keys by their last value; the guard agrees."""
    dsn = "postgresql://u:p@h/db?" + "&".join(f"sslmode={mode}" for mode in sslmodes)
    if accepted:
        assert direct_tls_kwargs(True, dsn=dsn) == {"direct_tls": True}
    else:
        with pytest.raises(ValueError, match="sslmode=disable"):
            direct_tls_kwargs(True, dsn=dsn)


async def test_open_dedicated_conn_forwards_direct_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shared worker dedicated-connection opener carries the TLS mode to asyncpg."""
    captured: dict[str, Any] = {}

    async def _fake_connect(*args: Any, **kwargs: Any) -> asyncpg.Connection:
        captured["args"] = args
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Connection)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "connect", _fake_connect)

    await open_dedicated_conn(
        "postgresql://u:p@h/db?sslmode=require",
        label="unit",
        apply_keepalive=False,
        direct_tls=True,
    )

    assert captured["direct_tls"] is True


async def test_dsn_built_pool_forwards_direct_tls_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_PG_DIRECT_TLS reaches the real pool-construction site's kwargs."""
    captured: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> asyncpg.Pool:
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    settings = make_integration_settings(
        "postgresql://taskq:taskq@localhost:5432/taskq?sslmode=require", PG_DIRECT_TLS="true"
    )

    await _slot_pool_factory(settings, None)()

    assert captured["direct_tls"] is True


async def test_dsn_built_pool_omits_direct_tls_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    async def _fake_create_pool(**kwargs: Any) -> asyncpg.Pool:
        captured.update(kwargs)
        return MagicMock(spec=asyncpg.Pool)  # type: ignore[return-value]

    monkeypatch.setattr(asyncpg, "create_pool", _fake_create_pool)
    settings = make_integration_settings("postgresql://taskq:taskq@localhost:5432/taskq")

    await _slot_pool_factory(settings, None)()

    assert "direct_tls" not in captured


# ── statement-cache settings wiring ────────────────────────────────────


def test_statement_cache_kwargs_fallback_without_settings() -> None:
    """No settings in scope → the module constants.

    Call sites without a settings instance (the testing fixtures) keep the
    documented defaults; the resolver's fallback must agree with them.
    """
    assert statement_cache_kwargs() == {
        "statement_cache_size": DEFAULT_STATEMENT_CACHE_SIZE,
        "max_cached_statement_lifetime": DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        "max_cacheable_statement_size": DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    }


def test_statement_cache_kwargs_unconfigured_settings_yield_constants() -> None:
    """Settings loaded without the env vars set resolve to the same pair -
    the settings defaults are wired to the constants, not re-hardcoded."""
    settings = TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq"})
    assert statement_cache_kwargs(settings) == statement_cache_kwargs()


async def test_statement_cache_kwargs_env_round_trip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """env var → TaskQSettings field → pool kwarg dict.

    The settings-aware resolution path: an operator setting the env vars
    changes what a settings-consuming pool builder passes to create_pool,
    without any code change. (TaskQSettings.load - not load_from_dict -
    so the process environment is actually read; read_dotfiles=False
    keeps the test hermetic against a developer's .env.)
    """
    monkeypatch.setenv("TASKQ_STATEMENT_CACHE_SIZE", "1024")
    monkeypatch.setenv("TASKQ_MAX_CACHED_STATEMENT_LIFETIME", "7200")
    settings = TaskQSettings.load(read_dotfiles=False)

    # statement_cache_kwargs is the splat a settings-aware builder
    # forwards: asyncpg.create_pool(dsn, **statement_cache_kwargs(settings))
    assert statement_cache_kwargs(settings) == {
        "statement_cache_size": 1024,
        "max_cached_statement_lifetime": 7200,
        "max_cacheable_statement_size": DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    }


# ── Enqueue lock budgets vs the pool's per-query bound ────────────────


def test_bounded_lock_budget_stands_when_the_pool_has_no_bound() -> None:
    """A caller-owned pool carries no client-side bound TaskQ can know -
    the budget must stand as configured, never clamped against a guess."""
    assert bounded_lock_budget_ms(5000.0, None) == 5000.0


def test_bounded_lock_budget_stands_for_an_unbounded_budget() -> None:
    """A non-positive budget is the operator asking for an unbounded
    server-side wait (the lock_timeout GUC convention) - the clamp never
    invents a bound for it."""
    assert bounded_lock_budget_ms(0.0, 5.0) == 0.0
    assert bounded_lock_budget_ms(-1.0, 5.0) == -1.0


def test_bounded_lock_budget_clamps_to_the_share_of_the_bound() -> None:
    """The delivered budget fits inside the connection's per-query bound
    with the share of headroom the refusal needs to unwind first - so the
    server-side lock_timeout (typed error) fires before the client-side
    timer (bare TimeoutError)."""
    assert bounded_lock_budget_ms(5000.0, 5.0) == 4000.0
    # Under the bound already: unchanged.
    assert bounded_lock_budget_ms(1000.0, 5.0) == 1000.0


def test_lock_budget_command_timeout_floor_at_the_shipped_defaults() -> None:
    """At the shipped defaults the pool bound IS the floor - a deployment
    that sets nothing keeps the pre-knob 5 s bound exactly."""
    assert lock_budget_command_timeout_secs([(5000.0, 5000.0)] * 3, floor_secs=5.0) == 5.0


def test_lock_budget_command_timeout_follows_a_widened_budget() -> None:
    """A budget widened past its shipped default re-derives the bound so
    the budget occupies the same share of it - the widening is delivered
    end to end instead of being silently clamped back to the floor."""
    bound = lock_budget_command_timeout_secs(
        [(5000.0, 5000.0), (30000.0, 5000.0), (0.0, 5000.0)], floor_secs=5.0
    )
    assert bound == 30000.0 / 1000.0 / 0.8 == 37.5
    # ... and the clamp then delivers the widened budget in full.
    assert bounded_lock_budget_ms(30000.0, bound) == 30000.0
    # A sibling left at its default now fits the larger bound unclamped.
    assert bounded_lock_budget_ms(5000.0, bound) == 5000.0


def test_lock_budget_command_timeout_ignores_narrowed_and_unbounded_budgets() -> None:
    """Narrowing a budget, or setting 0 (unbounded server-side wait),
    never moves the pool bound: the floor already delivers the narrowed
    value's clamped share, and an unbounded wait cannot fit inside any
    finite bound."""
    assert (
        lock_budget_command_timeout_secs([(1000.0, 5000.0), (0.0, 5000.0)], floor_secs=5.0) == 5.0
    )


# ── Inheritable per-connection init hooks (with_connection_init) ──────
#
# The wrapper is the declaring channel for a hand-rolled connection
# factory: the hook runs on every produced connection and is exposed for
# the worker's per-slot transaction pool to inherit (the
# ``test_slot_pool.py`` integration pair pins the end-to-end contract).
# These unit pins hold the wrapper's own mechanics.


async def test_with_connection_init_applies_the_hook_to_every_produced_connection() -> None:
    """The hook runs exactly once per produced connection, on the
    connection itself - the ``setup=`` hook position, so the LOOP-scope
    connection and the slot connections carry identical setup."""
    applied: list[Any] = []

    async def init(conn: Any) -> None:
        applied.append(conn)

    factory = with_connection_init(_fake_conn_factory, init)

    first, second = await factory(), await factory()

    assert applied == [first, second]


async def test_with_connection_init_declares_the_hook_for_the_worker_to_read() -> None:
    """The wrapped factory exposes the very callable it applies - the
    worker installs THAT hook as the slot pool's ``init``, never a copy
    or a wrapper, so what the registered connection got is what slot
    connections get."""

    async def init(conn: Any) -> None: ...

    factory = with_connection_init(_fake_conn_factory, init)

    assert connection_init_hook(factory) is init


def test_unwrapped_factories_declare_no_init_hook() -> None:
    """A bare factory (or anything else) exposes nothing - the read must
    be a clean None, never a guess, so the worker warns instead of
    inventing a hook."""
    assert connection_init_hook(_fake_conn_factory) is None
    assert connection_init_hook(object()) is None
    assert connection_init_hook(None) is None


async def test_with_connection_init_closes_the_connection_when_the_hook_fails() -> None:
    """A failed hook means no usable connection: the produced connection
    is closed (bounded, never raising over the hook's own error) before
    the error propagates - asyncpg's own hook contract, so a boot-time
    codec failure fails boot without leaking the connection."""
    produced = MagicMock(spec=asyncpg.Connection)

    async def factory() -> Any:
        return produced

    async def init(conn: Any) -> None:
        raise ValueError("codec registration failed")

    wrapped = with_connection_init(factory, init)

    with pytest.raises(ValueError, match="codec registration failed"):
        await wrapped()

    assert produced.close.await_count == 1  # type: ignore[attr-defined]  # Why: MagicMock(spec=...) narrows close to an AsyncMock-shaped attribute at runtime.


# ── Dead-on-acquire retry (_with_fresh_connection_retry) ──────────────
#
# The shared guard behind every "acquire from the pool, use immediately"
# call site (the enqueue paths and the bulk-cancel drain). The full-stack
# race it exists for - a server fatal parking asyncpg's protocol before
# ``connection_lost`` lands - is pinned against a real interrupted
# Postgres in tests/test_fleet_pg_transient_failure.py, which is
# intermittent by nature; these unit pins hold the wrapper's own contract
# so the coverage does not rest on that race reproducing: when the retry
# runs, when it is refused (a write already acknowledged, the
# duplication half), and what the guard's bounded checkout does with a
# release that fails or hangs after the op's work is done (the
# release/hang half).


class _FakeConn:
    """Structural stand-in for a checked-out pool connection proxy."""

    def __init__(self) -> None:
        self.terminated = False

    def terminate(self) -> None:
        self.terminated = True

    async def close(self) -> None:
        return None


class _FakePool:
    """Fake ``asyncpg.Pool`` for the guard's checkout, modelling asyncpg's
    ``PoolConnectionHolder.release`` in miniature. The release records the
    timeout the guard passes and can be told to fail (a parked connection's
    reset raising) or to PARK: a server that never answers, the shape the
    bound exists for. A parked release under a budget raises ``TimeoutError``
    at the budget and TERMINATES the connection (asyncpg's timeout handler
    does exactly this), freeing the holder either way; with no budget it
    parks: the unbounded shape that wedged the caller's task and
    ``pool.close()`` (the hang half, reproduced live against a
    SIGSTOP-frozen backend)."""

    def __init__(
        self,
        *,
        release_exc: BaseException | None = None,
        release_park_secs: float | None = None,
    ) -> None:
        self.release_exc = release_exc
        self.release_park_secs = release_park_secs
        self.release_timeouts: list[float | None] = []
        self.releases = 0
        self.in_use = 0
        self.terminated_conns: list[_FakeConn] = []

    async def acquire(self) -> _FakeConn:
        self.in_use += 1
        return _FakeConn()

    async def release(
        self,
        conn: _FakeConn,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: the parameter models asyncpg's Pool.release(timeout=...) signature: the guard's bounded-release channel, not a cancel scope.
    ) -> None:
        self.releases += 1
        self.release_timeouts.append(timeout)
        try:
            if self.release_park_secs is not None:
                # The reset is awaited under the budget, as asyncpg awaits
                # it (compat.timeout inside holder.release).
                await asyncio.wait_for(asyncio.sleep(self.release_park_secs), timeout=timeout)
            if self.release_exc is not None:
                # A reset failure: asyncpg's except clause terminates the
                # connection and re-raises.
                conn.terminate()
                self.terminated_conns.append(conn)
                raise self.release_exc
        except TimeoutError:
            # Budget expiry: the connection is terminated and the timeout
            # re-raised; the holder is freed either way (asyncpg's
            # terminate -> _release_on_close).
            conn.terminate()
            self.terminated_conns.append(conn)
            raise
        finally:
            self.in_use -= 1


async def test_fresh_connection_retry_retries_once_on_a_poisoned_handout() -> None:
    """A first-statement ``InternalClientError`` (the dead-on-acquire
    signature) costs the caller one transparent retry: the operation body
    runs again on the fresh connection and its result is returned."""
    calls = 0

    async def op(guard: object) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise InternalClientError(
                "cannot switch to state 15; another operation (2) is in progress"
            )
        return "done"

    result = await _with_fresh_connection_retry(_FakePool(), op, operation="unit-probe")

    assert result == "done"
    assert calls == 2


async def test_fresh_connection_retry_retries_only_once() -> None:
    """A second ``InternalClientError`` is a real driver state bug, not
    this race: it propagates rather than looping on a connection the pool
    keeps poisoning."""
    calls = 0

    async def op(guard: object) -> None:
        nonlocal calls
        calls += 1
        raise InternalClientError("still poisoned")

    with pytest.raises(InternalClientError, match="still poisoned"):
        await _with_fresh_connection_retry(_FakePool(), op, operation="unit-probe")

    assert calls == 2


async def test_fresh_connection_retry_passes_other_errors_through_untried() -> None:
    """The catch is deliberately narrow: the database's own error types
    are the call site's to classify (the drain retries deadlocks itself),
    so the wrapper neither retries nor rewrites them — the one named
    exception is the migration-aftermath ``InvalidCachedStatementError``
    (pinned below), never a general widening."""
    calls = 0

    async def op(guard: object) -> None:
        nonlocal calls
        calls += 1
        raise asyncpg.DeadlockDetectedError("real deadlock")

    with pytest.raises(asyncpg.DeadlockDetectedError, match="real deadlock"):
        await _with_fresh_connection_retry(_FakePool(), op, operation="unit-probe")

    assert calls == 1


async def test_fresh_connection_retry_retries_once_on_an_invalidated_cached_statement() -> None:
    """The migration-aftermath branch: a DDL change invalidated a long-lived
    pool's prepared statement, so the next drive raises
    ``InvalidCachedStatementError``. The wrapper re-drives once (asyncpg's own
    cache clear and re-prepare own the next drive), logs it under its own
    event so an operator can tell the two recovery causes apart, and still
    refuses the retry once a write has been acknowledged."""
    calls = 0

    async def retried(guard: _RetryGuard) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise InvalidCachedStatementError("cached statement plan is invalid")
        return "done"

    with structlog.testing.capture_logs() as logs:
        result = await _with_fresh_connection_retry(_FakePool(), retried, operation="unit-probe")

    assert result == "done"
    assert calls == 2
    warnings = [e for e in logs if e.get("event") == "pool-prepared-statement-invalidated"]
    assert len(warnings) == 1
    assert warnings[0]["kind"] == "pool_prepared_statement_invalidated"
    assert warnings[0]["operation"] == "unit-probe"

    refused_calls = 0

    async def after_write(guard: _RetryGuard) -> str:
        nonlocal refused_calls
        refused_calls += 1
        guard.mark_wrote()
        raise InvalidCachedStatementError("invalidated after the write was acknowledged")

    with pytest.raises(InvalidCachedStatementError):
        await _with_fresh_connection_retry(_FakePool(), after_write, operation="enqueue")

    assert refused_calls == 1, (
        "re-driving an acknowledged write on the invalidated cache re-issues it: "
        "the no-durable-write rule applies to this branch too"
    )


async def test_fresh_connection_retry_logs_the_retry_with_the_operation_name() -> None:
    """The retry is observable: exactly one WARNING naming the operation,
    so an operator counting these can tell which call site is paying for
    a failover."""
    calls = 0

    async def op(guard: object) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise InternalClientError("poisoned")

    with structlog.testing.capture_logs() as logs:
        await _with_fresh_connection_retry(_FakePool(), op, operation="unit-probe")

    warnings = [e for e in logs if e.get("event") == "pool-conn-dead-on-acquire"]
    assert len(warnings) == 1
    assert warnings[0]["kind"] == "pool_conn_dead_on_acquire"
    assert warnings[0]["operation"] == "unit-probe"


async def test_fresh_connection_retry_refuses_the_retry_once_a_write_is_acknowledged() -> None:
    """The refusal half: an ``InternalClientError`` raised after the
    op marked its write durable (the connection died between the INSERT's
    acknowledgement and a LATER statement of the same attempt: a
    post-INSERT read, a savepoint RELEASE) must not re-run the op. The
    unguarded wrapper reads every ``InternalClientError`` as
    dead-on-acquire and re-issued the write with the same identity;
    against the enqueue table's ``uuid PRIMARY KEY`` that cannot land a
    second row; it raised ``UniqueViolationError`` for an enqueue that
    had committed and would run (observed live under old-contract
    emulation: 11 UniqueViolations in 400 jittered kills), and that
    error-for-committed-work is precisely what invites the caller's
    fresh-id retry that DOES run the job twice."""
    calls = 0

    async def op(guard: _RetryGuard) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            # The write was acknowledged (marked), then a later statement
            # hit the parked dead connection.
            guard.mark_wrote()
            raise InternalClientError("died between the INSERT's ack and the follow-up read")
        raise AssertionError("unreachable: the retry must be refused once a write is durable")

    with pytest.raises(InternalClientError, match="died between the INSERT's ack"):
        await _with_fresh_connection_retry(_FakePool(), op, operation="enqueue")

    assert calls == 1, (
        "a retry after an acknowledged write re-issues it with the same id: "
        "a UniqueViolationError for work that succeeded, and the invitation "
        "for the caller's fresh-id re-enqueue that runs the job twice"
    )


async def test_fresh_connection_retry_retry_starts_a_clean_guard() -> None:
    """The retry attempt's flag starts clear: the first attempt's
    pre-write failure (the dead-on-acquire case this wrapper exists for)
    must not poison the retry's durability accounting: the retried op
    can mark and complete normally."""
    calls = 0

    async def op(guard: _RetryGuard) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise InternalClientError("poisoned before any statement was sent")
        guard.mark_wrote()
        return "done-on-retry"

    result = await _with_fresh_connection_retry(_FakePool(), op, operation="unit-probe")

    assert result == "done-on-retry"


async def test_retry_guard_checkout_passes_the_release_bound_to_the_pool() -> None:
    """The checkout replaces the acquire context manager precisely so the
    RELEASE can carry a timeout: asyncpg's context release falls back to
    the (unbounded) acquire timeout, which parks the reset against a
    silently-dead server forever: the hang half."""

    pool = _FakePool()
    guard = _RetryGuard(pool, "unit-probe")

    async with guard.checkout() as conn:
        assert isinstance(conn, _FakeConn)

    assert pool.releases == 1
    assert pool.release_timeouts == [_POOL_RELEASE_RESET_TIMEOUT_SECS]


async def test_retry_guard_checkout_bounds_a_parked_release_and_frees_the_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hang half as a committed end-to-end pin: the live SIGSTOP
    experiment's shape (a release whose reset is sent into a server that
    never answers), driven through the guard's own checkout against a
    miniature that models what asyncpg's holder.release does at source
    level: the reset is awaited under the budget; on expiry the connection
    is TERMINATED, the holder freed, and the timeout re-raised (which the
    checkout swallows into one WARNING). The op's committed result is
    returned, and a follow-up checkout on the same pool completes
    instantly: the pool is not wedged. The unbounded shape this replaces
    parked the caller's task and ``pool.close()`` forever (live-reproduced:
    release pending past 3 s with close() wedged; the bounded channel
    raised at 2.00 s and close() completed instantly)."""
    from taskq import connections as connections_mod

    shrunk_bound = 0.2
    monkeypatch.setattr(connections_mod, "_POOL_RELEASE_RESET_TIMEOUT_SECS", shrunk_bound)
    # The parked reset would answer in 10 s (it never answers at all, the
    # park is the point); the unbounded release shape waits all of it.
    pool = _FakePool(release_park_secs=10.0)
    guard = _RetryGuard(pool, "enqueue")

    async def op() -> str:
        async with guard.checkout():
            pass  # the op's statements all acknowledged; its work is committed
        return "committed"

    # The test budget is the red result for a regression to the unbounded
    # handoff: a checkout that stops passing the bound parks for the full
    # 10 s and the test budget fires at 2 s instead of the shrunk bound.
    budget = asyncio.timeout(2.0)
    started = time.monotonic()
    with structlog.testing.capture_logs() as logs:
        async with budget:
            result = await op()
    elapsed = time.monotonic() - started

    assert result == "committed", "a parked release must not fail the op's committed work"
    assert not budget.expired(), (
        "the checkout parked past the 2 s test budget: the release bound "
        "never reached the pool: the unbounded hang shape"
    )
    assert elapsed < 1.0, (
        f"the parked release cost {elapsed:.2f}s; the bound is {shrunk_bound}s; "
        "only the budget plus epsilon should have elapsed"
    )
    assert pool.release_timeouts == [shrunk_bound], "the bound must be the one handed to release"
    assert len(pool.terminated_conns) == 1, "budget expiry must terminate the parked connection"
    assert pool.terminated_conns[0].terminated
    assert pool.in_use == 0, "the holder must be freed: a wedged holder is pool.close() stuck"
    warnings = [e for e in logs if e.get("event") == "pool-release-failed"]
    assert len(warnings) == 1, "the swallowed timeout is the operator's signal"
    assert warnings[0]["kind"] == "pool_release_failed"
    assert warnings[0]["operation"] == "enqueue"

    # The pool is not wedged: a follow-up checkout completes instantly.
    followup_guard = _RetryGuard(pool, "enqueue")
    async with asyncio.timeout(1.0):
        async with followup_guard.checkout():
            pass
    assert pool.releases == 2


async def test_retry_guard_checkout_swallows_a_failed_release_after_a_committed_op() -> None:
    """A release whose reset fails (the parked-error-consume connection:
    asyncpg terminates it and re-raises) must not hand the caller an
    error for work that committed: that error invited the caller-side
    retry that duplicates the row, which is the other duplication
    route. The op's result stands; the failure is observable as one
    WARNING."""
    pool = _FakePool(release_exc=asyncpg.InterfaceError("pool release: reset failed"))
    guard = _RetryGuard(pool, "enqueue")

    with structlog.testing.capture_logs() as logs:
        async with guard.checkout():
            pass  # the op's statements all acknowledged; its work is committed

    warnings = [e for e in logs if e.get("event") == "pool-release-failed"]
    assert len(warnings) == 1, "the swallowed release failure is the operator's signal"
    assert warnings[0]["kind"] == "pool_release_failed"
    assert warnings[0]["operation"] == "enqueue"
    assert "reset failed" in warnings[0]["error"]


async def test_retry_guard_checkout_release_failure_never_masks_the_ops_own_error() -> None:
    """When the op's body raised, its error is the meaningful one: the
    checkout's release runs in the finally but its failure is swallowed,
    so the body's error is what the caller sees (the acquire context
    manager would have let the release error REPLACE it)."""
    pool = _FakePool(release_exc=asyncpg.InterfaceError("release blew up too"))
    guard = _RetryGuard(pool, "enqueue")

    with pytest.raises(ValueError, match="typed refusal"):
        async with guard.checkout():
            raise ValueError("typed refusal the caller must classify")


def test_clamp_pool_min_size_emits_warning_when_floor_exceeds_ceiling() -> None:
    """A floor cut to a derived ceiling is logged with the exact pool and values.

    ``TASKQ_POOL_MIN_SIZE`` is a documented operator pin, so the three pools
    whose ceiling is not a setting (the supervisor health pool, the slot pool,
    the fixed-4 UI admin pool) keep the fleet's floor where it fits and cut it
    where it cannot - never silently.
    """
    with structlog.testing.capture_logs() as logs:
        assert clamp_pool_min_size(4, 2, pool_name="health") == 2

    [record] = [e for e in logs if e.get("event") == "pool-min-size-clamped"]
    assert record["pool"] == "health"
    assert record["configured_min_size"] == 4
    assert record["clamped_min_size"] == 2
    assert record["max_size"] == 2

    # A floor that fits passes through untouched, with no warning to explain.
    with structlog.testing.capture_logs() as quiet:
        assert clamp_pool_min_size(2, 2, pool_name="health") == 2
    assert [e for e in quiet if e.get("event") == "pool-min-size-clamped"] == []


def test_keepalive_is_socket_hygiene_not_a_connection_failure() -> None:
    """AF_UNIX sockets reject TCP keepalive options; keepalive_conn skips them cleanly."""
    import socket

    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        transport = SimpleNamespace(get_extra_info=lambda name: left if name == "socket" else None)
        conn = SimpleNamespace(_transport=transport)
        assert keepalive_conn(cast("Any", conn), label="unix") is False
    finally:
        left.close()
        right.close()


def test_query_port_does_not_name_the_endpoint_asyncpg_dials() -> None:
    """asyncpg ignores ?port= when an authority host is present, so both DSNs dial the same socket."""
    assert same_pg_endpoint(
        "postgresql://u:p@bouncer/db",
        "postgresql://u:p@bouncer/db?port=6432",
    )
    settings = _settings(
        TASKQ_PG_IS_POOLED="true",
        TASKQ_PG_DSN_POOLED="postgresql://u:p@bouncer/db",
        TASKQ_PG_DSN_DIRECT="postgresql://u:p@bouncer/db?port=6432",
    )
    assert role_reaches_pooler(settings, direct_role=True) is True
    assert statement_cache_kwargs(settings, direct_role=True)["statement_cache_size"] == 0


def test_omitted_database_dsn_fails_closed_toward_pooler() -> None:
    """Omitting the database name relies on $PGDATABASE/user at connect time and must not false-split a pooler."""
    assert same_pg_endpoint(
        "postgresql://app:pw@bouncer:6432",
        "postgresql://app:pw@bouncer:6432/app",
    )


def test_taskq_settings_pooler_topology_and_statement_cache_across_split_modes() -> None:
    """TaskQSettings itself derives pooler topology, cache kwargs, and direct-TLS checks."""
    # Split direct+pooled without base DSN keeps direct role cache warm.
    split = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct:5432/db",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db",
        }
    )
    assert split.has_separate_direct_dsn is True
    assert role_reaches_pooler(split, direct_role=True) is False
    assert role_reaches_pooler(split, direct_role=False) is True
    assert statement_cache_kwargs(split, direct_role=True)["statement_cache_size"] == 512
    assert statement_cache_kwargs(split, direct_role=False)["statement_cache_size"] == 0

    # Identical endpoints fail closed toward pooler.
    identical = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@bouncer:6432/db",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db",
        }
    )
    assert identical.has_separate_direct_dsn is False
    assert role_reaches_pooler(identical, direct_role=True) is True
    assert statement_cache_kwargs(identical, direct_role=True)["statement_cache_size"] == 0

    # Unparseable/ambiguous endpoint (omitted database) fails closed toward pooler.
    ambiguous = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct:5432",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db",
        }
    )
    assert ambiguous.has_separate_direct_dsn is False
    assert role_reaches_pooler(ambiguous, direct_role=True) is True

    # Direct-only has no separate split; under TASKQ_PG_IS_POOLED every role is pooled.
    direct_only = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@only:5432/db",
        }
    )
    assert direct_only.has_separate_direct_dsn is False
    assert role_reaches_pooler(direct_only, direct_role=True) is True

    # Pooled-only likewise reports has_separate_direct_dsn=False and reaches pooler.
    pooled_only = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db",
        }
    )
    assert pooled_only.has_separate_direct_dsn is False
    assert role_reaches_pooler(pooled_only, direct_role=True) is True
    assert role_reaches_pooler(pooled_only, direct_role=False) is True

    # Direct-TLS validation on TaskQSettings checks only dialled role DSNs.
    direct_tls_split = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DIRECT_TLS": "true",
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct:5432/db?sslmode=require",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db?sslmode=verify-full",
        }
    )
    assert str(direct_tls_split.resolved_pg_dsn_direct).endswith("sslmode=require")

    direct_tls_pooled_only = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DIRECT_TLS": "true",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db?sslmode=require",
        }
    )
    assert str(direct_tls_pooled_only.resolved_pg_dsn_pooled).endswith("sslmode=require")

    with pytest.raises(ValidationError, match="TASKQ_PG_DIRECT_TLS"):
        TaskQSettings.load_from_dict(
            {
                "TASKQ_PG_DIRECT_TLS": "true",
                "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db",
            }
        )


@pytest.mark.parametrize("use_provider", [False, True], ids=["static_dsn", "provider_backed"])
async def test_cli_pg_connection_forwards_role_correct_statement_cache_kwargs(
    monkeypatch: pytest.MonkeyPatch,
    use_provider: bool,
) -> None:
    """Dedicated CLI connections disable the statement cache on pooled fallback
    under a naive transaction pooler and keep it enabled on a split direct role."""
    from taskq._cli_common import cli_pg_connection
    from taskq.auth import PgCredential

    class _Provider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="tok")

    class _Conn:
        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    calls: list[dict[str, Any]] = []

    async def _fake_connect(*args: Any, **kwargs: Any) -> _Conn:
        target = args[0] if args else kwargs["dsn"]
        calls.append({"target": target, **kwargs})
        return _Conn()

    monkeypatch.setattr(asyncpg, "connect", _fake_connect)
    if use_provider:
        monkeypatch.setattr(
            "taskq._cli_common.cli_pg_provider",
            lambda _settings, _ref: _Provider(),
        )

    pooled_only = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db",
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_POOLER_PREPARED_STATEMENTS": "false",
        }
    )
    async with cli_pg_connection(
        pooled_only, close_label="pooled-fallback", allow_pooled_fallback=True
    ):
        pass

    split = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_DIRECT": "postgresql://u:p@direct:5432/db",
            "TASKQ_PG_DSN_POOLED": "postgresql://u:p@bouncer:6432/db",
            "TASKQ_PG_IS_POOLED": "true",
            "TASKQ_PG_POOLER_PREPARED_STATEMENTS": "false",
        }
    )
    async with cli_pg_connection(split, close_label="split-direct", allow_pooled_fallback=True):
        pass

    assert len(calls) == 2
    assert "bouncer:6432" in calls[0]["target"]
    assert calls[0]["statement_cache_size"] == 0
    assert calls[0]["max_cached_statement_lifetime"] == 0

    assert "direct:5432" in calls[1]["target"]
    assert calls[1]["statement_cache_size"] == DEFAULT_STATEMENT_CACHE_SIZE
    assert calls[1]["max_cached_statement_lifetime"] == DEFAULT_MAX_CACHED_STATEMENT_LIFETIME
