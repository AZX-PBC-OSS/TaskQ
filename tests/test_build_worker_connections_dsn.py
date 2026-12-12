"""``build_worker_connections`` accepts an explicit DSN, not only ``TASKQ_PG_DSN``.

The gap this closes is a connection-budget one. A consumer that already knows
where TaskQ's tables live - because its own settings say so - could not adopt
``build_worker_connections`` without also exporting ``TASKQ_PG_DSN`` to the
same value, duplicating one fact across two config systems. So it built one
``make_pg_pool_factory`` by hand and passed that same factory object to all
three pool roles. TaskQ resolves each role independently, so every role got a
full ``pool_max``-sized pool: **5x pool_max + 3** connections per replica
instead of the ``dispatcher=4`` / ``heartbeat=4`` / ``worker=derived`` budget
``build_worker_connections`` sizes from settings. That difference chose a
Postgres SKU.

Per-role sizing is not something ``WorkerConnections`` can carry: it holds
*factories*, and a factory's sizing is closed over inside it - TaskQ cannot
resize the pool a caller-supplied factory returns. The sizing lives where the
factories are built, so the fix belongs here.
"""

from __future__ import annotations

from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from taskq import auth as auth_mod
from taskq.auth import PgCredential, ReloadSchedule, reload_schedule_of
from taskq.connections import WorkerConnections
from taskq.testing.settings import make_integration_settings

_SETTINGS_DSN = "postgresql://taskq:taskq@settings-host:5432/taskq"
_EXPLICIT_DIRECT = "postgresql://taskq:taskq@explicit-direct:5432/appdb"
_EXPLICIT_POOLED = "postgresql://taskq:taskq@explicit-pooled:6432/appdb"


class _Provider:
    async def get_pg_credential(self) -> Any:  # pragma: no cover - never called
        raise AssertionError


class _RedisProvider:
    async def get_redis_credential(self) -> Any:  # pragma: no cover - never called
        raise AssertionError


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    calls: list[tuple[str, dict[str, Any]]] = []

    def _fake_pool_factory(dsn: str, _provider: object, **kwargs: Any) -> object:
        calls.append((dsn, kwargs))
        return lambda: None

    def _fake_conn_factory(dsn: str, _provider: object, **kwargs: Any) -> object:
        calls.append((dsn, kwargs))
        return lambda: None

    monkeypatch.setattr(auth_mod, "make_pg_pool_factory", _fake_pool_factory)
    monkeypatch.setattr(auth_mod, "make_dedicated_conn_factory", _fake_conn_factory)
    return calls


def test_explicit_dsn_overrides_settings_for_every_pg_role(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """One ``pg_dsn`` argument redirects all five Postgres roles."""
    settings = make_integration_settings(_SETTINGS_DSN)

    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
        pg_dsn=_EXPLICIT_DIRECT,
    )

    assert captured, "no factories were built"
    assert {dsn for dsn, _ in captured} == {_EXPLICIT_DIRECT}


def test_explicit_dsn_keeps_the_settings_derived_per_role_sizing(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """The point of the override: a caller's DSN, TaskQ's connection budget.

    Sizing still comes from ``WorkerSettings`` - that is exactly what a
    hand-rolled single factory for all three roles throws away.
    """
    settings = make_integration_settings(
        _SETTINGS_DSN,
        DISPATCHER_POOL_SIZE="4",
        HEARTBEAT_POOL_SIZE="4",
    )

    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
        pg_dsn=_EXPLICIT_DIRECT,
    )

    sizes = sorted(kwargs["max_size"] for _dsn, kwargs in captured if "max_size" in kwargs)
    # worker_pool_size is derived from concurrency, not a literal - read it off
    # settings so the assertion tracks the derivation rather than pinning it.
    assert sizes == sorted([4, 4, settings.worker_pool_size])


def test_direct_and_pooled_can_be_overridden_independently(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """A pgbouncer topology keeps its split when the DSN comes from the caller."""
    settings = make_integration_settings(
        _SETTINGS_DSN, DISPATCHER_POOL_SIZE="4", HEARTBEAT_POOL_SIZE="4"
    )
    worker_size = settings.worker_pool_size
    assert worker_size not in (4, None), "sizing must differ from the direct roles to be told apart"

    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
        pg_dsn_direct=_EXPLICIT_DIRECT,
        pg_dsn_pooled=_EXPLICIT_POOLED,
    )

    pooled = [dsn for dsn, kwargs in captured if kwargs.get("max_size") == worker_size]
    assert pooled == [_EXPLICIT_POOLED]
    assert all(
        dsn == _EXPLICIT_DIRECT for dsn, kwargs in captured if kwargs.get("max_size") != worker_size
    )


def test_provider_factories_carry_direct_tls_for_every_pg_role(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """The provider-backed worker path cannot silently split pool and session TLS modes.

    The settings DSN carries the sslmode direct TLS requires: with the flag
    on, a settings-level DSN without one is refused at load (that is the
    fail-fast half of the same contract), and the endpoint overrides this
    test passes are required to agree with it.
    """
    settings = make_integration_settings(f"{_SETTINGS_DSN}?sslmode=require", PG_DIRECT_TLS="true")
    direct = f"{_EXPLICIT_DIRECT}?sslmode=require"
    pooled = f"{_EXPLICIT_POOLED}?sslmode=require"

    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
        pg_dsn_direct=direct,
        pg_dsn_pooled=pooled,
    )

    assert len(captured) == 5
    assert all(kwargs["direct_tls"] is True for _dsn, kwargs in captured)


def test_an_explicit_direct_endpoint_keeps_its_cache_when_settings_have_no_split(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """The cache decision follows the endpoint override, not stale settings topology."""
    settings = make_integration_settings(_SETTINGS_DSN, PG_IS_POOLED="true")

    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]
        pg_dsn_direct=_EXPLICIT_DIRECT,
        pg_dsn_pooled=_EXPLICIT_POOLED,
    )

    assert captured[0][1]["statement_cache_size"] == 512
    assert captured[0][1]["max_cacheable_statement_size"] == 131072


async def test_explicit_direct_dispatcher_connections_force_custom_plans(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """The provider-backed direct dispatcher enforces the claim plan mode."""
    settings = make_integration_settings(_SETTINGS_DSN, PG_IS_POOLED="true")
    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]
        pg_dsn_direct=_EXPLICIT_DIRECT,
        pg_dsn_pooled=_EXPLICIT_POOLED,
    )
    statements: list[str] = []

    class _Conn:
        _transport = None

        def get_server_version(self) -> Any:
            from types import SimpleNamespace

            return SimpleNamespace(major=18, minor=0, micro=6)

        async def execute(self, sql: str) -> str:
            statements.append(sql)
            return "OK"

    init_factory = captured[0][1]["init_factory"]
    await init_factory()(_Conn())

    assert any("force_custom_plan" in sql for sql in statements)


def test_a_single_endpoint_override_disables_the_direct_role_cache(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """A shared pooler override must not inherit a split settings cache exemption."""
    settings = make_integration_settings(
        _SETTINGS_DSN,
        PG_IS_POOLED="true",
        PG_DSN_DIRECT="postgresql://taskq:taskq@settings-direct:5432/taskq",
        PG_DSN_POOLED=_EXPLICIT_POOLED,
    )

    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]
        pg_dsn=_EXPLICIT_POOLED,
    )

    assert captured[0][1]["statement_cache_size"] == 0


def test_pooler_prepared_statements_do_not_cache_the_large_dispatch_claim(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """A transaction pooler keeps the large claim unnamed and custom-planned."""
    settings = make_integration_settings(
        _SETTINGS_DSN,
        PG_IS_POOLED="true",
        PG_POOLER_PREPARED_STATEMENTS="true",
    )

    auth_mod.build_worker_connections(settings, pg_provider=_Provider())  # type: ignore[arg-type]

    dispatcher = captured[0][1]
    assert dispatcher["statement_cache_size"] == 512
    assert dispatcher["max_cacheable_statement_size"] == 15360


def test_provider_dispatcher_timeout_includes_the_batch_statement_budget(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """The provider-backed dispatcher gets the same widened client bound."""
    settings = make_integration_settings(
        _SETTINGS_DSN,
        EVENT_WRITER_STATEMENT_TIMEOUT_MS="12000",
    )

    auth_mod.build_worker_connections(settings, pg_provider=_Provider())  # type: ignore[arg-type]

    assert captured[0][1]["command_timeout"] == 15.0


def test_provider_role_pools_draw_independent_idle_lifetimes(
    captured: list[tuple[str, dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """One jitter draw per role prevents all three pools recycling together."""
    settings = make_integration_settings(_SETTINGS_DSN)
    draws = iter((0.0, 0.25, -0.25))
    monkeypatch.setattr("taskq.connections.random.uniform", lambda _low, _high: next(draws))

    auth_mod.build_worker_connections(settings, pg_provider=_Provider())  # type: ignore[arg-type]

    # The jitter is re-drawn per BUILD (the factory's lifecycle callable),
    # so a reload of the same factory draws again instead of reusing one
    # startup draw for every replacement pool.
    lifetimes = [
        kwargs["lifecycle_kwargs"]()["max_inactive_connection_lifetime"]
        for _dsn, kwargs in captured
        if "lifecycle_kwargs" in kwargs
    ]
    assert lifetimes == [300.0, 375.0, 225.0]


def test_pg_dsn_and_the_split_form_are_mutually_exclusive() -> None:
    settings = make_integration_settings(_SETTINGS_DSN)

    with pytest.raises(ValueError, match="pg_dsn"):
        auth_mod.build_worker_connections(
            settings,
            pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: the guard fires before the provider is used.
            pg_dsn=_EXPLICIT_DIRECT,
            pg_dsn_direct=_EXPLICIT_DIRECT,
        )


def test_settings_dsn_is_still_the_default(
    captured: list[tuple[str, dict[str, Any]]],
) -> None:
    """No override means no behaviour change for existing deployments."""
    settings = make_integration_settings(_SETTINGS_DSN)

    auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
    )

    assert {dsn for dsn, _ in captured} == {str(settings.resolved_pg_dsn_direct)}


# ---- DSN-versus-credential username precedence across every role ----

_DIRECT_WITH_ROLE = "postgresql://app_role@explicit-direct:5432/appdb"
_POOLED_WITHOUT_ROLE = "postgresql://explicit-pooled:6432/appdb"


class _DerivedUsernameProvider:
    """A token-derived principal: fills a user-less DSN, yields to a named role."""

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(
            password="tok",
            username="app-uami",
            static_username=True,
            override_dsn_username=False,
        )


class _ExplicitUsernameProvider:
    """A configured principal: overrides whatever role a DSN declares."""

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="tok", username="app_user", static_username=True)


async def _open_every_role(connections: WorkerConnections) -> list[dict[str, Any]]:
    """Open all five Postgres roles and record the kwargs each reached asyncpg with."""
    opened: list[dict[str, Any]] = []

    async def _record(**kwargs: Any) -> Any:
        opened.append(kwargs)
        return MagicMock()

    factories = (
        connections.dispatcher_pool_factory,
        connections.heartbeat_pool_factory,
        connections.worker_pool_factory,
        connections.notify_conn_factory,
        connections.leader_conn_factory,
    )
    with (
        patch("asyncpg.create_pool", new=AsyncMock(side_effect=_record)),
        patch("asyncpg.connect", new=AsyncMock(side_effect=_record)),
    ):
        for factory in factories:
            assert factory is not None, "build_worker_connections must cover every PG role"
            await factory()
    return opened


async def test_a_derived_username_keeps_the_direct_role_and_fills_the_pooled_dsn() -> None:
    """A split deployment keeps the PostgreSQL role its direct DSN declares
    while the user-less pooled DSN gets the token-derived principal - one
    precedence rule, applied to every role build_worker_connections builds."""
    settings = make_integration_settings(_SETTINGS_DSN)

    connections = auth_mod.build_worker_connections(
        settings,
        pg_provider=_DerivedUsernameProvider(),  # type: ignore[arg-type]  # Why: structural Protocol.
        pg_dsn_direct=_DIRECT_WITH_ROLE,
        pg_dsn_pooled=_POOLED_WITHOUT_ROLE,
    )

    opened = await _open_every_role(connections)

    assert len(opened) == 5
    direct = [kwargs for kwargs in opened if "explicit-direct" in kwargs["dsn"]]
    pooled = [kwargs for kwargs in opened if "explicit-pooled" in kwargs["dsn"]]
    assert len(direct) == 4, "dispatcher, heartbeat, notify and leader all use the direct DSN"
    assert all("user" not in kwargs for kwargs in direct)
    assert len(pooled) == 1
    assert pooled[0]["user"] == "app-uami"


async def test_an_explicit_username_overrides_both_split_dsns() -> None:
    """A configured principal wins over every DSN's role, in every role."""
    settings = make_integration_settings(_SETTINGS_DSN)
    provider = _ExplicitUsernameProvider()

    connections = auth_mod.build_worker_connections(
        settings,
        pg_provider=provider,  # type: ignore[arg-type]  # Why: structural Protocol.
        pg_dsn_direct=_DIRECT_WITH_ROLE,
        pg_dsn_pooled=_POOLED_WITHOUT_ROLE,
    )

    opened = await _open_every_role(connections)

    assert [kwargs["user"] for kwargs in opened] == ["app_user"] * 5


# ---- One shared ReloadSchedule across the five Postgres roles ----


def _pg_factories(connections: WorkerConnections) -> tuple[Any, ...]:
    """The five provider-built Postgres role factories, in build order."""
    return (
        connections.dispatcher_pool_factory,
        connections.heartbeat_pool_factory,
        connections.worker_pool_factory,
        connections.notify_conn_factory,
        connections.leader_conn_factory,
    )


def test_an_explicit_reload_schedule_is_shared_verbatim_by_every_pg_role() -> None:
    """A caller-supplied schedule reaches all five roles as the same instance.

    ``cap_by_lease`` is the point of the parameter: the caller picked that
    ceiling, so re-deriving the schedule from ``settings.reload_interval``
    would silently drop it.
    """
    settings = make_integration_settings(_SETTINGS_DSN, RELOAD_INTERVAL="111.0")
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)

    connections = auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
        reload_schedule=schedule,
    )

    factories = _pg_factories(connections)
    assert all(reload_schedule_of(factory) is schedule for factory in factories)
    assert schedule.configured == 3600.0, "the caller's interval must survive verbatim"
    assert schedule.cap_by_lease is True


def test_a_falsey_reload_schedule_subclass_is_still_shared_verbatim() -> None:
    """Every accepted schedule instance is adopted by identity, not truthiness."""

    class _FalseyReloadSchedule(ReloadSchedule):
        def __bool__(self) -> bool:
            return False

    settings = make_integration_settings(_SETTINGS_DSN, RELOAD_INTERVAL="111.0")
    schedule = _FalseyReloadSchedule(configured=3600.0, cap_by_lease=True)

    connections = auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
        reload_schedule=schedule,
    )

    assert all(reload_schedule_of(factory) is schedule for factory in _pg_factories(connections))


def test_the_default_reload_schedule_is_one_legacy_schedule_from_settings() -> None:
    """No ``reload_schedule`` means the historical behaviour: one shared
    legacy schedule carrying the operator's ``TASKQ_RELOAD_INTERVAL``."""
    settings = make_integration_settings(_SETTINGS_DSN, RELOAD_INTERVAL="222.0")

    connections = auth_mod.build_worker_connections(
        settings,
        pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
    )

    schedules = [reload_schedule_of(factory) for factory in _pg_factories(connections)]
    assert schedules[0] is not None
    assert all(schedule is schedules[0] for schedule in schedules[1:])
    assert schedules[0].configured == 222.0
    assert schedules[0].cap_by_lease is False


@pytest.mark.parametrize("not_a_schedule", [3600.0, 3600, "3600", {"configured": 3600.0}])
def test_a_non_reload_schedule_is_rejected_with_a_type_error(not_a_schedule: object) -> None:
    """An interval number (or any non-schedule) is a misconfiguration, not a
    cadence: refused by type before any provider-presence check."""
    settings = make_integration_settings(_SETTINGS_DSN)

    with pytest.raises(TypeError, match=r"must be a taskq\.auth\.ReloadSchedule"):
        auth_mod.build_worker_connections(
            settings,
            pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
            reload_schedule=cast(Any, not_a_schedule),
        )


def test_a_non_reload_schedule_error_names_its_type_without_echoing_its_value() -> None:
    """The configuration error is actionable without exposing value contents."""

    class _SensitiveReloadValue:
        def __repr__(self) -> str:
            return "sensitive-value-contents"

    settings = make_integration_settings(_SETTINGS_DSN)

    with pytest.raises(TypeError) as exc_info:
        auth_mod.build_worker_connections(
            settings,
            pg_provider=_Provider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
            reload_schedule=cast(Any, _SensitiveReloadValue()),
        )

    message = str(exc_info.value)
    assert "_SensitiveReloadValue" in message
    assert "sensitive-value-contents" not in message


def test_a_non_reload_schedule_is_rejected_even_on_a_redis_only_build() -> None:
    """``pg_provider`` omitted alongside ``redis_provider`` must not turn the
    type refusal into a silent pass or a different error."""
    settings = make_integration_settings(_SETTINGS_DSN)

    with pytest.raises(TypeError, match=r"must be a taskq\.auth\.ReloadSchedule"):
        auth_mod.build_worker_connections(
            settings,
            redis_provider=_RedisProvider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
            reload_schedule=cast(Any, 3600.0),
        )


def test_a_reload_schedule_without_a_pg_provider_is_refused() -> None:
    """A Redis-only build has no Postgres factory to record leases on, so a
    schedule handed there would silently do nothing - refused instead."""
    settings = make_integration_settings(_SETTINGS_DSN)

    with pytest.raises(ValueError, match="'reload_schedule' requires 'pg_provider'"):
        auth_mod.build_worker_connections(
            settings,
            redis_provider=_RedisProvider(),  # type: ignore[arg-type]  # Why: structural Protocol; the stub is never invoked.
            reload_schedule=ReloadSchedule(configured=60.0),
        )
