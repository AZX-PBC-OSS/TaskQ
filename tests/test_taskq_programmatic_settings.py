"""Programmatic settings injection on ``TaskQ``.

Contract: ``TaskQ(settings=...)`` accepts a loaded :class:`TaskQSettings`
(including :class:`WorkerSettings`) or a mapping of client settings field
names, and drives every knob the client consumes from it - the connection
source, schema, Redis configuration (or its explicit opt-out ``enable_redis``,
and the credential-backed ``redis_factory`` / ``redis_provider`` that replaces
it), pool/TLS/lifecycle tuning, enqueue lock budgets, and the client-behaviour
settings - without reading ``os.environ`` or the ``.env`` cascade.
``settings=None`` keeps the historical environment cascade untouched (pinned by
``tests/test_client_cli_first_use_bounded.py``).

What is observed, and where: pool/TLS knobs at the real ``asyncpg.create_pool``
call ``TaskQ.open()`` makes, with one hand-rolled awaitable pool double behind
the driver boundary; client-behaviour knobs through the refusals and log events
they drive; and the settings objects the constructed backend and ``JobsClient``
receive through the private seam ``open()`` hands them (no public accessor
exposes those knobs - they end up as SQL parameters deep inside read paths).
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
import structlog.testing
from dotenvmodel import ValidationError
from pydantic import BaseModel

from taskq.actor import ActorRef
from taskq.auth import PgCredential, RedisCredential, ReloadSchedule
from taskq.client._taskq import TaskQ
from taskq.connections import PoolLifecycleKwargs
from taskq.retry import RetryPolicy
from taskq.settings import CallerOwnedPoolSettings, TaskQSettings, WorkerSettings
from tests._pg_capability_stub import SUITE_PG_SERVER_VERSION_NUM, server_version_metadata

_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"
_TLS_DSN = f"{_DSN}?sslmode=require"


# ── Doubles ────────────────────────────────────────────────────────────


class _CapabilityConn:
    """Connection double that answers the open-time capability probe.

    Both probe paths are answered (startup metadata and the SQL fallback a
    pooler-declared client prefers), so the same pool double serves every
    topology this module configures.
    """

    def get_server_version(self) -> Any:
        return server_version_metadata()

    async def fetchval(self, _sql: str) -> int:
        return SUITE_PG_SERVER_VERSION_NUM


class _Checkout:
    """``pool.acquire()`` context-manager double yielding one connection."""

    async def __aenter__(self) -> _CapabilityConn:
        return _CapabilityConn()

    async def __aexit__(self, *_exc: object) -> bool:
        return False


class _FakePool:
    """Awaitable ``asyncpg.Pool`` double: instant close, capability checkout."""

    def __init__(self) -> None:
        self.closed = False
        self.close_calls = 0

    def acquire(self) -> _Checkout:
        return _Checkout()

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True

    def terminate(self) -> None:
        self.closed = True

    def __await__(self) -> Any:
        async def _self() -> _FakePool:
            return self

        return _self().__await__()


class _FakeRedis:
    """``redis.asyncio.Redis`` double: eager initialize, instant close."""

    def __init__(self) -> None:
        self.initialized = False
        self.closed = False

    async def initialize(self) -> _FakeRedis:
        self.initialized = True
        return self

    async def aclose(self) -> None:
        self.closed = True


class _Provider:
    """Credential-provider double; the factory it backs is never invoked here."""

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="taskq")


class _RedisProvider:
    """Redis credential-provider double returning one canned credential."""

    def __init__(self) -> None:
        self.calls = 0

    async def get_redis_credential(self) -> RedisCredential:
        self.calls += 1
        # Why commented: test fixture credential, never a real secret.
        return RedisCredential(username="cache-user", password="cache-token")


def _record_create_pool(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Record every ``asyncpg.create_pool`` call, returning a fake pool.

    The mapping is cleared on each call so a retry/rotation test reads the
    most recent dial's kwargs.
    """
    captured: dict[str, Any] = {}

    def _create_pool(*_args: Any, **kwargs: Any) -> _FakePool:
        captured.clear()
        captured.update(kwargs)
        return _FakePool()

    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    return captured


def _record_redis_builds(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, Any]]:
    """Record every TaskQ-built Redis client's ``(url, protocol)``."""

    def _build(url: str, *, protocol: Any = None, **_kwargs: Any) -> _FakeRedis:
        builds.append((url, protocol))
        return _FakeRedis()

    builds: list[tuple[str, Any]] = []
    monkeypatch.setattr("taskq._redis_client.build_redis_client", _build)
    return builds


def _record_redis_factories(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Record every credential-backed factory the constructor builds.

    ``redis_provider`` is sugar over :func:`taskq.auth.make_redis_client_factory`,
    so the collapse is observed where it happens: the endpoint, provider, and
    protocol the sugar hands the worker fleet's own factory builder.
    """
    from taskq import auth as auth_module

    collapses: list[dict[str, Any]] = []

    def _make(url: str, provider: Any, *, protocol: Any = None, **_kwargs: Any) -> Any:
        collapses.append({"url": url, "provider": provider, "protocol": protocol})

        async def factory() -> _FakeRedis:
            return _FakeRedis()

        return factory

    monkeypatch.setattr(auth_module, "make_redis_client_factory", _make)
    return collapses


def _redis_factory_double() -> Any:
    """A zero-arg factory yielding a fresh Redis client double per build."""

    async def factory() -> _FakeRedis:
        return _FakeRedis()

    return factory


def _loaded(**overrides: str) -> TaskQSettings:
    base = {"TASKQ_PG_DSN": _DSN}
    base.update(overrides)
    return TaskQSettings.load_from_dict(base)


def _mapping(**overrides: str) -> dict[str, str]:
    base = {"pg_dsn": _DSN}
    base.update({name.removeprefix("TASKQ_").lower(): value for name, value in overrides.items()})
    return base


_SETTINGS_FORMS = pytest.mark.parametrize(
    "use_mapping", [False, True], ids=["loaded_settings", "mapping"]
)

# ── Accepted forms and fail-closed construction ────────────────────────


@pytest.mark.parametrize("settings_cls", [TaskQSettings, WorkerSettings])
def test_an_unloaded_settings_instance_is_refused_at_construction(
    settings_cls: type[TaskQSettings],
) -> None:
    with pytest.raises(ValueError, match="never ran a load"):
        TaskQ(settings=settings_cls())


@pytest.mark.parametrize(
    "settings",
    [42, object(), ["pg_dsn"], _DSN],
    ids=["int", "object", "list", "str"],
)
def test_a_settings_type_that_is_neither_settings_nor_mapping_is_refused(
    settings: object,
) -> None:
    with pytest.raises(TypeError, match="loaded TaskQSettings"):
        TaskQ(settings=settings)  # type: ignore[arg-type]  # Why: the runtime type guard is what this pins; the annotation forbids the values on purpose.


def test_a_mapping_naming_every_non_client_field_names_all_of_them() -> None:
    with pytest.raises(ValueError) as excinfo:
        TaskQ(settings={"admin_port": "8080", "health_token": "t", "reload_interval": "5"})

    message = str(excinfo.value)
    for field_name in ("admin_port", "health_token", "reload_interval"):
        assert field_name in message, (
            f"the refusal did not name {field_name!r}: a mapping that silently ignored "
            f"a field the client never reads is the failure this guards. Got: {message}"
        )


def test_a_mapping_with_an_unknown_field_name_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown settings field"):
        TaskQ(settings={"pg_dns": _DSN})


async def test_a_mapping_configures_the_client_from_its_own_keys_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No ambient ``TASKQ_*`` value is consulted for a mapping - not even a
    malformed or conflicting one, and not a legitimate schema override."""
    monkeypatch.setenv("TASKQ_ADMIN_PORT", "not-a-port")
    monkeypatch.setenv("TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS", "not-a-budget")
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient")

    def _refuse_dotenv_read(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a self-contained mapping must not read the .env cascade")

    monkeypatch.setattr("taskq.settings.read_env_files", _refuse_dotenv_read)
    captured = _record_create_pool(monkeypatch)

    async with TaskQ(settings={"pg_dsn": _DSN, "schema_name": "mapped"}) as tq:
        assert tq.schema == "mapped"

    assert captured["dsn"] == _DSN


@pytest.mark.parametrize(
    ("constructor_kwargs", "field_name"),
    [
        pytest.param({"dsn": "http://not-postgres"}, "pg_dsn", id="dsn"),
        pytest.param({"schema": "invalid-schema"}, "schema_name", id="schema"),
        pytest.param({"redis_url": "http://not-redis"}, "redis_url", id="redis_url"),
    ],
)
def test_explicit_arguments_are_validated_against_a_supplied_settings_snapshot(
    constructor_kwargs: dict[str, str], field_name: str
) -> None:
    """Explicit overrides go through the same field validation as a load,
    before any pool or broker resource can be acquired."""
    with pytest.raises(ValidationError, match=field_name):
        TaskQ(settings=_loaded(), **constructor_kwargs)


def test_an_explicit_schema_replaces_an_invalid_mapping_schema_before_validation() -> None:
    """The mapping's lower-precedence schema is unused once ``schema=`` is
    explicit, so its invalid value cannot reject the winning configuration."""
    tq = TaskQ(
        settings={"pg_dsn": _DSN, "schema_name": "invalid-schema"},
        schema="explicit",
    )

    assert tq.schema == "explicit"


async def test_explicit_redis_arguments_replace_invalid_mapping_values_before_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Explicit Redis URL and protocol arguments win before the raw mapping
    is validated; only the configuration the client will use needs to load."""
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)

    async with TaskQ(
        settings={
            "pg_dsn": _DSN,
            "redis_url": "http://not-redis",
            "redis_protocol": "not-a-number",
        },
        redis_url="redis://explicit:6379/1",
        redis_protocol=3,
    ):
        pass

    assert builds == [("redis://explicit:6379/1", 3)]


async def test_a_caller_owned_redis_client_suppresses_invalid_mapping_redis_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller-owned client is the whole Redis configuration, so unused raw
    mapping URL/protocol values are cleared before settings validation."""
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    caller_client = _FakeRedis()

    async with TaskQ(
        settings={
            "pg_dsn": _DSN,
            "redis_url": "http://not-redis",
            "redis_protocol": "not-a-number",
        },
        redis_client=caller_client,
    ) as tq:
        assert tq.redis_client is caller_client

    assert builds == []


@pytest.mark.parametrize("connection_source", ["pool", "pool_factory"])
async def test_caller_owned_connections_replace_invalid_mapping_endpoints_before_validation(
    connection_source: str,
) -> None:
    """An explicit pool or factory owns the connection source; an unused
    mapping DSN cannot reject that winning source during settings loading."""

    async def _factory() -> _FakePool:
        return _FakePool()

    source_kwargs: dict[str, Any] = (
        {"pool": _FakePool()} if connection_source == "pool" else {"pool_factory": _factory}
    )
    async with TaskQ(
        **source_kwargs,
        settings={"pg_dsn": "http://not-postgres"},
    ) as tq:
        assert tq.schema == "taskq"


# ── Pool / TLS / lifecycle settings reach the pool TaskQ builds ────────


@pytest.mark.parametrize(
    ("overrides", "expected_kwargs"),
    [
        pytest.param(
            {"TASKQ_STATEMENT_CACHE_SIZE": "321"},
            {"statement_cache_size": 321},
            id="statement_cache_size",
        ),
        pytest.param(
            {"TASKQ_MAX_CACHED_STATEMENT_LIFETIME": "1234"},
            {"max_cached_statement_lifetime": 1234},
            id="max_cached_statement_lifetime",
        ),
        pytest.param(
            {"TASKQ_MAX_CACHEABLE_STATEMENT_SIZE": "654321"},
            {"max_cacheable_statement_size": 654321},
            id="max_cacheable_statement_size",
        ),
        pytest.param(
            {"TASKQ_POOL_MAX_QUERIES": "77"},
            {"max_queries": 77},
            id="pool_max_queries",
        ),
        pytest.param(
            {"TASKQ_PG_CONNECT_TIMEOUT": "11"},
            {"timeout": 11.0},
            id="pg_connect_timeout",
        ),
        pytest.param(
            {"TASKQ_POOL_MIN_SIZE": "3"},
            {"min_size": 3, "init_size": 3},
            id="pool_min_size",
        ),
        pytest.param(
            {"TASKQ_PG_DSN": _TLS_DSN, "TASKQ_PG_DIRECT_TLS": "true"},
            {"direct_tls": True},
            id="pg_direct_tls",
        ),
        pytest.param(
            {"TASKQ_PG_IS_POOLED": "true"},
            {"statement_cache_size": 0, "max_cached_statement_lifetime": 0},
            id="pg_is_pooled_zeroes_the_statement_cache",
        ),
        pytest.param(
            {
                "TASKQ_PG_IS_POOLED": "true",
                "TASKQ_PG_POOLER_PREPARED_STATEMENTS": "true",
                "TASKQ_STATEMENT_CACHE_SIZE": "321",
            },
            {"statement_cache_size": 321},
            id="pg_pooler_prepared_statements_keeps_the_cache",
        ),
    ],
)
@_SETTINGS_FORMS
async def test_a_pool_setting_reaches_the_taskq_built_pool(
    overrides: dict[str, str],
    expected_kwargs: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    use_mapping: bool,
) -> None:
    captured = _record_create_pool(monkeypatch)
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    async with TaskQ(settings=settings):
        pass

    for kwarg, expected in expected_kwargs.items():
        assert captured.get(kwarg) == expected, (
            f"the operator's {overrides} did not reach create_pool's {kwarg!r} "
            f"(got {captured.get(kwarg)!r}, expected {expected!r})"
        )


@_SETTINGS_FORMS
async def test_the_idle_lifetime_setting_reaches_the_pool(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """``pool_max_inactive_lifetime`` is the base of the per-pool jitter draw.

    The draw is +/-25 %, so the operator's 600 s base lands in a band
    (450-750 s) disjoint from the shipped default's (225-375 s): a lifetime
    read from anywhere but the settings cannot satisfy this assertion, and no
    process-global RNG needs patching to observe it.
    """
    captured = _record_create_pool(monkeypatch)

    settings = (
        _mapping(TASKQ_POOL_MAX_INACTIVE_LIFETIME="600")
        if use_mapping
        else _loaded(TASKQ_POOL_MAX_INACTIVE_LIFETIME="600")
    )
    async with TaskQ(settings=settings):
        pass

    lifetime = captured["max_inactive_connection_lifetime"]
    assert 450.0 <= lifetime <= 750.0


@pytest.mark.parametrize(
    ("overrides", "keepalive_applied"),
    [
        pytest.param({"TASKQ_PG_TCP_KEEPALIVE": "false"}, False, id="disabled"),
        pytest.param({}, True, id="enabled_by_default"),
    ],
)
@_SETTINGS_FORMS
async def test_the_tcp_keepalive_setting_drives_the_pool_init_hook(
    overrides: dict[str, str],
    keepalive_applied: bool,
    monkeypatch: pytest.MonkeyPatch,
    use_mapping: bool,
) -> None:
    captured = _record_create_pool(monkeypatch)
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    async with TaskQ(settings=settings):
        init = captured["init"]
        transport = MagicMock()
        socket_mock = MagicMock()
        transport.get_extra_info.return_value = socket_mock
        await init(
            MagicMock(
                _transport=transport,
                get_server_version=server_version_metadata,
                fetchval=AsyncMock(return_value=SUITE_PG_SERVER_VERSION_NUM),
            )
        )

    assert socket_mock.setsockopt.called is keepalive_applied


@_SETTINGS_FORMS
async def test_the_listen_connection_rides_the_supplied_settings(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """The reclaim LISTEN connection dials with the same endpoint, TLS mode,
    and connect budget the settings gave the pool - never a split negotiation."""
    _record_create_pool(monkeypatch)
    connect_kwargs: dict[str, Any] = {}

    async def _connect(**kwargs: Any) -> Any:
        connect_kwargs.update(kwargs)
        raise RuntimeError("stop after the connect attempt")

    monkeypatch.setattr(asyncpg, "connect", _connect)
    overrides = {
        "TASKQ_PG_DSN": _TLS_DSN,
        "TASKQ_PG_DIRECT_TLS": "true",
        "TASKQ_PG_CONNECT_TIMEOUT": "11",
    }
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    async with TaskQ(settings=settings) as tq:
        with pytest.raises(RuntimeError, match="stop after the connect attempt"):
            async for _event in tq.watch_reclaims():
                pass

    assert connect_kwargs["dsn"] == _TLS_DSN
    assert connect_kwargs["direct_tls"] is True
    assert connect_kwargs["timeout"] == 11.0


# ── Lock budgets, schema, and client-behaviour settings ────────────────


@_SETTINGS_FORMS
async def test_a_lock_budget_setting_rederives_the_pool_bound(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """A budget widened on the settings re-derives the pool's per-query bound
    (the same 80 % share the env cascade gets), and the backend receives the
    budget itself unclamped."""
    captured = _record_create_pool(monkeypatch)

    settings = (
        _mapping(TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS="20000")
        if use_mapping
        else _loaded(TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS="20000")
    )
    async with TaskQ(settings=settings) as tq:
        deps = tq._deps  # pyright: ignore[reportPrivateUsage]  # Why: the budgets reach the backend only as SQL parameters; the deps settings object is the wiring seam open() hands it.
        assert deps is not None
        assert deps.settings.unique_for_lock_timeout_ms == 20000.0

    assert captured["command_timeout"] == 25.0


@_SETTINGS_FORMS
async def test_the_schedule_drain_timeout_setting_rederives_the_pool_bound(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """The drain statement timeout shares the client pool's derived bound, so
    a widened value is observable without reaching into the backend."""
    captured = _record_create_pool(monkeypatch)

    settings = (
        _mapping(TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS="24000")
        if use_mapping
        else _loaded(TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS="24000")
    )
    async with TaskQ(settings=settings):
        pass

    assert captured["command_timeout"] == 30.0


@pytest.mark.parametrize(
    ("settings_env", "explicit_schema", "expected"),
    [
        pytest.param({}, None, "taskq", id="model_default"),
        pytest.param({"TASKQ_SCHEMA_NAME": "from_settings"}, None, "from_settings", id="settings"),
        pytest.param(
            {"TASKQ_SCHEMA_NAME": "from_settings"},
            "explicit",
            "explicit",
            id="explicit_argument_wins",
        ),
    ],
)
@_SETTINGS_FORMS
def test_schema_precedence(
    settings_env: dict[str, str],
    explicit_schema: str | None,
    expected: str,
    monkeypatch: pytest.MonkeyPatch,
    use_mapping: bool,
) -> None:
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    settings = _mapping(**settings_env) if use_mapping else _loaded(**settings_env)

    tq = TaskQ(settings=settings, schema=explicit_schema)

    assert tq.schema == expected


@pytest.mark.parametrize(
    ("file_schema", "env_schema", "knobs", "expected"),
    [
        pytest.param(None, None, {}, "taskq", id="field default"),
        pytest.param(None, "from_shell", {}, "from_shell", id="process environment"),
        pytest.param("from_file", None, {}, "from_file", id="dotenv file"),
        pytest.param("from_file", "from_shell", {}, "from_shell", id="environment beats the file"),
        pytest.param(
            "from_file",
            "from_shell",
            {"DOTENV_OVERRIDE": "true"},
            "from_file",
            id="override lets the file win",
        ),
        pytest.param(
            "from_file",
            "from_shell",
            {"DOTENV_READ_ENVIRON": "false"},
            "from_file",
            id="read_environ off drops the environment",
        ),
    ],
)
async def test_ambient_schema_resolution_without_a_settings_object(
    file_schema: str | None,
    env_schema: str | None,
    knobs: dict[str, str],
    expected: str,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no settings object and no ``schema=``, the shared configuration
    cascade decides the schema exactly as ``WorkerSettings.load()`` resolves it:
    process environment, then the ``.env`` cascade (``DOTENV_OVERRIDE``
    flips that), then the field default.

    This is the client half of a two-sided contract: a worker fleet reading
    ``TASKQ_SCHEMA_NAME`` from one of these layers and a client ignoring it
    would enqueue into a schema no worker serves, and the only symptom is a
    bare timeout.
    """
    monkeypatch.delenv("TASKQ_SCHEMA_NAME", raising=False)
    dotenv_dir = tmp_path / "dotenv"
    dotenv_dir.mkdir()
    if file_schema is not None:
        (dotenv_dir / ".env").write_text(f"TASKQ_SCHEMA_NAME={file_schema}\n", encoding="utf-8")
    monkeypatch.setenv("DOTENV_DIR", str(dotenv_dir))
    for knob, value in knobs.items():
        monkeypatch.setenv(knob, value)
    if env_schema is not None:
        monkeypatch.setenv("TASKQ_SCHEMA_NAME", env_schema)
    _record_create_pool(monkeypatch)

    async with TaskQ(dsn=_DSN) as tq:
        assert tq.schema == expected


async def test_ambient_schema_ignores_a_malformed_unrelated_setting(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed setting the client never reads cannot fail its constructor:
    the schema resolves and validates on its own."""
    _record_create_pool(monkeypatch)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "from_shell")
    monkeypatch.setenv("TASKQ_ADMIN_PORT", "not-a-port")

    async with TaskQ(dsn=_DSN) as tq:
        assert tq.schema == "from_shell"


def test_an_invalid_ambient_schema_is_refused_at_construction(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed ``TASKQ_SCHEMA_NAME`` fails loudly here rather than being
    ignored: the worker's own load refuses the same value, so a client that
    fell back to its default would enqueue into a schema nobody serves."""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "invalid-schema")

    with pytest.raises(ValidationError, match="schema_name"):
        TaskQ(dsn=_DSN)


async def test_the_worker_settings_queues_reach_the_jobs_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A WorkerSettings keeps its runtime subclass, so the client's
    two-source queue rule still sees ``queues``/``queues_strict``."""
    _record_create_pool(monkeypatch)
    worker_settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": _DSN, "TASKQ_QUEUES": "email,reports", "TASKQ_QUEUES_STRICT": "true"}
    )

    async with TaskQ(settings=worker_settings) as tq:
        snapshot = tq._settings_snapshot  # pyright: ignore[reportPrivateUsage]  # Why: the snapshot's runtime class and the instance JobsClient was handed are the wiring under test; no public accessor exposes them.
        jobs_client = tq._client  # pyright: ignore[reportPrivateUsage]  # Why: same.

    assert isinstance(snapshot, WorkerSettings)
    assert snapshot.queues == ["email", "reports"]
    assert snapshot.queues_strict is True
    assert jobs_client is not None
    assert jobs_client._settings is snapshot  # pyright: ignore[reportPrivateUsage]  # Why: JobClient reads its queue rule off this exact object.


@_SETTINGS_FORMS
async def test_the_worker_liveness_setting_reaches_the_jobs_client(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    _record_create_pool(monkeypatch)
    settings = (
        _mapping(TASKQ_ADMIN_WORKER_LIVENESS_SECONDS="4321")
        if use_mapping
        else _loaded(TASKQ_ADMIN_WORKER_LIVENESS_SECONDS="4321")
    )

    async with TaskQ(settings=settings) as tq:
        jobs_client = tq._client  # pyright: ignore[reportPrivateUsage]  # Why: JobsClient's fleet-liveness window is read off the settings object it holds; that object is the wiring seam.
        assert jobs_client is not None
        jobs_settings = jobs_client._settings  # pyright: ignore[reportPrivateUsage]  # Why: same.

    assert jobs_settings is not None
    assert jobs_settings.admin_worker_liveness_seconds == 4321


@_SETTINGS_FORMS
async def test_the_idempotency_key_cap_setting_is_enforced_on_enqueue(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    _record_create_pool(monkeypatch)

    class _Payload(BaseModel):
        value: int = 0

    ref: ActorRef[_Payload, None] = ActorRef(
        name="idempotency_key_cap_actor",
        queue="default",
        fn=lambda _payload: None,
        wants_ctx=False,
        dependencies={},
        payload_type=_Payload,
        result_adapter=MagicMock(),
        retry=RetryPolicy(),
        result_ttl=None,
        max_pending=3,
    )

    settings = (
        _mapping(TASKQ_IDEMPOTENCY_KEY_MAX_BYTES="64")
        if use_mapping
        else _loaded(TASKQ_IDEMPOTENCY_KEY_MAX_BYTES="64")
    )
    async with TaskQ(settings=settings) as tq:
        with pytest.raises(ValueError, match="64 UTF-8 bytes"):
            await tq.enqueue(ref, _Payload(), idempotency_key="x" * 65)


@_SETTINGS_FORMS
async def test_the_actor_defaults_setting_reaches_the_jobs_client(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """``TASKQ_ACTOR_DEFAULTS`` crosses every non-environment settings form into
    the client's capacity cache, which is where the enqueue paths read it."""
    _record_create_pool(monkeypatch)
    settings = (
        _mapping(TASKQ_ACTOR_DEFAULTS="stored")
        if use_mapping
        else _loaded(TASKQ_ACTOR_DEFAULTS="stored")
    )

    async with TaskQ(settings=settings) as tq:
        jobs_client = tq._client  # pyright: ignore[reportPrivateUsage]  # Why: the capacity cache's mode is what every enqueue path resolves against; this client is the consumer under test.
        assert jobs_client is not None
        assert jobs_client._capacity_cache.actor_defaults == "stored"  # pyright: ignore[reportPrivateUsage]  # Why: same.


async def test_the_actor_defaults_environment_variable_reaches_the_jobs_client(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ``settings=None`` path folds the documented env channel in, so an
    operator setting only ``TASKQ_ACTOR_DEFAULTS`` gets stored defaults."""
    _record_create_pool(monkeypatch)
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_ACTOR_DEFAULTS", "stored")

    async with TaskQ(dsn=_DSN) as tq:
        jobs_client = tq._client  # pyright: ignore[reportPrivateUsage]  # Why: the capacity cache's mode is the wiring under test.
        assert jobs_client is not None
        assert jobs_client._capacity_cache.actor_defaults == "stored"  # pyright: ignore[reportPrivateUsage]  # Why: same.


async def test_worker_settings_carry_the_actor_defaults_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker deployment configures the fleet's clients and its own
    sub-job fan-out from the same ``WorkerSettings`` value."""
    _record_create_pool(monkeypatch)
    worker_settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": _DSN, "TASKQ_ACTOR_DEFAULTS": "stored"}
    )

    async with TaskQ(settings=worker_settings) as tq:
        jobs_client = tq._client  # pyright: ignore[reportPrivateUsage]  # Why: the capacity cache's mode is the wiring under test.
        assert jobs_client is not None
        assert jobs_client._capacity_cache.actor_defaults == "stored"  # pyright: ignore[reportPrivateUsage]  # Why: same.

    assert worker_settings.actor_defaults == "stored"


# ── Redis configuration ───────────────────────────────────────────────


@_SETTINGS_FORMS
async def test_the_settings_redis_configuration_builds_the_client(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    overrides = {"TASKQ_REDIS_URL": "redis://cache:6379/2", "TASKQ_REDIS_PROTOCOL": "2"}
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    tq = TaskQ(settings=settings)
    assert tq.redis_configured is True

    async with tq:
        assert builds == [("redis://cache:6379/2", 2)]
        assert tq.redis_client is not None


async def test_an_explicit_redis_url_and_protocol_win_over_the_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    settings = _loaded(TASKQ_REDIS_URL="redis://settings:6379/0", TASKQ_REDIS_PROTOCOL="2")

    async with TaskQ(
        settings=settings,
        redis_url="redis://explicit:6379/1",
        redis_protocol=3,
    ):
        assert builds == [("redis://explicit:6379/1", 3)]

    # The overrides landed on the client's snapshot, never on the caller's instance.
    assert str(settings.redis_url) == "redis://settings:6379/0"
    assert settings.redis_protocol == 2


async def test_a_caller_owned_redis_client_suppresses_the_settings_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    caller_client = _FakeRedis()
    settings = _loaded(TASKQ_REDIS_URL="redis://settings:6379/0")

    tq = TaskQ(settings=settings, redis_client=caller_client)
    assert tq.redis_configured is True

    async with tq:
        assert tq.redis_client is caller_client
        assert builds == []


@pytest.mark.parametrize(
    ("taskq_kwargs", "match"),
    [
        pytest.param({"redis_url": ""}, "non-empty URL", id="blank_redis_url"),
        pytest.param({"redis_protocol": 2}, "requires 'redis_url'", id="protocol_without_a_url"),
    ],
)
def test_invalid_redis_arguments_are_still_refused(
    taskq_kwargs: dict[str, Any],
    match: str,
) -> None:
    with pytest.raises(ValueError, match=match):
        TaskQ(settings=_loaded(), **taskq_kwargs)


def test_a_blank_redis_url_in_a_settings_mapping_is_refused() -> None:
    with pytest.raises(ValueError, match="non-empty URL"):
        TaskQ(settings={"pg_dsn": _DSN, "redis_url": ""})


@_SETTINGS_FORMS
def test_settings_redis_protocol_without_any_redis_url_is_refused(use_mapping: bool) -> None:
    settings = (
        _mapping(TASKQ_REDIS_PROTOCOL="2") if use_mapping else _loaded(TASKQ_REDIS_PROTOCOL="2")
    )
    with pytest.raises(ValueError, match="requires 'redis_url'"):
        TaskQ(settings=settings)


@_SETTINGS_FORMS
async def test_postgres_only_settings_without_redis_protocol_opens_cleanly(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    settings = _mapping() if use_mapping else _loaded()

    tq = TaskQ(settings=settings)
    assert tq.redis_configured is False
    async with tq:
        assert tq.redis_client is None

    assert builds == []


@_SETTINGS_FORMS
async def test_settings_redis_protocol_pairs_with_an_explicit_redis_url(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    settings = (
        _mapping(TASKQ_REDIS_PROTOCOL="2") if use_mapping else _loaded(TASKQ_REDIS_PROTOCOL="2")
    )

    async with TaskQ(settings=settings, redis_url="redis://explicit:6379/1"):
        pass

    assert builds == [("redis://explicit:6379/1", 2)]


@_SETTINGS_FORMS
async def test_caller_owned_redis_client_suppresses_settings_redis_protocol_without_url(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    caller_client = _FakeRedis()
    settings = (
        _mapping(TASKQ_REDIS_PROTOCOL="2") if use_mapping else _loaded(TASKQ_REDIS_PROTOCOL="2")
    )

    async with TaskQ(settings=settings, redis_client=caller_client) as tq:
        assert tq.redis_client is caller_client

    assert builds == []


def test_redis_protocol_with_a_caller_owned_client_is_refused() -> None:
    with pytest.raises(ValueError, match="caller-owned 'redis_client'"):
        TaskQ(settings=_loaded(), redis_client=_FakeRedis(), redis_protocol=3)


# ── Explicit Redis opt-out ─────────────────────────────────


@_SETTINGS_FORMS
async def test_enable_redis_false_suppresses_the_settings_redis_without_mutating_it(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """An embedder sharing one settings object (or running where the broker is
    configured) opts out without touching it: no client is built, and a loaded
    settings instance is left exactly as the caller wrote it."""
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    overrides = {"TASKQ_REDIS_URL": "redis://cache:6379/2", "TASKQ_REDIS_PROTOCOL": "2"}
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    tq = TaskQ(settings=settings, enable_redis=False)
    assert tq.redis_configured is False

    async with tq:
        assert tq.redis_client is None

    assert builds == []
    if use_mapping:
        assert settings == _mapping(**overrides)
    else:
        assert isinstance(settings, TaskQSettings)
        assert str(settings.redis_url) == "redis://cache:6379/2"
        assert settings.redis_protocol == 2


@_SETTINGS_FORMS
async def test_enable_redis_false_suppresses_a_settings_protocol_without_a_url(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """A protocol with no endpoint is refused for a Redis client, and moot for
    one that opted out: the opt-out clears both before validation."""
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    settings = (
        _mapping(TASKQ_REDIS_PROTOCOL="2") if use_mapping else _loaded(TASKQ_REDIS_PROTOCOL="2")
    )

    async with TaskQ(settings=settings, enable_redis=False) as tq:
        assert tq.redis_client is None

    assert builds == []


async def test_enable_redis_false_suppresses_invalid_mapping_redis_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The opt-out is decided before the mapping is validated, so an unused raw
    endpoint cannot reject a client that will never dial it."""
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)

    async with TaskQ(
        settings={
            "pg_dsn": _DSN,
            "redis_url": "http://not-redis",
            "redis_protocol": "not-a-number",
        },
        enable_redis=False,
    ) as tq:
        assert tq.redis_client is None

    assert builds == []


async def test_enable_redis_false_suppresses_the_ambient_redis_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no settings object the ambient cascade is the only configuration
    source, and the opt-out reaches it too: TASKQ_REDIS_URL is not dialled."""
    monkeypatch.setenv("TASKQ_REDIS_URL", "redis://ambient:6379/0")
    monkeypatch.setenv("TASKQ_REDIS_PROTOCOL", "3")
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)

    async with TaskQ(dsn=_DSN, enable_redis=False) as tq:
        assert tq.redis_client is None

    assert builds == []


@pytest.mark.parametrize(
    ("taskq_kwargs", "named"),
    [
        pytest.param({"redis_url": "redis://cache:6379/0"}, "redis_url", id="redis_url"),
        pytest.param({"redis_client": _FakeRedis()}, "redis_client", id="redis_client"),
        pytest.param({"redis_factory": _redis_factory_double()}, "redis_factory", id="factory"),
        pytest.param({"redis_provider": _RedisProvider()}, "redis_provider", id="provider"),
        pytest.param({"redis_protocol": 2}, "redis_protocol", id="redis_protocol"),
    ],
)
def test_enable_redis_false_refuses_every_explicit_redis_argument(
    taskq_kwargs: dict[str, Any], named: str
) -> None:
    """Passing a Redis source beside the opt-out contradicts the decision, so it
    is refused by name rather than silently ignored."""
    with pytest.raises(ValueError, match=rf"enable_redis=False.*{named}"):
        TaskQ(settings=_loaded(), enable_redis=False, **taskq_kwargs)


@pytest.mark.parametrize("not_a_bool", [1, "false", None], ids=["int", "str", "none"])
def test_enable_redis_must_be_a_bool(not_a_bool: object) -> None:
    with pytest.raises(TypeError, match="enable_redis"):
        TaskQ(settings=_loaded(), enable_redis=not_a_bool)  # type: ignore[arg-type]  # Why: the refused values are the behaviour under test.


# ── Deferred owned-Redis open ─────────────────────────────────────────


@pytest.mark.parametrize("not_a_bool", [1, "true", None], ids=["int", "str", "none"])
def test_lazy_redis_open_must_be_a_bool(
    not_a_bool: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The flag decides whether an unreachable broker can fail the open, so a
    truthy non-bool is refused before either provider factory is built."""
    pg_factory = MagicMock()
    redis_factory = MagicMock()
    monkeypatch.setattr("taskq.auth.make_pg_pool_factory", pg_factory)
    monkeypatch.setattr("taskq.auth.make_redis_client_factory", redis_factory)

    with pytest.raises(TypeError, match="lazy_redis_open"):
        TaskQ(
            dsn=_DSN,
            pg_provider=_Provider(),
            redis_url="redis://cache:6379/0",
            redis_provider=_RedisProvider(),
            lazy_redis_open=not_a_bool,  # type: ignore[arg-type]  # Why: the refused values are the behaviour under test.
        )

    pg_factory.assert_not_called()
    redis_factory.assert_not_called()


def test_lazy_redis_open_is_refused_beside_the_redis_opt_out() -> None:
    """Deferring the open of a Redis client and opting out of Redis entirely
    contradict each other."""
    with pytest.raises(ValueError, match=r"enable_redis=False.*lazy_redis_open"):
        TaskQ(settings=_loaded(), enable_redis=False, lazy_redis_open=True)


def test_lazy_redis_open_is_refused_beside_a_caller_owned_client() -> None:
    """TaskQ never initializes a caller-owned handle, so there is no eager step
    to defer and the combination is a misconfiguration."""
    with pytest.raises(ValueError, match=r"lazy_redis_open=True.*redis_client"):
        TaskQ(settings=_loaded(), redis_client=_FakeRedis(), lazy_redis_open=True)


def test_lazy_redis_open_requires_an_owned_redis_source() -> None:
    """A Postgres-only client has no client to open lazily."""
    with pytest.raises(ValueError, match="requires a Redis client TaskQ owns"):
        TaskQ(settings=_loaded(), lazy_redis_open=True)
    with pytest.raises(ValueError, match="requires a Redis client TaskQ owns"):
        TaskQ(dsn=_DSN, lazy_redis_open=True)


@_SETTINGS_FORMS
def test_lazy_redis_open_ignores_an_ambient_url_without_a_provider(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """An ordinary client never resolves the ambient Redis URL at construction,
    so it is not an owned source the flag could defer."""
    monkeypatch.setenv("TASKQ_REDIS_URL", "redis://ambient:6379/0")
    settings = _mapping() if use_mapping else _loaded()

    with pytest.raises(ValueError, match="requires a Redis client TaskQ owns"):
        TaskQ(settings=settings, lazy_redis_open=True)
    with pytest.raises(ValueError, match="requires a Redis client TaskQ owns"):
        TaskQ(dsn=_DSN, lazy_redis_open=True)


def test_lazy_redis_open_keeps_the_provider_endpoint_error_specific(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A provider with no endpoint is refused by its own, more specific error
    before the lazy-flag source check can reword it."""
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    with pytest.raises(ValueError, match="redis_provider' requires 'redis_url'"):
        TaskQ(settings=_loaded(), redis_provider=_RedisProvider(), lazy_redis_open=True)


@pytest.mark.parametrize(
    "redis_kwargs",
    [
        pytest.param({"redis_url": "redis://cache:6379/0"}, id="explicit_redis_url"),
        pytest.param(
            {"settings": _loaded(TASKQ_REDIS_URL="redis://settings:6379/0")},
            id="settings_redis_url",
        ),
        pytest.param({"redis_factory": _redis_factory_double()}, id="redis_factory"),
    ],
)
def test_lazy_redis_open_accepts_every_owned_redis_source(redis_kwargs: dict[str, Any]) -> None:
    tq = TaskQ(dsn=_DSN, lazy_redis_open=True, **redis_kwargs)

    assert tq.redis_configured is True


def test_lazy_redis_open_accepts_the_provider_sugar_with_an_ambient_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The provider resolves its endpoint at construction and the credential is
    fetched per factory call, so opting in fetches nothing up front."""
    monkeypatch.setenv("TASKQ_REDIS_URL", "rediss://ambient:6380/0")
    collapses = _record_redis_factories(monkeypatch)
    provider = _RedisProvider()

    tq = TaskQ(dsn=_DSN, redis_provider=provider, lazy_redis_open=True)

    assert tq.redis_configured is True
    assert len(collapses) == 1
    assert provider.calls == 0, "the preflight belongs to the factory call, not construction"


# ── Credential-backed Redis factories ──────────────────────


@_SETTINGS_FORMS
async def test_a_redis_factory_suppresses_the_settings_redis_configuration(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """A factory owns the whole Redis client, so the settings' endpoint and
    protocol must not also build one (and must not be validated to do so)."""
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)
    overrides = {"TASKQ_REDIS_URL": "redis://settings:6379/0", "TASKQ_REDIS_PROTOCOL": "2"}
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    tq = TaskQ(settings=settings, redis_factory=_redis_factory_double())
    assert tq.redis_configured is True

    async with tq:
        assert tq.redis_client is not None

    assert builds == []
    if not use_mapping:
        assert isinstance(settings, TaskQSettings)
        assert str(settings.redis_url) == "redis://settings:6379/0"


async def test_a_redis_factory_suppresses_invalid_mapping_redis_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _record_create_pool(monkeypatch)
    builds = _record_redis_builds(monkeypatch)

    async with TaskQ(
        settings={
            "pg_dsn": _DSN,
            "redis_url": "http://not-redis",
            "redis_protocol": "not-a-number",
        },
        redis_factory=_redis_factory_double(),
    ) as tq:
        assert tq.redis_client is not None

    assert builds == []


@pytest.mark.parametrize(
    ("taskq_kwargs", "message"),
    [
        pytest.param(
            {"redis_url": "redis://cache:6379/0"}, "'redis_factory' or 'redis_url'", id="redis_url"
        ),
        pytest.param(
            {"redis_client": _FakeRedis()}, "'redis_factory' or 'redis_client'", id="redis_client"
        ),
        pytest.param(
            {"redis_provider": _RedisProvider()},
            "'redis_factory' or 'redis_provider'",
            id="provider",
        ),
        pytest.param(
            {"redis_protocol": 2},
            "'redis_protocol' cannot be used with 'redis_factory'",
            id="protocol",
        ),
    ],
)
def test_a_redis_factory_is_mutually_exclusive_with_every_other_redis_source(
    taskq_kwargs: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        TaskQ(settings=_loaded(), redis_factory=_redis_factory_double(), **taskq_kwargs)


@_SETTINGS_FORMS
async def test_a_redis_provider_collapses_the_settings_endpoint_into_a_factory(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """``redis_provider`` is sugar over the factory the worker fleet builds:
    the resolved endpoint and protocol arrive there, and the client serves the
    client that factory produces."""
    _record_create_pool(monkeypatch)
    collapses = _record_redis_factories(monkeypatch)
    provider = _RedisProvider()
    overrides = {"TASKQ_REDIS_URL": "rediss://cache:6380/1", "TASKQ_REDIS_PROTOCOL": "3"}
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    tq = TaskQ(settings=settings, redis_provider=provider)
    assert tq.redis_configured is True

    async with tq:
        assert tq.redis_client is not None

    assert collapses == [{"url": "rediss://cache:6380/1", "provider": provider, "protocol": 3}]


async def test_explicit_redis_arguments_are_the_ones_the_provider_factory_gets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _record_create_pool(monkeypatch)
    collapses = _record_redis_factories(monkeypatch)
    settings = _loaded(TASKQ_REDIS_URL="rediss://settings:6380/0", TASKQ_REDIS_PROTOCOL="3")

    async with TaskQ(
        settings=settings,
        redis_provider=_RedisProvider(),
        redis_url="rediss://explicit:6380/9",
        redis_protocol=2,
    ) as tq:
        assert tq.redis_client is not None

    assert collapses[0]["url"] == "rediss://explicit:6380/9"
    assert collapses[0]["protocol"] == 2


async def test_a_redis_provider_resolves_the_ambient_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no settings object the provider still gets a broker: the ambient
    cascade supplies the endpoint and protocol, and an unrelated malformed
    setting is never read on the way."""
    monkeypatch.setenv("TASKQ_REDIS_URL", "rediss://ambient:6380/4")
    monkeypatch.setenv("TASKQ_REDIS_PROTOCOL", "3")
    monkeypatch.setenv("TASKQ_ADMIN_PORT", "not-a-port")
    collapses = _record_redis_factories(monkeypatch)

    TaskQ(dsn=_DSN, redis_provider=_RedisProvider())

    assert collapses[0]["url"] == "rediss://ambient:6380/4"
    assert collapses[0]["protocol"] == 3


async def test_a_dual_provider_client_keeps_the_ambient_redis_protocol(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The PG provider sugar resolves its own settings, and that resolution must
    not drop the ambient Redis protocol the Redis provider needs."""
    monkeypatch.setenv("TASKQ_REDIS_URL", "rediss://ambient:6380/4")
    monkeypatch.setenv("TASKQ_REDIS_PROTOCOL", "3")
    collapses = _record_redis_factories(monkeypatch)

    TaskQ(dsn=_DSN, pg_provider=_Provider(), redis_provider=_RedisProvider())

    assert collapses[0]["url"] == "rediss://ambient:6380/4"
    assert collapses[0]["protocol"] == 3


async def test_a_caller_owned_pool_still_resolves_the_ambient_redis_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller-owned pool states no DSN, which must not cost the Redis
    provider its ambient endpoint or wire protocol."""
    monkeypatch.setenv("TASKQ_REDIS_URL", "rediss://ambient:6380/4")
    monkeypatch.setenv("TASKQ_REDIS_PROTOCOL", "3")
    collapses = _record_redis_factories(monkeypatch)

    TaskQ(pool=_FakePool(), redis_provider=_RedisProvider())  # type: ignore[arg-type]  # Why: duck-typed pool; construction only.

    assert collapses[0]["url"] == "rediss://ambient:6380/4"
    assert collapses[0]["protocol"] == 3


def test_a_redis_provider_without_any_endpoint_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    with pytest.raises(ValueError, match="redis_provider' requires 'redis_url'"):
        TaskQ(settings=_loaded(), redis_provider=_RedisProvider())
    with pytest.raises(ValueError, match="redis_provider' requires 'redis_url'"):
        TaskQ(dsn=_DSN, redis_provider=_RedisProvider())


@pytest.mark.parametrize(
    ("taskq_kwargs", "message"),
    [
        pytest.param(
            {"redis_client": _FakeRedis()}, "'redis_provider' or 'redis_client'", id="redis_client"
        ),
        pytest.param(
            {"redis_factory": _redis_factory_double()},
            "'redis_factory' or 'redis_provider'",
            id="redis_factory",
        ),
    ],
)
def test_a_redis_provider_is_mutually_exclusive_with_a_handle_or_factory(
    taskq_kwargs: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        TaskQ(
            settings=_loaded(TASKQ_REDIS_URL="rediss://cache:6380/0"),
            redis_provider=_RedisProvider(),
            **taskq_kwargs,
        )


# ── Connection-source precedence ──────────────────────────────────────


@_SETTINGS_FORMS
async def test_the_settings_pooled_dsn_is_the_dial_target(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    captured = _record_create_pool(monkeypatch)
    overrides = {
        "TASKQ_PG_DSN": "postgresql://base@base/db",
        "TASKQ_PG_DSN_DIRECT": "postgresql://direct@direct/db",
        "TASKQ_PG_DSN_POOLED": "postgresql://pooled@pooled/db",
    }
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    async with TaskQ(settings=settings):
        pass

    assert captured["dsn"] == "postgresql://pooled@pooled/db"


async def test_an_explicit_dsn_wins_over_the_settings_split_dsns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _record_create_pool(monkeypatch)
    settings = _loaded(
        TASKQ_PG_DSN_DIRECT="postgresql://direct@direct/db",
        TASKQ_PG_DSN_POOLED="postgresql://pooled@pooled/db",
    )

    async with TaskQ(settings=settings, dsn="postgresql://explicit@explicit/db"):
        pass

    assert captured["dsn"] == "postgresql://explicit@explicit/db"


async def test_an_explicit_dsn_replaces_mapping_endpoints_before_tls_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Split DSNs in a mapping are not dialled once ``dsn=`` is explicit,
    so their TLS mismatch cannot reject the actual explicit endpoint."""
    captured = _record_create_pool(monkeypatch)
    settings = {
        "pg_dsn_direct": _DSN,
        "pg_dsn_pooled": _DSN,
        "pg_direct_tls": "true",
    }

    async with TaskQ(settings=settings, dsn=_TLS_DSN):
        pass

    assert captured["dsn"] == _TLS_DSN
    assert captured["direct_tls"] is True


def test_an_explicit_dsn_is_validated_against_the_settings_direct_tls_mode() -> None:
    """The explicit DSN is the endpoint that gets dialled, so the settings'
    direct-TLS declaration must agree with it - not with the DSN the settings
    were originally loaded for."""
    settings = _loaded(TASKQ_PG_DSN=_TLS_DSN, TASKQ_PG_DIRECT_TLS="true")

    with pytest.raises(ValueError, match="TASKQ_PG_DIRECT_TLS"):
        TaskQ(settings=settings, dsn=_DSN)


def test_settings_without_a_dsn_and_no_connection_source_are_refused() -> None:
    with pytest.raises(ValueError, match="declares no Postgres DSN"):
        TaskQ(settings=TaskQSettings.load_from_dict({}))


@_SETTINGS_FORMS
def test_pg_provider_derives_its_dsn_and_topology_from_the_settings(
    monkeypatch: pytest.MonkeyPatch, use_mapping: bool
) -> None:
    """``pg_provider`` sugar reads the snapshot: the settings' resolved DSN
    stands in for ``dsn=``, and the pooler/TLS/cache/lifecycle knobs it bakes
    into the factory come from the same settings the client will use."""
    recorded_args: tuple[Any, ...] = ()
    recorded_kwargs: dict[str, Any] = {}

    def _recording_factory(*args: Any, **kwargs: Any) -> Any:
        nonlocal recorded_args
        recorded_args = args
        recorded_kwargs.update(kwargs)

        async def _open_pool() -> _FakePool:
            return _FakePool()

        return _open_pool

    monkeypatch.setattr("taskq.auth.make_pg_pool_factory", _recording_factory)
    overrides = {
        "TASKQ_PG_DSN": _TLS_DSN,
        "TASKQ_PG_IS_POOLED": "true",
        "TASKQ_PG_DIRECT_TLS": "true",
        "TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS": "20000",
    }
    settings = _mapping(**overrides) if use_mapping else _loaded(**overrides)

    TaskQ(settings=settings, pg_provider=_Provider())

    assert recorded_args[0] == _TLS_DSN
    assert recorded_kwargs["direct_tls"] is True
    assert recorded_kwargs["statement_cache_size"] == 0
    assert recorded_kwargs["max_cached_statement_lifetime"] == 0
    assert recorded_kwargs["command_timeout"] == 25.0
    assert recorded_kwargs["pool_min_size"] == 0
    # No explicit interval, so the sugar declares the lease-driven schedule the
    # client adopts: one instance, nothing wrapped around it.
    declared = recorded_kwargs["reload_schedule"]
    assert isinstance(declared, ReloadSchedule)
    assert declared.configured is None
    assert declared.sources == ()
    assert callable(recorded_kwargs["lifecycle_kwargs"])


def test_pg_provider_forwards_a_caller_supplied_schedule_and_lifecycle_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The provider sugar hands the caller's own ``reload_schedule=`` and
    ``lifecycle_kwargs=`` to the factory it builds instead of the
    settings-derived defaults: the caller's lease ledger and pool lifecycle are
    what the client runs on."""
    recorded_kwargs: dict[str, Any] = {}

    def _recording_factory(*_args: Any, **kwargs: Any) -> Any:
        recorded_kwargs.update(kwargs)

        async def _open_pool() -> _FakePool:
            return _FakePool()

        return _open_pool

    def lifecycle() -> PoolLifecycleKwargs:
        return PoolLifecycleKwargs(
            max_inactive_connection_lifetime=42.0, max_queries=7, timeout=3.0
        )

    monkeypatch.setattr("taskq.auth.make_pg_pool_factory", _recording_factory)
    schedule = ReloadSchedule(configured=600.0, cap_by_lease=True)

    TaskQ(
        settings=_mapping(),
        pg_provider=_Provider(),
        reload_schedule=schedule,
        lifecycle_kwargs=lifecycle,
    )

    assert recorded_kwargs["reload_schedule"] is schedule
    assert recorded_kwargs["lifecycle_kwargs"] is lifecycle


async def test_a_caller_owned_pool_skips_endpoint_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller-owned pool dials nothing, so the direct-TLS rule has no
    endpoint to judge (``CallerOwnedPoolSettings`` semantics). Only that model
    accepts the conflicting settings below; the client must not re-judge them."""

    def _never_build(*_args: Any, **_kwargs: Any) -> _FakePool:
        raise AssertionError("a caller-owned pool must not make TaskQ build one")

    monkeypatch.setattr(asyncpg, "create_pool", _never_build)
    settings = CallerOwnedPoolSettings.load_from_dict(
        {"TASKQ_PG_DSN": f"{_DSN}?sslmode=disable", "TASKQ_PG_DIRECT_TLS": "true"}
    )

    async with TaskQ(pool=_FakePool(), settings=settings) as tq:
        assert tq.schema == "taskq"


@pytest.mark.parametrize("connection_source", ["pool", "pool_factory"])
async def test_a_mapping_with_caller_owned_connections_uses_caller_owned_semantics(
    connection_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _record_create_pool(monkeypatch)

    async def _factory() -> _FakePool:
        return _FakePool()

    source_kwargs: dict[str, Any] = (
        {"pool": _FakePool()} if connection_source == "pool" else {"pool_factory": _factory}
    )
    async with TaskQ(
        **source_kwargs,
        settings={"pg_dsn": f"{_DSN}?sslmode=disable", "pg_direct_tls": "true"},
    ):
        pass

    assert captured == {}


# ── Snapshot discipline ───────────────────────────────────────────────


async def test_construction_and_open_leave_the_callers_settings_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _record_create_pool(monkeypatch)
    settings = _loaded(TASKQ_SCHEMA_NAME="frozen", TASKQ_POOL_MAX_QUERIES="77")
    before = {name: getattr(settings, name) for name in TaskQSettings.get_fields()}

    async with TaskQ(settings=settings, schema="overridden"):
        pass

    after = {name: getattr(settings, name) for name in TaskQSettings.get_fields()}
    assert after == before


async def test_a_supplied_settings_object_reads_no_environment_or_dotenv_cascade(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A supplied settings object is already loaded: construction and every
    open must ignore conflicting or malformed ambient configuration and work
    with the ``.env`` cascade unavailable."""

    def _refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a supplied settings object must not read the .env cascade")

    monkeypatch.setattr("taskq.settings.read_env_files", _refuse)
    monkeypatch.setenv("TASKQ_ADMIN_PORT", "not-a-port")
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient")
    captured = _record_create_pool(monkeypatch)

    tq = TaskQ(settings=_loaded(TASKQ_SCHEMA_NAME="frozen"))
    async with tq:
        assert tq.schema == "frozen"
    async with tq:
        assert tq.schema == "frozen"

    assert captured["dsn"] == _DSN


async def test_the_environment_moving_after_construction_does_not_move_the_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _record_create_pool(monkeypatch)
    settings = _loaded(
        TASKQ_SCHEMA_NAME="frozen",
        TASKQ_POOL_MAX_QUERIES="77",
        TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS="12000",
    )
    tq = TaskQ(settings=settings)

    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient")
    monkeypatch.setenv("TASKQ_POOL_MAX_QUERIES", "1")
    monkeypatch.setenv("TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS", "5000")

    async with tq:
        assert tq.schema == "frozen"
        deps = tq._deps  # pyright: ignore[reportPrivateUsage]  # Why: the backend's lock budgets are only observable at this seam.
        assert deps is not None
        assert deps.settings.max_pending_lock_timeout_ms == 12000.0

    assert captured["max_queries"] == 77


async def test_mutating_or_reloading_the_callers_settings_does_not_move_the_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = _record_create_pool(monkeypatch)
    settings = _loaded(TASKQ_SCHEMA_NAME="frozen", TASKQ_POOL_MAX_QUERIES="77")
    tq = TaskQ(settings=settings)

    settings.schema_name = "mutated"
    settings.pool_max_queries = 5
    # reload() republishes a fresh load onto the caller's instance; the
    # client's snapshot must be past its reach. Disable ambient inputs so a
    # developer's TASKQ_* shell cannot make the reload itself fail.
    settings.reload(read_dotfiles=False, read_environ=False)

    async with tq:
        assert tq.schema == "frozen"

    assert captured["max_queries"] == 77


async def test_the_frozen_snapshot_is_reused_across_a_failed_open_and_reopens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dials: list[dict[str, Any]] = []

    def _create_pool(*_args: Any, **kwargs: Any) -> _FakePool:
        dials.append(dict(kwargs))
        if len(dials) == 1:
            raise RuntimeError("simulated first dial failure")
        return _FakePool()

    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    tq = TaskQ(settings=_loaded(TASKQ_SCHEMA_NAME="frozen", TASKQ_POOL_MAX_QUERIES="77"))

    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient")
    monkeypatch.setenv("TASKQ_POOL_MAX_QUERIES", "1")

    with pytest.raises(RuntimeError, match="simulated first dial failure"):
        await tq.open()

    async with tq:
        assert tq.schema == "frozen"
    async with tq:
        assert tq.schema == "frozen"

    assert [dial["dsn"] for dial in dials] == [_DSN, _DSN, _DSN]
    assert [dial["max_queries"] for dial in dials] == [77, 77, 77]


async def test_two_clients_from_one_settings_instance_stay_isolated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One process, two clients, one settings object: each client's explicit
    overrides stay on its own snapshot, and the shared knobs still apply."""
    dials: list[dict[str, Any]] = []

    def _create_pool(*_args: Any, **kwargs: Any) -> _FakePool:
        dials.append(dict(kwargs))
        return _FakePool()

    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    settings = _loaded(TASKQ_SCHEMA_NAME="shared", TASKQ_POOL_MAX_QUERIES="77")
    first = TaskQ(settings=settings, schema="first")
    second = TaskQ(settings=settings, schema="second")

    async with first, second:
        assert (first.schema, second.schema) == ("first", "second")

    assert [dial["max_queries"] for dial in dials] == [77, 77]
    assert settings.schema_name == "shared"


# ── Settings field outside the client's wiring ────────────────────────


@pytest.mark.parametrize(
    ("taskq_kwargs", "expected_interval"),
    [
        pytest.param({}, None, id="settings_reload_interval_is_not_honoured"),
        pytest.param({"reload_interval": 5.0}, 5.0, id="explicit_argument_is_honoured"),
    ],
)
async def test_reload_interval_comes_from_the_argument_not_the_settings(
    taskq_kwargs: dict[str, Any],
    expected_interval: float | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``reload_interval`` is a constructor/factory-driven cadence: a settings
    value must not arm client rotation behind the caller's back."""

    async def _factory() -> _FakePool:
        return _FakePool()

    with structlog.testing.capture_logs() as logs:
        tq = TaskQ(
            settings=_loaded(TASKQ_RELOAD_INTERVAL="5"),
            pool_factory=_factory,
            **taskq_kwargs,
        )
        async with tq:
            pass

    armed = [entry for entry in logs if entry["event"] == "client-credential-rotation-armed"]
    if expected_interval is None:
        assert armed == [], "a settings-only reload_interval must not arm client rotation"
    else:
        assert [entry["reload_interval"] for entry in armed] == [expected_interval]
