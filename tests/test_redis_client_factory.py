"""Pins for ``build_redis_client`` — the kwargs TaskQ builds its own clients with.

Born from the redis exposure audit: every client TaskQ builds internally
carries the resilience kwargs (health checks, TCP keepalive on TCP URLs, a
real Retry with ``retry_on_error``, and the socket/connect timeouts pinned
to redis-py 8.x's own asyncio defaults — bound-pins, see the builder's
docstring for why the fail-closed wall depends on them). The scheme pin:
redis-py's ``from_url`` lets a caller-supplied ``connection_class=``
overwrite its own scheme detection, so the fork-guard class the builder
passes must itself resolve the URL's scheme (``rediss://`` → TLS,
``unix://`` → the socket class). The no-bare-``from_url`` construction pin
lives in ``tests/test_redis_construction_pin.py``.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from redis.asyncio import Connection as RedisAsyncConnection
from redis.asyncio import SSLConnection as RedisAsyncSSLConnection
from redis.asyncio import UnixDomainSocketConnection as RedisAsyncUnixDomainSocketConnection
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from taskq._forkguard import guarded_redis_connection_class
from taskq._redis_client import (
    HEALTH_CHECK_INTERVAL_SECS,
    RETRY_RETRIES,
    SOCKET_CONNECT_TIMEOUT_SECS,
    SOCKET_TIMEOUT_SECS,
    build_redis_client,
    build_redis_resilience_kwargs,
    validate_redis_protocol,
)

_SRC = Path(__file__).resolve().parents[1] / "src" / "taskq"


def test_build_redis_client_sets_resilience_kwargs() -> None:
    client = build_redis_client("redis://localhost:6379/0")

    kwargs = client.connection_pool.connection_kwargs
    assert kwargs["health_check_interval"] == 30
    assert kwargs["socket_keepalive"] is True

    retry = kwargs["retry"]
    assert isinstance(retry, Retry)
    # one attempt (see RETRY_RETRIES): the retry buys the reconnect, never
    # the outage — a fatter budget measured starving the worker dispatcher's
    # funded tick on real CI runners (pr #647).
    assert retry.get_retries() == 1
    # `_backoff` is private but the only accessor redis-py exposes; pin the
    # class so a silent swap to NoBackoff (retry = immediate re-fire into a
    # dead broker) fails loudly.
    assert isinstance(retry._backoff, ExponentialBackoff)

    assert set(kwargs["retry_on_error"]) == {RedisConnectionError, RedisTimeoutError}


def test_build_redis_client_keeps_fork_guard_connection_class() -> None:
    client = build_redis_client("redis://localhost:6379/0")

    assert client.connection_pool.connection_class is guarded_redis_connection_class()
    assert isinstance(client.connection_pool.connection_class(), RedisAsyncConnection)


@pytest.mark.parametrize(
    ("url", "expected_base"),
    [
        ("rediss://localhost:6380/0", RedisAsyncSSLConnection),
        ("REDISS://localhost:6380/0", RedisAsyncSSLConnection),
        ("rediss://localhost:6380/0?ssl_cert_reqs=required", RedisAsyncSSLConnection),
        ("unix:///var/run/redis/redis.sock", RedisAsyncUnixDomainSocketConnection),
        ("redis://localhost:6379/0", RedisAsyncConnection),
    ],
    ids=["rediss", "rediss_uppercase", "rediss_with_ssl_query", "unix", "redis"],
)
def test_build_redis_client_selects_scheme_appropriate_connection_class(
    url: str,
    expected_base: type[object],
) -> None:
    client = build_redis_client(url)

    conn_cls = client.connection_pool.connection_class
    assert issubclass(conn_cls, expected_base)
    if expected_base is RedisAsyncConnection:
        assert not issubclass(conn_cls, RedisAsyncSSLConnection)
        assert not issubclass(conn_cls, RedisAsyncUnixDomainSocketConnection)
    connection = client.connection_pool.make_connection()
    assert isinstance(connection, expected_base)


def test_build_redis_client_omits_tcp_keepalive_on_unix_urls() -> None:
    # socket_keepalive is a TCP socket option; UnixDomainSocketConnection
    # subclasses AbstractConnection directly (not TCP Connection), so the
    # kwarg would make make_connection() raise - the builder must omit it
    # on unix://. The TCP half of the pin (keepalive present on redis://)
    # is test_build_redis_client_sets_resilience_kwargs above.
    kwargs = build_redis_client(
        "unix:///var/run/redis/redis.sock"
    ).connection_pool.connection_kwargs
    assert "socket_keepalive" not in kwargs


def test_build_redis_client_decode_responses_passthrough() -> None:
    default_client = build_redis_client("redis://localhost:6379/0")
    decoded_client = build_redis_client("redis://localhost:6379/0", decode_responses=True)

    assert default_client.connection_pool.connection_kwargs["decode_responses"] is False
    assert decoded_client.connection_pool.connection_kwargs["decode_responses"] is True


def test_build_redis_client_pins_socket_timeout() -> None:
    # A bound-pin, not an absence: redis-py 8.x's asyncio Connection already
    # defaults socket_timeout to 5s (redis._defaults.DEFAULT_SOCKET_TIMEOUT),
    # and the fail-closed surfaces' bounded wall depends on it — the rate
    # limiter's with_pg_fallback wraps its redis call in no app-level
    # wait_for, so against a black-holed broker the socket timeout is the
    # only bound per read. Pinning the value makes that bound structural
    # instead of inherited (redis-py's asyncio default was None for years
    # pre-8.0). Behavior is byte-identical today; pubsub blocking reads are
    # unaffected either way (parse_response hands math.inf to read_response
    # when block=True, overriding the socket timeout explicitly).
    kwargs = build_redis_client("redis://localhost:6379/0").connection_pool.connection_kwargs
    assert kwargs["socket_timeout"] == 5.0


def test_build_redis_client_pins_socket_connect_timeout() -> None:
    # The connect phase's bound, pinned for the same reason as
    # socket_timeout above: redis-py 8.x defaults socket_connect_timeout
    # to 5s independently of socket_timeout, the fail-closed bounded wall
    # includes it (a black-holed broker burns this budget per attempt),
    # and a redis-py minor that moved the default would silently move
    # that wall. Behavior is byte-identical today. The test broker
    # fixtures dial with a deliberately different budget —
    # taskq.testing.fixtures.TEST_REDIS_CONNECT_TIMEOUT_SECS — because a
    # loaded runner's container dns is setup weather, not unavailability.
    kwargs = build_redis_client("redis://localhost:6379/0").connection_pool.connection_kwargs
    assert kwargs["socket_connect_timeout"] == 5.0


def test_build_redis_client_returns_fresh_retry_per_call() -> None:
    # Retry/backoff objects carry per-attempt state; two clients must never
    # share one Retry instance.
    first = build_redis_client("redis://localhost:6379/0").connection_pool.connection_kwargs[
        "retry"
    ]
    second = build_redis_client("redis://localhost:6379/0").connection_pool.connection_kwargs[
        "retry"
    ]
    assert first is not second


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, None),
        (2, 2),
        (3, 3),
    ],
    ids=["none", "resp2", "resp3"],
)
def test_validate_redis_protocol_accepts_supported_values(
    raw: object,
    expected: int | None,
) -> None:
    assert validate_redis_protocol(raw) == expected


@pytest.mark.parametrize(
    "invalid",
    [True, False, 0, 1, 4, -1, 2.0, 3.0, "2", "3", "resp2", object()],
    ids=[
        "bool_true",
        "bool_false",
        "zero",
        "one",
        "four",
        "negative",
        "float_2",
        "float_3",
        "str_2",
        "str_3",
        "str_resp2",
        "object",
    ],
)
def test_validate_redis_protocol_rejects_invalid_values(invalid: object) -> None:
    with pytest.raises(ValueError, match="redis protocol"):
        validate_redis_protocol(invalid)


def test_build_redis_resilience_kwargs_defaults_and_freshness() -> None:
    first = build_redis_resilience_kwargs("redis://localhost:6379/0")
    second = build_redis_resilience_kwargs("redis://localhost:6379/0")

    assert first["health_check_interval"] == HEALTH_CHECK_INTERVAL_SECS
    assert first["socket_timeout"] == SOCKET_TIMEOUT_SECS
    assert first["socket_connect_timeout"] == SOCKET_CONNECT_TIMEOUT_SECS
    assert first["socket_keepalive"] is True
    assert "protocol" not in first

    assert isinstance(first["retry"], Retry)
    assert first["retry"].get_retries() == RETRY_RETRIES
    assert isinstance(first["retry"]._backoff, ExponentialBackoff)
    assert set(first["retry_on_error"]) == {RedisConnectionError, RedisTimeoutError}

    assert first["retry"] is not second["retry"]
    assert first["retry_on_error"] is not second["retry_on_error"]


@pytest.mark.parametrize(
    ("url", "expect_keepalive"),
    [
        ("redis://localhost:6379/0", True),
        ("rediss://localhost:6380/0", True),
        ("unix:///var/run/redis/redis.sock", False),
        ("UNIX:///var/run/redis/redis.sock", False),
    ],
    ids=["redis", "rediss", "unix", "unix_uppercase"],
)
def test_build_redis_resilience_kwargs_keepalive_by_scheme(
    url: str,
    expect_keepalive: bool,
) -> None:
    kwargs = build_redis_resilience_kwargs(url)
    if expect_keepalive:
        assert kwargs["socket_keepalive"] is True
    else:
        assert "socket_keepalive" not in kwargs


@pytest.mark.parametrize("protocol", [2, 3], ids=["resp2", "resp3"])
def test_build_redis_resilience_kwargs_sets_protocol_when_provided(protocol: int) -> None:
    kwargs = build_redis_resilience_kwargs("redis://localhost:6379/0", protocol=protocol)
    assert kwargs["protocol"] == protocol


def test_build_redis_resilience_kwargs_rejects_invalid_protocol() -> None:
    with pytest.raises(ValueError, match="redis protocol"):
        build_redis_resilience_kwargs("redis://localhost:6379/0", protocol=4)


def test_build_redis_client_protocol_default_and_url_query_preservation() -> None:
    default_client = build_redis_client("redis://localhost:6379/0")
    assert "protocol" not in default_client.connection_pool.connection_kwargs

    url_resp2 = build_redis_client("redis://localhost:6379/0?protocol=2")
    assert url_resp2.connection_pool.make_connection().protocol == 2

    url_wins = build_redis_client("redis://localhost:6379/0?protocol=2", protocol=3)
    assert url_wins.connection_pool.make_connection().protocol == 2


@pytest.mark.parametrize("invalid", [True, False, 0, 1, 4, -1, 2.0, "2"])
def test_build_redis_client_rejects_invalid_protocol(invalid: object) -> None:
    with pytest.raises(ValueError, match="redis protocol"):
        build_redis_client("redis://localhost:6379/0", protocol=invalid)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("url", "expected_base", "expect_keepalive"),
    [
        ("redis://localhost:6379/0", RedisAsyncConnection, True),
        ("rediss://localhost:6380/0", RedisAsyncSSLConnection, True),
        ("unix:///var/run/redis/redis.sock", RedisAsyncUnixDomainSocketConnection, False),
    ],
    ids=["redis", "rediss", "unix"],
)
@pytest.mark.parametrize("protocol", [2, 3], ids=["resp2", "resp3"])
def test_build_redis_client_scheme_and_protocol_matrix(
    url: str,
    expected_base: type[Any],
    expect_keepalive: bool,
    protocol: int,
) -> None:
    client = build_redis_client(url, protocol=protocol)
    kwargs = client.connection_pool.connection_kwargs

    assert issubclass(client.connection_pool.connection_class, expected_base)
    if expect_keepalive:
        assert kwargs["socket_keepalive"] is True
    else:
        assert "socket_keepalive" not in kwargs

    conn = client.connection_pool.make_connection()
    assert isinstance(conn, expected_base)
    assert conn.protocol == protocol


@pytest.mark.integration
@pytest.mark.redis
async def test_build_redis_client_resp2_live_operations(clean_redis_url: str) -> None:
    from taskq.ratelimit.token_bucket import TokenBucket
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq"}
    )
    client = build_redis_client(clean_redis_url, protocol=2)
    try:
        assert await client.ping() is True

        conn = await client.connection_pool.get_connection()
        try:
            assert conn.protocol == 2
        finally:
            await client.connection_pool.release(conn)

        bucket = TokenBucket(
            "resp2_live_bucket", capacity=5, refill_per_second=1.0, backend="redis"
        )
        decision = await bucket.acquire(1.0, redis_client=client, settings=settings)
        assert decision.allowed is True
        assert decision.backend == "redis"

        channel = "taskq:test:resp2:roundtrip"
        pubsub = client.pubsub()
        try:
            await pubsub.subscribe(channel)
            receivers = await client.publish(channel, b"resp2-payload")
            assert receivers >= 1
            received: dict[str, Any] | None = None
            async with asyncio.timeout(2.0):
                async for msg in pubsub.listen():
                    if msg.get("type") == "message":
                        received = msg
                        break
            assert received is not None
            assert received["data"] == b"resp2-payload"
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()
    finally:
        await client.aclose()


@pytest.mark.parametrize(
    "module",
    (
        "auth.py",
        "worker/deps.py",
        "ratelimit/_provider.py",
        "client/_jobs.py",
        "cli.py",
        "_redis_client.py",
        "_forkguard.py",
    ),
)
def test_import_discipline_redis_extras_are_optional(module: str) -> None:
    # The [redis] extra is optional: no module may import redis at module
    # scope. build_redis_client defers the import like every other site.
    # Module top-level only, skipping `if TYPE_CHECKING:` guards (stubs are
    # free) and function bodies (a def-local import is the call-time
    # discipline this pin enforces).
    import ast

    def _module_level_imports(tree: ast.Module) -> list[ast.stmt]:
        found: list[ast.stmt] = []

        def _walk(stmts: list[ast.stmt]) -> None:
            for stmt in stmts:
                if isinstance(stmt, (ast.Import, ast.ImportFrom)):
                    found.append(stmt)
                elif isinstance(stmt, ast.If):
                    is_type_checking = (
                        isinstance(stmt.test, ast.Name) and stmt.test.id == "TYPE_CHECKING"
                    ) or (
                        isinstance(stmt.test, ast.Attribute) and stmt.test.attr == "TYPE_CHECKING"
                    )
                    if not is_type_checking:
                        _walk(stmt.body)
                        _walk(stmt.orelse)
                elif isinstance(stmt, ast.Try):
                    _walk(stmt.body)
                    _walk(stmt.handlers)
                    _walk(stmt.orelse)
                    _walk(stmt.finalbody)

        _walk(tree.body)
        return found

    tree = ast.parse((_SRC / module).read_text())
    for node in _module_level_imports(tree):
        if isinstance(node, ast.Import):
            assert all(alias.name.split(".")[0] != "redis" for alias in node.names), (
                f"{module} imports redis at module scope; the [redis] extra "
                "is optional and the import must stay call-time"
            )
        if isinstance(node, ast.ImportFrom) and node.module is not None:
            assert node.module.split(".")[0] != "redis", (
                f"{module} imports from redis at module scope; the [redis] "
                "extra is optional and the import must stay call-time"
            )
