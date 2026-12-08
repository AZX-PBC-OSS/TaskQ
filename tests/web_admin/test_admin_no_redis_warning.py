"""The admin portal's no-Redis-client startup warning.

When TaskQ's settings have Redis configured but the admin wiring resolves no
client, the portal renders in polling mode and the progress stream answers 503
``redis_not_configured``: live SSE progress is silently absent while the
dashboard keeps working. The disclosure belongs to the readiness boundary
(``setup_admin_state``), where every wiring shape - eager raw, deferred raw,
partially deferred Redis, a ``TaskQ`` client - has resolved its final client,
and it fires exactly once per bundle.

The warning fires only on the gap. A deployment with no TaskQ Redis configured
at all is the legitimate polling mode: the badge says so accurately, nothing
is misconfigured, and no warning fires.

Pure-Python unit tests, no PG required; warnings are asserted as actually
emitted (event, level, fields) via ``structlog.testing.capture_logs``.
"""

from typing import Any

import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI

from taskq import TaskQ
from taskq.web.admin import create_router, setup_admin_state

from . import _StubPool

_EVENT = "admin-ui-no-redis-client"

_DETAIL = (
    "the admin portal has no Redis client: live SSE progress is "
    "unavailable, the dashboard falls back to polling"
)

_REDIS_URL = "redis://localhost:6379/0"


def _events(logs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [entry for entry in logs if entry["event"] == _EVENT]


def _client(schema: str = "taskq") -> TaskQ:
    """An unopened TaskQ client: its schema is readable, nothing else is."""
    return TaskQ(pool=_StubPool(), schema=schema)  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction, the established convention.


def _client_with_redis() -> TaskQ:
    """A TaskQ client carrying a caller-supplied Redis handle."""
    return TaskQ(pool=_StubPool(), schema="taskq", redis_client=object())  # type: ignore[arg-type]  # Why: caller-owned resources at construction, the established convention.


def test_create_router_never_warns_before_readiness(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No wiring shape warns at construction: a deferred router has not
    resolved its client yet, so a warning there would be a guess."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)

    with structlog.testing.capture_logs() as logs:
        create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        create_router()
        create_router(client=_client())

    assert _events(logs) == [], logs


def test_eager_raw_wiring_warns_once_and_repeats_never_duplicate(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Redis configured in settings (TASKQ_REDIS_URL set) + no client at
    readiness -> exactly one ``admin-ui-no-redis-client`` warning carrying the
    degradation statement and a remedy naming the wiring that closes the gap.
    Repeating ``setup_admin_state`` for the same bundle never emits it again."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    app = FastAPI()
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    with structlog.testing.capture_logs() as logs:
        setup_admin_state(app, bundle)
        setup_admin_state(app, bundle)

    matches = _events(logs)
    assert len(matches) == 1, f"exactly one warning expected: {logs}"
    entry = matches[0]
    assert entry["log_level"] == "warning"
    assert _DETAIL in entry.get("detail", ""), (
        "the warning must carry the degradation statement the operator greps for"
    )
    remedy = entry.get("remedy", "")
    assert "redis_client" in remedy, (
        "the remedy must name the missing wiring: the client the router was created without"
    )
    assert "TASKQ_REDIS_URL" in remedy, (
        "the remedy must state the settings side is already configured, so "
        "the operator does not go looking for a missing env var"
    )


def test_deferred_raw_wiring_warns_only_when_it_binds(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A router constructed before the lifespan is silent until
    ``setup_admin_state`` binds the pool; the warning then fires once."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    app = FastAPI()

    with structlog.testing.capture_logs() as logs:
        bundle = create_router()
        assert _events(logs) == [], "construction must not warn"
        setup_admin_state(app, bundle, pg_pool=stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    assert len(_events(logs)) == 1, logs


def test_partially_deferred_redis_closes_the_gap_without_warning(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pool supplied at construction and the Redis client deferred to
    readiness is the gap closed: the final resolved client is present, so the
    portal streams and nothing warns."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    app = FastAPI()
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    redis_client = object()

    with structlog.testing.capture_logs() as logs:
        setup_admin_state(app, bundle, redis_client=redis_client)

    assert _events(logs) == [], logs
    assert app.state.taskq_redis_client is redis_client


async def test_client_wiring_warns_when_that_client_has_no_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``client=`` wiring resolves its Redis client from the client. One
    without Redis closes nothing: the same gap, the same single warning."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    tq = _client()
    await tq.open()
    try:
        app = FastAPI()
        bundle = create_router(client=tq)
        with structlog.testing.capture_logs() as logs:
            setup_admin_state(app, bundle)
    finally:
        await tq.close()

    assert len(_events(logs)) == 1, logs


@pytest.mark.parametrize("redis_configured", [False, True], ids=["no-redis-url", "redis-url-set"])
async def test_client_wiring_with_redis_is_silent(
    redis_configured: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A client that carries a Redis client streams, whether or not the
    settings also expect one: the predicate is the resolved client, never the
    settings alone."""
    if redis_configured:
        monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    else:
        monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    tq = _client_with_redis()
    await tq.open()
    try:
        app = FastAPI()
        with structlog.testing.capture_logs() as logs:
            bundle = create_router(client=tq)
            setup_admin_state(app, bundle)
    finally:
        await tq.close()

    assert _events(logs) == [], logs
    assert app.state.taskq_client is tq


def test_no_redis_configured_is_legitimate_polling_and_does_not_warn(
    stub_pool: _StubPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No TASKQ_REDIS_URL and no client is the documented polling mode: the
    badge reads ``polling mode`` accurately and no warning fires. A warning
    here would be log noise on every legitimate deployment."""
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    app = FastAPI()

    with structlog.testing.capture_logs() as logs:
        bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        setup_admin_state(app, bundle)

    assert _events(logs) == [], logs
