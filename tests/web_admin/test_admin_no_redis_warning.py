"""The admin portal's no-Redis-client startup warning.

When TaskQ's settings have Redis configured but the admin wiring resolves no
client, the portal renders in polling mode and the progress stream answers 503
``redis_not_configured``: live SSE progress is silently absent while the
dashboard keeps working. The disclosure belongs to the readiness boundary
(``setup_admin_state``), where every wiring shape - eager raw, deferred raw,
partially deferred Redis, a ``TaskQ`` client - has resolved its final client,
and it fires exactly once per bundle.

The warning fires only on the gap. Two deployments are legitimately
Postgres-only and stay silent: one with no TaskQ Redis configured at all, and
one whose wired client was explicitly built with ``enable_redis=False``. The
second is what separates an intentional opt-out from a Redis-enabled client
nobody gave Redis configuration: ``redis_configured`` answers ``False`` for
both, so the client's own opt-out decision is what decides.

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
from taskq.exceptions import ClientNotOpenError
from taskq.settings import TaskQSettings
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state
from tests._redis_probe_double import RedisProbeDouble

from . import _StubPool
from ._fixtures import deferred_bundle

pytestmark = [pytest.mark.fastapi]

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


class _DuckClient:
    """A duck-typed client for the admin's schema, resource, and opt-out reads."""

    schema = "taskq"
    redis_configured = False

    def __init__(self, **flags: Any) -> None:
        self.pg_pool = _StubPool()
        self.redis_client = None
        for name, value in flags.items():
            setattr(self, name, value)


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
    without Redis closes nothing: the same gap, the same single warning.

    This is the shape a default-enabled client reaches with no Redis inputs at
    all (no ``settings``, no ``redis_url``), which is why ``redis_configured``
    cannot tell it from an intentional opt-out and why the opt-out flag is what
    the disclosure reads.
    """
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    tq = _client()
    await tq.open()
    try:
        assert tq.redis_configured is False, (
            "the Redis-enabled client and an opted-out one answer the same predicate"
        )
        app = FastAPI()
        bundle = create_router(client=tq)
        with structlog.testing.capture_logs() as logs:
            setup_admin_state(app, bundle)
    finally:
        await tq.close()

    assert len(_events(logs)) == 1, logs
    remedy = _events(logs)[0].get("remedy", "")
    assert "redis_url" in remedy, "the remedy must name what the wired client is missing"
    assert "enable_redis=False" in remedy, (
        "the remedy must name the intentional opt-out as the alternative"
    )
    assert "create_router(redis_client=...)" not in remedy, (
        "a client-wired host cannot pass redis_client as well: readiness refuses "
        "the pair, so a remedy naming it is unfollowable"
    )


@pytest.mark.parametrize(
    "bind_at_readiness", [False, True], ids=["construction-time", "readiness-time"]
)
async def test_opted_out_client_is_the_intentional_polling_mode(
    bind_at_readiness: bool,
) -> None:
    """A client built with ``enable_redis=False`` over settings that still carry
    a Redis URL is deliberately Postgres-only. The admin must not read the
    shared settings as a miswiring and warn about a client the host already
    wired, whether the client arrived at construction or at readiness."""
    settings = TaskQSettings.load_from_dict(
        {"TASKQ_ENVIRONMENT": "dev", "TASKQ_REDIS_URL": _REDIS_URL}
    )
    tq = TaskQ(pool=_StubPool(), settings=settings, enable_redis=False)  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction, the established convention.
    await tq.open()
    try:
        app = FastAPI()
        bundle = create_router(client=None if bind_at_readiness else tq, settings=settings)
        with structlog.testing.capture_logs() as logs:
            setup_admin_state(app, bundle, client=tq if bind_at_readiness else None)
    finally:
        await tq.close()

    assert _events(logs) == [], logs
    assert app.state.taskq_client is tq
    assert app.state.taskq_redis_client is None
    assert str(settings.redis_url) == _REDIS_URL, (
        "the admin's settings must not be mutated to silence the warning"
    )


@pytest.mark.parametrize("lifecycle", ["unopened", "closed"])
async def test_opted_out_client_must_be_open_before_any_redis_disclosure(
    lifecycle: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Readiness reads the client's live resources before it discloses the Redis
    gap, so an opted-out client that is not open fails closed with its own
    lifecycle error and never warns about a wiring it cannot see."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    tq = TaskQ(pool=_StubPool(), schema="taskq", enable_redis=False)  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction, the established convention.
    if lifecycle == "closed":
        await tq.open()
        await tq.close()
    app = FastAPI()
    bundle = create_router()

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(ClientNotOpenError, match="not open"),
    ):
        setup_admin_state(app, bundle, client=tq)

    assert _events(logs) == [], logs


@pytest.mark.parametrize(
    ("flags", "warns"),
    [
        pytest.param({}, True, id="no-opt-out-flag"),
        pytest.param({"_enable_redis": False}, False, id="opted-out"),
        pytest.param({"_enable_redis": 0}, True, id="zero-int-is-not-a-bool-false"),
        pytest.param({"_enable_redis": None}, True, id="none-is-not-a-bool-false"),
    ],
)
def test_only_an_explicit_bool_opt_out_suppresses_the_disclosure(
    flags: dict[str, Any], warns: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The opt-out is read off the client instance, so a double without the flag
    is a Redis-enabled client and still warns. Only an explicit bool ``False``
    is the intentional opt-out: a falsy ``0`` or ``None`` is not the bool the
    decision is expressed in, and reading one as an opt-out would hide a real
    miswiring."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    app = FastAPI()
    bundle = create_router()
    client = _DuckClient(**flags)

    with structlog.testing.capture_logs() as logs:
        setup_admin_state(app, bundle, client=client)  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double; readiness reads its schema, live resources, and opt-out flag.

    assert len(_events(logs)) == (1 if warns else 0), logs


async def test_suppression_does_not_latch_across_teardown_and_rebind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The suppression is a decision about this lifespan's client, not a latch on
    the bundle: a deferred bundle served by an opted-out client, then torn down
    and rebound to a Redis-enabled client nobody configured, still warns once."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    app = FastAPI()
    bundle = deferred_bundle()
    opted_out = TaskQ(pool=_StubPool(), schema="taskq", enable_redis=False)  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction, the established convention.
    enabled = TaskQ(pool=_StubPool(), schema="taskq")  # type: ignore[arg-type]  # same convention
    await opted_out.open()
    await enabled.open()
    try:
        with structlog.testing.capture_logs() as logs:
            setup_admin_state(app, bundle, client=opted_out)
            teardown_admin_state(app)
            setup_admin_state(app, bundle, client=enabled)

        assert len(_events(logs)) == 1, logs
        assert app.state.taskq_client is enabled
    finally:
        teardown_admin_state(app)
        await opted_out.close()
        await enabled.close()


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


async def test_a_lazily_opened_redis_client_warns_about_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client opened with ``lazy_redis_open=True`` carries a live handle, so
    the admin can stream through it: the dashboard must not report Redis as
    unwired merely because the first broker command has not run yet."""
    monkeypatch.setenv("TASKQ_REDIS_URL", _REDIS_URL)
    redis_client = RedisProbeDouble()

    async def _redis_factory() -> RedisProbeDouble:
        return redis_client

    tq = TaskQ(
        pool=_StubPool(),  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction, the established convention.
        schema="taskq",
        redis_factory=_redis_factory,
        lazy_redis_open=True,
    )
    await tq.open()
    try:
        assert tq.redis_configured is True
        app = FastAPI()
        bundle = create_router(client=tq)
        with structlog.testing.capture_logs() as logs:
            setup_admin_state(app, bundle)
    finally:
        await tq.close()

    assert _events(logs) == [], logs
    assert app.state.taskq_client is tq
    assert redis_client.aclose_calls == 1, "close() released the deferring handle exactly once"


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
